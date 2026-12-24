package source

import (
	"container/list"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"iot-hub/internal/codec"
	"iot-hub/internal/config"
	"iot-hub/internal/model"
	"iot-hub/internal/security"
	"iot-hub/internal/store"

	paho "github.com/eclipse/paho.mqtt.golang"
)

const (
	maxTrackedClientsPerDevice = 4
	maxTrackedClientsTotal     = 50000
)

type trackedClientEntry struct {
	clientID string
	deviceID string
	devElem  *list.Element
	allElem  *list.Element
}

type externalRouteLookup interface {
	ForceLocalPG() bool
	ResolveProduct(productID, protocol, tableName string) *model.Product
	MatchExternalSinks(ev model.TelemetryEvent, excludeLocalPGWide bool) []model.Sink
}

// ExternalMQTTSource subscribes to an external MQTT broker (NanoMQ / RMQTT / Mosquitto)
// via shared subscription ($share/<group>/#), provides secret-protected HTTP auth/ACL
// callbacks, tracks deviceID -> clientID bindings, and kicks disabled devices via
// the external broker HTTP API.
type ExternalMQTTSource struct {
	cfg            *config.Config
	auth           *security.DeviceAuthService
	tlsMgr         *security.TLSManager
	store          *store.Store
	cache          *store.Cache
	routeLookup    externalRouteLookup
	codecs         *codec.Registry
	ingest         IngestFunc
	metrics        SecurityMetrics
	httpClient     *http.Client
	takeoverKickFn func(clientID string) error
	auditQueue     boundedAuditQueue
	spool          *MQTTCompensationSpool
	ackDispatcher  *BusinessAckDispatcher

	clientMu   sync.RWMutex
	mqttClient paho.Client

	mu          sync.RWMutex
	clientDev   map[string]*trackedClientEntry
	devClients  map[string]*list.List
	clientOrder *list.List
}

// NewExternalMQTTSource constructs an external-broker MQTT subscriber and auth callback provider.
func NewExternalMQTTSource(
	cfg *config.Config,
	auth *security.DeviceAuthService,
	st *store.Store,
	cache *store.Cache,
	codecs *codec.Registry,
	ingest IngestFunc,
	metrics SecurityMetrics,
) *ExternalMQTTSource {
	var spoolOpts MQTTSpoolOptions
	if cfg != nil {
		spoolOpts = MQTTSpoolOptions{
			Dir:             cfg.MQTTExternalSpoolDir,
			MaxBytes:        cfg.MQTTExternalSpoolMaxBytes,
			MaxEvents:       cfg.MQTTExternalSpoolMaxEvents,
			Mode:            cfg.MQTTExternalSpoolMode,
			GroupMax:        cfg.MQTTExternalSpoolGroupMax,
			MinFreeBytes:    cfg.MQTTExternalSpoolMinFreeBytes,
			MinFreeExplicit: cfg.MQTTExternalSpoolMinFreeExplicit,
		}
	}
	var routeLookup externalRouteLookup
	if cache != nil {
		routeLookup = cache
	}
	e := &ExternalMQTTSource{
		cfg:         cfg,
		auth:        auth,
		store:       st,
		cache:       cache,
		routeLookup: routeLookup,
		codecs:      codecs,
		ingest:      ingest,
		metrics:     metrics,
		httpClient:  &http.Client{Timeout: 5 * time.Second},
		spool:       NewMQTTCompensationSpoolWithOptions(spoolOpts),
		clientDev:   make(map[string]*trackedClientEntry),
		devClients:  make(map[string]*list.List),
		clientOrder: list.New(),
	}
	e.ackDispatcher = NewBusinessAckDispatcher(cfg, e, e.publishBusinessAck)
	return e
}

// ResolveProduct resolves product metadata via routeLookup or cache for Business ACK eligibility.
func (e *ExternalMQTTSource) ResolveProduct(productID, protocol, tableName string) *model.Product {
	if e == nil {
		return nil
	}
	if e.routeLookup != nil {
		return e.routeLookup.ResolveProduct(productID, protocol, tableName)
	}
	if e.cache != nil {
		return e.cache.ResolveProduct(productID, protocol, tableName)
	}
	return nil
}

// BusinessAckStats returns the Stage 2 Business ACK dispatcher status and counters.
func (e *ExternalMQTTSource) BusinessAckStats() model.BusinessAckStatus {
	if e == nil || e.ackDispatcher == nil {
		return model.BusinessAckStatus{}
	}
	return e.ackDispatcher.Stats()
}

func (e *ExternalMQTTSource) setMQTTClient(c paho.Client) {
	if e == nil {
		return
	}
	e.clientMu.Lock()
	e.mqttClient = c
	e.clientMu.Unlock()
}

func (e *ExternalMQTTSource) getMQTTClient() paho.Client {
	if e == nil {
		return nil
	}
	e.clientMu.RLock()
	c := e.mqttClient
	e.clientMu.RUnlock()
	return c
}

func (e *ExternalMQTTSource) publishBusinessAck(topic string, qos int, payload []byte) error {
	c := e.getMQTTClient()
	if c == nil || !c.IsConnectionOpen() {
		return errors.New("external mqtt client not connected")
	}
	tok := c.Publish(topic, byte(qos), false, payload)
	if qos == 0 {
		return nil
	}
	if !tok.WaitTimeout(2 * time.Second) {
		return errors.New("external mqtt business ack publish timeout")
	}
	return tok.Error()
}

func (e *ExternalMQTTSource) emitBusinessAck(events []model.TelemetryEvent, res model.IngestResult) {
	if e != nil && e.ackDispatcher != nil {
		e.ackDispatcher.EnqueueEvents(events, res)
	}
}

// SetTLSManager injects an optional TLSManager for ssl:// / tls:// / wss:// external broker connections.
func (e *ExternalMQTTSource) SetTLSManager(tlsMgr *security.TLSManager) {
	if e == nil {
		return
	}
	e.mu.Lock()
	e.tlsMgr = tlsMgr
	e.mu.Unlock()
}

// SpoolStats returns the compensation spool status and counters.
func (e *ExternalMQTTSource) SpoolStats() model.MQTTSpoolStatus {
	if e == nil || e.spool == nil {
		return model.MQTTSpoolStatus{}
	}
	return e.spool.Stats()
}

// ListSpoolDLQ lists dead-letter entries stored by the external MQTT compensation spool.
func (e *ExternalMQTTSource) ListSpoolDLQ(limit int) ([]model.MQTTSpoolDLQEntry, error) {
	if e == nil || e.spool == nil {
		return []model.MQTTSpoolDLQEntry{}, nil
	}
	return e.spool.ListDLQ(limit)
}

// ReplaySpoolDLQ re-enqueues matching (or all when ids is empty) spool DLQ entries into the WAL.
func (e *ExternalMQTTSource) ReplaySpoolDLQ(ids []string) (int, error) {
	if e == nil || e.spool == nil {
		return 0, nil
	}
	return e.spool.ReplayDLQ(ids)
}

// DeleteSpoolDLQ deletes matching (or all when ids is empty) spool DLQ entries.
func (e *ExternalMQTTSource) DeleteSpoolDLQ(ids []string) (int, error) {
	if e == nil || e.spool == nil {
		return 0, nil
	}
	return e.spool.DeleteDLQ(ids)
}

func (e *ExternalMQTTSource) clientTLSConfig() *tls.Config {
	if e == nil {
		return nil
	}
	e.mu.RLock()
	mgr := e.tlsMgr
	e.mu.RUnlock()
	if mgr == nil {
		return nil
	}
	return mgr.ClientTLSConfig()
}

func isTLSBrokerURL(broker string) bool {
	lower := strings.ToLower(strings.TrimSpace(broker))
	return strings.HasPrefix(lower, "ssl://") ||
		strings.HasPrefix(lower, "tls://") ||
		strings.HasPrefix(lower, "tcps://") ||
		strings.HasPrefix(lower, "wss://")
}

func (e *ExternalMQTTSource) Name() string { return "mqtt_external" }

// Start connects to the external broker and consumes messages from configured shared topics.
func (e *ExternalMQTTSource) Start(ctx context.Context) error {
	if e == nil || e.cfg == nil {
		<-ctx.Done()
		return nil
	}
	broker := strings.TrimSpace(e.cfg.MQTTExternalBroker)
	if broker == "" {
		<-ctx.Done()
		return nil
	}

	topics := resolveExternalTopics(e.cfg)
	clientID := buildExternalClientID(e.cfg.ClusterInstanceID, e.cfg.MQTTExternalCleanSession)

	opts := paho.NewClientOptions().
		AddBroker(broker).
		SetClientID(clientID).
		SetAutoReconnect(true).
		SetCleanSession(e.cfg.MQTTExternalCleanSession).
		SetOrderMatters(false).
		SetAutoAckDisabled(true).
		SetConnectRetry(true).
		SetConnectRetryInterval(2 * time.Second)
	if e.cfg.MQTTExternalUser != "" {
		opts.SetUsername(e.cfg.MQTTExternalUser)
		opts.SetPassword(e.cfg.MQTTExternalPassword)
	}
	if isTLSBrokerURL(broker) {
		if tlsCfg := e.clientTLSConfig(); tlsCfg != nil {
			opts.SetTLSConfig(tlsCfg)
		}
	}

	// Bound concurrent message handlers when OrderMatters=false so bursty shared-sub
	// deliveries batch efficiently into Ingester without unbounded goroutine growth.
	sem := make(chan struct{}, 256)
	var shutdownMu sync.RWMutex
	stopping := false
	var handlerWG sync.WaitGroup
	msgHandler := func(_ paho.Client, msg paho.Message) {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return
		}
		defer func() { <-sem }()

		shutdownMu.RLock()
		if stopping || ctx.Err() != nil {
			shutdownMu.RUnlock()
			return
		}
		handlerWG.Add(1)
		shutdownMu.RUnlock()
		defer handlerWG.Done()

		if e.handleMessage(ctx, msg.Topic(), msg.Payload()) {
			msg.Ack()
		}
	}
	opts.SetDefaultPublishHandler(msgHandler)
	opts.OnConnect = func(c paho.Client) {
		e.setMQTTClient(c)
		for _, topic := range topics {
			tok := c.Subscribe(topic, 1, msgHandler)
			if tok.Wait() && tok.Error() != nil {
				slog.Error("external mqtt subscribe failed", "broker", broker, "client_id", clientID, "topic", topic, "err", tok.Error())
			} else {
				slog.Info("external mqtt subscribed", "broker", broker, "client_id", clientID, "topic", topic)
			}
		}
	}
	opts.OnConnectionLost = func(_ paho.Client, err error) {
		slog.Warn("external mqtt connection lost", "broker", broker, "client_id", clientID, "err", err)
	}

	ackCtx, ackCancel := context.WithCancel(context.Background())
	var ackWG sync.WaitGroup
	if e.ackDispatcher != nil {
		ackWG.Add(1)
		go func() {
			defer ackWG.Done()
			e.ackDispatcher.Run(ackCtx)
		}()
	}
	stopAck := func() {
		ackCancel()
		ackWG.Wait()
	}

	spoolCtx, spoolCancel := context.WithCancel(context.Background())
	var spoolWG sync.WaitGroup
	if e.spool != nil && e.ingest != nil {
		replayIngest := func(rctx context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
			res, err := e.ingest(rctx, events)
			if err == nil {
				e.emitBusinessAck(events, res)
			}
			return res, err
		}
		spoolWG.Add(1)
		go func() {
			defer spoolWG.Done()
			e.spool.Run(spoolCtx, replayIngest)
		}()
	}
	stopSpool := func() {
		spoolCancel()
		spoolWG.Wait()
		if e.spool != nil {
			if err := e.spool.Seal(); err != nil {
				slog.Warn("external mqtt spool seal failed", "err", err)
			}
		}
	}

	client := paho.NewClient(opts)
	tok := client.Connect()
	select {
	case <-ctx.Done():
		shutdownMu.Lock()
		stopping = true
		shutdownMu.Unlock()
		handlerWG.Wait()
		stopSpool()
		stopAck()
		client.Disconnect(200)
		e.setMQTTClient(nil)
		return nil
	case <-tok.Done():
		if tok.Error() != nil {
			stopSpool()
			stopAck()
			return fmt.Errorf("connect external mqtt %s: %w", broker, tok.Error())
		}
		e.setMQTTClient(client)
	}

	<-ctx.Done()
	shutdownMu.Lock()
	stopping = true
	shutdownMu.Unlock()
	handlerWG.Wait()
	stopSpool()
	stopAck()
	client.Disconnect(500)
	e.setMQTTClient(nil)
	return nil
}

// KickDevice disconnects all tracked external broker MQTT clients for deviceID via
// the NanoMQ HTTP API (DELETE /api/v4/clients/{clientid}).
func (e *ExternalMQTTSource) KickDevice(deviceID string) error {
	_, err := e.kickDeviceWithCount(deviceID)
	return err
}

// IsSharedExternalBroker reports that this source connects to a shared cluster-wide broker.
func (e *ExternalMQTTSource) IsSharedExternalBroker() bool { return true }

// UntrackDevice removes all locally tracked clientID bindings for deviceID without calling the broker API.
func (e *ExternalMQTTSource) UntrackDevice(deviceID string) {
	if e == nil {
		return
	}
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return
	}
	e.clearTrackedDevice(deviceID)
}

// KickTrackedOnly kicks only locally tracked broker clientIDs for deviceID (without
// querying NanoMQ when this replica has no tracked sessions for deviceID) and clears local tracking.
func (e *ExternalMQTTSource) KickTrackedOnly(deviceID string) int {
	if e == nil {
		return 0
	}
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return 0
	}
	tracked := e.TrackedClients(deviceID)
	if len(tracked) == 0 {
		return 0
	}
	n, err := e.kickClientCandidates(deviceID, tracked)
	e.clearTrackedDevice(deviceID)
	if err != nil {
		slog.Warn("external mqtt tracked kick failed", "device_id", deviceID, "err", err)
	}
	return n
}

// KickDisallowed disconnects locally tracked external MQTT clients whose devices are no longer allowed.
func (e *ExternalMQTTSource) KickDisallowed(_ context.Context) int {
	if e == nil || e.auth == nil {
		return 0
	}
	e.mu.RLock()
	devIDs := make([]string, 0, len(e.devClients))
	for devID := range e.devClients {
		devIDs = append(devIDs, devID)
	}
	e.mu.RUnlock()

	kicked := 0
	for _, devID := range devIDs {
		if !e.auth.IsAllowed(devID) {
			kicked += e.KickTrackedOnly(devID)
		}
	}
	return kicked
}

// AsKickable returns a Kickable adapter for registering ExternalMQTTSource with KickRegistry.
func (e *ExternalMQTTSource) AsKickable() Kickable {
	return externalKickable{src: e}
}

type externalKickable struct {
	src *ExternalMQTTSource
}

func (k externalKickable) IsSharedExternalBroker() bool { return true }

func (k externalKickable) UntrackDevice(deviceID string) {
	if k.src != nil {
		k.src.UntrackDevice(deviceID)
	}
}

func (k externalKickable) KickTrackedOnly(deviceID string) int {
	if k.src == nil {
		return 0
	}
	return k.src.KickTrackedOnly(deviceID)
}

func (k externalKickable) KickDisallowed(ctx context.Context) int {
	if k.src == nil {
		return 0
	}
	return k.src.KickDisallowed(ctx)
}

func (k externalKickable) KickDevice(deviceID string) int {
	if k.src == nil {
		return 0
	}
	n, err := k.src.kickDeviceWithCount(deviceID)
	if err != nil {
		slog.Warn("external mqtt kick device failed", "device_id", deviceID, "err", err)
	}
	return n
}

func (e *ExternalMQTTSource) kickDeviceWithCount(deviceID string) (int, error) {
	if e == nil {
		return 0, nil
	}
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return 0, nil
	}

	tracked := e.TrackedClients(deviceID)
	candSet := make(map[string]struct{}, len(tracked)+2)
	candidates := make([]string, 0, len(tracked)+2)
	addCand := func(cid string) {
		cid = strings.TrimSpace(cid)
		if cid == "" {
			return
		}
		if _, dup := candSet[cid]; dup {
			return
		}
		candSet[cid] = struct{}{}
		candidates = append(candidates, cid)
	}
	for _, cid := range tracked {
		addCand(cid)
	}
	if len(candidates) == 0 {
		// In multi-instance mode, another replica may have handled /api/v1/broker/auth;
		// query NanoMQ username lookup and paginated /api/v4/clients discovery if available,
		// and also try deviceID as clientID.
		apiURL := ""
		apiUser := ""
		apiPass := ""
		if e.cfg != nil {
			apiURL = strings.TrimSpace(e.cfg.MQTTExternalAPIURL)
			apiUser = e.cfg.MQTTExternalAPIUser
			apiPass = e.cfg.MQTTExternalAPIPassword
		}
		base := strings.TrimRight(apiURL, "/")
		if base != "" {
			client := e.httpClient
			if client == nil {
				client = &http.Client{Timeout: 5 * time.Second}
			}
			for _, cid := range e.lookupBrokerClientsByUsername(client, base, apiUser, apiPass, deviceID) {
				addCand(cid)
			}
			if len(candidates) == 0 {
				for _, cid := range e.discoverBrokerClientsPaginated(client, base, apiUser, apiPass, deviceID) {
					addCand(cid)
				}
			}
		}
		addCand(deviceID)
	}

	return e.kickClientCandidates(deviceID, candidates)
}

func (e *ExternalMQTTSource) kickClientCandidates(deviceID string, candidates []string) (int, error) {
	if e == nil || len(candidates) == 0 {
		return 0, nil
	}
	apiURL := ""
	apiUser := ""
	apiPass := ""
	broker := ""
	extUser := ""
	extPass := ""
	if e.cfg != nil {
		apiURL = strings.TrimSpace(e.cfg.MQTTExternalAPIURL)
		apiUser = e.cfg.MQTTExternalAPIUser
		apiPass = e.cfg.MQTTExternalAPIPassword
		broker = strings.TrimSpace(e.cfg.MQTTExternalBroker)
		extUser = strings.TrimSpace(e.cfg.MQTTExternalUser)
		extPass = e.cfg.MQTTExternalPassword
	}

	canTakeover := e.takeoverKickFn != nil || (broker != "" && extUser != "" && extPass != "")
	if apiURL == "" && !canTakeover {
		e.clearTrackedDevice(deviceID)
		return 0, nil
	}

	client := e.httpClient
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	base := strings.TrimRight(apiURL, "/")

	kicked := 0
	var errs []error
	for _, cid := range candidates {
		if base != "" {
			endpoint := base + "/api/v4/clients/" + url.PathEscape(cid)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint, nil)
			if err != nil {
				cancel()
				errs = append(errs, fmt.Errorf("build kick request for client %q: %w", cid, err))
				continue
			}
			if apiUser != "" || apiPass != "" {
				req.SetBasicAuth(apiUser, apiPass)
			}

			resp, err := client.Do(req)
			if err != nil {
				cancel()
				errs = append(errs, fmt.Errorf("kick client %q via %s: %w", cid, endpoint, err))
				continue
			}
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			cancel()

			switch {
			case resp.StatusCode >= 200 && resp.StatusCode < 300:
				kicked++
				e.untrackClient(cid)
				continue
			case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed:
				// NanoMQ 0.22.8 does not implement DELETE /api/v4/clients/{clientid} (returns 404 {"code":102}),
				// while supporting GET /api/v4/clients/{clientid}. Check whether the client is actually connected
				// and, if so, fall back to standard MQTT session-takeover kick (RFC/OASIS §3.1.4).
				if canTakeover && e.isBrokerClientConnected(client, base, apiUser, apiPass, cid) {
					if tkErr := e.kickClientViaTakeover(cid); tkErr != nil {
						errs = append(errs, fmt.Errorf("takeover kick client %q: %w", cid, tkErr))
					} else {
						kicked++
						e.untrackClient(cid)
					}
				} else {
					e.untrackClient(cid)
				}
				continue
			default:
				errs = append(errs, fmt.Errorf("kick client %q failed: HTTP %d (%s)", cid, resp.StatusCode, strings.TrimSpace(string(body))))
				continue
			}
		}

		// No HTTP management API configured: fall back directly to MQTT session-takeover kick.
		if canTakeover {
			if tkErr := e.kickClientViaTakeover(cid); tkErr != nil {
				errs = append(errs, fmt.Errorf("takeover kick client %q: %w", cid, tkErr))
			} else {
				kicked++
				e.untrackClient(cid)
			}
		}
	}

	if kicked > 0 {
		slog.Info("kicked external mqtt clients", "device_id", deviceID, "count", kicked)
	}
	return kicked, errors.Join(errs...)
}

type brokerClientListMeta struct {
	Page    int  `json:"page"`
	Limit   int  `json:"limit"`
	Count   int  `json:"count"`
	HasNext bool `json:"hasnext"`
}

type brokerClientListResp struct {
	Code int                   `json:"code"`
	Meta *brokerClientListMeta `json:"meta,omitempty"`
	Data []struct {
		ClientID  string `json:"client_id"`
		ClientID2 string `json:"clientid"`
		Username  string `json:"username"`
		ConnState string `json:"conn_state"`
	} `json:"data"`
}

func (e *ExternalMQTTSource) isBrokerClientConnected(client *http.Client, base, apiUser, apiPass, clientID string) bool {
	endpoint := base + "/api/v4/clients/" + url.PathEscape(clientID)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return false
	}
	if apiUser != "" || apiPass != "" {
		req.SetBasicAuth(apiUser, apiPass)
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16384))
	if err != nil {
		return false
	}
	var parsed brokerClientListResp
	if err := json.Unmarshal(body, &parsed); err != nil {
		return false
	}
	for _, item := range parsed.Data {
		cid := strings.TrimSpace(item.ClientID)
		if cid == "" {
			cid = strings.TrimSpace(item.ClientID2)
		}
		if cid != clientID {
			continue
		}
		state := strings.ToLower(strings.TrimSpace(item.ConnState))
		if state == "" || state == "connected" {
			return true
		}
	}
	return false
}

func (e *ExternalMQTTSource) lookupBrokerClientsByUsername(client *http.Client, base, apiUser, apiPass, username string) []string {
	endpoint := base + "/api/v4/clients/username/" + url.PathEscape(username)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil
	}
	if apiUser != "" || apiPass != "" {
		req.SetBasicAuth(apiUser, apiPass)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 32768))
	if err != nil {
		return nil
	}
	var parsed brokerClientListResp
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil
	}
	out := make([]string, 0, len(parsed.Data))
	for _, item := range parsed.Data {
		cid := strings.TrimSpace(item.ClientID)
		if cid == "" {
			cid = strings.TrimSpace(item.ClientID2)
		}
		state := strings.ToLower(strings.TrimSpace(item.ConnState))
		if cid != "" && (state == "" || state == "connected") {
			out = append(out, cid)
		}
	}
	return out
}

func (e *ExternalMQTTSource) discoverBrokerClientsPaginated(client *http.Client, base, apiUser, apiPass, deviceID string) []string {
	const (
		pageSize = 100
		maxPages = 100
	)
	seen := make(map[string]struct{})
	var out []string
	var prevFirstCID string

	for page := 1; page <= maxPages; page++ {
		endpoint := fmt.Sprintf("%s/api/v4/clients?_page=%d&_limit=%d", base, page, pageSize)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			cancel()
			break
		}
		if apiUser != "" || apiPass != "" {
			req.SetBasicAuth(apiUser, apiPass)
		}
		resp, err := client.Do(req)
		if err != nil {
			cancel()
			break
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 256*1024))
		_ = resp.Body.Close()
		cancel()
		if resp.StatusCode != http.StatusOK || readErr != nil {
			break
		}

		var parsed brokerClientListResp
		if err := json.Unmarshal(body, &parsed); err != nil {
			break
		}
		if len(parsed.Data) == 0 {
			break
		}

		firstCID := strings.TrimSpace(parsed.Data[0].ClientID)
		if firstCID == "" {
			firstCID = strings.TrimSpace(parsed.Data[0].ClientID2)
		}
		if page > 1 && firstCID != "" && firstCID == prevFirstCID {
			break
		}
		prevFirstCID = firstCID

		for _, item := range parsed.Data {
			cid := strings.TrimSpace(item.ClientID)
			if cid == "" {
				cid = strings.TrimSpace(item.ClientID2)
			}
			if cid == "" {
				continue
			}
			state := strings.ToLower(strings.TrimSpace(item.ConnState))
			if state != "" && state != "connected" {
				continue
			}
			user := strings.TrimSpace(item.Username)
			matched := cid == deviceID ||
				user == deviceID ||
				strings.HasPrefix(cid, deviceID+"_0_0_") ||
				resolveBrokerDeviceID(cid, user) == deviceID
			if !matched && e.auth != nil {
				matched = e.auth.ResolveMQTTDeviceID(context.Background(), cid, user) == deviceID
			}
			if matched {
				if _, dup := seen[cid]; !dup {
					seen[cid] = struct{}{}
					out = append(out, cid)
				}
			}
		}

		if parsed.Meta != nil {
			if !parsed.Meta.HasNext && (parsed.Meta.Count <= 0 || page*pageSize >= parsed.Meta.Count) {
				break
			}
		} else if len(parsed.Data) < pageSize {
			break
		}
	}
	return out
}

// kickClientViaTakeover disconnects an active client on any OASIS-compliant external MQTT broker
// (including NanoMQ 0.22.8 where DELETE /api/v4/clients/{clientid} is unsupported) by performing a
// brief clean-session takeover connection using the internal superuser credentials and immediately disconnecting.
func (e *ExternalMQTTSource) kickClientViaTakeover(clientID string) error {
	if e.takeoverKickFn != nil {
		return e.takeoverKickFn(clientID)
	}
	if e.cfg == nil {
		return errors.New("missing config")
	}
	broker := strings.TrimSpace(e.cfg.MQTTExternalBroker)
	if broker == "" {
		return errors.New("external mqtt broker address is empty")
	}
	opts := paho.NewClientOptions().
		AddBroker(broker).
		SetClientID(clientID).
		SetCleanSession(true).
		SetAutoReconnect(false).
		SetConnectRetry(false).
		SetConnectTimeout(3 * time.Second).
		SetKeepAlive(10 * time.Second)
	if e.cfg.MQTTExternalUser != "" {
		opts.SetUsername(e.cfg.MQTTExternalUser)
		opts.SetPassword(e.cfg.MQTTExternalPassword)
	}
	if isTLSBrokerURL(broker) {
		if tlsCfg := e.clientTLSConfig(); tlsCfg != nil {
			opts.SetTLSConfig(tlsCfg)
		}
	}
	c := paho.NewClient(opts)
	tok := c.Connect()
	if !tok.WaitTimeout(4 * time.Second) {
		return fmt.Errorf("connect timeout kicking client %q on %s", clientID, broker)
	}
	if err := tok.Error(); err != nil {
		return fmt.Errorf("connect failed kicking client %q on %s: %w", clientID, broker, err)
	}
	c.Disconnect(50)
	return nil
}

// TrackedClients returns a sorted copy of currently tracked broker clientIDs for deviceID.
func (e *ExternalMQTTSource) TrackedClients(deviceID string) []string {
	if e == nil {
		return nil
	}
	deviceID = strings.TrimSpace(deviceID)
	e.mu.RLock()
	defer e.mu.RUnlock()
	l := e.devClients[deviceID]
	if l == nil || l.Len() == 0 {
		return nil
	}
	out := make([]string, 0, l.Len())
	for el := l.Front(); el != nil; el = el.Next() {
		if entry, ok := el.Value.(*trackedClientEntry); ok && entry != nil {
			out = append(out, entry.clientID)
		}
	}
	sort.Strings(out)
	return out
}

func (e *ExternalMQTTSource) ensureTrackingMapsLocked() {
	if e.clientDev == nil {
		e.clientDev = make(map[string]*trackedClientEntry)
	}
	if e.devClients == nil {
		e.devClients = make(map[string]*list.List)
	}
	if e.clientOrder == nil {
		e.clientOrder = list.New()
	}
}

func (e *ExternalMQTTSource) removeEntryLocked(entry *trackedClientEntry) {
	if entry == nil {
		return
	}
	delete(e.clientDev, entry.clientID)
	if entry.allElem != nil && e.clientOrder != nil {
		e.clientOrder.Remove(entry.allElem)
		entry.allElem = nil
	}
	if entry.devElem != nil {
		if l, ok := e.devClients[entry.deviceID]; ok {
			l.Remove(entry.devElem)
			if l.Len() == 0 {
				delete(e.devClients, entry.deviceID)
			}
		}
		entry.devElem = nil
	}
}

func (e *ExternalMQTTSource) trackClient(clientID, deviceID string) {
	clientID = strings.TrimSpace(clientID)
	deviceID = strings.TrimSpace(deviceID)
	if clientID == "" || deviceID == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.ensureTrackingMapsLocked()

	if existing, exists := e.clientDev[clientID]; exists {
		if existing.deviceID == deviceID {
			if l, ok := e.devClients[deviceID]; ok && existing.devElem != nil {
				l.MoveToBack(existing.devElem)
			}
			if existing.allElem != nil {
				e.clientOrder.MoveToBack(existing.allElem)
			}
			return
		}
		e.removeEntryLocked(existing)
	}

	l, ok := e.devClients[deviceID]
	if !ok {
		l = list.New()
		e.devClients[deviceID] = l
	}
	for l.Len() >= maxTrackedClientsPerDevice {
		front := l.Front()
		if front == nil {
			break
		}
		oldest, _ := front.Value.(*trackedClientEntry)
		e.removeEntryLocked(oldest)
	}
	l, ok = e.devClients[deviceID]
	if !ok {
		l = list.New()
		e.devClients[deviceID] = l
	}

	for len(e.clientDev) >= maxTrackedClientsTotal {
		front := e.clientOrder.Front()
		if front == nil {
			break
		}
		oldest, _ := front.Value.(*trackedClientEntry)
		e.removeEntryLocked(oldest)
	}
	l, ok = e.devClients[deviceID]
	if !ok {
		l = list.New()
		e.devClients[deviceID] = l
	}

	entry := &trackedClientEntry{
		clientID: clientID,
		deviceID: deviceID,
	}
	entry.devElem = l.PushBack(entry)
	entry.allElem = e.clientOrder.PushBack(entry)
	e.clientDev[clientID] = entry
}

func (e *ExternalMQTTSource) untrackClient(clientID string) {
	clientID = strings.TrimSpace(clientID)
	if clientID == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if entry, ok := e.clientDev[clientID]; ok {
		e.removeEntryLocked(entry)
	}
}

func (e *ExternalMQTTSource) clearTrackedDevice(deviceID string) {
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	l, ok := e.devClients[deviceID]
	if !ok {
		return
	}
	for l.Len() > 0 {
		front := l.Front()
		if front == nil {
			break
		}
		entry, _ := front.Value.(*trackedClientEntry)
		e.removeEntryLocked(entry)
	}
	delete(e.devClients, deviceID)
}

func (e *ExternalMQTTSource) deviceForClient(clientID string) (string, bool) {
	clientID = strings.TrimSpace(clientID)
	if clientID == "" {
		return "", false
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	entry, ok := e.clientDev[clientID]
	if !ok || entry == nil {
		return "", false
	}
	return entry.deviceID, true
}

func (e *ExternalMQTTSource) handleMessage(ctx context.Context, topic string, payload []byte) bool {
	if isAllowedInternalReplyTopic(topic) {
		return true
	}
	if e.codecs == nil || e.ingest == nil {
		return true
	}
	topicDevID := extractDeviceIDFromTopic(topic)
	if topicDevID == "" {
		if e.metrics != nil {
			e.metrics.RecordACLDenied()
		}
		return true
	}

	var productID, tableName, explicitCodec, devProto string
	lookup := e.routeLookup
	if lookup == nil && e.cache != nil {
		lookup = e.cache
	}
	if e.cache != nil {
		if dev, ok := e.cache.GetDevice(topicDevID); ok {
			productID = dev.ProductID
			devProto = dev.Protocol
		}
	}
	if lookup != nil {
		if prod := lookup.ResolveProduct(productID, devProto, ""); prod != nil {
			productID = prod.ID
			tableName = prod.TableName
			explicitCodec = prod.DefaultCodec
		}
	}
	if explicitCodec == "" && devProto != "" {
		if _, ok := e.codecs.Get(devProto); ok {
			explicitCodec = devProto
		}
	}
	protoHint := devProto
	if protoHint == "" {
		protoHint = "mqtt"
	}

	decodeCtx := codec.DecodeContext{
		DeviceID:      topicDevID,
		ProductID:     productID,
		TableName:     tableName,
		Topic:         topic,
		ExplicitCodec: explicitCodec,
		ProtocolHint:  protoHint,
		RecvTS:        time.Now().UTC(),
	}
	events, err := e.codecs.Decode(decodeCtx, payload)
	if err != nil {
		slog.Debug("external mqtt decode failed", "topic", topic, "err", err)
		return true
	}

	filtered := make([]model.TelemetryEvent, 0, len(events))
	for _, ev := range events {
		if ev.DeviceID != "" && ev.DeviceID != topicDevID {
			if e.metrics != nil {
				e.metrics.RecordACLDenied()
			}
			continue
		}
		ev.DeviceID = topicDevID
		if e.auth != nil && !e.auth.IsAllowed(ev.DeviceID) {
			if e.metrics != nil {
				e.metrics.RecordAuthDenied()
			}
			continue
		}
		if ev.ProductID == "" && productID != "" {
			ev.ProductID = productID
		}
		if ev.TableName == "" && tableName != "" {
			ev.TableName = tableName
		}
		filtered = append(filtered, ev)
	}
	if len(filtered) == 0 {
		return true
	}

	if !e.batchRequiresPersistence(filtered) {
		ingestCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		res, err := e.ingest(ingestCtx, filtered)
		if err != nil {
			slog.Warn("external mqtt mode 0 ingest failed; withholding ack without touching WAL",
				"topic", topic, "events", len(filtered), "err", err)
			return false
		}
		e.emitBusinessAck(filtered, res)
		return true
	}

	if e.shouldAlwaysSpoolBatch(filtered) && e.spool != nil {
		if spoolErr := e.spool.EnqueueDurable(filtered); spoolErr != nil {
			slog.Error("external mqtt always-spool enqueue failed; withholding ack",
				"topic", topic, "events", len(filtered), "spool_err", spoolErr)
			return false
		}
		return true
	}

	ingestCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	res, err := e.ingest(ingestCtx, filtered)
	if err != nil {
		if e.spool != nil {
			if spoolErr := e.spool.Enqueue(filtered); spoolErr != nil {
				slog.Error("external mqtt ingest failed and spool enqueue failed; withholding ack",
					"topic", topic, "events", len(filtered), "ingest_err", err, "spool_err", spoolErr)
				return false
			}
			slog.Warn("external mqtt ingest failed; spooled events for compensation replay",
				"topic", topic, "events", len(filtered), "err", err)
			return true
		}
		slog.Error("external mqtt ingest failed without spool; withholding ack", "topic", topic, "err", err)
		return false
	}
	e.emitBusinessAck(filtered, res)
	return true
}

func (e *ExternalMQTTSource) batchRequiresPersistence(events []model.TelemetryEvent) bool {
	if len(events) == 0 {
		return false
	}
	if e.cfg != nil && strings.EqualFold(strings.TrimSpace(e.cfg.StorageMode), "legacy_pg_primary") {
		return true
	}
	lookup := e.routeLookup
	if lookup == nil && e.cache != nil {
		lookup = e.cache
	}
	if lookup == nil {
		return false
	}
	if lookup.ForceLocalPG() {
		return true
	}
	for _, ev := range events {
		prod := lookup.ResolveProduct(ev.ProductID, ev.Protocol, ev.TableName)
		if prod != nil && prod.LocalPGEnabled {
			return true
		}
		checkEv := ev
		if checkEv.ProductID == "" && prod != nil {
			checkEv.ProductID = prod.ID
		}
		if len(lookup.MatchExternalSinks(checkEv, true)) > 0 {
			return true
		}
	}
	return false
}

func (e *ExternalMQTTSource) shouldAlwaysSpoolBatch(events []model.TelemetryEvent) bool {
	if e.cfg == nil {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(e.cfg.MQTTExternalSpoolMode), "always") {
		return true
	}
	if len(e.cfg.MQTTExternalSpoolAlwaysProducts) == 0 {
		return false
	}
	for _, p := range e.cfg.MQTTExternalSpoolAlwaysProducts {
		if strings.TrimSpace(p) == "*" {
			return true
		}
	}
	for _, ev := range events {
		pid := strings.TrimSpace(ev.ProductID)
		if pid == "" {
			continue
		}
		for _, p := range e.cfg.MQTTExternalSpoolAlwaysProducts {
			if pid == strings.TrimSpace(p) {
				return true
			}
		}
	}
	return false
}

// MountAuthCallbacks mounts external broker auth & ACL HTTP webhooks on mux.
func (e *ExternalMQTTSource) MountAuthCallbacks(mux *http.ServeMux) {
	if mux == nil {
		return
	}
	mux.HandleFunc("/api/v1/broker/auth", e.handleBrokerAuth)
	mux.HandleFunc("/api/v1/broker/acl", e.handleBrokerACL)
}

func (e *ExternalMQTTSource) verifyWebhookSecret(r *http.Request) bool {
	secret := ""
	devMode := false
	if e.cfg != nil {
		secret = strings.TrimSpace(e.cfg.MQTTBrokerWebhookSecret)
		devMode = e.cfg.DevMode
	}
	if secret == "" {
		return devMode
	}

	expected := []byte(secret)
	match := func(cand string) bool {
		if cand == "" {
			return false
		}
		return subtle.ConstantTimeCompare([]byte(cand), expected) == 1
	}

	if authz := strings.TrimSpace(r.Header.Get("Authorization")); len(authz) > 7 && strings.EqualFold(authz[:7], "Bearer ") {
		if match(strings.TrimSpace(authz[7:])) {
			return true
		}
	}
	if match(strings.TrimSpace(r.Header.Get("X-Broker-Secret"))) {
		return true
	}
	if _, pass, ok := r.BasicAuth(); ok && match(pass) {
		return true
	}
	return false
}

func (e *ExternalMQTTSource) rejectUnauthorizedWebhook(w http.ResponseWriter, r *http.Request) {
	if e.metrics != nil {
		e.metrics.RecordAuthDenied()
	}
	e.recordAudit("broker_webhook", "broker_webhook_auth", "webhook", r.URL.Path, "denied", remoteIP(r.RemoteAddr), nil)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = w.Write([]byte(`{"result":"deny","error":"unauthorized"}`))
}

func (e *ExternalMQTTSource) isInternalIngestUser(username string) bool {
	if e.cfg == nil {
		return false
	}
	u := strings.TrimSpace(e.cfg.MQTTExternalUser)
	p := e.cfg.MQTTExternalPassword
	if u == "" || p == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(strings.TrimSpace(username)), []byte(u)) == 1
}

func (e *ExternalMQTTSource) isAllowedInternalIngestTopic(topic string) bool {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return false
	}
	for _, allowed := range resolveExternalTopics(e.cfg) {
		if topic == allowed {
			return true
		}
	}
	group := "iot-hub"
	if e.cfg != nil && strings.TrimSpace(e.cfg.MQTTExternalGroup) != "" {
		group = strings.TrimSpace(e.cfg.MQTTExternalGroup)
	}
	return strings.HasPrefix(topic, "$share/"+group+"/")
}

const maxInternalReplyTopicBytes = 512

func isAllowedInternalReplyTopic(topic string) bool {
	if len(topic) > maxInternalReplyTopicBytes || !utf8.ValidString(topic) {
		return false
	}
	for i := 0; i < len(topic); i++ {
		b := topic[i]
		if b <= 0x1f || b == 0x7f {
			return false
		}
	}
	topic = strings.TrimSpace(topic)
	if topic == "" || strings.ContainsAny(topic, "+#") {
		return false
	}
	switch {
	case strings.HasPrefix(topic, "devices/") && strings.HasSuffix(topic, "/telemetry/ack"):
		devID := strings.TrimSuffix(strings.TrimPrefix(topic, "devices/"), "/telemetry/ack")
		return devID != "" && !strings.Contains(devID, "/")
	case strings.HasPrefix(topic, "/sys/") && strings.HasSuffix(topic, "/thing/event/property/post_reply"):
		mid := strings.TrimSuffix(strings.TrimPrefix(topic, "/sys/"), "/thing/event/property/post_reply")
		parts := strings.Split(mid, "/")
		return len(parts) == 2 && parts[0] != "" && parts[1] != ""
	case strings.HasPrefix(topic, "$sys/") && strings.HasSuffix(topic, "/thing/property/post/reply"):
		mid := strings.TrimSuffix(strings.TrimPrefix(topic, "$sys/"), "/thing/property/post/reply")
		parts := strings.Split(mid, "/")
		return len(parts) == 2 && parts[0] != "" && parts[1] != ""
	case strings.HasPrefix(topic, "$oc/devices/"):
		rest := strings.TrimPrefix(topic, "$oc/devices/")
		parts := strings.SplitN(rest, "/", 6)
		return len(parts) == 6 &&
			parts[0] != "" &&
			parts[1] == "sys" &&
			parts[2] == "properties" &&
			parts[3] == "report" &&
			parts[4] == "response" &&
			parts[5] != "" &&
			!strings.HasPrefix(parts[5], "/") &&
			!strings.HasSuffix(parts[5], "/")
	case strings.HasPrefix(topic, "$thing/down/property/"):
		rest := strings.TrimPrefix(topic, "$thing/down/property/")
		parts := strings.Split(rest, "/")
		return len(parts) == 2 && parts[0] != "" && parts[1] != ""
	default:
		return false
	}
}

func (e *ExternalMQTTSource) isInternalIngestClient(ctx context.Context, req brokerCallbackReq) bool {
	if !e.isInternalIngestUser(req.Username) {
		return false
	}
	cid := strings.TrimSpace(req.ClientID)
	if !strings.HasPrefix(cid, "iot-hub-ingest-") {
		return false
	}
	if _, tracked := e.deviceForClient(cid); tracked {
		return false
	}
	if e.cache != nil {
		if _, ok := e.cache.GetDevice(cid); ok {
			return false
		}
	}
	if e.store != nil {
		if dev, err := e.store.GetDevice(ctx, cid); err == nil && dev != nil {
			return false
		}
	}
	return true
}

func (e *ExternalMQTTSource) handleBrokerAuth(w http.ResponseWriter, r *http.Request) {
	if !e.verifyWebhookSecret(r) {
		e.rejectUnauthorizedWebhook(w, r)
		return
	}

	req, err := readBrokerCallbackReq(r)
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"result":"deny"}`))
		return
	}

	// Allow iot-hub's own shared-subscription ingest client when configured with credentials.
	// Never fall through to device VerifyMQTT/clientID auth for the reserved internal ingest username.
	if e.isInternalIngestUser(req.Username) {
		expectedPass := ""
		if e.cfg != nil {
			expectedPass = e.cfg.MQTTExternalPassword
		}
		if expectedPass == "" || req.Password == "" ||
			subtle.ConstantTimeCompare([]byte(req.Password), []byte(expectedPass)) != 1 {
			if e.metrics != nil {
				e.metrics.RecordAuthDenied()
			}
			e.recordAudit(req.ClientID, "broker_auth", "internal_ingest", req.Username, "denied", remoteIP(r.RemoteAddr), map[string]any{
				"username": req.Username,
				"error":    "invalid internal ingest credentials",
			})
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"result":"deny"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"result":"allow"}`))
		return
	}

	if e.auth == nil {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"result":"deny"}`))
		return
	}

	dev, ok, verifyErr := e.auth.VerifyMQTT(r.Context(), req.ClientID, req.Username, req.Password)
	if !ok || dev == nil {
		if e.metrics != nil {
			e.metrics.RecordAuthDenied()
		}
		e.recordAudit(req.ClientID, "broker_auth", "device", req.ClientID, "denied", remoteIP(r.RemoteAddr), map[string]any{
			"username": req.Username,
			"error":    errString(verifyErr),
		})
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"result":"deny"}`))
		return
	}

	e.trackClient(req.ClientID, dev.ID)
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"result":    "allow",
		"device_id": dev.ID,
	})
}

func (e *ExternalMQTTSource) handleBrokerACL(w http.ResponseWriter, r *http.Request) {
	if !e.verifyWebhookSecret(r) {
		e.rejectUnauthorizedWebhook(w, r)
		return
	}

	req, err := readBrokerCallbackReq(r)
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"result":"deny"}`))
		return
	}

	isPub := isPublishAction(req.Action, req.Access)
	isSub := isSubscribeAction(req.Action, req.Access)

	// Allow iot-hub's own ingest subscriber (iot-hub-ingest-* and not a regular device)
	// to subscribe to its configured shared topics and publish ONLY strict Stage 2 reply topics.
	if e.isInternalIngestUser(req.Username) {
		if !e.isInternalIngestClient(r.Context(), req) {
			if e.metrics != nil {
				e.metrics.RecordACLDenied()
			}
			e.recordAudit(req.ClientID, "broker_acl_internal_client_denied", "topic", req.Topic, "denied", remoteIP(r.RemoteAddr), map[string]any{
				"username": req.Username,
			})
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"result":"deny"}`))
			return
		}
		if !isPub && isSub && e.isAllowedInternalIngestTopic(req.Topic) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"result":"allow"}`))
			return
		}
		if isPub {
			if !isSub && isAllowedInternalReplyTopic(req.Topic) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"result":"allow"}`))
				return
			}
			if e.metrics != nil {
				e.metrics.RecordACLDenied()
			}
			e.recordAudit(req.Username, "broker_acl_publish", "topic", req.Topic, "denied", remoteIP(r.RemoteAddr), nil)
		}
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"result":"deny"}`))
		return
	}

	if !isPub && !isSub {
		if e.metrics != nil {
			e.metrics.RecordACLDenied()
		}
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"result":"deny"}`))
		return
	}

	devID, tracked := e.deviceForClient(req.ClientID)
	if !tracked || devID == "" {
		if e.auth != nil {
			devID = e.auth.ResolveMQTTDeviceID(r.Context(), req.ClientID, req.Username)
		}
		if devID == "" {
			devID = resolveBrokerDeviceID(req.ClientID, req.Username)
		}
	}

	if devID == "" || e.auth == nil || !e.auth.IsAllowed(devID) {
		if e.metrics != nil {
			e.metrics.RecordACLDenied()
		}
		e.recordAudit(devID, "broker_acl_disabled", "topic", req.Topic, "denied", remoteIP(r.RemoteAddr), nil)
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"result":"deny"}`))
		return
	}
	if !tracked && strings.TrimSpace(req.ClientID) != "" {
		e.trackClient(req.ClientID, devID)
	}

	if isPub && (isAllowedInternalReplyTopic(req.Topic) || !e.auth.CheckExternalMQTTPublishACL(devID, req.Topic)) {
		if e.metrics != nil {
			e.metrics.RecordACLDenied()
		}
		e.recordAudit(devID, "broker_acl_publish", "topic", req.Topic, "denied", remoteIP(r.RemoteAddr), nil)
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"result":"deny"}`))
		return
	}

	if isSub && !checkMQTTSubscribeACL(devID, req.Topic) {
		if e.metrics != nil {
			e.metrics.RecordACLDenied()
		}
		e.recordAudit(devID, "broker_acl_subscribe", "topic", req.Topic, "denied", remoteIP(r.RemoteAddr), nil)
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"result":"deny"}`))
		return
	}

	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"result":"allow"}`))
}

type brokerCallbackReq struct {
	ClientID string `json:"clientid"`
	Username string `json:"username"`
	Password string `json:"password"`
	Topic    string `json:"topic"`
	Action   string `json:"action"`
	Access   any    `json:"access"`
}

func readBrokerCallbackReq(r *http.Request) (brokerCallbackReq, error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return brokerCallbackReq{}, err
	}
	var req brokerCallbackReq
	trimmed := strings.TrimSpace(string(body))
	if strings.HasPrefix(trimmed, "{") {
		if err := json.Unmarshal(body, &req); err != nil {
			return brokerCallbackReq{}, err
		}
		return req, nil
	}

	// Support URL-encoded POST form bodies (NanoMQ / Mosquitto webhooks) and query params.
	vals := make(url.Values)
	if r.URL != nil {
		for k, vs := range r.URL.Query() {
			vals[k] = vs
		}
	}
	if trimmed != "" {
		parsed, parseErr := url.ParseQuery(trimmed)
		if parseErr != nil {
			return brokerCallbackReq{}, parseErr
		}
		for k, vs := range parsed {
			vals[k] = vs
		}
	}
	req.ClientID = firstFormVal(vals, "clientid", "client_id")
	req.Username = firstFormVal(vals, "username")
	req.Password = firstFormVal(vals, "password")
	req.Topic = firstFormVal(vals, "topic")
	req.Action = firstFormVal(vals, "action")
	if acc := firstFormVal(vals, "access"); acc != "" {
		req.Access = acc
	}
	return req, nil
}

func firstFormVal(vals url.Values, keys ...string) string {
	for _, k := range keys {
		if v := vals.Get(k); v != "" {
			return v
		}
	}
	return ""
}

func resolveExternalTopics(cfg *config.Config) []string {
	group := "iot-hub"
	if cfg != nil && strings.TrimSpace(cfg.MQTTExternalGroup) != "" {
		group = strings.TrimSpace(cfg.MQTTExternalGroup)
	}
	// Bundled MIT NanoMQ 0.22.8 already matches $oc/#, $sys/#, and $thing/# with '#'
	// (subscribing to both '#' and '$oc/#' causes 2x duplicate delivery on NanoMQ).
	// Operators using strict MQTT 3.1.1/5.0 brokers (Mosquitto/VerneMQ/EMQX) can explicitly set
	// IOT_MQTT_EXTERNAL_TOPICS=$share/<group>/#,$share/<group>/$oc/#,$share/<group>/$sys/#,$share/<group>/$thing/#.
	defaultTopics := []string{"$share/" + group + "/#"}
	if cfg == nil || len(cfg.MQTTExternalTopics) == 0 {
		return defaultTopics
	}

	seen := make(map[string]struct{}, len(cfg.MQTTExternalTopics))
	out := make([]string, 0, len(cfg.MQTTExternalTopics))
	for _, entry := range cfg.MQTTExternalTopics {
		for _, raw := range strings.Split(entry, ",") {
			t := strings.TrimSpace(raw)
			if t == "" {
				continue
			}
			t = strings.ReplaceAll(t, "<group>", group)
			t = strings.ReplaceAll(t, "{group}", group)
			if _, dup := seen[t]; dup {
				continue
			}
			seen[t] = struct{}{}
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return defaultTopics
	}
	return out
}

func buildExternalClientID(instanceID string, cleanSession ...bool) string {
	cleanSess := true
	if len(cleanSession) > 0 {
		cleanSess = cleanSession[0]
	}
	var clean strings.Builder
	for _, r := range strings.TrimSpace(instanceID) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			clean.WriteRune(r)
		} else {
			clean.WriteByte('-')
		}
		if clean.Len() >= 32 {
			break
		}
	}
	inst := strings.Trim(clean.String(), "-")
	if inst != "" {
		if !cleanSess {
			return "iot-hub-ingest-" + inst
		}
		var rnd [4]byte
		if _, err := rand.Read(rnd[:]); err != nil {
			return fmt.Sprintf("iot-hub-ingest-%s-%x", inst, time.Now().UnixNano())
		}
		return fmt.Sprintf("iot-hub-ingest-%s-%s", inst, hex.EncodeToString(rnd[:]))
	}
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return fmt.Sprintf("iot-hub-ingest-%x", time.Now().UnixNano())
	}
	return fmt.Sprintf("iot-hub-ingest-%s", hex.EncodeToString(rnd[:]))
}

// extractDeviceIDFromTopic extracts the device ID from standard IoT-Hub / cloud MQTT publish topics
// when messages arrive via an external broker shared subscription (where publisher clientID is unavailable).
func extractDeviceIDFromTopic(topic string) string {
	topic = strings.TrimSpace(topic)
	if topic == "" || strings.HasPrefix(topic, "$SYS/") || topic == "$SYS" {
		return ""
	}
	switch {
	case strings.HasPrefix(topic, "$oc/devices/"):
		return strings.TrimSpace(strings.SplitN(strings.TrimPrefix(topic, "$oc/devices/"), "/", 2)[0])
	case strings.HasPrefix(topic, "/sys/"):
		parts := strings.SplitN(strings.TrimPrefix(topic, "/sys/"), "/", 3)
		if len(parts) >= 2 {
			return strings.TrimSpace(parts[1])
		}
	case strings.HasPrefix(topic, "$sys/"):
		parts := strings.SplitN(strings.TrimPrefix(topic, "$sys/"), "/", 3)
		if len(parts) >= 2 {
			return strings.TrimSpace(parts[1])
		}
	case strings.HasPrefix(topic, "$dp/"):
		return strings.TrimSpace(strings.SplitN(strings.TrimPrefix(topic, "$dp/"), "/", 2)[0])
	case strings.HasPrefix(topic, "$thing/up/property/"):
		parts := strings.Split(strings.Trim(strings.TrimPrefix(topic, "$thing/up/property/"), "/"), "/")
		if len(parts) >= 2 {
			return strings.TrimSpace(parts[1])
		}
	case strings.HasPrefix(topic, "iot/v1/devices/"):
		return strings.TrimSpace(strings.SplitN(strings.TrimPrefix(topic, "iot/v1/devices/"), "/", 2)[0])
	case strings.HasPrefix(topic, "iot/devices/"):
		return strings.TrimSpace(strings.SplitN(strings.TrimPrefix(topic, "iot/devices/"), "/", 2)[0])
	case strings.HasPrefix(topic, "devices/"):
		return strings.TrimSpace(strings.SplitN(strings.TrimPrefix(topic, "devices/"), "/", 2)[0])
	case strings.HasPrefix(topic, "telemetry/"):
		return strings.TrimSpace(strings.SplitN(strings.TrimPrefix(topic, "telemetry/"), "/", 2)[0])
	case strings.HasPrefix(topic, "ctwing/"):
		return strings.TrimSpace(strings.SplitN(strings.TrimPrefix(topic, "ctwing/"), "/", 2)[0])
	case strings.HasPrefix(topic, "aep/"):
		return strings.TrimSpace(strings.SplitN(strings.TrimPrefix(topic, "aep/"), "/", 2)[0])
	case strings.HasPrefix(topic, "up/data/"):
		return strings.TrimSpace(strings.SplitN(strings.TrimPrefix(topic, "up/data/"), "/", 2)[0])
	case strings.HasPrefix(topic, "jt808/"):
		return strings.TrimSpace(strings.SplitN(strings.TrimPrefix(topic, "jt808/"), "/", 2)[0])
	case strings.HasPrefix(topic, "ntrip/"):
		return strings.TrimSpace(strings.SplitN(strings.TrimPrefix(topic, "ntrip/"), "/", 2)[0])
	case strings.HasPrefix(topic, "jetlinks/"):
		return strings.TrimSpace(strings.SplitN(strings.TrimPrefix(topic, "jetlinks/"), "/", 2)[0])
	}
	return ""
}

func resolveBrokerDeviceID(clientID, username string) string {
	username = strings.TrimSpace(username)
	clientID = strings.TrimSpace(clientID)
	if parts := strings.Split(clientID, "_"); len(parts) >= 4 {
		n := len(parts)
		if (parts[n-3] == "0" || parts[n-3] == "1") && (parts[n-2] == "0" || parts[n-2] == "1") && len(parts[n-1]) == 10 {
			return strings.Join(parts[:n-3], "_")
		}
	}
	if strings.Contains(username, "&") {
		return strings.TrimSpace(strings.SplitN(username, "&", 2)[0])
	}
	if username != "" {
		return username
	}
	return clientID
}

func isPublishAction(action string, access any) bool {
	act := strings.ToLower(strings.TrimSpace(action))
	if act == "publish" || act == "pub" || act == "write" || act == "pubsub" || act == "all" {
		return true
	}
	switch v := access.(type) {
	case string:
		s := strings.ToLower(strings.TrimSpace(v))
		return s == "publish" || s == "pub" || s == "write" || s == "pubsub" || s == "all" || s == "2" || s == "3"
	case float64:
		return int(v) == 2 || int(v) == 3
	case int:
		return v == 2 || v == 3
	}
	return false
}

func isSubscribeAction(action string, access any) bool {
	act := strings.ToLower(strings.TrimSpace(action))
	if act == "subscribe" || act == "sub" || act == "read" || act == "pubsub" || act == "all" {
		return true
	}
	switch v := access.(type) {
	case string:
		s := strings.ToLower(strings.TrimSpace(v))
		return s == "subscribe" || s == "sub" || s == "read" || s == "pubsub" || s == "all" || s == "1" || s == "3" || s == "4"
	case float64:
		return int(v) == 1 || int(v) == 3 || int(v) == 4
	case int:
		return v == 1 || v == 3 || v == 4
	}
	return false
}

func (e *ExternalMQTTSource) recordAudit(actor, action, targetType, targetID, result, ip string, detail map[string]any) {
	if e == nil || e.store == nil {
		return
	}
	e.auditQueue.enqueue(e.store, model.AuditLog{
		Actor:      actor,
		Action:     action,
		TargetType: targetType,
		TargetID:   targetID,
		Result:     result,
		RemoteIP:   ip,
		Detail:     detail,
	})
}
