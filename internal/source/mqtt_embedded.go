package source

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"iot-hub/internal/codec"
	"iot-hub/internal/config"
	"iot-hub/internal/security"
	"iot-hub/internal/store"
	"iot-hub/internal/model"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"
)

// EmbeddedMQTTSource embeds github.com/mochi-mqtt/server/v2 with per-device authentication,
// anti-spoofing Topic ACL enforcement, immediate KickDevice support, and backpressure propagation.
type EmbeddedMQTTSource struct {
	cfg     *config.Config
	auth    *security.DeviceAuthService
	tlsMgr  *security.TLSManager
	store         *store.Store
	cache         *store.Cache
	productLookup businessAckProductLookup
	codecs        *codec.Registry
	ingest  IngestFunc
	metrics SecurityMetrics

	serverMu      sync.RWMutex
	server        *mqtt.Server
	publishMu     sync.Mutex
	stopping      bool
	publishWG     sync.WaitGroup
	hook          *embeddedMQTTHook
	ackDispatcher *BusinessAckDispatcher
	auditQueue    boundedAuditQueue
}

// NewEmbeddedMQTTSource constructs an embedded mochi-mqtt source.
func NewEmbeddedMQTTSource(
	cfg *config.Config,
	auth *security.DeviceAuthService,
	tlsMgr *security.TLSManager,
	st *store.Store,
	cache *store.Cache,
	codecs *codec.Registry,
	ingest IngestFunc,
	metrics SecurityMetrics,
) *EmbeddedMQTTSource {
	var productLookup businessAckProductLookup
	if cache != nil {
		productLookup = cache
	}
	s := &EmbeddedMQTTSource{
		cfg:           cfg,
		auth:          auth,
		tlsMgr:        tlsMgr,
		store:         st,
		cache:         cache,
		productLookup: productLookup,
		codecs:        codecs,
		ingest:        ingest,
		metrics:       metrics,
	}
	s.hook = &embeddedMQTTHook{
		parent:     s,
		clientDev:  make(map[string]string),
		devClients: make(map[string]map[string]*mqtt.Client),
	}
	s.ackDispatcher = NewBusinessAckDispatcher(cfg, s, s.publishBusinessAck)
	return s
}

// ResolveProduct resolves product metadata from productLookup or cache for Business ACK eligibility.
func (s *EmbeddedMQTTSource) ResolveProduct(productID, protocol, tableName string) *model.Product {
	if s == nil {
		return nil
	}
	if s.productLookup != nil {
		return s.productLookup.ResolveProduct(productID, protocol, tableName)
	}
	if s.cache != nil {
		return s.cache.ResolveProduct(productID, protocol, tableName)
	}
	return nil
}

// BusinessAckStats returns the Stage 2 Business ACK dispatcher status and counters.
func (s *EmbeddedMQTTSource) BusinessAckStats() model.BusinessAckStatus {
	if s == nil || s.ackDispatcher == nil {
		return model.BusinessAckStatus{}
	}
	return s.ackDispatcher.Stats()
}

func (s *EmbeddedMQTTSource) getServer() *mqtt.Server {
	if s == nil {
		return nil
	}
	s.serverMu.RLock()
	srv := s.server
	s.serverMu.RUnlock()
	return srv
}

func (s *EmbeddedMQTTSource) publishBusinessAck(topic string, qos int, payload []byte) error {
	srv := s.getServer()
	if srv == nil {
		return errors.New("embedded mqtt server not running")
	}
	return srv.Publish(rewriteOneNETTopic(topic), payload, false, byte(qos))
}

func (s *EmbeddedMQTTSource) Name() string { return "mqtt_embedded" }

// Start launches the embedded MQTT broker on TCP (:1883), optional TLS (:8883), and optional WS (:8083).
func (s *EmbeddedMQTTSource) Start(ctx context.Context) error {
	srv := mqtt.New(&mqtt.Options{
		InlineClient: true,
	})
	s.publishMu.Lock()
	s.stopping = false
	s.publishMu.Unlock()
	s.serverMu.Lock()
	s.server = srv
	s.serverMu.Unlock()
	s.hook.ctx = ctx

	clearServer := func() {
		s.serverMu.Lock()
		if s.server == srv {
			s.server = nil
		}
		s.serverMu.Unlock()
	}

	if err := srv.AddHook(s.hook, nil); err != nil {
		clearServer()
		return err
	}

	if addr := strings.TrimSpace(s.cfg.MQTTAddr); addr != "" {
		tcp := listeners.NewTCP(listeners.Config{
			ID:      "mqtt-tcp",
			Address: addr,
		})
		if err := srv.AddListener(tcp); err != nil {
			clearServer()
			return err
		}
		slog.Info("embedded mqtt tcp listener configured", "addr", addr)
	}

	if addr := strings.TrimSpace(s.cfg.MQTTTLSAddr); addr != "" && s.tlsMgr != nil {
		tlsCfg := s.tlsMgr.ServerTLSConfig()
		if tlsCfg != nil {
			tlsCfg = tlsCfg.Clone()
			tlsCfg.NextProtos = []string{"mqtt"}
			tlsL := listeners.NewTCP(listeners.Config{
				ID:        "mqtt-tls",
				Address:   addr,
				TLSConfig: tlsCfg,
			})
			if err := srv.AddListener(tlsL); err != nil {
				clearServer()
				return err
			}
			slog.Info("embedded mqtt tls listener configured", "addr", addr)
		}
	}

	if addr := strings.TrimSpace(s.cfg.MQTTWSAddr); addr != "" {
		var wsTLS *tls.Config
		ws := listeners.NewWebsocket(listeners.Config{
			ID:        "mqtt-ws",
			Address:   addr,
			TLSConfig: wsTLS,
		})
		if err := srv.AddListener(ws); err != nil {
			clearServer()
			return err
		}
		slog.Info("embedded mqtt websocket listener configured", "addr", addr)
	}

	ackCtx, ackCancel := context.WithCancel(context.Background())
	var ackWG sync.WaitGroup
	if s.ackDispatcher != nil {
		ackWG.Add(1)
		go func() {
			defer ackWG.Done()
			s.ackDispatcher.Run(ackCtx)
		}()
	}
	stopAck := func() {
		ackCancel()
		ackWG.Wait()
	}

	errCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(); err != nil {
			errCh <- err
		}
	}()

	shutdown := func() {
		s.publishMu.Lock()
		s.stopping = true
		s.publishMu.Unlock()
		s.publishWG.Wait()
		stopAck()
		if s.ackDispatcher != nil && s.ackDispatcher.Stats().SentTotal > 0 {
			// Give mochi-mqtt's per-client writer goroutine a brief window to flush
			// freshly published Business ACK frames onto TCP sockets before srv.Close().
			time.Sleep(50 * time.Millisecond)
		}
		_ = srv.Close()
		clearServer()
	}

	select {
	case err := <-errCh:
		shutdown()
		return err
	case <-ctx.Done():
		shutdown()
		return nil
	}
}

// KickDevice immediately disconnects all active MQTT clients authenticated as deviceID.
func (s *EmbeddedMQTTSource) KickDevice(deviceID string) int {
	srv := s.getServer()
	if s == nil || srv == nil || s.hook == nil {
		return 0
	}
	clients := s.hook.popDeviceClients(deviceID)
	kicked := 0
	for _, cl := range clients {
		if cl != nil {
			_ = srv.DisconnectClient(cl, packets.ErrNotAuthorized)
			kicked++
		}
	}
	if kicked > 0 {
		slog.Info("kicked mqtt clients", "device_id", deviceID, "count", kicked)
	}
	return kicked
}

// KickDisallowed disconnects active embedded MQTT clients whose devices are no longer allowed.
func (s *EmbeddedMQTTSource) KickDisallowed(_ context.Context) int {
	if s == nil || s.auth == nil || s.hook == nil {
		return 0
	}
	s.hook.mu.RLock()
	devIDs := make([]string, 0, len(s.hook.devClients))
	for devID := range s.hook.devClients {
		devIDs = append(devIDs, devID)
	}
	s.hook.mu.RUnlock()

	kicked := 0
	for _, devID := range devIDs {
		if !s.auth.IsAllowed(devID) {
			kicked += s.KickDevice(devID)
		}
	}
	return kicked
}

type embeddedMQTTHook struct {
	mqtt.HookBase
	parent *EmbeddedMQTTSource
	ctx    context.Context

	mu         sync.RWMutex
	clientDev  map[string]string
	devClients map[string]map[string]*mqtt.Client
}

func (h *embeddedMQTTHook) ID() string { return "iot-hub-auth-acl-ingest" }

func (h *embeddedMQTTHook) Provides(b byte) bool {
	return bytes.Contains([]byte{
		mqtt.OnConnectAuthenticate,
		mqtt.OnPacketRead,
		mqtt.OnPacketEncode,
		mqtt.OnACLCheck,
		mqtt.OnPublish,
		mqtt.OnDisconnect,
	}, []byte{b})
}

const onenetTopicAliasPrefix = "onenet_dollar_sys/"

func restoreOneNETTopic(topic string) string {
	if strings.HasPrefix(topic, onenetTopicAliasPrefix) {
		return "$sys/" + strings.TrimPrefix(topic, onenetTopicAliasPrefix)
	}
	return topic
}

func rewriteOneNETTopic(topic string) string {
	if strings.HasPrefix(topic, "$sys/") {
		return onenetTopicAliasPrefix + strings.TrimPrefix(topic, "$sys/")
	}
	return topic
}

// OnPacketRead rewrites lowercase OneNET "$sys/" topics to an internal alias
// before mochi-mqtt's IsValidFilter silently drops "$SYS"-prefixed topics prior to OnACLCheck/OnPublish.
func (h *embeddedMQTTHook) OnPacketRead(cl *mqtt.Client, pk packets.Packet) (packets.Packet, error) {
	switch pk.FixedHeader.Type {
	case packets.Publish:
		pk.TopicName = rewriteOneNETTopic(pk.TopicName)
	case packets.Subscribe, packets.Unsubscribe:
		for i := range pk.Filters {
			pk.Filters[i].Filter = rewriteOneNETTopic(pk.Filters[i].Filter)
		}
	}
	return pk, nil
}

// OnPacketEncode restores internal OneNET topic aliases back to "$sys/" on outbound PUBLISH packets.
func (h *embeddedMQTTHook) OnPacketEncode(_ *mqtt.Client, pk packets.Packet) packets.Packet {
	if pk.FixedHeader.Type == packets.Publish {
		pk.TopicName = restoreOneNETTopic(pk.TopicName)
	}
	return pk
}

func (h *embeddedMQTTHook) OnConnectAuthenticate(cl *mqtt.Client, pk packets.Packet) bool {
	if cl == nil {
		return false
	}
	clientID := string(pk.Connect.ClientIdentifier)
	if clientID == "" {
		clientID = cl.ID
	}
	username := string(pk.Connect.Username)
	password := string(pk.Connect.Password)

	ctx := h.ctx
	if ctx == nil {
		ctx = context.Background()
	}

	dev, ok, err := h.parent.auth.VerifyMQTT(ctx, clientID, username, password)
	if !ok || dev == nil {
		if h.parent.metrics != nil {
			h.parent.metrics.RecordAuthDenied()
		}
		errMsg := ""
		if err != nil {
			errMsg = err.Error()
		}
		h.recordAudit(clientID, "mqtt_auth", "device", clientID, "denied", remoteIP(cl.Net.Remote), map[string]any{
			"username": username,
			"error":    errMsg,
		})
		return false
	}

	h.trackClient(cl, dev.ID)
	return true
}

func (h *embeddedMQTTHook) OnACLCheck(cl *mqtt.Client, topic string, write bool) bool {
	if cl == nil {
		return false
	}
	if cl.Net.Inline {
		return true
	}
	devID, ok := h.deviceForClient(cl.ID)
	if !ok || devID == "" {
		return false
	}
	logicalTopic := restoreOneNETTopic(topic)
	if !h.parent.auth.IsAllowed(devID) {
		if h.parent.metrics != nil {
			h.parent.metrics.RecordACLDenied()
		}
		h.recordAudit(devID, "mqtt_acl_disabled", "topic", logicalTopic, "denied", remoteIP(cl.Net.Remote), nil)
		return false
	}
	if write {
		if isAllowedInternalReplyTopic(logicalTopic) || !h.parent.auth.CheckMQTTPublishACL(devID, logicalTopic) {
			if h.parent.metrics != nil {
				h.parent.metrics.RecordACLDenied()
			}
			h.recordAudit(devID, "mqtt_acl_publish", "topic", logicalTopic, "denied", remoteIP(cl.Net.Remote), nil)
			return false
		}
		return true
	}
	if !checkMQTTSubscribeACL(devID, logicalTopic) {
		if h.parent.metrics != nil {
			h.parent.metrics.RecordACLDenied()
		}
		h.recordAudit(devID, "mqtt_acl_subscribe", "topic", logicalTopic, "denied", remoteIP(cl.Net.Remote), nil)
		return false
	}
	return true
}

func checkMQTTSubscribeACL(deviceID, topic string) bool {
	deviceID = strings.TrimSpace(deviceID)
	topic = strings.TrimSpace(topic)
	if deviceID == "" || topic == "" {
		return false
	}
	if topic == "$SYS" || strings.HasPrefix(topic, "$SYS/") ||
		topic == "#" || topic == "+" || strings.HasPrefix(topic, "+/") ||
		strings.HasPrefix(topic, "$share/") {
		return false
	}

	switch {
	case strings.HasPrefix(topic, "$oc/devices/"):
		rest := strings.TrimPrefix(topic, "$oc/devices/")
		seg := strings.SplitN(rest, "/", 2)[0]
		return seg == deviceID
	case strings.HasPrefix(topic, "/sys/"):
		rest := strings.TrimPrefix(topic, "/sys/")
		parts := strings.SplitN(rest, "/", 3)
		return len(parts) >= 2 && parts[0] != "" && parts[0] != "+" && parts[0] != "#" && parts[1] == deviceID
	case strings.HasPrefix(topic, "$sys/"):
		rest := strings.TrimPrefix(topic, "$sys/")
		parts := strings.SplitN(rest, "/", 3)
		return len(parts) >= 2 && parts[0] != "" && parts[0] != "+" && parts[0] != "#" && parts[1] == deviceID
	case strings.HasPrefix(topic, "$thing/"):
		rest := strings.TrimPrefix(topic, "$thing/")
		parts := strings.Split(strings.Trim(rest, "/"), "/")
		return len(parts) >= 4 &&
			(parts[0] == "down" || parts[0] == "up") &&
			parts[2] != "" && parts[2] != "+" && parts[2] != "#" &&
			parts[3] == deviceID
	case topic == "v1/devices/me" || strings.HasPrefix(topic, "v1/devices/me/"):
		return isAllowedThingsBoardSubscribeTopic(topic)
	case strings.HasPrefix(topic, "ctwing/"):
		return strings.SplitN(strings.TrimPrefix(topic, "ctwing/"), "/", 2)[0] == deviceID
	case strings.HasPrefix(topic, "iot/devices/"):
		return strings.SplitN(strings.TrimPrefix(topic, "iot/devices/"), "/", 2)[0] == deviceID
	case strings.HasPrefix(topic, "devices/"):
		return strings.SplitN(strings.TrimPrefix(topic, "devices/"), "/", 2)[0] == deviceID
	case strings.HasPrefix(topic, "telemetry/"):
		return strings.SplitN(strings.TrimPrefix(topic, "telemetry/"), "/", 2)[0] == deviceID
	case strings.HasPrefix(topic, "jt808/"):
		return strings.SplitN(strings.TrimPrefix(topic, "jt808/"), "/", 2)[0] == deviceID
	case strings.HasPrefix(topic, "cmd/"):
		return strings.SplitN(strings.TrimPrefix(topic, "cmd/"), "/", 2)[0] == deviceID
	case strings.HasPrefix(topic, "downlink/"):
		return strings.SplitN(strings.TrimPrefix(topic, "downlink/"), "/", 2)[0] == deviceID
	default:
		return topic == deviceID || strings.HasPrefix(topic, deviceID+"/")
	}
}

func isAllowedThingsBoardSubscribeTopic(topic string) bool {
	for _, prefix := range []string{
		"v1/devices/me/rpc/request/",
		"v1/devices/me/rpc/response/",
		"v1/devices/me/attributes/response/",
	} {
		if strings.HasPrefix(topic, prefix) {
			rest := strings.TrimPrefix(topic, prefix)
			return rest != "" && !strings.Contains(rest, "#") && !strings.Contains(rest, "/")
		}
	}
	return false
}

func (h *embeddedMQTTHook) OnPublish(cl *mqtt.Client, pk packets.Packet) (packets.Packet, error) {
	if cl == nil {
		return pk, nil
	}
	if cl.Net.Inline {
		return pk, nil
	}
	h.parent.publishMu.Lock()
	if h.parent.stopping {
		h.parent.publishMu.Unlock()
		return pk, packets.ErrRejectPacket
	}
	h.parent.publishWG.Add(1)
	h.parent.publishMu.Unlock()
	defer h.parent.publishWG.Done()

	logicalTopic := restoreOneNETTopic(pk.TopicName)
	if isAllowedInternalReplyTopic(logicalTopic) {
		if h.parent.metrics != nil {
			h.parent.metrics.RecordACLDenied()
		}
		return pk, packets.ErrRejectPacket
	}
	authDevID, ok := h.deviceForClient(cl.ID)
	if !ok || authDevID == "" {
		if h.parent.metrics != nil {
			h.parent.metrics.RecordAuthDenied()
		}
		return pk, packets.ErrRejectPacket
	}
	if !h.parent.auth.IsAllowed(authDevID) {
		if h.parent.metrics != nil {
			h.parent.metrics.RecordAuthDenied()
		}
		h.recordAudit(authDevID, "mqtt_publish_disabled", "topic", logicalTopic, "denied", remoteIP(cl.Net.Remote), nil)
		if srv := h.parent.getServer(); srv != nil {
			go func() {
				_ = srv.DisconnectClient(cl, packets.ErrNotAuthorized)
			}()
		}
		return pk, packets.ErrRejectPacket
	}

	var productID, tableName, explicitCodec, devProto string
	if h.parent.cache != nil {
		if dev, exists := h.parent.cache.GetDevice(authDevID); exists {
			productID = dev.ProductID
			devProto = dev.Protocol
		}
	}
	if prod := h.parent.ResolveProduct(productID, devProto, ""); prod != nil {
		productID = prod.ID
		tableName = prod.TableName
		explicitCodec = prod.DefaultCodec
	}

	protoHint := devProto
	if protoHint == "" {
		protoHint = "mqtt"
	}
	decodeCtx := codec.DecodeContext{
		DeviceID:      authDevID,
		ProductID:     productID,
		TableName:     tableName,
		Topic:         logicalTopic,
		ExplicitCodec: explicitCodec,
		ProtocolHint:  protoHint,
		RecvTS:        time.Now().UTC(),
	}
	events, err := h.parent.codecs.Decode(decodeCtx, pk.Payload)
	if err != nil {
		slog.Debug("mqtt decode failed", "device_id", authDevID, "topic", logicalTopic, "err", err)
		return pk, packets.ErrRejectPacket
	}
	for i := range events {
		events[i].DeviceID = authDevID
	}

	baseCtx := h.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ingestCtx, cancel := context.WithTimeout(context.WithoutCancel(baseCtx), 15*time.Second)
	defer cancel()
	res, err := h.parent.ingest(ingestCtx, events)
	if err != nil {
		slog.Warn("mqtt ingest failed; rejecting packet", "device_id", authDevID, "topic", logicalTopic, "err", err)
		return pk, packets.ErrRejectPacket
	}
	if h.parent.ackDispatcher != nil {
		h.parent.ackDispatcher.EnqueueEvents(events, res)
	}

	return pk, nil
}

func (h *embeddedMQTTHook) OnDisconnect(cl *mqtt.Client, err error, expire bool) {
	if cl == nil {
		return
	}
	h.untrackClient(cl)
}

func (h *embeddedMQTTHook) trackClient(cl *mqtt.Client, devID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if prevDev, exists := h.clientDev[cl.ID]; exists && prevDev != devID {
		if m, ok := h.devClients[prevDev]; ok {
			delete(m, cl.ID)
			if len(m) == 0 {
				delete(h.devClients, prevDev)
			}
		}
	}
	h.clientDev[cl.ID] = devID
	m, ok := h.devClients[devID]
	if !ok {
		m = make(map[string]*mqtt.Client)
		h.devClients[devID] = m
	}
	m[cl.ID] = cl
}

func (h *embeddedMQTTHook) untrackClient(cl *mqtt.Client) {
	if cl == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	devID, ok := h.clientDev[cl.ID]
	if !ok {
		return
	}
	if m, exists := h.devClients[devID]; exists {
		if cur, has := m[cl.ID]; has && cur != cl {
			// A newer connection with the same ClientID already replaced this client.
			return
		}
		delete(m, cl.ID)
		if len(m) == 0 {
			delete(h.devClients, devID)
		}
	}
	delete(h.clientDev, cl.ID)
}

func (h *embeddedMQTTHook) deviceForClient(clientID string) (string, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	devID, ok := h.clientDev[clientID]
	return devID, ok
}

func (h *embeddedMQTTHook) popDeviceClients(devID string) []*mqtt.Client {
	h.mu.Lock()
	defer h.mu.Unlock()
	m, ok := h.devClients[devID]
	if !ok || len(m) == 0 {
		return nil
	}
	out := make([]*mqtt.Client, 0, len(m))
	for cid, cl := range m {
		delete(h.clientDev, cid)
		out = append(out, cl)
	}
	delete(h.devClients, devID)
	return out
}

func (h *embeddedMQTTHook) recordAudit(actor, action, targetType, targetID, result, ip string, detail map[string]any) {
	if h == nil || h.parent == nil || h.parent.store == nil {
		return
	}
	h.parent.auditQueue.enqueue(h.parent.store, model.AuditLog{
		Actor:      actor,
		Action:     action,
		TargetType: targetType,
		TargetID:   targetID,
		Result:     result,
		RemoteIP:   ip,
		Detail:     detail,
	})
}

func remoteIP(addr string) string {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err == nil && host != "" {
		return host
	}
	return strings.TrimSpace(addr)
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, security.ErrDeviceDisabled) {
		return "disabled"
	}
	if errors.Is(err, security.ErrDeviceNotFound) {
		return "unregistered"
	}
	return err.Error()
}
