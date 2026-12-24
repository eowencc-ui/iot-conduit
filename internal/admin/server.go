package admin

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"net/netip"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"iot-hub/internal/config"
	"iot-hub/internal/model"
	"iot-hub/internal/pipeline"
	"iot-hub/internal/security"
	"iot-hub/internal/sink"
	"iot-hub/internal/source"
	"iot-hub/internal/store"
)

//go:embed static/*
var staticEmbedFS embed.FS

const (
	clusterEventCacheReload       = "cache_reload"
	clusterEventSinkReload        = "sink_reload"
	clusterEventKickDevice        = "kick_device"
	clusterEventInvalidateTable   = "invalidate_table"
	clusterEventInvalidateBacklog = "invalidate_backlog"
	clusterEventSessionRevoke     = "session_revoke"
	clusterEventTLSReload            = "tls_reload"
	clusterKickOnlyPrefix            = "kick_only:"
	maxClusterTargetIDLen            = 512
	maxClusterKickChunksBeforeReload = 20
)

var staticJSFilenameRe = regexp.MustCompile(`^[a-z0-9_-]+\.js$`)

type routeOutboxStore interface {
	GetRoute(ctx context.Context, id string) (*model.Route, error)
	GetSink(ctx context.Context, id string) (*model.Sink, error)
	UpdateRouteWithOrphanProtection(ctx context.Context, r model.Route) (*model.Route, *store.OrphanSinkSummary, error)
	ListOutbox(ctx context.Context, sinkID, status string, limit int) ([]model.OutboxItem, error)
}

type productStore interface {
	GetProduct(ctx context.Context, id string) (*model.Product, error)
	UpsertProduct(ctx context.Context, p model.Product, localPGEnabled *bool) (*model.Product, []string, error)
	UpdateProduct(ctx context.Context, id string, upd store.ProductUpdate) (*model.Product, []string, bool, error)
}

// Server provides the embedded offline Ops Console, Admin REST APIs,
// and strictly GET-only downstream Read-Only APIs on AdminAddr (:8088).
type Server struct {
	cfg                      *config.Config
	store                    *store.Store
	routeStore               routeOutboxStore
	productStore             productStore
	cache                    *store.Cache
	auth                     *security.DeviceAuthService
	tlsMgr                   *security.TLSManager
	sinkMgr                  *sink.Manager
	ingester                 *pipeline.Ingester
	outbox                   *pipeline.OutboxDispatcher
	kickReg                  *source.KickRegistry
	extMQTT                  *source.ExternalMQTTSource
	hooksMu                  sync.RWMutex
	invalidateBacklogFn      func(sinkID string)
	invalidateEnsuredTableFn func(tableName string)
	clusterPublishFn         func(ctx context.Context, eventType, targetID string)
	timescaleStatusFn        func(ctx context.Context) any
	clusterStatusFn          func() any
	clusterReplicasFn        func(ctx context.Context) ([]ClusterReplicaSnapshot, error)
	spoolStatsFn             func() model.MQTTSpoolStatus
	reloadSinksFn            func(ctx context.Context) error
	mqttSpoolDLQListFn       func(limit int) (any, error)
	mqttSpoolDLQReplayFn     func(ids []string) (int, error)
	mqttSpoolDLQDeleteFn     func(ids []string) (int, error)
	instanceID               string
	trustedProxies           []netip.Prefix
	sessionKey               []byte
	sessionEpoch             atomic.Uint64
	auditOnce                sync.Once
	auditCh                  chan model.AuditLog
	auditDropMu              sync.Mutex
	auditLastDrop            time.Time
	auditDropped             atomic.Uint64
	loginLimiter             *ipRateLimiter
	overviewMu               sync.Mutex
	overviewCache            *overviewDBSnapshot
	overviewInFlight         *overviewSnapshotCall
	overviewGen              uint64
	staticAssets             map[string]*cachedStaticAsset
	mux                      *http.ServeMux
	handler                  http.Handler
}

type cachedStaticAsset struct {
	contentType string
	raw         []byte
	gzipped     []byte
	etag        string
}

// NewServer constructs and wires the Admin HTTP server.
func NewServer(
	cfg *config.Config,
	st *store.Store,
	cache *store.Cache,
	auth *security.DeviceAuthService,
	tlsMgr *security.TLSManager,
	sinkMgr *sink.Manager,
	ingester *pipeline.Ingester,
	outbox *pipeline.OutboxDispatcher,
	kickReg *source.KickRegistry,
	extMQTT *source.ExternalMQTTSource,
) *Server {
	if cfg == nil {
		cfg = &config.Config{}
	}
	// Derive deterministic session key from MasterKey+AdminPassword+AdminAPIToken when
	// non-default credentials are configured so sessions survive restarts; otherwise use
	// an ephemeral random 32-byte key to prevent static cookie forgery.
	mk := strings.TrimSpace(cfg.MasterKey)
	ap := strings.TrimSpace(cfg.AdminPassword)
	at := strings.TrimSpace(cfg.AdminAPIToken)
	var sessionKey []byte
	if mk == "" && at == "" && (ap == "" || ap == "admin123") {
		sessionKey = make([]byte, 32)
		_, _ = rand.Read(sessionKey)
	} else {
		seed := mk + "|" + ap + "|" + at
		sum := sha256.Sum256([]byte("iot-hub-session:" + seed))
		sessionKey = sum[:]
	}

	var trustedProxies []netip.Prefix
	if len(cfg.TrustedProxies) > 0 {
		trustedProxies = parseTrustedProxies(cfg.TrustedProxies)
	}
	instanceID := strings.TrimSpace(cfg.ClusterInstanceID)
	if instanceID == "" {
		instanceID = "local"
	}

	staticSub, _ := fs.Sub(staticEmbedFS, "static")
	s := &Server{
		cfg:            cfg,
		store:          st,
		cache:          cache,
		auth:           auth,
		tlsMgr:         tlsMgr,
		sinkMgr:        sinkMgr,
		ingester:       ingester,
		outbox:         outbox,
		kickReg:        kickReg,
		extMQTT:        extMQTT,
		instanceID:     instanceID,
		trustedProxies: trustedProxies,
		sessionKey:     sessionKey,
		loginLimiter:   newIPRateLimiter(10, time.Minute),
		staticAssets:   loadStaticAssets(staticSub),
		mux:            http.NewServeMux(),
	}
	if st != nil {
		s.routeStore = st
		s.productStore = st
	}
	s.registerRoutes()
	s.handler = s.withSecurityHeaders(s.mux)
	s.ensureAuditWorker()
	if st != nil && st.Pool() != nil {
		initCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		s.SyncSessionEpoch(initCtx)
		cancel()
	}
	return s
}

// ---------- Lifecycle & Integration Hooks ----------

// SetBacklogInvalidator injects a callback to clear cached sink outbox backlog estimates on admin mutations.
func (s *Server) SetBacklogInvalidator(fn func(sinkID string)) {
	s.hooksMu.Lock()
	s.invalidateBacklogFn = fn
	s.hooksMu.Unlock()
}

// SetEnsuredTableInvalidator injects a callback to evict ensured wide-table cache entries when local PG changes.
func (s *Server) SetEnsuredTableInvalidator(fn func(tableName string)) {
	s.hooksMu.Lock()
	s.invalidateEnsuredTableFn = fn
	s.hooksMu.Unlock()
}

// SetClusterPublisher injects a callback fired after admin state mutations to broadcast cluster bus events.
func (s *Server) SetClusterPublisher(fn func(ctx context.Context, eventType, targetID string)) {
	s.hooksMu.Lock()
	s.clusterPublishFn = fn
	s.hooksMu.Unlock()
}

// SetTimescaleStatusFn injects an optional callback returning TimescaleDB status for GET /api/v1/admin/overview.
func (s *Server) SetTimescaleStatusFn(fn func(ctx context.Context) any) {
	s.hooksMu.Lock()
	s.timescaleStatusFn = fn
	s.hooksMu.Unlock()
}

// SetClusterStatusFn injects an optional callback returning multi-instance cluster status for GET /api/v1/admin/overview.
func (s *Server) SetClusterStatusFn(fn func() any) {
	s.hooksMu.Lock()
	s.clusterStatusFn = fn
	s.hooksMu.Unlock()
}

func (s *Server) getTimescaleStatusFn() func(ctx context.Context) any {
	s.hooksMu.RLock()
	fn := s.timescaleStatusFn
	s.hooksMu.RUnlock()
	return fn
}

func (s *Server) getClusterStatusFn() func() any {
	s.hooksMu.RLock()
	fn := s.clusterStatusFn
	s.hooksMu.RUnlock()
	return fn
}

// SetClusterReplicasFn injects an optional callback returning active cluster replica snapshots for GET /api/v1/admin/overview.
func (s *Server) SetClusterReplicasFn(fn func(ctx context.Context) ([]ClusterReplicaSnapshot, error)) {
	s.hooksMu.Lock()
	s.clusterReplicasFn = fn
	s.hooksMu.Unlock()
}

func (s *Server) getClusterReplicasFn() func(ctx context.Context) ([]ClusterReplicaSnapshot, error) {
	s.hooksMu.RLock()
	fn := s.clusterReplicasFn
	s.hooksMu.RUnlock()
	return fn
}

// SetSpoolStatsFn injects an optional callback returning live MQTT compensation spool stats.
func (s *Server) SetSpoolStatsFn(fn func() model.MQTTSpoolStatus) {
	s.hooksMu.Lock()
	s.spoolStatsFn = fn
	s.hooksMu.Unlock()
}

func (s *Server) currentInstanceID() string {
	if s == nil {
		return "local"
	}
	if strings.TrimSpace(s.instanceID) != "" {
		return s.instanceID
	}
	if s.cfg != nil && strings.TrimSpace(s.cfg.ClusterInstanceID) != "" {
		return strings.TrimSpace(s.cfg.ClusterInstanceID)
	}
	return "local"
}

func (s *Server) currentSpoolStats() model.MQTTSpoolStatus {
	if s == nil {
		return model.MQTTSpoolStatus{}
	}
	s.hooksMu.RLock()
	fn := s.spoolStatsFn
	s.hooksMu.RUnlock()
	if fn != nil {
		return fn()
	}
	if s.extMQTT != nil {
		return s.extMQTT.SpoolStats()
	}
	return model.MQTTSpoolStatus{}
}

// SetMQTTSpoolDLQHooks injects optional callbacks for inspecting, replaying, and deleting
// external MQTT compensation spool dead-letter entries via the Admin API.
func (s *Server) SetMQTTSpoolDLQHooks(
	listFn func(limit int) (any, error),
	replayFn func(ids []string) (int, error),
	deleteFn func(ids []string) (int, error),
) {
	s.hooksMu.Lock()
	s.mqttSpoolDLQListFn = listFn
	s.mqttSpoolDLQReplayFn = replayFn
	s.mqttSpoolDLQDeleteFn = deleteFn
	s.hooksMu.Unlock()
}

func (s *Server) getMQTTSpoolDLQHooks() (
	listFn func(limit int) (any, error),
	replayFn func(ids []string) (int, error),
	deleteFn func(ids []string) (int, error),
) {
	s.hooksMu.RLock()
	listFn = s.mqttSpoolDLQListFn
	replayFn = s.mqttSpoolDLQReplayFn
	deleteFn = s.mqttSpoolDLQDeleteFn
	s.hooksMu.RUnlock()
	return listFn, replayFn, deleteFn
}

func chunkCommaTargetIDs(targetID string, maxLen int) []string {
	if maxLen <= 0 {
		maxLen = maxClusterTargetIDLen
	}
	parts := strings.Split(targetID, ",")
	var chunks []string
	var cur strings.Builder
	for _, raw := range parts {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if cur.Len() == 0 {
			cur.WriteString(id)
			continue
		}
		if cur.Len()+1+len(id) <= maxLen {
			cur.WriteByte(',')
			cur.WriteString(id)
		} else {
			chunks = append(chunks, cur.String())
			cur.Reset()
			cur.WriteString(id)
		}
	}
	if cur.Len() > 0 {
		chunks = append(chunks, cur.String())
	}
	return chunks
}

func (s *Server) publishClusterEvent(ctx context.Context, eventType, targetID string) {
	s.hooksMu.RLock()
	fn := s.clusterPublishFn
	s.hooksMu.RUnlock()
	if fn == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()

	if eventType == clusterEventKickDevice && len(targetID) > maxClusterTargetIDLen {
		chunkMax := maxClusterTargetIDLen - len(clusterKickOnlyPrefix)
		chunks := chunkCommaTargetIDs(targetID, chunkMax)
		if len(chunks) > 0 {
			fn(pubCtx, clusterEventCacheReload, "batch_kick")
		}
		for _, chunk := range chunks {
			fn(pubCtx, eventType, clusterKickOnlyPrefix+chunk)
		}
		return
	}
	if len(targetID) > maxClusterTargetIDLen {
		trimmed := targetID[:maxClusterTargetIDLen]
		if idx := strings.LastIndex(trimmed, ","); idx > 0 {
			trimmed = trimmed[:idx]
		}
		targetID = trimmed
	}
	fn(pubCtx, eventType, targetID)
}

func (s *Server) invalidateBacklog(ctx context.Context, sinkID string) {
	s.invalidateOverviewCache()
	s.hooksMu.RLock()
	fn := s.invalidateBacklogFn
	s.hooksMu.RUnlock()
	if fn != nil {
		fn(sinkID)
	}
	s.publishClusterEvent(ctx, clusterEventInvalidateBacklog, sinkID)
}

func (s *Server) invalidateEnsuredTable(ctx context.Context, tableName string) {
	s.hooksMu.RLock()
	fn := s.invalidateEnsuredTableFn
	s.hooksMu.RUnlock()
	if fn != nil {
		fn(tableName)
	}
	if strings.TrimSpace(tableName) != "" {
		s.publishClusterEvent(ctx, clusterEventInvalidateTable, tableName)
	}
}

func (s *Server) reloadSinks(ctx context.Context) {
	s.hooksMu.RLock()
	fn := s.reloadSinksFn
	s.hooksMu.RUnlock()
	if fn != nil {
		if err := fn(ctx); err != nil {
			slog.Warn("outbox sink reload failed", "err", err)
		}
		return
	}
	if s.outbox != nil {
		if err := s.outbox.ReloadSinks(ctx); err != nil {
			slog.Warn("outbox reload failed", "err", err)
		}
	}
}

func (s *Server) kickDeviceAndBroadcast(ctx context.Context, deviceID string) int {
	kicked := 0
	if s.kickReg != nil {
		kicked = s.kickReg.KickDevice(deviceID)
	}
	s.publishClusterEvent(ctx, clusterEventKickDevice, deviceID)
	return kicked
}

// Handler returns the root HTTP handler (useful for tests).
func (s *Server) Handler() http.Handler {
	return s.handler
}

// Start runs the Admin HTTP server on cfg.AdminAddr until ctx is canceled.
func (s *Server) Start(ctx context.Context) error {
	addr := strings.TrimSpace(s.cfg.AdminAddr)
	if addr == "" {
		addr = ":8088"
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		slog.Info("admin console server listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(shutCtx)
	}
}

// ---------- Route Registration ----------

func (s *Server) registerRoutes() {
	// Embedded static assets (100% offline, zero external CDNs, gzip + ETag)
	s.mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		s.serveStaticAsset(w, r, "index.html")
	})
	s.mux.HandleFunc("GET /app.css", func(w http.ResponseWriter, r *http.Request) {
		s.serveStaticAsset(w, r, "app.css")
	})
	s.mux.HandleFunc("GET /app.js", func(w http.ResponseWriter, r *http.Request) {
		s.serveStaticAsset(w, r, "app.js")
	})
	s.mux.HandleFunc("GET /js/{file}", s.handleStaticJS)

	// Public APIs
	s.mux.HandleFunc("GET /api/v1/healthz", s.handleHealthz)
	s.mux.HandleFunc("POST /api/v1/admin/login", s.handleLogin)
	s.mux.HandleFunc("POST /api/v1/admin/logout", s.handleLogout)

	// External MQTT Broker Auth/ACL callbacks (when external mode is configured)
	if s.extMQTT != nil && strings.EqualFold(s.cfg.MQTTMode, "external") {
		s.extMQTT.MountAuthCallbacks(s.mux)
	}

	// Admin APIs
	s.mux.HandleFunc("GET /api/v1/admin/overview", s.requireAdmin(s.handleOverview))
	s.mux.HandleFunc("GET /api/v1/admin/products", s.requireAdmin(s.handleListProducts))
	s.mux.HandleFunc("POST /api/v1/admin/products", s.requireAdmin(s.handleUpsertProduct))
	s.mux.HandleFunc("POST /api/v1/admin/products/batch-delete", s.requireAdmin(s.handleBatchDeleteProducts))
	s.mux.HandleFunc("PUT /api/v1/admin/products/{id}", s.requireAdmin(s.handleUpdateProduct))
	s.mux.HandleFunc("DELETE /api/v1/admin/products/{id}", s.requireAdmin(s.handleDeleteProduct))
	s.mux.HandleFunc("PUT /api/v1/admin/products/{id}/properties", s.requireAdmin(s.handleUpdateProductProperties))
	s.mux.HandleFunc("GET /api/v1/admin/products/{id}/observed-properties", s.requireAdmin(s.handleObservedProductProperties))
	s.mux.HandleFunc("POST /api/v1/admin/products/{id}/promote-column", s.requireAdmin(s.handlePromoteColumn))

	s.mux.HandleFunc("GET /api/v1/admin/groups", s.requireAdmin(s.handleListGroups))
	s.mux.HandleFunc("POST /api/v1/admin/groups", s.requireAdmin(s.handleUpsertGroup))
	s.mux.HandleFunc("DELETE /api/v1/admin/groups/{id}", s.requireAdmin(s.handleDeleteGroup))

	s.mux.HandleFunc("GET /api/v1/admin/devices", s.requireAdmin(s.handleListDevices))
	s.mux.HandleFunc("POST /api/v1/admin/devices", s.requireAdmin(s.handleUpsertDevice))
	s.mux.HandleFunc("POST /api/v1/admin/devices/batch-group", s.requireAdmin(s.handleBatchUpdateDeviceGroup))
	s.mux.HandleFunc("POST /api/v1/admin/devices/batch-delete", s.requireAdmin(s.handleBatchDeleteDevices))
	s.mux.HandleFunc("PUT /api/v1/admin/devices/{id}", s.requireAdmin(s.handleUpdateDevice))
	s.mux.HandleFunc("DELETE /api/v1/admin/devices/{id}", s.requireAdmin(s.handleDeleteDevice))
	s.mux.HandleFunc("POST /api/v1/admin/devices/{id}/group", s.requireAdmin(s.handleUpdateDeviceGroup))
	s.mux.HandleFunc("GET /api/v1/admin/devices/{id}/shadow", s.requireAdmin(s.handleDeviceShadow))
	s.mux.HandleFunc("GET /api/v1/admin/devices/{id}/onboarding-guide", s.requireAdmin(s.handleDeviceOnboardingGuide))
	s.mux.HandleFunc("POST /api/v1/admin/devices/{id}/simulate", s.requireAdmin(s.handleSimulateIngest))
	s.mux.HandleFunc("POST /api/v1/admin/devices/{id}/status", s.requireAdmin(s.handleUpdateDeviceStatus))
	s.mux.HandleFunc("POST /api/v1/admin/devices/{id}/rotate-secret", s.requireAdmin(s.handleRotateSecret))
	s.mux.HandleFunc("POST /api/v1/admin/devices/{id}/cert", s.requireAdmin(s.handleIssueDeviceCert))

	s.mux.HandleFunc("GET /api/v1/admin/claim-tokens", s.requireAdmin(s.handleListClaimTokens))
	s.mux.HandleFunc("POST /api/v1/admin/claim-tokens", s.requireAdmin(s.handleCreateClaimToken))

	s.mux.HandleFunc("GET /api/v1/admin/sinks", s.requireAdmin(s.handleListSinks))
	s.mux.HandleFunc("POST /api/v1/admin/sinks", s.requireAdmin(s.handleCreateSink))
	s.mux.HandleFunc("POST /api/v1/admin/sinks/test-raw", s.requireAdmin(s.handleTestRawSink))
	s.mux.HandleFunc("POST /api/v1/admin/sinks/inspect-schema", s.requireAdmin(s.handleInspectSinkSchema))
	s.mux.HandleFunc("PUT /api/v1/admin/sinks/{id}", s.requireAdmin(s.handleUpdateSink))
	s.mux.HandleFunc("DELETE /api/v1/admin/sinks/{id}", s.requireAdmin(s.handleDeleteSink))
	s.mux.HandleFunc("POST /api/v1/admin/sinks/{id}/test", s.requireAdmin(s.handleTestSink))

	s.mux.HandleFunc("GET /api/v1/admin/routes", s.requireAdmin(s.handleListRoutes))
	s.mux.HandleFunc("POST /api/v1/admin/routes", s.requireAdmin(s.handleUpsertRoute))
	s.mux.HandleFunc("POST /api/v1/admin/routes/batch-delete", s.requireAdmin(s.handleBatchDeleteRoutes))
	s.mux.HandleFunc("PUT /api/v1/admin/routes/{id}", s.requireAdmin(s.handleUpdateRoute))
	s.mux.HandleFunc("POST /api/v1/admin/routes/{id}/toggle", s.requireAdmin(s.handleToggleRoute))
	s.mux.HandleFunc("DELETE /api/v1/admin/routes/{id}", s.requireAdmin(s.handleDeleteRoute))
	s.mux.HandleFunc("POST /api/v1/admin/forwarding-rules", s.requireAdmin(s.handleCreateForwardingRule))
	s.mux.HandleFunc("PUT /api/v1/admin/forwarding-rules/{id}", s.requireAdmin(s.handleUpdateForwardingRule))

	s.mux.HandleFunc("GET /api/v1/admin/outbox", s.requireAdmin(s.handleListOutbox))
	s.mux.HandleFunc("POST /api/v1/admin/outbox/replay", s.requireAdmin(s.handleReplayOutbox))
	s.mux.HandleFunc("POST /api/v1/admin/outbox/cleanup", s.requireAdmin(s.handleCleanupOutbox))

	s.mux.HandleFunc("GET /api/v1/admin/mqtt-spool/dlq", s.requireAdmin(s.handleListMQTTSpoolDLQ))
	s.mux.HandleFunc("POST /api/v1/admin/mqtt-spool/dlq/replay", s.requireAdmin(s.handleReplayMQTTSpoolDLQ))
	s.mux.HandleFunc("DELETE /api/v1/admin/mqtt-spool/dlq", s.requireAdmin(s.handleDeleteMQTTSpoolDLQ))

	s.mux.HandleFunc("GET /api/v1/admin/traces", s.requireAdmin(s.handleListTraces))
	s.mux.HandleFunc("GET /api/v1/admin/telemetry", s.requireAdmin(s.handleAdminTelemetry))
	s.mux.HandleFunc("GET /api/v1/admin/audit", s.requireAdmin(s.handleListAudit))
	s.mux.HandleFunc("POST /api/v1/admin/tls/reload", s.requireAdmin(s.handleTLSReload))

	// Downstream Read-Only APIs (strictly GET-only, authenticated via ReadonlyAPIToken)
	s.mux.HandleFunc("/api/v1/readonly/tables", s.requireReadonlyGET(s.handleReadonlyTables))
	s.mux.HandleFunc("/api/v1/readonly/query", s.requireReadonlyGET(s.handleReadonlyQuery))
}

// ---------- Static Asset Cache & Serving ----------

func buildCachedStaticAsset(contentType string, data []byte) *cachedStaticAsset {
	sum := sha256.Sum256(data)
	etag := fmt.Sprintf(`"%s"`, hex.EncodeToString(sum[:]))
	var gzBuf bytes.Buffer
	if gw, err := gzip.NewWriterLevel(&gzBuf, gzip.BestCompression); err == nil {
		if _, werr := gw.Write(data); werr == nil {
			_ = gw.Close()
		}
	}
	return &cachedStaticAsset{
		contentType: contentType,
		raw:         data,
		gzipped:     gzBuf.Bytes(),
		etag:        etag,
	}
}

func loadStaticAssets(fsys fs.FS) map[string]*cachedStaticAsset {
	specs := []struct {
		name        string
		contentType string
	}{
		{"index.html", "text/html; charset=utf-8"},
		{"app.css", "text/css; charset=utf-8"},
		{"app.js", "application/javascript; charset=utf-8"},
	}
	assets := make(map[string]*cachedStaticAsset, len(specs)+8)
	if fsys == nil {
		return assets
	}
	for _, sp := range specs {
		data, err := fs.ReadFile(fsys, sp.name)
		if err != nil {
			continue
		}
		assets[sp.name] = buildCachedStaticAsset(sp.contentType, data)
	}
	if entries, err := fs.ReadDir(fsys, "js"); err == nil {
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			if !staticJSFilenameRe.MatchString(name) {
				continue
			}
			data, rerr := fs.ReadFile(fsys, "js/"+name)
			if rerr != nil {
				continue
			}
			assets["js/"+name] = buildCachedStaticAsset("application/javascript; charset=utf-8", data)
		}
	}
	return assets
}

func etagMatches(headerVal, etag string) bool {
	if headerVal == "" || etag == "" {
		return false
	}
	for _, part := range strings.Split(headerVal, ",") {
		cand := strings.TrimSpace(part)
		if cand == "*" || cand == etag || strings.TrimPrefix(cand, "W/") == etag {
			return true
		}
	}
	return false
}

func (s *Server) handleStaticJS(w http.ResponseWriter, r *http.Request) {
	if strings.Contains(r.URL.RawPath, "%") || strings.Contains(r.URL.Path, "..") {
		http.Error(w, "asset not found", http.StatusNotFound)
		return
	}
	file := r.PathValue("file")
	if !staticJSFilenameRe.MatchString(file) {
		http.Error(w, "asset not found", http.StatusNotFound)
		return
	}
	s.serveStaticAsset(w, r, "js/"+file)
}

func (s *Server) serveStaticAsset(w http.ResponseWriter, r *http.Request, name string) {
	asset, ok := s.staticAssets[name]
	if !ok || asset == nil {
		http.Error(w, "asset not found", http.StatusNotFound)
		return
	}
	w.Header().Set("ETag", asset.etag)
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Vary", "Accept-Encoding")
	if etagMatches(r.Header.Get("If-None-Match"), asset.etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Type", asset.contentType)
	if strings.Contains(strings.ToLower(r.Header.Get("Accept-Encoding")), "gzip") && len(asset.gzipped) > 0 {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Length", strconv.Itoa(len(asset.gzipped)))
		_, _ = w.Write(asset.gzipped)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(asset.raw)))
	_, _ = w.Write(asset.raw)
}
