package source

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"iot-hub/internal/codec"
	"iot-hub/internal/config"
	"iot-hub/internal/model"
	"iot-hub/internal/security"
	"iot-hub/internal/store"
)

// HTTPSource handles HTTP (:8090) and optional HTTPS (:8443) telemetry ingestion,
// one-time factory claim token activation, and database health checks.
type HTTPSource struct {
	cfg     *config.Config
	auth    *security.DeviceAuthService
	tlsMgr  *security.TLSManager
	store   *store.Store
	cache   *store.Cache
	codecs  *codec.Registry
	ingest  IngestFunc
	metrics SecurityMetrics
	mux     *http.ServeMux

	mu               sync.RWMutex
	clusterPublisher func(ctx context.Context, eventType, targetID string)
	auditQueue       boundedAuditQueue
}

// NewHTTPSource constructs an HTTP/HTTPS southbound ingestion source.
func NewHTTPSource(
	cfg *config.Config,
	auth *security.DeviceAuthService,
	tlsMgr *security.TLSManager,
	st *store.Store,
	cache *store.Cache,
	codecs *codec.Registry,
	ingest IngestFunc,
	metrics SecurityMetrics,
) *HTTPSource {
	h := &HTTPSource{
		cfg:     cfg,
		auth:    auth,
		tlsMgr:  tlsMgr,
		store:   st,
		cache:   cache,
		codecs:  codecs,
		ingest:  ingest,
		metrics: metrics,
		mux:     http.NewServeMux(),
	}
	h.Mount(h.mux)
	return h
}

func (h *HTTPSource) Name() string { return "http_source" }

// SetClusterPublisher injects a callback fired after claim token activation to broadcast cluster events.
func (h *HTTPSource) SetClusterPublisher(fn func(ctx context.Context, eventType, targetID string)) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.clusterPublisher = fn
	h.mu.Unlock()
}

func (h *HTTPSource) publishClusterEvent(ctx context.Context, eventType, targetID string) {
	if h == nil {
		return
	}
	h.mu.RLock()
	fn := h.clusterPublisher
	h.mu.RUnlock()
	if fn != nil {
		fn(ctx, eventType, targetID)
	}
}

// Handler returns the HTTP handler for testing or embedding.
func (h *HTTPSource) Handler() http.Handler { return h.mux }

// Mount registers southbound HTTP ingestion, provisioning, and health routes.
func (h *HTTPSource) Mount(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/v1/ingest", h.handleIngest)
	mux.HandleFunc("POST /api/v1/provision/claim", h.handleProvisionClaim)
	mux.HandleFunc("GET /healthz", h.handleHealthz)
}

// Start runs the HTTP and optional HTTPS servers until ctx is canceled.
func (h *HTTPSource) Start(ctx context.Context) error {
	var servers []*http.Server
	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	if addr := strings.TrimSpace(h.cfg.HTTPAddr); addr != "" {
		srv := &http.Server{
			Addr:              addr,
			Handler:           h.mux,
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      30 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
		servers = append(servers, srv)
		wg.Add(1)
		go func() {
			defer wg.Done()
			slog.Info("http source listening", "addr", addr)
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}

	if addr := strings.TrimSpace(h.cfg.HTTPSAddr); addr != "" && h.tlsMgr != nil {
		tlsCfg := h.tlsMgr.ServerTLSConfig()
		if tlsCfg != nil {
			srv := &http.Server{
				Addr:              addr,
				Handler:           h.mux,
				TLSConfig:         tlsCfg,
				ReadHeaderTimeout: 10 * time.Second,
				ReadTimeout:       30 * time.Second,
				WriteTimeout:      30 * time.Second,
				IdleTimeout:       60 * time.Second,
			}
			servers = append(servers, srv)
			wg.Add(1)
			go func() {
				defer wg.Done()
				ln, err := tls.Listen("tcp", addr, tlsCfg)
				if err != nil {
					errCh <- err
					return
				}
				slog.Info("https source listening", "addr", addr)
				if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
					errCh <- err
				}
			}()
		}
	}

	if len(servers) == 0 {
		<-ctx.Done()
		return nil
	}

	select {
	case err := <-errCh:
		shutdownHTTPServers(servers)
		return err
	case <-ctx.Done():
		shutdownHTTPServers(servers)
		wg.Wait()
		return nil
	}
}

func shutdownHTTPServers(servers []*http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, s := range servers {
		_ = s.Shutdown(ctx)
	}
}

func (h *HTTPSource) handleHealthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	w.Header().Set("Content-Type", "application/json")
	if h.store != nil {
		if err := h.store.Ping(ctx); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "unhealthy",
				"error":  err.Error(),
			})
			return
		}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status": "ok",
	})
}

func (h *HTTPSource) handleProvisionClaim(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": "request body too large"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "read body failed"})
		return
	}
	var req struct {
		Token      string `json:"token"`
		ClaimToken string `json:"claim_token"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid json"})
		return
	}
	token := strings.TrimSpace(req.Token)
	if token == "" {
		token = strings.TrimSpace(req.ClaimToken)
	}
	if token == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "token is required"})
		return
	}

	dev, secret, certPEM, keyPEM, err := h.auth.ActivateClaimToken(r.Context(), token, remoteIP(r.RemoteAddr))
	if err != nil {
		status := http.StatusForbidden
		switch {
		case errors.Is(err, store.ErrClaimTokenUsed):
			status = http.StatusConflict
		case errors.Is(err, store.ErrClaimTokenExpired):
			status = http.StatusGone
		case errors.Is(err, store.ErrClaimTokenInvalid):
			status = http.StatusUnauthorized
		}
		writeJSON(w, status, map[string]any{"error": err.Error()})
		return
	}

	h.publishClusterEvent(r.Context(), "cache_reload", "device:"+dev.ID)

	writeJSON(w, http.StatusOK, map[string]any{
		"status":        "claimed",
		"device_id":     dev.ID,
		"product_id":    dev.ProductID,
		"protocol":      dev.Protocol,
		"device_secret": secret,
		"cert_pem":      certPEM,
		"key_pem":       keyPEM,
	})
}

func (h *HTTPSource) handleIngest(w http.ResponseWriter, r *http.Request) {
	maxBytes := int64(4 * 1024 * 1024)
	if h.cfg != nil && h.cfg.HTTPMaxBodyBytes > 0 {
		maxBytes = h.cfg.HTTPMaxBodyBytes
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": "request body too large"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "read body failed"})
		return
	}

	var raw map[string]any
	var parsedMap map[string]any
	var parsedArr []map[string]any
	trimmedBody := bytes.TrimSpace(body)
	if len(trimmedBody) > 0 && trimmedBody[0] == '[' {
		var arrErr error
		parsedArr, arrErr = decodeHTTPJSONArray(trimmedBody)
		if arrErr != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": arrErr.Error()})
			return
		}
		raw = parsedArr[0]
	} else {
		var err error
		raw, err = codec.DecodeJSONMap(trimmedBody)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid json"})
			return
		}
		parsedMap = raw
	}

	deviceID := extractHTTPDeviceID(r, raw)
	if deviceID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "device_id is required"})
		return
	}

	isAdmin := h.isAdminToken(r)
	var dev *model.Device
	if isAdmin {
		if !h.auth.IsAllowed(deviceID) {
			if h.metrics != nil {
				h.metrics.RecordAuthDenied()
			}
			writeJSON(w, http.StatusForbidden, map[string]any{"error": "device not registered or disabled"})
			return
		}
		if h.cache != nil {
			dev, _ = h.cache.GetDevice(deviceID)
		}
	} else {
		secret := extractHTTPDeviceSecret(r, raw)
		var ok bool
		var verifyErr error
		dev, ok, verifyErr = h.auth.VerifySecret(r.Context(), deviceID, secret)
		if !ok {
			if h.metrics != nil {
				h.metrics.RecordAuthDenied()
			}
			h.recordAudit(deviceID, "http_auth", "device", deviceID, "denied", remoteIP(r.RemoteAddr), map[string]any{
				"error": errString(verifyErr),
			})
			status := http.StatusUnauthorized
			if errors.Is(verifyErr, security.ErrDeviceDisabled) || errors.Is(verifyErr, security.ErrDeviceNotFound) {
				status = http.StatusForbidden
			}
			writeJSON(w, status, map[string]any{"error": "device authentication failed", "reason": errString(verifyErr)})
			return
		}
	}

	var productID, devProto, explicitCodec string
	if dev != nil {
		productID = dev.ProductID
		devProto = dev.Protocol
	}
	tableHint := jsonStr(raw["table"])
	protoHint := jsonStr(raw["protocol"])
	if protoHint == "" {
		protoHint = devProto
	}
	if protoHint == "" || strings.EqualFold(protoHint, "auto") {
		protoHint = "http"
	}
	if h.cache != nil {
		if prod := h.cache.ResolveProduct(productID, devProto, tableHint); prod != nil {
			productID = prod.ID
			if tableHint == "" {
				tableHint = prod.TableName
			}
			explicitCodec = prod.DefaultCodec
		}
	}
	queryCodec := strings.TrimSpace(r.URL.Query().Get("codec"))
	if queryCodec != "" {
		explicitCodec = queryCodec
	}

	var events []model.TelemetryEvent
	if len(parsedArr) > 0 {
		recvTS := time.Now().UTC()
		bodySum := sha256.Sum256(body)
		bodyHashHex := hex.EncodeToString(bodySum[:])
		arrayCodec := explicitCodec
		if (arrayCodec == "" || strings.EqualFold(arrayCodec, "auto") || (strings.EqualFold(arrayCodec, "mqtt_std") && queryCodec == "")) && jsonStr(raw["topic"]) == "" {
			if _, hasVals := raw["values"].(map[string]any); hasVals {
				arrayCodec = "thingsboard"
			} else if arrayCodec == "" || strings.EqualFold(arrayCodec, "auto") {
				arrayCodec = "mqtt_std"
			}
		}
		for i, elem := range parsedArr {
			elemTopic := jsonStr(elem["topic"])
			if elemTopic == "" {
				elemTopic = jsonStr(raw["topic"])
			}
			elemTable := jsonStr(elem["table"])
			if elemTable == "" {
				elemTable = tableHint
			}
			elemProto := jsonStr(elem["protocol"])
			if elemProto == "" {
				elemProto = protoHint
			}
			// Non-array stub starting with '{' prevents CodecRegistry from re-parsing the raw array
			// while preserving unique per-element fallback DedupKeys when msg_id/ts are absent.
			elemStub := []byte(fmt.Sprintf(`{"_h":%q,"_i":%d}`, bodyHashHex, i))
			evs, decErr := h.codecs.Decode(codec.DecodeContext{
				DeviceID:      deviceID,
				ProductID:     productID,
				TableName:     elemTable,
				Topic:         elemTopic,
				ExplicitCodec: arrayCodec,
				ProtocolHint:  elemProto,
				RecvTS:        recvTS,
				ParsedMap:     elem,
			}, elemStub)
			if decErr != nil {
				continue
			}
			events = append(events, evs...)
		}
		if len(events) == 0 {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "decode failed: " + codec.ErrInvalidFormat.Error()})
			return
		}
	} else {
		var err error
		events, err = h.codecs.Decode(codec.DecodeContext{
			DeviceID:      deviceID,
			ProductID:     productID,
			TableName:     tableHint,
			Topic:         jsonStr(raw["topic"]),
			ExplicitCodec: explicitCodec,
			ProtocolHint:  protoHint,
			RecvTS:        time.Now().UTC(),
			ParsedMap:     parsedMap,
		}, body)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "decode failed: " + err.Error()})
			return
		}
	}
	for i := range events {
		events[i].DeviceID = deviceID
	}

	res, err := h.ingest(r.Context(), events)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status": "error",
			"error":  err.Error(),
		})
		return
	}

	writeJSON(w, http.StatusOK, res)
}

func (h *HTTPSource) isAdminToken(r *http.Request) bool {
	tok := strings.TrimSpace(h.cfg.AdminAPIToken)
	if tok == "" {
		return false
	}
	if k := strings.TrimSpace(r.Header.Get("X-API-Key")); k != "" && security.ConstantTimeEqual(k, tok) {
		return true
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if strings.HasPrefix(auth, "Bearer ") {
		bearer := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
		if security.ConstantTimeEqual(bearer, tok) {
			return true
		}
	}
	return false
}

func extractHTTPDeviceID(r *http.Request, raw map[string]any) string {
	for _, k := range []string{"device_id", "deviceId", "devId", "sn"} {
		if s := jsonStr(raw[k]); s != "" {
			return s
		}
	}
	return strings.TrimSpace(r.Header.Get("X-Device-ID"))
}

func extractHTTPDeviceSecret(r *http.Request, raw map[string]any) string {
	if s := strings.TrimSpace(r.Header.Get("X-Device-Secret")); s != "" {
		return s
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if strings.HasPrefix(auth, "Bearer ") {
		return strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
	}
	return jsonStr(raw["device_secret"])
}

func checkJSONMaxDepth(data []byte, maxDepth int) error {
	depth := 0
	inString := false
	escaped := false
	for _, b := range data {
		if inString {
			if escaped {
				escaped = false
				continue
			}
			if b == '\\' {
				escaped = true
				continue
			}
			if b == '"' {
				inString = false
			}
			continue
		}
		switch b {
		case '"':
			inString = true
		case '{', '[':
			depth++
			if depth > maxDepth {
				return fmt.Errorf("%w: json nesting depth exceeds %d", codec.ErrInvalidFormat, maxDepth)
			}
		case '}', ']':
			if depth > 0 {
				depth--
			}
		}
	}
	return nil
}

func decodeHTTPJSONArray(trimmedBody []byte) ([]map[string]any, error) {
	if err := checkJSONMaxDepth(trimmedBody, codec.MaxJSONDepth); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(trimmedBody))
	dec.UseNumber()
	var rawArr []any
	if err := dec.Decode(&rawArr); err != nil || len(rawArr) == 0 {
		return nil, errors.New("invalid json array")
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("invalid json array")
	}
	first, ok := rawArr[0].(map[string]any)
	if !ok {
		return nil, errors.New("invalid json array element")
	}
	out := make([]map[string]any, 0, len(rawArr))
	normFirst, err := codec.NormalizeJSONMap(first)
	if err != nil {
		return nil, err
	}
	out = append(out, normFirst)
	for _, item := range rawArr[1:] {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		norm, err := codec.NormalizeJSONMap(m)
		if err != nil {
			return nil, err
		}
		out = append(out, norm)
	}
	return out, nil
}

func jsonStr(v any) string {
	s, _ := v.(string)
	return strings.TrimSpace(s)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func (h *HTTPSource) recordAudit(actor, action, targetType, targetID, result, ip string, detail map[string]any) {
	if h == nil || h.store == nil {
		return
	}
	h.auditQueue.enqueue(h.store, model.AuditLog{
		Actor:      actor,
		Action:     action,
		TargetType: targetType,
		TargetID:   targetID,
		Result:     result,
		RemoteIP:   ip,
		Detail:     detail,
	})
}
