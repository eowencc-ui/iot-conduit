package admin

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"iot-hub/internal/model"
	"iot-hub/internal/security"
	"iot-hub/internal/store"
)

func (s *Server) handleListDevices(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	page := parseIntQuery(r, "page", 1)
	pageSize := parseIntQuery(r, "page_size", 5000)
	if pageSize > 5000 {
		pageSize = 5000
	}
	filter := store.DeviceListFilter{
		ProductID: strings.TrimSpace(q.Get("product_id")),
		GroupID:   strings.TrimSpace(q.Get("group_id")),
		Status:    strings.TrimSpace(q.Get("status")),
		Protocol:  strings.TrimSpace(q.Get("protocol")),
		Query:     strings.TrimSpace(q.Get("q")),
		Page:      page,
		PageSize:  pageSize,
	}

	items, total, err := s.store.ListDevicesPaged(r.Context(), filter)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	if s.cache != nil {
		for i := range items {
			if cd, ok := s.cache.GetDevice(items[i].ID); ok {
				if cd.Online {
					items[i].Online = true
				}
				if cd.LastSeenAt != nil && (items[i].LastSeenAt == nil || cd.LastSeenAt.After(*items[i].LastSeenAt)) {
					items[i].LastSeenAt = cd.LastSeenAt
				}
				if cd.ActivatedAt != nil && items[i].ActivatedAt == nil {
					items[i].ActivatedAt = cd.ActivatedAt
				}
			}
		}
	}
	if items == nil {
		items = []model.Device{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items":     items,
		"total":     total,
		"page":      page,
		"page_size": pageSize,
	})
}

func (s *Server) handleUpsertDevice(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID         string         `json:"id"`
		ProductID  string         `json:"product_id"`
		GroupID    string         `json:"group_id"`
		Name       string         `json:"name"`
		Protocol   string         `json:"protocol"`
		Secret     string         `json:"secret"`
		Status     string         `json:"status"`
		AuthType   string         `json:"auth_type"`
		ProductKey string         `json:"product_key"`
		Metadata   map[string]any `json:"metadata"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	req.ID = strings.TrimSpace(req.ID)
	if req.ID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "device id is required"})
		return
	}

	plainSecret := strings.TrimSpace(req.Secret)
	if plainSecret == "" {
		if _, err := s.store.GetDevice(r.Context(), req.ID); errors.Is(err, store.ErrNotFound) {
			gen, genErr := security.GenerateSecret(32)
			if genErr != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": genErr.Error()})
				return
			}
			plainSecret = gen
		}
	}

	if strings.TrimSpace(req.Protocol) == "" {
		prodID := strings.TrimSpace(req.ProductID)
		if prodID == "" {
			prodID = "device_telemetry"
		}
		if prod, err := s.store.GetProduct(r.Context(), prodID); err == nil && prod != nil && strings.TrimSpace(prod.DefaultCodec) != "" {
			req.Protocol = strings.TrimSpace(prod.DefaultCodec)
		}
	}

	dev := model.Device{
		ID:         req.ID,
		ProductID:  req.ProductID,
		GroupID:    strings.TrimSpace(req.GroupID),
		Name:       req.Name,
		Protocol:   req.Protocol,
		Status:     req.Status,
		AuthType:   req.AuthType,
		ProductKey: req.ProductKey,
		Metadata:   req.Metadata,
	}
	saved, err := s.store.UpsertDevice(r.Context(), dev, plainSecret)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	if s.cache != nil {
		s.cache.UpsertDeviceLocal(*saved)
	}
	kicked := 0
	if saved.Status == "disabled" || saved.Status == "revoked" {
		if s.cache != nil {
			s.cache.SetDeviceStatus(saved.ID, saved.Status)
		}
		kicked = s.kickDeviceAndBroadcast(r.Context(), saved.ID)
		if saved.Status == "revoked" {
			if revErr := s.store.RevokeDeviceCerts(r.Context(), saved.ID); revErr != nil {
				slog.Warn("revoke device certs on upsert failed", "device_id", saved.ID, "err", revErr)
			}
		}
	} else {
		s.publishClusterEvent(r.Context(), clusterEventCacheReload, "device:"+saved.ID)
	}
	s.invalidateOverviewCache()
	s.audit(r, s.actorFromRequest(r), "device_upserted", "device", saved.ID, "ok", map[string]any{
		"product_id": saved.ProductID,
		"status":     saved.Status,
		"kicked":     kicked,
	})
	resp := map[string]any{"device": saved, "kicked": kicked}
	if plainSecret != "" {
		resp["device_secret"] = plainSecret
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleUpdateDevice(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	var upd store.DeviceUpdate
	if !decodeJSONBody(w, r, &upd) {
		return
	}
	saved, err := s.store.UpdateDevice(r.Context(), id, upd)
	if err != nil {
		status := http.StatusInternalServerError
		msg := err.Error()
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		} else if strings.Contains(msg, "cannot be empty") ||
			strings.Contains(msg, "does not exist") ||
			strings.Contains(msg, "invalid device status") {
			status = http.StatusBadRequest
		}
		writeJSON(w, status, map[string]any{"error": msg})
		return
	}

	if s.cache != nil {
		s.cache.UpsertDeviceLocal(*saved)
	}
	kicked := 0
	if saved.Status == "disabled" || saved.Status == "revoked" {
		if s.cache != nil {
			s.cache.SetDeviceStatus(id, saved.Status)
		}
		kicked = s.kickDeviceAndBroadcast(r.Context(), id)
		if saved.Status == "revoked" {
			_ = s.store.RevokeDeviceCerts(r.Context(), id)
		}
	} else {
		s.publishClusterEvent(r.Context(), clusterEventCacheReload, "device:"+saved.ID)
	}

	s.invalidateOverviewCache()
	s.audit(r, s.actorFromRequest(r), "device_updated", "device", saved.ID, "ok", map[string]any{
		"product_id": saved.ProductID,
		"group_id":   saved.GroupID,
		"status":     saved.Status,
		"kicked":     kicked,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"device": saved,
		"kicked": kicked,
	})
}

func (s *Server) handleDeleteDevice(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	deletedRoutes, err := s.store.DeleteDevice(r.Context(), id)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]any{"error": err.Error()})
		return
	}

	if s.cache != nil {
		s.cache.EvictDevices(id)
	}
	kicked := s.kickDeviceAndBroadcast(r.Context(), id)
	s.invalidateBacklog(r.Context(), "")
	if deletedRoutes > 0 {
		if s.cache != nil {
			if err := s.cache.Reload(r.Context()); err != nil {
				slog.Warn("cache reload after device delete failed", "err", err)
			}
		}
		s.publishClusterEvent(r.Context(), clusterEventCacheReload, id)
	}

	s.audit(r, s.actorFromRequest(r), "device_deleted", "device", id, "ok", map[string]any{
		"kicked":         kicked,
		"deleted_routes": deletedRoutes,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"deleted":        id,
		"kicked":         kicked,
		"deleted_routes": deletedRoutes,
	})
}

func (s *Server) handleBatchDeleteDevices(w http.ResponseWriter, r *http.Request) {
	var req struct {
		DeviceIDs []string `json:"device_ids"`
		IDs       []string `json:"ids"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	ids := mergeTrimmedIDs(req.DeviceIDs, req.IDs)
	if len(ids) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "device_ids is required"})
		return
	}

	res, err := s.store.BatchDeleteDevices(r.Context(), ids)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}

	kicked := 0
	if s.kickReg != nil {
		for _, devID := range res.Deleted {
			kicked += s.kickReg.KickDevice(devID)
		}
	}
	if s.cache != nil {
		s.cache.EvictDevices(res.Deleted...)
	}
	if res.DeletedCount > 0 {
		s.invalidateBacklog(r.Context(), "")
		if s.cache != nil && res.DeletedRoutes > 0 {
			if err := s.cache.Reload(r.Context()); err != nil {
				slog.Warn("cache reload after devices batch delete failed", "err", err)
			}
		}
		s.publishClusterEvent(r.Context(), clusterEventKickDevice, strings.Join(res.Deleted, ","))
	}

	s.audit(r, s.actorFromRequest(r), "devices_batch_deleted", "device", strings.Join(res.Deleted, ","), "ok", map[string]any{
		"deleted_count":  res.DeletedCount,
		"failed_count":   len(res.Failed),
		"kicked":         kicked,
		"deleted_routes": res.DeletedRoutes,
	})
	if res.DeletedCount == 0 && len(res.Failed) > 0 {
		writeJSON(w, http.StatusNotFound, map[string]any{
			"error":         res.Failed[0].Reason,
			"deleted":       res.Deleted,
			"deleted_count": res.DeletedCount,
			"failed":        res.Failed,
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"deleted":        res.Deleted,
		"deleted_count":  res.DeletedCount,
		"failed":         res.Failed,
		"kicked":         kicked,
		"deleted_routes": res.DeletedRoutes,
	})
}

func (s *Server) handleUpdateDeviceStatus(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	var req struct {
		Status string `json:"status"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	statusVal := strings.ToLower(strings.TrimSpace(req.Status))
	if err := s.store.UpdateDeviceStatus(r.Context(), id, statusVal); err != nil {
		code := http.StatusBadRequest
		if errors.Is(err, store.ErrNotFound) {
			code = http.StatusNotFound
		}
		writeJSON(w, code, map[string]any{"error": err.Error()})
		return
	}

	// Update hot cache immediately before kicking so reconnect attempts are denied at once.
	if s.cache != nil {
		s.cache.SetDeviceStatus(id, statusVal)
	}

	kicked := 0
	if statusVal == "disabled" || statusVal == "revoked" {
		kicked = s.kickDeviceAndBroadcast(r.Context(), id)
		if statusVal == "revoked" {
			_ = s.store.RevokeDeviceCerts(r.Context(), id)
		}
	} else {
		s.publishClusterEvent(r.Context(), clusterEventCacheReload, "device:"+id)
	}

	s.invalidateOverviewCache()
	s.audit(r, s.actorFromRequest(r), "device_status_changed", "device", id, "ok", map[string]any{
		"status": statusVal,
		"kicked": kicked,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"id":     id,
		"status": statusVal,
		"kicked": kicked,
	})
}

func (s *Server) handleRotateSecret(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	var req struct {
		GraceSeconds int    `json:"grace_seconds"`
		GraceWindow  string `json:"grace_window"`
	}
	if !decodeOptionalJSONBody(w, r, &req) {
		return
	}

	grace := s.cfg.SecretGraceWindow
	if req.GraceSeconds > 0 {
		grace = time.Duration(req.GraceSeconds) * time.Second
	} else if req.GraceWindow != "" {
		if d, err := time.ParseDuration(req.GraceWindow); err == nil && d > 0 {
			grace = d
		}
	}

	newSecret, expiresAt, err := s.auth.RotateDeviceSecret(r.Context(), id, grace)
	if err != nil {
		code := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			code = http.StatusNotFound
		}
		writeJSON(w, code, map[string]any{"error": err.Error()})
		return
	}
	s.publishClusterEvent(r.Context(), clusterEventCacheReload, "device:"+id)
	s.audit(r, s.actorFromRequest(r), "device_secret_rotated", "device", id, "ok", map[string]any{
		"grace_seconds":          int(grace.Seconds()),
		"prev_secret_expires_at": expiresAt,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"device_id":              id,
		"device_secret":          newSecret,
		"prev_secret_expires_at": expiresAt,
	})
}

func (s *Server) handleIssueDeviceCert(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	var req struct {
		ValidDays int `json:"valid_days"`
	}
	if !decodeOptionalJSONBody(w, r, &req) {
		return
	}
	if req.ValidDays <= 0 {
		req.ValidDays = 365
	}
	certRec, privPEM, err := s.auth.IssueDeviceCert(r.Context(), id, req.ValidDays)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	s.publishClusterEvent(r.Context(), clusterEventCacheReload, "device:"+id)
	s.audit(r, s.actorFromRequest(r), "device_cert_issued", "device", id, "ok", map[string]any{
		"serial":     certRec.Serial,
		"valid_days": req.ValidDays,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"cert":            certRec,
		"private_key_pem": privPEM,
	})
}

func (s *Server) handleListClaimTokens(w http.ResponseWriter, r *http.Request) {
	deviceID := strings.TrimSpace(r.URL.Query().Get("device_id"))
	items, err := s.store.ListClaimTokens(r.Context(), deviceID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	if items == nil {
		items = []model.ClaimToken{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleCreateClaimToken(w http.ResponseWriter, r *http.Request) {
	var req struct {
		DeviceID  string `json:"device_id"`
		ProductID string `json:"product_id"`
		Protocol  string `json:"protocol"`
		IssueCert bool   `json:"issue_cert"`
		TTLHours  int    `json:"ttl_hours"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	if strings.TrimSpace(req.Protocol) == "" && strings.TrimSpace(req.ProductID) != "" {
		if prod, err := s.store.GetProduct(r.Context(), strings.TrimSpace(req.ProductID)); err == nil && prod != nil && strings.TrimSpace(prod.DefaultCodec) != "" {
			req.Protocol = strings.TrimSpace(prod.DefaultCodec)
		}
	}
	ttl := 24 * time.Hour
	if req.TTLHours > 0 {
		ttl = time.Duration(req.TTLHours) * time.Hour
	}
	rawToken, ct, err := s.auth.CreateClaimToken(r.Context(), req.DeviceID, req.ProductID, req.Protocol, req.IssueCert, ttl)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	tokenPrefix := ""
	if ct != nil {
		tokenPrefix = ct.TokenPrefix
	}
	s.audit(r, s.actorFromRequest(r), "claim_token_created", "claim_token", tokenPrefix, "ok", map[string]any{
		"product_id": req.ProductID,
		"device_id":  req.DeviceID,
		"issue_cert": req.IssueCert,
		"ttl_hours":  int(ttl.Hours()),
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"claim_token": rawToken,
		"token":       ct,
	})
}

func (s *Server) handleUpdateDeviceGroup(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	var req struct {
		GroupID string `json:"group_id"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	if err := s.store.UpdateDeviceGroup(r.Context(), id, req.GroupID); err != nil {
		code := http.StatusBadRequest
		if errors.Is(err, store.ErrNotFound) {
			code = http.StatusNotFound
		}
		writeJSON(w, code, map[string]any{"error": err.Error()})
		return
	}
	if s.cache != nil {
		_ = s.cache.ReloadDevice(r.Context(), id)
	}
	s.invalidateOverviewCache()
	s.publishClusterEvent(r.Context(), clusterEventCacheReload, "device:"+id)
	s.audit(r, s.actorFromRequest(r), "device_group_updated", "device", id, "ok", map[string]any{"group_id": req.GroupID})
	writeJSON(w, http.StatusOK, map[string]any{"device_id": id, "group_id": req.GroupID})
}

func (s *Server) handleBatchUpdateDeviceGroup(w http.ResponseWriter, r *http.Request) {
	var req struct {
		DeviceIDs []string `json:"device_ids"`
		GroupID   string   `json:"group_id"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	updated, err := s.store.BatchUpdateDeviceGroup(r.Context(), req.DeviceIDs, req.GroupID)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	if s.cache != nil {
		_ = s.cache.Reload(r.Context())
	}
	s.invalidateOverviewCache()
	s.publishClusterEvent(r.Context(), clusterEventCacheReload, req.GroupID)
	s.audit(r, s.actorFromRequest(r), "devices_batch_grouped", "group", req.GroupID, "ok", map[string]any{"count": updated})
	writeJSON(w, http.StatusOK, map[string]any{"updated": updated, "group_id": req.GroupID})
}

func (s *Server) handleDeviceShadow(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	dev, err := s.store.GetDevice(r.Context(), id)
	if err != nil {
		code := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			code = http.StatusNotFound
		}
		writeJSON(w, code, map[string]any{"error": err.Error()})
		return
	}
	if s.cache != nil {
		if cd, ok := s.cache.GetDevice(id); ok {
			if cd.Online {
				dev.Online = true
			}
			if cd.LastSeenAt != nil && (dev.LastSeenAt == nil || cd.LastSeenAt.After(*dev.LastSeenAt)) {
				dev.LastSeenAt = cd.LastSeenAt
			}
		}
	}

	prod, _ := s.store.GetProduct(r.Context(), dev.ProductID)
	if prod == nil && s.cache != nil {
		prod = s.cache.ResolveProduct(dev.ProductID, dev.Protocol, "")
	}
	var dirtyDelta map[string]any
	var dirtyAt *time.Time
	var traces []model.MessageTrace
	effectiveMode := "shadow_only"
	if prod != nil && prod.LocalPGEnabled {
		effectiveMode = "local_pg_only"
	}
	var matchedExtSinks []model.SinkRef
	forceLocalPG := false
	if s.cache != nil {
		dirtyDelta, dirtyAt = s.cache.GetDeviceShadowDirty(id)
		traces = s.cache.GetDeviceTraces(id, 20)
		effectiveMode, matchedExtSinks = s.cache.EffectiveDeviceMode(*dev)
		forceLocalPG = s.cache.ForceLocalPG()
	}
	if traces == nil {
		traces = []model.MessageTrace{}
	}
	shadowReported, shadowUpdatedAt := mergeDeviceShadow(dev.ShadowReported, dev.ShadowUpdatedAt, dirtyDelta, dirtyAt)
	if matchedExtSinks == nil {
		matchedExtSinks = []model.SinkRef{}
	}
	productLocalPG := forceLocalPG || (prod != nil && prod.LocalPGEnabled)
	hasLocalTable := prod != nil && prod.HasLocalTable

	var latestRow map[string]any
	recentRows := []map[string]any{}
	if prod != nil && prod.TableName != "" && (productLocalPG || hasLocalTable) {
		if qRes, qErr := s.store.QueryTelemetry(r.Context(), prod.TableName, id, nil, nil, 10); qErr == nil && qRes != nil && len(qRes.Items) > 0 {
			recentRows = qRes.Items
			latestRow = qRes.Items[0]
		}
	}

	recentOutbox, err := s.store.ListOutboxByDevice(r.Context(), id, 10)
	if err != nil || recentOutbox == nil {
		recentOutbox = []model.OutboxItem{}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"device":                 dev,
		"product":                prod,
		"shadow_reported":        shadowReported,
		"shadow_updated_at":      shadowUpdatedAt,
		"traces":                 traces,
		"effective_mode":         effectiveMode,
		"matched_external_sinks": matchedExtSinks,
		"has_local_table":        hasLocalTable,
		"local_pg_wide_enabled":  productLocalPG,
		"latest_row":             latestRow,
		"recent_rows":            recentRows,
		"recent_outbox":          recentOutbox,
	})
}

func (s *Server) handleDeviceOnboardingGuide(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	dev, err := s.store.GetDevice(r.Context(), id)
	if err != nil {
		code := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			code = http.StatusNotFound
		}
		writeJSON(w, code, map[string]any{"error": err.Error()})
		return
	}

	prod, _ := s.store.GetProduct(r.Context(), dev.ProductID)
	if prod == nil && s.cache != nil {
		prod = s.cache.ResolveProduct(dev.ProductID, dev.Protocol, "")
	}

	effectiveProto := ""
	if prod != nil && strings.TrimSpace(prod.DefaultCodec) != "" {
		effectiveProto = strings.TrimSpace(prod.DefaultCodec)
	} else if strings.TrimSpace(dev.Protocol) != "" {
		effectiveProto = strings.TrimSpace(dev.Protocol)
	} else {
		effectiveProto = "mqtt_std"
	}
	dev.Protocol = effectiveProto

	var plainSecret string
	if s.auth != nil {
		plainSecret, _ = s.auth.GetDevicePlainSecret(r.Context(), id)
	}

	serverHost := extractServerHost(r.Host)
	ports := map[string]string{
		"mqtt":     "",
		"mqtt_tls": "",
		"mqtt_ws":  "",
		"http":     "",
		"https":    "",
		"tcp":      "",
		"tcp_tls":  "",
		"udp":      "",
		"jt808":    "",
		"ntrip":    "",
	}
	if s.cfg != nil {
		ports["mqtt"] = extractPort(s.cfg.MQTTAddr)
		ports["mqtt_tls"] = extractPort(s.cfg.MQTTTLSAddr)
		ports["mqtt_ws"] = extractPort(s.cfg.MQTTWSAddr)
		ports["http"] = extractPort(s.cfg.HTTPAddr)
		ports["https"] = extractPort(s.cfg.HTTPSAddr)
		ports["tcp"] = extractPort(s.cfg.TCPAddr)
		ports["tcp_tls"] = extractPort(s.cfg.TCPTLSAddr)
		ports["udp"] = extractPort(s.cfg.UDPAddr)
		ports["jt808"] = extractPort(s.cfg.JT808Addr)
		ports["ntrip"] = extractPort(s.cfg.NTRIPAddr)
	}

	tcpRegText := fmt.Sprintf("REG:%s:%s", dev.ID, plainSecret)
	tcpRegHex := strings.ToUpper(hex.EncodeToString([]byte(tcpRegText)))
	hwTS := time.Now().UTC().Format("2006010215")
	hwHMAC := ""
	if plainSecret != "" {
		hwHMAC = adminHMACSHA256Hex(hwTS, plainSecret)
	}
	aliyunPK := strings.TrimSpace(dev.ProductKey)
	if aliyunPK == "" {
		aliyunPK = "pk_default"
	}
	const aliyunTS = "1700000000"
	aliyunHMAC := ""
	if plainSecret != "" {
		aliyunContent := fmt.Sprintf("clientId%sdeviceName%sproductKey%stimestamp%s", dev.ID, dev.ID, aliyunPK, aliyunTS)
		aliyunHMAC = adminHMACSHA256Hex(plainSecret, aliyunContent)
	}
	txiotPK := strings.TrimSpace(dev.ProductKey)
	if txiotPK == "" && prod != nil {
		txiotPK = strings.TrimSpace(prod.ID)
	}
	if txiotPK == "" {
		txiotPK = dev.ProductID
	}
	txiotUser := fmt.Sprintf("%s%s;12010126;12345;1893456000", txiotPK, dev.ID)
	txiotHMAC := ""
	if plainSecret != "" {
		txiotHMAC = adminHMACSHA256Hex(plainSecret, txiotUser) + ";hmacsha256"
	}

	derived := map[string]any{
		"tcp_reg_text":         tcpRegText,
		"tcp_reg_hex":          tcpRegHex,
		"tcp_hb_text":          "www.usr.cn",
		"tcp_hb_hex":           "7777772E7573722E636E",
		"huawei_timestamp":     hwTS,
		"huawei_client_id":     fmt.Sprintf("%s_0_0_%s", dev.ID, hwTS),
		"huawei_password_hmac": hwHMAC,
		"aliyun_product_key":   aliyunPK,
		"aliyun_timestamp":     aliyunTS,
		"aliyun_client_id":     fmt.Sprintf("%s|securemode=3,signmethod=hmacsha256,timestamp=%s|", dev.ID, aliyunTS),
		"aliyun_username":      fmt.Sprintf("%s&%s", dev.ID, aliyunPK),
		"aliyun_password_hmac": aliyunHMAC,
		"txiot_product_key":    txiotPK,
		"txiot_client_id":      txiotPK + dev.ID,
		"txiot_username":       txiotUser,
		"txiot_password_hmac":  txiotHMAC,
		"ntrip_basic_auth":     base64.StdEncoding.EncodeToString([]byte(dev.ID + ":" + plainSecret)),
	}

	sampleFields := buildOnboardingSampleFields(prod)

	s.audit(r, s.actorFromRequest(r), "device_onboarding_guide_viewed", "device", dev.ID, "ok", map[string]any{
		"protocol": effectiveProto,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"device":        dev,
		"product":       prod,
		"protocol":      effectiveProto,
		"device_secret": plainSecret,
		"server_host":   serverHost,
		"ports":         ports,
		"derived":       derived,
		"sample_fields": sampleFields,
	})
}

func (s *Server) handleSimulateIngest(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	var req struct {
		Fields   map[string]any `json:"fields"`
		Protocol string         `json:"protocol"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	if len(req.Fields) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "fields cannot be empty"})
		return
	}

	dev, err := s.store.GetDevice(r.Context(), id)
	if err != nil {
		code := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			code = http.StatusNotFound
		}
		writeJSON(w, code, map[string]any{"error": err.Error()})
		return
	}
	if dev.Status == "disabled" || dev.Status == "revoked" {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "device is disabled or revoked"})
		return
	}

	proto := strings.TrimSpace(req.Protocol)
	if proto == "" {
		proto = dev.Protocol
	}
	if proto == "" {
		proto = "simulate"
	}

	var prod *model.Product
	if s.cache != nil {
		prod = s.cache.ResolveProduct(dev.ProductID, proto, "")
	} else {
		prod, _ = s.store.GetProduct(r.Context(), dev.ProductID)
	}
	if prod == nil {
		prod = &model.Product{
			ID:        dev.ProductID,
			TableName: dev.ProductID,
		}
	}
	now := time.Now().UTC()
	msgID := fmt.Sprintf("sim-%d", now.UnixNano())
	rawFields, _ := json.Marshal(req.Fields)
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%s", id, msgID, string(rawFields))))
	dedupKey := hex.EncodeToString(sum[:16])

	ev := model.TelemetryEvent{
		DedupKey:  dedupKey,
		DeviceID:  id,
		ProductID: prod.ID,
		TableName: prod.TableName,
		Protocol:  proto,
		MsgID:     msgID,
		DeviceTS:  now,
		RecvTS:    now,
		Fields:    req.Fields,
		Units:     prod.UnitDict,
	}

	if s.ingester == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "ingester unavailable"})
		return
	}
	res, err := s.ingester.Ingest(r.Context(), []model.TelemetryEvent{ev})
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": err.Error()})
		return
	}
	if s.cache != nil {
		s.cache.TouchDevice(id, now)
	}
	s.invalidateOverviewCache()
	s.audit(r, s.actorFromRequest(r), "device_simulated", "device", id, "ok", map[string]any{
		"table_name": prod.TableName,
		"routed":     res.Routed,
		"unrouted":   res.Unrouted,
		"outbox":     res.OutboxQueued,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"ingest_result": res,
		"event":         ev,
		"storage_mode":  s.cfg.StorageMode,
	})
}

func mergeDeviceShadow(dbReported map[string]any, dbUpdatedAt *time.Time, dirtyDelta map[string]any, dirtyAt *time.Time) (map[string]any, *time.Time) {
	merged := make(map[string]any, len(dbReported)+len(dirtyDelta))
	for k, v := range dbReported {
		merged[k] = v
	}
	for k, v := range dirtyDelta {
		merged[k] = v
	}
	updatedAt := dbUpdatedAt
	if dirtyAt != nil && (updatedAt == nil || dirtyAt.After(*updatedAt)) {
		cp := *dirtyAt
		updatedAt = &cp
	}
	return merged, updatedAt
}

func extractServerHost(rawHost string) string {
	h := strings.TrimSpace(rawHost)
	if h == "" {
		return "127.0.0.1"
	}
	if host, _, err := net.SplitHostPort(h); err == nil {
		h = host
	} else {
		h = strings.TrimPrefix(strings.TrimSuffix(h, "]"), "[")
	}
	h = strings.TrimSpace(h)
	if h == "" {
		return "127.0.0.1"
	}
	return h
}

func extractPort(addr string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return ""
	}
	if _, port, err := net.SplitHostPort(addr); err == nil {
		return strings.TrimSpace(port)
	}
	if idx := strings.LastIndex(addr, ":"); idx >= 0 {
		return strings.TrimSpace(addr[idx+1:])
	}
	return addr
}

func adminHMACSHA256Hex(key, msg string) string {
	m := hmac.New(sha256.New, []byte(key))
	m.Write([]byte(msg))
	return hex.EncodeToString(m.Sum(nil))
}

func buildOnboardingSampleFields(prod *model.Product) map[string]any {
	fields := make(map[string]any)
	if prod != nil && len(prod.Properties) > 0 {
		for _, prop := range prod.Properties {
			id := strings.TrimSpace(prop.Identifier)
			if id == "" {
				continue
			}
			switch strings.ToLower(strings.TrimSpace(prop.DataType)) {
			case "decimal", "float", "double":
				fields[id] = 25.6
			case "int", "integer", "bigint":
				fields[id] = 100
			case "bool", "boolean":
				fields[id] = true
			default:
				fields[id] = "ok"
			}
		}
	} else if prod != nil && len(prod.FixedColumns) > 0 {
		for _, col := range prod.FixedColumns {
			name := strings.TrimSpace(col.Name)
			if name == "" {
				continue
			}
			switch strings.ToUpper(strings.TrimSpace(col.Type)) {
			case "DOUBLE PRECISION", "REAL", "FLOAT", "NUMERIC":
				fields[name] = 25.6
			case "BIGINT", "INTEGER", "INT", "SMALLINT":
				fields[name] = 100
			case "BOOLEAN", "BOOL":
				fields[name] = true
			default:
				fields[name] = "ok"
			}
		}
	}
	if len(fields) == 0 {
		return map[string]any{"temp": 25.6, "humidity": 58.2}
	}
	return fields
}
