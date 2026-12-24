package admin

import (
	"errors"
	"net/http"
	"reflect"
	"strings"
	"time"

	"iot-hub/internal/model"
	"iot-hub/internal/source"
	"iot-hub/internal/store"
)

func (s *Server) handleListTraces(w http.ResponseWriter, r *http.Request) {
	deviceID := strings.TrimSpace(r.URL.Query().Get("device_id"))
	limit := parseIntQuery(r, "limit", 50)
	var items []model.MessageTrace
	if s.cache != nil {
		items = s.cache.GetRecentTraces(deviceID, limit)
	}
	if items == nil {
		items = []model.MessageTrace{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleAdminTelemetry(w http.ResponseWriter, r *http.Request) {
	s.execTelemetryQuery(w, r)
}

func (s *Server) handleListAudit(w http.ResponseWriter, r *http.Request) {
	limit := parseIntQuery(r, "limit", 50)
	items, err := s.store.ListAuditLogs(r.Context(), limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	if items == nil {
		items = []model.AuditLog{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleTLSReload(w http.ResponseWriter, r *http.Request) {
	if s.tlsMgr == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "TLS manager unavailable"})
		return
	}
	if err := s.tlsMgr.Reload(); err != nil {
		s.audit(r, s.actorFromRequest(r), "tls_reload", "tls", "server", "error", map[string]any{"error": err.Error()})
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	info := s.tlsMgr.Info()
	s.publishClusterEvent(r.Context(), clusterEventTLSReload, "server")
	s.audit(r, s.actorFromRequest(r), "tls_reload", "tls", "server", "ok", map[string]any{
		"fingerprint_sha256": info.FingerprintSHA256,
	})
	writeJSON(w, http.StatusOK, info)
}

func normalizeDLQListResult(raw any) (any, int) {
	if raw == nil {
		return []any{}, 0
	}
	rv := reflect.ValueOf(raw)
	switch rv.Kind() {
	case reflect.Slice:
		if rv.IsNil() {
			return []any{}, 0
		}
		return raw, rv.Len()
	case reflect.Array:
		return raw, rv.Len()
	default:
		return raw, 0
	}
}

func (s *Server) handleListMQTTSpoolDLQ(w http.ResponseWriter, r *http.Request) {
	limit := parseIntQuery(r, "limit", 100)
	if limit < 1 {
		limit = 100
	} else if limit > 500 {
		limit = 500
	}
	instanceID := s.currentInstanceID()
	spool := s.currentSpoolStats()

	listFn, _, _ := s.getMQTTSpoolDLQHooks()
	if listFn == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"instance_id": instanceID,
			"spool":       spool,
			"items":       []any{},
			"count":       0,
			"total":       spool.DeadLetterEvents,
			"truncated":   false,
		})
		return
	}
	raw, err := listFn(limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"instance_id": instanceID,
			"error":       err.Error(),
		})
		return
	}
	items, count := normalizeDLQListResult(raw)
	total := spool.DeadLetterEvents
	if int64(count) > total {
		total = int64(count)
	}
	truncated := total > int64(count)
	writeJSON(w, http.StatusOK, map[string]any{
		"instance_id": instanceID,
		"spool":       spool,
		"items":       items,
		"count":       count,
		"total":       total,
		"truncated":   truncated,
	})
}

func (s *Server) decodeDLQActionRequest(w http.ResponseWriter, r *http.Request) ([]string, bool) {
	var req struct {
		IDs                []string `json:"ids"`
		ExpectedInstanceID string   `json:"expected_instance_id"`
	}
	if !decodeOptionalJSONBody(w, r, &req) {
		return nil, false
	}
	ids := mergeTrimmedIDs(req.IDs)
	if len(req.IDs) > 0 && len(ids) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "ids must contain non-empty values"})
		return nil, false
	}
	if expected := strings.TrimSpace(req.ExpectedInstanceID); expected != "" && expected != s.currentInstanceID() {
		writeJSON(w, http.StatusConflict, map[string]any{
			"error":                "instance_mismatch",
			"code":                 "instance_mismatch",
			"expected_instance_id": expected,
			"actual_instance_id":   s.currentInstanceID(),
		})
		return nil, false
	}
	return ids, true
}

func classifyDLQErrorStatus(err error, defaultCode string) (int, string) {
	if errors.Is(err, source.ErrSpoolBackpressure) {
		return http.StatusTooManyRequests, "spool_backpressure"
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "backpressure") {
		return http.StatusTooManyRequests, "spool_backpressure"
	}
	if strings.Contains(lower, "unavailable") || strings.Contains(lower, "read-only") {
		return http.StatusServiceUnavailable, "spool_unavailable"
	}
	return http.StatusInternalServerError, defaultCode
}

func (s *Server) handleReplayMQTTSpoolDLQ(w http.ResponseWriter, r *http.Request) {
	ids, ok := s.decodeDLQActionRequest(w, r)
	if !ok {
		return
	}
	instanceID := s.currentInstanceID()

	_, replayFn, _ := s.getMQTTSpoolDLQHooks()
	if replayFn == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"instance_id": instanceID,
			"requeued":    0,
		})
		return
	}
	requeued, err := replayFn(ids)
	targetID := strings.Join(ids, ",")
	if err != nil {
		status, code := classifyDLQErrorStatus(err, "dlq_replay_failed")
		auditRes := "error"
		if requeued > 0 {
			auditRes = "partial"
		}
		s.audit(r, s.actorFromRequest(r), "mqtt_spool_dlq_replayed", "mqtt_spool_dlq", targetID, auditRes, map[string]any{
			"instance_id": instanceID,
			"requeued":    requeued,
			"ids":         nonNilStrings(ids),
			"error":       err.Error(),
		})
		writeJSON(w, status, map[string]any{
			"error":       err.Error(),
			"code":        code,
			"instance_id": instanceID,
			"requeued":    requeued,
		})
		return
	}
	s.audit(r, s.actorFromRequest(r), "mqtt_spool_dlq_replayed", "mqtt_spool_dlq", targetID, "ok", map[string]any{
		"instance_id": instanceID,
		"requeued":    requeued,
		"ids":         nonNilStrings(ids),
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"instance_id": instanceID,
		"requeued":    requeued,
	})
}

func (s *Server) handleDeleteMQTTSpoolDLQ(w http.ResponseWriter, r *http.Request) {
	ids, ok := s.decodeDLQActionRequest(w, r)
	if !ok {
		return
	}
	instanceID := s.currentInstanceID()

	_, _, deleteFn := s.getMQTTSpoolDLQHooks()
	if deleteFn == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"instance_id": instanceID,
			"deleted":     0,
		})
		return
	}
	deleted, err := deleteFn(ids)
	targetID := strings.Join(ids, ",")
	if err != nil {
		status, code := classifyDLQErrorStatus(err, "dlq_delete_failed")
		auditRes := "error"
		if deleted > 0 {
			auditRes = "partial"
		}
		s.audit(r, s.actorFromRequest(r), "mqtt_spool_dlq_deleted", "mqtt_spool_dlq", targetID, auditRes, map[string]any{
			"instance_id": instanceID,
			"deleted":     deleted,
			"ids":         nonNilStrings(ids),
			"error":       err.Error(),
		})
		writeJSON(w, status, map[string]any{
			"error":       err.Error(),
			"code":        code,
			"instance_id": instanceID,
			"deleted":     deleted,
		})
		return
	}
	s.audit(r, s.actorFromRequest(r), "mqtt_spool_dlq_deleted", "mqtt_spool_dlq", targetID, "ok", map[string]any{
		"instance_id": instanceID,
		"deleted":     deleted,
		"ids":         nonNilStrings(ids),
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"instance_id": instanceID,
		"deleted":     deleted,
	})
}

// ---------- Downstream Read-Only APIs ----------

func (s *Server) handleReadonlyTables(w http.ResponseWriter, r *http.Request) {
	tables, err := s.store.ListReadableTables(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": tables})
}

func (s *Server) handleReadonlyQuery(w http.ResponseWriter, r *http.Request) {
	s.execTelemetryQuery(w, r)
}

func (s *Server) execTelemetryQuery(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	table := strings.TrimSpace(q.Get("table"))
	if table == "" {
		table = "v_dtu_temperature"
	}
	deviceID := strings.TrimSpace(q.Get("device_id"))
	limit := parseIntQuery(r, "limit", 100)

	var fromPtr, toPtr *time.Time
	if raw := strings.TrimSpace(q.Get("from")); raw != "" {
		t, err := parseTimeParam(raw)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid 'from' timestamp"})
			return
		}
		fromPtr = &t
	}
	if raw := strings.TrimSpace(q.Get("to")); raw != "" {
		t, err := parseTimeParam(raw)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid 'to' timestamp"})
			return
		}
		toPtr = &t
	}

	qRes, err := s.store.QueryTelemetry(r.Context(), table, deviceID, fromPtr, toPtr, limit)
	if err != nil {
		if errors.Is(err, store.ErrLocalPGDisabled) {
			writeJSON(w, http.StatusNotFound, map[string]any{
				"error":            err.Error(),
				"local_pg_enabled": false,
				"has_local_table":  false,
			})
			return
		}
		status := http.StatusBadRequest
		if !errors.Is(err, store.ErrInvalidIdentifier) && !strings.Contains(err.Error(), "not a registered telemetry target") {
			status = http.StatusInternalServerError
		}
		writeJSON(w, status, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"table":            table,
		"columns":          qRes.Columns,
		"items":            qRes.Items,
		"count":            len(qRes.Items),
		"local_pg_enabled": qRes.LocalPGEnabled,
		"has_local_table":  qRes.HasLocalTable,
	})
}
