package admin

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"iot-hub/internal/model"
	"iot-hub/internal/sink"
	"iot-hub/internal/store"
)

// ---------- Sinks CRUD, Probe & Schema Inspect ----------

func (s *Server) handleListSinks(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListSinks(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	masked := make([]model.Sink, 0, len(items))
	for _, sk := range items {
		masked = append(masked, maskSinkSecrets(sk))
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": masked})
}

func (s *Server) handleCreateSink(w http.ResponseWriter, r *http.Request) {
	var sk model.Sink
	if !decodeJSONBody(w, r, &sk) {
		return
	}
	if store.IsLocalPGWideSinkType(sk.Type) {
		writeDeprecatedLocalPGSinkError(w)
		return
	}
	if strings.TrimSpace(sk.LifecycleStatus) == "" {
		sk.LifecycleStatus = "active"
	}
	if !s.validateSinkTargetsOrRespond(w, r, sk, false) {
		return
	}
	saved, err := s.store.CreateSinkIfNotExists(r.Context(), sk)
	if err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			writeJSON(w, http.StatusConflict, map[string]any{
				"error": err.Error(),
				"code":  "sink_already_exists",
			})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	s.afterSinkMutated(r, saved, "sink_created")
	writeJSON(w, http.StatusOK, maskSinkSecrets(*saved))
}

func (s *Server) handleUpdateSink(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	var sk model.Sink
	if !decodeJSONBody(w, r, &sk) {
		return
	}
	sk.ID = id
	if store.IsLocalPGWideSinkType(sk.Type) {
		existing, err := s.getSink(r.Context(), id)
		if err != nil || !store.IsLocalPGWideSinkType(existing.Type) || sk.Enabled {
			writeDeprecatedLocalPGSinkError(w)
			return
		}
	} else if strings.TrimSpace(sk.Type) == "" {
		if existing, err := s.getSink(r.Context(), id); err == nil && existing != nil && store.IsLocalPGWideSinkType(existing.Type) {
			if sk.Enabled {
				writeDeprecatedLocalPGSinkError(w)
				return
			}
			sk.Type = existing.Type
		}
	}
	s.saveSinkAndReload(w, r, sk)
}

func (s *Server) saveSinkAndReload(w http.ResponseWriter, r *http.Request, sk model.Sink) {
	var existing *model.Sink
	if id := strings.TrimSpace(sk.ID); id != "" {
		if cur, err := s.getSink(r.Context(), id); err == nil && cur != nil {
			existing = cur
		}
	}
	var err error
	sk, err = reconcileSinkSecretsOnUpdate(sk, existing)
	if err != nil {
		writeSinkConfigError(w, err, false)
		return
	}
	if !s.validateSinkTargetsOrRespond(w, r, sk, false) {
		return
	}
	if s.store == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "store unavailable"})
		return
	}
	saved, err := s.store.UpsertSink(r.Context(), sk)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	s.afterSinkMutated(r, saved, "sink_upserted")
	writeJSON(w, http.StatusOK, maskSinkSecrets(*saved))
}

func (s *Server) afterSinkMutated(r *http.Request, saved *model.Sink, auditAction string) {
	if saved == nil {
		return
	}
	ctx := context.Background()
	if r != nil {
		ctx = r.Context()
	}
	s.invalidateBacklog(ctx, saved.ID)
	if s.cache != nil {
		if err := s.cache.Reload(ctx); err != nil {
			slog.Warn("cache reload after sink save failed", "err", err)
		}
	}
	if s.outbox != nil {
		if err := s.outbox.ReloadSinks(ctx); err != nil {
			slog.Warn("outbox reload after sink save failed", "err", err)
		}
	}
	s.publishClusterEvent(ctx, clusterEventCacheReload, saved.ID)
	s.publishClusterEvent(ctx, clusterEventSinkReload, saved.ID)
	if r != nil {
		s.audit(r, s.actorFromRequest(r), auditAction, "sink", saved.ID, "ok", map[string]any{
			"type":             saved.Type,
			"enabled":          saved.Enabled,
			"lifecycle_status": saved.LifecycleStatus,
		})
	}
}

func (s *Server) handleDeleteSink(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	force := strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("force")), "true")
	if err := s.store.DeleteSinkGuarded(r.Context(), id, force); err != nil {
		switch {
		case errors.Is(err, store.ErrNotFound):
			writeJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
		case errors.Is(err, store.ErrSinkInUse):
			writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error(), "code": "sink_in_use"})
		case errors.Is(err, store.ErrSinkHasBacklog):
			writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error(), "code": "sink_has_backlog"})
		default:
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		}
		return
	}
	s.invalidateBacklog(r.Context(), id)
	if s.cache != nil {
		_ = s.cache.Reload(r.Context())
	}
	if s.outbox != nil {
		_ = s.outbox.ReloadSinks(r.Context())
	}
	s.publishClusterEvent(r.Context(), clusterEventCacheReload, id)
	s.publishClusterEvent(r.Context(), clusterEventSinkReload, id)
	s.audit(r, s.actorFromRequest(r), "sink_deleted", "sink", id, "ok", map[string]any{"force": force})
	writeJSON(w, http.StatusOK, map[string]any{"deleted": id})
}

func (s *Server) handleTestSink(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	sk, err := s.store.GetSink(r.Context(), id)
	if err != nil {
		code := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			code = http.StatusNotFound
		}
		writeJSON(w, code, map[string]any{"error": err.Error()})
		return
	}
	if !s.validateSinkTargetsOrRespond(w, r, *sk, true) {
		return
	}
	pingCtx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
	defer cancel()
	if err := s.sinkMgr.PingSink(pingCtx, *sk); err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "sink_id": id})
}

var (
	errDeprecatedLocalPGSinkProbe    = errors.New("deprecated_local_pg_sink")
	errProbeSecretWithModifiedTarget = errors.New("cannot reuse stored secrets when target host or endpoint is modified")
	errDuplicateCaseConfigKey        = errors.New("duplicate case-variant config keys are not allowed")
	errStoreUnavailable              = errors.New("store unavailable")
)

func (s *Server) getSink(ctx context.Context, id string) (*model.Sink, error) {
	if s.store != nil {
		return s.store.GetSink(ctx, id)
	}
	if s.routeStore != nil {
		return s.routeStore.GetSink(ctx, id)
	}
	return nil, errStoreUnavailable
}

func (s *Server) getRoute(ctx context.Context, id string) (*model.Route, error) {
	if s.store != nil {
		return s.store.GetRoute(ctx, id)
	}
	if s.routeStore != nil {
		return s.routeStore.GetRoute(ctx, id)
	}
	return nil, errStoreUnavailable
}

func writeSinkConfigError(w http.ResponseWriter, err error, includeOK bool) {
	code := "secret_reuse_rejected"
	if errors.Is(err, errDuplicateCaseConfigKey) {
		code = "invalid_sink_config"
	}
	resp := map[string]any{
		"error": err.Error(),
		"code":  code,
	}
	if includeOK {
		resp["ok"] = false
	}
	writeJSON(w, http.StatusBadRequest, resp)
}

func (s *Server) prepareProbeSink(ctx context.Context, sinkID, sinkType string, cfg map[string]any) (model.Sink, error) {
	sk := model.Sink{
		ID:     strings.TrimSpace(sinkID),
		Type:   strings.TrimSpace(sinkType),
		Config: cfg,
	}
	if store.IsLocalPGWideSinkType(sk.Type) {
		return sk, errDeprecatedLocalPGSinkProbe
	}
	var existing *model.Sink
	if sk.ID != "" {
		if cur, err := s.getSink(ctx, sk.ID); err == nil && cur != nil {
			existing = cur
			if sk.Type == "" {
				sk.Type = cur.Type
			}
			if store.IsLocalPGWideSinkType(sk.Type) {
				return sk, errDeprecatedLocalPGSinkProbe
			}
		}
	}
	var err error
	sk, err = reconcileSinkSecretsOnUpdate(sk, existing)
	if err != nil {
		return sk, err
	}
	if sk.Type == "" {
		return sk, errors.New("sink type is required")
	}
	if store.IsLocalPGWideSinkType(sk.Type) {
		return sk, errDeprecatedLocalPGSinkProbe
	}
	return sk, nil
}

func handleProbePrepError(w http.ResponseWriter, err error) {
	if errors.Is(err, errDeprecatedLocalPGSinkProbe) {
		writeDeprecatedLocalPGSinkError(w)
		return
	}
	if errors.Is(err, errDuplicateCaseConfigKey) || errors.Is(err, errProbeSecretWithModifiedTarget) {
		writeSinkConfigError(w, err, true)
		return
	}
	writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
}

func (s *Server) handleTestRawSink(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Type   string         `json:"type"`
		SinkID string         `json:"sink_id"`
		Config map[string]any `json:"config"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	sk, err := s.prepareProbeSink(r.Context(), req.SinkID, req.Type, req.Config)
	if err != nil {
		handleProbePrepError(w, err)
		return
	}
	if !s.validateSinkTargetsOrRespond(w, r, sk, true) {
		return
	}
	if sk.ID == "" {
		sk.ID = "probe-tmp"
	}
	inst, err := s.sinkMgr.BuildSink(sk)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	defer func() { _ = inst.Close() }()

	pingCtx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
	defer cancel()
	if err := inst.Ping(pingCtx); err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleInspectSinkSchema(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Type   string         `json:"type"`
		SinkID string         `json:"sink_id"`
		Config map[string]any `json:"config"`
		Table  string         `json:"table"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	sk, err := s.prepareProbeSink(r.Context(), req.SinkID, req.Type, req.Config)
	if err != nil {
		handleProbePrepError(w, err)
		return
	}
	if !s.validateSinkTargetsOrRespond(w, r, sk, false) {
		return
	}

	inst, err := s.sinkMgr.BuildSink(sk)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	defer func() { _ = inst.Close() }()

	insp, ok := inst.(sink.SchemaInspector)
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "sink type does not support schema inspection"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()

	tbl := strings.TrimSpace(req.Table)
	if tbl == "" {
		tables, err := insp.ListTables(ctx)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
			return
		}
		if tables == nil {
			tables = []string{}
		}
		writeJSON(w, http.StatusOK, map[string]any{"tables": tables})
		return
	}

	cols, err := insp.InspectColumns(ctx, tbl)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
		return
	}
	if cols == nil {
		cols = []model.DBColumnInfo{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"table": tbl, "columns": cols})
}

// ---------- Routes & Forwarding Rules ----------

func (s *Server) handleListRoutes(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListRoutes(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	if items == nil {
		items = []model.Route{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleUpsertRoute(w http.ResponseWriter, r *http.Request) {
	var rt model.Route
	if !decodeJSONBody(w, r, &rt) {
		return
	}
	if sinkID := strings.TrimSpace(rt.SinkID); sinkID != "" {
		if sk, err := s.store.GetSink(r.Context(), sinkID); err == nil && sk != nil {
			if store.IsLocalPGWideSinkType(sk.Type) {
				writeDeprecatedLocalPGSinkError(w)
				return
			}
			if sk.LifecycleStatus == "draining" || sk.LifecycleStatus == "archived" {
				writeJSON(w, http.StatusConflict, map[string]any{
					"error": "Target sink is draining or archived; binding new rules is not allowed",
					"code":  "sink_not_active",
				})
				return
			}
		}
	}
	saved, err := s.store.UpsertRoute(r.Context(), rt)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	if s.cache != nil {
		_ = s.cache.Reload(r.Context())
	}
	s.invalidateOverviewCache()
	s.publishClusterEvent(r.Context(), clusterEventCacheReload, saved.ID)
	s.audit(r, s.actorFromRequest(r), "route_upserted", "route", saved.ID, "ok", map[string]any{
		"product_id": saved.ProductID,
		"sink_id":    saved.SinkID,
	})
	writeJSON(w, http.StatusOK, saved)
}

type routeUpdateResponse struct {
	*model.Route
	CleanedSinks  []string `json:"cleaned_sinks"`
	DrainingSinks []string `json:"draining_sinks"`
	ArchivedSinks []string `json:"archived_sinks"`
}

func (s *Server) handleUpdateRoute(w http.ResponseWriter, r *http.Request) {
	if s.routeStore == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "store unavailable"})
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	existing, err := s.routeStore.GetRoute(r.Context(), id)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]any{"error": err.Error()})
		return
	}

	var rt model.Route
	if !decodeJSONBody(w, r, &rt) {
		return
	}
	rt.ID = id
	rt.Name = strings.TrimSpace(rt.Name)
	rt.ProductID = strings.TrimSpace(rt.ProductID)
	rt.GroupID = strings.TrimSpace(rt.GroupID)
	rt.DeviceID = strings.TrimSpace(rt.DeviceID)
	rt.Protocol = strings.TrimSpace(rt.Protocol)
	rt.SinkID = strings.TrimSpace(rt.SinkID)
	if rt.SinkID == "" {
		rt.SinkID = existing.SinkID
	}
	if rt.Priority == 0 {
		rt.Priority = existing.Priority
	}
	targetSink, err := s.routeStore.GetSink(r.Context(), rt.SinkID)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "target sink not found: " + err.Error()})
		return
	}
	if store.IsLocalPGWideSinkType(targetSink.Type) && rt.Enabled {
		writeDeprecatedLocalPGSinkError(w)
		return
	}
	if rt.SinkID != existing.SinkID && (targetSink.LifecycleStatus == "draining" || targetSink.LifecycleStatus == "archived") {
		writeJSON(w, http.StatusConflict, map[string]any{
			"error": "Target sink is draining or archived; binding rules is not allowed",
			"code":  "sink_not_active",
		})
		return
	}

	saved, summary, err := s.routeStore.UpdateRouteWithOrphanProtection(r.Context(), rt)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]any{"error": err.Error()})
		return
	}
	if s.cache != nil {
		if err := s.cache.Reload(r.Context()); err != nil {
			slog.Warn("cache reload after route update failed", "err", err)
		}
	}
	if summary == nil {
		summary = &store.OrphanSinkSummary{}
	}
	cleaned := nonNilStrings(summary.CleanedSinks)
	draining := nonNilStrings(summary.DrainingSinks)
	archived := nonNilStrings(summary.ArchivedSinks)
	hasOrphanChanges := len(cleaned) > 0 || len(draining) > 0 || len(archived) > 0
	if hasOrphanChanges {
		s.invalidateBacklog(r.Context(), "")
		s.reloadSinks(r.Context())
		s.publishClusterEvent(r.Context(), clusterEventCacheReload, saved.ID)
		s.publishClusterEvent(r.Context(), clusterEventSinkReload, saved.ID)
	} else {
		s.invalidateOverviewCache()
		s.publishClusterEvent(r.Context(), clusterEventCacheReload, saved.ID)
	}
	s.audit(r, s.actorFromRequest(r), "route_updated", "route", saved.ID, "ok", map[string]any{
		"product_id":     saved.ProductID,
		"sink_id":        saved.SinkID,
		"enabled":        saved.Enabled,
		"cleaned_sinks":  cleaned,
		"draining_sinks": draining,
		"archived_sinks": archived,
	})
	writeJSON(w, http.StatusOK, routeUpdateResponse{
		Route:         saved,
		CleanedSinks:  cleaned,
		DrainingSinks: draining,
		ArchivedSinks: archived,
	})
}

func (s *Server) handleToggleRoute(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	var req struct {
		Enabled bool `json:"enabled"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	if req.Enabled {
		if rt, err := s.store.GetRoute(r.Context(), id); err == nil && rt != nil {
			if sk, sErr := s.store.GetSink(r.Context(), rt.SinkID); sErr == nil && sk != nil && store.IsLocalPGWideSinkType(sk.Type) {
				writeDeprecatedLocalPGSinkError(w)
				return
			}
		}
	}
	if err := s.store.ToggleRouteEnabled(r.Context(), id, req.Enabled); err != nil {
		code := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			code = http.StatusNotFound
		}
		writeJSON(w, code, map[string]any{"error": err.Error()})
		return
	}
	if s.cache != nil {
		_ = s.cache.Reload(r.Context())
	}
	s.invalidateOverviewCache()
	s.publishClusterEvent(r.Context(), clusterEventCacheReload, id)
	s.audit(r, s.actorFromRequest(r), "route_toggled", "route", id, "ok", map[string]any{"enabled": req.Enabled})
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "enabled": req.Enabled})
}

func (s *Server) handleDeleteRoute(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	summary, err := s.store.DeleteRouteWithOrphanProtection(r.Context(), id)
	if err != nil {
		code := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			code = http.StatusNotFound
		}
		writeJSON(w, code, map[string]any{"error": err.Error()})
		return
	}
	s.invalidateBacklog(r.Context(), "")
	if s.cache != nil {
		_ = s.cache.Reload(r.Context())
	}
	if s.outbox != nil {
		if err := s.outbox.ReloadSinks(r.Context()); err != nil {
			slog.Warn("outbox reload after route delete failed", "err", err)
		}
	}
	s.publishClusterEvent(r.Context(), clusterEventCacheReload, id)
	s.publishClusterEvent(r.Context(), clusterEventSinkReload, id)
	if summary == nil {
		summary = &store.OrphanSinkSummary{}
	}
	cleaned := nonNilStrings(summary.CleanedSinks)
	draining := nonNilStrings(summary.DrainingSinks)
	archived := nonNilStrings(summary.ArchivedSinks)
	s.audit(r, s.actorFromRequest(r), "route_deleted", "route", id, "ok", map[string]any{
		"cleaned_sinks":  cleaned,
		"draining_sinks": draining,
		"archived_sinks": archived,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"deleted":        id,
		"cleaned_sinks":  cleaned,
		"draining_sinks": draining,
		"archived_sinks": archived,
	})
}

func (s *Server) handleBatchDeleteRoutes(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RouteIDs []string `json:"route_ids"`
		IDs      []string `json:"ids"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	ids := mergeTrimmedIDs(req.RouteIDs, req.IDs)
	if len(ids) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "route_ids is required"})
		return
	}

	res, err := s.store.BatchDeleteRoutes(r.Context(), ids)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	s.invalidateBacklog(r.Context(), "")
	if s.cache != nil {
		if err := s.cache.Reload(r.Context()); err != nil {
			slog.Warn("cache reload after routes batch delete failed", "err", err)
		}
	}
	if s.outbox != nil {
		if err := s.outbox.ReloadSinks(r.Context()); err != nil {
			slog.Warn("outbox reload after routes batch delete failed", "err", err)
		}
	}
	if res.DeletedCount > 0 {
		joined := strings.Join(res.Deleted, ",")
		s.publishClusterEvent(r.Context(), clusterEventCacheReload, joined)
		s.publishClusterEvent(r.Context(), clusterEventSinkReload, joined)
	}
	s.audit(r, s.actorFromRequest(r), "routes_batch_deleted", "route", strings.Join(res.Deleted, ","), "ok", map[string]any{
		"deleted_count":  res.DeletedCount,
		"failed_count":   len(res.Failed),
		"cleaned_sinks":  res.CleanedSinks,
		"draining_sinks": res.DrainingSinks,
		"archived_sinks": res.ArchivedSinks,
	})
	if res.DeletedCount == 0 && len(res.Failed) > 0 {
		writeJSON(w, http.StatusNotFound, map[string]any{
			"error":          res.Failed[0].Reason,
			"deleted":        res.Deleted,
			"deleted_count":  res.DeletedCount,
			"failed":         res.Failed,
			"cleaned_sinks":  nonNilStrings(res.CleanedSinks),
			"draining_sinks": nonNilStrings(res.DrainingSinks),
			"archived_sinks": nonNilStrings(res.ArchivedSinks),
		})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleCreateForwardingRule(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID             string      `json:"id"`
		Name           string      `json:"name"`
		ProductID      string      `json:"product_id"`
		GroupID        string      `json:"group_id"`
		DeviceID       string      `json:"device_id"`
		Protocol       string      `json:"protocol"`
		Enabled        *bool       `json:"enabled"`
		Priority       int         `json:"priority"`
		ExistingSinkID string      `json:"existing_sink_id"`
		NewSink        *model.Sink `json:"new_sink"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}

	var sinkInput *model.Sink
	createNewSink := false
	sinkID := strings.TrimSpace(req.ExistingSinkID)
	if req.NewSink != nil {
		sk := *req.NewSink
		if store.IsLocalPGWideSinkType(sk.Type) {
			writeDeprecatedLocalPGSinkError(w)
			return
		}
		sk.ID = strings.TrimSpace(sk.ID)
		if sk.ID == "" {
			sk.ID = store.NewUUIDv4()
		}
		if sk.Name == "" {
			sk.Name = sk.ID
		}
		if strings.TrimSpace(sk.LifecycleStatus) == "" {
			sk.LifecycleStatus = "active"
		}
		sinkInput = &sk
		createNewSink = true
		sinkID = sk.ID
	} else {
		if sinkID == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "existing_sink_id or new_sink is required"})
			return
		}
		existing, err := s.getSink(r.Context(), sinkID)
		if err != nil {
			if errors.Is(err, errStoreUnavailable) {
				writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "store unavailable"})
				return
			}
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "target sink not found: " + err.Error()})
			return
		}
		if store.IsLocalPGWideSinkType(existing.Type) {
			writeDeprecatedLocalPGSinkError(w)
			return
		}
		if existing.LifecycleStatus == "draining" || existing.LifecycleStatus == "archived" {
			writeJSON(w, http.StatusConflict, map[string]any{
				"error": "Target sink is draining or archived; binding new rules is not allowed",
				"code":  "sink_not_active",
			})
			return
		}
	}

	ruleID := strings.TrimSpace(req.ID)
	if ruleID == "" {
		ruleID = store.NewUUIDv4()
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	rt := model.Route{
		ID:        ruleID,
		Name:      strings.TrimSpace(req.Name),
		ProductID: strings.TrimSpace(req.ProductID),
		GroupID:   strings.TrimSpace(req.GroupID),
		DeviceID:  strings.TrimSpace(req.DeviceID),
		Protocol:  strings.TrimSpace(req.Protocol),
		SinkID:    sinkID,
		Enabled:   enabled,
		Priority:  req.Priority,
	}
	if sinkInput != nil && !s.validateSinkTargetsOrRespond(w, r, *sinkInput, false) {
		return
	}
	if s.store == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "store unavailable"})
		return
	}
	savedSink, savedRoute, err := s.store.SaveForwardingRuleInTx(r.Context(), sinkInput, createNewSink, rt)
	if err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			writeJSON(w, http.StatusConflict, map[string]any{
				"error": err.Error(),
				"code":  "sink_already_exists",
			})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "save forwarding rule: " + err.Error()})
		return
	}

	s.invalidateBacklog(r.Context(), savedRoute.SinkID)
	if s.cache != nil {
		if err := s.cache.Reload(r.Context()); err != nil {
			slog.Warn("cache reload after forwarding-rule failed", "err", err)
		}
	}
	if s.outbox != nil {
		if err := s.outbox.ReloadSinks(r.Context()); err != nil {
			slog.Warn("outbox reload after forwarding-rule failed", "err", err)
		}
	}
	s.publishClusterEvent(r.Context(), clusterEventCacheReload, savedRoute.ID)
	s.publishClusterEvent(r.Context(), clusterEventSinkReload, savedRoute.SinkID)
	s.audit(r, s.actorFromRequest(r), "forwarding_rule_created", "route", savedRoute.ID, "ok", map[string]any{
		"sink_id":    savedRoute.SinkID,
		"product_id": savedRoute.ProductID,
		"group_id":   savedRoute.GroupID,
		"device_id":  savedRoute.DeviceID,
	})
	var respSink any
	if savedSink != nil {
		masked := maskSinkSecrets(*savedSink)
		respSink = &masked
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"rule": savedRoute,
		"sink": respSink,
	})
}

func (s *Server) handleUpdateForwardingRule(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	existing, err := s.getRoute(r.Context(), id)
	if err != nil {
		if errors.Is(err, errStoreUnavailable) {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "store unavailable"})
			return
		}
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]any{"error": err.Error()})
		return
	}

	type sinkUpdateInput struct {
		ID              string         `json:"id"`
		Name            string         `json:"name"`
		Type            string         `json:"type"`
		Enabled         *bool          `json:"enabled"`
		Config          map[string]any `json:"config"`
		MaxBacklogCount int64          `json:"max_backlog_count"`
		MaxBacklogBytes int64          `json:"max_backlog_bytes"`
		TTLSeconds      int            `json:"ttl_seconds"`
		OverflowPolicy  string         `json:"overflow_policy"`
	}
	var req struct {
		Name           string           `json:"name"`
		ProductID      string           `json:"product_id"`
		GroupID        string           `json:"group_id"`
		DeviceID       string           `json:"device_id"`
		Protocol       string           `json:"protocol"`
		Enabled        *bool            `json:"enabled"`
		Priority       int              `json:"priority"`
		ExistingSinkID string           `json:"existing_sink_id"`
		UpdateSink     *sinkUpdateInput `json:"update_sink"`
		NewSink        *model.Sink      `json:"new_sink"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}

	nextRouteEnabled := existing.Enabled
	if req.Enabled != nil {
		nextRouteEnabled = *req.Enabled
	}

	var sinkInput *model.Sink
	createNewSink := false
	sinkID := strings.TrimSpace(req.ExistingSinkID)
	if req.UpdateSink != nil {
		targetSinkID := strings.TrimSpace(req.UpdateSink.ID)
		if targetSinkID == "" {
			targetSinkID = existing.SinkID
		}
		curSink, err := s.getSink(r.Context(), targetSinkID)
		if err != nil {
			if errors.Is(err, errStoreUnavailable) {
				writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "store unavailable"})
				return
			}
			status := http.StatusBadRequest
			if errors.Is(err, store.ErrNotFound) {
				status = http.StatusNotFound
			}
			writeJSON(w, status, map[string]any{"error": "target sink not found: " + err.Error()})
			return
		}
		sk := *curSink
		if n := strings.TrimSpace(req.UpdateSink.Name); n != "" {
			sk.Name = n
		}
		if t := strings.TrimSpace(req.UpdateSink.Type); t != "" {
			sk.Type = t
		}
		if req.UpdateSink.Enabled != nil {
			sk.Enabled = *req.UpdateSink.Enabled
		}
		if store.IsLocalPGWideSinkType(sk.Type) && (!store.IsLocalPGWideSinkType(curSink.Type) || sk.Enabled || nextRouteEnabled) {
			writeDeprecatedLocalPGSinkError(w)
			return
		}
		if req.UpdateSink.Config != nil {
			sk.Config = req.UpdateSink.Config
		} else if !strings.EqualFold(sk.Type, curSink.Type) {
			// Changing sink type without providing new config must not carry over old secrets.
			sk.Config = nil
		}
		if req.UpdateSink.MaxBacklogCount > 0 {
			sk.MaxBacklogCount = req.UpdateSink.MaxBacklogCount
		}
		if req.UpdateSink.MaxBacklogBytes > 0 {
			sk.MaxBacklogBytes = req.UpdateSink.MaxBacklogBytes
		}
		if req.UpdateSink.TTLSeconds > 0 {
			sk.TTLSeconds = req.UpdateSink.TTLSeconds
		}
		if pol := strings.TrimSpace(req.UpdateSink.OverflowPolicy); pol != "" {
			sk.OverflowPolicy = pol
		}
		sk, err = reconcileSinkSecretsOnUpdate(sk, curSink)
		if err != nil {
			writeSinkConfigError(w, err, false)
			return
		}
		sinkInput = &sk
		sinkID = sk.ID
	} else if req.NewSink != nil {
		sk := *req.NewSink
		if store.IsLocalPGWideSinkType(sk.Type) {
			writeDeprecatedLocalPGSinkError(w)
			return
		}
		sk.ID = strings.TrimSpace(sk.ID)
		if sk.ID == "" {
			sk.ID = store.NewUUIDv4()
		}
		if sk.Name == "" {
			sk.Name = sk.ID
		}
		if strings.TrimSpace(sk.LifecycleStatus) == "" {
			sk.LifecycleStatus = "active"
		}
		sinkInput = &sk
		createNewSink = true
		sinkID = sk.ID
	} else {
		if sinkID == "" {
			sinkID = existing.SinkID
		}
		curSink, err := s.getSink(r.Context(), sinkID)
		if err != nil {
			if errors.Is(err, errStoreUnavailable) {
				writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "store unavailable"})
				return
			}
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "target sink not found: " + err.Error()})
			return
		}
		if store.IsLocalPGWideSinkType(curSink.Type) && nextRouteEnabled {
			writeDeprecatedLocalPGSinkError(w)
			return
		}
		if sinkID != existing.SinkID && (curSink.LifecycleStatus == "draining" || curSink.LifecycleStatus == "archived") {
			writeJSON(w, http.StatusConflict, map[string]any{
				"error": "Target sink is draining or archived; binding rules is not allowed",
				"code":  "sink_not_active",
			})
			return
		}
	}

	name := strings.TrimSpace(req.Name)
	if name == "" {
		name = existing.Name
	}
	enabled := nextRouteEnabled
	priority := req.Priority
	if priority == 0 {
		priority = existing.Priority
	}

	rt := model.Route{
		ID:        id,
		Name:      name,
		ProductID: strings.TrimSpace(req.ProductID),
		GroupID:   strings.TrimSpace(req.GroupID),
		DeviceID:  strings.TrimSpace(req.DeviceID),
		Protocol:  strings.TrimSpace(req.Protocol),
		SinkID:    sinkID,
		Enabled:   enabled,
		Priority:  priority,
	}
	if sinkInput != nil && !s.validateSinkTargetsOrRespond(w, r, *sinkInput, false) {
		return
	}
	if s.store == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "store unavailable"})
		return
	}
	savedSink, savedRoute, err := s.store.SaveForwardingRuleInTx(r.Context(), sinkInput, createNewSink, rt)
	if err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			writeJSON(w, http.StatusConflict, map[string]any{
				"error": err.Error(),
				"code":  "sink_already_exists",
			})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "save forwarding rule: " + err.Error()})
		return
	}

	s.invalidateBacklog(r.Context(), savedRoute.SinkID)
	if s.cache != nil {
		if err := s.cache.Reload(r.Context()); err != nil {
			slog.Warn("cache reload after forwarding-rule update failed", "err", err)
		}
	}
	if s.outbox != nil {
		if err := s.outbox.ReloadSinks(r.Context()); err != nil {
			slog.Warn("outbox reload after forwarding-rule update failed", "err", err)
		}
	}
	s.publishClusterEvent(r.Context(), clusterEventCacheReload, savedRoute.ID)
	s.publishClusterEvent(r.Context(), clusterEventSinkReload, savedRoute.SinkID)
	s.audit(r, s.actorFromRequest(r), "forwarding_rule_updated", "route", savedRoute.ID, "ok", map[string]any{
		"sink_id":    savedRoute.SinkID,
		"product_id": savedRoute.ProductID,
		"group_id":   savedRoute.GroupID,
		"device_id":  savedRoute.DeviceID,
		"enabled":    savedRoute.Enabled,
	})
	var maskedSink any
	if savedSink != nil {
		masked := maskSinkSecrets(*savedSink)
		maskedSink = &masked
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"rule": savedRoute,
		"sink": maskedSink,
	})
}

// ---------- Outbox Queue, Dead-Letter Retry & Cleanup ----------

func (s *Server) handleListOutbox(w http.ResponseWriter, r *http.Request) {
	if s.routeStore == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "store unavailable"})
		return
	}
	sinkID := strings.TrimSpace(r.URL.Query().Get("sink_id"))
	status := strings.TrimSpace(r.URL.Query().Get("status"))
	limit := parseIntQuery(r, "limit", 100)

	items, err := s.routeStore.ListOutbox(r.Context(), sinkID, status, limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	if items == nil {
		items = []model.OutboxItem{}
	}
	counts := s.getOverviewDBSnapshot(r.Context(), false).totalOutbox
	writeJSON(w, http.StatusOK, map[string]any{
		"items":  items,
		"counts": counts,
	})
}

func (s *Server) handleReplayOutbox(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SinkID         string  `json:"sink_id"`
		IDs            []int64 `json:"ids"`
		ExtendTTLHours int     `json:"extend_ttl_hours"`
	}
	if !decodeOptionalJSONBody(w, r, &req) {
		return
	}
	extend := 24 * time.Hour
	if req.ExtendTTLHours > 0 {
		extend = time.Duration(req.ExtendTTLHours) * time.Hour
	}
	replayed, err := s.store.ReplayOutboxDeadLetters(r.Context(), req.SinkID, req.IDs, extend)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	if replayed > 0 {
		s.invalidateBacklog(r.Context(), req.SinkID)
		s.reloadSinks(r.Context())
		s.publishClusterEvent(r.Context(), clusterEventSinkReload, req.SinkID)
	}
	s.audit(r, s.actorFromRequest(r), "outbox_replayed", "outbox", req.SinkID, "ok", map[string]any{
		"replayed": replayed,
		"ids":      req.IDs,
	})
	writeJSON(w, http.StatusOK, map[string]any{"replayed": replayed})
}

func (s *Server) handleCleanupOutbox(w http.ResponseWriter, r *http.Request) {
	if s.outbox == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "outbox dispatcher unavailable"})
		return
	}
	var req struct {
		OlderThanSeconds int `json:"older_than_seconds"`
	}
	if !decodeOptionalJSONBody(w, r, &req) {
		return
	}
	olderThan := s.cfg.OutboxDeliveredRetention
	if req.OlderThanSeconds > 0 {
		olderThan = time.Duration(req.OlderThanSeconds) * time.Second
	}
	if olderThan <= 0 {
		olderThan = 24 * time.Hour
	}
	deleted, err := s.outbox.CleanupDeliveredNow(r.Context(), olderThan)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	s.invalidateBacklog(r.Context(), "")
	s.audit(r, s.actorFromRequest(r), "outbox_cleaned", "outbox", "delivered", "ok", map[string]any{
		"deleted":    deleted,
		"older_than": olderThan.String(),
	})
	writeJSON(w, http.StatusOK, map[string]any{"deleted": deleted})
}

// ---------- Secret Masking, Preservation & SSRF Guard ----------

var sensitiveSinkKeys = map[string]bool{
	"password":   true,
	"secret":     true,
	"secret_key": true,
	"token":      true,
}

func isURLConfigKey(lowerKey string) bool {
	switch lowerKey {
	case "url", "ping_url", "endpoint", "broker", "dsn":
		return true
	default:
		return false
	}
}

func isSensitiveHeaderKey(k string) bool {
	lk := strings.ToLower(strings.TrimSpace(k))
	if lk == "" {
		return false
	}
	return lk == "authorization" ||
		strings.Contains(lk, "key") ||
		strings.Contains(lk, "token") ||
		strings.Contains(lk, "secret") ||
		strings.Contains(lk, "password") ||
		strings.Contains(lk, "auth")
}

func maskURLPassword(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || !strings.Contains(trimmed, "://") || !strings.Contains(trimmed, "@") {
		return raw
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.User == nil {
		return raw
	}
	pwd, hasPwd := u.User.Password()
	if !hasPwd || pwd == "" {
		return raw
	}
	u.User = url.UserPassword(u.User.Username(), "***")
	return strings.Replace(u.String(), ":%2A%2A%2A@", ":***@", 1)
}

func isMaskedSecretSentinel(s string) bool {
	return strings.TrimSpace(s) == "***"
}

func restoreURLPassword(newRaw, oldRaw string) string {
	newTrim := strings.TrimSpace(newRaw)
	oldTrim := strings.TrimSpace(oldRaw)
	if newTrim == "" || oldTrim == "" || !strings.Contains(newTrim, "://") || !strings.Contains(oldTrim, "://") {
		return newRaw
	}
	nu, err1 := url.Parse(newTrim)
	ou, err2 := url.Parse(oldTrim)
	if err1 != nil || err2 != nil || nu.User == nil || ou.User == nil {
		return newRaw
	}
	np, hasNewPwd := nu.User.Password()
	op, hasOldPwd := ou.User.Password()
	if !hasOldPwd || op == "" {
		return newRaw
	}
	if !hasNewPwd || !isMaskedSecretSentinel(np) {
		return newRaw
	}
	if !strings.EqualFold(nu.Scheme, ou.Scheme) || !strings.EqualFold(nu.Host, ou.Host) {
		return newRaw
	}
	nu.User = url.UserPassword(nu.User.Username(), op)
	return nu.String()
}

func maskHeadersValue(v any) any {
	switch m := v.(type) {
	case map[string]any:
		cp := make(map[string]any, len(m))
		for hk, hv := range m {
			if isSensitiveHeaderKey(hk) {
				if str, ok := hv.(string); ok && str != "" {
					cp[hk] = "***"
					continue
				}
			}
			cp[hk] = maskHeadersValue(hv)
		}
		return cp
	case map[string]string:
		cp := make(map[string]string, len(m))
		for hk, hv := range m {
			if isSensitiveHeaderKey(hk) && hv != "" {
				cp[hk] = "***"
				continue
			}
			cp[hk] = hv
		}
		return cp
	default:
		return v
	}
}

func preserveHeadersValue(newVal, oldVal any) any {
	oldLower := make(map[string]string)
	switch om := oldVal.(type) {
	case map[string]any:
		for k, v := range om {
			if s, ok := v.(string); ok && s != "" {
				oldLower[strings.ToLower(k)] = s
			}
		}
	case map[string]string:
		for k, v := range om {
			if v != "" {
				oldLower[strings.ToLower(k)] = v
			}
		}
	}
	if len(oldLower) == 0 {
		return newVal
	}
	switch nm := newVal.(type) {
	case map[string]any:
		cp := make(map[string]any, len(nm))
		for k, v := range nm {
			lk := strings.ToLower(k)
			if isSensitiveHeaderKey(k) {
				if s, ok := v.(string); ok && isMaskedSecretSentinel(s) {
					if oldS, exists := oldLower[lk]; exists {
						cp[k] = oldS
						continue
					}
				}
			}
			cp[k] = v
		}
		return cp
	case map[string]string:
		cp := make(map[string]string, len(nm))
		for k, v := range nm {
			lk := strings.ToLower(k)
			if isSensitiveHeaderKey(k) && isMaskedSecretSentinel(v) {
				if oldS, exists := oldLower[lk]; exists {
					cp[k] = oldS
					continue
				}
			}
			cp[k] = v
		}
		return cp
	default:
		return newVal
	}
}

func maskConfigMap(cfg map[string]any) map[string]any {
	cp := make(map[string]any, len(cfg))
	for k, v := range cfg {
		lk := strings.ToLower(k)
		if sensitiveSinkKeys[lk] {
			if str, ok := v.(string); ok && str != "" {
				cp[k] = "***"
				continue
			}
		}
		if lk == "headers" {
			cp[k] = maskHeadersValue(v)
			continue
		}
		if isURLConfigKey(lk) {
			if str, ok := v.(string); ok {
				cp[k] = maskURLPassword(str)
				continue
			}
		}
		if nested, ok := v.(map[string]any); ok {
			cp[k] = maskConfigMap(nested)
			continue
		}
		cp[k] = v
	}
	return cp
}

func maskSinkSecrets(sk model.Sink) model.Sink {
	if len(sk.Config) == 0 {
		return sk
	}
	sk.Config = maskConfigMap(sk.Config)
	return sk
}

func reconcileSinkSecretsOnUpdate(sk model.Sink, existing *model.Sink) (model.Sink, error) {
	if err := validateNoCaseCollidingKeys(sk.Config); err != nil {
		return sk, err
	}
	if existing == nil {
		return sk, nil
	}
	if strings.TrimSpace(sk.Type) == "" {
		sk.Type = existing.Type
	}
	if probeTargetModified(sk.Type, sk.Config, existing) {
		if configContainsMaskedSecret(sk.Config) {
			return sk, errProbeSecretWithModifiedTarget
		}
		return sk, nil
	}
	return preserveSinkSecretsFromExisting(sk, existing), nil
}

func preserveSinkSecretsFromExisting(sk model.Sink, existing *model.Sink) model.Sink {
	if existing == nil || len(existing.Config) == 0 || sk.Config == nil {
		return sk
	}
	sk.Config = preserveConfigMapSecrets(sk.Config, existing.Config)
	return sk
}

func preserveConfigMapSecrets(newCfg, oldCfg map[string]any) map[string]any {
	if len(oldCfg) == 0 || newCfg == nil {
		return newCfg
	}
	cp := make(map[string]any, len(newCfg))
	newLowerKeys := make(map[string]string, len(newCfg))
	for k, v := range newCfg {
		cp[k] = v
		newLowerKeys[strings.ToLower(k)] = k
	}

	for oldK, oldV := range oldCfg {
		lk := strings.ToLower(oldK)
		if sensitiveSinkKeys[lk] {
			if oldStr, ok := oldV.(string); ok {
				if oldStr == "" {
					continue
				}
				newK, hasNew := newLowerKeys[lk]
				if !hasNew {
					cp[oldK] = oldStr
					continue
				}
				if curStr, ok := cp[newK].(string); ok && isMaskedSecretSentinel(curStr) {
					cp[newK] = oldStr
				}
				continue
			}
		}
		if lk == "headers" {
			if newK, hasNew := newLowerKeys[lk]; hasNew {
				cp[newK] = preserveHeadersValue(cp[newK], oldV)
			} else {
				cp[oldK] = oldV
			}
			continue
		}
		if isURLConfigKey(lk) {
			if oldStr, ok2 := oldV.(string); ok2 {
				if newK, hasNew := newLowerKeys[lk]; hasNew {
					if newStr, ok1 := cp[newK].(string); ok1 {
						cp[newK] = restoreURLPassword(newStr, oldStr)
					}
				}
				continue
			}
		}
		if oldNested, ok := oldV.(map[string]any); ok {
			if newK, hasNew := newLowerKeys[lk]; hasNew {
				if newNested, ok2 := cp[newK].(map[string]any); ok2 {
					cp[newK] = preserveConfigMapSecrets(newNested, oldNested)
				}
			}
		}
	}
	return cp
}

var probeTargetKeys = []string{"url", "ping_url", "endpoint", "host", "port", "brokers", "broker", "namesrv_addr", "dsn"}

func lookupConfigLower(cfg map[string]any, lowerKey string) (any, bool, error) {
	var matched any
	matches := 0
	for k, v := range cfg {
		if strings.ToLower(k) == lowerKey {
			matched = v
			matches++
		}
	}
	if matches > 1 {
		return nil, true, fmt.Errorf("%w: %q", errDuplicateCaseConfigKey, lowerKey)
	}
	return matched, matches == 1, nil
}

func validateNoCaseCollidingHeaders(v any) error {
	switch hm := v.(type) {
	case map[string]any:
		seen := make(map[string]string, len(hm))
		for k, hv := range hm {
			lk := strings.ToLower(k)
			if prev, exists := seen[lk]; exists {
				return fmt.Errorf("%w: header %q and %q", errDuplicateCaseConfigKey, prev, k)
			}
			seen[lk] = k
			if err := validateNoCaseCollidingHeaders(hv); err != nil {
				return err
			}
		}
	case map[string]string:
		seen := make(map[string]string, len(hm))
		for k := range hm {
			lk := strings.ToLower(k)
			if prev, exists := seen[lk]; exists {
				return fmt.Errorf("%w: header %q and %q", errDuplicateCaseConfigKey, prev, k)
			}
			seen[lk] = k
		}
	}
	return nil
}

func validateNoCaseCollidingKeys(cfg map[string]any) error {
	if len(cfg) == 0 {
		return nil
	}
	seen := make(map[string]string, len(cfg))
	for k, v := range cfg {
		lk := strings.ToLower(k)
		if prev, exists := seen[lk]; exists {
			return fmt.Errorf("%w: %q and %q", errDuplicateCaseConfigKey, prev, k)
		}
		seen[lk] = k
		if lk == "table_mapping" || lk == "column_mapping" {
			continue
		}
		if lk == "headers" {
			if err := validateNoCaseCollidingHeaders(v); err != nil {
				return err
			}
			continue
		}
		if nested, ok := v.(map[string]any); ok {
			if err := validateNoCaseCollidingKeys(nested); err != nil {
				return err
			}
		}
	}
	return nil
}

func normalizeTargetValue(lowerKey string, val any) string {
	if val == nil {
		return ""
	}
	if lowerKey == "brokers" || lowerKey == "namesrv_addr" {
		var parts []string
		switch items := val.(type) {
		case string:
			parts = strings.Split(items, ",")
		case []string:
			parts = items
		case []any:
			for _, it := range items {
				if it != nil {
					parts = append(parts, fmt.Sprint(it))
				}
			}
		default:
			parts = []string{fmt.Sprint(val)}
		}
		norm := make([]string, 0, len(parts))
		for _, p := range parts {
			if pt := strings.ToLower(strings.TrimSpace(p)); pt != "" && pt != "<nil>" {
				norm = append(norm, pt)
			}
		}
		return strings.Join(norm, ",")
	}
	s := strings.TrimSpace(fmt.Sprint(val))
	if s == "" || s == "<nil>" {
		return ""
	}
	if isURLConfigKey(lowerKey) && strings.Contains(s, "://") {
		if u, err := url.Parse(s); err == nil {
			u.User = nil
			return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host) + u.Path
		}
	}
	if lowerKey == "host" {
		return strings.ToLower(s)
	}
	return s
}

func probeTargetModified(sinkType string, newCfg map[string]any, existing *model.Sink) bool {
	if existing == nil {
		return false
	}
	if sinkType != "" && !strings.EqualFold(strings.TrimSpace(sinkType), strings.TrimSpace(existing.Type)) {
		return true
	}
	if err := validateNoCaseCollidingKeys(newCfg); err != nil {
		return true
	}
	for _, tk := range probeTargetKeys {
		nv, _, nErr := lookupConfigLower(newCfg, tk)
		ov, _, oErr := lookupConfigLower(existing.Config, tk)
		if nErr != nil || oErr != nil {
			return true
		}
		if normalizeTargetValue(tk, nv) != normalizeTargetValue(tk, ov) {
			return true
		}
	}
	return false
}

func headersContainsMaskedSecret(v any) bool {
	switch hm := v.(type) {
	case map[string]any:
		for hk, hv := range hm {
			if isSensitiveHeaderKey(hk) {
				if str, ok := hv.(string); ok && strings.TrimSpace(str) == "***" {
					return true
				}
			}
			if headersContainsMaskedSecret(hv) {
				return true
			}
		}
	case map[string]string:
		for hk, hv := range hm {
			if isSensitiveHeaderKey(hk) && strings.TrimSpace(hv) == "***" {
				return true
			}
		}
	}
	return false
}

func configContainsMaskedSecret(cfg map[string]any) bool {
	for k, v := range cfg {
		lk := strings.ToLower(k)
		if sensitiveSinkKeys[lk] {
			if str, ok := v.(string); ok && strings.TrimSpace(str) == "***" {
				return true
			}
		}
		if lk == "headers" && headersContainsMaskedSecret(v) {
			return true
		}
		if isURLConfigKey(lk) {
			if str, ok := v.(string); ok && strings.Contains(str, "://") {
				if u, err := url.Parse(strings.TrimSpace(str)); err == nil && u.User != nil {
					if pwd, has := u.User.Password(); has && pwd == "***" {
						return true
					}
				}
			}
		}
		if nested, ok := v.(map[string]any); ok {
			if configContainsMaskedSecret(nested) {
				return true
			}
		}
	}
	return false
}

func (s *Server) validateSinkTargetsOrRespond(w http.ResponseWriter, r *http.Request, sk model.Sink, includeOK bool) bool {
	if err := s.validateSinkTargets(r.Context(), sk); err != nil {
		code := "ssrf_blocked"
		if errors.Is(err, errDuplicateCaseConfigKey) {
			code = "invalid_sink_config"
		}
		resp := map[string]any{
			"error": err.Error(),
			"code":  code,
		}
		if includeOK {
			resp["ok"] = false
		}
		writeJSON(w, http.StatusBadRequest, resp)
		return false
	}
	return true
}

func (s *Server) validateSinkTargets(ctx context.Context, sk model.Sink) error {
	allowLoopback := s.cfg != nil && s.cfg.AllowLoopbackSinks
	checkHost := func(raw string) error {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			return nil
		}
		hostOnly := raw
		if h, _, err := net.SplitHostPort(raw); err == nil && h != "" {
			hostOnly = h
		}
		hostOnly = strings.TrimPrefix(strings.TrimSuffix(hostOnly, "]"), "[")
		return sink.ValidateTargetHost(ctx, hostOnly, allowLoopback)
	}
	checkURL := func(raw string, httpOnly bool) error {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			return nil
		}
		if !strings.Contains(raw, "://") {
			if httpOnly {
				raw = "https://" + raw
			} else {
				return checkHost(raw)
			}
		}
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" {
			return fmt.Errorf("invalid target URL %q", raw)
		}
		scheme := strings.ToLower(u.Scheme)
		if httpOnly && scheme != "http" && scheme != "https" {
			return fmt.Errorf("unsupported URL scheme %q (only http/https allowed)", u.Scheme)
		}
		return checkHost(u.Host)
	}
	checkDSN := func(raw string) error {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			return nil
		}
		if strings.Contains(raw, "://") {
			return checkURL(raw, false)
		}
		// MySQL driver DSN form: user:pass@tcp(host:port)/db or user:pass@tcp6([::1]:3306)/db
		if idx := strings.Index(raw, "@tcp"); idx >= 0 {
			rest := raw[idx+4:]
			if strings.HasPrefix(rest, "6") {
				rest = rest[1:]
			}
			if strings.HasPrefix(rest, "(") {
				if end := strings.IndexByte(rest, ')'); end > 1 {
					return checkHost(rest[1:end])
				}
			}
		}
		// PostgreSQL keyword/value DSN form: host=... hostaddr=... port=5432 dbname=...
		if strings.Contains(raw, "=") {
			checked := false
			for _, field := range strings.Fields(raw) {
				eq := strings.IndexByte(field, '=')
				if eq <= 0 {
					continue
				}
				k := strings.ToLower(strings.TrimSpace(field[:eq]))
				if k == "host" || k == "hostaddr" {
					val := strings.Trim(strings.TrimSpace(field[eq+1:]), "'\"")
					for _, hPart := range strings.Split(val, ",") {
						if err := checkHost(hPart); err != nil {
							return err
						}
					}
					checked = true
				}
			}
			if checked {
				return nil
			}
		}
		return checkHost(raw)
	}

	t := strings.ToLower(strings.TrimSpace(sk.Type))
	cfg := sk.Config
	if len(cfg) == 0 {
		return nil
	}
	if err := validateNoCaseCollidingKeys(cfg); err != nil {
		return err
	}

	if v, ok, err := lookupConfigLower(cfg, "url"); err != nil {
		return err
	} else if ok {
		if str, ok := v.(string); ok {
			httpOnly := t == "webhook" || t == "http_webhook" || t == "influx_optional" || t == "influx" || t == "influxdb"
			if err := checkURL(str, httpOnly); err != nil {
				return err
			}
		}
	}
	if v, ok, err := lookupConfigLower(cfg, "ping_url"); err != nil {
		return err
	} else if ok {
		if str, ok := v.(string); ok {
			if err := checkURL(str, true); err != nil {
				return err
			}
		}
	}
	if v, ok, err := lookupConfigLower(cfg, "endpoint"); err != nil {
		return err
	} else if ok {
		if str, ok := v.(string); ok {
			if err := checkURL(str, true); err != nil {
				return err
			}
		}
	}
	if v, ok, err := lookupConfigLower(cfg, "broker"); err != nil {
		return err
	} else if ok {
		if str, ok := v.(string); ok {
			if err := checkURL(str, false); err != nil {
				return err
			}
		}
	}
	if v, ok, err := lookupConfigLower(cfg, "host"); err != nil {
		return err
	} else if ok {
		if str, ok := v.(string); ok {
			if err := checkHost(str); err != nil {
				return err
			}
		}
	}
	if v, ok, err := lookupConfigLower(cfg, "dsn"); err != nil {
		return err
	} else if ok {
		if str, ok := v.(string); ok {
			if err := checkDSN(str); err != nil {
				return err
			}
		}
	}
	for _, listKey := range []string{"brokers", "namesrv_addr"} {
		v, ok, err := lookupConfigLower(cfg, listKey)
		if err != nil {
			return err
		}
		if ok {
			switch items := v.(type) {
			case string:
				for _, part := range strings.Split(items, ",") {
					if err := checkURL(part, false); err != nil {
						return err
					}
				}
			case []any:
				for _, it := range items {
					if str, ok := it.(string); ok {
						if err := checkURL(str, false); err != nil {
							return err
						}
					}
				}
			case []string:
				for _, str := range items {
					if err := checkURL(str, false); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}
