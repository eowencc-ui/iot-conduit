package admin

import (
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"iot-hub/internal/model"
	"iot-hub/internal/store"
)

type productResponse struct {
	model.Product
	SyncWarnings []string `json:"sync_warnings,omitempty"`
}

type promoteColumnResponse struct {
	*model.Product
	BackfillSupported bool   `json:"backfill_supported"`
	Note              string `json:"note"`
}

type productListItem struct {
	model.Product
	DeviceCount             int             `json:"device_count"`
	StorageMode             string          `json:"storage_mode"`
	ExternalRouteCount      int             `json:"external_route_count"`
	HasFullExternalCoverage bool            `json:"has_full_external_coverage"`
	HasScopedOnlyRoutes     bool            `json:"has_scoped_only_routes"`
	ExternalSinks           []model.SinkRef `json:"external_sinks"`
}

const deprecatedLocalPGSinkMsg = "pg_local_wide sink is deprecated; please open Product Management, edit the product, and enable 'Local PostgreSQL History Storage' (or call PUT /api/v1/admin/products/{id} with local_pg_enabled: true)"

func writeDeprecatedLocalPGSinkError(w http.ResponseWriter) {
	writeJSON(w, http.StatusBadRequest, map[string]any{
		"error": deprecatedLocalPGSinkMsg,
		"code":  "deprecated_local_pg_sink",
	})
}

func handleProductDDLError(w http.ResponseWriter, err error) bool {
	if store.IsLockTimeoutError(err) {
		writeJSON(w, http.StatusConflict, map[string]any{
			"error": "Wide-table DDL lock acquisition timed out (2s); ingestion is busy, please retry shortly",
			"code":  "ddl_lock_timeout",
		})
		return true
	}
	return false
}

func (s *Server) handleListProducts(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListProducts(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	devCounts, err := s.store.CountDevicesByProduct(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	out := make([]productListItem, 0, len(items))
	for _, p := range items {
		var routing store.ProductRoutingSummary
		if s.cache != nil {
			routing = s.cache.ProductRoutingSummary(p.ID)
		} else if p.LocalPGEnabled {
			routing.StorageMode = "local_pg_only"
		} else {
			routing.StorageMode = "shadow_only"
		}
		if routing.ExternalSinks == nil {
			routing.ExternalSinks = []model.SinkRef{}
		}
		out = append(out, productListItem{
			Product:                 p,
			DeviceCount:             devCounts[p.ID],
			StorageMode:             routing.StorageMode,
			ExternalRouteCount:      routing.ExternalRouteCount,
			HasFullExternalCoverage: routing.HasFullExternalCoverage,
			HasScopedOnlyRoutes:     routing.HasScopedOnlyRoutes,
			ExternalSinks:           routing.ExternalSinks,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": out})
}

func (s *Server) handleUpsertProduct(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID                 string                  `json:"id"`
		Name               string                  `json:"name"`
		DefaultCodec       string                  `json:"default_codec"`
		TableName          string                  `json:"table_name"`
		ViewName           string                  `json:"view_name"`
		LocalPGEnabled     *bool                   `json:"local_pg_enabled"`
		BusinessAckEnabled *bool                   `json:"business_ack_enabled"`
		Properties         []model.ProductProperty `json:"properties"`
		FixedColumns       []model.FixedColumn     `json:"fixed_columns"`
		CandidateFields    []model.CandidateField  `json:"candidate_fields"`
		UnitDict           map[string]string       `json:"unit_dict"`
		Description        string                  `json:"description"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	if s.productStore == nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "nil product store"})
		return
	}
	businessAckEnabled := false
	if req.BusinessAckEnabled != nil {
		businessAckEnabled = *req.BusinessAckEnabled
	} else if trimmedID := strings.TrimSpace(req.ID); trimmedID != "" {
		if existing, err := s.productStore.GetProduct(r.Context(), trimmedID); err == nil && existing != nil {
			businessAckEnabled = existing.BusinessAckEnabled
		}
	}
	p := model.Product{
		ID:                 req.ID,
		Name:               req.Name,
		DefaultCodec:       req.DefaultCodec,
		TableName:          req.TableName,
		ViewName:           req.ViewName,
		BusinessAckEnabled: businessAckEnabled,
		Properties:         req.Properties,
		FixedColumns:       req.FixedColumns,
		CandidateFields:    req.CandidateFields,
		UnitDict:           req.UnitDict,
		Description:        req.Description,
	}
	saved, syncWarnings, err := s.productStore.UpsertProduct(r.Context(), p, req.LocalPGEnabled)
	if err != nil {
		if handleProductDDLError(w, err) {
			return
		}
		if errors.Is(err, store.ErrAlreadyExists) {
			writeJSON(w, http.StatusConflict, map[string]any{
				"error": err.Error(),
				"code":  "product_table_conflict",
			})
			return
		}
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrInvalidIdentifier) || errors.Is(err, store.ErrInvalidColumnType) || strings.Contains(err.Error(), "property") {
			status = http.StatusBadRequest
		}
		writeJSON(w, status, map[string]any{"error": err.Error()})
		return
	}
	if req.LocalPGEnabled != nil && !*req.LocalPGEnabled {
		s.invalidateEnsuredTable(r.Context(), saved.TableName)
	} else if saved.LocalPGEnabled && saved.TableName != "" {
		s.invalidateEnsuredTable(r.Context(), saved.TableName)
	}
	if s.cache != nil {
		if err := s.cache.ReloadProduct(r.Context(), saved.ID); err != nil {
			slog.Warn("cache reload after product upsert failed", "err", err)
		}
	}
	s.invalidateOverviewCache()
	s.publishClusterEvent(r.Context(), clusterEventCacheReload, "product:"+saved.ID)
	s.audit(r, s.actorFromRequest(r), "product_upserted", "product", saved.ID, "ok", map[string]any{
		"table_name":           saved.TableName,
		"view_name":            saved.ViewName,
		"local_pg_enabled":     saved.LocalPGEnabled,
		"business_ack_enabled": saved.BusinessAckEnabled,
	})
	writeJSON(w, http.StatusOK, productResponse{
		Product:      *saved,
		SyncWarnings: syncWarnings,
	})
}

func (s *Server) handleUpdateProduct(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	var req store.ProductUpdate
	if !decodeJSONBody(w, r, &req) {
		return
	}
	if s.productStore == nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "nil product store"})
		return
	}
	saved, syncWarnings, prevLocalPG, err := s.productStore.UpdateProduct(r.Context(), id, req)
	if err != nil {
		if handleProductDDLError(w, err) {
			return
		}
		if errors.Is(err, store.ErrAlreadyExists) {
			writeJSON(w, http.StatusConflict, map[string]any{
				"error": err.Error(),
				"code":  "product_table_conflict",
			})
			return
		}
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		} else if strings.Contains(err.Error(), "required") || errors.Is(err, store.ErrInvalidIdentifier) {
			status = http.StatusBadRequest
		}
		writeJSON(w, status, map[string]any{"error": err.Error()})
		return
	}
	if prevLocalPG && !saved.LocalPGEnabled {
		s.invalidateEnsuredTable(r.Context(), saved.TableName)
	} else if !prevLocalPG && saved.LocalPGEnabled && saved.TableName != "" {
		s.invalidateEnsuredTable(r.Context(), saved.TableName)
	}
	codecUpdated := strings.TrimSpace(req.DefaultCodec) != ""
	if s.cache != nil {
		if codecUpdated {
			if err := s.cache.Reload(r.Context()); err != nil {
				slog.Warn("cache reload after product update failed", "err", err)
			}
		} else if err := s.cache.ReloadProduct(r.Context(), saved.ID); err != nil {
			slog.Warn("product cache reload after update failed", "err", err)
		}
	}
	s.invalidateOverviewCache()
	if codecUpdated {
		s.publishClusterEvent(r.Context(), clusterEventCacheReload, saved.ID)
	} else {
		s.publishClusterEvent(r.Context(), clusterEventCacheReload, "product:"+saved.ID)
	}
	s.audit(r, s.actorFromRequest(r), "product_updated", "product", saved.ID, "ok", map[string]any{
		"name":                  saved.Name,
		"default_codec":         saved.DefaultCodec,
		"local_pg_enabled_from": prevLocalPG,
		"local_pg_enabled_to":   saved.LocalPGEnabled,
		"business_ack_enabled":  saved.BusinessAckEnabled,
	})
	writeJSON(w, http.StatusOK, productResponse{
		Product:      *saved,
		SyncWarnings: syncWarnings,
	})
}

func (s *Server) handleDeleteProduct(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	deletedRoutes, err := s.store.DeleteProduct(r.Context(), id)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		} else if errors.Is(err, store.ErrProtectedProduct) || errors.Is(err, store.ErrProductHasDevices) {
			status = http.StatusConflict
		}
		writeJSON(w, status, map[string]any{"error": err.Error()})
		return
	}
	if s.cache != nil {
		if deletedRoutes > 0 {
			if err := s.cache.Reload(r.Context()); err != nil {
				slog.Warn("cache reload after product delete failed", "err", err)
			}
		} else if err := s.cache.ReloadProduct(r.Context(), id); err != nil {
			slog.Warn("product cache reload after delete failed", "err", err)
		}
	}
	s.invalidateOverviewCache()
	if deletedRoutes > 0 {
		s.publishClusterEvent(r.Context(), clusterEventCacheReload, id)
	} else {
		s.publishClusterEvent(r.Context(), clusterEventCacheReload, "product:"+id)
	}
	s.audit(r, s.actorFromRequest(r), "product_deleted", "product", id, "ok", map[string]any{
		"deleted_routes": deletedRoutes,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"deleted":        id,
		"deleted_routes": deletedRoutes,
	})
}

func (s *Server) handleBatchDeleteProducts(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IDs        []string `json:"ids"`
		ProductIDs []string `json:"product_ids"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	ids := mergeTrimmedIDs(req.IDs, req.ProductIDs)
	if len(ids) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "ids is required"})
		return
	}
	res, err := s.store.BatchDeleteProducts(r.Context(), ids)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	if s.cache != nil {
		if err := s.cache.Reload(r.Context()); err != nil {
			slog.Warn("cache reload after products batch delete failed", "err", err)
		}
	}
	s.invalidateOverviewCache()
	if res.DeletedCount > 0 {
		s.publishClusterEvent(r.Context(), clusterEventCacheReload, strings.Join(res.Deleted, ","))
	}
	s.audit(r, s.actorFromRequest(r), "products_batch_deleted", "product", strings.Join(res.Deleted, ","), "ok", map[string]any{
		"deleted_count":  res.DeletedCount,
		"failed_count":   len(res.Failed),
		"deleted_routes": res.DeletedRoutes,
	})
	if res.DeletedCount == 0 && len(res.Failed) > 0 {
		writeJSON(w, http.StatusConflict, map[string]any{
			"error":          res.Failed[0].Reason,
			"deleted":        res.Deleted,
			"deleted_count":  res.DeletedCount,
			"failed":         res.Failed,
			"deleted_routes": res.DeletedRoutes,
		})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handlePromoteColumn(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	var req struct {
		ColumnName string `json:"column_name"`
		ColumnType string `json:"column_type"`
		Name       string `json:"name"`
		Type       string `json:"type"`
		Unit       string `json:"unit"`
		Backfill   bool   `json:"backfill"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	colName := strings.TrimSpace(req.ColumnName)
	if colName == "" {
		colName = strings.TrimSpace(req.Name)
	}
	colType := strings.TrimSpace(req.ColumnType)
	if colType == "" {
		colType = strings.TrimSpace(req.Type)
	}
	if colType == "" {
		colType = "DOUBLE PRECISION"
	}

	updated, err := s.store.PromoteProductColumn(r.Context(), id, colName, colType, req.Unit)
	if err != nil {
		if handleProductDDLError(w, err) {
			return
		}
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		} else if errors.Is(err, store.ErrLocalPGDisabled) || errors.Is(err, store.ErrInvalidIdentifier) || errors.Is(err, store.ErrInvalidColumnType) {
			status = http.StatusBadRequest
		}
		writeJSON(w, status, map[string]any{"error": err.Error()})
		return
	}

	if updated != nil && updated.TableName != "" {
		s.invalidateEnsuredTable(r.Context(), updated.TableName)
	}
	if s.cache != nil {
		if err := s.cache.ReloadProduct(r.Context(), id); err != nil {
			slog.Warn("product cache reload after column promotion failed", "err", err)
		}
	}
	s.invalidateOverviewCache()
	s.publishClusterEvent(r.Context(), clusterEventCacheReload, "product:"+id)
	note := "Historical data remains in extra JSONB; only newly ingested data is written to the typed column"
	if req.Backfill {
		note = "Historical data backfill is not supported (backfill_supported=false): historical data remains in extra JSONB; only newly ingested data is written to the typed column"
	}
	s.audit(r, s.actorFromRequest(r), "column_promoted", "product", id, "ok", map[string]any{
		"column_name":        colName,
		"column_type":        colType,
		"unit":               req.Unit,
		"backfill_requested": req.Backfill,
		"backfill_supported": false,
	})
	writeJSON(w, http.StatusOK, promoteColumnResponse{
		Product:           updated,
		BackfillSupported: false,
		Note:              note,
	})
}

func (s *Server) handleUpdateProductProperties(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	var req struct {
		Properties []model.ProductProperty `json:"properties"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	updated, syncWarnings, err := s.store.UpdateProductProperties(r.Context(), id, req.Properties)
	if err != nil {
		if handleProductDDLError(w, err) {
			return
		}
		status := http.StatusBadRequest
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		} else if !errors.Is(err, store.ErrInvalidIdentifier) && !errors.Is(err, store.ErrInvalidColumnType) && !strings.Contains(err.Error(), "property") {
			status = http.StatusInternalServerError
		}
		writeJSON(w, status, map[string]any{"error": err.Error()})
		return
	}
	if updated != nil && updated.LocalPGEnabled && updated.TableName != "" {
		s.invalidateEnsuredTable(r.Context(), updated.TableName)
	}
	if s.cache != nil {
		if err := s.cache.ReloadProduct(r.Context(), id); err != nil {
			slog.Warn("product cache reload after properties update failed", "err", err)
		}
	}
	s.invalidateOverviewCache()
	s.publishClusterEvent(r.Context(), clusterEventCacheReload, "product:"+id)
	s.audit(r, s.actorFromRequest(r), "product_properties_updated", "product", id, "ok", map[string]any{
		"count": len(updated.Properties),
	})
	writeJSON(w, http.StatusOK, productResponse{
		Product:      *updated,
		SyncWarnings: syncWarnings,
	})
}

func (s *Server) handleObservedProductProperties(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if _, err := s.store.GetProduct(r.Context(), id); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]any{"error": err.Error()})
		return
	}
	var items []model.ObservedProperty
	if s.cache != nil {
		items = s.cache.GetObservedPropertiesByProduct(id)
	}
	if items == nil {
		items = []model.ObservedProperty{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}
