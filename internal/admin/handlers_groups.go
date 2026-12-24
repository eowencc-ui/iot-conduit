package admin

import (
	"errors"
	"net/http"
	"strings"

	"iot-hub/internal/model"
	"iot-hub/internal/store"
)

func (s *Server) handleListGroups(w http.ResponseWriter, r *http.Request) {
	groups, err := s.store.ListDeviceGroups(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	if groups == nil {
		groups = []model.DeviceGroup{}
	}
	ungrouped, err := s.store.CountUngroupedDevices(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	totalCount := ungrouped
	for _, g := range groups {
		totalCount += g.DeviceCount
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"groups":          groups,
		"ungrouped_count": ungrouped,
		"total_count":     totalCount,
	})
}

func (s *Server) handleUpsertGroup(w http.ResponseWriter, r *http.Request) {
	var g model.DeviceGroup
	if !decodeJSONBody(w, r, &g) {
		return
	}
	g.ID = strings.TrimSpace(g.ID)
	if g.ID == "" {
		g.ID = store.NewUUIDv4()
	}
	saved, err := s.store.UpsertDeviceGroup(r.Context(), g)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	s.invalidateOverviewCache()
	s.publishClusterEvent(r.Context(), clusterEventCacheReload, saved.ID)
	s.audit(r, s.actorFromRequest(r), "group_upserted", "group", saved.ID, "ok", map[string]any{"name": saved.Name})
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleDeleteGroup(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if err := s.store.DeleteDeviceGroup(r.Context(), id); err != nil {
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
	s.audit(r, s.actorFromRequest(r), "group_deleted", "group", id, "ok", nil)
	writeJSON(w, http.StatusOK, map[string]any{"deleted": id})
}
