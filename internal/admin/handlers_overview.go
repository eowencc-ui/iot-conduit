package admin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"reflect"
	"sort"
	"strings"
	"time"

	"iot-hub/internal/model"
	"iot-hub/internal/pipeline"
	"iot-hub/internal/store"
	"iot-hub/internal/version"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	overviewCacheTTL            = 2 * time.Second
	clusterReplicaMetaPrefix    = "cluster_replica:"
	clusterReplicaMetaMaxKeyLen = 64
)

// ClusterReplicaSnapshot stores a lightweight per-replica status snapshot in sys_runtime_meta.
type ClusterReplicaSnapshot struct {
	InstanceID  string                   `json:"instance_id"`
	MQTTMode    string                   `json:"mqtt_mode"`
	Enabled     bool                     `json:"enabled"`
	Connected   bool                     `json:"connected"`
	UpdatedAt   time.Time                `json:"updated_at"`
	Spool       *model.MQTTSpoolStatus   `json:"spool,omitempty"`
	BusinessAck *model.BusinessAckStatus `json:"business_ack,omitempty"`
}

// ClusterSpoolAggregate summarizes external MQTT compensation spool metrics across active replicas.
type ClusterSpoolAggregate struct {
	ReplicaCount        int     `json:"replica_count"`
	EnabledReplicas     int     `json:"enabled_replicas"`
	DurableReplicas     int     `json:"durable_replicas"`
	AlertReplicas       int     `json:"alert_replicas"`
	PendingEvents       int64   `json:"pending_events"`
	PendingBytes        int64   `json:"pending_bytes"`
	OldestPendingAgeSec float64 `json:"oldest_pending_age_sec"`
	EnqueuedTotal       int64   `json:"enqueued_total"`
	ReplayedTotal       int64   `json:"replayed_total"`
	DroppedTotal        int64   `json:"dropped_total"`
	WithheldAckTotal    int64   `json:"withheld_ack_total"`
	DeadLetterEvents    int64   `json:"dead_letter_events"`
	DeadLetterBytes     int64   `json:"dead_letter_bytes"`
	BackpressureAlert   bool    `json:"backpressure_alert"`
}

// ClusterBusinessAckAggregate summarizes Stage 2 business ACK counters across active replicas.
type ClusterBusinessAckAggregate struct {
	ReplicaCount      int   `json:"replica_count"`
	EnabledReplicas   int   `json:"enabled_replicas"`
	SentTotal         int64 `json:"sent_total"`
	AckedEventsTotal  int64 `json:"acked_events_total"`
	BatchFlushesTotal int64 `json:"batch_flushes_total"`
	DedupAckedTotal   int64 `json:"dedup_acked_total"`
	FailedTotal       int64 `json:"failed_total"`
	DroppedTotal      int64 `json:"dropped_total"`
}

type overviewDBSnapshot struct {
	fetchedAt           time.Time
	dbOK                bool
	hasError            bool
	countsBySink        map[string]model.OutboxCounts
	totalOutbox         model.OutboxCounts
	oldestPendingAgeSec float64
	onlineDevicesCount  int
	timescale           any
	clusterReplicas     []ClusterReplicaSnapshot
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if s.store != nil {
		if err := s.store.Ping(ctx); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"status":     "degraded",
				"db":         "error",
				"error":      err.Error(),
				"version":    version.Version,
				"git_commit": version.GitCommit,
				"build_time": version.BuildTime,
			})
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":     "ok",
		"db":         "ok",
		"version":    version.Version,
		"git_commit": version.GitCommit,
		"build_time": version.BuildTime,
	})
}

type overviewSnapshotCall struct {
	done chan struct{}
	snap overviewDBSnapshot
}

func (s *Server) invalidateOverviewCache() {
	s.overviewMu.Lock()
	s.overviewCache = nil
	s.overviewGen++
	s.overviewInFlight = nil
	s.overviewMu.Unlock()
}

func (s *Server) getOverviewDBSnapshot(ctx context.Context, fresh bool) overviewDBSnapshot {
	if ctx == nil {
		ctx = context.Background()
	}

	s.overviewMu.Lock()
	if !fresh {
		if cached := s.overviewCache; cached != nil && time.Since(cached.fetchedAt) < overviewCacheTTL {
			cp := *cached
			s.overviewMu.Unlock()
			return cp
		}
		if call := s.overviewInFlight; call != nil {
			s.overviewMu.Unlock()
			select {
			case <-call.done:
				return call.snap
			case <-ctx.Done():
				return overviewDBSnapshot{dbOK: false}
			}
		}
	} else {
		s.overviewGen++
	}
	call := &overviewSnapshotCall{done: make(chan struct{})}
	startGen := s.overviewGen
	s.overviewInFlight = call
	s.overviewMu.Unlock()

	defer func() {
		s.overviewMu.Lock()
		if s.overviewInFlight == call {
			s.overviewInFlight = nil
		}
		s.overviewMu.Unlock()
		close(call.done)
	}()

	snapCtx, snapCancel := context.WithTimeout(context.Background(), 5*time.Second)
	snap := s.computeOverviewDBSnapshot(snapCtx)
	snapCtxErr := snapCtx.Err()
	snapCancel()
	call.snap = snap

	s.overviewMu.Lock()
	if snap.dbOK && !snap.hasError && snapCtxErr == nil && s.overviewGen == startGen {
		s.overviewCache = &snap
	}
	if s.overviewInFlight == call {
		s.overviewInFlight = nil
	}
	s.overviewMu.Unlock()
	return snap
}

func clusterReplicaMetaKey(instanceID string) string {
	id := strings.TrimSpace(instanceID)
	if id == "" {
		id = "local"
	}
	key := clusterReplicaMetaPrefix + id
	if len(key) <= clusterReplicaMetaMaxKeyLen {
		return key
	}
	sum := sha256.Sum256([]byte(id))
	suffix := "-" + hex.EncodeToString(sum[:4])
	prefixKeep := clusterReplicaMetaMaxKeyLen - len(clusterReplicaMetaPrefix) - len(suffix)
	if prefixKeep < 0 {
		prefixKeep = 0
	}
	return clusterReplicaMetaPrefix + id[:prefixKeep] + suffix
}

// UpsertClusterReplicaSnapshot persists this replica's lightweight cluster status snapshot
// into sys_runtime_meta under cluster_replica:<instance_id> for multi-replica overview aggregation.
func UpsertClusterReplicaSnapshot(ctx context.Context, pool *pgxpool.Pool, snap ClusterReplicaSnapshot) error {
	if pool == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(snap.InstanceID) == "" {
		snap.InstanceID = "local"
	}
	if snap.UpdatedAt.IsZero() {
		snap.UpdatedAt = time.Now().UTC()
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	key := clusterReplicaMetaKey(snap.InstanceID)
	_, err = pool.Exec(ctx, `
		INSERT INTO sys_runtime_meta (key, value, updated_at)
		VALUES ($1, $2, NOW())
		ON CONFLICT (key) DO UPDATE
		SET value = EXCLUDED.value,
		    updated_at = NOW()`, key, string(raw))
	return err
}

func queryClusterReplicaSnapshots(ctx context.Context, pool *pgxpool.Pool) ([]ClusterReplicaSnapshot, error) {
	if pool == nil {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rows, err := pool.Query(ctx, `
		SELECT value, updated_at
		FROM sys_runtime_meta
		WHERE key LIKE 'cluster_replica:%'
		  AND updated_at > NOW() - INTERVAL '45 seconds'
		ORDER BY key ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ClusterReplicaSnapshot
	for rows.Next() {
		var raw string
		var updatedAt time.Time
		if scanErr := rows.Scan(&raw, &updatedAt); scanErr != nil {
			return nil, scanErr
		}
		var snap ClusterReplicaSnapshot
		if uErr := json.Unmarshal([]byte(raw), &snap); uErr != nil {
			slog.Warn("cluster replica snapshot unmarshal skipped", "err", uErr)
			continue
		}
		if snap.UpdatedAt.IsZero() && !updatedAt.IsZero() {
			snap.UpdatedAt = updatedAt.UTC()
		}
		if strings.TrimSpace(snap.InstanceID) != "" {
			out = append(out, snap)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func clusterStatusToMap(cs any) map[string]any {
	if isNilStatusValue(cs) {
		return nil
	}
	if m, ok := cs.(map[string]any); ok {
		cp := make(map[string]any, len(m))
		for k, v := range m {
			cp[k] = v
		}
		return cp
	}
	raw, err := json.Marshal(cs)
	if err != nil {
		return nil
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil
	}
	return out
}

func clusterReplicaSnapshotFromAny(cs any, fallbackInstanceID, fallbackMQTTMode string) (ClusterReplicaSnapshot, bool) {
	if isNilStatusValue(cs) {
		return ClusterReplicaSnapshot{}, false
	}
	if direct, ok := cs.(model.ClusterStatus); ok {
		inst := strings.TrimSpace(direct.InstanceID)
		if inst == "" {
			inst = fallbackInstanceID
		}
		mode := strings.TrimSpace(direct.MQTTMode)
		if mode == "" {
			mode = fallbackMQTTMode
		}
		return ClusterReplicaSnapshot{
			InstanceID:  inst,
			MQTTMode:    mode,
			Enabled:     direct.Enabled,
			Connected:   direct.Connected,
			UpdatedAt:   time.Now().UTC(),
			Spool:       direct.Spool,
			BusinessAck: direct.BusinessAck,
		}, true
	}
	if ptr, ok := cs.(*model.ClusterStatus); ok && ptr != nil {
		return clusterReplicaSnapshotFromAny(*ptr, fallbackInstanceID, fallbackMQTTMode)
	}
	raw, err := json.Marshal(cs)
	if err != nil {
		return ClusterReplicaSnapshot{}, false
	}
	var snap ClusterReplicaSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return ClusterReplicaSnapshot{}, false
	}
	if strings.TrimSpace(snap.InstanceID) == "" {
		snap.InstanceID = fallbackInstanceID
	}
	if strings.TrimSpace(snap.MQTTMode) == "" {
		snap.MQTTMode = fallbackMQTTMode
	}
	snap.UpdatedAt = time.Now().UTC()
	return snap, true
}

func mergeAndAggregateClusterReplicas(replicas []ClusterReplicaSnapshot, local *ClusterReplicaSnapshot) ([]ClusterReplicaSnapshot, *ClusterSpoolAggregate, *ClusterBusinessAckAggregate) {
	byID := make(map[string]ClusterReplicaSnapshot, len(replicas)+1)
	for _, r := range replicas {
		id := strings.TrimSpace(r.InstanceID)
		if id == "" {
			continue
		}
		byID[id] = r
	}
	if local != nil && strings.TrimSpace(local.InstanceID) != "" {
		byID[strings.TrimSpace(local.InstanceID)] = *local
	}
	if len(byID) == 0 {
		return nil, nil, nil
	}
	merged := make([]ClusterReplicaSnapshot, 0, len(byID))
	for _, r := range byID {
		merged = append(merged, r)
	}
	sort.Slice(merged, func(i, j int) bool {
		return merged[i].InstanceID < merged[j].InstanceID
	})

	var spoolAgg *ClusterSpoolAggregate
	var ackAgg *ClusterBusinessAckAggregate
	for _, r := range merged {
		if r.Spool != nil {
			if spoolAgg == nil {
				spoolAgg = &ClusterSpoolAggregate{}
			}
			spoolAgg.ReplicaCount++
			if r.Spool.Enabled {
				spoolAgg.EnabledReplicas++
			}
			if r.Spool.Durable {
				spoolAgg.DurableReplicas++
			}
			if r.Spool.BackpressureAlert {
				spoolAgg.AlertReplicas++
				spoolAgg.BackpressureAlert = true
			}
			spoolAgg.PendingEvents += r.Spool.PendingEvents
			spoolAgg.PendingBytes += r.Spool.PendingBytes
			if r.Spool.OldestPendingAgeSec > spoolAgg.OldestPendingAgeSec {
				spoolAgg.OldestPendingAgeSec = r.Spool.OldestPendingAgeSec
			}
			spoolAgg.EnqueuedTotal += r.Spool.EnqueuedTotal
			spoolAgg.ReplayedTotal += r.Spool.ReplayedTotal
			spoolAgg.DroppedTotal += r.Spool.DroppedTotal
			spoolAgg.WithheldAckTotal += r.Spool.WithheldAckTotal
			spoolAgg.DeadLetterEvents += r.Spool.DeadLetterEvents
			spoolAgg.DeadLetterBytes += r.Spool.DeadLetterBytes
		}
		if r.BusinessAck != nil {
			if ackAgg == nil {
				ackAgg = &ClusterBusinessAckAggregate{}
			}
			ackAgg.ReplicaCount++
			if r.BusinessAck.Enabled {
				ackAgg.EnabledReplicas++
			}
			ackAgg.SentTotal += r.BusinessAck.SentTotal
			ackAgg.AckedEventsTotal += r.BusinessAck.AckedEventsTotal
			ackAgg.BatchFlushesTotal += r.BusinessAck.BatchFlushesTotal
			ackAgg.DedupAckedTotal += r.BusinessAck.DedupAckedTotal
			ackAgg.FailedTotal += r.BusinessAck.FailedTotal
			ackAgg.DroppedTotal += r.BusinessAck.DroppedTotal
		}
	}
	return merged, spoolAgg, ackAgg
}

func (s *Server) computeOverviewDBSnapshot(ctx context.Context) overviewDBSnapshot {
	dbOK := true
	hasError := false
	if s.store != nil {
		if err := s.store.Ping(ctx); err != nil {
			dbOK = false
			hasError = true
		}
	}

	countsBySink := make(map[string]model.OutboxCounts)
	if s.store != nil {
		if m, err := s.store.GetOutboxActiveAndDeadCountsBySink(ctx); err == nil {
			for id, c := range m {
				countsBySink[id] = c
			}
		} else {
			hasError = true
		}
	}
	if s.outbox != nil {
		for id, del := range s.outbox.CachedDeliveredCountsBySink(ctx) {
			c := countsBySink[id]
			c.Delivered = del
			c.Total = c.Pending + c.Processing + c.Retrying + c.Delivered + c.DeadLetter
			countsBySink[id] = c
		}
	}

	var oldestAge float64
	if s.outbox != nil {
		oldestAge = s.outbox.OldestPendingAgeSec(ctx)
	} else if s.store != nil {
		if age, err := s.store.GetOldestActiveOutboxAgeSec(ctx); err == nil {
			oldestAge = age
		} else {
			hasError = true
		}
	}

	onlineDevicesCount := 0
	if s.store != nil {
		if cnt, err := s.store.CountOnlineDevices(ctx); err == nil {
			if cnt > 0 {
				onlineDevicesCount = cnt
			}
		} else {
			hasError = true
		}
	}

	var totalOutbox model.OutboxCounts
	for _, c := range countsBySink {
		totalOutbox.Pending += c.Pending
		totalOutbox.Processing += c.Processing
		totalOutbox.Retrying += c.Retrying
		totalOutbox.Delivered += c.Delivered
		totalOutbox.DeadLetter += c.DeadLetter
		totalOutbox.Total += c.Total
	}

	var tsStatus any
	if tsFn := s.getTimescaleStatusFn(); tsFn != nil {
		if ts := tsFn(ctx); !isNilStatusValue(ts) {
			tsStatus = ts
		}
	}

	var clusterReplicas []ClusterReplicaSnapshot
	if repFn := s.getClusterReplicasFn(); repFn != nil {
		if reps, err := repFn(ctx); err == nil {
			clusterReplicas = reps
		} else {
			hasError = true
		}
	} else if s.store != nil && s.store.Pool() != nil {
		if csFn := s.getClusterStatusFn(); csFn != nil {
			if cs := csFn(); !isNilStatusValue(cs) {
				if localSnap, ok := clusterReplicaSnapshotFromAny(cs, s.currentInstanceID(), s.cfg.MQTTMode); ok {
					if uErr := UpsertClusterReplicaSnapshot(ctx, s.store.Pool(), localSnap); uErr != nil {
						slog.Warn("upsert cluster replica snapshot failed", "instance_id", localSnap.InstanceID, "err", uErr)
					}
				}
			}
		}
		if reps, err := queryClusterReplicaSnapshots(ctx, s.store.Pool()); err == nil {
			clusterReplicas = reps
		} else {
			hasError = true
		}
	}

	return overviewDBSnapshot{
		fetchedAt:           time.Now(),
		dbOK:                dbOK,
		hasError:            hasError,
		countsBySink:        countsBySink,
		totalOutbox:         totalOutbox,
		oldestPendingAgeSec: oldestAge,
		onlineDevicesCount:  onlineDevicesCount,
		timescale:           tsStatus,
		clusterReplicas:     clusterReplicas,
	}
}

func isNilStatusValue(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return rv.IsNil()
	default:
		return false
	}
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	fresh := r.URL.Query().Get("fresh") == "1" || strings.EqualFold(r.URL.Query().Get("fresh"), "true")
	snap := s.getOverviewDBSnapshot(ctx, fresh)

	var stats model.ThreeStateStats
	if s.ingester != nil {
		stats = s.ingester.StatsWithOutbox(snap.totalOutbox, snap.oldestPendingAgeSec)
	}
	if stats.OldestPendingAgeSec == 0 && snap.oldestPendingAgeSec > 0 {
		stats.OldestPendingAgeSec = snap.oldestPendingAgeSec
	}

	var tlsInfo model.TLSInfo
	if s.tlsMgr != nil {
		tlsInfo = s.tlsMgr.Info()
	}

	var products []model.Product
	var devices []model.Device
	var sinks []model.Sink
	var storageOv store.StorageOverviewSummary
	var unroutedIDs []string
	if s.cache != nil {
		products = s.cache.Products()
		devices = s.cache.Devices()
		sinks = s.cache.Sinks()
		storageOv = s.cache.StorageOverview()
		unroutedIDs = s.cache.UnroutedDeviceIDs()
	}
	if unroutedIDs == nil {
		unroutedIDs = []string{}
	}
	onlineCount := 0
	for _, d := range devices {
		if d.Online {
			onlineCount++
		}
	}
	if snap.onlineDevicesCount > onlineCount {
		onlineCount = snap.onlineDevicesCount
	}

	type sinkStatView struct {
		SinkID          string  `json:"sink_id"`
		Type            string  `json:"type"`
		LifecycleStatus string  `json:"lifecycle_status,omitempty"`
		Running         bool    `json:"running"`
		Pending         int64   `json:"pending"`
		Processing      int64   `json:"processing"`
		Retrying        int64   `json:"retrying"`
		Delivered       int64   `json:"delivered"`
		DeadLetter      int64   `json:"dead_letter"`
		LastError       string  `json:"last_error,omitempty"`
		LastBatchDurMs  float64 `json:"last_batch_duration_ms,omitempty"`
	}

	countsBySink := snap.countsBySink

	workerBySink := map[string]pipeline.SinkWorkerStats{}
	if s.outbox != nil {
		for _, ws := range s.outbox.Stats() {
			workerBySink[ws.SinkID] = ws
		}
	}

	seen := make(map[string]bool, len(sinks))
	sinkStats := make([]sinkStatView, 0, len(sinks))
	for _, sk := range sinks {
		seen[sk.ID] = true
		c := countsBySink[sk.ID]
		ws := workerBySink[sk.ID]
		sinkStats = append(sinkStats, sinkStatView{
			SinkID:          sk.ID,
			Type:            sk.Type,
			LifecycleStatus: sk.LifecycleStatus,
			Running:         ws.Running,
			Pending:         c.Pending,
			Processing:      c.Processing,
			Retrying:        c.Retrying,
			Delivered:       c.Delivered,
			DeadLetter:      c.DeadLetter,
			LastError:       ws.LastError,
			LastBatchDurMs:  ws.LastBatchDurationMs,
		})
	}
	for id, c := range countsBySink {
		if seen[id] {
			continue
		}
		ws := workerBySink[id]
		sinkStats = append(sinkStats, sinkStatView{
			SinkID:     id,
			Type:       ws.SinkType,
			Running:    ws.Running,
			Pending:    c.Pending,
			Processing: c.Processing,
			Retrying:   c.Retrying,
			Delivered:  c.Delivered,
			DeadLetter: c.DeadLetter,
			LastError:  ws.LastError,
		})
	}

	payload := map[string]any{
		"version":                             version.Version,
		"git_commit":                          version.GitCommit,
		"build_time":                          version.BuildTime,
		"mqtt_mode":                           s.cfg.MQTTMode,
		"storage_mode":                        s.cfg.StorageMode,
		"outbox_delivered_retention":          s.cfg.OutboxDeliveredRetention.String(),
		"local_pg_wide_enabled":               storageOv.LocalPGWideEnabled,
		"local_pg_products_count":             storageOv.LocalPGProductsCount,
		"local_pg_tables_count":               storageOv.LocalPGTablesCount,
		"active_external_routes_count":        storageOv.ActiveExternalRoutesCount,
		"legacy_local_pg_sinks_count":         storageOv.LegacyLocalPGSinksCount,
		"legacy_local_pg_active_routes_count": storageOv.LegacyLocalPGActiveRoutes,
		"storage_distribution":                storageOv.StorageDistribution,
		"unrouted_devices":                    unroutedIDs,
		"unrouted_devices_count":              len(unroutedIDs),
		"db_ok":                               snap.dbOK,
		"stats":                               stats,
		"tls":                                 tlsInfo,
		"products_count":                      len(products),
		"devices_count":                       len(devices),
		"online_devices_count":                onlineCount,
		"sink_stats":                          sinkStats,
	}

	if !isNilStatusValue(snap.timescale) {
		payload["timescale"] = snap.timescale
	}
	var csRaw any
	if csFn := s.getClusterStatusFn(); csFn != nil {
		if cs := csFn(); !isNilStatusValue(cs) {
			csRaw = cs
		}
	}
	if csRaw != nil || len(snap.clusterReplicas) > 0 {
		clMap := clusterStatusToMap(csRaw)
		if clMap == nil {
			clMap = map[string]any{
				"enabled":     true,
				"instance_id": s.currentInstanceID(),
				"mqtt_mode":   s.cfg.MQTTMode,
			}
		}
		var localPtr *ClusterReplicaSnapshot
		if localSnap, ok := clusterReplicaSnapshotFromAny(csRaw, s.currentInstanceID(), s.cfg.MQTTMode); ok {
			localPtr = &localSnap
		}
		if len(snap.clusterReplicas) > 0 || (localPtr != nil && localPtr.Enabled) {
			merged, spoolAgg, ackAgg := mergeAndAggregateClusterReplicas(snap.clusterReplicas, localPtr)
			if len(merged) > 0 {
				clMap["replicas"] = merged
			}
			if spoolAgg != nil {
				clMap["spool_aggregate"] = spoolAgg
			}
			if ackAgg != nil {
				clMap["business_ack_aggregate"] = ackAgg
			}
		}
		payload["cluster"] = clMap
	}

	writeJSON(w, http.StatusOK, payload)
}
