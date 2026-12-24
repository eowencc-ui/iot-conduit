package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"iot-hub/internal/codec"
	"iot-hub/internal/model"
	"iot-hub/internal/sink"
	"iot-hub/internal/store"
)

// TimeoutProvider is an optional interface sinks may implement to expose their configured write timeout.
type TimeoutProvider interface {
	Timeout() time.Duration
}

const outboxMaxWriteTimeout = 20 * time.Second

func outboxWriteTimeout(sk sink.ExternalSink) time.Duration {
	if tp, ok := sk.(TimeoutProvider); ok {
		if st := tp.Timeout(); st > 0 && st < outboxMaxWriteTimeout {
			return st
		}
	}
	return outboxMaxWriteTimeout
}

// SinkWorkerStats reports live delivery metrics for a managed external sink worker.
type SinkWorkerStats struct {
	SinkID              string     `json:"sink_id"`
	SinkType            string     `json:"sink_type"`
	Running             bool       `json:"running"`
	Delivered           int64      `json:"delivered"`
	FailedAttempts      int64      `json:"failed_attempts"`
	DeadLettered        int64      `json:"dead_lettered"`
	LastSuccessAt       *time.Time `json:"last_success_at,omitempty"`
	LastErrorAt         *time.Time `json:"last_error_at,omitempty"`
	LastError           string     `json:"last_error,omitempty"`
	LastBatchDurationMs float64    `json:"last_batch_duration_ms"`
}

type sinkWorkerEntry struct {
	stopCh   chan struct{}
	notifyCh chan struct{}
	cancel   context.CancelFunc
	done     chan struct{}
}

type sinkWorkerGroup struct {
	stopCh   chan struct{}
	notifyCh chan struct{}
	active   int
	entries  []*sinkWorkerEntry
}

type claimedOutboxRow struct {
	id         int64
	sinkID     string
	dedupKey   string
	deviceID   string
	productID  string
	payload    []byte
	retryCount int
	maxRetries int
	expireAt   time.Time
}

// OutboxDispatcher manages one independent async worker goroutine per enabled sink
// to drain sys_outbox with FOR UPDATE SKIP LOCKED, TTL expiration, and exponential backoff.
type OutboxDispatcher struct {
	store              *store.Store
	sinkMgr            *sink.Manager
	batchSize          int
	pollInterval       time.Duration
	deliveredRetention time.Duration
	cleanupInterval    time.Duration
	cleanedTotal       atomic.Uint64

	mu               sync.Mutex
	reloadMu         sync.Mutex
	drainCtx         context.Context
	drainCancel      context.CancelFunc
	cleanupCancel    context.CancelFunc
	stopClaimCh      chan struct{}
	stopping         bool
	workersPerSink   int
	workers          map[string]*sinkWorkerGroup
	drainingSinks    map[string]bool
	stats            map[string]*SinkWorkerStats
	onBacklogChanged func(sinkID string, delta int64)
	onSinkFinalized  func(ctx context.Context)
	wg               sync.WaitGroup
	started          bool

	notifyMu  sync.RWMutex
	notifyChs map[string]chan struct{}

	ageMu       sync.Mutex
	oldestAge   float64
	oldestAgeAt time.Time

	deliveredMu          sync.Mutex
	deliveredBySink      map[string]int64
	deliveredLoaded      bool
	deliveredDirty       bool
	deliveredRefreshedAt time.Time

	execSQLFn func(ctx context.Context, sql string, args ...any) error
}

// NewOutboxDispatcher constructs an OutboxDispatcher.
func NewOutboxDispatcher(st *store.Store, sinkMgr *sink.Manager, batchSize int, pollInterval time.Duration) *OutboxDispatcher {
	if batchSize <= 0 {
		batchSize = 100
	}
	if pollInterval <= 0 {
		pollInterval = 500 * time.Millisecond
	}
	return &OutboxDispatcher{
		store:              st,
		sinkMgr:            sinkMgr,
		batchSize:          batchSize,
		pollInterval:       pollInterval,
		deliveredRetention: 24 * time.Hour,
		cleanupInterval:    5 * time.Minute,
		stopClaimCh:        make(chan struct{}),
		workersPerSink:     2,
		workers:            make(map[string]*sinkWorkerGroup),
		drainingSinks:      make(map[string]bool),
		stats:              make(map[string]*SinkWorkerStats),
		notifyChs:          make(map[string]chan struct{}),
		deliveredBySink:    make(map[string]int64),
	}
}

// SetWorkersPerSink sets the number of concurrent outbox worker goroutines per enabled sink (clamped 1..8).
func (d *OutboxDispatcher) SetWorkersPerSink(n int) {
	if n < 1 {
		n = 1
	} else if n > 8 {
		n = 8
	}
	d.mu.Lock()
	d.workersPerSink = n
	d.mu.Unlock()
}

// NotifyNewOutbox wakes workers for sinkIDs immediately after ProcessBatch commits new outbox rows.
func (d *OutboxDispatcher) NotifyNewOutbox(sinkIDs []string) {
	if len(sinkIDs) == 0 {
		return
	}
	d.notifyMu.RLock()
	for _, sid := range sinkIDs {
		if ch, ok := d.notifyChs[sid]; ok && ch != nil {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	}
	d.notifyMu.RUnlock()
}

// OldestPendingAgeSec returns the age in seconds of the oldest active outbox item, cached for 2 seconds.
func (d *OutboxDispatcher) OldestPendingAgeSec(ctx context.Context) float64 {
	if d.store == nil {
		return 0
	}
	d.ageMu.Lock()
	if !d.oldestAgeAt.IsZero() && time.Since(d.oldestAgeAt) < 2*time.Second {
		val := d.oldestAge
		d.ageMu.Unlock()
		return val
	}
	d.ageMu.Unlock()

	qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	age, err := d.store.GetOldestActiveOutboxAgeSec(qctx)
	cancel()
	if err != nil {
		d.ageMu.Lock()
		val := d.oldestAge
		d.ageMu.Unlock()
		return val
	}

	d.ageMu.Lock()
	d.oldestAge = age
	d.oldestAgeAt = time.Now()
	d.ageMu.Unlock()
	return age
}

// CachedDeliveredCountsBySink returns per-sink delivered outbox counts, lazily loaded and refreshed at most every 30s.
func (d *OutboxDispatcher) CachedDeliveredCountsBySink(ctx context.Context) map[string]int64 {
	d.deliveredMu.Lock()
	needRefresh := !d.deliveredLoaded || d.deliveredDirty || time.Since(d.deliveredRefreshedAt) >= 30*time.Second
	d.deliveredMu.Unlock()

	if needRefresh && d.store != nil {
		qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		fresh, err := d.store.GetOutboxDeliveredCountsBySink(qctx)
		cancel()
		if err == nil {
			d.deliveredMu.Lock()
			d.deliveredBySink = fresh
			d.deliveredLoaded = true
			d.deliveredDirty = false
			d.deliveredRefreshedAt = time.Now()
			d.deliveredMu.Unlock()
		}
	}

	d.deliveredMu.Lock()
	out := make(map[string]int64, len(d.deliveredBySink))
	for k, v := range d.deliveredBySink {
		out[k] = v
	}
	d.deliveredMu.Unlock()
	return out
}

// SetOnSinkFinalized registers an optional callback invoked when a draining sink finishes draining and is finalized.
func (d *OutboxDispatcher) SetOnSinkFinalized(fn func(ctx context.Context)) {
	d.mu.Lock()
	d.onSinkFinalized = fn
	d.mu.Unlock()
}

func (d *OutboxDispatcher) notifySinkFinalized(ctx context.Context) {
	d.mu.Lock()
	fn := d.onSinkFinalized
	d.mu.Unlock()
	if fn != nil {
		fn(ctx)
	}
}

func (d *OutboxDispatcher) isDraining(sinkID string) bool {
	d.mu.Lock()
	draining := d.drainingSinks[sinkID]
	d.mu.Unlock()
	return draining
}

func (d *OutboxDispatcher) clearDraining(sinkID string) {
	d.mu.Lock()
	delete(d.drainingSinks, sinkID)
	d.mu.Unlock()
}

// SetOnBacklogChanged registers an optional callback invoked when active outbox rows leave
// pending/processing/retrying (delivered or dead_letter), avoiding tight coupling to PostgresStore.
func (d *OutboxDispatcher) SetOnBacklogChanged(fn func(sinkID string, delta int64)) {
	d.mu.Lock()
	d.onBacklogChanged = fn
	d.mu.Unlock()
}

func (d *OutboxDispatcher) notifyBacklogChanged(sinkID string, delta int64) {
	if delta == 0 {
		return
	}
	d.mu.Lock()
	fn := d.onBacklogChanged
	d.mu.Unlock()
	if fn != nil {
		fn(sinkID, delta)
	}
}

// SetCleanupPolicy configures automatic retention cleanup for delivered sys_outbox rows.
// retention == 0 disables automatic periodic cleanup; positive values delete delivered rows older than retention.
func (d *OutboxDispatcher) SetCleanupPolicy(retention, interval time.Duration) {
	if retention < 0 {
		retention = 0
	}
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	d.mu.Lock()
	d.deliveredRetention = retention
	d.cleanupInterval = interval
	d.mu.Unlock()
}

// CleanedCount returns total delivered outbox rows removed by automatic or manual cleanup.
func (d *OutboxDispatcher) CleanedCount() uint64 {
	return d.cleanedTotal.Load()
}

// CleanupDeliveredNow deletes delivered sys_outbox rows older than olderThan in bounded batches of 5000.
// Only status='delivered' rows are ever removed; pending, retrying, and dead_letter rows are untouched.
func (d *OutboxDispatcher) CleanupDeliveredNow(ctx context.Context, olderThan time.Duration) (int64, error) {
	if d.store == nil {
		return 0, nil
	}
	if olderThan < 0 {
		olderThan = 0
	}
	cutoff := time.Now().UTC().Add(-olderThan)
	var total int64
	const batchLimit = 5000

	for {
		deleted, err := d.store.DeleteDeliveredOutboxBefore(ctx, cutoff, batchLimit)
		if deleted > 0 {
			total += deleted
			d.cleanedTotal.Add(uint64(deleted))
		}
		if err != nil {
			if total > 0 {
				d.markDeliveredDirty()
			}
			return total, err
		}
		if deleted < batchLimit || ctx.Err() != nil {
			break
		}
		select {
		case <-ctx.Done():
			if total > 0 {
				d.markDeliveredDirty()
			}
			return total, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	if total > 0 {
		d.markDeliveredDirty()
	}
	return total, nil
}

func (d *OutboxDispatcher) markDeliveredDirty() {
	d.deliveredMu.Lock()
	d.deliveredDirty = true
	d.deliveredMu.Unlock()
}

// Start recovers stale processing rows, reconciles enabled sink workers, and starts periodic recovery & cleanup.
func (d *OutboxDispatcher) Start(ctx context.Context) error {
	d.mu.Lock()
	if d.started {
		d.mu.Unlock()
		return nil
	}
	d.drainCtx, d.drainCancel = context.WithCancel(context.Background())
	cleanupCtx, cleanupCancel := context.WithCancel(d.drainCtx)
	d.cleanupCancel = cleanupCancel
	d.stopClaimCh = make(chan struct{})
	d.stopping = false
	d.started = true
	retention := d.deliveredRetention
	cleanupInt := d.cleanupInterval
	d.mu.Unlock()

	if err := d.resetStaleProcessing(ctx); err != nil {
		slog.Warn("reset stale processing outbox rows failed", "err", err)
	}
	if err := d.ReloadSinks(ctx); err != nil {
		slog.Warn("initial outbox sink reload failed", "err", err)
	}

	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-cleanupCtx.Done():
				return
			case <-d.stopClaimCh:
				return
			case <-ticker.C:
				rctx, cancel := context.WithTimeout(cleanupCtx, 5*time.Second)
				_ = d.resetStaleProcessing(rctx)
				cancel()
			}
		}
	}()

	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		ticker := time.NewTicker(20 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-cleanupCtx.Done():
				return
			case <-d.stopClaimCh:
				return
			case <-ticker.C:
				ectx, cancel := context.WithTimeout(cleanupCtx, 10*time.Second)
				d.expireOutboxLoop(ectx)
				cancel()
			}
		}
	}()

	if retention > 0 {
		if cleanupInt <= 0 {
			cleanupInt = 5 * time.Minute
		}
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			ticker := time.NewTicker(cleanupInt)
			defer ticker.Stop()
			for {
				select {
				case <-cleanupCtx.Done():
					return
				case <-d.stopClaimCh:
					return
				case <-ticker.C:
					cctx, cancel := context.WithTimeout(cleanupCtx, 30*time.Second)
					if n, err := d.CleanupDeliveredNow(cctx, retention); err != nil {
						slog.Warn("delivered outbox cleanup failed", "err", err)
					} else if n > 0 {
						slog.Info("delivered outbox rows cleaned", "deleted", n, "retention", retention.String())
					}
					cancel()
				}
			}
		}()
	}
	return nil
}

// Shutdown stops claiming new batches and waits for in-flight WriteBatch + delivered updates to finish up to ctx.
func (d *OutboxDispatcher) Shutdown(ctx context.Context) error {
	d.mu.Lock()
	if !d.stopping {
		d.stopping = true
		if d.stopClaimCh != nil {
			close(d.stopClaimCh)
		}
	}
	if d.cleanupCancel != nil {
		d.cleanupCancel()
	}
	drainCancel := d.drainCancel
	d.mu.Unlock()

	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		if drainCancel != nil {
			drainCancel()
		}
		return nil
	case <-ctx.Done():
		if drainCancel != nil {
			drainCancel()
		}
		return ctx.Err()
	}
}

// ReloadSinks reloads sink definitions from sys_sinks and reconciles worker goroutines.
// Affected workers are drained cleanly before replaced/disabled ExternalSink instances are closed.
func (d *OutboxDispatcher) ReloadSinks(ctx context.Context) error {
	if d.sinkMgr == nil {
		return nil
	}
	d.reloadMu.Lock()
	defer d.reloadMu.Unlock()

	if err := d.sinkMgr.ReloadWithHook(ctx, func(replacedIDs []string) {
		d.stopAndWaitSinkWorkers(replacedIDs)
	}); err != nil {
		return err
	}

	drainingMap := make(map[string]bool)
	if d.store != nil {
		if list, err := d.store.ListSinks(ctx); err == nil {
			for _, sk := range list {
				if sk.LifecycleStatus == "draining" {
					drainingMap[sk.ID] = true
				}
			}
		}
	}

	enabledSet := make(map[string]bool)
	for _, id := range d.sinkMgr.EnabledIDs() {
		enabledSet[id] = true
	}

	d.reconcileSinkWorkers(enabledSet, drainingMap)
	return nil
}

func (d *OutboxDispatcher) stopAndWaitSinkWorkers(sinkIDs []string) {
	if len(sinkIDs) == 0 {
		return
	}
	var toWait []*sinkWorkerEntry
	d.mu.Lock()
	for _, id := range sinkIDs {
		group, ok := d.workers[id]
		if !ok {
			continue
		}
		close(group.stopCh)
		delete(d.workers, id)
		toWait = append(toWait, group.entries...)
	}
	d.mu.Unlock()

	for _, entry := range toWait {
		if entry != nil && entry.done != nil {
			<-entry.done
		}
	}
}

func (d *OutboxDispatcher) reconcileSinkWorkers(enabledSet map[string]bool, drainingMap map[string]bool) {
	d.mu.Lock()

	d.drainingSinks = drainingMap

	if d.drainCtx == nil || d.stopping {
		d.mu.Unlock()
		return
	}

	workersPerSink := d.workersPerSink
	if workersPerSink < 1 {
		workersPerSink = 1
	} else if workersPerSink > 8 {
		workersPerSink = 8
	}

	// Stop worker groups for removed, disabled, or resized sinks gracefully via stopCh
	// without mid-flight context cancellation, then wait for in-flight batches outside d.mu.
	var toWait []*sinkWorkerEntry
	for id, group := range d.workers {
		if !enabledSet[id] || len(group.entries) != workersPerSink {
			close(group.stopCh)
			delete(d.workers, id)
			if st, ok := d.stats[id]; ok && !enabledSet[id] {
				st.Running = false
			}
			toWait = append(toWait, group.entries...)
		}
	}
	for id, st := range d.stats {
		if !enabledSet[id] && d.workers[id] == nil {
			st.Running = false
		}
	}
	if len(toWait) > 0 {
		d.mu.Unlock()
		for _, entry := range toWait {
			if entry != nil && entry.done != nil {
				<-entry.done
			}
		}
		d.mu.Lock()
		if d.drainCtx == nil || d.stopping {
			d.mu.Unlock()
			return
		}
		workersPerSink = d.workersPerSink
		if workersPerSink < 1 {
			workersPerSink = 1
		} else if workersPerSink > 8 {
			workersPerSink = 8
		}
	}

	d.notifyMu.Lock()
	for id := range d.notifyChs {
		if !enabledSet[id] {
			delete(d.notifyChs, id)
		}
	}
	for id := range enabledSet {
		ch, ok := d.notifyChs[id]
		if !ok || cap(ch) != workersPerSink*2 {
			d.notifyChs[id] = make(chan struct{}, workersPerSink*2)
		}
	}
	d.notifyMu.Unlock()

	// Start worker groups for newly enabled or resized sinks.
	for id := range enabledSet {
		if _, running := d.workers[id]; running {
			continue
		}
		sinkType := ""
		if d.sinkMgr != nil {
			if sk, ok := d.sinkMgr.Get(id); ok {
				sinkType = sk.Type()
			}
		}
		st, ok := d.stats[id]
		if !ok {
			st = &SinkWorkerStats{SinkID: id, SinkType: sinkType}
			d.stats[id] = st
		} else if sinkType != "" {
			st.SinkType = sinkType
		}
		st.Running = true

		d.notifyMu.RLock()
		notifyCh := d.notifyChs[id]
		d.notifyMu.RUnlock()

		stopCh := make(chan struct{})
		group := &sinkWorkerGroup{
			stopCh:   stopCh,
			notifyCh: notifyCh,
			active:   workersPerSink,
			entries:  make([]*sinkWorkerEntry, 0, workersPerSink),
		}
		d.workers[id] = group
		for w := 0; w < workersPerSink; w++ {
			wctx, wcancel := context.WithCancel(d.drainCtx)
			entry := &sinkWorkerEntry{
				stopCh:   stopCh,
				notifyCh: notifyCh,
				cancel:   wcancel,
				done:     make(chan struct{}),
			}
			group.entries = append(group.entries, entry)
			d.wg.Add(1)
			go func(workerCtx context.Context, cancel context.CancelFunc, doneCh chan struct{}) {
				defer cancel()
				d.runSinkWorker(workerCtx, id, group, stopCh, notifyCh, doneCh)
			}(wctx, wcancel, entry.done)
		}
	}
	d.mu.Unlock()
}

// Stats returns a sorted snapshot of live per-sink worker statistics.
func (d *OutboxDispatcher) Stats() []SinkWorkerStats {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]SinkWorkerStats, 0, len(d.stats))
	for _, st := range d.stats {
		cp := *st
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].SinkID < out[j].SinkID })
	return out
}

func (d *OutboxDispatcher) resetStaleProcessing(ctx context.Context) error {
	if d.store == nil || d.store.Pool() == nil {
		return nil
	}
	_, err := d.store.Pool().Exec(ctx, `
		UPDATE sys_outbox
		SET status = 'retrying',
		    next_retry_at = NOW(),
		    updated_at = NOW()
		WHERE status = 'processing'
		  AND updated_at < NOW() - INTERVAL '60 seconds'`)
	return err
}

const (
	outboxExpireQuery = `
			WITH expired AS (
				SELECT id
				FROM sys_outbox
				WHERE status IN ('pending', 'retrying')
				  AND expire_at < NOW()
				ORDER BY expire_at ASC, id ASC
				LIMIT 2000
				FOR UPDATE SKIP LOCKED
			)
			UPDATE sys_outbox o
			SET status = 'dead_letter',
			    last_error = 'ttl_expired',
			    updated_at = NOW()
			FROM expired e
			WHERE o.id = e.id
			RETURNING o.sink_id`

	outboxClaimQuery = `
		WITH claimed AS (
			SELECT id
			FROM sys_outbox
			WHERE sink_id = $1
			  AND status IN ('pending', 'retrying')
			  AND next_retry_at <= NOW()
			  AND expire_at >= NOW()
			ORDER BY next_retry_at ASC, id ASC
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		UPDATE sys_outbox o
		SET status = 'processing',
		    updated_at = NOW()
		FROM claimed c
		WHERE o.id = c.id
		RETURNING o.id, o.sink_id, o.dedup_key, o.device_id, o.product_id, o.payload, o.retry_count, o.max_retries, o.expire_at`
)

func (d *OutboxDispatcher) expireOutboxLoop(ctx context.Context) {
	if d.store == nil || d.store.Pool() == nil {
		return
	}
	const expireBatchLimit = 2000
	for {
		rows, err := d.store.Pool().Query(ctx, outboxExpireQuery)
		if err != nil {
			slog.Warn("outbox ttl expiry sweep failed", "err", err)
			return
		}
		var batchTotal int
		counts := make(map[string]int64)
		for rows.Next() {
			batchTotal++
			var sid string
			if scanErr := rows.Scan(&sid); scanErr == nil && sid != "" {
				counts[sid]++
			}
		}
		rowsErr := rows.Err()
		rows.Close()
		for sid, cnt := range counts {
			d.recordDeadLetter(sid, cnt, "ttl_expired")
			d.notifyBacklogChanged(sid, -cnt)
		}
		if rowsErr != nil {
			slog.Warn("outbox ttl expiry rows err", "err", rowsErr)
			return
		}
		if batchTotal < expireBatchLimit || ctx.Err() != nil {
			return
		}
	}
}

func (d *OutboxDispatcher) runSinkWorker(ctx context.Context, sinkID string, group *sinkWorkerGroup, stopCh <-chan struct{}, notifyCh chan struct{}, done chan struct{}) {
	defer close(done)
	defer d.wg.Done()
	defer func() {
		d.mu.Lock()
		if group != nil {
			group.active--
			if cur, exists := d.workers[sinkID]; exists && cur == group && group.active <= 0 {
				if st, ok := d.stats[sinkID]; ok {
					st.Running = false
				}
			}
		}
		d.mu.Unlock()
	}()

	for {
		select {
		case <-d.stopClaimCh:
			return
		case <-stopCh:
			return
		case <-ctx.Done():
			return
		default:
		}

		drainedFull := d.processOnce(ctx, sinkID)
		if drainedFull {
			if notifyCh != nil {
				select {
				case notifyCh <- struct{}{}:
				default:
				}
			}
			continue
		}

		timer := time.NewTimer(d.pollInterval)
		select {
		case <-d.stopClaimCh:
			timer.Stop()
			return
		case <-stopCh:
			timer.Stop()
			return
		case <-ctx.Done():
			timer.Stop()
			return
		case <-notifyCh:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (d *OutboxDispatcher) processOnce(ctx context.Context, sinkID string) bool {
	if d.store == nil || d.store.Pool() == nil {
		return false
	}

	stepCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	// Claim up to batchSize ready rows atomically via FOR UPDATE SKIP LOCKED.
	rows, err := d.store.Pool().Query(stepCtx, outboxClaimQuery,
		sinkID, d.batchSize)
	if err != nil {
		slog.Warn("outbox claim failed", "sink_id", sinkID, "err", err)
		return false
	}

	var claimed []claimedOutboxRow
	for rows.Next() {
		var r claimedOutboxRow
		if scanErr := rows.Scan(
			&r.id, &r.sinkID, &r.dedupKey, &r.deviceID, &r.productID,
			&r.payload, &r.retryCount, &r.maxRetries, &r.expireAt,
		); scanErr != nil {
			rows.Close()
			slog.Warn("outbox scan failed", "sink_id", sinkID, "err", scanErr)
			return false
		}
		claimed = append(claimed, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		slog.Warn("outbox rows err", "sink_id", sinkID, "err", err)
		return false
	}
	rows.Close()

	if len(claimed) == 0 {
		d.maybeFinalizeDrainingSink(stepCtx, sinkID)
		return false
	}

	sk, ok := d.sinkMgr.Get(sinkID)
	if !ok {
		d.releaseClaimedAsRetrying(claimed, "sink not loaded")
		return false
	}

	validClaimed := make([]claimedOutboxRow, 0, len(claimed))
	events := make([]model.TelemetryEvent, 0, len(claimed))
	validIDs := make([]int64, 0, len(claimed))
	var corruptIDs []int64
	var corruptErr string

	for _, r := range claimed {
		var ev model.TelemetryEvent
		if len(r.payload) > 0 {
			if unmErr := decodeOutboxTelemetryPayload(r.payload, &ev); unmErr != nil {
				corruptIDs = append(corruptIDs, r.id)
				if corruptErr == "" {
					corruptErr = truncateOutboxErr("invalid outbox payload json: " + unmErr.Error())
				}
				continue
			}
		}
		if ev.DedupKey == "" {
			ev.DedupKey = r.dedupKey
		}
		if ev.DeviceID == "" {
			ev.DeviceID = r.deviceID
		}
		if ev.ProductID == "" {
			ev.ProductID = r.productID
		}
		validClaimed = append(validClaimed, r)
		validIDs = append(validIDs, r.id)
		events = append(events, ev)
	}

	if len(corruptIDs) > 0 {
		deadCtx, deadCancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, deadErr := d.store.Pool().Exec(deadCtx, `
			UPDATE sys_outbox
			SET status = 'dead_letter',
			    last_error = $2,
			    updated_at = NOW()
			WHERE id = ANY($1)`, corruptIDs, corruptErr)
		deadCancel()
		if deadErr != nil {
			slog.Warn("outbox mark corrupt dead_letter failed", "sink_id", sinkID, "err", deadErr)
		} else {
			d.recordDeadLetter(sinkID, int64(len(corruptIDs)), corruptErr)
			d.notifyBacklogChanged(sinkID, -int64(len(corruptIDs)))
		}
	}

	if len(events) == 0 {
		if len(claimed) < d.batchSize {
			d.maybeFinalizeDrainingSink(stepCtx, sinkID)
		}
		return len(claimed) == d.batchSize
	}

	start := time.Now()
	writeCtx, writeCancel := context.WithTimeout(ctx, outboxWriteTimeout(sk))
	writeErr := sk.WriteBatch(writeCtx, events)
	writeCancel()
	durMs := float64(time.Since(start).Microseconds()) / 1000.0

	if writeErr == nil {
		updCtx, updCancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, updErr := d.store.Pool().Exec(updCtx, `
			UPDATE sys_outbox
			SET status = 'delivered',
			    last_error = '',
			    updated_at = NOW()
			WHERE id = ANY($1)`, validIDs)
		updCancel()
		if updErr != nil {
			slog.Warn("outbox mark delivered failed", "sink_id", sinkID, "err", updErr)
			return false
		}
		d.recordSuccess(sinkID, sk.Type(), int64(len(validClaimed)), durMs)
		d.notifyBacklogChanged(sinkID, -int64(len(validClaimed)))
		if len(claimed) < d.batchSize {
			d.maybeFinalizeDrainingSink(stepCtx, sinkID)
		}
		return len(claimed) == d.batchSize
	}

	errMsg := truncateOutboxErr(writeErr.Error())
	d.handleBatchFailure(sinkID, sk.Type(), validClaimed, errMsg, durMs)
	if len(claimed) < d.batchSize {
		d.maybeFinalizeDrainingSink(stepCtx, sinkID)
	}
	return false
}

func (d *OutboxDispatcher) maybeFinalizeDrainingSink(ctx context.Context, sinkID string) {
	if !d.isDraining(sinkID) || d.store == nil {
		return
	}
	outcome, err := d.store.FinalizeDrainingSinkIfEmpty(ctx, sinkID)
	if err != nil {
		slog.Warn("finalize draining sink failed", "sink_id", sinkID, "err", err)
		return
	}
	if outcome == "deleted" || outcome == "archived" {
		d.clearDraining(sinkID)
		slog.Info("finalized draining sink", "sink_id", sinkID, "outcome", outcome)
		d.notifySinkFinalized(ctx)
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = d.ReloadSinks(rctx)
		}()
	}
}

func decodeOutboxTelemetryPayload(payload []byte, ev *model.TelemetryEvent) error {
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.UseNumber()
	if err := dec.Decode(ev); err != nil {
		return err
	}
	if len(ev.Fields) > 0 {
		norm, err := codec.NormalizeJSONMap(ev.Fields)
		if err != nil {
			return err
		}
		ev.Fields = norm
	}
	return nil
}

func (d *OutboxDispatcher) releaseClaimedAsRetrying(claimed []claimedOutboxRow, reason string) {
	ids := make([]int64, len(claimed))
	for i, r := range claimed {
		ids[i] = r.id
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = d.store.Pool().Exec(ctx, `
		UPDATE sys_outbox
		SET status = 'retrying',
		    next_retry_at = NOW() + INTERVAL '5 seconds',
		    last_error = $2,
		    updated_at = NOW()
		WHERE id = ANY($1)`, ids, reason)
}

func (d *OutboxDispatcher) execOutboxSQL(ctx context.Context, sql string, args ...any) error {
	if d.execSQLFn != nil {
		return d.execSQLFn(ctx, sql, args...)
	}
	_, err := d.store.Pool().Exec(ctx, sql, args...)
	return err
}

func (d *OutboxDispatcher) handleBatchFailure(sinkID, sinkType string, claimed []claimedOutboxRow, errMsg string, durMs float64) {
	now := time.Now().UTC()
	var deadCount int64
	var deadMarked int64
	var retryRows []claimedOutboxRow
	var deadIDs []int64

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, r := range claimed {
		nextCount := r.retryCount + 1
		backoff := outboxBackoff(nextCount)
		nextRetryAt := now.Add(backoff)
		if nextCount >= r.maxRetries || !nextRetryAt.Before(r.expireAt) {
			deadIDs = append(deadIDs, r.id)
			deadCount++
		} else {
			retryRows = append(retryRows, r)
		}
	}

	if len(deadIDs) > 0 {
		err := d.execOutboxSQL(ctx, `
			UPDATE sys_outbox
			SET status = 'dead_letter',
			    retry_count = retry_count + 1,
			    last_error = $2,
			    updated_at = NOW()
			WHERE id = ANY($1)`, deadIDs, errMsg)
		if err != nil {
			slog.Warn("outbox mark dead_letter failed", "sink_id", sinkID, "err", err)
		} else if deadCount > 0 {
			deadMarked = deadCount
			d.notifyBacklogChanged(sinkID, -deadCount)
		}
	}
	if len(retryRows) > 0 {
		retryIDs := make([]int64, len(retryRows))
		retryCounts := make([]int32, len(retryRows))
		retryAts := make([]time.Time, len(retryRows))
		for i, r := range retryRows {
			nextCount := r.retryCount + 1
			retryIDs[i] = r.id
			retryCounts[i] = int32(nextCount)
			retryAts[i] = now.Add(outboxBackoff(nextCount))
		}
		if err := d.execOutboxSQL(ctx, `
			UPDATE sys_outbox AS o
			SET status = 'retrying',
			    retry_count = v.retry_count,
			    next_retry_at = v.next_retry_at,
			    last_error = $4,
			    updated_at = NOW()
			FROM UNNEST($1::bigint[], $2::int[], $3::timestamptz[]) AS v(id, retry_count, next_retry_at)
			WHERE o.id = v.id`, retryIDs, retryCounts, retryAts, errMsg); err != nil {
			slog.Warn("outbox mark retrying failed", "sink_id", sinkID, "err", err)
		}
	}

	d.mu.Lock()
	st, ok := d.stats[sinkID]
	if !ok {
		st = &SinkWorkerStats{SinkID: sinkID, SinkType: sinkType, Running: true}
		d.stats[sinkID] = st
	}
	st.FailedAttempts++
	st.DeadLettered += deadMarked
	st.LastError = errMsg
	st.LastErrorAt = &now
	st.LastBatchDurationMs = durMs
	d.mu.Unlock()
}

func (d *OutboxDispatcher) recordSuccess(sinkID, sinkType string, count int64, durMs float64) {
	now := time.Now().UTC()
	d.mu.Lock()
	st, ok := d.stats[sinkID]
	if !ok {
		st = &SinkWorkerStats{SinkID: sinkID, SinkType: sinkType, Running: true}
		d.stats[sinkID] = st
	}
	st.Delivered += count
	st.LastSuccessAt = &now
	st.LastError = ""
	st.LastBatchDurationMs = durMs
	d.mu.Unlock()

	if count > 0 {
		d.deliveredMu.Lock()
		if d.deliveredLoaded {
			d.deliveredBySink[sinkID] += count
		}
		d.deliveredMu.Unlock()
	}
}

func (d *OutboxDispatcher) recordDeadLetter(sinkID string, count int64, reason string) {
	now := time.Now().UTC()
	d.mu.Lock()
	st, ok := d.stats[sinkID]
	if !ok {
		st = &SinkWorkerStats{SinkID: sinkID, Running: true}
		d.stats[sinkID] = st
	}
	st.DeadLettered += count
	st.LastError = reason
	st.LastErrorAt = &now
	d.mu.Unlock()
}

func outboxBackoff(retryCount int) time.Duration {
	if retryCount <= 1 {
		return 2 * time.Second
	}
	shift := retryCount - 1
	if shift > 8 {
		shift = 8
	}
	d := time.Second << shift
	if d > 5*time.Minute {
		d = 5 * time.Minute
	}
	return d
}

func truncateOutboxErr(s string) string {
	if len(s) > 1000 {
		return s[:1000]
	}
	return s
}
