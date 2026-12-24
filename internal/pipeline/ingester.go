package pipeline

import (
	"context"
	"errors"
	"hash/fnv"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"iot-hub/internal/config"
	"iot-hub/internal/model"
	"iot-hub/internal/sink"
	"iot-hub/internal/store"
)

const latencyRingSize = 2048

var (
	// ErrBackpressure is returned when the bounded ingest queue is full.
	ErrBackpressure = errors.New("ingest queue full: backpressure")
	// ErrIngesterStopped is returned when Ingest is called after shutdown begins.
	ErrIngesterStopped = errors.New("ingester stopped")
)

type ingestResp struct {
	result model.IngestResult
	err    error
}

type ingestItem struct {
	events     []model.TelemetryEvent
	enqueuedAt time.Time
	respCh     chan ingestResp
}

type latencyRing struct {
	mu    sync.Mutex
	ring  [latencyRingSize]float64
	idx   int
	count int
}

func (r *latencyRing) record(ms float64) {
	r.mu.Lock()
	r.ring[r.idx] = ms
	r.idx = (r.idx + 1) % latencyRingSize
	if r.count < latencyRingSize {
		r.count++
	}
	r.mu.Unlock()
}

func (r *latencyRing) percentiles() (p95 float64, p99 float64) {
	r.mu.Lock()
	n := r.count
	if n == 0 {
		r.mu.Unlock()
		return 0, 0
	}
	samples := make([]float64, n)
	copy(samples, r.ring[:n])
	r.mu.Unlock()

	sort.Float64s(samples)
	idx95 := int(math.Ceil(0.95*float64(n))) - 1
	if idx95 < 0 {
		idx95 = 0
	}
	if idx95 >= n {
		idx95 = n - 1
	}
	idx99 := int(math.Ceil(0.99*float64(n))) - 1
	if idx99 < 0 {
		idx99 = 0
	}
	if idx99 >= n {
		idx99 = n - 1
	}
	return math.Round(samples[idx95]*100) / 100, math.Round(samples[idx99]*100) / 100
}

// Ingester buffers incoming telemetry events in a bounded queue, batches writes to PostgresStore,
// returns synchronous per-request persistence results, and tracks 3-state metrics + P95/P99 latency.
type Ingester struct {
	pgStore            *sink.PostgresStore
	metaStore          *store.Store
	cache              *store.Cache
	storageMode        string
	outboxCleanedFn    func() uint64
	oldestPendingAgeFn func(context.Context) float64
	outboxCountsFn     func(context.Context) (model.OutboxCounts, error)

	queueSize     int
	queueCapacity int
	workers       int
	batchSize     int
	flushInterval time.Duration

	mu        sync.RWMutex
	closed    bool
	started   atomic.Bool
	shards    []chan *ingestItem
	stopCh    chan struct{}
	doneCh    chan struct{}
	workerWG  sync.WaitGroup
	startOnce sync.Once

	gatewayReceived      atomic.Uint64
	primaryDBPersisted   atomic.Uint64
	dedupSkipped         atomic.Uint64
	outboxBuffered       atomic.Uint64
	unroutedEvents       atomic.Uint64
	rejectedBackpressure atomic.Uint64
	rejectedPersistError atomic.Uint64
	authDenied           atomic.Uint64
	aclDenied            atomic.Uint64
	scannerDropped       atomic.Uint64

	queueWaitLat latencyRing
	persistLat   latencyRing
	e2eLat       latencyRing
}

// NewIngester constructs a bounded sharded batching Ingester.
func NewIngester(cfg *config.Config, pgStore *sink.PostgresStore, metaStore *store.Store) *Ingester {
	qSize := 8192
	workers := 4
	bSize := 200
	fInterval := 100 * time.Millisecond
	storageMode := "decoupled"
	if cfg != nil {
		if cfg.IngestQueueSize > 0 {
			qSize = cfg.IngestQueueSize
		}
		if cfg.IngestWorkers > 0 {
			workers = cfg.IngestWorkers
		}
		if cfg.BatchSize > 0 {
			bSize = cfg.BatchSize
		}
		if cfg.FlushInterval > 0 {
			fInterval = cfg.FlushInterval
		}
		if cfg.StorageMode != "" {
			storageMode = cfg.StorageMode
		}
	}
	if workers < 1 {
		workers = 1
	} else if workers > 16 {
		workers = 16
	}
	shardCap := qSize / workers
	if shardCap < 256 {
		shardCap = 256
	}
	shards := make([]chan *ingestItem, workers)
	for i := range shards {
		shards[i] = make(chan *ingestItem, shardCap)
	}

	return &Ingester{
		pgStore:       pgStore,
		metaStore:     metaStore,
		storageMode:   storageMode,
		queueSize:     qSize,
		queueCapacity: shardCap * workers,
		workers:       workers,
		batchSize:     bSize,
		flushInterval: fInterval,
		shards:        shards,
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
	}
}

// SetCache injects the hot metadata/shadow cache for unrouted device count reporting.
func (ing *Ingester) SetCache(c *store.Cache) {
	ing.mu.Lock()
	ing.cache = c
	ing.mu.Unlock()
}

// SetOutboxCleanedFn injects a callback returning total cleaned delivered outbox rows.
func (ing *Ingester) SetOutboxCleanedFn(fn func() uint64) {
	ing.mu.Lock()
	ing.outboxCleanedFn = fn
	ing.mu.Unlock()
}

// SetOldestPendingAgeFn injects a callback returning the oldest active outbox age in seconds.
func (ing *Ingester) SetOldestPendingAgeFn(fn func(context.Context) float64) {
	ing.mu.Lock()
	ing.oldestPendingAgeFn = fn
	ing.mu.Unlock()
}

// SetOutboxCountsFn injects an optimized outbox status aggregation callback (avoiding full-table scans).
func (ing *Ingester) SetOutboxCountsFn(fn func(context.Context) (model.OutboxCounts, error)) {
	ing.mu.Lock()
	ing.outboxCountsFn = fn
	ing.mu.Unlock()
}

// RecordLocalPGPersisted increments PrimaryDBPersisted when pg_local_wide sinks persist rows.
func (ing *Ingester) RecordLocalPGPersisted(n int) {
	if n > 0 {
		ing.primaryDBPersisted.Add(uint64(n))
	}
}

// Start launches the sharded background batcher goroutines. Safe to call once.
func (ing *Ingester) Start(ctx context.Context) {
	ing.startOnce.Do(func() {
		ing.started.Store(true)
		for i := 0; i < len(ing.shards); i++ {
			ing.workerWG.Add(1)
			go ing.runShard(ctx, i)
		}
		go func() {
			ing.workerWG.Wait()
			close(ing.doneCh)
		}()
	})
}

// Shutdown stops accepting new items and waits for all queued items to flush or ctx to expire.
func (ing *Ingester) Shutdown(ctx context.Context) error {
	ing.mu.Lock()
	if !ing.closed {
		ing.closed = true
		close(ing.stopCh)
	}
	ing.mu.Unlock()

	if !ing.started.Load() {
		return nil
	}

	select {
	case <-ing.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Ingest submits events to the pipeline and waits synchronously for primary DB persistence.
// Pure Mode 0 events bypass shard queues and PG entirely via TryProcessMode0FastPath.
// Returns ErrBackpressure immediately when the bounded shard queue is full (never silent drop).
func (ing *Ingester) Ingest(ctx context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
	if len(events) == 0 {
		return model.IngestResult{Status: "ok"}, nil
	}
	if err := ctx.Err(); err != nil {
		return model.IngestResult{Status: "timeout", Error: err.Error()}, err
	}

	ing.mu.RLock()
	closed := ing.closed
	ing.mu.RUnlock()
	if closed {
		ing.gatewayReceived.Add(uint64(len(events)))
		ing.rejectedPersistError.Add(uint64(len(events)))
		return model.IngestResult{Status: "error", Error: ErrIngesterStopped.Error()}, ErrIngesterStopped
	}

	start := time.Now()
	if ing.pgStore != nil {
		if res, ok := ing.pgStore.TryProcessMode0FastPath(events, ing.storageMode == "legacy_pg_primary"); ok {
			e2eMs := float64(time.Since(start).Microseconds()) / 1000.0
			ing.gatewayReceived.Add(uint64(len(events)))
			ing.unroutedEvents.Add(uint64(len(events)))
			ing.queueWaitLat.record(0)
			ing.e2eLat.record(e2eMs)
			return res, nil
		}
	}

	ing.gatewayReceived.Add(uint64(len(events)))

	item := &ingestItem{
		events:     events,
		enqueuedAt: start,
		respCh:     make(chan ingestResp, 1),
	}

	shard := ing.shards[ing.shardIndex(events[0].DeviceID)]
	ing.mu.RLock()
	if ing.closed {
		ing.mu.RUnlock()
		ing.rejectedPersistError.Add(uint64(len(events)))
		return model.IngestResult{Status: "error", Error: ErrIngesterStopped.Error()}, ErrIngesterStopped
	}
	select {
	case shard <- item:
		ing.mu.RUnlock()
	default:
		ing.mu.RUnlock()
		ing.rejectedBackpressure.Add(uint64(len(events)))
		return model.IngestResult{Status: "rejected", Error: ErrBackpressure.Error()}, ErrBackpressure
	}

	select {
	case resp := <-item.respCh:
		return resp.result, resp.err
	case <-ctx.Done():
		// If graceful shutdown is already draining the queue, wait for the
		// already-enqueued item rather than failing spuriously on listener cancel.
		ing.mu.RLock()
		draining := ing.closed
		ing.mu.RUnlock()
		if draining {
			drainTimer := time.NewTimer(15 * time.Second)
			defer drainTimer.Stop()
			select {
			case resp := <-item.respCh:
				return resp.result, resp.err
			case <-ing.doneCh:
				select {
				case resp := <-item.respCh:
					return resp.result, resp.err
				default:
				}
			case <-drainTimer.C:
			}
		}
		return model.IngestResult{Status: "timeout", Error: ctx.Err().Error()}, ctx.Err()
	}
}

func (ing *Ingester) shardIndex(deviceID string) int {
	if len(ing.shards) <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(deviceID))
	return int(h.Sum32() % uint32(len(ing.shards)))
}

// RecordAuthDenied increments the authentication denial counter.
func (ing *Ingester) RecordAuthDenied() {
	ing.authDenied.Add(1)
}

// RecordACLDenied increments the MQTT/topic ACL denial counter.
func (ing *Ingester) RecordACLDenied() {
	ing.aclDenied.Add(1)
}

// RecordScannerDropped increments the first-packet scanner probe drop counter.
func (ing *Ingester) RecordScannerDropped() {
	ing.scannerDropped.Add(1)
}

func (ing *Ingester) baseStats() (model.ThreeStateStats, func(context.Context) float64, func(context.Context) (model.OutboxCounts, error)) {
	qwP95, qwP99 := ing.queueWaitLat.percentiles()
	p95, p99 := ing.persistLat.percentiles()
	e2eP95, e2eP99 := ing.e2eLat.percentiles()
	ing.mu.RLock()
	cache := ing.cache
	cleanedFn := ing.outboxCleanedFn
	oldestAgeFn := ing.oldestPendingAgeFn
	outboxCountsFn := ing.outboxCountsFn
	ing.mu.RUnlock()

	qDepth := 0
	for _, s := range ing.shards {
		qDepth += len(s)
	}

	stats := model.ThreeStateStats{
		GatewayReceived:       ing.gatewayReceived.Load(),
		PrimaryDBPersisted:    ing.primaryDBPersisted.Load(),
		DedupSkipped:          ing.dedupSkipped.Load(),
		RejectedBackpressure:  ing.rejectedBackpressure.Load(),
		RejectedPersistError:  ing.rejectedPersistError.Load(),
		AuthDenied:            ing.authDenied.Load(),
		ACLDenied:             ing.aclDenied.Load(),
		ScannerDropped:        ing.scannerDropped.Load(),
		QueueDepth:            qDepth,
		QueueCapacity:         ing.queueCapacity,
		QueueWaitLatencyP95Ms: qwP95,
		QueueWaitLatencyP99Ms: qwP99,
		PersistLatencyP95Ms:   p95,
		PersistLatencyP99Ms:   p99,
		EndToEndLatencyP95Ms:  e2eP95,
		EndToEndLatencyP99Ms:  e2eP99,
		StorageMode:           ing.storageMode,
		OutboxBuffered:        ing.outboxBuffered.Load(),
		UnroutedEvents:        ing.unroutedEvents.Load(),
	}
	if cache != nil {
		stats.UnroutedDevices = cache.UnroutedDevicesCount()
	}
	if cleanedFn != nil {
		stats.OutboxCleaned = cleanedFn()
	}
	return stats, oldestAgeFn, outboxCountsFn
}

func applyOutboxToStats(stats *model.ThreeStateStats, counts model.OutboxCounts, oldestPendingAgeSec float64) {
	stats.OldestPendingAgeSec = oldestPendingAgeSec
	stats.OutboxPending = counts.Pending
	stats.OutboxProcessing = counts.Processing
	stats.OutboxRetrying = counts.Retrying
	stats.OutboxDelivered = counts.Delivered
	stats.OutboxDeadLetter = counts.DeadLetter
}

// StatsWithOutbox returns a point-in-time ThreeStateStats snapshot using pre-fetched outbox
// counts and oldest pending age without issuing any PostgreSQL queries.
func (ing *Ingester) StatsWithOutbox(counts model.OutboxCounts, oldestPendingAgeSec float64) model.ThreeStateStats {
	stats, _, _ := ing.baseStats()
	applyOutboxToStats(&stats, counts, oldestPendingAgeSec)
	return stats
}

// Stats returns a point-in-time ThreeStateStats snapshot including live Outbox counts and P95/P99 latency.
func (ing *Ingester) Stats(ctx context.Context) model.ThreeStateStats {
	stats, oldestAgeFn, outboxCountsFn := ing.baseStats()
	var oldestAge float64
	if oldestAgeFn != nil {
		oldestAge = oldestAgeFn(ctx)
	}

	var counts model.OutboxCounts
	if outboxCountsFn != nil {
		qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		c, err := outboxCountsFn(qctx)
		cancel()
		if err == nil {
			counts = c
		}
	} else if ing.metaStore != nil {
		qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		c, err := ing.metaStore.GetOutboxCounts(qctx)
		cancel()
		if err == nil {
			counts = c
		}
	}
	applyOutboxToStats(&stats, counts, oldestAge)
	return stats
}

func (ing *Ingester) runShard(ctx context.Context, shardIdx int) {
	defer ing.workerWG.Done()

	ch := ing.shards[shardIdx]
	ticker := time.NewTicker(ing.flushInterval)
	defer ticker.Stop()

	coalesceWindow := 2 * time.Millisecond
	if ing.flushInterval < coalesceWindow {
		coalesceWindow = ing.flushInterval
	}

	var batchItems []*ingestItem
	var batchEvents []model.TelemetryEvent

	flush := func() {
		if len(batchItems) == 0 {
			return
		}
		ing.flushBatch(batchItems, batchEvents)
		batchItems = batchItems[:0]
		batchEvents = batchEvents[:0]
	}

	for {
		select {
		case <-ctx.Done():
			ing.mu.Lock()
			ing.closed = true
			ing.mu.Unlock()
			flush()
			ing.drainShard(shardIdx)
			return
		case <-ing.stopCh:
			flush()
			ing.drainShard(shardIdx)
			return
		case item := <-ch:
			batchItems = append(batchItems, item)
			batchEvents = append(batchEvents, item.events...)
		drainLoop:
			for len(batchEvents) < ing.batchSize {
				select {
				case next := <-ch:
					batchItems = append(batchItems, next)
					batchEvents = append(batchEvents, next.events...)
				default:
					break drainLoop
				}
			}
			if len(batchEvents) < ing.batchSize && coalesceWindow > 0 {
				ct := time.NewTimer(coalesceWindow)
			coalesceLoop:
				for len(batchEvents) < ing.batchSize {
					select {
					case next := <-ch:
						batchItems = append(batchItems, next)
						batchEvents = append(batchEvents, next.events...)
					case <-ct.C:
						break coalesceLoop
					case <-ing.stopCh:
						break coalesceLoop
					case <-ctx.Done():
						break coalesceLoop
					}
				}
				ct.Stop()
			}
			flush()
		case <-ticker.C:
			flush()
		}
	}
}

func (ing *Ingester) drainShard(shardIdx int) {
	ch := ing.shards[shardIdx]
	var batchItems []*ingestItem
	var batchEvents []model.TelemetryEvent
	for {
		select {
		case item := <-ch:
			batchItems = append(batchItems, item)
			batchEvents = append(batchEvents, item.events...)
			if len(batchEvents) >= ing.batchSize {
				ing.flushBatch(batchItems, batchEvents)
				batchItems = batchItems[:0]
				batchEvents = batchEvents[:0]
			}
		default:
			if len(batchItems) > 0 {
				ing.flushBatch(batchItems, batchEvents)
			}
			return
		}
	}
}

func (ing *Ingester) flushBatch(items []*ingestItem, events []model.TelemetryEvent) {
	persistCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	batchInputs := make([]sink.BatchItemInput, len(items))
	for i, item := range items {
		batchInputs[i] = sink.BatchItemInput{Events: item.events}
	}

	start := time.Now()
	for _, item := range items {
		if !item.enqueuedAt.IsZero() {
			waitMs := float64(start.Sub(item.enqueuedAt).Microseconds()) / 1000.0
			if waitMs < 0 {
				waitMs = 0
			}
			ing.queueWaitLat.record(waitMs)
		}
	}

	forceLocalPG := ing.storageMode == "legacy_pg_primary"
	summary, err := ing.pgStore.ProcessBatch(persistCtx, batchInputs, forceLocalPG)
	elapsedMs := float64(time.Since(start).Microseconds()) / 1000.0
	ing.persistLat.record(elapsedMs)
	doneAt := time.Now()
	for _, item := range items {
		if !item.enqueuedAt.IsZero() {
			e2eMs := float64(doneAt.Sub(item.enqueuedAt).Microseconds()) / 1000.0
			if e2eMs < 0 {
				e2eMs = 0
			}
			ing.e2eLat.record(e2eMs)
		}
	}

	if err != nil {
		if errors.Is(err, ErrBackpressure) || errors.Is(err, sink.ErrBacklogExceeded) {
			ing.rejectedBackpressure.Add(uint64(len(events)))
		} else {
			ing.rejectedPersistError.Add(uint64(len(events)))
		}
		for _, item := range items {
			status := "error"
			if errors.Is(err, sink.ErrBacklogExceeded) {
				status = "rejected"
			}
			item.respCh <- ingestResp{
				result: model.IngestResult{
					Accepted: len(item.events),
					Status:   status,
					Error:    err.Error(),
				},
				err: err,
			}
		}
		return
	}

	ing.primaryDBPersisted.Add(uint64(summary.Persisted))
	ing.dedupSkipped.Add(uint64(summary.DedupSkipped))
	ing.outboxBuffered.Add(uint64(summary.OutboxQueued))
	ing.unroutedEvents.Add(uint64(summary.Unrouted))
	ing.rejectedBackpressure.Add(uint64(summary.RejectedBacklog))
	ing.rejectedPersistError.Add(uint64(summary.RejectedPersist))

	for i, item := range items {
		if i < len(summary.ItemResults) {
			item.respCh <- ingestResp{
				result: summary.ItemResults[i].Result,
				err:    summary.ItemResults[i].Err,
			}
			continue
		}
		item.respCh <- ingestResp{
			result: model.IngestResult{
				Accepted: len(item.events),
				Status:   "error",
				Error:    "missing item result from ProcessBatch",
			},
			err: errors.New("missing item result from ProcessBatch"),
		}
	}
}


