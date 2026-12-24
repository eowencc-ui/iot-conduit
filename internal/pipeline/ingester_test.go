package pipeline

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"iot-hub/internal/config"
	"iot-hub/internal/model"
	"iot-hub/internal/sink"
	"iot-hub/internal/store"
)

func TestIngester_LatencyMetricsAndOutboxHooks(t *testing.T) {
	cfg := &config.Config{
		StorageMode:     "decoupled",
		IngestQueueSize: 64,
		IngestWorkers:   4,
		BatchSize:       10,
		FlushInterval:   20 * time.Millisecond,
	}
	cache := store.NewCache(nil, time.Minute)
	pgStore := sink.NewPostgresStore(nil, nil, cache)
	ing := NewIngester(cfg, pgStore, nil)
	ing.SetCache(cache)
	ing.SetOldestPendingAgeFn(func(context.Context) float64 { return 12.5 })
	ing.SetOutboxCountsFn(func(context.Context) (model.OutboxCounts, error) {
		return model.OutboxCounts{
			Pending:    3,
			Processing: 1,
			Retrying:   2,
			Delivered:  42,
			DeadLetter: 4,
			Total:      52,
		}, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ing.Start(ctx)

	res, err := ing.Ingest(context.Background(), []model.TelemetryEvent{{
		DeviceID: "d-pipe-1",
		Protocol: "http",
		Fields:   map[string]any{"temp": 24.5},
	}})
	if err != nil {
		t.Fatalf("Ingest failed: %v", err)
	}
	if res.Status != "shadow_only" || res.Unrouted != 1 {
		t.Fatalf("unexpected ingest result: %+v", res)
	}

	stats := ing.Stats(context.Background())
	if stats.GatewayReceived != 1 || stats.UnroutedEvents != 1 {
		t.Fatalf("unexpected gateway/unrouted stats: %+v", stats)
	}
	if stats.OldestPendingAgeSec != 12.5 || stats.OutboxPending != 3 || stats.OutboxDelivered != 42 || stats.OutboxDeadLetter != 4 {
		t.Fatalf("unexpected outbox stats hooks: %+v", stats)
	}
	if stats.EndToEndLatencyP95Ms < 0 || stats.QueueWaitLatencyP95Ms != 0 || stats.PersistLatencyP95Ms < 0 {
		t.Fatalf("expected non-negative latency percentiles and 0 queue-wait on Mode 0 fast-path: %+v", stats)
	}

	if err := ing.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
}

func TestIngester_Mode0FastPathBypass(t *testing.T) {
	cache := store.NewCache(nil, time.Minute)
	pgStore := sink.NewPostgresStore(nil, nil, cache)

	// 1. Decoupled Mode 0 bypasses shard queues & PG even without calling Start().
	ingMode0 := NewIngester(&config.Config{
		StorageMode:     "decoupled",
		IngestQueueSize: 256,
		IngestWorkers:   4,
		BatchSize:       20,
		FlushInterval:   50 * time.Millisecond,
	}, pgStore, nil)
	ingMode0.SetCache(cache)

	res, err := ingMode0.Ingest(context.Background(), []model.TelemetryEvent{{
		DeviceID: "fast-dev-1",
		Protocol: "http",
		Fields:   map[string]any{"temp": 26.8},
	}})
	if err != nil {
		t.Fatalf("expected Mode 0 fast-path to succeed without PG, got: %v", err)
	}
	if res.Status != "shadow_only" || res.Unrouted != 1 || res.Accepted != 1 {
		t.Fatalf("unexpected fast-path result: %+v", res)
	}
	shadow, ts := cache.GetDeviceShadow("fast-dev-1")
	if ts == nil || shadow["temp"] != 26.8 {
		t.Fatalf("expected Mode 0 fast-path to update shadow, got shadow=%+v ts=%v", shadow, ts)
	}
	stats := ingMode0.Stats(context.Background())
	if stats.QueueDepth != 0 || stats.GatewayReceived != 1 || stats.UnroutedEvents != 1 {
		t.Fatalf("unexpected Mode 0 stats: %+v", stats)
	}

	// 2. legacy_pg_primary must NOT take Mode 0 fast-path; it routes into sharded workers -> ProcessBatch.
	ingLegacy := NewIngester(&config.Config{
		StorageMode:     "legacy_pg_primary",
		IngestQueueSize: 256,
		IngestWorkers:   4,
		BatchSize:       10,
		FlushInterval:   10 * time.Millisecond,
	}, pgStore, nil)
	ingLegacy.SetCache(cache)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ingLegacy.Start(ctx)
	defer func() { _ = ingLegacy.Shutdown(context.Background()) }()

	resLegacy, errLegacy := ingLegacy.Ingest(context.Background(), []model.TelemetryEvent{{
		DeviceID: "legacy-dev-1",
		Protocol: "http",
		Fields:   map[string]any{"temp": 27.1},
	}})
	if errLegacy == nil || !strings.Contains(errLegacy.Error(), "nil pgxpool") || resLegacy.Status != "error" {
		t.Fatalf("expected legacy_pg_primary to bypass Mode 0 fast-path and hit ProcessBatch(nil pool), got res=%+v err=%v", resLegacy, errLegacy)
	}
}

func TestIngester_MultiShardConcurrentAndDrain(t *testing.T) {
	cfg := &config.Config{
		StorageMode:     "legacy_pg_primary",
		IngestQueueSize: 1024,
		IngestWorkers:   4,
		BatchSize:       16,
		FlushInterval:   20 * time.Millisecond,
	}
	cache := store.NewCache(nil, time.Minute)
	pgStore := sink.NewPostgresStore(nil, nil, cache)
	ing := NewIngester(cfg, pgStore, nil)
	ing.SetCache(cache)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ing.Start(ctx)

	const totalRequests = 64
	var wg sync.WaitGroup
	errs := make(chan error, totalRequests)
	callerCtx, callerCancel := context.WithCancel(context.Background())

	for i := 0; i < totalRequests; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			devID := fmt.Sprintf("shard-dev-%d", idx%16)
			res, err := ing.Ingest(callerCtx, []model.TelemetryEvent{{
				DeviceID: devID,
				Protocol: "mqtt",
				Fields:   map[string]any{"idx": idx},
			}})
			// With nil pgxpool, ProcessBatch returns "nil pgxpool" cleanly; must NEVER be context.Canceled.
			if err == nil || !strings.Contains(err.Error(), "nil pgxpool") || res.Status != "error" {
				errs <- fmt.Errorf("unexpected result for idx=%d: res=%+v err=%v", idx, res, err)
			}
		}(i)
	}

	// Wait until all 64 requests have entered Ingest before triggering Shutdown + callerCancel.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ing.gatewayReceived.Load() == totalRequests {
			break
		}
		time.Sleep(time.Millisecond)
	}

	shutDone := make(chan error, 1)
	go func() {
		shutDone <- ing.Shutdown(context.Background())
	}()
	for time.Now().Before(deadline) {
		ing.mu.RLock()
		isClosed := ing.closed
		ing.mu.RUnlock()
		if isClosed {
			break
		}
		time.Sleep(time.Millisecond)
	}
	callerCancel()

	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := <-shutDone; err != nil {
		t.Fatalf("Shutdown err: %v", err)
	}
	stats := ing.Stats(context.Background())
	if stats.QueueDepth != 0 {
		t.Fatalf("expected all shards drained after Shutdown, got QueueDepth=%d", stats.QueueDepth)
	}
}

func TestIngester_StatsWithOutbox_ZeroDBQueries(t *testing.T) {
	cache := store.NewCache(nil, time.Minute)
	pgStore := sink.NewPostgresStore(nil, nil, cache)
	ing := NewIngester(&config.Config{
		StorageMode:     "decoupled",
		IngestQueueSize: 64,
		IngestWorkers:   2,
		BatchSize:       10,
		FlushInterval:   20 * time.Millisecond,
	}, pgStore, nil)
	ing.SetCache(cache)
	ing.SetOutboxCleanedFn(func() uint64 { return 17 })

	oldestCalls := 0
	countsCalls := 0
	ing.SetOldestPendingAgeFn(func(context.Context) float64 {
		oldestCalls++
		return 999
	})
	ing.SetOutboxCountsFn(func(context.Context) (model.OutboxCounts, error) {
		countsCalls++
		return model.OutboxCounts{Pending: 999}, nil
	})

	if _, err := ing.Ingest(context.Background(), []model.TelemetryEvent{{
		DeviceID: "d-swo-1",
		Protocol: "http",
		Fields:   map[string]any{"temp": 23.1},
	}}); err != nil {
		t.Fatalf("Ingest failed: %v", err)
	}

	supplied := model.OutboxCounts{
		Pending:    5,
		Processing: 2,
		Retrying:   1,
		Delivered:  99,
		DeadLetter: 3,
	}
	stats := ing.StatsWithOutbox(supplied, 18.75)

	if oldestCalls != 0 || countsCalls != 0 {
		t.Fatalf("StatsWithOutbox must NOT invoke DB outbox hooks, got oldestCalls=%d countsCalls=%d", oldestCalls, countsCalls)
	}
	if stats.GatewayReceived != 1 || stats.UnroutedEvents != 1 || stats.UnroutedDevices != 1 || stats.OutboxCleaned != 17 {
		t.Fatalf("unexpected pipeline/cache counters in StatsWithOutbox: %+v", stats)
	}
	if stats.OutboxPending != 5 || stats.OutboxProcessing != 2 || stats.OutboxRetrying != 1 ||
		stats.OutboxDelivered != 99 || stats.OutboxDeadLetter != 3 || stats.OldestPendingAgeSec != 18.75 {
		t.Fatalf("unexpected outbox fields in StatsWithOutbox: %+v", stats)
	}
}
