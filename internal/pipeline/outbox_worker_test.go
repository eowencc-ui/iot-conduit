package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"iot-hub/internal/model"
	"iot-hub/internal/sink"
)

func TestOutboxWorkerQueries_AlignWithMigration010Indexes(t *testing.T) {
	if !strings.Contains(outboxClaimQuery, "ORDER BY next_retry_at ASC, id ASC") {
		t.Fatalf("expected outboxClaimQuery to order by (next_retry_at ASC, id ASC) for idx_sys_outbox_claim_sched, got:\n%s", outboxClaimQuery)
	}
	if strings.Contains(outboxClaimQuery, "\n\t\t\tORDER BY id ASC") {
		t.Fatalf("outboxClaimQuery must not use unaligned ORDER BY id ASC:\n%s", outboxClaimQuery)
	}

	if !strings.Contains(outboxExpireQuery, "ORDER BY expire_at ASC, id ASC") {
		t.Fatalf("expected outboxExpireQuery to order by (expire_at ASC, id ASC) for idx_sys_outbox_expire_global, got:\n%s", outboxExpireQuery)
	}
	if strings.Contains(outboxExpireQuery, "\n\t\t\t\tORDER BY id ASC") {
		t.Fatalf("outboxExpireQuery must not use unaligned ORDER BY id ASC:\n%s", outboxExpireQuery)
	}
}

func TestOutboxDispatcher_DefaultsAndBackoff(t *testing.T) {
	d := NewOutboxDispatcher(nil, nil, 0, 0)
	if d.batchSize != 100 || d.pollInterval != 500*time.Millisecond {
		t.Fatalf("unexpected defaults: batchSize=%d pollInterval=%v", d.batchSize, d.pollInterval)
	}
	d.SetWorkersPerSink(0)
	if d.workersPerSink != 1 {
		t.Fatalf("expected workersPerSink clamped to 1, got %d", d.workersPerSink)
	}
	d.SetWorkersPerSink(99)
	if d.workersPerSink != 8 {
		t.Fatalf("expected workersPerSink clamped to 8, got %d", d.workersPerSink)
	}

	if got := outboxBackoff(1); got != 2*time.Second {
		t.Fatalf("expected outboxBackoff(1)=2s, got %v", got)
	}
	if got := outboxBackoff(20); got != 256*time.Second {
		t.Fatalf("expected outboxBackoff(20) capped at 256s (4m16s), got %v", got)
	}
}

func TestOutboxDispatcher_ReconcileWorkersDrainsWithoutMidflightCancel(t *testing.T) {
	d := NewOutboxDispatcher(nil, nil, 10, 5*time.Second)
	d.drainCtx, d.drainCancel = context.WithCancel(context.Background())
	defer func() {
		close(d.stopClaimCh)
		d.drainCancel()
		d.wg.Wait()
	}()

	d.SetWorkersPerSink(2)
	d.reconcileSinkWorkers(map[string]bool{"s1": true}, nil)

	var midflightCanceled atomic.Int32
	d.mu.Lock()
	grp := d.workers["s1"]
	if grp == nil || len(grp.entries) != 2 {
		d.mu.Unlock()
		t.Fatalf("expected 2 worker entries for s1, got %+v", grp)
	}
	oldEntries := append([]*sinkWorkerEntry(nil), grp.entries...)
	for _, entry := range oldEntries {
		origCancel := entry.cancel
		entry.cancel = func() {
			midflightCanceled.Add(1)
			origCancel()
		}
	}
	d.mu.Unlock()

	// Replace worker group by changing workersPerSink from 2 to 1.
	d.SetWorkersPerSink(1)
	d.reconcileSinkWorkers(map[string]bool{"s1": true}, nil)

	if got := midflightCanceled.Load(); got != 0 {
		t.Fatalf("expected 0 mid-flight context cancellations during graceful stopCh drain, got %d", got)
	}
	for _, entry := range oldEntries {
		select {
		case <-entry.done:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for replaced worker goroutine to exit")
		}
	}

	d.mu.Lock()
	newGrp := d.workers["s1"]
	d.mu.Unlock()
	if newGrp == nil || len(newGrp.entries) != 1 {
		t.Fatalf("expected 1 replacement worker entry for s1, got %+v", newGrp)
	}
}

func TestOutboxDispatcher_StopAndWaitSinkWorkersDrainsInFlight(t *testing.T) {
	d := NewOutboxDispatcher(nil, nil, 10, 5*time.Second)
	doneCh := make(chan struct{})
	stopCh := make(chan struct{})
	d.mu.Lock()
	d.workers["s-busy"] = &sinkWorkerGroup{
		stopCh: stopCh,
		entries: []*sinkWorkerEntry{
			{stopCh: stopCh, done: doneCh},
		},
	}
	d.mu.Unlock()

	waitFinished := make(chan struct{})
	go func() {
		d.stopAndWaitSinkWorkers([]string{"s-busy"})
		close(waitFinished)
	}()

	select {
	case <-stopCh:
	case <-time.After(time.Second):
		t.Fatal("expected stopCh closed by stopAndWaitSinkWorkers")
	}
	select {
	case <-waitFinished:
		t.Fatal("stopAndWaitSinkWorkers must block until worker done closes")
	case <-time.After(30 * time.Millisecond):
	}

	close(doneCh)
	select {
	case <-waitFinished:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for stopAndWaitSinkWorkers after worker exited")
	}
}

func TestOutboxDecodeTelemetryPayload_PreservesInt64Precision(t *testing.T) {
	t.Setenv("IOT_ALLOW_LOOPBACK_SINKS", "true")

	rawPayload := []byte(`{"dedup_key":"dk-i64","device_id":"dev-i64","product_id":"p1","fields":{"meter_ticks":9007199254740993,"nested":{"counter":9007199254740995},"temp":23.5}}`)
	var ev model.TelemetryEvent
	if err := decodeOutboxTelemetryPayload(rawPayload, &ev); err != nil {
		t.Fatalf("decodeOutboxTelemetryPayload failed: %v", err)
	}
	v, ok := ev.Fields["meter_ticks"].(int64)
	if !ok || v != 9007199254740993 {
		t.Fatalf("expected int64(9007199254740993), got %T(%v)", ev.Fields["meter_ticks"], ev.Fields["meter_ticks"])
	}
	nested, ok := ev.Fields["nested"].(map[string]any)
	if !ok {
		t.Fatalf("expected nested map, got %T", ev.Fields["nested"])
	}
	nv, ok := nested["counter"].(int64)
	if !ok || nv != 9007199254740995 {
		t.Fatalf("expected nested int64(9007199254740995), got %T(%v)", nested["counter"], nested["counter"])
	}

	var mu sync.Mutex
	var gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotBody = string(b)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	wh, err := sink.NewWebhookSink("wh-i64", "webhook", map[string]any{"url": srv.URL})
	if err != nil {
		t.Fatalf("NewWebhookSink: %v", err)
	}
	defer wh.Close()

	if err := wh.WriteBatch(context.Background(), []model.TelemetryEvent{ev}); err != nil {
		t.Fatalf("WebhookSink.WriteBatch: %v", err)
	}

	mu.Lock()
	body := gotBody
	mu.Unlock()
	if !strings.Contains(body, `"meter_ticks":9007199254740993`) {
		t.Fatalf("expected exact int64 9007199254740993 in webhook payload, got %s", body)
	}
	if strings.Contains(body, `9007199254740992`) {
		t.Fatalf("int64 precision lost to float64 rounding in webhook payload: %s", body)
	}
	var roundTrip map[string]any
	dec := json.NewDecoder(strings.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&roundTrip); err != nil {
		t.Fatalf("decode webhook body: %v", err)
	}
}

func TestOutboxDispatcher_HandleBatchFailureDeadLetterMetric(t *testing.T) {
	d := NewOutboxDispatcher(nil, nil, 10, 50*time.Millisecond)
	now := time.Now().UTC()

	claimed := []claimedOutboxRow{
		{id: 1, sinkID: "s1", retryCount: 4, maxRetries: 5, expireAt: now.Add(time.Hour)},
		{id: 2, sinkID: "s1", retryCount: 4, maxRetries: 5, expireAt: now.Add(time.Hour)},
	}

	var backlogDelta atomic.Int64
	d.SetOnBacklogChanged(func(_ string, delta int64) {
		backlogDelta.Add(delta)
	})

	// 1. DB UPDATE fails -> st.DeadLettered must NOT increment.
	d.execSQLFn = func(_ context.Context, _ string, _ ...any) error {
		return errors.New("db unavailable")
	}
	d.handleBatchFailure("s1", "http", claimed, "sink timeout", 12.5)
	stats := d.Stats()
	if len(stats) != 1 || stats[0].FailedAttempts != 1 || stats[0].DeadLettered != 0 {
		t.Fatalf("expected FailedAttempts=1 DeadLettered=0 when DB update fails, got %+v", stats)
	}
	if backlogDelta.Load() != 0 {
		t.Fatalf("expected 0 backlog delta when DB update fails, got %d", backlogDelta.Load())
	}

	// 2. DB UPDATE succeeds -> st.DeadLettered increments by 2.
	d.execSQLFn = func(_ context.Context, _ string, _ ...any) error {
		return nil
	}
	d.handleBatchFailure("s1", "http", claimed, "sink timeout", 8.0)
	stats = d.Stats()
	if len(stats) != 1 || stats[0].FailedAttempts != 2 || stats[0].DeadLettered != 2 {
		t.Fatalf("expected FailedAttempts=2 DeadLettered=2 when DB update succeeds, got %+v", stats)
	}
	if backlogDelta.Load() != -2 {
		t.Fatalf("expected backlog delta -2 after successful dead_letter update, got %d", backlogDelta.Load())
	}
}

type stubNoTimeoutSink struct{}

func (stubNoTimeoutSink) ID() string                                          { return "no-timeout" }
func (stubNoTimeoutSink) Type() string                                        { return "stub" }
func (stubNoTimeoutSink) WriteBatch(context.Context, []model.TelemetryEvent) error { return nil }
func (stubNoTimeoutSink) Ping(context.Context) error                          { return nil }
func (stubNoTimeoutSink) Close() error                                        { return nil }

func TestOutboxWriteTimeout_HonorsTimeoutProviderAndClampsAt20s(t *testing.T) {
	whShort, err := sink.NewWebhookSink("wh-3s", "webhook", map[string]any{
		"url":             "https://example.com/hook",
		"timeout_seconds": 3,
	})
	if err != nil {
		t.Fatalf("NewWebhookSink short: %v", err)
	}
	defer whShort.Close()
	if got := outboxWriteTimeout(whShort); got != 3*time.Second {
		t.Fatalf("expected 3s timeout from TimeoutProvider, got %v", got)
	}

	whLong, err := sink.NewWebhookSink("wh-60s", "webhook", map[string]any{
		"url":             "https://example.com/hook",
		"timeout_seconds": 60,
	})
	if err != nil {
		t.Fatalf("NewWebhookSink long: %v", err)
	}
	defer whLong.Close()
	if got := outboxWriteTimeout(whLong); got != 20*time.Second {
		t.Fatalf("expected 20s clamped timeout for 60s sink, got %v", got)
	}

	mySk, err := sink.NewMySQLCompatSink("my-5s", "mysql_compat", map[string]any{
		"host":            "127.0.0.1",
		"user":            "u",
		"database":        "db",
		"timeout_seconds": 5,
	})
	if err != nil {
		t.Fatalf("NewMySQLCompatSink: %v", err)
	}
	defer mySk.Close()
	if got := outboxWriteTimeout(mySk); got != 5*time.Second {
		t.Fatalf("expected 5s timeout from MySQLCompatSink, got %v", got)
	}

	if got := outboxWriteTimeout(stubNoTimeoutSink{}); got != 20*time.Second {
		t.Fatalf("expected default 20s fallback when sink omits TimeoutProvider, got %v", got)
	}
}
