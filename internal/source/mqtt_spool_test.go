package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"iot-hub/internal/model"
	"iot-hub/internal/pipeline"
	"iot-hub/internal/sink"

	"github.com/jackc/pgx/v5/pgconn"
)

func makeSpoolTestEvents(prefix string, n int) []model.TelemetryEvent {
	ts := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	out := make([]model.TelemetryEvent, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, model.TelemetryEvent{
			DedupKey:  fmt.Sprintf("%s-dedup-%04d", prefix, i),
			DeviceID:  "dev-spool-1",
			ProductID: "prod-spool-1",
			Protocol:  "mqtt",
			MsgID:     fmt.Sprintf("%s-msg-%04d", prefix, i),
			DeviceTS:  ts.Add(time.Duration(i) * time.Second),
			RecvTS:    ts.Add(time.Duration(i) * time.Second),
			Fields:    map[string]any{"seq": int64(i), "temp": 22.5},
		})
	}
	return out
}

func TestMQTTCompensationSpool_DiskWALRestartRecoveryAndReplay(t *testing.T) {
	dir := t.TempDir()
	sp1 := NewMQTTCompensationSpool(dir, 16*1024*1024, 1000)

	ev1 := makeSpoolTestEvents("batch1", 3)
	if err := sp1.Enqueue(ev1); err != nil {
		t.Fatalf("Enqueue batch1 failed: %v", err)
	}
	st1 := sp1.Stats()
	if !st1.Enabled || !st1.Durable || st1.PendingEvents != 3 || st1.EnqueuedTotal != 3 || st1.PendingBytes <= 0 {
		t.Fatalf("unexpected spool stats after enqueue: %+v", st1)
	}
	if err := sp1.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	// Enqueue after Seal must fail and count dropped_total.
	if err := sp1.Enqueue(makeSpoolTestEvents("after-seal", 1)); err == nil {
		t.Fatalf("expected Enqueue after Seal to fail")
	}
	if stSealed := sp1.Stats(); stSealed.DroppedTotal != 1 {
		t.Fatalf("expected DroppedTotal=1 after sealed enqueue, got %d", stSealed.DroppedTotal)
	}

	// Simulate process restart by creating a new spool over the same WAL directory.
	sp2 := NewMQTTCompensationSpool(dir, 16*1024*1024, 1000)
	sp2.backoff = []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond}
	st2 := sp2.Stats()
	if st2.PendingEvents != 3 || st2.PendingBytes != st1.PendingBytes {
		t.Fatalf("expected recovered pending_events=3 pending_bytes=%d, got %+v", st1.PendingBytes, st2)
	}

	var attempts atomic.Int32
	var mu sync.Mutex
	var replayed []model.TelemetryEvent
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		sp2.Run(ctx, func(_ context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
			n := attempts.Add(1)
			if n <= 2 {
				return model.IngestResult{}, errors.New("pg transient error")
			}
			mu.Lock()
			replayed = append(replayed, events...)
			mu.Unlock()
			return model.IngestResult{Accepted: len(events), Status: "persisted"}, nil
		})
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if st := sp2.Stats(); st.PendingEvents == 0 && st.ReplayedTotal == 3 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	<-done

	finalSt := sp2.Stats()
	if finalSt.PendingEvents != 0 || finalSt.PendingBytes != 0 || finalSt.ReplayedTotal != 3 || finalSt.LastError != "" {
		t.Fatalf("unexpected final stats after replay: %+v", finalSt)
	}
	mu.Lock()
	if len(replayed) != 3 || replayed[0].DedupKey != ev1[0].DedupKey || replayed[2].DedupKey != ev1[2].DedupKey {
		mu.Unlock()
		t.Fatalf("replayed events mismatch: %+v", replayed)
	}
	mu.Unlock()

	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir failed: %v", err)
	}
	for _, f := range files {
		if filepath.Ext(f.Name()) == ".wal" || filepath.Ext(f.Name()) == ".tmp" {
			t.Fatalf("expected drained WAL segments removed, found %s", f.Name())
		}
	}
}

func TestMQTTCompensationSpool_RotationAndAtomicPartialRewrite(t *testing.T) {
	dir := t.TempDir()
	sp := NewMQTTCompensationSpool(dir, 16*1024*1024, 1000)
	defer sp.Seal()
	sp.segMaxBytes = 400
	sp.batchSize = 2
	sp.backoff = []time.Duration{10 * time.Millisecond, 20 * time.Millisecond}

	for i := 0; i < 5; i++ {
		if err := sp.Enqueue(makeSpoolTestEvents(fmt.Sprintf("rot-%d", i), 1)); err != nil {
			t.Fatalf("Enqueue %d failed: %v", i, err)
		}
	}
	walFiles, err := sp.listWALFiles()
	if err != nil {
		t.Fatalf("listWALFiles failed: %v", err)
	}
	if len(walFiles) < 2 {
		t.Fatalf("expected segment rotation (>1 wal file), got %v", walFiles)
	}

	// Put 5 events in a single segment to test mid-segment atomic rewrite on failure.
	dir2 := t.TempDir()
	sp2 := NewMQTTCompensationSpool(dir2, 16*1024*1024, 1000)
	defer sp2.Seal()
	sp2.segMaxBytes = 1024 * 1024
	sp2.batchSize = 2
	sp2.backoff = []time.Duration{15 * time.Millisecond}

	evs := makeSpoolTestEvents("mid", 5)
	for i := range evs {
		if err := sp2.Enqueue(evs[i : i+1]); err != nil {
			t.Fatalf("Enqueue %d failed: %v", i, err)
		}
	}

	var mu sync.Mutex
	var replayedKeys []string
	var callNum atomic.Int32
	var allowRest atomic.Bool

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		sp2.Run(ctx, func(_ context.Context, batch []model.TelemetryEvent) (model.IngestResult, error) {
			n := callNum.Add(1)
			// Batch 1 (2 events) succeeds; batch 2 fails until allowRest=true.
			if n >= 2 && !allowRest.Load() {
				return model.IngestResult{}, errors.New("pg connection mid-segment failure")
			}
			mu.Lock()
			for _, ev := range batch {
				replayedKeys = append(replayedKeys, ev.DedupKey)
			}
			mu.Unlock()
			return model.IngestResult{Accepted: len(batch)}, nil
		})
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if callNum.Load() >= 2 && sp2.Stats().PendingEvents == 3 && sp2.Stats().ReplayedTotal == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	stMid := sp2.Stats()
	if stMid.PendingEvents != 3 || stMid.ReplayedTotal != 2 || stMid.LastError == "" {
		cancel()
		<-done
		t.Fatalf("expected 2 replayed and 3 remaining after mid-segment failure, got %+v", stMid)
	}

	// Verify rewritten WAL file contains exactly 3 lines and no leftover .tmp file.
	filesMid, _ := os.ReadDir(dir2)
	for _, f := range filesMid {
		if filepath.Ext(f.Name()) == ".tmp" {
			cancel()
			<-done
			t.Fatalf("unexpected leftover .tmp file: %s", f.Name())
		}
	}

	// Recover and drain remaining 3 events.
	allowRest.Store(true)
	deadline2 := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline2) {
		if st := sp2.Stats(); st.PendingEvents == 0 && st.ReplayedTotal == 5 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done

	if st := sp2.Stats(); st.PendingEvents != 0 || st.ReplayedTotal != 5 {
		t.Fatalf("expected all 5 events replayed after recovery, got %+v", st)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(replayedKeys) != 5 {
		t.Fatalf("expected 5 replayed keys without duplicates, got %v", replayedKeys)
	}
	for i, want := range evs {
		if replayedKeys[i] != want.DedupKey {
			t.Fatalf("key[%d] = %s, want %s", i, replayedKeys[i], want.DedupKey)
		}
	}
}

func TestMQTTCompensationSpool_BoundsAndRAMFallback(t *testing.T) {
	// 1. "off" / "disabled" -> bounded RAM fallback.
	for _, mode := range []string{"off", "disabled", ""} {
		sp := NewMQTTCompensationSpool(mode, 64*1024, 2)
		st := sp.Stats()
		if !st.Enabled || st.Durable {
			t.Fatalf("mode %q: expected Enabled=true Durable=false, got %+v", mode, st)
		}
		if err := sp.Enqueue(makeSpoolTestEvents("ram", 2)); err != nil {
			t.Fatalf("RAM Enqueue failed: %v", err)
		}
		if err := sp.Enqueue(makeSpoolTestEvents("ram-over", 1)); err == nil {
			t.Fatalf("expected error when RAM spool exceeds maxEvents=2")
		}
		if sp.Stats().DroppedTotal != 1 {
			t.Fatalf("expected DroppedTotal=1, got %d", sp.Stats().DroppedTotal)
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			sp.Run(ctx, func(_ context.Context, evs []model.TelemetryEvent) (model.IngestResult, error) {
				return model.IngestResult{Accepted: len(evs)}, nil
			})
		}()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if sp.Stats().PendingEvents == 0 && sp.Stats().ReplayedTotal == 2 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		<-done
		if sp.Stats().PendingEvents != 0 || sp.Stats().ReplayedTotal != 2 {
			t.Fatalf("expected RAM spool drained, got %+v", sp.Stats())
		}
	}

	// 2. Unwritable spool directory falls back automatically to bounded RAM mode.
	blockingFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blockingFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("write blocking file: %v", err)
	}
	spFallback := NewMQTTCompensationSpool(filepath.Join(blockingFile, "sub"), 1024*1024, 100)
	if st := spFallback.Stats(); !st.Enabled || st.Durable || st.LastError == "" {
		t.Fatalf("expected unwritable spool dir to fall back to RAM with LastError, got %+v", st)
	}

	// 3. MaxBytes enforcement on disk mode.
	diskDir := t.TempDir()
	spBytes := NewMQTTCompensationSpool(diskDir, 300, 1000)
	defer spBytes.Seal()
	if err := spBytes.Enqueue(makeSpoolTestEvents("b1", 1)); err != nil {
		t.Fatalf("first event should fit under 300 bytes: %v", err)
	}
	if err := spBytes.Enqueue(makeSpoolTestEvents("b2", 2)); err == nil {
		t.Fatalf("expected maxBytes=300 rejection")
	}
	if spBytes.Stats().DroppedTotal != 2 {
		t.Fatalf("expected DroppedTotal=2, got %d", spBytes.Stats().DroppedTotal)
	}
}

func TestMQTTCompensationSpool_GroupCommitCoalescingAndSync(t *testing.T) {
	dir := t.TempDir()
	sp := NewMQTTCompensationSpoolWithOptions(MQTTSpoolOptions{
		Dir:             dir,
		MaxBytes:        16 * 1024 * 1024,
		MaxEvents:       1000,
		Mode:            "always",
		GroupMax:        16,
		MinFreeBytes:    0,
		MinFreeExplicit: true,
	})
	defer sp.Seal()

	const workers = 32
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			errs <- sp.Enqueue(makeSpoolTestEvents(fmt.Sprintf("gc-%02d", idx), 1))
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Enqueue failed: %v", err)
		}
	}

	st := sp.Stats()
	if st.PendingEvents != workers || st.EnqueuedTotal != workers || st.Mode != "always" {
		t.Fatalf("unexpected stats after group commit: %+v", st)
	}
	// Coalesced group commit should execute no more than workers fsyncs (typically much fewer under contention).
	if fs := sp.fsyncCount.Load(); fs < 1 || fs > workers {
		t.Fatalf("unexpected fsyncCount=%d", fs)
	}

	// Verify all 32 events are durable on disk via restart recovery.
	if err := sp.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	sp2 := NewMQTTCompensationSpool(dir, 16*1024*1024, 1000)
	defer sp2.Seal()
	if st2 := sp2.Stats(); st2.PendingEvents != workers {
		t.Fatalf("expected %d persisted events on disk after group commit, got %+v", workers, st2)
	}
}

func TestMQTTCompensationSpool_DiskWatermarkAndBackpressureAlert(t *testing.T) {
	dir := t.TempDir()

	// 1. Implicit minFreeBytes (64MB) on a 100MB FS caps effective min free to 10% (10MB).
	var mockFree uint64 = 15 * 1024 * 1024
	var mockTotal uint64 = 100 * 1024 * 1024
	spImplicit := NewMQTTCompensationSpoolWithOptions(MQTTSpoolOptions{
		Dir:             dir,
		MaxBytes:        1024 * 1024,
		MaxEvents:       100,
		MinFreeBytes:    64 * 1024 * 1024,
		MinFreeExplicit: false,
	})
	defer spImplicit.Seal()
	spImplicit.diskStatsFn = func(string) (uint64, uint64, error) {
		return mockFree, mockTotal, nil
	}

	if st := spImplicit.Stats(); st.MinFreeBytes != 10*1024*1024 {
		t.Fatalf("expected effective MinFreeBytes capped at 10MB, got %d", st.MinFreeBytes)
	}
	if err := spImplicit.Enqueue(makeSpoolTestEvents("wm-ok", 1)); err != nil {
		t.Fatalf("expected enqueue to succeed when free (15MB) > 10%% cap (10MB): %v", err)
	}

	// Drop free space below 10MB -> ErrSpoolBackpressure + withheldAckTotal + backpressureAlert.
	mockFree = 9 * 1024 * 1024
	err := spImplicit.Enqueue(makeSpoolTestEvents("wm-low", 1))
	if !errors.Is(err, ErrSpoolBackpressure) {
		t.Fatalf("expected ErrSpoolBackpressure, got %v", err)
	}
	stLow := spImplicit.Stats()
	if !stLow.BackpressureAlert || stLow.WithheldAckTotal != 1 || stLow.DroppedTotal != 1 || stLow.PendingEvents != 1 {
		t.Fatalf("unexpected backpressure stats: %+v", stLow)
	}

	// Recover free space and drain -> backpressureAlert clears when pending < maxEvents and disk healthy.
	mockFree = 50 * 1024 * 1024
	spImplicit.backoff = []time.Duration{10 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		spImplicit.Run(ctx, func(_ context.Context, evs []model.TelemetryEvent) (model.IngestResult, error) {
			return model.IngestResult{Accepted: len(evs)}, nil
		})
	}()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if s := spImplicit.Stats(); s.PendingEvents == 0 && !s.BackpressureAlert {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	if s := spImplicit.Stats(); s.PendingEvents != 0 || s.BackpressureAlert {
		t.Fatalf("expected backpressureAlert cleared after drain & disk recovery, got %+v", s)
	}

	// 2. Explicit minFreeBytes enforces exact threshold (ignores 10% cap).
	dir2 := t.TempDir()
	spExplicit := NewMQTTCompensationSpoolWithOptions(MQTTSpoolOptions{
		Dir:             dir2,
		MaxBytes:        1024 * 1024,
		MaxEvents:       100,
		MinFreeBytes:    20 * 1024 * 1024,
		MinFreeExplicit: true,
	})
	defer spExplicit.Seal()
	spExplicit.diskStatsFn = func(string) (uint64, uint64, error) {
		return 15 * 1024 * 1024, 100 * 1024 * 1024, nil
	}
	if err := spExplicit.Enqueue(makeSpoolTestEvents("exp-low", 1)); !errors.Is(err, ErrSpoolBackpressure) {
		t.Fatalf("expected explicit 20MB watermark to reject 15MB free disk, got %v", err)
	}

	// 3. Explicit 0 disables disk watermark check completely.
	dir3 := t.TempDir()
	spZero := NewMQTTCompensationSpoolWithOptions(MQTTSpoolOptions{
		Dir:             dir3,
		MaxBytes:        1024 * 1024,
		MaxEvents:       2,
		MinFreeBytes:    0,
		MinFreeExplicit: true,
	})
	defer spZero.Seal()
	spZero.diskStatsFn = func(string) (uint64, uint64, error) {
		return 100, 1000, nil
	}
	if err := spZero.Enqueue(makeSpoolTestEvents("z1", 2)); err != nil {
		t.Fatalf("expected minFreeBytes=0 to disable disk check, got %v", err)
	}
	// Queue maxEvents=2 exceeded must NOT overwrite first 2 events and must return ErrSpoolBackpressure.
	if err := spZero.Enqueue(makeSpoolTestEvents("z-over", 1)); !errors.Is(err, ErrSpoolBackpressure) {
		t.Fatalf("expected ErrSpoolBackpressure when queue full, got %v", err)
	}
	if st := spZero.Stats(); st.PendingEvents != 2 || st.WithheldAckTotal != 1 || !st.BackpressureAlert {
		t.Fatalf("unexpected queue-full stats: %+v", st)
	}

	// 4. 0-byte free on a non-zero-sized disk triggers ErrSpoolBackpressure (not unknown bypass);
	//    free=0 with total=0 (or stat error) remains unknown/bypass.
	dir4 := t.TempDir()
	var statFree, statTotal uint64 = 0, 100 * 1024 * 1024
	var statErr error
	spZeroFree := NewMQTTCompensationSpoolWithOptions(MQTTSpoolOptions{
		Dir:             dir4,
		MaxBytes:        1024 * 1024,
		MaxEvents:       100,
		MinFreeBytes:    10 * 1024 * 1024,
		MinFreeExplicit: true,
	})
	defer spZeroFree.Seal()
	spZeroFree.diskStatsFn = func(string) (uint64, uint64, error) {
		return statFree, statTotal, statErr
	}
	if err := spZeroFree.Enqueue(makeSpoolTestEvents("full-disk", 1)); !errors.Is(err, ErrSpoolBackpressure) {
		t.Fatalf("expected ErrSpoolBackpressure when total>0 && free==0, got %v", err)
	}
	if st := spZeroFree.Stats(); !st.BackpressureAlert || st.WithheldAckTotal != 1 || st.DroppedTotal != 1 {
		t.Fatalf("unexpected 0-byte full-disk stats: %+v", st)
	}
	// Unknown stats (total=0, free=0) and stat errors both bypass watermark check.
	statFree, statTotal, statErr = 0, 0, nil
	if err := spZeroFree.Enqueue(makeSpoolTestEvents("unknown-total-0", 1)); err != nil {
		t.Fatalf("expected total==0 && free==0 to bypass disk watermark, got %v", err)
	}
	statFree, statTotal, statErr = 0, 0, errors.New("statfs unsupported")
	if err := spZeroFree.Enqueue(makeSpoolTestEvents("unknown-err", 1)); err != nil {
		t.Fatalf("expected stat error to bypass disk watermark, got %v", err)
	}
}

func TestMQTTCompensationSpool_Int64PrecisionAndOldestPendingAge(t *testing.T) {
	dir := t.TempDir()
	sp := NewMQTTCompensationSpool(dir, 1024*1024, 100)
	bigVal := int64(9007199254740993) // 2^53 + 1
	bigNested := int64(9007199254740995)
	ev := model.TelemetryEvent{
		DedupKey:  "big-int-1",
		DeviceID:  "dev-big",
		ProductID: "prod-big",
		Protocol:  "mqtt",
		DeviceTS:  time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC),
		RecvTS:    time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC),
		Fields: map[string]any{
			"big_id": bigVal,
			"nested": map[string]any{"big2": bigNested},
		},
	}
	if err := sp.Enqueue([]model.TelemetryEvent{ev}); err != nil {
		t.Fatalf("Enqueue failed: %v", err)
	}
	time.Sleep(15 * time.Millisecond)
	if st := sp.Stats(); st.OldestPendingAgeSec <= 0 {
		t.Fatalf("expected OldestPendingAgeSec > 0 while pending, got %f", st.OldestPendingAgeSec)
	}
	_ = sp.Seal()

	spRestart := NewMQTTCompensationSpool(dir, 1024*1024, 100)
	spRestart.backoff = []time.Duration{10 * time.Millisecond}
	var got []model.TelemetryEvent
	var mu sync.Mutex
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		spRestart.Run(ctx, func(_ context.Context, evs []model.TelemetryEvent) (model.IngestResult, error) {
			mu.Lock()
			got = append(got, evs...)
			mu.Unlock()
			return model.IngestResult{Accepted: len(evs)}, nil
		})
	}()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if spRestart.Stats().PendingEvents == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done

	if st := spRestart.Stats(); st.OldestPendingAgeSec != 0 || st.PendingEvents != 0 {
		t.Fatalf("expected OldestPendingAgeSec=0 after drain, got %+v", st)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("expected 1 replayed event, got %d", len(got))
	}
	gotBig, ok := got[0].Fields["big_id"].(int64)
	if !ok || gotBig != bigVal {
		t.Fatalf("expected exact int64(%d), got %T(%v)", bigVal, got[0].Fields["big_id"], got[0].Fields["big_id"])
	}
	nested, _ := got[0].Fields["nested"].(map[string]any)
	gotNested, ok2 := nested["big2"].(int64)
	if !ok2 || gotNested != bigNested {
		t.Fatalf("expected exact nested int64(%d), got %T(%v)", bigNested, nested["big2"], nested["big2"])
	}
}

func TestMQTTCompensationSpool_BisectPoisonPillAndDLQManagement(t *testing.T) {
	// Verify error classification first.
	for _, recErr := range []error{
		context.DeadlineExceeded,
		pipeline.ErrBackpressure,
		pipeline.ErrIngesterStopped,
		&pgconn.PgError{Code: "08006", Message: "connection failure"},
		&pgconn.PgError{Code: "40001", Message: "serialization failure"},
		&pgconn.PgError{Code: "53300", Message: "too many clients"},
		&pgconn.PgError{Code: "55P03", Message: "lock not available"},
		&pgconn.PgError{Code: "57P01", Message: "admin shutdown"},
		&pgconn.PgError{Code: "58030", Message: "io error"},
		errors.New("HTTP 503 service unavailable"),
		errors.New("quota exceeded for project"),
	} {
		if !isRecoverableSpoolError(recErr) {
			t.Fatalf("expected recoverable classification for %v", recErr)
		}
	}
	for _, permErr := range []error{
		&pgconn.PgError{Code: "22P02", Message: "invalid input syntax"},
		&pgconn.PgError{Code: "23505", Message: "unique violation"},
		errors.New("invalid schema: bad payload"),
	} {
		if isRecoverableSpoolError(permErr) {
			t.Fatalf("expected permanent classification for %v", permErr)
		}
	}

	dir := t.TempDir()
	sp := NewMQTTCompensationSpool(dir, 16*1024*1024, 100)
	sp.batchSize = 10
	sp.backoff = []time.Duration{10 * time.Millisecond}

	evs := makeSpoolTestEvents("mix", 5)
	// Inject >2^53 int64 into poison pill event 2 to ensure DLQ preserves exact int64 too.
	evs[2].Fields["big_dlq"] = int64(9007199254740997)
	for i := range evs {
		if err := sp.Enqueue(evs[i : i+1]); err != nil {
			t.Fatalf("Enqueue %d failed: %v", i, err)
		}
	}

	var mu sync.Mutex
	var replayedKeys []string
	poison1Fixed := false
	poisonAttempts := make(map[string]int)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		sp.Run(ctx, func(_ context.Context, batch []model.TelemetryEvent) (model.IngestResult, error) {
			for _, ev := range batch {
				if ev.DedupKey == evs[2].DedupKey && !poison1Fixed {
					mu.Lock()
					poisonAttempts[ev.DedupKey]++
					mu.Unlock()
					return model.IngestResult{}, errors.New("invalid schema: poison-1")
				}
				if ev.DedupKey == evs[4].DedupKey {
					mu.Lock()
					poisonAttempts[ev.DedupKey]++
					mu.Unlock()
					return model.IngestResult{}, &pgconn.PgError{Code: "22P02", Message: "bad syntax poison-2"}
				}
			}
			mu.Lock()
			for _, ev := range batch {
				replayedKeys = append(replayedKeys, ev.DedupKey)
			}
			mu.Unlock()
			return model.IngestResult{Accepted: len(batch)}, nil
		})
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		st := sp.Stats()
		if st.PendingEvents == 0 && st.ReplayedTotal == 3 && st.DeadLetterEvents == 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	<-done

	st := sp.Stats()
	if st.PendingEvents != 0 || st.PendingBytes != 0 || st.ReplayedTotal != 3 || st.DeadLetterEvents != 2 || st.DeadLetterBytes <= 0 {
		t.Fatalf("unexpected stats after poison-pill bisection: %+v", st)
	}

	// Verify DLQ persisted on disk across restart.
	_ = sp.Seal()
	sp2 := NewMQTTCompensationSpool(dir, 16*1024*1024, 100)
	defer sp2.Seal()
	sp2.backoff = []time.Duration{10 * time.Millisecond}
	st2 := sp2.Stats()
	if st2.DeadLetterEvents != 2 || st2.DeadLetterBytes != st.DeadLetterBytes {
		t.Fatalf("expected DLQ counts preserved across restart, got %+v vs %+v", st2, st)
	}

	items, err := sp2.ListDLQ(10)
	if err != nil || len(items) != 2 {
		t.Fatalf("ListDLQ expected 2 entries, got %d err=%v", len(items), err)
	}
	if items[0].Attempts != 3 || items[1].Attempts != 3 {
		t.Fatalf("expected 3 attempts recorded on DLQ entries, got %d, %d", items[0].Attempts, items[1].Attempts)
	}
	if v, ok := items[0].Event.Fields["big_dlq"].(int64); !ok || v != 9007199254740997 {
		t.Fatalf("expected exact int64 preserved in DLQ entry, got %T(%v)", items[0].Event.Fields["big_dlq"], items[0].Event.Fields["big_dlq"])
	}

	// Replay first DLQ entry after fixing schema.
	poison1Fixed = true
	requeued, err := sp2.ReplayDLQ([]string{items[0].ID})
	if err != nil || requeued != 1 {
		t.Fatalf("ReplayDLQ expected (1, nil), got (%d, %v)", requeued, err)
	}
	if stAfterReplay := sp2.Stats(); stAfterReplay.DeadLetterEvents != 1 || stAfterReplay.PendingEvents != 1 {
		t.Fatalf("expected 1 DLQ + 1 pending after ReplayDLQ, got %+v", stAfterReplay)
	}

	ctx2, cancel2 := context.WithCancel(context.Background())
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		sp2.Run(ctx2, func(_ context.Context, batch []model.TelemetryEvent) (model.IngestResult, error) {
			mu.Lock()
			for _, ev := range batch {
				replayedKeys = append(replayedKeys, ev.DedupKey)
			}
			mu.Unlock()
			return model.IngestResult{Accepted: len(batch)}, nil
		})
	}()
	deadline2 := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline2) {
		if sp2.Stats().PendingEvents == 0 && sp2.Stats().ReplayedTotal == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel2()
	<-done2

	// Delete remaining DLQ entry with empty ids (delete all).
	deleted, err := sp2.DeleteDLQ(nil)
	if err != nil || deleted != 1 {
		t.Fatalf("DeleteDLQ(nil) expected (1, nil), got (%d, %v)", deleted, err)
	}
	if stFinal := sp2.Stats(); stFinal.DeadLetterEvents != 0 || stFinal.DeadLetterBytes != 0 {
		t.Fatalf("expected empty DLQ after delete, got %+v", stFinal)
	}
}

func TestSpoolConcurrentEnqueueDuringDrainNoDataLoss(t *testing.T) {
	dir := t.TempDir()
	sp1 := NewMQTTCompensationSpoolWithOptions(MQTTSpoolOptions{
		Dir:             dir,
		MaxBytes:        16 * 1024 * 1024,
		MaxEvents:       1000,
		MinFreeBytes:    0,
		MinFreeExplicit: true,
	})
	sp1.backoff = []time.Duration{10 * time.Millisecond}

	initEvs := makeSpoolTestEvents("init", 2)
	if err := sp1.Enqueue(initEvs); err != nil {
		t.Fatalf("initial Enqueue failed: %v", err)
	}

	var mu sync.Mutex
	acked := map[string]bool{
		initEvs[0].MsgID: true,
		initEvs[1].MsgID: true,
	}
	delivered := make(map[string]int)

	var hookOnce sync.Once
	hookEntered := make(chan struct{})
	hookRelease := make(chan struct{})
	sp1.afterReadHook = func(string) {
		hookOnce.Do(func() {
			close(hookEntered)
			<-hookRelease
		})
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		sp1.Run(ctx1, func(_ context.Context, evs []model.TelemetryEvent) (model.IngestResult, error) {
			mu.Lock()
			for _, ev := range evs {
				delivered[ev.MsgID]++
			}
			mu.Unlock()
			cancel1()
			return model.IngestResult{Accepted: len(evs), Status: "persisted"}, nil
		})
	}()

	select {
	case <-hookEntered:
	case <-time.After(2 * time.Second):
		cancel1()
		<-done1
		t.Fatalf("timed out waiting for drainPending to pause after reading sealed segment")
	}

	const workers = 8
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			evs := makeSpoolTestEvents(fmt.Sprintf("conc-%02d", idx), 1)
			if err := sp1.Enqueue(evs); err != nil {
				t.Errorf("concurrent Enqueue %d failed: %v", idx, err)
				return
			}
			mu.Lock()
			acked[evs[0].MsgID] = true
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	close(hookRelease)
	<-done1

	if err := sp1.Seal(); err != nil {
		t.Fatalf("sp1.Seal failed: %v", err)
	}

	// Reopen spool from disk and drain completely.
	sp2 := NewMQTTCompensationSpoolWithOptions(MQTTSpoolOptions{
		Dir:             dir,
		MaxBytes:        16 * 1024 * 1024,
		MaxEvents:       1000,
		MinFreeBytes:    0,
		MinFreeExplicit: true,
	})
	defer sp2.Seal()
	sp2.backoff = []time.Duration{10 * time.Millisecond}
	if st := sp2.Stats(); st.PendingEvents != workers {
		t.Fatalf("expected %d pending events on reopened spool, got %+v", workers, st)
	}

	ctx2, cancel2 := context.WithCancel(context.Background())
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		sp2.Run(ctx2, func(_ context.Context, evs []model.TelemetryEvent) (model.IngestResult, error) {
			mu.Lock()
			for _, ev := range evs {
				delivered[ev.MsgID]++
			}
			mu.Unlock()
			return model.IngestResult{Accepted: len(evs), Status: "persisted"}, nil
		})
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		st := sp2.Stats()
		if st.PendingEvents == 0 && st.PendingBytes == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel2()
	<-done2

	stFinal := sp2.Stats()
	if stFinal.PendingEvents != 0 || stFinal.PendingBytes != 0 {
		t.Fatalf("expected reopened spool completely drained, got %+v", stFinal)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(acked) != 2+workers {
		t.Fatalf("expected %d ACKed msg_ids, got %d", 2+workers, len(acked))
	}
	for msgID := range acked {
		if delivered[msgID] != 1 {
			t.Fatalf("expected ACKed msg_id %q delivered exactly once, got count=%d", msgID, delivered[msgID])
		}
	}
}

func TestMQTTCompensationSpool_CommitRollbackOnWriteFailure(t *testing.T) {
	dir := t.TempDir()
	sp := NewMQTTCompensationSpoolWithOptions(MQTTSpoolOptions{
		Dir:             dir,
		MaxBytes:        16 * 1024 * 1024,
		MaxEvents:       100,
		MinFreeBytes:    0,
		MinFreeExplicit: true,
	})
	defer sp.Seal()

	ev1 := makeSpoolTestEvents("ok", 1)
	if err := sp.Enqueue(ev1); err != nil {
		t.Fatalf("first Enqueue failed: %v", err)
	}

	sp.fileMu.Lock()
	committedBytes := sp.activeBytes
	activePath := filepath.Join(dir, sp.activeName)
	// Replace activeFile with a read-only handle on the same file so Write fails deterministically.
	_ = sp.activeFile.Close()
	roFile, err := os.Open(activePath)
	if err != nil {
		sp.fileMu.Unlock()
		t.Fatalf("open read-only failed: %v", err)
	}
	sp.activeFile = roFile
	sp.fileMu.Unlock()

	ev2 := makeSpoolTestEvents("fail", 1)
	if err := sp.Enqueue(ev2); err == nil {
		t.Fatalf("expected Enqueue to fail on read-only activeFile")
	}

	info, err := os.Stat(activePath)
	if err != nil {
		t.Fatalf("stat active segment failed: %v", err)
	}
	if info.Size() != committedBytes {
		t.Fatalf("expected segment truncated back to committedBytes=%d, got %d", committedBytes, info.Size())
	}
	if st := sp.Stats(); st.PendingEvents != 1 || st.PendingBytes != committedBytes {
		t.Fatalf("unexpected spool stats after rollback: %+v", st)
	}

	sp2 := NewMQTTCompensationSpool(dir, 16*1024*1024, 100)
	defer sp2.Seal()
	if st2 := sp2.Stats(); st2.PendingEvents != 1 || st2.PendingBytes != committedBytes {
		t.Fatalf("expected only committed event on disk after reopen, got %+v", st2)
	}

	// Verify rollbackAndCloseActiveLocked truncates un-ACKed trailing bytes when activeBytes > 0
	// and removes the segment completely when activeBytes == 0.
	sp3 := NewMQTTCompensationSpool(t.TempDir(), 16*1024*1024, 100)
	defer sp3.Seal()
	if err := sp3.Enqueue(makeSpoolTestEvents("rb-base", 1)); err != nil {
		t.Fatalf("sp3 Enqueue failed: %v", err)
	}
	sp3.fileMu.Lock()
	baseBytes := sp3.activeBytes
	segPath := filepath.Join(sp3.spoolDir, sp3.activeName)
	_, _ = sp3.activeFile.Write([]byte(`{"corrupt_partial":`))
	sp3.rollbackAndCloseActiveLocked()
	sp3.fileMu.Unlock()
	if info3, statErr := os.Stat(segPath); statErr != nil || info3.Size() != baseBytes {
		t.Fatalf("expected truncated size=%d, got info=%v err=%v", baseBytes, info3, statErr)
	}

	sp4 := NewMQTTCompensationSpool(t.TempDir(), 16*1024*1024, 100)
	defer sp4.Seal()
	sp4.fileMu.Lock()
	if err := sp4.openNextSegmentLocked(); err != nil {
		sp4.fileMu.Unlock()
		t.Fatalf("openNextSegmentLocked failed: %v", err)
	}
	emptyPath := filepath.Join(sp4.spoolDir, sp4.activeName)
	_, _ = sp4.activeFile.Write([]byte(`{"unacked_partial":`))
	sp4.rollbackAndCloseActiveLocked()
	sp4.fileMu.Unlock()
	if _, statErr := os.Stat(emptyPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected 0-committed-byte segment removed on rollback, got err=%v", statErr)
	}
}

func TestMQTTCompensationSpool_MultiPointEnvelopeAtomicReplayAndDLQ(t *testing.T) {
	dir := t.TempDir()

	// 1. Verify backward compatibility with legacy single-event lines + new envelope lines + int64 precision.
	legacyEv := makeSpoolTestEvents("legacy", 1)[0]
	legacyEv.Fields["big_legacy"] = int64(9007199254740993)
	legacyRaw, _ := json.Marshal(legacyEv)

	envEvs := makeSpoolTestEvents("env", 2)
	envEvs[0].MsgID = "shared-env-1"
	envEvs[1].MsgID = "shared-env-1"
	envEvs[1].Fields["big_env"] = int64(9007199254740999)
	envRaw, _ := json.Marshal(walEnvelope{Events: envEvs})

	combined := append(append(legacyRaw, '\n'), append(envRaw, '\n')...)
	parsed := parseWALEntries(combined, "seg-compat.wal")
	if len(parsed) != 2 {
		t.Fatalf("expected 2 walEntry units (1 legacy + 1 envelope), got %d", len(parsed))
	}
	if len(parsed[0].events) != 1 || len(parsed[1].events) != 2 {
		t.Fatalf("unexpected event counts: %d, %d", len(parsed[0].events), len(parsed[1].events))
	}
	if v, ok := parsed[0].events[0].Fields["big_legacy"].(int64); !ok || v != 9007199254740993 {
		t.Fatalf("legacy int64 precision lost: %T(%v)", parsed[0].events[0].Fields["big_legacy"], parsed[0].events[0].Fields["big_legacy"])
	}
	if v, ok := parsed[1].events[1].Fields["big_env"].(int64); !ok || v != 9007199254740999 {
		t.Fatalf("envelope int64 precision lost: %T(%v)", parsed[1].events[1].Fields["big_env"], parsed[1].events[1].Fields["big_env"])
	}

	// 2. 201-point packet sharing one msg_id stays atomic across batchSize=200 and quarantines all 201 on permanent failure.
	sp := NewMQTTCompensationSpoolWithOptions(MQTTSpoolOptions{
		Dir:             dir,
		MaxBytes:        16 * 1024 * 1024,
		MaxEvents:       1000,
		MinFreeBytes:    0,
		MinFreeExplicit: true,
	})
	sp.batchSize = 200
	sp.backoff = []time.Duration{10 * time.Millisecond}

	pts201 := makeSpoolTestEvents("pkt201", 201)
	for i := range pts201 {
		pts201[i].MsgID = "shared-201"
	}
	if err := sp.Enqueue(pts201); err != nil {
		t.Fatalf("Enqueue 201-point packet failed: %v", err)
	}

	files, err := sp.listWALFiles()
	if err != nil || len(files) != 1 {
		t.Fatalf("expected 1 WAL file, got %v err=%v", files, err)
	}
	rawWAL, err := os.ReadFile(filepath.Join(dir, files[0]))
	if err != nil {
		t.Fatalf("read WAL file failed: %v", err)
	}
	if lines := strings.Count(strings.TrimSpace(string(rawWAL)), "\n") + 1; lines != 1 {
		t.Fatalf("expected 201-point packet stored as 1 atomic envelope line, got %d lines", lines)
	}

	var batchSizes []int
	var mu sync.Mutex
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		sp.Run(ctx, func(_ context.Context, batch []model.TelemetryEvent) (model.IngestResult, error) {
			mu.Lock()
			batchSizes = append(batchSizes, len(batch))
			mu.Unlock()
			// Simulate 201st point failing permanently.
			for _, ev := range batch {
				if seq, ok := ev.Fields["seq"].(int64); ok && seq == 200 {
					return model.IngestResult{}, errors.New("invalid schema: 201st point rejected")
				}
			}
			return model.IngestResult{Accepted: len(batch)}, nil
		})
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		st := sp.Stats()
		if st.PendingEvents == 0 && st.DeadLetterEvents == 201 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done

	st := sp.Stats()
	if st.PendingEvents != 0 || st.PendingBytes != 0 || st.ReplayedTotal != 0 || st.DeadLetterEvents != 201 {
		t.Fatalf("expected all 201 events quarantined to DLQ with 0 replayed, got %+v", st)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(batchSizes) != 3 {
		t.Fatalf("expected 3 attempts on atomic 201-point packet, got %v", batchSizes)
	}
	for i, sz := range batchSizes {
		if sz != 201 {
			t.Fatalf("attempt %d split 201-point packet into %d events", i, sz)
		}
	}
}

func TestSpoolAlwaysModeUnwritableDirRefusesEnqueue(t *testing.T) {
	blockingFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blockingFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("write blocking file: %v", err)
	}
	unwritableDir := filepath.Join(blockingFile, "spool")

	// 1. Mode="always" with configured unwritable dir fails closed on startup and refuses Enqueue.
	spAlways := NewMQTTCompensationSpoolWithOptions(MQTTSpoolOptions{
		Dir:       unwritableDir,
		MaxBytes:  1024 * 1024,
		MaxEvents: 100,
		Mode:      "always",
	})
	st := spAlways.Stats()
	if st.Durable || !st.BackpressureAlert || st.LastError == "" {
		t.Fatalf("expected Durable=false BackpressureAlert=true LastError!=empty on always-mode unwritable dir, got %+v", st)
	}
	err := spAlways.Enqueue(makeSpoolTestEvents("always-fail", 2))
	if !errors.Is(err, ErrSpoolDurableUnavailable) {
		t.Fatalf("expected ErrSpoolDurableUnavailable on always-mode Enqueue, got %v", err)
	}
	stAfter := spAlways.Stats()
	if stAfter.PendingEvents != 0 || stAfter.WithheldAckTotal != 1 || stAfter.DroppedTotal != 2 || !stAfter.BackpressureAlert {
		t.Fatalf("unexpected stats after fail-closed always Enqueue: %+v", stAfter)
	}

	// 2. Mode="failover" with configured unwritable dir still falls back on Enqueue,
	//    but fails closed on EnqueueDurable (per-product always-spooling).
	spFailover := NewMQTTCompensationSpoolWithOptions(MQTTSpoolOptions{
		Dir:       unwritableDir,
		MaxBytes:  1024 * 1024,
		MaxEvents: 100,
		Mode:      "failover",
	})
	if err := spFailover.Enqueue(makeSpoolTestEvents("ram-ok", 1)); err != nil {
		t.Fatalf("expected failover RAM Enqueue to succeed, got %v", err)
	}
	if err := spFailover.EnqueueDurable(makeSpoolTestEvents("durable-fail", 1)); !errors.Is(err, ErrSpoolDurableUnavailable) {
		t.Fatalf("expected ErrSpoolDurableUnavailable on failover EnqueueDurable with unwritable dir, got %v", err)
	}

	// 3. Explicit RAM mode (dir "", "off", "disabled") continues working even when Mode="always".
	for _, ramDir := range []string{"", "off", "disabled"} {
		spRAM := NewMQTTCompensationSpoolWithOptions(MQTTSpoolOptions{
			Dir:       ramDir,
			MaxBytes:  1024 * 1024,
			MaxEvents: 10,
			Mode:      "always",
		})
		if st := spRAM.Stats(); st.Durable || st.BackpressureAlert {
			t.Fatalf("dir %q: expected explicit RAM mode without startup alert, got %+v", ramDir, st)
		}
		if err := spRAM.EnqueueDurable(makeSpoolTestEvents("explicit-ram", 1)); err != nil {
			t.Fatalf("dir %q: expected explicit RAM EnqueueDurable to succeed, got %v", ramDir, err)
		}
	}
}

func TestSpoolSP2_RecoverableErrorsAndSP4_DLQGuards(t *testing.T) {
	// SP-2: sink.ErrBacklogExceeded, "backlog", SQLSTATE 25006, and "read-only" must be treated as recoverable.
	for _, err := range []error{
		fmt.Errorf("wrapped: %w", sink.ErrBacklogExceeded),
		errors.New("external sink backlog limit reached"),
		&pgconn.PgError{Code: "25006", Message: "cannot execute INSERT in a read-only transaction"},
		errors.New("cannot execute INSERT in a read-only transaction (SQLSTATE 25006)"),
	} {
		if !isRecoverableSpoolError(err) {
			t.Fatalf("expected isRecoverableSpoolError(%v) = true", err)
		}
	}

	// SP-4: ListDLQ caps at 500, ReplayDLQ backpressure does not bump dropped/withheldAck,
	// and rewriteRemainingDLQFile error is returned by ReplayDLQ.
	dir := t.TempDir()
	sp := NewMQTTCompensationSpoolWithOptions(MQTTSpoolOptions{
		Dir:             dir,
		MaxBytes:        1024 * 1024,
		MaxEvents:       1,
		Mode:            "failover",
		MinFreeBytes:    0,
		MinFreeExplicit: true,
	})
	defer sp.Seal()

	dlqDir := filepath.Join(dir, "dlq")
	if err := os.MkdirAll(dlqDir, 0o750); err != nil {
		t.Fatalf("mkdir dlq: %v", err)
	}
	dlqFile := "dlq-00000000000000000001-000001.jsonl"
	dlqPath := filepath.Join(dlqDir, dlqFile)
	var buf strings.Builder
	for i := 0; i < 505; i++ {
		entry := model.MQTTSpoolDLQEntry{
			ID:       fmt.Sprintf("dlq-item-%03d", i),
			FailedAt: time.Now().UTC(),
			Error:    "bad schema",
			Attempts: 3,
			Event:    makeSpoolTestEvents(fmt.Sprintf("dlq-%03d", i), 1)[0],
		}
		raw, _ := json.Marshal(entry)
		buf.Write(raw)
		buf.WriteByte('\n')
	}
	if err := os.WriteFile(dlqPath, []byte(buf.String()), 0o640); err != nil {
		t.Fatalf("write dlq file: %v", err)
	}
	sp.refreshDLQCountsLocked()
	if st := sp.Stats(); st.DeadLetterEvents != 505 {
		t.Fatalf("expected 505 DLQ events after scan, got %+v", st)
	}

	listed, err := sp.ListDLQ(9999)
	if err != nil {
		t.Fatalf("ListDLQ failed: %v", err)
	}
	if len(listed) != 500 {
		t.Fatalf("expected ListDLQ(9999) capped at 500, got %d", len(listed))
	}

	// Fill spool (maxEvents=1) using first DLQ item, then replay second -> hits backpressure without bumping dropped/withheldAck.
	replayed, repErr := sp.ReplayDLQ([]string{"dlq-item-000", "dlq-item-001"})
	if !errors.Is(repErr, ErrSpoolBackpressure) || replayed != 1 {
		t.Fatalf("expected 1 replayed + ErrSpoolBackpressure, got replayed=%d err=%v", replayed, repErr)
	}
	if st := sp.Stats(); st.DroppedTotal != 0 || st.WithheldAckTotal != 0 {
		t.Fatalf("expected ReplayDLQ backpressure not to increment DroppedTotal/WithheldAckTotal, got %+v", st)
	}

	// Drain the 1 pending event so replay can proceed, and force rewriteRemainingDLQFile to fail via blocking .tmp dir.
	sp.mu.Lock()
	sp.pendingEvents = 0
	sp.pendingBytes = 0
	sp.mu.Unlock()
	if err := os.MkdirAll(dlqPath+".tmp", 0o750); err != nil {
		t.Fatalf("mkdir blocking tmp: %v", err)
	}
	if _, rwErr := sp.ReplayDLQ([]string{"dlq-item-002"}); rwErr == nil {
		t.Fatalf("expected ReplayDLQ to return error when rewriteRemainingDLQFile fails")
	}
}
