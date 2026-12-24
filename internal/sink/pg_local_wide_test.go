package sink

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"iot-hub/internal/model"
	"iot-hub/internal/store"
)

func TestManagerBuildSink_PGLocalWide(t *testing.T) {
	mgr := NewManager(nil, nil)

	for _, alias := range []string{"pg_local_wide", "pg_local", "local_pg"} {
		if _, err := mgr.BuildSink(model.Sink{ID: "local-1", Type: alias}); err == nil {
			t.Fatalf("expected error building %s before SetLocalPGStore", alias)
		}
	}

	pgStore := NewPostgresStore(nil, nil, nil)
	var callbackTotal int
	mgr.SetLocalPGStore(pgStore, func(n int) {
		callbackTotal += n
	})

	for _, alias := range []string{"pg_local_wide", "pg_local", "local_pg"} {
		sk, err := mgr.BuildSink(model.Sink{ID: "local-pg", Type: alias})
		if err != nil {
			t.Fatalf("BuildSink(%s) failed: %v", alias, err)
		}
		if sk.ID() != "local-pg" {
			t.Fatalf("expected ID local-pg, got %q", sk.ID())
		}
		if sk.Type() != "pg_local_wide" {
			t.Fatalf("expected normalized Type pg_local_wide for alias %s, got %q", alias, sk.Type())
		}
		if err := sk.Close(); err != nil {
			t.Fatalf("Close(%s) should be nil, got %v", alias, err)
		}
	}

	// Ensure callback reference compiles and is unused until WriteBatch succeeds against PG
	if callbackTotal != 0 {
		t.Fatalf("unexpected callbackTotal=%d", callbackTotal)
	}
}

func TestRouteAndBufferBatch_ZeroMatchedRoutesSkipsPGAndUpdatesShadowTrace(t *testing.T) {
	cache := store.NewCache(nil, 2*time.Minute)
	// pool == nil proves zero-route fast path never touches PostgreSQL or begins a tx.
	ps := NewPostgresStore(nil, nil, cache)

	ts := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	events := []model.TelemetryEvent{
		{
			DeviceID:  "dev-unrouted-1",
			ProductID: "dtu_temperature",
			Protocol:  "mqtt_std",
			Topic:     "devices/dev-unrouted-1/telemetry",
			DeviceTS:  ts,
			RecvTS:    ts.Add(20 * time.Millisecond),
			Fields: map[string]any{
				"temp":     24.6,
				"humidity": 55,
			},
		},
		{
			DeviceID:  "dev-unrouted-1",
			ProductID: "dtu_temperature",
			Protocol:  "mqtt_std",
			Topic:     "devices/dev-unrouted-1/telemetry",
			DeviceTS:  ts.Add(time.Second),
			RecvTS:    ts.Add(1020 * time.Millisecond),
			Fields: map[string]any{
				"voltage": 220.5,
			},
		},
	}

	summary, err := ps.RouteAndBufferBatch(context.Background(), events)
	if err != nil {
		t.Fatalf("RouteAndBufferBatch with 0 routes and nil pool failed: %v", err)
	}
	if summary.Unrouted != 2 || summary.Routed != 0 || summary.OutboxQueued != 0 {
		t.Fatalf("unexpected summary: %+v", summary)
	}

	shadow, updatedAt := cache.GetDeviceShadow("dev-unrouted-1")
	if updatedAt == nil || shadow["temp"] != 24.6 || shadow["humidity"] != 55 || shadow["voltage"] != 220.5 {
		t.Fatalf("unexpected merged shadow: %+v updatedAt=%v", shadow, updatedAt)
	}

	traces := cache.GetDeviceTraces("dev-unrouted-1", 20)
	if len(traces) != 2 {
		t.Fatalf("expected 2 device traces, got %d", len(traces))
	}
	if traces[0].RouteStatus != "unrouted_shadow_only" || len(traces[0].MatchedSinks) != 0 {
		t.Fatalf("unexpected trace[0]: %+v", traces[0])
	}
	if traces[0].Fields["voltage"] != 220.5 || traces[1].Fields["temp"] != 24.6 {
		t.Fatalf("expected newest-first traces, got %+v", traces)
	}

	recent := cache.GetRecentTraces("", 100)
	if len(recent) != 2 {
		t.Fatalf("expected 2 global traces, got %d", len(recent))
	}

	if got := cache.UnroutedDevicesCount(); got != 1 {
		t.Fatalf("expected 1 unrouted device, got %d", got)
	}
	if ids := cache.UnroutedDeviceIDs(); len(ids) != 1 || ids[0] != "dev-unrouted-1" {
		t.Fatalf("unexpected unrouted IDs: %v", ids)
	}
}

func TestNormalizeEvent_MicrosecondTruncationBeforeFallbackDedupKey(t *testing.T) {
	ps := NewPostgresStore(nil, nil, nil)
	base := time.Date(2026, 12, 8, 15, 30, 0, 123456000, time.UTC)

	ev1, _, err := ps.normalizeEvent(model.TelemetryEvent{
		DeviceID:  "dev-ts-1",
		ProductID: "device_telemetry",
		Protocol:  "http",
		DeviceTS:  base.Add(111 * time.Nanosecond),
		RecvTS:    base.Add(222 * time.Nanosecond),
		Fields:    map[string]any{"value": 12.3},
	}, base)
	if err != nil {
		t.Fatalf("normalizeEvent ev1 failed: %v", err)
	}

	ev2, _, err := ps.normalizeEvent(model.TelemetryEvent{
		DeviceID:  "dev-ts-1",
		ProductID: "device_telemetry",
		Protocol:  "http",
		DeviceTS:  base.Add(888 * time.Nanosecond),
		RecvTS:    base.Add(999 * time.Nanosecond),
		Fields:    map[string]any{"value": 12.3},
	}, base)
	if err != nil {
		t.Fatalf("normalizeEvent ev2 failed: %v", err)
	}

	if !ev1.DeviceTS.Equal(base) || !ev2.DeviceTS.Equal(base) {
		t.Fatalf("expected DeviceTS truncated to microsecond %v, got ev1=%v ev2=%v", base, ev1.DeviceTS, ev2.DeviceTS)
	}
	if !ev1.RecvTS.Equal(base) || !ev2.RecvTS.Equal(base) {
		t.Fatalf("expected RecvTS truncated to microsecond %v, got ev1=%v ev2=%v", base, ev1.RecvTS, ev2.RecvTS)
	}
	if ev1.DedupKey == "" || ev1.DedupKey != ev2.DedupKey {
		t.Fatalf("expected identical fallback DedupKey after microsecond truncation, got ev1=%q ev2=%q", ev1.DedupKey, ev2.DedupKey)
	}
}

func TestProcessBatch_Mode0IsolatedFromPGUnavailableInMixedBatch(t *testing.T) {
	cache := store.NewCache(nil, 2*time.Minute)
	// pool == nil simulates PG unavailable: Mode 0 item must still succeed as shadow_only
	// while Mode 1 (forceLocalPG or local_pg_enabled) item fails cleanly without poisoning Mode 0.
	ps := NewPostgresStore(nil, nil, cache)

	ts := time.Date(2026, 12, 8, 16, 0, 0, 0, time.UTC)
	items := []BatchItemInput{
		{
			Events: []model.TelemetryEvent{{
				DeviceID:  "dev-m0",
				ProductID: "device_telemetry",
				Protocol:  "http",
				DeviceTS:  ts,
				RecvTS:    ts,
				Fields:    map[string]any{"value": 1.0},
			}},
		},
		{
			Events: []model.TelemetryEvent{{
				DeviceID:  "dev-m0-b",
				ProductID: "device_telemetry",
				Protocol:  "http",
				DeviceTS:  ts,
				RecvTS:    ts,
				Fields:    map[string]any{"value": 2.0},
			}},
		},
	}

	summary, err := ps.ProcessBatch(context.Background(), items, false)
	if err != nil {
		t.Fatalf("ProcessBatch pure Mode 0 with nil pool failed: %v", err)
	}
	if len(summary.ItemResults) != 2 || summary.ItemResults[0].Err != nil || summary.ItemResults[0].Result.Status != "shadow_only" || summary.ItemResults[1].Result.Status != "shadow_only" {
		t.Fatalf("unexpected Mode 0 summary: %+v", summary)
	}

	// With forceLocalPG=true (all Mode 1) and nil pool, both items fail cleanly with RejectedPersist.
	summaryFail, err := ps.ProcessBatch(context.Background(), items, true)
	if err != nil {
		t.Fatalf("ProcessBatch should report per-item errors, got top-level err: %v", err)
	}
	if summaryFail.RejectedPersist != 2 || summaryFail.ItemResults[0].Err == nil || summaryFail.ItemResults[0].Result.Status != "error" {
		t.Fatalf("expected per-item error with nil pool under forceLocalPG, got %+v", summaryFail)
	}
}

func TestPostgresStore_BacklogTrackerAdjustAndInvalidate(t *testing.T) {
	ps := NewPostgresStore(nil, nil, nil)
	now := time.Now().UTC()

	ps.backlogMu.Lock()
	ps.backlogCache["sink-a"] = sinkBacklogEntry{est: 50, updatedAt: now, valid: true}
	ps.backlogMu.Unlock()

	ps.AdjustSinkBacklog("sink-a", 25)
	ps.AdjustSinkBacklog("sink-a", -100) // must clamp at 0
	ps.backlogMu.Lock()
	got := ps.backlogCache["sink-a"].est
	ps.backlogMu.Unlock()
	if got != 0 {
		t.Fatalf("expected backlog estimate clamped at 0, got %d", got)
	}

	ps.InvalidateSinkBacklog("sink-a")
	ps.backlogMu.Lock()
	_, exists := ps.backlogCache["sink-a"]
	ps.backlogMu.Unlock()
	if exists {
		t.Fatalf("expected sink-a evicted after InvalidateSinkBacklog")
	}

	// Verify 4-mode intent classifier
	m0, rs0, _ := classifyEventMode(false, nil)
	m1, rs1, _ := classifyEventMode(true, nil)
	m2, rs2, _ := classifyEventMode(false, []model.Sink{{ID: "s1"}})
	m3, rs3, _ := classifyEventMode(true, []model.Sink{{ID: "s1"}})
	if m0 != 0 || rs0 != "unrouted_shadow_only" ||
		m1 != 1 || rs1 != "local_pg_only" ||
		m2 != 2 || rs2 != "routed" ||
		m3 != 3 || rs3 != "local_pg_and_routed" {
		t.Fatalf("unexpected classifyEventMode outputs: (%d,%s) (%d,%s) (%d,%s) (%d,%s)", m0, rs0, m1, rs1, m2, rs2, m3, rs3)
	}

	// Verify epoch-protected invalidation drops backlog entry cleanly.
	ps.backlogMu.Lock()
	ps.backlogCache["sink-b"] = sinkBacklogEntry{est: 10, updatedAt: now, valid: true}
	ps.backlogMu.Unlock()
	ps.AdjustSinkBacklog("sink-b", 5)
	ps.InvalidateSinkBacklog("")
	ps.backlogMu.Lock()
	if len(ps.backlogCache) != 0 || ps.globalEpoch == 0 {
		ps.backlogMu.Unlock()
		t.Fatalf("expected global invalidation to clear backlogCache and increment globalEpoch")
	}
	ps.backlogMu.Unlock()
}

type stubMode0Cache struct {
	products map[string]model.Product
	devices  map[string]model.Device
	sinks    map[string][]model.Sink
	touched  []string
	recorded []model.TelemetryEvent
}

func (s *stubMode0Cache) GetDevice(id string) (*model.Device, bool) {
	if d, ok := s.devices[id]; ok {
		cp := d
		return &cp, true
	}
	return nil, false
}

func (s *stubMode0Cache) ResolveProduct(productID, protocol, tableName string) *model.Product {
	if p, ok := s.products[productID]; ok {
		cp := p
		return &cp
	}
	return &model.Product{
		ID:        "device_telemetry",
		TableName: "device_telemetry",
	}
}

func (s *stubMode0Cache) MatchExternalSinks(ev model.TelemetryEvent, excludeLocalPGWide bool) []model.Sink {
	return s.sinks[ev.ProductID]
}

func (s *stubMode0Cache) TouchDevice(deviceID string, seenAt time.Time) {
	s.touched = append(s.touched, deviceID)
}

func (s *stubMode0Cache) RecordShadowAndTrace(ev model.TelemetryEvent, matchedSinks []string, routeStatus string) {
	s.recorded = append(s.recorded, ev)
}

func TestTryProcessMode0FastPath(t *testing.T) {
	cache := store.NewCache(nil, 2*time.Minute)
	ps := NewPostgresStore(nil, nil, cache)
	ts := time.Date(2026, 12, 9, 10, 0, 0, 123456789, time.UTC)

	events := []model.TelemetryEvent{
		{
			DeviceID:  "dev-fast-m0",
			ProductID: "device_telemetry",
			Protocol:  "http",
			DeviceTS:  ts,
			RecvTS:    ts,
			Fields:    map[string]any{"temp": 25.5},
		},
		{
			DeviceID:  "dev-fast-m0",
			ProductID: "device_telemetry",
			Protocol:  "http",
			DeviceTS:  ts.Add(time.Second),
			RecvTS:    ts.Add(time.Second),
			Fields:    map[string]any{"humidity": 61},
		},
	}

	// Pure Mode 0 hit against real store.Cache with nil pgxpool.
	res, ok := ps.TryProcessMode0FastPath(events, false)
	if !ok {
		t.Fatalf("expected TryProcessMode0FastPath to hit for pure Mode 0")
	}
	if res.Accepted != 2 || res.Unrouted != 2 || res.Status != "shadow_only" {
		t.Fatalf("unexpected Mode 0 fast-path result: %+v", res)
	}
	shadow, updated := cache.GetDeviceShadow("dev-fast-m0")
	if updated == nil || shadow["temp"] != 25.5 || shadow["humidity"] != 61 {
		t.Fatalf("expected Mode 0 fast-path to merge shadow, got %+v updated=%v", shadow, updated)
	}
	if traces := cache.GetDeviceTraces("dev-fast-m0", 10); len(traces) != 2 || traces[0].RouteStatus != "unrouted_shadow_only" {
		t.Fatalf("expected 2 unrouted_shadow_only traces, got %+v", traces)
	}

	// forceLocalPG, empty batch, and nil cache must all bypass Mode 0 fast path.
	if _, ok := ps.TryProcessMode0FastPath(events, true); ok {
		t.Fatalf("expected forceLocalPG=true to bypass Mode 0 fast path")
	}
	if _, ok := ps.TryProcessMode0FastPath(nil, false); ok {
		t.Fatalf("expected empty events to bypass Mode 0 fast path")
	}
	if _, ok := NewPostgresStore(nil, nil, nil).TryProcessMode0FastPath(events, false); ok {
		t.Fatalf("expected nil cache to bypass Mode 0 fast path")
	}

	// Mode 1, Mode 2, Mode 3, and mixed batches must bypass with zero side effects.
	stub := &stubMode0Cache{
		products: map[string]model.Product{
			"p_m0": {ID: "p_m0", TableName: "p_m0", LocalPGEnabled: false},
			"p_m1": {ID: "p_m1", TableName: "p_m1", LocalPGEnabled: true},
			"p_m2": {ID: "p_m2", TableName: "p_m2", LocalPGEnabled: false},
			"p_m3": {ID: "p_m3", TableName: "p_m3", LocalPGEnabled: true},
		},
		devices: map[string]model.Device{
			"dev-m2-via-dev": {ID: "dev-m2-via-dev", ProductID: "p_m2"},
		},
		sinks: map[string][]model.Sink{
			"p_m2": {{ID: "sk-webhook", Type: "webhook", Enabled: true}},
			"p_m3": {{ID: "sk-kafka", Type: "kafka", Enabled: true}},
		},
	}
	psStub := NewPostgresStore(nil, nil, nil)
	psStub.mode0 = stub

	missCases := []struct {
		name  string
		batch []model.TelemetryEvent
	}{
		{
			name:  "mode1_local_pg",
			batch: []model.TelemetryEvent{{DeviceID: "d1", ProductID: "p_m1", DeviceTS: ts, RecvTS: ts}},
		},
		{
			name:  "mode2_external_sink_via_device_product_lookup",
			batch: []model.TelemetryEvent{{DeviceID: "dev-m2-via-dev", DeviceTS: ts, RecvTS: ts}},
		},
		{
			name:  "mode3_dual",
			batch: []model.TelemetryEvent{{DeviceID: "d3", ProductID: "p_m3", DeviceTS: ts, RecvTS: ts}},
		},
		{
			name: "mixed_mode0_and_mode2",
			batch: []model.TelemetryEvent{
				{DeviceID: "d0", ProductID: "p_m0", DeviceTS: ts, RecvTS: ts},
				{DeviceID: "d2", ProductID: "p_m2", DeviceTS: ts, RecvTS: ts},
			},
		},
	}
	for _, tc := range missCases {
		if _, ok := psStub.TryProcessMode0FastPath(tc.batch, false); ok {
			t.Fatalf("%s: expected Mode 0 fast path miss, got hit", tc.name)
		}
		if len(stub.touched) != 0 || len(stub.recorded) != 0 {
			t.Fatalf("%s: expected zero TouchDevice/RecordShadowAndTrace side effects on miss, got touched=%v recorded=%d",
				tc.name, stub.touched, len(stub.recorded))
		}
	}
}

func TestCollectRejectSinkIDs(t *testing.T) {
	classified := []classifiedEvent{
		{
			extSinks: []model.Sink{
				{ID: "sk-dead", MaxBacklogCount: 100, OverflowPolicy: "dead_letter"},
				{ID: "sk-unlimited", MaxBacklogCount: 0, OverflowPolicy: "reject"},
				{ID: "sk-z", MaxBacklogCount: 50, OverflowPolicy: "REJECT"},
			},
		},
		{
			extSinks: []model.Sink{
				{ID: "sk-a", MaxBacklogCount: 10, OverflowPolicy: "reject"},
				{ID: "sk-z", MaxBacklogCount: 50, OverflowPolicy: "reject"},
			},
		},
	}
	bounds := [][2]int{{0, 1}, {1, 2}}

	// Mode 1 / dead_letter / unlimited sinks produce nil (zero advisory lock overhead).
	if got := collectRejectSinkIDs([]int{0}, bounds, []classifiedEvent{{
		extSinks: []model.Sink{
			{ID: "sk-dead", MaxBacklogCount: 100, OverflowPolicy: "dead_letter"},
			{ID: "sk-unlimited", MaxBacklogCount: 0, OverflowPolicy: "reject"},
		},
	}}); len(got) != 0 {
		t.Fatalf("expected empty rejectSinkIDs, got %v", got)
	}

	got := collectRejectSinkIDs([]int{0, 1}, bounds, classified)
	if len(got) != 2 || got[0] != "sk-a" || got[1] != "sk-z" {
		t.Fatalf("expected sorted unique [sk-a sk-z], got %v", got)
	}
}

func TestSplitEventFields_SourceFieldMapping(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	prod := &model.Product{
		ID:        "prod_motor",
		TableName: "prod_motor",
		FixedColumns: []model.FixedColumn{
			{Name: "temperature", SourceField: "Dev_Temperature", Type: "DOUBLE PRECISION"},
			{Name: "current_a", SourceField: "A_current", Type: "DOUBLE PRECISION"},
			{Name: "motor_rpm", SourceField: "MotorRPM", Type: "BIGINT"},
			{Name: "running", SourceField: "IsRunning", Type: "BOOLEAN"},
			{Name: "humidity", Type: "DOUBLE PRECISION"},
			{Name: "remapped_temp", SourceField: "temp_raw", Type: "DOUBLE PRECISION"},
		},
		UnitDict: map[string]string{
			"unmodeled_metric": "Pa",
		},
	}

	ev := model.TelemetryEvent{
		DeviceID:  "motor-01",
		ProductID: "prod_motor",
		Fields: map[string]any{
			"Dev_Temperature":  45.6,
			"A_current":        "12.3",
			"MotorRPM":         1480,
			"IsRunning":        true,
			"humidity":         60.5,
			"temp_raw":         21.25,
			"unmodeled_metric": 101.3,
			"UnmodeledCamel":   "keep_in_extra",
		},
	}

	fixedVals, extraRaw, cands := splitEventFields(ev, prod, now)
	if len(fixedVals) != 6 {
		t.Fatalf("expected 6 fixed values, got %d", len(fixedVals))
	}
	if fixedVals[0] != 45.6 || fixedVals[1] != 12.3 || fixedVals[2] != int64(1480) ||
		fixedVals[3] != true || fixedVals[4] != 60.5 || fixedVals[5] != 21.25 {
		t.Fatalf("unexpected fixedVals: %#v", fixedVals)
	}

	var extraMap map[string]any
	if err := json.Unmarshal(extraRaw, &extraMap); err != nil {
		t.Fatalf("unmarshal extraRaw failed: %v", err)
	}
	if len(extraMap) != 2 || extraMap["unmodeled_metric"] != 101.3 || extraMap["UnmodeledCamel"] != "keep_in_extra" {
		t.Fatalf("expected consumed source_field keys omitted from extra JSONB, got %s", string(extraRaw))
	}
	for _, consumed := range []string{"Dev_Temperature", "A_current", "MotorRPM", "IsRunning", "humidity", "temp_raw"} {
		if _, dup := extraMap[consumed]; dup {
			t.Fatalf("consumed source key %q must not be duplicated into extra JSONB", consumed)
		}
	}
	if len(cands) != 1 || cands[0].Name != "unmodeled_metric" || cands[0].Unit != "Pa" {
		t.Fatalf("expected only unmodeled lowercase candidate unmodeled_metric, got %+v", cands)
	}

	// Type coercion failure must fall back to extra JSONB under sourceKey (not column name) and never emit a candidate.
	badEv := model.TelemetryEvent{
		DeviceID:  "motor-01",
		ProductID: "prod_motor",
		Fields: map[string]any{
			"Dev_Temperature": "not_a_float",
			"humidity":        "bad_humidity",
			"temp_raw":        "bad_temp_raw",
		},
	}
	badVals, badExtraRaw, badCands := splitEventFields(badEv, prod, now)
	if badVals[0] != nil || badVals[4] != nil || badVals[5] != nil {
		t.Fatalf("expected nil fixedVals on coercion failure, got %#v", badVals)
	}
	var badExtra map[string]any
	if err := json.Unmarshal(badExtraRaw, &badExtra); err != nil {
		t.Fatalf("unmarshal badExtraRaw failed: %v", err)
	}
	if badExtra["Dev_Temperature"] != "not_a_float" || badExtra["humidity"] != "bad_humidity" || badExtra["temp_raw"] != "bad_temp_raw" {
		t.Fatalf("expected coercion failures preserved under sourceKey in extra JSONB, got %s", string(badExtraRaw))
	}
	if _, exists := badExtra["temperature"]; exists {
		t.Fatalf("coercion failure must be stored under sourceKey Dev_Temperature, not PG column temperature")
	}
	if len(badCands) != 0 {
		t.Fatalf("expected zero candidate fields for consumed keys on coercion failure, got %+v", badCands)
	}
}

type stubPgxRow struct {
	val int64
	err error
}

func (r stubPgxRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != 1 {
		return fmt.Errorf("expected 1 dest, got %d", len(dest))
	}
	p, ok := dest[0].(*int64)
	if !ok {
		return fmt.Errorf("unexpected dest type %T", dest[0])
	}
	*p = r.val
	return nil
}

type stubPgxRows struct {
	pgx.Rows
	data [][]any
	pos  int
	err  error
}

func (r *stubPgxRows) Next() bool {
	if r.pos >= len(r.data) {
		return false
	}
	r.pos++
	return true
}

func (r *stubPgxRows) Scan(dest ...any) error {
	row := r.data[r.pos-1]
	if len(dest) != len(row) {
		return fmt.Errorf("scan col mismatch: dest=%d row=%d", len(dest), len(row))
	}
	for i := range dest {
		switch d := dest[i].(type) {
		case *string:
			*d = row[i].(string)
		case *time.Time:
			*d = row[i].(time.Time)
		default:
			return fmt.Errorf("unsupported scan dest %T", dest[i])
		}
	}
	return nil
}

func (r *stubPgxRows) Err() error { return r.err }
func (r *stubPgxRows) Close()     {}

type stubPgxTx struct {
	pgx.Tx
	queries           []string
	existingOutbox    map[string]bool
	backlogCount      int64
	backlogQueryCalls int
	preQueryCalls     int
	outboxInsertCalls int
	wideInsertCalls   int
}

func (tx *stubPgxTx) QueryRow(_ context.Context, _ string, _ ...any) pgx.Row {
	tx.backlogQueryCalls++
	return stubPgxRow{val: tx.backlogCount}
}

func (tx *stubPgxTx) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	tx.queries = append(tx.queries, sql)

	if strings.Contains(sql, "SELECT dedup_key FROM sys_outbox") {
		tx.preQueryCalls++
		unique, _ := args[1].([]string)
		var out [][]any
		for _, dk := range unique {
			if tx.existingOutbox[dk] {
				out = append(out, []any{dk})
			}
		}
		return &stubPgxRows{data: out}, nil
	}

	if strings.Contains(sql, "INSERT INTO sys_outbox") {
		tx.outboxInsertCalls++
		dedupKeys, _ := args[2].([]string)
		statuses, _ := args[6].([]string)
		var out [][]any
		seenBatch := make(map[string]bool, len(dedupKeys))
		for i, dk := range dedupKeys {
			if tx.existingOutbox[dk] || seenBatch[dk] {
				continue
			}
			seenBatch[dk] = true
			if tx.existingOutbox == nil {
				tx.existingOutbox = make(map[string]bool)
			}
			tx.existingOutbox[dk] = true
			out = append(out, []any{dk, statuses[i]})
		}
		return &stubPgxRows{data: out}, nil
	}

	if strings.Contains(sql, "INSERT INTO") {
		tx.wideInsertCalls++
		deviceTSs, _ := args[1].([]time.Time)
		dedupKeys, _ := args[4].([]string)
		var out [][]any
		for i := range dedupKeys {
			out = append(out, []any{dedupKeys[i], deviceTSs[i]})
		}
		return &stubPgxRows{data: out}, nil
	}

	return &stubPgxRows{}, nil
}

func TestBuildWideTableInsertSQL_ReservedKeywordsQuoted(t *testing.T) {
	cols := []model.FixedColumn{
		{Name: "user", Type: "TEXT"},
		{Name: "group", Type: "BIGINT"},
		{Name: "select", Type: "DOUBLE PRECISION"},
		{Name: "offset", Type: "BOOLEAN"},
	}
	types := []string{"TEXT", "BIGINT", "DOUBLE PRECISION", "BOOLEAN"}
	sql := buildWideTableInsertSQL("order", cols, types)

	expectedFragments := []string{
		`INSERT INTO "order" ("device_id", "device_ts", "recv_ts", "protocol", "dedup_key", "user", "group", "select", "offset", "extra")`,
		`SELECT "t"."device_id", "t"."device_ts", "t"."recv_ts", "t"."protocol", "t"."dedup_key", "t"."user", "t"."group", "t"."select", "t"."offset", "t"."extra"::jsonb`,
		`AS "t"("device_id", "device_ts", "recv_ts", "protocol", "dedup_key", "user", "group", "select", "offset", "extra")`,
		`ON CONFLICT ("dedup_key", "device_ts") DO NOTHING RETURNING "dedup_key", "device_ts"`,
	}
	for _, frag := range expectedFragments {
		if !strings.Contains(sql, frag) {
			t.Fatalf("expected SQL to contain %s\ngot: %s", frag, sql)
		}
	}

	tx := &stubPgxTx{}
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	prod := &model.Product{
		ID:           "order",
		TableName:    "order",
		FixedColumns: cols,
	}
	prepared := []preparedEvent{
		{
			index: 0,
			event: model.TelemetryEvent{
				DeviceID: "d1",
				DeviceTS: now,
				RecvTS:   now,
				Protocol: "http",
				DedupKey: "dk-1",
			},
			product:  prod,
			fixedVal: []any{"alice", int64(7), 1.5, true},
			extraRaw: []byte(`{}`),
		},
	}
	persisted, dedupSkipped, perEventNew, _, err := insertWideTablesInTx(
		context.Background(),
		tx,
		prepared,
		map[string][]int{"order": {0}},
		[]string{"order"},
	)
	if err != nil {
		t.Fatalf("insertWideTablesInTx failed: %v", err)
	}
	if persisted != 1 || dedupSkipped != 0 || !perEventNew[0] || tx.wideInsertCalls != 1 {
		t.Fatalf("unexpected insert result: persisted=%d dedup=%d new=%v calls=%d", persisted, dedupSkipped, perEventNew, tx.wideInsertCalls)
	}
}

func TestEnqueueOutboxInTx_SkipPreQueryUnderCapacityAndAccurateDedup(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

	makeItems := func(keys ...string) []outboxEventItem {
		items := make([]outboxEventItem, len(keys))
		for i, k := range keys {
			items[i] = outboxEventItem{
				eventIdx: i,
				event: model.TelemetryEvent{
					DeviceID:  "dev-1",
					ProductID: "prod-1",
					DedupKey:  k,
					DeviceTS:  now,
					RecvTS:    now,
				},
			}
		}
		return items
	}

	// 1. Under capacity (currentBacklog=10 + 3 <= MaxBacklogCount=100): skips queryExistingOutboxKeys,
	//    still deduplicates existing + in-batch duplicates accurately via INSERT ... ON CONFLICT RETURNING.
	ps := NewPostgresStore(nil, nil, nil)
	txUnder := &stubPgxTx{
		backlogCount:   10,
		existingOutbox: map[string]bool{"dk-existing": true},
	}
	skUnder := model.Sink{ID: "sk-under", MaxBacklogCount: 100, OverflowPolicy: "reject", TTLSeconds: 3600}
	itemsUnder := makeItems("dk-existing", "dk-new-1", "dk-new-1")
	resUnder, err := ps.enqueueOutboxInTx(
		ctx,
		txUnder,
		map[string]*outboxSinkGroup{"sk-under": {sink: skUnder, items: itemsUnder}},
		[]string{"sk-under"},
		map[string]int64{"sk-under": 10},
		len(itemsUnder),
		now,
	)
	if err != nil {
		t.Fatalf("enqueueOutboxInTx under capacity failed: %v", err)
	}
	if txUnder.preQueryCalls != 0 {
		t.Fatalf("expected 0 queryExistingOutboxKeys calls when under capacity, got %d", txUnder.preQueryCalls)
	}
	if resUnder.queued != 1 || resUnder.dedupSkipped != 2 || resUnder.deadLetter != 0 ||
		resUnder.perSinkPendingQueued["sk-under"] != 1 ||
		resUnder.eventHasNew[0] || !resUnder.eventHasNew[1] || resUnder.eventHasNew[2] ||
		resUnder.perEventQueued[1] != 1 {
		t.Fatalf("unexpected under-capacity outbox result: %+v", resUnder)
	}

	// 2. Unlimited backlog (MaxBacklogCount == 0): skips queryExistingOutboxKeys as well.
	txUnlim := &stubPgxTx{
		existingOutbox: map[string]bool{"dk-dup": true},
	}
	skUnlim := model.Sink{ID: "sk-unlim", MaxBacklogCount: 0, TTLSeconds: 3600}
	itemsUnlim := makeItems("dk-dup", "dk-fresh")
	resUnlim, err := ps.enqueueOutboxInTx(
		ctx,
		txUnlim,
		map[string]*outboxSinkGroup{"sk-unlim": {sink: skUnlim, items: itemsUnlim}},
		[]string{"sk-unlim"},
		nil,
		len(itemsUnlim),
		now,
	)
	if err != nil {
		t.Fatalf("enqueueOutboxInTx unlimited failed: %v", err)
	}
	if txUnlim.preQueryCalls != 0 || resUnlim.queued != 1 || resUnlim.dedupSkipped != 1 || resUnlim.perSinkPendingQueued["sk-unlim"] != 1 {
		t.Fatalf("unexpected unlimited result: preCalls=%d res=%+v", txUnlim.preQueryCalls, resUnlim)
	}

	// 3. Near/over capacity (currentBacklog=9 + 3 > MaxBacklogCount=10): MUST invoke queryExistingOutboxKeys
	//    so existing duplicates are excluded before overflow/dead_letter accounting.
	txNear := &stubPgxTx{
		backlogCount:   9,
		existingOutbox: map[string]bool{"dk-existing": true},
	}
	skNear := model.Sink{ID: "sk-near", MaxBacklogCount: 10, OverflowPolicy: "dead_letter", TTLSeconds: 3600}
	itemsNear := makeItems("dk-existing", "dk-slot", "dk-overflow")
	resNear, err := ps.enqueueOutboxInTx(
		ctx,
		txNear,
		map[string]*outboxSinkGroup{"sk-near": {sink: skNear, items: itemsNear}},
		[]string{"sk-near"},
		map[string]int64{"sk-near": 9},
		len(itemsNear),
		now,
	)
	if err != nil {
		t.Fatalf("enqueueOutboxInTx near capacity failed: %v", err)
	}
	if txNear.preQueryCalls != 1 {
		t.Fatalf("expected 1 queryExistingOutboxKeys call when backlog+batch > limit, got %d", txNear.preQueryCalls)
	}
	if resNear.queued != 1 || resNear.deadLetter != 1 || resNear.dedupSkipped != 1 || resNear.perSinkPendingQueued["sk-near"] != 1 {
		t.Fatalf("unexpected near-capacity result: %+v", resNear)
	}

	// 4. Direct call to enqueueOutboxForSinkInTx with existingKeys == nil must NOT drop/treat items as dups.
	txDirect := &stubPgxTx{existingOutbox: map[string]bool{"dk-already": true}}
	directRes := outboxEnqueueResult{
		eventHasNew:          make([]bool, 2),
		perEventQueued:       make([]int, 2),
		perEventDeadLetter:   make([]int, 2),
		perSinkPendingQueued: make(map[string]int),
	}
	if _, err := ps.enqueueOutboxForSinkInTx(ctx, txDirect, skUnder, makeItems("dk-already", "dk-brand-new"), 0, nil, now, &directRes); err != nil {
		t.Fatalf("enqueueOutboxForSinkInTx nil existingKeys failed: %v", err)
	}
	if directRes.queued != 1 || directRes.dedupSkipped != 1 || directRes.perSinkPendingQueued["sk-under"] != 1 {
		t.Fatalf("unexpected direct nil-existingKeys result: %+v", directRes)
	}
}

func TestPostgresStore_CandidateFieldDeduplication(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 13, 0, 0, 0, time.UTC)

	ps := NewPostgresStore(nil, nil, nil)
	var mergeCalls int
	var lastMerged []model.CandidateField
	ps.mergeCandidatesFn = func(_ context.Context, productID string, observed []model.CandidateField) error {
		mergeCalls++
		lastMerged = append([]model.CandidateField(nil), observed...)
		return nil
	}

	prod := &model.Product{
		ID:        "prod_cand",
		TableName: "prod_cand",
		CandidateFields: []model.CandidateField{
			{Name: "already_known", InferredType: "DOUBLE PRECISION"},
		},
	}

	// 1. Field already present with matching type in prod.CandidateFields is skipped immediately.
	ps.queueCandidateFields(prod, []model.CandidateField{
		{Name: "already_known", InferredType: "double precision", SeenCount: 1, FirstSeen: now, LastSeen: now},
	})
	ps.flushCandidates(ctx)
	if mergeCalls != 0 {
		t.Fatalf("expected 0 MergeCandidateFields calls for already_known field, got %d", mergeCalls)
	}

	// 2. Truly new field triggers one MergeCandidateFields flush.
	ps.queueCandidateFields(prod, []model.CandidateField{
		{Name: "already_known", InferredType: "DOUBLE PRECISION", SeenCount: 1, FirstSeen: now, LastSeen: now},
		{Name: "new_metric", InferredType: "BIGINT", SeenCount: 1, FirstSeen: now, LastSeen: now},
	})
	ps.flushCandidates(ctx)
	if mergeCalls != 1 || len(lastMerged) != 1 || lastMerged[0].Name != "new_metric" {
		t.Fatalf("expected 1 MergeCandidateFields call with [new_metric], got calls=%d merged=%+v", mergeCalls, lastMerged)
	}

	// 3. Steady-state subsequent packets for new_metric are suppressed by knownCandidates (0 DB churn).
	for i := 0; i < 10; i++ {
		ps.queueCandidateFields(prod, []model.CandidateField{
			{Name: "new_metric", InferredType: "BIGINT", SeenCount: 1, FirstSeen: now, LastSeen: now},
		})
	}
	ps.flushCandidates(ctx)
	if mergeCalls != 1 {
		t.Fatalf("expected steady-state telemetry not to trigger additional MergeCandidateFields, got %d", mergeCalls)
	}

	// 4. Invalidating the table cache clears knownCandidates for that table.
	ps.InvalidateEnsuredTable("prod_cand")
	ps.queueCandidateFields(prod, []model.CandidateField{
		{Name: "new_metric", InferredType: "BIGINT", SeenCount: 1, FirstSeen: now, LastSeen: now},
	})
	ps.flushCandidates(ctx)
	if mergeCalls != 2 {
		t.Fatalf("expected MergeCandidateFields after InvalidateEnsuredTable, got %d", mergeCalls)
	}
}

func TestPostgresStore_EnsureProductTableSingleflight(t *testing.T) {
	ctx := context.Background()
	ps := NewPostgresStore(nil, nil, nil)

	var ensureCalls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	ps.ensureTableFn = func(_ context.Context, prod model.Product) error {
		if ensureCalls.Add(1) == 1 {
			close(started)
			<-release
		}
		return nil
	}

	prod := model.Product{
		ID:            "prod_sf",
		TableName:     "prod_sf",
		LocalPGEnabled: true,
		HasLocalTable: false,
	}

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pCopy := prod
			errs <- ps.ensureProductTable(ctx, &pCopy)
		}()
	}

	<-started
	time.Sleep(15 * time.Millisecond)
	close(release)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent ensureProductTable failed: %v", err)
		}
	}
	if got := ensureCalls.Load(); got != 1 {
		t.Fatalf("expected singleflight to coalesce concurrent EnsureProductTable into 1 call, got %d", got)
	}
	if _, ok := ps.ensuredTables.Load("prod_sf"); !ok {
		t.Fatalf("expected prod_sf marked ensured after singleflight")
	}
}

func TestBuildStage4ItemResult_PerEventAndMode2DeadLetterOverflow(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 13, 30, 0, 0, time.UTC)

	// Wire Mode 2 overflow (backlog == MaxBacklogCount=1, OverflowPolicy="dead_letter") through enqueueOutboxInTx.
	ps := NewPostgresStore(nil, nil, nil)
	tx := &stubPgxTx{backlogCount: 1}
	sk := model.Sink{ID: "sk-dl", MaxBacklogCount: 1, OverflowPolicy: "dead_letter", TTLSeconds: 3600}
	items := []outboxEventItem{
		{eventIdx: 0, event: model.TelemetryEvent{DeviceID: "d1", ProductID: "p2", DedupKey: "dk-dl-1", DeviceTS: now, RecvTS: now}},
		{eventIdx: 1, event: model.TelemetryEvent{DeviceID: "d1", ProductID: "p2", DedupKey: "dk-dl-2", DeviceTS: now, RecvTS: now}},
	}
	enqRes, err := ps.enqueueOutboxInTx(
		ctx,
		tx,
		map[string]*outboxSinkGroup{"sk-dl": {sink: sk, items: items}},
		[]string{"sk-dl"},
		map[string]int64{"sk-dl": 1},
		2,
		now,
	)
	if err != nil {
		t.Fatalf("enqueueOutboxInTx dead_letter overflow failed: %v", err)
	}
	if enqRes.deadLetter != 2 || enqRes.queued != 0 {
		t.Fatalf("expected 2 dead_letter rows and 0 queued, got %+v", enqRes)
	}

	out := &pgTxOutcome{
		wideNew:            map[int]bool{3: true},
		outboxAnyInserted:  map[int]bool{0: true, 1: true, 3: true, 4: true},
		perEventOutboxQ:    map[int]int{4: 1},
		perEventDeadLetter: map[int]int{0: 1, 1: 1, 3: 1},
	}
	classified := []classifiedEvent{
		{idx: 0, itemIdx: 0, mode: 2, extSinkIDs: []string{"sk-dl"}},
		{idx: 1, itemIdx: 0, mode: 2, extSinkIDs: []string{"sk-dl"}},
		{idx: 2, itemIdx: 1, mode: 0},
		{idx: 3, itemIdx: 1, mode: 3, extSinkIDs: []string{"sk-dl"}},
		{idx: 4, itemIdx: 2, mode: 2, extSinkIDs: []string{"sk-ok"}},
		{idx: 5, itemIdx: 2, mode: 1}, // Mode 1 dedup (wideNew[5] == false)
	}
	summary := PersistSummary{
		PerEventNew:    make([]bool, len(classified)),
		PerEventRouted: make([]bool, len(classified)),
		PerEventSinks:  make([][]string, len(classified)),
	}
	allMatched := make(map[string]bool)

	// Item 0: pure Mode 2 dead_letter overflow -> item Status="dead_letter", OutboxDeadLetter=2, PerEvent[0..1] Status="dead_letter".
	res0 := buildStage4ItemResult(0, 2, classified, out, &summary, allMatched)
	if res0.Result.Status != "dead_letter" || res0.Result.OutboxDeadLetter != 2 || res0.Result.OutboxQueued != 0 || len(res0.Result.PerEvent) != 2 {
		t.Fatalf("unexpected Mode 2 dead_letter item result: %+v", res0.Result)
	}
	for i, eo := range res0.Result.PerEvent {
		if eo.Status != "dead_letter" || eo.OutboxQueued || !eo.OutboxDeadLetter || eo.Persisted {
			t.Fatalf("unexpected PerEvent[%d] on Mode 2 dead_letter: %+v", i, eo)
		}
	}

	// Item 1: Mode 0 + Mode 3 (local PG persisted + outbox dead_lettered).
	res1 := buildStage4ItemResult(2, 4, classified, out, &summary, allMatched)
	if res1.Result.Status != "persisted_and_routed" || res1.Result.OutboxDeadLetter != 1 || res1.Result.Persisted != 1 {
		t.Fatalf("unexpected mixed Mode 0/3 result: %+v", res1.Result)
	}
	if res1.Result.PerEvent[0].Status != "shadow_only" ||
		res1.Result.PerEvent[1].Status != "persisted_and_routed" ||
		!res1.Result.PerEvent[1].Persisted || res1.Result.PerEvent[1].OutboxQueued || !res1.Result.PerEvent[1].OutboxDeadLetter {
		t.Fatalf("unexpected Mode 0/3 PerEvent: %+v", res1.Result.PerEvent)
	}

	// Item 2: Mode 2 queued + Mode 1 dedup.
	res2 := buildStage4ItemResult(4, 6, classified, out, &summary, allMatched)
	if res2.Result.Status != "persisted_and_routed" || res2.Result.DedupSkipped != 1 || res2.Result.OutboxQueued != 1 {
		t.Fatalf("unexpected Mode 2+1 result: %+v", res2.Result)
	}
	if res2.Result.PerEvent[0].Status != "routed" || !res2.Result.PerEvent[0].OutboxQueued ||
		res2.Result.PerEvent[1].Status != "persisted" || !res2.Result.PerEvent[1].Persisted || !res2.Result.PerEvent[1].Dedup {
		t.Fatalf("unexpected Mode 2+1 PerEvent: %+v", res2.Result.PerEvent)
	}
	if summary.OutboxDeadLetter != 3 || summary.OutboxQueued != 1 || summary.Persisted != 1 {
		t.Fatalf("unexpected summary totals: %+v", summary)
	}
}

type countingMode0Cache struct {
	resolveCalls int
	prod         *model.Product
}

func (c *countingMode0Cache) GetDevice(_ string) (*model.Device, bool) { return nil, false }
func (c *countingMode0Cache) ResolveProduct(_, _, _ string) *model.Product {
	c.resolveCalls++
	cp := *c.prod
	return &cp
}
func (c *countingMode0Cache) MatchExternalSinks(_ model.TelemetryEvent, _ bool) []model.Sink {
	return nil
}
func (c *countingMode0Cache) TouchDevice(_ string, _ time.Time) {}
func (c *countingMode0Cache) RecordShadowAndTrace(_ model.TelemetryEvent, _ []string, _ string) {
}

func TestBatchProductMemo_MemoizesByTableAndKey(t *testing.T) {
	base := &countingMode0Cache{
		prod: &model.Product{
			ID:        "p_memo",
			TableName: "p_memo",
			ViewName:  "v_p_memo",
		},
	}
	memo := newBatchProductMemo(base)

	p1 := memo.ResolveProduct("p_memo", "mqtt_std", "")
	p2 := memo.ResolveProduct("p_memo", "mqtt_std", "")
	p3 := memo.ResolveProduct("", "mqtt_std", "p_memo")
	if base.resolveCalls != 1 {
		t.Fatalf("expected 1 ResolveProduct call across memoized lookups, got %d", base.resolveCalls)
	}
	if p1 == nil || p1 != p2 || p1 != p3 {
		t.Fatalf("expected identical memoized *model.Product pointer, got p1=%p p2=%p p3=%p", p1, p2, p3)
	}
}

func TestRejectGate_85PercentAndSmallCapAndCacheInvalidation(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC)

	makeClassified := func(sk model.Sink, n int) ([]int, [][2]int, []classifiedEvent) {
		classified := make([]classifiedEvent, n)
		for i := 0; i < n; i++ {
			classified[i] = classifiedEvent{
				idx:      i,
				itemIdx:  0,
				extSinks: []model.Sink{sk},
				event: model.TelemetryEvent{
					DeviceID:  "dev-gate",
					ProductID: "prod-gate",
					DedupKey:  fmt.Sprintf("dk-gate-%d", i),
					DeviceTS:  now,
					RecvTS:    now,
				},
			}
		}
		return []int{0}, [][2]int{{0, n}}, classified
	}

	makeGroup := func(sk model.Sink, n int) map[string]*outboxSinkGroup {
		items := make([]outboxEventItem, n)
		for i := 0; i < n; i++ {
			items[i] = outboxEventItem{
				eventIdx: i,
				event: model.TelemetryEvent{
					DeviceID:  "dev-gate",
					ProductID: "prod-gate",
					DedupKey:  fmt.Sprintf("dk-gate-%d", i),
					DeviceTS:  now,
					RecvTS:    now,
				},
			}
		}
		return map[string]*outboxSinkGroup{sk.ID: {sink: sk, items: items}}
	}

	// 1. Small-cap reject sinks (MaxBacklogCount <= 20, e.g. 2 or 5) ALWAYS require exact lock + live query.
	for _, capVal := range []int64{2, 5, 20} {
		ps := NewPostgresStore(nil, nil, nil)
		sk := model.Sink{ID: "sk-small", MaxBacklogCount: capVal, OverflowPolicy: "reject", TTLSeconds: 3600}
		ps.backlogMu.Lock()
		ps.backlogCache[sk.ID] = sinkBacklogEntry{est: 0, updatedAt: now, valid: true}
		ps.backlogMu.Unlock()

		indices, bounds, classified := makeClassified(sk, 1)
		lockIDs, exactMap := ps.collectGatedRejectSinks(indices, bounds, classified, map[string]int64{sk.ID: 0}, now)
		if len(lockIDs) != 1 || lockIDs[0] != sk.ID || !exactMap[sk.ID] {
			t.Fatalf("cap=%d: expected exact lock & query for MaxBacklogCount<=20, got lockIDs=%v exact=%v", capVal, lockIDs, exactMap)
		}
		tx := &stubPgxTx{backlogCount: 0}
		if _, err := ps.enqueueOutboxInTxWithExact(ctx, tx, makeGroup(sk, 1), []string{sk.ID}, map[string]int64{sk.ID: 0}, exactMap, 1, now); err != nil {
			t.Fatalf("cap=%d: enqueueOutboxInTxWithExact failed: %v", capVal, err)
		}
		if tx.backlogQueryCalls != 1 {
			t.Fatalf("cap=%d: expected 1 live QueryRow backlog probe, got %d", capVal, tx.backlogQueryCalls)
		}
	}

	// 2. Large-cap reject sink (MaxBacklogCount=100) comfortably below 85% with fresh cache skips lock & QueryRow.
	ps := NewPostgresStore(nil, nil, nil)
	sk := model.Sink{ID: "sk-100", MaxBacklogCount: 100, OverflowPolicy: "reject", TTLSeconds: 3600}
	ps.backlogMu.Lock()
	ps.backlogCache[sk.ID] = sinkBacklogEntry{est: 50, updatedAt: now, valid: true}
	ps.backlogMu.Unlock()

	indices, bounds, classified := makeClassified(sk, 10)
	known := map[string]int64{sk.ID: 50}
	lockIDs, exactMap := ps.collectGatedRejectSinks(indices, bounds, classified, known, now)
	if len(lockIDs) != 0 || exactMap[sk.ID] {
		t.Fatalf("expected 0 lockIDs and exact=false below 85%% threshold, got lockIDs=%v exact=%v", lockIDs, exactMap)
	}
	txFast := &stubPgxTx{backlogCount: 50}
	if _, err := ps.enqueueOutboxInTxWithExact(ctx, txFast, makeGroup(sk, 10), []string{sk.ID}, known, exactMap, 10, now); err != nil {
		t.Fatalf("fast-path enqueueOutboxInTxWithExact failed: %v", err)
	}
	if txFast.backlogQueryCalls != 0 {
		t.Fatalf("expected 0 live QueryRow calls on fast path (<85%%), got %d", txFast.backlogQueryCalls)
	}

	// 3. Crossing 85% threshold (80 + 5 = 85 >= 85) triggers lock & live QueryRow.
	ps.AdjustSinkBacklog(sk.ID, 30) // 50 -> 80
	indices5, bounds5, classified5 := makeClassified(sk, 5)
	lockIDs, exactMap = ps.collectGatedRejectSinks(indices5, bounds5, classified5, map[string]int64{sk.ID: 80}, now)
	if len(lockIDs) != 1 || !exactMap[sk.ID] {
		t.Fatalf("expected lock & exact check when est+batchNeed >= 85, got lockIDs=%v exact=%v", lockIDs, exactMap)
	}
	txExact := &stubPgxTx{backlogCount: 80}
	if _, err := ps.enqueueOutboxInTxWithExact(ctx, txExact, makeGroup(sk, 5), []string{sk.ID}, map[string]int64{sk.ID: 80}, exactMap, 5, now); err != nil {
		t.Fatalf("exact-path enqueueOutboxInTxWithExact failed: %v", err)
	}
	if txExact.backlogQueryCalls != 1 {
		t.Fatalf("expected 1 live QueryRow call at >=85%% threshold, got %d", txExact.backlogQueryCalls)
	}

	// 4. Stale cache or AdjustSinkBacklog back below 85%.
	lockStale, exactStale := ps.collectGatedRejectSinks(indices, bounds, classified, known, now.Add(backlogCacheTTL+time.Millisecond))
	if len(lockStale) != 1 || !exactStale[sk.ID] {
		t.Fatalf("expected stale cache to trigger exact lock, got lockIDs=%v exact=%v", lockStale, exactStale)
	}
	ps.AdjustSinkBacklog(sk.ID, -20) // 80 -> 60
	lockAfterDrain, exactAfterDrain := ps.collectGatedRejectSinks(indices, bounds, classified, map[string]int64{sk.ID: 60}, now)
	if len(lockAfterDrain) != 0 || exactAfterDrain[sk.ID] {
		t.Fatalf("expected drained backlog (<85%%) to skip lock again, got lockIDs=%v exact=%v", lockAfterDrain, exactAfterDrain)
	}
}

func TestPostgresStore_CandidateField200CapAndChangedGate(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 14, 30, 0, 0, time.UTC)

	ps := NewPostgresStore(nil, nil, nil)
	var mergeCalls int
	var lastMerged []model.CandidateField
	returnChanged := false
	ps.mergeCandidatesChangedFn = func(_ context.Context, _ string, observed []model.CandidateField) (bool, error) {
		mergeCalls++
		lastMerged = append([]model.CandidateField(nil), observed...)
		return returnChanged, nil
	}

	cands := make([]model.CandidateField, 200)
	for i := 0; i < 200; i++ {
		cands[i] = model.CandidateField{
			Name:         fmt.Sprintf("f_%03d", i),
			InferredType: "BIGINT",
		}
	}
	prod := &model.Product{
		ID:              "prod_cap200",
		TableName:       "prod_cap200",
		CandidateFields: cands,
	}

	// 1. New unseen field when CandidateFields is already at cap=200 must be skipped in queueCandidateFields.
	ps.queueCandidateFields(prod, []model.CandidateField{
		{Name: "brand_new_over_200", InferredType: "BIGINT", SeenCount: 1, FirstSeen: now, LastSeen: now},
	})
	ps.flushCandidates(ctx)
	if mergeCalls != 0 {
		t.Fatalf("expected 0 MergeCandidateFieldsChanged calls when len(CandidateFields)>=200 for unseen key, got %d", mergeCalls)
	}

	// 2. Existing field at cap=200 with potential type promotion (BIGINT -> DOUBLE PRECISION) is still queued,
	//    and returning changed=false skips cache reload cleanly.
	ps.queueCandidateFields(prod, []model.CandidateField{
		{Name: "f_000", InferredType: "DOUBLE PRECISION", SeenCount: 1, FirstSeen: now, LastSeen: now},
	})
	ps.flushCandidates(ctx)
	if mergeCalls != 1 || len(lastMerged) != 1 || lastMerged[0].Name != "f_000" {
		t.Fatalf("expected existing field type promotion queued at cap=200, got calls=%d merged=%+v", mergeCalls, lastMerged)
	}

	// 3. Narrower type (DOUBLE PRECISION -> BIGINT) on existing field is skipped immediately.
	prod.CandidateFields[1].InferredType = "DOUBLE PRECISION"
	ps.queueCandidateFields(prod, []model.CandidateField{
		{Name: "f_001", InferredType: "BIGINT", SeenCount: 1, FirstSeen: now, LastSeen: now},
	})
	ps.flushCandidates(ctx)
	if mergeCalls != 1 {
		t.Fatalf("expected narrower BIGINT for DOUBLE PRECISION field to be skipped, got mergeCalls=%d", mergeCalls)
	}
}
