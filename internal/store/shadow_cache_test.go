package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"iot-hub/internal/model"
)

func TestCacheShadowMergeAndReservedFilter(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	t1 := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(5 * time.Second)

	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-shadow-1",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		DedupKey:  "k1",
		DeviceTS:  t1,
		RecvTS:    t1,
		Fields: map[string]any{
			"temp":      24.5,
			"humidity":  61.2,
			"device_id": "spoof",
			"extra":     "ignored",
		},
	}, []string{"sink-1"}, "routed")

	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-shadow-1",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		DedupKey:  "k2",
		DeviceTS:  t2,
		RecvTS:    t2,
		Fields: map[string]any{
			"temp":    25.8,
			"voltage": 220.1,
		},
	}, []string{"sink-1"}, "routed")

	shadow, updatedAt := c.GetDeviceShadow("dev-shadow-1")
	if updatedAt == nil || !updatedAt.Equal(t2) {
		t.Fatalf("expected updatedAt=%v, got %v", t2, updatedAt)
	}
	if shadow["temp"] != 25.8 {
		t.Fatalf("expected merged temp=25.8, got %v", shadow["temp"])
	}
	if shadow["humidity"] != 61.2 {
		t.Fatalf("expected retained humidity=61.2, got %v", shadow["humidity"])
	}
	if shadow["voltage"] != 220.1 {
		t.Fatalf("expected added voltage=220.1, got %v", shadow["voltage"])
	}
	if _, ok := shadow["device_id"]; ok {
		t.Fatalf("reserved field device_id should not enter shadow")
	}
	if _, ok := shadow["extra"]; ok {
		t.Fatalf("reserved field extra should not enter shadow")
	}

	// Mutating returned shadow map must not mutate cache state
	shadow["temp"] = 999.9
	shadow2, _ := c.GetDeviceShadow("dev-shadow-1")
	if shadow2["temp"] != 25.8 {
		t.Fatalf("cache shadow was mutated externally: got %v", shadow2["temp"])
	}
}

func TestCacheTraceCapsAndOrder(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	base := time.Date(2026, 12, 8, 11, 0, 0, 0, time.UTC)

	// 30 events for dev-a -> per-device cap must stay at 20, newest first
	for i := 1; i <= 30; i++ {
		ts := base.Add(time.Duration(i) * time.Second)
		c.RecordShadowAndTrace(model.TelemetryEvent{
			DeviceID:  "dev-a",
			ProductID: "dtu_temperature",
			Protocol:  "http",
			DedupKey:  fmt.Sprintf("a-%d", i),
			DeviceTS:  ts,
			RecvTS:    ts,
			Fields:    map[string]any{"seq": i},
		}, nil, "unrouted_shadow_only")
	}

	devTraces := c.GetDeviceTraces("dev-a", 50)
	if len(devTraces) != 20 {
		t.Fatalf("expected 20 per-device traces, got %d", len(devTraces))
	}
	if devTraces[0].DedupKey != "a-30" || devTraces[19].DedupKey != "a-11" {
		t.Fatalf("unexpected per-device trace order/window: first=%s last=%s", devTraces[0].DedupKey, devTraces[19].DedupKey)
	}

	// Add 95 more events across other devices (total 125) -> global cap must stay at 100
	for i := 1; i <= 95; i++ {
		ts := base.Add(time.Duration(30+i) * time.Second)
		c.RecordShadowAndTrace(model.TelemetryEvent{
			DeviceID:  fmt.Sprintf("dev-b-%d", i%5),
			ProductID: "sensor_env",
			Protocol:  "mqtt_std",
			DedupKey:  fmt.Sprintf("g-%d", i),
			DeviceTS:  ts,
			RecvTS:    ts,
			Fields:    map[string]any{"temp": 20 + i},
		}, []string{"s1"}, "routed")
	}

	global := c.GetRecentTraces("", 200)
	if len(global) != 100 {
		t.Fatalf("expected 100 global traces, got %d", len(global))
	}
	if global[0].DedupKey != "g-95" {
		t.Fatalf("expected newest global trace g-95, got %s", global[0].DedupKey)
	}
}

func TestCacheUnroutedDevicesClearedWhenRouteAdded(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	c.mu.Lock()
	c.devices["dev-unrouted"] = model.Device{
		ID:        "dev-unrouted",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		Status:    "active",
	}
	c.mu.Unlock()

	now := time.Now().UTC()
	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-unrouted",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		DedupKey:  "u-1",
		DeviceTS:  now,
		RecvTS:    now,
		Fields:    map[string]any{"temp": 22.0},
	}, nil, "unrouted_shadow_only")

	ids := c.UnroutedDeviceIDs()
	if len(ids) != 1 || ids[0] != "dev-unrouted" {
		t.Fatalf("expected [dev-unrouted], got %v", ids)
	}
	if c.UnroutedDevicesCount() != 1 {
		t.Fatalf("expected UnroutedDevicesCount=1, got %d", c.UnroutedDevicesCount())
	}

	// Inject matching sink & route and verify dynamic re-evaluation clears unrouted status
	c.mu.Lock()
	c.sinks["pg-wide"] = model.Sink{ID: "pg-wide", Name: "PG Wide", Type: "pg_local_wide", Enabled: true}
	c.routes = []model.Route{{
		ID:        "r-dtu",
		Name:      "DTU to PG",
		ProductID: "dtu_temperature",
		SinkID:    "pg-wide",
		Enabled:   true,
		Priority:  10,
	}}
	c.mu.Unlock()

	if !c.HasEnabledSinkType("pg_local_wide") || !c.HasEnabledSinkType("local_pg") {
		t.Fatalf("expected HasEnabledSinkType to match pg_local_wide family")
	}

	idsAfter := c.UnroutedDeviceIDs()
	if len(idsAfter) != 0 {
		t.Fatalf("expected unrouted list to clear dynamically after matching route added, got %v", idsAfter)
	}
	if c.UnroutedDevicesCount() != 0 {
		t.Fatalf("expected UnroutedDevicesCount=0, got %d", c.UnroutedDevicesCount())
	}
}

func TestCacheUnroutedClearedWhenLocalPGEnabled(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	c.mu.Lock()
	c.products["prod_m1"] = model.Product{
		ID:             "prod_m1",
		Name:           "Mode1 Test",
		TableName:      "prod_m1",
		ViewName:       "v_prod_m1",
		LocalPGEnabled: false,
	}
	c.productsByTable["prod_m1"] = c.products["prod_m1"]
	c.devices["dev-m1"] = model.Device{
		ID:        "dev-m1",
		ProductID: "prod_m1",
		Protocol:  "mqtt_std",
		Status:    "active",
	}
	c.mu.Unlock()

	now := time.Now().UTC()
	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-m1",
		ProductID: "prod_m1",
		Protocol:  "mqtt_std",
		DedupKey:  "m1-u-1",
		DeviceTS:  now,
		RecvTS:    now,
		Fields:    map[string]any{"temp": 21.5},
	}, nil, "unrouted_shadow_only")

	if c.UnroutedDevicesCount() != 1 {
		t.Fatalf("expected 1 unrouted device before enabling local_pg_enabled, got %d", c.UnroutedDevicesCount())
	}

	// Enable local_pg_enabled on the product without adding any external routes.
	c.mu.Lock()
	p := c.products["prod_m1"]
	p.LocalPGEnabled = true
	c.products["prod_m1"] = p
	c.productsByTable[p.TableName] = p
	c.mu.Unlock()

	if c.UnroutedDevicesCount() != 0 {
		t.Fatalf("expected unrouted device cleared immediately when local_pg_enabled=true, got %v", c.UnroutedDeviceIDs())
	}

	// Verify MarkProductLocalTableExists updates in-memory product snapshot.
	c.MarkProductLocalTableExists("prod_m1")
	gotProd, ok := c.GetProduct("prod_m1")
	if !ok || !gotProd.HasLocalTable {
		t.Fatalf("expected HasLocalTable=true after MarkProductLocalTableExists, got %+v", gotProd)
	}

	// Verify local_pg_only trace sets LocalPGPersisted=true and never marks device unrouted.
	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-m1",
		ProductID: "prod_m1",
		Protocol:  "mqtt_std",
		DedupKey:  "m1-p-2",
		DeviceTS:  now.Add(time.Second),
		RecvTS:    now.Add(time.Second),
		Fields:    map[string]any{"temp": 22.0},
	}, nil, "local_pg_only")

	traces := c.GetDeviceTraces("dev-m1", 5)
	if len(traces) == 0 || !traces[0].LocalPGPersisted || traces[0].RouteStatus != "local_pg_only" {
		t.Fatalf("unexpected local_pg_only trace: %+v", traces)
	}
	if c.UnroutedDevicesCount() != 0 {
		t.Fatalf("local_pg_only must not add device to unroutedDevices")
	}
}

type testReversibleKMS struct{}

func (t testReversibleKMS) Suite() string { return "test-kms" }
func (t testReversibleKMS) Encrypt(plaintext []byte) (string, error) {
	return "v1:gcm:" + string(plaintext), nil
}
func (t testReversibleKMS) Decrypt(encoded string) ([]byte, error) {
	if !strings.HasPrefix(encoded, "v1:gcm:") {
		return nil, fmt.Errorf("bad prefix")
	}
	return []byte(strings.TrimPrefix(encoded, "v1:gcm:")), nil
}

func TestCacheSecondaryIndexesAndLookup(t *testing.T) {
	st := New(nil, testReversibleKMS{}, "iot_reader")
	c := NewCache(st, 2*time.Minute)

	c.UpsertDeviceLocal(model.Device{
		ID:            "dev-tb-1",
		ProductID:     "dtu_temperature",
		ProductKey:    "pk001",
		Protocol:      "mqtt_std",
		Status:        "active",
		SecretEnc:     "v1:gcm:sec-primary-1",
		PrevSecretEnc: "v1:gcm:sec-prev-1",
	})

	sumPrimary := sha256.Sum256([]byte("sec-primary-1"))
	sumPrev := sha256.Sum256([]byte("sec-prev-1"))

	gotPrimary := c.LookupDevicesBySecretHash(hex.EncodeToString(sumPrimary[:]))
	if len(gotPrimary) != 1 || gotPrimary[0].ID != "dev-tb-1" {
		t.Fatalf("expected dev-tb-1 via primary secret hash, got %+v", gotPrimary)
	}
	gotPrev := c.LookupDevicesBySecretHash(hex.EncodeToString(sumPrev[:]))
	if len(gotPrev) != 1 || gotPrev[0].ID != "dev-tb-1" {
		t.Fatalf("expected dev-tb-1 via prev secret hash, got %+v", gotPrev)
	}

	if d, ok := c.LookupDeviceByProductKeyPrefix("pk001dev-tb-1"); !ok || d.ID != "dev-tb-1" {
		t.Fatalf("expected LookupDeviceByProductKeyPrefix without underscore to match dev-tb-1, got ok=%v d=%+v", ok, d)
	}
	if d, ok := c.LookupDeviceByProductKeyPrefix("pk001_dev-tb-1"); !ok || d.ID != "dev-tb-1" {
		t.Fatalf("expected LookupDeviceByProductKeyPrefix with underscore to match dev-tb-1, got ok=%v d=%+v", ok, d)
	}

	// Rotate secret: old prev must be evicted, new primary indexed.
	c.UpsertDeviceLocal(model.Device{
		ID:            "dev-tb-1",
		ProductID:     "dtu_temperature",
		ProductKey:    "pk002",
		Protocol:      "mqtt_std",
		Status:        "active",
		SecretEnc:     "v1:gcm:sec-primary-2",
		PrevSecretEnc: "v1:gcm:sec-primary-1",
	})
	if len(c.LookupDevicesBySecretHash(hex.EncodeToString(sumPrev[:]))) != 0 {
		t.Fatalf("expected old prev secret hash to be removed after rotation")
	}
	if _, ok := c.LookupDeviceByProductKeyPrefix("pk001dev-tb-1"); ok {
		t.Fatalf("expected old product key prefix to be removed after update")
	}
	sumPrimary2 := sha256.Sum256([]byte("sec-primary-2"))
	if got := c.LookupDevicesBySecretHash(hex.EncodeToString(sumPrimary2[:])); len(got) != 1 || got[0].ID != "dev-tb-1" {
		t.Fatalf("expected new primary secret hash indexed, got %+v", got)
	}

	// DeleteDeviceLocal must evict all index entries.
	c.DeleteDeviceLocal("dev-tb-1")
	if len(c.LookupDevicesBySecretHash(hex.EncodeToString(sumPrimary2[:]))) != 0 {
		t.Fatalf("expected secret hash index cleared after DeleteDeviceLocal")
	}
	if _, ok := c.LookupDeviceByProductKeyPrefix("pk002dev-tb-1"); ok {
		t.Fatalf("expected product key prefix index cleared after DeleteDeviceLocal")
	}
}

func TestCacheShadow64ShardConcurrency(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	base := time.Date(2026, 12, 9, 8, 0, 0, 0, time.UTC)

	for i := 0; i < 4; i++ {
		c.UpsertDeviceLocal(model.Device{
			ID:        fmt.Sprintf("dev-reg-%d", i),
			ProductID: "dtu_temperature",
			Status:    "active",
		})
	}

	const workers = 16
	const iters = 50
	var wg sync.WaitGroup
	wg.Add(workers)

	for w := 0; w < workers; w++ {
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				ts := base.Add(time.Duration(workerID*iters+i) * time.Millisecond)
				if workerID%2 == 0 {
					regID := fmt.Sprintf("dev-reg-%d", (workerID+i)%4)
					c.RecordShadowAndTrace(model.TelemetryEvent{
						DeviceID:  regID,
						ProductID: "dtu_temperature",
						Protocol:  "mqtt_std",
						DedupKey:  fmt.Sprintf("k-reg-%d-%d", workerID, i),
						DeviceTS:  ts,
						RecvTS:    ts,
						Fields:    map[string]any{"temp": float64(workerID*100 + i)},
					}, []string{"pg_local_wide"}, "local_pg_only")

					unregID := fmt.Sprintf("dev-unreg-%d", (workerID*7+i)%12)
					c.RecordShadowAndTrace(model.TelemetryEvent{
						DeviceID:  unregID,
						ProductID: "dtu_temperature",
						Protocol:  "mqtt_std",
						DedupKey:  fmt.Sprintf("k-unreg-%d-%d", workerID, i),
						DeviceTS:  ts,
						RecvTS:    ts,
						Fields:    map[string]any{"temp": float64(i)},
					}, nil, "unrouted_shadow_only")
				} else {
					regID := fmt.Sprintf("dev-reg-%d", (workerID+i)%4)
					_, _ = c.GetDeviceShadow(regID)
					_ = c.GetDeviceTraces(regID, 10)
					_ = c.GetRecentTraces("", 20)
					_ = c.UnroutedDeviceIDs()
					if i%10 == 0 {
						c.EvictDevices(fmt.Sprintf("dev-ephem-%d", workerID))
					}
				}
			}
		}(w)
	}
	wg.Wait()

	if traces := c.GetRecentTraces("", 200); len(traces) > 100 {
		t.Fatalf("expected global trace ring capped at <=100, got %d", len(traces))
	}
	if devTraces := c.GetDeviceTraces("dev-reg-0", 50); len(devTraces) > 20 {
		t.Fatalf("expected per-device trace ring capped at <=20, got %d", len(devTraces))
	}
	shadow, updated := c.GetDeviceShadow("dev-reg-0")
	if len(shadow) == 0 || updated == nil {
		t.Fatalf("expected dev-reg-0 shadow and updated timestamp to be populated")
	}
	if _, ok := shadow["temp"]; !ok {
		t.Fatalf("expected dev-reg-0 shadow to contain temp metric, got %#v", shadow)
	}
}

func TestCacheShadowEvictionCap(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	c.maxShadowPerShard = 4
	base := time.Date(2026, 12, 9, 9, 0, 0, 0, time.UTC)

	var sameShardIDs []string
	for i := 0; len(sameShardIDs) < 6; i++ {
		cand := fmt.Sprintf("evict-shard0-%d", i)
		if shadowShardIdx(cand) == 0 {
			sameShardIDs = append(sameShardIDs, cand)
		}
	}

	// First two devices are registered; next four are unregistered.
	for _, id := range sameShardIDs[:2] {
		c.UpsertDeviceLocal(model.Device{
			ID:        id,
			ProductID: "dtu_temperature",
			Status:    "active",
		})
	}

	for idx, id := range sameShardIDs {
		ts := base.Add(time.Duration(idx) * time.Second)
		routeStatus := "unrouted_shadow_only"
		if idx < 2 {
			routeStatus = "local_pg_only"
		}
		c.RecordShadowAndTrace(model.TelemetryEvent{
			DeviceID:  id,
			ProductID: "dtu_temperature",
			Protocol:  "mqtt_std",
			DedupKey:  fmt.Sprintf("ev-%d", idx),
			DeviceTS:  ts,
			RecvTS:    ts,
			Fields:    map[string]any{"v": float64(idx)},
		}, nil, routeStatus)
	}

	sh := &c.shadowShards[0]
	sh.mu.RLock()
	shadowCount := len(sh.shadows)
	unroutedCount := len(sh.unroutedDevices)
	sh.mu.RUnlock()

	if shadowCount > 4 {
		t.Fatalf("expected shard 0 shadow count <= 4, got %d", shadowCount)
	}
	if unroutedCount > 4 {
		t.Fatalf("expected shard 0 unrouted count <= 4, got %d", unroutedCount)
	}
	for _, regID := range sameShardIDs[:2] {
		if shadow, updated := c.GetDeviceShadow(regID); len(shadow) == 0 || updated == nil {
			t.Fatalf("expected registered device %s to be preserved over unregistered eviction", regID)
		}
	}
	if gotUnrouted := len(c.UnroutedDeviceIDs()); gotUnrouted > 4 {
		t.Fatalf("expected total unrouted devices <= 4, got %d", gotUnrouted)
	}
}

func TestCacheProductRoutingSummaryAndEffectiveMode(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	c.mu.Lock()
	c.products["p_shadow"] = model.Product{ID: "p_shadow", Name: "Shadow", TableName: "p_shadow", ViewName: "v_p_shadow", LocalPGEnabled: false}
	c.products["p_local"] = model.Product{ID: "p_local", Name: "Local", TableName: "p_local", ViewName: "v_p_local", LocalPGEnabled: true, HasLocalTable: true}
	c.products["p_ext_full"] = model.Product{ID: "p_ext_full", Name: "ExtFull", TableName: "p_ext_full", ViewName: "v_p_ext_full", LocalPGEnabled: false}
	c.products["p_dual_scoped"] = model.Product{ID: "p_dual_scoped", Name: "DualScoped", TableName: "p_dual_scoped", ViewName: "v_p_dual_scoped", LocalPGEnabled: true, HasLocalTable: true}
	c.devices["dev-scoped-1"] = model.Device{ID: "dev-scoped-1", ProductID: "p_dual_scoped", GroupID: "grp-a", Protocol: "mqtt_std", Status: "active"}
	c.devices["dev-scoped-2"] = model.Device{ID: "dev-scoped-2", ProductID: "p_dual_scoped", GroupID: "grp-b", Protocol: "mqtt_std", Status: "active"}
	c.sinks["sk-kafka"] = model.Sink{ID: "sk-kafka", Name: "Kafka", Type: "kafka", Enabled: true}
	c.sinks["sk-legacy-on"] = model.Sink{ID: "sk-legacy-on", Name: "LegacyPG", Type: "pg_local_wide", Enabled: true}
	c.sinks["sk-legacy-off"] = model.Sink{ID: "sk-legacy-off", Name: "LegacyPGOff", Type: "local_pg", Enabled: false}
	c.routes = []model.Route{
		{ID: "r-full", ProductID: "p_ext_full", SinkID: "sk-kafka", Enabled: true, Priority: 10},
		{ID: "r-scoped", ProductID: "p_dual_scoped", GroupID: "grp-a", SinkID: "sk-kafka", Enabled: true, Priority: 20},
		{ID: "r-legacy", ProductID: "p_dual_scoped", SinkID: "sk-legacy-on", Enabled: true, Priority: 30},
	}
	c.mu.Unlock()

	if s := c.ProductRoutingSummary("p_shadow"); s.StorageMode != "shadow_only" || s.ExternalRouteCount != 0 || s.HasFullExternalCoverage {
		t.Fatalf("unexpected p_shadow summary: %+v", s)
	}
	if s := c.ProductRoutingSummary("p_local"); s.StorageMode != "local_pg_only" || s.ExternalRouteCount != 0 {
		t.Fatalf("unexpected p_local summary: %+v", s)
	}
	if s := c.ProductRoutingSummary("p_ext_full"); s.StorageMode != "external_only" || s.ExternalRouteCount != 1 || !s.HasFullExternalCoverage || s.HasScopedOnlyRoutes || len(s.ExternalSinks) != 1 {
		t.Fatalf("unexpected p_ext_full summary: %+v", s)
	}
	if s := c.ProductRoutingSummary("p_dual_scoped"); s.StorageMode != "local_pg_and_external" || s.ExternalRouteCount != 1 || s.HasFullExternalCoverage || !s.HasScopedOnlyRoutes {
		t.Fatalf("unexpected p_dual_scoped summary: %+v", s)
	}

	// Anti-double-write: MatchExternalSinks(..., true) must exclude pg_local_wide while keeping kafka.
	evDual := model.TelemetryEvent{DeviceID: "dev-scoped-1", ProductID: "p_dual_scoped", Protocol: "mqtt_std"}
	extOnly := c.MatchExternalSinks(evDual, true)
	if len(extOnly) != 1 || extOnly[0].ID != "sk-kafka" {
		t.Fatalf("expected MatchExternalSinks(excludeLocalPGWide=true) to return only sk-kafka, got %+v", extOnly)
	}
	withLegacy := c.MatchExternalSinks(evDual, false)
	if len(withLegacy) != 2 {
		t.Fatalf("expected MatchExternalSinks(excludeLocalPGWide=false) to include legacy sink, got %+v", withLegacy)
	}

	// Device effective mode distinguishes grp-a (dual) vs grp-b (local_pg_only).
	m1, s1 := c.EffectiveDeviceMode(c.devices["dev-scoped-1"])
	if m1 != "local_pg_and_external" || len(s1) != 1 || s1[0].ID != "sk-kafka" {
		t.Fatalf("unexpected dev-scoped-1 effective mode=%s sinks=%+v", m1, s1)
	}
	m2, s2 := c.EffectiveDeviceMode(c.devices["dev-scoped-2"])
	if m2 != "local_pg_only" || len(s2) != 0 {
		t.Fatalf("unexpected dev-scoped-2 effective mode=%s sinks=%+v", m2, s2)
	}

	// Overview summary splits total legacy sinks (2) vs active legacy routes (1).
	ov := c.StorageOverview()
	if ov.LocalPGProductsCount != 2 || ov.LocalPGTablesCount != 2 || ov.ActiveExternalRoutesCount != 2 || ov.LegacyLocalPGSinksCount != 2 || ov.LegacyLocalPGActiveRoutes != 1 {
		t.Fatalf("unexpected StorageOverview: %+v", ov)
	}
}

func TestCacheDeltaDirtyShadows(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	t1 := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(2 * time.Second)
	t3 := t1.Add(4 * time.Second)

	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-delta-1",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		DedupKey:  "d1",
		DeviceTS:  t1,
		RecvTS:    t1,
		Fields:    map[string]any{"temp": 26.5, "humidity": 55.0},
	}, []string{"s1"}, "routed")

	c.shadowMu.RLock()
	dirty1 := c.dirtyShadows["dev-delta-1"]
	c.shadowMu.RUnlock()
	if len(dirty1.Reported) != 2 || dirty1.Reported["temp"] != 26.5 || dirty1.Reported["humidity"] != 55.0 {
		t.Fatalf("expected initial dirty delta to contain temp and humidity, got %+v", dirty1.Reported)
	}

	// Simulate flushTouches draining dirtyShadows.
	c.shadowMu.Lock()
	c.dirtyShadows = make(map[string]DeviceShadowUpdate)
	c.shadowMu.Unlock()

	// Partial reports after flush must accumulate ONLY delta keys since last flush.
	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-delta-1",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		DedupKey:  "d2",
		DeviceTS:  t2,
		RecvTS:    t2,
		Fields:    map[string]any{"pressure": 101.3},
	}, []string{"s1"}, "routed")
	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-delta-1",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		DedupKey:  "d3",
		DeviceTS:  t3,
		RecvTS:    t3,
		Fields:    map[string]any{"wind": 4.2},
	}, []string{"s1"}, "routed")

	c.shadowMu.RLock()
	dirty2 := c.dirtyShadows["dev-delta-1"]
	c.shadowMu.RUnlock()
	if len(dirty2.Reported) != 2 || dirty2.Reported["pressure"] != 101.3 || dirty2.Reported["wind"] != 4.2 {
		t.Fatalf("expected delta dirty shadow to contain only pressure & wind, got %+v", dirty2.Reported)
	}
	if _, leaked := dirty2.Reported["temp"]; leaked {
		t.Fatalf("already-flushed key temp must not be re-included in delta dirtyShadows")
	}

	// In-memory full shadow still retains all 4 merged keys.
	fullShadow, updated := c.GetDeviceShadow("dev-delta-1")
	if updated == nil || !updated.Equal(t3) || len(fullShadow) != 4 ||
		fullShadow["temp"] != 26.5 || fullShadow["humidity"] != 55.0 ||
		fullShadow["pressure"] != 101.3 || fullShadow["wind"] != 4.2 {
		t.Fatalf("expected full in-memory shadow to retain all 4 keys, got %+v updated=%v", fullShadow, updated)
	}
}

func TestCacheReloadEvictsDeletedRegisteredDevices(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	prod := model.Product{ID: "p_shadow", Name: "Shadow", TableName: "p_shadow", ViewName: "v_p_shadow", LocalPGEnabled: false}
	devKeep := model.Device{ID: "dev-keep", ProductID: "p_shadow", Protocol: "mqtt_std", Status: "active"}
	devDel := model.Device{ID: "dev-deleted", ProductID: "p_shadow", Protocol: "mqtt_std", Status: "active"}

	c.applyReloadSnapshot([]model.Product{prod}, []model.Device{devKeep, devDel}, nil, nil)

	now := time.Now().UTC()
	for _, devID := range []string{"dev-keep", "dev-deleted", "dev-ephemeral-unreg"} {
		c.RecordShadowAndTrace(model.TelemetryEvent{
			DeviceID:  devID,
			ProductID: "p_shadow",
			Protocol:  "mqtt_std",
			DedupKey:  "k-" + devID,
			DeviceTS:  now,
			RecvTS:    now,
			Fields:    map[string]any{"temp": 21.0},
		}, nil, "unrouted_shadow_only")
	}

	if unrouted := c.UnroutedDeviceIDs(); len(unrouted) != 3 {
		t.Fatalf("expected 3 unrouted devices before reload eviction, got %v", unrouted)
	}

	// Peer replica deleted dev-deleted; Reload snapshot contains only dev-keep.
	c.applyReloadSnapshot([]model.Product{prod}, []model.Device{devKeep}, nil, nil)

	if _, ok := c.GetDevice("dev-deleted"); ok {
		t.Fatalf("deleted device must be removed from c.devices")
	}
	if shadow, ts := c.GetDeviceShadow("dev-deleted"); len(shadow) != 0 || ts != nil {
		t.Fatalf("deleted device shadow must be evicted, got shadow=%+v ts=%v", shadow, ts)
	}
	if traces := c.GetDeviceTraces("dev-deleted", 10); len(traces) != 0 {
		t.Fatalf("deleted device traces must be evicted, got %d", len(traces))
	}
	c.shadowMu.RLock()
	_, hasDirty := c.dirtyShadows["dev-deleted"]
	c.shadowMu.RUnlock()
	if hasDirty {
		t.Fatalf("deleted device must be removed from dirtyShadows")
	}
	for _, tr := range c.GetRecentTraces("", 50) {
		if tr.DeviceID == "dev-deleted" {
			t.Fatalf("deleted device trace must be filtered from globalTraceRing")
		}
	}
	unroutedAfter := c.UnroutedDeviceIDs()
	for _, id := range unroutedAfter {
		if id == "dev-deleted" {
			t.Fatalf("deleted device must not leave ghost unrouted alert, got %v", unroutedAfter)
		}
	}

	// Remaining registered device and unregistered ephemeral device remain intact.
	if len(unroutedAfter) != 2 {
		t.Fatalf("expected dev-keep and dev-ephemeral-unreg to remain unrouted, got %v", unroutedAfter)
	}
	if shadow, ts := c.GetDeviceShadow("dev-keep"); ts == nil || shadow["temp"] != 21.0 {
		t.Fatalf("expected dev-keep shadow intact, got %+v", shadow)
	}
}

func TestCacheFlushTouches_RetainsUnsavedOnDBError(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	c.UpsertDeviceLocal(model.Device{
		ID:        "dev-retain-1",
		ProductID: "p1",
		Protocol:  "mqtt_std",
		Status:    "active",
	})
	c.UpsertDeviceLocal(model.Device{
		ID:        "dev-retain-2",
		ProductID: "p1",
		Protocol:  "mqtt_std",
		Status:    "active",
	})
	t1 := time.Date(2026, 12, 9, 15, 0, 0, 0, time.UTC)
	t2 := t1.Add(5 * time.Second)

	c.TouchDevice("dev-retain-1", t1)
	c.TouchDevice("dev-retain-2", t1)
	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-retain-1",
		ProductID: "p1",
		Protocol:  "mqtt_std",
		DedupKey:  "k1",
		DeviceTS:  t1,
		RecvTS:    t1,
		Fields:    map[string]any{"temp": 20.0, "humidity": 55.0},
	}, []string{"s1"}, "routed")
	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-retain-2",
		ProductID: "p1",
		Protocol:  "mqtt_std",
		DedupKey:  "k2",
		DeviceTS:  t1,
		RecvTS:    t1,
		Fields:    map[string]any{"voltage": 220.0},
	}, []string{"s1"}, "routed")

	failDB := true
	var flushedTouches []DeviceTouch
	var flushedShadows []DeviceShadowUpdate
	concurrentInjected := false

	c.flushTouchesFn = func(_ context.Context, touches []DeviceTouch) error {
		if failDB {
			c.TouchDevice("dev-retain-1", t2)
			return errors.New("transient pg touch error")
		}
		flushedTouches = append(flushedTouches, touches...)
		return nil
	}
	c.flushShadowsFn = func(_ context.Context, updates []DeviceShadowUpdate) error {
		if failDB {
			if !concurrentInjected {
				concurrentInjected = true
				c.RecordShadowAndTrace(model.TelemetryEvent{
					DeviceID:  "dev-retain-1",
					ProductID: "p1",
					Protocol:  "mqtt_std",
					DedupKey:  "k3",
					DeviceTS:  t2,
					RecvTS:    t2,
					Fields:    map[string]any{"temp": 30.0},
				}, []string{"s1"}, "routed")
			}
			return errors.New("transient pg shadow error")
		}
		flushedShadows = append(flushedShadows, updates...)
		return nil
	}

	c.flushTouches(context.Background())

	c.touchMu.Lock()
	gotT1 := c.touches["dev-retain-1"]
	gotT2 := c.touches["dev-retain-2"]
	c.touchMu.Unlock()
	if !gotT1.Equal(t2) {
		t.Fatalf("expected concurrent newer touch t2=%v preserved for dev-retain-1, got %v", t2, gotT1)
	}
	if !gotT2.Equal(t1) {
		t.Fatalf("expected unsaved touch t1=%v retained for dev-retain-2, got %v", t1, gotT2)
	}

	c.shadowMu.RLock()
	ds1 := c.dirtyShadows["dev-retain-1"]
	ds2 := c.dirtyShadows["dev-retain-2"]
	c.shadowMu.RUnlock()
	if ds1.Reported["temp"] != 30.0 || ds1.Reported["humidity"] != 55.0 || !ds1.UpdatedAt.Equal(t2) {
		t.Fatalf("expected newer temp=30.0 and retained humidity=55.0 for dev-retain-1, got %+v", ds1)
	}
	if ds2.Reported["voltage"] != 220.0 {
		t.Fatalf("expected unsaved voltage=220.0 retained for dev-retain-2, got %+v", ds2)
	}

	// Next flush succeeds and drains both maps.
	failDB = false
	c.flushTouches(context.Background())

	c.touchMu.Lock()
	remTouches := len(c.touches)
	c.touchMu.Unlock()
	c.shadowMu.RLock()
	remShadows := len(c.dirtyShadows)
	c.shadowMu.RUnlock()
	if remTouches != 0 || remShadows != 0 {
		t.Fatalf("expected empty pending maps after recovery flush, got touches=%d shadows=%d", remTouches, remShadows)
	}
	if len(flushedTouches) != 2 || len(flushedShadows) != 2 {
		t.Fatalf("expected 2 touches and 2 shadows flushed on recovery, got touches=%d shadows=%d", len(flushedTouches), len(flushedShadows))
	}
}

func TestCacheReloadDevice_MarksRegisteredEvenWhenShadowEmpty(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	prod := model.Product{ID: "p_empty_shadow", Name: "Empty", TableName: "p_empty_shadow", ViewName: "v_p_empty_shadow"}
	c.applyReloadSnapshot([]model.Product{prod}, nil, nil, nil)

	c.getDeviceFn = func(_ context.Context, id string) (*model.Device, error) {
		return &model.Device{
			ID:        id,
			ProductID: "p_empty_shadow",
			Protocol:  "mqtt_std",
			Status:    "active",
		}, nil
	}
	if err := c.ReloadDevice(context.Background(), "dev-no-shadow"); err != nil {
		t.Fatalf("ReloadDevice failed: %v", err)
	}

	sh := &c.shadowShards[shadowShardIdx("dev-no-shadow")]
	sh.mu.RLock()
	reg := sh.registered["dev-no-shadow"]
	sh.mu.RUnlock()
	if !reg {
		t.Fatalf("expected ReloadDevice to mark sh.registered[id]=true even when ShadowReported is empty")
	}

	// Subsequent telemetry followed by peer deletion reload must evict the device completely.
	now := time.Now().UTC()
	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-no-shadow",
		ProductID: "p_empty_shadow",
		Protocol:  "mqtt_std",
		DedupKey:  "k-empty-1",
		DeviceTS:  now,
		RecvTS:    now,
		Fields:    map[string]any{"temp": 22.0},
	}, nil, "unrouted_shadow_only")

	c.applyReloadSnapshot([]model.Product{prod}, nil, nil, nil)
	if shadow, ts := c.GetDeviceShadow("dev-no-shadow"); len(shadow) != 0 || ts != nil {
		t.Fatalf("expected deleted device shadow evicted, got shadow=%+v ts=%v", shadow, ts)
	}
	if unrouted := c.UnroutedDeviceIDs(); len(unrouted) != 0 {
		t.Fatalf("expected unrouted alerts evicted for deleted device, got %v", unrouted)
	}
}

func TestCacheSS4_StaleReloadDoesNotOverwriteConcurrentMutations(t *testing.T) {
	st := New(nil, testReversibleKMS{}, "iot_reader")
	c := NewCache(st, 2*time.Minute)

	staleProd := model.Product{ID: "p_ha", Name: "StaleProd", TableName: "p_ha", ViewName: "v_p_ha", HasLocalTable: false}
	staleKeep := model.Device{ID: "dev-ha-keep", ProductID: "p_ha", Protocol: "mqtt_std", Status: "active", ProductKey: "pk_old"}
	staleDel := model.Device{ID: "dev-ha-evict", ProductID: "p_ha", Protocol: "mqtt_std", Status: "active"}
	staleDisable := model.Device{ID: "dev-ha-disable", ProductID: "p_ha", Protocol: "mqtt_std", Status: "active"}

	c.applyReloadSnapshot([]model.Product{staleProd}, []model.Device{staleKeep, staleDel, staleDisable}, nil, nil)

	// Simulate slow DB snapshot scan in reloadOnce during which targeted HA mutations happen.
	var scanCount int
	c.loadSnapshotFn = func(_ context.Context) ([]model.Product, []model.Device, []model.Sink, []model.Route, error) {
		scanCount++
		if scanCount == 1 {
			c.UpsertDeviceLocal(model.Device{
				ID:         "dev-ha-keep",
				ProductID:  "p_ha",
				Protocol:   "mqtt_std",
				Status:     "active",
				ProductKey: "pk_new",
				SecretEnc:  "v1:gcm:new-secret",
			})
			c.EvictDevices("dev-ha-evict")
			c.SetDeviceStatus("dev-ha-disable", "disabled")
			c.MarkProductLocalTableExists("p_ha")
			// Return stale snapshot from before those concurrent mutations.
			return []model.Product{staleProd}, []model.Device{staleKeep, staleDel, staleDisable}, nil, nil, nil
		}
		// Follow-up reload sees updated DB state.
		freshProd := staleProd
		freshProd.HasLocalTable = true
		freshKeep := staleKeep
		freshKeep.ProductKey = "pk_new"
		freshKeep.SecretEnc = "v1:gcm:new-secret"
		freshDisable := staleDisable
		freshDisable.Status = "disabled"
		return []model.Product{freshProd}, []model.Device{freshKeep, freshDisable}, nil, nil, nil
	}

	if err := c.Reload(context.Background()); err != nil {
		t.Fatalf("Reload failed: %v", err)
	}
	if scanCount != 2 {
		t.Fatalf("expected bounded follow-up reload (2 scans) when mutationGen advanced, got %d", scanCount)
	}
	if d, ok := c.GetDevice("dev-ha-keep"); !ok || d.ProductKey != "pk_new" {
		t.Fatalf("expected pk_new preserved after reload, got ok=%v d=%+v", ok, d)
	}
	if _, ok := c.GetDevice("dev-ha-evict"); ok {
		t.Fatalf("expected evicted device not resurrected by stale snapshot")
	}
	if d, ok := c.GetDevice("dev-ha-disable"); !ok || d.Status != "disabled" {
		t.Fatalf("expected disabled status preserved, got ok=%v d=%+v", ok, d)
	}
	if p, ok := c.GetProduct("p_ha"); !ok || !p.HasLocalTable {
		t.Fatalf("expected HasLocalTable=true preserved, got ok=%v p=%+v", ok, p)
	}

	// Also verify ReloadProducts preserves concurrent ReloadProduct deletion without follow-up resurrection.
	var prodCalls int
	c.listProductsFn = func(_ context.Context) ([]model.Product, error) {
		prodCalls++
		if prodCalls == 1 {
			c.getProductFn = func(_ context.Context, _ string) (*model.Product, error) {
				return nil, ErrNotFound
			}
			_ = c.ReloadProduct(context.Background(), "p_ha")
			return []model.Product{staleProd}, nil
		}
		return []model.Product{}, nil
	}
	if err := c.ReloadProducts(context.Background()); err != nil {
		t.Fatalf("ReloadProducts failed: %v", err)
	}
	if _, ok := c.GetProduct("p_ha"); ok {
		t.Fatalf("expected p_ha deletion preserved during ReloadProducts")
	}
}

func TestCacheSS5_InFlightShadowVisibilityAndOutOfOrderGuard(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	t1 := time.Date(2026, 12, 9, 16, 0, 0, 0, time.UTC)
	t2 := t1.Add(10 * time.Second)
	tOld := t1.Add(-5 * time.Second)

	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-ss5",
		ProductID: "p1",
		Protocol:  "mqtt_std",
		DedupKey:  "k-t2",
		DeviceTS:  t2,
		RecvTS:    t2,
		Fields:    map[string]any{"temp": 28.0, "humidity": 50.0},
	}, []string{"s1"}, "routed")

	// Out-of-order older packet must not overwrite temp or regress shadowUpdated,
	// while still backfilling previously unseen key "pressure".
	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-ss5",
		ProductID: "p1",
		Protocol:  "mqtt_std",
		DedupKey:  "k-old",
		DeviceTS:  tOld,
		RecvTS:    tOld,
		Fields:    map[string]any{"temp": 10.0, "pressure": 101.2},
	}, []string{"s1"}, "routed")

	fullShadow, fullTS := c.GetDeviceShadow("dev-ss5")
	if fullTS == nil || !fullTS.Equal(t2) || fullShadow["temp"] != 28.0 || fullShadow["pressure"] != 101.2 {
		t.Fatalf("expected t2 shadow temp=28.0 and backfilled pressure=101.2 without timestamp regression, got %+v ts=%v", fullShadow, fullTS)
	}
	dirtyBefore, dirtyBeforeTS := c.GetDeviceShadowDirty("dev-ss5")
	if dirtyBeforeTS == nil || !dirtyBeforeTS.Equal(t2) || dirtyBefore["temp"] != 28.0 || dirtyBefore["pressure"] != 101.2 {
		t.Fatalf("expected dirty shadow temp=28.0 and pressure=101.2 at t2, got %+v ts=%v", dirtyBefore, dirtyBeforeTS)
	}

	// During FlushDeviceShadows, GetDeviceShadowDirty must keep seeing inFlightShadows
	// merged with any newly arriving delta!
	flushEntered := make(chan struct{})
	flushRelease := make(chan struct{})
	c.flushShadowsFn = func(_ context.Context, _ []DeviceShadowUpdate) error {
		close(flushEntered)
		<-flushRelease
		return nil
	}

	var flushWG sync.WaitGroup
	flushWG.Add(1)
	go func() {
		defer flushWG.Done()
		c.flushTouches(context.Background())
	}()

	<-flushEntered

	// Mid-flush: inFlightShadows must keep temp/humidity/pressure visible!
	midDirty, midTS := c.GetDeviceShadowDirty("dev-ss5")
	if midTS == nil || !midTS.Equal(t2) || midDirty["temp"] != 28.0 || midDirty["humidity"] != 50.0 {
		t.Fatalf("expected GetDeviceShadowDirty to retain inFlightShadows mid-flush, got %+v ts=%v", midDirty, midTS)
	}

	// New delta arrives mid-flush -> merged view must include both in-flight and new delta.
	t3 := t2.Add(5 * time.Second)
	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-ss5",
		ProductID: "p1",
		Protocol:  "mqtt_std",
		DedupKey:  "k-t3",
		DeviceTS:  t3,
		RecvTS:    t3,
		Fields:    map[string]any{"temp": 29.5, "wind": 3.4},
	}, []string{"s1"}, "routed")

	mergedDirty, mergedTS := c.GetDeviceShadowDirty("dev-ss5")
	if mergedTS == nil || !mergedTS.Equal(t3) ||
		mergedDirty["temp"] != 29.5 || mergedDirty["humidity"] != 50.0 || mergedDirty["wind"] != 3.4 {
		t.Fatalf("expected merged inFlight+dirty shadow mid-flush, got %+v ts=%v", mergedDirty, mergedTS)
	}

	close(flushRelease)
	flushWG.Wait()

	// After flush succeeds, only the newer t3 delta remains dirty.
	afterDirty, afterTS := c.GetDeviceShadowDirty("dev-ss5")
	if afterTS == nil || !afterTS.Equal(t3) || len(afterDirty) != 2 || afterDirty["temp"] != 29.5 || afterDirty["wind"] != 3.4 {
		t.Fatalf("expected only t3 delta after flush completed, got %+v ts=%v", afterDirty, afterTS)
	}
}
