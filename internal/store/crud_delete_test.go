package store

import (
	"reflect"
	"testing"
	"time"

	"iot-hub/internal/model"
)

func TestDedupNonEmptyIDs(t *testing.T) {
	if got := dedupNonEmptyIDs(nil); len(got) != 0 {
		t.Fatalf("expected empty slice for nil input, got %v", got)
	}
	if got := dedupNonEmptyIDs([]string{"", "   ", "\t\n"}); len(got) != 0 {
		t.Fatalf("expected empty slice for whitespace-only input, got %v", got)
	}

	got := dedupNonEmptyIDs([]string{"", " dev-1 ", "dev-2", "dev-1", "  ", "dev-3", " dev-2 "})
	want := []string{"dev-1", "dev-2", "dev-3"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("dedupNonEmptyIDs mismatch: got %v, want %v", got, want)
	}
}

func TestCacheUpsertDeviceLocalPreservesRuntime(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	t0 := time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)
	t1 := t0.Add(1 * time.Minute)
	t2 := t1.Add(2 * time.Minute)
	t3 := t2.Add(2 * time.Minute)

	// Insert initial device with live runtime state.
	c.UpsertDeviceLocal(model.Device{
		ID:          "dev-rt-1",
		ProductID:   "dtu_temperature",
		Name:        "Old Name",
		Protocol:    "mqtt_std",
		Status:      "active",
		Online:      true,
		ActivatedAt: &t1,
		LastSeenAt:  &t2,
	})

	// Metadata update from DB with stale/empty runtime fields should preserve live Online, LastSeenAt, ActivatedAt.
	c.UpsertDeviceLocal(model.Device{
		ID:        "dev-rt-1",
		ProductID: "dtu_temperature",
		Name:      "New Name",
		Protocol:  "mqtt_std",
		Status:    "active",
		Online:    false,
	})

	got, ok := c.GetDevice("dev-rt-1")
	if !ok {
		t.Fatalf("expected device dev-rt-1 in cache")
	}
	if got.Name != "New Name" {
		t.Fatalf("expected updated name 'New Name', got %q", got.Name)
	}
	if !got.Online {
		t.Fatalf("expected Online=true to be preserved")
	}
	if got.LastSeenAt == nil || !got.LastSeenAt.Equal(t2) {
		t.Fatalf("expected LastSeenAt=%v, got %v", t2, got.LastSeenAt)
	}
	if got.ActivatedAt == nil || !got.ActivatedAt.Equal(t1) {
		t.Fatalf("expected ActivatedAt=%v, got %v", t1, got.ActivatedAt)
	}

	// Older incoming LastSeenAt must not overwrite fresher cached LastSeenAt.
	c.UpsertDeviceLocal(model.Device{
		ID:         "dev-rt-1",
		ProductID:  "dtu_temperature",
		Name:       "New Name",
		Protocol:   "mqtt_std",
		Status:     "active",
		Online:     false,
		LastSeenAt: &t0,
	})
	gotOlder, _ := c.GetDevice("dev-rt-1")
	if gotOlder.LastSeenAt == nil || !gotOlder.LastSeenAt.Equal(t2) {
		t.Fatalf("expected fresher LastSeenAt=%v to be kept over %v, got %v", t2, t0, gotOlder.LastSeenAt)
	}

	// Newer incoming LastSeenAt should replace older cached LastSeenAt.
	c.UpsertDeviceLocal(model.Device{
		ID:          "dev-rt-1",
		ProductID:   "dtu_temperature",
		Name:        "New Name",
		Protocol:    "mqtt_std",
		Status:      "active",
		Online:      true,
		ActivatedAt: &t1,
		LastSeenAt:  &t3,
	})
	gotNewer, _ := c.GetDevice("dev-rt-1")
	if gotNewer.LastSeenAt == nil || !gotNewer.LastSeenAt.Equal(t3) {
		t.Fatalf("expected newer LastSeenAt=%v, got %v", t3, gotNewer.LastSeenAt)
	}

	// Disabling or revoking must NOT preserve Online=true.
	c.UpsertDeviceLocal(model.Device{
		ID:        "dev-rt-1",
		ProductID: "dtu_temperature",
		Name:      "New Name",
		Protocol:  "mqtt_std",
		Status:    "disabled",
		Online:    false,
	})
	gotDisabled, _ := c.GetDevice("dev-rt-1")
	if gotDisabled.Online {
		t.Fatalf("expected disabled device Online=false, got true")
	}

	c.UpsertDeviceLocal(model.Device{
		ID:        "dev-rt-1",
		ProductID: "dtu_temperature",
		Name:      "New Name",
		Protocol:  "mqtt_std",
		Status:    "active",
		Online:    true,
	})
	c.UpsertDeviceLocal(model.Device{
		ID:        "dev-rt-1",
		ProductID: "dtu_temperature",
		Name:      "New Name",
		Protocol:  "mqtt_std",
		Status:    "revoked",
		Online:    false,
	})
	gotRevoked, _ := c.GetDevice("dev-rt-1")
	if gotRevoked.Online {
		t.Fatalf("expected revoked device Online=false, got true")
	}
}

func TestCacheEvictDevicesClearsShadowTraceAndUnrouted(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	t1 := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	t2 := t1.Add(10 * time.Second)

	c.UpsertDeviceLocal(model.Device{
		ID:        "dev-1",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		Status:    "active",
	})
	c.UpsertDeviceLocal(model.Device{
		ID:        "dev-2",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		Status:    "active",
	})

	c.TouchDevice("dev-1", t1)
	c.TouchDevice("dev-2", t2)

	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-1",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		DedupKey:  "k-1",
		DeviceTS:  t1,
		RecvTS:    t1,
		Fields:    map[string]any{"temp": 23.4},
	}, nil, "unrouted_shadow_only")

	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-2",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		DedupKey:  "k-2",
		DeviceTS:  t2,
		RecvTS:    t2,
		Fields:    map[string]any{"temp": 26.8},
	}, nil, "unrouted_shadow_only")

	// Empty or whitespace-only calls must be a safe no-op.
	c.EvictDevices()
	c.EvictDevices("", "   ")
	if _, ok := c.GetDevice("dev-1"); !ok {
		t.Fatalf("expected dev-1 to remain after empty EvictDevices call")
	}

	// Evict dev-1 (with surrounding spaces & duplicate) and an unknown ID.
	c.EvictDevices(" dev-1 ", "dev-1", "", "dev-missing")

	if _, ok := c.GetDevice("dev-1"); ok {
		t.Fatalf("expected dev-1 to be evicted from devices map")
	}
	if _, ok := c.GetDevice("dev-2"); !ok {
		t.Fatalf("expected dev-2 to remain in devices map")
	}

	c.touchMu.Lock()
	_, touch1 := c.touches["dev-1"]
	_, touch2 := c.touches["dev-2"]
	c.touchMu.Unlock()
	if touch1 {
		t.Fatalf("expected dev-1 touch entry to be cleared")
	}
	if !touch2 {
		t.Fatalf("expected dev-2 touch entry to remain")
	}

	sh1, ts1 := c.GetDeviceShadow("dev-1")
	if len(sh1) != 0 || ts1 != nil {
		t.Fatalf("expected dev-1 shadow cleared, got map=%v ts=%v", sh1, ts1)
	}
	sh2, ts2 := c.GetDeviceShadow("dev-2")
	if sh2["temp"] != 26.8 || ts2 == nil || !ts2.Equal(t2) {
		t.Fatalf("expected dev-2 shadow preserved, got map=%v ts=%v", sh2, ts2)
	}

	c.shadowMu.RLock()
	_, dirty1 := c.dirtyShadows["dev-1"]
	_, dirty2 := c.dirtyShadows["dev-2"]
	c.shadowMu.RUnlock()
	if dirty1 {
		t.Fatalf("expected dev-1 dirty shadow to be cleared")
	}
	if !dirty2 {
		t.Fatalf("expected dev-2 dirty shadow to remain")
	}

	if traces1 := c.GetDeviceTraces("dev-1", 10); len(traces1) != 0 {
		t.Fatalf("expected dev-1 traces cleared, got %d", len(traces1))
	}
	if traces2 := c.GetDeviceTraces("dev-2", 10); len(traces2) != 1 || traces2[0].DedupKey != "k-2" {
		t.Fatalf("expected dev-2 trace preserved, got %v", traces2)
	}

	recent := c.GetRecentTraces("", 10)
	if len(recent) != 1 || recent[0].DeviceID != "dev-2" {
		t.Fatalf("expected globalTraces to retain only dev-2, got %v", recent)
	}

	unrouted := c.UnroutedDeviceIDs()
	if !reflect.DeepEqual(unrouted, []string{"dev-2"}) {
		t.Fatalf("expected unroutedDevices to retain only [dev-2], got %v", unrouted)
	}
}
