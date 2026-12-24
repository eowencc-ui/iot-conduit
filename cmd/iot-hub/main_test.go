package main

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"iot-hub/internal/cluster"
	"iot-hub/internal/config"
	"iot-hub/internal/model"
	"iot-hub/internal/source"
)

func TestDispatchClusterEvent_AllTypesAndPreKickOrder(t *testing.T) {
	var trace []string
	var invalidatedTables []string
	var invalidatedBacklogs []string
	var kickedDevices []string
	revokedCount := 0
	tlsReloadCount := 0

	hooks := clusterEventHooks{
		reloadCache: func(ctx context.Context) error {
			if ctx == nil {
				t.Errorf("reloadCache received nil ctx")
			}
			trace = append(trace, "reload_cache")
			return nil
		},
		reloadSinks: func(ctx context.Context) error {
			if ctx == nil {
				t.Errorf("reloadSinks received nil ctx")
			}
			trace = append(trace, "reload_sinks")
			return nil
		},
		kickDevice: func(deviceID string) int {
			trace = append(trace, "kick:"+deviceID)
			kickedDevices = append(kickedDevices, deviceID)
			return 1
		},
		invalidateTable: func(tableName string) {
			trace = append(trace, "inv_table:"+tableName)
			invalidatedTables = append(invalidatedTables, tableName)
		},
		invalidateBacklog: func(sinkID string) {
			trace = append(trace, "inv_backlog:"+sinkID)
			invalidatedBacklogs = append(invalidatedBacklogs, sinkID)
		},
		revokeSessions: func() {
			trace = append(trace, "revoke_sessions")
			revokedCount++
		},
		reloadTLS: func() error {
			trace = append(trace, "reload_tls")
			tlsReloadCount++
			return nil
		},
	}

	ctx := context.Background()
	dispatchClusterEvent(ctx, cluster.Event{Type: cluster.EventCacheReload, InstanceID: "peer-1", TargetID: "prod_a"}, hooks)
	dispatchClusterEvent(ctx, cluster.Event{Type: cluster.EventSinkReload, InstanceID: "peer-1", TargetID: "sink_a"}, hooks)
	dispatchClusterEvent(ctx, cluster.Event{Type: cluster.EventKickDevice, InstanceID: "peer-1", TargetID: "dev-99"}, hooks)
	dispatchClusterEvent(ctx, cluster.Event{Type: cluster.EventInvalidateTable, InstanceID: "peer-1", TargetID: "custom_tbl"}, hooks)
	dispatchClusterEvent(ctx, cluster.Event{Type: cluster.EventInvalidateBacklog, InstanceID: "peer-1", TargetID: "sink_b"}, hooks)
	dispatchClusterEvent(ctx, cluster.Event{Type: cluster.EventSessionRevoke, InstanceID: "peer-1"}, hooks)
	dispatchClusterEvent(ctx, cluster.Event{Type: cluster.EventTLSReload, InstanceID: "peer-1", TargetID: "server"}, hooks)

	wantTrace := []string{
		"reload_cache",
		"reload_sinks",
		"reload_cache", // MUST precede kick:dev-99
		"kick:dev-99",
		"inv_table:custom_tbl",
		"inv_backlog:sink_b",
		"revoke_sessions",
		"reload_tls",
	}
	if !reflect.DeepEqual(trace, wantTrace) {
		t.Fatalf("dispatch trace mismatch:\ngot:  %v\nwant: %v", trace, wantTrace)
	}
	if len(kickedDevices) != 1 || kickedDevices[0] != "dev-99" {
		t.Fatalf("unexpected kickedDevices: %v", kickedDevices)
	}
	if len(invalidatedTables) != 1 || invalidatedTables[0] != "custom_tbl" {
		t.Fatalf("unexpected invalidatedTables: %v", invalidatedTables)
	}
	if len(invalidatedBacklogs) != 1 || invalidatedBacklogs[0] != "sink_b" {
		t.Fatalf("unexpected invalidatedBacklogs: %v", invalidatedBacklogs)
	}
	if revokedCount != 1 {
		t.Fatalf("expected 1 session revoke, got %d", revokedCount)
	}
	if tlsReloadCount != 1 {
		t.Fatalf("expected 1 TLS reload, got %d", tlsReloadCount)
	}
}

func TestResyncClusterState_FullResyncOnReconnect(t *testing.T) {
	var trace []string
	syncEpochCalls := 0
	hooks := clusterEventHooks{
		reloadCache: func(ctx context.Context) error {
			trace = append(trace, "reload_cache")
			return nil
		},
		reloadSinks: func(ctx context.Context) error {
			trace = append(trace, "reload_sinks")
			return nil
		},
		invalidateTable: func(tableName string) {
			trace = append(trace, "inv_table:"+tableName)
		},
		invalidateBacklog: func(sinkID string) {
			trace = append(trace, "inv_backlog:"+sinkID)
		},
		syncSessionEpoch: func(ctx context.Context) {
			if ctx == nil {
				t.Errorf("syncSessionEpoch received nil ctx")
			}
			trace = append(trace, "sync_session_epoch")
			syncEpochCalls++
		},
		reloadTLS: func() error {
			trace = append(trace, "reload_tls")
			return nil
		},
		kickDisallowed: func(ctx context.Context) int {
			if ctx == nil {
				t.Errorf("kickDisallowed received nil ctx")
			}
			trace = append(trace, "kick_disallowed")
			return 2
		},
	}

	resyncClusterState(context.Background(), hooks)
	want := []string{"reload_cache", "reload_sinks", "inv_table:", "inv_backlog:", "sync_session_epoch", "reload_tls", "kick_disallowed"}
	if !reflect.DeepEqual(trace, want) {
		t.Fatalf("resync trace mismatch:\ngot:  %v\nwant: %v", trace, want)
	}
	if syncEpochCalls != 1 {
		t.Fatalf("expected 1 syncSessionEpoch call, got %d", syncEpochCalls)
	}
}

func TestBuildClusterStatus(t *testing.T) {
	ts := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	got := buildClusterStatus(cluster.Status{
		Enabled:        true,
		InstanceID:     "hub-node-2",
		Connected:      true,
		EventsSent:     11,
		EventsReceived: 7,
		Reconnects:     2,
		LastEventAt:    &ts,
	}, "external")

	if !got.Enabled || got.InstanceID != "hub-node-2" || !got.Connected || got.MQTTMode != "external" ||
		got.EventsSent != 11 || got.EventsReceived != 7 || got.Reconnects != 2 || got.LastEventAt == nil || !got.LastEventAt.Equal(ts) || got.Spool != nil {
		t.Fatalf("unexpected ClusterStatus mapping: %+v", got)
	}
	rawNoSpool, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal ClusterStatus without spool failed: %v", err)
	}
	if strings.Contains(string(rawNoSpool), `"spool"`) {
		t.Fatalf("expected spool omitted when nil, got %s", string(rawNoSpool))
	}

	withSpool := buildClusterStatusWithSpool(cluster.Status{
		Enabled:    true,
		InstanceID: "hub-node-2",
		Connected:  true,
	}, "external", &model.MQTTSpoolStatus{
		Enabled:             true,
		Durable:             true,
		Mode:                "always",
		SpoolDir:            "/app/spool",
		PendingEvents:       12,
		PendingBytes:        2048,
		OldestPendingAgeSec: 4.5,
		DiskFreeBytes:       104857600,
		MinFreeBytes:        67108864,
		BackpressureAlert:   true,
		WithheldAckTotal:    3,
		DeadLetterEvents:    1,
		DeadLetterBytes:     512,
		ReplayedTotal:       34,
	})
	rawWithSpool, err := json.Marshal(withSpool)
	if err != nil {
		t.Fatalf("marshal ClusterStatus with spool failed: %v", err)
	}
	rawStr := string(rawWithSpool)
	for _, wantSub := range []string{
		`"spool"`,
		`"mode":"always"`,
		`"pending_events":12`,
		`"oldest_pending_age_sec":4.5`,
		`"disk_free_bytes":104857600`,
		`"min_free_bytes":67108864`,
		`"backpressure_alert":true`,
		`"withheld_ack_total":3`,
		`"dead_letter_events":1`,
		`"dead_letter_bytes":512`,
	} {
		if !strings.Contains(rawStr, wantSub) {
			t.Fatalf("expected %s in ClusterStatus JSON, got %s", wantSub, rawStr)
		}
	}
}

type stubDLQHookTarget struct {
	listFn   func(limit int) (any, error)
	replayFn func(ids []string) (int, error)
	deleteFn func(ids []string) (int, error)
}

func (s *stubDLQHookTarget) SetMQTTSpoolDLQHooks(
	listFn func(limit int) (any, error),
	replayFn func(ids []string) (int, error),
	deleteFn func(ids []string) (int, error),
) {
	s.listFn = listFn
	s.replayFn = replayFn
	s.deleteFn = deleteFn
}

func TestWireMQTTSpoolDLQHooks(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Config{
		MQTTMode:                   "external",
		MQTTExternalSpoolDir:       dir,
		MQTTExternalSpoolMaxBytes:  1024 * 1024,
		MQTTExternalSpoolMaxEvents: 100,
		MQTTExternalSpoolMode:      "failover",
		MQTTExternalSpoolGroupMax:  8,
	}
	ext := source.NewExternalMQTTSource(cfg, nil, nil, nil, nil, nil, nil)
	target := &stubDLQHookTarget{}
	wireMQTTSpoolDLQHooks(target, ext)

	if target.listFn == nil || target.replayFn == nil || target.deleteFn == nil {
		t.Fatalf("expected all 3 DLQ hooks wired")
	}
	items, err := target.listFn(50)
	if err != nil {
		t.Fatalf("listFn failed: %v", err)
	}
	entries, ok := items.([]model.MQTTSpoolDLQEntry)
	if !ok || len(entries) != 0 {
		t.Fatalf("expected empty []MQTTSpoolDLQEntry, got %T %+v", items, items)
	}
	if n, err := target.replayFn(nil); err != nil || n != 0 {
		t.Fatalf("replayFn expected (0, nil), got (%d, %v)", n, err)
	}
	if n, err := target.deleteFn(nil); err != nil || n != 0 {
		t.Fatalf("deleteFn expected (0, nil), got (%d, %v)", n, err)
	}
}

func TestDispatchClusterEvent_TargetedReloadAndBatchKickCoalescing(t *testing.T) {
	var trace []string
	fullReloads := 0
	hooks := clusterEventHooks{
		reloadCache: func(ctx context.Context) error {
			fullReloads++
			trace = append(trace, "reload_cache")
			return nil
		},
		reloadDevice: func(ctx context.Context, deviceID string) error {
			trace = append(trace, "reload_device:"+deviceID)
			return nil
		},
		reloadProduct: func(ctx context.Context, productID string) error {
			trace = append(trace, "reload_product:"+productID)
			return nil
		},
		kickDevice: func(deviceID string) int {
			trace = append(trace, "kick:"+deviceID)
			return 1
		},
	}

	ctx := context.Background()
	// 1. Targeted device & product cache reloads
	dispatchClusterEvent(ctx, cluster.Event{Type: cluster.EventCacheReload, InstanceID: "peer-1", TargetID: "device:dev-7"}, hooks)
	dispatchClusterEvent(ctx, cluster.Event{Type: cluster.EventCacheReload, InstanceID: "peer-1", TargetID: "product:prod-3"}, hooks)
	dispatchClusterEvent(ctx, cluster.Event{Type: cluster.EventCacheReload, InstanceID: "peer-1", TargetID: "legacy_full"}, hooks)

	// 2. Batch kick <= 10 IDs uses reloadDevice per unique ID once before kicks (no full reloadCache)
	dispatchClusterEvent(ctx, cluster.Event{Type: cluster.EventKickDevice, InstanceID: "peer-1", TargetID: "dev-1, dev-2, , dev-1, dev-3"}, hooks)

	wantSmall := []string{
		"reload_device:dev-7",
		"reload_product:prod-3",
		"reload_cache",
		"reload_device:dev-1",
		"reload_device:dev-2",
		"reload_device:dev-3",
		"kick:dev-1",
		"kick:dev-2",
		"kick:dev-3",
	}
	if !reflect.DeepEqual(trace, wantSmall) {
		t.Fatalf("targeted/small-batch trace mismatch:\ngot:  %v\nwant: %v", trace, wantSmall)
	}
	if fullReloads != 1 {
		t.Fatalf("expected 1 full reload before large batch, got %d", fullReloads)
	}

	// 3. Batch kick > 10 IDs coalesces into ONE full reloadCache followed by N kicks
	trace = nil
	fullReloads = 0
	dispatchClusterEvent(ctx, cluster.Event{
		Type:       cluster.EventKickDevice,
		InstanceID: "peer-1",
		TargetID:   "d1,d2,d3,d4,d5,d6,d7,d8,d9,d10,d11",
	}, hooks)
	if fullReloads != 1 {
		t.Fatalf("expected exactly 1 full reloadCache for >10 kick IDs, got %d", fullReloads)
	}
	wantLarge := []string{
		"reload_cache",
		"kick:d1", "kick:d2", "kick:d3", "kick:d4", "kick:d5",
		"kick:d6", "kick:d7", "kick:d8", "kick:d9", "kick:d10", "kick:d11",
	}
	if !reflect.DeepEqual(trace, wantLarge) {
		t.Fatalf("large-batch kick trace mismatch:\ngot:  %v\nwant: %v", trace, wantLarge)
	}
}

func TestBuildClusterStatusWithBusinessAck(t *testing.T) {
	ack := &model.BusinessAckStatus{
		Enabled:           false,
		BatchWindowMs:     50,
		QoS:               1,
		SentTotal:         4,
		AckedEventsTotal:  9,
		BatchFlushesTotal: 4,
		DedupAckedTotal:   2,
		FailedTotal:       0,
		DroppedTotal:      0,
	}
	embStatus := buildClusterStatusWithSpool(cluster.Status{
		Enabled:    true,
		InstanceID: "hub-emb-1",
		Connected:  true,
	}, "embedded", nil, ack)

	raw, err := json.Marshal(embStatus)
	if err != nil {
		t.Fatalf("marshal embedded ClusterStatus with BusinessAck failed: %v", err)
	}
	s := string(raw)
	for _, want := range []string{
		`"mqtt_mode":"embedded"`,
		`"business_ack"`,
		`"batch_window_ms":50`,
		`"qos":1`,
		`"sent_total":4`,
		`"acked_events_total":9`,
		`"batch_flushes_total":4`,
		`"dedup_acked_total":2`,
	} {
		if !strings.Contains(s, want) {
			t.Fatalf("expected %s in ClusterStatus JSON, got %s", want, s)
		}
	}
	if strings.Contains(s, `"spool"`) {
		t.Fatalf("expected spool omitted in embedded mode, got %s", s)
	}
}

func TestDispatchClusterEvent_KickOnlySkipsCacheReload(t *testing.T) {
	var trace []string
	reloads := 0
	hooks := clusterEventHooks{
		reloadCache: func(ctx context.Context) error {
			reloads++
			trace = append(trace, "reload_cache")
			return nil
		},
		reloadDevice: func(ctx context.Context, deviceID string) error {
			reloads++
			trace = append(trace, "reload_device:"+deviceID)
			return nil
		},
		kickDevice: func(deviceID string) int {
			trace = append(trace, "kick:"+deviceID)
			return 1
		},
	}

	dispatchClusterEvent(context.Background(), cluster.Event{
		Type:       cluster.EventKickDevice,
		InstanceID: "peer-1",
		TargetID:   "kick_only:d1,d2,d3,d4,d5,d6,d7,d8,d9,d10,d11,d12",
	}, hooks)

	if reloads != 0 {
		t.Fatalf("expected 0 reloads for kick_only chunk, got %d (trace=%v)", reloads, trace)
	}
	if len(trace) != 12 {
		t.Fatalf("expected 12 kick events, got %d (%v)", len(trace), trace)
	}
}
