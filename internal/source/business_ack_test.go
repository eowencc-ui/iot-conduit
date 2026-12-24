package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"iot-hub/internal/codec"
	"iot-hub/internal/config"
	"iot-hub/internal/model"
)

type stubAckProductLookup struct {
	products map[string]*model.Product
}

func (s *stubAckProductLookup) ResolveProduct(productID, protocol, tableName string) *model.Product {
	if s != nil && s.products != nil {
		if p, ok := s.products[productID]; ok {
			return p
		}
	}
	return nil
}

type publishedAckMsg struct {
	topic   string
	qos     int
	payload []byte
}

func TestResolveBusinessAckTopic_AllProtocolsAlignedWithACL(t *testing.T) {
	cases := []struct {
		name string
		ev   model.TelemetryEvent
		want string
	}{
		{
			name: "standard_devices_topic",
			ev:   model.TelemetryEvent{DeviceID: "dev1", Topic: "devices/dev1/telemetry", MsgID: "m1"},
			want: "devices/dev1/telemetry/ack",
		},
		{
			name: "aliyun_topic",
			ev:   model.TelemetryEvent{DeviceID: "dev1", Topic: "/sys/pk1/dev1/thing/event/property/post", MsgID: "123"},
			want: "/sys/pk1/dev1/thing/event/property/post_reply",
		},
		{
			name: "onenet_topic",
			ev:   model.TelemetryEvent{DeviceID: "dev1", Topic: "$sys/pid1/dev1/dp/post/json", MsgID: "456"},
			want: "$sys/pid1/dev1/thing/property/post/reply",
		},
		{
			name: "onenet_rewritten_alias_topic",
			ev:   model.TelemetryEvent{DeviceID: "dev1", Topic: onenetTopicAliasPrefix + "pid1/dev1/thing/property/post", MsgID: "457"},
			want: "$sys/pid1/dev1/thing/property/post/reply",
		},
		{
			name: "huaweicloud_oc_sanitized_msg_id",
			ev:   model.TelemetryEvent{DeviceID: "dev1", Topic: "$oc/devices/dev1/sys/properties/report", MsgID: "req/1+2#3"},
			want: "$oc/devices/dev1/sys/properties/report/response/request_id=req_1_2_3",
		},
		{
			name: "txiot_thing_topic",
			ev:   model.TelemetryEvent{DeviceID: "dev1", Topic: "$thing/up/property/pk1/dev1", MsgID: "tx-1"},
			want: "$thing/down/property/pk1/dev1",
		},
		{
			name: "fallback_custom_topic",
			ev:   model.TelemetryEvent{DeviceID: "dev-x", Topic: "iot/v1/devices/dev-x/telemetry", MsgID: "m9"},
			want: "devices/dev-x/telemetry/ack",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveBusinessAckTopic(tc.ev)
			if got != tc.want {
				t.Fatalf("resolveBusinessAckTopic() = %q, want %q", got, tc.want)
			}
			if !isAllowedInternalReplyTopic(got) {
				t.Fatalf("resolved reply topic %q rejected by isAllowedInternalReplyTopic", got)
			}
		})
	}
}

func TestBusinessAckDispatcher_EligibilityAndPayloads(t *testing.T) {
	lookup := &stubAckProductLookup{
		products: map[string]*model.Product{
			"prod_ack_on":  {ID: "prod_ack_on", BusinessAckEnabled: true},
			"prod_ack_off": {ID: "prod_ack_off", BusinessAckEnabled: false},
			"prod_csv":     {ID: "prod_csv", BusinessAckEnabled: false},
		},
	}
	cfg := &config.Config{
		BusinessAckEnabled:     false,
		BusinessAckProducts:    []string{"prod_csv"},
		BusinessAckBatchWindow: 0, // immediate single ACK
		BusinessAckMaxBatch:    100,
		BusinessAckQoS:         1,
	}

	var mu sync.Mutex
	var msgs []publishedAckMsg
	ch := make(chan publishedAckMsg, 16)
	d := NewBusinessAckDispatcher(cfg, lookup, func(topic string, qos int, payload []byte) error {
		m := publishedAckMsg{topic: topic, qos: qos, payload: append([]byte(nil), payload...)}
		mu.Lock()
		msgs = append(msgs, m)
		mu.Unlock()
		ch <- m
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.Run(ctx)
	}()

	// 1. Missing msg_id -> skipped.
	d.EnqueueEvents([]model.TelemetryEvent{{
		DeviceID:  "dev1",
		ProductID: "prod_ack_on",
		Topic:     "devices/dev1/telemetry",
		MsgID:     "",
	}}, model.IngestResult{Accepted: 1, Persisted: 1, LocalPGPersisted: true, Status: "persisted"})

	// 2. Legacy product (business_ack_enabled=false) -> skipped.
	d.EnqueueEvents([]model.TelemetryEvent{{
		DeviceID:  "dev-legacy",
		ProductID: "prod_ack_off",
		Topic:     "devices/dev-legacy/telemetry",
		MsgID:     "legacy-1",
	}}, model.IngestResult{Accepted: 1, Persisted: 1, LocalPGPersisted: true, Status: "persisted"})

	// 3. Opt-in product Mode 3 committed ACK.
	d.EnqueueEvents([]model.TelemetryEvent{{
		DeviceID:  "dev1",
		ProductID: "prod_ack_on",
		Topic:     "devices/dev1/telemetry",
		MsgID:     "m-101",
	}}, model.IngestResult{Accepted: 1, Persisted: 1, OutboxQueued: 1, Routed: 1, LocalPGPersisted: true, Status: "persisted_and_routed"})

	// 4. CSV-matched product dedup retry.
	d.EnqueueEvents([]model.TelemetryEvent{{
		DeviceID:  "dev2",
		ProductID: "prod_csv",
		Topic:     "/sys/pk1/dev2/thing/event/property/post",
		MsgID:     "ali-202",
	}}, model.IngestResult{Accepted: 1, DedupSkipped: 1, LocalPGPersisted: true, Status: "persisted"})

	// 5. Mode 0 shadow_only -> status="shadow_only", persisted=false, outbox_queued=false.
	d.EnqueueEvents([]model.TelemetryEvent{{
		DeviceID:  "dev3",
		ProductID: "prod_ack_on",
		Topic:     "$sys/pid1/dev3/dp/post/json",
		MsgID:     "one-303",
	}}, model.IngestResult{Accepted: 1, Unrouted: 1, Status: "shadow_only"})

	for i := 0; i < 3; i++ {
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for immediate ACK %d", i+1)
		}
	}
	time.Sleep(30 * time.Millisecond)

	cancel()
	<-done

	mu.Lock()
	defer mu.Unlock()
	if len(msgs) != 3 {
		t.Fatalf("expected exactly 3 ACKs (skipped empty msg_id and legacy product), got %d", len(msgs))
	}
	byTopic := make(map[string]publishedAckMsg, len(msgs))
	for _, m := range msgs {
		byTopic[m.topic] = m
	}

	// Verify Mode 3 single ACK.
	mStd, ok := byTopic["devices/dev1/telemetry/ack"]
	if !ok || mStd.qos != 1 {
		t.Fatalf("missing or wrong QoS for std msg: %+v", byTopic)
	}
	var p0 map[string]any
	if err := json.Unmarshal(mStd.payload, &p0); err != nil {
		t.Fatalf("unmarshal msg0: %v", err)
	}
	if p0["msg_id"] != "m-101" || p0["status"] != "ok" || p0["ingest_status"] != "persisted_and_routed" ||
		p0["persisted"] != true || p0["outbox_queued"] != true || p0["dedup"] != false {
		t.Fatalf("unexpected msg0 payload: %+v", p0)
	}
	if _, hasCode := p0["code"]; hasCode {
		t.Fatalf("standard MQTT ACK must not include Aliyun/OneNET code field: %+v", p0)
	}

	// Verify Aliyun dedup ACK.
	mAli, ok := byTopic["/sys/pk1/dev2/thing/event/property/post_reply"]
	if !ok {
		t.Fatalf("missing Aliyun ACK: %+v", byTopic)
	}
	var p1 map[string]any
	if err := json.Unmarshal(mAli.payload, &p1); err != nil {
		t.Fatalf("unmarshal msg1: %v", err)
	}
	if p1["id"] != "ali-202" || p1["code"] != float64(200) || p1["dedup"] != true || p1["persisted"] != true {
		t.Fatalf("unexpected Aliyun dedup payload: %+v", p1)
	}

	// Verify OneNET shadow_only ACK.
	mOne, ok := byTopic["$sys/pid1/dev3/thing/property/post/reply"]
	if !ok {
		t.Fatalf("missing OneNET ACK: %+v", byTopic)
	}
	var p2 map[string]any
	if err := json.Unmarshal(mOne.payload, &p2); err != nil {
		t.Fatalf("unmarshal msg2: %v", err)
	}
	if p2["id"] != "one-303" || p2["code"] != float64(200) || p2["status"] != "shadow_only" ||
		p2["persisted"] != false || p2["outbox_queued"] != false {
		t.Fatalf("unexpected OneNET shadow_only payload: %+v", p2)
	}

	st := d.Stats()
	if st.Enabled || st.QoS != 1 || st.SentTotal != 3 || st.AckedEventsTotal != 3 ||
		st.BatchFlushesTotal != 3 || st.DedupAckedTotal != 1 || st.FailedTotal != 0 || st.DroppedTotal != 0 {
		t.Fatalf("unexpected dispatcher stats: %+v", st)
	}
}

func TestBusinessAckDispatcher_MicroBatchMaxAndShutdownFlush(t *testing.T) {
	cfg := &config.Config{
		BusinessAckEnabled:     true,
		BusinessAckBatchWindow: 500 * time.Millisecond,
		BusinessAckMaxBatch:    3,
		BusinessAckQoS:         0,
	}

	var mu sync.Mutex
	var payloads []map[string]any
	flushedCh := make(chan struct{}, 8)
	d := NewBusinessAckDispatcher(cfg, nil, func(topic string, qos int, payload []byte) error {
		var m map[string]any
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		mu.Lock()
		payloads = append(payloads, m)
		mu.Unlock()
		flushedCh <- struct{}{}
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.Run(ctx)
	}()

	// Send 5 events quickly -> first 3 flush immediately via MaxBatch=3; remaining 2 flush on shutdown.
	for i := 1; i <= 5; i++ {
		d.EnqueueEvents([]model.TelemetryEvent{{
			DeviceID: "dev-batch",
			Topic:    "devices/dev-batch/telemetry",
			MsgID:    fmt.Sprintf("b-%d", i),
		}}, model.IngestResult{Accepted: 1, Persisted: 1, LocalPGPersisted: true, Status: "persisted"})
	}

	select {
	case <-flushedCh:
	case <-time.After(time.Second):
		t.Fatalf("expected immediate MaxBatch=3 flush before timer expiry")
	}

	// Cancel immediately before 500ms timer expires; Run must flush remaining 2 events.
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("expected Run to finish promptly on shutdown")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(payloads) != 2 {
		t.Fatalf("expected 2 batch flushes (3 + 2), got %d (%+v)", len(payloads), payloads)
	}
	if payloads[0]["count"] != float64(3) || payloads[1]["count"] != float64(2) {
		t.Fatalf("unexpected batch counts: %+v", payloads)
	}
	st := d.Stats()
	if !st.Enabled || st.SentTotal != 2 || st.AckedEventsTotal != 5 || st.BatchFlushesTotal != 2 {
		t.Fatalf("unexpected stats after batch + shutdown flush: %+v", st)
	}
}

func TestBusinessAckDispatcher_NonBlockingOverflowAndPublishFailure(t *testing.T) {
	cfg := &config.Config{
		BusinessAckEnabled:     true,
		BusinessAckBatchWindow: 0,
		BusinessAckMaxBatch:    100,
	}
	d := NewBusinessAckDispatcher(cfg, nil, func(string, int, []byte) error {
		return errors.New("broker down")
	})

	// Fill bounded cap=4096 queue without starting Run -> must not block, extra items increment DroppedTotal.
	for i := 0; i < businessAckQueueCap+10; i++ {
		d.EnqueueEvents([]model.TelemetryEvent{{
			DeviceID: "dev-full",
			Topic:    "devices/dev-full/telemetry",
			MsgID:    fmt.Sprintf("m-%d", i),
		}}, model.IngestResult{Accepted: 1, Persisted: 1, LocalPGPersisted: true, Status: "persisted"})
	}
	if got := d.Stats().DroppedTotal; got != 10 {
		t.Fatalf("expected 10 dropped items when queue full, got %d", got)
	}

	// Drain 2 items with failing publisher and ensure FailedTotal increments without panic.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	d.Run(ctx)
	st := d.Stats()
	if st.FailedTotal != businessAckQueueCap || st.SentTotal != 0 {
		t.Fatalf("expected FailedTotal=%d SentTotal=0, got %+v", businessAckQueueCap, st)
	}
	if strings.Contains(fmt.Sprintf("%+v", st), "NaN") {
		t.Fatalf("unexpected stats format")
	}
}

func TestBusinessAckDispatcher_PerEventAggregationAndDeadLetterIsolation(t *testing.T) {
	cfg := &config.Config{
		BusinessAckEnabled:     true,
		BusinessAckBatchWindow: 0,
		BusinessAckMaxBatch:    100,
	}

	ch := make(chan publishedAckMsg, 16)
	d := NewBusinessAckDispatcher(cfg, nil, func(topic string, qos int, payload []byte) error {
		ch <- publishedAckMsg{topic: topic, qos: qos, payload: append([]byte(nil), payload...)}
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.Run(ctx)
	}()

	// 1. Shared msg_id where point 0 persisted and point 1 hit dead_letter MUST NOT report persisted:true or outbox_queued:true.
	d.EnqueueEvents([]model.TelemetryEvent{
		{DeviceID: "dev-mix", Topic: "devices/dev-mix/telemetry", MsgID: "shared-dl"},
		{DeviceID: "dev-mix", Topic: "devices/dev-mix/telemetry", MsgID: "shared-dl"},
	}, model.IngestResult{
		Accepted:         2,
		Persisted:        1,
		OutboxDeadLetter: 1,
		Routed:           1,
		LocalPGPersisted: true,
		Status:           "persisted_and_routed",
		PerEvent: []model.EventIngestOutcome{
			{Status: "persisted", Persisted: true},
			{Status: "dead_letter", OutboxDeadLetter: true},
		},
	})

	select {
	case m := <-ch:
		var p map[string]any
		if err := json.Unmarshal(m.payload, &p); err != nil {
			t.Fatalf("unmarshal shared-dl: %v", err)
		}
		if p["msg_id"] != "shared-dl" || p["status"] != "dead_letter" || p["ingest_status"] != "dead_letter" ||
			p["dead_letter"] != true || p["persisted"] != false || p["outbox_queued"] != false {
			t.Fatalf("expected dead_letter ACK with persisted=false outbox_queued=false, got %+v", p)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for shared-dl ACK")
	}

	// 2. Shared msg_id where point 0 persisted and point 1 failed MUST emit 0 ACKs.
	d.EnqueueEvents([]model.TelemetryEvent{
		{DeviceID: "dev-mix", Topic: "devices/dev-mix/telemetry", MsgID: "shared-fail"},
		{DeviceID: "dev-mix", Topic: "devices/dev-mix/telemetry", MsgID: "shared-fail"},
	}, model.IngestResult{
		Accepted: 2,
		Status:   "error",
		PerEvent: []model.EventIngestOutcome{
			{Status: "persisted", Persisted: true},
			{Status: "error"},
		},
	})

	select {
	case unexpected := <-ch:
		t.Fatalf("expected 0 ACKs for shared-fail, got %+v", unexpected)
	case <-time.After(40 * time.Millisecond):
	}

	cancel()
	<-done

	// 3. Micro-batch mode MUST NOT coalesce shadow_only, dead_letter, and persisted items into shared flags.
	cfgBatch := &config.Config{
		BusinessAckEnabled:     true,
		BusinessAckBatchWindow: 200 * time.Millisecond,
		BusinessAckMaxBatch:    10,
	}
	var mu sync.Mutex
	var batchPayloads []map[string]any
	dBatch := NewBusinessAckDispatcher(cfgBatch, nil, func(_ string, _ int, payload []byte) error {
		var m map[string]any
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		mu.Lock()
		batchPayloads = append(batchPayloads, m)
		mu.Unlock()
		return nil
	})

	ctx2, cancel2 := context.WithCancel(context.Background())
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		dBatch.Run(ctx2)
	}()

	dBatch.EnqueueEvents([]model.TelemetryEvent{
		{DeviceID: "dev-iso", Topic: "devices/dev-iso/telemetry", MsgID: "m-shadow"},
		{DeviceID: "dev-iso", Topic: "devices/dev-iso/telemetry", MsgID: "m-dl"},
		{DeviceID: "dev-iso", Topic: "devices/dev-iso/telemetry", MsgID: "m-ok"},
	}, model.IngestResult{
		Accepted:         3,
		Persisted:        1,
		OutboxDeadLetter: 1,
		Routed:           1,
		Unrouted:         1,
		LocalPGPersisted: true,
		Status:           "persisted_and_routed",
		PerEvent: []model.EventIngestOutcome{
			{Status: "shadow_only"},
			{Status: "dead_letter", OutboxDeadLetter: true},
			{Status: "persisted", Persisted: true},
		},
	})

	// Cancel immediately to trigger shutdown flush across separate batch keys.
	time.Sleep(20 * time.Millisecond)
	cancel2()
	<-done2

	mu.Lock()
	defer mu.Unlock()
	if len(batchPayloads) != 3 {
		t.Fatalf("expected 3 isolated flushes (shadow_only, dead_letter, persisted), got %d: %+v", len(batchPayloads), batchPayloads)
	}
	byMsg := make(map[string]map[string]any, 3)
	for _, p := range batchPayloads {
		mid, _ := p["msg_id"].(string)
		byMsg[mid] = p
	}
	if byMsg["m-shadow"]["status"] != "shadow_only" || byMsg["m-shadow"]["persisted"] != false || byMsg["m-shadow"]["dead_letter"] != nil {
		t.Fatalf("unexpected isolated shadow_only payload: %+v", byMsg["m-shadow"])
	}
	if byMsg["m-dl"]["status"] != "dead_letter" || byMsg["m-dl"]["dead_letter"] != true || byMsg["m-dl"]["persisted"] != false || byMsg["m-dl"]["outbox_queued"] != false {
		t.Fatalf("unexpected isolated dead_letter payload: %+v", byMsg["m-dl"])
	}
	if byMsg["m-ok"]["status"] != "ok" || byMsg["m-ok"]["ingest_status"] != "persisted" || byMsg["m-ok"]["persisted"] != true || byMsg["m-ok"]["dead_letter"] != nil {
		t.Fatalf("unexpected isolated persisted payload: %+v", byMsg["m-ok"])
	}
}

func TestBusinessAckDispatcher_CloudPerIDRepliesNotCoalesced(t *testing.T) {
	cfg := &config.Config{
		BusinessAckEnabled:     true,
		BusinessAckBatchWindow: 200 * time.Millisecond,
		BusinessAckMaxBatch:    10,
	}

	var mu sync.Mutex
	var msgs []publishedAckMsg
	ch := make(chan publishedAckMsg, 16)
	d := NewBusinessAckDispatcher(cfg, nil, func(topic string, qos int, payload []byte) error {
		m := publishedAckMsg{topic: topic, qos: qos, payload: append([]byte(nil), payload...)}
		mu.Lock()
		msgs = append(msgs, m)
		mu.Unlock()
		ch <- m
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.Run(ctx)
	}()

	// Multiple msg_ids for Aliyun (/sys/), OneNET ($sys/), and Huawei ($oc/) must emit 1:1 per-id replies,
	// never coalesced into a batch payload without "id".
	d.EnqueueEvents([]model.TelemetryEvent{
		{DeviceID: "dev-ali", Topic: "/sys/pk1/dev-ali/thing/event/property/post", MsgID: "ali-1"},
		{DeviceID: "dev-ali", Topic: "/sys/pk1/dev-ali/thing/event/property/post", MsgID: "ali-2"},
		{DeviceID: "dev-one", Topic: "$sys/pid1/dev-one/thing/property/post", MsgID: "one-1"},
		{DeviceID: "dev-one", Topic: "$sys/pid1/dev-one/thing/property/post", MsgID: "one-2"},
		{DeviceID: "dev-hw", Topic: "$oc/devices/dev-hw/sys/properties/report", MsgID: "hw-1"},
		{DeviceID: "dev-hw", Topic: "$oc/devices/dev-hw/sys/properties/report", MsgID: "hw-2"},
	}, model.IngestResult{Accepted: 6, Persisted: 6, LocalPGPersisted: true, Status: "persisted"})

	for i := 0; i < 6; i++ {
		select {
		case <-ch:
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for 1:1 cloud ACK %d/6", i+1)
		}
	}

	cancel()
	<-done

	mu.Lock()
	defer mu.Unlock()
	if len(msgs) != 6 {
		t.Fatalf("expected 6 separate 1:1 cloud ACKs, got %d", len(msgs))
	}
	seenIDs := make(map[string]bool, 6)
	for _, m := range msgs {
		var p map[string]any
		if err := json.Unmarshal(m.payload, &p); err != nil {
			t.Fatalf("unmarshal cloud ack: %v", err)
		}
		idStr, _ := p["id"].(string)
		msgIDStr, _ := p["msg_id"].(string)
		if idStr == "" || msgIDStr == "" || idStr != msgIDStr {
			t.Fatalf("expected 1:1 cloud ACK with matching id and msg_id, got topic=%q payload=%+v", m.topic, p)
		}
		seenIDs[idStr] = true
	}
	for _, want := range []string{"ali-1", "ali-2", "one-1", "one-2", "hw-1", "hw-2"} {
		if !seenIDs[want] {
			t.Fatalf("missing 1:1 cloud ACK for %q", want)
		}
	}
}

func TestSanitizeReplySegment_And_InternalReplyTopicValidation(t *testing.T) {
	// Invalid UTF-8, NUL, control bytes (<=0x1f, 0x7f), wildcards, and >128 byte truncation.
	bad := "req/\x00\x07+id#\x7f\xff\xfe" + strings.Repeat("a", 200)
	sanitized := sanitizeReplySegment(bad)
	if len(sanitized) > maxReplySegmentBytes {
		t.Fatalf("expected sanitized segment <= %d bytes, got %d", maxReplySegmentBytes, len(sanitized))
	}
	if strings.ContainsAny(sanitized, "/+#\x00\x07\x7f") {
		t.Fatalf("sanitized segment retained forbidden bytes: %q", sanitized)
	}
	if sanitized == "" {
		t.Fatalf("expected non-empty sanitized segment")
	}

	// Multi-byte UTF-8 boundary truncation must never split a rune.
	utf8Long := strings.Repeat("€", 60) // 180 bytes
	trunc := sanitizeReplySegment(utf8Long)
	if len(trunc) > maxReplySegmentBytes || len(trunc)%3 != 0 {
		t.Fatalf("expected valid UTF-8 boundary truncation <= 128 bytes, got len=%d (%q)", len(trunc), trunc)
	}

	// isAllowedInternalReplyTopic must reject NUL, control bytes, invalid UTF-8, and >512 byte topics.
	for _, badTopic := range []string{
		"devices/dev1\x00/telemetry/ack",
		"devices/dev1\n/telemetry/ack",
		"devices/dev1\x7f/telemetry/ack",
		"devices/\xff/telemetry/ack",
		"devices/" + strings.Repeat("d", 520) + "/telemetry/ack",
	} {
		if isAllowedInternalReplyTopic(badTopic) {
			t.Fatalf("expected isAllowedInternalReplyTopic(%q) = false", badTopic)
		}
	}
}

func TestBusinessAckDispatcher_AsyncConcurrencyThroughputAndWaitGroupDrain(t *testing.T) {
	cfg := &config.Config{
		BusinessAckEnabled:     true,
		BusinessAckBatchWindow: 0,
		BusinessAckMaxBatch:    100,
		BusinessAckQoS:         1,
	}

	const total = 48
	var active atomic.Int32
	var maxActive atomic.Int32
	var completed atomic.Int32
	firstStarted := make(chan struct{})
	var startOnce sync.Once

	d := NewBusinessAckDispatcher(cfg, nil, func(_ string, _ int, _ []byte) error {
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		startOnce.Do(func() { close(firstStarted) })
		time.Sleep(25 * time.Millisecond)
		active.Add(-1)
		completed.Add(1)
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.Run(ctx)
	}()

	start := time.Now()
	for i := 0; i < total; i++ {
		d.EnqueueEvents([]model.TelemetryEvent{{
			DeviceID: fmt.Sprintf("dev-async-%d", i),
			Topic:    fmt.Sprintf("devices/dev-async-%d/telemetry", i),
			MsgID:    fmt.Sprintf("m-%d", i),
		}}, model.IngestResult{Accepted: 1, Persisted: 1, LocalPGPersisted: true, Status: "persisted"})
	}

	// Cancel as soon as publishes begin so Run must drain all queued items and wait on pubWG.
	<-firstStarted
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Run WaitGroup drain")
	}
	elapsed := time.Since(start)

	if got := completed.Load(); got != total {
		t.Fatalf("expected all %d async publishes drained before Run returned, got %d", total, got)
	}
	if peak := maxActive.Load(); peak <= 1 || peak > businessAckPublishConcurrency {
		t.Fatalf("expected concurrent bounded publish in (1..%d], got maxActive=%d", businessAckPublishConcurrency, peak)
	}
	if elapsed > 600*time.Millisecond {
		t.Fatalf("expected concurrent pipelined publish << serialized 1200ms, took %v", elapsed)
	}
	st := d.Stats()
	if st.SentTotal != total || st.AckedEventsTotal != total || st.FailedTotal != 0 {
		t.Fatalf("unexpected stats after WaitGroup drain: %+v", st)
	}
}

func TestBusinessAckDispatcher_OneToOneTopicsBypassBatchWindow(t *testing.T) {
	cfg := &config.Config{
		BusinessAckEnabled:     true,
		BusinessAckBatchWindow: 500 * time.Millisecond,
		BusinessAckMaxBatch:    100,
	}

	ch := make(chan publishedAckMsg, 8)
	d := NewBusinessAckDispatcher(cfg, nil, func(topic string, qos int, payload []byte) error {
		ch <- publishedAckMsg{topic: topic, qos: qos, payload: append([]byte(nil), payload...)}
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.Run(ctx)
	}()

	d.EnqueueEvents([]model.TelemetryEvent{
		{DeviceID: "dev-co", Topic: "devices/dev-co/telemetry", MsgID: "co-1"},
		{DeviceID: "dev-ali", Topic: "/sys/pk1/dev-ali/thing/event/property/post", MsgID: "ali-1"},
		{DeviceID: "dev-one", Topic: "$sys/pid1/dev-one/thing/property/post", MsgID: "one-1"},
		{DeviceID: "dev-hw", Topic: "$oc/devices/dev-hw/sys/properties/report", MsgID: "hw-1"},
	}, model.IngestResult{Accepted: 4, Persisted: 4, LocalPGPersisted: true, Status: "persisted"})

	// All 3 1:1 cloud replies must arrive immediately without waiting for the 500ms batchWindow.
	immediate := make(map[string]bool, 3)
	deadline := time.After(150 * time.Millisecond)
	for len(immediate) < 3 {
		select {
		case m := <-ch:
			if m.topic == "devices/dev-co/telemetry/ack" {
				t.Fatalf("coalesced std topic must wait for batchWindow, flushed early: %+v", m)
			}
			immediate[m.topic] = true
		case <-deadline:
			t.Fatalf("timed out waiting for immediate 1:1 replies (got %v)", immediate)
		}
	}

	cancel()
	<-done
	select {
	case m := <-ch:
		if m.topic != "devices/dev-co/telemetry/ack" {
			t.Fatalf("unexpected trailing topic: %q", m.topic)
		}
	default:
		t.Fatalf("expected buffered coalesced std ACK flushed on cancel")
	}
}

func TestHTTP_SinglePassJSONArrayAndMaxJSONDepth(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	var mu sync.Mutex
	var got []model.TelemetryEvent
	httpSrc := NewHTTPSource(cfg, auth, nil, nil, cache, codecs, func(_ context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
		mu.Lock()
		got = append(got, events...)
		mu.Unlock()
		return model.IngestResult{Accepted: len(events), Status: "shadow_only"}, nil
	}, &testMetrics{})

	// 1. ThingsBoard array preserves int64 precision, unique DedupKeys, and ignores '{'/[' inside strings.
	tbBody := `[{"ts":1733740800000,"values":{"meter":9007199254740993,"note":"{{[[nested-in-str]]}}"}},{"ts":1733740800000,"values":{"meter":9007199254740993}}]`
	reqTB := httptest.NewRequest(http.MethodPost, "/api/v1/ingest", strings.NewReader(tbBody))
	reqTB.Header.Set("X-Device-ID", "dev1")
	reqTB.Header.Set("X-Device-Secret", "dev-secret-123")
	recTB := httptest.NewRecorder()
	httpSrc.Handler().ServeHTTP(recTB, reqTB)
	if recTB.Code != http.StatusOK {
		t.Fatalf("expected 200 for ThingsBoard JSON array, got %d (%s)", recTB.Code, recTB.Body.String())
	}
	mu.Lock()
	if len(got) != 2 || got[0].Protocol != "thingsboard" || got[0].Fields["meter"] != int64(9007199254740993) ||
		got[0].DedupKey == "" || got[0].DedupKey == got[1].DedupKey {
		mu.Unlock()
		t.Fatalf("unexpected ThingsBoard array events: %+v", got)
	}
	mu.Unlock()

	// 2. Depth > codec.MaxJSONDepth (outer '[' + 32 nested objects = 33) must be rejected with 400.
	var deep strings.Builder
	deep.WriteByte('[')
	for i := 0; i < codec.MaxJSONDepth; i++ {
		deep.WriteString(`{"a":`)
	}
	deep.WriteString("1")
	for i := 0; i < codec.MaxJSONDepth; i++ {
		deep.WriteByte('}')
	}
	deep.WriteByte(']')
	reqDeep := httptest.NewRequest(http.MethodPost, "/api/v1/ingest", strings.NewReader(deep.String()))
	reqDeep.Header.Set("X-Device-ID", "dev1")
	reqDeep.Header.Set("X-Device-Secret", "dev-secret-123")
	recDeep := httptest.NewRecorder()
	httpSrc.Handler().ServeHTTP(recDeep, reqDeep)
	if recDeep.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for depth > MaxJSONDepth JSON array, got %d (%s)", recDeep.Code, recDeep.Body.String())
	}
}
