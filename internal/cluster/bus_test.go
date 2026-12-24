package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

type fakeNotifier struct {
	mu      sync.Mutex
	calls   []notifyCall
	err     error
	blockCh chan struct{}
}

type notifyCall struct {
	sql     string
	channel string
	payload string
}

func (f *fakeNotifier) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	if f.blockCh != nil {
		select {
		case <-f.blockCh:
		case <-ctx.Done():
			return pgconn.CommandTag{}, ctx.Err()
		}
	}
	if f.err != nil {
		return pgconn.CommandTag{}, f.err
	}
	var ch, payload string
	if len(arguments) >= 2 {
		ch, _ = arguments[0].(string)
		payload, _ = arguments[1].(string)
	}
	f.mu.Lock()
	f.calls = append(f.calls, notifyCall{sql: sql, channel: ch, payload: payload})
	f.mu.Unlock()
	return pgconn.CommandTag{}, nil
}

type fakeListenConn struct {
	mu        sync.Mutex
	execSQLs  []string
	listenErr error
	pingErr   error
	notifCh   chan *pgconn.Notification
	dropErrCh chan error
	closed    atomic.Bool
}

func newFakeListenConn() *fakeListenConn {
	return &fakeListenConn{
		notifCh:   make(chan *pgconn.Notification, 16),
		dropErrCh: make(chan error, 1),
	}
}

func (c *fakeListenConn) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	c.mu.Lock()
	c.execSQLs = append(c.execSQLs, sql)
	c.mu.Unlock()
	if strings.HasPrefix(sql, "LISTEN ") && c.listenErr != nil {
		return pgconn.CommandTag{}, c.listenErr
	}
	if sql == "SELECT 1" && c.pingErr != nil {
		return pgconn.CommandTag{}, c.pingErr
	}
	return pgconn.CommandTag{}, nil
}

func (c *fakeListenConn) WaitForNotification(ctx context.Context) (*pgconn.Notification, error) {
	select {
	case n := <-c.notifCh:
		return n, nil
	case err := <-c.dropErrCh:
		return nil, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *fakeListenConn) Close(_ context.Context) error {
	c.closed.Store(true)
	return nil
}

func TestBus_DisabledAndNilPoolNoOp(t *testing.T) {
	bDisabled := NewBus(Options{
		Enabled:    false,
		DSN:        "postgres://unused",
		InstanceID: "node-a",
	})
	if err := bDisabled.Publish(context.Background(), EventCacheReload, "prod-1"); err != nil {
		t.Fatalf("disabled Publish should no-op, got: %v", err)
	}
	st := bDisabled.Status()
	if st.Enabled || st.Connected || st.EventsSent != 0 || st.InstanceID != "node-a" {
		t.Fatalf("unexpected disabled status: %+v", st)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := bDisabled.Start(ctx); err != nil {
		t.Fatalf("disabled Start should return nil on cancel, got: %v", err)
	}

	// Enabled bus with nil Pool must also no-op safely on Publish.
	bNilPool := NewBus(Options{
		Enabled:    true,
		DSN:        "postgres://unused",
		Pool:       nil,
		InstanceID: "node-b",
	})
	if err := bNilPool.Publish(context.Background(), EventKickDevice, "dev-1"); err != nil {
		t.Fatalf("nil-pool Publish should no-op, got: %v", err)
	}
	if bNilPool.Status().EventsSent != 0 {
		t.Fatalf("expected 0 EventsSent with nil pool")
	}
}

func TestBus_PublishAllTypesValidationAndPayloadLimit(t *testing.T) {
	fn := &fakeNotifier{}
	b := NewBus(Options{
		Enabled:    true,
		InstanceID: "node-pub-1",
	})
	b.notifier = fn

	allTypes := []string{
		EventCacheReload,
		EventSinkReload,
		EventKickDevice,
		EventInvalidateTable,
		EventInvalidateBacklog,
		EventSessionRevoke,
		EventTLSReload,
	}
	for _, typ := range allTypes {
		if err := b.Publish(context.Background(), typ, "target-"+typ); err != nil {
			t.Fatalf("Publish(%q) failed: %v", typ, err)
		}
	}

	if len(fn.calls) != len(allTypes) {
		t.Fatalf("expected %d pg_notify calls, got %d", len(allTypes), len(fn.calls))
	}
	for i, typ := range allTypes {
		call := fn.calls[i]
		if call.sql != "SELECT pg_notify($1, $2)" || call.channel != ChannelName {
			t.Fatalf("unexpected call[%d]: %+v", i, call)
		}
		var ev Event
		if err := json.Unmarshal([]byte(call.payload), &ev); err != nil {
			t.Fatalf("invalid json payload[%d]: %v", i, err)
		}
		if ev.Type != typ || ev.InstanceID != "node-pub-1" || ev.TargetID != "target-"+typ || ev.TS.IsZero() {
			t.Fatalf("unexpected event[%d]: %+v", i, ev)
		}
	}

	st := b.Status()
	if st.EventsSent != uint64(len(allTypes)) || st.LastEventAt == nil {
		t.Fatalf("unexpected status after publish: %+v", st)
	}

	// Unsupported event type must fail.
	if err := b.Publish(context.Background(), "unknown_event", "x"); err == nil {
		t.Fatalf("expected error for unsupported event type")
	}

	// Oversized payload (>= 7500 bytes) must be rejected safely.
	hugeTarget := strings.Repeat("a", MaxPayloadBytes)
	if err := b.Publish(context.Background(), EventCacheReload, hugeTarget); err == nil {
		t.Fatalf("expected error for payload >= %d bytes", MaxPayloadBytes)
	}

	// Bounded publish timeout must expire if notifier stalls.
	stalled := &fakeNotifier{blockCh: make(chan struct{})}
	b.notifier = stalled
	b.publishTimeout = 40 * time.Millisecond
	if err := b.Publish(context.Background(), EventCacheReload, "slow"); err == nil {
		t.Fatalf("expected publish timeout error")
	}
}

func TestBus_ListenPeerEventsIgnoreSelfAndMalformed(t *testing.T) {
	conn := newFakeListenConn()
	var (
		mu       sync.Mutex
		received []Event
	)
	gotEvent := make(chan Event, 4)

	b := NewBus(Options{
		Enabled:    true,
		DSN:        "postgres://fake",
		InstanceID: "node-1",
		Channel:    "bad; DROP TABLE x", // invalid ident must fall back to ChannelName
		OnEvent: func(_ context.Context, ev Event) {
			mu.Lock()
			received = append(received, ev)
			mu.Unlock()
			gotEvent <- ev
		},
	})
	b.initialBackoff = 10 * time.Millisecond
	b.maxBackoff = 50 * time.Millisecond
	b.connect = func(_ context.Context, _ string) (listenConn, error) {
		return conn, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- b.Start(ctx)
	}()

	// Wait until connected.
	deadline := time.Now().Add(2 * time.Second)
	for !b.Status().Connected && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !b.Status().Connected {
		t.Fatalf("bus did not become connected")
	}

	// Verify LISTEN used safe default channel name.
	conn.mu.Lock()
	sqls := append([]string(nil), conn.execSQLs...)
	conn.mu.Unlock()
	if len(sqls) == 0 || sqls[0] != "LISTEN "+ChannelName {
		t.Fatalf("expected LISTEN %s, got %v", ChannelName, sqls)
	}

	// 1. Self event must be ignored.
	selfRaw, _ := json.Marshal(Event{Type: EventCacheReload, InstanceID: "node-1", TargetID: "p1", TS: time.Now().UTC()})
	conn.notifCh <- &pgconn.Notification{Channel: ChannelName, Payload: string(selfRaw)}

	// 2. Malformed JSON must be ignored.
	conn.notifCh <- &pgconn.Notification{Channel: ChannelName, Payload: "{bad-json"}

	// 3. Unknown event type must be ignored.
	unkRaw, _ := json.Marshal(Event{Type: "bogus_op", InstanceID: "node-2", TargetID: "p1", TS: time.Now().UTC()})
	conn.notifCh <- &pgconn.Notification{Channel: ChannelName, Payload: string(unkRaw)}

	// 4. Valid peer event must trigger OnEvent.
	peerRaw, _ := json.Marshal(Event{Type: EventKickDevice, InstanceID: "node-2", TargetID: "dev-99", TS: time.Now().UTC()})
	conn.notifCh <- &pgconn.Notification{Channel: ChannelName, Payload: string(peerRaw)}

	select {
	case ev := <-gotEvent:
		if ev.Type != EventKickDevice || ev.InstanceID != "node-2" || ev.TargetID != "dev-99" {
			t.Fatalf("unexpected peer event: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for peer event")
	}

	st := b.Status()
	if st.EventsReceived != 1 || st.Reconnects != 0 || st.LastEventAt == nil {
		t.Fatalf("unexpected status: %+v", st)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Start returned error on cancel: %v", err)
	}
	if !conn.closed.Load() {
		t.Fatalf("expected listen connection to be closed on shutdown")
	}
	if b.Status().Connected {
		t.Fatalf("expected Connected=false after shutdown")
	}
}

func TestBus_ReconnectFiresOnReconnectAndBackoff(t *testing.T) {
	conn1 := newFakeListenConn()
	conn2 := newFakeListenConn()
	var attempts atomic.Int32
	reconnectedCh := make(chan struct{}, 2)
	gotEvent := make(chan Event, 2)

	b := NewBus(Options{
		Enabled:    true,
		DSN:        "postgres://fake",
		InstanceID: "node-1",
	})
	b.initialBackoff = 15 * time.Millisecond
	b.maxBackoff = 60 * time.Millisecond
	b.SetOnReconnect(func(_ context.Context) {
		reconnectedCh <- struct{}{}
	})
	b.SetOnEvent(func(_ context.Context, ev Event) {
		gotEvent <- ev
	})
	b.connect = func(_ context.Context, _ string) (listenConn, error) {
		n := attempts.Add(1)
		switch n {
		case 1:
			return conn1, nil
		case 2:
			return nil, errors.New("temporary pg restart")
		default:
			return conn2, nil
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- b.Start(ctx)
	}()

	// Wait for initial connection.
	deadline := time.Now().Add(2 * time.Second)
	for !b.Status().Connected && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !b.Status().Connected {
		t.Fatalf("initial connect failed")
	}
	select {
	case <-reconnectedCh:
		t.Fatalf("OnReconnect must NOT fire on initial connect")
	default:
	}

	// Simulate connection drop.
	conn1.dropErrCh <- errors.New("unexpected EOF")

	// Wait for OnReconnect after transient error (#2) and reconnect (#3).
	select {
	case <-reconnectedCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for OnReconnect")
	}

	if !conn1.closed.Load() {
		t.Fatalf("expected dropped conn1 to be closed")
	}
	if b.Status().Reconnects != 1 || !b.Status().Connected {
		t.Fatalf("expected Reconnects=1 and Connected=true, got %+v", b.Status())
	}

	// Verify peer events flow on conn2.
	peerRaw, _ := json.Marshal(Event{Type: EventSinkReload, InstanceID: "node-2", TargetID: "sink-7", TS: time.Now().UTC()})
	conn2.notifCh <- &pgconn.Notification{Channel: ChannelName, Payload: string(peerRaw)}
	select {
	case ev := <-gotEvent:
		if ev.Type != EventSinkReload || ev.TargetID != "sink-7" {
			t.Fatalf("unexpected post-reconnect event: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for post-reconnect event")
	}

	cancel()
	<-done
}

func TestBus_KeepalivePingFailureTriggersReconnect(t *testing.T) {
	conn1 := newFakeListenConn()
	conn1.pingErr = errors.New("broken pipe")
	conn2 := newFakeListenConn()
	var attempts atomic.Int32
	reconnectedCh := make(chan struct{}, 2)

	b := NewBus(Options{
		Enabled:    true,
		DSN:        "postgres://fake",
		InstanceID: "node-ka",
		OnReconnect: func(_ context.Context) {
			reconnectedCh <- struct{}{}
		},
	})
	b.initialBackoff = 10 * time.Millisecond
	b.maxBackoff = 40 * time.Millisecond
	b.pingInterval = 25 * time.Millisecond
	b.pingTimeout = 20 * time.Millisecond
	b.connect = func(_ context.Context, _ string) (listenConn, error) {
		if attempts.Add(1) == 1 {
			return conn1, nil
		}
		return conn2, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- b.Start(ctx)
	}()

	select {
	case <-reconnectedCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("expected keepalive ping failure to trigger reconnect")
	}
	if b.Status().Reconnects < 1 {
		t.Fatalf("expected Reconnects >= 1, got %d", b.Status().Reconnects)
	}

	cancel()
	<-done
}

func TestBus_ConcurrentPublishAndStatusRace(t *testing.T) {
	fn := &fakeNotifier{}
	b := NewBus(Options{
		Enabled:    true,
		InstanceID: "node-race",
	})
	b.notifier = fn

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_ = b.Publish(context.Background(), EventCacheReload, "p")
				_ = b.Status()
			}
		}()
	}
	wg.Wait()

	if got := b.Status().EventsSent; got != 160 {
		t.Fatalf("expected 160 EventsSent, got %d", got)
	}
}

func TestBus_CoalescingAndImmediateEvents(t *testing.T) {
	conn := newFakeListenConn()
	var (
		mu       sync.Mutex
		received []Event
	)
	immediateCh := make(chan Event, 8)
	coalescedCh := make(chan Event, 8)

	b := NewBus(Options{
		Enabled:    true,
		DSN:        "postgres://fake",
		InstanceID: "node-coalesce",
		OnEvent: func(_ context.Context, ev Event) {
			mu.Lock()
			received = append(received, ev)
			mu.Unlock()
			if isCoalescedEventType(ev.Type) {
				coalescedCh <- ev
			} else {
				immediateCh <- ev
			}
		},
	})
	b.initialBackoff = 10 * time.Millisecond
	b.maxBackoff = 40 * time.Millisecond
	if b.coalesceWindow != 50*time.Millisecond {
		t.Fatalf("expected default coalesceWindow 50ms, got %v", b.coalesceWindow)
	}
	b.coalesceWindow = 120 * time.Millisecond
	b.connect = func(_ context.Context, _ string) (listenConn, error) {
		return conn, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- b.Start(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for !b.Status().Connected && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !b.Status().Connected {
		t.Fatalf("bus did not become connected")
	}

	// Send bursts of coalesced events + immediate events.
	sendNotif := func(typ, target string) {
		raw, _ := json.Marshal(Event{
			Type:       typ,
			InstanceID: "peer-1",
			TargetID:   target,
			TS:         time.Now().UTC(),
		})
		conn.notifCh <- &pgconn.Notification{Channel: ChannelName, Payload: string(raw)}
	}

	for i := 0; i < 10; i++ {
		sendNotif(EventCacheReload, "prod-same")
		sendNotif(EventInvalidateBacklog, "sink-a")
	}
	sendNotif(EventInvalidateBacklog, "sink-b") // differing target merges to ""
	sendNotif(EventSinkReload, "sink-1")
	sendNotif(EventTLSReload, "server")
	sendNotif(EventKickDevice, "dev-7")

	// Immediate events must arrive quickly (< 40ms ideally, certainly < 1s) without waiting on coalescer.
	gotImm := make(map[string]Event)
	for len(gotImm) < 2 {
		select {
		case ev := <-immediateCh:
			gotImm[ev.Type] = ev
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for immediate events, got %v", gotImm)
		}
	}
	if gotImm[EventTLSReload].TargetID != "server" || gotImm[EventKickDevice].TargetID != "dev-7" {
		t.Fatalf("unexpected immediate events: %+v", gotImm)
	}

	// Coalesced batch must emit once per event type after ~50ms window.
	gotCoal := make(map[string]Event)
	for len(gotCoal) < 3 {
		select {
		case ev := <-coalescedCh:
			if _, dup := gotCoal[ev.Type]; dup {
				t.Fatalf("expected at most 1 coalesced event for %s, got duplicate %+v", ev.Type, ev)
			}
			gotCoal[ev.Type] = ev
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for coalesced events, got %v", gotCoal)
		}
	}
	if gotCoal[EventCacheReload].TargetID != "prod-same" {
		t.Fatalf("expected identical TargetID preserved for cache_reload, got %q", gotCoal[EventCacheReload].TargetID)
	}
	if gotCoal[EventInvalidateBacklog].TargetID != "" {
		t.Fatalf("expected differing TargetIDs merged to empty for invalidate_backlog, got %q", gotCoal[EventInvalidateBacklog].TargetID)
	}
	if gotCoal[EventSinkReload].TargetID != "sink-1" {
		t.Fatalf("expected TargetID sink-1 for sink_reload, got %q", gotCoal[EventSinkReload].TargetID)
	}

	// Ensure no extra coalesced events leak later.
	select {
	case extra := <-coalescedCh:
		t.Fatalf("unexpected extra coalesced event: %+v", extra)
	case <-time.After(160 * time.Millisecond):
	}

	if st := b.Status(); st.EventsReceived != 24 {
		t.Fatalf("expected 24 raw events received, got %d", st.EventsReceived)
	}
	mu.Lock()
	totalDispatched := len(received)
	mu.Unlock()
	if totalDispatched != 5 {
		t.Fatalf("expected 5 total dispatched events (2 immediate + 3 coalesced), got %d", totalDispatched)
	}

	cancel()
	<-done
}

func TestBus_HandlePayloadWithoutStartDoesNotDropCoalescedEvents(t *testing.T) {
	var got []Event
	b := NewBus(Options{
		Enabled:    true,
		InstanceID: "node-direct",
		OnEvent: func(_ context.Context, ev Event) {
			got = append(got, ev)
		},
	})
	raw, _ := json.Marshal(Event{
		Type:       EventCacheReload,
		InstanceID: "peer-1",
		TargetID:   "prod-1",
		TS:         time.Now().UTC(),
	})
	b.handlePayload(context.Background(), string(raw))
	if len(got) != 1 || got[0].Type != EventCacheReload || got[0].TargetID != "prod-1" {
		t.Fatalf("expected direct handlePayload to deliver cache_reload without dropping, got %+v", got)
	}
}

func TestBus_SetOnFirstConnect_FiresOnceOnInitialListenOnly(t *testing.T) {
	conn1 := newFakeListenConn()
	conn2 := newFakeListenConn()
	var attempts atomic.Int32
	var firstCount atomic.Int32
	var reconnectCount atomic.Int32
	firstCh := make(chan bool, 2)
	reconnCh := make(chan struct{}, 2)

	b := NewBus(Options{
		Enabled:    true,
		DSN:        "postgres://fake",
		InstanceID: "node-first",
	})
	b.initialBackoff = 10 * time.Millisecond
	b.maxBackoff = 40 * time.Millisecond
	b.SetOnFirstConnect(func(ctx context.Context) {
		if ctx == nil {
			t.Errorf("SetOnFirstConnect received nil ctx")
		}
		firstCount.Add(1)
		firstCh <- b.Status().Connected
	})
	b.SetOnReconnect(func(_ context.Context) {
		reconnectCount.Add(1)
		reconnCh <- struct{}{}
	})
	b.connect = func(_ context.Context, _ string) (listenConn, error) {
		if attempts.Add(1) == 1 {
			return conn1, nil
		}
		return conn2, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- b.Start(ctx)
	}()

	select {
	case connected := <-firstCh:
		if !connected {
			t.Fatalf("expected Connected=true when OnFirstConnect fires after LISTEN")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for OnFirstConnect")
	}
	if firstCount.Load() != 1 || reconnectCount.Load() != 0 {
		t.Fatalf("expected firstCount=1 reconnectCount=0 on initial connect, got first=%d reconn=%d",
			firstCount.Load(), reconnectCount.Load())
	}

	// Simulate drop and reconnect; OnReconnect fires, OnFirstConnect must NOT fire again.
	conn1.dropErrCh <- errors.New("eof")
	select {
	case <-reconnCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for OnReconnect")
	}

	if firstCount.Load() != 1 || reconnectCount.Load() != 1 {
		t.Fatalf("expected firstCount=1 reconnectCount=1 after reconnect, got first=%d reconn=%d",
			firstCount.Load(), reconnectCount.Load())
	}

	cancel()
	<-done
}

func TestBus_CoalescedOrderInvalidateTableAfterCacheReload(t *testing.T) {
	conn := newFakeListenConn()
	var (
		mu    sync.Mutex
		order []Event
	)
	doneCh := make(chan struct{}, 1)

	b := NewBus(Options{
		Enabled:    true,
		DSN:        "postgres://fake",
		InstanceID: "node-order",
		OnEvent: func(_ context.Context, ev Event) {
			mu.Lock()
			order = append(order, ev)
			n := len(order)
			mu.Unlock()
			if n == 2 {
				select {
				case doneCh <- struct{}{}:
				default:
				}
			}
		},
	})
	b.initialBackoff = 10 * time.Millisecond
	b.maxBackoff = 40 * time.Millisecond
	b.coalesceWindow = 80 * time.Millisecond
	b.connect = func(_ context.Context, _ string) (listenConn, error) {
		return conn, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- b.Start(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for !b.Status().Connected && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !b.Status().Connected {
		t.Fatalf("bus did not become connected")
	}

	// Send EventInvalidateTable BEFORE EventCacheReload in the same coalescing window.
	inv1, _ := json.Marshal(Event{Type: EventInvalidateTable, InstanceID: "peer-1", TargetID: "tbl_a", TS: time.Now().UTC()})
	inv2, _ := json.Marshal(Event{Type: EventInvalidateTable, InstanceID: "peer-1", TargetID: "tbl_b", TS: time.Now().UTC()})
	rel, _ := json.Marshal(Event{Type: EventCacheReload, InstanceID: "peer-1", TargetID: "prod-1", TS: time.Now().UTC()})
	conn.notifCh <- &pgconn.Notification{Channel: ChannelName, Payload: string(inv1)}
	conn.notifCh <- &pgconn.Notification{Channel: ChannelName, Payload: string(inv2)}
	conn.notifCh <- &pgconn.Notification{Channel: ChannelName, Payload: string(rel)}

	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for coalesced CacheReload + InvalidateTable")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 {
		t.Fatalf("expected 2 coalesced events, got %+v", order)
	}
	if order[0].Type != EventCacheReload || order[1].Type != EventInvalidateTable {
		t.Fatalf("expected EventCacheReload before EventInvalidateTable, got %+v", order)
	}
	if order[1].TargetID != "" {
		t.Fatalf("expected differing TargetIDs on InvalidateTable merged to empty, got %q", order[1].TargetID)
	}

	cancel()
	<-done
}
