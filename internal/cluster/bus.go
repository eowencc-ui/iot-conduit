package cluster

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// ChannelName is the default PostgreSQL LISTEN/NOTIFY channel for multi-instance sync.
	ChannelName = "iothub_cluster_events"

	EventCacheReload       = "cache_reload"
	EventSinkReload        = "sink_reload"
	EventKickDevice        = "kick_device"
	EventInvalidateTable   = "invalidate_table"
	EventInvalidateBacklog = "invalidate_backlog"
	EventSessionRevoke     = "session_revoke"
	EventTLSReload         = "tls_reload"

	// MaxPayloadBytes keeps pg_notify payloads safely below PostgreSQL's 8000-byte NOTIFY limit.
	MaxPayloadBytes = 7500

	defaultInitialBackoff = 500 * time.Millisecond
	defaultMaxBackoff     = 30 * time.Second
	defaultConnectTimeout = 10 * time.Second
	defaultPublishTimeout = 2 * time.Second
	defaultPingInterval   = 30 * time.Second
	defaultPingTimeout    = 5 * time.Second
	defaultCoalesceWindow = 50 * time.Millisecond
)

// Event is the JSON payload broadcast over PostgreSQL LISTEN/NOTIFY between iot-hub replicas.
type Event struct {
	Type       string    `json:"type"`
	InstanceID string    `json:"instance_id"`
	TargetID   string    `json:"target_id,omitempty"`
	TS         time.Time `json:"ts"`
}

// Status is a point-in-time snapshot of the cluster bus state and counters.
type Status struct {
	Enabled        bool       `json:"enabled"`
	InstanceID     string     `json:"instance_id"`
	Connected      bool       `json:"connected"`
	EventsSent     uint64     `json:"events_sent"`
	EventsReceived uint64     `json:"events_received"`
	Reconnects     uint64     `json:"reconnects"`
	LastEventAt    *time.Time `json:"last_event_at,omitempty"`
}

// IsValidEventType reports whether typ is a supported cluster sync event type.
func IsValidEventType(typ string) bool {
	switch typ {
	case EventCacheReload,
		EventSinkReload,
		EventKickDevice,
		EventInvalidateTable,
		EventInvalidateBacklog,
		EventSessionRevoke,
		EventTLSReload:
		return true
	default:
		return false
	}
}

// Options configures a PostgreSQL LISTEN/NOTIFY Bus.
type Options struct {
	Enabled        bool
	DSN            string
	Pool           *pgxpool.Pool
	InstanceID     string
	Channel        string
	OnEvent        func(ctx context.Context, ev Event)
	OnFirstConnect func(ctx context.Context)
	OnReconnect    func(ctx context.Context)
}

type pgNotifier interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

type listenConn interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	WaitForNotification(ctx context.Context) (*pgconn.Notification, error)
	Close(ctx context.Context) error
}

type connectFunc func(ctx context.Context, dsn string) (listenConn, error)

// Bus synchronizes metadata cache invalidations, sink reloads, session revocations,
// and device kicks across multiple iot-hub replicas using PostgreSQL LISTEN/NOTIFY.
//
// The listener always holds a dedicated pgx.Connect connection (never drawn from pgxpool)
// with exponential-backoff reconnection and periodic keepalive checks.
type Bus struct {
	InstanceID string

	enabled  bool
	dsn      string
	channel  string
	notifier pgNotifier
	connect  connectFunc

	initialBackoff time.Duration
	maxBackoff     time.Duration
	connectTimeout time.Duration
	publishTimeout time.Duration
	pingInterval   time.Duration
	pingTimeout    time.Duration
	coalesceWindow time.Duration

	connected      atomic.Bool
	eventsSent     atomic.Uint64
	eventsReceived atomic.Uint64
	reconnects     atomic.Uint64

	mu             sync.RWMutex
	onEvent        func(ctx context.Context, ev Event)
	onFirstConnect func(ctx context.Context)
	onReconnect    func(ctx context.Context)
	lastEventAt    *time.Time

	coalesceMu      sync.Mutex
	coalesceActive  bool
	coalescePending map[string]Event
	coalesceNotify  chan struct{}
}

// NewBus constructs a cluster Bus. When Enabled is false or Pool is nil, Publish gracefully no-ops.
// When Enabled is false or DSN is empty, Start blocks until ctx is canceled without connecting.
func NewBus(opts Options) *Bus {
	instanceID := strings.TrimSpace(opts.InstanceID)
	if instanceID == "" {
		instanceID = generateInstanceID()
	}
	channel := strings.TrimSpace(opts.Channel)
	if channel == "" {
		channel = ChannelName
	} else if !isValidPGIdent(channel) {
		slog.Warn("invalid cluster channel name; falling back to default", "channel", channel, "default", ChannelName)
		channel = ChannelName
	}

	b := &Bus{
		InstanceID:     instanceID,
		enabled:        opts.Enabled,
		dsn:            strings.TrimSpace(opts.DSN),
		channel:        channel,
		connect:        defaultConnect,
		initialBackoff: defaultInitialBackoff,
		maxBackoff:     defaultMaxBackoff,
		connectTimeout: defaultConnectTimeout,
		publishTimeout: defaultPublishTimeout,
		pingInterval:   defaultPingInterval,
		pingTimeout:    defaultPingTimeout,
		coalesceWindow: defaultCoalesceWindow,
		onEvent:        opts.OnEvent,
		onFirstConnect: opts.OnFirstConnect,
		onReconnect:    opts.OnReconnect,
	}
	if opts.Pool != nil {
		b.notifier = opts.Pool
	}
	return b
}

func defaultConnect(ctx context.Context, dsn string) (listenConn, error) {
	return pgx.Connect(ctx, dsn)
}

// SetOnEvent installs or replaces the callback fired for incoming peer events.
func (b *Bus) SetOnEvent(fn func(ctx context.Context, ev Event)) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.onEvent = fn
	b.mu.Unlock()
}

// SetOnFirstConnect installs or replaces the callback invoked once right after the initial LISTEN succeeds.
func (b *Bus) SetOnFirstConnect(fn func(ctx context.Context)) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.onFirstConnect = fn
	b.mu.Unlock()
}

// SetOnReconnect installs or replaces the callback fired after re-establishing a dropped LISTEN connection.
func (b *Bus) SetOnReconnect(fn func(ctx context.Context)) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.onReconnect = fn
	b.mu.Unlock()
}

// Start opens a dedicated pgx.Connect LISTEN connection on iothub_cluster_events and runs
// the reconnect loop until ctx is canceled.
func (b *Bus) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if b == nil || !b.enabled || b.dsn == "" {
		<-ctx.Done()
		return nil
	}

	notify := make(chan struct{}, 1)
	b.startCoalescer(notify)
	var coalesceWG sync.WaitGroup
	coalesceWG.Add(1)
	go func() {
		defer coalesceWG.Done()
		b.runCoalescer(ctx, notify)
	}()
	defer func() {
		b.stopCoalescer()
		coalesceWG.Wait()
	}()

	backoff := b.initialBackoff
	if backoff <= 0 {
		backoff = defaultInitialBackoff
	}
	maxBackoff := b.maxBackoff
	if maxBackoff < backoff {
		maxBackoff = backoff
	}

	hasConnectedOnce := false

	for ctx.Err() == nil {
		connCtx, connCancel := context.WithTimeout(ctx, b.connectTimeout)
		conn, err := b.connect(connCtx, b.dsn)
		connCancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			slog.Warn("cluster bus listener connect failed; backing off",
				"instance_id", b.InstanceID,
				"channel", b.channel,
				"backoff", backoff.String(),
				"err", err,
			)
			if !sleepCtx(ctx, backoff) {
				return nil
			}
			backoff = nextBackoff(backoff, maxBackoff)
			continue
		}

		listenCtx, listenCancel := context.WithTimeout(ctx, b.connectTimeout)
		_, err = conn.Exec(listenCtx, "LISTEN "+b.channel)
		listenCancel()
		if err != nil {
			closeListenConn(conn)
			if ctx.Err() != nil {
				return nil
			}
			slog.Warn("cluster bus LISTEN failed; backing off",
				"instance_id", b.InstanceID,
				"channel", b.channel,
				"backoff", backoff.String(),
				"err", err,
			)
			if !sleepCtx(ctx, backoff) {
				return nil
			}
			backoff = nextBackoff(backoff, maxBackoff)
			continue
		}

		backoff = b.initialBackoff
		if backoff <= 0 {
			backoff = defaultInitialBackoff
		}
		b.connected.Store(true)

		if hasConnectedOnce {
			b.reconnects.Add(1)
			slog.Info("cluster bus reconnected", "instance_id", b.InstanceID, "channel", b.channel)
			if cb := b.getOnReconnect(); cb != nil && ctx.Err() == nil {
				cb(ctx)
			}
		} else {
			hasConnectedOnce = true
			slog.Info("cluster bus listening", "instance_id", b.InstanceID, "channel", b.channel)
			if cb := b.getOnFirstConnect(); cb != nil && ctx.Err() == nil {
				cb(ctx)
			}
		}

		dropErr := b.listenLoop(ctx, conn)
		b.connected.Store(false)
		closeListenConn(conn)

		if ctx.Err() != nil {
			return nil
		}
		slog.Warn("cluster bus listener connection dropped; reconnecting",
			"instance_id", b.InstanceID,
			"channel", b.channel,
			"backoff", backoff.String(),
			"err", dropErr,
		)
		if !sleepCtx(ctx, backoff) {
			return nil
		}
		backoff = nextBackoff(backoff, maxBackoff)
	}

	return nil
}

func (b *Bus) listenLoop(ctx context.Context, conn listenConn) error {
	pingInterval := b.pingInterval
	if pingInterval <= 0 {
		pingInterval = defaultPingInterval
	}
	pingTimeout := b.pingTimeout
	if pingTimeout <= 0 {
		pingTimeout = defaultPingTimeout
	}

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		waitCtx, waitCancel := context.WithTimeout(ctx, pingInterval)
		notif, err := conn.WaitForNotification(waitCtx)
		waitCancel()

		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, context.DeadlineExceeded) {
				pctx, pcancel := context.WithTimeout(ctx, pingTimeout)
				_, pingErr := conn.Exec(pctx, "SELECT 1")
				pcancel()
				if pingErr != nil {
					return fmt.Errorf("keepalive ping failed: %w", pingErr)
				}
				continue
			}
			return err
		}

		if notif == nil {
			continue
		}
		if notif.Channel != "" && notif.Channel != b.channel {
			continue
		}
		b.handlePayload(ctx, notif.Payload)
	}
}

func (b *Bus) handlePayload(ctx context.Context, payload string) {
	if strings.TrimSpace(payload) == "" {
		return
	}
	var ev Event
	if err := json.Unmarshal([]byte(payload), &ev); err != nil {
		slog.Warn("cluster bus ignored malformed notification payload", "err", err)
		return
	}
	if ev.InstanceID == b.InstanceID {
		return
	}
	if !IsValidEventType(ev.Type) {
		slog.Debug("cluster bus ignored unknown event type", "type", ev.Type, "from", ev.InstanceID)
		return
	}

	now := time.Now().UTC()
	b.eventsReceived.Add(1)
	b.setLastEventAt(now)

	if isCoalescedEventType(ev.Type) && b.enqueueCoalesced(ev) {
		return
	}

	if cb := b.getOnEvent(); cb != nil {
		cb(ctx, ev)
	}
}

var coalesceEventOrder = []string{
	EventCacheReload,
	EventInvalidateTable,
	EventSinkReload,
	EventInvalidateBacklog,
}

func isCoalescedEventType(typ string) bool {
	switch typ {
	case EventCacheReload, EventInvalidateTable, EventSinkReload, EventInvalidateBacklog:
		return true
	default:
		return false
	}
}

func (b *Bus) startCoalescer(notify chan struct{}) {
	b.coalesceMu.Lock()
	b.coalesceActive = true
	b.coalescePending = make(map[string]Event)
	b.coalesceNotify = notify
	b.coalesceMu.Unlock()
}

func (b *Bus) stopCoalescer() {
	b.coalesceMu.Lock()
	b.coalesceActive = false
	b.coalescePending = nil
	b.coalesceNotify = nil
	b.coalesceMu.Unlock()
}

func (b *Bus) enqueueCoalesced(ev Event) bool {
	b.coalesceMu.Lock()
	if !b.coalesceActive {
		b.coalesceMu.Unlock()
		return false
	}
	if b.coalescePending == nil {
		b.coalescePending = make(map[string]Event)
	}
	if prev, exists := b.coalescePending[ev.Type]; exists {
		if prev.TargetID != ev.TargetID {
			ev.TargetID = ""
		}
	}
	b.coalescePending[ev.Type] = ev
	notify := b.coalesceNotify
	b.coalesceMu.Unlock()

	if notify != nil {
		select {
		case notify <- struct{}{}:
		default:
		}
	}
	return true
}

func (b *Bus) hasPendingCoalesced() bool {
	b.coalesceMu.Lock()
	n := len(b.coalescePending)
	b.coalesceMu.Unlock()
	return n > 0
}

func (b *Bus) drainCoalesced() []Event {
	b.coalesceMu.Lock()
	defer b.coalesceMu.Unlock()
	if len(b.coalescePending) == 0 {
		return nil
	}
	batch := make([]Event, 0, len(b.coalescePending))
	for _, typ := range coalesceEventOrder {
		if ev, ok := b.coalescePending[typ]; ok {
			batch = append(batch, ev)
			delete(b.coalescePending, typ)
		}
	}
	for typ, ev := range b.coalescePending {
		batch = append(batch, ev)
		delete(b.coalescePending, typ)
	}
	return batch
}

func (b *Bus) runCoalescer(ctx context.Context, notify <-chan struct{}) {
	window := b.coalesceWindow
	if window <= 0 {
		window = defaultCoalesceWindow
	}
	for {
		if !b.hasPendingCoalesced() {
			select {
			case <-ctx.Done():
				return
			case <-notify:
			}
			if !b.hasPendingCoalesced() {
				continue
			}
		}

		timer := time.NewTimer(window)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}

		batch := b.drainCoalesced()
		if len(batch) == 0 {
			continue
		}
		if cb := b.getOnEvent(); cb != nil && ctx.Err() == nil {
			for _, ev := range batch {
				if ctx.Err() != nil {
					return
				}
				cb(ctx, ev)
			}
		}
	}
}

// Publish broadcasts a typed Event via pg_notify using the configured pool.
// When the bus is disabled or has no pool, Publish is a graceful no-op returning nil.
func (b *Bus) Publish(ctx context.Context, typ, targetID string) error {
	if b == nil || !b.enabled || b.notifier == nil {
		return nil
	}
	typ = strings.TrimSpace(typ)
	if !IsValidEventType(typ) {
		return fmt.Errorf("cluster: unsupported event type %q", typ)
	}

	now := time.Now().UTC()
	ev := Event{
		Type:       typ,
		InstanceID: b.InstanceID,
		TargetID:   strings.TrimSpace(targetID),
		TS:         now,
	}
	raw, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("cluster: marshal event: %w", err)
	}
	if len(raw) >= MaxPayloadBytes {
		return fmt.Errorf("cluster: event payload size %d exceeds limit (< %d bytes)", len(raw), MaxPayloadBytes)
	}

	if ctx == nil {
		ctx = context.Background()
	}
	timeout := b.publishTimeout
	if timeout <= 0 {
		timeout = defaultPublishTimeout
	}
	pctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if _, err := b.notifier.Exec(pctx, "SELECT pg_notify($1, $2)", b.channel, string(raw)); err != nil {
		return fmt.Errorf("cluster: pg_notify %s: %w", typ, err)
	}

	b.eventsSent.Add(1)
	b.setLastEventAt(now)
	return nil
}

// Status returns a race-free snapshot of the cluster bus state and metrics.
func (b *Bus) Status() Status {
	if b == nil {
		return Status{}
	}
	b.mu.RLock()
	var lastCopy *time.Time
	if b.lastEventAt != nil {
		t := *b.lastEventAt
		lastCopy = &t
	}
	b.mu.RUnlock()

	return Status{
		Enabled:        b.enabled,
		InstanceID:     b.InstanceID,
		Connected:      b.connected.Load(),
		EventsSent:     b.eventsSent.Load(),
		EventsReceived: b.eventsReceived.Load(),
		Reconnects:     b.reconnects.Load(),
		LastEventAt:    lastCopy,
	}
}

func (b *Bus) getOnEvent() func(ctx context.Context, ev Event) {
	b.mu.RLock()
	fn := b.onEvent
	b.mu.RUnlock()
	return fn
}

func (b *Bus) getOnFirstConnect() func(ctx context.Context) {
	b.mu.RLock()
	fn := b.onFirstConnect
	b.mu.RUnlock()
	return fn
}

func (b *Bus) getOnReconnect() func(ctx context.Context) {
	b.mu.RLock()
	fn := b.onReconnect
	b.mu.RUnlock()
	return fn
}

func (b *Bus) setLastEventAt(t time.Time) {
	b.mu.Lock()
	ts := t.UTC()
	b.lastEventAt = &ts
	b.mu.Unlock()
}

func closeListenConn(conn listenConn) {
	if conn == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = conn.Close(ctx)
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func nextBackoff(cur, max time.Duration) time.Duration {
	if cur <= 0 {
		return defaultInitialBackoff
	}
	next := cur * 2
	if next > max {
		return max
	}
	return next
}

func isValidPGIdent(s string) bool {
	if len(s) == 0 || len(s) > 63 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if i == 0 {
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_') {
				return false
			}
		} else {
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_') {
				return false
			}
		}
	}
	return true
}

func generateInstanceID() string {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "iothub"
	}
	var cleaned strings.Builder
	for _, r := range strings.TrimSpace(host) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			cleaned.WriteRune(r)
		} else {
			cleaned.WriteByte('-')
		}
		if cleaned.Len() >= 24 {
			break
		}
	}
	h := strings.Trim(cleaned.String(), "-")
	if h == "" {
		h = "iothub"
	}
	var rnd [6]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return fmt.Sprintf("%s-%x", h, time.Now().UnixNano())
	}
	return fmt.Sprintf("%s-%s", h, hex.EncodeToString(rnd[:]))
}
