package source

import (
	"context"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"iot-hub/internal/model"
	"iot-hub/internal/store"
)

// IngestFunc submits decoded telemetry events into the ingestion pipeline synchronously.
type IngestFunc func(ctx context.Context, events []model.TelemetryEvent) (model.IngestResult, error)

// SecurityMetrics records security rejections and probe drops from protocol sources.
type SecurityMetrics interface {
	RecordAuthDenied()
	RecordACLDenied()
	RecordScannerDropped()
}

// MetricsHooks provides optional callback hooks for source-level counters when
// a full SecurityMetrics implementation is not supplied or needs wrapping.
type MetricsHooks struct {
	ScannerDropCounter func()
	ACLDeniedCounter   func()
	AuthDeniedCounter  func()
}

func (m *MetricsHooks) RecordScannerDropped() {
	if m != nil && m.ScannerDropCounter != nil {
		m.ScannerDropCounter()
	}
}

func (m *MetricsHooks) RecordACLDenied() {
	if m != nil && m.ACLDeniedCounter != nil {
		m.ACLDeniedCounter()
	}
}

func (m *MetricsHooks) RecordAuthDenied() {
	if m != nil && m.AuthDeniedCounter != nil {
		m.AuthDeniedCounter()
	}
}

// Kickable represents a connection-oriented source that can forcibly disconnect a device.
type Kickable interface {
	KickDevice(deviceID string) int
}

// SharedExternalKickable is optionally implemented by Kickable sources connected to a shared
// cluster-wide broker where peer replicas should kick only locally tracked clients
// instead of issuing redundant cluster-wide broker lookups.
type SharedExternalKickable interface {
	IsSharedExternalBroker() bool
	UntrackDevice(deviceID string)
	KickTrackedOnly(deviceID string) int
}

// DisallowedKickable is optionally implemented by Kickable sources that can sweep active
// sessions and disconnect any device that is no longer authorized.
type DisallowedKickable interface {
	KickDisallowed(ctx context.Context) int
}

// KickRegistry aggregates all active connection-oriented sources so an admin action
// can immediately disconnect a disabled or revoked device across all protocols.
type KickRegistry struct {
	mu      sync.RWMutex
	sources []Kickable
}

// NewKickRegistry creates an empty KickRegistry.
func NewKickRegistry() *KickRegistry {
	return &KickRegistry{}
}

// Register adds a Kickable source to the registry.
func (r *KickRegistry) Register(k Kickable) {
	if r == nil || k == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sources = append(r.sources, k)
}

// KickDevice disconnects all active sessions for deviceID across every registered source.
func (r *KickRegistry) KickDevice(deviceID string) int {
	if r == nil || strings.TrimSpace(deviceID) == "" {
		return 0
	}
	r.mu.RLock()
	sources := make([]Kickable, len(r.sources))
	copy(sources, r.sources)
	r.mu.RUnlock()

	total := 0
	for _, s := range sources {
		if s != nil {
			total += s.KickDevice(deviceID)
		}
	}
	return total
}

// KickLocalDevices disconnects active sessions for deviceID across node-local sources and
// kicks only locally tracked clientIDs on shared external brokers (without redundant broker-wide lookups).
func (r *KickRegistry) KickLocalDevices(deviceID string) int {
	if r == nil || strings.TrimSpace(deviceID) == "" {
		return 0
	}
	r.mu.RLock()
	sources := make([]Kickable, len(r.sources))
	copy(sources, r.sources)
	r.mu.RUnlock()

	total := 0
	for _, s := range sources {
		if s == nil {
			continue
		}
		if ext, ok := s.(SharedExternalKickable); ok && ext.IsSharedExternalBroker() {
			total += ext.KickTrackedOnly(deviceID)
			continue
		}
		total += s.KickDevice(deviceID)
	}
	return total
}

// KickDisallowed sweeps registered sources and disconnects active sessions whose
// devices were disabled, revoked, or deleted (e.g. during a cluster bus disconnect).
func (r *KickRegistry) KickDisallowed(ctx context.Context) int {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	sources := make([]Kickable, len(r.sources))
	copy(sources, r.sources)
	r.mu.RUnlock()

	total := 0
	for _, s := range sources {
		if dk, ok := s.(DisallowedKickable); ok && dk != nil {
			total += dk.KickDisallowed(ctx)
		}
	}
	return total
}

const defaultAuditQueueCap = 512

type auditWorkItem struct {
	st    *store.Store
	entry model.AuditLog
}

type boundedAuditQueue struct {
	once sync.Once
	ch   chan auditWorkItem
}

func (q *boundedAuditQueue) enqueue(st *store.Store, entry model.AuditLog) {
	if q == nil || st == nil {
		return
	}
	q.once.Do(func() {
		q.ch = make(chan auditWorkItem, defaultAuditQueueCap)
		go func() {
			for item := range q.ch {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = item.st.RecordAudit(ctx, item.entry)
				cancel()
			}
		}()
	})
	select {
	case q.ch <- auditWorkItem{st: st, entry: entry}:
	default:
		slog.Warn("source audit queue full; dropping audit record", "action", entry.Action, "actor", entry.Actor)
	}
}

func isBackpressureError(err error) bool {
	if err == nil {
		return false
	}
	var bp interface{ IsBackpressure() bool }
	if ok := asInterface(err, &bp); ok && bp.IsBackpressure() {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "backpressure") ||
		strings.Contains(msg, "queue full") ||
		strings.Contains(msg, "busy") ||
		strings.Contains(msg, "backlog")
}

func asInterface(err error, target *interface{ IsBackpressure() bool }) bool {
	type unwrapper interface{ Unwrap() error }
	for err != nil {
		if x, ok := err.(interface{ IsBackpressure() bool }); ok {
			*target = x
			return true
		}
		u, ok := err.(unwrapper)
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

const defaultSocketWriteTimeout = 5 * time.Second

func writeConnWithDeadline(conn net.Conn, data []byte) error {
	if conn == nil {
		return nil
	}
	_ = conn.SetWriteDeadline(time.Now().Add(defaultSocketWriteTimeout))
	_, err := conn.Write(data)
	return err
}

func writePacketWithDeadline(pc net.PacketConn, data []byte, addr net.Addr) error {
	if pc == nil {
		return nil
	}
	_ = pc.SetWriteDeadline(time.Now().Add(defaultSocketWriteTimeout))
	_, err := pc.WriteTo(data, addr)
	return err
}
