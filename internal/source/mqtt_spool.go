package source

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"iot-hub/internal/codec"
	"iot-hub/internal/model"
	"iot-hub/internal/pipeline"
	"iot-hub/internal/sink"

	"github.com/jackc/pgx/v5/pgconn"
)

const (
	defaultSpoolMaxBytes        int64 = 64 * 1024 * 1024
	defaultSpoolMaxEvents       int64 = 100000
	defaultSpoolSegmentMaxBytes int64 = 1024 * 1024 // 1 MiB
	defaultSpoolReplayBatchSize int   = 200
	defaultSpoolGroupMax        int   = 64
	defaultSpoolMinFreeBytes    int64 = 64 * 1024 * 1024
	defaultSpoolDLQListLimit    int   = 100
	maxSpoolDLQListLimit        int   = 500
)

// ErrSpoolBackpressure is returned when the spool reaches its event, byte, or disk-free watermark
// so the caller withholds MQTT ACK and preserves existing WAL data.
var ErrSpoolBackpressure = errors.New("mqtt spool backpressure: queue or disk watermark reached")

// ErrSpoolDurableUnavailable is returned when durable/always-mode spooling is required
// against a configured spool directory that is unavailable or unwritable.
var ErrSpoolDurableUnavailable = errors.New("mqtt spool durable storage unavailable")

var defaultSpoolBackoff = []time.Duration{
	500 * time.Millisecond,
	1 * time.Second,
	2 * time.Second,
	5 * time.Second,
	10 * time.Second,
	30 * time.Second,
}

// MQTTSpoolOptions configures NewMQTTCompensationSpoolWithOptions.
type MQTTSpoolOptions struct {
	Dir             string
	MaxBytes        int64
	MaxEvents       int
	Mode            string // "failover" (default) or "always"
	GroupMax        int    // max concurrent callers coalesced per fsync (1..512, default 64)
	MinFreeBytes    int64  // disk free watermark in bytes (0 disables when MinFreeExplicit=true)
	MinFreeExplicit bool
}

type memSpoolItem struct {
	events     []model.TelemetryEvent
	size       int64
	enqueuedAt time.Time
}

type walEnvelope struct {
	Events []model.TelemetryEvent `json:"events"`
}

type walEntry struct {
	rawLine []byte
	events  []model.TelemetryEvent
	size    int64
}

type groupCommitReq struct {
	events       []model.TelemetryEvent
	payload      []byte
	addEvents    int64
	addBytes     int64
	fromReplay   bool
	becomeLeader chan struct{}
	done         chan error
}

// MQTTCompensationSpool provides 2-layer fault compensation for external MQTT ingestion:
// Layer 1 (disk): segmented JSONL WAL with leader/follower group-commit fsync, 1 MiB segment
// rotation, atomic partial rewrite on mid-segment failure, batch bisection + poison-pill DLQ,
// disk free-space watermark protection, and crash recovery on restart.
// Layer 2 (memory): bounded in-memory retry queue when disk spool is disabled ("off"/"disabled")
// or the spool directory is unavailable.
type MQTTCompensationSpool struct {
	durable         bool
	dirConfigured   bool
	mode            string
	spoolDir        string
	maxBytes        int64
	maxEvents       int64
	segMaxBytes     int64
	batchSize       int
	groupMax        int
	minFreeBytes    int64
	minFreeExplicit bool
	backoff         []time.Duration
	diskStatsFn     func(string) (uint64, uint64, error)
	afterReadHook   func(string)

	// Lock ordering: dlqMu -> fileMu -> mu; groupMu is standalone (never nests other locks).
	dlqMu   sync.Mutex
	fileMu  sync.Mutex
	groupMu sync.Mutex
	mu      sync.Mutex

	groupQueue   []*groupCommitReq
	groupWriting bool

	activeFile  *os.File
	activeName  string
	activeBytes int64
	lastSegTS   int64
	seq         uint64
	lastDLQTS   int64
	dlqSeq      uint64

	pendingEvents     int64
	pendingBytes      int64
	oldestPendingTS   time.Time
	memQueue          []memSpoolItem
	backpressureAlert bool
	deadLetterEvents  int64
	deadLetterBytes   int64
	lastError         string
	sealed            bool

	enqueuedTotal    atomic.Int64
	replayedTotal    atomic.Int64
	droppedTotal     atomic.Int64
	withheldAckTotal atomic.Int64
	fsyncCount       atomic.Int64
	notifyCh         chan struct{}
}

// NewMQTTCompensationSpool constructs a bounded disk WAL spool with default options and
// automatic fallback to a bounded RAM queue when dir is empty, "off", "disabled", or unwritable.
func NewMQTTCompensationSpool(dir string, maxBytes int64, maxEvents int) *MQTTCompensationSpool {
	return NewMQTTCompensationSpoolWithOptions(MQTTSpoolOptions{
		Dir:             dir,
		MaxBytes:        maxBytes,
		MaxEvents:       maxEvents,
		Mode:            "failover",
		GroupMax:        defaultSpoolGroupMax,
		MinFreeBytes:    defaultSpoolMinFreeBytes,
		MinFreeExplicit: false,
	})
}

// NewMQTTCompensationSpoolWithOptions constructs a configurable disk WAL / RAM compensation spool.
func NewMQTTCompensationSpoolWithOptions(opts MQTTSpoolOptions) *MQTTCompensationSpool {
	maxBytes := opts.MaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultSpoolMaxBytes
	}
	maxEvents := opts.MaxEvents
	if maxEvents <= 0 {
		maxEvents = int(defaultSpoolMaxEvents)
	}
	mode := strings.ToLower(strings.TrimSpace(opts.Mode))
	if mode != "always" {
		mode = "failover"
	}
	groupMax := opts.GroupMax
	if groupMax == 0 {
		groupMax = defaultSpoolGroupMax
	} else if groupMax < 1 {
		groupMax = 1
	} else if groupMax > 512 {
		groupMax = 512
	}
	minFree := opts.MinFreeBytes
	if !opts.MinFreeExplicit && minFree <= 0 {
		minFree = defaultSpoolMinFreeBytes
	} else if minFree < 0 {
		minFree = 0
	}

	s := &MQTTCompensationSpool{
		mode:            mode,
		maxBytes:        maxBytes,
		maxEvents:       int64(maxEvents),
		segMaxBytes:     defaultSpoolSegmentMaxBytes,
		batchSize:       defaultSpoolReplayBatchSize,
		groupMax:        groupMax,
		minFreeBytes:    minFree,
		minFreeExplicit: opts.MinFreeExplicit,
		backoff:         append([]time.Duration(nil), defaultSpoolBackoff...),
		diskStatsFn:     diskSpaceStats,
		notifyCh:        make(chan struct{}, 1),
	}

	trimmed := strings.TrimSpace(opts.Dir)
	if trimmed == "" || strings.EqualFold(trimmed, "off") || strings.EqualFold(trimmed, "disabled") {
		s.durable = false
		s.dirConfigured = false
		return s
	}

	s.dirConfigured = true
	if err := ensureWritableSpoolDir(trimmed); err != nil {
		s.durable = false
		if s.mode == "always" {
			s.backpressureAlert = true
			s.lastError = fmt.Sprintf("%v (%s): %v", ErrSpoolDurableUnavailable, trimmed, err)
			slog.Error("mqtt spool dir unavailable in always mode; failing closed for durable writes", "dir", trimmed, "err", err)
		} else {
			s.lastError = fmt.Sprintf("disk spool unavailable (%s), using bounded RAM fallback: %v", trimmed, err)
			slog.Warn("mqtt spool dir unavailable; falling back to bounded RAM retry queue", "dir", trimmed, "err", err)
		}
		return s
	}

	s.durable = true
	s.spoolDir = trimmed
	if err := s.scanExistingLocked(); err != nil {
		s.lastError = err.Error()
		slog.Warn("mqtt spool startup scan warning", "dir", trimmed, "err", err)
	}
	return s
}

func ensureWritableSpoolDir(dir string) error {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	probe, err := os.CreateTemp(dir, ".spool-probe-*")
	if err != nil {
		return err
	}
	probePath := probe.Name()
	if closeErr := probe.Close(); closeErr != nil {
		_ = os.Remove(probePath)
		return closeErr
	}
	return os.Remove(probePath)
}

func (s *MQTTCompensationSpool) scanExistingLocked() error {
	entries, err := os.ReadDir(s.spoolDir)
	if err != nil {
		return err
	}

	var walFiles []string
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if strings.HasSuffix(name, ".wal.tmp") {
			_ = os.Remove(filepath.Join(s.spoolDir, name))
			continue
		}
		if strings.HasSuffix(name, ".wal") {
			walFiles = append(walFiles, name)
		}
	}
	sort.Strings(walFiles)

	var totalEvents, totalBytes int64
	var earliestTS time.Time
	for _, name := range walFiles {
		if ts, seq, ok := parseWALSegmentName(name); ok {
			if ts > s.lastSegTS {
				s.lastSegTS = ts
				s.seq = seq
			} else if ts == s.lastSegTS && seq > s.seq {
				s.seq = seq
			}
		}
		p := filepath.Join(s.spoolDir, name)
		data, readErr := os.ReadFile(p)
		if readErr != nil {
			return readErr
		}
		parsed := parseWALEntries(data, name)
		if len(parsed) == 0 {
			_ = os.Remove(p)
			continue
		}
		segTS := segmentTimestamp(p, name)
		if !segTS.IsZero() && (earliestTS.IsZero() || segTS.Before(earliestTS)) {
			earliestTS = segTS
		}
		for _, item := range parsed {
			totalEvents += int64(len(item.events))
			totalBytes += item.size
		}
	}
	s.pendingEvents = totalEvents
	s.pendingBytes = totalBytes
	s.oldestPendingTS = earliestTS

	dlqEvents, dlqBytes, maxDLQTS, maxDLQSeq := s.scanDLQDirLocked()
	s.lastDLQTS = maxDLQTS
	s.dlqSeq = maxDLQSeq
	s.deadLetterEvents = dlqEvents
	s.deadLetterBytes = dlqBytes
	return nil
}

func (s *MQTTCompensationSpool) scanDLQDirLocked() (dlqEvents, dlqBytes, maxTS int64, maxSeq uint64) {
	dlqDir := filepath.Join(s.spoolDir, "dlq")
	entries, err := os.ReadDir(dlqDir)
	if err != nil {
		return 0, 0, 0, 0
	}
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		p := filepath.Join(dlqDir, name)
		if strings.HasSuffix(name, ".tmp") {
			_ = os.Remove(p)
			continue
		}
		if !strings.HasSuffix(name, ".jsonl") {
			continue
		}
		if ts, seq, ok := parseDLQFileName(name); ok {
			if ts > maxTS {
				maxTS = ts
				maxSeq = seq
			} else if ts == maxTS && seq > maxSeq {
				maxSeq = seq
			}
		}
		parsed, fileBytes, readErr := parseDLQFile(p, name)
		if readErr != nil {
			continue
		}
		if len(parsed) == 0 {
			_ = os.Remove(p)
			continue
		}
		dlqEvents += int64(len(parsed))
		dlqBytes += fileBytes
	}
	return dlqEvents, dlqBytes, maxTS, maxSeq
}

func parseWALSegmentName(name string) (int64, uint64, bool) {
	if !strings.HasPrefix(name, "seg-") || !strings.HasSuffix(name, ".wal") {
		return 0, 0, false
	}
	core := strings.TrimSuffix(strings.TrimPrefix(name, "seg-"), ".wal")
	parts := strings.Split(core, "-")
	if len(parts) != 2 {
		return 0, 0, false
	}
	ts, err1 := strconv.ParseInt(parts[0], 10, 64)
	seq, err2 := strconv.ParseUint(parts[1], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return ts, seq, true
}

func parseDLQFileName(name string) (int64, uint64, bool) {
	if !strings.HasPrefix(name, "dlq-") || !strings.HasSuffix(name, ".jsonl") {
		return 0, 0, false
	}
	core := strings.TrimSuffix(strings.TrimPrefix(name, "dlq-"), ".jsonl")
	parts := strings.Split(core, "-")
	if len(parts) != 2 {
		return 0, 0, false
	}
	ts, err1 := strconv.ParseInt(parts[0], 10, 64)
	seq, err2 := strconv.ParseUint(parts[1], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return ts, seq, true
}

func segmentTimestamp(fullPath, name string) time.Time {
	if ts, _, ok := parseWALSegmentName(name); ok && ts > 0 {
		return time.Unix(0, ts).UTC()
	}
	if info, err := os.Stat(fullPath); err == nil {
		return info.ModTime().UTC()
	}
	return time.Now().UTC()
}

func parseWALEntries(data []byte, segName string) []walEntry {
	if len(data) == 0 {
		return nil
	}
	rawLines := bytes.SplitAfter(data, []byte("\n"))
	out := make([]walEntry, 0, len(rawLines))
	for _, line := range rawLines {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		var env walEnvelope
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		if err := dec.Decode(&env); err != nil {
			slog.Warn("mqtt spool skipping corrupt WAL line", "segment", segName, "err", err)
			continue
		}
		var evs []model.TelemetryEvent
		if env.Events != nil {
			if len(env.Events) == 0 {
				continue
			}
			evs = env.Events
		} else {
			var ev model.TelemetryEvent
			dec2 := json.NewDecoder(bytes.NewReader(trimmed))
			dec2.UseNumber()
			if err := dec2.Decode(&ev); err != nil {
				slog.Warn("mqtt spool skipping corrupt WAL line", "segment", segName, "err", err)
				continue
			}
			evs = []model.TelemetryEvent{ev}
		}
		for i := range evs {
			if evs[i].Fields != nil {
				if norm, normErr := codec.NormalizeJSONMap(evs[i].Fields); normErr == nil {
					evs[i].Fields = norm
				}
			}
		}
		normalizedLine := line
		if line[len(line)-1] != '\n' {
			normalizedLine = append(append([]byte(nil), trimmed...), '\n')
		}
		out = append(out, walEntry{
			rawLine: normalizedLine,
			events:  evs,
			size:    int64(len(normalizedLine)),
		})
	}
	return out
}

func (s *MQTTCompensationSpool) diskSpaceLocked() (freeBytes uint64, effectiveMinFree int64, diskHealthy bool) {
	if !s.durable || s.spoolDir == "" {
		return 0, 0, true
	}
	fn := s.diskStatsFn
	if fn == nil {
		fn = diskSpaceStats
	}
	free, total, err := fn(s.spoolDir)
	if err != nil {
		return 0, s.minFreeBytes, true
	}
	eff := s.minFreeBytes
	if eff > 0 && !s.minFreeExplicit && total > 0 && uint64(eff) > total/10 {
		eff = int64(total / 10)
	}
	if eff <= 0 {
		return free, 0, true
	}
	healthy := (free == 0 && total == 0) || free >= uint64(eff)
	return free, eff, healthy
}

func diskSufficientForWrite(freeBytes uint64, effectiveMinFree, addBytes int64, diskHealthy bool) bool {
	if effectiveMinFree <= 0 {
		return true
	}
	if !diskHealthy {
		return false
	}
	if freeBytes == 0 {
		// diskHealthy=true with freeBytes=0 means disk stats failed or returned total=0 (unknown).
		return true
	}
	if freeBytes <= uint64(effectiveMinFree) {
		return false
	}
	return freeBytes-uint64(effectiveMinFree) >= uint64(addBytes)
}

func (s *MQTTCompensationSpool) updateBackpressureAlertLocked(diskHealthy bool) {
	if s.mode == "always" && s.dirConfigured && !s.durable {
		s.backpressureAlert = true
		return
	}
	if s.backpressureAlert && s.pendingEvents < s.maxEvents && s.pendingBytes < s.maxBytes && diskHealthy {
		s.backpressureAlert = false
	}
}

// Durable reports whether the spool is backed by a writable disk WAL directory.
func (s *MQTTCompensationSpool) Durable() bool {
	return s != nil && s.durable
}

// Enqueue persists events into the disk WAL (via leader/follower group commit fsync) or bounded RAM queue.
// In "always" mode when a disk spool directory was configured but is unwritable, Enqueue fails closed
// with ErrSpoolDurableUnavailable. When the spool reaches maxEvents/maxBytes/minFreeBytes or fails to write/sync,
// Enqueue increments dropped_total (and withheld_ack_total + backpressure_alert on backpressure), preserves existing WAL data,
// and returns an error.
func (s *MQTTCompensationSpool) Enqueue(events []model.TelemetryEvent) error {
	return s.enqueueInternal(events, false, false)
}

// EnqueueDurable persists events when durable WAL storage is required (such as per-product always-spooling).
// If a disk spool directory was configured but is unavailable, it fails closed with ErrSpoolDurableUnavailable.
// Explicit RAM mode (dir empty/"off"/"disabled") continues to enqueue into the bounded RAM retry queue.
func (s *MQTTCompensationSpool) EnqueueDurable(events []model.TelemetryEvent) error {
	return s.enqueueInternal(events, true, false)
}

func (s *MQTTCompensationSpool) enqueueFromReplay(events []model.TelemetryEvent) error {
	return s.enqueueInternal(events, false, true)
}

func (s *MQTTCompensationSpool) enqueueInternal(events []model.TelemetryEvent, requireDurable, fromReplay bool) error {
	if len(events) == 0 {
		return nil
	}
	if s == nil {
		return errors.New("nil mqtt compensation spool")
	}

	addEvents := int64(len(events))
	if !s.durable && s.dirConfigured && (requireDurable || s.mode == "always") {
		err := fmt.Errorf("%w (mode=%s)", ErrSpoolDurableUnavailable, s.mode)
		s.mu.Lock()
		s.backpressureAlert = true
		s.lastError = err.Error()
		s.mu.Unlock()
		if !fromReplay {
			s.droppedTotal.Add(addEvents)
			s.withheldAckTotal.Add(1)
		}
		return err
	}

	var raw []byte
	var err error
	if len(events) == 1 {
		raw, err = json.Marshal(events[0])
	} else {
		raw, err = json.Marshal(walEnvelope{Events: events})
	}
	if err != nil {
		s.mu.Lock()
		s.lastError = err.Error()
		s.mu.Unlock()
		if !fromReplay {
			s.droppedTotal.Add(addEvents)
		}
		return fmt.Errorf("marshal spool event: %w", err)
	}
	line := make([]byte, len(raw)+1)
	copy(line, raw)
	line[len(raw)] = '\n'
	addBytes := int64(len(line))

	if !s.durable {
		return s.enqueueMemory(events, addEvents, addBytes, fromReplay)
	}
	return s.enqueueDurableGroupCommit(events, line, addEvents, addBytes, fromReplay)
}

func (s *MQTTCompensationSpool) enqueueMemory(events []model.TelemetryEvent, addEvents, addBytes int64, fromReplay bool) error {
	now := time.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.sealed {
		err := errors.New("mqtt spool is sealed")
		s.lastError = err.Error()
		if !fromReplay {
			s.droppedTotal.Add(addEvents)
		}
		return err
	}

	if s.pendingEvents+addEvents > s.maxEvents || s.pendingBytes+addBytes > s.maxBytes {
		err := fmt.Errorf("%w (pending_events=%d+%d/%d pending_bytes=%d+%d/%d)",
			ErrSpoolBackpressure, s.pendingEvents, addEvents, s.maxEvents, s.pendingBytes, addBytes, s.maxBytes)
		s.lastError = err.Error()
		s.backpressureAlert = true
		if !fromReplay {
			s.droppedTotal.Add(addEvents)
			s.withheldAckTotal.Add(1)
		}
		return err
	}

	evCopy := make([]model.TelemetryEvent, len(events))
	copy(evCopy, events)
	s.memQueue = append(s.memQueue, memSpoolItem{
		events:     evCopy,
		size:       addBytes,
		enqueuedAt: now,
	})
	if s.oldestPendingTS.IsZero() {
		s.oldestPendingTS = now
	}
	s.pendingEvents += addEvents
	s.pendingBytes += addBytes
	s.enqueuedTotal.Add(addEvents)
	s.lastError = ""
	s.updateBackpressureAlertLocked(true)
	s.signalReplay()
	return nil
}

func (s *MQTTCompensationSpool) enqueueDurableGroupCommit(events []model.TelemetryEvent, payload []byte, addEvents, addBytes int64, fromReplay bool) error {
	req := &groupCommitReq{
		events:       events,
		payload:      payload,
		addEvents:    addEvents,
		addBytes:     addBytes,
		fromReplay:   fromReplay,
		becomeLeader: make(chan struct{}, 1),
		done:         make(chan error, 1),
	}

	s.groupMu.Lock()
	s.groupQueue = append(s.groupQueue, req)
	isLeader := !s.groupWriting
	if isLeader {
		s.groupWriting = true
	}
	s.groupMu.Unlock()

	if !isLeader {
		select {
		case err := <-req.done:
			return err
		case <-req.becomeLeader:
		}
	}

	// Leader path: pop up to groupMax requests from the front of groupQueue (starting with req),
	// coalesce into one Write + Sync, notify those callers, then hand off leadership if more arrived.
	s.groupMu.Lock()
	n := len(s.groupQueue)
	if n > s.groupMax {
		n = s.groupMax
	}
	batch := make([]*groupCommitReq, n)
	copy(batch, s.groupQueue[:n])
	copy(s.groupQueue, s.groupQueue[n:])
	for i := len(s.groupQueue) - n; i < len(s.groupQueue); i++ {
		s.groupQueue[i] = nil
	}
	s.groupQueue = s.groupQueue[:len(s.groupQueue)-n]
	s.groupMu.Unlock()

	s.commitDurableBatch(batch)

	s.groupMu.Lock()
	if len(s.groupQueue) > 0 {
		nextLeader := s.groupQueue[0]
		s.groupMu.Unlock()
		select {
		case nextLeader.becomeLeader <- struct{}{}:
		default:
		}
	} else {
		s.groupWriting = false
		s.groupMu.Unlock()
	}

	return <-req.done
}

func (s *MQTTCompensationSpool) commitDurableBatch(batch []*groupCommitReq) {
	if len(batch) == 0 {
		return
	}

	s.fileMu.Lock()

	s.mu.Lock()
	sealed := s.sealed
	curEvents := s.pendingEvents
	curBytes := s.pendingBytes
	freeBytes, effectiveMinFree, diskHealthy := s.diskSpaceLocked()

	var accepted []*groupCommitReq
	var acceptedEvents, acceptedNonReplayEvents, acceptedBytes int64
	var rejectedErrs = make([]error, len(batch))
	var coalescedBuf bytes.Buffer
	var firstBackpressureErr string
	hitBackpressure := false

	for i, req := range batch {
		if sealed {
			err := errors.New("mqtt spool is sealed")
			rejectedErrs[i] = err
			if !req.fromReplay {
				s.droppedTotal.Add(req.addEvents)
			}
			s.lastError = err.Error()
			continue
		}
		nextEvents := curEvents + acceptedEvents + req.addEvents
		nextBytes := curBytes + acceptedBytes + req.addBytes
		totalWriteBytes := acceptedBytes + req.addBytes
		if nextEvents > s.maxEvents || nextBytes > s.maxBytes || !diskSufficientForWrite(freeBytes, effectiveMinFree, totalWriteBytes, diskHealthy) {
			err := fmt.Errorf("%w (pending_events=%d+%d/%d pending_bytes=%d+%d/%d free_bytes=%d min_free=%d)",
				ErrSpoolBackpressure, curEvents+acceptedEvents, req.addEvents, s.maxEvents,
				curBytes+acceptedBytes, req.addBytes, s.maxBytes, freeBytes, effectiveMinFree)
			rejectedErrs[i] = err
			if !req.fromReplay {
				s.droppedTotal.Add(req.addEvents)
				s.withheldAckTotal.Add(1)
			}
			hitBackpressure = true
			firstBackpressureErr = err.Error()
			continue
		}
		accepted = append(accepted, req)
		acceptedEvents += req.addEvents
		if !req.fromReplay {
			acceptedNonReplayEvents += req.addEvents
		}
		acceptedBytes += req.addBytes
		coalescedBuf.Write(req.payload)
	}
	if hitBackpressure {
		s.backpressureAlert = true
		s.lastError = firstBackpressureErr
	}
	s.mu.Unlock()

	var commitErr error
	if len(accepted) > 0 {
		if s.activeFile != nil && s.activeBytes > 0 && s.activeBytes+acceptedBytes > s.segMaxBytes {
			_ = s.closeActiveLocked(false)
		}
		if s.activeFile == nil {
			if err := s.openNextSegmentLocked(); err != nil {
				commitErr = err
			}
		}
		if commitErr == nil {
			if _, err := s.activeFile.Write(coalescedBuf.Bytes()); err != nil {
				s.rollbackAndCloseActiveLocked()
				commitErr = fmt.Errorf("write wal segment: %w", err)
			} else if err := s.activeFile.Sync(); err != nil {
				s.rollbackAndCloseActiveLocked()
				commitErr = fmt.Errorf("sync wal segment: %w", err)
			} else {
				s.fsyncCount.Add(1)
				s.activeBytes += acceptedBytes
			}
		}

		s.mu.Lock()
		if commitErr != nil {
			s.lastError = commitErr.Error()
			if acceptedNonReplayEvents > 0 {
				s.droppedTotal.Add(acceptedNonReplayEvents)
			}
		} else {
			if s.oldestPendingTS.IsZero() {
				if ts, _, ok := parseWALSegmentName(s.activeName); ok && ts > 0 {
					s.oldestPendingTS = time.Unix(0, ts).UTC()
				} else {
					s.oldestPendingTS = time.Now().UTC()
				}
			}
			s.pendingEvents += acceptedEvents
			s.pendingBytes += acceptedBytes
			s.enqueuedTotal.Add(acceptedEvents)
			if !hitBackpressure {
				s.lastError = ""
				s.updateBackpressureAlertLocked(diskHealthy)
			}
		}
		s.mu.Unlock()

		if commitErr == nil {
			s.signalReplay()
		}
	}

	s.fileMu.Unlock()

	// Deliver outcomes AFTER fileMu & Sync() are completely finished.
	for i, req := range batch {
		if rejectedErrs[i] != nil {
			req.done <- rejectedErrs[i]
		} else {
			req.done <- commitErr
		}
	}
}

func syncDir(dir string) {
	if dir == "" {
		return
	}
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	defer d.Close()
	// Best-effort directory metadata sync; Windows directory handles return unsupported errors.
	_ = d.Sync()
}

func (s *MQTTCompensationSpool) openNextSegmentLocked() error {
	nowNS := time.Now().UTC().UnixNano()
	if nowNS < s.lastSegTS {
		nowNS = s.lastSegTS
	}
	s.lastSegTS = nowNS
	s.seq++
	name := fmt.Sprintf("seg-%020d-%06d.wal", nowNS, s.seq)
	p := filepath.Join(s.spoolDir, name)
	f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		return fmt.Errorf("open wal segment %s: %w", name, err)
	}
	syncDir(s.spoolDir)
	s.activeFile = f
	s.activeName = name
	s.activeBytes = 0
	return nil
}

func (s *MQTTCompensationSpool) rollbackAndCloseActiveLocked() {
	if s.activeFile == nil {
		return
	}
	if s.activeBytes <= 0 {
		_ = s.activeFile.Truncate(0)
		_ = s.closeActiveLocked(true)
		return
	}
	_ = s.activeFile.Truncate(s.activeBytes)
	_ = s.closeActiveLocked(false)
}

func (s *MQTTCompensationSpool) closeActiveLocked(removeIfEmpty bool) error {
	if s.activeFile == nil {
		return nil
	}
	name := s.activeName
	hasData := s.activeBytes > 0
	var firstErr error
	if hasData {
		if err := s.activeFile.Sync(); err != nil {
			firstErr = err
		}
	}
	if err := s.activeFile.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	s.activeFile = nil
	s.activeName = ""
	s.activeBytes = 0
	if removeIfEmpty && !hasData && name != "" {
		_ = os.Remove(filepath.Join(s.spoolDir, name))
	}
	return firstErr
}

func (s *MQTTCompensationSpool) signalReplay() {
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
}

// Seal flushes and closes the active WAL segment cleanly for shutdown.
func (s *MQTTCompensationSpool) Seal() error {
	if s == nil {
		return nil
	}
	s.fileMu.Lock()
	defer s.fileMu.Unlock()
	s.mu.Lock()
	s.sealed = true
	s.mu.Unlock()
	return s.closeActiveLocked(true)
}

// Stats returns a snapshot of spool buffering, disk watermark, DLQ, and replay metrics.
func (s *MQTTCompensationSpool) Stats() model.MQTTSpoolStatus {
	if s == nil {
		return model.MQTTSpoolStatus{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	freeBytes, effectiveMinFree, diskHealthy := s.diskSpaceLocked()
	s.updateBackpressureAlertLocked(diskHealthy)

	var oldestAgeSec float64
	if s.pendingEvents > 0 && !s.oldestPendingTS.IsZero() {
		oldestAgeSec = time.Since(s.oldestPendingTS).Seconds()
		if oldestAgeSec < 0 {
			oldestAgeSec = 0
		}
	}

	mode := s.mode
	if mode == "" {
		mode = "failover"
	}

	return model.MQTTSpoolStatus{
		Enabled:             true,
		Durable:             s.durable,
		Mode:                mode,
		SpoolDir:            s.spoolDir,
		PendingEvents:       s.pendingEvents,
		PendingBytes:        s.pendingBytes,
		OldestPendingAgeSec: oldestAgeSec,
		DiskFreeBytes:       freeBytes,
		MinFreeBytes:        effectiveMinFree,
		BackpressureAlert:   s.backpressureAlert,
		EnqueuedTotal:       s.enqueuedTotal.Load(),
		ReplayedTotal:       s.replayedTotal.Load(),
		DroppedTotal:        s.droppedTotal.Load(),
		WithheldAckTotal:    s.withheldAckTotal.Load(),
		DeadLetterEvents:    s.deadLetterEvents,
		DeadLetterBytes:     s.deadLetterBytes,
		LastError:           s.lastError,
	}
}

// Run replays persisted WAL segments and buffered RAM items via ingestFn until ctx is canceled.
func (s *MQTTCompensationSpool) Run(ctx context.Context, ingestFn IngestFunc) {
	if s == nil || ingestFn == nil {
		if ctx != nil {
			<-ctx.Done()
		}
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	backoffIdx := 0
	idleTicker := time.NewTicker(2 * time.Second)
	defer idleTicker.Stop()

	for {
		if ctx.Err() != nil {
			return
		}

		progressed, retryErr := s.drainPending(ctx, ingestFn)
		if ctx.Err() != nil {
			return
		}
		if retryErr == nil {
			backoffIdx = 0
			select {
			case <-ctx.Done():
				return
			case <-s.notifyCh:
			case <-idleTicker.C:
			}
			continue
		}

		if progressed {
			backoffIdx = 0
		}
		wait := s.backoffDuration(backoffIdx)
		if backoffIdx < len(s.backoff)-1 {
			backoffIdx++
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (s *MQTTCompensationSpool) backoffDuration(idx int) time.Duration {
	if len(s.backoff) == 0 {
		return 500 * time.Millisecond
	}
	if idx < 0 {
		idx = 0
	}
	if idx >= len(s.backoff) {
		idx = len(s.backoff) - 1
	}
	return s.backoff[idx]
}

func (s *MQTTCompensationSpool) drainPending(ctx context.Context, ingestFn IngestFunc) (bool, error) {
	if !s.durable {
		return s.drainMemory(ctx, ingestFn)
	}

	progressed := false
	for {
		if ctx.Err() != nil {
			return progressed, ctx.Err()
		}

		// Rotate active segment and list sealed WAL files atomically under fileMu so
		// concurrent Enqueue cannot create/append to a segment that drainPending scans.
		s.fileMu.Lock()
		closeErr := s.closeActiveLocked(true)
		activeName := s.activeName
		files, err := s.listWALFiles()
		if err == nil && activeName != "" && len(files) > 0 {
			filtered := files[:0]
			for _, f := range files {
				if f != activeName {
					filtered = append(filtered, f)
				}
			}
			files = filtered
		}
		s.fileMu.Unlock()
		if closeErr != nil {
			s.mu.Lock()
			s.lastError = closeErr.Error()
			s.mu.Unlock()
		}
		if err != nil {
			s.mu.Lock()
			s.lastError = err.Error()
			s.mu.Unlock()
			return progressed, err
		}
		if len(files) == 0 {
			s.refreshOldestPendingDurable()
			return progressed, nil
		}

		for _, name := range files {
			if ctx.Err() != nil {
				return progressed, ctx.Err()
			}
			segProgressed, segErr := s.replaySegmentFile(ctx, name, ingestFn)
			if segProgressed {
				progressed = true
			}
			if segErr != nil {
				return progressed, segErr
			}
		}
	}
}

func (s *MQTTCompensationSpool) listWALFiles() ([]string, error) {
	entries, err := os.ReadDir(s.spoolDir)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if strings.HasSuffix(name, ".wal") {
			files = append(files, name)
		}
	}
	sort.Strings(files)
	return files, nil
}

func (s *MQTTCompensationSpool) refreshOldestPendingDurable() {
	if !s.durable || s.spoolDir == "" {
		return
	}
	files, err := s.listWALFiles()
	if err != nil {
		return
	}
	var earliest time.Time
	for _, name := range files {
		p := filepath.Join(s.spoolDir, name)
		info, statErr := os.Stat(p)
		if statErr != nil || info.Size() == 0 {
			continue
		}
		earliest = segmentTimestamp(p, name)
		break
	}
	s.mu.Lock()
	if s.pendingEvents == 0 {
		s.oldestPendingTS = time.Time{}
	} else if !earliest.IsZero() {
		s.oldestPendingTS = earliest
	}
	s.mu.Unlock()
}

func (s *MQTTCompensationSpool) recordReplayed(count, numBytes int64) {
	s.replayedTotal.Add(count)
	s.mu.Lock()
	s.pendingEvents -= count
	if s.pendingEvents < 0 {
		s.pendingEvents = 0
	}
	s.pendingBytes -= numBytes
	if s.pendingBytes < 0 {
		s.pendingBytes = 0
	}
	if s.pendingEvents == 0 {
		s.oldestPendingTS = time.Time{}
	}
	s.lastError = ""
	_, _, diskHealthy := s.diskSpaceLocked()
	s.updateBackpressureAlertLocked(diskHealthy)
	s.mu.Unlock()
}

func (s *MQTTCompensationSpool) recordDLQQuarantined(eventCount, walItemBytes int64, permErr error) {
	s.mu.Lock()
	s.pendingEvents -= eventCount
	if s.pendingEvents < 0 {
		s.pendingEvents = 0
	}
	s.pendingBytes -= walItemBytes
	if s.pendingBytes < 0 {
		s.pendingBytes = 0
	}
	if s.pendingEvents == 0 {
		s.oldestPendingTS = time.Time{}
	}
	if permErr != nil {
		s.lastError = permErr.Error()
	}
	_, _, diskHealthy := s.diskSpaceLocked()
	s.updateBackpressureAlertLocked(diskHealthy)
	s.mu.Unlock()
}

func (s *MQTTCompensationSpool) isActiveSegment(name string) bool {
	if name == "" {
		return false
	}
	s.fileMu.Lock()
	active := s.activeName != "" && s.activeName == name
	s.fileMu.Unlock()
	return active
}

func (s *MQTTCompensationSpool) replaySegmentFile(ctx context.Context, name string, ingestFn IngestFunc) (bool, error) {
	if s.isActiveSegment(name) {
		return false, nil
	}
	segPath := filepath.Join(s.spoolDir, name)
	data, err := os.ReadFile(segPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		s.mu.Lock()
		s.lastError = err.Error()
		s.mu.Unlock()
		return false, err
	}
	if s.afterReadHook != nil {
		s.afterReadHook(name)
	}

	entries := parseWALEntries(data, name)
	if len(entries) == 0 {
		s.fileMu.Lock()
		if s.activeName != name {
			_ = os.Remove(segPath)
		}
		s.fileMu.Unlock()
		s.refreshOldestPendingDurable()
		return false, nil
	}

	batchSize := s.batchSize
	if batchSize <= 0 {
		batchSize = defaultSpoolReplayBatchSize
	}

	handled := make([]bool, len(entries))
	progressed := false

	for idx := 0; idx < len(entries); {
		if ctx.Err() != nil {
			s.persistRemainingSegment(segPath, name, entries, handled)
			return progressed, ctx.Err()
		}
		end := idx
		evCount := 0
		for end < len(entries) {
			n := len(entries[end].events)
			if end > idx && evCount+n > batchSize {
				break
			}
			evCount += n
			end++
			if evCount >= batchSize {
				break
			}
		}

		subProgressed, recErr := s.replayRange(ctx, entries, handled, idx, end, ingestFn)
		if subProgressed {
			progressed = true
		}
		if recErr != nil {
			s.persistRemainingSegment(segPath, name, entries, handled)
			return progressed, recErr
		}
		idx = end
	}

	s.fileMu.Lock()
	var rmErr error
	if s.activeName != name {
		rmErr = os.Remove(segPath)
	}
	s.fileMu.Unlock()
	if rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		slog.Warn("mqtt spool remove drained segment failed", "segment", name, "err", rmErr)
	}
	s.refreshOldestPendingDurable()
	return progressed, nil
}

func (s *MQTTCompensationSpool) replayRange(
	ctx context.Context,
	entries []walEntry,
	handled []bool,
	start, end int,
	ingestFn IngestFunc,
) (bool, error) {
	if start >= end {
		return false, nil
	}
	if ctx.Err() != nil {
		return false, ctx.Err()
	}

	n := end - start
	if n == 1 {
		return s.replaySingleWALEntry(ctx, entries[start], &handled[start], ingestFn)
	}

	var totalEvs int
	var batchBytes int64
	for i := start; i < end; i++ {
		totalEvs += len(entries[i].events)
		batchBytes += entries[i].size
	}
	batch := make([]model.TelemetryEvent, 0, totalEvs)
	for i := start; i < end; i++ {
		batch = append(batch, entries[i].events...)
	}

	ingestCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	_, ingErr := ingestFn(ingestCtx, batch)
	cancel()

	if ingErr == nil {
		for i := start; i < end; i++ {
			handled[i] = true
		}
		s.recordReplayed(int64(totalEvs), batchBytes)
		return true, nil
	}

	s.mu.Lock()
	s.lastError = ingErr.Error()
	s.mu.Unlock()

	if isRecoverableSpoolError(ingErr) {
		return false, ingErr
	}

	mid := start + n/2
	leftProgressed, leftErr := s.replayRange(ctx, entries, handled, start, mid, ingestFn)
	if leftErr != nil {
		return leftProgressed, leftErr
	}
	rightProgressed, rightErr := s.replayRange(ctx, entries, handled, mid, end, ingestFn)
	return leftProgressed || rightProgressed, rightErr
}

func (s *MQTTCompensationSpool) replaySingleWALEntry(
	ctx context.Context,
	entry walEntry,
	handled *bool,
	ingestFn IngestFunc,
) (bool, error) {
	evCount := int64(len(entry.events))
	if evCount == 0 {
		*handled = true
		s.recordReplayed(0, entry.size)
		return false, nil
	}
	const maxSingleAttempts = 3
	var lastPermErr error
	for attempt := 1; attempt <= maxSingleAttempts; attempt++ {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		ingestCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		_, ingErr := ingestFn(ingestCtx, entry.events)
		cancel()

		if ingErr == nil {
			*handled = true
			s.recordReplayed(evCount, entry.size)
			return true, nil
		}

		s.mu.Lock()
		s.lastError = ingErr.Error()
		s.mu.Unlock()

		if isRecoverableSpoolError(ingErr) {
			return false, ingErr
		}
		lastPermErr = ingErr
	}

	if dlqErr := s.moveToDLQ(entry.events, lastPermErr, maxSingleAttempts); dlqErr != nil {
		s.mu.Lock()
		s.lastError = dlqErr.Error()
		s.mu.Unlock()
		return false, dlqErr
	}
	*handled = true
	s.recordDLQQuarantined(evCount, entry.size, lastPermErr)
	return true, nil
}

func (s *MQTTCompensationSpool) persistRemainingSegment(segPath, name string, entries []walEntry, handled []bool) {
	rem := make([]walEntry, 0, len(entries))
	hasHandled := false
	for i, ent := range entries {
		if handled[i] {
			hasHandled = true
		} else {
			rem = append(rem, ent)
		}
	}
	if !hasHandled {
		return
	}
	s.fileMu.Lock()
	if s.activeName != name {
		if err := rewriteRemainingSegment(segPath, rem); err != nil {
			slog.Warn("mqtt spool partial rewrite failed", "segment", name, "err", err)
		}
	}
	s.fileMu.Unlock()
	s.refreshOldestPendingDurable()
}

func rewriteRemainingSegment(segPath string, remaining []walEntry) error {
	if len(remaining) == 0 {
		return os.Remove(segPath)
	}
	tmpPath := segPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	for _, item := range remaining {
		buf.Write(item.rawLine)
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, segPath); err != nil {
		return err
	}
	syncDir(filepath.Dir(segPath))
	return nil
}

func (s *MQTTCompensationSpool) drainMemory(ctx context.Context, ingestFn IngestFunc) (bool, error) {
	batchSize := s.batchSize
	if batchSize <= 0 {
		batchSize = defaultSpoolReplayBatchSize
	}

	progressed := false
	for {
		if ctx.Err() != nil {
			return progressed, ctx.Err()
		}

		s.mu.Lock()
		if len(s.memQueue) == 0 {
			s.oldestPendingTS = time.Time{}
			s.mu.Unlock()
			return progressed, nil
		}
		n := 0
		evCount := 0
		for n < len(s.memQueue) {
			itemEvs := len(s.memQueue[n].events)
			if n > 0 && evCount+itemEvs > batchSize {
				break
			}
			evCount += itemEvs
			n++
			if evCount >= batchSize {
				break
			}
		}
		snapshot := make([]memSpoolItem, n)
		copy(snapshot, s.memQueue[:n])
		s.mu.Unlock()

		handled := make([]bool, n)
		dropped := make([]bool, n)
		subProgressed, recErr := s.replayMemRange(ctx, snapshot, handled, dropped, 0, n, ingestFn)
		if subProgressed {
			progressed = true
		}

		var consumed int
		for consumed < n && (handled[consumed] || dropped[consumed]) {
			consumed++
		}
		if consumed > 0 {
			var replayedCnt, replayedBytes, droppedCnt, droppedBytes int64
			for i := 0; i < consumed; i++ {
				if handled[i] {
					replayedCnt += int64(len(snapshot[i].events))
					replayedBytes += snapshot[i].size
				} else if dropped[i] {
					droppedCnt += int64(len(snapshot[i].events))
					droppedBytes += snapshot[i].size
				}
			}
			if replayedCnt > 0 {
				s.replayedTotal.Add(replayedCnt)
			}
			if droppedCnt > 0 {
				s.droppedTotal.Add(droppedCnt)
			}

			s.mu.Lock()
			if consumed >= len(s.memQueue) {
				s.memQueue = nil
			} else {
				rem := make([]memSpoolItem, len(s.memQueue)-consumed)
				copy(rem, s.memQueue[consumed:])
				s.memQueue = rem
			}
			s.pendingEvents -= replayedCnt + droppedCnt
			if s.pendingEvents < 0 {
				s.pendingEvents = 0
			}
			s.pendingBytes -= replayedBytes + droppedBytes
			if s.pendingBytes < 0 {
				s.pendingBytes = 0
			}
			if len(s.memQueue) > 0 {
				s.oldestPendingTS = s.memQueue[0].enqueuedAt
			} else {
				s.oldestPendingTS = time.Time{}
			}
			if droppedCnt == 0 {
				s.lastError = ""
			}
			s.updateBackpressureAlertLocked(true)
			s.mu.Unlock()
		}

		if recErr != nil {
			return progressed, recErr
		}
	}
}

func (s *MQTTCompensationSpool) replayMemRange(
	ctx context.Context,
	items []memSpoolItem,
	handled, dropped []bool,
	start, end int,
	ingestFn IngestFunc,
) (bool, error) {
	if start >= end {
		return false, nil
	}
	if ctx.Err() != nil {
		return false, ctx.Err()
	}

	n := end - start
	if n == 1 {
		const maxSingleAttempts = 3
		for attempt := 1; attempt <= maxSingleAttempts; attempt++ {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			ingestCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			_, ingErr := ingestFn(ingestCtx, items[start].events)
			cancel()
			if ingErr == nil {
				handled[start] = true
				return true, nil
			}
			s.mu.Lock()
			s.lastError = ingErr.Error()
			s.mu.Unlock()
			if isRecoverableSpoolError(ingErr) {
				return false, ingErr
			}
		}
		dropped[start] = true
		return true, nil
	}

	totalEvs := 0
	for i := start; i < end; i++ {
		totalEvs += len(items[i].events)
	}
	batch := make([]model.TelemetryEvent, 0, totalEvs)
	for i := start; i < end; i++ {
		batch = append(batch, items[i].events...)
	}
	ingestCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	_, ingErr := ingestFn(ingestCtx, batch)
	cancel()
	if ingErr == nil {
		for i := start; i < end; i++ {
			handled[i] = true
		}
		return true, nil
	}

	s.mu.Lock()
	s.lastError = ingErr.Error()
	s.mu.Unlock()
	if isRecoverableSpoolError(ingErr) {
		return false, ingErr
	}

	mid := start + n/2
	leftProgressed, leftErr := s.replayMemRange(ctx, items, handled, dropped, start, mid, ingestFn)
	if leftErr != nil {
		return leftProgressed, leftErr
	}
	rightProgressed, rightErr := s.replayMemRange(ctx, items, handled, dropped, mid, end, ingestFn)
	return leftProgressed || rightProgressed, rightErr
}

func (s *MQTTCompensationSpool) moveToDLQ(events []model.TelemetryEvent, permErr error, attempts int) error {
	if !s.durable || s.spoolDir == "" || len(events) == 0 {
		return nil
	}
	s.dlqMu.Lock()
	defer s.dlqMu.Unlock()

	dlqDir := filepath.Join(s.spoolDir, "dlq")
	if err := os.MkdirAll(dlqDir, 0o750); err != nil {
		return fmt.Errorf("create dlq dir: %w", err)
	}

	now := time.Now().UTC()
	nowNS := now.UnixNano()
	if nowNS < s.lastDLQTS {
		nowNS = s.lastDLQTS
	}
	s.lastDLQTS = nowNS
	s.dlqSeq++
	baseID := fmt.Sprintf("dlq-%020d-%06d", nowNS, s.dlqSeq)

	errStr := ""
	if permErr != nil {
		errStr = permErr.Error()
	}

	var buf bytes.Buffer
	for i, ev := range events {
		entryID := baseID
		if len(events) > 1 {
			entryID = fmt.Sprintf("%s-%d", baseID, i)
		}
		entry := model.MQTTSpoolDLQEntry{
			ID:       entryID,
			FailedAt: now,
			Error:    errStr,
			Attempts: attempts,
			Event:    ev,
		}
		raw, err := json.Marshal(entry)
		if err != nil {
			return fmt.Errorf("marshal dlq entry: %w", err)
		}
		buf.Write(raw)
		buf.WriteByte('\n')
	}

	finalPath := filepath.Join(dlqDir, baseID+".jsonl")
	tmpPath := finalPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640)
	if err != nil {
		return fmt.Errorf("open dlq tmp file: %w", err)
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("write dlq file: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("sync dlq file: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close dlq file: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename dlq file: %w", err)
	}
	syncDir(dlqDir)

	s.mu.Lock()
	s.deadLetterEvents += int64(len(events))
	s.deadLetterBytes += int64(buf.Len())
	s.mu.Unlock()
	return nil
}

func parseDLQFile(path, fileName string) ([]model.MQTTSpoolDLQEntry, int64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, 0, err
	}
	if len(data) == 0 {
		return nil, 0, nil
	}
	defaultID := strings.TrimSuffix(fileName, ".jsonl")
	rawLines := bytes.SplitAfter(data, []byte("\n"))
	out := make([]model.MQTTSpoolDLQEntry, 0, len(rawLines))
	var validBytes int64
	for _, line := range rawLines {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		var entry model.MQTTSpoolDLQEntry
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		if err := dec.Decode(&entry); err != nil {
			slog.Warn("mqtt spool skipping corrupt DLQ line", "file", fileName, "err", err)
			continue
		}
		if entry.ID == "" {
			entry.ID = defaultID
		}
		if entry.Event.Fields != nil {
			if norm, normErr := codec.NormalizeJSONMap(entry.Event.Fields); normErr == nil {
				entry.Event.Fields = norm
			}
		}
		out = append(out, entry)
		nLen := int64(len(line))
		if line[len(line)-1] != '\n' {
			nLen = int64(len(trimmed)) + 1
		}
		validBytes += nLen
	}
	return out, validBytes, nil
}

func (s *MQTTCompensationSpool) listDLQFilesLocked() ([]string, error) {
	dlqDir := filepath.Join(s.spoolDir, "dlq")
	entries, err := os.ReadDir(dlqDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var files []string
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if strings.HasSuffix(name, ".jsonl") {
			files = append(files, name)
		}
	}
	sort.Strings(files)
	return files, nil
}

// ListDLQ returns up to limit dead-letter entries stored in <spoolDir>/dlq/.
func (s *MQTTCompensationSpool) ListDLQ(limit int) ([]model.MQTTSpoolDLQEntry, error) {
	if s == nil || !s.durable || s.spoolDir == "" {
		return []model.MQTTSpoolDLQEntry{}, nil
	}
	if limit <= 0 {
		limit = defaultSpoolDLQListLimit
	} else if limit > maxSpoolDLQListLimit {
		limit = maxSpoolDLQListLimit
	}

	s.dlqMu.Lock()
	defer s.dlqMu.Unlock()

	files, err := s.listDLQFilesLocked()
	if err != nil {
		return nil, err
	}
	out := make([]model.MQTTSpoolDLQEntry, 0, min(limit, len(files)))
	for _, name := range files {
		if len(out) >= limit {
			break
		}
		p := filepath.Join(s.spoolDir, "dlq", name)
		parsed, _, readErr := parseDLQFile(p, name)
		if readErr != nil {
			if errors.Is(readErr, os.ErrNotExist) {
				continue
			}
			return nil, readErr
		}
		for _, item := range parsed {
			out = append(out, item)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

// ReplayDLQ re-enqueues matching DLQ entries (or all entries if ids is empty) back into the active WAL.
func (s *MQTTCompensationSpool) ReplayDLQ(ids []string) (int, error) {
	if s == nil || !s.durable || s.spoolDir == "" {
		return 0, nil
	}

	wantSet := buildIDFilterSet(ids)

	s.dlqMu.Lock()
	defer s.dlqMu.Unlock()

	files, err := s.listDLQFilesLocked()
	if err != nil {
		return 0, err
	}

	requeued := 0
	for _, name := range files {
		p := filepath.Join(s.spoolDir, "dlq", name)
		parsed, fileBytes, readErr := parseDLQFile(p, name)
		if readErr != nil {
			if errors.Is(readErr, os.ErrNotExist) {
				continue
			}
			return requeued, readErr
		}
		if len(parsed) == 0 {
			_ = os.Remove(p)
			continue
		}

		var remaining []model.MQTTSpoolDLQEntry
		var removedCount int
		var removedBytes int64
		var replayErr error

		for i, entry := range parsed {
			if replayErr != nil || (wantSet != nil && !matchesDLQID(wantSet, entry.ID, name)) {
				remaining = append(remaining, entry)
				continue
			}
			if enqErr := s.enqueueFromReplay([]model.TelemetryEvent{entry.Event}); enqErr != nil {
				replayErr = enqErr
				remaining = append(remaining, parsed[i:]...)
				break
			}
			requeued++
			removedCount++
			if len(parsed) == 1 {
				removedBytes = fileBytes
			} else if raw, mErr := json.Marshal(entry); mErr == nil {
				removedBytes += int64(len(raw)) + 1
			}
		}

		if removedCount > 0 {
			if len(remaining) == 0 {
				if rmErr := os.Remove(p); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
					slog.Warn("mqtt spool remove replayed dlq file failed", "file", name, "err", rmErr)
				}
			} else if rwErr := rewriteRemainingDLQFile(p, remaining); rwErr != nil {
				s.refreshDLQCountsLocked()
				if replayErr != nil {
					return requeued, errors.Join(replayErr, rwErr)
				}
				return requeued, rwErr
			}
			s.adjustDLQCounts(-int64(removedCount), -removedBytes)
		}

		if replayErr != nil {
			return requeued, replayErr
		}
	}

	s.refreshDLQCountsLocked()
	return requeued, nil
}

// DeleteDLQ removes matching DLQ entries (or all entries if ids is empty) from disk.
func (s *MQTTCompensationSpool) DeleteDLQ(ids []string) (int, error) {
	if s == nil || !s.durable || s.spoolDir == "" {
		return 0, nil
	}

	wantSet := buildIDFilterSet(ids)

	s.dlqMu.Lock()
	defer s.dlqMu.Unlock()

	files, err := s.listDLQFilesLocked()
	if err != nil {
		return 0, err
	}

	deleted := 0
	for _, name := range files {
		p := filepath.Join(s.spoolDir, "dlq", name)
		parsed, fileBytes, readErr := parseDLQFile(p, name)
		if readErr != nil {
			if errors.Is(readErr, os.ErrNotExist) {
				continue
			}
			return deleted, readErr
		}
		if len(parsed) == 0 {
			_ = os.Remove(p)
			continue
		}

		if wantSet == nil {
			if rmErr := os.Remove(p); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return deleted, rmErr
			}
			deleted += len(parsed)
			s.adjustDLQCounts(-int64(len(parsed)), -fileBytes)
			continue
		}

		var remaining []model.MQTTSpoolDLQEntry
		var removedCount int
		var removedBytes int64
		for _, entry := range parsed {
			if matchesDLQID(wantSet, entry.ID, name) {
				deleted++
				removedCount++
				if len(parsed) == 1 {
					removedBytes = fileBytes
				} else if raw, mErr := json.Marshal(entry); mErr == nil {
					removedBytes += int64(len(raw)) + 1
				}
			} else {
				remaining = append(remaining, entry)
			}
		}
		if removedCount > 0 {
			if len(remaining) == 0 {
				if rmErr := os.Remove(p); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
					return deleted, rmErr
				}
			} else if rwErr := rewriteRemainingDLQFile(p, remaining); rwErr != nil {
				return deleted, rwErr
			}
			s.adjustDLQCounts(-int64(removedCount), -removedBytes)
		}
	}

	s.refreshDLQCountsLocked()
	return deleted, nil
}

func (s *MQTTCompensationSpool) adjustDLQCounts(deltaEvents, deltaBytes int64) {
	s.mu.Lock()
	s.deadLetterEvents += deltaEvents
	if s.deadLetterEvents < 0 {
		s.deadLetterEvents = 0
	}
	s.deadLetterBytes += deltaBytes
	if s.deadLetterBytes < 0 {
		s.deadLetterBytes = 0
	}
	s.mu.Unlock()
}

func (s *MQTTCompensationSpool) refreshDLQCountsLocked() {
	dlqEvents, dlqBytes, maxTS, maxSeq := s.scanDLQDirLocked()
	if maxTS > s.lastDLQTS {
		s.lastDLQTS = maxTS
		s.dlqSeq = maxSeq
	} else if maxTS == s.lastDLQTS && maxSeq > s.dlqSeq {
		s.dlqSeq = maxSeq
	}
	s.mu.Lock()
	s.deadLetterEvents = dlqEvents
	s.deadLetterBytes = dlqBytes
	s.mu.Unlock()
}

func buildIDFilterSet(ids []string) map[string]struct{} {
	if len(ids) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		trimmed := strings.TrimSpace(id)
		if trimmed != "" {
			set[trimmed] = struct{}{}
		}
	}
	if len(set) == 0 {
		return nil
	}
	return set
}

func matchesDLQID(wantSet map[string]struct{}, entryID, fileName string) bool {
	if _, ok := wantSet[entryID]; ok {
		return true
	}
	if _, ok := wantSet[fileName]; ok {
		return true
	}
	if _, ok := wantSet[strings.TrimSuffix(fileName, ".jsonl")]; ok {
		return true
	}
	return false
}

func rewriteRemainingDLQFile(path string, remaining []model.MQTTSpoolDLQEntry) error {
	if len(remaining) == 0 {
		return os.Remove(path)
	}
	tmpPath := path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	for _, entry := range remaining {
		raw, err := json.Marshal(entry)
		if err != nil {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return err
		}
		buf.Write(raw)
		buf.WriteByte('\n')
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	syncDir(filepath.Dir(path))
	return nil
}

func isRecoverableSpoolError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, pipeline.ErrBackpressure) ||
		errors.Is(err, pipeline.ErrIngesterStopped) ||
		errors.Is(err, sink.ErrBacklogExceeded) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ETIMEDOUT) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return isTransientSQLState(pgErr.Code)
	}

	msg := strings.ToLower(err.Error())
	for _, marker := range []string{
		"context deadline exceeded",
		"context canceled",
		"timeout",
		"timed out",
		"backpressure",
		"backlog",
		"read-only",
		"read only",
		"ingester stopped",
		"eof",
		"connection reset",
		"connection refused",
		"connection error",
		"connection failed",
		"connection closed",
		"connection lost",
		"pg connection",
		"broken pipe",
		"network",
		"dial tcp",
		"no such host",
		"closed pool",
		"pgxpool",
		"cannot acquire",
		"too many clients",
		"terminating connection",
		"database is starting up",
		"in recovery mode",
		"server closed the connection",
		"failed to connect",
		"503",
		"service unavailable",
		"quota exceeded",
		"transient",
		"outage",
	} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	for _, sqlState := range []string{
		"sqlstate 08",
		"sqlstate 25006",
		"sqlstate 40",
		"sqlstate 53",
		"sqlstate 55p03",
		"sqlstate 57",
		"sqlstate 58",
	} {
		if strings.Contains(msg, sqlState) {
			return true
		}
	}
	return false
}

func isTransientSQLState(code string) bool {
	c := strings.ToUpper(strings.TrimSpace(code))
	if c == "55P03" || c == "25006" {
		return true
	}
	if len(c) < 2 {
		return false
	}
	switch c[:2] {
	case "08", "40", "53", "57", "58":
		return true
	default:
		return false
	}
}
