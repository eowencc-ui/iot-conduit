package sink

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"iot-hub/internal/model"
	"iot-hub/internal/store"
)

// ExternalSink is the unified interface for all external storage and forwarding targets.
type ExternalSink interface {
	ID() string
	Type() string
	WriteBatch(ctx context.Context, events []model.TelemetryEvent) error
	Ping(ctx context.Context) error
	Close() error
}

// SchemaInspector allows admin workflows to list target tables and inspect columns
// on relational database sinks (mysql_compat, pg_external) for 1-to-1 field mapping.
type SchemaInspector interface {
	ListTables(ctx context.Context) ([]string, error)
	InspectColumns(ctx context.Context, table string) ([]model.DBColumnInfo, error)
}

// KeyProvider abstracts decryption of sys_sinks.config_enc.
type KeyProvider interface {
	Suite() string
	Encrypt(plaintext []byte) (string, error)
	Decrypt(encoded string) ([]byte, error)
}

type managedSink struct {
	sink        ExternalSink
	meta        model.Sink
	fingerprint string
}

// Manager builds, caches, and hot-reloads live ExternalSink instances from sys_sinks.
type Manager struct {
	store *store.Store
	kms   KeyProvider

	mu                 sync.RWMutex
	reloadMu           sync.Mutex
	sinks              map[string]*managedSink
	pgStore            *PostgresStore
	onLocalPGPersisted func(int)
}

// NewManager creates a new sink Manager backed by Store and KeyProvider.
func NewManager(st *store.Store, kms KeyProvider) *Manager {
	return &Manager{
		store: st,
		kms:   kms,
		sinks: make(map[string]*managedSink),
	}
}

// SetLocalPGStore injects the PostgresStore and persistence callback used by pg_local_wide sinks.
func (m *Manager) SetLocalPGStore(pgStore *PostgresStore, onPersisted func(int)) {
	m.mu.Lock()
	m.pgStore = pgStore
	m.onLocalPGPersisted = onPersisted
	m.mu.Unlock()
}

// Reload loads all rows from sys_sinks, rebuilds sinks whose config changed, and closes removed/disabled sinks.
func (m *Manager) Reload(ctx context.Context) error {
	return m.ReloadWithHook(ctx, nil)
}

// ReloadWithHook behaves like Reload, serializing concurrent reloads under reloadMu and invoking
// beforeClose(replacedIDs) after swapping the active sink map and before closing replaced/disabled sinks.
func (m *Manager) ReloadWithHook(ctx context.Context, beforeClose func(replacedIDs []string)) error {
	m.reloadMu.Lock()
	defer m.reloadMu.Unlock()

	if m.store == nil {
		return fmt.Errorf("sink manager store is nil")
	}
	list, err := m.store.ListSinks(ctx)
	if err != nil {
		return err
	}

	next := make(map[string]*managedSink, len(list))
	var toClose []ExternalSink
	var replacedIDs []string
	replacedSeen := make(map[string]bool)
	markReplaced := func(id string) {
		if id != "" && !replacedSeen[id] {
			replacedSeen[id] = true
			replacedIDs = append(replacedIDs, id)
		}
	}

	m.mu.RLock()
	existing := make(map[string]*managedSink, len(m.sinks))
	for k, v := range m.sinks {
		existing[k] = v
	}
	m.mu.RUnlock()

	cleanupPartialNew := func() {
		for id, ms := range next {
			if old, ok := existing[id]; !ok || old.sink != ms.sink {
				_ = ms.sink.Close()
			}
		}
	}

	for _, sk := range list {
		if !sk.Enabled {
			if old, ok := existing[sk.ID]; ok {
				toClose = append(toClose, old.sink)
				markReplaced(sk.ID)
			}
			continue
		}

		cfgMap, err := m.decryptConfig(sk)
		if err != nil {
			cleanupPartialNew()
			return fmt.Errorf("sink %s config decrypt: %w", sk.ID, err)
		}
		fp := sinkFingerprint(sk.Type, cfgMap)
		if old, ok := existing[sk.ID]; ok && old.fingerprint == fp {
			old.meta = sk
			next[sk.ID] = old
			continue
		}

		instance, err := m.buildWithConfig(sk, cfgMap)
		if err != nil {
			cleanupPartialNew()
			return fmt.Errorf("build sink %s (%s): %w", sk.ID, sk.Type, err)
		}
		if old, ok := existing[sk.ID]; ok {
			toClose = append(toClose, old.sink)
			markReplaced(sk.ID)
		}
		next[sk.ID] = &managedSink{
			sink:        instance,
			meta:        sk,
			fingerprint: fp,
		}
	}

	for id, old := range existing {
		if _, kept := next[id]; !kept {
			markReplaced(id)
			// Avoid double closing if already queued when disabled
			alreadyQueued := false
			for _, c := range toClose {
				if c == old.sink {
					alreadyQueued = true
					break
				}
			}
			if !alreadyQueued {
				toClose = append(toClose, old.sink)
			}
		}
	}

	m.mu.Lock()
	m.sinks = next
	m.mu.Unlock()

	if beforeClose != nil && len(replacedIDs) > 0 {
		beforeClose(replacedIDs)
	}

	for _, s := range toClose {
		_ = s.Close()
	}
	return nil
}

// Get returns a cached live ExternalSink by ID.
func (m *Manager) Get(id string) (ExternalSink, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ms, ok := m.sinks[id]
	if !ok {
		return nil, false
	}
	return ms.sink, true
}

// EnabledIDs returns the IDs of all currently active/enabled sinks.
func (m *Manager) EnabledIDs() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ids := make([]string, 0, len(m.sinks))
	for id := range m.sinks {
		ids = append(ids, id)
	}
	return ids
}

// BuildSink constructs a transient ExternalSink instance from a model.Sink definition.
func (m *Manager) BuildSink(sk model.Sink) (ExternalSink, error) {
	cfgMap, err := m.decryptConfig(sk)
	if err != nil {
		return nil, err
	}
	return m.buildWithConfig(sk, cfgMap)
}

// PingSink tests connectivity for a sink definition (using the live cached instance if unchanged, or building a transient one).
func (m *Manager) PingSink(ctx context.Context, sk model.Sink) error {
	cfgMap, err := m.decryptConfig(sk)
	if err != nil {
		return err
	}
	fp := sinkFingerprint(sk.Type, cfgMap)
	m.mu.RLock()
	ms, ok := m.sinks[sk.ID]
	m.mu.RUnlock()
	if ok && ms.fingerprint == fp {
		return ms.sink.Ping(ctx)
	}

	tmp, err := m.buildWithConfig(sk, cfgMap)
	if err != nil {
		return err
	}
	defer func() { _ = tmp.Close() }()
	return tmp.Ping(ctx)
}

// Close closes all managed sink instances.
func (m *Manager) Close() error {
	m.reloadMu.Lock()
	defer m.reloadMu.Unlock()

	m.mu.Lock()
	all := make([]ExternalSink, 0, len(m.sinks))
	for _, ms := range m.sinks {
		all = append(all, ms.sink)
	}
	m.sinks = make(map[string]*managedSink)
	m.mu.Unlock()

	var firstErr error
	for _, s := range all {
		if err := s.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (m *Manager) decryptConfig(sk model.Sink) (map[string]any, error) {
	if len(sk.Config) > 0 {
		return sk.Config, nil
	}
	if strings.TrimSpace(sk.ConfigEnc) == "" {
		return map[string]any{}, nil
	}
	var raw []byte
	if m.kms != nil {
		dec, err := m.kms.Decrypt(sk.ConfigEnc)
		if err == nil {
			raw = dec
		} else if !strings.HasPrefix(strings.TrimSpace(sk.ConfigEnc), "{") {
			return nil, err
		}
	}
	if len(raw) == 0 && strings.HasPrefix(strings.TrimSpace(sk.ConfigEnc), "{") {
		raw = []byte(sk.ConfigEnc)
	}
	if len(raw) == 0 {
		return map[string]any{}, nil
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("unmarshal sink config: %w", err)
	}
	if out == nil {
		out = map[string]any{}
	}
	return out, nil
}

func (m *Manager) buildWithConfig(sk model.Sink, cfg map[string]any) (ExternalSink, error) {
	t := strings.ToLower(strings.TrimSpace(sk.Type))
	switch t {
	case "mysql_compat", "mysql":
		return NewMySQLCompatSink(sk.ID, sk.Type, cfg)
	case "pg_external", "postgres_external", "postgresql":
		return NewPGExternalSink(sk.ID, sk.Type, cfg)
	case "influx_optional", "influx", "influxdb":
		return NewInfluxOptionalSink(sk.ID, sk.Type, cfg)
	case "webhook", "http_webhook":
		return NewWebhookSink(sk.ID, sk.Type, cfg)
	case "mqtt_external", "mqtt":
		return NewExternalMQTTSink(sk.ID, sk.Type, cfg)
	case "kafka":
		return NewKafkaSink(sk.ID, sk.Type, cfg)
	case "s3_object", "s3", "obs", "oss", "minio":
		return NewS3ObjectSink(sk.ID, sk.Type, cfg)
	case "amqp", "rabbitmq":
		return NewAMQPSink(sk.ID, sk.Type, cfg)
	case "rocketmq":
		return NewRocketMQSink(sk.ID, sk.Type, cfg)
	case "pg_local_wide", "pg_local", "local_pg":
		m.mu.RLock()
		pgStore := m.pgStore
		onPersisted := m.onLocalPGPersisted
		m.mu.RUnlock()
		return NewPGLocalWideSink(sk.ID, sk.Type, pgStore, onPersisted)
	default:
		return nil, fmt.Errorf("unsupported sink type %q", sk.Type)
	}
}

func sinkFingerprint(sinkType string, cfg map[string]any) string {
	b, _ := json.Marshal(cfg)
	sum := sha256.Sum256(append([]byte(strings.ToLower(sinkType)+"|"), b...))
	return hex.EncodeToString(sum[:])
}
