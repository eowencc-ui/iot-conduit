package model

import (
	"encoding/json"
	"time"
)

// TelemetryEvent is the standardized internal event produced by protocol codecs
// and consumed by the ingest pipeline and external sinks.
type TelemetryEvent struct {
	DedupKey  string            `json:"dedup_key"`
	DeviceID  string            `json:"device_id"`
	ProductID string            `json:"product_id"`
	TableName string            `json:"table_name"`
	Protocol  string            `json:"protocol"`
	Topic     string            `json:"topic,omitempty"`
	MsgID     string            `json:"msg_id,omitempty"`
	DeviceTS  time.Time         `json:"device_ts"`
	RecvTS    time.Time         `json:"recv_ts"`
	Fields    map[string]any    `json:"fields"`
	Units     map[string]string `json:"units,omitempty"`
	RawHex    string            `json:"raw_hex,omitempty"`
}

// EventIngestOutcome reports the commit-bound outcome for a single TelemetryEvent in IngestResult.
type EventIngestOutcome struct {
	Status           string `json:"status,omitempty"`
	Persisted        bool   `json:"persisted,omitempty"`
	OutboxQueued     bool   `json:"outbox_queued,omitempty"`
	OutboxDeadLetter bool   `json:"outbox_dead_letter,omitempty"`
	Dedup            bool   `json:"dedup,omitempty"`
}

// IngestResult reports the synchronous outcome of submitting events to the pipeline.
type IngestResult struct {
	Accepted         int                  `json:"accepted"`
	Persisted        int                  `json:"persisted"`
	DedupSkipped     int                  `json:"dedup_skipped"`
	OutboxQueued     int                  `json:"outbox_queued"`
	OutboxDeadLetter int                  `json:"outbox_dead_letter,omitempty"`
	Routed           int                  `json:"routed"`
	Unrouted         int                  `json:"unrouted"`
	LocalPGPersisted bool                 `json:"local_pg_persisted"`
	MatchedSinks     []string             `json:"matched_sinks,omitempty"`
	Status           string               `json:"status"` // "shadow_only" | "persisted" | "routed" | "persisted_and_routed" | "dead_letter" | "rejected" | "error" | "timeout"
	Error            string               `json:"error,omitempty"`
	PerEvent         []EventIngestOutcome `json:"-"`
}

// ThreeStateStats tracks Gateway Received, Primary DB Persisted, and Outbox Delivered metrics.
type ThreeStateStats struct {
	GatewayReceived      uint64  `json:"gateway_received"`
	PrimaryDBPersisted   uint64  `json:"primary_db_persisted"`
	DedupSkipped         uint64  `json:"dedup_skipped"`
	RejectedBackpressure uint64  `json:"rejected_backpressure"`
	RejectedPersistError uint64  `json:"rejected_persist_error"`
	AuthDenied           uint64  `json:"auth_denied"`
	ACLDenied            uint64  `json:"acl_denied"`
	ScannerDropped       uint64  `json:"scanner_dropped"`
	OutboxPending        int64   `json:"outbox_pending"`
	OutboxProcessing     int64   `json:"outbox_processing"`
	OutboxRetrying       int64   `json:"outbox_retrying"`
	OutboxDelivered      int64   `json:"outbox_delivered"`
	OutboxDeadLetter     int64   `json:"outbox_dead_letter"`
	QueueDepth           int     `json:"queue_depth"`
	QueueCapacity        int     `json:"queue_capacity"`
	PersistLatencyP95Ms   float64 `json:"persist_latency_p95_ms"`
	PersistLatencyP99Ms   float64 `json:"persist_latency_p99_ms"`
	QueueWaitLatencyP95Ms float64 `json:"queue_wait_latency_p95_ms"`
	QueueWaitLatencyP99Ms float64 `json:"queue_wait_latency_p99_ms"`
	EndToEndLatencyP95Ms  float64 `json:"e2e_latency_p95_ms"`
	EndToEndLatencyP99Ms  float64 `json:"e2e_latency_p99_ms"`
	OldestPendingAgeSec   float64 `json:"oldest_pending_age_sec"`
	StorageMode           string  `json:"storage_mode"`
	OutboxBuffered       uint64  `json:"outbox_buffered"`
	UnroutedEvents       uint64  `json:"unrouted_events"`
	UnroutedDevices      int     `json:"unrouted_devices"`
	OutboxCleaned        uint64  `json:"outbox_cleaned"`
}

// FixedColumn defines a strongly typed column on a product's wide telemetry table.
type FixedColumn struct {
	Name        string `json:"name"`
	SourceField string `json:"source_field,omitempty"`
	Type        string `json:"type"` // DOUBLE PRECISION | BIGINT | TEXT | BOOLEAN
	Unit        string `json:"unit,omitempty"`
	Description string `json:"description,omitempty"`
}

// CandidateField records a dynamic JSONB field observed at ingest time awaiting optional promotion.
type CandidateField struct {
	Name         string    `json:"name"`
	InferredType string    `json:"inferred_type"` // DOUBLE PRECISION | BIGINT | TEXT | BOOLEAN
	SampleValue  any       `json:"sample_value,omitempty"`
	Unit         string    `json:"unit,omitempty"`
	SeenCount    int64     `json:"seen_count"`
	FirstSeen    time.Time `json:"first_seen"`
	LastSeen     time.Time `json:"last_seen"`
}

// ProductProperty defines a Huawei-style business Thing Model attribute (decoupled from DB DDL).
type ProductProperty struct {
	Identifier  string `json:"identifier"`
	Name        string `json:"name"`
	DataType    string `json:"data_type"` // decimal | int | string | bool
	ColumnName  string `json:"column_name,omitempty"`
	Unit        string `json:"unit,omitempty"`
	AccessMode  string `json:"access_mode,omitempty"` // rw | r
	Description string `json:"description,omitempty"`
}

// ObservedProperty describes an unmodeled telemetry key discovered from device reports.
type ObservedProperty struct {
	Identifier   string    `json:"identifier"`
	InferredType string    `json:"inferred_type"` // decimal | int | string | bool
	SampleValue  any       `json:"sample_value,omitempty"`
	LastSeen     time.Time `json:"last_seen"`
}

// DBColumnInfo describes an introspected column from a target MySQL/PostgreSQL table.
type DBColumnInfo struct {
	Name          string `json:"name"`
	DataType      string `json:"data_type"`
	Nullable      bool   `json:"nullable"`
	ColumnKey     string `json:"column_key,omitempty"`
	Extra         string `json:"extra,omitempty"`
	AutoIncrement bool   `json:"auto_increment"`
}

// FieldMapping maps a target DB column to a Thing Model property identifier or system token.
type FieldMapping struct {
	TargetColumn string `json:"target_column"`
	Source       string `json:"source"`
}

// Product maps a device type to its codec, Thing Model properties, and optional wide table metadata.
type Product struct {
	ID              string            `json:"id"`
	Name            string            `json:"name"`
	DefaultCodec    string            `json:"default_codec"`
	TableName       string            `json:"table_name"`
	ViewName        string            `json:"view_name"`
	LocalPGEnabled     bool              `json:"local_pg_enabled"`
	BusinessAckEnabled bool              `json:"business_ack_enabled"`
	HasLocalTable      bool              `json:"has_local_table"`
	Properties      []ProductProperty `json:"properties"`
	FixedColumns    []FixedColumn     `json:"fixed_columns"`
	CandidateFields []CandidateField  `json:"candidate_fields"`
	UnitDict        map[string]string `json:"unit_dict"`
	Description     string            `json:"description,omitempty"`
	CreatedAt       time.Time         `json:"created_at"`
	UpdatedAt       time.Time         `json:"updated_at"`
}

// SinkRef is a compact non-secret reference to a sink for product/device routing summaries.
type SinkRef struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Type string `json:"type"`
}

// DeviceGroup represents a logical device group in sys_device_groups.
type DeviceGroup struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	DeviceCount int       `json:"device_count"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// Device represents an entry in sys_devices with lifecycle and credential metadata.
type Device struct {
	ID                  string         `json:"id"`
	ProductID           string         `json:"product_id"`
	GroupID             string         `json:"group_id,omitempty"`
	Name                string         `json:"name"`
	Protocol            string         `json:"protocol"`
	SecretEnc           string         `json:"-"`
	PrevSecretEnc       string         `json:"-"`
	PrevSecretExpiresAt *time.Time     `json:"prev_secret_expires_at,omitempty"`
	CryptoSuite         string         `json:"crypto_suite"`
	Status              string         `json:"status"` // provisioned | active | disabled | revoked
	Online              bool           `json:"online"`
	AuthType            string         `json:"auth_type"` // secret | claim | cert
	ProductKey          string         `json:"product_key,omitempty"`
	Metadata            map[string]any `json:"metadata,omitempty"`
	ShadowReported      map[string]any `json:"shadow_reported,omitempty"`
	ShadowUpdatedAt     *time.Time     `json:"shadow_updated_at,omitempty"`
	ActivatedAt         *time.Time     `json:"activated_at,omitempty"`
	LastSeenAt          *time.Time     `json:"last_seen_at,omitempty"`
	CreatedAt           time.Time      `json:"created_at"`
	UpdatedAt           time.Time      `json:"updated_at"`
}

// MessageTrace captures a bounded live telemetry & routing trace for diagnostics.
type MessageTrace struct {
	DeviceID         string         `json:"device_id"`
	ProductID        string         `json:"product_id"`
	Protocol         string         `json:"protocol"`
	Topic            string         `json:"topic,omitempty"`
	DedupKey         string         `json:"dedup_key"`
	DeviceTS         time.Time      `json:"device_ts"`
	RecvTS           time.Time      `json:"recv_ts"`
	Fields           map[string]any `json:"fields"`
	MatchedSinks     []string       `json:"matched_sinks"`
	LocalPGPersisted bool           `json:"local_pg_persisted"`
	RouteStatus      string         `json:"route_status"` // "local_pg_only" | "routed" | "local_pg_and_routed" | "unrouted_shadow_only"
}

// Sink represents an external forwarding/storage target in sys_sinks.
type Sink struct {
	ID              string         `json:"id"`
	Name            string         `json:"name"`
	Type            string         `json:"type"` // mysql_compat | pg_external | influx_optional | webhook | mqtt_external | kafka | s3_object | amqp | rocketmq | pg_local_wide
	Enabled         bool           `json:"enabled"`
	LifecycleStatus string         `json:"lifecycle_status"` // active | draining | archived
	ConfigEnc       string         `json:"-"`
	Config          map[string]any `json:"config,omitempty"`
	MaxBacklogCount int64          `json:"max_backlog_count"`
	MaxBacklogBytes int64          `json:"max_backlog_bytes"`
	TTLSeconds      int            `json:"ttl_seconds"`
	OverflowPolicy  string         `json:"overflow_policy"` // dead_letter | reject
	CreatedAt       time.Time      `json:"created_at"`
	UpdatedAt       time.Time      `json:"updated_at"`
}

// Route binds product/group/device/protocol matching criteria to a Sink.
type Route struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	ProductID string    `json:"product_id,omitempty"`
	GroupID   string    `json:"group_id,omitempty"`
	DeviceID  string    `json:"device_id,omitempty"`
	Protocol  string    `json:"protocol,omitempty"`
	SinkID    string    `json:"sink_id"`
	Enabled   bool      `json:"enabled"`
	Priority  int       `json:"priority"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// OutboxItem represents a transactional outbox delivery record in sys_outbox.
type OutboxItem struct {
	ID          int64           `json:"id"`
	SinkID      string          `json:"sink_id"`
	DedupKey    string          `json:"dedup_key"`
	DeviceID    string          `json:"device_id"`
	ProductID   string          `json:"product_id"`
	Payload     json.RawMessage `json:"payload"`
	Status      string          `json:"status"` // pending | processing | retrying | delivered | dead_letter
	RetryCount  int             `json:"retry_count"`
	MaxRetries  int             `json:"max_retries"`
	NextRetryAt time.Time       `json:"next_retry_at"`
	ExpireAt    time.Time       `json:"expire_at"`
	LastError   string          `json:"last_error,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

// OutboxCounts summarizes sys_outbox row counts by status.
type OutboxCounts struct {
	Pending    int64 `json:"pending"`
	Processing int64 `json:"processing"`
	Retrying   int64 `json:"retrying"`
	Delivered  int64 `json:"delivered"`
	DeadLetter int64 `json:"dead_letter"`
	Total      int64 `json:"total"`
}

// ClaimToken represents a factory-provisioned one-time onboarding credential.
type ClaimToken struct {
	TokenHash   string     `json:"token_hash"`
	TokenPrefix string     `json:"token_prefix"`
	DeviceID    string     `json:"device_id"`
	ProductID   string     `json:"product_id"`
	Protocol    string     `json:"protocol,omitempty"`
	IssueCert   bool       `json:"issue_cert"`
	Status      string     `json:"status"` // unused | claimed | expired | revoked
	ExpiresAt   time.Time  `json:"expires_at"`
	ClaimedAt   *time.Time `json:"claimed_at,omitempty"`
	ClaimedIP   string     `json:"claimed_ip,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
}

// DeviceCert represents an issued device X.509 certificate in sys_device_certs.
type DeviceCert struct {
	Serial            string     `json:"serial"`
	DeviceID          string     `json:"device_id"`
	Subject           string     `json:"subject"`
	FingerprintSHA256 string     `json:"fingerprint_sha256"`
	CertPEM           string     `json:"cert_pem"`
	Status            string     `json:"status"` // active | revoked | expired
	NotBefore         time.Time  `json:"not_before"`
	NotAfter          time.Time  `json:"not_after"`
	RevokedAt         *time.Time `json:"revoked_at,omitempty"`
	CreatedAt         time.Time  `json:"created_at"`
}

// AuditLog records security and administrative actions.
type AuditLog struct {
	ID         int64          `json:"id"`
	Actor      string         `json:"actor"`
	Action     string         `json:"action"`
	TargetType string         `json:"target_type"`
	TargetID   string         `json:"target_id"`
	Result     string         `json:"result"` // ok | denied | error
	RemoteIP   string         `json:"remote_ip,omitempty"`
	Detail     map[string]any `json:"detail,omitempty"`
	CreatedAt  time.Time      `json:"created_at"`
}

// TLSInfo describes the live TLS certificate and PQC negotiation posture.
type TLSInfo struct {
	Enabled             bool      `json:"enabled"`
	Subject             string    `json:"subject"`
	Issuer              string    `json:"issuer"`
	FingerprintSHA256   string    `json:"fingerprint_sha256"`
	NotBefore           time.Time `json:"not_before"`
	NotAfter            time.Time `json:"not_after"`
	PQCEnabled          bool      `json:"pqc_enabled"`
	PQCFallback         bool      `json:"pqc_fallback"`
	CurvePreferences    []string  `json:"curve_preferences"`
	PQCHandshakes       uint64    `json:"pqc_handshakes"`
	ClassicalHandshakes uint64    `json:"classical_handshakes"`
	LastReloadedAt      time.Time `json:"last_reloaded_at"`
	Error               string    `json:"error,omitempty"`
}

// TimescaleStatus describes TimescaleDB 2.18+ extension detection, compression/retention policy posture, and licensing notice.
type TimescaleStatus struct {
	Available             bool   `json:"available"`
	Enabled               bool   `json:"enabled"`
	Mode                  string `json:"mode"` // auto | true | false
	Version               string `json:"version"`
	ChunkInterval         string `json:"chunk_interval"`
	CompressAfter         string `json:"compress_after"`
	RetentionDays         int    `json:"retention_days"`
	HypertablesCount      int    `json:"hypertables_count"`
	CompressedChunksCount int    `json:"compressed_chunks_count"`
	LicenseNotice         string `json:"license_notice"`
}

// MQTTSpoolStatus describes external MQTT 2-layer fault-compensation spool buffering and replay metrics.
type MQTTSpoolStatus struct {
	Enabled             bool    `json:"enabled"`
	Durable             bool    `json:"durable"`
	Mode                string  `json:"mode"`
	SpoolDir            string  `json:"spool_dir,omitempty"`
	PendingEvents       int64   `json:"pending_events"`
	PendingBytes        int64   `json:"pending_bytes"`
	OldestPendingAgeSec float64 `json:"oldest_pending_age_sec"`
	DiskFreeBytes       uint64  `json:"disk_free_bytes"`
	MinFreeBytes        int64   `json:"min_free_bytes"`
	BackpressureAlert   bool    `json:"backpressure_alert"`
	EnqueuedTotal       int64   `json:"enqueued_total"`
	ReplayedTotal       int64   `json:"replayed_total"`
	DroppedTotal        int64   `json:"dropped_total"`
	WithheldAckTotal    int64   `json:"withheld_ack_total"`
	DeadLetterEvents    int64   `json:"dead_letter_events"`
	DeadLetterBytes     int64   `json:"dead_letter_bytes"`
	LastError           string  `json:"last_error,omitempty"`
}

// MQTTSpoolDLQEntry records a permanently failing external MQTT spool event quarantined to the dead-letter queue.
type MQTTSpoolDLQEntry struct {
	ID       string         `json:"id"`
	FailedAt time.Time      `json:"failed_at"`
	Error    string         `json:"error"`
	Attempts int            `json:"attempts"`
	Event    TelemetryEvent `json:"event"`
}

// BusinessAckStatus describes Stage 2 downstream business-level ACK dispatcher posture and counters.
type BusinessAckStatus struct {
	Enabled           bool  `json:"enabled"`
	BatchWindowMs     int64 `json:"batch_window_ms"`
	QoS               int   `json:"qos"`
	SentTotal         int64 `json:"sent_total"`
	AckedEventsTotal  int64 `json:"acked_events_total"`
	BatchFlushesTotal int64 `json:"batch_flushes_total"`
	DedupAckedTotal   int64 `json:"dedup_acked_total"`
	FailedTotal       int64 `json:"failed_total"`
	DroppedTotal      int64 `json:"dropped_total"`
}

// ClusterStatus describes multi-instance PostgreSQL LISTEN/NOTIFY cluster synchronization status.
type ClusterStatus struct {
	Enabled        bool               `json:"enabled"`
	InstanceID     string             `json:"instance_id"`
	Connected      bool               `json:"connected"`
	MQTTMode       string             `json:"mqtt_mode"`
	EventsSent     uint64             `json:"events_sent"`
	EventsReceived uint64             `json:"events_received"`
	Reconnects     uint64             `json:"reconnects"`
	LastEventAt    *time.Time         `json:"last_event_at,omitempty"`
	Spool          *MQTTSpoolStatus   `json:"spool,omitempty"`
	BusinessAck    *BusinessAckStatus `json:"business_ack,omitempty"`
}
