package config

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all environment-driven configuration for iot-hub.
type Config struct {
	// Database
	PGDSN      string
	PGMaxConns int32

	// MQTT Broker mode & listeners
	MQTTMode                string // "embedded" or "external"
	MQTTAddr                string // :1883
	MQTTTLSAddr             string // :8883
	MQTTWSAddr              string // :8083
	MQTTExternalBroker         string // e.g. tcp://nanomq:1883
	MQTTExternalGroup          string // shared subscription group
	MQTTExternalUser           string
	MQTTExternalPassword       string
	MQTTExternalTopics         []string // optional comma-separated topics; empty defaults to $share/<group>/#
	MQTTBrokerWebhookSecret    string   // shared secret protecting /api/v1/broker/auth & /acl
	MQTTExternalAPIURL         string   // e.g. http://nanomq:8081
	MQTTExternalAPIUser        string
	MQTTExternalAPIPassword    string
	MQTTExternalSpoolDir             string // WAL directory for external MQTT fault compensation ("off"/"disabled" -> RAM retry)
	MQTTExternalSpoolMaxBytes        int64
	MQTTExternalSpoolMaxEvents       int
	MQTTExternalSpoolMode            string   // "failover" (default) or "always"
	MQTTExternalSpoolAlwaysProducts  []string // CSV product IDs or "*" forced into write-ahead spool mode
	MQTTExternalSpoolGroupMax        int      // max concurrent writers coalesced into one fsync group commit (1..512)
	MQTTExternalSpoolMinFreeBytes    int64    // minimum free disk bytes watermark (0 disables check)
	MQTTExternalSpoolMinFreeExplicit bool     // true when IOT_MQTT_EXTERNAL_SPOOL_MIN_FREE_BYTES was explicitly configured
	MQTTExternalCleanSession         bool     // MQTT CleanSession flag for external broker subscriber

	// Stage 2 Device Business ACK
	BusinessAckEnabled     bool
	BusinessAckProducts    []string
	BusinessAckBatchWindow time.Duration
	BusinessAckMaxBatch    int
	BusinessAckQoS         int

	// TimescaleDB 2.18+ Hypertable Compatibility
	TimescaleEnabled       string        // "auto" | "true" | "false"
	TimescaleChunkInterval string        // e.g. "7 days"
	TimescaleCompressAfter string        // e.g. "7 days"
	TimescaleRetentionDays int           // 0 disables retention policy
	TimescaleInitTimeout   time.Duration // startup InitTimescale timeout

	// Multi-Instance Cluster Sync (PG LISTEN/NOTIFY)
	ClusterSyncEnabled bool
	ClusterInstanceID  string

	// HTTP / Admin / Southbound listeners
	AdminAddr    string // :8088
	HTTPAddr     string // :8090
	HTTPSAddr    string // :8443
	TCPAddr      string // :9001
	TCPTLSAddr   string // optional e.g. :9003
	UDPAddr      string // :9002
	JT808Addr    string // :6207
	NTRIPAddr    string // :2101
	JT808Enabled bool
	NTRIPEnabled bool

	// TLS & Post-Quantum Cryptography
	TLSCertPath    string
	TLSKeyPath     string
	TLSCAPath      string
	TLSCAKeyPath   string
	TLSPQCEnabled  bool
	TLSPQCFallback bool

	// KMS & Security
	KMSProvider        string // "local" or "quantum"
	MasterKey          string // hex or base64 or passphrase; derived via SHA-256 to 32-byte AES-256-GCM key
	StrictRegistration bool
	SecretGraceWindow  time.Duration

	// Admin & Readonly Auth
	AdminUser        string
	AdminPassword    string
	AdminAPIToken    string
	ReadonlyAPIToken string
	ReadonlyPGUser   string

	// Pipeline & Outbox tuning
	StorageMode              string // "decoupled" (default: per-product local_pg_enabled + external outbox) or deprecated "legacy_pg_primary" (global forceLocalPG override)
	IngestQueueSize          int
	IngestWorkers            int
	BatchSize                int
	FlushInterval            time.Duration
	OutboxBatchSize          int
	OutboxWorkersPerSink     int
	OutboxPollInterval       time.Duration
	OutboxDeliveredRetention time.Duration
	OutboxCleanupInterval    time.Duration
	DeviceTouchFlushInterval time.Duration
	DeviceOfflineTimeout     time.Duration

	// Security & Guardrails
	DevMode            bool
	AllowLoopbackSinks bool
	TrustedProxies     []string
	HTTPMaxBodyBytes   int64
	TCPMaxConns        int

	LogLevel string
}

// Load reads configuration from environment variables with safe production defaults.
func Load() (*Config, error) {
	cfg := &Config{
		PGDSN:                    envFirst([]string{"IOT_PG_DSN", "PG_DSN"}, "postgres://iothub:iothub_pass@postgres:5432/iot_hub?sslmode=disable"),
		PGMaxConns:               int32(envInt([]string{"IOT_PG_MAX_CONNS"}, 32)),
		MQTTMode:                 strings.ToLower(envFirst([]string{"IOT_MQTT_MODE", "MQTT_MODE"}, "embedded")),
		MQTTAddr:                 envFirst([]string{"IOT_MQTT_ADDR", "MQTT_ADDR"}, ":1883"),
		MQTTTLSAddr:              envFirst([]string{"IOT_MQTT_TLS_ADDR", "MQTT_TLS_ADDR"}, ":8883"),
		MQTTWSAddr:               envFirst([]string{"IOT_MQTT_WS_ADDR", "MQTT_WS_ADDR"}, ":8083"),
		MQTTExternalBroker:       envFirst([]string{"IOT_MQTT_EXTERNAL_BROKER", "MQTT_EXTERNAL_BROKER"}, ""),
		MQTTExternalGroup:        envFirst([]string{"IOT_MQTT_EXTERNAL_GROUP"}, "iot-hub"),
		MQTTExternalUser:         envFirst([]string{"IOT_MQTT_EXTERNAL_USER"}, ""),
		MQTTExternalPassword:     envFirst([]string{"IOT_MQTT_EXTERNAL_PASSWORD"}, ""),
		MQTTExternalTopics:       envCSV([]string{"IOT_MQTT_EXTERNAL_TOPICS"}),
		MQTTBrokerWebhookSecret:    envFirst([]string{"IOT_MQTT_BROKER_WEBHOOK_SECRET"}, ""),
		MQTTExternalAPIURL:         envFirst([]string{"IOT_MQTT_EXTERNAL_API_URL"}, ""),
		MQTTExternalAPIUser:        envFirst([]string{"IOT_MQTT_EXTERNAL_API_USER"}, ""),
		MQTTExternalAPIPassword:    envFirst([]string{"IOT_MQTT_EXTERNAL_API_PASSWORD"}, ""),
		MQTTExternalSpoolDir:            envFirst([]string{"IOT_MQTT_EXTERNAL_SPOOL_DIR"}, "/tmp/iot-hub-mqtt-spool"),
		MQTTExternalSpoolMaxBytes:       envInt64([]string{"IOT_MQTT_EXTERNAL_SPOOL_MAX_BYTES"}, 64*1024*1024),
		MQTTExternalSpoolMaxEvents:      envInt([]string{"IOT_MQTT_EXTERNAL_SPOOL_MAX_EVENTS"}, 100000),
		MQTTExternalSpoolMode:           strings.ToLower(envFirst([]string{"IOT_MQTT_EXTERNAL_SPOOL_MODE"}, "failover")),
		MQTTExternalSpoolAlwaysProducts: envCSV([]string{"IOT_MQTT_EXTERNAL_SPOOL_ALWAYS_PRODUCTS"}),
		MQTTExternalSpoolGroupMax:       envInt([]string{"IOT_MQTT_EXTERNAL_SPOOL_GROUP_MAX"}, 64),
		MQTTExternalSpoolMinFreeBytes:   64 * 1024 * 1024,
		MQTTExternalCleanSession:        envBool([]string{"IOT_MQTT_EXTERNAL_CLEAN_SESSION"}, true),
		BusinessAckEnabled:              envBool([]string{"IOT_BUSINESS_ACK_ENABLED"}, false),
		BusinessAckProducts:             envCSV([]string{"IOT_BUSINESS_ACK_PRODUCTS"}),
		BusinessAckBatchWindow:          envDuration([]string{"IOT_BUSINESS_ACK_BATCH_WINDOW"}, 50*time.Millisecond),
		BusinessAckMaxBatch:             envInt([]string{"IOT_BUSINESS_ACK_MAX_BATCH"}, 100),
		BusinessAckQoS:                  envInt([]string{"IOT_BUSINESS_ACK_QOS"}, 0),
		TimescaleEnabled:         strings.ToLower(envFirst([]string{"IOT_TIMESCALE_ENABLED"}, "auto")),
		TimescaleChunkInterval:   trimOuterQuotes(envFirst([]string{"IOT_TIMESCALE_CHUNK_INTERVAL"}, "7 days")),
		TimescaleCompressAfter:   trimOuterQuotes(envFirst([]string{"IOT_TIMESCALE_COMPRESS_AFTER"}, "7 days")),
		TimescaleRetentionDays:   envInt([]string{"IOT_TIMESCALE_RETENTION_DAYS"}, 0),
		TimescaleInitTimeout:     envDuration([]string{"IOT_TIMESCALE_INIT_TIMEOUT"}, 2*time.Minute),
		ClusterSyncEnabled:       envBool([]string{"IOT_CLUSTER_SYNC_ENABLED"}, true),
		ClusterInstanceID:        envFirst([]string{"IOT_CLUSTER_INSTANCE_ID"}, ""),
		AdminAddr:                envFirst([]string{"IOT_ADMIN_ADDR", "ADMIN_ADDR"}, ":8088"),
		HTTPAddr:                 envFirst([]string{"IOT_HTTP_ADDR", "HTTP_ADDR"}, ":8090"),
		HTTPSAddr:                envFirst([]string{"IOT_HTTPS_ADDR", "HTTPS_ADDR"}, ":8443"),
		TCPAddr:                  envFirst([]string{"IOT_TCP_ADDR", "TCP_ADDR"}, ":9001"),
		TCPTLSAddr:               envFirst([]string{"IOT_TCP_TLS_ADDR"}, ""),
		UDPAddr:                  envFirst([]string{"IOT_UDP_ADDR", "UDP_ADDR"}, ":9002"),
		JT808Addr:                envFirst([]string{"IOT_JT808_ADDR", "JT808_ADDR"}, ":6207"),
		NTRIPAddr:                envFirst([]string{"IOT_NTRIP_ADDR", "NTRIP_ADDR"}, ":2101"),
		JT808Enabled:             envBool([]string{"IOT_JT808_ENABLED"}, true),
		NTRIPEnabled:             envBool([]string{"IOT_NTRIP_ENABLED"}, true),
		TLSCertPath:              envFirst([]string{"IOT_TLS_CERT_PATH", "TLS_CERT_PATH"}, "/app/certs/server.crt"),
		TLSKeyPath:               envFirst([]string{"IOT_TLS_KEY_PATH", "TLS_KEY_PATH"}, "/app/certs/server.key"),
		TLSCAPath:                envFirst([]string{"IOT_TLS_CA_PATH", "TLS_CA_PATH"}, "/app/certs/ca.crt"),
		TLSCAKeyPath:             envFirst([]string{"IOT_TLS_CA_KEY_PATH", "TLS_CA_KEY_PATH"}, "/app/certs/ca.key"),
		TLSPQCEnabled:            envBool([]string{"IOT_TLS_PQC_ENABLED", "TLS_PQC_ENABLED"}, true),
		TLSPQCFallback:           envBool([]string{"IOT_TLS_PQC_FALLBACK", "TLS_PQC_FALLBACK"}, true),
		KMSProvider:              strings.ToLower(envFirst([]string{"IOT_KMS_PROVIDER", "KMS_PROVIDER"}, "local")),
		MasterKey:                envFirst([]string{"IOT_MASTER_KEY", "MASTER_KEY"}, ""),
		StrictRegistration:       envBool([]string{"IOT_STRICT_REGISTRATION", "STRICT_REGISTRATION"}, true),
		SecretGraceWindow:        envDuration([]string{"IOT_SECRET_GRACE_WINDOW"}, 24*time.Hour),
		AdminUser:                envFirst([]string{"IOT_ADMIN_USER", "ADMIN_USER"}, "admin"),
		AdminPassword:            envFirst([]string{"IOT_ADMIN_PASSWORD", "ADMIN_PASSWORD"}, "admin123"),
		AdminAPIToken:            envFirst([]string{"IOT_ADMIN_API_TOKEN", "ADMIN_API_TOKEN"}, ""),
		ReadonlyAPIToken:         envFirst([]string{"IOT_READONLY_API_TOKEN", "READONLY_API_TOKEN"}, ""),
		ReadonlyPGUser:           envFirst([]string{"IOT_READONLY_PG_USER", "READONLY_PG_USER"}, "iot_reader"),
		StorageMode:              strings.ToLower(envFirst([]string{"IOT_STORAGE_MODE", "STORAGE_MODE"}, "decoupled")),
		IngestQueueSize:          envInt([]string{"IOT_INGEST_QUEUE_SIZE", "INGEST_QUEUE_SIZE"}, 8192),
		IngestWorkers:            envInt([]string{"IOT_INGEST_WORKERS"}, 4),
		BatchSize:                envInt([]string{"IOT_BATCH_SIZE", "BATCH_SIZE"}, 200),
		FlushInterval:            envDuration([]string{"IOT_FLUSH_INTERVAL", "FLUSH_INTERVAL"}, 100*time.Millisecond),
		OutboxBatchSize:          envInt([]string{"IOT_OUTBOX_BATCH_SIZE", "OUTBOX_BATCH_SIZE"}, 100),
		OutboxWorkersPerSink:     envInt([]string{"IOT_OUTBOX_WORKERS_PER_SINK"}, 2),
		OutboxPollInterval:       envDuration([]string{"IOT_OUTBOX_POLL_INTERVAL"}, 500*time.Millisecond),
		OutboxDeliveredRetention: envDuration([]string{"IOT_OUTBOX_DELIVERED_RETENTION"}, 24*time.Hour),
		OutboxCleanupInterval:    envDuration([]string{"IOT_OUTBOX_CLEANUP_INTERVAL"}, 5*time.Minute),
		DeviceTouchFlushInterval: envDuration([]string{"IOT_DEVICE_TOUCH_INTERVAL"}, 5*time.Second),
		DeviceOfflineTimeout:     envDuration([]string{"IOT_DEVICE_OFFLINE_TIMEOUT"}, 2*time.Minute),
		DevMode:                  envBool([]string{"IOT_DEV_MODE"}, false),
		AllowLoopbackSinks:       envBool([]string{"IOT_ALLOW_LOOPBACK_SINKS"}, false),
		TrustedProxies:           envCSV([]string{"IOT_TRUSTED_PROXIES"}),
		HTTPMaxBodyBytes:         envInt64([]string{"IOT_HTTP_MAX_BODY_BYTES"}, 4*1024*1024),
		TCPMaxConns:              envInt([]string{"IOT_TCP_MAX_CONNS"}, 4096),
		LogLevel:                 strings.ToLower(envFirst([]string{"IOT_LOG_LEVEL", "LOG_LEVEL"}, "info")),
	}

	if cfg.PGDSN == "" {
		return nil, fmt.Errorf("IOT_PG_DSN is required")
	}
	if cfg.MQTTMode != "embedded" && cfg.MQTTMode != "external" {
		return nil, fmt.Errorf("IOT_MQTT_MODE must be 'embedded' or 'external', got %q", cfg.MQTTMode)
	}
	if cfg.StorageMode != "decoupled" && cfg.StorageMode != "legacy_pg_primary" {
		return nil, fmt.Errorf("IOT_STORAGE_MODE must be 'decoupled' or 'legacy_pg_primary', got %q", cfg.StorageMode)
	}
	if cfg.TimescaleEnabled != "auto" && cfg.TimescaleEnabled != "true" && cfg.TimescaleEnabled != "false" {
		return nil, fmt.Errorf("IOT_TIMESCALE_ENABLED must be 'auto', 'true', or 'false', got %q", cfg.TimescaleEnabled)
	}
	if cfg.TimescaleChunkInterval == "" {
		cfg.TimescaleChunkInterval = "7 days"
	}
	if cfg.TimescaleCompressAfter == "" {
		cfg.TimescaleCompressAfter = "7 days"
	}
	if cfg.TimescaleRetentionDays < 0 {
		cfg.TimescaleRetentionDays = 0
	}
	if cfg.TimescaleInitTimeout <= 0 {
		cfg.TimescaleInitTimeout = 2 * time.Minute
	}
	if cfg.ClusterInstanceID == "" {
		cfg.ClusterInstanceID = defaultClusterInstanceID()
	}
	if cfg.OutboxDeliveredRetention < 0 {
		cfg.OutboxDeliveredRetention = 24 * time.Hour
	}
	if cfg.OutboxCleanupInterval <= 0 {
		cfg.OutboxCleanupInterval = 5 * time.Minute
	}
	if cfg.IngestQueueSize <= 0 {
		cfg.IngestQueueSize = 8192
	}
	if cfg.IngestWorkers < 1 {
		cfg.IngestWorkers = 1
	} else if cfg.IngestWorkers > 16 {
		cfg.IngestWorkers = 16
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 200
	}
	if cfg.OutboxBatchSize <= 0 {
		cfg.OutboxBatchSize = 100
	}
	if cfg.OutboxWorkersPerSink < 1 {
		cfg.OutboxWorkersPerSink = 1
	} else if cfg.OutboxWorkersPerSink > 8 {
		cfg.OutboxWorkersPerSink = 8
	}
	minConns := int32(cfg.IngestWorkers + cfg.OutboxWorkersPerSink*4 + 8)
	if strings.TrimSpace(os.Getenv("IOT_PG_MAX_CONNS")) == "" && cfg.PGMaxConns < minConns {
		cfg.PGMaxConns = minConns
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 100 * time.Millisecond
	}
	if cfg.HTTPMaxBodyBytes <= 0 {
		cfg.HTTPMaxBodyBytes = 4 * 1024 * 1024
	}
	if cfg.TCPMaxConns <= 0 {
		cfg.TCPMaxConns = 4096
	}
	if cfg.MQTTExternalSpoolMaxBytes <= 0 {
		cfg.MQTTExternalSpoolMaxBytes = 64 * 1024 * 1024
	}
	if cfg.MQTTExternalSpoolMaxEvents <= 0 {
		cfg.MQTTExternalSpoolMaxEvents = 100000
	}
	if cfg.MQTTExternalSpoolMode != "failover" && cfg.MQTTExternalSpoolMode != "always" {
		return nil, fmt.Errorf("IOT_MQTT_EXTERNAL_SPOOL_MODE must be 'failover' or 'always', got %q", cfg.MQTTExternalSpoolMode)
	}
	if cfg.MQTTExternalSpoolGroupMax < 1 {
		cfg.MQTTExternalSpoolGroupMax = 1
	} else if cfg.MQTTExternalSpoolGroupMax > 512 {
		cfg.MQTTExternalSpoolGroupMax = 512
	}
	if rawMinFree := strings.TrimSpace(os.Getenv("IOT_MQTT_EXTERNAL_SPOOL_MIN_FREE_BYTES")); rawMinFree != "" {
		if n, err := strconv.ParseInt(rawMinFree, 10, 64); err == nil {
			if n < 0 {
				n = 0
			}
			cfg.MQTTExternalSpoolMinFreeBytes = n
			cfg.MQTTExternalSpoolMinFreeExplicit = true
		}
	}
	if cfg.BusinessAckBatchWindow < 0 {
		cfg.BusinessAckBatchWindow = 0
	}
	if cfg.BusinessAckMaxBatch < 1 {
		cfg.BusinessAckMaxBatch = 1
	} else if cfg.BusinessAckMaxBatch > 1000 {
		cfg.BusinessAckMaxBatch = 1000
	}
	if cfg.BusinessAckQoS < 0 {
		cfg.BusinessAckQoS = 0
	} else if cfg.BusinessAckQoS > 1 {
		cfg.BusinessAckQoS = 1
	}
	return cfg, nil
}

// ValidateStartupSecurity enforces production secret hygiene unless IOT_DEV_MODE=true.
func (c *Config) ValidateStartupSecurity() error {
	if c == nil {
		return fmt.Errorf("nil config")
	}
	if c.DevMode {
		return nil
	}
	isPlaceholder := func(v string) bool {
		return strings.HasPrefix(strings.ToLower(strings.TrimSpace(v)), "change_me_")
	}
	if strings.TrimSpace(c.MasterKey) == "" || isPlaceholder(c.MasterKey) {
		return fmt.Errorf("IOT_MASTER_KEY must be set to a non-placeholder secret (or set IOT_DEV_MODE=true)")
	}
	adminPwd := strings.TrimSpace(c.AdminPassword)
	if adminPwd == "" || adminPwd == "admin123" || isPlaceholder(adminPwd) {
		return fmt.Errorf("IOT_ADMIN_PASSWORD must be changed from default/placeholder (or set IOT_DEV_MODE=true)")
	}
	if isPlaceholder(c.AdminAPIToken) {
		return fmt.Errorf("IOT_ADMIN_API_TOKEN must not use a change_me_ placeholder (or set IOT_DEV_MODE=true)")
	}
	if strings.EqualFold(strings.TrimSpace(c.MQTTMode), "external") {
		secret := strings.TrimSpace(c.MQTTBrokerWebhookSecret)
		if secret == "" || isPlaceholder(secret) {
			return fmt.Errorf("IOT_MQTT_BROKER_WEBHOOK_SECRET must be set to a non-placeholder secret when IOT_MQTT_MODE=external (or set IOT_DEV_MODE=true)")
		}
		extUser := strings.TrimSpace(c.MQTTExternalUser)
		if extUser == "" || isPlaceholder(extUser) {
			return fmt.Errorf("IOT_MQTT_EXTERNAL_USER must be set to a non-placeholder value when IOT_MQTT_MODE=external (or set IOT_DEV_MODE=true)")
		}
		extPass := strings.TrimSpace(c.MQTTExternalPassword)
		if extPass == "" || isPlaceholder(extPass) {
			return fmt.Errorf("IOT_MQTT_EXTERNAL_PASSWORD must be set to a non-placeholder secret when IOT_MQTT_MODE=external (or set IOT_DEV_MODE=true)")
		}
		if isPlaceholder(c.MQTTExternalAPIPassword) {
			return fmt.Errorf("IOT_MQTT_EXTERNAL_API_PASSWORD must not use a change_me_ placeholder when IOT_MQTT_MODE=external (or set IOT_DEV_MODE=true)")
		}
	}
	return nil
}

func envFirst(keys []string, fallback string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return fallback
}

func envInt(keys []string, fallback int) int {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				return n
			}
		}
	}
	return fallback
}

func envInt64(keys []string, fallback int64) int64 {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				return n
			}
		}
	}
	return fallback
}

func envBool(keys []string, fallback bool) bool {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			if b, err := strconv.ParseBool(v); err == nil {
				return b
			}
		}
	}
	return fallback
}

func envDuration(keys []string, fallback time.Duration) time.Duration {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			if d, err := time.ParseDuration(v); err == nil {
				return d
			}
		}
	}
	return fallback
}

func envCSV(keys []string) []string {
	for _, k := range keys {
		raw := trimOuterQuotes(strings.TrimSpace(os.Getenv(k)))
		if raw == "" {
			continue
		}
		parts := strings.Split(raw, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			item := trimOuterQuotes(strings.TrimSpace(p))
			if item != "" {
				out = append(out, item)
			}
		}
		return out
	}
	return nil
}

func trimOuterQuotes(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
			return strings.TrimSpace(s[1 : len(s)-1])
		}
	}
	return s
}

func defaultClusterInstanceID() string {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "iothub"
	}
	host = sanitizeInstanceHost(host)
	var rnd [6]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return fmt.Sprintf("%s-%x", host, time.Now().UnixNano())
	}
	return fmt.Sprintf("%s-%s", host, hex.EncodeToString(rnd[:]))
}

func sanitizeInstanceHost(host string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(host) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
		if b.Len() >= 24 {
			break
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "iothub"
	}
	return out
}
