package config

import (
	"os"
	"strings"
	"testing"
	"time"
)

func clearPhase2Env(t *testing.T) {
	t.Helper()
	keys := []string{
		"IOT_MQTT_MODE", "MQTT_MODE",
		"IOT_MQTT_EXTERNAL_BROKER", "MQTT_EXTERNAL_BROKER",
		"IOT_MQTT_EXTERNAL_GROUP",
		"IOT_MQTT_EXTERNAL_USER",
		"IOT_MQTT_EXTERNAL_PASSWORD",
		"IOT_MQTT_EXTERNAL_TOPICS",
		"IOT_MQTT_BROKER_WEBHOOK_SECRET",
		"IOT_MQTT_EXTERNAL_API_URL",
		"IOT_MQTT_EXTERNAL_API_USER",
		"IOT_MQTT_EXTERNAL_API_PASSWORD",
		"IOT_MQTT_EXTERNAL_SPOOL_DIR",
		"IOT_MQTT_EXTERNAL_SPOOL_MAX_BYTES",
		"IOT_MQTT_EXTERNAL_SPOOL_MAX_EVENTS",
		"IOT_MQTT_EXTERNAL_SPOOL_MODE",
		"IOT_MQTT_EXTERNAL_SPOOL_ALWAYS_PRODUCTS",
		"IOT_MQTT_EXTERNAL_SPOOL_GROUP_MAX",
		"IOT_MQTT_EXTERNAL_SPOOL_MIN_FREE_BYTES",
		"IOT_MQTT_EXTERNAL_CLEAN_SESSION",
		"IOT_BUSINESS_ACK_ENABLED",
		"IOT_BUSINESS_ACK_PRODUCTS",
		"IOT_BUSINESS_ACK_BATCH_WINDOW",
		"IOT_BUSINESS_ACK_MAX_BATCH",
		"IOT_BUSINESS_ACK_QOS",
		"IOT_TIMESCALE_ENABLED",
		"IOT_TIMESCALE_CHUNK_INTERVAL",
		"IOT_TIMESCALE_COMPRESS_AFTER",
		"IOT_TIMESCALE_RETENTION_DAYS",
		"IOT_TIMESCALE_INIT_TIMEOUT",
		"IOT_CLUSTER_SYNC_ENABLED",
		"IOT_CLUSTER_INSTANCE_ID",
		"IOT_TRUSTED_PROXIES",
		"IOT_DEV_MODE",
		"IOT_MASTER_KEY", "MASTER_KEY",
		"IOT_ADMIN_PASSWORD", "ADMIN_PASSWORD",
		"IOT_ADMIN_API_TOKEN", "ADMIN_API_TOKEN",
	}
	for _, k := range keys {
		t.Setenv(k, "")
		_ = os.Unsetenv(k)
	}
}

func TestLoad_Phase2DefaultsAndBackwardCompatibility(t *testing.T) {
	clearPhase2Env(t)

	cfg1, err := Load()
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg1.MQTTMode != "embedded" {
		t.Fatalf("expected default MQTTMode=embedded, got %q", cfg1.MQTTMode)
	}
	if cfg1.TimescaleEnabled != "auto" {
		t.Fatalf("expected default TimescaleEnabled=auto, got %q", cfg1.TimescaleEnabled)
	}
	if cfg1.TimescaleChunkInterval != "7 days" {
		t.Fatalf("expected default TimescaleChunkInterval='7 days', got %q", cfg1.TimescaleChunkInterval)
	}
	if cfg1.TimescaleCompressAfter != "7 days" {
		t.Fatalf("expected default TimescaleCompressAfter='7 days', got %q", cfg1.TimescaleCompressAfter)
	}
	if cfg1.TimescaleRetentionDays != 0 {
		t.Fatalf("expected default TimescaleRetentionDays=0, got %d", cfg1.TimescaleRetentionDays)
	}
	if cfg1.TimescaleInitTimeout != 2*time.Minute {
		t.Fatalf("expected default TimescaleInitTimeout=2m, got %v", cfg1.TimescaleInitTimeout)
	}
	if len(cfg1.TrustedProxies) != 0 {
		t.Fatalf("expected empty default TrustedProxies, got %v", cfg1.TrustedProxies)
	}
	if !cfg1.ClusterSyncEnabled {
		t.Fatalf("expected default ClusterSyncEnabled=true")
	}
	if strings.TrimSpace(cfg1.ClusterInstanceID) == "" || !strings.Contains(cfg1.ClusterInstanceID, "-") {
		t.Fatalf("expected auto-generated ClusterInstanceID with host-hex format, got %q", cfg1.ClusterInstanceID)
	}
	if len(cfg1.MQTTExternalTopics) != 0 {
		t.Fatalf("expected empty default MQTTExternalTopics, got %v", cfg1.MQTTExternalTopics)
	}
	if cfg1.MQTTBrokerWebhookSecret != "" || cfg1.MQTTExternalAPIURL != "" || cfg1.MQTTExternalAPIUser != "" || cfg1.MQTTExternalAPIPassword != "" {
		t.Fatalf("expected empty external MQTT webhook/API defaults, got secret=%q url=%q user=%q pass=%q",
			cfg1.MQTTBrokerWebhookSecret, cfg1.MQTTExternalAPIURL, cfg1.MQTTExternalAPIUser, cfg1.MQTTExternalAPIPassword)
	}
	if cfg1.MQTTExternalSpoolDir != "/tmp/iot-hub-mqtt-spool" ||
		cfg1.MQTTExternalSpoolMaxBytes != 64*1024*1024 ||
		cfg1.MQTTExternalSpoolMaxEvents != 100000 ||
		cfg1.MQTTExternalSpoolMode != "failover" ||
		len(cfg1.MQTTExternalSpoolAlwaysProducts) != 0 ||
		cfg1.MQTTExternalSpoolGroupMax != 64 ||
		cfg1.MQTTExternalSpoolMinFreeBytes != 64*1024*1024 ||
		cfg1.MQTTExternalSpoolMinFreeExplicit ||
		!cfg1.MQTTExternalCleanSession {
		t.Fatalf("unexpected external MQTT spool defaults: %+v", cfg1)
	}
	if cfg1.BusinessAckEnabled ||
		len(cfg1.BusinessAckProducts) != 0 ||
		cfg1.BusinessAckBatchWindow != 50*time.Millisecond ||
		cfg1.BusinessAckMaxBatch != 100 ||
		cfg1.BusinessAckQoS != 0 {
		t.Fatalf("unexpected BusinessAck defaults: %+v", cfg1)
	}

	// Consecutive Load() without explicit IOT_CLUSTER_INSTANCE_ID must generate distinct IDs.
	cfg2, err := Load()
	if err != nil {
		t.Fatalf("second Load() unexpected error: %v", err)
	}
	if cfg2.ClusterInstanceID == cfg1.ClusterInstanceID {
		t.Fatalf("expected unique auto-generated ClusterInstanceIDs, both got %q", cfg1.ClusterInstanceID)
	}
}

func TestLoad_Phase2EnvOverrides(t *testing.T) {
	clearPhase2Env(t)

	t.Setenv("IOT_TIMESCALE_ENABLED", "TRUE")
	t.Setenv("IOT_TIMESCALE_CHUNK_INTERVAL", `"1 day"`)
	t.Setenv("IOT_TIMESCALE_COMPRESS_AFTER", "'14 days'")
	t.Setenv("IOT_TIMESCALE_RETENTION_DAYS", "90")
	t.Setenv("IOT_TIMESCALE_INIT_TIMEOUT", "90s")
	t.Setenv("IOT_CLUSTER_SYNC_ENABLED", "false")
	t.Setenv("IOT_CLUSTER_INSTANCE_ID", "iot-hub-node-2")
	t.Setenv("IOT_TRUSTED_PROXIES", " 127.0.0.1 , 172.16.0.0/12 , ::1 ")
	t.Setenv("IOT_MQTT_MODE", "external")
	t.Setenv("IOT_MQTT_EXTERNAL_TOPICS", " $share/iot-hub/# , , $share/iot-hub/$sys/# ")
	t.Setenv("IOT_MQTT_BROKER_WEBHOOK_SECRET", "prod-webhook-secret-xyz")
	t.Setenv("IOT_MQTT_EXTERNAL_API_URL", "http://nanomq:8081")
	t.Setenv("IOT_MQTT_EXTERNAL_API_USER", "nanoadmin")
	t.Setenv("IOT_MQTT_EXTERNAL_API_PASSWORD", "nanopass-strong")
	t.Setenv("IOT_MQTT_EXTERNAL_SPOOL_DIR", "/var/lib/iot-hub/spool")
	t.Setenv("IOT_MQTT_EXTERNAL_SPOOL_MAX_BYTES", "10485760")
	t.Setenv("IOT_MQTT_EXTERNAL_SPOOL_MAX_EVENTS", "25000")
	t.Setenv("IOT_MQTT_EXTERNAL_SPOOL_MODE", "ALWAYS")
	t.Setenv("IOT_MQTT_EXTERNAL_SPOOL_ALWAYS_PRODUCTS", " prod-1 , prod-2 ")
	t.Setenv("IOT_MQTT_EXTERNAL_SPOOL_GROUP_MAX", "128")
	t.Setenv("IOT_MQTT_EXTERNAL_SPOOL_MIN_FREE_BYTES", "10485760")
	t.Setenv("IOT_MQTT_EXTERNAL_CLEAN_SESSION", "false")
	t.Setenv("IOT_BUSINESS_ACK_ENABLED", "true")
	t.Setenv("IOT_BUSINESS_ACK_PRODUCTS", " prod_a , prod_b ")
	t.Setenv("IOT_BUSINESS_ACK_BATCH_WINDOW", "25ms")
	t.Setenv("IOT_BUSINESS_ACK_MAX_BATCH", "250")
	t.Setenv("IOT_BUSINESS_ACK_QOS", "1")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() failed: %v", err)
	}
	if cfg.TimescaleEnabled != "true" {
		t.Fatalf("expected TimescaleEnabled=true, got %q", cfg.TimescaleEnabled)
	}
	if cfg.TimescaleChunkInterval != "1 day" {
		t.Fatalf("expected TimescaleChunkInterval='1 day', got %q", cfg.TimescaleChunkInterval)
	}
	if cfg.TimescaleCompressAfter != "14 days" {
		t.Fatalf("expected TimescaleCompressAfter='14 days', got %q", cfg.TimescaleCompressAfter)
	}
	if cfg.TimescaleRetentionDays != 90 {
		t.Fatalf("expected TimescaleRetentionDays=90, got %d", cfg.TimescaleRetentionDays)
	}
	if cfg.TimescaleInitTimeout != 90*time.Second {
		t.Fatalf("expected TimescaleInitTimeout=90s, got %v", cfg.TimescaleInitTimeout)
	}
	if len(cfg.TrustedProxies) != 3 ||
		cfg.TrustedProxies[0] != "127.0.0.1" ||
		cfg.TrustedProxies[1] != "172.16.0.0/12" ||
		cfg.TrustedProxies[2] != "::1" {
		t.Fatalf("unexpected TrustedProxies: %#v", cfg.TrustedProxies)
	}
	if cfg.ClusterSyncEnabled {
		t.Fatalf("expected ClusterSyncEnabled=false")
	}
	if cfg.ClusterInstanceID != "iot-hub-node-2" {
		t.Fatalf("expected ClusterInstanceID='iot-hub-node-2', got %q", cfg.ClusterInstanceID)
	}
	if len(cfg.MQTTExternalTopics) != 2 ||
		cfg.MQTTExternalTopics[0] != "$share/iot-hub/#" ||
		cfg.MQTTExternalTopics[1] != "$share/iot-hub/$sys/#" {
		t.Fatalf("unexpected MQTTExternalTopics: %#v", cfg.MQTTExternalTopics)
	}
	if cfg.MQTTBrokerWebhookSecret != "prod-webhook-secret-xyz" {
		t.Fatalf("unexpected MQTTBrokerWebhookSecret: %q", cfg.MQTTBrokerWebhookSecret)
	}
	if cfg.MQTTExternalAPIURL != "http://nanomq:8081" ||
		cfg.MQTTExternalAPIUser != "nanoadmin" ||
		cfg.MQTTExternalAPIPassword != "nanopass-strong" {
		t.Fatalf("unexpected MQTTExternalAPI fields: url=%q user=%q pass=%q",
			cfg.MQTTExternalAPIURL, cfg.MQTTExternalAPIUser, cfg.MQTTExternalAPIPassword)
	}
	if cfg.MQTTExternalSpoolDir != "/var/lib/iot-hub/spool" ||
		cfg.MQTTExternalSpoolMaxBytes != 10485760 ||
		cfg.MQTTExternalSpoolMaxEvents != 25000 ||
		cfg.MQTTExternalSpoolMode != "always" ||
		len(cfg.MQTTExternalSpoolAlwaysProducts) != 2 ||
		cfg.MQTTExternalSpoolAlwaysProducts[0] != "prod-1" ||
		cfg.MQTTExternalSpoolAlwaysProducts[1] != "prod-2" ||
		cfg.MQTTExternalSpoolGroupMax != 128 ||
		cfg.MQTTExternalSpoolMinFreeBytes != 10485760 ||
		!cfg.MQTTExternalSpoolMinFreeExplicit ||
		cfg.MQTTExternalCleanSession {
		t.Fatalf("unexpected MQTTExternalSpool fields: %+v", cfg)
	}
	if !cfg.BusinessAckEnabled ||
		len(cfg.BusinessAckProducts) != 2 ||
		cfg.BusinessAckProducts[0] != "prod_a" ||
		cfg.BusinessAckProducts[1] != "prod_b" ||
		cfg.BusinessAckBatchWindow != 25*time.Millisecond ||
		cfg.BusinessAckMaxBatch != 250 ||
		cfg.BusinessAckQoS != 1 {
		t.Fatalf("unexpected BusinessAck fields: %+v", cfg)
	}
}

func TestLoad_SpoolPhase2ClampingAndValidation(t *testing.T) {
	clearPhase2Env(t)

	t.Setenv("IOT_MQTT_EXTERNAL_SPOOL_MODE", "invalid")
	if _, err := Load(); err == nil {
		t.Fatalf("expected error for invalid IOT_MQTT_EXTERNAL_SPOOL_MODE")
	}

	clearPhase2Env(t)
	t.Setenv("IOT_MQTT_EXTERNAL_SPOOL_GROUP_MAX", "0")
	t.Setenv("IOT_MQTT_EXTERNAL_SPOOL_MIN_FREE_BYTES", "0")
	t.Setenv("IOT_MQTT_EXTERNAL_SPOOL_ALWAYS_PRODUCTS", "*")
	cfgLow, err := Load()
	if err != nil {
		t.Fatalf("Load low clamp failed: %v", err)
	}
	if cfgLow.MQTTExternalSpoolGroupMax != 1 {
		t.Fatalf("expected GroupMax=1 clamp, got %d", cfgLow.MQTTExternalSpoolGroupMax)
	}
	if cfgLow.MQTTExternalSpoolMinFreeBytes != 0 || !cfgLow.MQTTExternalSpoolMinFreeExplicit {
		t.Fatalf("expected explicit MinFreeBytes=0, got %d explicit=%v", cfgLow.MQTTExternalSpoolMinFreeBytes, cfgLow.MQTTExternalSpoolMinFreeExplicit)
	}
	if len(cfgLow.MQTTExternalSpoolAlwaysProducts) != 1 || cfgLow.MQTTExternalSpoolAlwaysProducts[0] != "*" {
		t.Fatalf("expected wildcard AlwaysProducts, got %v", cfgLow.MQTTExternalSpoolAlwaysProducts)
	}

	t.Setenv("IOT_MQTT_EXTERNAL_SPOOL_GROUP_MAX", "1024")
	cfgHigh, err := Load()
	if err != nil {
		t.Fatalf("Load high clamp failed: %v", err)
	}
	if cfgHigh.MQTTExternalSpoolGroupMax != 512 {
		t.Fatalf("expected GroupMax=512 clamp, got %d", cfgHigh.MQTTExternalSpoolGroupMax)
	}
}

func TestLoad_BusinessAckClamping(t *testing.T) {
	clearPhase2Env(t)

	t.Setenv("IOT_BUSINESS_ACK_BATCH_WINDOW", "0")
	t.Setenv("IOT_BUSINESS_ACK_MAX_BATCH", "0")
	t.Setenv("IOT_BUSINESS_ACK_QOS", "-2")
	t.Setenv("IOT_BUSINESS_ACK_PRODUCTS", "*")
	cfgLow, err := Load()
	if err != nil {
		t.Fatalf("Load low BusinessAck clamp failed: %v", err)
	}
	if cfgLow.BusinessAckBatchWindow != 0 || cfgLow.BusinessAckMaxBatch != 1 || cfgLow.BusinessAckQoS != 0 {
		t.Fatalf("unexpected low BusinessAck clamp: %+v", cfgLow)
	}
	if len(cfgLow.BusinessAckProducts) != 1 || cfgLow.BusinessAckProducts[0] != "*" {
		t.Fatalf("expected wildcard BusinessAckProducts, got %v", cfgLow.BusinessAckProducts)
	}

	t.Setenv("IOT_BUSINESS_ACK_BATCH_WINDOW", "-10ms")
	t.Setenv("IOT_BUSINESS_ACK_MAX_BATCH", "9999")
	t.Setenv("IOT_BUSINESS_ACK_QOS", "2")
	cfgHigh, err := Load()
	if err != nil {
		t.Fatalf("Load high BusinessAck clamp failed: %v", err)
	}
	if cfgHigh.BusinessAckBatchWindow != 0 || cfgHigh.BusinessAckMaxBatch != 1000 || cfgHigh.BusinessAckQoS != 1 {
		t.Fatalf("unexpected high BusinessAck clamp: %+v", cfgHigh)
	}
}

func TestLoad_InvalidTimescaleEnabledAndNegativeRetention(t *testing.T) {
	clearPhase2Env(t)

	t.Setenv("IOT_TIMESCALE_ENABLED", "invalid_mode")
	if _, err := Load(); err == nil {
		t.Fatalf("expected error for invalid IOT_TIMESCALE_ENABLED")
	}

	t.Setenv("IOT_TIMESCALE_ENABLED", "false")
	t.Setenv("IOT_TIMESCALE_RETENTION_DAYS", "-7")
	t.Setenv("IOT_TIMESCALE_INIT_TIMEOUT", "-5s")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.TimescaleRetentionDays != 0 {
		t.Fatalf("expected negative retention clamped to 0, got %d", cfg.TimescaleRetentionDays)
	}
	if cfg.TimescaleInitTimeout != 2*time.Minute {
		t.Fatalf("expected non-positive TimescaleInitTimeout clamped to 2m, got %v", cfg.TimescaleInitTimeout)
	}
}

func TestValidateStartupSecurity_ExternalMQTTWebhookSecret(t *testing.T) {
	base := func() *Config {
		return &Config{
			MQTTMode:      "embedded",
			MasterKey:     "strong-master-key-0123456789abcdef",
			AdminPassword: "strong-admin-password-0123456789",
			AdminAPIToken: "strong-admin-token-0123456789",
			DevMode:       false,
		}
	}

	// 1. Embedded mode remains 100% backward compatible without webhook secret.
	if err := base().ValidateStartupSecurity(); err != nil {
		t.Fatalf("embedded mode should pass without webhook secret: %v", err)
	}

	// 2. External mode (!DevMode) requires non-empty webhook secret.
	extNoSecret := base()
	extNoSecret.MQTTMode = "external"
	if err := extNoSecret.ValidateStartupSecurity(); err == nil {
		t.Fatalf("expected error when MQTTMode=external and webhook secret is empty")
	}

	// 3. External mode (!DevMode) rejects change_me_ placeholder webhook secret.
	extPlaceholder := base()
	extPlaceholder.MQTTMode = "external"
	extPlaceholder.MQTTBrokerWebhookSecret = "change_me_broker_webhook_secret"
	if err := extPlaceholder.ValidateStartupSecurity(); err == nil {
		t.Fatalf("expected error when MQTTMode=external and webhook secret is placeholder")
	}

	// 4. External mode (!DevMode) requires non-empty/non-placeholder MQTTExternalUser & MQTTExternalPassword.
	extNoUser := base()
	extNoUser.MQTTMode = "external"
	extNoUser.MQTTBrokerWebhookSecret = "real-webhook-secret-999"
	if err := extNoUser.ValidateStartupSecurity(); err == nil {
		t.Fatalf("expected error when MQTTMode=external and MQTTExternalUser is empty")
	}

	extNoPass := base()
	extNoPass.MQTTMode = "external"
	extNoPass.MQTTBrokerWebhookSecret = "real-webhook-secret-999"
	extNoPass.MQTTExternalUser = "iothub_ingest"
	extNoPass.MQTTExternalPassword = "change_me_ingest_password"
	if err := extNoPass.ValidateStartupSecurity(); err == nil {
		t.Fatalf("expected error when MQTTMode=external and MQTTExternalPassword is placeholder")
	}

	// 5. External mode (!DevMode) rejects change_me_ placeholder external API password.
	extPlaceholderAPI := base()
	extPlaceholderAPI.MQTTMode = "external"
	extPlaceholderAPI.MQTTBrokerWebhookSecret = "real-webhook-secret-999"
	extPlaceholderAPI.MQTTExternalUser = "iothub_ingest"
	extPlaceholderAPI.MQTTExternalPassword = "real-ingest-password-999"
	extPlaceholderAPI.MQTTExternalAPIPassword = "change_me_nanomq_api_password"
	if err := extPlaceholderAPI.ValidateStartupSecurity(); err == nil {
		t.Fatalf("expected error when MQTTMode=external and external API password is placeholder")
	}

	// 6. External mode (!DevMode) succeeds with strong webhook secret, external ingest creds, and API password.
	extOK := base()
	extOK.MQTTMode = "external"
	extOK.MQTTBrokerWebhookSecret = "real-webhook-secret-999"
	extOK.MQTTExternalUser = "iothub_ingest"
	extOK.MQTTExternalPassword = "real-ingest-password-999"
	extOK.MQTTExternalAPIPassword = "real-nanomq-api-password-999"
	if err := extOK.ValidateStartupSecurity(); err != nil {
		t.Fatalf("expected external mode with valid secrets to pass, got: %v", err)
	}

	// 7. External mode with DevMode=true skips strict secret enforcement.
	extDev := base()
	extDev.MQTTMode = "external"
	extDev.DevMode = true
	if err := extDev.ValidateStartupSecurity(); err != nil {
		t.Fatalf("expected DevMode=true to bypass webhook secret requirement, got: %v", err)
	}
}
