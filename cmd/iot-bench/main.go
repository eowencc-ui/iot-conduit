package main

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
)

type benchConfig struct {
	mode               string
	protocol           string
	mqttURL            string
	mqttQoS            int
	businessAck        bool
	mqttAckTimeout     time.Duration
	duration           time.Duration
	warmup             time.Duration
	concurrency        int
	batchSize          int
	targetRPS          float64
	modeWeightsRaw     string
	modeWeights        [4]float64
	httpURL            string
	adminURL           string
	adminToken         string
	webhookURL         string
	deviceCount        int
	outboxDrainTimeout time.Duration
	cleanup            bool
}

type benchDevice struct {
	ID        string
	ProductID string
	Secret    string
	Mode      int
	SinkID    string
}

type modeBreakdown struct {
	Mode                string  `json:"mode"`
	Weight              float64 `json:"weight"`
	AcceptedRows        int64   `json:"accepted_rows"`
	PGCommittedRows     int64   `json:"pg_committed_rows"`
	OutboxDeliveredRows int64   `json:"outbox_delivered_rows"`
	DeadLetterRows      int64   `json:"dead_letter_rows"`
	OldestPendingAgeSec float64 `json:"oldest_pending_age_sec"`
	ErrorCount          int64   `json:"error_count"`
}

type benchReport struct {
	Mode                      string          `json:"mode"`
	Protocol                  string          `json:"protocol"`
	TargetRPS                 float64         `json:"target_rps"`
	AchievedRPS               float64         `json:"achieved_rps"`
	ModeWeights               [4]float64      `json:"mode_weights,omitempty"`
	DurationS                 float64         `json:"duration_s"`
	Concurrency               int             `json:"concurrency"`
	BatchSize                 int             `json:"batch_size"`
	DeviceCount               int             `json:"device_count"`
	TotalReqs                 int64           `json:"total_reqs"`
	TotalRows                 int64           `json:"total_rows"`
	ErrorCount                int64           `json:"error_count"`
	FirstError                string          `json:"first_error,omitempty"`
	RawReqsPerSec             float64         `json:"raw_reqs_per_sec"`
	RowsPerSec                float64         `json:"rows_per_sec"`
	HTTPAcceptedRowsPerSec    float64         `json:"http_accepted_rows_per_sec"`
	PGCommittedRows           int64           `json:"pg_committed_rows"`
	PGCommittedRowsPerSec     float64         `json:"pg_committed_rows_per_sec"`
	ErrorPct                  float64         `json:"error_pct"`
	ClientP50Ms               float64         `json:"client_p50_ms"`
	ClientP95Ms               float64         `json:"client_p95_ms"`
	ClientP99Ms               float64         `json:"client_p99_ms"`
	ServerQueueWaitP95Ms      float64         `json:"server_queue_wait_p95_ms"`
	ServerQueueWaitP99Ms      float64         `json:"server_queue_wait_p99_ms"`
	ServerPersistP95Ms        float64         `json:"server_persist_p95_ms"`
	ServerPersistP99Ms        float64         `json:"server_persist_p99_ms"`
	ServerE2EP95Ms            float64         `json:"server_e2e_p95_ms"`
	ServerE2EP99Ms            float64         `json:"server_e2e_p99_ms"`
	MaxQueueDepth             int             `json:"max_queue_depth"`
	MaxOldestPendingAgeSec    float64         `json:"max_oldest_pending_age_sec"`
	OutboxDeliveredRows       int64           `json:"outbox_delivered_rows"`
	OutboxDeliveredPerSec     float64         `json:"outbox_delivered_per_sec"`
	OutboxDeliveredRowsPerSec float64         `json:"outbox_delivered_rows_per_sec"`
	OutboxDeadLetterRows      int64           `json:"outbox_dead_letter_rows"`
	OutboxDrained             bool            `json:"outbox_drained"`
	BusinessAckEnabled        bool            `json:"business_ack_enabled"`
	BusinessAckCount          int64           `json:"business_ack_count,omitempty"`
	BusinessAckP50Ms          float64         `json:"business_ack_p50_ms,omitempty"`
	BusinessAckP95Ms          float64         `json:"business_ack_p95_ms,omitempty"`
	BusinessAckP99Ms          float64         `json:"business_ack_p99_ms,omitempty"`
	InstanceParityOK          bool            `json:"instance_parity_ok"`
	ObservedInstanceIDs       []string        `json:"observed_instance_ids,omitempty"`
	Warnings                  []string        `json:"warnings,omitempty"`
	ModeBreakdown             []modeBreakdown `json:"mode_breakdown,omitempty"`
}

type overviewResp struct {
	Version string `json:"version"`
	Stats   struct {
		PrimaryDBPersisted    uint64  `json:"primary_db_persisted"`
		OutboxPending         int64   `json:"outbox_pending"`
		OutboxProcessing      int64   `json:"outbox_processing"`
		OutboxRetrying        int64   `json:"outbox_retrying"`
		OutboxDelivered       int64   `json:"outbox_delivered"`
		OutboxDeadLetter      int64   `json:"outbox_dead_letter"`
		QueueDepth            int     `json:"queue_depth"`
		QueueCapacity         int     `json:"queue_capacity"`
		QueueWaitLatencyP95Ms float64 `json:"queue_wait_latency_p95_ms"`
		QueueWaitLatencyP99Ms float64 `json:"queue_wait_latency_p99_ms"`
		PersistLatencyP95Ms   float64 `json:"persist_latency_p95_ms"`
		PersistLatencyP99Ms   float64 `json:"persist_latency_p99_ms"`
		EndToEndLatencyP95Ms  float64 `json:"e2e_latency_p95_ms"`
		EndToEndLatencyP99Ms  float64 `json:"e2e_latency_p99_ms"`
		OldestPendingAgeSec   float64 `json:"oldest_pending_age_sec"`
	} `json:"stats"`
	SinkStats []struct {
		SinkID     string `json:"sink_id"`
		Pending    int64  `json:"pending"`
		Processing int64  `json:"processing"`
		Retrying   int64  `json:"retrying"`
		Delivered  int64  `json:"delivered"`
		DeadLetter int64  `json:"dead_letter"`
	} `json:"sink_stats"`
	Cluster *struct {
		Enabled    bool   `json:"enabled"`
		InstanceID string `json:"instance_id"`
		Connected  bool   `json:"connected"`
		MQTTMode   string `json:"mqtt_mode"`
	} `json:"cluster,omitempty"`
}

type outboxListResp struct {
	Items []struct {
		SinkID    string    `json:"sink_id"`
		Status    string    `json:"status"`
		CreatedAt time.Time `json:"created_at"`
	} `json:"items"`
}

type httpIngestResp struct {
	Accepted         int    `json:"accepted"`
	Persisted        int    `json:"persisted"`
	DedupSkipped     int    `json:"dedup_skipped"`
	OutboxQueued     int    `json:"outbox_queued"`
	OutboxDeadLetter int    `json:"outbox_dead_letter"`
	Status           string `json:"status"`
}

type apiClient struct {
	httpClient *http.Client
	adminURL   string
	httpURL    string
	adminToken string
}

type instanceParityTracker struct {
	mu       sync.Mutex
	baseID   string
	seen     map[string]bool
	order    []string
	mismatch int64
	warned   bool
}

func newInstanceParityTracker(baseOv *overviewResp) *instanceParityTracker {
	t := &instanceParityTracker{
		seen: make(map[string]bool),
	}
	t.observe(baseOv)
	return t
}

func (t *instanceParityTracker) observe(ov *overviewResp) {
	if t == nil || ov == nil || ov.Cluster == nil {
		return
	}
	id := strings.TrimSpace(ov.Cluster.InstanceID)
	if id == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.baseID == "" {
		t.baseID = id
	}
	if !t.seen[id] {
		t.seen[id] = true
		t.order = append(t.order, id)
	}
	if id != t.baseID {
		t.mismatch++
		if !t.warned {
			t.warned = true
			fmt.Fprintf(os.Stderr, "[iot-bench] WARNING: /overview cluster.instance_id changed (%q -> %q); target appears to be behind an HA load balancer so per-instance counters may span replicas\n", t.baseID, id)
		}
	}
}

func (t *instanceParityTracker) summary() (parityOK bool, ids []string, mismatchCount int64) {
	if t == nil {
		return true, nil, 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	ids = append([]string(nil), t.order...)
	return len(t.order) <= 1 && t.mismatch == 0, ids, t.mismatch
}

type businessAckTracker struct {
	mu      sync.Mutex
	pending map[string]time.Time
	rttsMs  []float64
	count   atomic.Int64
}

func newBusinessAckTracker() *businessAckTracker {
	return &businessAckTracker{
		pending: make(map[string]time.Time, 4096),
		rttsMs:  make([]float64, 0, 4096),
	}
}

func (b *businessAckTracker) recordSent(msgID string, sentAt time.Time) {
	if b == nil || msgID == "" {
		return
	}
	b.mu.Lock()
	b.pending[msgID] = sentAt
	b.mu.Unlock()
}

func (b *businessAckTracker) handleAckPayload(payload []byte) {
	if b == nil || len(payload) == 0 {
		return
	}
	var parsed struct {
		MsgID string   `json:"msg_id"`
		ID    string   `json:"id"`
		Acked []string `json:"acked"`
	}
	if err := json.Unmarshal(payload, &parsed); err != nil {
		return
	}
	ids := parsed.Acked
	if len(ids) == 0 {
		if parsed.MsgID != "" {
			ids = []string{parsed.MsgID}
		} else if parsed.ID != "" {
			ids = []string{parsed.ID}
		}
	}
	if len(ids) == 0 {
		return
	}
	now := time.Now()
	b.mu.Lock()
	for _, id := range ids {
		if t0, ok := b.pending[id]; ok {
			delete(b.pending, id)
			rtt := float64(now.Sub(t0).Microseconds()) / 1000.0
			if rtt < 0 {
				rtt = 0
			}
			b.rttsMs = append(b.rttsMs, rtt)
			b.count.Add(1)
		}
	}
	b.mu.Unlock()
}

func (b *businessAckTracker) waitDrained(timeout time.Duration) {
	if b == nil || timeout <= 0 {
		return
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		b.mu.Lock()
		rem := len(b.pending)
		b.mu.Unlock()
		if rem == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (b *businessAckTracker) stats() (count int64, p50, p95, p99 float64) {
	if b == nil {
		return 0, 0, 0, 0
	}
	b.mu.Lock()
	rtts := append([]float64(nil), b.rttsMs...)
	b.mu.Unlock()
	sort.Float64s(rtts)
	return b.count.Load(), round2(percentile(rtts, 0.50)), round2(percentile(rtts, 0.95)), round2(percentile(rtts, 0.99))
}

type loadWindowStats struct {
	totalReqs     int64
	totalRows     int64
	errorCount    int64
	firstErr      string
	rttsMs        []float64
	modeAccepted  [4]int64
	modeCommitted [4]int64
	modeErrors    [4]int64
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "[iot-bench] ERROR: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := benchConfig{}
	flag.StringVar(&cfg.mode, "mode", "mode1", "Benchmark mode: mode0|mode1|mode2|mode3|mixed")
	flag.StringVar(&cfg.protocol, "protocol", "http", "Ingest protocol: http|mqtt")
	flag.StringVar(&cfg.mqttURL, "mqtt-url", "tcp://127.0.0.1:1883", "IoT-Hub MQTT broker URL for -protocol mqtt (e.g. tcp://127.0.0.1:1883)")
	flag.IntVar(&cfg.mqttQoS, "mqtt-qos", 1, "MQTT publish QoS (0 or 1) for -protocol mqtt")
	flag.BoolVar(&cfg.businessAck, "business-ack", false, "Enable Stage 2 Business ACK on bench products and measure ACK latency (-protocol mqtt)")
	flag.DurationVar(&cfg.mqttAckTimeout, "mqtt-ack-timeout", 10*time.Second, "Max wait for Stage 2 Business ACK drain after MQTT publish stops")
	flag.DurationVar(&cfg.duration, "duration", 15*time.Second, "Sustained benchmark duration")
	flag.DurationVar(&cfg.warmup, "warmup", 2*time.Second, "Warmup duration before measurement")
	flag.IntVar(&cfg.concurrency, "concurrency", 32, "Concurrent ingest workers")
	flag.IntVar(&cfg.batchSize, "batch-size", 20, "Points per HTTP /api/v1/ingest or MQTT JSON packet")
	flag.Float64Var(&cfg.targetRPS, "target-rps", 0, "Open-loop aggregate request/publish rate per second (0 = legacy closed-loop)")
	flag.StringVar(&cfg.modeWeightsRaw, "mode-weights", "60,20,15,5", "Comma-separated traffic ratio for mode0,mode1,mode2,mode3 in -mode mixed")
	flag.StringVar(&cfg.httpURL, "http-url", "http://127.0.0.1:8090", "IoT-Hub HTTP ingest base URL")
	flag.StringVar(&cfg.adminURL, "admin-url", "http://127.0.0.1:8088", "IoT-Hub Admin API base URL")
	flag.StringVar(&cfg.adminToken, "admin-token", "", "Admin API Bearer token (defaults to IOT_ADMIN_API_TOKEN env)")
	flag.StringVar(&cfg.webhookURL, "webhook-url", "http://webhook-echo:8099/webhook", "Webhook sink target URL for mode2/mode3/mixed")
	flag.IntVar(&cfg.deviceCount, "device-count", 20, "Number of temporary benchmark devices")
	flag.DurationVar(&cfg.outboxDrainTimeout, "outbox-drain-timeout", 30*time.Second, "Max wait for outbox drain after ingest stops")
	flag.BoolVar(&cfg.cleanup, "cleanup", true, "Clean up temporary benchmark products/devices/routes/sinks")
	flag.Parse()

	cfg.mode = strings.ToLower(strings.TrimSpace(cfg.mode))
	switch cfg.mode {
	case "mode0", "mode1", "mode2", "mode3", "mixed":
	default:
		return fmt.Errorf("invalid --mode %q (want mode0|mode1|mode2|mode3|mixed)", cfg.mode)
	}
	cfg.protocol = strings.ToLower(strings.TrimSpace(cfg.protocol))
	switch cfg.protocol {
	case "http", "mqtt":
	default:
		return fmt.Errorf("invalid --protocol %q (want http|mqtt)", cfg.protocol)
	}
	if cfg.mqttQoS != 0 && cfg.mqttQoS != 1 {
		return fmt.Errorf("invalid --mqtt-qos %d (want 0 or 1)", cfg.mqttQoS)
	}
	if cfg.targetRPS < 0 {
		return fmt.Errorf("invalid --target-rps %.2f (must be >= 0)", cfg.targetRPS)
	}
	weights, err := parseModeWeights(cfg.mode, cfg.modeWeightsRaw)
	if err != nil {
		return err
	}
	cfg.modeWeights = weights

	if cfg.adminToken == "" {
		cfg.adminToken = strings.TrimSpace(os.Getenv("IOT_ADMIN_API_TOKEN"))
	}
	if cfg.adminToken == "" {
		return fmt.Errorf("admin token is required (--admin-token or IOT_ADMIN_API_TOKEN)")
	}
	if cfg.concurrency <= 0 {
		cfg.concurrency = 1
	}
	if cfg.batchSize <= 0 {
		cfg.batchSize = 1
	}
	if cfg.deviceCount <= 0 {
		cfg.deviceCount = 1
	}
	if cfg.duration <= 0 {
		cfg.duration = 15 * time.Second
	}
	cfg.mqttURL = normalizeMQTTURL(cfg.mqttURL)

	tr := &http.Transport{
		MaxIdleConns:        cfg.concurrency * 2,
		MaxIdleConnsPerHost: cfg.concurrency * 2,
		IdleConnTimeout:     90 * time.Second,
	}
	defer tr.CloseIdleConnections()

	client := &apiClient{
		httpClient: &http.Client{
			Transport: tr,
			Timeout:   15 * time.Second,
		},
		adminURL:   strings.TrimRight(cfg.adminURL, "/"),
		httpURL:    strings.TrimRight(cfg.httpURL, "/"),
		adminToken: cfg.adminToken,
	}

	runID := fmt.Sprintf("%d", time.Now().UnixNano()/int64(time.Millisecond))
	var createdProducts []string
	var createdDevices []benchDevice
	var createdRoutes []string
	var createdSinks []string
	var sinkIDByMode [4]string

	cleanupResources := func() {
		if !cfg.cleanup {
			return
		}
		for _, rid := range createdRoutes {
			_, _, _ = client.adminReq(http.MethodDelete, "/api/v1/admin/routes/"+rid, nil)
		}
		for _, sid := range createdSinks {
			_, _, _ = client.adminReq(http.MethodDelete, "/api/v1/admin/sinks/"+sid+"?force=true", nil)
		}
		for _, dev := range createdDevices {
			_, _, _ = client.adminReq(http.MethodDelete, "/api/v1/admin/devices/"+dev.ID, nil)
		}
		for _, pid := range createdProducts {
			_, _, _ = client.adminReq(http.MethodDelete, "/api/v1/admin/products/"+pid, nil)
		}
	}
	defer cleanupResources()

	codecName := "http"
	devProtocol := "http"
	if cfg.protocol == "mqtt" {
		codecName = "mqtt_std"
		devProtocol = "mqtt_std"
	}

	// 1. Provision temporary benchmark products, devices, and forwarding rules
	props := []map[string]any{
		{"identifier": "temp", "name": "Temperature", "data_type": "decimal", "unit": "C"},
		{"identifier": "humidity", "name": "Humidity", "data_type": "decimal", "unit": "%"},
		{"identifier": "voltage", "name": "Voltage", "data_type": "decimal", "unit": "V"},
	}
	createProduct := func(suffix string, localPG bool) (string, error) {
		pid := fmt.Sprintf("bench_%s_%s_%s", cfg.mode, suffix, runID)
		code, body, err := client.adminReq(http.MethodPost, "/api/v1/admin/products", map[string]any{
			"id":                   pid,
			"name":                 "Bench " + suffix + " " + runID,
			"default_codec":        codecName,
			"local_pg_enabled":     localPG,
			"business_ack_enabled": cfg.businessAck,
			"properties":           props,
		})
		if err != nil || code != http.StatusOK {
			return "", fmt.Errorf("create product %s failed (code=%d err=%v body=%s)", pid, code, err, string(body))
		}
		createdProducts = append(createdProducts, pid)
		return pid, nil
	}

	createWebhookRule := func(modeIdx int, pid, suffix string) (string, error) {
		rid := fmt.Sprintf("bench-rt-%s-%s", suffix, runID)
		sid := fmt.Sprintf("bench-wh-%s-%s", suffix, runID)
		payload := map[string]any{
			"id":         rid,
			"name":       "Bench Rule " + suffix,
			"product_id": pid,
			"enabled":    true,
			"priority":   100,
			"new_sink": map[string]any{
				"id":                sid,
				"name":              "Bench Webhook " + suffix + " " + runID,
				"type":              "webhook",
				"enabled":           true,
				"max_backlog_count": 500000,
				"ttl_seconds":       3600,
				"overflow_policy":   "dead_letter",
				"config": map[string]any{
					"url":             cfg.webhookURL,
					"batch_mode":      true,
					"timeout_seconds": 10,
				},
			},
		}
		code, body, err := client.adminReq(http.MethodPost, "/api/v1/admin/forwarding-rules", payload)
		if err != nil || code != http.StatusOK {
			return "", fmt.Errorf("create forwarding rule %s failed (code=%d err=%v body=%s)", rid, code, err, string(body))
		}
		createdSinks = append(createdSinks, sid)
		createdRoutes = append(createdRoutes, rid)
		sinkIDByMode[modeIdx] = sid
		return sid, nil
	}

	var devicesByMode [4][]benchDevice
	createDevicesForMode := func(modeIdx int, pid, sinkID string, count int) error {
		for i := 0; i < count; i++ {
			did := fmt.Sprintf("bench-dev-%s-m%d-%03d", runID, modeIdx, i)
			code, body, err := client.adminReq(http.MethodPost, "/api/v1/admin/devices", map[string]any{
				"id":         did,
				"product_id": pid,
				"name":       did,
				"protocol":   devProtocol,
				"status":     "active",
			})
			if err != nil || code != http.StatusOK {
				return fmt.Errorf("create device %s failed (code=%d err=%v body=%s)", did, code, err, string(body))
			}
			var resp struct {
				DeviceSecret string `json:"device_secret"`
			}
			if uErr := json.Unmarshal(body, &resp); uErr != nil || resp.DeviceSecret == "" {
				return fmt.Errorf("parse device secret for %s failed: %v (%s)", did, uErr, string(body))
			}
			d := benchDevice{
				ID:        did,
				ProductID: pid,
				Secret:    resp.DeviceSecret,
				Mode:      modeIdx,
				SinkID:    sinkID,
			}
			createdDevices = append(createdDevices, d)
			devicesByMode[modeIdx] = append(devicesByMode[modeIdx], d)
		}
		return nil
	}

	modeSpecs := []struct {
		modeIdx int
		suffix  string
		localPG bool
		hasSink bool
	}{
		{0, "m0", false, false},
		{1, "m1", true, false},
		{2, "m2", false, true},
		{3, "m3", true, true},
	}
	devCounts := allocateDevicesByWeight(cfg.deviceCount, cfg.modeWeights)
	for _, sp := range modeSpecs {
		if cfg.modeWeights[sp.modeIdx] <= 0 {
			continue
		}
		pid, err := createProduct(sp.suffix, sp.localPG)
		if err != nil {
			return err
		}
		var sid string
		if sp.hasSink {
			sid, err = createWebhookRule(sp.modeIdx, pid, sp.suffix)
			if err != nil {
				return err
			}
		}
		if err := createDevicesForMode(sp.modeIdx, pid, sid, devCounts[sp.modeIdx]); err != nil {
			return err
		}
	}
	modeSchedule := buildWeightedModeSchedule(cfg.modeWeights)

	var mqttClients map[string]paho.Client
	var ackTracker *businessAckTracker
	if cfg.protocol == "mqtt" {
		if cfg.businessAck {
			ackTracker = newBusinessAckTracker()
		}
		mqttClients, err = connectMQTTDevices(cfg.mqttURL, cfg.mqttQoS, createdDevices, ackTracker)
		if err != nil {
			return err
		}
		defer disconnectMQTTClients(mqttClients)
	}

	activeSinkIDs := make([]string, 0, 2)
	for m := 0; m < 4; m++ {
		if sinkIDByMode[m] != "" {
			activeSinkIDs = append(activeSinkIDs, sinkIDByMode[m])
		}
	}

	// 2. Warmup phase
	if cfg.warmup > 0 {
		warmStats := runLoadWindow(
			client, cfg, devicesByMode, modeSchedule, mqttClients, nil,
			cfg.warmup, "warm-"+runID,
		)
		if warmStats.firstErr != "" {
			fmt.Fprintf(os.Stderr, "[iot-bench] WARNING: warmup observed error: %s\n", warmStats.firstErr)
		}
		if len(activeSinkIDs) > 0 {
			_, _, _ = waitOutboxDrained(client, activeSinkIDs, 5*time.Second, nil)
		}
	}

	// 3. Baseline overview snapshot
	baseOv, err := client.getOverview(true)
	if err != nil {
		return fmt.Errorf("baseline overview failed: %w", err)
	}
	parity := newInstanceParityTracker(baseOv)
	var baseDeliveredByMode [4]int64
	var baseDeadLetterByMode [4]int64
	for m := 0; m < 4; m++ {
		if sinkIDByMode[m] != "" {
			baseDeliveredByMode[m], baseDeadLetterByMode[m] = sinkCounts(baseOv, sinkIDByMode[m])
		}
	}

	// 4. Sustained load window + 250ms overview sampler
	var maxQDepth atomic.Int64
	var maxOldestNano atomic.Int64
	var maxModeOldestNano [4]atomic.Int64

	sampleOverview := func(ov *overviewResp) {
		if ov == nil {
			return
		}
		parity.observe(ov)
		updateMaxInt64(&maxQDepth, int64(ov.Stats.QueueDepth))
		updateMaxInt64(&maxOldestNano, int64(ov.Stats.OldestPendingAgeSec*1000.0))
		if len(activeSinkIDs) == 1 {
			for m := 0; m < 4; m++ {
				if sinkIDByMode[m] != "" && sinkActiveCount(ov, sinkIDByMode[m]) > 0 {
					updateMaxInt64(&maxModeOldestNano[m], int64(ov.Stats.OldestPendingAgeSec*1000.0))
				}
			}
		} else if len(activeSinkIDs) > 1 {
			for m := 0; m < 4; m++ {
				sid := sinkIDByMode[m]
				if sid == "" || sinkActiveCount(ov, sid) == 0 {
					continue
				}
				if ageSec, aErr := client.oldestPendingAgeForSink(sid); aErr == nil && ageSec > 0 {
					updateMaxInt64(&maxModeOldestNano[m], int64(ageSec*1000.0))
				}
			}
		}
	}

	sampleStop := make(chan struct{})
	var sampleWG sync.WaitGroup
	sampleWG.Add(1)
	go func() {
		defer sampleWG.Done()
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-sampleStop:
				return
			case <-ticker.C:
				if ov, sErr := client.getOverview(true); sErr == nil {
					sampleOverview(ov)
				}
			}
		}
	}()

	measuredStart := time.Now()
	loadStats := runLoadWindow(
		client, cfg, devicesByMode, modeSchedule, mqttClients, ackTracker,
		cfg.duration, "run-"+runID,
	)
	ingestElapsed := time.Since(measuredStart)

	close(sampleStop)
	sampleWG.Wait()

	if ackTracker != nil && cfg.mqttAckTimeout > 0 {
		ackTracker.waitDrained(cfg.mqttAckTimeout)
	}

	endOv, err := client.getOverview(true)
	if err != nil {
		return fmt.Errorf("post-ingest overview failed: %w", err)
	}
	sampleOverview(endOv)

	// Measure actual Mode 1+3 local PG committed rows strictly via primary_db_persisted delta
	// so Mode 0 shadow-only traffic is never conflated with PG write throughput.
	var pgCommittedRows int64
	if endOv.Stats.PrimaryDBPersisted >= baseOv.Stats.PrimaryDBPersisted {
		pgCommittedRows = int64(endOv.Stats.PrimaryDBPersisted - baseOv.Stats.PrimaryDBPersisted)
	}

	// 5. Wait for outbox drain on mode2/mode3/mixed
	outboxDrained := true
	var deliveredRows int64
	var deadLetterRows int64
	var deliveredRate float64
	if len(activeSinkIDs) > 0 {
		drained, finalOv, waitErr := waitOutboxDrained(client, activeSinkIDs, cfg.outboxDrainTimeout, sampleOverview)
		drainElapsed := time.Since(measuredStart)
		outboxDrained = drained && waitErr == nil
		if finalOv != nil {
			endOv = finalOv
		}
		for m := 0; m < 4; m++ {
			sid := sinkIDByMode[m]
			if sid == "" {
				continue
			}
			delNow, dlNow := sinkCounts(endOv, sid)
			delDelta := delNow - baseDeliveredByMode[m]
			if delDelta < 0 {
				delDelta = 0
			}
			dlDelta := dlNow - baseDeadLetterByMode[m]
			if dlDelta < 0 {
				dlDelta = 0
			}
			deliveredRows += delDelta
			deadLetterRows += dlDelta
		}
		if drainElapsed.Seconds() > 0 {
			deliveredRate = float64(deliveredRows) / drainElapsed.Seconds()
		}
	}

	// Compute per-mode breakdown (Mode 0..3)
	var modePGCommitted [4]int64
	if cfg.protocol == "http" {
		modePGCommitted = loadStats.modeCommitted
		if pgCommittedRows == 0 {
			pgCommittedRows = modePGCommitted[1] + modePGCommitted[3]
		}
	} else {
		// In MQTT mode, attribute PG committed rows strictly to Mode 1 and Mode 3
		// based on their accepted row share (exact when only one of Mode 1/3 is active).
		m1Acc := loadStats.modeAccepted[1]
		m3Acc := loadStats.modeAccepted[3]
		totalPGAcc := m1Acc + m3Acc
		if totalPGAcc > 0 && pgCommittedRows > 0 {
			if m1Acc > 0 && m3Acc == 0 {
				modePGCommitted[1] = pgCommittedRows
			} else if m3Acc > 0 && m1Acc == 0 {
				modePGCommitted[3] = pgCommittedRows
			} else {
				m1Share := int64(float64(pgCommittedRows) * (float64(m1Acc) / float64(totalPGAcc)))
				modePGCommitted[1] = m1Share
				modePGCommitted[3] = pgCommittedRows - m1Share
			}
		}
	}

	breakdown := make([]modeBreakdown, 0, 4)
	for m := 0; m < 4; m++ {
		if cfg.mode != "mixed" && cfg.modeWeights[m] <= 0 {
			continue
		}
		var delMode, dlMode int64
		if sid := sinkIDByMode[m]; sid != "" {
			delNow, dlNow := sinkCounts(endOv, sid)
			if delNow >= baseDeliveredByMode[m] {
				delMode = delNow - baseDeliveredByMode[m]
			}
			if dlNow >= baseDeadLetterByMode[m] {
				dlMode = dlNow - baseDeadLetterByMode[m]
			}
		}
		breakdown = append(breakdown, modeBreakdown{
			Mode:                fmt.Sprintf("mode%d", m),
			Weight:              round2(cfg.modeWeights[m]),
			AcceptedRows:        loadStats.modeAccepted[m],
			PGCommittedRows:     modePGCommitted[m],
			OutboxDeliveredRows: delMode,
			DeadLetterRows:      dlMode,
			OldestPendingAgeSec: round2(float64(maxModeOldestNano[m].Load()) / 1000.0),
			ErrorCount:          loadStats.modeErrors[m],
		})
	}

	sort.Float64s(loadStats.rttsMs)
	errPct := 0.0
	if loadStats.totalReqs > 0 {
		errPct = (float64(loadStats.errorCount) / float64(loadStats.totalReqs)) * 100.0
	}
	elapsedSec := ingestElapsed.Seconds()
	if elapsedSec <= 0 {
		elapsedSec = 0.001
	}
	achievedRPS := round2(float64(loadStats.totalReqs) / elapsedSec)
	httpAcceptedRate := round2(float64(loadStats.totalRows) / elapsedSec)
	pgCommittedRate := round2(float64(pgCommittedRows) / elapsedSec)
	outboxDeliveredRate := round2(deliveredRate)

	parityOK, observedIDs, mismatchCount := parity.summary()
	var warnings []string
	if !parityOK {
		warnings = append(warnings, fmt.Sprintf(
			"cluster.instance_id changed %d times across /overview polls (%v); point -admin-url directly at a single replica for exact per-instance primary_db_persisted",
			mismatchCount, observedIDs,
		))
	}
	if loadStats.firstErr != "" {
		warnings = append(warnings, "first worker error: "+loadStats.firstErr)
	}

	var bizAckCount int64
	var bizP50, bizP95, bizP99 float64
	if ackTracker != nil {
		bizAckCount, bizP50, bizP95, bizP99 = ackTracker.stats()
	}

	report := benchReport{
		Mode:                      cfg.mode,
		Protocol:                  cfg.protocol,
		TargetRPS:                 round2(cfg.targetRPS),
		AchievedRPS:               achievedRPS,
		DurationS:                 round2(elapsedSec),
		Concurrency:               cfg.concurrency,
		BatchSize:                 cfg.batchSize,
		DeviceCount:               len(createdDevices),
		TotalReqs:                 loadStats.totalReqs,
		TotalRows:                 loadStats.totalRows,
		ErrorCount:                loadStats.errorCount,
		FirstError:                loadStats.firstErr,
		RawReqsPerSec:             achievedRPS,
		RowsPerSec:                httpAcceptedRate,
		HTTPAcceptedRowsPerSec:    httpAcceptedRate,
		PGCommittedRows:           pgCommittedRows,
		PGCommittedRowsPerSec:     pgCommittedRate,
		ErrorPct:                  round2(errPct),
		ClientP50Ms:               round2(percentile(loadStats.rttsMs, 0.50)),
		ClientP95Ms:               round2(percentile(loadStats.rttsMs, 0.95)),
		ClientP99Ms:               round2(percentile(loadStats.rttsMs, 0.99)),
		ServerQueueWaitP95Ms:      round2(endOv.Stats.QueueWaitLatencyP95Ms),
		ServerQueueWaitP99Ms:      round2(endOv.Stats.QueueWaitLatencyP99Ms),
		ServerPersistP95Ms:        round2(endOv.Stats.PersistLatencyP95Ms),
		ServerPersistP99Ms:        round2(endOv.Stats.PersistLatencyP99Ms),
		ServerE2EP95Ms:            round2(endOv.Stats.EndToEndLatencyP95Ms),
		ServerE2EP99Ms:            round2(endOv.Stats.EndToEndLatencyP99Ms),
		MaxQueueDepth:             int(maxQDepth.Load()),
		MaxOldestPendingAgeSec:    round2(float64(maxOldestNano.Load()) / 1000.0),
		OutboxDeliveredRows:       deliveredRows,
		OutboxDeliveredPerSec:     outboxDeliveredRate,
		OutboxDeliveredRowsPerSec: outboxDeliveredRate,
		OutboxDeadLetterRows:      deadLetterRows,
		OutboxDrained:             outboxDrained,
		BusinessAckEnabled:        cfg.businessAck,
		BusinessAckCount:          bizAckCount,
		BusinessAckP50Ms:          bizP50,
		BusinessAckP95Ms:          bizP95,
		BusinessAckP99Ms:          bizP99,
		InstanceParityOK:          parityOK,
		ObservedInstanceIDs:       observedIDs,
		Warnings:                  warnings,
		ModeBreakdown:             breakdown,
	}
	if cfg.mode == "mixed" {
		report.ModeWeights = cfg.modeWeights
	}

	// Explicitly run cleanup before printing final summary
	cleanupResources()
	cfg.cleanup = false

	printMarkdownSummary(report)
	enc, _ := json.MarshalIndent(report, "", "  ")
	fmt.Println("\n=== IOT-BENCH JSON REPORT ===")
	fmt.Println(string(enc))
	return nil
}

func parseModeWeights(mode, raw string) ([4]float64, error) {
	var weights [4]float64
	switch mode {
	case "mode0":
		weights[0] = 100
		return weights, nil
	case "mode1":
		weights[1] = 100
		return weights, nil
	case "mode2":
		weights[2] = 100
		return weights, nil
	case "mode3":
		weights[3] = 100
		return weights, nil
	}

	parts := strings.Split(strings.TrimSpace(raw), ",")
	if len(parts) != 4 {
		return weights, fmt.Errorf("invalid --mode-weights %q (want 4 comma-separated weights for mode0,mode1,mode2,mode3)", raw)
	}
	sum := 0.0
	for i, p := range parts {
		v, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
		if err != nil || v < 0 {
			return weights, fmt.Errorf("invalid --mode-weights entry %q at index %d (must be >= 0)", p, i)
		}
		weights[i] = v
		sum += v
	}
	if sum <= 0 {
		return weights, fmt.Errorf("invalid --mode-weights %q (sum must be > 0)", raw)
	}
	return weights, nil
}

func allocateDevicesByWeight(totalDevices int, weights [4]float64) [4]int {
	var counts [4]int
	active := 0
	sum := 0.0
	for m := 0; m < 4; m++ {
		if weights[m] > 0 {
			active++
			sum += weights[m]
		}
	}
	if active == 0 {
		return counts
	}
	if totalDevices < active {
		totalDevices = active
	}
	rem := totalDevices
	for m := 0; m < 4; m++ {
		if weights[m] > 0 {
			counts[m] = 1
			rem--
		}
	}
	if rem <= 0 {
		return counts
	}
	var frac [4]float64
	assignedExtra := 0
	for m := 0; m < 4; m++ {
		if weights[m] <= 0 {
			continue
		}
		exact := float64(rem) * (weights[m] / sum)
		extra := int(exact)
		counts[m] += extra
		assignedExtra += extra
		frac[m] = exact - float64(extra)
	}
	leftover := rem - assignedExtra
	for leftover > 0 {
		best := -1
		bestFrac := -1.0
		for m := 0; m < 4; m++ {
			if weights[m] > 0 && frac[m] > bestFrac {
				best = m
				bestFrac = frac[m]
			}
		}
		if best < 0 {
			break
		}
		counts[best]++
		frac[best] = -1
		leftover--
	}
	return counts
}

// buildWeightedModeSchedule produces a deterministic 100-slot (or scaled) schedule
// using smooth weighted round-robin so short runs hit exact mode weights.
func buildWeightedModeSchedule(weights [4]float64) []int {
	sum := 0.0
	for _, w := range weights {
		sum += w
	}
	if sum <= 0 {
		return []int{1}
	}
	const slots = 100
	var target [4]int
	assigned := 0
	for m := 0; m < 4; m++ {
		if weights[m] > 0 {
			n := int((weights[m]/sum)*slots + 0.5)
			if n == 0 {
				n = 1
			}
			target[m] = n
			assigned += n
		}
	}
	if assigned == 0 {
		return []int{1}
	}
	cur := [4]int{}
	out := make([]int, 0, assigned)
	for i := 0; i < assigned; i++ {
		best := -1
		bestVal := -1
		for m := 0; m < 4; m++ {
			if target[m] <= 0 {
				continue
			}
			cur[m] += target[m]
			if best < 0 || cur[m] > bestVal {
				best = m
				bestVal = cur[m]
			}
		}
		if best < 0 {
			break
		}
		cur[best] -= assigned
		out = append(out, best)
	}
	return out
}

func normalizeMQTTURL(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "tcp://127.0.0.1:1883"
	}
	if !strings.Contains(s, "://") {
		return "tcp://" + s
	}
	return s
}

func isTLSBrokerURL(broker string) bool {
	lower := strings.ToLower(strings.TrimSpace(broker))
	return strings.HasPrefix(lower, "ssl://") ||
		strings.HasPrefix(lower, "tls://") ||
		strings.HasPrefix(lower, "tcps://") ||
		strings.HasPrefix(lower, "wss://")
}

func connectMQTTDevices(
	brokerURL string,
	ackQoS int,
	devices []benchDevice,
	ackTracker *businessAckTracker,
) (map[string]paho.Client, error) {
	clients := make(map[string]paho.Client, len(devices))
	cleanupConnected := func() {
		disconnectMQTTClients(clients)
	}
	for _, dev := range devices {
		opts := paho.NewClientOptions().
			AddBroker(brokerURL).
			SetClientID(dev.ID).
			SetUsername(dev.ID).
			SetPassword(dev.Secret).
			SetCleanSession(true).
			SetAutoReconnect(false).
			SetConnectTimeout(5 * time.Second).
			SetKeepAlive(30 * time.Second).
			SetOrderMatters(false)
		if isTLSBrokerURL(brokerURL) {
			opts.SetTLSConfig(&tls.Config{InsecureSkipVerify: true})
		}
		c := paho.NewClient(opts)
		tok := c.Connect()
		if !tok.WaitTimeout(10 * time.Second) {
			cleanupConnected()
			return nil, fmt.Errorf("mqtt connect timeout for device %s on %s", dev.ID, brokerURL)
		}
		if err := tok.Error(); err != nil {
			cleanupConnected()
			return nil, fmt.Errorf("mqtt connect failed for device %s on %s: %w", dev.ID, brokerURL, err)
		}
		clients[dev.ID] = c

		if ackTracker != nil {
			ackTopic := fmt.Sprintf("devices/%s/telemetry/ack", dev.ID)
			subTok := c.Subscribe(ackTopic, byte(ackQoS), func(_ paho.Client, msg paho.Message) {
				ackTracker.handleAckPayload(msg.Payload())
			})
			if !subTok.WaitTimeout(5 * time.Second) {
				cleanupConnected()
				return nil, fmt.Errorf("mqtt subscribe timeout for %s", ackTopic)
			}
			if err := subTok.Error(); err != nil {
				cleanupConnected()
				return nil, fmt.Errorf("mqtt subscribe failed for %s: %w", ackTopic, err)
			}
		}
	}
	return clients, nil
}

func disconnectMQTTClients(clients map[string]paho.Client) {
	for _, c := range clients {
		if c != nil && c.IsConnected() {
			c.Disconnect(200)
		}
	}
}

func runLoadWindow(
	client *apiClient,
	cfg benchConfig,
	devicesByMode [4][]benchDevice,
	modeSchedule []int,
	mqttClients map[string]paho.Client,
	ackTracker *businessAckTracker,
	dur time.Duration,
	prefix string,
) loadWindowStats {
	start := time.Now()
	deadline := start.Add(dur)
	var reqs atomic.Int64
	var rows atomic.Int64
	var errs atomic.Int64
	var slotCounter atomic.Int64
	var modeAccepted [4]atomic.Int64
	var modeCommitted [4]atomic.Int64
	var modeErrors [4]atomic.Int64
	var mu sync.Mutex
	var firstErr string
	rtts := make([]float64, 0, 4096)

	intervalNs := 0.0
	if cfg.targetRPS > 0 {
		intervalNs = float64(time.Second) / cfg.targetRPS
	}

	recordErr := func(modeIdx int, msg string) {
		errs.Add(1)
		modeErrors[modeIdx].Add(1)
		mu.Lock()
		if firstErr == "" {
			firstErr = msg
		}
		mu.Unlock()
	}

	var wg sync.WaitGroup
	for w := 0; w < cfg.concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			localRTTs := make([]float64, 0, 256)
			seq := 0
			schedLen := len(modeSchedule)
			if schedLen == 0 {
				schedLen = 1
			}
			for {
				var slotIdx int64
				if cfg.targetRPS > 0 {
					slotIdx = slotCounter.Add(1) - 1
					targetAt := start.Add(time.Duration(float64(slotIdx) * intervalNs))
					if targetAt.After(deadline) {
						break
					}
					if sleepDur := time.Until(targetAt); sleepDur > 0 {
						time.Sleep(sleepDur)
					}
				} else {
					if !time.Now().Before(deadline) {
						break
					}
					slotIdx = slotCounter.Add(1) - 1
				}

				seq++
				modeIdx := modeSchedule[int(slotIdx%int64(schedLen))]
				devs := devicesByMode[modeIdx]
				if len(devs) == 0 {
					continue
				}
				dev := devs[(workerID+seq)%len(devs)]

				nowMs := time.Now().UnixMilli()
				pktMsgID := fmt.Sprintf("%s-w%d-s%d", prefix, workerID, seq)
				points := make([]map[string]any, cfg.batchSize)
				for k := 0; k < cfg.batchSize; k++ {
					ptMsgID := pktMsgID
					if cfg.protocol == "http" {
						ptMsgID = fmt.Sprintf("%s-k%d", pktMsgID, k)
					}
					points[k] = map[string]any{
						"msg_id":   ptMsgID,
						"ts":       nowMs + int64(k),
						"temp":     24.5 + float64(k%10)*0.1,
						"humidity": 52.0 + float64(k%5)*0.2,
						"voltage":  220.0 + float64(k%3)*0.1,
					}
				}

				if cfg.protocol == "mqtt" {
					var payloadBytes []byte
					if cfg.batchSize == 1 {
						payloadBytes, _ = json.Marshal(points[0])
					} else {
						payloadBytes, _ = json.Marshal(map[string]any{
							"device_id": dev.ID,
							"msg_id":    pktMsgID,
							"points":    points,
						})
					}
					mc := mqttClients[dev.ID]
					if mc == nil {
						reqs.Add(1)
						recordErr(modeIdx, fmt.Sprintf("missing mqtt client for %s", dev.ID))
						continue
					}
					topic := fmt.Sprintf("devices/%s/telemetry", dev.ID)
					t0 := time.Now()
					if ackTracker != nil {
						ackTracker.recordSent(pktMsgID, t0)
					}
					tok := mc.Publish(topic, byte(cfg.mqttQoS), false, payloadBytes)
					var pubErr error
					if !tok.WaitTimeout(10 * time.Second) {
						pubErr = fmt.Errorf("mqtt publish timeout on %s", topic)
					} else {
						pubErr = tok.Error()
					}
					rtt := float64(time.Since(t0).Microseconds()) / 1000.0
					localRTTs = append(localRTTs, rtt)
					reqs.Add(1)
					if pubErr != nil {
						recordErr(modeIdx, fmt.Sprintf("mqtt publish err=%v", pubErr))
					} else {
						rows.Add(int64(cfg.batchSize))
						modeAccepted[modeIdx].Add(int64(cfg.batchSize))
					}
					continue
				}

				payloadBytes, _ := json.Marshal(map[string]any{
					"device_id": dev.ID,
					"points":    points,
				})
				t0 := time.Now()
				code, respBody, err := client.ingestReq(dev.Secret, payloadBytes)
				rtt := float64(time.Since(t0).Microseconds()) / 1000.0
				localRTTs = append(localRTTs, rtt)
				reqs.Add(1)
				if err != nil || code != http.StatusOK {
					recordErr(modeIdx, fmt.Sprintf("code=%d err=%v body=%s", code, err, string(respBody)))
				} else {
					rows.Add(int64(cfg.batchSize))
					modeAccepted[modeIdx].Add(int64(cfg.batchSize))
					var parsed httpIngestResp
					if uErr := json.Unmarshal(respBody, &parsed); uErr == nil {
						if parsed.Persisted > 0 {
							modeCommitted[modeIdx].Add(int64(parsed.Persisted))
						}
					}
				}
			}
			mu.Lock()
			rtts = append(rtts, localRTTs...)
			mu.Unlock()
		}(w)
	}
	wg.Wait()

	out := loadWindowStats{
		totalReqs:  reqs.Load(),
		totalRows:  rows.Load(),
		errorCount: errs.Load(),
		firstErr:   firstErr,
		rttsMs:     rtts,
	}
	for m := 0; m < 4; m++ {
		out.modeAccepted[m] = modeAccepted[m].Load()
		out.modeCommitted[m] = modeCommitted[m].Load()
		out.modeErrors[m] = modeErrors[m].Load()
	}
	return out
}

func waitOutboxDrained(
	client *apiClient,
	sinkIDs []string,
	timeout time.Duration,
	onSample func(*overviewResp),
) (bool, *overviewResp, error) {
	deadline := time.Now().Add(timeout)
	var lastOv *overviewResp
	for {
		ov, err := client.getOverview(true)
		if err == nil {
			lastOv = ov
			if onSample != nil {
				onSample(ov)
			}
			var active int64
			for _, sid := range sinkIDs {
				active += sinkActiveCount(ov, sid)
			}
			if active == 0 {
				return true, ov, nil
			}
		}
		if time.Now().After(deadline) {
			return false, lastOv, err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func sinkActiveCount(ov *overviewResp, sinkID string) int64 {
	if ov == nil {
		return 0
	}
	if sinkID == "" {
		return ov.Stats.OutboxPending + ov.Stats.OutboxProcessing + ov.Stats.OutboxRetrying
	}
	for _, s := range ov.SinkStats {
		if s.SinkID == sinkID {
			return s.Pending + s.Processing + s.Retrying
		}
	}
	return 0
}

func sinkCounts(ov *overviewResp, sinkID string) (delivered int64, deadLetter int64) {
	if ov == nil || sinkID == "" {
		return 0, 0
	}
	for _, s := range ov.SinkStats {
		if s.SinkID == sinkID {
			return s.Delivered, s.DeadLetter
		}
	}
	return 0, 0
}

func (c *apiClient) oldestPendingAgeForSink(sinkID string) (float64, error) {
	var maxAge float64
	for _, st := range []string{"pending", "retrying"} {
		path := fmt.Sprintf("/api/v1/admin/outbox?sink_id=%s&status=%s&limit=200", sinkID, st)
		code, body, err := c.adminReq(http.MethodGet, path, nil)
		if err != nil || code != http.StatusOK {
			continue
		}
		var parsed outboxListResp
		if err := json.Unmarshal(body, &parsed); err != nil {
			continue
		}
		now := time.Now()
		for _, it := range parsed.Items {
			if it.CreatedAt.IsZero() {
				continue
			}
			age := now.Sub(it.CreatedAt).Seconds()
			if age > maxAge {
				maxAge = age
			}
		}
	}
	return maxAge, nil
}

func (c *apiClient) adminReq(method, path string, body any) (int, []byte, error) {
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, c.adminURL+path, r)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.adminToken)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	respBytes, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, respBytes, nil
}

func (c *apiClient) ingestReq(deviceSecret string, body []byte) (int, []byte, error) {
	req, err := http.NewRequest(http.MethodPost, c.httpURL+"/api/v1/ingest", bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Device-Secret", deviceSecret)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	respBytes, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, respBytes, nil
}

func (c *apiClient) getOverview(fresh bool) (*overviewResp, error) {
	path := "/api/v1/admin/overview"
	if fresh {
		path += "?fresh=1"
	}
	code, body, err := c.adminReq(http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("overview status %d: %s", code, string(body))
	}
	var ov overviewResp
	if err := json.Unmarshal(body, &ov); err != nil {
		return nil, err
	}
	return &ov, nil
}

func printMarkdownSummary(r benchReport) {
	fmt.Println("| Mode | Proto | TargetRPS | Req/s | Accept/s | PGCommit/s | OutboxDeliv/s | Err% | Client P50/P95/P99(ms) | QueueWait P95/P99(ms) | Persist P95/P99(ms) | E2E P95/P99(ms) | MaxQDepth | MaxOldestAge(s) |")
	fmt.Println("| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
	fmt.Printf(
		"| %s | %s | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f / %.2f / %.2f | %.2f / %.2f | %.2f / %.2f | %.2f / %.2f | %d | %.2f |\n",
		r.Mode,
		r.Protocol,
		r.TargetRPS,
		r.RawReqsPerSec,
		r.HTTPAcceptedRowsPerSec,
		r.PGCommittedRowsPerSec,
		r.OutboxDeliveredRowsPerSec,
		r.ErrorPct,
		r.ClientP50Ms, r.ClientP95Ms, r.ClientP99Ms,
		r.ServerQueueWaitP95Ms, r.ServerQueueWaitP99Ms,
		r.ServerPersistP95Ms, r.ServerPersistP99Ms,
		r.ServerE2EP95Ms, r.ServerE2EP99Ms,
		r.MaxQueueDepth,
		r.MaxOldestPendingAgeSec,
	)
	if len(r.ModeBreakdown) > 0 {
		fmt.Println("\n| Mode | Weight | Accepted | PGCommitted | OutboxDelivered | DeadLetter | OldestPendingAge(s) | Errors |")
		fmt.Println("| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
		for _, mb := range r.ModeBreakdown {
			fmt.Printf(
				"| %s | %.2f | %d | %d | %d | %d | %.2f | %d |\n",
				mb.Mode,
				mb.Weight,
				mb.AcceptedRows,
				mb.PGCommittedRows,
				mb.OutboxDeliveredRows,
				mb.DeadLetterRows,
				mb.OldestPendingAgeSec,
				mb.ErrorCount,
			)
		}
	}
	if r.BusinessAckEnabled {
		fmt.Printf(
			"\nBusiness ACK: count=%d P50=%.2fms P95=%.2fms P99=%.2fms\n",
			r.BusinessAckCount, r.BusinessAckP50Ms, r.BusinessAckP95Ms, r.BusinessAckP99Ms,
		)
	}
	if r.FirstError != "" {
		fmt.Printf("\nFirst Error: %s\n", r.FirstError)
	}
	for _, w := range r.Warnings {
		fmt.Printf("WARNING: %s\n", w)
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func updateMaxInt64(target *atomic.Int64, val int64) {
	for {
		cur := target.Load()
		if val <= cur {
			return
		}
		if target.CompareAndSwap(cur, val) {
			return
		}
	}
}

func round2(v float64) float64 {
	if v >= 0 {
		return float64(int64(v*100+0.5)) / 100.0
	}
	return float64(int64(v*100-0.5)) / 100.0
}
