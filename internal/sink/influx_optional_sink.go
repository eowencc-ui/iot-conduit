package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"iot-hub/internal/model"
)

// InfluxOptionalConfig configures the optional InfluxDB 2.7 HTTP Line Protocol sink.
type InfluxOptionalConfig struct {
	URL            string `json:"url"`
	Org            string `json:"org"`
	Bucket         string `json:"bucket"`
	Token          string `json:"token"`
	Measurement    string `json:"measurement,omitempty"`
	TimeoutSeconds int    `json:"timeout_seconds,omitempty"`
}

// InfluxOptionalSink writes telemetry batches to InfluxDB 2.7 via its HTTP Line Protocol API.
type InfluxOptionalSink struct {
	id       string
	sinkType string
	cfg      InfluxOptionalConfig
	baseURL  string
	writeURL string
	client   *http.Client
}

// NewInfluxOptionalSink constructs an InfluxOptionalSink from raw JSON configuration.
func NewInfluxOptionalSink(id, sinkType string, rawCfg map[string]any) (*InfluxOptionalSink, error) {
	cfg, err := decodeConfig[InfluxOptionalConfig](rawCfg)
	if err != nil {
		return nil, fmt.Errorf("influx_optional config decode: %w", err)
	}
	cfg.URL = strings.TrimRight(strings.TrimSpace(cfg.URL), "/")
	if cfg.URL == "" {
		return nil, fmt.Errorf("influx_optional url is required")
	}
	if cfg.Org == "" {
		return nil, fmt.Errorf("influx_optional org is required")
	}
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("influx_optional bucket is required")
	}
	if cfg.TimeoutSeconds <= 0 {
		cfg.TimeoutSeconds = 10
	}
	if sinkType == "" {
		sinkType = "influx_optional"
	}

	writeURL := fmt.Sprintf("%s/api/v2/write?org=%s&bucket=%s&precision=ns",
		cfg.URL,
		url.QueryEscape(cfg.Org),
		url.QueryEscape(cfg.Bucket),
	)

	return &InfluxOptionalSink{
		id:       id,
		sinkType: sinkType,
		cfg:      cfg,
		baseURL:  cfg.URL,
		writeURL: writeURL,
		client:   NewSafeHTTPClient(time.Duration(cfg.TimeoutSeconds)*time.Second, allowLoopbackFromEnv()),
	}, nil
}

func (s *InfluxOptionalSink) ID() string   { return s.id }
func (s *InfluxOptionalSink) Type() string { return s.sinkType }

// Ping checks InfluxDB 2.7 availability via GET /health.
func (s *InfluxOptionalSink) Ping(ctx context.Context) error {
	cctx, cancel := withDefaultTimeout(ctx, 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(cctx, http.MethodGet, s.baseURL+"/health", nil)
	if err != nil {
		return err
	}
	if s.cfg.Token != "" {
		req.Header.Set("Authorization", "Token "+s.cfg.Token)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("influx ping: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("influx health HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

// Close releases idle HTTP connections.
func (s *InfluxOptionalSink) Close() error {
	if s.client != nil {
		s.client.CloseIdleConnections()
	}
	return nil
}

// WriteBatch serializes events into InfluxDB Line Protocol and posts to /api/v2/write.
func (s *InfluxOptionalSink) WriteBatch(ctx context.Context, events []model.TelemetryEvent) error {
	if len(events) == 0 {
		return nil
	}

	var buf bytes.Buffer
	for _, ev := range events {
		line, ok := s.formatLine(ev)
		if !ok {
			continue
		}
		buf.WriteString(line)
		buf.WriteByte('\n')
	}
	if buf.Len() == 0 {
		return nil
	}

	cctx, cancel := withDefaultTimeout(ctx, 15*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(cctx, http.MethodPost, s.writeURL, &buf)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	if s.cfg.Token != "" {
		req.Header.Set("Authorization", "Token "+s.cfg.Token)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("influx write: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("influx write HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func (s *InfluxOptionalSink) formatLine(ev model.TelemetryEvent) (string, bool) {
	measurement := s.cfg.Measurement
	if measurement == "" {
		measurement = ev.TableName
	}
	if measurement == "" {
		measurement = ev.ProductID
	}
	if measurement == "" {
		measurement = "device_telemetry"
	}

	var sb strings.Builder
	sb.WriteString(escapeInfluxMeasurement(measurement))

	// Tags (sorted keys for canonical line protocol)
	if ev.DeviceID != "" {
		sb.WriteString(",device_id=")
		sb.WriteString(escapeInfluxTagValue(ev.DeviceID))
	}
	if ev.ProductID != "" {
		sb.WriteString(",product_id=")
		sb.WriteString(escapeInfluxTagValue(ev.ProductID))
	}
	if ev.Protocol != "" {
		sb.WriteString(",protocol=")
		sb.WriteString(escapeInfluxTagValue(ev.Protocol))
	}

	// Fields
	keys := make([]string, 0, len(ev.Fields))
	for k := range ev.Fields {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	fieldCount := 0
	sb.WriteByte(' ')
	writeField := func(k string, encoded string) {
		if fieldCount > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(escapeInfluxFieldKey(k))
		sb.WriteByte('=')
		sb.WriteString(encoded)
		fieldCount++
	}

	for _, k := range keys {
		if encoded, ok := encodeInfluxFieldValue(ev.Fields[k]); ok {
			writeField(k, encoded)
		}
	}
	if ev.RawHex != "" {
		if _, exists := ev.Fields["raw_hex"]; !exists {
			writeField("raw_hex", encodeInfluxString(ev.RawHex))
		}
	}
	if fieldCount == 0 {
		writeField("_present", "1i")
	}

	ts := ev.DeviceTS
	if ts.IsZero() {
		ts = ev.RecvTS
	}
	if ts.IsZero() {
		ts = time.Now()
	}
	sb.WriteByte(' ')
	sb.WriteString(strconv.FormatInt(ts.UnixNano(), 10))
	return sb.String(), true
}

func encodeInfluxFieldValue(v any) (string, bool) {
	switch val := v.(type) {
	case nil:
		return "", false
	case bool:
		if val {
			return "true", true
		}
		return "false", true
	case int:
		return strconv.Itoa(val) + "i", true
	case int8:
		return strconv.FormatInt(int64(val), 10) + "i", true
	case int16:
		return strconv.FormatInt(int64(val), 10) + "i", true
	case int32:
		return strconv.FormatInt(int64(val), 10) + "i", true
	case int64:
		return strconv.FormatInt(val, 10) + "i", true
	case uint:
		return strconv.FormatUint(uint64(val), 10) + "u", true
	case uint8:
		return strconv.FormatUint(uint64(val), 10) + "u", true
	case uint16:
		return strconv.FormatUint(uint64(val), 10) + "u", true
	case uint32:
		return strconv.FormatUint(uint64(val), 10) + "u", true
	case uint64:
		return strconv.FormatUint(val, 10) + "u", true
	case float32:
		f := float64(val)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "", false
		}
		return strconv.FormatFloat(f, 'g', -1, 32), true
	case float64:
		if math.IsNaN(val) || math.IsInf(val, 0) {
			return "", false
		}
		return strconv.FormatFloat(val, 'g', -1, 64), true
	case json.Number:
		if i, err := val.Int64(); err == nil {
			return strconv.FormatInt(i, 10) + "i", true
		}
		if f, err := val.Float64(); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return strconv.FormatFloat(f, 'g', -1, 64), true
		}
		return encodeInfluxString(val.String()), true
	case string:
		return encodeInfluxString(val), true
	default:
		b, err := json.Marshal(val)
		if err != nil {
			return encodeInfluxString(fmt.Sprintf("%v", val)), true
		}
		return encodeInfluxString(string(b)), true
	}
}

func encodeInfluxString(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	return `"` + s + `"`
}

var (
	influxMeasurementReplacer = strings.NewReplacer(
		`\`, `\\`,
		"\n", `\n`,
		"\r", `\r`,
		`,`, `\,`,
		` `, `\ `,
	)
	influxTagFieldReplacer = strings.NewReplacer(
		`\`, `\\`,
		"\n", `\n`,
		"\r", `\r`,
		`,`, `\,`,
		`=`, `\=`,
		` `, `\ `,
	)
)

func escapeInfluxMeasurement(s string) string {
	return influxMeasurementReplacer.Replace(s)
}

func escapeInfluxTagValue(s string) string {
	return influxTagFieldReplacer.Replace(s)
}

func escapeInfluxFieldKey(s string) string {
	return influxTagFieldReplacer.Replace(s)
}
