package sink

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/plain"
	"github.com/segmentio/kafka-go/sasl/scram"

	"iot-hub/internal/model"
)

// KafkaConfig configures KafkaSink.
type KafkaConfig struct {
	Brokers        []string `json:"-"`
	Topic          string   `json:"topic"`
	SASLMechanism  string   `json:"sasl_mechanism"` // none | plain | scram-sha256 | scram-sha512
	Username       string   `json:"username"`
	Password       string   `json:"password"`
	TLSEnabled     bool     `json:"tls_enabled"`
	TimeoutSeconds int      `json:"timeout_seconds"`
}

// KafkaSink publishes telemetry events to Apache Kafka using github.com/segmentio/kafka-go.
type KafkaSink struct {
	id       string
	sinkType string
	cfg      KafkaConfig
	dialer   *kafka.Dialer
	writer   *kafka.Writer
}

// NewKafkaSink constructs a KafkaSink from raw JSON configuration.
func NewKafkaSink(id, sinkType string, rawCfg map[string]any) (*KafkaSink, error) {
	cfg, err := decodeConfig[KafkaConfig](rawCfg)
	if err != nil {
		return nil, fmt.Errorf("kafka config decode: %w", err)
	}
	cfg.Brokers = parseBrokers(rawCfg["brokers"])
	if len(cfg.Brokers) == 0 {
		return nil, fmt.Errorf("kafka brokers is required")
	}
	cfg.Topic = strings.TrimSpace(cfg.Topic)
	if cfg.Topic == "" {
		cfg.Topic = "iot.{table}"
	}
	cfg.SASLMechanism = strings.ToLower(strings.TrimSpace(cfg.SASLMechanism))
	if cfg.SASLMechanism == "" {
		cfg.SASLMechanism = "none"
	}
	if cfg.TimeoutSeconds <= 0 {
		cfg.TimeoutSeconds = 10
	}

	mech, err := buildKafkaSASL(cfg.SASLMechanism, cfg.Username, cfg.Password)
	if err != nil {
		return nil, err
	}

	var tlsCfg *tls.Config
	if cfg.TLSEnabled {
		tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}

	timeout := time.Duration(cfg.TimeoutSeconds) * time.Second
	dialFn := safeDialContext(timeout)
	dialer := &kafka.Dialer{
		Timeout:       timeout,
		DualStack:     true,
		DialFunc:      dialFn,
		TLS:           tlsCfg,
		SASLMechanism: mech,
	}
	transport := &kafka.Transport{
		Dial: dialFn,
		TLS:  tlsCfg,
		SASL: mech,
	}
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(cfg.Brokers...),
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireOne,
		AllowAutoTopicCreation: true,
		Transport:              transport,
		BatchTimeout:           10 * time.Millisecond,
		WriteTimeout:           timeout,
		ReadTimeout:            timeout,
	}

	if sinkType == "" {
		sinkType = "kafka"
	}
	return &KafkaSink{
		id:       id,
		sinkType: sinkType,
		cfg:      cfg,
		dialer:   dialer,
		writer:   writer,
	}, nil
}

func (s *KafkaSink) ID() string   { return s.id }
func (s *KafkaSink) Type() string { return s.sinkType }

// Ping dials the configured Kafka brokers and calls conn.Brokers() to verify connectivity and auth.
func (s *KafkaSink) Ping(ctx context.Context) error {
	cctx, cancel := withDefaultTimeout(ctx, time.Duration(s.cfg.TimeoutSeconds)*time.Second)
	defer cancel()

	var lastErr error
	for _, addr := range s.cfg.Brokers {
		conn, err := s.dialer.DialContext(cctx, "tcp", addr)
		if err != nil {
			lastErr = err
			continue
		}
		brokers, bErr := conn.Brokers()
		_ = conn.Close()
		if bErr != nil {
			lastErr = bErr
			continue
		}
		if len(brokers) == 0 {
			lastErr = fmt.Errorf("kafka broker %s returned empty broker list", addr)
			continue
		}
		return nil
	}
	return fmt.Errorf("kafka ping failed: %w", lastErr)
}

// Close closes the underlying kafka.Writer.
func (s *KafkaSink) Close() error {
	if s.writer != nil {
		return s.writer.Close()
	}
	return nil
}

// WriteBatch writes standardized JSON messages to Kafka with per-event topic rendering and headers.
func (s *KafkaSink) WriteBatch(ctx context.Context, events []model.TelemetryEvent) error {
	if len(events) == 0 {
		return nil
	}
	cctx, cancel := withDefaultTimeout(ctx, time.Duration(s.cfg.TimeoutSeconds)*time.Second)
	defer cancel()

	msgs := make([]kafka.Message, 0, len(events))
	for _, ev := range events {
		payload, err := json.Marshal(ev)
		if err != nil {
			return fmt.Errorf("kafka marshal event: %w", err)
		}
		topic := renderSinkTemplate(s.cfg.Topic, ev)
		table := eventTableName(ev)
		ts := ev.DeviceTS
		if ts.IsZero() {
			ts = ev.RecvTS
		}
		if ts.IsZero() {
			ts = time.Now().UTC()
		}
		msgs = append(msgs, kafka.Message{
			Topic: topic,
			Key:   []byte(ev.DeviceID),
			Value: payload,
			Time:  ts,
			Headers: []kafka.Header{
				{Key: "dedup_key", Value: []byte(ev.DedupKey)},
				{Key: "table", Value: []byte(table)},
				{Key: "protocol", Value: []byte(ev.Protocol)},
				{Key: "device_id", Value: []byte(ev.DeviceID)},
			},
		})
	}
	return s.writer.WriteMessages(cctx, msgs...)
}

func parseBrokers(raw any) []string {
	var out []string
	switch v := raw.(type) {
	case string:
		for _, part := range strings.Split(v, ",") {
			if t := strings.TrimSpace(part); t != "" {
				out = append(out, t)
			}
		}
	case []string:
		for _, part := range v {
			if t := strings.TrimSpace(part); t != "" {
				out = append(out, t)
			}
		}
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok {
				if t := strings.TrimSpace(s); t != "" {
					out = append(out, t)
				}
			}
		}
	}
	return out
}

func buildKafkaSASL(mechanism, username, password string) (sasl.Mechanism, error) {
	switch strings.ToLower(strings.ReplaceAll(strings.TrimSpace(mechanism), "_", "-")) {
	case "", "none":
		return nil, nil
	case "plain":
		if username == "" {
			return nil, fmt.Errorf("kafka sasl plain requires username")
		}
		return plain.Mechanism{Username: username, Password: password}, nil
	case "scram-sha256", "scram-sha-256":
		if username == "" {
			return nil, fmt.Errorf("kafka scram-sha256 requires username")
		}
		return scram.Mechanism(scram.SHA256, username, password)
	case "scram-sha512", "scram-sha-512":
		if username == "" {
			return nil, fmt.Errorf("kafka scram-sha512 requires username")
		}
		return scram.Mechanism(scram.SHA512, username, password)
	default:
		return nil, fmt.Errorf("unsupported kafka sasl_mechanism %q", mechanism)
	}
}

func eventTableName(ev model.TelemetryEvent) string {
	if ev.TableName != "" {
		return ev.TableName
	}
	if ev.ProductID != "" {
		return ev.ProductID
	}
	return "device_telemetry"
}

func renderSinkTemplate(tmpl string, ev model.TelemetryEvent) string {
	table := eventTableName(ev)
	product := ev.ProductID
	if product == "" {
		product = table
	}
	device := ev.DeviceID
	if device == "" {
		device = "unknown"
	}
	proto := ev.Protocol
	if proto == "" {
		proto = "unknown"
	}
	return strings.NewReplacer(
		"{table}", table,
		"{table_name}", table,
		"{product_id}", product,
		"{device_id}", device,
		"{protocol}", proto,
	).Replace(tmpl)
}
