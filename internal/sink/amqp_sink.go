package sink

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"iot-hub/internal/model"
)

// AMQPConfig configures AMQPSink for AMQP 0-9-1 / RabbitMQ.
type AMQPConfig struct {
	URL             string `json:"url"`
	Host            string `json:"host"`
	Port            int    `json:"port"`
	VHost           string `json:"vhost"`
	Username        string `json:"username"`
	Password        string `json:"password"`
	TLSEnabled      bool   `json:"tls_enabled"`
	Exchange        string `json:"exchange"`
	ExchangeType    string `json:"exchange_type"` // topic | direct | fanout
	RoutingKey      string `json:"routing_key"`
	DeclareExchange *bool  `json:"declare_exchange"`
	TimeoutSeconds  int    `json:"timeout_seconds"`
}

const (
	amqpConfirmBufferSize  = 512
	amqpConfirmMaxInFlight = 256
	amqpChannelPoolSize    = 4
)

type amqpPublishChannel interface {
	PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error
	Close() error
	IsClosed() bool
}

type amqpPooledChannel struct {
	ch        amqpPublishChannel
	confirmCh <-chan amqp.Confirmation
	gen       uint64
}

// AMQPSink publishes telemetry JSON messages to an AMQP 0-9-1 / RabbitMQ exchange.
type AMQPSink struct {
	id              string
	sinkType        string
	cfg             AMQPConfig
	dialURL         string
	useTLS          bool
	declareExchange bool

	mu               sync.Mutex
	dialMu           sync.Mutex
	conn             *amqp.Connection
	sem              chan struct{}
	idle             []*amqpPooledChannel
	inUse            map[*amqpPooledChannel]struct{}
	gen              uint64
	exchangeDeclared bool
	dialChannelFn    func() (amqpPublishChannel, <-chan amqp.Confirmation, error)
}

// NewAMQPSink constructs an AMQPSink from raw JSON configuration.
func NewAMQPSink(id, sinkType string, rawCfg map[string]any) (*AMQPSink, error) {
	cfg, err := decodeConfig[AMQPConfig](rawCfg)
	if err != nil {
		return nil, fmt.Errorf("amqp config decode: %w", err)
	}
	cfg.URL = strings.TrimSpace(cfg.URL)
	cfg.Host = strings.TrimSpace(cfg.Host)
	if cfg.Port <= 0 {
		cfg.Port = 5672
	}
	if cfg.VHost == "" {
		cfg.VHost = "/"
	}
	if cfg.Exchange == "" {
		cfg.Exchange = "iot.telemetry"
	}
	cfg.ExchangeType = strings.ToLower(strings.TrimSpace(cfg.ExchangeType))
	if cfg.ExchangeType == "" {
		cfg.ExchangeType = "topic"
	}
	switch cfg.ExchangeType {
	case "topic", "direct", "fanout":
	default:
		return nil, fmt.Errorf("invalid amqp exchange_type %q (want topic, direct, or fanout)", cfg.ExchangeType)
	}
	if strings.TrimSpace(cfg.RoutingKey) == "" {
		cfg.RoutingKey = "iot.{table}.{device_id}"
	}
	declare := true
	if cfg.DeclareExchange != nil {
		declare = *cfg.DeclareExchange
	}
	if cfg.TimeoutSeconds <= 0 {
		cfg.TimeoutSeconds = 10
	}

	dialURL := cfg.URL
	useTLS := cfg.TLSEnabled
	if dialURL == "" {
		if cfg.Host == "" {
			return nil, fmt.Errorf("amqp url or host is required")
		}
		scheme := "amqp"
		if useTLS {
			scheme = "amqps"
		}
		u := &url.URL{
			Scheme: scheme,
			Host:   net.JoinHostPort(strings.Trim(cfg.Host, "[]"), strconv.Itoa(cfg.Port)),
			Path:   "/" + strings.TrimPrefix(cfg.VHost, "/"),
		}
		if cfg.Username != "" {
			u.User = url.UserPassword(cfg.Username, cfg.Password)
		}
		dialURL = u.String()
	} else if strings.HasPrefix(strings.ToLower(dialURL), "amqps://") {
		useTLS = true
	}

	if sinkType == "" {
		sinkType = "amqp"
	}
	return &AMQPSink{
		id:              id,
		sinkType:        sinkType,
		cfg:             cfg,
		dialURL:         dialURL,
		useTLS:          useTLS,
		declareExchange: declare,
		sem:             make(chan struct{}, amqpChannelPoolSize),
		inUse:           make(map[*amqpPooledChannel]struct{}),
	}, nil
}

func (s *AMQPSink) ID() string            { return s.id }
func (s *AMQPSink) Type() string          { return s.sinkType }
func (s *AMQPSink) Timeout() time.Duration { return time.Duration(s.cfg.TimeoutSeconds) * time.Second }

func (s *AMQPSink) ensurePoolStateLocked() {
	if s.sem == nil {
		s.sem = make(chan struct{}, amqpChannelPoolSize)
	}
	if s.inUse == nil {
		s.inUse = make(map[*amqpPooledChannel]struct{})
	}
}

func (s *AMQPSink) getSem() chan struct{} {
	s.mu.Lock()
	s.ensurePoolStateLocked()
	sem := s.sem
	s.mu.Unlock()
	return sem
}

func (s *AMQPSink) dialConfig(timeout time.Duration) (*amqp.Connection, error) {
	var tlsCfg *tls.Config
	if s.useTLS {
		tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	return amqp.DialConfig(s.dialURL, amqp.Config{
		TLSClientConfig: tlsCfg,
		Dial:            NewSafeDialer(timeout, allowLoopbackFromEnv()).Dial,
	})
}

func (s *AMQPSink) acquireChannel(ctx context.Context) (*amqpPooledChannel, error) {
	sem := s.getSem()
	select {
	case sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	pc, err := s.popOrOpenChannel(ctx)
	if err != nil {
		<-sem
		return nil, err
	}
	return pc, nil
}

func (s *AMQPSink) popOrOpenChannel(ctx context.Context) (*amqpPooledChannel, error) {
	var stale []amqpPublishChannel

	s.mu.Lock()
	s.ensurePoolStateLocked()
	for len(s.idle) > 0 {
		last := len(s.idle) - 1
		pc := s.idle[last]
		s.idle = s.idle[:last]
		if pc != nil && pc.ch != nil && !pc.ch.IsClosed() && pc.confirmCh != nil && pc.gen == s.gen &&
			(s.dialChannelFn != nil || (s.conn != nil && !s.conn.IsClosed())) {
			s.inUse[pc] = struct{}{}
			s.mu.Unlock()
			for _, sc := range stale {
				_ = sc.Close()
			}
			return pc, nil
		}
		if pc != nil && pc.ch != nil {
			stale = append(stale, pc.ch)
		}
	}
	dialFn := s.dialChannelFn
	s.mu.Unlock()

	for _, sc := range stale {
		_ = sc.Close()
	}

	if dialFn != nil {
		ch, confirmCh, err := dialFn()
		if err != nil {
			return nil, err
		}
		s.mu.Lock()
		s.ensurePoolStateLocked()
		pc := &amqpPooledChannel{ch: ch, confirmCh: confirmCh, gen: s.gen}
		s.inUse[pc] = struct{}{}
		s.mu.Unlock()
		return pc, nil
	}

	s.dialMu.Lock()
	defer s.dialMu.Unlock()

	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		conn := s.conn
		gen := s.gen
		declared := s.exchangeDeclared
		needDial := conn == nil || conn.IsClosed()
		s.mu.Unlock()

		if needDial {
			if conn != nil {
				_ = conn.Close()
			}
			timeout := time.Duration(s.cfg.TimeoutSeconds) * time.Second
			if dl, ok := ctx.Deadline(); ok {
				if rem := time.Until(dl); rem > 0 && rem < timeout {
					timeout = rem
				}
			}
			newConn, err := s.dialConfig(timeout)
			if err != nil {
				return nil, fmt.Errorf("amqp dial: %w", err)
			}
			s.mu.Lock()
			s.conn = newConn
			s.gen++
			s.exchangeDeclared = false
			conn = newConn
			gen = s.gen
			declared = false
			s.mu.Unlock()
		}

		ch, err := conn.Channel()
		if err != nil {
			_ = conn.Close()
			s.mu.Lock()
			if s.conn == conn {
				s.conn = nil
				s.gen++
				s.exchangeDeclared = false
			}
			s.mu.Unlock()
			if attempt == 0 && !needDial {
				continue
			}
			return nil, fmt.Errorf("amqp open channel: %w", err)
		}
		if err := ch.Confirm(false); err != nil {
			_ = ch.Close()
			return nil, fmt.Errorf("amqp enable publisher confirm: %w", err)
		}
		confirmCh := ch.NotifyPublish(make(chan amqp.Confirmation, amqpConfirmBufferSize))
		if s.declareExchange && !declared {
			if err := ch.ExchangeDeclare(s.cfg.Exchange, s.cfg.ExchangeType, true, false, false, false, nil); err != nil {
				_ = ch.Close()
				return nil, fmt.Errorf("amqp declare exchange %s: %w", s.cfg.Exchange, err)
			}
			s.mu.Lock()
			if s.conn == conn {
				s.exchangeDeclared = true
			}
			s.mu.Unlock()
		}

		s.mu.Lock()
		s.ensurePoolStateLocked()
		if s.conn != conn || s.gen != gen {
			s.mu.Unlock()
			_ = ch.Close()
			return nil, fmt.Errorf("amqp connection closed during channel open")
		}
		pc := &amqpPooledChannel{ch: ch, confirmCh: confirmCh, gen: gen}
		s.inUse[pc] = struct{}{}
		s.mu.Unlock()
		return pc, nil
	}
	return nil, fmt.Errorf("amqp open channel failed after reconnect")
}

func (s *AMQPSink) releaseChannel(pc *amqpPooledChannel, healthy bool) {
	if pc == nil {
		return
	}
	var sem chan struct{}
	var closeCh amqpPublishChannel

	s.mu.Lock()
	s.ensurePoolStateLocked()
	sem = s.sem
	delete(s.inUse, pc)
	canReuse := healthy &&
		pc.ch != nil &&
		!pc.ch.IsClosed() &&
		pc.confirmCh != nil &&
		pc.gen == s.gen &&
		len(s.idle) < amqpChannelPoolSize &&
		(s.dialChannelFn != nil || (s.conn != nil && !s.conn.IsClosed()))
	if canReuse {
		s.idle = append(s.idle, pc)
	} else {
		closeCh = pc.ch
		if !healthy && s.dialChannelFn == nil && s.conn != nil && s.conn.IsClosed() {
			_ = s.conn.Close()
			s.conn = nil
			s.gen++
			s.exchangeDeclared = false
		}
	}
	s.mu.Unlock()

	if closeCh != nil {
		_ = closeCh.Close()
	}
	<-sem
}

// Ping connects to the AMQP broker and opens+closes a channel to verify auth and vhost.
func (s *AMQPSink) Ping(ctx context.Context) error {
	timeout := time.Duration(s.cfg.TimeoutSeconds) * time.Second
	if dl, ok := ctx.Deadline(); ok {
		if rem := time.Until(dl); rem > 0 && rem < timeout {
			timeout = rem
		}
	}
	conn, err := s.dialConfig(timeout)
	if err != nil {
		return fmt.Errorf("amqp ping dial: %w", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("amqp ping channel: %w", err)
	}
	return ch.Close()
}

// Close closes all pooled AMQP channels and the shared connection.
func (s *AMQPSink) Close() error {
	s.mu.Lock()
	s.gen++
	idle := s.idle
	s.idle = nil
	inUse := make([]*amqpPooledChannel, 0, len(s.inUse))
	for pc := range s.inUse {
		inUse = append(inUse, pc)
	}
	conn := s.conn
	s.conn = nil
	s.exchangeDeclared = false
	s.mu.Unlock()

	for _, pc := range idle {
		if pc != nil && pc.ch != nil {
			_ = pc.ch.Close()
		}
	}
	for _, pc := range inUse {
		if pc != nil && pc.ch != nil {
			_ = pc.ch.Close()
		}
	}
	if conn != nil {
		_ = conn.Close()
	}
	return nil
}

// WriteBatch publishes persistent JSON messages for every telemetry event using a pooled AMQP channel.
func (s *AMQPSink) WriteBatch(ctx context.Context, events []model.TelemetryEvent) error {
	if len(events) == 0 {
		return nil
	}
	cctx, cancel := withDefaultTimeout(ctx, time.Duration(s.cfg.TimeoutSeconds)*time.Second)
	defer cancel()

	pc, err := s.acquireChannel(cctx)
	if err != nil {
		return err
	}
	healthy := true
	defer func() {
		if pc != nil {
			s.releaseChannel(pc, healthy)
		}
	}()

	inFlight := 0
	confirmed := 0

	drainReady := func() error {
		for inFlight > 0 {
			select {
			case conf, ok := <-pc.confirmCh:
				if !ok {
					healthy = false
					return fmt.Errorf("amqp publish confirm channel closed (%d/%d confirmed)", confirmed, len(events))
				}
				inFlight--
				confirmed++
				if !conf.Ack {
					healthy = false
					return fmt.Errorf("amqp broker nack for delivery tag %d", conf.DeliveryTag)
				}
			default:
				return nil
			}
		}
		return nil
	}

	waitOne := func() error {
		select {
		case conf, ok := <-pc.confirmCh:
			if !ok {
				healthy = false
				return fmt.Errorf("amqp publish confirm channel closed (%d/%d confirmed)", confirmed, len(events))
			}
			inFlight--
			confirmed++
			if !conf.Ack {
				healthy = false
				return fmt.Errorf("amqp broker nack for delivery tag %d", conf.DeliveryTag)
			}
			return drainReady()
		case <-cctx.Done():
			healthy = false
			return fmt.Errorf("amqp publish confirm timeout (%d/%d confirmed): %w", confirmed, len(events), cctx.Err())
		}
	}

	for i, ev := range events {
		if err := drainReady(); err != nil {
			return err
		}
		if inFlight >= amqpConfirmMaxInFlight {
			if err := waitOne(); err != nil {
				return err
			}
		}

		payload, err := json.Marshal(ev)
		if err != nil {
			return fmt.Errorf("amqp marshal event: %w", err)
		}
		routingKey := renderSinkTemplate(s.cfg.RoutingKey, ev)
		ts := ev.DeviceTS
		if ts.IsZero() {
			ts = ev.RecvTS
		}
		if ts.IsZero() {
			ts = time.Now().UTC()
		}
		pub := amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "application/json",
			MessageId:    ev.DedupKey,
			Timestamp:    ts,
			Headers: amqp.Table{
				"dedup_key":  ev.DedupKey,
				"device_id":  ev.DeviceID,
				"product_id": ev.ProductID,
				"protocol":   ev.Protocol,
				"table":      eventTableName(ev),
			},
			Body: payload,
		}
		if err := pc.ch.PublishWithContext(cctx, s.cfg.Exchange, routingKey, false, false, pub); err != nil {
			if i > 0 {
				healthy = false
				return fmt.Errorf("amqp publish event %d/%d: %w", i+1, len(events), err)
			}
			// Discard broken/stale channel and reopen once if channel/connection dropped before first publish.
			s.releaseChannel(pc, false)
			pc = nil
			var reconErr error
			pc, reconErr = s.acquireChannel(cctx)
			if reconErr != nil {
				return fmt.Errorf("amqp publish: %w (reconnect: %v)", err, reconErr)
			}
			if retryErr := pc.ch.PublishWithContext(cctx, s.cfg.Exchange, routingKey, false, false, pub); retryErr != nil {
				healthy = false
				return fmt.Errorf("amqp publish retry: %w", retryErr)
			}
		}
		inFlight++
	}

	for inFlight > 0 {
		if err := waitOne(); err != nil {
			return err
		}
	}
	return nil
}
