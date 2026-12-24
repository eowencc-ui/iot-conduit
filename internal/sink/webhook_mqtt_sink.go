package sink

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"iot-hub/internal/model"
)

// WebhookConfig configures HTTP POST forwarding with optional HMAC-SHA256 signing.
type WebhookConfig struct {
	URL            string            `json:"url"`
	PingURL        string            `json:"ping_url,omitempty"`
	Secret         string            `json:"secret,omitempty"`
	Headers        map[string]string `json:"headers,omitempty"`
	TimeoutSeconds int               `json:"timeout_seconds,omitempty"`
	BatchMode      bool              `json:"batch_mode,omitempty"`
}

// WebhookSink delivers telemetry events via HTTP POST with X-IoTHub-Signature and X-Idempotency-Key.
type WebhookSink struct {
	id       string
	sinkType string
	cfg      WebhookConfig
	client   *http.Client
}

// NewWebhookSink constructs a WebhookSink from raw JSON configuration.
func NewWebhookSink(id, sinkType string, rawCfg map[string]any) (*WebhookSink, error) {
	cfg, err := decodeConfig[WebhookConfig](rawCfg)
	if err != nil {
		return nil, fmt.Errorf("webhook config decode: %w", err)
	}
	cfg.URL = strings.TrimSpace(cfg.URL)
	if cfg.URL == "" {
		return nil, fmt.Errorf("webhook url is required")
	}
	if cfg.TimeoutSeconds <= 0 {
		cfg.TimeoutSeconds = 10
	}
	if sinkType == "" {
		sinkType = "webhook"
	}
	return &WebhookSink{
		id:       id,
		sinkType: sinkType,
		cfg:      cfg,
		client:   NewSafeHTTPClient(time.Duration(cfg.TimeoutSeconds)*time.Second, allowLoopbackFromEnv()),
	}, nil
}

func (s *WebhookSink) ID() string            { return s.id }
func (s *WebhookSink) Type() string          { return s.sinkType }
func (s *WebhookSink) Timeout() time.Duration { return time.Duration(s.cfg.TimeoutSeconds) * time.Second }

// Ping verifies reachability of the configured webhook endpoint.
func (s *WebhookSink) Ping(ctx context.Context) error {
	cctx, cancel := withDefaultTimeout(ctx, 5*time.Second)
	defer cancel()

	target := s.cfg.PingURL
	method := http.MethodGet
	if target == "" {
		target = s.cfg.URL
		method = http.MethodHead
	}
	req, err := http.NewRequestWithContext(cctx, method, target, nil)
	if err != nil {
		return err
	}
	for k, v := range s.cfg.Headers {
		req.Header.Set(k, v)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("webhook ping: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if s.cfg.PingURL != "" && (resp.StatusCode < 200 || resp.StatusCode >= 300) {
		return fmt.Errorf("webhook ping HTTP %d", resp.StatusCode)
	}
	if resp.StatusCode >= 500 {
		return fmt.Errorf("webhook ping HTTP %d", resp.StatusCode)
	}
	return nil
}

// Close releases idle HTTP connections.
func (s *WebhookSink) Close() error {
	if s.client != nil {
		s.client.CloseIdleConnections()
	}
	return nil
}

// WriteBatch delivers events to the webhook URL under At-Least-Once semantics;
// only 2xx responses count as delivered. Downstream consumers should deduplicate using
// each event's dedup_key (sent in X-Idempotency-Key for single-event POSTs, or per-event
// inside the events[] payload in batch mode alongside the deterministic SHA-256 batch key).
func (s *WebhookSink) WriteBatch(ctx context.Context, events []model.TelemetryEvent) error {
	if len(events) == 0 {
		return nil
	}
	if s.cfg.BatchMode && len(events) > 1 {
		body, err := json.Marshal(map[string]any{"events": events})
		if err != nil {
			return err
		}
		idemKey := sha256BatchIdempotencyKey(events)
		return s.postJSON(ctx, body, idemKey)
	}

	for _, ev := range events {
		body, err := json.Marshal(ev)
		if err != nil {
			return err
		}
		if err := s.postJSON(ctx, body, ev.DedupKey); err != nil {
			return err
		}
	}
	return nil
}

func sha256BatchIdempotencyKey(events []model.TelemetryEvent) string {
	keys := make([]string, len(events))
	for i, ev := range events {
		keys[i] = ev.DedupKey
	}
	sort.Strings(keys)
	sum := sha256.Sum256([]byte(strings.Join(keys, "\n")))
	return hex.EncodeToString(sum[:])
}

func (s *WebhookSink) postJSON(ctx context.Context, body []byte, idempotencyKey string) error {
	cctx, cancel := withDefaultTimeout(ctx, time.Duration(s.cfg.TimeoutSeconds)*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(cctx, http.MethodPost, s.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if idempotencyKey != "" {
		req.Header.Set("X-Idempotency-Key", idempotencyKey)
	}
	if s.cfg.Secret != "" {
		mac := hmac.New(sha256.New, []byte(s.cfg.Secret))
		mac.Write(body)
		req.Header.Set("X-IoTHub-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	}
	for k, v := range s.cfg.Headers {
		req.Header.Set(k, v)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("webhook post: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return fmt.Errorf("webhook HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return nil
}

// ExternalMQTTConfig configures forwarding standardized telemetry JSON to an external MQTT broker.
type ExternalMQTTConfig struct {
	Broker         string `json:"broker"`
	ClientID       string `json:"client_id,omitempty"`
	Username       string `json:"username,omitempty"`
	Password       string `json:"password,omitempty"`
	TopicTemplate  string `json:"topic_template,omitempty"` // e.g. "iot-hub/telemetry/{product_id}/{device_id}"
	QoS            byte   `json:"qos,omitempty"`
	Retained       bool   `json:"retained,omitempty"`
	TimeoutSeconds int    `json:"timeout_seconds,omitempty"`
}

// ExternalMQTTSink publishes standardized TelemetryEvent JSON to an external MQTT broker.
type ExternalMQTTSink struct {
	id       string
	sinkType string
	cfg      ExternalMQTTConfig

	mu     sync.Mutex
	client mqtt.Client
	closed bool
}

// NewExternalMQTTSink constructs an ExternalMQTTSink from raw JSON configuration.
func NewExternalMQTTSink(id, sinkType string, rawCfg map[string]any) (*ExternalMQTTSink, error) {
	cfg, err := decodeConfig[ExternalMQTTConfig](rawCfg)
	if err != nil {
		return nil, fmt.Errorf("mqtt_external config decode: %w", err)
	}
	cfg.Broker = strings.TrimSpace(cfg.Broker)
	if cfg.Broker == "" {
		return nil, fmt.Errorf("mqtt_external broker is required")
	}
	if cfg.ClientID == "" {
		cfg.ClientID = fmt.Sprintf("iot-hub-sink-%s-%d", id, time.Now().UnixNano()%100000)
	}
	if cfg.TopicTemplate == "" {
		cfg.TopicTemplate = "iot-hub/telemetry/{product_id}/{device_id}"
	}
	if cfg.QoS > 2 {
		cfg.QoS = 1
	}
	if cfg.TimeoutSeconds <= 0 {
		cfg.TimeoutSeconds = 10
	}
	if sinkType == "" {
		sinkType = "mqtt_external"
	}

	s := &ExternalMQTTSink{
		id:       id,
		sinkType: sinkType,
		cfg:      cfg,
	}
	return s, nil
}

func (s *ExternalMQTTSink) ID() string            { return s.id }
func (s *ExternalMQTTSink) Type() string          { return s.sinkType }
func (s *ExternalMQTTSink) Timeout() time.Duration { return time.Duration(s.cfg.TimeoutSeconds) * time.Second }

func (s *ExternalMQTTSink) ensureConnected(ctx context.Context) (mqtt.Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, errors.New("mqtt_external sink closed")
	}
	if s.client != nil && (s.client.IsConnected() || s.client.IsConnectionOpen()) {
		return s.client, nil
	}
	if s.client != nil {
		s.client.Disconnect(50)
		s.client = nil
	}

	opts := mqtt.NewClientOptions().
		AddBroker(s.cfg.Broker).
		SetClientID(s.cfg.ClientID).
		SetAutoReconnect(true).
		SetConnectRetry(false).
		SetConnectTimeout(time.Duration(s.cfg.TimeoutSeconds) * time.Second).
		SetWriteTimeout(time.Duration(s.cfg.TimeoutSeconds) * time.Second).
		SetCustomOpenConnectionFn(safeMQTTOpenConnection)
	if s.cfg.Username != "" {
		opts.SetUsername(s.cfg.Username)
		opts.SetPassword(s.cfg.Password)
	}

	client := mqtt.NewClient(opts)
	token := client.Connect()
	timeout := time.Duration(s.cfg.TimeoutSeconds) * time.Second
	if dl, ok := ctx.Deadline(); ok {
		if rem := time.Until(dl); rem < timeout {
			timeout = rem
		}
	}
	if timeout <= 0 {
		client.Disconnect(50)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("mqtt_external connect timeout to %s", s.cfg.Broker)
	}
	timer := time.NewTimer(timeout)
	select {
	case <-token.Done():
		timer.Stop()
	case <-ctx.Done():
		timer.Stop()
		client.Disconnect(50)
		return nil, fmt.Errorf("mqtt_external connect %s canceled: %w", s.cfg.Broker, ctx.Err())
	case <-timer.C:
		client.Disconnect(50)
		return nil, fmt.Errorf("mqtt_external connect timeout to %s", s.cfg.Broker)
	}
	if err := token.Error(); err != nil {
		client.Disconnect(50)
		return nil, fmt.Errorf("mqtt_external connect %s: %w", s.cfg.Broker, err)
	}
	s.client = client
	return s.client, nil
}

// Ping verifies connection to the external MQTT broker.
func (s *ExternalMQTTSink) Ping(ctx context.Context) error {
	_, err := s.ensureConnected(ctx)
	return err
}

// Close disconnects the external MQTT client.
func (s *ExternalMQTTSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if s.client != nil {
		s.client.Disconnect(250)
		s.client = nil
	}
	return nil
}

// WriteBatch publishes each telemetry event as JSON to the rendered topic template.
func (s *ExternalMQTTSink) WriteBatch(ctx context.Context, events []model.TelemetryEvent) error {
	if len(events) == 0 {
		return nil
	}
	client, err := s.ensureConnected(ctx)
	if err != nil {
		return err
	}
	timeout := time.Duration(s.cfg.TimeoutSeconds) * time.Second

	for _, ev := range events {
		if err := ctx.Err(); err != nil {
			return err
		}
		topic := renderTopicTemplate(s.cfg.TopicTemplate, ev)
		payload, err := json.Marshal(ev)
		if err != nil {
			return err
		}
		tok := client.Publish(topic, s.cfg.QoS, s.cfg.Retained, payload)
		timer := time.NewTimer(timeout)
		select {
		case <-tok.Done():
			timer.Stop()
			if err := tok.Error(); err != nil {
				return fmt.Errorf("mqtt_external publish %s: %w", topic, err)
			}
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("mqtt_external publish %s canceled: %w", topic, ctx.Err())
		case <-timer.C:
			return fmt.Errorf("mqtt_external publish timeout on topic %s", topic)
		}
	}
	return nil
}

func renderTopicTemplate(tmpl string, ev model.TelemetryEvent) string {
	product := ev.ProductID
	if product == "" {
		product = "default"
	}
	device := ev.DeviceID
	if device == "" {
		device = "unknown"
	}
	proto := ev.Protocol
	if proto == "" {
		proto = "unknown"
	}
	table := ev.TableName
	if table == "" {
		table = product
	}
	r := strings.NewReplacer(
		"{product_id}", product,
		"{device_id}", device,
		"{protocol}", proto,
		"{table_name}", table,
	)
	return r.Replace(tmpl)
}

func safeMQTTOpenConnection(uri *url.URL, options mqtt.ClientOptions) (net.Conn, error) {
	if uri == nil {
		return nil, errors.New("mqtt broker uri is nil")
	}
	timeout := options.ConnectTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	scheme := strings.ToLower(strings.TrimSpace(uri.Scheme))
	host := strings.TrimSpace(uri.Hostname())
	if host == "" {
		return nil, fmt.Errorf("mqtt broker uri %q missing host", uri.String())
	}
	port := uri.Port()
	if port == "" {
		switch scheme {
		case "tcp", "mqtt", "":
			port = "1883"
		case "ssl", "tls", "tcps", "mqtts":
			port = "8883"
		case "ws":
			port = "80"
		case "wss":
			port = "443"
		default:
			return nil, fmt.Errorf("unsupported mqtt broker scheme %q", uri.Scheme)
		}
	}

	addr := net.JoinHostPort(host, port)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	rawConn, err := safeDialContext(timeout)(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}

	switch scheme {
	case "tcp", "mqtt", "":
		return rawConn, nil
	case "ssl", "tls", "tcps", "mqtts":
		return dialMQTTTLS(ctx, rawConn, options.TLSConfig, host)
	case "ws", "wss":
		conn := rawConn
		if scheme == "wss" {
			conn, err = dialMQTTTLS(ctx, rawConn, options.TLSConfig, host)
			if err != nil {
				return nil, err
			}
		}
		return upgradeMQTTWebSocket(conn, uri, options.HTTPHeaders, timeout)
	default:
		_ = rawConn.Close()
		return nil, fmt.Errorf("unsupported mqtt broker scheme %q", uri.Scheme)
	}
}

func cloneMQTTTLSConfig(base *tls.Config, serverName string) *tls.Config {
	var cfg *tls.Config
	if base != nil {
		cfg = base.Clone()
	} else {
		cfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if cfg.ServerName == "" && !cfg.InsecureSkipVerify {
		cfg.ServerName = serverName
	}
	return cfg
}

func dialMQTTTLS(ctx context.Context, rawConn net.Conn, base *tls.Config, serverName string) (net.Conn, error) {
	tlsConn := tls.Client(rawConn, cloneMQTTTLSConfig(base, serverName))
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	return tlsConn, nil
}

func computeWebSocketAccept(key string) string {
	const wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	sum := sha1.Sum([]byte(key + wsGUID))
	return base64.StdEncoding.EncodeToString(sum[:])
}

func upgradeMQTTWebSocket(conn net.Conn, uri *url.URL, extraHeaders http.Header, timeout time.Duration) (net.Conn, error) {
	var keyBytes [16]byte
	if _, err := rand.Read(keyBytes[:]); err != nil {
		_ = conn.Close()
		return nil, err
	}
	wsKey := base64.StdEncoding.EncodeToString(keyBytes[:])

	hostHeader := uri.Host
	if extraHeaders != nil {
		if h := strings.TrimSpace(extraHeaders.Get("Host")); h != "" {
			hostHeader = h
		}
	}
	reqURI := uri.RequestURI()
	if reqURI == "" {
		reqURI = "/"
	}

	var reqBuf bytes.Buffer
	fmt.Fprintf(&reqBuf, "GET %s HTTP/1.1\r\n", reqURI)
	fmt.Fprintf(&reqBuf, "Host: %s\r\n", hostHeader)
	reqBuf.WriteString("Upgrade: websocket\r\n")
	reqBuf.WriteString("Connection: Upgrade\r\n")
	fmt.Fprintf(&reqBuf, "Sec-WebSocket-Key: %s\r\n", wsKey)
	reqBuf.WriteString("Sec-WebSocket-Version: 13\r\n")
	hasProto := false
	for k, vals := range extraHeaders {
		canon := http.CanonicalHeaderKey(k)
		switch canon {
		case "Host", "Upgrade", "Connection", "Sec-Websocket-Key", "Sec-Websocket-Version", "Sec-Websocket-Accept":
			continue
		case "Sec-Websocket-Protocol":
			hasProto = true
		}
		for _, v := range vals {
			fmt.Fprintf(&reqBuf, "%s: %s\r\n", k, v)
		}
	}
	if !hasProto {
		reqBuf.WriteString("Sec-WebSocket-Protocol: mqtt\r\n")
	}
	reqBuf.WriteString("\r\n")

	if timeout > 0 {
		_ = conn.SetDeadline(time.Now().Add(timeout))
	}
	if _, err := conn.Write(reqBuf.Bytes()); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("mqtt websocket handshake write: %w", err)
	}

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet, URL: uri})
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("mqtt websocket handshake read: %w", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		_ = resp.Body.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("mqtt websocket unexpected HTTP %d", resp.StatusCode)
	}
	if !strings.EqualFold(resp.Header.Get("Upgrade"), "websocket") ||
		resp.Header.Get("Sec-WebSocket-Accept") != computeWebSocketAccept(wsKey) {
		_ = conn.Close()
		return nil, errors.New("mqtt websocket invalid upgrade response")
	}
	_ = conn.SetDeadline(time.Time{})

	return &wsNetConn{
		conn: conn,
		br:   br,
	}, nil
}

type wsNetConn struct {
	conn net.Conn
	br   *bufio.Reader

	readMu       sync.Mutex
	curRemaining int64
	curMasked    bool
	curMaskKey   [4]byte
	curMaskIdx   int

	writeMu sync.Mutex
}

func (w *wsNetConn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	w.readMu.Lock()
	defer w.readMu.Unlock()

	for {
		if w.curRemaining > 0 {
			maxRead := len(p)
			if int64(maxRead) > w.curRemaining {
				maxRead = int(w.curRemaining)
			}
			n, err := w.br.Read(p[:maxRead])
			if n > 0 {
				if w.curMasked {
					for i := 0; i < n; i++ {
						p[i] ^= w.curMaskKey[(w.curMaskIdx+i)%4]
					}
					w.curMaskIdx = (w.curMaskIdx + n) % 4
				}
				w.curRemaining -= int64(n)
				return n, nil
			}
			if err != nil {
				return 0, err
			}
			continue
		}

		var hdr [2]byte
		if _, err := io.ReadFull(w.br, hdr[:]); err != nil {
			return 0, err
		}
		opcode := hdr[0] & 0x0F
		masked := hdr[1]&0x80 != 0
		payloadLen := int64(hdr[1] & 0x7F)
		switch payloadLen {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(w.br, ext[:]); err != nil {
				return 0, err
			}
			payloadLen = int64(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(w.br, ext[:]); err != nil {
				return 0, err
			}
			u := binary.BigEndian.Uint64(ext[:])
			if u > 1<<62 {
				return 0, errors.New("mqtt websocket frame too large")
			}
			payloadLen = int64(u)
		}

		var maskKey [4]byte
		if masked {
			if _, err := io.ReadFull(w.br, maskKey[:]); err != nil {
				return 0, err
			}
		}

		switch opcode {
		case 0x8: // Close
			if payloadLen > 0 && payloadLen <= 125 {
				_, _ = io.CopyN(io.Discard, w.br, payloadLen)
			}
			_ = w.writeFrame(0x8, nil)
			return 0, io.EOF
		case 0x9: // Ping
			var pingBody []byte
			if payloadLen > 0 {
				if payloadLen > 125 {
					return 0, errors.New("mqtt websocket ping frame too large")
				}
				pingBody = make([]byte, payloadLen)
				if _, err := io.ReadFull(w.br, pingBody); err != nil {
					return 0, err
				}
				if masked {
					for i := range pingBody {
						pingBody[i] ^= maskKey[i%4]
					}
				}
			}
			if err := w.writeFrame(0xA, pingBody); err != nil {
				return 0, err
			}
		case 0xA: // Pong
			if payloadLen > 0 {
				if _, err := io.CopyN(io.Discard, w.br, payloadLen); err != nil {
					return 0, err
				}
			}
		case 0x0, 0x1, 0x2:
			w.curRemaining = payloadLen
			w.curMasked = masked
			w.curMaskKey = maskKey
			w.curMaskIdx = 0
		default:
			return 0, fmt.Errorf("mqtt websocket unsupported opcode 0x%x", opcode)
		}
	}
}

func (w *wsNetConn) Write(p []byte) (int, error) {
	if err := w.writeFrame(0x2, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (w *wsNetConn) writeFrame(opcode byte, payload []byte) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()

	var maskKey [4]byte
	if _, err := rand.Read(maskKey[:]); err != nil {
		return err
	}

	n := len(payload)
	var hdr [14]byte
	hdr[0] = 0x80 | (opcode & 0x0F)
	hdrLen := 2
	switch {
	case n <= 125:
		hdr[1] = 0x80 | byte(n)
	case n <= 65535:
		hdr[1] = 0x80 | 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
		hdrLen = 4
	default:
		hdr[1] = 0x80 | 127
		binary.BigEndian.PutUint64(hdr[2:10], uint64(n))
		hdrLen = 10
	}
	copy(hdr[hdrLen:hdrLen+4], maskKey[:])
	hdrLen += 4

	frame := make([]byte, hdrLen+n)
	copy(frame[:hdrLen], hdr[:hdrLen])
	for i := 0; i < n; i++ {
		frame[hdrLen+i] = payload[i] ^ maskKey[i%4]
	}
	_, err := w.conn.Write(frame)
	return err
}

func (w *wsNetConn) Close() error                       { return w.conn.Close() }
func (w *wsNetConn) LocalAddr() net.Addr                { return w.conn.LocalAddr() }
func (w *wsNetConn) RemoteAddr() net.Addr               { return w.conn.RemoteAddr() }
func (w *wsNetConn) SetDeadline(t time.Time) error      { return w.conn.SetDeadline(t) }
func (w *wsNetConn) SetReadDeadline(t time.Time) error  { return w.conn.SetReadDeadline(t) }
func (w *wsNetConn) SetWriteDeadline(t time.Time) error { return w.conn.SetWriteDeadline(t) }
