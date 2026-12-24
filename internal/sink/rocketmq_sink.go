package sink

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"iot-hub/internal/model"
)

const (
	rmqCodeSuccess              = 0
	rmqCodeTopicNotExist        = 17
	rmqCodeGetRouteInfoByTopic  = 105
	rmqCodeGetBrokerClusterInfo = 106
	rmqCodeSendMessageV2        = 310

	rmqMaxConns    = 64
	rmqConnIdleTTL = 10 * time.Minute
)

// RocketMQConfig configures RocketMQSink in either "remoting" (TCP NameServer+Broker) or "http" proxy mode.
type RocketMQConfig struct {
	Mode           string `json:"mode"` // remoting | http
	NamesrvAddr    string `json:"namesrv_addr"`
	Endpoint       string `json:"endpoint"`
	Topic          string `json:"topic"`
	Tag            string `json:"tag"`
	ProducerGroup  string `json:"producer_group"`
	AccessKey      string `json:"access_key"`
	SecretKey      string `json:"secret_key"`
	TimeoutSeconds int    `json:"timeout_seconds"`
}

type rmqCommand struct {
	Code                    int               `json:"code"`
	Language                string            `json:"language,omitempty"`
	Version                 int               `json:"version,omitempty"`
	Opaque                  int32             `json:"opaque"`
	Flag                    int               `json:"flag"`
	Remark                  string            `json:"remark,omitempty"`
	ExtFields               map[string]string `json:"extFields,omitempty"`
	SerializeTypeCurrentRPC string            `json:"serializeTypeCurrentRPC,omitempty"`
}

type rmqBrokerTarget struct {
	brokerName     string
	brokerAddr     string
	writeQueueNums int
}

type rmqRouteCacheEntry struct {
	brokers   []rmqBrokerTarget
	expiresAt time.Time
}

type rmqTopicRouteData struct {
	QueueDatas []struct {
		BrokerName     string `json:"brokerName"`
		WriteQueueNums int    `json:"writeQueueNums"`
	} `json:"queueDatas"`
	BrokerDatas []struct {
		BrokerName  string            `json:"brokerName"`
		BrokerAddrs map[string]string `json:"brokerAddrs"`
	} `json:"brokerDatas"`
}

type rmqPooledConn struct {
	mu       sync.Mutex
	conn     net.Conn
	lastUsed time.Time
}

// RocketMQSink delivers telemetry events to Apache RocketMQ 4.x/5.x via native TCP Remoting or HTTP Proxy.
type RocketMQSink struct {
	id       string
	sinkType string
	cfg      RocketMQConfig
	namesrvs []string
	client   *http.Client
	opaque   atomic.Int32
	rr       atomic.Uint64

	routeMu    sync.RWMutex
	routeCache map[string]rmqRouteCacheEntry

	connMu sync.Mutex
	closed bool
	conns  map[string]*rmqPooledConn
}

// NewRocketMQSink constructs a RocketMQSink from raw JSON configuration.
func NewRocketMQSink(id, sinkType string, rawCfg map[string]any) (*RocketMQSink, error) {
	cfg, err := decodeConfig[RocketMQConfig](rawCfg)
	if err != nil {
		return nil, fmt.Errorf("rocketmq config decode: %w", err)
	}
	cfg.Mode = strings.ToLower(strings.TrimSpace(cfg.Mode))
	if cfg.Mode == "" {
		cfg.Mode = "remoting"
	}
	if cfg.Mode != "remoting" && cfg.Mode != "http" {
		return nil, fmt.Errorf("invalid rocketmq mode %q (want remoting or http)", cfg.Mode)
	}
	cfg.Topic = strings.TrimSpace(cfg.Topic)
	if cfg.Topic == "" {
		return nil, fmt.Errorf("rocketmq topic is required")
	}
	cfg.Tag = strings.TrimSpace(cfg.Tag)
	if cfg.Tag == "" {
		cfg.Tag = "{table}"
	}
	cfg.ProducerGroup = strings.TrimSpace(cfg.ProducerGroup)
	if cfg.ProducerGroup == "" {
		cfg.ProducerGroup = "iot_hub_producer"
	}
	if cfg.TimeoutSeconds <= 0 {
		cfg.TimeoutSeconds = 10
	}

	var namesrvs []string
	if cfg.Mode == "remoting" {
		namesrvs = parseBrokers(cfg.NamesrvAddr)
		if len(namesrvs) == 0 {
			return nil, fmt.Errorf("rocketmq remoting mode requires namesrv_addr")
		}
	} else {
		cfg.Endpoint = strings.TrimSpace(cfg.Endpoint)
		if cfg.Endpoint == "" {
			cfg.Endpoint = strings.TrimSpace(cfg.NamesrvAddr)
		}
		if cfg.Endpoint == "" {
			return nil, fmt.Errorf("rocketmq http mode requires endpoint or namesrv_addr")
		}
		if !strings.Contains(cfg.Endpoint, "://") {
			cfg.Endpoint = "http://" + cfg.Endpoint
		}
	}

	if sinkType == "" {
		sinkType = "rocketmq"
	}
	return &RocketMQSink{
		id:         id,
		sinkType:   sinkType,
		cfg:        cfg,
		namesrvs:   namesrvs,
		client:     NewSafeHTTPClient(time.Duration(cfg.TimeoutSeconds)*time.Second, allowLoopbackFromEnv()),
		routeCache: make(map[string]rmqRouteCacheEntry),
		conns:      make(map[string]*rmqPooledConn),
	}, nil
}

func (s *RocketMQSink) ID() string            { return s.id }
func (s *RocketMQSink) Type() string          { return s.sinkType }
func (s *RocketMQSink) Timeout() time.Duration { return time.Duration(s.cfg.TimeoutSeconds) * time.Second }

// Ping verifies connectivity to the RocketMQ NameServer (remoting mode) or HTTP endpoint (http mode).
func (s *RocketMQSink) Ping(ctx context.Context) error {
	cctx, cancel := withDefaultTimeout(ctx, time.Duration(s.cfg.TimeoutSeconds)*time.Second)
	defer cancel()

	if s.cfg.Mode == "http" {
		req, err := http.NewRequestWithContext(cctx, http.MethodHead, s.cfg.Endpoint, nil)
		if err != nil {
			return err
		}
		if s.cfg.AccessKey != "" {
			req.Header.Set("X-RocketMQ-Access-Key", s.cfg.AccessKey)
		}
		resp, err := s.client.Do(req)
		if err != nil {
			return fmt.Errorf("rocketmq http ping: %w", err)
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		if resp.StatusCode >= 500 {
			return fmt.Errorf("rocketmq http ping HTTP %d", resp.StatusCode)
		}
		return nil
	}

	probeTopic := s.cfg.Topic
	if strings.Contains(probeTopic, "{") {
		probeTopic = "device_telemetry"
	}
	var lastErr error
	for _, ns := range s.namesrvs {
		ext := map[string]string{"topic": probeTopic}
		if s.cfg.AccessKey != "" && s.cfg.SecretKey != "" {
			ext["AccessKey"] = s.cfg.AccessKey
			ext["Signature"] = computeRocketMQACLSignature(s.cfg.SecretKey, ext, nil)
		}
		respCmd, _, err := s.remotingCall(cctx, ns, rmqCommand{
			Code:                    rmqCodeGetRouteInfoByTopic,
			Language:                "GO",
			Version:                 399,
			Opaque:                  s.opaque.Add(1),
			ExtFields:               ext,
			SerializeTypeCurrentRPC: "JSON",
		}, nil)
		if err == nil && (respCmd.Code == rmqCodeSuccess || respCmd.Code == rmqCodeTopicNotExist) {
			return nil
		}
		if err == nil {
			clusterExt := map[string]string{}
			if s.cfg.AccessKey != "" && s.cfg.SecretKey != "" {
				clusterExt["AccessKey"] = s.cfg.AccessKey
				clusterExt["Signature"] = computeRocketMQACLSignature(s.cfg.SecretKey, clusterExt, nil)
			}
			respCluster, _, cErr := s.remotingCall(cctx, ns, rmqCommand{
				Code:                    rmqCodeGetBrokerClusterInfo,
				Language:                "GO",
				Version:                 399,
				Opaque:                  s.opaque.Add(1),
				ExtFields:               clusterExt,
				SerializeTypeCurrentRPC: "JSON",
			}, nil)
			if cErr == nil && respCluster.Code == rmqCodeSuccess {
				return nil
			}
			lastErr = fmt.Errorf("namesrv %s returned code %d (%s)", ns, respCmd.Code, respCmd.Remark)
			continue
		}
		lastErr = err
	}
	return fmt.Errorf("rocketmq remoting ping failed: %w", lastErr)
}

// Close releases idle HTTP connections, closes pooled TCP connections, and clears route caches.
func (s *RocketMQSink) Close() error {
	if s.client != nil {
		s.client.CloseIdleConnections()
	}
	s.routeMu.Lock()
	s.routeCache = make(map[string]rmqRouteCacheEntry)
	s.routeMu.Unlock()

	s.connMu.Lock()
	s.closed = true
	conns := s.conns
	s.conns = make(map[string]*rmqPooledConn)
	s.connMu.Unlock()

	for _, pc := range conns {
		pc.mu.Lock()
		if pc.conn != nil {
			_ = pc.conn.Close()
			pc.conn = nil
		}
		pc.mu.Unlock()
	}
	return nil
}

func (s *RocketMQSink) isClosed() bool {
	s.connMu.Lock()
	closed := s.closed
	s.connMu.Unlock()
	return closed
}

// WriteBatch delivers telemetry events via RocketMQ TCP remoting or HTTP proxy.
func (s *RocketMQSink) WriteBatch(ctx context.Context, events []model.TelemetryEvent) error {
	if len(events) == 0 {
		return nil
	}
	if s.isClosed() {
		return errors.New("rocketmq sink closed")
	}
	cctx, cancel := withDefaultTimeout(ctx, time.Duration(s.cfg.TimeoutSeconds)*time.Second)
	defer cancel()

	for _, ev := range events {
		payload, err := json.Marshal(ev)
		if err != nil {
			return fmt.Errorf("rocketmq marshal event: %w", err)
		}
		topic := renderSinkTemplate(s.cfg.Topic, ev)
		tag := renderSinkTemplate(s.cfg.Tag, ev)
		if s.cfg.Mode == "http" {
			if err := s.sendHTTP(cctx, topic, tag, ev.DedupKey, payload); err != nil {
				return err
			}
		} else {
			if err := s.sendRemoting(cctx, topic, tag, ev.DedupKey, ev.DeviceID, payload); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *RocketMQSink) sendHTTP(ctx context.Context, topic, tag, keys string, payload []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.Endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-RocketMQ-Topic", topic)
	if tag != "" {
		req.Header.Set("X-RocketMQ-Tag", tag)
	}
	if keys != "" {
		req.Header.Set("X-RocketMQ-Keys", keys)
	}
	req.Header.Set("X-RocketMQ-Producer-Group", s.cfg.ProducerGroup)
	if s.cfg.AccessKey != "" {
		req.Header.Set("X-RocketMQ-Access-Key", s.cfg.AccessKey)
		if s.cfg.SecretKey != "" {
			sig := computeRocketMQACLSignature(s.cfg.SecretKey, map[string]string{
				"topic": topic,
				"tag":   tag,
				"keys":  keys,
			}, payload)
			req.Header.Set("X-RocketMQ-Signature", sig)
		}
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("rocketmq http post: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return fmt.Errorf("rocketmq http post HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return nil
}

func rmqDeviceHash(s string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return h.Sum32()
}

func (s *RocketMQSink) sendRemoting(ctx context.Context, topic, tag, keys, deviceID string, payload []byte) error {
	route, err := s.resolveRoute(ctx, topic)
	if err != nil {
		return err
	}
	if len(route.brokers) == 0 {
		return fmt.Errorf("rocketmq no master brokers available for topic %s", topic)
	}

	var props strings.Builder
	if keys != "" {
		props.WriteString("KEYS\x01")
		props.WriteString(keys)
		props.WriteByte('\x02')
	}
	if tag != "" {
		props.WriteString("TAGS\x01")
		props.WriteString(tag)
		props.WriteByte('\x02')
	}
	props.WriteString("WAIT\x01true\x02")
	propsStr := props.String()

	startIdx := 0
	if len(route.brokers) > 1 {
		if deviceID != "" {
			startIdx = int(rmqDeviceHash(deviceID) % uint32(len(route.brokers)))
		} else {
			startIdx = int((s.rr.Add(1) - 1) % uint64(len(route.brokers)))
		}
	}

	var lastErr error
	for attempt := 0; attempt < len(route.brokers); attempt++ {
		target := route.brokers[(startIdx+attempt)%len(route.brokers)]
		qNums := target.writeQueueNums
		if qNums <= 0 {
			qNums = 4
		}
		var queueID int
		if deviceID != "" {
			queueID = int(rmqDeviceHash(deviceID) % uint32(qNums))
		} else {
			queueID = int((s.rr.Add(1) - 1) % uint64(qNums))
		}

		ext := map[string]string{
			"a": s.cfg.ProducerGroup,
			"b": topic,
			"c": "TBW102",
			"d": "4",
			"e": strconv.Itoa(queueID),
			"f": "0",
			"g": strconv.FormatInt(time.Now().UnixMilli(), 10),
			"h": "0",
			"i": propsStr,
			"j": "0",
			"k": "false",
			"m": "false",
		}
		if s.cfg.AccessKey != "" {
			ext["AccessKey"] = s.cfg.AccessKey
			if s.cfg.SecretKey != "" {
				ext["Signature"] = computeRocketMQACLSignature(s.cfg.SecretKey, ext, payload)
			}
		}

		cmd := rmqCommand{
			Code:                    rmqCodeSendMessageV2,
			Language:                "GO",
			Version:                 399,
			Opaque:                  s.opaque.Add(1),
			ExtFields:               ext,
			SerializeTypeCurrentRPC: "JSON",
		}
		resp, _, err := s.remotingCall(ctx, target.brokerAddr, cmd, payload)
		if err == nil && resp.Code == rmqCodeSuccess {
			return nil
		}
		if err != nil {
			lastErr = fmt.Errorf("rocketmq send to %s: %w", target.brokerAddr, err)
		} else {
			lastErr = fmt.Errorf("rocketmq broker %s error code=%d remark=%s", target.brokerAddr, resp.Code, resp.Remark)
		}
		if ctx.Err() != nil {
			break
		}
	}
	s.invalidateRoute(topic)
	return lastErr
}

func (s *RocketMQSink) resolveRoute(ctx context.Context, topic string) (rmqRouteCacheEntry, error) {
	s.routeMu.RLock()
	entry, ok := s.routeCache[topic]
	s.routeMu.RUnlock()
	if ok && len(entry.brokers) > 0 && time.Now().Before(entry.expiresAt) {
		return entry, nil
	}

	var lastErr error
	for _, ns := range s.namesrvs {
		ext := map[string]string{"topic": topic}
		if s.cfg.AccessKey != "" && s.cfg.SecretKey != "" {
			ext["AccessKey"] = s.cfg.AccessKey
			ext["Signature"] = computeRocketMQACLSignature(s.cfg.SecretKey, ext, nil)
		}
		resp, body, err := s.remotingCall(ctx, ns, rmqCommand{
			Code:                    rmqCodeGetRouteInfoByTopic,
			Language:                "GO",
			Version:                 399,
			Opaque:                  s.opaque.Add(1),
			ExtFields:               ext,
			SerializeTypeCurrentRPC: "JSON",
		}, nil)
		if err != nil {
			lastErr = err
			continue
		}
		if resp.Code != rmqCodeSuccess {
			lastErr = fmt.Errorf("namesrv %s route lookup code=%d remark=%s", ns, resp.Code, resp.Remark)
			continue
		}
		var routeData rmqTopicRouteData
		if err := json.Unmarshal(body, &routeData); err != nil {
			lastErr = fmt.Errorf("decode route data: %w", err)
			continue
		}
		qMap := make(map[string]int, len(routeData.QueueDatas))
		for _, qd := range routeData.QueueDatas {
			if qd.WriteQueueNums > 0 {
				qMap[qd.BrokerName] = qd.WriteQueueNums
			}
		}
		var targets []rmqBrokerTarget
		for _, bd := range routeData.BrokerDatas {
			addr := strings.TrimSpace(bd.BrokerAddrs["0"])
			if addr == "" {
				continue
			}
			qNums := qMap[bd.BrokerName]
			if qNums <= 0 {
				qNums = 4
			}
			targets = append(targets, rmqBrokerTarget{
				brokerName:     bd.BrokerName,
				brokerAddr:     addr,
				writeQueueNums: qNums,
			})
		}
		if len(targets) > 0 {
			sort.Slice(targets, func(i, j int) bool {
				if targets[i].brokerName != targets[j].brokerName {
					return targets[i].brokerName < targets[j].brokerName
				}
				return targets[i].brokerAddr < targets[j].brokerAddr
			})
			entry = rmqRouteCacheEntry{
				brokers:   targets,
				expiresAt: time.Now().Add(30 * time.Second),
			}
			s.routeMu.Lock()
			s.routeCache[topic] = entry
			s.routeMu.Unlock()
			return entry, nil
		}
		lastErr = fmt.Errorf("namesrv %s returned no master broker (id=0) for topic %s", ns, topic)
	}
	return rmqRouteCacheEntry{}, lastErr
}

func (s *RocketMQSink) invalidateRoute(topic string) {
	s.routeMu.Lock()
	delete(s.routeCache, topic)
	s.routeMu.Unlock()
}

func (s *RocketMQSink) getPooledConnEntry(addr string) (*rmqPooledConn, error) {
	now := time.Now()
	var evicted []*rmqPooledConn

	s.connMu.Lock()
	if s.closed {
		s.connMu.Unlock()
		return nil, errors.New("rocketmq sink closed")
	}
	if s.conns == nil {
		s.conns = make(map[string]*rmqPooledConn)
	}
	for k, existing := range s.conns {
		if k != addr && !existing.lastUsed.IsZero() && now.Sub(existing.lastUsed) > rmqConnIdleTTL {
			delete(s.conns, k)
			evicted = append(evicted, existing)
		}
	}
	pc, ok := s.conns[addr]
	if !ok {
		pc = &rmqPooledConn{lastUsed: now}
		s.conns[addr] = pc
	} else {
		pc.lastUsed = now
	}
	for len(s.conns) > rmqMaxConns {
		var oldestKey string
		var oldestEntry *rmqPooledConn
		for k, entry := range s.conns {
			if k == addr {
				continue
			}
			if oldestEntry == nil || entry.lastUsed.Before(oldestEntry.lastUsed) {
				oldestKey = k
				oldestEntry = entry
			}
		}
		if oldestEntry == nil {
			break
		}
		delete(s.conns, oldestKey)
		evicted = append(evicted, oldestEntry)
	}
	s.connMu.Unlock()

	for _, old := range evicted {
		old.mu.Lock()
		if old.conn != nil {
			_ = old.conn.Close()
			old.conn = nil
		}
		old.mu.Unlock()
	}
	return pc, nil
}

func (s *RocketMQSink) remotingCall(ctx context.Context, addr string, cmd rmqCommand, body []byte) (rmqCommand, []byte, error) {
	frame, err := EncodeRocketMQFrame(cmd, body)
	if err != nil {
		return rmqCommand{}, nil, err
	}

	pc, err := s.getPooledConnEntry(addr)
	if err != nil {
		return rmqCommand{}, nil, err
	}
	pc.mu.Lock()
	defer pc.mu.Unlock()

	for attempt := 0; attempt < 2; attempt++ {
		reused := pc.conn != nil
		if pc.conn == nil {
			if s.isClosed() {
				return rmqCommand{}, nil, errors.New("rocketmq sink closed")
			}
			c, dialErr := safeDialContext(time.Duration(s.cfg.TimeoutSeconds)*time.Second)(ctx, "tcp", addr)
			if dialErr != nil {
				return rmqCommand{}, nil, dialErr
			}
			if s.isClosed() {
				_ = c.Close()
				return rmqCommand{}, nil, errors.New("rocketmq sink closed")
			}
			pc.conn = c
		}

		if dl, ok := ctx.Deadline(); ok {
			_ = pc.conn.SetDeadline(dl)
		} else {
			_ = pc.conn.SetDeadline(time.Now().Add(time.Duration(s.cfg.TimeoutSeconds) * time.Second))
		}

		if _, wErr := pc.conn.Write(frame); wErr != nil {
			_ = pc.conn.Close()
			pc.conn = nil
			if reused && attempt == 0 && ctx.Err() == nil && isRetryablePooledConnErr(wErr) {
				continue
			}
			return rmqCommand{}, nil, wErr
		}

		respCmd, respBody, rErr := DecodeRocketMQFrame(pc.conn)
		if rErr != nil {
			_ = pc.conn.Close()
			pc.conn = nil
			if reused && attempt == 0 && ctx.Err() == nil && isRetryablePooledConnErr(rErr) {
				continue
			}
			return rmqCommand{}, nil, rErr
		}
		if respCmd.Opaque != cmd.Opaque {
			_ = pc.conn.Close()
			pc.conn = nil
			return rmqCommand{}, nil, fmt.Errorf("rocketmq opaque mismatch on %s: got %d want %d", addr, respCmd.Opaque, cmd.Opaque)
		}
		_ = pc.conn.SetDeadline(time.Time{})
		return respCmd, respBody, nil
	}
	return rmqCommand{}, nil, fmt.Errorf("rocketmq remoting call %s failed", addr)
}

func isRetryablePooledConnErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, net.ErrClosed) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "forcibly closed") ||
		strings.Contains(msg, "unexpected eof")
}

// EncodeRocketMQFrame encodes a RocketMQ RemotingCommand and optional body into
// [4B totalLen][4B headerLen][JSON header][body].
func EncodeRocketMQFrame(cmd rmqCommand, body []byte) ([]byte, error) {
	headerJSON, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	headerLen := len(headerJSON)
	totalLen := 4 + headerLen + len(body)

	buf := make([]byte, 4+totalLen)
	binary.BigEndian.PutUint32(buf[0:4], uint32(totalLen))
	binary.BigEndian.PutUint32(buf[4:8], uint32(headerLen)&0x00FFFFFF)
	copy(buf[8:8+headerLen], headerJSON)
	if len(body) > 0 {
		copy(buf[8+headerLen:], body)
	}
	return buf, nil
}

// DecodeRocketMQFrame reads and decodes a RocketMQ RemotingCommand frame from r.
func DecodeRocketMQFrame(r io.Reader) (rmqCommand, []byte, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return rmqCommand{}, nil, err
	}
	totalLen := int(binary.BigEndian.Uint32(lenBuf[:]))
	if totalLen < 4 || totalLen > 16*1024*1024 {
		return rmqCommand{}, nil, fmt.Errorf("invalid rocketmq frame totalLen=%d", totalLen)
	}
	payload := make([]byte, totalLen)
	if _, err := io.ReadFull(r, payload); err != nil {
		return rmqCommand{}, nil, err
	}
	rawHeaderLen := binary.BigEndian.Uint32(payload[0:4])
	headerLen := int(rawHeaderLen & 0x00FFFFFF)
	if headerLen <= 0 || 4+headerLen > totalLen {
		return rmqCommand{}, nil, fmt.Errorf("invalid rocketmq headerLen=%d totalLen=%d", headerLen, totalLen)
	}
	var cmd rmqCommand
	if err := json.Unmarshal(payload[4:4+headerLen], &cmd); err != nil {
		return rmqCommand{}, nil, fmt.Errorf("unmarshal rocketmq header: %w", err)
	}
	var body []byte
	if 4+headerLen < totalLen {
		body = payload[4+headerLen:]
	}
	return cmd, body, nil
}

func computeRocketMQACLSignature(secretKey string, extFields map[string]string, body []byte) string {
	keys := make([]string, 0, len(extFields))
	for k := range extFields {
		if k == "Signature" {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var content bytes.Buffer
	for _, k := range keys {
		content.WriteString(extFields[k])
	}
	if len(body) > 0 {
		content.Write(body)
	}
	mac := hmac.New(sha1.New, []byte(secretKey))
	mac.Write(content.Bytes())
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}
