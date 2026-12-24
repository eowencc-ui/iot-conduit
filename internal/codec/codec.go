package codec

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"iot-hub/internal/model"
)

var (
	ErrUnknownCodec  = errors.New("codec: unknown codec")
	ErrEmptyPayload  = errors.New("codec: empty payload")
	ErrInvalidFormat = errors.New("codec: invalid payload format")
)

const MaxJSONDepth = 32

// DecodeContext provides protocol routing and device metadata to a Codec.
type DecodeContext struct {
	DeviceID      string
	ProductID     string
	TableName     string
	Topic         string
	ExplicitCodec string
	ProtocolHint  string
	RecvTS        time.Time
	ParsedMap     map[string]any
}

// Codec decodes raw protocol bytes into standardized TelemetryEvents.
type Codec interface {
	Name() string
	Decode(ctx DecodeContext, payload []byte) ([]model.TelemetryEvent, error)
}

// Registry manages registered protocol codecs and auto-detection.
type Registry struct {
	mu     sync.RWMutex
	codecs map[string]Codec
}

// NewRegistry creates a Registry preloaded with all built-in IoT-Hub codecs.
func NewRegistry() *Registry {
	r := &Registry{
		codecs: make(map[string]Codec),
	}
	r.Register(&HuaweiCloudCodec{})
	r.Register(&AliyunCodec{})
	r.Register(&JetLinksCodec{})
	r.Register(&OneNETCodec{})
	r.Register(&ThingsBoardCodec{})
	r.Register(&TxIOTCodec{})
	r.Register(&CTWingCodec{})
	r.Register(&DevelopLinkCodec{})
	r.Register(&MQTTStdCodec{})
	r.Register(&BinaryJT808NTRIPCodec{})
	return r
}

// Register adds or replaces a codec by its canonical name.
func (r *Registry) Register(c Codec) {
	if c == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.codecs[strings.ToLower(strings.TrimSpace(c.Name()))] = c
}

// Get returns a codec by name or common alias.
func (r *Registry) Get(name string) (Codec, bool) {
	key := canonicalCodecName(name)
	r.mu.RLock()
	defer r.mu.RUnlock()
	c, ok := r.codecs[key]
	return c, ok
}

// Names returns all registered canonical codec names.
func (r *Registry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.codecs))
	for k := range r.codecs {
		out = append(out, k)
	}
	return out
}

// Decode selects an explicit or auto-detected codec, decodes events, fills metadata,
// and computes deterministic DedupKeys.
func (r *Registry) Decode(ctx DecodeContext, payload []byte) ([]model.TelemetryEvent, error) {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 {
		return nil, ErrEmptyPayload
	}
	if ctx.RecvTS.IsZero() {
		ctx.RecvTS = time.Now().UTC()
	}

	if ctx.ParsedMap == nil && trimmed[0] == '{' {
		m, decErr := DecodeJSONMap(trimmed)
		if decErr == nil {
			ctx.ParsedMap = m
		} else if !isBinaryCodecHint(ctx.ExplicitCodec, ctx.ProtocolHint) {
			return nil, decErr
		}
	}

	c, err := r.selectCodec(ctx, trimmed)
	if err != nil {
		return nil, err
	}

	events, err := c.Decode(ctx, payload)
	if err != nil {
		return nil, err
	}
	if len(events) == 0 {
		return nil, ErrInvalidFormat
	}

	payloadHash := sha256.Sum256(payload)
	payloadHashHex := hex.EncodeToString(payloadHash[:])

	for i := range events {
		ev := &events[i]
		if ev.DeviceID == "" {
			ev.DeviceID = ctx.DeviceID
		}
		if ev.ProductID == "" {
			ev.ProductID = ctx.ProductID
		}
		if ev.TableName == "" {
			ev.TableName = ctx.TableName
		}
		if ev.Topic == "" {
			ev.Topic = ctx.Topic
		}
		if ev.Protocol == "" {
			if ctx.ProtocolHint != "" {
				ev.Protocol = ctx.ProtocolHint
			} else {
				ev.Protocol = c.Name()
			}
		}
		if ev.RecvTS.IsZero() {
			ev.RecvTS = ctx.RecvTS
		} else {
			ev.RecvTS = ev.RecvTS.UTC()
		}
		hasExplicitTS := !ev.DeviceTS.IsZero()
		if !hasExplicitTS {
			ev.DeviceTS = ev.RecvTS
		} else {
			ev.DeviceTS = ev.DeviceTS.UTC()
		}
		if ev.DedupKey == "" {
			ev.DedupKey = computeDedupKey(ev.DeviceID, ev.DeviceTS, hasExplicitTS, ev.MsgID, payloadHashHex, i, len(events))
		}
	}

	return events, nil
}

func (r *Registry) matchCloudTopicCodec(topic string) (Codec, bool) {
	switch {
	case strings.HasPrefix(topic, "$oc/"):
		return r.Get("huaweicloud")
	case strings.HasPrefix(topic, "$sys/"), topic == "$dp", strings.HasPrefix(topic, "$dp/"):
		return r.Get("onenet")
	case strings.HasPrefix(topic, "/sys/"):
		return r.Get("aliyun")
	case strings.HasPrefix(topic, "v1/devices/me/"):
		return r.Get("thingsboard")
	case strings.HasPrefix(topic, "$thing/"):
		return r.Get("txiot")
	case strings.HasPrefix(topic, "ctwing/"), strings.HasPrefix(topic, "aep/"), topic == "up/data", strings.HasPrefix(topic, "up/data/"):
		return r.Get("ctwing")
	default:
		return nil, false
	}
}

func hasCTWingPayloadKeys(m map[string]any) bool {
	if _, ok := m["tenantId"]; ok {
		return true
	}
	if _, ok := m["messageType"]; ok {
		return true
	}
	if _, ok := m["IMEI"]; ok {
		return true
	}
	if _, ok := m["imei"]; ok {
		return true
	}
	if _, hasPID := m["productId"]; hasPID {
		if _, hasPayload := m["payload"]; hasPayload {
			return true
		}
		if _, hasData := m["data"]; hasData {
			return true
		}
	}
	return false
}

func (r *Registry) selectCodec(ctx DecodeContext, trimmed []byte) (Codec, error) {
	topic := strings.TrimSpace(ctx.Topic)
	explicit := canonicalCodecName(ctx.ExplicitCodec)
	if explicit != "" && explicit != "auto" {
		if explicit == "mqtt_std" {
			if c, ok := r.matchCloudTopicCodec(topic); ok {
				return c, nil
			}
			if hint := canonicalCodecName(ctx.ProtocolHint); hint != "" && hint != "auto" && hint != "mqtt_std" && hint != "binary_jt808_ntrip" {
				if c, ok := r.Get(hint); ok {
					return c, nil
				}
			}
			if trimmed[0] != '{' && trimmed[0] != '[' && (isJT808Frame(trimmed) || isNMEAGGA(trimmed)) {
				if c, ok := r.Get("binary_jt808_ntrip"); ok {
					return c, nil
				}
			}
			if c, ok := r.Get("mqtt_std"); ok {
				return c, nil
			}
		} else if c, ok := r.Get(explicit); ok {
			// If product default codec is jt808/binary but incoming payload is JSON,
			// allow JSON codecs to decode it cleanly instead of wrapping JSON in raw_hex.
			if !(explicit == "binary_jt808_ntrip" && trimmed[0] == '{') {
				return c, nil
			}
		} else {
			return nil, fmt.Errorf("%w: %s", ErrUnknownCodec, ctx.ExplicitCodec)
		}
	}

	// 1. Topic-based detection
	if c, ok := r.matchCloudTopicCodec(topic); ok {
		return c, nil
	}
	if strings.HasPrefix(topic, "jt808/") || strings.HasPrefix(topic, "ntrip/") {
		if trimmed[0] != '{' {
			if c, ok := r.Get("binary_jt808_ntrip"); ok {
				return c, nil
			}
		}
	}

	// 2. Binary / NMEA detection
	if isJT808Frame(trimmed) || isNMEAGGA(trimmed) {
		if c, ok := r.Get("binary_jt808_ntrip"); ok {
			return c, nil
		}
	}

	// 3. JSON array or object payload structure detection
	if trimmed[0] == '[' {
		var arr []any
		if err := json.Unmarshal(trimmed, &arr); err == nil && len(arr) > 0 {
			if first, ok := arr[0].(map[string]any); ok {
				if _, hasVals := first["values"].(map[string]any); hasVals {
					if c, ok := r.Get("thingsboard"); ok {
						return c, nil
					}
				}
			}
		}
	}
	if trimmed[0] == '{' {
		m := ctx.ParsedMap
		if m == nil {
			if decoded, err := DecodeJSONMap(trimmed); err == nil {
				m = decoded
			}
		}
		if m != nil {
			if _, hasServices := m["services"].([]any); hasServices {
				if c, ok := r.Get("huaweicloud"); ok {
					return c, nil
				}
			}
			if _, hasDP := m["dp"].(map[string]any); hasDP {
				if c, ok := r.Get("onenet"); ok {
					return c, nil
				}
			}
			if _, hasDS := m["datastreams"].([]any); hasDS {
				if c, ok := r.Get("onenet"); ok {
					return c, nil
				}
			}
			if _, hasParams := m["params"].(map[string]any); hasParams {
				if _, hasClientToken := m["clientToken"]; hasClientToken {
					if c, ok := r.Get("txiot"); ok {
						return c, nil
					}
				}
				if _, hasID := m["id"]; hasID {
					if c, ok := r.Get("aliyun"); ok {
						return c, nil
					}
				}
				if _, hasMethod := m["method"]; hasMethod {
					if c, ok := r.Get("aliyun"); ok {
						return c, nil
					}
				}
			}
			if _, hasVals := m["values"].(map[string]any); hasVals {
				if _, hasTS := m["ts"]; hasTS {
					if c, ok := r.Get("thingsboard"); ok {
						return c, nil
					}
				}
			}
			if props, hasProps := m["properties"].(map[string]any); hasProps && len(props) > 0 {
				if _, hasDev := m["deviceId"]; hasDev {
					if c, ok := r.Get("jetlinks"); ok {
						return c, nil
					}
				}
				if _, hasMsg := m["messageId"]; hasMsg {
					if c, ok := r.Get("jetlinks"); ok {
						return c, nil
					}
				}
			}
			if hasCTWingPayloadKeys(m) {
				if c, ok := r.Get("ctwing"); ok {
					return c, nil
				}
			}
		}
		if hint := canonicalCodecName(ctx.ProtocolHint); hint != "" && hint != "auto" && hint != "mqtt_std" && hint != "binary_jt808_ntrip" {
			if c, ok := r.Get(hint); ok {
				return c, nil
			}
		}
		if c, ok := r.Get("mqtt_std"); ok {
			return c, nil
		}
	}

	// 4. Explicit protocol hint fallback
	if hint := canonicalCodecName(ctx.ProtocolHint); hint != "" {
		if c, ok := r.Get(hint); ok {
			return c, nil
		}
	}

	// 5. Raw binary fallback
	if c, ok := r.Get("binary_jt808_ntrip"); ok {
		return c, nil
	}
	return nil, ErrUnknownCodec
}

func isBinaryCodecHint(explicitCodec, protoHint string) bool {
	return canonicalCodecName(explicitCodec) == "binary_jt808_ntrip" ||
		canonicalCodecName(protoHint) == "binary_jt808_ntrip"
}

func canonicalCodecName(name string) string {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "":
		return ""
	case "auto":
		return "auto"
	case "huawei", "huaweicloud", "huaweiyun", "huawei_iotda", "iotda":
		return "huaweicloud"
	case "ali", "aliyun", "alink":
		return "aliyun"
	case "onenet":
		return "onenet"
	case "thingsboard", "tb":
		return "thingsboard"
	case "txiot", "tencent", "qcloud":
		return "txiot"
	case "ctwing", "aep":
		return "ctwing"
	case "developlink", "developlink-iot-new", "developlink-new-tcp":
		return "developlink"
	case "jetlinks":
		return "jetlinks"
	case "mqtt", "mqtt_std", "json", "http", "https", "tcp", "tcp_client", "udp", "udp_client", "smartiot", "unilink", "opcua":
		return "mqtt_std"
	case "jt808", "ntrip", "binary", "raw", "raw_hex", "binary_jt808_ntrip":
		return "binary_jt808_ntrip"
	default:
		return strings.ToLower(strings.TrimSpace(name))
	}
}

func computeDedupKey(deviceID string, deviceTS time.Time, hasExplicitTS bool, msgID string, payloadHashHex string, idx, total int) string {
	var raw string
	switch {
	case msgID != "" && !hasExplicitTS:
		raw = fmt.Sprintf("%s|msg_id|%s", deviceID, msgID)
	case msgID != "":
		raw = fmt.Sprintf("%s|%d|%s", deviceID, deviceTS.UTC().UnixMilli(), msgID)
	default:
		raw = fmt.Sprintf("%s|%d|%s", deviceID, deviceTS.UTC().UnixMilli(), payloadHashHex)
	}
	if total > 1 {
		raw = fmt.Sprintf("%s|%d", raw, idx)
	}
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// DecodeJSONMap decodes a JSON object with UseNumber(), normalizes numeric scalars,
// and enforces MaxJSONDepth to guard against deeply nested JSON DoS.
func DecodeJSONMap(data []byte) (map[string]any, error) {
	var m map[string]any
	if err := decodeJSONMap(data, &m); err != nil {
		return nil, err
	}
	return m, nil
}

// NormalizeJSONMap normalizes json.Number values and enforces MaxJSONDepth.
func NormalizeJSONMap(m map[string]any) (map[string]any, error) {
	return normalizeJSONMap(m, 1)
}

func decodeJSONMap(data []byte, dst *map[string]any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if *dst == nil {
		return ErrInvalidFormat
	}
	norm, err := normalizeJSONMap(*dst, 1)
	if err != nil {
		return err
	}
	*dst = norm
	return nil
}

func normalizeJSONMap(m map[string]any, depth int) (map[string]any, error) {
	if m == nil {
		return nil, nil
	}
	if depth > MaxJSONDepth {
		return nil, fmt.Errorf("%w: json nesting depth exceeds %d", ErrInvalidFormat, MaxJSONDepth)
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		nv, err := normalizeJSONValue(v, depth+1)
		if err != nil {
			return nil, err
		}
		out[k] = nv
	}
	return out, nil
}

func normalizeJSONValue(v any, depth int) (any, error) {
	switch x := v.(type) {
	case json.Number:
		s := x.String()
		if !strings.ContainsAny(s, ".eE") {
			if i, err := x.Int64(); err == nil {
				return i, nil
			}
		}
		if f, err := x.Float64(); err == nil {
			return f, nil
		}
		return s, nil
	case map[string]any:
		return normalizeJSONMap(x, depth)
	case []any:
		if depth > MaxJSONDepth {
			return nil, fmt.Errorf("%w: json nesting depth exceeds %d", ErrInvalidFormat, MaxJSONDepth)
		}
		out := make([]any, len(x))
		for i, item := range x {
			nv, err := normalizeJSONValue(item, depth+1)
			if err != nil {
				return nil, err
			}
			out[i] = nv
		}
		return out, nil
	default:
		return v, nil
	}
}

// ParseTimestamp parses Unix epoch numbers (s/ms/us/ns) or ISO/Huawei/SQL timestamp strings.
func ParseTimestamp(v any) (time.Time, bool) {
	if v == nil {
		return time.Time{}, false
	}
	switch x := v.(type) {
	case time.Time:
		if x.IsZero() {
			return time.Time{}, false
		}
		return x.UTC(), true
	case int64:
		return epochToTime(x), x > 0
	case int:
		return epochToTime(int64(x)), x > 0
	case uint64:
		return epochToTime(int64(x)), x > 0
	case float64:
		if x <= 0 {
			return time.Time{}, false
		}
		if x < 1e11 {
			sec := int64(x)
			nsec := int64((x - float64(sec)) * 1e9)
			return time.Unix(sec, nsec).UTC(), true
		}
		return epochToTime(int64(x)), true
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return epochToTime(i), i > 0
		}
		if f, err := x.Float64(); err == nil {
			return ParseTimestamp(f)
		}
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return time.Time{}, false
		}
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return epochToTime(n), n > 0
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return ParseTimestamp(f)
		}
		layouts := []string{
			time.RFC3339Nano,
			time.RFC3339,
			"20060102T150405Z",
			"20060102T150405",
			"2006-01-02 15:04:05.999999999Z07:00",
			"2006-01-02 15:04:05.999",
			"2006-01-02 15:04:05",
			"2006-01-02T15:04:05",
		}
		for _, layout := range layouts {
			if t, err := time.Parse(layout, s); err == nil {
				return t.UTC(), true
			}
		}
	}
	return time.Time{}, false
}

func epochToTime(n int64) time.Time {
	switch {
	case n >= 1e18:
		return time.Unix(0, n).UTC()
	case n >= 1e15:
		return time.UnixMicro(n).UTC()
	case n >= 1e12:
		return time.UnixMilli(n).UTC()
	default:
		return time.Unix(n, 0).UTC()
	}
}

func asString(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case json.Number:
		return strings.TrimSpace(x.String())
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	default:
		return ""
	}
}

func asUnitsMap(v any) map[string]string {
	m, ok := v.(map[string]any)
	if !ok || len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, val := range m {
		if s := asString(val); s != "" {
			out[strings.TrimSpace(k)] = s
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func firstTimestamp(m map[string]any, keys ...string) (time.Time, bool) {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if t, valid := ParseTimestamp(v); valid {
				return t, true
			}
		}
	}
	return time.Time{}, false
}

func extractFlatFields(m map[string]any, reserved map[string]bool) map[string]any {
	out := make(map[string]any)
	for k, v := range m {
		if reserved[k] || v == nil {
			continue
		}
		out[k] = v
	}
	return out
}
