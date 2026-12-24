package sink

import (
	"encoding/json"
	"fmt"
	"strings"

	"iot-hub/internal/model"
)

// resolveMappingSource extracts a value for a target relational column from either
// a system placeholder ($device_id, $device_ts, etc.) or a Thing Model property / telemetry field.
func resolveMappingSource(source string, ev model.TelemetryEvent, deviceTSVal, recvTSVal any) (any, bool) {
	src := strings.TrimSpace(source)
	if src == "" {
		return nil, false
	}

	if strings.HasPrefix(src, "$") {
		switch strings.ToLower(src) {
		case "$device_id":
			return ev.DeviceID, true
		case "$product_id":
			return ev.ProductID, true
		case "$protocol":
			return ev.Protocol, true
		case "$dedup_key":
			return ev.DedupKey, true
		case "$device_ts":
			return deviceTSVal, true
		case "$recv_ts":
			return recvTSVal, true
		case "$raw_hex":
			return ev.RawHex, true
		case "$topic":
			return ev.Topic, true
		case "$fields_json":
			if len(ev.Fields) == 0 {
				return "{}", true
			}
			b, err := json.Marshal(ev.Fields)
			if err != nil {
				return "{}", true
			}
			return string(b), true
		default:
			return nil, false
		}
	}

	if len(ev.Fields) == 0 {
		return nil, false
	}
	if val, ok := ev.Fields[src]; ok {
		return normalizeRelationalValue(val), true
	}
	for k, val := range ev.Fields {
		if strings.EqualFold(k, src) {
			return normalizeRelationalValue(val), true
		}
	}
	return nil, false
}

// normalizeRelationalValue converts Go/JSON values into scalar values safe for SQL drivers.
func normalizeRelationalValue(v any) any {
	switch val := v.(type) {
	case nil:
		return nil
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, string:
		return val
	case json.Number:
		if i, err := val.Int64(); err == nil {
			return i
		}
		if f, err := val.Float64(); err == nil {
			return f
		}
		return val.String()
	default:
		b, err := json.Marshal(val)
		if err != nil {
			return fmt.Sprintf("%v", val)
		}
		return string(b)
	}
}
