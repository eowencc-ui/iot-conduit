package codec

import (
	"bytes"
	"encoding/json"
	"time"

	"iot-hub/internal/model"
)

var stdReservedKeys = map[string]bool{
	"device_id":     true,
	"device_secret": true,
	"protocol":      true,
	"table":         true,
	"product_id":    true,
	"targets":       true,
	"bucket":        true,
	"ts":            true,
	"timestamp":     true,
	"time":          true,
	"msg_id":        true,
	"message_id":    true,
	"id":            true,
	"tags":          true,
	"fields":        true,
	"points":        true,
	"units":         true,
	"raw_hex":       true,
}

// MQTTStdCodec decodes standard MQTT/HTTP/TCP/UDP JSON, SmartIOT (devId/data), and UniLINK (sn/metrics).
type MQTTStdCodec struct{}

func (c *MQTTStdCodec) Name() string { return "mqtt_std" }

func (c *MQTTStdCodec) Decode(ctx DecodeContext, payload []byte) ([]model.TelemetryEvent, error) {
	if ctx.ParsedMap != nil {
		return c.decodeObject(ctx, ctx.ParsedMap)
	}

	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 {
		return nil, ErrEmptyPayload
	}

	if trimmed[0] == '[' {
		var arr []any
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		if err := dec.Decode(&arr); err != nil {
			return nil, err
		}
		var events []model.TelemetryEvent
		for _, item := range arr {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			norm, normErr := normalizeJSONMap(m, 2)
			if normErr != nil {
				return nil, normErr
			}
			if evs, decErr := c.decodeObject(ctx, norm); decErr == nil {
				events = append(events, evs...)
			}
		}
		if len(events) == 0 {
			return nil, ErrInvalidFormat
		}
		return events, nil
	}

	var raw map[string]any
	if err := decodeJSONMap(trimmed, &raw); err != nil {
		return nil, err
	}
	return c.decodeObject(ctx, raw)
}

func (c *MQTTStdCodec) decodeObject(ctx DecodeContext, raw map[string]any) ([]model.TelemetryEvent, error) {

	// 1. SmartIOT format: {"devId": "...", "data": {...} or [...], "time"/"ts": ...}
	if devID := asString(raw["devId"]); devID != "" {
		if dataVal, hasData := raw["data"]; hasData {
			fields, units := extractMetricContainer(dataVal)
			if len(fields) > 0 {
				if ctx.DeviceID != "" {
					devID = ctx.DeviceID
				}
				if u := asUnitsMap(raw["units"]); len(u) > 0 {
					units = mergeUnits(units, u)
				}
				devTS, _ := firstTimestamp(raw, "ts", "timestamp", "time")
				msgID := firstNonEmpty(asString(raw["msgId"]), asString(raw["msg_id"]), asString(raw["id"]))
				proto := firstNonEmpty(ctx.ProtocolHint, asString(raw["protocol"]), "smartiot")
				return []model.TelemetryEvent{{
					DeviceID:  devID,
					ProductID: firstNonEmpty(ctx.ProductID, asString(raw["product_id"])),
					TableName: firstNonEmpty(asString(raw["table"]), ctx.TableName),
					Protocol:  proto,
					Topic:     ctx.Topic,
					MsgID:     msgID,
					DeviceTS:  devTS,
					RecvTS:    ctx.RecvTS,
					Fields:    fields,
					Units:     units,
				}}, nil
			}
		}
	}

	// 2. UniLINK format: {"sn": "...", "metrics": {...} or [...], "ts": ...}
	if sn := asString(raw["sn"]); sn != "" {
		if metricsVal, hasMetrics := raw["metrics"]; hasMetrics {
			fields, units := extractMetricContainer(metricsVal)
			if len(fields) > 0 {
				devID := firstNonEmpty(ctx.DeviceID, sn)
				if u := asUnitsMap(raw["units"]); len(u) > 0 {
					units = mergeUnits(units, u)
				}
				devTS, _ := firstTimestamp(raw, "ts", "timestamp", "time")
				msgID := firstNonEmpty(asString(raw["msg_id"]), asString(raw["seq"]), asString(raw["id"]))
				proto := firstNonEmpty(ctx.ProtocolHint, asString(raw["protocol"]), "unilink")
				return []model.TelemetryEvent{{
					DeviceID:  devID,
					ProductID: firstNonEmpty(ctx.ProductID, asString(raw["product_id"])),
					TableName: firstNonEmpty(asString(raw["table"]), ctx.TableName),
					Protocol:  proto,
					Topic:     ctx.Topic,
					MsgID:     msgID,
					DeviceTS:  devTS,
					RecvTS:    ctx.RecvTS,
					Fields:    fields,
					Units:     units,
				}}, nil
			}
		}
	}

	// 3. Standard JSON (single point or points[] batch)
	devID := firstNonEmpty(ctx.DeviceID, asString(raw["device_id"]))
	proto := firstNonEmpty(asString(raw["protocol"]), ctx.ProtocolHint, "mqtt")
	tableName := firstNonEmpty(asString(raw["table"]), ctx.TableName)
	productID := firstNonEmpty(ctx.ProductID, asString(raw["product_id"]))
	baseUnits := asUnitsMap(raw["units"])
	baseMsgID := firstNonEmpty(asString(raw["msg_id"]), asString(raw["message_id"]), asString(raw["id"]))
	baseTS, _ := firstTimestamp(raw, "ts", "timestamp", "time")

	if pts, ok := raw["points"].([]any); ok && len(pts) > 0 {
		events := make([]model.TelemetryEvent, 0, len(pts))
		for _, item := range pts {
			pm, ok := item.(map[string]any)
			if !ok {
				continue
			}
			fields := extractStdFields(pm)
			if len(fields) == 0 {
				continue
			}
			ptTS, hasPT := firstTimestamp(pm, "ts", "timestamp", "time")
			if !hasPT {
				ptTS = baseTS
			}
			ptMsgID := firstNonEmpty(asString(pm["msg_id"]), asString(pm["message_id"]), baseMsgID)
			ptUnits := mergeUnits(baseUnits, asUnitsMap(pm["units"]))
			events = append(events, model.TelemetryEvent{
				DeviceID:  firstNonEmpty(devID, asString(pm["device_id"])),
				ProductID: productID,
				TableName: firstNonEmpty(asString(pm["table"]), tableName),
				Protocol:  proto,
				Topic:     ctx.Topic,
				MsgID:     ptMsgID,
				DeviceTS:  ptTS,
				RecvTS:    ctx.RecvTS,
				Fields:    fields,
				Units:     ptUnits,
			})
		}
		if len(events) == 0 {
			return nil, ErrInvalidFormat
		}
		return events, nil
	}

	fields := extractStdFields(raw)
	if len(fields) == 0 {
		return nil, ErrInvalidFormat
	}
	var devTS time.Time = baseTS
	return []model.TelemetryEvent{{
		DeviceID:  devID,
		ProductID: productID,
		TableName: tableName,
		Protocol:  proto,
		Topic:     ctx.Topic,
		MsgID:     baseMsgID,
		DeviceTS:  devTS,
		RecvTS:    ctx.RecvTS,
		Fields:    fields,
		Units:     baseUnits,
	}}, nil
}

func extractStdFields(m map[string]any) map[string]any {
	if nested, ok := m["fields"].(map[string]any); ok && len(nested) > 0 {
		out := make(map[string]any, len(nested))
		for k, v := range nested {
			if v != nil {
				out[k] = v
			}
		}
		return out
	}
	return extractFlatFields(m, stdReservedKeys)
}

func extractMetricContainer(v any) (map[string]any, map[string]string) {
	fields := make(map[string]any)
	var units map[string]string

	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			if val != nil {
				fields[k] = val
			}
		}
	case []any:
		for _, item := range x {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			key := firstNonEmpty(asString(m["key"]), asString(m["name"]), asString(m["id"]), asString(m["code"]))
			if key == "" {
				continue
			}
			val, hasVal := m["value"]
			if !hasVal {
				val = m["val"]
			}
			if val != nil {
				fields[key] = val
			}
			if u := asString(m["unit"]); u != "" {
				if units == nil {
					units = make(map[string]string)
				}
				units[key] = u
			}
		}
	}
	return fields, units
}

func mergeUnits(base, extra map[string]string) map[string]string {
	if len(base) == 0 && len(extra) == 0 {
		return nil
	}
	out := make(map[string]string, len(base)+len(extra))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

func firstNonEmpty(vals ...string) string {
	for _, s := range vals {
		if s != "" {
			return s
		}
	}
	return ""
}
