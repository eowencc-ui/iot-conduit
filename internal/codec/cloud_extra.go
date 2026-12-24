package codec

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"

	"iot-hub/internal/model"
)

var (
	onenetReservedKeys = map[string]bool{
		"id":            true,
		"version":       true,
		"method":        true,
		"sys":           true,
		"params":        true,
		"dp":            true,
		"datastreams":   true,
		"device_id":     true,
		"deviceId":      true,
		"device_secret": true,
		"ts":            true,
		"timestamp":     true,
		"time":          true,
		"units":         true,
		"table":         true,
		"product_id":    true,
		"protocol":      true,
	}
	thingsboardReservedKeys = map[string]bool{
		"device_id":     true,
		"deviceId":      true,
		"device_secret": true,
		"msg_id":        true,
		"message_id":    true,
		"ts":            true,
		"timestamp":     true,
		"values":        true,
		"units":         true,
		"table":         true,
		"product_id":    true,
		"protocol":      true,
	}
	txiotReservedKeys = map[string]bool{
		"method":        true,
		"clientToken":   true,
		"client_token":  true,
		"id":            true,
		"msg_id":        true,
		"timestamp":     true,
		"ts":            true,
		"time":          true,
		"params":        true,
		"device_id":     true,
		"deviceId":      true,
		"device_secret": true,
		"units":         true,
		"table":         true,
		"product_id":    true,
		"protocol":      true,
	}
	ctwingReservedKeys = map[string]bool{
		"device_id":     true,
		"deviceId":      true,
		"IMEI":          true,
		"imei":          true,
		"sn":            true,
		"device_secret": true,
		"msgId":         true,
		"msg_id":        true,
		"messageId":     true,
		"taskId":        true,
		"id":            true,
		"timestamp":     true,
		"ts":            true,
		"time":          true,
		"createTime":    true,
		"eventTime":     true,
		"payload":       true,
		"data":          true,
		"units":         true,
		"table":         true,
		"product_id":    true,
		"protocol":      true,
		"productId":     true,
		"tenantId":      true,
		"messageType":   true,
	}
	developLinkReservedKeys = map[string]bool{
		"device_id":     true,
		"deviceId":      true,
		"devId":         true,
		"sn":            true,
		"device_secret": true,
		"msgId":         true,
		"msg_id":        true,
		"messageId":     true,
		"seq":           true,
		"id":            true,
		"ts":            true,
		"timestamp":     true,
		"time":          true,
		"data":          true,
		"payload":       true,
		"fields":        true,
		"properties":    true,
		"units":         true,
		"table":         true,
		"product_id":    true,
		"protocol":      true,
	}
)

type tsBucket struct {
	ts     time.Time
	fields map[string]any
}

type tsBucketGroup struct {
	order   []int64
	grouped map[int64]*tsBucket
	noTS    map[string]any
}

func newTSBucketGroup() *tsBucketGroup {
	return &tsBucketGroup{
		grouped: make(map[int64]*tsBucket),
		noTS:    make(map[string]any),
	}
}

func (g *tsBucketGroup) add(k string, val any, pt time.Time, hasTS bool) {
	if val == nil {
		return
	}
	if !hasTS {
		g.noTS[k] = val
		return
	}
	key := pt.UTC().UnixMilli()
	b, exists := g.grouped[key]
	if !exists {
		b = &tsBucket{ts: pt.UTC(), fields: make(map[string]any)}
		g.grouped[key] = b
		g.order = append(g.order, key)
	}
	b.fields[k] = val
}

func (g *tsBucketGroup) toEvents(ctx DecodeContext, devID, tableOverride, proto, msgID string, fallbackTS time.Time, units map[string]string) ([]model.TelemetryEvent, bool) {
	if len(g.noTS) > 0 {
		if len(g.order) > 0 {
			b := g.grouped[g.order[0]]
			for k, v := range g.noTS {
				b.fields[k] = v
			}
		} else {
			return []model.TelemetryEvent{{
				DeviceID:  devID,
				ProductID: ctx.ProductID,
				TableName: tableOverride,
				Protocol:  proto,
				Topic:     ctx.Topic,
				MsgID:     msgID,
				DeviceTS:  fallbackTS,
				RecvTS:    ctx.RecvTS,
				Fields:    g.noTS,
				Units:     units,
			}}, true
		}
	}

	if len(g.order) == 0 {
		return nil, false
	}
	events := make([]model.TelemetryEvent, 0, len(g.order))
	for _, key := range g.order {
		b := g.grouped[key]
		if len(b.fields) == 0 {
			continue
		}
		events = append(events, model.TelemetryEvent{
			DeviceID:  devID,
			ProductID: ctx.ProductID,
			TableName: tableOverride,
			Protocol:  proto,
			Topic:     ctx.Topic,
			MsgID:     msgID,
			DeviceTS:  b.ts,
			RecvTS:    ctx.RecvTS,
			Fields:    b.fields,
			Units:     units,
		})
	}
	return events, len(events) > 0
}

func decodeThingModelParams(ctx DecodeContext, params map[string]any, devID, tableOverride, proto, msgID string, fallbackTS time.Time, units map[string]string) ([]model.TelemetryEvent, bool) {
	if len(params) == 0 {
		return nil, false
	}
	g := newTSBucketGroup()
	for k, v := range params {
		if v == nil {
			continue
		}
		if obj, isObj := v.(map[string]any); isObj {
			if val, hasVal := obj["value"]; hasVal {
				pt, hasTS := ParseTimestamp(obj["time"])
				if !hasTS {
					pt, hasTS = ParseTimestamp(obj["ts"])
				}
				g.add(k, val, pt, hasTS)
				continue
			}
		}
		g.add(k, v, time.Time{}, false)
	}
	return g.toEvents(ctx, devID, tableOverride, proto, msgID, fallbackTS, units)
}

func unwrapNestedJSONMap(v any) (map[string]any, bool) {
	switch x := v.(type) {
	case map[string]any:
		if len(x) == 0 {
			return nil, false
		}
		return x, true
	case string:
		s := strings.TrimSpace(x)
		if strings.HasPrefix(s, "{") {
			var m map[string]any
			if err := decodeJSONMap([]byte(s), &m); err == nil && len(m) > 0 {
				return m, true
			}
		}
	}
	return nil, false
}

// OneNETCodec decodes China Mobile OneNET MQTT payloads:
// topics: $sys/{pid}/{device_name}/dp/post/json, $sys/{pid}/{device_name}/thing/property/post, $dp.
// Supports ThingModel (params.{k}.value+time), legacy dp.{k}[].v, datastreams[].datapoints[], and flat JSON.
type OneNETCodec struct{}

func (c *OneNETCodec) Name() string { return "onenet" }

func (c *OneNETCodec) Decode(ctx DecodeContext, payload []byte) ([]model.TelemetryEvent, error) {
	raw := ctx.ParsedMap
	if raw == nil {
		trimmed := bytes.TrimSpace(payload)
		if len(trimmed) > 3 && trimmed[0] != '{' {
			// OneNET $dp binary prefix: 1 byte type + 2 byte length followed by JSON
			if idx := bytes.IndexByte(trimmed, '{'); idx > 0 && idx <= 4 {
				trimmed = trimmed[idx:]
			}
		}
		if err := decodeJSONMap(trimmed, &raw); err != nil {
			return nil, err
		}
	}

	devID := ctx.DeviceID
	if devID == "" && strings.HasPrefix(ctx.Topic, "$sys/") {
		parts := strings.Split(ctx.Topic, "/")
		if len(parts) >= 3 && parts[2] != "" {
			devID = parts[2]
		}
	}
	devID = firstNonEmpty(devID, asString(raw["device_id"]), asString(raw["deviceId"]))
	msgID := firstNonEmpty(asString(raw["id"]), asString(raw["msg_id"]))
	topTS, _ := firstTimestamp(raw, "ts", "timestamp", "time")
	units := asUnitsMap(raw["units"])
	tableOverride := firstNonEmpty(asString(raw["table"]), ctx.TableName)

	// 1. OneNET ThingModel params
	if params, ok := raw["params"].(map[string]any); ok && len(params) > 0 {
		if events, ok := decodeThingModelParams(ctx, params, devID, tableOverride, "onenet", msgID, topTS, units); ok {
			return events, nil
		}
	}

	// 2. Legacy OneNET dp format: {"id":123,"dp":{"temp":[{"v":25.4,"t":1733648400}]}}
	if dp, ok := raw["dp"].(map[string]any); ok && len(dp) > 0 {
		g := newTSBucketGroup()
		for metric, val := range dp {
			if arr, isArr := val.([]any); isArr {
				for _, item := range arr {
					if ptMap, isMap := item.(map[string]any); isMap {
						v, hasV := ptMap["v"]
						if !hasV {
							v = ptMap["value"]
						}
						pt, hasTS := firstTimestamp(ptMap, "t", "ts", "time", "at")
						g.add(metric, v, pt, hasTS)
					} else if item != nil {
						g.add(metric, item, time.Time{}, false)
					}
				}
			} else if val != nil {
				g.add(metric, val, time.Time{}, false)
			}
		}
		if events, ok := g.toEvents(ctx, devID, tableOverride, "onenet", msgID, topTS, units); ok {
			return events, nil
		}
	}

	// 3. OneNET datastreams[].datapoints[] format
	if streams, ok := raw["datastreams"].([]any); ok && len(streams) > 0 {
		g := newTSBucketGroup()
		for _, s := range streams {
			sm, ok := s.(map[string]any)
			if !ok {
				continue
			}
			metric := firstNonEmpty(asString(sm["id"]), asString(sm["name"]))
			if metric == "" {
				continue
			}
			pts, ok := sm["datapoints"].([]any)
			if !ok {
				continue
			}
			for _, p := range pts {
				pm, ok := p.(map[string]any)
				if !ok {
					continue
				}
				v, hasV := pm["value"]
				if !hasV {
					v = pm["v"]
				}
				pt, hasTS := firstTimestamp(pm, "at", "t", "ts", "time")
				g.add(metric, v, pt, hasTS)
			}
		}
		if events, ok := g.toEvents(ctx, devID, tableOverride, "onenet", msgID, topTS, units); ok {
			return events, nil
		}
	}

	// 4. Flat JSON fallback
	fields := extractFlatFields(raw, onenetReservedKeys)
	if len(fields) == 0 {
		return nil, ErrInvalidFormat
	}
	return []model.TelemetryEvent{{
		DeviceID:  devID,
		ProductID: ctx.ProductID,
		TableName: tableOverride,
		Protocol:  "onenet",
		Topic:     ctx.Topic,
		MsgID:     msgID,
		DeviceTS:  topTS,
		RecvTS:    ctx.RecvTS,
		Fields:    fields,
		Units:     units,
	}}, nil
}

// ThingsBoardCodec decodes ThingsBoard MQTT/HTTP telemetry & attribute JSON payloads:
// topics: v1/devices/me/telemetry, v1/devices/me/attributes.
// Supports {"ts":...,"values":{...}}, [{"ts":...,"values":{...}}], and flat JSON.
type ThingsBoardCodec struct{}

func (c *ThingsBoardCodec) Name() string { return "thingsboard" }

func (c *ThingsBoardCodec) Decode(ctx DecodeContext, payload []byte) ([]model.TelemetryEvent, error) {
	if ctx.ParsedMap != nil {
		ev, ok := decodeThingsBoardObj(ctx, ctx.ParsedMap)
		if !ok {
			return nil, ErrInvalidFormat
		}
		return []model.TelemetryEvent{ev}, nil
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
			if ev, ok := decodeThingsBoardObj(ctx, norm); ok {
				events = append(events, ev)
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
	ev, ok := decodeThingsBoardObj(ctx, raw)
	if !ok {
		return nil, ErrInvalidFormat
	}
	return []model.TelemetryEvent{ev}, nil
}

func decodeThingsBoardObj(ctx DecodeContext, raw map[string]any) (model.TelemetryEvent, bool) {
	devID := firstNonEmpty(ctx.DeviceID, asString(raw["device_id"]), asString(raw["deviceId"]))
	msgID := firstNonEmpty(asString(raw["msg_id"]), asString(raw["message_id"]))
	devTS, _ := firstTimestamp(raw, "ts", "timestamp")
	units := asUnitsMap(raw["units"])
	tableOverride := firstNonEmpty(asString(raw["table"]), ctx.TableName)

	var fields map[string]any
	if vals, ok := raw["values"].(map[string]any); ok && len(vals) > 0 {
		fields = make(map[string]any, len(vals))
		for k, v := range vals {
			if v != nil {
				fields[k] = v
			}
		}
	} else {
		fields = extractFlatFields(raw, thingsboardReservedKeys)
	}
	if len(fields) == 0 {
		return model.TelemetryEvent{}, false
	}

	return model.TelemetryEvent{
		DeviceID:  devID,
		ProductID: ctx.ProductID,
		TableName: tableOverride,
		Protocol:  "thingsboard",
		Topic:     ctx.Topic,
		MsgID:     msgID,
		DeviceTS:  devTS,
		RecvTS:    ctx.RecvTS,
		Fields:    fields,
		Units:     units,
	}, true
}

// TxIOTCodec decodes Tencent Cloud IoT Explorer payloads:
// topic: $thing/up/property/{productID}/{deviceName}
// payload: {"method":"report","clientToken":"...","timestamp":...,"params":{...}}
type TxIOTCodec struct{}

func (c *TxIOTCodec) Name() string { return "txiot" }

func (c *TxIOTCodec) Decode(ctx DecodeContext, payload []byte) ([]model.TelemetryEvent, error) {
	raw := ctx.ParsedMap
	if raw == nil {
		if err := decodeJSONMap(payload, &raw); err != nil {
			return nil, err
		}
	}

	devID := ctx.DeviceID
	if devID == "" && strings.HasPrefix(ctx.Topic, "$thing/up/") {
		parts := strings.Split(ctx.Topic, "/")
		// $thing/up/property/{productID}/{deviceName}
		if len(parts) >= 5 && parts[4] != "" {
			devID = parts[4]
		}
	}
	devID = firstNonEmpty(devID, asString(raw["device_id"]), asString(raw["deviceId"]))
	msgID := firstNonEmpty(asString(raw["clientToken"]), asString(raw["client_token"]), asString(raw["msg_id"]), asString(raw["id"]))
	devTS, _ := firstTimestamp(raw, "timestamp", "ts", "time")
	units := asUnitsMap(raw["units"])
	tableOverride := firstNonEmpty(asString(raw["table"]), ctx.TableName)

	if params, ok := raw["params"].(map[string]any); ok && len(params) > 0 {
		if events, ok := decodeThingModelParams(ctx, params, devID, tableOverride, "txiot", msgID, devTS, units); ok {
			return events, nil
		}
	}

	fields := extractFlatFields(raw, txiotReservedKeys)
	if len(fields) == 0 {
		return nil, ErrInvalidFormat
	}
	return []model.TelemetryEvent{{
		DeviceID:  devID,
		ProductID: ctx.ProductID,
		TableName: tableOverride,
		Protocol:  "txiot",
		Topic:     ctx.Topic,
		MsgID:     msgID,
		DeviceTS:  devTS,
		RecvTS:    ctx.RecvTS,
		Fields:    fields,
		Units:     units,
	}}, nil
}

// CTWingCodec decodes China Telecom CTWing / AEP payloads:
// topics: ctwing/{device_id}/..., aep/..., up/data, devices/{device_id}/telemetry.
type CTWingCodec struct{}

func (c *CTWingCodec) Name() string { return "ctwing" }

func (c *CTWingCodec) Decode(ctx DecodeContext, payload []byte) ([]model.TelemetryEvent, error) {
	raw := ctx.ParsedMap
	if raw == nil {
		if err := decodeJSONMap(payload, &raw); err != nil {
			return nil, err
		}
	}

	devID := ctx.DeviceID
	if devID == "" {
		switch {
		case strings.HasPrefix(ctx.Topic, "ctwing/"):
			parts := strings.Split(ctx.Topic, "/")
			if len(parts) >= 2 && parts[1] != "" {
				devID = parts[1]
			}
		case strings.HasPrefix(ctx.Topic, "devices/"):
			parts := strings.Split(ctx.Topic, "/")
			if len(parts) >= 2 && parts[1] != "" {
				devID = parts[1]
			}
		}
	}
	devID = firstNonEmpty(devID, asString(raw["deviceId"]), asString(raw["device_id"]), asString(raw["IMEI"]), asString(raw["imei"]), asString(raw["sn"]))
	msgID := firstNonEmpty(asString(raw["msgId"]), asString(raw["msg_id"]), asString(raw["messageId"]), asString(raw["taskId"]), asString(raw["id"]))
	devTS, _ := firstTimestamp(raw, "timestamp", "ts", "time", "eventTime", "createTime")
	units := asUnitsMap(raw["units"])
	tableOverride := firstNonEmpty(asString(raw["table"]), ctx.TableName)

	var fields map[string]any
	if m, ok := unwrapNestedJSONMap(raw["payload"]); ok {
		fields = m
	} else if m, ok := unwrapNestedJSONMap(raw["data"]); ok {
		fields = m
	} else if dataVal, hasData := raw["data"]; hasData {
		extracted, u := extractMetricContainer(dataVal)
		fields = extracted
		units = mergeUnits(u, units)
	}
	if len(fields) == 0 {
		fields = extractFlatFields(raw, ctwingReservedKeys)
	}
	if len(fields) == 0 {
		return nil, ErrInvalidFormat
	}

	return []model.TelemetryEvent{{
		DeviceID:  devID,
		ProductID: ctx.ProductID,
		TableName: tableOverride,
		Protocol:  "ctwing",
		Topic:     ctx.Topic,
		MsgID:     msgID,
		DeviceTS:  devTS,
		RecvTS:    ctx.RecvTS,
		Fields:    fields,
		Units:     units,
	}}, nil
}

// DevelopLinkCodec decodes DevelopLink / DevelopLink-IOT-NEW / DevelopLink-NEW-TCP JSON payloads.
type DevelopLinkCodec struct{}

func (c *DevelopLinkCodec) Name() string { return "developlink" }

func (c *DevelopLinkCodec) Decode(ctx DecodeContext, payload []byte) ([]model.TelemetryEvent, error) {
	raw := ctx.ParsedMap
	if raw == nil {
		if err := decodeJSONMap(payload, &raw); err != nil {
			return nil, err
		}
	}

	devID := firstNonEmpty(ctx.DeviceID, asString(raw["deviceId"]), asString(raw["device_id"]), asString(raw["sn"]), asString(raw["devId"]))
	msgID := firstNonEmpty(asString(raw["msgId"]), asString(raw["msg_id"]), asString(raw["messageId"]), asString(raw["seq"]), asString(raw["id"]))
	devTS, _ := firstTimestamp(raw, "ts", "timestamp", "time")
	units := asUnitsMap(raw["units"])
	tableOverride := firstNonEmpty(asString(raw["table"]), ctx.TableName)

	var fields map[string]any
	for _, containerKey := range []string{"data", "payload", "fields", "properties"} {
		v, exists := raw[containerKey]
		if !exists || v == nil {
			continue
		}
		if m, ok := unwrapNestedJSONMap(v); ok {
			fields = m
			break
		}
		extracted, u := extractMetricContainer(v)
		if len(extracted) > 0 {
			fields = extracted
			units = mergeUnits(u, units)
			break
		}
	}
	if len(fields) == 0 {
		fields = extractFlatFields(raw, developLinkReservedKeys)
	}
	if len(fields) == 0 {
		return nil, ErrInvalidFormat
	}

	return []model.TelemetryEvent{{
		DeviceID:  devID,
		ProductID: ctx.ProductID,
		TableName: tableOverride,
		Protocol:  "developlink",
		Topic:     ctx.Topic,
		MsgID:     msgID,
		DeviceTS:  devTS,
		RecvTS:    ctx.RecvTS,
		Fields:    fields,
		Units:     units,
	}}, nil
}
