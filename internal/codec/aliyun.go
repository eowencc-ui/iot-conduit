package codec

import (
	"strings"

	"iot-hub/internal/model"
)

var aliyunReservedKeys = map[string]bool{
	"id":            true,
	"version":       true,
	"method":        true,
	"sys":           true,
	"params":        true,
	"device_id":     true,
	"device_secret": true,
	"ts":            true,
	"timestamp":     true,
	"units":         true,
	"table":         true,
	"product_id":    true,
	"protocol":      true,
}

// AliyunCodec decodes Aliyun LinkKit ThingModel property post payloads:
// topic: /sys/{productKey}/{deviceName}/thing/event/property/post
type AliyunCodec struct{}

func (c *AliyunCodec) Name() string { return "aliyun" }

func (c *AliyunCodec) Decode(ctx DecodeContext, payload []byte) ([]model.TelemetryEvent, error) {
	raw := ctx.ParsedMap
	if raw == nil {
		if err := decodeJSONMap(payload, &raw); err != nil {
			return nil, err
		}
	}

	devID := ctx.DeviceID
	if devID == "" && strings.HasPrefix(ctx.Topic, "/sys/") {
		parts := strings.Split(ctx.Topic, "/")
		if len(parts) >= 4 && parts[3] != "" {
			devID = parts[3]
		}
	}
	if devID == "" {
		devID = asString(raw["device_id"])
	}

	msgID := asString(raw["id"])
	if msgID == "" {
		msgID = asString(raw["msg_id"])
	}
	topTS, _ := firstTimestamp(raw, "ts", "timestamp")
	units := asUnitsMap(raw["units"])
	tableOverride := asString(raw["table"])
	if tableOverride == "" {
		tableOverride = ctx.TableName
	}

	if params, ok := raw["params"].(map[string]any); ok && len(params) > 0 {
		if events, ok := decodeThingModelParams(ctx, params, devID, tableOverride, "aliyun", msgID, topTS, units); ok {
			return events, nil
		}
	}

	fields := extractFlatFields(raw, aliyunReservedKeys)
	if len(fields) == 0 {
		return nil, ErrInvalidFormat
	}
	return []model.TelemetryEvent{{
		DeviceID:  devID,
		ProductID: ctx.ProductID,
		TableName: tableOverride,
		Protocol:  "aliyun",
		Topic:     ctx.Topic,
		MsgID:     msgID,
		DeviceTS:  topTS,
		RecvTS:    ctx.RecvTS,
		Fields:    fields,
		Units:     units,
	}}, nil
}
