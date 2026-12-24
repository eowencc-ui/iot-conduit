package codec

import "iot-hub/internal/model"

// JetLinksCodec decodes JetLinks JSON property payloads:
// {"deviceId":"...","messageId":"...","timestamp":...,"properties":{...}}
type JetLinksCodec struct{}

func (c *JetLinksCodec) Name() string { return "jetlinks" }

func (c *JetLinksCodec) Decode(ctx DecodeContext, payload []byte) ([]model.TelemetryEvent, error) {
	raw := ctx.ParsedMap
	if raw == nil {
		if err := decodeJSONMap(payload, &raw); err != nil {
			return nil, err
		}
	}

	props, ok := raw["properties"].(map[string]any)
	if !ok || len(props) == 0 {
		return nil, ErrInvalidFormat
	}

	fields := make(map[string]any, len(props))
	for k, v := range props {
		if v != nil {
			fields[k] = v
		}
	}
	if len(fields) == 0 {
		return nil, ErrInvalidFormat
	}

	devID := ctx.DeviceID
	if devID == "" {
		devID = asString(raw["deviceId"])
	}
	if devID == "" {
		devID = asString(raw["device_id"])
	}

	msgID := asString(raw["messageId"])
	if msgID == "" {
		msgID = asString(raw["message_id"])
	}
	if msgID == "" {
		msgID = asString(raw["msg_id"])
	}

	devTS, _ := firstTimestamp(raw, "timestamp", "ts")
	tableOverride := asString(raw["table"])
	if tableOverride == "" {
		tableOverride = ctx.TableName
	}

	return []model.TelemetryEvent{{
		DeviceID:  devID,
		ProductID: ctx.ProductID,
		TableName: tableOverride,
		Protocol:  "jetlinks",
		Topic:     ctx.Topic,
		MsgID:     msgID,
		DeviceTS:  devTS,
		RecvTS:    ctx.RecvTS,
		Fields:    fields,
		Units:     asUnitsMap(raw["units"]),
	}}, nil
}
