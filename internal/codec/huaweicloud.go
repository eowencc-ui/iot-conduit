package codec

import (
	"strings"
	"time"

	"iot-hub/internal/model"
)

var huaweiReservedKeys = map[string]bool{
	"device_id":     true,
	"device_secret": true,
	"msg_id":        true,
	"message_id":    true,
	"event_time":    true,
	"ts":            true,
	"timestamp":     true,
	"services":      true,
	"units":         true,
	"table":         true,
	"product_id":    true,
	"protocol":      true,
}

// HuaweiCloudCodec decodes Huawei Cloud IoTDA property report messages:
// topic: $oc/devices/{device_id}/sys/properties/report
type HuaweiCloudCodec struct{}

func (c *HuaweiCloudCodec) Name() string { return "huaweicloud" }

func (c *HuaweiCloudCodec) Decode(ctx DecodeContext, payload []byte) ([]model.TelemetryEvent, error) {
	raw := ctx.ParsedMap
	if raw == nil {
		if err := decodeJSONMap(payload, &raw); err != nil {
			return nil, err
		}
	}

	devID := ctx.DeviceID
	if devID == "" && strings.HasPrefix(ctx.Topic, "$oc/devices/") {
		parts := strings.Split(ctx.Topic, "/")
		if len(parts) >= 3 && parts[2] != "" {
			devID = parts[2]
		}
	}
	if devID == "" {
		devID = asString(raw["device_id"])
	}

	msgID := asString(raw["msg_id"])
	if msgID == "" {
		msgID = asString(raw["message_id"])
	}
	topTS, hasTopTS := firstTimestamp(raw, "event_time", "ts", "timestamp")
	topUnits := asUnitsMap(raw["units"])
	tableOverride := asString(raw["table"])
	if tableOverride == "" {
		tableOverride = ctx.TableName
	}

	var events []model.TelemetryEvent
	if svcs, ok := raw["services"].([]any); ok {
		for _, item := range svcs {
			sm, ok := item.(map[string]any)
			if !ok {
				continue
			}
			props, ok := sm["properties"].(map[string]any)
			if !ok || len(props) == 0 {
				continue
			}
			fields := make(map[string]any, len(props))
			for k, v := range props {
				if v != nil {
					fields[k] = v
				}
			}
			if len(fields) == 0 {
				continue
			}
			var devTS time.Time
			if t, ok := firstTimestamp(sm, "event_time", "ts", "timestamp"); ok {
				devTS = t
			} else if hasTopTS {
				devTS = topTS
			}
			units := asUnitsMap(sm["units"])
			if len(units) == 0 {
				units = topUnits
			}
			svcMsgID := asString(sm["msg_id"])
			if svcMsgID == "" {
				svcMsgID = msgID
			}
			events = append(events, model.TelemetryEvent{
				DeviceID:  devID,
				ProductID: ctx.ProductID,
				TableName: tableOverride,
				Protocol:  "huaweicloud",
				Topic:     ctx.Topic,
				MsgID:     svcMsgID,
				DeviceTS:  devTS,
				RecvTS:    ctx.RecvTS,
				Fields:    fields,
				Units:     units,
			})
		}
	}

	if len(events) == 0 {
		fields := extractFlatFields(raw, huaweiReservedKeys)
		if len(fields) == 0 {
			return nil, ErrInvalidFormat
		}
		events = append(events, model.TelemetryEvent{
			DeviceID:  devID,
			ProductID: ctx.ProductID,
			TableName: tableOverride,
			Protocol:  "huaweicloud",
			Topic:     ctx.Topic,
			MsgID:     msgID,
			DeviceTS:  topTS,
			RecvTS:    ctx.RecvTS,
			Fields:    fields,
			Units:     topUnits,
		})
	}

	return events, nil
}
