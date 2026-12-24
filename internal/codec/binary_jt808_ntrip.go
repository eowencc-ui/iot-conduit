package codec

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"iot-hub/internal/model"
)

var (
	ErrInvalidJT808Checksum = errors.New("jt808: invalid checksum")
	ErrInvalidJT808Frame    = errors.New("jt808: invalid frame")
	ErrInvalidNMEA          = errors.New("ntrip: invalid GPGGA sentence")
	beijingZone             = time.FixedZone("CST", 8*3600)
)

// JT808Frame represents a parsed JT/T 808 binary protocol frame.
type JT808Frame struct {
	MsgID       uint16
	BodyProps   uint16
	PhoneBCD    []byte // raw 6-byte BCD phone
	Phone       string // 12-digit BCD string
	Seq         uint16
	SubpkgTotal uint16
	SubpkgIdx   uint16
	Body        []byte
}

// BinaryJT808NTRIPCodec decodes JT/T 808 binary frames, NTRIP NMEA $GPGGA sentences,
// and falls back to raw_hex telemetry for opaque binary payloads.
type BinaryJT808NTRIPCodec struct{}

func (c *BinaryJT808NTRIPCodec) Name() string { return "binary_jt808_ntrip" }

func (c *BinaryJT808NTRIPCodec) Decode(ctx DecodeContext, payload []byte) ([]model.TelemetryEvent, error) {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 {
		return nil, ErrEmptyPayload
	}

	// 1. JT/T 808 binary frame (0x7e ... 0x7e)
	if isJT808Frame(trimmed) {
		ev, err := decodeJT808Event(ctx, trimmed)
		if err != nil {
			return nil, err
		}
		return []model.TelemetryEvent{ev}, nil
	}

	// 2. NTRIP NMEA $GPGGA / $GNGGA sentence
	if isNMEAGGA(trimmed) {
		ev, err := decodeNMEAGGAEvent(ctx, string(trimmed))
		if err != nil {
			return nil, err
		}
		return []model.TelemetryEvent{ev}, nil
	}

	// 3. Raw binary hex fallback
	hexStr := hex.EncodeToString(payload)
	proto := firstNonEmpty(ctx.ProtocolHint, "raw")
	return []model.TelemetryEvent{{
		DeviceID:  ctx.DeviceID,
		ProductID: ctx.ProductID,
		TableName: ctx.TableName,
		Protocol:  proto,
		Topic:     ctx.Topic,
		RecvTS:    ctx.RecvTS,
		RawHex:    hexStr,
		Fields: map[string]any{
			"raw_hex": hexStr,
		},
	}}, nil
}

func isJT808Frame(b []byte) bool {
	return len(b) >= 15 && b[0] == 0x7e && b[len(b)-1] == 0x7e
}

func isNMEAGGA(b []byte) bool {
	s := strings.TrimSpace(string(b))
	if !strings.HasPrefix(s, "$") {
		return false
	}
	comma := strings.IndexByte(s, ',')
	if comma <= 3 {
		return false
	}
	return strings.HasSuffix(strings.ToUpper(s[:comma]), "GGA")
}

// ParseJT808Frame unescapes a raw 0x7e-delimited JT808 frame, verifies the XOR checksum,
// and parses the header and body.
func ParseJT808Frame(raw []byte) (*JT808Frame, error) {
	if !isJT808Frame(raw) {
		return nil, ErrInvalidJT808Frame
	}
	inner := raw[1 : len(raw)-1]
	unescaped, err := jt808Unescape(inner)
	if err != nil {
		return nil, err
	}
	if len(unescaped) < 13 { // 12B header + 1B checksum
		return nil, ErrInvalidJT808Frame
	}

	data := unescaped[:len(unescaped)-1]
	expectedCS := unescaped[len(unescaped)-1]
	var actualCS byte
	for _, b := range data {
		actualCS ^= b
	}
	if actualCS != expectedCS {
		return nil, ErrInvalidJT808Checksum
	}

	msgID := binary.BigEndian.Uint16(data[0:2])
	bodyProps := binary.BigEndian.Uint16(data[2:4])
	phoneBCD := make([]byte, 6)
	copy(phoneBCD, data[4:10])
	seq := binary.BigEndian.Uint16(data[10:12])

	bodyOffset := 12
	var subTotal, subIdx uint16
	if bodyProps&0x2000 != 0 {
		if len(data) < 16 {
			return nil, ErrInvalidJT808Frame
		}
		subTotal = binary.BigEndian.Uint16(data[12:14])
		subIdx = binary.BigEndian.Uint16(data[14:16])
		bodyOffset = 16
	}

	bodyLen := int(bodyProps & 0x03ff)
	if len(data)-bodyOffset < bodyLen {
		return nil, ErrInvalidJT808Frame
	}
	body := make([]byte, bodyLen)
	copy(body, data[bodyOffset:bodyOffset+bodyLen])

	return &JT808Frame{
		MsgID:       msgID,
		BodyProps:   bodyProps,
		PhoneBCD:    phoneBCD,
		Phone:       hex.EncodeToString(phoneBCD),
		Seq:         seq,
		SubpkgTotal: subTotal,
		SubpkgIdx:   subIdx,
		Body:        body,
	}, nil
}

func jt808Unescape(in []byte) ([]byte, error) {
	out := make([]byte, 0, len(in))
	for i := 0; i < len(in); i++ {
		if in[i] == 0x7d {
			if i+1 >= len(in) {
				return nil, ErrInvalidJT808Frame
			}
			switch in[i+1] {
			case 0x01:
				out = append(out, 0x7d)
			case 0x02:
				out = append(out, 0x7e)
			default:
				return nil, ErrInvalidJT808Frame
			}
			i++
		} else {
			out = append(out, in[i])
		}
	}
	return out, nil
}

func jt808Escape(in []byte) []byte {
	out := make([]byte, 0, len(in)+8)
	for _, b := range in {
		switch b {
		case 0x7e:
			out = append(out, 0x7d, 0x02)
		case 0x7d:
			out = append(out, 0x7d, 0x01)
		default:
			out = append(out, b)
		}
	}
	return out
}

// BuildJT808Ack builds a JT/T 808 0x8001 platform general acknowledgement packet.
// result: 0=success/confirm, 1=failure, 2=message error, 3=unsupported.
func BuildJT808Ack(phoneBCD []byte, respSeq, ackSeq, ackMsgID uint16, result byte) []byte {
	var phone [6]byte
	if len(phoneBCD) >= 6 {
		copy(phone[:], phoneBCD[len(phoneBCD)-6:])
	} else if len(phoneBCD) > 0 {
		copy(phone[6-len(phoneBCD):], phoneBCD)
	}

	raw := make([]byte, 12+5+1)
	binary.BigEndian.PutUint16(raw[0:2], 0x8001)
	binary.BigEndian.PutUint16(raw[2:4], 5)
	copy(raw[4:10], phone[:])
	binary.BigEndian.PutUint16(raw[10:12], respSeq)
	binary.BigEndian.PutUint16(raw[12:14], ackSeq)
	binary.BigEndian.PutUint16(raw[14:16], ackMsgID)
	raw[16] = result

	var cs byte
	for i := 0; i < 17; i++ {
		cs ^= raw[i]
	}
	raw[17] = cs

	escaped := jt808Escape(raw)
	frame := make([]byte, 0, len(escaped)+2)
	frame = append(frame, 0x7e)
	frame = append(frame, escaped...)
	frame = append(frame, 0x7e)
	return frame
}

// PhoneStringToBCD converts a numeric terminal phone string into 6-byte BCD.
func PhoneStringToBCD(phone string) []byte {
	clean := strings.TrimSpace(phone)
	if len(clean) > 12 {
		clean = clean[len(clean)-12:]
	}
	for len(clean) < 12 {
		clean = "0" + clean
	}
	b, err := hex.DecodeString(clean)
	if err != nil || len(b) != 6 {
		return make([]byte, 6)
	}
	return b
}

func decodeJT808Event(ctx DecodeContext, raw []byte) (model.TelemetryEvent, error) {
	f, err := ParseJT808Frame(raw)
	if err != nil {
		return model.TelemetryEvent{}, err
	}

	devID := firstNonEmpty(ctx.DeviceID, f.Phone)
	tableName := firstNonEmpty(ctx.TableName, "vehicle_gps")
	hexStr := hex.EncodeToString(raw)

	fields := map[string]any{
		"jt808_msg_id": fmt.Sprintf("0x%04x", f.MsgID),
	}
	var units map[string]string
	var devTS time.Time

	switch f.MsgID {
	case 0x0200:
		if len(f.Body) < 28 {
			return model.TelemetryEvent{}, ErrInvalidJT808Frame
		}
		alarmFlag := binary.BigEndian.Uint32(f.Body[0:4])
		statusFlag := binary.BigEndian.Uint32(f.Body[4:8])
		latRaw := binary.BigEndian.Uint32(f.Body[8:12])
		lngRaw := binary.BigEndian.Uint32(f.Body[12:16])
		alt := int16(binary.BigEndian.Uint16(f.Body[16:18]))
		speedRaw := binary.BigEndian.Uint16(f.Body[18:20])
		dir := binary.BigEndian.Uint16(f.Body[20:22])

		lat := float64(latRaw) / 1e6
		if statusFlag&(1<<2) != 0 {
			lat = -lat
		}
		lng := float64(lngRaw) / 1e6
		if statusFlag&(1<<3) != 0 {
			lng = -lng
		}
		speed := float64(speedRaw) / 10.0

		if ts, ok := parseBCDTimestamp(f.Body[22:28]); ok {
			devTS = ts
		}

		fields["lat"] = lat
		fields["lng"] = lng
		fields["altitude"] = float64(alt)
		fields["speed"] = speed
		fields["direction"] = float64(dir)
		fields["alarm_flag"] = int64(alarmFlag)
		fields["status_flag"] = int64(statusFlag)
		units = map[string]string{
			"lat":       "deg",
			"lng":       "deg",
			"altitude":  "m",
			"speed":     "km/h",
			"direction": "deg",
		}
	case 0x0102:
		fields["auth_code"] = string(f.Body)
	default:
		fields["raw_hex"] = hexStr
	}

	return model.TelemetryEvent{
		DeviceID:  devID,
		ProductID: ctx.ProductID,
		TableName: tableName,
		Protocol:  "jt808",
		Topic:     ctx.Topic,
		MsgID:     strconv.Itoa(int(f.Seq)),
		DeviceTS:  devTS,
		RecvTS:    ctx.RecvTS,
		Fields:    fields,
		Units:     units,
		RawHex:    hexStr,
	}, nil
}

func parseBCDTimestamp(b []byte) (time.Time, bool) {
	if len(b) < 6 {
		return time.Time{}, false
	}
	vals := make([]int, 6)
	for i := 0; i < 6; i++ {
		hi := int(b[i] >> 4)
		lo := int(b[i] & 0x0f)
		if hi > 9 || lo > 9 {
			return time.Time{}, false
		}
		vals[i] = hi*10 + lo
	}
	if vals[1] < 1 || vals[1] > 12 || vals[2] < 1 || vals[2] > 31 ||
		vals[3] > 23 || vals[4] > 59 || vals[5] > 59 {
		return time.Time{}, false
	}
	t := time.Date(2000+vals[0], time.Month(vals[1]), vals[2], vals[3], vals[4], vals[5], 0, beijingZone)
	return t.UTC(), true
}

func decodeNMEAGGAEvent(ctx DecodeContext, sentence string) (model.TelemetryEvent, error) {
	s := strings.TrimSpace(sentence)
	if star := strings.IndexByte(s, '*'); star >= 0 {
		if star+3 > len(s) {
			return model.TelemetryEvent{}, ErrInvalidNMEA
		}
		expectedHex := strings.ToUpper(s[star+1 : star+3])
		var cs byte
		for i := 1; i < star; i++ {
			cs ^= s[i]
		}
		if fmt.Sprintf("%02X", cs) != expectedHex {
			return model.TelemetryEvent{}, ErrInvalidNMEA
		}
		s = s[:star]
	}

	parts := strings.Split(s, ",")
	if len(parts) < 10 || !strings.HasSuffix(strings.ToUpper(parts[0]), "GGA") {
		return model.TelemetryEvent{}, ErrInvalidNMEA
	}

	lat, ok1 := nmeaToDecimal(parts[2], parts[3])
	lng, ok2 := nmeaToDecimal(parts[4], parts[5])
	if !ok1 || !ok2 {
		return model.TelemetryEvent{}, ErrInvalidNMEA
	}

	fields := map[string]any{
		"lat": lat,
		"lng": lng,
	}
	if parts[6] != "" {
		if fix, err := strconv.ParseInt(parts[6], 10, 64); err == nil {
			fields["fix_quality"] = fix
		}
	}
	if parts[7] != "" {
		if sats, err := strconv.ParseInt(parts[7], 10, 64); err == nil {
			fields["satellites"] = sats
		}
	}
	if parts[8] != "" {
		if hdop, err := strconv.ParseFloat(parts[8], 64); err == nil {
			fields["hdop"] = hdop
		}
	}
	if parts[9] != "" {
		if alt, err := strconv.ParseFloat(parts[9], 64); err == nil {
			fields["altitude"] = alt
		}
	}

	var devTS time.Time
	if len(parts[1]) >= 6 {
		if hh, err1 := strconv.Atoi(parts[1][0:2]); err1 == nil {
			if mm, err2 := strconv.Atoi(parts[1][2:4]); err2 == nil {
				if ss, err3 := strconv.ParseFloat(parts[1][4:], 64); err3 == nil {
					sec := int(ss)
					nsec := int((ss - float64(sec)) * 1e9)
					ref := ctx.RecvTS
					if ref.IsZero() {
						ref = time.Now().UTC()
					}
					devTS = time.Date(ref.Year(), ref.Month(), ref.Day(), hh, mm, sec, nsec, time.UTC)
				}
			}
		}
	}

	return model.TelemetryEvent{
		DeviceID:  ctx.DeviceID,
		ProductID: ctx.ProductID,
		TableName: firstNonEmpty(ctx.TableName, "vehicle_gps"),
		Protocol:  "ntrip",
		Topic:     ctx.Topic,
		DeviceTS:  devTS,
		RecvTS:    ctx.RecvTS,
		Fields:    fields,
		Units: map[string]string{
			"lat":      "deg",
			"lng":      "deg",
			"altitude": "m",
		},
	}, nil
}

func nmeaToDecimal(val, hemi string) (float64, bool) {
	if len(val) < 4 {
		return 0, false
	}
	dot := strings.IndexByte(val, '.')
	if dot < 2 {
		return 0, false
	}
	degLen := dot - 2
	deg, err1 := strconv.ParseFloat(val[:degLen], 64)
	min, err2 := strconv.ParseFloat(val[degLen:], 64)
	if err1 != nil || err2 != nil {
		return 0, false
	}
	dec := deg + min/60.0
	if hemi == "S" || hemi == "W" {
		dec = -dec
	}
	return dec, true
}
