package codec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestRegistryDecode_MajorProtocols(t *testing.T) {
	reg := NewRegistry()
	now := time.Date(2026, 12, 9, 8, 0, 0, 0, time.UTC)

	t.Run("mqtt_std_batch_points", func(t *testing.T) {
		payload := []byte(`{"device_id":"d1","msg_id":"pkt-1","ts":1765267200,"points":[{"temp":21.5},{"temp":22.5,"msg_id":"p2"}]}`)
		evs, err := reg.Decode(DecodeContext{ProtocolHint: "http", RecvTS: now}, payload)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if len(evs) != 2 {
			t.Fatalf("expected 2 events, got %d", len(evs))
		}
		if evs[0].Fields["temp"] != 21.5 || evs[0].MsgID != "pkt-1" || evs[1].MsgID != "p2" {
			t.Fatalf("unexpected events: %+v", evs)
		}
		if evs[0].DedupKey == evs[1].DedupKey {
			t.Fatalf("expected distinct dedup keys for batch items")
		}
	})

	t.Run("smartiot_and_unilink", func(t *testing.T) {
		smart := []byte(`{"devId":"s1","data":[{"key":"temp","value":26.1,"unit":"C"}],"ts":1765267200}`)
		evs, err := reg.Decode(DecodeContext{RecvTS: now}, smart)
		if err != nil || len(evs) != 1 || evs[0].DeviceID != "s1" || evs[0].Units["temp"] != "C" {
			t.Fatalf("smartiot decode mismatch: evs=%+v err=%v", evs, err)
		}

		uni := []byte(`{"sn":"u1","metrics":{"hum":55},"ts":1765267200}`)
		evs2, err := reg.Decode(DecodeContext{RecvTS: now}, uni)
		if err != nil || len(evs2) != 1 || evs2[0].DeviceID != "u1" || evs2[0].Fields["hum"] != int64(55) {
			t.Fatalf("unilink decode mismatch: evs=%+v err=%v", evs2, err)
		}
	})

	t.Run("huaweicloud_aliyun_jetlinks_txiot_ctwing_developlink", func(t *testing.T) {
		cases := []struct {
			name    string
			topic   string
			payload string
			wantDev string
			wantKey string
		}{
			{
				name:    "huaweicloud",
				topic:   "$oc/devices/hw1/sys/properties/report",
				payload: `{"services":[{"properties":{"temp":24.2}}]}`,
				wantDev: "hw1",
				wantKey: "temp",
			},
			{
				name:    "aliyun",
				topic:   "/sys/pk1/ali1/thing/event/property/post",
				payload: `{"id":"101","params":{"voltage":{"value":220.5,"time":1765267200000}}}`,
				wantDev: "ali1",
				wantKey: "voltage",
			},
			{
				name:    "jetlinks",
				topic:   "jetlinks/jl1/properties",
				payload: `{"deviceId":"jl1","messageId":"m1","timestamp":1765267200000,"properties":{"power":88}}`,
				wantDev: "jl1",
				wantKey: "power",
			},
			{
				name:    "txiot",
				topic:   "$thing/up/property/pk1/tx1",
				payload: `{"method":"report","clientToken":"ct1","timestamp":1765267200,"params":{"pressure":101.3}}`,
				wantDev: "tx1",
				wantKey: "pressure",
			},
			{
				name:    "ctwing",
				topic:   "ctwing/ct1/data",
				payload: `{"msgId":"c1","data":{"pm25":12}}`,
				wantDev: "ct1",
				wantKey: "pm25",
			},
			{
				name:    "developlink",
				topic:   "custom/dl",
				payload: `{"deviceId":"dl1","msgId":"d1","data":{"current":3.5}}`,
				wantDev: "dl1",
				wantKey: "current",
			},
		}
		for _, tc := range cases {
			var explicit string
			if tc.name == "developlink" {
				explicit = "developlink"
			}
			evs, err := reg.Decode(DecodeContext{
				Topic:         tc.topic,
				ExplicitCodec: explicit,
				RecvTS:        now,
			}, []byte(tc.payload))
			if err != nil {
				t.Fatalf("%s decode failed: %v", tc.name, err)
			}
			if len(evs) != 1 || evs[0].DeviceID != tc.wantDev || evs[0].Fields[tc.wantKey] == nil {
				t.Fatalf("%s unexpected event: %+v", tc.name, evs)
			}
		}
	})

	t.Run("onenet_dp_binary_prefix_and_thingsboard_array", func(t *testing.T) {
		dpBody := []byte(`{"id":7,"dp":{"temp":[{"v":23.4,"t":1765267200}]}}`)
		dpPayload := append([]byte{0x01, 0x00, byte(len(dpBody))}, dpBody...)
		evs, err := reg.Decode(DecodeContext{Topic: "$dp", RecvTS: now}, dpPayload)
		if err != nil || len(evs) != 1 || evs[0].Fields["temp"] != 23.4 {
			t.Fatalf("onenet $dp decode failed: evs=%+v err=%v", evs, err)
		}

		tbArray := []byte(`[{"ts":1765267200000,"values":{"a":1}},{"ts":1765267201000,"values":{"a":2}}]`)
		tbEvs, err := reg.Decode(DecodeContext{Topic: "v1/devices/me/telemetry", DeviceID: "tb1", RecvTS: now}, tbArray)
		if err != nil || len(tbEvs) != 2 || tbEvs[1].Fields["a"] != int64(2) {
			t.Fatalf("thingsboard array decode failed: evs=%+v err=%v", tbEvs, err)
		}
	})

	t.Run("jt808_ntrip_and_raw_hex", func(t *testing.T) {
		body := make([]byte, 28)
		binary.BigEndian.PutUint32(body[8:12], 31230416)
		binary.BigEndian.PutUint32(body[12:16], 121473701)
		binary.BigEndian.PutUint16(body[18:20], 655)
		copy(body[22:28], []byte{0x26, 0x12, 0x09, 0x08, 0x00, 0x00})
		rawHeader := make([]byte, 12+len(body))
		binary.BigEndian.PutUint16(rawHeader[0:2], 0x0200)
		binary.BigEndian.PutUint16(rawHeader[2:4], uint16(len(body)))
		copy(rawHeader[4:10], PhoneStringToBCD("013900000001"))
		binary.BigEndian.PutUint16(rawHeader[10:12], 9)
		copy(rawHeader[12:], body)
		var cs byte
		for _, b := range rawHeader {
			cs ^= b
		}
		rawHeader = append(rawHeader, cs)
		frame := append([]byte{0x7e}, jt808Escape(rawHeader)...)
		frame = append(frame, 0x7e)

		evs, err := reg.Decode(DecodeContext{RecvTS: now}, frame)
		if err != nil || len(evs) != 1 || evs[0].Protocol != "jt808" {
			t.Fatalf("jt808 decode failed: evs=%+v err=%v", evs, err)
		}
		ack := BuildJT808Ack(PhoneStringToBCD("013900000001"), 1, 9, 0x0200, 0)
		parsedAck, err := ParseJT808Frame(ack)
		if err != nil || parsedAck.MsgID != 0x8001 || parsedAck.Body[4] != 0 {
			t.Fatalf("jt808 ack parse failed: parsed=%+v err=%v", parsedAck, err)
		}

		gga := "$GPGGA,080000.00,3113.82496,N,12128.42206,E,1,08,0.9,15.0,M,0.0,M,,"
		var ggaCS byte
		for i := 1; i < len(gga); i++ {
			ggaCS ^= gga[i]
		}
		ggaSentence := fmt.Sprintf("%s*%02X", gga, ggaCS)
		ntripEvs, err := reg.Decode(DecodeContext{DeviceID: "rtk1", RecvTS: now}, []byte(ggaSentence))
		if err != nil || len(ntripEvs) != 1 || ntripEvs[0].Protocol != "ntrip" {
			t.Fatalf("ntrip decode failed: evs=%+v err=%v", ntripEvs, err)
		}

		rawEvs, err := reg.Decode(DecodeContext{DeviceID: "bin1", RecvTS: now}, []byte{0xde, 0xad, 0xbe, 0xef})
		if err != nil || len(rawEvs) != 1 || rawEvs[0].Fields["raw_hex"] != "deadbeef" {
			t.Fatalf("raw fallback failed: evs=%+v err=%v", rawEvs, err)
		}
	})
}

func TestRegistryDecode_ParsedMapReuse(t *testing.T) {
	reg := NewRegistry()
	m, err := DecodeJSONMap([]byte(`{"device_id":"d-pre","temp":42.5}`))
	if err != nil {
		t.Fatalf("DecodeJSONMap failed: %v", err)
	}
	// Pass invalid raw bytes with valid ParsedMap to prove Decode uses ParsedMap without re-parsing payload.
	evs, err := reg.Decode(DecodeContext{
		ProtocolHint: "mqtt",
		ParsedMap:    m,
		RecvTS:       time.Unix(1765267200, 0).UTC(),
	}, []byte("{not-reparsed}"))
	if err != nil {
		t.Fatalf("expected ParsedMap reuse, got err: %v", err)
	}
	if len(evs) != 1 || evs[0].DeviceID != "d-pre" || evs[0].Fields["temp"] != 42.5 {
		t.Fatalf("unexpected decoded event from ParsedMap: %+v", evs)
	}
}

func TestDecodeJSONMap_MaxDepth32(t *testing.T) {
	buildNested := func(depth int) []byte {
		var b strings.Builder
		for i := 0; i < depth; i++ {
			b.WriteString(`{"a":`)
		}
		b.WriteString("1")
		for i := 0; i < depth; i++ {
			b.WriteByte('}')
		}
		return []byte(b.String())
	}

	if _, err := DecodeJSONMap(buildNested(MaxJSONDepth)); err != nil {
		t.Fatalf("expected depth %d to pass, got err: %v", MaxJSONDepth, err)
	}
	if _, err := DecodeJSONMap(buildNested(MaxJSONDepth + 1)); !errors.Is(err, ErrInvalidFormat) {
		t.Fatalf("expected ErrInvalidFormat for depth %d, got %v", MaxJSONDepth+1, err)
	}

	// ThingsBoard array also enforces MaxJSONDepth.
	reg := NewRegistry()
	deepArray := append([]byte("["), buildNested(MaxJSONDepth)...)
	deepArray = append(deepArray, ']')
	if _, err := reg.Decode(DecodeContext{ExplicitCodec: "thingsboard"}, deepArray); !errors.Is(err, ErrInvalidFormat) {
		t.Fatalf("expected ErrInvalidFormat for deep ThingsBoard array, got %v", err)
	}
}

func TestComputeDedupKey_Deterministic(t *testing.T) {
	ts := time.UnixMilli(1765267200123).UTC()
	k1 := computeDedupKey("d1", ts, true, "m1", "abc", 0, 1)
	k2 := computeDedupKey("d1", ts, true, "m1", "def", 0, 1)
	k3 := computeDedupKey("d1", ts, true, "m2", "abc", 0, 1)
	k4 := computeDedupKey("d1", ts, true, "m1", "abc", 0, 2)
	k5 := computeDedupKey("d1", ts, true, "m1", "abc", 1, 2)

	if k1 != k2 {
		t.Fatalf("expected msgID dedup key to remain deterministic across payload hash changes")
	}
	if k1 == k3 || k4 == k5 {
		t.Fatalf("expected distinct dedup keys for distinct msgIDs/indices")
	}

	// Without explicit device timestamp (hasExplicitTS=false), cross-millisecond RecvTS must yield identical DedupKey.
	kNoTS1 := computeDedupKey("d1", ts, false, "m1", "abc", 0, 1)
	kNoTS2 := computeDedupKey("d1", ts.Add(37*time.Millisecond), false, "m1", "def", 0, 1)
	if kNoTS1 != kNoTS2 {
		t.Fatalf("expected identical DedupKey when !hasExplicitTS and msgID is set, got %q != %q", kNoTS1, kNoTS2)
	}
}

func TestRegistryDecode_CrossMillisecondRetryWithoutTS_IdenticalDedupKey(t *testing.T) {
	reg := NewRegistry()
	t1 := time.Date(2026, 12, 9, 10, 0, 0, 10*int(time.Millisecond), time.UTC)
	t2 := t1.Add(45 * time.Millisecond)

	payload := []byte(`{"msg_id":"retry-msg-1","temp":25.3}`)
	evs1, err := reg.Decode(DecodeContext{DeviceID: "dev-ack2", Topic: "devices/dev-ack2/telemetry", ExplicitCodec: "mqtt_std", RecvTS: t1}, payload)
	if err != nil || len(evs1) != 1 {
		t.Fatalf("first decode failed: evs=%+v err=%v", evs1, err)
	}
	evs2, err := reg.Decode(DecodeContext{DeviceID: "dev-ack2", Topic: "devices/dev-ack2/telemetry", ExplicitCodec: "mqtt_std", RecvTS: t2}, payload)
	if err != nil || len(evs2) != 1 {
		t.Fatalf("second decode failed: evs=%+v err=%v", evs2, err)
	}
	if evs1[0].DedupKey != evs2[0].DedupKey {
		t.Fatalf("expected identical DedupKey on cross-millisecond retry without ts: %q vs %q", evs1[0].DedupKey, evs2[0].DedupKey)
	}

	evsOther, err := reg.Decode(DecodeContext{DeviceID: "dev-ack2", Topic: "devices/dev-ack2/telemetry", ExplicitCodec: "mqtt_std", RecvTS: t2}, []byte(`{"msg_id":"retry-msg-2","temp":25.3}`))
	if err != nil || len(evsOther) != 1 {
		t.Fatalf("third decode failed: evs=%+v err=%v", evsOther, err)
	}
	if evsOther[0].DedupKey == evs1[0].DedupKey {
		t.Fatalf("expected distinct DedupKey for distinct msg_id")
	}
}

func TestRegistryDecode_COD1_ExplicitMQTTStdAndCTWingTopicRouting(t *testing.T) {
	reg := NewRegistry()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	pointsPayload := []byte(`{"msg_id":"pkt-1","points":[{"temp":21.5},{"temp":22.5}]}`)

	// 1. Explicit mqtt_std on generic devices/{id}/telemetry must route to mqtt_std (and decode points[]).
	evs, err := reg.Decode(DecodeContext{
		DeviceID:      "d1",
		Topic:         "devices/d1/telemetry",
		ExplicitCodec: "mqtt_std",
		RecvTS:        now,
	}, pointsPayload)
	if err != nil || len(evs) != 2 || evs[0].Fields["temp"] != 21.5 || evs[1].Fields["temp"] != 22.5 {
		t.Fatalf("expected explicit mqtt_std on devices/d1/telemetry to decode 2 points, got evs=%+v err=%v", evs, err)
	}

	// 2. Auto-detect on generic devices/{id}/telemetry must not hijack points[] to CTWing.
	evsAuto, err := reg.Decode(DecodeContext{
		DeviceID: "d1",
		Topic:    "devices/d1/telemetry",
		RecvTS:   now,
	}, pointsPayload)
	if err != nil || len(evsAuto) != 2 {
		t.Fatalf("expected auto-detect on devices/d1/telemetry to decode 2 points via mqtt_std, got evs=%+v err=%v", evsAuto, err)
	}

	// 3. True cloud-specific prefixes still override explicit mqtt_std.
	cloudCases := []struct {
		topic   string
		payload string
		wantKey string
	}{
		{"$oc/devices/hw1/sys/properties/report", `{"services":[{"properties":{"temp":24.2}}]}`, "temp"},
		{"/sys/pk1/ali1/thing/event/property/post", `{"id":"101","params":{"voltage":{"value":220.5,"time":1765267200000}}}`, "voltage"},
		{"$sys/pid1/one1/dp/post/json", `{"id":7,"dp":{"temp":[{"v":23.4,"t":1765267200}]}}`, "temp"},
		{"$thing/up/property/pk1/tx1", `{"method":"report","clientToken":"ct1","timestamp":1765267200,"params":{"pressure":101.3}}`, "pressure"},
		{"ctwing/ct1/data", `{"msgId":"c1","data":{"pm25":12}}`, "pm25"},
		{"aep/a1/up", `{"msgId":"a1","data":{"co2":400}}`, "co2"},
	}
	for _, tc := range cloudCases {
		cevs, cerr := reg.Decode(DecodeContext{
			Topic:         tc.topic,
			ExplicitCodec: "mqtt_std",
			RecvTS:        now,
		}, []byte(tc.payload))
		if cerr != nil || len(cevs) != 1 || cevs[0].Fields[tc.wantKey] == nil {
			t.Fatalf("cloud prefix override failed for %q: evs=%+v err=%v", tc.topic, cevs, cerr)
		}
	}

	// 4. CTWing payload keys on generic devices/{id}/telemetry still auto-detect to ctwing when explicit != mqtt_std.
	ctEvs, err := reg.Decode(DecodeContext{
		DeviceID: "ct-imei-1",
		Topic:    "devices/ct-imei-1/telemetry",
		RecvTS:   now,
	}, []byte(`{"IMEI":"861234567890123","payload":{"pm25":18}}`))
	if err != nil || len(ctEvs) != 1 || ctEvs[0].Protocol != "ctwing" || ctEvs[0].Fields["pm25"] != int64(18) {
		t.Fatalf("expected CTWing payload keys on generic topic to select ctwing, got evs=%+v err=%v", ctEvs, err)
	}
}

func TestRegistryDecode_GenericJSONArray(t *testing.T) {
	reg := NewRegistry()
	now := time.Date(2026, 12, 9, 8, 0, 0, 0, time.UTC)
	payload := []byte(`[{"temp":21.5,"ts":1765267200},{"temp":22.5,"msg_id":"arr-2","ts":1765267201}]`)
	evs, err := reg.Decode(DecodeContext{
		DeviceID:     "http-arr-dev",
		ProtocolHint: "http",
		RecvTS:       now,
	}, payload)
	if err != nil {
		t.Fatalf("generic JSON array decode failed: %v", err)
	}
	if len(evs) != 2 {
		t.Fatalf("expected 2 events, got %d", len(evs))
	}
	if evs[0].Fields["temp"] != 21.5 || evs[1].Fields["temp"] != 22.5 || evs[1].MsgID != "arr-2" {
		t.Fatalf("unexpected decoded events: %+v", evs)
	}
	if evs[0].DedupKey == evs[1].DedupKey {
		t.Fatalf("expected distinct dedup keys across JSON array items")
	}
	if _, err := reg.Decode(DecodeContext{DeviceID: "http-arr-dev", ProtocolHint: "http", RecvTS: now}, []byte(`[]`)); !errors.Is(err, ErrInvalidFormat) {
		t.Fatalf("expected ErrInvalidFormat for empty JSON array, got %v", err)
	}
}

func TestDecodeNMEA_TruncatedChecksumReturnsErrInvalidNMEA(t *testing.T) {
	c := &BinaryJT808NTRIPCodec{}
	now := time.Date(2026, 12, 9, 8, 0, 0, 0, time.UTC)
	for _, raw := range []string{
		"$GPGGA,080000.00,3113.82496,N,12128.42206,E,1,08,0.9,15.0,M,0.0,M,,*",
		"$GPGGA,080000.00,3113.82496,N,12128.42206,E,1,08,0.9,15.0,M,0.0,M,,*4",
	} {
		if _, err := c.Decode(DecodeContext{DeviceID: "rtk1", RecvTS: now}, []byte(raw)); !errors.Is(err, ErrInvalidNMEA) {
			t.Fatalf("expected ErrInvalidNMEA for truncated checksum %q, got %v", raw, err)
		}
	}
}

func FuzzDecodeJT808(f *testing.F) {
	ack := BuildJT808Ack(PhoneStringToBCD("013900000001"), 1, 2, 0x0200, 0)
	f.Add(ack)
	f.Add([]byte{0x7e, 0x02, 0x00, 0x00, 0x00, 0x7e})
	f.Add([]byte{0x7e, 0x7d, 0x03, 0x7e})
	f.Add([]byte("$GPGGA,080000.00,3113.82,N,12128.42,E,1,08,0.9,15.0,M,0.0,M,,*00"))

	c := &BinaryJT808NTRIPCodec{}
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = ParseJT808Frame(data)
		_, _ = c.Decode(DecodeContext{DeviceID: "fuzz", RecvTS: time.Unix(1765267200, 0).UTC()}, data)
	})
}

func FuzzDecodeJSON(f *testing.F) {
	seeds := [][]byte{
		[]byte(`{"device_id":"d1","temp":25.4}`),
		[]byte(`{"services":[{"properties":{"temp":1}}]}`),
		[]byte(`{"id":"1","params":{"v":{"value":2,"time":1765267200}}}`),
		[]byte(`[{"ts":1765267200,"values":{"x":1}}]`),
		bytes.Repeat([]byte(`{"a":`), 40),
	}
	for _, s := range seeds {
		f.Add(s)
	}

	reg := NewRegistry()
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = DecodeJSONMap(data)
		_, _ = reg.Decode(DecodeContext{DeviceID: "fuzz", ProtocolHint: "mqtt", RecvTS: time.Unix(1765267200, 0).UTC()}, data)
	})
}
