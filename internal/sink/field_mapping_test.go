package sink

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"iot-hub/internal/model"
)

func TestMySQLCompatSink_FieldMappingsAndBackwardCompat(t *testing.T) {
	ts := time.Date(2026, 12, 8, 6, 30, 15, 123000000, time.UTC)
	recv := ts.Add(250 * time.Millisecond)

	ev := model.TelemetryEvent{
		DedupKey:  "dk-map-001",
		DeviceID:  "dtu-01",
		ProductID: "prod_meter",
		TableName: "prod_meter",
		Protocol:  "mqtt_std",
		Topic:     "devices/dtu-01/telemetry",
		DeviceTS:  ts,
		RecvTS:    recv,
		RawHex:    "AABBCC",
		Fields: map[string]any{
			"Dev_Temperature": 26.8,
			"A_current":       3.5,
			"meta":            map[string]any{"phase": "A"},
		},
	}

	colsMap := map[string]string{
		"id":           "id",
		"dev_code":     "dev_code",
		"collect_time": "collect_time",
		"temp":         "temp",
		"current":      "current",
		"raw_payload":  "raw_payload",
		"dedup_key":    "dedup_key",
		"ts":           "ts",
		"device_id":    "device_id",
		"protocol":     "protocol",
	}

	// 1. Explicit FieldMappings with system tokens, mixed-case & case-insensitive lookup, $fields_json
	skMapped, err := NewMySQLCompatSink("mysql-mapped", "mysql_compat", map[string]any{
		"host":         "127.0.0.1",
		"user":         "iot",
		"database":     "legacy_db",
		"timezone":     "Asia/Shanghai",
		"dedup_column": "dedup_key",
		"field_mappings": []map[string]any{
			{"target_column": "id", "source": "$device_id"}, // auto-skipped id
			{"target_column": "dev_code", "source": "$device_id"},
			{"target_column": "collect_time", "source": "$device_ts"},
			{"target_column": "temp", "source": "Dev_Temperature"},
			{"target_column": "current", "source": "a_current"}, // case-insensitive match to A_current
			{"target_column": "raw_payload", "source": "$fields_json"},
		},
	})
	if err != nil {
		t.Fatalf("NewMySQLCompatSink mapped: %v", err)
	}
	defer skMapped.Close()

	row := skMapped.buildRow("t_meter", colsMap, ev)
	got := make(map[string]any, len(row.cols))
	for i, c := range row.cols {
		got[c] = row.vals[i]
	}

	if _, hasID := got["id"]; hasID {
		t.Fatalf("expected auto-increment id to be skipped, got %+v", got)
	}
	if got["dev_code"] != "dtu-01" {
		t.Fatalf("expected dev_code=dtu-01, got %v", got["dev_code"])
	}
	// UTC 06:30:15.123 -> Asia/Shanghai (+08:00) 14:30:15.123
	if got["collect_time"] != "2026-12-08 14:30:15.123" {
		t.Fatalf("expected Asia/Shanghai DATETIME(3) 2026-12-08 14:30:15.123, got %v", got["collect_time"])
	}
	if got["temp"] != 26.8 || got["current"] != 3.5 {
		t.Fatalf("expected temp=26.8 current=3.5, got temp=%v current=%v", got["temp"], got["current"])
	}
	if got["dedup_key"] != "dk-map-001" {
		t.Fatalf("expected dedup_key fallback population, got %v", got["dedup_key"])
	}
	var fieldsDecoded map[string]any
	rawJSON, _ := got["raw_payload"].(string)
	if err := json.Unmarshal([]byte(rawJSON), &fieldsDecoded); err != nil || fieldsDecoded["Dev_Temperature"] != 26.8 {
		t.Fatalf("expected $fields_json valid JSON, got %q err=%v", rawJSON, err)
	}

	// 2. Backward compatibility when FieldMappings is empty
	skLegacy, err := NewMySQLCompatSink("mysql-legacy", "mysql_compat", map[string]any{
		"host":     "127.0.0.1",
		"user":     "iot",
		"database": "legacy_db",
		"column_mapping": map[string]string{
			"Dev_Temperature": "temp",
		},
	})
	if err != nil {
		t.Fatalf("NewMySQLCompatSink legacy: %v", err)
	}
	defer skLegacy.Close()

	legacyRow := skLegacy.buildRow("sensor_env", colsMap, ev)
	legacyGot := make(map[string]any, len(legacyRow.cols))
	for i, c := range legacyRow.cols {
		legacyGot[c] = legacyRow.vals[i]
	}
	if legacyGot["device_id"] != "dtu-01" || legacyGot["ts"] != "2026-12-08 14:30:15.123" || legacyGot["temp"] != 26.8 {
		t.Fatalf("unexpected legacy MySQL row: %+v", legacyGot)
	}
}

func TestPGExternalSink_ManagerRowMappingAndSQL(t *testing.T) {
	mgr := NewManager(nil, nil)
	for _, alias := range []string{"pg_external", "postgres_external", "postgresql"} {
		sk, err := mgr.BuildSink(model.Sink{
			ID:   "pg-ext-1",
			Type: alias,
			Config: map[string]any{
				"host":            "127.0.0.1",
				"port":            5432,
				"database":        "biz_db",
				"user":            "biz_user",
				"password":        "biz_pass",
				"schema":          "telemetry",
				"table_name":      "device_metrics",
				"conflict_column": "dedup_key",
				"timezone":        "Asia/Shanghai",
				"field_mappings": []map[string]any{
					{"target_column": "dev_id", "source": "$device_id"},
					{"target_column": "ts", "source": "$device_ts"},
					{"target_column": "recv_at", "source": "$recv_ts"},
					{"target_column": "temp_c", "source": "Dev_Temperature"},
					{"target_column": "payload_json", "source": "$fields_json"},
				},
			},
		})
		if err != nil {
			t.Fatalf("Manager.BuildSink(%s) failed: %v", alias, err)
		}
		if sk.Type() != "pg_external" {
			t.Fatalf("expected Type() == pg_external, got %q", sk.Type())
		}
		if err := sk.Close(); err != nil {
			t.Fatalf("Close(%s) failed: %v", alias, err)
		}
	}

	pgSk, err := NewPGExternalSink("pg-ext-row", "pg_external", map[string]any{
		"host":            "127.0.0.1",
		"database":        "biz_db",
		"user":            "biz_user",
		"schema":          "telemetry",
		"table_name":      "device_metrics",
		"conflict_column": "dedup_key",
		"timezone":        "Asia/Shanghai",
		"field_mappings": []map[string]any{
			{"target_column": "dev_id", "source": "$device_id"},
			{"target_column": "ts", "source": "$device_ts"},
			{"target_column": "temp_c", "source": "Dev_Temperature"},
			{"target_column": "extra_json", "source": "$fields_json"},
		},
	})
	if err != nil {
		t.Fatalf("NewPGExternalSink: %v", err)
	}
	defer pgSk.Close()

	ts := time.Date(2026, 12, 8, 6, 0, 0, 0, time.UTC)
	ev := model.TelemetryEvent{
		DedupKey:  "dk-pg-1",
		DeviceID:  "dev-pg-1",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		DeviceTS:  ts,
		RecvTS:    ts.Add(time.Second),
		Fields: map[string]any{
			"Dev_Temperature": 21.5,
			"nested":          map[string]any{"ok": true},
		},
	}
	colsMap := map[string]string{
		"dev_id":     "dev_id",
		"ts":         "ts",
		"temp_c":     "temp_c",
		"extra_json": "extra_json",
		"dedup_key":  "dedup_key",
	}

	row, err := pgSk.buildRow("device_metrics", colsMap, ev)
	if err != nil {
		t.Fatalf("pgSk.buildRow: %v", err)
	}
	got := make(map[string]any, len(row.cols))
	for i, c := range row.cols {
		got[c] = row.vals[i]
	}
	if got["dev_id"] != "dev-pg-1" || got["temp_c"] != 21.5 || got["dedup_key"] != "dk-pg-1" {
		t.Fatalf("unexpected pg_external row values: %+v", got)
	}
	if tsVal, ok := got["ts"].(time.Time); !ok || tsVal.Location().String() != "Asia/Shanghai" {
		t.Fatalf("expected Asia/Shanghai time.Time for ts, got %#v", got["ts"])
	}

	sqlStr := buildPGExtInsertSQL("telemetry", "device_metrics", row.cols, 2, "dedup_key")
	if !strings.HasPrefix(sqlStr, `INSERT INTO "telemetry"."device_metrics" (`) ||
		!strings.Contains(sqlStr, `ON CONFLICT ("dedup_key") DO NOTHING`) ||
		!strings.Contains(sqlStr, `$10`) {
		t.Fatalf("unexpected pg_external SQL: %s", sqlStr)
	}
}
