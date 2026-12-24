package store

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	"iot-hub/internal/model"
)

func TestValidPropertyIdentAndDataTypeNormalization(t *testing.T) {
	valid := []string{"Dev_Temperature", "A_current", "PM25Value", "temp", "phase1_Voltage_V2"}
	for _, id := range valid {
		if !ValidPropertyIdent(id) {
			t.Fatalf("expected ValidPropertyIdent(%q) == true", id)
		}
	}
	invalid := []string{"", "1temp", "_leading", "a-b", "temp.value"}
	for _, id := range invalid {
		if ValidPropertyIdent(id) {
			t.Fatalf("expected ValidPropertyIdent(%q) == false", id)
		}
	}

	cases := []struct {
		in   string
		want string
		ok   bool
	}{
		{"decimal", "decimal", true},
		{"FLOAT", "decimal", true},
		{"double precision", "decimal", true},
		{"int", "int", true},
		{"BIGINT", "int", true},
		{"integer", "int", true},
		{"long", "int", true},
		{"bool", "bool", true},
		{"BOOLEAN", "bool", true},
		{"string", "string", true},
		{"TEXT", "string", true},
		{"varchar(255)", "string", true},
		{"unknown_type", "", false},
	}
	for _, tc := range cases {
		got, ok := NormalizePropertyDataType(tc.in)
		if ok != tc.ok || got != tc.want {
			t.Fatalf("NormalizePropertyDataType(%q) = (%q, %v), want (%q, %v)", tc.in, got, ok, tc.want, tc.ok)
		}
	}

	if got := InferPropertyDataType(true); got != "bool" {
		t.Fatalf("bool inferred as %s", got)
	}
	if got := InferPropertyDataType(int64(42)); got != "int" {
		t.Fatalf("int64 inferred as %s", got)
	}
	if got := InferPropertyDataType(23.5); got != "decimal" {
		t.Fatalf("float64 inferred as %s", got)
	}
	if got := InferPropertyDataType(json.Number("108")); got != "int" {
		t.Fatalf("json.Number(108) inferred as %s", got)
	}
	if got := InferPropertyDataType(json.Number("108.5")); got != "decimal" {
		t.Fatalf("json.Number(108.5) inferred as %s", got)
	}
	if got := InferPropertyDataType("running"); got != "string" {
		t.Fatalf("string inferred as %s", got)
	}
}

func TestCacheGetObservedPropertiesByProduct(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	ts1 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	ts2 := ts1.Add(10 * time.Second)

	c.mu.Lock()
	c.products["prod_motor"] = model.Product{
		ID:        "prod_motor",
		Name:      "Smart Motor",
		TableName: "prod_motor",
		ViewName:  "v_prod_motor",
		Properties: []model.ProductProperty{
			{Identifier: "Dev_Temperature", Name: "Device Temperature", DataType: "decimal", Unit: "°C"},
		},
		CandidateFields: []model.CandidateField{
			{Name: "RPM", InferredType: "BIGINT", SampleValue: int64(1450), LastSeen: ts1},
		},
	}
	c.devices["motor-01"] = model.Device{
		ID:        "motor-01",
		ProductID: "prod_motor",
		Protocol:  "mqtt_std",
		Status:    "active",
	}
	c.mu.Unlock()

	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "motor-01",
		ProductID: "prod_motor",
		Protocol:  "mqtt_std",
		DedupKey:  "tm-1",
		DeviceTS:  ts2,
		RecvTS:    ts2,
		Fields: map[string]any{
			"Dev_Temperature": 45.2,   // already modeled -> must be excluded
			"A_current":       12.8,   // unmodeled mixed-case -> must be discovered
			"PM25Value":       int64(35),
			"AlarmFlag":       false,
			"Device_ID":       "ignored", // reserved case-insensitive -> must be excluded
		},
	}, nil, "unrouted_shadow_only")

	obs := c.GetObservedPropertiesByProduct("prod_motor")
	if len(obs) != 4 {
		t.Fatalf("expected 4 observed properties (A_current, AlarmFlag, PM25Value, RPM), got %d: %+v", len(obs), obs)
	}

	gotMap := make(map[string]model.ObservedProperty, len(obs))
	for _, o := range obs {
		gotMap[o.Identifier] = o
	}
	if _, exists := gotMap["Dev_Temperature"]; exists {
		t.Fatalf("already modeled property Dev_Temperature must not be returned")
	}
	if _, exists := gotMap["Device_ID"]; exists {
		t.Fatalf("reserved column Device_ID must not be returned")
	}
	if gotMap["A_current"].InferredType != "decimal" || gotMap["A_current"].SampleValue != 12.8 {
		t.Fatalf("unexpected A_current observation: %+v", gotMap["A_current"])
	}
	if gotMap["PM25Value"].InferredType != "int" {
		t.Fatalf("unexpected PM25Value type: %+v", gotMap["PM25Value"])
	}
	if gotMap["AlarmFlag"].InferredType != "bool" {
		t.Fatalf("unexpected AlarmFlag type: %+v", gotMap["AlarmFlag"])
	}
	if gotMap["RPM"].InferredType != "int" {
		t.Fatalf("unexpected RPM type: %+v", gotMap["RPM"])
	}
}

func TestNewUUIDv4(t *testing.T) {
	re := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	seen := make(map[string]struct{}, 100)
	for i := 0; i < 100; i++ {
		id := NewUUIDv4()
		if !re.MatchString(id) {
			t.Fatalf("UUID %q does not match RFC 4122 v4 pattern", id)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate UUID generated: %s", id)
		}
		seen[id] = struct{}{}
	}
}

func TestNormalizeProductProperties_ColumnNameMapping(t *testing.T) {
	unitDict := map[string]string{}
	props := []model.ProductProperty{
		{Identifier: "Dev_Temperature", Name: "Device Temperature", DataType: "decimal", ColumnName: "temperature", Unit: "°C", Description: "Sensor temperature"},
		{Identifier: "humidity", Name: "Humidity", DataType: "decimal", Unit: "%RH"},
		{Identifier: "PM25Value", Name: "PM2.5", DataType: "int", Unit: "ug/m3"},
		{Identifier: "temp", Name: "Raw Temperature", DataType: "decimal", ColumnName: "temp_raw"},
		{Identifier: "raw_alias", Name: "Alias", DataType: "string", ColumnName: "temp"},
	}

	norm, err := normalizeProductProperties(props, unitDict)
	if err != nil {
		t.Fatalf("normalizeProductProperties unexpected err: %v", err)
	}
	if len(norm) != 5 {
		t.Fatalf("expected 5 properties, got %d", len(norm))
	}
	if norm[0].ColumnName != "temperature" || norm[1].ColumnName != "" || norm[2].ColumnName != "" {
		t.Fatalf("unexpected column_name normalization: %+v", norm)
	}
	if unitDict["Dev_Temperature"] != "°C" || unitDict["temperature"] != "°C" {
		t.Fatalf("expected unitDict populated for both identifier and column_name, got %+v", unitDict)
	}

	// Reject invalid or reserved column_name
	badColNames := []string{"Temperature", "1col", "bad-col", "temp; DROP TABLE x", "device_id", "device_ts", "extra", "id", "dedup_key"}
	for _, bad := range badColNames {
		_, err := normalizeProductProperties([]model.ProductProperty{
			{Identifier: "Dev_Temperature", DataType: "decimal", ColumnName: bad},
		}, nil)
		if !errors.Is(err, ErrInvalidIdentifier) {
			t.Fatalf("column_name=%q expected ErrInvalidIdentifier, got %v", bad, err)
		}
	}

	// Reject duplicate explicit column_name across two properties
	if _, err := normalizeProductProperties([]model.ProductProperty{
		{Identifier: "Dev_TempA", DataType: "decimal", ColumnName: "temperature"},
		{Identifier: "Dev_TempB", DataType: "decimal", ColumnName: "temperature"},
	}, nil); err == nil || !strings.Contains(err.Error(), "property") {
		t.Fatalf("expected duplicate property column_name error, got %v", err)
	}

	// Reject implicit lowercase identifier colliding with explicit column_name (both orders)
	if _, err := normalizeProductProperties([]model.ProductProperty{
		{Identifier: "temperature", DataType: "decimal"},
		{Identifier: "Dev_Temperature", DataType: "decimal", ColumnName: "temperature"},
	}, nil); err == nil || !strings.Contains(err.Error(), "property") {
		t.Fatalf("expected collision error between implicit temperature and explicit column_name, got %v", err)
	}
	if _, err := normalizeProductProperties([]model.ProductProperty{
		{Identifier: "Dev_Temperature", DataType: "decimal", ColumnName: "temperature"},
		{Identifier: "temperature", DataType: "decimal"},
	}, nil); err == nil || !strings.Contains(err.Error(), "property") {
		t.Fatalf("expected reverse-order collision error between explicit column_name and implicit temperature, got %v", err)
	}
}

func TestMergePropertiesIntoFixedColumns_ColumnNameMapping(t *testing.T) {
	p := &model.Product{
		ID:        "prod_motor",
		TableName: "prod_motor",
		ViewName:  "v_prod_motor",
		Properties: []model.ProductProperty{
			{Identifier: "Dev_Temperature", Name: "Device Temperature", DataType: "decimal", ColumnName: "temperature", Unit: "°C", Description: "Winding temperature"},
			{Identifier: "MotorRPM", Name: "Motor Speed", DataType: "int", ColumnName: "motor_rpm", Unit: "rpm"},
			{Identifier: "humidity", Name: "Humidity", DataType: "decimal", Unit: "%RH"},
			{Identifier: "UnmappedCamel", Name: "Unmapped Camel", DataType: "string"},
		},
		CandidateFields: []model.CandidateField{
			{Name: "temperature", InferredType: "DOUBLE PRECISION"},
			{Name: "other_cand", InferredType: "TEXT"},
		},
	}

	added, warnings := mergePropertiesIntoFixedColumns(p)
	if len(added) != 3 {
		t.Fatalf("expected 3 added fixed columns (temperature, motor_rpm, humidity), got %d: %+v", len(added), added)
	}
	if len(warnings) != 1 || !strings.Contains(warnings[0], "UnmappedCamel") {
		t.Fatalf("expected 1 backward-compatible warning for UnmappedCamel only, got: %+v", warnings)
	}

	byName := make(map[string]model.FixedColumn, len(p.FixedColumns))
	for _, fc := range p.FixedColumns {
		byName[fc.Name] = fc
	}
	tempCol, ok := byName["temperature"]
	if !ok || tempCol.SourceField != "Dev_Temperature" || tempCol.Type != "DOUBLE PRECISION" || tempCol.Unit != "°C" || tempCol.Description != "Winding temperature" {
		t.Fatalf("unexpected mapped temperature column: %+v", tempCol)
	}
	rpmCol, ok := byName["motor_rpm"]
	if !ok || rpmCol.SourceField != "MotorRPM" || rpmCol.Type != "BIGINT" {
		t.Fatalf("unexpected mapped motor_rpm column: %+v", rpmCol)
	}
	humCol, ok := byName["humidity"]
	if !ok || humCol.SourceField != "" || humCol.Type != "DOUBLE PRECISION" {
		t.Fatalf("expected empty SourceField for unmapped lowercase property, got: %+v", humCol)
	}
	if len(p.CandidateFields) != 1 || p.CandidateFields[0].Name != "other_cand" {
		t.Fatalf("expected mapped temperature removed from CandidateFields, got: %+v", p.CandidateFields)
	}

	viewSQL := BuildViewSQL(*p)
	if !strings.Contains(viewSQL, "temperature") || !strings.Contains(viewSQL, "motor_rpm") || strings.Contains(viewSQL, "Dev_Temperature") {
		t.Fatalf("unexpected BuildViewSQL output: %s", viewSQL)
	}

	// Re-mapping an existing column updates SourceField without duplicating FixedColumns
	p.Properties[0].Identifier = "Dev_Temperature_V2"
	added2, warnings2 := mergePropertiesIntoFixedColumns(p)
	if len(added2) != 0 {
		t.Fatalf("expected 0 newly added columns on remap, got %+v", added2)
	}
	if len(warnings2) != 1 {
		t.Fatalf("expected 1 warning (UnmappedCamel), got %+v", warnings2)
	}
	if len(p.FixedColumns) != 3 {
		t.Fatalf("expected FixedColumns length unchanged at 3, got %d", len(p.FixedColumns))
	}
	if p.FixedColumns[0].Name != "temperature" || p.FixedColumns[0].SourceField != "Dev_Temperature_V2" {
		t.Fatalf("expected existing column SourceField updated to Dev_Temperature_V2, got %+v", p.FixedColumns[0])
	}
}

func TestUpsertProduct_RejectsSysPrefix(t *testing.T) {
	st := New(nil, nil, "")
	ctx := context.Background()

	cases := []struct {
		name string
		prod model.Product
	}{
		{
			name: "explicit sys_ table_name",
			prod: model.Product{ID: "prod_custom_ok", TableName: "sys_devices"},
		},
		{
			name: "empty table_name inheriting sys_ product id",
			prod: model.Product{ID: "sys_reserved_prod"},
		},
		{
			name: "explicit sys_ view_name",
			prod: model.Product{ID: "prod_custom_ok", TableName: "custom_sensor", ViewName: "sys_view_bad"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := st.UpsertProduct(ctx, tc.prod, nil)
			if !errors.Is(err, ErrInvalidIdentifier) {
				t.Fatalf("%s: expected ErrInvalidIdentifier, got %v", tc.name, err)
			}
		})
	}
}

func TestUpsertProduct_Enforces49CharTableNameLimit(t *testing.T) {
	st := New(nil, nil, "")
	ctx := context.Background()

	tooLong := strings.Repeat("a", 50)
	_, _, err := st.UpsertProduct(ctx, model.Product{ID: "prod_long", TableName: tooLong}, nil)
	if !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for 50-char table_name, got %v", err)
	}

	okLen := strings.Repeat("a", 49)
	_, _, err = st.UpsertProduct(ctx, model.Product{ID: "prod_ok49", TableName: okLen}, nil)
	if errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("49-char table_name must pass identifier length check, got ErrInvalidIdentifier: %v", err)
	}
}

func TestMergePropertiesIntoFixedColumns_ClearsStaleSourceFieldOnColumnRename(t *testing.T) {
	p := &model.Product{
		ID:        "prod_rename",
		TableName: "prod_rename",
		ViewName:  "v_prod_rename",
		Properties: []model.ProductProperty{
			{Identifier: "Dev_Temperature", Name: "Temperature", DataType: "decimal", ColumnName: "temperature"},
			{Identifier: "humidity", Name: "Humidity", DataType: "decimal"},
		},
	}

	if _, warnings := mergePropertiesIntoFixedColumns(p); len(warnings) != 0 {
		t.Fatalf("unexpected warnings: %+v", warnings)
	}
	if len(p.FixedColumns) != 2 || p.FixedColumns[0].SourceField != "Dev_Temperature" {
		t.Fatalf("expected initial SourceField Dev_Temperature on temperature column, got %+v", p.FixedColumns)
	}

	// Change Dev_Temperature's column_name to temp_c: old "temperature" column must have SourceField cleared
	// so incoming telemetry cannot double-write Dev_Temperature into both temperature and temp_c.
	p.Properties[0].ColumnName = "temp_c"
	mergePropertiesIntoFixedColumns(p)

	byName := make(map[string]model.FixedColumn, len(p.FixedColumns))
	for _, fc := range p.FixedColumns {
		byName[fc.Name] = fc
	}
	if byName["temperature"].SourceField != "" {
		t.Fatalf("expected stale SourceField cleared on old column temperature, got %+v", byName["temperature"])
	}
	if byName["temp_c"].SourceField != "Dev_Temperature" {
		t.Fatalf("expected new column temp_c to own SourceField Dev_Temperature, got %+v", byName["temp_c"])
	}

	// Removing explicit column_name mapping while properties remain non-empty also clears SourceField.
	p.Properties = []model.ProductProperty{
		{Identifier: "humidity", Name: "Humidity", DataType: "decimal"},
	}
	mergePropertiesIntoFixedColumns(p)
	for _, fc := range p.FixedColumns {
		if fc.Name == "temp_c" && fc.SourceField != "" {
			t.Fatalf("expected SourceField cleared on unmapped column temp_c, got %+v", fc)
		}
	}

	// Clearing Properties completely ([]model.ProductProperty{}) must also strip stale SourceField bindings.
	p.Properties = []model.ProductProperty{
		{Identifier: "Dev_Temperature", Name: "Temperature", DataType: "decimal", ColumnName: "temperature"},
	}
	mergePropertiesIntoFixedColumns(p)
	p.Properties = []model.ProductProperty{}
	mergePropertiesIntoFixedColumns(p)
	for _, fc := range p.FixedColumns {
		if fc.SourceField != "" {
			t.Fatalf("expected SourceField stripped when Properties cleared, got %+v", fc)
		}
	}
}

func TestMergePropertiesIntoFixedColumns_IncompatibleTypeRemapWarning(t *testing.T) {
	p := &model.Product{
		ID:        "prod_type_warn",
		TableName: "prod_type_warn",
		ViewName:  "v_prod_type_warn",
		FixedColumns: []model.FixedColumn{
			{Name: "temperature", SourceField: "Dev_Temperature", Type: "DOUBLE PRECISION"},
		},
		Properties: []model.ProductProperty{
			{Identifier: "Dev_TempStr", Name: "String Temperature", DataType: "string", ColumnName: "temperature"},
		},
	}

	added, warnings := mergePropertiesIntoFixedColumns(p)
	if len(added) != 0 {
		t.Fatalf("expected 0 added columns when remapping existing column, got %+v", added)
	}
	if len(warnings) != 1 || !strings.Contains(warnings[0], "temperature") ||
		!strings.Contains(warnings[0], "TEXT") || !strings.Contains(warnings[0], "DOUBLE PRECISION") {
		t.Fatalf("expected explicit incompatible type warning mentioning column and types, got %+v", warnings)
	}
	if p.FixedColumns[0].Type != "DOUBLE PRECISION" || p.FixedColumns[0].SourceField != "Dev_TempStr" {
		t.Fatalf("expected physical column type preserved and SourceField updated, got %+v", p.FixedColumns[0])
	}
}
