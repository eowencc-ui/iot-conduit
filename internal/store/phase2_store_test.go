package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"iot-hub/internal/model"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type fakePgxTx struct {
	pgx.Tx
	execLog      []recordedSQL
	queryLog     []recordedSQL
	queryHandler func(sql string, args ...any) pgx.Row
	execHandler  func(sql string, args ...any) error
}

func (f *fakePgxTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	f.queryLog = append(f.queryLog, recordedSQL{sql: sql, args: args})
	if f.queryHandler != nil {
		return f.queryHandler(sql, args...)
	}
	return fakeRow{}
}

func (f *fakePgxTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	f.execLog = append(f.execLog, recordedSQL{sql: sql, args: args})
	if f.execHandler != nil {
		return pgconn.CommandTag{}, f.execHandler(sql, args...)
	}
	return pgconn.CommandTag{}, nil
}

func scanFakeProductRow(p model.Product, dest ...any) error {
	propRaw, _ := json.Marshal(p.Properties)
	fixedRaw, _ := json.Marshal(p.FixedColumns)
	candRaw, _ := json.Marshal(p.CandidateFields)
	unitRaw, _ := json.Marshal(p.UnitDict)
	*(dest[0].(*string)) = p.ID
	*(dest[1].(*string)) = p.Name
	*(dest[2].(*string)) = p.DefaultCodec
	*(dest[3].(*string)) = p.TableName
	*(dest[4].(*string)) = p.ViewName
	*(dest[5].(*bool)) = p.LocalPGEnabled
	*(dest[6].(*bool)) = p.BusinessAckEnabled
	*(dest[7].(*bool)) = p.HasLocalTable
	*(dest[8].(*[]byte)) = propRaw
	*(dest[9].(*[]byte)) = fixedRaw
	*(dest[10].(*[]byte)) = candRaw
	*(dest[11].(*[]byte)) = unitRaw
	*(dest[12].(*string)) = p.Description
	*(dest[13].(*time.Time)) = p.CreatedAt
	*(dest[14].(*time.Time)) = p.UpdatedAt
	return nil
}

func TestQuoteIdentAndReservedKeywordDDL(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"order", `"order"`},
		{"group", `"group"`},
		{"user", `"user"`},
		{"limit", `"limit"`},
		{"offset", `"offset"`},
		{"default", `"default"`},
		{"check", `"check"`},
		{"window", `"window"`},
		{`bad"ident`, `"bad""ident"`},
	}
	for _, tc := range cases {
		if got := QuoteIdent(tc.in); got != tc.want {
			t.Fatalf("QuoteIdent(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	ctx := context.Background()
	prod := model.Product{
		ID:        "order",
		Name:      "Order Telemetry",
		TableName: "order",
		ViewName:  "v_order",
		FixedColumns: []model.FixedColumn{
			{Name: "group", Type: "TEXT"},
			{Name: "user", Type: "TEXT"},
			{Name: "limit", Type: "BIGINT"},
			{Name: "offset", Type: "BIGINT"},
			{Name: "default", Type: "BOOLEAN"},
			{Name: "check", Type: "DOUBLE PRECISION"},
			{Name: "window", Type: "DOUBLE PRECISION"},
		},
	}

	viewPreview := BuildViewSQL(prod)
	for _, want := range []string{
		`CREATE OR REPLACE VIEW "v_order" AS`,
		`"group", "user", "limit", "offset", "default", "check", "window"`,
		`FROM "order";`,
	} {
		if !strings.Contains(viewPreview, want) {
			t.Fatalf("BuildViewSQL missing %q in:\n%s", want, viewPreview)
		}
	}

	tx := &fakePgxTx{
		queryHandler: func(sql string, _ ...any) pgx.Row {
			if strings.Contains(sql, "FROM pg_roles") {
				return fakeRow{scanFn: func(dest ...any) error {
					*(dest[0].(*bool)) = true
					return nil
				}}
			}
			if strings.Contains(sql, "to_regclass(quote_ident($1)) IS NULL") {
				return fakeRow{scanFn: func(dest ...any) error {
					*(dest[0].(*bool)) = true
					return nil
				}}
			}
			return fakeRow{}
		},
	}

	viewCols, err := ensureTableAndIndexInTx(ctx, tx, prod)
	if err != nil {
		t.Fatalf("ensureTableAndIndexInTx failed: %v", err)
	}
	if len(tx.execLog) < 2 {
		t.Fatalf("expected CREATE TABLE and CREATE INDEX, got %d execs", len(tx.execLog))
	}
	createSQL := tx.execLog[0].sql
	for _, want := range []string{
		`CREATE TABLE IF NOT EXISTS "order"`,
		`"group" TEXT`,
		`"user" TEXT`,
		`"limit" BIGINT`,
		`"offset" BIGINT`,
		`"default" BOOLEAN`,
		`"check" DOUBLE PRECISION`,
		`"window" DOUBLE PRECISION`,
	} {
		if !strings.Contains(createSQL, want) {
			t.Fatalf("CREATE TABLE SQL missing %q:\n%s", want, createSQL)
		}
	}
	idxSQL := tx.execLog[1].sql
	if !strings.Contains(idxSQL, `CREATE INDEX IF NOT EXISTS "idx_order_device_ts" ON "order"`) {
		t.Fatalf("CREATE INDEX SQL not properly quoted: %s", idxSQL)
	}

	if err := recreateViewInTx(ctx, tx, prod.ViewName, prod.TableName, viewCols); err != nil {
		t.Fatalf("recreateViewInTx failed: %v", err)
	}
	if err := grantReaderInTx(ctx, tx, prod.TableName, prod.ViewName, "user"); err != nil {
		t.Fatalf("grantReaderInTx failed: %v", err)
	}

	var sawReplaceView, sawGrantTbl, sawGrantView bool
	for _, rec := range tx.execLog {
		switch {
		case strings.HasPrefix(rec.sql, `CREATE OR REPLACE VIEW "v_order" AS SELECT `) && strings.HasSuffix(rec.sql, `FROM "order"`):
			sawReplaceView = true
		case rec.sql == `GRANT SELECT ON "order" TO "user"`:
			sawGrantTbl = true
		case rec.sql == `GRANT SELECT ON "v_order" TO "user"`:
			sawGrantView = true
		}
	}
	if !sawReplaceView || !sawGrantTbl || !sawGrantView {
		t.Fatalf("missing quoted DDL/GRANT statements: replaceView=%v grantTbl=%v grantView=%v",
			sawReplaceView, sawGrantTbl, sawGrantView)
	}

	// Verify CREATE INDEX is skipped when to_regclass(quote_ident($1)) IS NULL returns false,
	// and recreateViewInTx falls back via SAVEPOINT to DROP+CREATE when CREATE OR REPLACE VIEW fails.
	txSkipIdx := &fakePgxTx{
		queryHandler: func(sql string, _ ...any) pgx.Row {
			if strings.Contains(sql, "to_regclass(quote_ident($1)) IS NULL") {
				return fakeRow{scanFn: func(dest ...any) error {
					*(dest[0].(*bool)) = false
					return nil
				}}
			}
			return fakeRow{}
		},
		execHandler: func(sql string, _ ...any) error {
			if strings.HasPrefix(sql, "CREATE OR REPLACE VIEW ") {
				return errors.New("cannot change name of view column")
			}
			return nil
		},
	}
	if _, err := ensureTableAndIndexInTx(ctx, txSkipIdx, prod); err != nil {
		t.Fatalf("ensureTableAndIndexInTx skip idx failed: %v", err)
	}
	for _, rec := range txSkipIdx.execLog {
		if strings.Contains(rec.sql, "CREATE INDEX") {
			t.Fatalf("expected CREATE INDEX skipped when index already exists, got %s", rec.sql)
		}
	}
	if err := recreateViewInTx(ctx, txSkipIdx, prod.ViewName, prod.TableName, viewCols); err != nil {
		t.Fatalf("recreateViewInTx fallback failed: %v", err)
	}
	var sawDropFallback, sawCreateFallback bool
	for _, rec := range txSkipIdx.execLog {
		if rec.sql == `DROP VIEW IF EXISTS "v_order"` {
			sawDropFallback = true
		}
		if strings.HasPrefix(rec.sql, `CREATE VIEW "v_order" AS SELECT `) {
			sawCreateFallback = true
		}
	}
	if !sawDropFallback || !sawCreateFallback {
		t.Fatalf("expected SAVEPOINT fallback to DROP+CREATE VIEW, got drop=%v create=%v", sawDropFallback, sawCreateFallback)
	}

	// TimescaleDB ALTER TABLE compression SQL must also quote reserved keyword table names.
	tsTx := &fakeTimescaleDB{
		queryHandler: func(sql string, _ ...any) pgx.Row {
			if strings.Contains(sql, "compression_enabled") {
				return fakeRow{scanFn: func(dest ...any) error {
					*(dest[0].(*bool)) = false
					return nil
				}}
			}
			return fakeRow{}
		},
	}
	if err := ensureHypertableInTx(ctx, tsTx, "order", DefaultTimescaleConfig()); err != nil {
		t.Fatalf("ensureHypertableInTx with reserved keyword failed: %v", err)
	}
	sawQuotedCompress := false
	for _, rec := range tsTx.execLog {
		if strings.Contains(rec.sql, `ALTER TABLE "order" SET (timescaledb.compress`) {
			sawQuotedCompress = true
		}
	}
	if !sawQuotedCompress {
		t.Fatalf("expected quoted ALTER TABLE \"order\" SET (timescaledb.compress...) in %+v", tsTx.execLog)
	}
}

func TestUpdateProductTableNameAndCollisionGuard(t *testing.T) {
	ctx := context.Background()
	st := New(nil, nil, "iot_reader")

	// Verify JSON contract for ProductUpdate.TableName
	raw, err := json.Marshal(ProductUpdate{Name: "P1", TableName: "custom_tbl"})
	if err != nil {
		t.Fatalf("marshal ProductUpdate: %v", err)
	}
	var decoded ProductUpdate
	if err := json.Unmarshal(raw, &decoded); err != nil || decoded.TableName != "custom_tbl" {
		t.Fatalf("ProductUpdate json roundtrip failed: raw=%s decoded=%+v err=%v", string(raw), decoded, err)
	}

	t.Run("reject_table_name_change_when_physical_table_exists", func(t *testing.T) {
		cur := model.Product{
			ID:            "prod_1",
			Name:          "Prod 1",
			DefaultCodec:  "mqtt_std",
			TableName:     "prod_1",
			ViewName:      "v_prod_1",
			HasLocalTable: true,
		}
		db := &fakePgxTx{
			queryHandler: func(sql string, _ ...any) pgx.Row {
				if strings.Contains(sql, "FROM sys_products WHERE id = $1 FOR UPDATE") {
					return fakeRow{scanFn: func(dest ...any) error {
						return scanFakeProductRow(cur, dest...)
					}}
				}
				return fakeRow{}
			},
		}
		_, _, _, _, err := st.updateProductInTx(ctx, db, nil, "prod_1", "Prod 1", "mqtt_std", "", ProductUpdate{
			Name:      "Prod 1",
			TableName: "new_tbl",
		})
		if !errors.Is(err, ErrInvalidIdentifier) {
			t.Fatalf("expected ErrInvalidIdentifier when HasLocalTable=true, got %v", err)
		}
	})

	t.Run("reject_invalid_or_sys_or_long_table_name", func(t *testing.T) {
		cur := model.Product{
			ID:            "prod_1",
			Name:          "Prod 1",
			DefaultCodec:  "mqtt_std",
			TableName:     "prod_1",
			ViewName:      "v_prod_1",
			HasLocalTable: false,
		}
		for _, bad := range []string{"sys_custom", strings.Repeat("a", 50), "BadCase", "1bad"} {
			db := &fakePgxTx{
				queryHandler: func(sql string, _ ...any) pgx.Row {
					if strings.Contains(sql, "FROM sys_products WHERE id = $1 FOR UPDATE") {
						return fakeRow{scanFn: func(dest ...any) error {
							return scanFakeProductRow(cur, dest...)
						}}
					}
					return fakeRow{}
				},
			}
			_, _, _, _, err := st.updateProductInTx(ctx, db, nil, "prod_1", "Prod 1", "mqtt_std", "", ProductUpdate{
				Name:      "Prod 1",
				TableName: bad,
			})
			if !errors.Is(err, ErrInvalidIdentifier) {
				t.Fatalf("table_name=%q expected ErrInvalidIdentifier, got %v", bad, err)
			}
		}
	})

	t.Run("reject_cross_collision_and_unrelated_regclass", func(t *testing.T) {
		cur := model.Product{
			ID:            "prod_1",
			Name:          "Prod 1",
			DefaultCodec:  "mqtt_std",
			TableName:     "prod_1",
			ViewName:      "v_prod_1",
			HasLocalTable: false,
		}
		// 1. Cross-collision with another product's view_name
		dbCross := &fakePgxTx{
			queryHandler: func(sql string, args ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "FROM sys_products WHERE id = $1 FOR UPDATE"):
					return fakeRow{scanFn: func(dest ...any) error {
						return scanFakeProductRow(cur, dest...)
					}}
				case strings.Contains(sql, "WHERE id <> $1") && strings.Contains(sql, "view_name = $2"):
					if len(args) >= 2 && args[1] == "v_other" {
						return fakeRow{scanFn: func(dest ...any) error {
							*(dest[0].(*string)) = "prod_other"
							return nil
						}}
					}
				}
				return fakeRow{}
			},
		}
		_, _, _, _, err := st.updateProductInTx(ctx, dbCross, nil, "prod_1", "Prod 1", "mqtt_std", "", ProductUpdate{
			Name:      "Prod 1",
			TableName: "v_other",
		})
		if !errors.Is(err, ErrAlreadyExists) {
			t.Fatalf("expected ErrAlreadyExists on cross-collision, got %v", err)
		}

		// 2. Unrelated PG relation via to_regclass
		dbReg := &fakePgxTx{
			queryHandler: func(sql string, args ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "FROM sys_products WHERE id = $1 FOR UPDATE"):
					return fakeRow{scanFn: func(dest ...any) error {
						return scanFakeProductRow(cur, dest...)
					}}
				case strings.Contains(sql, "SELECT to_regclass(quote_ident($1)) IS NOT NULL"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = len(args) > 0 && args[0] == "legacy_orphan"
						return nil
					}}
				}
				return fakeRow{}
			},
		}
		_, _, _, _, err = st.updateProductInTx(ctx, dbReg, nil, "prod_1", "Prod 1", "mqtt_std", "", ProductUpdate{
			Name:      "Prod 1",
			TableName: "legacy_orphan",
		})
		if !errors.Is(err, ErrAlreadyExists) {
			t.Fatalf("expected ErrAlreadyExists on existing PG relation, got %v", err)
		}
	})

	t.Run("update_table_name_and_view_name_when_has_local_table_false", func(t *testing.T) {
		cur := model.Product{
			ID:            "prod_1",
			Name:          "Prod 1",
			DefaultCodec:  "mqtt_std",
			TableName:     "prod_1",
			ViewName:      "v_prod_1",
			HasLocalTable: false,
		}
		var updatedArgs []any
		var updateSQL string
		db := &fakePgxTx{
			queryHandler: func(sql string, args ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "FROM sys_products WHERE id = $1 FOR UPDATE"):
					return fakeRow{scanFn: func(dest ...any) error {
						return scanFakeProductRow(cur, dest...)
					}}
				case strings.Contains(sql, "SELECT to_regclass(quote_ident($1)) IS NOT NULL"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = false
						return nil
					}}
				case strings.Contains(sql, "UPDATE sys_products"):
					updateSQL = sql
					updatedArgs = args
					saved := cur
					saved.Name = "Prod 1 Updated"
					saved.TableName = args[4].(string)
					saved.ViewName = args[5].(string)
					return fakeRow{scanFn: func(dest ...any) error {
						return scanFakeProductRow(saved, dest...)
					}}
				}
				return fakeRow{}
			},
		}
		saved, _, _, _, err := st.updateProductInTx(ctx, db, nil, "prod_1", "Prod 1 Updated", "mqtt_std", "desc", ProductUpdate{
			Name:      "Prod 1 Updated",
			TableName: "order",
		})
		if err != nil {
			t.Fatalf("updateProductInTx failed: %v", err)
		}
		if saved.TableName != "order" || saved.ViewName != "v_order" {
			t.Fatalf("expected updated table_name=order view_name=v_order, got %s / %s", saved.TableName, saved.ViewName)
		}
		if !strings.Contains(updateSQL, "table_name = $5") || !strings.Contains(updateSQL, "view_name = $6") {
			t.Fatalf("UPDATE sys_products missing table_name/view_name columns: %s", updateSQL)
		}
		if len(updatedArgs) < 6 || updatedArgs[4] != "order" || updatedArgs[5] != "v_order" {
			t.Fatalf("unexpected UPDATE args: %+v", updatedArgs)
		}
	})

	t.Run("business_ack_enabled_preserve_and_toggle", func(t *testing.T) {
		cur := model.Product{
			ID:                 "prod_ack",
			Name:               "Prod Ack",
			DefaultCodec:       "mqtt_std",
			TableName:          "prod_ack",
			ViewName:           "v_prod_ack",
			BusinessAckEnabled: true,
		}
		var updatedArgs []any
		var updateSQL string
		db := &fakePgxTx{
			queryHandler: func(sql string, args ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "FROM sys_products WHERE id = $1 FOR UPDATE"):
					return fakeRow{scanFn: func(dest ...any) error {
						return scanFakeProductRow(cur, dest...)
					}}
				case strings.Contains(sql, "UPDATE sys_products"):
					updateSQL = sql
					updatedArgs = args
					saved := cur
					saved.BusinessAckEnabled = args[10].(bool)
					return fakeRow{scanFn: func(dest ...any) error {
						return scanFakeProductRow(saved, dest...)
					}}
				}
				return fakeRow{}
			},
		}

		// Omitting BusinessAckEnabled (nil) must preserve existing true.
		savedKeep, _, _, _, err := st.updateProductInTx(ctx, db, nil, "prod_ack", "Prod Ack", "mqtt_std", "", ProductUpdate{
			Name: "Prod Ack",
		})
		if err != nil {
			t.Fatalf("updateProductInTx preserve failed: %v", err)
		}
		if !savedKeep.BusinessAckEnabled {
			t.Fatalf("expected BusinessAckEnabled preserved as true when nil")
		}
		if !strings.Contains(updateSQL, "business_ack_enabled = $11") || len(updatedArgs) != 11 || updatedArgs[10] != true {
			t.Fatalf("expected business_ack_enabled = $11 with true arg, got sql=%s args=%+v", updateSQL, updatedArgs)
		}

		// Providing BusinessAckEnabled=false must update it to false.
		falseVal := false
		savedOff, _, _, _, err := st.updateProductInTx(ctx, db, nil, "prod_ack", "Prod Ack", "mqtt_std", "", ProductUpdate{
			Name:               "Prod Ack",
			BusinessAckEnabled: &falseVal,
		})
		if err != nil {
			t.Fatalf("updateProductInTx disable failed: %v", err)
		}
		if savedOff.BusinessAckEnabled || updatedArgs[10] != false {
			t.Fatalf("expected BusinessAckEnabled updated to false, got saved=%v arg=%v", savedOff.BusinessAckEnabled, updatedArgs[10])
		}
	})
}

func TestCacheShardedTouchDeviceAndPresence(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	base := time.Now().UTC().Truncate(time.Second)

	for i := 0; i < 8; i++ {
		c.UpsertDeviceLocal(model.Device{
			ID:        fmt.Sprintf("dev-touch-%d", i),
			ProductID: "dtu_temperature",
			Protocol:  "mqtt_std",
			Status:    "provisioned",
		})
	}
	c.UpsertDeviceLocal(model.Device{
		ID:        "dev-disabled",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		Status:    "disabled",
	})
	c.UpsertDeviceLocal(model.Device{
		ID:        "dev-revoked",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		Status:    "revoked",
	})

	// Disabled, revoked, and unknown devices must be ignored by TouchDevice.
	c.TouchDevice("dev-disabled", base)
	c.TouchDevice("dev-revoked", base)
	c.TouchDevice("dev-unknown", base)
	if d, ok := c.GetDevice("dev-disabled"); !ok || d.Online {
		t.Fatalf("disabled device must remain offline after TouchDevice: %+v", d)
	}
	if d, ok := c.GetDevice("dev-revoked"); !ok || d.Online {
		t.Fatalf("revoked device must remain offline after TouchDevice: %+v", d)
	}
	c.touchMu.Lock()
	_, touchedUnknown := c.touches["dev-unknown"]
	_, touchedDisabled := c.touches["dev-disabled"]
	c.touchMu.Unlock()
	if touchedUnknown || touchedDisabled {
		t.Fatalf("disabled/unknown devices must not enter touches map")
	}

	// Concurrent TouchDevice + GetDevice + Devices stress test across shards.
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				id := fmt.Sprintf("dev-touch-%d", (workerID+i)%8)
				c.TouchDevice(id, base.Add(time.Duration(i)*time.Millisecond))
				_, _ = c.GetDevice(id)
				if i%10 == 0 {
					_ = c.Devices()
				}
			}
		}(w)
	}
	wg.Wait()

	for i := 0; i < 8; i++ {
		id := fmt.Sprintf("dev-touch-%d", i)
		d, ok := c.GetDevice(id)
		if !ok || !d.Online || d.Status != "active" || d.ActivatedAt == nil || d.LastSeenAt == nil {
			t.Fatalf("expected %s online & activated via presence shard, got %+v", id, d)
		}
	}

	// SetDeviceStatus("disabled") clears Online in presence shard immediately.
	c.SetDeviceStatus("dev-touch-0", "disabled")
	if d, ok := c.GetDevice("dev-touch-0"); !ok || d.Online || d.Status != "disabled" {
		t.Fatalf("expected dev-touch-0 offline & disabled, got %+v", d)
	}

	// Stale cutoff in flushTouches marks old presence entries offline without acquiring c.mu.Lock().
	staleTS := base.Add(-5 * time.Minute)
	ps := &c.presenceShards[shadowShardIdx("dev-touch-1")]
	ps.mu.Lock()
	pe := ps.entries["dev-touch-1"]
	pe.lastSeenAt = &staleTS
	ps.entries["dev-touch-1"] = pe
	ps.mu.Unlock()

	c.flushTouches(context.Background())

	if d, ok := c.GetDevice("dev-touch-1"); !ok || d.Online {
		t.Fatalf("expected stale dev-touch-1 marked offline by flushTouches, got %+v", d)
	}
	if d, ok := c.GetDevice("dev-touch-2"); !ok || !d.Online {
		t.Fatalf("expected fresh dev-touch-2 to remain online after flushTouches, got %+v", d)
	}
}

func TestCacheReloadDeviceProductAndCoalescedReload(t *testing.T) {
	st := New(nil, testReversibleKMS{}, "iot_reader")
	c := NewCache(st, 2*time.Minute)
	ctx := context.Background()

	// Seed an unrelated device that must survive ReloadDevice for another device.
	c.UpsertDeviceLocal(model.Device{
		ID:        "dev-other",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		Status:    "active",
	})

	var currentDev *model.Device = &model.Device{
		ID:            "dev-target",
		ProductID:     "dtu_temperature",
		ProductKey:    "pk_target",
		Protocol:      "mqtt_std",
		Status:        "active",
		SecretEnc:     "v1:gcm:secret-v1",
		ShadowReported: map[string]any{"temp": 24.0},
	}
	c.getDeviceFn = func(_ context.Context, id string) (*model.Device, error) {
		if id != "dev-target" || currentDev == nil {
			return nil, ErrNotFound
		}
		cp := *currentDev
		return &cp, nil
	}

	if err := c.ReloadDevice(ctx, "dev-target"); err != nil {
		t.Fatalf("ReloadDevice failed: %v", err)
	}
	if d, ok := c.GetDevice("dev-target"); !ok || d.ProductKey != "pk_target" {
		t.Fatalf("expected dev-target loaded, got ok=%v d=%+v", ok, d)
	}
	sumV1 := sha256.Sum256([]byte("secret-v1"))
	if got := c.LookupDevicesBySecretHash(hex.EncodeToString(sumV1[:])); len(got) != 1 || got[0].ID != "dev-target" {
		t.Fatalf("expected secret-v1 indexed after ReloadDevice, got %+v", got)
	}
	if d, ok := c.LookupDeviceByProductKeyPrefix("pk_target_dev-target"); !ok || d.ID != "dev-target" {
		t.Fatalf("expected pk prefix indexed after ReloadDevice, got ok=%v d=%+v", ok, d)
	}

	// Simulate deletion in PG -> ReloadDevice must evict only dev-target and keep dev-other.
	currentDev = nil
	if err := c.ReloadDevice(ctx, "dev-target"); err != nil {
		t.Fatalf("ReloadDevice missing row failed: %v", err)
	}
	if _, ok := c.GetDevice("dev-target"); ok {
		t.Fatalf("expected deleted dev-target evicted by ReloadDevice")
	}
	if len(c.LookupDevicesBySecretHash(hex.EncodeToString(sumV1[:]))) != 0 {
		t.Fatalf("expected dev-target secret index cleared on eviction")
	}
	if _, ok := c.GetDevice("dev-other"); !ok {
		t.Fatalf("unrelated dev-other must remain in cache")
	}

	// ReloadProduct updates products & productsByTable and cleans old table mapping.
	currentProd := &model.Product{
		ID:        "prod_dyn",
		Name:      "Dynamic",
		TableName: "tbl_v1",
		ViewName:  "v_tbl_v1",
	}
	c.getProductFn = func(_ context.Context, id string) (*model.Product, error) {
		if id != "prod_dyn" || currentProd == nil {
			return nil, pgx.ErrNoRows
		}
		cp := *currentProd
		return &cp, nil
	}
	if err := c.ReloadProduct(ctx, "prod_dyn"); err != nil {
		t.Fatalf("ReloadProduct failed: %v", err)
	}
	currentProd = &model.Product{
		ID:        "prod_dyn",
		Name:      "Dynamic Renamed",
		TableName: "tbl_v2",
		ViewName:  "v_tbl_v2",
	}
	if err := c.ReloadProduct(ctx, "prod_dyn"); err != nil {
		t.Fatalf("ReloadProduct rename failed: %v", err)
	}
	if got := c.ResolveProduct("", "", "tbl_v1"); got != nil && got.ID == "prod_dyn" {
		t.Fatalf("stale productsByTable[tbl_v1] should have been removed")
	}
	if got := c.ResolveProduct("", "", "tbl_v2"); got == nil || got.ID != "prod_dyn" {
		t.Fatalf("expected productsByTable[tbl_v2] to resolve prod_dyn, got %+v", got)
	}
	currentProd = nil
	if err := c.ReloadProduct(ctx, "prod_dyn"); err != nil {
		t.Fatalf("ReloadProduct delete failed: %v", err)
	}
	if _, ok := c.GetProduct("prod_dyn"); ok {
		t.Fatalf("expected prod_dyn removed when pgx.ErrNoRows returned")
	}

	// Coalesced Cache.Reload(ctx) under a 16-goroutine burst executes at most 2 scans.
	var scans atomic.Int32
	gate := make(chan struct{})
	firstEntered := make(chan struct{})
	c.reloadFn = func(_ context.Context) error {
		n := scans.Add(1)
		if n == 1 {
			close(firstEntered)
			<-gate
		}
		return nil
	}

	const burst = 16
	errs := make(chan error, burst)
	go func() {
		errs <- c.Reload(ctx)
	}()
	<-firstEntered

	for i := 1; i < burst; i++ {
		go func() {
			errs <- c.Reload(ctx)
		}()
	}
	time.Sleep(25 * time.Millisecond)
	close(gate)

	for i := 0; i < burst; i++ {
		if err := <-errs; err != nil {
			t.Fatalf("coalesced Reload returned error: %v", err)
		}
	}
	if gotScans := scans.Load(); gotScans < 1 || gotScans > 2 {
		t.Fatalf("expected 16-goroutine burst Reload to coalesce to 1..2 scans, got %d", gotScans)
	}
}

func TestCacheGetDeviceShadowDirty(t *testing.T) {
	c := NewCache(nil, 2*time.Minute)
	if m, ts := c.GetDeviceShadowDirty(""); m != nil || ts != nil {
		t.Fatalf("expected nil,nil for empty deviceID, got %v %v", m, ts)
	}
	if m, ts := c.GetDeviceShadowDirty("missing"); m != nil || ts != nil {
		t.Fatalf("expected nil,nil for missing deviceID, got %v %v", m, ts)
	}

	t1 := time.Date(2026, 12, 9, 11, 0, 0, 0, time.UTC)
	t2 := t1.Add(3 * time.Second)
	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-dirty-1",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		DedupKey:  "d-1",
		DeviceTS:  t1,
		RecvTS:    t1,
		Fields:    map[string]any{"temp": 22.5, "humidity": 50.0},
	}, []string{"s1"}, "routed")

	dirty, ts := c.GetDeviceShadowDirty("dev-dirty-1")
	if ts == nil || !ts.Equal(t1) || len(dirty) != 2 || dirty["temp"] != 22.5 || dirty["humidity"] != 50.0 {
		t.Fatalf("unexpected GetDeviceShadowDirty: map=%+v ts=%v", dirty, ts)
	}
	// Mutating returned map must not affect internal dirtyShadows.
	dirty["temp"] = 999.0
	dirtyCheck, _ := c.GetDeviceShadowDirty("dev-dirty-1")
	if dirtyCheck["temp"] != 22.5 {
		t.Fatalf("GetDeviceShadowDirty leaked internal map reference")
	}

	// Simulate flush clearing dirtyShadows, then record a single-field delta.
	c.shadowMu.Lock()
	c.dirtyShadows = make(map[string]DeviceShadowUpdate)
	c.shadowMu.Unlock()

	if m, ts := c.GetDeviceShadowDirty("dev-dirty-1"); m != nil || ts != nil {
		t.Fatalf("expected nil,nil after dirtyShadows flush, got %v %v", m, ts)
	}

	c.RecordShadowAndTrace(model.TelemetryEvent{
		DeviceID:  "dev-dirty-1",
		ProductID: "dtu_temperature",
		Protocol:  "mqtt_std",
		DedupKey:  "d-2",
		DeviceTS:  t2,
		RecvTS:    t2,
		Fields:    map[string]any{"pressure": 100.8},
	}, []string{"s1"}, "routed")

	dirty2, ts2 := c.GetDeviceShadowDirty("dev-dirty-1")
	if ts2 == nil || !ts2.Equal(t2) || len(dirty2) != 1 || dirty2["pressure"] != 100.8 {
		t.Fatalf("expected only unflushed delta field pressure, got map=%+v ts=%v", dirty2, ts2)
	}
}

func TestUpdateRouteWithOrphanProtection(t *testing.T) {
	ctx := context.Background()
	st := New(nil, nil, "iot_reader")
	now := time.Now().UTC()

	t.Run("reconciles_previous_sink_when_sink_id_changes", func(t *testing.T) {
		tx := &fakePgxTx{
			queryHandler: func(sql string, args ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "SELECT sink_id FROM sys_routes WHERE id = $1 FOR UPDATE"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*string)) = "sink-old"
						return nil
					}}
				case strings.Contains(sql, "INSERT INTO sys_routes"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*string)) = args[0].(string)
						*(dest[1].(*string)) = args[1].(string)
						*(dest[2].(*string)) = args[2].(string)
						*(dest[3].(*string)) = args[3].(string)
						*(dest[4].(*string)) = args[4].(string)
						*(dest[5].(*string)) = args[5].(string)
						*(dest[6].(*string)) = args[6].(string)
						*(dest[7].(*bool)) = args[7].(bool)
						*(dest[8].(*int)) = args[8].(int)
						*(dest[9].(*time.Time)) = now
						*(dest[10].(*time.Time)) = now
						return nil
					}}
				case strings.Contains(sql, "FROM sys_sinks WHERE id = $1 FOR UPDATE"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*string)) = "active"
						return nil
					}}
				case strings.Contains(sql, "SELECT COUNT(*) FROM sys_routes WHERE sink_id = $1"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*int64)) = 0
						return nil
					}}
				case strings.Contains(sql, "EXISTS(") && strings.Contains(sql, "FROM sys_outbox") && strings.Contains(sql, "'pending'"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = true // hasActive -> draining
						return nil
					}}
				case strings.Contains(sql, "EXISTS(") && strings.Contains(sql, "FROM sys_outbox") && strings.Contains(sql, "'dead_letter'"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = false
						return nil
					}}
				}
				return fakeRow{}
			},
		}

		saved, summary, err := st.updateRouteWithOrphanProtectionInTx(ctx, tx, model.Route{
			ID:        "r-1",
			Name:      "Route 1",
			ProductID: "dtu_temperature",
			SinkID:    "sink-new",
			Enabled:   true,
			Priority:  10,
		})
		if err != nil {
			t.Fatalf("updateRouteWithOrphanProtectionInTx failed: %v", err)
		}
		if saved.SinkID != "sink-new" {
			t.Fatalf("expected saved SinkID=sink-new, got %q", saved.SinkID)
		}
		if summary == nil || len(summary.DrainingSinks) != 1 || summary.DrainingSinks[0] != "sink-old" {
			t.Fatalf("expected sink-old marked draining, got %+v", summary)
		}
		sawDrainingUpdate := false
		for _, rec := range tx.execLog {
			if strings.Contains(rec.sql, "lifecycle_status = 'draining'") && len(rec.args) == 1 && rec.args[0] == "sink-old" {
				sawDrainingUpdate = true
			}
		}
		if !sawDrainingUpdate {
			t.Fatalf("expected UPDATE sys_sinks SET lifecycle_status = 'draining' for sink-old")
		}
	})

	t.Run("skips_orphan_reconciliation_when_sink_id_unchanged", func(t *testing.T) {
		tx := &fakePgxTx{
			queryHandler: func(sql string, args ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "SELECT sink_id FROM sys_routes WHERE id = $1 FOR UPDATE"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*string)) = "sink-same"
						return nil
					}}
				case strings.Contains(sql, "INSERT INTO sys_routes"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*string)) = args[0].(string)
						*(dest[1].(*string)) = args[1].(string)
						*(dest[2].(*string)) = args[2].(string)
						*(dest[3].(*string)) = args[3].(string)
						*(dest[4].(*string)) = args[4].(string)
						*(dest[5].(*string)) = args[5].(string)
						*(dest[6].(*string)) = args[6].(string)
						*(dest[7].(*bool)) = args[7].(bool)
						*(dest[8].(*int)) = args[8].(int)
						*(dest[9].(*time.Time)) = now
						*(dest[10].(*time.Time)) = now
						return nil
					}}
				}
				return fakeRow{}
			},
		}

		saved, summary, err := st.updateRouteWithOrphanProtectionInTx(ctx, tx, model.Route{
			ID:        "r-1",
			Name:      "Route 1",
			ProductID: "dtu_temperature",
			SinkID:    "sink-same",
			Enabled:   true,
			Priority:  10,
		})
		if err != nil {
			t.Fatalf("updateRouteWithOrphanProtectionInTx failed: %v", err)
		}
		if saved.SinkID != "sink-same" || summary == nil ||
			len(summary.CleanedSinks) != 0 || len(summary.DrainingSinks) != 0 || len(summary.ArchivedSinks) != 0 {
			t.Fatalf("expected no orphan transitions when sink_id unchanged, got saved=%+v summary=%+v", saved, summary)
		}
		for _, q := range tx.queryLog {
			if strings.Contains(q.sql, "FROM sys_sinks") {
				t.Fatalf("reconcileOrphanSinksInTx must not run when sink_id is unchanged")
			}
		}
	})
}

func TestOrphanSinkChecksUseExistsQueries(t *testing.T) {
	ctx := context.Background()

	newOrphanTx := func(curStatus string, routeCnt int64, hasActive, hasDead bool) *fakePgxTx {
		return &fakePgxTx{
			queryHandler: func(sql string, _ ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "FROM sys_sinks WHERE id = $1 FOR UPDATE"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*string)) = curStatus
						return nil
					}}
				case strings.Contains(sql, "SELECT COUNT(*) FROM sys_routes WHERE sink_id = $1"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*int64)) = routeCnt
						return nil
					}}
				case strings.Contains(sql, "EXISTS(") && strings.Contains(sql, "'pending'"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = hasActive
						return nil
					}}
				case strings.Contains(sql, "EXISTS(") && strings.Contains(sql, "'dead_letter'"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = hasDead
						return nil
					}}
				default:
					return fakeRow{}
				}
			},
		}
	}

	assertNoFilterCount := func(t *testing.T, tx *fakePgxTx) {
		t.Helper()
		for _, q := range tx.queryLog {
			if strings.Contains(q.sql, "FILTER") {
				t.Fatalf("expected O(1) EXISTS queries instead of COUNT(*) FILTER, got:\n%s", q.sql)
			}
		}
	}

	// reconcileOrphanSinksInTx: empty -> deleted
	txClean := newOrphanTx("active", 0, false, false)
	sumClean, err := reconcileOrphanSinksInTx(ctx, txClean, []string{"sk-empty"})
	if err != nil {
		t.Fatalf("reconcileOrphanSinksInTx empty failed: %v", err)
	}
	assertNoFilterCount(t, txClean)
	if len(sumClean.CleanedSinks) != 1 || sumClean.CleanedSinks[0] != "sk-empty" {
		t.Fatalf("expected sk-empty cleaned, got %+v", sumClean)
	}

	// reconcileOrphanSinksInTx: dead_letter only -> archived
	txArch := newOrphanTx("active", 0, false, true)
	sumArch, err := reconcileOrphanSinksInTx(ctx, txArch, []string{"sk-dead"})
	if err != nil {
		t.Fatalf("reconcileOrphanSinksInTx dead_letter failed: %v", err)
	}
	assertNoFilterCount(t, txArch)
	if len(sumArch.ArchivedSinks) != 1 || sumArch.ArchivedSinks[0] != "sk-dead" {
		t.Fatalf("expected sk-dead archived, got %+v", sumArch)
	}

	// finalizeDrainingSinkIfEmptyInTx: active backlog -> stays draining without second EXISTS query
	txActive := newOrphanTx("draining", 0, true, false)
	commitActive, resActive, err := finalizeDrainingSinkIfEmptyInTx(ctx, txActive, "sk-drain")
	if err != nil || commitActive || resActive != "" {
		t.Fatalf("expected draining sink with active backlog to stay draining, got commit=%v res=%q err=%v", commitActive, resActive, err)
	}
	assertNoFilterCount(t, txActive)

	// finalizeDrainingSinkIfEmptyInTx: dead_letter only -> archived
	txFinalArch := newOrphanTx("draining", 0, false, true)
	commitArch, resFinalArch, err := finalizeDrainingSinkIfEmptyInTx(ctx, txFinalArch, "sk-drain-dead")
	if err != nil || !commitArch || resFinalArch != "archived" {
		t.Fatalf("expected archived, got commit=%v res=%q err=%v", commitArch, resFinalArch, err)
	}
	assertNoFilterCount(t, txFinalArch)

	// finalizeDrainingSinkIfEmptyInTx: empty -> deleted
	txFinalDel := newOrphanTx("draining", 0, false, false)
	commitDel, resFinalDel, err := finalizeDrainingSinkIfEmptyInTx(ctx, txFinalDel, "sk-drain-empty")
	if err != nil || !commitDel || resFinalDel != "deleted" {
		t.Fatalf("expected deleted, got commit=%v res=%q err=%v", commitDel, resFinalDel, err)
	}
	assertNoFilterCount(t, txFinalDel)
	sawChunkedDelete := false
	for _, rec := range txFinalDel.execLog {
		if strings.Contains(rec.sql, "DELETE FROM sys_outbox") && strings.Contains(rec.sql, "LIMIT $2") && len(rec.args) == 2 && rec.args[1] == sinkOutboxDeleteChunk {
			sawChunkedDelete = true
		}
	}
	if !sawChunkedDelete {
		t.Fatalf("expected chunked 5000-row delivered outbox delete in finalizeDrainingSinkIfEmptyInTx")
	}
}

func TestReplayOutboxDeadLettersInTx_ReactivatesArchivedSinks(t *testing.T) {
	ctx := context.Background()
	tx := &fakePgxTx{
		queryHandler: func(sql string, _ ...any) pgx.Row {
			if strings.Contains(sql, "WITH replayed AS") {
				return fakeRow{scanFn: func(dest ...any) error {
					*(dest[0].(*int64)) = 3
					*(dest[1].(*[]string)) = []string{"sk-arch-1", "sk-active-2"}
					return nil
				}}
			}
			return fakeRow{}
		},
	}

	replayed, err := replayOutboxDeadLettersInTx(ctx, tx, "", []int64{10, 11, 12}, 12*time.Hour)
	if err != nil {
		t.Fatalf("replayOutboxDeadLettersInTx failed: %v", err)
	}
	if replayed != 3 {
		t.Fatalf("expected 3 replayed, got %d", replayed)
	}
	var sawReactivate bool
	for _, rec := range tx.execLog {
		if strings.Contains(rec.sql, "UPDATE sys_sinks") &&
			strings.Contains(rec.sql, "lifecycle_status = 'draining'") &&
			strings.Contains(rec.sql, "enabled = TRUE") &&
			strings.Contains(rec.sql, "lifecycle_status = 'archived'") {
			sawReactivate = true
		}
	}
	if !sawReactivate {
		t.Fatalf("expected archived sink reactivation UPDATE in replayOutboxDeadLettersInTx, execLog=%+v", tx.execLog)
	}
}

func TestFlushDeviceShadowsSQL_OutOfOrderProtection(t *testing.T) {
	for _, want := range []string{
		"WHEN d.shadow_updated_at IS NULL OR v.ts >= d.shadow_updated_at",
		"COALESCE(d.shadow_reported, '{}'::jsonb) || v.reported::jsonb",
		"ELSE v.reported::jsonb || COALESCE(d.shadow_reported, '{}'::jsonb)",
		"GREATEST(COALESCE(d.shadow_updated_at, v.ts), v.ts)",
	} {
		if !strings.Contains(flushDeviceShadowsSQL, want) {
			t.Fatalf("flushDeviceShadowsSQL missing %q:\n%s", want, flushDeviceShadowsSQL)
		}
	}
}

func TestUpsertProductInTx_PreservesBusinessAckWhenNil(t *testing.T) {
	ctx := context.Background()
	st := New(nil, nil, "iot_reader")
	existing := model.Product{
		ID:                 "prod_ack",
		Name:               "Ack Product",
		DefaultCodec:       "mqtt_std",
		TableName:          "prod_ack",
		ViewName:           "v_prod_ack",
		LocalPGEnabled:     false,
		BusinessAckEnabled: true,
	}

	makeTx := func(capturedAck *bool) *fakePgxTx {
		return &fakePgxTx{
			queryHandler: func(sql string, args ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "FROM sys_products WHERE id = $1 FOR UPDATE"):
					return fakeRow{scanFn: func(dest ...any) error {
						return scanFakeProductRow(existing, dest...)
					}}
				case strings.Contains(sql, "FROM sys_products") && strings.Contains(sql, "table_name ="):
					return fakeRow{scanFn: func(_ ...any) error {
						return pgx.ErrNoRows
					}}
				case strings.Contains(sql, "INSERT INTO sys_products"):
					*capturedAck = args[6].(bool)
					saved := existing
					saved.BusinessAckEnabled = *capturedAck
					return fakeRow{scanFn: func(dest ...any) error {
						return scanFakeProductRow(saved, dest...)
					}}
				default:
					return fakeRow{}
				}
			},
		}
	}

	// 1. businessAckEnabled == nil preserves existing true inside FOR UPDATE TX.
	var gotNilAck bool
	saved1, _, _, err := st.upsertProductInTx(ctx, makeTx(&gotNilAck), model.Product{
		ID:        "prod_ack",
		Name:      "Ack Product Updated",
		TableName: "prod_ack",
		ViewName:  "v_prod_ack",
	}, nil, nil, nil)
	if err != nil {
		t.Fatalf("upsertProductInTx nil flag failed: %v", err)
	}
	if !gotNilAck || !saved1.BusinessAckEnabled {
		t.Fatalf("expected BusinessAckEnabled=true preserved when nil, got arg=%v saved=%v", gotNilAck, saved1.BusinessAckEnabled)
	}

	// 2. Explicit false updates BusinessAckEnabled to false.
	var gotFalseAck bool
	explicitFalse := false
	saved2, _, _, err := st.upsertProductInTx(ctx, makeTx(&gotFalseAck), model.Product{
		ID:        "prod_ack",
		Name:      "Ack Product Disabled",
		TableName: "prod_ack",
		ViewName:  "v_prod_ack",
	}, nil, nil, &explicitFalse)
	if err != nil {
		t.Fatalf("upsertProductInTx false flag failed: %v", err)
	}
	if gotFalseAck || saved2.BusinessAckEnabled {
		t.Fatalf("expected BusinessAckEnabled=false when explicitly false, got arg=%v saved=%v", gotFalseAck, saved2.BusinessAckEnabled)
	}
}
