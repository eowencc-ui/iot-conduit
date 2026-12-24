package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"iot-hub/internal/model"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type fakeRow struct {
	scanFn func(dest ...any) error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.scanFn == nil {
		return pgx.ErrNoRows
	}
	return r.scanFn(dest...)
}

type recordedSQL struct {
	sql  string
	args []any
}

type fakeTimescaleDB struct {
	execLog      []recordedSQL
	queryLog     []recordedSQL
	queryHandler func(sql string, args ...any) pgx.Row
	execHandler  func(sql string, args ...any) error
}

func (f *fakeTimescaleDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	f.queryLog = append(f.queryLog, recordedSQL{sql: sql, args: args})
	if f.queryHandler != nil {
		return f.queryHandler(sql, args...)
	}
	return fakeRow{}
}

func (f *fakeTimescaleDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	f.execLog = append(f.execLog, recordedSQL{sql: sql, args: args})
	if f.execHandler != nil {
		return pgconn.CommandTag{}, f.execHandler(sql, args...)
	}
	return pgconn.CommandTag{}, nil
}

func TestNormalizePGInterval(t *testing.T) {
	validCases := []struct {
		in   string
		want string
	}{
		{"1 day", "1 day"},
		{"7 days", "7 days"},
		{"24 hours", "24 hours"},
		{"7d", "7 days"},
		{"1d", "1 day"},
		{"24h", "24 hours"},
		{"1h", "1 hour"},
		{"30m", "30 minutes"},
		{"1 minute", "1 minute"},
		{"45s", "45 seconds"},
		{"2w", "2 weeks"},
		{"1 week", "1 week"},
		{"1 month", "1 month"},
		{"3 months", "3 months"},
		{"  7   DAYS ", "7 days"},
	}
	for _, tc := range validCases {
		got, err := NormalizePGInterval(tc.in)
		if err != nil {
			t.Fatalf("NormalizePGInterval(%q) unexpected err: %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("NormalizePGInterval(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	invalidCases := []string{
		"",
		"   ",
		"0 days",
		"-1 day",
		"1.5 days",
		"100001 days",
		"7 days; DROP TABLE sys_devices;--",
		"7 days' OR '1'='1",
		"7d\nSELECT 1",
		"1 day 2 hours",
		"abc",
		"7 decades",
		"day",
	}
	for _, raw := range invalidCases {
		got, err := NormalizePGInterval(raw)
		if err == nil {
			t.Fatalf("NormalizePGInterval(%q) = %q, expected error", raw, got)
		}
		if !errors.Is(err, ErrInvalidTimescaleInterval) {
			t.Fatalf("NormalizePGInterval(%q) err=%v, want ErrInvalidTimescaleInterval", raw, err)
		}
	}
}

func TestNormalizeTimescaleConfig(t *testing.T) {
	def, err := NormalizeTimescaleConfig(TimescaleConfig{})
	if err != nil {
		t.Fatalf("empty config should use safe defaults, got err: %v", err)
	}
	if def.Mode != "auto" || def.ChunkInterval != "7 days" || def.CompressAfter != "7 days" || def.RetentionDays != 0 {
		t.Fatalf("unexpected defaults: %+v", def)
	}

	norm, err := NormalizeTimescaleConfig(TimescaleConfig{
		Mode:          "TRUE",
		ChunkInterval: "1d",
		CompressAfter: "24h",
		RetentionDays: 90,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if norm.Mode != "true" || norm.ChunkInterval != "1 day" || norm.CompressAfter != "24 hours" || norm.RetentionDays != 90 {
		t.Fatalf("unexpected normalized config: %+v", norm)
	}

	if _, err := NormalizeTimescaleConfig(TimescaleConfig{Mode: "enabled"}); !errors.Is(err, ErrInvalidTimescaleMode) {
		t.Fatalf("expected ErrInvalidTimescaleMode, got %v", err)
	}
	if _, err := NormalizeTimescaleConfig(TimescaleConfig{ChunkInterval: "7 days; DROP TABLE x"}); !errors.Is(err, ErrInvalidTimescaleInterval) {
		t.Fatalf("expected ErrInvalidTimescaleInterval for chunk_interval, got %v", err)
	}
	if _, err := NormalizeTimescaleConfig(TimescaleConfig{CompressAfter: "0h"}); !errors.Is(err, ErrInvalidTimescaleInterval) {
		t.Fatalf("expected ErrInvalidTimescaleInterval for compress_after, got %v", err)
	}
	if _, err := NormalizeTimescaleConfig(TimescaleConfig{RetentionDays: -1}); !errors.Is(err, ErrInvalidTimescaleRetention) {
		t.Fatalf("expected ErrInvalidTimescaleRetention for negative retention, got %v", err)
	}
	if _, err := NormalizeTimescaleConfig(TimescaleConfig{RetentionDays: 40000}); !errors.Is(err, ErrInvalidTimescaleRetention) {
		t.Fatalf("expected ErrInvalidTimescaleRetention for excessive retention, got %v", err)
	}
}

func TestInitTimescale_VanillaPGAndTimescaleDBModes(t *testing.T) {
	ctx := context.Background()

	t.Run("vanilla_pg_auto_succeeds_with_zero_ddl", func(t *testing.T) {
		st := New(nil, nil, "iot_reader")
		st.SetTimescaleConfig(TimescaleConfig{Mode: "auto"})
		db := &fakeTimescaleDB{} // all queries return pgx.ErrNoRows

		if err := st.initTimescaleWithDB(ctx, db); err != nil {
			t.Fatalf("vanilla PG mode=auto must not fail, got: %v", err)
		}
		if len(db.execLog) != 0 {
			t.Fatalf("vanilla PG must incur zero DDL Exec calls, got %d: %+v", len(db.execLog), db.execLog)
		}
		if st.TimescaleEnabled() || st.activeTimescaleConfig() != nil {
			t.Fatalf("expected TimescaleDB disabled on vanilla PG")
		}

		status := st.getTimescaleStatusWithDB(ctx, db)
		if status.Available || status.Enabled || status.Mode != "auto" || status.Version != "" {
			t.Fatalf("unexpected vanilla PG status: %+v", status)
		}
		if status.ChunkInterval != "7 days" || status.CompressAfter != "7 days" || status.RetentionDays != 0 {
			t.Fatalf("unexpected default intervals in status: %+v", status)
		}
		if !strings.Contains(status.LicenseNotice, "TSL") {
			t.Fatalf("expected TSL license notice, got %q", status.LicenseNotice)
		}
		for _, q := range db.queryLog {
			if strings.Contains(q.sql, "timescaledb_information") {
				t.Fatalf("vanilla PG GetTimescaleStatus must not query timescaledb_information views: %s", q.sql)
			}
		}
	})

	t.Run("vanilla_pg_mode_true_fails_clearly", func(t *testing.T) {
		st := New(nil, nil, "iot_reader")
		st.SetTimescaleConfig(TimescaleConfig{Mode: "true"})
		db := &fakeTimescaleDB{}

		err := st.initTimescaleWithDB(ctx, db)
		if !errors.Is(err, ErrTimescaleUnavailable) {
			t.Fatalf("expected ErrTimescaleUnavailable when mode=true on vanilla PG, got: %v", err)
		}
		if st.TimescaleEnabled() {
			t.Fatalf("expected TimescaleEnabled() == false after failure")
		}
	})

	t.Run("timescaledb_present_auto_enables_and_reports_status", func(t *testing.T) {
		st := New(nil, nil, "iot_reader")
		st.SetTimescaleConfig(TimescaleConfig{
			Mode:          "auto",
			ChunkInterval: "1d",
			CompressAfter: "24h",
			RetentionDays: 30,
		})
		db := &fakeTimescaleDB{
			queryHandler: func(sql string, _ ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "FROM pg_extension"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*string)) = "2.18.2"
						return nil
					}}
				case strings.Contains(sql, "timescaledb_information.hypertables"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*int)) = 4
						return nil
					}}
				case strings.Contains(sql, "timescaledb_information.chunks"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*int)) = 12
						return nil
					}}
				default:
					return fakeRow{}
				}
			},
		}

		if err := st.initTimescaleWithDB(ctx, db); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !st.TimescaleEnabled() || st.activeTimescaleConfig() == nil {
			t.Fatalf("expected TimescaleDB enabled")
		}
		status := st.getTimescaleStatusWithDB(ctx, db)
		if !status.Available || !status.Enabled || status.Version != "2.18.2" ||
			status.ChunkInterval != "1 day" || status.CompressAfter != "24 hours" ||
			status.RetentionDays != 30 || status.HypertablesCount != 4 || status.CompressedChunksCount != 12 {
			t.Fatalf("unexpected TimescaleStatus: %+v", status)
		}
	})

	t.Run("timescaledb_present_mode_false_stays_disabled", func(t *testing.T) {
		st := New(nil, nil, "iot_reader")
		st.SetTimescaleConfig(TimescaleConfig{Mode: "false"})
		db := &fakeTimescaleDB{
			queryHandler: func(sql string, _ ...any) pgx.Row {
				if strings.Contains(sql, "FROM pg_extension") {
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*string)) = "2.18.2"
						return nil
					}}
				}
				return fakeRow{}
			},
		}

		if err := st.initTimescaleWithDB(ctx, db); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if st.TimescaleEnabled() || st.activeTimescaleConfig() != nil {
			t.Fatalf("mode=false must keep TimescaleDB disabled")
		}
		if len(db.execLog) != 0 {
			t.Fatalf("mode=false must execute zero DDL, got %+v", db.execLog)
		}
		status := st.getTimescaleStatusWithDB(ctx, db)
		if !status.Available || status.Enabled || status.Mode != "false" || status.Version != "2.18.2" {
			t.Fatalf("unexpected status for mode=false: %+v", status)
		}
	})

	t.Run("timescaledb_available_extension_auto_created", func(t *testing.T) {
		st := New(nil, nil, "iot_reader")
		st.SetTimescaleConfig(TimescaleConfig{Mode: "true"})
		created := false
		db := &fakeTimescaleDB{
			queryHandler: func(sql string, _ ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "FROM pg_extension"):
					if !created {
						return fakeRow{}
					}
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*string)) = "2.18.2"
						return nil
					}}
				case strings.Contains(sql, "FROM pg_available_extensions"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*string)) = "2.18.2"
						return nil
					}}
				default:
					return fakeRow{}
				}
			},
			execHandler: func(sql string, _ ...any) error {
				if strings.Contains(sql, "CREATE EXTENSION IF NOT EXISTS timescaledb") {
					created = true
				}
				return nil
			},
		}

		if err := st.initTimescaleWithDB(ctx, db); err != nil {
			t.Fatalf("expected CREATE EXTENSION fallback to succeed, got: %v", err)
		}
		if !created || !st.TimescaleEnabled() {
			t.Fatalf("expected extension created and enabled, created=%v enabled=%v", created, st.TimescaleEnabled())
		}
	})

	t.Run("invalid_config_rejected_before_db_access", func(t *testing.T) {
		st := New(nil, nil, "iot_reader")
		st.SetTimescaleConfig(TimescaleConfig{
			Mode:          "auto",
			ChunkInterval: "7 days; DROP TABLE sys_devices",
		})
		db := &fakeTimescaleDB{}
		if err := st.initTimescaleWithDB(ctx, db); !errors.Is(err, ErrInvalidTimescaleInterval) {
			t.Fatalf("expected ErrInvalidTimescaleInterval, got %v", err)
		}
		if len(db.queryLog) != 0 || len(db.execLog) != 0 {
			t.Fatalf("invalid config must not issue any DB calls")
		}
	})
}

func TestEnsureHypertableInTx(t *testing.T) {
	ctx := context.Background()

	t.Run("new_hypertable_without_retention", func(t *testing.T) {
		tx := &fakeTimescaleDB{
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
		err := ensureHypertableInTx(ctx, tx, "dtu_temperature", TimescaleConfig{
			Mode:          "auto",
			ChunkInterval: "7d",
			CompressAfter: "7d",
			RetentionDays: 0,
		})
		if err != nil {
			t.Fatalf("ensureHypertableInTx failed: %v", err)
		}

		var sawCreate, sawAlterCompress, sawCompressPolicy, sawRetentionPolicy bool
		for _, rec := range tx.execLog {
			switch {
			case strings.Contains(rec.sql, "create_hypertable"):
				sawCreate = true
				if len(rec.args) != 2 || rec.args[0] != "dtu_temperature" || rec.args[1] != "7 days" {
					t.Fatalf("unexpected create_hypertable args: %+v", rec.args)
				}
			case strings.Contains(rec.sql, "timescaledb.compress_segmentby = 'device_id'") &&
				strings.Contains(rec.sql, "timescaledb.compress_orderby = 'device_ts DESC'"):
				sawAlterCompress = true
			case strings.Contains(rec.sql, "add_compression_policy"):
				sawCompressPolicy = true
				if len(rec.args) != 2 || rec.args[0] != "dtu_temperature" || rec.args[1] != "7 days" {
					t.Fatalf("unexpected add_compression_policy args: %+v", rec.args)
				}
			case strings.Contains(rec.sql, "add_retention_policy"):
				sawRetentionPolicy = true
			}
		}
		if !sawCreate || !sawAlterCompress || !sawCompressPolicy {
			t.Fatalf("missing expected hypertable DDL: create=%v alterCompress=%v compressPolicy=%v",
				sawCreate, sawAlterCompress, sawCompressPolicy)
		}
		if sawRetentionPolicy {
			t.Fatalf("retention policy must NOT be added when RetentionDays == 0")
		}
	})

	t.Run("with_retention_policy", func(t *testing.T) {
		tx := &fakeTimescaleDB{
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
		err := ensureHypertableInTx(ctx, tx, "sensor_env", TimescaleConfig{
			Mode:          "true",
			ChunkInterval: "1 day",
			CompressAfter: "24 hours",
			RetentionDays: 180,
		})
		if err != nil {
			t.Fatalf("ensureHypertableInTx failed: %v", err)
		}
		sawRetention := false
		for _, rec := range tx.execLog {
			if strings.Contains(rec.sql, "add_retention_policy") && strings.Contains(rec.sql, "make_interval(days => $2::int)") {
				sawRetention = true
				if len(rec.args) != 2 || rec.args[0] != "sensor_env" || rec.args[1] != 180 {
					t.Fatalf("unexpected add_retention_policy args: %+v", rec.args)
				}
			}
		}
		if !sawRetention {
			t.Fatalf("expected add_retention_policy when RetentionDays == 180")
		}
	})

	t.Run("already_compressed_hypertable_skips_alter_compress", func(t *testing.T) {
		tx := &fakeTimescaleDB{
			queryHandler: func(sql string, _ ...any) pgx.Row {
				if strings.Contains(sql, "compression_enabled") {
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = true
						return nil
					}}
				}
				return fakeRow{}
			},
		}
		err := ensureHypertableInTx(ctx, tx, "dtu_temperature", DefaultTimescaleConfig())
		if err != nil {
			t.Fatalf("ensureHypertableInTx failed: %v", err)
		}
		for _, rec := range tx.execLog {
			if strings.Contains(rec.sql, "timescaledb.compress_segmentby") {
				t.Fatalf("must skip ALTER TABLE SET (timescaledb.compress, ...) when compression is already enabled")
			}
		}
	})

	t.Run("apache_only_license_rolls_back_savepoint_gracefully", func(t *testing.T) {
		tx := &fakeTimescaleDB{
			queryHandler: func(sql string, _ ...any) pgx.Row {
				if strings.Contains(sql, "compression_enabled") {
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = false
						return nil
					}}
				}
				return fakeRow{}
			},
			execHandler: func(sql string, _ ...any) error {
				if strings.Contains(sql, "timescaledb.compress") {
					return &pgconn.PgError{
						Code:    "0A000",
						Message: "functionality not supported under the current license",
					}
				}
				return nil
			},
		}
		if err := ensureHypertableInTx(ctx, tx, "dtu_temperature", DefaultTimescaleConfig()); err != nil {
			t.Fatalf("Apache-only license error should degrade gracefully, got: %v", err)
		}
		sawRollback := false
		for _, rec := range tx.execLog {
			if strings.Contains(rec.sql, "ROLLBACK TO SAVEPOINT sp_tsdb_compress") {
				sawRollback = true
			}
		}
		if !sawRollback {
			t.Fatalf("expected savepoint rollback on TSL license error")
		}
	})

	t.Run("rejects_invalid_table_identifier", func(t *testing.T) {
		tx := &fakeTimescaleDB{}
		err := ensureHypertableInTx(ctx, tx, "bad; DROP TABLE sys_devices", DefaultTimescaleConfig())
		if !errors.Is(err, ErrInvalidIdentifier) {
			t.Fatalf("expected ErrInvalidIdentifier, got %v", err)
		}
		if len(tx.execLog) != 0 {
			t.Fatalf("invalid table identifier must execute zero SQL")
		}
	})

	t.Run("reconciles_chunk_interval_and_replaces_changed_policies", func(t *testing.T) {
		tx := &fakeTimescaleDB{
			queryHandler: func(sql string, _ ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "compression_enabled"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = true
						return nil
					}}
				case strings.Contains(sql, "timescaledb_information.jobs") && strings.Contains(sql, "policy_compression"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = false
						return nil
					}}
				case strings.Contains(sql, "timescaledb_information.jobs") && strings.Contains(sql, "policy_retention"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = false
						return nil
					}}
				default:
					return fakeRow{}
				}
			},
		}
		err := ensureHypertableInTx(ctx, tx, "dtu_temperature", TimescaleConfig{
			Mode:          "auto",
			ChunkInterval: "1d",
			CompressAfter: "12h",
			RetentionDays: 60,
		})
		if err != nil {
			t.Fatalf("ensureHypertableInTx failed: %v", err)
		}

		var idxChunk, idxRmComp, idxAddComp, idxRmRet, idxAddRet = -1, -1, -1, -1, -1
		for i, rec := range tx.execLog {
			switch {
			case strings.Contains(rec.sql, "set_chunk_time_interval"):
				idxChunk = i
				if len(rec.args) != 2 || rec.args[0] != "dtu_temperature" || rec.args[1] != "1 day" {
					t.Fatalf("unexpected set_chunk_time_interval args: %+v", rec.args)
				}
			case strings.Contains(rec.sql, "remove_compression_policy"):
				idxRmComp = i
			case strings.Contains(rec.sql, "add_compression_policy"):
				idxAddComp = i
				if len(rec.args) != 2 || rec.args[1] != "12 hours" {
					t.Fatalf("unexpected add_compression_policy args: %+v", rec.args)
				}
			case strings.Contains(rec.sql, "remove_retention_policy"):
				idxRmRet = i
			case strings.Contains(rec.sql, "add_retention_policy"):
				idxAddRet = i
				if len(rec.args) != 2 || rec.args[1] != 60 {
					t.Fatalf("unexpected add_retention_policy args: %+v", rec.args)
				}
			}
		}
		if idxChunk < 0 || idxRmComp < 0 || idxAddComp <= idxRmComp || idxRmRet < 0 || idxAddRet <= idxRmRet {
			t.Fatalf("expected chunk interval reconciliation and remove-before-add policy order, got chunk=%d rmComp=%d addComp=%d rmRet=%d addRet=%d",
				idxChunk, idxRmComp, idxAddComp, idxRmRet, idxAddRet)
		}
	})

	t.Run("skips_policy_replacement_when_intervals_match_and_removes_retention_when_zero", func(t *testing.T) {
		txMatch := &fakeTimescaleDB{
			queryHandler: func(sql string, _ ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "compression_enabled"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = true
						return nil
					}}
				case strings.Contains(sql, "timescaledb_information.jobs"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = true
						return nil
					}}
				default:
					return fakeRow{}
				}
			},
		}
		if err := ensureHypertableInTx(ctx, txMatch, "dtu_temperature", TimescaleConfig{
			Mode:          "auto",
			ChunkInterval: "7d",
			CompressAfter: "7d",
			RetentionDays: 30,
		}); err != nil {
			t.Fatalf("ensureHypertableInTx failed: %v", err)
		}
		for _, rec := range txMatch.execLog {
			if strings.Contains(rec.sql, "remove_compression_policy") || strings.Contains(rec.sql, "add_compression_policy") ||
				strings.Contains(rec.sql, "remove_retention_policy") || strings.Contains(rec.sql, "add_retention_policy") {
				t.Fatalf("matching policies must not be replaced: %s", rec.sql)
			}
		}

		txZeroRet := &fakeTimescaleDB{
			queryHandler: func(sql string, _ ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "compression_enabled"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = true
						return nil
					}}
				case strings.Contains(sql, "timescaledb_information.jobs") && strings.Contains(sql, "policy_retention"):
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = true
						return nil
					}}
				default:
					return fakeRow{}
				}
			},
		}
		if err := ensureHypertableInTx(ctx, txZeroRet, "dtu_temperature", TimescaleConfig{
			Mode:          "auto",
			ChunkInterval: "7d",
			CompressAfter: "7d",
			RetentionDays: 0,
		}); err != nil {
			t.Fatalf("ensureHypertableInTx zero retention failed: %v", err)
		}
		sawRmRet, sawAddRet := false, false
		for _, rec := range txZeroRet.execLog {
			if strings.Contains(rec.sql, "remove_retention_policy") {
				sawRmRet = true
			}
			if strings.Contains(rec.sql, "add_retention_policy") {
				sawAddRet = true
			}
		}
		if !sawRmRet || sawAddRet {
			t.Fatalf("expected remove_retention_policy without add_retention_policy when RetentionDays==0 and policy exists, got rm=%v add=%v", sawRmRet, sawAddRet)
		}

		// When RetentionDays==0 and no policy_retention job exists, remove_retention_policy must be skipped.
		txNoRet := &fakeTimescaleDB{
			queryHandler: func(sql string, _ ...any) pgx.Row {
				if strings.Contains(sql, "compression_enabled") {
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = true
						return nil
					}}
				}
				return fakeRow{}
			},
		}
		if err := ensureHypertableInTx(ctx, txNoRet, "dtu_temperature", TimescaleConfig{
			Mode:          "auto",
			ChunkInterval: "7d",
			CompressAfter: "7d",
			RetentionDays: 0,
		}); err != nil {
			t.Fatalf("ensureHypertableInTx zero retention (no existing policy) failed: %v", err)
		}
		for _, rec := range txNoRet.execLog {
			if strings.Contains(rec.sql, "remove_retention_policy") || strings.Contains(rec.sql, "add_retention_policy") {
				t.Fatalf("expected no retention DDL when RetentionDays==0 and no policy exists, got: %s", rec.sql)
			}
		}
	})

	t.Run("tsl_skipped_tracks_state_and_appends_license_warning", func(t *testing.T) {
		tx := &fakeTimescaleDB{
			queryHandler: func(sql string, _ ...any) pgx.Row {
				if strings.Contains(sql, "compression_enabled") {
					return fakeRow{scanFn: func(dest ...any) error {
						*(dest[0].(*bool)) = false
						return nil
					}}
				}
				return fakeRow{}
			},
			execHandler: func(sql string, _ ...any) error {
				if strings.Contains(sql, "timescaledb.compress") {
					return &pgconn.PgError{
						Code:    "0A000",
						Message: "functionality not supported under the current license",
					}
				}
				return nil
			},
		}
		skipped, err := ensureHypertableInTxWithTSL(ctx, tx, "dtu_temperature", DefaultTimescaleConfig())
		if err != nil {
			t.Fatalf("expected graceful TSL skip, got: %v", err)
		}
		if !skipped {
			t.Fatalf("expected skippedTSL == true")
		}
		if timescaleInitLockID != 772026002 {
			t.Fatalf("unexpected timescaleInitLockID: %d", timescaleInitLockID)
		}

		st := New(nil, nil, "iot_reader")
		st.tsState = timescaleRuntime{initialized: true, available: true, enabled: true, version: "2.18.2"}
		st.recordTSLPoliciesSkipped(skipped)
		status := st.getTimescaleStatusWithDB(ctx, &fakeTimescaleDB{})
		if !strings.Contains(status.LicenseNotice, "WARNING:") || !strings.Contains(status.LicenseNotice, "Apache-only") {
			t.Fatalf("expected Apache-only warning appended to LicenseNotice, got: %q", status.LicenseNotice)
		}
	})
}

func TestWrapHypertableAddColumnError(t *testing.T) {
	lockErr := &pgconn.PgError{Code: "55P03", Message: "canceling statement due to lock timeout"}
	wrapped := wrapHypertableAddColumnError("dtu_temperature", "pressure", true, lockErr)
	if !IsLockTimeoutError(wrapped) {
		t.Fatalf("wrapped hypertable lock error must still satisfy IsLockTimeoutError: %v", wrapped)
	}
	if !strings.Contains(wrapped.Error(), "hypertable") || !strings.Contains(wrapped.Error(), "compression") {
		t.Fatalf("expected clear hypertable lock message, got: %v", wrapped)
	}

	genericErr := errors.New("compressed chunk metadata locked")
	wrappedGeneric := wrapHypertableAddColumnError("dtu_temperature", "pressure", true, genericErr)
	if !errors.Is(wrappedGeneric, genericErr) || !strings.Contains(wrappedGeneric.Error(), "compressed chunk") {
		t.Fatalf("expected clear compressed chunk DDL error, got: %v", wrappedGeneric)
	}
}

func TestPhase2StatusModelsJSONContract(t *testing.T) {
	ts := model.TimescaleStatus{
		Available:             true,
		Enabled:               true,
		Mode:                  "auto",
		Version:               "2.18.2",
		ChunkInterval:         "7 days",
		CompressAfter:         "7 days",
		RetentionDays:         90,
		HypertablesCount:      4,
		CompressedChunksCount: 8,
		LicenseNotice:         TimescaleLicenseNotice,
	}
	rawTS, err := json.Marshal(ts)
	if err != nil {
		t.Fatalf("marshal TimescaleStatus failed: %v", err)
	}
	var tsMap map[string]any
	if err := json.Unmarshal(rawTS, &tsMap); err != nil {
		t.Fatalf("unmarshal TimescaleStatus failed: %v", err)
	}
	for _, key := range []string{
		"available", "enabled", "mode", "version", "chunk_interval",
		"compress_after", "retention_days", "hypertables_count",
		"compressed_chunks_count", "license_notice",
	} {
		if _, ok := tsMap[key]; !ok {
			t.Fatalf("TimescaleStatus JSON missing required key %q: %s", key, string(rawTS))
		}
	}

	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	cs := model.ClusterStatus{
		Enabled:        true,
		InstanceID:     "iothub-node-1",
		Connected:      true,
		MQTTMode:       "external",
		EventsSent:     15,
		EventsReceived: 22,
		Reconnects:     1,
		LastEventAt:    &now,
	}
	rawCS, err := json.Marshal(cs)
	if err != nil {
		t.Fatalf("marshal ClusterStatus failed: %v", err)
	}
	var csMap map[string]any
	if err := json.Unmarshal(rawCS, &csMap); err != nil {
		t.Fatalf("unmarshal ClusterStatus failed: %v", err)
	}
	for _, key := range []string{
		"enabled", "instance_id", "connected", "mqtt_mode",
		"events_sent", "events_received", "reconnects", "last_event_at",
	} {
		if _, ok := csMap[key]; !ok {
			t.Fatalf("ClusterStatus JSON missing required key %q: %s", key, string(rawCS))
		}
	}
}
