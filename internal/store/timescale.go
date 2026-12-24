package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"time"

	"iot-hub/internal/model"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	DefaultTimescaleMode          = "auto"
	DefaultTimescaleChunkInterval = "7 days"
	DefaultTimescaleCompressAfter = "7 days"
	DefaultTimescaleRetentionDays = 0

	// timescaleInitLockID serializes multi-replica TimescaleDB extension creation and hypertable reconciliation on startup.
	timescaleInitLockID int64 = 772026002

	// TimescaleLicenseNotice reminds operators that TimescaleDB compression & retention policies
	// are covered by the Timescale License (TSL) for private self-hosted deployments only.
	TimescaleLicenseNotice = "TimescaleDB columnar compression and retention policies use Timescale License (TSL) — permitted for private self-hosted deployments only (not DBaaS or managed hosting)."
)

var (
	ErrInvalidTimescaleMode      = errors.New("invalid timescale mode (allowed: auto, true, false)")
	ErrInvalidTimescaleInterval  = errors.New("invalid timescale interval (allowed examples: 1 day, 7 days, 24 hours, 7d, 24h)")
	ErrInvalidTimescaleRetention = errors.New("invalid timescale retention_days (must be between 0 and 36500)")
	ErrTimescaleUnavailable      = errors.New("timescaledb extension is not installed or unavailable on PostgreSQL")
)

var pgIntervalRe = regexp.MustCompile(`^(?i)\s*([0-9]{1,6})\s*([a-z]+)\s*$`)

// TimescaleConfig configures optional TimescaleDB 2.18+ hypertable compression and retention compatibility.
type TimescaleConfig struct {
	Mode          string // "auto" | "true" | "false" (default "auto")
	ChunkInterval string // default "7 days"
	CompressAfter string // default "7 days"
	RetentionDays int    // default 0 (disabled)
}

type timescaleRuntime struct {
	initialized        bool
	available          bool
	enabled            bool
	tslPoliciesSkipped bool
	version            string
}

type timescaleDB interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// DefaultTimescaleConfig returns safe backward-compatible TimescaleDB defaults.
func DefaultTimescaleConfig() TimescaleConfig {
	return TimescaleConfig{
		Mode:          DefaultTimescaleMode,
		ChunkInterval: DefaultTimescaleChunkInterval,
		CompressAfter: DefaultTimescaleCompressAfter,
		RetentionDays: DefaultTimescaleRetentionDays,
	}
}

// NormalizePGInterval strictly validates and normalizes a duration/interval string into a safe
// canonical PostgreSQL interval literal (e.g. "7d" -> "7 days", "24h" -> "24 hours", "1 day" -> "1 day").
// Rejects SQL metacharacters, zero/negative values, decimals, and unknown units.
func NormalizePGInterval(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%w: empty interval", ErrInvalidTimescaleInterval)
	}
	m := pgIntervalRe.FindStringSubmatch(trimmed)
	if len(m) != 3 {
		return "", fmt.Errorf("%w: %q", ErrInvalidTimescaleInterval, raw)
	}
	n, err := strconv.Atoi(m[1])
	if err != nil || n <= 0 || n > 100000 {
		return "", fmt.Errorf("%w: value out of range in %q", ErrInvalidTimescaleInterval, raw)
	}

	var singular, plural string
	switch strings.ToLower(m[2]) {
	case "s", "sec", "secs", "second", "seconds":
		singular, plural = "second", "seconds"
	case "m", "min", "mins", "minute", "minutes":
		singular, plural = "minute", "minutes"
	case "h", "hr", "hrs", "hour", "hours":
		singular, plural = "hour", "hours"
	case "d", "day", "days":
		singular, plural = "day", "days"
	case "w", "wk", "wks", "week", "weeks":
		singular, plural = "week", "weeks"
	case "mon", "mons", "month", "months":
		singular, plural = "month", "months"
	default:
		return "", fmt.Errorf("%w: unsupported unit in %q", ErrInvalidTimescaleInterval, raw)
	}

	if n == 1 {
		return "1 " + singular, nil
	}
	return fmt.Sprintf("%d %s", n, plural), nil
}

// NormalizeTimescaleConfig fills defaults for omitted fields and strictly validates all fields.
func NormalizeTimescaleConfig(cfg TimescaleConfig) (TimescaleConfig, error) {
	mode := strings.ToLower(strings.TrimSpace(cfg.Mode))
	if mode == "" {
		mode = DefaultTimescaleMode
	}
	switch mode {
	case "auto", "true", "false":
	default:
		return TimescaleConfig{}, fmt.Errorf("%w: %q", ErrInvalidTimescaleMode, cfg.Mode)
	}

	chunkRaw := strings.TrimSpace(cfg.ChunkInterval)
	if chunkRaw == "" {
		chunkRaw = DefaultTimescaleChunkInterval
	}
	chunkInterval, err := NormalizePGInterval(chunkRaw)
	if err != nil {
		return TimescaleConfig{}, fmt.Errorf("chunk_interval: %w", err)
	}

	compressRaw := strings.TrimSpace(cfg.CompressAfter)
	if compressRaw == "" {
		compressRaw = DefaultTimescaleCompressAfter
	}
	compressAfter, err := NormalizePGInterval(compressRaw)
	if err != nil {
		return TimescaleConfig{}, fmt.Errorf("compress_after: %w", err)
	}

	if cfg.RetentionDays < 0 || cfg.RetentionDays > 36500 {
		return TimescaleConfig{}, fmt.Errorf("%w: %d", ErrInvalidTimescaleRetention, cfg.RetentionDays)
	}

	return TimescaleConfig{
		Mode:          mode,
		ChunkInterval: chunkInterval,
		CompressAfter: compressAfter,
		RetentionDays: cfg.RetentionDays,
	}, nil
}

// SetTimescaleConfig updates the Store's TimescaleDB configuration.
// Empty string fields receive safe defaults; strict validation is enforced during InitTimescale.
func (s *Store) SetTimescaleConfig(cfg TimescaleConfig) {
	if s == nil {
		return
	}
	s.tsMu.Lock()
	defer s.tsMu.Unlock()

	if strings.TrimSpace(cfg.Mode) == "" {
		cfg.Mode = DefaultTimescaleMode
	}
	if strings.TrimSpace(cfg.ChunkInterval) == "" {
		cfg.ChunkInterval = DefaultTimescaleChunkInterval
	}
	if strings.TrimSpace(cfg.CompressAfter) == "" {
		cfg.CompressAfter = DefaultTimescaleCompressAfter
	}

	if norm, err := NormalizeTimescaleConfig(cfg); err == nil {
		s.tsCfg = norm
		s.tsCfgErr = nil
	} else {
		s.tsCfg = cfg
		s.tsCfgErr = err
	}

	if strings.EqualFold(strings.TrimSpace(s.tsCfg.Mode), "false") {
		s.tsState.enabled = false
	}
}

// TimescaleConfig returns the effective TimescaleDB configuration stored on s.
func (s *Store) TimescaleConfig() TimescaleConfig {
	if s == nil {
		return DefaultTimescaleConfig()
	}
	s.tsMu.RLock()
	defer s.tsMu.RUnlock()
	return s.tsCfg
}

// TimescaleEnabled reports whether TimescaleDB hypertable mode is currently active.
func (s *Store) TimescaleEnabled() bool {
	if s == nil {
		return false
	}
	s.tsMu.RLock()
	defer s.tsMu.RUnlock()
	return s.tsState.enabled && s.tsCfgErr == nil
}

// activeTimescaleConfig returns a copy of the normalized TimescaleConfig if TimescaleDB is active,
// or nil on vanilla PostgreSQL / when TimescaleDB mode is disabled.
func (s *Store) activeTimescaleConfig() *TimescaleConfig {
	if s == nil {
		return nil
	}
	s.tsMu.RLock()
	defer s.tsMu.RUnlock()
	if !s.tsState.enabled || s.tsCfgErr != nil {
		return nil
	}
	cp := s.tsCfg
	return &cp
}

// InitTimescale validates TimescaleConfig, safely detects the timescaledb extension in pg_extension,
// and when active ensures existing physical local-PG product tables are upgraded to hypertables with
// compression and optional retention policies.
// Never fails on vanilla PostgreSQL (e.g. postgres:16.8-alpine) when Mode=="auto" or Mode=="false".
// Fails clearly if Mode=="true" and the timescaledb extension is unavailable.
func (s *Store) InitTimescale(ctx context.Context) error {
	if s == nil {
		return errors.New("nil store")
	}
	var db timescaleDB
	if s.pool != nil {
		conn, err := s.pool.Acquire(ctx)
		if err != nil {
			return fmt.Errorf("acquire connection for timescale init: %w", err)
		}
		locked := false
		defer func() {
			if locked {
				unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if _, unlockErr := conn.Exec(unlockCtx, `SELECT pg_advisory_unlock($1)`, timescaleInitLockID); unlockErr != nil {
					slog.Warn("timescaledb: advisory unlock failed; destroying connection", "err", unlockErr)
					if raw := conn.Hijack(); raw != nil {
						_ = raw.Close(unlockCtx)
					}
					return
				}
			}
			conn.Release()
		}()
		if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, timescaleInitLockID); err != nil {
			return fmt.Errorf("acquire timescale init advisory lock: %w", err)
		}
		locked = true
		db = conn
	}
	if err := s.initTimescaleWithDB(ctx, db); err != nil {
		return err
	}
	if s.TimescaleEnabled() && s.pool != nil {
		s.ensureExistingProductHypertables(ctx)
	}
	return nil
}

func (s *Store) initTimescaleWithDB(ctx context.Context, db timescaleDB) error {
	s.tsMu.Lock()
	rawCfg := s.tsCfg
	s.tsMu.Unlock()

	normCfg, err := NormalizeTimescaleConfig(rawCfg)
	if err != nil {
		s.tsMu.Lock()
		s.tsCfgErr = err
		s.tsState = timescaleRuntime{initialized: true, available: false, enabled: false}
		s.tsMu.Unlock()
		return err
	}

	s.tsMu.Lock()
	s.tsCfg = normCfg
	s.tsCfgErr = nil
	s.tsMu.Unlock()

	if db == nil {
		state := timescaleRuntime{initialized: true, available: false, enabled: false}
		s.tsMu.Lock()
		s.tsState = state
		s.tsMu.Unlock()
		if normCfg.Mode == "true" {
			return fmt.Errorf("%w: database pool is nil (mode=true)", ErrTimescaleUnavailable)
		}
		return nil
	}

	version, available, detectErr := detectTimescaleExtension(ctx, db, normCfg.Mode != "false")
	if detectErr != nil {
		state := timescaleRuntime{initialized: true, available: false, enabled: false}
		s.tsMu.Lock()
		s.tsState = state
		s.tsMu.Unlock()
		if normCfg.Mode == "true" {
			return fmt.Errorf("%w: %v", ErrTimescaleUnavailable, detectErr)
		}
		slog.Warn("timescaledb detection failed; falling back to vanilla PostgreSQL", "mode", normCfg.Mode, "err", detectErr)
		return nil
	}

	if !available {
		state := timescaleRuntime{initialized: true, available: false, enabled: false}
		s.tsMu.Lock()
		s.tsState = state
		s.tsMu.Unlock()
		if normCfg.Mode == "true" {
			return fmt.Errorf("%w: pg_extension 'timescaledb' not found (IOT_TIMESCALE_ENABLED=true)", ErrTimescaleUnavailable)
		}
		slog.Info("timescaledb extension not installed; running in vanilla PostgreSQL mode", "mode", normCfg.Mode)
		return nil
	}

	enabled := normCfg.Mode != "false"
	state := timescaleRuntime{
		initialized: true,
		available:   true,
		enabled:     enabled,
		version:     version,
	}
	s.tsMu.Lock()
	s.tsState = state
	s.tsMu.Unlock()

	if enabled {
		slog.Info("timescaledb detected and enabled",
			"mode", normCfg.Mode,
			"version", version,
			"chunk_interval", normCfg.ChunkInterval,
			"compress_after", normCfg.CompressAfter,
			"retention_days", normCfg.RetentionDays,
			"license_notice", TimescaleLicenseNotice,
		)
	} else {
		slog.Info("timescaledb extension detected but disabled by config", "mode", normCfg.Mode, "version", version)
	}
	return nil
}

func detectTimescaleExtension(ctx context.Context, db timescaleDB, allowCreate bool) (version string, available bool, err error) {
	err = db.QueryRow(ctx, `SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'`).Scan(&version)
	if err == nil && strings.TrimSpace(version) != "" {
		return strings.TrimSpace(version), true, nil
	}
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return "", false, err
	}

	if !allowCreate {
		return "", false, nil
	}

	// Check pg_available_extensions before attempting CREATE EXTENSION so vanilla PostgreSQL incurs zero DDL.
	var availVer string
	availErr := db.QueryRow(ctx, `SELECT COALESCE(default_version, '') FROM pg_available_extensions WHERE name = 'timescaledb'`).Scan(&availVer)
	if availErr != nil {
		if errors.Is(availErr, pgx.ErrNoRows) {
			return "", false, nil
		}
		return "", false, availErr
	}
	if strings.TrimSpace(availVer) == "" {
		return "", false, nil
	}

	if _, createErr := db.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS timescaledb`); createErr != nil {
		return "", false, fmt.Errorf("create extension timescaledb: %w", createErr)
	}
	if err := db.QueryRow(ctx, `SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'`).Scan(&version); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, nil
		}
		return "", false, err
	}
	return strings.TrimSpace(version), strings.TrimSpace(version) != "", nil
}

// ensureExistingProductHypertables upgrades pre-existing physical wide tables (including default migration tables
// and archived/disabled local-PG historical tables) to TimescaleDB hypertables and reconciles compression/retention policies.
func (s *Store) ensureExistingProductHypertables(ctx context.Context) {
	tsCfg := s.activeTimescaleConfig()
	if tsCfg == nil || s.pool == nil {
		return
	}

	var sysProductsExists bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass('sys_products') IS NOT NULL`).Scan(&sysProductsExists); err != nil || !sysProductsExists {
		return
	}

	rows, err := s.pool.Query(ctx, `
		SELECT table_name, view_name
		FROM sys_products
		WHERE to_regclass(quote_ident(table_name)) IS NOT NULL
		ORDER BY id ASC`)
	if err != nil {
		slog.Warn("list product tables for timescaledb hypertable init failed", "err", err)
		return
	}
	type tblPair struct {
		tableName string
		viewName  string
	}
	var tables []tblPair
	for rows.Next() {
		var tp tblPair
		if scanErr := rows.Scan(&tp.tableName, &tp.viewName); scanErr == nil {
			if ValidIdent(tp.tableName) && ValidIdent(tp.viewName) {
				tables = append(tables, tp)
			}
		}
	}
	rows.Close()

	for _, tp := range tables {
		if err := s.ensureSingleHypertable(ctx, tp.tableName, tp.viewName, *tsCfg); err != nil {
			slog.Warn("ensure timescaledb hypertable on existing product table failed",
				"table", tp.tableName, "err", err)
		}
	}
}

func (s *Store) recordTSLPoliciesSkipped(skipped bool) {
	if s == nil || !skipped {
		return
	}
	s.tsMu.Lock()
	s.tsState.tslPoliciesSkipped = true
	s.tsMu.Unlock()
}

func (s *Store) ensureSingleHypertable(ctx context.Context, tableName, viewName string, cfg TimescaleConfig) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '2s'`); err != nil {
		return fmt.Errorf("set lock_timeout: %w", err)
	}
	skippedTSL, err := ensureHypertableInTxWithTSL(ctx, tx, tableName, cfg)
	if err != nil {
		return err
	}
	s.recordTSLPoliciesSkipped(skippedTSL)
	if err := grantReaderInTx(ctx, tx, tableName, viewName, s.readerUser); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// GetTimescaleStatus returns live TimescaleDB posture, configured intervals/retention,
// hypertable & compressed chunk counts (when active), and the TSL private-deployment notice.
func (s *Store) GetTimescaleStatus(ctx context.Context) model.TimescaleStatus {
	if s == nil {
		cfg := DefaultTimescaleConfig()
		return model.TimescaleStatus{
			Mode:          cfg.Mode,
			ChunkInterval: cfg.ChunkInterval,
			CompressAfter: cfg.CompressAfter,
			RetentionDays: cfg.RetentionDays,
			LicenseNotice: TimescaleLicenseNotice,
		}
	}
	var db timescaleDB
	if s.pool != nil {
		db = s.pool
	}
	return s.getTimescaleStatusWithDB(ctx, db)
}

func (s *Store) getTimescaleStatusWithDB(ctx context.Context, db timescaleDB) model.TimescaleStatus {
	s.tsMu.RLock()
	cfg := s.tsCfg
	state := s.tsState
	cfgErr := s.tsCfgErr
	s.tsMu.RUnlock()

	if strings.TrimSpace(cfg.Mode) == "" {
		cfg.Mode = DefaultTimescaleMode
	}
	if strings.TrimSpace(cfg.ChunkInterval) == "" {
		cfg.ChunkInterval = DefaultTimescaleChunkInterval
	}
	if strings.TrimSpace(cfg.CompressAfter) == "" {
		cfg.CompressAfter = DefaultTimescaleCompressAfter
	}

	licenseNotice := TimescaleLicenseNotice
	if state.tslPoliciesSkipped {
		licenseNotice += " WARNING: TSL compression/retention policies were skipped because this PostgreSQL build lacks TimescaleDB TSL support (Apache-only license)."
	}

	status := model.TimescaleStatus{
		Available:     state.available,
		Enabled:       state.enabled && cfgErr == nil,
		Mode:          cfg.Mode,
		Version:       state.version,
		ChunkInterval: cfg.ChunkInterval,
		CompressAfter: cfg.CompressAfter,
		RetentionDays: cfg.RetentionDays,
		LicenseNotice: licenseNotice,
	}

	if !status.Enabled || db == nil {
		return status
	}

	var hypertablesCount int
	if err := db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM timescaledb_information.hypertables
		WHERE hypertable_schema = current_schema()`).Scan(&hypertablesCount); err != nil {
		slog.Warn("query timescaledb hypertables count failed", "err", err)
	} else {
		status.HypertablesCount = hypertablesCount
	}

	var compressedChunksCount int
	if err := db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM timescaledb_information.chunks
		WHERE hypertable_schema = current_schema()
		  AND is_compressed = TRUE`).Scan(&compressedChunksCount); err != nil {
		slog.Warn("query timescaledb compressed chunks count failed", "err", err)
	} else {
		status.CompressedChunksCount = compressedChunksCount
	}

	return status
}

// ensureHypertableInTx converts tableName into a TimescaleDB hypertable partitioned by device_ts,
// enables columnar compression (segmentby device_id, orderby device_ts DESC), reconciles chunk interval,
// compression policy, and retention policy.
// Safe and idempotent on existing hypertables (including those with already-compressed chunks).
func ensureHypertableInTx(ctx context.Context, tx timescaleDB, tableName string, cfg TimescaleConfig) error {
	_, err := ensureHypertableInTxWithTSL(ctx, tx, tableName, cfg)
	return err
}

func ensureHypertableInTxWithTSL(ctx context.Context, tx timescaleDB, tableName string, cfg TimescaleConfig) (skippedTSL bool, err error) {
	if !ValidIdent(tableName) {
		return false, fmt.Errorf("%w: %q", ErrInvalidIdentifier, tableName)
	}
	norm, err := NormalizeTimescaleConfig(cfg)
	if err != nil {
		return false, err
	}

	if _, err := tx.Exec(ctx,
		`SELECT create_hypertable(to_regclass(quote_ident($1)), 'device_ts', chunk_time_interval => ($2::text)::interval, if_not_exists => TRUE, migrate_data => TRUE)`,
		tableName, norm.ChunkInterval,
	); err != nil {
		return false, fmt.Errorf("create hypertable %s: %w", tableName, err)
	}

	if _, err := execTimescalePolicyInSavepoint(ctx, tx, "sp_tsdb_chunk_interval",
		`SELECT set_chunk_time_interval(to_regclass(quote_ident($1)), ($2::text)::interval)`,
		tableName, norm.ChunkInterval,
	); err != nil {
		return false, fmt.Errorf("set chunk_time_interval on %s: %w", tableName, err)
	}

	var compressionEnabled bool
	compCheckErr := tx.QueryRow(ctx, `
		SELECT COALESCE(compression_enabled, FALSE)
		FROM timescaledb_information.hypertables
		WHERE hypertable_schema = current_schema()
		  AND hypertable_name = $1`, tableName).Scan(&compressionEnabled)
	if compCheckErr != nil && !errors.Is(compCheckErr, pgx.ErrNoRows) {
		return false, fmt.Errorf("inspect hypertable compression on %s: %w", tableName, compCheckErr)
	}

	if !compressionEnabled {
		alterCompressSQL := fmt.Sprintf(
			`ALTER TABLE %s SET (timescaledb.compress, timescaledb.compress_segmentby = 'device_id', timescaledb.compress_orderby = 'device_ts DESC')`,
			QuoteIdent(tableName),
		)
		skipped, err := execTimescalePolicyInSavepoint(ctx, tx, "sp_tsdb_compress", alterCompressSQL)
		if err != nil {
			return false, fmt.Errorf("enable hypertable compression on %s: %w", tableName, err)
		}
		if skipped {
			slog.Warn("timescaledb compression/retention skipped (TSL features unavailable under current license)", "table", tableName)
			return true, nil
		}
	}

	compJobExists, compMatches := inspectHypertablePolicyInSavepoint(ctx, tx, "sp_tsdb_comp_job", `
		SELECT COALESCE((config->>'compress_after')::interval = ($2::text)::interval, FALSE)
		FROM timescaledb_information.jobs
		WHERE hypertable_schema = current_schema()
		  AND hypertable_name = $1
		  AND proc_name = 'policy_compression'
		LIMIT 1`,
		tableName, norm.CompressAfter,
	)
	if compJobExists && !compMatches {
		skippedRm, err := execTimescalePolicyInSavepoint(ctx, tx, "sp_tsdb_rm_compress_policy",
			`SELECT remove_compression_policy(to_regclass(quote_ident($1)), if_exists => TRUE)`,
			tableName,
		)
		if err != nil {
			return false, fmt.Errorf("remove compression policy on %s: %w", tableName, err)
		}
		if skippedRm {
			slog.Warn("timescaledb compression policy removal skipped (TSL features unavailable under current license)", "table", tableName)
			return true, nil
		}
	}
	if !compJobExists || !compMatches {
		skippedComp, err := execTimescalePolicyInSavepoint(ctx, tx, "sp_tsdb_compress_policy",
			`SELECT add_compression_policy(to_regclass(quote_ident($1)), ($2::text)::interval, if_not_exists => TRUE)`,
			tableName, norm.CompressAfter,
		)
		if err != nil {
			return false, fmt.Errorf("add compression policy on %s: %w", tableName, err)
		}
		if skippedComp {
			slog.Warn("timescaledb compression policy skipped (TSL features unavailable under current license)", "table", tableName)
			return true, nil
		}
	}

	if norm.RetentionDays > 0 {
		retJobExists, retMatches := inspectHypertablePolicyInSavepoint(ctx, tx, "sp_tsdb_ret_job", `
			SELECT COALESCE((config->>'drop_after')::interval = make_interval(days => $2::int), FALSE)
			FROM timescaledb_information.jobs
			WHERE hypertable_schema = current_schema()
			  AND hypertable_name = $1
			  AND proc_name = 'policy_retention'
			LIMIT 1`,
			tableName, norm.RetentionDays,
		)
		if retJobExists && !retMatches {
			skippedRmRet, err := execTimescalePolicyInSavepoint(ctx, tx, "sp_tsdb_rm_retention_policy",
				`SELECT remove_retention_policy(to_regclass(quote_ident($1)), if_exists => TRUE)`,
				tableName,
			)
			if err != nil {
				return false, fmt.Errorf("remove retention policy on %s: %w", tableName, err)
			}
			if skippedRmRet {
				slog.Warn("timescaledb retention policy removal skipped (TSL features unavailable under current license)", "table", tableName)
				skippedTSL = true
			}
		}
		if !retJobExists || !retMatches {
			skippedRet, err := execTimescalePolicyInSavepoint(ctx, tx, "sp_tsdb_retention_policy",
				`SELECT add_retention_policy(to_regclass(quote_ident($1)), make_interval(days => $2::int), if_not_exists => TRUE)`,
				tableName, norm.RetentionDays,
			)
			if err != nil {
				return false, fmt.Errorf("add retention policy on %s: %w", tableName, err)
			}
			if skippedRet {
				slog.Warn("timescaledb retention policy skipped (TSL features unavailable under current license)", "table", tableName)
				skippedTSL = true
			}
		}
	} else {
		retJobExists, _ := inspectHypertablePolicyInSavepoint(ctx, tx, "sp_tsdb_ret_job", `
			SELECT TRUE
			FROM timescaledb_information.jobs
			WHERE hypertable_schema = current_schema()
			  AND hypertable_name = $1
			  AND proc_name = 'policy_retention'
			LIMIT 1`,
			tableName,
		)
		if retJobExists {
			skippedRmRet, err := execTimescalePolicyInSavepoint(ctx, tx, "sp_tsdb_rm_retention_policy",
				`SELECT remove_retention_policy(to_regclass(quote_ident($1)), if_exists => TRUE)`,
				tableName,
			)
			if err != nil {
				return false, fmt.Errorf("remove retention policy on %s: %w", tableName, err)
			}
			if skippedRmRet {
				slog.Warn("timescaledb retention policy removal skipped (TSL features unavailable under current license)", "table", tableName)
				skippedTSL = true
			}
		}
	}
	return skippedTSL, nil
}

func inspectHypertablePolicyInSavepoint(ctx context.Context, tx timescaleDB, spName, sql string, args ...any) (exists bool, matches bool) {
	if _, spErr := tx.Exec(ctx, "SAVEPOINT "+spName); spErr != nil {
		return false, false
	}
	var matched bool
	err := tx.QueryRow(ctx, sql, args...).Scan(&matched)
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			_, _ = tx.Exec(ctx, "ROLLBACK TO SAVEPOINT "+spName)
		}
		_, _ = tx.Exec(ctx, "RELEASE SAVEPOINT "+spName)
		return false, false
	}
	_, _ = tx.Exec(ctx, "RELEASE SAVEPOINT "+spName)
	return true, matched
}

func execTimescalePolicyInSavepoint(ctx context.Context, tx timescaleDB, spName, sql string, args ...any) (skippedTSL bool, err error) {
	if _, spErr := tx.Exec(ctx, "SAVEPOINT "+spName); spErr != nil {
		return false, spErr
	}
	if _, execErr := tx.Exec(ctx, sql, args...); execErr != nil {
		_, _ = tx.Exec(ctx, "ROLLBACK TO SAVEPOINT "+spName)
		_, _ = tx.Exec(ctx, "RELEASE SAVEPOINT "+spName)
		if isTimescaleLicenseUnsupportedError(execErr) {
			return true, nil
		}
		return false, execErr
	}
	if _, relErr := tx.Exec(ctx, "RELEASE SAVEPOINT "+spName); relErr != nil {
		return false, relErr
	}
	return false, nil
}

func isTimescaleLicenseUnsupportedError(err error) bool {
	if err == nil {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "0A000" {
		msg := strings.ToLower(pgErr.Message)
		if strings.Contains(msg, "license") || strings.Contains(msg, "apache") || strings.Contains(msg, "community") {
			return true
		}
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "functionality not supported under the current license") ||
		strings.Contains(msg, "not supported under the current") && strings.Contains(msg, "license")
}

func wrapHypertableAddColumnError(tableName, colName string, tsEnabled bool, err error) error {
	if err == nil {
		return nil
	}
	if !tsEnabled {
		return fmt.Errorf("alter table %s add column %s: %w", tableName, colName, err)
	}
	if IsLockTimeoutError(err) {
		return fmt.Errorf("alter hypertable %s add column %s failed due to lock timeout (TimescaleDB chunk compression or concurrent DDL may hold lock; retry shortly): %w", tableName, colName, err)
	}
	return fmt.Errorf("alter hypertable %s add column %s failed (compressed chunk DDL/lock restriction; retry shortly): %w", tableName, colName, err)
}
