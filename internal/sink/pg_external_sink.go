package sink

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"iot-hub/internal/model"
)

var validPGExtIdent = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]{0,62}$`)

// PGExternalConfig configures PGExternalSink for forwarding telemetry to an external PostgreSQL database.
type PGExternalConfig struct {
	Host           string               `json:"host"`
	Port           int                  `json:"port"`
	Database       string               `json:"database"`
	User           string               `json:"user"`
	Password       string               `json:"password"`
	SSLMode        string               `json:"ssl_mode"`
	Schema         string               `json:"schema"`
	TableName      string               `json:"table_name"`
	DefaultTable   string               `json:"default_table,omitempty"`
	TableMapping   map[string]string    `json:"table_mapping,omitempty"`
	ConflictColumn string               `json:"conflict_column,omitempty"`
	Timezone       string               `json:"timezone"`
	FieldMappings  []model.FieldMapping `json:"field_mappings,omitempty"`
	TimeoutSeconds int                  `json:"timeout_seconds,omitempty"`
}

// PGExternalSink writes telemetry batches to an external PostgreSQL database using pgxpool
// and implements SchemaInspector for live table/column introspection and 1-to-1 field mapping.
type PGExternalSink struct {
	id       string
	sinkType string
	cfg      PGExternalConfig
	loc      *time.Location
	dsn      string

	poolMu sync.Mutex
	pool   *pgxpool.Pool

	colMu     sync.RWMutex
	tableCols map[string]map[string]string // lower(table) -> lower(col) -> exact col name
}

// NewPGExternalSink constructs a PGExternalSink lazily without blocking on network dials.
func NewPGExternalSink(id, sinkType string, rawCfg map[string]any) (*PGExternalSink, error) {
	cfg, err := decodeConfig[PGExternalConfig](rawCfg)
	if err != nil {
		return nil, fmt.Errorf("pg_external config decode: %w", err)
	}
	cfg.Host = strings.TrimSpace(cfg.Host)
	if cfg.Host == "" {
		return nil, fmt.Errorf("pg_external host is required")
	}
	if cfg.Port <= 0 {
		cfg.Port = 5432
	}
	cfg.Database = strings.TrimSpace(cfg.Database)
	if cfg.Database == "" {
		return nil, fmt.Errorf("pg_external database is required")
	}
	cfg.User = strings.TrimSpace(cfg.User)
	if cfg.User == "" {
		return nil, fmt.Errorf("pg_external user is required")
	}
	cfg.SSLMode = strings.TrimSpace(cfg.SSLMode)
	if cfg.SSLMode == "" {
		cfg.SSLMode = "disable"
	}
	cfg.Schema = strings.TrimSpace(cfg.Schema)
	if cfg.Schema == "" {
		cfg.Schema = "public"
	}
	if !validPGExtIdent.MatchString(cfg.Schema) {
		return nil, fmt.Errorf("invalid pg_external schema %q", cfg.Schema)
	}
	cfg.TableName = strings.TrimSpace(cfg.TableName)
	if cfg.TableName != "" && !validPGExtIdent.MatchString(cfg.TableName) {
		return nil, fmt.Errorf("invalid pg_external table_name %q", cfg.TableName)
	}
	cfg.DefaultTable = strings.TrimSpace(cfg.DefaultTable)
	if cfg.DefaultTable != "" && !validPGExtIdent.MatchString(cfg.DefaultTable) {
		return nil, fmt.Errorf("invalid pg_external default_table %q", cfg.DefaultTable)
	}
	cfg.ConflictColumn = strings.TrimSpace(cfg.ConflictColumn)
	if cfg.ConflictColumn != "" && !validPGExtIdent.MatchString(cfg.ConflictColumn) {
		return nil, fmt.Errorf("invalid pg_external conflict_column %q", cfg.ConflictColumn)
	}
	if cfg.Timezone == "" {
		cfg.Timezone = "Asia/Shanghai"
	}
	loc, err := time.LoadLocation(cfg.Timezone)
	if err != nil {
		return nil, fmt.Errorf("invalid pg_external timezone %q: %w", cfg.Timezone, err)
	}
	if cfg.TimeoutSeconds <= 0 {
		cfg.TimeoutSeconds = 10
	}

	u := &url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(cfg.User, cfg.Password),
		Host:   net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Path:   "/" + cfg.Database,
	}
	q := url.Values{}
	q.Set("sslmode", cfg.SSLMode)
	u.RawQuery = q.Encode()

	if sinkType == "" {
		sinkType = "pg_external"
	}
	return &PGExternalSink{
		id:        id,
		sinkType:  sinkType,
		cfg:       cfg,
		loc:       loc,
		dsn:       u.String(),
		tableCols: make(map[string]map[string]string),
	}, nil
}

func (s *PGExternalSink) ID() string   { return s.id }
func (s *PGExternalSink) Type() string { return "pg_external" }

func (s *PGExternalSink) ensurePool(ctx context.Context) (*pgxpool.Pool, error) {
	s.poolMu.Lock()
	defer s.poolMu.Unlock()

	if s.pool != nil {
		return s.pool, nil
	}

	poolCfg, err := pgxpool.ParseConfig(s.dsn)
	if err != nil {
		return nil, fmt.Errorf("pg_external parse dsn: %w", err)
	}
	timeout := time.Duration(s.cfg.TimeoutSeconds) * time.Second
	poolCfg.MaxConns = 10
	poolCfg.ConnConfig.ConnectTimeout = timeout
	poolCfg.ConnConfig.DialFunc = safeDialContext(timeout)

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("pg_external connect: %w", err)
	}
	s.pool = pool
	return s.pool, nil
}

// Ping initializes the lazy pool if needed and verifies PostgreSQL connectivity.
func (s *PGExternalSink) Ping(ctx context.Context) error {
	cctx, cancel := withDefaultTimeout(ctx, time.Duration(s.cfg.TimeoutSeconds)*time.Second)
	defer cancel()

	pool, err := s.ensurePool(cctx)
	if err != nil {
		return err
	}
	return pool.Ping(cctx)
}

// Close closes the lazy pgxpool if it was opened.
func (s *PGExternalSink) Close() error {
	s.poolMu.Lock()
	pool := s.pool
	s.pool = nil
	s.poolMu.Unlock()

	if pool != nil {
		pool.Close()
	}
	return nil
}

// ListTables lists base tables in the configured PostgreSQL schema.
func (s *PGExternalSink) ListTables(ctx context.Context) ([]string, error) {
	cctx, cancel := withDefaultTimeout(ctx, 8*time.Second)
	defer cancel()

	pool, err := s.ensurePool(cctx)
	if err != nil {
		return nil, err
	}

	const q = `SELECT table_name
		FROM information_schema.tables
		WHERE table_schema = $1 AND table_type = 'BASE TABLE'
		ORDER BY table_name`
	rows, err := pool.Query(cctx, q, s.cfg.Schema)
	if err != nil {
		return nil, fmt.Errorf("pg_external list tables in schema %s: %w", s.cfg.Schema, err)
	}
	defer rows.Close()

	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		tables = append(tables, name)
	}
	return tables, rows.Err()
}

// InspectColumns returns column metadata for table in the configured PostgreSQL schema.
func (s *PGExternalSink) InspectColumns(ctx context.Context, table string) ([]model.DBColumnInfo, error) {
	table = strings.TrimSpace(table)
	if !validPGExtIdent.MatchString(table) {
		return nil, fmt.Errorf("invalid pg_external table name %q", table)
	}
	cctx, cancel := withDefaultTimeout(ctx, 8*time.Second)
	defer cancel()

	pool, err := s.ensurePool(cctx)
	if err != nil {
		return nil, err
	}

	const q = `SELECT column_name, data_type, is_nullable, COALESCE(column_default, '')
		FROM information_schema.columns
		WHERE table_schema = $1 AND table_name = $2
		ORDER BY ordinal_position`
	rows, err := pool.Query(cctx, q, s.cfg.Schema, table)
	if err != nil {
		return nil, fmt.Errorf("pg_external inspect columns %s.%s: %w", s.cfg.Schema, table, err)
	}
	defer rows.Close()

	var cols []model.DBColumnInfo
	for rows.Next() {
		var col model.DBColumnInfo
		var isNullable, colDefault string
		if err := rows.Scan(&col.Name, &col.DataType, &isNullable, &colDefault); err != nil {
			return nil, err
		}
		col.Nullable = strings.EqualFold(isNullable, "YES")
		col.Extra = colDefault
		col.AutoIncrement = strings.Contains(strings.ToLower(colDefault), "nextval(")
		cols = append(cols, col)
	}
	return cols, rows.Err()
}

type pgExtPreparedRow struct {
	table string
	cols  []string
	vals  []any
}

// WriteBatch writes telemetry events to the external PostgreSQL target using FieldMappings or column fallback.
func (s *PGExternalSink) WriteBatch(ctx context.Context, events []model.TelemetryEvent) error {
	if len(events) == 0 {
		return nil
	}
	cctx, cancel := withDefaultTimeout(ctx, 15*time.Second)
	defer cancel()

	pool, err := s.ensurePool(cctx)
	if err != nil {
		return err
	}

	type batchGroup struct {
		table string
		cols  []string
		rows  [][]any
	}
	groups := make(map[string]*batchGroup)
	var groupOrder []string

	for _, ev := range events {
		targetTable := s.resolveTable(ev)
		if !validPGExtIdent.MatchString(targetTable) {
			return fmt.Errorf("invalid target pg_external table name %q", targetTable)
		}

		colsMap, err := s.ensureTableColumns(cctx, targetTable)
		if err != nil {
			return err
		}

		row, err := s.buildRow(targetTable, colsMap, ev)
		if err != nil {
			return err
		}
		if len(row.cols) == 0 {
			return fmt.Errorf("pg_external: event for device %q resolved to 0 target columns on %s.%s", ev.DeviceID, s.cfg.Schema, targetTable)
		}
		sig := targetTable + "|" + strings.Join(row.cols, ",")
		g, ok := groups[sig]
		if !ok {
			g = &batchGroup{table: targetTable, cols: row.cols}
			groups[sig] = g
			groupOrder = append(groupOrder, sig)
		}
		g.rows = append(g.rows, row.vals)
	}

	for _, sig := range groupOrder {
		g := groups[sig]
		if err := s.execBatchInsert(cctx, pool, g.table, g.cols, g.rows); err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "column") {
				s.invalidateTableCache(g.table)
			}
			return err
		}
	}
	return nil
}

func (s *PGExternalSink) resolveTable(ev model.TelemetryEvent) string {
	if len(s.cfg.TableMapping) > 0 {
		if t, ok := s.cfg.TableMapping[ev.ProductID]; ok && t != "" {
			return t
		}
		if t, ok := s.cfg.TableMapping[ev.TableName]; ok && t != "" {
			return t
		}
		if t, ok := s.cfg.TableMapping["*"]; ok && t != "" {
			return t
		}
	}
	if s.cfg.TableName != "" {
		return s.cfg.TableName
	}
	if s.cfg.DefaultTable != "" {
		return s.cfg.DefaultTable
	}
	if ev.TableName != "" {
		return ev.TableName
	}
	if ev.ProductID != "" {
		return ev.ProductID
	}
	return "device_telemetry"
}

func (s *PGExternalSink) ensureTableColumns(ctx context.Context, table string) (map[string]string, error) {
	key := strings.ToLower(table)
	s.colMu.RLock()
	cols, ok := s.tableCols[key]
	s.colMu.RUnlock()
	if ok && len(cols) > 0 {
		return cols, nil
	}

	inspected, err := s.InspectColumns(ctx, table)
	if err != nil {
		return nil, err
	}
	if len(inspected) == 0 {
		return nil, fmt.Errorf("pg_external target table %s.%s does not exist or has no columns", s.cfg.Schema, table)
	}

	cols = make(map[string]string, len(inspected))
	for _, c := range inspected {
		if c.AutoIncrement {
			continue
		}
		cols[strings.ToLower(c.Name)] = c.Name
	}

	s.colMu.Lock()
	s.tableCols[key] = cols
	s.colMu.Unlock()
	return cols, nil
}

func (s *PGExternalSink) invalidateTableCache(table string) {
	s.colMu.Lock()
	delete(s.tableCols, strings.ToLower(table))
	s.colMu.Unlock()
}

func (s *PGExternalSink) buildRow(table string, colsMap map[string]string, ev model.TelemetryEvent) (pgExtPreparedRow, error) {
	valByCol := make(map[string]any)

	deviceTS := ev.DeviceTS
	if deviceTS.IsZero() {
		deviceTS = ev.RecvTS
	}
	if deviceTS.IsZero() {
		deviceTS = time.Now().UTC()
	}
	recvTS := ev.RecvTS
	if recvTS.IsZero() {
		recvTS = deviceTS
	}
	deviceTSLocal := deviceTS.In(s.loc)
	recvTSLocal := recvTS.In(s.loc)

	resolveTargetCol := func(name string) (string, bool) {
		if !validPGExtIdent.MatchString(name) {
			return "", false
		}
		if len(colsMap) > 0 {
			exact, ok := colsMap[strings.ToLower(name)]
			return exact, ok
		}
		if strings.EqualFold(name, "id") {
			return "", false
		}
		return name, true
	}

	if len(s.cfg.FieldMappings) > 0 {
		for _, fm := range s.cfg.FieldMappings {
			targetCol := strings.TrimSpace(fm.TargetColumn)
			src := strings.TrimSpace(fm.Source)
			if targetCol == "" || src == "" {
				continue
			}
			exact, ok := resolveTargetCol(targetCol)
			if !ok {
				continue
			}
			if val, found := resolveMappingSource(src, ev, deviceTSLocal, recvTSLocal); found {
				valByCol[exact] = normalizePGExtValue(val)
			}
		}
		if s.cfg.ConflictColumn != "" {
			if exact, ok := resolveTargetCol(s.cfg.ConflictColumn); ok {
				if _, already := valByCol[exact]; !already {
					valByCol[exact] = ev.DedupKey
				}
			}
		}
	} else {
		setIfExists := func(logicalName string, val any) {
			if exact, ok := resolveTargetCol(logicalName); ok {
				valByCol[exact] = val
			}
		}
		setIfExists("device_id", ev.DeviceID)
		setIfExists("device_ts", deviceTSLocal)
		setIfExists("recv_ts", recvTSLocal)
		setIfExists("protocol", ev.Protocol)
		setIfExists("dedup_key", ev.DedupKey)
		if ev.RawHex != "" {
			setIfExists("raw_hex", ev.RawHex)
		}
		for k, v := range ev.Fields {
			if exact, ok := resolveTargetCol(k); ok {
				lower := strings.ToLower(exact)
				if lower == "id" || lower == "device_id" || lower == "device_ts" || lower == "recv_ts" || lower == "protocol" || lower == "dedup_key" {
					continue
				}
				valByCol[exact] = normalizePGExtValue(v)
			}
		}
		if s.cfg.ConflictColumn != "" {
			if exact, ok := resolveTargetCol(s.cfg.ConflictColumn); ok {
				if _, already := valByCol[exact]; !already {
					valByCol[exact] = ev.DedupKey
				}
			}
		}
	}

	cols := make([]string, 0, len(valByCol))
	for c := range valByCol {
		if !validPGExtIdent.MatchString(c) {
			return pgExtPreparedRow{}, fmt.Errorf("invalid pg_external column name %q", c)
		}
		cols = append(cols, c)
	}
	sort.Strings(cols)

	vals := make([]any, len(cols))
	for i, c := range cols {
		vals[i] = valByCol[c]
	}

	return pgExtPreparedRow{
		table: table,
		cols:  cols,
		vals:  vals,
	}, nil
}

func (s *PGExternalSink) execBatchInsert(ctx context.Context, pool *pgxpool.Pool, table string, cols []string, rows [][]any) error {
	if len(rows) == 0 || len(cols) == 0 {
		return nil
	}
	const chunkSize = 200
	for start := 0; start < len(rows); start += chunkSize {
		end := start + chunkSize
		if end > len(rows) {
			end = len(rows)
		}
		chunk := rows[start:end]
		q := buildPGExtInsertSQL(s.cfg.Schema, table, cols, len(chunk), s.cfg.ConflictColumn)
		args := make([]any, 0, len(chunk)*len(cols))
		for _, r := range chunk {
			args = append(args, r...)
		}
		if _, err := pool.Exec(ctx, q, args...); err != nil {
			return fmt.Errorf("pg_external insert into %s.%s: %w", s.cfg.Schema, table, err)
		}
	}
	return nil
}

func buildPGExtInsertSQL(schema, table string, cols []string, rowCount int, conflictCol string) string {
	quotedCols := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = quotePGIdent(c)
	}
	tuples := make([]string, rowCount)
	argIdx := 1
	for r := 0; r < rowCount; r++ {
		ph := make([]string, len(cols))
		for c := 0; c < len(cols); c++ {
			ph[c] = "$" + strconv.Itoa(argIdx)
			argIdx++
		}
		tuples[r] = "(" + strings.Join(ph, ",") + ")"
	}
	q := fmt.Sprintf("INSERT INTO %s.%s (%s) VALUES %s",
		quotePGIdent(schema),
		quotePGIdent(table),
		strings.Join(quotedCols, ","),
		strings.Join(tuples, ","),
	)
	if conflictCol != "" {
		q += fmt.Sprintf(" ON CONFLICT (%s) DO NOTHING", quotePGIdent(conflictCol))
	}
	return q
}

func quotePGIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

func normalizePGExtValue(v any) any {
	if t, ok := v.(time.Time); ok {
		return t
	}
	return normalizeRelationalValue(v)
}
