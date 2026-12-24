package sink

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"

	"iot-hub/internal/model"
)

var validMySQLIdent = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]{0,63}$`)

var registerSafeMySQLDialOnce sync.Once

func ensureSafeMySQLDialer() {
	registerSafeMySQLDialOnce.Do(func() {
		mysql.RegisterDialContext("safe_tcp", func(ctx context.Context, addr string) (net.Conn, error) {
			return safeDialContext(5*time.Second)(ctx, "tcp", addr)
		})
	})
}

// MySQLCompatConfig defines the JSON configuration for MySQLCompatSink.
type MySQLCompatConfig struct {
	Host            string               `json:"host"`
	Port            int                  `json:"port"`
	User            string               `json:"user"`
	Password        string               `json:"password"`
	Database        string               `json:"database"`
	TableMapping    map[string]string    `json:"table_mapping"`
	ColumnMapping   map[string]string    `json:"column_mapping"`
	FieldMappings   []model.FieldMapping `json:"field_mappings,omitempty"`
	TimeColumn      string               `json:"time_column"`      // default: "ts"
	TimePrecision   string               `json:"time_precision"`   // "ms" | "s", default: "ms"
	Timezone        string               `json:"timezone"`         // default: "Asia/Shanghai"
	AutoCreateTable bool                 `json:"auto_create_table"`
	DedupColumn     string               `json:"dedup_column"` // optional, e.g. "dedup_key"
	MaxOpenConns    int                  `json:"max_open_conns"`
	MaxIdleConns    int                  `json:"max_idle_conns"`
	TimeoutSeconds  int                  `json:"timeout_seconds,omitempty"`
}

// MySQLCompatSink writes telemetry events to a legacy or standalone MySQL 8.0 database
// with column inspection caching to avoid Error 1054 on dynamic extra fields.
type MySQLCompatSink struct {
	id       string
	sinkType string
	cfg      MySQLCompatConfig
	loc      *time.Location
	db       *sql.DB

	mu        sync.RWMutex
	tableCols map[string]map[string]string // lower(table) -> lower(col) -> exact col name
}

// NewMySQLCompatSink constructs a MySQLCompatSink from raw JSON config map.
func NewMySQLCompatSink(id, sinkType string, rawCfg map[string]any) (*MySQLCompatSink, error) {
	cfg, err := decodeConfig[MySQLCompatConfig](rawCfg)
	if err != nil {
		return nil, fmt.Errorf("mysql_compat config decode: %w", err)
	}
	if cfg.Host == "" {
		return nil, fmt.Errorf("mysql_compat host is required")
	}
	if cfg.Port <= 0 {
		cfg.Port = 3306
	}
	if cfg.User == "" {
		return nil, fmt.Errorf("mysql_compat user is required")
	}
	if cfg.Database == "" {
		return nil, fmt.Errorf("mysql_compat database is required")
	}
	if cfg.TimeColumn == "" {
		cfg.TimeColumn = "ts"
	}
	if !validMySQLIdent.MatchString(cfg.TimeColumn) {
		return nil, fmt.Errorf("invalid mysql time_column %q", cfg.TimeColumn)
	}
	cfg.TimePrecision = strings.ToLower(strings.TrimSpace(cfg.TimePrecision))
	if cfg.TimePrecision == "" {
		cfg.TimePrecision = "ms"
	}
	if cfg.TimePrecision != "ms" && cfg.TimePrecision != "s" {
		return nil, fmt.Errorf("invalid mysql time_precision %q (want ms or s)", cfg.TimePrecision)
	}
	if cfg.Timezone == "" {
		cfg.Timezone = "Asia/Shanghai"
	}
	loc, err := time.LoadLocation(cfg.Timezone)
	if err != nil {
		return nil, fmt.Errorf("invalid mysql timezone %q: %w", cfg.Timezone, err)
	}
	if cfg.DedupColumn != "" && !validMySQLIdent.MatchString(cfg.DedupColumn) {
		return nil, fmt.Errorf("invalid mysql dedup_column %q", cfg.DedupColumn)
	}
	for k, tbl := range cfg.TableMapping {
		tbl = strings.TrimSpace(tbl)
		if tbl == "" {
			continue
		}
		if !validMySQLIdent.MatchString(tbl) {
			return nil, fmt.Errorf("invalid mysql table_mapping[%q] %q", k, tbl)
		}
		cfg.TableMapping[k] = tbl
	}
	for src, col := range cfg.ColumnMapping {
		col = strings.TrimSpace(col)
		if col == "" {
			continue
		}
		if !validMySQLIdent.MatchString(col) {
			return nil, fmt.Errorf("invalid mysql column_mapping[%q] %q", src, col)
		}
		cfg.ColumnMapping[src] = col
	}
	for i := range cfg.FieldMappings {
		tc := strings.TrimSpace(cfg.FieldMappings[i].TargetColumn)
		if tc == "" {
			continue
		}
		if !validMySQLIdent.MatchString(tc) {
			return nil, fmt.Errorf("invalid mysql field_mappings[%d].target_column %q", i, tc)
		}
		cfg.FieldMappings[i].TargetColumn = tc
	}
	if cfg.MaxOpenConns <= 0 {
		cfg.MaxOpenConns = 10
	}
	if cfg.MaxIdleConns <= 0 {
		cfg.MaxIdleConns = 5
	}
	if cfg.TimeoutSeconds <= 0 {
		cfg.TimeoutSeconds = 15
	}

	ensureSafeMySQLDialer()
	mc := mysql.NewConfig()
	mc.User = cfg.User
	mc.Passwd = cfg.Password
	mc.Net = "safe_tcp"
	mc.Addr = net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	mc.DBName = cfg.Database
	mc.ParseTime = true
	mc.Loc = loc
	mc.Params = map[string]string{"charset": "utf8mb4"}
	mc.Timeout = 5 * time.Second
	mc.ReadTimeout = 10 * time.Second
	mc.WriteTimeout = 10 * time.Second
	dsn := mc.FormatDSN()

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("mysql open: %w", err)
	}
	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(30 * time.Minute)

	if sinkType == "" {
		sinkType = "mysql_compat"
	}
	return &MySQLCompatSink{
		id:        id,
		sinkType:  sinkType,
		cfg:       cfg,
		loc:       loc,
		db:        db,
		tableCols: make(map[string]map[string]string),
	}, nil
}

func (s *MySQLCompatSink) ID() string            { return s.id }
func (s *MySQLCompatSink) Type() string          { return s.sinkType }
func (s *MySQLCompatSink) Timeout() time.Duration { return time.Duration(s.cfg.TimeoutSeconds) * time.Second }

// Ping checks connectivity to the target MySQL database.
func (s *MySQLCompatSink) Ping(ctx context.Context) error {
	cctx, cancel := withDefaultTimeout(ctx, 5*time.Second)
	defer cancel()
	return s.db.PingContext(cctx)
}

// Close closes the underlying MySQL connection pool.
func (s *MySQLCompatSink) Close() error {
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

// ListTables lists all base tables in the configured MySQL database.
func (s *MySQLCompatSink) ListTables(ctx context.Context) ([]string, error) {
	cctx, cancel := withDefaultTimeout(ctx, 8*time.Second)
	defer cancel()

	const q = `SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME`
	rows, err := s.db.QueryContext(cctx, q, s.cfg.Database)
	if err != nil {
		return nil, fmt.Errorf("mysql list tables %s: %w", s.cfg.Database, err)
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

// InspectColumns returns column metadata for table in the configured MySQL database.
func (s *MySQLCompatSink) InspectColumns(ctx context.Context, table string) ([]model.DBColumnInfo, error) {
	table = strings.TrimSpace(table)
	if !validMySQLIdent.MatchString(table) {
		return nil, fmt.Errorf("invalid mysql table name %q", table)
	}
	cctx, cancel := withDefaultTimeout(ctx, 8*time.Second)
	defer cancel()

	const q = `SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, COALESCE(COLUMN_KEY, ''), COALESCE(EXTRA, '')
		FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
		ORDER BY ORDINAL_POSITION`
	rows, err := s.db.QueryContext(cctx, q, s.cfg.Database, table)
	if err != nil {
		return nil, fmt.Errorf("mysql inspect columns %s.%s: %w", s.cfg.Database, table, err)
	}
	defer rows.Close()

	var cols []model.DBColumnInfo
	for rows.Next() {
		var col model.DBColumnInfo
		var isNullable string
		if err := rows.Scan(&col.Name, &col.DataType, &isNullable, &col.ColumnKey, &col.Extra); err != nil {
			return nil, err
		}
		col.Nullable = strings.EqualFold(isNullable, "YES")
		col.AutoIncrement = strings.Contains(strings.ToLower(col.Extra), "auto_increment")
		cols = append(cols, col)
	}
	return cols, rows.Err()
}

type mysqlPreparedRow struct {
	table string
	cols  []string
	vals  []any
}

// WriteBatch writes telemetry events into their mapped MySQL tables using INSERT IGNORE.
func (s *MySQLCompatSink) WriteBatch(ctx context.Context, events []model.TelemetryEvent) error {
	if len(events) == 0 {
		return nil
	}
	cctx, cancel := withDefaultTimeout(ctx, s.Timeout())
	defer cancel()

	type batchGroup struct {
		table string
		cols  []string
		rows  [][]any
	}
	groups := make(map[string]*batchGroup)
	var groupOrder []string

	for _, ev := range events {
		targetTable := s.resolveTable(ev)
		if !validMySQLIdent.MatchString(targetTable) {
			return fmt.Errorf("invalid target mysql table name %q", targetTable)
		}

		colsMap, err := s.ensureTableColumns(cctx, targetTable, ev)
		if err != nil {
			return err
		}

		row := s.buildRow(targetTable, colsMap, ev)
		if len(row.cols) == 0 {
			return fmt.Errorf("mysql_compat: event for device %q resolved to 0 target columns on %s.%s", ev.DeviceID, s.cfg.Database, targetTable)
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
		if err := s.execInsertIgnore(cctx, g.table, g.cols, g.rows); err != nil {
			// Invalidate cached schema once on Unknown column (1054) in case table changed externally.
			if strings.Contains(err.Error(), "1054") {
				s.invalidateTableCache(g.table)
			}
			return err
		}
	}
	return nil
}

func (s *MySQLCompatSink) resolveTable(ev model.TelemetryEvent) string {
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
	if ev.TableName != "" {
		return ev.TableName
	}
	if ev.ProductID != "" {
		return ev.ProductID
	}
	return "device_telemetry"
}

func (s *MySQLCompatSink) ensureTableColumns(ctx context.Context, table string, sample model.TelemetryEvent) (map[string]string, error) {
	key := strings.ToLower(table)
	s.mu.RLock()
	cols, ok := s.tableCols[key]
	s.mu.RUnlock()
	if ok && len(cols) > 0 {
		return cols, nil
	}

	cols, err := s.inspectTableColumns(ctx, table)
	if err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		if !s.cfg.AutoCreateTable {
			return nil, fmt.Errorf("mysql target table %s.%s does not exist and auto_create_table=false", s.cfg.Database, table)
		}
		if err := s.createCompatTable(ctx, table, sample); err != nil {
			return nil, err
		}
		cols, err = s.inspectTableColumns(ctx, table)
		if err != nil {
			return nil, err
		}
		if len(cols) == 0 {
			return nil, fmt.Errorf("mysql target table %s.%s still has no columns after creation", s.cfg.Database, table)
		}
	}

	s.mu.Lock()
	s.tableCols[key] = cols
	s.mu.Unlock()
	return cols, nil
}

func (s *MySQLCompatSink) invalidateTableCache(table string) {
	s.mu.Lock()
	delete(s.tableCols, strings.ToLower(table))
	s.mu.Unlock()
}

func (s *MySQLCompatSink) inspectTableColumns(ctx context.Context, table string) (map[string]string, error) {
	const q = `SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?`
	rows, err := s.db.QueryContext(ctx, q, s.cfg.Database, table)
	if err != nil {
		return nil, fmt.Errorf("mysql inspect columns %s.%s: %w", s.cfg.Database, table, err)
	}
	defer rows.Close()

	cols := make(map[string]string)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		cols[strings.ToLower(name)] = name
	}
	return cols, rows.Err()
}

func (s *MySQLCompatSink) createCompatTable(ctx context.Context, table string, sample model.TelemetryEvent) error {
	tsType := "DATETIME(3)"
	if s.cfg.TimePrecision == "s" {
		tsType = "DATETIME"
	}

	var defs []string
	defs = append(defs, "`id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT")
	defs = append(defs, fmt.Sprintf("%s %s NOT NULL", quoteMySQLIdent(s.cfg.TimeColumn), tsType))
	defs = append(defs, "`device_id` VARCHAR(64) NOT NULL")
	defs = append(defs, "`protocol` VARCHAR(32) DEFAULT NULL")

	reserved := map[string]bool{
		"id":                             true,
		strings.ToLower(s.cfg.TimeColumn): true,
		"device_id":                      true,
		"protocol":                       true,
	}

	if s.cfg.DedupColumn != "" {
		defs = append(defs, fmt.Sprintf("%s VARCHAR(64) NOT NULL", quoteMySQLIdent(s.cfg.DedupColumn)))
		reserved[strings.ToLower(s.cfg.DedupColumn)] = true
	}

	// Add mapped fields from sample event in deterministic order.
	fieldNames := make([]string, 0, len(sample.Fields))
	for k := range sample.Fields {
		fieldNames = append(fieldNames, k)
	}
	sort.Strings(fieldNames)
	for _, k := range fieldNames {
		col := s.mapColumn(k)
		if !validMySQLIdent.MatchString(col) || reserved[strings.ToLower(col)] {
			continue
		}
		reserved[strings.ToLower(col)] = true
		defs = append(defs, fmt.Sprintf("%s %s DEFAULT NULL", quoteMySQLIdent(col), inferMySQLType(sample.Fields[k])))
	}
	if sample.RawHex != "" && !reserved["raw_hex"] {
		defs = append(defs, "`raw_hex` VARCHAR(512) DEFAULT NULL")
	}

	defs = append(defs, "PRIMARY KEY (`id`)")
	defs = append(defs, fmt.Sprintf("KEY `idx_device_ts` (`device_id`, %s)", quoteMySQLIdent(s.cfg.TimeColumn)))
	defs = append(defs, fmt.Sprintf("KEY `idx_ts` (%s)", quoteMySQLIdent(s.cfg.TimeColumn)))
	if s.cfg.DedupColumn != "" {
		defs = append(defs, fmt.Sprintf("UNIQUE KEY `uk_dedup` (%s)", quoteMySQLIdent(s.cfg.DedupColumn)))
	}

	ddl := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (%s) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci",
		quoteMySQLIdent(table), strings.Join(defs, ", "))
	if _, err := s.db.ExecContext(ctx, ddl); err != nil {
		return fmt.Errorf("mysql auto create table %s: %w", table, err)
	}
	return nil
}

func (s *MySQLCompatSink) mapColumn(src string) string {
	if s.cfg.ColumnMapping != nil {
		if mapped, ok := s.cfg.ColumnMapping[src]; ok && mapped != "" {
			return mapped
		}
	}
	return src
}

func (s *MySQLCompatSink) formatTimestamp(ts time.Time) string {
	localTS := ts.In(s.loc)
	if s.cfg.TimePrecision == "s" {
		return localTS.Format("2006-01-02 15:04:05")
	}
	return localTS.Format("2006-01-02 15:04:05.000")
}

func (s *MySQLCompatSink) buildRow(table string, colsMap map[string]string, ev model.TelemetryEvent) mysqlPreparedRow {
	valByCol := make(map[string]any)

	ts := ev.DeviceTS
	if ts.IsZero() {
		ts = ev.RecvTS
	}
	if ts.IsZero() {
		ts = time.Now()
	}
	formattedDeviceTS := s.formatTimestamp(ts)

	recvTS := ev.RecvTS
	if recvTS.IsZero() {
		recvTS = ts
	}
	formattedRecvTS := s.formatTimestamp(recvTS)

	setIfExists := func(logicalName string, val any) {
		if exact, ok := colsMap[strings.ToLower(logicalName)]; ok {
			valByCol[exact] = val
		}
	}

	if len(s.cfg.FieldMappings) > 0 {
		for _, fm := range s.cfg.FieldMappings {
			targetCol := strings.TrimSpace(fm.TargetColumn)
			src := strings.TrimSpace(fm.Source)
			if targetCol == "" || src == "" {
				continue
			}
			exact, ok := colsMap[strings.ToLower(targetCol)]
			if !ok || strings.EqualFold(exact, "id") {
				continue
			}
			if val, found := resolveMappingSource(src, ev, formattedDeviceTS, formattedRecvTS); found {
				valByCol[exact] = normalizeRelationalValue(val)
			}
		}
		if s.cfg.DedupColumn != "" {
			if exact, ok := colsMap[strings.ToLower(s.cfg.DedupColumn)]; ok {
				if _, already := valByCol[exact]; !already {
					valByCol[exact] = ev.DedupKey
				}
			}
		}
	} else {
		setIfExists(s.cfg.TimeColumn, formattedDeviceTS)
		setIfExists("device_id", ev.DeviceID)
		setIfExists("protocol", ev.Protocol)
		if s.cfg.DedupColumn != "" {
			setIfExists(s.cfg.DedupColumn, ev.DedupKey)
		}
		if ev.RawHex != "" {
			setIfExists("raw_hex", ev.RawHex)
		}

		for k, v := range ev.Fields {
			mapped := s.mapColumn(k)
			if exact, ok := colsMap[strings.ToLower(mapped)]; ok {
				// Skip system columns if accidentally duplicated in Fields
				lower := strings.ToLower(exact)
				if lower == "id" || lower == strings.ToLower(s.cfg.TimeColumn) || lower == "device_id" || lower == "protocol" ||
					(s.cfg.DedupColumn != "" && lower == strings.ToLower(s.cfg.DedupColumn)) {
					continue
				}
				valByCol[exact] = normalizeRelationalValue(v)
			}
		}
	}

	cols := make([]string, 0, len(valByCol))
	for c := range valByCol {
		cols = append(cols, c)
	}
	sort.Strings(cols)

	vals := make([]any, len(cols))
	for i, c := range cols {
		vals[i] = valByCol[c]
	}

	return mysqlPreparedRow{
		table: table,
		cols:  cols,
		vals:  vals,
	}
}

func (s *MySQLCompatSink) execInsertIgnore(ctx context.Context, table string, cols []string, rows [][]any) error {
	if len(rows) == 0 || len(cols) == 0 {
		return nil
	}
	quotedCols := make([]string, len(cols))
	placeholders := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = quoteMySQLIdent(c)
		placeholders[i] = "?"
	}
	rowTuple := "(" + strings.Join(placeholders, ",") + ")"

	const chunkSize = 200
	for start := 0; start < len(rows); start += chunkSize {
		end := start + chunkSize
		if end > len(rows) {
			end = len(rows)
		}
		chunk := rows[start:end]
		tuples := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)*len(cols))
		for i, r := range chunk {
			tuples[i] = rowTuple
			args = append(args, r...)
		}
		q := fmt.Sprintf("INSERT IGNORE INTO %s (%s) VALUES %s",
			quoteMySQLIdent(table),
			strings.Join(quotedCols, ","),
			strings.Join(tuples, ","),
		)
		if _, err := s.db.ExecContext(ctx, q, args...); err != nil {
			return fmt.Errorf("mysql insert into %s: %w", table, err)
		}
	}
	return nil
}

func quoteMySQLIdent(ident string) string {
	return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
}

func inferMySQLType(v any) string {
	switch val := v.(type) {
	case bool:
		return "TINYINT(1)"
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return "BIGINT"
	case float32, float64:
		return "DOUBLE"
	case json.Number:
		if _, err := val.Int64(); err == nil {
			return "BIGINT"
		}
		return "DOUBLE"
	case string:
		return "VARCHAR(512)"
	default:
		return "TEXT"
	}
}

func decodeConfig[T any](raw map[string]any) (T, error) {
	var out T
	if len(raw) == 0 {
		return out, nil
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return out, err
	}
	if err := json.Unmarshal(b, &out); err != nil {
		return out, err
	}
	return out, nil
}

func withDefaultTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, d)
}
