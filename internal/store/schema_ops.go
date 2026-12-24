package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"iot-hub/internal/model"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrInvalidIdentifier = errors.New("invalid SQL identifier (must match ^[a-z][a-z0-9_]{0,62}$)")
	ErrInvalidColumnType = errors.New("invalid SQL column type (allowed: DOUBLE PRECISION, BIGINT, TEXT, BOOLEAN)")
	ErrLocalPGDisabled   = errors.New("local PostgreSQL storage is not enabled for this product")
)

// IsLockTimeoutError reports whether err was caused by PostgreSQL lock_timeout (SQLSTATE 55P03).
func IsLockTimeoutError(err error) bool {
	if err == nil {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "55p03") || strings.Contains(msg, "lock timeout")
}

var (
	identRe     = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)
	propIdentRe = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]{0,63}$`)
)

var reservedSystemCols = map[string]bool{
	"id":        true,
	"device_id": true,
	"device_ts": true,
	"recv_ts":   true,
	"protocol":  true,
	"dedup_key": true,
	"extra":     true,
}

var allowedColumnTypes = map[string]string{
	"DOUBLE PRECISION": "DOUBLE PRECISION",
	"BIGINT":           "BIGINT",
	"TEXT":             "TEXT",
	"BOOLEAN":          "BOOLEAN",
}

// ValidIdent validates a PostgreSQL table, view, role, or column identifier.
func ValidIdent(name string) bool {
	return identRe.MatchString(name)
}

// QuoteIdent safely quotes a PostgreSQL identifier using pgx.Identifier sanitization,
// preventing syntax errors (42601) when reserved keywords such as order, group, or user are used.
func QuoteIdent(ident string) string {
	return pgx.Identifier{ident}.Sanitize()
}

func quoteIdentList(idents []string) []string {
	out := make([]string, len(idents))
	for i, ident := range idents {
		out[i] = QuoteIdent(ident)
	}
	return out
}

// ValidPropertyIdent validates a Huawei-style Thing Model property identifier
// (case-sensitive letters, digits, underscores, max 64 chars).
func ValidPropertyIdent(name string) bool {
	return propIdentRe.MatchString(name)
}

// IsReservedColumn reports whether name collides (case-insensitively) with a system wide-table column.
func IsReservedColumn(name string) bool {
	return reservedSystemCols[strings.ToLower(strings.TrimSpace(name))]
}

// NormalizeColumnType validates and normalizes a column type against the strict allowlist.
func NormalizeColumnType(sqlType string) (string, bool) {
	norm := strings.Join(strings.Fields(strings.ToUpper(strings.TrimSpace(sqlType))), " ")
	canonical, ok := allowedColumnTypes[norm]
	return canonical, ok
}

// NormalizePropertyDataType normalizes Thing Model and DB type aliases to decimal | int | string | bool.
func NormalizePropertyDataType(dt string) (string, bool) {
	norm := strings.Join(strings.Fields(strings.ToLower(strings.TrimSpace(dt))), " ")
	switch norm {
	case "decimal", "float", "float32", "float64", "double", "double precision", "numeric", "number":
		return "decimal", true
	case "int", "int32", "int64", "integer", "bigint", "long", "smallint":
		return "int", true
	case "bool", "boolean":
		return "bool", true
	case "string", "text", "varchar":
		return "string", true
	}
	if strings.HasPrefix(norm, "varchar(") || strings.HasPrefix(norm, "char(") || strings.HasPrefix(norm, "nvarchar(") {
		return "string", true
	}
	return "", false
}

// InferPropertyDataType infers decimal | int | string | bool from a Go/JSON value.
func InferPropertyDataType(v any) string {
	switch val := v.(type) {
	case bool:
		return "bool"
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return "int"
	case float32, float64:
		return "decimal"
	case json.Number:
		if _, err := val.Int64(); err == nil {
			return "int"
		}
		return "decimal"
	default:
		return "string"
	}
}

// PropertyDataTypeToPGColumnType maps a normalized Thing Model data_type to a PostgreSQL wide-table column type.
func PropertyDataTypeToPGColumnType(dt string) string {
	norm, ok := NormalizePropertyDataType(dt)
	if !ok {
		return "TEXT"
	}
	switch norm {
	case "decimal":
		return "DOUBLE PRECISION"
	case "int":
		return "BIGINT"
	case "bool":
		return "BOOLEAN"
	default:
		return "TEXT"
	}
}

// mergePropertiesIntoFixedColumns appends newly added Thing Model properties into p.FixedColumns
// without dropping or altering existing physical columns.
// When prop.ColumnName is non-empty, it validates ValidIdent && !IsReservedColumn, prevents two properties
// from targeting the same PG column, and creates FixedColumn{Name: colName, SourceField: prop.Identifier, ...}
// so mixed-case identifiers like Dev_Temperature can map cleanly to lowercase PG columns like temperature.
// When prop.ColumnName is empty, keeps 100% existing behavior (uses lowercase Identifier or keeps
// mixed-case/reserved identifiers losslessly in extra JSONB with non-blocking warnings).
func mergePropertiesIntoFixedColumns(p *model.Product) ([]model.FixedColumn, []string) {
	if p.UnitDict == nil {
		p.UnitDict = make(map[string]string)
	}
	fixedIdxByName := make(map[string]int, len(p.FixedColumns))
	for i, fc := range p.FixedColumns {
		fixedIdxByName[fc.Name] = i
	}

	var added []model.FixedColumn
	var warnings []string
	addedSet := make(map[string]bool)
	claimedTargetCol := make(map[string]string, len(p.Properties))
	activeExplicitMap := make(map[string]string, len(p.Properties))

	for _, prop := range p.Properties {
		ident := strings.TrimSpace(prop.Identifier)
		if ident == "" {
			continue
		}
		explicitCol := strings.TrimSpace(prop.ColumnName)

		var targetCol string
		var sourceField string
		if explicitCol != "" {
			if IsReservedColumn(explicitCol) {
				warnings = append(warnings, fmt.Sprintf("property %q specifies PG column %q which conflicts with a reserved system column; kept in extra JSONB", ident, explicitCol))
				continue
			}
			if !ValidIdent(explicitCol) {
				warnings = append(warnings, fmt.Sprintf("property %q specifies PG column %q which violates PG lowercase naming rules; kept losslessly in extra JSONB (no dedicated column created)", ident, explicitCol))
				continue
			}
			targetCol = explicitCol
			sourceField = ident
		} else {
			if IsReservedColumn(ident) {
				warnings = append(warnings, fmt.Sprintf("property %q conflicts with a reserved system column; kept in extra JSONB", ident))
				continue
			}
			if !ValidIdent(ident) {
				warnings = append(warnings, fmt.Sprintf("property %q contains uppercase letters or violates PG lowercase naming rules; kept losslessly in extra JSONB (no dedicated column created)", ident))
				continue
			}
			targetCol = ident
			sourceField = ""
		}

		if prevIdent, dup := claimedTargetCol[targetCol]; dup && prevIdent != ident {
			warnings = append(warnings, fmt.Sprintf("properties %q and %q both map to PG column %q; conflicting mapping ignored", ident, prevIdent, targetCol))
			continue
		}
		claimedTargetCol[targetCol] = ident
		if explicitCol != "" {
			activeExplicitMap[targetCol] = sourceField
		}

		if idx, exists := fixedIdxByName[targetCol]; exists {
			wantPGType := PropertyDataTypeToPGColumnType(prop.DataType)
			existingType, ok := NormalizeColumnType(p.FixedColumns[idx].Type)
			if !ok {
				existingType = strings.ToUpper(strings.TrimSpace(p.FixedColumns[idx].Type))
			}
			if existingType != "" && wantPGType != existingType {
				warnings = append(warnings, fmt.Sprintf("property %q maps to existing PG column %q, but expected type %s is incompatible with physical type %s; keeping existing type (incompatible values remain in extra JSONB)", ident, targetCol, wantPGType, existingType))
			}
			if explicitCol != "" {
				p.FixedColumns[idx].SourceField = sourceField
			} else if p.FixedColumns[idx].SourceField != "" && p.FixedColumns[idx].Name == ident {
				p.FixedColumns[idx].SourceField = ""
			}
			if u := strings.TrimSpace(prop.Unit); u != "" {
				if p.UnitDict[targetCol] == "" {
					p.UnitDict[targetCol] = u
				}
				if sourceField != "" && p.UnitDict[sourceField] == "" {
					p.UnitDict[sourceField] = u
				}
				if p.FixedColumns[idx].Unit == "" {
					p.FixedColumns[idx].Unit = u
				}
			}
			if d := strings.TrimSpace(prop.Description); d != "" && p.FixedColumns[idx].Description == "" {
				p.FixedColumns[idx].Description = d
			}
			addedSet[targetCol] = true
			if sourceField != "" {
				addedSet[sourceField] = true
			}
			continue
		}

		fc := model.FixedColumn{
			Name:        targetCol,
			SourceField: sourceField,
			Type:        PropertyDataTypeToPGColumnType(prop.DataType),
			Unit:        strings.TrimSpace(prop.Unit),
			Description: strings.TrimSpace(prop.Description),
		}
		fixedIdxByName[targetCol] = len(p.FixedColumns)
		p.FixedColumns = append(p.FixedColumns, fc)
		added = append(added, fc)
		addedSet[targetCol] = true
		if sourceField != "" {
			addedSet[sourceField] = true
		}
		if fc.Unit != "" {
			p.UnitDict[targetCol] = fc.Unit
			if sourceField != "" {
				p.UnitDict[sourceField] = fc.Unit
			}
		}
	}

	// Clear stale SourceField mappings when a property's column_name changes, is removed,
	// or when Properties is cleared completely, preventing stale or double-write mappings.
	for i := range p.FixedColumns {
		fc := &p.FixedColumns[i]
		if fc.SourceField != "" && activeExplicitMap[fc.Name] != fc.SourceField {
			fc.SourceField = ""
		}
	}

	if len(addedSet) > 0 && len(p.CandidateFields) > 0 {
		filtered := make([]model.CandidateField, 0, len(p.CandidateFields))
		for _, cf := range p.CandidateFields {
			if !addedSet[cf.Name] {
				filtered = append(filtered, cf)
			}
		}
		p.CandidateFields = filtered
	}
	return added, warnings
}

func buildProductViewCols(p model.Product) []string {
	viewCols := []string{"id", "device_id", "device_ts", "recv_ts", "protocol", "dedup_key"}
	seen := make(map[string]bool, len(p.FixedColumns))
	for _, fc := range p.FixedColumns {
		if ValidIdent(fc.Name) && !IsReservedColumn(fc.Name) && !seen[fc.Name] {
			seen[fc.Name] = true
			viewCols = append(viewCols, fc.Name)
		}
	}
	viewCols = append(viewCols, "extra")
	return viewCols
}

// syncAndEnsureLocalPGTableInTx ensures a product's local PostgreSQL wide table, additive fixed columns
// synced from Thing Model properties, optional TimescaleDB hypertable/compression/retention policies,
// read-only view, and iot_reader grants exist within tx (lock_timeout=2s).
// Vanilla PostgreSQL (tsCfg == nil) incurs zero extra DDL.
func syncAndEnsureLocalPGTableInTx(ctx context.Context, tx pgx.Tx, p *model.Product, readerUser string, tsCfg *TimescaleConfig) ([]string, error) {
	warnings, _, err := syncAndEnsureLocalPGTableInTxWithTSL(ctx, tx, p, readerUser, tsCfg)
	return warnings, err
}

func syncAndEnsureLocalPGTableInTxWithTSL(ctx context.Context, tx pgx.Tx, p *model.Product, readerUser string, tsCfg *TimescaleConfig) ([]string, bool, error) {
	if !ValidIdent(p.TableName) || !ValidIdent(p.ViewName) {
		return nil, false, ErrInvalidIdentifier
	}
	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '2s'`); err != nil {
		return nil, false, fmt.Errorf("set lock_timeout: %w", err)
	}

	_, warnings := mergePropertiesIntoFixedColumns(p)

	var tableExists bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass(quote_ident($1)) IS NOT NULL`, p.TableName).Scan(&tableExists); err != nil {
		return nil, false, fmt.Errorf("check product table %s: %w", p.TableName, err)
	}

	var skippedTSL bool
	if !tableExists {
		viewCols, err := ensureTableAndIndexInTx(ctx, tx, *p)
		if err != nil {
			return nil, false, err
		}
		if tsCfg != nil {
			skippedTSL, err = ensureHypertableInTxWithTSL(ctx, tx, p.TableName, *tsCfg)
			if err != nil {
				return nil, false, err
			}
		}
		if err := recreateViewInTx(ctx, tx, p.ViewName, p.TableName, viewCols); err != nil {
			return nil, skippedTSL, fmt.Errorf("create view %s: %w", p.ViewName, err)
		}
	} else {
		existingCols := make(map[string]bool)
		colRows, err := tx.Query(ctx,
			`SELECT attname FROM pg_attribute WHERE attrelid = to_regclass(quote_ident($1)) AND attnum > 0 AND NOT attisdropped`,
			p.TableName)
		if err != nil {
			return nil, false, fmt.Errorf("inspect columns on %s: %w", p.TableName, err)
		}
		for colRows.Next() {
			var colName string
			if scanErr := colRows.Scan(&colName); scanErr != nil {
				colRows.Close()
				return nil, false, fmt.Errorf("scan column on %s: %w", p.TableName, scanErr)
			}
			existingCols[colName] = true
		}
		if rowsErr := colRows.Err(); rowsErr != nil {
			colRows.Close()
			return nil, false, fmt.Errorf("iterate columns on %s: %w", p.TableName, rowsErr)
		}
		colRows.Close()

		var missingCols []model.FixedColumn
		seenMissing := make(map[string]bool)
		for _, fc := range p.FixedColumns {
			if !ValidIdent(fc.Name) || IsReservedColumn(fc.Name) || existingCols[fc.Name] || seenMissing[fc.Name] {
				continue
			}
			normType, ok := NormalizeColumnType(fc.Type)
			if !ok {
				continue
			}
			seenMissing[fc.Name] = true
			missingCols = append(missingCols, model.FixedColumn{Name: fc.Name, Type: normType})
		}

		for _, fc := range missingCols {
			alterSQL := fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s`, QuoteIdent(p.TableName), QuoteIdent(fc.Name), fc.Type)
			if _, err := tx.Exec(ctx, alterSQL); err != nil {
				return nil, false, wrapHypertableAddColumnError(p.TableName, fc.Name, tsCfg != nil, err)
			}
		}

		idxName := "idx_" + p.TableName + "_device_ts"
		var needIdx bool
		if err := tx.QueryRow(ctx, `SELECT to_regclass(quote_ident($1)) IS NULL`, idxName).Scan(&needIdx); err != nil {
			return nil, false, fmt.Errorf("check index on %s: %w", p.TableName, err)
		}
		if needIdx {
			idxSQL := fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (device_id, device_ts DESC)`, QuoteIdent(idxName), QuoteIdent(p.TableName))
			if _, err := tx.Exec(ctx, idxSQL); err != nil {
				return nil, false, fmt.Errorf("ensure index on %s: %w", p.TableName, err)
			}
		}
		if tsCfg != nil {
			skippedTSL, err = ensureHypertableInTxWithTSL(ctx, tx, p.TableName, *tsCfg)
			if err != nil {
				return nil, false, err
			}
		}

		var viewExists bool
		if err := tx.QueryRow(ctx, `SELECT to_regclass(quote_ident($1)) IS NOT NULL`, p.ViewName).Scan(&viewExists); err != nil {
			return nil, skippedTSL, fmt.Errorf("check product view %s: %w", p.ViewName, err)
		}
		if len(missingCols) > 0 || !viewExists {
			viewCols := buildProductViewCols(*p)
			if err := recreateViewInTx(ctx, tx, p.ViewName, p.TableName, viewCols); err != nil {
				return nil, skippedTSL, fmt.Errorf("refresh view %s: %w", p.ViewName, err)
			}
		}
	}

	if err := grantReaderInTx(ctx, tx, p.TableName, p.ViewName, readerUser); err != nil {
		return nil, skippedTSL, err
	}
	p.HasLocalTable = true
	return warnings, skippedTSL, nil
}

// SyncAndEnsureLocalPGTable locks the product row, enables local_pg_enabled, syncs additive Thing Model
// properties into wide-table fixed columns (lock_timeout=2s), ensures table/view/grants, and commits.
func SyncAndEnsureLocalPGTable(ctx context.Context, pool *pgxpool.Pool, productID, readerUser string) (*model.Product, []string, error) {
	return SyncAndEnsureLocalPGTableWithTimescale(ctx, pool, productID, readerUser, nil)
}

// SyncAndEnsureLocalPGTableWithTimescale behaves like SyncAndEnsureLocalPGTable and additionally ensures
// TimescaleDB hypertable, compression, and optional retention policies when tsCfg is non-nil.
func SyncAndEnsureLocalPGTableWithTimescale(ctx context.Context, pool *pgxpool.Pool, productID, readerUser string, tsCfg *TimescaleConfig) (*model.Product, []string, error) {
	if pool == nil {
		return nil, nil, errors.New("nil pgxpool")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	row := tx.QueryRow(ctx, `SELECT `+productSelectCols+` FROM sys_products WHERE id = $1 FOR UPDATE`, strings.TrimSpace(productID))
	p, err := scanProduct(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil, ErrNotFound
		}
		return nil, nil, err
	}

	p.LocalPGEnabled = true
	warnings, err := syncAndEnsureLocalPGTableInTx(ctx, tx, &p, readerUser, tsCfg)
	if err != nil {
		return nil, nil, err
	}

	fixedJSON, _ := json.Marshal(p.FixedColumns)
	candJSON, _ := json.Marshal(p.CandidateFields)
	unitJSON, _ := json.Marshal(p.UnitDict)

	updRow := tx.QueryRow(ctx, `
		UPDATE sys_products
		SET local_pg_enabled = TRUE,
		    fixed_columns = $2,
		    candidate_fields = $3,
		    unit_dict = $4,
		    updated_at = NOW()
		WHERE id = $1
		RETURNING `+productSelectCols,
		p.ID, fixedJSON, candJSON, unitJSON)
	saved, err := scanProduct(updRow)
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, nil, err
	}
	return &saved, warnings, nil
}

// BuildViewSQL returns the CREATE OR REPLACE VIEW DDL preview for a product.
func BuildViewSQL(p model.Product) string {
	cols := quoteIdentList(buildProductViewCols(p))
	return fmt.Sprintf("CREATE OR REPLACE VIEW %s AS\nSELECT %s\nFROM %s;", QuoteIdent(p.ViewName), strings.Join(cols, ", "), QuoteIdent(p.TableName))
}

// CreateProductTableAndView creates the product wide table, index, and read-only view
// using a short lock_timeout, and grants SELECT to readerUser if that role exists.
// Must NEVER be called in the hot telemetry ingest path.
func CreateProductTableAndView(ctx context.Context, pool *pgxpool.Pool, p model.Product, readerUser string) error {
	return CreateProductTableAndViewWithTimescale(ctx, pool, p, readerUser, nil)
}

// CreateProductTableAndViewWithTimescale behaves like CreateProductTableAndView and additionally ensures
// TimescaleDB hypertable, compression, and optional retention policies when tsCfg is non-nil.
func CreateProductTableAndViewWithTimescale(ctx context.Context, pool *pgxpool.Pool, p model.Product, readerUser string, tsCfg *TimescaleConfig) error {
	_, err := createProductTableAndViewWithTimescale(ctx, pool, p, readerUser, tsCfg)
	return err
}

func createProductTableAndViewWithTimescale(ctx context.Context, pool *pgxpool.Pool, p model.Product, readerUser string, tsCfg *TimescaleConfig) (bool, error) {
	if pool == nil {
		return false, errors.New("nil pgxpool")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '2s'`); err != nil {
		return false, fmt.Errorf("set lock_timeout: %w", err)
	}

	viewCols, err := ensureTableAndIndexInTx(ctx, tx, p)
	if err != nil {
		return false, err
	}

	var skippedTSL bool
	if tsCfg != nil {
		skippedTSL, err = ensureHypertableInTxWithTSL(ctx, tx, p.TableName, *tsCfg)
		if err != nil {
			return false, err
		}
	}

	if err := recreateViewInTx(ctx, tx, p.ViewName, p.TableName, viewCols); err != nil {
		return skippedTSL, fmt.Errorf("create view %s: %w", p.ViewName, err)
	}

	if err := grantReaderInTx(ctx, tx, p.TableName, p.ViewName, readerUser); err != nil {
		return skippedTSL, err
	}

	if err := tx.Commit(ctx); err != nil {
		return skippedTSL, err
	}
	return skippedTSL, nil
}

func ensureTableAndIndexInTx(ctx context.Context, tx pgx.Tx, p model.Product) ([]string, error) {
	if !ValidIdent(p.TableName) || !ValidIdent(p.ViewName) {
		return nil, ErrInvalidIdentifier
	}

	colDefs := make([]string, 0, len(p.FixedColumns))
	viewCols := []string{"id", "device_id", "device_ts", "recv_ts", "protocol", "dedup_key"}
	seen := make(map[string]bool, len(p.FixedColumns))

	for _, fc := range p.FixedColumns {
		if !ValidIdent(fc.Name) || IsReservedColumn(fc.Name) {
			return nil, fmt.Errorf("%w: %q", ErrInvalidIdentifier, fc.Name)
		}
		if seen[fc.Name] {
			continue
		}
		seen[fc.Name] = true
		colType, ok := NormalizeColumnType(fc.Type)
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrInvalidColumnType, fc.Type)
		}
		colDefs = append(colDefs, fmt.Sprintf("    %s %s", QuoteIdent(fc.Name), colType))
		viewCols = append(viewCols, fc.Name)
	}
	viewCols = append(viewCols, "extra")

	var fixedClause string
	if len(colDefs) > 0 {
		fixedClause = strings.Join(colDefs, ",\n") + ",\n"
	}

	createTableSQL := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
    id        BIGSERIAL,
    device_id VARCHAR(64) NOT NULL,
    device_ts TIMESTAMPTZ NOT NULL,
    recv_ts   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    protocol  VARCHAR(32) NOT NULL,
    dedup_key VARCHAR(64) NOT NULL,
%s    extra     JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (id, device_ts),
    UNIQUE (dedup_key, device_ts)
)`, QuoteIdent(p.TableName), fixedClause)

	if _, err := tx.Exec(ctx, createTableSQL); err != nil {
		return nil, fmt.Errorf("create table %s: %w", p.TableName, err)
	}

	idxName := "idx_" + p.TableName + "_device_ts"
	var needIdx bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass(quote_ident($1)) IS NULL`, idxName).Scan(&needIdx); err != nil {
		return nil, fmt.Errorf("check index on %s: %w", p.TableName, err)
	}
	if needIdx {
		idxSQL := fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (device_id, device_ts DESC)`, QuoteIdent(idxName), QuoteIdent(p.TableName))
		if _, err := tx.Exec(ctx, idxSQL); err != nil {
			return nil, fmt.Errorf("create index on %s: %w", p.TableName, err)
		}
	}
	return viewCols, nil
}

// PromoteColumn promotes a candidate JSONB field to a strongly typed fixed column
// using SET LOCAL lock_timeout = '2s', refreshes the product view, and grants SELECT to readerUser.
// Must NEVER be called in the hot telemetry ingest path.
func PromoteColumn(ctx context.Context, pool *pgxpool.Pool, productID, colName, colType, unit, readerUser string, forceLocalPG bool) (*model.Product, error) {
	return PromoteColumnWithTimescale(ctx, pool, productID, colName, colType, unit, readerUser, forceLocalPG, nil)
}

// PromoteColumnWithTimescale behaves like PromoteColumn and keeps TimescaleDB hypertable compression,
// policies, and iot_reader grants intact when tsCfg is non-nil.
func PromoteColumnWithTimescale(ctx context.Context, pool *pgxpool.Pool, productID, colName, colType, unit, readerUser string, forceLocalPG bool, tsCfg *TimescaleConfig) (*model.Product, error) {
	p, _, err := promoteColumnWithTimescale(ctx, pool, productID, colName, colType, unit, readerUser, forceLocalPG, tsCfg)
	return p, err
}

func promoteColumnWithTimescale(ctx context.Context, pool *pgxpool.Pool, productID, colName, colType, unit, readerUser string, forceLocalPG bool, tsCfg *TimescaleConfig) (*model.Product, bool, error) {
	if pool == nil {
		return nil, false, errors.New("nil pgxpool")
	}
	colName = strings.TrimSpace(colName)
	if !ValidIdent(colName) || IsReservedColumn(colName) {
		return nil, false, fmt.Errorf("%w: %q", ErrInvalidIdentifier, colName)
	}
	canonicalType, ok := NormalizeColumnType(colType)
	if !ok {
		return nil, false, fmt.Errorf("%w: %q", ErrInvalidColumnType, colType)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '2s'`); err != nil {
		return nil, false, fmt.Errorf("set lock_timeout: %w", err)
	}

	row := tx.QueryRow(ctx, `SELECT `+productSelectCols+` FROM sys_products WHERE id = $1 FOR UPDATE`, strings.TrimSpace(productID))
	p, err := scanProduct(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, false, ErrNotFound
		}
		return nil, false, err
	}

	if !p.LocalPGEnabled && !forceLocalPG {
		return nil, false, fmt.Errorf("%w: enable local PostgreSQL storage for this product in Product Management before promoting columns", ErrLocalPGDisabled)
	}
	if !ValidIdent(p.TableName) || !ValidIdent(p.ViewName) {
		return nil, false, ErrInvalidIdentifier
	}

	if _, err := ensureTableAndIndexInTx(ctx, tx, p); err != nil {
		return nil, false, err
	}

	alreadyFixed := false
	for _, fc := range p.FixedColumns {
		if fc.Name == colName {
			alreadyFixed = true
			break
		}
	}

	if !alreadyFixed {
		// Nullable ADD COLUMN without DEFAULT is natively supported on TimescaleDB 2.18+ compressed hypertables.
		alterSQL := fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s`, QuoteIdent(p.TableName), QuoteIdent(colName), canonicalType)
		if _, err := tx.Exec(ctx, alterSQL); err != nil {
			return nil, false, wrapHypertableAddColumnError(p.TableName, colName, tsCfg != nil, err)
		}
		p.FixedColumns = append(p.FixedColumns, model.FixedColumn{
			Name: colName,
			Type: canonicalType,
			Unit: strings.TrimSpace(unit),
		})
	}

	var skippedTSL bool
	if tsCfg != nil {
		skippedTSL, err = ensureHypertableInTxWithTSL(ctx, tx, p.TableName, *tsCfg)
		if err != nil {
			return nil, false, err
		}
	}

	// Remove from candidate_fields if present, preserving unit if not explicitly provided
	filteredCands := make([]model.CandidateField, 0, len(p.CandidateFields))
	for _, cf := range p.CandidateFields {
		if cf.Name == colName {
			if unit == "" && cf.Unit != "" {
				unit = cf.Unit
			}
			continue
		}
		filteredCands = append(filteredCands, cf)
	}
	p.CandidateFields = filteredCands

	if strings.TrimSpace(unit) != "" {
		p.UnitDict[colName] = strings.TrimSpace(unit)
		for i := range p.FixedColumns {
			if p.FixedColumns[i].Name == colName && p.FixedColumns[i].Unit == "" {
				p.FixedColumns[i].Unit = strings.TrimSpace(unit)
			}
		}
	}

	viewCols := buildProductViewCols(p)

	if err := recreateViewInTx(ctx, tx, p.ViewName, p.TableName, viewCols); err != nil {
		return nil, skippedTSL, fmt.Errorf("refresh view %s: %w", p.ViewName, err)
	}

	if err := grantReaderInTx(ctx, tx, p.TableName, p.ViewName, readerUser); err != nil {
		return nil, skippedTSL, err
	}

	fixedJSON, _ := json.Marshal(p.FixedColumns)
	candJSON, _ := json.Marshal(p.CandidateFields)
	unitJSON, _ := json.Marshal(p.UnitDict)

	err = tx.QueryRow(ctx, `
		UPDATE sys_products
		SET fixed_columns = $2, candidate_fields = $3, unit_dict = $4, updated_at = NOW()
		WHERE id = $1
		RETURNING updated_at`,
		p.ID, fixedJSON, candJSON, unitJSON).Scan(&p.UpdatedAt)
	if err != nil {
		return nil, skippedTSL, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, skippedTSL, err
	}
	p.HasLocalTable = true
	return &p, skippedTSL, nil
}

func grantReaderInTx(ctx context.Context, tx pgx.Tx, tableName, viewName, readerUser string) error {
	readerUser = strings.TrimSpace(readerUser)
	if readerUser == "" || !ValidIdent(readerUser) {
		return nil
	}
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname = $1)`, readerUser).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return nil
	}
	quotedReader := QuoteIdent(readerUser)
	if _, err := tx.Exec(ctx, fmt.Sprintf(`GRANT SELECT ON %s TO %s`, QuoteIdent(tableName), quotedReader)); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`GRANT SELECT ON %s TO %s`, QuoteIdent(viewName), quotedReader)); err != nil {
		return err
	}
	return nil
}

func recreateViewInTx(ctx context.Context, tx pgx.Tx, viewName, tableName string, viewCols []string) error {
	quotedView := QuoteIdent(viewName)
	colsSQL := strings.Join(quoteIdentList(viewCols), ", ")
	quotedTable := QuoteIdent(tableName)

	if _, spErr := tx.Exec(ctx, `SAVEPOINT sp_replace_view`); spErr == nil {
		replaceSQL := fmt.Sprintf(`CREATE OR REPLACE VIEW %s AS SELECT %s FROM %s`, quotedView, colsSQL, quotedTable)
		if _, err := tx.Exec(ctx, replaceSQL); err == nil {
			_, _ = tx.Exec(ctx, `RELEASE SAVEPOINT sp_replace_view`)
			return nil
		}
		_, _ = tx.Exec(ctx, `ROLLBACK TO SAVEPOINT sp_replace_view`)
		_, _ = tx.Exec(ctx, `RELEASE SAVEPOINT sp_replace_view`)
	}

	if _, err := tx.Exec(ctx, fmt.Sprintf(`DROP VIEW IF EXISTS %s`, quotedView)); err != nil {
		return err
	}
	viewSQL := fmt.Sprintf(`CREATE VIEW %s AS SELECT %s FROM %s`, quotedView, colsSQL, quotedTable)
	_, err := tx.Exec(ctx, viewSQL)
	return err
}
