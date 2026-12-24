package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"iot-hub/internal/model"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNotFound          = errors.New("record not found")
	ErrAlreadyExists     = errors.New("record already exists")
	ErrClaimTokenInvalid = errors.New("claim token invalid")
	ErrClaimTokenUsed    = errors.New("claim token already claimed")
	ErrClaimTokenExpired = errors.New("claim token expired")
	ErrProtectedProduct  = errors.New("system fallback product cannot be deleted")
	ErrProductHasDevices = errors.New("product still has bound devices")
	ErrSinkInUse         = errors.New("sink is referenced by active or configured routes")
	ErrSinkHasBacklog    = errors.New("sink still has pending or failed outbox backlog")
)

// OrphanSinkSummary summarizes orphan sink lifecycle transitions after route deletion.
type OrphanSinkSummary struct {
	CleanedSinks  []string `json:"cleaned_sinks,omitempty"`
	DrainingSinks []string `json:"draining_sinks,omitempty"`
	ArchivedSinks []string `json:"archived_sinks,omitempty"`
}

// BatchDeleteFailure records a single item failure during a batch delete operation.
type BatchDeleteFailure struct {
	ID     string `json:"id"`
	Reason string `json:"reason"`
}

// BatchDeleteResult summarizes the outcome of a batch delete operation.
type BatchDeleteResult struct {
	Deleted       []string             `json:"deleted"`
	DeletedCount  int                  `json:"deleted_count"`
	Failed        []BatchDeleteFailure `json:"failed"`
	DeletedRoutes int64                `json:"deleted_routes,omitempty"`
	CleanedSinks  []string             `json:"cleaned_sinks,omitempty"`
	DrainingSinks []string             `json:"draining_sinks,omitempty"`
	ArchivedSinks []string             `json:"archived_sinks,omitempty"`
}

// ProductUpdate describes mutable fields for updating a product record.
type ProductUpdate struct {
	Name               string `json:"name"`
	DefaultCodec       string `json:"default_codec"`
	TableName          string `json:"table_name,omitempty"`
	Description        string `json:"description"`
	LocalPGEnabled     *bool  `json:"local_pg_enabled,omitempty"`
	BusinessAckEnabled *bool  `json:"business_ack_enabled,omitempty"`
}

// TelemetryQueryResult holds queried rows, column names, and product local-PG flags.
type TelemetryQueryResult struct {
	Columns        []string
	Items          []map[string]any
	LocalPGEnabled bool
	HasLocalTable  bool
}

// DeviceListFilter filters and paginates sys_devices queries without loading heavy shadow_reported JSONB.
type DeviceListFilter struct {
	ProductID string
	GroupID   string
	Status    string
	Protocol  string
	Query     string
	Page      int
	PageSize  int
}

// DeviceUpdate describes partial mutable fields for updating a device record.
type DeviceUpdate struct {
	Name       *string        `json:"name"`
	ProductID  *string        `json:"product_id"`
	GroupID    *string        `json:"group_id"`
	Protocol   *string        `json:"protocol"`
	ProductKey *string        `json:"product_key"`
	Status     *string        `json:"status"`
	Metadata   map[string]any `json:"metadata"`
}

func dedupNonEmptyIDs(ids []string) []string {
	out := make([]string, 0, len(ids))
	seen := make(map[string]bool, len(ids))
	for _, raw := range ids {
		id := strings.TrimSpace(raw)
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
	}
	return out
}

// KeyProvider encrypts and decrypts sensitive configuration/secrets stored in PostgreSQL.
type KeyProvider interface {
	Suite() string
	Encrypt(plaintext []byte) (string, error)
	Decrypt(encoded string) ([]byte, error)
}

// DeviceTouch represents a buffered online/last_seen update for a device.
type DeviceTouch struct {
	DeviceID   string
	LastSeenAt time.Time
}

// DeviceShadowUpdate represents a buffered reported-shadow update for a device.
type DeviceShadowUpdate struct {
	DeviceID  string
	Reported  map[string]any
	UpdatedAt time.Time
}

// Store provides PostgreSQL persistence for system metadata, outbox, audit logs, and read-only queries.
type Store struct {
	pool         *pgxpool.Pool
	kms          KeyProvider
	readerUser   string
	forceLocalPG bool

	tsMu     sync.RWMutex
	tsCfg    TimescaleConfig
	tsCfgErr error
	tsState  timescaleRuntime
}

// New creates a new PostgreSQL Store.
func New(pool *pgxpool.Pool, kms KeyProvider, readerUser string) *Store {
	return &Store{
		pool:       pool,
		kms:        kms,
		readerUser: strings.TrimSpace(readerUser),
		tsCfg:      DefaultTimescaleConfig(),
	}
}

// SetForceLocalPG enables legacy global local-PG override (deprecated IOT_STORAGE_MODE=legacy_pg_primary).
func (s *Store) SetForceLocalPG(force bool) {
	s.forceLocalPG = force
}

// ForceLocalPG reports whether the deprecated global local-PG override is active.
func (s *Store) ForceLocalPG() bool {
	return s.forceLocalPG
}

// ReaderUser returns the configured PostgreSQL read-only role name.
func (s *Store) ReaderUser() string {
	return s.readerUser
}

// EnsureProductTable lazily creates the product wide table, index, and view in PostgreSQL.
func (s *Store) EnsureProductTable(ctx context.Context, p model.Product) error {
	skippedTSL, err := createProductTableAndViewWithTimescale(ctx, s.pool, p, s.readerUser, s.activeTimescaleConfig())
	if err != nil {
		return err
	}
	s.recordTSLPoliciesSkipped(skippedTSL)
	return nil
}

// Pool exposes the underlying pgxpool for transactional sink operations.
func (s *Store) Pool() *pgxpool.Pool {
	return s.pool
}

// DecryptSecret decrypts an encrypted credential using the Store's configured KeyProvider.
func (s *Store) DecryptSecret(encoded string) (string, error) {
	if s == nil || s.kms == nil {
		return "", errors.New("kms provider is not configured")
	}
	if strings.TrimSpace(encoded) == "" {
		return "", nil
	}
	raw, err := s.kms.Decrypt(encoded)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// Ping verifies database connectivity.
func (s *Store) Ping(ctx context.Context) error {
	if s.pool == nil {
		return errors.New("nil pgxpool")
	}
	return s.pool.Ping(ctx)
}

// ---------- Products ----------

const productSelectCols = `id, name, default_codec, table_name, view_name, local_pg_enabled, business_ack_enabled, (to_regclass(quote_ident(table_name)) IS NOT NULL) AS has_local_table, COALESCE(properties, '[]'::jsonb), fixed_columns, candidate_fields, unit_dict, description, created_at, updated_at`

func (s *Store) ListProducts(ctx context.Context) ([]model.Product, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+productSelectCols+`
		FROM sys_products
		ORDER BY id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.Product
	for rows.Next() {
		p, err := scanProduct(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s *Store) GetProduct(ctx context.Context, id string) (*model.Product, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT `+productSelectCols+`
		FROM sys_products
		WHERE id = $1`, id)
	p, err := scanProduct(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &p, nil
}

// UpsertProduct creates or updates a product record. localPGEnabled defaults to false on creation
// and preserves the existing value on conflict update when nil. Physical wide tables are ONLY created
// when local_pg_enabled becomes true (never triggered merely by FixedColumns when disabled).
func (s *Store) UpsertProduct(ctx context.Context, p model.Product, localPGEnabled *bool) (*model.Product, []string, error) {
	ack := p.BusinessAckEnabled
	return s.UpsertProductWithFlags(ctx, p, localPGEnabled, &ack)
}

// UpsertProductWithFlags creates or updates a product record while atomically resolving optional
// localPGEnabled and businessAckEnabled flags inside the FOR UPDATE transaction.
func (s *Store) UpsertProductWithFlags(ctx context.Context, p model.Product, localPGEnabled *bool, businessAckEnabled *bool) (*model.Product, []string, error) {
	p.ID = strings.TrimSpace(p.ID)
	if p.ID == "" {
		var buf [4]byte
		if _, err := rand.Read(buf[:]); err != nil {
			return nil, nil, fmt.Errorf("generate product id: %w", err)
		}
		p.ID = "prod_" + hex.EncodeToString(buf[:])
	}
	if !ValidIdent(p.ID) {
		return nil, nil, fmt.Errorf("%w: product id %q", ErrInvalidIdentifier, p.ID)
	}
	p.TableName = strings.TrimSpace(p.TableName)
	p.ViewName = strings.TrimSpace(p.ViewName)
	if p.TableName == "" {
		p.TableName = p.ID
	}
	var err error
	p.TableName, p.ViewName, err = validateProductTableAndView(p.TableName, p.ViewName)
	if err != nil {
		return nil, nil, err
	}
	if p.DefaultCodec == "" {
		p.DefaultCodec = "mqtt_std"
	}
	if p.Name == "" {
		p.Name = p.ID
	}
	if p.UnitDict == nil {
		p.UnitDict = make(map[string]string)
	}
	for i := range p.FixedColumns {
		p.FixedColumns[i].Name = strings.TrimSpace(p.FixedColumns[i].Name)
		p.FixedColumns[i].SourceField = strings.TrimSpace(p.FixedColumns[i].SourceField)
		if !ValidIdent(p.FixedColumns[i].Name) || IsReservedColumn(p.FixedColumns[i].Name) {
			return nil, nil, fmt.Errorf("%w: column %q", ErrInvalidIdentifier, p.FixedColumns[i].Name)
		}
		normType, ok := NormalizeColumnType(p.FixedColumns[i].Type)
		if !ok {
			return nil, nil, fmt.Errorf("%w: %q", ErrInvalidColumnType, p.FixedColumns[i].Type)
		}
		p.FixedColumns[i].Type = normType
		if p.FixedColumns[i].Unit != "" {
			p.UnitDict[p.FixedColumns[i].Name] = p.FixedColumns[i].Unit
		}
	}

	normProps, err := normalizeProductProperties(p.Properties, p.UnitDict)
	if err != nil {
		return nil, nil, err
	}
	p.Properties = normProps

	if s.pool == nil {
		return nil, nil, errors.New("nil pgxpool")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	saved, syncWarnings, skippedTSL, err := s.upsertProductInTx(ctx, tx, p, normProps, localPGEnabled, businessAckEnabled)
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return nil, nil, fmt.Errorf("%w: product table_name or view_name already exists (%s)", ErrAlreadyExists, pgErr.ConstraintName)
		}
		return nil, nil, err
	}
	s.recordTSLPoliciesSkipped(skippedTSL)
	return saved, syncWarnings, nil
}

func (s *Store) upsertProductInTx(ctx context.Context, tx pgx.Tx, p model.Product, normProps []model.ProductProperty, localPGEnabled *bool, businessAckEnabled *bool) (*model.Product, []string, bool, error) {
	var existing *model.Product
	curRow := tx.QueryRow(ctx, `SELECT `+productSelectCols+` FROM sys_products WHERE id = $1 FOR UPDATE`, p.ID)
	if curProd, scanErr := scanProduct(curRow); scanErr == nil {
		existing = &curProd
	} else if !errors.Is(scanErr, pgx.ErrNoRows) {
		return nil, nil, false, scanErr
	}

	if existing == nil {
		p.LocalPGEnabled = localPGEnabled != nil && *localPGEnabled
		if businessAckEnabled != nil {
			p.BusinessAckEnabled = *businessAckEnabled
		}
	} else {
		p.TableName = existing.TableName
		p.ViewName = existing.ViewName
		p.FixedColumns = existing.FixedColumns
		p.CandidateFields = existing.CandidateFields
		if len(p.Properties) == 0 {
			p.Properties = existing.Properties
		}
		if len(p.UnitDict) == 0 {
			p.UnitDict = existing.UnitDict
		}
		if localPGEnabled != nil {
			p.LocalPGEnabled = *localPGEnabled
		} else {
			p.LocalPGEnabled = existing.LocalPGEnabled
		}
		if businessAckEnabled != nil {
			p.BusinessAckEnabled = *businessAckEnabled
		} else {
			p.BusinessAckEnabled = existing.BusinessAckEnabled
		}
	}

	if err := checkProductTableCollisionInTx(ctx, tx, p.ID, p.TableName, p.ViewName, existing == nil); err != nil {
		return nil, nil, false, err
	}

	var syncWarnings []string
	var skippedTSL bool
	if p.LocalPGEnabled && (existing == nil || !existing.LocalPGEnabled || !existing.HasLocalTable || len(normProps) > 0) {
		var err error
		syncWarnings, skippedTSL, err = syncAndEnsureLocalPGTableInTxWithTSL(ctx, tx, &p, s.readerUser, s.activeTimescaleConfig())
		if err != nil {
			return nil, nil, false, err
		}
	}

	if p.Properties == nil {
		p.Properties = []model.ProductProperty{}
	}
	if p.FixedColumns == nil {
		p.FixedColumns = []model.FixedColumn{}
	}
	if p.CandidateFields == nil {
		p.CandidateFields = []model.CandidateField{}
	}
	if p.UnitDict == nil {
		p.UnitDict = map[string]string{}
	}

	propJSON, _ := json.Marshal(p.Properties)
	fixedJSON, _ := json.Marshal(p.FixedColumns)
	candJSON, _ := json.Marshal(p.CandidateFields)
	unitJSON, _ := json.Marshal(p.UnitDict)

	row := tx.QueryRow(ctx, `
		INSERT INTO sys_products (id, name, default_codec, table_name, view_name, local_pg_enabled, business_ack_enabled, properties, fixed_columns, candidate_fields, unit_dict, description)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		ON CONFLICT (id) DO UPDATE SET
			name = EXCLUDED.name,
			default_codec = EXCLUDED.default_codec,
			local_pg_enabled = EXCLUDED.local_pg_enabled,
			business_ack_enabled = EXCLUDED.business_ack_enabled,
			properties = EXCLUDED.properties,
			fixed_columns = EXCLUDED.fixed_columns,
			candidate_fields = EXCLUDED.candidate_fields,
			unit_dict = EXCLUDED.unit_dict,
			description = EXCLUDED.description,
			updated_at = NOW()
		RETURNING `+productSelectCols,
		p.ID, p.Name, p.DefaultCodec, p.TableName, p.ViewName, p.LocalPGEnabled, p.BusinessAckEnabled, propJSON, fixedJSON, candJSON, unitJSON, p.Description)
	saved, err := scanProduct(row)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return nil, nil, false, fmt.Errorf("%w: product table_name or view_name already exists (%s)", ErrAlreadyExists, pgErr.ConstraintName)
		}
		return nil, nil, false, err
	}
	return &saved, syncWarnings, skippedTSL, nil
}

// UpdateProduct updates mutable metadata fields and optional local_pg_enabled on sys_products,
// syncs additive wide-table columns when enabling local PG (without ever dropping tables on disable),
// and synchronizes child devices' protocol to the product's default_codec within the same transaction.
func (s *Store) UpdateProduct(ctx context.Context, id string, upd ProductUpdate) (*model.Product, []string, bool, error) {
	id = strings.TrimSpace(id)
	name := strings.TrimSpace(upd.Name)
	defaultCodec := strings.TrimSpace(upd.DefaultCodec)
	description := strings.TrimSpace(upd.Description)
	if id == "" {
		return nil, nil, false, ErrNotFound
	}
	if name == "" {
		return nil, nil, false, errors.New("product name is required")
	}

	if s.pool == nil {
		return nil, nil, false, errors.New("nil pgxpool")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	saved, syncWarnings, prevLocalPG, skippedTSL, err := s.updateProductInTx(ctx, tx, tx, id, name, defaultCodec, description, upd)
	if err != nil {
		return nil, nil, prevLocalPG, err
	}

	if err := tx.Commit(ctx); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return nil, nil, prevLocalPG, fmt.Errorf("%w: product table_name or view_name already exists (%s)", ErrAlreadyExists, pgErr.ConstraintName)
		}
		return nil, nil, prevLocalPG, err
	}
	s.recordTSLPoliciesSkipped(skippedTSL)
	return saved, syncWarnings, prevLocalPG, nil
}

func (s *Store) updateProductInTx(ctx context.Context, db txDBExecer, pgxTx pgx.Tx, id, name, defaultCodec, description string, upd ProductUpdate) (*model.Product, []string, bool, bool, error) {
	curRow := db.QueryRow(ctx, `SELECT `+productSelectCols+` FROM sys_products WHERE id = $1 FOR UPDATE`, id)
	cur, err := scanProduct(curRow)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil, false, false, ErrNotFound
		}
		return nil, nil, false, false, err
	}

	prevLocalPG := cur.LocalPGEnabled
	if newTbl := strings.TrimSpace(upd.TableName); newTbl != "" && newTbl != cur.TableName {
		if cur.HasLocalTable {
			return nil, nil, prevLocalPG, false, fmt.Errorf("%w: physical wide table already exists; modifying table_name is not allowed", ErrInvalidIdentifier)
		}
		validTbl, validView, vErr := validateProductTableAndView(newTbl, "")
		if vErr != nil {
			return nil, nil, prevLocalPG, false, vErr
		}
		if cErr := checkProductTableCollisionInTx(ctx, db, cur.ID, validTbl, validView, true); cErr != nil {
			return nil, nil, prevLocalPG, false, cErr
		}
		cur.TableName = validTbl
		cur.ViewName = validView
	}

	nextLocalPG := prevLocalPG
	if upd.LocalPGEnabled != nil {
		nextLocalPG = *upd.LocalPGEnabled
	}
	cur.LocalPGEnabled = nextLocalPG

	if upd.BusinessAckEnabled != nil {
		cur.BusinessAckEnabled = *upd.BusinessAckEnabled
	}

	var syncWarnings []string
	var skippedTSL bool
	if nextLocalPG && (!prevLocalPG || !cur.HasLocalTable) {
		syncWarnings, skippedTSL, err = syncAndEnsureLocalPGTableInTxWithTSL(ctx, pgxTx, &cur, s.readerUser, s.activeTimescaleConfig())
		if err != nil {
			return nil, nil, prevLocalPG, false, err
		}
	}

	fixedJSON, _ := json.Marshal(cur.FixedColumns)
	candJSON, _ := json.Marshal(cur.CandidateFields)
	unitJSON, _ := json.Marshal(cur.UnitDict)

	row := db.QueryRow(ctx, `
		UPDATE sys_products
		SET name = $2,
		    default_codec = COALESCE(NULLIF($3, ''), default_codec),
		    description = $4,
		    table_name = $5,
		    view_name = $6,
		    local_pg_enabled = $7,
		    fixed_columns = $8,
		    candidate_fields = $9,
		    unit_dict = $10,
		    business_ack_enabled = $11,
		    updated_at = NOW()
		WHERE id = $1
		RETURNING `+productSelectCols,
		id, name, defaultCodec, description, cur.TableName, cur.ViewName, cur.LocalPGEnabled, fixedJSON, candJSON, unitJSON, cur.BusinessAckEnabled)
	saved, err := scanProduct(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil, prevLocalPG, false, ErrNotFound
		}
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return nil, nil, prevLocalPG, false, fmt.Errorf("%w: product table_name or view_name already exists (%s)", ErrAlreadyExists, pgErr.ConstraintName)
		}
		return nil, nil, prevLocalPG, false, err
	}

	if syncedCodec := strings.TrimSpace(saved.DefaultCodec); syncedCodec != "" {
		if _, err := db.Exec(ctx, `
			UPDATE sys_devices
			SET protocol = $2,
			    updated_at = NOW()
			WHERE product_id = $1 AND protocol IS DISTINCT FROM $2`,
			saved.ID, syncedCodec); err != nil {
			return nil, nil, prevLocalPG, false, err
		}
	}

	return &saved, syncWarnings, prevLocalPG, skippedTSL, nil
}

func validateProductTableAndView(tableName, viewName string) (string, string, error) {
	tableName = strings.TrimSpace(tableName)
	viewName = strings.TrimSpace(viewName)
	if strings.HasPrefix(tableName, "sys_") {
		return "", "", fmt.Errorf("%w: table_name %q cannot use reserved prefix sys_", ErrInvalidIdentifier, tableName)
	}
	if len(tableName) > 49 {
		return "", "", fmt.Errorf("%w: table_name %q exceeds 49 characters (idx_<table_name>_device_ts must fit PostgreSQL 63-byte identifier limit)", ErrInvalidIdentifier, tableName)
	}
	if viewName == "" {
		viewName = "v_" + tableName
	}
	if strings.HasPrefix(viewName, "sys_") {
		return "", "", fmt.Errorf("%w: view_name %q cannot use reserved prefix sys_", ErrInvalidIdentifier, viewName)
	}
	if tableName == viewName {
		return "", "", fmt.Errorf("%w: table_name and view_name cannot be identical (%q)", ErrInvalidIdentifier, tableName)
	}
	if !ValidIdent(tableName) || !ValidIdent(viewName) {
		return "", "", ErrInvalidIdentifier
	}
	return tableName, viewName, nil
}

func checkProductTableCollisionInTx(ctx context.Context, q rowExecer, productID, tableName, viewName string, checkRegclass bool) error {
	var conflictID string
	err := q.QueryRow(ctx, `
		SELECT id
		FROM sys_products
		WHERE id <> $1
		  AND (table_name = $2 OR view_name = $2 OR table_name = $3 OR view_name = $3)
		LIMIT 1`, productID, tableName, viewName).Scan(&conflictID)
	if err == nil {
		return fmt.Errorf("%w: table_name %q or view_name %q conflicts with product %q", ErrAlreadyExists, tableName, viewName, conflictID)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}

	if checkRegclass {
		var relExists bool
		if err := q.QueryRow(ctx, `SELECT to_regclass(quote_ident($1)) IS NOT NULL`, tableName).Scan(&relExists); err != nil {
			return err
		}
		if relExists {
			return fmt.Errorf("%w: table or view %q already exists in database", ErrAlreadyExists, tableName)
		}
		if viewName != "" && viewName != tableName {
			var viewExists bool
			if err := q.QueryRow(ctx, `SELECT to_regclass(quote_ident($1)) IS NOT NULL`, viewName).Scan(&viewExists); err != nil {
				return err
			}
			if viewExists {
				return fmt.Errorf("%w: table or view %q already exists in database", ErrAlreadyExists, viewName)
			}
		}
	}
	return nil
}

// DeleteProduct deletes an unbound non-protected product and its associated claim tokens and routes,
// without dropping any business wide table or view.
func (s *Store) DeleteProduct(ctx context.Context, id string) (int64, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return 0, ErrNotFound
	}
	if id == "device_telemetry" {
		return 0, fmt.Errorf("%w: built-in fallback product device_telemetry cannot be deleted", ErrProtectedProduct)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var existingID string
	err = tx.QueryRow(ctx, `SELECT id FROM sys_products WHERE id = $1 FOR UPDATE`, id).Scan(&existingID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, ErrNotFound
		}
		return 0, err
	}

	var devCount int64
	if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM sys_devices WHERE product_id = $1`, id).Scan(&devCount); err != nil {
		return 0, err
	}
	if devCount > 0 {
		return 0, fmt.Errorf("%w: product %s still has %d device(s); delete or migrate them first", ErrProductHasDevices, id, devCount)
	}

	if _, err := tx.Exec(ctx, `DELETE FROM sys_claim_tokens WHERE product_id = $1`, id); err != nil {
		return 0, err
	}
	routeTag, err := tx.Exec(ctx, `DELETE FROM sys_routes WHERE product_id = $1`, id)
	if err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM sys_products WHERE id = $1`, id); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return routeTag.RowsAffected(), nil
}

// BatchDeleteProducts deletes multiple products individually, recording per-item successes and failures.
func (s *Store) BatchDeleteProducts(ctx context.Context, ids []string) (*BatchDeleteResult, error) {
	res := &BatchDeleteResult{
		Deleted: []string{},
		Failed:  []BatchDeleteFailure{},
	}
	for _, id := range dedupNonEmptyIDs(ids) {
		routes, err := s.DeleteProduct(ctx, id)
		if err != nil {
			res.Failed = append(res.Failed, BatchDeleteFailure{
				ID:     id,
				Reason: err.Error(),
			})
			continue
		}
		res.Deleted = append(res.Deleted, id)
		res.DeletedCount++
		res.DeletedRoutes += routes
	}
	return res, nil
}

// UpdateProductProperties validates, deduplicates, and updates Thing Model properties on sys_products.
// When local_pg_enabled is false (and forceLocalPG is false), executes zero DDL.
// When local_pg_enabled is true (or forceLocalPG is true), additively creates missing lowercase wide-table columns
// and refreshes the read-only view without dropping or altering existing columns.
func (s *Store) UpdateProductProperties(ctx context.Context, productID string, props []model.ProductProperty) (*model.Product, []string, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	curRow := tx.QueryRow(ctx, `SELECT `+productSelectCols+` FROM sys_products WHERE id = $1 FOR UPDATE`, strings.TrimSpace(productID))
	cur, err := scanProduct(curRow)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil, ErrNotFound
		}
		return nil, nil, err
	}

	if cur.UnitDict == nil {
		cur.UnitDict = make(map[string]string)
	}
	normProps, err := normalizeProductProperties(props, cur.UnitDict)
	if err != nil {
		return nil, nil, err
	}
	cur.Properties = normProps

	var syncWarnings []string
	var skippedTSL bool
	if cur.LocalPGEnabled || s.forceLocalPG {
		syncWarnings, skippedTSL, err = syncAndEnsureLocalPGTableInTxWithTSL(ctx, tx, &cur, s.readerUser, s.activeTimescaleConfig())
		if err != nil {
			return nil, nil, err
		}
	}

	propJSON, _ := json.Marshal(cur.Properties)
	fixedJSON, _ := json.Marshal(cur.FixedColumns)
	candJSON, _ := json.Marshal(cur.CandidateFields)
	unitJSON, _ := json.Marshal(cur.UnitDict)

	row := tx.QueryRow(ctx, `
		UPDATE sys_products
		SET properties = $2,
		    fixed_columns = $3,
		    candidate_fields = $4,
		    unit_dict = $5,
		    updated_at = NOW()
		WHERE id = $1
		RETURNING `+productSelectCols,
		strings.TrimSpace(productID), propJSON, fixedJSON, candJSON, unitJSON)
	saved, err := scanProduct(row)
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, nil, err
	}
	s.recordTSLPoliciesSkipped(skippedTSL)
	return &saved, syncWarnings, nil
}

func normalizeProductProperties(props []model.ProductProperty, unitDict map[string]string) ([]model.ProductProperty, error) {
	out := make([]model.ProductProperty, 0, len(props))
	seen := make(map[string]bool, len(props))
	seenTargetCol := make(map[string]string, len(props))
	for _, prop := range props {
		ident := strings.TrimSpace(prop.Identifier)
		if !ValidPropertyIdent(ident) || IsReservedColumn(ident) {
			return nil, fmt.Errorf("%w: property identifier %q", ErrInvalidIdentifier, prop.Identifier)
		}
		if seen[ident] {
			continue
		}
		seen[ident] = true

		colName := strings.TrimSpace(prop.ColumnName)
		if colName != "" {
			if !ValidIdent(colName) || IsReservedColumn(colName) {
				return nil, fmt.Errorf("%w: property %q column_name %q", ErrInvalidIdentifier, ident, prop.ColumnName)
			}
		}

		targetCol := ""
		if colName != "" {
			targetCol = colName
		} else if ValidIdent(ident) && !IsReservedColumn(ident) {
			targetCol = ident
		}
		if targetCol != "" {
			if prevIdent, dup := seenTargetCol[targetCol]; dup {
				return nil, fmt.Errorf("duplicate property column_name %q mapped by both %q and %q", targetCol, prevIdent, ident)
			}
			seenTargetCol[targetCol] = ident
		}

		dt, ok := NormalizePropertyDataType(prop.DataType)
		if !ok {
			return nil, fmt.Errorf("invalid property data_type %q (allowed: decimal, int, string, bool)", prop.DataType)
		}
		name := strings.TrimSpace(prop.Name)
		if name == "" {
			name = ident
		}
		accessMode := strings.ToLower(strings.TrimSpace(prop.AccessMode))
		if accessMode != "r" && accessMode != "rw" {
			accessMode = "rw"
		}
		unit := strings.TrimSpace(prop.Unit)
		if unit != "" && unitDict != nil {
			unitDict[ident] = unit
			if colName != "" {
				unitDict[colName] = unit
			}
		}
		out = append(out, model.ProductProperty{
			Identifier:  ident,
			Name:        name,
			DataType:    dt,
			ColumnName:  colName,
			Unit:        unit,
			AccessMode:  accessMode,
			Description: strings.TrimSpace(prop.Description),
		})
	}
	return out, nil
}

func (s *Store) PromoteProductColumn(ctx context.Context, productID, colName, colType, unit string) (*model.Product, error) {
	p, skippedTSL, err := promoteColumnWithTimescale(ctx, s.pool, productID, colName, colType, unit, s.readerUser, s.forceLocalPG, s.activeTimescaleConfig())
	if err != nil {
		return nil, err
	}
	s.recordTSLPoliciesSkipped(skippedTSL)
	return p, nil
}

// MergeCandidateFields merges newly observed dynamic JSONB fields into sys_products.candidate_fields.
func (s *Store) MergeCandidateFields(ctx context.Context, productID string, observed []model.CandidateField) error {
	_, err := s.MergeCandidateFieldsChanged(ctx, productID, observed)
	return err
}

func promoteCandidateColumnType(existing, incoming string) (string, bool) {
	cur, curOK := NormalizeColumnType(existing)
	inc, incOK := NormalizeColumnType(incoming)
	if !incOK {
		inc = "TEXT"
	}
	if !curOK || cur == "" {
		return inc, true
	}
	if cur == inc {
		return cur, false
	}
	if cur == "TEXT" {
		return "TEXT", false
	}
	if inc == "TEXT" {
		return "TEXT", true
	}
	if cur == "BIGINT" && inc == "DOUBLE PRECISION" {
		return "DOUBLE PRECISION", true
	}
	if cur == "DOUBLE PRECISION" && inc == "BIGINT" {
		return "DOUBLE PRECISION", false
	}
	return "TEXT", true
}

// MergeCandidateFieldsChanged merges newly observed dynamic JSONB fields into sys_products.candidate_fields
// and reports whether any new candidate field or type promotion mutated candidate_fields.
func (s *Store) MergeCandidateFieldsChanged(ctx context.Context, productID string, incoming []model.CandidateField) (bool, error) {
	if len(incoming) == 0 {
		return false, nil
	}
	if s == nil || s.pool == nil {
		return false, errors.New("nil store pool")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var fixedRaw, candRaw []byte
	err = tx.QueryRow(ctx, `SELECT fixed_columns, candidate_fields FROM sys_products WHERE id = $1 FOR UPDATE`, productID).Scan(&fixedRaw, &candRaw)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, err
	}

	var fixed []model.FixedColumn
	var cands []model.CandidateField
	_ = json.Unmarshal(fixedRaw, &fixed)
	_ = json.Unmarshal(candRaw, &cands)

	fixedSet := make(map[string]bool, len(fixed))
	for _, f := range fixed {
		fixedSet[f.Name] = true
		if sf := strings.TrimSpace(f.SourceField); sf != "" {
			fixedSet[sf] = true
		}
	}
	candMap := make(map[string]int, len(cands))
	for i, c := range cands {
		candMap[c.Name] = i
	}

	changed := false
	for _, obs := range incoming {
		if !ValidIdent(obs.Name) || IsReservedColumn(obs.Name) || fixedSet[obs.Name] {
			continue
		}
		if idx, exists := candMap[obs.Name]; exists {
			promotedType, promoted := promoteCandidateColumnType(cands[idx].InferredType, obs.InferredType)
			if !promoted {
				continue
			}
			cands[idx].InferredType = promotedType
			if obs.SeenCount <= 0 {
				obs.SeenCount = 1
			}
			cands[idx].SeenCount += obs.SeenCount
			if obs.LastSeen.After(cands[idx].LastSeen) {
				cands[idx].LastSeen = obs.LastSeen
			}
			if obs.SampleValue != nil {
				cands[idx].SampleValue = obs.SampleValue
			}
			if cands[idx].Unit == "" && obs.Unit != "" {
				cands[idx].Unit = obs.Unit
			}
			changed = true
		} else if len(cands) < 200 {
			if obs.SeenCount <= 0 {
				obs.SeenCount = 1
			}
			now := time.Now().UTC()
			if obs.FirstSeen.IsZero() {
				obs.FirstSeen = now
			}
			if obs.LastSeen.IsZero() {
				obs.LastSeen = now
			}
			if normType, ok := NormalizeColumnType(obs.InferredType); ok {
				obs.InferredType = normType
			} else {
				obs.InferredType = "TEXT"
			}
			candMap[obs.Name] = len(cands)
			cands = append(cands, obs)
			changed = true
		}
	}

	if !changed {
		if err := tx.Commit(ctx); err != nil {
			return false, err
		}
		return false, nil
	}
	mergedJSON, _ := json.Marshal(cands)
	if _, err := tx.Exec(ctx, `UPDATE sys_products SET candidate_fields = $2, updated_at = NOW() WHERE id = $1`, productID, mergedJSON); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

func scanProduct(row pgx.Row) (model.Product, error) {
	var p model.Product
	var propRaw, fixedRaw, candRaw, unitRaw []byte
	err := row.Scan(
		&p.ID, &p.Name, &p.DefaultCodec, &p.TableName, &p.ViewName,
		&p.LocalPGEnabled, &p.BusinessAckEnabled, &p.HasLocalTable,
		&propRaw, &fixedRaw, &candRaw, &unitRaw, &p.Description, &p.CreatedAt, &p.UpdatedAt,
	)
	if err != nil {
		return p, err
	}
	_ = json.Unmarshal(propRaw, &p.Properties)
	_ = json.Unmarshal(fixedRaw, &p.FixedColumns)
	_ = json.Unmarshal(candRaw, &p.CandidateFields)
	_ = json.Unmarshal(unitRaw, &p.UnitDict)
	if p.Properties == nil {
		p.Properties = []model.ProductProperty{}
	}
	if p.FixedColumns == nil {
		p.FixedColumns = []model.FixedColumn{}
	}
	if p.CandidateFields == nil {
		p.CandidateFields = []model.CandidateField{}
	}
	if p.UnitDict == nil {
		p.UnitDict = map[string]string{}
	}
	return p, nil
}

// ---------- Devices ----------

// ListDevicesPaged returns paginated devices matching f (omitting heavy shadow_reported JSONB) and total count.
func (s *Store) ListDevicesPaged(ctx context.Context, f DeviceListFilter) ([]model.Device, int, error) {
	page := f.Page
	if page <= 0 {
		page = 1
	}
	pageSize := f.PageSize
	if pageSize <= 0 {
		pageSize = 50
	}
	if pageSize > 5000 {
		pageSize = 5000
	}

	var conds []string
	var args []any
	idx := 1

	if pid := strings.TrimSpace(f.ProductID); pid != "" {
		conds = append(conds, fmt.Sprintf("product_id = $%d", idx))
		args = append(args, pid)
		idx++
	}
	switch gid := strings.TrimSpace(f.GroupID); gid {
	case "":
	case "__ungrouped__":
		conds = append(conds, "(group_id IS NULL OR group_id = '')")
	default:
		conds = append(conds, fmt.Sprintf("group_id = $%d", idx))
		args = append(args, gid)
		idx++
	}
	if st := strings.TrimSpace(f.Status); st != "" {
		conds = append(conds, fmt.Sprintf("LOWER(status) = LOWER($%d)", idx))
		args = append(args, st)
		idx++
	}
	if proto := strings.TrimSpace(f.Protocol); proto != "" {
		conds = append(conds, fmt.Sprintf("LOWER(protocol) = LOWER($%d)", idx))
		args = append(args, proto)
		idx++
	}
	if q := strings.TrimSpace(f.Query); q != "" {
		esc := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(q)
		conds = append(conds, fmt.Sprintf("(id ILIKE $%d ESCAPE '\\' OR name ILIKE $%d ESCAPE '\\')", idx, idx))
		args = append(args, "%"+esc+"%")
		idx++
	}

	where := ""
	if len(conds) > 0 {
		where = "WHERE " + strings.Join(conds, " AND ")
	}

	var total int
	countSQL := fmt.Sprintf(`SELECT COUNT(*)::int FROM sys_devices %s`, where)
	if err := s.pool.QueryRow(ctx, countSQL, args...).Scan(&total); err != nil {
		return nil, 0, err
	}

	offset := (page - 1) * pageSize
	queryArgs := append(append([]any{}, args...), pageSize, offset)
	listSQL := fmt.Sprintf(`
		SELECT id, product_id, COALESCE(group_id, ''), name, protocol, secret_enc, prev_secret_enc, prev_secret_expires_at,
		       crypto_suite, status, online, auth_type, product_key, metadata,
		       '{}'::jsonb AS shadow_reported, shadow_updated_at,
		       activated_at, last_seen_at, created_at, updated_at
		FROM sys_devices
		%s
		ORDER BY created_at DESC, id ASC
		LIMIT $%d OFFSET $%d`, where, idx, idx+1)

	rows, err := s.pool.Query(ctx, listSQL, queryArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var out []model.Device
	for rows.Next() {
		d, err := scanDevice(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

// CountDevicesByProduct returns the device count per product_id.
func (s *Store) CountDevicesByProduct(ctx context.Context) (map[string]int, error) {
	rows, err := s.pool.Query(ctx, `SELECT product_id, COUNT(*)::int FROM sys_devices GROUP BY product_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]int)
	for rows.Next() {
		var pid string
		var cnt int
		if err := rows.Scan(&pid, &cnt); err != nil {
			return nil, err
		}
		out[pid] = cnt
	}
	return out, rows.Err()
}

// CountUngroupedDevices returns the count of devices with no assigned group.
func (s *Store) CountUngroupedDevices(ctx context.Context) (int, error) {
	var cnt int
	err := s.pool.QueryRow(ctx, `SELECT COUNT(*)::int FROM sys_devices WHERE group_id IS NULL OR group_id = ''`).Scan(&cnt)
	return cnt, err
}

// CountOnlineDevices returns the count of devices currently marked online in PostgreSQL.
func (s *Store) CountOnlineDevices(ctx context.Context) (int, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("nil store or pgxpool")
	}
	var cnt int
	err := s.pool.QueryRow(ctx, `SELECT COUNT(*) FROM sys_devices WHERE online = TRUE`).Scan(&cnt)
	return cnt, err
}

func (s *Store) ListDevices(ctx context.Context) ([]model.Device, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, product_id, COALESCE(group_id, ''), name, protocol, secret_enc, prev_secret_enc, prev_secret_expires_at,
		       crypto_suite, status, online, auth_type, product_key, metadata,
		       COALESCE(shadow_reported, '{}'::jsonb), shadow_updated_at,
		       activated_at, last_seen_at, created_at, updated_at
		FROM sys_devices
		ORDER BY created_at DESC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.Device
	for rows.Next() {
		d, err := scanDevice(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func (s *Store) GetDevice(ctx context.Context, id string) (*model.Device, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT id, product_id, COALESCE(group_id, ''), name, protocol, secret_enc, prev_secret_enc, prev_secret_expires_at,
		       crypto_suite, status, online, auth_type, product_key, metadata,
		       COALESCE(shadow_reported, '{}'::jsonb), shadow_updated_at,
		       activated_at, last_seen_at, created_at, updated_at
		FROM sys_devices
		WHERE id = $1`, id)
	d, err := scanDevice(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &d, nil
}

func (s *Store) UpsertDevice(ctx context.Context, d model.Device, plainSecret string) (*model.Device, error) {
	d.ID = strings.TrimSpace(d.ID)
	if d.ID == "" {
		return nil, errors.New("device id is required")
	}
	if d.ProductID == "" {
		d.ProductID = "device_telemetry"
	}
	if strings.TrimSpace(d.Protocol) == "" {
		var prodCodec string
		if err := s.pool.QueryRow(ctx, `SELECT default_codec FROM sys_products WHERE id = $1`, d.ProductID).Scan(&prodCodec); err == nil && strings.TrimSpace(prodCodec) != "" {
			d.Protocol = strings.TrimSpace(prodCodec)
		} else {
			d.Protocol = "mqtt_std"
		}
	}
	if d.Status == "" {
		d.Status = "provisioned"
	}
	if d.AuthType == "" {
		d.AuthType = "secret"
	}
	if d.CryptoSuite == "" && s.kms != nil {
		d.CryptoSuite = s.kms.Suite()
	}
	if plainSecret != "" {
		if s.kms == nil {
			return nil, errors.New("kms provider is not configured")
		}
		enc, err := s.kms.Encrypt([]byte(plainSecret))
		if err != nil {
			return nil, err
		}
		d.SecretEnc = enc
		d.CryptoSuite = s.kms.Suite()
	}
	if d.Metadata == nil {
		d.Metadata = map[string]any{}
	}
	metaJSON, _ := json.Marshal(d.Metadata)

	row := s.pool.QueryRow(ctx, `
		INSERT INTO sys_devices (id, product_id, group_id, name, protocol, secret_enc, crypto_suite, status, auth_type, product_key, metadata)
		VALUES ($1, $2, NULLIF($3, ''), $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (id) DO UPDATE SET
			product_id = EXCLUDED.product_id,
			group_id = EXCLUDED.group_id,
			name = COALESCE(NULLIF(EXCLUDED.name, ''), sys_devices.name),
			protocol = EXCLUDED.protocol,
			secret_enc = CASE WHEN EXCLUDED.secret_enc <> '' THEN EXCLUDED.secret_enc ELSE sys_devices.secret_enc END,
			crypto_suite = CASE WHEN EXCLUDED.secret_enc <> '' THEN EXCLUDED.crypto_suite ELSE sys_devices.crypto_suite END,
			status = EXCLUDED.status,
			auth_type = EXCLUDED.auth_type,
			product_key = COALESCE(NULLIF(EXCLUDED.product_key, ''), sys_devices.product_key),
			metadata = EXCLUDED.metadata,
			updated_at = NOW()
		RETURNING id, product_id, COALESCE(group_id, ''), name, protocol, secret_enc, prev_secret_enc, prev_secret_expires_at,
		          crypto_suite, status, online, auth_type, product_key, metadata,
		          COALESCE(shadow_reported, '{}'::jsonb), shadow_updated_at,
		          activated_at, last_seen_at, created_at, updated_at`,
		d.ID, d.ProductID, strings.TrimSpace(d.GroupID), d.Name, d.Protocol, d.SecretEnc, d.CryptoSuite, d.Status, d.AuthType, d.ProductKey, metaJSON)
	saved, err := scanDevice(row)
	if err != nil {
		return nil, err
	}
	return &saved, nil
}

// UpdateDevice partially updates mutable device attributes inside a row-locked transaction.
func (s *Store) UpdateDevice(ctx context.Context, id string, upd DeviceUpdate) (*model.Device, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, ErrNotFound
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	row := tx.QueryRow(ctx, `
		SELECT id, product_id, COALESCE(group_id, ''), name, protocol, secret_enc, prev_secret_enc, prev_secret_expires_at,
		       crypto_suite, status, online, auth_type, product_key, metadata,
		       COALESCE(shadow_reported, '{}'::jsonb), shadow_updated_at,
		       activated_at, last_seen_at, created_at, updated_at
		FROM sys_devices
		WHERE id = $1
		FOR UPDATE`, id)
	cur, err := scanDevice(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}

	if upd.Name != nil {
		cur.Name = strings.TrimSpace(*upd.Name)
	}
	if upd.ProductID != nil {
		pid := strings.TrimSpace(*upd.ProductID)
		if pid == "" {
			return nil, errors.New("product_id cannot be empty")
		}
		var prodCodec string
		err := tx.QueryRow(ctx, `SELECT default_codec FROM sys_products WHERE id = $1`, pid).Scan(&prodCodec)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, fmt.Errorf("product %q does not exist", pid)
			}
			return nil, err
		}
		cur.ProductID = pid
		if upd.Protocol == nil && strings.TrimSpace(prodCodec) != "" {
			cur.Protocol = strings.TrimSpace(prodCodec)
		}
	}
	if upd.GroupID != nil {
		gid := strings.TrimSpace(*upd.GroupID)
		if gid != "" {
			var exists bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM sys_device_groups WHERE id = $1)`, gid).Scan(&exists); err != nil {
				return nil, err
			}
			if !exists {
				return nil, fmt.Errorf("device group %q does not exist", gid)
			}
		}
		cur.GroupID = gid
	}
	if upd.Protocol != nil {
		proto := strings.TrimSpace(*upd.Protocol)
		if proto == "" {
			return nil, errors.New("protocol cannot be empty")
		}
		cur.Protocol = proto
	}
	if upd.ProductKey != nil {
		cur.ProductKey = strings.TrimSpace(*upd.ProductKey)
	}
	if upd.Status != nil && strings.TrimSpace(*upd.Status) != "" {
		st := strings.ToLower(strings.TrimSpace(*upd.Status))
		switch st {
		case "provisioned", "active", "disabled", "revoked":
		default:
			return nil, fmt.Errorf("invalid device status %q", st)
		}
		cur.Status = st
		if st == "disabled" || st == "revoked" {
			cur.Online = false
		}
	}
	if upd.Metadata != nil {
		cur.Metadata = upd.Metadata
	}
	if cur.Metadata == nil {
		cur.Metadata = map[string]any{}
	}
	metaJSON, err := json.Marshal(cur.Metadata)
	if err != nil {
		return nil, err
	}

	updRow := tx.QueryRow(ctx, `
		UPDATE sys_devices
		SET product_id = $2,
		    group_id = NULLIF($3, ''),
		    name = $4,
		    protocol = $5,
		    status = $6,
		    online = $7,
		    product_key = $8,
		    metadata = $9,
		    updated_at = NOW()
		WHERE id = $1
		RETURNING id, product_id, COALESCE(group_id, ''), name, protocol, secret_enc, prev_secret_enc, prev_secret_expires_at,
		          crypto_suite, status, online, auth_type, product_key, metadata,
		          COALESCE(shadow_reported, '{}'::jsonb), shadow_updated_at,
		          activated_at, last_seen_at, created_at, updated_at`,
		cur.ID, cur.ProductID, cur.GroupID, cur.Name, cur.Protocol, cur.Status, cur.Online, cur.ProductKey, metaJSON)
	saved, err := scanDevice(updRow)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &saved, nil
}

// BatchDeleteDevices deletes existing devices and their related claim tokens, routes, and outbox rows in a transaction.
func (s *Store) BatchDeleteDevices(ctx context.Context, ids []string) (*BatchDeleteResult, error) {
	clean := dedupNonEmptyIDs(ids)
	res := &BatchDeleteResult{
		Deleted: []string{},
		Failed:  []BatchDeleteFailure{},
	}
	if len(clean) == 0 {
		return res, nil
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `SELECT id FROM sys_devices WHERE id = ANY($1) FOR UPDATE`, clean)
	if err != nil {
		return nil, err
	}
	existsSet := make(map[string]bool, len(clean))
	for rows.Next() {
		var devID string
		if err := rows.Scan(&devID); err != nil {
			rows.Close()
			return nil, err
		}
		existsSet[devID] = true
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	toDelete := make([]string, 0, len(existsSet))
	for _, id := range clean {
		if !existsSet[id] {
			res.Failed = append(res.Failed, BatchDeleteFailure{
				ID:     id,
				Reason: "device not found",
			})
			continue
		}
		toDelete = append(toDelete, id)
	}

	if len(toDelete) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM sys_claim_tokens WHERE device_id = ANY($1)`, toDelete); err != nil {
			return nil, err
		}
		routeTag, err := tx.Exec(ctx, `DELETE FROM sys_routes WHERE device_id = ANY($1)`, toDelete)
		if err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM sys_outbox WHERE device_id = ANY($1)`, toDelete); err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM sys_devices WHERE id = ANY($1)`, toDelete); err != nil {
			return nil, err
		}
		res.DeletedRoutes = routeTag.RowsAffected()
		res.Deleted = toDelete
		res.DeletedCount = len(toDelete)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return res, nil
}

// DeleteDevice deletes a single device and returns the number of removed device-bound routes.
func (s *Store) DeleteDevice(ctx context.Context, id string) (int64, error) {
	res, err := s.BatchDeleteDevices(ctx, []string{id})
	if err != nil {
		return 0, err
	}
	if res.DeletedCount == 0 {
		return 0, ErrNotFound
	}
	return res.DeletedRoutes, nil
}

func (s *Store) UpdateDeviceStatus(ctx context.Context, id, status string) error {
	status = strings.ToLower(strings.TrimSpace(status))
	switch status {
	case "provisioned", "active", "disabled", "revoked":
	default:
		return fmt.Errorf("invalid device status %q", status)
	}
	setOffline := status == "disabled" || status == "revoked"
	tag, err := s.pool.Exec(ctx, `
		UPDATE sys_devices
		SET status = $2,
		    online = CASE WHEN $3 THEN FALSE ELSE online END,
		    updated_at = NOW()
		WHERE id = $1`, id, status, setOffline)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) UpdateDeviceSecrets(ctx context.Context, id, newSecretEnc, prevSecretEnc string, prevExpiresAt *time.Time, cryptoSuite string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE sys_devices
		SET secret_enc = $2,
		    prev_secret_enc = $3,
		    prev_secret_expires_at = $4,
		    crypto_suite = $5,
		    updated_at = NOW()
		WHERE id = $1`, id, newSecretEnc, prevSecretEnc, prevExpiresAt, cryptoSuite)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) FlushDeviceTouches(ctx context.Context, touches []DeviceTouch) error {
	if len(touches) == 0 {
		return nil
	}
	dedup := make(map[string]time.Time, len(touches))
	for _, t := range touches {
		if t.DeviceID == "" {
			continue
		}
		if prev, ok := dedup[t.DeviceID]; !ok || t.LastSeenAt.After(prev) {
			dedup[t.DeviceID] = t.LastSeenAt
		}
	}
	if len(dedup) == 0 {
		return nil
	}
	ids := make([]string, 0, len(dedup))
	timestamps := make([]time.Time, 0, len(dedup))
	for id, ts := range dedup {
		ids = append(ids, id)
		timestamps = append(timestamps, ts)
	}
	_, err := s.pool.Exec(ctx, `
		UPDATE sys_devices AS d
		SET online = TRUE,
		    last_seen_at = GREATEST(COALESCE(d.last_seen_at, v.ts), v.ts),
		    activated_at = COALESCE(d.activated_at, v.ts),
		    status = CASE WHEN d.status = 'provisioned' THEN 'active' ELSE d.status END,
		    updated_at = NOW()
		FROM UNNEST($1::varchar[], $2::timestamptz[]) AS v(id, ts)
		WHERE d.id = v.id AND d.status NOT IN ('disabled', 'revoked')`,
		ids, timestamps)
	return err
}

const flushDeviceShadowsSQL = `
		UPDATE sys_devices AS d
		SET shadow_reported = CASE
		        WHEN d.shadow_updated_at IS NULL OR v.ts >= d.shadow_updated_at
		            THEN COALESCE(d.shadow_reported, '{}'::jsonb) || v.reported::jsonb
		        ELSE v.reported::jsonb || COALESCE(d.shadow_reported, '{}'::jsonb)
		    END,
		    shadow_updated_at = GREATEST(COALESCE(d.shadow_updated_at, v.ts), v.ts),
		    updated_at = NOW()
		FROM UNNEST($1::varchar[], $2::text[], $3::timestamptz[]) AS v(id, reported, ts)
		WHERE d.id = v.id`

func (s *Store) FlushDeviceShadows(ctx context.Context, updates []DeviceShadowUpdate) error {
	if len(updates) == 0 {
		return nil
	}
	dedup := make(map[string]DeviceShadowUpdate, len(updates))
	for _, u := range updates {
		if u.DeviceID == "" {
			continue
		}
		ts := u.UpdatedAt
		if ts.IsZero() {
			ts = time.Now().UTC()
		}
		u.UpdatedAt = ts
		prev, ok := dedup[u.DeviceID]
		if !ok {
			merged := make(map[string]any, len(u.Reported))
			for k, v := range u.Reported {
				merged[k] = v
			}
			u.Reported = merged
			dedup[u.DeviceID] = u
			continue
		}
		if prev.Reported == nil {
			prev.Reported = make(map[string]any, len(u.Reported))
		}
		if !ts.Before(prev.UpdatedAt) {
			for k, v := range u.Reported {
				prev.Reported[k] = v
			}
			prev.UpdatedAt = ts
		} else {
			for k, v := range u.Reported {
				if _, exists := prev.Reported[k]; !exists {
					prev.Reported[k] = v
				}
			}
		}
		dedup[u.DeviceID] = prev
	}
	if len(dedup) == 0 {
		return nil
	}
	ids := make([]string, 0, len(dedup))
	payloads := make([]string, 0, len(dedup))
	timestamps := make([]time.Time, 0, len(dedup))
	for _, u := range dedup {
		rep := u.Reported
		if rep == nil {
			rep = map[string]any{}
		}
		raw, err := json.Marshal(rep)
		if err != nil {
			continue
		}
		ids = append(ids, u.DeviceID)
		payloads = append(payloads, string(raw))
		timestamps = append(timestamps, u.UpdatedAt)
	}
	if len(ids) == 0 {
		return nil
	}
	_, err := s.pool.Exec(ctx, flushDeviceShadowsSQL, ids, payloads, timestamps)
	return err
}

func (s *Store) MarkStaleDevicesOffline(ctx context.Context, cutoff time.Time) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE sys_devices
		SET online = FALSE, updated_at = NOW()
		WHERE online = TRUE AND (last_seen_at IS NULL OR last_seen_at < $1)`, cutoff)
	return err
}

func scanDevice(row pgx.Row) (model.Device, error) {
	var d model.Device
	var metaRaw, shadowRaw []byte
	err := row.Scan(
		&d.ID, &d.ProductID, &d.GroupID, &d.Name, &d.Protocol, &d.SecretEnc, &d.PrevSecretEnc, &d.PrevSecretExpiresAt,
		&d.CryptoSuite, &d.Status, &d.Online, &d.AuthType, &d.ProductKey, &metaRaw,
		&shadowRaw, &d.ShadowUpdatedAt,
		&d.ActivatedAt, &d.LastSeenAt, &d.CreatedAt, &d.UpdatedAt,
	)
	if err != nil {
		return d, err
	}
	_ = json.Unmarshal(metaRaw, &d.Metadata)
	if d.Metadata == nil {
		d.Metadata = map[string]any{}
	}
	if len(shadowRaw) > 0 {
		_ = json.Unmarshal(shadowRaw, &d.ShadowReported)
	}
	if d.ShadowReported == nil {
		d.ShadowReported = map[string]any{}
	}
	return d, nil
}

// ---------- Device Groups ----------

func (s *Store) ListDeviceGroups(ctx context.Context) ([]model.DeviceGroup, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT g.id, g.name, g.description, COUNT(d.id)::int AS device_count, g.created_at, g.updated_at
		FROM sys_device_groups g
		LEFT JOIN sys_devices d ON d.group_id = g.id
		GROUP BY g.id, g.name, g.description, g.created_at, g.updated_at
		ORDER BY g.name ASC, g.id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.DeviceGroup
	for rows.Next() {
		var g model.DeviceGroup
		if err := rows.Scan(&g.ID, &g.Name, &g.Description, &g.DeviceCount, &g.CreatedAt, &g.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

func (s *Store) UpsertDeviceGroup(ctx context.Context, g model.DeviceGroup) (*model.DeviceGroup, error) {
	g.ID = strings.TrimSpace(g.ID)
	if g.ID == "" {
		return nil, errors.New("group id is required")
	}
	if strings.TrimSpace(g.Name) == "" {
		g.Name = g.ID
	}
	var out model.DeviceGroup
	err := s.pool.QueryRow(ctx, `
		INSERT INTO sys_device_groups (id, name, description)
		VALUES ($1, $2, $3)
		ON CONFLICT (id) DO UPDATE SET
			name = EXCLUDED.name,
			description = EXCLUDED.description,
			updated_at = NOW()
		RETURNING id, name, description, created_at, updated_at`,
		g.ID, strings.TrimSpace(g.Name), g.Description).Scan(
		&out.ID, &out.Name, &out.Description, &out.CreatedAt, &out.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	_ = s.pool.QueryRow(ctx, `SELECT COUNT(*)::int FROM sys_devices WHERE group_id = $1`, out.ID).Scan(&out.DeviceCount)
	return &out, nil
}

func (s *Store) DeleteDeviceGroup(ctx context.Context, id string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM sys_device_groups WHERE id = $1`, strings.TrimSpace(id))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) UpdateDeviceGroup(ctx context.Context, deviceID, groupID string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE sys_devices
		SET group_id = NULLIF($2, ''), updated_at = NOW()
		WHERE id = $1`, strings.TrimSpace(deviceID), strings.TrimSpace(groupID))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) BatchUpdateDeviceGroup(ctx context.Context, deviceIDs []string, groupID string) (int64, error) {
	if len(deviceIDs) == 0 {
		return 0, nil
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE sys_devices
		SET group_id = NULLIF($2, ''), updated_at = NOW()
		WHERE id = ANY($1)`, deviceIDs, strings.TrimSpace(groupID))
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// ---------- Claim Tokens & Device Certs ----------

func (s *Store) CreateClaimToken(ctx context.Context, ct model.ClaimToken) error {
	if ct.Protocol == "" {
		ct.Protocol = "mqtt_std"
	}
	if ct.Status == "" {
		ct.Status = "unused"
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO sys_claim_tokens (token_hash, token_prefix, device_id, product_id, protocol, issue_cert, status, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		ct.TokenHash, ct.TokenPrefix, ct.DeviceID, ct.ProductID, ct.Protocol, ct.IssueCert, ct.Status, ct.ExpiresAt)
	return err
}

func (s *Store) ListClaimTokens(ctx context.Context, deviceID string) ([]model.ClaimToken, error) {
	query := `
		SELECT token_hash, token_prefix, device_id, product_id, protocol, issue_cert, status, expires_at, claimed_at, claimed_ip, created_at
		FROM sys_claim_tokens`
	var args []any
	if strings.TrimSpace(deviceID) != "" {
		query += ` WHERE device_id = $1`
		args = append(args, deviceID)
	}
	query += ` ORDER BY created_at DESC LIMIT 200`

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.ClaimToken
	for rows.Next() {
		var ct model.ClaimToken
		if err := rows.Scan(
			&ct.TokenHash, &ct.TokenPrefix, &ct.DeviceID, &ct.ProductID, &ct.Protocol,
			&ct.IssueCert, &ct.Status, &ct.ExpiresAt, &ct.ClaimedAt, &ct.ClaimedIP, &ct.CreatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, ct)
	}
	return out, rows.Err()
}

// RedeemClaimToken atomically claims a one-time token and activates/creates the device with newSecretEnc.
func (s *Store) RedeemClaimToken(ctx context.Context, tokenHash, remoteIP, newSecretEnc, cryptoSuite string) (*model.ClaimToken, *model.Device, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var ct model.ClaimToken
	err = tx.QueryRow(ctx, `
		UPDATE sys_claim_tokens
		SET status = 'claimed', claimed_at = NOW(), claimed_ip = $2
		WHERE token_hash = $1 AND status = 'unused' AND expires_at > NOW()
		RETURNING token_hash, token_prefix, device_id, product_id, protocol, issue_cert, status, expires_at, claimed_at, claimed_ip, created_at`,
		tokenHash, remoteIP).Scan(
		&ct.TokenHash, &ct.TokenPrefix, &ct.DeviceID, &ct.ProductID, &ct.Protocol,
		&ct.IssueCert, &ct.Status, &ct.ExpiresAt, &ct.ClaimedAt, &ct.ClaimedIP, &ct.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			var existingStatus string
			var exp time.Time
			chkErr := tx.QueryRow(ctx, `SELECT status, expires_at FROM sys_claim_tokens WHERE token_hash = $1`, tokenHash).Scan(&existingStatus, &exp)
			if chkErr != nil {
				return nil, nil, ErrClaimTokenInvalid
			}
			if existingStatus == "claimed" {
				return nil, nil, ErrClaimTokenUsed
			}
			if time.Now().After(exp) || existingStatus == "expired" {
				return nil, nil, ErrClaimTokenExpired
			}
			return nil, nil, ErrClaimTokenInvalid
		}
		return nil, nil, err
	}

	authType := "claim"
	if ct.IssueCert {
		authType = "cert"
	}

	row := tx.QueryRow(ctx, `
		INSERT INTO sys_devices (id, product_id, name, protocol, secret_enc, crypto_suite, status, auth_type, activated_at)
		VALUES ($1, $2, $1, $3, $4, $5, 'active', $6, NOW())
		ON CONFLICT (id) DO UPDATE SET
			product_id = EXCLUDED.product_id,
			protocol = EXCLUDED.protocol,
			secret_enc = EXCLUDED.secret_enc,
			crypto_suite = EXCLUDED.crypto_suite,
			status = 'active',
			auth_type = EXCLUDED.auth_type,
			activated_at = COALESCE(sys_devices.activated_at, NOW()),
			updated_at = NOW()
		RETURNING id, product_id, COALESCE(group_id, ''), name, protocol, secret_enc, prev_secret_enc, prev_secret_expires_at,
		          crypto_suite, status, online, auth_type, product_key, metadata,
		          COALESCE(shadow_reported, '{}'::jsonb), shadow_updated_at,
		          activated_at, last_seen_at, created_at, updated_at`,
		ct.DeviceID, ct.ProductID, ct.Protocol, newSecretEnc, cryptoSuite, authType)
	dev, err := scanDevice(row)
	if err != nil {
		return nil, nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, err
	}
	return &ct, &dev, nil
}

func (s *Store) SaveDeviceCert(ctx context.Context, cert model.DeviceCert) error {
	if cert.Status == "" {
		cert.Status = "active"
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO sys_device_certs (serial, device_id, subject, fingerprint_sha256, cert_pem, status, not_before, not_after)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		cert.Serial, cert.DeviceID, cert.Subject, cert.FingerprintSHA256, cert.CertPEM, cert.Status, cert.NotBefore, cert.NotAfter)
	return err
}

func (s *Store) ListDeviceCerts(ctx context.Context, deviceID string) ([]model.DeviceCert, error) {
	query := `
		SELECT serial, device_id, subject, fingerprint_sha256, cert_pem, status, not_before, not_after, revoked_at, created_at
		FROM sys_device_certs`
	var args []any
	if strings.TrimSpace(deviceID) != "" {
		query += ` WHERE device_id = $1`
		args = append(args, deviceID)
	}
	query += ` ORDER BY created_at DESC LIMIT 200`

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.DeviceCert
	for rows.Next() {
		var c model.DeviceCert
		if err := rows.Scan(&c.Serial, &c.DeviceID, &c.Subject, &c.FingerprintSHA256, &c.CertPEM, &c.Status, &c.NotBefore, &c.NotAfter, &c.RevokedAt, &c.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) RevokeDeviceCerts(ctx context.Context, deviceID string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE sys_device_certs
		SET status = 'revoked', revoked_at = NOW()
		WHERE device_id = $1 AND status = 'active'`, deviceID)
	return err
}

// ---------- Sinks ----------

const sinkSelectCols = `id, name, type, enabled, COALESCE(NULLIF(lifecycle_status, ''), 'active'), config_enc, max_backlog_count, max_backlog_bytes, ttl_seconds, overflow_policy, created_at, updated_at`

func normalizeSinkLifecycle(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "draining", "archived":
		return strings.ToLower(strings.TrimSpace(status))
	default:
		return "active"
	}
}

func (s *Store) prepareSinkForWrite(sk model.Sink) (model.Sink, error) {
	sk.ID = strings.TrimSpace(sk.ID)
	if sk.ID == "" {
		sk.ID = NewUUIDv4()
	}
	sk.Name = strings.TrimSpace(sk.Name)
	if sk.Name == "" {
		sk.Name = sk.ID
	}
	sk.Type = strings.TrimSpace(sk.Type)
	sk.LifecycleStatus = normalizeSinkLifecycle(sk.LifecycleStatus)
	if sk.MaxBacklogCount <= 0 {
		sk.MaxBacklogCount = 500000
	}
	if sk.MaxBacklogBytes <= 0 {
		sk.MaxBacklogBytes = 536870912
	}
	if sk.TTLSeconds <= 0 {
		sk.TTLSeconds = 259200
	}
	sk.OverflowPolicy = strings.TrimSpace(sk.OverflowPolicy)
	if sk.OverflowPolicy == "" {
		sk.OverflowPolicy = "dead_letter"
	}
	if sk.Config != nil {
		rawCfg, err := json.Marshal(sk.Config)
		if err != nil {
			return sk, err
		}
		if s.kms != nil {
			enc, err := s.kms.Encrypt(rawCfg)
			if err != nil {
				return sk, err
			}
			sk.ConfigEnc = enc
		} else {
			sk.ConfigEnc = string(rawCfg)
		}
	}
	return sk, nil
}

func (s *Store) ListSinks(ctx context.Context) ([]model.Sink, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+sinkSelectCols+`
		FROM sys_sinks
		ORDER BY id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.Sink
	for rows.Next() {
		sk, err := s.scanSink(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, sk)
	}
	return out, rows.Err()
}

func (s *Store) GetSink(ctx context.Context, id string) (*model.Sink, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT `+sinkSelectCols+`
		FROM sys_sinks
		WHERE id = $1`, strings.TrimSpace(id))
	sk, err := s.scanSink(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &sk, nil
}

// NewUUIDv4 generates a standard RFC 4122 random UUID v4 string.
func NewUUIDv4() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		now := time.Now().UnixNano()
		for i := range b {
			b[i] = byte(now >> ((i % 8) * 8))
		}
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func (s *Store) UpsertSink(ctx context.Context, sk model.Sink) (*model.Sink, error) {
	var err error
	sk, err = s.prepareSinkForWrite(sk)
	if err != nil {
		return nil, err
	}
	return s.upsertSinkExec(ctx, s.pool, sk)
}

// CreateSinkIfNotExists inserts a new sink and returns ErrAlreadyExists if a sink with the same ID already exists.
func (s *Store) CreateSinkIfNotExists(ctx context.Context, sk model.Sink) (*model.Sink, error) {
	var err error
	sk, err = s.prepareSinkForWrite(sk)
	if err != nil {
		return nil, err
	}
	row := s.pool.QueryRow(ctx, `
		INSERT INTO sys_sinks (id, name, type, enabled, lifecycle_status, config_enc, max_backlog_count, max_backlog_bytes, ttl_seconds, overflow_policy)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (id) DO NOTHING
		RETURNING `+sinkSelectCols,
		sk.ID, sk.Name, sk.Type, sk.Enabled, sk.LifecycleStatus, sk.ConfigEnc, sk.MaxBacklogCount, sk.MaxBacklogBytes, sk.TTLSeconds, sk.OverflowPolicy)
	saved, err := s.scanSink(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrAlreadyExists
		}
		return nil, err
	}
	return &saved, nil
}

type rowExecer interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type txDBExecer interface {
	rowExecer
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func (s *Store) upsertSinkExec(ctx context.Context, q rowExecer, sk model.Sink) (*model.Sink, error) {
	row := q.QueryRow(ctx, `
		INSERT INTO sys_sinks (id, name, type, enabled, lifecycle_status, config_enc, max_backlog_count, max_backlog_bytes, ttl_seconds, overflow_policy)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (id) DO UPDATE SET
			name = EXCLUDED.name,
			type = EXCLUDED.type,
			enabled = EXCLUDED.enabled,
			lifecycle_status = EXCLUDED.lifecycle_status,
			config_enc = CASE WHEN EXCLUDED.config_enc <> '' THEN EXCLUDED.config_enc ELSE sys_sinks.config_enc END,
			max_backlog_count = EXCLUDED.max_backlog_count,
			max_backlog_bytes = EXCLUDED.max_backlog_bytes,
			ttl_seconds = EXCLUDED.ttl_seconds,
			overflow_policy = EXCLUDED.overflow_policy,
			updated_at = NOW()
		RETURNING `+sinkSelectCols,
		sk.ID, sk.Name, sk.Type, sk.Enabled, sk.LifecycleStatus, sk.ConfigEnc, sk.MaxBacklogCount, sk.MaxBacklogBytes, sk.TTLSeconds, sk.OverflowPolicy)
	saved, err := s.scanSink(row)
	if err != nil {
		return nil, err
	}
	return &saved, nil
}

func (s *Store) DeleteSink(ctx context.Context, id string) error {
	return s.DeleteSinkGuarded(ctx, id, false)
}

const sinkOutboxDeleteChunk = 5000

type outboxExecer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func deleteSinkOutboxInChunks(ctx context.Context, execer outboxExecer, sinkID string, deliveredOnly bool) error {
	statusClause := ""
	if deliveredOnly {
		statusClause = " AND status = 'delivered'"
	}
	q := fmt.Sprintf(`
		DELETE FROM sys_outbox
		WHERE id IN (
			SELECT id FROM sys_outbox
			WHERE sink_id = $1%s
			LIMIT $2
		)`, statusClause)
	for {
		tag, err := execer.Exec(ctx, q, sinkID, sinkOutboxDeleteChunk)
		if err != nil {
			return err
		}
		if tag.RowsAffected() < sinkOutboxDeleteChunk {
			return nil
		}
	}
}

// DeleteSinkGuarded deletes a sink only when no routes reference it and (unless force==true)
// no pending/processing/retrying/dead_letter outbox rows remain.
func (s *Store) DeleteSinkGuarded(ctx context.Context, id string, force bool) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return ErrNotFound
	}
	if s == nil || s.pool == nil {
		return errors.New("nil pgxpool")
	}

	// Pre-check guard conditions and batch-delete delivered outbox rows outside the final
	// transaction in chunks of 5000 so millions of delivered rows never lock sys_outbox in one TX.
	var preExists string
	if err := s.pool.QueryRow(ctx, `SELECT id FROM sys_sinks WHERE id = $1`, id).Scan(&preExists); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	var preRouteCnt int64
	if err := s.pool.QueryRow(ctx, `SELECT COUNT(*) FROM sys_routes WHERE sink_id = $1`, id).Scan(&preRouteCnt); err != nil {
		return err
	}
	if preRouteCnt > 0 {
		return fmt.Errorf("%w: sink %s is still referenced by %d rule(s)", ErrSinkInUse, id, preRouteCnt)
	}
	if !force {
		var preBacklogCnt int64
		if err := s.pool.QueryRow(ctx, `
			SELECT COUNT(*) FROM sys_outbox
			WHERE sink_id = $1 AND status IN ('pending', 'processing', 'retrying', 'dead_letter')`, id).Scan(&preBacklogCnt); err != nil {
			return err
		}
		if preBacklogCnt > 0 {
			return fmt.Errorf("%w: sink %s still has %d pending or failed outbox message(s)", ErrSinkHasBacklog, id, preBacklogCnt)
		}
	}
	if err := deleteSinkOutboxInChunks(ctx, s.pool, id, true); err != nil {
		return err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var existsID string
	if err := tx.QueryRow(ctx, `SELECT id FROM sys_sinks WHERE id = $1 FOR UPDATE`, id).Scan(&existsID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}

	var routeCnt int64
	if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM sys_routes WHERE sink_id = $1`, id).Scan(&routeCnt); err != nil {
		return err
	}
	if routeCnt > 0 {
		return fmt.Errorf("%w: sink %s is still referenced by %d rule(s)", ErrSinkInUse, id, routeCnt)
	}

	if !force {
		var backlogCnt int64
		if err := tx.QueryRow(ctx, `
			SELECT COUNT(*) FROM sys_outbox
			WHERE sink_id = $1 AND status IN ('pending', 'processing', 'retrying', 'dead_letter')`, id).Scan(&backlogCnt); err != nil {
			return err
		}
		if backlogCnt > 0 {
			return fmt.Errorf("%w: sink %s still has %d pending or failed outbox message(s)", ErrSinkHasBacklog, id, backlogCnt)
		}
	}

	if err := deleteSinkOutboxInChunks(ctx, tx, id, !force); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM sys_sinks WHERE id = $1`, id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Store) ToggleSinkEnabled(ctx context.Context, id string, enabled bool) error {
	tag, err := s.pool.Exec(ctx, `UPDATE sys_sinks SET enabled = $2, updated_at = NOW() WHERE id = $1`, strings.TrimSpace(id), enabled)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) scanSink(row pgx.Row) (model.Sink, error) {
	var sk model.Sink
	err := row.Scan(
		&sk.ID, &sk.Name, &sk.Type, &sk.Enabled, &sk.LifecycleStatus, &sk.ConfigEnc,
		&sk.MaxBacklogCount, &sk.MaxBacklogBytes, &sk.TTLSeconds, &sk.OverflowPolicy,
		&sk.CreatedAt, &sk.UpdatedAt,
	)
	if err != nil {
		return sk, err
	}
	sk.LifecycleStatus = normalizeSinkLifecycle(sk.LifecycleStatus)
	sk.Config = map[string]any{}
	if sk.ConfigEnc != "" {
		trimmed := strings.TrimSpace(sk.ConfigEnc)
		var raw []byte
		if s.kms != nil {
			dec, decErr := s.kms.Decrypt(sk.ConfigEnc)
			if decErr == nil {
				raw = dec
			} else if strings.HasPrefix(trimmed, "{") {
				slog.Warn("decrypt sink config failed; falling back to legacy plaintext JSON", "sink_id", sk.ID, "err", decErr)
				raw = []byte(trimmed)
			} else {
				slog.Error("decrypt sink config failed", "sink_id", sk.ID, "err", decErr)
				return sk, fmt.Errorf("decrypt config for sink %s: %w", sk.ID, decErr)
			}
		} else if strings.HasPrefix(trimmed, "{") {
			raw = []byte(trimmed)
		}
		if len(raw) > 0 {
			if uErr := json.Unmarshal(raw, &sk.Config); uErr != nil {
				slog.Warn("unmarshal sink config failed", "sink_id", sk.ID, "err", uErr)
			}
		}
	}
	return sk, nil
}

// ---------- Routes ----------

func (s *Store) ListRoutes(ctx context.Context) ([]model.Route, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, name, product_id, COALESCE(group_id, ''), device_id, protocol, sink_id, enabled, priority, created_at, updated_at
		FROM sys_routes
		ORDER BY priority ASC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.Route
	for rows.Next() {
		var r model.Route
		if err := rows.Scan(&r.ID, &r.Name, &r.ProductID, &r.GroupID, &r.DeviceID, &r.Protocol, &r.SinkID, &r.Enabled, &r.Priority, &r.CreatedAt, &r.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// GetRoute looks up a single route rule by ID.
func (s *Store) GetRoute(ctx context.Context, id string) (*model.Route, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, ErrNotFound
	}
	var r model.Route
	err := s.pool.QueryRow(ctx, `
		SELECT id, name, product_id, COALESCE(group_id, ''), device_id, protocol, sink_id, enabled, priority, created_at, updated_at
		FROM sys_routes
		WHERE id = $1`, id).Scan(
		&r.ID, &r.Name, &r.ProductID, &r.GroupID, &r.DeviceID, &r.Protocol, &r.SinkID, &r.Enabled, &r.Priority, &r.CreatedAt, &r.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &r, nil
}

func (s *Store) UpsertRoute(ctx context.Context, r model.Route) (*model.Route, error) {
	return s.upsertRouteExec(ctx, s.pool, r)
}

// UpdateRouteWithOrphanProtection updates (or inserts) a route rule in a single transaction
// and reconciles the previous sink if the route's sink_id changed.
func (s *Store) UpdateRouteWithOrphanProtection(ctx context.Context, r model.Route) (*model.Route, *OrphanSinkSummary, error) {
	if s == nil || s.pool == nil {
		return nil, nil, errors.New("nil store or pgxpool")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	saved, summary, err := s.updateRouteWithOrphanProtectionInTx(ctx, tx, r)
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, nil, err
	}
	return saved, summary, nil
}

func (s *Store) updateRouteWithOrphanProtectionInTx(ctx context.Context, tx txDBExecer, r model.Route) (*model.Route, *OrphanSinkSummary, error) {
	var prevSinkID string
	if err := tx.QueryRow(ctx, `SELECT sink_id FROM sys_routes WHERE id = $1 FOR UPDATE`, strings.TrimSpace(r.ID)).Scan(&prevSinkID); err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			return nil, nil, err
		}
	}

	saved, err := s.upsertRouteExec(ctx, tx, r)
	if err != nil {
		return nil, nil, err
	}

	summary := &OrphanSinkSummary{}
	if prevSinkID != "" && prevSinkID != saved.SinkID {
		summary, err = reconcileOrphanSinksInTx(ctx, tx, []string{prevSinkID})
		if err != nil {
			return nil, nil, err
		}
	}
	return saved, summary, nil
}

func (s *Store) upsertRouteExec(ctx context.Context, q rowExecer, r model.Route) (*model.Route, error) {
	r.ID = strings.TrimSpace(r.ID)
	if r.ID == "" {
		return nil, errors.New("route id is required")
	}
	r.Name = strings.TrimSpace(r.Name)
	if r.Name == "" {
		r.Name = r.ID
	}
	if r.Priority == 0 {
		r.Priority = 100
	}
	var out model.Route
	err := q.QueryRow(ctx, `
		INSERT INTO sys_routes (id, name, product_id, group_id, device_id, protocol, sink_id, enabled, priority)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (id) DO UPDATE SET
			name = EXCLUDED.name,
			product_id = EXCLUDED.product_id,
			group_id = EXCLUDED.group_id,
			device_id = EXCLUDED.device_id,
			protocol = EXCLUDED.protocol,
			sink_id = EXCLUDED.sink_id,
			enabled = EXCLUDED.enabled,
			priority = EXCLUDED.priority,
			updated_at = NOW()
		RETURNING id, name, product_id, COALESCE(group_id, ''), device_id, protocol, sink_id, enabled, priority, created_at, updated_at`,
		r.ID, r.Name, r.ProductID, strings.TrimSpace(r.GroupID), r.DeviceID, r.Protocol, r.SinkID, r.Enabled, r.Priority).Scan(
		&out.ID, &out.Name, &out.ProductID, &out.GroupID, &out.DeviceID, &out.Protocol, &out.SinkID, &out.Enabled, &out.Priority, &out.CreatedAt, &out.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// SaveForwardingRuleInTx atomically creates or updates a sink (when sk != nil) and upserts the route rule
// in a single PostgreSQL transaction, ensuring no orphaned sink or half-saved forwarding rule is left behind.
func (s *Store) SaveForwardingRuleInTx(ctx context.Context, sk *model.Sink, createNewSink bool, r model.Route) (*model.Sink, *model.Route, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var savedSink *model.Sink
	if sk != nil {
		prep, prepErr := s.prepareSinkForWrite(*sk)
		if prepErr != nil {
			return nil, nil, prepErr
		}
		if createNewSink {
			row := tx.QueryRow(ctx, `
				INSERT INTO sys_sinks (id, name, type, enabled, lifecycle_status, config_enc, max_backlog_count, max_backlog_bytes, ttl_seconds, overflow_policy)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
				ON CONFLICT (id) DO NOTHING
				RETURNING `+sinkSelectCols,
				prep.ID, prep.Name, prep.Type, prep.Enabled, prep.LifecycleStatus, prep.ConfigEnc, prep.MaxBacklogCount, prep.MaxBacklogBytes, prep.TTLSeconds, prep.OverflowPolicy)
			inserted, scanErr := s.scanSink(row)
			if scanErr != nil {
				if errors.Is(scanErr, pgx.ErrNoRows) {
					return nil, nil, ErrAlreadyExists
				}
				return nil, nil, scanErr
			}
			savedSink = &inserted
		} else {
			var curID string
			if err := tx.QueryRow(ctx, `SELECT id FROM sys_sinks WHERE id = $1 FOR UPDATE`, prep.ID).Scan(&curID); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return nil, nil, ErrNotFound
				}
				return nil, nil, err
			}
			updated, upErr := s.upsertSinkExec(ctx, tx, prep)
			if upErr != nil {
				return nil, nil, upErr
			}
			savedSink = updated
		}
		r.SinkID = savedSink.ID
	} else {
		r.SinkID = strings.TrimSpace(r.SinkID)
		row := tx.QueryRow(ctx, `SELECT `+sinkSelectCols+` FROM sys_sinks WHERE id = $1 FOR UPDATE`, r.SinkID)
		cur, scanErr := s.scanSink(row)
		if scanErr != nil {
			if errors.Is(scanErr, pgx.ErrNoRows) {
				return nil, nil, fmt.Errorf("%w: target sink %s", ErrNotFound, r.SinkID)
			}
			return nil, nil, scanErr
		}
		if cur.LifecycleStatus == "draining" && r.Enabled {
			updRow := tx.QueryRow(ctx, `
				UPDATE sys_sinks SET lifecycle_status = 'active', updated_at = NOW()
				WHERE id = $1
				RETURNING `+sinkSelectCols, cur.ID)
			if reactivated, rErr := s.scanSink(updRow); rErr == nil {
				cur = reactivated
			}
		}
		savedSink = &cur
	}

	var prevSinkID string
	_ = tx.QueryRow(ctx, `SELECT sink_id FROM sys_routes WHERE id = $1 FOR UPDATE`, strings.TrimSpace(r.ID)).Scan(&prevSinkID)

	savedRoute, err := s.upsertRouteExec(ctx, tx, r)
	if err != nil {
		return nil, nil, err
	}

	if prevSinkID != "" && prevSinkID != savedRoute.SinkID {
		if _, err := reconcileOrphanSinksInTx(ctx, tx, []string{prevSinkID}); err != nil {
			return nil, nil, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, err
	}
	return savedSink, savedRoute, nil
}

func checkSinkOutboxBacklogInTx(ctx context.Context, tx txDBExecer, sinkID string) (hasActive bool, hasDeadLetter bool, err error) {
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1
			FROM sys_outbox
			WHERE sink_id = $1 AND status IN ('pending', 'processing', 'retrying')
		)`, sinkID).Scan(&hasActive); err != nil {
		return false, false, err
	}
	if hasActive {
		return true, false, nil
	}
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1
			FROM sys_outbox
			WHERE sink_id = $1 AND status = 'dead_letter'
		)`, sinkID).Scan(&hasDeadLetter); err != nil {
		return false, false, err
	}
	return false, hasDeadLetter, nil
}

func reconcileOrphanSinksInTx(ctx context.Context, tx txDBExecer, sinkIDs []string) (*OrphanSinkSummary, error) {
	summary := &OrphanSinkSummary{}
	for _, sid := range dedupNonEmptyIDs(sinkIDs) {
		var curStatus string
		if err := tx.QueryRow(ctx, `SELECT COALESCE(NULLIF(lifecycle_status, ''), 'active') FROM sys_sinks WHERE id = $1 FOR UPDATE`, sid).Scan(&curStatus); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			return nil, err
		}

		var routeCnt int64
		if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM sys_routes WHERE sink_id = $1`, sid).Scan(&routeCnt); err != nil {
			return nil, err
		}
		if routeCnt > 0 {
			continue
		}

		hasActive, hasDeadLetter, err := checkSinkOutboxBacklogInTx(ctx, tx, sid)
		if err != nil {
			return nil, err
		}

		switch {
		case !hasActive && !hasDeadLetter:
			if err := deleteSinkOutboxInChunks(ctx, tx, sid, true); err != nil {
				return nil, err
			}
			if _, err := tx.Exec(ctx, `DELETE FROM sys_sinks WHERE id = $1`, sid); err != nil {
				return nil, err
			}
			summary.CleanedSinks = append(summary.CleanedSinks, sid)
		case hasActive:
			if _, err := tx.Exec(ctx, `
				UPDATE sys_sinks
				SET lifecycle_status = 'draining', updated_at = NOW()
				WHERE id = $1`, sid); err != nil {
				return nil, err
			}
			summary.DrainingSinks = append(summary.DrainingSinks, sid)
		default:
			if _, err := tx.Exec(ctx, `
				UPDATE sys_sinks
				SET lifecycle_status = 'archived', enabled = FALSE, updated_at = NOW()
				WHERE id = $1`, sid); err != nil {
				return nil, err
			}
			summary.ArchivedSinks = append(summary.ArchivedSinks, sid)
		}
	}
	return summary, nil
}

// FinalizeDrainingSinkIfEmpty checks a draining sink with no remaining routes and either
// deletes it (when empty), archives it (when only dead_letter rows remain), or keeps it draining.
func (s *Store) FinalizeDrainingSinkIfEmpty(ctx context.Context, sinkID string) (string, error) {
	sinkID = strings.TrimSpace(sinkID)
	if sinkID == "" {
		return "", nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	needCommit, result, err := finalizeDrainingSinkIfEmptyInTx(ctx, tx, sinkID)
	if err != nil {
		return "", err
	}
	if !needCommit {
		return "", nil
	}
	if err := tx.Commit(ctx); err != nil {
		return "", err
	}
	return result, nil
}

func finalizeDrainingSinkIfEmptyInTx(ctx context.Context, tx txDBExecer, sinkID string) (bool, string, error) {
	var curStatus string
	if err := tx.QueryRow(ctx, `SELECT COALESCE(NULLIF(lifecycle_status, ''), 'active') FROM sys_sinks WHERE id = $1 FOR UPDATE`, sinkID).Scan(&curStatus); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, "", nil
		}
		return false, "", err
	}
	if curStatus != "draining" {
		return false, "", nil
	}

	var routeCnt int64
	if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM sys_routes WHERE sink_id = $1`, sinkID).Scan(&routeCnt); err != nil {
		return false, "", err
	}
	if routeCnt > 0 {
		if _, err := tx.Exec(ctx, `UPDATE sys_sinks SET lifecycle_status = 'active', updated_at = NOW() WHERE id = $1`, sinkID); err != nil {
			return false, "", err
		}
		return true, "", nil
	}

	hasActive, hasDeadLetter, err := checkSinkOutboxBacklogInTx(ctx, tx, sinkID)
	if err != nil {
		return false, "", err
	}
	if hasActive {
		return false, "", nil
	}

	var result string
	if hasDeadLetter {
		if _, err := tx.Exec(ctx, `
			UPDATE sys_sinks
			SET lifecycle_status = 'archived', enabled = FALSE, updated_at = NOW()
			WHERE id = $1`, sinkID); err != nil {
			return false, "", err
		}
		result = "archived"
	} else {
		if err := deleteSinkOutboxInChunks(ctx, tx, sinkID, true); err != nil {
			return false, "", err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM sys_sinks WHERE id = $1`, sinkID); err != nil {
			return false, "", err
		}
		result = "deleted"
	}
	return true, result, nil
}

func (s *Store) DeleteRoute(ctx context.Context, id string) error {
	_, err := s.DeleteRouteWithOrphanProtection(ctx, id)
	return err
}

// DeleteRouteWithOrphanProtection deletes a route and safely reconciles any unreferenced sink
// inside the same transaction (cleanup if empty, draining if active backlog, archived if dead_letter).
func (s *Store) DeleteRouteWithOrphanProtection(ctx context.Context, id string) (*OrphanSinkSummary, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, ErrNotFound
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var sinkID string
	if err := tx.QueryRow(ctx, `SELECT sink_id FROM sys_routes WHERE id = $1 FOR UPDATE`, id).Scan(&sinkID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM sys_routes WHERE id = $1`, id); err != nil {
		return nil, err
	}
	summary, err := reconcileOrphanSinksInTx(ctx, tx, []string{sinkID})
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return summary, nil
}

// BatchDeleteRoutes deletes existing routes in a transaction with orphan sink protection and reports any missing route IDs.
func (s *Store) BatchDeleteRoutes(ctx context.Context, ids []string) (*BatchDeleteResult, error) {
	clean := dedupNonEmptyIDs(ids)
	res := &BatchDeleteResult{
		Deleted: []string{},
		Failed:  []BatchDeleteFailure{},
	}
	if len(clean) == 0 {
		return res, nil
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `SELECT id, sink_id FROM sys_routes WHERE id = ANY($1) FOR UPDATE`, clean)
	if err != nil {
		return nil, err
	}
	existsSet := make(map[string]bool, len(clean))
	var candidateSinkIDs []string
	for rows.Next() {
		var routeID, sinkID string
		if err := rows.Scan(&routeID, &sinkID); err != nil {
			rows.Close()
			return nil, err
		}
		existsSet[routeID] = true
		if sinkID != "" {
			candidateSinkIDs = append(candidateSinkIDs, sinkID)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	toDelete := make([]string, 0, len(existsSet))
	for _, id := range clean {
		if !existsSet[id] {
			res.Failed = append(res.Failed, BatchDeleteFailure{
				ID:     id,
				Reason: "forwarding rule not found",
			})
			continue
		}
		toDelete = append(toDelete, id)
	}

	if len(toDelete) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM sys_routes WHERE id = ANY($1)`, toDelete); err != nil {
			return nil, err
		}
		res.Deleted = toDelete
		res.DeletedCount = len(toDelete)

		summary, err := reconcileOrphanSinksInTx(ctx, tx, candidateSinkIDs)
		if err != nil {
			return nil, err
		}
		res.CleanedSinks = summary.CleanedSinks
		res.DrainingSinks = summary.DrainingSinks
		res.ArchivedSinks = summary.ArchivedSinks
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return res, nil
}

func (s *Store) ToggleRouteEnabled(ctx context.Context, id string, enabled bool) error {
	tag, err := s.pool.Exec(ctx, `UPDATE sys_routes SET enabled = $2, updated_at = NOW() WHERE id = $1`, strings.TrimSpace(id), enabled)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// ---------- Outbox ----------

func (s *Store) ListOutbox(ctx context.Context, sinkID, status string, limit int) ([]model.OutboxItem, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	var conds []string
	var args []any
	idx := 1
	if strings.TrimSpace(sinkID) != "" {
		conds = append(conds, fmt.Sprintf("sink_id = $%d", idx))
		args = append(args, strings.TrimSpace(sinkID))
		idx++
	}
	if strings.TrimSpace(status) != "" {
		conds = append(conds, fmt.Sprintf("status = $%d", idx))
		args = append(args, strings.TrimSpace(status))
		idx++
	}
	where := ""
	if len(conds) > 0 {
		where = "WHERE " + strings.Join(conds, " AND ")
	}
	args = append(args, limit)
	query := fmt.Sprintf(`
		SELECT id, sink_id, dedup_key, device_id, product_id, payload, status, retry_count, max_retries, next_retry_at, expire_at, last_error, created_at, updated_at
		FROM sys_outbox
		%s
		ORDER BY id DESC
		LIMIT $%d`, where, idx)

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.OutboxItem
	for rows.Next() {
		var item model.OutboxItem
		if err := rows.Scan(
			&item.ID, &item.SinkID, &item.DedupKey, &item.DeviceID, &item.ProductID,
			&item.Payload, &item.Status, &item.RetryCount, &item.MaxRetries,
			&item.NextRetryAt, &item.ExpireAt, &item.LastError, &item.CreatedAt, &item.UpdatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func (s *Store) ListOutboxByDevice(ctx context.Context, deviceID string, limit int) ([]model.OutboxItem, error) {
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, sink_id, dedup_key, device_id, product_id, payload, status, retry_count, max_retries, next_retry_at, expire_at, last_error, created_at, updated_at
		FROM sys_outbox
		WHERE device_id = $1
		ORDER BY id DESC
		LIMIT $2`, strings.TrimSpace(deviceID), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.OutboxItem
	for rows.Next() {
		var item model.OutboxItem
		if err := rows.Scan(
			&item.ID, &item.SinkID, &item.DedupKey, &item.DeviceID, &item.ProductID,
			&item.Payload, &item.Status, &item.RetryCount, &item.MaxRetries,
			&item.NextRetryAt, &item.ExpireAt, &item.LastError, &item.CreatedAt, &item.UpdatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func (s *Store) GetOutboxCounts(ctx context.Context) (model.OutboxCounts, error) {
	rows, err := s.pool.Query(ctx, `SELECT status, COUNT(*) FROM sys_outbox GROUP BY status`)
	if err != nil {
		return model.OutboxCounts{}, err
	}
	defer rows.Close()

	var counts model.OutboxCounts
	for rows.Next() {
		var status string
		var cnt int64
		if err := rows.Scan(&status, &cnt); err != nil {
			return counts, err
		}
		counts.Total += cnt
		switch status {
		case "pending":
			counts.Pending = cnt
		case "processing":
			counts.Processing = cnt
		case "retrying":
			counts.Retrying = cnt
		case "delivered":
			counts.Delivered = cnt
		case "dead_letter":
			counts.DeadLetter = cnt
		}
	}
	return counts, rows.Err()
}

// GetOutboxActiveAndDeadCountsBySink queries only active (pending/processing/retrying)
// and dead_letter rows via partial indexes without scanning delivered rows.
func (s *Store) GetOutboxActiveAndDeadCountsBySink(ctx context.Context) (map[string]model.OutboxCounts, error) {
	res := make(map[string]model.OutboxCounts)

	activeRows, err := s.pool.Query(ctx, `
		SELECT sink_id, status, COUNT(*)
		FROM sys_outbox
		WHERE status IN ('pending', 'processing', 'retrying')
		GROUP BY sink_id, status`)
	if err != nil {
		return nil, err
	}
	for activeRows.Next() {
		var sinkID, status string
		var cnt int64
		if err := activeRows.Scan(&sinkID, &status, &cnt); err != nil {
			activeRows.Close()
			return nil, err
		}
		c := res[sinkID]
		c.Total += cnt
		switch status {
		case "pending":
			c.Pending = cnt
		case "processing":
			c.Processing = cnt
		case "retrying":
			c.Retrying = cnt
		}
		res[sinkID] = c
	}
	if err := activeRows.Err(); err != nil {
		activeRows.Close()
		return nil, err
	}
	activeRows.Close()

	deadRows, err := s.pool.Query(ctx, `
		SELECT sink_id, COUNT(*)
		FROM sys_outbox
		WHERE status = 'dead_letter'
		GROUP BY sink_id`)
	if err != nil {
		return nil, err
	}
	defer deadRows.Close()
	for deadRows.Next() {
		var sinkID string
		var cnt int64
		if err := deadRows.Scan(&sinkID, &cnt); err != nil {
			return nil, err
		}
		c := res[sinkID]
		c.DeadLetter = cnt
		c.Total += cnt
		res[sinkID] = c
	}
	return res, deadRows.Err()
}

// GetOutboxDeliveredCountsBySink returns delivered outbox row counts per sink_id.
func (s *Store) GetOutboxDeliveredCountsBySink(ctx context.Context) (map[string]int64, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT sink_id, COUNT(*)
		FROM sys_outbox
		WHERE status = 'delivered'
		GROUP BY sink_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	res := make(map[string]int64)
	for rows.Next() {
		var sinkID string
		var cnt int64
		if err := rows.Scan(&sinkID, &cnt); err != nil {
			return nil, err
		}
		res[sinkID] = cnt
	}
	return res, rows.Err()
}

// GetOldestActiveOutboxAgeSec returns the age in seconds of the oldest active outbox row.
func (s *Store) GetOldestActiveOutboxAgeSec(ctx context.Context) (float64, error) {
	var age float64
	err := s.pool.QueryRow(ctx, `
		SELECT COALESCE(EXTRACT(EPOCH FROM (NOW() - MIN(created_at))), 0)
		FROM sys_outbox
		WHERE status IN ('pending', 'processing', 'retrying')`).Scan(&age)
	if err != nil {
		return 0, err
	}
	if age < 0 {
		age = 0
	}
	return age, nil
}

func (s *Store) GetOutboxCountsBySink(ctx context.Context) (map[string]model.OutboxCounts, error) {
	rows, err := s.pool.Query(ctx, `SELECT sink_id, status, COUNT(*) FROM sys_outbox GROUP BY sink_id, status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	res := make(map[string]model.OutboxCounts)
	for rows.Next() {
		var sinkID, status string
		var cnt int64
		if err := rows.Scan(&sinkID, &status, &cnt); err != nil {
			return nil, err
		}
		c := res[sinkID]
		c.Total += cnt
		switch status {
		case "pending":
			c.Pending = cnt
		case "processing":
			c.Processing = cnt
		case "retrying":
			c.Retrying = cnt
		case "delivered":
			c.Delivered = cnt
		case "dead_letter":
			c.DeadLetter = cnt
		}
		res[sinkID] = c
	}
	return res, rows.Err()
}

// ReplayOutboxDeadLetters moves dead_letter rows back to pending, extends expire_at if needed,
// and reactivates any affected archived orphan sinks to draining so outbox workers drain them.
func (s *Store) ReplayOutboxDeadLetters(ctx context.Context, sinkID string, ids []int64, extendTTL time.Duration) (int64, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("nil pgxpool")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	replayed, err := replayOutboxDeadLettersInTx(ctx, tx, sinkID, ids, extendTTL)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return replayed, nil
}

func replayOutboxDeadLettersInTx(ctx context.Context, tx txDBExecer, sinkID string, ids []int64, extendTTL time.Duration) (int64, error) {
	if extendTTL <= 0 {
		extendTTL = 24 * time.Hour
	}
	newExpire := time.Now().UTC().Add(extendTTL)

	var conds = []string{"status = 'dead_letter'"}
	var args = []any{newExpire}
	idx := 2
	if strings.TrimSpace(sinkID) != "" {
		conds = append(conds, fmt.Sprintf("sink_id = $%d", idx))
		args = append(args, strings.TrimSpace(sinkID))
		idx++
	}
	if len(ids) > 0 {
		conds = append(conds, fmt.Sprintf("id = ANY($%d)", idx))
		args = append(args, ids)
	}

	q := fmt.Sprintf(`
		WITH replayed AS (
			UPDATE sys_outbox
			SET status = 'pending',
			    retry_count = 0,
			    next_retry_at = NOW(),
			    expire_at = GREATEST(expire_at, $1),
			    last_error = '',
			    updated_at = NOW()
			WHERE %s
			RETURNING sink_id
		)
		SELECT COUNT(*)::bigint, COALESCE(ARRAY_AGG(DISTINCT sink_id)::text[], '{}'::text[])
		FROM replayed`, strings.Join(conds, " AND "))

	var replayedCount int64
	var affectedSinks []string
	if err := tx.QueryRow(ctx, q, args...).Scan(&replayedCount, &affectedSinks); err != nil {
		return 0, err
	}
	cleanSinks := dedupNonEmptyIDs(affectedSinks)
	if replayedCount > 0 && len(cleanSinks) > 0 {
		if _, err := tx.Exec(ctx, `
			UPDATE sys_sinks
			SET lifecycle_status = 'draining',
			    enabled = TRUE,
			    updated_at = NOW()
			WHERE id = ANY($1)
			  AND lifecycle_status = 'archived'`, cleanSinks); err != nil {
			return 0, err
		}
	}
	return replayedCount, nil
}

// DeleteDeliveredOutboxBefore deletes delivered outbox rows older than cutoff in bounded batches.
func (s *Store) DeleteDeliveredOutboxBefore(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = 2000
	}
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM sys_outbox
		WHERE id IN (
			SELECT id FROM sys_outbox
			WHERE status = 'delivered' AND updated_at < $1
			ORDER BY updated_at ASC
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)`, cutoff, limit)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// ---------- Audit Logs ----------

func (s *Store) RecordAudit(ctx context.Context, entry model.AuditLog) error {
	if entry.Detail == nil {
		entry.Detail = map[string]any{}
	}
	detailJSON, _ := json.Marshal(entry.Detail)
	_, err := s.pool.Exec(ctx, `
		INSERT INTO sys_audit_logs (actor, action, target_type, target_id, result, remote_ip, detail)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		entry.Actor, entry.Action, entry.TargetType, entry.TargetID, entry.Result, entry.RemoteIP, detailJSON)
	return err
}

func (s *Store) ListAuditLogs(ctx context.Context, limit int) ([]model.AuditLog, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, actor, action, target_type, target_id, result, remote_ip, detail, created_at
		FROM sys_audit_logs
		ORDER BY id DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.AuditLog
	for rows.Next() {
		var a model.AuditLog
		var detailRaw []byte
		if err := rows.Scan(&a.ID, &a.Actor, &a.Action, &a.TargetType, &a.TargetID, &a.Result, &a.RemoteIP, &detailRaw, &a.CreatedAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(detailRaw, &a.Detail)
		out = append(out, a)
	}
	return out, rows.Err()
}

// ---------- Safe Read-Only Telemetry Queries ----------

// ListReadableTables returns metadata for registered products with local PG storage enabled or an existing historical table.
func (s *Store) ListReadableTables(ctx context.Context) ([]map[string]any, error) {
	products, err := s.ListProducts(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(products))
	for _, p := range products {
		effectiveLocal := p.LocalPGEnabled || s.forceLocalPG
		if !effectiveLocal && !p.HasLocalTable {
			continue
		}
		out = append(out, map[string]any{
			"product_id":       p.ID,
			"name":             p.Name,
			"table_name":       p.TableName,
			"view_name":        p.ViewName,
			"local_pg_enabled": effectiveLocal,
			"has_local_table":  p.HasLocalTable,
			"fixed_columns":    p.FixedColumns,
			"unit_dict":        p.UnitDict,
		})
	}
	return out, nil
}

// QueryTelemetry safely queries ONLY a registered product table_name or view_name whose local PG storage
// is enabled or whose historical physical wide table exists.
func (s *Store) QueryTelemetry(ctx context.Context, target, deviceID string, from, to *time.Time, limit int) (*TelemetryQueryResult, error) {
	target = strings.TrimSpace(target)
	if !ValidIdent(target) {
		return nil, ErrInvalidIdentifier
	}
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}

	var localPGEnabled, hasLocalTable bool
	err := s.pool.QueryRow(ctx, `
		SELECT local_pg_enabled, (to_regclass(quote_ident(table_name)) IS NOT NULL) AS has_local_table
		FROM sys_products
		WHERE table_name = $1 OR view_name = $1
		LIMIT 1`, target).Scan(&localPGEnabled, &hasLocalTable)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("table or view %q is not a registered telemetry target", target)
		}
		return nil, err
	}

	effectiveLocal := localPGEnabled || s.forceLocalPG
	if !effectiveLocal && !hasLocalTable {
		return nil, fmt.Errorf("%w: local PostgreSQL storage is disabled for this product and no historical table exists", ErrLocalPGDisabled)
	}

	var relationExists bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass(quote_ident($1)) IS NOT NULL`, target).Scan(&relationExists); err != nil {
		return nil, err
	}
	if !relationExists {
		return &TelemetryQueryResult{
			Columns:        []string{"device_id", "device_ts", "recv_ts", "protocol", "extra"},
			Items:          []map[string]any{},
			LocalPGEnabled: effectiveLocal,
			HasLocalTable:  hasLocalTable,
		}, nil
	}

	var conds []string
	var args []any
	idx := 1
	if strings.TrimSpace(deviceID) != "" {
		conds = append(conds, fmt.Sprintf("device_id = $%d", idx))
		args = append(args, strings.TrimSpace(deviceID))
		idx++
	}
	if from != nil {
		conds = append(conds, fmt.Sprintf("device_ts >= $%d", idx))
		args = append(args, *from)
		idx++
	}
	if to != nil {
		conds = append(conds, fmt.Sprintf("device_ts <= $%d", idx))
		args = append(args, *to)
		idx++
	}
	where := ""
	if len(conds) > 0 {
		where = "WHERE " + strings.Join(conds, " AND ")
	}
	args = append(args, limit)

	q := fmt.Sprintf(`SELECT * FROM %s %s ORDER BY device_ts DESC LIMIT $%d`, QuoteIdent(target), where, idx)
	queryArgs := append([]any{pgx.QueryExecModeExec}, args...)
	rows, err := s.pool.Query(ctx, q, queryArgs...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	fds := rows.FieldDescriptions()
	cols := make([]string, len(fds))
	for i, fd := range fds {
		cols[i] = string(fd.Name)
	}

	var result []map[string]any
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return nil, err
		}
		item := make(map[string]any, len(cols))
		for i, col := range cols {
			item[col] = normalizePGValue(vals[i])
		}
		result = append(result, item)
	}
	if result == nil {
		result = []map[string]any{}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &TelemetryQueryResult{
		Columns:        cols,
		Items:          result,
		LocalPGEnabled: effectiveLocal,
		HasLocalTable:  true,
	}, nil
}

func normalizePGValue(v any) any {
	switch val := v.(type) {
	case pgtype.Numeric:
		f, err := val.Float64Value()
		if err == nil && f.Valid {
			return f.Float64
		}
		return nil
	case []byte:
		var decoded any
		if json.Unmarshal(val, &decoded) == nil {
			return decoded
		}
		return string(val)
	case time.Time:
		return val.UTC().Format(time.RFC3339Nano)
	default:
		return val
	}
}
