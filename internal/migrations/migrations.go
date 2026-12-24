package migrations

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"log/slog"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed sql/*.sql
var sqlFS embed.FS

var validIdentRe = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

const migrationLockID int64 = 772026001

// restrictedSysTables lists internal metadata tables that must remain revoked from iot_reader.
var restrictedSysTables = []string{
	"sys_devices",
	"sys_device_groups",
	"sys_products",
	"sys_routes",
	"sys_sinks",
	"sys_claim_tokens",
	"sys_device_certs",
	"sys_outbox",
	"sys_audit_logs",
	"sys_schema_migrations",
	"sys_runtime_meta",
}

func acquireAdvisoryLockConn(ctx context.Context, pool *pgxpool.Pool, lockID int64) (*pgxpool.Conn, func(), error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("acquire conn: %w", err)
	}
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, lockID); err != nil {
		conn.Release()
		return nil, nil, fmt.Errorf("acquire advisory lock: %w", err)
	}
	release := func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, unlockErr := conn.Exec(unlockCtx, `SELECT pg_advisory_unlock($1)`, lockID); unlockErr != nil {
			slog.Warn("migrations: advisory unlock failed; destroying connection", "lock_id", lockID, "err", unlockErr)
			if raw := conn.Hijack(); raw != nil {
				_ = raw.Close(unlockCtx)
			}
			return
		}
		conn.Release()
	}
	return conn, release, nil
}

// Run applies all embedded SQL migrations in lexical order using a PostgreSQL advisory lock.
func Run(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return fmt.Errorf("migrations: nil pool")
	}

	conn, release, err := acquireAdvisoryLockConn(ctx, pool, migrationLockID)
	if err != nil {
		return fmt.Errorf("migrations: %w", err)
	}
	defer release()

	if _, err := conn.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS sys_schema_migrations (
			version    VARCHAR(64) PRIMARY KEY,
			name       VARCHAR(255) NOT NULL,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`); err != nil {
		return fmt.Errorf("migrations: ensure sys_schema_migrations: %w", err)
	}

	entries, err := fs.ReadDir(sqlFS, "sql")
	if err != nil {
		return fmt.Errorf("migrations: read embedded sql dir: %w", err)
	}

	var files []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".sql") {
			files = append(files, entry.Name())
		}
	}
	sort.Strings(files)

	for _, name := range files {
		version := strings.SplitN(name, "_", 2)[0]
		var exists bool
		err := conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM sys_schema_migrations WHERE version = $1)`, version).Scan(&exists)
		if err != nil {
			return fmt.Errorf("migrations: check version %s: %w", version, err)
		}
		if exists {
			continue
		}

		raw, err := fs.ReadFile(sqlFS, filepath.ToSlash(filepath.Join("sql", name)))
		if err != nil {
			return fmt.Errorf("migrations: read %s: %w", name, err)
		}

		tx, err := conn.Begin(ctx)
		if err != nil {
			return fmt.Errorf("migrations: begin %s: %w", name, err)
		}

		if _, err := tx.Exec(ctx, string(raw)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("migrations: exec %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO sys_schema_migrations (version, name) VALUES ($1, $2) ON CONFLICT (version) DO NOTHING`, version, name); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("migrations: record %s: %w", name, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("migrations: commit %s: %w", name, err)
		}
		slog.Info("applied database migration", "version", version, "file", name)
	}
	return nil
}

// EnsureReaderGrants grants SELECT on all registered product tables and v_* views
// to readerUser if that PostgreSQL role exists, while keeping sys_* secret tables and sequences revoked.
func EnsureReaderGrants(ctx context.Context, pool *pgxpool.Pool, readerUser string) error {
	readerUser = strings.TrimSpace(readerUser)
	if pool == nil || readerUser == "" {
		return nil
	}
	if !validIdentRe.MatchString(readerUser) {
		slog.Warn("skipping EnsureReaderGrants: invalid reader username", "reader", readerUser)
		return nil
	}

	conn, release, err := acquireAdvisoryLockConn(ctx, pool, migrationLockID)
	if err != nil {
		return fmt.Errorf("EnsureReaderGrants: %w", err)
	}
	defer release()

	var roleExists bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname = $1)`, readerUser).Scan(&roleExists); err != nil {
		return err
	}
	if !roleExists {
		return nil
	}

	safeReader := pgx.Identifier{readerUser}.Sanitize()

	rows, err := conn.Query(ctx, `
		SELECT table_name,
		       view_name,
		       (to_regclass(quote_ident(table_name)) IS NOT NULL) AS table_exists,
		       (to_regclass(quote_ident(view_name)) IS NOT NULL) AS view_exists
		FROM sys_products`)
	if err != nil {
		return err
	}

	var idents []string
	for rows.Next() {
		var t, v string
		var tableExists, viewExists bool
		if err := rows.Scan(&t, &v, &tableExists, &viewExists); err != nil {
			rows.Close()
			return err
		}
		if tableExists && validIdentRe.MatchString(t) {
			idents = append(idents, t)
		}
		if viewExists && validIdentRe.MatchString(v) {
			idents = append(idents, v)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	var firstGrantErr error
	for _, ident := range idents {
		var exists bool
		if err := conn.QueryRow(ctx, `SELECT to_regclass(quote_ident($1)) IS NOT NULL`, ident).Scan(&exists); err != nil || !exists {
			continue
		}
		safeIdent := pgx.Identifier{ident}.Sanitize()
		q := fmt.Sprintf(`GRANT SELECT ON %s TO %s`, safeIdent, safeReader)
		if _, err := conn.Exec(ctx, q); err != nil && firstGrantErr == nil {
			firstGrantErr = fmt.Errorf("grant select on %s: %w", ident, err)
		}
	}
	// Always ensure sensitive system tables, sequences, and schema CREATE remain revoked from iot_reader.
	for _, sysTbl := range restrictedSysTables {
		safeTbl := pgx.Identifier{sysTbl}.Sanitize()
		_, _ = conn.Exec(ctx, fmt.Sprintf(`REVOKE ALL ON TABLE %s FROM %s`, safeTbl, safeReader))
	}
	_, _ = conn.Exec(ctx, fmt.Sprintf(`REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM %s`, safeReader))
	_, _ = conn.Exec(ctx, fmt.Sprintf(`REVOKE CREATE ON SCHEMA public FROM %s`, safeReader))
	return firstGrantErr
}
