package migrations

import (
	"io/fs"
	"sort"
	"strings"
	"testing"
)

func TestEmbeddedSQLMigrations_OrderedUniqueAndOutboxClaimIndexes(t *testing.T) {
	entries, err := fs.ReadDir(sqlFS, "sql")
	if err != nil {
		t.Fatalf("read embedded sql dir: %v", err)
	}
	var files []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".sql") {
			files = append(files, entry.Name())
		}
	}
	sort.Strings(files)
	if len(files) < 13 {
		t.Fatalf("expected at least 13 embedded migrations, got %d (%v)", len(files), files)
	}

	seenVersions := make(map[string]string, len(files))
	for _, name := range files {
		version := strings.SplitN(name, "_", 2)[0]
		if prev, dup := seenVersions[version]; dup {
			t.Fatalf("duplicate migration version %q in %s and %s", version, prev, name)
		}
		seenVersions[version] = name
	}

	raw, err := fs.ReadFile(sqlFS, "sql/008_outbox_claim_partial_indexes.sql")
	if err != nil {
		t.Fatalf("read 008 migration: %v", err)
	}
	sqlText := string(raw)
	for _, want := range []string{
		"CREATE INDEX IF NOT EXISTS idx_sys_outbox_claim_ready",
		"ON sys_outbox (sink_id, id ASC)",
		"WHERE status IN ('pending', 'retrying')",
		"CREATE INDEX IF NOT EXISTS idx_sys_outbox_active_created",
		"ON sys_outbox (created_at ASC)",
		"WHERE status IN ('pending', 'processing', 'retrying')",
	} {
		if !strings.Contains(sqlText, want) {
			t.Fatalf("008 migration missing expected clause %q", want)
		}
	}

	raw009, err := fs.ReadFile(sqlFS, "sql/009_runtime_meta_and_fixes.sql")
	if err != nil {
		t.Fatalf("read 009 migration: %v", err)
	}
	sql009 := string(raw009)
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS sys_runtime_meta",
		"INSERT INTO sys_runtime_meta",
		"'admin_session_epoch'",
	} {
		if !strings.Contains(sql009, want) {
			t.Fatalf("009 migration missing expected clause %q", want)
		}
	}

	raw010, err := fs.ReadFile(sqlFS, "sql/010_outbox_index_optimizations.sql")
	if err != nil {
		t.Fatalf("read 010 migration: %v", err)
	}
	sql010 := string(raw010)
	for _, want := range []string{
		"CREATE INDEX IF NOT EXISTS idx_sys_outbox_claim_sched",
		"ON sys_outbox (sink_id, next_retry_at ASC, id ASC)",
		"CREATE INDEX IF NOT EXISTS idx_sys_outbox_expire_global",
		"ON sys_outbox (expire_at ASC, id ASC)",
		"WHERE status IN ('pending', 'retrying')",
	} {
		if !strings.Contains(sql010, want) {
			t.Fatalf("010 migration missing expected clause %q", want)
		}
	}

	raw011, err := fs.ReadFile(sqlFS, "sql/011_outbox_device_and_index_cleanup.sql")
	if err != nil {
		t.Fatalf("read 011 migration: %v", err)
	}
	sql011 := string(raw011)
	for _, want := range []string{
		"CREATE INDEX IF NOT EXISTS idx_sys_outbox_device_id",
		"ON sys_outbox (device_id, id DESC)",
		"DROP INDEX IF EXISTS idx_sys_outbox_dispatch",
		"DROP INDEX IF EXISTS idx_sys_outbox_expire",
		"DROP INDEX IF EXISTS idx_sys_outbox_expire_active",
		"DROP INDEX IF EXISTS idx_sys_outbox_claim_ready",
		"DROP INDEX IF EXISTS idx_sys_outbox_active_backlog",
		"CREATE INDEX IF NOT EXISTS idx_sys_outbox_active_backlog",
		"ON sys_outbox (sink_id, status)",
		"WHERE status IN ('pending', 'processing', 'retrying')",
	} {
		if !strings.Contains(sql011, want) {
			t.Fatalf("011 migration missing expected clause %q", want)
		}
	}

	raw012, err := fs.ReadFile(sqlFS, "sql/012_product_business_ack.sql")
	if err != nil {
		t.Fatalf("read 012 migration: %v", err)
	}
	sql012 := string(raw012)
	for _, want := range []string{
		"ALTER TABLE sys_products",
		"ADD COLUMN IF NOT EXISTS business_ack_enabled BOOLEAN NOT NULL DEFAULT FALSE",
	} {
		if !strings.Contains(sql012, want) {
			t.Fatalf("012 migration missing expected clause %q", want)
		}
	}

	raw013, err := fs.ReadFile(sqlFS, "sql/013_outbox_indexes_and_audit_target.sql")
	if err != nil {
		t.Fatalf("read 013 migration: %v", err)
	}
	sql013 := string(raw013)
	for _, want := range []string{
		"DROP INDEX IF EXISTS idx_sys_outbox_status_updated",
		"CREATE INDEX IF NOT EXISTS idx_sys_outbox_processing_updated",
		"ON sys_outbox (updated_at)",
		"WHERE status = 'processing'",
		"CREATE INDEX IF NOT EXISTS idx_sys_outbox_delivered_sink",
		"ON sys_outbox (sink_id)",
		"WHERE status = 'delivered'",
		"ALTER TABLE sys_audit_logs",
		"ALTER COLUMN target_id TYPE TEXT",
	} {
		if !strings.Contains(sql013, want) {
			t.Fatalf("013 migration missing expected clause %q", want)
		}
	}

	hasRuntimeMeta := false
	for _, tbl := range restrictedSysTables {
		if tbl == "sys_runtime_meta" {
			hasRuntimeMeta = true
			break
		}
	}
	if !hasRuntimeMeta {
		t.Fatalf("expected sys_runtime_meta in restrictedSysTables (%v)", restrictedSysTables)
	}
}
