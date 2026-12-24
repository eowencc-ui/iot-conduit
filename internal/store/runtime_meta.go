package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

const adminSessionEpochMetaKey = "admin_session_epoch"

// GetAdminSessionEpoch loads the persisted admin_session_epoch from sys_runtime_meta.
// Returns 1 when the metadata row has not been seeded yet.
func (s *Store) GetAdminSessionEpoch(ctx context.Context) (uint64, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("nil store or pgxpool")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var raw string
	err := s.pool.QueryRow(ctx, `SELECT value FROM sys_runtime_meta WHERE key = $1`, adminSessionEpochMetaKey).Scan(&raw)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 1, nil
		}
		return 0, err
	}
	epoch, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse %s %q: %w", adminSessionEpochMetaKey, raw, err)
	}
	return epoch, nil
}

// BumpAdminSessionEpoch atomically increments admin_session_epoch in sys_runtime_meta
// and returns the new epoch value.
func (s *Store) BumpAdminSessionEpoch(ctx context.Context) (uint64, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("nil store or pgxpool")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var raw string
	err := s.pool.QueryRow(ctx, `
		INSERT INTO sys_runtime_meta (key, value, updated_at)
		VALUES ($1, '2', NOW())
		ON CONFLICT (key) DO UPDATE
		SET value = ((COALESCE(NULLIF(sys_runtime_meta.value, ''), '0')::bigint + 1))::text,
		    updated_at = NOW()
		RETURNING value`, adminSessionEpochMetaKey).Scan(&raw)
	if err != nil {
		return 0, err
	}
	epoch, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse bumped %s %q: %w", adminSessionEpochMetaKey, raw, err)
	}
	return epoch, nil
}
