package sink

import (
	"context"
	"errors"

	"iot-hub/internal/model"
)

// PGLocalWideSink writes routed telemetry events into the built-in PostgreSQL wide tables
// on demand.
//
// Deprecated: Local PostgreSQL wide-table history storage is now controlled directly via
// sys_products.local_pg_enabled (synchronous direct write without routing through sys_outbox).
// PGLocalWideSink is retained solely to drain pre-upgrade sys_outbox rows and legacy narrowly-scoped
// routes from v2.0.0 deployments.
type PGLocalWideSink struct {
	id          string
	sinkType    string
	pgStore     *PostgresStore
	onPersisted func(int)
}

// NewPGLocalWideSink constructs the legacy pg_local_wide sink instance.
//
// Deprecated: Retained for backward-compatible drain of existing v2.0.0 pg_local_wide sinks.
func NewPGLocalWideSink(id, sinkType string, pgStore *PostgresStore, onPersisted func(int)) (*PGLocalWideSink, error) {
	if pgStore == nil {
		return nil, errors.New("pg_local_wide requires PostgresStore (not initialized)")
	}
	return &PGLocalWideSink{
		id:          id,
		sinkType:    sinkType,
		pgStore:     pgStore,
		onPersisted: onPersisted,
	}, nil
}

func (s *PGLocalWideSink) ID() string   { return s.id }
func (s *PGLocalWideSink) Type() string { return "pg_local_wide" }

// WriteBatch persists routed events into local PostgreSQL wide tables and notifies the pipeline counter.
func (s *PGLocalWideSink) WriteBatch(ctx context.Context, events []model.TelemetryEvent) error {
	if len(events) == 0 {
		return nil
	}
	summary, err := s.pgStore.PersistWideTablesOnly(ctx, events)
	if err != nil {
		return err
	}
	if summary.Persisted > 0 && s.onPersisted != nil {
		s.onPersisted(summary.Persisted)
	}
	return nil
}

// Ping verifies PostgreSQL pool health without modifying any schema or data.
func (s *PGLocalWideSink) Ping(ctx context.Context) error {
	return s.pgStore.Ping(ctx)
}

// Close is a no-op because PGLocalWideSink shares the process-wide PostgreSQL pool.
func (s *PGLocalWideSink) Close() error {
	return nil
}
