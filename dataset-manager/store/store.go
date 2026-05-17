// Package store opens the evo_datasets schema's Postgres pool and
// applies its migrations. Same pattern as the evolve store — pgutil.Open
// followed by pgutil.MigrateAll against the embedded migration FS.
// The schema is independent of evo so it can be migrated, dropped, or
// moved without disturbing the evolutionary loop.
package store

import (
	"context"
	"embed"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamaton-core/pgutil"
)

//go:embed migrations/*.sql
var migrations embed.FS

// schemaTag identifies this store's migration version row. Distinct
// from the evo schema's tag so the two migrate independently. The
// migration table is named schema_migrations_<tag>.
const schemaTag = "evo_datasets"

// Store wraps a pgxpool.Pool scoped to the evo_datasets schema.
type Store struct {
	Pool   *pgxpool.Pool
	Logger *logrus.Logger
}

// Open dials Postgres and runs the embedded migrations idempotently.
// No AfterConnect hook is needed — this schema doesn't use vector(N)
// or other custom-codec column types.
func Open(ctx context.Context, dsn string, logger *logrus.Logger) (*Store, error) {
	if logger == nil {
		logger = logrus.New()
	}

	pool, err := pgutil.Open(ctx, pgutil.Config{
		DSN:    dsn,
		Logger: logger,
	})
	if err != nil {
		return nil, fmt.Errorf("evo_datasets store: open pool: %w", err)
	}

	if err := pgutil.MigrateAll(dsn, schemaTag, "migrations", migrations, logger); err != nil {
		pool.Close()
		return nil, fmt.Errorf("evo_datasets store: migrate: %w", err)
	}

	return &Store{Pool: pool, Logger: logger}, nil
}

// Close releases the pool. Safe to call on a nil receiver.
func (s *Store) Close() {
	if s == nil || s.Pool == nil {
		return
	}
	s.Pool.Close()
}
