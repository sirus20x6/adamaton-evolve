// Package store opens the evo schema's Postgres pool and applies its
// migrations. Same pattern as gogents' other stores — pgutil.Open with
// pgvector registered in AfterConnect, embedded migration FS run once
// at bring-up.
package store

import (
	"context"
	"embed"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	pgvectorpgx "github.com/pgvector/pgvector-go/pgx"
	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamaton-core/pgutil"
)

//go:embed migrations/*.sql
var migrations embed.FS

// schemaTag identifies the evo schema's migration version row. Each
// gogents store has its own tag so they migrate independently of one
// another. Kept short on purpose — the migration table is named
// schema_migrations_<tag>.
const schemaTag = "evo"

// Store wraps a pgxpool.Pool scoped to the evo schema. Callers own
// nothing else; everything funnels through this handle.
type Store struct {
	Pool   *pgxpool.Pool
	Logger *logrus.Logger
}

// Open dials Postgres, registers the pgvector codec on every fresh
// connection (so vector(N) columns bind cleanly), then runs the
// embedded migrations idempotently.
//
// Idempotency + concurrency: MigrateAll wraps golang-migrate's Up(),
// which (a) is a no-op once the schema is at its latest version (the
// ErrNoChange case is swallowed) so re-running Open never double-applies,
// and (b) takes a Postgres advisory lock for the duration of the apply,
// so two processes calling Open against the same DSN at the same time
// serialize on the lock rather than racing the schema_migrations_evo
// table. Open is therefore safe to call from every worker on boot.
func Open(ctx context.Context, dsn string, logger *logrus.Logger) (*Store, error) {
	if logger == nil {
		logger = logrus.New()
	}

	pool, err := pgutil.Open(ctx, pgutil.Config{
		DSN:    dsn,
		Logger: logger,
		AfterConnect: func(ctx context.Context, conn *pgx.Conn) error {
			return pgvectorpgx.RegisterTypes(ctx, conn)
		},
	})
	if err != nil {
		return nil, fmt.Errorf("evo store: open pool: %w", err)
	}

	if err := pgutil.MigrateAll(dsn, schemaTag, "migrations", migrations, logger); err != nil {
		// A failed Up() can leave the version table marked "dirty" at the
		// migration that broke. Fold that state into the error so the
		// failure is diagnosable (which version is half-applied) instead of
		// surfacing only the underlying driver error.
		err = fmt.Errorf("evo store: migrate: %w%s", err, migrationStateSuffix(ctx, pool))
		pool.Close()
		return nil, err
	}

	return &Store{Pool: pool, Logger: logger}, nil
}

// migrationStateSuffix returns a " (schema_migrations_evo version=N dirty=true)"
// fragment describing the current migration version-table state, or "" if the
// table can't be read (e.g. the very first migration failed before the table
// existed). Best-effort and never itself errors — it only enriches an error
// message that is already being returned.
func migrationStateSuffix(ctx context.Context, pool *pgxpool.Pool) string {
	if pool == nil {
		return ""
	}
	var version int64
	var dirty bool
	// golang-migrate's pgx5 driver keeps a single-row table named
	// schema_migrations_<tag>; the tag here is "evo".
	row := pool.QueryRow(ctx,
		`SELECT version, dirty FROM schema_migrations_evo LIMIT 1`)
	if err := row.Scan(&version, &dirty); err != nil {
		return ""
	}
	return fmt.Sprintf(" (schema_migrations_evo version=%d dirty=%t)", version, dirty)
}

// Close releases the pool. Safe to call on a nil receiver.
func (s *Store) Close() {
	if s == nil || s.Pool == nil {
		return
	}
	s.Pool.Close()
}
