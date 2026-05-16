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

	"github.com/sirus20x6/adamomaton-core/pgutil"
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
		pool.Close()
		return nil, fmt.Errorf("evo store: migrate: %w", err)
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
