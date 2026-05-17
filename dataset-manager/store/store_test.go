package store_test

import (
	"context"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamaton-core/pgutil"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/store"
)

// TestOpenAppliesMigrations boots a fresh paradedb container via
// pgutil.NewTestDB (shared across tests), opens the dataset-manager
// store, and asserts every expected evo_datasets table is present.
func TestOpenAppliesMigrations(t *testing.T) {
	dsn := pgutil.TestDSN(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	logger := logrus.New()
	logger.SetLevel(logrus.WarnLevel)

	st, err := store.Open(ctx, dsn, logger)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(st.Close)

	want := []string{
		"dataset_files",
		"dataset_sources",
		"dataset_splits",
		"dataset_tags",
		"dataset_versions",
		"datasets",
		"quality_observations",
		"split_assignments",
	}
	got := listTables(t, ctx, st.Pool, "evo_datasets")
	if len(got) != len(want) {
		t.Fatalf("table count: want %d, got %d (%v)", len(want), len(got), got)
	}
	for i, name := range want {
		if got[i] != name {
			t.Errorf("table[%d]: want %q, got %q", i, name, got[i])
		}
	}
}

// TestOpenIsIdempotent verifies a second Open against the same DSN
// re-runs migrations cleanly (i.e. the migration table tracks state).
func TestOpenIsIdempotent(t *testing.T) {
	dsn := pgutil.TestDSN(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	logger := logrus.New()
	logger.SetLevel(logrus.WarnLevel)

	st1, err := store.Open(ctx, dsn, logger)
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}
	st1.Close()

	st2, err := store.Open(ctx, dsn, logger)
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	t.Cleanup(st2.Close)
}

// TestInsertHappyPath sanity-checks the schema by walking the FK chain
// from datasets -> versions -> sources/files/splits/assignments. If the
// CHECK constraints, FKs, or default values were authored wrong, this
// is the test that catches it.
func TestInsertHappyPath(t *testing.T) {
	dsn := pgutil.TestDSN(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	logger := logrus.New()
	logger.SetLevel(logrus.WarnLevel)

	st, err := store.Open(ctx, dsn, logger)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(st.Close)

	if _, err := st.Pool.Exec(ctx, `
        INSERT INTO evo_datasets.datasets (id, display_name, task_type)
        VALUES ('smoke-set', 'Smoke Test Dataset', 'sft')
    `); err != nil {
		t.Fatalf("insert dataset: %v", err)
	}

	var versionID string
	if err := st.Pool.QueryRow(ctx, `
        INSERT INTO evo_datasets.dataset_versions (dataset_id, version, format)
        VALUES ('smoke-set', 1, 'jsonl')
        RETURNING id::text
    `).Scan(&versionID); err != nil {
		t.Fatalf("insert version: %v", err)
	}

	if _, err := st.Pool.Exec(ctx, `
        INSERT INTO evo_datasets.dataset_sources (version_id, kind, ref)
        VALUES ($1::uuid, 'local', '/tmp/smoke')
    `, versionID); err != nil {
		t.Fatalf("insert source: %v", err)
	}

	if _, err := st.Pool.Exec(ctx, `
        INSERT INTO evo_datasets.dataset_files
            (version_id, object_key, file_path, byte_size, sha256, format)
        VALUES ($1::uuid, 'smoke-set/1/train.jsonl', 'train.jsonl', 1024,
                'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855', 'jsonl')
    `, versionID); err != nil {
		t.Fatalf("insert file: %v", err)
	}

	if _, err := st.Pool.Exec(ctx, `
        INSERT INTO evo_datasets.dataset_tags (dataset_id, tag)
        VALUES ('smoke-set', 'smoke'), ('smoke-set', 'sft')
    `); err != nil {
		t.Fatalf("insert tags: %v", err)
	}

	var splitID string
	if err := st.Pool.QueryRow(ctx, `
        INSERT INTO evo_datasets.dataset_splits
            (version_id, name, salt, ratios, split_names)
        VALUES ($1::uuid, 'default-80-10-10', 'seed-1',
                ARRAY[0.8, 0.1, 0.1]::real[], ARRAY['train','val','test']::text[])
        RETURNING id::text
    `, versionID).Scan(&splitID); err != nil {
		t.Fatalf("insert split: %v", err)
	}

	if _, err := st.Pool.Exec(ctx, `
        INSERT INTO evo_datasets.split_assignments (split_id, row_ref, split_name)
        VALUES ($1::uuid, 'file-0:0', 'train'),
               ($1::uuid, 'file-0:1', 'val'),
               ($1::uuid, 'file-0:2', 'test')
    `, splitID); err != nil {
		t.Fatalf("insert split assignments: %v", err)
	}

	// quality_observations references a distill_run_id by UUID but is
	// not FK-enforced — confirm the insert works against a free-standing
	// UUID, since the design rationale rests on this column being
	// independent of the evo schema.
	if _, err := st.Pool.Exec(ctx, `
        INSERT INTO evo_datasets.quality_observations
            (version_id, distill_run_id, eval_delta, won, raw_metrics)
        VALUES ($1::uuid, gen_random_uuid(), 0.042, true, '{"n":50}'::jsonb)
    `, versionID); err != nil {
		t.Fatalf("insert quality observation: %v", err)
	}

	// CHECK constraint: a bad task_type should be rejected.
	if _, err := st.Pool.Exec(ctx, `
        INSERT INTO evo_datasets.datasets (id, display_name, task_type)
        VALUES ('bad', 'Bad', 'not-a-real-task-type')
    `); err == nil {
		t.Errorf("expected task_type CHECK violation, got nil error")
	}

	// CHECK constraint on dataset_versions.status.
	if _, err := st.Pool.Exec(ctx, `
        INSERT INTO evo_datasets.dataset_versions (dataset_id, version, status)
        VALUES ('smoke-set', 2, 'bogus-state')
    `); err == nil {
		t.Errorf("expected status CHECK violation, got nil error")
	}

	// UNIQUE (dataset_id, version) collision.
	if _, err := st.Pool.Exec(ctx, `
        INSERT INTO evo_datasets.dataset_versions (dataset_id, version)
        VALUES ('smoke-set', 1)
    `); err == nil {
		t.Errorf("expected UNIQUE violation on (dataset_id, version), got nil error")
	}
}

func listTables(t *testing.T, ctx context.Context, pool *pgxpool.Pool, schema string) []string {
	t.Helper()
	rows, err := pool.Query(ctx, `
        SELECT table_name FROM information_schema.tables
        WHERE table_schema = $1 AND table_type = 'BASE TABLE'
    `, schema)
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan table name: %v", err)
		}
		out = append(out, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	sort.Strings(out)
	return out
}
