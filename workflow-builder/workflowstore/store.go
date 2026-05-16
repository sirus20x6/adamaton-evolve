package workflowstore

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamomaton-core/pgutil"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// ErrClosed is returned by Store methods invoked after Close.
var ErrClosed = errors.New("workflowstore: closed")

// pgStoreQueryTimeout bounds every store call. Workflow CRUD is on the
// hot path of the visual builder UI — a misbehaving postgres should
// surface as a 5xx instead of hanging the request goroutine.
const pgStoreQueryTimeout = 30 * time.Second

// validRunStatuses is the allowed set of values for WorkflowRun.Status.
var validRunStatuses = map[string]bool{
	"running":   true,
	"completed": true,
	"failed":    true,
	"cancelled": true,
}

// Store manages Postgres persistence for workflow definitions and runs.
//
// Concurrency is delegated to postgres MVCC; the sqlite implementation
// carried a sync.RWMutex purely to mediate MaxOpenConns=1 serialisation
// and prepared-statement caching, both of which evaporate under pgx
// (pgxpool prepares automatically and caches per-connection).
//
// The closed flag is the one Go-side invariant we keep: methods called
// after Close return ErrClosed instead of attempting to use a torn-down
// pool. The flag is stored atomically so a concurrent reader sees the
// write without taking a lock.
type Store struct {
	pool   *pgxpool.Pool
	logger *logrus.Logger
	closed atomic.Bool
}

// NewStore dials Postgres at dsn, runs any pending migrations, and
// returns a Store ready to serve queries. The caller owns the lifecycle
// via Store.Close().
func NewStore(dsn string, logger *logrus.Logger) (*Store, error) {
	if dsn == "" {
		return nil, errors.New("workflowstore.NewStore: DSN required")
	}
	if logger == nil {
		logger = logrus.New()
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := pgutil.Open(ctx, pgutil.Config{DSN: dsn, Logger: logger})
	if err != nil {
		return nil, fmt.Errorf("workflowstore.NewStore: open pool: %w", err)
	}

	if err := pgutil.MigrateAll(dsn, "workflowstore", "migrations", migrationsFS, logger); err != nil {
		pool.Close()
		return nil, fmt.Errorf("workflowstore.NewStore: migrate: %w", err)
	}

	return &Store{pool: pool, logger: logger}, nil
}

// Close releases the underlying pool. Subsequent calls to read/write
// methods return ErrClosed. Close is idempotent.
func (s *Store) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	if s.pool != nil {
		s.pool.Close()
	}
	return nil
}

// --- Definitions ---

// CreateDefinition saves a new workflow definition.
func (s *Store) CreateDefinition(name, description, definition string) (*WorkflowDefinition, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}

	ctx, cancel := context.WithTimeout(context.Background(), pgStoreQueryTimeout)
	defer cancel()

	now := time.Now().UTC()
	def := &WorkflowDefinition{
		ID:          uuid.New().String(),
		Name:        name,
		Description: description,
		Definition:  definition,
		CreatedAt:   now,
		UpdatedAt:   now,
	}

	if _, err := s.pool.Exec(ctx, `
		INSERT INTO workflow.definitions (id, name, description, definition, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		def.ID, def.Name, def.Description, def.Definition, now, now,
	); err != nil {
		return nil, fmt.Errorf("workflowstore.CreateDefinition: insert: %w", err)
	}
	return def, nil
}

// GetDefinition returns a single workflow definition by ID.
func (s *Store) GetDefinition(id string) (*WorkflowDefinition, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}

	ctx, cancel := context.WithTimeout(context.Background(), pgStoreQueryTimeout)
	defer cancel()

	row := s.pool.QueryRow(ctx, `
		SELECT id, name, description, definition, created_at, updated_at
		FROM workflow.definitions WHERE id = $1`, id)
	return scanDefinition(row)
}

// ListDefinitions returns all workflow definitions ordered by update time.
func (s *Store) ListDefinitions() ([]WorkflowDefinition, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}

	ctx, cancel := context.WithTimeout(context.Background(), pgStoreQueryTimeout)
	defer cancel()

	rows, err := s.pool.Query(ctx, `
		SELECT id, name, description, definition, created_at, updated_at
		FROM workflow.definitions ORDER BY updated_at DESC`)
	if err != nil {
		return nil, fmt.Errorf("workflowstore.ListDefinitions: query: %w", err)
	}
	defer rows.Close()

	var defs []WorkflowDefinition
	for rows.Next() {
		def, err := scanDefinition(rows)
		if err != nil {
			return nil, fmt.Errorf("workflowstore.ListDefinitions: scan: %w", err)
		}
		defs = append(defs, *def)
	}
	return defs, rows.Err()
}

// UpdateDefinition updates an existing workflow definition.
func (s *Store) UpdateDefinition(id, name, description, definition string) (*WorkflowDefinition, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}

	ctx, cancel := context.WithTimeout(context.Background(), pgStoreQueryTimeout)
	defer cancel()

	now := time.Now().UTC()
	ct, err := s.pool.Exec(ctx, `
		UPDATE workflow.definitions
		   SET name = $1, description = $2, definition = $3, updated_at = $4
		 WHERE id = $5`,
		name, description, definition, now, id,
	)
	if err != nil {
		return nil, fmt.Errorf("workflowstore.UpdateDefinition: exec: %w", err)
	}
	if ct.RowsAffected() == 0 {
		return nil, fmt.Errorf("workflowstore.UpdateDefinition: definition not found: %s", id)
	}

	return &WorkflowDefinition{
		ID:          id,
		Name:        name,
		Description: description,
		Definition:  definition,
		UpdatedAt:   now,
	}, nil
}

// DeleteDefinition removes a workflow definition by ID. Associated runs
// are cascaded via ON DELETE CASCADE on workflow.runs.definition_id.
func (s *Store) DeleteDefinition(id string) error {
	if s.closed.Load() {
		return ErrClosed
	}

	ctx, cancel := context.WithTimeout(context.Background(), pgStoreQueryTimeout)
	defer cancel()

	ct, err := s.pool.Exec(ctx, `DELETE FROM workflow.definitions WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("workflowstore.DeleteDefinition: exec: %w", err)
	}
	if ct.RowsAffected() == 0 {
		return fmt.Errorf("workflowstore.DeleteDefinition: definition not found: %s", id)
	}
	return nil
}

// --- Runs ---

// CreateRun records a new workflow execution.
func (s *Store) CreateRun(definitionID, temporalID, temporalRun, input string) (*WorkflowRun, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}

	ctx, cancel := context.WithTimeout(context.Background(), pgStoreQueryTimeout)
	defer cancel()

	now := time.Now().UTC()
	run := &WorkflowRun{
		ID:           uuid.New().String(),
		DefinitionID: definitionID,
		TemporalID:   temporalID,
		TemporalRun:  temporalRun,
		Status:       "running",
		Input:        input,
		StartedAt:    now,
	}

	if _, err := s.pool.Exec(ctx, `
		INSERT INTO workflow.runs (id, definition_id, temporal_id, temporal_run, status, input, started_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		run.ID, run.DefinitionID, run.TemporalID, run.TemporalRun,
		run.Status, run.Input, now,
	); err != nil {
		return nil, fmt.Errorf("workflowstore.CreateRun: insert: %w", err)
	}
	return run, nil
}

// GetRun returns a single run by ID.
func (s *Store) GetRun(id string) (*WorkflowRun, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}

	ctx, cancel := context.WithTimeout(context.Background(), pgStoreQueryTimeout)
	defer cancel()

	row := s.pool.QueryRow(ctx, `
		SELECT id, definition_id, temporal_id, temporal_run, status, input, output, started_at, finished_at
		FROM workflow.runs WHERE id = $1`, id)
	return scanRun(row)
}

// ListRuns returns recent runs, optionally filtered by definition ID.
// limit is clamped to the [1, 100] range; non-positive defaults to 50.
func (s *Store) ListRuns(definitionID string, limit int) ([]WorkflowRun, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		limit = 100
	}

	ctx, cancel := context.WithTimeout(context.Background(), pgStoreQueryTimeout)
	defer cancel()

	var (
		rows pgx.Rows
		err  error
	)
	if definitionID != "" {
		rows, err = s.pool.Query(ctx, `
			SELECT id, definition_id, temporal_id, temporal_run, status, input, output, started_at, finished_at
			FROM workflow.runs WHERE definition_id = $1
			ORDER BY started_at DESC LIMIT $2`, definitionID, limit)
	} else {
		rows, err = s.pool.Query(ctx, `
			SELECT id, definition_id, temporal_id, temporal_run, status, input, output, started_at, finished_at
			FROM workflow.runs
			ORDER BY started_at DESC LIMIT $1`, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("workflowstore.ListRuns: query: %w", err)
	}
	defer rows.Close()

	var runs []WorkflowRun
	for rows.Next() {
		run, err := scanRun(rows)
		if err != nil {
			return nil, fmt.Errorf("workflowstore.ListRuns: scan: %w", err)
		}
		runs = append(runs, *run)
	}
	return runs, rows.Err()
}

// UpdateRunStatus updates a run's status. Status must be one of
// "running", "completed", "failed", or "cancelled"; any other value is
// rejected.
//
// Behavior matrix (status × output):
//   - running, output=="": update only the status column.
//   - running, output!="": update only the status column AND log a
//     warning. The schema models output as a terminal-state result;
//     supplying it on the running transition is almost certainly a
//     caller bug. The output argument is silently dropped (rather than
//     written) so the eventual terminal-state record from the workflow
//     remains the source of truth, but the warning surfaces the
//     mistake.
//   - terminal, output=="": only status and finished_at are set; the
//     existing output column is preserved. This is what apiserver's
//     getRun reconciliation does — it learns the terminal state from
//     Temporal without knowing the actual output payload, and must not
//     clobber what the workflow itself recorded.
//   - terminal, output!="": status, output, and finished_at are all set.
func (s *Store) UpdateRunStatus(id, status, output string) error {
	if !validRunStatuses[status] {
		return fmt.Errorf("workflowstore.UpdateRunStatus: invalid run status: %q", status)
	}
	if s.closed.Load() {
		return ErrClosed
	}

	ctx, cancel := context.WithTimeout(context.Background(), pgStoreQueryTimeout)
	defer cancel()

	now := time.Now().UTC()
	var err error
	switch {
	case status == "running":
		if output != "" {
			// Output on the "running" transition is dropped on purpose;
			// warn so the caller bug isn't invisible.
			s.logger.WithField("run_id", id).Warn("workflowstore.UpdateRunStatus(running) called with non-empty output; output ignored")
		}
		_, err = s.pool.Exec(ctx,
			`UPDATE workflow.runs SET status = $1 WHERE id = $2`,
			status, id)
	case output == "":
		// Terminal status without an output payload — preserve any
		// output already on the row.
		_, err = s.pool.Exec(ctx,
			`UPDATE workflow.runs SET status = $1, finished_at = $2 WHERE id = $3`,
			status, now, id)
	default:
		_, err = s.pool.Exec(ctx,
			`UPDATE workflow.runs SET status = $1, output = $2, finished_at = $3 WHERE id = $4`,
			status, output, now, id)
	}
	if err != nil {
		return fmt.Errorf("workflowstore.UpdateRunStatus: exec: %w", err)
	}
	return nil
}

// --- scan helpers ---

type scannable interface {
	Scan(dest ...any) error
}

func scanDefinition(row scannable) (*WorkflowDefinition, error) {
	var def WorkflowDefinition
	if err := row.Scan(
		&def.ID, &def.Name, &def.Description, &def.Definition,
		&def.CreatedAt, &def.UpdatedAt,
	); err != nil {
		return nil, err
	}
	def.CreatedAt = def.CreatedAt.UTC()
	def.UpdatedAt = def.UpdatedAt.UTC()
	return &def, nil
}

func scanRun(row scannable) (*WorkflowRun, error) {
	var (
		run        WorkflowRun
		output     *string
		finishedAt *time.Time
	)
	if err := row.Scan(
		&run.ID, &run.DefinitionID, &run.TemporalID, &run.TemporalRun,
		&run.Status, &run.Input, &output, &run.StartedAt, &finishedAt,
	); err != nil {
		return nil, err
	}
	if output != nil {
		run.Output = *output
	}
	run.StartedAt = run.StartedAt.UTC()
	if finishedAt != nil {
		t := finishedAt.UTC()
		run.FinishedAt = &t
	}
	return &run, nil
}
