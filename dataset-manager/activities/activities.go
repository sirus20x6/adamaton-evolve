// Package activities implements the Temporal activity surface for the
// dataset-manager. Every write that should be retryable, observable in
// workflow history, or coordinated across multiple steps flows through
// here — direct DB writes from the CLI are reserved for control-plane
// metadata (register/list/show) only.
package activities

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamaton-evolve/dataset-manager/blob"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/importer"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/store"
)

// Deps is the wiring every activity method needs. Held as one struct so
// the worker bootstrap can pass it once and the activities receiver
// holds them through its lifetime.
type Deps struct {
	Store     *store.Store
	Blob      blob.Backend
	Importers map[string]importer.Importer
	Logger    *logrus.Logger
}

// Activities is the receiver type Temporal registers. All exported
// methods on this type are activity entry points.
type Activities struct {
	Deps
}

// New builds an Activities receiver. importers is keyed by source kind
// ("local", "huggingface", "kaggle"); pass nil entries for kinds the
// current binary should not handle.
func New(deps Deps) *Activities {
	if deps.Logger == nil {
		deps.Logger = logrus.New()
	}
	if deps.Importers == nil {
		deps.Importers = map[string]importer.Importer{}
	}
	return &Activities{Deps: deps}
}

// BeginVersionInput tells BeginVersion which dataset to create a new
// version for. The dataset row must already exist (created via
// adam-dataset register or a direct INSERT).
type BeginVersionInput struct {
	DatasetID string
	Notes     string
	Format    string // initial format guess; overwritten by FinalizeVersion based on actual files
}

// BeginVersionOutput identifies the newly-created dataset_versions row
// that the rest of the workflow operates against.
type BeginVersionOutput struct {
	VersionID uuid.UUID
	Version   int
}

// BeginVersion allocates the next monotonic version number under
// DatasetID and inserts a dataset_versions row in status='importing'.
// Atomic via a single SQL statement so two concurrent workflows on the
// same dataset can never collide on (dataset_id, version) — the UNIQUE
// constraint will reject the loser and Temporal's retry policy promotes
// it to a NewID() on the next attempt.
func (a *Activities) BeginVersion(ctx context.Context, in BeginVersionInput) (*BeginVersionOutput, error) {
	if in.DatasetID == "" {
		return nil, errors.New("BeginVersion: DatasetID is required")
	}
	if in.Format == "" {
		in.Format = "jsonl"
	}

	var (
		versionID uuid.UUID
		version   int
	)
	err := a.Store.Pool.QueryRow(ctx, `
        INSERT INTO evo_datasets.dataset_versions
            (dataset_id, version, status, format, notes)
        VALUES ($1,
                (SELECT COALESCE(MAX(version), 0) + 1
                 FROM evo_datasets.dataset_versions WHERE dataset_id = $1),
                'importing', $2, $3)
        RETURNING id, version
    `, in.DatasetID, in.Format, in.Notes).Scan(&versionID, &version)
	if err != nil {
		return nil, fmt.Errorf("BeginVersion: %w", err)
	}
	a.Logger.WithFields(logrus.Fields{
		"dataset_id": in.DatasetID,
		"version":    version,
		"version_id": versionID,
	}).Info("dataset version begin")
	return &BeginVersionOutput{VersionID: versionID, Version: version}, nil
}

// FinalizeVersionInput closes out a successfully-imported version by
// flipping its status to 'ready' and stamping totals.
type FinalizeVersionInput struct {
	VersionID uuid.UUID
	RowCount  int64
	ByteCount int64
	Format    string // "jsonl" | "parquet" | "csv" | "mixed"
}

// FinalizeVersion is idempotent — if the row is already 'ready' the
// UPDATE silently matches zero rows and we return nil. Failure to find
// the row is treated as a hard error because something has gone wrong
// in workflow state if FinalizeVersion fires for a non-existent version.
func (a *Activities) FinalizeVersion(ctx context.Context, in FinalizeVersionInput) error {
	if in.VersionID == uuid.Nil {
		return errors.New("FinalizeVersion: VersionID is required")
	}
	if in.Format == "" {
		in.Format = "mixed"
	}
	tag, err := a.Store.Pool.Exec(ctx, `
        UPDATE evo_datasets.dataset_versions
        SET status       = 'ready',
            row_count    = $2,
            byte_count   = $3,
            format       = $4,
            finalized_at = NOW()
        WHERE id = $1
          AND status IN ('importing', 'transforming', 'ready')
    `, in.VersionID, in.RowCount, in.ByteCount, in.Format)
	if err != nil {
		return fmt.Errorf("FinalizeVersion: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("FinalizeVersion: no row matched (version_id=%s, possibly in terminal failed/deleted state)", in.VersionID)
	}
	a.Logger.WithFields(logrus.Fields{
		"version_id": in.VersionID,
		"row_count":  in.RowCount,
		"byte_count": in.ByteCount,
		"format":     in.Format,
	}).Info("dataset version ready")
	return nil
}

// FailVersionInput marks a version as failed and records the reason.
type FailVersionInput struct {
	VersionID uuid.UUID
	Reason    string
}

// FailVersion is called from the workflow's catch path. Idempotent for
// the same reason FinalizeVersion is — a duplicate FailVersion is a
// no-op once the row is already in 'failed'.
func (a *Activities) FailVersion(ctx context.Context, in FailVersionInput) error {
	if in.VersionID == uuid.Nil {
		return errors.New("FailVersion: VersionID is required")
	}
	_, err := a.Store.Pool.Exec(ctx, `
        UPDATE evo_datasets.dataset_versions
        SET status       = 'failed',
            notes        = LEFT($2, 4000),
            finalized_at = NOW()
        WHERE id = $1 AND status != 'failed'
    `, in.VersionID, in.Reason)
	if err != nil {
		return fmt.Errorf("FailVersion: %w", err)
	}
	a.Logger.WithFields(logrus.Fields{
		"version_id": in.VersionID,
		"reason":     in.Reason,
	}).Warn("dataset version failed")
	return nil
}

// inTx runs fn inside a pgx transaction. Used by ImportFiles to insert
// the per-file rows + the sources row in one atomic batch.
func (a *Activities) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := a.Store.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
