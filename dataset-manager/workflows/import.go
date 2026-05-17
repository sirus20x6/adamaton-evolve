// Package workflows holds Temporal workflows for the dataset-manager.
// Workflows compose activities; they hold no business logic of their
// own beyond orchestration + error mapping.
package workflows

import (
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-evolve/dataset-manager/activities"
)

// ImportDatasetInput drives an end-to-end import: pick the next
// version under DatasetID, fetch from SourceKind/SourceRef, upload, and
// flip the version to ready.
type ImportDatasetInput struct {
	DatasetID  string
	SourceKind string // "local" | "huggingface" | "kaggle"
	SourceRef  string
	Notes      string
}

// ImportDatasetOutput is what callers (CLI tail, dashboard) display.
type ImportDatasetOutput struct {
	VersionID uuid.UUID
	Version   int
	RowCount  int64
	ByteCount int64
	Format    string
	FileCount int
}

// ImportDatasetWorkflow orchestrates BeginVersion -> ImportFiles ->
// FinalizeVersion. On ImportFiles failure it best-effort calls
// FailVersion so the dataset_versions row reflects the terminal state,
// then surfaces the original import error.
//
// Retry policy: every activity has MaximumAttempts=1 because none of
// them are safe to partially re-run — BeginVersion produces a new
// version row on each attempt (we'd leak rows), ImportFiles inserts
// dataset_files under a UNIQUE constraint (we'd dup-error mid-stream),
// FinalizeVersion is idempotent but pointless to retry without a fresh
// row. Workflow-level retries (re-running the whole import) are the
// supported recovery path.
func ImportDatasetWorkflow(ctx workflow.Context, in ImportDatasetInput) (*ImportDatasetOutput, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Minute,
		HeartbeatTimeout:    2 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	})

	var a *activities.Activities

	var begin activities.BeginVersionOutput
	if err := workflow.ExecuteActivity(ctx, a.BeginVersion, activities.BeginVersionInput{
		DatasetID: in.DatasetID,
		Notes:     in.Notes,
	}).Get(ctx, &begin); err != nil {
		return nil, err
	}

	var imported activities.ImportFilesOutput
	importErr := workflow.ExecuteActivity(ctx, a.ImportFiles, activities.ImportFilesInput{
		DatasetID:  in.DatasetID,
		VersionID:  begin.VersionID,
		Version:    begin.Version,
		SourceKind: in.SourceKind,
		SourceRef:  in.SourceRef,
	}).Get(ctx, &imported)
	if importErr != nil {
		// Best-effort: mark the version failed so readers don't see a
		// stuck 'importing' row. Discard the FailVersion error — we
		// must return the original import error to the workflow caller.
		_ = workflow.ExecuteActivity(ctx, a.FailVersion, activities.FailVersionInput{
			VersionID: begin.VersionID,
			Reason:    importErr.Error(),
		}).Get(ctx, nil)
		return nil, importErr
	}

	if err := workflow.ExecuteActivity(ctx, a.FinalizeVersion, activities.FinalizeVersionInput{
		VersionID: begin.VersionID,
		RowCount:  imported.RowCount,
		ByteCount: imported.ByteCount,
		Format:    imported.Format,
	}).Get(ctx, nil); err != nil {
		// Finalize failed after files are durably written + recorded.
		// Mark failed for visibility; the rows + objects can be
		// reconciled manually.
		_ = workflow.ExecuteActivity(ctx, a.FailVersion, activities.FailVersionInput{
			VersionID: begin.VersionID,
			Reason:    "finalize: " + err.Error(),
		}).Get(ctx, nil)
		return nil, err
	}

	return &ImportDatasetOutput{
		VersionID: begin.VersionID,
		Version:   begin.Version,
		RowCount:  imported.RowCount,
		ByteCount: imported.ByteCount,
		Format:    imported.Format,
		FileCount: imported.FileCount,
	}, nil
}
