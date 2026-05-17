package workflows

import (
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-evolve/dataset-manager/activities"
)

// TransformDatasetInput drives a format conversion that produces a new
// version of an existing dataset.
type TransformDatasetInput struct {
	DatasetID       string
	SourceVersionID uuid.UUID
	TargetFormat    string // "parquet" | "jsonl" | ...
	Notes           string
}

// TransformDatasetOutput is structurally identical to
// ImportDatasetOutput so CLI / dashboard code can render either via
// the same shape.
type TransformDatasetOutput struct {
	VersionID uuid.UUID
	Version   int
	RowCount  int64
	ByteCount int64
	Format    string
	FileCount int
}

// TransformDatasetWorkflow orchestrates BeginVersion -> ConvertFiles ->
// FinalizeVersion, with FailVersion as the catch path. Same retry
// posture as ImportDatasetWorkflow: per-activity MaximumAttempts=1
// because partial re-runs would collide on the dataset_files unique
// constraint.
func TransformDatasetWorkflow(ctx workflow.Context, in TransformDatasetInput) (*TransformDatasetOutput, error) {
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
		Format:    in.TargetFormat,
	}).Get(ctx, &begin); err != nil {
		return nil, err
	}

	var converted activities.ConvertFilesOutput
	convErr := workflow.ExecuteActivity(ctx, a.ConvertFiles, activities.ConvertFilesInput{
		DatasetID:       in.DatasetID,
		SourceVersionID: in.SourceVersionID,
		TargetVersionID: begin.VersionID,
		TargetVersion:   begin.Version,
		TargetFormat:    in.TargetFormat,
	}).Get(ctx, &converted)
	if convErr != nil {
		_ = workflow.ExecuteActivity(ctx, a.FailVersion, activities.FailVersionInput{
			VersionID: begin.VersionID,
			Reason:    convErr.Error(),
		}).Get(ctx, nil)
		return nil, convErr
	}

	if err := workflow.ExecuteActivity(ctx, a.FinalizeVersion, activities.FinalizeVersionInput{
		VersionID: begin.VersionID,
		RowCount:  converted.RowCount,
		ByteCount: converted.ByteCount,
		Format:    converted.Format,
	}).Get(ctx, nil); err != nil {
		_ = workflow.ExecuteActivity(ctx, a.FailVersion, activities.FailVersionInput{
			VersionID: begin.VersionID,
			Reason:    "finalize: " + err.Error(),
		}).Get(ctx, nil)
		return nil, err
	}

	return &TransformDatasetOutput{
		VersionID: begin.VersionID,
		Version:   begin.Version,
		RowCount:  converted.RowCount,
		ByteCount: converted.ByteCount,
		Format:    converted.Format,
		FileCount: converted.FileCount,
	}, nil
}
