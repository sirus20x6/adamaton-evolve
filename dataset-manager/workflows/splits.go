package workflows

import (
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-evolve/dataset-manager/activities"
)

// MakeSplitsInput is the workflow-level wrapper around the activity
// input — workflows take pointer-free shapes so they're easy to drive
// from the CLI / dashboard.
type MakeSplitsInput struct {
	VersionID  uuid.UUID
	Name       string
	Salt       string
	Ratios     []float32
	SplitNames []string
}

// MakeSplitsOutput surfaces the resulting dataset_splits.id.
type MakeSplitsOutput struct {
	SplitID uuid.UUID
}

// MakeSplitsWorkflow is a thin Temporal wrapper around the MakeSplits
// activity so callers get observable workflow history + standard retry
// semantics for free. MaximumAttempts=1 because the activity already
// rejects duplicate split names via the dataset_splits UNIQUE
// constraint, so retries would just re-fail on the second attempt.
func MakeSplitsWorkflow(ctx workflow.Context, in MakeSplitsInput) (*MakeSplitsOutput, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 15 * time.Minute,
		HeartbeatTimeout:    1 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	})
	var a *activities.Activities
	var out activities.MakeSplitsOutput
	if err := workflow.ExecuteActivity(ctx, a.MakeSplits, activities.MakeSplitsInput{
		VersionID:  in.VersionID,
		Name:       in.Name,
		Salt:       in.Salt,
		Ratios:     in.Ratios,
		SplitNames: in.SplitNames,
	}).Get(ctx, &out); err != nil {
		return nil, err
	}
	return &MakeSplitsOutput{SplitID: out.SplitID}, nil
}

// MakeKFoldSplitsInput drives a k-fold partition workflow.
type MakeKFoldSplitsInput struct {
	VersionID  uuid.UUID
	K          int
	Salt       string
	NamePrefix string
}

// MakeKFoldSplitsOutput returns the IDs of each fold's split-set.
type MakeKFoldSplitsOutput struct {
	SplitIDs []uuid.UUID
}

// MakeKFoldSplitsWorkflow wraps the MakeKFoldSplits activity.
func MakeKFoldSplitsWorkflow(ctx workflow.Context, in MakeKFoldSplitsInput) (*MakeKFoldSplitsOutput, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Minute,
		HeartbeatTimeout:    2 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	})
	var a *activities.Activities
	var out activities.MakeKFoldSplitsOutput
	if err := workflow.ExecuteActivity(ctx, a.MakeKFoldSplits, activities.MakeKFoldSplitsInput{
		VersionID:  in.VersionID,
		K:          in.K,
		Salt:       in.Salt,
		NamePrefix: in.NamePrefix,
	}).Get(ctx, &out); err != nil {
		return nil, err
	}
	return &MakeKFoldSplitsOutput{SplitIDs: out.SplitIDs}, nil
}

// RecordQualityObservationInput is the workflow-level shape.
type RecordQualityObservationInput struct {
	DatasetVersionID uuid.UUID
	DistillRunID     uuid.UUID
	EvalDelta        *float32
	Won              *bool
	RawMetrics       map[string]any
}

// RecordQualityObservationOutput identifies the inserted row.
type RecordQualityObservationOutput struct {
	ObservationID uuid.UUID
}

// RecordQualityObservationWorkflow is a thin Temporal wrapper around a
// single insert activity. Exists so the CLI / dashboard can call it
// uniformly with every other dataset-manager write, and so the row
// appears in workflow history for audit.
func RecordQualityObservationWorkflow(ctx workflow.Context, in RecordQualityObservationInput) (*RecordQualityObservationOutput, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 1 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	})
	var a *activities.Activities
	var out activities.QualityObservationOutput
	if err := workflow.ExecuteActivity(ctx, a.RecordQualityObservation, activities.QualityObservationInput{
		DatasetVersionID: in.DatasetVersionID,
		DistillRunID:     in.DistillRunID,
		EvalDelta:        in.EvalDelta,
		Won:              in.Won,
		RawMetrics:       in.RawMetrics,
	}).Get(ctx, &out); err != nil {
		return nil, err
	}
	return &RecordQualityObservationOutput{ObservationID: out.ObservationID}, nil
}
