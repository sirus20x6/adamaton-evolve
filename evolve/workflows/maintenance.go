package workflows

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-evolve/evolve/activities"
)

// Stable Temporal Schedule IDs for the housekeeping workflows. Kept as
// consts so the schedule bootstrap (workerentry.EnsureSchedules) and any
// future trigger/inspect tooling agree on the names.
const (
	ScheduleIDPurgeJobs      = "evo-purge-jobs"
	ScheduleIDCleanupWorker  = "evo-cleanup-workers"
	ScheduleIDAnalyzeDistill = "evo-analyze-distill-candidates"
)

// PurgeJobsWorkflowInput configures a retention run. RetentionDays + Limit
// pass through to the activity; MaxBatches bounds how many delete batches a
// single workflow run issues so it can't loop unbounded.
type PurgeJobsWorkflowInput struct {
	RetentionDays int `json:"retention_days,omitempty"`
	Limit         int `json:"limit,omitempty"`
	MaxBatches    int `json:"max_batches,omitempty"`
}

// PurgeJobsWorkflowResult summarises a run: total rows deleted across batches
// and the purgeable backlog still outstanding.
type PurgeJobsWorkflowResult struct {
	Deleted   int `json:"deleted"`
	Remaining int `json:"remaining"`
}

// PurgeJobsWorkflow drains old terminal-status evo.jobs rows in bounded
// batches until the backlog is empty or MaxBatches is hit. Scheduled daily;
// each batch is a small bounded DELETE so the workflow stays cheap even when
// a big backlog has built up.
func PurgeJobsWorkflow(ctx workflow.Context, in PurgeJobsWorkflowInput) (*PurgeJobsWorkflowResult, error) {
	logger := workflow.GetLogger(ctx)
	if in.MaxBatches <= 0 {
		in.MaxBatches = 20
	}

	actCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    1 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    30 * time.Second,
			MaximumAttempts:    3,
		},
	})

	result := &PurgeJobsWorkflowResult{}
	var ma *activities.MaintenanceActivities
	for i := 0; i < in.MaxBatches; i++ {
		var out *activities.PurgeJobsOutput
		if err := workflow.ExecuteActivity(actCtx, ma.PurgeOldJobs, activities.PurgeJobsInput{
			RetentionDays: in.RetentionDays,
			Limit:         in.Limit,
		}).Get(actCtx, &out); err != nil {
			return result, err
		}
		if out == nil {
			break
		}
		result.Deleted += out.Deleted
		result.Remaining = out.Remaining
		// Stop when nothing was deleted (backlog drained) or none remain.
		if out.Deleted == 0 || out.Remaining == 0 {
			break
		}
	}

	logger.Info("PurgeJobsWorkflow complete",
		"deleted", result.Deleted, "remaining", result.Remaining)
	return result, nil
}

// CleanupWorkersWorkflowInput passes through to the activity.
type CleanupWorkersWorkflowInput struct {
	StaleAfterMinutes int `json:"stale_after_minutes,omitempty"`
	RemoveAfterDays   int `json:"remove_after_days,omitempty"`
}

// CleanupWorkersWorkflowResult summarises one sweep.
type CleanupWorkersWorkflowResult struct {
	MarkedOffline int `json:"marked_offline"`
	Removed       int `json:"removed"`
}

// CleanupWorkersWorkflow runs a single stale-worker sweep. It's a one-shot
// activity call (no batching needed — the UPDATE/DELETE are set-based) fired
// on a short interval so dead workers are retired from the Nodes UI quickly.
func CleanupWorkersWorkflow(ctx workflow.Context, in CleanupWorkersWorkflowInput) (*CleanupWorkersWorkflowResult, error) {
	logger := workflow.GetLogger(ctx)
	actCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 2 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    1 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    30 * time.Second,
			MaximumAttempts:    3,
		},
	})

	var ma *activities.MaintenanceActivities
	var out *activities.CleanupWorkersOutput
	if err := workflow.ExecuteActivity(actCtx, ma.CleanupStaleWorkers, activities.CleanupWorkersInput{
		StaleAfterMinutes: in.StaleAfterMinutes,
		RemoveAfterDays:   in.RemoveAfterDays,
	}).Get(actCtx, &out); err != nil {
		return nil, err
	}
	result := &CleanupWorkersWorkflowResult{}
	if out != nil {
		result.MarkedOffline = out.MarkedOffline
		result.Removed = out.Removed
	}
	logger.Info("CleanupWorkersWorkflow complete",
		"marked_offline", result.MarkedOffline, "removed", result.Removed)
	return result, nil
}

// AnalyzeDistillCandidatesWorkflowResult reports whether the ANALYZE ran.
type AnalyzeDistillCandidatesWorkflowResult struct {
	Analyzed bool `json:"analyzed"`
}

// AnalyzeDistillCandidatesWorkflow runs a single ANALYZE on
// evo.distill_candidates so the partial index from migration 0009 keeps fresh
// planner stats and the trainer dataprep SELECT stays off a full table scan.
// One-shot activity call (ANALYZE is set-based and cheap); scheduled on an
// interval well inside the window where stats would otherwise drift between
// autovacuum passes.
func AnalyzeDistillCandidatesWorkflow(ctx workflow.Context) (*AnalyzeDistillCandidatesWorkflowResult, error) {
	logger := workflow.GetLogger(ctx)
	actCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 2 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    1 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    30 * time.Second,
			MaximumAttempts:    3,
		},
	})

	var ma *activities.MaintenanceActivities
	var out *activities.AnalyzeDistillCandidatesOutput
	if err := workflow.ExecuteActivity(actCtx, ma.AnalyzeDistillCandidates).Get(actCtx, &out); err != nil {
		return nil, err
	}
	result := &AnalyzeDistillCandidatesWorkflowResult{}
	if out != nil {
		result.Analyzed = out.Analyzed
	}
	logger.Info("AnalyzeDistillCandidatesWorkflow complete", "analyzed", result.Analyzed)
	return result, nil
}
