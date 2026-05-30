package workerentry

// Embedding-backfill schedule bootstrap. Mirrors
// knowledge/skills/workerentry/schedule.go for the Create call shape
// and the already-exists tolerance.

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"

	"github.com/sirus20x6/adamaton-evolve/evolve/workflows"
)

// EnsureSchedules installs the evolve subsystem's Temporal Schedules:
// the embedding backfill, the jobs-retention purge, the stale-worker
// cleanup, and the distill_candidates ANALYZE. Callers (evo-worker main or
// the consolidated adamaton-worker) invoke it once at boot after Register,
// log-and-continue on error.
//
// The ensures are independent — a failure in one is collected and
// the others still attempt to install, so a single already-running schedule
// quirk can't block the rest. The first non-nil error is returned (others
// are logged) so the caller's existing log-and-continue handling is intact.
func EnsureSchedules(ctx context.Context, c client.Client, taskQueue string, logger *logrus.Logger) error {
	if logger == nil {
		logger = logrus.New()
	}
	var firstErr error
	for _, ensure := range []func(context.Context, client.Client, string, *logrus.Logger) error{
		ensureEmbedBacklogSchedule,
		ensurePurgeJobsSchedule,
		ensureCleanupWorkersSchedule,
		ensureAnalyzeDistillSchedule,
	} {
		if err := ensure(ctx, c, taskQueue, logger); err != nil {
			logger.WithError(err).Warn("EnsureSchedules: a schedule failed to install")
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// ensureEmbedBacklogSchedule installs the 15-minute Temporal Schedule
// that fires EmbedBacklogWorkflow to embed insights left with
// embedding=NULL (dashboard-API writes, or activity writes made while
// the embedder was down). The workflow is a cheap no-op when the
// embedder is offline, so a tight interval is safe — it self-drains
// the backlog within ~15 min of the embedder coming back.
//
// Idempotent: when the schedule already exists, Create returns an
// error we recognise via isAlreadyExistsErr and treat as success.
func ensureEmbedBacklogSchedule(ctx context.Context, c client.Client, taskQueue string, logger *logrus.Logger) error {
	scheduleClient := c.ScheduleClient()
	_, err := scheduleClient.Create(ctx, client.ScheduleOptions{
		ID: workflows.ScheduleIDEmbedBacklog,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{
				{Every: 15 * time.Minute},
			},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        workflows.ScheduleIDEmbedBacklog,
			Workflow:  workflows.EmbedBacklogWorkflow,
			TaskQueue: taskQueue,
			Args:      []interface{}{workflows.EmbedBacklogInput{}},
		},
		// SKIP: a prior backfill may still be draining a large backlog
		// when the next tick fires. EmbedBacklog's UPDATE is guarded by
		// "embedding IS NULL", so two copies would be safe — but there's
		// no point running them concurrently against one embedder.
		Overlap: enums.SCHEDULE_OVERLAP_POLICY_SKIP,
		// If Temporal was down across scheduled times, fire just one
		// make-up run within the past hour rather than a backlog of them.
		CatchupWindow: 1 * time.Hour,
		Note:          "embed insights with NULL embedding",
	})
	if err != nil {
		if isAlreadyExistsErr(err) {
			logger.WithField("schedule_id", workflows.ScheduleIDEmbedBacklog).
				Info("embed-backlog schedule already exists; reusing")
			return nil
		}
		return err
	}
	logger.WithField("schedule_id", workflows.ScheduleIDEmbedBacklog).
		Info("embed-backlog schedule created")
	return nil
}

// ensurePurgeJobsSchedule installs the daily Temporal Schedule that fires
// PurgeJobsWorkflow to trim old terminal-status rows from evo.jobs. The
// dispatch ledger grows one row per submitted job and is never cleaned
// inline, so without this the table accumulates forever. Daily cadence
// keeps the per-run delete volume small; the workflow itself batches.
//
// Idempotent via isAlreadyExistsErr, same as the embed-backlog schedule.
func ensurePurgeJobsSchedule(ctx context.Context, c client.Client, taskQueue string, logger *logrus.Logger) error {
	scheduleClient := c.ScheduleClient()
	_, err := scheduleClient.Create(ctx, client.ScheduleOptions{
		ID: workflows.ScheduleIDPurgeJobs,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{
				{Every: 24 * time.Hour},
			},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        workflows.ScheduleIDPurgeJobs,
			Workflow:  workflows.PurgeJobsWorkflow,
			TaskQueue: taskQueue,
			Args:      []interface{}{workflows.PurgeJobsWorkflowInput{}},
		},
		// A prior purge that's still draining a huge backlog shouldn't be
		// stacked on by the next daily tick; the delete is idempotent but
		// running two at once just contends on the same rows.
		Overlap: enums.SCHEDULE_OVERLAP_POLICY_SKIP,
		// Missing a daily run is harmless — the next run picks up the same
		// (slightly larger) backlog. One make-up run is plenty.
		CatchupWindow: 1 * time.Hour,
		Note:          "purge old terminal-status evo.jobs rows",
	})
	if err != nil {
		if isAlreadyExistsErr(err) {
			logger.WithField("schedule_id", workflows.ScheduleIDPurgeJobs).
				Info("purge-jobs schedule already exists; reusing")
			return nil
		}
		return err
	}
	logger.WithField("schedule_id", workflows.ScheduleIDPurgeJobs).
		Info("purge-jobs schedule created")
	return nil
}

// ensureCleanupWorkersSchedule installs the Temporal Schedule that fires
// CleanupWorkersWorkflow to mark stale (non-heartbeating) workers offline.
// A worker killed without a clean shutdown (OOM, SIGKILL, power loss) never
// runs its Close()-time offline write, so its evo.workers row stays 'active'
// and the Nodes UI shows a ghost. This sweep retires those rows. Fires every
// 2 minutes so the dashboard reflects reality quickly.
//
// Idempotent via isAlreadyExistsErr.
func ensureCleanupWorkersSchedule(ctx context.Context, c client.Client, taskQueue string, logger *logrus.Logger) error {
	scheduleClient := c.ScheduleClient()
	_, err := scheduleClient.Create(ctx, client.ScheduleOptions{
		ID: workflows.ScheduleIDCleanupWorker,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{
				{Every: 2 * time.Minute},
			},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        workflows.ScheduleIDCleanupWorker,
			Workflow:  workflows.CleanupWorkersWorkflow,
			TaskQueue: taskQueue,
			Args:      []interface{}{workflows.CleanupWorkersWorkflowInput{}},
		},
		// The sweep is a set-based UPDATE/DELETE; overlapping runs would just
		// no-op against each other, but skipping keeps it tidy.
		Overlap:       enums.SCHEDULE_OVERLAP_POLICY_SKIP,
		CatchupWindow: 5 * time.Minute,
		Note:          "mark stale (non-heartbeating) workers offline",
	})
	if err != nil {
		if isAlreadyExistsErr(err) {
			logger.WithField("schedule_id", workflows.ScheduleIDCleanupWorker).
				Info("cleanup-workers schedule already exists; reusing")
			return nil
		}
		return err
	}
	logger.WithField("schedule_id", workflows.ScheduleIDCleanupWorker).
		Info("cleanup-workers schedule created")
	return nil
}

// ensureAnalyzeDistillSchedule installs the Temporal Schedule that fires
// AnalyzeDistillCandidatesWorkflow to refresh planner statistics on
// evo.distill_candidates. Migration 0009's partial index
// (distill_candidates_unused_idx) only stays useful while stats track the
// shrinking fraction of unconsumed valid_correction rows; if autovacuum's
// ANALYZE lags, the trainer dataprep SELECT can revert to a full scan. Hourly
// keeps stats fresh between autovacuum passes without meaningful cost (ANALYZE
// on this small table is cheap).
//
// Idempotent via isAlreadyExistsErr.
func ensureAnalyzeDistillSchedule(ctx context.Context, c client.Client, taskQueue string, logger *logrus.Logger) error {
	scheduleClient := c.ScheduleClient()
	_, err := scheduleClient.Create(ctx, client.ScheduleOptions{
		ID: workflows.ScheduleIDAnalyzeDistill,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{
				{Every: 1 * time.Hour},
			},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        workflows.ScheduleIDAnalyzeDistill,
			Workflow:  workflows.AnalyzeDistillCandidatesWorkflow,
			TaskQueue: taskQueue,
		},
		// ANALYZE is idempotent and quick; overlapping runs would just
		// re-collect the same stats, but skipping keeps it tidy.
		Overlap:       enums.SCHEDULE_OVERLAP_POLICY_SKIP,
		CatchupWindow: 1 * time.Hour,
		Note:          "refresh planner stats on evo.distill_candidates",
	})
	if err != nil {
		if isAlreadyExistsErr(err) {
			logger.WithField("schedule_id", workflows.ScheduleIDAnalyzeDistill).
				Info("analyze-distill schedule already exists; reusing")
			return nil
		}
		return err
	}
	logger.WithField("schedule_id", workflows.ScheduleIDAnalyzeDistill).
		Info("analyze-distill schedule created")
	return nil
}

// isAlreadyExistsErr recognises the schedule-already-exists case. The
// Go SDK surfaces it as *serviceerror.AlreadyExists (gRPC code 6),
// checked via errors.As; the lowercase-substring fallback covers
// transports/wrappers that strip the typed error shape.
func isAlreadyExistsErr(err error) bool {
	if err == nil {
		return false
	}
	var ae *serviceerror.AlreadyExists
	if errors.As(err, &ae) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "already exists") || strings.Contains(msg, "alreadyexists")
}
