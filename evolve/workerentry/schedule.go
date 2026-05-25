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

// EnsureSchedules installs the evolve subsystem's Temporal Schedules.
// Today that's just the embedding backfill; callers (evo-worker main
// or the consolidated adamaton-worker) invoke it once at boot after
// Register, log-and-continue on error.
func EnsureSchedules(ctx context.Context, c client.Client, taskQueue string, logger *logrus.Logger) error {
	if logger == nil {
		logger = logrus.New()
	}
	return ensureEmbedBacklogSchedule(ctx, c, taskQueue, logger)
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
