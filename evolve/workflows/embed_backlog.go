package workflows

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-evolve/evolve/activities"
)

// ScheduleIDEmbedBacklog is the stable Temporal Schedule ID that fires
// EmbedBacklogWorkflow on an interval (installed by
// workerentry.EnsureSchedules). Kept as a const so the bootstrap and
// any future trigger/inspect tooling agree on the name.
const ScheduleIDEmbedBacklog = "evo-embed-backlog"

// EmbedBacklogInput configures one backlog-draining run. Batch is the
// per-activity-call cap; MaxBatches bounds a single workflow run so it
// can't loop unbounded if rows are being written as fast as they're
// embedded. Both have sensible defaults.
type EmbedBacklogInput struct {
	Batch      int `json:"batch,omitempty"`
	MaxBatches int `json:"max_batches,omitempty"`
}

// EmbedBacklogResult summarises a run: total rows embedded across the
// batches it ran, and the NULL-embedding count still outstanding.
type EmbedBacklogResult struct {
	Embedded  int `json:"embedded"`
	Remaining int `json:"remaining"`
}

// EmbedBacklogWorkflow drains insights left with embedding=NULL by
// calling MemoryActivities.EmbedBacklog in batches until the backlog is
// empty, the embedder is unavailable, or MaxBatches is hit.
//
// This is the scheduled backfill the inline embed in WriteInsight
// can't cover: rows written through the dashboard API (which never
// embeds) and rows written while the embedder was down. The schedule
// fires every 15 minutes; when the embedder is offline (e.g. vLLM down
// for training), EmbedBacklog returns EmbedderUsed=false and this
// workflow stops after one cheap call, retrying on the next tick.
func EmbedBacklogWorkflow(ctx workflow.Context, in EmbedBacklogInput) (*EmbedBacklogResult, error) {
	logger := workflow.GetLogger(ctx)
	if in.Batch <= 0 {
		in.Batch = 64
	}
	if in.MaxBatches <= 0 {
		in.MaxBatches = 50
	}

	actCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Minute,
		HeartbeatTimeout:    1 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    1 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    10 * time.Second,
			MaximumAttempts:    3,
		},
	})

	result := &EmbedBacklogResult{}
	var mema *activities.MemoryActivities
	for i := 0; i < in.MaxBatches; i++ {
		var out *activities.EmbedBacklogOutput
		if err := workflow.ExecuteActivity(actCtx, mema.EmbedBacklog, activities.EmbedBacklogInput{
			Batch: in.Batch,
		}).Get(actCtx, &out); err != nil {
			return result, err
		}
		if out == nil {
			break
		}
		result.Embedded += out.Embedded
		result.Remaining = out.Remaining
		// Stop when the embedder is offline (wait for the next tick) or
		// the backlog is drained.
		if !out.EmbedderUsed || out.Remaining == 0 || out.Embedded == 0 {
			break
		}
	}

	logger.Info("EmbedBacklogWorkflow complete",
		"embedded", result.Embedded,
		"remaining", result.Remaining,
	)
	return result, nil
}
