package workflows

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/sirus20x6/adamaton-evolve/evolve/activities"
)

// stubEmbedBacklog returns the queued outputs in order, repeating the
// last one once exhausted. Lets a test script a multi-batch run.
func stubEmbedBacklog(outs []*activities.EmbedBacklogOutput) func(context.Context, activities.EmbedBacklogInput) (*activities.EmbedBacklogOutput, error) {
	i := 0
	return func(_ context.Context, _ activities.EmbedBacklogInput) (*activities.EmbedBacklogOutput, error) {
		out := outs[i]
		if i < len(outs)-1 {
			i++
		}
		return out, nil
	}
}

func TestEmbedBacklogWorkflow_DrainsThenStops(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(EmbedBacklogWorkflow)
	env.RegisterActivityWithOptions(
		stubEmbedBacklog([]*activities.EmbedBacklogOutput{
			{Embedded: 64, Remaining: 64, EmbedderUsed: true},
			{Embedded: 64, Remaining: 0, EmbedderUsed: true},
		}),
		activity.RegisterOptions{Name: "EmbedBacklog"},
	)

	env.ExecuteWorkflow(EmbedBacklogWorkflow, EmbedBacklogInput{Batch: 64, MaxBatches: 50})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var res EmbedBacklogResult
	require.NoError(t, env.GetWorkflowResult(&res))
	require.Equal(t, 128, res.Embedded)
	require.Equal(t, 0, res.Remaining)
}

func TestEmbedBacklogWorkflow_StopsWhenEmbedderOffline(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(EmbedBacklogWorkflow)
	calls := 0
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ activities.EmbedBacklogInput) (*activities.EmbedBacklogOutput, error) {
			calls++
			return &activities.EmbedBacklogOutput{Embedded: 0, Remaining: 12, EmbedderUsed: false}, nil
		},
		activity.RegisterOptions{Name: "EmbedBacklog"},
	)

	env.ExecuteWorkflow(EmbedBacklogWorkflow, EmbedBacklogInput{Batch: 64, MaxBatches: 50})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var res EmbedBacklogResult
	require.NoError(t, env.GetWorkflowResult(&res))
	require.Equal(t, 1, calls, "should stop after a single call when embedder is offline")
	require.Equal(t, 0, res.Embedded)
	require.Equal(t, 12, res.Remaining)
}
