package workflows

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/sirus20x6/adamaton-evolve/evolve/activities"
)

func TestPurgeJobsWorkflow_LoopsUntilDrained(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(PurgeJobsWorkflow)

	outs := []*activities.PurgeJobsOutput{
		{Deleted: 1000, Remaining: 500},
		{Deleted: 500, Remaining: 0},
	}
	i := 0
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ activities.PurgeJobsInput) (*activities.PurgeJobsOutput, error) {
			out := outs[i]
			if i < len(outs)-1 {
				i++
			}
			return out, nil
		},
		activity.RegisterOptions{Name: "PurgeOldJobs"},
	)

	env.ExecuteWorkflow(PurgeJobsWorkflow, PurgeJobsWorkflowInput{MaxBatches: 20})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var res PurgeJobsWorkflowResult
	require.NoError(t, env.GetWorkflowResult(&res))
	require.Equal(t, 1500, res.Deleted)
	require.Equal(t, 0, res.Remaining)
}

func TestPurgeJobsWorkflow_StopsWhenNothingDeleted(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(PurgeJobsWorkflow)
	calls := 0
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ activities.PurgeJobsInput) (*activities.PurgeJobsOutput, error) {
			calls++
			return &activities.PurgeJobsOutput{Deleted: 0, Remaining: 0}, nil
		},
		activity.RegisterOptions{Name: "PurgeOldJobs"},
	)

	env.ExecuteWorkflow(PurgeJobsWorkflow, PurgeJobsWorkflowInput{MaxBatches: 20})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, 1, calls, "should stop after one empty batch")
}

func TestCleanupWorkersWorkflow_ReturnsActivityResult(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(CleanupWorkersWorkflow)
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ activities.CleanupWorkersInput) (*activities.CleanupWorkersOutput, error) {
			return &activities.CleanupWorkersOutput{MarkedOffline: 2, Removed: 1}, nil
		},
		activity.RegisterOptions{Name: "CleanupStaleWorkers"},
	)

	env.ExecuteWorkflow(CleanupWorkersWorkflow, CleanupWorkersWorkflowInput{StaleAfterMinutes: 5})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var res CleanupWorkersWorkflowResult
	require.NoError(t, env.GetWorkflowResult(&res))
	require.Equal(t, 2, res.MarkedOffline)
	require.Equal(t, 1, res.Removed)
}
