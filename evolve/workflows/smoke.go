package workflows

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamomaton-evolve/evolve/activities"
)

// SmokeWorkflowInput tells SmokeWorkflow which evo.runs row to
// associate the smoke insert with, plus which domain to tag.
type SmokeWorkflowInput struct {
	RunID  string `json:"run_id"`
	Domain string `json:"domain"`
}

// SmokeWorkflowResult echoes the program id that was inserted.
type SmokeWorkflowResult struct {
	ProgramID int64 `json:"program_id"`
}

// SmokeWorkflow inserts one row into evo.programs and returns its id.
// Mirrors gogents/workflows/delegation_workflow.go's single-activity
// pattern: the activity does all the real work, the workflow exists
// only to make it durable and visible in the Temporal UI.
//
// Used for one-shot Phase 0 verification. The richer EvaluateWorkflow
// and EvolutionWorkflow do the real evaluation chains.
func SmokeWorkflow(ctx workflow.Context, in SmokeWorkflowInput) (*SmokeWorkflowResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("SmokeWorkflow start", "run_id", in.RunID, "domain", in.Domain)

	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		HeartbeatTimeout:    10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    2 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    10 * time.Second,
			MaximumAttempts:    2,
		},
	})

	var a *activities.SmokeActivities
	var out *activities.SmokeOutput
	err := workflow.ExecuteActivity(ctx, a.InsertSmoke, activities.SmokeInput{
		RunID:  in.RunID,
		Domain: in.Domain,
		From:   "SmokeWorkflow",
	}).Get(ctx, &out)
	if err != nil {
		logger.Warn("SmokeWorkflow activity failed", "error", err)
		return nil, err
	}

	logger.Info("SmokeWorkflow done", "program_id", out.ProgramID)
	return &SmokeWorkflowResult{ProgramID: out.ProgramID}, nil
}
