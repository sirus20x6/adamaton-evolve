package workflows

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamomaton-evolve/evolve/activities"
)

// EvaluateWorkflowInput is the workflow's parameter bundle.
//
// CandidateSource is the actual Python source the loop is evaluating
// (so the persisted evo.programs.source column carries the real code,
// not just a filesystem path that may move). CandidatePath is what the
// subprocess actually reads — typically a tmpfile written by the
// MutateActivity. When the two refer to the same content this is
// redundant; when they differ (e.g., we want to record the canonical
// source pre-formatting) the workflow can hand us both.
type EvaluateWorkflowInput struct {
	RunID           string  `json:"run_id"`
	TaskPath        string  `json:"task_path"`
	CandidatePath   string  `json:"candidate_path"`
	CandidateSource string  `json:"candidate_source"`
	Backend         string  `json:"backend,omitempty"`
	Hardware        string  `json:"hardware,omitempty"`
	ParentID        *int64  `json:"parent_id,omitempty"`
	Island          int     `json:"island,omitempty"`
	Generation      int     `json:"generation,omitempty"`
	Cell            []int   `json:"cell,omitempty"`
	NCorrectness    int     `json:"n_correctness,omitempty"`
	NTrial          int     `json:"n_trial,omitempty"`
	Seed            int     `json:"seed,omitempty"`
	EvalTimeoutSecs int     `json:"eval_timeout_secs,omitempty"`
	// SkipEval bypasses the GPU subprocess and persists with
	// compiled=false / correct=false. Useful for plumbing tests when
	// the eval env isn't ready.
	SkipEval bool `json:"skip_eval,omitempty"`
}

// EvaluateWorkflowResult echoes the program id + the eval verdict so
// callers don't have to round-trip Postgres to learn the outcome.
type EvaluateWorkflowResult struct {
	ProgramID int64    `json:"program_id"`
	Compiled  bool     `json:"compiled"`
	Correct   bool     `json:"correct"`
	Speedup   *float64 `json:"speedup,omitempty"`
}

// EvaluateWorkflow chains EvaluateKernel → Persist. Both activities
// are treated as mutating (MaximumAttempts=1) because each is
// expensive (GPU compute) or has user-visible side effects
// (Postgres write).
//
// The "fake mutator" / "identity candidate" case from Phase 1 is
// handled by callers feeding the reference task path as the
// candidate path — no special workflow branching needed.
func EvaluateWorkflow(ctx workflow.Context, in EvaluateWorkflowInput) (*EvaluateWorkflowResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("EvaluateWorkflow start",
		"run_id", in.RunID,
		"task", in.TaskPath,
		"candidate", in.CandidatePath,
	)

	timeout := in.EvalTimeoutSecs
	if timeout <= 0 {
		timeout = 300
	}

	evalCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Duration(timeout+30) * time.Second,
		HeartbeatTimeout:    30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	})

	var eval *activities.KernelEvalOutput
	if in.SkipEval {
		// Plumbing-only path. Synthesise an "unknown" verdict so the
		// row lands in evo.programs and the workflow can be exercised
		// without a GPU.
		eval = &activities.KernelEvalOutput{
			Compiled:  false,
			Correct:   false,
			Metrics:   map[string]interface{}{"skip_eval": true},
			Artifacts: map[string]interface{}{"reason": "EvaluateWorkflowInput.SkipEval=true"},
		}
	} else {
		var ea *activities.KernelEvaluatorActivities
		err := workflow.ExecuteActivity(evalCtx, ea.EvaluateKernel, activities.KernelEvalInput{
			CandidatePath:  in.CandidatePath,
			TaskPath:       in.TaskPath,
			NCorrectness:   in.NCorrectness,
			NTrial:         in.NTrial,
			Seed:           in.Seed,
			Hardware:       hardwareOrDefault(in.Hardware),
			TimeoutSeconds: timeout,
		}).Get(evalCtx, &eval)
		if err != nil {
			logger.Warn("EvaluateKernel failed", "error", err)
			return nil, err
		}
	}

	persistCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		HeartbeatTimeout:    10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	})

	var pa *activities.PersistActivities
	var pOut *activities.PersistOutput
	err := workflow.ExecuteActivity(persistCtx, pa.Persist, activities.PersistInput{
		RunID:      in.RunID,
		ParentID:   in.ParentID,
		Source:     in.CandidateSource,
		Backend:    in.Backend,
		Island:     in.Island,
		Generation: in.Generation,
		Cell:       in.Cell,
		Compiled:   eval.Compiled,
		Correct:    eval.Correct,
		Speedup:    eval.Speedup,
		Metrics:    eval.Metrics,
		Artifacts:  eval.Artifacts,
	}).Get(persistCtx, &pOut)
	if err != nil {
		logger.Warn("Persist failed", "error", err)
		return nil, err
	}

	logger.Info("EvaluateWorkflow done",
		"program_id", pOut.ProgramID,
		"compiled", eval.Compiled,
		"correct", eval.Correct,
	)
	return &EvaluateWorkflowResult{
		ProgramID: pOut.ProgramID,
		Compiled:  eval.Compiled,
		Correct:   eval.Correct,
		Speedup:   eval.Speedup,
	}, nil
}

// hardwareOrDefault returns the input or "blackwell" if unset. We
// can't read env vars inside a deterministic workflow body — the
// caller (evo-cli / Mutate→Evaluate chain) is responsible for
// resolving EVO_HARDWARE before invoking the workflow.
func hardwareOrDefault(h string) string {
	if h != "" {
		return h
	}
	return "blackwell"
}
