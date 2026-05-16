package workflows

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamomaton-evolve/evolve/activities"
)

// EvolutionWorkflowInput drives a single-population evolutionary run.
// Phase 2.0 — no MAP-Elites, no islands, no real mutator yet (the
// identity mutator just feeds the sampled parent's source through to
// the evaluator, so we exercise the loop structure without LLM cost).
type EvolutionWorkflowInput struct {
	RunID         string `json:"run_id"`
	TaskPath      string `json:"task_path"`
	SeedPath      string `json:"seed_path"`
	SeedSource    string `json:"seed_source"`
	Iterations    int    `json:"iterations"`
	Hardware      string `json:"hardware,omitempty"`
	NCorrectness  int    `json:"n_correctness,omitempty"`
	NTrial        int    `json:"n_trial,omitempty"`
	EvalTimeoutSecs int  `json:"eval_timeout_secs,omitempty"`
	// SkipEval bypasses the GPU subprocess (each iteration persists
	// compiled=false / correct=false). Phase-1 plumbing test path.
	SkipEval bool `json:"skip_eval,omitempty"`

	// Mutator config. When MutatorModel is empty MutatorDryRun is
	// forced true to avoid surprise LLM cost. The system message is
	// passed through so the activity is fully reproducible from
	// inputs.
	MutatorModel         string `json:"mutator_model,omitempty"`
	MutatorDryRun        bool   `json:"mutator_dry_run,omitempty"`
	MutatorSystemMessage string `json:"mutator_system_message,omitempty"`

	// Memory config. MemoryEnabled gates both QueryInsights (before
	// each mutate) and WriteInsight (after each persist). Setting
	// MemoryEnabled but no Domain still works — domain just doesn't
	// narrow the SQL. InsightThreshold is the minimum speedup ratio
	// vs the run's prior best for a candidate's transformation to be
	// worth recording (0 disables WriteInsight entirely).
	MemoryEnabled          bool    `json:"memory_enabled,omitempty"`
	MemoryDomain           string  `json:"memory_domain,omitempty"`
	MemoryTopK             int     `json:"memory_top_k,omitempty"`
	DeepResearchCollection string  `json:"deepresearch_collection,omitempty"`
	InsightThreshold       float64 `json:"insight_threshold,omitempty"`
}

// EvolutionWorkflowResult summarises the run: how many programs were
// persisted and the id of the best one by speedup (NULL when nothing
// was correct).
type EvolutionWorkflowResult struct {
	ProgramsPersisted int      `json:"programs_persisted"`
	BestProgramID     *int64   `json:"best_program_id,omitempty"`
	BestSpeedup       *float64 `json:"best_speedup,omitempty"`
}

// EvolutionWorkflow loops Iterations times:
//
//	SampleParent → (identity mutator: candidate = parent source) →
//	EvaluateKernel → Persist.
//
// When SkipEval=true the EvaluateKernel call is short-circuited so
// the loop can be exercised end-to-end without a live GPU/torch env.
//
// Real MutateActivity slots into this workflow at the marked spot
// once the opencode subprocess driver lands in Phase 2 proper. The
// rest of the loop structure (sampling, persistence, lineage,
// progress counting) is what this workflow exists to prove out.
func EvolutionWorkflow(ctx workflow.Context, in EvolutionWorkflowInput) (*EvolutionWorkflowResult, error) {
	logger := workflow.GetLogger(ctx)
	if in.Iterations <= 0 {
		in.Iterations = 1
	}
	if in.NCorrectness <= 0 {
		in.NCorrectness = 3
	}
	if in.NTrial <= 0 {
		in.NTrial = 100
	}
	timeout := in.EvalTimeoutSecs
	if timeout <= 0 {
		timeout = 300
	}

	logger.Info("EvolutionWorkflow start",
		"run_id", in.RunID,
		"iterations", in.Iterations,
		"skip_eval", in.SkipEval,
	)

	sampleCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		HeartbeatTimeout:    5 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    1 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    10 * time.Second,
			MaximumAttempts:    3,
		},
	})

	evalCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Duration(timeout+30) * time.Second,
		HeartbeatTimeout:    30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	})

	persistCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		HeartbeatTimeout:    10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	})

	mutateCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		HeartbeatTimeout:    30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    5 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    20 * time.Second,
			MaximumAttempts:    2,
		},
	})

	mutatorDryRun := in.MutatorDryRun || in.MutatorModel == ""
	memoryEnabled := in.MemoryEnabled
	memoryTopK := in.MemoryTopK
	if memoryTopK <= 0 {
		memoryTopK = 5
	}
	insightThreshold := in.InsightThreshold
	if insightThreshold <= 0 {
		insightThreshold = 1.10 // 10% over the prior best
	}

	memoryCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		HeartbeatTimeout:    10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    2 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    10 * time.Second,
			MaximumAttempts:    2,
		},
	})

	persisted := 0
	var bestID *int64
	var bestSpeedup *float64

	// Consecutive-mutate-failure killswitch: when the mutator throws
	// N times in a row (quota exhausted, opencode broken, model 404)
	// we'd otherwise burn through every remaining iteration with the
	// same deterministic error. Abort early so the operator sees the
	// real failure rather than an empty run.
	const maxConsecutiveMutateFailures = 3
	mutateFailures := 0

	for gen := 0; gen < in.Iterations; gen++ {
		var sa *activities.SampleActivities
		var parent *activities.SampleParentOutput
		if err := workflow.ExecuteActivity(sampleCtx, sa.SampleParent, activities.SampleParentInput{
			RunID:      in.RunID,
			SeedSource: in.SeedSource,
			Strategy:   "elite",
		}).Get(sampleCtx, &parent); err != nil {
			logger.Warn("SampleParent failed; aborting loop", "gen", gen, "error", err)
			break
		}

		// Memory retrieval BEFORE mutate. Stays best-effort — when
		// the embedder or DR sidecar is unreachable the workflow
		// continues with an empty memory blob rather than failing.
		var memoryBlob string
		if memoryEnabled {
			var mema *activities.MemoryActivities
			queryText := summarisePromptForMemory(parent.Source, in.MutatorSystemMessage)
			var qOut *activities.MemoryQueryOutput
			if err := workflow.ExecuteActivity(memoryCtx, mema.QueryInsights, activities.MemoryQueryInput{
				Query:                  queryText,
				Domain:                 in.MemoryDomain,
				TopK:                   memoryTopK,
				DeepResearchCollection: in.DeepResearchCollection,
			}).Get(memoryCtx, &qOut); err != nil {
				logger.Warn("MemoryActivity.QueryInsights failed; continuing without memory", "gen", gen, "error", err)
			} else if qOut != nil {
				memoryBlob = formatMemorySnippets(qOut.Snippets)
			}
		}

		// MutateActivity stages the parent + memory blob, calls
		// opencode (or runs in dry-run identity mode), and writes the
		// result to a per-call sandbox. The candidate path is what
		// EvaluateKernel reads. mutatorDryRun=true forces the
		// identity mutator path — the workflow goes through the same
		// code as a real mutation but no LLM is invoked.
		var ma *activities.MutateActivities
		var mutateOut *activities.MutateOutput
		if err := workflow.ExecuteActivity(mutateCtx, ma.Mutate, activities.MutateInput{
			ParentSource:  parent.Source,
			Memory:        memoryBlob,
			SystemMessage: in.MutatorSystemMessage,
			Model:         in.MutatorModel,
			DryRun:        mutatorDryRun,
			Meta: map[string]string{
				"generation": fmt.Sprintf("%d", gen),
				"run_id":     in.RunID,
			},
		}).Get(mutateCtx, &mutateOut); err != nil {
			mutateFailures++
			logger.Warn("MutateActivity failed",
				"gen", gen,
				"error", err,
				"consecutive_failures", mutateFailures,
			)
			if mutateFailures >= maxConsecutiveMutateFailures {
				return &EvolutionWorkflowResult{
					ProgramsPersisted: persisted,
					BestProgramID:     bestID,
					BestSpeedup:       bestSpeedup,
				}, fmt.Errorf("aborting after %d consecutive mutate failures (likely quota exhausted or persistent error): %w",
					mutateFailures, err)
			}
			continue
		}
		mutateFailures = 0
		candidateSource := mutateOut.CandidateSource
		candidatePath := mutateOut.CandidatePath

		var ea *activities.KernelEvaluatorActivities
		var evalOut *activities.KernelEvalOutput
		if in.SkipEval {
			evalOut = &activities.KernelEvalOutput{
				Compiled:  false,
				Correct:   false,
				Metrics:   map[string]interface{}{"skip_eval": true, "generation": gen},
				Artifacts: map[string]interface{}{"reason": "EvolutionWorkflowInput.SkipEval=true"},
			}
		} else {
			if err := workflow.ExecuteActivity(evalCtx, ea.EvaluateKernel, activities.KernelEvalInput{
				CandidatePath:  candidatePath,
				TaskPath:       in.TaskPath,
				NCorrectness:   in.NCorrectness,
				NTrial:         in.NTrial,
				Hardware:       hardwareOrDefault(in.Hardware),
				TimeoutSeconds: timeout,
			}).Get(evalCtx, &evalOut); err != nil {
				logger.Warn("EvaluateKernel failed", "gen", gen, "error", err)
				continue
			}
		}

		var pa *activities.PersistActivities
		var pOut *activities.PersistOutput
		if err := workflow.ExecuteActivity(persistCtx, pa.Persist, activities.PersistInput{
			RunID:      in.RunID,
			ParentID:   parent.ParentID,
			Source:     candidateSource,
			Backend:    "pytorch",
			Generation: gen,
			Compiled:   evalOut.Compiled,
			Correct:    evalOut.Correct,
			Speedup:    evalOut.Speedup,
			Metrics:    evalOut.Metrics,
			Artifacts:  evalOut.Artifacts,
		}).Get(persistCtx, &pOut); err != nil {
			logger.Warn("Persist failed", "gen", gen, "error", err)
			continue
		}

		persisted++
		priorBest := bestSpeedup
		if evalOut.Correct && evalOut.Speedup != nil {
			if bestSpeedup == nil || *evalOut.Speedup > *bestSpeedup {
				id := pOut.ProgramID
				speedup := *evalOut.Speedup
				bestID = &id
				bestSpeedup = &speedup
			}
		}

		// Memory write AFTER persist, gated on speedup * threshold.
		// We bypass when the prior best is nil (the first correct
		// candidate isn't a "transformation" — it's the baseline
		// that the run started from). Subsequent improvements record
		// what changed. Title + body are placeholders until Phase 3.5
		// when we ask an LLM to summarise the diff; for now we
		// record the structural metadata so the row exists.
		if memoryEnabled && evalOut.Correct && evalOut.Speedup != nil && priorBest != nil {
			if *evalOut.Speedup > *priorBest*insightThreshold {
				var mema *activities.MemoryActivities
				title := fmt.Sprintf("speedup %.3fx in run %s gen %d", *evalOut.Speedup, in.RunID, gen)
				body := fmt.Sprintf(
					"Run %s improved from prior best %.4fx to %.4fx at generation %d.\n\nCandidate program id: %d.\nTransformation summary: <pending LLM summarisation>.\n",
					in.RunID, *priorBest, *evalOut.Speedup, gen, pOut.ProgramID,
				)
				domainTag := in.MemoryDomain
				if domainTag == "" {
					domainTag = "kernel"
				}
				progID := pOut.ProgramID
				if err := workflow.ExecuteActivity(memoryCtx, mema.WriteInsight, activities.MemoryWriteInput{
					Domain:          domainTag,
					Title:           title,
					Body:            body,
					Tags:            []string{"auto", "speedup-improvement"},
					SourceProgramID: &progID,
				}).Get(memoryCtx, nil); err != nil {
					logger.Warn("MemoryActivity.WriteInsight failed; continuing", "gen", gen, "error", err)
				}
			}
		}
	}

	logger.Info("EvolutionWorkflow done",
		"persisted", persisted,
		"best_id", bestID,
		"best_speedup", bestSpeedup,
	)
	return &EvolutionWorkflowResult{
		ProgramsPersisted: persisted,
		BestProgramID:     bestID,
		BestSpeedup:       bestSpeedup,
	}, nil
}
