// evo-cli is the operator entrypoint for the evolutionary loop.
// Subcommands:
//
//	init-db  Apply the evo schema migrations.
//	smoke    Fire SmokeWorkflow against a running evo-worker and print
//	         the inserted program id.
//
// Both subcommands honour POSTGRES_DSN + TEMPORAL_ADDRESS env vars with
// localhost defaults. Phase 1+ will add more subcommands (run, status,
// best) as the EvolutionWorkflow lands.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	"go.temporal.io/sdk/client"

	"github.com/sirus20x6/adamomaton-evolve/evolve/store"
	"github.com/sirus20x6/adamomaton-evolve/evolve/workflows"
)

const (
	defaultDSN       = "postgres://postgres@localhost:5432/postgres?sslmode=disable"
	defaultTemporal  = "localhost:7233"
	defaultTaskQueue = "evo"
	defaultNamespace = "default"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "init-db":
		initDB(os.Args[2:])
	case "smoke":
		smoke(os.Args[2:])
	case "eval":
		evalCmd(os.Args[2:])
	case "run":
		runCmd(os.Args[2:])
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand: %s\n\n", os.Args[1])
		usage()
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `evo-cli — operator entrypoint for the evolutionary loop

usage:
  evo-cli init-db   Apply evo schema migrations.
  evo-cli smoke     Fire SmokeWorkflow and print the inserted program id.
  evo-cli eval      Fire EvaluateWorkflow against a (task, candidate) pair
                    and print the resulting program id + verdict.
  evo-cli run       Fire EvolutionWorkflow against a task for N iterations.

env:
  POSTGRES_DSN       Postgres DSN (default: %s)
  TEMPORAL_ADDRESS   Temporal frontend address (default: %s)
  EVO_TASK_QUEUE     Task queue (default: %s)
  TEMPORAL_NAMESPACE Namespace (default: %s)
`, defaultDSN, defaultTemporal, defaultTaskQueue, defaultNamespace)
	os.Exit(2)
}

func initDB(args []string) {
	fs := flag.NewFlagSet("init-db", flag.ExitOnError)
	dsn := fs.String("dsn", envOr("POSTGRES_DSN", defaultDSN), "Postgres DSN")
	_ = fs.Parse(args)

	logger := logrus.New()
	logger.SetFormatter(&logrus.TextFormatter{FullTimestamp: true})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	st, err := store.Open(ctx, *dsn, logger)
	if err != nil {
		log.Fatalf("init-db: %v", err)
	}
	defer st.Close()

	logger.Info("evo schema applied")
}

func smoke(args []string) {
	fs := flag.NewFlagSet("smoke", flag.ExitOnError)
	temporalAddr := fs.String("temporal", envOr("TEMPORAL_ADDRESS", defaultTemporal), "Temporal frontend address")
	taskQueue := fs.String("queue", envOr("EVO_TASK_QUEUE", defaultTaskQueue), "Task queue")
	namespace := fs.String("namespace", envOr("TEMPORAL_NAMESPACE", defaultNamespace), "Temporal namespace")
	domain := fs.String("domain", "kernel", "Domain tag for the smoke program")
	dsn := fs.String("dsn", envOr("POSTGRES_DSN", defaultDSN), "Postgres DSN (used to insert the parent evo.runs row before firing)")
	_ = fs.Parse(args)

	logger := logrus.New()
	logger.SetFormatter(&logrus.TextFormatter{FullTimestamp: true})

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// The SmokeActivity FKs to evo.runs, which FKs to evo.tasks, so we
	// have to land both parent rows before firing the workflow.
	st, err := store.Open(ctx, *dsn, logger)
	if err != nil {
		log.Fatalf("smoke: open store: %v", err)
	}
	defer st.Close()

	taskID := "smoke-task-" + uuid.New().String()[:8]
	runID := "smoke-run-" + uuid.New().String()[:8]
	if _, err := st.Pool.Exec(ctx,
		`INSERT INTO evo.tasks (id, domain, name, level, seed_program) VALUES ($1, $2, $3, 0, '')`,
		taskID, *domain, "smoke-task-from-evo-cli"); err != nil {
		log.Fatalf("smoke: insert evo.tasks: %v", err)
	}
	if _, err := st.Pool.Exec(ctx,
		`INSERT INTO evo.runs (id, task_id, status) VALUES ($1, $2, 'running')`,
		runID, taskID); err != nil {
		log.Fatalf("smoke: insert evo.runs: %v", err)
	}

	c, err := client.Dial(client.Options{
		HostPort:  *temporalAddr,
		Namespace: *namespace,
		Identity:  "evo-cli",
	})
	if err != nil {
		log.Fatalf("smoke: dial temporal: %v", err)
	}
	defer c.Close()

	workflowID := "evo-smoke-" + uuid.New().String()[:8]
	logger.WithFields(logrus.Fields{
		"workflow_id": workflowID,
		"task_queue":  *taskQueue,
		"run_id":      runID,
	}).Info("firing SmokeWorkflow")

	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        workflowID,
		TaskQueue: *taskQueue,
	}, workflows.SmokeWorkflow, workflows.SmokeWorkflowInput{
		RunID:  runID,
		Domain: *domain,
	})
	if err != nil {
		log.Fatalf("smoke: ExecuteWorkflow: %v", err)
	}

	var out workflows.SmokeWorkflowResult
	if err := run.Get(ctx, &out); err != nil {
		log.Fatalf("smoke: workflow result: %v", err)
	}

	logger.WithFields(logrus.Fields{
		"program_id":  out.ProgramID,
		"workflow_id": workflowID,
		"temporal_id": run.GetID(),
		"temporal_rn": run.GetRunID(),
	}).Info("SmokeWorkflow finished")

	fmt.Printf("inserted evo.programs.id=%d (run_id=%s task_id=%s)\n", out.ProgramID, runID, taskID)
}

func evalCmd(args []string) {
	fs := flag.NewFlagSet("eval", flag.ExitOnError)
	temporalAddr := fs.String("temporal", envOr("TEMPORAL_ADDRESS", defaultTemporal), "Temporal frontend address")
	taskQueue := fs.String("queue", envOr("EVO_TASK_QUEUE", defaultTaskQueue), "Task queue")
	namespace := fs.String("namespace", envOr("TEMPORAL_NAMESPACE", defaultNamespace), "Temporal namespace")
	dsn := fs.String("dsn", envOr("POSTGRES_DSN", defaultDSN), "Postgres DSN (for the parent runs/tasks rows)")
	taskPath := fs.String("task", "", "Path to the reference task .py")
	candidatePath := fs.String("candidate", "", "Path to the candidate .py (= task path for an identity-mutator smoke)")
	runID := fs.String("run-id", "", "Existing evo.runs.id; auto-created if empty")
	domain := fs.String("domain", "kernel", "Domain tag for any auto-created run")
	hardware := fs.String("hardware", envOr("EVO_HARDWARE", "blackwell"), "Hardware tag")
	skipEval := fs.Bool("skip-eval", false, "Skip the GPU eval; persist with compiled=false (plumbing test)")
	nCorrect := fs.Int("n-correctness", 3, "Correctness trials")
	nTrial := fs.Int("n-trial", 100, "Timing trials")
	timeoutSecs := fs.Int("eval-timeout", 300, "Per-eval timeout (seconds)")
	_ = fs.Parse(args)

	if *taskPath == "" || *candidatePath == "" {
		fmt.Fprintln(os.Stderr, "evo-cli eval: --task and --candidate are required")
		os.Exit(2)
	}

	absTask, err := filepath.Abs(*taskPath)
	if err != nil {
		log.Fatalf("eval: resolve task path: %v", err)
	}
	absCand, err := filepath.Abs(*candidatePath)
	if err != nil {
		log.Fatalf("eval: resolve candidate path: %v", err)
	}

	candidateSource, err := os.ReadFile(absCand)
	if err != nil {
		log.Fatalf("eval: read candidate source: %v", err)
	}

	logger := logrus.New()
	logger.SetFormatter(&logrus.TextFormatter{FullTimestamp: true})

	// Eval can take minutes; give the workflow ample wall-clock plus
	// padding for queue waits and persist.
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(*timeoutSecs+120)*time.Second)
	defer cancel()

	// Auto-create the parent evo.tasks + evo.runs if no run-id was
	// supplied. This makes one-off `evo-cli eval` invocations
	// self-contained — operators don't have to pre-stage rows.
	resolvedRun := *runID
	if resolvedRun == "" {
		st, err := store.Open(ctx, *dsn, logger)
		if err != nil {
			log.Fatalf("eval: open store: %v", err)
		}
		defer st.Close()

		taskID := "eval-" + uuid.New().String()[:8]
		resolvedRun = "run-" + uuid.New().String()[:8]
		if _, err := st.Pool.Exec(ctx,
			`INSERT INTO evo.tasks (id, domain, name, level, seed_program) VALUES ($1, $2, $3, 0, '')`,
			taskID, *domain, "evo-cli eval autocreate",
		); err != nil {
			log.Fatalf("eval: insert evo.tasks: %v", err)
		}
		if _, err := st.Pool.Exec(ctx,
			`INSERT INTO evo.runs (id, task_id, status) VALUES ($1, $2, 'running')`,
			resolvedRun, taskID,
		); err != nil {
			log.Fatalf("eval: insert evo.runs: %v", err)
		}
		logger.WithField("run_id", resolvedRun).Info("autocreated evo.runs row")
	}

	c, err := client.Dial(client.Options{
		HostPort:  *temporalAddr,
		Namespace: *namespace,
		Identity:  "evo-cli-eval",
	})
	if err != nil {
		log.Fatalf("eval: dial temporal: %v", err)
	}
	defer c.Close()

	workflowID := "evo-eval-" + uuid.New().String()[:8]
	logger.WithFields(logrus.Fields{
		"workflow_id": workflowID,
		"task_queue":  *taskQueue,
		"task":        absTask,
		"candidate":   absCand,
		"skip_eval":   *skipEval,
	}).Info("firing EvaluateWorkflow")

	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        workflowID,
		TaskQueue: *taskQueue,
	}, workflows.EvaluateWorkflow, workflows.EvaluateWorkflowInput{
		RunID:           resolvedRun,
		TaskPath:        absTask,
		CandidatePath:   absCand,
		CandidateSource: string(candidateSource),
		Backend:         "pytorch",
		Hardware:        *hardware,
		NCorrectness:    *nCorrect,
		NTrial:          *nTrial,
		EvalTimeoutSecs: *timeoutSecs,
		SkipEval:        *skipEval,
	})
	if err != nil {
		log.Fatalf("eval: ExecuteWorkflow: %v", err)
	}

	var out workflows.EvaluateWorkflowResult
	if err := run.Get(ctx, &out); err != nil {
		log.Fatalf("eval: workflow result: %v", err)
	}

	speedupStr := "<none>"
	if out.Speedup != nil {
		speedupStr = fmt.Sprintf("%.4f", *out.Speedup)
	}
	logger.WithFields(logrus.Fields{
		"program_id":  out.ProgramID,
		"compiled":    out.Compiled,
		"correct":     out.Correct,
		"speedup":     speedupStr,
		"workflow_id": workflowID,
	}).Info("EvaluateWorkflow finished")

	fmt.Printf("program_id=%d compiled=%v correct=%v speedup=%s (run_id=%s)\n",
		out.ProgramID, out.Compiled, out.Correct, speedupStr, resolvedRun)
}

func runCmd(args []string) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	temporalAddr := fs.String("temporal", envOr("TEMPORAL_ADDRESS", defaultTemporal), "Temporal frontend address")
	taskQueue := fs.String("queue", envOr("EVO_TASK_QUEUE", defaultTaskQueue), "Task queue")
	namespace := fs.String("namespace", envOr("TEMPORAL_NAMESPACE", defaultNamespace), "Temporal namespace")
	dsn := fs.String("dsn", envOr("POSTGRES_DSN", defaultDSN), "Postgres DSN")
	taskPath := fs.String("task", "", "Reference task .py")
	seedPath := fs.String("seed", "", "Seed candidate .py (defaults to --task if unset)")
	domain := fs.String("domain", "kernel", "Domain tag")
	hardware := fs.String("hardware", envOr("EVO_HARDWARE", "blackwell"), "Hardware tag")
	iterations := fs.Int("iterations", 5, "Loop iterations")
	skipEval := fs.Bool("skip-eval", false, "Plumbing mode: skip the GPU eval")
	nCorrect := fs.Int("n-correctness", 3, "Per-eval correctness trials")
	nTrial := fs.Int("n-trial", 100, "Per-eval timing trials")
	timeoutSecs := fs.Int("eval-timeout", 300, "Per-eval timeout (seconds)")
	wfTimeoutSecs := fs.Int("workflow-timeout", 0, "Whole-workflow wall-clock budget (seconds; 0=auto from iterations*eval-timeout)")
	mutateModel := fs.String("mutate-model", "", "Mutator model in provider/model form (e.g. anthropic/claude-opus-4). Empty ⇒ identity mutator (no LLM cost).")
	mutateDryRun := fs.Bool("mutate-dry-run", false, "Force identity mutator even if --mutate-model is set")
	mutateSystemMessage := fs.String("mutate-system-message", "", "System message handed to the mutator LLM")
	memoryEnabled := fs.Bool("memory", false, "Enable QueryInsights before mutate + WriteInsight after improvements")
	memoryDomain := fs.String("memory-domain", "", "Filter insights to this domain (e.g. 'kernel')")
	memoryTopK := fs.Int("memory-top-k", 5, "Insights retrieved per iteration")
	drCollection := fs.String("deepresearch-collection", "", "Deepresearcher library collection to merge with insights")
	insightThreshold := fs.Float64("insight-threshold", 1.10, "Speedup multiplier vs prior best required to record an insight")
	_ = fs.Parse(args)

	if *taskPath == "" {
		fmt.Fprintln(os.Stderr, "evo-cli run: --task is required")
		os.Exit(2)
	}
	if *seedPath == "" {
		*seedPath = *taskPath
	}

	absTask, err := filepath.Abs(*taskPath)
	if err != nil {
		log.Fatalf("run: resolve task: %v", err)
	}
	absSeed, err := filepath.Abs(*seedPath)
	if err != nil {
		log.Fatalf("run: resolve seed: %v", err)
	}
	seedSource, err := os.ReadFile(absSeed)
	if err != nil {
		log.Fatalf("run: read seed: %v", err)
	}

	logger := logrus.New()
	logger.SetFormatter(&logrus.TextFormatter{FullTimestamp: true})

	wfBudget := *wfTimeoutSecs
	if wfBudget <= 0 {
		// Generous default: each iter gets eval-timeout + 60s slack,
		// plus a flat 120s for startup/queueing.
		wfBudget = (*timeoutSecs+60)**iterations + 120
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(wfBudget)*time.Second)
	defer cancel()

	st, err := store.Open(ctx, *dsn, logger)
	if err != nil {
		log.Fatalf("run: open store: %v", err)
	}
	defer st.Close()

	taskID := "evo-task-" + uuid.New().String()[:8]
	runID := "evo-run-" + uuid.New().String()[:8]
	if _, err := st.Pool.Exec(ctx,
		`INSERT INTO evo.tasks (id, domain, name, level, seed_program) VALUES ($1, $2, $3, 0, $4)`,
		taskID, *domain, "evo-cli run autocreate", string(seedSource),
	); err != nil {
		log.Fatalf("run: insert evo.tasks: %v", err)
	}
	// Build the run config JSON via encoding/json — fmt.Sprintf with
	// %q produces Go-quoted strings (e.g. backslash escapes for
	// non-ASCII) which is NOT valid JSON. json.Marshal is the only
	// safe way to encode arbitrary --hardware strings without
	// breaking the column on operator-supplied input.
	cfg := map[string]any{
		"iterations": *iterations,
		"skip_eval":  *skipEval,
		"hardware":   *hardware,
	}
	cfgBlob, err := json.Marshal(cfg)
	if err != nil {
		log.Fatalf("run: marshal cfg: %v", err)
	}
	if _, err := st.Pool.Exec(ctx,
		`INSERT INTO evo.runs (id, task_id, config, status) VALUES ($1, $2, $3, 'running')`,
		runID, taskID, string(cfgBlob),
	); err != nil {
		log.Fatalf("run: insert evo.runs: %v", err)
	}

	c, err := client.Dial(client.Options{
		HostPort:  *temporalAddr,
		Namespace: *namespace,
		Identity:  "evo-cli-run",
	})
	if err != nil {
		log.Fatalf("run: dial temporal: %v", err)
	}
	defer c.Close()

	workflowID := "evo-run-wf-" + uuid.New().String()[:8]
	logger.WithFields(logrus.Fields{
		"workflow_id": workflowID,
		"run_id":      runID,
		"task":        absTask,
		"iterations":  *iterations,
		"skip_eval":   *skipEval,
		"workflow_budget_secs": wfBudget,
	}).Info("firing EvolutionWorkflow")

	wf, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        workflowID,
		TaskQueue: *taskQueue,
	}, workflows.EvolutionWorkflow, workflows.EvolutionWorkflowInput{
		RunID:                runID,
		TaskPath:             absTask,
		SeedPath:             absSeed,
		SeedSource:           string(seedSource),
		Iterations:           *iterations,
		Hardware:             *hardware,
		NCorrectness:         *nCorrect,
		NTrial:               *nTrial,
		EvalTimeoutSecs:      *timeoutSecs,
		SkipEval:             *skipEval,
		MutatorModel:           *mutateModel,
		MutatorDryRun:          *mutateDryRun,
		MutatorSystemMessage:   *mutateSystemMessage,
		MemoryEnabled:          *memoryEnabled,
		MemoryDomain:           *memoryDomain,
		MemoryTopK:             *memoryTopK,
		DeepResearchCollection: *drCollection,
		InsightThreshold:       *insightThreshold,
	})
	if err != nil {
		log.Fatalf("run: ExecuteWorkflow: %v", err)
	}

	var out workflows.EvolutionWorkflowResult
	if err := wf.Get(ctx, &out); err != nil {
		log.Fatalf("run: workflow result: %v", err)
	}

	bestStr := "<none>"
	if out.BestProgramID != nil {
		bestStr = fmt.Sprintf("id=%d speedup=%.4f", *out.BestProgramID, ptrOrZero(out.BestSpeedup))
	}
	fmt.Printf("EvolutionWorkflow done: persisted=%d best=%s run_id=%s\n",
		out.ProgramsPersisted, bestStr, runID)

	// Mark the run as completed so dashboards / queries can filter.
	if _, err := st.Pool.Exec(ctx,
		`UPDATE evo.runs SET status='completed', finished_at=NOW() WHERE id=$1`, runID,
	); err != nil {
		logger.WithError(err).Warn("run: failed to mark evo.runs completed; result is still persisted")
	}
}

func ptrOrZero(p *float64) float64 {
	if p == nil {
		return 0
	}
	return *p
}

func envOr(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}
