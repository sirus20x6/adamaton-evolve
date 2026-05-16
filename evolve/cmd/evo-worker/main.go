// evo-worker is the Temporal worker for the evolutionary loop. Phase 0
// only registers SmokeWorkflow + SmokeActivities so the end-to-end
// activity → Postgres path can be exercised; real EvolutionWorkflow +
// the mutator/evaluator/memory activities land in later phases.
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/sirus20x6/adamomaton-core/octen"
	"github.com/sirus20x6/adamomaton-core/workerregistry"
	"github.com/sirus20x6/adamomaton-evolve/evolve/activities"
	"github.com/sirus20x6/adamomaton-evolve/evolve/store"
	"github.com/sirus20x6/adamomaton-evolve/evolve/workflows"
)

const (
	defaultDSN          = "postgres://postgres@localhost:5432/postgres?sslmode=disable"
	defaultTemporal     = "localhost:7233"
	defaultTaskQueue    = "evo"
	defaultNamespace    = "default"
	defaultEvaluatorDir = "/thearray/git/evo/evolve/evaluator/kernel"
	defaultPython       = "python3"
	defaultOpenCode     = "/home/sirus/.opencode/bin/opencode"
	defaultModel        = "anthropic/claude-opus-4"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger := logrus.New()
	logger.SetFormatter(&logrus.TextFormatter{FullTimestamp: true})

	dsn := envOr("POSTGRES_DSN", defaultDSN)
	temporalAddr := envOr("TEMPORAL_ADDRESS", defaultTemporal)
	taskQueue := envOr("EVO_TASK_QUEUE", defaultTaskQueue)
	namespace := envOr("TEMPORAL_NAMESPACE", defaultNamespace)

	logger.WithFields(logrus.Fields{
		"temporal":  temporalAddr,
		"namespace": namespace,
		"queue":     taskQueue,
	}).Info("evo-worker starting")

	st, err := store.Open(ctx, dsn, logger)
	if err != nil {
		log.Fatalf("open evo store: %v", err)
	}
	defer st.Close()

	c, err := dialTemporalWithRetry(ctx, temporalAddr, namespace, logger)
	if err != nil {
		log.Fatalf("dial temporal: %v", err)
	}
	defer c.Close()

	evalDir := envOr("EVO_EVALUATOR_DIR", defaultEvaluatorDir)
	pythonBin := envOr("EVO_PYTHON_BIN", defaultPython)
	// Dual-target switch. When set, the kernel evaluator subprocess
	// runs over ssh on the named host instead of locally. The worker
	// itself can run on either machine; the GPU lives on the
	// workstation, so a Pi-side worker sets this to the workstation's
	// hostname (e.g. "workstation.local").
	kernelRemote := envOr("EVO_KERNEL_REMOTE_HOST", "")
	opencodeBin := envOr("EVO_OPENCODE_BIN", defaultOpenCode)
	mutateModel := envOr("EVO_MUTATE_MODEL", defaultModel)

	w := worker.New(c, taskQueue, worker.Options{Identity: "evo-worker"})

	w.RegisterWorkflow(workflows.SmokeWorkflow)
	w.RegisterWorkflow(workflows.EvaluateWorkflow)
	w.RegisterWorkflow(workflows.EvolutionWorkflow)

	w.RegisterActivity(&activities.SmokeActivities{Store: st, Logger: logger})
	w.RegisterActivity(&activities.PersistActivities{Store: st, Logger: logger})
	w.RegisterActivity(&activities.SampleActivities{Store: st, Logger: logger})
	w.RegisterActivity(&activities.KernelEvaluatorActivities{
		DefaultEvaluatorDir: evalDir,
		DefaultPythonBin:    pythonBin,
		RemoteHost:          kernelRemote,
		Logger:              logger,
	})
	w.RegisterActivity(&activities.MutateActivities{
		OpenCodeBin:  opencodeBin,
		DefaultModel: mutateModel,
		Logger:       logger,
	})

	octenURL := envOr("OCTEN_URL", "")
	octenModel := envOr("OCTEN_MODEL", "octen-embedding-0.6b")
	octenClient := octen.NewClient(octenURL, octenModel, logger)
	drURL := envOr("DEEPRESEARCH_URL", "")
	w.RegisterActivity(&activities.MemoryActivities{
		Store:     st,
		Octen:     octenClient,
		DRBaseURL: drURL,
		Logger:    logger,
	})

	if sess, err := workerregistry.Register(ctx, st.Pool, workerregistry.RegisterOptions{
		Identity:       "evo-worker",
		DeclaredQueues: []string{taskQueue},
		Logger:         logger,
	}); err != nil {
		logger.WithError(err).Warn("worker self-registration failed; worker continues without a workers row")
	} else {
		defer sess.Close(context.Background())
	}

	kernelTarget := "local"
	if kernelRemote != "" {
		kernelTarget = "ssh:" + kernelRemote
	}
	logger.WithFields(logrus.Fields{
		"evaluator_dir":   evalDir,
		"python_bin":      pythonBin,
		"kernel_target":   kernelTarget,
		"opencode_bin":    opencodeBin,
		"mutate_model":    mutateModel,
		"octen_url":       octenURL,
		"octen_enabled":   octenClient.Enabled(),
		"deepresearch":    drURL,
	}).Info("evo-worker ready")
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("worker.Run: %v", err)
	}
	logger.Info("evo-worker stopped")
}

func envOr(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

// dialTemporalWithRetry retries the Temporal client dial with linear
// backoff capped at 30s. Honours ctx cancellation so a SIGINT during
// startup exits cleanly instead of waiting out the sleep. Mirrors the
// pattern in workflow-builder/cmd/worker/main.go but trimmed down.
func dialTemporalWithRetry(ctx context.Context, addr, ns string, logger *logrus.Logger) (client.Client, error) {
	const (
		base    = 5 * time.Second
		maxStep = 6
	)
	var attempts atomic.Int32
	for {
		c, err := client.Dial(client.Options{
			HostPort:  addr,
			Namespace: ns,
			Identity:  "evo-worker",
		})
		if err == nil {
			if a := attempts.Load(); a > 0 {
				logger.WithField("attempts", a).Info("temporal connection established after retries")
			}
			return c, nil
		}
		a := attempts.Add(1)
		step := int32(a)
		if step > maxStep {
			step = maxStep
		}
		wait := base * time.Duration(step)
		logger.WithError(err).Warnf("temporal dial failed; retrying in %s", wait)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(wait):
		}
	}
}
