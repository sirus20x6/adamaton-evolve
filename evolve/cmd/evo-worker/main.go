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

	"github.com/sirus20x6/adamaton-core/octen"
	"github.com/sirus20x6/adamaton-core/workerregistry"
	"github.com/sirus20x6/adamaton-evolve/evolve/metrics"
	"github.com/sirus20x6/adamaton-evolve/evolve/store"
	"github.com/sirus20x6/adamaton-evolve/evolve/workerentry"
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

	octenURL := envOr("OCTEN_URL", "")
	octenModel := envOr("OCTEN_MODEL", "octen-embedding-0.6b")
	octenClient := octen.NewClient(octenURL, octenModel, logger)
	drURL := envOr("DEEPRESEARCH_URL", "")

	// Workflow + activity registration lives in evolve/workerentry so
	// the umbrella's consolidated adamaton-worker can install the same
	// set without duplicating the registration code.
	workerentry.Register(w, workerentry.Deps{
		Store:        st,
		Octen:        octenClient,
		Logger:       logger,
		EvaluatorDir: evalDir,
		PythonBin:    pythonBin,
		KernelRemote: kernelRemote,
		OpenCodeBin:  opencodeBin,
		MutateModel:  mutateModel,
		DRBaseURL:    drURL,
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

	// Install the evolve subsystem's Temporal Schedules (currently the
	// embedding backfill). Best-effort: a schedule failure shouldn't
	// stop the worker from serving workflows.
	if err := workerentry.EnsureSchedules(ctx, c, taskQueue, logger); err != nil {
		logger.WithError(err).Warn("EnsureSchedules failed; worker continues without scheduled backfill")
	}

	// Observability: publish the evo-worker counters/gauges (expvar) and
	// start two background samplers. Per the component's no-HTTP-server
	// rule we expose metrics via periodic structured-log snapshots plus
	// a GPU-memory poller that feeds the gpu_mem_* gauges. Both honour
	// ctx and stop on shutdown; both are no-ops when their interval is 0.
	metrics.Init()
	gpuPollInterval := envDuration("EVO_GPU_POLL_INTERVAL", 30*time.Second)
	metrics.StartGPUPoller(ctx, gpuPollInterval, metrics.NvidiaSMISampler{}, logger)
	metricsLogInterval := envDuration("EVO_METRICS_LOG_INTERVAL", 5*time.Minute)
	metrics.StartSnapshotLogger(ctx, metricsLogInterval, logger)

	kernelTarget := "local"
	if kernelRemote != "" {
		kernelTarget = "ssh:" + kernelRemote
	}
	logger.WithFields(logrus.Fields{
		"evaluator_dir": evalDir,
		"python_bin":    pythonBin,
		"kernel_target": kernelTarget,
		"opencode_bin":  opencodeBin,
		"mutate_model":  mutateModel,
		"octen_url":     octenURL,
		"octen_enabled": octenClient.Enabled(),
		"deepresearch":  drURL,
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

// envDuration parses key as a Go duration (e.g. "30s", "5m"). A value of
// "0" / "off" disables the associated sampler (returns 0); a missing or
// unparseable value falls back to the default.
func envDuration(key string, fallback time.Duration) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	if v == "off" {
		return 0
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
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
