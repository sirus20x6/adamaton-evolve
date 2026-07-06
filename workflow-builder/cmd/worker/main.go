// Enhanced Temporal worker. Registers every workflow + activity that
// can run in-process so the same worker binary serves both the static
// PR-review pipeline (temporal/) and the dynamic visual-builder
// workflows (workflow-builder/).
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"
	"github.com/sirus20x6/adamaton-core/config"
	"github.com/sirus20x6/adamaton-core/envutil"
	"github.com/sirus20x6/adamaton-core/workerregistry"
	wba "github.com/sirus20x6/adamaton-evolve/workflow-builder/activities"
	"github.com/sirus20x6/adamaton-evolve/workflow-builder/executor"
	"github.com/sirus20x6/adamaton-evolve/workflow-builder/pluginloader"
	wbw "github.com/sirus20x6/adamaton-evolve/workflow-builder/workflows"
	ta "github.com/sirus20x6/adamaton-platform/temporal/activities"
	tw "github.com/sirus20x6/adamaton-platform/temporal/workflows"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

// wireOnce guards the wba.PluginExecutor assignment so that
// double-wiring (e.g. from a hot-reload or accidental re-init) cannot replace
// the live executor mid-run.
var wireOnce sync.Once

// WorkerConfig holds configuration for the enhanced worker
type WorkerConfig struct {
	TemporalAddress         string
	TaskQueue               string
	MaxConcurrentActivities int
	MaxConcurrentWorkflows  int
	Identity                string
	Namespace               string
	GitHubToken             string
	GiteaBaseURL            string
	GiteaToken              string
}

func main() {
	// Set up a context that is cancelled on SIGINT/SIGTERM. We honor this
	// during connection-retry sleeps so an operator can interrupt a worker
	// that's stuck waiting on a wedged Temporal server.
	rootCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Load enhanced configuration
	cfg := loadWorkerConfig()

	// Validate critical configuration
	if err := validateConfig(cfg); err != nil {
		log.Fatalf("Configuration validation failed: %v", err)
	}

	// Wire the canonical config into the activities package BEFORE any
	// activity runs. SetActivityConfig and SetGiteaConfig MUST be called
	// before worker.Run; the activities package falls back to env vars only
	// when these are not invoked.
	if appCfg, err := config.LoadConfig(""); err == nil {
		ta.SetActivityConfig(*appCfg)
		ta.SetGiteaConfig(appCfg.Gitea)
	} else {
		log.Printf("WARNING: failed to load app config (%v); activities will use env-var fallbacks", err)
	}

	// Create the Temporal client with backoff retry. log.Fatal on the very
	// first connection attempt is too brittle — Temporal can take seconds
	// to come back after a restart and systemd shouldn't have to restart
	// the worker just to wait it out. We still cap the backoff at 30s and
	// honor SIGINT/SIGTERM during the sleep.
	c, err := dialTemporalWithRetry(rootCtx, cfg)
	if err != nil {
		// rootCtx cancellation while retrying — exit cleanly so deferred
		// cleanup runs and systemd treats this as a normal shutdown.
		log.Printf("worker shutdown before Temporal connection succeeded: %v", err)
		return
	}
	defer c.Close()

	// Load plugins so plugin-driven workflows can execute via PluginActivity.
	logger := logrus.New()
	loader := pluginloader.NewLoader([]string{"plugins/builtin", "plugins/community", "plugins/n8n"}, logger)
	loadErr := loader.LoadAll()
	pluginCount := loader.Count()
	// Accept "1", "true", "TRUE", "yes" etc. via strconv.ParseBool. Unparseable
	// values are silently treated as false (the safe default).
	requirePlugins, _ := strconv.ParseBool(os.Getenv("GOGENTS_REQUIRE_PLUGINS"))
	if loadErr != nil {
		// Loud: bring along the count so operators can see how many nodes
		// (if any) survived the partial load.
		log.Printf("WARNING: failed to load plugins: %v", loadErr)
		log.Printf("Loaded %d plugin nodes; PluginActivity calls for unknown nodes will fail.", pluginCount)
		if requirePlugins {
			log.Printf("ERROR: GOGENTS_REQUIRE_PLUGINS=true and plugin loading failed; exiting")
			os.Exit(1)
		}
	} else {
		log.Printf("Loaded %d plugin nodes", pluginCount)
	}
	if pluginCount == 0 {
		log.Printf("WARNING: zero plugin nodes loaded; PluginActivity calls will fail at runtime.")
		if requirePlugins {
			log.Printf("ERROR: GOGENTS_REQUIRE_PLUGINS=true and zero plugin nodes loaded; exiting")
			os.Exit(1)
		}
	}

	// Wire wba.PluginExecutor so PluginActivity can dispatch to the
	// executor registry. Native go_function bindings are NOT registered
	// through the dispatcher anymore — the four in-tree go-function plugins
	// (FetchDiffActivity, SecurityCheckActivity, PerformanceCheckActivity,
	// ConstCheckActivity) are dispatched via the workflows/dynamic.go fast
	// path through activityFuncMap. Anything else with executor.type =
	// go_function is unsupported and will surface a clear error.
	//
	// Wrapped in sync.Once so a second wiring (from a test, hot reload, or a
	// misconfigured caller) cannot replace the live executor mid-run.
	wireOnce.Do(func() {
		dispatcher := executor.NewDispatcher(loader, logger)
		wba.PluginExecutor = func(ctx context.Context, nodeName string, input map[string]interface{}) (interface{}, error) {
			return dispatcher.Dispatch(ctx, nodeName, input)
		}
		// Wire mutating-plugin lookup so dynamic workflows can demote retry
		// policy to MaximumAttempts=1 for plugins that POST to external
		// systems (Slack, Jira, payment APIs, etc.) — preventing duplicate
		// side effects on transient network failure.
		wbw.PluginMutatingLookup = func(name string) bool {
			n := loader.Get(name)
			return n != nil && n.Mutating
		}
		// Wire dangerous-plugin lookup so the dynamic activity gate can
		// deny plugins whose manifest declares `dangerous: true` unless
		// the operator opted them in via
		// WB_DYNAMIC_ALLOWED_DANGEROUS_PLUGINS. Deny-by-default mirrors
		// the policy applied to state-mutating hardcoded activities.
		wbw.PluginDangerousLookup = func(name string) bool {
			n := loader.Get(name)
			return n != nil && n.Dangerous
		}
		// Load the operator-tunable activity policy (extra allowlist
		// entries + dangerous-plugin opt-ins) from the environment.
		policy := wbw.LoadDynamicActivityPolicyFromEnv()
		if len(policy.ExtraAllowedActivities) > 0 || len(policy.AllowedDangerousPlugins) > 0 {
			log.Printf("dynamic activity policy: %d extra allowed activities, %d dangerous plugins opted in",
				len(policy.ExtraAllowedActivities), len(policy.AllowedDangerousPlugins))
		}
	})

	// Create worker with enhanced options
	w := worker.New(c, cfg.TaskQueue, worker.Options{
		Identity:                               cfg.Identity,
		MaxConcurrentActivityExecutionSize:     cfg.MaxConcurrentActivities,
		MaxConcurrentWorkflowTaskExecutionSize: cfg.MaxConcurrentWorkflows,
	})

	// Worker registry pool — separate from the main workflow's DB usage.
	regPool, regErr := pgxpool.New(rootCtx, envutil.GetEnvOrDefault("EVO_POSTGRES_DSN", envutil.GetEnvOrDefault("POSTGRES_DSN", "postgres://postgres@localhost:5432/postgres?sslmode=disable")))
	if regErr != nil {
		logger.WithError(regErr).Warn("worker registry pool open failed; skipping registration")
	} else {
		defer regPool.Close()
		if sess, err := workerregistry.Register(rootCtx, regPool, workerregistry.RegisterOptions{
			Identity:       "pr-review-worker",
			DeclaredQueues: []string{cfg.TaskQueue},
			Logger:         logger,
		}); err != nil {
			logger.WithError(err).Warn("worker self-registration failed; worker continues without a workers row")
		} else {
			defer sess.Close(context.Background())
		}
	}

	// Register workflows
	registerWorkflows(w)

	// Register all activities (core + enhanced)
	registerActivities(w)

	// Log startup information
	logStartupInfo(cfg)

	// Log a single-line summary of what plugin executor types are reachable
	// in this worker. Operators reading the worker log immediately see what
	// will and won't run before any traffic arrives.
	logPluginExecutorHealth(logger, loader)

	// Start listening to the task queue
	log.Println("Starting enhanced Temporal worker...")
	err = w.Run(worker.InterruptCh())
	if err != nil {
		// Don't log.Fatal here — that bypasses deferred cleanup (Temporal
		// client close, etc.). Log the error and exit non-zero so systemd
		// treats this as a crash and restarts the unit.
		log.Printf("ERROR: worker.Run returned: %v", err)
		os.Exit(1)
	}

	log.Println("Worker stopped gracefully")
}

// dialTemporalWithRetry attempts to dial the Temporal client repeatedly with
// linear backoff capped at 30s. Returns ctx.Err() if the caller cancels
// (e.g. SIGINT during a long retry sleep). Successful connections return
// nil error and a live client.
func dialTemporalWithRetry(ctx context.Context, cfg WorkerConfig) (client.Client, error) {
	const (
		baseBackoff = 5 * time.Second
		maxStep     = 6 // 6 * 5s = 30s cap
	)

	var attempt int
	for {
		c, err := client.Dial(client.Options{
			HostPort:  cfg.TemporalAddress,
			Namespace: cfg.Namespace,
			Identity:  cfg.Identity,
		})
		if err == nil {
			if attempt > 0 {
				log.Printf("Temporal connection established after %d retry attempt(s)", attempt)
			}
			return c, nil
		}

		attempt++
		step := attempt
		if step > maxStep {
			step = maxStep
		}
		backoff := time.Duration(step) * baseBackoff
		log.Printf("Temporal connection failed (attempt %d, address=%s): %v; retrying in %s",
			attempt, cfg.TemporalAddress, err, backoff)

		// Sleep with cancellation. If the operator hits Ctrl-C during the
		// retry sleep, we want to bail out immediately, not wait for the
		// backoff to elapse.
		select {
		case <-time.After(backoff):
			// continue retrying
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// loadWorkerConfig loads configuration from environment variables with sensible defaults
func loadWorkerConfig() WorkerConfig {
	return WorkerConfig{
		TemporalAddress:         envutil.GetEnvOrDefault("TEMPORAL_ADDRESS", "localhost:7233"),
		TaskQueue:               envutil.GetEnvOrDefault("TEMPORAL_TASK_QUEUE", "pr-review"),
		MaxConcurrentActivities: getEnvInt("MAX_CONCURRENT_ACTIVITIES", 10),
		MaxConcurrentWorkflows:  getEnvInt("MAX_CONCURRENT_WORKFLOWS", 5),
		Identity:                envutil.GetEnvOrDefault("WORKER_IDENTITY", fmt.Sprintf("pr-review-worker-%d", time.Now().Unix())),
		Namespace:               envutil.GetEnvOrDefault("TEMPORAL_NAMESPACE", "default"),
		GitHubToken:             os.Getenv("GITHUB_TOKEN"),
		GiteaBaseURL:            os.Getenv("GITEA_BASE_URL"),
		GiteaToken:              os.Getenv("GITEA_TOKEN"),
	}
}

// validateConfig ensures critical configuration is present
func validateConfig(config WorkerConfig) error {
	if config.GitHubToken == "" && (config.GiteaBaseURL == "" || config.GiteaToken == "") {
		return fmt.Errorf("GITHUB_TOKEN or GITEA_BASE_URL/GITEA_TOKEN is required")
	}

	if config.TaskQueue == "" {
		return fmt.Errorf("task queue cannot be empty")
	}

	if config.MaxConcurrentActivities <= 0 {
		return fmt.Errorf("max concurrent activities must be positive")
	}

	return nil
}

// registerWorkflows registers all available workflows
func registerWorkflows(w worker.Worker) {
	// Core PR Review Workflow
	w.RegisterWorkflow(tw.PRReviewWorkflow)
	w.RegisterWorkflow(tw.GiteaPRReviewWorkflow)
	w.RegisterWorkflow(wbw.DynamicWorkflow)

	log.Println("Registered workflows:")
	log.Println("  PRReviewWorkflow")
	log.Println("  GiteaPRReviewWorkflow")
	log.Println("  DynamicWorkflow")
}

// registerActivities registers all available activities
func registerActivities(w worker.Worker) {
	// Core PR Review Activities
	w.RegisterActivity(ta.FetchDiffActivity)
	w.RegisterActivity(ta.SecurityCheckActivity)
	w.RegisterActivity(ta.PerformanceCheckActivity)
	w.RegisterActivity(ta.ConstCheckActivity)
	w.RegisterActivity(ta.MergeActivity)
	w.RegisterActivity(ta.CommentForHumanReviewActivity)
	w.RegisterActivity(ta.GiteaFetchDiffActivity)
	w.RegisterActivity(ta.GiteaMergeActivity)
	w.RegisterActivity(ta.GiteaCommentForHumanReviewActivity)
	w.RegisterActivity(wba.PluginActivity)

	log.Println("Registered activities:")
	log.Println("  FetchDiffActivity")
	log.Println("  SecurityCheckActivity (enhanced with language detection)")
	log.Println("  PerformanceCheckActivity (enhanced with function analysis)")
	log.Println("  ConstCheckActivity (enhanced with multi-language support)")
	log.Println("  MergeActivity")
	log.Println("  CommentForHumanReviewActivity (enhanced with rich metrics)")
	log.Println("  GiteaFetchDiffActivity")
	log.Println("  GiteaMergeActivity")
	log.Println("  GiteaCommentForHumanReviewActivity")
	log.Println("  PluginActivity")
}

// logStartupInfo displays comprehensive startup information
func logStartupInfo(config WorkerConfig) {
	log.Println("===== Enhanced PR Review Worker Starting =====")
	log.Printf("Temporal Server: %s", config.TemporalAddress)
	log.Printf("Namespace: %s", config.Namespace)
	log.Printf("Task Queue: %s", config.TaskQueue)
	log.Printf("Worker Identity: %s", config.Identity)
	log.Printf("Max Concurrent Activities: %d", config.MaxConcurrentActivities)
	log.Printf("Max Concurrent Workflows: %d", config.MaxConcurrentWorkflows)
	log.Printf("vLLM Endpoint: %s", envutil.GetEnvOrDefault("VLLM_ENDPOINT", "http://vllm.local:8000/generate"))
	log.Printf("MCP Server: %s", envutil.GetEnvOrDefault("MCP_SERVER_URL", "http://localhost:3000"))
	log.Printf("GitHub Token: %s", envutil.MaskToken(config.GitHubToken))

	log.Println("Week 2 Enhancements Active:")
	log.Println("  Enhanced diff analysis with function extraction")
	log.Println("  Multi-language detection and categorization")
	log.Println("  Critical file and test file identification")
	log.Println("  Complexity scoring and risk assessment")
	log.Println("  Context-aware AI prompts")
	log.Println("  Rich markdown comments with metrics")
	log.Println("  Intelligent merge decision logic")

	log.Println("Supported Languages:")
	log.Println("  Go, C/C++, JavaScript/TypeScript, Python, Java, Rust, Ruby, PHP, C#, Swift, Kotlin")

	log.Println("Security Features:")
	log.Println("  Never auto-merge security failures (CRITICAL risk)")
	log.Println("  Extra scrutiny for critical system files")
	log.Println("  Test coverage enforcement for production changes")
	log.Println("  Progressive strictness based on complexity")

	log.Println("Ready to process PR reviews with enhanced AI analysis!")
}

// logPluginExecutorHealth emits a single structured line summarizing how
// many plugin nodes of each executor type were loaded, plus a few env-var
// sentinels that gate whether those executors will work in production. It's
// the first thing an operator should grep for in worker logs after a deploy.
func logPluginExecutorHealth(logger *logrus.Logger, loader *pluginloader.Loader) {
	counts := map[string]int{
		"go_function":  0,
		"agent_prompt": 0,
		"http_request": 0,
		"n8n_bridge":   0,
		"other":        0,
	}
	for _, n := range loader.All() {
		t := n.Executor.Type
		if t == "" {
			t = "agent_prompt"
		}
		if _, ok := counts[t]; ok {
			counts[t]++
		} else {
			counts["other"]++
		}
	}

	delegatorURL := os.Getenv("GOGENTS_DELEGATOR_URL")
	logger.WithFields(logrus.Fields{
		"go_function_plugins":   counts["go_function"],
		"agent_prompt_plugins":  counts["agent_prompt"],
		"http_request_plugins":  counts["http_request"],
		"n8n_bridge_plugins":    counts["n8n_bridge"],
		"other_plugins":         counts["other"],
		"delegator_url":         delegatorURL,
		"delegator_url_set":     delegatorURL != "",
		"private_addrs_allowed": os.Getenv("GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE") == "true",
	}).Info("plugin executor health")
}

// getEnvInt gets an integer from environment variable with default
func getEnvInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intVal, err := strconv.Atoi(value); err == nil {
			return intVal
		}
	}
	return defaultValue
}
