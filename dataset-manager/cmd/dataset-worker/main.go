// dataset-worker is the Temporal worker for the dataset-manager
// subsystem. Phase 1 (PR 3) registers ImportDatasetWorkflow + its
// activities; later PRs add TransformDatasetWorkflow, MakeSplitsWorkflow,
// and the quality observation surface.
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

	"github.com/sirus20x6/adamaton-core/workerregistry"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/activities"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/blob"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/importer"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/store"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/workflows"
)

const (
	defaultDSN       = "postgres://postgres@localhost:5432/postgres?sslmode=disable"
	defaultTemporal  = "localhost:7233"
	defaultTaskQueue = "dataset-mgr"
	defaultNamespace = "default"
	defaultBucket    = "datasets"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger := logrus.New()
	logger.SetFormatter(&logrus.TextFormatter{FullTimestamp: true})

	dsn := envOr("EVO_POSTGRES_DSN", envOr("POSTGRES_DSN", defaultDSN))
	temporalAddr := envOr("TEMPORAL_ADDRESS", defaultTemporal)
	taskQueue := envOr("DATASET_TASK_QUEUE", defaultTaskQueue)
	namespace := envOr("TEMPORAL_NAMESPACE", defaultNamespace)
	s3Endpoint := envOr("DATASET_S3_ENDPOINT", "")
	s3Bucket := envOr("DATASET_S3_BUCKET", defaultBucket)
	s3Region := envOr("DATASET_S3_REGION", "us-east-1")
	s3AccessKey := envOr("DATASET_S3_ACCESS_KEY", envOr("AWS_ACCESS_KEY_ID", ""))
	s3SecretKey := envOr("DATASET_S3_SECRET_KEY", envOr("AWS_SECRET_ACCESS_KEY", ""))

	logger.WithFields(logrus.Fields{
		"temporal":  temporalAddr,
		"namespace": namespace,
		"queue":     taskQueue,
		"s3":        s3Endpoint,
		"bucket":    s3Bucket,
	}).Info("dataset-worker starting")

	if s3Endpoint == "" {
		log.Fatalf("DATASET_S3_ENDPOINT is required (e.g. http://minio:9000)")
	}

	st, err := store.Open(ctx, dsn, logger)
	if err != nil {
		log.Fatalf("open dataset store: %v", err)
	}
	defer st.Close()

	bb, err := blob.NewS3(ctx, blob.S3Config{
		Endpoint:  s3Endpoint,
		Region:    s3Region,
		Bucket:    s3Bucket,
		AccessKey: s3AccessKey,
		SecretKey: s3SecretKey,
	})
	if err != nil {
		log.Fatalf("init blob backend: %v", err)
	}
	if err := bb.EnsureBucket(ctx); err != nil {
		log.Fatalf("ensure bucket %q: %v", s3Bucket, err)
	}

	c, err := dialTemporalWithRetry(ctx, temporalAddr, namespace, logger)
	if err != nil {
		log.Fatalf("dial temporal: %v", err)
	}
	defer c.Close()

	w := worker.New(c, taskQueue, worker.Options{Identity: "dataset-worker"})

	// HuggingFace token is optional — public datasets work without one.
	// Source order: HF_TOKEN, HUGGING_FACE_HUB_TOKEN (HF's own env var
	// name), HUGGINGFACE_TOKEN. Empty token means anonymous.
	hfToken := envOr("HF_TOKEN", envOr("HUGGING_FACE_HUB_TOKEN", envOr("HUGGINGFACE_TOKEN", "")))
	hfEndpoint := envOr("HF_ENDPOINT", "")

	// Kaggle credentials are mandatory for the Kaggle importer — the
	// API rejects unauthenticated requests. Skip registration when
	// unset so the worker doesn't fail closed on a service it would
	// never reach.
	kaggleUser := envOr("KAGGLE_USERNAME", "")
	kaggleKey := envOr("KAGGLE_KEY", "")
	kaggleEndpoint := envOr("KAGGLE_ENDPOINT", "")

	importers := map[string]importer.Importer{
		"local": importer.NewLocal(),
		"huggingface": importer.NewHF(importer.HFConfig{
			Endpoint: hfEndpoint,
			Token:    hfToken,
		}),
	}
	kaggleEnabled := false
	if kaggleUser != "" && kaggleKey != "" {
		kImp, kerr := importer.NewKaggle(importer.KaggleConfig{
			Endpoint: kaggleEndpoint,
			Username: kaggleUser,
			Key:      kaggleKey,
		})
		if kerr != nil {
			logger.WithError(kerr).Warn("kaggle importer disabled: NewKaggle failed")
		} else {
			importers["kaggle"] = kImp
			kaggleEnabled = true
		}
	}

	a := activities.New(activities.Deps{
		Store:     st,
		Blob:      bb,
		Logger:    logger,
		Importers: importers,
	})

	w.RegisterWorkflow(workflows.ImportDatasetWorkflow)
	w.RegisterWorkflow(workflows.TransformDatasetWorkflow)
	w.RegisterWorkflow(workflows.MakeSplitsWorkflow)
	w.RegisterWorkflow(workflows.MakeKFoldSplitsWorkflow)
	w.RegisterWorkflow(workflows.RecordQualityObservationWorkflow)
	w.RegisterActivity(a)

	if sess, err := workerregistry.Register(ctx, st.Pool, workerregistry.RegisterOptions{
		Identity:       "dataset-worker",
		DeclaredQueues: []string{taskQueue},
		Logger:         logger,
	}); err != nil {
		logger.WithError(err).Warn("worker self-registration failed; worker continues without a workers row")
	} else {
		defer sess.Close(context.Background())
	}

	logger.WithFields(logrus.Fields{
		"hf_token":       hfToken != "",
		"hf_endpoint":    hfEndpoint,
		"kaggle_enabled": kaggleEnabled,
	}).Info("dataset-worker ready")
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("worker.Run: %v", err)
	}
	logger.Info("dataset-worker stopped")
}

func envOr(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

// dialTemporalWithRetry retries the Temporal client dial with linear
// backoff capped at 30s. Mirrors evo-worker's pattern.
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
			Identity:  "dataset-worker",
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
