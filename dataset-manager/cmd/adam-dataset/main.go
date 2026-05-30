// adam-dataset is the operator CLI for the dataset-manager subsystem.
// Read-only and metadata commands hit Postgres directly; commands that
// import / transform / split dispatch a Temporal workflow so the
// dataset-worker holds the only DB+S3 credentials in production.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
	"go.temporal.io/sdk/client"

	"github.com/sirus20x6/adamaton-evolve/dataset-manager/store"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/workflows"
)

const (
	defaultDSN       = "postgres://postgres@localhost:5432/postgres?sslmode=disable"
	defaultTemporal  = "localhost:7233"
	defaultTaskQueue = "dataset-mgr"
	defaultNamespace = "default"

	// maxDisplayTags bounds how many tag rows `show` pulls + prints for a
	// single dataset. A bulk import can attach thousands of tags; this keeps
	// the query (and the one-line render) from loading them all.
	maxDisplayTags = 200
)

func main() {
	root := &cobra.Command{
		Use:   "adam-dataset",
		Short: "Manage local datasets, import from external hubs, track quality.",
	}
	root.PersistentFlags().String("dsn", envOr("EVO_POSTGRES_DSN", envOr("POSTGRES_DSN", defaultDSN)), "Postgres DSN")
	root.PersistentFlags().String("temporal", envOr("TEMPORAL_ADDRESS", defaultTemporal), "Temporal frontend address")
	root.PersistentFlags().String("namespace", envOr("TEMPORAL_NAMESPACE", defaultNamespace), "Temporal namespace")
	root.PersistentFlags().String("task-queue", envOr("DATASET_TASK_QUEUE", defaultTaskQueue), "Temporal task queue")

	root.AddCommand(registerCmd(), listCmd(), showCmd(), importCmd(), transformCmd(), splitsCmd(), qualityCmd())

	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func registerCmd() *cobra.Command {
	var displayName, taskType string
	var tags []string

	cmd := &cobra.Command{
		Use:   "register <slug>",
		Short: "Create a new dataset (no version yet — use 'import local' to add data).",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			slug := args[0]
			if displayName == "" {
				displayName = slug
			}
			if taskType == "" {
				return fmt.Errorf("--task-type is required (one of: dpo, sft, eval, kernel-bench, pretrain, other)")
			}

			ctx, cancel := withCancel(cmd.Context())
			defer cancel()

			st, err := openStore(ctx, cmd, logrus.New())
			if err != nil {
				return err
			}
			defer st.Close()

			return registerDataset(ctx, st, slug, displayName, taskType, tags)
		},
	}
	cmd.Flags().StringVar(&displayName, "display-name", "", "Human-readable name (defaults to slug)")
	cmd.Flags().StringVar(&taskType, "task-type", "", "One of: dpo, sft, eval, kernel-bench, pretrain, other")
	cmd.Flags().StringSliceVar(&tags, "tag", nil, "Free-form tag; repeat to add multiple")
	return cmd
}

func registerDataset(ctx context.Context, st *store.Store, slug, displayName, taskType string, tags []string) error {
	tx, err := st.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
        INSERT INTO evo_datasets.datasets (id, display_name, task_type)
        VALUES ($1, $2, $3)
    `, slug, displayName, taskType); err != nil {
		return fmt.Errorf("insert dataset: %w", err)
	}
	for _, t := range tags {
		if t == "" {
			continue
		}
		if _, err := tx.Exec(ctx, `
            INSERT INTO evo_datasets.dataset_tags (dataset_id, tag)
            VALUES ($1, $2) ON CONFLICT DO NOTHING
        `, slug, t); err != nil {
			return fmt.Errorf("insert tag %q: %w", t, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	fmt.Printf("registered dataset %q (task_type=%s, %d tag(s))\n", slug, taskType, len(tags))
	return nil
}

func listCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List all datasets with their latest version + status.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := withCancel(cmd.Context())
			defer cancel()

			st, err := openStore(ctx, cmd, logrus.New())
			if err != nil {
				return err
			}
			defer st.Close()

			rows, err := st.Pool.Query(ctx, `
                SELECT d.id, d.display_name, d.task_type,
                       COALESCE(MAX(v.version), 0) AS latest_version,
                       COALESCE((SELECT status FROM evo_datasets.dataset_versions
                                 WHERE dataset_id = d.id
                                 ORDER BY version DESC LIMIT 1), '-') AS latest_status,
                       COUNT(v.id) AS version_count
                FROM evo_datasets.datasets d
                LEFT JOIN evo_datasets.dataset_versions v ON v.dataset_id = d.id
                WHERE d.archived_at IS NULL
                GROUP BY d.id
                ORDER BY d.id
            `)
			if err != nil {
				return err
			}
			defer rows.Close()

			tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "SLUG\tNAME\tTASK\tLATEST\tSTATUS\tVERSIONS")
			for rows.Next() {
				var id, name, task, status string
				var latest, count int
				if err := rows.Scan(&id, &name, &task, &latest, &status, &count); err != nil {
					return err
				}
				fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\t%d\n", id, name, task, latest, status, count)
			}
			return tw.Flush()
		},
	}
}

func showCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "show <slug>",
		Short: "Show one dataset's metadata, versions, tags, and recent files.",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := withCancel(cmd.Context())
			defer cancel()

			st, err := openStore(ctx, cmd, logrus.New())
			if err != nil {
				return err
			}
			defer st.Close()

			return showDataset(ctx, st, args[0])
		},
	}
}

func showDataset(ctx context.Context, st *store.Store, slug string) error {
	var displayName, taskType string
	if err := st.Pool.QueryRow(ctx, `
        SELECT display_name, task_type FROM evo_datasets.datasets WHERE id = $1
    `, slug).Scan(&displayName, &taskType); err != nil {
		if err == pgx.ErrNoRows {
			return fmt.Errorf("dataset %q not found", slug)
		}
		return err
	}

	fmt.Printf("dataset: %s\n  name:   %s\n  task:   %s\n", slug, displayName, taskType)

	// Cap the tag fetch: a bulk-imported dataset can accumulate thousands of
	// tag rows, and `show` only displays them on one line. Fetch one past the
	// display cap so we can tell the operator the list is truncated rather
	// than silently pulling the whole table into memory.
	tagRows, err := st.Pool.Query(ctx,
		`SELECT tag FROM evo_datasets.dataset_tags WHERE dataset_id = $1 ORDER BY tag LIMIT $2`,
		slug, maxDisplayTags+1)
	if err != nil {
		return err
	}
	var tags []string
	for tagRows.Next() {
		var t string
		_ = tagRows.Scan(&t)
		tags = append(tags, t)
	}
	tagRows.Close()
	if err := tagRows.Err(); err != nil {
		return err
	}
	truncated := false
	if len(tags) > maxDisplayTags {
		tags = tags[:maxDisplayTags]
		truncated = true
	}
	if len(tags) > 0 {
		line := strings.Join(tags, ", ")
		if truncated {
			line += fmt.Sprintf(", … (showing first %d)", maxDisplayTags)
		}
		fmt.Printf("  tags:   %s\n", line)
	}

	verRows, err := st.Pool.Query(ctx, `
        SELECT id, version, status, COALESCE(row_count, 0), COALESCE(byte_count, 0), format,
               created_at, finalized_at
        FROM evo_datasets.dataset_versions
        WHERE dataset_id = $1
        ORDER BY version DESC
    `, slug)
	if err != nil {
		return err
	}
	defer verRows.Close()

	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "\nVERSION\tSTATUS\tFORMAT\tROWS\tBYTES\tCREATED\tFINALIZED")
	for verRows.Next() {
		var (
			id          uuid.UUID
			version     int
			status      string
			rowCount    int64
			byteCount   int64
			format      string
			createdAt   time.Time
			finalizedAt *time.Time
		)
		if err := verRows.Scan(&id, &version, &status, &rowCount, &byteCount, &format, &createdAt, &finalizedAt); err != nil {
			return err
		}
		_ = id
		fin := "-"
		if finalizedAt != nil {
			fin = finalizedAt.Format(time.RFC3339)
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%d\t%d\t%s\t%s\n", version, status, format, rowCount, byteCount,
			createdAt.Format(time.RFC3339), fin)
	}
	return tw.Flush()
}

func importCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "import",
		Short: "Import a dataset version from an external source.",
	}
	cmd.AddCommand(importLocalCmd(), importHFCmd(), importKaggleCmd())
	return cmd
}

func importLocalCmd() *cobra.Command {
	var as, notes string
	cmd := &cobra.Command{
		Use:   "local <dir>",
		Short: "Import a directory of files as a new version of dataset --as <slug>.",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			dir := args[0]
			if as == "" {
				return fmt.Errorf("--as <slug> is required")
			}

			ctx, cancel := withCancel(cmd.Context())
			defer cancel()

			tc, err := openTemporal(cmd)
			if err != nil {
				return err
			}
			defer tc.Close()

			taskQueue, _ := cmd.Flags().GetString("task-queue")
			wfID := fmt.Sprintf("import-%s-%d", as, time.Now().Unix())
			run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
				ID:        wfID,
				TaskQueue: taskQueue,
			}, workflows.ImportDatasetWorkflow, workflows.ImportDatasetInput{
				DatasetID:  as,
				SourceKind: "local",
				SourceRef:  dir,
				Notes:      notes,
			})
			if err != nil {
				return fmt.Errorf("start workflow: %w", err)
			}
			fmt.Printf("workflow_id: %s\nrun_id:      %s\n(waiting for completion — Ctrl-C to detach, workflow continues)\n",
				run.GetID(), run.GetRunID())

			var out workflows.ImportDatasetOutput
			if err := run.Get(ctx, &out); err != nil {
				return fmt.Errorf("workflow failed: %w", err)
			}
			pretty, _ := json.MarshalIndent(out, "", "  ")
			fmt.Printf("import complete:\n%s\n", pretty)
			return nil
		},
	}
	cmd.Flags().StringVar(&as, "as", "", "Dataset slug to attach this version to (must already exist)")
	cmd.Flags().StringVar(&notes, "notes", "", "Free-form notes saved on the dataset_versions row")
	return cmd
}

func importHFCmd() *cobra.Command {
	var as, notes string
	cmd := &cobra.Command{
		Use:   "hf <owner/name[@revision]>",
		Short: "Import a HuggingFace Hub dataset as a new version of dataset --as <slug>.",
		Long: `Resolve a HuggingFace Hub dataset (e.g. tatsu-lab/alpaca,
optionally with @branch/@sha) and import it as a new version of the
local dataset identified by --as <slug>. The dataset slug must already
exist; create it with 'adam-dataset register' first.

Authentication for private/gated datasets is read from the worker's
environment (HF_TOKEN / HUGGING_FACE_HUB_TOKEN / HUGGINGFACE_TOKEN) —
not from the CLI flags, since the worker owns the credentials.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ref := args[0]
			if as == "" {
				return fmt.Errorf("--as <slug> is required")
			}

			ctx, cancel := withCancel(cmd.Context())
			defer cancel()

			tc, err := openTemporal(cmd)
			if err != nil {
				return err
			}
			defer tc.Close()

			taskQueue, _ := cmd.Flags().GetString("task-queue")
			wfID := fmt.Sprintf("import-hf-%s-%d", as, time.Now().Unix())
			run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
				ID:        wfID,
				TaskQueue: taskQueue,
			}, workflows.ImportDatasetWorkflow, workflows.ImportDatasetInput{
				DatasetID:  as,
				SourceKind: "huggingface",
				SourceRef:  ref,
				Notes:      notes,
			})
			if err != nil {
				return fmt.Errorf("start workflow: %w", err)
			}
			fmt.Printf("workflow_id: %s\nrun_id:      %s\n(waiting for completion — Ctrl-C to detach, workflow continues)\n",
				run.GetID(), run.GetRunID())

			var out workflows.ImportDatasetOutput
			if err := run.Get(ctx, &out); err != nil {
				return fmt.Errorf("workflow failed: %w", err)
			}
			pretty, _ := json.MarshalIndent(out, "", "  ")
			fmt.Printf("import complete:\n%s\n", pretty)
			return nil
		},
	}
	cmd.Flags().StringVar(&as, "as", "", "Dataset slug to attach this version to (must already exist)")
	cmd.Flags().StringVar(&notes, "notes", "", "Free-form notes saved on the dataset_versions row")
	return cmd
}

func importKaggleCmd() *cobra.Command {
	var as, notes string
	cmd := &cobra.Command{
		Use:   "kaggle <owner>/<slug>",
		Short: "Import a Kaggle dataset as a new version of dataset --as <slug>.",
		Long: `Resolve a Kaggle dataset (e.g. zynicide/wine-reviews,
optionally suffixed with ?version=N to pin a specific dataset version)
and import it as a new version of the local dataset identified by
--as <slug>.

Authentication uses the worker's KAGGLE_USERNAME + KAGGLE_KEY env
vars; the CLI does not need them since the worker owns the request.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ref := args[0]
			if as == "" {
				return fmt.Errorf("--as <slug> is required")
			}

			ctx, cancel := withCancel(cmd.Context())
			defer cancel()

			tc, err := openTemporal(cmd)
			if err != nil {
				return err
			}
			defer tc.Close()

			taskQueue, _ := cmd.Flags().GetString("task-queue")
			wfID := fmt.Sprintf("import-kaggle-%s-%d", as, time.Now().Unix())
			run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
				ID:        wfID,
				TaskQueue: taskQueue,
			}, workflows.ImportDatasetWorkflow, workflows.ImportDatasetInput{
				DatasetID:  as,
				SourceKind: "kaggle",
				SourceRef:  ref,
				Notes:      notes,
			})
			if err != nil {
				return fmt.Errorf("start workflow: %w", err)
			}
			fmt.Printf("workflow_id: %s\nrun_id:      %s\n(waiting for completion — Ctrl-C to detach, workflow continues)\n",
				run.GetID(), run.GetRunID())

			var out workflows.ImportDatasetOutput
			if err := run.Get(ctx, &out); err != nil {
				return fmt.Errorf("workflow failed: %w", err)
			}
			pretty, _ := json.MarshalIndent(out, "", "  ")
			fmt.Printf("import complete:\n%s\n", pretty)
			return nil
		},
	}
	cmd.Flags().StringVar(&as, "as", "", "Dataset slug to attach this version to (must already exist)")
	cmd.Flags().StringVar(&notes, "notes", "", "Free-form notes saved on the dataset_versions row")
	return cmd
}

func transformCmd() *cobra.Command {
	var to, notes string
	cmd := &cobra.Command{
		Use:   "transform <source-version-uuid>",
		Short: "Convert a dataset version to another format, producing a new version.",
		Long: `Read every file of the given source version, convert it to
--to <format>, and write the result as a new version of the same
dataset. Supported pairs (Phase 1): jsonl <-> parquet.

The source version is left untouched. The new version's dataset_sources
row records kind=derived with commit_hash pointing at the source
version's UUID, so the lineage is traceable.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			srcVer, err := uuid.Parse(args[0])
			if err != nil {
				return fmt.Errorf("source version: %w", err)
			}
			if to == "" {
				return fmt.Errorf("--to <format> is required (e.g. parquet, jsonl)")
			}

			ctx, cancel := withCancel(cmd.Context())
			defer cancel()

			// Resolve dataset_id from the source version so the workflow
			// knows where to anchor the new version. CLI does a direct
			// read; the workflow itself is purely Temporal-driven.
			st, err := openStore(ctx, cmd, logrus.New())
			if err != nil {
				return err
			}
			var datasetID string
			err = st.Pool.QueryRow(ctx, `
                SELECT dataset_id FROM evo_datasets.dataset_versions WHERE id = $1
            `, srcVer).Scan(&datasetID)
			st.Close()
			if err != nil {
				return fmt.Errorf("lookup source version: %w", err)
			}

			tc, err := openTemporal(cmd)
			if err != nil {
				return err
			}
			defer tc.Close()

			taskQueue, _ := cmd.Flags().GetString("task-queue")
			wfID := fmt.Sprintf("transform-%s-%d", datasetID, time.Now().Unix())
			run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
				ID:        wfID,
				TaskQueue: taskQueue,
			}, workflows.TransformDatasetWorkflow, workflows.TransformDatasetInput{
				DatasetID:       datasetID,
				SourceVersionID: srcVer,
				TargetFormat:    to,
				Notes:           notes,
			})
			if err != nil {
				return fmt.Errorf("start workflow: %w", err)
			}
			fmt.Printf("workflow_id: %s\nrun_id:      %s\n(waiting for completion — Ctrl-C to detach, workflow continues)\n",
				run.GetID(), run.GetRunID())

			var out workflows.TransformDatasetOutput
			if err := run.Get(ctx, &out); err != nil {
				return fmt.Errorf("workflow failed: %w", err)
			}
			pretty, _ := json.MarshalIndent(out, "", "  ")
			fmt.Printf("transform complete:\n%s\n", pretty)
			return nil
		},
	}
	cmd.Flags().StringVar(&to, "to", "", "Target format (parquet | jsonl)")
	cmd.Flags().StringVar(&notes, "notes", "", "Free-form notes saved on the dataset_versions row")
	return cmd
}

func splitsCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "splits",
		Short: "Build deterministic train/val/test splits over a dataset version.",
	}
	cmd.AddCommand(splitsMakeCmd(), splitsKFoldCmd())
	return cmd
}

func splitsMakeCmd() *cobra.Command {
	var ratiosCSV, namesCSV, salt, name string
	cmd := &cobra.Command{
		Use:   "make <version-uuid>",
		Short: "Assign rows to named buckets (e.g. train/val/test) by deterministic SHA bucketing.",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			verID, err := uuid.Parse(args[0])
			if err != nil {
				return fmt.Errorf("version uuid: %w", err)
			}
			ratios, err := parseRatiosCSV(ratiosCSV)
			if err != nil {
				return err
			}
			names := strings.Split(namesCSV, ",")
			if len(ratios) != len(names) {
				return fmt.Errorf("--ratios and --names must have the same number of comma-separated values (%d vs %d)",
					len(ratios), len(names))
			}
			if salt == "" {
				return fmt.Errorf("--salt is required (e.g. seed-1)")
			}
			if name == "" {
				name = fmt.Sprintf("ratio-%s", strings.Join(strings.Fields(ratiosCSV), ""))
			}

			ctx, cancel := withCancel(cmd.Context())
			defer cancel()
			tc, err := openTemporal(cmd)
			if err != nil {
				return err
			}
			defer tc.Close()
			taskQueue, _ := cmd.Flags().GetString("task-queue")
			wfID := fmt.Sprintf("splits-make-%s-%d", verID, time.Now().Unix())
			run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
				ID:        wfID,
				TaskQueue: taskQueue,
			}, workflows.MakeSplitsWorkflow, workflows.MakeSplitsInput{
				VersionID:  verID,
				Name:       name,
				Salt:       salt,
				Ratios:     ratios,
				SplitNames: names,
			})
			if err != nil {
				return fmt.Errorf("start workflow: %w", err)
			}
			fmt.Printf("workflow_id: %s\nrun_id:      %s\n", run.GetID(), run.GetRunID())
			var out workflows.MakeSplitsOutput
			if err := run.Get(ctx, &out); err != nil {
				return fmt.Errorf("workflow failed: %w", err)
			}
			pretty, _ := json.MarshalIndent(out, "", "  ")
			fmt.Printf("splits created:\n%s\n", pretty)
			return nil
		},
	}
	cmd.Flags().StringVar(&ratiosCSV, "ratios", "0.8,0.1,0.1", "Comma-separated bucket ratios (must sum to 1)")
	cmd.Flags().StringVar(&namesCSV, "names", "train,val,test", "Comma-separated bucket names (same arity as --ratios)")
	cmd.Flags().StringVar(&salt, "salt", "", "Deterministic hash salt — use a stable seed string like seed-1")
	cmd.Flags().StringVar(&name, "name", "", "Split-set name (defaults to ratio-... for ad-hoc use)")
	return cmd
}

func splitsKFoldCmd() *cobra.Command {
	var k int
	var salt, prefix string
	cmd := &cobra.Command{
		Use:   "kfold <version-uuid>",
		Short: "Create k binary fold split-sets (val sets disjoint and covering the version).",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			verID, err := uuid.Parse(args[0])
			if err != nil {
				return fmt.Errorf("version uuid: %w", err)
			}
			if k < 2 {
				return fmt.Errorf("--k must be >= 2")
			}
			if salt == "" {
				return fmt.Errorf("--salt is required")
			}
			if prefix == "" {
				prefix = "fold"
			}

			ctx, cancel := withCancel(cmd.Context())
			defer cancel()
			tc, err := openTemporal(cmd)
			if err != nil {
				return err
			}
			defer tc.Close()
			taskQueue, _ := cmd.Flags().GetString("task-queue")
			wfID := fmt.Sprintf("splits-kfold-%s-%d", verID, time.Now().Unix())
			run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
				ID:        wfID,
				TaskQueue: taskQueue,
			}, workflows.MakeKFoldSplitsWorkflow, workflows.MakeKFoldSplitsInput{
				VersionID:  verID,
				K:          k,
				Salt:       salt,
				NamePrefix: prefix,
			})
			if err != nil {
				return fmt.Errorf("start workflow: %w", err)
			}
			fmt.Printf("workflow_id: %s\nrun_id:      %s\n", run.GetID(), run.GetRunID())
			var out workflows.MakeKFoldSplitsOutput
			if err := run.Get(ctx, &out); err != nil {
				return fmt.Errorf("workflow failed: %w", err)
			}
			pretty, _ := json.MarshalIndent(out, "", "  ")
			fmt.Printf("kfold splits created:\n%s\n", pretty)
			return nil
		},
	}
	cmd.Flags().IntVar(&k, "k", 5, "Number of folds (>= 2)")
	cmd.Flags().StringVar(&salt, "salt", "", "Deterministic hash salt")
	cmd.Flags().StringVar(&prefix, "name-prefix", "fold", "Split-set name prefix; folds named '<prefix>-0', '<prefix>-1', ...")
	return cmd
}

func qualityCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "quality",
		Short: "Record + query dataset quality signals from training runs.",
	}
	cmd.AddCommand(qualityObserveCmd())
	return cmd
}

func qualityObserveCmd() *cobra.Command {
	var versionStr, distillStr string
	var evalDelta float64
	var evalDeltaSet, won bool
	var rawJSON string

	cmd := &cobra.Command{
		Use:   "observe",
		Short: "Record one quality observation against a dataset version.",
		Long: `Insert a single row into evo_datasets.quality_observations
linking a dataset_version to a distill_run. Use this from a trainer
once eval finishes to feed quality back into the ranking query.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if versionStr == "" || distillStr == "" {
				return fmt.Errorf("--version and --distill-run are both required")
			}
			verID, err := uuid.Parse(versionStr)
			if err != nil {
				return fmt.Errorf("--version uuid: %w", err)
			}
			runID, err := uuid.Parse(distillStr)
			if err != nil {
				return fmt.Errorf("--distill-run uuid: %w", err)
			}
			var rawMetrics map[string]any
			if rawJSON != "" {
				if err := json.Unmarshal([]byte(rawJSON), &rawMetrics); err != nil {
					return fmt.Errorf("--raw-metrics: %w", err)
				}
			}
			in := workflows.RecordQualityObservationInput{
				DatasetVersionID: verID,
				DistillRunID:     runID,
				RawMetrics:       rawMetrics,
			}
			if evalDeltaSet {
				ed := float32(evalDelta)
				in.EvalDelta = &ed
			}
			// Won is recorded only when the user explicitly passed --won
			// or --no-won; cobra's BoolVar default of false would
			// otherwise look indistinguishable from "won=false reported".
			if cmd.Flags().Changed("won") {
				w := won
				in.Won = &w
			}

			ctx, cancel := withCancel(cmd.Context())
			defer cancel()
			tc, err := openTemporal(cmd)
			if err != nil {
				return err
			}
			defer tc.Close()
			taskQueue, _ := cmd.Flags().GetString("task-queue")
			wfID := fmt.Sprintf("quality-observe-%s-%d", verID, time.Now().Unix())
			run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
				ID:        wfID,
				TaskQueue: taskQueue,
			}, workflows.RecordQualityObservationWorkflow, in)
			if err != nil {
				return fmt.Errorf("start workflow: %w", err)
			}
			var out workflows.RecordQualityObservationOutput
			if err := run.Get(ctx, &out); err != nil {
				return fmt.Errorf("workflow failed: %w", err)
			}
			pretty, _ := json.MarshalIndent(out, "", "  ")
			fmt.Printf("observation recorded:\n%s\n", pretty)
			return nil
		},
	}
	cmd.Flags().StringVar(&versionStr, "version", "", "Dataset version UUID (the version that was consumed by training)")
	cmd.Flags().StringVar(&distillStr, "distill-run", "", "evo.distill_runs.id UUID for the run that consumed the dataset")
	cmd.Flags().Float64VarP(&evalDelta, "eval-delta", "", 0, "Improvement delta from eval (set to record)")
	cmd.Flags().BoolVar(&evalDeltaSet, "eval-delta-set", false, "Mark --eval-delta as set (use when explicitly recording 0)")
	cmd.Flags().BoolVar(&won, "won", false, "true if the trained model was promoted; explicitly setting either way records the value")
	cmd.Flags().StringVar(&rawJSON, "raw-metrics", "", "Optional JSON object of additional metrics, stored as JSONB")
	return cmd
}

// parseRatiosCSV turns "0.8,0.1,0.1" into []float32{0.8, 0.1, 0.1}.
func parseRatiosCSV(s string) ([]float32, error) {
	parts := strings.Split(strings.TrimSpace(s), ",")
	out := make([]float32, 0, len(parts))
	for i, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		var f float64
		if _, err := fmt.Sscanf(p, "%f", &f); err != nil {
			return nil, fmt.Errorf("ratio[%d] %q: %w", i, p, err)
		}
		out = append(out, float32(f))
	}
	return out, nil
}

func openStore(ctx context.Context, cmd *cobra.Command, logger *logrus.Logger) (*store.Store, error) {
	dsn, _ := cmd.Flags().GetString("dsn")
	logger.SetLevel(logrus.WarnLevel) // CLI: keep migrate logs quiet
	st, err := store.Open(ctx, dsn, logger)
	if err != nil {
		return nil, fmt.Errorf("open store: %w", err)
	}
	return st, nil
}

func openTemporal(cmd *cobra.Command) (client.Client, error) {
	addr, _ := cmd.Flags().GetString("temporal")
	namespace, _ := cmd.Flags().GetString("namespace")
	c, err := client.Dial(client.Options{
		HostPort:  addr,
		Namespace: namespace,
		Identity:  "adam-dataset-cli",
	})
	if err != nil {
		return nil, fmt.Errorf("dial temporal %s: %w", addr, err)
	}
	return c, nil
}

func withCancel(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
	return ctx, cancel
}

func envOr(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}
