package splits_test

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamaton-core/pgutil"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/splits"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/store"
)

// seedVersion creates a dataset + version + N synthetic files each
// reporting fileRows rows. Returns the version_id the test should
// build splits against.
func seedVersion(t *testing.T, st *store.Store, slug string, fileRows []int) uuid.UUID {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if _, err := st.Pool.Exec(ctx, `
        INSERT INTO evo_datasets.datasets (id, display_name, task_type)
        VALUES ($1, $1, 'sft')
        ON CONFLICT (id) DO NOTHING
    `, slug); err != nil {
		t.Fatalf("seed dataset: %v", err)
	}
	var versionID uuid.UUID
	if err := st.Pool.QueryRow(ctx, `
        INSERT INTO evo_datasets.dataset_versions
            (dataset_id, version, status, format, row_count)
        VALUES ($1,
                (SELECT COALESCE(MAX(version),0)+1 FROM evo_datasets.dataset_versions WHERE dataset_id=$1),
                'ready', 'jsonl', $2)
        RETURNING id
    `, slug, sumRows(fileRows)).Scan(&versionID); err != nil {
		t.Fatalf("seed version: %v", err)
	}
	for i, n := range fileRows {
		if _, err := st.Pool.Exec(ctx, `
            INSERT INTO evo_datasets.dataset_files
                (version_id, object_key, file_path, byte_size, sha256, row_count, format)
            VALUES ($1, $2, $3, 0, '', $4, 'jsonl')
        `, versionID,
			fmt.Sprintf("%s/1/shard-%02d.jsonl", slug, i),
			fmt.Sprintf("shard-%02d.jsonl", i),
			n); err != nil {
			t.Fatalf("seed file %d: %v", i, err)
		}
	}
	return versionID
}

func sumRows(a []int) int64 {
	var s int64
	for _, n := range a {
		s += int64(n)
	}
	return s
}

func openStore(t *testing.T) *store.Store {
	t.Helper()
	dsn := pgutil.TestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	logger := logrus.New()
	logger.SetLevel(logrus.WarnLevel)
	st, err := store.Open(ctx, dsn, logger)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(st.Close)
	return st
}

// countAssignments returns split_name -> count for a given split.
func countAssignments(t *testing.T, st *store.Store, splitID uuid.UUID) map[string]int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows, err := st.Pool.Query(ctx, `
        SELECT split_name, COUNT(*) FROM evo_datasets.split_assignments
        WHERE split_id = $1 GROUP BY split_name
    `, splitID)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var name string
		var n int
		if err := rows.Scan(&name, &n); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out[name] = n
	}
	return out
}

func TestMakeProducesApproximateRatios(t *testing.T) {
	st := openStore(t)
	verID := seedVersion(t, st, "smoke-make", []int{4000, 4000, 2000}) // 10k rows total

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ss, err := splits.Make(ctx, st, verID,
		[]float32{0.8, 0.1, 0.1}, []string{"train", "val", "test"},
		"seed-1", "default-80-10-10")
	if err != nil {
		t.Fatalf("Make: %v", err)
	}
	counts := countAssignments(t, st, ss.ID)
	total := counts["train"] + counts["val"] + counts["test"]
	if total != 10000 {
		t.Fatalf("total = %d, want 10000", total)
	}
	// Each bucket within ±2% of expected (10k rows is plenty for the
	// hash to converge close to the ratios).
	tolerate(t, counts, "train", 0.8, total, 0.02)
	tolerate(t, counts, "val", 0.1, total, 0.02)
	tolerate(t, counts, "test", 0.1, total, 0.02)
}

func TestMakeIsDeterministic(t *testing.T) {
	st := openStore(t)
	verID := seedVersion(t, st, "smoke-det", []int{1000})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	first, err := splits.Make(ctx, st, verID,
		[]float32{0.7, 0.3}, []string{"train", "val"}, "seed-1", "a")
	if err != nil {
		t.Fatalf("Make a: %v", err)
	}
	second, err := splits.Make(ctx, st, verID,
		[]float32{0.7, 0.3}, []string{"train", "val"}, "seed-1", "b")
	if err != nil {
		t.Fatalf("Make b: %v", err)
	}
	a := assignmentsByRowRef(t, st, first.ID)
	b := assignmentsByRowRef(t, st, second.ID)
	if len(a) != len(b) {
		t.Fatalf("assignment counts differ: a=%d b=%d", len(a), len(b))
	}
	for k, v := range a {
		if b[k] != v {
			t.Errorf("row %q: a=%q b=%q (same salt should produce same bucket)", k, v, b[k])
		}
	}
}

func assignmentsByRowRef(t *testing.T, st *store.Store, splitID uuid.UUID) map[string]string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows, err := st.Pool.Query(ctx, `
        SELECT row_ref, split_name FROM evo_datasets.split_assignments WHERE split_id = $1
    `, splitID)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var r, n string
		if err := rows.Scan(&r, &n); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out[r] = n
	}
	return out
}

func TestMakeRejectsInvalidRatios(t *testing.T) {
	st := openStore(t)
	verID := seedVersion(t, st, "bad-ratios", []int{100})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cases := []struct {
		name   string
		ratios []float32
		names  []string
	}{
		{"sum>1", []float32{0.6, 0.6}, []string{"a", "b"}},
		{"sum<1", []float32{0.3, 0.3}, []string{"a", "b"}},
		{"empty", []float32{}, []string{}},
		{"length mismatch", []float32{0.5, 0.5}, []string{"only-one"}},
		{"negative", []float32{1.0, -0.0001}, []string{"a", "b"}},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			if _, err := splits.Make(ctx, st, verID, tc.ratios, tc.names, "s", "n"); err == nil {
				t.Errorf("Make(%v, %v): want error, got nil", tc.ratios, tc.names)
			}
		})
	}
}

func TestMakeKFoldDisjointValSets(t *testing.T) {
	st := openStore(t)
	verID := seedVersion(t, st, "kfold-smoke", []int{5000})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	folds, err := splits.MakeKFold(ctx, st, verID, 5, "seed-1", "fold")
	if err != nil {
		t.Fatalf("MakeKFold: %v", err)
	}
	if len(folds) != 5 {
		t.Fatalf("got %d folds, want 5", len(folds))
	}

	// Each fold's val set should be roughly 1/k of total.
	for i, f := range folds {
		counts := countAssignments(t, st, f.ID)
		total := counts["train"] + counts["val"]
		if total != 5000 {
			t.Errorf("fold %d total = %d, want 5000", i, total)
		}
		// ±3% tolerance on per-fold val ratio (smaller per-fold sample
		// than the overall test set).
		tolerate(t, counts, "val", 0.2, total, 0.03)
	}

	// The 5 fold val sets should be disjoint (different per-fold
	// salt domains).
	totalValRows := 0
	allVal := map[string]struct{}{}
	for _, f := range folds {
		a := assignmentsByRowRef(t, st, f.ID)
		for ref, name := range a {
			if name == "val" {
				totalValRows++
				allVal[ref] = struct{}{}
			}
		}
	}
	if len(allVal) != totalValRows {
		t.Errorf("expected val sets disjoint across folds; got %d distinct row_refs from %d total val assignments",
			len(allVal), totalValRows)
	}
}

func TestMakeRejectsDuplicateName(t *testing.T) {
	st := openStore(t)
	verID := seedVersion(t, st, "dup-name", []int{100})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := splits.Make(ctx, st, verID,
		[]float32{0.5, 0.5}, []string{"a", "b"}, "s", "shared-name"); err != nil {
		t.Fatalf("first Make: %v", err)
	}
	if _, err := splits.Make(ctx, st, verID,
		[]float32{0.5, 0.5}, []string{"a", "b"}, "s", "shared-name"); err == nil {
		t.Errorf("second Make with same name: want UNIQUE violation, got nil")
	}
}

func TestMakeRequiresRowCounts(t *testing.T) {
	st := openStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Seed a version with a file that has row_count = NULL (binary).
	if _, err := st.Pool.Exec(ctx, `
        INSERT INTO evo_datasets.datasets (id, display_name, task_type)
        VALUES ('binary-ds', 'b', 'sft')
    `); err != nil {
		t.Fatalf("seed dataset: %v", err)
	}
	var verID uuid.UUID
	if err := st.Pool.QueryRow(ctx, `
        INSERT INTO evo_datasets.dataset_versions (dataset_id, version, status, format)
        VALUES ('binary-ds', 1, 'ready', 'jsonl') RETURNING id
    `).Scan(&verID); err != nil {
		t.Fatalf("seed version: %v", err)
	}
	if _, err := st.Pool.Exec(ctx, `
        INSERT INTO evo_datasets.dataset_files
            (version_id, object_key, file_path, byte_size, sha256, row_count, format)
        VALUES ($1, 'binary-ds/1/blob.bin', 'blob.bin', 0, '', NULL, 'raw')
    `, verID); err != nil {
		t.Fatalf("seed file: %v", err)
	}
	if _, err := splits.Make(ctx, st, verID,
		[]float32{0.5, 0.5}, []string{"a", "b"}, "s", "n"); err == nil {
		t.Errorf("Make on NULL-row-count file: want error, got nil")
	}
}

func tolerate(t *testing.T, counts map[string]int, name string, wantRatio float64, total int, tol float64) {
	t.Helper()
	got := float64(counts[name]) / float64(total)
	if math.Abs(got-wantRatio) > tol {
		t.Errorf("%s ratio = %.4f, want %.4f ± %.4f (count=%d/%d)", name, got, wantRatio, tol, counts[name], total)
	}
}
