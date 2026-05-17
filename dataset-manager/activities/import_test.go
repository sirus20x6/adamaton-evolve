package activities_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	"github.com/testcontainers/testcontainers-go/modules/minio"

	"github.com/sirus20x6/adamaton-core/pgutil"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/activities"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/blob"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/importer"
	"github.com/sirus20x6/adamaton-evolve/dataset-manager/store"
)

const (
	testMinioImage = "minio/minio:RELEASE.2025-04-22T22-12-26Z"
	testAccessKey  = "minioadmin"
	testSecretKey  = "minioadmin"
)

// Shared MinIO container — reused across tests in this binary; bucket
// per test for isolation.
var (
	sharedMinioOnce sync.Once
	sharedMinioErr  error
	sharedEndpoint  string
)

func startSharedMinio() {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	container, err := minio.Run(ctx, testMinioImage,
		minio.WithUsername(testAccessKey),
		minio.WithPassword(testSecretKey),
	)
	if err != nil {
		sharedMinioErr = err
		return
	}
	conn, err := container.ConnectionString(ctx)
	if err != nil {
		sharedMinioErr = err
		return
	}
	sharedEndpoint = "http://" + conn
}

// newEnv wires a fresh Postgres database (via pgutil.TestDSN) and a
// fresh bucket on the shared MinIO container into an Activities
// receiver. Returns the receiver plus a registered "smoke" dataset
// the per-test code can use for BeginVersion.
func newEnv(t *testing.T) (*activities.Activities, string) {
	t.Helper()

	sharedMinioOnce.Do(startSharedMinio)
	if sharedMinioErr != nil {
		t.Fatalf("start shared minio: %v", sharedMinioErr)
	}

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

	bucket := sanitiseBucket(t.Name())
	b, err := blob.NewS3(ctx, blob.S3Config{
		Endpoint:           sharedEndpoint,
		Region:             "us-east-1",
		Bucket:             bucket,
		AccessKey:          testAccessKey,
		SecretKey:          testSecretKey,
		MultipartThreshold: 1024,
	})
	if err != nil {
		t.Fatalf("blob.NewS3: %v", err)
	}
	if err := b.EnsureBucket(ctx); err != nil {
		t.Fatalf("EnsureBucket: %v", err)
	}

	a := activities.New(activities.Deps{
		Store:  st,
		Blob:   b,
		Logger: logger,
		Importers: map[string]importer.Importer{
			"local": importer.NewLocal(),
		},
	})

	if _, err := st.Pool.Exec(ctx, `
        INSERT INTO evo_datasets.datasets (id, display_name, task_type)
        VALUES ('smoke', 'Smoke', 'sft')
    `); err != nil {
		t.Fatalf("seed dataset: %v", err)
	}
	return a, bucket
}

func sanitiseBucket(name string) string {
	b := strings.ToLower(strings.ReplaceAll(name, "_", "-"))
	b = strings.ReplaceAll(b, "/", "-")
	if len(b) > 63 {
		b = b[:63]
	}
	return b
}

// TestImportLocalEndToEnd is the PR 3 acceptance test: register +
// BeginVersion + ImportFiles + FinalizeVersion produces a 'ready'
// version with the expected file rows and objects in blob storage.
func TestImportLocalEndToEnd(t *testing.T) {
	a, bucket := newEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	src := t.TempDir()
	writeFile(t, filepath.Join(src, "train.jsonl"),
		`{"prompt":"a","completion":"x"}`+"\n"+
			`{"prompt":"b","completion":"y"}`+"\n"+
			`{"prompt":"c","completion":"z"}`+"\n")
	writeFile(t, filepath.Join(src, "val.jsonl"),
		`{"prompt":"d","completion":"w"}`+"\n")

	begin, err := a.BeginVersion(ctx, activities.BeginVersionInput{
		DatasetID: "smoke",
		Notes:     "first import",
	})
	if err != nil {
		t.Fatalf("BeginVersion: %v", err)
	}
	if begin.Version != 1 {
		t.Errorf("BeginVersion: version = %d, want 1", begin.Version)
	}

	imported, err := a.ImportFiles(ctx, activities.ImportFilesInput{
		DatasetID:  "smoke",
		VersionID:  begin.VersionID,
		Version:    begin.Version,
		SourceKind: "local",
		SourceRef:  src,
	})
	if err != nil {
		t.Fatalf("ImportFiles: %v", err)
	}
	if imported.FileCount != 2 {
		t.Errorf("ImportFiles: FileCount = %d, want 2", imported.FileCount)
	}
	if imported.RowCount != 4 {
		t.Errorf("ImportFiles: RowCount = %d, want 4 (3 train + 1 val)", imported.RowCount)
	}
	if imported.ByteCount == 0 {
		t.Errorf("ImportFiles: ByteCount = 0, want > 0")
	}
	if imported.Format != "jsonl" {
		t.Errorf("ImportFiles: Format = %q, want jsonl", imported.Format)
	}

	if err := a.FinalizeVersion(ctx, activities.FinalizeVersionInput{
		VersionID: begin.VersionID,
		RowCount:  imported.RowCount,
		ByteCount: imported.ByteCount,
		Format:    imported.Format,
	}); err != nil {
		t.Fatalf("FinalizeVersion: %v", err)
	}

	// Verify dataset_versions row is now 'ready' with correct totals.
	var status, format string
	var rowCount, byteCount int64
	if err := a.Store.Pool.QueryRow(ctx, `
        SELECT status, row_count, byte_count, format FROM evo_datasets.dataset_versions WHERE id = $1
    `, begin.VersionID).Scan(&status, &rowCount, &byteCount, &format); err != nil {
		t.Fatalf("read back version: %v", err)
	}
	if status != "ready" {
		t.Errorf("version status = %q, want ready", status)
	}
	if rowCount != 4 || byteCount == 0 || format != "jsonl" {
		t.Errorf("version totals: rows=%d bytes=%d format=%q (want rows=4, bytes>0, format=jsonl)",
			rowCount, byteCount, format)
	}

	// dataset_files: 2 rows, sha256 + sizes populated.
	rows, err := a.Store.Pool.Query(ctx, `
        SELECT file_path, byte_size, row_count, format, sha256 FROM evo_datasets.dataset_files
        WHERE version_id = $1 ORDER BY file_path
    `, begin.VersionID)
	if err != nil {
		t.Fatalf("query files: %v", err)
	}
	defer rows.Close()
	var fileCount int
	for rows.Next() {
		var (
			fp     string
			size   int64
			rc     *int64
			format string
			sha    string
		)
		if err := rows.Scan(&fp, &size, &rc, &format, &sha); err != nil {
			t.Fatalf("scan file row: %v", err)
		}
		if len(sha) != 64 { // sha256 hex = 64 chars
			t.Errorf("file %q: sha256 length %d, want 64", fp, len(sha))
		}
		if rc == nil || *rc == 0 {
			t.Errorf("file %q: jsonl row_count is nil/zero", fp)
		}
		fileCount++
	}
	if fileCount != 2 {
		t.Errorf("dataset_files count = %d, want 2", fileCount)
	}

	// dataset_sources: one row, kind=local, ref absolute path.
	var srcKind, srcRef string
	if err := a.Store.Pool.QueryRow(ctx, `
        SELECT kind, ref FROM evo_datasets.dataset_sources WHERE version_id = $1
    `, begin.VersionID).Scan(&srcKind, &srcRef); err != nil {
		t.Fatalf("read source: %v", err)
	}
	if srcKind != "local" {
		t.Errorf("source kind = %q, want local", srcKind)
	}

	// Blob storage: two objects under <slug>/<version>/.
	prefix := fmt.Sprintf("smoke/%d/", begin.Version)
	objs, err := a.Blob.List(ctx, prefix, 0)
	if err != nil {
		t.Fatalf("blob.List: %v", err)
	}
	if len(objs) != 2 {
		t.Errorf("blob objects under %s: got %d, want 2 (bucket=%s)", prefix, len(objs), bucket)
	}
	// Sanity: fetching one returns the expected content.
	rc, err := a.Blob.Get(ctx, fmt.Sprintf("smoke/%d/val.jsonl", begin.Version))
	if err != nil {
		t.Fatalf("blob.Get val.jsonl: %v", err)
	}
	body, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !strings.Contains(string(body), `"prompt":"d"`) {
		t.Errorf("val.jsonl roundtrip: body does not contain expected prompt; got %q", string(body))
	}
}

// TestBeginVersionMonotonic checks that consecutive BeginVersion calls
// on the same dataset produce 1, 2, 3 deterministically.
func TestBeginVersionMonotonic(t *testing.T) {
	a, _ := newEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for want := 1; want <= 3; want++ {
		got, err := a.BeginVersion(ctx, activities.BeginVersionInput{DatasetID: "smoke"})
		if err != nil {
			t.Fatalf("BeginVersion #%d: %v", want, err)
		}
		if got.Version != want {
			t.Errorf("BeginVersion #%d: version = %d, want %d", want, got.Version, want)
		}
	}
}

// TestFailVersionMarksRow verifies the workflow's failure path: a
// FailVersion call against an importing version flips it to 'failed'.
func TestFailVersionMarksRow(t *testing.T) {
	a, _ := newEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	begin, err := a.BeginVersion(ctx, activities.BeginVersionInput{DatasetID: "smoke"})
	if err != nil {
		t.Fatalf("BeginVersion: %v", err)
	}
	if err := a.FailVersion(ctx, activities.FailVersionInput{
		VersionID: begin.VersionID,
		Reason:    "test forced failure",
	}); err != nil {
		t.Fatalf("FailVersion: %v", err)
	}
	var status, notes string
	if err := a.Store.Pool.QueryRow(ctx, `
        SELECT status, notes FROM evo_datasets.dataset_versions WHERE id = $1
    `, begin.VersionID).Scan(&status, &notes); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if status != "failed" {
		t.Errorf("status = %q, want failed", status)
	}
	if !strings.Contains(notes, "test forced failure") {
		t.Errorf("notes = %q, want to contain reason", notes)
	}
}

// TestImportHuggingFaceMockedHub wires a real HFImporter against an
// httptest server that mimics the Hub, then runs BeginVersion +
// ImportFiles + FinalizeVersion through the activity layer. The point
// is to prove the HF importer end-to-end produces dataset_files rows +
// S3 objects with the right provenance, without depending on
// huggingface.co network availability.
func TestImportHuggingFaceMockedHub(t *testing.T) {
	a, _ := newEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	files := map[string]string{
		"train.jsonl":    `{"q":"a","a":"x"}` + "\n" + `{"q":"b","a":"y"}` + "\n",
		"data/eval.json": `{"single":"doc"}`,
		"README.md":      "should be skipped",
	}
	hubURL := mockHFHub(t, "shashashasha", files)

	// Replace the "huggingface" importer slot with one pointed at our
	// fake. The activities receiver's Importers map is exported so
	// tests can rewire individual sources without rebuilding the Deps.
	a.Importers["huggingface"] = importer.NewHF(importer.HFConfig{Endpoint: hubURL})

	begin, err := a.BeginVersion(ctx, activities.BeginVersionInput{DatasetID: "smoke"})
	if err != nil {
		t.Fatalf("BeginVersion: %v", err)
	}
	imported, err := a.ImportFiles(ctx, activities.ImportFilesInput{
		DatasetID:  "smoke",
		VersionID:  begin.VersionID,
		Version:    begin.Version,
		SourceKind: "huggingface",
		SourceRef:  "owner/data@v1",
	})
	if err != nil {
		t.Fatalf("ImportFiles: %v", err)
	}
	// README.md is filtered by the HF importer; that leaves 2 files.
	if imported.FileCount != 2 {
		t.Errorf("FileCount = %d, want 2 (README.md must be filtered)", imported.FileCount)
	}
	// 2 jsonl rows + 1 json single-doc = 3.
	if imported.RowCount != 3 {
		t.Errorf("RowCount = %d, want 3 (2 jsonl + 1 json)", imported.RowCount)
	}
	// Mixed jsonl + json -> "mixed" at the version level.
	if imported.Format != "mixed" {
		t.Errorf("Format = %q, want mixed", imported.Format)
	}

	if err := a.FinalizeVersion(ctx, activities.FinalizeVersionInput{
		VersionID: begin.VersionID,
		RowCount:  imported.RowCount,
		ByteCount: imported.ByteCount,
		Format:    imported.Format,
	}); err != nil {
		t.Fatalf("FinalizeVersion: %v", err)
	}

	// Provenance written to dataset_sources.
	var kind, ref, commit, license string
	if err := a.Store.Pool.QueryRow(ctx, `
        SELECT kind, ref, commit_hash, license FROM evo_datasets.dataset_sources WHERE version_id = $1
    `, begin.VersionID).Scan(&kind, &ref, &commit, &license); err != nil {
		t.Fatalf("read source: %v", err)
	}
	if kind != "huggingface" {
		t.Errorf("kind = %q, want huggingface", kind)
	}
	if commit != "shashashasha" {
		t.Errorf("commit_hash = %q, want shashashasha", commit)
	}
	if license != "apache-2.0" {
		t.Errorf("license = %q, want apache-2.0", license)
	}
	if !strings.Contains(ref, "@v1") {
		t.Errorf("ref = %q, want to contain @v1", ref)
	}
}

// TestImportFailsForMissingImporter exercises the unhappy path where
// SourceKind has no registered importer — the activity must surface a
// clear error rather than panic on a nil map entry.
func TestImportFailsForMissingImporter(t *testing.T) {
	a, _ := newEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	begin, err := a.BeginVersion(ctx, activities.BeginVersionInput{DatasetID: "smoke"})
	if err != nil {
		t.Fatalf("BeginVersion: %v", err)
	}
	_, err = a.ImportFiles(ctx, activities.ImportFilesInput{
		DatasetID:  "smoke",
		VersionID:  begin.VersionID,
		Version:    begin.Version,
		SourceKind: "huggingface", // not registered in test env
		SourceRef:  "anything",
	})
	if err == nil {
		t.Errorf("ImportFiles: expected error for unregistered importer, got nil")
	}
}

func writeFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write %q: %v", path, err)
	}
}

// mockHFHub spins a minimal httptest server matching the slice of the
// HuggingFace Hub API the importer touches. Used by the HF activity
// e2e test in this package; the importer package has a richer fake of
// its own for unit testing the HFImporter in isolation.
func mockHFHub(t *testing.T, sha string, files map[string]string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/datasets/"):
			siblings := make([]map[string]string, 0, len(files))
			for name := range files {
				siblings = append(siblings, map[string]string{"rfilename": name})
			}
			resp := map[string]any{
				"sha":      sha,
				"siblings": siblings,
				"cardData": map[string]string{"license": "apache-2.0"},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resp)
		case strings.HasPrefix(r.URL.Path, "/datasets/"):
			// /datasets/{owner}/{name}/resolve/{sha}/{path}
			rest := strings.TrimPrefix(r.URL.Path, "/datasets/")
			parts := strings.SplitN(rest, "/", 4)
			if len(parts) != 4 || parts[2] != "resolve" {
				http.Error(w, "bad path: "+r.URL.Path, http.StatusBadRequest)
				return
			}
			tail := strings.SplitN(parts[3], "/", 2)
			if len(tail) != 2 {
				http.Error(w, "bad path: "+r.URL.Path, http.StatusBadRequest)
				return
			}
			body, ok := files[tail[1]]
			if !ok {
				http.Error(w, "no file: "+tail[1], http.StatusNotFound)
				return
			}
			_, _ = io.WriteString(w, body)
		default:
			http.Error(w, "no handler", http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

var _ = uuid.Nil // keep uuid import alive if linter would otherwise drop it
var _ = sync.Mutex{}
