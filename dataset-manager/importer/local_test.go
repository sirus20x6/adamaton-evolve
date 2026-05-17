package importer_test

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/sirus20x6/adamaton-evolve/dataset-manager/importer"
)

func TestLocalImporterFetch(t *testing.T) {
	dir := t.TempDir()
	mustWrite(t, filepath.Join(dir, "a.jsonl"), `{"x":1}`+"\n")
	mustWrite(t, filepath.Join(dir, "b.jsonl"), `{"x":2}`+"\n")
	if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o755); err != nil {
		t.Fatalf("mkdir sub: %v", err)
	}
	mustWrite(t, filepath.Join(dir, "sub", "c.jsonl"), `{"x":3}`+"\n")

	imp := importer.NewLocal()
	got, err := imp.Fetch(context.Background(), dir)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	defer got.Cleanup()

	if got.Source.Kind != "local" {
		t.Errorf("Kind = %q, want %q", got.Source.Kind, "local")
	}
	if !strings.HasSuffix(got.Source.Ref, dir) && got.Source.Ref != dir {
		// Source.Ref is the absolute form; t.TempDir already returns
		// an absolute path on Linux so direct equality is the common
		// case. The HasSuffix branch covers symlinked tmpdirs.
		t.Errorf("Ref = %q, want absolute form of %q", got.Source.Ref, dir)
	}

	wantBases := []string{"a.jsonl", "b.jsonl", "c.jsonl"}
	var gotBases []string
	for _, f := range got.Files {
		gotBases = append(gotBases, filepath.Base(f))
	}
	sort.Strings(gotBases)
	if len(gotBases) != len(wantBases) {
		t.Fatalf("Files: got %d (%v), want %d (%v)", len(gotBases), gotBases, len(wantBases), wantBases)
	}
	for i, b := range wantBases {
		if gotBases[i] != b {
			t.Errorf("Files[%d] basename: got %q, want %q", i, gotBases[i], b)
		}
	}

	// LocalImporter Cleanup must be a no-op — the source directory
	// must still exist after Cleanup runs.
	if err := got.Cleanup(); err != nil {
		t.Errorf("Cleanup: %v", err)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Errorf("source dir vanished after Cleanup: %v", err)
	}
}

func TestLocalImporterRejectsNonDir(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "not-a-dir")
	mustWrite(t, file, "x")

	if _, err := importer.NewLocal().Fetch(context.Background(), file); err == nil {
		t.Errorf("Fetch(non-directory): want error, got nil")
	}
}

func TestLocalImporterRejectsEmpty(t *testing.T) {
	dir := t.TempDir()
	if _, err := importer.NewLocal().Fetch(context.Background(), dir); err == nil {
		t.Errorf("Fetch(empty dir): want error, got nil")
	}
}

func mustWrite(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write %q: %v", path, err)
	}
}
