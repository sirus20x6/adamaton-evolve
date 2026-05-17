package importer_test

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/sirus20x6/adamaton-evolve/dataset-manager/importer"
)

// makeZip writes a zip archive containing the given files map (name -> body)
// and returns the raw bytes.
func makeZip(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := zip.NewWriter(&buf)
	// Sort entries so the archive is deterministic across test runs.
	names := make([]string, 0, len(files))
	for n := range files {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, name := range names {
		f, err := w.Create(name)
		if err != nil {
			t.Fatalf("zip create %q: %v", name, err)
		}
		if _, err := io.WriteString(f, files[name]); err != nil {
			t.Fatalf("zip write %q: %v", name, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}
	return buf.Bytes()
}

// mockKaggle spins an httptest server matching the slice of the Kaggle
// API the importer touches. It captures the auth header so tests can
// assert SetBasicAuth round-tripped correctly.
type mockKaggle struct {
	*httptest.Server
	authSeen        string
	downloadCount   int
	requireAuth     bool
	versionMetadata int
}

func newMockKaggle(t *testing.T, zipBytes []byte, opts ...func(*mockKaggle)) *mockKaggle {
	t.Helper()
	mk := &mockKaggle{versionMetadata: 7}
	for _, o := range opts {
		o(mk)
	}
	mk.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mk.authSeen = r.Header.Get("Authorization")
		if mk.requireAuth && mk.authSeen == "" {
			http.Error(w, `{"error":"auth required"}`, http.StatusUnauthorized)
			return
		}
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/v1/datasets/download/"):
			mk.downloadCount++
			w.Header().Set("Content-Type", "application/zip")
			_, _ = w.Write(zipBytes)
		case strings.HasPrefix(r.URL.Path, "/api/v1/datasets/view/"):
			resp := map[string]any{
				"licenseName":          "CC-BY-4.0",
				"currentVersionNumber": mk.versionMetadata,
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resp)
		default:
			http.Error(w, "no handler for "+r.URL.Path, http.StatusNotFound)
		}
	}))
	t.Cleanup(mk.Server.Close)
	return mk
}

func TestKaggleImporterHappyPath(t *testing.T) {
	zipBytes := makeZip(t, map[string]string{
		"train.csv":     "id,label\n1,cat\n2,dog\n",
		"data/test.csv": "id,label\n3,cat\n",
		"README.md":     "should still come through (not metadata-filtered for Kaggle)",
	})
	srv := newMockKaggle(t, zipBytes)

	imp, err := importer.NewKaggle(importer.KaggleConfig{
		Endpoint: srv.URL,
		Username: "tester",
		Key:      "abc123",
	})
	if err != nil {
		t.Fatalf("NewKaggle: %v", err)
	}

	got, err := imp.Fetch(context.Background(), "zynicide/wine-reviews")
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	defer got.Cleanup()

	if got.Source.Kind != "kaggle" {
		t.Errorf("Kind = %q, want kaggle", got.Source.Kind)
	}
	if got.Source.License != "CC-BY-4.0" {
		t.Errorf("License = %q, want CC-BY-4.0", got.Source.License)
	}
	if got.Source.CommitHash != "7" {
		t.Errorf("CommitHash = %q, want 7 (from currentVersionNumber)", got.Source.CommitHash)
	}
	if got.Source.Ref != "zynicide/wine-reviews" {
		t.Errorf("Ref = %q, want zynicide/wine-reviews", got.Source.Ref)
	}

	wantBases := map[string]bool{"train.csv": true, "test.csv": true, "README.md": true}
	if len(got.Files) != 3 {
		t.Fatalf("Files: got %d (%v), want 3", len(got.Files), got.Files)
	}
	for _, f := range got.Files {
		base := filepath.Base(f)
		if !wantBases[base] {
			t.Errorf("unexpected file %q", base)
		}
		// Zip should not have remained in the working dir.
		if filepath.Ext(f) == ".zip" {
			t.Errorf("downloaded zip leaked into Files: %q", f)
		}
	}

	// Sanity: file content roundtripped.
	for _, f := range got.Files {
		if filepath.Base(f) == "train.csv" {
			b, _ := os.ReadFile(f)
			if !strings.Contains(string(b), "cat") {
				t.Errorf("train.csv content unexpected: %q", string(b))
			}
		}
	}
}

func TestKaggleImporterRejectsBadRefs(t *testing.T) {
	imp, err := importer.NewKaggle(importer.KaggleConfig{
		Endpoint: "http://does-not-matter",
		Username: "u",
		Key:      "k",
	})
	if err != nil {
		t.Fatalf("NewKaggle: %v", err)
	}
	for _, c := range []string{"", "no-slash", "owner/", "/slug", "a/b/c"} {
		c := c
		t.Run("ref="+c, func(t *testing.T) {
			if _, err := imp.Fetch(context.Background(), c); err == nil {
				t.Errorf("Fetch(%q): want error, got nil", c)
			}
		})
	}
}

func TestKaggleImporterRequiresCredentials(t *testing.T) {
	if _, err := importer.NewKaggle(importer.KaggleConfig{Username: "u"}); err == nil {
		t.Errorf("NewKaggle without key: want error, got nil")
	}
	if _, err := importer.NewKaggle(importer.KaggleConfig{Key: "k"}); err == nil {
		t.Errorf("NewKaggle without username: want error, got nil")
	}
}

func TestKaggleImporterSendsBasicAuth(t *testing.T) {
	zipBytes := makeZip(t, map[string]string{"a.csv": "x"})
	srv := newMockKaggle(t, zipBytes, func(m *mockKaggle) { m.requireAuth = true })

	imp, _ := importer.NewKaggle(importer.KaggleConfig{
		Endpoint: srv.URL,
		Username: "tester",
		Key:      "abc123",
	})
	if _, err := imp.Fetch(context.Background(), "o/s"); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if !strings.HasPrefix(srv.authSeen, "Basic ") {
		t.Errorf("Authorization = %q, want Basic ...", srv.authSeen)
	}
}

func TestKaggleImporterVersionPin(t *testing.T) {
	zipBytes := makeZip(t, map[string]string{"a.csv": "x"})
	srv := newMockKaggle(t, zipBytes)

	imp, _ := importer.NewKaggle(importer.KaggleConfig{
		Endpoint: srv.URL,
		Username: "tester",
		Key:      "abc123",
	})
	got, err := imp.Fetch(context.Background(), "o/s?version=3")
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	defer got.Cleanup()
	// Explicit version pin wins over metadata's currentVersionNumber.
	if got.Source.CommitHash != "3" {
		t.Errorf("CommitHash = %q, want 3 (explicit version pin)", got.Source.CommitHash)
	}
}
