package importer_test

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

	"github.com/sirus20x6/adamaton-evolve/dataset-manager/importer"
)

// fakeHubFile is the per-file payload the mock serves.
type fakeHubFile struct {
	Body string
}

// fakeHub spins up an httptest server that mimics the slice of the
// HuggingFace Hub API the importer touches. The server records every
// request so tests can assert on auth headers + URL shape.
type fakeHub struct {
	*httptest.Server

	mu              sync.Mutex
	requests        []*http.Request
	bodies          []string
	authHeaderSeen  string
	userAgentSeen   string
	requireAuth     bool
	notFoundOnRepo  string
	requestedRepo   string
	requestedSha    string
	requestedFiles  []string
	servedFiles     map[string]string // path -> body
	revisionDefault string
}

func newFakeHub(t *testing.T, sha string, files map[string]string, opts ...func(*fakeHub)) *fakeHub {
	t.Helper()
	h := &fakeHub{
		servedFiles:     files,
		revisionDefault: "main",
	}
	for _, o := range opts {
		o(h)
	}
	h.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		h.requests = append(h.requests, r.Clone(r.Context()))
		if v := r.Header.Get("Authorization"); v != "" {
			h.authHeaderSeen = v
		}
		if v := r.Header.Get("User-Agent"); v != "" {
			h.userAgentSeen = v
		}
		h.mu.Unlock()

		if h.requireAuth && r.Header.Get("Authorization") == "" {
			http.Error(w, `{"error":"auth required"}`, http.StatusUnauthorized)
			return
		}

		switch {
		case strings.HasPrefix(r.URL.Path, "/api/datasets/"):
			repo := strings.TrimPrefix(r.URL.Path, "/api/datasets/")
			if repo == h.notFoundOnRepo {
				http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
				return
			}
			h.requestedRepo = repo
			rev := r.URL.Query().Get("revision")
			if rev == "" {
				rev = h.revisionDefault
			}
			siblings := make([]map[string]string, 0, len(files))
			for name := range files {
				siblings = append(siblings, map[string]string{"rfilename": name})
			}
			resp := map[string]any{
				"sha":      sha,
				"siblings": siblings,
				"cardData": map[string]string{"license": "apache-2.0"},
				"tags":     []string{"size-categories:n<1K"},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resp)

		case strings.HasPrefix(r.URL.Path, "/datasets/"):
			// /datasets/{repo}/resolve/{sha}/{path}
			parts := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/datasets/"), "/", 4)
			if len(parts) != 4 || parts[2] != "resolve" {
				http.Error(w, "bad path: "+r.URL.Path, http.StatusBadRequest)
				return
			}
			// parts[0]=owner, parts[1]=name, parts[3]=path-after-sha?
			// repo is owner/name; the path /datasets/{owner}/{name}/resolve/{sha}/{...}
			repo := parts[0] + "/" + parts[1]
			tail := parts[3]
			// tail starts with "{sha}/{path}"
			tailParts := strings.SplitN(tail, "/", 2)
			if len(tailParts) != 2 {
				http.Error(w, "missing path: "+r.URL.Path, http.StatusBadRequest)
				return
			}
			gotSha := tailParts[0]
			rel := tailParts[1]
			h.mu.Lock()
			h.requestedSha = gotSha
			h.requestedFiles = append(h.requestedFiles, rel)
			h.mu.Unlock()
			body, ok := files[rel]
			if !ok {
				http.Error(w, "not found: "+rel, http.StatusNotFound)
				return
			}
			_ = repo // unused but kept for clarity
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = io.WriteString(w, body)

		default:
			http.Error(w, "no handler for "+r.URL.Path, http.StatusNotFound)
		}
	}))
	t.Cleanup(h.Close)
	return h
}

func TestHFImporterHappyPath(t *testing.T) {
	files := map[string]string{
		"train.jsonl":    `{"x":1}` + "\n" + `{"x":2}` + "\n",
		"data/val.jsonl": `{"x":3}` + "\n",
		"README.md":      "# don't download me",
		".gitattributes": "*.jsonl filter=lfs",
	}
	hub := newFakeHub(t, "abc123", files)

	imp := importer.NewHF(importer.HFConfig{
		Endpoint: hub.URL,
	})
	got, err := imp.Fetch(context.Background(), "owner/data@v1.0")
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	defer got.Cleanup()

	if got.Source.Kind != "huggingface" {
		t.Errorf("Source.Kind = %q, want huggingface", got.Source.Kind)
	}
	if got.Source.CommitHash != "abc123" {
		t.Errorf("CommitHash = %q, want abc123", got.Source.CommitHash)
	}
	if got.Source.License != "apache-2.0" {
		t.Errorf("License = %q, want apache-2.0", got.Source.License)
	}
	if got.Source.Ref != "owner/data@v1.0" {
		t.Errorf("Ref = %q, want owner/data@v1.0", got.Source.Ref)
	}

	// README + .gitattributes must be filtered out.
	wantBases := []string{"train.jsonl", "val.jsonl"}
	if len(got.Files) != len(wantBases) {
		t.Fatalf("Files: got %d (%v), want 2", len(got.Files), got.Files)
	}
	for _, f := range got.Files {
		base := filepath.Base(f)
		if base == "README.md" || base == ".gitattributes" {
			t.Errorf("downloaded metadata-only file %q", base)
		}
	}

	// Verify content of one file roundtripped.
	for _, f := range got.Files {
		if filepath.Base(f) == "train.jsonl" {
			b, err := os.ReadFile(f)
			if err != nil {
				t.Fatalf("read train.jsonl: %v", err)
			}
			if string(b) != files["train.jsonl"] {
				t.Errorf("train.jsonl roundtrip mismatch:\n  got %q\n  want %q", string(b), files["train.jsonl"])
			}
		}
	}

	// Mock saw the right repo + sha + revision.
	if hub.requestedRepo != "owner/data" {
		t.Errorf("requested repo = %q, want owner/data", hub.requestedRepo)
	}
	if hub.requestedSha != "abc123" {
		t.Errorf("requested sha = %q, want abc123", hub.requestedSha)
	}
}

func TestHFImporterDefaultsToMain(t *testing.T) {
	hub := newFakeHub(t, "deadbeef", map[string]string{"a.jsonl": `{"k":1}` + "\n"})
	imp := importer.NewHF(importer.HFConfig{Endpoint: hub.URL})
	got, err := imp.Fetch(context.Background(), "owner/name")
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	defer got.Cleanup()
	if !strings.HasSuffix(got.Source.Ref, "@main") {
		t.Errorf("Ref = %q, want suffix @main", got.Source.Ref)
	}
}

func TestHFImporterAuthHeader(t *testing.T) {
	hub := newFakeHub(t, "sha", map[string]string{"a.jsonl": "x"}, func(h *fakeHub) {
		h.requireAuth = true
	})
	imp := importer.NewHF(importer.HFConfig{
		Endpoint: hub.URL,
		Token:    "hf_secrettoken",
	})
	if _, err := imp.Fetch(context.Background(), "owner/private"); err != nil {
		t.Fatalf("Fetch with token: %v", err)
	}
	if hub.authHeaderSeen != "Bearer hf_secrettoken" {
		t.Errorf("Authorization header = %q, want Bearer hf_secrettoken", hub.authHeaderSeen)
	}
	if !strings.Contains(hub.userAgentSeen, "adam-dataset") {
		t.Errorf("User-Agent = %q, want to contain adam-dataset", hub.userAgentSeen)
	}
}

func TestHFImporterFailsWithoutToken(t *testing.T) {
	hub := newFakeHub(t, "sha", map[string]string{"a.jsonl": "x"}, func(h *fakeHub) {
		h.requireAuth = true
	})
	imp := importer.NewHF(importer.HFConfig{Endpoint: hub.URL}) // no token
	if _, err := imp.Fetch(context.Background(), "owner/private"); err == nil {
		t.Errorf("Fetch without token: want error, got nil")
	}
}

func TestHFImporterRejectsBadRefs(t *testing.T) {
	imp := importer.NewHF(importer.HFConfig{Endpoint: "http://does-not-matter"})
	cases := []string{"", "no-slash", "owner/name@", "@rev"}
	for _, c := range cases {
		c := c
		t.Run(fmt.Sprintf("ref=%q", c), func(t *testing.T) {
			if _, err := imp.Fetch(context.Background(), c); err == nil {
				t.Errorf("Fetch(%q): want error, got nil", c)
			}
		})
	}
}

func TestHFImporterMetadataNotFound(t *testing.T) {
	hub := newFakeHub(t, "sha", map[string]string{"a.jsonl": "x"}, func(h *fakeHub) {
		h.notFoundOnRepo = "owner/missing"
	})
	imp := importer.NewHF(importer.HFConfig{Endpoint: hub.URL})
	if _, err := imp.Fetch(context.Background(), "owner/missing"); err == nil {
		t.Errorf("Fetch missing repo: want error, got nil")
	}
}
