package activities

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamaton-core/octen"
	"github.com/sirus20x6/adamaton-core/pgutil"
	"github.com/sirus20x6/adamaton-evolve/evolve/store"
)

// quietLogger returns a logrus logger that discards output so tests stay
// clean. The activities accept a *logrus.Logger directly (no interface),
// so this is the logging-boundary "fake".
func quietLogger() *logrus.Logger {
	l := logrus.New()
	l.SetOutput(io_Discard{})
	return l
}

type io_Discard struct{}

func (io_Discard) Write(p []byte) (int, error) { return len(p), nil }

// dockerAvailable reports whether a Docker daemon is reachable so DB-backed
// tests can skip (rather than hard-fail via pgutil's t.Fatalf) on hosts
// without Docker. Probes the unix socket / DOCKER_HOST cheaply.
func dockerAvailable() bool {
	host := os.Getenv("DOCKER_HOST")
	if host == "" {
		if _, err := os.Stat("/var/run/docker.sock"); err == nil {
			return true
		}
		return false
	}
	// tcp://host:port form — try a short dial.
	u := host
	for _, pfx := range []string{"tcp://", "unix://"} {
		if len(u) > len(pfx) && u[:len(pfx)] == pfx {
			u = u[len(pfx):]
			break
		}
	}
	conn, err := net.DialTimeout("tcp", u, 2*time.Second)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// newTestStore spins up an ephemeral evo-schema store (paradedb container
// via pgutil) with all migrations applied + pgvector registered. Skips the
// test when Docker isn't available. The store's pool is closed on cleanup.
func newTestStore(t *testing.T) *store.Store {
	t.Helper()
	if !dockerAvailable() {
		t.Skip("docker not available; skipping DB-backed activity test")
	}
	dsn := pgutil.TestDSN(t)
	st, err := store.Open(context.Background(), dsn, quietLogger())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(st.Close)
	return st
}

// seedRun inserts a task + run so program inserts satisfy the run_id FK.
// Returns the run id.
func seedRun(t *testing.T, st *store.Store) string {
	t.Helper()
	ctx := context.Background()
	const taskID = "task-test"
	_, err := st.Pool.Exec(ctx, `
		INSERT INTO evo.tasks (id, domain, name, seed_program)
		VALUES ($1, 'kernel', 'test-task', '// seed')
		ON CONFLICT (id) DO NOTHING`, taskID)
	if err != nil {
		t.Fatalf("seed task: %v", err)
	}
	runID := "run-" + t.Name()
	_, err = st.Pool.Exec(ctx, `
		INSERT INTO evo.runs (id, task_id) VALUES ($1, $2)
		ON CONFLICT (id) DO NOTHING`, runID, taskID)
	if err != nil {
		t.Fatalf("seed run: %v", err)
	}
	return runID
}

// fakeEmbedder returns an octen.Client pointed at an httptest server that
// echoes a fixed-dimension embedding for every input. This fakes the
// embedder boundary without a live Octen sidecar. dim must be 1024 to match
// the evo.insights vector(1024) column. The server is torn down on cleanup.
func fakeEmbedder(t *testing.T, dim int) *octen.Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Mirror the /v1/embeddings response shape octen.embed expects:
		// {"data":[{"embedding":[...],"index":i}, ...]}. octen validates that
		// the response item count matches the request input count, so we read
		// the request's `input` array and echo one vector per input — this
		// keeps the fake correct for batched EmbedPassage calls (e.g. the
		// chunked EmbedBacklog path), not just single-passage requests.
		n := requestInputCount(r)
		if n == 0 {
			n = 1
		}
		w.Header().Set("Content-Type", "application/json")
		writeEmbedResp(w, dim, n)
	}))
	t.Cleanup(srv.Close)
	return octen.NewClient(srv.URL, "test-embed", quietLogger())
}

// requestInputCount decodes the octen /v1/embeddings request body and returns
// how many inputs it carries. octen sends {"model","input":[...],"input_type"}.
func requestInputCount(r *http.Request) int {
	var req struct {
		Input []string `json:"input"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		return 0
	}
	return len(req.Input)
}

// writeFakeOpenCode writes a small executable shell script that emulates
// opencode's `run --model M --format json PROMPT` contract by emitting a
// single JSONL "tool_use"/"write" event whose content is the candidate
// source. Returns the script path. This fakes the LLM/opencode boundary so
// Mutate can be exercised end-to-end without a real model.
func writeFakeOpenCode(t *testing.T, candidateSource string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("fake opencode shell script is POSIX-only")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "fake-opencode")
	// The script ignores its args and prints one opencode-style event.
	// jq-free: we hand-roll the JSON with the candidate inlined. Single
	// quotes in the candidate would break this, so tests keep candidates
	// quote-free.
	script := "#!/bin/sh\n" +
		"printf '%s\\n' '{\"type\":\"tool_use\",\"part\":{\"type\":\"tool_use\",\"tool\":\"write\",\"path\":\"candidate.py\",\"content\":\"" +
		jsonEscape(candidateSource) + "\"}}'\n"
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake opencode: %v", err)
	}
	return path
}

// writeExecutable writes body to path with 0755 perms (a test helper for
// minting fake subprocess binaries). Skips on Windows where #! isn't honoured.
func writeExecutable(t *testing.T, path, body string) error {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("executable-script test is POSIX-only")
	}
	return os.WriteFile(path, []byte(body), 0o755)
}

// writeEmbedResp encodes the octen /v1/embeddings response body with n
// fixed-value dim-length vectors (one per request input).
func writeEmbedResp(w http.ResponseWriter, dim, n int) {
	type item struct {
		Embedding []float32 `json:"embedding"`
		Index     int       `json:"index"`
	}
	type resp struct {
		Data []item `json:"data"`
	}
	out := resp{Data: make([]item, n)}
	for i := 0; i < n; i++ {
		vec := make([]float32, dim)
		for j := range vec {
			vec[j] = 0.01
		}
		out.Data[i] = item{Embedding: vec, Index: i}
	}
	_ = json.NewEncoder(w).Encode(out)
}

// jsonEscape escapes a string for safe inlining inside a double-quoted JSON
// string literal (used by the fake opencode script's printf). Only the
// characters the candidates in these tests can contain are handled.
func jsonEscape(s string) string {
	r := strings.NewReplacer(
		`\`, `\\`,
		`"`, `\"`,
		"\n", `\n`,
		"\t", `\t`,
	)
	return r.Replace(s)
}
