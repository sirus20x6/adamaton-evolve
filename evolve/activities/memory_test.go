package activities

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.temporal.io/sdk/testsuite"

	"github.com/sirus20x6/adamaton-core/octen"
	"github.com/sirus20x6/adamaton-evolve/evolve/metrics"
)

// failingEmbedder returns an octen.Client pointed at a server that always
// replies 500, so EmbedPassage returns an error. This fakes a reachable-but-
// broken embedder (e.g. vLLM up but the model crashed) to exercise the
// embed-failure signal — distinct from the disabled (empty-URL) client, which
// short-circuits without an HTTP call and is NOT counted as a failure.
func failingEmbedder(t *testing.T) *octen.Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	return octen.NewClient(srv.URL, "test-embed", quietLogger())
}

// runEmbedBacklog executes EmbedBacklog inside a Temporal activity test
// environment so activity.RecordHeartbeat (called per row) has a valid
// activity context. Returns the decoded output. The receiver carries the
// real store + embedder, so the DB/embedder work still happens for real.
func runEmbedBacklog(t *testing.T, a *MemoryActivities, in EmbedBacklogInput) *EmbedBacklogOutput {
	t.Helper()
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	env.RegisterActivity(a.EmbedBacklog)
	val, err := env.ExecuteActivity(a.EmbedBacklog, in)
	if err != nil {
		t.Fatalf("EmbedBacklog: %v", err)
	}
	var out EmbedBacklogOutput
	if err := val.Get(&out); err != nil {
		t.Fatalf("decode EmbedBacklog result: %v", err)
	}
	return &out
}

func TestWriteInsight_RequiresTitleAndBody(t *testing.T) {
	a := &MemoryActivities{Logger: quietLogger()}
	if _, err := a.WriteInsight(context.Background(), MemoryWriteInput{Title: "t"}); err == nil {
		t.Fatal("expected error for missing body")
	}
}

func TestWriteInsight_StoresNullEmbeddingWhenEmbedderDisabled(t *testing.T) {
	st := newTestStore(t)
	// Disabled embedder (empty base URL).
	a := &MemoryActivities{Store: st, Octen: octen.NewClient("", "m", quietLogger()), Logger: quietLogger()}

	out, err := a.WriteInsight(context.Background(), MemoryWriteInput{
		Domain: "kernel",
		Title:  "fuse the matmul",
		Body:   "fusing the two matmuls cut a kernel launch",
		Tags:   []string{"fusion"},
	})
	if err != nil {
		t.Fatalf("WriteInsight: %v", err)
	}
	if out.EmbedderUsed {
		t.Fatal("embedder should be reported unused when disabled")
	}
	var nullEmb bool
	err = st.Pool.QueryRow(context.Background(),
		`SELECT embedding IS NULL FROM evo.insights WHERE id=$1`, out.InsightID).Scan(&nullEmb)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if !nullEmb {
		t.Fatal("expected NULL embedding")
	}
}

func TestWriteInsight_EmbedsWithFakeEmbedder(t *testing.T) {
	st := newTestStore(t)
	a := &MemoryActivities{Store: st, Octen: fakeEmbedder(t, 1024), Logger: quietLogger()}

	out, err := a.WriteInsight(context.Background(), MemoryWriteInput{
		Domain: "kernel", Title: "tiling", Body: "tile the loop",
	})
	if err != nil {
		t.Fatalf("WriteInsight: %v", err)
	}
	if !out.EmbedderUsed {
		t.Fatal("expected embedder used with fake embedder")
	}
	var hasEmb bool
	if err := st.Pool.QueryRow(context.Background(),
		`SELECT embedding IS NOT NULL FROM evo.insights WHERE id=$1`, out.InsightID).Scan(&hasEmb); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if !hasEmb {
		t.Fatal("expected non-NULL embedding")
	}
}

func TestWriteInsight_EmbedFailureSignalsMetric(t *testing.T) {
	st := newTestStore(t)
	// Reachable-but-broken embedder: returns 500 so EmbedPassage errors.
	a := &MemoryActivities{Store: st, Octen: failingEmbedder(t), Logger: quietLogger()}
	ctx := context.Background()

	before := metrics.Snapshot()
	out, err := a.WriteInsight(ctx, MemoryWriteInput{
		Domain: "kernel", Title: "broken-embed", Body: "embedder is down",
	})
	if err != nil {
		t.Fatalf("WriteInsight should still land the row on embed failure: %v", err)
	}
	if out.EmbedderUsed {
		t.Fatal("embedder should be reported unused on failure")
	}
	after := metrics.Snapshot()
	if after["embed_fail_total"]-before["embed_fail_total"] != 1 {
		t.Fatalf("expected embed_fail_total +1, got delta %d",
			after["embed_fail_total"]-before["embed_fail_total"])
	}
	if after["embedder_up"] != 0 {
		t.Fatalf("expected embedder_up=0 after a failed embed, got %d", after["embedder_up"])
	}
	// Row still lands with a NULL embedding (degrade-safe behavior preserved).
	var nullEmb bool
	if err := st.Pool.QueryRow(ctx,
		`SELECT embedding IS NULL FROM evo.insights WHERE id=$1`, out.InsightID).Scan(&nullEmb); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if !nullEmb {
		t.Fatal("expected NULL embedding after embed failure")
	}
}

func TestWriteInsight_EmbedSuccessSignalsMetric(t *testing.T) {
	st := newTestStore(t)
	a := &MemoryActivities{Store: st, Octen: fakeEmbedder(t, 1024), Logger: quietLogger()}
	ctx := context.Background()

	before := metrics.Snapshot()
	if _, err := a.WriteInsight(ctx, MemoryWriteInput{
		Domain: "kernel", Title: "ok-embed", Body: "embedder healthy",
	}); err != nil {
		t.Fatalf("WriteInsight: %v", err)
	}
	after := metrics.Snapshot()
	if after["embed_ok_total"]-before["embed_ok_total"] != 1 {
		t.Fatalf("expected embed_ok_total +1, got delta %d",
			after["embed_ok_total"]-before["embed_ok_total"])
	}
	if after["embedder_up"] != 1 {
		t.Fatalf("expected embedder_up=1 after a successful embed, got %d", after["embedder_up"])
	}
}

func TestWriteInsight_DisabledEmbedderNotCountedAsFailure(t *testing.T) {
	st := newTestStore(t)
	// Empty base URL => disabled; this is a configured state, not an outage,
	// so it must NOT bump the failure counter.
	a := &MemoryActivities{Store: st, Octen: octen.NewClient("", "m", quietLogger()), Logger: quietLogger()}
	ctx := context.Background()

	before := metrics.Snapshot()
	if _, err := a.WriteInsight(ctx, MemoryWriteInput{
		Domain: "kernel", Title: "disabled", Body: "no embedder configured",
	}); err != nil {
		t.Fatalf("WriteInsight: %v", err)
	}
	after := metrics.Snapshot()
	if d := after["embed_fail_total"] - before["embed_fail_total"]; d != 0 {
		t.Fatalf("disabled embedder must not count as a failure, got embed_fail delta %d", d)
	}
}

func TestEmbedBacklog_EmbedFailureSignalsMetric(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	// Land a NULL-embedding row with the embedder disabled...
	disabled := &MemoryActivities{Store: st, Octen: octen.NewClient("", "m", quietLogger()), Logger: quietLogger()}
	if _, err := disabled.WriteInsight(ctx, MemoryWriteInput{Domain: "kernel", Title: "x", Body: "xb"}); err != nil {
		t.Fatal(err)
	}
	// ...then try to drain it with a reachable-but-broken embedder.
	a := &MemoryActivities{Store: st, Octen: failingEmbedder(t), Logger: quietLogger()}
	before := metrics.Snapshot()
	out := runEmbedBacklog(t, a, EmbedBacklogInput{Batch: 10})
	if out.Embedded != 0 {
		t.Fatalf("expected 0 embedded on a broken embedder, got %d", out.Embedded)
	}
	after := metrics.Snapshot()
	if after["embed_fail_total"]-before["embed_fail_total"] < 1 {
		t.Fatalf("expected embed_fail_total to rise on a broken embedder, delta %d",
			after["embed_fail_total"]-before["embed_fail_total"])
	}
}

func TestQueryInsights_RecencyFallbackWhenEmbedderDisabled(t *testing.T) {
	st := newTestStore(t)
	a := &MemoryActivities{Store: st, Octen: octen.NewClient("", "m", quietLogger()), Logger: quietLogger()}
	ctx := context.Background()

	for _, title := range []string{"first", "second"} {
		if _, err := a.WriteInsight(ctx, MemoryWriteInput{Domain: "kernel", Title: title, Body: "b-" + title}); err != nil {
			t.Fatalf("seed insight %s: %v", title, err)
		}
	}

	out, err := a.QueryInsights(ctx, MemoryQueryInput{Domain: "kernel", TopK: 5})
	if err != nil {
		t.Fatalf("QueryInsights: %v", err)
	}
	if out.EmbedderUsed {
		t.Fatal("embedder should be unused in fallback")
	}
	if len(out.Snippets) != 2 {
		t.Fatalf("expected 2 snippets, got %d", len(out.Snippets))
	}
	// Recency order: most recent ("second") first.
	if out.Snippets[0].Title != "second" {
		t.Fatalf("expected recency order, got first=%q", out.Snippets[0].Title)
	}
}

func TestQueryInsights_DomainFilter(t *testing.T) {
	st := newTestStore(t)
	a := &MemoryActivities{Store: st, Octen: octen.NewClient("", "m", quietLogger()), Logger: quietLogger()}
	ctx := context.Background()
	if _, err := a.WriteInsight(ctx, MemoryWriteInput{Domain: "kernel", Title: "k", Body: "kb"}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.WriteInsight(ctx, MemoryWriteInput{Domain: "llvm", Title: "l", Body: "lb"}); err != nil {
		t.Fatal(err)
	}
	out, err := a.QueryInsights(ctx, MemoryQueryInput{Domain: "llvm", TopK: 5})
	if err != nil {
		t.Fatalf("QueryInsights: %v", err)
	}
	if len(out.Snippets) != 1 || out.Snippets[0].Title != "l" {
		t.Fatalf("expected only llvm insight, got %+v", out.Snippets)
	}
}

func TestQueryInsights_RankedPathWithFakeEmbedder(t *testing.T) {
	st := newTestStore(t)
	a := &MemoryActivities{Store: st, Octen: fakeEmbedder(t, 1024), Logger: quietLogger()}
	ctx := context.Background()
	if _, err := a.WriteInsight(ctx, MemoryWriteInput{Domain: "kernel", Title: "ranked", Body: "body"}); err != nil {
		t.Fatal(err)
	}
	out, err := a.QueryInsights(ctx, MemoryQueryInput{Query: "how to optimise", Domain: "kernel", TopK: 5})
	if err != nil {
		t.Fatalf("QueryInsights ranked: %v", err)
	}
	if !out.EmbedderUsed {
		t.Fatal("expected embedder used in ranked path")
	}
	if len(out.Snippets) != 1 {
		t.Fatalf("expected 1 ranked snippet, got %d", len(out.Snippets))
	}
}

func TestQueryInsights_DeepResearchFanout(t *testing.T) {
	st := newTestStore(t)
	// DR server returns one corpus hit.
	dr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"results":[{"title":"paper","body":"corpus body","score":0.9}]}`))
	}))
	defer dr.Close()

	a := &MemoryActivities{
		Store:     st,
		Octen:     fakeEmbedder(t, 1024),
		DRBaseURL: dr.URL,
		Logger:    quietLogger(),
	}
	ctx := context.Background()
	if _, err := a.WriteInsight(ctx, MemoryWriteInput{Domain: "kernel", Title: "i", Body: "ib"}); err != nil {
		t.Fatal(err)
	}
	out, err := a.QueryInsights(ctx, MemoryQueryInput{
		Query:                  "q",
		Domain:                 "kernel",
		TopK:                   5,
		DeepResearchCollection: "papers",
	})
	if err != nil {
		t.Fatalf("QueryInsights: %v", err)
	}
	if !out.CorporaUsed {
		t.Fatal("expected corpora used")
	}
	var sawCorpus bool
	for _, s := range out.Snippets {
		if s.Source == "corpus" && s.Title == "paper" {
			sawCorpus = true
		}
	}
	if !sawCorpus {
		t.Fatalf("expected a corpus snippet, got %+v", out.Snippets)
	}
}

func TestEmbedBacklog_NoopWhenEmbedderDisabled(t *testing.T) {
	st := newTestStore(t)
	a := &MemoryActivities{Store: st, Octen: octen.NewClient("", "m", quietLogger()), Logger: quietLogger()}
	ctx := context.Background()
	// Seed a NULL-embedding insight directly.
	if _, err := a.WriteInsight(ctx, MemoryWriteInput{Domain: "kernel", Title: "n", Body: "nb"}); err != nil {
		t.Fatal(err)
	}
	out := runEmbedBacklog(t, a, EmbedBacklogInput{Batch: 10})
	if out.EmbedderUsed {
		t.Fatal("expected embedder unused")
	}
	if out.Embedded != 0 || out.Remaining < 1 {
		t.Fatalf("expected 0 embedded and >=1 remaining, got %+v", out)
	}
}

func TestEmbedBacklog_FillsNullEmbeddings(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	// Write with the embedder disabled so rows land NULL...
	disabled := &MemoryActivities{Store: st, Octen: octen.NewClient("", "m", quietLogger()), Logger: quietLogger()}
	for _, ttl := range []string{"a", "b"} {
		if _, err := disabled.WriteInsight(ctx, MemoryWriteInput{Domain: "kernel", Title: ttl, Body: "body"}); err != nil {
			t.Fatal(err)
		}
	}
	// ...then drain with a fake embedder.
	a := &MemoryActivities{Store: st, Octen: fakeEmbedder(t, 1024), Logger: quietLogger()}
	out := runEmbedBacklog(t, a, EmbedBacklogInput{Batch: 10})
	if !out.EmbedderUsed {
		t.Fatal("expected embedder used")
	}
	if out.Embedded != 2 || out.Remaining != 0 {
		t.Fatalf("expected 2 embedded / 0 remaining, got %+v", out)
	}
}
