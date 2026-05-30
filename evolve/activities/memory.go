package activities

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pgvector/pgvector-go"
	"github.com/sirupsen/logrus"
	"go.temporal.io/sdk/activity"

	"github.com/sirus20x6/adamaton-core/octen"
	"github.com/sirus20x6/adamaton-evolve/evolve/metrics"
	"github.com/sirus20x6/adamaton-evolve/evolve/store"
)

// MemoryQueryInput drives a single retrieval against evo.insights +
// (optionally) deepresearcher's library API. The query string is what
// gets embedded; Tags / Domain narrow the SQL filter pre-similarity so
// HNSW only ranks within the relevant subset.
type MemoryQueryInput struct {
	Query  string   `json:"query"`
	Domain string   `json:"domain,omitempty"`
	Tags   []string `json:"tags,omitempty"`
	TopK   int      `json:"top_k,omitempty"`
	// DeepResearchCollection (optional) — if set + DRClient configured
	// at the worker, an HTTP call to deepresearcher's
	// POST /library/api/<collection>/search is fanned out in parallel
	// and merged with the pgvector results.
	DeepResearchCollection string `json:"deepresearch_collection,omitempty"`
}

// MemorySnippet is the per-hit return shape; callers concatenate
// these into the memory.md staged for the mutator. Source tells the
// caller whether the snippet came from evo.insights ("insight") or
// deepresearcher ("corpus") so they can format / weight differently.
type MemorySnippet struct {
	Source string  `json:"source"`
	Title  string  `json:"title"`
	Body   string  `json:"body"`
	Score  float64 `json:"score"`
}

// MemoryQueryOutput. When Octen is unreachable the activity falls
// back to recency-ordered insights (the most recent N matching
// domain/tags), and EmbedderUsed is set false so the workflow can
// reason about confidence in its prompt context.
type MemoryQueryOutput struct {
	Snippets     []MemorySnippet `json:"snippets"`
	EmbedderUsed bool            `json:"embedder_used"`
	CorporaUsed  bool            `json:"corpora_used"`
}

// MemoryWriteInput. Threshold + ParentSpeedup are the gate the
// workflow uses to decide whether to record an insight at all —
// keeping the gate inside the activity means the workflow body
// doesn't need extra conditionals and the cutoff is auditable from
// activity inputs.
type MemoryWriteInput struct {
	Domain          string   `json:"domain"`
	Title           string   `json:"title"`
	Body            string   `json:"body"`
	Tags            []string `json:"tags,omitempty"`
	SourceProgramID *int64   `json:"source_program_id,omitempty"`
}

type MemoryWriteOutput struct {
	InsightID    int64 `json:"insight_id"`
	EmbedderUsed bool  `json:"embedder_used"`
}

// EmbedBacklogInput drives one backfill batch over insights left with
// embedding=NULL — rows written through the dashboard API (which never
// embeds) or written by WriteInsight while the embedder was down. Batch
// caps how many NULL rows a single activity invocation processes.
type EmbedBacklogInput struct {
	Batch int `json:"batch,omitempty"`
}

// EmbedBacklogOutput. Embedded is how many rows this batch filled;
// Remaining is the count of still-NULL rows after the batch (so the
// workflow knows whether to loop). EmbedderUsed is false when the
// embedder is disabled or unreachable — the signal to stop and wait
// for the next scheduled tick rather than spin.
type EmbedBacklogOutput struct {
	Embedded     int  `json:"embedded"`
	Remaining    int  `json:"remaining"`
	EmbedderUsed bool `json:"embedder_used"`
}

const (
	// defaultEmbedBacklogBatch is the per-invocation row cap used when the
	// caller passes Batch<=0.
	defaultEmbedBacklogBatch = 64
	// maxEmbedBacklogBatch is the hard upper bound on how many NULL rows a
	// single EmbedBacklog invocation will pull into memory. Without this an
	// operator (or a buggy schedule) could pass Batch=10_000_000 against a
	// >1M-NULL backlog and OOM the worker marshalling every passage at once.
	// The workflow loops until the backlog drains, so clamping here only
	// changes how many ticks it takes, never the end state.
	maxEmbedBacklogBatch = 512
	// embedChunkSize caps how many passages go to octen in one EmbedPassage
	// call. octen warns past ~32 passages (the sidecar batches internally),
	// so we keep each send small regardless of the fetch batch size.
	embedChunkSize = 32
)

// MemoryActivities wires together the three retrieval/write paths:
// pgvector queries against evo.insights, optional deepresearcher
// HTTP calls, and the Octen embedder. All three are independently
// optional — the activity degrades gracefully when any is missing,
// logging what it skipped so the workflow operator can diagnose
// later.
type MemoryActivities struct {
	Store *store.Store
	// Octen is the embedder. octen.NewClient("", ...) returns a
	// disabled client; in that mode QueryInsights falls back to
	// recency ordering and WriteInsight stores NULL embeddings.
	Octen *octen.Client
	// DRBaseURL is the deepresearcher library base, e.g.
	// "http://localhost:5000". Empty disables the corpora fan-out.
	DRBaseURL string
	DRTimeout time.Duration
	Logger    *logrus.Logger
}

// QueryInsights retrieves the top-K most relevant prior insights for
// the given query. With an embedder available it ranks via cosine
// distance over the HNSW partial index; without one it returns
// recency-ordered matches scoped by domain + (optional) tag
// overlap. When a DR collection is named and DRBaseURL is set the
// corpora fan-out happens in parallel and is merged into the result.
func (a *MemoryActivities) QueryInsights(ctx context.Context, in MemoryQueryInput) (*MemoryQueryOutput, error) {
	log := a.Logger
	if log == nil {
		log = logrus.New()
	}
	topK := in.TopK
	if topK <= 0 {
		topK = 5
	}

	var embedding []float32
	embedderUsed := false
	if a.Octen != nil && a.Octen.Enabled() && in.Query != "" {
		v, err := a.Octen.EmbedQuery(ctx, in.Query)
		if err != nil {
			log.WithError(err).Warn("MemoryActivity: embedder failed; falling back to recency")
		} else if v != nil {
			embedding = v
			embedderUsed = true
		}
	}

	// Coerce nil Tags → empty slice. pgx encodes a nil []string as
	// SQL NULL, which makes cardinality(NULL) = 0 evaluate to NULL,
	// not TRUE — so the recency fallback WHERE clause matches zero
	// rows. Empty array gives the expected "no tag filter" semantics.
	tags := in.Tags
	if tags == nil {
		tags = []string{}
	}

	var snippets []MemorySnippet

	// pgvector ranked path
	if embedderUsed {
		vec := pgvector.NewVector(embedding)
		const q = `
			SELECT title, body, 1.0 - (embedding <=> $1) AS score
			FROM evo.insights
			WHERE embedding IS NOT NULL
			  AND ($2 = '' OR domain = $2)
			  AND (cardinality($3::text[]) = 0 OR tags && $3)
			ORDER BY embedding <=> $1
			LIMIT $4
		`
		rows, err := a.Store.Pool.Query(ctx, q, vec, in.Domain, tags, topK)
		if err != nil {
			return nil, fmt.Errorf("QueryInsights: pgvector query: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var s MemorySnippet
			s.Source = "insight"
			if err := rows.Scan(&s.Title, &s.Body, &s.Score); err != nil {
				return nil, fmt.Errorf("QueryInsights: scan: %w", err)
			}
			snippets = append(snippets, s)
		}
		// rows.Err() surfaces deferred network errors / driver errors
		// that don't get reported until the cursor is fully drained.
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("QueryInsights: iterate rows: %w", err)
		}
	} else {
		// Recency fallback. Used when embedder is disabled or when
		// the query is empty; still useful for "show me the most
		// recent insights for this domain" prompts.
		const q = `
			SELECT title, body
			FROM evo.insights
			WHERE ($1 = '' OR domain = $1)
			  AND (cardinality($2::text[]) = 0 OR tags && $2)
			ORDER BY created_at DESC
			LIMIT $3
		`
		rows, err := a.Store.Pool.Query(ctx, q, in.Domain, tags, topK)
		if err != nil {
			return nil, fmt.Errorf("QueryInsights: recency fallback: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var s MemorySnippet
			s.Source = "insight"
			s.Score = 0
			if err := rows.Scan(&s.Title, &s.Body); err != nil {
				return nil, fmt.Errorf("QueryInsights: scan fallback: %w", err)
			}
			snippets = append(snippets, s)
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("QueryInsights: iterate fallback rows: %w", err)
		}
	}

	// Optional deepresearcher fan-out
	corporaUsed := false
	if in.DeepResearchCollection != "" && a.DRBaseURL != "" && in.Query != "" {
		drHits, err := a.queryDeepResearch(ctx, in.DeepResearchCollection, in.Query, topK)
		if err != nil {
			log.WithError(err).Warn("MemoryActivity: deepresearcher call failed; continuing with insights only")
		} else {
			snippets = append(snippets, drHits...)
			corporaUsed = true
		}
	}

	return &MemoryQueryOutput{
		Snippets:     snippets,
		EmbedderUsed: embedderUsed,
		CorporaUsed:  corporaUsed,
	}, nil
}

// WriteInsight persists a transformation summary. Caller (the
// workflow) is responsible for the gating decision — this activity
// just lands the row + embedding. If the embedder isn't reachable
// the row still lands with embedding=NULL; the HNSW partial index
// silently ignores it until a backfill pass adds embeddings.
func (a *MemoryActivities) WriteInsight(ctx context.Context, in MemoryWriteInput) (*MemoryWriteOutput, error) {
	if in.Title == "" || in.Body == "" {
		return nil, errors.New("WriteInsight: title and body required")
	}
	log := a.Logger
	if log == nil {
		log = logrus.New()
	}

	var embedding *pgvector.Vector
	embedderUsed := false
	if a.Octen != nil && a.Octen.Enabled() {
		// Embed the body (the "what we learned" text) so retrieval
		// can find this insight via semantic similarity. Title is
		// short and structural — embedding the body gives a denser
		// signal for cosine matching.
		text := in.Body
		if in.Title != "" {
			text = in.Title + "\n\n" + in.Body
		}
		vecs, err := a.Octen.EmbedPassage(ctx, []string{text})
		if err != nil {
			// Embedder reachable-and-enabled but errored: a real failure,
			// not the configured-off case. Count it so a systematic outage
			// shows up as a rising embed_fail_total rate / embedder_up=0.
			metrics.EmbedFail()
			log.WithError(err).Warn("WriteInsight: embedder failed; storing NULL embedding")
		} else if len(vecs) == 1 && vecs[0] != nil {
			v := pgvector.NewVector(vecs[0])
			embedding = &v
			embedderUsed = true
			metrics.EmbedOK()
		} else {
			// Enabled embedder returned success but no usable vector for the
			// row (nil/empty/short response). Used to land a NULL embedding
			// silently; now it's a counted failure.
			metrics.EmbedFail()
			log.Warn("WriteInsight: embedder returned empty vector; storing NULL embedding")
		}
	}

	const q = `
		INSERT INTO evo.insights
			(domain, title, body, tags, embedding, source_program_id)
		VALUES
			($1, $2, $3, $4, $5, $6)
		RETURNING id
	`
	tags := in.Tags
	if tags == nil {
		tags = []string{}
	}
	var id int64
	err := a.Store.Pool.QueryRow(ctx, q,
		in.Domain, in.Title, in.Body, tags, embedding, in.SourceProgramID,
	).Scan(&id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, errors.New("WriteInsight: insert returned no row")
		}
		return nil, fmt.Errorf("WriteInsight: insert: %w", err)
	}

	log.WithFields(logrus.Fields{
		"insight_id":    id,
		"embedder_used": embedderUsed,
		"domain":        in.Domain,
	}).Info("insight persisted")
	return &MemoryWriteOutput{InsightID: id, EmbedderUsed: embedderUsed}, nil
}

// EmbedBacklog fills embeddings for up to Batch insights left with
// embedding=NULL, mirroring WriteInsight's embed convention (title +
// "\n\n" + body) so backfilled vectors match freshly-written ones. It
// is the scheduled counterpart to the inline embed in WriteInsight: a
// Temporal schedule fires EmbedBacklogWorkflow periodically, which
// calls this until the backlog drains.
//
// Degrades safely: when the embedder is disabled or unreachable it
// returns EmbedderUsed=false (and the current NULL count as Remaining)
// without touching any rows, so it's a no-op while vLLM is down for
// training and self-drains once vLLM returns. An UPDATE is guarded by
// "AND embedding IS NULL" so a row WriteInsight filled concurrently is
// never overwritten.
func (a *MemoryActivities) EmbedBacklog(ctx context.Context, in EmbedBacklogInput) (*EmbedBacklogOutput, error) {
	log := a.Logger
	if log == nil {
		log = logrus.New()
	}
	batch := in.Batch
	if batch <= 0 {
		batch = defaultEmbedBacklogBatch
	}
	if batch > maxEmbedBacklogBatch {
		// Clamp so a large/unvalidated batch can't OOM the worker by
		// materialising every passage up front. The backlog still drains
		// across successive scheduled ticks.
		log.WithFields(logrus.Fields{
			"requested": batch,
			"clamped":   maxEmbedBacklogBatch,
		}).Warn("EmbedBacklog: batch clamped to upper bound")
		batch = maxEmbedBacklogBatch
	}

	// Embedder unavailable → no-op, but still report the backlog size
	// so the operator can see it on the dashboard / in workflow logs.
	if a.Octen == nil || !a.Octen.Enabled() {
		remaining, err := a.countNullEmbeddings(ctx)
		if err != nil {
			return nil, err
		}
		log.WithField("remaining", remaining).Info("EmbedBacklog: embedder disabled; skipping")
		return &EmbedBacklogOutput{Embedded: 0, Remaining: remaining, EmbedderUsed: false}, nil
	}

	const sel = `
		SELECT id, title, body
		FROM evo.insights
		WHERE embedding IS NULL
		ORDER BY created_at
		LIMIT $1
	`
	rows, err := a.Store.Pool.Query(ctx, sel, batch)
	if err != nil {
		return nil, fmt.Errorf("EmbedBacklog: select: %w", err)
	}
	type item struct {
		id   int64
		text string
	}
	var items []item
	for rows.Next() {
		var id int64
		var title, body string
		if err := rows.Scan(&id, &title, &body); err != nil {
			rows.Close()
			return nil, fmt.Errorf("EmbedBacklog: scan: %w", err)
		}
		text := body
		if title != "" {
			text = title + "\n\n" + body
		}
		items = append(items, item{id: id, text: text})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("EmbedBacklog: iterate: %w", err)
	}

	embedded := 0
	// Send to octen in chunks of at most embedChunkSize passages so a single
	// HTTP request never carries the whole batch (octen warns past ~32). Each
	// chunk's text is the only thing held for that send; the per-row UPDATE +
	// metrics + mid-batch-failure semantics are preserved exactly.
	for start := 0; start < len(items); start += embedChunkSize {
		end := start + embedChunkSize
		if end > len(items) {
			end = len(items)
		}
		chunk := items[start:end]

		texts := make([]string, len(chunk))
		for i, it := range chunk {
			activity.RecordHeartbeat(ctx, it.id)
			texts[i] = it.text
		}

		vecs, err := a.Octen.EmbedPassage(ctx, texts)
		if err != nil {
			// Embedder went unreachable mid-batch (e.g. vLLM down).
			// Stop now and signal the workflow to wait for the next
			// scheduled tick rather than spin against a dead endpoint.
			// Count the failure so a systematic outage is visible as a
			// rising embed_fail_total / embedder_up=0.
			metrics.EmbedFail()
			log.WithError(err).WithField("embedded", embedded).
				Warn("EmbedBacklog: embedder unreachable; stopping batch")
			remaining, cerr := a.countNullEmbeddings(ctx)
			if cerr != nil {
				return nil, cerr
			}
			return &EmbedBacklogOutput{Embedded: embedded, Remaining: remaining, EmbedderUsed: false}, nil
		}
		if len(vecs) != len(chunk) {
			// Defensive: octen.EmbedPassage already errors on a count
			// mismatch, but guard anyway so a short response can't index
			// out of range below.
			metrics.EmbedFail()
			log.WithFields(logrus.Fields{
				"want": len(chunk),
				"got":  len(vecs),
			}).Warn("EmbedBacklog: embedding count mismatch; stopping batch")
			remaining, cerr := a.countNullEmbeddings(ctx)
			if cerr != nil {
				return nil, cerr
			}
			return &EmbedBacklogOutput{Embedded: embedded, Remaining: remaining, EmbedderUsed: false}, nil
		}

		for i, it := range chunk {
			if vecs[i] == nil {
				// Enabled embedder returned success but no usable vector for
				// this row; used to be a silent skip. Count it and keep going —
				// one bad row shouldn't abort the batch, but a flood of them
				// (embedder degraded) is now visible.
				metrics.EmbedFail()
				log.WithField("insight_id", it.id).Warn("EmbedBacklog: empty embedding; skipping row")
				continue
			}
			vec := pgvector.NewVector(vecs[i])
			const upd = `UPDATE evo.insights SET embedding = $1 WHERE id = $2 AND embedding IS NULL`
			if _, err := a.Store.Pool.Exec(ctx, upd, vec, it.id); err != nil {
				return nil, fmt.Errorf("EmbedBacklog: update id=%d: %w", it.id, err)
			}
			metrics.EmbedOK()
			embedded++
		}
	}

	remaining, err := a.countNullEmbeddings(ctx)
	if err != nil {
		return nil, err
	}
	log.WithFields(logrus.Fields{
		"embedded":  embedded,
		"remaining": remaining,
	}).Info("EmbedBacklog: batch complete")
	return &EmbedBacklogOutput{Embedded: embedded, Remaining: remaining, EmbedderUsed: true}, nil
}

// countNullEmbeddings returns how many insights still lack an embedding.
func (a *MemoryActivities) countNullEmbeddings(ctx context.Context) (int, error) {
	var n int
	err := a.Store.Pool.QueryRow(ctx,
		`SELECT count(*) FROM evo.insights WHERE embedding IS NULL`).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("EmbedBacklog: count null embeddings: %w", err)
	}
	return n, nil
}

// queryDeepResearch posts to /library/api/<collection>/search and
// parses the response into MemorySnippets tagged source="corpus".
// The endpoint is documented in deepresearcher's
// research_library/search/routes/search_routes.py. Response format
// is intentionally treated as JSON-shaped-blobs rather than strictly
// typed because DR's response shape has changed between releases.
func (a *MemoryActivities) queryDeepResearch(ctx context.Context, collection, query string, topK int) ([]MemorySnippet, error) {
	timeout := a.DRTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	subCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	url := fmt.Sprintf("%s/library/api/%s/search", strings.TrimRight(a.DRBaseURL, "/"), collection)
	body, err := json.Marshal(map[string]interface{}{
		"query": query,
		"limit": topK,
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(subCtx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: timeout}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("deepresearcher returned %s", resp.Status)
	}

	// Parse a tolerant shape: {results: [{title, body, score}, ...]}.
	// Fall back to top-level array if "results" key absent.
	var parsed struct {
		Results []struct {
			Title string  `json:"title"`
			Body  string  `json:"body"`
			Text  string  `json:"text"`
			Score float64 `json:"score"`
		} `json:"results"`
	}
	dec := json.NewDecoder(resp.Body)
	if err := dec.Decode(&parsed); err != nil {
		return nil, fmt.Errorf("decode DR response: %w", err)
	}
	out := make([]MemorySnippet, 0, len(parsed.Results))
	for _, r := range parsed.Results {
		body := r.Body
		if body == "" {
			body = r.Text
		}
		out = append(out, MemorySnippet{
			Source: "corpus",
			Title:  r.Title,
			Body:   body,
			Score:  r.Score,
		})
	}
	return out, nil
}
