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

	"github.com/sirus20x6/adamomaton-core/octen"
	"github.com/sirus20x6/adamomaton-evolve/evolve/store"
)

// MemoryQueryInput drives a single retrieval against evo.insights +
// (optionally) deepresearcher's library API. The query string is what
// gets embedded; Tags / Domain narrow the SQL filter pre-similarity so
// HNSW only ranks within the relevant subset.
type MemoryQueryInput struct {
	Query     string   `json:"query"`
	Domain    string   `json:"domain,omitempty"`
	Tags      []string `json:"tags,omitempty"`
	TopK      int      `json:"top_k,omitempty"`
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
	Source  string  `json:"source"`
	Title   string  `json:"title"`
	Body    string  `json:"body"`
	Score   float64 `json:"score"`
}

// MemoryQueryOutput. When Octen is unreachable the activity falls
// back to recency-ordered insights (the most recent N matching
// domain/tags), and EmbedderUsed is set false so the workflow can
// reason about confidence in its prompt context.
type MemoryQueryOutput struct {
	Snippets      []MemorySnippet `json:"snippets"`
	EmbedderUsed  bool            `json:"embedder_used"`
	CorporaUsed   bool            `json:"corpora_used"`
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
			log.WithError(err).Warn("WriteInsight: embedder failed; storing NULL embedding")
		} else if len(vecs) == 1 && vecs[0] != nil {
			v := pgvector.NewVector(vecs[0])
			embedding = &v
			embedderUsed = true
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
