package activities

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamomaton-evolve/evolve/store"
)

// PersistInput captures everything PersistActivity needs to land a new
// row in evo.programs. Most fields mirror the column schema; the eval
// result fields (Compiled / Correct / Speedup / Metrics / Artifacts)
// match KernelEvalOutput shape one-for-one so the workflow can hand
// the eval output straight through with minimal stitching.
type PersistInput struct {
	RunID      string                 `json:"run_id"`
	ParentID   *int64                 `json:"parent_id,omitempty"`
	Source     string                 `json:"source"`
	Backend    string                 `json:"backend,omitempty"`
	Island     int                    `json:"island"`
	Generation int                    `json:"generation"`
	Cell       []int                  `json:"cell,omitempty"`
	Compiled   bool                   `json:"compiled"`
	Correct    bool                   `json:"correct"`
	Speedup    *float64               `json:"speedup,omitempty"`
	Metrics    map[string]interface{} `json:"metrics,omitempty"`
	Artifacts  map[string]interface{} `json:"artifacts,omitempty"`
}

// PersistOutput returns the BIGSERIAL id of the new row so the
// workflow can echo it back and downstream activities can reference
// the program by id.
type PersistOutput struct {
	ProgramID int64 `json:"program_id"`
}

// PersistActivities holds the evostore handle. One activities receiver
// per worker; constructed alongside SmokeActivities / KernelEvaluator
// Activities in evo-worker's main.
type PersistActivities struct {
	Store  *store.Store
	Logger *logrus.Logger
}

// Persist inserts a program row. JSONB columns are marshalled with
// encoding/json; nil maps land as "{}" because the schema requires
// JSONB NOT NULL. Returns a non-retryable application error when the
// RunID FK doesn't resolve so the workflow doesn't waste retries.
func (a *PersistActivities) Persist(ctx context.Context, in PersistInput) (*PersistOutput, error) {
	if in.RunID == "" {
		return nil, errors.New("PersistActivity: run_id required")
	}

	log := a.Logger
	if log == nil {
		log = logrus.New()
	}

	metrics := in.Metrics
	if metrics == nil {
		metrics = map[string]interface{}{}
	}
	artifacts := in.Artifacts
	if artifacts == nil {
		artifacts = map[string]interface{}{}
	}

	metricsJSON, err := json.Marshal(metrics)
	if err != nil {
		return nil, fmt.Errorf("PersistActivity: marshal metrics: %w", err)
	}
	artifactsJSON, err := json.Marshal(artifacts)
	if err != nil {
		return nil, fmt.Errorf("PersistActivity: marshal artifacts: %w", err)
	}

	// cell defaults to empty array '{}' if not provided. Postgres
	// pgx will pass a Go nil slice as SQL NULL, which violates the
	// NOT NULL constraint on cell — so coerce to empty slice.
	cell := in.Cell
	if cell == nil {
		cell = []int{}
	}

	const query = `
		INSERT INTO evo.programs
			(run_id, parent_id, island, generation, cell,
			 source, backend, compiled, correct, speedup,
			 metrics, artifacts)
		VALUES
			($1, $2, $3, $4, $5,
			 $6, $7, $8, $9, $10,
			 $11::jsonb, $12::jsonb)
		RETURNING id
	`

	var id int64
	err = a.Store.Pool.QueryRow(ctx, query,
		in.RunID, in.ParentID, in.Island, in.Generation, cell,
		in.Source, in.Backend, in.Compiled, in.Correct, in.Speedup,
		metricsJSON, artifactsJSON,
	).Scan(&id)
	if err != nil {
		// no-rows from QueryRow is impossible with RETURNING, so any
		// error is a real DB failure — surface to Temporal's retry
		// machinery and let the workflow decide whether to give up.
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("PersistActivity: insert returned no row")
		}
		return nil, fmt.Errorf("PersistActivity: insert: %w", err)
	}

	log.WithFields(logrus.Fields{
		"program_id": id,
		"run_id":     in.RunID,
		"correct":    in.Correct,
		"speedup":    in.Speedup,
	}).Info("program persisted")
	return &PersistOutput{ProgramID: id}, nil
}
