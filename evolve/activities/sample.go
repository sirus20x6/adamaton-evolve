package activities

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamomaton-evolve/evolve/store"
)

// SampleParentInput identifies the run + the seed program to fall back
// to when the run has no correct candidates yet. The seed source is
// passed in (rather than re-read from disk) so the workflow controls
// where seeds come from — typically a tasks/level_X/<name>.py file.
type SampleParentInput struct {
	RunID      string `json:"run_id"`
	SeedSource string `json:"seed_source"`
	// Strategy is a forward-compat flag. Phase 2 only supports
	// "elite" (top-by-speedup-correct); MAP-Elites will add "diverse"
	// and "double" (elite+diverse) in Phase 3.
	Strategy string `json:"strategy,omitempty"`
}

// SampleParentOutput. ParentID is nil iff the seed was returned —
// callers can distinguish "starting fresh from the seed" from
// "improving on a prior candidate" by that flag.
type SampleParentOutput struct {
	ParentID *int64 `json:"parent_id,omitempty"`
	Source   string `json:"source"`
	Speedup  *float64 `json:"speedup,omitempty"`
}

// SampleActivities groups SampleParentActivity (and future
// SampleDiverseActivity / SampleMAPCellActivity) under a single store
// handle.
type SampleActivities struct {
	Store  *store.Store
	Logger *logrus.Logger
}

// SampleParent picks the best correct candidate from the run by
// speedup. Falls back to the seed source when no correct candidate
// exists yet (a fresh run, or every prior candidate failed
// correctness). Strategy values other than "" or "elite" return an
// error — Phase 3 will extend this surface.
func (a *SampleActivities) SampleParent(ctx context.Context, in SampleParentInput) (*SampleParentOutput, error) {
	if in.RunID == "" {
		return nil, errors.New("SampleParentActivity: run_id required")
	}
	if in.Strategy != "" && in.Strategy != "elite" {
		return nil, fmt.Errorf("SampleParentActivity: strategy %q not yet implemented (phase 3)", in.Strategy)
	}

	const query = `
		SELECT id, source, speedup
		FROM evo.programs
		WHERE run_id = $1 AND correct = TRUE AND speedup IS NOT NULL
		ORDER BY speedup DESC NULLS LAST
		LIMIT 1
	`
	var id int64
	var source string
	var speedup *float64
	err := a.Store.Pool.QueryRow(ctx, query, in.RunID).Scan(&id, &source, &speedup)
	if errors.Is(err, pgx.ErrNoRows) {
		// Fresh run — return the seed without a parent id.
		log := a.Logger
		if log == nil {
			log = logrus.New()
		}
		log.WithField("run_id", in.RunID).Info("SampleParent: no correct candidate yet; returning seed")
		return &SampleParentOutput{Source: in.SeedSource}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("SampleParentActivity: query: %w", err)
	}
	return &SampleParentOutput{
		ParentID: &id,
		Source:   source,
		Speedup:  speedup,
	}, nil
}
