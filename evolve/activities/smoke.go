// Package activities holds the Temporal activities the evolutionary
// loop runs. Phase 0 only ships SmokeActivity — the rest (Mutate,
// Evaluate, MemoryQuery, MemoryWrite, SampleParent, Persist) lands as
// the corresponding parts of the loop are built out.
package activities

import (
	"context"

	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamomaton-evolve/evolve/store"
)

// SmokeActivities groups Temporal activity methods that depend on the
// evostore handle. Constructed once at worker startup and registered
// via *SmokeActivities so workflow.ExecuteActivity calls bind to the
// right pool.
type SmokeActivities struct {
	Store  *store.Store
	Logger *logrus.Logger
}

// SmokeInput is the workflow → activity payload for SmokeActivity.
// Carrying a domain string + a "from" tag is enough for phase 0 to
// produce a recognisable row in evo.programs without involving any of
// the real fitness machinery.
type SmokeInput struct {
	RunID  string `json:"run_id"`
	Domain string `json:"domain"`
	From   string `json:"from"`
}

// SmokeOutput returns the BIGSERIAL id of the inserted row so the
// workflow can verify the insert happened.
type SmokeOutput struct {
	ProgramID int64 `json:"program_id"`
}

// InsertSmoke writes a placeholder row into evo.programs to confirm
// the whole worker → activity → Postgres path is wired correctly. The
// row carries a recognisable source ("// smoke ...") so it's obvious
// in psql which entries came from this path.
func (a *SmokeActivities) InsertSmoke(ctx context.Context, in SmokeInput) (*SmokeOutput, error) {
	const query = `
		INSERT INTO evo.programs
			(run_id, source, backend, compiled, correct, metrics, artifacts)
		VALUES
			($1, $2, 'pytorch', TRUE, TRUE, '{}'::jsonb, $3::jsonb)
		RETURNING id
	`
	source := "// smoke insert from evolve/activities/smoke.go\n"
	artifacts := []byte(`{"from":"` + in.From + `"}`)

	var id int64
	err := a.Store.Pool.QueryRow(ctx, query, in.RunID, source, artifacts).Scan(&id)
	if err != nil {
		return nil, err
	}
	a.Logger.WithField("program_id", id).Info("smoke row inserted")
	return &SmokeOutput{ProgramID: id}, nil
}
