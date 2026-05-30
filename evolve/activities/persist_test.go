package activities

import (
	"context"
	"testing"
)

func TestPersist_RequiresRunID(t *testing.T) {
	a := &PersistActivities{Logger: quietLogger()}
	if _, err := a.Persist(context.Background(), PersistInput{}); err == nil {
		t.Fatal("expected error for missing run_id")
	}
}

func TestPersist_InsertsProgramRow(t *testing.T) {
	st := newTestStore(t)
	runID := seedRun(t, st)
	a := &PersistActivities{Store: st, Logger: quietLogger()}

	speedup := 2.0
	out, err := a.Persist(context.Background(), PersistInput{
		RunID:      runID,
		Source:     "def f(): return 1",
		Backend:    "pytorch",
		Generation: 3,
		Compiled:   true,
		Correct:    true,
		Speedup:    &speedup,
		Metrics:    map[string]interface{}{"flops": 1.0},
		Artifacts:  map[string]interface{}{"note": "ok"},
	})
	if err != nil {
		t.Fatalf("Persist: %v", err)
	}
	if out.ProgramID == 0 {
		t.Fatal("expected nonzero program id")
	}

	// Verify the row landed with the right fields and JSONB defaults.
	var gen int
	var correct bool
	var sp *float64
	err = st.Pool.QueryRow(context.Background(),
		`SELECT generation, correct, speedup FROM evo.programs WHERE id=$1`, out.ProgramID).
		Scan(&gen, &correct, &sp)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if gen != 3 || !correct || sp == nil || *sp != 2.0 {
		t.Fatalf("row mismatch: gen=%d correct=%v speedup=%v", gen, correct, sp)
	}
}

func TestPersist_NilMapsBecomeEmptyJSONB(t *testing.T) {
	st := newTestStore(t)
	runID := seedRun(t, st)
	a := &PersistActivities{Store: st, Logger: quietLogger()}

	out, err := a.Persist(context.Background(), PersistInput{
		RunID:  runID,
		Source: "x=1",
		// Metrics + Artifacts left nil; cell left nil.
	})
	if err != nil {
		t.Fatalf("Persist with nil maps: %v", err)
	}
	var metrics, artifacts string
	var cell []int
	err = st.Pool.QueryRow(context.Background(),
		`SELECT metrics::text, artifacts::text, cell FROM evo.programs WHERE id=$1`, out.ProgramID).
		Scan(&metrics, &artifacts, &cell)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if metrics != "{}" || artifacts != "{}" {
		t.Fatalf("expected empty JSONB, got metrics=%q artifacts=%q", metrics, artifacts)
	}
	if len(cell) != 0 {
		t.Fatalf("expected empty cell, got %v", cell)
	}
}

func TestPersist_BadRunIDFKFails(t *testing.T) {
	st := newTestStore(t)
	a := &PersistActivities{Store: st, Logger: quietLogger()}
	_, err := a.Persist(context.Background(), PersistInput{
		RunID:  "does-not-exist",
		Source: "x=1",
	})
	if err == nil {
		t.Fatal("expected FK violation error for unknown run_id")
	}
}
