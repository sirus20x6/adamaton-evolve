package activities

import (
	"context"
	"testing"
)

func TestSampleParent_RequiresRunID(t *testing.T) {
	a := &SampleActivities{Logger: quietLogger()}
	if _, err := a.SampleParent(context.Background(), SampleParentInput{}); err == nil {
		t.Fatal("expected error for missing run_id")
	}
}

func TestSampleParent_UnimplementedStrategyErrors(t *testing.T) {
	a := &SampleActivities{Logger: quietLogger()}
	_, err := a.SampleParent(context.Background(), SampleParentInput{
		RunID:    "r",
		Strategy: "diverse",
	})
	if err == nil {
		t.Fatal("expected error for unimplemented strategy")
	}
}

func TestSampleParent_FallsBackToSeedWhenNoCorrect(t *testing.T) {
	st := newTestStore(t)
	runID := seedRun(t, st)
	a := &SampleActivities{Store: st, Logger: quietLogger()}

	out, err := a.SampleParent(context.Background(), SampleParentInput{
		RunID:      runID,
		SeedSource: "// the seed",
	})
	if err != nil {
		t.Fatalf("SampleParent: %v", err)
	}
	if out.ParentID != nil {
		t.Fatalf("expected nil parent id on seed fallback, got %v", *out.ParentID)
	}
	if out.Source != "// the seed" {
		t.Fatalf("expected seed source, got %q", out.Source)
	}
}

func TestSampleParent_PicksBestBySpeedup(t *testing.T) {
	st := newTestStore(t)
	runID := seedRun(t, st)
	pa := &PersistActivities{Store: st, Logger: quietLogger()}
	ctx := context.Background()

	// Two correct candidates; the higher-speedup one should win.
	low, high := 1.2, 3.4
	if _, err := pa.Persist(ctx, PersistInput{RunID: runID, Source: "low", Compiled: true, Correct: true, Speedup: &low}); err != nil {
		t.Fatalf("persist low: %v", err)
	}
	best, err := pa.Persist(ctx, PersistInput{RunID: runID, Source: "high", Compiled: true, Correct: true, Speedup: &high})
	if err != nil {
		t.Fatalf("persist high: %v", err)
	}
	// An incorrect candidate with NULL speedup should be ignored.
	if _, err := pa.Persist(ctx, PersistInput{RunID: runID, Source: "wrong", Compiled: true, Correct: false}); err != nil {
		t.Fatalf("persist wrong: %v", err)
	}

	sa := &SampleActivities{Store: st, Logger: quietLogger()}
	out, err := sa.SampleParent(ctx, SampleParentInput{RunID: runID, SeedSource: "seed"})
	if err != nil {
		t.Fatalf("SampleParent: %v", err)
	}
	if out.ParentID == nil || *out.ParentID != best.ProgramID {
		t.Fatalf("expected parent id %d (best speedup), got %v", best.ProgramID, out.ParentID)
	}
	if out.Source != "high" {
		t.Fatalf("expected source 'high', got %q", out.Source)
	}
	if out.Speedup == nil || *out.Speedup != high {
		t.Fatalf("expected speedup %v, got %v", high, out.Speedup)
	}
}
