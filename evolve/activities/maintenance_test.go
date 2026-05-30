package activities

import (
	"context"
	"testing"
	"time"

	"github.com/sirus20x6/adamaton-evolve/evolve/store"
)

// insertJob inserts an evo.jobs row with a given status and updated_at and
// returns nothing (the purge selects by status + age, not id).
func insertJob(t *testing.T, st *store.Store, status string, updatedAt time.Time) {
	t.Helper()
	_, err := st.Pool.Exec(context.Background(), `
		INSERT INTO evo.jobs (kind, spec, status, created_at, updated_at)
		VALUES ('test', '{}'::jsonb, $1, $2, $2)`, status, updatedAt)
	if err != nil {
		t.Fatalf("insert job (%s): %v", status, err)
	}
}

func countJobs(t *testing.T, st *store.Store) int {
	t.Helper()
	var n int
	if err := st.Pool.QueryRow(context.Background(), `SELECT count(*) FROM evo.jobs`).Scan(&n); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	return n
}

func TestPurgeOldJobs_DeletesOnlyOldTerminal(t *testing.T) {
	st := newTestStore(t)
	a := &MaintenanceActivities{Store: st, Logger: quietLogger()}

	old := time.Now().Add(-60 * 24 * time.Hour)
	recent := time.Now().Add(-1 * time.Hour)

	insertJob(t, st, "succeeded", old)    // purgeable
	insertJob(t, st, "failed", old)       // purgeable
	insertJob(t, st, "cancelled", old)    // purgeable
	insertJob(t, st, "succeeded", recent) // too new
	insertJob(t, st, "running", old)      // live status, never purged
	insertJob(t, st, "pending", old)      // live status, never purged

	out, err := a.PurgeOldJobs(context.Background(), PurgeJobsInput{RetentionDays: 30, Limit: 100})
	if err != nil {
		t.Fatalf("PurgeOldJobs: %v", err)
	}
	if out.Deleted != 3 {
		t.Fatalf("deleted = %d, want 3", out.Deleted)
	}
	if out.Remaining != 0 {
		t.Fatalf("remaining = %d, want 0", out.Remaining)
	}
	// 3 rows should survive: the recent succeeded + the running + pending.
	if got := countJobs(t, st); got != 3 {
		t.Fatalf("surviving rows = %d, want 3", got)
	}
}

func TestPurgeOldJobs_RespectsLimit(t *testing.T) {
	st := newTestStore(t)
	a := &MaintenanceActivities{Store: st, Logger: quietLogger()}

	old := time.Now().Add(-60 * 24 * time.Hour)
	for i := 0; i < 5; i++ {
		insertJob(t, st, "succeeded", old)
	}
	out, err := a.PurgeOldJobs(context.Background(), PurgeJobsInput{RetentionDays: 30, Limit: 2})
	if err != nil {
		t.Fatalf("PurgeOldJobs: %v", err)
	}
	if out.Deleted != 2 {
		t.Fatalf("deleted = %d, want 2 (limit)", out.Deleted)
	}
	if out.Remaining != 3 {
		t.Fatalf("remaining = %d, want 3", out.Remaining)
	}
}

func TestCleanupStaleWorkers_MarksStaleOffline(t *testing.T) {
	st := newTestStore(t)
	a := &MaintenanceActivities{Store: st, Logger: quietLogger()}
	ctx := context.Background()

	insertWorker(t, st, "w-fresh", "active", time.Now())
	insertWorker(t, st, "w-stale", "active", time.Now().Add(-30*time.Minute))
	insertWorker(t, st, "w-draining", "draining", time.Now().Add(-30*time.Minute)) // operator-held

	out, err := a.CleanupStaleWorkers(ctx, CleanupWorkersInput{StaleAfterMinutes: 5})
	if err != nil {
		t.Fatalf("CleanupStaleWorkers: %v", err)
	}
	if out.MarkedOffline != 1 {
		t.Fatalf("marked = %d, want 1", out.MarkedOffline)
	}
	if got := workerStatus(t, st, "w-stale"); got != "offline" {
		t.Fatalf("w-stale status = %q, want offline", got)
	}
	if got := workerStatus(t, st, "w-fresh"); got != "active" {
		t.Fatalf("w-fresh status = %q, want active (not stale)", got)
	}
	if got := workerStatus(t, st, "w-draining"); got != "draining" {
		t.Fatalf("w-draining status = %q, want draining (operator-held)", got)
	}
}

func TestCleanupStaleWorkers_RemovesLongDead(t *testing.T) {
	st := newTestStore(t)
	a := &MaintenanceActivities{Store: st, Logger: quietLogger()}
	ctx := context.Background()

	insertWorker(t, st, "w-dead", "offline", time.Now().Add(-10*24*time.Hour))
	insertWorker(t, st, "w-recent-offline", "offline", time.Now().Add(-1*time.Hour))

	out, err := a.CleanupStaleWorkers(ctx, CleanupWorkersInput{StaleAfterMinutes: 5, RemoveAfterDays: 7})
	if err != nil {
		t.Fatalf("CleanupStaleWorkers: %v", err)
	}
	if out.Removed != 1 {
		t.Fatalf("removed = %d, want 1", out.Removed)
	}
	if workerExists(t, st, "w-dead") {
		t.Fatal("w-dead should have been removed")
	}
	if !workerExists(t, st, "w-recent-offline") {
		t.Fatal("w-recent-offline should survive (within removal horizon)")
	}
}

// --- worker row helpers ---

func insertWorker(t *testing.T, st *store.Store, id, status string, lastHeartbeat time.Time) {
	t.Helper()
	_, err := st.Pool.Exec(context.Background(), `
		INSERT INTO evo.workers (id, identity, hostname, status, last_heartbeat)
		VALUES ($1, $1, 'host', $2, $3)`, id, status, lastHeartbeat)
	if err != nil {
		t.Fatalf("insert worker %s: %v", id, err)
	}
}

func workerStatus(t *testing.T, st *store.Store, id string) string {
	t.Helper()
	var s string
	if err := st.Pool.QueryRow(context.Background(),
		`SELECT status FROM evo.workers WHERE id=$1`, id).Scan(&s); err != nil {
		t.Fatalf("read worker %s: %v", id, err)
	}
	return s
}

func workerExists(t *testing.T, st *store.Store, id string) bool {
	t.Helper()
	var n int
	if err := st.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM evo.workers WHERE id=$1`, id).Scan(&n); err != nil {
		t.Fatalf("exists worker %s: %v", id, err)
	}
	return n > 0
}

func TestAnalyzeDistillCandidates_RefreshesStats(t *testing.T) {
	st := newTestStore(t)
	a := &MaintenanceActivities{Store: st, Logger: quietLogger()}
	ctx := context.Background()

	out, err := a.AnalyzeDistillCandidates(ctx)
	if err != nil {
		t.Fatalf("AnalyzeDistillCandidates: %v", err)
	}
	if !out.Analyzed {
		t.Fatal("expected Analyzed=true")
	}

	// A manual ANALYZE stamps last_analyze in pg_stat_user_tables (distinct
	// from last_autoanalyze). Confirm the activity actually ran an ANALYZE
	// against evo.distill_candidates rather than silently no-opping.
	var hasLastAnalyze bool
	if err := st.Pool.QueryRow(ctx, `
		SELECT last_analyze IS NOT NULL
		FROM pg_stat_user_tables
		WHERE schemaname = 'evo' AND relname = 'distill_candidates'`).Scan(&hasLastAnalyze); err != nil {
		t.Fatalf("read pg_stat_user_tables: %v", err)
	}
	if !hasLastAnalyze {
		t.Fatal("expected last_analyze to be set after AnalyzeDistillCandidates")
	}
}
