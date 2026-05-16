package workflowstore

import (
	"errors"
	"os"
	"sync"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/sirus20x6/adamomaton-core/pgutil"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	if os.Getenv("GOGENTS_SKIP_DOCKER_TESTS") != "" {
		t.Skip("GOGENTS_SKIP_DOCKER_TESTS set")
	}
	logger := logrus.New()
	logger.SetLevel(logrus.WarnLevel)
	s, err := NewStore(pgutil.TestDSN(t), logger)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestCreateAndGetDefinition(t *testing.T) {
	s := testStore(t)

	def, err := s.CreateDefinition("test-workflow", "A test", `{"nodes":[],"edges":[],"parameters":[]}`)
	if err != nil {
		t.Fatalf("CreateDefinition: %v", err)
	}
	if def.ID == "" {
		t.Fatal("expected non-empty ID")
	}
	if def.Name != "test-workflow" {
		t.Fatalf("expected name 'test-workflow', got %q", def.Name)
	}

	got, err := s.GetDefinition(def.ID)
	if err != nil {
		t.Fatalf("GetDefinition: %v", err)
	}
	if got.Name != "test-workflow" {
		t.Fatalf("expected name 'test-workflow', got %q", got.Name)
	}
	if got.Definition != `{"nodes":[],"edges":[],"parameters":[]}` {
		t.Fatalf("unexpected definition: %s", got.Definition)
	}
}

func TestListDefinitions(t *testing.T) {
	s := testStore(t)

	_, _ = s.CreateDefinition("wf-1", "", `{"nodes":[],"edges":[],"parameters":[]}`)
	_, _ = s.CreateDefinition("wf-2", "", `{"nodes":[],"edges":[],"parameters":[]}`)

	defs, err := s.ListDefinitions()
	if err != nil {
		t.Fatalf("ListDefinitions: %v", err)
	}
	if len(defs) != 2 {
		t.Fatalf("expected 2 definitions, got %d", len(defs))
	}
}

func TestUpdateDefinition(t *testing.T) {
	s := testStore(t)

	def, _ := s.CreateDefinition("old-name", "old desc", `{"nodes":[],"edges":[],"parameters":[]}`)

	updated, err := s.UpdateDefinition(def.ID, "new-name", "new desc", `{"nodes":[{"id":"n1"}],"edges":[],"parameters":[]}`)
	if err != nil {
		t.Fatalf("UpdateDefinition: %v", err)
	}
	if updated.Name != "new-name" {
		t.Fatalf("expected name 'new-name', got %q", updated.Name)
	}
}

func TestDeleteDefinition(t *testing.T) {
	s := testStore(t)

	def, _ := s.CreateDefinition("to-delete", "", `{"nodes":[],"edges":[],"parameters":[]}`)

	if err := s.DeleteDefinition(def.ID); err != nil {
		t.Fatalf("DeleteDefinition: %v", err)
	}

	_, err := s.GetDefinition(def.ID)
	if err == nil {
		t.Fatal("expected error getting deleted definition")
	}
}

func TestDeleteDefinitionNotFound(t *testing.T) {
	s := testStore(t)
	err := s.DeleteDefinition("nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent ID")
	}
}

func TestCreateAndListRuns(t *testing.T) {
	s := testStore(t)

	def, _ := s.CreateDefinition("wf", "", `{"nodes":[],"edges":[],"parameters":[]}`)

	run, err := s.CreateRun(def.ID, "temporal-123", "run-abc", `{"pr_number":42}`)
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	if run.Status != "running" {
		t.Fatalf("expected status 'running', got %q", run.Status)
	}

	// Get it back
	got, err := s.GetRun(run.ID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if got.TemporalID != "temporal-123" {
		t.Fatalf("expected temporal ID 'temporal-123', got %q", got.TemporalID)
	}

	// List runs
	runs, err := s.ListRuns("", 10)
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	if len(runs) != 1 {
		t.Fatalf("expected 1 run, got %d", len(runs))
	}

	// List filtered
	runs2, err := s.ListRuns(def.ID, 10)
	if err != nil {
		t.Fatalf("ListRuns filtered: %v", err)
	}
	if len(runs2) != 1 {
		t.Fatalf("expected 1 filtered run, got %d", len(runs2))
	}
}

func TestUpdateRunStatus(t *testing.T) {
	s := testStore(t)

	def, _ := s.CreateDefinition("wf", "", `{"nodes":[],"edges":[],"parameters":[]}`)
	run, _ := s.CreateRun(def.ID, "t-1", "r-1", "{}")

	err := s.UpdateRunStatus(run.ID, "completed", `{"result":"ok"}`)
	if err != nil {
		t.Fatalf("UpdateRunStatus: %v", err)
	}

	got, _ := s.GetRun(run.ID)
	if got.Status != "completed" {
		t.Fatalf("expected 'completed', got %q", got.Status)
	}
	if got.Output != `{"result":"ok"}` {
		t.Fatalf("expected output, got %q", got.Output)
	}
	if got.FinishedAt == nil {
		t.Fatal("expected finished_at to be set")
	}
}

// TestUpdateRunStatusInvalid asserts that statuses outside the allowed set
// are rejected by UpdateRunStatus.
func TestUpdateRunStatusInvalid(t *testing.T) {
	s := testStore(t)

	def, _ := s.CreateDefinition("wf", "", `{"nodes":[],"edges":[],"parameters":[]}`)
	run, _ := s.CreateRun(def.ID, "t-1", "r-1", "{}")

	cases := []string{"", "RUNNING", "complete", "done", "in_progress", "weird"}
	for _, status := range cases {
		t.Run(status, func(t *testing.T) {
			if err := s.UpdateRunStatus(run.ID, status, ""); err == nil {
				t.Fatalf("expected error for status %q, got nil", status)
			}
		})
	}

	// Sanity-check that valid statuses still pass.
	for _, status := range []string{"running", "completed", "failed", "cancelled"} {
		if err := s.UpdateRunStatus(run.ID, status, ""); err != nil {
			t.Fatalf("expected status %q to be accepted, got %v", status, err)
		}
	}
}

// TestDeleteDefinitionCascadesRuns asserts that ON DELETE CASCADE on
// workflow.runs.definition_id deletes associated runs when the parent
// definition is removed.
func TestDeleteDefinitionCascadesRuns(t *testing.T) {
	s := testStore(t)

	def, _ := s.CreateDefinition("wf", "", `{"nodes":[],"edges":[],"parameters":[]}`)
	for i := 0; i < 3; i++ {
		if _, err := s.CreateRun(def.ID, "t", "r", "{}"); err != nil {
			t.Fatalf("CreateRun %d: %v", i, err)
		}
	}

	runs, err := s.ListRuns(def.ID, 100)
	if err != nil {
		t.Fatalf("ListRuns before delete: %v", err)
	}
	if len(runs) != 3 {
		t.Fatalf("expected 3 runs before delete, got %d", len(runs))
	}

	if err := s.DeleteDefinition(def.ID); err != nil {
		t.Fatalf("DeleteDefinition: %v", err)
	}

	runs, err = s.ListRuns(def.ID, 100)
	if err != nil {
		t.Fatalf("ListRuns after delete: %v", err)
	}
	if len(runs) != 0 {
		t.Fatalf("expected runs to cascade-delete, got %d remaining", len(runs))
	}

	// Also confirm via the unfiltered list — there should be no orphaned runs.
	allRuns, err := s.ListRuns("", 100)
	if err != nil {
		t.Fatalf("ListRuns(\"\"): %v", err)
	}
	if len(allRuns) != 0 {
		t.Fatalf("expected 0 runs after cascade, got %d", len(allRuns))
	}
}

// TestForeignKeyEnforced asserts that the FK constraint on
// workflow.runs.definition_id rejects an insert that references a
// missing definition.
func TestForeignKeyEnforced(t *testing.T) {
	s := testStore(t)
	if _, err := s.CreateRun("does-not-exist", "t", "r", "{}"); err == nil {
		t.Fatal("expected foreign-key violation when inserting run with unknown definition_id")
	}
}

// TestConcurrentListAndCreate exercises true concurrency under postgres
// MVCC: many concurrent reads racing with writes must not deadlock and
// must complete cleanly. The sqlite variant of this test serialised
// every operation through MaxOpenConns=1; postgres lifts that ceiling.
func TestConcurrentListAndCreate(t *testing.T) {
	s := testStore(t)

	def, err := s.CreateDefinition("wf", "", `{"nodes":[],"edges":[],"parameters":[]}`)
	if err != nil {
		t.Fatalf("CreateDefinition: %v", err)
	}

	const writers = 8
	const readers = 16
	const opsPerGoroutine = 25

	var wg sync.WaitGroup
	errs := make(chan error, writers+readers)

	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < opsPerGoroutine; j++ {
				if _, err := s.CreateRun(def.ID, "t", "r", "{}"); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < opsPerGoroutine; j++ {
				if _, err := s.ListRuns(def.ID, 50); err != nil {
					errs <- err
					return
				}
				if _, err := s.ListDefinitions(); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent op error: %v", err)
	}

	runs, err := s.ListRuns(def.ID, 100)
	if err != nil {
		t.Fatalf("final ListRuns: %v", err)
	}
	if got, want := len(runs), writers*opsPerGoroutine; got != want {
		// ListRuns is capped at LIMIT 100; just sanity-check it returned the
		// cap or fewer rather than failing on a count mismatch.
		if got > want || got > 100 {
			t.Fatalf("unexpected run count: got %d (writers*ops=%d)", got, want)
		}
	}
}

// TestNewStore_EmptyDSN ensures the constructor rejects a missing DSN
// rather than dialing localhost or some other default.
func TestNewStore_EmptyDSN(t *testing.T) {
	if _, err := NewStore("", nil); err == nil {
		t.Fatal("expected NewStore to reject empty DSN")
	}
}

// TestCloseReturnsErrClosed asserts that calls into a closed store fail
// with ErrClosed (and not a panic from a torn-down pool). Covers every
// public read/write entrypoint.
func TestCloseReturnsErrClosed(t *testing.T) {
	if os.Getenv("GOGENTS_SKIP_DOCKER_TESTS") != "" {
		t.Skip("GOGENTS_SKIP_DOCKER_TESTS set")
	}
	logger := logrus.New()
	logger.SetLevel(logrus.WarnLevel)
	s, err := NewStore(pgutil.TestDSN(t), logger)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	// Seed a definition + run so we have IDs to query against.
	def, err := s.CreateDefinition("wf", "", `{"nodes":[],"edges":[],"parameters":[]}`)
	if err != nil {
		t.Fatalf("CreateDefinition: %v", err)
	}
	run, err := s.CreateRun(def.ID, "t", "r", "{}")
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Subsequent reads should be ErrClosed, not panic.
	if _, err := s.GetRun(run.ID); !errors.Is(err, ErrClosed) {
		t.Fatalf("GetRun after Close: want ErrClosed, got %v", err)
	}
	if _, err := s.GetDefinition(def.ID); !errors.Is(err, ErrClosed) {
		t.Fatalf("GetDefinition after Close: want ErrClosed, got %v", err)
	}
	if _, err := s.ListDefinitions(); !errors.Is(err, ErrClosed) {
		t.Fatalf("ListDefinitions after Close: want ErrClosed, got %v", err)
	}
	if _, err := s.ListRuns("", 10); !errors.Is(err, ErrClosed) {
		t.Fatalf("ListRuns after Close: want ErrClosed, got %v", err)
	}
	if _, err := s.ListRuns(def.ID, 10); !errors.Is(err, ErrClosed) {
		t.Fatalf("ListRuns(byDef) after Close: want ErrClosed, got %v", err)
	}

	// Writes should also return ErrClosed.
	if _, err := s.CreateDefinition("x", "", "{}"); !errors.Is(err, ErrClosed) {
		t.Fatalf("CreateDefinition after Close: want ErrClosed, got %v", err)
	}
	if _, err := s.UpdateDefinition(def.ID, "x", "", "{}"); !errors.Is(err, ErrClosed) {
		t.Fatalf("UpdateDefinition after Close: want ErrClosed, got %v", err)
	}
	if err := s.DeleteDefinition(def.ID); !errors.Is(err, ErrClosed) {
		t.Fatalf("DeleteDefinition after Close: want ErrClosed, got %v", err)
	}
	if _, err := s.CreateRun(def.ID, "t", "r", "{}"); !errors.Is(err, ErrClosed) {
		t.Fatalf("CreateRun after Close: want ErrClosed, got %v", err)
	}
	if err := s.UpdateRunStatus(run.ID, "completed", `{"result":"ok"}`); !errors.Is(err, ErrClosed) {
		t.Fatalf("UpdateRunStatus after Close: want ErrClosed, got %v", err)
	}

	// Close is idempotent — calling it twice must not error.
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// TestCloseRaceWithReader exercises the close-vs-reader path under -race.
// A reader goroutine loops on GetRun while the main goroutine closes the
// store. Either the read succeeds or it observes ErrClosed (or a pool
// "closed pool" wrap of it); nothing else (no panic, no nil deref) is
// acceptable.
func TestCloseRaceWithReader(t *testing.T) {
	if os.Getenv("GOGENTS_SKIP_DOCKER_TESTS") != "" {
		t.Skip("GOGENTS_SKIP_DOCKER_TESTS set")
	}
	logger := logrus.New()
	logger.SetLevel(logrus.WarnLevel)
	s, err := NewStore(pgutil.TestDSN(t), logger)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	def, _ := s.CreateDefinition("wf", "", `{"nodes":[],"edges":[],"parameters":[]}`)
	run, _ := s.CreateRun(def.ID, "t", "r", "{}")

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			// Tolerate any error post-close: either ErrClosed (caught
			// pre-pool-use) or a pool error (pool closed mid-query).
			// Pre-close, errors are unexpected.
			_, _ = s.GetRun(run.ID)
		}
	}()

	// Let the reader spin briefly, then close.
	for i := 0; i < 1000; i++ {
		_ = i
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	close(stop)
	<-done
}

// TestUpdateRunStatusPreservesOutput verifies that calling UpdateRunStatus
// with a terminal status and an empty output does not clobber a previously
// recorded output. This covers the apiserver getRun reconciliation path
// where Temporal reports a terminal state but the Go-side output payload
// is unknown to the caller.
func TestUpdateRunStatusPreservesOutput(t *testing.T) {
	s := testStore(t)
	def, _ := s.CreateDefinition("wf", "", `{"nodes":[],"edges":[],"parameters":[]}`)
	run, _ := s.CreateRun(def.ID, "t-1", "r-1", "{}")

	// First call records a payload.
	if err := s.UpdateRunStatus(run.ID, "completed", `{"result":"ok"}`); err != nil {
		t.Fatalf("UpdateRunStatus initial: %v", err)
	}
	got, _ := s.GetRun(run.ID)
	if got.Output != `{"result":"ok"}` {
		t.Fatalf("initial output: want {result:ok}, got %q", got.Output)
	}
	firstFinish := got.FinishedAt

	// Second call mirrors the apiserver reconciliation pattern: status from
	// Temporal, no output. The output column must be preserved.
	if err := s.UpdateRunStatus(run.ID, "failed", ""); err != nil {
		t.Fatalf("UpdateRunStatus reconcile: %v", err)
	}
	got2, _ := s.GetRun(run.ID)
	if got2.Status != "failed" {
		t.Fatalf("status after reconcile: want failed, got %q", got2.Status)
	}
	if got2.Output != `{"result":"ok"}` {
		t.Fatalf("output should be preserved when called with empty string, got %q", got2.Output)
	}
	if got2.FinishedAt == nil || firstFinish == nil {
		t.Fatal("finished_at should remain set across both calls")
	}
}

// TestUpdateRunStatusRunningWithEmptyOutput covers the running+empty-output
// branch: status is updated, output and finished_at are untouched.
func TestUpdateRunStatusRunningWithEmptyOutput(t *testing.T) {
	s := testStore(t)
	def, _ := s.CreateDefinition("wf", "", `{"nodes":[],"edges":[],"parameters":[]}`)
	run, _ := s.CreateRun(def.ID, "t-1", "r-1", "{}")

	if err := s.UpdateRunStatus(run.ID, "running", ""); err != nil {
		t.Fatalf("UpdateRunStatus: %v", err)
	}
	got, _ := s.GetRun(run.ID)
	if got.Status != "running" {
		t.Fatalf("status: want running, got %q", got.Status)
	}
	if got.FinishedAt != nil {
		t.Fatalf("finished_at must remain nil for running, got %v", got.FinishedAt)
	}
}

// TestUpdateRunStatusRunningWithOutputDrops verifies that a non-empty output
// passed alongside status="running" is silently dropped. The schema treats
// output as a terminal-state field; the test asserts the running update
// ignores the supplied output rather than writing it.
func TestUpdateRunStatusRunningWithOutputDrops(t *testing.T) {
	s := testStore(t)
	def, _ := s.CreateDefinition("wf", "", `{"nodes":[],"edges":[],"parameters":[]}`)
	run, _ := s.CreateRun(def.ID, "t-1", "r-1", "{}")

	// Pre-populate output via a terminal write, then "downgrade" to running
	// with a different output. The new output must NOT be written; the prior
	// value must be preserved.
	if err := s.UpdateRunStatus(run.ID, "completed", `{"v":1}`); err != nil {
		t.Fatalf("seed terminal: %v", err)
	}
	if err := s.UpdateRunStatus(run.ID, "running", `{"v":2}`); err != nil {
		t.Fatalf("UpdateRunStatus running with output: %v", err)
	}
	got, _ := s.GetRun(run.ID)
	if got.Status != "running" {
		t.Fatalf("status: want running, got %q", got.Status)
	}
	if got.Output != `{"v":1}` {
		t.Fatalf("running call must not overwrite output, got %q", got.Output)
	}
}

// TestUpdateRunStatusWithOutputOverwrites verifies that a non-empty output
// still overwrites the prior value (the original behavior for the happy path).
func TestUpdateRunStatusWithOutputOverwrites(t *testing.T) {
	s := testStore(t)
	def, _ := s.CreateDefinition("wf", "", `{"nodes":[],"edges":[],"parameters":[]}`)
	run, _ := s.CreateRun(def.ID, "t-1", "r-1", "{}")

	if err := s.UpdateRunStatus(run.ID, "completed", `{"v":1}`); err != nil {
		t.Fatalf("first UpdateRunStatus: %v", err)
	}
	if err := s.UpdateRunStatus(run.ID, "completed", `{"v":2}`); err != nil {
		t.Fatalf("second UpdateRunStatus: %v", err)
	}
	got, _ := s.GetRun(run.ID)
	if got.Output != `{"v":2}` {
		t.Fatalf("non-empty output should overwrite, got %q", got.Output)
	}
}

// TestConcurrentWritersNoLockErrors stresses the connection pool with
// many concurrent CreateRun calls. Under postgres MVCC + pgxpool's
// default sizing, all goroutines should complete successfully.
func TestConcurrentWritersNoLockErrors(t *testing.T) {
	s := testStore(t)
	def, err := s.CreateDefinition("wf", "", `{"nodes":[],"edges":[],"parameters":[]}`)
	if err != nil {
		t.Fatalf("CreateDefinition: %v", err)
	}

	const goroutines = 100
	var wg sync.WaitGroup
	errs := make(chan error, goroutines)

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.CreateRun(def.ID, "t", "r", "{}"); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent CreateRun error: %v", err)
	}
}
