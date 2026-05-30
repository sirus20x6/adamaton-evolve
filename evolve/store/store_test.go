package store

import (
	"context"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamaton-core/pgutil"
)

// quietLogger discards log output so the migration "migrations applied"
// line doesn't spam test output.
func quietLogger() *logrus.Logger {
	l := logrus.New()
	l.SetOutput(io_Discard{})
	return l
}

type io_Discard struct{}

func (io_Discard) Write(p []byte) (int, error) { return len(p), nil }

// dockerAvailable reports whether a Docker daemon is reachable so DB-backed
// tests skip (rather than hard-fail via pgutil's t.Fatalf) on hosts without
// Docker. Mirrors the activities package helper of the same name.
func dockerAvailable() bool {
	host := os.Getenv("DOCKER_HOST")
	if host == "" {
		if _, err := os.Stat("/var/run/docker.sock"); err == nil {
			return true
		}
		return false
	}
	u := host
	for _, pfx := range []string{"tcp://", "unix://"} {
		if len(u) > len(pfx) && u[:len(pfx)] == pfx {
			u = u[len(pfx):]
			break
		}
	}
	conn, err := net.DialTimeout("tcp", u, 2*time.Second)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// schemaVersion reads the single-row golang-migrate version table the evo
// store maintains. Returns version + dirty flag.
func schemaVersion(t *testing.T, dsn string) (int64, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := Open(ctx, dsn, quietLogger())
	if err != nil {
		t.Fatalf("schemaVersion: open: %v", err)
	}
	defer st.Close()
	var version int64
	var dirty bool
	if err := st.Pool.QueryRow(ctx,
		`SELECT version, dirty FROM schema_migrations_evo LIMIT 1`).Scan(&version, &dirty); err != nil {
		t.Fatalf("schemaVersion: scan: %v", err)
	}
	return version, dirty
}

// TestOpen_Idempotent asserts that opening the same DSN repeatedly applies
// migrations exactly once: the second and third Open are no-ops (ErrNoChange
// swallowed) and the schema version is unchanged and not dirty.
func TestOpen_Idempotent(t *testing.T) {
	if !dockerAvailable() {
		t.Skip("docker not available; skipping DB-backed store test")
	}
	dsn := pgutil.TestDSN(t)

	v1, dirty1 := schemaVersion(t, dsn)
	if dirty1 {
		t.Fatalf("schema dirty after first open: version=%d", v1)
	}
	// Re-open twice more; version must be stable, never dirty.
	for i := 0; i < 2; i++ {
		vN, dirtyN := schemaVersion(t, dsn)
		if dirtyN {
			t.Fatalf("schema dirty after re-open %d: version=%d", i+2, vN)
		}
		if vN != v1 {
			t.Fatalf("re-open %d changed version: got %d want %d", i+2, vN, v1)
		}
	}
}

// TestOpen_Concurrent opens the same DSN from many goroutines at once. The
// golang-migrate advisory lock must serialize the apply so no Open errors and
// the schema lands exactly once (no double-apply, no dirty flag). This is the
// concurrent-bootstrap race the card targets: every evo-worker calls Open on
// boot against the same database.
func TestOpen_Concurrent(t *testing.T) {
	if !dockerAvailable() {
		t.Skip("docker not available; skipping DB-backed store test")
	}
	dsn := pgutil.TestDSN(t)

	const n = 8
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errs := make([]error, n)
	stores := make([]*Store, n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start // release all goroutines together to maximize contention
			st, err := Open(ctx, dsn, quietLogger())
			errs[idx] = err
			stores[idx] = st
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("concurrent Open[%d] failed: %v", i, err)
		}
	}
	for _, st := range stores {
		if st != nil {
			st.Close()
		}
	}
	if t.Failed() {
		return
	}

	// Exactly one row in the version table, not dirty: a double-apply or a
	// half-applied migration would show up as dirty=true or a wrong count.
	verifyCtx, vcancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer vcancel()
	final, err := Open(verifyCtx, dsn, quietLogger())
	if err != nil {
		t.Fatalf("post-concurrency Open: %v", err)
	}
	defer final.Close()

	var rowCount int
	if err := final.Pool.QueryRow(verifyCtx,
		`SELECT count(*) FROM schema_migrations_evo`).Scan(&rowCount); err != nil {
		t.Fatalf("count version rows: %v", err)
	}
	if rowCount != 1 {
		t.Fatalf("expected exactly 1 schema_migrations_evo row, got %d", rowCount)
	}
	var dirty bool
	if err := final.Pool.QueryRow(verifyCtx,
		`SELECT dirty FROM schema_migrations_evo LIMIT 1`).Scan(&dirty); err != nil {
		t.Fatalf("read dirty: %v", err)
	}
	if dirty {
		t.Fatal("schema_migrations_evo dirty after concurrent bootstrap")
	}
}
