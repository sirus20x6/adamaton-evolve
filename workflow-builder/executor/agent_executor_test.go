package executor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestPollResultHeartbeatsOnTransientErrors regresses the bug where
// safeRecordHeartbeat was only called after a successful poll AND a parsed
// result.Status. A delegator returning 5xx for a long time would starve the
// activity heartbeat and Temporal would time the activity out as if the agent
// were stuck — even though pollResult was actively (and visibly) retrying.
//
// We arm a server that returns N consecutive 5xx errors and assert the
// injected heartbeat seam fired N times before the loop gave up.
func TestPollResultHeartbeatsOnTransientErrors(t *testing.T) {
	allowPrivateForLocalhostTest(t)

	// Shrink polling/backoff so the test runs in well under a second.
	// These are package vars (see agent_executor.go) precisely so tests can
	// avoid sleeping through 1+2+4+8 second backoffs to exercise the retry
	// path.
	prevInterval := agentPollInterval
	prevBackoffBase := agentBackoffBase
	prevBackoffMax := agentBackoffMax
	prevMaxErr := agentMaxConsecutiveErrors
	t.Cleanup(func() {
		agentPollInterval = prevInterval
		agentBackoffBase = prevBackoffBase
		agentBackoffMax = prevBackoffMax
		agentMaxConsecutiveErrors = prevMaxErr
	})
	agentPollInterval = 5 * time.Millisecond
	agentBackoffBase = 1 * time.Millisecond
	agentBackoffMax = 5 * time.Millisecond
	agentMaxConsecutiveErrors = 4

	// Counter for the seam. We swap pollHeartbeat with one that bumps an
	// atomic counter; production code routes through safeRecordHeartbeat.
	var heartbeats atomic.Int64
	prevHB := pollHeartbeat
	pollHeartbeat = func(_ context.Context, _ string) {
		heartbeats.Add(1)
	}
	t.Cleanup(func() { pollHeartbeat = prevHB })

	// Server: always returns 503. The poll loop should call our seam at the
	// top of each iteration before issuing the request, so we expect exactly
	// agentMaxConsecutiveErrors heartbeats before pollResult bails out.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"upstream flap"}`))
	}))
	defer srv.Close()

	e := &AgentExecutor{}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err := e.pollResult(ctx, srv.Client(), srv.URL, "task-flap")
	if err == nil {
		t.Fatal("expected pollResult to bail out after consecutive 5xx, got nil error")
	}
	if !strings.Contains(err.Error(), "5xx") && !strings.Contains(err.Error(), "consecutive") {
		t.Fatalf("expected give-up error, got: %v", err)
	}

	got := heartbeats.Load()
	want := int64(agentMaxConsecutiveErrors)
	if got != want {
		t.Fatalf("heartbeat count = %d, want %d (one per poll cycle, fired BEFORE the HTTP call)", got, want)
	}
}

// TestPollResultHeartbeatsOnSuccess verifies the heartbeat still fires on the
// happy path. The fix moved the heartbeat to the top of the loop; the
// success path used to also call it explicitly, but that became redundant.
// We just need to confirm the move didn't accidentally drop the signal.
func TestPollResultHeartbeatsOnSuccess(t *testing.T) {
	allowPrivateForLocalhostTest(t)

	prevInterval := agentPollInterval
	t.Cleanup(func() { agentPollInterval = prevInterval })
	agentPollInterval = 5 * time.Millisecond

	var heartbeats atomic.Int64
	prevHB := pollHeartbeat
	pollHeartbeat = func(_ context.Context, _ string) {
		heartbeats.Add(1)
	}
	t.Cleanup(func() { pollHeartbeat = prevHB })

	// First two responses are "running"; third is "completed". Confirms the
	// heartbeat fires every poll, including ones that don't terminate the
	// loop.
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch n {
		case 1, 2:
			_, _ = w.Write([]byte(`{"status":"running","output":""}`))
		default:
			_, _ = w.Write([]byte(`{"status":"completed","output":"done","exit_code":0}`))
		}
	}))
	defer srv.Close()

	e := &AgentExecutor{}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	out, err := e.pollResult(ctx, srv.Client(), srv.URL, "task-ok")
	if err != nil {
		t.Fatalf("pollResult: %v", err)
	}
	if out == nil {
		t.Fatal("expected non-nil result")
	}
	// Three poll cycles → three heartbeats.
	if got := heartbeats.Load(); got != 3 {
		t.Fatalf("heartbeat count = %d, want 3 (one per poll cycle)", got)
	}
}
