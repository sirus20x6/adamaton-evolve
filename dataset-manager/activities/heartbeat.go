package activities

import (
	"context"
	"time"

	"go.temporal.io/sdk/activity"
)

// withHeartbeats spawns a goroutine that calls activity.RecordHeartbeat
// every `interval` until the returned cancel func runs (or ctx is done).
// Long-running activities (ImportFiles, ConvertFiles, MakeSplits) call
// this once at the top so Temporal sees liveness while the activity is
// blocked inside HTTP downloads, blob uploads, or row scans.
//
// The workflow declares HeartbeatTimeout: 2 * time.Minute, so an
// interval of 30s gives us 4x headroom — comfortable even on a Pi5
// where docker→net→postgres round-trips occasionally bunch.
//
// Caller pattern:
//
//	stop := withHeartbeats(ctx, 30*time.Second)
//	defer stop()
//
// Safe to call outside an activity context — activity.RecordHeartbeat
// is a no-op when ctx wasn't propagated through Temporal.
func withHeartbeats(ctx context.Context, interval time.Duration) func() {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	stop := make(chan struct{})
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				activity.RecordHeartbeat(ctx)
			}
		}
	}()
	return func() {
		select {
		case <-stop:
			// already closed
		default:
			close(stop)
		}
	}
}
