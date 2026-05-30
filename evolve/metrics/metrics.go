// Package metrics gives evo-worker a tiny, dependency-free observability
// surface: in-process counters/gauges built on the stdlib expvar package.
// Using expvar instead of pulling in prometheus/client_golang keeps the
// evolve module's dependency graph (and go.sum) untouched.
//
// Per the component's "No HTTP server" rule (evolve talks to the dashboard
// via Postgres rows, not an API), this package deliberately does NOT stand
// up its own listener. Metrics are surfaced two ways that respect that
// constraint:
//
//  1. expvar publication — the counters are registered on expvar's global
//     map, so IF a binary already serves expvar (e.g. the consolidated
//     adamaton-worker, or a future shared debug mux) they appear for free
//     with no new socket owned by evolve.
//  2. structured logging — LogSnapshot() emits a single logrus line with all
//     counters as fields, called periodically by the worker so operators see
//     mutation/eval/GPU state in the worker's normal log stream.
//
// The counters are process-global on purpose: Temporal activities run in
// the worker process, so an activity bumping MutateOK() lands in the same
// expvar map the worker's summary logger reads.
package metrics

import (
	"context"
	"expvar"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
)

// All evo-worker metrics live under a single expvar.Map so they namespace
// cleanly in the /debug/vars and /metrics output (e.g. "evo_worker": {...}).
// Guard publication with sync.Once because expvar.NewMap panics on a
// duplicate name, which would crash a second worker constructed in-process
// (tests, or the consolidated adamaton-worker installing multiple subsystems).
var (
	root     *expvar.Map
	rootOnce sync.Once

	mutateOK      *expvar.Int
	mutateFail    *expvar.Int
	evalOK        *expvar.Int
	evalFail      *expvar.Int
	evalTimeout   *expvar.Int
	evaluatorUp   *expvar.Int // 1 healthy, 0 unhealthy; last subprocess outcome
	gpuMemUsedMB  *expvar.Int
	gpuMemTotalMB *expvar.Int
	gpuPollErr    *expvar.Int

	// embed* track the insight-embedding path (WriteInsight inline embed +
	// the scheduled EmbedBacklog drain). embedOK counts vectors that landed
	// in evo.insights; embedFail counts the silent-skip cases that used to be
	// invisible — the embedder erroring out OR returning a nil/empty vector
	// for a row. embedderUp is a last-outcome gauge (1 = the most recent
	// embed attempt produced a usable vector, 0 = it failed) so a systematic
	// outage is one gauge read away, not a counter-rate computation.
	embedOK    *expvar.Int
	embedFail  *expvar.Int
	embedderUp *expvar.Int
)

func ensureRoot() *expvar.Map {
	rootOnce.Do(func() {
		root = expvar.NewMap("evo_worker")
		mutateOK = newInt("mutate_ok_total")
		mutateFail = newInt("mutate_fail_total")
		evalOK = newInt("eval_ok_total")
		evalFail = newInt("eval_fail_total")
		evalTimeout = newInt("eval_timeout_total")
		evaluatorUp = newInt("evaluator_subprocess_up")
		gpuMemUsedMB = newInt("gpu_mem_used_mb")
		gpuMemTotalMB = newInt("gpu_mem_total_mb")
		gpuPollErr = newInt("gpu_poll_error_total")
		embedOK = newInt("embed_ok_total")
		embedFail = newInt("embed_fail_total")
		embedderUp = newInt("embedder_up")
	})
	return root
}

// newInt allocates an expvar.Int and publishes it under root. Called only
// from inside rootOnce, so no extra locking is needed.
func newInt(name string) *expvar.Int {
	v := new(expvar.Int)
	root.Set(name, v)
	return v
}

// Init must be called once at worker startup before any bump helper. It is
// idempotent and safe to call from multiple binaries that share the package.
func Init() { ensureRoot() }

// --- outcome counters (called from activities) -----------------------------

// MutateOK / MutateFail record mutation-activity outcomes.
func MutateOK()   { ensureRoot(); mutateOK.Add(1) }
func MutateFail() { ensureRoot(); mutateFail.Add(1) }

// EvalOK / EvalFail / EvalTimeout record evaluator-activity outcomes and,
// as a side effect, set the evaluator_subprocess_up gauge so the last known
// health of the GPU subprocess is visible without parsing counters.
func EvalOK() {
	ensureRoot()
	evalOK.Add(1)
	evaluatorUp.Set(1)
}

func EvalFail() {
	ensureRoot()
	evalFail.Add(1)
	evaluatorUp.Set(0)
}

func EvalTimeout() {
	ensureRoot()
	evalTimeout.Add(1)
	evaluatorUp.Set(0)
}

// --- GPU memory gauge (sampled by the poller below) ------------------------

func setGPUMem(usedMB, totalMB int64) {
	ensureRoot()
	gpuMemUsedMB.Set(usedMB)
	gpuMemTotalMB.Set(totalMB)
}

func gpuPollFailed() { ensureRoot(); gpuPollErr.Add(1) }

// --- embedding outcome counters (called from the memory activities) --------

// EmbedOK records an insight embedding that produced a usable vector and was
// persisted. It also sets the embedder_up gauge to 1 so the last-known embed
// health is readable without diffing counters.
func EmbedOK() {
	ensureRoot()
	embedOK.Add(1)
	embedderUp.Set(1)
}

// EmbedFail records an insight embedding that silently produced no vector —
// either the embedder errored/was unreachable, or it returned a nil/empty
// vector for the row. These cases used to land a NULL embedding (or skip the
// row) with only a Warn log; the counter makes a systematic embedding outage
// visible as a rising rate, and the embedder_up gauge flips to 0 so the most
// recent failure is obvious at a glance.
func EmbedFail() {
	ensureRoot()
	embedFail.Add(1)
	embedderUp.Set(0)
}

// Snapshot returns the current counter/gauge values as a plain map. Used by
// tests and by the structured-logging summary the worker emits periodically.
func Snapshot() map[string]int64 {
	ensureRoot()
	return map[string]int64{
		"mutate_ok_total":         mutateOK.Value(),
		"mutate_fail_total":       mutateFail.Value(),
		"eval_ok_total":           evalOK.Value(),
		"eval_fail_total":         evalFail.Value(),
		"eval_timeout_total":      evalTimeout.Value(),
		"evaluator_subprocess_up": evaluatorUp.Value(),
		"gpu_mem_used_mb":         gpuMemUsedMB.Value(),
		"gpu_mem_total_mb":        gpuMemTotalMB.Value(),
		"gpu_poll_error_total":    gpuPollErr.Value(),
		"embed_ok_total":          embedOK.Value(),
		"embed_fail_total":        embedFail.Value(),
		"embedder_up":             embedderUp.Value(),
	}
}

// --- structured-log surface ------------------------------------------------

// LogSnapshot emits one logrus line carrying every counter/gauge as a field.
// This is the primary operator-facing surface given the no-HTTP-server rule.
func LogSnapshot(logger *logrus.Logger) {
	if logger == nil {
		logger = logrus.New()
	}
	fields := logrus.Fields{}
	for k, v := range Snapshot() {
		fields[k] = v
	}
	logger.WithFields(fields).Info("evo-worker metrics snapshot")
}

// StartSnapshotLogger logs a metrics snapshot every interval until ctx is
// cancelled. A nil/zero interval disables it (returns without starting a
// goroutine). Gives operators a periodic heartbeat of mutation/eval/GPU
// state without any listening socket.
func StartSnapshotLogger(ctx context.Context, interval time.Duration, logger *logrus.Logger) {
	if interval <= 0 {
		return
	}
	ensureRoot()
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				LogSnapshot(logger)
			}
		}
	}()
}

// --- GPU memory poller -----------------------------------------------------

// StartGPUPoller launches a goroutine that samples GPU memory every interval
// via the supplied sampler and updates the gpu_mem_* gauges. It returns
// immediately; the goroutine exits when ctx is cancelled. A nil or zero
// interval disables polling (returns without starting anything). Sampler
// errors increment gpu_poll_error_total and are logged at debug — a missing
// nvidia-smi (CPU-only worker) is expected, not an error.
func StartGPUPoller(ctx context.Context, interval time.Duration, sampler GPUMemSampler, logger *logrus.Logger) {
	if sampler == nil || interval <= 0 {
		return
	}
	ensureRoot()
	if logger == nil {
		logger = logrus.New()
	}
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		sample := func() {
			used, total, err := sampler.SampleGPUMem(ctx)
			if err != nil {
				gpuPollFailed()
				logger.WithError(err).Debug("gpu mem sample failed")
				return
			}
			setGPUMem(used, total)
		}
		sample() // prime immediately so the gauge isn't zero until the first tick
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				sample()
			}
		}
	}()
}

// GPUMemSampler reports used/total GPU memory in MiB. Implementations should
// return an error (not zero values) when no GPU is present so the poller can
// distinguish "0 MiB used" from "no data".
type GPUMemSampler interface {
	SampleGPUMem(ctx context.Context) (usedMB, totalMB int64, err error)
}
