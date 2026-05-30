package metrics

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestCountersIncrement(t *testing.T) {
	Init()
	before := Snapshot()
	MutateOK()
	MutateOK()
	MutateFail()
	EvalOK()
	EvalTimeout()
	after := Snapshot()

	if after["mutate_ok_total"]-before["mutate_ok_total"] != 2 {
		t.Errorf("mutate_ok delta = %d, want 2", after["mutate_ok_total"]-before["mutate_ok_total"])
	}
	if after["mutate_fail_total"]-before["mutate_fail_total"] != 1 {
		t.Errorf("mutate_fail delta wrong")
	}
	if after["eval_ok_total"]-before["eval_ok_total"] != 1 {
		t.Errorf("eval_ok delta wrong")
	}
	if after["eval_timeout_total"]-before["eval_timeout_total"] != 1 {
		t.Errorf("eval_timeout delta wrong")
	}
}

func TestEvaluatorUpGauge(t *testing.T) {
	Init()
	EvalOK()
	if Snapshot()["evaluator_subprocess_up"] != 1 {
		t.Fatal("expected up=1 after EvalOK")
	}
	EvalFail()
	if Snapshot()["evaluator_subprocess_up"] != 0 {
		t.Fatal("expected up=0 after EvalFail")
	}
}

func TestEmbedCounters(t *testing.T) {
	Init()
	before := Snapshot()
	EmbedOK()
	EmbedOK()
	EmbedFail()
	after := Snapshot()

	if after["embed_ok_total"]-before["embed_ok_total"] != 2 {
		t.Errorf("embed_ok delta = %d, want 2", after["embed_ok_total"]-before["embed_ok_total"])
	}
	if after["embed_fail_total"]-before["embed_fail_total"] != 1 {
		t.Errorf("embed_fail delta = %d, want 1", after["embed_fail_total"]-before["embed_fail_total"])
	}
}

func TestEmbedderUpGauge(t *testing.T) {
	Init()
	EmbedOK()
	if Snapshot()["embedder_up"] != 1 {
		t.Fatal("expected embedder_up=1 after EmbedOK")
	}
	EmbedFail()
	if Snapshot()["embedder_up"] != 0 {
		t.Fatal("expected embedder_up=0 after EmbedFail")
	}
}

func TestParseNvidiaMem_Sums(t *testing.T) {
	used, total, err := parseNvidiaMem("1024, 24576\n2048, 24576\n")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if used != 3072 || total != 49152 {
		t.Fatalf("used=%d total=%d, want 3072/49152", used, total)
	}
}

func TestParseNvidiaMem_NoRowsErrors(t *testing.T) {
	if _, _, err := parseNvidiaMem("\n"); err == nil {
		t.Fatal("expected error on empty output")
	}
}

// errSampler always errors, to exercise the poll-error counter path.
type errSampler struct{}

func (errSampler) SampleGPUMem(context.Context) (int64, int64, error) {
	return 0, 0, errors.New("no gpu")
}

// okSampler returns fixed values.
type okSampler struct{}

func (okSampler) SampleGPUMem(context.Context) (int64, int64, error) {
	return 100, 200, nil
}

func TestStartGPUPoller_UpdatesGauges(t *testing.T) {
	Init()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartGPUPoller(ctx, 10*time.Millisecond, okSampler{}, nil)
	// The poller primes immediately; give it a moment.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if Snapshot()["gpu_mem_used_mb"] == 100 && Snapshot()["gpu_mem_total_mb"] == 200 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("gpu gauges not updated: %+v", Snapshot())
}

func TestStartGPUPoller_CountsErrors(t *testing.T) {
	Init()
	before := Snapshot()["gpu_poll_error_total"]
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartGPUPoller(ctx, 10*time.Millisecond, errSampler{}, nil)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if Snapshot()["gpu_poll_error_total"] > before {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("expected gpu_poll_error_total to increase")
}

func TestStartGPUPoller_NilSamplerNoop(t *testing.T) {
	Init()
	// Should not panic or start anything.
	StartGPUPoller(context.Background(), time.Second, nil, nil)
	StartGPUPoller(context.Background(), 0, okSampler{}, nil)
}
