package metrics

import (
	"context"
	"encoding/csv"
	"errors"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// NvidiaSMISampler samples GPU memory by shelling out to nvidia-smi. It
// mirrors the parse approach in core/workerregistry/detect.go but queries
// memory.used + memory.total instead of just total. On a multi-GPU host the
// values are summed across cards (aggregate fleet pressure is what the
// evo-worker GPU-mem gauge is meant to surface, vs detect.go which records
// the per-card minimum for dispatch matching).
type NvidiaSMISampler struct {
	// Bin overrides the binary path; empty resolves "nvidia-smi" via PATH.
	Bin string
	// Timeout caps the subprocess; defaults to 5s.
	Timeout time.Duration
}

// SampleGPUMem implements GPUMemSampler. Returns an error (so the poller
// treats it as "no data") when nvidia-smi is missing, errors, or yields no
// parseable rows — a CPU-only worker simply never populates the gauge.
func (s NvidiaSMISampler) SampleGPUMem(ctx context.Context) (usedMB, totalMB int64, err error) {
	bin := s.Bin
	if bin == "" {
		bin = "nvidia-smi"
	}
	timeout := s.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	subCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(subCtx, bin,
		"--query-gpu=memory.used,memory.total",
		"--format=csv,noheader,nounits")
	out, err := cmd.Output()
	if err != nil {
		return 0, 0, err
	}
	return parseNvidiaMem(string(out))
}

// parseNvidiaMem parses "used, total" CSV rows (MiB) and sums them. Split out
// for testability so the nvidia-smi text contract can be covered without a GPU.
func parseNvidiaMem(out string) (usedMB, totalMB int64, err error) {
	reader := csv.NewReader(strings.NewReader(out))
	reader.TrimLeadingSpace = true
	records, err := reader.ReadAll()
	if err != nil {
		return 0, 0, err
	}
	rows := 0
	for _, row := range records {
		if len(row) < 2 {
			continue
		}
		u, uErr := strconv.ParseInt(strings.TrimSpace(row[0]), 10, 64)
		t, tErr := strconv.ParseInt(strings.TrimSpace(row[1]), 10, 64)
		if uErr != nil || tErr != nil {
			continue
		}
		usedMB += u
		totalMB += t
		rows++
	}
	if rows == 0 {
		return 0, 0, errors.New("nvidia-smi: no parseable GPU rows")
	}
	return usedMB, totalMB, nil
}
