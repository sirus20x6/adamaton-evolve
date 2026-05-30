package activities

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/sirupsen/logrus"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"github.com/sirus20x6/adamaton-evolve/evolve/metrics"
)

// KernelEvalInput is the activity payload. CandidatePath + TaskPath are
// absolute filesystem paths handed to run.py; everything else is
// optional, with sensible defaults baked into run.py.
type KernelEvalInput struct {
	CandidatePath string `json:"candidate_path"`
	TaskPath      string `json:"task_path"`
	NCorrectness  int    `json:"n_correctness,omitempty"`
	NTrial        int    `json:"n_trial,omitempty"`
	Seed          int    `json:"seed,omitempty"`
	Hardware      string `json:"hardware,omitempty"`
	// PythonBin defaults to "python3" if empty. Set explicitly when the
	// evaluator is meant to run inside a uv venv: e.g.,
	//   PythonBin: "/thearray/git/evo/evolve/evaluator/kernel/.venv/bin/python".
	PythonBin string `json:"python_bin,omitempty"`
	// EvaluatorDir overrides the default working directory the
	// subprocess runs in. Defaults to the kernel evaluator dir under
	// evolve/. Setting this is mostly for tests.
	EvaluatorDir string `json:"evaluator_dir,omitempty"`
	// TimeoutSeconds caps the subprocess wall-clock. Defaults to 300.
	TimeoutSeconds int `json:"timeout_seconds,omitempty"`
}

// KernelEvalOutput mirrors the JSON run.py emits.
type KernelEvalOutput struct {
	Compiled  bool                   `json:"compiled"`
	Correct   bool                   `json:"correct"`
	Speedup   *float64               `json:"speedup"`
	Metrics   map[string]interface{} `json:"metrics"`
	Artifacts map[string]interface{} `json:"artifacts"`
}

// KernelEvaluatorActivities wraps the EvaluateKernel activity. Holds
// the default evaluator dir + python binary so worker setup can pin
// both once instead of re-deriving per call.
//
// RemoteHost is the dual-target switch: when empty, EvaluateKernel
// exec()s the Python subprocess locally — the worker assumes it is
// running on the eval host (workstation with GPU). When non-empty,
// the activity ssh's into RemoteHost, scp's the candidate file there,
// and runs the evaluator on the remote side. This lets evo-worker
// run on the Pi while the GPU work still lands on the workstation.
//
// The remote host is expected to have the same evaluator dir layout
// at the same absolute path, and a Python environment that satisfies
// the evaluator's deps. Task paths are assumed identical across hosts
// (they come from the evo repo, mirrored to both machines).
type KernelEvaluatorActivities struct {
	DefaultEvaluatorDir string
	DefaultPythonBin    string
	RemoteHost          string
	Logger              *logrus.Logger
}

// EvaluateKernel is the Temporal activity entrypoint. Mutating
// semantics — single attempt, no retries — because GPU compute is
// expensive and re-running is rarely cheaper than failing fast and
// letting the workflow decide whether to sample a different
// candidate.
//
// Heartbeats every 10s during the long subprocess wait so a stuck
// process surfaces via Temporal's HeartbeatTimeout rather than
// hanging the workflow indefinitely.
func (a *KernelEvaluatorActivities) EvaluateKernel(ctx context.Context, in KernelEvalInput) (*KernelEvalOutput, error) {
	log := a.Logger
	if log == nil {
		log = logrus.New()
	}

	if in.CandidatePath == "" || in.TaskPath == "" {
		return nil, errors.New("EvaluateKernel: candidate_path and task_path are required")
	}

	dir := in.EvaluatorDir
	if dir == "" {
		dir = a.DefaultEvaluatorDir
	}
	if dir == "" {
		return nil, errors.New("EvaluateKernel: evaluator dir not configured")
	}

	python := in.PythonBin
	if python == "" {
		python = a.DefaultPythonBin
	}
	if python == "" {
		python = "python3"
	}

	timeout := time.Duration(in.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}

	pyArgs := []string{
		filepath.Join(dir, "run.py"),
		"--candidate", in.CandidatePath,
		"--task", in.TaskPath,
	}
	if in.NCorrectness > 0 {
		pyArgs = append(pyArgs, "--n-correctness", fmt.Sprint(in.NCorrectness))
	}
	if in.NTrial > 0 {
		pyArgs = append(pyArgs, "--n-trial", fmt.Sprint(in.NTrial))
	}
	if in.Seed > 0 {
		pyArgs = append(pyArgs, "--seed", fmt.Sprint(in.Seed))
	}
	if in.Hardware != "" {
		pyArgs = append(pyArgs, "--hardware", in.Hardware)
	}

	subCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var (
		cmd            *exec.Cmd
		remoteCleanup  func()
		dispatchTarget = "local"
	)
	if a.RemoteHost != "" {
		dispatchTarget = a.RemoteHost
		var stageErr error
		cmd, remoteCleanup, stageErr = a.buildRemoteCommand(subCtx, python, pyArgs, in.CandidatePath)
		if stageErr != nil {
			// Remote staging failure (scp, entropy, ssh config) is a
			// configuration / infrastructure error, not "the kernel
			// didn't compile". Surface it as a non-retryable activity
			// error so the workflow sees real failure rather than a
			// silent compiled=false on every iteration.
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("remote staging failed (target=%s): %v", dispatchTarget, stageErr),
				"RemoteStagingFailed",
				stageErr,
			)
		}
		// run.py is invoked with the remote candidate path inside the
		// remote shell, so override the arg list locally for logging
		// fidelity. The actual remote arg substitution is done in
		// buildRemoteCommand.
	} else {
		cmd = exec.CommandContext(subCtx, python, pyArgs...)
		cmd.Dir = dir
	}
	if remoteCleanup != nil {
		defer remoteCleanup()
	}

	log.WithFields(logrus.Fields{
		"task":      in.TaskPath,
		"candidate": in.CandidatePath,
		"timeout":   timeout,
		"target":    dispatchTarget,
	}).Info("EvaluateKernel: starting subprocess")

	// Heartbeat pump: every 10s while the subprocess runs. Use Temporal's
	// activity.RecordHeartbeat so the worker survives long evals.
	//
	// Heartbeat ticker is keyed on subCtx — not ctx — so that if the
	// outer activity context cancels (worker shutdown, deadline) we stop
	// pumping heartbeats only when the SUBPROCESS context is also done.
	// Previously we keyed on a plain done channel which stopped the
	// heartbeat goroutine immediately on return but did nothing to
	// reflect subprocess vs activity lifetime if those diverged.
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-subCtx.Done():
				return
			case <-t.C:
				activity.RecordHeartbeat(ctx, in.CandidatePath)
			}
		}
	}()

	// Capture stderr explicitly so we still have it on context
	// cancellation (timeout) — exec.ExitError.Stderr is only populated
	// when Output() exits via a non-zero status, not when the context
	// kills the process.
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf
	stdout, runErr := cmd.Output()
	stderr := stderrBuf.Bytes()
	if exitErr, ok := runErr.(*exec.ExitError); ok && len(stderr) == 0 {
		// In the rare case where the buffer wasn't populated but
		// ExitError has its own copy, fall through to that.
		stderr = exitErr.Stderr
	}

	// Distinguish three failure modes from "evaluator ran and the
	// kernel didn't compile":
	//
	//   1. context deadline exceeded → retryable timeout (return err).
	//   2. subprocess crash / OOM / killed without context cancellation
	//      → return err with captured stderr context.
	//   3. JSON parse failure → return err with stdout/stderr snippet.
	//
	// Only when the JSON parses cleanly do we accept the evaluator's
	// verdict (Compiled / Correct) as authoritative.
	if runErr != nil {
		if errors.Is(subCtx.Err(), context.DeadlineExceeded) || errors.Is(runErr, context.DeadlineExceeded) {
			metrics.EvalTimeout()
			return nil, fmt.Errorf("EvaluateKernel: subprocess timed out after %s (target=%s): %w (stderr_tail=%s)",
				timeout, dispatchTarget, runErr, tailString(string(stderr), 1024))
		}
		if errors.Is(subCtx.Err(), context.Canceled) || errors.Is(runErr, context.Canceled) {
			// Cancellation (worker shutdown) isn't an evaluator-health
			// signal, so it's left out of the up/down gauge counters.
			return nil, fmt.Errorf("EvaluateKernel: subprocess cancelled (target=%s): %w", dispatchTarget, runErr)
		}
		if len(stdout) == 0 {
			// Subprocess died before emitting JSON — process killed, OOM,
			// missing python, etc. Surface to the workflow.
			metrics.EvalFail()
			return nil, fmt.Errorf("EvaluateKernel: subprocess failed (target=%s): %w (stderr_tail=%s)",
				dispatchTarget, runErr, tailString(string(stderr), 2048))
		}
		// runErr != nil but stdout nonempty: very unusual (run.py
		// crashed AFTER printing partial JSON). Fall through to the
		// JSON parse step, which will fail loudly with a useful error
		// rather than us masking it here.
	}

	var out KernelEvalOutput
	if err := json.Unmarshal(stdout, &out); err != nil {
		// Evaluator output is unparseable — the evaluator itself is
		// broken or returned non-JSON noise. This is NOT
		// "compiled=false"; it's "we don't know what happened".
		metrics.EvalFail()
		return nil, fmt.Errorf("EvaluateKernel: parse run.py output as JSON (target=%s): %w (stdout_tail=%s, stderr_tail=%s)",
			dispatchTarget, err,
			tailString(string(stdout), 2048),
			tailString(string(stderr), 2048))
	}

	// Even on a clean JSON parse, attach stderr tail when nonempty so
	// the workflow has compiler warnings / profile output to chain
	// into the next mutation's prompt.
	if len(stderr) > 0 {
		if out.Artifacts == nil {
			out.Artifacts = map[string]interface{}{}
		}
		out.Artifacts["stderr_tail"] = tailString(string(stderr), 4096)
	}

	// Evaluator ran to completion and emitted parseable JSON — the
	// subprocess itself is healthy regardless of the compiled/correct
	// verdict, so this is the eval_ok / evaluator_up signal.
	metrics.EvalOK()
	log.WithFields(logrus.Fields{
		"compiled": out.Compiled,
		"correct":  out.Correct,
		"speedup":  out.Speedup,
	}).Info("EvaluateKernel: done")
	return &out, nil
}

func tailString(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return "...(truncated)..." + s[len(s)-n:]
}

// buildRemoteCommand stages the local candidate file on a.RemoteHost
// via scp, returns an exec.Cmd that runs the Python evaluator over
// ssh against the staged copy, and a cleanup func that best-effort
// removes the staged file when the activity returns.
//
// The remote evaluator dir / task path / python binary are all taken
// from the input as-is: we assume the worker host and the GPU host
// share the same absolute paths for the evo repo (which is the
// pattern we use today — both check out the repo under the same
// /thearray/git/evo prefix).
func (a *KernelEvaluatorActivities) buildRemoteCommand(
	ctx context.Context,
	python string,
	pyArgs []string,
	localCandidatePath string,
) (*exec.Cmd, func(), error) {
	host := a.RemoteHost

	// Random remote tmpfile name so concurrent activity runs don't
	// step on each other. 8 bytes of entropy is plenty given the
	// short lifetime.
	var entropy [8]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return nil, nil, fmt.Errorf("entropy: %w", err)
	}
	ext := filepath.Ext(localCandidatePath)
	if ext == "" {
		ext = ".py"
	}
	remotePath := fmt.Sprintf("/tmp/evo-cand-%s%s", hex.EncodeToString(entropy[:]), ext)

	// scp the candidate up. We rely on the operator's ~/.ssh/config
	// for key/auth; no -i or BatchMode override here because the SSH
	// agent integration on the worker host is the right knob to
	// configure that.
	//
	// StrictHostKeyChecking is set to "accept-new" by default (TOFU:
	// trust on first use, fail on key change). Operators wanting fully
	// strict mode can set EVO_SSH_STRICT_HOST_KEY=yes; CI / lab
	// environments may set "no" but this defeats MITM protection and
	// is intentionally awkward to opt into. UserKnownHostsFile is
	// pinned so we don't write to a random location on Pi-style
	// minimal images.
	hostKeyMode := os.Getenv("EVO_SSH_STRICT_HOST_KEY")
	if hostKeyMode == "" {
		hostKeyMode = "accept-new"
	}
	knownHosts := os.Getenv("EVO_SSH_KNOWN_HOSTS")
	if knownHosts == "" {
		if home := os.Getenv("HOME"); home != "" {
			knownHosts = filepath.Join(home, ".ssh", "known_hosts")
		} else {
			knownHosts = "/etc/ssh/ssh_known_hosts"
		}
	}
	sshSafeOpts := []string{
		"-o", "BatchMode=yes",
		"-o", "StrictHostKeyChecking=" + hostKeyMode,
		"-o", "UserKnownHostsFile=" + knownHosts,
		"-o", "ConnectTimeout=10",
	}

	scpArgs := append([]string{"-q"}, sshSafeOpts...)
	scpArgs = append(scpArgs, localCandidatePath, host+":"+remotePath)
	scpCmd := exec.CommandContext(ctx, "scp", scpArgs...)
	scpOut, err := scpCmd.CombinedOutput()
	if err != nil {
		return nil, nil, fmt.Errorf("scp %s -> %s:%s: %w (%s)",
			localCandidatePath, host, remotePath, err, tailString(string(scpOut), 1024))
	}

	// Replace the candidate path arg in pyArgs with the remote path
	// before serializing. pyArgs[0] is the run.py path, pyArgs[1] is
	// "--candidate", pyArgs[2] is the original candidate path.
	remoteArgs := make([]string, len(pyArgs))
	copy(remoteArgs, pyArgs)
	for i := 0; i+1 < len(remoteArgs); i++ {
		if remoteArgs[i] == "--candidate" {
			remoteArgs[i+1] = remotePath
			break
		}
	}

	// Build a single shell string for ssh to execute. shellQuote is
	// conservative — every arg is single-quoted with embedded single
	// quotes escaped — so paths with spaces / unusual chars survive
	// the round trip. The cd ensures relative output paths from
	// run.py land in the evaluator dir, matching local semantics.
	dir := filepath.Dir(remoteArgs[0])
	remoteLine := "cd " + shellQuote(dir) + " && " + shellQuote(python)
	for _, a := range remoteArgs {
		remoteLine += " " + shellQuote(a)
	}

	sshArgs := append([]string{}, sshSafeOpts...)
	sshArgs = append(sshArgs, "-o", "ServerAliveInterval=30", host, remoteLine)
	cmd := exec.CommandContext(ctx, "ssh", sshArgs...)

	cleanup := func() {
		// Detached context so cleanup runs even when the parent
		// already timed out. Short window — 5s is plenty for a
		// single rm over a warm ssh connection.
		cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer ccancel()
		rmArgs := append([]string{}, sshSafeOpts...)
		rmArgs = append(rmArgs, host, "rm -f "+shellQuote(remotePath))
		rm := exec.CommandContext(cctx, "ssh", rmArgs...)
		_ = rm.Run()
	}
	return cmd, cleanup, nil
}

// shellQuote wraps s in single quotes, escaping any embedded single
// quotes by the standard '\” trick. Safe to feed into /bin/sh -c.
func shellQuote(s string) string {
	if s == "" {
		return "''"
	}
	out := make([]byte, 0, len(s)+2)
	out = append(out, '\'')
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' {
			out = append(out, []byte(`'\''`)...)
		} else {
			out = append(out, s[i])
		}
	}
	out = append(out, '\'')
	return string(out)
}
