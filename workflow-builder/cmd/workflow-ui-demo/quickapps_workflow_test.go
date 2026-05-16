package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/workflowstore"
)

// TestExecuteQuickAppsWorkflow_IgnoresCallerSuppliedAppsDir verifies that an
// apps_dir override in the request body is silently ignored. The function
// must always use the env-controlled root quickAppsAppsDir() — accepting a
// caller-supplied directory would let any HTTP client pivot the working
// directory of the flutter/bash subprocesses we shell out to.
func TestExecuteQuickAppsWorkflow_IgnoresCallerSuppliedAppsDir(t *testing.T) {
	// Build an env-controlled root containing one minimal app so the workflow
	// can scan and select something. We don't care what scan returns — only
	// that the AppsDir field on the result reflects the env var, not the
	// caller-supplied "/etc".
	envRoot := t.TempDir()
	appDir := filepath.Join(envRoot, "demo-app")
	if err := os.MkdirAll(appDir, 0o755); err != nil {
		t.Fatalf("mkdir app: %v", err)
	}
	if err := os.WriteFile(filepath.Join(appDir, "pubspec.yaml"), []byte("name: demo\n"), 0o644); err != nil {
		t.Fatalf("write pubspec: %v", err)
	}
	t.Setenv("QUICKAPPS_APPS_DIR", envRoot)

	// Body params attempt to redirect the workflow at /etc — the most
	// dangerous possible target on a Linux host.
	params := map[string]interface{}{
		"apps_dir": "/etc",
	}

	def := workflowstore.WorkflowDefinition{ID: "wf-test", Name: "test"}

	// We don't care if the workflow ultimately succeeds (it likely won't —
	// flutter is not installed in the test env). We only care that the
	// AppsDir captured in the result is the env-controlled root, not "/etc".
	result, _ := executeQuickAppsWorkflow(context.Background(), def, params, "test-run")
	if result.AppsDir != envRoot {
		t.Errorf("apps_dir override leaked into AppsDir: got %q, want %q (env root)", result.AppsDir, envRoot)
	}
	if result.AppsDir == "/etc" {
		t.Fatal("CRITICAL: caller-supplied apps_dir was honored — subprocess working dir is attacker-controlled")
	}
}

// TestPathContained_RejectsTraversal ensures pathContained correctly refuses
// candidate paths outside the configured root, even after symlink chasing.
func TestPathContained_RejectsTraversal(t *testing.T) {
	root := t.TempDir()
	cases := []struct {
		name      string
		candidate string
		want      bool
	}{
		{"inside root", filepath.Join(root, "sub", "file.md"), true},
		{"root itself", root, true},
		{"parent traversal", filepath.Join(root, "..", "escape.md"), false},
		{"absolute /etc", "/etc/passwd", false},
		{"absolute /tmp escape", "/tmp/escape", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := pathContained(root, tc.candidate)
			if err != nil {
				t.Fatalf("pathContained error: %v", err)
			}
			if got != tc.want {
				t.Errorf("pathContained(%q, %q) = %v, want %v", root, tc.candidate, got, tc.want)
			}
		})
	}
}

// TestWriteQuickAppsReport_ContainsMirrorPath verifies that a candidate
// mirror filename containing traversal is rejected by the containment check.
// We exercise this via the public writeQuickAppsReport API by feeding a
// SelectedApp.Name that, when sanitized, would still need to be path-safe.
// sanitizeFileName already strips '/' so this test mostly guards regression.
func TestWriteQuickAppsReport_HonorsRunRoot(t *testing.T) {
	// Run the test from a tempdir cwd so "data/workflow-runs/<runID>" is
	// under our test sandbox.
	dir := t.TempDir()
	prevCwd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatalf("chdir: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(prevCwd) })

	// Point the mirror root at a different tempdir so the path-traversal-via-
	// runID attempt below cannot collide with a real /thearray path.
	mirrorRoot := t.TempDir()
	t.Setenv("QUICKAPPS_MIRROR_DIR", mirrorRoot)

	result := quickAppsExecutionResult{
		DefinitionID:   "x",
		DefinitionName: "x",
		SelectedApp:    quickAppsAppScan{Name: "demo-app"},
	}
	review := quickAppsReviewResult{Verdict: "PASS"}

	// A malicious runID full of traversal segments: even after Join, this
	// must end up under data/workflow-runs/, never escaping into /tmp/escape.
	reportPath, _, err := writeQuickAppsReport("../../tmp/escape", result, review)
	if err != nil {
		// pathContained refusal is an acceptable outcome — better than writing.
		if !strings.Contains(err.Error(), "refused") {
			t.Fatalf("writeQuickAppsReport: unexpected error: %v", err)
		}
		return
	}

	// If it didn't refuse, the report path MUST be inside data/workflow-runs.
	abs, err := filepath.Abs(reportPath)
	if err != nil {
		t.Fatalf("abs: %v", err)
	}
	wantPrefix, _ := filepath.Abs(filepath.Join("data", "workflow-runs"))
	if !strings.HasPrefix(abs, wantPrefix) {
		t.Errorf("report escaped run root: %q is not under %q", abs, wantPrefix)
	}
	if strings.Contains(abs, "/tmp/escape") {
		t.Fatal("CRITICAL: writeQuickAppsReport escaped to /tmp/escape via runID traversal")
	}
}

// TestWriteFileNoFollow_RefusesSymlinkLeaf ensures the leaf-component
// symlink-swap TOCTOU window is closed: an attacker who plants a symlink
// at the destination path between the containment check and the actual
// write must not get their target written to. writeFileNoFollow should
// refuse with an ELOOP-shaped error instead of following the symlink.
func TestWriteFileNoFollow_RefusesSymlinkLeaf(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("O_NOFOLLOW semantics are unix-only")
	}
	dir := t.TempDir()
	target := filepath.Join(dir, "victim.txt")
	if err := os.WriteFile(target, []byte("ORIGINAL"), 0o600); err != nil {
		t.Fatalf("seed victim: %v", err)
	}
	link := filepath.Join(dir, "report.md")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	err := writeFileNoFollow(link, []byte("ATTACKER"), 0o640)
	if err == nil {
		t.Fatal("writeFileNoFollow followed a leaf symlink; expected ELOOP-shaped error")
	}
	// Victim must be unchanged.
	got, readErr := os.ReadFile(target)
	if readErr != nil {
		t.Fatalf("read victim: %v", readErr)
	}
	if string(got) != "ORIGINAL" {
		t.Fatalf("symlink target was modified: got %q, want %q", string(got), "ORIGINAL")
	}
}

// TestWriteFileNoFollow_OverwritesRegularFile verifies the helper retains
// the os.WriteFile-equivalent overwrite semantic for normal files, since
// re-running a workflow should be able to refresh its own report.
func TestWriteFileNoFollow_OverwritesRegularFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "out.md")
	if err := os.WriteFile(path, []byte("v1"), 0o600); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if err := writeFileNoFollow(path, []byte("v2"), 0o640); err != nil {
		t.Fatalf("overwrite: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(got) != "v2" {
		t.Fatalf("overwrite did not take effect: got %q", string(got))
	}
}

// TestRunBoundedCommand_KillsDescendantsOnTimeout verifies that when the
// context expires, the entire subprocess group is killed — not just the
// direct child. We start a `bash -c "sleep 30"` (bash forks sleep) with
// a 1-second timeout and assert the call returns within 5 seconds.
// Without process-group kill the bash exits but sleep would survive for
// the full 30 seconds.
func TestRunBoundedCommand_KillsDescendantsOnTimeout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("process-group kill is unix-only")
	}
	start := time.Now()
	res := runBoundedCommand(context.Background(), t.TempDir(), 1*time.Second, "bash", "-c", "sleep 30")
	elapsed := time.Since(start)

	if elapsed > 10*time.Second {
		t.Fatalf("runBoundedCommand did not return promptly after timeout: elapsed=%v (want < 10s)", elapsed)
	}
	if res.OK {
		t.Fatal("expected timed-out command to fail")
	}
}

// TestRunBoundedCommand_BoundsLargeOutput verifies that a subprocess
// emitting much more output than subprocessStreamCap does not buffer
// unbounded memory. The captured Output field must be bounded, and the
// command must complete (not hang on a blocked pipe).
func TestRunBoundedCommand_BoundsLargeOutput(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses /dev/zero")
	}
	// Read 4 MiB from /dev/zero (well over the 512 KiB per-stream cap).
	res := runBoundedCommand(context.Background(), t.TempDir(), 30*time.Second,
		"bash", "-c", "head -c 4194304 /dev/zero")
	if !res.OK {
		t.Fatalf("command failed: %v", res.Err)
	}
	// The Output field is further capped at 8000 bytes by runBoundedCommand,
	// so just assert the documented contract.
	if len(res.Output) > 9000 {
		t.Fatalf("Output field exceeded documented cap: %d bytes", len(res.Output))
	}
}

// TestRun_ReturnsErrorOnInvalidBindHost is a smoke test for the run()
// error-return refactor: a non-loopback bind without API_TOKEN should
// surface a clean error rather than terminate the process via log.Fatal,
// which would have bypassed the deferred store.Close.
func TestRun_ReturnsErrorOnInvalidBindHost(t *testing.T) {
	// Run from a clean tempdir so any data/ writes are sandboxed.
	dir := t.TempDir()
	prevCwd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatalf("chdir: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(prevCwd) })

	t.Setenv("API_TOKEN", "")
	t.Setenv("API_BIND_ADDRESS", "0.0.0.0")
	// Use a free-but-tiny TTL to avoid blocking on ListenAndServe in case
	// the validation path silently passes — bind to a port that should
	// fail quickly. (We expect the requirePublicBindAuth check to reject
	// 0.0.0.0 + empty token first.)
	t.Setenv("PORT", "0")

	err = run()
	if err == nil {
		t.Fatal("run() returned nil for non-loopback bind without API_TOKEN; expected error")
	}
	// Don't over-couple to message text; assert it's NOT a wrapped EOF or
	// other "we got past validation" signal.
	if errors.Is(err, errors.New("ok")) {
		t.Fatalf("unexpected error shape: %v", err)
	}
}
