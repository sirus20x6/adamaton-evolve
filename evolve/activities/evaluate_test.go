package activities

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fakePython writes an executable that ignores its args and prints the given
// stdout, then exits with the given code. This fakes the evaluator
// subprocess (run.py) boundary so EvaluateKernel can be tested without a GPU.
func fakePython(t *testing.T, stdout string, exit int) (dir, bin string) {
	t.Helper()
	dir = t.TempDir()
	// run.py just needs to exist as a path arg; the fake python ignores it.
	if err := os.WriteFile(filepath.Join(dir, "run.py"), []byte("# placeholder\n"), 0o644); err != nil {
		t.Fatalf("write run.py: %v", err)
	}
	bin = filepath.Join(dir, "fakepython")
	script := "#!/bin/sh\n" +
		"printf '%s' '" + strings.ReplaceAll(stdout, "'", `'\''`) + "'\n" +
		"exit " + itoa(exit) + "\n"
	if err := writeExecutable(t, bin, script); err != nil {
		t.Fatalf("write fakepython: %v", err)
	}
	return dir, bin
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	neg := i < 0
	if neg {
		i = -i
	}
	var b []byte
	for i > 0 {
		b = append([]byte{byte('0' + i%10)}, b...)
		i /= 10
	}
	if neg {
		b = append([]byte{'-'}, b...)
	}
	return string(b)
}

func TestEvaluateKernel_RequiresPaths(t *testing.T) {
	a := &KernelEvaluatorActivities{Logger: quietLogger()}
	if _, err := a.EvaluateKernel(context.Background(), KernelEvalInput{}); err == nil {
		t.Fatal("expected error for missing paths")
	}
}

func TestEvaluateKernel_ParsesEvaluatorJSON(t *testing.T) {
	dir, bin := fakePython(t, `{"compiled":true,"correct":true,"speedup":1.5,"metrics":{},"artifacts":{}}`, 0)
	a := &KernelEvaluatorActivities{
		DefaultEvaluatorDir: dir,
		DefaultPythonBin:    bin,
		Logger:              quietLogger(),
	}
	out, err := a.EvaluateKernel(context.Background(), KernelEvalInput{
		CandidatePath: filepath.Join(dir, "cand.py"),
		TaskPath:      filepath.Join(dir, "task.py"),
	})
	if err != nil {
		t.Fatalf("EvaluateKernel: %v", err)
	}
	if !out.Compiled || !out.Correct {
		t.Fatalf("expected compiled+correct, got %+v", out)
	}
	if out.Speedup == nil || *out.Speedup != 1.5 {
		t.Fatalf("speedup = %v, want 1.5", out.Speedup)
	}
}

func TestEvaluateKernel_SubprocessFailureSurfaces(t *testing.T) {
	// Exit non-zero with no stdout → "subprocess failed".
	dir, bin := fakePython(t, "", 3)
	a := &KernelEvaluatorActivities{
		DefaultEvaluatorDir: dir,
		DefaultPythonBin:    bin,
		Logger:              quietLogger(),
	}
	_, err := a.EvaluateKernel(context.Background(), KernelEvalInput{
		CandidatePath: filepath.Join(dir, "cand.py"),
		TaskPath:      filepath.Join(dir, "task.py"),
	})
	if err == nil || !strings.Contains(err.Error(), "subprocess failed") {
		t.Fatalf("expected subprocess-failed error, got %v", err)
	}
}

func TestEvaluateKernel_UnparseableOutputErrors(t *testing.T) {
	dir, bin := fakePython(t, "this is not json", 0)
	a := &KernelEvaluatorActivities{
		DefaultEvaluatorDir: dir,
		DefaultPythonBin:    bin,
		Logger:              quietLogger(),
	}
	_, err := a.EvaluateKernel(context.Background(), KernelEvalInput{
		CandidatePath: filepath.Join(dir, "cand.py"),
		TaskPath:      filepath.Join(dir, "task.py"),
	})
	if err == nil || !strings.Contains(err.Error(), "parse run.py output") {
		t.Fatalf("expected JSON-parse error, got %v", err)
	}
}

func TestEvaluateKernel_StderrTailAttached(t *testing.T) {
	// Print JSON to stdout AND noise to stderr; expect stderr_tail in artifacts.
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "run.py"), []byte("#\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, "fakepython")
	script := "#!/bin/sh\n" +
		"echo 'warning: spilled' >&2\n" +
		`printf '%s' '{"compiled":true,"correct":false,"speedup":null,"metrics":{},"artifacts":{}}'` + "\n"
	if err := writeExecutable(t, bin, script); err != nil {
		t.Fatal(err)
	}
	a := &KernelEvaluatorActivities{DefaultEvaluatorDir: dir, DefaultPythonBin: bin, Logger: quietLogger()}
	out, err := a.EvaluateKernel(context.Background(), KernelEvalInput{
		CandidatePath: filepath.Join(dir, "cand.py"),
		TaskPath:      filepath.Join(dir, "task.py"),
	})
	if err != nil {
		t.Fatalf("EvaluateKernel: %v", err)
	}
	tail, _ := out.Artifacts["stderr_tail"].(string)
	if !strings.Contains(tail, "spilled") {
		t.Fatalf("expected stderr_tail to contain warning, got %q", tail)
	}
}

func TestShellQuote(t *testing.T) {
	cases := map[string]string{
		"":           "''",
		"plain":      "'plain'",
		"with space": "'with space'",
		"it's":       `'it'\''s'`,
		"/a/b-c.py":  "'/a/b-c.py'",
	}
	for in, want := range cases {
		if got := shellQuote(in); got != want {
			t.Errorf("shellQuote(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestTailString(t *testing.T) {
	if got := tailString("short", 100); got != "short" {
		t.Fatalf("short string altered: %q", got)
	}
	long := strings.Repeat("x", 50)
	got := tailString(long, 10)
	if !strings.HasPrefix(got, "...(truncated)...") {
		t.Fatalf("expected truncation prefix, got %q", got)
	}
	if !strings.HasSuffix(got, strings.Repeat("x", 10)) {
		t.Fatalf("expected last 10 chars, got %q", got)
	}
}
