package activities

import (
	"context"
	"strings"
	"testing"
)

func TestMutate_DryRunReturnsParentVerbatim(t *testing.T) {
	a := &MutateActivities{Logger: quietLogger(), SandboxRoot: t.TempDir()}
	const parent = "def f():\n    return 1\n"
	out, err := a.Mutate(context.Background(), MutateInput{
		ParentSource: parent,
		DryRun:       true,
	})
	if err != nil {
		t.Fatalf("Mutate dry-run: %v", err)
	}
	if out.CandidateSource != parent {
		t.Fatalf("dry-run candidate = %q, want parent %q", out.CandidateSource, parent)
	}
	if out.CandidatePath == "" {
		t.Fatal("dry-run candidate path empty")
	}
	if dry, _ := out.LLMMeta["dry_run"].(bool); !dry {
		t.Fatalf("dry-run meta not set: %+v", out.LLMMeta)
	}
}

func TestMutate_RequiresParentSource(t *testing.T) {
	a := &MutateActivities{Logger: quietLogger(), SandboxRoot: t.TempDir()}
	if _, err := a.Mutate(context.Background(), MutateInput{}); err == nil {
		t.Fatal("expected error for empty parent_source")
	}
}

func TestMutate_RequiresModelWhenNotDryRun(t *testing.T) {
	a := &MutateActivities{Logger: quietLogger(), SandboxRoot: t.TempDir()}
	_, err := a.Mutate(context.Background(), MutateInput{ParentSource: "x=1"})
	if err == nil || !strings.Contains(err.Error(), "no model") {
		t.Fatalf("expected no-model error, got %v", err)
	}
}

func TestMutate_ViaFakeOpenCode(t *testing.T) {
	const candidate = "def f():\n    return 42\n"
	bin := writeFakeOpenCode(t, candidate)
	a := &MutateActivities{
		OpenCodeBin:  bin,
		DefaultModel: "fake/model",
		Logger:       quietLogger(),
		SandboxRoot:  t.TempDir(),
	}
	out, err := a.Mutate(context.Background(), MutateInput{
		ParentSource:  "def f():\n    return 1\n",
		SystemMessage: "optimise",
	})
	if err != nil {
		t.Fatalf("Mutate via fake opencode: %v", err)
	}
	if out.CandidateSource != candidate {
		t.Fatalf("candidate = %q, want %q", out.CandidateSource, candidate)
	}
	if via, _ := out.LLMMeta["candidate_via_write_tool"].(bool); !via {
		t.Fatalf("expected candidate_via_write_tool=true, meta=%+v", out.LLMMeta)
	}
}

func TestMutate_FakeOpenCodeNonZeroExitFails(t *testing.T) {
	dir := t.TempDir()
	bin := dir + "/boom"
	if err := writeExecutable(t, bin, "#!/bin/sh\necho 'kaboom' >&2\nexit 7\n"); err != nil {
		t.Fatalf("write boom: %v", err)
	}
	a := &MutateActivities{
		OpenCodeBin:  bin,
		DefaultModel: "fake/model",
		Logger:       quietLogger(),
		SandboxRoot:  dir,
	}
	_, err := a.Mutate(context.Background(), MutateInput{
		ParentSource:  "x=1",
		SystemMessage: "go",
	})
	if err == nil || !strings.Contains(err.Error(), "opencode failed") {
		t.Fatalf("expected opencode-failed error, got %v", err)
	}
}

func TestExtractCandidate_WriteToolEvent(t *testing.T) {
	stream := `{"type":"tool_use","part":{"type":"tool_use","tool":"write","path":"candidate.py","content":"print(1)"}}`
	got, meta, err := extractCandidate([]byte(stream), "/nonexistent/candidate.py")
	if err != nil {
		t.Fatalf("extractCandidate: %v", err)
	}
	if got != "print(1)" {
		t.Fatalf("got %q", got)
	}
	if via, _ := meta["candidate_via_write_tool"].(bool); !via {
		t.Fatalf("expected write-tool meta, got %+v", meta)
	}
}

func TestExtractCandidate_TextFenceFallback(t *testing.T) {
	stream := "{\"type\":\"text\",\"part\":{\"type\":\"text\",\"text\":\"here:\\n```python\\nx = 2\\n```\"}}"
	got, meta, err := extractCandidate([]byte(stream), "/nonexistent/candidate.py")
	if err != nil {
		t.Fatalf("extractCandidate: %v", err)
	}
	if got != "x = 2" {
		t.Fatalf("got %q, want 'x = 2'", got)
	}
	if via, _ := meta["candidate_via_text_fence"].(bool); !via {
		t.Fatalf("expected text-fence meta, got %+v", meta)
	}
}

func TestExtractCandidate_NoCandidateErrors(t *testing.T) {
	if _, _, err := extractCandidate([]byte("not json\n"), "/nonexistent"); err == nil {
		t.Fatal("expected error when no candidate present")
	}
}

func TestExtractFencedCode_TakesLastBlock(t *testing.T) {
	s := "```python\nfirst = 1\n```\nblah\n```python\nlast = 2\n```"
	if got := extractFencedCode(s); got != "last = 2" {
		t.Fatalf("got %q, want 'last = 2'", got)
	}
	if got := extractFencedCode("no fences here"); got != "" {
		t.Fatalf("expected empty for no fence, got %q", got)
	}
}

func TestBuildPrompt_IncludesSystemAndMeta(t *testing.T) {
	p := buildPrompt("SYS-MSG", map[string]string{"target": "speedup"})
	if !strings.Contains(p, "SYS-MSG") {
		t.Error("prompt missing system message")
	}
	if !strings.Contains(p, "speedup") {
		t.Error("prompt missing meta hint")
	}
	if !strings.Contains(p, "candidate.py") {
		t.Error("prompt missing candidate.py instruction")
	}
}
