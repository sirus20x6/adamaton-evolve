package activities

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	"go.temporal.io/sdk/activity"

	"github.com/sirus20x6/adamaton-evolve/evolve/metrics"
)

// MutateInput is the per-iteration mutator payload. The workflow
// hands us the parent source + any retrieved memory snippets + the
// last evaluation's artifacts (compiler stderr, profile excerpts);
// opencode sees the bundle as files in its sandbox dir.
type MutateInput struct {
	// ParentSource is the literal Python source we're optimising.
	ParentSource string `json:"parent_source"`

	// Memory is a free-form blob (markdown by convention) staged as
	// memory.md in the sandbox. Phase 3 will populate this with
	// deepresearcher hits + evo.insights matches; Phase 2 leaves
	// it empty.
	Memory string `json:"memory,omitempty"`

	// LastArtifacts is the previous evaluation's stderr/profile text.
	// Staged as last_artifacts.txt so the model can chain on
	// compile/runtime feedback from the prior generation.
	LastArtifacts string `json:"last_artifacts,omitempty"`

	// SystemMessage is the domain-expert + hard-constraints +
	// targets template. Stored per-domain in
	// tasks/<domain>/system_message.md; the workflow reads it once
	// per run and passes it through.
	SystemMessage string `json:"system_message"`

	// Model in opencode's "provider/model" form, e.g.
	// "anthropic/claude-opus-4". Routed by the budget router upstream
	// of this activity, so the caller is what decides cost-vs-quality.
	Model string `json:"model"`

	// Hints the mutator can use without prompt engineering: e.g.,
	// {"target":"speedup","budget_seconds":120}. JSON-serialised into
	// the prompt context.
	Meta map[string]string `json:"meta,omitempty"`

	// DryRun skips the opencode invocation and returns the parent
	// source verbatim. Useful for (a) plumbing tests and (b)
	// reproducing the Phase 2.0 identity-mutator path through this
	// real codepath, so the workflow doesn't need a separate
	// SkipMutate flag.
	DryRun bool `json:"dry_run,omitempty"`
}

// MutateOutput. CandidatePath is a real filesystem path (under
// SandboxDir/candidate.py) the evaluator can read; CandidateSource
// is the same content held in memory so the workflow can persist it
// to evo.programs.source even after the sandbox is cleaned up.
type MutateOutput struct {
	CandidatePath   string                 `json:"candidate_path"`
	CandidateSource string                 `json:"candidate_source"`
	LLMMeta         map[string]interface{} `json:"llm_meta,omitempty"`
}

// MutateActivities groups MutateActivity-style methods + their config.
// OpenCodeBin defaults to "opencode" (resolved via PATH); operators
// pin a specific build (e.g., /home/sirus/.opencode/bin/opencode) via
// EVO_OPENCODE_BIN at the worker registration site.
type MutateActivities struct {
	OpenCodeBin       string
	SandboxRoot       string // parent dir under which per-call sandboxes are minted; defaults to os.TempDir().
	DefaultModel      string // fallback if MutateInput.Model is empty
	Logger            *logrus.Logger
	TimeoutPerCallSec int // soft per-call timeout (default 240s)
}

// Mutate stages the parent + memory + artifacts under a fresh
// sandbox, calls opencode, parses the JSONL event stream, and writes
// the resulting candidate to <sandbox>/candidate.py.
//
// Mutating semantics (the workflow caller pins MaximumAttempts=2 per
// the plan): one retry on transient subprocess failure, then give up
// — the workflow can sample a different parent and try again.
func (a *MutateActivities) Mutate(ctx context.Context, in MutateInput) (*MutateOutput, error) {
	log := a.Logger
	if log == nil {
		log = logrus.New()
	}
	if in.ParentSource == "" {
		return nil, errors.New("MutateActivity: parent_source required")
	}

	// Mint a per-call sandbox under SandboxRoot. The directory holds
	// {parent.py, memory.md, last_artifacts.txt, candidate.py}.
	//
	// UUID truncation uses 12 hex chars (48 random bits via uuid.New
	// → 96-bit collision space after dashes are stripped) — 8 chars
	// risked birthday collisions under bursty mutation throughput
	// (>~10k sandboxes per process lifetime).
	root := a.SandboxRoot
	if root == "" {
		root = os.TempDir()
	}
	keepSandbox := os.Getenv("EVO_MUTATE_KEEP_SANDBOX") == "1"
	sandboxID := strings.ReplaceAll(uuid.New().String(), "-", "")
	if len(sandboxID) > 12 {
		sandboxID = sandboxID[:12]
	}
	sandbox := filepath.Join(root, "evo-mutate-"+sandboxID)
	if err := os.MkdirAll(sandbox, 0o755); err != nil {
		return nil, fmt.Errorf("MutateActivity: mkdir sandbox: %w", err)
	}
	// Clean up the sandbox unless the operator has explicitly asked
	// us to keep it for debugging (EVO_MUTATE_KEEP_SANDBOX=1). The
	// candidate source is returned to the workflow as part of
	// MutateOutput, so downstream activities that need the source
	// should use that rather than reading candidate.py from disk
	// after this activity returns.
	if !keepSandbox {
		defer func() {
			if rmErr := os.RemoveAll(sandbox); rmErr != nil {
				log.WithError(rmErr).WithField("sandbox", sandbox).Warn("MutateActivity: failed to clean sandbox")
			}
		}()
	}

	parentPath := filepath.Join(sandbox, "parent.py")
	if err := os.WriteFile(parentPath, []byte(in.ParentSource), 0o644); err != nil {
		return nil, fmt.Errorf("MutateActivity: write parent.py: %w", err)
	}
	if in.Memory != "" {
		_ = os.WriteFile(filepath.Join(sandbox, "memory.md"), []byte(in.Memory), 0o644)
	}
	if in.LastArtifacts != "" {
		_ = os.WriteFile(filepath.Join(sandbox, "last_artifacts.txt"), []byte(in.LastArtifacts), 0o644)
	}

	candidatePath := filepath.Join(sandbox, "candidate.py")

	if in.DryRun {
		// Identity mutator path: candidate is the parent verbatim.
		// Useful for plumbing tests and to drive the loop through the
		// same code paths as a real mutate would.
		if err := os.WriteFile(candidatePath, []byte(in.ParentSource), 0o644); err != nil {
			return nil, fmt.Errorf("MutateActivity[dry_run]: write candidate.py: %w", err)
		}
		log.WithField("sandbox", sandbox).Info("MutateActivity: dry-run identity mutator")
		return &MutateOutput{
			CandidatePath:   candidatePath,
			CandidateSource: in.ParentSource,
			LLMMeta:         map[string]interface{}{"dry_run": true},
		}, nil
	}

	model := in.Model
	if model == "" {
		model = a.DefaultModel
	}
	if model == "" {
		return nil, errors.New("MutateActivity: no model specified and no DefaultModel configured")
	}

	bin := a.OpenCodeBin
	if bin == "" {
		bin = "opencode"
	}

	timeout := time.Duration(a.TimeoutPerCallSec) * time.Second
	if timeout <= 0 {
		timeout = 240 * time.Second
	}
	subCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	prompt := buildPrompt(in.SystemMessage, in.Meta)

	cmd := exec.CommandContext(subCtx, bin, "run",
		"--model", model,
		"--format", "json",
		prompt,
	)
	cmd.Dir = sandbox

	log.WithFields(logrus.Fields{
		"sandbox": sandbox,
		"model":   model,
		"timeout": timeout,
	}).Info("MutateActivity: invoking opencode")

	// Heartbeat while opencode runs. Bound to subCtx so the heartbeat
	// stops the moment the subprocess deadline fires — otherwise an
	// outer ctx that outlives subCtx would keep pinging Temporal for a
	// process that's already been killed.
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-subCtx.Done():
				return
			case <-t.C:
				activity.RecordHeartbeat(subCtx, sandbox)
			}
		}
	}()

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		// Count only real mutation outcomes (opencode invoked and
		// failed). Earlier returns are input-validation / setup errors,
		// not a mutator producing a bad candidate, so they're excluded.
		metrics.MutateFail()
		return nil, fmt.Errorf("MutateActivity: opencode failed: %w; stderr=%s", err, tailString(stderr.String(), 2048))
	}

	candidate, llmMeta, err := extractCandidate(stdout.Bytes(), candidatePath)
	if err != nil {
		metrics.MutateFail()
		return nil, fmt.Errorf("MutateActivity: extract candidate: %w; stderr=%s", err, tailString(stderr.String(), 2048))
	}

	if err := os.WriteFile(candidatePath, []byte(candidate), 0o644); err != nil {
		metrics.MutateFail()
		return nil, fmt.Errorf("MutateActivity: write candidate.py: %w", err)
	}

	metrics.MutateOK()
	return &MutateOutput{
		CandidatePath:   candidatePath,
		CandidateSource: candidate,
		LLMMeta:         llmMeta,
	}, nil
}

// buildPrompt is the user-message body opencode sees. The system
// message is conventionally configured at the opencode project level
// (.opencode/opencode.json or per-agent config), but we also restate
// it here so it's reproducible from the activity input alone.
func buildPrompt(systemMessage string, meta map[string]string) string {
	var b strings.Builder
	if systemMessage != "" {
		b.WriteString(systemMessage)
		b.WriteString("\n\n")
	}
	b.WriteString("Files in the current directory:\n")
	b.WriteString("- parent.py: the program to optimise.\n")
	b.WriteString("- memory.md (optional): relevant prior insights and lore.\n")
	b.WriteString("- last_artifacts.txt (optional): compiler/profile feedback from the previous attempt.\n\n")
	if len(meta) > 0 {
		if m, err := json.Marshal(meta); err == nil {
			b.WriteString("Constraints / hints: ")
			b.Write(m)
			b.WriteString("\n\n")
		}
	}
	b.WriteString("Write the optimised version to candidate.py using the write tool. The candidate must keep the same input-output behaviour as parent.py. Respond with the file written, nothing else.")
	return b.String()
}

// extractCandidate parses opencode's JSON event stream looking for
// the candidate source. Strategy:
//
//  1. Find the latest `tool_use` event with tool=="write" and path
//     pointing at candidate.py (or any file under candidate.* if the
//     model renamed). Take its body content.
//
//  2. Fall back: take the concatenated final text-block, look for a
//     ``` fenced code block, and use its contents.
//
// expectedPath is the absolute candidate.py path we asked for; if the
// model wrote there directly we can also just read the file off disk
// after the subprocess exits. The dual-path logic exists because
// opencode releases have shifted between (a) writing files itself and
// (b) emitting code in text — handling both keeps this resilient.
func extractCandidate(stdout []byte, expectedPath string) (string, map[string]interface{}, error) {
	type part struct {
		Type    string                 `json:"type"`
		Tool    string                 `json:"tool"`
		Path    string                 `json:"path"`
		Content string                 `json:"content"`
		Text    string                 `json:"text"`
		Extra   map[string]interface{} `json:"-"`
	}
	type event struct {
		Type      string          `json:"type"`
		SessionID string          `json:"sessionID"`
		Part      json.RawMessage `json:"part"`
	}

	var lastWriteBody string
	var lastWritePath string
	var textBuf bytes.Buffer
	meta := map[string]interface{}{}

	sc := bufio.NewScanner(bytes.NewReader(stdout))
	sc.Buffer(make([]byte, 1<<20), 16<<20) // tolerate big payloads
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var ev event
		if err := json.Unmarshal(line, &ev); err != nil {
			continue
		}
		var p part
		if err := json.Unmarshal(ev.Part, &p); err != nil {
			continue
		}
		switch {
		case ev.Type == "tool_use" && p.Tool == "write":
			lastWritePath = p.Path
			lastWriteBody = p.Content
		case ev.Type == "text" && p.Text != "":
			textBuf.WriteString(p.Text)
			textBuf.WriteString("\n")
		}
	}
	meta["candidate_via_write_tool"] = lastWriteBody != ""
	meta["last_write_path"] = lastWritePath

	// Path (1) — write tool capture
	if lastWriteBody != "" {
		return lastWriteBody, meta, nil
	}

	// Path (1a) — the model wrote to disk and we missed the event;
	// read directly from candidate.py if it exists.
	if data, err := os.ReadFile(expectedPath); err == nil && len(data) > 0 {
		meta["candidate_via_disk_read"] = true
		return string(data), meta, nil
	}

	// Path (2) — text-block code fence extraction
	if textBuf.Len() == 0 {
		return "", meta, errors.New("no write tool event and no text output")
	}
	body := textBuf.String()
	if extracted := extractFencedCode(body); extracted != "" {
		meta["candidate_via_text_fence"] = true
		return extracted, meta, nil
	}

	return "", meta, errors.New("no fenced code block in text output")
}

var fenceRe = regexp.MustCompile("(?s)```(?:python|py)?\\n(.+?)\\n```")

func extractFencedCode(s string) string {
	matches := fenceRe.FindAllStringSubmatch(s, -1)
	if len(matches) == 0 {
		return ""
	}
	// Take the LAST fenced block — when models think out loud, the
	// final block is typically the final answer.
	return matches[len(matches)-1][1]
}
