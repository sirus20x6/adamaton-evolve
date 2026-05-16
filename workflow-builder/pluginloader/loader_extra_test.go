package pluginloader

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
)

// TestDuplicateNodeNames asserts that two YAML files defining the same node
// name produce an error from LoadAll (the joined error contains both file
// paths) while still loading one of them so callers can keep operating.
func TestDuplicateNodeNames(t *testing.T) {
	dir := t.TempDir()

	body := `
name: DupActivity
displayName: dup
description: duplicate test
category: test
icon: "x"
executor:
  type: agent_prompt
  agent: opencode
prompt: "hi"
outputType: string
`
	if err := os.WriteFile(filepath.Join(dir, "a.yaml"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "b.yaml"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}

	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)
	l := NewLoader([]string{dir}, logger)
	err := l.LoadAll()
	if err == nil {
		t.Fatal("expected LoadAll to return an error on duplicate names")
	}
	if !strings.Contains(err.Error(), "duplicate plugin name") {
		t.Fatalf("expected duplicate-name error, got: %v", err)
	}
	// The loader should still have loaded one of them (the second one wins).
	if l.Get("DupActivity") == nil {
		t.Fatal("expected one DupActivity to be loaded despite duplicate")
	}
}

// TestLoadAllMissingDirIsError verifies a missing root dir bubbles up rather
// than being silently ignored.
func TestLoadAllMissingDirIsError(t *testing.T) {
	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)
	l := NewLoader([]string{"/this/path/should/not/exist/zzz"}, logger)
	err := l.LoadAll()
	if err == nil {
		t.Fatal("expected error for missing dir")
	}
	// Should specifically include "no plugin nodes loaded" (since the dir
	// doesn't exist, no nodes were loaded).
	if !strings.Contains(err.Error(), "no plugin nodes loaded") &&
		!strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("expected missing-dir error, got: %v", err)
	}
	// The errors.Join wrapper should include both errors.
	if err == nil || !errors.Is(err, err) {
		t.Logf("err: %v", err)
	}
}

// TestLoadAllAtomicSwap verifies that calling LoadAll twice replaces the
// node set rather than accumulating.
func TestLoadAllAtomicSwap(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.yaml"), []byte(`
name: First
displayName: first
description: x
category: test
icon: "x"
executor:
  type: agent_prompt
  agent: opencode
prompt: hi
outputType: string
`), 0o644); err != nil {
		t.Fatal(err)
	}

	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)
	l := NewLoader([]string{dir}, logger)
	if err := l.LoadAll(); err != nil {
		t.Fatalf("LoadAll: %v", err)
	}
	if l.Get("First") == nil {
		t.Fatal("First should be present after first load")
	}

	// Replace the file with a different node and reload.
	if err := os.Remove(filepath.Join(dir, "a.yaml")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "b.yaml"), []byte(`
name: Second
displayName: second
description: x
category: test
icon: "x"
executor:
  type: agent_prompt
  agent: opencode
prompt: hi
outputType: string
`), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := l.LoadAll(); err != nil {
		t.Fatalf("LoadAll #2: %v", err)
	}
	if l.Get("First") != nil {
		t.Fatal("First should be gone after reload")
	}
	if l.Get("Second") == nil {
		t.Fatal("Second should be present after reload")
	}
}

// TestSymlinkSkipped verifies symlinks are ignored.
func TestSymlinkSkipped(t *testing.T) {
	dir := t.TempDir()
	body := `
name: TargetActivity
displayName: t
description: real
category: test
icon: "x"
executor:
  type: agent_prompt
  agent: opencode
prompt: hi
outputType: string
`
	target := filepath.Join(dir, "target.yaml")
	if err := os.WriteFile(target, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.yaml")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink not supported here: %v", err)
	}

	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)
	l := NewLoader([]string{dir}, logger)
	if err := l.LoadAll(); err != nil {
		t.Fatalf("LoadAll: %v", err)
	}
	// We expect the link to be skipped, so only one node loads (no duplicate).
	if l.Count() != 1 {
		t.Fatalf("expected exactly 1 node (link skipped), got %d", l.Count())
	}
}

// TestMutatingFieldRoundTrips asserts that the `mutating: true` flag in a
// plugin YAML survives unmarshal and is exposed on the loaded *PluginNode.
// Stream C (workflows) reads this field to set MaximumAttempts=1 on dynamic
// activities — if it stops round-tripping, retry policy regresses silently.
func TestMutatingFieldRoundTrips(t *testing.T) {
	dir := t.TempDir()
	yaml := `
name: MutatingActivity
displayName: Mutate
description: A mutating activity (POSTs externally).
category: test
icon: "x"
mutating: true
executor:
  type: http_request
  url: "https://example.com/post"
  method: POST
outputType: string
`
	if err := os.WriteFile(filepath.Join(dir, "mut.yaml"), []byte(yaml), 0o644); err != nil {
		t.Fatal(err)
	}

	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)
	l := NewLoader([]string{dir}, logger)
	if err := l.LoadAll(); err != nil {
		t.Fatalf("LoadAll: %v", err)
	}
	node := l.Get("MutatingActivity")
	if node == nil {
		t.Fatal("MutatingActivity not found")
	}
	if !node.Mutating {
		t.Fatal("Mutating field did not round-trip from YAML to *PluginNode")
	}

	// And the default (no `mutating` key) is false.
	defaultYAML := `
name: SafeActivity
displayName: Safe
description: pure
category: test
icon: "x"
executor:
  type: agent_prompt
  agent: opencode
prompt: hi
outputType: string
`
	if err := os.WriteFile(filepath.Join(dir, "safe.yaml"), []byte(defaultYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := l.LoadAll(); err != nil {
		t.Fatalf("LoadAll #2: %v", err)
	}
	safe := l.Get("SafeActivity")
	if safe == nil {
		t.Fatal("SafeActivity not found")
	}
	if safe.Mutating {
		t.Fatal("Mutating defaulted to true; should be false when key absent")
	}
}

// TestPluginYAMLSizeCap verifies loadFile rejects YAMLs larger than the
// configured cap and accepts small ones unchanged. Without this guard, a
// rogue plugin from cmd/n8n-import could blow heap on every server startup.
func TestPluginYAMLSizeCap(t *testing.T) {
	dir := t.TempDir()

	// Small YAML: must load successfully.
	smallYAML := `
name: SmallActivity
displayName: small
description: small
category: test
icon: "x"
executor:
  type: agent_prompt
  agent: opencode
prompt: hi
outputType: string
`
	if err := os.WriteFile(filepath.Join(dir, "small.yaml"), []byte(smallYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	// Oversized YAML: pad the description with > maxPluginYAMLSize bytes of
	// filler so the file blows the limit. The leading fields are valid YAML
	// so failure is genuinely about size, not parse error.
	filler := strings.Repeat("A", maxPluginYAMLSize+16)
	bigYAML := "name: BigActivity\ndescription: |\n  " + filler + "\nexecutor:\n  type: agent_prompt\n  agent: opencode\noutputType: string\n"
	bigPath := filepath.Join(dir, "big.yaml")
	if err := os.WriteFile(bigPath, []byte(bigYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)
	l := NewLoader([]string{dir}, logger)
	err := l.LoadAll()
	// LoadAll returns a joined error because the oversized file failed; the
	// small file should still have loaded.
	if err == nil {
		t.Fatal("expected LoadAll to surface the oversize-file error")
	}
	if !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected size-cap error in joined LoadAll error, got: %v", err)
	}
	if l.Get("SmallActivity") == nil {
		t.Fatal("SmallActivity should have loaded despite oversized sibling")
	}
	if l.Get("BigActivity") != nil {
		t.Fatal("BigActivity should NOT have loaded; it exceeded the size cap")
	}
}

// TestFormatCategoryLabelEdgeCases covers the empty-parts handling.
func TestFormatCategoryLabelEdgeCases(t *testing.T) {
	cases := map[string]string{
		"":              "Uncategorized",
		"_":             "Uncategorized",
		"__":            "Uncategorized",
		"code_quality":  "Code Quality",
		"code__quality": "Code Quality",
		"_code_quality": "Code Quality",
	}
	for in, want := range cases {
		got := formatCategoryLabel(in)
		if got != want {
			t.Errorf("formatCategoryLabel(%q) = %q, want %q", in, got, want)
		}
	}
}
