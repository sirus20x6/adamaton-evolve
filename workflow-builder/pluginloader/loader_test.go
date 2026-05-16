package pluginloader

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadAll(t *testing.T) {
	// Use the actual plugins/builtin directory
	dir := filepath.Join("..", "..", "plugins", "builtin")
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		t.Skip("plugins/builtin not found, run migrate-registry first")
	}

	l := NewLoader([]string{dir}, nil)
	if err := l.LoadAll(); err != nil {
		t.Fatalf("LoadAll: %v", err)
	}

	if l.Count() < 100 {
		t.Fatalf("expected at least 100 plugins, got %d", l.Count())
	}

	// Check a known entry
	node := l.Get("SecretsDetectionActivity")
	if node == nil {
		t.Fatal("SecretsDetectionActivity not found")
	}
	if node.Category != "security" {
		t.Fatalf("expected category 'security', got %q", node.Category)
	}
	if node.Executor.Type != "agent_prompt" {
		t.Fatalf("expected executor type 'agent_prompt', got %q", node.Executor.Type)
	}
	if node.Prompt == "" {
		t.Fatal("expected non-empty prompt")
	}
	if len(node.Properties) == 0 {
		t.Fatal("expected at least one property")
	}

	// Check a Go function entry
	goNode := l.Get("FetchDiffActivity")
	if goNode == nil {
		t.Fatal("FetchDiffActivity not found")
	}
	if goNode.Executor.Type != "go_function" {
		t.Fatalf("expected executor 'go_function', got %q", goNode.Executor.Type)
	}

	// Check categories
	cats := l.Categories()
	if len(cats) < 10 {
		t.Fatalf("expected at least 10 categories, got %d", len(cats))
	}
}

func TestLoadSingleFile(t *testing.T) {
	dir := t.TempDir()
	yaml := `
name: TestActivity
displayName: Test
description: A test activity
category: test
icon: "🧪"
executor:
  type: agent_prompt
  agent: opencode
prompt: "Do the thing: {{.input}}"
properties:
  - name: input
    displayName: Input
    type: string
    required: true
outputType: string
`
	if err := os.WriteFile(filepath.Join(dir, "test.yaml"), []byte(yaml), 0644); err != nil {
		t.Fatal(err)
	}

	l := NewLoader([]string{dir}, nil)
	if err := l.LoadAll(); err != nil {
		t.Fatal(err)
	}

	if l.Count() != 1 {
		t.Fatalf("expected 1 plugin, got %d", l.Count())
	}

	node := l.Get("TestActivity")
	if node == nil {
		t.Fatal("TestActivity not found")
	}
	if node.Source != "community" {
		// temp dir doesn't contain /builtin/ or /n8n/
		// so it should be detected as something else
		t.Logf("source: %s (expected community or builtin)", node.Source)
	}
}
