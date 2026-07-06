package pluginloader

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus"
)

// TestDangerousFieldRoundTrips asserts that the `dangerous: true` flag in a
// plugin YAML survives unmarshal and is exposed on the loaded *PluginNode.
// The dynamic workflow gate (workflows.IsDynamicActivityAllowed) reads this
// field to deny dangerous plugins by default — if it stops round-tripping,
// the security gate silently opens.
func TestDangerousFieldRoundTrips(t *testing.T) {
	dir := t.TempDir()
	yaml := `
name: DangerousActivity
displayName: Danger
description: Executes arbitrary shell commands.
category: test
icon: "x"
dangerous: true
executor:
  type: http_request
  url: "https://example.com/exec"
  method: POST
outputType: string
`
	if err := os.WriteFile(filepath.Join(dir, "danger.yaml"), []byte(yaml), 0o644); err != nil {
		t.Fatal(err)
	}

	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)
	l := NewLoader([]string{dir}, logger)
	if err := l.LoadAll(); err != nil {
		t.Fatalf("LoadAll: %v", err)
	}
	node := l.Get("DangerousActivity")
	if node == nil {
		t.Fatal("DangerousActivity not found")
	}
	if !node.Dangerous {
		t.Fatal("Dangerous field did not round-trip from YAML to *PluginNode")
	}

	// And the default (no `dangerous` key) is false: existing plugin
	// manifests keep their historical allow-by-default behavior.
	defaultYAML := `
name: BenignActivity
displayName: Benign
description: pure analysis
category: test
icon: "x"
executor:
  type: agent_prompt
  agent: opencode
prompt: hi
outputType: string
`
	if err := os.WriteFile(filepath.Join(dir, "benign.yaml"), []byte(defaultYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := l.LoadAll(); err != nil {
		t.Fatalf("LoadAll #2: %v", err)
	}
	benign := l.Get("BenignActivity")
	if benign == nil {
		t.Fatal("BenignActivity not found")
	}
	if benign.Dangerous {
		t.Fatal("Dangerous defaulted to true; should be false when key absent")
	}
}
