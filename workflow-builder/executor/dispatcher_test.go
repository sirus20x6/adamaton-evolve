package executor

import (
	"context"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/pluginloader"
)

// TestDispatcherUnknownNode confirms we get a clear error when the node name
// is missing from the loader.
func TestDispatcherUnknownNode(t *testing.T) {
	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)

	loader := pluginloader.NewLoader(nil, logger)
	d := NewDispatcher(loader, logger)

	_, err := d.Dispatch(context.Background(), "DoesNotExist", nil)
	if err == nil {
		t.Fatal("expected error for missing node, got nil")
	}
	if !strings.Contains(err.Error(), "DoesNotExist") {
		t.Fatalf("expected node name in error, got: %v", err)
	}
}

// TestDispatcherEmptyNodeName confirms an empty input fails fast.
func TestDispatcherEmptyNodeName(t *testing.T) {
	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)

	loader := pluginloader.NewLoader(nil, logger)
	d := NewDispatcher(loader, logger)

	if _, err := d.Dispatch(context.Background(), "", nil); err == nil {
		t.Fatal("expected error for empty node name")
	}
}

// TestDispatcherGoFunctionRejected confirms the dispatcher refuses to run
// go_function plugin nodes — Pass 11 removed the runtime registration API,
// so go_function plugins must be statically wired through the workflow's
// activityFuncMap and registered with the Temporal worker at startup. A
// plugin that reaches the dispatcher with executor.type = "go_function"
// gets a clear error instead of a silent broken result.
func TestDispatcherGoFunctionRejected(t *testing.T) {
	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)

	dir := t.TempDir()
	writeTempPlugin(t, dir, "x.yaml", `
name: NotWiredActivity
displayName: nope
description: x
category: test
icon: "x"
executor:
  type: go_function
  function: NotWired
outputType: string
`)
	loader := pluginloader.NewLoader([]string{dir}, logger)
	if err := loader.LoadAll(); err != nil {
		t.Fatalf("LoadAll: %v", err)
	}

	d := NewDispatcher(loader, logger)
	_, err := d.Dispatch(context.Background(), "NotWiredActivity", nil)
	if err == nil {
		t.Fatal("expected error for go_function node, got nil")
	}
	if !strings.Contains(err.Error(), "NotWired") && !strings.Contains(err.Error(), "NotWiredActivity") {
		t.Fatalf("expected function or node name in error, got: %v", err)
	}
}

// TestRegistryDuplicateRegister verifies we refuse to silently overwrite.
func TestRegistryDuplicateRegister(t *testing.T) {
	r := NewRegistry()
	stub := &HTTPExecutor{}
	if err := r.Register("http_request", stub); err == nil {
		t.Fatal("expected duplicate register to fail")
	}
}

// TestRegistryReplace confirms the explicit Replace path works.
func TestRegistryReplace(t *testing.T) {
	r := NewRegistry()
	stub := &HTTPExecutor{}
	r.Replace("http_request", stub)
	got, ok := r.Lookup("http_request")
	if !ok || got != stub {
		t.Fatal("Replace did not install stub")
	}
}

// TestDispatcherRefusesNodeWithParseErrors checks the load-time validation
// gate: a broken template marks the node as broken and the dispatcher
// refuses to run it.
func TestDispatcherRefusesNodeWithParseErrors(t *testing.T) {
	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)

	dir := t.TempDir()
	// {{.x is a syntactically invalid template.
	writeTempPlugin(t, dir, "broken.yaml", `
name: BrokenActivity
displayName: broken
description: bad template
category: test
icon: "x"
executor:
  type: agent_prompt
  agent: opencode
prompt: "{{.unterminated"
outputType: string
`)
	loader := pluginloader.NewLoader([]string{dir}, logger)
	if err := loader.LoadAll(); err != nil {
		// loader.LoadAll returns errors.Join including the template error
		// indirectly via no-nodes. The dir loaded one node successfully so
		// LoadAll itself should NOT return an error here — the template
		// failure is recorded on the node.
		t.Fatalf("LoadAll: %v", err)
	}
	n := loader.Get("BrokenActivity")
	if n == nil {
		t.Fatal("expected BrokenActivity to be loaded with parse errors")
	}
	if len(n.ParseErrors) == 0 {
		t.Fatal("expected ParseErrors to be populated")
	}

	d := NewDispatcher(loader, logger)
	_, err := d.Dispatch(context.Background(), "BrokenActivity", nil)
	if err == nil {
		t.Fatal("expected dispatch to refuse broken node")
	}
	if !strings.Contains(err.Error(), "parse error") {
		t.Fatalf("expected parse error message, got: %v", err)
	}
}

// writeTempPlugin is a small helper used by several tests in this file.
func writeTempPlugin(t *testing.T, dir, name, body string) {
	t.Helper()
	full := dir + "/" + name
	if err := writeFile(full, []byte(body)); err != nil {
		t.Fatalf("writeFile: %v", err)
	}
}
