package executor

import (
	"context"
	"fmt"

	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/pluginloader"
)

// GoExecutor is a stub implementation kept for backward compatibility with
// the executor registry. The dispatcher and the four in-tree go-function
// activities (FetchDiffActivity, SecurityCheckActivity,
// PerformanceCheckActivity, ConstCheckActivity) bypass this executor
// entirely — they're dispatched via workflows/dynamic.go's static
// activityFuncMap.
//
// Plugin YAMLs declaring executor.type = "go_function" with a name not in
// activityFuncMap have no way to reach a real Go function; this executor
// returns a clear error directing the operator to add the binding to the
// static map and rebuild the worker.
type GoExecutor struct{}

// Compile-time check that *GoExecutor satisfies Executor. Catches
// signature drift if the interface changes.
var _ Executor = (*GoExecutor)(nil)

// Execute returns an error explaining that go_function plugin nodes must be
// registered as static Temporal activities, not at runtime through the
// dispatcher. This is a deliberate downgrade from the previous in-memory
// registration API: it forced operators to think they could "register" a Go
// function from a YAML file, but the Temporal worker only recognizes
// activities registered at startup via worker.RegisterActivity. The fast
// path in workflows/dynamic.go's activityFuncMap covers the in-tree usage;
// adding a new go_function binding requires editing that map and rebuilding.
func (e *GoExecutor) Execute(ctx context.Context, node *pluginloader.PluginNode, input map[string]interface{}) (interface{}, error) {
	funcName := node.Executor.Function
	if funcName == "" {
		funcName = node.Name
	}
	return nil, fmt.Errorf(
		"go_function plugin %q (function=%q) cannot be executed via the dispatcher: "+
			"native Go activities must be added to workflows/dynamic.go's activityFuncMap "+
			"and registered with the Temporal worker at startup",
		node.Name, funcName)
}

// DefaultGoExecutor is the global Go function executor stub used by the
// default registry. Its Execute method returns a clear error so operators
// know go_function plugin nodes need a static binding.
var DefaultGoExecutor = &GoExecutor{}
