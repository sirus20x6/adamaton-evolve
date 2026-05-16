package executor

import (
	"context"
	"fmt"
	"strings"

	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/pluginloader"
)

// Dispatcher is the single entry point that the activities package calls into
// (via the activities.PluginExecutor function variable). It looks up a node
// by name in the loader, finds the registered executor for that node's type,
// and runs it.
//
// Native Go activities (executor.type = "go_function") are NOT registered
// through the dispatcher. The four in-tree go-function plugins
// (FetchDiffActivity, SecurityCheckActivity, PerformanceCheckActivity,
// ConstCheckActivity) are dispatched via workflows/dynamic.go's
// activityFuncMap fast path, so they never reach this code path. A node
// arriving here with executor.type = go_function falls through to the
// registry's GoExecutor, which surfaces a clear error directing the operator
// to add the activity to the static activityFuncMap instead.
type Dispatcher struct {
	loader   *pluginloader.Loader
	logger   *logrus.Logger
	registry *Registry
}

// NewDispatcher constructs a dispatcher. Both loader and logger are required
// callers — pass a fresh logrus.Logger if you don't already have one. The
// dispatcher comes with a fresh executor registry; if a caller wants to swap
// in a custom one (e.g. tests injecting a stub HTTP executor) they can do so
// via Registry().
func NewDispatcher(loader *pluginloader.Loader, logger *logrus.Logger) *Dispatcher {
	if logger == nil {
		logger = logrus.New()
	}
	return &Dispatcher{
		loader:   loader,
		logger:   logger,
		registry: NewRegistry(),
	}
}

// Registry exposes the underlying executor registry so callers can replace
// or extend executors before the dispatcher is wired into PluginExecutor.
func (d *Dispatcher) Registry() *Registry {
	return d.registry
}

// Dispatch is the function plumbed into activities.PluginExecutor. It looks
// up the node, validates it, and invokes the right executor.
func (d *Dispatcher) Dispatch(ctx context.Context, nodeName string, input map[string]interface{}) (interface{}, error) {
	if d.loader == nil {
		return nil, fmt.Errorf("dispatcher has no loader configured")
	}
	if nodeName == "" {
		return nil, fmt.Errorf("dispatch called with empty node name")
	}

	node := d.loader.Get(nodeName)
	if node == nil {
		return nil, fmt.Errorf("plugin node %q not found", nodeName)
	}
	if len(node.ParseErrors) > 0 {
		return nil, fmt.Errorf("plugin node %q has %d parse error(s) recorded at load time: %s",
			nodeName, len(node.ParseErrors), strings.Join(node.ParseErrors, "; "))
	}

	execType := node.Executor.Type
	if execType == "" {
		return nil, fmt.Errorf("plugin node %q has no executor type", nodeName)
	}

	exec, ok := d.registry.Lookup(execType)
	if !ok {
		return nil, fmt.Errorf("plugin node %q has unknown executor type %q", nodeName, execType)
	}
	return exec.Execute(ctx, node, input)
}
