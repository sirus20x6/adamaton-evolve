package main

import (
	"context"
	"sync"

	"github.com/sirupsen/logrus"
	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/activities"
	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/executor"
	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/pluginloader"
)

// wireOnce guards wirePluginExecutor so a second call (from a test, a
// hot-reload, or a misconfigured caller) does not silently replace the
// global activities.PluginExecutor binding mid-run.
var wireOnce sync.Once

// wirePluginExecutor builds a Dispatcher and assigns it to
// activities.PluginExecutor.
//
// Native go_function bindings are NOT registered through the dispatcher.
// The four in-tree go-function plugins (FetchDiffActivity,
// SecurityCheckActivity, PerformanceCheckActivity, ConstCheckActivity) are
// dispatched via the workflows/dynamic.go fast path through activityFuncMap.
// Anything else with executor.type = go_function is unsupported and will
// surface a clear error from the dispatcher.
//
// The function is idempotent: only the first invocation wires the executor.
// Subsequent calls are no-ops.
func wirePluginExecutor(loader *pluginloader.Loader, logger *logrus.Logger) {
	wireOnce.Do(func() {
		dispatcher := executor.NewDispatcher(loader, logger)
		activities.PluginExecutor = func(ctx context.Context, nodeName string, input map[string]interface{}) (interface{}, error) {
			return dispatcher.Dispatch(ctx, nodeName, input)
		}
	})
}
