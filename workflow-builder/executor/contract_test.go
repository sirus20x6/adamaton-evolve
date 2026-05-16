package executor

import (
	"testing"

	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/activities"
	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/pluginloader"
)

// TestPublicAPIContract is a compile-time-style assertion that the public
// signatures other agents depend on still match what's documented:
//
//   - executor.NewDispatcher(*pluginloader.Loader, *logrus.Logger) *Dispatcher
//   - (*Dispatcher).Dispatch is assignable to activities.PluginExecutor
//
// If any of these break, this file stops compiling.
//
// Note: Dispatcher.RegisterGoFunction was removed in Pass 11. Native Go
// activities are wired through workflows/dynamic.go's static activityFuncMap
// and registered with the Temporal worker at startup, not through the
// dispatcher's runtime registry.
func TestPublicAPIContract(t *testing.T) {
	loader := pluginloader.NewLoader(nil, logrus.New())
	d := NewDispatcher(loader, logrus.New())

	// Restore the global at end of test so we don't leak state into the
	// other tests in this package.
	prev := activities.PluginExecutor
	t.Cleanup(func() { activities.PluginExecutor = prev })

	activities.PluginExecutor = d.Dispatch
}
