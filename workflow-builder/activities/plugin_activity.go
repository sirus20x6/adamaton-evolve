package activities

import (
	"context"
	"fmt"
)

// PluginActivityArgs contains the input for PluginActivity.
type PluginActivityArgs struct {
	NodeName string                 `json:"node_name"`
	Input    map[string]interface{} `json:"input"`
}

// PluginActivityResult contains the output from PluginActivity.
type PluginActivityResult struct {
	Output interface{} `json:"output"`
	Error  string      `json:"error,omitempty"`
}

// PluginExecutor is the function that actually runs plugin nodes.
//
// It is wired at process startup (typically in workers/worker.go and
// cmd/workflow-ui-demo/main.go) by assigning a Dispatcher's Dispatch method:
//
//	d := executor.NewDispatcher(loader, logger)
//	d.RegisterGoFunction("FetchDiffActivity", activities.FetchDiff)
//	activities.PluginExecutor = d.Dispatch
//
// The variable lives in this package, separate from internal/executor, to
// break the import cycle (activities is referenced from workflows which is
// referenced from the executor wiring).
var PluginExecutor func(ctx context.Context, nodeName string, input map[string]interface{}) (interface{}, error)

// PluginActivity is a generic Temporal activity that dispatches to the
// appropriate executor based on the plugin node's configuration.
//
// If the executor variable hasn't been wired up at process start, the
// activity returns an actionable error pointing at the misconfiguration
// rather than panicking. Likewise, an empty NodeName is rejected up front
// so a buggy workflow doesn't end up calling Dispatch with "".
func PluginActivity(ctx context.Context, args PluginActivityArgs) (PluginActivityResult, error) {
	if args.NodeName == "" {
		err := fmt.Errorf("PluginActivity called with empty node name")
		return PluginActivityResult{Error: err.Error()}, err
	}
	if PluginExecutor == nil {
		err := fmt.Errorf("PluginActivity: PluginExecutor is not initialized; "+
			"the worker must call executor.NewDispatcher(...).Dispatch and assign it to "+
			"activities.PluginExecutor before serving (node=%q)", args.NodeName)
		return PluginActivityResult{Error: err.Error()}, err
	}

	result, err := PluginExecutor(ctx, args.NodeName, args.Input)
	if err != nil {
		return PluginActivityResult{Error: fmt.Errorf("plugin %q: %w", args.NodeName, err).Error()}, err
	}

	return PluginActivityResult{Output: result}, nil
}
