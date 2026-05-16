package executor

import (
	"context"

	"github.com/sirus20x6/adamomaton-core/executor/cli"
	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/pluginloader"
)

// CLIPlugin wraps cli.CLIExecutor with the plugin-graph Execute surface
// required by Executor (executor.go).
//
// cli.CLIExecutor itself lives in core/ so delegator can depend on it
// without depending on workflow-builder. The Execute(*PluginNode,
// input-map) shape is workflow-builder-specific (it knows about
// PluginNode), so it stays here as a thin adapter that delegates to
// RunAgent.
type CLIPlugin struct {
	*cli.CLIExecutor
}

// Compile-time check.
var _ Executor = (*CLIPlugin)(nil)

// Execute satisfies Executor for plugin-driven invocation. It pulls the
// agent name from node.Executor.Agent and passes through input fields
// "prompt", "working_dir", "model", "timeout_seconds".
func (c *CLIPlugin) Execute(ctx context.Context, node *pluginloader.PluginNode, input map[string]interface{}) (interface{}, error) {
	agent := node.Executor.Agent
	if agent == "" {
		if v, ok := input["agent"].(string); ok {
			agent = v
		}
	}
	in := cli.CLIInput{
		Prompt:     stringField(input, "prompt"),
		WorkingDir: stringField(input, "working_dir"),
		Model:      stringField(input, "model"),
		Timeout:    intField(input, "timeout_seconds"),
	}
	out, err := c.RunAgent(ctx, agent, in)
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{
		"output":    out.Parsed,
		"exit_code": out.Raw.ExitCode,
		"timed_out": out.Raw.TimedOut,
	}, nil
}

// stringField pulls a string from an input map, returning "" if absent
// or wrong type.
func stringField(m map[string]interface{}, key string) string {
	v, _ := m[key].(string)
	return v
}

// intField pulls an int from an input map. Accepts JSON-decoded numbers
// (float64) and explicit ints.
func intField(m map[string]interface{}, key string) int {
	switch v := m[key].(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	}
	return 0
}
