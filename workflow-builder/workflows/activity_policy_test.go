package workflows

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"

	"github.com/sirus20x6/adamaton-evolve/workflow-builder/workflowstore"
)

// withDangerousLookup installs a map-backed PluginDangerousLookup for the
// duration of a test and restores the previous hook on cleanup.
func withDangerousLookup(t *testing.T, dangerous map[string]bool) {
	t.Helper()
	saved := PluginDangerousLookup
	PluginDangerousLookup = func(name string) bool { return dangerous[name] }
	t.Cleanup(func() { PluginDangerousLookup = saved })
}

// withPolicy installs a DynamicActivityPolicy for the duration of a test and
// restores the previous policy on cleanup.
func withPolicy(t *testing.T, p DynamicActivityPolicy) {
	t.Helper()
	prev := SetDynamicActivityPolicy(p)
	t.Cleanup(func() { SetDynamicActivityPolicy(prev) })
}

// TestDangerousPluginDeniedByDefault pins the deny-by-default gate: a plugin
// whose manifest declares dangerous:true is rejected from dynamic workflows
// unless the operator has explicitly opted it in.
func TestDangerousPluginDeniedByDefault(t *testing.T) {
	withDangerousLookup(t, map[string]bool{"shell_exec": true})
	withPolicy(t, DynamicActivityPolicy{})

	if IsDynamicActivityAllowed("shell_exec") {
		t.Error("dangerous plugin was allowed without an operator opt-in")
	}
	// A sibling non-dangerous plugin keeps the historical allow-by-default.
	if !IsDynamicActivityAllowed("harmless_analysis") {
		t.Error("non-dangerous plugin was denied; expected plugin-fallthrough allow")
	}
}

// TestDangerousPluginAllowedViaOptIn verifies the explicit opt-in path:
// listing the plugin in AllowedDangerousPlugins re-enables it.
func TestDangerousPluginAllowedViaOptIn(t *testing.T) {
	withDangerousLookup(t, map[string]bool{"shell_exec": true, "rm_rf": true})
	withPolicy(t, DynamicActivityPolicy{
		AllowedDangerousPlugins: map[string]bool{"shell_exec": true},
	})

	if !IsDynamicActivityAllowed("shell_exec") {
		t.Error("opted-in dangerous plugin was denied")
	}
	// The opt-in is per-plugin, not a global switch.
	if IsDynamicActivityAllowed("rm_rf") {
		t.Error("non-opted-in dangerous plugin was allowed")
	}
}

// TestNilDangerousLookupTreatsPluginsAsSafe pins the fallback for processes
// without a plugin loader (save-time validators): a nil hook keeps the
// historical plugin-fallthrough allow.
func TestNilDangerousLookupTreatsPluginsAsSafe(t *testing.T) {
	saved := PluginDangerousLookup
	PluginDangerousLookup = nil
	t.Cleanup(func() { PluginDangerousLookup = saved })
	withPolicy(t, DynamicActivityPolicy{})

	if !IsDynamicActivityAllowed("some_plugin_node_name") {
		t.Error("plugin denied with nil PluginDangerousLookup; expected allow")
	}
}

// TestExtraAllowedActivitiesOptIn verifies that a state-mutating hardcoded
// activity (in the static registry, not in the built-in allowlist) can be
// exposed via configuration instead of a rebuild.
func TestExtraAllowedActivitiesOptIn(t *testing.T) {
	withPolicy(t, DynamicActivityPolicy{})
	require.False(t, IsDynamicActivityAllowed("MergeActivity"),
		"MergeActivity must be denied under the default policy")

	withPolicy(t, DynamicActivityPolicy{
		ExtraAllowedActivities: map[string]bool{"MergeActivity": true},
	})
	require.True(t, IsDynamicActivityAllowed("MergeActivity"),
		"MergeActivity should be allowed after the operator opt-in")
	// The opt-in is per-activity.
	require.False(t, IsDynamicActivityAllowed("ApproveActivity"),
		"ApproveActivity must stay denied; opt-in is not a global switch")
}

// TestLoadDynamicActivityPolicyFromEnv verifies env parsing: comma-separated
// lists with stray whitespace and empty entries.
func TestLoadDynamicActivityPolicyFromEnv(t *testing.T) {
	prev := activityPolicy
	t.Cleanup(func() { SetDynamicActivityPolicy(prev) })

	t.Setenv(EnvExtraAllowedActivities, " MergeActivity, AddLabelActivity ,,")
	t.Setenv(EnvAllowedDangerousPlugins, "shell_exec")

	p := LoadDynamicActivityPolicyFromEnv()
	require.Equal(t, map[string]bool{"MergeActivity": true, "AddLabelActivity": true}, p.ExtraAllowedActivities)
	require.Equal(t, map[string]bool{"shell_exec": true}, p.AllowedDangerousPlugins)

	// The loaded policy is installed as the active policy.
	require.True(t, IsDynamicActivityAllowed("MergeActivity"))

	// Empty env resets to defaults-only.
	t.Setenv(EnvExtraAllowedActivities, "")
	t.Setenv(EnvAllowedDangerousPlugins, "  ")
	p = LoadDynamicActivityPolicyFromEnv()
	require.Nil(t, p.ExtraAllowedActivities)
	require.Nil(t, p.AllowedDangerousPlugins)
	require.False(t, IsDynamicActivityAllowed("MergeActivity"))
}

// TestDynamicWorkflow_DangerousPluginGate exercises the gate through the full
// workflow path: a dangerous plugin node fails the workflow when not opted
// in, and dispatches to PluginActivity when it is.
func TestDynamicWorkflow_DangerousPluginGate(t *testing.T) {
	withDangerousLookup(t, map[string]bool{"shell_exec": true})

	graph := workflowstore.GraphDef{
		Nodes: []workflowstore.NodeDef{
			{ID: "n1", Type: "activity", ActivityName: "shell_exec"},
		},
	}

	t.Run("denied without opt-in", func(t *testing.T) {
		withPolicy(t, DynamicActivityPolicy{})

		var ts dynamicSuite
		env := ts.NewTestWorkflowEnvironment()
		env.RegisterWorkflow(DynamicWorkflow)

		env.ExecuteWorkflow(DynamicWorkflow, DynamicWorkflowArgs{
			DefinitionID: "test-dangerous-denied",
			Definition:   makeDef(t, graph),
		})

		require.True(t, env.IsWorkflowCompleted())
		err := env.GetWorkflowError()
		require.Error(t, err, "expected workflow to error on dangerous plugin without opt-in")
		require.Contains(t, err.Error(), "not allowed")
	})

	t.Run("allowed with opt-in", func(t *testing.T) {
		withPolicy(t, DynamicActivityPolicy{
			AllowedDangerousPlugins: map[string]bool{"shell_exec": true},
		})

		var ts dynamicSuite
		env := ts.NewTestWorkflowEnvironment()
		env.RegisterWorkflow(DynamicWorkflow)

		var dispatched bool
		fn := func(_ context.Context, args map[string]interface{}) (map[string]interface{}, error) {
			dispatched = true
			return map[string]interface{}{"ok": true}, nil
		}
		env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: "PluginActivity"})

		env.ExecuteWorkflow(DynamicWorkflow, DynamicWorkflowArgs{
			DefinitionID: "test-dangerous-allowed",
			Definition:   makeDef(t, graph),
		})

		require.True(t, env.IsWorkflowCompleted())
		require.NoError(t, env.GetWorkflowError())
		require.True(t, dispatched, "opted-in dangerous plugin should dispatch via PluginActivity")
	})
}
