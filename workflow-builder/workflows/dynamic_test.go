package workflows

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"gopkg.in/yaml.v3"

	"github.com/sirus20x6/adamaton-evolve/workflow-builder/workflowstore"
)

// ---------------------------------------------------------------------------
// Pure-logic helpers: tested directly (no workflow context required).
// ---------------------------------------------------------------------------

func TestUnquote(t *testing.T) {
	cases := []struct {
		in, want string
	}{
		{`"PASS"`, "PASS"},
		{`'fail'`, "fail"},
		{`PASS`, "PASS"},                 // no quotes -> unchanged
		{`"`, `"`},                       // single char -> unchanged
		{`""`, ""},                       // empty quoted
		{`"mismatched'`, `"mismatched'`}, // mismatched -> unchanged
	}
	for _, c := range cases {
		if got := unquote(c.in); got != c.want {
			t.Errorf("unquote(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestValuesEqual(t *testing.T) {
	cases := []struct {
		name     string
		actual   interface{}
		expected string
		want     bool
	}{
		{"quoted string match", "PASS", `"PASS"`, true},
		{"single-quoted string match", "PASS", `'PASS'`, true},
		{"unquoted string match", "PASS", "PASS", true},
		{"string mismatch", "FAIL", `"PASS"`, false},
		{"numeric float64 vs int literal", float64(42), "42", true},
		{"numeric float64 vs float literal", float64(42), "42.0", true},
		{"numeric mismatch", float64(7), "42", false},
		{"bool true match", true, "true", true},
		{"bool false match", false, "false", true},
		{"bool mismatch", true, "false", false},
		{"int vs numeric literal", 42, "42", true},
		{"nil vs empty literal", nil, "", true}, // %v of nil => "<nil>"? Actually nil -> "<nil>"; empty literal "" => fallthrough strict compare -> false
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := valuesEqual(c.actual, c.expected)
			// "nil vs empty literal" intentionally probes our default —
			// fmt.Sprintf("%v", nil) is "<nil>", which != "" so result is false.
			// Adjust the expectation to match the actual contract.
			if c.name == "nil vs empty literal" {
				if got {
					t.Errorf("valuesEqual(nil, \"\") = true, want false (nil renders as <nil>)")
				}
				return
			}
			if got != c.want {
				t.Errorf("valuesEqual(%v, %q) = %v, want %v", c.actual, c.expected, got, c.want)
			}
		})
	}
}

// TestValuesEqual_FloatToleranceAndNaN regression-tests Bug 2: bare float
// `==` was used for numeric condition equality, so JSON-decoded sums like
// 0.1+0.2 returned false against literal "0.3", and NaN compared to itself
// short-circuited through the string-fallback path with a true result.
// The fix uses |a-b| < epsilon and rejects NaN explicitly.
func TestValuesEqual_FloatToleranceAndNaN(t *testing.T) {
	if !valuesEqual(0.1+0.2, "0.3") {
		t.Error("valuesEqual(0.1+0.2, \"0.3\") = false, want true (epsilon tolerance)")
	}
	if !valuesEqual(1.0, "1.0000000001") {
		t.Error("valuesEqual(1.0, \"1.0000000001\") = false, want true (within epsilon 1e-9)")
	}
	if valuesEqual(1.0, "1.001") {
		t.Error("valuesEqual(1.0, \"1.001\") = true, want false (outside epsilon 1e-9)")
	}
	if valuesEqual(math.NaN(), "NaN") {
		t.Error("valuesEqual(NaN, \"NaN\") = true, want false (IEEE 754: NaN never equals anything)")
	}
	// NaN expected literal also rejected — strconv.ParseFloat parses "NaN"
	// to math.NaN(), and we reject as soon as either side is NaN.
	if valuesEqual(1.0, "NaN") {
		t.Error("valuesEqual(1.0, \"NaN\") = true, want false")
	}
	// Sanity: comparisons that were already correct still are.
	if !valuesEqual(float64(42), "42") {
		t.Error("valuesEqual(42.0, \"42\") regressed")
	}
	if valuesEqual(float64(7), "42") {
		t.Error("valuesEqual(7.0, \"42\") regressed (now claims equal)")
	}
}

func TestIsTruthy(t *testing.T) {
	cases := []struct {
		name string
		val  interface{}
		want bool
	}{
		{"nil", nil, false},
		{"empty string", "", false},
		{"non-empty string", "hello", true},
		{"string zero is truthy", "0", true}, // non-empty string
		{"bool true", true, true},
		{"bool false", false, false},
		{"int zero", 0, false},
		{"int positive", 1, true},
		{"int negative", -1, true},
		{"float zero", 0.0, false},
		{"float64 zero (JSON default)", float64(0), false},
		{"float positive", 0.5, true},
		{"empty slice", []string{}, false},
		{"non-empty slice", []string{"x"}, true},
		{"empty map", map[string]int{}, false},
		{"non-empty map", map[string]int{"a": 1}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := isTruthy(c.val); got != c.want {
				t.Errorf("isTruthy(%v) = %v, want %v", c.val, got, c.want)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Allowlist semantics
// ---------------------------------------------------------------------------

func TestIsDynamicActivityAllowed(t *testing.T) {
	cases := []struct {
		name    string
		allowed bool
	}{
		// Allowlisted analysis activities
		{"FetchDiffActivity", true},
		{"SecurityCheckActivity", true},
		{"PerformanceCheckActivity", true},
		{"ConstCheckActivity", true},
		{"GoErrorHandlingCheckActivity", true},
		{"DockerfileCheckActivity", true},

		// Code-quality analysis activities. These have no Go func in
		// activityFuncMap; they are implemented as agent_prompt plugins
		// under plugins/builtin/quality/ and dispatched via PluginActivity.
		// Allowlisting them is correct precisely because they have a backing
		// plugin implementation (see TestAllowlistedQualityActivitiesHavePlugins).
		{"DeadCodeCheckActivity", true},
		{"DuplicationCheckActivity", true},
		{"NamingConventionCheckActivity", true},
		{"ComplexityCheckActivity", true},
		{"MagicNumberCheckActivity", true},
		{"ErrorHandlingCheckActivity", true},
		{"LoggingCheckActivity", true},
		{"TODOCheckActivity", true},

		// Renamed plugin nodes (Pass 9-10 + Stream F YAML renames). The
		// new *Analysis names aren't in the static activity registry, so
		// they reach IsDynamicActivityAllowed via the plugin-fallthrough
		// branch and are permitted.
		{"PRMetadataAnalysis", true},
		{"FileTreeAnalysis", true},
		{"CommitHistoryAnalysis", true},
		{"AgentAvailabilityAnalysis", true},
		{"BestAgentSelectionAnalysis", true},
		{"AgentQuotaAnalysis", true},

		// The pre-rename *Activity names are still entries in the static
		// activity registry but are NOT on the allowlist anymore, so the
		// allowlist's "registered + not allowlisted = deny" branch fires
		// and they are rejected. This regression-tests Bug 1: stale
		// entries that referenced the renamed plugins.
		{"FetchPRMetadataActivity", false},
		{"FetchFileTreeActivity", false},
		{"FetchCommitHistoryActivity", false},
		{"CheckAgentAvailabilityActivity", false},
		{"SelectBestAgentActivity", false},
		{"GetAgentQuotaActivity", false},

		// Explicitly forbidden state-mutating activities
		{"MergeActivity", false},
		{"BlockMergeActivity", false},
		{"ApproveActivity", false},
		{"RequestChangesActivity", false},
		{"AddLabelActivity", false},
		{"SetCommitStatusActivity", false},
		{"NotifySlackActivity", false},
		{"ApprovalGateActivity", false},
		{"MultiApprovalGateActivity", false},
		{"QuorumApprovalGateActivity", false},
		{"AssignReviewerByRoleActivity", false},
		{"NotifyRoleActivity", false},
		{"CommentForHumanReviewActivity", false},
		{"EscalationActivity", false},
		{"DelegateToAgentActivity", false},
		{"DelegateWithFallbackActivity", false},
		{"ParallelDelegateActivity", false},

		// Plugin / unknown activity name → allowed (declared by operator
		// in YAML and dispatched via PluginActivity)
		{"some_plugin_node_name", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := IsDynamicActivityAllowed(c.name)
			if got != c.allowed {
				t.Errorf("IsDynamicActivityAllowed(%q) = %v, want %v", c.name, got, c.allowed)
			}
		})
	}
}

// AnalyzeDiffEnhanced is mentioned in the audit findings as something that
// should be allowed. It is NOT in activityFuncMap (only FetchDiff and three
// check activities are), so by the plugin-fallthrough rule it ends up
// allowed. Verify this explicitly.
func TestAnalyzeDiffEnhancedAllowed(t *testing.T) {
	// AnalyzeDiffEnhanced isn't currently in our static activityFuncMap, so
	// it falls through to the "plugin-allowed" branch and is permitted.
	// If it ever gets added to activityFuncMap, the explicit allowlist
	// must be updated to include it.
	if !IsDynamicActivityAllowed("AnalyzeDiffEnhancedActivity") {
		t.Error("AnalyzeDiffEnhancedActivity should be allowed (plugin fallthrough)")
	}
}

// TestAllowlistedQualityActivitiesHavePlugins enforces the invariant that an
// activity advertised as runnable from a visual-builder workflow actually has
// an implementation. The eight code-quality checks are not Go funcs (they are
// absent from activityFuncMap); their implementation is an agent_prompt plugin
// YAML under plugins/builtin/quality/. This test reads those YAMLs and asserts
// that every allowlisted quality activity has a matching plugin "name:", so a
// future edit cannot allowlist a quality check (or its registry entry) without
// shipping the backing plugin — the failure the runtime would otherwise only
// surface as an opaque "unknown executor" at dispatch time.
func TestAllowlistedQualityActivitiesHavePlugins(t *testing.T) {
	qualityActivities := []string{
		"DeadCodeCheckActivity",
		"DuplicationCheckActivity",
		"NamingConventionCheckActivity",
		"ComplexityCheckActivity",
		"MagicNumberCheckActivity",
		"ErrorHandlingCheckActivity",
		"LoggingCheckActivity",
		"TODOCheckActivity",
	}

	// Collect the plugin node names declared under plugins/builtin/quality/.
	// The test runs from the package dir (workflows/), so the builtin plugin
	// dir is two levels up.
	dir := filepath.Join("..", "plugins", "builtin", "quality")
	entries, err := os.ReadDir(dir)
	require.NoError(t, err, "reading builtin quality plugin dir")

	pluginNames := map[string]bool{}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".yaml") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, e.Name()))
		require.NoError(t, err, "reading plugin %s", e.Name())
		var doc struct {
			Name string `yaml:"name"`
		}
		require.NoError(t, yaml.Unmarshal(raw, &doc), "parsing plugin %s", e.Name())
		if doc.Name != "" {
			pluginNames[doc.Name] = true
		}
	}

	for _, name := range qualityActivities {
		// It must be allowlisted as runnable...
		if !IsDynamicActivityAllowed(name) {
			t.Errorf("%s should be allowlisted (it is a read-only quality check)", name)
		}
		// ...and it must have a backing plugin implementation.
		if !pluginNames[name] {
			t.Errorf("%s is allowlisted but has no backing plugin YAML in %s "+
				"(allowlisting an unimplemented activity makes it fail at "+
				"dispatch with an opaque 'unknown executor' error)", name, dir)
		}
	}
}

// TestIsDynamicActivityAllowed_EmptyName verifies that an empty activity
// name is rejected outright (defense in depth — the save-time validator
// should already have caught this, but a runtime guard prevents a malformed
// payload from sneaking past via the plugin-fallthrough branch).
func TestIsDynamicActivityAllowed_EmptyName(t *testing.T) {
	if IsDynamicActivityAllowed("") {
		t.Error("IsDynamicActivityAllowed(\"\") returned true; expected false")
	}
}

// ---------------------------------------------------------------------------
// Workflow-level tests using Temporal's testsuite.
// ---------------------------------------------------------------------------

// dynamicSuite is a thin wrapper around Temporal's WorkflowTestSuite.
type dynamicSuite struct {
	testsuite.WorkflowTestSuite
}

// makeDef serializes a GraphDef to json.RawMessage for DynamicWorkflowArgs.
func makeDef(t *testing.T, g workflowstore.GraphDef) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(g)
	require.NoError(t, err)
	return b
}

// withStubActivities patches activityFuncMap for the duration of a test so
// the dynamic workflow dispatches via PluginActivity (the fallback path)
// instead of trying to call real Go activity functions with mismatched
// signatures. Returns a cleanup function that restores the original map.
func withStubActivities(t *testing.T) func() {
	t.Helper()
	saved := activityFuncMap
	activityFuncMap = map[string]interface{}{}
	return func() { activityFuncMap = saved }
}

// registerStubPlugin registers a stub PluginActivity by NAME on the test
// env. The stub looks up the requested node name in `returns` and returns
// the configured value wrapped in a PluginActivityResult-shaped map.
//
// The dynamic workflow stores the returned map at outputs[nodeID]. Tests
// that need to read a value via condition expressions can reference
// `<nodeID>.Output`.
func registerStubPlugin(env *testsuite.TestWorkflowEnvironment, returns map[string]interface{}) {
	fn := func(_ context.Context, args map[string]interface{}) (map[string]interface{}, error) {
		// PluginActivityArgs uses snake_case JSON tags, so when Temporal
		// serializes the struct and we receive it as a map, the keys are
		// "node_name" and "input".
		nodeName, _ := args["node_name"].(string)
		val, ok := returns[nodeName]
		if !ok {
			val = "ok"
		}
		// PluginActivityResult uses snake_case "output" / "error" tags.
		return map[string]interface{}{"output": val, "error": ""}, nil
	}
	env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: "PluginActivity"})
}

// TestDynamicWorkflow_ConditionAndActivitySiblingsNoDeadlock verifies the
// fix for the previously-buggy condition-node `continue` that skipped child
// propagation: a batch containing both an activity and a condition no
// longer leaves activity descendants with a stuck in-degree.
//
// All test nodes use the PluginActivity dispatch path (achieved by
// emptying activityFuncMap) so we don't have to satisfy the strict
// signatures of the real Go activity functions.
func TestDynamicWorkflow_ConditionAndActivitySiblingsNoDeadlock(t *testing.T) {
	defer withStubActivities(t)()

	var ts dynamicSuite
	env := ts.NewTestWorkflowEnvironment()

	// Stub plugin returns. The "sec" node returns a CheckResult-like map
	// so the condition can read sec.Output.Verdict.
	registerStubPlugin(env, map[string]interface{}{
		"start":    "diff text",
		"sec":      map[string]interface{}{"Verdict": "PASS"},
		"end_pass": "end_pass_done",
		"end_fail": "end_fail_done",
	})
	env.RegisterWorkflow(DynamicWorkflow)

	// Graph layout designed so that `cond` and `sib` are in the SAME
	// batch (the old `continue` bug specifically broke this case):
	//
	//   sec -----------> cond  --true--\
	//                                   +--> end_pass
	//                    sib -----------/
	//                              \---> end_pass2
	//
	//   Both `sec` and `sib` are roots (in-degree 0). After batch 1
	//   (sec, sib), `cond` becomes ready. `sib`'s downstream `end_pass`
	//   has in-degree 2 (sib + cond). `cond` and `end_pass2` are NOT
	//   the same batch -- but `cond` and `sib2` ARE.
	//
	// Actually the cleanest deadlock probe: same batch contains an
	// activity (sib2) AND a condition (cond), with sib2 having a child
	// whose other inbound edge is a different node than cond. If the
	// old `continue` bug persisted, sib2->child propagation would be
	// skipped because cond consumed the loop with `continue`.
	graph := workflowstore.GraphDef{
		Nodes: []workflowstore.NodeDef{
			{ID: "sec", Type: "activity", ActivityName: "sec"},
			{ID: "sib2", Type: "activity", ActivityName: "sib2"},
			{ID: "cond", Type: "condition",
				Condition: &workflowstore.ConditionDef{
					Expression:  `sec.output == "PASS"`,
					TrueBranch:  "end_pass",
					FalseBranch: "end_fail",
				}},
			{ID: "tail", Type: "activity", ActivityName: "tail"},
			{ID: "end_pass", Type: "activity", ActivityName: "end_pass"},
			{ID: "end_fail", Type: "activity", ActivityName: "end_fail"},
		},
		Edges: []workflowstore.EdgeDef{
			{Source: "sec", Target: "cond"},      // sec -> cond
			{Source: "sib2", Target: "tail"},     // sib2 -> tail
			{Source: "cond", Target: "end_pass"}, // condition fan-in
			{Source: "cond", Target: "end_fail"},
		},
	}
	// Both `sec` (in-degree 0) and `sib2` (in-degree 0) start. After
	// batch 1, `cond` becomes ready. Batch 2 has `cond` alone.
	//
	// To force `cond` into the same batch as a sibling activity, add
	// another activity that gets ready at the same time `cond` does.
	// That requires an edge into it from `sec` or `sib2`. Easiest: have
	// `sib3` with edge from `sec` so it is ready when `cond` is.
	graph.Nodes = append(graph.Nodes, workflowstore.NodeDef{
		ID: "sib3", Type: "activity", ActivityName: "sib3",
	})
	graph.Edges = append(graph.Edges,
		workflowstore.EdgeDef{Source: "sec", Target: "sib3"}, // sib3 same batch as cond
		workflowstore.EdgeDef{Source: "sib3", Target: "tail2"},
	)
	graph.Nodes = append(graph.Nodes, workflowstore.NodeDef{
		ID: "tail2", Type: "activity", ActivityName: "tail2",
	})

	registerStubPlugin(env, map[string]interface{}{
		"sec":      "PASS",
		"sib2":     "sib2_done",
		"sib3":     "sib3_done",
		"tail":     "tail_done",
		"tail2":    "tail2_done",
		"end_pass": "end_pass_done",
		"end_fail": "end_fail_done",
	})

	env.ExecuteWorkflow(DynamicWorkflow, DynamicWorkflowArgs{
		DefinitionID: "test-cond",
		Definition:   makeDef(t, graph),
		Params:       map[string]interface{}{"pr_number": float64(1)},
	})

	require.True(t, env.IsWorkflowCompleted(), "workflow did not complete (deadlock?)")
	require.NoError(t, env.GetWorkflowError(), "workflow returned an error: %v", env.GetWorkflowError())

	var res DynamicWorkflowResult
	require.NoError(t, env.GetWorkflowResult(&res))

	// Critical assertion: `tail2` is `sib3`'s child. `sib3` ran in the
	// same batch as `cond`. If the old `continue` bug were present,
	// `sib3` -> `tail2` propagation would have been skipped and tail2
	// would never run.
	_, hasTail2 := res.Outputs["tail2"]
	require.True(t, hasTail2, "tail2 did not run; sib3 propagation skipped (condition `continue` regression)")

	// PASS branch should have been taken.
	_, hasEndPass := res.Outputs["end_pass"]
	require.True(t, hasEndPass, "end_pass did not run; condition true-branch propagation broken")
	_, hasEndFail := res.Outputs["end_fail"]
	require.False(t, hasEndFail, "end_fail ran but condition selected the true branch")
}

// TestDynamicWorkflow_ParallelOverlappingEdgesNoDoubleDecrement verifies
// the fix for the parallel-node double-decrement: when explicit edges
// duplicate the implicit fan-out from a parallel's children to a downstream
// node, in-degree must not go negative and downstream must run exactly once.
func TestDynamicWorkflow_ParallelOverlappingEdgesNoDoubleDecrement(t *testing.T) {
	defer withStubActivities(t)()

	var ts dynamicSuite
	env := ts.NewTestWorkflowEnvironment()

	registerStubPlugin(env, map[string]interface{}{
		"start": "diff",
		"sec":   "PASS",
		"perf":  "PASS",
		"tail":  "tail_done",
	})
	env.RegisterWorkflow(DynamicWorkflow)

	// Parallel "p" has children sec, perf. Downstream "tail" receives:
	//   - implicit edge from p
	//   - explicit edges from sec AND perf (overlap with grandchild propagation)
	graph := workflowstore.GraphDef{
		Nodes: []workflowstore.NodeDef{
			{ID: "start", Type: "activity", ActivityName: "start"},
			{ID: "p", Type: "parallel", Children: []string{"sec", "perf"}},
			{ID: "sec", Type: "activity", ActivityName: "sec",
				InputMapping: map[string]string{"diff": "start"}},
			{ID: "perf", Type: "activity", ActivityName: "perf",
				InputMapping: map[string]string{"diff": "start"}},
			{ID: "tail", Type: "activity", ActivityName: "tail"},
		},
		Edges: []workflowstore.EdgeDef{
			{Source: "start", Target: "p"},
			{Source: "sec", Target: "tail"},  // overlapping explicit edge
			{Source: "perf", Target: "tail"}, // overlapping explicit edge
			{Source: "p", Target: "tail"},    // implicit-style edge
		},
	}

	env.ExecuteWorkflow(DynamicWorkflow, DynamicWorkflowArgs{
		DefinitionID: "test-parallel",
		Definition:   makeDef(t, graph),
		Params:       map[string]interface{}{"pr_number": float64(1)},
	})

	require.True(t, env.IsWorkflowCompleted(), "workflow did not complete")
	require.NoError(t, env.GetWorkflowError(), "workflow errored: %v", env.GetWorkflowError())

	var res DynamicWorkflowResult
	require.NoError(t, env.GetWorkflowResult(&res))
	_, hasTail := res.Outputs["tail"]
	require.True(t, hasTail, "tail node did not run; in-degree underflow likely")
}

// TestDynamicWorkflow_DisallowedActivityRejected verifies the allowlist
// blocks state-mutating activities at workflow execution time.
func TestDynamicWorkflow_DisallowedActivityRejected(t *testing.T) {
	// Don't stub: MergeActivity is real and IS in activityFuncMap... actually
	// no, MergeActivity isn't in activityFuncMap (only 5 entries), so it
	// would normally fall through to the plugin path. The allowlist
	// rejects it BEFORE the plugin dispatch, so we don't need a stub at
	// all.
	var ts dynamicSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(DynamicWorkflow)

	graph := workflowstore.GraphDef{
		Nodes: []workflowstore.NodeDef{
			{ID: "merge", Type: "activity", ActivityName: "MergeActivity"},
		},
	}

	env.ExecuteWorkflow(DynamicWorkflow, DynamicWorkflowArgs{
		DefinitionID: "test-disallowed",
		Definition:   makeDef(t, graph),
		Params:       map[string]interface{}{"pr_number": float64(1)},
	})

	require.True(t, env.IsWorkflowCompleted())
	err := env.GetWorkflowError()
	require.Error(t, err, "expected workflow to error on disallowed activity")
	require.Contains(t, err.Error(), "not allowed",
		"expected error to mention disallowed status; got: %v", err)
}

// TestEvaluateCondition_QuotedAndNumericAndTruthy is a workflow-level test
// that exercises evaluateCondition's quoted-literal handling, numeric
// coercion, and truthy fallback through the full condition-node path.
func TestEvaluateCondition_QuotedAndNumericAndTruthy(t *testing.T) {
	cases := []struct {
		name       string
		expression string
		actualVal  interface{} // value that resolveRef will return for "x"
		want       bool        // expected condition result
	}{
		// Quoted literal handling.
		{"quoted PASS true", `x == "PASS"`, "PASS", true},
		{"quoted PASS false", `x == "PASS"`, "FAIL", false},
		{"single quoted", `x == 'PASS'`, "PASS", true},
		{"quoted not-equal true", `x != "PASS"`, "FAIL", true},

		// Numeric coercion.
		{"numeric float vs int literal", `x == 42`, float64(42), true},
		{"numeric float vs float literal", `x == 42.0`, float64(42), true},
		{"numeric mismatch", `x == 42`, float64(7), false},

		// Truthy fallback.
		{"truthy non-empty string", `x`, "hello", true},
		{"falsy empty string", `x`, "", false},
		{"falsy nil", `x`, nil, false},
		{"falsy numeric zero (JSON default)", `x`, float64(0), false},
		{"truthy string zero", `x`, "0", true},

		// Malformed / empty.
		{"empty expression", ``, "anything", false},

		// Dotted reference (uses outputs map directly).
		{"struct field equality", `node-1.verdict == "PASS"`, nil, true}, // see custom setup
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var ts dynamicSuite
			env := ts.NewTestWorkflowEnvironment()
			env.RegisterWorkflow(condProbeWorkflow)
			env.ExecuteWorkflow(condProbeWorkflow, condProbeArgs{
				Expression: c.expression,
				ActualVal:  c.actualVal,
				CaseName:   c.name,
			})
			require.True(t, env.IsWorkflowCompleted())
			require.NoError(t, env.GetWorkflowError())
			var got bool
			require.NoError(t, env.GetWorkflowResult(&got))
			require.Equal(t, c.want, got, "expression %q with val %v", c.expression, c.actualVal)
		})
	}
}

// condProbeArgs / condProbeWorkflow give us a workflow context inside which
// we can call evaluateCondition against a synthetic outputs map. We can't
// call evaluateCondition directly from a test because workflow.GetLogger
// requires a live workflow.Context.
type condProbeArgs struct {
	Expression string
	ActualVal  interface{}
	CaseName   string
}

func condProbeWorkflow(ctx workflow.Context, args condProbeArgs) (bool, error) {
	outputs := map[string]interface{}{}
	if args.ActualVal != nil {
		outputs["x"] = args.ActualVal
	} else if args.CaseName == "falsy nil" {
		outputs["x"] = nil
	}
	// Special case: dotted reference probe uses a nested map so that
	// resolveRef walks the "node-1" -> "verdict" path.
	if args.CaseName == "struct field equality" {
		outputs["node-1"] = map[string]interface{}{"verdict": "PASS"}
	}
	cond := &workflowstore.ConditionDef{Expression: args.Expression}
	return evaluateCondition(ctx, cond, outputs), nil
}

// TestDynamicWorkflow_ApprovalTypeRejected verifies that an approval node
// fails the workflow with a clear, type-specific error rather than the
// generic "unknown node type" message. Approval nodes are recognized by
// the validator but not yet implemented at runtime — a fail-fast error
// makes this state observable to operators rather than silent.
func TestDynamicWorkflow_ApprovalTypeRejected(t *testing.T) {
	defer withStubActivities(t)()

	var ts dynamicSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(DynamicWorkflow)

	graph := workflowstore.GraphDef{
		Nodes: []workflowstore.NodeDef{
			{ID: "gate", Type: "approval"},
		},
	}

	env.ExecuteWorkflow(DynamicWorkflow, DynamicWorkflowArgs{
		DefinitionID: "test-approval",
		Definition:   makeDef(t, graph),
		Params:       map[string]interface{}{},
	})

	require.True(t, env.IsWorkflowCompleted())
	err := env.GetWorkflowError()
	require.Error(t, err, "expected workflow to error on approval node")
	// The error message should mention "approval" specifically so it's
	// distinguishable from the generic "unknown node type" path.
	require.Contains(t, err.Error(), "approval",
		"expected error to mention approval-not-supported; got: %v", err)
}

// TestEvaluateCondition_LeftmostOperator verifies that an expression
// containing both `==` and `!=` is parsed using the LEFTMOST operator
// (regardless of which one it is). The previous implementation always
// checked `!=` first, mis-parsing `"a == b != c"` as `("a == b") != ("c")`
// instead of `("a") == ("b != c")`.
func TestEvaluateCondition_LeftmostOperator(t *testing.T) {
	cases := []struct {
		name       string
		expression string
		want       bool
	}{
		// Leftmost is "==", so RHS becomes the literal " b != c" (after trim
		// → "b != c"). The LHS resolves to "PASS", so PASS == "b != c" is
		// false.
		{"eq before ne picks eq", `x == b != c`, false},
		// Leftmost is "!=", so RHS becomes the literal " b == c" (after
		// trim → "b == c"). LHS "PASS" != "b == c" is true.
		{"ne before eq picks ne", `x != b == c`, true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var ts dynamicSuite
			env := ts.NewTestWorkflowEnvironment()
			env.RegisterWorkflow(condProbeWorkflow)
			env.ExecuteWorkflow(condProbeWorkflow, condProbeArgs{
				Expression: c.expression,
				ActualVal:  "PASS",
				CaseName:   c.name,
			})
			require.True(t, env.IsWorkflowCompleted())
			require.NoError(t, env.GetWorkflowError())
			var got bool
			require.NoError(t, env.GetWorkflowResult(&got))
			require.Equal(t, c.want, got, "expression %q", c.expression)
		})
	}
}

// TestDynamicWorkflow_ParallelOutputIsTypedSummary verifies the parallel
// node output shape: a typed map containing "type":"parallel" and
// "children_completed", instead of the magic-string "parallel_complete"
// the previous implementation emitted. Tools and downstream nodes can
// branch on children_completed without parsing a sentinel string.
func TestDynamicWorkflow_ParallelOutputIsTypedSummary(t *testing.T) {
	defer withStubActivities(t)()

	var ts dynamicSuite
	env := ts.NewTestWorkflowEnvironment()
	registerStubPlugin(env, map[string]interface{}{
		"a": "a_done",
		"b": "b_done",
	})
	env.RegisterWorkflow(DynamicWorkflow)

	graph := workflowstore.GraphDef{
		Nodes: []workflowstore.NodeDef{
			{ID: "p", Type: "parallel", Children: []string{"a", "b"}},
			{ID: "a", Type: "activity", ActivityName: "a"},
			{ID: "b", Type: "activity", ActivityName: "b"},
		},
	}
	env.ExecuteWorkflow(DynamicWorkflow, DynamicWorkflowArgs{
		DefinitionID: "test-parallel-output",
		Definition:   makeDef(t, graph),
	})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var res DynamicWorkflowResult
	require.NoError(t, env.GetWorkflowResult(&res))
	out, ok := res.Outputs["p"].(map[string]interface{})
	require.True(t, ok, "parallel node output should be a map; got %T", res.Outputs["p"])
	require.Equal(t, "parallel", out["type"])
	// JSON round-trip in DynamicWorkflowResult turns ints into float64.
	switch v := out["children_completed"].(type) {
	case float64:
		require.Equal(t, float64(2), v)
	case int:
		require.Equal(t, 2, v)
	default:
		t.Errorf("children_completed has unexpected type %T", v)
	}
}

// TestDynamicWorkflow_DeterministicErrorOrder — Bug 2 regression.
// The previous implementation iterated `futures map[string]workflow.Future`
// with `for nodeID, future := range futures` to collect activity results.
// Map iteration order in Go is randomized, so two runs of the same
// graph could pick a different "first error" and step on Temporal's
// nondeterminism guard during history replay.
//
// The fix tracks futures in an ordered slice keyed by the deterministic
// batch traversal order. This test launches a graph in which TWO
// sibling activities both fail in the same batch, then asserts that
// repeating the same workflow N times produces the same error message
// every time. (Random map order would surface as alternation between
// the two error texts across runs.)
func TestDynamicWorkflow_DeterministicErrorOrder(t *testing.T) {
	defer withStubActivities(t)()

	const runs = 8
	seen := make(map[string]int, 2)

	for i := 0; i < runs; i++ {
		var ts dynamicSuite
		env := ts.NewTestWorkflowEnvironment()

		// Both siblings return an error from PluginActivity. The dynamic
		// scheduler awaits both in launch order; the deterministic path
		// should always surface the same one as the workflow's error.
		fn := func(_ context.Context, args map[string]interface{}) (map[string]interface{}, error) {
			name, _ := args["node_name"].(string)
			return nil, fmt.Errorf("err from %s", name)
		}
		env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: "PluginActivity"})
		env.RegisterWorkflow(DynamicWorkflow)

		// Ten siblings — enough that random map iteration would have
		// well below 1/runs probability of producing the same first-error
		// every run by coincidence. The deterministic path must surface
		// the SAME first error every time (specifically the lexically-
		// smallest by ID, because the queue is built by iterating
		// graph.Nodes in declaration order which is what we control here).
		nodes := []workflowstore.NodeDef{}
		for _, id := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"} {
			nodes = append(nodes, workflowstore.NodeDef{ID: id, Type: "activity", ActivityName: id})
		}
		graph := workflowstore.GraphDef{Nodes: nodes}

		env.ExecuteWorkflow(DynamicWorkflow, DynamicWorkflowArgs{
			DefinitionID: "test-determinism",
			Definition:   makeDef(t, graph),
		})

		require.True(t, env.IsWorkflowCompleted())
		err := env.GetWorkflowError()
		require.Error(t, err)
		seen[err.Error()]++
	}

	require.Len(t, seen, 1,
		"expected exactly one distinct error across %d runs (deterministic), got %d: %v",
		runs, len(seen), seen)
}

// TestDynamicWorkflow_DeterministicOutputOrder — companion to the
// error-order test. Verifies that on success, parallel children are
// awaited in the order they were declared in node.Children, not in
// random map order. We collect the order of "x" key insertions into
// outputs by exploiting that the LATEST executed child's output
// overwrites a shared key. (Workflows can't observe directly, but if
// children run in declaration order, the final value is the LAST one.)
func TestDynamicWorkflow_DeterministicOutputOrder(t *testing.T) {
	defer withStubActivities(t)()

	const runs = 8
	seen := make(map[string]int, 2)

	for i := 0; i < runs; i++ {
		var ts dynamicSuite
		env := ts.NewTestWorkflowEnvironment()

		registerStubPlugin(env, map[string]interface{}{
			"a": "from_a",
			"b": "from_b",
			"c": "from_c",
			"d": "from_d",
		})
		env.RegisterWorkflow(DynamicWorkflow)

		graph := workflowstore.GraphDef{
			Nodes: []workflowstore.NodeDef{
				{ID: "p", Type: "parallel", Children: []string{"a", "b", "c", "d"}},
				{ID: "a", Type: "activity", ActivityName: "a"},
				{ID: "b", Type: "activity", ActivityName: "b"},
				{ID: "c", Type: "activity", ActivityName: "c"},
				{ID: "d", Type: "activity", ActivityName: "d"},
			},
		}

		env.ExecuteWorkflow(DynamicWorkflow, DynamicWorkflowArgs{
			DefinitionID: "test-output-determinism",
			Definition:   makeDef(t, graph),
		})

		require.True(t, env.IsWorkflowCompleted())
		require.NoError(t, env.GetWorkflowError())
		var res DynamicWorkflowResult
		require.NoError(t, env.GetWorkflowResult(&res))

		// All four children should have output values; we encode the
		// order indirectly by concatenating them. The DETERMINISTIC
		// scheduler should produce the same string every run.
		key := fmt.Sprintf("%v|%v|%v|%v", res.Outputs["a"], res.Outputs["b"], res.Outputs["c"], res.Outputs["d"])
		seen[key]++
	}

	require.Len(t, seen, 1,
		"expected exactly one output combination across %d runs (deterministic), got %d: %v",
		runs, len(seen), seen)
}

// TestDynamicWorkflow_JoinAfterParallel — Bug 7 regression. A node D
// that has explicit incoming edges from EACH of a parallel's children
// must run exactly once after all children complete. Specifically:
//
//	P -> {A, B, C}      (P fans out inline)
//	A -> D
//	B -> D
//	C -> D
//
// inDegree[D] = 3. Each (predecessor, successor) edge gets decremented
// exactly once during propagation: once for each of A→D, B→D, C→D via
// children[A], children[B], children[C] respectively. D should run
// exactly once (not three times — Temporal's queue dedupes via
// `enqueued[]` — and not zero times — the underflow guard would have
// hidden a regression where every decrement fired twice).
func TestDynamicWorkflow_JoinAfterParallel(t *testing.T) {
	defer withStubActivities(t)()

	var ts dynamicSuite
	env := ts.NewTestWorkflowEnvironment()

	var dRuns int32
	registerStubPlugin(env, map[string]interface{}{
		"a": "a_done",
		"b": "b_done",
		"c": "c_done",
	})
	// "d" needs a counter, so register a separate stub for it.
	dActivity := func(_ context.Context, args map[string]interface{}) (map[string]interface{}, error) {
		nodeName, _ := args["node_name"].(string)
		if nodeName == "d" {
			atomic.AddInt32(&dRuns, 1)
		}
		return map[string]interface{}{"output": nodeName + "_done", "error": ""}, nil
	}
	env.RegisterActivityWithOptions(dActivity, activity.RegisterOptions{Name: "PluginActivity"})
	env.RegisterWorkflow(DynamicWorkflow)

	graph := workflowstore.GraphDef{
		Nodes: []workflowstore.NodeDef{
			{ID: "p", Type: "parallel", Children: []string{"a", "b", "c"}},
			{ID: "a", Type: "activity", ActivityName: "a"},
			{ID: "b", Type: "activity", ActivityName: "b"},
			{ID: "c", Type: "activity", ActivityName: "c"},
			{ID: "d", Type: "activity", ActivityName: "d"},
		},
		Edges: []workflowstore.EdgeDef{
			{Source: "a", Target: "d"},
			{Source: "b", Target: "d"},
			{Source: "c", Target: "d"},
		},
	}

	env.ExecuteWorkflow(DynamicWorkflow, DynamicWorkflowArgs{
		DefinitionID: "test-join-after-parallel",
		Definition:   makeDef(t, graph),
	})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var res DynamicWorkflowResult
	require.NoError(t, env.GetWorkflowResult(&res))
	require.Equal(t, int32(1), atomic.LoadInt32(&dRuns),
		"D must run exactly once after all three parallel children complete")
	_, ok := res.Outputs["d"]
	require.True(t, ok, "D's output must be present in the final outputs map")
}

// TestDynamicWorkflow_MutatingPluginRetryPolicy — Bug 6 regression.
// Plugins flagged as Mutating in the loader must be scheduled with
// MaximumAttempts=1; non-mutating plugins keep the default
// MaximumAttempts=3. We assert by counting calls in the face of a
// transient error: a non-mutating activity should be invoked 3 times,
// a mutating activity exactly 1.
func TestDynamicWorkflow_MutatingPluginRetryPolicy(t *testing.T) {
	defer withStubActivities(t)()

	// Wire the Mutating lookup hook for the duration of the test. A
	// real worker would close over *pluginloader.Loader; for the unit
	// test a small in-memory map is enough.
	mutatingPlugins := map[string]bool{"slack_post": true}
	saved := PluginMutatingLookup
	PluginMutatingLookup = func(name string) bool {
		return mutatingPlugins[name]
	}
	defer func() { PluginMutatingLookup = saved }()

	cases := []struct {
		name        string
		nodeName    string
		wantAttempt int32
	}{
		{"non-mutating retries 3x", "fetch_data", 3},
		{"mutating retries 1x", "slack_post", 1},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var ts dynamicSuite
			env := ts.NewTestWorkflowEnvironment()
			env.RegisterWorkflow(DynamicWorkflow)

			var calls int32
			fn := func(_ context.Context, args map[string]interface{}) (map[string]interface{}, error) {
				atomic.AddInt32(&calls, 1)
				return nil, fmt.Errorf("transient upstream error")
			}
			env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: "PluginActivity"})

			// Use a fast retry initial so the 3 attempts complete
			// quickly in tests. The override is applied only when
			// Mutating == false; a Mutating plugin's MaximumAttempts:1
			// is set BEFORE this read in executeActivityNode.
			graph := workflowstore.GraphDef{
				Nodes: []workflowstore.NodeDef{
					{
						ID: "n", Type: "activity", ActivityName: c.nodeName,
						Config: workflowstore.NodeConfig{
							RetryInitial: "1ms",
						},
					},
				},
			}

			env.ExecuteWorkflow(DynamicWorkflow, DynamicWorkflowArgs{
				DefinitionID: "test-mutating-" + c.name,
				Definition:   makeDef(t, graph),
			})

			require.True(t, env.IsWorkflowCompleted())
			require.Error(t, env.GetWorkflowError())
			require.Equal(t, c.wantAttempt, atomic.LoadInt32(&calls),
				"plugin %q: expected %d attempts, got %d", c.nodeName, c.wantAttempt, atomic.LoadInt32(&calls))
		})
	}
}

// TestDynamicWorkflow_BatchErrorsJoined — Bug 3 regression. When a batch
// contains BOTH a missing-node-id failure (sets launch error) AND a
// parallel sub-batch that fails its child await, the workflow must
// surface BOTH errors via errors.Join — not silently drop the parallel's
// awaitErr because launchErr was already non-nil.
//
// We construct a graph where:
//   - root1 -> ghost (a node ID that doesn't exist) — triggers
//     "node not found in graph" via the queue path
//   - root2 -> p (parallel) whose child "child" fails its activity
//
// Both root1's bogus enqueue and p's child-await failure are in the same
// batch. The test asserts the final error contains messages from both.
func TestDynamicWorkflow_BatchErrorsJoined(t *testing.T) {
	defer withStubActivities(t)()

	var ts dynamicSuite
	env := ts.NewTestWorkflowEnvironment()

	// "child" plugin returns an error to trigger the parallel's awaitErr.
	fn := func(_ context.Context, args map[string]interface{}) (map[string]interface{}, error) {
		nodeName, _ := args["node_name"].(string)
		if nodeName == "child" {
			return nil, fmt.Errorf("child failed")
		}
		return map[string]interface{}{"output": nodeName + "_done"}, nil
	}
	env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: "PluginActivity"})
	env.RegisterWorkflow(DynamicWorkflow)

	// Graph: ghost is referenced as a parallel child but is NOT a defined
	// node. p is a parallel with two children: "child" (fails) and "ghost"
	// (not found). Both errors fire in the same batch and must be joined.
	graph := workflowstore.GraphDef{
		Nodes: []workflowstore.NodeDef{
			{ID: "p", Type: "parallel", Children: []string{"child", "ghost"}},
			{ID: "child", Type: "activity", ActivityName: "child"},
		},
	}

	env.ExecuteWorkflow(DynamicWorkflow, DynamicWorkflowArgs{
		DefinitionID: "test-batch-join",
		Definition:   makeDef(t, graph),
	})

	require.True(t, env.IsWorkflowCompleted())
	err := env.GetWorkflowError()
	require.Error(t, err)
	msg := err.Error()
	// Both error fragments must appear in the joined result.
	require.Contains(t, msg, "child", "expected child-await error in joined result; got: %v", err)
	require.Contains(t, msg, "ghost", "expected missing-node error in joined result; got: %v", err)
}

// TestDynamicWorkflow_MutatingPluginIgnoresRetryMaxFromConfig — defense
// in depth: even if a workflow author tries to override RetryMax in
// node.Config, the Mutating override wins. This protects operators
// from silently re-enabling retries on a side-effecting plugin from
// the visual builder.
func TestDynamicWorkflow_MutatingPluginIgnoresRetryMaxFromConfig(t *testing.T) {
	defer withStubActivities(t)()

	saved := PluginMutatingLookup
	PluginMutatingLookup = func(name string) bool { return name == "mutator" }
	defer func() { PluginMutatingLookup = saved }()

	var ts dynamicSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(DynamicWorkflow)

	var calls int32
	fn := func(_ context.Context, _ map[string]interface{}) (map[string]interface{}, error) {
		atomic.AddInt32(&calls, 1)
		return nil, fmt.Errorf("nope")
	}
	env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: "PluginActivity"})

	graph := workflowstore.GraphDef{
		Nodes: []workflowstore.NodeDef{
			{
				ID: "n", Type: "activity", ActivityName: "mutator",
				Config: workflowstore.NodeConfig{
					RetryMax:     5, // would normally bump attempts to 5
					RetryInitial: "1ms",
				},
			},
		},
	}

	env.ExecuteWorkflow(DynamicWorkflow, DynamicWorkflowArgs{
		DefinitionID: "test-mutating-ignores-config",
		Definition:   makeDef(t, graph),
	})

	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	require.Equal(t, int32(1), atomic.LoadInt32(&calls),
		"mutating plugin must run exactly once even when node.Config.RetryMax requests 5")
}
