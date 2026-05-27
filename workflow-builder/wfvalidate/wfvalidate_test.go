package wfvalidate

import (
	"strings"
	"testing"
)

// TestEmptyDefinitionRejected covers the bare-string entry point.
func TestEmptyDefinitionRejected(t *testing.T) {
	if err := ValidateDynamicWorkflowDefinition(""); err == nil {
		t.Fatal("expected error for empty definition")
	}
}

// TestInvalidJSONRejected ensures the JSON decode error is surfaced.
func TestInvalidJSONRejected(t *testing.T) {
	if err := ValidateDynamicWorkflowDefinition("not json"); err == nil {
		t.Fatal("expected error for malformed JSON")
	}
}

// TestEmptyGraphAllowed accepts a valid-but-empty graph (no nodes).
func TestEmptyGraphAllowed(t *testing.T) {
	def := `{"nodes":[],"edges":[],"parameters":[]}`
	if err := ValidateDynamicWorkflowDefinition(def); err != nil {
		t.Fatalf("expected empty graph to validate, got %v", err)
	}
}

// TestEmptyIDRejected confirms we reject nodes with empty IDs.
func TestEmptyIDRejected(t *testing.T) {
	def := `{
		"nodes":[{"id":"","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}}],
		"edges":[],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for empty node id")
	}
	if !strings.Contains(err.Error(), "empty id") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestDuplicateIDRejected confirms duplicate node IDs are caught.
func TestDuplicateIDRejected(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"n1","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"n1","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}}
		],
		"edges":[],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for duplicate node id")
	}
	if !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestApprovalNodeRejected ensures approval nodes are explicitly rejected
// with the documented message.
func TestApprovalNodeRejected(t *testing.T) {
	def := `{
		"nodes":[{"id":"n1","type":"approval","position":{"x":0,"y":0}}],
		"edges":[],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for approval node")
	}
	if !strings.Contains(err.Error(), "approval nodes not yet supported") {
		t.Fatalf("expected 'approval nodes not yet supported', got %v", err)
	}
}

// TestApprovalNodeInValidGraphRejected ensures an approval node fails
// validation even when it is embedded in an otherwise-valid graph (a real
// activity feeding into an approval gate). Without this check the graph would
// pass save-time validation and then die at runtime with "approval nodes are
// not yet supported", so this regression-tests that the validator fails fast.
func TestApprovalNodeInValidGraphRejected(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"a1","type":"activity","activityName":"SecurityCheckActivity","position":{"x":0,"y":0}},
			{"id":"g1","type":"approval","position":{"x":100,"y":0}}
		],
		"edges":[{"source":"a1","target":"g1"}],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for approval node embedded in valid graph")
	}
	if !strings.Contains(err.Error(), "approval nodes not yet supported") {
		t.Fatalf("expected 'approval nodes not yet supported', got %v", err)
	}
}

// TestConditionBranchesMustReferenceExistingNode verifies that condition
// branches pointing to undefined nodes are rejected.
func TestConditionBranchesMustReferenceExistingNode(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"c1","type":"condition","position":{"x":0,"y":0},"condition":{"expression":"x==1","trueBranch":"missing","falseBranch":""}}
		],
		"edges":[],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for unknown true-branch target")
	}
	if !strings.Contains(err.Error(), "true branch references unknown node") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestConditionFalseBranchUnknown covers the false-branch path.
func TestConditionFalseBranchUnknown(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"c1","type":"condition","position":{"x":0,"y":0},"condition":{"expression":"x==1","trueBranch":"","falseBranch":"ghost"}}
		],
		"edges":[],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for unknown false-branch target")
	}
	if !strings.Contains(err.Error(), "false branch references unknown node") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestConditionBothBranchesEmpty covers the unreachable-branch case.
func TestConditionBothBranchesEmpty(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"c1","type":"condition","position":{"x":0,"y":0},"condition":{"expression":"x==1","trueBranch":"","falseBranch":""}}
		],
		"edges":[],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error when both branches are empty")
	}
	if !strings.Contains(err.Error(), "both true and false branches are empty") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestConditionMissingDef confirms a condition node without a condition payload is rejected.
func TestConditionMissingDef(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"c1","type":"condition","position":{"x":0,"y":0}}
		],
		"edges":[],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for condition node with no condition")
	}
	if !strings.Contains(err.Error(), "missing condition definition") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestParallelMustHaveChild ensures empty-children parallels are rejected.
func TestParallelMustHaveChild(t *testing.T) {
	def := `{
		"nodes":[{"id":"p1","type":"parallel","position":{"x":0,"y":0}}],
		"edges":[],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for parallel with no children")
	}
	if !strings.Contains(err.Error(), "must have at least one child") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestParallelChildMustExist verifies references to undefined children are rejected.
func TestParallelChildMustExist(t *testing.T) {
	def := `{
		"nodes":[{"id":"p1","type":"parallel","position":{"x":0,"y":0},"children":["missing"]}],
		"edges":[],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for parallel referencing undefined child")
	}
	if !strings.Contains(err.Error(), "is not a defined node") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestActivityEmptyNameRejected — the new MEDIUM finding from Pass 10.
func TestActivityEmptyNameRejected(t *testing.T) {
	def := `{
		"nodes":[{"id":"a1","type":"activity","activityName":"","position":{"x":0,"y":0}}],
		"edges":[],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for activity with empty name")
	}
	if !strings.Contains(err.Error(), "activityName is required") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestActivityDisallowedNameRejected — the runtime allow-list still applies.
// MergeActivity is registered in the static activity registry but is NOT in
// allowedDynamicActivities (it's a state-mutating activity), so it must be
// rejected by the allow-list path. (An unknown name would be treated as a
// plugin-defined node and allowed; we want to specifically exercise the
// "registered but denied" branch.)
func TestActivityDisallowedNameRejected(t *testing.T) {
	def := `{
		"nodes":[{"id":"a1","type":"activity","activityName":"MergeActivity","position":{"x":0,"y":0}}],
		"edges":[],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for activity not on the allowlist")
	}
	if !strings.Contains(err.Error(), "is not allowed") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestValidGraphPasses is the happy-path: an activity feeding a condition,
// where each branch points at a different defined node.
func TestValidGraphPasses(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"a1","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"a2","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"a3","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"c1","type":"condition","position":{"x":0,"y":0},"condition":{"expression":"a1.verdict == PASS","trueBranch":"a2","falseBranch":"a3"}},
			{"id":"p1","type":"parallel","position":{"x":0,"y":0},"children":["a2","a3"]}
		],
		"edges":[],
		"parameters":[]
	}`
	if err := ValidateDynamicWorkflowDefinition(def); err != nil {
		t.Fatalf("expected valid graph to pass, got %v", err)
	}
}

// TestParallelChildSelfLoopRejected — Pass 11 finding. A parallel node that
// lists its own ID as a child would either deadlock (its in-degree is held
// up by itself) or stack-overflow at runtime; either way, it is never the
// graph the author intended to build. Reject at save time with a clear
// message naming the offending node.
func TestParallelChildSelfLoopRejected(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"p1","type":"parallel","position":{"x":0,"y":0},"children":["p1"]}
		],
		"edges":[],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for parallel referencing itself as child")
	}
	if !strings.Contains(err.Error(), "self-loop") {
		t.Fatalf("expected self-loop diagnostic; got: %v", err)
	}
}

// TestSimpleCycleRejected — A→B→A. Kahn's topological sort cannot consume
// either node; both end up in the "stuck" set. The error message names
// the offending nodes so the visual-builder author can locate them.
func TestSimpleCycleRejected(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"a","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"b","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}}
		],
		"edges":[
			{"source":"a","target":"b"},
			{"source":"b","target":"a"}
		],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for A→B→A cycle")
	}
	if !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("expected cycle diagnostic; got: %v", err)
	}
	// Both nodes should appear in the "stuck" list; sorting makes this
	// deterministic.
	if !strings.Contains(err.Error(), "[a b]") {
		t.Fatalf("expected stuck-node names in error; got: %v", err)
	}
}

// TestThreeNodeCycleRejected — A→B→C→A.
func TestThreeNodeCycleRejected(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"a","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"b","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"c","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}}
		],
		"edges":[
			{"source":"a","target":"b"},
			{"source":"b","target":"c"},
			{"source":"c","target":"a"}
		],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for A→B→C→A cycle")
	}
	if !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("expected cycle diagnostic; got: %v", err)
	}
	if !strings.Contains(err.Error(), "[a b c]") {
		t.Fatalf("expected all three node names in error; got: %v", err)
	}
}

// TestEdgeSelfLoopRejected — an edge whose source==target on a regular
// activity also forms a cycle (the node's own in-degree is permanently
// held up by itself). We catch it via the same Kahn's-algorithm precheck
// as A→B→A; the parallel-children path has its own dedicated diagnostic.
func TestEdgeSelfLoopRejected(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"a","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}}
		],
		"edges":[
			{"source":"a","target":"a"}
		],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for edge self-loop a→a")
	}
	if !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("expected cycle diagnostic; got: %v", err)
	}
}

// TestParallelChildMustBeActivity_Condition — Bug 5 regression. A
// condition node listed as a parallel's child would be scheduled at
// runtime as if it were an activity, with the executor lookup failing
// with no clear explanation. Reject at save time.
func TestParallelChildMustBeActivity_Condition(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"p1","type":"parallel","position":{"x":0,"y":0},"children":["c1"]},
			{"id":"c1","type":"condition","position":{"x":0,"y":0},"condition":{"expression":"x==1","trueBranch":"p1","falseBranch":""}}
		],
		"edges":[],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for parallel child of type condition")
	}
	if !strings.Contains(err.Error(), "must be type \"activity\"") {
		t.Fatalf("expected activity-type diagnostic; got: %v", err)
	}
}

// TestParallelChildMustBeActivity_Parallel — same, but the child is
// itself a parallel.
func TestParallelChildMustBeActivity_Parallel(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"p1","type":"parallel","position":{"x":0,"y":0},"children":["p2"]},
			{"id":"p2","type":"parallel","position":{"x":0,"y":0},"children":["a1"]},
			{"id":"a1","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}}
		],
		"edges":[],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for parallel child of type parallel")
	}
	if !strings.Contains(err.Error(), "must be type \"activity\"") {
		t.Fatalf("expected activity-type diagnostic; got: %v", err)
	}
}

// TestParallelChildMustBeActivity_Approval — same, but the child is
// approval. The catch comes BEFORE the standalone "approval not yet
// supported" rejection because the parallel-child check runs in the
// pre-pass over node IDs, but either error is acceptable as long as
// the save is rejected.
func TestParallelChildMustBeActivity_Approval(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"p1","type":"parallel","position":{"x":0,"y":0},"children":["g1"]},
			{"id":"g1","type":"approval","position":{"x":0,"y":0}}
		],
		"edges":[],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for parallel child of type approval")
	}
	// Either the type check or the approval-not-supported check fires;
	// both are acceptable as the save is correctly rejected.
	if !strings.Contains(err.Error(), "must be type \"activity\"") &&
		!strings.Contains(err.Error(), "approval nodes not yet supported") {
		t.Fatalf("expected activity-type or approval-not-supported diagnostic; got: %v", err)
	}
}

// TestParallelChildMustBeActivity_AcceptsActivity — happy path.
func TestParallelChildMustBeActivity_AcceptsActivity(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"p1","type":"parallel","position":{"x":0,"y":0},"children":["a1","a2"]},
			{"id":"a1","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"a2","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}}
		],
		"edges":[],
		"parameters":[]
	}`
	if err := ValidateDynamicWorkflowDefinition(def); err != nil {
		t.Fatalf("expected parallel-of-activities to validate; got %v", err)
	}
}

// TestConditionExtraOutgoingEdgeRejected — Bug 4 regression. A condition
// node with an outgoing edge that is neither its trueBranch nor its
// falseBranch would silently orphan the subgraph at runtime: the dynamic
// workflow only decrements the selected branch's in-degree, so the extra
// target sits with non-zero in-degree forever and never runs.
func TestConditionExtraOutgoingEdgeRejected(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"a","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"b","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"c","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"orphan","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"cond","type":"condition","position":{"x":0,"y":0},"condition":{"expression":"x==1","trueBranch":"b","falseBranch":"c"}}
		],
		"edges":[
			{"source":"a","target":"cond"},
			{"source":"cond","target":"b"},
			{"source":"cond","target":"orphan"}
		],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for condition with edge to non-branch target")
	}
	if !strings.Contains(err.Error(), "neither true_branch nor false_branch") {
		t.Fatalf("expected neither-branch diagnostic; got: %v", err)
	}
}

// TestConditionTooManyOutgoingEdgesRejected — count cap. Even if the
// extra edge happens to land on a known branch, having more than two
// outgoing edges from a condition is structurally meaningless and is
// almost certainly a bug.
func TestConditionTooManyOutgoingEdgesRejected(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"b","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"c","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"cond","type":"condition","position":{"x":0,"y":0},"condition":{"expression":"x==1","trueBranch":"b","falseBranch":"c"}}
		],
		"edges":[
			{"source":"cond","target":"b"},
			{"source":"cond","target":"c"},
			{"source":"cond","target":"b"}
		],
		"parameters":[]
	}`
	err := ValidateDynamicWorkflowDefinition(def)
	if err == nil {
		t.Fatal("expected error for condition with > 2 outgoing edges")
	}
	if !strings.Contains(err.Error(), "max is 2") {
		t.Fatalf("expected max-2 diagnostic; got: %v", err)
	}
}

// TestConditionWithBothBranchesAcceptsTwoEdges — happy path with both
// branches wired. Two outgoing edges, each landing on the right branch:
// must validate.
func TestConditionWithBothBranchesAcceptsTwoEdges(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"b","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"c","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"cond","type":"condition","position":{"x":0,"y":0},"condition":{"expression":"x==1","trueBranch":"b","falseBranch":"c"}}
		],
		"edges":[
			{"source":"cond","target":"b"},
			{"source":"cond","target":"c"}
		],
		"parameters":[]
	}`
	if err := ValidateDynamicWorkflowDefinition(def); err != nil {
		t.Fatalf("expected condition with both branches wired to validate; got %v", err)
	}
}

// TestConditionWithOnlyTrueBranchAcceptsOneEdge — happy path for a
// half-wired condition: only TrueBranch is set, only one outgoing edge,
// pointing at TrueBranch. Must validate.
func TestConditionWithOnlyTrueBranchAcceptsOneEdge(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"b","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"cond","type":"condition","position":{"x":0,"y":0},"condition":{"expression":"x==1","trueBranch":"b","falseBranch":""}}
		],
		"edges":[
			{"source":"cond","target":"b"}
		],
		"parameters":[]
	}`
	if err := ValidateDynamicWorkflowDefinition(def); err != nil {
		t.Fatalf("expected single-branch condition to validate; got %v", err)
	}
}

// TestDisconnectedComponentsAllowed documents that the validator
// intentionally accepts a graph with two unconnected subgraphs. Kahn's
// algorithm consumes each component in parallel, and a workflow author
// might legitimately want this layout (e.g. a "main" subgraph plus an
// "audit" subgraph). If we ever decide to reject this, the test should
// flip; until then it locks in the intentional behavior.
func TestDisconnectedComponentsAllowed(t *testing.T) {
	def := `{
		"nodes":[
			{"id":"a","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"b","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"c","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}},
			{"id":"d","type":"activity","activityName":"AnalyzeDiffEnhancedActivity","position":{"x":0,"y":0}}
		],
		"edges":[
			{"source":"a","target":"b"},
			{"source":"c","target":"d"}
		],
		"parameters":[]
	}`
	if err := ValidateDynamicWorkflowDefinition(def); err != nil {
		t.Fatalf("expected disconnected components to validate; got %v", err)
	}
}
