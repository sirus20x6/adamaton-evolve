package workflows

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"

	ta "github.com/sirus20x6/adamomaton-platform/temporal/activities"
	wba "github.com/sirus20x6/adamomaton-evolve/workflow-builder/activities"
	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/activityregistry"
	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/workflowstore"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// DynamicWorkflowArgs is the input for DynamicWorkflow.
type DynamicWorkflowArgs struct {
	DefinitionID string                 `json:"definition_id"`
	Definition   json.RawMessage        `json:"definition"`
	Params       map[string]interface{} `json:"params"`
}

// DynamicWorkflowResult is the output of a completed dynamic workflow.
type DynamicWorkflowResult struct {
	Outputs map[string]interface{} `json:"outputs"` // keyed by node ID
}

// PluginMutatingLookup, when non-nil, is called by the dynamic workflow
// scheduler to learn whether a plugin-defined node has external
// side-effects (HTTP POSTs, write APIs, message-bus publishes). When the
// lookup returns true the node's activity options are overridden to
// MaximumAttempts=1 so a transient failure between "request received"
// and "ack returned" does not duplicate the side-effect.
//
// The hook is wired at process start from the same place as PluginExecutor
// (typically workers/worker.go) by closing over the *pluginloader.Loader:
//
//	workflows.PluginMutatingLookup = func(name string) bool {
//	    n := loader.Get(name)
//	    return n != nil && n.Mutating
//	}
//
// Leaving the hook nil falls back to "treat all plugins as non-mutating"
// (the historical retry policy). The static workflow already mirrors this
// distinction via mutatingActivityOptions in pr_review_workflow.go.
var PluginMutatingLookup func(nodeName string) bool

// activityFuncMap maps registered activity names to their Go functions.
// This is the bridge between the JSON definition and Temporal's activity
// registry.
//
// Only entries that are also on the allowlist (allowedDynamicActivities)
// belong here — IsDynamicActivityAllowed denies state-mutating activities
// before this map is consulted, so any entry rejected by the allowlist is
// dead code that misleads readers into thinking the activity is reachable
// from a visual-builder workflow. Pass-through entries to the static
// activity registry (which is shared with PR-review workflows) are NOT
// needed here: the static workflows reference activity functions
// directly. This map is exclusively the dynamic-dispatch bridge.
var activityFuncMap = map[string]interface{}{
	"FetchDiffActivity":        ta.FetchDiffActivity,
	"SecurityCheckActivity":    ta.SecurityCheckActivity,
	"PerformanceCheckActivity": ta.PerformanceCheckActivity,
	"ConstCheckActivity":       ta.ConstCheckActivity,
	// CommentForHumanReviewActivity intentionally NOT in this map: it is
	// state-mutating and the allowlist denies it from dynamic workflows.
	// Static (Go-defined) workflows call it directly.
}

// allowedDynamicActivities is the explicit allowlist of activities that may be
// invoked from user-defined (visual builder) workflows. The default policy is
// deny-by-default: only read-only / analysis activities are allowed.
//
// Action activities that mutate external state (Merge, BlockMerge, Approve,
// RequestChanges, AddLabel, SetCommitStatus, NotifySlack, CommentForHumanReview)
// and role-gating activities (ApprovalGate, MultiApprovalGate,
// QuorumApprovalGate, AssignReviewerByRole, NotifyRole, Escalation,
// RolePolicyCheck, RoleRouter) are intentionally NOT in this list. Operators
// who want to expose them must opt in by editing this map and rebuilding.
//
// Plugin-defined nodes (executor types like agent_prompt, http_request,
// n8n_bridge) are not in the static registry and are dispatched via
// PluginActivity. They are allowed by default because they are declared by the
// operator in YAML — see IsDynamicActivityAllowed for the dispatch logic.
//
// TODO(security): consider adding a `dangerous: true` flag on plugin YAML and
// rejecting those by default, mirroring the deny-by-default policy applied to
// hardcoded activities.
var allowedDynamicActivities = map[string]bool{
	// --- Data fetching (read-only) ---
	// Note: FetchPRMetadataActivity, FetchFileTreeActivity, and
	// FetchCommitHistoryActivity were renamed to PRMetadataAnalysis,
	// FileTreeAnalysis, and CommitHistoryAnalysis (Pass 9-10 plugin YAML
	// renames). The new names are agent_prompt-based plugin stubs that
	// reach the dynamic dispatcher via the plugin-fallthrough branch of
	// IsDynamicActivityAllowed; they don't need explicit allowlist
	// entries because the allowlist exists to gate state-mutating
	// activities, and analysis stubs are read-only.
	"FetchDiffActivity": true,

	// --- Security checks (read-only analysis) ---
	"SecurityCheckActivity":           true,
	"SecretsDetectionActivity":        true,
	"SQLInjectionCheckActivity":       true,
	"XSSCheckActivity":                true,
	"AuthCheckActivity":               true,
	"CryptoCheckActivity":             true,
	"DependencyVulnCheckActivity":     true,
	"InputValidationCheckActivity":    true,
	"DeserializationCheckActivity":    true,

	// --- C/C++ checks ---
	"ConstCheckActivity":              true,
	"MemorySafetyCheckActivity":       true,
	"BufferOverflowCheckActivity":     true,
	"RAIICheckActivity":               true,
	"UndefinedBehaviorCheckActivity":  true,
	"CppCastCheckActivity":            true,
	"MoveSemanticCheckActivity":       true,
	"ThreadSafetyCppCheckActivity":    true,
	"STLUsageCheckActivity":           true,
	"HeaderGuardCheckActivity":        true,
	"CppModernizationCheckActivity":   true,
	"ExceptionSafetyCheckActivity":    true,
	"VirtualDestructorCheckActivity":  true,

	// --- Build & CI ---
	"CompilationCheckActivity":          true,
	"LinkCheckActivity":                 true,
	"CMakeCheckActivity":                true,
	"MakefileCheckActivity":             true,
	"CIConfigCheckActivity":             true,
	"DependencyResolutionCheckActivity": true,
	"ABICompatibilityCheckActivity":     true,
	"CrossCompileCheckActivity":         true,

	// --- Performance ---
	"PerformanceCheckActivity":           true,
	"AlgorithmicComplexityCheckActivity": true,
	"MemoryAllocCheckActivity":           true,
	"N1QueryCheckActivity":               true,
	"ConcurrencyCheckActivity":           true,
	"CachingOpportunityCheckActivity":    true,
	"IOEfficiencyCheckActivity":          true,

	// --- Code Quality ---
	"DeadCodeCheckActivity":         true,
	"DuplicationCheckActivity":      true,
	"NamingConventionCheckActivity": true,
	"ComplexityCheckActivity":       true,
	"MagicNumberCheckActivity":      true,
	"ErrorHandlingCheckActivity":    true,
	"LoggingCheckActivity":          true,
	"TODOCheckActivity":             true,

	// --- Testing ---
	"TestCoverageCheckActivity": true,
	"TestQualityCheckActivity":  true,
	"MockingCheckActivity":      true,
	"FlakyTestCheckActivity":    true,
	"TestNamingCheckActivity":   true,
	"BenchmarkCheckActivity":    true,

	// --- Architecture ---
	"SOLIDCheckActivity":           true,
	"CouplingCheckActivity":        true,
	"APIDesignCheckActivity":       true,
	"LayerViolationCheckActivity":  true,
	"DesignPatternCheckActivity":   true,
	"MigrationSafetyCheckActivity": true,

	// --- Compliance & Legal ---
	"GDPRCheckActivity":          true,
	"LicenseCheckActivity":       true,
	"AuditTrailCheckActivity":    true,
	"DataRetentionCheckActivity": true,
	"ExportControlCheckActivity": true,

	// --- Go-specific ---
	"GoErrorHandlingCheckActivity": true,
	"GoroutineLeakCheckActivity":   true,
	"GoRaceCheckActivity":          true,
	"GoContextCheckActivity":       true,
	"GoInterfaceCheckActivity":     true,
	"GoModuleCheckActivity":        true,

	// --- Python-specific ---
	"PythonTypeCheckActivity":      true,
	"PythonAsyncCheckActivity":     true,
	"PythonImportCheckActivity":    true,
	"PythonSecurityCheckActivity":  true,
	"PythonPackagingCheckActivity": true,

	// --- JavaScript / TypeScript ---
	"TypeSafetyCheckActivity":   true,
	"ReactCheckActivity":        true,
	"BundleSizeCheckActivity":   true,
	"NodeSecurityCheckActivity": true,
	"AsyncAwaitCheckActivity":   true,

	// --- Rust ---
	"RustUnsafeCheckActivity":   true,
	"RustLifetimeCheckActivity": true,
	"RustErrorCheckActivity":    true,
	"RustClippyCheckActivity":   true,

	// --- DevOps & Infrastructure ---
	"DockerfileCheckActivity":  true,
	"KubernetesCheckActivity":  true,
	"TerraformCheckActivity":   true,
	"HelmCheckActivity":        true,
	"EnvConfigCheckActivity":   true,

	// --- Documentation ---
	"APIDocCheckActivity":       true,
	"ChangelogCheckActivity":    true,
	"ReadmeCheckActivity":       true,
	"DeprecationCheckActivity":  true,

	// --- Accessibility ---
	"WCAGCheckActivity":         true,
	"ScreenReaderCheckActivity": true,
	"KeyboardNavCheckActivity":  true,

	// --- Agent resources (read-only quota / availability queries) ---
	// Note: DelegateToAgent / DelegateWithFallback / ParallelDelegate
	// invoke external agents and are NOT included here. Add explicitly if
	// the operator wants to expose them.
	//
	// CheckAgentAvailabilityActivity, SelectBestAgentActivity, and
	// GetAgentQuotaActivity were renamed by Stream F to
	// AgentAvailabilityAnalysis, BestAgentSelectionAnalysis, and
	// AgentQuotaAnalysis. The new names are agent_prompt-based plugin
	// stubs and reach the dynamic dispatcher via the plugin-fallthrough
	// branch of IsDynamicActivityAllowed (read-only, so explicit allowlist
	// entries aren't required).
}

// IsDynamicActivityAllowed reports whether a visual-builder workflow may call
// an activity directly. The decision is:
//
//  1. Empty activityName is rejected (defense in depth: a save-time
//     validator should already have caught this, but a runtime check
//     keeps a malformed payload from sneaking past via the
//     plugin-fallthrough branch and turning into an opaque
//     PluginActivity dispatch with no node name).
//  2. If the activity is in the explicit allowlist, allow it.
//  3. If the activity is in the static activity registry but NOT in the
//     allowlist, deny it (this catches state-mutating activities like
//     MergeActivity, ApproveActivity, ApprovalGateActivity, etc.).
//  4. Otherwise (the activity is unknown to the registry), treat it as a
//     plugin-defined node declared by the operator in YAML and allow it.
//     See the TODO on allowedDynamicActivities for a future opt-in
//     mechanism that would harden this branch.
func IsDynamicActivityAllowed(activityName string) bool {
	if activityName == "" {
		return false
	}
	if allowedDynamicActivities[activityName] {
		return true
	}
	if activityregistry.ByName(activityName) != nil {
		// Registered but not on the allowlist -> denied.
		return false
	}
	// Not in the static registry: treat as a plugin/operator-defined node.
	return true
}

// DynamicWorkflow interprets a JSON workflow definition and executes it on
// Temporal.
//
// # Execution model
//
// The workflow walks the graph in topological batches. Within each batch:
//
//   - Activity nodes are launched in parallel and their futures awaited
//     together at the end of the batch.
//   - Parallel nodes fan out their declared children inline, awaiting all
//     child futures before propagating the parallel's outgoing edges.
//   - Condition nodes are evaluated synchronously against the current
//     outputs map and select TrueBranch or FalseBranch for propagation.
//
// # Abort-on-first-batch-error semantics (IMPORTANT for visual-builder authors)
//
// If ANY activity in a batch fails — whether on launch or while awaiting
// the future — the workflow returns an error AFTER all already-launched
// futures in that batch have been awaited (so no future is orphaned),
// but BEFORE any further batches run. Sibling activity outputs that were
// computed in the same batch are discarded along with the partial run:
// the workflow returns an error and only outputs collected from prior
// batches survive in `outputs[]` at the point of failure.
//
// This is deliberate (one bad analysis activity should not let a "merge"
// fan-out keep going), but it surprises visual-builder users who expect
// each branch to run independently. If you need each node's outcome
// captured regardless of failures elsewhere, you must currently model that
// with explicit condition nodes that handle error verdicts.
//
// (Future work: a `ContinueOnError` field on DynamicWorkflowArgs that
// captures errors into outputs[nodeID] = map{"error": ...} and lets
// downstream nodes branch on them. Not implemented today.)
func DynamicWorkflow(ctx workflow.Context, args DynamicWorkflowArgs) (*DynamicWorkflowResult, error) {
	logger := workflow.GetLogger(ctx)

	var graph workflowstore.GraphDef
	if err := json.Unmarshal(args.Definition, &graph); err != nil {
		return nil, fmt.Errorf("parse workflow definition: %w", err)
	}

	if len(graph.Nodes) == 0 {
		return nil, fmt.Errorf("workflow has no nodes")
	}

	// Build lookup maps
	nodeByID := make(map[string]*workflowstore.NodeDef, len(graph.Nodes))
	for i := range graph.Nodes {
		nodeByID[graph.Nodes[i].ID] = &graph.Nodes[i]
	}

	// Build adjacency: which nodes come after each node
	children := make(map[string][]string)
	inDegree := make(map[string]int)
	for _, node := range graph.Nodes {
		inDegree[node.ID] = 0
	}
	for _, edge := range graph.Edges {
		children[edge.Source] = append(children[edge.Source], edge.Target)
		inDegree[edge.Target]++
	}

	// Find starting nodes (zero in-degree)
	var queue []string
	enqueued := make(map[string]bool)
	for _, node := range graph.Nodes {
		if inDegree[node.ID] == 0 {
			queue = append(queue, node.ID)
			enqueued[node.ID] = true
		}
	}

	if len(queue) == 0 {
		return nil, fmt.Errorf("workflow has no starting nodes (cycle detected)")
	}

	// enqueueIfReady decrements in-degree for a target and enqueues it if it
	// hits zero. It guards against double-enqueue (so the same node never runs
	// twice) and against negative in-degree (which would indicate a graph
	// inconsistency, e.g. duplicate edges between the same pair of nodes).
	enqueueIfReady := func(target string) {
		if _, exists := inDegree[target]; !exists {
			logger.Warn("dynamic workflow: edge points to unknown node", "target", target)
			return
		}
		if inDegree[target] <= 0 {
			logger.Warn("dynamic workflow: in-degree underflow, skipping decrement",
				"target", target, "current", inDegree[target])
			return
		}
		inDegree[target]--
		if inDegree[target] == 0 && !enqueued[target] {
			queue = append(queue, target)
			enqueued[target] = true
		}
	}

	// Execute in topological order
	outputs := make(map[string]interface{})
	// Store params so nodes can reference them
	outputs["params"] = args.Params

	for len(queue) > 0 {
		// Execute all ready nodes in parallel
		var batch []string
		batch, queue = queue, nil

		// Track futures from activity-style nodes so we can await them after
		// launching the entire batch. This avoids orphaned futures: even if
		// one node in the batch fails to launch, the others have already
		// been started and we await all of them before returning the error.
		//
		// IMPORTANT: ordering here is replay-critical. Map iteration in Go is
		// randomized, so awaiting `for nodeID, future := range futures`
		// would let two replays of the same history visit the same futures
		// in different orders, pick a different "first error", and step on
		// Temporal's nondeterminism guard. We use a slice keyed by the
		// deterministic batch traversal order instead.
		type pendingActivity struct {
			ID string
			F  workflow.Future
		}
		var futures []pendingActivity

		// Track condition decisions separately. We process them after all
		// activity futures complete, then handle them in the propagation
		// phase. This avoids the previous `continue` that skipped child
		// propagation for sibling activity nodes in the same batch.
		conditionTargets := make(map[string]string) // condition node ID -> target node ID ("" means no branch)
		conditionResolved := make(map[string]bool)

		// Track parallel children so propagation can handle them (their
		// outputs are written inline; we still need to decrement edges that
		// point at them). The slice preserves node.Children order, which is
		// deterministic across replays — append in iteration order, never
		// in map order.
		parallelChildren := make(map[string][]string) // parallel node ID -> child node IDs that ran

		// Errors collected during launch / parallel-child await / activity
		// await. We await everything before returning so no future is
		// orphaned, then errors.Join the lot at the end.
		//
		// Why a slice rather than a single first-error: if a parallel
		// sub-batch in this iteration succeeds at LAUNCH but fails at
		// AWAIT, AND a sibling activity ALSO fails at launch, the previous
		// implementation reported only the launch failure and silently
		// dropped the parallel's awaitErr. errors.Join preserves both so
		// operators see the full picture; tests below pin this property.
		var batchErrs []error
		appendErr := func(err error) {
			if err != nil {
				batchErrs = append(batchErrs, err)
			}
		}

		for _, nodeID := range batch {
			node := nodeByID[nodeID]
			if node == nil {
				appendErr(fmt.Errorf("node %s: not found in graph", nodeID))
				continue
			}
			switch node.Type {
			case "activity":
				future, err := executeActivityNode(ctx, node, outputs)
				if err != nil {
					appendErr(fmt.Errorf("node %s: %w", nodeID, err))
					continue
				}
				futures = append(futures, pendingActivity{ID: nodeID, F: future})

			case "parallel":
				// Fan out children immediately. Launch all child futures
				// before awaiting any so a launch failure on one child
				// does not orphan the others.
				if len(node.Children) == 0 {
					// A parallel with no children is almost certainly a
					// misconfigured definition (the save-time validator
					// rejects it now, but older saved workflows may
					// still hit this branch).
					logger.Warn("dynamic workflow: parallel node has zero children, no-op",
						"node", nodeID)
				}
				// Use a slice keyed by node.Children order (deterministic
				// across replays). A map here would let two replays
				// pick a different first error and trip Temporal's
				// nondeterminism guard.
				type pendingChild struct {
					ID string
					F  workflow.Future
				}
				var childFutures []pendingChild
				var firstChildErr error
				for _, childID := range node.Children {
					childNode := nodeByID[childID]
					if childNode == nil {
						if firstChildErr == nil {
							firstChildErr = fmt.Errorf("parallel node %s: child %s not found", nodeID, childID)
						}
						continue
					}
					f, err := executeActivityNode(ctx, childNode, outputs)
					if err != nil {
						if firstChildErr == nil {
							firstChildErr = fmt.Errorf("parallel child %s: %w", childID, err)
						}
						continue
					}
					childFutures = append(childFutures, pendingChild{ID: childID, F: f})
				}
				// Await all launched child futures regardless of partial
				// launch errors so we do not orphan any of them. Iteration
				// order is the launch order (== node.Children order), which
				// is deterministic across replays.
				var awaitErr error
				ranChildren := make([]string, 0, len(childFutures))
				for _, pc := range childFutures {
					var result interface{}
					if err := pc.F.Get(ctx, &result); err != nil {
						if awaitErr == nil {
							awaitErr = fmt.Errorf("parallel child %s failed: %w", pc.ID, err)
						}
						continue
					}
					outputs[pc.ID] = result
					ranChildren = append(ranChildren, pc.ID)
				}
				// Surface BOTH a launch failure and an await failure
				// from the same parallel block, AND keep collecting
				// across siblings. The previous implementation gated
				// this on `if launchErr == nil` which silently dropped
				// later errors when an earlier sibling had already
				// failed.
				appendErr(firstChildErr)
				appendErr(awaitErr)
				// The output of a parallel node is a small, typed
				// summary rather than a magic-string sentinel. Downstream
				// nodes can introspect children_completed via dotted
				// references (e.g. `pNode.children_completed == 0` to
				// branch on a no-op parallel).
				outputs[nodeID] = map[string]interface{}{
					"type":               "parallel",
					"children_completed": len(ranChildren),
				}
				parallelChildren[nodeID] = ranChildren

			case "condition":
				if node.Condition == nil {
					appendErr(fmt.Errorf("condition node %s: missing condition definition", nodeID))
					continue
				}
				result := evaluateCondition(ctx, node.Condition, outputs)
				outputs[nodeID] = result
				target := node.Condition.FalseBranch
				if result {
					target = node.Condition.TrueBranch
				}
				conditionTargets[nodeID] = target
				conditionResolved[nodeID] = true

			case "approval":
				// Approval nodes (human-in-the-loop gates) are recognized
				// by the validator but not yet implemented at runtime.
				// Fail-fast with an explicit message so operators don't
				// see the generic "unknown node type" error and waste
				// time wondering whether the type is mistyped.
				appendErr(fmt.Errorf("approval nodes are not yet supported (saw node %s)", nodeID))

			default:
				appendErr(fmt.Errorf("node %s: unknown node type %q", nodeID, node.Type))
			}
		}

		// Await all activity futures. We collect every error (errors.Join
		// at the end) but always await everything so no future is orphaned
		// mid-batch. The slice preserves the deterministic batch traversal
		// order — see the comment on `futures` above for why this matters
		// on replay. We intentionally only retain the FIRST activity-await
		// error to keep the test-friendly determinism property of the
		// previous implementation; sibling errors at this layer are
		// usually duplicates of an upstream root cause and would just add
		// noise. Cross-layer (launch + await) errors ARE preserved via
		// the same batchErrs slice.
		var awaitFirstErr error
		for _, p := range futures {
			var result interface{}
			if err := p.F.Get(ctx, &result); err != nil {
				if awaitFirstErr == nil {
					awaitFirstErr = fmt.Errorf("node %s failed: %w", p.ID, err)
				}
				continue
			}
			outputs[p.ID] = result
		}
		appendErr(awaitFirstErr)

		if len(batchErrs) > 0 {
			return nil, errors.Join(batchErrs...)
		}

		// Propagation pass: handle activity children, parallel grandchildren,
		// and condition explicit targets in a single, unified pass that uses
		// enqueueIfReady to guard against double-enqueue and negative
		// in-degree.
		for _, nodeID := range batch {
			node := nodeByID[nodeID]
			if node == nil {
				continue
			}
			switch node.Type {
			case "parallel":
				// Decrement in-edges into the parallel's children: they ran
				// inline and we need to propagate their completion. Then
				// also propagate the parallel node's own outgoing edges.
				for _, childID := range parallelChildren[nodeID] {
					for _, t := range children[childID] {
						enqueueIfReady(t)
					}
				}
				for _, t := range children[nodeID] {
					enqueueIfReady(t)
				}

			case "condition":
				if !conditionResolved[nodeID] {
					continue
				}
				target := conditionTargets[nodeID]
				if target == "" {
					// Empty branch means: stop this path. This is a
					// documented behavior, not an error. The user is
					// expected to either provide both branches or
					// explicitly leave one empty as a sink.
					logger.Debug("dynamic workflow: condition branch empty, stopping path",
						"node", nodeID, "result", outputs[nodeID])
					continue
				}
				// Only decrement the SELECTED target. Unselected branches
				// remain at their current in-degree; if their only
				// inbound edge was from this condition, they stay
				// unreached, which is the desired semantic for a
				// branching condition. If a downstream node has fan-in
				// from other paths, those paths will continue to
				// progress independently.
				enqueueIfReady(target)

			default:
				// Activity (or unknown type already errored) — propagate
				// to direct children.
				for _, t := range children[nodeID] {
					enqueueIfReady(t)
				}
			}
		}
	}

	// Remove params from outputs
	delete(outputs, "params")

	return &DynamicWorkflowResult{Outputs: outputs}, nil
}

// executeActivityNode launches a single activity and returns its future.
// If the activity has a native Go function, it's called directly.
// Otherwise, it falls back to PluginActivity which dispatches via the executor system.
//
// Retry policy:
//   - Default: MaximumAttempts=3 with exponential backoff (read-only /
//     analysis activities are safe to retry).
//   - When the activity is a plugin and PluginMutatingLookup reports the
//     plugin as state-mutating (HTTP POSTs, write APIs, message-bus
//     publishes), MaximumAttempts is forced to 1 — a network blip
//     between "request received" and "ack returned" must not duplicate
//     the side-effect. This mirrors the pattern that pr_review_workflow
//     uses for static MergeActivity/CommentForHumanReview.
//   - The Mutating override happens BEFORE node.Config.RetryMax so an
//     operator cannot accidentally re-enable retries on a mutating
//     activity from the visual builder. (Auditors who want retries on a
//     mutating node must add their own idempotency layer at the
//     executor implementation, then drop the `mutating` flag in YAML.)
func executeActivityNode(ctx workflow.Context, node *workflowstore.NodeDef, outputs map[string]interface{}) (workflow.Future, error) {
	if !IsDynamicActivityAllowed(node.ActivityName) {
		return nil, fmt.Errorf("activity %s is not allowed in user-defined workflows", node.ActivityName)
	}

	logger := workflow.GetLogger(ctx)
	actFn, hasGoFunc := activityFuncMap[node.ActivityName]

	// Build activity options from node config
	opts := workflow.ActivityOptions{
		StartToCloseTimeout: 3 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    5 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    1 * time.Minute,
			MaximumAttempts:    3,
		},
	}

	// Mutating-plugin override. Plugins are dispatched via PluginActivity
	// (the !hasGoFunc path); native Go activities have their retry policy
	// controlled at their call sites in the static workflow. We honor the
	// Mutating flag for plugin-defined nodes and document where it's read.
	mutating := !hasGoFunc && PluginMutatingLookup != nil && PluginMutatingLookup(node.ActivityName)
	if mutating {
		opts.RetryPolicy.MaximumAttempts = 1
	}

	if node.Config.Timeout != "" {
		if d, err := time.ParseDuration(node.Config.Timeout); err == nil {
			opts.StartToCloseTimeout = d
		} else {
			logger.Warn("dynamic workflow: invalid node timeout, using default",
				"node", node.ID, "configured_timeout", node.Config.Timeout,
				"default", opts.StartToCloseTimeout, "error", err)
		}
	}
	// node.Config.RetryMax is honored for non-mutating plugins. For
	// mutating plugins we ignore it: the operator cannot accidentally
	// re-enable retries on a side-effecting node from the visual builder.
	if node.Config.RetryMax > 0 && !mutating {
		opts.RetryPolicy.MaximumAttempts = int32(node.Config.RetryMax)
	} else if node.Config.RetryMax > 0 && mutating {
		logger.Warn("dynamic workflow: ignoring retry_max on mutating plugin",
			"node", node.ID, "plugin", node.ActivityName,
			"requested_retry_max", node.Config.RetryMax)
	}
	if node.Config.RetryInitial != "" {
		if d, err := time.ParseDuration(node.Config.RetryInitial); err == nil {
			opts.RetryPolicy.InitialInterval = d
		} else {
			logger.Warn("dynamic workflow: invalid node retry_initial, using default",
				"node", node.ID, "configured_retry_initial", node.Config.RetryInitial,
				"default", opts.RetryPolicy.InitialInterval, "error", err)
		}
	}
	if node.Config.RetryBackoff > 0 {
		opts.RetryPolicy.BackoffCoefficient = node.Config.RetryBackoff
	}

	actCtx := workflow.WithActivityOptions(ctx, opts)

	// Resolve input from mappings. The contract is:
	//  - empty InputMapping  -> pass nil (the activity should expect either
	//    no args, or its own way of obtaining inputs).
	//  - non-empty mapping   -> pass the resolved map[string]interface{} as-is.
	//    Activities are responsible for shape-matching their args. We do NOT
	//    collapse a single-key map into the bare value; that heuristic
	//    produced surprising mismatches between the schema declared in the
	//    visual builder and the activity signature.
	input := resolveInput(ctx, node, outputs)

	if hasGoFunc {
		// Fast path: native Go activity function
		return workflow.ExecuteActivity(actCtx, actFn, input), nil
	}

	// Fallback: dispatch via the generic PluginActivity
	pluginArgs := wba.PluginActivityArgs{
		NodeName: node.ActivityName,
	}
	if m, ok := input.(map[string]interface{}); ok {
		pluginArgs.Input = m
	} else if input != nil {
		pluginArgs.Input = map[string]interface{}{"_value": input}
	}
	return workflow.ExecuteActivity(actCtx, wba.PluginActivity, pluginArgs), nil
}

// resolveInput builds the activity input by resolving input mappings.
// Mappings reference "params.field" or "nodeID" or "nodeID.field".
//
// Semantics:
//   - empty mapping: return nil
//   - any other case: return the resolved map[string]interface{} as-is
//
// Activities are responsible for accepting a map shape; the caller wraps the
// value for plugin dispatch when needed.
func resolveInput(ctx workflow.Context, node *workflowstore.NodeDef, outputs map[string]interface{}) interface{} {
	if len(node.InputMapping) == 0 {
		return nil
	}

	result := make(map[string]interface{}, len(node.InputMapping))
	for field, ref := range node.InputMapping {
		result[field] = resolveRef(ctx, ref, outputs)
	}
	return result
}

// resolveRef resolves a reference like "params.pr_number" or "node-1" or
// "node-1.verdict". The optional ctx is used purely to surface warnings
// when a JSON round-trip fails (typically because the value is not
// JSON-serializable). A nil ctx silences the warnings, which is acceptable
// for non-workflow callers (like the unit test for resolveRef itself).
//
// Note: resolveRef intentionally returns nil for missing keys without
// logging — that is a normal occurrence (e.g. a condition referencing a
// node that hasn't run yet, or a participant looking up an optional param).
// Only marshal/unmarshal failures are noisy, because they indicate a real
// type mismatch the author should hear about.
func resolveRef(ctx workflow.Context, ref string, outputs map[string]interface{}) interface{} {
	parts := strings.SplitN(ref, ".", 2)
	source := parts[0]

	val, ok := outputs[source]
	if !ok {
		return nil
	}

	if len(parts) == 1 {
		return val
	}

	field := parts[1]

	// If val is a map, look up the field
	switch v := val.(type) {
	case map[string]interface{}:
		return v[field]
	default:
		// Try JSON round-trip for struct types. Marshal/unmarshal failures
		// here mean a real type problem (e.g. a non-serializable runtime
		// value, or a JSON shape that isn't a map). Surface them as warnings
		// so an author with a typo'd ref doesn't silently get nil.
		data, err := json.Marshal(val)
		if err != nil {
			if ctx != nil {
				workflow.GetLogger(ctx).Warn("dynamic workflow: ref marshal failed",
					"ref", ref, "error", err)
			}
			return nil
		}
		var m map[string]interface{}
		if err := json.Unmarshal(data, &m); err != nil {
			if ctx != nil {
				workflow.GetLogger(ctx).Warn("dynamic workflow: ref unmarshal failed (value not a JSON object)",
					"ref", ref, "error", err)
			}
			return nil
		}
		return m[field]
	}
}

// evaluateCondition checks a simple condition expression against outputs.
// Supports "<ref> == <literal>" and "<ref> != <literal>" plus a bare
// "<ref>" truthy check. Literal RHS values may be quoted with single or
// double quotes; numeric values are compared as float64 when possible.
//
// The ctx parameter is used to log warnings on malformed expressions; it is
// optional in the sense that a nil-equivalent (no-op) logger path is fine
// because workflow.GetLogger never returns nil during a real workflow.
func evaluateCondition(ctx workflow.Context, cond *workflowstore.ConditionDef, outputs map[string]interface{}) bool {
	logger := workflow.GetLogger(ctx)
	expr := strings.TrimSpace(cond.Expression)
	if expr == "" {
		logger.Warn("dynamic workflow: empty condition expression, treating as false")
		return false
	}

	// Pick the LEFTMOST comparison operator regardless of which it is,
	// then split the expression on it. The previous implementation
	// always checked "!=" first, which mis-parsed expressions like
	// `"a == b != c"` as `("a == b") != ("c")` because it grabbed the
	// rightmost-by-syntax operator instead of the leftmost. The
	// documented contract is leftmost-wins (so the first operator the
	// author wrote is what gets honored), so the implementation needs
	// to compare indices and pick whichever appears first.
	neIdx := strings.Index(expr, "!=")
	eqIdx := strings.Index(expr, "==")
	switch {
	case neIdx >= 0 && (eqIdx < 0 || neIdx < eqIdx):
		ref := strings.TrimSpace(expr[:neIdx])
		expected := strings.TrimSpace(expr[neIdx+2:])
		actual := resolveRef(ctx, ref, outputs)
		if actual == nil {
			// Common cause: typo'd ref or a node that hasn't run yet.
			// The condition will silently take the FalseBranch (since
			// nil != <anything> is true → !true == false for `!=` is
			// false). Surface it so authors can debug.
			logger.Warn("dynamic workflow: condition ref resolved to nil",
				"expression", expr, "ref", ref)
		}
		return !valuesEqual(actual, expected)
	case eqIdx >= 0:
		ref := strings.TrimSpace(expr[:eqIdx])
		expected := strings.TrimSpace(expr[eqIdx+2:])
		actual := resolveRef(ctx, ref, outputs)
		if actual == nil {
			logger.Warn("dynamic workflow: condition ref resolved to nil",
				"expression", expr, "ref", ref)
		}
		return valuesEqual(actual, expected)
	}

	// Bare reference: truthy check using a type-aware predicate.
	val := resolveRef(ctx, expr, outputs)
	if val == nil {
		logger.Warn("dynamic workflow: condition ref resolved to nil (treated as falsy)",
			"expression", expr)
	}
	return isTruthy(val)
}

// unquote strips a single pair of matching surrounding single or double
// quotes from a literal. Unquoted input is returned as-is.
func unquote(s string) string {
	if len(s) >= 2 {
		first, last := s[0], s[len(s)-1]
		if (first == '"' && last == '"') || (first == '\'' && last == '\'') {
			return s[1 : len(s)-1]
		}
	}
	return s
}

// valuesEqual compares a runtime value (typically a JSON-decoded
// interface{}) against an expression literal (always a string). It first
// strips quotes from the literal, then attempts numeric comparison if both
// sides parse as float64. Otherwise it falls back to string equality on the
// stringified runtime value. Boolean literals "true"/"false" are also
// recognized.
func valuesEqual(actual interface{}, expected string) bool {
	expected = unquote(expected)

	// Boolean literal handling.
	if expected == "true" || expected == "false" {
		want := expected == "true"
		if b, ok := actual.(bool); ok {
			return b == want
		}
		// fall through: maybe the runtime side is "true"/"false" string
	}

	// Numeric comparison: succeeds only when both sides parse as float64.
	// Use a tolerance so JSON-decoded sums (e.g. 0.1+0.2 == 0.3) compare
	// equal — bare float == on those returns false because of IEEE 754
	// rounding, which is a surprise for visual-builder authors writing
	// `result.score == 0.3` against a tally-summed score. NaN compares
	// unequal to itself per IEEE 754, so we reject NaN on either side
	// rather than falling through to a string compare that would
	// accidentally make `NaN == NaN` true via the "<nil>"-style
	// stringification path.
	if expF, ok := parseFloat(expected); ok {
		if actF, ok2 := toFloat(actual); ok2 {
			if math.IsNaN(expF) || math.IsNaN(actF) {
				return false
			}
			const epsilon = 1e-9
			return math.Abs(expF-actF) < epsilon
		}
	}

	// String fallback. Render the runtime value with %v so structured
	// types degrade gracefully.
	return fmt.Sprintf("%v", actual) == expected
}

// parseFloat is a thin wrapper around strconv.ParseFloat that returns
// (value, true) only on a clean parse of the entire string.
func parseFloat(s string) (float64, bool) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, false
	}
	return f, true
}

// toFloat extracts a float64 from common numeric runtime types. JSON
// decoding produces float64, but explicit numeric types from Go activity
// returns are also handled.
func toFloat(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	case string:
		// A string runtime value is NOT auto-coerced to a number; the
		// caller controls that via expected-side parsing in valuesEqual.
		// But when the user explicitly wrote a numeric LHS expression
		// (rare but possible), we want to allow it.
		return parseFloat(n)
	default:
		return 0, false
	}
}

// isTruthy implements a type-aware truthy check for use in bare-reference
// condition expressions. The rules:
//   - nil          -> false
//   - bool         -> the value
//   - numeric zero -> false (regardless of int/float type)
//   - empty string -> false
//   - empty slice/map/array -> false
//   - everything else -> true
//
// Note: the string "0" is truthy (it's a non-empty string), matching the
// behavior of typical scripting languages and what most users expect.
func isTruthy(v interface{}) bool {
	if v == nil {
		return false
	}
	switch x := v.(type) {
	case bool:
		return x
	case string:
		return x != ""
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int() != 0
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return rv.Uint() != 0
	case reflect.Float32, reflect.Float64:
		return rv.Float() != 0
	case reflect.Slice, reflect.Map, reflect.Array:
		return rv.Len() > 0
	case reflect.Ptr, reflect.Interface:
		return !rv.IsNil()
	}
	// Anything else (struct, etc.) is treated as truthy if non-zero.
	return !rv.IsZero()
}
