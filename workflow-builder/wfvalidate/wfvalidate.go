// Package wfvalidate validates dynamic workflow definitions built by the
// visual editor before they are persisted or executed.
//
// The validator catches structural problems at save time rather than at run
// time: empty/duplicate node IDs, branches that point at nonexistent nodes,
// parallel nodes with no children, activity nodes with no activity name, and
// node types we explicitly do not yet support (e.g. approval).
//
// Both the production apiserver and the demo server import this package so
// the rules cannot drift between them.
package wfvalidate

import (
	"encoding/json"
	"fmt"
	"sort"

	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/workflowstore"
	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/workflows"
)

// ValidateDynamicWorkflowDefinition checks that a workflow definition JSON
// has a structurally valid graph: non-empty IDs, no duplicates, condition
// branches reference existing nodes, parallel nodes have children, allowed
// node types only, and activity nodes have a non-empty activityName.
//
// The input is the raw JSON string stored in WorkflowDefinition.Definition.
// A nil error means the definition is safe to persist and execute; a non-nil
// error message is intended to be surfaced directly to the UI as the reason
// the save was rejected.
func ValidateDynamicWorkflowDefinition(definition string) error {
	if definition == "" {
		return fmt.Errorf("definition is empty")
	}
	var graph workflowstore.GraphDef
	if err := json.Unmarshal([]byte(definition), &graph); err != nil {
		return fmt.Errorf("invalid definition: %w", err)
	}
	return validateGraph(graph)
}

// validateGraph runs the structural checks against an already-decoded graph.
// Kept private because callers should always go through the JSON entry point —
// a string is what the store and the HTTP handlers actually have.
//
// Known gap: a workflow whose activityName references a plugin-defined node
// type (i.e. one that is not in the static activity registry and falls
// through to PluginActivity dispatch) cannot be validated at save time
// because the validator does not have a handle on the plugin loader. A
// typo in such a name will pass save-time validation and only fail at
// runtime when PluginActivity returns "unknown executor" (or similar).
// The runtime catches this; we do not duplicate the lookup here to avoid
// coupling the validator to the plugin registry.
func validateGraph(graph workflowstore.GraphDef) error {
	// Build an ID set + a type lookup so we can verify branch / child
	// references resolve AND that parallel children are the right node
	// type (only "activity" nodes can be the inline-launched children of
	// a parallel — a condition/parallel/approval listed there would be
	// scheduled at runtime as if it were an activity, with no executor).
	nodeIDs := make(map[string]bool, len(graph.Nodes))
	nodeTypes := make(map[string]string, len(graph.Nodes))
	for _, node := range graph.Nodes {
		if node.ID == "" {
			return fmt.Errorf("node has empty id")
		}
		if nodeIDs[node.ID] {
			return fmt.Errorf("duplicate node id %q", node.ID)
		}
		nodeIDs[node.ID] = true
		nodeTypes[node.ID] = node.Type
	}

	// Build outgoing-edge adjacency so the condition-node check can verify
	// no edge from a condition lands on a node that is neither its
	// trueBranch nor its falseBranch — those would silently fail to
	// propagate at runtime (the dynamic workflow only decrements the
	// selected branch's in-degree).
	outgoing := make(map[string][]string, len(graph.Nodes))
	for _, edge := range graph.Edges {
		outgoing[edge.Source] = append(outgoing[edge.Source], edge.Target)
	}

	for _, node := range graph.Nodes {
		switch node.Type {
		case "activity":
			if node.ActivityName == "" {
				return fmt.Errorf("activity node %q: activityName is required", node.ID)
			}
			if !workflows.IsDynamicActivityAllowed(node.ActivityName) {
				return fmt.Errorf("activity %s is not allowed in user-defined workflows", node.ActivityName)
			}

		case "condition":
			if node.Condition == nil {
				return fmt.Errorf("condition node %q: missing condition definition", node.ID)
			}
			// At least one non-empty branch is required. An entirely empty
			// condition (both branches blank) would be an unreachable
			// dead end — surface that at save time, not run time.
			if node.Condition.TrueBranch == "" && node.Condition.FalseBranch == "" {
				return fmt.Errorf("condition node %q: both true and false branches are empty", node.ID)
			}
			// Each non-empty branch must reference an existing node ID.
			if node.Condition.TrueBranch != "" && !nodeIDs[node.Condition.TrueBranch] {
				return fmt.Errorf("condition node %q: true branch references unknown node %q", node.ID, node.Condition.TrueBranch)
			}
			if node.Condition.FalseBranch != "" && !nodeIDs[node.Condition.FalseBranch] {
				return fmt.Errorf("condition node %q: false branch references unknown node %q", node.ID, node.Condition.FalseBranch)
			}
			// A condition's outgoing edges must be a subset of
			// {TrueBranch, FalseBranch}. The runtime only decrements
			// the in-degree of the selected branch, so any extra
			// outgoing edge is a silent orphan: the target sits with
			// non-zero in-degree forever, never runs, and the
			// visual-builder author has no idea why their downstream
			// subgraph is dead. Reject at save time.
			//
			// Edge counts are also bounded: more than two outgoing
			// edges from a condition is structurally meaningless even
			// if the duplicate edge happens to point at the same
			// branch (the runtime still only decrements once per
			// selected target).
			if outs := outgoing[node.ID]; len(outs) > 0 {
				if len(outs) > 2 {
					return fmt.Errorf("condition node %q: has %d outgoing edges; max is 2 (one per branch)", node.ID, len(outs))
				}
				allowed := map[string]bool{}
				if node.Condition.TrueBranch != "" {
					allowed[node.Condition.TrueBranch] = true
				}
				if node.Condition.FalseBranch != "" {
					allowed[node.Condition.FalseBranch] = true
				}
				for _, t := range outs {
					if !allowed[t] {
						return fmt.Errorf("condition node %q: outgoing edge to %q is neither true_branch nor false_branch (subgraph would be silently orphaned at runtime)", node.ID, t)
					}
				}
			}

		case "parallel":
			// A parallel with zero children is almost certainly a builder
			// bug — at runtime it would no-op and silently propagate.
			if len(node.Children) == 0 {
				return fmt.Errorf("parallel node %q: must have at least one child", node.ID)
			}
			for _, childID := range node.Children {
				if !nodeIDs[childID] {
					return fmt.Errorf("parallel node %q: child %q is not a defined node", node.ID, childID)
				}
				// A parallel that lists itself as a child would dispatch
				// itself recursively at runtime — guaranteed to deadlock
				// (the parent is not yet "complete" so its in-degree never
				// reaches zero) or stack-overflow. Reject at save time.
				if childID == node.ID {
					return fmt.Errorf("parallel node %q: child cannot reference its own id (self-loop)", node.ID)
				}
				// Parallel children are launched inline as activities by
				// the dynamic workflow scheduler. A condition/parallel/
				// approval listed here would be silently scheduled as if
				// it were an activity — the executor lookup would fail
				// at runtime with no obvious explanation. Reject at save
				// time so the visual-builder author sees the offending
				// type immediately.
				if t := nodeTypes[childID]; t != "activity" {
					return fmt.Errorf("parallel node %q: child %q must be type %q, got %q", node.ID, childID, "activity", t)
				}
			}

		case "approval":
			// Approval nodes are recognized by the registry/UI but do not yet
			// have a runtime executor in the dynamic workflow. Reject them at
			// save time so a user does not build a graph that silently fails
			// at execution.
			return fmt.Errorf("approval nodes not yet supported")
		}
	}

	// Cycle detection: an A→B→A cycle would leave both nodes with permanent
	// in-degree > 0 at runtime, the queue would drain, and the workflow
	// would either return early (with "no starting nodes" if both are in
	// the cycle root, which we already catch) or quietly skip the cycle's
	// nodes (if the cycle is downstream of a starting node). Catch this
	// at save time so the visual builder author sees the problem
	// immediately with the offending node names.
	if cycle, err := detectCycles(&graph); err != nil {
		return fmt.Errorf("workflow contains a cycle through nodes %v: %w", cycle, err)
	}
	return nil
}

// detectCycles uses Kahn's algorithm to surface any nodes that participate in
// a directed cycle in the edge set. If the topological sort consumes every
// node, the graph is a DAG and the function returns (nil, nil). Otherwise
// the un-consumed node IDs (those still carrying in-degree > 0 after the
// queue drains) are returned along with a non-nil error.
//
// Self-loops (an edge whose source equals its target) and multi-node cycles
// (A→B→A, A→B→C→A, …) are both caught by the same mechanism: a node sitting
// on a cycle never reaches in-degree zero, so it is never popped from the
// queue.
//
// Disconnected components are NOT rejected here — Kahn's algorithm is happy
// to consume two unrelated subgraphs in parallel as long as each is
// internally acyclic. We document that as intentional: a workflow author
// may legitimately want a "main" graph plus an "audit log" subgraph that
// runs alongside but doesn't connect.
func detectCycles(graph *workflowstore.GraphDef) ([]string, error) {
	inDegree := make(map[string]int, len(graph.Nodes))
	for _, node := range graph.Nodes {
		inDegree[node.ID] = 0
	}
	for _, edge := range graph.Edges {
		// Edges to unknown nodes are NOT a cycle problem — they are a
		// reference error the runtime logs as "edge points to unknown
		// node". detectCycles ignores them so a stray edge does not
		// confuse the cycle report. If both endpoints exist, count the
		// in-degree the same way the runtime does.
		if _, ok := inDegree[edge.Target]; !ok {
			continue
		}
		inDegree[edge.Target]++
	}

	queue := make([]string, 0, len(graph.Nodes))
	for id, d := range inDegree {
		if d == 0 {
			queue = append(queue, id)
		}
	}

	// Adjacency from edges (after filtering out edges to unknown nodes,
	// for the same reason as above).
	adj := make(map[string][]string, len(graph.Nodes))
	for _, edge := range graph.Edges {
		if _, ok := inDegree[edge.Target]; !ok {
			continue
		}
		if _, ok := inDegree[edge.Source]; !ok {
			continue
		}
		adj[edge.Source] = append(adj[edge.Source], edge.Target)
	}

	consumed := 0
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		consumed++
		for _, target := range adj[id] {
			inDegree[target]--
			if inDegree[target] == 0 {
				queue = append(queue, target)
			}
		}
	}

	if consumed == len(inDegree) {
		return nil, nil
	}

	// Remaining nodes (in-degree still > 0) are the cycle. Sort them so
	// the error message is deterministic across runs — the visual builder
	// author should see the same names every time the same broken graph
	// is saved.
	var stuck []string
	for id, d := range inDegree {
		if d > 0 {
			stuck = append(stuck, id)
		}
	}
	sort.Strings(stuck)
	return stuck, fmt.Errorf("cycle detected (Kahn's algorithm could not topologically order %d node(s))", len(stuck))
}
