package workflowstore

import "time"

// WorkflowDefinition is a saved workflow built from the visual editor.
type WorkflowDefinition struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	Definition  string    `json:"definition"` // JSON: nodes, edges, parameters
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// WorkflowRun tracks a single execution of a workflow definition.
type WorkflowRun struct {
	ID           string     `json:"id"`
	DefinitionID string     `json:"definition_id"`
	TemporalID   string     `json:"temporal_id"`
	TemporalRun  string     `json:"temporal_run"`
	Status       string     `json:"status"` // "running", "completed", "failed", "cancelled"
	Input        string     `json:"input"`  // JSON params
	Output       string     `json:"output,omitempty"`
	StartedAt    time.Time  `json:"started_at"`
	FinishedAt   *time.Time `json:"finished_at,omitempty"`
}

// NodeDef describes one node in a workflow graph.
type NodeDef struct {
	ID           string            `json:"id"`
	Type         string            `json:"type"` // "activity", "parallel", "condition"
	ActivityName string            `json:"activityName,omitempty"`
	Config       NodeConfig        `json:"config,omitempty"`
	InputMapping map[string]string `json:"inputMapping,omitempty"` // field -> "nodeID.outputField" or "params.field"
	Children     []string          `json:"children,omitempty"`     // for parallel nodes
	Condition    *ConditionDef     `json:"condition,omitempty"`    // for condition nodes
	Position     Position          `json:"position"`
}

// NodeConfig holds timeout and retry settings for an activity node.
type NodeConfig struct {
	Timeout      string  `json:"timeout,omitempty"`      // e.g. "3m"
	RetryMax     int     `json:"retryMax,omitempty"`
	RetryInitial string  `json:"retryInitial,omitempty"` // e.g. "5s"
	RetryBackoff float64 `json:"retryBackoff,omitempty"`
}

// ConditionDef describes branching logic.
type ConditionDef struct {
	Expression string `json:"expression"` // e.g. "node-1.verdict == PASS"
	TrueBranch string `json:"trueBranch"` // target node ID
	FalseBranch string `json:"falseBranch"`
}

// Position stores canvas coordinates for the UI.
type Position struct {
	X float64 `json:"x"`
	Y float64 `json:"y"`
}

// EdgeDef connects two nodes.
type EdgeDef struct {
	Source string `json:"source"`
	Target string `json:"target"`
}

// ParameterDef describes an input parameter the workflow accepts at trigger time.
type ParameterDef struct {
	Name     string `json:"name"`
	Type     string `json:"type"` // "string", "int", "bool"
	Required bool   `json:"required"`
	Default  string `json:"default,omitempty"`
}

// GraphDef is the full workflow definition stored as JSON.
type GraphDef struct {
	Nodes      []NodeDef      `json:"nodes"`
	Edges      []EdgeDef      `json:"edges"`
	Parameters []ParameterDef `json:"parameters"`
}
