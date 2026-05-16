package executor

import (
	"context"
	"fmt"
	"sync"

	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/pluginloader"
)

// Executor runs a plugin node's logic.
type Executor interface {
	Execute(ctx context.Context, node *pluginloader.PluginNode, input map[string]interface{}) (interface{}, error)
}

// Registry maps executor type strings to implementations.
type Registry struct {
	mu        sync.RWMutex
	executors map[string]Executor
}

// NewRegistry creates an executor registry with default executors registered.
//
// Note: the default registry uses the package-level DefaultGoExecutor for
// "go_function". If the calling worker wants a separate function namespace,
// instantiate a fresh registry and register a fresh GoExecutor on it.
func NewRegistry() *Registry {
	r := &Registry{executors: make(map[string]Executor)}
	// Default registrations. Errors here would indicate a programmer mistake
	// (registering the same key twice from defaults), so we panic.
	if err := r.Register("go_function", DefaultGoExecutor); err != nil {
		panic(err)
	}
	if err := r.Register("agent_prompt", &AgentExecutor{}); err != nil {
		panic(err)
	}
	if err := r.Register("http_request", &HTTPExecutor{}); err != nil {
		panic(err)
	}
	if err := r.Register("n8n_bridge", &N8nExecutor{}); err != nil {
		panic(err)
	}
	return r
}

// Register adds an executor for a given type. Returns an error if the type
// is already registered — silent overwrites have caused real bugs where a
// later init() clobbered a custom executor that an earlier init() carefully
// installed.
func (r *Registry) Register(execType string, exec Executor) error {
	if execType == "" {
		return fmt.Errorf("executor type may not be empty")
	}
	if exec == nil {
		return fmt.Errorf("executor for type %q is nil", execType)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.executors[execType]; exists {
		return fmt.Errorf("executor type %q is already registered", execType)
	}
	r.executors[execType] = exec
	return nil
}

// Replace forcibly overwrites the executor for the given type. Use only when
// the caller genuinely needs to swap an executor (e.g. tests).
func (r *Registry) Replace(execType string, exec Executor) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.executors[execType] = exec
}

// Lookup returns the executor for the given type.
func (r *Registry) Lookup(execType string) (Executor, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	exec, ok := r.executors[execType]
	return exec, ok
}

// Execute runs the appropriate executor for a plugin node.
func (r *Registry) Execute(ctx context.Context, node *pluginloader.PluginNode, input map[string]interface{}) (interface{}, error) {
	exec, ok := r.Lookup(node.Executor.Type)
	if !ok {
		return nil, fmt.Errorf("unknown executor type: %s", node.Executor.Type)
	}
	return exec.Execute(ctx, node, input)
}

// DefaultRegistry is the global executor registry.
var DefaultRegistry = NewRegistry()
