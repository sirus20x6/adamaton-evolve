package pluginloader

// PluginNode defines a workflow node loaded from a YAML plugin file.
type PluginNode struct {
	Name        string          `yaml:"name" json:"name"`
	DisplayName string          `yaml:"displayName" json:"displayName"`
	Description string          `yaml:"description" json:"description"`
	Category    string          `yaml:"category" json:"category"`
	Icon        string          `yaml:"icon" json:"icon"`
	IconType    string          `yaml:"iconType" json:"iconType"` // "emoji" (default), "svg", "url"
	Color       string          `yaml:"color" json:"color,omitempty"`
	Version     int             `yaml:"version" json:"version"`
	Properties  []NodeProperty  `yaml:"properties" json:"properties"`
	Credentials []CredentialRef `yaml:"credentials" json:"credentials,omitempty"`
	Executor    ExecutorConfig  `yaml:"executor" json:"executor"`
	Prompt      string          `yaml:"prompt" json:"prompt,omitempty"`
	OutputType  string          `yaml:"outputType" json:"output_type"`
	// Mutating, when true, marks the plugin as having external side-effects
	// (HTTP POSTs, message-bus publishes, write APIs, etc.). The dynamic
	// workflow scheduler reads this flag to override the activity retry
	// policy: mutating activities run with MaximumAttempts=1 because a
	// transient failure between "request received" and "ack returned" must
	// not duplicate the side-effect. Plugin authors set `mutating: true` in
	// the YAML for any node whose executor is not safe to run twice.
	Mutating bool `yaml:"mutating" json:"mutating,omitempty"`
	// Dangerous, when true, marks the plugin as requiring an explicit
	// operator opt-in before it may be invoked from user-defined (visual
	// builder) workflows. The dynamic workflow dispatcher denies
	// dangerous plugins by default, mirroring the deny-by-default policy
	// applied to state-mutating hardcoded activities. Operators opt in by
	// listing the plugin name in the dynamic activity policy (see
	// workflows.DynamicActivityPolicy / WB_DYNAMIC_ALLOWED_DANGEROUS_PLUGINS).
	// Dangerous is orthogonal to Mutating: Mutating tunes the retry policy,
	// Dangerous gates whether the node may run at all.
	Dangerous bool   `yaml:"dangerous" json:"dangerous,omitempty"`
	Source    string `yaml:"-" json:"source"` // "builtin", "community", "n8n"
	FilePath  string `yaml:"-" json:"-"`
	// ParseErrors holds template-validation or other load-time errors detected
	// when the node was first loaded. A non-empty list marks the node as broken;
	// the dispatcher will refuse to execute it rather than failing at runtime.
	ParseErrors []string `yaml:"-" json:"parseErrors,omitempty"`
}

// NodeProperty describes a configurable parameter on a node, modeled after n8n's INodeProperties.
type NodeProperty struct {
	Name           string           `yaml:"name" json:"name"`
	DisplayName    string           `yaml:"displayName" json:"displayName"`
	Type           string           `yaml:"type" json:"type"` // string, number, boolean, options, multiOptions, collection, fixedCollection, json
	Default        interface{}      `yaml:"default" json:"default,omitempty"`
	Required       bool             `yaml:"required" json:"required,omitempty"`
	Description    string           `yaml:"description" json:"description,omitempty"`
	Placeholder    string           `yaml:"placeholder" json:"placeholder,omitempty"`
	Options        []PropertyOption `yaml:"options" json:"options,omitempty"`
	DisplayOptions *DisplayOptions  `yaml:"displayOptions" json:"displayOptions,omitempty"`
	// For collection/fixedCollection types
	SubProperties []NodeProperty `yaml:"subProperties" json:"subProperties,omitempty"`
}

// PropertyOption is a choice in an options or multiOptions field.
type PropertyOption struct {
	Name        string      `yaml:"name" json:"name"`
	Value       interface{} `yaml:"value" json:"value"`
	Description string      `yaml:"description" json:"description,omitempty"`
}

// DisplayOptions controls conditional visibility of a property.
type DisplayOptions struct {
	Show map[string][]interface{} `yaml:"show" json:"show,omitempty"`
	Hide map[string][]interface{} `yaml:"hide" json:"hide,omitempty"`
}

// CredentialRef references a required credential type.
type CredentialRef struct {
	Name     string `yaml:"name" json:"name"`
	Required bool   `yaml:"required" json:"required"`
}

// ExecutorConfig determines how a node is executed at runtime.
type ExecutorConfig struct {
	Type         string            `yaml:"type" json:"type"`                           // "go_function", "agent_prompt", "http_request", "n8n_bridge"
	Function     string            `yaml:"function" json:"function,omitempty"`         // for go_function: name in activityFuncMap
	Agent        string            `yaml:"agent" json:"agent,omitempty"`               // for agent_prompt: codex, gemini, opencode
	URL          string            `yaml:"url" json:"url,omitempty"`                   // for http_request
	Method       string            `yaml:"method" json:"method,omitempty"`             // for http_request
	Headers      map[string]string `yaml:"headers" json:"headers,omitempty"`           // for http_request
	BodyTemplate string            `yaml:"bodyTemplate" json:"bodyTemplate,omitempty"` // for http_request
	Package      string            `yaml:"package" json:"package,omitempty"`           // for n8n_bridge: npm package name
	NodeName     string            `yaml:"nodeName" json:"nodeName,omitempty"`         // for n8n_bridge: n8n node name
}

// CategoryMeta describes a category for the UI palette.
type CategoryMeta struct {
	ID    string `yaml:"id" json:"id"`
	Label string `yaml:"label" json:"label"`
	Icon  string `yaml:"icon" json:"icon"`
	Color string `yaml:"color" json:"color,omitempty"`
	Order int    `yaml:"order" json:"order"`
}
