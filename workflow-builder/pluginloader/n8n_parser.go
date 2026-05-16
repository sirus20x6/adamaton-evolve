package pluginloader

import (
	"encoding/json"
	"fmt"
	"strings"
)

// N8nDescription matches the relevant fields from n8n's INodeTypeDescription.
type N8nDescription struct {
	DisplayName string          `json:"displayName"`
	Name        string          `json:"name"`
	Icon        string          `json:"icon"`
	Group       []string        `json:"group"`
	Version     interface{}     `json:"version"` // can be int or []int
	Description string          `json:"description"`
	Credentials []N8nCredential `json:"credentials"`
	Properties  []N8nProperty   `json:"properties"`
	Package     string          `json:"_package"`
}

// N8nCredential is a credential reference in an n8n node.
type N8nCredential struct {
	Name     string `json:"name"`
	Required bool   `json:"required"`
}

// N8nProperty is a property definition in an n8n node.
type N8nProperty struct {
	DisplayName    string           `json:"displayName"`
	Name           string           `json:"name"`
	Type           string           `json:"type"`
	Default        interface{}      `json:"default"`
	Required       bool             `json:"required"`
	Description    string           `json:"description"`
	Placeholder    string           `json:"placeholder"`
	Options        []N8nOption      `json:"options"`
	DisplayOptions *N8nDisplayOpts  `json:"displayOptions"`
}

// N8nOption is an option in an n8n property. For collection / fixedCollection
// property types, n8n nests further property definitions under `values`.
type N8nOption struct {
	Name        string        `json:"name"`
	Value       interface{}   `json:"value"`
	Description string        `json:"description"`
	Values      []N8nProperty `json:"values"`
}

// N8nDisplayOpts maps to n8n's displayOptions.
type N8nDisplayOpts struct {
	Show map[string][]interface{} `json:"show"`
	Hide map[string][]interface{} `json:"hide"`
}

// ParseN8nDescription converts an n8n node description to a PluginNode.
func ParseN8nDescription(data []byte) (*PluginNode, error) {
	var desc N8nDescription
	if err := json.Unmarshal(data, &desc); err != nil {
		return nil, fmt.Errorf("parse n8n description: %w", err)
	}

	return ConvertN8nToPlugin(&desc)
}

// ConvertN8nToPlugin converts an N8nDescription to a PluginNode. It returns
// an error if mandatory fields (notably Name) are empty — silently producing
// a plugin called "N8nActivity" (the result of name-mapping the empty string)
// for every malformed description hides bugs.
func ConvertN8nToPlugin(desc *N8nDescription) (*PluginNode, error) {
	if desc == nil {
		return nil, fmt.Errorf("n8n description is nil")
	}
	if strings.TrimSpace(desc.Name) == "" {
		return nil, fmt.Errorf("n8n description has empty name")
	}

	activityName, err := n8nToActivityName(desc.Name)
	if err != nil {
		return nil, fmt.Errorf("convert n8n name: %w", err)
	}

	node := &PluginNode{
		Name:        activityName,
		DisplayName: desc.DisplayName,
		Description: desc.Description,
		Category:    n8nCategoryFromGroup(desc.Group),
		Icon:        n8nIconToEmoji(desc.Icon),
		IconType:    "emoji",
		Version:     1,
		OutputType:  "object",
		Source:      "n8n",
		Executor: ExecutorConfig{
			Type:     "n8n_bridge",
			Package:  desc.Package,
			NodeName: desc.Name,
		},
	}

	// Convert credentials
	for _, cred := range desc.Credentials {
		node.Credentials = append(node.Credentials, CredentialRef{
			Name:     cred.Name,
			Required: cred.Required,
		})
	}

	// Convert properties
	for _, prop := range desc.Properties {
		np := convertN8nProperty(prop)
		node.Properties = append(node.Properties, np)
	}

	return node, nil
}

func convertN8nProperty(prop N8nProperty) NodeProperty {
	np := NodeProperty{
		Name:        prop.Name,
		DisplayName: prop.DisplayName,
		Type:        mapN8nPropertyType(prop.Type),
		Default:     prop.Default,
		Required:    prop.Required,
		Description: prop.Description,
		Placeholder: prop.Placeholder,
	}

	// Convert options. For collection / fixedCollection types, n8n nests
	// sub-properties under each option's `values` array — recurse so the UI
	// gets the full tree rather than a single level.
	isCollection := prop.Type == "collection" || prop.Type == "fixedCollection"
	for _, opt := range prop.Options {
		po := PropertyOption{
			Name:        opt.Name,
			Value:       opt.Value,
			Description: opt.Description,
		}
		np.Options = append(np.Options, po)

		if isCollection && len(opt.Values) > 0 {
			for _, sub := range opt.Values {
				np.SubProperties = append(np.SubProperties, convertN8nProperty(sub))
			}
		}
	}

	// Convert display options
	if prop.DisplayOptions != nil {
		np.DisplayOptions = &DisplayOptions{
			Show: prop.DisplayOptions.Show,
			Hide: prop.DisplayOptions.Hide,
		}
	}

	return np
}

func mapN8nPropertyType(t string) string {
	switch t {
	case "string", "number", "boolean", "options", "multiOptions", "json":
		return t
	case "collection", "fixedCollection":
		return t
	case "resourceLocator":
		return "string"
	case "notice":
		return "string" // display-only in n8n, we treat as text
	default:
		return "string"
	}
}

func n8nToActivityName(name string) (string, error) {
	// myApi -> MyApiN8nActivity. Reject empty or all-separator inputs so we
	// don't produce the same "N8nActivity" for every malformed description.
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return "", fmt.Errorf("empty n8n node name")
	}
	parts := strings.Split(trimmed, "-")
	var result string
	for _, p := range parts {
		if len(p) > 0 {
			result += strings.ToUpper(p[:1]) + p[1:]
		}
	}
	if result == "" {
		return "", fmt.Errorf("invalid n8n node name %q", name)
	}
	return result + "N8nActivity", nil
}

func n8nCategoryFromGroup(groups []string) string {
	if len(groups) == 0 {
		return "n8n"
	}
	// Map common n8n groups to our categories
	for _, g := range groups {
		switch strings.ToLower(g) {
		case "transform":
			return "n8n_transform"
		case "trigger":
			return "n8n_trigger"
		case "output":
			return "n8n_action"
		}
	}
	return "n8n"
}

func n8nIconToEmoji(icon string) string {
	// n8n icons are like "file:slack.svg" or "fa:faEnvelope"
	// We can't render SVGs directly, so map common ones to emoji
	if strings.HasPrefix(icon, "fa:") {
		switch icon {
		case "fa:faEnvelope":
			return "📧"
		case "fa:faDatabase":
			return "🗄️"
		case "fa:faCode":
			return "💻"
		case "fa:faGlobe":
			return "🌐"
		}
	}
	return "🔌" // default for n8n nodes
}
