package pluginloader

import (
	"strings"
	"testing"
)

// TestConvertN8nRejectsEmptyName ensures we no longer silently produce a
// PluginNode named "N8nActivity" for every malformed n8n description.
func TestConvertN8nRejectsEmptyName(t *testing.T) {
	cases := []*N8nDescription{
		nil,
		{},
		{Name: ""},
		{Name: "   "},
		{Name: "-"},
	}
	for i, desc := range cases {
		if _, err := ConvertN8nToPlugin(desc); err == nil {
			t.Errorf("case %d: expected error for desc %+v", i, desc)
		}
	}
}

// TestConvertN8nValidName confirms the happy path still returns a PluginNode.
func TestConvertN8nValidName(t *testing.T) {
	desc := &N8nDescription{
		DisplayName: "Slack",
		Name:        "slack",
		Description: "Send to Slack",
	}
	node, err := ConvertN8nToPlugin(desc)
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if node.Name != "SlackN8nActivity" {
		t.Fatalf("unexpected name: %q", node.Name)
	}
	if node.Source != "n8n" {
		t.Fatalf("expected source n8n, got %q", node.Source)
	}
}

// TestConvertN8nCollectionRecursion verifies sub-properties of collection /
// fixedCollection types make it through into SubProperties.
func TestConvertN8nCollectionRecursion(t *testing.T) {
	desc := &N8nDescription{
		Name:        "tester",
		DisplayName: "Tester",
		Properties: []N8nProperty{
			{
				Name:        "outer",
				DisplayName: "Outer",
				Type:        "collection",
				Options: []N8nOption{
					{
						Name: "first",
						Values: []N8nProperty{
							{Name: "inner1", DisplayName: "Inner 1", Type: "string"},
							{Name: "inner2", DisplayName: "Inner 2", Type: "number"},
						},
					},
				},
			},
		},
	}
	node, err := ConvertN8nToPlugin(desc)
	if err != nil {
		t.Fatalf("ConvertN8nToPlugin: %v", err)
	}
	if len(node.Properties) != 1 {
		t.Fatalf("expected 1 property, got %d", len(node.Properties))
	}
	if len(node.Properties[0].SubProperties) != 2 {
		t.Fatalf("expected 2 sub-properties, got %d", len(node.Properties[0].SubProperties))
	}
	got := []string{
		node.Properties[0].SubProperties[0].Name,
		node.Properties[0].SubProperties[1].Name,
	}
	if got[0] != "inner1" || got[1] != "inner2" {
		t.Fatalf("unexpected sub-property names: %v", got)
	}
}

// TestParseN8nDescriptionEmpty exercises the JSON entry point.
func TestParseN8nDescriptionEmpty(t *testing.T) {
	_, err := ParseN8nDescription([]byte(`{}`))
	if err == nil {
		t.Fatal("expected error for empty n8n description JSON")
	}
	if !strings.Contains(err.Error(), "empty name") {
		t.Fatalf("expected empty-name error, got: %v", err)
	}
}
