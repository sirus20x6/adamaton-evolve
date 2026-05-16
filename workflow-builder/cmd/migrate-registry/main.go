// Converts the hardcoded activity registry to YAML plugin files.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/activityregistry"
	"gopkg.in/yaml.v3"
)

// goFunctionActivities are the 6 activities with actual Go implementations.
var goFunctionActivities = map[string]string{
	"FetchDiffActivity":             "FetchDiffActivity",
	"SecurityCheckActivity":         "SecurityCheckActivity",
	"PerformanceCheckActivity":      "PerformanceCheckActivity",
	"ConstCheckActivity":            "ConstCheckActivity",
	"MergeActivity":                 "MergeActivity",
	"CommentForHumanReviewActivity": "CommentForHumanReviewActivity",
}

// defaultPrompts maps activity names to richer prompts for agent execution.
var defaultPrompts = map[string]string{
	"SecretsDetectionActivity":  "Scan the following code diff for hardcoded secrets: API keys, tokens, passwords, certificates, connection strings, private keys. Report each finding with the file path, line number, secret type, and severity.\n\n{{.diff}}",
	"SQLInjectionCheckActivity": "Analyze this code diff for SQL injection vulnerabilities. Look for string concatenation in queries, unsanitized user input passed to query builders, raw SQL with interpolated variables. Report each vector with file, line, and remediation.\n\n{{.diff}}",
}

type pluginYAML struct {
	Name        string         `yaml:"name"`
	DisplayName string         `yaml:"displayName"`
	Description string         `yaml:"description"`
	Category    string         `yaml:"category"`
	Icon        string         `yaml:"icon"`
	Version     int            `yaml:"version"`
	Executor    executorYAML   `yaml:"executor"`
	Prompt      string         `yaml:"prompt,omitempty"`
	Properties  []propertyYAML `yaml:"properties"`
	OutputType  string         `yaml:"outputType"`
}

type executorYAML struct {
	Type     string `yaml:"type"`
	Function string `yaml:"function,omitempty"`
	Agent    string `yaml:"agent,omitempty"`
}

type propertyYAML struct {
	Name        string `yaml:"name"`
	DisplayName string `yaml:"displayName"`
	Type        string `yaml:"type"`
	Required    bool   `yaml:"required,omitempty"`
	Description string `yaml:"description,omitempty"`
	Default     string `yaml:"default,omitempty"`
}

var categoryIcons = map[string]string{
	"data": "📥", "security": "🔒", "cpp": "⚙️", "build": "🔨",
	"performance": "⚡", "quality": "✨", "testing": "🧪", "architecture": "🏗️",
	"compliance": "📋", "go": "🐹", "python": "🐍", "jsts": "🟨",
	"rust": "🦀", "devops": "☁️", "docs": "📖", "a11y": "♿",
	"role": "🛡️", "resource": "🤖", "action": "🎯",
}

// nameField mirrors the YAML name: line we read when sweeping orphans.
type nameField struct {
	Name string `yaml:"name"`
}

func main() {
	var (
		force bool
		sweep bool
	)
	flag.BoolVar(&force, "force", false, "Overwrite existing YAML files (default: skip them)")
	flag.BoolVar(&sweep, "sweep", false, "Delete YAML files in output dir whose name is not in the current registry")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Usage: %s [flags] [output-dir]\n\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "Flags:\n")
		flag.PrintDefaults()
	}
	flag.Parse()

	outDir := "plugins/builtin"
	if flag.NArg() > 0 {
		outDir = flag.Arg(0)
	}

	activities := activityregistry.Registry()
	fmt.Printf("Migrating %d activities to %s (force=%v, sweep=%v)\n", len(activities), outDir, force, sweep)

	var (
		wrote        int
		skipped      int
		failureCount int
	)

	// validNames tracks the registry's current activity names (for sweep step).
	validNames := make(map[string]struct{}, len(activities))

	for _, a := range activities {
		validNames[a.Name] = struct{}{}

		catDir := filepath.Join(outDir, a.Category)
		if err := os.MkdirAll(catDir, 0755); err != nil {
			fmt.Fprintf(os.Stderr, "mkdir %s: %v\n", catDir, err)
			failureCount++
			continue
		}

		// Convert to YAML struct
		p := pluginYAML{
			Name:        a.Name,
			DisplayName: strings.TrimSuffix(strings.TrimSuffix(a.Name, "Activity"), "Check"),
			Description: a.Description,
			Category:    a.Category,
			Icon:        categoryIcons[a.Category],
			Version:     1,
			OutputType:  a.OutputType,
		}

		// Determine executor
		if fn, ok := goFunctionActivities[a.Name]; ok {
			p.Executor = executorYAML{Type: "go_function", Function: fn}
		} else {
			p.Executor = executorYAML{Type: "agent_prompt", Agent: "codex"}
			// Set prompt
			if prompt, ok := defaultPrompts[a.Name]; ok {
				p.Prompt = prompt
			} else {
				p.Prompt = fmt.Sprintf("You are a specialized %s analysis agent. %s\n\nAnalyze the provided input and respond with VERDICT: PASS/FAIL/WARNING, followed by detailed findings.\n\n{{.diff}}", a.Category, a.Description)
			}
		}

		// Convert fields
		for _, f := range a.InputSchema {
			p.Properties = append(p.Properties, propertyYAML{
				Name:        f.Name,
				DisplayName: formatDisplayName(f.Name),
				Type:        f.Type,
				Required:    f.Required,
				Description: f.Description,
				Default:     f.Default,
			})
		}

		// Convert YAML
		data, err := yaml.Marshal(p)
		if err != nil {
			fmt.Fprintf(os.Stderr, "marshal %s: %v\n", a.Name, err)
			failureCount++
			continue
		}

		filename := toKebab(a.Name) + ".yaml"
		path := filepath.Join(catDir, filename)

		// Idempotency: skip existing files unless --force.
		if !force {
			if _, err := os.Stat(path); err == nil {
				fmt.Printf("  skipping existing %s\n", path)
				skipped++
				continue
			} else if !os.IsNotExist(err) {
				fmt.Fprintf(os.Stderr, "stat %s: %v\n", path, err)
				failureCount++
				continue
			}
		}

		// Atomic write: temp file + rename. Always atomic, even with --force.
		if err := atomicWriteFile(path, data, 0644); err != nil {
			fmt.Fprintf(os.Stderr, "write %s: %v\n", path, err)
			failureCount++
			continue
		}
		wrote++
	}

	// Sweep orphaned YAMLs whose name: is not in the current registry.
	swept := 0
	if sweep {
		var sweepErr error
		swept, sweepErr = sweepOrphans(outDir, validNames)
		if sweepErr != nil {
			fmt.Fprintf(os.Stderr, "sweep error: %v\n", sweepErr)
			failureCount++
		}
	}

	fmt.Printf("Wrote %d files, skipped %d existing, swept %d orphans\n", wrote, skipped, swept)
	if failureCount > 0 {
		fmt.Fprintf(os.Stderr, "Migration completed with %d failure(s)\n", failureCount)
		os.Exit(1)
	}
	fmt.Println("Migration complete.")
}

// atomicWriteFile writes data to path via a sibling temp file and renames into place.
// Cleans up the temp file on error so we never leave .tmp turds around.
func atomicWriteFile(path string, data []byte, perm os.FileMode) error {
	tmpPath := path + ".tmp"
	if err := os.WriteFile(tmpPath, data, perm); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		// Best-effort cleanup; ignore the secondary error.
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

// sweepOrphans walks outDir and removes any *.yaml file whose name: is not in valid.
// Returns the number of files deleted.
func sweepOrphans(outDir string, valid map[string]struct{}) (int, error) {
	deleted := 0
	walkErr := filepath.Walk(outDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		if !strings.HasSuffix(strings.ToLower(info.Name()), ".yaml") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			fmt.Fprintf(os.Stderr, "sweep read %s: %v\n", path, err)
			return nil
		}
		var nf nameField
		if err := yaml.Unmarshal(raw, &nf); err != nil {
			fmt.Fprintf(os.Stderr, "sweep parse %s: %v\n", path, err)
			return nil
		}
		if nf.Name == "" {
			// No name field — leave it alone, not ours to delete.
			return nil
		}
		if _, ok := valid[nf.Name]; ok {
			return nil
		}
		if err := os.Remove(path); err != nil {
			fmt.Fprintf(os.Stderr, "sweep delete %s: %v\n", path, err)
			return nil
		}
		fmt.Printf("  swept orphan: %s (name=%s)\n", path, nf.Name)
		deleted++
		return nil
	})
	return deleted, walkErr
}

// toKebab converts CamelCase activity names into kebab-case YAML filenames.
// Uses unicode.ToLower so non-ASCII runes don't get mangled by byte arithmetic.
func toKebab(name string) string {
	// SecurityCheckActivity -> security-check
	name = strings.TrimSuffix(name, "Activity")
	var out []rune
	for i, r := range name {
		if i > 0 && unicode.IsUpper(r) {
			out = append(out, '-')
		}
		out = append(out, unicode.ToLower(r))
	}
	return string(out)
}

func formatDisplayName(fieldName string) string {
	// pr_number -> PR Number, diff -> Diff
	parts := strings.Split(fieldName, "_")
	for i, p := range parts {
		if len(p) <= 3 {
			parts[i] = strings.ToUpper(p)
		} else {
			parts[i] = strings.ToUpper(p[:1]) + p[1:]
		}
	}
	return strings.Join(parts, " ")
}
