package pluginloader

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"text/template"

	"github.com/sirupsen/logrus"
	"gopkg.in/yaml.v3"
)

// maxPluginYAMLSize bounds the size of a single plugin YAML file. cmd/n8n-import
// produces plugin YAMLs from arbitrary npm packages — those are not operator-
// trusted, and a multi-megabyte YAML (or one full of recursive aliases) would
// otherwise blow heap on every server startup.
const maxPluginYAMLSize = 1 << 20 // 1 MiB

// Loader discovers and loads plugin node definitions from YAML files.
type Loader struct {
	mu     sync.RWMutex
	nodes  map[string]*PluginNode // keyed by Name
	cats   map[string]*CategoryMeta
	dirs   []string
	logger *logrus.Logger
}

// NewLoader creates a loader that scans the given directories.
func NewLoader(dirs []string, logger *logrus.Logger) *Loader {
	if logger == nil {
		logger = logrus.New()
	}
	return &Loader{
		nodes:  make(map[string]*PluginNode),
		cats:   make(map[string]*CategoryMeta),
		dirs:   dirs,
		logger: logger,
	}
}

// LoadAll walks all configured directories and loads YAML plugin files.
//
// Loading is atomic from the perspective of readers: nodes are accumulated in
// a local map while disk is being walked, and only swapped into place under
// the loader lock at the end. Concurrent readers therefore never block on slow
// I/O. Calling LoadAll a second time replaces the prior set entirely.
func (l *Loader) LoadAll() error {
	newNodes := make(map[string]*PluginNode)
	newCats := make(map[string]*CategoryMeta)
	// Track which file each node came from so we can warn on duplicates.
	nodeOrigins := make(map[string]string)

	var errs []error

	for _, dir := range l.dirs {
		// Distinguish "root directory missing" — a configuration problem —
		// from per-file parse errors. Stat the dir first.
		info, statErr := os.Stat(dir)
		if statErr != nil {
			if os.IsNotExist(statErr) {
				// Soft warn but record for the joined error: a missing plugin
				// dir usually indicates misconfiguration.
				l.logger.WithField("dir", dir).Warn("Plugin directory does not exist")
				errs = append(errs, fmt.Errorf("plugin dir %q: %w", dir, statErr))
				continue
			}
			l.logger.WithError(statErr).WithField("dir", dir).Warn("Cannot stat plugin directory")
			errs = append(errs, fmt.Errorf("stat %q: %w", dir, statErr))
			continue
		}
		if !info.IsDir() {
			errs = append(errs, fmt.Errorf("plugin path %q is not a directory", dir))
			continue
		}

		if err := l.loadDir(dir, newNodes, newCats, nodeOrigins, &errs); err != nil {
			l.logger.WithError(err).WithField("dir", dir).Warn("Failed to walk plugin directory")
			errs = append(errs, fmt.Errorf("walk %q: %w", dir, err))
		}
	}

	// Atomically swap.
	l.mu.Lock()
	l.nodes = newNodes
	l.cats = newCats
	l.mu.Unlock()

	l.logger.WithField("count", len(newNodes)).Info("Loaded plugin nodes")

	if len(newNodes) == 0 {
		errs = append(errs, fmt.Errorf("no plugin nodes loaded from %v", l.dirs))
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

// loadDir walks `dir`, loading every YAML file into `newNodes`. Per-file errors
// are appended to `errs` rather than aborting the walk.
func (l *Loader) loadDir(dir string, newNodes map[string]*PluginNode, newCats map[string]*CategoryMeta, nodeOrigins map[string]string, errs *[]error) error {
	return filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			*errs = append(*errs, fmt.Errorf("walk %q: %w", path, err))
			return nil // skip inaccessible paths but keep walking
		}

		// Reject symlinks: they could let a community plugin masquerade as
		// builtin (or worse, escape the configured dir entirely). Use Lstat
		// because filepath.Walk follows symlinks for the FileInfo it passes.
		linfo, lerr := os.Lstat(path)
		if lerr != nil {
			*errs = append(*errs, fmt.Errorf("lstat %q: %w", path, lerr))
			return nil
		}
		if linfo.Mode()&os.ModeSymlink != 0 {
			l.logger.WithField("path", path).Warn("Skipping symlink in plugin directory")
			return nil
		}

		if info.IsDir() {
			return nil
		}
		ext := strings.ToLower(filepath.Ext(path))
		if ext != ".yaml" && ext != ".yml" {
			return nil
		}

		node, loadErr := l.loadFile(path)
		if loadErr != nil {
			l.logger.WithError(loadErr).WithField("file", path).Warn("Skipping invalid plugin file")
			*errs = append(*errs, fmt.Errorf("load %q: %w", path, loadErr))
			return nil
		}

		// Determine source from the loader directory we're walking, not by
		// substring-matching the path (which fails for /tmp/community/foo
		// or other unexpected layouts).
		node.Source = sourceForDir(dir)
		node.FilePath = path

		// Defaults
		if node.IconType == "" {
			node.IconType = "emoji"
		}
		if node.Version == 0 {
			node.Version = 1
		}
		if node.Executor.Type == "" {
			node.Executor.Type = "agent_prompt"
		}

		// Validate templates at load time. Failures are recorded on the node;
		// the dispatcher refuses to run nodes with parse errors.
		validatePluginTemplates(node)

		// Detect duplicate names — log loudly with both file paths.
		if prevPath, exists := nodeOrigins[node.Name]; exists {
			l.logger.WithFields(logrus.Fields{
				"name": node.Name,
				"prev": prevPath,
				"next": path,
			}).Warn("Duplicate plugin node name; later definition overrides earlier")
			*errs = append(*errs, fmt.Errorf("duplicate plugin name %q (in %s and %s)", node.Name, prevPath, path))
		}

		newNodes[node.Name] = node
		nodeOrigins[node.Name] = path

		// Auto-register category
		if node.Category != "" {
			if _, exists := newCats[node.Category]; !exists {
				newCats[node.Category] = &CategoryMeta{
					ID:    node.Category,
					Label: formatCategoryLabel(node.Category),
					Icon:  node.Icon,
				}
			}
		}

		return nil
	})
}

func (l *Loader) loadFile(path string) (*PluginNode, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}
	defer f.Close()

	// Read one byte beyond the cap so we can distinguish "exactly maxPluginYAMLSize bytes"
	// from "too large." Without the +1 we can't tell.
	limited := io.LimitReader(f, maxPluginYAMLSize+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, fmt.Errorf("read: %w", err)
	}
	if int64(len(data)) > maxPluginYAMLSize {
		return nil, fmt.Errorf("plugin YAML %q exceeds %d bytes", path, maxPluginYAMLSize)
	}

	var node PluginNode
	if err := yaml.Unmarshal(data, &node); err != nil {
		return nil, fmt.Errorf("parse: %w", err)
	}

	if node.Name == "" {
		return nil, fmt.Errorf("missing required field 'name'")
	}

	return &node, nil
}

// validatePluginTemplates parses the node's templated fields with the same
// options the executors use and records any errors on the node.
func validatePluginTemplates(node *PluginNode) {
	checkTmpl := func(label, tmplStr string) {
		if tmplStr == "" {
			return
		}
		_, err := template.New(label).Option("missingkey=error").Parse(tmplStr)
		if err != nil {
			node.ParseErrors = append(node.ParseErrors, fmt.Sprintf("%s: %v", label, err))
		}
	}
	checkTmpl("prompt", node.Prompt)
	checkTmpl("url", node.Executor.URL)
	checkTmpl("body", node.Executor.BodyTemplate)
	for k, v := range node.Executor.Headers {
		checkTmpl("header-"+k, v)
	}
}

// Get returns a plugin node by name.
func (l *Loader) Get(name string) *PluginNode {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.nodes[name]
}

// All returns all loaded plugin nodes sorted by category then name.
func (l *Loader) All() []*PluginNode {
	l.mu.RLock()
	defer l.mu.RUnlock()

	nodes := make([]*PluginNode, 0, len(l.nodes))
	for _, n := range l.nodes {
		nodes = append(nodes, n)
	}
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].Category != nodes[j].Category {
			return nodes[i].Category < nodes[j].Category
		}
		return nodes[i].Name < nodes[j].Name
	})
	return nodes
}

// Categories returns all discovered categories.
func (l *Loader) Categories() []*CategoryMeta {
	l.mu.RLock()
	defer l.mu.RUnlock()

	cats := make([]*CategoryMeta, 0, len(l.cats))
	for _, c := range l.cats {
		cats = append(cats, c)
	}
	sort.Slice(cats, func(i, j int) bool {
		if cats[i].Order != cats[j].Order {
			return cats[i].Order < cats[j].Order
		}
		return cats[i].ID < cats[j].ID
	})
	return cats
}

// Count returns the number of loaded plugins.
func (l *Loader) Count() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.nodes)
}

// sourceForDir derives the plugin source from the configured directory it
// was loaded from. The convention is: any dir whose final segment contains
// "n8n" is the n8n source; "community" is community; everything else is builtin.
func sourceForDir(dir string) string {
	base := strings.ToLower(filepath.Base(filepath.Clean(dir)))
	switch {
	case strings.Contains(base, "n8n"):
		return "n8n"
	case strings.Contains(base, "community"):
		return "community"
	default:
		return "builtin"
	}
}

// detectSource is kept for backward compatibility with any external caller.
//
// Deprecated: use sourceForDir with the loader directory instead. Substring
// matching the full path produces wrong answers for unconventional layouts.
func detectSource(path string) string {
	lower := strings.ToLower(path)
	if strings.Contains(lower, "/n8n/") {
		return "n8n"
	}
	if strings.Contains(lower, "/community/") {
		return "community"
	}
	return "builtin"
}

func formatCategoryLabel(id string) string {
	// Convert "code_quality" to "Code Quality"
	parts := strings.Split(id, "_")
	out := parts[:0]
	for _, p := range parts {
		if len(p) == 0 {
			continue
		}
		out = append(out, strings.ToUpper(p[:1])+p[1:])
	}
	if len(out) == 0 {
		return "Uncategorized"
	}
	return strings.Join(out, " ")
}
