package activityregistry

import (
	"fmt"
)

// FieldMeta describes one input or output field of an activity.
type FieldMeta struct {
	Name        string `json:"name"`
	Type        string `json:"type"` // "string", "int", "bool", "[]string", "object"
	Required    bool   `json:"required"`
	Description string `json:"description,omitempty"`
	Default     string `json:"default,omitempty"`
}

// ActivityMeta describes a registered Temporal activity for the workflow builder UI.
type ActivityMeta struct {
	Name        string      `json:"name"`
	Description string      `json:"description"`
	Category    string      `json:"category"`
	InputSchema []FieldMeta `json:"input_schema"`
	OutputType  string      `json:"output_type"` // "string", "CheckResult", "error", etc.
}

// Common input schemas reused across many activities.
var (
	diffInput = []FieldMeta{
		{Name: "diff", Type: "string", Required: true, Description: "Diff content to analyze"},
	}

	prInput = []FieldMeta{
		{Name: "pr_number", Type: "int", Required: true, Description: "Pull request number"},
		{Name: "repo_owner", Type: "string", Required: true, Description: "Repository owner"},
		{Name: "repo_name", Type: "string", Required: true, Description: "Repository name"},
	}

	diffWithLang = []FieldMeta{
		{Name: "diff", Type: "string", Required: true, Description: "Diff content to analyze"},
		{Name: "language", Type: "string", Required: false, Description: "Primary language hint (auto-detected if empty)"},
	}

	filesInput = []FieldMeta{
		{Name: "diff", Type: "string", Required: true, Description: "Diff content to analyze"},
		{Name: "files", Type: "[]string", Required: false, Description: "List of affected file paths"},
	}
)

// activitiesAll is the canonical slice of all registered activities, built
// once at package init from the per-category functions.
var activitiesAll []ActivityMeta

// activitiesByName indexes activitiesAll by Name for O(1) lookup.
var activitiesByName map[string]ActivityMeta

// allActivityGroups returns each category's activities in registration order.
// Exposed so init() and tests share the same source of truth.
func allActivityGroups() [][]ActivityMeta {
	return [][]ActivityMeta{
		dataFetching(),
		securityChecks(),
		cppChecks(),
		buildChecks(),
		performanceChecks(),
		codeQuality(),
		testingChecks(),
		architectureChecks(),
		complianceChecks(),
		goChecks(),
		pythonChecks(),
		jstsChecks(),
		rustChecks(),
		devopsChecks(),
		documentationChecks(),
		accessibilityChecks(),
		roleBasedActivities(),
		resourceActivities(),
		actions(),
	}
}

// buildActivityIndex flattens groups into a slice + map and validates that
// every activity has a non-empty unique Name and a known Category. Errors
// surface authoring mistakes; init() upgrades them to a panic.
func buildActivityIndex(groups [][]ActivityMeta, validCategories map[string]bool) ([]ActivityMeta, map[string]ActivityMeta, error) {
	total := 0
	for _, g := range groups {
		total += len(g)
	}
	all := make([]ActivityMeta, 0, total)
	byName := make(map[string]ActivityMeta, total)

	for _, g := range groups {
		for _, a := range g {
			if a.Name == "" {
				return nil, nil, fmt.Errorf("activity with empty Name")
			}
			if _, dup := byName[a.Name]; dup {
				return nil, nil, fmt.Errorf("duplicate activity name: %s", a.Name)
			}
			if !validCategories[a.Category] {
				return nil, nil, fmt.Errorf("activity %s has unknown category %s", a.Name, a.Category)
			}
			byName[a.Name] = a
			all = append(all, a)
		}
	}
	return all, byName, nil
}

func init() {
	validCategories := make(map[string]bool, len(Categories()))
	for _, c := range Categories() {
		validCategories[c.ID] = true
	}
	all, byName, err := buildActivityIndex(allActivityGroups(), validCategories)
	if err != nil {
		// panic (NOT log.Fatalf) so:
		//  1. deferred cleanup elsewhere isn't bypassed by os.Exit,
		//  2. test harnesses can `recover()` and assert the failure mode,
		//  3. the program still terminates if the panic isn't recovered.
		// This is a startup-config error in registered metadata; the program
		// cannot proceed safely either way.
		panic(fmt.Errorf("activityregistry: %w", err))
	}
	activitiesAll = all
	activitiesByName = byName
}

// cloneActivityMeta returns a deep copy of m, including a fresh InputSchema
// slice. FieldMeta values are all-string and safe to copy by value.
func cloneActivityMeta(m ActivityMeta) ActivityMeta {
	out := m
	if m.InputSchema != nil {
		out.InputSchema = make([]FieldMeta, len(m.InputSchema))
		copy(out.InputSchema, m.InputSchema)
	}
	return out
}

// Registry returns a deep copy of all available activities. The returned
// slice and each ActivityMeta's InputSchema are safe for callers to mutate
// without affecting package-level state.
func Registry() []ActivityMeta {
	out := make([]ActivityMeta, len(activitiesAll))
	for i, a := range activitiesAll {
		out[i] = cloneActivityMeta(a)
	}
	return out
}

// ByName returns the activity metadata for a given name, or nil if not found.
// The returned pointer is to a deep copy; mutating it does not affect the
// package-level registry.
func ByName(name string) *ActivityMeta {
	a, ok := activitiesByName[name]
	if !ok {
		return nil
	}
	cloned := cloneActivityMeta(a)
	return &cloned
}

// Categories returns the ordered list of category names and labels.
func Categories() []CategoryInfo {
	return []CategoryInfo{
		{ID: "data", Label: "Data Fetching"},
		{ID: "security", Label: "Security"},
		{ID: "cpp", Label: "C/C++"},
		{ID: "build", Label: "Build & CI"},
		{ID: "performance", Label: "Performance"},
		{ID: "quality", Label: "Code Quality"},
		{ID: "testing", Label: "Testing"},
		{ID: "architecture", Label: "Architecture"},
		{ID: "compliance", Label: "Compliance & Legal"},
		{ID: "go", Label: "Go"},
		{ID: "python", Label: "Python"},
		{ID: "jsts", Label: "JavaScript / TypeScript"},
		{ID: "rust", Label: "Rust"},
		{ID: "devops", Label: "DevOps & Infra"},
		{ID: "docs", Label: "Documentation"},
		{ID: "a11y", Label: "Accessibility"},
		{ID: "role", Label: "Role-Based Gates"},
		{ID: "resource", Label: "Agent Resources"},
		{ID: "action", Label: "Actions"},
	}
}

// CategoryInfo describes a category for the UI palette.
type CategoryInfo struct {
	ID    string `json:"id"`
	Label string `json:"label"`
}

// ---------------------------------------------------------------------------
// Data Fetching
// ---------------------------------------------------------------------------

func dataFetching() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "FetchDiffActivity", Description: "Fetch PR diff via MCP server",
			Category: "data", InputSchema: prInput, OutputType: "string",
		},
		{
			Name: "FetchPRMetadataActivity", Description: "Fetch PR title, body, labels, and reviewers",
			Category: "data", InputSchema: prInput, OutputType: "PRMetadata",
		},
		{
			Name: "FetchFileTreeActivity", Description: "Fetch full file tree of the target branch",
			Category: "data", InputSchema: prInput, OutputType: "[]string",
		},
		{
			Name: "FetchCommitHistoryActivity", Description: "Fetch commit log for the PR",
			Category: "data", InputSchema: prInput, OutputType: "[]Commit",
		},
	}
}

// ---------------------------------------------------------------------------
// Security
// ---------------------------------------------------------------------------

func securityChecks() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "SecurityCheckActivity", Description: "General security vulnerability scan (OWASP top 10)",
			Category: "security", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "SecretsDetectionActivity", Description: "Detect hardcoded API keys, tokens, passwords, and certificates",
			Category: "security", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "SQLInjectionCheckActivity", Description: "Detect SQL injection vectors and unsafe query construction",
			Category: "security", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "XSSCheckActivity", Description: "Detect cross-site scripting vulnerabilities",
			Category: "security", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "AuthCheckActivity", Description: "Verify authentication and authorization patterns",
			Category: "security", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "CryptoCheckActivity", Description: "Audit cryptographic usage: weak algorithms, key management, RNG",
			Category: "security", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "DependencyVulnCheckActivity", Description: "Check added dependencies for known CVEs",
			Category: "security", InputSchema: filesInput, OutputType: "CheckResult",
		},
		{
			Name: "InputValidationCheckActivity", Description: "Verify input sanitization and validation at trust boundaries",
			Category: "security", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "DeserializationCheckActivity", Description: "Detect unsafe deserialization and object injection",
			Category: "security", InputSchema: diffInput, OutputType: "CheckResult",
		},
	}
}

// ---------------------------------------------------------------------------
// C/C++ Checks
// ---------------------------------------------------------------------------

func cppChecks() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "ConstCheckActivity", Description: "Const correctness: const qualifiers, const refs, const methods",
			Category: "cpp", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "MemorySafetyCheckActivity", Description: "Detect use-after-free, double-free, dangling pointers, leaks",
			Category: "cpp", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "BufferOverflowCheckActivity", Description: "Detect buffer overflows, out-of-bounds access, unsafe array ops",
			Category: "cpp", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "RAIICheckActivity", Description: "Verify RAII patterns: smart pointers, resource acquisition, cleanup",
			Category: "cpp", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "UndefinedBehaviorCheckActivity", Description: "Detect UB: signed overflow, null deref, uninitialized reads, aliasing",
			Category: "cpp", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "CppCastCheckActivity", Description: "Audit casts: prefer static_cast, flag reinterpret/C-style casts",
			Category: "cpp", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "MoveSemanticCheckActivity", Description: "Verify move semantics: rvalue refs, std::move usage, RVO",
			Category: "cpp", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "ThreadSafetyCppCheckActivity", Description: "Detect data races, missing locks, atomics misuse in C/C++",
			Category: "cpp", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "STLUsageCheckActivity", Description: "Check STL usage: iterator invalidation, container choice, algorithm use",
			Category: "cpp", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "HeaderGuardCheckActivity", Description: "Verify include guards / #pragma once, circular include detection",
			Category: "cpp", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "CppModernizationCheckActivity", Description: "Suggest C++17/20/23 improvements: auto, range-for, structured bindings",
			Category: "cpp", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "ExceptionSafetyCheckActivity", Description: "Verify exception safety guarantees: basic, strong, nothrow",
			Category: "cpp", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "VirtualDestructorCheckActivity", Description: "Ensure base classes with virtual methods have virtual destructors",
			Category: "cpp", InputSchema: diffInput, OutputType: "CheckResult",
		},
	}
}

// ---------------------------------------------------------------------------
// Build & CI
// ---------------------------------------------------------------------------

func buildChecks() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "CompilationCheckActivity", Description: "Verify code compiles without errors or new warnings",
			Category: "build", InputSchema: diffWithLang, OutputType: "CheckResult",
		},
		{
			Name: "LinkCheckActivity", Description: "Check for unresolved symbols and linker issues",
			Category: "build", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "CMakeCheckActivity", Description: "Validate CMakeLists.txt: targets, dependencies, install rules",
			Category: "build", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "MakefileCheckActivity", Description: "Validate Makefile: targets, dependencies, phony rules, parallelism",
			Category: "build", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "CIConfigCheckActivity", Description: "Validate CI pipeline config (.github/workflows, .gitlab-ci, Jenkinsfile)",
			Category: "build", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "DependencyResolutionCheckActivity", Description: "Verify package manager files: go.mod, package.json, Cargo.toml, requirements.txt",
			Category: "build", InputSchema: filesInput, OutputType: "CheckResult",
		},
		{
			Name: "ABICompatibilityCheckActivity", Description: "Check for ABI-breaking changes in shared libraries and public headers",
			Category: "build", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "CrossCompileCheckActivity", Description: "Check for platform-specific code that breaks cross-compilation",
			Category: "build", InputSchema: diffInput, OutputType: "CheckResult",
		},
	}
}

// ---------------------------------------------------------------------------
// Performance
// ---------------------------------------------------------------------------

func performanceChecks() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "PerformanceCheckActivity", Description: "General performance analysis: complexity, allocations, I/O",
			Category: "performance", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "AlgorithmicComplexityCheckActivity", Description: "Detect O(n^2)+ loops, nested iterations, inefficient searches",
			Category: "performance", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "MemoryAllocCheckActivity", Description: "Detect excessive allocations, missing pre-allocation, copy-heavy patterns",
			Category: "performance", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "N1QueryCheckActivity", Description: "Detect N+1 query patterns and missing batch/join optimizations",
			Category: "performance", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "ConcurrencyCheckActivity", Description: "Detect lock contention, channel bottlenecks, unbounded goroutines",
			Category: "performance", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "CachingOpportunityCheckActivity", Description: "Identify repeated computations and caching opportunities",
			Category: "performance", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "IOEfficiencyCheckActivity", Description: "Detect unbuffered I/O, missing connection pools, sync where async fits",
			Category: "performance", InputSchema: diffInput, OutputType: "CheckResult",
		},
	}
}

// ---------------------------------------------------------------------------
// Code Quality
// ---------------------------------------------------------------------------

func codeQuality() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "DeadCodeCheckActivity", Description: "Detect unreachable code, unused variables, unused imports",
			Category: "quality", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "DuplicationCheckActivity", Description: "Detect copy-paste code and near-duplicate logic",
			Category: "quality", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "NamingConventionCheckActivity", Description: "Verify naming follows project conventions: cases, prefixes, clarity",
			Category: "quality", InputSchema: diffWithLang, OutputType: "CheckResult",
		},
		{
			Name: "ComplexityCheckActivity", Description: "Flag high cyclomatic complexity, deep nesting, long functions",
			Category: "quality", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "MagicNumberCheckActivity", Description: "Detect magic numbers and strings that should be named constants",
			Category: "quality", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "ErrorHandlingCheckActivity", Description: "Verify errors are not silently discarded, swallowed, or mis-wrapped",
			Category: "quality", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "LoggingCheckActivity", Description: "Verify logging: appropriate levels, no sensitive data, structured fields",
			Category: "quality", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "TODOCheckActivity", Description: "Flag new TODO/FIXME/HACK comments that need tracking",
			Category: "quality", InputSchema: diffInput, OutputType: "CheckResult",
		},
	}
}

// ---------------------------------------------------------------------------
// Testing
// ---------------------------------------------------------------------------

func testingChecks() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "TestCoverageCheckActivity", Description: "Verify new code paths have corresponding test coverage",
			Category: "testing", InputSchema: filesInput, OutputType: "CheckResult",
		},
		{
			Name: "TestQualityCheckActivity", Description: "Assess test quality: assertions, edge cases, negative cases",
			Category: "testing", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "MockingCheckActivity", Description: "Verify mock usage: no mocking at integration boundaries, proper stubs",
			Category: "testing", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "FlakyTestCheckActivity", Description: "Detect patterns that cause flaky tests: timing, ordering, global state",
			Category: "testing", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "TestNamingCheckActivity", Description: "Verify test names describe behavior, not implementation",
			Category: "testing", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "BenchmarkCheckActivity", Description: "Check for performance-sensitive code without benchmarks",
			Category: "testing", InputSchema: filesInput, OutputType: "CheckResult",
		},
	}
}

// ---------------------------------------------------------------------------
// Architecture
// ---------------------------------------------------------------------------

func architectureChecks() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "SOLIDCheckActivity", Description: "Check SOLID principle violations: SRP, OCP, LSP, ISP, DIP",
			Category: "architecture", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "CouplingCheckActivity", Description: "Detect tight coupling, circular dependencies, god objects",
			Category: "architecture", InputSchema: filesInput, OutputType: "CheckResult",
		},
		{
			Name: "APIDesignCheckActivity", Description: "Review API surface: naming, consistency, versioning, backwards compat",
			Category: "architecture", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "LayerViolationCheckActivity", Description: "Detect layer boundary violations (e.g. UI importing DB directly)",
			Category: "architecture", InputSchema: filesInput, OutputType: "CheckResult",
		},
		{
			Name: "DesignPatternCheckActivity", Description: "Identify anti-patterns and suggest appropriate design patterns",
			Category: "architecture", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "MigrationSafetyCheckActivity", Description: "Check DB migrations for safety: rollback plan, data loss, locking",
			Category: "architecture", InputSchema: diffInput, OutputType: "CheckResult",
		},
	}
}

// ---------------------------------------------------------------------------
// Compliance & Legal
// ---------------------------------------------------------------------------

func complianceChecks() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "GDPRCheckActivity", Description: "Check for PII handling, consent, data retention, right to deletion",
			Category: "compliance", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "LicenseCheckActivity", Description: "Verify dependency licenses are compatible (GPL, MIT, Apache, etc.)",
			Category: "compliance", InputSchema: filesInput, OutputType: "CheckResult",
		},
		{
			Name: "AuditTrailCheckActivity", Description: "Verify sensitive operations have audit logging",
			Category: "compliance", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "DataRetentionCheckActivity", Description: "Check data storage for retention policies and cleanup",
			Category: "compliance", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "ExportControlCheckActivity", Description: "Flag cryptographic exports or restricted technology",
			Category: "compliance", InputSchema: diffInput, OutputType: "CheckResult",
		},
	}
}

// ---------------------------------------------------------------------------
// Go-specific
// ---------------------------------------------------------------------------

func goChecks() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "GoErrorHandlingCheckActivity", Description: "Verify Go error wrapping, sentinel errors, and no silent discards",
			Category: "go", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "GoroutineLeakCheckActivity", Description: "Detect goroutine leaks: missing done channels, unbounded spawns",
			Category: "go", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "GoRaceCheckActivity", Description: "Detect data races: shared state without sync, map concurrent access",
			Category: "go", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "GoContextCheckActivity", Description: "Verify context propagation, cancellation, and deadline usage",
			Category: "go", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "GoInterfaceCheckActivity", Description: "Check interface design: accept interfaces, return structs, size",
			Category: "go", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "GoModuleCheckActivity", Description: "Verify go.mod: tidy, no replace directives in libraries, versioning",
			Category: "go", InputSchema: filesInput, OutputType: "CheckResult",
		},
	}
}

// ---------------------------------------------------------------------------
// Python-specific
// ---------------------------------------------------------------------------

func pythonChecks() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "PythonTypeCheckActivity", Description: "Verify type hints, mypy compatibility, and type narrowing",
			Category: "python", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "PythonAsyncCheckActivity", Description: "Detect async anti-patterns: blocking in async, missing await, loop misuse",
			Category: "python", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "PythonImportCheckActivity", Description: "Check import ordering, circular imports, and lazy import needs",
			Category: "python", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "PythonSecurityCheckActivity", Description: "Python-specific: eval/exec, pickle, subprocess, yaml.load",
			Category: "python", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "PythonPackagingCheckActivity", Description: "Verify setup.py/pyproject.toml, pinned deps, virtual env usage",
			Category: "python", InputSchema: filesInput, OutputType: "CheckResult",
		},
	}
}

// ---------------------------------------------------------------------------
// JavaScript / TypeScript
// ---------------------------------------------------------------------------

func jstsChecks() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "TypeSafetyCheckActivity", Description: "Detect any casts, type assertions, missing null checks in TS",
			Category: "jsts", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "ReactCheckActivity", Description: "React patterns: hooks rules, key props, memo usage, effect deps",
			Category: "jsts", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "BundleSizeCheckActivity", Description: "Flag heavy imports, missing tree-shaking, large dependencies",
			Category: "jsts", InputSchema: filesInput, OutputType: "CheckResult",
		},
		{
			Name: "NodeSecurityCheckActivity", Description: "Node.js: path traversal, prototype pollution, eval, child_process",
			Category: "jsts", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "AsyncAwaitCheckActivity", Description: "Detect unhandled promises, missing error boundaries, serial awaits",
			Category: "jsts", InputSchema: diffInput, OutputType: "CheckResult",
		},
	}
}

// ---------------------------------------------------------------------------
// Rust-specific
// ---------------------------------------------------------------------------

func rustChecks() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "RustUnsafeCheckActivity", Description: "Audit unsafe blocks: minimized scope, documented invariants, FFI",
			Category: "rust", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "RustLifetimeCheckActivity", Description: "Verify lifetime annotations, borrowing patterns, and ownership",
			Category: "rust", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "RustErrorCheckActivity", Description: "Check error handling: Result usage, thiserror/anyhow, no unwrap in lib",
			Category: "rust", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "RustClippyCheckActivity", Description: "Flag common clippy lint violations and idiomatic Rust issues",
			Category: "rust", InputSchema: diffInput, OutputType: "CheckResult",
		},
	}
}

// ---------------------------------------------------------------------------
// DevOps & Infrastructure
// ---------------------------------------------------------------------------

func devopsChecks() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "DockerfileCheckActivity", Description: "Audit Dockerfile: layer caching, multi-stage, non-root, .dockerignore",
			Category: "devops", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "KubernetesCheckActivity", Description: "Validate k8s manifests: resource limits, probes, security context",
			Category: "devops", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "TerraformCheckActivity", Description: "Check Terraform: state safety, drift risk, module pinning, blast radius",
			Category: "devops", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "HelmCheckActivity", Description: "Validate Helm charts: values schema, template errors, upgrade safety",
			Category: "devops", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "EnvConfigCheckActivity", Description: "Verify env/config management: no hardcoded secrets, 12-factor compliance",
			Category: "devops", InputSchema: diffInput, OutputType: "CheckResult",
		},
	}
}

// ---------------------------------------------------------------------------
// Documentation
// ---------------------------------------------------------------------------

func documentationChecks() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "APIDocCheckActivity", Description: "Verify public APIs have doc comments, examples, and param descriptions",
			Category: "docs", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "ChangelogCheckActivity", Description: "Verify CHANGELOG or release notes updated for user-facing changes",
			Category: "docs", InputSchema: filesInput, OutputType: "CheckResult",
		},
		{
			Name: "ReadmeCheckActivity", Description: "Check if README needs updates for new features, config, or usage",
			Category: "docs", InputSchema: filesInput, OutputType: "CheckResult",
		},
		{
			Name: "DeprecationCheckActivity", Description: "Verify deprecated APIs have migration docs and timeline",
			Category: "docs", InputSchema: diffInput, OutputType: "CheckResult",
		},
	}
}

// ---------------------------------------------------------------------------
// Accessibility
// ---------------------------------------------------------------------------

func accessibilityChecks() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "WCAGCheckActivity", Description: "WCAG 2.1 compliance: contrast, focus, labels, landmarks",
			Category: "a11y", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "ScreenReaderCheckActivity", Description: "Verify screen reader support: aria labels, roles, live regions",
			Category: "a11y", InputSchema: diffInput, OutputType: "CheckResult",
		},
		{
			Name: "KeyboardNavCheckActivity", Description: "Verify keyboard navigation: tab order, focus traps, shortcuts",
			Category: "a11y", InputSchema: diffInput, OutputType: "CheckResult",
		},
	}
}

// ---------------------------------------------------------------------------
// Role-Based Gates
// ---------------------------------------------------------------------------

func roleBasedActivities() []ActivityMeta {
	roleField := FieldMeta{Name: "role", Type: "string", Required: true, Description: "Role ID (e.g. cto, qa_lead, legal)"}
	return []ActivityMeta{
		{
			Name: "ApprovalGateActivity", Description: "Require approval from a specific role before continuing",
			Category: "role",
			InputSchema: []FieldMeta{
				roleField,
				{Name: "pr_number", Type: "int", Required: true, Description: "Pull request number"},
				{Name: "repo_owner", Type: "string", Required: true, Description: "Repository owner"},
				{Name: "repo_name", Type: "string", Required: true, Description: "Repository name"},
				{Name: "message", Type: "string", Required: false, Description: "Custom approval request message"},
				{Name: "timeout", Type: "string", Required: false, Description: "How long to wait for approval (e.g. 24h)", Default: "48h"},
			},
			OutputType: "ApprovalResult",
		},
		{
			Name: "MultiApprovalGateActivity", Description: "Require approval from multiple roles (all must approve)",
			Category: "role",
			InputSchema: []FieldMeta{
				{Name: "roles", Type: "[]string", Required: true, Description: "Role IDs that must all approve"},
				{Name: "pr_number", Type: "int", Required: true, Description: "Pull request number"},
				{Name: "repo_owner", Type: "string", Required: true, Description: "Repository owner"},
				{Name: "repo_name", Type: "string", Required: true, Description: "Repository name"},
				{Name: "message", Type: "string", Required: false, Description: "Custom approval request message"},
				{Name: "timeout", Type: "string", Required: false, Description: "How long to wait (e.g. 48h)", Default: "48h"},
			},
			OutputType: "ApprovalResult",
		},
		{
			Name: "QuorumApprovalGateActivity", Description: "Require N-of-M role approvals (e.g. 2 of 3 leads)",
			Category: "role",
			InputSchema: []FieldMeta{
				{Name: "roles", Type: "[]string", Required: true, Description: "Pool of eligible role IDs"},
				{Name: "required_count", Type: "int", Required: true, Description: "Number of approvals needed"},
				{Name: "pr_number", Type: "int", Required: true, Description: "Pull request number"},
				{Name: "repo_owner", Type: "string", Required: true, Description: "Repository owner"},
				{Name: "repo_name", Type: "string", Required: true, Description: "Repository name"},
				{Name: "timeout", Type: "string", Required: false, Description: "How long to wait (e.g. 48h)", Default: "48h"},
			},
			OutputType: "ApprovalResult",
		},
		{
			Name: "NotifyRoleActivity", Description: "Send a notification to all users with a specific role",
			Category: "role",
			InputSchema: []FieldMeta{
				roleField,
				{Name: "message", Type: "string", Required: true, Description: "Notification message"},
				{Name: "channel", Type: "string", Required: false, Description: "Notification channel: email, slack, or both", Default: "slack"},
				{Name: "pr_number", Type: "int", Required: false, Description: "Related PR number for context"},
				{Name: "repo_owner", Type: "string", Required: false, Description: "Repository owner for context"},
				{Name: "repo_name", Type: "string", Required: false, Description: "Repository name for context"},
			},
			OutputType: "error",
		},
		{
			Name: "EscalationActivity", Description: "Escalate to a higher role if no response within timeout",
			Category: "role",
			InputSchema: []FieldMeta{
				{Name: "initial_role", Type: "string", Required: true, Description: "First role to notify"},
				{Name: "escalation_role", Type: "string", Required: true, Description: "Role to escalate to after timeout"},
				{Name: "escalation_timeout", Type: "string", Required: true, Description: "Time before escalation (e.g. 4h)"},
				{Name: "message", Type: "string", Required: true, Description: "Escalation context message"},
				{Name: "pr_number", Type: "int", Required: false, Description: "Related PR number"},
				{Name: "repo_owner", Type: "string", Required: false, Description: "Repository owner"},
				{Name: "repo_name", Type: "string", Required: false, Description: "Repository name"},
			},
			OutputType: "EscalationResult",
		},
		{
			Name: "RoleRouterActivity", Description: "Route to different workflow branches based on the reviewer's role",
			Category: "role",
			InputSchema: []FieldMeta{
				{Name: "reviewer_role", Type: "string", Required: true, Description: "Role of the current reviewer"},
				{Name: "role_branches", Type: "object", Required: true, Description: "Map of role ID to target node ID"},
			},
			OutputType: "string",
		},
		{
			Name: "AssignReviewerByRoleActivity", Description: "Assign a PR reviewer by role using round-robin or least-loaded",
			Category: "role",
			InputSchema: []FieldMeta{
				roleField,
				{Name: "pr_number", Type: "int", Required: true, Description: "Pull request number"},
				{Name: "repo_owner", Type: "string", Required: true, Description: "Repository owner"},
				{Name: "repo_name", Type: "string", Required: true, Description: "Repository name"},
				{Name: "strategy", Type: "string", Required: false, Description: "Assignment strategy: round-robin, least-loaded, random", Default: "round-robin"},
			},
			OutputType: "AssignmentResult",
		},
		{
			Name: "RolePolicyCheckActivity", Description: "Check if a change requires specific role approval based on policy rules",
			Category: "role",
			InputSchema: []FieldMeta{
				{Name: "diff", Type: "string", Required: true, Description: "Diff content to analyze"},
				{Name: "files", Type: "[]string", Required: false, Description: "Affected file paths"},
				{Name: "policies", Type: "object", Required: false, Description: "Policy rules (uses defaults if empty)"},
			},
			OutputType: "PolicyResult",
		},
	}
}

// ---------------------------------------------------------------------------
// Agent Resources (delegator integration)
// ---------------------------------------------------------------------------

func resourceActivities() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "CheckAgentAvailabilityActivity", Description: "Query all agent quotas (Claude, Codex, Gemini, local vLLM) and return availability status",
			Category: "resource",
			InputSchema: []FieldMeta{
				{Name: "agents", Type: "[]string", Required: false, Description: "Agents to check (claude, codex, gemini, opencode). Empty = all"},
			},
			OutputType: "AgentAvailability",
		},
		{
			Name: "SelectBestAgentActivity", Description: "Pick the best available agent for a task based on quota headroom, capability, and cost",
			Category: "resource",
			InputSchema: []FieldMeta{
				{Name: "task_complexity", Type: "string", Required: true, Description: "Task complexity: low, medium, high, critical"},
				{Name: "require_cloud", Type: "bool", Required: false, Description: "Require a cloud agent (exclude local)"},
				{Name: "prefer_agent", Type: "string", Required: false, Description: "Preferred agent if available"},
				{Name: "estimated_tokens", Type: "int", Required: false, Description: "Estimated token usage for budget check"},
			},
			OutputType: "AgentSelection",
		},
		{
			Name: "DelegateToAgentActivity", Description: "Delegate a prompt to a specific agent via the delegator and wait for result",
			Category: "resource",
			InputSchema: []FieldMeta{
				{Name: "agent", Type: "string", Required: true, Description: "Agent: codex, gemini, opencode"},
				{Name: "prompt", Type: "string", Required: true, Description: "Full prompt to send to the agent"},
				{Name: "working_dir", Type: "string", Required: false, Description: "Working directory for the agent"},
				{Name: "timeout_seconds", Type: "int", Required: false, Description: "Timeout in seconds", Default: "300"},
				{Name: "model", Type: "string", Required: false, Description: "Specific model to use (agent-dependent)"},
			},
			OutputType: "DelegationResult",
		},
		{
			Name: "DelegateWithFallbackActivity", Description: "Delegate to preferred agent, auto-fallback to next best if quota exceeded or unavailable",
			Category: "resource",
			InputSchema: []FieldMeta{
				{Name: "prompt", Type: "string", Required: true, Description: "Full prompt to send"},
				{Name: "preferred_agent", Type: "string", Required: false, Description: "First choice agent", Default: "codex"},
				{Name: "fallback_order", Type: "[]string", Required: false, Description: "Fallback order if preferred unavailable", Default: "gemini,opencode"},
				{Name: "working_dir", Type: "string", Required: false, Description: "Working directory"},
				{Name: "task_complexity", Type: "string", Required: false, Description: "Complexity hint for agent selection", Default: "medium"},
				{Name: "timeout_seconds", Type: "int", Required: false, Description: "Timeout per attempt", Default: "300"},
			},
			OutputType: "DelegationResult",
		},
		{
			Name: "ParallelDelegateActivity", Description: "Send the same prompt to multiple agents in parallel, return first or best result",
			Category: "resource",
			InputSchema: []FieldMeta{
				{Name: "prompt", Type: "string", Required: true, Description: "Prompt to send to all agents"},
				{Name: "agents", Type: "[]string", Required: true, Description: "Agents to run in parallel"},
				{Name: "strategy", Type: "string", Required: false, Description: "first-complete, best-result, or all", Default: "first-complete"},
				{Name: "working_dir", Type: "string", Required: false, Description: "Working directory"},
				{Name: "timeout_seconds", Type: "int", Required: false, Description: "Timeout per agent", Default: "300"},
			},
			OutputType: "[]DelegationResult",
		},
		{
			Name: "ReportUsageActivity", Description: "Report token usage back to the budget tracker after a task completes",
			Category: "resource",
			InputSchema: []FieldMeta{
				{Name: "agent", Type: "string", Required: true, Description: "Agent that ran the task"},
				{Name: "prompt_tokens", Type: "int", Required: true, Description: "Input tokens used"},
				{Name: "completion_tokens", Type: "int", Required: true, Description: "Output tokens used"},
				{Name: "task_id", Type: "string", Required: false, Description: "Task ID for tracking"},
				{Name: "success", Type: "bool", Required: false, Description: "Whether the task succeeded", Default: "true"},
			},
			OutputType: "error",
		},
		{
			Name: "WaitForQuotaActivity", Description: "Block until a specific agent has sufficient quota available (with timeout)",
			Category: "resource",
			InputSchema: []FieldMeta{
				{Name: "agent", Type: "string", Required: true, Description: "Agent to wait for"},
				{Name: "max_utilization", Type: "float", Required: false, Description: "Max 5h utilization to consider available (0.0-1.0)", Default: "0.8"},
				{Name: "poll_interval", Type: "string", Required: false, Description: "How often to check", Default: "30s"},
				{Name: "timeout", Type: "string", Required: false, Description: "Give up after this duration", Default: "1h"},
			},
			OutputType: "AgentAvailability",
		},
		{
			Name: "GetAgentQuotaActivity", Description: "Get detailed quota info for a single agent: 5h/7d utilization, reset times, token counts",
			Category: "resource",
			InputSchema: []FieldMeta{
				{Name: "agent", Type: "string", Required: true, Description: "Agent: claude, codex, gemini, opencode"},
				{Name: "days", Type: "int", Required: false, Description: "Usage lookback in days", Default: "1"},
			},
			OutputType: "QuotaDetail",
		},
	}
}

// ---------------------------------------------------------------------------
// Actions
// ---------------------------------------------------------------------------

func actions() []ActivityMeta {
	return []ActivityMeta{
		{
			Name: "MergeActivity", Description: "Merge a pull request",
			Category: "action",
			InputSchema: []FieldMeta{
				{Name: "pr_number", Type: "int", Required: true, Description: "Pull request number"},
				{Name: "repo_owner", Type: "string", Required: true, Description: "Repository owner"},
				{Name: "repo_name", Type: "string", Required: true, Description: "Repository name"},
				{Name: "merge_method", Type: "string", Required: false, Description: "merge, squash, or rebase", Default: "squash"},
			},
			OutputType: "error",
		},
		{
			Name: "CommentForHumanReviewActivity", Description: "Post a review comment requesting human review",
			Category: "action",
			InputSchema: []FieldMeta{
				{Name: "pr_number", Type: "int", Required: true, Description: "Pull request number"},
				{Name: "repo_owner", Type: "string", Required: true, Description: "Repository owner"},
				{Name: "repo_name", Type: "string", Required: true, Description: "Repository name"},
				{Name: "failing_reasons", Type: "[]string", Required: true, Description: "Reasons for requesting review"},
			},
			OutputType: "error",
		},
		{
			Name: "ApproveActivity", Description: "Approve the pull request",
			Category: "action", InputSchema: prInput, OutputType: "error",
		},
		{
			Name: "RequestChangesActivity", Description: "Request changes with a summary of issues",
			Category: "action",
			InputSchema: []FieldMeta{
				{Name: "pr_number", Type: "int", Required: true, Description: "Pull request number"},
				{Name: "repo_owner", Type: "string", Required: true, Description: "Repository owner"},
				{Name: "repo_name", Type: "string", Required: true, Description: "Repository name"},
				{Name: "body", Type: "string", Required: true, Description: "Review body with requested changes"},
			},
			OutputType: "error",
		},
		{
			Name: "AddLabelActivity", Description: "Add labels to the pull request",
			Category: "action",
			InputSchema: []FieldMeta{
				{Name: "pr_number", Type: "int", Required: true, Description: "Pull request number"},
				{Name: "repo_owner", Type: "string", Required: true, Description: "Repository owner"},
				{Name: "repo_name", Type: "string", Required: true, Description: "Repository name"},
				{Name: "labels", Type: "[]string", Required: true, Description: "Labels to add"},
			},
			OutputType: "error",
		},
		{
			Name: "SetCommitStatusActivity", Description: "Set a commit status check (success/failure/pending)",
			Category: "action",
			InputSchema: []FieldMeta{
				{Name: "repo_owner", Type: "string", Required: true, Description: "Repository owner"},
				{Name: "repo_name", Type: "string", Required: true, Description: "Repository name"},
				{Name: "sha", Type: "string", Required: true, Description: "Commit SHA"},
				{Name: "state", Type: "string", Required: true, Description: "success, failure, or pending"},
				{Name: "context", Type: "string", Required: true, Description: "Status check name"},
				{Name: "description", Type: "string", Required: false, Description: "Status description"},
			},
			OutputType: "error",
		},
		{
			Name: "NotifySlackActivity", Description: "Send a notification to a Slack channel",
			Category: "action",
			InputSchema: []FieldMeta{
				{Name: "channel", Type: "string", Required: true, Description: "Slack channel name or ID"},
				{Name: "message", Type: "string", Required: true, Description: "Message text"},
			},
			OutputType: "error",
		},
		{
			Name: "BlockMergeActivity", Description: "Block merge with a required status check failure",
			Category: "action", InputSchema: prInput, OutputType: "error",
		},
	}
}
