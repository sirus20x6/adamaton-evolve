package workflows

import (
	"os"
	"strings"
)

// This file holds the dynamic-workflow activity gating policy: which
// activities a user-defined (visual builder) workflow may invoke.
//
// The decision model (see IsDynamicActivityAllowed in dynamic.go):
//
//   - Hardcoded (static registry) activities are deny-by-default; only the
//     read-only / analysis entries in defaultAllowedDynamicActivities plus
//     any operator additions (DynamicActivityPolicy.ExtraAllowedActivities)
//     are allowed.
//   - Plugin-defined nodes (operator YAML) are allowed by default UNLESS the
//     plugin manifest declares `dangerous: true`, in which case the plugin is
//     denied unless the operator has explicitly opted it in via
//     DynamicActivityPolicy.AllowedDangerousPlugins.
//
// The policy is configuration, not code: operators extend it via environment
// variables (LoadDynamicActivityPolicyFromEnv, called at worker start) or
// programmatically via SetDynamicActivityPolicy — no rebuild required.

// PluginDangerousLookup, when non-nil, is consulted by
// IsDynamicActivityAllowed for activity names that are not in the static
// registry (i.e. plugin-defined nodes). It reports whether the plugin's
// manifest declares `dangerous: true`. Wired at process start from the same
// place as PluginExecutor / PluginMutatingLookup (typically cmd/worker):
//
//	workflows.PluginDangerousLookup = func(name string) bool {
//	    n := loader.Get(name)
//	    return n != nil && n.Dangerous
//	}
//
// A nil hook falls back to "treat all plugins as non-dangerous" so processes
// that validate definitions without a plugin loader (save-time validators)
// keep working; the worker — the only place a plugin actually executes —
// always wires the hook.
var PluginDangerousLookup func(nodeName string) bool

// DynamicActivityPolicy is the operator-tunable part of the dynamic activity
// gate. The zero value means "defaults only": the built-in read-only
// allowlist applies and no dangerous plugin is permitted.
type DynamicActivityPolicy struct {
	// ExtraAllowedActivities are activity names allowed in ADDITION to the
	// built-in defaultAllowedDynamicActivities. This is how an operator
	// exposes a state-mutating hardcoded activity (e.g. MergeActivity)
	// without rebuilding.
	ExtraAllowedActivities map[string]bool

	// AllowedDangerousPlugins are plugin node names whose manifests declare
	// `dangerous: true` but which the operator has explicitly opted in for
	// use from visual-builder workflows.
	AllowedDangerousPlugins map[string]bool
}

// activityPolicy is the active policy. It is set once at process start
// (before any workflow runs), matching the wiring pattern of
// PluginMutatingLookup; it is not safe to mutate concurrently with running
// workflows.
var activityPolicy DynamicActivityPolicy

// SetDynamicActivityPolicy replaces the active policy. Call at process start,
// before any dynamic workflow executes. Returns the previous policy so tests
// can restore it.
func SetDynamicActivityPolicy(p DynamicActivityPolicy) DynamicActivityPolicy {
	prev := activityPolicy
	activityPolicy = p
	return prev
}

// Environment variables read by LoadDynamicActivityPolicyFromEnv. Values are
// comma-separated activity/plugin names; whitespace around entries is
// trimmed and empty entries ignored.
const (
	// EnvExtraAllowedActivities extends the hardcoded-activity allowlist.
	EnvExtraAllowedActivities = "WB_DYNAMIC_EXTRA_ALLOWED_ACTIVITIES"
	// EnvAllowedDangerousPlugins opts specific dangerous:true plugins in.
	EnvAllowedDangerousPlugins = "WB_DYNAMIC_ALLOWED_DANGEROUS_PLUGINS"
)

// LoadDynamicActivityPolicyFromEnv builds a DynamicActivityPolicy from the
// WB_DYNAMIC_* environment variables and installs it as the active policy.
// Returns the installed policy for logging.
func LoadDynamicActivityPolicyFromEnv() DynamicActivityPolicy {
	p := DynamicActivityPolicy{
		ExtraAllowedActivities:  parseNameSet(os.Getenv(EnvExtraAllowedActivities)),
		AllowedDangerousPlugins: parseNameSet(os.Getenv(EnvAllowedDangerousPlugins)),
	}
	SetDynamicActivityPolicy(p)
	return p
}

// parseNameSet splits a comma-separated list into a set, trimming whitespace
// and dropping empties. Returns nil for an effectively empty input so the
// zero-value policy stays comparable.
func parseNameSet(s string) map[string]bool {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	set := make(map[string]bool)
	for _, part := range strings.Split(s, ",") {
		name := strings.TrimSpace(part)
		if name != "" {
			set[name] = true
		}
	}
	if len(set) == 0 {
		return nil
	}
	return set
}

// defaultAllowedDynamicActivities is the built-in allowlist of hardcoded
// activities that may be invoked from user-defined (visual builder)
// workflows. The default policy is deny-by-default: only read-only /
// analysis activities are listed.
//
// Action activities that mutate external state (Merge, BlockMerge, Approve,
// RequestChanges, AddLabel, SetCommitStatus, NotifySlack, CommentForHumanReview)
// and role-gating activities (ApprovalGate, MultiApprovalGate,
// QuorumApprovalGate, AssignReviewerByRole, NotifyRole, Escalation,
// RolePolicyCheck, RoleRouter) are intentionally NOT in this list. Operators
// who want to expose them opt in via configuration —
// WB_DYNAMIC_EXTRA_ALLOWED_ACTIVITIES or SetDynamicActivityPolicy — no
// rebuild required.
//
// Plugin-defined nodes (executor types like agent_prompt, http_request,
// n8n_bridge) are not in the static registry and are dispatched via
// PluginActivity. They are allowed by default because they are declared by
// the operator in YAML — UNLESS the manifest sets `dangerous: true`, in which
// case the plugin is denied until the operator opts it in via
// WB_DYNAMIC_ALLOWED_DANGEROUS_PLUGINS. See IsDynamicActivityAllowed.
var defaultAllowedDynamicActivities = map[string]bool{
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
	"SecurityCheckActivity":        true,
	"SecretsDetectionActivity":     true,
	"SQLInjectionCheckActivity":    true,
	"XSSCheckActivity":             true,
	"AuthCheckActivity":            true,
	"CryptoCheckActivity":          true,
	"DependencyVulnCheckActivity":  true,
	"InputValidationCheckActivity": true,
	"DeserializationCheckActivity": true,

	// --- C/C++ checks ---
	"ConstCheckActivity":             true,
	"MemorySafetyCheckActivity":      true,
	"BufferOverflowCheckActivity":    true,
	"RAIICheckActivity":              true,
	"UndefinedBehaviorCheckActivity": true,
	"CppCastCheckActivity":           true,
	"MoveSemanticCheckActivity":      true,
	"ThreadSafetyCppCheckActivity":   true,
	"STLUsageCheckActivity":          true,
	"HeaderGuardCheckActivity":       true,
	"CppModernizationCheckActivity":  true,
	"ExceptionSafetyCheckActivity":   true,
	"VirtualDestructorCheckActivity": true,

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
	"DockerfileCheckActivity": true,
	"KubernetesCheckActivity": true,
	"TerraformCheckActivity":  true,
	"HelmCheckActivity":       true,
	"EnvConfigCheckActivity":  true,

	// --- Documentation ---
	"APIDocCheckActivity":      true,
	"ChangelogCheckActivity":   true,
	"ReadmeCheckActivity":      true,
	"DeprecationCheckActivity": true,

	// --- Accessibility ---
	"WCAGCheckActivity":         true,
	"ScreenReaderCheckActivity": true,
	"KeyboardNavCheckActivity":  true,

	// --- Agent resources (read-only quota / availability queries) ---
	// Note: DelegateToAgent / DelegateWithFallback / ParallelDelegate
	// invoke external agents and are NOT included here. Operators can
	// expose them via WB_DYNAMIC_EXTRA_ALLOWED_ACTIVITIES.
	//
	// CheckAgentAvailabilityActivity, SelectBestAgentActivity, and
	// GetAgentQuotaActivity were renamed by Stream F to
	// AgentAvailabilityAnalysis, BestAgentSelectionAnalysis, and
	// AgentQuotaAnalysis. The new names are agent_prompt-based plugin
	// stubs and reach the dynamic dispatcher via the plugin-fallthrough
	// branch of IsDynamicActivityAllowed (read-only, so explicit allowlist
	// entries aren't required).
}
