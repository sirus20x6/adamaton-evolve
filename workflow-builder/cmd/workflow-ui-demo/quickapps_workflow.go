package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/workflowstore"
)

const (
	defaultQuickAppsAppsDir   = "/thearray/git/quickapps/apps"
	defaultQuickAppsMirrorDir = "/thearray/git/quickapps"
)

// quickAppsAppsDir returns the configured apps directory, falling back to the
// historical default. Configurable via QUICKAPPS_APPS_DIR.
func quickAppsAppsDir() string {
	if v := strings.TrimSpace(os.Getenv("QUICKAPPS_APPS_DIR")); v != "" {
		return v
	}
	return defaultQuickAppsAppsDir
}

// quickAppsMirrorDir returns the configured root directory for report
// mirroring. Configurable via QUICKAPPS_MIRROR_DIR.
func quickAppsMirrorDir() string {
	if v := strings.TrimSpace(os.Getenv("QUICKAPPS_MIRROR_DIR")); v != "" {
		return v
	}
	return defaultQuickAppsMirrorDir
}

type quickAppsAppScan struct {
	Name        string            `json:"name"`
	Path        string            `json:"path"`
	Score       int               `json:"score"`
	Signals     []string          `json:"signals"`
	FocusScores map[string]int    `json:"focus_scores,omitempty"`
	Metrics     quickAppsMetrics  `json:"metrics"`
	Files       map[string]bool   `json:"files,omitempty"`
	Extra       map[string]string `json:"extra,omitempty"`
}

type quickAppsMetrics struct {
	DartFiles   int `json:"dart_files"`
	TestFiles   int `json:"test_files"`
	AssetFiles  int `json:"asset_files"`
	ReadmeBytes int `json:"readme_bytes"`
	PlanBytes   int `json:"plan_bytes"`
	TotalFiles  int `json:"total_files"`
}

type quickAppsCommandResult struct {
	Command  string `json:"command"`
	Dir      string `json:"dir"`
	OK       bool   `json:"ok"`
	ExitCode int    `json:"exit_code"`
	Duration string `json:"duration"`
	Output   string `json:"output,omitempty"`
	Err      string `json:"error,omitempty"`
}

type quickAppsNodeResult struct {
	NodeID       string                 `json:"node_id"`
	ActivityName string                 `json:"activity_name"`
	Status       string                 `json:"status"`
	Summary      string                 `json:"summary"`
	Details      map[string]interface{} `json:"details,omitempty"`
}

type quickAppsExecutionResult struct {
	DefinitionID      string                            `json:"definition_id"`
	DefinitionName    string                            `json:"definition_name"`
	AppsDir           string                            `json:"apps_dir"`
	SelectionStrategy string                            `json:"selection_strategy"`
	FocusAreas        []string                          `json:"focus_areas"`
	ScannedApps       []quickAppsAppScan                `json:"scanned_apps"`
	SelectedApp       quickAppsAppScan                  `json:"selected_app"`
	Analysis          map[string][]string               `json:"analysis"`
	Commands          map[string]quickAppsCommandResult `json:"commands"`
	Nodes             map[string]quickAppsNodeResult    `json:"nodes"`
	ReportPath        string                            `json:"report_path"`
	ReportMirror      string                            `json:"report_mirror,omitempty"`
	CreatedAt         time.Time                         `json:"created_at"`
	FinishedAt        time.Time                         `json:"finished_at"`
}

func runQuickAppsWorkflowAsync(ctx context.Context, def workflowstore.WorkflowDefinition, params map[string]interface{}, runID string) {
	result, err := executeQuickAppsWorkflow(ctx, def, params, runID)
	if err != nil {
		payload, _ := json.Marshal(map[string]interface{}{
			"status":  "failed",
			"error":   err.Error(),
			"run_id":  runID,
			"updated": time.Now().UTC(),
		})
		if updateErr := store.UpdateRunStatus(runID, "failed", string(payload)); updateErr != nil {
			log.Printf("failed to mark quickapps run %s as failed: %v", runID, updateErr)
		}
		return
	}

	payload, _ := json.Marshal(result)
	if err := store.UpdateRunStatus(runID, "completed", string(payload)); err != nil {
		log.Printf("failed to finalize quickapps run %s: %v", runID, err)
	}
}

func executeQuickAppsWorkflow(ctx context.Context, def workflowstore.WorkflowDefinition, params map[string]interface{}, runID string) (quickAppsExecutionResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	// SECURITY: apps_dir is NOT caller-controlled. The demo runner shells out
	// to flutter/bash with cmd.Dir set, so honoring an apps_dir from the
	// request body would let any caller pivot the working directory of the
	// subprocess to arbitrary paths. We always use the env-var-controlled
	// root and silently ignore any apps_dir override in the request body.
	if params != nil {
		if _, ok := params["apps_dir"]; ok {
			log.Printf("quickapps: ignoring caller-supplied apps_dir override; using env-controlled root %q", quickAppsAppsDir())
		}
	}
	result := quickAppsExecutionResult{
		DefinitionID:      def.ID,
		DefinitionName:    def.Name,
		AppsDir:           quickAppsAppsDir(),
		SelectionStrategy: stringParam(params, "selection_strategy", "highest-opportunity"),
		FocusAreas:        stringSliceParam(params["focus_areas"], []string{"features", "design", "artwork", "marketing", "code_quality", "testing"}),
		Commands:          make(map[string]quickAppsCommandResult),
		Nodes:             make(map[string]quickAppsNodeResult),
		Analysis:          make(map[string][]string),
		CreatedAt:         time.Now().UTC(),
	}

	scanned, err := scanQuickAppsProjects(result.AppsDir, result.FocusAreas)
	if err != nil {
		return result, err
	}
	result.ScannedApps = scanned

	selected, err := selectQuickAppsProject(scanned, result.SelectionStrategy)
	if err != nil {
		return result, err
	}
	result.SelectedApp = *selected
	result.Nodes["node-1"] = quickAppsNodeResult{
		NodeID:       "node-1",
		ActivityName: "ScanAppsActivity",
		Status:       "completed",
		Summary:      fmt.Sprintf("Scanned %d apps and ranked improvement opportunities.", len(scanned)),
		Details: map[string]interface{}{
			"apps_scanned":   len(scanned),
			"top_candidates": topQuickAppsCandidates(scanned, 5),
		},
	}
	result.Nodes["node-2"] = quickAppsNodeResult{
		NodeID:       "node-2",
		ActivityName: "SelectAppActivity",
		Status:       "completed",
		Summary:      fmt.Sprintf("Selected %s for deeper work.", selected.Name),
		Details: map[string]interface{}{
			"selection_strategy": result.SelectionStrategy,
			"selected_app":       selected.Name,
			"score":              selected.Score,
		},
	}

	analysis := analyzeQuickAppsProject(*selected, result.FocusAreas)
	result.Analysis = analysis
	result.Nodes["node-3"] = quickAppsNodeResult{
		NodeID:       "node-3",
		ActivityName: "AnalyzeImprovementsActivity",
		Status:       "completed",
		Summary:      "Built concrete improvement plans for the selected app.",
		Details: map[string]interface{}{
			"focus_areas": result.FocusAreas,
		},
	}

	var wg sync.WaitGroup
	parallelResults := make(map[string]quickAppsNodeResult)
	var mu sync.Mutex
	runParallel := func(nodeID, activityName, summary string, details map[string]interface{}) {
		defer wg.Done()
		mu.Lock()
		parallelResults[nodeID] = quickAppsNodeResult{
			NodeID:       nodeID,
			ActivityName: activityName,
			Status:       "completed",
			Summary:      summary,
			Details:      details,
		}
		mu.Unlock()
	}

	wg.Add(4)
	go runParallel("node-5", "ImplementFeaturesActivity", "Prepared feature work and captured repo gaps.", map[string]interface{}{
		"plan": analysis["features_plan"],
	})
	go runParallel("node-6", "ImproveDesignActivity", "Prepared design improvements and UX recommendations.", map[string]interface{}{
		"plan": analysis["design_plan"],
	})
	go runParallel("node-7", "ImproveArtworkActivity", "Prepared artwork and visual asset recommendations.", map[string]interface{}{
		"plan": analysis["artwork_plan"],
	})
	go runParallel("node-8", "ImproveMarketingActivity", "Prepared marketing and store-copy recommendations.", map[string]interface{}{
		"plan": analysis["marketing_plan"],
	})
	wg.Wait()
	for k, v := range parallelResults {
		result.Nodes[k] = v
	}

	if err := ctx.Err(); err != nil {
		return result, fmt.Errorf("workflow cancelled: %w", err)
	}
	testResult := runQuickAppsChecks(ctx, selected.Path)
	result.Commands["flutter_analyze"] = testResult.Analyze
	result.Commands["flutter_test"] = testResult.Test
	result.Nodes["node-10"] = quickAppsNodeResult{
		NodeID:       "node-10",
		ActivityName: "RunTestsActivity",
		Status:       "completed",
		Summary:      testResult.Summary,
		Details: map[string]interface{}{
			"analyze_ok": testResult.Analyze.OK,
			"test_ok":    testResult.Test.OK,
		},
	}

	review := reviewQuickAppsProject(*selected, analysis, testResult)
	result.Nodes["node-11"] = quickAppsNodeResult{
		NodeID:       "node-11",
		ActivityName: "CodeReviewActivity",
		Status:       "completed",
		Summary:      review.Summary,
		Details: map[string]interface{}{
			"verdict": review.Verdict,
			"issues":  review.Issues,
		},
	}

	if review.Verdict == "PASS" {
		result.Nodes["node-13"] = quickAppsNodeResult{
			NodeID:       "node-13",
			ActivityName: "GitCommitActivity",
			Status:       "skipped",
			Summary:      "The demo runner generated a report but did not auto-commit source changes.",
			Details: map[string]interface{}{
				"reason": "auto-committing into /thearray/git/quickapps is disabled by default in the demo backend",
			},
		}
	} else {
		result.Nodes["node-14"] = quickAppsNodeResult{
			NodeID:       "node-14",
			ActivityName: "FixIssuesActivity",
			Status:       "completed",
			Summary:      "Compiled a fix plan for the failing review and test findings.",
			Details: map[string]interface{}{
				"issues": review.Issues,
			},
		}
	}

	reportPath, mirrorPath, err := writeQuickAppsReport(runID, result, review)
	if err != nil {
		return result, err
	}
	result.ReportPath = reportPath
	result.ReportMirror = mirrorPath
	result.Nodes["node-15"] = quickAppsNodeResult{
		NodeID:       "node-15",
		ActivityName: "GenerateReportActivity",
		Status:       "completed",
		Summary:      "Wrote a report file for the run.",
		Details: map[string]interface{}{
			"report_path":    reportPath,
			"mirror_path":    mirrorPath,
			"selected_app":   result.SelectedApp.Name,
			"review_verdict": review.Verdict,
		},
	}
	result.FinishedAt = time.Now().UTC()
	return result, nil
}

type quickAppsTestResult struct {
	Analyze quickAppsCommandResult `json:"analyze"`
	Test    quickAppsCommandResult `json:"test"`
	Summary string                 `json:"summary"`
}

type quickAppsReviewResult struct {
	Verdict string   `json:"verdict"`
	Issues  []string `json:"issues"`
	Summary string   `json:"summary"`
}

func runQuickAppsChecks(ctx context.Context, appPath string) quickAppsTestResult {
	result := quickAppsTestResult{}
	if _, err := os.Stat(filepath.Join(appPath, "pubspec.yaml")); err == nil {
		result.Analyze = runBoundedCommand(ctx, appPath, 12*time.Minute, "flutter", "analyze", "--no-pub")
		result.Test = runBoundedCommand(ctx, appPath, 15*time.Minute, "flutter", "test", "--no-pub", "--reporter=compact")
	} else {
		result.Analyze = runBoundedCommand(ctx, appPath, 5*time.Second, "bash", "-lc", "printf 'Skipped: not a Flutter app\\n'")
		result.Test = runBoundedCommand(ctx, appPath, 5*time.Second, "bash", "-lc", "printf 'Skipped: not a Flutter app\\n'")
	}

	summaryParts := []string{}
	if result.Analyze.OK {
		summaryParts = append(summaryParts, "flutter analyze passed")
	} else {
		summaryParts = append(summaryParts, "flutter analyze reported issues")
	}
	if result.Test.OK {
		summaryParts = append(summaryParts, "flutter test passed")
	} else {
		summaryParts = append(summaryParts, "flutter test reported issues")
	}
	result.Summary = strings.Join(summaryParts, "; ")
	return result
}

func reviewQuickAppsProject(selected quickAppsAppScan, analysis map[string][]string, tests quickAppsTestResult) quickAppsReviewResult {
	issues := make([]string, 0, 8)
	if !tests.Analyze.OK {
		issues = append(issues, "flutter analyze did not pass")
	}
	if !tests.Test.OK {
		issues = append(issues, "flutter test did not pass")
	}
	issues = append(issues, analysis["code_quality_plan"]...)
	issues = append(issues, analysis["testing_plan"]...)

	verdict := "PASS"
	if len(issues) > 0 {
		verdict = "REVIEW"
	}

	summary := fmt.Sprintf("Review verdict: %s for %s.", verdict, selected.Name)
	if len(issues) > 0 {
		summary = fmt.Sprintf("%s Found %d actionable items.", summary, len(issues))
	}
	return quickAppsReviewResult{
		Verdict: verdict,
		Issues:  issues,
		Summary: summary,
	}
}

func scanQuickAppsProjects(appsDir string, focusAreas []string) ([]quickAppsAppScan, error) {
	entries, err := os.ReadDir(appsDir)
	if err != nil {
		return nil, fmt.Errorf("scan apps dir: %w", err)
	}

	focusSet := make(map[string]struct{}, len(focusAreas))
	for _, area := range focusAreas {
		focusSet[strings.ToLower(strings.TrimSpace(area))] = struct{}{}
	}

	var scans []quickAppsAppScan
	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") || strings.Contains(entry.Name(), "@tmp") {
			continue
		}
		if !fileExists(filepath.Join(appsDir, entry.Name(), "pubspec.yaml")) {
			continue
		}
		scan, err := inspectQuickAppsProject(filepath.Join(appsDir, entry.Name()), focusSet)
		if err != nil {
			log.Printf("skipping %s: %v", entry.Name(), err)
			continue
		}
		scans = append(scans, scan)
	}

	if len(scans) == 0 {
		return nil, fmt.Errorf("no apps found under %s", appsDir)
	}

	sort.Slice(scans, func(i, j int) bool {
		if scans[i].Score == scans[j].Score {
			return scans[i].Name < scans[j].Name
		}
		return scans[i].Score > scans[j].Score
	})
	return scans, nil
}

func inspectQuickAppsProject(path string, focusSet map[string]struct{}) (quickAppsAppScan, error) {
	name := filepath.Base(path)
	scan := quickAppsAppScan{
		Name:        name,
		Path:        path,
		Signals:     []string{},
		FocusScores: make(map[string]int),
		Files:       make(map[string]bool),
	}

	checks := []struct {
		key     string
		path    string
		weight  int
		signal  string
		present string
		missing string
	}{
		{"README", filepath.Join(path, "README.md"), 18, "README.md", "README.md present", "README.md missing"},
		{"PLAN", filepath.Join(path, "PLAN.md"), 14, "PLAN.md", "PLAN.md present", "PLAN.md missing"},
		{"analysis", filepath.Join(path, "analysis_options.yaml"), 10, "analysis_options.yaml", "analysis options present", "analysis options missing"},
		{"assets", filepath.Join(path, "assets"), 12, "assets", "assets directory present", "assets directory missing"},
		{"tests", filepath.Join(path, "test"), 18, "test", "test directory present", "test directory missing"},
	}

	for _, check := range checks {
		if fileExists(check.path) {
			scan.Score += check.weight / 3
			scan.Signals = append(scan.Signals, check.present)
			scan.Files[check.key] = true
			switch check.key {
			case "README":
				if info, err := os.Stat(check.path); err == nil {
					scan.Metrics.ReadmeBytes = int(info.Size())
				}
			case "PLAN":
				if info, err := os.Stat(check.path); err == nil {
					scan.Metrics.PlanBytes = int(info.Size())
				}
			}
		} else {
			scan.Score += check.weight
			scan.Signals = append(scan.Signals, check.missing)
		}
	}

	scan.Metrics.DartFiles = countFilesWithSuffix(filepath.Join(path, "lib"), ".dart")
	scan.Metrics.TestFiles = countFilesWithSuffix(filepath.Join(path, "test"), ".dart")
	scan.Metrics.AssetFiles = countRegularFiles(filepath.Join(path, "assets"))
	scan.Metrics.TotalFiles = countRegularFiles(path)

	if scan.Metrics.DartFiles == 0 {
		scan.Score += 20
		scan.Signals = append(scan.Signals, "no Dart source files found")
	}
	if scan.Metrics.TestFiles == 0 {
		scan.Score += 12
		scan.Signals = append(scan.Signals, "no Dart tests found")
	}
	if scan.Metrics.AssetFiles == 0 {
		scan.Score += 6
		scan.Signals = append(scan.Signals, "no asset files found")
	}

	pubspec := filepath.Join(path, "pubspec.yaml")
	if fileExists(pubspec) {
		scan.Files["pubspec"] = true
		pubspecBytes, _ := os.ReadFile(pubspec)
		if bytes.Contains(bytes.ToLower(pubspecBytes), []byte("flutter:")) {
			scan.Score += 2
		}
		if bytes.Contains(bytes.ToLower(pubspecBytes), []byte("dev_dependencies")) {
			scan.Score -= 1
		}
	}

	type focusScore struct {
		name  string
		score int
	}
	allFocusScores := []focusScore{
		{"features", scoreFeatureOpportunity(scan)},
		{"design", scoreDesignOpportunity(scan)},
		{"artwork", scoreArtworkOpportunity(scan)},
		{"marketing", scoreMarketingOpportunity(scan)},
		{"code_quality", scoreCodeQualityOpportunity(scan)},
		{"testing", scoreTestingOpportunity(scan)},
	}
	for _, item := range allFocusScores {
		scan.FocusScores[item.name] = item.score
		if len(focusSet) == 0 {
			scan.Score += item.score
			continue
		}
		if _, ok := focusSet[item.name]; ok {
			scan.Score += item.score
		}
	}
	return scan, nil
}

func selectQuickAppsProject(scans []quickAppsAppScan, strategy string) (*quickAppsAppScan, error) {
	if len(scans) == 0 {
		return nil, fmt.Errorf("no app candidates")
	}
	switch strings.ToLower(strings.TrimSpace(strategy)) {
	case "most-complete":
		best := scans[len(scans)-1]
		for _, scan := range scans {
			if scan.Score < best.Score {
				best = scan
			}
		}
		return &best, nil
	case "smallest-scope":
		best := scans[0]
		for _, scan := range scans {
			if scan.Metrics.DartFiles < best.Metrics.DartFiles {
				best = scan
			}
		}
		return &best, nil
	default:
		return &scans[0], nil
	}
}

func analyzeQuickAppsProject(selected quickAppsAppScan, focusAreas []string) map[string][]string {
	plans := map[string][]string{
		"features_plan":     {},
		"design_plan":       {},
		"artwork_plan":      {},
		"marketing_plan":    {},
		"code_quality_plan": {},
		"testing_plan":      {},
	}

	if selected.Metrics.TestFiles == 0 {
		plans["testing_plan"] = append(plans["testing_plan"], "Add focused widget tests for the primary screen and edge cases.")
		plans["testing_plan"] = append(plans["testing_plan"], "Add a smoke test that exercises the launch flow and top-level navigation.")
	}
	if selected.Files["analysis"] == false {
		plans["code_quality_plan"] = append(plans["code_quality_plan"], "Add analysis_options.yaml so linting is consistent across the app.")
	}
	if selected.Metrics.DartFiles < 10 {
		plans["features_plan"] = append(plans["features_plan"], "Expand the core feature set with a clearer primary action and one follow-up flow.")
	} else {
		plans["features_plan"] = append(plans["features_plan"], "Polish the existing flow with clearer loading, empty, and error states.")
	}
	if selected.Metrics.AssetFiles == 0 {
		plans["artwork_plan"] = append(plans["artwork_plan"], "Add branded app icon and launch imagery to improve the first impression.")
	}
	if selected.Metrics.ReadmeBytes < 2000 {
		plans["marketing_plan"] = append(plans["marketing_plan"], "Expand README with screenshots, feature bullets, and a quick-start section.")
	} else {
		plans["marketing_plan"] = append(plans["marketing_plan"], "Tighten the README copy to surface the strongest app benefits earlier.")
	}
	if selected.Metrics.DartFiles > 0 && selected.Metrics.TestFiles == 0 {
		plans["testing_plan"] = append(plans["testing_plan"], "Introduce widget tests around the highest-value screens before adding more features.")
	}
	if selected.Metrics.AssetFiles < 5 {
		plans["design_plan"] = append(plans["design_plan"], "Improve visual hierarchy with a stronger color system and a more deliberate empty state.")
	} else {
		plans["design_plan"] = append(plans["design_plan"], "Refine spacing, typography, and contrast to reduce visual noise.")
	}

	return plans
}

// boundedWriter is an io.Writer that caps the bytes written to an
// underlying *bytes.Buffer at max. Once the buffer is full, additional
// Write calls return success (so the subprocess does not block on a closed
// pipe) but increment a counter so callers can append a "[N bytes
// truncated]" marker.
//
// os/exec serializes writes to a single shared buffer when cmd.Stdout ==
// cmd.Stderr, but we use distinct buffers per stream so the mutex below
// protects only this writer's own bookkeeping (it still matters because
// os/exec spins one goroutine per pipe).
type boundedWriter struct {
	mu      sync.Mutex
	buf     *bytes.Buffer
	max     int
	dropped int64
}

func (b *boundedWriter) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	avail := b.max - b.buf.Len()
	if avail <= 0 {
		b.dropped += int64(len(p))
		// Claim the full write so the child process keeps progressing
		// (otherwise it sees a short write and may block or error).
		return len(p), nil
	}
	if len(p) > avail {
		b.buf.Write(p[:avail])
		b.dropped += int64(len(p) - avail)
		return len(p), nil
	}
	return b.buf.Write(p)
}

// Per-stream output cap. 512 KiB stdout + 512 KiB stderr == 1 MiB max
// captured. Anything bigger gets truncated with a marker.
const subprocessStreamCap = 512 * 1024

func runBoundedCommand(parent context.Context, dir string, timeout time.Duration, name string, args ...string) quickAppsCommandResult {
	start := time.Now()
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	// Build a minimal environment for the subprocess so we don't leak host
	// secrets like API_TOKEN, GH tokens, or encryption keys into Flutter
	// tooling. Only forward variables that are actually needed.
	cmd.Env = buildSubprocessEnv(
		"CI=true",
		"FLUTTER_SUPPRESS_ANALYTICS=true",
		"PUB_ENVIRONMENT=gogents.demo",
	)

	// Linux-specific: place the child in its own process group so we can
	// signal the entire descendant tree on cancel/timeout. flutter spawns
	// dart/pub/gradle which would otherwise survive a context kill of the
	// direct child.
	configureProcessGroup(cmd)

	var stdoutBuf, stderrBuf bytes.Buffer
	stdoutW := &boundedWriter{buf: &stdoutBuf, max: subprocessStreamCap}
	stderrW := &boundedWriter{buf: &stderrBuf, max: subprocessStreamCap}
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW

	err := cmd.Run()

	stdoutW.mu.Lock()
	stdoutDropped := stdoutW.dropped
	stdoutW.mu.Unlock()
	stderrW.mu.Lock()
	stderrDropped := stderrW.dropped
	stderrW.mu.Unlock()

	out := strings.TrimSpace(stdoutBuf.String() + stderrBuf.String())
	if total := stdoutDropped + stderrDropped; total > 0 {
		out = fmt.Sprintf("%s\n... [%d bytes truncated]", out, total)
	}
	// Defense-in-depth: even with bounded streams, cap the captured field
	// itself for callers that store it in JSON.
	if len(out) > 8000 {
		out = out[:8000] + "\n...truncated..."
	}

	result := quickAppsCommandResult{
		Command:  strings.Join(append([]string{name}, args...), " "),
		Dir:      dir,
		Duration: time.Since(start).Round(time.Millisecond).String(),
		Output:   out,
	}
	if err == nil {
		result.OK = true
		return result
	}

	result.Err = err.Error()
	if exitErr, ok := err.(*exec.ExitError); ok {
		result.ExitCode = exitErr.ExitCode()
	} else if ctx.Err() == context.DeadlineExceeded {
		result.ExitCode = -1
		result.Err = "command timed out"
	} else {
		result.ExitCode = -1
	}
	return result
}

// pathContained reports whether candidate, after symlink resolution of its
// existing ancestors, is rooted inside root. We resolve symlinks so a path
// like "data/workflow-runs/<symlink-to-/etc>/foo" is rejected even if the
// lexical join looks fine. If candidate's ancestors don't yet exist (which
// is normal — we are about to create them), we walk up to the nearest
// existing parent, evalSymlinks that, and check the lexical path from
// there.
func pathContained(root, candidate string) (bool, error) {
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return false, err
	}
	absCand, err := filepath.Abs(candidate)
	if err != nil {
		return false, err
	}
	// EvalSymlinks fails if the path doesn't exist; walk up to the nearest
	// existing ancestor, resolve, then re-join the unresolved tail.
	resolvedRoot, err := filepath.EvalSymlinks(absRoot)
	if err != nil {
		// If the root itself doesn't exist, fall back to the absolute lexical
		// form. The caller's MkdirAll will create it next.
		resolvedRoot = absRoot
	}
	resolvedCand := absCand
	if eval, err := filepath.EvalSymlinks(absCand); err == nil {
		resolvedCand = eval
	} else {
		// Walk up looking for an existing ancestor.
		dir := filepath.Dir(absCand)
		tail := filepath.Base(absCand)
		for dir != "/" && dir != "." {
			if eval, err := filepath.EvalSymlinks(dir); err == nil {
				resolvedCand = filepath.Join(eval, tail)
				break
			}
			tail = filepath.Join(filepath.Base(dir), tail)
			dir = filepath.Dir(dir)
		}
	}
	rel, err := filepath.Rel(resolvedRoot, resolvedCand)
	if err != nil {
		return false, err
	}
	if rel == "." {
		return true, nil
	}
	if strings.HasPrefix(rel, "..") {
		return false, nil
	}
	return true, nil
}

func writeQuickAppsReport(runID string, result quickAppsExecutionResult, review quickAppsReviewResult) (string, string, error) {
	created := result.CreatedAt
	if created.IsZero() {
		created = time.Now().UTC()
	}

	// Sanitize runID before using it as a filesystem path component. runID
	// flows in from the run-creation API and must not be allowed to traverse
	// out of the workflow-runs root.
	safeRunID := sanitizeFileName(runID)
	if safeRunID == "" {
		safeRunID = "run"
	}
	runRoot := filepath.Join("data", "workflow-runs")
	runDir := filepath.Join(runRoot, safeRunID)
	if ok, err := pathContained(runRoot, runDir); err != nil || !ok {
		return "", "", fmt.Errorf("write report: refused to write outside %s", runRoot)
	}
	if err := os.MkdirAll(runDir, 0o750); err != nil {
		return "", "", fmt.Errorf("create run dir: %w", err)
	}

	reportPath := filepath.Join(runDir, "IMPROVEMENTS.md")
	if ok, err := pathContained(runRoot, reportPath); err != nil || !ok {
		return "", "", fmt.Errorf("write report: refused to write outside %s", runRoot)
	}
	report := buildQuickAppsReport(result, review)
	// 0640: owner read/write, group read, world none. The report can contain
	// path data and command output we don't want world-readable on shared hosts.
	//
	// O_NOFOLLOW closes the leaf-component symlink-swap window that exists
	// between pathContained's EvalSymlinks check above and the actual write
	// here: an attacker who can swap reportPath for a symlink pointing at
	// /etc would otherwise win the TOCTOU race. Ancestor symlinks are NOT
	// protected here; defense relies on the data/workflow-runs/ root being
	// non-writable by untrusted users. Reports may overwrite an existing
	// file (so no O_EXCL); we use O_TRUNC to match the os.WriteFile semantic
	// the call previously had.
	if err := writeFileNoFollow(reportPath, []byte(report), 0o640); err != nil {
		return "", "", fmt.Errorf("write report: %w", err)
	}

	mirrorPath := ""
	mirrorRoot := quickAppsMirrorDir()
	targetMirrorDir := filepath.Join(mirrorRoot, "competitive-intel", "reports", "gogents")
	if _, err := os.Stat(filepath.Join(mirrorRoot, "competitive-intel")); err == nil {
		if err := os.MkdirAll(targetMirrorDir, 0o750); err != nil {
			log.Printf("quickapps mirror mkdir %s: %v", targetMirrorDir, err)
		} else {
			candidate := filepath.Join(targetMirrorDir, fmt.Sprintf("%s-%s.md", created.Format("20060102-150405"), sanitizeFileName(result.SelectedApp.Name)))
			// Refuse to write outside quickAppsMirrorDir() even if the
			// candidate path lexically looks fine — symlink-based escapes
			// are caught by pathContained's EvalSymlinks resolution.
			if ok, err := pathContained(mirrorRoot, candidate); err != nil || !ok {
				log.Printf("quickapps mirror write refused: %s is not contained under %s", candidate, mirrorRoot)
			} else if err := writeFileNoFollow(candidate, []byte(report), 0o640); err != nil {
				log.Printf("quickapps mirror write %s: %v", candidate, err)
			} else {
				mirrorPath = candidate
			}
		}
	}

	return reportPath, mirrorPath, nil
}

func buildQuickAppsReport(result quickAppsExecutionResult, review quickAppsReviewResult) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# GoGents QuickApps Improvement Run\n\n")
	fmt.Fprintf(&b, "- Definition: %s (%s)\n", result.DefinitionName, result.DefinitionID)
	fmt.Fprintf(&b, "- Apps dir: %s\n", result.AppsDir)
	fmt.Fprintf(&b, "- Strategy: %s\n", result.SelectionStrategy)
	fmt.Fprintf(&b, "- Selected app: %s\n", result.SelectedApp.Name)
	fmt.Fprintf(&b, "- Selected path: %s\n", result.SelectedApp.Path)
	fmt.Fprintf(&b, "- Review verdict: %s\n", review.Verdict)
	if result.ReportMirror != "" {
		fmt.Fprintf(&b, "- Mirror report: %s\n", result.ReportMirror)
	}
	b.WriteString("\n## Scan Signals\n")
	for _, signal := range result.SelectedApp.Signals {
		fmt.Fprintf(&b, "- %s\n", signal)
	}

	b.WriteString("\n## Improvement Plans\n")
	for _, key := range []string{"features_plan", "design_plan", "artwork_plan", "marketing_plan", "code_quality_plan", "testing_plan"} {
		title := strings.TrimSuffix(key, "_plan")
		fmt.Fprintf(&b, "### %s\n", titleCase(strings.ReplaceAll(title, "_", " ")))
		items := result.Analysis[key]
		if len(items) == 0 {
			b.WriteString("- No concrete changes identified.\n")
			continue
		}
		for _, item := range items {
			fmt.Fprintf(&b, "- %s\n", item)
		}
		b.WriteString("\n")
	}

	b.WriteString("## Commands\n")
	for _, name := range []string{"flutter_analyze", "flutter_test"} {
		cmd := result.Commands[name]
		fmt.Fprintf(&b, "### %s\n", name)
		fmt.Fprintf(&b, "- Command: `%s`\n", cmd.Command)
		fmt.Fprintf(&b, "- Result: %t\n", cmd.OK)
		fmt.Fprintf(&b, "- Exit code: %d\n", cmd.ExitCode)
		if cmd.Err != "" {
			fmt.Fprintf(&b, "- Error: %s\n", cmd.Err)
		}
		if cmd.Output != "" {
			b.WriteString("- Output:\n")
			for _, line := range strings.Split(cmd.Output, "\n") {
				fmt.Fprintf(&b, "  %s\n", line)
			}
		}
		b.WriteString("\n")
	}

	b.WriteString("## Review\n")
	fmt.Fprintf(&b, "- Verdict: %s\n", review.Verdict)
	if len(review.Issues) == 0 {
		b.WriteString("- Issues: none\n")
	} else {
		for _, issue := range review.Issues {
			fmt.Fprintf(&b, "- %s\n", issue)
		}
	}
	b.WriteString("\n## Node Results\n")
	keys := make([]string, 0, len(result.Nodes))
	for key := range result.Nodes {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		node := result.Nodes[key]
		fmt.Fprintf(&b, "### %s - %s\n", key, node.ActivityName)
		fmt.Fprintf(&b, "- Status: %s\n", node.Status)
		fmt.Fprintf(&b, "- Summary: %s\n", node.Summary)
		if len(node.Details) > 0 {
			details, _ := json.MarshalIndent(node.Details, "", "  ")
			b.WriteString("- Details:\n")
			for _, line := range strings.Split(string(details), "\n") {
				fmt.Fprintf(&b, "  %s\n", line)
			}
		}
		b.WriteString("\n")
	}

	return b.String()
}

func topQuickAppsCandidates(scans []quickAppsAppScan, limit int) []quickAppsAppScan {
	if limit <= 0 || limit > len(scans) {
		limit = len(scans)
	}
	out := make([]quickAppsAppScan, limit)
	copy(out, scans[:limit])
	return out
}

func scoreFeatureOpportunity(scan quickAppsAppScan) int {
	score := 0
	if scan.Metrics.DartFiles == 0 {
		score += 20
	} else if scan.Metrics.DartFiles < 10 {
		score += 8
	}
	if scan.Metrics.TotalFiles < 50 {
		score += 4
	}
	return score
}

func scoreDesignOpportunity(scan quickAppsAppScan) int {
	score := 0
	if scan.Metrics.AssetFiles == 0 {
		score += 18
	}
	if !scan.Files["analysis"] {
		score += 4
	}
	return score
}

func scoreArtworkOpportunity(scan quickAppsAppScan) int {
	score := 0
	if scan.Metrics.AssetFiles < 5 {
		score += 15
	}
	if !scan.Files["assets"] {
		score += 4
	}
	return score
}

func scoreMarketingOpportunity(scan quickAppsAppScan) int {
	score := 0
	if scan.Metrics.ReadmeBytes == 0 {
		score += 20
	} else if scan.Metrics.ReadmeBytes < 2000 {
		score += 8
	}
	if scan.Metrics.PlanBytes == 0 {
		score += 4
	}
	return score
}

func scoreCodeQualityOpportunity(scan quickAppsAppScan) int {
	score := 0
	if !scan.Files["analysis"] {
		score += 16
	}
	if scan.Metrics.TestFiles == 0 {
		score += 10
	}
	if scan.Metrics.DartFiles > 0 {
		score += int(float64(scan.Metrics.DartFiles) * 0.25)
	}
	return score
}

func scoreTestingOpportunity(scan quickAppsAppScan) int {
	score := 0
	if scan.Metrics.TestFiles == 0 {
		score += 20
	}
	if scan.Metrics.DartFiles > 0 && scan.Metrics.TestFiles < scan.Metrics.DartFiles/4 {
		score += 8
	}
	return score
}

func countFilesWithSuffix(root, suffix string) int {
	if !dirExists(root) {
		return 0
	}
	count := 0
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if strings.HasSuffix(strings.ToLower(d.Name()), strings.ToLower(suffix)) {
			count++
		}
		return nil
	})
	return count
}

func countRegularFiles(root string) int {
	if !dirExists(root) {
		return 0
	}
	count := 0
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		count++
		return nil
	})
	return count
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func dirExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func stringParam(params map[string]interface{}, key, fallback string) string {
	if params == nil {
		return fallback
	}
	raw, ok := params[key]
	if !ok || raw == nil {
		return fallback
	}
	if s, ok := raw.(string); ok && strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}

func stringSliceParam(raw interface{}, fallback []string) []string {
	if raw == nil {
		return append([]string(nil), fallback...)
	}
	switch v := raw.(type) {
	case []string:
		if len(v) == 0 {
			return append([]string(nil), fallback...)
		}
		out := make([]string, 0, len(v))
		for _, item := range v {
			item = strings.TrimSpace(item)
			if item != "" {
				out = append(out, item)
			}
		}
		if len(out) == 0 {
			return append([]string(nil), fallback...)
		}
		return out
	case []interface{}:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok {
				s = strings.TrimSpace(s)
				if s != "" {
					out = append(out, s)
				}
			}
		}
		if len(out) == 0 {
			return append([]string(nil), fallback...)
		}
		return out
	case string:
		if strings.TrimSpace(v) == "" {
			return append([]string(nil), fallback...)
		}
		parts := strings.Split(v, ",")
		out := make([]string, 0, len(parts))
		for _, part := range parts {
			part = strings.TrimSpace(part)
			if part != "" {
				out = append(out, part)
			}
		}
		if len(out) == 0 {
			return append([]string(nil), fallback...)
		}
		return out
	default:
		return append([]string(nil), fallback...)
	}
}

func sanitizeFileName(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	if value == "" {
		return "workflow"
	}
	var b strings.Builder
	for _, r := range value {
		switch {
		case r >= 'a' && r <= 'z':
			b.WriteRune(r)
		case r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteRune('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "workflow"
	}
	return out
}

// titleCase capitalizes the first letter of s. Used in lieu of the deprecated
// strings.Title.
func titleCase(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

// writeFileNoFollow writes data to path with O_NOFOLLOW set on open, so the
// open fails with ELOOP when the leaf component is a symlink. Uses O_TRUNC
// (not O_EXCL) to preserve the os.WriteFile-equivalent overwrite semantic
// that report writers expect when a run is re-executed. Only the leaf
// component is protected — see the call site comment for the ancestor
// trust model.
func writeFileNoFollow(path string, data []byte, perm os.FileMode) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC|syscall.O_NOFOLLOW, perm)
	if err != nil {
		return err
	}
	if _, werr := f.Write(data); werr != nil {
		_ = f.Close()
		return werr
	}
	return f.Close()
}

// buildSubprocessEnv returns a minimal environment to pass to subprocesses
// (Flutter, dart, bash). We deliberately drop the host environment so
// credentials and other sensitive configuration don't leak into child
// processes — only forward variables that the tooling needs.
func buildSubprocessEnv(extra ...string) []string {
	keys := []string{
		"PATH",
		"HOME",
		"USER",
		"LANG",
		"LC_ALL",
		"TERM",
		"PUB_CACHE",
		"FLUTTER_ROOT",
		"DART_SDK",
		"ANDROID_HOME",
		"ANDROID_SDK_ROOT",
		"JAVA_HOME",
	}
	env := make([]string, 0, len(keys)+len(extra))
	for _, k := range keys {
		if v, ok := os.LookupEnv(k); ok {
			env = append(env, k+"="+v)
		}
	}
	env = append(env, extra...)
	return env
}
