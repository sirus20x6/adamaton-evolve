// CLI tool to import n8n community node packages into GoGents.
//
// Usage:
//   go run ./cmd/n8n-import <package-name>
//
// Example:
//   go run ./cmd/n8n-import n8n-nodes-slack
//
// This will:
// 1. Run `npm install <package-name>` in plugins/n8n-bridge/
// 2. Start the n8n bridge sidecar if not running
// 3. POST /load to load the package
// 4. GET /describe to fetch all node descriptions
// 5. Convert each to a GoGents plugin YAML file in plugins/n8n/
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/pluginloader"
	"gopkg.in/yaml.v3"
)

// safeFilenameRe is the strict allow-list for output YAML basenames.
// Anything else is rejected to prevent path traversal via package-controlled names.
var safeFilenameRe = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// safePackageRe matches valid npm package names (scoped or unscoped).
// Conservative: lowercase + digits + . _ / - . Rejects shell metacharacters.
var safePackageRe = regexp.MustCompile(`^@?[a-z0-9][a-z0-9._/-]*$`)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "Usage: %s <n8n-package-name>\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "Example: %s n8n-nodes-slack\n", os.Args[0])
		os.Exit(1)
	}

	packageName := os.Args[1]
	if !safePackageRe.MatchString(packageName) {
		log.Fatalf("invalid package name %q: must match %s", packageName, safePackageRe.String())
	}

	// Locate the repo root by walking upward looking for plugins/n8n-bridge/server.js.
	// Lets the tool be invoked from any directory inside the repo.
	repoRoot, err := findRepoRoot()
	if err != nil {
		log.Fatalf("could not locate repo root containing plugins/n8n-bridge/server.js: %v", err)
	}
	bridgeDir := filepath.Join(repoRoot, "plugins", "n8n-bridge")
	outputDir := filepath.Join(repoRoot, "plugins", "n8n")
	bridgeURL := "http://localhost:5679"

	// Step 1: Install the package
	fmt.Printf("Installing %s...\n", packageName)
	cmd := exec.Command("npm", "install", packageName)
	cmd.Dir = bridgeDir
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		log.Fatalf("npm install failed: %v", err)
	}

	// Step 2: Check if bridge is running
	client := &http.Client{Timeout: 5 * time.Second}
	healthResp, err := client.Get(bridgeURL + "/health")
	if err != nil {
		fmt.Println("n8n bridge not running. Start it with:")
		fmt.Printf("  cd %s && npm start\n", bridgeDir)
		fmt.Println("Then re-run this command.")
		os.Exit(1)
	}
	healthBody, _ := io.ReadAll(healthResp.Body)
	healthResp.Body.Close()
	if healthResp.StatusCode != http.StatusOK {
		log.Fatalf("bridge /health returned %d: %s", healthResp.StatusCode, truncate(healthBody, 500))
	}

	// Step 3: Load the package
	fmt.Printf("Loading %s in bridge...\n", packageName)
	loadBody := fmt.Sprintf(`{"packageName":"%s"}`, packageName)
	resp, err := client.Post(bridgeURL+"/load", "application/json", strings.NewReader(loadBody))
	if err != nil {
		log.Fatalf("Failed to load package: %v", err)
	}
	body, readErr := io.ReadAll(resp.Body)
	resp.Body.Close()
	if readErr != nil {
		log.Fatalf("Failed to read /load response: %v", readErr)
	}
	if resp.StatusCode != http.StatusOK {
		log.Fatalf("/load returned %d: %s", resp.StatusCode, truncate(body, 1000))
	}

	var loadResult struct {
		Loaded int      `json:"loaded"`
		Nodes  []string `json:"nodes"`
	}
	if err := json.Unmarshal(body, &loadResult); err != nil {
		log.Fatalf("Failed to parse /load response: %v\nbody: %s", err, truncate(body, 1000))
	}
	fmt.Printf("Loaded %d nodes: %s\n", loadResult.Loaded, strings.Join(loadResult.Nodes, ", "))

	// Step 4: Fetch descriptions
	resp, err = client.Get(bridgeURL + "/describe")
	if err != nil {
		log.Fatalf("Failed to fetch descriptions: %v", err)
	}
	body, readErr = io.ReadAll(resp.Body)
	resp.Body.Close()
	if readErr != nil {
		log.Fatalf("Failed to read /describe response: %v", readErr)
	}
	if resp.StatusCode != http.StatusOK {
		log.Fatalf("/describe returned %d: %s", resp.StatusCode, truncate(body, 1000))
	}

	var descResult struct {
		Nodes []json.RawMessage `json:"nodes"`
		Count int               `json:"count"`
	}
	if err := json.Unmarshal(body, &descResult); err != nil {
		log.Fatalf("Failed to parse /describe response: %v\nbody: %s", err, truncate(body, 1000))
	}

	// Step 5: Convert and write YAML files
	if err := os.MkdirAll(outputDir, 0755); err != nil {
		log.Fatal(err)
	}

	// Resolve outputDir to absolute, then we re-verify each write target stays under it.
	absOutput, err := filepath.Abs(outputDir)
	if err != nil {
		log.Fatalf("resolve output dir: %v", err)
	}

	written := 0
	for _, raw := range descResult.Nodes {
		plugin, err := pluginloader.ParseN8nDescription(raw)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Warning: failed to parse node: %v\n", err)
			continue
		}

		data, err := yaml.Marshal(plugin)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Warning: failed to marshal %s: %v\n", plugin.Name, err)
			continue
		}

		baseName := n8nToActivityName(plugin.Name)
		// filepath.Base defends against any "/" that slipped through, then we re-validate.
		baseName = filepath.Base(baseName)
		if !safeFilenameRe.MatchString(baseName) {
			fmt.Fprintf(os.Stderr, "Warning: skipping node %q: derived filename %q not in allow-list\n", plugin.Name, baseName)
			continue
		}

		filename := baseName + ".yaml"
		path := filepath.Join(outputDir, filename)

		// Containment check: even after sanitization, ensure final path is inside absOutput.
		absPath, err := filepath.Abs(path)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Warning: abs %s: %v\n", path, err)
			continue
		}
		if !strings.HasPrefix(absPath, absOutput+string(os.PathSeparator)) && absPath != absOutput {
			fmt.Fprintf(os.Stderr, "Warning: refusing to write outside %s: %s\n", absOutput, absPath)
			continue
		}

		if err := os.WriteFile(path, data, 0644); err != nil {
			fmt.Fprintf(os.Stderr, "Warning: failed to write %s: %v\n", path, err)
			continue
		}

		fmt.Printf("  Written: %s -> %s\n", plugin.DisplayName, path)
		written++
	}

	fmt.Printf("\nImported %d nodes from %s\n", written, packageName)
}

// n8nToActivityName strips the "N8nActivity" suffix and lowercases the result.
// Output is intentionally re-validated against safeFilenameRe by the caller.
func n8nToActivityName(name string) string {
	stripped := strings.ReplaceAll(name, "N8nActivity", "")
	// Reject obvious traversal markers up front. Caller's regex catches the rest.
	if strings.ContainsAny(stripped, "/\\\x00") || strings.Contains(stripped, "..") {
		return ""
	}
	// Reject any non-printable bytes.
	for _, r := range stripped {
		if r < 0x20 || r == 0x7f {
			return ""
		}
	}
	return strings.ToLower(stripped)
}

// findRepoRoot walks up to 10 levels from cwd looking for plugins/n8n-bridge/server.js.
func findRepoRoot() (string, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	dir := cwd
	for i := 0; i < 10; i++ {
		candidate := filepath.Join(dir, "plugins", "n8n-bridge", "server.js")
		if _, err := os.Stat(candidate); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return "", fmt.Errorf("not found within 10 levels of %s", cwd)
}

func truncate(b []byte, max int) string {
	if len(b) <= max {
		return string(b)
	}
	return string(b[:max]) + "...(truncated)"
}
