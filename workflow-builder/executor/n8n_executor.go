package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/pluginloader"
)

// N8nExecutor sends execution requests to the n8n bridge sidecar.
//
// The bridge URL is set via constructor / config and is expected to point at
// a localhost sidecar (default: http://localhost:5679). We do NOT plumb the
// bridge URL through templates from workflow input, so the SSRF surface here
// is small. Even so, we run the URL through validateRequestURL before each
// request so that an operator who points BridgeURL somewhere user-influenced
// still gets the scheme allow-list check; private-IP blocking is bypassed
// when GOGENTS_HTTP_EXECUTOR_ALLOW_PRIVATE=true, which is the right knob for
// the localhost-sidecar use case.
type N8nExecutor struct {
	BridgeURL  string
	HTTPClient *http.Client
}

// Compile-time check that *N8nExecutor satisfies Executor. Catches
// signature drift if the interface changes.
var _ Executor = (*N8nExecutor)(nil)

func (e *N8nExecutor) Execute(ctx context.Context, node *pluginloader.PluginNode, input map[string]interface{}) (interface{}, error) {
	baseURL := e.BridgeURL
	if baseURL == "" {
		baseURL = "http://localhost:5679"
	}

	parsed, err := url.Parse(baseURL + "/execute")
	if err != nil {
		return nil, fmt.Errorf("parse n8n bridge URL: %w", err)
	}
	if err := validateRequestURL(parsed); err != nil {
		return nil, fmt.Errorf("n8n bridge URL %q rejected: %w", parsed.String(), err)
	}

	client := e.HTTPClient
	if client == nil {
		client = getSharedClient()
	}

	reqBody, err := json.Marshal(map[string]interface{}{
		"nodeName":   node.Executor.NodeName,
		"parameters": input,
		"inputData":  []map[string]interface{}{{"json": input}},
	})
	if err != nil {
		return nil, fmt.Errorf("marshal n8n request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, parsed.String(), bytes.NewReader(reqBody))
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("n8n bridge request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("n8n bridge returned %d: %s", resp.StatusCode, string(body))
	}

	var result struct {
		Success bool        `json:"success"`
		Data    interface{} `json:"data"`
		Error   string      `json:"error"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return string(body), nil
	}

	if !result.Success {
		return nil, fmt.Errorf("n8n execution failed: %s", result.Error)
	}

	return result.Data, nil
}
