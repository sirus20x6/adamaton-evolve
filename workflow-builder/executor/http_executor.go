package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"text/template"

	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/pluginloader"
)

// httpExecutorMaxBytes caps the response body the HTTP executor returns to a
// workflow. Bodies larger than this are an error, not a truncation: the
// workflow gets a clear failure rather than silently-incomplete data.
const httpExecutorMaxBytes = 1 << 20 // 1 MiB

// HTTPExecutor makes templated HTTP requests. URLs and bodies pass through
// text/template with workflow input as the data context, which means the
// rendered URL is, in effect, attacker-controlled. Every outbound request
// goes through validateRequestURL so a workflow author can't trick a worker
// into hitting localhost or the metadata service. Redirects re-validate.
type HTTPExecutor struct {
	HTTPClient *http.Client
}

// Compile-time check that *HTTPExecutor satisfies Executor. Catches
// signature drift if the interface changes.
var _ Executor = (*HTTPExecutor)(nil)

func (e *HTTPExecutor) Execute(ctx context.Context, node *pluginloader.PluginNode, input map[string]interface{}) (interface{}, error) {
	client := e.HTTPClient
	if client == nil {
		client = getSharedClient()
	}

	// Render URL template
	rawURL, err := renderTemplate("url", node.Executor.URL, input)
	if err != nil {
		return nil, fmt.Errorf("render URL: %w", err)
	}

	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("parse rendered URL %q: %w", rawURL, err)
	}
	if err := validateRequestURL(parsed); err != nil {
		return nil, fmt.Errorf("URL %q rejected: %w", rawURL, err)
	}

	method := node.Executor.Method
	if method == "" {
		method = "POST"
	}

	// Render body template
	var body io.Reader
	if node.Executor.BodyTemplate != "" {
		rendered, err := renderTemplate("body", node.Executor.BodyTemplate, input)
		if err != nil {
			return nil, fmt.Errorf("render body: %w", err)
		}
		body = bytes.NewBufferString(rendered)
	} else if method != "GET" {
		// Default: JSON-encode all input. Surface marshal errors instead of
		// silently sending nothing.
		data, err := json.Marshal(input)
		if err != nil {
			return nil, fmt.Errorf("marshal input body: %w", err)
		}
		body = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, parsed.String(), body)
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	for k, v := range node.Executor.Headers {
		rendered, err := renderTemplate("header-"+k, v, input)
		if err != nil {
			// Skipping a header silently was the previous behaviour; surface
			// the failure instead — header templating errors are almost
			// always misconfiguration the workflow author wants to know about.
			return nil, fmt.Errorf("render header %q: %w", k, err)
		}
		req.Header.Set(k, rendered)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("HTTP request failed: %w", err)
	}
	defer resp.Body.Close()

	// Read one byte beyond the cap so we can detect truncation rather than
	// silently handing the workflow a partial body as if it were complete.
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, httpExecutorMaxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}
	if int64(len(respBody)) > httpExecutorMaxBytes {
		return nil, fmt.Errorf("response body exceeds %d bytes", httpExecutorMaxBytes)
	}

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(respBody))
	}

	// Try to parse as JSON
	var result interface{}
	if err := json.Unmarshal(respBody, &result); err != nil {
		return string(respBody), nil
	}
	return result, nil
}

// renderTemplate parses a template with `missingkey=error` so that a typo in
// the workflow's variable name surfaces as a clear error instead of silently
// rendering "<no value>" into the URL.
func renderTemplate(name, tmplStr string, data interface{}) (string, error) {
	tmpl, err := template.New(name).Option("missingkey=error").Parse(tmplStr)
	if err != nil {
		return "", err
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", err
	}
	return buf.String(), nil
}
