package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"text/template"
	"time"

	"go.temporal.io/sdk/activity"

	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/pluginloader"
)

// AgentExecutor renders a prompt template and delegates to an AI agent via the
// delegator service. The delegator endpoint is read from
// GOGENTS_DELEGATOR_URL (defaults to http://localhost:3141 — note that 3141
// is also the dashboard, so deployments will typically need to point this at
// a different host/port).
type AgentExecutor struct {
	DelegatorURL string
	HTTPClient   *http.Client
}

// Compile-time check that *AgentExecutor satisfies Executor. Catches
// signature drift if the interface changes.
var _ Executor = (*AgentExecutor)(nil)

type delegateRequest struct {
	Agent      string `json:"agent"`
	Prompt     string `json:"prompt"`
	WorkingDir string `json:"working_dir,omitempty"`
	Timeout    int    `json:"timeout_seconds,omitempty"`
}

type delegateResponse struct {
	TaskID string `json:"task_id"`
	Status string `json:"status"`
}

type taskResult struct {
	Status   string `json:"status"`
	Output   string `json:"output"`
	ExitCode int    `json:"exit_code"`
}

// Polling tunables. These are package vars rather than constants so the
// agent_executor tests can shrink them without time.Sleep'ing through tens of
// seconds of exponential backoff just to exercise the retry path. Production
// code never writes to these — the values are baked in at startup.
var (
	// agentPollInterval is the base interval between status polls. Real
	// schedule jitters this by ±20% so a fleet of workers doesn't synchronize.
	agentPollInterval = 5 * time.Second
	// agentMaxConsecutiveErrors caps how many polling failures we tolerate
	// before giving up — earlier code looped forever which made workflow
	// failures invisible.
	agentMaxConsecutiveErrors = 5
	// agentPollMaxBytes is the cap on the polling response body. Agent
	// outputs can be sizeable (test transcripts, code dumps); 16 MiB seems
	// generous without being unbounded.
	agentPollMaxBytes int64 = 16 << 20
	// agentBackoffBase is the first exponential-backoff sleep after a polling
	// failure. Doubles up to agentBackoffMax.
	agentBackoffBase = 1 * time.Second
	// agentBackoffMax caps the exponential backoff between retries so we
	// don't sit idle for minutes after a transient blip.
	agentBackoffMax = 16 * time.Second
)

// backoffFor returns the exponential-backoff duration for the n-th
// consecutive error (n starts at 1). Doubles every step up to agentBackoffMax.
func backoffFor(consecutiveErrs int) time.Duration {
	if consecutiveErrs <= 0 {
		return 0
	}
	d := agentBackoffBase
	for i := 1; i < consecutiveErrs; i++ {
		d *= 2
		if d >= agentBackoffMax {
			return agentBackoffMax
		}
	}
	if d > agentBackoffMax {
		d = agentBackoffMax
	}
	return d
}

// sleepWithCtx blocks for d unless ctx is cancelled first. Returns ctx.Err()
// if cancelled, nil if the timer fired normally. d <= 0 returns immediately.
func sleepWithCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// safeRecordHeartbeat calls activity.RecordHeartbeat but swallows the panic
// the SDK throws when called outside an activity context. The agent executor
// is unit-testable in isolation (no Temporal worker) and we don't want the
// heartbeat to be fatal in that mode — it's a liveness signal, not load-bearing.
func safeRecordHeartbeat(ctx context.Context, details ...interface{}) {
	defer func() {
		if r := recover(); r != nil {
			// Outside an activity context — swallow. Logged at debug so the
			// signal isn't lost when running under a real worker.
			log.Printf("agent executor: RecordHeartbeat skipped (not in activity context): %v", r)
		}
	}()
	activity.RecordHeartbeat(ctx, details...)
}

// pollHeartbeat is the seam pollResult uses to record liveness. Production
// code routes to safeRecordHeartbeat; tests overwrite this var to count calls
// without needing a real activity context. It is intentionally a package var
// rather than a struct field on AgentExecutor: the heartbeat is per-call
// behaviour, not per-instance configuration, and a free function keeps the
// public surface area minimal.
var pollHeartbeat = func(ctx context.Context, taskID string) {
	safeRecordHeartbeat(ctx, taskID)
}

func (e *AgentExecutor) Execute(ctx context.Context, node *pluginloader.PluginNode, input map[string]interface{}) (interface{}, error) {
	prompt, err := e.renderPrompt(node, input)
	if err != nil {
		return nil, fmt.Errorf("render prompt: %w", err)
	}

	agent := node.Executor.Agent
	if agent == "" {
		agent = "opencode" // default to free unlimited agent
	}

	baseURL := e.resolveDelegatorURL()

	client := e.HTTPClient
	if client == nil {
		client = getSharedClient()
	}

	reqBody, err := json.Marshal(delegateRequest{
		Agent:   agent,
		Prompt:  prompt,
		Timeout: 300,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal delegate request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/api/delegate", bytes.NewReader(reqBody))
	if err != nil {
		return nil, fmt.Errorf("build delegate request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("delegate request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, agentPollMaxBytes))
	if err != nil {
		return nil, fmt.Errorf("read delegate response: %w", err)
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("delegator returned %d: %s", resp.StatusCode, string(body))
	}

	var delegateResp delegateResponse
	if err := json.Unmarshal(body, &delegateResp); err != nil {
		return nil, fmt.Errorf("parse delegate response: %w", err)
	}
	if delegateResp.TaskID == "" {
		return nil, fmt.Errorf("delegator returned no task_id; body=%s", string(body))
	}

	return e.pollResult(ctx, client, baseURL, delegateResp.TaskID)
}

func (e *AgentExecutor) resolveDelegatorURL() string {
	if e.DelegatorURL != "" {
		return e.DelegatorURL
	}
	// Note: per project CLAUDE.md, port 3141 is the monitoring dashboard.
	// The actual delegator endpoint is expected to be configured via the
	// env var; we leave 3141 as the fallback only because that's where the
	// dev-time stub historically lived.
	if v := os.Getenv("GOGENTS_DELEGATOR_URL"); v != "" {
		return v
	}
	return "http://localhost:3141"
}

func (e *AgentExecutor) renderPrompt(node *pluginloader.PluginNode, input map[string]interface{}) (string, error) {
	if node.Prompt == "" {
		// Fallback: use description as prompt with input appended. JSON marshal
		// errors are surfaced rather than silently producing "Input: \n".
		inputJSON, err := json.MarshalIndent(input, "", "  ")
		if err != nil {
			return "", fmt.Errorf("marshal input for fallback prompt: %w", err)
		}
		return fmt.Sprintf("%s\n\nInput:\n%s", node.Description, string(inputJSON)), nil
	}

	tmpl, err := template.New("prompt").Option("missingkey=error").Parse(node.Prompt)
	if err != nil {
		return "", fmt.Errorf("parse template: %w", err)
	}

	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, input); err != nil {
		return "", fmt.Errorf("execute template: %w", err)
	}

	return buf.String(), nil
}

// jitteredPollDelay returns the base poll interval plus ±20% noise so workers
// don't synchronise their polling traffic.
func jitteredPollDelay() time.Duration {
	jitter := time.Duration((rand.Float64()*2 - 1) * float64(agentPollInterval) * 0.2)
	return agentPollInterval + jitter
}

func (e *AgentExecutor) pollResult(ctx context.Context, client *http.Client, baseURL, taskID string) (interface{}, error) {
	var consecutiveErrs int
	var lastErr error

	timer := time.NewTimer(jitteredPollDelay())
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			// Surface whatever the last polling error was so a context
			// cancellation doesn't hide a genuine failure mode (e.g.
			// repeated 5xx that finally raced the deadline).
			if lastErr != nil {
				return nil, fmt.Errorf("%w (last poll error: %v)", ctx.Err(), lastErr)
			}
			return nil, ctx.Err()
		case <-timer.C:
		}
		// reset for next iteration regardless of outcome
		timer.Reset(jitteredPollDelay())

		// Heartbeat at the TOP of every poll cycle, regardless of whether the
		// inner HTTP call succeeds. A flapping delegator that returns 5xx for
		// minutes would otherwise starve the activity heartbeat and cause
		// Temporal to time the activity out as if it were stuck — even though
		// we're actively polling. We pay the cost of one heartbeat per failed
		// attempt to keep the liveness signal honest.
		pollHeartbeat(ctx, taskID)

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/api/tasks/%s", baseURL, taskID), nil)
		if err != nil {
			// Building a request shouldn't fail unless ctx already cancelled —
			// in which case the next loop iteration will catch it.
			return nil, fmt.Errorf("build poll request: %w", err)
		}

		resp, err := client.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("poll request: %w", err)
			consecutiveErrs++
			if consecutiveErrs >= agentMaxConsecutiveErrors {
				return nil, fmt.Errorf("giving up polling task %s after %d consecutive errors: %w", taskID, consecutiveErrs, lastErr)
			}
			// Exponential backoff between retries so a flaky delegator
			// doesn't burn through the consecutive-error budget in 5 ticks.
			if berr := sleepWithCtx(ctx, backoffFor(consecutiveErrs)); berr != nil {
				if lastErr != nil {
					return nil, fmt.Errorf("%w (last poll error: %v)", berr, lastErr)
				}
				return nil, berr
			}
			continue
		}

		// 4xx is fatal: a bad task id won't fix itself. 5xx is treated as a
		// transient error and counts toward the consecutive cap.
		if resp.StatusCode >= 400 && resp.StatusCode < 500 {
			body, readErr := io.ReadAll(io.LimitReader(resp.Body, agentPollMaxBytes))
			resp.Body.Close()
			if readErr != nil {
				// We're returning anyway, but log so the operator can tell
				// whether the empty body is "server returned nothing" or
				// "we failed to read it".
				log.Printf("poll task %s: read 4xx body failed: %v", taskID, readErr)
			}
			return nil, fmt.Errorf("poll task %s: HTTP %d: %s", taskID, resp.StatusCode, string(body))
		}
		if resp.StatusCode >= 500 {
			body, readErr := io.ReadAll(io.LimitReader(resp.Body, agentPollMaxBytes))
			resp.Body.Close()
			if readErr != nil {
				log.Printf("poll task %s: read 5xx body failed: %v", taskID, readErr)
			}
			lastErr = fmt.Errorf("poll task %s: HTTP %d: %s", taskID, resp.StatusCode, string(body))
			consecutiveErrs++
			if consecutiveErrs >= agentMaxConsecutiveErrors {
				return nil, fmt.Errorf("giving up polling task %s after %d consecutive 5xx: %w", taskID, consecutiveErrs, lastErr)
			}
			if berr := sleepWithCtx(ctx, backoffFor(consecutiveErrs)); berr != nil {
				return nil, fmt.Errorf("%w (last poll error: %v)", berr, lastErr)
			}
			continue
		}

		// Read one extra byte beyond the cap so we can detect truncation
		// rather than silently lying to the workflow.
		body, err := io.ReadAll(io.LimitReader(resp.Body, agentPollMaxBytes+1))
		resp.Body.Close()
		if err != nil {
			lastErr = fmt.Errorf("read poll response: %w", err)
			consecutiveErrs++
			if consecutiveErrs >= agentMaxConsecutiveErrors {
				return nil, fmt.Errorf("giving up polling task %s after %d consecutive errors: %w", taskID, consecutiveErrs, lastErr)
			}
			if berr := sleepWithCtx(ctx, backoffFor(consecutiveErrs)); berr != nil {
				return nil, fmt.Errorf("%w (last poll error: %v)", berr, lastErr)
			}
			continue
		}
		if int64(len(body)) > agentPollMaxBytes {
			return nil, fmt.Errorf("poll response for task %s exceeds %d bytes", taskID, agentPollMaxBytes)
		}

		var result taskResult
		if err := json.Unmarshal(body, &result); err != nil {
			lastErr = fmt.Errorf("parse poll response: %w", err)
			consecutiveErrs++
			if consecutiveErrs >= agentMaxConsecutiveErrors {
				return nil, fmt.Errorf("giving up polling task %s after %d unmarshal errors: %w", taskID, consecutiveErrs, lastErr)
			}
			if berr := sleepWithCtx(ctx, backoffFor(consecutiveErrs)); berr != nil {
				return nil, fmt.Errorf("%w (last poll error: %v)", berr, lastErr)
			}
			continue
		}

		// Success path: reset BOTH the consecutive-error counter and the
		// last-error reference. Without resetting lastErr, a transient blip
		// early in the run would still wrap a much-later ctx-cancel error
		// with stale failure detail, misleading operators about the cause.
		consecutiveErrs = 0
		lastErr = nil

		// Heartbeat already fired at the top of the loop; no need to
		// repeat it here.

		switch result.Status {
		case "completed":
			return map[string]interface{}{
				"output":    result.Output,
				"exit_code": result.ExitCode,
				"task_id":   taskID,
			}, nil
		case "failed", "timed_out", "cancelled":
			return nil, fmt.Errorf("agent task %s: %s", result.Status, result.Output)
		}
		// still running, keep polling
	}
}
