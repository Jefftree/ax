// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package fastagent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	defaultCoordTimeout   = 6 * time.Minute
	maxCoordRespBytes     = 4 << 20
	coordTextOnlyNudge    = "You returned plain text without calling a tool. Use ax_spawn_worker, ax_wait_workers, ax_verify_patch, or ax_finish_swarm to drive the swarm and complete the task."
	CoordinatorPromptBase = `You are an autonomous AX swarm coordinator operating inside an isolated sandbox.
Use the ax_* coordinator tools (ax_spawn_worker, ax_wait_workers, ax_get_diff, ax_verify_patch, ax_publish_readonly, ax_cancel_worker, ax_finish_swarm) to decompose, spawn workers, inspect diffs, verify candidates, and finish the swarm within budget.
Always verify your candidate with ax_verify_patch and conclude by calling ax_finish_swarm followed by done.`
)

type coordClient struct {
	baseURL    string
	token      string
	timeout    time.Duration
	httpClient *http.Client
}

func newCoordClient(baseURL, token string, timeout time.Duration, hc *http.Client) *coordClient {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	tok := strings.TrimSpace(token)
	if base == "" || tok == "" {
		return nil
	}
	if timeout <= 0 {
		timeout = defaultCoordTimeout
	}
	if hc == nil {
		hc = &http.Client{}
	}
	return &coordClient{
		baseURL:    base,
		token:      tok,
		timeout:    timeout,
		httpClient: hc,
	}
}

func (c *coordClient) call(ctx context.Context, action string, rawArgs json.RawMessage) (map[string]any, error) {
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	payload := rawArgs
	if len(bytes.TrimSpace(payload)) == 0 {
		payload = []byte("{}")
	}
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, c.baseURL+"/"+action, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxCoordRespBytes))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		var apiErr struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(raw, &apiErr) == nil && apiErr.Error != "" {
			return nil, fmt.Errorf("coord http %d: %s", resp.StatusCode, apiErr.Error)
		}
		return nil, fmt.Errorf("coord http %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out map[string]any
	if len(bytes.TrimSpace(raw)) == 0 {
		return map[string]any{"ok": true}, nil
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return map[string]any{"raw": string(raw)}, nil
	}
	return out, nil
}

func coordinatorToolDeclarations() []FunctionDeclaration {
	return []FunctionDeclaration{
		{
			Name:        "ax_spawn_worker",
			Description: "Spawn an isolated sandboxed worker asynchronously (enforcing max_workers, concurrency, USD, and wall-clock caps) and immediately return {worker_id, status: \"running\"}.",
			Parameters: map[string]any{
				"type": "OBJECT",
				"properties": map[string]any{
					"worker_id":      map[string]any{"type": "STRING", "description": "Optional unique worker ID."},
					"role":           map[string]any{"type": "STRING", "description": "Optional worker role (builder, test-writer, auditor, integrator)."},
					"prompt":         map[string]any{"type": "STRING", "description": "Instructions for the worker."},
					"agent":          map[string]any{"type": "STRING", "description": "Optional agent harness override (fast, agy, claude, codex)."},
					"model":          map[string]any{"type": "STRING", "description": "Optional model override."},
					"thinking_level": map[string]any{"type": "STRING", "description": "Optional thinking level (MINIMAL, LOW, MEDIUM, HIGH)."},
					"base_patch":     map[string]any{"type": "STRING", "description": "Optional unified git diff applied onto the baseline before running."},
					"max_turns":      map[string]any{"type": "INTEGER", "description": "Optional max turns for the worker."},
					"timeout_s":      map[string]any{"type": "INTEGER", "description": "Optional per-worker timeout in seconds."},
				},
				"required": []string{"prompt"},
			},
		},
		{
			Name:        "ax_wait_workers",
			Description: "Block server-side until ANY (default) or ALL (wait_all=true) specified/active workers complete or timeout_s elapses (default 60, max 300).",
			Parameters: map[string]any{
				"type": "OBJECT",
				"properties": map[string]any{
					"worker_ids": map[string]any{
						"type":        "ARRAY",
						"items":       map[string]any{"type": "STRING"},
						"description": "Optional subset of worker IDs to wait on.",
					},
					"wait_all":  map[string]any{"type": "BOOLEAN", "description": "Wait for all target workers to finish (default false)."},
					"timeout_s": map[string]any{"type": "INTEGER", "description": "Max seconds to wait (default 60, max 300)."},
				},
			},
		},
		{
			Name:        "ax_get_diff",
			Description: "Return a worker's clean unified git diff (already stripped of tampered swarm_contract*_test.go or published read-only files).",
			Parameters: map[string]any{
				"type": "OBJECT",
				"properties": map[string]any{
					"worker_id": map[string]any{"type": "STRING", "description": "Worker ID to inspect."},
					"max_bytes": map[string]any{"type": "INTEGER", "description": "Optional max diff bytes to return."},
				},
				"required": []string{"worker_id"},
			},
		},
		{
			Name:        "ax_verify_patch",
			Description: "Run verification (default go test -race -v -timeout 20s ./...) on base workspace + candidate worker/patch + optional read-only extra_files inside AX's warm verifier sandbox pool.",
			Parameters: map[string]any{
				"type": "OBJECT",
				"properties": map[string]any{
					"worker_id":   map[string]any{"type": "STRING", "description": "Optional worker ID whose diff to verify."},
					"patch":       map[string]any{"type": "STRING", "description": "Optional explicit unified git diff."},
					"extra_files": map[string]any{"type": "OBJECT", "description": "Optional map of relative path -> file content written read-only (0444) into the isolated verify worktree."},
					"cmd":         map[string]any{"type": "STRING", "description": "Optional shell verification command."},
					"timeout_s":   map[string]any{"type": "INTEGER", "description": "Optional timeout in seconds (default 45, max 180)."},
				},
			},
		},
		{
			Name:        "ax_publish_readonly",
			Description: "Publish an immutable read-only (0444) file onto the swarm board (e.g. swarm_contract_spec_test.go) so running workers receive it mid-turn.",
			Parameters: map[string]any{
				"type": "OBJECT",
				"properties": map[string]any{
					"filename": map[string]any{"type": "STRING", "description": "Safe root-level filename."},
					"content":  map[string]any{"type": "STRING", "description": "Immutable file content."},
				},
				"required": []string{"filename", "content"},
			},
		},
		{
			Name:        "ax_cancel_worker",
			Description: "Immediately cancel a running worker and tear down its sandbox session.",
			Parameters: map[string]any{
				"type": "OBJECT",
				"properties": map[string]any{
					"worker_id": map[string]any{"type": "STRING", "description": "Worker ID to cancel."},
				},
				"required": []string{"worker_id"},
			},
		},
		{
			Name:        "ax_finish_swarm",
			Description: "Select the final winning worker_id or patch (stripping non-starter *_test.go files), persist it as the canonical result, cancel remaining sibling workers, and finish the swarm.",
			Parameters: map[string]any{
				"type": "OBJECT",
				"properties": map[string]any{
					"worker_id": map[string]any{"type": "STRING", "description": "Optional winning worker ID."},
					"patch":     map[string]any{"type": "STRING", "description": "Optional explicit final unified git diff."},
					"summary":   map[string]any{"type": "STRING", "description": "Concise summary of the winning solution."},
				},
			},
		},
	}
}

func coordActionForTool(name string) (string, bool) {
	switch name {
	case "ax_spawn_worker":
		return "spawn_worker", true
	case "ax_wait_workers":
		return "wait_workers", true
	case "ax_get_diff":
		return "get_diff", true
	case "ax_verify_patch":
		return "verify_patch", true
	case "ax_publish_readonly":
		return "publish_readonly", true
	case "ax_cancel_worker":
		return "cancel_worker", true
	case "ax_finish_swarm":
		return "finish_swarm", true
	default:
		return "", false
	}
}

func (t *toolbox) execCoordTool(ctx context.Context, name, action string, raw json.RawMessage) toolOutcome {
	if t.coord == nil {
		return toolOutcome{name: name, response: map[string]any{"error": "coordinator API not configured"}}
	}
	resp, err := t.coord.call(ctx, action, raw)
	if err != nil {
		return toolOutcome{name: name, response: map[string]any{"ok": false, "error": err.Error()}}
	}
	return toolOutcome{name: name, response: resp}
}
