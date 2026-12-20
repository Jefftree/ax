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

package mcp

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/google/ax/internal/swarm/board"
)

// AuthRole represents the authorization tier granted to a bearer token on a
// per-swarm HTTP/MCP endpoint.
type AuthRole int

const (
	// RoleNone indicates missing or invalid credentials.
	RoleNone AuthRole = iota
	// RoleWorker grants access only to board read/post/claim/release endpoints
	// and board MCP tools.
	RoleWorker
	// RoleCoordinator grants access to all board tools plus the 7 coordinator
	// orchestration primitives.
	RoleCoordinator
)

const (
	// rpcErrPermissionDenied is the JSON-RPC 2.0 application error code returned
	// when a worker-scoped token attempts to invoke a coordinator-only MCP tool.
	rpcErrPermissionDenied = -32003

	maxCoordBodyBytes = 8 << 20
)

var (
	// ErrCoordInvalidArgument indicates malformed or missing coordinator request fields.
	ErrCoordInvalidArgument = errors.New("invalid argument")
	// ErrCoordNotFound indicates a referenced worker or resource does not exist.
	ErrCoordNotFound = errors.New("not found")
	// ErrCoordConflict indicates a duplicate worker_id or already-finished swarm.
	ErrCoordConflict = errors.New("conflict")
	// ErrCoordResourceExhausted indicates worker concurrency, total spawn, token,
	// USD, or wall-clock budget caps were reached.
	ErrCoordResourceExhausted = errors.New("resource exhausted")
)

// SpawnWorkerRequest is the payload for ax_spawn_worker.
type SpawnWorkerRequest struct {
	WorkerID      string `json:"worker_id,omitempty"`
	Role          string `json:"role,omitempty"`
	Prompt        string `json:"prompt"`
	Agent         string `json:"agent,omitempty"`
	Model         string `json:"model,omitempty"`
	ThinkingLevel string `json:"thinking_level,omitempty"`
	BasePatch     string `json:"base_patch,omitempty"`
	MaxTurns      int    `json:"max_turns,omitempty"`
	TimeoutS      int    `json:"timeout_s,omitempty"`
}

// SpawnWorkerResponse is returned immediately when a worker is scheduled.
type SpawnWorkerResponse struct {
	WorkerID string `json:"worker_id"`
	Status   string `json:"status"`
}

// WaitWorkersRequest is the payload for ax_wait_workers.
type WaitWorkersRequest struct {
	WorkerIDs []string `json:"worker_ids,omitempty"`
	WaitAll   bool     `json:"wait_all,omitempty"`
	TimeoutS  int      `json:"timeout_s,omitempty"`
}

// WorkerStatus summarizes a spawned worker's current or terminal state.
type WorkerStatus struct {
	WorkerID  string  `json:"worker_id"`
	Role      string  `json:"role,omitempty"`
	Agent     string  `json:"agent,omitempty"`
	Model     string  `json:"model,omitempty"`
	State     string  `json:"state"`
	DurationS float64 `json:"duration_s"`
	Tokens    int64   `json:"tokens"`
	CostUSD   float64 `json:"cost_usd"`
	DiffBytes int     `json:"diff_bytes"`
	Summary   string  `json:"summary,omitempty"`
	Error     string  `json:"error,omitempty"`
}

// WaitWorkersResponse is returned by ax_wait_workers.
type WaitWorkersResponse struct {
	Workers        []WorkerStatus `json:"workers"`
	ActiveCount    int            `json:"active_count"`
	CompletedCount int            `json:"completed_count"`
	TimedOut       bool           `json:"timed_out,omitempty"`
}

// GetDiffRequest is the payload for ax_get_diff.
type GetDiffRequest struct {
	WorkerID string `json:"worker_id"`
	MaxBytes int    `json:"max_bytes,omitempty"`
}

// GetDiffResponse is returned by ax_get_diff.
type GetDiffResponse struct {
	WorkerID      string   `json:"worker_id"`
	Diff          string   `json:"diff"`
	Bytes         int      `json:"bytes"`
	TotalBytes    int      `json:"total_bytes"`
	Truncated     bool     `json:"truncated,omitempty"`
	StrippedFiles []string `json:"stripped_files,omitempty"`
}

// VerifyPatchRequest is the payload for ax_verify_patch.
type VerifyPatchRequest struct {
	WorkerID   string            `json:"worker_id,omitempty"`
	Patch      string            `json:"patch,omitempty"`
	ExtraFiles map[string]string `json:"extra_files,omitempty"`
	Cmd        string            `json:"cmd,omitempty"`
	TimeoutS   int               `json:"timeout_s,omitempty"`
}

// VerifyPatchResponse is returned by ax_verify_patch.
type VerifyPatchResponse struct {
	Passed    bool    `json:"passed"`
	Compiles  bool    `json:"compiles"`
	PassCount int     `json:"pass_count"`
	FailCount int     `json:"fail_count"`
	HasRace   bool    `json:"has_race"`
	TimedOut  bool    `json:"timed_out"`
	DurationS float64 `json:"duration_s"`
	Output    string  `json:"output"`
	Error     string  `json:"error,omitempty"`
}

// PublishReadonlyRequest is the payload for ax_publish_readonly.
type PublishReadonlyRequest struct {
	Filename string `json:"filename"`
	Content  string `json:"content"`
}

// PublishReadonlyResponse is returned by ax_publish_readonly.
type PublishReadonlyResponse struct {
	Published bool   `json:"published"`
	Filename  string `json:"filename"`
	Seq       int64  `json:"seq"`
	SHA256    string `json:"sha256"`
}

// CancelWorkerRequest is the payload for ax_cancel_worker.
type CancelWorkerRequest struct {
	WorkerID string `json:"worker_id"`
}

// CancelWorkerResponse is returned by ax_cancel_worker.
type CancelWorkerResponse struct {
	WorkerID  string `json:"worker_id"`
	Cancelled bool   `json:"cancelled"`
	State     string `json:"state,omitempty"`
}

// FinishSwarmRequest is the payload for ax_finish_swarm.
type FinishSwarmRequest struct {
	WorkerID string `json:"worker_id,omitempty"`
	Patch    string `json:"patch,omitempty"`
	Summary  string `json:"summary,omitempty"`
}

// FinishSwarmResponse is returned by ax_finish_swarm.
type FinishSwarmResponse struct {
	Finished         bool     `json:"finished"`
	WorkerID         string   `json:"worker_id,omitempty"`
	DiffBytes        int      `json:"diff_bytes"`
	StrippedFiles    []string `json:"stripped_files,omitempty"`
	CancelledWorkers int      `json:"cancelled_workers,omitempty"`
}

// CoordinatorController implements the 7 model-agnostic AX swarm orchestration
// primitives exposed over MCP (:8090/swarms/{id}/mcp) and REST
// (:8090/v1/swarms/{id}/coord/<action>) to coordinator-authenticated callers.
type CoordinatorController interface {
	SpawnWorker(ctx context.Context, req SpawnWorkerRequest) (SpawnWorkerResponse, error)
	WaitWorkers(ctx context.Context, req WaitWorkersRequest) (WaitWorkersResponse, error)
	GetDiff(ctx context.Context, req GetDiffRequest) (GetDiffResponse, error)
	VerifyPatch(ctx context.Context, req VerifyPatchRequest) (VerifyPatchResponse, error)
	PublishReadonly(ctx context.Context, req PublishReadonlyRequest) (PublishReadonlyResponse, error)
	CancelWorker(ctx context.Context, req CancelWorkerRequest) (CancelWorkerResponse, error)
	FinishSwarm(ctx context.Context, req FinishSwarmRequest) (FinishSwarmResponse, error)
}

// BoardMCPTools returns the 4 board coordination MCP tool definitions available
// to both worker and coordinator tokens on /mcp.
func BoardMCPTools() []Tool {
	return []Tool{
		{
			Name:        "board_read",
			Description: "Read coordination board entries with seq > since_seq.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"since_seq": map[string]any{"type": "integer", "description": "Return entries with seq > since_seq."},
					"kind":      map[string]any{"type": "string", "enum": []string{"finding", "message", "artifact"}},
					"to":        map[string]any{"type": "string", "description": "Optional recipient filter."},
					"from":      map[string]any{"type": "string", "description": "Optional sender filter."},
					"limit":     map[string]any{"type": "integer", "description": "Optional max entries to return."},
				},
			},
		},
		{
			Name:        "board_post",
			Description: "Post a finding, message, or artifact entry to the shared swarm board.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"kind": map[string]any{"type": "string", "enum": []string{"finding", "message", "artifact"}},
					"from": map[string]any{"type": "string", "description": "Optional sender ID."},
					"to":   map[string]any{"type": "string", "description": "Optional recipient (@worker or @all)."},
					"body": map[string]any{"type": "string", "description": "Entry body text."},
				},
				"required": []string{"kind", "body"},
			},
		},
		{
			Name:        "board_claim",
			Description: "Acquire advisory file-scope leases on one or more repository paths.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"worker":      map[string]any{"type": "string", "description": "Optional claiming worker ID."},
					"paths":       map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"ttl_seconds": map[string]any{"type": "integer", "description": "Optional lease TTL in seconds."},
				},
				"required": []string{"paths"},
			},
		},
		{
			Name:        "board_release",
			Description: "Release advisory file-scope leases (omit paths to release all leases held by worker).",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"worker": map[string]any{"type": "string", "description": "Optional worker ID."},
					"paths":  map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				},
			},
		},
	}
}

// CoordinatorMCPTools returns the 7 model-agnostic coordinator MCP tool
// definitions exposed only to callers authenticated with CoordinatorToken.
func CoordinatorMCPTools() []Tool {
	return []Tool{
		{
			Name:        "ax_spawn_worker",
			Description: "Spawn an isolated sandboxed worker asynchronously (enforcing max_workers, concurrency, USD, and wall-clock budgets) and immediately return {worker_id, status: \"running\"}.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"worker_id":      map[string]any{"type": "string", "description": "Optional unique worker identifier (auto-generated if omitted)."},
					"role":           map[string]any{"type": "string", "description": "Optional role label (builder, test-writer, auditor, integrator; default builder)."},
					"prompt":         map[string]any{"type": "string", "description": "Full instructions for the worker."},
					"agent":          map[string]any{"type": "string", "description": "Optional agent harness override (fast, agy, claude, codex)."},
					"model":          map[string]any{"type": "string", "description": "Optional model override."},
					"thinking_level": map[string]any{"type": "string", "description": "Optional thinking level (MINIMAL, LOW, MEDIUM, HIGH)."},
					"base_patch":     map[string]any{"type": "string", "description": "Optional unified git diff applied onto the baseline workspace before the worker starts."},
					"max_turns":      map[string]any{"type": "integer", "description": "Optional max LLM turns for this worker."},
					"timeout_s":      map[string]any{"type": "integer", "description": "Optional per-worker timeout in seconds."},
				},
				"required": []string{"prompt"},
			},
		},
		{
			Name:        "ax_wait_workers",
			Description: "Block server-side until ANY (default) or ALL (wait_all=true) specified/active workers complete or timeout_s elapses (default 60, max 300), returning per-worker status, tokens, cost, diff size, and summary.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"worker_ids": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Optional subset of worker IDs to wait on (omit for all active workers)."},
					"wait_all":   map[string]any{"type": "boolean", "description": "Wait for all target workers to finish (default false: wake on first completion)."},
					"timeout_s":  map[string]any{"type": "integer", "description": "Max seconds to wait (default 60, max 300)."},
				},
			},
		},
		{
			Name:        "ax_get_diff",
			Description: "Retrieve a worker's clean unified git diff (stripped of any tampered swarm_contract*_test.go or published read-only files).",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"worker_id": map[string]any{"type": "string", "description": "Worker ID to inspect."},
					"max_bytes": map[string]any{"type": "integer", "description": "Optional max diff bytes to return (default 65536)."},
				},
				"required": []string{"worker_id"},
			},
		},
		{
			Name:        "ax_verify_patch",
			Description: "Run verification (default: go test -race -v -timeout 20s ./...) on the base workspace plus a worker's diff or explicit patch plus optional read-only extra_files (e.g. hidden stress tests) inside AX's warm verifier sandbox pool.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"worker_id":   map[string]any{"type": "string", "description": "Optional worker ID whose diff should be verified."},
					"patch":       map[string]any{"type": "string", "description": "Optional explicit unified git diff (overrides worker_id when set)."},
					"extra_files": map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}, "description": "Optional map of relative path -> file content written read-only (0444) into the isolated verify worktree."},
					"cmd":         map[string]any{"type": "string", "description": "Optional shell verification command (default: go test -race -v -timeout 20s ./...)."},
					"timeout_s":   map[string]any{"type": "integer", "description": "Optional verification timeout in seconds (default 45, max 180)."},
				},
			},
		},
		{
			Name:        "ax_publish_readonly",
			Description: "Publish an immutable read-only (0444) file onto the swarm board (e.g. swarm_contract_spec_test.go) so running workers receive it mid-turn without being able to modify it.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"filename": map[string]any{"type": "string", "description": "Root-level filename (use swarm_contract_<name>_test.go for auto-injection into running workers)."},
					"content":  map[string]any{"type": "string", "description": "Immutable file content."},
				},
				"required": []string{"filename", "content"},
			},
		},
		{
			Name:        "ax_cancel_worker",
			Description: "Immediately cancel a running worker and tear down its sandbox session.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"worker_id": map[string]any{"type": "string", "description": "Worker ID to cancel."},
				},
				"required": []string{"worker_id"},
			},
		},
		{
			Name:        "ax_finish_swarm",
			Description: "Select the final winning worker or patch (automatically stripping non-starter *_test.go files), persist it as the swarm's canonical result, cancel remaining sibling workers, and complete the swarm.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"worker_id": map[string]any{"type": "string", "description": "Optional winning worker ID."},
					"patch":     map[string]any{"type": "string", "description": "Optional explicit final unified git diff (overrides worker_id when set)."},
					"summary":   map[string]any{"type": "string", "description": "Concise summary of the winning solution."},
				},
			},
		},
	}
}

func isCoordinatorTool(name string) bool {
	switch name {
	case "ax_spawn_worker",
		"ax_wait_workers",
		"ax_get_diff",
		"ax_verify_patch",
		"ax_publish_readonly",
		"ax_cancel_worker",
		"ax_finish_swarm":
		return true
	default:
		return false
	}
}

// SetCoordinator configures a distinct coordinator bearer token and attaches
// ctrl for coordinator-only REST and MCP tools. The coordinator token must be
// non-empty and distinct from the worker token.
func (s *HTTPServer) SetCoordinator(coordToken string, ctrl CoordinatorController) error {
	tok := strings.TrimSpace(coordToken)
	if tok == "" {
		return errors.New("coordinator token is required")
	}
	if ctrl == nil {
		return errors.New("coordinator controller is required")
	}
	hash := sha256.Sum256([]byte(tok))
	if s.hasToken && subtle.ConstantTimeCompare(hash[:], s.tokenHash[:]) == 1 {
		return errors.New("coordinator token must be distinct from worker token")
	}
	s.coordMu.Lock()
	s.coordTokenHash = hash
	s.hasCoordToken = true
	s.coord = ctrl
	s.coordMu.Unlock()
	return nil
}

// ClearCoordinator revokes the coordinator token and detaches the controller.
func (s *HTTPServer) ClearCoordinator() {
	s.coordMu.Lock()
	s.coordTokenHash = [32]byte{}
	s.hasCoordToken = false
	s.coord = nil
	s.coordMu.Unlock()
}

func (s *HTTPServer) getCoordinator() CoordinatorController {
	s.coordMu.RLock()
	ctrl := s.coord
	s.coordMu.RUnlock()
	return ctrl
}

// authenticate checks a bearer token in constant time and returns its role.
func (s *HTTPServer) authenticate(tok string) AuthRole {
	if tok == "" {
		return RoleNone
	}
	gotHash := sha256.Sum256([]byte(tok))

	s.coordMu.RLock()
	hasCoord := s.hasCoordToken
	coordHash := s.coordTokenHash
	s.coordMu.RUnlock()

	if hasCoord && subtle.ConstantTimeCompare(gotHash[:], coordHash[:]) == 1 {
		return RoleCoordinator
	}
	if s.hasToken && subtle.ConstantTimeCompare(gotHash[:], s.tokenHash[:]) == 1 {
		return RoleWorker
	}
	return RoleNone
}

func (s *HTTPServer) authCoordinator(next func(http.ResponseWriter, *http.Request, CoordinatorController)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		role := s.authenticate(bearerFromRequest(r))
		if role == RoleNone {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		if role != RoleCoordinator {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden: coordinator token required"})
			return
		}
		ctrl := s.getCoordinator()
		if ctrl == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "coordinator controller not configured"})
			return
		}
		next(w, r, ctrl)
	}
}

func (s *HTTPServer) registerCoordinatorRoutes() {
	// MCP Streamable HTTP JSON-RPC endpoint (role-gated for workers & coordinators).
	s.mux.HandleFunc("POST /mcp", s.handleMCP)
	s.mux.HandleFunc("POST /v1/mcp", s.handleMCP)
	s.mux.HandleFunc("GET /mcp", s.handleMCPUnsupportedMethod)
	s.mux.HandleFunc("GET /v1/mcp", s.handleMCPUnsupportedMethod)
	s.mux.HandleFunc("DELETE /mcp", s.handleMCPDelete)
	s.mux.HandleFunc("DELETE /v1/mcp", s.handleMCPDelete)

	// Coordinator REST JSON endpoints (strictly coordinator-token gated).
	registerCoord := func(action string, fn func(http.ResponseWriter, *http.Request, CoordinatorController)) {
		h := s.authCoordinator(fn)
		s.mux.HandleFunc("POST /coord/"+action, h)
		s.mux.HandleFunc("POST /coord/ax_"+action, h)
		s.mux.HandleFunc("POST /v1/coord/"+action, h)
		s.mux.HandleFunc("POST /v1/coord/ax_"+action, h)
	}
	registerCoord("spawn_worker", s.handleCoordSpawnWorker)
	registerCoord("wait_workers", s.handleCoordWaitWorkers)
	registerCoord("get_diff", s.handleCoordGetDiff)
	registerCoord("verify_patch", s.handleCoordVerifyPatch)
	registerCoord("publish_readonly", s.handleCoordPublishReadonly)
	registerCoord("cancel_worker", s.handleCoordCancelWorker)
	registerCoord("finish_swarm", s.handleCoordFinishSwarm)
}

func (s *HTTPServer) handleMCPUnsupportedMethod(w http.ResponseWriter, r *http.Request) {
	if s.authenticate(bearerFromRequest(r)) == RoleNone {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	w.Header().Set("Allow", "POST, DELETE")
	writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed; use POST for MCP JSON-RPC"})
}

func (s *HTTPServer) handleMCPDelete(w http.ResponseWriter, r *http.Request) {
	if s.authenticate(bearerFromRequest(r)) == RoleNone {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *HTTPServer) handleMCP(w http.ResponseWriter, r *http.Request) {
	role := s.authenticate(bearerFromRequest(r))
	if role == RoleNone {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}

	var req RPCRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, maxCoordBodyBytes)).Decode(&req); err != nil {
		writeJSON(w, http.StatusOK, RPCResponse{
			JSONRPC: "2.0",
			Error:   &RPCError{Code: -32700, Message: "parse error"},
		})
		return
	}

	switch req.Method {
	case "initialize":
		writeJSON(w, http.StatusOK, RPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": negotiateMCPProtocolVersion(req.Params),
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "ax-swarm", "version": "0.1.0"},
			},
		})
	case "notifications/initialized", "notifications/cancelled":
		w.WriteHeader(http.StatusAccepted)
	case "ping":
		writeJSON(w, http.StatusOK, RPCResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}})
	case "tools/list":
		tools := BoardMCPTools()
		if role == RoleCoordinator && s.getCoordinator() != nil {
			tools = append(tools, CoordinatorMCPTools()...)
		}
		writeJSON(w, http.StatusOK, RPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"tools": tools},
		})
	case "tools/call":
		var params ToolCallParams
		if err := json.Unmarshal(req.Params, &params); err != nil {
			writeJSON(w, http.StatusOK, RPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &RPCError{Code: -32602, Message: "invalid params: " + err.Error()},
			})
			return
		}
		if isCoordinatorTool(params.Name) && role != RoleCoordinator {
			writeJSON(w, http.StatusForbidden, RPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error: &RPCError{
					Code:    rpcErrPermissionDenied,
					Message: fmt.Sprintf("permission denied: coordinator token required for %s", params.Name),
				},
			})
			return
		}
		res := s.callMCPTool(r.Context(), role, params)
		writeJSON(w, http.StatusOK, RPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  res,
		})
	default:
		if isJSONRPCNotificationID(req.ID) || strings.HasPrefix(req.Method, "notifications/") {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		writeJSON(w, http.StatusOK, RPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &RPCError{Code: -32601, Message: "method not found: " + req.Method},
		})
	}
}

func negotiateMCPProtocolVersion(raw json.RawMessage) string {
	var p struct {
		ProtocolVersion string `json:"protocolVersion"`
	}
	if len(raw) > 0 && json.Unmarshal(raw, &p) == nil {
		switch v := strings.TrimSpace(p.ProtocolVersion); v {
		case "2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25":
			return v
		}
	}
	return "2024-11-05"
}

func isJSONRPCNotificationID(id json.RawMessage) bool {
	trimmed := strings.TrimSpace(string(id))
	return trimmed == "" || trimmed == "null"
}

func (s *HTTPServer) callMCPTool(ctx context.Context, role AuthRole, params ToolCallParams) ToolCallResult {
	defaultActor := "worker"
	if role == RoleCoordinator {
		defaultActor = "coordinator"
	}

	var (
		out any
		err error
	)
	switch params.Name {
	case "board_read", "swarm_read":
		var args struct {
			SinceSeq int64      `json:"since_seq"`
			Kind     board.Kind `json:"kind"`
			To       string     `json:"to"`
			From     string     `json:"from"`
			Limit    int        `json:"limit"`
		}
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			entries, rerr := s.board.Read(ctx, args.SinceSeq, board.Filter{
				Kind:  args.Kind,
				To:    args.To,
				From:  args.From,
				Limit: args.Limit,
			})
			if rerr != nil {
				err = rerr
			} else {
				if entries == nil {
					entries = []board.Entry{}
				}
				out = entries
			}
		}
	case "board_post", "swarm_post":
		var args PostRequest
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			if strings.TrimSpace(args.From) == "" {
				args.From = defaultActor
			}
			var meta map[string]string
			if len(args.Metadata) > 0 {
				meta = make(map[string]string, len(args.Metadata))
				for k, v := range args.Metadata {
					if role != RoleCoordinator && (strings.EqualFold(k, "readonly") || strings.EqualFold(k, "oracle_file")) {
						continue
					}
					meta[k] = v
				}
			}
			out, err = s.board.Post(ctx, board.Entry{
				Kind:     args.Kind,
				From:     args.From,
				To:       args.To,
				Body:     args.Body,
				Metadata: meta,
			})
		}
	case "board_claim", "swarm_claim":
		var args ClaimRequest
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			if strings.TrimSpace(args.Worker) == "" {
				args.Worker = defaultActor
			}
			ttl := defaultClaimTTL
			if args.TTLSeconds > 0 {
				ttl = time.Duration(args.TTLSeconds) * time.Second
			}
			out, err = s.board.Claim(ctx, args.Worker, args.Paths, ttl)
		}
	case "board_release", "swarm_release":
		var args ReleaseRequest
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			if strings.TrimSpace(args.Worker) == "" {
				args.Worker = defaultActor
			}
			if err = s.board.Release(ctx, args.Worker, args.Paths); err == nil {
				out = map[string]bool{"ok": true}
			}
		}
	case "ax_spawn_worker":
		ctrl := s.getCoordinator()
		if ctrl == nil {
			err = errors.New("coordinator controller not configured")
			break
		}
		var args SpawnWorkerRequest
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			out, err = ctrl.SpawnWorker(ctx, args)
		}
	case "ax_wait_workers":
		ctrl := s.getCoordinator()
		if ctrl == nil {
			err = errors.New("coordinator controller not configured")
			break
		}
		var args WaitWorkersRequest
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			out, err = ctrl.WaitWorkers(ctx, args)
		}
	case "ax_get_diff":
		ctrl := s.getCoordinator()
		if ctrl == nil {
			err = errors.New("coordinator controller not configured")
			break
		}
		var args GetDiffRequest
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			out, err = ctrl.GetDiff(ctx, args)
		}
	case "ax_verify_patch":
		ctrl := s.getCoordinator()
		if ctrl == nil {
			err = errors.New("coordinator controller not configured")
			break
		}
		var args VerifyPatchRequest
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			out, err = ctrl.VerifyPatch(ctx, args)
		}
	case "ax_publish_readonly":
		ctrl := s.getCoordinator()
		if ctrl == nil {
			err = errors.New("coordinator controller not configured")
			break
		}
		var args PublishReadonlyRequest
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			out, err = ctrl.PublishReadonly(ctx, args)
		}
	case "ax_cancel_worker":
		ctrl := s.getCoordinator()
		if ctrl == nil {
			err = errors.New("coordinator controller not configured")
			break
		}
		var args CancelWorkerRequest
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			out, err = ctrl.CancelWorker(ctx, args)
		}
	case "ax_finish_swarm":
		ctrl := s.getCoordinator()
		if ctrl == nil {
			err = errors.New("coordinator controller not configured")
			break
		}
		var args FinishSwarmRequest
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			out, err = ctrl.FinishSwarm(ctx, args)
		}
	default:
		err = fmt.Errorf("unknown tool %q", params.Name)
	}

	if err != nil {
		return ToolCallResult{
			Content: []TextContent{{Type: "text", Text: err.Error()}},
			IsError: true,
		}
	}
	raw, _ := json.Marshal(out)
	return ToolCallResult{
		Content: []TextContent{{Type: "text", Text: string(raw)}},
	}
}

func decodeCoordJSON(r *http.Request, dst any) error {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxCoordBodyBytes))
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	return json.Unmarshal(raw, dst)
}

func writeCoordError(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, ErrCoordInvalidArgument):
		code = http.StatusBadRequest
	case errors.Is(err, ErrCoordNotFound):
		code = http.StatusNotFound
	case errors.Is(err, ErrCoordConflict):
		code = http.StatusConflict
	case errors.Is(err, ErrCoordResourceExhausted):
		code = http.StatusTooManyRequests
	}
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func (s *HTTPServer) handleCoordSpawnWorker(w http.ResponseWriter, r *http.Request, ctrl CoordinatorController) {
	var req SpawnWorkerRequest
	if err := decodeCoordJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	resp, err := ctrl.SpawnWorker(r.Context(), req)
	if err != nil {
		writeCoordError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *HTTPServer) handleCoordWaitWorkers(w http.ResponseWriter, r *http.Request, ctrl CoordinatorController) {
	var req WaitWorkersRequest
	if err := decodeCoordJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	resp, err := ctrl.WaitWorkers(r.Context(), req)
	if err != nil {
		writeCoordError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *HTTPServer) handleCoordGetDiff(w http.ResponseWriter, r *http.Request, ctrl CoordinatorController) {
	var req GetDiffRequest
	if err := decodeCoordJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	resp, err := ctrl.GetDiff(r.Context(), req)
	if err != nil {
		writeCoordError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *HTTPServer) handleCoordVerifyPatch(w http.ResponseWriter, r *http.Request, ctrl CoordinatorController) {
	var req VerifyPatchRequest
	if err := decodeCoordJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	resp, err := ctrl.VerifyPatch(r.Context(), req)
	if err != nil {
		writeCoordError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *HTTPServer) handleCoordPublishReadonly(w http.ResponseWriter, r *http.Request, ctrl CoordinatorController) {
	var req PublishReadonlyRequest
	if err := decodeCoordJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	resp, err := ctrl.PublishReadonly(r.Context(), req)
	if err != nil {
		writeCoordError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *HTTPServer) handleCoordCancelWorker(w http.ResponseWriter, r *http.Request, ctrl CoordinatorController) {
	var req CancelWorkerRequest
	if err := decodeCoordJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	resp, err := ctrl.CancelWorker(r.Context(), req)
	if err != nil {
		writeCoordError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *HTTPServer) handleCoordFinishSwarm(w http.ResponseWriter, r *http.Request, ctrl CoordinatorController) {
	var req FinishSwarmRequest
	if err := decodeCoordJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	resp, err := ctrl.FinishSwarm(r.Context(), req)
	if err != nil {
		writeCoordError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}
