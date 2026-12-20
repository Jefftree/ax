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
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/gate"
)

// Server implements a minimal JSON-RPC 2.0 MCP server exposing the 6 swarm
// coordination tools over stdio or HTTP POST.
type Server struct {
	client  *Client
	workDir string
}

// NewServer creates an MCP Server backed by client and operating on workDir for
// automatic git diff capture in swarm_submit.
func NewServer(client *Client, workDir string) *Server {
	return &Server{client: client, workDir: workDir}
}

// Tools returns the 6 MCP tool definitions exposed by this server.
func Tools() []Tool {
	return []Tool{
		{
			Name:        "swarm_post",
			Description: "Post a finding, targeted @worker/@all message, or artifact note to the shared swarm board.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"kind": map[string]any{"type": "string", "enum": []string{"finding", "message", "artifact"}},
					"to":   map[string]any{"type": "string", "description": "Optional recipient (@worker or @all)."},
					"body": map[string]any{"type": "string"},
				},
				"required": []string{"kind", "body"},
			},
		},
		{
			Name:        "swarm_read",
			Description: "Read board entries with seq > since_seq.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"since_seq": map[string]any{"type": "integer"},
					"kind":      map[string]any{"type": "string"},
					"limit":     map[string]any{"type": "integer"},
				},
			},
		},
		{
			Name:        "swarm_claim",
			Description: "Acquire advisory file-scope leases on one or more repo paths.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"paths": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				},
				"required": []string{"paths"},
			},
		},
		{
			Name:        "swarm_release",
			Description: "Release advisory file-scope leases (omit paths to release all owned leases).",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"paths": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				},
			},
		},
		{
			Name:        "swarm_submit",
			Description: "Capture the current git diff against HEAD and submit it to the serialized verifier gate.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"summary": map[string]any{"type": "string"},
				},
				"required": []string{"summary"},
			},
		},
		{
			Name:        "swarm_status",
			Description: "Return current board tail, active claims, base SHA, budget remaining, and leaderboard.",
			InputSchema: map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
	}
}

// ServeStdio reads newline-delimited JSON-RPC 2.0 requests from r and writes
// responses to w until EOF or context cancellation.
func (s *Server) ServeStdio(ctx context.Context, r io.Reader, w io.Writer) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	enc := json.NewEncoder(w)

	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var req RPCRequest
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			_ = enc.Encode(RPCResponse{
				JSONRPC: "2.0",
				Error:   &RPCError{Code: -32700, Message: "parse error"},
			})
			continue
		}
		resp := s.Handle(ctx, req)
		if resp != nil {
			if err := enc.Encode(resp); err != nil {
				return err
			}
		}
	}
	return scanner.Err()
}

// ServeHTTP handles a single JSON-RPC 2.0 request over HTTP POST.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req RPCRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusOK, RPCResponse{
			JSONRPC: "2.0",
			Error:   &RPCError{Code: -32700, Message: "parse error"},
		})
		return
	}
	resp := s.Handle(r.Context(), req)
	if resp == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

// Handle processes a single JSON-RPC 2.0 request and returns nil for
// notifications (requests without an ID).
func (s *Server) Handle(ctx context.Context, req RPCRequest) *RPCResponse {
	switch req.Method {
	case "initialize":
		return &RPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": "2024-11-05",
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "ax-swarm", "version": "0.1.0"},
			},
		}
	case "notifications/initialized":
		return nil
	case "ping":
		return &RPCResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}}
	case "tools/list":
		return &RPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"tools": Tools()},
		}
	case "tools/call":
		var params ToolCallParams
		if err := json.Unmarshal(req.Params, &params); err != nil {
			return &RPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &RPCError{Code: -32602, Message: "invalid params: " + err.Error()},
			}
		}
		res := s.callTool(ctx, params)
		return &RPCResponse{JSONRPC: "2.0", ID: req.ID, Result: res}
	default:
		if len(req.ID) == 0 {
			return nil
		}
		return &RPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &RPCError{Code: -32601, Message: "method not found: " + req.Method},
		}
	}
}

func (s *Server) callTool(ctx context.Context, params ToolCallParams) ToolCallResult {
	var (
		out any
		err error
	)
	switch params.Name {
	case "swarm_post":
		var args struct {
			Kind board.Kind `json:"kind"`
			To   string     `json:"to"`
			Body string     `json:"body"`
		}
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			out, err = s.client.Post(ctx, args.Kind, args.To, args.Body)
		}
	case "swarm_read":
		var args struct {
			SinceSeq int64      `json:"since_seq"`
			Kind     board.Kind `json:"kind"`
			Limit    int        `json:"limit"`
		}
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			out, err = s.client.Read(ctx, args.SinceSeq, args.Kind, args.Limit)
		}
	case "swarm_claim":
		var args struct {
			Paths []string `json:"paths"`
		}
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			out, err = s.client.Claim(ctx, args.Paths, defaultClaimTTL)
		}
	case "swarm_release":
		var args struct {
			Paths []string `json:"paths"`
		}
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			if err = s.client.Release(ctx, args.Paths); err == nil {
				out = map[string]bool{"ok": true}
			}
		}
	case "swarm_submit":
		var args struct {
			Summary string `json:"summary"`
		}
		if err = unmarshalArgs(params.Arguments, &args); err == nil {
			var patch string
			patch, err = gate.CaptureDiff(ctx, s.workDir)
			if err == nil {
				baseSHA := currentHead(ctx, s.workDir)
				out, err = s.client.Submit(ctx, gate.Submission{
					BaseSHA: baseSHA,
					Patch:   patch,
					Summary: args.Summary,
				})
			}
		}
	case "swarm_status":
		out, err = s.client.Status(ctx)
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

func unmarshalArgs(raw json.RawMessage, dst any) error {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	return json.Unmarshal([]byte(trimmed), dst)
}

func currentHead(ctx context.Context, dir string) string {
	cmd := exec.CommandContext(ctx, "git", "rev-parse", "HEAD")
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}
