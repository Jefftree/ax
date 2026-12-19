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

// Package mcp provides an authenticated HTTP bridge for the swarm board/gate
// and a minimal JSON-RPC 2.0 MCP tool server (stdio and HTTP) exposing the 6
// swarm coordination tools to wrapped agent harnesses.
package mcp

import (
	"encoding/json"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/gate"
)

// RPCRequest is a JSON-RPC 2.0 request envelope.
type RPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// RPCResponse is a JSON-RPC 2.0 response envelope.
type RPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

// RPCError is a JSON-RPC 2.0 error object.
type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// Tool describes a single MCP tool in tools/list.
type Tool struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

// ToolCallParams matches the MCP tools/call params payload.
type ToolCallParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

// TextContent is a single text item inside a ToolCallResult.
type TextContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// ToolCallResult matches the MCP tools/call result payload.
type ToolCallResult struct {
	Content []TextContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

// PostRequest is the HTTP body for POST /v1/post.
type PostRequest struct {
	Kind     board.Kind        `json:"kind"`
	From     string            `json:"from"`
	To       string            `json:"to,omitempty"`
	Body     string            `json:"body"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// ClaimRequest is the HTTP body for POST /v1/claim.
type ClaimRequest struct {
	Worker     string   `json:"worker"`
	Paths      []string `json:"paths"`
	TTLSeconds int      `json:"ttl_seconds,omitempty"`
}

// ReleaseRequest is the HTTP body for POST /v1/release.
type ReleaseRequest struct {
	Worker string   `json:"worker"`
	Paths  []string `json:"paths,omitempty"`
}

// BudgetInfo summarizes remaining token, USD cost, and wall-clock budget.
type BudgetInfo struct {
	TokensUsed       int64   `json:"tokens_used"`
	MaxTokens        int64   `json:"max_tokens,omitempty"`
	BudgetRemaining  int64   `json:"budget_remaining,omitempty"`
	WallClockSec     int64   `json:"wall_clock_s"`
	EstimatedCostUSD float64 `json:"estimated_cost_usd,omitempty"`
	MaxCostUSD       float64 `json:"max_cost_usd,omitempty"`
}

// StatusResponse is returned by GET /v1/status and swarm_status.
type StatusResponse struct {
	BaseSHA     string             `json:"base_sha"`
	BoardTail   []board.Entry      `json:"board_tail"`
	Claims      []board.Claim      `json:"claims"`
	Leaderboard []gate.LeaderEntry `json:"leaderboard,omitempty"`
	Budget      BudgetInfo         `json:"budget"`
}
