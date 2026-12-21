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

package axbackend

import "context"

// WorkerTask describes a single isolated worker execution unit.
type WorkerTask struct {
	WorkerID      string
	Role          string
	Agent         string // harness: "agy", "claude", or "codex"
	AllowTextOnly bool
	Prompt        string
	WorkDir       string
	BaseSHA       string
	BasePatch     string
	Attempt       int
	LiveBoardURL  string
	Token         string
	CoordURL      string            // optional coordinator REST base URL (only set for coordinator sandbox)
	CoordMCPURL   string            // optional coordinator MCP HTTP URL (only set for coordinator sandbox)
	CoordToken    string            // optional scoped coordinator bearer token (only set for coordinator sandbox)
	ExtraEnv      map[string]string // optional per-task env overrides (e.g. GOMEMLIMIT, GOMAXPROCS)
	DisableFork   bool              // create a dedicated non-forked session (used for coordinator sandboxes)
	Model         string
	ThinkingLevel string
	MaxTurns      int
}

// WorkerResult summarizes the outcome of a single RunWorker invocation.
type WorkerResult struct {
	Summary       string `json:"summary,omitempty"`
	Tokens        int64  `json:"tokens,omitempty"`
	PromptTokens  int64  `json:"prompt_tokens,omitempty"`
	OutputTokens  int64  `json:"output_tokens,omitempty"`
	CachedTokens  int64  `json:"cached_tokens,omitempty"`
	ThoughtTokens int64  `json:"thought_tokens,omitempty"`
	Partial       bool   `json:"partial,omitempty"`
	Patch         string `json:"patch,omitempty"`
	Error         string `json:"error,omitempty"`
}

// WorkerBackend executes an isolated worker task.
type WorkerBackend interface {
	RunWorker(ctx context.Context, task WorkerTask) (WorkerResult, error)
}
