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
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/gate"
)

func TestHTTPServerAuthAndMCPStdio(t *testing.T) {
	ctx := context.Background()
	repo := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	if err := os.WriteFile(filepath.Join(repo, "hello.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("init", "-b", "main")
	run("config", "user.name", "test")
	run("config", "user.email", "test@local")
	run("add", "-A")
	run("commit", "-m", "init")

	b := board.NewMemoryStore()
	defer b.Close()
	g, err := gate.New(ctx, gate.Config{RepoDir: repo, Mode: gate.ModeCollaborative, Board: b})
	if err != nil {
		t.Fatal(err)
	}

	const token = "test-secret-token"
	srv := httptest.NewServer(NewHTTPServer(b, g, token, func() BudgetInfo {
		return BudgetInfo{TokensUsed: 100, MaxTokens: 1000, BudgetRemaining: 900}
	}))
	defer srv.Close()

	// Unauthenticated request rejected.
	resp, err := http.Get(srv.URL + "/v1/status")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", resp.StatusCode)
	}

	// Wrong token rejected.
	badClient := NewClient(srv.URL, "wrong", "w1")
	if _, err := badClient.Status(ctx); err == nil {
		t.Fatal("expected error with wrong token")
	}

	// Create a worker worktree and edit a file + add a new file.
	wt := filepath.Join(t.TempDir(), "wt")
	run("worktree", "add", "--detach", wt, "HEAD")
	defer func() {
		_, _ = exec.Command("git", "-C", repo, "worktree", "remove", "--force", wt).CombinedOutput()
	}()
	if err := os.WriteFile(filepath.Join(wt, "hello.txt"), []byte("v2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wt, "new.txt"), []byte("added\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	mcpSrv := NewServer(NewClient(srv.URL, token, "w1"), wt)
	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"swarm_claim","arguments":{"paths":["hello.txt"]}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"swarm_post","arguments":{"kind":"finding","body":"ready"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"swarm_read","arguments":{"since_seq":0}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"swarm_submit","arguments":{"summary":"update hello"}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"swarm_release","arguments":{"paths":["hello.txt"]}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"swarm_status","arguments":{}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := mcpSrv.ServeStdio(ctx, strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 8 {
		t.Fatalf("expected 8 JSON-RPC responses, got %d:\n%s", len(lines), out.String())
	}

	// Verify tools/list returned 6 tools.
	var listResp struct {
		Result struct {
			Tools []Tool `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[1]), &listResp); err != nil || len(listResp.Result.Tools) != 6 {
		t.Fatalf("expected 6 tools, got %s", lines[1])
	}

	// Verify swarm_submit merged both tracked and untracked files.
	var submitResp struct {
		Result ToolCallResult `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[5]), &submitResp); err != nil || submitResp.Result.IsError || len(submitResp.Result.Content) == 0 {
		t.Fatalf("expected accepted submit, got %s", lines[5])
	}
	if !strings.Contains(submitResp.Result.Content[0].Text, `"accepted":true`) {
		t.Fatalf("expected accepted=true in submit text, got %s", submitResp.Result.Content[0].Text)
	}
	if _, err := os.Stat(filepath.Join(repo, "new.txt")); err != nil {
		t.Fatalf("expected untracked new.txt to be merged: %v", err)
	}
	var statusResp struct {
		Result ToolCallResult `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[7]), &statusResp); err != nil || len(statusResp.Result.Content) == 0 ||
		!strings.Contains(statusResp.Result.Content[0].Text, `"budget_remaining":900`) {
		t.Fatalf("expected budget in status, got %s", lines[7])
	}
}
