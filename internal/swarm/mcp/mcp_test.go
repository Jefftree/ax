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
	"sync"
	"testing"
	"time"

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

func TestSwarmBoardRouterIsolationFilteringAndDeletion(t *testing.T) {
	ctx := context.Background()
	router := NewSwarmBoardRouter(SwarmBoardRouterOptions{})
	defer router.Close()

	srv := httptest.NewServer(router)
	defer srv.Close()

	// Health check is unauthenticated.
	hResp, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	hResp.Body.Close()
	if hResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz = %d, want 200", hResp.StatusCode)
	}

	admin := NewSwarmAdminClient(srv.URL, "")
	const (
		swarmA = "swarm-alpha"
		tokenA = "token-alpha-secret"
		swarmB = "swarm-beta"
		tokenB = "token-beta-secret"
	)
	if err := admin.CreateSwarm(ctx, swarmA, tokenA); err != nil {
		t.Fatalf("CreateSwarm A: %v", err)
	}
	if err := admin.CreateSwarm(ctx, swarmB, tokenB); err != nil {
		t.Fatalf("CreateSwarm B: %v", err)
	}

	// Duplicate registration must fail with 409 Conflict (no hijacking).
	if err := admin.CreateSwarm(ctx, swarmA, "hijack-token"); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected 409 Conflict on duplicate swarm registration, got %v", err)
	}

	clientA1 := admin.SwarmClient(swarmA, tokenA, "w1")
	clientA2 := admin.SwarmClient(swarmA, tokenA, "w2")
	clientB1 := admin.SwarmClient(swarmB, tokenB, "w1")

	if _, err := clientA1.Post(ctx, board.KindFinding, "@all", "alpha-from-w1"); err != nil {
		t.Fatalf("post A1: %v", err)
	}
	if _, err := clientA2.Post(ctx, board.KindFinding, "@all", "alpha-from-w2"); err != nil {
		t.Fatalf("post A2: %v", err)
	}
	if _, err := clientA2.Post(ctx, board.KindMessage, "@w1", "alpha-direct-w1"); err != nil {
		t.Fatalf("post A2 direct: %v", err)
	}
	if _, err := clientA2.Post(ctx, board.KindMessage, "@w3", "alpha-direct-w3"); err != nil {
		t.Fatalf("post A2 w3: %v", err)
	}
	if _, err := clientB1.Post(ctx, board.KindFinding, "@all", "beta-secret-finding"); err != nil {
		t.Fatalf("post B1: %v", err)
	}

	// Token isolation: Swarm A token cannot read, write, claim, or delete Swarm B.
	crossClient := admin.SwarmClient(swarmB, tokenA, "w1")
	if _, err := crossClient.ReadEntries(ctx, 0, board.Filter{}); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401 reading Swarm B with Swarm A token, got %v", err)
	}
	if _, err := crossClient.Post(ctx, board.KindFinding, "@all", "evil"); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401 posting to Swarm B with Swarm A token, got %v", err)
	}
	if _, err := crossClient.Claim(ctx, []string{"main.go"}, time.Minute); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401 claiming on Swarm B with Swarm A token, got %v", err)
	}
	if err := admin.DeleteSwarm(ctx, swarmB, tokenA); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401 deleting Swarm B with Swarm A token, got %v", err)
	}

	// Unknown swarm returns 404.
	missingClient := admin.SwarmClient("no-such-swarm", tokenA, "w1")
	if _, err := missingClient.ReadEntries(ctx, 0, board.Filter{}); err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("expected 404 on unknown swarm, got %v", err)
	}

	// exclude_from + target filtering on Swarm A: w1 sees w2's broadcast and @w1 direct message,
	// skips its own finding, skips @w3 message, and never sees Swarm B.
	entriesA, err := clientA1.ReadEntries(ctx, 0, board.Filter{To: "w1", ExcludeFrom: "w1"})
	if err != nil {
		t.Fatalf("ReadEntries A1: %v", err)
	}
	if len(entriesA) != 2 {
		t.Fatalf("expected 2 entries for A/w1, got %d: %+v", len(entriesA), entriesA)
	}
	if entriesA[0].Body != "alpha-from-w2" || entriesA[1].Body != "alpha-direct-w1" {
		t.Fatalf("unexpected entries for A/w1: %+v", entriesA)
	}

	// Claims and conflict isolation across swarms: both A/w1 and B/w1 can claim "wal.go",
	// while A/w2 conflicts with A/w1.
	if _, err := clientA1.Claim(ctx, []string{"wal.go"}, time.Minute); err != nil {
		t.Fatalf("A/w1 claim: %v", err)
	}
	if _, err := clientB1.Claim(ctx, []string{"wal.go"}, time.Minute); err != nil {
		t.Fatalf("B/w1 claim should be isolated from Swarm A: %v", err)
	}
	if _, err := clientA2.Claim(ctx, []string{"wal.go"}, time.Minute); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected 409 conflict for A/w2 claiming wal.go, got %v", err)
	}
	claimsA, err := clientA1.ListClaims(ctx)
	if err != nil || len(claimsA) != 1 || claimsA[0].Owner != "w1" {
		t.Fatalf("unexpected claimsA: %+v err=%v", claimsA, err)
	}
	if err := clientA1.Release(ctx, []string{"wal.go"}); err != nil {
		t.Fatalf("release A/w1: %v", err)
	}

	// Concurrent writes/reads across both swarms under -race.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(2)
		go func(n int) {
			defer wg.Done()
			_, _ = clientA1.Post(ctx, board.KindFinding, "@all", "concurrent-a")
			_, _ = clientA2.ReadEntries(ctx, 0, board.Filter{ExcludeFrom: "w2"})
			_ = n
		}(i)
		go func(n int) {
			defer wg.Done()
			_, _ = clientB1.Post(ctx, board.KindFinding, "@all", "concurrent-b")
			_, _ = clientB1.ReadEntries(ctx, 0, board.Filter{ExcludeFrom: "w2"})
			_ = n
		}(i)
	}
	wg.Wait()

	// Clean deletion of Swarm B with its own token removes B and leaves A intact.
	if err := admin.DeleteSwarm(ctx, swarmB, tokenB); err != nil {
		t.Fatalf("DeleteSwarm B: %v", err)
	}
	if _, err := clientB1.ReadEntries(ctx, 0, board.Filter{}); err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("expected 404 after deleting Swarm B, got %v", err)
	}
	if entriesAfter, err := clientA1.ReadEntries(ctx, 0, board.Filter{}); err != nil || len(entriesAfter) == 0 {
		t.Fatalf("Swarm A should remain intact after deleting Swarm B: len=%d err=%v", len(entriesAfter), err)
	}
}

func TestSwarmBoardRouterAdminToken(t *testing.T) {
	ctx := context.Background()
	router := NewSwarmBoardRouter(SwarmBoardRouterOptions{AdminToken: "super-admin"})
	defer router.Close()

	srv := httptest.NewServer(router)
	defer srv.Close()

	noAuth := NewSwarmAdminClient(srv.URL, "")
	if err := noAuth.CreateSwarm(ctx, "s1", "t1"); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401 without admin token, got %v", err)
	}

	withAuth := NewSwarmAdminClient(srv.URL, "super-admin")
	if err := withAuth.CreateSwarm(ctx, "s1", "t1"); err != nil {
		t.Fatalf("CreateSwarm with admin token: %v", err)
	}
	// Admin token can also delete any swarm cleanly.
	if err := withAuth.DeleteSwarm(ctx, "s1", ""); err != nil {
		t.Fatalf("DeleteSwarm with admin token: %v", err)
	}
}
