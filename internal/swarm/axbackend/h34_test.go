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

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/google/ax/internal/swarm/orchestrator"
)

func TestAXBackendH34CoordinatorEnvIsolationAndCancelWorker(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	mock.fastAgentStdout = "{\"summary\":\"ok\",\"tokens\":42}\n"

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	b, err := New(Config{
		AXClient:     axClient,
		AgentClient:  agentClient,
		Agent:        "fast",
		Model:        "gemini-3-flash-preview",
		FastAgentBin: "/ax/ax-swarm-agent",
		UseFork:      true,
		Image:        "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	// 1. fast coordinator gets AX_SWARM_COORD_URL, AX_SWARM_COORD_TOKEN, AX_SWARM_DISABLE_LIVE_ORACLE=1,
	//    dedicated non-forked session, and 40 default max-turns (NOT 3).
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID:     "coordinator",
		Role:         "agent-coordinator",
		Agent:        "fast",
		Prompt:       "orchestrate",
		WorkDir:      dir,
		LiveBoardURL: "http://ax-swarm-board:8090/swarms/s1",
		Token:        "worker-tok",
		CoordURL:     "http://ax-swarm-board:8090/v1/swarms/s1/coord",
		CoordMCPURL:  "http://ax-swarm-board:8090/swarms/s1/mcp",
		CoordToken:   "coord-secret-tok",
		DisableFork:  true,
		ExtraEnv:     map[string]string{"GOMEMLIMIT": "3GiB", "GOMAXPROCS": "4"},
	}); err != nil {
		t.Fatalf("RunWorker(fast coordinator): %v", err)
	}

	mock.mu.Lock()
	if len(mock.forkReqs) != 0 {
		mock.mu.Unlock()
		t.Fatalf("coordinator must not fork from shared base session, got %d fork calls", len(mock.forkReqs))
	}
	var coordEnv map[string]string
	var coordCmd []string
	for _, call := range mock.execCalls {
		if len(call.command) > 0 && call.command[0] == "/ax/ax-swarm-agent" {
			coordEnv = call.env
			coordCmd = call.command
		}
	}
	mock.mu.Unlock()

	if coordEnv["AX_SWARM_COORD_URL"] != "http://ax-swarm-board:8090/v1/swarms/s1/coord" ||
		coordEnv["AX_SWARM_COORD_TOKEN"] != "coord-secret-tok" ||
		coordEnv["AX_SWARM_DISABLE_LIVE_ORACLE"] != "1" ||
		coordEnv["GOMEMLIMIT"] != "3GiB" || coordEnv["GOMAXPROCS"] != "4" {
		t.Fatalf("unexpected fast coordinator env: %+v", coordEnv)
	}
	maxTurnsIdx := slices.Index(coordCmd, "--max-turns")
	if maxTurnsIdx < 0 || maxTurnsIdx+1 >= len(coordCmd) || coordCmd[maxTurnsIdx+1] != "40" {
		t.Fatalf("expected --max-turns 40 for agent-coordinator, got cmd=%v", coordCmd)
	}

	// 2. agy coordinator receives AX_SWARM_MCP_URL + AX_SWARM_COORD_TOKEN on non-forked CreateSession.
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID:     "agy-coordinator",
		Role:         "agent-coordinator",
		Agent:        "agy",
		Model:        "gemini-4-carbon-low",
		Prompt:       "orchestrate via mcp",
		WorkDir:      dir,
		LiveBoardURL: "http://ax-swarm-board:8090/swarms/s1",
		Token:        "worker-tok",
		CoordURL:     "http://ax-swarm-board:8090/v1/swarms/s1/coord",
		CoordMCPURL:  "http://ax-swarm-board:8090/swarms/s1/mcp",
		CoordToken:   "coord-secret-tok",
		DisableFork:  true,
		ExtraEnv:     map[string]string{"GOMEMLIMIT": "3GiB", "GOMAXPROCS": "4"},
	}); err != nil {
		t.Fatalf("RunWorker(agy coordinator): %v", err)
	}

	mock.mu.Lock()
	var agyEnv map[string]string
	for _, sc := range mock.createReqs {
		if sc.GetAgent() == "agy" {
			agyEnv = make(map[string]string, len(sc.GetEnv()))
			for _, ev := range sc.GetEnv() {
				agyEnv[ev.GetName()] = ev.GetValue()
			}
		}
	}
	mock.mu.Unlock()
	if agyEnv["AX_SWARM_MCP_URL"] != "http://ax-swarm-board:8090/swarms/s1/mcp" ||
		agyEnv["AX_SWARM_COORD_TOKEN"] != "coord-secret-tok" ||
		agyEnv["GOMEMLIMIT"] != "3GiB" || agyEnv["GOMAXPROCS"] != "4" {
		t.Fatalf("unexpected agy coordinator session env: %+v", agyEnv)
	}

	// 3. Fast worker uses ForkSession and receives ONLY worker token (never CoordToken),
	//    and CancelWorker immediately deletes that worker's session.
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID:     "w-1",
		Role:         "builder",
		Agent:        "fast",
		Prompt:       "build",
		WorkDir:      dir,
		LiveBoardURL: "http://ax-swarm-board:8090/swarms/s1",
		Token:        "worker-tok",
		ExtraEnv:     map[string]string{"GOMEMLIMIT": "3GiB", "GOMAXPROCS": "4"},
	}); err != nil {
		t.Fatalf("RunWorker(w-1): %v", err)
	}

	mock.mu.Lock()
	if len(mock.forkReqs) == 0 {
		mock.mu.Unlock()
		t.Fatal("expected fast worker to reuse warm base session via ForkSession")
	}
	var workerEnv map[string]string
	for i := len(mock.execCalls) - 1; i >= 0; i-- {
		call := mock.execCalls[i]
		if len(call.command) > 0 && call.command[0] == "/ax/ax-swarm-agent" {
			workerEnv = call.env
			break
		}
	}
	mock.mu.Unlock()

	if workerEnv["AX_SWARM_BOARD_TOKEN"] != "worker-tok" {
		t.Fatalf("expected worker board token, got %+v", workerEnv)
	}
	if workerEnv["AX_SWARM_COORD_TOKEN"] != "" || workerEnv["AX_SWARM_COORD_URL"] != "" {
		t.Fatalf("worker must NEVER receive coordinator credentials: %+v", workerEnv)
	}

	if err := b.CancelWorker(ctx, "w-1"); err != nil {
		t.Fatalf("CancelWorker: %v", err)
	}
	mock.mu.Lock()
	deleted := len(mock.deletedSessions)
	mock.mu.Unlock()
	if deleted == 0 {
		t.Fatal("expected CancelWorker to delete worker session")
	}
}
