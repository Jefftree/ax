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
	"testing"
)

func TestAXBackendH34CoordinatorEnvIsolationAndCancelWorker(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	b, err := New(Config{
		AXClient:    axClient,
		AgentClient: agentClient,
		Agent:       "agy",
		UseFork:     true,
		Image:       "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	// 1. agy coordinator receives AX_SWARM_MCP_URL + AX_SWARM_COORD_TOKEN on a dedicated non-forked session.
	if _, err := b.RunWorker(ctx, WorkerTask{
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
	if len(mock.forkReqs) != 0 {
		mock.mu.Unlock()
		t.Fatalf("coordinator must not fork from shared base session, got %d fork calls", len(mock.forkReqs))
	}
	if len(mock.createReqs) != 1 {
		mock.mu.Unlock()
		t.Fatalf("createReqs = %d, want 1", len(mock.createReqs))
	}
	agyEnv := make(map[string]string, len(mock.createReqs[0].GetEnv()))
	for _, ev := range mock.createReqs[0].GetEnv() {
		agyEnv[ev.GetName()] = ev.GetValue()
	}
	mock.mu.Unlock()
	if agyEnv["AX_SWARM_MCP_URL"] != "http://ax-swarm-board:8090/swarms/s1/mcp" ||
		agyEnv["AX_SWARM_COORD_URL"] != "http://ax-swarm-board:8090/v1/swarms/s1/coord" ||
		agyEnv["AX_SWARM_COORD_TOKEN"] != "coord-secret-tok" ||
		agyEnv["GOMEMLIMIT"] != "3GiB" || agyEnv["GOMAXPROCS"] != "4" {
		t.Fatalf("unexpected agy coordinator session env: %+v", agyEnv)
	}

	// 2. Worker uses ForkSession and receives ONLY worker token (never CoordToken),
	//    and CancelWorker immediately deletes that worker's session.
	if _, err := b.RunWorker(ctx, WorkerTask{
		WorkerID:     "w-1",
		Role:         "builder",
		Agent:        "claude",
		Prompt:       "build",
		WorkDir:      dir,
		LiveBoardURL: "http://ax-swarm-board:8090/swarms/s1",
		Token:        "worker-tok",
		ExtraEnv:     map[string]string{"GOMEMLIMIT": "3GiB", "GOMAXPROCS": "4"},
	}); err != nil {
		t.Fatalf("RunWorker(w-1): %v", err)
	}

	mock.mu.Lock()
	if len(mock.forkReqs) != 1 {
		mock.mu.Unlock()
		t.Fatalf("expected worker to reuse warm base session via ForkSession, got %d forks", len(mock.forkReqs))
	}
	workerEnv := make(map[string]string)
	for _, sc := range mock.createReqs {
		if sc.GetAgent() == "claude" {
			for _, ev := range sc.GetEnv() {
				workerEnv[ev.GetName()] = ev.GetValue()
			}
		}
	}
	mock.mu.Unlock()

	if workerEnv["AX_SWARM_BOARD_TOKEN"] != "worker-tok" || workerEnv["AX_SWARM_BOARD_URL"] != "http://ax-swarm-board:8090/swarms/s1" {
		t.Fatalf("expected worker board token, got %+v", workerEnv)
	}
	if workerEnv["AX_SWARM_COORD_TOKEN"] != "" || workerEnv["AX_SWARM_COORD_URL"] != "" || workerEnv["AX_SWARM_MCP_URL"] != "" {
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
