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

func TestAXBackendH30AllowOracleWriteOnlyForTestWriter(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	mock.fastAgentStdout = "{\"summary\":\"ok\",\"tokens\":10}\n"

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
		Image:        "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
	})
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		workerID  string
		role      string
		wantAllow bool
	}{
		{workerID: "w-test-spec", role: "test-writer", wantAllow: true},
		{workerID: "w-test-chaos", role: "test-writer", wantAllow: true},
		{workerID: "w-equiv", role: "test-writer", wantAllow: true},
		{workerID: "b1", role: "builder", wantAllow: false},
		{workerID: "synth-r2", role: "integrator", wantAllow: false},
		{workerID: "integrator-audit", role: "integrator", wantAllow: false},
		{workerID: "synth-escalate", role: "integrator", wantAllow: false},
	}

	for _, tc := range cases {
		if _, err := b.RunWorker(context.Background(), orchestrator.WorkerTask{
			WorkerID: tc.workerID,
			Role:     tc.role,
			Prompt:   "run",
			WorkDir:  dir,
		}); err != nil {
			t.Fatalf("RunWorker(%s): %v", tc.workerID, err)
		}
		mock.mu.Lock()
		var agentCmd []string
		for i := len(mock.execCalls) - 1; i >= 0; i-- {
			cmd := mock.execCalls[i].command
			if len(cmd) > 0 && cmd[0] == "/ax/ax-swarm-agent" {
				agentCmd = cmd
				break
			}
		}
		mock.mu.Unlock()
		gotAllow := slices.Contains(agentCmd, "--allow-oracle-write")
		if gotAllow != tc.wantAllow {
			t.Fatalf("worker=%s role=%s: --allow-oracle-write=%v, want %v (cmd=%v)", tc.workerID, tc.role, gotAllow, tc.wantAllow, agentCmd)
		}
	}
}
