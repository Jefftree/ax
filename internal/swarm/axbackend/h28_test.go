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
	"time"

	"github.com/google/ax/internal/swarm/orchestrator"
)

func TestComputeSessionTTLSecondsAndDynamicBackendTTL(t *testing.T) {
	cases := []struct {
		maxWall time.Duration
		want    int32
	}{
		{0, 600},
		{5 * time.Minute, 600},
		{8 * time.Minute, 600},
		{10 * time.Minute, 720},
		{15 * time.Minute, 1020},
		{30 * time.Minute, 1920},
	}
	for _, tc := range cases {
		if got := ComputeSessionTTLSeconds(tc.maxWall); got != tc.want {
			t.Errorf("ComputeSessionTTLSeconds(%v) = %d, want %d", tc.maxWall, got, tc.want)
		}
	}

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package p\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	mock, axClient, agentClient := startMockServer(t)
	mock.fastAgentStdout = "{\"summary\":\"ok\",\"tokens\":10}\n"

	// 1. Explicit MaxWallClock=15m sets TtlSeconds=1020 on created sessions.
	b, err := New(Config{
		AXClient:     axClient,
		AgentClient:  agentClient,
		Agent:        "fast",
		Image:        "example.com/fast@sha256:1111111111111111111111111111111111111111111111111111111111111111",
		MaxWallClock: 15 * time.Minute,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = b.Close(context.Background()) }()

	if _, err := b.RunWorker(context.Background(), orchestrator.WorkerTask{
		WorkerID: "b1",
		Role:     "builder",
		Prompt:   "test",
		WorkDir:  dir,
	}); err != nil {
		t.Fatalf("RunWorker: %v", err)
	}

	mock.mu.Lock()
	var gotTTLs []int32
	for _, req := range mock.createReqs {
		gotTTLs = append(gotTTLs, req.GetTtlSeconds())
	}
	mock.mu.Unlock()

	if len(gotTTLs) == 0 || gotTTLs[0] != 1020 {
		t.Fatalf("created session TtlSeconds = %v, want 1020 for 15m wall clock", gotTTLs)
	}

	// 2. Context deadline longer than default 600s also bumps TtlSeconds dynamically.
	mock2, axClient2, agentClient2 := startMockServer(t)
	mock2.fastAgentStdout = "{\"summary\":\"ok\",\"tokens\":10}\n"

	b2, err := New(Config{
		AXClient:    axClient2,
		AgentClient: agentClient2,
		Agent:       "fast",
		Image:       "example.com/fast@sha256:1111111111111111111111111111111111111111111111111111111111111111",
	})
	if err != nil {
		t.Fatalf("New b2: %v", err)
	}
	defer func() { _ = b2.Close(context.Background()) }()

	longCtx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	if _, err := b2.RunWorker(longCtx, orchestrator.WorkerTask{
		WorkerID: "b2",
		Role:     "builder",
		Prompt:   "test",
		WorkDir:  dir,
	}); err != nil {
		t.Fatalf("RunWorker longCtx: %v", err)
	}

	mock2.mu.Lock()
	gotTTL2 := mock2.createReqs[0].GetTtlSeconds()
	mock2.mu.Unlock()
	if gotTTL2 < 1300 {
		t.Fatalf("expected dynamic TtlSeconds >= 1300 for 20m deadline, got %d", gotTTL2)
	}
}
