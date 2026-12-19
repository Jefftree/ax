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

	"github.com/google/ax/internal/swarm/fastagent"
	"github.com/google/ax/internal/swarm/orchestrator"
)

func TestAXBackendH27TestWriterSystemPromptAndFallbackModels(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	mock.fastAgentStdout = "{\"summary\":\"ok\",\"tokens\":10}\n"

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	b, err := New(Config{
		AXClient:    axClient,
		AgentClient: agentClient,
		Agent:       "fast",
		Image:       "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID:       "w-test-spec",
		Role:           "test-writer",
		Prompt:         "write tests",
		WorkDir:        dir,
		Model:          "gemini-4-carbon",
		FallbackModels: []string{"gemini-3-flash-preview", "gemini-4-carbon"},
	}); err != nil {
		t.Fatalf("RunWorker w-test-spec: %v", err)
	}
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID: "w-equiv",
		Role:     "test-writer",
		Prompt:   "write equiv tests",
		WorkDir:  dir,
		Model:    "gemini-3-flash-preview",
	}); err != nil {
		t.Fatalf("RunWorker w-equiv: %v", err)
	}

	// Call 0 is fast-agent for w-test-spec; call 2 is fast-agent for w-equiv.
	specCmd := mock.execCalls[0].command
	sysIdx := slices.Index(specCmd, "--system-prompt")
	if sysIdx < 0 || sysIdx+1 >= len(specCmd) || specCmd[sysIdx+1] != fastagent.TestWriterSystemPrompt {
		t.Fatalf("w-test-spec missing exact --system-prompt argv, got %v", specCmd)
	}
	fbIdx := slices.Index(specCmd, "--fallback-models")
	if fbIdx < 0 || fbIdx+1 >= len(specCmd) || specCmd[fbIdx+1] != "gemini-3-flash-preview" {
		t.Fatalf("w-test-spec missing deduplicated --fallback-models argv, got %v", specCmd)
	}

	equivCmd := mock.execCalls[2].command
	if slices.Contains(equivCmd, "--system-prompt") {
		t.Fatalf("w-equiv must not receive stub-only --system-prompt, got %v", equivCmd)
	}
}
