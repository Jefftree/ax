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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/orchestrator"
	swarmservice "github.com/google/ax/internal/swarm/service"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type cliMockBackend struct {
	fn func(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error)
}

func (b cliMockBackend) RunWorker(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
	return b.fn(ctx, task)
}

func startTestSwarmCLI(t *testing.T, fn func(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error)) v1alpha1.SwarmServiceClient {
	t.Helper()
	svc := swarmservice.New(swarmservice.Options{
		Store:       swarmservice.NewMemorySwarmStore(),
		TempBaseDir: t.TempDir(),
		BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return cliMockBackend{fn: fn}, nil, nil
		},
	})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gsrv := grpc.NewServer()
	v1alpha1.RegisterSwarmServiceServer(gsrv, svc)
	go func() { _ = gsrv.Serve(lis) }()
	t.Cleanup(func() {
		svc.Close()
		gsrv.Stop()
		_ = lis.Close()
	})
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return v1alpha1.NewSwarmServiceClient(conn)
}

func writeSampleTaskDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	files := map[string]string{
		"go.mod":        "module example.com/greeter\n\ngo 1.22\n",
		"greet.go":      "package greeter\n\nfunc Greet(name string) string { return \"bye \" + name }\n",
		"greet_test.go": "package greeter\n\nimport \"testing\"\n\nfunc TestGreet(t *testing.T) {\n\tif got := Greet(\"ax\"); got != \"hello ax\" {\n\t\tt.Fatalf(\"got %q\", got)\n\t}\n}\n",
		"PROMPT.md":     "Fix Greet in greet.go to return \"hello \" + name.",
	}
	for rel, content := range files {
		if err := os.WriteFile(filepath.Join(dir, rel), []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}
	return dir
}

func TestAXSwarmCLISubcommands(t *testing.T) {
	sc := startTestSwarmCLI(t, func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
		fixed := "package greeter\n\nfunc Greet(name string) string { return \"hello \" + name }\n"
		if err := os.WriteFile(filepath.Join(task.WorkDir, "greet.go"), []byte(fixed), 0o644); err != nil {
			return orchestrator.WorkerResult{}, err
		}
		return orchestrator.WorkerResult{
			Summary:      "fixed Greet",
			Tokens:       850,
			PromptTokens: 600,
			OutputTokens: 250,
			CachedTokens: 150,
		}, nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	taskDir := writeSampleTaskDir(t)
	var stdout, stderr bytes.Buffer
	err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--id", "cli-swarm-1",
		"--dir", taskDir,
		"--mode", "single",
		"--with-test-writer=false",
		"--with-spec-auditor=false",
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("ax swarm run: %v\nstderr:\n%s", err, stderr.String())
	}

	var summary swarmRunJSON
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &summary); err != nil {
		t.Fatalf("unmarshal run JSON %q: %v", stdout.String(), err)
	}
	if summary.SwarmID != "cli-swarm-1" || summary.Tokens != 850 || summary.NonCachedTokens != 700 || summary.Merged != 1 || summary.Strategy != "single" {
		t.Fatalf("unexpected run summary: %+v", summary)
	}
	if !strings.Contains(stderr.String(), "cli-swar") {
		t.Fatalf("expected live streamed events on stderr, got:\n%s", stderr.String())
	}

	// Verify the returned diff was applied cleanly back to taskDir and passes go test.
	cmd := exec.CommandContext(ctx, "go", "test", "./...")
	cmd.Dir = taskDir
	cmd.Env = append(os.Environ(), "GOTOOLCHAIN=local")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go test on applied dir failed: %v (%s)", err, string(out))
	}

	// Test `ax swarm get`.
	stdout.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "get", []string{"cli-swarm-1"}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm get: %v", err)
	}
	if !strings.Contains(stdout.String(), "Succeeded") || !strings.Contains(stdout.String(), "850 total") {
		t.Fatalf("unexpected get output:\n%s", stdout.String())
	}

	// Test `ax swarm list`.
	stdout.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "list", []string{"--state", "succeeded"}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm list: %v", err)
	}
	if !strings.Contains(stdout.String(), "cli-swarm-1") || !strings.Contains(stdout.String(), "Succeeded") {
		t.Fatalf("unexpected list output:\n%s", stdout.String())
	}

	// Test `ax swarm watch`.
	stdout.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "watch", []string{"cli-swarm-1"}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm watch: %v", err)
	}
	if !strings.Contains(stdout.String(), "swarm succeeded") {
		t.Fatalf("unexpected watch output:\n%s", stdout.String())
	}

	// Test `ax swarm diff` (raw stdout and --apply to another directory).
	stdout.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "diff", []string{"cli-swarm-1"}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm diff: %v", err)
	}
	if !strings.Contains(stdout.String(), `return "hello " + name`) {
		t.Fatalf("unexpected diff output:\n%s", stdout.String())
	}

	otherDir := writeSampleTaskDir(t)
	stdout.Reset()
	stderr.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "diff", []string{"cli-swarm-1", "--apply", otherDir}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm diff --apply: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(otherDir, "greet.go"))
	if err != nil || !strings.Contains(string(data), `"hello "`) {
		t.Fatalf("diff --apply did not patch greet.go: %s (err=%v)", string(data), err)
	}

	// Test `ax swarm board` (human-readable, --kind filter, and --json).
	stdout.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "board", []string{"cli-swarm-1"}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm board: %v", err)
	}
	if !strings.Contains(stdout.String(), "Swarm: cli-swarm-1 (Succeeded)") || !strings.Contains(stdout.String(), "artifact") {
		t.Fatalf("unexpected board output:\n%s", stdout.String())
	}

	stdout.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "board", []string{"cli-swarm-1", "--kind", "artifact", "--json"}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm board --json: %v", err)
	}
	var boardOut swarmBoardJSON
	if err := json.Unmarshal(stdout.Bytes(), &boardOut); err != nil {
		t.Fatalf("unmarshal board JSON %q: %v", stdout.String(), err)
	}
	if boardOut.SwarmID != "cli-swarm-1" || len(boardOut.Entries) == 0 || boardOut.Entries[0].Kind != "artifact" {
		t.Fatalf("unexpected board JSON: %+v", boardOut)
	}

	// Test `ax swarm metrics` (single-swarm and fleet, human-readable and --json).
	stdout.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "metrics", []string{"cli-swarm-1"}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm metrics <id>: %v", err)
	}
	if !strings.Contains(stdout.String(), "850 total") || !strings.Contains(stdout.String(), "cache hit") {
		t.Fatalf("unexpected single metrics output:\n%s", stdout.String())
	}

	stdout.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "metrics", []string{"--json"}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm metrics --json: %v", err)
	}
	var fleetOut swarmFleetMetricsJSON
	if err := json.Unmarshal(stdout.Bytes(), &fleetOut); err != nil {
		t.Fatalf("unmarshal fleet metrics JSON %q: %v", stdout.String(), err)
	}
	if fleetOut.TotalSwarms != 1 || fleetOut.Succeeded != 1 || fleetOut.TotalTokens != 850 {
		t.Fatalf("unexpected fleet metrics JSON: %+v", fleetOut)
	}
}

func TestAXSwarmCLIAsyncAndCancel(t *testing.T) {
	started := make(chan struct{}, 1)
	sc := startTestSwarmCLI(t, func(ctx context.Context, _ orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return orchestrator.WorkerResult{}, ctx.Err()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	taskDir := writeSampleTaskDir(t)
	var stdout, stderr bytes.Buffer
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--id", "cli-async-1",
		"--dir", taskDir,
		"--mode", "single",
		"--watch=false",
		"--with-test-writer=false",
		"--with-spec-auditor=false",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm run --watch=false: %v", err)
	}
	if !strings.Contains(stdout.String(), "swarm.ax.io/cli-async-1 created") {
		t.Fatalf("unexpected async output: %q", stdout.String())
	}

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for async swarm to start")
	}

	stdout.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "cancel", []string{"cli-async-1"}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm cancel: %v", err)
	}
	if !strings.Contains(stdout.String(), "cancelled") {
		t.Fatalf("unexpected cancel output: %q", stdout.String())
	}
}

func TestAXSwarmCLIHeterogeneousFlags(t *testing.T) {
	var (
		mu        sync.Mutex
		gotModels = make(map[string]string)
		gotAgents = make(map[string]string)
	)
	sc := startTestSwarmCLI(t, func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
		mu.Lock()
		gotModels[task.WorkerID] = task.Model
		gotAgents[task.WorkerID] = task.Agent
		mu.Unlock()
		fixed := "package greeter\n\nfunc Greet(name string) string { return \"hello \" + name }\n"
		if err := os.WriteFile(filepath.Join(task.WorkDir, "greet.go"), []byte(fixed), 0o644); err != nil {
			return orchestrator.WorkerResult{}, err
		}
		return orchestrator.WorkerResult{Summary: "fixed", Tokens: 100}, nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	taskDir := writeSampleTaskDir(t)
	var stdout, stderr bytes.Buffer
	err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--id", "cli-het-1",
		"--dir", taskDir,
		"--mode", "speculative",
		"--workers", "2",
		"--stop-on-first-pass=false",
		"--with-test-writer=false",
		"--with-spec-auditor=false",
		"--agent", "fast",
		"--builder-models", "gemini-3-flash-preview,gemini-4-neon",
		"--builder-agents", "fast,agy",
		"--model-integrator", "gemini-4-carbon",
		"--model-auditor", "gemini-4-neon",
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("ax swarm run heterogeneous: %v\nstderr:\n%s", err, stderr.String())
	}
	mu.Lock()
	defer mu.Unlock()
	if gotModels["spec-1"] != "gemini-3-flash-preview" || gotAgents["spec-1"] != "fast" {
		t.Fatalf("spec-1 got (%q, %q), want (gemini-3-flash-preview, fast)", gotModels["spec-1"], gotAgents["spec-1"])
	}
	if gotModels["spec-2"] != "gemini-4-neon" || gotAgents["spec-2"] != "agy" {
		t.Fatalf("spec-2 got (%q, %q), want (gemini-4-neon, agy)", gotModels["spec-2"], gotAgents["spec-2"])
	}
}

func TestAXSwarmCLIStragglerGraceFlag(t *testing.T) {
	sc := startTestSwarmCLI(t, func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
		fixed := "package greeter\n\nfunc Greet(name string) string { return \"hello \" + name }\n"
		if err := os.WriteFile(filepath.Join(task.WorkDir, "greet.go"), []byte(fixed), 0o644); err != nil {
			return orchestrator.WorkerResult{}, err
		}
		return orchestrator.WorkerResult{Summary: "fixed", Tokens: 50}, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	taskDir := writeSampleTaskDir(t)
	var stdout, stderr bytes.Buffer
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--id", "cli-grace-0",
		"--dir", taskDir,
		"--mode", "tournament",
		"--workers", "2",
		"--straggler-grace", "0",
		"--with-test-writer=false",
		"--with-spec-auditor=false",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm run --straggler-grace 0: %v\nstderr:\n%s", err, stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--id", "cli-grace-neg",
		"--dir", taskDir,
		"--mode", "tournament",
		"--straggler-grace", "-5s",
	}, &stdout, &stderr); err == nil {
		t.Fatal("expected error for negative --straggler-grace")
	}
}
