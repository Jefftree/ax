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

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/mcp"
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

func TestAXSwarmCLILiveProgressAndDualOracleFlag(t *testing.T) {
	var (
		mu      sync.Mutex
		workers []string
	)
	sc := startTestSwarmCLI(t, func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
		mu.Lock()
		workers = append(workers, task.WorkerID)
		mu.Unlock()
		switch task.WorkerID {
		case "b1", "b2":
			fixed := "package greeter\n\nfunc Greet(name string) string { return \"hello \" + name }\n"
			if err := os.WriteFile(filepath.Join(task.WorkDir, "greet.go"), []byte(fixed), 0o644); err != nil {
				return orchestrator.WorkerResult{}, err
			}
			return orchestrator.WorkerResult{Summary: "fixed Greet", Tokens: 400, CachedTokens: 100}, nil
		case "w-test-spec":
			src := "package greeter\n\nimport \"testing\"\n\nfunc TestSpec_Greet(t *testing.T) { if Greet(\"ax\") != \"hello ax\" { t.Fatal(\"bad\") } }\n"
			return orchestrator.WorkerResult{Summary: "spec", Tokens: 100, CachedTokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)
		case "w-test-chaos":
			src := "package greeter\n\nimport \"testing\"\n\nfunc TestChaos_Greet(t *testing.T) { if Greet(\"\") != \"hello \" { t.Fatal(\"bad\") } }\n"
			return WorkerResultWithTokens("chaos", 100, 20), os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(src), 0o644)
		case "w-test":
			src := "package greeter\n\nimport \"testing\"\n\nfunc TestLegacy_Greet(t *testing.T) { if Greet(\"ax\") != \"hello ax\" { t.Fatal(\"bad\") } }\n"
			return WorkerResultWithTokens("legacy", 100, 20), os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(src), 0o644)
		default:
			return orchestrator.WorkerResult{}, nil
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1. Dual oracle enabled (default in tournament) + verify live progress & summary table on stderr,
	//    while stdout emits ONLY the single unchanged JSON line.
	taskDir := writeSampleTaskDir(t)
	var stdout, stderr bytes.Buffer
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--id", "cli-dual-1",
		"--dir", taskDir,
		"--mode", "tournament",
		"--workers", "2",
		"--with-spec-auditor=false",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm run tournament dual: %v\nstderr:\n%s", err, stderr.String())
	}

	// Stdout must be strictly a single JSON line parseable as swarmRunJSON.
	stdoutLines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(stdoutLines) != 1 {
		t.Fatalf("expected exactly 1 JSON line on stdout, got %d:\n%s", len(stdoutLines), stdout.String())
	}
	var runOut swarmRunJSON
	if err := json.Unmarshal([]byte(stdoutLines[0]), &runOut); err != nil {
		t.Fatalf("stdout JSON invalid %q: %v", stdoutLines[0], err)
	}
	if runOut.SwarmID != "cli-dual-1" || runOut.Strategy != "tournament" || runOut.State != "Succeeded" {
		t.Fatalf("unexpected stdout summary: %+v", runOut)
	}

	// Stderr must have structured live progress badges, elapsed timestamps, and crisp summary table.
	errText := stderr.String()
	for _, want := range []string{
		"==> Swarm cli-dual-1",
		"[+",
		"[STATE  ]",
		"[ORACLE ]",
		"[BUILD  ]",
		"[MATRIX ]",
		"--- Swarm Summary ---",
		"Swarm ID:",
		"cli-dual-1",
		"State:",
		"Succeeded",
		"Strategy:",
		"tournament",
		"Merged:",
		"Total/NC Tokens:",
		"Wall:",
		"Diff Bytes:",
	} {
		if !strings.Contains(errText, want) {
			t.Fatalf("stderr missing %q:\n%s", want, errText)
		}
	}

	mu.Lock()
	joined := strings.Join(workers, ",")
	workers = nil
	mu.Unlock()
	if !strings.Contains(joined, "w-test-spec") || !strings.Contains(joined, "w-test-chaos") {
		t.Fatalf("expected dual oracle workers w-test-spec and w-test-chaos, got %s", joined)
	}

	// Verify `ax swarm watch` also emits structured elapsed lines and final summary table.
	stdout.Reset()
	stderr.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "watch", []string{"cli-dual-1"}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm watch: %v", err)
	}
	watchOut := stdout.String()
	for _, want := range []string{"[+", "[ORACLE ]", "[MATRIX ]", "--- Swarm Summary ---", "Diff Bytes:", "swarm succeeded"} {
		if !strings.Contains(watchOut, want) {
			t.Fatalf("watch output missing %q:\n%s", want, watchOut)
		}
	}

	// 2. Verify `--dual-test-oracle=false` routes back to single `w-test`.
	taskDir2 := writeSampleTaskDir(t)
	stdout.Reset()
	stderr.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--id", "cli-single-oracle-1",
		"--dir", taskDir2,
		"--mode", "tournament",
		"--workers", "2",
		"--dual-test-oracle=false",
		"--with-spec-auditor=false",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm run --dual-test-oracle=false: %v\nstderr:\n%s", err, stderr.String())
	}
	mu.Lock()
	gotSingleWorkers := strings.Join(workers, ",")
	mu.Unlock()
	if !strings.Contains(gotSingleWorkers, "w-test") || strings.Contains(gotSingleWorkers, "w-test-spec") || strings.Contains(gotSingleWorkers, "w-test-chaos") {
		t.Fatalf("expected single w-test when --dual-test-oracle=false, got %s", gotSingleWorkers)
	}
}

func WorkerResultWithTokens(summary string, total, cached int64) orchestrator.WorkerResult {
	return orchestrator.WorkerResult{Summary: summary, Tokens: total, CachedTokens: cached}
}

func TestAXSwarmCLIGitRepoOutDiffEscalationAndCostMetrics(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Build a local bare file:// git repo with a feature branch.
	work := t.TempDir()
	bare := filepath.Join(t.TempDir(), "greeter.git")
	runGit := func(dir string, args ...string) {
		cmd := exec.CommandContext(ctx, "git", args...)
		if dir != "" {
			cmd.Dir = dir
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v (%s)", args, err, string(out))
		}
	}
	runGit("", "init", "--bare", bare)
	runGit(work, "init", "-b", "main")
	runGit(work, "config", "user.name", "tester")
	runGit(work, "config", "user.email", "tester@example.com")
	for rel, content := range map[string]string{
		"go.mod":        "module example.com/greeter\n\ngo 1.22\n",
		"greet.go":      "package greeter\n\nfunc Greet(name string) string { return \"bye \" + name }\n",
		"greet_test.go": "package greeter\n\nimport \"testing\"\n\nfunc TestGreet(t *testing.T) {\n\tif Greet(\"ax\") != \"hello ax\" { t.Fatal(\"bad\") }\n}\n",
	} {
		if err := os.WriteFile(filepath.Join(work, rel), []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}
	runGit(work, "add", "-A")
	runGit(work, "commit", "-m", "init")
	runGit(work, "remote", "add", "origin", "file://"+bare)
	runGit(work, "push", "origin", "main")

	sc := startTestSwarmCLI(t, func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
		switch task.WorkerID {
		case "w-test-spec":
			src := "package greeter\nimport \"testing\"\nfunc TestSpec_Greet(t *testing.T) { if Greet(\"ax\") != \"hello ax\" { t.Fatal(\"bad\") } }\n"
			return orchestrator.WorkerResult{Summary: "spec", Tokens: 100_000, PromptTokens: 100_000},
				os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)
		case "w-test-chaos":
			src := "package greeter\nimport \"testing\"\nfunc TestChaos_Greet(t *testing.T) { if Greet(\"world\") != \"hello world\" { t.Fatal(\"bad\") } }\n"
			return orchestrator.WorkerResult{Summary: "chaos", Tokens: 100_000, PromptTokens: 100_000},
				os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(src), 0o644)
		case "b1", "b2", "synth-r2":
			// Stay broken so synth-escalate fires!
			src := "package greeter\nfunc Greet(name string) string { return \"nope \" + name }\n"
			return orchestrator.WorkerResult{Summary: "still wrong", Tokens: 100_000, PromptTokens: 100_000},
				os.WriteFile(filepath.Join(task.WorkDir, "greet.go"), []byte(src), 0o644)
		case "synth-escalate", "single-1":
			src := "package greeter\nfunc Greet(name string) string { return \"hello \" + name }\n"
			return orchestrator.WorkerResult{Summary: "fixed Greet", Tokens: 200_000, PromptTokens: 150_000, OutputTokens: 50_000},
				os.WriteFile(filepath.Join(task.WorkDir, "greet.go"), []byte(src), 0o644)
		default:
			return orchestrator.WorkerResult{}, nil
		}
	})

	// 1. Run with --repo + --ref + --out-diff (no --dir needed) + escalation cascade + --budget-usd.
	outDiffPath := filepath.Join(t.TempDir(), "fix.diff")
	var stdout, stderr bytes.Buffer
	err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--id", "cli-repo-esc-1",
		"--repo", "file://" + bare,
		"--ref", "main",
		"--prompt", "Fix Greet to return hello + name",
		"--mode", "tournament",
		"--workers", "2",
		"--agent", "fast",
		"--model", "gemini-3-flash-preview",
		"--escalation-model", "gemini-pro-latest",
		"--budget-usd", "5.00",
		"--wall-budget", "300s",
		"--with-spec-auditor=false",
		"--out-diff", outDiffPath,
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("ax swarm run --repo: %v\nstderr:\n%s", err, stderr.String())
	}

	var runOut swarmRunJSON
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &runOut); err != nil {
		t.Fatalf("unmarshal run JSON %q: %v", stdout.String(), err)
	}
	if !runOut.Escalated || !runOut.EscalationImproved || runOut.EstimatedCostUSD <= 0 {
		t.Fatalf("unexpected escalation/cost run JSON: %+v", runOut)
	}
	diffBytes, err := os.ReadFile(outDiffPath)
	if err != nil || !strings.Contains(string(diffBytes), `+func Greet(name string) string { return "hello " + name }`) {
		t.Fatalf("unexpected --out-diff file: err=%v content=%q", err, string(diffBytes))
	}
	for _, want := range []string{"[ESCAL  ]", "Est. Cost USD:", "Escalated:"} {
		if !strings.Contains(stderr.String(), want) {
			t.Fatalf("stderr missing %q:\n%s", want, stderr.String())
		}
	}

	// 2. Run with --repo and WITHOUT --out-diff: diff should be printed to stderr cleanly.
	stdout.Reset()
	stderr.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--id", "cli-repo-print-1",
		"--repo", "file://" + bare,
		"--prompt", "Fix Greet",
		"--mode", "single",
		"--model", "gemini-3-flash-preview",
		"--with-test-writer=false",
		"--with-spec-auditor=false",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm run --repo print diff: %v\nstderr:\n%s", err, stderr.String())
	}
	if !strings.Contains(stderr.String(), "--- Verified Diff ---") || !strings.Contains(stderr.String(), `+func Greet(name string) string { return "hello " + name }`) {
		t.Fatalf("expected verified diff printed to stderr when --repo has no --out-diff:\n%s", stderr.String())
	}

	// 3. Verify `ax swarm metrics` shows total USD, avg USD/swarm, and USD/passing-swarm.
	stdout.Reset()
	stderr.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "metrics", nil, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm metrics: %v", err)
	}
	metricsText := stdout.String()
	for _, want := range []string{"Cost (USD):", "/swarm", "/passing-swarm", "TOTAL_USD", "AVG_USD", "Escalations:"} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("metrics human output missing %q:\n%s", want, metricsText)
		}
	}

	stdout.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "metrics", []string{"--json"}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm metrics --json: %v", err)
	}
	var fleet swarmFleetMetricsJSON
	if err := json.Unmarshal(stdout.Bytes(), &fleet); err != nil {
		t.Fatalf("unmarshal fleet metrics: %v", err)
	}
	if fleet.TotalSwarms != 2 || fleet.Succeeded != 2 || fleet.TotalCostUSD <= 0 || fleet.AvgCostUSD <= 0 || fleet.CostPerPassingUSD <= 0 || fleet.Escalated != 1 {
		t.Fatalf("unexpected fleet cost/escalation metrics: %+v", fleet)
	}

	// 4. Verify CLI rejects --ref without --repo and negative --budget-usd.
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{"--ref", "main", "--prompt", "x"}, &stdout, &stderr); err == nil {
		t.Fatal("expected error for --ref without --repo")
	}
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{"--budget-usd", "-1", "--prompt", "x"}, &stdout, &stderr); err == nil {
		t.Fatal("expected error for negative --budget-usd")
	}
}

func TestSwarmCLILiveOracleStreamFlag(t *testing.T) {
	var (
		mu       sync.Mutex
		captured *v1alpha1.CreateSwarmRequest
	)
	svc := swarmservice.New(swarmservice.Options{
		Store:       swarmservice.NewMemorySwarmStore(),
		TempBaseDir: t.TempDir(),
		BackendFactory: func(_ context.Context, _ string, req *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			mu.Lock()
			captured = req
			mu.Unlock()
			return cliMockBackend{fn: func(_ context.Context, _ orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				return orchestrator.WorkerResult{Summary: "ok", Tokens: 5}, nil
			}}, nil, nil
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
	sc := v1alpha1.NewSwarmServiceClient(conn)

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "PROMPT.md"), []byte("implement"), 0o644); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--dir", dir,
		"--mode", "tournament",
		"--live-oracle-stream=false",
		"--with-test-writer=false",
		"--with-spec-auditor=false",
		"--watch=false",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm run --live-oracle-stream=false: %v", err)
	}

	var gotReq *v1alpha1.CreateSwarmRequest
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		gotReq = captured
		mu.Unlock()
		if gotReq != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if gotReq == nil || gotReq.WithLiveOracleStream == nil || gotReq.GetWithLiveOracleStream() {
		t.Fatalf("expected WithLiveOracleStream=false in CreateSwarmRequest, got %+v", gotReq)
	}
}

func TestSwarmCLIPlanZeroNetwork(t *testing.T) {
	// 1. Small 4-file repo -> light-tournament (and single with --prefer-fast).
	smallDir := t.TempDir()
	for name, body := range map[string]string{
		"go.mod":     "module example.com/small\n\ngo 1.22\n",
		"storage.go": "package small\n\nimport \"errors\"\n\nvar ErrNotImplemented = errors.New(\"not implemented\")\n\nfunc Set() error { return ErrNotImplemented }\n",
		"wal.go":     "package small\n\nfunc Append() error { return ErrNotImplemented }\n",
		"ttl.go":     "package small\n\nfunc Expire() error { return ErrNotImplemented }\n",
		"api.go":     "package small\n\nfunc Serve() error { return ErrNotImplemented }\n",
		"PROMPT.md":  "Implement a concurrent KV store with WAL and TTL.",
	} {
		if err := os.WriteFile(filepath.Join(smallDir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	var stdout, stderr bytes.Buffer
	// Pass nil SwarmServiceClient to guarantee zero network/RPC calls.
	if err := executeSwarmSubcommand(context.Background(), nil, v1alpha1.DefaultAtespace, "plan", []string{
		"--dir", smallDir,
	}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm plan small: %v", err)
	}
	out := stdout.String()
	for _, want := range []string{"Strategy:", "tournament", "light-tournament", "Workers:", "2 (rounds=1)", "Estimated USD:", "Reason:"} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected %q in ax swarm plan output:\n%s", want, out)
		}
	}

	stdout.Reset()
	if err := executeSwarmSubcommand(context.Background(), nil, v1alpha1.DefaultAtespace, "plan", []string{
		"--dir", smallDir,
		"--prefer-fast",
		"--json",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm plan --prefer-fast --json: %v", err)
	}
	var fastPlan orchestrator.RepoPlan
	if err := json.Unmarshal(stdout.Bytes(), &fastPlan); err != nil {
		t.Fatalf("unmarshal plan JSON: %v\n%s", err, stdout.String())
	}
	if fastPlan.Strategy != orchestrator.StrategySingle || fastPlan.Profile != orchestrator.ProfileSingleFast {
		t.Fatalf("got %+v, want single/single-fast", fastPlan)
	}

	// 2. 4-package decoupled pipeline repos:
	//    - Compact ~12 KB stays on light-tournament while printing full Package Graph.
	//    - Large ~25 KB (> 20 KB) auto-routes to multi-pkg-collab (and full-tournament with --multipkg-collab=false).
	makeMultiDir := func(padBytes int) string {
		dir := t.TempDir()
		pad := "// " + strings.Repeat("p", padBytes) + "\n"
		for rel, body := range map[string]string{
			"go.mod": "module example.com/pipe\n\ngo 1.22\n",
			"pkg/contract/contract.go": `package contract
import "errors"
` + pad + `var ErrNotImplemented = errors.New("not implemented")
type Record struct { ID string }
type Stage interface { Process(Record) (Record, error) }
`,
			"pkg/ingest/ingest.go": `package ingest
import "example.com/pipe/pkg/contract"
` + pad + `func Read() (contract.Record, error) { return contract.Record{}, contract.ErrNotImplemented }
`,
			"pkg/transform/transform.go": `package transform
import "example.com/pipe/pkg/contract"
` + pad + `func Transform(r contract.Record) (contract.Record, error) { return r, contract.ErrNotImplemented }
`,
			"pkg/sink/sink.go": `package sink
import "example.com/pipe/pkg/contract"
` + pad + `func Write(r contract.Record) error { return contract.ErrNotImplemented }
`,
			"pkg/engine/engine.go": `package engine
import "example.com/pipe/pkg/contract"
` + pad + `func Run(s contract.Stage) error { return contract.ErrNotImplemented }
`,
		} {
			p := filepath.Join(dir, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}

	compactMultiDir := makeMultiDir(2200)
	stdout.Reset()
	if err := executeSwarmSubcommand(context.Background(), nil, v1alpha1.DefaultAtespace, "plan", []string{
		"--dir", compactMultiDir,
		"--prompt", "Implement the 4 pipeline packages.",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm plan compact multi-pkg: %v", err)
	}
	if !strings.Contains(stdout.String(), "Profile:          light-tournament") || !strings.Contains(stdout.String(), "Package Graph:") {
		t.Fatalf("expected light-tournament + full Package Graph for 12KB 4-pkg repo, got:\n%s", stdout.String())
	}

	stdout.Reset()
	if err := executeSwarmSubcommand(context.Background(), nil, v1alpha1.DefaultAtespace, "plan", []string{
		"--dir", compactMultiDir,
		"--prompt", "Implement the 4 pipeline packages.",
		"--multipkg-collab=true",
		"--json",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm plan compact --multipkg-collab=true: %v", err)
	}
	var forcedMultiPlan orchestrator.RepoPlan
	if err := json.Unmarshal(stdout.Bytes(), &forcedMultiPlan); err != nil {
		t.Fatalf("unmarshal forcedMultiPlan JSON: %v", err)
	}
	if forcedMultiPlan.Strategy != orchestrator.StrategyCollab || forcedMultiPlan.Profile != orchestrator.ProfileMultiPkgCollab {
		t.Fatalf("got %+v, want collab/multi-pkg-collab when explicitly overridden", forcedMultiPlan)
	}

	multiDir := makeMultiDir(4800)
	stdout.Reset()
	if err := executeSwarmSubcommand(context.Background(), nil, v1alpha1.DefaultAtespace, "plan", []string{
		"--dir", multiDir,
		"--prompt", "Implement the 4 pipeline packages.",
		"--json",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm plan multi-pkg: %v", err)
	}
	var multiPlan orchestrator.RepoPlan
	if err := json.Unmarshal(stdout.Bytes(), &multiPlan); err != nil {
		t.Fatalf("unmarshal multiPlan JSON: %v", err)
	}
	if multiPlan.Strategy != orchestrator.StrategyCollab || multiPlan.Profile != orchestrator.ProfileMultiPkgCollab || multiPlan.Workers != 4 {
		t.Fatalf("got %+v, want collab/multi-pkg-collab/4", multiPlan)
	}

	stdout.Reset()
	if err := executeSwarmSubcommand(context.Background(), nil, v1alpha1.DefaultAtespace, "plan", []string{
		"--dir", multiDir,
		"--prompt", "Implement the 4 pipeline packages.",
		"--multipkg-collab=false",
		"--json",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm plan --multipkg-collab=false: %v", err)
	}
	var tourneyPlan orchestrator.RepoPlan
	if err := json.Unmarshal(stdout.Bytes(), &tourneyPlan); err != nil {
		t.Fatalf("unmarshal tourneyPlan JSON: %v", err)
	}
	if tourneyPlan.Strategy != orchestrator.StrategyTournament || tourneyPlan.Profile != orchestrator.ProfileFullTournament {
		t.Fatalf("got %+v, want tournament/full-tournament", tourneyPlan)
	}
}

func TestSwarmCLIContinueEndToEnd(t *testing.T) {
	router := mcp.NewSwarmBoardRouter(mcp.SwarmBoardRouterOptions{})
	t.Cleanup(func() { _ = router.Close() })

	var (
		mu             sync.Mutex
		sawChildPrompt string
	)
	svc := swarmservice.New(swarmservice.Options{
		Store:       swarmservice.NewMemorySwarmStore(),
		BoardRouter: router,
		TempBaseDir: t.TempDir(),
		BackendFactory: func(_ context.Context, swarmID string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return cliMockBackend{fn: func(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				if swarmID == "cli-parent-1" {
					switch task.WorkerID {
					case "coordinator":
						return orchestrator.WorkerResult{
							Summary: `{"tasks":[{"id":"w1","files":["part1.go"],"contract":"fix Part1"},{"id":"w2","files":["part2.go"],"contract":"fix Part2"}]}`,
							Tokens:  40,
						}, nil
					case "w1":
						if err := os.WriteFile(filepath.Join(task.WorkDir, "part1.go"), []byte("package two\n\nfunc Part1() int { return 10 }\n"), 0o644); err != nil {
							return orchestrator.WorkerResult{}, err
						}
						if task.BoardURL != "" {
							_, _ = mcp.NewClient(task.BoardURL, task.Token, task.WorkerID).Post(ctx, board.KindFinding, "@all", "Part1 done; Part2 still returns 0")
						}
						return orchestrator.WorkerResult{Summary: "fixed Part1", Tokens: 120}, nil
					default:
						return orchestrator.WorkerResult{Error: "w2 failed"}, os.ErrPermission
					}
				}
				mu.Lock()
				sawChildPrompt = task.Prompt
				mu.Unlock()
				// Verify Part1 fix from parent is already applied.
				p1, err := os.ReadFile(filepath.Join(task.WorkDir, "part1.go"))
				if err != nil || !strings.Contains(string(p1), "return 10") {
					return orchestrator.WorkerResult{}, os.ErrNotExist
				}
				if err := os.WriteFile(filepath.Join(task.WorkDir, "part2.go"), []byte("package two\n\nfunc Part2() int { return 20 }\n"), 0o644); err != nil {
					return orchestrator.WorkerResult{}, err
				}
				return orchestrator.WorkerResult{Summary: "fixed Part2", Tokens: 150}, nil
			}}, nil, nil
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
	sc := v1alpha1.NewSwarmServiceClient(conn)

	taskDir := t.TempDir()
	for name, body := range map[string]string{
		"go.mod":      "module example.com/two\n\ngo 1.22\n",
		"part1.go":    "package two\n\nfunc Part1() int { return 0 }\n",
		"part2.go":    "package two\n\nfunc Part2() int { return 0 }\n",
		"two_test.go": "package two\n\nimport \"testing\"\n\nfunc TestTwo(t *testing.T) {\n\tif Part1()+Part2() != 30 {\n\t\tt.Fatalf(\"got %d\", Part1()+Part2())\n\t}\n}\n",
		"PROMPT.md":   "Make Part1 return 10 and Part2 return 20.",
	} {
		if err := os.WriteFile(filepath.Join(taskDir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	// Run parent with --apply=false so taskDir stays at the original starter baseline.
	var stdout, stderr bytes.Buffer
	err = executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--id", "cli-parent-1",
		"--dir", taskDir,
		"--mode", "collab",
		"--workers", "2",
		"--max-retries", "0",
		"--with-test-writer=false",
		"--with-spec-auditor=false",
		"--apply=false",
	}, &stdout, &stderr)
	if err == nil {
		t.Fatalf("expected parent run to fail with partial progress; stdout=%s", stdout.String())
	}

	// Continue parent via CLI with overrides, --out-diff, and --dir apply.
	stdout.Reset()
	stderr.Reset()
	diffPath := filepath.Join(t.TempDir(), "cumulative.patch")
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "continue", []string{
		"cli-parent-1",
		"--id", "cli-child-1",
		"--mode", "single",
		"--prompt", "Fix Part2 to return 20.",
		"--escalation-model", "agy/gemini-3.1-pro-low",
		"--budget-usd", "2.00",
		"--wall-budget", "120s",
		"--dir", taskDir,
		"--out-diff", diffPath,
	}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm continue failed: %v\nstderr:\n%s", err, stderr.String())
	}

	var runSummary swarmRunJSON
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &runSummary); err != nil {
		t.Fatalf("unmarshal continue JSON: %v\nstdout=%s", err, stdout.String())
	}
	if runSummary.SwarmID != "cli-child-1" || runSummary.ParentSwarmID != "cli-parent-1" || runSummary.State != "Succeeded" {
		t.Fatalf("unexpected continue summary: %+v", runSummary)
	}

	mu.Lock()
	gotPrompt := sawChildPrompt
	mu.Unlock()
	if !strings.Contains(gotPrompt, "Part1 done; Part2 still returns 0") || !strings.Contains(gotPrompt, "Fix Part2 to return 20.") {
		t.Fatalf("child prompt missing board finding or follow-up:\n%s", gotPrompt)
	}

	diffBytes, err := os.ReadFile(diffPath)
	if err != nil {
		t.Fatalf("read --out-diff: %v", err)
	}
	if !strings.Contains(string(diffBytes), "return 10") || !strings.Contains(string(diffBytes), "return 20") {
		t.Fatalf("expected cumulative diff in --out-diff, got:\n%s", string(diffBytes))
	}

	// Verify cumulative diff applied cleanly to taskDir and `go test ./...` passes!
	cmd := exec.CommandContext(ctx, "go", "test", "./...")
	cmd.Dir = taskDir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go test in continued dir failed: %v\n%s", err, string(out))
	}

	// Verify `ax swarm get cli-child-1` displays Parent Swarm.
	stdout.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "get", []string{"cli-child-1"}, &stdout, &stderr); err != nil {
		t.Fatalf("ax swarm get cli-child-1: %v", err)
	}
	if !strings.Contains(stdout.String(), "Parent Swarm:     cli-parent-1") {
		t.Fatalf("expected Parent Swarm line in ax swarm get output:\n%s", stdout.String())
	}
}
