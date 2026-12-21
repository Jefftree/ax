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
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/axbackend"
	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/mcp"
	swarmservice "github.com/google/ax/internal/swarm/service"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type cliMockBackend struct {
	fn func(ctx context.Context, task axbackend.WorkerTask) (axbackend.WorkerResult, error)
}

func (b cliMockBackend) RunWorker(ctx context.Context, task axbackend.WorkerTask) (axbackend.WorkerResult, error) {
	return b.fn(ctx, task)
}

func cliCoordPostJSON(t *testing.T, url, token string, in, out any) int {
	t.Helper()
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("new req: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post %s: %v", url, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", url, err)
	}
	if out != nil && resp.StatusCode < 300 && len(body) > 0 {
		if err := json.Unmarshal(body, out); err != nil {
			t.Fatalf("decode %s (%s): %v", url, string(body), err)
		}
	}
	return resp.StatusCode
}

func runCLISingleWorkerCoord(t *testing.T, task axbackend.WorkerTask, workerID, prompt string) (axbackend.WorkerResult, error) {
	t.Helper()
	var sp mcp.SpawnWorkerResponse
	if code := cliCoordPostJSON(t, task.CoordURL+"/spawn_worker", task.CoordToken, mcp.SpawnWorkerRequest{
		WorkerID: workerID,
		Role:     "builder",
		Prompt:   prompt,
	}, &sp); code != http.StatusOK {
		return axbackend.WorkerResult{}, errors.New("spawn_worker failed")
	}
	var wr mcp.WaitWorkersResponse
	if code := cliCoordPostJSON(t, task.CoordURL+"/wait_workers", task.CoordToken, mcp.WaitWorkersRequest{
		WorkerIDs: []string{workerID},
		WaitAll:   true,
		TimeoutS:  30,
	}, &wr); code != http.StatusOK || wr.TimedOut {
		return axbackend.WorkerResult{}, errors.New("wait_workers failed")
	}
	var fin mcp.FinishSwarmResponse
	if code := cliCoordPostJSON(t, task.CoordURL+"/finish_swarm", task.CoordToken, mcp.FinishSwarmRequest{
		WorkerID: workerID,
		Summary:  "verified " + workerID,
	}, &fin); code != http.StatusOK {
		return axbackend.WorkerResult{}, errors.New("finish_swarm failed")
	}
	return axbackend.WorkerResult{Summary: "coordinator finished"}, nil
}

func startTestSwarmCLI(t *testing.T, fn func(ctx context.Context, task axbackend.WorkerTask) (axbackend.WorkerResult, error)) v1alpha1.SwarmServiceClient {
	t.Helper()
	svc := swarmservice.New(swarmservice.Options{
		Store:       swarmservice.NewMemorySwarmStore(),
		TempBaseDir: t.TempDir(),
		BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (axbackend.WorkerBackend, func(context.Context) error, error) {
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
	sc := startTestSwarmCLI(t, func(ctx context.Context, task axbackend.WorkerTask) (axbackend.WorkerResult, error) {
		if task.WorkerID == "coordinator" {
			var pub mcp.PublishReadonlyResponse
			if code := cliCoordPostJSON(t, task.CoordURL+"/publish_readonly", task.CoordToken, mcp.PublishReadonlyRequest{
				Filename: "swarm_contract_spec_test.go",
				Content:  "package greeter\nimport \"testing\"\nfunc TestSpecGreet(t *testing.T) { if Greet(\"ax\") != \"hello ax\" { t.Fatal(\"bad\") } }\n",
			}, &pub); code != http.StatusOK {
				return axbackend.WorkerResult{}, errors.New("publish_readonly failed")
			}
			return runCLISingleWorkerCoord(t, task, "w1", "Fix Greet in greet.go")
		}
		if task.LiveBoardURL != "" && task.Token != "" {
			_, _ = mcp.NewClient(task.LiveBoardURL, task.Token, task.WorkerID).Post(ctx, board.KindFinding, "@all", "fixed Greet return prefix")
		}
		fixed := "package greeter\n\nfunc Greet(name string) string { return \"hello \" + name }\n"
		if err := os.WriteFile(filepath.Join(task.WorkDir, "greet.go"), []byte(fixed), 0o644); err != nil {
			return axbackend.WorkerResult{}, err
		}
		return axbackend.WorkerResult{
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
		"--mode", "coordinator",
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("ax swarm run: %v\nstderr:\n%s", err, stderr.String())
	}

	var summary swarmRunJSON
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &summary); err != nil {
		t.Fatalf("unmarshal run JSON %q: %v", stdout.String(), err)
	}
	if summary.SwarmID != "cli-swarm-1" || summary.Tokens != 850 || summary.NonCachedTokens != 700 || summary.Merged != 1 || summary.Strategy != swarmservice.StrategyCoordinator {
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
	sc := startTestSwarmCLI(t, func(ctx context.Context, _ axbackend.WorkerTask) (axbackend.WorkerResult, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return axbackend.WorkerResult{}, ctx.Err()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	taskDir := writeSampleTaskDir(t)
	var stdout, stderr bytes.Buffer
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--id", "cli-async-1",
		"--dir", taskDir,
		"--watch=false",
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

func TestAXSwarmCLIGitRepoOutDiffAndCostMetrics(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Build a local bare file:// git repo.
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

	sc := startTestSwarmCLI(t, func(_ context.Context, task axbackend.WorkerTask) (axbackend.WorkerResult, error) {
		if task.WorkerID == "coordinator" {
			return runCLISingleWorkerCoord(t, task, "w1", "Fix Greet in greet.go")
		}
		src := "package greeter\nfunc Greet(name string) string { return \"hello \" + name }\n"
		return axbackend.WorkerResult{Summary: "fixed Greet", Tokens: 200_000, PromptTokens: 150_000, OutputTokens: 50_000},
			os.WriteFile(filepath.Join(task.WorkDir, "greet.go"), []byte(src), 0o644)
	})

	// 1. Run with --repo + --ref + --out-diff (no --dir needed) + --budget-usd.
	outDiffPath := filepath.Join(t.TempDir(), "fix.diff")
	var stdout, stderr bytes.Buffer
	err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--id", "cli-repo-1",
		"--repo", "file://" + bare,
		"--ref", "main",
		"--prompt", "Fix Greet to return hello + name",
		"--workers", "2",
		"--agent", "agy",
		"--model", "gemini-3-flash-preview",
		"--budget-usd", "5.00",
		"--wall-budget", "300s",
		"--out-diff", outDiffPath,
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("ax swarm run --repo: %v\nstderr:\n%s", err, stderr.String())
	}

	var runOut swarmRunJSON
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &runOut); err != nil {
		t.Fatalf("unmarshal run JSON %q: %v", stdout.String(), err)
	}
	if runOut.EstimatedCostUSD <= 0 || runOut.Strategy != swarmservice.StrategyCoordinator {
		t.Fatalf("unexpected run JSON: %+v", runOut)
	}
	diffBytes, err := os.ReadFile(outDiffPath)
	if err != nil || !strings.Contains(string(diffBytes), `+func Greet(name string) string { return "hello " + name }`) {
		t.Fatalf("unexpected --out-diff file: err=%v content=%q", err, string(diffBytes))
	}
	if !strings.Contains(stderr.String(), "Est. Cost USD:") {
		t.Fatalf("stderr missing Est. Cost USD:\n%s", stderr.String())
	}

	// 2. Run with --repo and WITHOUT --out-diff: diff should be printed to stderr cleanly.
	stdout.Reset()
	stderr.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--id", "cli-repo-print-1",
		"--repo", "file://" + bare,
		"--prompt", "Fix Greet",
		"--model", "gemini-3-flash-preview",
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
	for _, want := range []string{"Cost (USD):", "/swarm", "/passing-swarm", "TOTAL_USD", "AVG_USD"} {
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
	if fleet.TotalSwarms != 2 || fleet.Succeeded != 2 || fleet.TotalCostUSD <= 0 || fleet.AvgCostUSD <= 0 || fleet.CostPerPassingUSD <= 0 {
		t.Fatalf("unexpected fleet cost metrics: %+v", fleet)
	}

	// 4. Verify CLI rejects --ref without --repo and negative --budget-usd.
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{"--ref", "main", "--prompt", "x"}, &stdout, &stderr); err == nil {
		t.Fatal("expected error for --ref without --repo")
	}
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{"--budget-usd", "-1", "--prompt", "x"}, &stdout, &stderr); err == nil {
		t.Fatal("expected error for negative --budget-usd")
	}
}

func TestSwarmCLIContinueEndToEnd(t *testing.T) {
	router := mcp.NewSwarmBoardRouter(mcp.SwarmBoardRouterOptions{})
	t.Cleanup(func() { _ = router.Close() })
	boardSrv := httptest.NewServer(router)
	t.Cleanup(boardSrv.Close)

	var (
		mu             sync.Mutex
		sawChildPrompt string
	)
	svc := swarmservice.New(swarmservice.Options{
		Store:              swarmservice.NewMemorySwarmStore(),
		BoardRouter:        router,
		LiveBoardPublicURL: boardSrv.URL,
		TempBaseDir:        t.TempDir(),
		BackendFactory: func(_ context.Context, swarmID string, _ *v1alpha1.CreateSwarmRequest) (axbackend.WorkerBackend, func(context.Context) error, error) {
			return cliMockBackend{fn: func(ctx context.Context, task axbackend.WorkerTask) (axbackend.WorkerResult, error) {
				if task.WorkerID == "coordinator" {
					if swarmID == "cli-child-1" {
						mu.Lock()
						sawChildPrompt = task.Prompt
						mu.Unlock()
					}
					return runCLISingleWorkerCoord(t, task, "w1", "work on "+swarmID)
				}
				if swarmID == "cli-parent-1" {
					if err := os.WriteFile(filepath.Join(task.WorkDir, "part1.go"), []byte("package two\n\nfunc Part1() int { return 10 }\n"), 0o644); err != nil {
						return axbackend.WorkerResult{}, err
					}
					if task.LiveBoardURL != "" {
						_, _ = mcp.NewClient(task.LiveBoardURL, task.Token, task.WorkerID).Post(ctx, board.KindFinding, "@all", "Part1 done; Part2 still returns 0")
					}
					return axbackend.WorkerResult{Summary: "fixed Part1", Tokens: 120}, nil
				}
				// Verify Part1 fix from parent is already applied.
				p1, err := os.ReadFile(filepath.Join(task.WorkDir, "part1.go"))
				if err != nil || !strings.Contains(string(p1), "return 10") {
					return axbackend.WorkerResult{}, os.ErrNotExist
				}
				if err := os.WriteFile(filepath.Join(task.WorkDir, "part2.go"), []byte("package two\n\nfunc Part2() int { return 20 }\n"), 0o644); err != nil {
					return axbackend.WorkerResult{}, err
				}
				return axbackend.WorkerResult{Summary: "fixed Part2", Tokens: 150}, nil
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
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--id", "cli-parent-1",
		"--dir", taskDir,
		"--workers", "2",
		"--apply=false",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("parent run failed: %v\nstderr:\n%s", err, stderr.String())
	}

	// Continue parent via CLI with overrides, --out-diff, and --dir apply.
	stdout.Reset()
	stderr.Reset()
	diffPath := filepath.Join(t.TempDir(), "cumulative.patch")
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "continue", []string{
		"cli-parent-1",
		"--id", "cli-child-1",
		"--mode", "coordinator",
		"--prompt", "Fix Part2 to return 20.",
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
