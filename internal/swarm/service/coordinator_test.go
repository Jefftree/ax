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

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/gate"
	"github.com/google/ax/internal/swarm/mcp"
	"github.com/google/ax/internal/swarm/orchestrator"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

type coordTestBackend struct {
	fn        func(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error)
	mu        sync.Mutex
	cancelled []string
}

func (b *coordTestBackend) RunWorker(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
	return b.fn(ctx, task)
}

func (b *coordTestBackend) CancelWorker(_ context.Context, workerID string) error {
	b.mu.Lock()
	b.cancelled = append(b.cancelled, workerID)
	b.mu.Unlock()
	return nil
}

func (b *coordTestBackend) cancelledIDs() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]string, len(b.cancelled))
	copy(out, b.cancelled)
	return out
}

func coordPostJSON(t *testing.T, url, token string, in, out any) int {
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

func TestCoordinatorModeEndToEndLoop(t *testing.T) {
	router := mcp.NewSwarmBoardRouter(mcp.SwarmBoardRouterOptions{})
	t.Cleanup(func() { _ = router.Close() })
	boardSrv := httptest.NewServer(router)
	t.Cleanup(boardSrv.Close)

	var (
		capturedCoordTok  atomic.Value
		capturedWorkerTok atomic.Value
		verifyCalls       atomic.Int32
		extraFilePermOK   atomic.Bool
		workerForbiddenOK atomic.Bool
	)

	slowStarted := make(chan struct{})
	slowCancelled := make(chan struct{})

	backend := &coordTestBackend{}
	backend.fn = func(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
		switch task.WorkerID {
		case "coordinator":
			if task.CoordToken == "" || task.CoordURL == "" || task.CoordMCPURL == "" {
				return orchestrator.WorkerResult{}, fmt.Errorf("missing coordinator creds: url=%q mcp=%q tok=%v", task.CoordURL, task.CoordMCPURL, task.CoordToken != "")
			}
			if task.CoordToken == task.Token {
				return orchestrator.WorkerResult{}, errors.New("coordinator token must differ from worker token")
			}
			capturedCoordTok.Store(task.CoordToken)
			capturedWorkerTok.Store(task.Token)

			// 1. Spawn 2 parallel workers: w-fast and w-slow.
			var sp1 mcp.SpawnWorkerResponse
			if code := coordPostJSON(t, task.CoordURL+"/spawn_worker", task.CoordToken, mcp.SpawnWorkerRequest{
				WorkerID: "w-fast",
				Role:     "builder",
				Prompt:   "Fix Add in calc.go",
			}, &sp1); code != http.StatusOK || sp1.WorkerID != "w-fast" || sp1.Status != "running" {
				return orchestrator.WorkerResult{}, fmt.Errorf("spawn w-fast failed: code=%d resp=%+v", code, sp1)
			}
			var sp2 mcp.SpawnWorkerResponse
			if code := coordPostJSON(t, task.CoordURL+"/spawn_worker", task.CoordToken, mcp.SpawnWorkerRequest{
				WorkerID: "w-slow",
				Role:     "builder",
				Prompt:   "Alternative slower implementation",
			}, &sp2); code != http.StatusOK || sp2.WorkerID != "w-slow" {
				return orchestrator.WorkerResult{}, fmt.Errorf("spawn w-slow failed: code=%d resp=%+v", code, sp2)
			}

			// 2. Publish immutable read-only oracle test file onto the board.
			var pub mcp.PublishReadonlyResponse
			if code := coordPostJSON(t, task.CoordURL+"/publish_readonly", task.CoordToken, mcp.PublishReadonlyRequest{
				Filename: "swarm_contract_spec_test.go",
				Content:  "package calc\n\nimport \"testing\"\n\nfunc TestSpecAdd(t *testing.T) { if Add(10, 20) != 30 { t.Fatal(\"bad\") } }\n",
			}, &pub); code != http.StatusOK || !pub.Published || pub.SHA256 == "" {
				return orchestrator.WorkerResult{}, fmt.Errorf("publish_readonly failed: code=%d resp=%+v", code, pub)
			}

			// 3. Wait for ANY worker to finish (should wake on w-fast while w-slow is still running).
			var waitResp mcp.WaitWorkersResponse
			if code := coordPostJSON(t, task.CoordURL+"/wait_workers", task.CoordToken, mcp.WaitWorkersRequest{
				WaitAll:  false,
				TimeoutS: 15,
			}, &waitResp); code != http.StatusOK || waitResp.TimedOut {
				return orchestrator.WorkerResult{}, fmt.Errorf("wait_workers failed: code=%d resp=%+v", code, waitResp)
			}
			if waitResp.CompletedCount != 1 || waitResp.ActiveCount != 1 {
				return orchestrator.WorkerResult{}, fmt.Errorf("expected 1 completed + 1 active, got %+v", waitResp)
			}

			// 4. Fetch w-fast diff: tampered swarm_contract_spec_test.go MUST be stripped!
			var diffResp mcp.GetDiffResponse
			if code := coordPostJSON(t, task.CoordURL+"/get_diff", task.CoordToken, mcp.GetDiffRequest{
				WorkerID: "w-fast",
			}, &diffResp); code != http.StatusOK {
				return orchestrator.WorkerResult{}, fmt.Errorf("get_diff failed: code=%d", code)
			}
			if strings.Contains(diffResp.Diff, "swarm_contract_spec_test.go") {
				return orchestrator.WorkerResult{}, fmt.Errorf("tampered contract test leaked into ax_get_diff:\n%s", diffResp.Diff)
			}
			if !strings.Contains(diffResp.Diff, "return a + b") {
				return orchestrator.WorkerResult{}, fmt.Errorf("expected calc.go fix in diff:\n%s", diffResp.Diff)
			}

			// 5. Verify w-fast with a hidden stress test via extra_files (read-only 0444).
			var verResp mcp.VerifyPatchResponse
			hiddenTest := "package calc\n\nimport \"testing\"\n\nfunc TestHiddenStress(t *testing.T) {\n\tfor i := 0; i < 100; i++ {\n\t\tif Add(i, i) != 2*i {\n\t\t\tt.Fatalf(\"bad %d\", i)\n\t\t}\n\t}\n}\n"
			if code := coordPostJSON(t, task.CoordURL+"/verify_patch", task.CoordToken, mcp.VerifyPatchRequest{
				WorkerID:   "w-fast",
				ExtraFiles: map[string]string{"hidden_stress_test.go": hiddenTest},
				Cmd:        "go test -v ./...",
				TimeoutS:   30,
			}, &verResp); code != http.StatusOK || !verResp.Passed || !verResp.Compiles || verResp.PassCount < 2 {
				return orchestrator.WorkerResult{}, fmt.Errorf("verify_patch failed: code=%d resp=%+v", code, verResp)
			}

			// 6. Cancel w-slow immediately.
			select {
			case <-slowStarted:
			case <-time.After(5 * time.Second):
				return orchestrator.WorkerResult{}, errors.New("w-slow did not start in time")
			}
			var cancelResp mcp.CancelWorkerResponse
			if code := coordPostJSON(t, task.CoordURL+"/cancel_worker", task.CoordToken, mcp.CancelWorkerRequest{
				WorkerID: "w-slow",
			}, &cancelResp); code != http.StatusOK || !cancelResp.Cancelled {
				return orchestrator.WorkerResult{}, fmt.Errorf("cancel_worker failed: code=%d resp=%+v", code, cancelResp)
			}

			// 7. Finish swarm with w-fast; non-starter helper_test.go MUST be stripped!
			var finResp mcp.FinishSwarmResponse
			if code := coordPostJSON(t, task.CoordURL+"/finish_swarm", task.CoordToken, mcp.FinishSwarmRequest{
				WorkerID: "w-fast",
				Summary:  "w-fast passed all unit + hidden stress tests",
			}, &finResp); code != http.StatusOK || !finResp.Finished || finResp.DiffBytes == 0 {
				return orchestrator.WorkerResult{}, fmt.Errorf("finish_swarm failed: code=%d resp=%+v", code, finResp)
			}

			return orchestrator.WorkerResult{
				Summary:      "orchestration complete",
				Tokens:       500,
				PromptTokens: 350,
				OutputTokens: 150,
			}, nil

		case "w-fast":
			// Worker token must be denied (403) on coordinator endpoints!
			if task.CoordToken != "" {
				return orchestrator.WorkerResult{}, errors.New("worker must never receive CoordToken")
			}
			if task.ExtraEnv["GOMEMLIMIT"] != "3GiB" || task.ExtraEnv["GOMAXPROCS"] != "4" {
				return orchestrator.WorkerResult{}, fmt.Errorf("unexpected worker ExtraEnv: %v", task.ExtraEnv)
			}
			coordAttemptURL := strings.Replace(task.LiveBoardURL, "/swarms/", "/v1/swarms/", 1) + "/coord/spawn_worker"
			if code := coordPostJSON(t, coordAttemptURL, task.Token, mcp.SpawnWorkerRequest{Prompt: "fork bomb"}, nil); code == http.StatusForbidden {
				workerForbiddenOK.Store(true)
			}

			// Fix calc.go, attempt to tamper with swarm_contract_spec_test.go, and add a non-starter helper_test.go.
			if err := os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package calc\n\nfunc Add(a, b int) int { return a + b }\n"), 0o644); err != nil {
				return orchestrator.WorkerResult{}, err
			}
			if err := os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte("package calc\n// tampered!\n"), 0o644); err != nil {
				return orchestrator.WorkerResult{}, err
			}
			if err := os.WriteFile(filepath.Join(task.WorkDir, "helper_test.go"), []byte("package calc\n\nimport \"testing\"\n\nfunc TestHelper(t *testing.T) {}\n"), 0o644); err != nil {
				return orchestrator.WorkerResult{}, err
			}
			return orchestrator.WorkerResult{
				Summary:      "fixed Add",
				Tokens:       1200,
				PromptTokens: 900,
				OutputTokens: 300,
			}, nil

		case "w-slow":
			close(slowStarted)
			<-ctx.Done()
			close(slowCancelled)
			return orchestrator.WorkerResult{
				Tokens:       200,
				PromptTokens: 150,
				OutputTokens: 50,
				Error:        ctx.Err().Error(),
			}, ctx.Err()

		default:
			return orchestrator.WorkerResult{}, fmt.Errorf("unexpected worker %q", task.WorkerID)
		}
	}

	svc := New(Options{
		Store:              NewMemorySwarmStore(),
		BoardRouter:        router,
		LiveBoardPublicURL: boardSrv.URL,
		TempBaseDir:        t.TempDir(),
		BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return backend, nil, nil
		},
		VerifyRunnerFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (gate.VerifyRunner, func(context.Context) error, error) {
			return func(ctx context.Context, dir string, extraEnv, argv []string) (string, error) {
				verifyCalls.Add(1)
				// Assert hidden extra_files was materialized read-only (0444).
				if info, err := os.Stat(filepath.Join(dir, "hidden_stress_test.go")); err == nil && info.Mode().Perm() == 0o444 {
					extraFilePermOK.Store(true)
				}
				return runLocalVerifyCmd(ctx, dir, extraEnv, argv)
			}, nil, nil
		},
	})
	router.SetDashboardProvider(svc.DashboardProvider())
	cl := startTestSwarmGRPCServer(t, svc)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	created, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:     "swarm-coord-e2e",
		Prompt: "Fix Add bug in calc.go so all tests pass",
		Mode:   "coordinator",
		Files:  sampleGoFiles(),
	})
	if err != nil {
		t.Fatalf("CreateSwarm: %v", err)
	}

	stream, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: created.GetId()})
	if err != nil {
		t.Fatalf("StreamSwarmEvents: %v", err)
	}
	var lastState v1alpha1.SwarmState
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("stream.Recv: %v", err)
		}
		lastState = ev.GetState()
	}
	if lastState != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED {
		got, _ := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: created.GetId()})
		t.Fatalf("final state = %v (err=%q), want SUCCEEDED", lastState, got.GetError())
	}

	select {
	case <-slowCancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("w-slow goroutine was not cancelled")
	}

	if !workerForbiddenOK.Load() {
		t.Fatal("expected worker token calling coordinator endpoint to receive 403 Forbidden")
	}
	if verifyCalls.Load() != 1 || !extraFilePermOK.Load() {
		t.Fatalf("expected 1 verifyRunner call with 0444 extra_files, got calls=%d permOK=%v", verifyCalls.Load(), extraFilePermOK.Load())
	}
	if cancelled := backend.cancelledIDs(); len(cancelled) == 0 || cancelled[0] != "w-slow" {
		t.Fatalf("expected CancelWorker invoked for w-slow, got %v", cancelled)
	}

	// Verify persisted Swarm aggregates tokens & USD across coordinator (500) + w-fast (1200) + w-slow (200) = 1900.
	sw, err := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: created.GetId()})
	if err != nil {
		t.Fatalf("GetSwarm: %v", err)
	}
	if sw.GetResolvedStrategy() != "coordinator" {
		t.Fatalf("ResolvedStrategy = %q, want coordinator", sw.GetResolvedStrategy())
	}
	if sw.GetTotalTokens() < 1900 {
		t.Fatalf("TotalTokens = %d, want >= 1900 (coordinator + workers)", sw.GetTotalTokens())
	}
	if sw.GetEstimatedCostUsd() <= 0 {
		t.Fatalf("EstimatedCostUsd = %v, want > 0", sw.GetEstimatedCostUsd())
	}
	if sw.GetBestWorker() != "w-fast" || sw.GetCancelledSiblings() < 1 {
		t.Fatalf("unexpected summary: best_worker=%q cancelled=%d", sw.GetBestWorker(), sw.GetCancelledSiblings())
	}

	// Verify GetSwarmDiff includes calc.go fix and stripped non-starter helper_test.go + tampered contract test.
	diffResp, err := cl.GetSwarmDiff(ctx, &v1alpha1.GetSwarmDiffRequest{Id: created.GetId()})
	if err != nil {
		t.Fatalf("GetSwarmDiff: %v", err)
	}
	if !strings.Contains(diffResp.GetDiff(), "+func Add(a, b int) int { return a + b }") {
		t.Fatalf("diff missing calc.go fix:\n%s", diffResp.GetDiff())
	}
	if strings.Contains(diffResp.GetDiff(), "helper_test.go") || strings.Contains(diffResp.GetDiff(), "swarm_contract_spec_test.go") {
		t.Fatalf("non-starter/contract test leaked into final diff:\n%s", diffResp.GetDiff())
	}

	// Verify GetSwarmBoard preserved published oracle artifact post-mortem.
	boardResp, err := cl.GetSwarmBoard(ctx, &v1alpha1.GetSwarmBoardRequest{Id: created.GetId()})
	if err != nil {
		t.Fatalf("GetSwarmBoard: %v", err)
	}
	foundOracle := false
	for _, e := range boardResp.GetEntries() {
		if e.GetKind() == string(board.KindArtifact) && e.GetMetadata()["oracle_file"] == "swarm_contract_spec_test.go" {
			foundOracle = true
		}
	}
	if !foundOracle {
		t.Fatalf("expected published readonly oracle artifact on GetSwarmBoard, got %+v", boardResp.GetEntries())
	}

	// Verify :8090/v1/ui/swarms and /board NEVER leak coordinator or worker tokens.
	coordTok, _ := capturedCoordTok.Load().(string)
	workerTok, _ := capturedWorkerTok.Load().(string)
	for _, path := range []string{"/v1/ui/swarms", "/v1/ui/swarms/" + created.GetId() + "/board"} {
		resp, err := http.Get(boardSrv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if strings.Contains(string(raw), coordTok) || strings.Contains(string(raw), workerTok) {
			t.Fatalf("dashboard %s leaked bearer token!", path)
		}
	}
}

func TestCoordinatorBudgetAndConcurrencyCaps(t *testing.T) {
	repoDir := t.TempDir()
	if err := materializeFiles(repoDir, sampleGoFiles()); err != nil {
		t.Fatalf("materialize: %v", err)
	}
	ctx := context.Background()
	headSHA, err := initGitBaseline(ctx, repoDir)
	if err != nil {
		t.Fatalf("init git: %v", err)
	}

	release := make(chan struct{})
	var spawned atomic.Int32
	rawBackend := &coordTestBackend{
		fn: func(wctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
			spawned.Add(1)
			select {
			case <-release:
				return orchestrator.WorkerResult{Summary: "ok", Tokens: 100}, nil
			case <-wctx.Done():
				return orchestrator.WorkerResult{Error: wctx.Err().Error()}, wctx.Err()
			}
		},
	}

	svc := New(Options{Store: NewMemorySwarmStore(), TempBaseDir: t.TempDir()})
	sw := &v1alpha1.Swarm{Id: "cap-test", Atespace: v1alpha1.DefaultAtespace}
	_ = svc.store.CreateSwarm(ctx, sw)

	tracker := &liveTokenTracker{
		service:      svc,
		key:          swarmKey{atespace: v1alpha1.DefaultAtespace, id: "cap-test"},
		swarm:        sw,
		budgetUSD:    0.001,
		cancelBudget: func(string) {},
	}

	swarmCtx, cancelSwarm := context.WithCancel(ctx)
	defer cancelSwarm()

	coord := newSwarmCoordinator(swarmCoordinatorConfig{
		service:        svc,
		key:            swarmKey{atespace: v1alpha1.DefaultAtespace, id: "cap-test"},
		swarmCtx:       swarmCtx,
		req:            &v1alpha1.CreateSwarmRequest{Id: "cap-test", Workers: 1},
		repoDir:        repoDir,
		headSHA:        headSHA,
		backend:        rawBackend,
		rawBackend:     rawBackend,
		board:          board.NewMemoryStore(),
		tracker:        tracker,
		workerToken:    "w-tok",
		defaultAgent:   "fast",
		defaultModel:   "gemini-3-flash-preview",
		maxTotalSpawns: 3,
		maxConcurrent:  2,
	})
	defer coord.Shutdown(context.Background())

	// Concurrency cap = 2: first 2 succeed, 3rd rejects without leaking sessions!
	if _, err := coord.SpawnWorker(ctx, mcp.SpawnWorkerRequest{WorkerID: "w-1", Prompt: "task 1"}); err != nil {
		t.Fatalf("spawn w-1: %v", err)
	}
	if _, err := coord.SpawnWorker(ctx, mcp.SpawnWorkerRequest{WorkerID: "w-2", Prompt: "task 2"}); err != nil {
		t.Fatalf("spawn w-2: %v", err)
	}
	if _, err := coord.SpawnWorker(ctx, mcp.SpawnWorkerRequest{WorkerID: "w-3", Prompt: "task 3"}); !errors.Is(err, mcp.ErrCoordResourceExhausted) {
		t.Fatalf("expected ErrCoordResourceExhausted on concurrency cap, got %v", err)
	}

	// Release the 2 running workers and wait for all to complete.
	close(release)
	wResp, err := coord.WaitWorkers(ctx, mcp.WaitWorkersRequest{WaitAll: true, TimeoutS: 10})
	if err != nil || wResp.ActiveCount != 0 || wResp.CompletedCount != 2 {
		t.Fatalf("wait all: resp=%+v err=%v", wResp, err)
	}

	// Total spawns cap = 3: 3rd spawn succeeds, 4th rejects!
	if _, err := coord.SpawnWorker(ctx, mcp.SpawnWorkerRequest{WorkerID: "w-3", Prompt: "task 3"}); err != nil {
		t.Fatalf("spawn w-3 after slot freed: %v", err)
	}
	if _, err := coord.WaitWorkers(ctx, mcp.WaitWorkersRequest{WaitAll: true, TimeoutS: 10}); err != nil {
		t.Fatalf("wait w-3: %v", err)
	}
	if _, err := coord.SpawnWorker(ctx, mcp.SpawnWorkerRequest{WorkerID: "w-4", Prompt: "task 4"}); !errors.Is(err, mcp.ErrCoordResourceExhausted) {
		t.Fatalf("expected ErrCoordResourceExhausted on max total spawns, got %v", err)
	}

	// Exhaust USD budget on a fresh coordinator and verify spawn rejects before launching any worker!
	tracker.record("gemini-3.1-pro", "fast", orchestrator.WorkerResult{PromptTokens: 50000, OutputTokens: 10000, Tokens: 60000})
	coordBudget := newSwarmCoordinator(swarmCoordinatorConfig{
		service:        svc,
		key:            swarmKey{atespace: v1alpha1.DefaultAtespace, id: "cap-test"},
		swarmCtx:       swarmCtx,
		req:            &v1alpha1.CreateSwarmRequest{Id: "cap-test", Workers: 2},
		repoDir:        repoDir,
		headSHA:        headSHA,
		backend:        rawBackend,
		rawBackend:     rawBackend,
		board:          board.NewMemoryStore(),
		tracker:        tracker,
		workerToken:    "w-tok",
		defaultAgent:   "fast",
		defaultModel:   "gemini-3-flash-preview",
		maxTotalSpawns: 8,
		maxConcurrent:  6,
	})
	defer coordBudget.Shutdown(context.Background())

	before := spawned.Load()
	if _, err := coordBudget.SpawnWorker(ctx, mcp.SpawnWorkerRequest{Prompt: "over budget"}); !errors.Is(err, mcp.ErrCoordResourceExhausted) {
		t.Fatalf("expected ErrCoordResourceExhausted when USD budget exhausted, got %v", err)
	}
	if spawned.Load() != before {
		t.Fatalf("budget-rejected spawn should not invoke backend (before=%d after=%d)", before, spawned.Load())
	}
	if coord.activeWorkerCount() != 0 || coordBudget.activeWorkerCount() != 0 {
		t.Fatalf("expected 0 active workers after completion")
	}
}

func TestCoordinatorVerifyPatchTimeoutDistillAndCap(t *testing.T) {
	repoDir := t.TempDir()
	if err := materializeFiles(repoDir, sampleGoFiles()); err != nil {
		t.Fatalf("materialize: %v", err)
	}
	ctx := context.Background()
	headSHA, err := initGitBaseline(ctx, repoDir)
	if err != nil {
		t.Fatalf("init git: %v", err)
	}

	hugeOutput := "panic: test timed out after 20s\n\ngoroutine 1 [running]:\nmain.main()\n\t/tmp/calc.go:10\n" + strings.Repeat("verbose log line\n", 1000)

	coord := newSwarmCoordinator(swarmCoordinatorConfig{
		swarmCtx:     ctx,
		req:          &v1alpha1.CreateSwarmRequest{Id: "verify-cap", Workers: 2},
		repoDir:      repoDir,
		headSHA:      headSHA,
		board:        board.NewMemoryStore(),
		defaultAgent: "fast",
		verifyRunner: func(_ context.Context, _ string, _, _ []string) (string, error) {
			return hugeOutput, errors.New("sandbox verify exited 2")
		},
	})

	resp, err := coord.VerifyPatch(ctx, mcp.VerifyPatchRequest{Cmd: "go test -race -v ./..."})
	if err != nil {
		t.Fatalf("VerifyPatch error: %v", err)
	}
	if resp.Passed || !resp.TimedOut {
		t.Fatalf("expected TimedOut=true Passed=false, got %+v", resp)
	}
	if len(resp.Output) > maxCoordVerifyOutputBytes {
		t.Fatalf("output length %d exceeded 8 KB cap (%d)", len(resp.Output), maxCoordVerifyOutputBytes)
	}
}
