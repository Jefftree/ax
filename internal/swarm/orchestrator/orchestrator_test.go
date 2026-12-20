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

package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/mcp"
)

type funcBackend struct {
	fn func(ctx context.Context, task WorkerTask) (WorkerResult, error)
}

func (f funcBackend) RunWorker(ctx context.Context, task WorkerTask) (WorkerResult, error) {
	return f.fn(ctx, task)
}

func initGoRepo(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		full := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, args := range [][]string{
		{"init", "-b", "main"},
		{"config", "user.name", "test"},
		{"config", "user.email", "test@local"},
		{"add", "-A"},
		{"commit", "-m", "initial"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	return dir
}

func TestCollabMergeAndConflict(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/demo\n\ngo 1.22\n",
		"a.go":   "package demo\n\nfunc A() string { return \"old\" }\n",
		"b.go":   "package demo\n\nfunc B() string { return \"old\" }\n",
		"c.go":   "package demo\n\nfunc C() string { return \"old\" }\n",
		"demo_test.go": `package demo

import "testing"

func TestDemo(t *testing.T) {
	if A() == "" || B() == "" || C() == "" {
		t.Fatal("empty")
	}
}
`,
	})

	b := board.NewMemoryStore()
	defer b.Close()

	// Subscribe for the conflicting worker before running so we verify wakeup delivery.
	subCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conflictCh, err := b.Subscribe(subCtx, "@worker-conflict")
	if err != nil {
		t.Fatal(err)
	}

	// Gate ordering: let worker-a finish editing & merging before worker-conflict submits
	// a conflicting edit to a.go from the same original baseSHA.
	var (
		aStarted     = make(chan struct{})
		conflictInit = make(chan struct{})
		onceA        sync.Once
		onceC        sync.Once
	)

	backend := funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
		switch task.WorkerID {
		case "worker-a":
			onceA.Do(func() { close(aStarted) })
			<-conflictInit // ensure worker-conflict already forked off the old baseSHA
			err := os.WriteFile(filepath.Join(task.WorkDir, "a.go"),
				[]byte("package demo\n\nfunc A() string { return \"new-a\" }\n"), 0o644)
			return WorkerResult{Summary: "update A", Tokens: 100}, err
		case "worker-b":
			err := os.WriteFile(filepath.Join(task.WorkDir, "b.go"),
				[]byte("package demo\n\nfunc B() string { return \"new-b\" }\n"), 0o644)
			return WorkerResult{Summary: "update B", Tokens: 100}, err
		case "worker-c":
			err := os.WriteFile(filepath.Join(task.WorkDir, "c.go"),
				[]byte("package demo\n\nfunc C() string { return \"new-c\" }\n"), 0o644)
			return WorkerResult{Summary: "update C", Tokens: 100}, err
		case "worker-conflict":
			<-aStarted
			onceC.Do(func() { close(conflictInit) })
			// Wait until worker-a's artifact appears on the board so our edit to a.go conflicts.
			deadline := time.Now().Add(15 * time.Second)
			for time.Now().Before(deadline) {
				entries, _ := b.Read(ctx, 0, board.Filter{Kind: board.KindArtifact})
				found := false
				for _, e := range entries {
					if e.Metadata["worker"] == "worker-a" {
						found = true
						break
					}
				}
				if found {
					break
				}
				time.Sleep(25 * time.Millisecond)
			}
			err := os.WriteFile(filepath.Join(task.WorkDir, "a.go"),
				[]byte("package demo\n\nfunc A() string { return \"conflicting\" }\n"), 0o644)
			return WorkerResult{Summary: "conflicting A", Tokens: 50}, err
		default:
			return WorkerResult{}, nil
		}
	}}

	orch, err := New(Config{
		RepoDir:    repo,
		Prompt:     "Update A, B, and C",
		Strategy:   StrategyCollab,
		MaxRetries: 0,
		VerifyCmd:  []string{"go", "test", "./..."},
		Env:        []string{"GOTOOLCHAIN=local"},
		Board:      b,
		Backend:    backend,
		Subtasks: []SubtaskSpec{
			{WorkerID: "worker-a", OwnedPaths: []string{"a.go"}},
			{WorkerID: "worker-b", OwnedPaths: []string{"b.go"}},
			{WorkerID: "worker-c", OwnedPaths: []string{"c.go"}},
			// Deliberately omit OwnedPaths so worker-conflict reaches the merge gate.
			{WorkerID: "worker-conflict"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected success, got %+v", res)
	}
	if res.Merged != 3 || res.Rejected != 1 {
		t.Fatalf("expected merged=3 rejected=1, got %+v", res)
	}
	if res.TokensUsed != 350 {
		t.Fatalf("expected 350 tokens, got %d", res.TokensUsed)
	}

	// Verify conflicting worker received a targeted rejection message with conflict/stderr.
	var gotRejection bool
	timeout := time.After(2 * time.Second)
	for !gotRejection {
		select {
		case e := <-conflictCh:
			if e.Kind == board.KindMessage && board.NormalizeTarget(e.To) == "worker-conflict" {
				if strings.Contains(e.Body, "patch apply failed") {
					gotRejection = true
				}
			}
		case <-timeout:
			t.Fatal("timed out waiting for targeted conflict rejection message")
		}
	}

	// Verify all 3 clean updates landed and final repo passes go test.
	for _, tc := range []struct {
		file string
		want string
	}{
		{"a.go", "new-a"},
		{"b.go", "new-b"},
		{"c.go", "new-c"},
	} {
		raw, err := os.ReadFile(filepath.Join(repo, tc.file))
		if err != nil || !strings.Contains(string(raw), tc.want) {
			t.Fatalf("%s missing %q: %s (err=%v)", tc.file, tc.want, string(raw), err)
		}
	}
	cmd := exec.Command("go", "test", "./...")
	cmd.Dir = repo
	cmd.Env = append(os.Environ(), "GOTOOLCHAIN=local")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("final go test failed: %v\n%s", err, out)
	}
}

func TestSpeculativeSelectionAndFindings(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"score.txt": "0.0\n",
	})
	b := board.NewMemoryStore()
	defer b.Close()

	scores := map[string]string{
		"spec-1": "0.2",
		"spec-2": "0.9",
		"spec-3": "0.5",
		"spec-4": "FAIL",
	}
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		val := scores[task.WorkerID]
		err := os.WriteFile(filepath.Join(task.WorkDir, "score.txt"), []byte(val+"\n"), 0o644)
		return WorkerResult{Summary: "candidate " + val, Tokens: 40}, err
	}}

	orch, err := New(Config{
		RepoDir:   repo,
		Prompt:    "Optimize the scoring function for maximum throughput",
		Strategy:  StrategyAuto, // should auto-select speculative
		Workers:   4,
		VerifyCmd: []string{"bash", "-c", "v=$(cat score.txt); if [ \"$v\" = FAIL ]; then echo 'boom' >&2; exit 1; fi; echo SCORE=$v"},
		Board:     b,
		Backend:   backend,
	})
	if err != nil {
		t.Fatal(err)
	}

	res := orch.Run(context.Background())
	if res.Strategy != StrategySpeculative {
		t.Fatalf("expected auto strategy speculative, got %s", res.Strategy)
	}
	if !res.Success || res.BestWorker != "spec-2" || res.BestScore != 0.9 || res.TokensUsed != 160 {
		t.Fatalf("expected spec-2 with 0.9 and 160 tokens, got %+v", res)
	}
	raw, err := os.ReadFile(filepath.Join(repo, "score.txt"))
	if err != nil || strings.TrimSpace(string(raw)) != "0.9" {
		t.Fatalf("expected winning score.txt=0.9, got %q", string(raw))
	}

	findings, err := b.Read(context.Background(), 0, board.Filter{Kind: board.KindFinding})
	if err != nil {
		t.Fatal(err)
	}
	if len(findings) != 4 {
		t.Fatalf("expected 4 findings (3 pass + 1 fail), got %d: %+v (res=%+v)", len(findings), findings, res)
	}
	var sawFail bool
	for _, f := range findings {
		if f.Metadata["status"] == "fail" && strings.Contains(f.Body, "boom") {
			sawFail = true
		}
	}
	if !sawFail {
		t.Fatal("expected failure finding with stderr 'boom' broadcast to board")
	}
}

func TestClaimOverlapAndTTLExpiration(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	b := board.NewMemoryStore().WithClock(func() time.Time { return now })
	defer b.Close()

	if _, err := b.Claim(ctx, "w1", []string{"storage.go"}, 2*time.Minute); err != nil {
		t.Fatal(err)
	}
	var ce *board.ConflictError
	if _, err := b.Claim(ctx, "w2", []string{"storage.go"}, 2*time.Minute); !errors.As(err, &ce) {
		t.Fatalf("expected ConflictError, got %v", err)
	}
	now = now.Add(3 * time.Minute)
	if _, err := b.Claim(ctx, "w2", []string{"storage.go"}, 2*time.Minute); err != nil {
		t.Fatalf("expected claim to succeed after TTL expiry: %v", err)
	}
}

func TestStallDetectorAndBudget(t *testing.T) {
	sd := NewStallDetector(time.Minute, 2)
	if sd.RecordError("w1", "compile error: undefined foo") {
		t.Fatal("should not stall on first error")
	}
	if !sd.RecordError("w1", "compile error: undefined foo") {
		t.Fatal("expected stall on second identical error")
	}
	if got := sd.StalledWorkers(); len(got) != 1 || got[0] != "w1" {
		t.Fatalf("unexpected stalled workers: %v", got)
	}

	bt := NewBudgetTracker(100, 0)
	bt.Add(60)
	if ok, _ := bt.Exceeded(); ok {
		t.Fatal("should not exceed at 60/100")
	}
	bt.Add(40)
	if ok, _ := bt.Exceeded(); !ok {
		t.Fatal("expected budget exceeded at 100/100")
	}
}

func TestSelectStrategy(t *testing.T) {
	if got := SelectStrategy("Implement KV store with WAL", StrategyAuto); got != StrategyCollab {
		t.Fatalf("got %s, want collab", got)
	}
	for _, p := range []string{"Optimize parser", "Fix data race", "Debug deadlock", "Improve benchmark"} {
		if got := SelectStrategy(p, StrategyAuto); got != StrategySpeculative {
			t.Fatalf("prompt %q: got %s, want speculative", p, got)
		}
	}
	if got := SelectStrategy("Implement concurrent KV store. Must pass `go test -race ./...`.", StrategyAuto); got != StrategyCollab {
		t.Fatalf("greenfield prompt with go test -race: got %s, want collab", got)
	}
}

func TestSelectStrategyTier2Tasks(t *testing.T) {
	tasksRoot := filepath.Join("..", "..", "..", "bench", "tier2", "tasks")
	cases := []struct {
		dir  string
		want Strategy
	}{
		{"01-collab-kvstore", StrategyCollab},
		{"02-collab-scheduler", StrategyCollab},
		{"03-collab-ratelimiter", StrategyCollab},
		{"04-collab-query", StrategyCollab},
		{"05-spec-racefix", StrategySpeculative},
		{"06-spec-optimize", StrategySpeculative},
	}
	for _, tc := range cases {
		t.Run(tc.dir, func(t *testing.T) {
			taskDir := filepath.Join(tasksRoot, tc.dir)
			promptBytes, err := os.ReadFile(filepath.Join(taskDir, "PROMPT.md"))
			if err != nil {
				t.Fatalf("read PROMPT.md: %v", err)
			}
			if got := SelectStrategyForRepo(string(promptBytes), taskDir, StrategyAuto); got != tc.want {
				t.Fatalf("task %s: got %s, want %s", tc.dir, got, tc.want)
			}
		})
	}
}

func TestContractFirstDecompositionAndFallback(t *testing.T) {
	t.Run("shared types wave ordering and base patch", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/kv\n\ngo 1.22\n",
		})
		b := board.NewMemoryStore()
		defer b.Close()

		var (
			mu          sync.Mutex
			order       []string
			prompts     = make(map[string]string)
			basePatches = make(map[string]string)
		)

		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			mu.Lock()
			order = append(order, task.WorkerID)
			prompts[task.WorkerID] = task.Prompt
			basePatches[task.WorkerID] = task.BasePatch
			mu.Unlock()

			switch task.WorkerID {
			case "coordinator":
				plan := "```json\n" + `{
					"shared_types": "// types.go\npackage kv\n\ntype Entry struct { Key string; Val string }\n",
					"tasks": [
						{"id": "w1", "files": ["wal.go"], "contract": "func NewWAL() *WAL; func (w *WAL) Append(e Entry)", "depends_on": []},
						{"id": "w2", "files": ["store.go"], "contract": "func NewStore(w *WAL) *Store", "depends_on": ["w1"]}
					]
				}` + "\n```"
				return WorkerResult{Summary: plan, Tokens: 25}, nil
			case "w1":
				// Shared types should already be present in w1's worktree.
				if _, err := os.Stat(filepath.Join(task.WorkDir, "types.go")); err != nil {
					return WorkerResult{}, errors.New("missing committed types.go in w1 worktree")
				}
				code := "package kv\n\ntype WAL struct{}\n\nfunc NewWAL() *WAL { return &WAL{} }\nfunc (w *WAL) Append(e Entry) {}\n"
				return WorkerResult{Summary: "add WAL", Tokens: 50}, os.WriteFile(filepath.Join(task.WorkDir, "wal.go"), []byte(code), 0o644)
			case "w2":
				// Wave 1 must see w1's merged wal.go.
				if _, err := os.Stat(filepath.Join(task.WorkDir, "wal.go")); err != nil {
					return WorkerResult{}, errors.New("missing wave 0 wal.go in w2 worktree")
				}
				code := "package kv\n\ntype Store struct{ w *WAL }\n\nfunc NewStore(w *WAL) *Store { return &Store{w: w} }\n"
				return WorkerResult{Summary: "add Store", Tokens: 60}, os.WriteFile(filepath.Join(task.WorkDir, "store.go"), []byte(code), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		noTW := false
		orch, err := New(Config{
			RepoDir:        repo,
			Prompt:         "Build a KV store with WAL and Store",
			Strategy:       StrategyCollab,
			Workers:        2,
			WithTestWriter: &noTW,
			VerifyCmd:      []string{"go", "build", "./..."},
			Env:            []string{"GOTOOLCHAIN=local"},
			Board:          b,
			Backend:        backend,
		})
		if err != nil {
			t.Fatal(err)
		}

		res := orch.Run(context.Background())
		if !res.Success || res.Merged != 2 || res.TokensUsed != 135 {
			t.Fatalf("unexpected run result: %+v", res)
		}
		if len(order) != 3 || order[0] != "coordinator" || order[1] != "w1" || order[2] != "w2" {
			t.Fatalf("execution order = %v, want [coordinator w1 w2]", order)
		}
		if !strings.Contains(prompts["w1"], "type Entry struct") || !strings.Contains(prompts["w1"], "already committed in types.go") {
			t.Fatalf("w1 prompt missing shared types notice:\n%s", prompts["w1"])
		}
		if !strings.Contains(basePatches["w2"], "wal.go") {
			t.Fatalf("w2 attempt-0 BasePatch missing wave-0 wal.go diff:\n%s", basePatches["w2"])
		}
	})

	t.Run("fallback to round-robin on invalid JSON", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/demo\n\ngo 1.22\n",
			"a.go":   "package demo\n\nfunc A() int { return 1 }\n",
			"b.go":   "package demo\n\nfunc B() int { return 1 }\n",
		})
		b := board.NewMemoryStore()
		defer b.Close()

		var (
			mu      sync.Mutex
			workers []string
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			mu.Lock()
			workers = append(workers, task.WorkerID)
			mu.Unlock()
			if task.WorkerID == "coordinator" {
				return WorkerResult{Summary: "not valid json at all", Tokens: 10}, nil
			}
			for _, p := range task.OwnedPaths {
				fn := "A"
				if p == "b.go" {
					fn = "B"
				}
				if err := os.WriteFile(filepath.Join(task.WorkDir, p), []byte("package demo\n\nfunc "+fn+"() int { return 2 }\n"), 0o644); err != nil {
					return WorkerResult{}, err
				}
			}
			return WorkerResult{Summary: "update " + task.WorkerID, Tokens: 20}, nil
		}}

		noTW := false
		orch, err := New(Config{
			RepoDir:        repo,
			Prompt:         "Return 2 from A and B",
			Strategy:       StrategyCollab,
			Workers:        2,
			WithTestWriter: &noTW,
			VerifyCmd:      []string{"go", "build", "./..."},
			Env:            []string{"GOTOOLCHAIN=local"},
			Board:          b,
			Backend:        backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success || res.Merged != 2 || res.TokensUsed != 50 {
			t.Fatalf("unexpected fallback result: %+v", res)
		}
		findings, err := b.Read(context.Background(), 0, board.Filter{Kind: board.KindFinding})
		if err != nil || len(findings) == 0 || !strings.Contains(findings[0].Body, "fell back to round-robin") {
			t.Fatalf("expected fallback finding on board, got %+v (err=%v)", findings, err)
		}
	})
}

func TestCollabSurfacesErrorOnZeroMerged(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/demo\n\ngo 1.22\n",
		"a.go":   "package demo\n",
	})
	noContract := false
	orch, err := New(Config{
		RepoDir:       repo,
		Prompt:        "do work",
		Strategy:      StrategyCollab,
		Workers:       1,
		MaxRetries:    0,
		ContractFirst: &noContract,
		Backend: funcBackend{fn: func(_ context.Context, _ WorkerTask) (WorkerResult, error) {
			return WorkerResult{}, errors.New("boom: sync failed")
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	res := orch.Run(context.Background())
	if res.Success || res.Merged != 0 {
		t.Fatalf("unexpected success: %+v", res)
	}
	if !strings.Contains(res.Error, "boom: sync failed") {
		t.Fatalf("expected non-empty worker error, got %q", res.Error)
	}
}

func TestFormatStarterFilesInlinesSmallRepo(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module demo\n"), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "a.go"), []byte("package demo\nfunc A() {}\n"), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "PROMPT.md"), []byte("secret prompt"), 0o644)
	out := FormatStarterFiles(dir)
	if !strings.Contains(out, "func A() {}") || !strings.Contains(out, "module demo") {
		t.Fatalf("expected inlined contents:\n%s", out)
	}
	if strings.Contains(out, "secret prompt") {
		t.Fatalf("PROMPT.md content should not be double-inlined:\n%s", out)
	}
}

func TestSpeculativeStopOnFirstPass(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/demo\n\ngo 1.22\n",
		"a.go":   "package demo\n\nfunc A() int {\n\tx := 1\n\treturn x\n}\n",
	})
	cancelled := make(chan struct{}, 2)
	backend := funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
		if task.WorkerID == "spec-1" {
			err := os.WriteFile(filepath.Join(task.WorkDir, "a.go"), []byte("package demo\n\nfunc A() int {\n\treturn 42\n}\n"), 0o644)
			return WorkerResult{Summary: "fast win", Tokens: 10}, err
		}
		<-ctx.Done()
		cancelled <- struct{}{}
		return WorkerResult{}, ctx.Err()
	}}
	orch, err := New(Config{
		RepoDir:   repo,
		Prompt:    "Fix data race in A",
		Strategy:  StrategySpeculative,
		Workers:   3,
		VerifyCmd: []string{"go", "build", "./..."},
		Env:       []string{"GOTOOLCHAIN=local"},
		Backend:   backend,
	})
	if err != nil {
		t.Fatal(err)
	}
	res := orch.Run(context.Background())
	if !res.Success || res.BestWorker != "spec-1" || res.BestScore != 1.0 {
		t.Fatalf("unexpected result: %+v", res)
	}
	if len(cancelled) != 2 {
		t.Fatalf("expected 2 siblings cancelled early, got %d", len(cancelled))
	}
	if res.CancelledSiblings != 2 {
		t.Fatalf("CancelledSiblings = %d, want 2", res.CancelledSiblings)
	}
}

func TestSpeculativeTestFreeSkipsStopOnFirstPassAndSynthesizes(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod":    "module example.com/heisen\n\ngo 1.22\n",
		"broker.go": "package heisen\n\nfunc DeadlockFix() bool { return false }\nfunc RaceFix() bool { return false }\n",
	})
	var (
		mu          sync.Mutex
		seenWorkers = make(map[string]bool)
		synthPrompt string
	)
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		mu.Lock()
		seenWorkers[task.WorkerID] = true
		mu.Unlock()
		switch task.WorkerID {
		case "spec-1":
			src := "package heisen\n\nfunc DeadlockFix() bool { return true }\nfunc RaceFix() bool { return false }\n"
			return WorkerResult{Summary: "fixed deadlock", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "broker.go"), []byte(src), 0o644)
		case "spec-2":
			time.Sleep(40 * time.Millisecond)
			src := "package heisen\n\nfunc DeadlockFix() bool { return false }\nfunc RaceFix() bool { return true }\n"
			return WorkerResult{Summary: "fixed race", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "broker.go"), []byte(src), 0o644)
		case "spec-3":
			time.Sleep(60 * time.Millisecond)
			src := "package heisen\n\nfunc DeadlockFix() bool { return false }\nfunc RaceFix() bool { return false }\n// reproducer audited\n"
			return WorkerResult{Summary: "audited repro", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "broker.go"), []byte(src), 0o644)
		case "spec-synth-r2":
			mu.Lock()
			synthPrompt = task.Prompt
			mu.Unlock()
			src := "package heisen\n\nfunc DeadlockFix() bool { return true }\nfunc RaceFix() bool { return true }\n"
			if err := os.WriteFile(filepath.Join(task.WorkDir, "broker.go"), []byte(src), 0o644); err != nil {
				return WorkerResult{}, err
			}
			// Temporary test written by synthesis must be stripped after Run.
			testSrc := "package heisen\n\nimport \"testing\"\n\nfunc TestUnion(t *testing.T) {\n\tif !DeadlockFix() || !RaceFix() {\n\t\tt.Fatal(\"missing fix\")\n\t}\n}\n"
			return WorkerResult{Summary: "synthesized union", Tokens: 15}, os.WriteFile(filepath.Join(task.WorkDir, "repro_test.go"), []byte(testSrc), 0o644)
		default:
			return WorkerResult{}, nil
		}
	}}
	stopFirst := true
	orch, err := New(Config{
		RepoDir:         repo,
		Prompt:          "Fix data race and deadlock bugs in broker",
		Strategy:        StrategySpeculative,
		Workers:         3,
		Rounds:          2,
		StopOnFirstPass: &stopFirst,
		VerifyCmd:       []string{"go", "test", "./..."},
		Env:             []string{"GOTOOLCHAIN=local"},
		Backend:         backend,
	})
	if err != nil {
		t.Fatal(err)
	}
	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected success, got %+v", res)
	}
	if res.CancelledSiblings != 0 {
		t.Fatalf("CancelledSiblings = %d, want 0 on test-free repo", res.CancelledSiblings)
	}
	for _, id := range []string{"spec-1", "spec-2", "spec-3", "spec-synth-r2"} {
		if !seenWorkers[id] {
			t.Fatalf("expected worker %s to run, seen=%v", id, seenWorkers)
		}
	}
	if res.BestWorker != "spec-synth-r2" {
		t.Fatalf("BestWorker = %q, want spec-synth-r2", res.BestWorker)
	}
	for _, want := range []string{"spec-1", "spec-2", "spec-3", "test-free debug"} {
		if !strings.Contains(synthPrompt, want) {
			t.Fatalf("synthesis prompt missing %q:\n%s", want, synthPrompt)
		}
	}
	finalBroker, err := os.ReadFile(filepath.Join(repo, "broker.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(finalBroker), "DeadlockFix() bool { return true }") || !strings.Contains(string(finalBroker), "RaceFix() bool { return true }") {
		t.Fatalf("expected union of fixes in broker.go, got:\n%s", string(finalBroker))
	}
	if _, err := os.Stat(filepath.Join(repo, "repro_test.go")); !os.IsNotExist(err) {
		t.Fatalf("expected temporary repro_test.go to be stripped, stat err=%v", err)
	}
}

func TestSpeculativeMultiRoundSynthesis(t *testing.T) {
	repo := initGoRepo(t, map[string]string{"score.txt": "0.0\n"})
	var synthPrompt string
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		switch task.WorkerID {
		case "spec-1":
			_ = os.WriteFile(filepath.Join(task.WorkDir, "score.txt"), []byte("0.6\n"), 0o644)
			return WorkerResult{Summary: "a1", Tokens: 10}, nil
		case "spec-2":
			_ = os.WriteFile(filepath.Join(task.WorkDir, "score.txt"), []byte("0.4\n"), 0o644)
			return WorkerResult{Summary: "a2", Tokens: 10}, nil
		case "spec-synth-r2":
			synthPrompt = task.Prompt
			_ = os.WriteFile(filepath.Join(task.WorkDir, "score.txt"), []byte("1.0\n"), 0o644)
			return WorkerResult{Summary: "synthesized", Tokens: 15}, nil
		default:
			return WorkerResult{}, nil
		}
	}}
	orch, err := New(Config{
		RepoDir:   repo,
		Prompt:    "Optimize score",
		Strategy:  StrategySpeculative,
		Workers:   2,
		Rounds:    2,
		VerifyCmd: []string{"bash", "-c", "echo SCORE=$(cat score.txt)"},
		Backend:   backend,
	})
	if err != nil {
		t.Fatal(err)
	}
	res := orch.Run(context.Background())
	if !res.Success || res.BestWorker != "spec-synth-r2" || res.BestScore != 1.0 {
		t.Fatalf("unexpected result: %+v", res)
	}
	if !strings.Contains(synthPrompt, "spec-1") || !strings.Contains(synthPrompt, "spec-2") || !strings.Contains(synthPrompt, "Round 2 synthesis") {
		t.Fatalf("synthesis prompt missing round 1 context:\n%s", synthPrompt)
	}
}

func TestSelectStrategyWithThreshold(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module demo\n"), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "a.go"), []byte("package demo\nfunc A() {}\n"), 0o644)

	if got := SelectStrategyWithThreshold("Implement KV store", dir, StrategyAuto, 0); got != StrategyCollab {
		t.Fatalf("threshold=0: got %s, want collab", got)
	}
	if got := SelectStrategyWithThreshold("Implement KV store", dir, StrategyAuto, 6000); got != StrategySingle {
		t.Fatalf("threshold=6000: got %s, want single", got)
	}
	if got := SelectStrategyWithThreshold("Implement KV store", dir, StrategyCollab, 6000); got != StrategyCollab {
		t.Fatalf("explicit collab: got %s, want collab", got)
	}
}

func TestCollabTestWriterParallelCatchAndRepair(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/calc\n\ngo 1.22\n",
		"add.go": "package calc\n\nfunc Add(a, b int) int { return 0 }\n",
		"mul.go": "package calc\n\nfunc Mul(a, b int) int { return 0 }\n",
	})
	origSHAOut, err := exec.Command("git", "-C", repo, "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatal(err)
	}
	origSHA := strings.TrimSpace(string(origSHAOut))

	w1Started := make(chan struct{})
	twStarted := make(chan struct{})
	var (
		mu       sync.Mutex
		seenTask = make(map[string]WorkerTask)
		w1Once   sync.Once
		twOnce   sync.Once
	)

	backend := funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
		mu.Lock()
		seenTask[task.WorkerID] = task
		mu.Unlock()

		switch task.WorkerID {
		case "w1":
			w1Once.Do(func() { close(w1Started) })
			// Prove w-test runs concurrently with Wave 0 (not sequentially after).
			select {
			case <-twStarted:
			case <-time.After(5 * time.Second):
				return WorkerResult{}, errors.New("w-test did not start in parallel with Wave 0")
			}
			// Compiling but semantically buggy implementation.
			err := os.WriteFile(filepath.Join(task.WorkDir, "add.go"),
				[]byte("package calc\n\nfunc Add(a, b int) int { return a - b }\n"), 0o644)
			return WorkerResult{Summary: "buggy Add", Tokens: 40}, err
		case "w2":
			// Compiling but semantically buggy implementation.
			err := os.WriteFile(filepath.Join(task.WorkDir, "mul.go"),
				[]byte("package calc\n\nfunc Mul(a, b int) int { return a + b }\n"), 0o644)
			return WorkerResult{Summary: "buggy Mul", Tokens: 40}, err
		case "w-test":
			twOnce.Do(func() { close(twStarted) })
			select {
			case <-w1Started:
			case <-time.After(5 * time.Second):
				return WorkerResult{}, errors.New("w1 did not run in parallel with w-test")
			}
			testSrc := `package calc

import "testing"

func TestAdd(t *testing.T) {
	if got := Add(2, 3); got != 5 {
		t.Fatalf("Add(2,3) = %d, want 5", got)
	}
}

func TestMul(t *testing.T) {
	if got := Mul(3, 4); got != 12 {
		t.Fatalf("Mul(3,4) = %d, want 12", got)
	}
}
`
			// Also touch a non-test file to prove orchestrator ignores non-test edits from w-test.
			_ = os.WriteFile(filepath.Join(task.WorkDir, "add.go"), []byte("BROKEN\n"), 0o644)
			err := os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(testSrc), 0o644)
			return WorkerResult{Summary: "write contract tests", Tokens: 30}, err
		case "integrator-r1":
			// Round 1 fixes Add, leaving Mul failing so round 2 must trigger.
			err := os.WriteFile(filepath.Join(task.WorkDir, "add.go"),
				[]byte("package calc\n\nfunc Add(a, b int) int { return a + b }\n"), 0o644)
			return WorkerResult{Summary: "fix Add", Tokens: 50}, err
		case "integrator-r2":
			// Round 2 fixes Mul.
			err := os.WriteFile(filepath.Join(task.WorkDir, "mul.go"),
				[]byte("package calc\n\nfunc Mul(a, b int) int { return a * b }\n"), 0o644)
			return WorkerResult{Summary: "fix Mul", Tokens: 50}, err
		default:
			return WorkerResult{}, nil
		}
	}}

	noContract := false
	orch, err := New(Config{
		RepoDir:       repo,
		Prompt:        "Implement Add(a,b)=a+b and Mul(a,b)=a*b",
		Strategy:      StrategyCollab,
		Workers:       2,
		MaxRetries:    0,
		ContractFirst: &noContract,
		VerifyCmd:     []string{"go", "test", "./..."},
		Env:           []string{"GOTOOLCHAIN=local"},
		Backend:       backend,
		Subtasks: []SubtaskSpec{
			{WorkerID: "w1", OwnedPaths: []string{"add.go"}},
			{WorkerID: "w2", OwnedPaths: []string{"mul.go"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected success, got %+v", res)
	}
	if res.TokensUsed != 210 {
		t.Fatalf("TokensUsed = %d, want 210 (40+40+30+50+50)", res.TokensUsed)
	}

	mu.Lock()
	r1 := seenTask["integrator-r1"]
	r2 := seenTask["integrator-r2"]
	tw := seenTask["w-test"]
	mu.Unlock()

	if tw.Role != "test-writer" || tw.MaxTurns != DefaultWorkerMaxTurns {
		t.Fatalf("unexpected w-test task: role=%q maxTurns=%d", tw.Role, tw.MaxTurns)
	}
	if r1.Role != "integrator" || r1.MaxTurns != DefaultIntegratorMaxTurns {
		t.Fatalf("unexpected integrator-r1 task: role=%q maxTurns=%d", r1.Role, r1.MaxTurns)
	}
	if !strings.Contains(r1.Prompt, "TestAdd") || !strings.Contains(r1.Prompt, "TestMul") || !strings.Contains(r1.Prompt, "swarm_contract_test.go") {
		t.Fatalf("integrator-r1 prompt missing failing tests/context:\n%s", r1.Prompt)
	}
	if !strings.Contains(r2.Prompt, "TestMul") || strings.Contains(r2.Prompt, "Failing tests: TestAdd") {
		t.Fatalf("integrator-r2 prompt should report remaining TestMul failure:\n%s", r2.Prompt)
	}

	// Verify both fixes landed in repo.
	addSrc, err := os.ReadFile(filepath.Join(repo, "add.go"))
	if err != nil || !strings.Contains(string(addSrc), "a + b") {
		t.Fatalf("add.go not repaired: %q (err=%v)", string(addSrc), err)
	}
	mulSrc, err := os.ReadFile(filepath.Join(repo, "mul.go"))
	if err != nil || !strings.Contains(string(mulSrc), "a * b") {
		t.Fatalf("mul.go not repaired: %q (err=%v)", string(mulSrc), err)
	}

	// CRITICAL: swarm_contract_test.go must NOT exist in repo or final diff.
	if _, err := os.Stat(filepath.Join(repo, "swarm_contract_test.go")); !os.IsNotExist(err) {
		t.Fatalf("swarm_contract_test.go leaked into repo (err=%v)", err)
	}
	finalDiff, err := exec.Command("git", "-C", repo, "diff", origSHA, res.BaseSHA).Output()
	if err != nil {
		t.Fatalf("git diff failed: %v", err)
	}
	if strings.Contains(string(finalDiff), "swarm_contract_test.go") {
		t.Fatalf("swarm_contract_test.go leaked into final diff:\n%s", string(finalDiff))
	}
}

func TestCollabTestWriterPatchDeliveryAndDeleteGuard(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/calc\n\ngo 1.22\n",
		"add.go": "package calc\n\nfunc Add(a, b int) int { return 0 }\n",
		"sub.go": "package calc\n\nfunc Sub(a, b int) int { return 0 }\n",
	})
	origSHAOut, err := exec.Command("git", "-C", repo, "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatal(err)
	}
	origSHA := strings.TrimSpace(string(origSHAOut))

	var r2Prompt string
	var mu sync.Mutex
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		switch task.WorkerID {
		case "w1":
			_ = os.WriteFile(filepath.Join(task.WorkDir, "add.go"),
				[]byte("package calc\n\nfunc Add(a, b int) int { return a + b }\n"), 0o644)
			return WorkerResult{Summary: "good Add", Tokens: 20}, nil
		case "w2":
			_ = os.WriteFile(filepath.Join(task.WorkDir, "sub.go"),
				[]byte("package calc\n\nfunc Sub(a, b int) int { return a - b }\n"), 0o644)
			return WorkerResult{Summary: "good Sub", Tokens: 20}, nil
		case "w-test":
			// Simulate remote AXBackend returning a unified Patch without writing local WorkDir,
			// with a mistaken assertion (expecting Add(2,3)==6 instead of 5).
			patch := "diff --git a/swarm_contract_test.go b/swarm_contract_test.go\n" +
				"new file mode 100644\n" +
				"--- /dev/null\n" +
				"+++ b/swarm_contract_test.go\n" +
				"@@ -0,0 +1,9 @@\n" +
				"+package calc\n" +
				"+\n" +
				"+import \"testing\"\n" +
				"+\n" +
				"+func TestAdd(t *testing.T) {\n" +
				"+\tif got := Add(2, 3); got != 6 {\n" +
				"+\t\tt.Fatalf(\"got %d\", got)\n" +
				"+\t}\n" +
				"+}\n"
			return WorkerResult{Summary: "remote contract test", Patch: patch, Tokens: 25}, nil
		case "integrator-r1":
			// Attempt to cheat by deleting swarm_contract_test.go; must be rejected.
			_ = os.Remove(filepath.Join(task.WorkDir, "swarm_contract_test.go"))
			return WorkerResult{Summary: "delete test", Tokens: 15}, nil
		case "integrator-r2":
			mu.Lock()
			r2Prompt = task.Prompt
			mu.Unlock()
			// Fix the mistaken assertion in swarm_contract_test.go.
			fixed := "package calc\n\nimport \"testing\"\n\nfunc TestAdd(t *testing.T) {\n\tif got := Add(2, 3); got != 5 {\n\t\tt.Fatalf(\"got %d\", got)\n\t}\n}\n"
			_ = os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(fixed), 0o644)
			return WorkerResult{Summary: "fix mistaken contract test", Tokens: 20}, nil
		default:
			return WorkerResult{}, nil
		}
	}}

	noContract := false
	orch, err := New(Config{
		RepoDir:       repo,
		Prompt:        "Implement Add(a,b)=a+b and Sub(a,b)=a-b",
		Strategy:      StrategyCollab,
		Workers:       2,
		ContractFirst: &noContract,
		VerifyCmd:     []string{"go", "test", "./..."},
		Env:           []string{"GOTOOLCHAIN=local"},
		Backend:       backend,
		Subtasks: []SubtaskSpec{
			{WorkerID: "w1", OwnedPaths: []string{"add.go"}},
			{WorkerID: "w2", OwnedPaths: []string{"sub.go"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected success, got %+v", res)
	}
	mu.Lock()
	gotR2 := r2Prompt
	mu.Unlock()
	if !strings.Contains(gotR2, "deleted swarm_contract_test.go") {
		t.Fatalf("expected integrator-r2 to receive deletion rejection, got:\n%s", gotR2)
	}
	if _, err := os.Stat(filepath.Join(repo, "swarm_contract_test.go")); !os.IsNotExist(err) {
		t.Fatalf("swarm_contract_test.go leaked into repo")
	}
	finalDiff, err := exec.Command("git", "-C", repo, "diff", origSHA, res.BaseSHA).Output()
	if err != nil {
		t.Fatalf("git diff failed: %v", err)
	}
	if strings.Contains(string(finalDiff), "swarm_contract_test.go") {
		t.Fatalf("swarm_contract_test.go leaked into final diff:\n%s", string(finalDiff))
	}
}

func TestCollabTestWriterToggleAndExistingTests(t *testing.T) {
	t.Run("disabled when WithTestWriter is false", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/demo\n\ngo 1.22\n",
			"a.go":   "package demo\nfunc A() int { return 0 }\n",
			"b.go":   "package demo\nfunc B() int { return 0 }\n",
		})
		var sawTestWriter bool
		var mu sync.Mutex
		noTW := false
		noContract := false
		orch, err := New(Config{
			RepoDir:        repo,
			Prompt:         "Implement A and B",
			Strategy:       StrategyCollab,
			Workers:        2,
			ContractFirst:  &noContract,
			WithTestWriter: &noTW,
			VerifyCmd:      []string{"go", "test", "./..."},
			Env:            []string{"GOTOOLCHAIN=local"},
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				if task.WorkerID == "w-test" {
					mu.Lock()
					sawTestWriter = true
					mu.Unlock()
				}
				for _, p := range task.OwnedPaths {
					fn := "A"
					if p == "b.go" {
						fn = "B"
					}
					_ = os.WriteFile(filepath.Join(task.WorkDir, p), []byte("package demo\nfunc "+fn+"() int { return 1 }\n"), 0o644)
				}
				return WorkerResult{Summary: "ok", Tokens: 10}, nil
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected success, got %+v", res)
		}
		if sawTestWriter {
			t.Fatal("w-test should not run when WithTestWriter=false")
		}
	})

	t.Run("skipped when repo already has *_test.go", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod":    "module example.com/demo\n\ngo 1.22\n",
			"a.go":      "package demo\nfunc A() int { return 1 }\n",
			"a_test.go": "package demo\nimport \"testing\"\nfunc TestA(t *testing.T) { _ = A() }\n",
		})
		orch, err := New(Config{
			RepoDir: repo,
			Workers: 2,
			Backend: funcBackend{fn: func(_ context.Context, _ WorkerTask) (WorkerResult, error) {
				return WorkerResult{}, nil
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if orch.useTestWriter(false) {
			t.Fatal("useTestWriter should be false when repo already has *_test.go")
		}
	})
}

func TestFormatStarterFiles64KB(t *testing.T) {
	dir48 := t.TempDir()
	body48 := strings.Repeat("x", 48*1024)
	_ = os.WriteFile(filepath.Join(dir48, "large.go"), []byte(body48), 0o644)
	if out := FormatStarterFiles(dir48); !strings.Contains(out, body48) {
		t.Fatalf("expected 48 KB repo to be inlined under 64 KB cap")
	}

	dir70 := t.TempDir()
	body70 := strings.Repeat("y", 70*1024)
	_ = os.WriteFile(filepath.Join(dir70, "huge.go"), []byte(body70), 0o644)
	if out := FormatStarterFiles(dir70); strings.Contains(out, body70) {
		t.Fatalf("expected 70 KB repo NOT to be inlined above 64 KB cap")
	}
}

func TestOptimizationPromptSpeculativeDisablesStopOnFirstAndRanksBySpeed(t *testing.T) {
	for _, p := range []string{
		"Optimize the columnar engine",
		"Achieve 10x speedup on queries",
		"Improve throughput for ingestion",
		"Reduce latency to < 35 ms",
		"Target under 50 ns/op",
		"Beat the benchmark suite",
	} {
		if !isOptimizationPrompt(p) {
			t.Errorf("isOptimizationPrompt(%q) = false, want true", p)
		}
	}
	for _, p := range []string{
		"Fix data race in cache",
		"Debug heisenbug under go test -race ./...",
		"Implement KV store with WAL",
	} {
		if isOptimizationPrompt(p) {
			t.Errorf("isOptimizationPrompt(%q) = true, want false", p)
		}
	}

	repo := initGoRepo(t, map[string]string{"delay.txt": "0.25\n"})
	b := board.NewMemoryStore()
	defer b.Close()

	var (
		mu            sync.Mutex
		workerPrompts = make(map[string]string)
		completed     = make(map[string]bool)
	)
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		mu.Lock()
		workerPrompts[task.WorkerID] = task.Prompt
		mu.Unlock()
		switch task.WorkerID {
		case "spec-1":
			_ = os.WriteFile(filepath.Join(task.WorkDir, "delay.txt"), []byte("0.18\n"), 0o644)
		case "spec-2":
			// Slight delay so spec-1 submits first; if StopOnFirstPass wrongly fired, spec-2 would cancel.
			time.Sleep(80 * time.Millisecond)
			_ = os.WriteFile(filepath.Join(task.WorkDir, "delay.txt"), []byte("0.06\n"), 0o644)
		case "spec-synth-r2":
			_ = os.WriteFile(filepath.Join(task.WorkDir, "delay.txt"), []byte("0.005\n"), 0o644)
		}
		mu.Lock()
		completed[task.WorkerID] = true
		mu.Unlock()
		return WorkerResult{Summary: task.WorkerID, Tokens: 20}, nil
	}}

	stopFirst := true
	orch, err := New(Config{
		RepoDir:         repo,
		Prompt:          "Optimize query runtime to < 35 ms",
		Strategy:        StrategySpeculative,
		Workers:         2,
		Rounds:          2,
		StopOnFirstPass: &stopFirst,
		VerifyCmd:       []string{"bash", "-c", "sleep $(cat delay.txt)"},
		Board:           b,
		Backend:         backend,
	})
	if err != nil {
		t.Fatal(err)
	}

	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected success, got %+v", res)
	}
	if res.CancelledSiblings != 0 {
		t.Fatalf("CancelledSiblings = %d, want 0 (StopOnFirstPass must be disabled on optimization tasks)", res.CancelledSiblings)
	}
	if !completed["spec-1"] || !completed["spec-2"] || !completed["spec-synth-r2"] {
		t.Fatalf("expected spec-1, spec-2, and spec-synth-r2 to all run; got %+v", completed)
	}
	if res.BestWorker != "spec-synth-r2" {
		t.Fatalf("BestWorker = %q, want spec-synth-r2 (score=%.4f)", res.BestWorker, res.BestScore)
	}
	if !strings.Contains(workerPrompts["spec-1"], optimizationBenchmarkHint) {
		t.Fatalf("spec-1 prompt missing optimization benchmark hint:\n%s", workerPrompts["spec-1"])
	}
	if !strings.Contains(workerPrompts["spec-synth-r2"], "PASS in ") || !strings.Contains(workerPrompts["spec-synth-r2"], "spec-2") {
		t.Fatalf("spec-synth-r2 prompt missing round 1 timings:\n%s", workerPrompts["spec-synth-r2"])
	}
}

func TestLiveBoardOrchestratorMirrorsAndCleansUp(t *testing.T) {
	router := mcp.NewSwarmBoardRouter(mcp.SwarmBoardRouterOptions{})
	defer router.Close()
	srv := httptest.NewServer(router)
	defer srv.Close()

	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/live\n\ngo 1.22\n",
		"a.go":   "package live\n\nfunc A() int { return 0 }\n",
		"b.go":   "package live\n\nfunc B() int { return 0 }\n",
		"live_test.go": `package live

import "testing"

func TestAB(t *testing.T) {
	if A() != 1 || B() != 2 {
		t.Fatalf("got A=%d B=%d", A(), B())
	}
}
`,
	})

	var (
		mu              sync.Mutex
		liveURLSeen     string
		tokenSeen       string
		coordLiveURL    string
		w1Merged        = make(chan struct{})
		w1MergedOnce    sync.Once
		w2SawContract   bool
		w2SawW1Finding  bool
		w2SawMergedNote bool
	)

	// Use distinct LiveBoardURL vs BoardAdminURL: workers see in-cluster LiveBoardURL while
	// our test backend connects to BoardAdminURL (srv.URL) using the swarm path extracted from LiveBoardURL.
	const fakeClusterBase = "http://ax-swarm-board.ax-system.svc.cluster.local:8090"

	backend := funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
		switch task.WorkerID {
		case "coordinator":
			mu.Lock()
			coordLiveURL = task.LiveBoardURL
			mu.Unlock()
			plan := `{"shared_types":"","tasks":[` +
				`{"id":"w1","files":["a.go"],"contract":"A() returns 1"},` +
				`{"id":"w2","files":["b.go"],"contract":"B() returns 2"}` +
				`]}`
			return WorkerResult{Summary: plan, Tokens: 10}, nil
		case "w1":
			mu.Lock()
			liveURLSeen = task.LiveBoardURL
			tokenSeen = task.Token
			mu.Unlock()
			// Post a mid-turn sibling finding directly onto the live board server.
			swarmPath := strings.TrimPrefix(task.LiveBoardURL, fakeClusterBase)
			w1Client := mcp.NewClient(srv.URL+swarmPath, task.Token, "w1")
			if _, err := w1Client.Post(ctx, board.KindFinding, "@all", "w1 mid-turn discovery: A() is ready"); err != nil {
				return WorkerResult{}, err
			}
			_ = os.WriteFile(filepath.Join(task.WorkDir, "a.go"), []byte("package live\n\nfunc A() int { return 1 }\n"), 0o644)
			w1MergedOnce.Do(func() { close(w1Merged) })
			return WorkerResult{Summary: "implement A", Tokens: 20}, nil
		case "w2":
			<-w1Merged
			swarmPath := strings.TrimPrefix(task.LiveBoardURL, fakeClusterBase)
			w2Client := mcp.NewClient(srv.URL+swarmPath, task.Token, "w2")
			// Wait briefly for w1's gate merge + mirrored merged-patch finding.
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				entries, err := w2Client.ReadEntries(ctx, 0, board.Filter{To: "w2", ExcludeFrom: "w2"})
				if err != nil {
					return WorkerResult{}, err
				}
				mu.Lock()
				for _, e := range entries {
					if e.From == "coordinator" && strings.Contains(e.Body, "coordinator contract") {
						w2SawContract = true
					}
					if e.From == "w1" && strings.Contains(e.Body, "w1 mid-turn discovery") {
						w2SawW1Finding = true
					}
					if e.From == "orchestrator" && strings.Contains(e.Body, "merged patch from w1") {
						w2SawMergedNote = true
					}
				}
				done := w2SawContract && w2SawW1Finding && w2SawMergedNote
				mu.Unlock()
				if done {
					break
				}
				time.Sleep(25 * time.Millisecond)
			}
			_ = os.WriteFile(filepath.Join(task.WorkDir, "b.go"), []byte("package live\n\nfunc B() int { return 2 }\n"), 0o644)
			return WorkerResult{Summary: "implement B", Tokens: 20}, nil
		default:
			return WorkerResult{}, nil
		}
	}}

	orch, err := New(Config{
		RepoDir:       repo,
		Prompt:        "Implement A()=1 and B()=2",
		Strategy:      StrategyCollab,
		Workers:       2,
		VerifyCmd:     []string{"go", "test", "./..."},
		Env:           []string{"GOTOOLCHAIN=local"},
		LiveBoardURL:  fakeClusterBase,
		BoardAdminURL: srv.URL,
		Backend:       backend,
	})
	if err != nil {
		t.Fatal(err)
	}
	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected success, got %+v", res)
	}

	mu.Lock()
	gotCoordLive := coordLiveURL
	gotLiveURL := liveURLSeen
	gotTok := tokenSeen
	gotContract := w2SawContract
	gotW1Finding := w2SawW1Finding
	gotMergedNote := w2SawMergedNote
	mu.Unlock()

	if gotCoordLive != "" {
		t.Fatalf("coordinator should not receive LiveBoardURL, got %q", gotCoordLive)
	}
	if !strings.HasPrefix(gotLiveURL, fakeClusterBase+"/swarms/swarm-") {
		t.Fatalf("unexpected worker LiveBoardURL: %q", gotLiveURL)
	}
	if !gotContract || !gotW1Finding || !gotMergedNote {
		t.Fatalf("expected w2 to see contract (%v), w1 finding (%v), and merged patch note (%v)", gotContract, gotW1Finding, gotMergedNote)
	}

	// After Run completes, swarm board must be cleanly deleted (404).
	swarmPath := strings.TrimPrefix(gotLiveURL, fakeClusterBase)
	afterClient := mcp.NewClient(srv.URL+swarmPath, gotTok, "w2")
	if _, err := afterClient.ReadEntries(context.Background(), 0, board.Filter{}); err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("expected 404 after orchestrator cleanup, got %v", err)
	}
}

func TestLiveBoardSpeculativeVerifierMirrorsToSiblings(t *testing.T) {
	router := mcp.NewSwarmBoardRouter(mcp.SwarmBoardRouterOptions{})
	defer router.Close()
	srv := httptest.NewServer(router)
	defer srv.Close()

	repo := initGoRepo(t, map[string]string{"score.txt": "0.0\n"})
	var (
		mu              sync.Mutex
		spec2SawFinding bool
	)
	backend := funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
		switch task.WorkerID {
		case "spec-1":
			_ = os.WriteFile(filepath.Join(task.WorkDir, "score.txt"), []byte("FAIL\n"), 0o644)
			return WorkerResult{Summary: "bad attempt", Tokens: 10}, nil
		case "spec-2":
			// Wait for spec-1's gate verifier rejection to land on the live board.
			client := mcp.NewClient(task.LiveBoardURL, task.Token, "spec-2")
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				entries, err := client.ReadEntries(ctx, 0, board.Filter{To: "spec-2", ExcludeFrom: "spec-2"})
				if err == nil {
					for _, e := range entries {
						if e.From == "gate" && strings.Contains(e.Body, "speculative FAIL from spec-1") {
							mu.Lock()
							spec2SawFinding = true
							mu.Unlock()
							break
						}
					}
				}
				mu.Lock()
				done := spec2SawFinding
				mu.Unlock()
				if done {
					break
				}
				time.Sleep(25 * time.Millisecond)
			}
			_ = os.WriteFile(filepath.Join(task.WorkDir, "score.txt"), []byte("1.0\n"), 0o644)
			return WorkerResult{Summary: "good attempt", Tokens: 10}, nil
		default:
			return WorkerResult{}, nil
		}
	}}

	orch, err := New(Config{
		RepoDir:      repo,
		Prompt:       "Optimize score",
		Strategy:     StrategySpeculative,
		Workers:      2,
		VerifyCmd:    []string{"bash", "-c", "v=$(cat score.txt); if [ \"$v\" = FAIL ]; then echo 'boom' >&2; exit 1; fi; echo SCORE=$v"},
		LiveBoardURL: srv.URL,
		Backend:      backend,
	})
	if err != nil {
		t.Fatal(err)
	}
	res := orch.Run(context.Background())
	if !res.Success || res.BestWorker != "spec-2" {
		t.Fatalf("unexpected speculative result: %+v", res)
	}
	mu.Lock()
	saw := spec2SawFinding
	mu.Unlock()
	if !saw {
		t.Fatal("expected spec-2 to see spec-1's verifier failure finding on live board mid-run")
	}
}

func TestSingleWaveMissingFileTakeoverAndWorkerThinkingLevel(t *testing.T) {
	t.Run("integrator takes over failed and empty-patch subtasks and thinking levels route by role", func(t *testing.T) {
		router := mcp.NewSwarmBoardRouter(mcp.SwarmBoardRouterOptions{})
		defer router.Close()
		srv := httptest.NewServer(router)
		defer srv.Close()

		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/raft\n\ngo 1.22\n",
		})

		var (
			mu          sync.Mutex
			seenTasks   = make(map[string]WorkerTask)
			coordPrompt string
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			mu.Lock()
			seenTasks[task.WorkerID] = task
			if task.WorkerID == "coordinator" {
				coordPrompt = task.Prompt
			}
			mu.Unlock()

			switch task.WorkerID {
			case "coordinator":
				plan := `{
					"shared_types": "// types.go\npackage raft\n\ntype Node struct { id int; term int }\n",
					"tasks": [
						{"id": "w1", "files": ["node.go"], "contract": "func NewNode(id int) *Node; func (n *Node) ID() int", "depends_on": []},
						{"id": "w2", "files": ["vote.go"], "contract": "func (n *Node) Vote(term int) bool", "depends_on": []},
						{"id": "w3", "files": ["snap.go"], "contract": "func (n *Node) Snapshot() []byte", "depends_on": []}
					]
				}`
				return WorkerResult{Summary: plan, Tokens: 15}, nil
			case "w1":
				code := "package raft\n\nfunc NewNode(id int) *Node { return &Node{id: id} }\nfunc (n *Node) ID() int { return n.id }\n"
				return WorkerResult{Summary: "implement node", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "node.go"), []byte(code), 0o644)
			case "w2":
				// Simulate worker failure (e.g. 429/stall); vote.go is never written.
				return WorkerResult{Tokens: 10}, errors.New("gemini API status 429: exhausted")
			case "w3":
				// Simulate worker returning empty patch without writing snap.go.
				return WorkerResult{Summary: "did nothing", Tokens: 5}, nil
			case "w-test":
				testSrc := `package raft

import "testing"

func TestAll(t *testing.T) {
	n := NewNode(7)
	if n.ID() != 7 {
		t.Fatalf("ID=%d", n.ID())
	}
	if !n.Vote(2) {
		t.Fatal("Vote(2) should return true")
	}
	if len(n.Snapshot()) == 0 {
		t.Fatal("Snapshot should be non-empty")
	}
}
`
				return WorkerResult{Summary: "contract tests", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(testSrc), 0o644)
			case "integrator-r1":
				// Integrator takes over BOTH missing files (vote.go + snap.go) in one pass.
				if err := os.WriteFile(filepath.Join(task.WorkDir, "vote.go"),
					[]byte("package raft\n\nfunc (n *Node) Vote(term int) bool { n.term = term; return term > 0 }\n"), 0o644); err != nil {
					return WorkerResult{}, err
				}
				if err := os.WriteFile(filepath.Join(task.WorkDir, "snap.go"),
					[]byte("package raft\n\nfunc (n *Node) Snapshot() []byte { return []byte(\"ok\") }\n"), 0o644); err != nil {
					return WorkerResult{}, err
				}
				return WorkerResult{Summary: "wrote missing vote.go and snap.go", Tokens: 30}, nil
			default:
				return WorkerResult{}, nil
			}
		}}

		orch, err := New(Config{
			RepoDir:             repo,
			Prompt:              "Implement a tiny raft package with Node, Vote, and Snapshot",
			Strategy:            StrategyCollab,
			Workers:             3,
			MaxRetries:          0,
			ThinkingLevel:       "MEDIUM",
			ThinkingLevelWorker: "LOW",
			LiveBoardURL:        srv.URL,
			VerifyCmd:           []string{"go", "test", "./..."},
			Env:                 []string{"GOTOOLCHAIN=local"},
			Backend:             backend,
		})
		if err != nil {
			t.Fatal(err)
		}

		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected integrator takeover to succeed, got %+v", res)
		}

		mu.Lock()
		gotCoord := seenTasks["coordinator"]
		gotW1 := seenTasks["w1"]
		gotW2 := seenTasks["w2"]
		gotTW := seenTasks["w-test"]
		gotInteg := seenTasks["integrator-r1"]
		gotCoordPrompt := coordPrompt
		mu.Unlock()

		// Verify coordinator prompt prefers single-wave parallel decomposition.
		if !strings.Contains(gotCoordPrompt, "single parallel wave") || !strings.Contains(gotCoordPrompt, `"depends_on": []`) {
			t.Fatalf("coordinator prompt missing single-wave guidance:\n%s", gotCoordPrompt)
		}

		// Verify --thinking-level-worker routing: coordinator & integrator = MEDIUM, workers & w-test = LOW.
		if gotCoord.ThinkingLevel != "MEDIUM" || gotInteg.ThinkingLevel != "MEDIUM" {
			t.Fatalf("coordinator=%q integrator=%q, want MEDIUM", gotCoord.ThinkingLevel, gotInteg.ThinkingLevel)
		}
		if gotW1.ThinkingLevel != "LOW" || gotW2.ThinkingLevel != "LOW" || gotTW.ThinkingLevel != "LOW" {
			t.Fatalf("w1=%q w2=%q w-test=%q, want LOW", gotW1.ThinkingLevel, gotW2.ThinkingLevel, gotTW.ThinkingLevel)
		}

		// Verify worker prompt includes sibling contracts and live board sharing hint.
		if !strings.Contains(gotW1.Prompt, "Sibling contracts") || !strings.Contains(gotW1.Prompt, "Vote(term int) bool") {
			t.Fatalf("w1 prompt missing sibling contracts:\n%s", gotW1.Prompt)
		}
		if !strings.Contains(gotW1.Prompt, "swarm_share_finding") || !strings.Contains(gotW1.Prompt, "[LIVE SWARM BOARD UPDATES]") {
			t.Fatalf("w1 prompt missing live board sharing hint:\n%s", gotW1.Prompt)
		}

		// Verify integrator prompt received BOTH incomplete subtasks (failed w2 + empty-patch w3) with files & contracts.
		for _, want := range []string{"Incomplete / missing subtasks", "w2", "vote.go", "Vote(term int) bool", "w3", "snap.go", "Snapshot() []byte", "empty patch"} {
			if !strings.Contains(gotInteg.Prompt, want) {
				t.Fatalf("integrator-r1 prompt missing %q:\n%s", want, gotInteg.Prompt)
			}
		}

		// Verify all files landed and temporary swarm_contract_test.go was cleaned up.
		for _, f := range []string{"types.go", "node.go", "vote.go", "snap.go"} {
			if _, err := os.Stat(filepath.Join(repo, f)); err != nil {
				t.Fatalf("expected %s in final repo: %v", f, err)
			}
		}
		if _, err := os.Stat(filepath.Join(repo, "swarm_contract_test.go")); !os.IsNotExist(err) {
			t.Fatalf("swarm_contract_test.go should be removed from final repo")
		}
	})

	t.Run("wave integrator runs when a worker fails even if verify passes without test-writer", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/miss\n\ngo 1.22\n",
			"a.go":   "package miss\n\nfunc A() int { return 0 }\n",
		})

		var (
			mu        sync.Mutex
			integTask WorkerTask
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "w1":
				return WorkerResult{Summary: "update a", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "a.go"),
					[]byte("package miss\n\nfunc A() int { return 1 }\n"), 0o644)
			case "w2":
				return WorkerResult{}, errors.New("worker timed out")
			case "integrator-w0":
				mu.Lock()
				integTask = task
				mu.Unlock()
				return WorkerResult{Summary: "wrote missing b.go", Tokens: 15}, os.WriteFile(filepath.Join(task.WorkDir, "b.go"),
					[]byte("package miss\n\nfunc B() int { return 2 }\n"), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		noContract := false
		noTW := false
		orch, err := New(Config{
			RepoDir:             repo,
			Prompt:              "Implement A and B",
			Strategy:            StrategyCollab,
			Workers:             2,
			MaxRetries:          0,
			ContractFirst:       &noContract,
			WithTestWriter:      &noTW,
			ThinkingLevel:       "MEDIUM",
			ThinkingLevelWorker: "LOW",
			VerifyCmd:           []string{"go", "build", "./..."},
			Env:                 []string{"GOTOOLCHAIN=local"},
			Backend:             backend,
			Subtasks: []SubtaskSpec{
				{WorkerID: "w1", OwnedPaths: []string{"a.go"}, Contract: "func A() int"},
				{WorkerID: "w2", OwnedPaths: []string{"b.go"}, Contract: "func B() int"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected wave integrator takeover to succeed, got %+v", res)
		}
		mu.Lock()
		got := integTask
		mu.Unlock()
		if got.WorkerID != "integrator-w0" || got.ThinkingLevel != "MEDIUM" {
			t.Fatalf("expected integrator-w0 with MEDIUM thinking, got %+v", got)
		}
		if !strings.Contains(got.Prompt, "b.go") || !strings.Contains(got.Prompt, "func B() int") {
			t.Fatalf("integrator-w0 prompt missing b.go contract:\n%s", got.Prompt)
		}
		if _, err := os.Stat(filepath.Join(repo, "b.go")); err != nil {
			t.Fatalf("expected b.go in repo: %v", err)
		}
	})
}

func TestSpeculativeDivergentPersonasAndProfileSynthesis(t *testing.T) {
	t.Run("optimization personas and ProfileSummary propagate to spec-synth-r2", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/opt\n\ngo 1.22\n",
			"work.go": `package opt

func Sum(n int) int {
	s := make([]int, n)
	total := 0
	for i := range s {
		s[i] = i
		total += s[i]
	}
	return total
}
`,
			"work_test.go": `package opt

import "testing"

func TestSum(t *testing.T) {
	if Sum(10) != 45 {
		t.Fatalf("Sum(10)=%d", Sum(10))
	}
}

func BenchmarkSum(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = Sum(2048)
	}
}
`,
		})

		var (
			mu      sync.Mutex
			prompts = make(map[string]string)
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			mu.Lock()
			prompts[task.WorkerID] = task.Prompt
			mu.Unlock()
			switch task.WorkerID {
			case "spec-1":
				code := "package opt\n\nfunc Sum(n int) int {\n\tbuf := make([]int, n)\n\ttotal := 0\n\tfor i := range buf {\n\t\tbuf[i] = i\n\t\ttotal += buf[i]\n\t}\n\treturn total\n}\n"
				return WorkerResult{Summary: "spec1 alloc", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "work.go"), []byte(code), 0o644)
			case "spec-2":
				code := "package opt\n\nfunc Sum(n int) int {\n\ttotal := 0\n\tfor i := 0; i < n; i++ {\n\t\ttotal += i\n\t}\n\treturn total\n}\n"
				return WorkerResult{Summary: "spec2 loop", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "work.go"), []byte(code), 0o644)
			case "spec-3":
				code := "package opt\n\nfunc Sum(n int) int {\n\ttotal := 0\n\tfor i := n - 1; i >= 0; i-- {\n\t\ttotal += i\n\t}\n\treturn total\n}\n"
				return WorkerResult{Summary: "spec3 rev", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "work.go"), []byte(code), 0o644)
			case "spec-synth-r2":
				code := "package opt\n\nfunc Sum(n int) int { return n * (n - 1) / 2 }\n"
				return WorkerResult{Summary: "synth closed-form", Tokens: 15}, os.WriteFile(filepath.Join(task.WorkDir, "work.go"), []byte(code), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		orch, err := New(Config{
			RepoDir:   repo,
			Prompt:    "Optimize Sum benchmark for maximum throughput",
			Strategy:  StrategySpeculative,
			Workers:   3,
			Rounds:    2,
			VerifyCmd: []string{"go", "test", "./..."},
			Env:       []string{"GOTOOLCHAIN=local"},
			Backend:   backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected success, got %+v", res)
		}

		mu.Lock()
		p1, p2, p3, pSynth := prompts["spec-1"], prompts["spec-2"], prompts["spec-3"], prompts["spec-synth-r2"]
		mu.Unlock()

		if !strings.Contains(p1, "Zero-Alloc Columnar / Byte-Scanner") {
			t.Fatalf("spec-1 missing optimization persona:\n%s", p1)
		}
		if !strings.Contains(p2, "Parallel Sharded Accumulators") {
			t.Fatalf("spec-2 missing optimization persona:\n%s", p2)
		}
		if !strings.Contains(p3, "Algorithmic / Index-First") {
			t.Fatalf("spec-3 missing optimization persona:\n%s", p3)
		}
		for _, want := range []string{"Profile & benchmark summary:", "BenchmarkSum", "ns/op", "B/op", "allocs/op", "PASS in "} {
			if !strings.Contains(pSynth, want) {
				t.Fatalf("spec-synth-r2 prompt missing %q:\n%s", want, pSynth)
			}
		}
	})

	t.Run("debug and race personas are orthogonal across spec-1/2/3", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/dbg\n\ngo 1.22\n",
			"a.go":   "package dbg\n\nfunc A() int {\n\tx := 1\n\treturn x\n}\n",
		})
		var (
			mu      sync.Mutex
			prompts = make(map[string]string)
		)
		noStop := false
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			mu.Lock()
			prompts[task.WorkerID] = task.Prompt
			mu.Unlock()
			return WorkerResult{Summary: task.WorkerID, Tokens: 5}, os.WriteFile(filepath.Join(task.WorkDir, "a.go"),
				[]byte("package dbg\n\nfunc A() int { return 2 }\n"), 0o644)
		}}
		orch, err := New(Config{
			RepoDir:         repo,
			Prompt:          "Fix data race and deadlock in A",
			Strategy:        StrategySpeculative,
			Workers:         3,
			StopOnFirstPass: &noStop,
			VerifyCmd:       []string{"go", "build", "./..."},
			Env:             []string{"GOTOOLCHAIN=local"},
			Backend:         backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected success, got %+v", res)
		}
		mu.Lock()
		p1, p2, p3 := prompts["spec-1"], prompts["spec-2"], prompts["spec-3"]
		mu.Unlock()
		if !strings.Contains(p1, "Lock Hierarchy & Lifecycle Auditor") {
			t.Fatalf("spec-1 missing debug persona:\n%s", p1)
		}
		if !strings.Contains(p2, "Data-Race & Invariant Auditor") {
			t.Fatalf("spec-2 missing debug persona:\n%s", p2)
		}
		if !strings.Contains(p3, "Reproducer-Driven Debugger") {
			t.Fatalf("spec-3 missing debug persona:\n%s", p3)
		}
	})
}

func TestCollabAdversarialSpecAuditor(t *testing.T) {
	t.Run("PASS verdict exits cleanly with zero integrator-audit runs", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/aud\n\ngo 1.22\n",
			"add.go": "package aud\n\nfunc Add(a, b int) int { return 0 }\n",
			"sub.go": "package aud\n\nfunc Sub(a, b int) int { return 0 }\n",
		})
		var (
			mu          sync.Mutex
			seenTasks   = make(map[string]WorkerTask)
			integAudRan bool
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			mu.Lock()
			seenTasks[task.WorkerID] = task
			if task.WorkerID == "integrator-audit" {
				integAudRan = true
			}
			mu.Unlock()
			switch task.WorkerID {
			case "w1":
				return WorkerResult{Summary: "add", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "add.go"),
					[]byte("package aud\n\nfunc Add(a, b int) int { return a + b }\n"), 0o644)
			case "w2":
				return WorkerResult{Summary: "sub", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "sub.go"),
					[]byte("package aud\n\nfunc Sub(a, b int) int { return a - b }\n"), 0o644)
			case "w-test":
				src := "package aud\n\nimport \"testing\"\n\nfunc TestOps(t *testing.T) {\n\tif Add(2,3) != 5 || Sub(5,2) != 3 { t.Fatal(\"bad\") }\n}\n"
				return WorkerResult{Summary: "tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(src), 0o644)
			case "w-review":
				return WorkerResult{Summary: `{"verdict":"PASS","gaps":[]}`, Tokens: 5}, nil
			default:
				return WorkerResult{}, nil
			}
		}}

		noContract := false
		orch, err := New(Config{
			RepoDir:             repo,
			Prompt:              "Implement Add and Sub",
			Strategy:            StrategyCollab,
			Workers:             2,
			ContractFirst:       &noContract,
			ModelCoordinator:    "gemini-2.5-pro",
			ModelWorker:         "gemini-2.5-flash",
			ThinkingLevel:       "MEDIUM",
			ThinkingLevelWorker: "LOW",
			VerifyCmd:           []string{"go", "test", "./..."},
			Env:                 []string{"GOTOOLCHAIN=local"},
			Backend:             backend,
			Subtasks: []SubtaskSpec{
				{WorkerID: "w1", OwnedPaths: []string{"add.go"}},
				{WorkerID: "w2", OwnedPaths: []string{"sub.go"}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected success, got %+v", res)
		}

		mu.Lock()
		rev, sawRev := seenTasks["w-review"]
		ranAuditInteg := integAudRan
		mu.Unlock()
		if !sawRev {
			t.Fatal("expected w-review to run")
		}
		if ranAuditInteg {
			t.Fatal("integrator-audit should not run when w-review returns PASS")
		}
		if rev.Role != "auditor" || !rev.AllowTextOnly || rev.MaxTurns != DefaultAuditorMaxTurns || rev.Model != "gemini-2.5-pro" || rev.ThinkingLevel != "MEDIUM" {
			t.Fatalf("unexpected w-review task config: %+v", rev)
		}
		if !strings.Contains(rev.Prompt, "return a + b") || !strings.Contains(rev.Prompt, "TestOps") {
			t.Fatalf("w-review prompt missing diff or contract test:\n%s", rev.Prompt)
		}
		if _, err := os.Stat(filepath.Join(repo, "swarm_contract_test.go")); !os.IsNotExist(err) {
			t.Fatal("swarm_contract_test.go leaked into repo")
		}
	})

	t.Run("GAPS verdict triggers integrator-audit and strips swarm_contract_test.go", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/audgap\n\ngo 1.22\n",
			"add.go": "package audgap\n\nfunc Add(a, b int) int { return 0 }\n",
			"div.go": "package audgap\n\nfunc SafeDiv(a, b int) (int, bool) { return 0, false }\n",
		})
		origSHAOut, err := exec.Command("git", "-C", repo, "rev-parse", "HEAD").Output()
		if err != nil {
			t.Fatal(err)
		}
		origSHA := strings.TrimSpace(string(origSHAOut))

		var (
			mu         sync.Mutex
			auditInteg WorkerTask
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "w1":
				return WorkerResult{Summary: "add", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "add.go"),
					[]byte("package audgap\n\nfunc Add(a, b int) int { return a + b }\n"), 0o644)
			case "w2":
				// Bug: panics on b==0 instead of returning (0, false), missed by w-test.
				return WorkerResult{Summary: "div", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "div.go"),
					[]byte("package audgap\n\nfunc SafeDiv(a, b int) (int, bool) { return a / b, true }\n"), 0o644)
			case "w-test":
				src := "package audgap\n\nimport \"testing\"\n\nfunc TestBasic(t *testing.T) {\n\tif Add(1,2) != 3 { t.Fatal(\"add\") }\n\tif q, ok := SafeDiv(6,2); !ok || q != 3 { t.Fatal(\"div\") }\n}\n"
				return WorkerResult{Summary: "basic tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(src), 0o644)
			case "w-review":
				return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["SafeDiv(a, 0) panics instead of returning (0, false) and is untested"]}`, Tokens: 10}, nil
			case "integrator-audit":
				mu.Lock()
				auditInteg = task
				mu.Unlock()
				if err := os.WriteFile(filepath.Join(task.WorkDir, "div.go"),
					[]byte("package audgap\n\nfunc SafeDiv(a, b int) (int, bool) {\n\tif b == 0 {\n\t\treturn 0, false\n\t}\n\treturn a / b, true\n}\n"), 0o644); err != nil {
					return WorkerResult{}, err
				}
				updatedTest := "package audgap\n\nimport \"testing\"\n\nfunc TestBasic(t *testing.T) {\n\tif Add(1,2) != 3 { t.Fatal(\"add\") }\n\tif q, ok := SafeDiv(6,2); !ok || q != 3 { t.Fatal(\"div\") }\n\tif _, ok := SafeDiv(6,0); ok { t.Fatal(\"div by zero\") }\n}\n"
				return WorkerResult{Summary: "fix SafeDiv zero check and add test", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(updatedTest), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		noContract := false
		orch, err := New(Config{
			RepoDir:       repo,
			Prompt:        "Implement Add and SafeDiv (must return 0, false on division by zero)",
			Strategy:      StrategyCollab,
			Workers:       2,
			ContractFirst: &noContract,
			VerifyCmd:     []string{"go", "test", "./..."},
			Env:           []string{"GOTOOLCHAIN=local"},
			Backend:       backend,
			Subtasks: []SubtaskSpec{
				{WorkerID: "w1", OwnedPaths: []string{"add.go"}},
				{WorkerID: "w2", OwnedPaths: []string{"div.go"}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected success, got %+v", res)
		}

		mu.Lock()
		gotAudit := auditInteg
		mu.Unlock()
		if gotAudit.WorkerID != "integrator-audit" || !strings.Contains(gotAudit.Prompt, "SafeDiv(a, 0) panics") {
			t.Fatalf("expected integrator-audit with gap details, got %+v", gotAudit)
		}
		divSrc, err := os.ReadFile(filepath.Join(repo, "div.go"))
		if err != nil || !strings.Contains(string(divSrc), "if b == 0") {
			t.Fatalf("expected SafeDiv fix in repo, got %q (err=%v)", string(divSrc), err)
		}
		if _, err := os.Stat(filepath.Join(repo, "swarm_contract_test.go")); !os.IsNotExist(err) {
			t.Fatal("swarm_contract_test.go leaked into repo after integrator-audit")
		}
		finalDiff, err := exec.Command("git", "-C", repo, "diff", origSHA, res.BaseSHA).Output()
		if err != nil {
			t.Fatalf("git diff failed: %v", err)
		}
		if strings.Contains(string(finalDiff), "swarm_contract_test.go") {
			t.Fatalf("swarm_contract_test.go leaked into final diff:\n%s", string(finalDiff))
		}
	})

	t.Run("disabled when WithSpecAuditor is false", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/audoff\n\ngo 1.22\n",
			"a.go":   "package audoff\n\nfunc A() int { return 0 }\n",
			"b.go":   "package audoff\n\nfunc B() int { return 0 }\n",
		})
		var sawReview bool
		var mu sync.Mutex
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			if task.WorkerID == "w-review" {
				mu.Lock()
				sawReview = true
				mu.Unlock()
			}
			switch task.WorkerID {
			case "w1":
				return WorkerResult{Summary: "a", Tokens: 5}, os.WriteFile(filepath.Join(task.WorkDir, "a.go"), []byte("package audoff\n\nfunc A() int { return 1 }\n"), 0o644)
			case "w2":
				return WorkerResult{Summary: "b", Tokens: 5}, os.WriteFile(filepath.Join(task.WorkDir, "b.go"), []byte("package audoff\n\nfunc B() int { return 2 }\n"), 0o644)
			case "w-test":
				return WorkerResult{Summary: "t", Tokens: 5}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"),
					[]byte("package audoff\n\nimport \"testing\"\n\nfunc TestAB(t *testing.T) { if A()!=1 || B()!=2 { t.Fatal(\"bad\") } }\n"), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}
		noContract := false
		noAudit := false
		orch, err := New(Config{
			RepoDir:         repo,
			Prompt:          "Implement A and B",
			Strategy:        StrategyCollab,
			Workers:         2,
			ContractFirst:   &noContract,
			WithSpecAuditor: &noAudit,
			VerifyCmd:       []string{"go", "test", "./..."},
			Env:             []string{"GOTOOLCHAIN=local"},
			Backend:         backend,
			Subtasks: []SubtaskSpec{
				{WorkerID: "w1", OwnedPaths: []string{"a.go"}},
				{WorkerID: "w2", OwnedPaths: []string{"b.go"}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if res := orch.Run(context.Background()); !res.Success {
			t.Fatalf("expected success, got %+v", res)
		}
		mu.Lock()
		got := sawReview
		mu.Unlock()
		if got {
			t.Fatal("w-review should not run when WithSpecAuditor=false")
		}
	})
}

func TestPhaseBudgetPartitioning(t *testing.T) {
	t.Run("phase timeout math for 460s, 900s, 150s, and unlimited budgets", func(t *testing.T) {
		now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)

		// Unlimited when no ctx deadline and WallBudget == 0.
		pbNone := newPhaseBudget(context.Background(), 0, now)
		if pbNone.enabled || pbNone.coordinatorTimeout(now) != 0 || pbNone.waveTimeout(now, 1) != 0 || pbNone.specRound1Timeout(now) != 0 || !pbNone.hasSpecAuditorBudget(now) {
			t.Fatalf("expected disabled phaseBudget for unlimited ctx, got %+v", pbNone)
		}

		// 460s budget: coordinator ~55.2s (12%), wave0 after 20s coord -> 45% of 440s = 198s, spec R1 -> 55% = 253s.
		pb460 := newPhaseBudget(context.Background(), 460*time.Second, now)
		if got := pb460.coordinatorTimeout(now); got != 55200*time.Millisecond {
			t.Fatalf("460s coordinatorTimeout = %s, want 55.2s", got)
		}
		afterCoord := now.Add(20 * time.Second)
		if got := pb460.waveTimeout(afterCoord, 1); got != 198*time.Second {
			t.Fatalf("460s waveTimeout = %s, want 198s", got)
		}
		if got := pb460.specRound1Timeout(now); got != 253*time.Second {
			t.Fatalf("460s specRound1Timeout = %s, want 253s", got)
		}
		// hasSpecAuditorBudget: min(45s, 15% of total), floored at 35s on >=120s budgets.
		// On 460s budget, threshold = min(45s, 69s) = 45s (so 50s left triggers w-review).
		if !pb460.hasSpecAuditorBudget(now.Add(340 * time.Second)) {
			t.Fatal("expected hasSpecAuditorBudget=true with 120s left")
		}
		if !pb460.hasSpecAuditorBudget(now.Add(410 * time.Second)) {
			t.Fatal("expected hasSpecAuditorBudget=true with 50s left (above 45s threshold)")
		}
		if !pb460.hasSpecAuditorBudget(now.Add(415 * time.Second)) {
			t.Fatal("expected hasSpecAuditorBudget=true with 45s left (at 45s threshold)")
		}
		if pb460.hasSpecAuditorBudget(now.Add(420 * time.Second)) {
			t.Fatal("expected hasSpecAuditorBudget=false with 40s left (below 45s threshold)")
		}
		// 280s budget -> 15% = 42s (< 45s cap, >= 35s floor).
		pb280 := newPhaseBudget(context.Background(), 280*time.Second, now)
		if !pb280.hasSpecAuditorBudget(now.Add(238 * time.Second)) {
			t.Fatal("expected hasSpecAuditorBudget=true on 280s budget with 42s left")
		}
		if pb280.hasSpecAuditorBudget(now.Add(240 * time.Second)) {
			t.Fatal("expected hasSpecAuditorBudget=false on 280s budget with 40s left")
		}
		// 180s budget -> 15% = 27s -> floored at 35s.
		pb180 := newPhaseBudget(context.Background(), 180*time.Second, now)
		if !pb180.hasSpecAuditorBudget(now.Add(145 * time.Second)) {
			t.Fatal("expected hasSpecAuditorBudget=true on 180s budget with 35s left")
		}
		if pb180.hasSpecAuditorBudget(now.Add(150 * time.Second)) {
			t.Fatal("expected hasSpecAuditorBudget=false on 180s budget with 30s left")
		}
		// auditorTimeout: min(rem/2, 90s) with 30s floor (clamped to rem).
		if got := pb460.auditorTimeout(now.Add(328 * time.Second)); got != 66*time.Second {
			t.Fatalf("auditorTimeout(rem=132s) = %s, want 66s", got)
		}
		if got := pb460.auditorTimeout(now.Add(240 * time.Second)); got != 90*time.Second {
			t.Fatalf("auditorTimeout(rem=220s) = %s, want 90s cap", got)
		}
		if got := pb460.auditorTimeout(now.Add(410 * time.Second)); got != 30*time.Second {
			t.Fatalf("auditorTimeout(rem=50s) = %s, want 30s floor", got)
		}
		if got := pb460.auditorTimeout(now.Add(440 * time.Second)); got != 20*time.Second {
			t.Fatalf("auditorTimeout(rem=20s) = %s, want 20s clamp", got)
		}

		// 900s budget: coordinator capped at 60s, wave capped at 210s.
		pb900 := newPhaseBudget(context.Background(), 900*time.Second, now)
		if got := pb900.coordinatorTimeout(now); got != 60*time.Second {
			t.Fatalf("900s coordinatorTimeout = %s, want 60s cap", got)
		}
		if got := pb900.waveTimeout(now, 1); got != 210*time.Second {
			t.Fatalf("900s waveTimeout = %s, want 210s cap", got)
		}

		// 150s budget: coordinator floored at 30s, wave floored at 60s.
		pb150 := newPhaseBudget(context.Background(), 150*time.Second, now)
		if got := pb150.coordinatorTimeout(now); got != 30*time.Second {
			t.Fatalf("150s coordinatorTimeout = %s, want 30s floor", got)
		}
		if got := pb150.waveTimeout(now.Add(20*time.Second), 1); got != 60*time.Second {
			t.Fatalf("150s waveTimeout = %s, want 60s floor", got)
		}
	})

	t.Run("slow Wave 0 worker bounded at phase timeout leaving budget for integrator", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/budget\n\ngo 1.22\n",
			"a.go":   "package budget\n\nfunc A() int { return 0 }\n",
		})
		var (
			mu          sync.Mutex
			w2TimedOut  bool
			integCalled bool
		)
		backend := funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "w1":
				return WorkerResult{Summary: "fast A", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "a.go"),
					[]byte("package budget\n\nfunc A() int { return 1 }\n"), 0o644)
			case "w2":
				// Stall until wave phase timeout cancels w2's context.
				<-ctx.Done()
				mu.Lock()
				w2TimedOut = errors.Is(ctx.Err(), context.DeadlineExceeded)
				mu.Unlock()
				return WorkerResult{}, ctx.Err()
			case "integrator-w0":
				if ctx.Err() != nil {
					return WorkerResult{}, ctx.Err()
				}
				mu.Lock()
				integCalled = true
				mu.Unlock()
				return WorkerResult{Summary: "takeover B", Tokens: 15}, os.WriteFile(filepath.Join(task.WorkDir, "b.go"),
					[]byte("package budget\n\nfunc B() int { return 2 }\n"), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		noContract := false
		noTW := false
		orch, err := New(Config{
			RepoDir:        repo,
			Prompt:         "Implement A and B",
			Strategy:       StrategyCollab,
			Workers:        2,
			MaxRetries:     0,
			WallBudget:     3 * time.Second,
			ContractFirst:  &noContract,
			WithTestWriter: &noTW,
			VerifyCmd:      []string{"go", "build", "./..."},
			Env:            []string{"GOTOOLCHAIN=local"},
			Backend:        backend,
			Subtasks: []SubtaskSpec{
				{WorkerID: "w1", OwnedPaths: []string{"a.go"}, Contract: "func A() int"},
				{WorkerID: "w2", OwnedPaths: []string{"b.go"}, Contract: "func B() int"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected integrator takeover after Wave 0 phase timeout to succeed, got %+v", res)
		}
		mu.Lock()
		gotW2Timeout := w2TimedOut
		gotInteg := integCalled
		mu.Unlock()
		if !gotW2Timeout || !gotInteg {
			t.Fatalf("expected w2TimedOut=true (%v) and integCalled=true (%v)", gotW2Timeout, gotInteg)
		}
		if _, err := os.Stat(filepath.Join(repo, "b.go")); err != nil {
			t.Fatalf("expected missing b.go completed by integrator: %v", err)
		}
	})

	t.Run("speculative Round 1 bounded at 55% leaving remaining budget for Round 2 synthesis", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{"score.txt": "0.0\n"})
		var (
			mu          sync.Mutex
			spec2Cancel bool
			synthRan    bool
		)
		backend := funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "spec-1":
				return WorkerResult{Summary: "fast 0.5", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "score.txt"), []byte("0.5\n"), 0o644)
			case "spec-2":
				<-ctx.Done()
				mu.Lock()
				spec2Cancel = errors.Is(ctx.Err(), context.DeadlineExceeded)
				mu.Unlock()
				return WorkerResult{}, ctx.Err()
			case "spec-synth-r2":
				if ctx.Err() != nil {
					return WorkerResult{}, ctx.Err()
				}
				mu.Lock()
				synthRan = true
				mu.Unlock()
				return WorkerResult{Summary: "synth 1.0", Tokens: 15}, os.WriteFile(filepath.Join(task.WorkDir, "score.txt"), []byte("1.0\n"), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		orch, err := New(Config{
			RepoDir:    repo,
			Prompt:     "Optimize score",
			Strategy:   StrategySpeculative,
			Workers:    2,
			Rounds:     2,
			WallBudget: 1200 * time.Millisecond,
			VerifyCmd:  []string{"bash", "-c", "echo SCORE=$(cat score.txt)"},
			Backend:    backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success || res.BestWorker != "spec-synth-r2" {
			t.Fatalf("expected spec-synth-r2 to win after Round 1 timeout, got %+v", res)
		}
		mu.Lock()
		gotCancel := spec2Cancel
		gotSynth := synthRan
		mu.Unlock()
		if !gotCancel || !gotSynth {
			t.Fatalf("expected spec2Cancel=true (%v) and synthRan=true (%v)", gotCancel, gotSynth)
		}
	})
}

func TestPerRoleAgentRouting(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/role\n\ngo 1.22\n",
	})
	var (
		mu     sync.Mutex
		agents = make(map[string]string)
	)
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		mu.Lock()
		agents[task.WorkerID] = task.Agent
		mu.Unlock()
		switch task.WorkerID {
		case "coordinator":
			plan := `{"shared_types":"","tasks":[` +
				`{"id":"w1","files":["a.go"],"contract":"func A() int"},` +
				`{"id":"w2","files":["b.go"],"contract":"func B() int"}` +
				`]}`
			return WorkerResult{Summary: plan, Tokens: 10}, nil
		case "w1":
			return WorkerResult{Summary: "a", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "a.go"), []byte("package role\n\nfunc A() int { return 0 }\n"), 0o644)
		case "w2":
			return WorkerResult{Summary: "b", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "b.go"), []byte("package role\n\nfunc B() int { return 2 }\n"), 0o644)
		case "w-test":
			src := "package role\n\nimport \"testing\"\n\nfunc TestAB(t *testing.T) { if A()!=1 || B()!=2 { t.Fatal(\"bad\") } }\n"
			return WorkerResult{Summary: "tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(src), 0o644)
		case "integrator-r1":
			return WorkerResult{Summary: "fix a", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "a.go"), []byte("package role\n\nfunc A() int { return 1 }\n"), 0o644)
		case "w-review":
			return WorkerResult{Summary: `{"verdict":"PASS","gaps":[]}`, Tokens: 5}, nil
		default:
			return WorkerResult{}, nil
		}
	}}

	orch, err := New(Config{
		RepoDir:          repo,
		Prompt:           "Implement A()=1 and B()=2",
		Strategy:         StrategyCollab,
		Workers:          2,
		AgentCoordinator: "agy",
		AgentWorker:      "fast",
		AgentIntegrator:  "claude",
		VerifyCmd:        []string{"go", "test", "./..."},
		Env:              []string{"GOTOOLCHAIN=local"},
		Backend:          backend,
	})
	if err != nil {
		t.Fatal(err)
	}
	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected success, got %+v", res)
	}
	want := map[string]string{
		"coordinator":   "agy",
		"w1":            "fast",
		"w2":            "fast",
		"w-test":        "fast",
		"integrator-r1": "claude",
		"w-review":      "agy",
	}
	mu.Lock()
	defer mu.Unlock()
	for id, wantAgent := range want {
		if got := agents[id]; got != wantAgent {
			t.Errorf("worker %s agent = %q, want %q", id, got, wantAgent)
		}
	}
}

func TestMonotonicCompileGuardRollbackInCollab(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod":   "module example.com/cguard\n\ngo 1.22\n",
		"lexer.go": "package cguard\n\nfunc A() int { return 0 }\nfunc B() int { return 0 }\n",
	})

	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		switch task.WorkerID {
		case "coordinator":
			plan := `{"shared_types":"","tasks":[` +
				`{"id":"w1","files":["lexer.go"],"contract":"func A() int and func B() int"},` +
				`{"id":"w2","files":["extra.go"],"contract":"func Extra() int"}` +
				`]}`
			return WorkerResult{Summary: plan, Tokens: 10}, nil
		case "w1":
			// Compiles cleanly, passes TestA, fails TestB.
			src := "package cguard\n\nfunc A() int { return 1 }\nfunc B() int { return 0 }\n"
			return WorkerResult{Summary: "w1", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "lexer.go"), []byte(src), 0o644)
		case "w2":
			src := "package cguard\n\nfunc Extra() int { return 7 }\n"
			return WorkerResult{Summary: "w2", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "extra.go"), []byte(src), 0o644)
		case "w-test":
			testSrc := `package cguard

import "testing"

func TestA(t *testing.T) { if A() != 1 { t.Fatal("A") } }
func TestB(t *testing.T) { if B() != 2 { t.Fatal("B") } }
`
			return WorkerResult{Summary: "tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(testSrc), 0o644)
		case "integrator-r1":
			// Still compiles, passes TestA, fails TestB (slight change).
			src := "package cguard\n\nfunc A() int { return 1 }\nfunc B() int { return 99 }\n"
			return WorkerResult{Summary: "r1", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "lexer.go"), []byte(src), 0o644)
		case "integrator-r2":
			// Breaks compilation with syntax error (like h04 lexer.go:119:1) -> MUST roll back!
			broken := "package cguard\n\nfunc A() int { return 1 }\nfunc B() int {\n"
			return WorkerResult{Summary: "r2 broken", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "lexer.go"), []byte(broken), 0o644)
		default:
			return WorkerResult{}, nil
		}
	}}

	withAudit := false
	orch, err := New(Config{
		RepoDir:         repo,
		Prompt:          "Implement A()=1, B()=2, Extra()=7.",
		Strategy:        StrategyCollab,
		Workers:         2,
		WithSpecAuditor: &withAudit,
		VerifyCmd:       []string{"go", "test", "./..."},
		Env:             []string{"GOTOOLCHAIN=local"},
		Backend:         backend,
	})
	if err != nil {
		t.Fatal(err)
	}

	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected collab monotonic compile-guard to roll back r2 and leave compiling repo, got %+v", res)
	}
	cmd := exec.Command("go", "build", "./...")
	cmd.Dir = repo
	cmd.Env = append(os.Environ(), "GOTOOLCHAIN=local")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("final repo must compile after rollback: %v\n%s", err, string(out))
	}
	raw, _ := os.ReadFile(filepath.Join(repo, "lexer.go"))
	if !strings.Contains(string(raw), "func B() int { return 99 }") {
		t.Fatalf("expected rollback to integrator-r1's compiling lexer.go, got:\n%s", string(raw))
	}
}

func TestOrchestratorStripsAgentCreatedTestFilesInCollab(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod":         "module example.com/striptest\n\ngo 1.22\n",
		"broker.go":      "package striptest\n\nfunc Run() int { return 0 }\n",
		"engine_test.go": "package striptest\n\nimport \"testing\"\n\nfunc TestEngine(t *testing.T) { _ = Run() }\n",
	})
	origSHAOut, err := exec.Command("git", "-C", repo, "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatal(err)
	}
	origSHA := strings.TrimSpace(string(origSHAOut))

	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		if err := os.WriteFile(filepath.Join(task.WorkDir, "broker.go"), []byte("package striptest\n\nfunc Run() int { return 42 }\n"), 0o644); err != nil {
			return WorkerResult{}, err
		}
		if err := os.WriteFile(filepath.Join(task.WorkDir, "broker_unit_test.go"), []byte("package striptest\n\ntype fakeClock struct{}\n"), 0o644); err != nil {
			return WorkerResult{}, err
		}
		return WorkerResult{Summary: "implement Run with unit test", Tokens: 30}, nil
	}}

	orch, err := New(Config{
		RepoDir:   repo,
		Prompt:    "Implement Run() returning 42.",
		Strategy:  StrategySingle,
		VerifyCmd: []string{"go", "test", "./..."},
		Env:       []string{"GOTOOLCHAIN=local"},
		Backend:   backend,
	})
	if err != nil {
		t.Fatal(err)
	}
	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected success, got %+v", res)
	}
	if _, err := os.Stat(filepath.Join(repo, "engine_test.go")); err != nil {
		t.Fatalf("starter engine_test.go should be preserved: %v", err)
	}
	if _, err := os.Stat(filepath.Join(repo, "broker_unit_test.go")); !os.IsNotExist(err) {
		t.Fatalf("agent-created broker_unit_test.go should be stripped")
	}
	diffOut, err := exec.Command("git", "-C", repo, "diff", origSHA, res.BaseSHA).Output()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(diffOut), "broker_unit_test.go") {
		t.Fatalf("broker_unit_test.go leaked into final git diff:\n%s", string(diffOut))
	}
}

func TestOptimizationEquivOracleRejectsBrokenFastPatch(t *testing.T) {
	// Starter repo: working reference implementation of SumByService where
	// service == "" sums across all services, plus a minimal smoke test that
	// only checks a non-empty service filter ("api") so a broken optimization
	// passes the starter test but fails w-equiv's differential oracle.
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/equivopt\n\ngo 1.22\n",
		"engine.go": `package equivopt

type Row struct {
	Service string
	Bytes   int
}

func SumByService(rows []Row, service string) int {
	total := 0
	for _, r := range rows {
		if service == "" || r.Service == service {
			total += r.Bytes
		}
	}
	return total
}
`,
		"engine_test.go": `package equivopt

import "testing"

func TestSmoke(t *testing.T) {
	rows := []Row{{Service: "api", Bytes: 10}, {Service: "db", Bytes: 25}}
	if got := SumByService(rows, "api"); got != 10 {
		t.Fatalf("got %d, want 10", got)
	}
}

func BenchmarkSumByService(b *testing.B) {
	rows := make([]Row, 256)
	for i := range rows {
		rows[i] = Row{Service: "api", Bytes: i}
	}
	for i := 0; i < b.N; i++ {
		_ = SumByService(rows, "api")
	}
}
`,
	})
	origSHAOut, err := exec.Command("git", "-C", repo, "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatal(err)
	}
	origSHA := strings.TrimSpace(string(origSHAOut))

	b := board.NewMemoryStore()
	defer b.Close()

	var (
		mu        sync.Mutex
		seenTasks = make(map[string]WorkerTask)
	)
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		mu.Lock()
		seenTasks[task.WorkerID] = task
		mu.Unlock()
		switch task.WorkerID {
		case "w-equiv":
			oracle := `package equivopt

import "testing"

func equivRefSum(rows []Row, service string) int {
	total := 0
	for _, r := range rows {
		if service == "" || r.Service == service {
			total += r.Bytes
		}
	}
	return total
}

func TestEquivEmptyFilter(t *testing.T) {
	rows := []Row{{Service: "api", Bytes: 10}, {Service: "db", Bytes: 25}}
	if got, want := SumByService(rows, ""), equivRefSum(rows, ""); got != want {
		t.Fatalf("SumByService(\"\") = %d, want %d", got, want)
	}
	if got, want := SumByService(nil, ""), 0; got != want {
		t.Fatalf("SumByService(nil, \"\") = %d, want %d", got, want)
	}
}
`
			return WorkerResult{Summary: "wrote equivalence oracle", Tokens: 20},
				os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(oracle), 0o644)
		case "spec-1":
			// Fast-but-wrong optimization: passes starter TestSmoke("api") and is
			// O(1) for BenchmarkSumByService, but returns 0 for service == "".
			brokenFast := `package equivopt

type Row struct {
	Service string
	Bytes   int
}

func SumByService(rows []Row, service string) int {
	if service == "" {
		return 0 // BUG: breaks empty filter equivalence
	}
	total := 0
	for i := range rows {
		if rows[i].Service == service {
			total += rows[i].Bytes
		}
	}
	return total
}
`
			return WorkerResult{Summary: "spec-1 fast but broken empty filter", Tokens: 25},
				os.WriteFile(filepath.Join(task.WorkDir, "engine.go"), []byte(brokenFast), 0o644)
		case "spec-2":
			// Correct optimization that preserves empty filter semantics.
			goodOpt := `package equivopt

type Row struct {
	Service string
	Bytes   int
}

func SumByService(rows []Row, service string) int {
	total := 0
	if service == "" {
		for i := range rows {
			total += rows[i].Bytes
		}
		return total
	}
	for i := range rows {
		if rows[i].Service == service {
			total += rows[i].Bytes
		}
	}
	return total
}
`
			return WorkerResult{Summary: "spec-2 correct optimization", Tokens: 25},
				os.WriteFile(filepath.Join(task.WorkDir, "engine.go"), []byte(goodOpt), 0o644)
		case "spec-synth-r2":
			// Also tries a broken shortcut (returns 0 on empty service); must be
			// rejected by w-equiv so spec-2 remains the accepted winner.
			brokenSynth := `package equivopt

type Row struct {
	Service string
	Bytes   int
}

func SumByService(rows []Row, service string) int {
	if service == "" {
		return -1 // BUG: breaks equivalence
	}
	total := 0
	for i := range rows {
		if rows[i].Service == service {
			total += rows[i].Bytes
		}
	}
	return total
}
`
			return WorkerResult{Summary: "synth-r2 broken empty filter", Tokens: 25},
				os.WriteFile(filepath.Join(task.WorkDir, "engine.go"), []byte(brokenSynth), 0o644)
		default:
			return WorkerResult{}, nil
		}
	}}

	orch, err := New(Config{
		RepoDir:             repo,
		Prompt:              "Optimize SumByService benchmark to < 35 ms without changing semantics (empty service matches all rows).",
		Strategy:            StrategySpeculative,
		Workers:             2,
		Rounds:              2,
		ThinkingLevel:       "MEDIUM",
		ThinkingLevelWorker: "LOW",
		VerifyCmd:           []string{"go", "test", "./..."},
		Env:                 []string{"GOTOOLCHAIN=local"},
		Board:               b,
		Backend:             backend,
	})
	if err != nil {
		t.Fatal(err)
	}
	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected success via correct spec-2 candidate, got %+v", res)
	}
	if res.BestWorker != "spec-2" {
		t.Fatalf("BestWorker = %q, want spec-2 (fast-but-wrong spec-1 and broken spec-synth-r2 must be rejected)", res.BestWorker)
	}

	mu.Lock()
	weq, sawEquiv := seenTasks["w-equiv"]
	synth, sawSynth := seenTasks["spec-synth-r2"]
	mu.Unlock()
	if !sawEquiv {
		t.Fatal("expected w-equiv worker to run in parallel in Round 1")
	}
	if weq.ThinkingLevel != "LOW" || weq.MaxTurns != DefaultEquivOracleMaxTurns {
		t.Fatalf("w-equiv config = (thinking=%q, maxTurns=%d), want (LOW, %d)", weq.ThinkingLevel, weq.MaxTurns, DefaultEquivOracleMaxTurns)
	}
	if !sawSynth || !strings.Contains(synth.Prompt, "TestEquivEmptyFilter") {
		t.Fatalf("spec-synth-r2 should receive equivalence oracle details in prompt (saw=%v)", sawSynth)
	}

	// Verify final repo passes the empty-filter behavior and has zero trace of swarm_contract_test.go.
	if _, err := os.Stat(filepath.Join(repo, contractTestFilename)); !os.IsNotExist(err) {
		t.Fatalf("%s leaked into final repo", contractTestFilename)
	}
	diffOut, err := exec.Command("git", "-C", repo, "diff", origSHA, res.BaseSHA).Output()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(diffOut), contractTestFilename) {
		t.Fatalf("%s leaked into final git diff:\n%s", contractTestFilename, string(diffOut))
	}
	if !strings.Contains(string(diffOut), "if service == \"\"") || strings.Contains(string(diffOut), "return -1") || strings.Contains(string(diffOut), "return 0 // BUG") {
		t.Fatalf("unexpected final diff:\n%s", string(diffOut))
	}
}

func TestSpeculativePartialDiffSalvage(t *testing.T) {
	orig := map[string]string{
		"go.mod": "module example.com/specsalvage\n\ngo 1.22\n",
		"lib.go": "package specsalvage\n\nfunc Compute() int { return 0 }\n",
		"lib_test.go": `package specsalvage

import "testing"

func TestCompute(t *testing.T) {
	if Compute() != 42 {
		t.Fatalf("got %d, want 42", Compute())
	}
}
`,
	}
	repo := initGoRepo(t, orig)
	goodPatch := makeGitDiff(t, orig, map[string]string{
		"lib.go": "package specsalvage\n\nfunc Compute() int { return 42 }\n",
	})

	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		switch task.WorkerID {
		case "spec-1":
			return WorkerResult{
				Summary: "salvaged fix",
				Tokens:  100,
				Partial: true,
				Patch:   goodPatch,
				Error:   "max turns reached (32)",
			}, errors.New("worker spec-1 turn failed (salvaged=true): max turns reached (32)")
		default:
			return WorkerResult{Tokens: 50}, errors.New("failed with no edits")
		}
	}}

	withTW := false
	orch, err := New(Config{
		RepoDir:        repo,
		Prompt:         "Fix bug so Compute() returns 42.",
		Strategy:       StrategySpeculative,
		Workers:        2,
		WithTestWriter: &withTW,
		VerifyCmd:      []string{"go", "test", "-race", "./..."},
		Env:            []string{"GOTOOLCHAIN=local"},
		Backend:        backend,
	})
	if err != nil {
		t.Fatal(err)
	}
	res := orch.Run(context.Background())
	if !res.Success || res.BestWorker != "spec-1" {
		t.Fatalf("expected speculative salvage to pass with spec-1, got %+v", res)
	}
}

func TestSpecAuditorRaceRegressionGuard(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/auditrace\n\ngo 1.22\n",
		"store.go": `package auditrace

import "sync"

type Store struct {
	mu sync.Mutex
	n  int
}

func (s *Store) Inc() {
	s.mu.Lock()
	s.n++
	s.mu.Unlock()
}

func (s *Store) Get() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.n
}
`,
	})

	var (
		mu          sync.Mutex
		auditPrompt string
	)
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		switch task.WorkerID {
		case "b1", "b2":
			clean := `package auditrace

import "sync"

type Store struct {
	mu sync.Mutex
	n  int
}

func (s *Store) Inc() {
	s.mu.Lock()
	s.n++
	s.mu.Unlock()
}

func (s *Store) Get() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.n
}
`
			return WorkerResult{Summary: "clean", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "store.go"), []byte(clean+"// ok\n"), 0o644)
		case "w-test", "w-test-chaos":
			testSrc := `package auditrace

import (
	"sync"
	"testing"
)

func TestChaosConcurrentStore(t *testing.T) {
	var s Store
	start := make(chan struct{})
	var ready, wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		ready.Add(1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			ready.Done()
			<-start
			for j := 0; j < 200; j++ {
				s.Inc()
				_ = s.Get()
			}
		}()
	}
	ready.Wait()
	close(start)
	wg.Wait()
}
`
			target := "swarm_contract_test.go"
			if task.WorkerID == "w-test-chaos" {
				target = "swarm_contract_chaos_test.go"
			}
			return WorkerResult{Summary: "race tests", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, target), []byte(testSrc), 0o644)
		case "w-test-spec":
			testSrc := `package auditrace

import "testing"

func TestSpecBasicStore(t *testing.T) {
	var s Store
	s.Inc()
	if s.Get() != 1 {
		t.Fatalf("got %d, want 1", s.Get())
	}
}
`
			return WorkerResult{Summary: "spec tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(testSrc), 0o644)
		case "w-review":
			return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["Optimize Get lock contention"]}`, Tokens: 10}, nil
		case "integrator-audit":
			mu.Lock()
			auditPrompt = task.Prompt
			mu.Unlock()
			// Introduce a real DATA RACE in Get() (reads s.n without holding s.mu).
			racy := `package auditrace

import "sync"

type Store struct {
	mu sync.Mutex
	n  int
}

func (s *Store) Inc() {
	s.mu.Lock()
	s.n++
	s.mu.Unlock()
}

func (s *Store) Get() int {
	return s.n
}
`
			return WorkerResult{Summary: "racy optimization", Tokens: 25}, os.WriteFile(filepath.Join(task.WorkDir, "store.go"), []byte(racy), 0o644)
		default:
			return WorkerResult{}, nil
		}
	}}

	withAudit := true
	orch, err := New(Config{
		RepoDir:         repo,
		Prompt:          "Implement concurrent Store.",
		Strategy:        StrategyTournament,
		Workers:         2,
		WallBudget:      180 * time.Second,
		WithSpecAuditor: &withAudit,
		VerifyCmd:       []string{"go", "test", "-race", "-count=1", "./..."},
		Env:             []string{"GOTOOLCHAIN=local"},
		Backend:         backend,
	})
	if err != nil {
		t.Fatal(err)
	}
	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected rollback of racy integrator-audit to preserve clean commit, got %+v", res)
	}
	mu.Lock()
	gotPrompt := auditPrompt
	mu.Unlock()
	if !strings.Contains(gotPrompt, "go test -race -count=1 -timeout 20s ./...") || !strings.Contains(gotPrompt, "without creating extra test files") {
		t.Fatalf("expected integrator-audit prompt to require -race -count=1 and no extra test files, got:\n%s", gotPrompt)
	}
	finalSrc, err := os.ReadFile(filepath.Join(repo, "store.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(finalSrc), "defer s.mu.Unlock()") {
		t.Fatalf("expected racy integrator-audit change to be rolled back, got:\n%s", string(finalSrc))
	}
}

func TestSpeculativeOptProfileGuidedRound3(t *testing.T) {
	makeRepo := func(t *testing.T) string {
		t.Helper()
		return initGoRepo(t, map[string]string{
			"go.mod": "module example.com/optr3\n\ngo 1.22\n",
			"engine.go": `package optr3

import "time"

func Compute(filter string) int {
	time.Sleep(40 * time.Millisecond)
	if filter == "" {
		return 100
	}
	return 10
}
`,
			"engine_test.go": `package optr3

import "testing"

func TestComputeBasic(t *testing.T) {
	if got := Compute("a"); got != 10 {
		t.Fatalf("got %d, want 10", got)
	}
}

func BenchmarkCompute(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = Compute("a")
	}
}
`,
		})
	}

	equivSrc := `package optr3

import "testing"

func TestEquivEmptyFilter(t *testing.T) {
	if got := Compute(""); got != 100 {
		t.Fatalf("Compute(\"\") = %d, want 100", got)
	}
}
`
	implWithDelay := func(ms int, emptyRet int) string {
		return fmt.Sprintf(`package optr3

import "time"

func Compute(filter string) int {
	time.Sleep(%d * time.Millisecond)
	if filter == "" {
		return %d
	}
	return 10
}
`, ms, emptyRet)
	}

	runCase := func(t *testing.T, wallBudget time.Duration, r3DelayMs, r3EmptyRet int) (RunResult, map[string]string) {
		t.Helper()
		repo := makeRepo(t)
		b := board.NewMemoryStore()
		defer b.Close()

		var (
			mu      sync.Mutex
			prompts = map[string]string{}
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			mu.Lock()
			prompts[task.WorkerID] = task.Prompt
			mu.Unlock()
			switch task.WorkerID {
			case "w-equiv":
				return WorkerResult{Summary: "equiv oracle", Tokens: 10},
					os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(equivSrc), 0o644)
			case "spec-1":
				return WorkerResult{Summary: "r1 35ms", Tokens: 15},
					os.WriteFile(filepath.Join(task.WorkDir, "engine.go"), []byte(implWithDelay(35, 100)), 0o644)
			case "spec-2":
				return WorkerResult{Summary: "r1 30ms", Tokens: 15},
					os.WriteFile(filepath.Join(task.WorkDir, "engine.go"), []byte(implWithDelay(30, 100)), 0o644)
			case "spec-synth-r2":
				return WorkerResult{Summary: "r2 18ms", Tokens: 20},
					os.WriteFile(filepath.Join(task.WorkDir, "engine.go"), []byte(implWithDelay(18, 100)), 0o644)
			case "spec-synth-r3":
				return WorkerResult{Summary: "r3 attempt", Tokens: 20},
					os.WriteFile(filepath.Join(task.WorkDir, "engine.go"), []byte(implWithDelay(r3DelayMs, r3EmptyRet)), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		orch, err := New(Config{
			RepoDir:    repo,
			Prompt:     "Optimize Compute benchmark latency to < 10 ms while preserving exact semantics.",
			Strategy:   StrategySpeculative,
			Workers:    2,
			Rounds:     2,
			WallBudget: wallBudget,
			VerifyCmd:  []string{"go", "test", "./..."},
			Env:        []string{"GOTOOLCHAIN=local"},
			Board:      b,
			Backend:    backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		return res, prompts
	}

	t.Run("adopts strictly faster w-equiv-clean spec-synth-r3 with Round 2 profile summary", func(t *testing.T) {
		res, prompts := runCase(t, 240*time.Second, 2, 100)
		if !res.Success || res.BestWorker != "spec-synth-r3" {
			t.Fatalf("expected spec-synth-r3 to be adopted, got %+v", res)
		}
		p3, ok := prompts["spec-synth-r3"]
		if !ok {
			t.Fatal("expected spec-synth-r3 to run")
		}
		for _, want := range []string{
			"Round 2 reached ",
			"eliminate the top remaining CPU/alloc bottleneck in the fresh pprof profile while keeping w-equiv green!",
			"BenchmarkCompute",
			"TestEquivEmptyFilter",
			"Existing starter files in /workspace:",
			"(File contents omitted",
			"surgical patch_file",
		} {
			if !strings.Contains(p3, want) {
				t.Fatalf("spec-synth-r3 prompt missing %q:\n%s", want, p3)
			}
		}
		if strings.Contains(p3, "### /workspace/engine.go") {
			t.Fatalf("spec-synth-r3 prompt should use localized file inventory rather than inlining engine.go:\n%s", p3)
		}
		p2 := prompts["spec-synth-r2"]
		for _, want := range []string{"Existing starter files in /workspace:", "(File contents omitted", "surgical patch_file"} {
			if !strings.Contains(p2, want) {
				t.Fatalf("spec-synth-r2 prompt missing %q:\n%s", want, p2)
			}
		}
		if strings.Contains(p2, "### /workspace/engine.go") {
			t.Fatalf("spec-synth-r2 prompt should use localized file inventory rather than inlining engine.go:\n%s", p2)
		}
		for _, fullWorker := range []string{"w-equiv", "spec-1"} {
			if !strings.Contains(prompts[fullWorker], "### /workspace/engine.go") {
				t.Fatalf("%s prompt should keep full inlined starter files:\n%s", fullWorker, prompts[fullWorker])
			}
		}
	})

	t.Run("rejects slower spec-synth-r3 and keeps spec-synth-r2", func(t *testing.T) {
		res, prompts := runCase(t, 240*time.Second, 35, 100)
		if !res.Success || res.BestWorker != "spec-synth-r2" {
			t.Fatalf("expected slower spec-synth-r3 to keep spec-synth-r2, got %+v", res)
		}
		if _, ok := prompts["spec-synth-r3"]; !ok {
			t.Fatal("expected spec-synth-r3 to run")
		}
	})

	t.Run("rejects faster spec-synth-r3 that breaks w-equiv", func(t *testing.T) {
		res, prompts := runCase(t, 240*time.Second, 1, 0)
		if !res.Success || res.BestWorker != "spec-synth-r2" {
			t.Fatalf("expected equiv-failing spec-synth-r3 to keep spec-synth-r2, got %+v", res)
		}
		if _, ok := prompts["spec-synth-r3"]; !ok {
			t.Fatal("expected spec-synth-r3 to run")
		}
	})

	t.Run("skips spec-synth-r3 when remaining wall budget is below 100s", func(t *testing.T) {
		res, prompts := runCase(t, 60*time.Second, 2, 100)
		if !res.Success || res.BestWorker != "spec-synth-r2" {
			t.Fatalf("expected spec-synth-r2 winner under tight wall budget, got %+v", res)
		}
		if _, ok := prompts["spec-synth-r3"]; ok {
			t.Fatal("expected spec-synth-r3 to be skipped when <100s wall budget remains")
		}
	})
}
