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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/board"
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

		orch, err := New(Config{
			RepoDir:   repo,
			Prompt:    "Build a KV store with WAL and Store",
			Strategy:  StrategyCollab,
			Workers:   2,
			VerifyCmd: []string{"go", "build", "./..."},
			Env:       []string{"GOTOOLCHAIN=local"},
			Board:     b,
			Backend:   backend,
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

		orch, err := New(Config{
			RepoDir:   repo,
			Prompt:    "Return 2 from A and B",
			Strategy:  StrategyCollab,
			Workers:   2,
			VerifyCmd: []string{"go", "build", "./..."},
			Env:       []string{"GOTOOLCHAIN=local"},
			Board:     b,
			Backend:   backend,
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
		Prompt:    "Optimize A",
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
