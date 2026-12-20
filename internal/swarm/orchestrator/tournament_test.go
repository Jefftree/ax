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
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/board"
)

func TestTournamentCrossPollinationAndTestStripping(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/tourn\n\ngo 1.22\n",
		"broker.go": `package tourn

func A() int { return 0 }
func B() int { return 0 }
func C() int { return 0 }
`,
		"engine_test.go": `package tourn

import "testing"

func TestStarterEngine(t *testing.T) {
	_ = A()
}
`,
	})
	origSHAOut, err := exec.Command("git", "-C", repo, "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatal(err)
	}
	origSHA := strings.TrimSpace(string(origSHAOut))

	var (
		mu           sync.Mutex
		synthPrompt  string
		calledWorker []string
	)
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		mu.Lock()
		calledWorker = append(calledWorker, task.WorkerID)
		mu.Unlock()

		switch task.WorkerID {
		case "b1":
			// b1 passes TestA + TestB, fails TestC; also leaves an unused "fmt"
			// import AND creates broker_unit_test.go defining fakeClock (which
			// would collide with w-test's fakeClock if not stripped!).
			src := `package tourn

import (
	"fmt"
	"strings"
)

func A() int { return len(strings.TrimSpace("a")) }
func B() int { return 2 }
func C() int { return 999 }
`
			if err := os.WriteFile(filepath.Join(task.WorkDir, "broker.go"), []byte(src), 0o644); err != nil {
				return WorkerResult{}, err
			}
			unitTest := "package tourn\n\ntype fakeClock struct{ now int }\n"
			if err := os.WriteFile(filepath.Join(task.WorkDir, "broker_unit_test.go"), []byte(unitTest), 0o644); err != nil {
				return WorkerResult{}, err
			}
			return WorkerResult{Summary: "b1 impl", Tokens: 100}, nil

		case "b2":
			// b2 fails TestA and TestB, passes TestC.
			src := `package tourn

func A() int { return 0 }
func B() int { return 0 }
func C() int { return 3 }
`
			if err := os.WriteFile(filepath.Join(task.WorkDir, "broker.go"), []byte(src), 0o644); err != nil {
				return WorkerResult{}, err
			}
			return WorkerResult{Summary: "b2 impl", Tokens: 100}, nil

		case "w-test-spec":
			// Defines fakeClock too — succeeds only because b1's broker_unit_test.go was stripped!
			testSrc := `package tourn

import "testing"

type fakeClock struct{}

func TestA(t *testing.T) {
	var _ fakeClock
	if got := A(); got != 1 {
		t.Fatalf("A() = %d, want 1", got)
	}
}

func TestB(t *testing.T) {
	if got := B(); got != 2 {
		t.Fatalf("B() = %d, want 2", got)
	}
}
`
			if err := os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(testSrc), 0o644); err != nil {
				return WorkerResult{}, err
			}
			return WorkerResult{Summary: "spec contract tests", Tokens: 25}, nil

		case "w-test-chaos":
			testSrc := `package tourn

import "testing"

func TestC(t *testing.T) {
	if got := C(); got != 3 {
		t.Fatalf("C() = %d, want 3", got)
	}
}
`
			if err := os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(testSrc), 0o644); err != nil {
				return WorkerResult{}, err
			}
			return WorkerResult{Summary: "chaos contract tests", Tokens: 25}, nil

		case "synth-r2":
			mu.Lock()
			synthPrompt = task.Prompt
			mu.Unlock()
			// Graft b2's fix for C() onto b1's A()+B(), and also write a stray test file.
			fixed := `package tourn

import "strings"

func A() int { return len(strings.TrimSpace("a")) }
func B() int { return 2 }
func C() int { return 3 }
`
			if err := os.WriteFile(filepath.Join(task.WorkDir, "broker.go"), []byte(fixed), 0o644); err != nil {
				return WorkerResult{}, err
			}
			if err := os.WriteFile(filepath.Join(task.WorkDir, "synth_debug_test.go"), []byte("package tourn\n"), 0o644); err != nil {
				return WorkerResult{}, err
			}
			return WorkerResult{Summary: "grafted C fix from b2", Tokens: 80}, nil

		case "w-review":
			return WorkerResult{Summary: `{"verdict":"PASS","gaps":[]}`, Tokens: 10}, nil

		default:
			return WorkerResult{}, nil
		}
	}}

	withAudit := false
	orch, err := New(Config{
		RepoDir:         repo,
		Prompt:          "Implement A()=1, B()=2, C()=3.",
		Strategy:        StrategyTournament,
		Workers:         2,
		WithSpecAuditor: &withAudit,
		VerifyCmd:       []string{"go", "test", "-race", "./..."},
		Env:             []string{"GOTOOLCHAIN=local"},
		Backend:         backend,
	})
	if err != nil {
		t.Fatal(err)
	}

	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected tournament success, got %+v", res)
	}
	if res.Strategy != StrategyTournament {
		t.Fatalf("Strategy = %q, want %q", res.Strategy, StrategyTournament)
	}
	if res.BestWorker != "synth-r2" {
		t.Fatalf("BestWorker = %q, want synth-r2", res.BestWorker)
	}
	if res.BestScore != 1.0 {
		t.Fatalf("BestScore = %f, want 1.0", res.BestScore)
	}

	// Verify synth-r2 received cross-pollination telling it b2 passed TestC + b2's diff.
	mu.Lock()
	gotSynthPrompt := synthPrompt
	mu.Unlock()
	if !strings.Contains(gotSynthPrompt, "Builder b2 PASSED TestC") {
		t.Fatalf("expected cross-pollination hint for TestC in synth-r2 prompt, got:\n%s", gotSynthPrompt)
	}
	if !strings.Contains(gotSynthPrompt, "func C() int { return 3 }") {
		t.Fatalf("expected b2's diff in synth-r2 prompt, got:\n%s", gotSynthPrompt)
	}

	// Verify starter engine_test.go is preserved while ALL newly-added *_test.go files are stripped.
	if _, err := os.Stat(filepath.Join(repo, "engine_test.go")); err != nil {
		t.Fatalf("starter engine_test.go should be preserved: %v", err)
	}
	for _, stripped := range []string{"broker_unit_test.go", "swarm_contract_test.go", "swarm_contract_spec_test.go", "swarm_contract_chaos_test.go", "synth_debug_test.go"} {
		if _, err := os.Stat(filepath.Join(repo, stripped)); !os.IsNotExist(err) {
			t.Fatalf("newly-added %s leaked into final repo (err=%v)", stripped, err)
		}
	}
	diffOut, err := exec.Command("git", "-C", repo, "diff", origSHA, res.BaseSHA).Output()
	if err != nil {
		t.Fatal(err)
	}
	for _, leaked := range []string{"broker_unit_test.go", "swarm_contract_test.go", "swarm_contract_spec_test.go", "swarm_contract_chaos_test.go", "synth_debug_test.go"} {
		if strings.Contains(string(diffOut), leaked) {
			t.Fatalf("%s leaked into final git diff:\n%s", leaked, string(diffOut))
		}
	}

	// Verify final production code passes all checks.
	brokerSrc, err := os.ReadFile(filepath.Join(repo, "broker.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(brokerSrc), "func C() int { return 3 }") {
		t.Fatalf("expected final broker.go to have C()=3, got:\n%s", string(brokerSrc))
	}
}

func TestTournamentMonotonicRegressionGuard(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/guard\n\ngo 1.22\n",
		"lexer.go": `package guard

func A() int { return 0 }
func B() int { return 0 }
func C() int { return 0 }
`,
	})

	var (
		mu         sync.Mutex
		sawSynthR2 bool
	)
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		switch task.WorkerID {
		case "b1":
			src := `package guard

func A() int { return 1 }
func B() int { return 2 }
func C() int { return 0 }
`
			return WorkerResult{Summary: "b1 2/3", Tokens: 50}, os.WriteFile(filepath.Join(task.WorkDir, "lexer.go"), []byte(src), 0o644)
		case "b2":
			// Non-compiling syntax error.
			bad := "package guard\n\nfunc A() int {\n"
			return WorkerResult{Summary: "b2 broken", Tokens: 50}, os.WriteFile(filepath.Join(task.WorkDir, "lexer.go"), []byte(bad), 0o644)
		case "w-test":
			testSrc := `package guard

import "testing"

func TestA(t *testing.T) { if A() != 1 { t.Fatal("A") } }
func TestB(t *testing.T) { if B() != 2 { t.Fatal("B") } }
func TestC(t *testing.T) { if C() != 3 { t.Fatal("C") } }
`
			return WorkerResult{Summary: "tests", Tokens: 30}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(testSrc), 0o644)
		case "synth-r2":
			mu.Lock()
			sawSynthR2 = true
			mu.Unlock()
			// Introduce a syntax error (simulating timeout truncation at lexer.go:119:1).
			broken := "package guard\n\nfunc A() int { return 1 }\nfunc B() int {\n"
			return WorkerResult{Summary: "truncated syntax error", Tokens: 40}, os.WriteFile(filepath.Join(task.WorkDir, "lexer.go"), []byte(broken), 0o644)
		default:
			return WorkerResult{}, nil
		}
	}}

	withAudit := false
	dualFalse := false
	orch, err := New(Config{
		RepoDir:            repo,
		Prompt:             "Implement A()=1, B()=2, C()=3.",
		Strategy:           StrategyTournament,
		Workers:            2,
		WallBudget:         60 * time.Second, // <90s remaining so synth-r3 is skipped
		WithDualTestOracle: &dualFalse,       // explicitly exercise legacy single w-test path
		WithSpecAuditor:    &withAudit,
		VerifyCmd:          []string{"go", "test", "./..."},
		Env:                []string{"GOTOOLCHAIN=local"},
		Backend:            backend,
	})
	if err != nil {
		t.Fatal(err)
	}

	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected tournament to preserve compiling b1 after rejecting broken synth-r2, got %+v", res)
	}
	if res.BestWorker != "b1" {
		t.Fatalf("BestWorker = %q, want b1", res.BestWorker)
	}
	mu.Lock()
	gotSynth := sawSynthR2
	mu.Unlock()
	if !gotSynth {
		t.Fatal("expected synth-r2 to run")
	}

	// Final repo must compile cleanly with b1's 2/3 implementation and zero leaked test files.
	cmd := exec.Command("go", "build", "./...")
	cmd.Dir = repo
	cmd.Env = append(os.Environ(), "GOTOOLCHAIN=local")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("final repo failed go build ./...: %v\n%s", err, string(out))
	}
	raw, _ := os.ReadFile(filepath.Join(repo, "lexer.go"))
	if !strings.Contains(string(raw), "func B() int { return 2 }") {
		t.Fatalf("expected b1's compiling lexer.go preserved, got:\n%s", string(raw))
	}
	if _, err := os.Stat(filepath.Join(repo, "swarm_contract_test.go")); !os.IsNotExist(err) {
		t.Fatalf("swarm_contract_test.go leaked into final repo")
	}
}

func TestTournamentCaseAAuditorRound3AndOptDelegation(t *testing.T) {
	t.Run("Case A runs w-review and integrator-audit on 100pct pass", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod":  "module example.com/casea\n\ngo 1.22\n",
			"math.go": "package casea\n\nfunc Div(a, b int) int { return 0 }\n",
		})
		var (
			mu            sync.Mutex
			sawReview     bool
			sawAuditFix   bool
			sawSynthRound bool
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "b1":
				src := "package casea\n\nfunc Div(a, b int) int { return a / b }\n"
				return WorkerResult{Summary: "b1 div", Tokens: 40}, os.WriteFile(filepath.Join(task.WorkDir, "math.go"), []byte(src), 0o644)
			case "b2":
				src := "package casea\n\nfunc Div(a, b int) int { return 0 }\n"
				return WorkerResult{Summary: "b2 stub", Tokens: 40}, os.WriteFile(filepath.Join(task.WorkDir, "math.go"), []byte(src), 0o644)
			case "w-test-spec":
				src := "package casea\n\nimport \"testing\"\n\nfunc TestSpecDiv(t *testing.T) { if Div(6, 2) != 3 { t.Fatal(\"bad\") } }\n"
				return WorkerResult{Summary: "spec tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)
			case "w-test-chaos":
				src := "package casea\n\nimport \"testing\"\n\nfunc TestChaosDiv(t *testing.T) { if Div(10, 2) != 5 { t.Fatal(\"bad\") } }\n"
				return WorkerResult{Summary: "chaos tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(src), 0o644)
			case "w-review":
				mu.Lock()
				sawReview = true
				mu.Unlock()
				return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["Div(a, 0) panics instead of returning 0"]}`, Tokens: 15}, nil
			case "integrator-audit":
				mu.Lock()
				sawAuditFix = true
				mu.Unlock()
				src := "package casea\n\nfunc Div(a, b int) int { if b == 0 { return 0 }; return a / b }\n"
				if err := os.WriteFile(filepath.Join(task.WorkDir, "math.go"), []byte(src), 0o644); err != nil {
					return WorkerResult{}, err
				}
				testSrc := "package casea\n\nimport \"testing\"\n\nfunc TestSpecDiv(t *testing.T) { if Div(6, 2) != 3 || Div(6, 0) != 0 { t.Fatal(\"bad\") } }\n"
				return WorkerResult{Summary: "fix div by zero", Tokens: 25}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(testSrc), 0o644)
			case "synth-r2", "synth-r3":
				mu.Lock()
				sawSynthRound = true
				mu.Unlock()
				return WorkerResult{}, nil
			default:
				return WorkerResult{}, nil
			}
		}}

		withAudit := true
		orch, err := New(Config{
			RepoDir:         repo,
			Prompt:          "Implement Div(a, b int) int returning 0 when b==0.",
			Strategy:        StrategyTournament,
			Workers:         2,
			WallBudget:      180 * time.Second,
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
			t.Fatalf("expected Case A success, got %+v", res)
		}
		mu.Lock()
		gotReview, gotAudit, gotSynth := sawReview, sawAuditFix, sawSynthRound
		mu.Unlock()
		if !gotReview || !gotAudit || gotSynth {
			t.Fatalf("got review=%v audit=%v synth=%v, want true/true/false", gotReview, gotAudit, gotSynth)
		}
		raw, _ := os.ReadFile(filepath.Join(repo, "math.go"))
		if !strings.Contains(string(raw), "b == 0") {
			t.Fatalf("expected integrator-audit fix persisted, got:\n%s", string(raw))
		}
		for _, f := range []string{"swarm_contract_test.go", "swarm_contract_spec_test.go", "swarm_contract_chaos_test.go"} {
			if _, err := os.Stat(filepath.Join(repo, f)); !os.IsNotExist(err) {
				t.Fatalf("%s leaked into repo", f)
			}
		}
	})

	t.Run("Round 3 synth-r3 runs when >=90s remains and converges", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/r3\n\ngo 1.22\n",
			"lib.go": "package r3\n\nfunc A() int { return 0 }\nfunc B() int { return 0 }\nfunc C() int { return 0 }\n",
		})
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "b1":
				return WorkerResult{Summary: "b1 1/3", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"),
					[]byte("package r3\n\nfunc A() int { return 1 }\nfunc B() int { return 0 }\nfunc C() int { return 0 }\n"), 0o644)
			case "b2":
				return WorkerResult{Summary: "b2 0/3", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"),
					[]byte("package r3\n\nfunc A() int { return 0 }\nfunc B() int { return 0 }\nfunc C() int { return 0 }\n"), 0o644)
			case "w-test-spec":
				src := "package r3\n\nimport \"testing\"\n\nfunc TestA(t *testing.T){if A()!=1{t.Fail()}}\nfunc TestB(t *testing.T){if B()!=2{t.Fail()}}\n"
				return WorkerResult{Summary: "spec tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)
			case "w-test-chaos":
				src := "package r3\n\nimport \"testing\"\n\nfunc TestC(t *testing.T){if C()!=3{t.Fail()}}\n"
				return WorkerResult{Summary: "chaos tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(src), 0o644)
			case "synth-r2":
				return WorkerResult{Summary: "r2 2/3", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"),
					[]byte("package r3\n\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 0 }\n"), 0o644)
			case "synth-r3":
				return WorkerResult{Summary: "r3 3/3", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"),
					[]byte("package r3\n\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		withAudit := false
		orch, err := New(Config{
			RepoDir:         repo,
			Prompt:          "Implement A=1, B=2, C=3.",
			Strategy:        StrategyTournament,
			Workers:         2,
			WallBudget:      300 * time.Second, // plenty >=90s remaining for synth-r3
			WithSpecAuditor: &withAudit,
			VerifyCmd:       []string{"go", "test", "./..."},
			Env:             []string{"GOTOOLCHAIN=local"},
			Backend:         backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success || res.BestWorker != "synth-r3" || res.BestScore != 1.0 {
			t.Fatalf("expected synth-r3 1.0 pass, got %+v", res)
		}
	})

	t.Run("optimization prompt delegates cleanly to speculative speed ranking", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/topt\n\ngo 1.22\n",
			"work.go": `package topt

import "time"

func Work() { time.Sleep(20 * time.Millisecond) }
`,
			"work_test.go": `package topt

import "testing"

func TestWork(t *testing.T) { Work() }
`,
		})
		var (
			mu      sync.Mutex
			workers []string
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			mu.Lock()
			workers = append(workers, task.WorkerID)
			mu.Unlock()
			switch task.WorkerID {
			case "spec-1":
				return WorkerResult{Summary: "medium", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "work.go"),
					[]byte("package topt\n\nimport \"time\"\n\nfunc Work() { time.Sleep(250 * time.Millisecond) }\n"), 0o644)
			case "spec-2":
				return WorkerResult{Summary: "fast", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "work.go"),
					[]byte("package topt\n\nfunc Work() {}\n"), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}
		orch, err := New(Config{
			RepoDir:   repo,
			Prompt:    "Optimize Work() to reduce latency and improve benchmark throughput.",
			Strategy:  StrategyTournament,
			Workers:   2,
			Rounds:    1,
			VerifyCmd: []string{"go", "test", "./..."},
			Env:       []string{"GOTOOLCHAIN=local"},
			Backend:   backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success || res.BestWorker != "spec-2" {
			t.Fatalf("expected speculative opt delegation winning spec-2, got %+v (workers=%v)", res, workers)
		}
	})
}

func TestTournamentBuilderDiversityConfig(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod":  "module example.com/div\n\ngo 1.22\n",
		"main.go": "package div\n\nfunc X() int { return 0 }\n",
	})
	var (
		mu    sync.Mutex
		tasks = make(map[string]WorkerTask)
	)
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		mu.Lock()
		tasks[task.WorkerID] = task
		mu.Unlock()
		switch task.WorkerID {
		case "b1":
			return WorkerResult{Summary: task.WorkerID, Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "main.go"),
				[]byte("package div\n\nfunc X() int { return 2 }\n"), 0o644)
		case "b2", "b3":
			return WorkerResult{Summary: task.WorkerID, Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "main.go"),
				[]byte("package div\n\nfunc X() int { return 3 }\n"), 0o644)
		case "w-test-spec":
			return WorkerResult{Summary: "spec tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"),
				[]byte("package div\n\nimport \"testing\"\n\nfunc TestSpecX(t *testing.T) { if X() != 1 { t.Fatal(\"bad\") } }\nfunc TestSpecY(t *testing.T) { if X()+1 != 2 { t.Fatal(\"bad\") } }\n"), 0o644)
		case "w-test-chaos":
			return WorkerResult{Summary: "chaos tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"),
				[]byte("package div\n\nimport \"testing\"\n\nfunc TestChaosX(t *testing.T) { if X() != 1 { t.Fatal(\"bad\") } }\n"), 0o644)
		case "synth-r2":
			return WorkerResult{Summary: "fixed X", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "main.go"),
				[]byte("package div\n\nfunc X() int { return 1 }\n"), 0o644)
		case "w-review":
			return WorkerResult{Summary: `{"verdict":"PASS","gaps":[]}`, Tokens: 10}, nil
		default:
			return WorkerResult{}, nil
		}
	}}

	withAudit := true
	orch, err := New(Config{
		RepoDir:             repo,
		Prompt:              "Implement X()=1.",
		Strategy:            StrategyTournament,
		Workers:             3,
		ModelCoordinator:    "gemini-4-neon",
		ModelWorker:         "gemini-3-flash-preview",
		ThinkingLevel:       "MEDIUM",
		ThinkingLevelWorker: "LOW",
		WithSpecAuditor:     &withAudit,
		VerifyCmd:           []string{"go", "test", "./..."},
		Env:                 []string{"GOTOOLCHAIN=local"},
		Backend:             backend,
	})
	if err != nil {
		t.Fatal(err)
	}
	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected success, got %+v", res)
	}

	mu.Lock()
	defer mu.Unlock()
	check := func(id, wantModel, wantTL string, wantTemp float64) {
		t.Helper()
		tk, ok := tasks[id]
		if !ok {
			t.Fatalf("builder %s was not invoked", id)
		}
		if tk.Model != wantModel {
			t.Errorf("%s model = %q, want %q", id, tk.Model, wantModel)
		}
		if tk.ThinkingLevel != wantTL {
			t.Errorf("%s thinkingLevel = %q, want %q", id, tk.ThinkingLevel, wantTL)
		}
		if tk.Temperature == nil || *tk.Temperature != wantTemp {
			t.Errorf("%s temp = %v, want %v", id, tk.Temperature, wantTemp)
		}
		if !strings.Contains(tk.Prompt, "Write 1-2 files per tool call") {
			t.Errorf("%s prompt missing incremental-write instruction", id)
		}
	}
	// Phase-1 builders (b1, b2, b3) and w-test-chaos use ThinkingLevelWorker (LOW)
	// to prevent Turn-1 stalls, while w-test-spec, Phase-2 synth-r2, and w-review
	// use MEDIUM thinking.
	check("b1", "gemini-4-neon", "LOW", 0.0)
	check("b2", "gemini-4-neon", "LOW", 0.2)
	check("b3", "gemini-3-flash-preview", "LOW", 0.3)

	if tw, ok := tasks["w-test-spec"]; !ok || tw.ThinkingLevel != "MEDIUM" || tw.MaxTurns != DefaultDualTestWriterMaxTurns || !strings.Contains(tw.Prompt, "Write 1-2 files per tool call") {
		t.Fatalf("w-test-spec expected ThinkingLevel=MEDIUM, MaxTurns=%d + incremental-write rule, got ok=%v tl=%q turns=%d", DefaultDualTestWriterMaxTurns, ok, tw.ThinkingLevel, tw.MaxTurns)
	}
	if tw, ok := tasks["w-test-chaos"]; !ok || tw.ThinkingLevel != "LOW" || tw.MaxTurns != DefaultDualTestWriterMaxTurns || !strings.Contains(tw.Prompt, "Write 1-2 files per tool call") {
		t.Fatalf("w-test-chaos expected ThinkingLevel=LOW, MaxTurns=%d + incremental-write rule, got ok=%v tl=%q turns=%d", DefaultDualTestWriterMaxTurns, ok, tw.ThinkingLevel, tw.MaxTurns)
	}
	if sr, ok := tasks["synth-r2"]; !ok || sr.ThinkingLevel != "MEDIUM" {
		t.Fatalf("synth-r2 expected ThinkingLevel=MEDIUM, got ok=%v tl=%q", ok, sr.ThinkingLevel)
	}
	if wr, ok := tasks["w-review"]; !ok || wr.ThinkingLevel != "MEDIUM" {
		t.Fatalf("w-review expected ThinkingLevel=MEDIUM, got ok=%v tl=%q", ok, wr.ThinkingLevel)
	}
}

func TestTournamentOptFalsePositiveGuard(t *testing.T) {
	t.Run("h04-sql-mvcc-like starter stubs with < 500ms in prompt stay in tournament", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/sqlmvcc\n\ngo 1.22\n",
			"types.go": `package sqlmvcc

type Value struct{ Int int64 }

func CompareValues(a, b Value) int {
	if a.Int < b.Int {
		return -1
	}
	if a.Int > b.Int {
		return 1
	}
	return 0
}
`,
			"btree.go":  "package sqlmvcc\n\ntype BTree struct{}\n\nfunc NewBTree(degree int) *BTree { return &BTree{} }\nfunc (b *BTree) Get(k Value) []uint64 { return nil }\n",
			"engine.go": "package sqlmvcc\n\ntype Engine struct{}\n\nfunc NewEngine() *Engine { return &Engine{} }\n",
			"lexer.go":  "package sqlmvcc\n\nfunc Tokenize(sql string) ([]string, error) { return nil, nil }\n",
			"mvcc.go":   "package sqlmvcc\n\ntype Tx struct{}\n\nfunc (tx *Tx) Commit() error { return nil }\n",
			"parser.go": "package sqlmvcc\n\nfunc Parse(sql string) error { return nil }\n",
		})

		var (
			mu      sync.Mutex
			workers []string
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			mu.Lock()
			workers = append(workers, task.WorkerID)
			mu.Unlock()
			switch task.WorkerID {
			case "b1", "b2":
				return WorkerResult{Summary: task.WorkerID, Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "engine.go"),
					[]byte("package sqlmvcc\n\ntype Engine struct{ ready bool }\n\nfunc NewEngine() *Engine { return &Engine{ready: true} }\n"), 0o644)
			case "w-test-spec":
				return WorkerResult{Summary: "spec tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"),
					[]byte("package sqlmvcc\n\nimport \"testing\"\n\nfunc TestSpecEngine(t *testing.T) { if NewEngine() == nil { t.Fatal(\"nil\") } }\n"), 0o644)
			case "w-test-chaos":
				return WorkerResult{Summary: "chaos tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"),
					[]byte("package sqlmvcc\n\nimport \"testing\"\n\nfunc TestChaosEngine(t *testing.T) { if NewEngine() == nil { t.Fatal(\"nil\") } }\n"), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		withAudit := false
		orch, err := New(Config{
			RepoDir:         repo,
			Prompt:          "Implement SQL engine with BTree index (500 lookups on 20,000 rows in < 500ms under -race).",
			Strategy:        StrategyTournament,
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
			t.Fatalf("expected tournament success on starter stubs, got %+v (workers=%v)", res, workers)
		}
		mu.Lock()
		gotWorkers := append([]string(nil), workers...)
		mu.Unlock()
		joined := strings.Join(gotWorkers, ",")
		if strings.Contains(joined, "spec-") {
			t.Fatalf("greenfield starter stubs with < 500ms were misrouted to speculative: workers=%v", gotWorkers)
		}
		if !strings.Contains(joined, "b1") || !strings.Contains(joined, "w-test") {
			t.Fatalf("expected tournament builders b1/b2 + w-test, got workers=%v", gotWorkers)
		}
	})

	t.Run("h05-opt-columnar-like non-stub baseline routes to speculative", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/col\n\ngo 1.22\n",
			"engine.go": `package col

type Engine struct{ items []int }

func NewEngine(n int) *Engine {
	items := make([]int, n)
	for i := range items {
		items[i] = i
	}
	return &Engine{items: items}
}

func (e *Engine) Sum() int {
	total := 0
	for _, v := range e.items {
		total += v
	}
	return total
}
`,
			"engine_test.go": `package col

import "testing"

func TestSum(t *testing.T) {
	if got := NewEngine(5).Sum(); got != 10 {
		t.Fatalf("got %d want 10", got)
	}
}
`,
		})

		var (
			mu      sync.Mutex
			workers []string
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			mu.Lock()
			workers = append(workers, task.WorkerID)
			mu.Unlock()
			switch task.WorkerID {
			case "spec-1", "spec-2":
				fast := `package col

type Engine struct{ n int }

func NewEngine(n int) *Engine { return &Engine{n: n} }
func (e *Engine) Sum() int { return e.n * (e.n - 1) / 2 }
`
				return WorkerResult{Summary: "closed form", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "engine.go"), []byte(fast), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		orch, err := New(Config{
			RepoDir:   repo,
			Prompt:    "Optimize Engine.Sum to run in < 35ms.",
			Strategy:  StrategyTournament,
			Workers:   2,
			Rounds:    1,
			VerifyCmd: []string{"go", "test", "./..."},
			Env:       []string{"GOTOOLCHAIN=local"},
			Backend:   backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected speculative optimization success, got %+v (workers=%v)", res, workers)
		}
		mu.Lock()
		gotWorkers := append([]string(nil), workers...)
		mu.Unlock()
		joined := strings.Join(gotWorkers, ",")
		if !strings.Contains(joined, "spec-1") || strings.Contains(joined, "b1") {
			t.Fatalf("expected non-stub optimization repo to route to speculative, got workers=%v", gotWorkers)
		}
	})
}

func TestTournamentWTestFailureFallbackAndAPIDrift(t *testing.T) {
	t.Run("when w-test fails, ranks builders by API+build+vet and runs w-review+integrator-audit instead of 0/0 synth", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/fb\n\ngo 1.22\n",
			"stream.go": `package fb

type Stream struct{ ID uint32 }

func NewStream(id uint32) *Stream { return &Stream{ID: id} }
`,
		})

		var (
			mu         sync.Mutex
			sawReview  bool
			sawAudit   bool
			sawSynthR2 bool
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "b1":
				// Compiles, but drifts NewStream signature!
				drifted := `package fb

type Stream struct{ ID uint32 }

func NewStream(id uint32, extra int) *Stream { return &Stream{ID: id} }
`
				return WorkerResult{Summary: "b1 drifted", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "stream.go"), []byte(drifted), 0o644)
			case "b2":
				// Compiles, preserves NewStream signature, and passes go vet!
				clean := `package fb

type Stream struct{ ID uint32; active bool }

func NewStream(id uint32) *Stream { return &Stream{ID: id, active: true} }
`
				return WorkerResult{Summary: "b2 clean", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "stream.go"), []byte(clean), 0o644)
			case "w-test", "w-test-spec", "w-test-chaos":
				return WorkerResult{Tokens: 10}, context.DeadlineExceeded
			case "synth-r2":
				mu.Lock()
				sawSynthR2 = true
				mu.Unlock()
				return WorkerResult{}, nil
			case "w-review":
				mu.Lock()
				sawReview = true
				mu.Unlock()
				return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["Add exported IsActive helper"]}`, Tokens: 15}, nil
			case "integrator-audit":
				mu.Lock()
				sawAudit = true
				mu.Unlock()
				audited := `package fb

type Stream struct{ ID uint32; active bool }

func NewStream(id uint32) *Stream { return &Stream{ID: id, active: true} }
func (s *Stream) IsActive() bool { return s.active }
`
				return WorkerResult{Summary: "added IsActive", Tokens: 25}, os.WriteFile(filepath.Join(task.WorkDir, "stream.go"), []byte(audited), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		withAudit := true
		orch, err := New(Config{
			RepoDir:         repo,
			Prompt:          "Implement Stream with NewStream(id uint32) *Stream.",
			Strategy:        StrategyTournament,
			Workers:         2,
			WallBudget:      180 * time.Second,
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
			t.Fatalf("expected fallback tournament success, got %+v", res)
		}
		if res.BestWorker != "b2" {
			t.Fatalf("BestWorker = %q, want b2 (API-clean over drifted b1)", res.BestWorker)
		}
		mu.Lock()
		gotReview, gotAudit, gotSynth := sawReview, sawAudit, sawSynthR2
		mu.Unlock()
		if !gotReview || !gotAudit || gotSynth {
			t.Fatalf("got review=%v audit=%v synth=%v, want true/true/false", gotReview, gotAudit, gotSynth)
		}
		raw, _ := os.ReadFile(filepath.Join(repo, "stream.go"))
		if !strings.Contains(string(raw), "IsActive()") {
			t.Fatalf("expected integrator-audit fix persisted, got:\n%s", string(raw))
		}
	})

	t.Run("when all Phase-1 builders drift API, synth-r2 receives API DRIFT and repairs it", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/drift\n\ngo 1.22\n",
			"stream.go": `package drift

type Stream struct{ ID uint32 }

func NewStream(id uint32) *Stream { return &Stream{ID: id} }
`,
		})

		var (
			mu          sync.Mutex
			synthPrompt string
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "b1", "b2":
				drifted := `package drift

type Stream struct{ ID uint32 }

func NewStream(id uint32, win int64) *Stream { return &Stream{ID: id} }
`
				return WorkerResult{Summary: "drifted", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "stream.go"), []byte(drifted), 0o644)
			case "w-test-spec":
				return WorkerResult{Summary: "spec tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"),
					[]byte("package drift\n\nimport \"testing\"\n\nfunc TestSpecNew(t *testing.T) { if NewStream(1).ID != 1 { t.Fatal(\"bad\") } }\n"), 0o644)
			case "w-test-chaos":
				return WorkerResult{Summary: "chaos tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"),
					[]byte("package drift\n\nimport \"testing\"\n\nfunc TestChaosNew(t *testing.T) { if NewStream(2).ID != 2 { t.Fatal(\"bad\") } }\n"), 0o644)
			case "synth-r2":
				mu.Lock()
				synthPrompt = task.Prompt
				mu.Unlock()
				repaired := `package drift

type Stream struct{ ID uint32; win int64 }

func NewStream(id uint32) *Stream { return newStreamInternal(id, 65535) }
func newStreamInternal(id uint32, win int64) *Stream { return &Stream{ID: id, win: win} }
`
				return WorkerResult{Summary: "repaired API drift", Tokens: 30}, os.WriteFile(filepath.Join(task.WorkDir, "stream.go"), []byte(repaired), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		withAudit := false
		orch, err := New(Config{
			RepoDir:         repo,
			Prompt:          "Implement NewStream.",
			Strategy:        StrategyTournament,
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
		if !res.Success || res.BestWorker != "synth-r2" {
			t.Fatalf("expected synth-r2 to repair API drift and succeed, got %+v", res)
		}
		mu.Lock()
		gotPrompt := synthPrompt
		mu.Unlock()
		if !strings.Contains(gotPrompt, "API DRIFT: exported func NewStream changed") {
			t.Fatalf("synth-r2 prompt missing API DRIFT diagnostic:\n%s", gotPrompt)
		}
	})
}

func TestHeterogeneousBuilderModelsAgentsAndRoleModels(t *testing.T) {
	t.Run("tournament assigns BuilderModels, BuilderAgents, ModelIntegrator, and ModelAuditor", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/het\n\ngo 1.22\n",
			"lib.go": "package het\n\nfunc Val() int { return 0 }\n",
		})
		var (
			mu    sync.Mutex
			tasks = make(map[string]WorkerTask)
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			mu.Lock()
			tasks[task.WorkerID] = task
			mu.Unlock()
			switch task.WorkerID {
			case "b1":
				return WorkerResult{Summary: "b1 partial", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"),
					[]byte("package het\n\nfunc Val() int { return 2 }\n"), 0o644)
			case "b2", "b3":
				return WorkerResult{Summary: task.WorkerID, Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"),
					[]byte("package het\n\nfunc Val() int { return 3 }\n"), 0o644)
			case "w-test-spec":
				return WorkerResult{Summary: "spec tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"),
					[]byte("package het\n\nimport \"testing\"\n\nfunc TestSpecVal(t *testing.T) { if Val() != 1 { t.Fatal(\"bad\") } }\n"), 0o644)
			case "w-test-chaos":
				return WorkerResult{Summary: "chaos tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"),
					[]byte("package het\n\nimport \"testing\"\n\nfunc TestChaosVal(t *testing.T) { if Val() != 1 { t.Fatal(\"bad\") } }\n"), 0o644)
			case "synth-r2":
				return WorkerResult{Summary: "synth fix", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"),
					[]byte("package het\n\nfunc Val() int { return 1 }\n"), 0o644)
			case "w-review":
				return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["add comment"]}`, Tokens: 10}, nil
			case "integrator-audit":
				return WorkerResult{Summary: "audit fix", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"),
					[]byte("package het\n\n// Val returns 1.\nfunc Val() int { return 1 }\n"), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		withAudit := true
		orch, err := New(Config{
			RepoDir:          repo,
			Prompt:           "Implement Val()=1.",
			Strategy:         StrategyTournament,
			Workers:          3,
			WallBudget:       180 * time.Second,
			AgentCoordinator: "fast",
			AgentWorker:      "fast",
			AgentIntegrator:  "fast",
			ModelCoordinator: "gemini-2.5-pro",
			ModelWorker:      "gemini-2.5-flash",
			ModelIntegrator:  "gemini-4-carbon",
			ModelAuditor:     "gemini-4-neon",
			BuilderModels:    []string{"gemini-3-flash-preview", "gemini-4-neon"},
			BuilderAgents:    []string{"fast", "agy"},
			WithSpecAuditor:  &withAudit,
			VerifyCmd:        []string{"go", "test", "./..."},
			Env:              []string{"GOTOOLCHAIN=local"},
			Backend:          backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected tournament success, got %+v", res)
		}

		mu.Lock()
		defer mu.Unlock()
		want := map[string]struct{ model, agent string }{
			"b1":               {"gemini-3-flash-preview", "fast"},
			"b2":               {"gemini-4-neon", "agy"},
			"b3":               {"gemini-3-flash-preview", "fast"},
			"synth-r2":         {"gemini-4-carbon", "fast"},
			"w-review":         {"gemini-4-neon", "fast"},
			"integrator-audit": {"gemini-4-carbon", "fast"},
		}
		for id, exp := range want {
			tk, ok := tasks[id]
			if !ok {
				t.Fatalf("worker %s was not called", id)
			}
			if tk.Model != exp.model || tk.Agent != exp.agent {
				t.Errorf("worker %s got (model=%q, agent=%q), want (%q, %q)", id, tk.Model, tk.Agent, exp.model, exp.agent)
			}
		}
	})

	t.Run("speculative assigns BuilderModels, BuilderAgents, and ModelIntegrator", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/hetspec\n\ngo 1.22\n",
			"lib.go": "package hetspec\n\nfunc Val() int { return 0 }\n",
			"lib_test.go": `package hetspec

import "testing"

func TestVal(t *testing.T) {
	if Val() != 1 {
		t.Fatal("want 1")
	}
}
`,
		})
		var (
			mu    sync.Mutex
			tasks = make(map[string]WorkerTask)
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			mu.Lock()
			tasks[task.WorkerID] = task
			mu.Unlock()
			if strings.HasPrefix(task.WorkerID, "spec-synth-") {
				return WorkerResult{Summary: "synth ok", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"),
					[]byte("package hetspec\n\nfunc Val() int { return 1 }\n"), 0o644)
			}
			return WorkerResult{Summary: "partial", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"),
				[]byte("package hetspec\n\nfunc Val() int { return 2 }\n"), 0o644)
		}}

		stopFirst := false
		orch, err := New(Config{
			RepoDir:         repo,
			Prompt:          "Fix bug so Val() returns 1.",
			Strategy:        StrategySpeculative,
			Workers:         3,
			Rounds:          2,
			StopOnFirstPass: &stopFirst,
			AgentWorker:     "fast",
			AgentIntegrator: "fast",
			ModelWorker:     "gemini-2.5-flash",
			ModelIntegrator: "gemini-4-carbon",
			BuilderModels:   []string{"gemini-3-flash-preview", "gemini-4-neon"},
			BuilderAgents:   []string{"fast", "claude"},
			VerifyCmd:       []string{"go", "test", "./..."},
			Env:             []string{"GOTOOLCHAIN=local"},
			Backend:         backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success || res.BestWorker != "spec-synth-r2" {
			t.Fatalf("expected speculative synth success, got %+v", res)
		}

		mu.Lock()
		defer mu.Unlock()
		want := map[string]struct{ model, agent string }{
			"spec-1":        {"gemini-3-flash-preview", "fast"},
			"spec-2":        {"gemini-4-neon", "claude"},
			"spec-3":        {"gemini-3-flash-preview", "fast"},
			"spec-synth-r2": {"gemini-4-carbon", "fast"},
		}
		for id, exp := range want {
			tk, ok := tasks[id]
			if !ok {
				t.Fatalf("worker %s was not called", id)
			}
			if tk.Model != exp.model || tk.Agent != exp.agent {
				t.Errorf("worker %s got (model=%q, agent=%q), want (%q, %q)", id, tk.Model, tk.Agent, exp.model, exp.agent)
			}
		}
	})
}

func makeGitDiff(t *testing.T, origFiles, newFiles map[string]string) string {
	t.Helper()
	dir := initGoRepo(t, origFiles)
	for rel, content := range newFiles {
		full := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if out, err := exec.Command("git", "-C", dir, "add", "-A").CombinedOutput(); err != nil {
		t.Fatalf("git add: %v (%s)", err, string(out))
	}
	diffOut, err := exec.Command("git", "-C", dir, "diff", "--cached", "HEAD").Output()
	if err != nil {
		t.Fatalf("git diff: %v", err)
	}
	return string(diffOut)
}

func TestTournamentPartialDiffSalvage(t *testing.T) {
	t.Run("compiling salvaged patch enters matrix and synth-r2 finishes it", func(t *testing.T) {
		orig := map[string]string{
			"go.mod": "module example.com/salvage\n\ngo 1.22\n",
			"lib.go": "package salvage\n\nfunc A() int { return 0 }\nfunc B() int { return 0 }\n",
		}
		repo := initGoRepo(t, orig)
		salvagedPatch := makeGitDiff(t, orig, map[string]string{
			"lib.go": "package salvage\n\nfunc A() int { return 1 }\nfunc B() int { return 99 }\n",
		})

		var (
			mu          sync.Mutex
			synthPrompt string
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "b1":
				return WorkerResult{
					Summary: "hit turn cap with partial impl",
					Tokens:  200,
					Partial: true,
					Patch:   salvagedPatch,
					Error:   "max turns reached (32)",
				}, errors.New("worker b1 turn failed (salvaged=true): max turns reached (32)")
			case "b2":
				return WorkerResult{Tokens: 150, Error: "max turns reached (32)"}, errors.New("max turns reached (32)")
			case "w-test-spec":
				src := `package salvage

import "testing"

func TestSpecA(t *testing.T) { if A() != 1 { t.Fatal("A") } }
func TestSpecB(t *testing.T) { if B() != 2 { t.Fatal("B") } }
`
				return WorkerResult{Summary: "spec tests", Tokens: 25}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)
			case "w-test-chaos":
				src := `package salvage

import "testing"

func TestChaosA(t *testing.T) { if A() != 1 { t.Fatal("A") } }
`
				return WorkerResult{Summary: "chaos tests", Tokens: 25}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(src), 0o644)
			case "synth-r2":
				mu.Lock()
				synthPrompt = task.Prompt
				mu.Unlock()
				fixed := "package salvage\n\nfunc A() int { return 1 }\nfunc B() int { return 2 }\n"
				return WorkerResult{Summary: "finished B", Tokens: 80}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"), []byte(fixed), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		withAudit := false
		orch, err := New(Config{
			RepoDir:         repo,
			Prompt:          "Implement A()=1 and B()=2.",
			Strategy:        StrategyTournament,
			Workers:         2,
			WithSpecAuditor: &withAudit,
			VerifyCmd:       []string{"go", "test", "-race", "./..."},
			Env:             []string{"GOTOOLCHAIN=local"},
			Backend:         backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success || res.BestWorker != "synth-r2" || res.BestScore != 1.0 {
			t.Fatalf("expected salvaged tournament to succeed via synth-r2, got %+v", res)
		}
		mu.Lock()
		gotPrompt := synthPrompt
		mu.Unlock()
		if !strings.Contains(gotPrompt, "salvaged as a partial diff") {
			t.Fatalf("expected synth-r2 prompt to note salvaged partial diff, got:\n%s", gotPrompt)
		}
	})

	t.Run("non-compiling salvaged patch with minor compile error seeds synth-r2 instead of merged=0", func(t *testing.T) {
		orig := map[string]string{
			"go.mod": "module example.com/salvagecomp\n\ngo 1.22\n",
			"lib.go": "package salvagecomp\n\nfunc A() int { return 0 }\nfunc B() int { return 0 }\n",
		}
		repo := initGoRepo(t, orig)
		oneErrPatch := makeGitDiff(t, orig, map[string]string{
			"lib.go": "package salvagecomp\n\nfunc A() int { return 1 }\nfunc B() int { return missingVar }\n",
		})
		twoErrPatch := makeGitDiff(t, orig, map[string]string{
			"lib.go": "package salvagecomp\n\nfunc A() int { return badOne }\nfunc B() int { return badTwo }\n",
		})

		var (
			mu          sync.Mutex
			synthPrompt string
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "b1":
				return WorkerResult{
					Summary: "95% done with 2 errs",
					Tokens:  200,
					Partial: true,
					Patch:   twoErrPatch,
				}, errors.New("max turns reached (32)")
			case "b2":
				return WorkerResult{
					Summary: "95% done with 1 err",
					Tokens:  200,
					Partial: true,
					Patch:   oneErrPatch,
				}, errors.New("max turns reached (32)")
			case "w-test-spec":
				src := `package salvagecomp

import "testing"

func TestSpecAB(t *testing.T) {
	if A() != 1 || B() != 2 {
		t.Fatalf("got (%d,%d)", A(), B())
	}
}
`
				return WorkerResult{Summary: "spec tests", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)
			case "w-test-chaos":
				src := `package salvagecomp

import "testing"

func TestChaosAB(t *testing.T) {
	if A()+B() != 3 {
		t.Fatalf("sum=%d", A()+B())
	}
}
`
				return WorkerResult{Summary: "chaos tests", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(src), 0o644)
			case "synth-r2":
				mu.Lock()
				synthPrompt = task.Prompt
				mu.Unlock()
				fixed := "package salvagecomp\n\nfunc A() int { return 1 }\nfunc B() int { return 2 }\n"
				return WorkerResult{Summary: "fixed compile error", Tokens: 60}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"), []byte(fixed), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		withAudit := false
		orch, err := New(Config{
			RepoDir:         repo,
			Prompt:          "Implement A()=1 and B()=2.",
			Strategy:        StrategyTournament,
			Workers:         2,
			WithSpecAuditor: &withAudit,
			VerifyCmd:       []string{"go", "test", "-race", "./..."},
			Env:             []string{"GOTOOLCHAIN=local"},
			Backend:         backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success || res.BestWorker != "synth-r2" || res.Merged < 2 {
			t.Fatalf("expected synth-r2 to repair non-compiling salvaged patch, got %+v", res)
		}
		mu.Lock()
		gotPrompt := synthPrompt
		mu.Unlock()
		if !strings.Contains(gotPrompt, "winner b2 (compiles=false") || !strings.Contains(gotPrompt, "undefined: missingVar") {
			t.Fatalf("expected synth-r2 to pick closer salvaged candidate b2 with compile stderr, got:\n%s", gotPrompt)
		}
	})
}

func TestTournamentStragglerQuorumEarlyAdvance(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/quorum\n\ngo 1.22\n",
		"lib.go": "package quorum\n\nfunc Val() int { return 0 }\n",
	})

	var (
		phase1Start atomic.Int64
		b3End       atomic.Int64
		b3Cancelled atomic.Bool
	)
	backend := funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
		phase1Start.CompareAndSwap(0, time.Now().UnixNano())
		switch task.WorkerID {
		case "b1", "b2":
			time.Sleep(50 * time.Millisecond)
			src := "package quorum\n\nfunc Val() int { return 1 }\n"
			return WorkerResult{Summary: task.WorkerID + " fast", Tokens: 40}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"), []byte(src), 0o644)
		case "w-test-spec":
			time.Sleep(50 * time.Millisecond)
			src := "package quorum\n\nimport \"testing\"\n\nfunc TestSpecVal(t *testing.T) { if Val() != 1 { t.Fatal(\"bad\") } }\n"
			return WorkerResult{Summary: "spec tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)
		case "w-test-chaos":
			time.Sleep(50 * time.Millisecond)
			src := "package quorum\n\nimport \"testing\"\n\nfunc TestChaosVal(t *testing.T) { if Val() != 1 { t.Fatal(\"bad\") } }\n"
			return WorkerResult{Summary: "chaos tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(src), 0o644)
		case "b3":
			select {
			case <-ctx.Done():
				b3Cancelled.Store(true)
				b3End.Store(time.Now().UnixNano())
				return WorkerResult{Tokens: 10}, ctx.Err()
			case <-time.After(5 * time.Second):
				b3End.Store(time.Now().UnixNano())
				return WorkerResult{Summary: "too slow", Tokens: 10}, nil
			}
		default:
			return WorkerResult{}, nil
		}
	}}

	withAudit := false
	orch, err := New(Config{
		RepoDir:         repo,
		Prompt:          "Implement Val()=1.",
		Strategy:        StrategyTournament,
		Workers:         3,
		StragglerGrace:  150 * time.Millisecond,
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
		t.Fatalf("expected tournament success, got %+v", res)
	}
	if !b3Cancelled.Load() {
		t.Fatal("expected straggler b3 to be cancelled by quorum grace timer")
	}
	phase1Dur := time.Duration(b3End.Load() - phase1Start.Load())
	if phase1Dur >= 500*time.Millisecond {
		t.Fatalf("expected Phase 1 straggler cancellation in < 500ms, took %v", phase1Dur)
	}
	if res.CancelledSiblings != 1 {
		t.Fatalf("CancelledSiblings = %d, want 1", res.CancelledSiblings)
	}

	t.Run("cancelled straggler returning salvaged partial diff enters matrix and can win", func(t *testing.T) {
		orig := map[string]string{
			"go.mod": "module example.com/quorumsalvage\n\ngo 1.22\n",
			"lib.go": "package quorumsalvage\n\nfunc A() int { return 0 }\nfunc B() int { return 0 }\n",
		}
		repo2 := initGoRepo(t, orig)
		b3SalvagedPatch := makeGitDiff(t, orig, map[string]string{
			"lib.go": "package quorumsalvage\n\nfunc A() int { return 1 }\nfunc B() int { return 2 }\n",
		})
		b2Backend := funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "b1", "b2":
				time.Sleep(40 * time.Millisecond)
				src := "package quorumsalvage\n\nfunc A() int { return 1 }\nfunc B() int { return 0 }\n"
				return WorkerResult{Summary: task.WorkerID, Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"), []byte(src), 0o644)
			case "w-test-spec":
				time.Sleep(40 * time.Millisecond)
				src := `package quorumsalvage

import "testing"

func TestSpecA(t *testing.T) { if A() != 1 { t.Fatal("A") } }
func TestSpecB(t *testing.T) { if B() != 2 { t.Fatal("B") } }
`
				return WorkerResult{Summary: "spec tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)
			case "w-test-chaos":
				time.Sleep(40 * time.Millisecond)
				src := `package quorumsalvage

import "testing"

func TestChaosSum(t *testing.T) { if A()+B() != 3 { t.Fatal("sum") } }
`
				return WorkerResult{Summary: "chaos tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(src), 0o644)
			case "b3":
				select {
				case <-ctx.Done():
					return WorkerResult{
						Summary: "b3 salvaged on cancel",
						Tokens:  30,
						Partial: true,
						Patch:   b3SalvagedPatch,
					}, ctx.Err()
				case <-time.After(5 * time.Second):
					return WorkerResult{}, nil
				}
			default:
				return WorkerResult{}, nil
			}
		}}
		withAudit2 := false
		orch2, err := New(Config{
			RepoDir:         repo2,
			Prompt:          "Implement A()=1, B()=2.",
			Strategy:        StrategyTournament,
			Workers:         3,
			StragglerGrace:  120 * time.Millisecond,
			WithSpecAuditor: &withAudit2,
			VerifyCmd:       []string{"go", "test", "./..."},
			Env:             []string{"GOTOOLCHAIN=local"},
			Backend:         b2Backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res2 := orch2.Run(context.Background())
		if !res2.Success || res2.BestWorker != "b3" || res2.BestScore != 1.0 {
			t.Fatalf("expected salvaged straggler b3 to win tournament, got %+v", res2)
		}
	})
}

func TestTournamentHomogeneous3BuilderThinkingMixAndMaxTurns(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/mix\n\ngo 1.22\n",
		"lib.go": "package mix\n\nfunc Val() int { return 0 }\n",
	})
	var (
		mu    sync.Mutex
		tasks = make(map[string]WorkerTask)
	)
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		mu.Lock()
		tasks[task.WorkerID] = task
		mu.Unlock()
		switch task.WorkerID {
		case "b1", "b2", "b3":
			return WorkerResult{Summary: task.WorkerID, Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"),
				[]byte("package mix\n\nfunc Val() int { return 1 }\n"), 0o644)
		case "w-test-spec":
			return WorkerResult{Summary: "spec tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"),
				[]byte("package mix\n\nimport \"testing\"\n\nfunc TestSpecVal(t *testing.T) { if Val() != 1 { t.Fatal(\"bad\") } }\n"), 0o644)
		case "w-test-chaos":
			return WorkerResult{Summary: "chaos tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"),
				[]byte("package mix\n\nimport \"testing\"\n\nfunc TestChaosVal(t *testing.T) { if Val() != 1 { t.Fatal(\"bad\") } }\n"), 0o644)
		default:
			return WorkerResult{}, nil
		}
	}}

	withAudit := false
	orch, err := New(Config{
		RepoDir:             repo,
		Prompt:              "Implement Val()=1.",
		Strategy:            StrategyTournament,
		Workers:             3,
		Rounds:              2,
		ModelCoordinator:    "gemini-3-flash-preview",
		ModelWorker:         "gemini-3-flash-preview",
		ThinkingLevel:       "MEDIUM",
		ThinkingLevelWorker: "LOW",
		WithSpecAuditor:     &withAudit,
		VerifyCmd:           []string{"go", "test", "./..."},
		Env:                 []string{"GOTOOLCHAIN=local"},
		Backend:             backend,
	})
	if err != nil {
		t.Fatal(err)
	}
	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected success, got %+v", res)
	}

	mu.Lock()
	defer mu.Unlock()
	check := func(id, wantTL string, wantTemp float64, wantTurns int) {
		t.Helper()
		tk, ok := tasks[id]
		if !ok {
			t.Fatalf("worker %s was not invoked", id)
		}
		if tk.ThinkingLevel != wantTL {
			t.Errorf("%s thinkingLevel = %q, want %q", id, tk.ThinkingLevel, wantTL)
		}
		if tk.Temperature == nil || *tk.Temperature != wantTemp {
			t.Errorf("%s temp = %v, want %v", id, tk.Temperature, wantTemp)
		}
		if tk.MaxTurns != wantTurns {
			t.Errorf("%s maxTurns = %d, want %d", id, tk.MaxTurns, wantTurns)
		}
	}
	check("b1", "LOW", 0.0, DefaultTournamentBuilderMaxTurns)
	check("b2", "MEDIUM", 0.25, DefaultTournamentBuilderMaxTurns)
	check("b3", "MEDIUM", 0.1, DefaultTournamentBuilderMaxTurns)

	if tw, ok := tasks["w-test-spec"]; !ok || tw.ThinkingLevel != "MEDIUM" || tw.MaxTurns != DefaultDualTestWriterMaxTurns {
		t.Fatalf("w-test-spec expected (MEDIUM, %d), got ok=%v (%q, %d)", DefaultDualTestWriterMaxTurns, ok, tw.ThinkingLevel, tw.MaxTurns)
	}
	if tw, ok := tasks["w-test-chaos"]; !ok || tw.ThinkingLevel != "LOW" || tw.MaxTurns != DefaultDualTestWriterMaxTurns {
		t.Fatalf("w-test-chaos expected (LOW, %d), got ok=%v (%q, %d)", DefaultDualTestWriterMaxTurns, ok, tw.ThinkingLevel, tw.MaxTurns)
	}
}

func TestTournamentDualTestOracleParallelUnionAndStripping(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/dualoracle\n\ngo 1.22\n",
		"store.go": `package dualoracle

type Store struct{}

func NewStore() *Store { return &Store{} }
func (s *Store) Set(v int) {}
func (s *Store) Get() int { return 0 }
func (s *Store) Compute(x int) int { return 0 }
`,
	})
	origSHAOut, err := exec.Command("git", "-C", repo, "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatal(err)
	}
	origSHA := strings.TrimSpace(string(origSHAOut))

	// Barrier proves b1, b2, w-test-spec, and w-test-chaos all execute concurrently at t=0.
	var (
		mu          sync.Mutex
		started     = make(map[string]bool)
		allStarted  = make(chan struct{})
		closeOnce   sync.Once
		synthPrompt string
		tasks       = make(map[string]WorkerTask)
	)
	markStarted := func(id string) {
		mu.Lock()
		started[id] = true
		if started["b1"] && started["b2"] && started["w-test-spec"] && started["w-test-chaos"] {
			closeOnce.Do(func() { close(allStarted) })
		}
		mu.Unlock()
	}

	backend := funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
		mu.Lock()
		tasks[task.WorkerID] = task
		mu.Unlock()

		switch task.WorkerID {
		case "b1", "b2", "w-test-spec", "w-test-chaos":
			markStarted(task.WorkerID)
			select {
			case <-allStarted:
			case <-time.After(5 * time.Second):
				return WorkerResult{}, errors.New(task.WorkerID + " did not run concurrently with all Phase-1 peers at t=0")
			case <-ctx.Done():
				return WorkerResult{}, ctx.Err()
			}
		}

		switch task.WorkerID {
		case "b1":
			// b1 passes functional spec tests (Compute works) but has a real DATA RACE in Set/Get!
			src := `package dualoracle

type Store struct{ v int }

func NewStore() *Store { return &Store{} }
func (s *Store) Set(v int) { s.v = v }
func (s *Store) Get() int { return s.v }
func (s *Store) Compute(x int) int { return x*2 + 1 }
`
			return WorkerResult{Summary: "b1 functional ok, racy store", Tokens: 80}, os.WriteFile(filepath.Join(task.WorkDir, "store.go"), []byte(src), 0o644)

		case "b2":
			// b2 is race-free under chaos concurrency tests but fails functional Compute spec!
			src := `package dualoracle

import "sync"

type Store struct {
	mu sync.Mutex
	v  int
}

func NewStore() *Store { return &Store{} }
func (s *Store) Set(v int) {
	s.mu.Lock()
	s.v = v
	s.mu.Unlock()
}
func (s *Store) Get() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.v
}
func (s *Store) Compute(x int) int { return x }
`
			return WorkerResult{Summary: "b2 race-free, wrong Compute", Tokens: 80}, os.WriteFile(filepath.Join(task.WorkDir, "store.go"), []byte(src), 0o644)

		case "w-test-spec":
			src := `package dualoracle

import "testing"

func specAssertEq(t *testing.T, got, want int) {
	t.Helper()
	if got != want {
		t.Fatalf("got %d, want %d", got, want)
	}
}

func TestSpec_Compute(t *testing.T) {
	s := NewStore()
	specAssertEq(t, s.Compute(0), 1)
	specAssertEq(t, s.Compute(5), 11)
}
`
			return WorkerResult{Summary: "spec tests", Tokens: 30}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)

		case "w-test-chaos":
			src := `package dualoracle

import (
	"sync"
	"testing"
)

func chaosRunParallel(n int, fn func(i int)) {
	start := make(chan struct{})
	var ready, wg sync.WaitGroup
	for i := 0; i < n; i++ {
		ready.Add(1)
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ready.Done()
			<-start
			fn(id)
		}(i)
	}
	ready.Wait()
	close(start)
	wg.Wait()
}

func TestChaos_ConcurrentStoreRace(t *testing.T) {
	s := NewStore()
	chaosRunParallel(6, func(id int) {
		for j := 0; j < 200; j++ {
			s.Set(id + j)
			_ = s.Get()
		}
	})
}
`
			return WorkerResult{Summary: "chaos tests", Tokens: 30}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(src), 0o644)

		case "synth-r2":
			mu.Lock()
			synthPrompt = task.Prompt
			mu.Unlock()
			// Combine b2's mutex protection with b1's Compute formula.
			fixed := `package dualoracle

import "sync"

type Store struct {
	mu sync.Mutex
	v  int
}

func NewStore() *Store { return &Store{} }
func (s *Store) Set(v int) {
	s.mu.Lock()
	s.v = v
	s.mu.Unlock()
}
func (s *Store) Get() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.v
}
func (s *Store) Compute(x int) int { return x*2 + 1 }
`
			return WorkerResult{Summary: "synthesized race-free + correct Compute", Tokens: 60}, os.WriteFile(filepath.Join(task.WorkDir, "store.go"), []byte(fixed), 0o644)

		default:
			return WorkerResult{}, nil
		}
	}}

	withAudit := false
	orch, err := New(Config{
		RepoDir:             repo,
		Prompt:              "Implement race-free Store with Set/Get and Compute(x)=2x+1.",
		Strategy:            StrategyTournament,
		Workers:             2,
		ThinkingLevel:       "MEDIUM",
		ThinkingLevelWorker: "LOW",
		WithSpecAuditor:     &withAudit,
		VerifyCmd:           []string{"go", "test", "-race", "./..."},
		Env:                 []string{"GOTOOLCHAIN=local"},
		Backend:             backend,
	})
	if err != nil {
		t.Fatal(err)
	}

	res := orch.Run(context.Background())
	if !res.Success || res.BestWorker != "synth-r2" || res.BestScore != 1.0 {
		t.Fatalf("expected dual-oracle tournament to converge via synth-r2, got %+v", res)
	}

	mu.Lock()
	gotSynthPrompt := synthPrompt
	specTask := tasks["w-test-spec"]
	chaosTask := tasks["w-test-chaos"]
	mu.Unlock()

	if !strings.Contains(specTask.Prompt, "swarm_contract_spec_test.go") || !strings.Contains(specTask.Prompt, "specFakeClock") {
		t.Fatalf("w-test-spec prompt missing spec filename/prefix guidance:\n%s", specTask.Prompt)
	}
	if !strings.Contains(chaosTask.Prompt, "swarm_contract_chaos_test.go") || !strings.Contains(chaosTask.Prompt, "chaosFakeClock") {
		t.Fatalf("w-test-chaos prompt missing chaos filename/prefix guidance:\n%s", chaosTask.Prompt)
	}
	if !strings.Contains(gotSynthPrompt, "swarm_contract_spec_test.go") || !strings.Contains(gotSynthPrompt, "swarm_contract_chaos_test.go") {
		t.Fatalf("synth-r2 prompt should reference both dual contract test files:\n%s", gotSynthPrompt)
	}

	// Both temporary contract test files MUST be stripped from final repo and diff.
	for _, f := range []string{"swarm_contract_spec_test.go", "swarm_contract_chaos_test.go", "swarm_contract_test.go"} {
		if _, err := os.Stat(filepath.Join(repo, f)); !os.IsNotExist(err) {
			t.Fatalf("%s leaked into final repo (err=%v)", f, err)
		}
	}
	diffOut, err := exec.Command("git", "-C", repo, "diff", origSHA, res.BaseSHA).Output()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"swarm_contract_spec_test.go", "swarm_contract_chaos_test.go"} {
		if strings.Contains(string(diffOut), f) {
			t.Fatalf("%s leaked into final diff:\n%s", f, string(diffOut))
		}
	}
	finalSrc, err := os.ReadFile(filepath.Join(repo, "store.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(finalSrc), "sync.Mutex") || !strings.Contains(string(finalSrc), "x*2 + 1") {
		t.Fatalf("expected final store.go to fix both race and Compute, got:\n%s", string(finalSrc))
	}
}

func TestTournamentDualTestOracleCompileIsolation(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/isolate\n\ngo 1.22\n",
		"calc.go": `package isolate

func Add(a, b int) int { return 0 }
func Mul(a, b int) int { return 0 }
`,
	})
	bStore := board.NewMemoryStore()
	defer bStore.Close()

	var (
		mu          sync.Mutex
		synthPrompt string
	)
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		switch task.WorkerID {
		case "b1":
			// Passes Add, fails Mul.
			src := "package isolate\n\nfunc Add(a, b int) int { return a + b }\nfunc Mul(a, b int) int { return 0 }\n"
			return WorkerResult{Summary: "b1 1/2", Tokens: 40}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
		case "b2":
			// Fails Add, passes Mul.
			src := "package isolate\n\nfunc Add(a, b int) int { return 0 }\nfunc Mul(a, b int) int { return a * b }\n"
			return WorkerResult{Summary: "b2 1/2", Tokens: 40}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
		case "w-test-spec":
			src := `package isolate

import "testing"

func TestSpec_Add(t *testing.T) { if Add(2, 3) != 5 { t.Fatal("bad Add") } }
func TestSpec_Mul(t *testing.T) { if Mul(2, 3) != 6 { t.Fatal("bad Mul") } }
`
			return WorkerResult{Summary: "valid spec tests", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)
		case "w-test-chaos":
			// Deliberate syntax error in chaos test file: must be isolated so spec matrix is preserved!
			broken := "package isolate\n\nimport \"testing\"\n\nfunc TestChaos_Broken(t *testing.T) {\n\tbrokenCall(\n"
			return WorkerResult{Summary: "broken chaos test", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(broken), 0o644)
		case "synth-r2":
			mu.Lock()
			synthPrompt = task.Prompt
			mu.Unlock()
			// Confirm broken chaos test was NOT installed in synth-r2's worktree.
			if _, err := os.Stat(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go")); !os.IsNotExist(err) {
				return WorkerResult{}, errors.New("broken swarm_contract_chaos_test.go should have been dropped before synth-r2")
			}
			fixed := "package isolate\n\nfunc Add(a, b int) int { return a + b }\nfunc Mul(a, b int) int { return a * b }\n"
			return WorkerResult{Summary: "fixed Add+Mul", Tokens: 40}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(fixed), 0o644)
		default:
			return WorkerResult{}, nil
		}
	}}

	withAudit := false
	orch, err := New(Config{
		RepoDir:         repo,
		Prompt:          "Implement Add and Mul.",
		Strategy:        StrategyTournament,
		Workers:         2,
		Board:           bStore,
		WithSpecAuditor: &withAudit,
		VerifyCmd:       []string{"go", "test", "-race", "./..."},
		Env:             []string{"GOTOOLCHAIN=local"},
		Backend:         backend,
	})
	if err != nil {
		t.Fatal(err)
	}

	res := orch.Run(context.Background())
	if !res.Success || res.BestWorker != "synth-r2" || res.BestScore != 1.0 {
		t.Fatalf("expected compile-isolated tournament to succeed via synth-r2, got %+v", res)
	}

	mu.Lock()
	gotSynthPrompt := synthPrompt
	mu.Unlock()
	if !strings.Contains(gotSynthPrompt, "Builder b2 PASSED TestSpec_Mul") {
		t.Fatalf("expected spec test matrix preserved with cross-pollination for TestSpec_Mul, got:\n%s", gotSynthPrompt)
	}

	entries, err := bStore.Read(context.Background(), 0, board.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	foundIsolation := false
	for _, e := range entries {
		if strings.Contains(e.Body, "tournament compile isolation") && strings.Contains(e.Body, "swarm_contract_chaos_test.go") {
			foundIsolation = true
			break
		}
	}
	if !foundIsolation {
		t.Fatalf("expected compile isolation finding on board, got entries: %+v", entries)
	}
	for _, f := range []string{"swarm_contract_spec_test.go", "swarm_contract_chaos_test.go"} {
		if _, err := os.Stat(filepath.Join(repo, f)); !os.IsNotExist(err) {
			t.Fatalf("%s leaked into final repo", f)
		}
	}
}

func TestTournamentSpecAuditorReceivesBothContractTestFiles(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/auddual\n\ngo 1.22\n",
		"api.go": "package auddual\n\nfunc Clamp(v, lo, hi int) int { return 0 }\n",
	})

	var (
		mu           sync.Mutex
		reviewPrompt string
		auditFixed   bool
	)
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		switch task.WorkerID {
		case "b1", "b2":
			src := "package auddual\n\nfunc Clamp(v, lo, hi int) int { if v < lo { return lo }; if v > hi { return hi }; return v }\n"
			return WorkerResult{Summary: "clamp impl", Tokens: 30}, os.WriteFile(filepath.Join(task.WorkDir, "api.go"), []byte(src), 0o644)
		case "w-test-spec":
			src := "package auddual\n\nimport \"testing\"\n\nfunc TestSpec_ClampBounds(t *testing.T) { if Clamp(5, 0, 10) != 5 { t.Fatal(\"bad\") } }\n"
			return WorkerResult{Summary: "spec tests", Tokens: 15}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)
		case "w-test-chaos":
			src := "package auddual\n\nimport \"testing\"\n\nfunc TestChaos_ClampConcurrent(t *testing.T) { if Clamp(-1, 0, 10) != 0 { t.Fatal(\"bad\") } }\n"
			return WorkerResult{Summary: "chaos tests", Tokens: 15}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(src), 0o644)
		case "w-review":
			mu.Lock()
			reviewPrompt = task.Prompt
			mu.Unlock()
			return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["Untested requirement: Clamp when lo > hi should return lo"]}`, Tokens: 15}, nil
		case "integrator-audit":
			mu.Lock()
			auditFixed = true
			mu.Unlock()
			src := "package auddual\n\nfunc Clamp(v, lo, hi int) int { if lo > hi { return lo }; if v < lo { return lo }; if v > hi { return hi }; return v }\n"
			if err := os.WriteFile(filepath.Join(task.WorkDir, "api.go"), []byte(src), 0o644); err != nil {
				return WorkerResult{}, err
			}
			specSrc := "package auddual\n\nimport \"testing\"\n\nfunc TestSpec_ClampBounds(t *testing.T) { if Clamp(5, 0, 10) != 5 || Clamp(5, 10, 0) != 10 { t.Fatal(\"bad\") } }\n"
			return WorkerResult{Summary: "handled lo>hi", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(specSrc), 0o644)
		default:
			return WorkerResult{}, nil
		}
	}}

	withAudit := true
	orch, err := New(Config{
		RepoDir:         repo,
		Prompt:          "Implement Clamp(v, lo, hi int) int. If lo > hi, return lo.",
		Strategy:        StrategyTournament,
		Workers:         2,
		WallBudget:      180 * time.Second,
		WithSpecAuditor: &withAudit,
		VerifyCmd:       []string{"go", "test", "-race", "./..."},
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
	gotReview := reviewPrompt
	gotAuditFixed := auditFixed
	mu.Unlock()

	if !gotAuditFixed {
		t.Fatal("expected integrator-audit to run")
	}
	for _, want := range []string{
		"requirement-by-requirement coverage audit",
		"Current swarm_contract_spec_test.go:",
		"TestSpec_ClampBounds",
		"Current swarm_contract_chaos_test.go:",
		"TestChaos_ClampConcurrent",
	} {
		if !strings.Contains(gotReview, want) {
			t.Fatalf("w-review prompt missing %q:\n%s", want, gotReview)
		}
	}
	for _, f := range []string{"swarm_contract_spec_test.go", "swarm_contract_chaos_test.go"} {
		if _, err := os.Stat(filepath.Join(repo, f)); !os.IsNotExist(err) {
			t.Fatalf("%s leaked into final repo", f)
		}
	}
	raw, _ := os.ReadFile(filepath.Join(repo, "api.go"))
	if !strings.Contains(string(raw), "lo > hi") {
		t.Fatalf("expected integrator-audit fix persisted in api.go, got:\n%s", string(raw))
	}
}

func TestCollabDualTestOracle(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/cdual\n\ngo 1.22\n",
		"a.go":   "package cdual\n\nfunc A() int { return 0 }\n",
		"b.go":   "package cdual\n\nfunc B() int { return 0 }\n",
	})

	var (
		mu           sync.Mutex
		seenWorkers  = make(map[string]bool)
		reviewPrompt string
	)
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		mu.Lock()
		seenWorkers[task.WorkerID] = true
		mu.Unlock()
		switch task.WorkerID {
		case "w1":
			return WorkerResult{Summary: "a impl", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "a.go"), []byte("package cdual\n\nfunc A() int { return 1 }\n"), 0o644)
		case "w2":
			return WorkerResult{Summary: "b impl", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "b.go"), []byte("package cdual\n\nfunc B() int { return 2 }\n"), 0o644)
		case "w-test-spec":
			src := "package cdual\n\nimport \"testing\"\n\nfunc TestSpec_AB(t *testing.T) { if A() != 1 || B() != 2 { t.Fatal(\"bad\") } }\n"
			return WorkerResult{Summary: "spec", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)
		case "w-test-chaos":
			src := "package cdual\n\nimport \"testing\"\n\nfunc TestChaos_AB(t *testing.T) { if A()+B() != 3 { t.Fatal(\"sum\") } }\n"
			return WorkerResult{Summary: "chaos", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(src), 0o644)
		case "w-review":
			mu.Lock()
			reviewPrompt = task.Prompt
			mu.Unlock()
			return WorkerResult{Summary: `{"verdict":"PASS","gaps":[]}`, Tokens: 10}, nil
		default:
			return WorkerResult{}, nil
		}
	}}

	cfFalse := false
	dualTrue := true
	auditTrue := true
	orch, err := New(Config{
		RepoDir:            repo,
		Prompt:             "Implement A()=1 and B()=2.",
		Strategy:           StrategyCollab,
		Workers:            2,
		ContractFirst:      &cfFalse,
		WithDualTestOracle: &dualTrue,
		WithSpecAuditor:    &auditTrue,
		Subtasks: []SubtaskSpec{
			{WorkerID: "w1", Prompt: "Implement A()=1", OwnedPaths: []string{"a.go"}},
			{WorkerID: "w2", Prompt: "Implement B()=2", OwnedPaths: []string{"b.go"}},
		},
		VerifyCmd: []string{"go", "test", "-race", "./..."},
		Env:       []string{"GOTOOLCHAIN=local"},
		Backend:   backend,
	})
	if err != nil {
		t.Fatal(err)
	}

	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected collab dual-oracle success, got %+v", res)
	}
	mu.Lock()
	gotSpec := seenWorkers["w-test-spec"]
	gotChaos := seenWorkers["w-test-chaos"]
	gotReview := reviewPrompt
	mu.Unlock()
	if !gotSpec || !gotChaos {
		t.Fatalf("expected both w-test-spec and w-test-chaos in collab dual mode, got spec=%v chaos=%v", gotSpec, gotChaos)
	}
	if !strings.Contains(gotReview, "TestSpec_AB") || !strings.Contains(gotReview, "TestChaos_AB") {
		t.Fatalf("w-review prompt missing dual contract tests in collab mode:\n%s", gotReview)
	}
	for _, f := range []string{"swarm_contract_spec_test.go", "swarm_contract_chaos_test.go"} {
		if _, err := os.Stat(filepath.Join(repo, f)); !os.IsNotExist(err) {
			t.Fatalf("%s leaked into final repo", f)
		}
	}
}
