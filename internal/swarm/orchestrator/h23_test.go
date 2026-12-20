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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSpecSynthR3ChargesFlashNotProFallback(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/optr3cost\n\ngo 1.22\n",
		"engine.go": `package optr3cost

import "time"

func Compute(filter string) int {
	time.Sleep(35 * time.Millisecond)
	if filter == "" {
		return 100
	}
	return 10
}
`,
		"engine_test.go": `package optr3cost

import "testing"

func TestCompute(t *testing.T) {
	if got := Compute("a"); got != 10 {
		t.Fatalf("Compute(a) = %d, want 10", got)
	}
}
`,
	})

	equivSrc := `package optr3cost

import "testing"

func TestEquivEmptyFilter(t *testing.T) {
	if got := Compute(""); got != 100 {
		t.Fatalf("Compute(\"\") = %d, want 100", got)
	}
}
`
	implWithDelay := func(ms int) string {
		return fmt.Sprintf(`package optr3cost

import "time"

func Compute(filter string) int {
	time.Sleep(%d * time.Millisecond)
	if filter == "" {
		return 100
	}
	return 10
}
`, ms)
	}

	var sawR3 atomic.Bool
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		switch task.WorkerID {
		case "w-equiv":
			return WorkerResult{Summary: "equiv", Tokens: 1000, PromptTokens: 1000},
				os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(equivSrc), 0o644)
		case "spec-1":
			return WorkerResult{Summary: "r1 30ms", Tokens: 1000, PromptTokens: 1000},
				os.WriteFile(filepath.Join(task.WorkDir, "engine.go"), []byte(implWithDelay(30)), 0o644)
		case "spec-2":
			return WorkerResult{Summary: "r1 25ms", Tokens: 1000, PromptTokens: 1000},
				os.WriteFile(filepath.Join(task.WorkDir, "engine.go"), []byte(implWithDelay(25)), 0o644)
		case "spec-synth-r2":
			return WorkerResult{Summary: "r2 15ms", Tokens: 1000, PromptTokens: 1000},
				os.WriteFile(filepath.Join(task.WorkDir, "engine.go"), []byte(implWithDelay(15)), 0o644)
		case "spec-synth-r3":
			sawR3.Store(true)
			// 1M uncached prompt + 100k output + 100k thought:
			// Flash = 1.0*0.15 + 0.2*0.60 = $0.27
			// Pro fallback (the old bug) = 1.0*1.25 + 0.2*10.00 = $3.25
			return WorkerResult{
					Summary:       "r3 2ms",
					Tokens:        1_200_000,
					PromptTokens:  1_000_000,
					OutputTokens:  100_000,
					ThoughtTokens: 100_000,
				},
				os.WriteFile(filepath.Join(task.WorkDir, "engine.go"), []byte(implWithDelay(2)), 0o644)
		default:
			return WorkerResult{}, nil
		}
	}}

	orch, err := New(Config{
		RepoDir:          repo,
		Prompt:           "Optimize Compute benchmark latency to < 10 ms while preserving exact semantics.",
		Strategy:         StrategySpeculative,
		Workers:          2,
		Rounds:           2,
		WallBudget:       240 * time.Second,
		ModelCoordinator: "gemini-3-flash-preview",
		ModelWorker:      "gemini-3-flash-preview",
		VerifyCmd:        []string{"go", "test", "./..."},
		Env:              []string{"GOTOOLCHAIN=local"},
		Backend:          backend,
	})
	if err != nil {
		t.Fatal(err)
	}

	res := orch.Run(context.Background())
	if !res.Success || !sawR3.Load() {
		t.Fatalf("expected spec-synth-r3 to run and succeed, sawR3=%v res=%+v", sawR3.Load(), res)
	}
	wantR3Cost := EstimateCostUSD("gemini-3-flash-preview", 1_000_000, 0, 100_000, 100_000) // $0.27
	gotR3Cost, ok := res.WorkerCosts["spec-synth-r3"]
	if !ok {
		t.Fatalf("expected WorkerCosts[\"spec-synth-r3\"] recorded, got %+v", res.WorkerCosts)
	}
	if !almostEqual(gotR3Cost, wantR3Cost, 1e-9) {
		t.Fatalf("spec-synth-r3 cost = $%.6f, want Flash pricing $%.6f (Pro fallback would be $3.25)", gotR3Cost, wantR3Cost)
	}
	if res.EstimatedCostUSD > 0.30 {
		t.Fatalf("total EstimatedCostUSD = $%.6f, expected Flash-priced total < $0.30", res.EstimatedCostUSD)
	}
}

func TestSpecAuditFrontierAuditorAndAuditEscalation(t *testing.T) {
	t.Run("ModelAuditor gemini-4-carbon receives capped LOW thinkingLevel and generous auditorTimeout", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		var (
			gotModel   string
			gotTL      string
			gotTimeout time.Duration
			hasDL      bool
		)
		withTW := true
		dual := false
		withSA := true
		orch, err := New(Config{
			RepoDir:             repo,
			Prompt:              "Implement A=1, B=2, C=3.",
			Strategy:            StrategyTournament,
			Workers:             2,
			ModelCoordinator:    "gemini-3-flash-preview",
			ModelWorker:         "gemini-3-flash-preview",
			ModelAuditor:        "gemini-4-carbon",
			ThinkingLevel:       "MEDIUM",
			ThinkingLevelWorker: "LOW",
			WallBudget:          300 * time.Second,
			WithTestWriter:      &withTW,
			WithDualTestOracle:  &dual,
			WithSpecAuditor:     &withSA,
			VerifyCmd:           []string{"go", "test", "./..."},
			Env:                 []string{"GOTOOLCHAIN=local"},
			Backend: funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test":
					src := "package calc\nimport \"testing\"\nfunc TestA(t *testing.T) { if A() != 1 { t.Fatal(\"A\") } }\n"
					return WorkerResult{Summary: "tests", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(src), 0o644)
				case "b1", "b2":
					src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "ok", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "w-review":
					gotModel = task.Model
					gotTL = task.ThinkingLevel
					if dl, ok := ctx.Deadline(); ok {
						hasDL = true
						gotTimeout = time.Until(dl)
					}
					return WorkerResult{Summary: `{"verdict":"PASS","gaps":[]}`, Tokens: 20}, nil
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected success, got %+v", res)
		}
		if gotModel != "gemini-4-carbon" {
			t.Fatalf("w-review model = %q, want gemini-4-carbon", gotModel)
		}
		if gotTL != "LOW" {
			t.Fatalf("w-review thinkingLevel = %q, want LOW for gemini-4-carbon ModelAuditor", gotTL)
		}
		if !hasDL || gotTimeout < 30*time.Second || gotTimeout > 91*time.Second {
			t.Fatalf("w-review auditorTimeout = (%v, %v), want [30s, 90s]", hasDL, gotTimeout)
		}
	})

	t.Run("audit-rollback triggers synth-escalate with localized culprit files and passes -race -count=3", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		var (
			mu             sync.Mutex
			escModel       string
			escPrompt      string
			auditCalls     int
			escCalls       int
			sawCount3After bool
		)
		verifyRunner := func(_ context.Context, dir string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				data, _ := os.ReadFile(filepath.Join(dir, "calc.go"))
				src := string(data)
				if strings.Contains(src, "// racy-audit-patch") {
					return "WARNING: DATA RACE\nWrite at 0x01 by goroutine 7:\n  example.com/calc.A()\n      calc.go:3 +0x10\nFAIL\n", errors.New("exit status 1")
				}
				if strings.Contains(src, "// escalated-fix") && slices.Contains(argv, "-count=3") {
					mu.Lock()
					sawCount3After = true
					mu.Unlock()
				}
				return "=== RUN   TestA\n--- PASS: TestA (0.00s)\nPASS\n", nil
			}
			return "", nil
		}

		withTW := true
		dual := false
		withSA := true
		orch, err := New(Config{
			RepoDir:            repo,
			Prompt:             "Implement A=1, B=2, C=3.",
			Strategy:           StrategyTournament,
			Workers:            2,
			ModelCoordinator:   "gemini-3-flash-preview",
			ModelWorker:        "gemini-3-flash-preview",
			ModelAuditor:       "gemini-4-carbon",
			EscalationModel:    "gemini-4-carbon",
			WallBudget:         300 * time.Second,
			WithTestWriter:     &withTW,
			WithDualTestOracle: &dual,
			WithSpecAuditor:    &withSA,
			VerifyCmd:          []string{"go", "test", "./..."},
			VerifyRunner:       verifyRunner,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test":
					src := "package calc\nimport \"testing\"\nfunc TestA(t *testing.T) { if A() != 1 { t.Fatal(\"A\") } }\n"
					return WorkerResult{Summary: "tests", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(src), 0o644)
				case "b1", "b2":
					src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "ok", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "w-review":
					// 2 gaps (< 3) -> runs integrator-audit first; integrator-audit rolls back on -race -> triggers synth-escalate.
					return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["calc.go: missing race-safe guard on A","calc.go: missing edge check on B"]}`, Tokens: 20}, nil
				case "integrator-audit":
					mu.Lock()
					auditCalls++
					mu.Unlock()
					src := "// racy-audit-patch\npackage calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "racy audit", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "synth-escalate":
					mu.Lock()
					escCalls++
					escModel = task.Model
					escPrompt = task.Prompt
					mu.Unlock()
					src := "// escalated-fix\npackage calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "clean escalated fix", Tokens: 40}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatal(err)
		}

		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected success, got %+v", res)
		}
		if !res.Escalated || !res.EscalationImproved {
			t.Fatalf("expected Escalated=true EscalationImproved=true, got %+v", res)
		}
		mu.Lock()
		defer mu.Unlock()
		if auditCalls != 1 || escCalls != 1 {
			t.Fatalf("expected auditCalls=1 escCalls=1, got audit=%d esc=%d", auditCalls, escCalls)
		}
		if escModel != "gemini-4-carbon" {
			t.Fatalf("synth-escalate model = %q, want gemini-4-carbon", escModel)
		}
		if !strings.Contains(escPrompt, "Culprit files referenced in audit gaps/traces: [calc.go]") {
			t.Fatalf("expected localized culprit calc.go in synth-escalate prompt:\n%s", escPrompt)
		}
		if !strings.Contains(escPrompt, "WARNING: DATA RACE") {
			t.Fatalf("expected rolled-back race trace in synth-escalate prompt:\n%s", escPrompt)
		}
		if !sawCount3After {
			t.Fatal("expected synth-escalate to be verified under -race -count=3")
		}
		finalSrc, err := os.ReadFile(filepath.Join(repo, "calc.go"))
		if err != nil || !strings.Contains(string(finalSrc), "// escalated-fix") {
			t.Fatalf("expected escalated-fix committed to repo, err=%v src=%s", err, string(finalSrc))
		}
	})

	t.Run("audit-first runs integrator-audit even when w-review finds >=3 gaps and skips synth-escalate on clean pass", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		var (
			auditCalls atomic.Int32
			escCalls   atomic.Int32
		)
		verifyRunner := func(_ context.Context, _ string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				return "=== RUN   TestA\n--- PASS: TestA (0.00s)\nPASS\n", nil
			}
			return "", nil
		}

		withTW := true
		dual := false
		withSA := true
		orch, err := New(Config{
			RepoDir:             repo,
			Prompt:              "Implement A=1, B=2, C=3.",
			Strategy:            StrategyTournament,
			Workers:             2,
			ModelCoordinator:    "gemini-3-flash-preview",
			ModelWorker:         "gemini-3-flash-preview",
			EscalationModel:     "gemini-4-carbon",
			ThinkingLevel:       "MEDIUM",
			ThinkingLevelWorker: "LOW",
			WallBudget:          300 * time.Second,
			WithTestWriter:      &withTW,
			WithDualTestOracle:  &dual,
			WithSpecAuditor:     &withSA,
			VerifyCmd:           []string{"go", "test", "./..."},
			VerifyRunner:        verifyRunner,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test":
					src := "package calc\nimport \"testing\"\nfunc TestA(t *testing.T) { if A() != 1 { t.Fatal(\"A\") } }\n"
					return WorkerResult{Summary: "tests", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(src), 0o644)
				case "b1", "b2":
					src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "ok", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "w-review":
					return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["calc.go: gap 1","calc.go: gap 2","calc.go: gap 3"]}`, Tokens: 20}, nil
				case "integrator-audit":
					auditCalls.Add(1)
					src := "// audit-first-fix\npackage calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "audit fix", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "synth-escalate":
					escCalls.Add(1)
					return WorkerResult{Summary: "should not run"}, nil
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success || res.Escalated || res.EscalationImproved {
			t.Fatalf("expected audit-first clean pass without escalation, got %+v", res)
		}
		if auditCalls.Load() != 1 || escCalls.Load() != 0 {
			t.Fatalf("expected integrator-audit called once (1) and synth-escalate skipped (0), got audit=%d esc=%d", auditCalls.Load(), escCalls.Load())
		}
		finalSrc, err := os.ReadFile(filepath.Join(repo, "calc.go"))
		if err != nil || !strings.Contains(string(finalSrc), "// audit-first-fix") {
			t.Fatalf("expected audit-first-fix persisted in calc.go, err=%v src=%s", err, string(finalSrc))
		}
	})

	t.Run("audit synth-escalate rolls back cleanly on -race -count=3 failure", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		verifyRunner := func(_ context.Context, dir string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				data, _ := os.ReadFile(filepath.Join(dir, "calc.go"))
				if strings.Contains(string(data), "// flaky-escalate") && slices.Contains(argv, "-count=3") {
					return "WARNING: DATA RACE\npanic: send on closed channel\nFAIL\n", errors.New("exit status 1")
				}
				return "=== RUN   TestA\n--- PASS: TestA (0.00s)\nPASS\n", nil
			}
			return "", nil
		}

		withTW := true
		dual := false
		withSA := true
		orch, err := New(Config{
			RepoDir:            repo,
			Prompt:             "Implement A=1, B=2, C=3.",
			Strategy:           StrategyTournament,
			Workers:            2,
			ModelCoordinator:   "gemini-3-flash-preview",
			ModelWorker:        "gemini-3-flash-preview",
			EscalationModel:    "gemini-4-carbon",
			WallBudget:         300 * time.Second,
			WithTestWriter:     &withTW,
			WithDualTestOracle: &dual,
			WithSpecAuditor:    &withSA,
			VerifyCmd:          []string{"go", "test", "./..."},
			VerifyRunner:       verifyRunner,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test":
					src := "package calc\nimport \"testing\"\nfunc TestA(t *testing.T) { if A() != 1 { t.Fatal(\"A\") } }\n"
					return WorkerResult{Summary: "tests", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(src), 0o644)
				case "b1", "b2":
					src := "// clean-pre-audit\npackage calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "ok", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "w-review":
					return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["calc.go: g1","calc.go: g2","calc.go: g3"]}`, Tokens: 20}, nil
				case "synth-escalate":
					src := "// flaky-escalate\npackage calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "flaky", Tokens: 30}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success || !res.Escalated || res.EscalationImproved {
			t.Fatalf("expected clean rollback with Escalated=true EscalationImproved=false, got %+v", res)
		}
		finalSrc, err := os.ReadFile(filepath.Join(repo, "calc.go"))
		if err != nil || !strings.Contains(string(finalSrc), "// clean-pre-audit") || strings.Contains(string(finalSrc), "// flaky-escalate") {
			t.Fatalf("expected rollback to clean-pre-audit, err=%v src=%s", err, string(finalSrc))
		}
	})
}

func TestAdaptiveAuditRaceStressGate(t *testing.T) {
	t.Run("chooseAdaptiveAuditRaceCmd adapts count by single-run duration and deadline", func(t *testing.T) {
		ctx := context.Background()
		if cmd, cnt := chooseAdaptiveAuditRaceCmd(ctx, 2*time.Second); cnt != 3 || !slices.Contains(cmd, "-count=3") {
			t.Fatalf("2s run: got (cnt=%d, cmd=%v), want -count=3", cnt, cmd)
		}
		if cmd, cnt := chooseAdaptiveAuditRaceCmd(ctx, 12*time.Second); cnt != 2 || !slices.Contains(cmd, "-count=2") {
			t.Fatalf("12s run: got (cnt=%d, cmd=%v), want -count=2", cnt, cmd)
		}
		if cmd, cnt := chooseAdaptiveAuditRaceCmd(ctx, 22*time.Second); cnt != 1 || len(cmd) != 0 {
			t.Fatalf("22s run: got (cnt=%d, cmd=%v), want no extra stress pass", cnt, cmd)
		}

		// Tight deadline: 8s single run with 22s remaining cannot fit 3*8+5=29s,
		// so it steps down cleanly to -count=2 (2*8+5=21s <= 22s).
		tightCtx, cancel := context.WithTimeout(ctx, 22*time.Second)
		defer cancel()
		if cmd, cnt := chooseAdaptiveAuditRaceCmd(tightCtx, 8*time.Second); cnt != 2 || !slices.Contains(cmd, "-count=2") {
			t.Fatalf("8s run with 22s deadline: got (cnt=%d, cmd=%v), want -count=2", cnt, cmd)
		}
	})

	t.Run("integrator-audit rolls back when -race -count=1 passes but -race -count=3 catches DATA RACE", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		var sawCount1, sawCount3 atomic.Bool
		verifyRunner := func(_ context.Context, dir string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				data, _ := os.ReadFile(filepath.Join(dir, "calc.go"))
				if strings.Contains(string(data), "// intermittent-race") {
					if slices.Contains(argv, "-count=1") {
						sawCount1.Store(true)
						return "=== RUN   TestA\n--- PASS: TestA (0.00s)\nPASS\n", nil
					}
					if slices.Contains(argv, "-count=3") {
						sawCount3.Store(true)
						return "WARNING: DATA RACE\npanic: send on closed channel\nFAIL\n", errors.New("exit status 1")
					}
				}
				return "=== RUN   TestA\n--- PASS: TestA (0.00s)\nPASS\n", nil
			}
			return "", nil
		}

		withTW := true
		dual := false
		withSA := true
		orch, err := New(Config{
			RepoDir:            repo,
			Prompt:             "Implement A=1, B=2, C=3.",
			Strategy:           StrategyTournament,
			Workers:            2,
			ModelWorker:        "gemini-3-flash-preview",
			WallBudget:         240 * time.Second,
			WithTestWriter:     &withTW,
			WithDualTestOracle: &dual,
			WithSpecAuditor:    &withSA,
			VerifyCmd:          []string{"go", "test", "./..."},
			VerifyRunner:       verifyRunner,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test":
					src := "package calc\nimport \"testing\"\nfunc TestA(t *testing.T) { if A() != 1 { t.Fatal(\"A\") } }\n"
					return WorkerResult{Summary: "tests", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(src), 0o644)
				case "b1", "b2":
					src := "// safe-baseline\npackage calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "ok", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "w-review":
					return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["calc.go: tighten Flush"]}`, Tokens: 20}, nil
				case "integrator-audit":
					src := "// intermittent-race\npackage calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "audit patch", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatal(err)
		}

		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected rollback to preserve passing baseline, got %+v", res)
		}
		if !sawCount1.Load() || !sawCount3.Load() {
			t.Fatalf("expected both -count=1 (%v) and -count=3 (%v) to run", sawCount1.Load(), sawCount3.Load())
		}
		finalSrc, err := os.ReadFile(filepath.Join(repo, "calc.go"))
		if err != nil || !strings.Contains(string(finalSrc), "// safe-baseline") || strings.Contains(string(finalSrc), "// intermittent-race") {
			t.Fatalf("expected rollback to safe-baseline, err=%v src=%s", err, string(finalSrc))
		}
	})
}

func TestDualOracleEarlyPassShortCircuitGuards(t *testing.T) {
	makeRepo := func(t *testing.T) string {
		t.Helper()
		return initGoRepo(t, map[string]string{
			"go.mod":  "module example.com/dualguard\n\ngo 1.22\n",
			"calc.go": "package dualguard\nfunc F() int { return 0 }\n",
		})
	}

	makeTestFile := func(prefix string, n int) string {
		var sb strings.Builder
		sb.WriteString("package dualguard\nimport \"testing\"\n")
		for i := 1; i <= n; i++ {
			fmt.Fprintf(&sb, "func Test%s_%d(t *testing.T) { if F() != 1 { t.Fatal(\"bad\") } }\n", prefix, i)
		}
		return sb.String()
	}

	makePassOut := func(prefix string, n int) string {
		var sb strings.Builder
		for i := 1; i <= n; i++ {
			fmt.Fprintf(&sb, "=== RUN   Test%s_%d\n--- PASS: Test%s_%d (0.00s)\n", prefix, i, prefix, i)
		}
		sb.WriteString("PASS\n")
		return sb.String()
	}

	t.Run("does NOT short-circuit when only 1 of 2 dual-lens oracles completes", func(t *testing.T) {
		repo := makeRepo(t)
		var b2Completed atomic.Bool
		specSrc := makeTestFile("Spec", 8)

		fastVerify := func(_ context.Context, _ string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				return makePassOut("Spec", 8), nil
			}
			return "", nil
		}
		withAudit := false
		orch, err := New(Config{
			RepoDir:         repo,
			Prompt:          "Implement F() == 1.",
			Strategy:        StrategyTournament,
			Workers:         2,
			WithSpecAuditor: &withAudit,
			VerifyCmd:       []string{"go", "test", "-race", "./..."},
			VerifyRunner:    fastVerify,
			Backend: funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test-spec":
					return WorkerResult{Summary: "spec", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
				case "w-test-chaos":
					return WorkerResult{}, errors.New("chaos oracle timed out")
				case "b1":
					return WorkerResult{Summary: "b1 fast", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package dualguard\nfunc F() int { return 1 }\n"), 0o644)
				case "b2":
					select {
					case <-ctx.Done():
						return WorkerResult{}, ctx.Err()
					case <-time.After(250 * time.Millisecond):
						b2Completed.Store(true)
						return WorkerResult{Summary: "b2 complete", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package dualguard\nfunc F() int { return 1 }\n"), 0o644)
					}
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected success, got %+v", res)
		}
		if !b2Completed.Load() || res.CancelledSiblings != 0 {
			t.Fatalf("expected b2 NOT cancelled when w-test-chaos failed (b2Completed=%v cancelled=%d)", b2Completed.Load(), res.CancelledSiblings)
		}
	})

	t.Run("does NOT short-circuit when combined dual-lens tests are below floor of 8", func(t *testing.T) {
		repo := makeRepo(t)
		var b2Completed atomic.Bool
		specSrc := makeTestFile("Spec", 4)
		chaosSrc := makeTestFile("Chaos", 3) // 4 + 3 = 7 < 8

		fastVerify := func(_ context.Context, _ string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				return strings.TrimSuffix(makePassOut("Spec", 4), "PASS\n") + makePassOut("Chaos", 3), nil
			}
			return "", nil
		}
		withAudit := false
		orch, err := New(Config{
			RepoDir:         repo,
			Prompt:          "Implement F() == 1.",
			Strategy:        StrategyTournament,
			Workers:         2,
			WithSpecAuditor: &withAudit,
			VerifyCmd:       []string{"go", "test", "-race", "./..."},
			VerifyRunner:    fastVerify,
			Backend: funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test-spec":
					return WorkerResult{Summary: "spec", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
				case "w-test-chaos":
					return WorkerResult{Summary: "chaos", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
				case "b1":
					return WorkerResult{Summary: "b1 fast", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package dualguard\nfunc F() int { return 1 }\n"), 0o644)
				case "b2":
					select {
					case <-ctx.Done():
						return WorkerResult{}, ctx.Err()
					case <-time.After(250 * time.Millisecond):
						b2Completed.Store(true)
						return WorkerResult{Summary: "b2 complete", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package dualguard\nfunc F() int { return 1 }\n"), 0o644)
					}
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected success, got %+v", res)
		}
		if !b2Completed.Load() || res.CancelledSiblings != 0 {
			t.Fatalf("expected b2 NOT cancelled with only 7 combined tests (b2Completed=%v cancelled=%d)", b2Completed.Load(), res.CancelledSiblings)
		}
	})

	t.Run("short-circuits when both dual-lens oracles compile with >=8 tests and still runs frontier w-review", func(t *testing.T) {
		repo := makeRepo(t)
		var reviewModel string
		specSrc := makeTestFile("Spec", 4)
		chaosSrc := makeTestFile("Chaos", 4) // 4 + 4 = 8 >= 8

		fastVerify := func(_ context.Context, _ string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				return strings.TrimSuffix(makePassOut("Spec", 4), "PASS\n") + makePassOut("Chaos", 4), nil
			}
			return "", nil
		}
		withAudit := true
		orch, err := New(Config{
			RepoDir:         repo,
			Prompt:          "Implement F() == 1.",
			Strategy:        StrategyTournament,
			Workers:         3,
			ModelWorker:     "gemini-3-flash-preview",
			ModelAuditor:    "gemini-4-carbon",
			WithSpecAuditor: &withAudit,
			VerifyCmd:       []string{"go", "test", "-race", "./..."},
			VerifyRunner:    fastVerify,
			Backend: funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test-spec":
					return WorkerResult{Summary: "spec", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
				case "w-test-chaos":
					return WorkerResult{Summary: "chaos", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
				case "b1":
					return WorkerResult{Summary: "b1 fast", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package dualguard\nfunc F() int { return 1 }\n"), 0o644)
				case "b2", "b3":
					select {
					case <-ctx.Done():
						return WorkerResult{}, ctx.Err()
					case <-time.After(5 * time.Second):
						return WorkerResult{Summary: "slow"}, nil
					}
				case "w-review":
					reviewModel = task.Model
					return WorkerResult{Summary: `{"verdict":"PASS","gaps":[]}`, Tokens: 10}, nil
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success || res.CancelledSiblings != 2 || res.BestWorker != "b1" {
			t.Fatalf("expected early-pass short-circuit of b2/b3, got %+v", res)
		}
		if reviewModel != "gemini-4-carbon" {
			t.Fatalf("expected frontier w-review on gemini-4-carbon after early-pass short-circuit, got %q", reviewModel)
		}
	})
}
