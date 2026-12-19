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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseEscalationTarget(t *testing.T) {
	cases := []struct {
		rawAgent, rawModel, fbAgent, fbModel string
		wantAgent, wantModel                 string
	}{
		{"", "gemini-pro-latest", "fast", "gemini-3-flash-preview", "fast", "gemini-pro-latest"},
		{"", "agy/gemini-3.1-pro-low", "fast", "gemini-3-flash-preview", "agy", "gemini-3.1-pro-low"},
		{"claude", "", "fast", "gemini-3-flash-preview", "claude", ""},
		{"agy", "gemini-3.1-pro-low", "fast", "gemini-3-flash-preview", "agy", "gemini-3.1-pro-low"},
		{"fast", "models/gemini-4-carbon", "fast", "gemini-3-flash-preview", "fast", "models/gemini-4-carbon"},
	}
	for _, tc := range cases {
		gotAgent, gotModel := ParseEscalationTarget(tc.rawAgent, tc.rawModel, tc.fbAgent, tc.fbModel)
		if gotAgent != tc.wantAgent || gotModel != tc.wantModel {
			t.Fatalf("ParseEscalationTarget(%q,%q,%q,%q) = (%q,%q), want (%q,%q)",
				tc.rawAgent, tc.rawModel, tc.fbAgent, tc.fbModel, gotAgent, gotModel, tc.wantAgent, tc.wantModel)
		}
	}
}

func TestTournamentEscalationSkippedOn100PercentPass(t *testing.T) {
	t.Run("skipped when Round-1 winner passes 100%", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		var escalateCalls atomic.Int32

		withTW := true
		dual := true
		withSA := false
		orch, err := New(Config{
			RepoDir:            repo,
			Prompt:             "Implement A, B, C.",
			Strategy:           StrategyTournament,
			Workers:            2,
			AgentWorker:        "fast",
			ModelWorker:        "gemini-3-flash-preview",
			EscalationModel:    "gemini-pro-latest",
			WallBudget:         300 * time.Second,
			WithTestWriter:     &withTW,
			WithDualTestOracle: &dual,
			WithSpecAuditor:    &withSA,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test-spec":
					src := "package calc\nimport \"testing\"\nfunc TestSpec_A(t *testing.T) { if A() != 1 { t.Fatal(\"A\") } }\n"
					return WorkerResult{Summary: "spec", Tokens: 100}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)
				case "w-test-chaos":
					src := "package calc\nimport \"testing\"\nfunc TestChaos_B(t *testing.T) { if B() != 2 { t.Fatal(\"B\") } }\n"
					return WorkerResult{Summary: "chaos", Tokens: 100}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(src), 0o644)
				case "b1", "b2":
					src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "done", Tokens: 200}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "synth-escalate":
					escalateCalls.Add(1)
					return WorkerResult{}, nil
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		res := orch.Run(context.Background())
		if !res.Success || res.BestScore != 1.0 {
			t.Fatalf("expected 100%% pass, got %+v", res)
		}
		if escalateCalls.Load() != 0 || res.Escalated || res.EscalationImproved {
			t.Fatalf("escalation must not fire on 100%% pass: calls=%d res=%+v", escalateCalls.Load(), res)
		}
	})

	t.Run("skipped when synth-r2 achieves 100% pass", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		var escalateCalls atomic.Int32

		withTW := true
		dual := false
		withSA := false
		orch, err := New(Config{
			RepoDir:            repo,
			Prompt:             "Implement A, B, C.",
			Strategy:           StrategyTournament,
			Workers:            2,
			ModelWorker:        "gemini-3-flash-preview",
			EscalationModel:    "gemini-pro-latest",
			WallBudget:         300 * time.Second,
			WithTestWriter:     &withTW,
			WithDualTestOracle: &dual,
			WithSpecAuditor:    &withSA,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test":
					src := "package calc\nimport \"testing\"\nfunc TestA(t *testing.T) { if A() != 1 { t.Fatal(\"A\") } }\nfunc TestB(t *testing.T) { if B() != 2 { t.Fatal(\"B\") } }\n"
					return WorkerResult{Summary: "tests", Tokens: 100}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(src), 0o644)
				case "b1", "b2":
					src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 0 }\nfunc C() int { return 0 }\n"
					return WorkerResult{Summary: "partial", Tokens: 200}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "synth-r2":
					src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "fixed in r2", Tokens: 200}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "synth-escalate":
					escalateCalls.Add(1)
					return WorkerResult{}, nil
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		res := orch.Run(context.Background())
		if !res.Success || res.BestWorker != "synth-r2" || res.BestScore != 1.0 {
			t.Fatalf("expected synth-r2 1.0 pass, got %+v", res)
		}
		if escalateCalls.Load() != 0 || res.Escalated {
			t.Fatalf("escalation must not fire after synth-r2 hits 100%%: calls=%d escalated=%v", escalateCalls.Load(), res.Escalated)
		}
	})
}

func TestTournamentEscalationFiresAndEnforcesMonotonicAdoption(t *testing.T) {
	t.Run("fires after synth-r2 rollback with dual oracle hints and adopts 100% fix", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		var (
			mu          sync.Mutex
			escTask     WorkerTask
			sawEscalate bool
			r3Calls     atomic.Int32
		)

		withTW := true
		dual := true
		withSA := false
		orch, err := New(Config{
			RepoDir:            repo,
			Prompt:             "Implement A, B, C.",
			Strategy:           StrategyTournament,
			Workers:            2,
			AgentWorker:        "fast",
			AgentIntegrator:    "fast",
			ModelWorker:        "gemini-3-flash-preview",
			ModelCoordinator:   "gemini-3-flash-preview",
			ThinkingLevel:      "MEDIUM",
			EscalationModel:    "agy/gemini-3.1-pro-low",
			WallBudget:         300 * time.Second,
			WithTestWriter:     &withTW,
			WithDualTestOracle: &dual,
			WithSpecAuditor:    &withSA,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test-spec":
					src := `package calc
import "testing"
func TestSpec_A(t *testing.T) { if A() != 1 { t.Fatal("A") } }
func TestSpec_B(t *testing.T) { if B() != 2 { t.Fatal("B") } }
`
					return WorkerResult{Summary: "spec", Tokens: 100, PromptTokens: 100},
						os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)
				case "w-test-chaos":
					src := `package calc
import "testing"
func TestChaos_C(t *testing.T) { if C() != 3 { t.Fatal("C") } }
`
					return WorkerResult{Summary: "chaos", Tokens: 100, PromptTokens: 100},
						os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(src), 0o644)
				case "b1":
					// Passes TestSpec_A + TestSpec_B (2/3), fails TestChaos_C.
					src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 0 }\n"
					return WorkerResult{Summary: "b1", Tokens: 200, PromptTokens: 200},
						os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "b2":
					// Passes TestChaos_C (1/3) so its diff becomes a sibling cross-pollination hint!
					src := "package calc\nfunc A() int { return 0 }\nfunc B() int { return 0 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "b2", Tokens: 200, PromptTokens: 200},
						os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "synth-r2":
					// Breaks compilation -> rolled back!
					src := "package calc\nfunc A() int { return undefined_sym }\n"
					return WorkerResult{Summary: "broken r2", Tokens: 300, PromptTokens: 300},
						os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "synth-r3":
					r3Calls.Add(1)
					return WorkerResult{}, nil
				case "synth-escalate":
					mu.Lock()
					escTask = task
					sawEscalate = true
					mu.Unlock()
					src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "escalated 3/3 fix", Tokens: 100_000, PromptTokens: 80_000, OutputTokens: 20_000},
						os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		res := orch.Run(context.Background())
		if !res.Success || res.BestWorker != "synth-escalate" || res.BestScore != 1.0 {
			t.Fatalf("expected synth-escalate 1.0 win, got %+v", res)
		}
		if !res.Escalated || !res.EscalationImproved {
			t.Fatalf("expected Escalated=true EscalationImproved=true, got %+v", res)
		}
		if r3Calls.Load() != 0 {
			t.Fatalf("expected redundant synth-r3 skipped after synth-r2 rollback when escalation configured, got %d calls", r3Calls.Load())
		}

		mu.Lock()
		defer mu.Unlock()
		if !sawEscalate {
			t.Fatal("synth-escalate did not run")
		}
		if escTask.Agent != "agy" || escTask.Model != "gemini-3.1-pro-low" || escTask.MaxTurns != DefaultEscalationMaxTurns || escTask.ThinkingLevel != "MEDIUM" {
			t.Fatalf("unexpected synth-escalate task config: agent=%q model=%q maxTurns=%d tl=%q",
				escTask.Agent, escTask.Model, escTask.MaxTurns, escTask.ThinkingLevel)
		}
		for _, want := range []string{"TestChaos_C", "swarm_contract_spec_test.go", "swarm_contract_chaos_test.go", "Sibling b2 PASSED TestChaos_C", "return 3"} {
			if !strings.Contains(escTask.Prompt, want) {
				t.Fatalf("synth-escalate prompt missing %q:\n%s", want, escTask.Prompt)
			}
		}
		if res.WorkerCosts["synth-escalate"] <= 0 {
			t.Fatalf("expected non-zero WorkerCosts[synth-escalate], got %+v", res.WorkerCosts)
		}
	})

	t.Run("strictly rolls back synth-escalate on regression or exported API drift", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		withTW := true
		dual := false
		withSA := false
		orch, err := New(Config{
			RepoDir:            repo,
			Prompt:             "Implement A, B, C.",
			Strategy:           StrategyTournament,
			Workers:            2,
			ModelWorker:        "gemini-3-flash-preview",
			EscalationModel:    "gemini-4-carbon",
			WallBudget:         300 * time.Second,
			WithTestWriter:     &withTW,
			WithDualTestOracle: &dual,
			WithSpecAuditor:    &withSA,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test":
					src := "package calc\nimport \"testing\"\nfunc TestA(t *testing.T) { if A() != 1 { t.Fatal(\"A\") } }\nfunc TestB(t *testing.T) { if B() != 2 { t.Fatal(\"B\") } }\n"
					return WorkerResult{Summary: "tests", Tokens: 100}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(src), 0o644)
				case "b1", "b2":
					src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 0 }\nfunc C() int { return 0 }\n"
					return WorkerResult{Summary: "1/2", Tokens: 100}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "synth-r2":
					return WorkerResult{Summary: "noop", Tokens: 100}, nil
				case "synth-escalate":
					// Passes both tests BUT alters starter exported signature C() int -> C(x int) int!
					src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C(x int) int { return x }\n"
					return WorkerResult{Summary: "api drift", Tokens: 200}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		res := orch.Run(context.Background())
		if !res.Escalated || res.EscalationImproved {
			t.Fatalf("expected Escalated=true EscalationImproved=false after API drift rejection, got %+v", res)
		}
		if res.BestWorker != "b1" {
			t.Fatalf("expected BestWorker preserved as b1, got %q", res.BestWorker)
		}
		data, _ := os.ReadFile(filepath.Join(repo, "calc.go"))
		if strings.Contains(string(data), "func C(x int)") {
			t.Fatalf("API-drifting synth-escalate patch leaked into repo:\n%s", string(data))
		}
	})

	t.Run("skipped when remaining wall budget is below 75s", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		var escalateCalls atomic.Int32
		withTW := true
		dual := false
		withSA := false
		orch, err := New(Config{
			RepoDir:            repo,
			Prompt:             "Implement A, B, C.",
			Strategy:           StrategyTournament,
			Workers:            2,
			ModelWorker:        "gemini-3-flash-preview",
			EscalationModel:    "gemini-pro-latest",
			WallBudget:         60 * time.Second, // < 75s threshold
			WithTestWriter:     &withTW,
			WithDualTestOracle: &dual,
			WithSpecAuditor:    &withSA,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test":
					src := "package calc\nimport \"testing\"\nfunc TestA(t *testing.T) { if A() != 1 { t.Fatal(\"A\") } }\nfunc TestB(t *testing.T) { if B() != 2 { t.Fatal(\"B\") } }\n"
					return WorkerResult{Summary: "tests", Tokens: 100}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(src), 0o644)
				case "b1", "b2":
					src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 0 }\nfunc C() int { return 0 }\n"
					return WorkerResult{Summary: "1/2", Tokens: 100}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "synth-r2":
					return WorkerResult{Summary: "noop", Tokens: 100}, nil
				case "synth-escalate":
					escalateCalls.Add(1)
					return WorkerResult{}, nil
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		res := orch.Run(context.Background())
		if escalateCalls.Load() != 0 || res.Escalated {
			t.Fatalf("expected synth-escalate skipped with <75s wall budget, got calls=%d escalated=%v", escalateCalls.Load(), res.Escalated)
		}
	})
}

func TestIsEscalationImprovedRaceFix(t *testing.T) {
	prev := testMatrix{
		compiles:     true,
		testCompiles: true,
		testCmdOK:    false,
		hasDataRace:  true,
		passCount:    2,
		totalCount:   2,
	}
	fixedRace := testMatrix{
		compiles:     true,
		testCompiles: true,
		testCmdOK:    true,
		hasDataRace:  false,
		passCount:    2,
		totalCount:   2,
	}
	if !isEscalationImproved(prev, fixedRace) {
		t.Fatal("expected fixing data race with equal passCount to be adopted")
	}
	introducedRace := testMatrix{
		compiles:     true,
		testCompiles: true,
		testCmdOK:    false,
		hasDataRace:  true,
		passCount:    3,
		totalCount:   3,
	}
	if isEscalationImproved(fixedRace, introducedRace) {
		t.Fatal("expected introducing a data race to be rejected")
	}
	deletedTest := testMatrix{
		compiles:     true,
		testCompiles: true,
		testCmdOK:    true,
		hasDataRace:  false,
		passCount:    1,
		totalCount:   1,
	}
	prevTwo := testMatrix{
		compiles:     true,
		testCompiles: true,
		testCmdOK:    false,
		hasDataRace:  false,
		passCount:    1,
		totalCount:   2,
		failedTests:  []string{"TestB"},
	}
	if isEscalationImproved(prevTwo, deletedTest) {
		t.Fatal("expected deleting failing test without increasing passCount to be rejected")
	}
}

func TestCollabEscalationAfterIntegratorR2(t *testing.T) {
	repo := initTournamentGoRepo(t)
	var (
		mu          sync.Mutex
		escTask     WorkerTask
		sawEscalate bool
	)

	cf := false
	withTW := true
	dual := false
	withSA := false
	orch, err := New(Config{
		RepoDir:            repo,
		Prompt:             "Implement A, B, C.",
		Strategy:           StrategyCollab,
		Workers:            2,
		AgentWorker:        "fast",
		AgentIntegrator:    "fast",
		ModelWorker:        "gemini-3-flash-preview",
		EscalationModel:    "gemini-4-carbon",
		ThinkingLevel:      "HIGH",
		WallBudget:         300 * time.Second,
		ContractFirst:      &cf,
		WithTestWriter:     &withTW,
		WithDualTestOracle: &dual,
		WithSpecAuditor:    &withSA,
		Subtasks: []SubtaskSpec{
			{WorkerID: "w1", OwnedPaths: []string{"calc.go"}},
		},
		Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "w-test":
				src := "package calc\nimport \"testing\"\nfunc TestA(t *testing.T) { if A() != 1 { t.Fatal(\"A\") } }\nfunc TestB(t *testing.T) { if B() != 2 { t.Fatal(\"B\") } }\n"
				return WorkerResult{Summary: "tests", Tokens: 100}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(src), 0o644)
			case "w1":
				src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 0 }\nfunc C() int { return 0 }\n"
				return WorkerResult{Summary: "w1 partial", Tokens: 150}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
			case "integrator-r1", "integrator-r2":
				// Neither integrator fixes TestB.
				src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 99 }\nfunc C() int { return 0 }\n"
				return WorkerResult{Summary: "still broken", Tokens: 150}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
			case "synth-escalate":
				mu.Lock()
				escTask = task
				sawEscalate = true
				mu.Unlock()
				src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
				return WorkerResult{Summary: "escalate fixed collab", Tokens: 500, PromptTokens: 400, OutputTokens: 100},
					os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	res := orch.Run(context.Background())
	if !res.Success || !res.Escalated || !res.EscalationImproved {
		t.Fatalf("expected collab escalation to succeed and adopt fix, got %+v", res)
	}
	mu.Lock()
	defer mu.Unlock()
	if !sawEscalate {
		t.Fatal("expected synth-escalate to run after integrator-r2 failed")
	}
	if escTask.Model != "gemini-4-carbon" || escTask.MaxTurns != DefaultEscalationMaxTurns || escTask.ThinkingLevel != "HIGH" {
		t.Fatalf("unexpected collab synth-escalate task: model=%q maxTurns=%d tl=%q", escTask.Model, escTask.MaxTurns, escTask.ThinkingLevel)
	}
	if !strings.Contains(escTask.Prompt, "TestB") {
		t.Fatalf("collab synth-escalate prompt missing failing test TestB:\n%s", escTask.Prompt)
	}
}
