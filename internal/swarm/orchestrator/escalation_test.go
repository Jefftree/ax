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
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/gate"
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

func TestTournamentPhase1TimeoutEscalationCap(t *testing.T) {
	now := time.Date(2026, 12, 19, 14, 0, 0, 0, time.UTC)
	pb := newPhaseBudget(context.Background(), 440*time.Second, now)

	gotNoEsc := pb.tournamentPhase1Timeout(now, false)
	wantNoEsc := 242 * time.Second
	if gotNoEsc != wantNoEsc {
		t.Fatalf("tournamentPhase1Timeout(false) = %v, want %v", gotNoEsc, wantNoEsc)
	}

	gotEsc := pb.tournamentPhase1Timeout(now, true)
	wantEsc := 440 * time.Second * 48 / 100
	if gotEsc != wantEsc {
		t.Fatalf("tournamentPhase1Timeout(true) = %v, want %v", gotEsc, wantEsc)
	}
}

func TestDefaultEquivOracleMaxTurns(t *testing.T) {
	if DefaultEquivOracleMaxTurns != 14 {
		t.Fatalf("DefaultEquivOracleMaxTurns = %d, want 14", DefaultEquivOracleMaxTurns)
	}
}

func TestSpecAuditSalvagedIntegratorRaceGate(t *testing.T) {
	makeRepo := func(t *testing.T) string {
		t.Helper()
		return initGoRepo(t, map[string]string{
			"go.mod": "module example.com/auditsalvage\n\ngo 1.22\n",
			"store.go": `package auditsalvage

type Store struct{}

func (s *Store) Inc() {}
func (s *Store) Get() int { return 0 }
`,
		})
	}
	cleanStore := `package auditsalvage

import "sync"

type Store struct {
	mu sync.Mutex
	n  int
}

func (s *Store) Inc() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.n++
}

func (s *Store) Get() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.n
}
`
	chaosTest := `package auditsalvage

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
	specTest := `package auditsalvage

import "testing"

func TestSpecBasicStore(t *testing.T) {
	var s Store
	s.Inc()
	if s.Get() != 1 {
		t.Fatalf("got %d, want 1", s.Get())
	}
}
`

	t.Run("salvaged racy patch rolls back to preAuditSHA", func(t *testing.T) {
		repo := makeRepo(t)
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
			Backend: funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "b1", "b2":
					return WorkerResult{Summary: "clean", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "store.go"), []byte(cleanStore), 0o644)
				case "w-test-spec":
					return WorkerResult{Summary: "spec", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(specTest), 0o644)
				case "w-test-chaos":
					return WorkerResult{Summary: "chaos", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(chaosTest), 0o644)
				case "w-review":
					return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["Optimize Get lock contention"]}`, Tokens: 10}, nil
				case "integrator-audit":
					racy := strings.Replace(cleanStore, "s.mu.Lock()\n\tdefer s.mu.Unlock()\n\treturn s.n", "return s.n", 1)
					if err := os.WriteFile(filepath.Join(task.WorkDir, "store.go"), []byte(racy), 0o644); err != nil {
						return WorkerResult{}, err
					}
					patch, err := gate.CaptureDiff(ctx, task.WorkDir)
					if err != nil {
						return WorkerResult{}, err
					}
					return WorkerResult{Summary: "salvaged racy", Partial: true, Patch: patch, Tokens: 25}, errors.New("max turns reached (30)")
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
			t.Fatalf("expected clean rollback on salvaged racy audit, got %+v", res)
		}
		finalSrc, err := os.ReadFile(filepath.Join(repo, "store.go"))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(finalSrc), "defer s.mu.Unlock()\n\treturn s.n") {
			t.Fatalf("expected racy salvaged audit rolled back, got:\n%s", string(finalSrc))
		}
	})

	t.Run("salvaged race-free patch passes -race gate and is adopted", func(t *testing.T) {
		repo := makeRepo(t)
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
			Backend: funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "b1", "b2":
					return WorkerResult{Summary: "clean", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "store.go"), []byte(cleanStore), 0o644)
				case "w-test-spec":
					return WorkerResult{Summary: "spec", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(specTest), 0o644)
				case "w-test-chaos":
					return WorkerResult{Summary: "chaos", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(chaosTest), 0o644)
				case "w-review":
					return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["Add doc comment to Store"]}`, Tokens: 10}, nil
				case "integrator-audit":
					improved := "// Store is concurrency-safe.\n" + cleanStore
					if err := os.WriteFile(filepath.Join(task.WorkDir, "store.go"), []byte(improved), 0o644); err != nil {
						return WorkerResult{}, err
					}
					patch, err := gate.CaptureDiff(ctx, task.WorkDir)
					if err != nil {
						return WorkerResult{}, err
					}
					return WorkerResult{Summary: "salvaged clean", Partial: true, Patch: patch, Tokens: 25}, context.DeadlineExceeded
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
			t.Fatalf("expected salvaged race-free audit to succeed, got %+v", res)
		}
		finalSrc, err := os.ReadFile(filepath.Join(repo, "store.go"))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(finalSrc), "// Store is concurrency-safe.") {
			t.Fatalf("expected salvaged race-free audit to be adopted, got:\n%s", string(finalSrc))
		}
	})
}

func TestTournamentSynthR2EscalationTimeout(t *testing.T) {
	now := time.Date(2026, 12, 19, 14, 30, 0, 0, time.UTC)

	// 440s total, 300s remaining -> 55% = 165s, capped at 130s.
	pb := phaseBudget{enabled: true, total: 440 * time.Second, deadline: now.Add(300 * time.Second)}
	if got := pb.tournamentSynthR2EscalationTimeout(now); got != 130*time.Second {
		t.Fatalf("rem=300s: got %v, want 130s", got)
	}

	// 440s total, 200s remaining -> 55% = 110s.
	pb.deadline = now.Add(200 * time.Second)
	if got := pb.tournamentSynthR2EscalationTimeout(now); got != 110*time.Second {
		t.Fatalf("rem=200s: got %v, want 110s", got)
	}

	// 440s total, 100s remaining -> 55% = 55s, floored to 60s.
	pb.deadline = now.Add(100 * time.Second)
	if got := pb.tournamentSynthR2EscalationTimeout(now); got != 60*time.Second {
		t.Fatalf("rem=100s: got %v, want 60s", got)
	}

	// 440s total, 45s remaining -> clamped to 45s.
	pb.deadline = now.Add(45 * time.Second)
	if got := pb.tournamentSynthR2EscalationTimeout(now); got != 45*time.Second {
		t.Fatalf("rem=45s: got %v, want 45s", got)
	}

	// End-to-end check: when EscalationModel is set, synth-r2 receives a bounded
	// context deadline <= 130s (well below the 440s outer budget).
	repo := initTournamentGoRepo(t)
	var r2Rem time.Duration
	var r2HasDeadline bool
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
		WallBudget:         440 * time.Second,
		WithTestWriter:     &withTW,
		WithDualTestOracle: &dual,
		WithSpecAuditor:    &withSA,
		Backend: funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "w-test":
				src := "package calc\nimport \"testing\"\nfunc TestA(t *testing.T) { if A() != 1 { t.Fatal(\"A\") } }\nfunc TestB(t *testing.T) { if B() != 2 { t.Fatal(\"B\") } }\n"
				return WorkerResult{Summary: "tests", Tokens: 50}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(src), 0o644)
			case "b1", "b2":
				src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 0 }\nfunc C() int { return 0 }\n"
				return WorkerResult{Summary: "1/2", Tokens: 50}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
			case "synth-r2":
				if dl, ok := ctx.Deadline(); ok {
					r2HasDeadline = true
					r2Rem = time.Until(dl)
				}
				src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
				return WorkerResult{Summary: "fixed", Tokens: 50}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("expected success, got %+v", res)
	}
	if !r2HasDeadline || r2Rem > 131*time.Second || r2Rem < 55*time.Second {
		t.Fatalf("expected synth-r2 bounded to [60s, 130s] under escalation, got hasDeadline=%v rem=%v", r2HasDeadline, r2Rem)
	}
}

func TestEquivOraclePromptNilEmptySliceTolerance(t *testing.T) {
	prompt := buildEquivOraclePrompt("Optimize Engine", "")
	want := "When comparing slice results in differential equivalence tests, treat nil and empty slice (len == 0) as equal — do NOT fail reflect.DeepEqual on nil vs []T{}. Also test n=0 / empty input to catch divide-by-zero."
	if !strings.Contains(prompt, want) {
		t.Fatalf("w-equiv prompt missing nil/empty slice guidance %q:\n%s", want, prompt)
	}
}

func TestSpecAuditIntegratorLowThinkingUnderTightBudget(t *testing.T) {
	runCase := func(t *testing.T, wallBudget time.Duration, wantTL string) {
		t.Helper()
		repo := initTournamentGoRepo(t)
		var gotTL string
		withTW := true
		dual := false
		withSA := true
		orch, err := New(Config{
			RepoDir:             repo,
			Prompt:              "Implement A, B, C.",
			Strategy:            StrategyTournament,
			Workers:             2,
			ModelWorker:         "gemini-3-flash-preview",
			ThinkingLevel:       "MEDIUM",
			ThinkingLevelWorker: "LOW",
			WallBudget:          wallBudget,
			WithTestWriter:      &withTW,
			WithDualTestOracle:  &dual,
			WithSpecAuditor:     &withSA,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test":
					src := "package calc\nimport \"testing\"\nfunc TestA(t *testing.T) { if A() != 1 { t.Fatal(\"A\") } }\n"
					return WorkerResult{Summary: "tests", Tokens: 50}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(src), 0o644)
				case "b1", "b2":
					src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "ok", Tokens: 50}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "w-review":
					return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["Add doc comment"]}`, Tokens: 10}, nil
				case "integrator-audit":
					gotTL = task.ThinkingLevel
					src := "// calc implements A, B, C.\npackage calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "audited", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected success, got %+v", res)
		}
		if gotTL != wantTL {
			t.Fatalf("integrator-audit ThinkingLevel = %q, want %q (wallBudget=%v)", gotTL, wantTL, wallBudget)
		}
	}

	t.Run("switches to LOW when remaining wall budget < 180s", func(t *testing.T) {
		runCase(t, 90*time.Second, "LOW")
		runCase(t, 150*time.Second, "LOW")
	})
	t.Run("keeps MEDIUM when remaining wall budget >= 180s", func(t *testing.T) {
		runCase(t, 240*time.Second, "MEDIUM")
	})
}
