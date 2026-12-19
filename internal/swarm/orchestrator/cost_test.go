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
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func almostEqual(a, b, tol float64) bool {
	return math.Abs(a-b) <= tol
}

func initTournamentGoRepo(t *testing.T) string {
	t.Helper()
	return initGoRepo(t, map[string]string{
		"go.mod": "module example.com/calc\n\ngo 1.22\n",
		"calc.go": `package calc

func A() int { return 0 }
func B() int { return 0 }
func C() int { return 0 }
`,
	})
}

func TestEstimateCostUSDModelFamilies(t *testing.T) {
	cases := []struct {
		name    string
		model   string
		prompt  int64
		cached  int64
		output  int64
		thought int64
		want    float64
	}{
		{
			name:    "gemini-3-flash-preview",
			model:   "gemini-3-flash-preview",
			prompt:  1_000_000, // 800k uncached + 200k cached
			cached:  200_000,
			output:  100_000,
			thought: 50_000,
			// 0.8*0.15 + 0.2*0.0375 + 0.15*0.60 = 0.12 + 0.0075 + 0.09 = 0.2175
			want: 0.2175,
		},
		{
			name:    "gemini-3.1-pro with harness prefix",
			model:   "agy/gemini-3.1-pro-low",
			prompt:  1_000_000, // 500k uncached + 500k cached
			cached:  500_000,
			output:  100_000,
			thought: 100_000,
			// 0.5*1.25 + 0.5*0.3125 + 0.2*10.00 = 0.625 + 0.15625 + 2.0 = 2.78125
			want: 2.78125,
		},
		{
			name:    "gemini-pro-latest",
			model:   "gemini-pro-latest",
			prompt:  1_000_000,
			cached:  0,
			output:  100_000,
			thought: 0,
			// 1.25 + 1.00 = 2.25
			want: 2.25,
		},
		{
			name:    "gemini-4-carbon",
			model:   "gemini-4-carbon",
			prompt:  400_000,
			cached:  100_000,
			output:  50_000,
			thought: 50_000,
			// 0.3*1.25 + 0.1*0.3125 + 0.1*10.00 = 0.375 + 0.03125 + 1.0 = 1.40625
			want: 1.40625,
		},
		{
			name:    "gemini-4-neon",
			model:   "gemini-4-neon",
			prompt:  200_000,
			cached:  0,
			output:  10_000,
			thought: 0,
			// 0.2*1.25 + 0.01*10.00 = 0.25 + 0.10 = 0.35
			want: 0.35,
		},
		{
			name:    "claude",
			model:   "claude-sonnet-4-5",
			prompt:  1_000_000,
			cached:  500_000,
			output:  100_000,
			thought: 0,
			// 0.5*3.00 + 0.5*0.30 + 0.1*15.00 = 1.50 + 0.15 + 1.50 = 3.15
			want: 3.15,
		},
		{
			name:    "codex",
			model:   "gpt-5-codex",
			prompt:  1_000_000,
			cached:  200_000,
			output:  250_000,
			thought: 0,
			// 0.8*2.00 + 0.2*0.50 + 0.25*8.00 = 1.60 + 0.10 + 2.00 = 3.70
			want: 3.70,
		},
		{
			name:    "unknown conservative fallback",
			model:   "mystery-custom-llm-v9",
			prompt:  1_000_000,
			cached:  0,
			output:  100_000,
			thought: 0,
			// Fallback = $1.25 / $0.3125 / $10.00 -> 2.25
			want: 2.25,
		},
		{
			name:    "cached exceeds prompt clamped safely",
			model:   "gemini-3-flash-preview",
			prompt:  100_000,
			cached:  200_000,
			output:  0,
			thought: 0,
			// uncached=0, cached=200k -> 0.2*0.0375 = 0.0075
			want: 0.0075,
		},
		{
			name:    "negative inputs clamped to zero",
			model:   "gemini-3-flash-preview",
			prompt:  -50,
			cached:  -10,
			output:  -5,
			thought: -1,
			want:    0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := EstimateCostUSD(tc.model, tc.prompt, tc.cached, tc.output, tc.thought)
			if !almostEqual(got, tc.want, 1e-9) {
				t.Fatalf("EstimateCostUSD(%q, %d, %d, %d, %d) = %.8f, want %.8f",
					tc.model, tc.prompt, tc.cached, tc.output, tc.thought, got, tc.want)
			}
		})
	}

	// Verify aggregate-only WorkerResult fallback uses 80/20 split cleanly.
	aggCost := EstimateWorkerResultCostUSD("gemini-3-flash-preview", WorkerResult{Tokens: 1_000_000})
	// 800k * 0.15 + 200k * 0.60 = 0.12 + 0.12 = 0.24
	if !almostEqual(aggCost, 0.24, 1e-9) {
		t.Fatalf("aggregate fallback cost = %.8f, want 0.24", aggCost)
	}
	if got := CostModelHint("", "claude"); got != "claude" {
		t.Fatalf("CostModelHint(\"\", \"claude\") = %q, want claude", got)
	}
}

func TestBudgetTrackerCostUSDConcurrentAndExceeded(t *testing.T) {
	bt := NewBudgetTrackerWithCost(0, 0, 0.50)

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id := "b1"
			if idx%2 == 1 {
				id = "b2"
			}
			// Each call on gemini-3-flash-preview: 1M uncached input = $0.15
			bt.AddWorkerResult(id, "gemini-3-flash-preview", WorkerResult{
				Tokens:       1_000_000,
				PromptTokens: 1_000_000,
			})
		}(i)
	}
	wg.Wait()

	// 4 * $0.15 = $0.60 >= $0.50 cap
	if !almostEqual(bt.EstimatedCostUSD(), 0.60, 1e-9) {
		t.Fatalf("EstimatedCostUSD = %.6f, want 0.60", bt.EstimatedCostUSD())
	}
	costs := bt.WorkerCosts()
	if !almostEqual(costs["b1"], 0.30, 1e-9) || !almostEqual(costs["b2"], 0.30, 1e-9) {
		t.Fatalf("unexpected per-worker costs: %+v", costs)
	}
	exceeded, reason := bt.Exceeded()
	if !exceeded || !strings.Contains(reason, "USD budget exceeded") {
		t.Fatalf("Exceeded() = (%v, %q), want USD budget exceeded", exceeded, reason)
	}
	snap := bt.Snapshot()
	if !almostEqual(snap.EstimatedCostUSD, 0.60, 1e-9) || !almostEqual(snap.MaxCostUSD, 0.50, 1e-9) {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
}

func TestTournamentBudgetUSDBlocksOptionalPhases(t *testing.T) {
	t.Run("skips w-review when Round-1 spend exceeds budget-usd", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		var reviewCalls atomic.Int32

		withTW := true
		dual := false
		withSA := true
		orch, err := New(Config{
			RepoDir:            repo,
			Prompt:             "Implement A, B, C.",
			Strategy:           StrategyTournament,
			Workers:            2,
			ModelWorker:        "gemini-3-flash-preview",
			ModelCoordinator:   "gemini-3-flash-preview",
			MaxCostUSD:         0.10, // Builders will spend $0.30 total (> $0.10)
			WallBudget:         300 * time.Second,
			WithTestWriter:     &withTW,
			WithDualTestOracle: &dual,
			WithSpecAuditor:    &withSA,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test":
					testSrc := `package calc

import "testing"

func TestA(t *testing.T) { if A() != 1 { t.Fatal("A") } }
func TestB(t *testing.T) { if B() != 2 { t.Fatal("B") } }
`
					return WorkerResult{Summary: "tests", Tokens: 100_000, PromptTokens: 100_000},
						os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(testSrc), 0o644)
				case "b1", "b2":
					src := `package calc

func A() int { return 1 }
func B() int { return 2 }
func C() int { return 3 }
`
					// 1M uncached input on Flash = $0.15 per builder.
					return WorkerResult{Summary: "all pass", Tokens: 1_000_000, PromptTokens: 1_000_000},
						os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "w-review":
					reviewCalls.Add(1)
					return WorkerResult{Summary: `{"verdict":"PASS","gaps":[]}`}, nil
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
			t.Fatalf("expected passing tournament preserved after USD cap, got %+v", res)
		}
		if reviewCalls.Load() != 0 {
			t.Fatalf("expected w-review skipped when USD budget exceeded, got %d calls", reviewCalls.Load())
		}
		if res.EstimatedCostUSD < 0.30 {
			t.Fatalf("EstimatedCostUSD = %.4f, want >= 0.30", res.EstimatedCostUSD)
		}
	})

	t.Run("skips synth-r3 and synth-escalate when synth-r2 hits budget-usd", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		var (
			r3Calls       atomic.Int32
			escalateCalls atomic.Int32
		)

		withTW := true
		dual := false
		withSA := false
		orch, err := New(Config{
			RepoDir:            repo,
			Prompt:             "Implement A, B, C.",
			Strategy:           StrategyTournament,
			Workers:            2,
			ModelWorker:        "gemini-3-flash-preview",
			ModelIntegrator:    "gemini-4-carbon",
			EscalationModel:    "gemini-pro-latest",
			MaxCostUSD:         0.20, // Builders cheap (~$0.03), synth-r2 on carbon burns $1.25 (> $0.20)
			WallBudget:         300 * time.Second,
			WithTestWriter:     &withTW,
			WithDualTestOracle: &dual,
			WithSpecAuditor:    &withSA,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test":
					testSrc := `package calc

import "testing"

func TestA(t *testing.T) { if A() != 1 { t.Fatal("A") } }
func TestB(t *testing.T) { if B() != 2 { t.Fatal("B") } }
`
					return WorkerResult{Summary: "tests", Tokens: 50_000, PromptTokens: 50_000},
						os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(testSrc), 0o644)
				case "b1", "b2":
					// Only passes TestA (1/2) so synth-r2 runs.
					src := `package calc

func A() int { return 1 }
func B() int { return 0 }
func C() int { return 0 }
`
					return WorkerResult{Summary: "partial", Tokens: 50_000, PromptTokens: 50_000},
						os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "synth-r2":
					// Burns 1M uncached prompt tokens on gemini-4-carbon ($1.25) and still fails TestB.
					src := `package calc

func A() int { return 1 }
func B() int { return 99 }
func C() int { return 0 }
`
					return WorkerResult{Summary: "still failing", Tokens: 1_000_000, PromptTokens: 1_000_000},
						os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "synth-r3":
					r3Calls.Add(1)
					return WorkerResult{}, nil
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
		if r3Calls.Load() != 0 {
			t.Fatalf("expected synth-r3 skipped after budget-usd hit, got %d calls", r3Calls.Load())
		}
		if escalateCalls.Load() != 0 || res.Escalated {
			t.Fatalf("expected synth-escalate skipped after budget-usd hit, got calls=%d escalated=%v", escalateCalls.Load(), res.Escalated)
		}
		if res.EstimatedCostUSD < 1.25 {
			t.Fatalf("EstimatedCostUSD = %.4f, want >= 1.25", res.EstimatedCostUSD)
		}
	})
}
