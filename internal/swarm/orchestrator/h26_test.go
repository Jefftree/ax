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
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestH26IntegratorAuditExtraTestFileStrippedAndCompiles(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/h26audit\n\ngo 1.22\n",
		"calc.go": `package h26audit

func SafeDiv(a, b int) (int, error) { return 0, nil }
`,
		"calc_test.go": `package h26audit

import "testing"

func TestStarterSafeDiv(t *testing.T) {
	got, err := SafeDiv(10, 2)
	if err != nil || got != 5 {
		t.Fatalf("SafeDiv(10, 2) = (%d, %v), want (5, nil)", got, err)
	}
}
`,
	})

	specTestSrc := `package h26audit

import "testing"

func specAssertNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSpec_BasicDiv(t *testing.T) {
	got, err := SafeDiv(12, 3)
	specAssertNoError(t, err)
	if got != 4 {
		t.Fatalf("got %d, want 4", got)
	}
}
`
	chaosTestSrc := `package h26audit

import (
	"sync"
	"testing"
)

func TestChaos_ConcurrentDiv(t *testing.T) {
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := SafeDiv(20, 4)
			if err != nil || got != 5 {
				t.Errorf("got (%d, %v)", got, err)
			}
		}()
	}
	wg.Wait()
}
`
	// integrator-audit creates swarm_contract_extra_test.go calling specAssertNoError
	// from swarm_contract_spec_test.go — reproducing the exact H23 h04 failure mode.
	extraTestSrc := `package h26audit

import "testing"

func TestExtra_DivByZero(t *testing.T) {
	if _, err := SafeDiv(1, 0); err == nil {
		t.Fatal("expected error for div by zero")
	}
	got, err := SafeDiv(8, 2)
	specAssertNoError(t, err)
	if got != 4 {
		t.Fatalf("got %d, want 4", got)
	}
}
`
	fixedCalcSrc := `package h26audit

import "errors"

var errDivZero = errors.New("division by zero")

func SafeDiv(a, b int) (int, error) {
	if b == 0 {
		return 0, errDivZero
	}
	return a / b, nil
}
`
	initialCalcSrc := `package h26audit

func SafeDiv(a, b int) (int, error) {
	return a / b, nil
}
`

	var (
		mu                sync.Mutex
		gotAuditMaxTurns  int
		gotAuditTL        string
		gotAuditPrompt    string
		integratorAuditOK bool
	)

	withTW := true
	dual := true
	withSA := true
	orch, err := New(Config{
		RepoDir:             repo,
		Prompt:              "Implement SafeDiv(a, b int) (int, error) returning an error when b == 0.",
		Strategy:            StrategyTournament,
		Workers:             2,
		ModelCoordinator:    "gemini-3-flash-preview",
		ModelWorker:         "gemini-3-flash-preview",
		ThinkingLevel:       "MEDIUM",
		ThinkingLevelWorker: "LOW",
		WallBudget:          150 * time.Second, // < 180s -> integrator-audit must switch to LOW
		WithTestWriter:      &withTW,
		WithDualTestOracle:  &dual,
		WithSpecAuditor:     &withSA,
		VerifyCmd:           []string{"go", "test", "-race", "-count=1", "./..."},
		Env:                 []string{"GOTOOLCHAIN=local"},
		Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "w-test-spec":
				return WorkerResult{Summary: "spec tests", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specTestSrc), 0o644)
			case "w-test-chaos":
				return WorkerResult{Summary: "chaos tests", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosTestSrc), 0o644)
			case "b1", "b2":
				return WorkerResult{Summary: "initial impl", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(initialCalcSrc), 0o644)
			case "w-review":
				return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["SafeDiv(a, 0) panics instead of returning an error"]}`, Tokens: 10}, nil
			case "integrator-audit":
				mu.Lock()
				gotAuditMaxTurns = task.MaxTurns
				gotAuditTL = task.ThinkingLevel
				gotAuditPrompt = task.Prompt
				integratorAuditOK = true
				mu.Unlock()
				if err := os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(fixedCalcSrc), 0o644); err != nil {
					return WorkerResult{}, err
				}
				if err := os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_extra_test.go"), []byte(extraTestSrc), 0o644); err != nil {
					return WorkerResult{}, err
				}
				return WorkerResult{Summary: "fix div by zero", Tokens: 30}, nil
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
		t.Fatalf("expected tournament run + final verify to succeed cleanly, got %+v", res)
	}

	mu.Lock()
	defer mu.Unlock()
	if !integratorAuditOK {
		t.Fatal("expected integrator-audit to run")
	}
	if DefaultAuditIntegratorMaxTurns != 22 {
		t.Fatalf("DefaultAuditIntegratorMaxTurns = %d, want 22", DefaultAuditIntegratorMaxTurns)
	}
	if gotAuditMaxTurns != DefaultAuditIntegratorMaxTurns {
		t.Fatalf("integrator-audit MaxTurns = %d, want %d", gotAuditMaxTurns, DefaultAuditIntegratorMaxTurns)
	}
	if gotAuditTL != "LOW" {
		t.Fatalf("integrator-audit ThinkingLevel = %q, want LOW (< 180s wall budget)", gotAuditTL)
	}
	if !strings.Contains(gotAuditPrompt, "without creating extra test files") {
		t.Fatalf("expected crisp no-extra-test-files instruction in integrator-audit prompt:\n%s", gotAuditPrompt)
	}

	// Verify ZERO newly-created *_test.go files remain on disk or in git index.
	for _, forbidden := range []string{
		contractSpecTestFilename,
		contractChaosTestFilename,
		"swarm_contract_extra_test.go",
	} {
		if _, err := os.Stat(filepath.Join(repo, forbidden)); !os.IsNotExist(err) {
			t.Fatalf("newly-created test file %s leaked into final repo", forbidden)
		}
	}
	lsOut, err := exec.Command("git", "-C", repo, "ls-files").Output()
	if err != nil {
		t.Fatalf("git ls-files: %v", err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(lsOut)), "\n") {
		if strings.HasSuffix(line, "_test.go") && line != "calc_test.go" {
			t.Fatalf("unexpected tracked test file in final repo: %s", line)
		}
	}

	// Verify starter test file and integrator-audit production fix are both preserved.
	if _, err := os.Stat(filepath.Join(repo, "calc_test.go")); err != nil {
		t.Fatalf("starter calc_test.go missing: %v", err)
	}
	calcBytes, err := os.ReadFile(filepath.Join(repo, "calc.go"))
	if err != nil || !strings.Contains(string(calcBytes), "errDivZero") {
		t.Fatalf("expected integrator-audit production fix preserved in calc.go, err=%v src=%s", err, string(calcBytes))
	}

	// Independently verify the final repo builds and passes go test -race ./... cleanly.
	cmd := exec.Command("go", "test", "-race", "-count=1", "./...")
	cmd.Dir = repo
	cmd.Env = append(os.Environ(), "GOTOOLCHAIN=local")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("final repo go test -race failed: %v\n%s", err, string(out))
	}
}

func TestH26DualTestWriterPromptsIncludeAdversarialGuidance(t *testing.T) {
	specPrompt := buildDualTestWriterPrompt(lensSpec, "Build a protocol server.", "", "", "", nil, nil, true)
	wantSpec := "Cover error-handling paths and invalid-input rejections for every protocol rule, boundary value, or query clause specified in PROMPT.md (e.g., max/zero sizes, invalid frame/state transitions, empty/grouped aggregations, exact spec error codes)."
	if !strings.Contains(specPrompt, wantSpec) {
		t.Fatalf("w-test-spec prompt missing H26 guidance:\n%s", specPrompt)
	}

	chaosPrompt := buildDualTestWriterPrompt(lensChaos, "Build a replicated store.", "", "", "", nil, nil, true)
	wantChaos := "Include durability/reopen tests with large overwrite sets (when persistence is in scope) and partition/stale-leader demotion tests (when consensus/replication is in scope), alongside concurrent -race stress."
	if !strings.Contains(chaosPrompt, wantChaos) {
		t.Fatalf("w-test-chaos prompt missing H26 guidance:\n%s", chaosPrompt)
	}
}

func TestH26ModelAuditorDefaultsToLowThinkingWhenUnset(t *testing.T) {
	for _, model := range []string{"gemini-4-carbon", "gemini-pro-latest"} {
		t.Run(model, func(t *testing.T) {
			repo := initTournamentGoRepo(t)
			var gotTL string
			withTW := true
			dual := false
			withSA := true
			orch, err := New(Config{
				RepoDir:            repo,
				Prompt:             "Implement A=1, B=2, C=3.",
				Strategy:           StrategyTournament,
				Workers:            2,
				ModelWorker:        "gemini-3-flash-preview",
				ModelAuditor:       model,
				WallBudget:         240 * time.Second,
				WithTestWriter:     &withTW,
				WithDualTestOracle: &dual,
				WithSpecAuditor:    &withSA,
				VerifyCmd:          []string{"go", "test", "./..."},
				Env:                []string{"GOTOOLCHAIN=local"},
				Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
					switch task.WorkerID {
					case "w-test":
						src := "package calc\nimport \"testing\"\nfunc TestA(t *testing.T) { if A() != 1 { t.Fatal(\"A\") } }\n"
						return WorkerResult{Summary: "tests", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(src), 0o644)
					case "b1", "b2":
						src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
						return WorkerResult{Summary: "ok", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
					case "w-review":
						gotTL = task.ThinkingLevel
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
			if !res.Success {
				t.Fatalf("expected success, got %+v", res)
			}
			if gotTL != "LOW" {
				t.Fatalf("ModelAuditor=%s got ThinkingLevel=%q, want LOW", model, gotTL)
			}
		})
	}
}
