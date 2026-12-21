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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestH33SpecFallbackTriggersOnChaosPanic(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/sqlpanic\n\ngo 1.22\n",
		"db.go":  "package sqlpanic\n\nfunc Query(k string) int { return 0 }\nfunc ChaosOp() { panic(\"stub\") }\n",
	})

	specSrc := `package sqlpanic

import "testing"

func TestSpec_A(t *testing.T) {
	if Query("a") != 1 {
		t.Fatal("want a=1")
	}
}

func TestSpec_B(t *testing.T) {
	if Query("b") != 2 {
		t.Fatal("want b=2")
	}
}

func TestSpec_C(t *testing.T) {
	if Query("c") != 3 {
		t.Fatal("want c=3")
	}
}
`
	chaosSrc := `package sqlpanic

import "testing"

func TestChaos_CrashFirst(t *testing.T) {
	ChaosOp()
}
`

	var (
		mu             sync.Mutex
		sawSpecRunFlag int
	)
	verifyRunner := func(ctx context.Context, dir string, env []string, argv []string) (string, error) {
		if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" && slices.Contains(argv, "-run") && slices.Contains(argv, "TestSpec") {
			mu.Lock()
			sawSpecRunFlag++
			mu.Unlock()
		}
		return runDirCmd(ctx, dir, env, 30*time.Second, argv[0], argv[1:]...)
	}

	b1Impl := `package sqlpanic

func Query(k string) int {
	switch k {
	case "a":
		return 1
	case "b":
		return 2
	case "c":
		return 3
	default:
		return 0
	}
}

func ChaosOp() { panic("nil pointer dereference in chaos") }
`
	b2Impl := `package sqlpanic

func Query(k string) int {
	if k == "a" {
		return 1
	}
	return 0
}

func ChaosOp() { panic("nil pointer dereference in chaos") }
`
	fixedImpl := `package sqlpanic

func Query(k string) int {
	switch k {
	case "a":
		return 1
	case "b":
		return 2
	case "c":
		return 3
	default:
		return 0
	}
}

func ChaosOp() {}
`

	var (
		synthPrompt string
	)
	withAudit := false
	liveOff := false
	orch, err := New(Config{
		RepoDir:              repo,
		Prompt:               "Implement Query and ChaosOp.",
		Strategy:             StrategyTournament,
		Workers:              2,
		Rounds:               2,
		ThinkingLevel:        "MEDIUM",
		ThinkingLevelWorker:  "LOW",
		WithLiveOracleStream: &liveOff,
		WithSpecAuditor:      &withAudit,
		VerifyCmd:            []string{"go", "test", "./..."},
		VerifyRunner:         verifyRunner,
		Env:                  []string{"GOTOOLCHAIN=local"},
		Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "w-test-spec":
				return WorkerResult{Summary: "spec"}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
			case "w-test-chaos":
				return WorkerResult{Summary: "chaos"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
			case "b1":
				return WorkerResult{Summary: "b1 passes all spec, panics chaos"}, os.WriteFile(filepath.Join(task.WorkDir, "db.go"), []byte(b1Impl), 0o644)
			case "b2":
				return WorkerResult{Summary: "b2 passes 1 spec, panics chaos"}, os.WriteFile(filepath.Join(task.WorkDir, "db.go"), []byte(b2Impl), 0o644)
			case "synth-r2":
				mu.Lock()
				synthPrompt = task.Prompt
				mu.Unlock()
				return WorkerResult{Summary: "fix chaos panic"}, os.WriteFile(filepath.Join(task.WorkDir, "db.go"), []byte(fixedImpl), 0o644)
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
		t.Fatalf("expected tournament success after chaos-panic spec fallback, got %+v", res)
	}
	mu.Lock()
	fallbackCalls := sawSpecRunFlag
	gotPrompt := synthPrompt
	mu.Unlock()
	if fallbackCalls < 2 {
		t.Fatalf("expected isolated TestSpec fallback to run on chaos panic for both builders, got %d calls", fallbackCalls)
	}
	if !strings.Contains(gotPrompt, "winner b1 (compiles=true, passed 3/4 tests)") {
		t.Fatalf("expected b1 ranked as Round-1 winner with 3/4 via TestSpec fallback, got synth prompt:\n%s", gotPrompt)
	}
	if !strings.Contains(gotPrompt, "Failing tests: TestChaos_CrashFirst") ||
		!strings.Contains(gotPrompt, "[spec fallback: passed 3/3 TestSpec tests after dual-oracle early exit/panic]") {
		t.Fatalf("expected TestChaos_CrashFirst + spec fallback banner in synth prompt:\n%s", gotPrompt)
	}
}

func TestH33AuditorDiffCapMediumThinkingAndNearPassGate(t *testing.T) {
	if maxAuditDiffBytes != 128*1024 {
		t.Fatalf("maxAuditDiffBytes = %d, want %d", maxAuditDiffBytes, 128*1024)
	}

	// Verify 70 KB diff is NOT truncated (was previously chopped at 40 KB).
	middleMarker := "UNIQUE_MIDDLE_H33_MVCC_SNAPSHOT_CHECK_MARKER"
	chunk := strings.Repeat("+func filler() int { return 42 }\n", 1100) // ~36 KB
	bigDiff := chunk + "+" + middleMarker + "\n" + chunk
	if len(bigDiff) <= 60*1024 || len(bigDiff) >= maxAuditDiffBytes {
		t.Fatalf("test diff size = %d, want between 60KB and 128KB", len(bigDiff))
	}
	auditPrompt := buildSpecAuditPrompt("Implement MVCC.", bigDiff, nil)
	if !strings.Contains(auditPrompt, middleMarker) {
		t.Fatalf("expected middle of 70KB diff to remain untruncated in audit prompt")
	}

	// Verify prompt hints use -timeout 20s, never -timeout 45s.
	for name, p := range map[string]string{
		"synth":    buildTournamentSynthPrompt("p", 2, tournamentCandidate{worker: "b1"}, nil, nil, "", nil),
		"escalate": buildTournamentEscalationPrompt("p", tournamentCandidate{worker: "b1"}, nil, nil, "", nil),
		"auditFix": buildAuditRepairPrompt("p", []string{"gap1"}, "", []string{contractSpecTestFilename}),
		"auditEsc": buildAuditEscalationPrompt("p", []string{"gap1"}, "err", "out", nil, "", []string{contractSpecTestFilename}),
	} {
		if strings.Contains(p, "-timeout 45s") {
			t.Errorf("%s prompt still contains -timeout 45s:\n%s", name, p)
		}
		if !strings.Contains(p, "-timeout 20s") {
			t.Errorf("%s prompt missing -timeout 20s:\n%s", name, p)
		}
	}

	// Verify near-pass (>=85%) triggers w-review at LOW thinking, whereas 5/7 (71%) skips it.
	runNearPass := func(t *testing.T, passingCount int) (sawReview bool, reviewTL string) {
		t.Helper()
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/nearpass\n\ngo 1.22\n",
			"val.go": "package nearpass\n\nfunc V() int { return 0 }\n",
		})
		specSrc := `package nearpass

import "testing"

func TestSpec_1(t *testing.T) { if V() < 1 { t.Fatal("1") } }
func TestSpec_2(t *testing.T) { if V() < 2 { t.Fatal("2") } }
func TestSpec_3(t *testing.T) { if V() < 3 { t.Fatal("3") } }
func TestSpec_4(t *testing.T) { if V() < 4 { t.Fatal("4") } }
func TestSpec_5(t *testing.T) { if V() < 5 { t.Fatal("5") } }
func TestSpec_6(t *testing.T) { if V() < 6 { t.Fatal("6") } }
`
		chaosSrc := `package nearpass

import "testing"

func TestChaos_7(t *testing.T) { if V() < 7 { t.Fatal("7") } }
`
		impl := "package nearpass\n\nfunc V() int { return " + string(rune('0'+passingCount)) + " }\n"
		var mu sync.Mutex
		withAudit := true
		liveOff := false
		orch, err := New(Config{
			RepoDir:              repo,
			Prompt:               "Implement V() returning 7.",
			Strategy:             StrategyTournament,
			Workers:              2,
			Rounds:               2,
			ModelWorker:          "gemini-3-flash-preview",
			ThinkingLevel:        "MEDIUM",
			ThinkingLevelWorker:  "LOW",
			WallBudget:           300 * time.Second,
			WithLiveOracleStream: &liveOff,
			WithSpecAuditor:      &withAudit,
			Env:                  []string{"GOTOOLCHAIN=local"},
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test-spec":
					return WorkerResult{Summary: "spec"}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
				case "w-test-chaos":
					return WorkerResult{Summary: "chaos"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
				case "b1", "b2", "synth-r2", "synth-r3":
					return WorkerResult{Summary: "partial"}, os.WriteFile(filepath.Join(task.WorkDir, "val.go"), []byte(impl), 0o644)
				case "w-review":
					mu.Lock()
					sawReview = true
					reviewTL = task.ThinkingLevel
					mu.Unlock()
					return WorkerResult{Summary: `{"verdict":"PASS","gaps":[]}`}, nil
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		_ = orch.Run(context.Background())
		mu.Lock()
		defer mu.Unlock()
		return sawReview, reviewTL
	}

	if saw, tl := runNearPass(t, 6); !saw || tl != "LOW" {
		t.Fatalf("6/7 (85.7%%) near-pass: sawReview=%v reviewTL=%q, want true / LOW", saw, tl)
	}
	// Smart full-tournament sets ThinkingLevel=MEDIUM with empty ThinkingLevelWorker;
	// auditorThinkingLevel must still clamp w-review to LOW so large diffs do not time out.
	smartOrch := &Orchestrator{cfg: Config{ThinkingLevel: "MEDIUM", ModelWorker: "gemini-3-flash-preview"}}
	if got := smartOrch.auditorThinkingLevel("gemini-3-flash-preview"); got != "LOW" {
		t.Fatalf("smart full-tournament auditorThinkingLevel = %q, want LOW", got)
	}
	if saw, _ := runNearPass(t, 5); saw {
		t.Fatalf("5/7 (71.4%%) below 85%% threshold should NOT trigger w-review")
	}
}

func TestH33SynthR2WallCapAndNoLowDowngradeOnDeadlock(t *testing.T) {
	// 1. Unit check on phaseBudget.tournamentSynthR2Timeout (non-escalation cap: min(55% rem, 150s), floor 60s).
	now := time.Now()
	pb := phaseBudget{enabled: true, total: 440 * time.Second, deadline: now.Add(320 * time.Second)}
	if got := pb.tournamentSynthR2Timeout(now); got != 150*time.Second {
		t.Fatalf("320s remaining -> tournamentSynthR2Timeout = %s, want 150s cap", got)
	}
	pb.deadline = now.Add(200 * time.Second)
	if got := pb.tournamentSynthR2Timeout(now); got != 110*time.Second {
		t.Fatalf("200s remaining -> tournamentSynthR2Timeout = %s, want 110s (55%%)", got)
	}
	pb.deadline = now.Add(90 * time.Second)
	if got := pb.tournamentSynthR2Timeout(now); got != 60*time.Second {
		t.Fatalf("90s remaining -> tournamentSynthR2Timeout = %s, want 60s floor", got)
	}
	pb.deadline = now.Add(40 * time.Second)
	if got := pb.tournamentSynthR2Timeout(now); got != 40*time.Second {
		t.Fatalf("40s remaining -> tournamentSynthR2Timeout = %s, want 40s clamped to rem", got)
	}

	// 2. End-to-end check: without escalation, synth-r2 gets a bounded deadline (<=150s)
	// AND stays MEDIUM (never downgraded to LOW) when best.matrix indicates a deadlock/timeout
	// even if failedTests has only 1 entry (timeout:dual_oracle).
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/dlcap\n\ngo 1.22\n",
		"mux.go": "package dlcap\n\nfunc Run() int { return 0 }\n",
	})
	specSrc := "package dlcap\nimport \"testing\"\nfunc TestSpec_Basic(t *testing.T) { if Run() != 1 { t.Fatal(\"bad\") } }\n"
	chaosSrc := "package dlcap\nimport \"testing\"\nfunc TestChaos_Deadlock(t *testing.T) { if Run() != 1 { t.Fatal(\"bad\") } }\n"

	verifyRunner := func(ctx context.Context, dir string, env []string, argv []string) (string, error) {
		if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
			data, _ := os.ReadFile(filepath.Join(dir, "mux.go"))
			if strings.Contains(string(data), "// fixed") {
				return "=== RUN   TestSpec_Basic\n--- PASS: TestSpec_Basic (0.00s)\n=== RUN   TestChaos_Deadlock\n--- PASS: TestChaos_Deadlock (0.00s)\nPASS\n", nil
			}
			if slices.Contains(argv, "-run") && slices.Contains(argv, "TestSpec") {
				return "=== RUN   TestSpec_Basic\n--- PASS: TestSpec_Basic (0.00s)\nPASS\n", nil
			}
			// Simulate combined dual-oracle timeout with distilled deadlock summary.
			return "=== DISTILLED DEADLOCK SUMMARY ===\npanic: test timed out after 20s\n=== END DISTILLED DEADLOCK SUMMARY ===\nFAIL\texample.com/dlcap\t20.001s\n", errors.New("exit status 2")
		}
		return runDirCmd(ctx, dir, env, 20*time.Second, argv[0], argv[1:]...)
	}

	var (
		mu        sync.Mutex
		r2TL      string
		r2HasDL   bool
		r2Rem     time.Duration
		specTWTL  string
		chaosTWTL string
	)
	withAudit := false
	liveOff := false
	orch, err := New(Config{
		RepoDir:              repo,
		Prompt:               "Implement Run() without deadlocks.",
		Strategy:             StrategyTournament,
		Workers:              2,
		Rounds:               2,
		ModelWorker:          "gemini-3-flash-preview",
		ThinkingLevel:        "MEDIUM",
		ThinkingLevelWorker:  "LOW",
		WallBudget:           440 * time.Second, // no EscalationModel set!
		WithLiveOracleStream: &liveOff,
		WithSpecAuditor:      &withAudit,
		VerifyCmd:            []string{"go", "test", "./..."},
		VerifyRunner:         verifyRunner,
		Env:                  []string{"GOTOOLCHAIN=local"},
		Backend: funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "w-test-spec":
				mu.Lock()
				specTWTL = task.ThinkingLevel
				mu.Unlock()
				return WorkerResult{Summary: "spec"}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
			case "w-test-chaos":
				mu.Lock()
				chaosTWTL = task.ThinkingLevel
				mu.Unlock()
				return WorkerResult{Summary: "chaos"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
			case "b1", "b2":
				return WorkerResult{Summary: "deadlocks"}, os.WriteFile(filepath.Join(task.WorkDir, "mux.go"), []byte("package dlcap\n// deadlocks\nfunc Run() int { return 1 }\n"), 0o644)
			case "synth-r2":
				mu.Lock()
				r2TL = task.ThinkingLevel
				if dl, ok := ctx.Deadline(); ok {
					r2HasDL = true
					r2Rem = time.Until(dl)
				}
				mu.Unlock()
				return WorkerResult{Summary: "fixed"}, os.WriteFile(filepath.Join(task.WorkDir, "mux.go"), []byte("package dlcap\n// fixed\nfunc Run() int { return 1 }\n"), 0o644)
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
		t.Fatalf("expected tournament success, got %+v", res)
	}
	mu.Lock()
	defer mu.Unlock()
	if specTWTL != "MEDIUM" || chaosTWTL != "LOW" {
		t.Fatalf("test-writer thinking levels = (spec=%q, chaos=%q), want (MEDIUM, LOW)", specTWTL, chaosTWTL)
	}
	if !r2HasDL || r2Rem < 50*time.Second || r2Rem > 151*time.Second {
		t.Fatalf("expected non-escalation synth-r2 capped to [60s, 150s], got hasDL=%v rem=%s", r2HasDL, r2Rem)
	}
	if r2TL != "MEDIUM" {
		t.Fatalf("synth-r2 ThinkingLevel = %q, want MEDIUM (must NEVER downgrade to LOW on deadlock/timeout)", r2TL)
	}
}
