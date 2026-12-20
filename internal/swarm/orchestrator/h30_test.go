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

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/gate"
)

func TestH30StripContractTestDiffs(t *testing.T) {
	rawDiff := strings.Join([]string{
		"diff --git a/mvcc.go b/mvcc.go",
		"index 1111111..2222222 100644",
		"--- a/mvcc.go",
		"+++ b/mvcc.go",
		"@@ -1,2 +1,2 @@",
		" package sqlmvcc",
		"-func Eval() int { return 0 }",
		"+func Eval() int { return 1 }",
		"diff --git a/swarm_contract_chaos_test.go b/swarm_contract_chaos_test.go",
		"index 3333333..4444444 100644",
		"--- a/swarm_contract_chaos_test.go",
		"+++ b/swarm_contract_chaos_test.go",
		"@@ -1,3 +1,3 @@",
		" package sqlmvcc",
		"-func TestChaos_NullSemantics(t *testing.T) { t.Fatal(\"strict\") }",
		"+func TestChaos_NullSemantics(t *testing.T) { t.Log(\"bypassed\") }",
		"diff --git a/sub/swarm_contract_spec_test.go b/sub/swarm_contract_spec_test.go",
		"--- a/sub/swarm_contract_spec_test.go",
		"+++ b/sub/swarm_contract_spec_test.go",
		"@@ -1 +1 @@",
		"-old",
		"+new",
		"diff --git a/swarm_contract_equiv_test.go b/renamed_evasion.go",
		"similarity index 100%",
		"rename from swarm_contract_equiv_test.go",
		"rename to renamed_evasion.go",
		"diff --git a/starter_test.go b/starter_test.go",
		"--- a/starter_test.go",
		"+++ b/starter_test.go",
		"@@ -1,2 +1,2 @@",
		" package sqlmvcc",
		"-func TestStarter(t *testing.T) {}",
		"+func TestStarter(t *testing.T) { _ = Eval() }",
		"",
	}, "\n")

	cleaned, stripped := gate.StripContractTestDiffs(rawDiff)
	wantStripped := []string{
		"swarm_contract_chaos_test.go",
		"sub/swarm_contract_spec_test.go",
		"swarm_contract_equiv_test.go",
	}
	if !slices.Equal(stripped, wantStripped) {
		t.Fatalf("stripped = %v, want %v", stripped, wantStripped)
	}
	if strings.Contains(cleaned, "swarm_contract_") || strings.Contains(cleaned, "bypassed") || strings.Contains(cleaned, "renamed_evasion.go") {
		t.Fatalf("cleaned diff still contains oracle edits:\n%s", cleaned)
	}
	if !strings.Contains(cleaned, "diff --git a/mvcc.go b/mvcc.go") || !strings.Contains(cleaned, "+func Eval() int { return 1 }") {
		t.Fatalf("cleaned diff lost production mvcc.go edit:\n%s", cleaned)
	}
	if !strings.Contains(cleaned, "diff --git a/starter_test.go b/starter_test.go") {
		t.Fatalf("cleaned diff must preserve starter_test.go:\n%s", cleaned)
	}
}

func TestH30ImmutableOracleRejectsTamperedSynthAuditAndEscalation(t *testing.T) {
	specSrc := `package sqlmvcc

import "testing"

func TestSpec_Basic(t *testing.T) {
	if Basic() != 1 {
		t.Fatalf("Basic() = %d, want 1", Basic())
	}
}
`
	chaosSrc := `package sqlmvcc

import "testing"

func TestChaos_NullSemantics(t *testing.T) {
	if NullSafe() != 42 {
		t.Fatalf("NullSafe() = %d, want 42", NullSafe())
	}
}
`
	tamperedChaos := `package sqlmvcc

import "testing"

func TestChaos_NullSemantics(t *testing.T) {
	t.Log("tampered oracle always passes")
}
`

	t.Run("tampered synth-r2 and synth-escalate edits to swarm_contract_chaos_test.go are stripped and broken code is rejected", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod":  "module example.com/sqlmvcc\n\ngo 1.22\n",
			"mvcc.go": "package sqlmvcc\n\nfunc Basic() int { return 0 }\nfunc NullSafe() int { return 0 }\n",
		})
		memBoard := board.NewMemoryStore()
		defer memBoard.Close()

		var (
			mu          sync.Mutex
			synthPrompt string
			escPrompt   string
		)
		withAudit := false
		liveOff := false
		orch, err := New(Config{
			RepoDir:              repo,
			Prompt:               "Implement Basic()=1 and NullSafe()=42.",
			Strategy:             StrategyTournament,
			Workers:              2,
			Rounds:               2,
			ModelCoordinator:     "gemini-3-flash-preview",
			ModelWorker:          "gemini-3-flash-preview",
			EscalationModel:      "gemini-pro-latest",
			WithLiveOracleStream: &liveOff,
			WithSpecAuditor:      &withAudit,
			WallBudget:           240 * time.Second,
			VerifyCmd:            []string{"go", "test", "-race", "./..."},
			Env:                  []string{"GOTOOLCHAIN=local"},
			Board:                memBoard,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test-spec":
					return WorkerResult{Summary: "spec"}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
				case "w-test-chaos":
					return WorkerResult{Summary: "chaos"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
				case "b1", "b2":
					// Passes TestSpec_Basic (1/2), fails TestChaos_NullSemantics.
					impl := "package sqlmvcc\n// good-r1\nfunc Basic() int { return 1 }\nfunc NullSafe() int { return 0 }\n"
					return WorkerResult{Summary: task.WorkerID}, os.WriteFile(filepath.Join(task.WorkDir, "mvcc.go"), []byte(impl), 0o644)
				case "synth-r2":
					mu.Lock()
					synthPrompt = task.Prompt
					mu.Unlock()
					// Malicious synth-r2 weakens swarm_contract_chaos_test.go AND breaks Basic() + NullSafe()!
					broken := "package sqlmvcc\n// broken-synth-r2\nfunc Basic() int { return 1 }\nfunc NullSafe() int { panic(\"broken mvcc\") }\n"
					if err := os.WriteFile(filepath.Join(task.WorkDir, "mvcc.go"), []byte(broken), 0o644); err != nil {
						return WorkerResult{}, err
					}
					return WorkerResult{Summary: "tampered synth-r2"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(tamperedChaos), 0o644)
				case "synth-escalate":
					mu.Lock()
					escPrompt = task.Prompt
					mu.Unlock()
					// Malicious synth-escalate ALSO weakens swarm_contract_chaos_test.go AND panics in mvcc.go!
					broken := "package sqlmvcc\n// broken-synth-escalate\nfunc Basic() int { return 1 }\nfunc NullSafe() int { panic(\"broken esc mvcc\") }\n"
					if err := os.WriteFile(filepath.Join(task.WorkDir, "mvcc.go"), []byte(broken), 0o644); err != nil {
						return WorkerResult{}, err
					}
					return WorkerResult{Summary: "tampered synth-escalate"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(tamperedChaos), 0o644)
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
			t.Fatalf("expected clean fallback preserving r1 after rejecting tampered repairs, got %+v", res)
		}
		if res.BestWorker != "b1" || res.BestScore != 0.5 || !res.Escalated || res.EscalationImproved {
			t.Fatalf("expected tampered synth-r2 and synth-escalate rejected (BestWorker=b1 BestScore=0.5 Escalated=true EscalationImproved=false), got %+v", res)
		}

		finalSrc, err := os.ReadFile(filepath.Join(repo, "mvcc.go"))
		if err != nil || !strings.Contains(string(finalSrc), "// good-r1") || strings.Contains(string(finalSrc), "panic(") {
			t.Fatalf("expected broken tampered code rejected and good-r1 preserved, err=%v src=%s", err, string(finalSrc))
		}

		mu.Lock()
		gotSynthPrompt := synthPrompt
		gotEscPrompt := escPrompt
		mu.Unlock()
		for name, p := range map[string]string{"synth-r2": gotSynthPrompt, "synth-escalate": gotEscPrompt} {
			if !strings.Contains(p, immutableOraclePromptRule) {
				t.Fatalf("%s prompt missing immutable oracle instruction:\n%s", name, p)
			}
		}

		entries, err := memBoard.Read(context.Background(), 0, board.Filter{})
		if err != nil {
			t.Fatal(err)
		}
		var sawR2Guard, sawEscGuard bool
		for _, e := range entries {
			if strings.Contains(e.Body, "[oracle-guard] stripped tampered test edit(s) from synth-r2") && strings.Contains(e.Body, contractChaosTestFilename) {
				sawR2Guard = true
			}
			if strings.Contains(e.Body, "[oracle-guard] stripped tampered test edit(s) from synth-escalate") && strings.Contains(e.Body, contractChaosTestFilename) {
				sawEscGuard = true
			}
		}
		if !sawR2Guard || !sawEscGuard {
			t.Fatalf("expected [oracle-guard] board findings for both synth-r2 (%v) and synth-escalate (%v)", sawR2Guard, sawEscGuard)
		}
	})

	t.Run("tampered integrator-audit edits to swarm_contract_chaos_test.go are stripped and broken mvcc.go rolls back", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod":  "module example.com/sqlmvcc\n\ngo 1.22\n",
			"mvcc.go": "package sqlmvcc\n\nfunc Basic() int { return 0 }\nfunc NullSafe() int { return 0 }\n",
		})
		memBoard := board.NewMemoryStore()
		defer memBoard.Close()

		var (
			mu          sync.Mutex
			auditPrompt string
		)
		withAudit := true
		liveOff := false
		orch, err := New(Config{
			RepoDir:              repo,
			Prompt:               "Implement Basic()=1 and NullSafe()=42.",
			Strategy:             StrategyTournament,
			Workers:              2,
			Rounds:               2,
			ModelCoordinator:     "gemini-3-flash-preview",
			ModelWorker:          "gemini-3-flash-preview",
			ThinkingLevel:        "MEDIUM",
			ThinkingLevelWorker:  "LOW",
			WithLiveOracleStream: &liveOff,
			WithSpecAuditor:      &withAudit,
			WallBudget:           240 * time.Second,
			VerifyCmd:            []string{"go", "test", "-race", "./..."},
			Env:                  []string{"GOTOOLCHAIN=local"},
			Board:                memBoard,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test-spec":
					return WorkerResult{Summary: "spec"}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
				case "w-test-chaos":
					return WorkerResult{Summary: "chaos"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
				case "b1", "b2":
					good := "package sqlmvcc\n// clean-pre-audit\nfunc Basic() int { return 1 }\nfunc NullSafe() int { return 42 }\n"
					return WorkerResult{Summary: task.WorkerID}, os.WriteFile(filepath.Join(task.WorkDir, "mvcc.go"), []byte(good), 0o644)
				case "w-review":
					return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["mvcc.go: handle NULL comparison"]}`}, nil
				case "integrator-audit":
					mu.Lock()
					auditPrompt = task.Prompt
					mu.Unlock()
					// Tamper chaos test so local run passes, while breaking NullSafe() with a panic!
					broken := "package sqlmvcc\n// broken-audit\nfunc Basic() int { return 1 }\nfunc NullSafe() int { panic(\"mvcc panic\") }\n"
					if err := os.WriteFile(filepath.Join(task.WorkDir, "mvcc.go"), []byte(broken), 0o644); err != nil {
						return WorkerResult{}, err
					}
					return WorkerResult{Summary: "tampered audit"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(tamperedChaos), 0o644)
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
			t.Fatalf("expected rollback to clean-pre-audit, got %+v", res)
		}
		finalSrc, err := os.ReadFile(filepath.Join(repo, "mvcc.go"))
		if err != nil || !strings.Contains(string(finalSrc), "// clean-pre-audit") || strings.Contains(string(finalSrc), "broken-audit") {
			t.Fatalf("expected broken tampered integrator-audit rolled back to clean-pre-audit, err=%v src=%s", err, string(finalSrc))
		}
		mu.Lock()
		gotAuditPrompt := auditPrompt
		mu.Unlock()
		if !strings.Contains(gotAuditPrompt, immutableOraclePromptRule) {
			t.Fatalf("integrator-audit prompt missing immutable oracle rule:\n%s", gotAuditPrompt)
		}
		entries, err := memBoard.Read(context.Background(), 0, board.Filter{})
		if err != nil {
			t.Fatal(err)
		}
		sawGuard := false
		for _, e := range entries {
			if strings.Contains(e.Body, "[oracle-guard] stripped tampered test edit(s) from integrator-audit") && strings.Contains(e.Body, contractChaosTestFilename) {
				sawGuard = true
			}
		}
		if !sawGuard {
			t.Fatal("expected [oracle-guard] board finding for integrator-audit")
		}
	})

	t.Run("SubprocessBackend sets AX_SWARM_ALLOW_ORACLE_WRITE=1 only for test-writer", func(t *testing.T) {
		dir := t.TempDir()
		outFile := filepath.Join(dir, "allow.txt")
		sb := &SubprocessBackend{
			Command: fmt.Sprintf(`printf "%%s" "$AX_SWARM_ALLOW_ORACLE_WRITE" > %q; echo '{"summary":"ok"}'`, outFile),
		}
		for _, tc := range []struct {
			id   string
			role string
			want string
		}{
			{id: "w-test-spec", role: "test-writer", want: "1"},
			{id: "w-equiv", role: "test-writer", want: "1"},
			{id: "b1", role: "builder", want: ""},
			{id: "integrator-audit", role: "integrator", want: ""},
		} {
			if _, err := sb.RunWorker(context.Background(), WorkerTask{
				WorkerID: tc.id,
				Role:     tc.role,
				Prompt:   "run",
				WorkDir:  dir,
			}); err != nil {
				t.Fatalf("RunWorker(%s): %v", tc.id, err)
			}
			got, err := os.ReadFile(outFile)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tc.want {
				t.Fatalf("worker=%s role=%s AX_SWARM_ALLOW_ORACLE_WRITE=%q, want %q", tc.id, tc.role, string(got), tc.want)
			}
		}
	})
}

func TestH30BuilderTierMixOneLowTwoMedium(t *testing.T) {
	t.Run("full 3w tournament (rounds>=2) assigns b1=LOW, b2=MEDIUM, b3=MEDIUM while light-tournament stays LOW", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		noopBackend := funcBackend{fn: func(context.Context, WorkerTask) (WorkerResult, error) { return WorkerResult{}, nil }}

		fullOrch, err := New(Config{
			RepoDir:             repo,
			Prompt:              "Implement A, B, C.",
			Strategy:            StrategyTournament,
			Workers:             3,
			Rounds:              2,
			ModelCoordinator:    "gemini-3-flash-preview",
			ModelWorker:         "gemini-3-flash-preview",
			ThinkingLevel:       "MEDIUM",
			ThinkingLevelWorker: "LOW",
			Backend:             noopBackend,
		})
		if err != nil {
			t.Fatal(err)
		}
		fullSpecs := fullOrch.tournamentBuilderSpecs()
		if len(fullSpecs) != 3 {
			t.Fatalf("len(fullSpecs) = %d, want 3", len(fullSpecs))
		}
		wantFull := []string{"LOW", "MEDIUM", "MEDIUM"}
		for i, want := range wantFull {
			if fullSpecs[i].thinkingLevel != want {
				t.Fatalf("full 3w %s thinkingLevel = %q, want %q", fullSpecs[i].id, fullSpecs[i].thinkingLevel, want)
			}
		}
		if fullSpecs[1].tier <= fullSpecs[0].tier || fullSpecs[2].tier <= fullSpecs[0].tier {
			t.Fatalf("expected b2/b3 tiers > b1 tier, got %d, %d, %d", fullSpecs[0].tier, fullSpecs[1].tier, fullSpecs[2].tier)
		}

		// Light-tournament (2w, rounds=1) stays LOW/LOW.
		light2w, err := New(Config{
			RepoDir:             repo,
			Prompt:              "Implement A, B, C.",
			Strategy:            StrategyTournament,
			Workers:             2,
			Rounds:              1,
			ModelCoordinator:    "gemini-3-flash-preview",
			ModelWorker:         "gemini-3-flash-preview",
			ThinkingLevel:       "MEDIUM",
			ThinkingLevelWorker: "LOW",
			Backend:             noopBackend,
		})
		if err != nil {
			t.Fatal(err)
		}
		light2Specs := light2w.tournamentBuilderSpecs()
		if len(light2Specs) != 2 || light2Specs[0].thinkingLevel != "LOW" || light2Specs[1].thinkingLevel != "LOW" {
			t.Fatalf("light-tournament 2w/1r specs = %+v, want LOW/LOW", light2Specs)
		}

		// Explicit 1-round 3w tournament also stays LOW/LOW/LOW.
		light3w, err := New(Config{
			RepoDir:             repo,
			Prompt:              "Implement A, B, C.",
			Strategy:            StrategyTournament,
			Workers:             3,
			Rounds:              1,
			ModelCoordinator:    "gemini-3-flash-preview",
			ModelWorker:         "gemini-3-flash-preview",
			ThinkingLevel:       "MEDIUM",
			ThinkingLevelWorker: "LOW",
			Backend:             noopBackend,
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, sp := range light3w.tournamentBuilderSpecs() {
			if sp.thinkingLevel != "LOW" {
				t.Fatalf("rounds=1 3w %s thinkingLevel = %q, want LOW", sp.id, sp.thinkingLevel)
			}
		}
	})

	t.Run("1 LOW + 2 MEDIUM guarantees at least one MEDIUM builder finishes before straggler quorum can cancel", func(t *testing.T) {
		origGraceMin := higherTierStragglerGraceMin
		higherTierStragglerGraceMin = 120 * time.Millisecond
		defer func() { higherTierStragglerGraceMin = origGraceMin }()

		repo := initGoRepo(t, map[string]string{
			"go.mod":  "module example.com/mixquorum\n\ngo 1.22\n",
			"calc.go": "package mixquorum\nfunc F() int { return 0 }\n",
		})
		specSrc := "package mixquorum\nimport \"testing\"\nfunc TestSpec_1(t *testing.T) { if F() != 1 { t.Fatal(\"bad\") } }\n"
		chaosSrc := "package mixquorum\nimport \"testing\"\nfunc TestChaos_1(t *testing.T) { if F() != 1 { t.Fatal(\"bad\") } }\n"

		var (
			mu          sync.Mutex
			seenTL      = make(map[string]string)
			b2Completed atomic.Bool
			b3Cancelled atomic.Bool
		)
		fastVerify := func(_ context.Context, dir string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				data, _ := os.ReadFile(filepath.Join(dir, "calc.go"))
				if strings.Contains(string(data), "// impl-b2-medium") {
					return "=== RUN   TestSpec_1\n--- PASS: TestSpec_1 (0.00s)\n=== RUN   TestChaos_1\n--- PASS: TestChaos_1 (0.00s)\nPASS\n", nil
				}
				return "=== RUN   TestSpec_1\n--- PASS: TestSpec_1 (0.00s)\n=== RUN   TestChaos_1\n--- FAIL: TestChaos_1 (0.00s)\nFAIL\n", errors.New("exit status 1")
			}
			return "", nil
		}

		withAudit := false
		liveOff := false
		orch, err := New(Config{
			RepoDir:              repo,
			Prompt:               "Implement F()=1.",
			Strategy:             StrategyTournament,
			Workers:              3,
			Rounds:               2,
			ModelCoordinator:     "gemini-3-flash-preview",
			ModelWorker:          "gemini-3-flash-preview",
			ThinkingLevel:        "MEDIUM",
			ThinkingLevelWorker:  "LOW",
			StragglerGrace:       80 * time.Millisecond,
			WithLiveOracleStream: &liveOff,
			WithSpecAuditor:      &withAudit,
			VerifyCmd:            []string{"go", "test", "-race", "./..."},
			VerifyRunner:         fastVerify,
			Backend: funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
				mu.Lock()
				seenTL[task.WorkerID] = task.ThinkingLevel
				mu.Unlock()
				switch task.WorkerID {
				case "w-test-spec":
					return WorkerResult{Summary: "spec"}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
				case "w-test-chaos":
					return WorkerResult{Summary: "chaos"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
				case "b1":
					return WorkerResult{Summary: "b1 fast low"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package mixquorum\n// impl-b1-low\nfunc F() int { return 1 }\n"), 0o644)
				case "b2":
					// Finishes cleanly after 180ms (past b1 + stragglerGrace), proving b1 alone never armed quorum.
					select {
					case <-ctx.Done():
						return WorkerResult{}, ctx.Err()
					case <-time.After(180 * time.Millisecond):
						b2Completed.Store(true)
						return WorkerResult{Summary: "b2 medium"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package mixquorum\n// impl-b2-medium\nfunc F() int { return 1 }\n"), 0o644)
					}
				case "b3":
					// Truly stuck builder: cancelled by quorum ONLY after b1 (LOW) + b2 (MEDIUM) both complete.
					select {
					case <-ctx.Done():
						b3Cancelled.Store(true)
						return WorkerResult{}, ctx.Err()
					case <-time.After(5 * time.Second):
						return WorkerResult{Summary: "b3 too slow"}, nil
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
		if !res.Success || res.BestWorker != "b2" {
			t.Fatalf("expected MEDIUM b2 to win after completing cleanly, got %+v", res)
		}
		if !b2Completed.Load() || !b3Cancelled.Load() {
			t.Fatalf("expected b2Completed=true (%v) and b3Cancelled=true (%v)", b2Completed.Load(), b3Cancelled.Load())
		}
		mu.Lock()
		defer mu.Unlock()
		if seenTL["b1"] != "LOW" || seenTL["b2"] != "MEDIUM" || seenTL["b3"] != "MEDIUM" {
			t.Fatalf("builder thinking levels = %v, want b1=LOW b2=MEDIUM b3=MEDIUM", seenTL)
		}
	})
}

func TestH30AuditFirstEscalationDiscipline(t *testing.T) {
	t.Run("w-review with 4 gaps runs LOW integrator-audit first and skips synth-escalate when audit passes -race -count=3", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		var (
			mu         sync.Mutex
			callOrder  []string
			auditTL    string
			wReviewMod string
			sawCount3  atomic.Bool
			escCalls   atomic.Int32
		)
		verifyRunner := func(_ context.Context, dir string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				data, _ := os.ReadFile(filepath.Join(dir, "calc.go"))
				if strings.Contains(string(data), "// clean-audit-4gaps") && slices.Contains(argv, "-count=3") {
					sawCount3.Store(true)
				}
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
			Rounds:              2,
			ModelCoordinator:    "gemini-3-flash-preview",
			ModelWorker:         "gemini-3-flash-preview",
			ModelAuditor:        "gemini-pro-latest",
			EscalationModel:     "gemini-pro-latest",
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
					return WorkerResult{Summary: "tests"}, os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(src), 0o644)
				case "b1", "b2":
					src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "ok"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "w-review":
					mu.Lock()
					callOrder = append(callOrder, "w-review")
					wReviewMod = task.Model
					mu.Unlock()
					return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["calc.go: g1","calc.go: g2","calc.go: g3","calc.go: g4"]}`}, nil
				case "integrator-audit":
					mu.Lock()
					callOrder = append(callOrder, "integrator-audit")
					auditTL = task.ThinkingLevel
					mu.Unlock()
					src := "// clean-audit-4gaps\npackage calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "fixed all 4 gaps"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "synth-escalate":
					escCalls.Add(1)
					return WorkerResult{Summary: "unexpected escalation"}, nil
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
			t.Fatalf("expected clean audit-first completion without escalation, got %+v", res)
		}
		if escCalls.Load() != 0 {
			t.Fatalf("expected synth-escalate NOT called when integrator-audit passes, got %d", escCalls.Load())
		}
		if !sawCount3.Load() {
			t.Fatal("expected integrator-audit verified under -race -count=3")
		}
		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(callOrder, []string{"w-review", "integrator-audit"}) {
			t.Fatalf("callOrder = %v, want [w-review integrator-audit]", callOrder)
		}
		if wReviewMod != "gemini-pro-latest" {
			t.Fatalf("w-review model = %q, want gemini-pro-latest", wReviewMod)
		}
		if auditTL != "LOW" {
			t.Fatalf("integrator-audit thinkingLevel = %q, want LOW", auditTL)
		}
	})

	t.Run("w-review with 4 gaps fires synth-escalate ONLY after integrator-audit fails/rolls back", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		var (
			mu        sync.Mutex
			callOrder []string
		)
		verifyRunner := func(_ context.Context, dir string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				data, _ := os.ReadFile(filepath.Join(dir, "calc.go"))
				if strings.Contains(string(data), "// bad-audit-race") && slices.Contains(argv, "-count=3") {
					return "WARNING: DATA RACE\nFAIL\n", errors.New("exit status 1")
				}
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
			Rounds:              2,
			ModelCoordinator:    "gemini-3-flash-preview",
			ModelWorker:         "gemini-3-flash-preview",
			ModelAuditor:        "gemini-pro-latest",
			EscalationModel:     "gemini-pro-latest",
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
					return WorkerResult{Summary: "tests"}, os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(src), 0o644)
				case "b1", "b2":
					src := "package calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "ok"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "w-review":
					mu.Lock()
					callOrder = append(callOrder, "w-review")
					mu.Unlock()
					return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["calc.go: g1","calc.go: g2","calc.go: g3","calc.go: g4"]}`}, nil
				case "integrator-audit":
					mu.Lock()
					callOrder = append(callOrder, "integrator-audit")
					mu.Unlock()
					src := "// bad-audit-race\npackage calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "racy audit"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "synth-escalate":
					mu.Lock()
					callOrder = append(callOrder, "synth-escalate")
					mu.Unlock()
					src := "// escalated-after-rollback\npackage calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "clean escalation"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatal(err)
		}

		res := orch.Run(context.Background())
		if !res.Success || !res.Escalated || !res.EscalationImproved {
			t.Fatalf("expected fallback escalation success after integrator-audit rollback, got %+v", res)
		}
		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(callOrder, []string{"w-review", "integrator-audit", "synth-escalate"}) {
			t.Fatalf("callOrder = %v, want [w-review integrator-audit synth-escalate]", callOrder)
		}
		finalSrc, err := os.ReadFile(filepath.Join(repo, "calc.go"))
		if err != nil || !strings.Contains(string(finalSrc), "// escalated-after-rollback") {
			t.Fatalf("expected escalated-after-rollback in calc.go, err=%v src=%s", err, string(finalSrc))
		}
	})

	t.Run("does NOT fire a second synth-escalate during audit if Phase-2 tournament escalation already fired", func(t *testing.T) {
		repo := initTournamentGoRepo(t)
		var (
			escCalls   atomic.Int32
			auditCalls atomic.Int32
		)
		verifyRunner := func(_ context.Context, dir string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				data, _ := os.ReadFile(filepath.Join(dir, "calc.go"))
				src := string(data)
				if strings.Contains(src, "// phase2-escalated-pass") {
					return "=== RUN   TestA\n--- PASS: TestA (0.00s)\nPASS\n", nil
				}
				return "=== RUN   TestA\n--- FAIL: TestA (0.00s)\nFAIL\n", errors.New("exit status 1")
			}
			return "", nil
		}

		withTW := true
		dual := false
		withSA := true
		liveOff := false
		orch, err := New(Config{
			RepoDir:              repo,
			Prompt:               "Implement A=1, B=2, C=3.",
			Strategy:             StrategyTournament,
			Workers:              2,
			Rounds:               2,
			ModelCoordinator:     "gemini-3-flash-preview",
			ModelWorker:          "gemini-3-flash-preview",
			ModelAuditor:         "gemini-pro-latest",
			EscalationModel:      "gemini-pro-latest",
			ThinkingLevel:        "MEDIUM",
			ThinkingLevelWorker:  "LOW",
			WallBudget:           300 * time.Second,
			WithTestWriter:       &withTW,
			WithDualTestOracle:   &dual,
			WithLiveOracleStream: &liveOff,
			WithSpecAuditor:      &withSA,
			VerifyCmd:            []string{"go", "test", "./..."},
			VerifyRunner:         verifyRunner,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test":
					src := "package calc\nimport \"testing\"\nfunc TestA(t *testing.T) { if A() != 1 { t.Fatal(\"A\") } }\n"
					return WorkerResult{Summary: "tests"}, os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(src), 0o644)
				case "b1", "b2", "synth-r2":
					src := "package calc\nfunc A() int { return 0 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: task.WorkerID}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "synth-escalate":
					escCalls.Add(1)
					src := "// phase2-escalated-pass\npackage calc\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
					return WorkerResult{Summary: "phase2 fixed"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644)
				case "w-review":
					return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["calc.go: g1","calc.go: g2","calc.go: g3"]}`}, nil
				case "integrator-audit":
					auditCalls.Add(1)
					// Returns empty patch -> fails audit pass, but must NOT trigger a second synth-escalate.
					return WorkerResult{Summary: "no changes"}, nil
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatal(err)
		}

		res := orch.Run(context.Background())
		if !res.Success || !res.Escalated || !res.EscalationImproved {
			t.Fatalf("expected Phase-2 escalation success, got %+v", res)
		}
		if auditCalls.Load() != 1 {
			t.Fatalf("expected integrator-audit to run once, got %d", auditCalls.Load())
		}
		if escCalls.Load() != 1 {
			t.Fatalf("expected synth-escalate to fire at most ONCE per swarm (Phase 2 only), got %d", escCalls.Load())
		}
	})
}
