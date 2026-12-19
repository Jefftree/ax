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
	"github.com/google/ax/internal/swarm/fastagent"
	"github.com/google/ax/internal/swarm/gate"
)

func TestH27FormatLocalizedFiles(t *testing.T) {
	dir := t.TempDir()
	culpritBody := "package demo\nfunc Culprit() int { return 42 }\n"
	otherBody := "package demo\nfunc Other() string { return \"should-not-be-inlined\" }\n"
	testBody := "package demo\nimport \"testing\"\nfunc TestOnly(t *testing.T) { t.Fatal(\"test-body\") }\n"
	bigBody := "package demo\n// " + strings.Repeat("X", 20*1024) + "\n"

	for name, content := range map[string]string{
		"PROMPT.md":    "Build demo.",
		"culprit.go":   culpritBody,
		"other.go":     otherBody,
		"big.go":       bigBody,
		"demo_test.go": testBody,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("inlines only culprits within 16KB cap and keeps Existing starter files header", func(t *testing.T) {
		out := FormatLocalizedFiles(dir, []string{"culprit.go", "big.go"}, 16*1024)
		if !strings.Contains(out, "Existing starter files") {
			t.Fatalf("missing Existing starter files header (required so fastagent skips full re-inlining):\n%s", out)
		}
		if !strings.Contains(out, "- /workspace/other.go (") || !strings.Contains(out, "bytes)") {
			t.Fatalf("expected file inventory with byte sizes:\n%s", out)
		}
		if !strings.Contains(out, "### /workspace/culprit.go\n```go\n"+culpritBody) {
			t.Fatalf("expected culprit.go to be inlined:\n%s", out)
		}
		if strings.Contains(out, "should-not-be-inlined") {
			t.Fatalf("non-culprit other.go must NOT be inlined:\n%s", out)
		}
		if strings.Contains(out, "test-body") {
			t.Fatalf("demo_test.go must NOT be inlined when not in culpritFiles:\n%s", out)
		}
		if strings.Contains(out, strings.Repeat("X", 1024)) {
			t.Fatalf("oversized big.go (>16KB) must NOT be inlined:\n%s", out)
		}
	})

	t.Run("inlines test file only when explicitly named in culpritFiles", func(t *testing.T) {
		out := FormatLocalizedFiles(dir, []string{"demo_test.go"}, 16*1024)
		if !strings.Contains(out, "### /workspace/demo_test.go") || !strings.Contains(out, "test-body") {
			t.Fatalf("expected explicit culprit demo_test.go to be inlined:\n%s", out)
		}
		if strings.Contains(out, "should-not-be-inlined") {
			t.Fatalf("non-culprit other.go must NOT be inlined:\n%s", out)
		}
	})

	t.Run("emits compact file list only (<4KB) when culpritFiles is empty", func(t *testing.T) {
		out := FormatLocalizedFiles(dir, nil, 16*1024)
		if !strings.Contains(out, "Existing starter files") {
			t.Fatalf("missing Existing starter files header:\n%s", out)
		}
		if len(out) >= 4*1024 {
			t.Fatalf("expected empty-culprit listing < 4KB, got %d bytes", len(out))
		}
		if strings.Contains(out, "### /workspace/") || strings.Contains(out, "should-not-be-inlined") || strings.Contains(out, "return 42") {
			t.Fatalf("empty culpritFiles must not inline file contents:\n%s", out)
		}
	})
}

func TestH27CountAssertingGoTestFuncsAndEarlyPassGuard(t *testing.T) {
	t.Run("AST assertion counter distinguishes stub-dodging tests from direct and <=3-hop helper assertions", func(t *testing.T) {
		src := `package sample

import "testing"

type fakeLogger struct{}
func (fakeLogger) Error(string) {}

type specHarness struct {
	t *testing.T
}

func (h *specHarness) checkMethod() {
	h.t.Fatalf("method assertion")
}

func helper1(t *testing.T) { helper2(t) }
func helper2(tb testing.TB) { tb.Errorf("2-hop assertion") }

func chain1(t *testing.T) { chain2(t) }
func chain2(t *testing.T) { chain3(t) }
func chain3(t *testing.T) { t.FailNow() }

func deep1(t *testing.T) { deep2(t) }
func deep2(t *testing.T) { deep3(t) }
func deep3(t *testing.T) { deep4(t) }
func deep4(t *testing.T) { t.Fatal("4-hop too deep") }

func cycleA(t *testing.T) { cycleB(t) }
func cycleB(t *testing.T) { cycleA(t) }

func TestVacuousStubDodge(t *testing.T) {
	_ = 123
	t.Log("ran without assertions")
	var log fakeLogger
	log.Error("not testing.T")
}

func TestDirectFatal(t *testing.T) {
	if 1 != 2 {
		t.Fatalf("direct")
	}
}

func TestSubtestError(t *testing.T) {
	t.Run("sub", func(st *testing.T) {
		st.Error("subtest")
	})
}

func TestTwoHopHelper(t *testing.T) {
	helper1(t)
}

func TestThreeHopHelper(t *testing.T) {
	chain1(t)
}

func TestFourHopTooDeep(t *testing.T) {
	deep1(t)
}

func TestMethodHelper(t *testing.T) {
	h := &specHarness{t: t}
	h.checkMethod()
}

func TestCyclicNoAssert(t *testing.T) {
	cycleA(t)
}

func TestMain(m *testing.M) {}
`
		total, asserting := CountAssertingGoTestFuncs("sample_test.go", src)
		// 8 Test*(t *testing.T) functions (TestMain excluded); 5 assert:
		// TestDirectFatal, TestSubtestError, TestTwoHopHelper, TestThreeHopHelper, TestMethodHelper.
		if total != 8 || asserting != 5 {
			t.Fatalf("CountAssertingGoTestFuncs = (total=%d, asserting=%d), want (8, 5)", total, asserting)
		}
	})

	makeAsserting := func(prefix string, n int) string {
		var sb strings.Builder
		sb.WriteString("package dual\nimport \"testing\"\n")
		for i := 1; i <= n; i++ {
			fmt.Fprintf(&sb, "func Test%s_%d(t *testing.T) { if false { t.Fatalf(\"%s %d\") } }\n", prefix, i, prefix, i)
		}
		return sb.String()
	}
	makeVacuous := func(prefix string, n int) string {
		var sb strings.Builder
		sb.WriteString("package dual\nimport \"testing\"\n")
		for i := 1; i <= n; i++ {
			fmt.Fprintf(&sb, "func Test%s_%d(t *testing.T) { t.Log(\"vacuous\") }\n", prefix, i)
		}
		return sb.String()
	}
	allPassEval := func(passCount int) tournamentEvalResult {
		passed := make(map[string]bool, passCount)
		for i := 0; i < passCount; i++ {
			passed[fmt.Sprintf("Test_%d", i)] = true
		}
		return tournamentEvalResult{
			compiledFiles: map[string]bool{
				contractSpecTestFilename:  true,
				contractChaosTestFilename: true,
			},
			matrix: testMatrix{
				compiles:     true,
				testCompiles: true,
				testCmdOK:    true,
				passedTests:  passed,
				passCount:    passCount,
				totalCount:   passCount,
			},
		}
	}

	t.Run("isEarlyPassWinner rejects vacuous 0-assertion chaos oracle", func(t *testing.T) {
		oracles := []contractTestFile{
			{Filename: contractSpecTestFilename, Content: makeAsserting("Spec", 8)},
			{Filename: contractChaosTestFilename, Content: makeVacuous("Chaos", 4)},
		}
		if isEarlyPassWinner(allPassEval(12), oracles, 2) {
			t.Fatal("expected isEarlyPassWinner=false when chaos oracle has 0 asserting tests")
		}
	})

	t.Run("isEarlyPassWinner rejects chaos oracle with <2 asserting tests", func(t *testing.T) {
		oracles := []contractTestFile{
			{Filename: contractSpecTestFilename, Content: makeAsserting("Spec", 8)},
			{Filename: contractChaosTestFilename, Content: makeAsserting("Chaos", 1)},
		}
		if isEarlyPassWinner(allPassEval(9), oracles, 2) {
			t.Fatal("expected isEarlyPassWinner=false when assertingChaos=1 (<2)")
		}
	})

	t.Run("isEarlyPassWinner rejects <8 combined asserting tests even if total tests >=8", func(t *testing.T) {
		specWithVacuous := makeAsserting("Spec", 5) + "\nfunc TestSpec_Vac1(t *testing.T) { t.Log(\"noop\") }\nfunc TestSpec_Vac2(t *testing.T) { t.Log(\"noop\") }\n"
		oracles := []contractTestFile{
			{Filename: contractSpecTestFilename, Content: specWithVacuous},
			{Filename: contractChaosTestFilename, Content: makeAsserting("Chaos", 2)}, // 5+2 = 7 asserting < 8
		}
		if isEarlyPassWinner(allPassEval(9), oracles, 2) {
			t.Fatal("expected isEarlyPassWinner=false when combined asserting tests = 7 < 8")
		}
	})

	t.Run("isEarlyPassWinner accepts >=8 asserting tests with >=2 asserting chaos tests", func(t *testing.T) {
		oracles := []contractTestFile{
			{Filename: contractSpecTestFilename, Content: makeAsserting("Spec", 6)},
			{Filename: contractChaosTestFilename, Content: makeAsserting("Chaos", 2)},
		}
		if !isEarlyPassWinner(allPassEval(8), oracles, 2) {
			t.Fatal("expected isEarlyPassWinner=true for 6 asserting spec + 2 asserting chaos")
		}
	})

	t.Run("end-to-end vacuous chaos oracle warns on board and does not cancel sibling builders", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod":  "module example.com/vacuous\n\ngo 1.22\n",
			"calc.go": "package vacuous\nfunc F() int { return 0 }\n",
		})
		memBoard := board.NewMemoryStore()
		defer memBoard.Close()

		specSrc := strings.ReplaceAll(makeAsserting("Spec", 8), "package dual", "package vacuous")
		chaosSrc := strings.ReplaceAll(makeVacuous("Chaos", 3), "package dual", "package vacuous")

		var b2Completed atomic.Bool
		fastVerify := func(_ context.Context, _ string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				var sb strings.Builder
				for i := 1; i <= 8; i++ {
					fmt.Fprintf(&sb, "=== RUN   TestSpec_%d\n--- PASS: TestSpec_%d (0.00s)\n", i, i)
				}
				for i := 1; i <= 3; i++ {
					fmt.Fprintf(&sb, "=== RUN   TestChaos_%d\n--- PASS: TestChaos_%d (0.00s)\n", i, i)
				}
				sb.WriteString("PASS\n")
				return sb.String(), nil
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
			Board:           memBoard,
			VerifyCmd:       []string{"go", "test", "-race", "./..."},
			VerifyRunner:    fastVerify,
			Backend: funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test-spec":
					return WorkerResult{Summary: "spec"}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
				case "w-test-chaos":
					return WorkerResult{Summary: "chaos"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
				case "b1":
					return WorkerResult{Summary: "b1"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package vacuous\nfunc F() int { return 1 }\n"), 0o644)
				case "b2":
					select {
					case <-ctx.Done():
						return WorkerResult{}, ctx.Err()
					case <-time.After(200 * time.Millisecond):
						b2Completed.Store(true)
						return WorkerResult{Summary: "b2"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package vacuous\nfunc F() int { return 1 }\n"), 0o644)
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
			t.Fatalf("vacuous chaos oracle must NOT early-cancel b2 (b2Completed=%v cancelled=%d)", b2Completed.Load(), res.CancelledSiblings)
		}

		entries, err := memBoard.Read(context.Background(), 0, board.Filter{})
		if err != nil {
			t.Fatal(err)
		}
		sawWarn := false
		sawMeta := false
		for _, e := range entries {
			if e.Kind == board.KindFinding && strings.Contains(e.Body, "WARNING: oracle "+contractChaosTestFilename) && strings.Contains(e.Body, "asserting=0/3") {
				sawWarn = true
			}
			if e.Kind == board.KindArtifact && e.Metadata[liveOracleFileMetaKey] == contractSpecTestFilename && e.Metadata[liveOracleAssertingTestsMetaKey] == "8" {
				sawMeta = true
			}
		}
		if !sawWarn || !sawMeta {
			t.Fatalf("expected vacuous warning (%v) and asserting metadata (%v) on board", sawWarn, sawMeta)
		}
	})
}

func TestH27EvalAllCtxEarlyCancelAndStragglerCap(t *testing.T) {
	t.Run("100% pass candidate immediately cancels hanging sibling eval", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod":  "module example.com/evalcancel\n\ngo 1.22\n",
			"calc.go": "package evalcancel\nfunc F() int { return 0 }\n",
		})
		specSrc := "package evalcancel\nimport \"testing\"\nfunc TestSpec_1(t *testing.T) { if F() != 1 { t.Fatal(\"1\") } }\n"
		chaosSrc := "package evalcancel\nimport \"testing\"\nfunc TestChaos_1(t *testing.T) { if F() != 1 { t.Fatal(\"1\") } }\n"

		var (
			b2EvalCancelled atomic.Bool
			b2StartedOnce   sync.Once
			b2StartedTest   = make(chan struct{})
		)
		verifyRunner := func(ctx context.Context, dir string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				data, _ := os.ReadFile(filepath.Join(dir, "calc.go"))
				if strings.Contains(string(data), "// hang-eval") {
					b2StartedOnce.Do(func() { close(b2StartedTest) })
					select {
					case <-ctx.Done():
						b2EvalCancelled.Store(true)
						return "", ctx.Err()
					case <-time.After(10 * time.Second):
						return "panic: test timed out after 20s\n", errors.New("exit status 2")
					}
				}
				select {
				case <-b2StartedTest:
				case <-time.After(3 * time.Second):
				}
				return "=== RUN   TestSpec_1\n--- PASS: TestSpec_1 (0.00s)\n=== RUN   TestChaos_1\n--- PASS: TestChaos_1 (0.00s)\nPASS\n", nil
			}
			return "", nil
		}

		liveOff := false
		withAudit := false
		orch, err := New(Config{
			RepoDir:              repo,
			Prompt:               "Implement F()=1.",
			Strategy:             StrategyTournament,
			Workers:              2,
			WithLiveOracleStream: &liveOff,
			WithSpecAuditor:      &withAudit,
			VerifyCmd:            []string{"go", "test", "./..."},
			VerifyRunner:         verifyRunner,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test-spec":
					return WorkerResult{Summary: "spec"}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
				case "w-test-chaos":
					return WorkerResult{Summary: "chaos"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
				case "b1":
					return WorkerResult{Summary: "b1 pass"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package evalcancel\nfunc F() int { return 1 }\n"), 0o644)
				case "b2":
					return WorkerResult{Summary: "b2 hang"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("// hang-eval\npackage evalcancel\nfunc F() int { return 2 }\n"), 0o644)
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		res := orch.Run(context.Background())
		elapsed := time.Since(start)
		if !res.Success || res.BestWorker != "b1" {
			t.Fatalf("expected b1 winner, got %+v", res)
		}
		if !b2EvalCancelled.Load() {
			t.Fatal("expected hanging b2 evaluation to be cancelled by evalAllCtx")
		}
		if elapsed > 4*time.Second {
			t.Fatalf("expected fast early-cancel of hanging b2 eval, took %s", elapsed)
		}
	})

	t.Run("straggler timer cancels hanging sibling eval after first compiling passing candidate", func(t *testing.T) {
		origStraggler := tournamentEvalStragglerTimeout
		tournamentEvalStragglerTimeout = 200 * time.Millisecond
		defer func() { tournamentEvalStragglerTimeout = origStraggler }()

		repo := initGoRepo(t, map[string]string{
			"go.mod":  "module example.com/stragglercap\n\ngo 1.22\n",
			"calc.go": "package stragglercap\nfunc F() int { return 0 }\n",
		})
		specSrc := "package stragglercap\nimport \"testing\"\nfunc TestSpec_1(t *testing.T) { if F() != 1 { t.Fatal(\"1\") } }\nfunc TestSpec_2(t *testing.T) { if F() != 1 { t.Fatal(\"2\") } }\n"
		chaosSrc := "package stragglercap\nimport \"testing\"\nfunc TestChaos_1(t *testing.T) { if F() != 1 { t.Fatal(\"c\") } }\n"

		var (
			b2Cancelled   atomic.Bool
			b2StartedOnce sync.Once
			b2StartedTest = make(chan struct{})
		)
		verifyRunner := func(ctx context.Context, dir string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				data, _ := os.ReadFile(filepath.Join(dir, "calc.go"))
				src := string(data)
				switch {
				case strings.Contains(src, "// hang-b2"):
					b2StartedOnce.Do(func() { close(b2StartedTest) })
					select {
					case <-ctx.Done():
						b2Cancelled.Store(true)
						return "", ctx.Err()
					case <-time.After(10 * time.Second):
						return "panic: test timed out after 20s\n", errors.New("exit status 2")
					}
				case strings.Contains(src, "// partial-b1"):
					select {
					case <-b2StartedTest:
					case <-time.After(3 * time.Second):
					}
					return "=== RUN   TestSpec_1\n--- PASS: TestSpec_1 (0.00s)\n=== RUN   TestSpec_2\n--- FAIL: TestSpec_2 (0.00s)\nFAIL\n", errors.New("exit status 1")
				default:
					return "=== RUN   TestSpec_1\n--- PASS: TestSpec_1 (0.00s)\n=== RUN   TestSpec_2\n--- PASS: TestSpec_2 (0.00s)\n=== RUN   TestChaos_1\n--- PASS: TestChaos_1 (0.00s)\nPASS\n", nil
				}
			}
			return "", nil
		}

		liveOff := false
		withAudit := false
		orch, err := New(Config{
			RepoDir:              repo,
			Prompt:               "Implement F()=1.",
			Strategy:             StrategyTournament,
			Workers:              2,
			WithLiveOracleStream: &liveOff,
			WithSpecAuditor:      &withAudit,
			VerifyCmd:            []string{"go", "test", "./..."},
			VerifyRunner:         verifyRunner,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test-spec":
					return WorkerResult{Summary: "spec"}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
				case "w-test-chaos":
					return WorkerResult{Summary: "chaos"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
				case "b1":
					return WorkerResult{Summary: "b1 partial"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("// partial-b1\npackage stragglercap\nfunc F() int { return 1 }\n"), 0o644)
				case "b2":
					return WorkerResult{Summary: "b2 hang"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("// hang-b2\npackage stragglercap\nfunc F() int { return 2 }\n"), 0o644)
				case "synth-r2":
					return WorkerResult{Summary: "synth fix"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("// fixed\npackage stragglercap\nfunc F() int { return 1 }\n"), 0o644)
				default:
					return WorkerResult{}, nil
				}
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		res := orch.Run(context.Background())
		elapsed := time.Since(start)
		if !res.Success || res.BestWorker != "synth-r2" {
			t.Fatalf("expected synth-r2 success, got %+v", res)
		}
		if !b2Cancelled.Load() {
			t.Fatal("expected straggler timer to cancel hanging b2 eval")
		}
		if elapsed > 4*time.Second {
			t.Fatalf("expected fast straggler cancellation, took %s", elapsed)
		}
	})
}

func TestH27DualOracleTimeoutSpecFallbackAndVetSkip(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod":  "module example.com/specfb\n\ngo 1.22\n",
		"calc.go": "package specfb\nfunc F() int { return 0 }\n",
	})
	specSrc := "package specfb\nimport \"testing\"\nfunc TestSpec_1(t *testing.T) { if F() != 1 { t.Fatal(\"1\") } }\nfunc TestSpec_2(t *testing.T) { if F() != 1 { t.Fatal(\"2\") } }\n"
	chaosSrc := "package specfb\nimport \"testing\"\nfunc TestChaos_Deadlock(t *testing.T) { if F() != 1 { t.Fatal(\"c\") } }\n"

	var (
		mu            sync.Mutex
		sawVet        bool
		sawMatrix20s  bool
		sawSpecRun12s bool
	)
	verifyRunner := func(_ context.Context, _ string, _ []string, argv []string) (string, error) {
		if len(argv) >= 2 && argv[0] == "go" && argv[1] == "vet" {
			mu.Lock()
			sawVet = true
			mu.Unlock()
			return "", nil
		}
		if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
			if slices.Contains(argv, "-run") && slices.Contains(argv, "TestSpec") && slices.Contains(argv, "12s") {
				mu.Lock()
				sawSpecRun12s = true
				mu.Unlock()
				return "=== RUN   TestSpec_1\n--- PASS: TestSpec_1 (0.00s)\n=== RUN   TestSpec_2\n--- PASS: TestSpec_2 (0.00s)\nPASS\n", nil
			}
			if slices.Contains(argv, "20s") {
				mu.Lock()
				sawMatrix20s = true
				mu.Unlock()
				return "=== RUN   TestChaos_Deadlock\npanic: test timed out after 20s\n", errors.New("exit status 2")
			}
		}
		return "", nil
	}

	orch, err := New(Config{
		RepoDir:      repo,
		Prompt:       "Implement F()=1.",
		Strategy:     StrategyTournament,
		VerifyRunner: verifyRunner,
		Backend:      funcBackend{fn: func(context.Context, WorkerTask) (WorkerResult, error) { return WorkerResult{}, nil }},
	})
	if err != nil {
		t.Fatal(err)
	}

	origSHA := gitHeadSHA(t, repo)
	patch := "diff --git a/calc.go b/calc.go\n--- a/calc.go\n+++ b/calc.go\n@@ -1,2 +1,2 @@\n package specfb\n-func F() int { return 0 }\n+func F() int { return 1 }\n"
	oracles := []contractTestFile{
		{Filename: contractSpecTestFilename, Content: specSrc},
		{Filename: contractChaosTestFilename, Content: chaosSrc},
	}

	ev, ok := orch.evaluateTournamentBuilder(context.Background(), origSHA, nil, gate.OrigAPISnapshot{}, oracles, patch)
	if !ok {
		t.Fatalf("evaluateTournamentBuilder failed: %+v", ev)
	}
	mu.Lock()
	defer mu.Unlock()
	if sawVet {
		t.Fatal("expected separate `go vet ./...` to be skipped when contract tests run")
	}
	if !sawMatrix20s {
		t.Fatal("expected Round-1 matrix triage to use `-timeout 20s`")
	}
	if !sawSpecRun12s {
		t.Fatal("expected dual-oracle timeout to invoke `-run TestSpec -timeout 12s` fallback")
	}
	if ev.matrix.passCount != 2 || ev.matrix.totalCount != 3 || ev.matrix.testCmdOK {
		t.Fatalf("expected 2/3 passes (TestSpec_1 + TestSpec_2) with testCmdOK=false, got pass=%d total=%d ok=%v failed=%v",
			ev.matrix.passCount, ev.matrix.totalCount, ev.matrix.testCmdOK, ev.matrix.failedTests)
	}
	if !ev.matrix.passedTests["TestSpec_1"] || !ev.matrix.passedTests["TestSpec_2"] {
		t.Fatalf("expected TestSpec_1 and TestSpec_2 in passedTests, got %+v", ev.matrix.passedTests)
	}
	if !slices.Contains(ev.matrix.failedTests, "TestChaos_Deadlock") {
		t.Fatalf("expected TestChaos_Deadlock preserved in failedTests, got %v", ev.matrix.failedTests)
	}
}

func TestH27LocalizedRepairPromptsFallbackModelsAndSubprocessEnv(t *testing.T) {
	t.Run("synth-r2 switches to LOW on <=2 failures, localizes files, and auto-wires FallbackModels", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/loc\n\ngo 1.22\n",
			"a.go":   "package loc\nfunc A() int { return 0 }\n",
			"b.go":   "package loc\nfunc B() string { return \"non-culprit-marker-b\" }\n",
		})
		specSrc := "package loc\nimport \"testing\"\nfunc TestSpec_A(t *testing.T) { if A() != 1 { t.Fatalf(\"a.go: bad A\") } }\n"
		chaosSrc := "package loc\nimport \"testing\"\nfunc TestChaos_A(t *testing.T) { if A() != 1 { t.Fatalf(\"a.go: bad chaos A\") } }\n"

		var (
			mu    sync.Mutex
			tasks = make(map[string]WorkerTask)
		)
		withAudit := true
		orch, err := New(Config{
			RepoDir:             repo,
			Prompt:              "Implement A()=1 and B().",
			Strategy:            StrategyTournament,
			Workers:             2,
			ModelCoordinator:    "gemini-3-flash-preview",
			ModelWorker:         "gemini-3-flash-preview",
			ModelAuditor:        "gemini-4-carbon",
			BuilderModels:       []string{"gemini-4-carbon", "gemini-3-flash-preview"},
			ThinkingLevel:       "MEDIUM",
			ThinkingLevelWorker: "LOW",
			WithSpecAuditor:     &withAudit,
			VerifyCmd:           []string{"go", "test", "./..."},
			Env:                 []string{"GOTOOLCHAIN=local"},
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				mu.Lock()
				tasks[task.WorkerID] = task
				mu.Unlock()
				switch task.WorkerID {
				case "w-test-spec":
					return WorkerResult{Summary: "spec"}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
				case "w-test-chaos":
					return WorkerResult{Summary: "chaos"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
				case "b1", "b2":
					return WorkerResult{Summary: "partial"}, os.WriteFile(filepath.Join(task.WorkDir, "a.go"), []byte("package loc\nfunc A() int { return 2 }\n"), 0o644)
				case "synth-r2":
					return WorkerResult{Summary: "fixed"}, os.WriteFile(filepath.Join(task.WorkDir, "a.go"), []byte("package loc\nfunc A() int { return 1 }\n"), 0o644)
				case "w-review":
					return WorkerResult{Summary: `{"verdict":"GAPS","gaps":["a.go: add comment on A"]}`}, nil
				case "integrator-audit":
					return WorkerResult{Summary: "audited"}, os.WriteFile(filepath.Join(task.WorkDir, "a.go"), []byte("// A returns 1.\npackage loc\nfunc A() int { return 1 }\n"), 0o644)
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

		mu.Lock()
		defer mu.Unlock()
		sr := tasks["synth-r2"]
		if sr.ThinkingLevel != "LOW" {
			t.Fatalf("synth-r2 ThinkingLevel = %q, want LOW for <=2 failing tests", sr.ThinkingLevel)
		}
		if strings.Contains(sr.Prompt, "non-culprit-marker-b") {
			t.Fatalf("synth-r2 prompt must NOT inline non-culprit b.go:\n%s", sr.Prompt)
		}
		if !strings.Contains(sr.Prompt, "patch_file") || !strings.Contains(sr.Prompt, "Existing starter files") {
			t.Fatalf("synth-r2 prompt missing surgical patch_file guidance or inventory header:\n%s", sr.Prompt)
		}

		aud := tasks["integrator-audit"]
		if aud.ThinkingLevel != "LOW" {
			t.Fatalf("integrator-audit ThinkingLevel = %q, want LOW unconditionally", aud.ThinkingLevel)
		}
		if strings.Contains(aud.Prompt, "non-culprit-marker-b") {
			t.Fatalf("integrator-audit prompt must NOT inline non-culprit b.go:\n%s", aud.Prompt)
		}
		if !strings.Contains(aud.Prompt, "NEVER rewrite whole `.go` files with `write_files`") {
			t.Fatalf("integrator-audit prompt missing patch_file mandate:\n%s", aud.Prompt)
		}

		// Auto-wired FallbackModels on heterogeneous builder b1 and frontier w-review, NOT on b2 (same as ModelWorker).
		if !slices.Equal(tasks["b1"].FallbackModels, []string{"gemini-3-flash-preview"}) {
			t.Fatalf("b1 FallbackModels = %v, want [gemini-3-flash-preview]", tasks["b1"].FallbackModels)
		}
		if len(tasks["b2"].FallbackModels) != 0 {
			t.Fatalf("b2 FallbackModels = %v, want empty when same as ModelWorker", tasks["b2"].FallbackModels)
		}
		if !slices.Equal(tasks["w-review"].FallbackModels, []string{"gemini-3-flash-preview"}) {
			t.Fatalf("w-review FallbackModels = %v, want [gemini-3-flash-preview]", tasks["w-review"].FallbackModels)
		}
	})

	t.Run("synth-r2 switches to LOW when workerTimeout <= 130s even with >2 failing tests and wires synth-escalate fallback", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/tight\n\ngo 1.22\n",
			"a.go":   "package tight\nfunc A() int { return 0 }\n",
		})
		specSrc := "package tight\nimport \"testing\"\n" +
			"func TestSpec_1(t *testing.T) { if A() != 1 { t.Fatal(\"1\") } }\n" +
			"func TestSpec_2(t *testing.T) { if A() != 1 { t.Fatal(\"2\") } }\n" +
			"func TestSpec_3(t *testing.T) { if A() != 1 { t.Fatal(\"3\") } }\n"
		chaosSrc := "package tight\nimport \"testing\"\nfunc TestChaos_1(t *testing.T) { if A() != 1 { t.Fatal(\"c\") } }\n"

		var (
			mu        sync.Mutex
			synthR2TL string
			escFB     []string
		)
		withAudit := false
		orch, err := New(Config{
			RepoDir:             repo,
			Prompt:              "Implement A()=1.",
			Strategy:            StrategyTournament,
			Workers:             2,
			ModelCoordinator:    "gemini-3-flash-preview",
			ModelWorker:         "gemini-3-flash-preview",
			EscalationModel:     "gemini-4-carbon",
			ThinkingLevel:       "MEDIUM",
			ThinkingLevelWorker: "LOW",
			WallBudget:          240 * time.Second, // bounds synth-r2 workerTimeout <= 130s
			WithSpecAuditor:     &withAudit,
			VerifyCmd:           []string{"go", "test", "./..."},
			Env:                 []string{"GOTOOLCHAIN=local"},
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test-spec":
					return WorkerResult{Summary: "spec"}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
				case "w-test-chaos":
					return WorkerResult{Summary: "chaos"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
				case "b1", "b2":
					return WorkerResult{Summary: "partial"}, os.WriteFile(filepath.Join(task.WorkDir, "a.go"), []byte("package tight\nfunc A() int { return 2 }\n"), 0o644)
				case "synth-r2":
					mu.Lock()
					synthR2TL = task.ThinkingLevel
					mu.Unlock()
					// Still failing so synth-escalate fires.
					return WorkerResult{Summary: "still failing"}, os.WriteFile(filepath.Join(task.WorkDir, "a.go"), []byte("package tight\nfunc A() int { return 3 }\n"), 0o644)
				case "synth-escalate":
					mu.Lock()
					escFB = append([]string(nil), task.FallbackModels...)
					mu.Unlock()
					return WorkerResult{Summary: "fixed"}, os.WriteFile(filepath.Join(task.WorkDir, "a.go"), []byte("package tight\nfunc A() int { return 1 }\n"), 0o644)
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
			t.Fatalf("expected escalation success, got %+v", res)
		}
		mu.Lock()
		defer mu.Unlock()
		if synthR2TL != "LOW" {
			t.Fatalf("synth-r2 ThinkingLevel = %q, want LOW when workerTimeout <= 130s", synthR2TL)
		}
		if !slices.Equal(escFB, []string{"gemini-3-flash-preview"}) {
			t.Fatalf("synth-escalate FallbackModels = %v, want [gemini-3-flash-preview]", escFB)
		}
	})

	t.Run("SubprocessBackend sets AX_SWARM_SYSTEM_PROMPT for test-writer and AX_SWARM_FALLBACK_MODELS", func(t *testing.T) {
		dir := t.TempDir()
		outFile := filepath.Join(dir, "env.txt")
		sb := &SubprocessBackend{
			Command: fmt.Sprintf(`printf "SYS=%%s\nFB=%%s\n" "$AX_SWARM_SYSTEM_PROMPT" "$AX_SWARM_FALLBACK_MODELS" > %q; echo '{"summary":"ok"}'`, outFile),
		}
		_, err := sb.RunWorker(context.Background(), WorkerTask{
			WorkerID:       "w-test-spec",
			Role:           "test-writer",
			Prompt:         "write tests",
			WorkDir:        dir,
			Model:          "gemini-4-carbon",
			FallbackModels: []string{"gemini-3-flash-preview"},
		})
		if err != nil {
			t.Fatalf("RunWorker test-writer: %v", err)
		}
		got, err := os.ReadFile(outFile)
		if err != nil {
			t.Fatal(err)
		}
		text := string(got)
		if !strings.Contains(text, "go test -c -o /dev/null ./...") || !strings.Contains(text, fastagent.TestWriterSystemPrompt) {
			t.Fatalf("expected TestWriterSystemPrompt in AX_SWARM_SYSTEM_PROMPT, got:\n%s", text)
		}
		if !strings.Contains(text, "FB=gemini-3-flash-preview") {
			t.Fatalf("expected AX_SWARM_FALLBACK_MODELS, got:\n%s", text)
		}

		// w-equiv must NOT receive stub-only TestWriterSystemPrompt.
		_, err = sb.RunWorker(context.Background(), WorkerTask{
			WorkerID: "w-equiv",
			Role:     "test-writer",
			Prompt:   "write equiv tests",
			WorkDir:  dir,
		})
		if err != nil {
			t.Fatalf("RunWorker w-equiv: %v", err)
		}
		gotEquiv, err := os.ReadFile(outFile)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(gotEquiv), "go test -c -o /dev/null") {
			t.Fatalf("w-equiv must not receive stub-only TestWriterSystemPrompt, got:\n%s", string(gotEquiv))
		}
	})
}

func gitHeadSHA(t *testing.T, repo string) string {
	t.Helper()
	out, err := runDirCmd(context.Background(), repo, nil, 5*time.Second, "git", "rev-parse", "HEAD")
	if err != nil {
		t.Fatalf("git rev-parse HEAD: %v (%s)", err, out)
	}
	return strings.TrimSpace(out)
}

func TestTournamentH27HungZeroTestComparatorAndScore(t *testing.T) {
	hungZero := parseGoTestMatrix("panic: test timed out after 20s\n", true, context.DeadlineExceeded)
	if !isHungZeroTestRun(hungZero) {
		t.Fatalf("expected hung 0/0 to satisfy isHungZeroTestRun, got %+v", hungZero)
	}
	if got := tournamentScore(hungZero); got != 0.0 {
		t.Fatalf("tournamentScore(hung 0/0) = %v, want 0.0", got)
	}

	failOne := parseGoTestMatrix("=== RUN   TestA\n--- FAIL: TestA (0.01s)\nFAIL\n", true, errors.New("exit status 1"))
	failTwo := parseGoTestMatrix("=== RUN   TestA\n--- FAIL: TestA (0.01s)\n=== RUN   TestB\n--- FAIL: TestB (0.01s)\nFAIL\n", true, errors.New("exit status 1"))
	passOneOfTwo := parseGoTestMatrix("=== RUN   TestA\n--- PASS: TestA (0.01s)\n=== RUN   TestB\n--- FAIL: TestB (0.01s)\nFAIL\n", true, errors.New("exit status 1"))
	cleanTenOfTen := testMatrix{
		compiles:     true,
		testCompiles: true,
		testCmdOK:    true,
		passCount:    10,
		totalCount:   10,
	}
	validTestFree := parseGoTestMatrix("?   \texample.com/pkg\t[no test files]\n", true, nil)
	nonCompiling := testMatrix{compiles: false, compileErrors: 1}

	if got := tournamentScore(cleanTenOfTen); got != 1.0 {
		t.Fatalf("tournamentScore(10/10) = %v, want 1.0", got)
	}
	if got := tournamentScore(validTestFree); got != 1.0 {
		t.Fatalf("tournamentScore(valid test-free 0/0) = %v, want 1.0", got)
	}
	if got := tournamentScore(passOneOfTwo); got != 0.5 {
		t.Fatalf("tournamentScore(1/2) = %v, want 0.5", got)
	}
	if got := tournamentScore(failOne); got != 0.0 {
		t.Fatalf("tournamentScore(0/1) = %v, want 0.0", got)
	}

	// Hung 0/0 must lose to 0/1, 0/2, and 1/2, while still beating non-compiling candidates.
	cands := []tournamentCandidate{
		{worker: "b-hung", order: 0, matrix: hungZero},
		{worker: "b-fail2", order: 1, matrix: failTwo},
		{worker: "b-fail1", order: 2, matrix: failOne},
		{worker: "b-pass1of2", order: 3, matrix: passOneOfTwo},
		{worker: "b-broken", order: 4, matrix: nonCompiling},
	}
	rankTournamentCandidates(cands)
	gotOrder := []string{cands[0].worker, cands[1].worker, cands[2].worker, cands[3].worker, cands[4].worker}
	wantOrder := []string{"b-pass1of2", "b-fail1", "b-fail2", "b-hung", "b-broken"}
	if !slices.Equal(gotOrder, wantOrder) {
		t.Fatalf("rankTournamentCandidates order = %v, want %v", gotOrder, wantOrder)
	}

	// Direct pairwise check matching live H26 failure (b3=0/0 hung vs b2=0/1 vs b1=0/2).
	liveCands := []tournamentCandidate{
		{worker: "b3", order: 0, matrix: hungZero},
		{worker: "b2", order: 1, matrix: failOne},
		{worker: "b1", order: 2, matrix: failTwo},
	}
	rankTournamentCandidates(liveCands)
	if liveCands[0].worker != "b2" || liveCands[1].worker != "b1" || liveCands[2].worker != "b3" {
		t.Fatalf("live 0/0 vs 0/1 vs 0/2 ranking = [%s, %s, %s], want [b2, b1, b3]",
			liveCands[0].worker, liveCands[1].worker, liveCands[2].worker)
	}

	// Valid test-free 0/0 (testCmdOK=true) still outranks failing 0/1.
	testFreeCands := []tournamentCandidate{
		{worker: "b-fail1", order: 0, matrix: failOne},
		{worker: "b-testfree", order: 1, matrix: validTestFree},
	}
	rankTournamentCandidates(testFreeCands)
	if testFreeCands[0].worker != "b-testfree" {
		t.Fatalf("expected valid test-free candidate to rank first, got %s", testFreeCands[0].worker)
	}

	// Monotonic repair/escalation guards: hung 0/0 must NEVER replace 0/1,
	// whereas un-hanging from 0/0 to 0/1 IS an improvement.
	if isTournamentImproved(failOne, hungZero) {
		t.Fatal("isTournamentImproved(0/1, hung 0/0) = true, want false")
	}
	if !isTournamentImproved(hungZero, failOne) {
		t.Fatal("isTournamentImproved(hung 0/0, 0/1) = false, want true")
	}
	if isEscalationImproved(failOne, hungZero) {
		t.Fatal("isEscalationImproved(0/1, hung 0/0) = true, want false")
	}
	if !isEscalationImproved(hungZero, failOne) {
		t.Fatal("isEscalationImproved(hung 0/0, 0/1) = false, want true")
	}
}
