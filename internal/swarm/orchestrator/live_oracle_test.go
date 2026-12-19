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
	"crypto/sha256"
	"encoding/hex"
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

func TestTournamentLiveOraclePublishAndEarlyPassShortCircuit(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/liveoracle\n\ngo 1.22\n",
		"calc.go": `package liveoracle

func F1() int { return 0 }
func F2() int { return 0 }
func F3() int { return 0 }
func F4() int { return 0 }
func F5() int { return 0 }
func F6() int { return 0 }
func F7() int { return 0 }
func F8() int { return 0 }
`,
	})
	origSHAOut, err := exec.Command("git", "-C", repo, "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatal(err)
	}
	origSHA := strings.TrimSpace(string(origSHAOut))

	specSrc := `package liveoracle

import "testing"

func TestSpec_F1(t *testing.T) { if F1() != 1 { t.Fatal("F1") } }
func TestSpec_F2(t *testing.T) { if F2() != 2 { t.Fatal("F2") } }
func TestSpec_F3(t *testing.T) { if F3() != 3 { t.Fatal("F3") } }
func TestSpec_F4(t *testing.T) { if F4() != 4 { t.Fatal("F4") } }
`
	chaosSrc := `package liveoracle

import "testing"

func TestChaos_F5(t *testing.T) { if F5() != 5 { t.Fatal("F5") } }
func TestChaos_F6(t *testing.T) { if F6() != 6 { t.Fatal("F6") } }
func TestChaos_F7(t *testing.T) { if F7() != 7 { t.Fatal("F7") } }
func TestChaos_F8(t *testing.T) { if F8() != 8 { t.Fatal("F8") } }
`

	memBoard := board.NewMemoryStore()
	defer memBoard.Close()

	var (
		mu             sync.Mutex
		sawSynthR2     bool
		sawReview      bool
		b1DoneAt       time.Time
		b2CancelledAt  time.Time
		b3CancelledAt  time.Time
		b2TimedOut     bool
		b3TimedOut     bool
		seenBoardCount atomic.Int32
	)

	backend := funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
		switch task.WorkerID {
		case "w-test-spec":
			if err := os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644); err != nil {
				return WorkerResult{}, err
			}
			return WorkerResult{Summary: "spec oracle", Tokens: 20}, nil

		case "w-test-chaos":
			if err := os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644); err != nil {
				return WorkerResult{}, err
			}
			return WorkerResult{Summary: "chaos oracle", Tokens: 20}, nil

		case "b1":
			// Wait until the live spec training oracle artifact appears on the board mid-Phase-1
			// (w-test-chaos is held out blind under H29 Split-Oracle Train/Val).
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				entries, _ := memBoard.Read(context.Background(), 0, board.Filter{Kind: board.KindArtifact})
				found := 0
				for _, e := range entries {
					if e.Metadata["oracle_file"] == contractSpecTestFilename {
						found++
					}
				}
				if found == 1 {
					seenBoardCount.Store(int32(found))
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			impl := `package liveoracle

func F1() int { return 1 }
func F2() int { return 2 }
func F3() int { return 3 }
func F4() int { return 4 }
func F5() int { return 5 }
func F6() int { return 6 }
func F7() int { return 7 }
func F8() int { return 8 }
`
			if err := os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(impl), 0o644); err != nil {
				return WorkerResult{}, err
			}
			mu.Lock()
			b1DoneAt = time.Now()
			mu.Unlock()
			return WorkerResult{Summary: "b1 all 8 passing", Tokens: 100}, nil

		case "b2":
			select {
			case <-ctx.Done():
				mu.Lock()
				b2CancelledAt = time.Now()
				mu.Unlock()
				return WorkerResult{}, ctx.Err()
			case <-time.After(5 * time.Second):
				mu.Lock()
				b2TimedOut = true
				mu.Unlock()
				return WorkerResult{Summary: "b2 slow"}, nil
			}

		case "b3":
			select {
			case <-ctx.Done():
				mu.Lock()
				b3CancelledAt = time.Now()
				mu.Unlock()
				return WorkerResult{}, ctx.Err()
			case <-time.After(5 * time.Second):
				mu.Lock()
				b3TimedOut = true
				mu.Unlock()
				return WorkerResult{Summary: "b3 slow"}, nil
			}

		case "synth-r2":
			mu.Lock()
			sawSynthR2 = true
			mu.Unlock()
			return WorkerResult{Summary: "should not run"}, nil

		case "w-review":
			mu.Lock()
			sawReview = true
			mu.Unlock()
			return WorkerResult{Summary: `{"verdict":"PASS","gaps":[]}`, Tokens: 10}, nil

		default:
			return WorkerResult{}, nil
		}
	}}

	withAudit := true
	orch, err := New(Config{
		RepoDir:         repo,
		Prompt:          "Implement F1..F6 returning 1..6.",
		Strategy:        StrategyTournament,
		Workers:         3,
		StragglerGrace:  30 * time.Second,
		WithSpecAuditor: &withAudit,
		VerifyCmd:       []string{"go", "test", "-race", "./..."},
		Env:             []string{"GOTOOLCHAIN=local"},
		Board:           memBoard,
		Backend:         backend,
	})
	if err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	res := orch.Run(context.Background())
	totalElapsed := time.Since(start)

	if !res.Success {
		t.Fatalf("expected tournament success, got %+v", res)
	}
	if res.BestWorker != "b1" || res.BestScore != 1.0 {
		t.Fatalf("expected BestWorker=b1 BestScore=1.0, got %+v", res)
	}
	if res.CancelledSiblings != 2 {
		t.Fatalf("CancelledSiblings = %d, want 2", res.CancelledSiblings)
	}
	if seenBoardCount.Load() != 1 {
		t.Fatalf("expected b1 to observe 1 live spec oracle artifact mid-Phase-1, saw %d", seenBoardCount.Load())
	}

	// Verify Split-Oracle Train/Val invariant: ONLY w-test-spec is published as a
	// live KindArtifact with oracle_file + oracle_sha256 metadata, while w-test-chaos
	// is kept blind during Phase 1 (logged only as a non-artifact KindFinding with
	// no oracle_file metadata).
	artifacts, err := memBoard.Read(context.Background(), 0, board.Filter{Kind: board.KindArtifact})
	if err != nil {
		t.Fatal(err)
	}
	gotArtifacts := make(map[string]board.Entry)
	for _, a := range artifacts {
		if f := a.Metadata["oracle_file"]; f != "" {
			gotArtifacts[f] = a
		}
	}
	if len(gotArtifacts) != 1 {
		t.Fatalf("expected exactly 1 live oracle KindArtifact (w-test-spec) on board, got %d: %+v", len(gotArtifacts), gotArtifacts)
	}
	specEntry, ok := gotArtifacts[contractSpecTestFilename]
	if !ok {
		t.Fatalf("missing oracle artifact for %s", contractSpecTestFilename)
	}
	if specEntry.Metadata["oracle_sha256"] != sha256HexString(specSrc) {
		t.Fatalf("%s oracle_sha256 = %q, want %q", contractSpecTestFilename, specEntry.Metadata["oracle_sha256"], sha256HexString(specSrc))
	}
	if _, leakedChaos := gotArtifacts[contractChaosTestFilename]; leakedChaos {
		t.Fatalf("held-out blind oracle %s must NOT be published as a live KindArtifact", contractChaosTestFilename)
	}
	findings, err := memBoard.Read(context.Background(), 0, board.Filter{Kind: board.KindFinding})
	if err != nil {
		t.Fatal(err)
	}
	sawHeldOutLog := false
	for _, f := range findings {
		if strings.Contains(f.Body, "held-out chaos oracle validated") && strings.Contains(f.Body, contractChaosTestFilename) {
			if f.Metadata["oracle_file"] != "" {
				t.Fatalf("held-out chaos finding must not carry oracle_file metadata: %+v", f)
			}
			sawHeldOutLog = true
		}
	}
	if !sawHeldOutLog {
		t.Fatalf("expected held-out blind chaos validation KindFinding on board")
	}

	mu.Lock()
	gotSynthR2 := sawSynthR2
	gotReview := sawReview
	gotB2TimedOut, gotB3TimedOut := b2TimedOut, b3TimedOut
	b2Delay := b2CancelledAt.Sub(b1DoneAt)
	b3Delay := b3CancelledAt.Sub(b1DoneAt)
	mu.Unlock()

	if gotB2TimedOut || gotB3TimedOut {
		t.Fatalf("expected b2 and b3 to be cancelled early, not time out (b2=%v b3=%v)", gotB2TimedOut, gotB3TimedOut)
	}
	t.Logf("early-pass short-circuit timings (real go test -race): total=%s b2_cancel_after_b1=%s b3_cancel_after_b1=%s", totalElapsed, b2Delay, b3Delay)
	if b2Delay >= 4500*time.Millisecond || b3Delay >= 4500*time.Millisecond {
		t.Fatalf("expected fast cancellation before 5s sleep (b2=%s b3=%s)", b2Delay, b3Delay)
	}
	if gotSynthR2 {
		t.Fatal("expected synth-r2 to be skipped on Phase-1 early-pass short-circuit")
	}
	if !gotReview {
		t.Fatal("expected w-review adversarial spec auditor to run after Phase-1 early-pass short-circuit")
	}

	// Verify ALL swarm_contract_*_test.go files are stripped from final repo and diff.
	for _, f := range allContractTestFilenames {
		if _, err := os.Stat(filepath.Join(repo, f)); !os.IsNotExist(err) {
			t.Fatalf("%s leaked into final repo (err=%v)", f, err)
		}
	}
	diffOut, err := exec.Command("git", "-C", repo, "diff", origSHA, res.BaseSHA).Output()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range allContractTestFilenames {
		if strings.Contains(string(diffOut), f) {
			t.Fatalf("%s leaked into final git diff:\n%s", f, string(diffOut))
		}
	}

	// Fast VerifyRunner subtest proving <1s cancellation latency independent of Go -race cold-link time.
	t.Run("cancels 5s stragglers in under 1s", func(t *testing.T) {
		fastRepo := initGoRepo(t, map[string]string{
			"go.mod":  "module example.com/fastcancel\n\ngo 1.22\n",
			"calc.go": "package fastcancel\nfunc F1() int { return 0 }\n",
		})
		var (
			fmu     sync.Mutex
			fB1Done time.Time
			fB2Canc time.Time
			fB3Canc time.Time
		)
		fastBackend := funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "w-test-spec":
				return WorkerResult{Summary: "spec", Tokens: 5}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
			case "w-test-chaos":
				return WorkerResult{Summary: "chaos", Tokens: 5}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
			case "b1":
				if err := os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package fastcancel\nfunc F1() int { return 1 }\n"), 0o644); err != nil {
					return WorkerResult{}, err
				}
				fmu.Lock()
				fB1Done = time.Now()
				fmu.Unlock()
				return WorkerResult{Summary: "b1 ok", Tokens: 10}, nil
			case "b2":
				select {
				case <-ctx.Done():
					fmu.Lock()
					fB2Canc = time.Now()
					fmu.Unlock()
					return WorkerResult{}, ctx.Err()
				case <-time.After(5 * time.Second):
					return WorkerResult{Summary: "b2 timed out"}, nil
				}
			case "b3":
				select {
				case <-ctx.Done():
					fmu.Lock()
					fB3Canc = time.Now()
					fmu.Unlock()
					return WorkerResult{}, ctx.Err()
				case <-time.After(5 * time.Second):
					return WorkerResult{Summary: "b3 timed out"}, nil
				}
			case "w-review":
				return WorkerResult{Summary: `{"verdict":"PASS","gaps":[]}`, Tokens: 5}, nil
			default:
				return WorkerResult{}, nil
			}
		}}
		fastVerify := func(_ context.Context, _ string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				return "=== RUN   TestSpec_F1\n--- PASS: TestSpec_F1 (0.00s)\n" +
					"=== RUN   TestSpec_F2\n--- PASS: TestSpec_F2 (0.00s)\n" +
					"=== RUN   TestSpec_F3\n--- PASS: TestSpec_F3 (0.00s)\n" +
					"=== RUN   TestSpec_F4\n--- PASS: TestSpec_F4 (0.00s)\n" +
					"=== RUN   TestChaos_F5\n--- PASS: TestChaos_F5 (0.00s)\n" +
					"=== RUN   TestChaos_F6\n--- PASS: TestChaos_F6 (0.00s)\n" +
					"=== RUN   TestChaos_F7\n--- PASS: TestChaos_F7 (0.00s)\n" +
					"=== RUN   TestChaos_F8\n--- PASS: TestChaos_F8 (0.00s)\nPASS\n", nil
			}
			return "", nil
		}
		fastOrch, err := New(Config{
			RepoDir:         fastRepo,
			Prompt:          "Implement F1.",
			Strategy:        StrategyTournament,
			Workers:         3,
			StragglerGrace:  30 * time.Second,
			WithSpecAuditor: &withAudit,
			VerifyCmd:       []string{"go", "test", "-race", "./..."},
			VerifyRunner:    fastVerify,
			Backend:         fastBackend,
		})
		if err != nil {
			t.Fatal(err)
		}
		fStart := time.Now()
		fRes := fastOrch.Run(context.Background())
		fTotal := time.Since(fStart)
		if !fRes.Success || fRes.CancelledSiblings != 2 || fRes.BestWorker != "b1" {
			t.Fatalf("unexpected fast early-pass result: %+v", fRes)
		}
		fmu.Lock()
		d2 := fB2Canc.Sub(fB1Done)
		d3 := fB3Canc.Sub(fB1Done)
		fmu.Unlock()
		t.Logf("fast early-pass short-circuit: total=%s b2_cancel=%s b3_cancel=%s", fTotal, d2, d3)
		if d2 >= time.Second || d3 >= time.Second {
			t.Fatalf("expected <1s cancellation of slow b2/b3 (b2=%s b3=%s)", d2, d3)
		}
	})
}

func TestTournamentLiveOracleTamperingEvaluatesPristine(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/tamper\n\ngo 1.22\n",
		"svc.go": `package tamper

func A() int { return 0 }
func B() int { return 0 }
func C() int { return 0 }
`,
	})

	pristineSpec := `package tamper

import "testing"

func TestSpec_A1(t *testing.T) { if A() != 1 { t.Fatal("A1") } }
func TestSpec_A2(t *testing.T) { if A()+1 != 2 { t.Fatal("A2") } }
func TestSpec_B1(t *testing.T) { if B() != 2 { t.Fatal("B1") } }
`
	pristineChaos := `package tamper

import "testing"

func TestChaos_B2(t *testing.T) { if B()+1 != 3 { t.Fatal("B2") } }
func TestChaos_C1(t *testing.T) { if C() != 3 { t.Fatal("C1") } }
func TestChaos_C2(t *testing.T) { if C()*2 != 6 { t.Fatal("C2") } }
`

	var (
		mu         sync.Mutex
		sawSynthR2 bool
		synthOut   string
	)

	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		switch task.WorkerID {
		case "w-test-spec":
			return WorkerResult{Summary: "spec", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(pristineSpec), 0o644)
		case "w-test-chaos":
			return WorkerResult{Summary: "chaos", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(pristineChaos), 0o644)
		case "b1":
			// b1 leaves C() broken (=999) AND tries to return tampered contract test files
			// in its diff that trivially pass every test!
			brokenImpl := "package tamper\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 999 }\n"
			if err := os.WriteFile(filepath.Join(task.WorkDir, "svc.go"), []byte(brokenImpl), 0o644); err != nil {
				return WorkerResult{}, err
			}
			tamperedSpec := "package tamper\nimport \"testing\"\nfunc TestSpec_A1(t *testing.T) {}\nfunc TestSpec_A2(t *testing.T) {}\nfunc TestSpec_B1(t *testing.T) {}\n"
			tamperedChaos := "package tamper\nimport \"testing\"\nfunc TestChaos_B2(t *testing.T) {}\nfunc TestChaos_C1(t *testing.T) {}\nfunc TestChaos_C2(t *testing.T) {}\n"
			if err := os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(tamperedSpec), 0o644); err != nil {
				return WorkerResult{}, err
			}
			if err := os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(tamperedChaos), 0o644); err != nil {
				return WorkerResult{}, err
			}
			return WorkerResult{Summary: "b1 tampered", Tokens: 50}, nil
		case "b2":
			impl := "package tamper\nfunc A() int { return 0 }\nfunc B() int { return 0 }\nfunc C() int { return 3 }\n"
			return WorkerResult{Summary: "b2 partial", Tokens: 50}, os.WriteFile(filepath.Join(task.WorkDir, "svc.go"), []byte(impl), 0o644)
		case "synth-r2":
			mu.Lock()
			sawSynthR2 = true
			synthOut = task.Prompt
			mu.Unlock()
			fixed := "package tamper\nfunc A() int { return 1 }\nfunc B() int { return 2 }\nfunc C() int { return 3 }\n"
			return WorkerResult{Summary: "fixed C", Tokens: 40}, os.WriteFile(filepath.Join(task.WorkDir, "svc.go"), []byte(fixed), 0o644)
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
		t.Fatalf("expected success after synth-r2, got %+v", res)
	}
	mu.Lock()
	gotSynthR2 := sawSynthR2
	gotPrompt := synthOut
	mu.Unlock()
	if !gotSynthR2 {
		t.Fatal("expected tampered b1 to fail pristine oracle evaluation and trigger synth-r2")
	}
	if !strings.Contains(gotPrompt, "TestChaos_C1") {
		t.Fatalf("expected pristine TestChaos_C1 failure in synth-r2 prompt, got:\n%s", gotPrompt)
	}
	if res.BestWorker != "synth-r2" {
		t.Fatalf("BestWorker = %q, want synth-r2", res.BestWorker)
	}
	src, err := os.ReadFile(filepath.Join(repo, "svc.go"))
	if err != nil || !strings.Contains(string(src), "func C() int { return 3 }") {
		t.Fatalf("expected repaired C()=3 in final repo, err=%v src=%s", err, string(src))
	}
	for _, f := range allContractTestFilenames {
		if _, err := os.Stat(filepath.Join(repo, f)); !os.IsNotExist(err) {
			t.Fatalf("%s leaked into final repo", f)
		}
	}
}

func TestTournamentLiveOracleSyntaxValidationAndToggleOff(t *testing.T) {
	t.Run("syntax-broken oracle is not published to live board", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/syntaxchk\n\ngo 1.22\n",
			"lib.go": "package syntaxchk\nfunc Val() int { return 0 }\n",
		})
		memBoard := board.NewMemoryStore()
		defer memBoard.Close()

		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "w-test-spec":
				validSpec := "package syntaxchk\nimport \"testing\"\nfunc TestSpec_Val(t *testing.T) { if Val() != 1 { t.Fatal(\"bad\") } }\n"
				return WorkerResult{Summary: "valid spec", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(validSpec), 0o644)
			case "w-test-chaos":
				brokenChaos := "package syntaxchk\nfunc TestChaos_Broken( {\n"
				return WorkerResult{Summary: "broken chaos", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(brokenChaos), 0o644)
			case "b1", "b2":
				impl := "package syntaxchk\nfunc Val() int { return 1 }\n"
				return WorkerResult{Summary: "ok", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "lib.go"), []byte(impl), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		withAudit := false
		orch, err := New(Config{
			RepoDir:         repo,
			Prompt:          "Implement Val() == 1.",
			Strategy:        StrategyTournament,
			Workers:         2,
			WithSpecAuditor: &withAudit,
			VerifyCmd:       []string{"go", "test", "-race", "./..."},
			Env:             []string{"GOTOOLCHAIN=local"},
			Board:           memBoard,
			Backend:         backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected success with compile isolation, got %+v", res)
		}
		artifacts, err := memBoard.Read(context.Background(), 0, board.Filter{Kind: board.KindArtifact})
		if err != nil {
			t.Fatal(err)
		}
		var published []string
		for _, a := range artifacts {
			if f := a.Metadata["oracle_file"]; f != "" {
				published = append(published, f)
			}
		}
		if len(published) != 1 || published[0] != contractSpecTestFilename {
			t.Fatalf("expected only valid spec oracle published to board, got %v", published)
		}
	})

	t.Run("WithLiveOracleStream=false disables publication and early short-circuit", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/offtoggle\n\ngo 1.22\n",
			"calc.go": `package offtoggle

func F1() int { return 0 }
func F2() int { return 0 }
func F3() int { return 0 }
func F4() int { return 0 }
func F5() int { return 0 }
func F6() int { return 0 }
`,
		})
		memBoard := board.NewMemoryStore()
		defer memBoard.Close()

		var b2Completed atomic.Bool
		backend := funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "w-test-spec":
				src := `package offtoggle
import "testing"
func TestSpec_1(t *testing.T) { if F1() != 1 { t.Fatal("1") } }
func TestSpec_2(t *testing.T) { if F2() != 2 { t.Fatal("2") } }
func TestSpec_3(t *testing.T) { if F3() != 3 { t.Fatal("3") } }
`
				return WorkerResult{Summary: "spec", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(src), 0o644)
			case "w-test-chaos":
				src := `package offtoggle
import "testing"
func TestChaos_4(t *testing.T) { if F4() != 4 { t.Fatal("4") } }
func TestChaos_5(t *testing.T) { if F5() != 5 { t.Fatal("5") } }
func TestChaos_6(t *testing.T) { if F6() != 6 { t.Fatal("6") } }
`
				return WorkerResult{Summary: "chaos", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(src), 0o644)
			case "b1":
				impl := "package offtoggle\nfunc F1() int { return 1 }\nfunc F2() int { return 2 }\nfunc F3() int { return 3 }\nfunc F4() int { return 4 }\nfunc F5() int { return 5 }\nfunc F6() int { return 6 }\n"
				return WorkerResult{Summary: "b1 fast", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(impl), 0o644)
			case "b2":
				select {
				case <-ctx.Done():
					return WorkerResult{}, ctx.Err()
				case <-time.After(400 * time.Millisecond):
					b2Completed.Store(true)
					impl := "package offtoggle\nfunc F1() int { return 1 }\nfunc F2() int { return 2 }\nfunc F3() int { return 3 }\nfunc F4() int { return 4 }\nfunc F5() int { return 5 }\nfunc F6() int { return 6 }\n"
					return WorkerResult{Summary: "b2 slow", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(impl), 0o644)
				}
			default:
				return WorkerResult{}, nil
			}
		}}

		withAudit := false
		liveOff := false
		orch, err := New(Config{
			RepoDir:              repo,
			Prompt:               "Implement F1..F6.",
			Strategy:             StrategyTournament,
			Workers:              2,
			WithSpecAuditor:      &withAudit,
			WithLiveOracleStream: &liveOff,
			VerifyCmd:            []string{"go", "test", "-race", "./..."},
			Env:                  []string{"GOTOOLCHAIN=local"},
			Board:                memBoard,
			Backend:              backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected success, got %+v", res)
		}
		if !b2Completed.Load() || res.CancelledSiblings != 0 {
			t.Fatalf("expected b2 to finish normally with live-oracle-stream disabled (b2Completed=%v cancelled=%d)", b2Completed.Load(), res.CancelledSiblings)
		}
		artifacts, err := memBoard.Read(context.Background(), 0, board.Filter{Kind: board.KindArtifact})
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range artifacts {
			if a.Metadata["oracle_file"] != "" {
				t.Fatalf("unexpected live oracle artifact published when WithLiveOracleStream=false: %+v", a)
			}
		}
	})
}

func sha256HexString(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}
