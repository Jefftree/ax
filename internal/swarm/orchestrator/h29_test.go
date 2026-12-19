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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/board"
)

func TestH29SplitOracleTrainValBlindChaos(t *testing.T) {
	t.Run("dual oracle publishes only w-test-spec live, keeps w-test-chaos blind in Phase 1, and surfaces chaos failures to synth-r2", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/splitval\n\ngo 1.22\n",
			"kv.go": `package splitval

func Get(k string) int { return 0 }
func ChaosEdge() int { return 0 }
`,
		})

		specSrc := `package splitval

import "testing"

func TestSpec_Get1(t *testing.T) { if Get("a") != 1 { t.Fatal("Get a") } }
func TestSpec_Get2(t *testing.T) { if Get("b") != 2 { t.Fatal("Get b") } }
func TestSpec_Get3(t *testing.T) { if Get("c") != 3 { t.Fatal("Get c") } }
func TestSpec_Get4(t *testing.T) { if Get("d") != 4 { t.Fatal("Get d") } }
func TestSpec_Get5(t *testing.T) { if Get("e") != 5 { t.Fatal("Get e") } }
func TestSpec_Get6(t *testing.T) { if Get("f") != 6 { t.Fatal("Get f") } }
`
		chaosSrc := `package splitval

import "testing"

func TestChaos_Edge1(t *testing.T) { if ChaosEdge() != 42 { t.Fatal("chaos edge 1") } }
func TestChaos_Edge2(t *testing.T) { if ChaosEdge()+1 != 43 { t.Fatal("chaos edge 2") } }
`

		memBoard := board.NewMemoryStore()
		defer memBoard.Close()

		var (
			mu                  sync.Mutex
			sawSynthR2          bool
			synthR2Prompt       string
			synthHasChaosFile   bool
			b1SawSpecArtifact   bool
			b1SawChaosArtifact  bool
			chaosPromptCaptured string
		)

		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "w-test-spec":
				return WorkerResult{Summary: "spec", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
			case "w-test-chaos":
				mu.Lock()
				chaosPromptCaptured = task.Prompt
				mu.Unlock()
				return WorkerResult{Summary: "chaos", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
			case "b1":
				// Wait for w-test-spec artifact AND held-out chaos finding to appear mid-Phase-1.
				deadline := time.Now().Add(5 * time.Second)
				for time.Now().Before(deadline) {
					entries, _ := memBoard.Read(context.Background(), 0, board.Filter{})
					specPub := false
					chaosLogged := false
					for _, e := range entries {
						if e.Kind == board.KindArtifact && e.Metadata[liveOracleFileMetaKey] == contractSpecTestFilename {
							specPub = true
						}
						if e.Kind == board.KindArtifact && e.Metadata[liveOracleFileMetaKey] == contractChaosTestFilename {
							mu.Lock()
							b1SawChaosArtifact = true
							mu.Unlock()
						}
						if e.Kind == board.KindFinding && strings.Contains(e.Body, "held-out chaos oracle validated") {
							chaosLogged = true
						}
					}
					if specPub && chaosLogged {
						mu.Lock()
						b1SawSpecArtifact = true
						mu.Unlock()
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
				// b1 overfits ONLY the visible w-test-spec tests and leaves ChaosEdge() broken!
				overfitImpl := `package splitval

func Get(k string) int {
	switch k {
	case "a": return 1
	case "b": return 2
	case "c": return 3
	case "d": return 4
	case "e": return 5
	case "f": return 6
	}
	return 0
}
func ChaosEdge() int { return 0 }
`
				return WorkerResult{Summary: "b1 spec-only", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "kv.go"), []byte(overfitImpl), 0o644)
			case "b2":
				impl := "package splitval\nfunc Get(k string) int { return 0 }\nfunc ChaosEdge() int { return 0 }\n"
				return WorkerResult{Summary: "b2", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "kv.go"), []byte(impl), 0o644)
			case "synth-r2":
				_, statErr := os.Stat(filepath.Join(task.WorkDir, contractChaosTestFilename))
				mu.Lock()
				sawSynthR2 = true
				synthR2Prompt = task.Prompt
				synthHasChaosFile = statErr == nil
				mu.Unlock()
				fixed := `package splitval

func Get(k string) int {
	switch k {
	case "a": return 1
	case "b": return 2
	case "c": return 3
	case "d": return 4
	case "e": return 5
	case "f": return 6
	}
	return 0
}
func ChaosEdge() int { return 42 }
`
				return WorkerResult{Summary: "synth-r2 fixed chaos", Tokens: 30}, os.WriteFile(filepath.Join(task.WorkDir, "kv.go"), []byte(fixed), 0o644)
			default:
				return WorkerResult{}, nil
			}
		}}

		withAudit := false
		orch, err := New(Config{
			RepoDir:         repo,
			Prompt:          "Implement Get and ChaosEdge.",
			Strategy:        StrategyTournament,
			Workers:         2,
			Rounds:          2,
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
			t.Fatalf("expected success after synth-r2, got %+v", res)
		}
		if res.BestWorker != "synth-r2" || res.BestScore != 1.0 {
			t.Fatalf("expected synth-r2 to fix blind chaos failure, got %+v", res)
		}

		mu.Lock()
		gotSpecArt := b1SawSpecArtifact
		gotChaosArt := b1SawChaosArtifact
		gotSynth := sawSynthR2
		gotSynthPrompt := synthR2Prompt
		gotSynthHasChaos := synthHasChaosFile
		gotChaosPrompt := chaosPromptCaptured
		mu.Unlock()

		if !gotSpecArt {
			t.Fatal("expected b1 to see live w-test-spec KindArtifact mid-Phase-1")
		}
		if gotChaosArt {
			t.Fatal("held-out w-test-chaos MUST NOT be published as a live KindArtifact during Phase 1")
		}
		if !strings.Contains(gotChaosPrompt, "HELD-OUT BLIND VALIDATION ORACLE") {
			t.Fatalf("expected w-test-chaos prompt to note held-out blind validation role")
		}
		if !gotSynth {
			t.Fatal("expected synth-r2 to run when b1 fails blind w-test-chaos")
		}
		if !gotSynthHasChaos {
			t.Fatal("expected swarm_contract_chaos_test.go installed in synth-r2 workspace")
		}
		if !strings.Contains(gotSynthPrompt, "TestChaos_Edge1") || !strings.Contains(gotSynthPrompt, contractChaosTestFilename) {
			t.Fatalf("expected blind chaos failures in synth-r2 prompt, got:\n%s", gotSynthPrompt)
		}

		// Verify board entries: ZERO KindArtifact or oracle_file metadata for w-test-chaos.
		allEntries, err := memBoard.Read(context.Background(), 0, board.Filter{})
		if err != nil {
			t.Fatal(err)
		}
		specArtifacts := 0
		for _, e := range allEntries {
			if e.Metadata[liveOracleFileMetaKey] == contractChaosTestFilename {
				t.Fatalf("board entry leaked oracle_file metadata for blind chaos oracle: %+v", e)
			}
			if e.Kind == board.KindArtifact && e.Metadata[liveOracleFileMetaKey] == contractSpecTestFilename {
				specArtifacts++
			}
		}
		if specArtifacts != 1 {
			t.Fatalf("expected exactly 1 live oracle artifact (w-test-spec), got %d", specArtifacts)
		}
		for _, f := range allContractTestFilenames {
			if _, err := os.Stat(filepath.Join(repo, f)); !os.IsNotExist(err) {
				t.Fatalf("%s leaked into final repo", f)
			}
		}
	})

	t.Run("DualTestOracle=false keeps single w-test live oracle publication unchanged", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod":  "module example.com/singleoracle\n\ngo 1.22\n",
			"calc.go": "package singleoracle\nfunc F() int { return 0 }\n",
		})
		memBoard := board.NewMemoryStore()
		defer memBoard.Close()

		dualOff := false
		withAudit := false
		singleSrc := "package singleoracle\nimport \"testing\"\nfunc TestContract_F(t *testing.T) { if F() != 1 { t.Fatal(\"bad\") } }\n"
		orch, err := New(Config{
			RepoDir:            repo,
			Prompt:             "Implement F()=1.",
			Strategy:           StrategyTournament,
			Workers:            2,
			WithDualTestOracle: &dualOff,
			WithSpecAuditor:    &withAudit,
			VerifyCmd:          []string{"go", "test", "./..."},
			Env:                []string{"GOTOOLCHAIN=local"},
			Board:              memBoard,
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test":
					return WorkerResult{Summary: "single oracle"}, os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(singleSrc), 0o644)
				case "b1", "b2":
					return WorkerResult{Summary: task.WorkerID}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package singleoracle\nfunc F() int { return 1 }\n"), 0o644)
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
		artifacts, err := memBoard.Read(context.Background(), 0, board.Filter{Kind: board.KindArtifact})
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, a := range artifacts {
			if a.Metadata[liveOracleFileMetaKey] == contractTestFilename {
				found = true
			}
		}
		if !found {
			t.Fatalf("expected single w-test oracle %s published as KindArtifact when DualTestOracle=false", contractTestFilename)
		}
	})
}

func TestH29ProtectHigherTierBuilderAndTieBreak(t *testing.T) {
	makeSpecAndChaos := func(pkg string) (string, string) {
		var spec, chaos strings.Builder
		fmt.Fprintf(&spec, "package %s\nimport \"testing\"\n", pkg)
		for i := 1; i <= 6; i++ {
			fmt.Fprintf(&spec, "func TestSpec_%d(t *testing.T) { if F() != 1 { t.Fatalf(\"spec %d\") } }\n", i, i)
		}
		fmt.Fprintf(&chaos, "package %s\nimport \"testing\"\n", pkg)
		for i := 1; i <= 3; i++ {
			fmt.Fprintf(&chaos, "func TestChaos_%d(t *testing.T) { if F() != 1 { t.Fatalf(\"chaos %d\") } }\n", i, i)
		}
		return spec.String(), chaos.String()
	}
	allPassOut := func() string {
		var sb strings.Builder
		for i := 1; i <= 6; i++ {
			fmt.Fprintf(&sb, "=== RUN   TestSpec_%d\n--- PASS: TestSpec_%d (0.00s)\n", i, i)
		}
		for i := 1; i <= 3; i++ {
			fmt.Fprintf(&sb, "=== RUN   TestChaos_%d\n--- PASS: TestChaos_%d (0.00s)\n", i, i)
		}
		sb.WriteString("PASS\n")
		return sb.String()
	}

	t.Run("LOW b1 passing 100% does NOT early-cancel running MEDIUM b3 on Rounds>=2, and b3 wins 100%-pass tie", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod":  "module example.com/protectb3\n\ngo 1.22\n",
			"calc.go": "package protectb3\nfunc F() int { return 0 }\n",
		})
		specSrc, chaosSrc := makeSpecAndChaos("protectb3")
		memBoard := board.NewMemoryStore()
		defer memBoard.Close()

		var (
			b1EvalDone  = make(chan struct{})
			b1EvalOnce  sync.Once
			b3Completed atomic.Bool
			b3Cancelled atomic.Bool
		)
		fastVerify := func(_ context.Context, dir string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				data, _ := os.ReadFile(filepath.Join(dir, "calc.go"))
				if strings.Contains(string(data), "// impl-b1") {
					b1EvalOnce.Do(func() { close(b1EvalDone) })
				}
				return allPassOut(), nil
			}
			return "", nil
		}

		withAudit := false
		orch, err := New(Config{
			RepoDir:             repo,
			Prompt:              "Implement F() == 1.",
			Strategy:            StrategyTournament,
			Workers:             3,
			Rounds:              2,
			ModelCoordinator:    "gemini-3-flash-preview",
			ModelWorker:         "gemini-3-flash-preview",
			ThinkingLevel:       "MEDIUM",
			ThinkingLevelWorker: "LOW",
			StragglerGrace:      30 * time.Second,
			WithSpecAuditor:     &withAudit,
			VerifyCmd:           []string{"go", "test", "-race", "./..."},
			VerifyRunner:        fastVerify,
			Board:               memBoard,
			Backend: funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test-spec":
					return WorkerResult{Summary: "spec"}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
				case "w-test-chaos":
					return WorkerResult{Summary: "chaos"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
				case "b1":
					return WorkerResult{Summary: "b1 low fast"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package protectb3\n// impl-b1\nfunc F() int { return 1 }\n"), 0o644)
				case "b2":
					select {
					case <-ctx.Done():
						return WorkerResult{}, ctx.Err()
					case <-time.After(3 * time.Second):
						return WorkerResult{Summary: "b2 slow"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package protectb3\n// impl-b2\nfunc F() int { return 1 }\n"), 0o644)
					}
				case "b3":
					// Wait until b1 has already been evaluated as 100%-passing, plus 150ms.
					select {
					case <-b1EvalDone:
					case <-ctx.Done():
						b3Cancelled.Store(true)
						return WorkerResult{}, ctx.Err()
					}
					select {
					case <-ctx.Done():
						b3Cancelled.Store(true)
						return WorkerResult{}, ctx.Err()
					case <-time.After(150 * time.Millisecond):
						b3Completed.Store(true)
						return WorkerResult{Summary: "b3 medium deeper"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package protectb3\n// impl-b3\nfunc F() int { return 1 }\n"), 0o644)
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
			t.Fatalf("expected tournament success, got %+v", res)
		}
		if b3Cancelled.Load() || !b3Completed.Load() {
			t.Fatalf("LOW b1 must NOT cancel running MEDIUM b3 on Rounds>=2 (b3Cancelled=%v b3Completed=%v)", b3Cancelled.Load(), b3Completed.Load())
		}
		// b3 (MEDIUM) ALSO passes 9/9 -> b3 cancels slow LOW b2 AND wins the 9/9 tie over LOW b1!
		if res.BestWorker != "b3" || res.BestScore != 1.0 {
			t.Fatalf("expected higher-tier MEDIUM b3 to win 100%%-pass tie over LOW b1, got %+v", res)
		}
		if res.CancelledSiblings != 1 {
			t.Fatalf("expected MEDIUM b3 early-pass to cancel slow LOW b2 (CancelledSiblings=1), got %d", res.CancelledSiblings)
		}
		finalSrc, err := os.ReadFile(filepath.Join(repo, "calc.go"))
		if err != nil || !strings.Contains(string(finalSrc), "// impl-b3") {
			t.Fatalf("expected b3 implementation in final repo, err=%v src=%s", err, string(finalSrc))
		}
	})

	t.Run("Rounds<=1 (light-tournament) still permits immediate LOW early-pass cancellation", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod":  "module example.com/lightcancel\n\ngo 1.22\n",
			"calc.go": "package lightcancel\nfunc F() int { return 0 }\n",
		})
		specSrc, chaosSrc := makeSpecAndChaos("lightcancel")
		fastVerify := func(_ context.Context, _ string, _ []string, argv []string) (string, error) {
			if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
				return allPassOut(), nil
			}
			return "", nil
		}
		withAudit := false
		orch, err := New(Config{
			RepoDir:             repo,
			Prompt:              "Implement F() == 1.",
			Strategy:            StrategyTournament,
			Workers:             3,
			Rounds:              1,
			ModelCoordinator:    "gemini-3-flash-preview",
			ModelWorker:         "gemini-3-flash-preview",
			ThinkingLevel:       "MEDIUM",
			ThinkingLevelWorker: "LOW",
			WithSpecAuditor:     &withAudit,
			VerifyCmd:           []string{"go", "test", "-race", "./..."},
			VerifyRunner:        fastVerify,
			Backend: funcBackend{fn: func(ctx context.Context, task WorkerTask) (WorkerResult, error) {
				switch task.WorkerID {
				case "w-test-spec":
					return WorkerResult{Summary: "spec"}, os.WriteFile(filepath.Join(task.WorkDir, contractSpecTestFilename), []byte(specSrc), 0o644)
				case "w-test-chaos":
					return WorkerResult{Summary: "chaos"}, os.WriteFile(filepath.Join(task.WorkDir, contractChaosTestFilename), []byte(chaosSrc), 0o644)
				case "b1":
					return WorkerResult{Summary: "b1"}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte("package lightcancel\nfunc F() int { return 1 }\n"), 0o644)
				case "b2", "b3":
					select {
					case <-ctx.Done():
						return WorkerResult{}, ctx.Err()
					case <-time.After(3 * time.Second):
						return WorkerResult{Summary: "slow"}, nil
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
		if !res.Success || res.BestWorker != "b1" || res.CancelledSiblings != 2 {
			t.Fatalf("expected immediate cancellation on Rounds=1, got %+v", res)
		}
	})

	t.Run("rankTournamentCandidates breaks equal-matrix ties in favor of higher-tier builder", func(t *testing.T) {
		tieMatrix := testMatrix{
			compiles:     true,
			testCompiles: true,
			testCmdOK:    true,
			vetOK:        true,
			passedTests:  map[string]bool{"TestA": true, "TestB": true},
			passCount:    2,
			totalCount:   2,
		}
		cands := []tournamentCandidate{
			{worker: "b1", order: 0, tier: builderSpecTier(tournamentBuilderSpec{thinkingLevel: "LOW", model: "gemini-3-flash-preview", agent: "fast"}), matrix: tieMatrix},
			{worker: "b2", order: 1, tier: builderSpecTier(tournamentBuilderSpec{thinkingLevel: "LOW", model: "gemini-3-flash-preview", agent: "fast"}), matrix: tieMatrix},
			{worker: "b3", order: 2, tier: builderSpecTier(tournamentBuilderSpec{thinkingLevel: "MEDIUM", model: "gemini-3-flash-preview", agent: "fast"}), matrix: tieMatrix},
		}
		rankTournamentCandidates(cands)
		if cands[0].worker != "b3" {
			t.Fatalf("expected MEDIUM b3 to win tie over LOW b1/b2, got order [%s, %s, %s]", cands[0].worker, cands[1].worker, cands[2].worker)
		}

		// Frontier model also beats flash on tie.
		heteroCands := []tournamentCandidate{
			{worker: "b1", order: 0, tier: builderSpecTier(tournamentBuilderSpec{thinkingLevel: "LOW", model: "gemini-3-flash-preview", agent: "fast"}), matrix: tieMatrix},
			{worker: "b3", order: 2, tier: builderSpecTier(tournamentBuilderSpec{thinkingLevel: "LOW", model: "gemini-4-carbon", agent: "fast"}), matrix: tieMatrix},
		}
		rankTournamentCandidates(heteroCands)
		if heteroCands[0].worker != "b3" {
			t.Fatalf("expected frontier gemini-4-carbon b3 to win tie over flash b1, got %s", heteroCands[0].worker)
		}
	})

	t.Run("tiered stragglerQuorum extends grace for running higher-tier builder", func(t *testing.T) {
		cancelled := make(chan time.Time, 1)
		q := newTieredStragglerQuorum(40*time.Millisecond, 140*time.Millisecond, 3, 1, 1, func() {
			cancelled <- time.Now()
		})
		defer q.stop()

		q.markAuxDone()
		start := time.Now()
		q.markBuilderDoneWithTier(true, false) // b1 LOW
		q.markBuilderDoneWithTier(true, false) // b2 LOW (quorum reached while b3 higher-tier still running)

		firedAt := <-cancelled
		elapsed := firedAt.Sub(start)
		if elapsed < 100*time.Millisecond {
			t.Fatalf("expected higher-tier grace (~140ms) instead of normal 40ms, fired in %v", elapsed)
		}
		if q.effectiveGrace() != 140*time.Millisecond {
			t.Fatalf("effectiveGrace = %v, want 140ms", q.effectiveGrace())
		}
	})
}

func TestH29SpeculativeOptUsesPrimaryThinkingLevel(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/specopt\n\ngo 1.22\n",
		"eng.go": "package specopt\n\nfunc Sum(xs []int) int {\n\ts := 0\n\tfor _, x := range xs {\n\t\ts += x\n\t}\n\treturn s\n}\n",
		"eng_test.go": `package specopt

import "testing"

func TestSum(t *testing.T) {
	if Sum([]int{1, 2, 3}) != 6 {
		t.Fatal("bad sum")
	}
}
`,
	})

	t.Run("optimization speculative workers receive MEDIUM (ThinkingLevel) while w-equiv stays LOW", func(t *testing.T) {
		var (
			mu         sync.Mutex
			seenLevels = make(map[string]string)
		)
		orch, err := New(Config{
			RepoDir:             repo,
			Prompt:              "Optimize Sum benchmark to achieve faster throughput (< 10ms).",
			Strategy:            StrategySpeculative,
			Workers:             3,
			Rounds:              1,
			ThinkingLevel:       "MEDIUM",
			ThinkingLevelWorker: "LOW",
			VerifyCmd:           []string{"go", "test", "./..."},
			Env:                 []string{"GOTOOLCHAIN=local"},
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				mu.Lock()
				seenLevels[task.WorkerID] = task.ThinkingLevel
				mu.Unlock()
				if task.WorkerID == "w-equiv" {
					src := "package specopt\nimport \"testing\"\nfunc TestEquiv(t *testing.T) { if Sum(nil) != 0 { t.Fatal(\"nil\") } }\n"
					return WorkerResult{Summary: "equiv"}, os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(src), 0o644)
				}
				return WorkerResult{Summary: task.WorkerID}, os.WriteFile(filepath.Join(task.WorkDir, "eng.go"),
					[]byte("package specopt\n\nfunc Sum(xs []int) int {\n\tvar s int\n\tfor i := 0; i < len(xs); i++ {\n\t\ts += xs[i]\n\t}\n\treturn s\n}\n"), 0o644)
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected speculative opt success, got %+v", res)
		}
		mu.Lock()
		defer mu.Unlock()
		for _, id := range []string{"spec-1", "spec-2", "spec-3"} {
			if seenLevels[id] != "MEDIUM" {
				t.Fatalf("%s ThinkingLevel = %q, want MEDIUM (all=%v)", id, seenLevels[id], seenLevels)
			}
		}
		if seenLevels["w-equiv"] != "LOW" {
			t.Fatalf("w-equiv ThinkingLevel = %q, want LOW", seenLevels["w-equiv"])
		}
	})

	t.Run("falls back cleanly to ThinkingLevelWorker when ThinkingLevel is empty", func(t *testing.T) {
		var (
			mu         sync.Mutex
			seenLevels = make(map[string]string)
		)
		noTW := false
		orch, err := New(Config{
			RepoDir:             repo,
			Prompt:              "Optimize Sum benchmark for lower latency.",
			Strategy:            StrategySpeculative,
			Workers:             2,
			Rounds:              1,
			ThinkingLevel:       "",
			ThinkingLevelWorker: "LOW",
			WithTestWriter:      &noTW,
			VerifyCmd:           []string{"go", "test", "./..."},
			Env:                 []string{"GOTOOLCHAIN=local"},
			Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
				mu.Lock()
				seenLevels[task.WorkerID] = task.ThinkingLevel
				mu.Unlock()
				return WorkerResult{Summary: task.WorkerID}, os.WriteFile(filepath.Join(task.WorkDir, "eng.go"),
					[]byte("package specopt\n\nfunc Sum(xs []int) int {\n\tvar s int\n\tfor _, x := range xs {\n\t\ts += x\n\t}\n\treturn s\n}\n"), 0o644)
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
		for _, id := range []string{"spec-1", "spec-2"} {
			if seenLevels[id] != "LOW" {
				t.Fatalf("%s ThinkingLevel = %q, want LOW fallback", id, seenLevels[id])
			}
		}
	})
}
