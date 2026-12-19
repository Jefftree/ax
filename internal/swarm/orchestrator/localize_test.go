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
	"reflect"
	"strings"
	"sync"
	"testing"
)

func TestExtractCulpritFiles(t *testing.T) {
	repoFiles := []string{
		"conn.go",
		"flow.go",
		"mux.go",
		"helper.go",
		"internal/wire/codec.go",
		"swarm_contract_spec_test.go",
		"conn_test.go",
	}

	t.Run("compiler errors", func(t *testing.T) {
		out := `# example.com/pkg [example.com/pkg.test]
./conn.go:233:14: undefined: writeFrame
./internal/wire/codec.go:42:3: cannot use v (variable of type int) as uint32 value
./swarm_contract_spec_test.go:19:5: undefined: MissingFn
./conn.go:250:2: declared and not used: n
FAIL	example.com/pkg [build failed]
`
		got := ExtractCulpritFiles(out, repoFiles)
		want := []string{"conn.go", "internal/wire/codec.go"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("ExtractCulpritFiles(compiler) = %v, want %v", got, want)
		}
	})

	t.Run("panic stack excludes stdlib and module cache", func(t *testing.T) {
		out := `=== RUN   TestStreamReset
panic: runtime error: invalid memory address or nil pointer dereference
[signal SIGSEGV: segmentation violation code=0x1 addr=0x0 pc=0x512340]

goroutine 22 [running]:
net.(*TCPConn).Read(0xc000100000, {0xc000200000, 1024, 1024})
	/usr/local/go/src/net/conn.go:100 +0x80
runtime.gopanic({0x600000, 0x700000})
	/usr/local/go/src/runtime/panic.go:770 +0x132
github.com/ext/dep.Helper(...)
	/root/go/pkg/mod/github.com/ext/dep@v1.0.0/flow.go:88 +0x20
example.com/pkg.(*Mux).dispatch(0xc0000b0000)
	/tmp/ax-wt-9876/mux.go:142 +0x110
example.com/pkg.(*Conn).readLoop(0xc0000a0000)
	/tmp/ax-wt-9876/conn.go:233 +0x64
example.com/pkg.TestStreamReset(0xc0000c0000)
	/tmp/ax-wt-9876/swarm_contract_chaos_test.go:55 +0x90
`
		got := ExtractCulpritFiles(out, repoFiles)
		want := []string{"mux.go", "conn.go"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("ExtractCulpritFiles(panic) = %v, want %v", got, want)
		}
	})

	t.Run("WARNING DATA RACE extracts both stacks and excludes test files", func(t *testing.T) {
		out := `=== RUN   TestConcurrentWindow
==================
WARNING: DATA RACE
Write at 0x00c00012a010 by goroutine 8:
  example.com/pkg.(*Flow).Consume()
      /workspace/flow.go:89 +0x58
  example.com/pkg.(*Conn).Send()
      /workspace/conn.go:142 +0x88

Previous read at 0x00c00012a010 by goroutine 9:
  example.com/pkg.(*Conn).Available()
      /workspace/conn.go:175 +0x40
  example.com/pkg.TestConcurrentWindow.func1()
      /workspace/swarm_contract_chaos_test.go:120 +0x3c

Goroutine 8 (running) created at:
  example.com/pkg.TestConcurrentWindow()
      /workspace/swarm_contract_chaos_test.go:115 +0x110
==================
--- FAIL: TestConcurrentWindow (0.04s)
    testing.go:1399: race detected during execution of test
`
		got := ExtractCulpritFiles(out, repoFiles)
		want := []string{"flow.go", "conn.go"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("ExtractCulpritFiles(race) = %v, want %v", got, want)
		}
	})

	t.Run("FAIL block keeps failing files and ignores PASS block logs", func(t *testing.T) {
		out := `=== RUN   TestPassing
    helper.go:12: harmless debug log
--- PASS: TestPassing (0.00s)
    helper.go:18: trailing pass log
=== RUN   TestFailing
    conn.go:77: unexpected state transition
--- FAIL: TestFailing (0.01s)
    swarm_contract_spec_test.go:90: expected ok
    flow.go:45: window underflow
FAIL
`
		got := ExtractCulpritFiles(out, repoFiles)
		want := []string{"conn.go", "flow.go"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("ExtractCulpritFiles(fail/pass) = %v, want %v", got, want)
		}
	})

	t.Run("longest suffix match disambiguates nested vs root file", func(t *testing.T) {
		nestedRepo := []string{"conn.go", "pkg/wire/conn.go"}
		out := `panic: boom
goroutine 1 [running]:
example.com/pkg/wire.Read()
	/tmp/wt/pkg/wire/conn.go:19 +0x12
`
		got := ExtractCulpritFiles(out, nestedRepo)
		want := []string{"pkg/wire/conn.go"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("ExtractCulpritFiles(nested) = %v, want %v", got, want)
		}
	})
}

func TestFilterUnifiedDiffByFiles(t *testing.T) {
	multiDiff := strings.Join([]string{
		"diff --git a/unrelated.go b/unrelated.go",
		"index 111..222 100644",
		"--- a/unrelated.go",
		"+++ b/unrelated.go",
		"@@ -1,2 +1,3 @@",
		" package demo",
		"+// " + strings.Repeat("noise", 200),
		"diff --git a/flow.go b/flow.go",
		"index 333..444 100644",
		"--- a/flow.go",
		"+++ b/flow.go",
		"@@ -10,2 +10,3 @@",
		" func FlowFix() {",
		"+    return flowFixed()",
		" }",
		"diff --git a/conn.go b/conn.go",
		"index 555..666 100644",
		"--- a/conn.go",
		"+++ b/conn.go",
		"@@ -20,2 +20,3 @@",
		" func ConnFix() {",
		"+    return connFixed()",
		" }",
	}, "\n")

	t.Run("extracts culprit hunks in culprit priority order and drops unrelated files", func(t *testing.T) {
		got := FilterUnifiedDiffByFiles(multiDiff, []string{"conn.go", "flow.go"}, 4096)
		if strings.Contains(got, "unrelated.go") || strings.Contains(got, "noisenoise") {
			t.Fatalf("expected unrelated.go excluded from filtered diff, got:\n%s", got)
		}
		connIdx := strings.Index(got, "diff --git a/conn.go b/conn.go")
		flowIdx := strings.Index(got, "diff --git a/flow.go b/flow.go")
		if connIdx < 0 || flowIdx < 0 {
			t.Fatalf("expected both conn.go and flow.go hunks, got:\n%s", got)
		}
		if connIdx >= flowIdx {
			t.Fatalf("expected conn.go prioritized ahead of flow.go, got:\n%s", got)
		}
		if len(got) >= len(multiDiff)/2 {
			t.Fatalf("expected significant size reduction, got %d bytes vs %d full bytes", len(got), len(multiDiff))
		}
	})

	t.Run("truncates prioritized culprit hunks to maxBytes", func(t *testing.T) {
		got := FilterUnifiedDiffByFiles(multiDiff, []string{"conn.go", "flow.go"}, 120)
		if !strings.HasPrefix(got, "diff --git a/conn.go b/conn.go") {
			t.Fatalf("expected conn.go kept first under tight budget, got:\n%s", got)
		}
		if !strings.HasSuffix(got, "... (truncated)") {
			t.Fatalf("expected truncation marker, got:\n%s", got)
		}
	})

	t.Run("falls back to full truncated diff when files empty or unmatched", func(t *testing.T) {
		emptyRes := FilterUnifiedDiffByFiles(multiDiff, nil, 250)
		if !strings.HasPrefix(emptyRes, "diff --git a/unrelated.go") || !strings.HasSuffix(emptyRes, "... (truncated)") {
			t.Fatalf("expected fallback truncated diff for empty files, got:\n%s", emptyRes)
		}
		unmatchedRes := FilterUnifiedDiffByFiles(multiDiff, []string{"missing.go"}, 250)
		if unmatchedRes != emptyRes {
			t.Fatalf("expected identical fallback for unmatched files, got:\n%s\nwant:\n%s", unmatchedRes, emptyRes)
		}
	})
}

func TestTournamentPromptsHighlightCulpritsAndFilterSiblingDiffs(t *testing.T) {
	siblingDiff := strings.Join([]string{
		"diff --git a/unrelated.go b/unrelated.go",
		"--- a/unrelated.go",
		"+++ b/unrelated.go",
		"@@ -1 +1,2 @@",
		" package demo",
		"+func UnrelatedNoise() {}",
		"diff --git a/conn.go b/conn.go",
		"--- a/conn.go",
		"+++ b/conn.go",
		"@@ -1 +1,2 @@",
		" package demo",
		"+func ConnFixed() bool { return true }",
	}, "\n")

	best := tournamentCandidate{
		worker: "b1",
		matrix: testMatrix{
			compiles:    true,
			passCount:   4,
			totalCount:  5,
			failedTests: []string{"TestConnReset"},
			output:      "--- FAIL: TestConnReset (0.01s)\n    conn.go:42: reset failed\n",
		},
	}
	hints := []crossPollinationHint{{
		worker:      "b2",
		solvedTests: []string{"TestConnReset"},
		patch:       siblingDiff,
	}}
	culprits := []string{"conn.go", "flow.go"}

	synthPrompt := buildTournamentSynthPrompt("spec", 2, best, hints, culprits, "", []string{"swarm_contract_spec_test.go"})
	wantCulpritLine := "Culprit files referenced in failing tests/traces: [conn.go, flow.go]"
	if !strings.Contains(synthPrompt, wantCulpritLine) {
		t.Fatalf("synth prompt missing culprit highlight %q:\n%s", wantCulpritLine, synthPrompt)
	}
	if !strings.Contains(synthPrompt, "ConnFixed") {
		t.Fatalf("synth prompt missing culprit sibling hunk:\n%s", synthPrompt)
	}
	if strings.Contains(synthPrompt, "UnrelatedNoise") {
		t.Fatalf("synth prompt leaked unrelated sibling hunk:\n%s", synthPrompt)
	}

	escPrompt := buildTournamentEscalationPrompt("spec", best, hints, culprits, "", []string{"swarm_contract_spec_test.go"})
	if !strings.Contains(escPrompt, wantCulpritLine) {
		t.Fatalf("escalation prompt missing culprit highlight %q:\n%s", wantCulpritLine, escPrompt)
	}
	if !strings.Contains(escPrompt, "ConnFixed") || strings.Contains(escPrompt, "UnrelatedNoise") {
		t.Fatalf("escalation prompt did not localize sibling diff:\n%s", escPrompt)
	}
}

func TestTournamentSynthR2FailureLocalization(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/loc\n\ngo 1.22\n",
		"api.go": "package loc\n\nfunc OK() int { return 0 }\nfunc Reset() int { return 0 }\n",
	})

	var (
		mu          sync.Mutex
		synthPrompt string
	)
	withTW := true
	dual := false
	withSA := false
	liveOracle := false
	orch, err := New(Config{
		RepoDir:              repo,
		Prompt:               "Implement OK() == 1 and Reset() == 2.",
		Strategy:             StrategyTournament,
		Workers:              2,
		WithTestWriter:       &withTW,
		WithDualTestOracle:   &dual,
		WithSpecAuditor:      &withSA,
		WithLiveOracleStream: &liveOracle,
		Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "w-test":
				src := `package loc
import "testing"
func TestOK(t *testing.T) { if OK() != 1 { t.Fatal("OK") } }
func TestReset(t *testing.T) { if Reset() != 2 { t.Fatal("Reset") } }
`
				return WorkerResult{Summary: "tests"}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(src), 0o644)
			case "b1":
				// Creates new file conn.go that panics in Reset(), passing TestOK (1/2) to become Round-1 winner.
				if err := os.WriteFile(filepath.Join(task.WorkDir, "api.go"), []byte("package loc\n\nfunc OK() int { return 1 }\nfunc Reset() int { return resetConn() }\n"), 0o644); err != nil {
					return WorkerResult{}, err
				}
				return WorkerResult{Summary: "b1"}, os.WriteFile(filepath.Join(task.WorkDir, "conn.go"), []byte("package loc\n\nfunc resetConn() int { panic(\"conn reset nil\") }\n"), 0o644)
			case "b2":
				// Passes TestReset (1/2) and also touches unrelated.go; only conn.go hunk should be passed to synth-r2.
				if err := os.WriteFile(filepath.Join(task.WorkDir, "api.go"), []byte("package loc\n\nfunc OK() int { return 0 }\nfunc Reset() int { return resetConn() }\n"), 0o644); err != nil {
					return WorkerResult{}, err
				}
				if err := os.WriteFile(filepath.Join(task.WorkDir, "conn.go"), []byte("package loc\n\nfunc resetConn() int { return 2 }\n"), 0o644); err != nil {
					return WorkerResult{}, err
				}
				return WorkerResult{Summary: "b2"}, os.WriteFile(filepath.Join(task.WorkDir, "unrelated.go"), []byte("package loc\n\nconst unrelatedSiblingMarker = 99999\n"), 0o644)
			case "synth-r2":
				mu.Lock()
				synthPrompt = task.Prompt
				mu.Unlock()
				return WorkerResult{Summary: "fixed"}, os.WriteFile(filepath.Join(task.WorkDir, "conn.go"), []byte("package loc\n\nfunc resetConn() int { return 2 }\n"), 0o644)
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
		t.Fatalf("expected synth-r2 1.0 win, got %+v", res)
	}
	mu.Lock()
	gotPrompt := synthPrompt
	mu.Unlock()
	if !strings.Contains(gotPrompt, "Culprit files referenced in failing tests/traces: [conn.go") {
		t.Fatalf("expected synth-r2 prompt to highlight conn.go culprit, got:\n%s", gotPrompt)
	}
	if !strings.Contains(gotPrompt, "func resetConn() int { return 2 }") {
		t.Fatalf("expected synth-r2 prompt to contain b2 conn.go hunk, got:\n%s", gotPrompt)
	}
	if strings.Contains(gotPrompt, "unrelatedSiblingMarker") {
		t.Fatalf("expected synth-r2 prompt to filter out unrelated.go sibling hunk, got:\n%s", gotPrompt)
	}
}
