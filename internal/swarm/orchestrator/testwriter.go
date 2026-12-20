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
	"bytes"
	"context"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/fastagent"
	"github.com/google/ax/internal/swarm/gate"
)

const (
	contractTestFilename          = "swarm_contract_test.go"
	contractSpecTestFilename      = "swarm_contract_spec_test.go"
	contractChaosTestFilename     = "swarm_contract_chaos_test.go"
	DefaultDualTestWriterMaxTurns = 12
	maxContractRepairRounds       = 2
	maxRepairOutputBytes          = 8192
	immutableOraclePromptRule     = "NEVER edit swarm_contract*_test.go oracle files; they are immutable and any edits to them are stripped before verification."
)

var (
	allContractTestFilenames = []string{
		contractSpecTestFilename,
		contractChaosTestFilename,
		contractTestFilename,
	}
	contractTestCmd = []string{"go", "test", "-race", "-v", "-timeout", "45s", "./..."}
	failTestLineRe  = regexp.MustCompile(`(?m)^--- FAIL:\s+(\S+)`)
)

type testWriterLens string

const (
	lensGeneric testWriterLens = "generic"
	lensSpec    testWriterLens = "spec"
	lensChaos   testWriterLens = "chaos"
)

type testWriterOutcome struct {
	content string
	err     error
}

type contractTestFile struct {
	Filename       string
	WorkerID       string
	Content        string
	TotalTests     int
	AssertingTests int
}

type contractTestOutcome struct {
	files []contractTestFile
	errs  []string
}

type testWriterJob struct {
	WorkerID string
	Filename string
	Lens     testWriterLens
	MaxTurns int
}

func (o *Orchestrator) testWriterJobs(strat Strategy) []testWriterJob {
	if o.useDualTestOracle(strat) {
		mt := o.dualTestWriterMaxTurns()
		return []testWriterJob{
			{
				WorkerID: "w-test-spec",
				Filename: contractSpecTestFilename,
				Lens:     lensSpec,
				MaxTurns: mt,
			},
			{
				WorkerID: "w-test-chaos",
				Filename: contractChaosTestFilename,
				Lens:     lensChaos,
				MaxTurns: mt,
			},
		}
	}
	return []testWriterJob{
		{
			WorkerID: "w-test",
			Filename: contractTestFilename,
			Lens:     lensGeneric,
			MaxTurns: o.maxTurnsForRole("test-writer"),
		},
	}
}

func (o *Orchestrator) thinkingLevelForTestWriter(job testWriterJob) string {
	if job.Lens == lensSpec {
		if tl := strings.TrimSpace(o.cfg.ThinkingLevel); tl != "" {
			return tl
		}
	}
	return o.thinkingLevelForRole("test-writer")
}

// useTestWriter returns true when collab mode should spawn a parallel w-test
// worker: multi-worker collab on a Go repo with zero non-hidden *_test.go files
// (unless explicitly disabled via Config.WithTestWriter).
func (o *Orchestrator) useTestWriter(singleOnly bool) bool {
	if singleOnly || o.cfg.Workers <= 1 {
		return false
	}
	if o.cfg.WithTestWriter != nil && !*o.cfg.WithTestWriter {
		return false
	}
	if _, err := os.Stat(filepath.Join(o.cfg.RepoDir, "go.mod")); err != nil {
		return false
	}
	return !hasGoTestFiles(o.cfg.RepoDir)
}

func hasGoTestFiles(repoDir string) bool {
	found := false
	_ = filepath.WalkDir(repoDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if p == repoDir {
			return nil
		}
		name := d.Name()
		if d.IsDir() {
			if strings.HasPrefix(name, ".") || name == "verify" || name == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(name, ".") {
			return nil
		}
		if strings.HasSuffix(name, "_test.go") {
			found = true
			return filepath.SkipAll
		}
		return nil
	})
	return found
}

// startContractTests launches w-test (or dual-lens w-test-spec + w-test-chaos)
// asynchronously against Wave 0's starting BaseSHA so contract test authoring
// runs completely in parallel with implementation waves.
func (o *Orchestrator) startContractTests(
	ctx context.Context,
	g *gate.Gate,
	budget *BudgetTracker,
	boardURL, liveBoardURL, token, starterSection, sharedTypes, committedPath string,
	subtasks []SubtaskSpec,
) <-chan contractTestOutcome {
	ch := make(chan contractTestOutcome, 1)
	baseSHA := g.BaseSHA()
	origTestFiles := g.OrigTestFiles()
	jobs := o.testWriterJobs(StrategyCollab)
	var basePatch string
	if baseSHA != g.OrigBaseSHA() {
		if p, perr := gitDiffBetween(ctx, o.cfg.RepoDir, g.OrigBaseSHA(), baseSHA); perr == nil {
			basePatch = p
		}
	}

	go func() {
		defer close(ch)
		fileSlots := make([]contractTestFile, len(jobs))
		errSlots := make([]string, len(jobs))

		var wg sync.WaitGroup
		for i, job := range jobs {
			wg.Add(1)
			go func(idx int, j testWriterJob) {
				defer wg.Done()
				if exceeded, reason := budget.Exceeded(); exceeded {
					errSlots[idx] = fmt.Sprintf("%s skipped: budget exceeded: %s", j.WorkerID, reason)
					return
				}
				if ctx.Err() != nil {
					errSlots[idx] = fmt.Sprintf("%s skipped: %v", j.WorkerID, ctx.Err())
					return
				}
				wt, err := createWorktree(ctx, o.cfg.RepoDir, baseSHA)
				if err != nil {
					errSlots[idx] = fmt.Sprintf("%s skipped: %v", j.WorkerID, err)
					return
				}
				defer removeWorktree(o.cfg.RepoDir, wt)

				var prompt string
				if j.Lens == lensGeneric {
					prompt = buildTestWriterPrompt(o.cfg.Prompt, starterSection, sharedTypes, committedPath, subtasks)
				} else {
					prompt = buildDualTestWriterPrompt(j.Lens, o.cfg.Prompt, starterSection, sharedTypes, committedPath, subtasks, origTestFiles, false)
				}
				twAgent := o.agentForRole("test-writer")
				wres, err := o.cfg.Backend.RunWorker(ctx, WorkerTask{
					WorkerID:       j.WorkerID,
					Role:           "test-writer",
					Agent:          twAgent,
					Prompt:         prompt,
					WorkDir:        wt,
					BaseSHA:        baseSHA,
					BasePatch:      basePatch,
					OwnedPaths:     []string{j.Filename},
					BoardURL:       boardURL,
					LiveBoardURL:   liveBoardURL,
					Token:          token,
					Model:          o.cfg.ModelWorker,
					Temperature:    o.cfg.Temperature,
					ThinkingBudget: o.cfg.ThinkingBudget,
					ThinkingLevel:  o.thinkingLevelForTestWriter(j),
					MaxTurns:       j.MaxTurns,
				})
				budget.AddWorkerResult(j.WorkerID, o.costModelHint(o.cfg.ModelWorker, twAgent), wres)
				if err != nil && strings.TrimSpace(wres.Patch) == "" {
					errSlots[idx] = fmt.Sprintf("%s skipped: %v", j.WorkerID, err)
					return
				}
				content, cerr := extractContractTestFile(ctx, wt, wres.Patch, j.Filename, origTestFiles)
				if cerr != nil {
					if err != nil {
						errSlots[idx] = fmt.Sprintf("%s skipped: %v", j.WorkerID, err)
					} else {
						errSlots[idx] = fmt.Sprintf("%s skipped: %v", j.WorkerID, cerr)
					}
					return
				}
				totalTests, assertingTests := CountAssertingGoTestFuncs(j.Filename, content)
				fileSlots[idx] = contractTestFile{
					Filename:       j.Filename,
					WorkerID:       j.WorkerID,
					Content:        content,
					TotalTests:     totalTests,
					AssertingTests: assertingTests,
				}
			}(i, job)
		}
		wg.Wait()

		var out contractTestOutcome
		for i := range jobs {
			if strings.TrimSpace(fileSlots[i].Content) != "" {
				out.files = append(out.files, fileSlots[i])
			}
			if errSlots[i] != "" {
				out.errs = append(out.errs, errSlots[i])
			}
		}
		ch <- out
	}()
	return ch
}

func buildDualTestWriterPrompt(
	lens testWriterLens,
	rootPrompt, starterSection, sharedTypes, committedPath string,
	subtasks []SubtaskSpec,
	origTestFiles map[string]struct{},
	forTournament bool,
) string {
	var sb strings.Builder
	switch lens {
	case lensSpec:
		sb.WriteString("You are the functional & protocol compliance adversarial test writer (w-test-spec) running in parallel with implementation builders and a companion chaos/concurrency test writer (w-test-chaos).\n")
		fmt.Fprintf(&sb, "Your ONLY deliverable is a thorough, self-contained Go test file at /workspace/%s.\n\n", contractSpecTestFilename)
		sb.WriteString("Strict rules:\n")
		fmt.Fprintf(&sb, "- Write ONLY /workspace/%s. Do NOT edit or create any non-test .go file, do NOT create %s, and NEVER create a nested go.mod.\n", contractSpecTestFilename, contractChaosTestFilename)
		if forTournament {
			sb.WriteString("- " + tournamentIncrementalWriteRule + "\n")
		}
		sb.WriteString("- Use ONLY the exported API from PROMPT.md / starter files / shared types and the Go standard library (no third-party imports).\n")
		sb.WriteString("- Match the exact package name declared in the starter .go files in /workspace.\n")
		sb.WriteString("- SYMBOL ISOLATION (CRITICAL): Prefix ALL helper functions, types, vars, and consts with `spec` (e.g., `specFakeClock`, `specNewCluster`, `specMustOpen`) and name every test `TestSpec_*` so you NEVER collide with symbols in swarm_contract_chaos_test.go or starter test files.\n")
		sb.WriteString("- LENS FOCUS (Functional & Protocol Compliance): Read every bullet, exported function/method, error code, SQL clause (WHERE, JOIN, GROUP BY, HAVING, ORDER BY, LIMIT, OFFSET, aggregates, NULL semantics), protocol frame/state rule (e.g. WINDOW_UPDATE(0), stream state transitions, flow control, max frame size), and boundary value (0, empty string, nil/NULL, negative, max size, duplicate keys, invalid state transitions) in PROMPT.md, and write 1 clear, focused test per requirement.\n")
		sb.WriteString("- Cover error-handling paths and invalid-input rejections for every protocol rule, boundary value, or query clause specified in PROMPT.md (e.g., max/zero sizes, invalid frame/state transitions, empty/grouped aggregations, exact spec error codes).\n")
		sb.WriteString("- Keep every test deterministic and fast (<=5s per test) so the combined suite runs cleanly under `go test -race -v -timeout 45s ./...`.\n")
	default:
		sb.WriteString("You are the concurrency, lifecycle, durability & chaos adversarial test writer (w-test-chaos) running in parallel with implementation builders and a companion functional test writer (w-test-spec).\n")
		fmt.Fprintf(&sb, "Your ONLY deliverable is a thorough, self-contained Go test file at /workspace/%s.\n\n", contractChaosTestFilename)
		sb.WriteString("Strict rules:\n")
		fmt.Fprintf(&sb, "- Write ONLY /workspace/%s. Do NOT edit or create any non-test .go file, do NOT create %s, and NEVER create a nested go.mod.\n", contractChaosTestFilename, contractSpecTestFilename)
		if forTournament {
			sb.WriteString("- " + tournamentIncrementalWriteRule + "\n")
			sb.WriteString("- HELD-OUT BLIND VALIDATION ORACLE: This file is kept blind from Phase-1 builders to prevent overfitting; write thorough, unbiased concurrency, durability, and fault-injection tests that expose subtle implementation bugs.\n")
		}
		sb.WriteString("- Use ONLY the exported API from PROMPT.md / starter files / shared types and the Go standard library (no third-party imports).\n")
		sb.WriteString("- Match the exact package name declared in the starter .go files in /workspace.\n")
		sb.WriteString("- SYMBOL ISOLATION (CRITICAL): Prefix ALL helper functions, types, vars, and consts with `chaos` (e.g., `chaosFakeClock`, `chaosNewCluster`, `chaosWaitFor`) and name every test `TestChaos_*` so you NEVER collide with symbols in swarm_contract_spec_test.go or starter test files.\n")
		sb.WriteString("- LENS FOCUS (Concurrency, Lifecycle, Durability & Adversarial Chaos): Write `-race`-safe tests with bounded 5-10s per-test timeouts covering:\n")
		sb.WriteString("  1. Concurrent mutations and reads from multiple goroutines simultaneously (exposing data races, lock-order inversions, and torn state).\n")
		sb.WriteString("  2. Network partitions, leader step-down, split-brain, dropped/reordered frames, and crash+reopen durability/recovery on disk (e.g. reopening storage/WAL/LSM and verifying persisted state).\n")
		sb.WriteString("  3. Unbuffered `net.Pipe()` bidirectional streams, flow-control backpressure, full buffers, and deadlock resistance.\n")
		sb.WriteString("  4. Shutdown and lifecycle ordering (concurrent Close(), double Close(), operations after Close(), mid-flight context cancellation).\n")
		sb.WriteString("  5. Goroutine-leak checks (`runtime.NumGoroutine()` before/after close with a short settle window).\n")
		sb.WriteString("  6. Scale and performance assertions from PROMPT.md (bounded so the full suite completes well within `go test -race -v -timeout 45s ./...`).\n")
		sb.WriteString("- Include durability/reopen tests with large overwrite sets (when persistence is in scope) and partition/stale-leader demotion tests (when consensus/replication is in scope), alongside concurrent -race stress.\n")
	}
	if len(origTestFiles) > 0 {
		existing := make([]string, 0, len(origTestFiles))
		for p := range origTestFiles {
			existing = append(existing, p)
		}
		sort.Strings(existing)
		fmt.Fprintf(&sb, "- Existing starter test file(s) already exist (%s): never redefine any helper or Test* symbol from them.\n", strings.Join(existing, ", "))
	}
	targetFile := contractSpecTestFilename
	if lens == lensChaos {
		targetFile = contractChaosTestFilename
	}
	sb.WriteString("- MANDATORY REAL ASSERTIONS: Every `Test*` function MUST contain real assertions (`t.Error`, `t.Errorf`, `t.Fatal`, `t.Fatalf`). NEVER weaken or skip checks with stub-dodging guards (`_ = ...`, `if val != \"\" && ...`, or `if err == nil { ... }` silently passing when stubs return nil/empty/zero values).\n")
	sb.WriteString("- COVERAGE DEPTH: Test zero-valued/default struct fields, invalid/negative protocol or API inputs, exact error semantics, and non-trivial scale (enough operations to exercise flush, compaction, indexing, eviction, or concurrency paths under `-race`).\n")
	fmt.Fprintf(&sb, "- COMPILE-CHECK ONLY (CRITICAL): Implementers are editing the starter stubs in parallel right now. Verify /workspace/%s ONLY with `go test -c -o /dev/null ./...` — NEVER run `go test ./...` against unimplemented starter stubs (failing tests against stubs are expected!). Once `go test -c -o /dev/null ./...` compiles cleanly, call done immediately.\n", targetFile)

	if trimmed := strings.TrimSpace(sharedTypes); trimmed != "" {
		if committedPath != "" {
			fmt.Fprintf(&sb, "\nShared types contract (already committed in %s):\n```go\n%s\n```\n", committedPath, trimmed)
		} else {
			fmt.Fprintf(&sb, "\nShared types contract:\n```go\n%s\n```\n", trimmed)
		}
	}
	if len(subtasks) > 0 {
		var contracts []string
		for _, st := range subtasks {
			if len(st.OwnedPaths) > 0 {
				contracts = append(contracts, fmt.Sprintf("- %s (%s)", st.WorkerID, strings.Join(st.OwnedPaths, ", ")))
			}
		}
		if len(contracts) > 0 {
			fmt.Fprintf(&sb, "\nParallel worker file scopes:\n%s\n", strings.Join(contracts, "\n"))
		}
	}
	if starterSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", starterSection)
	}
	fmt.Fprintf(&sb, "\nPROMPT.md specification:\n%s\n", rootPrompt)
	return sb.String()
}

func buildTestWriterPrompt(rootPrompt, starterSection, sharedTypes, committedPath string, subtasks []SubtaskSpec) string {
	var sb strings.Builder
	sb.WriteString("You are the dedicated contract test writer (w-test) running in parallel with implementation workers.\n")
	sb.WriteString("Your ONLY deliverable is a single thorough, self-contained Go test file at /workspace/swarm_contract_test.go.\n\n")
	sb.WriteString("Strict rules:\n")
	sb.WriteString("- Write ONLY /workspace/swarm_contract_test.go. Do NOT edit or create any non-test .go file, and NEVER create a nested go.mod.\n")
	sb.WriteString("- Use ONLY the exported API from PROMPT.md / starter files / shared types and the Go standard library (no third-party imports).\n")
	sb.WriteString("- Match the exact package name declared in the starter .go files in /workspace.\n")
	sb.WriteString("- Test every requirement, edge case, concurrency invariant, and failure mode in PROMPT.md.\n")
	sb.WriteString("- Keep all concurrency tests -race-safe and use fast, bounded timeouts (sub-second to <=2s per test) so the full suite runs cleanly under `go test -race -timeout 45s ./...`.\n")
	sb.WriteString("- MANDATORY REAL ASSERTIONS: Every `Test*` function MUST contain real assertions (`t.Error`, `t.Errorf`, `t.Fatal`, `t.Fatalf`). NEVER weaken or skip checks with stub-dodging guards (`_ = ...`, `if val != \"\" && ...`, or `if err == nil { ... }`).\n")
	sb.WriteString("- COVERAGE DEPTH: Test zero-valued/default struct fields, invalid/negative protocol or API inputs, and non-trivial scale (enough operations to exercise flush, compaction, indexing, eviction, or concurrency paths).\n")
	sb.WriteString("- COMPILE-CHECK ONLY (CRITICAL): Implementers are editing the starter stubs in parallel right now. Verify /workspace/swarm_contract_test.go ONLY with `go test -c -o /dev/null ./...` — NEVER run `go test ./...` against unimplemented starter stubs. Once `go test -c -o /dev/null ./...` compiles cleanly, call done immediately.\n")

	if trimmed := strings.TrimSpace(sharedTypes); trimmed != "" {
		if committedPath != "" {
			fmt.Fprintf(&sb, "\nShared types contract (already committed in %s):\n```go\n%s\n```\n", committedPath, trimmed)
		} else {
			fmt.Fprintf(&sb, "\nShared types contract:\n```go\n%s\n```\n", trimmed)
		}
	}
	if len(subtasks) > 0 {
		var contracts []string
		for _, st := range subtasks {
			if len(st.OwnedPaths) > 0 {
				contracts = append(contracts, fmt.Sprintf("- %s (%s)", st.WorkerID, strings.Join(st.OwnedPaths, ", ")))
			}
		}
		if len(contracts) > 0 {
			fmt.Fprintf(&sb, "\nParallel worker file scopes:\n%s\n", strings.Join(contracts, "\n"))
		}
	}
	if starterSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", starterSection)
	}
	fmt.Fprintf(&sb, "\nPROMPT.md specification:\n%s\n", rootPrompt)
	return sb.String()
}

func extractContractTestFile(ctx context.Context, wt, patch, targetFilename string, origTestFiles map[string]struct{}) (string, error) {
	if targetFilename == "" {
		targetFilename = contractTestFilename
	}
	if strings.TrimSpace(patch) != "" {
		if _, err := os.Stat(filepath.Join(wt, targetFilename)); err != nil {
			cmd := exec.CommandContext(ctx, "git", "apply", "--whitespace=nowarn", "-")
			cmd.Dir = wt
			cmd.Stdin = strings.NewReader(patch)
			_, _ = cmd.CombinedOutput()
		}
	}
	target := filepath.Join(wt, targetFilename)
	if data, err := os.ReadFile(target); err == nil && len(bytes.TrimSpace(data)) > 0 {
		return string(data), nil
	}
	// Fallback only to newly-created root *_test.go files (never starter tests).
	entries, err := os.ReadDir(wt)
	if err != nil {
		return "", err
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasSuffix(name, "_test.go") || strings.HasPrefix(name, ".") {
			continue
		}
		if _, existed := origTestFiles[filepath.ToSlash(filepath.Clean(name))]; existed {
			continue
		}
		data, rerr := os.ReadFile(filepath.Join(wt, name))
		if rerr == nil && len(bytes.TrimSpace(data)) > 0 {
			return string(data), nil
		}
	}
	return "", fmt.Errorf("test-writer did not produce %s", targetFilename)
}

func parsesGoTestSource(filename, src string) bool {
	if strings.TrimSpace(src) == "" {
		return false
	}
	fset := token.NewFileSet()
	_, err := parser.ParseFile(fset, filename, src, 0)
	return err == nil
}

const maxAssertionHelperHops = 3

var testingAssertMethods = map[string]bool{
	"Error":   true,
	"Errorf":  true,
	"Fatal":   true,
	"Fatalf":  true,
	"Fail":    true,
	"FailNow": true,
}

// CountAssertingGoTestFuncs parses a Go test file with go/ast and returns
// (total, asserting) counts of top-level Test*(t *testing.T) functions. A test
// counts as asserting if its body (or a local helper function/method in the
// same file reachable within 3 call hops) calls Error, Errorf, Fatal, Fatalf,
// Fail, or FailNow on *testing.T or testing.TB.
func CountAssertingGoTestFuncs(filename, src string) (total, asserting int) {
	if strings.TrimSpace(src) == "" {
		return 0, 0
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, filename, src, 0)
	if err != nil {
		return 0, 0
	}

	// Discover local structs holding or embedding *testing.T / testing.TB.
	testingFields := make(map[string]bool)
	embedsTesting := make(map[string]bool)
	for _, d := range f.Decls {
		gd, ok := d.(*ast.GenDecl)
		if !ok || gd.Tok != token.TYPE {
			continue
		}
		for _, sp := range gd.Specs {
			ts, ok := sp.(*ast.TypeSpec)
			if !ok {
				continue
			}
			st, ok := ts.Type.(*ast.StructType)
			if !ok || st.Fields == nil {
				continue
			}
			for _, field := range st.Fields.List {
				if !isTestingTBExpr(field.Type) {
					continue
				}
				if len(field.Names) == 0 {
					embedsTesting[ts.Name.Name] = true
					if embedName := testingTypeBaseName(field.Type); embedName != "" {
						testingFields[embedName] = true
					}
					continue
				}
				for _, n := range field.Names {
					testingFields[n.Name] = true
				}
			}
		}
	}

	// Collect all top-level functions and methods declared in this file.
	topFuncs := make(map[string]bool)
	methodsByName := make(map[string][]string)
	funcDecls := make(map[string]*ast.FuncDecl)
	var testKeys []string

	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		if fn.Recv == nil {
			key := fn.Name.Name
			topFuncs[key] = true
			funcDecls[key] = fn
			if isGoTestTFunc(fn) {
				testKeys = append(testKeys, key)
			}
			continue
		}
		recvType := receiverTypeName(fn.Recv)
		key := recvType + "." + fn.Name.Name
		funcDecls[key] = fn
		methodsByName[fn.Name.Name] = append(methodsByName[fn.Name.Name], key)
	}
	if len(testKeys) == 0 {
		return 0, 0
	}

	directAssert := make(map[string]bool, len(funcDecls))
	callees := make(map[string][]string, len(funcDecls))

	for key, fn := range funcDecls {
		baseTestingIdents := collectTestingParamNames(fn.Type)
		if fn.Recv != nil {
			recvType := receiverTypeName(fn.Recv)
			if embedsTesting[recvType] {
				for _, field := range fn.Recv.List {
					for _, n := range field.Names {
						baseTestingIdents[n.Name] = true
					}
				}
			}
		}

		calledSet := make(map[string]bool)
		var walkNode func(node ast.Node, scopeIdents map[string]bool)
		walkNode = func(node ast.Node, scopeIdents map[string]bool) {
			if node == nil {
				return
			}
			ast.Inspect(node, func(n ast.Node) bool {
				if n == nil {
					return false
				}
				if fl, ok := n.(*ast.FuncLit); ok && n != node {
					nested := copyStringBoolMap(scopeIdents)
					for k := range collectTestingParamNames(fl.Type) {
						nested[k] = true
					}
					walkNode(fl.Body, nested)
					return false
				}
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				switch fun := call.Fun.(type) {
				case *ast.Ident:
					if topFuncs[fun.Name] && fun.Name != key && !calledSet[fun.Name] {
						calledSet[fun.Name] = true
						callees[key] = append(callees[key], fun.Name)
					}
				case *ast.SelectorExpr:
					selName := fun.Sel.Name
					if testingAssertMethods[selName] && isTestingReceiverExpr(fun.X, scopeIdents, testingFields) {
						directAssert[key] = true
					}
					for _, mkey := range methodsByName[selName] {
						if mkey != key && !calledSet[mkey] {
							calledSet[mkey] = true
							callees[key] = append(callees[key], mkey)
						}
					}
				}
				return true
			})
		}
		walkNode(fn.Body, baseTestingIdents)
	}

	type queueItem struct {
		key   string
		depth int
	}
	for _, tk := range testKeys {
		if directAssert[tk] {
			asserting++
			continue
		}
		visited := map[string]bool{tk: true}
		queue := []queueItem{{key: tk, depth: 0}}
		found := false
		for len(queue) > 0 && !found {
			cur := queue[0]
			queue = queue[1:]
			if cur.depth >= maxAssertionHelperHops {
				continue
			}
			for _, next := range callees[cur.key] {
				if visited[next] {
					continue
				}
				visited[next] = true
				if directAssert[next] {
					found = true
					break
				}
				queue = append(queue, queueItem{key: next, depth: cur.depth + 1})
			}
		}
		if found {
			asserting++
		}
	}
	return len(testKeys), asserting
}

func isGoTestTFunc(fn *ast.FuncDecl) bool {
	if fn == nil || fn.Recv != nil || fn.Body == nil || len(fn.Body.List) == 0 {
		return false
	}
	name := fn.Name.Name
	if !strings.HasPrefix(name, "Test") || name == "TestMain" {
		return false
	}
	if fn.Type == nil || fn.Type.Params == nil || len(fn.Type.Params.List) != 1 {
		return false
	}
	param := fn.Type.Params.List[0]
	if len(param.Names) > 1 {
		return false
	}
	return isTestingTOnlyExpr(param.Type)
}

func isTestingTOnlyExpr(expr ast.Expr) bool {
	star, ok := expr.(*ast.StarExpr)
	if !ok {
		return false
	}
	sel, ok := star.X.(*ast.SelectorExpr)
	return ok && sel.Sel != nil && sel.Sel.Name == "T"
}

func isTestingTBExpr(expr ast.Expr) bool {
	switch t := expr.(type) {
	case *ast.StarExpr:
		sel, ok := t.X.(*ast.SelectorExpr)
		if !ok || sel.Sel == nil {
			return false
		}
		switch sel.Sel.Name {
		case "T", "B", "F":
			return true
		}
	case *ast.SelectorExpr:
		if t.Sel != nil && t.Sel.Name == "TB" {
			return true
		}
	}
	return false
}

func testingTypeBaseName(expr ast.Expr) string {
	switch t := expr.(type) {
	case *ast.StarExpr:
		if sel, ok := t.X.(*ast.SelectorExpr); ok && sel.Sel != nil {
			return sel.Sel.Name
		}
	case *ast.SelectorExpr:
		if t.Sel != nil {
			return t.Sel.Name
		}
	}
	return ""
}

func collectTestingParamNames(ft *ast.FuncType) map[string]bool {
	out := make(map[string]bool)
	if ft == nil || ft.Params == nil {
		return out
	}
	for _, field := range ft.Params.List {
		if !isTestingTBExpr(field.Type) {
			continue
		}
		for _, n := range field.Names {
			out[n.Name] = true
		}
	}
	return out
}

func receiverTypeName(recv *ast.FieldList) string {
	if recv == nil || len(recv.List) == 0 {
		return ""
	}
	t := recv.List[0].Type
	if star, ok := t.(*ast.StarExpr); ok {
		t = star.X
	}
	if ident, ok := t.(*ast.Ident); ok {
		return ident.Name
	}
	return ""
}

func isTestingReceiverExpr(x ast.Expr, scopeIdents, testingFields map[string]bool) bool {
	switch v := x.(type) {
	case *ast.Ident:
		return scopeIdents[v.Name]
	case *ast.SelectorExpr:
		return v.Sel != nil && testingFields[v.Sel.Name]
	}
	return false
}

func copyStringBoolMap(m map[string]bool) map[string]bool {
	out := make(map[string]bool, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func readInstalledContractTests(repoDir string) []contractTestFile {
	var out []contractTestFile
	for _, name := range allContractTestFilenames {
		data, err := os.ReadFile(filepath.Join(repoDir, name))
		if err != nil || len(bytes.TrimSpace(data)) == 0 {
			continue
		}
		workerID := "w-test"
		switch name {
		case contractSpecTestFilename:
			workerID = "w-test-spec"
		case contractChaosTestFilename:
			workerID = "w-test-chaos"
		}
		src := string(data)
		totalTests, assertingTests := CountAssertingGoTestFuncs(name, src)
		out = append(out, contractTestFile{
			Filename:       name,
			WorkerID:       workerID,
			Content:        src,
			TotalTests:     totalTests,
			AssertingTests: assertingTests,
		})
	}
	return out
}

func contractTestFilenames(files []contractTestFile) []string {
	out := make([]string, 0, len(files))
	for _, cf := range files {
		if strings.TrimSpace(cf.Filename) != "" {
			out = append(out, cf.Filename)
		}
	}
	return out
}

// materializeCanonicalContractTests freshly writes the orchestrator's canonical
// in-memory contract oracle files onto dir with 0444 permissions so an in-place
// worktree mutation can never weaken or bypass verification.
func materializeCanonicalContractTests(dir string, contractTests []contractTestFile) error {
	for _, cf := range contractTests {
		name := strings.TrimSpace(cf.Filename)
		if name == "" || strings.TrimSpace(cf.Content) == "" {
			continue
		}
		clean := filepath.Clean(name)
		if filepath.IsAbs(clean) || clean == "." || strings.HasPrefix(clean, "..") {
			return fmt.Errorf("invalid contract test filename %q", name)
		}
		full := filepath.Join(dir, clean)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			return fmt.Errorf("mkdir for %s: %w", clean, err)
		}
		if err := os.Remove(full); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove %s before materialize: %w", clean, err)
		}
		if err := os.WriteFile(full, []byte(cf.Content), 0o444); err != nil {
			return fmt.Errorf("materialize %s: %w", clean, err)
		}
	}
	return nil
}

// runContractTestBarrier installs temporary contract test file(s) onto the
// staging branch, runs `go test -race -v -timeout 45s ./...`, and runs up to 2
// targeted repair rounds (integrator-r1, integrator-r2) on failure. Before
// returning, all temporary contract test files are unconditionally removed.
func (o *Orchestrator) runContractTestBarrier(
	ctx context.Context,
	pb phaseBudget,
	b board.Store,
	g *gate.Gate,
	budget *BudgetTracker,
	boardURL, liveBoardURL, token string,
	contractTests []contractTestFile,
	incomplete []incompleteSubtask,
	merged *atomic.Int64,
	res *RunResult,
) (bool, string) {
	var installed []contractTestFile
	for _, cf := range contractTests {
		if strings.TrimSpace(cf.Content) == "" {
			continue
		}
		if _, err := g.CommitBaseFile(ctx, cf.Filename, cf.Content, fmt.Sprintf("swarm(%s): add temporary contract tests", cf.WorkerID)); err != nil {
			postBoardFinding(ctx, b, fmt.Sprintf("contract test install (%s) skipped: %v", cf.Filename, err))
			continue
		}
		installed = append(installed, cf)
	}
	if len(installed) == 0 {
		return false, ""
	}
	installedNames := contractTestFilenames(installed)
	cleanedUp := false
	cleanup := func() {
		if cleanedUp {
			return
		}
		cleanedUp = true
		for i := len(installedNames) - 1; i >= 0; i-- {
			_, _ = g.RemoveBaseFile(context.WithoutCancel(ctx), installedNames[i], "swarm: remove temporary contract tests")
		}
		stripCtx, stripCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		stripped, stripErr := g.StripNewTestFiles(stripCtx)
		stripCancel()
		if stripErr == nil && len(stripped) > 0 {
			postBoardFinding(context.WithoutCancel(ctx), b, "stripped newly-added test file(s): "+strings.Join(stripped, ", "))
		}
	}
	defer cleanup()

	needTakeover := hasMissingOwnedFiles(incomplete)
	vres := g.VerifyWith(ctx, contractTestCmd, "GOTOOLCHAIN=local")

	// Graceful compile isolation when multiple contract test files are installed
	// in collab mode: if production code compiles cleanly but one test file fails
	// to compile, drop the broken test file so the compiling oracle still runs.
	if !vres.Accepted && len(installed) > 1 {
		if prodBuilds, _ := g.CheckGoBuild(ctx); prodBuilds {
			initMat := parseGoTestMatrix(vres.Output, true, gateResultErr(vres))
			if !initMat.testCompiles {
				var compiling []contractTestFile
				var dropped []string
				for _, cf := range installed {
					wt, werr := createWorktree(ctx, o.cfg.RepoDir, g.BaseSHA())
					if werr != nil {
						continue
					}
					for _, other := range installed {
						if other.Filename != cf.Filename {
							_ = os.Remove(filepath.Join(wt, other.Filename))
						}
					}
					subOut, subErr := o.runEvalCmd(ctx, wt, withLocalToolchainEnv(o.cfg.Env), tournamentEvalCmdTimeout, contractTestCmd[0], contractTestCmd[1:]...)
					removeWorktree(o.cfg.RepoDir, wt)
					subMat := parseGoTestMatrix(subOut, true, subErr)
					if subMat.testCompiles {
						compiling = append(compiling, cf)
					} else {
						dropped = append(dropped, cf.Filename)
					}
				}
				if len(compiling) > 0 && len(dropped) > 0 {
					for _, f := range dropped {
						_, _ = g.RemoveBaseFile(ctx, f, "swarm: drop non-compiling contract test "+f)
					}
					installed = compiling
					installedNames = contractTestFilenames(installed)
					postBoardFinding(ctx, b, fmt.Sprintf("collab compile isolation: dropped non-compiling contract test %s (kept %s)", strings.Join(dropped, ", "), strings.Join(installedNames, ", ")))
					vres = g.VerifyWith(ctx, contractTestCmd, "GOTOOLCHAIN=local")
				}
			}
		}
	}

	if vres.Accepted && !needTakeover {
		postBoardFinding(ctx, b, fmt.Sprintf("contract tests (%s) passed under -race", strings.Join(installedNames, ", ")))
		alreadyEscalated := res != nil && res.Escalated
		if auditOut := o.runSpecAudit(ctx, pb, b, g, budget, boardURL, liveBoardURL, token, merged, alreadyEscalated); auditOut.escalated && res != nil {
			res.Escalated = true
			if auditOut.escalationImproved {
				res.EscalationImproved = true
			}
		}
		cleanup()
		return true, ""
	}

	bestSHA := g.BaseSHA()
	bestBuilds, _ := g.CheckGoBuild(ctx)
	bestMatrix := parseGoTestMatrix(vres.Output, bestBuilds, gateResultErr(vres))

	remainingIncomplete := incomplete
	for round := 1; round <= maxContractRepairRounds; round++ {
		if ctx.Err() != nil {
			break
		}
		if exceeded, _ := budget.Exceeded(); exceeded {
			break
		}

		workerID := fmt.Sprintf("integrator-r%d", round)
		baseSHA := g.BaseSHA()
		preRoundBuilds, _ := g.CheckGoBuild(ctx)
		wt, err := createWorktree(ctx, o.cfg.RepoDir, baseSHA)
		if err != nil {
			break
		}
		var basePatch string
		if baseSHA != g.OrigBaseSHA() {
			if p, perr := gitDiffBetween(ctx, o.cfg.RepoDir, g.OrigBaseSHA(), baseSHA); perr == nil {
				basePatch = p
			}
		}
		failingTests := extractFailingTests(vres.Output)
		repoStatus := captureRepoStatus(ctx, wt, g.OrigBaseSHA(), baseSHA)
		starterSection := FormatStarterFiles(wt)
		prompt := buildContractRepairPrompt(o.cfg.Prompt, round, installedNames, failingTests, vres.Error, vres.Output, repoStatus, starterSection, remainingIncomplete)

		integAgent := o.agentForRole("integrator")
		integModel := o.modelForIntegrator(o.cfg.ModelWorker)
		wres, werr := o.cfg.Backend.RunWorker(ctx, WorkerTask{
			WorkerID:       workerID,
			Role:           "integrator",
			Agent:          integAgent,
			Prompt:         prompt,
			WorkDir:        wt,
			BaseSHA:        baseSHA,
			BasePatch:      basePatch,
			BoardURL:       boardURL,
			LiveBoardURL:   liveBoardURL,
			Token:          token,
			Model:          integModel,
			FallbackModels: o.fallbackModelsFor(integModel),
			Temperature:    o.cfg.Temperature,
			ThinkingBudget: o.cfg.ThinkingBudget,
			ThinkingLevel:  o.thinkingLevelForRole("integrator"),
			MaxTurns:       o.maxTurnsForRole("integrator"),
		})
		budget.AddWorkerResult(workerID, o.costModelHint(integModel, integAgent), wres)

		var patch string
		if werr == nil {
			patch = wres.Patch
			if patch == "" {
				patch, werr = gate.CaptureDiff(ctx, wt)
			}
		}
		removeWorktree(o.cfg.RepoDir, wt)

		if werr != nil {
			vres.Error = fmt.Sprintf("%s failed: %v", workerID, werr)
			continue
		}
		if strings.TrimSpace(patch) == "" {
			vres.Error = fmt.Sprintf("%s produced an empty patch", workerID)
			continue
		}
		if deletedFile, ok := patchDeletesAnyFile(patch, installedNames); ok {
			vres.Error = fmt.Sprintf("rejected: %s deleted %s; fix the implementation instead", workerID, deletedFile)
			continue
		}
		var strippedOracles []string
		patch, strippedOracles = gate.StripContractTestDiffs(patch)
		if len(strippedOracles) > 0 {
			postBoardFinding(context.WithoutCancel(ctx), b, fmt.Sprintf("[oracle-guard] stripped tampered test edit(s) from %s: %s", workerID, strings.Join(strippedOracles, ", ")))
		}
		if strings.TrimSpace(patch) == "" {
			vres.Error = fmt.Sprintf("%s produced no production changes after stripping oracle test edits", workerID)
			continue
		}

		gres := g.Submit(ctx, gate.Submission{
			Worker:     workerID,
			BaseSHA:    baseSHA,
			Patch:      patch,
			Summary:    wres.Summary,
			SkipVerify: true,
		})
		if !gres.Accepted {
			vres.Error = strings.TrimSpace(gres.Error + "\n" + gres.Output)
			continue
		}
		if err := materializeCanonicalContractTests(o.cfg.RepoDir, installed); err != nil {
			_ = g.ResetBase(context.WithoutCancel(ctx), baseSHA)
			vres.Error = fmt.Sprintf("rejected: failed to restore canonical contract tests: %v", err)
			continue
		}
		if badFile, ok := invalidContractTestFile(o.cfg.RepoDir, installedNames); ok {
			_ = g.ResetBase(context.WithoutCancel(ctx), baseSHA)
			vres.Error = fmt.Sprintf("rejected: %s removed all tests from %s; fix the underlying bug instead", workerID, badFile)
			continue
		}

		// Strict monotonic compile-guard: never leave a non-compiling commit
		// on baseSHA when the prior baseSHA already compiled cleanly.
		newBuilds, buildOut := g.CheckGoBuild(ctx)
		if preRoundBuilds && !newBuilds {
			_ = g.ResetBase(context.WithoutCancel(ctx), baseSHA)
			vres.Error = fmt.Sprintf("rejected: %s broke go build ./...; rolled back to last compiling commit", workerID)
			vres.Output = buildOut
			postBoardFinding(ctx, b, vres.Error)
			continue
		}

		vres = g.VerifyWith(ctx, contractTestCmd, "GOTOOLCHAIN=local")
		if vres.Accepted {
			merged.Add(1)
			postBoardFinding(ctx, b, fmt.Sprintf("contract tests passed under -race after %s", workerID))
			alreadyEscalated := res != nil && res.Escalated
			if auditOut := o.runSpecAudit(ctx, pb, b, g, budget, boardURL, liveBoardURL, token, merged, alreadyEscalated); auditOut.escalated && res != nil {
				res.Escalated = true
				if auditOut.escalationImproved {
					res.EscalationImproved = true
				}
			}
			cleanup()
			return true, ""
		}

		curMatrix := parseGoTestMatrix(vres.Output, newBuilds, gateResultErr(vres))
		if (bestBuilds && !newBuilds) || (bestBuilds && newBuilds && curMatrix.passCount < bestMatrix.passCount) {
			_ = g.ResetBase(context.WithoutCancel(ctx), bestSHA)
			postBoardFinding(ctx, b, fmt.Sprintf("%s regressed (%d/%d vs best %d/%d); rolled back to best compiling commit", workerID, curMatrix.passCount, curMatrix.totalCount, bestMatrix.passCount, bestMatrix.totalCount))
			continue
		}
		bestSHA = g.BaseSHA()
		bestBuilds = newBuilds
		bestMatrix = curMatrix
		merged.Add(1)
		remainingIncomplete = nil
	}

	if g.BaseSHA() != bestSHA {
		_ = g.ResetBase(context.WithoutCancel(ctx), bestSHA)
	}

	// Failure-Aware Escalation Cascade in collab mode: if integrator-r2 finished
	// with failing contract tests and budget allows, run ONE focused synth-escalate pass.
	if o.hasEscalation() && ctx.Err() == nil {
		if exceeded, reason := budget.Exceeded(); exceeded {
			postBoardFinding(ctx, b, "collab synth-escalate skipped: "+reason)
		} else if !o.hasEscalationWallBudget(pb) {
			postBoardFinding(ctx, b, fmt.Sprintf("collab synth-escalate skipped: remaining wall budget below %s", minEscalationRemaining))
		} else {
			if res != nil {
				res.Escalated = true
			}
			improved, allPass := o.runCollabEscalation(
				ctx, b, g, budget, boardURL, liveBoardURL, token,
				bestSHA, bestMatrix, installed, vres.Error, remainingIncomplete, merged,
			)
			if res != nil && improved {
				res.EscalationImproved = true
			}
			if allPass {
				postBoardFinding(ctx, b, "contract tests passed under -race after synth-escalate")
				if auditOut := o.runSpecAudit(ctx, pb, b, g, budget, boardURL, liveBoardURL, token, merged, true); auditOut.escalated && res != nil {
					res.Escalated = true
					if auditOut.escalationImproved {
						res.EscalationImproved = true
					}
				}
				cleanup()
				return true, ""
			}
		}
	}

	cleanup()
	postBoardFinding(ctx, b, fmt.Sprintf("contract tests did not converge after %d repair rounds; verifying clean repo", maxContractRepairRounds))
	if len(o.cfg.VerifyCmd) > 0 && ctx.Err() == nil {
		finalVRes := g.Verify(ctx)
		if !finalVRes.Accepted {
			return false, strings.TrimSpace(finalVRes.Error + "\n" + finalVRes.Output)
		}
	}
	return false, ""
}

func (o *Orchestrator) runCollabEscalation(
	ctx context.Context,
	b board.Store,
	g *gate.Gate,
	budget *BudgetTracker,
	boardURL, liveBoardURL, token string,
	bestSHA string,
	bestMatrix testMatrix,
	installed []contractTestFile,
	gateErr string,
	remainingIncomplete []incompleteSubtask,
	merged *atomic.Int64,
) (improved bool, allPass bool) {
	installedNames := contractTestFilenames(installed)
	escAgent, escModel := o.escalationTarget(o.modelForIntegrator(o.cfg.ModelWorker))
	postBoardFinding(ctx, b, fmt.Sprintf("escalating to synth-escalate (agent=%s model=%s) after integrator-r%d left %d/%d passing",
		escAgent, escModel, maxContractRepairRounds, bestMatrix.passCount, bestMatrix.totalCount))

	wt, err := createWorktree(ctx, o.cfg.RepoDir, bestSHA)
	if err != nil {
		return false, false
	}
	var basePatch string
	if bestSHA != g.OrigBaseSHA() {
		if p, perr := gitDiffBetween(ctx, o.cfg.RepoDir, g.OrigBaseSHA(), bestSHA); perr == nil {
			basePatch = p
		}
	}
	failingTests := bestMatrix.failedTests
	if len(failingTests) == 0 {
		failingTests = extractFailingTests(bestMatrix.output)
	}
	repoStatus := captureRepoStatus(ctx, wt, g.OrigBaseSHA(), bestSHA)
	starterSection := FormatStarterFiles(wt)
	prompt := buildCollabEscalationPrompt(o.cfg.Prompt, installedNames, failingTests, gateErr, bestMatrix.output, repoStatus, starterSection, remainingIncomplete)

	wres, werr := o.cfg.Backend.RunWorker(ctx, WorkerTask{
		WorkerID:       "synth-escalate",
		Role:           "integrator",
		Agent:          escAgent,
		Prompt:         prompt,
		WorkDir:        wt,
		BaseSHA:        bestSHA,
		BasePatch:      basePatch,
		BoardURL:       boardURL,
		LiveBoardURL:   liveBoardURL,
		Token:          token,
		Model:          escModel,
		FallbackModels: o.fallbackModelsFor(escModel),
		Temperature:    o.cfg.Temperature,
		ThinkingBudget: o.cfg.ThinkingBudget,
		ThinkingLevel:  strings.TrimSpace(o.cfg.ThinkingLevel),
		MaxTurns:       o.maxTurnsForEscalation(),
	})
	budget.AddWorkerResult("synth-escalate", o.costModelHint(escModel, escAgent), wres)

	var patch string
	salvaged := werr != nil && strings.TrimSpace(wres.Patch) != ""
	if salvaged {
		patch = wres.Patch
	} else if werr == nil {
		patch = wres.Patch
		if patch == "" {
			patch, werr = gate.CaptureDiff(ctx, wt)
		}
	}
	removeWorktree(o.cfg.RepoDir, wt)

	if (werr != nil && !salvaged) || strings.TrimSpace(patch) == "" {
		if werr != nil {
			postBoardFinding(ctx, b, fmt.Sprintf("collab synth-escalate failed: %v; keeping best commit (%d/%d)", werr, bestMatrix.passCount, bestMatrix.totalCount))
		}
		return false, false
	}
	if deletedFile, ok := patchDeletesAnyFile(patch, installedNames); ok {
		postBoardFinding(ctx, b, fmt.Sprintf("collab synth-escalate rejected: attempted to delete %s", deletedFile))
		return false, false
	}
	var strippedOracles []string
	patch, strippedOracles = gate.StripContractTestDiffs(patch)
	if len(strippedOracles) > 0 {
		postBoardFinding(context.WithoutCancel(ctx), b, fmt.Sprintf("[oracle-guard] stripped tampered test edit(s) from synth-escalate: %s", strings.Join(strippedOracles, ", ")))
	}
	if strings.TrimSpace(patch) == "" {
		postBoardFinding(ctx, b, "collab synth-escalate produced no production changes after stripping oracle test edits; kept best commit")
		return false, false
	}

	evalWT, err := createWorktree(ctx, o.cfg.RepoDir, bestSHA)
	if err != nil {
		return false, false
	}
	defer removeWorktree(o.cfg.RepoDir, evalWT)

	if out, aerr := applyPatchInDir(ctx, evalWT, patch); aerr != nil {
		postBoardFinding(ctx, b, fmt.Sprintf("collab synth-escalate patch apply failed (%s)", truncateError(out, 200)))
		return false, false
	}
	_, _ = gate.StripNewTestFilesFromDir(evalWT, g.OrigTestFiles(), installedNames...)
	if err := materializeCanonicalContractTests(evalWT, installed); err != nil {
		postBoardFinding(ctx, b, fmt.Sprintf("collab synth-escalate failed to restore canonical contract tests: %v", err))
		return false, false
	}
	if badFile, ok := invalidContractTestFile(evalWT, installedNames); ok {
		postBoardFinding(ctx, b, fmt.Sprintf("collab synth-escalate rejected: removed all tests from %s", badFile))
		return false, false
	}

	env := withLocalToolchainEnv(o.cfg.Env)
	hasGo := hasRootGoMod(evalWT)
	if hasGo {
		buildOut, buildErr := o.runEvalCmd(ctx, evalWT, env, tournamentEvalCmdTimeout, "go", "build", "./...")
		if buildErr != nil {
			if cleaned, cerr := gate.CleanUnusedImports(evalWT, buildOut); cerr == nil && cleaned {
				buildOut, buildErr = o.runEvalCmd(ctx, evalWT, env, tournamentEvalCmdTimeout, "go", "build", "./...")
			}
		}
		if buildErr != nil {
			postBoardFinding(ctx, b, fmt.Sprintf("collab synth-escalate broke compilation (%s); kept best commit", truncateError(buildOut, 240)))
			return false, false
		}
	}

	apiViolations := gate.CheckExportedAPIWithPrompt(g.OrigAPI(), evalWT, o.cfg.Prompt)
	if len(apiViolations) > 0 {
		postBoardFinding(ctx, b, fmt.Sprintf("collab synth-escalate violated exported API (%s); kept best commit", truncateError(gate.FormatAPIViolations(apiViolations), 240)))
		return false, false
	}

	var escMatrix testMatrix
	if hasGo {
		testOut, testErr := o.runEvalCmd(ctx, evalWT, env, tournamentEvalCmdTimeout, contractTestCmd[0], contractTestCmd[1:]...)
		if testErr != nil {
			if cleaned, cerr := gate.CleanUnusedImports(evalWT, testOut); cerr == nil && cleaned {
				testOut, testErr = o.runEvalCmd(ctx, evalWT, env, tournamentEvalCmdTimeout, contractTestCmd[0], contractTestCmd[1:]...)
			}
		}
		escMatrix = parseGoTestMatrix(testOut, true, testErr)
	} else {
		escMatrix = testMatrix{compiles: true, testCompiles: true, testCmdOK: true, passedTests: make(map[string]bool)}
	}

	if !isEscalationImproved(bestMatrix, escMatrix) {
		postBoardFinding(ctx, b, fmt.Sprintf("collab synth-escalate did not improve (%d/%d vs best %d/%d); kept best commit",
			escMatrix.passCount, escMatrix.totalCount, bestMatrix.passCount, bestMatrix.totalCount))
		return false, false
	}

	cleanPatch, cerr := gate.CaptureDiff(ctx, evalWT)
	if cerr != nil || strings.TrimSpace(cleanPatch) == "" {
		return false, false
	}
	gres := g.Submit(ctx, gate.Submission{
		Worker:     "synth-escalate",
		BaseSHA:    bestSHA,
		Patch:      cleanPatch,
		Summary:    wres.Summary,
		SkipVerify: true,
	})
	if !gres.Accepted {
		postBoardFinding(ctx, b, fmt.Sprintf("collab synth-escalate commit rejected (%s); kept best commit", gres.Error))
		return false, false
	}
	merged.Add(1)
	postBoardFinding(ctx, b, fmt.Sprintf("collab synth-escalate improved: %d/%d -> %d/%d",
		bestMatrix.passCount, bestMatrix.totalCount, escMatrix.passCount, escMatrix.totalCount))
	return true, isTournamentAllPass(escMatrix) || (escMatrix.compiles && escMatrix.testCmdOK && len(escMatrix.failedTests) == 0 && !escMatrix.hasDataRace)
}

func buildCollabEscalationPrompt(rootPrompt string, contractFiles, failingTests []string, errMsg, testOutput, repoStatus, starterSection string, incomplete []incompleteSubtask) string {
	var sb strings.Builder
	sb.WriteString(rootPrompt)
	fmt.Fprintf(&sb, "\n\n%s\n", InPlaceEditRule)
	if incSection := formatIncompleteSubtasks(incomplete); incSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", incSection)
	}
	filesLabel := contractTestFilename
	if len(contractFiles) > 0 {
		filesLabel = strings.Join(contractFiles, ", ")
	}
	fmt.Fprintf(&sb, "\nFAILURE-AWARE ESCALATION REPAIR (synth-escalate): %d fast integration repair rounds did not converge against %s.\n", maxContractRepairRounds, filesLabel)
	sb.WriteString("You have ONE focused escalation pass to diagnose and fix the remaining root causes without breaking passing tests or exported API signatures.\n")
	if len(failingTests) > 0 {
		fmt.Fprintf(&sb, "\nExact failing tests to fix: %s\n", strings.Join(failingTests, ", "))
	}
	if strings.TrimSpace(errMsg) != "" {
		fmt.Fprintf(&sb, "\nGate error: %s\n", truncateError(errMsg, 1024))
	}
	if testOutput = fastagent.DistillGoroutineDump(strings.TrimSpace(testOutput)); testOutput != "" {
		fmt.Fprintf(&sb, "\nDistilled test / deadlock / race / compiler output:\n```\n%s\n```\n", truncateHeadTailError(testOutput, maxRepairOutputBytes))
	}
	if strings.TrimSpace(repoStatus) != "" {
		fmt.Fprintf(&sb, "\nRepository status:\n```\n%s\n```\n", repoStatus)
	}
	sb.WriteString("\nEscalation instructions:\n")
	if len(incomplete) > 0 {
		sb.WriteString("- Write any missing files and implement the incomplete subtask contracts listed above.\n")
	}
	sb.WriteString("- Fix the root cause of every failing test, deadlock, race, or compile error in the implementation files.\n")
	sb.WriteString("- Preserve ALL passing tests and ALL starter exported signatures (regressions or API drift are rolled back automatically).\n")
	fmt.Fprintf(&sb, "- %s (active read-only oracle files: %s).\n", immutableOraclePromptRule, filesLabel)
	sb.WriteString("- Run `go test -race -v -timeout 45s ./...` at the repo root until all tests pass, then call done immediately.\n")
	if starterSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", starterSection)
	}
	return sb.String()
}

func buildContractRepairPrompt(rootPrompt string, round int, contractFiles, failingTests []string, errMsg, testOutput, repoStatus, starterSection string, incomplete []incompleteSubtask) string {
	var sb strings.Builder
	sb.WriteString(rootPrompt)
	fmt.Fprintf(&sb, "\n\n%s\n", InPlaceEditRule)
	if incSection := formatIncompleteSubtasks(incomplete); incSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", incSection)
	}
	filesLabel := contractTestFilename
	if len(contractFiles) > 0 {
		filesLabel = strings.Join(contractFiles, ", ")
	}
	if strings.TrimSpace(errMsg) == "" && len(failingTests) == 0 && len(incomplete) > 0 {
		fmt.Fprintf(&sb, "\nIntegration repair round %d/%d: parallel implementation waves completed with incomplete subtasks listed above. Implement their missing files and verify with `go test -race -timeout 45s ./...` against %s.\n", round, maxContractRepairRounds, filesLabel)
	} else {
		fmt.Fprintf(&sb, "\nIntegration repair round %d/%d: parallel implementation waves were merged and tested with `go test -race -timeout 45s ./...` against %s, which failed.\n", round, maxContractRepairRounds, filesLabel)
	}
	if len(failingTests) > 0 {
		fmt.Fprintf(&sb, "\nFailing tests: %s\n", strings.Join(failingTests, ", "))
	}
	if strings.TrimSpace(errMsg) != "" {
		fmt.Fprintf(&sb, "\nGate error: %s\n", truncateError(errMsg, 1024))
	}
	if testOutput = fastagent.DistillGoroutineDump(strings.TrimSpace(testOutput)); testOutput != "" {
		fmt.Fprintf(&sb, "\nTest / compiler output (stderr & stdout):\n```\n%s\n```\n", truncateHeadTailError(testOutput, maxRepairOutputBytes))
	}
	if strings.TrimSpace(repoStatus) != "" {
		fmt.Fprintf(&sb, "\nRepository status:\n```\n%s\n```\n", repoStatus)
	}
	sb.WriteString("\nInstructions:\n")
	if len(incomplete) > 0 {
		sb.WriteString("- Write any missing files and implement the incomplete subtask contracts listed above.\n")
	}
	sb.WriteString("- Fix the root cause in the implementation files.\n")
	fmt.Fprintf(&sb, "- %s (active read-only oracle files: %s).\n", immutableOraclePromptRule, filesLabel)
	sb.WriteString("- Run `go test -race -timeout 45s ./...` at the repo root until all tests pass, then call done.\n")
	if starterSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", starterSection)
	}
	return sb.String()
}

func extractFailingTests(output string) []string {
	matches := failTestLineRe.FindAllStringSubmatch(output, -1)
	seen := make(map[string]bool, len(matches))
	var names []string
	for _, m := range matches {
		if len(m) > 1 && !seen[m[1]] {
			seen[m[1]] = true
			names = append(names, m[1])
		}
	}
	if strings.Contains(output, "WARNING: DATA RACE") {
		names = append(names, "DATA_RACE")
	}
	return names
}

func captureRepoStatus(ctx context.Context, wt, origSHA, baseSHA string) string {
	var parts []string
	if out, err := exec.CommandContext(ctx, "git", "-C", wt, "status", "--short").CombinedOutput(); err == nil {
		if s := strings.TrimSpace(string(out)); s != "" {
			parts = append(parts, "git status --short:\n"+s)
		}
	}
	if origSHA != "" && baseSHA != "" && origSHA != baseSHA {
		if out, err := exec.CommandContext(ctx, "git", "-C", wt, "diff", "--name-status", origSHA, baseSHA).CombinedOutput(); err == nil {
			if s := strings.TrimSpace(string(out)); s != "" {
				parts = append(parts, "changed files vs base:\n"+s)
			}
		}
	}
	if len(parts) == 0 {
		return "(working tree clean)"
	}
	return strings.Join(parts, "\n\n")
}

func patchDeletesFile(patch, relPath string) bool {
	want := filepath.ToSlash(filepath.Clean(relPath))
	inTarget := false
	for _, line := range strings.Split(patch, "\n") {
		if strings.HasPrefix(line, "diff --git ") {
			inTarget = false
			fields := strings.Fields(line)
			if len(fields) >= 4 {
				aPath := strings.TrimPrefix(fields[2], "a/")
				bPath := strings.TrimPrefix(fields[3], "b/")
				if filepath.ToSlash(filepath.Clean(aPath)) == want || filepath.ToSlash(filepath.Clean(bPath)) == want {
					inTarget = true
				}
			}
			continue
		}
		if inTarget && (line == "+++ /dev/null" || strings.HasPrefix(line, "deleted file mode ")) {
			return true
		}
	}
	return false
}

func patchDeletesAnyFile(patch string, filenames []string) (string, bool) {
	for _, f := range filenames {
		if patchDeletesFile(patch, f) {
			return f, true
		}
	}
	return "", false
}

func hasValidContractTestFile(repoDir, filename string) bool {
	data, err := os.ReadFile(filepath.Join(repoDir, filename))
	if err != nil || len(bytes.TrimSpace(data)) == 0 {
		return false
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, filename, data, 0)
	if err != nil {
		// File still exists; let go test surface any syntax error.
		return true
	}
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, "Test") && fn.Body != nil && len(fn.Body.List) > 0 {
			return true
		}
	}
	return false
}

func invalidContractTestFile(repoDir string, filenames []string) (string, bool) {
	for _, f := range filenames {
		if !hasValidContractTestFile(repoDir, f) {
			return f, true
		}
	}
	return "", false
}

func truncateHeadTailError(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxBytes || maxBytes <= 0 {
		return s
	}
	half := maxBytes / 2
	return s[:half] + fmt.Sprintf("\n... (truncated %d bytes) ...\n", len(s)-maxBytes) + s[len(s)-half:]
}

func postBoardFinding(ctx context.Context, b board.Store, body string) {
	if b == nil {
		return
	}
	_, _ = b.Post(ctx, board.Entry{
		Kind: board.KindFinding,
		From: "orchestrator",
		To:   "@all",
		Body: body,
	})
}
