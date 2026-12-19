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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/ax/internal/swarm/gate"
)

const (
	DefaultEquivOracleMaxTurns = 14
	equivEvalCmdTimeout        = 45 * time.Second
	maxEquivSynthSnippetBytes  = 8192
)

var equivTestCmd = []string{"go", "test", "-race", "-timeout", "30s", "./..."}

// useEquivOracle returns true when optimization speculative mode should spawn a
// lightweight parallel w-equiv worker to synthesize differential equivalence
// tests against the starter reference implementation.
func (o *Orchestrator) useEquivOracle(isOpt bool) bool {
	if !isOpt {
		return false
	}
	if o.cfg.WithTestWriter != nil && !*o.cfg.WithTestWriter {
		return false
	}
	return hasRootGoMod(o.cfg.RepoDir)
}

func (o *Orchestrator) startEquivOracle(
	ctx context.Context,
	origSHA string,
	origTestFiles map[string]struct{},
	budget *BudgetTracker,
	boardURL, liveBoardURL, token, starterSection string,
) <-chan testWriterOutcome {
	ch := make(chan testWriterOutcome, 1)
	go func() {
		defer close(ch)
		if exceeded, reason := budget.Exceeded(); exceeded {
			ch <- testWriterOutcome{err: fmt.Errorf("budget exceeded: %s", reason)}
			return
		}
		if ctx.Err() != nil {
			ch <- testWriterOutcome{err: ctx.Err()}
			return
		}
		wt, err := createWorktree(ctx, o.cfg.RepoDir, origSHA)
		if err != nil {
			ch <- testWriterOutcome{err: err}
			return
		}
		defer removeWorktree(o.cfg.RepoDir, wt)

		prompt := buildEquivOraclePrompt(o.cfg.Prompt, starterSection)
		twAgent := o.agentForRole("test-writer")
		wres, err := o.cfg.Backend.RunWorker(ctx, WorkerTask{
			WorkerID:       "w-equiv",
			Role:           "test-writer",
			Agent:          twAgent,
			Prompt:         prompt,
			WorkDir:        wt,
			BaseSHA:        origSHA,
			OwnedPaths:     []string{contractTestFilename},
			BoardURL:       boardURL,
			LiveBoardURL:   liveBoardURL,
			Token:          token,
			Model:          o.cfg.ModelWorker,
			Temperature:    o.cfg.Temperature,
			ThinkingBudget: o.cfg.ThinkingBudget,
			ThinkingLevel:  o.workerThinkingLevel(),
			MaxTurns:       DefaultEquivOracleMaxTurns,
		})
		budget.AddWorkerResult("w-equiv", o.costModelHint(o.cfg.ModelWorker, twAgent), wres)
		if err != nil && strings.TrimSpace(wres.Patch) == "" {
			ch <- testWriterOutcome{err: err}
			return
		}
		extractCtx, extractCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		content, cerr := extractEquivTest(extractCtx, wt, wres.Patch, origTestFiles)
		extractCancel()
		if cerr != nil && err != nil {
			cerr = err
		}
		ch <- testWriterOutcome{content: content, err: cerr}
	}()
	return ch
}

func buildEquivOraclePrompt(rootPrompt, starterSection string) string {
	var sb strings.Builder
	sb.WriteString("You are the differential equivalence oracle writer (w-equiv) running in parallel with optimization workers.\n")
	sb.WriteString("Your ONLY deliverable is a fast, thorough differential equivalence test file at /workspace/swarm_contract_test.go that catches any optimization violating exact semantics.\n\n")
	sb.WriteString("Strict rules:\n")
	sb.WriteString("- Write ONLY /workspace/swarm_contract_test.go. Do NOT modify any starter .go file or go.mod, and NEVER create a nested go.mod.\n")
	sb.WriteString("- Match the exact package name declared in the starter .go files in /workspace and use ONLY the Go standard library.\n")
	sb.WriteString("- Call ONLY exported package APIs (NEVER reference unexported functions, types, or struct fields from the starter implementation because optimizations will rewrite the internals).\n")
	sb.WriteString("- Prefix all helper functions and types in swarm_contract_test.go with `equiv` (e.g. `equivRef...`) so they never collide with package symbols, and do NOT define any `Benchmark*` functions.\n")
	sb.WriteString("- Build a clean, independent naive reference oracle inside swarm_contract_test.go directly from PROMPT.md and the starter reference code, and test EVERY exported method for exact agreement.\n")
	sb.WriteString("- Explicitly test ALL subtle edge cases:\n")
	sb.WriteString("  1. Empty filter strings (`\"\"` matching all items/services/regions) as well as specific and non-existent filters.\n")
	sb.WriteString("  2. Empty ranges (`min >= max`, out-of-bounds ranges matching 0 rows), exact half-open boundaries (`ts == min` included, `ts == max` excluded), empty (0-row) and 1-row inputs.\n")
	sb.WriteString("  3. Ordering, tie-breaking, `k <= 0`, `k` larger than distinct items, threshold boundaries, and exact numeric/percentile calculations.\n")
	sb.WriteString("  4. Input slice immutability: clone input slices before construction/queries and assert the caller's slice is completely unmodified afterward.\n")
	sb.WriteString("  5. Concurrent `-race` safety: invoke all exported query methods concurrently from multiple goroutines on the same instance.\n")
	sb.WriteString("  6. Randomized / multi-seed differential checks comparing the implementation against your inline `equivRef*` reference oracle.\n")
	sb.WriteString("- When comparing slice results in differential equivalence tests, treat nil and empty slice (len == 0) as equal — do NOT fail reflect.DeepEqual on nil vs []T{}. Also test n=0 / empty input to catch divide-by-zero.\n")
	sb.WriteString("- Keep test datasets small-to-medium (e.g. 50-500 rows plus 0-row/1-row edge cases) so `go test -race -timeout 30s ./...` finishes in < 3s even on the slow starter reference code.\n")
	sb.WriteString("- Run `go test -race -timeout 30s ./...` at /workspace against the starter reference code until every test passes 100% cleanly, then call done immediately.\n")
	if starterSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", starterSection)
	}
	fmt.Fprintf(&sb, "\nPROMPT.md specification:\n%s\n", rootPrompt)
	return sb.String()
}

func extractEquivTest(ctx context.Context, wt, patch string, origTestFiles map[string]struct{}) (string, error) {
	if strings.TrimSpace(patch) != "" {
		if _, err := os.Stat(filepath.Join(wt, contractTestFilename)); err != nil {
			cmd := exec.CommandContext(ctx, "git", "apply", "--whitespace=nowarn", "-")
			cmd.Dir = wt
			cmd.Stdin = strings.NewReader(patch)
			_, _ = cmd.CombinedOutput()
		}
	}
	target := filepath.Join(wt, contractTestFilename)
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
	return "", fmt.Errorf("w-equiv did not produce %s", contractTestFilename)
}

func hasValidGoTestSource(src string) bool {
	if strings.TrimSpace(src) == "" {
		return false
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, contractTestFilename, src, 0)
	if err != nil {
		return false
	}
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, "Test") && fn.Body != nil && len(fn.Body.List) > 0 {
			return true
		}
	}
	return false
}

// validateEquivOracle verifies that w-equiv's swarm_contract_test.go parses,
// contains at least one Test* function, and passes under `go test -race -timeout 30s ./...`
// against the unmodified starter reference code at origSHA.
func (o *Orchestrator) validateEquivOracle(
	ctx context.Context,
	origSHA string,
	content string,
) (string, error) {
	if !hasValidGoTestSource(content) {
		return "", fmt.Errorf("%s has no valid Go Test* functions", contractTestFilename)
	}
	wt, err := createWorktree(ctx, o.cfg.RepoDir, origSHA)
	if err != nil {
		return "", err
	}
	defer removeWorktree(o.cfg.RepoDir, wt)

	testPath := filepath.Join(wt, contractTestFilename)
	if err := os.WriteFile(testPath, []byte(content), 0o644); err != nil {
		return "", err
	}
	env := withLocalToolchainEnv(o.cfg.Env)
	out, runErr := o.runEvalCmd(ctx, wt, env, equivEvalCmdTimeout, equivTestCmd[0], equivTestCmd[1:]...)
	if runErr != nil {
		if cleaned, cerr := gate.CleanUnusedImports(wt, out); cerr == nil && cleaned {
			out, runErr = o.runEvalCmd(ctx, wt, env, equivEvalCmdTimeout, equivTestCmd[0], equivTestCmd[1:]...)
			if runErr == nil {
				if updated, rerr := os.ReadFile(testPath); rerr == nil && len(bytes.TrimSpace(updated)) > 0 {
					content = string(updated)
				}
			}
		}
	}
	if runErr != nil || strings.Contains(out, "WARNING: DATA RACE") {
		return "", fmt.Errorf("failed on starter reference: %s", truncateError(strings.TrimSpace(out), 512))
	}
	return content, nil
}

// checkSpecEquivalence applies candidate patch onto an isolated worktree at
// origSHA, strips any agent-created *_test.go files, installs the validated
// swarm_contract_test.go oracle, and runs `go test -race -timeout 30s ./...`.
func (o *Orchestrator) checkSpecEquivalence(
	ctx context.Context,
	origSHA string,
	origTestFiles map[string]struct{},
	patch string,
	equivTestContent string,
) (bool, string, string) {
	wt, err := createWorktree(ctx, o.cfg.RepoDir, origSHA)
	if err != nil {
		return false, "", fmt.Sprintf("equivalence worktree error: %v", err)
	}
	defer removeWorktree(o.cfg.RepoDir, wt)

	if out, aerr := applyPatchInDir(ctx, wt, patch); aerr != nil {
		return false, out, fmt.Sprintf("equivalence patch apply failed: %v", aerr)
	}
	_, _ = gate.StripNewTestFilesFromDir(wt, origTestFiles)

	if err := os.WriteFile(filepath.Join(wt, contractTestFilename), []byte(equivTestContent), 0o644); err != nil {
		return false, "", fmt.Sprintf("write %s: %v", contractTestFilename, err)
	}

	env := withLocalToolchainEnv(o.cfg.Env)
	out, runErr := o.runEvalCmd(ctx, wt, env, equivEvalCmdTimeout, equivTestCmd[0], equivTestCmd[1:]...)
	if runErr != nil {
		if cleaned, cerr := gate.CleanUnusedImports(wt, out); cerr == nil && cleaned {
			out, runErr = o.runEvalCmd(ctx, wt, env, equivEvalCmdTimeout, equivTestCmd[0], equivTestCmd[1:]...)
		}
	}
	if runErr != nil {
		return false, out, fmt.Sprintf("equivalence check failed (%s): %v", contractTestFilename, runErr)
	}
	if strings.Contains(out, "WARNING: DATA RACE") {
		return false, out, fmt.Sprintf("equivalence check detected DATA RACE (%s)", contractTestFilename)
	}
	return true, out, ""
}
