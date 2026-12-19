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
	"strings"
	"sync/atomic"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/fastagent"
	"github.com/google/ax/internal/swarm/gate"
)

const (
	contractTestFilename    = "swarm_contract_test.go"
	maxContractRepairRounds = 2
	maxRepairOutputBytes    = 8192
)

var (
	contractTestCmd = []string{"go", "test", "-race", "-v", "-timeout", "45s", "./..."}
	failTestLineRe  = regexp.MustCompile(`(?m)^--- FAIL:\s+(\S+)`)
)

type testWriterOutcome struct {
	content string
	err     error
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

// startTestWriter launches w-test asynchronously against Wave 0's starting
// BaseSHA so it executes completely in parallel with implementation waves.
func (o *Orchestrator) startTestWriter(
	ctx context.Context,
	g *gate.Gate,
	budget *BudgetTracker,
	boardURL, liveBoardURL, token, starterSection, sharedTypes, committedPath string,
	subtasks []SubtaskSpec,
) <-chan testWriterOutcome {
	ch := make(chan testWriterOutcome, 1)
	baseSHA := g.BaseSHA()
	var basePatch string
	if baseSHA != g.OrigBaseSHA() {
		if p, perr := gitDiffBetween(ctx, o.cfg.RepoDir, g.OrigBaseSHA(), baseSHA); perr == nil {
			basePatch = p
		}
	}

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
		wt, err := createWorktree(ctx, o.cfg.RepoDir, baseSHA)
		if err != nil {
			ch <- testWriterOutcome{err: err}
			return
		}
		defer removeWorktree(o.cfg.RepoDir, wt)

		prompt := buildTestWriterPrompt(o.cfg.Prompt, starterSection, sharedTypes, committedPath, subtasks)
		wres, err := o.cfg.Backend.RunWorker(ctx, WorkerTask{
			WorkerID:       "w-test",
			Role:           "test-writer",
			Agent:          o.agentForRole("test-writer"),
			Prompt:         prompt,
			WorkDir:        wt,
			BaseSHA:        baseSHA,
			BasePatch:      basePatch,
			OwnedPaths:     []string{contractTestFilename},
			BoardURL:       boardURL,
			LiveBoardURL:   liveBoardURL,
			Token:          token,
			Model:          o.cfg.ModelWorker,
			Temperature:    o.cfg.Temperature,
			ThinkingBudget: o.cfg.ThinkingBudget,
			ThinkingLevel:  o.thinkingLevelForRole("test-writer"),
			MaxTurns:       o.maxTurnsForRole("test-writer"),
		})
		budget.AddResult(wres)
		if err != nil {
			ch <- testWriterOutcome{err: err}
			return
		}
		content, cerr := extractContractTest(ctx, wt, wres.Patch)
		ch <- testWriterOutcome{content: content, err: cerr}
	}()
	return ch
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
	sb.WriteString("- IMPORTANT: Implementers are editing the starter stubs in parallel right now. Do NOT expect `go test ./...` to pass yet, and do NOT weaken assertions to match unimplemented stubs. Once /workspace/swarm_contract_test.go is written and clean, call done immediately.\n")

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

func extractContractTest(ctx context.Context, wt, patch string) (string, error) {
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
	// Fallback if w-test created another *_test.go file at repo root.
	entries, err := os.ReadDir(wt)
	if err != nil {
		return "", err
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if strings.HasSuffix(name, "_test.go") && !strings.HasPrefix(name, ".") {
			data, rerr := os.ReadFile(filepath.Join(wt, name))
			if rerr == nil && len(bytes.TrimSpace(data)) > 0 {
				return string(data), nil
			}
		}
	}
	return "", fmt.Errorf("w-test did not produce %s", contractTestFilename)
}

// runContractTestBarrier installs swarm_contract_test.go onto the staging
// branch, runs `go test -race -timeout 45s ./...`, and runs up to 2 targeted
// repair rounds (integrator-r1, integrator-r2) on failure. Before returning,
// swarm_contract_test.go is unconditionally removed from the repo and diff.
func (o *Orchestrator) runContractTestBarrier(
	ctx context.Context,
	pb phaseBudget,
	b board.Store,
	g *gate.Gate,
	budget *BudgetTracker,
	boardURL, liveBoardURL, token, contractTestContent string,
	incomplete []incompleteSubtask,
	merged *atomic.Int64,
) (bool, string) {
	if _, err := g.CommitBaseFile(ctx, contractTestFilename, contractTestContent, "swarm(w-test): add temporary contract tests"); err != nil {
		postBoardFinding(ctx, b, "contract test install skipped: "+err.Error())
		return false, ""
	}
	cleanedUp := false
	cleanup := func() {
		if cleanedUp {
			return
		}
		cleanedUp = true
		_, _ = g.RemoveBaseFile(context.WithoutCancel(ctx), contractTestFilename, "swarm: remove temporary contract tests")
	}
	defer cleanup()

	needTakeover := hasMissingOwnedFiles(incomplete)
	vres := g.VerifyWith(ctx, contractTestCmd, "GOTOOLCHAIN=local")
	if vres.Accepted && !needTakeover {
		postBoardFinding(ctx, b, "contract tests (swarm_contract_test.go) passed under -race")
		o.runSpecAudit(ctx, pb, b, g, budget, boardURL, liveBoardURL, token, merged)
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
		prompt := buildContractRepairPrompt(o.cfg.Prompt, round, failingTests, vres.Error, vres.Output, repoStatus, starterSection, remainingIncomplete)

		wres, werr := o.cfg.Backend.RunWorker(ctx, WorkerTask{
			WorkerID:       workerID,
			Role:           "integrator",
			Agent:          o.agentForRole("integrator"),
			Prompt:         prompt,
			WorkDir:        wt,
			BaseSHA:        baseSHA,
			BasePatch:      basePatch,
			BoardURL:       boardURL,
			LiveBoardURL:   liveBoardURL,
			Token:          token,
			Model:          o.modelForIntegrator(o.cfg.ModelWorker),
			Temperature:    o.cfg.Temperature,
			ThinkingBudget: o.cfg.ThinkingBudget,
			ThinkingLevel:  o.thinkingLevelForRole("integrator"),
			MaxTurns:       o.maxTurnsForRole("integrator"),
		})
		budget.AddResult(wres)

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
		if patchDeletesFile(patch, contractTestFilename) {
			vres.Error = fmt.Sprintf("rejected: %s deleted %s; fix the implementation or mistaken test assertion instead", workerID, contractTestFilename)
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
		if !hasValidContractTests(o.cfg.RepoDir) {
			_ = g.ResetBase(context.WithoutCancel(ctx), baseSHA)
			vres.Error = fmt.Sprintf("rejected: %s removed all tests from %s; fix the underlying bug or mistaken assertion instead", workerID, contractTestFilename)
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
			o.runSpecAudit(ctx, pb, b, g, budget, boardURL, liveBoardURL, token, merged)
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

func buildContractRepairPrompt(rootPrompt string, round int, failingTests []string, errMsg, testOutput, repoStatus, starterSection string, incomplete []incompleteSubtask) string {
	var sb strings.Builder
	sb.WriteString(rootPrompt)
	fmt.Fprintf(&sb, "\n\n%s\n", InPlaceEditRule)
	if incSection := formatIncompleteSubtasks(incomplete); incSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", incSection)
	}
	if strings.TrimSpace(errMsg) == "" && len(failingTests) == 0 && len(incomplete) > 0 {
		fmt.Fprintf(&sb, "\nIntegration repair round %d/%d: parallel implementation waves completed with incomplete subtasks listed above. Implement their missing files and verify with `go test -race -timeout 45s ./...` against %s.\n", round, maxContractRepairRounds, contractTestFilename)
	} else {
		fmt.Fprintf(&sb, "\nIntegration repair round %d/%d: parallel implementation waves were merged and tested with `go test -race -timeout 45s ./...` against %s, which failed.\n", round, maxContractRepairRounds, contractTestFilename)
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
	sb.WriteString("- You may also fix a mistaken assumption in swarm_contract_test.go ONLY if the contract test itself contradicts PROMPT.md. Do NOT delete swarm_contract_test.go or weaken valid tests.\n")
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

func hasValidContractTests(repoDir string) bool {
	data, err := os.ReadFile(filepath.Join(repoDir, contractTestFilename))
	if err != nil || len(bytes.TrimSpace(data)) == 0 {
		return false
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, contractTestFilename, data, 0)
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
