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
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/gate"
)

const (
	DefaultAuditorMaxTurns       = 4
	maxAuditDiffBytes            = 40 * 1024
	maxAuditTestBytes            = 24 * 1024
	maxAuditPerDualTestBytes     = 16 * 1024
	maxAuditGaps                 = 5
	auditLowThinkingRemainingCap = 120 * time.Second
)

var auditRaceVerifyCmd = []string{"go", "test", "-race", "-count=1", "-timeout", "45s", "./..."}

// SpecAuditResult is the structured JSON verdict returned by w-review.
type SpecAuditResult struct {
	Verdict string   `json:"verdict"`
	Gaps    []string `json:"gaps,omitempty"`
}

func (o *Orchestrator) useSpecAuditor() bool {
	if o.cfg.WithSpecAuditor != nil {
		return *o.cfg.WithSpecAuditor
	}
	return true
}

// runSpecAudit runs a fast adversarial spec audit (w-review) after
// swarm_contract_test.go passes at the post-wave barrier. If concrete gaps are
// found, it runs one targeted integrator-audit pass while swarm_contract_test.go
// is still present (and rolls back on regression so a passing implementation is
// never broken).
func (o *Orchestrator) runSpecAudit(
	ctx context.Context,
	pb phaseBudget,
	b board.Store,
	g *gate.Gate,
	budget *BudgetTracker,
	boardURL, liveBoardURL, token string,
	merged *atomic.Int64,
) {
	if !o.useSpecAuditor() {
		return
	}
	if ctx.Err() != nil {
		return
	}
	if exceeded, reason := budget.Exceeded(); exceeded {
		postBoardFinding(ctx, b, "spec auditor (w-review) skipped: "+reason)
		return
	}
	if !pb.hasSpecAuditorBudget(time.Now()) {
		postBoardFinding(ctx, b, fmt.Sprintf("spec auditor (w-review) skipped: remaining wall budget below %s threshold", pb.specAuditorMinRemaining().Round(time.Second)))
		return
	}

	baseSHA := g.BaseSHA()
	contractTests := readInstalledContractTests(o.cfg.RepoDir)
	contractFilenames := contractTestFilenames(contractTests)
	hasContractTest := len(contractFilenames) > 0

	diff, err := gitDiffExcludingFiles(ctx, o.cfg.RepoDir, g.OrigBaseSHA(), baseSHA, contractFilenames)
	if err != nil {
		postBoardFinding(ctx, b, "spec auditor skipped: diff failed: "+err.Error())
		return
	}

	wt, err := createWorktree(ctx, o.cfg.RepoDir, baseSHA)
	if err != nil {
		return
	}
	var basePatch string
	if baseSHA != g.OrigBaseSHA() {
		if p, perr := gitDiffBetween(ctx, o.cfg.RepoDir, g.OrigBaseSHA(), baseSHA); perr == nil {
			basePatch = p
		}
	}

	auditCtx, cancelAudit := withPhaseTimeout(ctx, pb.auditorTimeout(time.Now()))
	auditPrompt := buildSpecAuditPrompt(o.cfg.Prompt, diff, contractTests)
	auditAgent := o.agentForRole("auditor")
	auditModel := o.modelForAuditor()
	wres, werr := o.cfg.Backend.RunWorker(auditCtx, WorkerTask{
		WorkerID:       "w-review",
		Role:           "auditor",
		Agent:          auditAgent,
		AllowTextOnly:  true,
		Prompt:         auditPrompt,
		WorkDir:        wt,
		BaseSHA:        baseSHA,
		BasePatch:      basePatch,
		BoardURL:       boardURL,
		Token:          token,
		Model:          auditModel,
		Temperature:    o.cfg.Temperature,
		ThinkingBudget: o.cfg.ThinkingBudget,
		ThinkingLevel:  o.workerThinkingLevel(),
		MaxTurns:       o.maxTurnsForRole("auditor"),
	})
	cancelAudit()
	removeWorktree(o.cfg.RepoDir, wt)
	budget.AddWorkerResult("w-review", CostModelHint(auditModel, auditAgent), wres)

	if werr != nil {
		postBoardFinding(ctx, b, "spec auditor (w-review) skipped: "+werr.Error())
		return
	}

	audit, perr := parseSpecAuditResult(wres.Summary)
	if perr != nil {
		return
	}
	if audit.Verdict == "PASS" || len(audit.Gaps) == 0 {
		postBoardFinding(ctx, b, "spec auditor (w-review): PASS (0 gaps)")
		return
	}

	postBoardFinding(ctx, b, fmt.Sprintf("spec auditor (w-review) found %d gap(s): %s", len(audit.Gaps), strings.Join(audit.Gaps, " | ")))
	if ctx.Err() != nil {
		return
	}
	if exceeded, reason := budget.Exceeded(); exceeded {
		postBoardFinding(ctx, b, "integrator-audit skipped: "+reason)
		return
	}

	preAuditSHA := g.BaseSHA()
	preAuditTestCounts := make(map[string]int, len(contractTests))
	for _, cf := range contractTests {
		preAuditTestCounts[cf.Filename] = countGoTestFuncs(cf.Filename, cf.Content)
	}
	iwt, err := createWorktree(ctx, o.cfg.RepoDir, preAuditSHA)
	if err != nil {
		return
	}
	repairPrompt := buildAuditRepairPrompt(o.cfg.Prompt, audit.Gaps, FormatStarterFiles(iwt), contractFilenames)
	integAgent := o.agentForRole("integrator")
	integModel := o.modelForIntegrator(o.cfg.ModelWorker)
	repairCtx := ctx
	cancelRepair := func() {}
	if dl, ok := ctx.Deadline(); ok {
		if rem := time.Until(dl); rem > 30*time.Second {
			repairCtx, cancelRepair = context.WithTimeout(ctx, rem-15*time.Second)
		}
	}
	auditThinkingLevel := o.thinkingLevelForRole("integrator")
	if workerTL := o.workerThinkingLevel(); workerTL != "" {
		var rem time.Duration
		hasRem := false
		if pb.enabled {
			rem = pb.remaining(time.Now())
			hasRem = true
		}
		if dl, ok := ctx.Deadline(); ok {
			if d := time.Until(dl); !hasRem || d < rem {
				rem = d
				hasRem = true
			}
		}
		if hasRem && rem < auditLowThinkingRemainingCap {
			auditThinkingLevel = workerTL
		}
	}
	ires, ierr := o.cfg.Backend.RunWorker(repairCtx, WorkerTask{
		WorkerID:       "integrator-audit",
		Role:           "integrator",
		Agent:          integAgent,
		Prompt:         repairPrompt,
		WorkDir:        iwt,
		BaseSHA:        preAuditSHA,
		BasePatch:      basePatch,
		BoardURL:       boardURL,
		LiveBoardURL:   liveBoardURL,
		Token:          token,
		Model:          integModel,
		Temperature:    o.cfg.Temperature,
		ThinkingBudget: o.cfg.ThinkingBudget,
		ThinkingLevel:  auditThinkingLevel,
		MaxTurns:       o.maxTurnsForRole("integrator"),
	})
	cancelRepair()
	budget.AddWorkerResult("integrator-audit", CostModelHint(integModel, integAgent), ires)

	patch := ires.Patch
	salvaged := ierr != nil && ctx.Err() == nil && strings.TrimSpace(patch) != ""
	if ierr == nil && patch == "" {
		patch, ierr = gate.CaptureDiff(ctx, iwt)
	}
	removeWorktree(o.cfg.RepoDir, iwt)

	if (ierr != nil && !salvaged) || strings.TrimSpace(patch) == "" {
		return
	}
	if salvaged {
		postBoardFinding(ctx, b, fmt.Sprintf("salvaged partial diff from integrator-audit (%d bytes) after: %s", len(patch), truncateError(ierr.Error(), 160)))
	}
	if hasContractTest {
		if deletedFile, ok := patchDeletesAnyFile(patch, contractFilenames); ok {
			postBoardFinding(ctx, b, "integrator-audit rejected: attempted to delete "+deletedFile)
			return
		}
	}

	gres := g.Submit(ctx, gate.Submission{
		Worker:     "integrator-audit",
		BaseSHA:    preAuditSHA,
		Patch:      patch,
		Summary:    ires.Summary,
		SkipVerify: true,
	})
	if !gres.Accepted {
		postBoardFinding(ctx, b, "integrator-audit patch rejected: "+gres.Error)
		return
	}
	if hasContractTest {
		if badFile, ok := invalidContractTestFile(o.cfg.RepoDir, contractFilenames); ok {
			_ = g.ResetBase(context.WithoutCancel(ctx), preAuditSHA)
			postBoardFinding(context.WithoutCancel(ctx), b, "integrator-audit rolled back: removed all tests from "+badFile)
			return
		}
		for _, cf := range contractTests {
			wantCount := preAuditTestCounts[cf.Filename]
			if wantCount <= 0 {
				continue
			}
			postData, rerr := os.ReadFile(filepath.Join(o.cfg.RepoDir, cf.Filename))
			if rerr != nil || countGoTestFuncs(cf.Filename, string(postData)) < wantCount {
				_ = g.ResetBase(context.WithoutCancel(ctx), preAuditSHA)
				postBoardFinding(context.WithoutCancel(ctx), b, fmt.Sprintf("integrator-audit rolled back: reduced test coverage in %s", cf.Filename))
				return
			}
		}
	}
	if builds, _ := g.CheckGoBuild(ctx); !builds {
		_ = g.ResetBase(context.WithoutCancel(ctx), preAuditSHA)
		postBoardFinding(context.WithoutCancel(ctx), b, "integrator-audit failed go build ./...; rolled back to pre-audit passing commit")
		return
	}

	vres := g.VerifyWith(ctx, auditRaceVerifyCmd, "GOTOOLCHAIN=local")
	if !vres.Accepted || hasRaceOutput(vres.Output) || (salvaged && strings.Contains(vres.Output, "[no test files]")) {
		_ = g.ResetBase(context.WithoutCancel(ctx), preAuditSHA)
		postBoardFinding(context.WithoutCancel(ctx), b, "integrator-audit failed `go test -race -count=1 -timeout 45s ./...` verification; rolled back to pre-audit passing commit")
		return
	}
	if salvaged && vres.Duration < 10*time.Second && ctx.Err() == nil {
		runSecond := true
		if dl, ok := ctx.Deadline(); ok && time.Until(dl) < 2*vres.Duration+5*time.Second {
			runSecond = false
		}
		if runSecond {
			vres2 := g.VerifyWith(ctx, auditRaceVerifyCmd, "GOTOOLCHAIN=local")
			if !vres2.Accepted || hasRaceOutput(vres2.Output) {
				_ = g.ResetBase(context.WithoutCancel(ctx), preAuditSHA)
				postBoardFinding(context.WithoutCancel(ctx), b, "salvaged integrator-audit failed repeat `go test -race -count=1 -timeout 45s ./...` verification; rolled back to pre-audit passing commit")
				return
			}
		}
	}
	merged.Add(1)
	postBoardFinding(ctx, b, fmt.Sprintf("integrator-audit resolved %d spec audit gap(s) and passed under -race -count=1", len(audit.Gaps)))
}

func hasRaceOutput(out string) bool {
	return strings.Contains(out, "WARNING: DATA RACE") || strings.Contains(out, "DATA RACE")
}

func countGoTestFuncs(filename, src string) int {
	if strings.TrimSpace(src) == "" {
		return 0
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, filename, src, 0)
	if err != nil {
		return 0
	}
	count := 0
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, "Test") && fn.Body != nil && len(fn.Body.List) > 0 {
			count++
		}
	}
	return count
}

func buildSpecAuditPrompt(rootPrompt, diff string, contractTests []contractTestFile) string {
	var sb strings.Builder
	sb.WriteString("You are an adversarial requirement-checklist specification auditor (w-review).\n")
	if len(contractTests) > 0 {
		names := contractTestFilenames(contractTests)
		fmt.Fprintf(&sb, "Your job is to perform a deterministic requirement-by-requirement coverage audit across PROMPT.md, the current implementation git diff, and the contract test suite (%s).\n", strings.Join(names, ", "))
	} else {
		sb.WriteString("Your job is to perform a deterministic requirement-by-requirement coverage audit across PROMPT.md and the current implementation git diff.\n")
	}
	sb.WriteString("Do NOT edit files and do NOT run tests.\n\n")
	sb.WriteString("Audit method (execute systematically before emitting JSON):\n")
	sb.WriteString("1. Extract every distinct concrete requirement, exported API behavior, error code, SQL/protocol clause, boundary condition, durability/reopen invariant, and concurrency/lifecycle rule from PROMPT.md.\n")
	if len(contractTests) > 0 {
		sb.WriteString("2. For EACH requirement, check BOTH: (a) is it accurately and completely implemented in the git diff, AND (b) is it explicitly tested and asserted in swarm_contract_*_test.go?\n")
		sb.WriteString("3. Flag any requirement that is missing/broken in the diff OR untested in swarm_contract_*_test.go, prioritizing: (i) wrong/missing spec behavior or error codes, (ii) untested spec clauses or boundary values, and (iii) untested concurrency, crash+reopen, partition, backpressure/deadlock, or lifecycle edge cases.\n")
	} else {
		sb.WriteString("2. For EACH requirement, verify whether it is accurately and completely implemented in the git diff.\n")
		sb.WriteString("3. Flag any requirement that is missing, broken, or vulnerable to error-code, boundary, durability/reopen, or concurrency/race bugs.\n")
	}
	sb.WriteString("\nReply with ONLY a single compact JSON object matching this exact schema (no prose outside the JSON):\n")
	sb.WriteString(`{"verdict": "PASS" | "GAPS", "gaps": ["concrete missing/broken requirement or untested spec clause naming the exact PROMPT.md requirement"]}`)
	sb.WriteString("\n\nRules:\n")
	sb.WriteString("- Return \"verdict\": \"PASS\" and \"gaps\": [] ONLY if every concrete requirement in PROMPT.md is both implemented correctly in the diff and explicitly covered by tests.\n")
	sb.WriteString("- Otherwise return \"verdict\": \"GAPS\" with at most 5 specific, high-signal, actionable gaps (skip style nits or non-requirements).\n")
	fmt.Fprintf(&sb, "\nPROMPT.md specification:\n%s\n", rootPrompt)
	if trimmedDiff := strings.TrimSpace(diff); trimmedDiff != "" {
		fmt.Fprintf(&sb, "\nCurrent git diff:\n```diff\n%s\n```\n", truncateHeadTailError(trimmedDiff, maxAuditDiffBytes))
	} else {
		sb.WriteString("\nCurrent git diff: (empty)\n")
	}
	perFileBudget := maxAuditTestBytes
	if len(contractTests) > 1 {
		perFileBudget = maxAuditPerDualTestBytes
	}
	for _, cf := range contractTests {
		if trimmedTest := strings.TrimSpace(cf.Content); trimmedTest != "" {
			fmt.Fprintf(&sb, "\nCurrent %s:\n```go\n%s\n```\n", cf.Filename, truncateHeadTailError(trimmedTest, perFileBudget))
		}
	}
	return sb.String()
}

func buildAuditRepairPrompt(rootPrompt string, gaps []string, starterSection string, contractFiles []string) string {
	var sb strings.Builder
	sb.WriteString(rootPrompt)
	fmt.Fprintf(&sb, "\n\n%s\n", InPlaceEditRule)
	sb.WriteString("\nAdversarial spec audit (w-review) identified the following concrete gaps against PROMPT.md:\n")
	for i, gap := range gaps {
		fmt.Fprintf(&sb, "%d. %s\n", i+1, gap)
	}
	sb.WriteString("\nInstructions:\n")
	if len(contractFiles) > 0 {
		filesLabel := strings.Join(contractFiles, ", ")
		fmt.Fprintf(&sb, "- Add targeted, concurrent `-race` stress tests (spawning multiple goroutines exercising every newly-fixed gap, flush/compaction/background/lifecycle, and read/write path concurrently — not just single-threaded tests) to %s covering each gap above (keep `spec*` / `chaos*` helper prefixes distinct if both files exist so symbols never collide).\n", filesLabel)
	} else {
		sb.WriteString("- Add temporary concurrent `-race` stress tests (multiple goroutines exercising every newly-fixed gap and background/read/write path concurrently) to verify your changes before calling done.\n")
	}
	sb.WriteString("- Fix any uncovered bugs or missing requirements in the implementation files without introducing data races (never mix atomic and non-atomic access on shared fields or read mutable shared state outside the protecting lock).\n")
	sb.WriteString("- Do NOT change or remove any starter exported function, method, struct field, or interface signature.\n")
	if len(contractFiles) > 0 {
		fmt.Fprintf(&sb, "- Do NOT delete %s or weaken existing passing tests.\n", strings.Join(contractFiles, ", "))
	}
	sb.WriteString("- Run `go test -race -count=1 -timeout 45s ./...` at the repo root until all tests pass with zero data races, then call done.\n")
	if starterSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", starterSection)
	}
	return sb.String()
}

func parseSpecAuditResult(raw string) (*SpecAuditResult, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, fmt.Errorf("empty audit response")
	}
	if idx := strings.Index(s, "```"); idx != -1 {
		rest := s[idx+3:]
		if nl := strings.IndexByte(rest, '\n'); nl != -1 {
			rest = rest[nl+1:]
		}
		if end := strings.Index(rest, "```"); end != -1 {
			s = strings.TrimSpace(rest[:end])
		}
	}
	if !strings.HasPrefix(s, "{") {
		start := strings.IndexByte(s, '{')
		end := strings.LastIndexByte(s, '}')
		if start == -1 || end <= start {
			return nil, fmt.Errorf("no JSON object found in audit response")
		}
		s = s[start : end+1]
	}

	var res SpecAuditResult
	if err := json.Unmarshal([]byte(s), &res); err != nil {
		return nil, err
	}
	verdict := strings.ToUpper(strings.TrimSpace(res.Verdict))
	if verdict == "PASS" {
		return &SpecAuditResult{Verdict: "PASS"}, nil
	}
	seen := make(map[string]bool, len(res.Gaps))
	var cleaned []string
	for _, g := range res.Gaps {
		g = strings.TrimSpace(g)
		if g == "" || seen[g] {
			continue
		}
		seen[g] = true
		cleaned = append(cleaned, g)
		if len(cleaned) >= maxAuditGaps {
			break
		}
	}
	if len(cleaned) == 0 {
		return &SpecAuditResult{Verdict: "PASS"}, nil
	}
	return &SpecAuditResult{Verdict: "GAPS", Gaps: cleaned}, nil
}

func gitDiffExcludingFiles(ctx context.Context, repoDir, fromSHA, toSHA string, excludePaths []string) (string, error) {
	args := []string{"-C", repoDir, "diff", fromSHA, toSHA}
	var excludes []string
	for _, p := range excludePaths {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			excludes = append(excludes, ":!"+filepath.ToSlash(filepath.Clean(trimmed)))
		}
	}
	if len(excludes) > 0 {
		args = append(args, "--", ".")
		args = append(args, excludes...)
	}
	out, err := exec.CommandContext(ctx, "git", args...).Output()
	if err != nil {
		return "", err
	}
	return string(out), nil
}
