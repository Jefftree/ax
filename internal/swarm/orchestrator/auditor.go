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
	"github.com/google/ax/internal/swarm/fastagent"
	"github.com/google/ax/internal/swarm/gate"
)

const (
	DefaultAuditorMaxTurns         = 4
	DefaultAuditIntegratorMaxTurns = 22
	maxAuditDiffBytes              = 128 * 1024
	maxAuditTestBytes              = 24 * 1024
	maxAuditPerDualTestBytes       = 16 * 1024
	maxAuditGaps                   = 5
	minAuditEscalationHeadroom     = 90 * time.Second
	minAuditRollbackEscalationRem  = 45 * time.Second
)

var (
	auditRaceVerifyCmd       = []string{"go", "test", "-race", "-count=1", "-timeout", "45s", "./..."}
	auditRaceRepeatVerifyCmd = []string{"go", "test", "-race", "-count=2", "-timeout", "45s", "./..."}
	auditRaceStressVerifyCmd = []string{"go", "test", "-race", "-count=3", "-timeout", "45s", "./..."}

	auditFastRaceThreshold   = 10 * time.Second
	auditMediumRaceThreshold = 20 * time.Second
)

// SpecAuditResult is the structured JSON verdict returned by w-review.
type SpecAuditResult struct {
	Verdict string   `json:"verdict"`
	Gaps    []string `json:"gaps,omitempty"`
}

type specAuditOutcome struct {
	ran                bool
	gaps               []string
	escalated          bool
	escalationImproved bool
}

type auditRepairSpec struct {
	workerID       string
	agent          string
	model          string
	thinkingLevel  string
	maxTurns       int
	prompt         string
	repairTimeout  time.Duration
	preAuditSHA    string
	basePatch      string
	contractTests  []contractTestFile
	preAuditCounts map[string]int
}

type auditRepairOutcome struct {
	adopted    bool
	failReason string
	failOutput string
}

func (o *Orchestrator) useSpecAuditor() bool {
	if o.cfg.WithSpecAuditor != nil {
		return *o.cfg.WithSpecAuditor
	}
	return true
}

// runSpecAudit runs a fast adversarial spec audit (w-review) after
// swarm_contract_test.go passes at the post-wave barrier. If concrete gaps are
// found, it always runs fast surgical LOW integrator-audit first (audit-first
// discipline), escalating to synth-escalate only if integrator-audit fails,
// rolls back, or returns an empty patch AND escalation has not already fired in
// this swarm, gating adoption on immutable canonical oracles + CheckExportedAPI
// + adaptive -race -count=3 stress verification.
func (o *Orchestrator) runSpecAudit(
	ctx context.Context,
	pb phaseBudget,
	b board.Store,
	g *gate.Gate,
	budget *BudgetTracker,
	boardURL, liveBoardURL, token string,
	merged *atomic.Int64,
	alreadyEscalated bool,
) specAuditOutcome {
	var outcome specAuditOutcome
	if !o.useSpecAuditor() {
		return outcome
	}
	if ctx.Err() != nil {
		return outcome
	}
	if exceeded, reason := budget.Exceeded(); exceeded {
		postBoardFinding(ctx, b, "spec auditor (w-review) skipped: "+reason)
		return outcome
	}
	if !pb.hasSpecAuditorBudget(time.Now()) {
		postBoardFinding(ctx, b, fmt.Sprintf("spec auditor (w-review) skipped: remaining wall budget below %s threshold", pb.specAuditorMinRemaining().Round(time.Second)))
		return outcome
	}

	baseSHA := g.BaseSHA()
	contractTests := readInstalledContractTests(o.cfg.RepoDir)
	contractFilenames := contractTestFilenames(contractTests)

	diff, err := gitDiffExcludingFiles(ctx, o.cfg.RepoDir, g.OrigBaseSHA(), baseSHA, contractFilenames)
	if err != nil {
		postBoardFinding(ctx, b, "spec auditor skipped: diff failed: "+err.Error())
		return outcome
	}

	wt, err := createWorktree(ctx, o.cfg.RepoDir, baseSHA)
	if err != nil {
		return outcome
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
	auditThinkingLevel := o.auditorThinkingLevel(auditModel)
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
		FallbackModels: o.fallbackModelsFor(auditModel),
		Temperature:    o.cfg.Temperature,
		ThinkingBudget: o.cfg.ThinkingBudget,
		ThinkingLevel:  auditThinkingLevel,
		MaxTurns:       o.maxTurnsForRole("auditor"),
	})
	cancelAudit()
	removeWorktree(o.cfg.RepoDir, wt)
	budget.AddWorkerResult("w-review", o.costModelHint(auditModel, auditAgent), wres)

	if werr != nil {
		postBoardFinding(ctx, b, "spec auditor (w-review) skipped: "+werr.Error())
		return outcome
	}
	outcome.ran = true

	audit, perr := parseSpecAuditResult(wres.Summary)
	if perr != nil {
		return outcome
	}
	if audit.Verdict == "PASS" || len(audit.Gaps) == 0 {
		postBoardFinding(ctx, b, "spec auditor (w-review): PASS (0 gaps)")
		return outcome
	}
	outcome.gaps = audit.Gaps

	postBoardFinding(ctx, b, fmt.Sprintf("spec auditor (w-review) found %d gap(s): %s", len(audit.Gaps), strings.Join(audit.Gaps, " | ")))
	if ctx.Err() != nil {
		return outcome
	}
	if exceeded, reason := budget.Exceeded(); exceeded {
		postBoardFinding(ctx, b, "integrator-audit skipped: "+reason)
		return outcome
	}

	preAuditSHA := g.BaseSHA()
	preAuditTestCounts := make(map[string]int, len(contractTests))
	for _, cf := range contractTests {
		preAuditTestCounts[cf.Filename] = countGoTestFuncs(cf.Filename, cf.Content)
	}

	rem, hasRem := remainingWallBudget(ctx, pb, time.Now())
	escAgent, escModel := o.escalationTarget(o.modelForIntegrator(o.primaryModel()))
	canEscalateAudit := !alreadyEscalated && o.hasEscalation()

	auditThinkingLevel = o.workerThinkingLevel()
	var auditTimeout time.Duration
	if canEscalateAudit && pb.enabled && hasRem && rem > minAuditEscalationHeadroom {
		auditTimeout = max(min(rem/2, 90*time.Second), minAuditRollbackEscalationRem)
	}
	integAgent := o.agentForRole("integrator")
	integModel := o.modelForIntegrator(o.cfg.ModelWorker)
	auditCulpritFiles := localizeAuditCulpritFiles(o.cfg.RepoDir, "", audit.Gaps)
	repairPrompt := buildAuditRepairPrompt(o.cfg.Prompt, audit.Gaps, FormatLocalizedFiles(o.cfg.RepoDir, auditCulpritFiles, defaultLocalizedInlineBytes), contractFilenames)
	repairRes := o.runSpecAuditRepairPass(ctx, b, g, budget, boardURL, liveBoardURL, token, merged, len(audit.Gaps), auditRepairSpec{
		workerID:       "integrator-audit",
		agent:          integAgent,
		model:          integModel,
		thinkingLevel:  auditThinkingLevel,
		maxTurns:       o.maxTurnsForAuditIntegrator(),
		prompt:         repairPrompt,
		repairTimeout:  auditTimeout,
		preAuditSHA:    preAuditSHA,
		basePatch:      basePatch,
		contractTests:  contractTests,
		preAuditCounts: preAuditTestCounts,
	})
	if repairRes.adopted || !canEscalateAudit || ctx.Err() != nil {
		if !repairRes.adopted && alreadyEscalated && o.hasEscalation() && ctx.Err() == nil {
			postBoardFinding(ctx, b, "audit synth-escalate skipped: escalation already fired earlier in this swarm")
		}
		return outcome
	}

	// Audit-rollback escalation: integrator-audit failed, timed out without
	// committing, or rolled back on CheckExportedAPI / build / -race. Give
	// synth-escalate one focused pass with the gaps + localized failure trace.
	if exceeded, reason := budget.Exceeded(); exceeded {
		postBoardFinding(ctx, b, "audit synth-escalate skipped: "+reason)
		return outcome
	}
	remAfter, hasRemAfter := remainingWallBudget(ctx, pb, time.Now())
	if hasRemAfter && remAfter < minAuditRollbackEscalationRem {
		postBoardFinding(ctx, b, fmt.Sprintf("audit synth-escalate skipped: remaining wall budget below %s", minAuditRollbackEscalationRem))
		return outcome
	}
	postBoardFinding(ctx, b, fmt.Sprintf("integrator-audit did not land (%s); escalating to synth-escalate (agent=%s model=%s) for %d spec audit gap(s)", truncateError(repairRes.failReason, 120), escAgent, escModel, len(audit.Gaps)))
	culpritFiles := localizeAuditCulpritFiles(o.cfg.RepoDir, repairRes.failOutput, audit.Gaps)
	escPrompt := buildAuditEscalationPrompt(o.cfg.Prompt, audit.Gaps, repairRes.failReason, repairRes.failOutput, culpritFiles, FormatLocalizedFiles(o.cfg.RepoDir, culpritFiles, defaultLocalizedInlineBytes), contractFilenames)
	outcome.escalated = true
	escRes := o.runSpecAuditRepairPass(ctx, b, g, budget, boardURL, liveBoardURL, token, merged, len(audit.Gaps), auditRepairSpec{
		workerID:       "synth-escalate",
		agent:          escAgent,
		model:          escModel,
		thinkingLevel:  strings.TrimSpace(o.cfg.ThinkingLevel),
		maxTurns:       o.maxTurnsForEscalation(),
		prompt:         escPrompt,
		preAuditSHA:    preAuditSHA,
		basePatch:      basePatch,
		contractTests:  contractTests,
		preAuditCounts: preAuditTestCounts,
	})
	outcome.escalationImproved = escRes.adopted
	return outcome
}

func (o *Orchestrator) runSpecAuditRepairPass(
	ctx context.Context,
	b board.Store,
	g *gate.Gate,
	budget *BudgetTracker,
	boardURL, liveBoardURL, token string,
	merged *atomic.Int64,
	gapCount int,
	spec auditRepairSpec,
) auditRepairOutcome {
	contractFilenames := contractTestFilenames(spec.contractTests)
	hasContractTest := len(contractFilenames) > 0

	iwt, err := createWorktree(ctx, o.cfg.RepoDir, spec.preAuditSHA)
	if err != nil {
		return auditRepairOutcome{failReason: err.Error()}
	}

	repairCtx := ctx
	cancelRepair := func() {}
	if dl, ok := ctx.Deadline(); ok {
		if rem := time.Until(dl); rem > 30*time.Second {
			capDur := rem - 15*time.Second
			if spec.repairTimeout > 0 && spec.repairTimeout < capDur {
				capDur = spec.repairTimeout
			}
			repairCtx, cancelRepair = context.WithTimeout(ctx, capDur)
		} else if spec.repairTimeout > 0 && spec.repairTimeout < rem {
			repairCtx, cancelRepair = context.WithTimeout(ctx, spec.repairTimeout)
		}
	} else if spec.repairTimeout > 0 {
		repairCtx, cancelRepair = context.WithTimeout(ctx, spec.repairTimeout)
	}

	ires, ierr := o.cfg.Backend.RunWorker(repairCtx, WorkerTask{
		WorkerID:       spec.workerID,
		Role:           "integrator",
		Agent:          spec.agent,
		Prompt:         spec.prompt,
		WorkDir:        iwt,
		BaseSHA:        spec.preAuditSHA,
		BasePatch:      spec.basePatch,
		BoardURL:       boardURL,
		LiveBoardURL:   liveBoardURL,
		Token:          token,
		Model:          spec.model,
		FallbackModels: o.fallbackModelsFor(spec.model),
		Temperature:    o.cfg.Temperature,
		ThinkingBudget: o.cfg.ThinkingBudget,
		ThinkingLevel:  spec.thinkingLevel,
		MaxTurns:       spec.maxTurns,
	})
	cancelRepair()
	budget.AddWorkerResult(spec.workerID, o.costModelHint(spec.model, spec.agent), ires)

	patch := ires.Patch
	salvaged := ierr != nil && ctx.Err() == nil && strings.TrimSpace(patch) != ""
	if ierr == nil && patch == "" {
		patch, ierr = gate.CaptureDiff(ctx, iwt)
	}
	removeWorktree(o.cfg.RepoDir, iwt)

	if ierr != nil && !salvaged {
		return auditRepairOutcome{failReason: ierr.Error()}
	}
	if strings.TrimSpace(patch) == "" {
		return auditRepairOutcome{failReason: "empty patch"}
	}
	if salvaged {
		postBoardFinding(ctx, b, fmt.Sprintf("salvaged partial diff from %s (%d bytes) after: %s", spec.workerID, len(patch), truncateError(ierr.Error(), 160)))
	}
	if hasContractTest {
		if deletedFile, ok := patchDeletesAnyFile(patch, contractFilenames); ok {
			reason := "attempted to delete " + deletedFile
			postBoardFinding(ctx, b, spec.workerID+" rejected: "+reason)
			return auditRepairOutcome{failReason: reason}
		}
	}
	var strippedOracles []string
	patch, strippedOracles = gate.StripContractTestDiffs(patch)
	if len(strippedOracles) > 0 {
		postBoardFinding(context.WithoutCancel(ctx), b, fmt.Sprintf("[oracle-guard] stripped tampered test edit(s) from %s: %s", spec.workerID, strings.Join(strippedOracles, ", ")))
	}
	if strings.TrimSpace(patch) == "" {
		return auditRepairOutcome{failReason: "empty patch"}
	}

	gres := g.Submit(ctx, gate.Submission{
		Worker:     spec.workerID,
		BaseSHA:    spec.preAuditSHA,
		Patch:      patch,
		Summary:    ires.Summary,
		SkipVerify: true,
	})
	if !gres.Accepted {
		postBoardFinding(ctx, b, spec.workerID+" patch rejected: "+gres.Error)
		return auditRepairOutcome{failReason: gres.Error, failOutput: gres.Output}
	}
	if hasContractTest {
		if err := materializeCanonicalContractTests(o.cfg.RepoDir, spec.contractTests); err != nil {
			_ = g.ResetBase(context.WithoutCancel(ctx), spec.preAuditSHA)
			reason := fmt.Sprintf("failed to restore canonical contract tests: %v", err)
			postBoardFinding(context.WithoutCancel(ctx), b, spec.workerID+" rolled back: "+reason)
			return auditRepairOutcome{failReason: reason}
		}
		if badFile, ok := invalidContractTestFile(o.cfg.RepoDir, contractFilenames); ok {
			_ = g.ResetBase(context.WithoutCancel(ctx), spec.preAuditSHA)
			reason := "removed all tests from " + badFile
			postBoardFinding(context.WithoutCancel(ctx), b, spec.workerID+" rolled back: "+reason)
			return auditRepairOutcome{failReason: reason}
		}
		for _, cf := range spec.contractTests {
			wantCount := spec.preAuditCounts[cf.Filename]
			if wantCount <= 0 {
				continue
			}
			postData, rerr := os.ReadFile(filepath.Join(o.cfg.RepoDir, cf.Filename))
			if rerr != nil || countGoTestFuncs(cf.Filename, string(postData)) < wantCount {
				_ = g.ResetBase(context.WithoutCancel(ctx), spec.preAuditSHA)
				reason := fmt.Sprintf("reduced test coverage in %s", cf.Filename)
				postBoardFinding(context.WithoutCancel(ctx), b, spec.workerID+" rolled back: "+reason)
				return auditRepairOutcome{failReason: reason}
			}
		}
	}
	if violations := g.CheckExportedAPI(o.cfg.RepoDir); len(violations) > 0 {
		_ = g.ResetBase(context.WithoutCancel(ctx), spec.preAuditSHA)
		msg := gate.FormatAPIViolations(violations)
		postBoardFinding(context.WithoutCancel(ctx), b, spec.workerID+" violated exported API contract; rolled back to pre-audit passing commit")
		return auditRepairOutcome{failReason: "exported API violation", failOutput: msg}
	}
	if builds, buildOut := g.CheckGoBuild(ctx); !builds {
		_ = g.ResetBase(context.WithoutCancel(ctx), spec.preAuditSHA)
		postBoardFinding(context.WithoutCancel(ctx), b, spec.workerID+" failed go build ./...; rolled back to pre-audit passing commit")
		return auditRepairOutcome{failReason: "go build ./... failed", failOutput: buildOut}
	}

	vres, verifiedCount, ok := verifyAuditRaceStress(ctx, g, salvaged)
	if !ok {
		_ = g.ResetBase(context.WithoutCancel(ctx), spec.preAuditSHA)
		reason := fmt.Sprintf("failed `go test -race -count=%d -timeout 45s ./...` verification", verifiedCount)
		postBoardFinding(context.WithoutCancel(ctx), b, fmt.Sprintf("%s %s; rolled back to pre-audit passing commit", spec.workerID, reason))
		return auditRepairOutcome{
			failReason: reason,
			failOutput: fastagent.DistillGoroutineDump(vres.Output),
		}
	}

	stripCtx, stripCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	stripped, stripErr := g.StripNewTestFilesKeeping(stripCtx, contractFilenames...)
	stripCancel()
	if stripErr == nil && len(stripped) > 0 {
		postBoardFinding(context.WithoutCancel(ctx), b, "stripped extra audit test file(s): "+strings.Join(stripped, ", "))
	}

	merged.Add(1)
	postBoardFinding(ctx, b, fmt.Sprintf("%s resolved %d spec audit gap(s) and passed under -race -count=%d", spec.workerID, gapCount, verifiedCount))
	return auditRepairOutcome{adopted: true}
}

func (o *Orchestrator) maxTurnsForAuditIntegrator() int {
	mt := o.maxTurnsForRole("integrator")
	if mt <= 0 || mt > DefaultAuditIntegratorMaxTurns {
		return DefaultAuditIntegratorMaxTurns
	}
	return mt
}

func remainingWallBudget(ctx context.Context, pb phaseBudget, now time.Time) (time.Duration, bool) {
	var rem time.Duration
	hasRem := false
	if pb.enabled {
		rem = pb.remaining(now)
		hasRem = true
	}
	if dl, ok := ctx.Deadline(); ok {
		d := max(dl.Sub(now), 0)
		if !hasRem || d < rem {
			rem = d
			hasRem = true
		}
	}
	return rem, hasRem
}

// chooseAdaptiveAuditRaceCmd selects the post-audit -race stress command based
// on how long a single `-race -count=1` run took and the remaining context
// deadline: `< 10s` -> `-count=3`, `10s..20s` -> `-count=2`, `>= 20s` -> no
// extra pass (already verified at `-count=1`) so slow suites never blow 45s.
func chooseAdaptiveAuditRaceCmd(ctx context.Context, singleDur time.Duration) ([]string, int) {
	if ctx.Err() != nil {
		return nil, 1
	}
	var rem time.Duration
	hasRem := false
	if dl, ok := ctx.Deadline(); ok {
		rem = max(time.Until(dl), 0)
		hasRem = true
	}
	fits := func(mult int) bool {
		if !hasRem {
			return true
		}
		return rem >= time.Duration(mult)*singleDur+5*time.Second
	}
	if singleDur < auditFastRaceThreshold {
		if fits(3) {
			return auditRaceStressVerifyCmd, 3
		}
		if fits(2) {
			return auditRaceRepeatVerifyCmd, 2
		}
		return nil, 1
	}
	if singleDur < auditMediumRaceThreshold {
		if fits(2) {
			return auditRaceRepeatVerifyCmd, 2
		}
		return nil, 1
	}
	return nil, 1
}

func verifyAuditRaceStress(ctx context.Context, g *gate.Gate, salvaged bool) (gate.Result, int, bool) {
	vres := g.VerifyWith(ctx, auditRaceVerifyCmd, "GOTOOLCHAIN=local")
	if !vres.Accepted || hasRaceOutput(vres.Output) || (salvaged && strings.Contains(vres.Output, "[no test files]")) {
		return vres, 1, false
	}
	if strings.Contains(vres.Output, "[no test files]") {
		return vres, 1, true
	}
	stressCmd, stressCount := chooseAdaptiveAuditRaceCmd(ctx, vres.Duration)
	if len(stressCmd) == 0 {
		return vres, 1, true
	}
	vresStress := g.VerifyWith(ctx, stressCmd, "GOTOOLCHAIN=local")
	if !vresStress.Accepted || hasRaceOutput(vresStress.Output) {
		return vresStress, stressCount, false
	}
	return vresStress, stressCount, true
}

func hasRaceOutput(out string) bool {
	return strings.Contains(out, "WARNING: DATA RACE") || strings.Contains(out, "DATA RACE")
}

func isFlashAuditorModel(model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	return m == "" || strings.Contains(m, "flash")
}

func (o *Orchestrator) auditorThinkingLevel(auditModel string) string {
	// Explicit heavyweight non-Flash ModelAuditor (e.g. gemini-4-carbon,
	// gemini-pro-latest): keep LOW thinking so frontier auditors complete well
	// within auditorTimeout.
	if strings.TrimSpace(o.cfg.ModelAuditor) != "" && !isFlashAuditorModel(auditModel) {
		if tl := o.workerThinkingLevel(); tl != "" {
			return tl
		}
		if fastagent.SupportsThinkingLevel(auditModel) || o.cfg.ThinkingBudget == nil {
			return "LOW"
		}
		return ""
	}
	// Default / Flash auditor: use MEDIUM (or HIGH if explicitly requested)
	// so w-review traces cross-function bugs instead of burning slots on style
	// nits at LOW (~8-15s, ~$0.01 on Flash).
	tl := strings.ToUpper(strings.TrimSpace(o.cfg.ThinkingLevel))
	if tl == "HIGH" || tl == "MEDIUM" {
		return tl
	}
	if auditModel == "" || fastagent.SupportsThinkingLevel(auditModel) || o.cfg.ThinkingBudget == nil {
		return "MEDIUM"
	}
	return o.workerThinkingLevel()
}

func countGoTestFuncs(filename, src string) int {
	return countGoTestFuncsWithPrefix(filename, src, "Test")
}

func countGoTestFuncsWithPrefix(filename, src, prefix string) int {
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
		if ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, prefix) && fn.Body != nil && len(fn.Body.List) > 0 {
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
		sb.WriteString("2. For EACH requirement, inspect the production implementation git diff (using swarm_contract_*_test.go below only as read-only context to spot unexercised production paths) and verify whether the non-test .go code accurately and completely implements it.\n")
		sb.WriteString("3. Flag ONLY production implementation defects in non-test .go files, prioritizing: (i) wrong/missing spec behavior or error codes, (ii) boundary, crash+reopen, or durability bugs, and (iii) concurrency, data-race, partition, backpressure/deadlock, or lifecycle bugs.\n")
	} else {
		sb.WriteString("2. For EACH requirement, verify whether it is accurately and completely implemented in the non-test .go production git diff.\n")
		sb.WriteString("3. Flag ONLY production implementation defects in non-test .go files that are missing, broken, or vulnerable to error-code, boundary, durability/reopen, or concurrency/race bugs.\n")
	}
	sb.WriteString("\nReply with ONLY a single compact JSON object matching this exact schema (no prose outside the JSON):\n")
	sb.WriteString(`{"verdict": "PASS" | "GAPS", "gaps": ["concrete production implementation defect naming the exact PROMPT.md requirement and affected non-test .go file"]}`)
	sb.WriteString("\n\nRules:\n")
	sb.WriteString("- Report ONLY production implementation defects (bugs, races, missing spec behavior in non-test .go files). NEVER report missing tests, test coverage gaps, or *_test.go suggestions — the repair pass is strictly forbidden from editing or creating *_test.go files.\n")
	sb.WriteString("- Return \"verdict\": \"PASS\" and \"gaps\": [] if every concrete requirement in PROMPT.md is implemented correctly in the production diff.\n")
	sb.WriteString("- Otherwise return \"verdict\": \"GAPS\" with at most 5 specific, high-signal, actionable production code defects (skip style nits, test-only suggestions, or non-requirements).\n")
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
	sb.WriteString("- Use surgical `patch_file` edits on only the affected functions/lines — NEVER rewrite whole `.go` files with `write_files`.\n")
	if len(contractFiles) > 0 {
		filesLabel := strings.Join(contractFiles, ", ")
		sb.WriteString("- Fix ONLY the listed gaps in the implementation files with minimal `patch_file` edits without creating extra test files, run `go test -race -count=1 -timeout 20s ./...` once, and call done.\n")
		fmt.Fprintf(&sb, "- %s (active read-only oracle files: %s).\n", immutableOraclePromptRule, filesLabel)
		sb.WriteString("- Do NOT create any new `*_test.go` files, and preserve all starter exported signatures without introducing data races.\n")
	} else {
		sb.WriteString("- Fix ONLY the listed gaps in the implementation files with minimal `patch_file` edits without creating extra test files, run `go test -race -count=1 -timeout 20s ./...` once, and call done.\n")
		fmt.Fprintf(&sb, "- %s\n", immutableOraclePromptRule)
		sb.WriteString("- Preserve all starter exported signatures without introducing data races.\n")
	}
	if starterSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", starterSection)
	}
	return sb.String()
}

func buildAuditEscalationPrompt(
	rootPrompt string,
	gaps []string,
	priorFailReason string,
	priorFailOutput string,
	culpritFiles []string,
	starterSection string,
	contractFiles []string,
) string {
	var sb strings.Builder
	sb.WriteString(rootPrompt)
	fmt.Fprintf(&sb, "\n\n%s\n", InPlaceEditRule)
	sb.WriteString("\nAUDIT ESCALATION REPAIR (synth-escalate): adversarial spec audit (w-review) identified concrete specification gaps against PROMPT.md.\n")
	if strings.TrimSpace(priorFailReason) != "" {
		fmt.Fprintf(&sb, "Prior fast-tier integrator-audit pass failed or rolled back (%s). Diagnose the root cause cleanly without re-introducing races, panics, or API drift.\n", truncateError(priorFailReason, 180))
	} else {
		sb.WriteString("You have ONE focused escalation pass to resolve every audited spec gap cleanly without breaking passing tests or exported API signatures.\n")
	}
	sb.WriteString("\nAudited specification gaps:\n")
	for i, gap := range gaps {
		fmt.Fprintf(&sb, "%d. %s\n", i+1, gap)
	}
	if len(culpritFiles) > 0 {
		fmt.Fprintf(&sb, "\nCulprit files referenced in audit gaps/traces: [%s]\n", strings.Join(culpritFiles, ", "))
	}
	if trimmedOut := fastagent.DistillGoroutineDump(strings.TrimSpace(priorFailOutput)); trimmedOut != "" {
		fmt.Fprintf(&sb, "\nPrior rolled-back audit test / race / compiler output:\n```\n%s\n```\n", truncateHeadTailError(trimmedOut, maxRepairOutputBytes))
	}
	sb.WriteString("\nEscalation instructions:\n")
	if len(contractFiles) > 0 {
		fmt.Fprintf(&sb, "- %s (active read-only oracle files: %s).\n", immutableOraclePromptRule, strings.Join(contractFiles, ", "))
	} else {
		fmt.Fprintf(&sb, "- %s\n", immutableOraclePromptRule)
	}
	sb.WriteString("- Do NOT create any extra `*_test.go` files; fix the root cause of every gap in the implementation files without introducing data races (never mix atomic and non-atomic access on shared fields or read mutable shared state outside the protecting lock).\n")
	sb.WriteString("- Preserve ALL starter exported function, method, struct field, interface, type, const, and var signatures (strict monotonic adoption: API drift, build errors, or any race rolls back cleanly).\n")
	sb.WriteString("- Run `go test -race -count=3 -timeout 20s ./...` at the repo root until all tests pass cleanly with zero data races, then call done immediately.\n")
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
