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
	"encoding/json"
	"fmt"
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
	DefaultAuditorMaxTurns = 4
	maxAuditDiffBytes      = 40 * 1024
	maxAuditTestBytes      = 24 * 1024
	maxAuditGaps           = 5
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
	if exceeded, _ := budget.Exceeded(); exceeded {
		return
	}
	if !pb.hasSpecAuditorBudget(time.Now()) {
		postBoardFinding(ctx, b, fmt.Sprintf("spec auditor (w-review) skipped: remaining wall budget below %s threshold", pb.specAuditorMinRemaining().Round(time.Second)))
		return
	}

	baseSHA := g.BaseSHA()
	diff, err := gitDiffExcluding(ctx, o.cfg.RepoDir, g.OrigBaseSHA(), baseSHA, contractTestFilename)
	if err != nil {
		postBoardFinding(ctx, b, "spec auditor skipped: diff failed: "+err.Error())
		return
	}
	contractTestBytes, ctErr := os.ReadFile(filepath.Join(o.cfg.RepoDir, contractTestFilename))
	hasContractTest := ctErr == nil && len(bytes.TrimSpace(contractTestBytes)) > 0
	var contractTestStr string
	if hasContractTest {
		contractTestStr = string(contractTestBytes)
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
	auditPrompt := buildSpecAuditPrompt(o.cfg.Prompt, diff, contractTestStr)
	wres, werr := o.cfg.Backend.RunWorker(auditCtx, WorkerTask{
		WorkerID:       "w-review",
		Role:           "auditor",
		Agent:          o.agentForRole("auditor"),
		AllowTextOnly:  true,
		Prompt:         auditPrompt,
		WorkDir:        wt,
		BaseSHA:        baseSHA,
		BasePatch:      basePatch,
		BoardURL:       boardURL,
		Token:          token,
		Model:          o.modelForAuditor(),
		Temperature:    o.cfg.Temperature,
		ThinkingBudget: o.cfg.ThinkingBudget,
		ThinkingLevel:  o.workerThinkingLevel(),
		MaxTurns:       o.maxTurnsForRole("auditor"),
	})
	cancelAudit()
	removeWorktree(o.cfg.RepoDir, wt)
	budget.AddResult(wres)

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
	if exceeded, _ := budget.Exceeded(); exceeded {
		return
	}

	preAuditSHA := g.BaseSHA()
	iwt, err := createWorktree(ctx, o.cfg.RepoDir, preAuditSHA)
	if err != nil {
		return
	}
	repairPrompt := buildAuditRepairPrompt(o.cfg.Prompt, audit.Gaps, FormatStarterFiles(iwt), hasContractTest)
	ires, ierr := o.cfg.Backend.RunWorker(ctx, WorkerTask{
		WorkerID:       "integrator-audit",
		Role:           "integrator",
		Agent:          o.agentForRole("integrator"),
		Prompt:         repairPrompt,
		WorkDir:        iwt,
		BaseSHA:        preAuditSHA,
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
	budget.AddResult(ires)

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
	if hasContractTest && patchDeletesFile(patch, contractTestFilename) {
		postBoardFinding(ctx, b, "integrator-audit rejected: attempted to delete "+contractTestFilename)
		return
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
	if hasContractTest && !hasValidContractTests(o.cfg.RepoDir) {
		_ = g.ResetBase(context.WithoutCancel(ctx), preAuditSHA)
		postBoardFinding(ctx, b, "integrator-audit rolled back: removed all tests from "+contractTestFilename)
		return
	}
	if builds, _ := g.CheckGoBuild(ctx); !builds {
		_ = g.ResetBase(context.WithoutCancel(ctx), preAuditSHA)
		postBoardFinding(ctx, b, "integrator-audit failed go build ./...; rolled back to pre-audit passing commit")
		return
	}

	vres := g.VerifyWith(ctx, auditRaceVerifyCmd, "GOTOOLCHAIN=local")
	if !vres.Accepted || strings.Contains(vres.Output, "WARNING: DATA RACE") {
		_ = g.ResetBase(context.WithoutCancel(ctx), preAuditSHA)
		postBoardFinding(ctx, b, "integrator-audit failed `go test -race -count=1 -timeout 45s ./...` verification; rolled back to pre-audit passing commit")
		return
	}
	merged.Add(1)
	postBoardFinding(ctx, b, fmt.Sprintf("integrator-audit resolved %d spec audit gap(s) and passed under -race -count=1", len(audit.Gaps)))
}

func buildSpecAuditPrompt(rootPrompt, diff, contractTest string) string {
	var sb strings.Builder
	sb.WriteString("You are an adversarial specification auditor (w-review).\n")
	if strings.TrimSpace(contractTest) != "" {
		sb.WriteString("Your job is to inspect PROMPT.md, the current implementation git diff, and swarm_contract_test.go to identify concrete missing requirements, subtle concurrency/edge-case bugs, or untested spec invariants.\n")
	} else {
		sb.WriteString("Your job is to inspect PROMPT.md and the current implementation git diff to identify concrete missing requirements, subtle concurrency/edge-case bugs, or broken spec invariants.\n")
	}
	sb.WriteString("Do NOT edit files and do NOT run tests.\n")
	sb.WriteString("Reply with ONLY a single compact JSON object matching this exact schema (no prose outside the JSON):\n")
	sb.WriteString(`{"verdict": "PASS" | "GAPS", "gaps": ["concrete missing requirement or subtle concurrency edge case not yet tested or broken in diff"]}`)
	sb.WriteString("\n\nRules:\n")
	sb.WriteString("- Return \"verdict\": \"PASS\" and \"gaps\": [] if every requirement in PROMPT.md is implemented correctly and covered by tests.\n")
	sb.WriteString("- Otherwise return \"verdict\": \"GAPS\" with at most 5 specific, high-signal, actionable gaps (skip style nits or non-requirements).\n")
	fmt.Fprintf(&sb, "\nPROMPT.md specification:\n%s\n", rootPrompt)
	if trimmedDiff := strings.TrimSpace(diff); trimmedDiff != "" {
		fmt.Fprintf(&sb, "\nCurrent git diff:\n```diff\n%s\n```\n", truncateHeadTailError(trimmedDiff, maxAuditDiffBytes))
	} else {
		sb.WriteString("\nCurrent git diff: (empty)\n")
	}
	if trimmedTest := strings.TrimSpace(contractTest); trimmedTest != "" {
		fmt.Fprintf(&sb, "\nCurrent %s:\n```go\n%s\n```\n", contractTestFilename, truncateHeadTailError(trimmedTest, maxAuditTestBytes))
	}
	return sb.String()
}

func buildAuditRepairPrompt(rootPrompt string, gaps []string, starterSection string, hasContractTest bool) string {
	var sb strings.Builder
	sb.WriteString(rootPrompt)
	fmt.Fprintf(&sb, "\n\n%s\n", InPlaceEditRule)
	sb.WriteString("\nAdversarial spec audit (w-review) identified the following concrete gaps against PROMPT.md:\n")
	for i, gap := range gaps {
		fmt.Fprintf(&sb, "%d. %s\n", i+1, gap)
	}
	sb.WriteString("\nInstructions:\n")
	if hasContractTest {
		fmt.Fprintf(&sb, "- Add targeted, concurrent `-race` stress tests (spawning multiple goroutines exercising every newly-fixed gap, flush/compaction/background/lifecycle, and read/write path concurrently — not just single-threaded tests) to %s covering each gap above.\n", contractTestFilename)
	} else {
		sb.WriteString("- Add temporary concurrent `-race` stress tests (multiple goroutines exercising every newly-fixed gap and background/read/write path concurrently) to verify your changes before calling done.\n")
	}
	sb.WriteString("- Fix any uncovered bugs or missing requirements in the implementation files without introducing data races (never mix atomic and non-atomic access on shared fields or read mutable shared state outside the protecting lock).\n")
	sb.WriteString("- Do NOT change or remove any starter exported function, method, struct field, or interface signature.\n")
	if hasContractTest {
		fmt.Fprintf(&sb, "- Do NOT delete %s or weaken existing passing tests.\n", contractTestFilename)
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

func gitDiffExcluding(ctx context.Context, repoDir, fromSHA, toSHA, excludePath string) (string, error) {
	args := []string{"-C", repoDir, "diff", fromSHA, toSHA}
	if excludePath != "" {
		args = append(args, "--", ".", ":!"+filepath.ToSlash(filepath.Clean(excludePath)))
	}
	out, err := exec.CommandContext(ctx, "git", args...).Output()
	if err != nil {
		return "", err
	}
	return string(out), nil
}
