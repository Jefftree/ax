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
	"errors"
	"fmt"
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
	maxTournamentBuilders         = 3
	maxCrossPollinationDiffBytes  = 24 * 1024
	minTournamentSynthR3Remaining = 90 * time.Second
	tournamentEvalCmdTimeout      = 60 * time.Second
	tournamentVetCmdTimeout       = 20 * time.Second

	tournamentIncrementalWriteRule = "Write 1-2 files per tool call (starting with core types and data structures, then remaining modules) and run go build incrementally. NEVER attempt to write the entire 6-file package in a single Turn-1 response."
)

var (
	runTestLineRe  = regexp.MustCompile(`(?m)^=== RUN\s+(\S+)`)
	passTestLineRe = regexp.MustCompile(`(?m)^--- PASS:\s+(\S+)`)
	goCompileErrRe = regexp.MustCompile(`(?m)^(?:\./)?[^\s:]+\.go:\d+(?::\d+)?:`)
)

// stragglerQuorum cancels slow straggler builders after a grace period once
// auxiliary workers (w-test or w-equiv) finish and a quorum of >=2 builders
// have already produced valid non-empty patches.
type stragglerQuorum struct {
	mu        sync.Mutex
	grace     time.Duration
	total     int
	quorum    int
	finished  int
	withPatch int
	auxDone   bool
	timer     *time.Timer
	stopped   bool
	triggered bool
	onCancel  func()
}

func newStragglerQuorum(grace time.Duration, total int, hasAux bool, onCancel func()) *stragglerQuorum {
	return &stragglerQuorum{
		grace:    grace,
		total:    total,
		quorum:   2,
		auxDone:  !hasAux,
		onCancel: onCancel,
	}
}

func (q *stragglerQuorum) markAuxDone() {
	q.mu.Lock()
	q.auxDone = true
	q.maybeArmLocked()
	q.mu.Unlock()
}

func (q *stragglerQuorum) markBuilderDone(hasPatch bool) {
	q.mu.Lock()
	q.finished++
	if hasPatch {
		q.withPatch++
	}
	q.maybeArmLocked()
	q.mu.Unlock()
}

func (q *stragglerQuorum) maybeArmLocked() {
	if q.grace <= 0 || q.total < 3 || q.stopped {
		return
	}
	if q.finished >= q.total {
		if q.timer != nil {
			q.timer.Stop()
			q.timer = nil
		}
		return
	}
	if q.timer != nil || q.triggered {
		return
	}
	if q.auxDone && q.withPatch >= q.quorum {
		q.timer = time.AfterFunc(q.grace, func() {
			q.mu.Lock()
			if q.stopped || q.finished >= q.total || q.triggered {
				q.mu.Unlock()
				return
			}
			q.triggered = true
			cb := q.onCancel
			q.mu.Unlock()
			if cb != nil {
				cb()
			}
		})
	}
}

func (q *stragglerQuorum) stop() {
	q.mu.Lock()
	q.stopped = true
	if q.timer != nil {
		q.timer.Stop()
		q.timer = nil
	}
	q.mu.Unlock()
}

func (q *stragglerQuorum) wasTriggered() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.triggered
}

func (q *stragglerQuorum) patchCount() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.withPatch
}

// testMatrix captures the per-test pass/fail results for one candidate build.
type testMatrix struct {
	compiles      bool
	compileErrors int
	testCompiles  bool
	testCmdOK     bool
	hasDataRace   bool
	apiViolations []string
	vetOK         bool
	vetIssues     int
	vetOutput     string
	diffIssues    int
	passedTests   map[string]bool
	failedTests   []string
	passCount     int
	totalCount    int
	output        string
	errMsg        string
}

type tournamentCandidate struct {
	worker        string
	order         int
	patch         string
	summary       string
	partial       bool
	salvageReason string
	matrix        testMatrix
}

type tournamentBuilderSpec struct {
	id            string
	name          string
	focus         string
	temp          float64
	thinkingLevel string
	model         string
	agent         string
}

type crossPollinationHint struct {
	worker      string
	solvedTests []string
	patch       string
}

func gateResultErr(res gate.Result) error {
	if res.Accepted {
		return nil
	}
	if strings.TrimSpace(res.Error) != "" {
		return errors.New(res.Error)
	}
	return errors.New("verify failed")
}

// parseGoTestMatrix parses `go test -race -v` output into a structured
// per-test pass/fail matrix. Only top-level (column-0) test outcomes are
// counted so subtests do not inflate totals.
func parseGoTestMatrix(output string, prodCompiles bool, cmdErr error) testMatrix {
	m := testMatrix{
		compiles:    prodCompiles,
		passedTests: make(map[string]bool),
		output:      output,
	}
	if cmdErr != nil {
		m.errMsg = cmdErr.Error()
	}

	m.hasDataRace = strings.Contains(output, "WARNING: DATA RACE")

	failedSet := make(map[string]bool)
	for _, match := range failTestLineRe.FindAllStringSubmatch(output, -1) {
		if len(match) > 1 {
			name := match[1]
			if !failedSet[name] {
				failedSet[name] = true
				m.failedTests = append(m.failedTests, name)
			}
		}
	}
	for _, match := range passTestLineRe.FindAllStringSubmatch(output, -1) {
		if len(match) > 1 {
			name := match[1]
			if !failedSet[name] {
				m.passedTests[name] = true
			}
		}
	}

	// If go test exited non-zero (e.g. panic or timeout) after starting a test
	// that never printed PASS or FAIL, record that test as failed.
	if cmdErr != nil {
		for _, match := range runTestLineRe.FindAllStringSubmatch(output, -1) {
			if len(match) > 1 {
				name := match[1]
				if !m.passedTests[name] && !failedSet[name] {
					failedSet[name] = true
					m.failedTests = append(m.failedTests, name)
				}
			}
		}
	}

	m.passCount = len(m.passedTests)
	m.totalCount = m.passCount + len(m.failedTests)
	m.testCmdOK = cmdErr == nil && !m.hasDataRace
	m.testCompiles = !strings.Contains(output, "[build failed]") &&
		!strings.Contains(output, "[setup failed]") &&
		(cmdErr == nil || m.totalCount > 0 || !looksLikeGoCompileError(output))
	return m
}

func looksLikeGoCompileError(output string) bool {
	for _, marker := range []string{
		"[build failed]",
		"[setup failed]",
		"undefined:",
		"cannot use ",
		"syntax error:",
		"imported and not used",
		"declared and not used",
		"too many arguments",
		"not enough arguments",
		"redeclared in this block",
		"missing return",
	} {
		if strings.Contains(output, marker) {
			return true
		}
	}
	return false
}

func isTournamentAllPass(m testMatrix) bool {
	return m.compiles &&
		len(m.apiViolations) == 0 &&
		m.testCompiles &&
		m.testCmdOK &&
		!m.hasDataRace &&
		m.totalCount > 0 &&
		m.passCount == m.totalCount &&
		len(m.failedTests) == 0
}

// isTournamentImproved returns true strictly when next improves over prev
// without ever degrading compilation or exported API cleanliness.
func isTournamentImproved(prev, next testMatrix) bool {
	if prev.compiles && !next.compiles {
		return false
	}
	if !prev.compiles && next.compiles {
		return true
	}
	if len(prev.apiViolations) == 0 && len(next.apiViolations) > 0 {
		return false
	}
	if len(next.apiViolations) != len(prev.apiViolations) {
		return len(next.apiViolations) < len(prev.apiViolations)
	}
	if next.passCount != prev.passCount {
		return next.passCount > prev.passCount
	}
	if next.testCompiles != prev.testCompiles {
		return next.testCompiles
	}
	if next.testCmdOK != prev.testCmdOK {
		return next.testCmdOK
	}
	if next.hasDataRace != prev.hasDataRace {
		return !next.hasDataRace
	}
	if len(next.failedTests) != len(prev.failedTests) {
		return len(next.failedTests) < len(prev.failedTests)
	}
	if next.vetOK != prev.vetOK {
		return next.vetOK
	}
	if next.vetIssues != prev.vetIssues {
		return next.vetIssues < prev.vetIssues
	}
	return false
}

func rankTournamentCandidates(cands []tournamentCandidate) {
	sort.SliceStable(cands, func(i, j int) bool {
		a, b := cands[i].matrix, cands[j].matrix
		if a.compiles != b.compiles {
			return a.compiles
		}
		if !a.compiles && !b.compiles && a.compileErrors != b.compileErrors {
			return a.compileErrors < b.compileErrors
		}
		aCleanAPI := len(a.apiViolations) == 0
		bCleanAPI := len(b.apiViolations) == 0
		if aCleanAPI != bCleanAPI {
			return aCleanAPI
		}
		if len(a.apiViolations) != len(b.apiViolations) {
			return len(a.apiViolations) < len(b.apiViolations)
		}
		if a.passCount != b.passCount {
			return a.passCount > b.passCount
		}
		if a.testCompiles != b.testCompiles {
			return a.testCompiles
		}
		if a.testCmdOK != b.testCmdOK {
			return a.testCmdOK
		}
		if a.hasDataRace != b.hasDataRace {
			return !a.hasDataRace
		}
		if len(a.failedTests) != len(b.failedTests) {
			return len(a.failedTests) < len(b.failedTests)
		}
		if a.vetOK != b.vetOK {
			return a.vetOK
		}
		if a.vetIssues != b.vetIssues {
			return a.vetIssues < b.vetIssues
		}
		if a.diffIssues != b.diffIssues {
			return a.diffIssues < b.diffIssues
		}
		return cands[i].order < cands[j].order
	})
}

func tournamentScore(m testMatrix) float64 {
	if !m.compiles || len(m.apiViolations) > 0 {
		return 0.0
	}
	if m.totalCount > 0 {
		return float64(m.passCount) / float64(m.totalCount)
	}
	if m.testCmdOK {
		return 1.0
	}
	return 0.0
}

func (o *Orchestrator) useTournamentTestWriter() bool {
	if o.cfg.WithTestWriter != nil && !*o.cfg.WithTestWriter {
		return false
	}
	_, err := os.Stat(filepath.Join(o.cfg.RepoDir, "go.mod"))
	return err == nil
}

func (o *Orchestrator) tournamentBuilderSpecs() []tournamentBuilderSpec {
	n := o.cfg.Workers
	if n <= 0 {
		n = 2
	}
	if n > maxTournamentBuilders {
		n = maxTournamentBuilders
	}
	primaryModel := o.primaryModel()
	workerModel := strings.TrimSpace(o.cfg.ModelWorker)
	if workerModel == "" {
		workerModel = primaryModel
	}
	// Phase-1 builders default to ThinkingLevelWorker (e.g. LOW) to avoid 180s+
	// Turn-1 stalls. When running 3+ homogeneous builders (no explicit
	// BuilderModels and unified model), assign b1/b2 to worker thinking (LOW,
	// temp 0.0/0.25) for fast quorum and b3 to primary ThinkingLevel (MEDIUM,
	// temp 0.1) for deep reasoning bounded by straggler grace.
	workerTL := o.thinkingLevelForRole("worker")
	homogeneousMix := n >= 3 && len(cleanNonEmptyStrings(o.cfg.BuilderModels, false)) == 0 && primaryModel == workerModel
	b2Temp := 0.2
	b3Temp := 0.3
	b3TL := workerTL
	b3Name := "Fast Pragmatic Alternative"
	b3Focus := "Take an independent, pragmatic architectural approach using straightforward state structures and defensive input validation, and verify thoroughly under go test -race ./...."
	if homogeneousMix {
		b2Temp = 0.25
		b3Temp = 0.1
		b3TL = strings.TrimSpace(o.cfg.ThinkingLevel)
		if b3TL == "" && workerTL != "" {
			b3TL = "MEDIUM"
		}
		b3Name = "Deep Reasoning & Invariant Architect"
		b3Focus = "Reason carefully through subtle algorithmic invariants, edge cases, state-machine transitions, and concurrency protocols before implementing cleanly and verifying under go test -race ./...."
	}

	all := []tournamentBuilderSpec{
		{
			id:            "b1",
			name:          "Clean Minimal Modular",
			focus:         "Implement the complete Go package cleanly with simple, idiomatic, modular code, crystal-clear data flow, and zero unnecessary abstractions. Verify every exported API signature and requirement in PROMPT.md.",
			temp:          0.0,
			thinkingLevel: workerTL,
			model:         o.builderModel(0, primaryModel),
			agent:         o.builderAgent(0, "worker"),
		},
		{
			id:            "b2",
			name:          "Concurrency-First & Defensive Edge-Cases",
			focus:         "Design lock hierarchy, lifecycle/shutdown ordering, boundary conditions, error semantics, and go test -race memory safety first, then implement every requirement in PROMPT.md defensively.",
			temp:          b2Temp,
			thinkingLevel: workerTL,
			model:         o.builderModel(1, primaryModel),
			agent:         o.builderAgent(1, "worker"),
		},
		{
			id:            "b3",
			name:          b3Name,
			focus:         b3Focus,
			temp:          b3Temp,
			thinkingLevel: b3TL,
			model:         o.builderModel(2, workerModel),
			agent:         o.builderAgent(2, "worker"),
		},
	}
	return all[:n]
}

// runTournament executes the H13 Tournament topology:
// Phase 1 (55% wall budget): N parallel full-package builders (b1..bN) + 1
// independent adversarial test-writer (w-test) forked at t=0.
// Phase 2 (45% wall budget): strip agent test files, clean unused imports,
// evaluate every builder against w-test's swarm_contract_test.go under -race,
// rank by per-test pass matrix, and run cross-pollination synthesis (synth-r2 /
// synth-r3) or adversarial spec audit (w-review) with strict monotonic rollback.
func (o *Orchestrator) runTournament(
	ctx context.Context,
	pb phaseBudget,
	b board.Store,
	g *gate.Gate,
	budget *BudgetTracker,
	stall *StallDetector,
	boardURL, liveBoardURL, token string,
	res *RunResult,
) {
	origSHA := g.OrigBaseSHA()
	origTestFiles := g.OrigTestFiles()
	origAPI := g.OrigAPI()
	starterSection := FormatStarterFiles(o.cfg.RepoDir)
	specs := o.tournamentBuilderSpecs()

	phase1Ctx := ctx
	cancelPhase1 := func() {}
	if pb.enabled {
		phase1Ctx, cancelPhase1 = withPhaseTimeout(ctx, pb.tournamentPhase1Timeout(time.Now()))
	}
	defer cancelPhase1()

	type rawBuilderResult struct {
		spec          tournamentBuilderSpec
		order         int
		patch         string
		summary       string
		partial       bool
		salvageReason string
		err           string
	}

	var (
		wg                sync.WaitGroup
		rawResults        = make([]rawBuilderResult, len(specs))
		rejected          atomic.Int64
		merged            atomic.Int64
		cancelledSiblings atomic.Int64
		errMu             sync.Mutex
		workerErr         = make(map[string]string)
		twOutcomeCh       chan testWriterOutcome
	)
	recordErr := func(id, msg string) {
		msg = strings.TrimSpace(msg)
		if msg == "" {
			return
		}
		errMu.Lock()
		workerErr[id] = msg
		errMu.Unlock()
	}

	useTW := o.useTournamentTestWriter()
	buildersCtx, cancelBuilders := context.WithCancel(phase1Ctx)
	defer cancelBuilders()
	quorum := newStragglerQuorum(o.cfg.StragglerGrace, len(specs), useTW, cancelBuilders)
	defer quorum.stop()

	// Launch independent adversarial w-test in parallel at t=0 (zero added wall time).
	if useTW {
		twOutcomeCh = make(chan testWriterOutcome, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer quorum.markAuxDone()
			defer close(twOutcomeCh)
			if exceeded, reason := budget.Exceeded(); exceeded {
				twOutcomeCh <- testWriterOutcome{err: fmt.Errorf("budget exceeded: %s", reason)}
				return
			}
			if phase1Ctx.Err() != nil {
				twOutcomeCh <- testWriterOutcome{err: phase1Ctx.Err()}
				return
			}
			wt, err := createWorktree(phase1Ctx, o.cfg.RepoDir, origSHA)
			if err != nil {
				twOutcomeCh <- testWriterOutcome{err: err}
				return
			}
			defer removeWorktree(o.cfg.RepoDir, wt)

			prompt := buildTournamentTestWriterPrompt(o.cfg.Prompt, starterSection, origTestFiles)
			wres, werr := o.cfg.Backend.RunWorker(phase1Ctx, WorkerTask{
				WorkerID:       "w-test",
				Role:           "test-writer",
				Agent:          o.agentForRole("test-writer"),
				Prompt:         prompt,
				WorkDir:        wt,
				BaseSHA:        origSHA,
				OwnedPaths:     []string{contractTestFilename},
				BoardURL:       boardURL,
				Token:          token,
				Model:          o.cfg.ModelWorker,
				Temperature:    o.cfg.Temperature,
				ThinkingBudget: o.cfg.ThinkingBudget,
				ThinkingLevel:  o.thinkingLevelForRole("test-writer"),
				MaxTurns:       o.maxTurnsForRole("test-writer"),
			})
			budget.AddResult(wres)
			if werr != nil && strings.TrimSpace(wres.Patch) == "" {
				twOutcomeCh <- testWriterOutcome{err: werr}
				return
			}
			extractCtx, extractCancel := context.WithTimeout(context.WithoutCancel(phase1Ctx), 5*time.Second)
			content, cerr := extractContractTest(extractCtx, wt, wres.Patch)
			extractCancel()
			if cerr != nil && werr != nil {
				twOutcomeCh <- testWriterOutcome{err: werr}
				return
			}
			twOutcomeCh <- testWriterOutcome{content: content, err: cerr}
		}()
	}

	// Launch N parallel full-package builders at t=0.
	builderMaxTurns := o.maxTurnsForRole("builder")
	for i, sp := range specs {
		wg.Add(1)
		go func(idx int, spec tournamentBuilderSpec) {
			defer wg.Done()
			out := rawBuilderResult{spec: spec, order: idx}
			hasValidPatch := false
			defer func() {
				rawResults[idx] = out
				quorum.markBuilderDone(hasValidPatch)
			}()

			if exceeded, reason := budget.Exceeded(); exceeded {
				out.err = "budget exceeded: " + reason
				recordErr(spec.id, out.err)
				return
			}
			if buildersCtx.Err() != nil {
				if quorum.wasTriggered() && phase1Ctx.Err() == nil {
					cancelledSiblings.Add(1)
					return
				}
				out.err = buildersCtx.Err().Error()
				recordErr(spec.id, out.err)
				return
			}
			wt, err := createWorktree(buildersCtx, o.cfg.RepoDir, origSHA)
			if err != nil {
				if quorum.wasTriggered() && phase1Ctx.Err() == nil {
					cancelledSiblings.Add(1)
					return
				}
				out.err = err.Error()
				recordErr(spec.id, out.err)
				if buildersCtx.Err() == nil {
					stall.RecordError(spec.id, out.err)
				}
				return
			}
			defer removeWorktree(o.cfg.RepoDir, wt)

			temp := spec.temp
			prompt := buildTournamentBuilderPrompt(o.cfg.Prompt, starterSection, spec, liveBoardURL != "")
			wres, werr := o.cfg.Backend.RunWorker(buildersCtx, WorkerTask{
				WorkerID:       spec.id,
				Role:           "builder",
				Agent:          spec.agent,
				Prompt:         prompt,
				WorkDir:        wt,
				BaseSHA:        origSHA,
				BoardURL:       boardURL,
				LiveBoardURL:   liveBoardURL,
				Token:          token,
				Model:          spec.model,
				Temperature:    &temp,
				ThinkingBudget: o.cfg.ThinkingBudget,
				ThinkingLevel:  spec.thinkingLevel,
				MaxTurns:       builderMaxTurns,
			})
			budget.AddResult(wres)

			salvaged := werr != nil && strings.TrimSpace(wres.Patch) != ""
			if werr != nil && !salvaged {
				if quorum.wasTriggered() && phase1Ctx.Err() == nil {
					cancelledSiblings.Add(1)
					return
				}
				out.err = werr.Error()
				recordErr(spec.id, out.err)
				rejected.Add(1)
				if buildersCtx.Err() == nil {
					stall.RecordError(spec.id, out.err)
				}
				return
			}

			patch := wres.Patch
			if patch == "" {
				var perr error
				patch, perr = gate.CaptureDiff(phase1Ctx, wt)
				if perr != nil {
					out.err = perr.Error()
					recordErr(spec.id, out.err)
					return
				}
			}
			if strings.TrimSpace(patch) == "" {
				out.err = "empty patch"
				recordErr(spec.id, out.err)
				return
			}
			if verr := gate.ValidatePatchForRepo(patch, o.cfg.RepoDir); verr != nil {
				out.err = verr.Error()
				recordErr(spec.id, out.err)
				rejected.Add(1)
				return
			}
			out.patch = patch
			out.summary = wres.Summary
			if salvaged || wres.Partial {
				out.partial = true
				if werr != nil {
					out.salvageReason = werr.Error()
					if quorum.wasTriggered() && phase1Ctx.Err() == nil {
						cancelledSiblings.Add(1)
					}
					postBoardFinding(context.WithoutCancel(ctx), b, fmt.Sprintf("salvaged partial diff from %s (%d bytes) after: %s", spec.id, len(patch), truncateError(werr.Error(), 160)))
				}
			}
			hasValidPatch = true
			stall.RecordProgress(spec.id)
		}(i, sp)
	}

	wg.Wait()
	quorum.stop()
	cancelBuilders()
	cancelPhase1()
	res.CancelledSiblings = int(cancelledSiblings.Load())
	if quorum.wasTriggered() {
		postBoardFinding(ctx, b, fmt.Sprintf("tournament straggler quorum reached (%d/%d builders finished with patches); cancelled straggler(s) after %s grace", quorum.patchCount(), len(specs), o.cfg.StragglerGrace))
	}

	var contractTestContent string
	if twOutcomeCh != nil {
		twOut := <-twOutcomeCh
		if twOut.err == nil && strings.TrimSpace(twOut.content) != "" {
			contractTestContent = twOut.content
		} else if twOut.err != nil {
			postBoardFinding(ctx, b, "tournament w-test skipped: "+twOut.err.Error())
		}
	}

	// Phase 2: evaluate all builders in parallel against w-test's contract suite.
	type evalSlot struct {
		cand        tournamentCandidate
		cleanedTest string
		valid       bool
	}
	slots := make([]evalSlot, len(rawResults))
	var evalWG sync.WaitGroup
	evalBaseCtx := ctx
	if evalBaseCtx.Err() != nil {
		evalBaseCtx = context.WithoutCancel(ctx)
	}
	for i, rr := range rawResults {
		if strings.TrimSpace(rr.patch) == "" {
			continue
		}
		evalWG.Add(1)
		go func(idx int, r rawBuilderResult) {
			defer evalWG.Done()
			evalCtx, cancel := context.WithTimeout(evalBaseCtx, tournamentEvalCmdTimeout*2)
			defer cancel()
			prodPatch, cleanedTest, mat, ok := o.evaluateTournamentBuilder(evalCtx, origSHA, origTestFiles, origAPI, contractTestContent, r.patch)
			if !ok {
				recordErr(r.spec.id, mat.errMsg)
				rejected.Add(1)
				return
			}
			slots[idx] = evalSlot{
				cand: tournamentCandidate{
					worker:        r.spec.id,
					order:         r.order,
					patch:         prodPatch,
					summary:       r.summary,
					partial:       r.partial,
					salvageReason: r.salvageReason,
					matrix:        mat,
				},
				cleanedTest: cleanedTest,
				valid:       true,
			}
		}(i, rr)
	}
	evalWG.Wait()

	var candidates []tournamentCandidate
	for _, sl := range slots {
		if !sl.valid {
			continue
		}
		if sl.cleanedTest != "" {
			contractTestContent = sl.cleanedTest
		}
		candidates = append(candidates, sl.cand)
	}

	if len(candidates) == 0 {
		res.Rejected = int(rejected.Load())
		res.Error = summarizeWorkerErrors(ctx, budget, workerErr)
		return
	}

	rankTournamentCandidates(candidates)
	best := candidates[0]
	postBoardFinding(ctx, b, formatTournamentMatrixSummary(candidates))

	// Commit Round-1 winner's clean production patch onto staging branch.
	// If every Round-1 candidate drifted the starter API, allow seeding the
	// best compiling candidate here so synth-r2 gets a chance to repair the
	// exported API contract (strictly enforced in synth-r2 and final Verify).
	commitCtx := ctx
	if commitCtx.Err() != nil {
		commitCtx = context.WithoutCancel(ctx)
	}
	gres := g.Submit(commitCtx, gate.Submission{
		Worker:       best.worker,
		BaseSHA:      origSHA,
		Patch:        best.patch,
		Summary:      best.summary,
		SkipVerify:   true,
		SkipAPICheck: len(best.matrix.apiViolations) > 0 || !best.matrix.compiles,
	})
	if !gres.Accepted {
		res.Rejected = int(rejected.Load()) + 1
		res.Error = fmt.Sprintf("commit tournament winner %s: %s", best.worker, gres.Error)
		return
	}
	merged.Add(1)

	contractInstalled := false
	cleanedUp := false
	cleanupContract := func() {
		if !contractInstalled || cleanedUp {
			return
		}
		cleanedUp = true
		_, _ = g.RemoveBaseFile(context.WithoutCancel(ctx), contractTestFilename, "swarm: remove temporary contract tests")
	}
	defer cleanupContract()

	if strings.TrimSpace(contractTestContent) != "" && ctx.Err() == nil {
		if _, cerr := g.CommitBaseFile(ctx, contractTestFilename, contractTestContent, "swarm(w-test): add temporary contract tests"); cerr == nil {
			contractInstalled = true
		} else {
			postBoardFinding(ctx, b, "tournament contract test install skipped: "+cerr.Error())
		}
	}

	testFreeNoContract := !contractInstalled &&
		best.matrix.compiles &&
		len(best.matrix.apiViolations) == 0 &&
		best.matrix.totalCount == 0 &&
		best.matrix.testCmdOK

	if isTournamentAllPass(best.matrix) {
		// Case A1: Round-1 winner compiles cleanly with 0 API drift and passes 100% of tests.
		postBoardFinding(ctx, b, fmt.Sprintf("tournament winner %s passed %d/%d tests under -race", best.worker, best.matrix.passCount, best.matrix.totalCount))
		if o.useSpecAuditor() && pb.hasSpecAuditorBudget(time.Now()) {
			o.runSpecAudit(ctx, pb, b, g, budget, boardURL, liveBoardURL, token, &merged)
		}
	} else if testFreeNoContract {
		// Case A2: w-test failed/timed out on a test-free repo. Avoid wasting Phase 2
		// on a 0/0 synth round; run w-review + integrator-audit directly against the
		// best compiling, API-clean builder ranked via build + API + vet + diff heuristics.
		postBoardFinding(ctx, b, fmt.Sprintf("tournament w-test unavailable; running w-review + integrator-audit directly on top compiling builder %s (vet_ok=%v)", best.worker, best.matrix.vetOK))
		if o.useSpecAuditor() && pb.hasSpecAuditorBudget(time.Now()) {
			o.runSpecAudit(ctx, pb, b, g, budget, boardURL, liveBoardURL, token, &merged)
		}
	} else {
		// Case B: Run Round 2 Cross-Pollination Repair/Synthesis (synth-r2).
		if ctx.Err() == nil {
			if exceeded, _ := budget.Exceeded(); !exceeded {
				best, contractTestContent = o.runTournamentSynthRound(
					ctx, b, g, budget, boardURL, liveBoardURL, token,
					2, origSHA, origTestFiles, origAPI, best, candidates, contractTestContent, contractInstalled, &merged, &rejected,
				)
			}
		}

		// Optional Round 3 (synth-r3) when >= 90s remains and failures or API drift persist.
		resolvedTestFree := !contractInstalled &&
			best.matrix.compiles &&
			len(best.matrix.apiViolations) == 0 &&
			best.matrix.totalCount == 0 &&
			best.matrix.testCmdOK
		if !isTournamentAllPass(best.matrix) && !resolvedTestFree && ctx.Err() == nil {
			if exceeded, _ := budget.Exceeded(); !exceeded {
				if !pb.enabled || pb.remaining(time.Now()) >= minTournamentSynthR3Remaining {
					best, contractTestContent = o.runTournamentSynthRound(
						ctx, b, g, budget, boardURL, liveBoardURL, token,
						3, origSHA, origTestFiles, origAPI, best, candidates, contractTestContent, contractInstalled, &merged, &rejected,
					)
				}
			}
		}

		readyForAudit := best.matrix.compiles &&
			len(best.matrix.apiViolations) == 0 &&
			(isTournamentAllPass(best.matrix) || (!contractInstalled && best.matrix.totalCount == 0 && best.matrix.testCmdOK))
		if readyForAudit && o.useSpecAuditor() && pb.hasSpecAuditorBudget(time.Now()) {
			o.runSpecAudit(ctx, pb, b, g, budget, boardURL, liveBoardURL, token, &merged)
		}
	}

	cleanupContract()

	res.Merged = int(merged.Load())
	res.Rejected = int(rejected.Load())
	res.BestWorker = best.worker
	res.BestScore = tournamentScore(best.matrix)

	if len(o.cfg.VerifyCmd) > 0 && ctx.Err() == nil {
		finalVRes := g.Verify(ctx)
		if !finalVRes.Accepted {
			res.Error = "tournament verification failed: " + truncateError(strings.TrimSpace(finalVRes.Error+"\n"+finalVRes.Output), 1024)
			res.Success = false
			return
		}
		res.Success = true
		return
	}
	if (best.matrix.compiles && len(best.matrix.apiViolations) == 0) || len(o.cfg.VerifyCmd) == 0 {
		res.Success = true
		return
	}
	res.Success = false
	if len(best.matrix.apiViolations) > 0 {
		res.Error = "tournament best candidate violated exported API contract: " + truncateError(gate.FormatAPIViolations(best.matrix.apiViolations), 1024)
		return
	}
	res.Error = "tournament best candidate failed to compile: " + truncateError(best.matrix.output, 1024)
}

func (o *Orchestrator) evaluateTournamentBuilder(
	ctx context.Context,
	origSHA string,
	origTestFiles map[string]struct{},
	origAPI gate.OrigAPISnapshot,
	contractTestContent string,
	rawPatch string,
) (prodPatch string, cleanedContractTest string, mat testMatrix, ok bool) {
	wt, err := createWorktree(ctx, o.cfg.RepoDir, origSHA)
	if err != nil {
		return "", "", testMatrix{errMsg: err.Error()}, false
	}
	defer removeWorktree(o.cfg.RepoDir, wt)

	if out, aerr := applyPatchInDir(ctx, wt, rawPatch); aerr != nil {
		return "", "", testMatrix{errMsg: fmt.Sprintf("patch apply failed: %v (%s)", aerr, strings.TrimSpace(out))}, false
	}

	// Strip agent-created *_test.go files (preserving starter tests) so helper
	// symbols like fakeClock never collide with w-test's swarm_contract_test.go.
	_, _ = gate.StripNewTestFilesFromDir(wt, origTestFiles)

	env := withLocalToolchainEnv(o.cfg.Env)
	hasGo := hasRootGoMod(wt)

	prodCompiles := true
	var buildOut string
	if hasGo {
		var buildErr error
		buildOut, buildErr = o.runEvalCmd(ctx, wt, env, tournamentEvalCmdTimeout, "go", "build", "./...")
		if buildErr != nil {
			if cleaned, cerr := gate.CleanUnusedImports(wt, buildOut); cerr == nil && cleaned {
				buildOut, buildErr = o.runEvalCmd(ctx, wt, env, tournamentEvalCmdTimeout, "go", "build", "./...")
			}
		}
		if buildErr != nil {
			prodCompiles = false
		}
	}

	apiViolations := gate.CheckExportedAPI(origAPI, wt)

	prodPatch, perr := gate.CaptureDiff(ctx, wt)
	if perr != nil || strings.TrimSpace(prodPatch) == "" {
		return "", "", testMatrix{errMsg: "empty production patch after stripping test files"}, false
	}
	diffIssues := countDiffLintIssues(prodPatch)

	if !prodCompiles {
		out := buildOut
		if len(apiViolations) > 0 {
			out = gate.FormatAPIViolations(apiViolations) + "\n\n" + out
		}
		return prodPatch, "", testMatrix{
			compiles:      false,
			compileErrors: countCompileErrors(buildOut),
			apiViolations: apiViolations,
			diffIssues:    diffIssues,
			passedTests:   make(map[string]bool),
			output:        out,
			errMsg:        "go build ./... failed",
		}, true
	}

	if !hasGo {
		return prodPatch, "", testMatrix{
			compiles:      true,
			testCompiles:  true,
			testCmdOK:     true,
			vetOK:         true,
			apiViolations: apiViolations,
			diffIssues:    diffIssues,
			passedTests:   make(map[string]bool),
		}, true
	}

	// Run go vet ./... before installing w-test so compiling builders can be
	// ranked cleanly even when w-test fails or times out.
	vetOut, vetErr := o.runEvalCmd(ctx, wt, env, tournamentVetCmdTimeout, "go", "vet", "./...")
	vetOK := vetErr == nil
	vetIssues := 0
	if !vetOK {
		vetIssues = countVetIssues(vetOut)
	}

	wroteContract := false
	if strings.TrimSpace(contractTestContent) != "" {
		if werr := os.WriteFile(filepath.Join(wt, contractTestFilename), []byte(contractTestContent), 0o644); werr == nil {
			wroteContract = true
		}
	}

	testOut, testErr := o.runEvalCmd(ctx, wt, env, tournamentEvalCmdTimeout, contractTestCmd[0], contractTestCmd[1:]...)
	if testErr != nil {
		if cleaned, cerr := gate.CleanUnusedImports(wt, testOut); cerr == nil && cleaned {
			testOut, testErr = o.runEvalCmd(ctx, wt, env, tournamentEvalCmdTimeout, contractTestCmd[0], contractTestCmd[1:]...)
			if wroteContract {
				if data, rerr := os.ReadFile(filepath.Join(wt, contractTestFilename)); rerr == nil && len(bytes.TrimSpace(data)) > 0 {
					cleanedContractTest = string(data)
				}
				_ = os.Remove(filepath.Join(wt, contractTestFilename))
				if updatedPatch, uerr := gate.CaptureDiff(ctx, wt); uerr == nil && strings.TrimSpace(updatedPatch) != "" {
					prodPatch = updatedPatch
				}
			} else if updatedPatch, uerr := gate.CaptureDiff(ctx, wt); uerr == nil && strings.TrimSpace(updatedPatch) != "" {
				prodPatch = updatedPatch
			}
		}
	}

	mat = parseGoTestMatrix(testOut, true, testErr)
	if !mat.testCmdOK {
		mat.output = fastagent.DistillGoroutineDump(mat.output)
	}
	mat.apiViolations = apiViolations
	mat.vetOK = vetOK
	mat.vetIssues = vetIssues
	mat.vetOutput = strings.TrimSpace(vetOut)
	mat.diffIssues = diffIssues
	if len(apiViolations) > 0 {
		mat.output = gate.FormatAPIViolations(apiViolations) + "\n\n" + mat.output
	}
	return prodPatch, cleanedContractTest, mat, true
}

func (o *Orchestrator) runTournamentSynthRound(
	ctx context.Context,
	b board.Store,
	g *gate.Gate,
	budget *BudgetTracker,
	boardURL, liveBoardURL, token string,
	round int,
	origSHA string,
	origTestFiles map[string]struct{},
	origAPI gate.OrigAPISnapshot,
	best tournamentCandidate,
	allCandidates []tournamentCandidate,
	contractTestContent string,
	contractInstalled bool,
	merged *atomic.Int64,
	rejected *atomic.Int64,
) (tournamentCandidate, string) {
	workerID := fmt.Sprintf("synth-r%d", round)
	baseSHA := g.BaseSHA()

	wt, err := createWorktree(ctx, o.cfg.RepoDir, baseSHA)
	if err != nil {
		return best, contractTestContent
	}
	var basePatch string
	if baseSHA != origSHA {
		if p, perr := gitDiffBetween(ctx, o.cfg.RepoDir, origSHA, baseSHA); perr == nil {
			basePatch = p
		}
	}

	hints := collectCrossPollinationHints(best, allCandidates)
	starterSection := FormatStarterFiles(wt)
	prompt := buildTournamentSynthPrompt(o.cfg.Prompt, round, best, hints, starterSection, contractInstalled)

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
		Model:          o.modelForIntegrator(o.primaryModel()),
		Temperature:    o.cfg.Temperature,
		ThinkingBudget: o.cfg.ThinkingBudget,
		ThinkingLevel:  o.thinkingLevelForRole("integrator"),
		MaxTurns:       o.maxTurnsForRole("integrator"),
	})
	budget.AddResult(wres)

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
			rejected.Add(1)
			postBoardFinding(ctx, b, fmt.Sprintf("%s failed: %v; keeping %s (%d/%d)", workerID, werr, best.worker, best.matrix.passCount, best.matrix.totalCount))
		}
		return best, contractTestContent
	}
	if salvaged {
		postBoardFinding(ctx, b, fmt.Sprintf("salvaged partial diff from %s (%d bytes) after: %s", workerID, len(patch), truncateError(werr.Error(), 160)))
	}
	if contractInstalled && patchDeletesFile(patch, contractTestFilename) {
		rejected.Add(1)
		postBoardFinding(ctx, b, fmt.Sprintf("%s rejected: attempted to delete %s; keeping %s", workerID, contractTestFilename, best.worker))
		return best, contractTestContent
	}

	// Evaluate synth patch in an isolated temp worktree BEFORE committing to g
	// so strict monotonic regression protection never mutates baseSHA on failure.
	evalWT, err := createWorktree(ctx, o.cfg.RepoDir, baseSHA)
	if err != nil {
		return best, contractTestContent
	}
	defer removeWorktree(o.cfg.RepoDir, evalWT)

	if out, aerr := applyPatchInDir(ctx, evalWT, patch); aerr != nil {
		rejected.Add(1)
		postBoardFinding(ctx, b, fmt.Sprintf("%s patch apply failed (%s); keeping %s", workerID, truncateError(out, 200), best.worker))
		return best, contractTestContent
	}

	if contractInstalled {
		_, _ = gate.StripNewTestFilesFromDir(evalWT, origTestFiles, contractTestFilename)
		if !hasValidContractTests(evalWT) {
			rejected.Add(1)
			postBoardFinding(ctx, b, fmt.Sprintf("%s rejected: removed all tests from %s; keeping %s", workerID, contractTestFilename, best.worker))
			return best, contractTestContent
		}
	} else {
		_, _ = gate.StripNewTestFilesFromDir(evalWT, origTestFiles)
	}

	env := withLocalToolchainEnv(o.cfg.Env)
	hasGo := hasRootGoMod(evalWT)

	synthCompiles := true
	var buildOut string
	if hasGo {
		var buildErr error
		buildOut, buildErr = o.runEvalCmd(ctx, evalWT, env, tournamentEvalCmdTimeout, "go", "build", "./...")
		if buildErr != nil {
			if cleaned, cerr := gate.CleanUnusedImports(evalWT, buildOut); cerr == nil && cleaned {
				buildOut, buildErr = o.runEvalCmd(ctx, evalWT, env, tournamentEvalCmdTimeout, "go", "build", "./...")
			}
		}
		if buildErr != nil {
			synthCompiles = false
		}
	}

	if !synthCompiles {
		rejected.Add(1)
		postBoardFinding(ctx, b, fmt.Sprintf("%s broke compilation (%s); rejected to preserve %s (%d/%d)", workerID, truncateError(buildOut, 240), best.worker, best.matrix.passCount, best.matrix.totalCount))
		return best, contractTestContent
	}

	synthAPIViolations := gate.CheckExportedAPI(origAPI, evalWT)
	if len(synthAPIViolations) > 0 {
		rejected.Add(1)
		postBoardFinding(ctx, b, fmt.Sprintf("%s violated exported API contract (%s); rejected to preserve %s", workerID, truncateError(gate.FormatAPIViolations(synthAPIViolations), 240), best.worker))
		return best, contractTestContent
	}

	var synthMatrix testMatrix
	if hasGo {
		vetOut, vetErr := o.runEvalCmd(ctx, evalWT, env, tournamentVetCmdTimeout, "go", "vet", "./...")
		testOut, testErr := o.runEvalCmd(ctx, evalWT, env, tournamentEvalCmdTimeout, contractTestCmd[0], contractTestCmd[1:]...)
		if testErr != nil {
			if cleaned, cerr := gate.CleanUnusedImports(evalWT, testOut); cerr == nil && cleaned {
				testOut, testErr = o.runEvalCmd(ctx, evalWT, env, tournamentEvalCmdTimeout, contractTestCmd[0], contractTestCmd[1:]...)
			}
		}
		synthMatrix = parseGoTestMatrix(testOut, true, testErr)
		if !synthMatrix.testCmdOK {
			synthMatrix.output = fastagent.DistillGoroutineDump(synthMatrix.output)
		}
		synthMatrix.vetOK = vetErr == nil
		if !synthMatrix.vetOK {
			synthMatrix.vetIssues = countVetIssues(vetOut)
			synthMatrix.vetOutput = strings.TrimSpace(vetOut)
		}
	} else {
		synthMatrix = testMatrix{compiles: true, testCompiles: true, testCmdOK: true, vetOK: true, passedTests: make(map[string]bool)}
	}

	if !isTournamentImproved(best.matrix, synthMatrix) {
		rejected.Add(1)
		postBoardFinding(ctx, b, fmt.Sprintf("%s did not improve (%d/%d vs %s %d/%d); keeping %s", workerID, synthMatrix.passCount, synthMatrix.totalCount, best.worker, best.matrix.passCount, best.matrix.totalCount, best.worker))
		return best, contractTestContent
	}

	cleanPatch, cerr := gate.CaptureDiff(ctx, evalWT)
	if cerr != nil || strings.TrimSpace(cleanPatch) == "" {
		return best, contractTestContent
	}
	gres := g.Submit(ctx, gate.Submission{
		Worker:     workerID,
		BaseSHA:    baseSHA,
		Patch:      cleanPatch,
		Summary:    wres.Summary,
		SkipVerify: true,
	})
	if !gres.Accepted {
		rejected.Add(1)
		postBoardFinding(ctx, b, fmt.Sprintf("%s commit rejected (%s); keeping %s", workerID, gres.Error, best.worker))
		return best, contractTestContent
	}

	merged.Add(1)
	if contractInstalled {
		if data, rerr := os.ReadFile(filepath.Join(o.cfg.RepoDir, contractTestFilename)); rerr == nil && len(bytes.TrimSpace(data)) > 0 {
			contractTestContent = string(data)
		}
	}
	postBoardFinding(ctx, b, fmt.Sprintf("%s improved tournament winner: %d/%d -> %d/%d", workerID, best.matrix.passCount, best.matrix.totalCount, synthMatrix.passCount, synthMatrix.totalCount))

	fullProdPatch, _ := gitDiffExcluding(ctx, o.cfg.RepoDir, origSHA, g.BaseSHA(), contractTestFilename)
	return tournamentCandidate{
		worker:  workerID,
		order:   best.order,
		patch:   fullProdPatch,
		summary: wres.Summary,
		matrix:  synthMatrix,
	}, contractTestContent
}

func collectCrossPollinationHints(best tournamentCandidate, all []tournamentCandidate) []crossPollinationHint {
	var hints []crossPollinationHint
	for _, other := range all {
		if other.worker == best.worker || strings.TrimSpace(other.patch) == "" {
			continue
		}
		var solved []string
		for testName := range other.matrix.passedTests {
			if !best.matrix.passedTests[testName] {
				solved = append(solved, testName)
			}
		}
		sort.Strings(solved)
		if len(solved) > 0 {
			hints = append(hints, crossPollinationHint{
				worker:      other.worker,
				solvedTests: solved,
				patch:       other.patch,
			})
		}
	}
	return hints
}

func buildTournamentBuilderPrompt(rootPrompt, starterSection string, spec tournamentBuilderSpec, withLiveBoard bool) string {
	var sb strings.Builder
	sb.WriteString(rootPrompt)
	fmt.Fprintf(&sb, "\n\n%s\n", InPlaceEditRule)
	fmt.Fprintf(&sb, "\nTournament builder role (%s — %s): implement the ENTIRE cohesive Go package yourself in this isolated workspace.\nFocus: %s\n", spec.id, spec.name, spec.focus)
	fmt.Fprintf(&sb, "\nIncremental implementation rule: %s\n", tournamentIncrementalWriteRule)
	sb.WriteString("Exported API rule: NEVER remove or alter the signature of any starter exported function, method, struct field, interface, type, const, or var (use unexported helpers if extra parameters are needed).\n")
	if withLiveBoard {
		fmt.Fprintf(&sb, "\n%s\n", liveBoardWorkerPromptHint)
	}
	if starterSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", starterSection)
	}
	return sb.String()
}

func buildTournamentTestWriterPrompt(rootPrompt, starterSection string, origTestFiles map[string]struct{}) string {
	var sb strings.Builder
	sb.WriteString("You are the independent adversarial contract test writer (w-test) running in parallel with tournament builders.\n")
	sb.WriteString("Your ONLY deliverable is a single thorough, self-contained Go test file at /workspace/swarm_contract_test.go.\n\n")
	sb.WriteString("Strict rules:\n")
	sb.WriteString("- Write ONLY /workspace/swarm_contract_test.go. Do NOT edit or create any non-test .go file, and NEVER create a nested go.mod.\n")
	sb.WriteString("- " + tournamentIncrementalWriteRule + "\n")
	sb.WriteString("- Use ONLY the exported API from PROMPT.md / starter files and the Go standard library (no third-party imports).\n")
	sb.WriteString("- Match the exact package name declared in the starter .go files in /workspace.\n")
	sb.WriteString("- Test every exported function, requirement, edge case, failure mode, and -race concurrency invariant in PROMPT.md.\n")
	sb.WriteString("- Keep all concurrency tests -race-safe with bounded sub-second to <=2s timeouts so `go test -race -v -timeout 45s ./...` finishes quickly.\n")
	if len(origTestFiles) > 0 {
		existing := make([]string, 0, len(origTestFiles))
		for p := range origTestFiles {
			existing = append(existing, p)
		}
		sort.Strings(existing)
		fmt.Fprintf(&sb, "- IMPORTANT: Existing starter test file(s) already exist (%s). Prefix ALL helper types/functions in swarm_contract_test.go with `swarmContract` (e.g. `swarmContractClock`) and give every test a unique `TestSwarmContract_*` name so you NEVER collide with symbols in starter test files.\n", strings.Join(existing, ", "))
	}
	sb.WriteString("- Builders are implementing the package in parallel right now; do NOT expect `go test ./...` to pass against the starter stubs, and do NOT weaken assertions. Once /workspace/swarm_contract_test.go is written and clean, call done immediately.\n")
	if starterSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", starterSection)
	}
	fmt.Fprintf(&sb, "\nPROMPT.md specification:\n%s\n", rootPrompt)
	return sb.String()
}

func buildTournamentSynthPrompt(
	rootPrompt string,
	round int,
	best tournamentCandidate,
	hints []crossPollinationHint,
	starterSection string,
	contractInstalled bool,
) string {
	var sb strings.Builder
	sb.WriteString(rootPrompt)
	fmt.Fprintf(&sb, "\n\n%s\n", InPlaceEditRule)

	fmt.Fprintf(&sb, "\nTournament Round %d Cross-Pollination Synthesis: the current workspace contains winner %s (compiles=%v, passed %d/%d tests).\n",
		round, best.worker, best.matrix.compiles, best.matrix.passCount, best.matrix.totalCount)
	if best.partial {
		reason := strings.TrimSpace(best.salvageReason)
		if reason == "" {
			reason = "partial turn output"
		}
		fmt.Fprintf(&sb, "Note: %s was salvaged as a partial diff (%s). Finish any remaining implementation or compile errors, ensure zero exported API drift, and make all tests pass under -race.\n", best.worker, truncateError(reason, 160))
	}

	if len(best.matrix.apiViolations) > 0 {
		sb.WriteString("\nExported API contract violations (MUST fix first — restore exact starter signatures):\n")
		for _, v := range best.matrix.apiViolations {
			sb.WriteString("- " + v + "\n")
		}
	}
	if len(best.matrix.failedTests) > 0 {
		fmt.Fprintf(&sb, "\nFailing tests: %s\n", strings.Join(best.matrix.failedTests, ", "))
	}
	if best.matrix.hasDataRace {
		sb.WriteString("Data race detected under `go test -race`.\n")
	}
	if out := fastagent.DistillGoroutineDump(strings.TrimSpace(best.matrix.output)); out != "" {
		fmt.Fprintf(&sb, "\nCurrent test / compiler output:\n```\n%s\n```\n", truncateHeadTailError(out, maxRepairOutputBytes))
	}

	if len(hints) > 0 {
		sb.WriteString("\nCross-pollination from runner-up builders that passed tests you failed:\n")
		for _, h := range hints {
			if len(h.solvedTests) == 1 {
				tname := h.solvedTests[0]
				fmt.Fprintf(&sb, "\nBuilder %s PASSED %s! Here is %s's diff (truncated to 24 KB) — inspect how it solved %s and graft the fix cleanly.\n",
					h.worker, tname, h.worker, tname)
			} else {
				for _, tname := range h.solvedTests {
					fmt.Fprintf(&sb, "\nBuilder %s PASSED %s!", h.worker, tname)
				}
				fmt.Fprintf(&sb, "\nHere is %s's diff (truncated to 24 KB) — inspect how it solved %s and graft the fix cleanly.\n",
					h.worker, strings.Join(h.solvedTests, ", "))
			}
			sb.WriteString("```diff\n")
			sb.WriteString(truncateError(h.patch, maxCrossPollinationDiffBytes))
			sb.WriteString("\n```\n")
		}
	}

	sb.WriteString("\nInstructions:\n")
	sb.WriteString("- Fix all failing tests, compile errors, and race conditions directly in the implementation files.\n")
	if contractInstalled {
		fmt.Fprintf(&sb, "- Do NOT delete %s or weaken valid tests. Only adjust a test in %s if it directly contradicts PROMPT.md.\n", contractTestFilename, contractTestFilename)
	}
	sb.WriteString("- Run `go test -race -v -timeout 45s ./...` at the repo root until all tests pass, then call done.\n")
	if starterSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", starterSection)
	}
	return sb.String()
}

func formatTournamentMatrixSummary(cands []tournamentCandidate) string {
	parts := make([]string, 0, len(cands))
	for _, c := range cands {
		extra := ""
		if c.partial {
			extra = ",salvaged=true"
		}
		parts = append(parts, fmt.Sprintf("%s=%d/%d(compiles=%v,api_drift=%d,vet=%v,race=%v%s)", c.worker, c.matrix.passCount, c.matrix.totalCount, c.matrix.compiles, len(c.matrix.apiViolations), c.matrix.vetOK, c.matrix.hasDataRace, extra))
	}
	return fmt.Sprintf("tournament Round 1 matrix: %s; winner=%s", strings.Join(parts, ", "), cands[0].worker)
}

func countCompileErrors(buildOut string) int {
	matches := goCompileErrRe.FindAllString(buildOut, -1)
	if len(matches) == 0 {
		return 1
	}
	return len(matches)
}

func countVetIssues(vetOut string) int {
	count := 0
	for _, line := range strings.Split(vetOut, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") || strings.HasPrefix(trimmed, "vet:") {
			continue
		}
		count++
	}
	if count == 0 {
		return 1
	}
	return count
}

func countDiffLintIssues(patch string) int {
	issues := 0
	for _, line := range strings.Split(patch, "\n") {
		if !strings.HasPrefix(line, "+") || strings.HasPrefix(line, "+++") {
			continue
		}
		lower := strings.ToLower(line[1:])
		if strings.Contains(lower, "todo") ||
			strings.Contains(lower, "fixme") ||
			strings.Contains(lower, "not implemented") ||
			strings.Contains(lower, "errnotimplemented") {
			issues++
		}
	}
	return issues
}

func applyPatchInDir(ctx context.Context, dir, patch string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", "apply", "--3way", "--whitespace=nowarn", "-")
	cmd.Dir = dir
	cmd.Stdin = strings.NewReader(patch)
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return buf.String(), err
}

func (o *Orchestrator) runEvalCmd(ctx context.Context, dir string, env []string, timeout time.Duration, name string, args ...string) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if o.cfg.VerifyRunner != nil {
		argv := make([]string, 0, 1+len(args))
		argv = append(argv, name)
		argv = append(argv, args...)
		return o.cfg.VerifyRunner(cctx, dir, env, argv)
	}
	return runDirCmd(cctx, dir, env, timeout, name, args...)
}

func runDirCmd(ctx context.Context, dir string, env []string, timeout time.Duration, name string, args ...string) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, name, args...)
	cmd.Dir = dir
	if len(env) > 0 {
		cmd.Env = append(os.Environ(), env...)
	}
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return buf.String(), err
}

func hasRootGoMod(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, "go.mod"))
	return err == nil
}

func withLocalToolchainEnv(env []string) []string {
	for _, kv := range env {
		if strings.HasPrefix(kv, "GOTOOLCHAIN=") {
			return env
		}
	}
	out := make([]string, 0, len(env)+1)
	out = append(out, env...)
	out = append(out, "GOTOOLCHAIN=local")
	return out
}
