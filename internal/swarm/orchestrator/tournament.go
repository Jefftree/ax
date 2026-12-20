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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/fastagent"
	"github.com/google/ax/internal/swarm/gate"
)

const (
	maxTournamentBuilders           = 3
	maxCrossPollinationDiffBytes    = 10 * 1024
	minTournamentSynthR3Remaining   = 90 * time.Second
	tournamentEvalCmdTimeout        = 60 * time.Second
	tournamentVetCmdTimeout         = 20 * time.Second
	minEarlyPassOracleTests         = 8
	minEarlyPassChaosAssertingTests = 2
	liveOracleFileMetaKey           = "oracle_file"
	liveOracleSHA256MetaKey         = "oracle_sha256"
	liveOracleTotalTestsMetaKey     = "oracle_total_tests"
	liveOracleAssertingTestsMetaKey = "oracle_asserting_tests"

	tournamentIncrementalWriteRule = "Write 1-2 files per tool call (starting with core types and data structures, then remaining modules) and run go build incrementally. NEVER attempt to write the entire 6-file package in a single Turn-1 response."
	liveOracleBuilderPromptHint    = "Live oracle streaming is active: functional contract tests (swarm_contract_spec_test.go or swarm_contract_test.go) may be hot-injected read-only into /workspace mid-run; as soon as a [LIVE ORACLE INJECTED] banner appears, run `go test -race -timeout 15s ./...`, fix every failing test in your implementation files (never edit injected oracle files), and make sure concurrency/durability/edge cases are thoroughly hardened because an independent held-out validation suite also gates acceptance."
)

var (
	tournamentEvalStragglerTimeout   = 12 * time.Second
	higherTierStragglerGraceMin      = 45 * time.Second
	tournamentMatrixTestCmd          = []string{"go", "test", "-race", "-v", "-timeout", "20s", "./..."}
	tournamentMatrixCmdTimeout       = 35 * time.Second
	tournamentSpecFallbackTestCmd    = []string{"go", "test", "-race", "-v", "-run", "TestSpec", "-timeout", "12s", "./..."}
	tournamentSpecFallbackCmdTimeout = 25 * time.Second
)

var (
	runTestLineRe  = regexp.MustCompile(`(?m)^=== RUN\s+(\S+)`)
	passTestLineRe = regexp.MustCompile(`(?m)^--- PASS:\s+(\S+)`)
	goCompileErrRe = regexp.MustCompile(`(?m)^(?:\./)?[^\s:]+\.go:\d+(?::\d+)?:`)
)

// stragglerQuorum cancels slow straggler builders after a grace period once
// auxiliary workers (w-test / w-test-spec + w-test-chaos / w-equiv) finish and
// a quorum of >=2 builders have already produced valid non-empty patches.
type stragglerQuorum struct {
	mu                  sync.Mutex
	grace               time.Duration
	higherTierGrace     time.Duration
	armedGrace          time.Duration
	total               int
	quorum              int
	finished            int
	withPatch           int
	auxRemaining        int
	higherTierRemaining int
	timer               *time.Timer
	stopped             bool
	triggered           bool
	onCancel            func()
}

func newStragglerQuorum(grace time.Duration, total int, auxCount int, onCancel func()) *stragglerQuorum {
	return newTieredStragglerQuorum(grace, 0, total, auxCount, 0, onCancel)
}

func newTieredStragglerQuorum(grace, higherTierGrace time.Duration, total, auxCount, higherTierCount int, onCancel func()) *stragglerQuorum {
	if auxCount < 0 {
		auxCount = 0
	}
	if higherTierCount < 0 {
		higherTierCount = 0
	}
	return &stragglerQuorum{
		grace:               grace,
		higherTierGrace:     higherTierGrace,
		total:               total,
		quorum:              2,
		auxRemaining:        auxCount,
		higherTierRemaining: higherTierCount,
		onCancel:            onCancel,
	}
}

func (q *stragglerQuorum) markAuxDone() {
	q.mu.Lock()
	if q.auxRemaining > 0 {
		q.auxRemaining--
	}
	q.maybeArmLocked()
	q.mu.Unlock()
}

func (q *stragglerQuorum) markBuilderDone(hasPatch bool) {
	q.markBuilderDoneWithTier(hasPatch, false)
}

func (q *stragglerQuorum) markBuilderDoneWithTier(hasPatch, isHigherTier bool) {
	q.mu.Lock()
	q.finished++
	if hasPatch {
		q.withPatch++
	}
	if isHigherTier && q.higherTierRemaining > 0 {
		q.higherTierRemaining--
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
	if q.auxRemaining == 0 && q.withPatch >= q.quorum {
		d := q.grace
		if q.higherTierRemaining > 0 && q.higherTierGrace > d {
			d = q.higherTierGrace
		}
		q.armedGrace = d
		q.timer = time.AfterFunc(d, func() {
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

func (q *stragglerQuorum) effectiveGrace() time.Duration {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.armedGrace > 0 {
		return q.armedGrace
	}
	return q.grace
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
	tier          int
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
	tier          int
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

// isHungZeroTestRun reports whether tests failed (e.g. timed out or crashed)
// before reporting any passing or failing test outcome (0/0 with !testCmdOK).
// A valid test-free repo where go test succeeded has testCmdOK == true and
// returns false.
func isHungZeroTestRun(m testMatrix) bool {
	return !m.testCmdOK && m.passCount == 0 && m.totalCount == 0 && len(m.failedTests) == 0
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
	prevHungZero := isHungZeroTestRun(prev)
	nextHungZero := isHungZeroTestRun(next)
	if prevHungZero != nextHungZero {
		return !nextHungZero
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

// isEscalationImproved enforces strict monotonic adoption for synth-escalate:
// the escalated candidate must compile cleanly with zero exported API violations,
// never introduce a data race, and either pass strictly more contract tests or
// repair compilation, API drift, test compilation, data race, or test crash/timeout
// with at least as many passing tests.
func isEscalationImproved(prev, next testMatrix) bool {
	if !next.compiles || len(next.apiViolations) > 0 {
		return false
	}
	if !prev.compiles || len(prev.apiViolations) > 0 {
		return true
	}
	if !prev.hasDataRace && next.hasDataRace {
		return false
	}
	if next.passCount > prev.passCount {
		return true
	}
	if next.passCount < prev.passCount {
		return false
	}
	if prev.hasDataRace && !next.hasDataRace {
		return true
	}
	if !prev.testCompiles && next.testCompiles {
		return true
	}
	prevHungZero := isHungZeroTestRun(prev)
	nextHungZero := isHungZeroTestRun(next)
	if prevHungZero != nextHungZero {
		return !nextHungZero
	}
	if !prev.testCmdOK && next.testCmdOK && !next.hasDataRace && next.totalCount >= prev.totalCount {
		return true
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
		aHungZero := isHungZeroTestRun(a)
		bHungZero := isHungZeroTestRun(b)
		if aHungZero != bHungZero {
			return !aHungZero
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
		if cands[i].tier != cands[j].tier {
			return cands[i].tier > cands[j].tier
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
	total := m.totalCount
	if derived := m.passCount + len(m.failedTests); derived > total {
		total = derived
	}
	if total > 0 {
		return float64(m.passCount) / float64(total)
	}
	if m.testCmdOK && !m.hasDataRace {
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
	// Light-tournament (rounds <= 1 or < 3 builders) keeps all Phase-1 builders
	// on worker thinking (LOW) for speed and low cost. Full 3-builder tournaments
	// (rounds >= 2 and workers >= 3) use a 1 LOW + 2 MEDIUM mix: b1 acts as a fast
	// LOW scout while b2 and b3 run at primary ThinkingLevel (MEDIUM) so quorum=2
	// guarantees at least one deep MEDIUM architect completes cleanly before
	// straggler grace can cancel the remaining builder.
	workerTL := o.thinkingLevelForRole("worker")
	fullTournament3w := o.cfg.Rounds >= 2 && n >= 3
	homogeneousMix := fullTournament3w && len(cleanNonEmptyStrings(o.cfg.BuilderModels, false)) == 0 && primaryModel == workerModel
	deepTL := workerTL
	if fullTournament3w {
		deepTL = strings.TrimSpace(o.cfg.ThinkingLevel)
		if deepTL == "" && workerTL != "" {
			deepTL = "MEDIUM"
		}
	}
	b2Temp := 0.2
	b3Temp := 0.3
	b2TL := workerTL
	b3TL := workerTL
	b3Name := "Fast Pragmatic Alternative"
	b3Focus := "Take an independent, pragmatic architectural approach using straightforward state structures and defensive input validation, and verify thoroughly under go test -race ./...."
	if fullTournament3w {
		b2TL = deepTL
		b3TL = deepTL
		if homogeneousMix {
			b2Temp = 0.25
			b3Temp = 0.1
			b3Name = "Deep Reasoning & Invariant Architect"
			b3Focus = "Reason carefully through subtle algorithmic invariants, edge cases, state-machine transitions, and concurrency protocols before implementing cleanly and verifying under go test -race ./...."
		}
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
			thinkingLevel: b2TL,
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
	out := all[:n]
	for i := range out {
		out[i].tier = builderSpecTier(out[i])
	}
	return out
}

func thinkingLevelRank(level string) int {
	switch strings.ToUpper(strings.TrimSpace(level)) {
	case "MINIMAL":
		return 1
	case "LOW":
		return 2
	case "MEDIUM":
		return 3
	case "HIGH":
		return 4
	default:
		return 0
	}
}

// builderSpecTier assigns a deterministic relative reasoning tier to a
// tournament builder so higher-tier builders (e.g. MEDIUM thinking or frontier
// model/agent) are protected from premature LOW early-pass cancellation and win
// equal-matrix ties.
func builderSpecTier(spec tournamentBuilderSpec) int {
	tier := thinkingLevelRank(spec.thinkingLevel)
	if m := strings.TrimSpace(spec.model); m != "" && !strings.Contains(strings.ToLower(m), "flash") {
		tier += 10
	}
	if a := strings.ToLower(strings.TrimSpace(spec.agent)); a != "" && a != "fast" {
		tier += 10
	}
	return tier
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
		phase1Ctx, cancelPhase1 = withPhaseTimeout(ctx, pb.tournamentPhase1Timeout(time.Now(), o.hasEscalation()))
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

	var twJobs []testWriterJob
	if o.useTournamentTestWriter() {
		twJobs = o.testWriterJobs(StrategyTournament)
	}
	twFiles := make([]contractTestFile, len(twJobs))
	twErrs := make([]string, len(twJobs))
	dualOracle := o.useDualTestOracle(StrategyTournament)
	liveOracleStream := o.useLiveOracleStream(StrategyTournament) && len(twJobs) > 0

	maxTier, minTier := 0, 0
	for i, sp := range specs {
		if i == 0 || sp.tier > maxTier {
			maxTier = sp.tier
		}
		if i == 0 || sp.tier < minTier {
			minTier = sp.tier
		}
	}
	hasTierSplit := maxTier > minTier
	protectHigherTier := o.cfg.Rounds >= 2 && hasTierSplit
	higherTierCount := 0
	if protectHigherTier {
		for _, sp := range specs {
			if sp.tier == maxTier {
				higherTierCount++
			}
		}
	}
	var higherTierGrace time.Duration
	if protectHigherTier && o.cfg.StragglerGrace > 0 {
		higherTierGrace = max(o.cfg.StragglerGrace, higherTierStragglerGraceMin)
	}

	buildersCtx, cancelBuilders := context.WithCancel(phase1Ctx)
	defer cancelBuilders()
	quorum := newTieredStragglerQuorum(o.cfg.StragglerGrace, higherTierGrace, len(specs), len(twJobs), higherTierCount, cancelBuilders)
	defer quorum.stop()

	evalBaseCtx := ctx
	if evalBaseCtx.Err() != nil {
		evalBaseCtx = context.WithoutCancel(ctx)
	}
	earlyEvalCtx, cancelEarlyEval := context.WithCancel(evalBaseCtx)
	defer cancelEarlyEval()

	type earlyEvalResult struct {
		done   bool
		valid  bool
		slot   tournamentEvalSlot
		errMsg string
	}
	var (
		twWG                 sync.WaitGroup
		oracleReady          = make(chan struct{})
		phase1ContractTests  []contractTestFile
		earlyEvalWG          sync.WaitGroup
		earlySlots           = make([]earlyEvalResult, len(specs))
		earlyWin             atomic.Int32
		earlyWinMu           sync.Mutex
		higherTierUnresolved = higherTierCount
		deferredEarlyWin     = -1
	)
	earlyWin.Store(-1)
	cancelledByOrchestrator := func() bool {
		return (quorum.wasTriggered() || earlyWin.Load() >= 0) && phase1Ctx.Err() == nil
	}
	resolveHigherTier := func(allowPromote bool) {
		earlyWinMu.Lock()
		if higherTierUnresolved > 0 {
			higherTierUnresolved--
		}
		winIdx := -1
		if allowPromote && higherTierUnresolved == 0 && deferredEarlyWin >= 0 && earlyWin.Load() < 0 {
			if earlyWin.CompareAndSwap(-1, int32(deferredEarlyWin)) {
				winIdx = deferredEarlyWin
			}
		}
		earlyWinMu.Unlock()
		if winIdx >= 0 {
			quorum.stop()
			cancelBuilders()
			cancelEarlyEval()
			postBoardFinding(context.WithoutCancel(ctx), b, fmt.Sprintf("tournament Phase-1 early-pass short-circuit: %s promoted after higher-tier builder(s) resolved; cancelling remaining lower-tier builder(s)", specs[winIdx].id))
		}
	}

	// Launch independent adversarial test writer(s) in parallel at t=0 (zero added wall time).
	for i, job := range twJobs {
		wg.Add(1)
		twWG.Add(1)
		go func(idx int, j testWriterJob) {
			defer wg.Done()
			defer twWG.Done()
			defer quorum.markAuxDone()
			if exceeded, reason := budget.Exceeded(); exceeded {
				twErrs[idx] = fmt.Sprintf("tournament %s skipped: budget exceeded: %s", j.WorkerID, reason)
				return
			}
			if phase1Ctx.Err() != nil {
				twErrs[idx] = fmt.Sprintf("tournament %s skipped: %v", j.WorkerID, phase1Ctx.Err())
				return
			}
			wt, err := createWorktree(phase1Ctx, o.cfg.RepoDir, origSHA)
			if err != nil {
				twErrs[idx] = fmt.Sprintf("tournament %s skipped: %v", j.WorkerID, err)
				return
			}
			defer removeWorktree(o.cfg.RepoDir, wt)

			var prompt string
			if j.Lens == lensGeneric {
				prompt = buildTournamentTestWriterPrompt(o.cfg.Prompt, starterSection, origTestFiles)
			} else {
				prompt = buildDualTestWriterPrompt(j.Lens, o.cfg.Prompt, starterSection, "", "", nil, origTestFiles, true)
			}
			twAgent := o.agentForRole("test-writer")
			wres, werr := o.cfg.Backend.RunWorker(phase1Ctx, WorkerTask{
				WorkerID:       j.WorkerID,
				Role:           "test-writer",
				Agent:          twAgent,
				Prompt:         prompt,
				WorkDir:        wt,
				BaseSHA:        origSHA,
				OwnedPaths:     []string{j.Filename},
				BoardURL:       boardURL,
				Token:          token,
				Model:          o.cfg.ModelWorker,
				Temperature:    o.cfg.Temperature,
				ThinkingBudget: o.cfg.ThinkingBudget,
				ThinkingLevel:  o.thinkingLevelForTestWriter(j),
				MaxTurns:       j.MaxTurns,
			})
			budget.AddWorkerResult(j.WorkerID, o.costModelHint(o.cfg.ModelWorker, twAgent), wres)
			if werr != nil && strings.TrimSpace(wres.Patch) == "" {
				twErrs[idx] = fmt.Sprintf("tournament %s skipped: %v", j.WorkerID, werr)
				return
			}
			extractCtx, extractCancel := context.WithTimeout(context.WithoutCancel(phase1Ctx), 5*time.Second)
			content, cerr := extractContractTestFile(extractCtx, wt, wres.Patch, j.Filename, origTestFiles)
			extractCancel()
			if cerr != nil {
				if werr != nil {
					twErrs[idx] = fmt.Sprintf("tournament %s skipped: %v", j.WorkerID, werr)
				} else {
					twErrs[idx] = fmt.Sprintf("tournament %s skipped: %v", j.WorkerID, cerr)
				}
				return
			}
			totalTests, assertingTests := CountAssertingGoTestFuncs(j.Filename, content)
			twFiles[idx] = contractTestFile{
				Filename:       j.Filename,
				WorkerID:       j.WorkerID,
				Content:        content,
				TotalTests:     totalTests,
				AssertingTests: assertingTests,
			}
			// Split-Oracle Train/Val (H29): when DualTestOracle && LiveOracleStream
			// are both active, publish w-test-spec as the live training oracle
			// (KindArtifact with oracle_file) and keep w-test-chaos as a held-out
			// blind validation oracle during Phase 1 (non-artifact KindFinding
			// with no oracle_file metadata so fastagent never injects it).
			isHeldOutBlindOracle := dualOracle && j.Lens == lensChaos
			if liveOracleStream && buildersCtx.Err() == nil && !isHeldOutBlindOracle {
				publishLiveOracle(phase1Ctx, b, j.WorkerID, j.Filename, content, totalTests, assertingTests)
			} else if isHeldOutBlindOracle {
				if parsesGoTestSource(j.Filename, content) {
					postBoardFinding(context.WithoutCancel(ctx), b, fmt.Sprintf("[held-out chaos oracle validated: %s (%s) asserting=%d/%d, kept blind during Phase 1]", j.Filename, j.WorkerID, assertingTests, totalTests))
				}
				if totalTests > 0 && assertingTests == 0 {
					postBoardFinding(context.WithoutCancel(ctx), b, fmt.Sprintf("WARNING: oracle %s (%s) has asserting=0/%d (vacuous tests with zero assertions)", j.Filename, j.WorkerID, totalTests))
				}
			} else if totalTests > 0 && assertingTests == 0 {
				postBoardFinding(context.WithoutCancel(ctx), b, fmt.Sprintf("WARNING: oracle %s (%s) has asserting=0/%d (vacuous tests with zero assertions)", j.Filename, j.WorkerID, totalTests))
			}
		}(i, job)
	}
	go func() {
		twWG.Wait()
		for i := range twJobs {
			if strings.TrimSpace(twFiles[i].Content) != "" {
				phase1ContractTests = append(phase1ContractTests, twFiles[i])
			}
		}
		close(oracleReady)
	}()

	// Launch N parallel full-package builders at t=0.
	builderMaxTurns := o.maxTurnsForRole("builder")
	for i, sp := range specs {
		wg.Add(1)
		go func(idx int, spec tournamentBuilderSpec) {
			defer wg.Done()
			out := rawBuilderResult{spec: spec, order: idx}
			hasValidPatch := false
			isHigherTier := protectHigherTier && spec.tier == maxTier
			handedToEarlyEval := false
			defer func() {
				rawResults[idx] = out
				quorum.markBuilderDoneWithTier(hasValidPatch, isHigherTier)
				if isHigherTier && !handedToEarlyEval {
					resolveHigherTier(!hasValidPatch)
				}
			}()

			if exceeded, reason := budget.Exceeded(); exceeded {
				out.err = "budget exceeded: " + reason
				recordErr(spec.id, out.err)
				return
			}
			if buildersCtx.Err() != nil {
				if cancelledByOrchestrator() {
					cancelledSiblings.Add(1)
					return
				}
				out.err = buildersCtx.Err().Error()
				recordErr(spec.id, out.err)
				return
			}
			wt, err := createWorktree(buildersCtx, o.cfg.RepoDir, origSHA)
			if err != nil {
				if cancelledByOrchestrator() {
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
			prompt := buildTournamentBuilderPrompt(o.cfg.Prompt, starterSection, spec, liveBoardURL != "", liveOracleStream)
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
				FallbackModels: o.fallbackModelsFor(spec.model),
				Temperature:    &temp,
				ThinkingBudget: o.cfg.ThinkingBudget,
				ThinkingLevel:  spec.thinkingLevel,
				MaxTurns:       builderMaxTurns,
			})
			budget.AddWorkerResult(spec.id, o.costModelHint(spec.model, spec.agent), wres)

			salvaged := werr != nil && strings.TrimSpace(wres.Patch) != ""
			if werr != nil && !salvaged {
				if cancelledByOrchestrator() {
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
			var strippedOracles []string
			patch, strippedOracles = gate.StripContractTestDiffs(patch)
			if len(strippedOracles) > 0 {
				postBoardFinding(context.WithoutCancel(ctx), b, fmt.Sprintf("[oracle-guard] stripped tampered test edit(s) from %s: %s", spec.id, strings.Join(strippedOracles, ", ")))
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
					if cancelledByOrchestrator() {
						cancelledSiblings.Add(1)
					}
					postBoardFinding(context.WithoutCancel(ctx), b, fmt.Sprintf("salvaged partial diff from %s (%d bytes) after: %s", spec.id, len(patch), truncateError(werr.Error(), 160)))
				}
			}
			hasValidPatch = true
			stall.RecordProgress(spec.id)

			// Round-1 Early-Pass Short-Circuit: evaluate finished builders
			// immediately against the pristine gate oracle (both live w-test-spec
			// and held-out blind w-test-chaos) once ALL oracle test writers
			// complete. On clean 100% pass across every expected oracle (>=8
			// asserting tests under -race, >=2 asserting chaos, 0 API drift,
			// 0 data races), cancel remaining Phase-1 builders unless a
			// higher-tier builder is still running on Rounds >= 2.
			if liveOracleStream && earlyWin.Load() < 0 && buildersCtx.Err() == nil {
				handedToEarlyEval = true
				candPatch := out.patch
				candSummary := out.summary
				candPartial := out.partial
				candSalvageReason := out.salvageReason
				earlyEvalWG.Add(1)
				go func() {
					defer earlyEvalWG.Done()
					if isHigherTier {
						defer resolveHigherTier(true)
					}
					select {
					case <-oracleReady:
					case <-earlyEvalCtx.Done():
						return
					}
					if len(phase1ContractTests) == 0 || earlyEvalCtx.Err() != nil || earlyWin.Load() >= 0 {
						return
					}
					evalCtx, cancel := context.WithTimeout(earlyEvalCtx, tournamentEvalCmdTimeout*3)
					ev, ok := o.evaluateTournamentBuilder(evalCtx, origSHA, origTestFiles, origAPI, phase1ContractTests, candPatch)
					cancel()
					if earlyEvalCtx.Err() != nil {
						return
					}
					if !ok {
						earlySlots[idx] = earlyEvalResult{
							done:   true,
							valid:  false,
							errMsg: ev.matrix.errMsg,
						}
						return
					}
					slot := tournamentEvalSlot{
						cand: tournamentCandidate{
							worker:        spec.id,
							order:         idx,
							tier:          spec.tier,
							patch:         ev.prodPatch,
							summary:       candSummary,
							partial:       candPartial,
							salvageReason: candSalvageReason,
							matrix:        ev.matrix,
						},
						cleanedTests:  ev.cleanedTests,
						compiledFiles: ev.compiledFiles,
						failedCompile: ev.failedCompile,
						collided:      ev.collided,
						valid:         true,
					}
					earlySlots[idx] = earlyEvalResult{
						done:  true,
						valid: true,
						slot:  slot,
					}
					if isEarlyPassWinner(ev, phase1ContractTests, len(twJobs)) {
						earlyWinMu.Lock()
						canCancelNow := !protectHigherTier || spec.tier >= maxTier || higherTierUnresolved == 0
						if canCancelNow {
							won := earlyWin.CompareAndSwap(-1, int32(idx))
							earlyWinMu.Unlock()
							if won {
								quorum.stop()
								cancelBuilders()
								cancelEarlyEval()
								postBoardFinding(context.WithoutCancel(ctx), b, fmt.Sprintf("tournament Phase-1 early-pass short-circuit: %s passed %d/%d oracle tests under -race across %d/%d oracle(s) (0 API drift, 0 races); cancelling remaining Phase-1 builders", spec.id, ev.matrix.passCount, ev.matrix.totalCount, len(ev.compiledFiles), len(twJobs)))
							}
						} else {
							if deferredEarlyWin < 0 {
								deferredEarlyWin = idx
							}
							earlyWinMu.Unlock()
							postBoardFinding(context.WithoutCancel(ctx), b, fmt.Sprintf("tournament Phase-1 early-pass deferred: %s passed %d/%d oracle tests under -race across %d/%d oracle(s); waiting for higher-tier builder(s)", spec.id, ev.matrix.passCount, ev.matrix.totalCount, len(ev.compiledFiles), len(twJobs)))
						}
					}
				}()
			}
		}(i, sp)
	}

	wg.Wait()
	<-oracleReady
	earlyEvalWG.Wait()
	quorum.stop()
	cancelBuilders()
	cancelEarlyEval()
	cancelPhase1()
	res.CancelledSiblings = int(cancelledSiblings.Load())
	if quorum.wasTriggered() && earlyWin.Load() < 0 {
		postBoardFinding(ctx, b, fmt.Sprintf("tournament straggler quorum reached (%d/%d builders finished with patches); cancelled straggler(s) after %s grace", quorum.patchCount(), len(specs), quorum.effectiveGrace()))
	}

	var contractTests []contractTestFile
	for i := range twJobs {
		if strings.TrimSpace(twFiles[i].Content) != "" {
			contractTests = append(contractTests, twFiles[i])
		}
		if twErrs[i] != "" {
			postBoardFinding(ctx, b, twErrs[i])
		}
	}

	// Phase 2: evaluate remaining builders in parallel against the pristine
	// contract test suite with graceful compile isolation across dual-lens
	// oracle files. Reuse completed Phase-1 early evaluations and skip
	// un-evaluated stragglers when Phase-1 early-pass short-circuit already
	// proved a clean 100% winner. Cancel hanging sibling evaluations as soon as
	// any candidate passes 100% across all expected oracles or 12s after the
	// first compiling passing candidate completes.
	slots := make([]tournamentEvalSlot, len(rawResults))
	earlyWinnerIdx := int(earlyWin.Load())
	evalAllCtx, cancelEvalAll := context.WithCancel(evalBaseCtx)
	defer cancelEvalAll()

	var (
		stragglerOnce sync.Once
		stragglerMu   sync.Mutex
		stragglerTmr  *time.Timer
		evalDone      bool
	)
	armStragglerTimer := func() {
		if tournamentEvalStragglerTimeout <= 0 {
			return
		}
		stragglerOnce.Do(func() {
			stragglerMu.Lock()
			if !evalDone {
				stragglerTmr = time.AfterFunc(tournamentEvalStragglerTimeout, cancelEvalAll)
			}
			stragglerMu.Unlock()
		})
	}
	stopStragglerTimer := func() {
		stragglerMu.Lock()
		evalDone = true
		if stragglerTmr != nil {
			stragglerTmr.Stop()
			stragglerTmr = nil
		}
		stragglerMu.Unlock()
	}
	defer stopStragglerTimer()

	haveEarlyPassing := false
	launchedEval := false
	var higherTierEvalPending atomic.Int32
	if protectHigherTier {
		for i, rr := range rawResults {
			if earlySlots[i].done || earlyWinnerIdx >= 0 || strings.TrimSpace(rr.patch) == "" {
				continue
			}
			if rr.spec.tier == maxTier {
				higherTierEvalPending.Add(1)
			}
		}
	}
	var evalWG sync.WaitGroup
	for i, rr := range rawResults {
		if earlySlots[i].done {
			if earlySlots[i].valid {
				slots[i] = earlySlots[i].slot
				if earlySlots[i].slot.cand.matrix.compiles && earlySlots[i].slot.cand.matrix.passCount > 0 {
					haveEarlyPassing = true
				}
			} else if earlyWinnerIdx < 0 && earlySlots[i].errMsg != "" {
				recordErr(rr.spec.id, earlySlots[i].errMsg)
				rejected.Add(1)
			}
			continue
		}
		if earlyWinnerIdx >= 0 || strings.TrimSpace(rr.patch) == "" {
			continue
		}
		launchedEval = true
		evalWG.Add(1)
		go func(idx int, r rawBuilderResult) {
			defer evalWG.Done()
			isHigherTierEval := protectHigherTier && r.spec.tier == maxTier
			if isHigherTierEval {
				defer higherTierEvalPending.Add(-1)
			}
			evalCtx, cancel := context.WithTimeout(evalAllCtx, tournamentEvalCmdTimeout*3)
			defer cancel()
			ev, ok := o.evaluateTournamentBuilder(evalCtx, origSHA, origTestFiles, origAPI, contractTests, r.patch)
			if !ok {
				if evalAllCtx.Err() != nil && evalBaseCtx.Err() == nil {
					return
				}
				recordErr(r.spec.id, ev.matrix.errMsg)
				rejected.Add(1)
				return
			}
			if evalAllCtx.Err() != nil && evalBaseCtx.Err() == nil && ev.matrix.passCount == 0 && !ev.matrix.testCmdOK {
				return
			}
			slots[idx] = tournamentEvalSlot{
				cand: tournamentCandidate{
					worker:        r.spec.id,
					order:         r.order,
					tier:          r.spec.tier,
					patch:         ev.prodPatch,
					summary:       r.summary,
					partial:       r.partial,
					salvageReason: r.salvageReason,
					matrix:        ev.matrix,
				},
				cleanedTests:  ev.cleanedTests,
				compiledFiles: ev.compiledFiles,
				failedCompile: ev.failedCompile,
				collided:      ev.collided,
				valid:         true,
			}
			if isEvalAllPassAcrossOracles(ev, contractTests) {
				if !protectHigherTier || r.spec.tier >= maxTier || higherTierEvalPending.Load() == 0 {
					cancelEvalAll()
				} else {
					armStragglerTimer()
				}
			} else if ev.matrix.compiles && ev.matrix.passCount > 0 {
				armStragglerTimer()
			}
		}(i, rr)
	}
	if haveEarlyPassing && launchedEval {
		armStragglerTimer()
	}
	evalWG.Wait()
	stopStragglerTimer()

	activeContractTests, droppedTests := resolveActiveContractTests(contractTests, slots)
	if len(droppedTests) > 0 {
		keptNames := contractTestFilenames(activeContractTests)
		postBoardFinding(ctx, b, fmt.Sprintf("tournament compile isolation: dropped non-compiling contract test %s (kept %s)", strings.Join(droppedTests, ", "), strings.Join(keptNames, ", ")))
	}

	var candidates []tournamentCandidate
	for _, sl := range slots {
		if !sl.valid {
			continue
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

	var installedFiles []string
	var installedContractTests []contractTestFile
	cleanedUp := false
	cleanupContract := func() {
		if cleanedUp {
			return
		}
		cleanedUp = true
		for i := len(installedFiles) - 1; i >= 0; i-- {
			_, _ = g.RemoveBaseFile(context.WithoutCancel(ctx), installedFiles[i], "swarm: remove temporary contract tests")
		}
		stripCtx, stripCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		stripped, stripErr := g.StripNewTestFiles(stripCtx)
		stripCancel()
		if stripErr == nil && len(stripped) > 0 {
			postBoardFinding(context.WithoutCancel(ctx), b, "stripped newly-added test file(s): "+strings.Join(stripped, ", "))
		}
	}
	defer cleanupContract()

	if ctx.Err() == nil {
		for _, cf := range activeContractTests {
			if strings.TrimSpace(cf.Content) == "" {
				continue
			}
			if _, cerr := g.CommitBaseFile(ctx, cf.Filename, cf.Content, fmt.Sprintf("swarm(%s): add temporary contract tests", cf.WorkerID)); cerr == nil {
				installedFiles = append(installedFiles, cf.Filename)
				installedContractTests = append(installedContractTests, cf)
			} else {
				postBoardFinding(ctx, b, fmt.Sprintf("tournament contract test install (%s) skipped: %v", cf.Filename, cerr))
			}
		}
	}
	contractInstalled := len(installedFiles) > 0

	testFreeNoContract := !contractInstalled &&
		best.matrix.compiles &&
		len(best.matrix.apiViolations) == 0 &&
		best.matrix.totalCount == 0 &&
		best.matrix.testCmdOK

	recordAuditOutcome := func(auditOut specAuditOutcome) {
		if auditOut.escalated {
			res.Escalated = true
			if auditOut.escalationImproved {
				res.EscalationImproved = true
			}
		}
	}

	if isTournamentAllPass(best.matrix) {
		// Case A1: Round-1 winner compiles cleanly with 0 API drift and passes 100% of tests.
		postBoardFinding(ctx, b, fmt.Sprintf("tournament winner %s passed %d/%d tests under -race", best.worker, best.matrix.passCount, best.matrix.totalCount))
		if o.useSpecAuditor() && pb.hasSpecAuditorBudget(time.Now()) {
			recordAuditOutcome(o.runSpecAudit(ctx, pb, b, g, budget, boardURL, liveBoardURL, token, &merged, res.Escalated))
		}
	} else if testFreeNoContract {
		// Case A2: contract test writers failed/timed out on a test-free repo. Avoid wasting
		// Phase 2 on a 0/0 synth round; run w-review + integrator-audit directly against the
		// best compiling, API-clean builder ranked via build + API + vet + diff heuristics.
		postBoardFinding(ctx, b, fmt.Sprintf("tournament w-test unavailable; running w-review + integrator-audit directly on top compiling builder %s (vet_ok=%v)", best.worker, best.matrix.vetOK))
		if o.useSpecAuditor() && pb.hasSpecAuditorBudget(time.Now()) {
			recordAuditOutcome(o.runSpecAudit(ctx, pb, b, g, budget, boardURL, liveBoardURL, token, &merged, res.Escalated))
		}
	} else {
		// Case B: Run Round 2 Cross-Pollination Repair/Synthesis (synth-r2).
		// Always cap synth-r2 wall budget when phase budgeting is active:
		// min(55% remaining, 130s) with escalation or min(55% remaining, 150s)
		// without escalation, so a stuck synth-r2 cannot starve synth-r3,
		// synth-escalate, or w-review.
		r2Adopted := false
		if ctx.Err() == nil {
			if exceeded, reason := budget.Exceeded(); !exceeded {
				var synthR2Timeout time.Duration
				if pb.enabled {
					if o.hasEscalation() {
						synthR2Timeout = pb.tournamentSynthR2EscalationTimeout(time.Now())
					} else {
						synthR2Timeout = pb.tournamentSynthR2Timeout(time.Now())
					}
				}
				best, r2Adopted = o.runTournamentSynthRound(
					ctx, b, g, budget, boardURL, liveBoardURL, token,
					2, synthR2Timeout, origSHA, origTestFiles, origAPI, best, candidates, installedContractTests, &merged, &rejected,
				)
			} else {
				postBoardFinding(ctx, b, "tournament synth-r2 skipped: "+reason)
			}
		}

		// Optional Round 3 (synth-r3) when >= 90s remains and failures or API drift persist.
		// When failure-aware escalation is configured, skip redundant cheap synth-r3
		// and proceed directly to synth-escalate.
		resolvedTestFree := !contractInstalled &&
			best.matrix.compiles &&
			len(best.matrix.apiViolations) == 0 &&
			best.matrix.totalCount == 0 &&
			best.matrix.testCmdOK
		skipR3ForEscalation := o.hasEscalation()
		if !isTournamentAllPass(best.matrix) && !resolvedTestFree && !skipR3ForEscalation && ctx.Err() == nil {
			if exceeded, reason := budget.Exceeded(); !exceeded {
				if !pb.enabled || pb.remaining(time.Now()) >= minTournamentSynthR3Remaining {
					best, _ = o.runTournamentSynthRound(
						ctx, b, g, budget, boardURL, liveBoardURL, token,
						3, 0, origSHA, origTestFiles, origAPI, best, candidates, installedContractTests, &merged, &rejected,
					)
				}
			} else {
				postBoardFinding(ctx, b, "tournament synth-r3 skipped: "+reason)
			}
		}

		// Failure-Aware Automatic Escalation Cascade: fire ONE focused synth-escalate
		// pass ONLY when failures, non-compilation, race, or API drift persist (including
		// after synth-r2 rollback), escalation is configured, >= 75s wall budget remains,
		// and token/USD budgets allow.
		resolvedTestFree = !contractInstalled &&
			best.matrix.compiles &&
			len(best.matrix.apiViolations) == 0 &&
			best.matrix.totalCount == 0 &&
			best.matrix.testCmdOK
		needsEscalation := !isTournamentAllPass(best.matrix) && !resolvedTestFree &&
			(len(best.matrix.failedTests) > 0 || !best.matrix.compiles || !best.matrix.testCmdOK || best.matrix.hasDataRace || len(best.matrix.apiViolations) > 0 || !r2Adopted)
		if needsEscalation && o.hasEscalation() && ctx.Err() == nil {
			if exceeded, reason := budget.Exceeded(); exceeded {
				postBoardFinding(ctx, b, "tournament synth-escalate skipped: "+reason)
			} else if !o.hasEscalationWallBudget(pb) {
				postBoardFinding(ctx, b, fmt.Sprintf("tournament synth-escalate skipped: remaining wall budget below %s", minEscalationRemaining))
			} else {
				res.Escalated = true
				var improved bool
				best, improved = o.runTournamentEscalation(
					ctx, b, g, budget, boardURL, liveBoardURL, token,
					origSHA, origTestFiles, origAPI, best, candidates, installedContractTests, &merged, &rejected,
				)
				res.EscalationImproved = improved
			}
		}

		nearPassForAudit := best.matrix.totalCount > 0 &&
			float64(best.matrix.passCount)/float64(best.matrix.totalCount) >= 0.85
		readyForAudit := best.matrix.compiles &&
			len(best.matrix.apiViolations) == 0 &&
			(isTournamentAllPass(best.matrix) || nearPassForAudit || (!contractInstalled && best.matrix.totalCount == 0 && best.matrix.testCmdOK))
		if readyForAudit && o.useSpecAuditor() && pb.hasSpecAuditorBudget(time.Now()) {
			recordAuditOutcome(o.runSpecAudit(ctx, pb, b, g, budget, boardURL, liveBoardURL, token, &merged, res.Escalated))
		}
	}

	cleanupContract()

	res.Merged = int(merged.Load())
	res.Rejected = int(rejected.Load())
	res.BestWorker = best.worker
	res.BestScore = tournamentScore(best.matrix)
	res.BestScoreSet = true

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

type tournamentEvalSlot struct {
	cand          tournamentCandidate
	cleanedTests  map[string]string
	compiledFiles map[string]bool
	failedCompile map[string]string
	collided      bool
	valid         bool
}

type tournamentEvalResult struct {
	prodPatch     string
	cleanedTests  map[string]string
	compiledFiles map[string]bool
	failedCompile map[string]string
	collided      bool
	matrix        testMatrix
}

func unionTestMatrices(mats []testMatrix) testMatrix {
	out := testMatrix{
		compiles:     true,
		testCompiles: true,
		testCmdOK:    true,
		passedTests:  make(map[string]bool),
	}
	failedSet := make(map[string]bool)
	var outParts []string
	for _, m := range mats {
		if !m.testCmdOK {
			out.testCmdOK = false
		}
		if m.hasDataRace {
			out.hasDataRace = true
		}
		if out.errMsg == "" && m.errMsg != "" {
			out.errMsg = m.errMsg
		}
		for _, f := range m.failedTests {
			if !failedSet[f] {
				failedSet[f] = true
				out.failedTests = append(out.failedTests, f)
				delete(out.passedTests, f)
			}
		}
		for p := range m.passedTests {
			if !failedSet[p] {
				out.passedTests[p] = true
			}
		}
		if trimmed := strings.TrimSpace(m.output); trimmed != "" {
			outParts = append(outParts, trimmed)
		}
	}
	out.passCount = len(out.passedTests)
	out.totalCount = out.passCount + len(out.failedTests)
	out.testCmdOK = out.testCmdOK && !out.hasDataRace
	out.output = strings.Join(outParts, "\n")
	return out
}

func resolveActiveContractTests(contractTests []contractTestFile, slots []tournamentEvalSlot) ([]contractTestFile, []string) {
	if len(contractTests) == 0 {
		return nil, nil
	}
	updated := make([]contractTestFile, len(contractTests))
	copy(updated, contractTests)

	compilingSlots := 0
	compiledBy := make(map[string]int, len(updated))
	collidedCount := 0
	for i := range slots {
		sl := &slots[i]
		if !sl.valid {
			continue
		}
		for j := range updated {
			if cleaned, ok := sl.cleanedTests[updated[j].Filename]; ok && strings.TrimSpace(cleaned) != "" {
				updated[j].Content = cleaned
			}
		}
		if !sl.cand.matrix.compiles {
			continue
		}
		compilingSlots++
		if sl.collided {
			collidedCount++
		}
		for fname, ok := range sl.compiledFiles {
			if ok {
				compiledBy[fname]++
			}
		}
	}

	var active []contractTestFile
	var dropped []string
	if len(updated) > 1 && compilingSlots > 0 {
		for _, cf := range updated {
			if compiledBy[cf.Filename] > 0 {
				active = append(active, cf)
			} else {
				dropped = append(dropped, cf.Filename)
			}
		}
		if len(active) == 0 {
			// None compiled on any builder; still drop files with Go syntax errors
			// while retaining syntactically valid files (e.g. missing exported API).
			dropped = nil
			for _, cf := range updated {
				if parsesGoTestSource(cf.Filename, cf.Content) {
					active = append(active, cf)
				} else {
					dropped = append(dropped, cf.Filename)
				}
			}
		} else if len(active) > 1 && collidedCount == compilingSlots {
			// Both compiled individually on every builder but collided when
			// combined; keep the primary spec oracle on the staging branch so
			// synth-r2 can run `go test ./...` cleanly.
			for _, cf := range active[1:] {
				dropped = append(dropped, cf.Filename)
			}
			active = active[:1]
		}
	} else {
		active = updated
	}

	// If an active contract file compiled on at least one builder, ensure any
	// other compiling builder that failed to compile that file cannot falsely
	// claim 100% pass from a fallback subset.
	if len(active) > 1 {
		for i := range slots {
			sl := &slots[i]
			if !sl.valid || !sl.cand.matrix.compiles || len(sl.compiledFiles) == 0 {
				continue
			}
			for _, cf := range active {
				if sl.compiledFiles[cf.Filename] {
					continue
				}
				failName := "compile:" + cf.Filename
				sl.cand.matrix.failedTests = append(sl.cand.matrix.failedTests, failName)
				sl.cand.matrix.totalCount++
				sl.cand.matrix.testCmdOK = false
				if cerrOut := strings.TrimSpace(sl.failedCompile[cf.Filename]); cerrOut != "" {
					if sl.cand.matrix.output != "" {
						sl.cand.matrix.output += "\n"
					}
					sl.cand.matrix.output += fmt.Sprintf("--- %s compile error ---\n%s", cf.Filename, cerrOut)
				}
			}
		}
	}

	return active, dropped
}

func (o *Orchestrator) evaluateTournamentBuilder(
	ctx context.Context,
	origSHA string,
	origTestFiles map[string]struct{},
	origAPI gate.OrigAPISnapshot,
	contractTests []contractTestFile,
	rawPatch string,
) (tournamentEvalResult, bool) {
	wt, err := createWorktree(ctx, o.cfg.RepoDir, origSHA)
	if err != nil {
		return tournamentEvalResult{matrix: testMatrix{errMsg: err.Error()}}, false
	}
	defer removeWorktree(o.cfg.RepoDir, wt)

	rawPatch, _ = gate.StripContractTestDiffs(rawPatch)
	if strings.TrimSpace(rawPatch) == "" {
		return tournamentEvalResult{matrix: testMatrix{errMsg: "empty production patch after stripping oracle test edits"}}, false
	}
	if out, aerr := applyPatchInDir(ctx, wt, rawPatch); aerr != nil {
		return tournamentEvalResult{matrix: testMatrix{errMsg: fmt.Sprintf("patch apply failed: %v (%s)", aerr, strings.TrimSpace(out))}}, false
	}

	// Strip agent-created *_test.go files (preserving starter tests) so helper
	// symbols like fakeClock never collide with orchestrator contract tests.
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

	apiViolations := gate.CheckExportedAPIWithPrompt(origAPI, wt, o.cfg.Prompt)

	prodPatch, perr := gate.CaptureDiff(ctx, wt)
	if perr != nil || strings.TrimSpace(prodPatch) == "" {
		return tournamentEvalResult{matrix: testMatrix{errMsg: "empty production patch after stripping test files"}}, false
	}
	diffIssues := countDiffLintIssues(prodPatch)

	if !prodCompiles {
		out := buildOut
		if len(apiViolations) > 0 {
			out = gate.FormatAPIViolations(apiViolations) + "\n\n" + out
		}
		return tournamentEvalResult{
			prodPatch: prodPatch,
			matrix: testMatrix{
				compiles:      false,
				compileErrors: countCompileErrors(buildOut),
				apiViolations: apiViolations,
				diffIssues:    diffIssues,
				passedTests:   make(map[string]bool),
				output:        out,
				errMsg:        "go build ./... failed",
			},
		}, true
	}

	if !hasGo {
		return tournamentEvalResult{
			prodPatch: prodPatch,
			matrix: testMatrix{
				compiles:      true,
				testCompiles:  true,
				testCmdOK:     true,
				vetOK:         true,
				apiViolations: apiViolations,
				diffIssues:    diffIssues,
				passedTests:   make(map[string]bool),
			},
		}, true
	}

	// Only run a separate `go vet ./...` subprocess when no contract tests ran
	// (`go test` already invokes vet); this preserves vet-based ranking when
	// test writers fail without paying an extra vet round-trip in normal runs.
	vetOK := true
	vetIssues := 0
	var vetOut string
	if len(contractTests) == 0 {
		var vetErr error
		vetOut, vetErr = o.runEvalCmd(ctx, wt, env, tournamentVetCmdTimeout, "go", "vet", "./...")
		vetOK = vetErr == nil
		if !vetOK {
			vetIssues = countVetIssues(vetOut)
		}
	}

	cleanedTests := make(map[string]string)
	compiledFiles := make(map[string]bool)
	failedCompile := make(map[string]string)

	runSubset := func(subset []contractTestFile) (testMatrix, bool) {
		for _, cf := range contractTests {
			_ = os.Remove(filepath.Join(wt, cf.Filename))
		}
		var written []contractTestFile
		for _, cf := range subset {
			if strings.TrimSpace(cf.Content) == "" {
				continue
			}
			if werr := os.WriteFile(filepath.Join(wt, cf.Filename), []byte(cf.Content), 0o644); werr == nil {
				written = append(written, cf)
			}
		}
		testOut, testErr := o.runEvalCmd(ctx, wt, env, tournamentMatrixCmdTimeout, tournamentMatrixTestCmd[0], tournamentMatrixTestCmd[1:]...)
		if testErr != nil {
			if cleaned, cerr := gate.CleanUnusedImports(wt, testOut); cerr == nil && cleaned {
				testOut, testErr = o.runEvalCmd(ctx, wt, env, tournamentMatrixCmdTimeout, tournamentMatrixTestCmd[0], tournamentMatrixTestCmd[1:]...)
				for _, cf := range written {
					if data, rerr := os.ReadFile(filepath.Join(wt, cf.Filename)); rerr == nil && len(bytes.TrimSpace(data)) > 0 {
						cleanedTests[cf.Filename] = string(data)
					}
					_ = os.Remove(filepath.Join(wt, cf.Filename))
				}
				if updatedPatch, uerr := gate.CaptureDiff(ctx, wt); uerr == nil && strings.TrimSpace(updatedPatch) != "" {
					prodPatch = updatedPatch
				}
			}
		}
		return parseGoTestMatrix(testOut, true, testErr), isGoTestTimedOut(testOut, testErr)
	}

	var mat testMatrix
	collided := false
	if len(contractTests) == 0 {
		mat, _ = runSubset(nil)
	} else {
		var timedOut bool
		mat, timedOut = runSubset(contractTests)
		if mat.testCompiles {
			for _, cf := range contractTests {
				compiledFiles[cf.Filename] = true
			}
			// If the combined dual-oracle run terminated early on EITHER timeout
			// OR panic (e.g. a TestChaos_* panic/deadlock aborting the binary
			// before TestSpec_* tests execute), run a fast 12s isolated TestSpec
			// fallback so passing TestSpec_* results are preserved for ranking
			// and cross-pollination.
			expectedSpecTests, expectedSpecPrefixTests := expectedContractSpecTestCounts(contractTests)
			earlyTerminated := timedOut || (!mat.testCmdOK &&
				(mat.totalCount < expectedSpecTests ||
					(expectedSpecPrefixTests > 0 && countObservedTestsWithPrefix(mat, "TestSpec") < expectedSpecPrefixTests)))
			if earlyTerminated && len(contractTests) == 2 && ctx.Err() == nil && hasContractFile(contractTests, contractSpecTestFilename) {
				specOut, specErr := o.runEvalCmd(ctx, wt, env, tournamentSpecFallbackCmdTimeout, tournamentSpecFallbackTestCmd[0], tournamentSpecFallbackTestCmd[1:]...)
				specMat := parseGoTestMatrix(specOut, true, specErr)
				mat = mergeEarlyExitSpecFallback(mat, specMat, timedOut)
			}
		} else if len(contractTests) == 1 {
			failedCompile[contractTests[0].Filename] = mat.output
		} else {
			// Graceful compile isolation: test each contract file individually
			// so a syntax/helper error in one lens never blanks out the oracle.
			var compilingMats []testMatrix
			for _, cf := range contractTests {
				subMat, _ := runSubset([]contractTestFile{cf})
				if subMat.testCompiles {
					compiledFiles[cf.Filename] = true
					compilingMats = append(compilingMats, subMat)
				} else {
					failedCompile[cf.Filename] = subMat.output
				}
			}
			switch len(compilingMats) {
			case 1:
				mat = compilingMats[0]
			case 0:
				// Neither test file compiled; keep combined output.
			default:
				collided = true
				mat = unionTestMatrices(compilingMats)
			}
		}
	}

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
	return tournamentEvalResult{
		prodPatch:     prodPatch,
		cleanedTests:  cleanedTests,
		compiledFiles: compiledFiles,
		failedCompile: failedCompile,
		collided:      collided,
		matrix:        mat,
	}, true
}

func (o *Orchestrator) runTournamentSynthRound(
	ctx context.Context,
	b board.Store,
	g *gate.Gate,
	budget *BudgetTracker,
	boardURL, liveBoardURL, token string,
	round int,
	workerTimeout time.Duration,
	origSHA string,
	origTestFiles map[string]struct{},
	origAPI gate.OrigAPISnapshot,
	best tournamentCandidate,
	allCandidates []tournamentCandidate,
	installedContractTests []contractTestFile,
	merged *atomic.Int64,
	rejected *atomic.Int64,
) (tournamentCandidate, bool) {
	workerID := fmt.Sprintf("synth-r%d", round)
	synthAgent := o.agentForRole("integrator")
	synthModel := o.modelForIntegrator(o.primaryModel())
	synthTL := o.thinkingLevelForRole("integrator")
	if round == 2 && !hasDeadlockOrTimeout(best.matrix) &&
		((o.hasEscalation() && workerTimeout > 0 && workerTimeout <= 130*time.Second) ||
			(len(best.matrix.failedTests) <= 2 && best.matrix.compiles && !isHungZeroTestRun(best.matrix))) {
		if wtl := o.workerThinkingLevel(); wtl != "" {
			synthTL = wtl
		}
	}
	return o.runTournamentRepairPass(
		ctx, b, g, budget, boardURL, liveBoardURL, token,
		tournamentRepairSpec{
			workerID:      workerID,
			agent:         synthAgent,
			model:         synthModel,
			thinkingLevel: synthTL,
			maxTurns:      o.maxTurnsForRole("integrator"),
			workerTimeout: workerTimeout,
			round:         round,
			escalate:      false,
		},
		origSHA, origTestFiles, origAPI, best, allCandidates, installedContractTests, merged, rejected,
	)
}

func (o *Orchestrator) runTournamentEscalation(
	ctx context.Context,
	b board.Store,
	g *gate.Gate,
	budget *BudgetTracker,
	boardURL, liveBoardURL, token string,
	origSHA string,
	origTestFiles map[string]struct{},
	origAPI gate.OrigAPISnapshot,
	best tournamentCandidate,
	allCandidates []tournamentCandidate,
	installedContractTests []contractTestFile,
	merged *atomic.Int64,
	rejected *atomic.Int64,
) (tournamentCandidate, bool) {
	escAgent, escModel := o.escalationTarget(o.modelForIntegrator(o.primaryModel()))
	postBoardFinding(ctx, b, fmt.Sprintf("escalating to synth-escalate (agent=%s model=%s) from %s (%d/%d, compiles=%v, race=%v)",
		escAgent, escModel, best.worker, best.matrix.passCount, best.matrix.totalCount, best.matrix.compiles, best.matrix.hasDataRace))
	return o.runTournamentRepairPass(
		ctx, b, g, budget, boardURL, liveBoardURL, token,
		tournamentRepairSpec{
			workerID:      "synth-escalate",
			agent:         escAgent,
			model:         escModel,
			thinkingLevel: strings.TrimSpace(o.cfg.ThinkingLevel),
			maxTurns:      o.maxTurnsForEscalation(),
			round:         0,
			escalate:      true,
		},
		origSHA, origTestFiles, origAPI, best, allCandidates, installedContractTests, merged, rejected,
	)
}

type tournamentRepairSpec struct {
	workerID      string
	agent         string
	model         string
	thinkingLevel string
	maxTurns      int
	workerTimeout time.Duration
	round         int
	escalate      bool
}

func (o *Orchestrator) runTournamentRepairPass(
	ctx context.Context,
	b board.Store,
	g *gate.Gate,
	budget *BudgetTracker,
	boardURL, liveBoardURL, token string,
	spec tournamentRepairSpec,
	origSHA string,
	origTestFiles map[string]struct{},
	origAPI gate.OrigAPISnapshot,
	best tournamentCandidate,
	allCandidates []tournamentCandidate,
	installedContractTests []contractTestFile,
	merged *atomic.Int64,
	rejected *atomic.Int64,
) (tournamentCandidate, bool) {
	workerID := spec.workerID
	baseSHA := g.BaseSHA()
	installedFiles := contractTestFilenames(installedContractTests)
	contractInstalled := len(installedFiles) > 0

	wt, err := createWorktree(ctx, o.cfg.RepoDir, baseSHA)
	if err != nil {
		return best, false
	}
	var basePatch string
	if baseSHA != origSHA {
		if p, perr := gitDiffBetween(ctx, o.cfg.RepoDir, origSHA, baseSHA); perr == nil {
			basePatch = p
		}
	}

	hints := collectCrossPollinationHints(best, allCandidates)
	culpritFiles := localizeFailingFiles(wt, best.matrix.output)
	starterSection := FormatLocalizedFiles(wt, culpritFiles, defaultLocalizedInlineBytes)
	var prompt string
	if spec.escalate {
		prompt = buildTournamentEscalationPrompt(o.cfg.Prompt, best, hints, culpritFiles, starterSection, installedFiles)
	} else {
		prompt = buildTournamentSynthPrompt(o.cfg.Prompt, spec.round, best, hints, culpritFiles, starterSection, installedFiles)
	}

	workerCtx := ctx
	cancelWorker := func() {}
	if spec.workerTimeout > 0 {
		workerCtx, cancelWorker = withPhaseTimeout(ctx, spec.workerTimeout)
	}
	wres, werr := o.cfg.Backend.RunWorker(workerCtx, WorkerTask{
		WorkerID:       workerID,
		Role:           "integrator",
		Agent:          spec.agent,
		Prompt:         prompt,
		WorkDir:        wt,
		BaseSHA:        baseSHA,
		BasePatch:      basePatch,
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
	cancelWorker()
	budget.AddWorkerResult(workerID, o.costModelHint(spec.model, spec.agent), wres)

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
		return best, false
	}
	if salvaged {
		postBoardFinding(ctx, b, fmt.Sprintf("salvaged partial diff from %s (%d bytes) after: %s", workerID, len(patch), truncateError(werr.Error(), 160)))
	}
	if contractInstalled {
		if deletedFile, ok := patchDeletesAnyFile(patch, installedFiles); ok {
			rejected.Add(1)
			postBoardFinding(ctx, b, fmt.Sprintf("%s rejected: attempted to delete %s; keeping %s", workerID, deletedFile, best.worker))
			return best, false
		}
	}
	var strippedOracles []string
	patch, strippedOracles = gate.StripContractTestDiffs(patch)
	if len(strippedOracles) > 0 {
		postBoardFinding(context.WithoutCancel(ctx), b, fmt.Sprintf("[oracle-guard] stripped tampered test edit(s) from %s: %s", workerID, strings.Join(strippedOracles, ", ")))
	}
	if strings.TrimSpace(patch) == "" {
		rejected.Add(1)
		postBoardFinding(ctx, b, fmt.Sprintf("%s produced no production changes after stripping oracle test edits; keeping %s (%d/%d)", workerID, best.worker, best.matrix.passCount, best.matrix.totalCount))
		return best, false
	}

	// Evaluate synth patch in an isolated temp worktree BEFORE committing to g
	// so strict monotonic regression protection never mutates baseSHA on failure.
	evalWT, err := createWorktree(ctx, o.cfg.RepoDir, baseSHA)
	if err != nil {
		return best, false
	}
	defer removeWorktree(o.cfg.RepoDir, evalWT)

	if out, aerr := applyPatchInDir(ctx, evalWT, patch); aerr != nil {
		rejected.Add(1)
		postBoardFinding(ctx, b, fmt.Sprintf("%s patch apply failed (%s); keeping %s", workerID, truncateError(out, 200), best.worker))
		return best, false
	}

	if contractInstalled {
		_, _ = gate.StripNewTestFilesFromDir(evalWT, origTestFiles, installedFiles...)
		if err := materializeCanonicalContractTests(evalWT, installedContractTests); err != nil {
			rejected.Add(1)
			postBoardFinding(ctx, b, fmt.Sprintf("%s failed to restore canonical contract tests (%v); keeping %s", workerID, err, best.worker))
			return best, false
		}
		if badFile, ok := invalidContractTestFile(evalWT, installedFiles); ok {
			rejected.Add(1)
			postBoardFinding(ctx, b, fmt.Sprintf("%s rejected: removed all tests from %s; keeping %s", workerID, badFile, best.worker))
			return best, false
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
		return best, false
	}

	synthAPIViolations := gate.CheckExportedAPIWithPrompt(origAPI, evalWT, o.cfg.Prompt)
	if len(synthAPIViolations) > 0 {
		rejected.Add(1)
		postBoardFinding(ctx, b, fmt.Sprintf("%s violated exported API contract (%s); rejected to preserve %s", workerID, truncateError(gate.FormatAPIViolations(synthAPIViolations), 240), best.worker))
		return best, false
	}

	var synthMatrix testMatrix
	if hasGo {
		vetOut, vetErr := o.runEvalCmd(ctx, evalWT, env, tournamentVetCmdTimeout, "go", "vet", "./...")
		testStart := time.Now()
		testOut, testErr := o.runEvalCmd(ctx, evalWT, env, tournamentEvalCmdTimeout, contractTestCmd[0], contractTestCmd[1:]...)
		if testErr != nil {
			if cleaned, cerr := gate.CleanUnusedImports(evalWT, testOut); cerr == nil && cleaned {
				testStart = time.Now()
				testOut, testErr = o.runEvalCmd(ctx, evalWT, env, tournamentEvalCmdTimeout, contractTestCmd[0], contractTestCmd[1:]...)
			}
		}
		testDur := time.Since(testStart)
		synthMatrix = parseGoTestMatrix(testOut, true, testErr)
		if !synthMatrix.testCmdOK {
			synthMatrix.output = fastagent.DistillGoroutineDump(synthMatrix.output)
		}
		synthMatrix.vetOK = vetErr == nil
		if !synthMatrix.vetOK {
			synthMatrix.vetIssues = countVetIssues(vetOut)
			synthMatrix.vetOutput = strings.TrimSpace(vetOut)
		}
		// Enforce adaptive -race -count=3 stress verification on 100%-passing
		// synth-escalate patches before adopting.
		if spec.escalate && isTournamentAllPass(synthMatrix) {
			if stressCmd, stressCount := chooseAdaptiveAuditRaceCmd(ctx, testDur); len(stressCmd) > 0 {
				stressOut, stressErr := o.runEvalCmd(ctx, evalWT, env, tournamentEvalCmdTimeout, stressCmd[0], stressCmd[1:]...)
				if stressErr != nil || hasRaceOutput(stressOut) {
					rejected.Add(1)
					postBoardFinding(ctx, b, fmt.Sprintf("%s failed `go test -race -count=%d -timeout 45s ./...` stress gate; keeping %s", workerID, stressCount, best.worker))
					return best, false
				}
			}
		}
	} else {
		synthMatrix = testMatrix{compiles: true, testCompiles: true, testCmdOK: true, vetOK: true, passedTests: make(map[string]bool)}
	}

	improved := false
	if spec.escalate {
		improved = isEscalationImproved(best.matrix, synthMatrix)
	} else {
		improved = isTournamentImproved(best.matrix, synthMatrix)
	}
	if !improved {
		rejected.Add(1)
		postBoardFinding(ctx, b, fmt.Sprintf("%s did not improve (%d/%d vs %s %d/%d); keeping %s", workerID, synthMatrix.passCount, synthMatrix.totalCount, best.worker, best.matrix.passCount, best.matrix.totalCount, best.worker))
		return best, false
	}

	cleanPatch, cerr := gate.CaptureDiff(ctx, evalWT)
	if cerr != nil || strings.TrimSpace(cleanPatch) == "" {
		return best, false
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
		return best, false
	}

	merged.Add(1)
	postBoardFinding(ctx, b, fmt.Sprintf("%s improved tournament winner: %d/%d -> %d/%d", workerID, best.matrix.passCount, best.matrix.totalCount, synthMatrix.passCount, synthMatrix.totalCount))

	fullProdPatch, _ := gitDiffExcludingFiles(ctx, o.cfg.RepoDir, origSHA, g.BaseSHA(), installedFiles)
	return tournamentCandidate{
		worker:  workerID,
		order:   best.order,
		tier:    best.tier,
		patch:   fullProdPatch,
		summary: wres.Summary,
		matrix:  synthMatrix,
	}, true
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

func publishLiveOracle(ctx context.Context, b board.Store, workerID, filename, content string, totalTests, assertingTests int) bool {
	if b == nil || !parsesGoTestSource(filename, content) {
		return false
	}
	sum := sha256.Sum256([]byte(content))
	shaHex := hex.EncodeToString(sum[:])
	postCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), liveBoardMirrorTimeout)
	defer cancel()
	_, err := b.Post(postCtx, board.Entry{
		Kind: board.KindArtifact,
		From: workerID,
		To:   "@all",
		Body: content,
		Metadata: map[string]string{
			liveOracleFileMetaKey:           filename,
			liveOracleSHA256MetaKey:         shaHex,
			liveOracleTotalTestsMetaKey:     strconv.Itoa(totalTests),
			liveOracleAssertingTestsMetaKey: strconv.Itoa(assertingTests),
		},
	})
	if err != nil {
		return false
	}
	postBoardFinding(postCtx, b, fmt.Sprintf("live oracle published %s (%s): asserting=%d/%d", filename, workerID, assertingTests, totalTests))
	if totalTests > 0 && assertingTests == 0 {
		postBoardFinding(postCtx, b, fmt.Sprintf("WARNING: oracle %s (%s) has asserting=0/%d (vacuous tests with zero assertions)", filename, workerID, totalTests))
	}
	return true
}

func isEvalAllPassAcrossOracles(ev tournamentEvalResult, contractTests []contractTestFile) bool {
	if !isTournamentAllPass(ev.matrix) || ev.collided || len(ev.failedCompile) > 0 {
		return false
	}
	for _, cf := range contractTests {
		if !ev.compiledFiles[cf.Filename] {
			return false
		}
	}
	return true
}

func isGoTestTimedOut(out string, err error) bool {
	if strings.Contains(out, "test timed out") {
		return true
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || strings.Contains(strings.ToLower(err.Error()), "deadline exceeded") {
			return true
		}
	}
	return false
}

func hasDeadlockOrTimeout(m testMatrix) bool {
	if isGoTestTimedOut(m.output, nil) {
		return true
	}
	if strings.Contains(m.output, "DISTILLED DEADLOCK SUMMARY") ||
		strings.Contains(m.output, "all goroutines are asleep - deadlock") {
		return true
	}
	return slices.Contains(m.failedTests, "timeout:dual_oracle")
}

func expectedContractSpecTestCounts(files []contractTestFile) (total, specPrefixed int) {
	for _, cf := range files {
		if cf.Filename != contractSpecTestFilename {
			continue
		}
		total = cf.TotalTests
		if total <= 0 {
			total = countGoTestFuncs(cf.Filename, cf.Content)
		}
		specPrefixed = countGoTestFuncsWithPrefix(cf.Filename, cf.Content, "TestSpec")
		return total, specPrefixed
	}
	return 0, 0
}

func countObservedTestsWithPrefix(m testMatrix, prefix string) int {
	seen := make(map[string]bool)
	for name := range m.passedTests {
		if strings.HasPrefix(name, prefix) {
			seen[name] = true
		}
	}
	for _, name := range m.failedTests {
		if strings.HasPrefix(name, prefix) {
			seen[name] = true
		}
	}
	return len(seen)
}

func hasContractFile(files []contractTestFile, filename string) bool {
	for _, cf := range files {
		if cf.Filename == filename {
			return true
		}
	}
	return false
}

func mergeEarlyExitSpecFallback(orig, specMat testMatrix, timedOut bool) testMatrix {
	if !specMat.testCompiles || specMat.totalCount == 0 {
		return orig
	}
	out := testMatrix{
		compiles:      orig.compiles,
		compileErrors: orig.compileErrors,
		testCompiles:  orig.testCompiles,
		testCmdOK:     false, // Combined dual-oracle run terminated early; never claim all-pass.
		hasDataRace:   orig.hasDataRace || specMat.hasDataRace,
		apiViolations: orig.apiViolations,
		vetOK:         orig.vetOK,
		vetIssues:     orig.vetIssues,
		vetOutput:     orig.vetOutput,
		diffIssues:    orig.diffIssues,
		passedTests:   make(map[string]bool, len(orig.passedTests)+len(specMat.passedTests)),
		errMsg:        orig.errMsg,
	}
	failedSet := make(map[string]bool, len(orig.failedTests)+len(specMat.failedTests))
	for _, f := range orig.failedTests {
		if !failedSet[f] {
			failedSet[f] = true
			out.failedTests = append(out.failedTests, f)
		}
	}
	for _, f := range specMat.failedTests {
		if !failedSet[f] {
			failedSet[f] = true
			out.failedTests = append(out.failedTests, f)
		}
	}
	for p := range orig.passedTests {
		if !failedSet[p] {
			out.passedTests[p] = true
		}
	}
	for p := range specMat.passedTests {
		if !failedSet[p] {
			out.passedTests[p] = true
		}
	}
	if len(out.failedTests) == 0 {
		if timedOut {
			out.failedTests = append(out.failedTests, "timeout:dual_oracle")
		} else {
			out.failedTests = append(out.failedTests, "panic:dual_oracle")
		}
	}
	out.passCount = len(out.passedTests)
	out.totalCount = out.passCount + len(out.failedTests)

	origOut := strings.TrimSpace(orig.output)
	if specMat.testCmdOK {
		reason := "early exit/panic"
		if timedOut {
			reason = "timeout"
		}
		summary := fmt.Sprintf("[spec fallback: passed %d/%d TestSpec tests after dual-oracle %s]", specMat.passCount, specMat.totalCount, reason)
		if origOut != "" {
			out.output = origOut + "\n" + summary
		} else {
			out.output = summary
		}
	} else {
		specOut := strings.TrimSpace(specMat.output)
		switch {
		case origOut != "" && specOut != "":
			out.output = origOut + "\n--- TestSpec fallback ---\n" + specOut
		case origOut != "":
			out.output = origOut
		default:
			out.output = specOut
		}
	}
	return out
}

func isEarlyPassWinner(ev tournamentEvalResult, contractTests []contractTestFile, expectedOracles int) bool {
	if expectedOracles <= 0 || len(contractTests) < expectedOracles {
		return false
	}
	if ev.collided || len(ev.failedCompile) > 0 || !isTournamentAllPass(ev.matrix) {
		return false
	}
	if ev.matrix.passCount < minEarlyPassOracleTests {
		return false
	}
	totalAsserting := 0
	hasChaosOracle := false
	assertingChaos := 0
	for _, cf := range contractTests {
		if !ev.compiledFiles[cf.Filename] {
			return false
		}
		total, asserting := CountAssertingGoTestFuncs(cf.Filename, cf.Content)
		if total == 0 || asserting == 0 {
			return false
		}
		totalAsserting += asserting
		if cf.Filename == contractChaosTestFilename {
			hasChaosOracle = true
			assertingChaos += asserting
		}
	}
	if totalAsserting < minEarlyPassOracleTests {
		return false
	}
	if hasChaosOracle && assertingChaos < minEarlyPassChaosAssertingTests {
		return false
	}
	return true
}

func buildTournamentBuilderPrompt(rootPrompt, starterSection string, spec tournamentBuilderSpec, withLiveBoard, withLiveOracle bool) string {
	var sb strings.Builder
	sb.WriteString(rootPrompt)
	fmt.Fprintf(&sb, "\n\n%s\n", InPlaceEditRule)
	fmt.Fprintf(&sb, "\nTournament builder role (%s — %s): implement the ENTIRE cohesive Go package yourself in this isolated workspace.\nFocus: %s\n", spec.id, spec.name, spec.focus)
	fmt.Fprintf(&sb, "\nIncremental implementation rule: %s\n", tournamentIncrementalWriteRule)
	sb.WriteString("Exported API rule: NEVER remove or alter the signature of any starter exported function, method, struct field, interface, type, const, or var (use unexported helpers if extra parameters are needed).\n")
	if withLiveBoard {
		fmt.Fprintf(&sb, "\n%s\n", liveBoardWorkerPromptHint)
		if withLiveOracle {
			fmt.Fprintf(&sb, "%s\n", liveOracleBuilderPromptHint)
		}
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
	sb.WriteString("- MANDATORY REAL ASSERTIONS: Every `Test*` function MUST contain real assertions (`t.Error`, `t.Errorf`, `t.Fatal`, `t.Fatalf`). NEVER weaken or skip assertions with stub-dodging guards (`_ = ...`, `if val != \"\" && ...`, or `if err == nil { ... }`).\n")
	sb.WriteString("- COVERAGE DEPTH: Test zero-valued/default struct fields, invalid/negative protocol or API inputs, and non-trivial scale (enough operations to exercise flush, compaction, indexing, eviction, or concurrency paths).\n")
	sb.WriteString("- COMPILE-CHECK ONLY (CRITICAL): Builders are implementing the package in parallel right now; verify /workspace/swarm_contract_test.go ONLY with `go test -c -o /dev/null ./...` — NEVER run `go test ./...` against starter stubs. Once `go test -c -o /dev/null ./...` compiles cleanly, call done immediately.\n")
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
	culpritFiles []string,
	starterSection string,
	installedFiles []string,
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
	if len(culpritFiles) > 0 {
		if len(best.matrix.failedTests) == 0 {
			sb.WriteString("\n")
		}
		fmt.Fprintf(&sb, "Culprit files referenced in failing tests/traces: [%s]\n", strings.Join(culpritFiles, ", "))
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
			filteredPatch := FilterUnifiedDiffByFiles(h.patch, culpritFiles, maxCrossPollinationDiffBytes)
			diffScope := "truncated to 10 KB"
			if len(culpritFiles) > 0 && filteredPatch != truncateError(h.patch, maxCrossPollinationDiffBytes) {
				diffScope = "filtered to culprit files, max 10 KB"
			}
			if len(h.solvedTests) == 1 {
				tname := h.solvedTests[0]
				fmt.Fprintf(&sb, "\nBuilder %s PASSED %s! Here is %s's diff (%s) — inspect how it solved %s and graft the fix cleanly.\n",
					h.worker, tname, h.worker, diffScope, tname)
			} else {
				for _, tname := range h.solvedTests {
					fmt.Fprintf(&sb, "\nBuilder %s PASSED %s!", h.worker, tname)
				}
				fmt.Fprintf(&sb, "\nHere is %s's diff (%s) — inspect how it solved %s and graft the fix cleanly.\n",
					h.worker, diffScope, strings.Join(h.solvedTests, ", "))
			}
			sb.WriteString("```diff\n")
			sb.WriteString(filteredPatch)
			sb.WriteString("\n```\n")
		}
	}

	sb.WriteString("\nInstructions:\n")
	sb.WriteString("- Use surgical `patch_file` edits on the culprit functions/lines instead of rewriting whole `.go` files with `write_files`.\n")
	sb.WriteString("- Run `go test` (e.g. targeted `-run <FailingTest>` or `go test -race -v -timeout 20s ./...`) after each focused fix instead of chaining blind multi-turn edits.\n")
	sb.WriteString("- Fix all failing tests, compile errors, and race conditions directly in the implementation files.\n")
	if len(installedFiles) > 0 {
		filesLabel := strings.Join(installedFiles, ", ")
		fmt.Fprintf(&sb, "- %s (active read-only oracle files: %s).\n", immutableOraclePromptRule, filesLabel)
	} else {
		fmt.Fprintf(&sb, "- %s\n", immutableOraclePromptRule)
	}
	sb.WriteString("- Run `go test -race -v -timeout 20s ./...` at the repo root until all tests pass, then call done.\n")
	if starterSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", starterSection)
	}
	return sb.String()
}

func buildTournamentEscalationPrompt(
	rootPrompt string,
	best tournamentCandidate,
	hints []crossPollinationHint,
	culpritFiles []string,
	starterSection string,
	installedFiles []string,
) string {
	var sb strings.Builder
	sb.WriteString(rootPrompt)
	fmt.Fprintf(&sb, "\n\n%s\n", InPlaceEditRule)

	fmt.Fprintf(&sb, "\nFAILURE-AWARE ESCALATION REPAIR (synth-escalate): prior fast-tier builders and synthesis did not reach 100%% pass. The workspace currently holds best candidate %s (compiles=%v, passed %d/%d tests, race=%v).\n",
		best.worker, best.matrix.compiles, best.matrix.passCount, best.matrix.totalCount, best.matrix.hasDataRace)
	sb.WriteString("You have ONE focused escalation pass to diagnose and fix the root causes cleanly without breaking any passing tests or exported API signatures.\n")

	if len(installedFiles) > 0 {
		fmt.Fprintf(&sb, "\nActive contract test oracle files: %s\n", strings.Join(installedFiles, ", "))
	}
	if len(best.matrix.apiViolations) > 0 {
		sb.WriteString("\nExported API contract violations (MUST fix first — restore exact starter signatures):\n")
		for _, v := range best.matrix.apiViolations {
			sb.WriteString("- " + v + "\n")
		}
	}
	if len(best.matrix.failedTests) > 0 {
		fmt.Fprintf(&sb, "\nExact failing tests to fix: %s\n", strings.Join(best.matrix.failedTests, ", "))
	}
	if len(culpritFiles) > 0 {
		if len(best.matrix.failedTests) == 0 {
			sb.WriteString("\n")
		}
		fmt.Fprintf(&sb, "Culprit files referenced in failing tests/traces: [%s]\n", strings.Join(culpritFiles, ", "))
	}
	if best.matrix.hasDataRace {
		sb.WriteString("Data race detected under `go test -race` — inspect all shared state locks and atomic accesses.\n")
	}
	if out := fastagent.DistillGoroutineDump(strings.TrimSpace(best.matrix.output)); out != "" {
		fmt.Fprintf(&sb, "\nDistilled test / deadlock / race / compiler output:\n```\n%s\n```\n", truncateHeadTailError(out, maxRepairOutputBytes))
	}

	if len(hints) > 0 {
		sb.WriteString("\nPassing sibling diff snippets (other builders that passed tests currently failing here):\n")
		for _, h := range hints {
			filteredPatch := FilterUnifiedDiffByFiles(h.patch, culpritFiles, maxCrossPollinationDiffBytes)
			diffScope := "truncated to 10 KB"
			if len(culpritFiles) > 0 && filteredPatch != truncateError(h.patch, maxCrossPollinationDiffBytes) {
				diffScope = "filtered to culprit files, max 10 KB"
			}
			fmt.Fprintf(&sb, "\nSibling %s PASSED %s — inspect its diff (%s) and graft only the verified fix:\n",
				h.worker, strings.Join(h.solvedTests, ", "), diffScope)
			sb.WriteString("```diff\n")
			sb.WriteString(filteredPatch)
			sb.WriteString("\n```\n")
		}
	}

	sb.WriteString("\nEscalation rules:\n")
	sb.WriteString("- Diagnose the exact root cause of every failing test, deadlock, race, or compile error before editing.\n")
	sb.WriteString("- Preserve ALL currently passing tests and ALL starter exported function/type/method/field signatures (strict monotonic adoption: regressions or API drift are automatically rolled back).\n")
	if len(installedFiles) > 0 {
		filesLabel := strings.Join(installedFiles, ", ")
		fmt.Fprintf(&sb, "- %s (active read-only oracle files: %s).\n", immutableOraclePromptRule, filesLabel)
	} else {
		fmt.Fprintf(&sb, "- %s\n", immutableOraclePromptRule)
	}
	sb.WriteString("- Run `go test -race -v -timeout 20s ./...` at the repo root until 100% of tests pass with zero races, then call done immediately.\n")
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
