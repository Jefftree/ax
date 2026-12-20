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

// Package orchestrator coordinates parallel swarm workers across collaborative
// (file-scoped decomposition + serialized merge gate) and speculative
// (diverse parallel hypotheses + leaderboard selection) strategies.
package orchestrator

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/fastagent"
	"github.com/google/ax/internal/swarm/gate"
	"github.com/google/ax/internal/swarm/mcp"
)

// Strategy determines how the orchestrator decomposes and integrates work.
type Strategy string

const (
	StrategyAuto        Strategy = "auto"
	StrategySmart       Strategy = "smart"
	StrategyCollab      Strategy = "collab"
	StrategySpeculative Strategy = "speculative"
	StrategyTournament  Strategy = "tournament"
	StrategySingle      Strategy = "single"
	StrategyCoordinator Strategy = "coordinator"

	DefaultWorkerMaxTurns            = 25
	DefaultTournamentBuilderMaxTurns = 32
	DefaultCoordinatorMaxTurns       = 3
	DefaultIntegratorMaxTurns        = 30
	DefaultEscalationMaxTurns        = 20
	DefaultSingleMaxTurns            = 30
	DefaultStragglerGrace            = 30 * time.Second
	minEscalationRemaining           = 75 * time.Second
)

// InPlaceEditRule instructs workers to modify existing root files rather than
// creating nested Go modules or duplicate packages.
const InPlaceEditRule = "Edit ONLY files in the repository root (/workspace). NEVER create a nested go.mod or duplicate subdirectory package. Run go test ./... at the repo root before finishing."

const parallelWaveEditRule = "Edit ONLY files in the repository root (/workspace). NEVER create a nested go.mod or duplicate subdirectory package. Sibling files are being implemented in parallel; do NOT edit files outside your assigned scope or run full-repo tests before the wave merges."

const parallelPackageEditRule = "Edit ONLY the files in your assigned Go package(s) under /workspace. NEVER create a nested go.mod or modify shared contract packages or files outside your assigned scope. Run package-local go test on your assigned package before finishing; sibling packages are being implemented in parallel."

const optimizationBenchmarkHint = "Write and run a quick benchmark matching the exact scale/GOMAXPROCS target in PROMPT.md inside run_cmd to measure your real wall-clock latency before calling done."

const liveBoardWorkerPromptHint = "Live swarm board is active: call swarm_share_finding whenever you define or rename an unexported helper/struct field that sibling files reference, or discover a tricky bug or invariant, so siblings receive it automatically in [LIVE SWARM BOARD UPDATES]."

var (
	goTestRaceFlagRe = regexp.MustCompile("(?i)`?go\\s+test[^`\\n]*-race[^`\\n]*`?")
	fixVerbRe        = regexp.MustCompile(`(?i)\b(fix|debug|resolve|eliminate|diagnose|repair)\b`)
	fixTargetRe      = regexp.MustCompile(`(?i)\b(bugs?|races?|data\s+race|deadlocks?|leaks?|goroutine\s+leak|stale|concurrency\s+bugs?)\b`)
	optimizeRe       = regexp.MustCompile(`(?i)\b(optimi[sz]e|optimi[sz]ation|speedup|speed\s+up|faster\s+than|performance\s+target|improve\s+benchmark|beat\s+(the\s+)?benchmark|benchmark\s+target|reduce\s+latency|reduce\s+allocations?|maximum\s+throughput|throughput)\b`)
	optPromptRe      = regexp.MustCompile(`(?i)(\b(optimi[sz]e|optimi[sz]ation|speedup|speed\s+up|throughput|benchmark|faster\s+than|performance\s+target|reduce\s+latency|reduce\s+allocations?)\b|ns/op|<\s*=?\s*\d+(?:\.\d+)?\s*ms\b)`)
)

// SelectStrategy resolves StrategyAuto from prompt intent.
func SelectStrategy(prompt string, requested Strategy) Strategy {
	return SelectStrategyForRepo(prompt, "", requested)
}

// SelectStrategyForRepo resolves StrategyAuto from prompt intent and starter
// .go files in repoDir (excluding verify/). It selects StrategySpeculative only
// when the prompt explicitly asks to fix existing bugs/races/deadlocks/leaks or
// optimize existing code, and (for Go repos) non-stub starter .go files exist.
func SelectStrategyForRepo(prompt, repoDir string, requested Strategy) Strategy {
	return SelectStrategyWithThreshold(prompt, repoDir, requested, 0)
}

// SelectStrategyWithThreshold extends SelectStrategyForRepo with an optional
// complexity gate: when requested is StrategyAuto, autoSingleThreshold > 0, and
// repoDir has 1..6 non-test starter .go files totaling at most
// autoSingleThreshold bytes, it routes directly to StrategySingle.
func SelectStrategyWithThreshold(prompt, repoDir string, requested Strategy, autoSingleThreshold int) Strategy {
	if requested == StrategySingle || requested == StrategyCollab || requested == StrategySpeculative || requested == StrategyTournament {
		return requested
	}
	if autoSingleThreshold > 0 && repoDir != "" {
		goFiles, totalBytes := StarterCodeStats(repoDir)
		if goFiles > 0 && goFiles <= 6 && totalBytes <= autoSingleThreshold {
			return StrategySingle
		}
	}
	if !promptWantsSpeculative(prompt) {
		return StrategyCollab
	}
	if repoDir != "" && !hasNonStubGoFiles(repoDir) {
		return StrategyCollab
	}
	return StrategySpeculative
}

// StarterCodeStats returns the count and combined byte size of non-hidden,
// non-test starter .go files under repoDir (excluding verify/ and vendor/).
func StarterCodeStats(repoDir string) (goFiles, totalBytes int) {
	_ = filepath.WalkDir(repoDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", ".ax", ".uniharness", "verify", "vendor":
				return filepath.SkipDir
			}
			if p != repoDir && strings.HasPrefix(d.Name(), ".") {
				return filepath.SkipDir
			}
			return nil
		}
		name := d.Name()
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		goFiles++
		totalBytes += int(info.Size())
		return nil
	})
	return goFiles, totalBytes
}

func promptWantsSpeculative(prompt string) bool {
	cleaned := goTestRaceFlagRe.ReplaceAllString(prompt, " ")
	if optimizeRe.MatchString(cleaned) {
		return true
	}
	return fixVerbRe.MatchString(cleaned) && fixTargetRe.MatchString(cleaned)
}

func isOptimizationPrompt(prompt string) bool {
	cleaned := goTestRaceFlagRe.ReplaceAllString(prompt, " ")
	return optPromptRe.MatchString(cleaned)
}

func isTrivialStubFunc(fn *ast.FuncDecl) bool {
	if fn.Body == nil {
		return false
	}
	if len(fn.Body.List) == 0 {
		return true
	}
	if len(fn.Body.List) == 1 {
		if _, ok := fn.Body.List[0].(*ast.ReturnStmt); ok {
			return true
		}
	}
	return false
}

func hasNonStubGoFiles(repoDir string) bool {
	var (
		hasGoMod       bool
		goFiles        int
		realFuncs      int
		filesWithFuncs int
		stubOnlyFiles  int
		fset           = token.NewFileSet()
	)
	hasStub := false
	_ = filepath.WalkDir(repoDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", ".ax", ".uniharness", "verify", "vendor":
				return filepath.SkipDir
			}
			return nil
		}
		if d.Name() == "go.mod" {
			hasGoMod = true
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}
		goFiles++
		src, rerr := os.ReadFile(p)
		if rerr != nil {
			return nil
		}
		lower := strings.ToLower(string(src))
		if strings.Contains(lower, "not implemented") || strings.Contains(lower, "errnotimplemented") {
			hasStub = true
			return filepath.SkipAll
		}
		file, perr := parser.ParseFile(fset, p, src, parser.ParseComments)
		if perr != nil {
			return nil
		}
		for _, cg := range file.Comments {
			if strings.Contains(strings.ToUpper(cg.Text()), "TODO") {
				hasStub = true
				return filepath.SkipAll
			}
		}
		fileFuncs := 0
		fileReal := 0
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			fileFuncs++
			if !isTrivialStubFunc(fn) {
				fileReal++
				realFuncs++
			}
		}
		if fileFuncs > 0 {
			filesWithFuncs++
			if fileReal == 0 {
				stubOnlyFiles++
			}
		}
		return nil
	})
	if hasStub {
		return false
	}
	if goFiles == 0 {
		return !hasGoMod
	}
	if realFuncs == 0 {
		return false
	}
	// Greenfield packages often include a helper-only types.go (e.g. CompareValues)
	// alongside pure-stub implementation files; treat the repo as stubs whenever
	// at least half of its function-bearing Go files contain only trivial stubs.
	return stubOnlyFiles*2 < filesWithFuncs
}

// WorkerTask describes a single worker execution unit.
type WorkerTask struct {
	WorkerID       string
	Role           string // "coordinator", "agent-coordinator", "auditor", "worker", "test-writer", "integrator", "speculative", or "single"
	Agent          string // optional per-role harness override: "fast", "agy", "claude", or "codex"
	AllowTextOnly  bool
	Prompt         string
	WorkDir        string
	BaseSHA        string
	BasePatch      string
	OwnedPaths     []string
	Attempt        int
	Feedback       string
	BoardURL       string
	LiveBoardURL   string
	Token          string
	CoordURL       string            // optional coordinator REST base URL (only set for coordinator sandbox)
	CoordMCPURL    string            // optional coordinator MCP HTTP URL (only set for coordinator sandbox)
	CoordToken     string            // optional scoped coordinator bearer token (only set for coordinator sandbox)
	ExtraEnv       map[string]string // optional per-task env overrides (e.g. GOMEMLIMIT, GOMAXPROCS)
	DisableFork    bool              // create a dedicated non-forked session (used for coordinator sandboxes)
	Model          string
	FallbackModels []string
	Temperature    *float64
	ThinkingBudget *int
	ThinkingLevel  string
	MaxTurns       int
}

// WorkerResult summarizes the outcome of a single RunWorker invocation.
type WorkerResult struct {
	Summary       string `json:"summary,omitempty"`
	Tokens        int64  `json:"tokens,omitempty"`
	PromptTokens  int64  `json:"prompt_tokens,omitempty"`
	OutputTokens  int64  `json:"output_tokens,omitempty"`
	CachedTokens  int64  `json:"cached_tokens,omitempty"`
	ThoughtTokens int64  `json:"thought_tokens,omitempty"`
	Submitted     bool   `json:"submitted,omitempty"`
	Partial       bool   `json:"partial,omitempty"`
	Patch         string `json:"patch,omitempty"`
	Error         string `json:"error,omitempty"`
}

// WorkerBackend executes an isolated worker task.
//
// Integration point with H1: implement WorkerBackend with an adapter wrapping
// AgentServiceClient.CreateSession / ForkSession / SendEvents / StreamEvents,
// passing task.BoardURL and task.Token into the worker sandbox's MCP config.
type WorkerBackend interface {
	RunWorker(ctx context.Context, task WorkerTask) (WorkerResult, error)
}

// SubprocessBackend runs each worker by executing a shell command with task
// metadata provided via AX_SWARM_* environment variables.
type SubprocessBackend struct {
	Command string
}

// RunWorker executes SubprocessBackend.Command in task.WorkDir.
func (b *SubprocessBackend) RunWorker(ctx context.Context, task WorkerTask) (WorkerResult, error) {
	if strings.TrimSpace(b.Command) == "" {
		return WorkerResult{}, fmt.Errorf("subprocess command is required")
	}
	promptFile, err := os.CreateTemp("", "ax-swarm-prompt-*.md")
	if err != nil {
		return WorkerResult{}, err
	}
	promptPath := promptFile.Name()
	_, werr := promptFile.WriteString(task.Prompt)
	_ = promptFile.Close()
	defer os.Remove(promptPath)
	if werr != nil {
		return WorkerResult{}, werr
	}

	cmd := exec.CommandContext(ctx, "bash", "-c", b.Command)
	cmd.Dir = task.WorkDir
	cmd.Env = append(os.Environ(),
		"AX_SWARM_WORKER="+task.WorkerID,
		"AX_SWARM_URL="+task.BoardURL,
		"AX_SWARM_TOKEN="+task.Token,
		"AX_SWARM_WORKDIR="+task.WorkDir,
		"AX_SWARM_PROMPT="+promptPath,
		"AX_SWARM_BASE_SHA="+task.BaseSHA,
		"AX_SWARM_ATTEMPT="+strconv.Itoa(task.Attempt),
		"AX_SWARM_FEEDBACK="+task.Feedback,
		"AX_SWARM_PATHS="+strings.Join(task.OwnedPaths, ","),
	)
	if task.Role != "" {
		cmd.Env = append(cmd.Env, "AX_SWARM_ROLE="+task.Role)
	}
	if task.Agent != "" {
		cmd.Env = append(cmd.Env, "AX_SWARM_AGENT="+task.Agent)
	}
	if task.AllowTextOnly {
		cmd.Env = append(cmd.Env, "AX_SWARM_ALLOW_TEXT_ONLY=1")
	}
	if task.Model != "" {
		cmd.Env = append(cmd.Env, "AX_SWARM_MODEL="+task.Model)
	}
	if fallbacks := cleanNonEmptyStrings(task.FallbackModels, false); len(fallbacks) > 0 {
		cmd.Env = append(cmd.Env, "AX_SWARM_FALLBACK_MODELS="+strings.Join(fallbacks, ","))
	}
	if task.Role == "test-writer" {
		cmd.Env = append(cmd.Env, "AX_SWARM_ALLOW_ORACLE_WRITE=1")
		if task.WorkerID != "w-equiv" {
			cmd.Env = append(cmd.Env, "AX_SWARM_SYSTEM_PROMPT="+fastagent.TestWriterSystemPrompt)
		}
	}
	if task.Temperature != nil {
		cmd.Env = append(cmd.Env, "AX_SWARM_TEMP="+strconv.FormatFloat(*task.Temperature, 'f', -1, 64))
	}
	if task.ThinkingBudget != nil {
		cmd.Env = append(cmd.Env, "AX_SWARM_THINKING_BUDGET="+strconv.Itoa(*task.ThinkingBudget))
	}
	if strings.TrimSpace(task.ThinkingLevel) != "" {
		cmd.Env = append(cmd.Env, "AX_SWARM_THINKING_LEVEL="+strings.TrimSpace(task.ThinkingLevel))
	}
	if task.MaxTurns > 0 {
		cmd.Env = append(cmd.Env, "AX_SWARM_MAX_TURNS="+strconv.Itoa(task.MaxTurns))
	}
	if task.LiveBoardURL != "" {
		cmd.Env = append(cmd.Env,
			"AX_SWARM_BOARD_URL="+task.LiveBoardURL,
			"AX_SWARM_BOARD_TOKEN="+task.Token,
			"AX_SWARM_WORKER_ID="+task.WorkerID,
		)
		if task.Role == "integrator" {
			cmd.Env = append(cmd.Env, "AX_SWARM_DISABLE_LIVE_ORACLE=1")
		}
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	runErr := cmd.Run()

	var res WorkerResult
	if lines := strings.Split(strings.TrimSpace(stdout.String()), "\n"); len(lines) > 0 {
		_ = json.Unmarshal([]byte(lines[len(lines)-1]), &res)
	}
	if runErr != nil {
		if res.Error == "" {
			res.Error = strings.TrimSpace(stderr.String())
		}
		return res, fmt.Errorf("worker %s: %w (%s)", task.WorkerID, runErr, res.Error)
	}
	return res, nil
}

// SubtaskSpec allows callers to override automatic file decomposition in collab mode.
type SubtaskSpec struct {
	WorkerID   string
	Prompt     string
	Contract   string
	OwnedPaths []string
	DependsOn  []string
}

type incompleteSubtask struct {
	Spec   SubtaskSpec
	Reason string
}

// Config configures an Orchestrator run.
type Config struct {
	RepoDir              string
	Prompt               string
	Strategy             Strategy
	Workers              int
	MaxRetries           int
	FastCheck            []string
	VerifyCmd            []string
	VerifyTimeout        time.Duration
	VerifyRunner         gate.VerifyRunner
	MaxTokens            int64
	MaxCostUSD           float64
	MaxWallClock         time.Duration
	WallBudget           time.Duration
	StragglerGrace       time.Duration
	StallTimeout         time.Duration
	StallMaxRepeats      int
	ClaimTTL             time.Duration
	ContractFirst        *bool
	WithTestWriter       *bool
	WithDualTestOracle   *bool
	WithLiveOracleStream *bool
	WithSpecAuditor      *bool
	StopOnFirstPass      *bool
	PreferTournament     bool
	PreferFast           bool
	MultiPkgCollab       *bool
	Rounds               int
	AutoSingleThreshold  int
	MaxTurns             int
	AgentCoordinator     string
	AgentWorker          string
	AgentIntegrator      string
	EscalationAgent      string
	BuilderAgents        []string
	ModelCoordinator     string
	ModelWorker          string
	ModelIntegrator      string
	ModelAuditor         string
	EscalationModel      string
	BuilderModels        []string
	Temperature          *float64
	ThinkingBudget       *int
	ThinkingLevel        string
	ThinkingLevelWorker  string
	Board                board.Store
	SwarmID              string
	BoardRouter          *mcp.SwarmBoardRouter
	RetainBoard          bool
	LiveBoardURL         string
	BoardAdminURL        string
	BoardAdminToken      string
	Backend              WorkerBackend
	Subtasks             []SubtaskSpec
	Env                  []string
}

// RunResult summarizes a completed swarm run.
type RunResult struct {
	Strategy           Strategy           `json:"strategy"`
	Profile            string             `json:"profile,omitempty"`
	Workers            int                `json:"workers,omitempty"`
	Success            bool               `json:"success"`
	BaseSHA            string             `json:"base_sha,omitempty"`
	BestWorker         string             `json:"best_worker,omitempty"`
	BestScore          float64            `json:"best_score,omitempty"`
	BestScoreSet       bool               `json:"-"`
	TokensUsed         int64              `json:"tokens_used"`
	PromptTokens       int64              `json:"prompt_tokens,omitempty"`
	OutputTokens       int64              `json:"output_tokens,omitempty"`
	CachedTokens       int64              `json:"cached_tokens,omitempty"`
	ThoughtTokens      int64              `json:"thought_tokens,omitempty"`
	EstimatedCostUSD   float64            `json:"estimated_cost_usd,omitempty"`
	WorkerCosts        map[string]float64 `json:"worker_costs,omitempty"`
	Escalated          bool               `json:"escalated,omitempty"`
	EscalationImproved bool               `json:"escalation_improved,omitempty"`
	Merged             int                `json:"merged"`
	Rejected           int                `json:"rejected"`
	CancelledSiblings  int                `json:"cancelled_siblings"`
	StalledWorkers     []string           `json:"stalled_workers,omitempty"`
	Duration           time.Duration      `json:"duration"`
	BoardPersisted     bool               `json:"-"`
	Error              string             `json:"error,omitempty"`
}

// Orchestrator runs a swarm against a single git repository.
type Orchestrator struct {
	cfg Config
}

// New creates an Orchestrator with sensible defaults applied.
func New(cfg Config) (*Orchestrator, error) {
	if cfg.RepoDir == "" {
		return nil, fmt.Errorf("repo dir is required")
	}
	if cfg.Backend == nil {
		return nil, fmt.Errorf("worker backend is required")
	}
	if cfg.Workers <= 0 && cfg.Strategy != StrategySmart {
		if cfg.Strategy == StrategyTournament {
			cfg.Workers = 2
		} else {
			cfg.Workers = 3
		}
	}
	if cfg.MaxRetries < 0 {
		cfg.MaxRetries = 0
	}
	if cfg.ClaimTTL <= 0 {
		cfg.ClaimTTL = 5 * time.Minute
	}
	if cfg.StallMaxRepeats <= 0 {
		cfg.StallMaxRepeats = 2
	}
	return &Orchestrator{cfg: cfg}, nil
}

func (o *Orchestrator) primaryModel() string {
	if m := strings.TrimSpace(o.cfg.ModelCoordinator); m != "" {
		return m
	}
	return strings.TrimSpace(o.cfg.ModelWorker)
}

func cleanNonEmptyStrings(items []string, lower bool) []string {
	var out []string
	for _, item := range items {
		v := strings.TrimSpace(item)
		if v == "" {
			continue
		}
		if lower {
			v = strings.ToLower(v)
		}
		out = append(out, v)
	}
	return out
}

func (o *Orchestrator) builderModel(idx int, fallback string) string {
	models := cleanNonEmptyStrings(o.cfg.BuilderModels, false)
	if len(models) > 0 {
		return models[idx%len(models)]
	}
	return strings.TrimSpace(fallback)
}

func (o *Orchestrator) builderAgent(idx int, fallbackRole string) string {
	agents := cleanNonEmptyStrings(o.cfg.BuilderAgents, true)
	if len(agents) > 0 {
		return agents[idx%len(agents)]
	}
	return o.agentForRole(fallbackRole)
}

func (o *Orchestrator) modelForIntegrator(fallback string) string {
	if m := strings.TrimSpace(o.cfg.ModelIntegrator); m != "" {
		return m
	}
	if m := strings.TrimSpace(fallback); m != "" {
		return m
	}
	return o.primaryModel()
}

func (o *Orchestrator) modelForAuditor() string {
	if m := strings.TrimSpace(o.cfg.ModelAuditor); m != "" {
		return m
	}
	return o.primaryModel()
}

func (o *Orchestrator) fallbackModelsFor(model string) []string {
	m := strings.TrimSpace(model)
	w := strings.TrimSpace(o.cfg.ModelWorker)
	if m == "" || w == "" || strings.EqualFold(m, w) {
		return nil
	}
	return []string{w}
}

func (o *Orchestrator) costModelHint(model, agent string) string {
	if hint := CostModelHint(model, agent); hint != "" {
		return hint
	}
	normAgent := strings.ToLower(strings.TrimSpace(agent))
	if normAgent == "" || normAgent == "fast" {
		if m := o.primaryModel(); m != "" {
			return m
		}
	}
	return ""
}

func (o *Orchestrator) hasEscalation() bool {
	return strings.TrimSpace(o.cfg.EscalationModel) != "" || strings.TrimSpace(o.cfg.EscalationAgent) != ""
}

// ParseEscalationTarget resolves optional escalation agent/model overrides
// (including "<agent>/<model>" shorthand such as "agy/gemini-3.1-pro-low")
// against the integrator fallback. When escalation switches to a different
// harness without an explicit model, model is left empty so the new harness
// uses its native default instead of a foreign model identifier.
func ParseEscalationTarget(rawAgent, rawModel, fallbackAgent, fallbackModel string) (agent, model string) {
	agent = strings.ToLower(strings.TrimSpace(rawAgent))
	model = strings.TrimSpace(rawModel)
	if prefix, rest, ok := strings.Cut(model, "/"); ok {
		switch p := strings.ToLower(strings.TrimSpace(prefix)); p {
		case "fast", "agy", "claude", "codex":
			if agent == "" {
				agent = p
			}
			model = strings.TrimSpace(rest)
		}
	}
	normFallbackAgent := strings.ToLower(strings.TrimSpace(fallbackAgent))
	if agent == "" {
		agent = normFallbackAgent
	}
	if model == "" && (agent == normFallbackAgent || normFallbackAgent == "") {
		model = strings.TrimSpace(fallbackModel)
	}
	return agent, model
}

func (o *Orchestrator) escalationTarget(fallbackModel string) (agent, model string) {
	return ParseEscalationTarget(o.cfg.EscalationAgent, o.cfg.EscalationModel, o.agentForRole("integrator"), fallbackModel)
}

func (o *Orchestrator) maxTurnsForEscalation() int {
	if o.cfg.MaxTurns > 0 && o.cfg.MaxTurns < DefaultEscalationMaxTurns {
		return o.cfg.MaxTurns
	}
	return DefaultEscalationMaxTurns
}

func (o *Orchestrator) hasEscalationWallBudget(pb phaseBudget) bool {
	if !pb.enabled {
		return true
	}
	return pb.remaining(time.Now()) >= minEscalationRemaining
}

func (o *Orchestrator) workerThinkingLevel() string {
	if tl := strings.TrimSpace(o.cfg.ThinkingLevelWorker); tl != "" {
		return tl
	}
	return strings.TrimSpace(o.cfg.ThinkingLevel)
}

func (o *Orchestrator) thinkingLevelForRole(role string) string {
	switch role {
	case "coordinator", "integrator", "single":
		return strings.TrimSpace(o.cfg.ThinkingLevel)
	default:
		return o.workerThinkingLevel()
	}
}

func (o *Orchestrator) agentForRole(role string) string {
	switch role {
	case "coordinator", "auditor":
		return strings.TrimSpace(o.cfg.AgentCoordinator)
	case "integrator":
		if a := strings.TrimSpace(o.cfg.AgentIntegrator); a != "" {
			return a
		}
		return strings.TrimSpace(o.cfg.AgentWorker)
	default:
		return strings.TrimSpace(o.cfg.AgentWorker)
	}
}

func (o *Orchestrator) useDualTestOracle(strat Strategy) bool {
	if o.cfg.WithDualTestOracle != nil {
		return *o.cfg.WithDualTestOracle
	}
	return strat == StrategyTournament
}

func (o *Orchestrator) useLiveOracleStream(strat Strategy) bool {
	if o.cfg.WithLiveOracleStream != nil {
		return *o.cfg.WithLiveOracleStream
	}
	return strat == StrategyTournament
}

func (o *Orchestrator) dualTestWriterMaxTurns() int {
	if o.cfg.MaxTurns > 0 && o.cfg.MaxTurns < DefaultDualTestWriterMaxTurns {
		return o.cfg.MaxTurns
	}
	return DefaultDualTestWriterMaxTurns
}

func (o *Orchestrator) maxTurnsForRole(role string) int {
	if role == "coordinator" {
		return DefaultCoordinatorMaxTurns
	}
	if role == "auditor" {
		return DefaultAuditorMaxTurns
	}
	if o.cfg.MaxTurns > 0 {
		return o.cfg.MaxTurns
	}
	switch role {
	case "builder":
		return DefaultTournamentBuilderMaxTurns
	case "integrator":
		return DefaultIntegratorMaxTurns
	case "single":
		return DefaultSingleMaxTurns
	default:
		return DefaultWorkerMaxTurns
	}
}

// Run executes the configured swarm strategy and returns the final RunResult.
func (o *Orchestrator) Run(ctx context.Context) RunResult {
	start := time.Now()
	eff := o
	var (
		strat     Strategy
		smartPlan *RepoPlan
	)
	if o.cfg.Strategy == StrategySmart {
		plan := ClassifyRepoWithOptions(o.cfg.RepoDir, o.cfg.Prompt, ClassifyOptions{
			PreferFast:     o.cfg.PreferFast,
			MultiPkgCollab: o.cfg.MultiPkgCollab,
			Model:          o.primaryModel(),
		})
		smartPlan = &plan
		effCopy := *o
		eff = &effCopy
		strat = plan.Strategy
		if eff.cfg.Workers <= 0 {
			eff.cfg.Workers = plan.Workers
			if eff.cfg.Workers <= 0 {
				eff.cfg.Workers = 2
			}
		}
		if eff.cfg.Rounds <= 0 && plan.Rounds > 0 {
			eff.cfg.Rounds = plan.Rounds
		}
		if eff.cfg.WithTestWriter == nil {
			v := plan.WithTestWriter
			eff.cfg.WithTestWriter = &v
		}
		if eff.cfg.WithDualTestOracle == nil {
			v := plan.DualOracle
			eff.cfg.WithDualTestOracle = &v
		}
		if eff.cfg.WithLiveOracleStream == nil {
			v := plan.LiveOracleStream
			eff.cfg.WithLiveOracleStream = &v
		}
		if eff.cfg.WithSpecAuditor == nil {
			v := plan.WithSpecAuditor
			eff.cfg.WithSpecAuditor = &v
		}
		if strings.TrimSpace(eff.cfg.ThinkingLevel) == "" && plan.ThinkingLevel != "" {
			eff.cfg.ThinkingLevel = plan.ThinkingLevel
		}
		if strings.TrimSpace(eff.cfg.ThinkingLevelWorker) == "" && plan.Profile == ProfileLightSpeculative {
			eff.cfg.ThinkingLevelWorker = "LOW"
		}
		if eff.cfg.StragglerGrace == 0 && plan.StragglerGrace > 0 {
			eff.cfg.StragglerGrace = plan.StragglerGrace
		}
		if plan.PackageScoped && len(eff.cfg.Subtasks) == 0 {
			eff.cfg.Subtasks = PlanPackageSubtasks(plan, eff.cfg.Prompt)
		}
	} else {
		strat = SelectStrategyWithThreshold(o.cfg.Prompt, o.cfg.RepoDir, o.cfg.Strategy, o.cfg.AutoSingleThreshold)
		if strat != StrategySingle && o.cfg.Strategy == StrategyAuto && o.cfg.PreferTournament {
			strat = StrategyTournament
		}
	}
	resolvedWorkers := eff.cfg.Workers
	if strat == StrategySingle {
		resolvedWorkers = 1
	} else if resolvedWorkers <= 0 {
		if strat == StrategyTournament {
			resolvedWorkers = 2
		} else {
			resolvedWorkers = 3
		}
	}
	res := RunResult{
		Strategy: strat,
		Workers:  resolvedWorkers,
	}
	if smartPlan != nil {
		res.Profile = smartPlan.Profile
	}

	if eff.cfg.MaxWallClock > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, eff.cfg.MaxWallClock)
		defer cancel()
	}
	pb := newPhaseBudget(ctx, eff.cfg.WallBudget, start)

	origBoard := eff.cfg.Board
	ownsBoard := false
	if origBoard == nil {
		origBoard = board.NewMemoryStore()
		ownsBoard = true
	}
	if ownsBoard {
		defer origBoard.Close()
	}

	token, err := randomToken()
	if err != nil {
		res.Error = fmt.Sprintf("generate token: %v", err)
		res.Duration = time.Since(start)
		return res
	}

	b := origBoard
	var liveWorkerBoardURL string
	liveBase := strings.TrimRight(strings.TrimSpace(eff.cfg.LiveBoardURL), "/")
	if eff.cfg.BoardRouter != nil && strat != StrategySingle {
		swarmID := strings.TrimSpace(eff.cfg.SwarmID)
		if swarmID == "" {
			var idErr error
			swarmID, idErr = randomSwarmID()
			if idErr != nil {
				res.Error = fmt.Sprintf("generate swarm id: %v", idErr)
				res.Duration = time.Since(start)
				return res
			}
		}
		if rerr := eff.cfg.BoardRouter.RegisterSwarm(ctx, swarmID, token); rerr != nil {
			res.Error = fmt.Sprintf("register in-process live board: %v", rerr)
			res.Duration = time.Since(start)
			return res
		}
		if eff.cfg.RetainBoard {
			res.BoardPersisted = true
		}
		defer func() {
			cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if eff.cfg.RetainBoard {
				_ = eff.cfg.BoardRouter.ArchiveSwarm(cleanCtx, swarmID)
			} else {
				_ = eff.cfg.BoardRouter.DeleteSwarm(cleanCtx, swarmID)
			}
		}()
		if routerStore, ok := eff.cfg.BoardRouter.Store(swarmID); ok {
			b = newInProcMirrorBoardStore(origBoard, routerStore)
		}
		if liveBase != "" {
			liveWorkerBoardURL = liveBase + "/swarms/" + swarmID
		}
	} else if liveBase != "" && strat != StrategySingle {
		swarmID := strings.TrimSpace(eff.cfg.SwarmID)
		if swarmID == "" {
			var idErr error
			swarmID, idErr = randomSwarmID()
			if idErr != nil {
				res.Error = fmt.Sprintf("generate swarm id: %v", idErr)
				res.Duration = time.Since(start)
				return res
			}
		}
		adminBase := strings.TrimRight(strings.TrimSpace(eff.cfg.BoardAdminURL), "/")
		if adminBase == "" {
			adminBase = liveBase
		}
		adminClient := mcp.NewSwarmAdminClient(adminBase, eff.cfg.BoardAdminToken)
		if rerr := adminClient.CreateSwarm(ctx, swarmID, token); rerr != nil {
			res.Error = fmt.Sprintf("register live board: %v", rerr)
			res.Duration = time.Since(start)
			return res
		}
		defer func() {
			cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = adminClient.DeleteSwarm(cleanCtx, swarmID, token)
		}()
		b = newMirrorBoardStore(origBoard, adminClient.SwarmClient(swarmID, token, "orchestrator"))
		liveWorkerBoardURL = liveBase + "/swarms/" + swarmID
	}

	if smartPlan != nil {
		postBoardFinding(ctx, b, fmt.Sprintf(
			"smart router selected profile=%s strategy=%s workers=%d rounds=%d est_usd=$%.2f: %s",
			smartPlan.Profile, smartPlan.Strategy, eff.cfg.Workers, eff.cfg.Rounds, smartPlan.EstimatedUSD, smartPlan.Reason,
		))
	}

	gateMode := gate.ModeCollaborative
	rankBySpeed := false
	isTournamentOpt := strat == StrategyTournament && isOptimizationPrompt(eff.cfg.Prompt) && hasNonStubGoFiles(eff.cfg.RepoDir)
	if strat == StrategySpeculative || isTournamentOpt {
		gateMode = gate.ModeSpeculative
		rankBySpeed = isOptimizationPrompt(eff.cfg.Prompt)
	}
	g, err := gate.New(ctx, gate.Config{
		RepoDir:       eff.cfg.RepoDir,
		Prompt:        eff.cfg.Prompt,
		Mode:          gateMode,
		RankBySpeed:   rankBySpeed,
		FastCheck:     eff.cfg.FastCheck,
		VerifyCmd:     eff.cfg.VerifyCmd,
		VerifyTimeout: eff.cfg.VerifyTimeout,
		VerifyRunner:  eff.cfg.VerifyRunner,
		Board:         b,
		Env:           eff.cfg.Env,
	})
	if err != nil {
		res.Error = fmt.Sprintf("init gate: %v", err)
		res.Duration = time.Since(start)
		return res
	}

	budget := NewBudgetTrackerWithCost(eff.cfg.MaxTokens, eff.cfg.MaxWallClock, eff.cfg.MaxCostUSD)
	stall := NewStallDetector(eff.cfg.StallTimeout, eff.cfg.StallMaxRepeats)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		res.Error = fmt.Sprintf("listen: %v", err)
		res.Duration = time.Since(start)
		return res
	}
	httpSrv := &http.Server{Handler: mcp.NewHTTPServer(b, g, token, budget.Snapshot)}
	go func() { _ = httpSrv.Serve(ln) }()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
	}()
	boardURL := "http://" + ln.Addr().String()

	switch strat {
	case StrategySpeculative:
		eff.runSpeculative(ctx, pb, b, g, budget, stall, boardURL, liveWorkerBoardURL, token, &res)
	case StrategyTournament:
		if isTournamentOpt {
			eff.runSpeculative(ctx, pb, b, g, budget, stall, boardURL, liveWorkerBoardURL, token, &res)
		} else {
			eff.runTournament(ctx, pb, b, g, budget, stall, boardURL, liveWorkerBoardURL, token, &res)
		}
	case StrategySingle:
		eff.runCollab(ctx, pb, b, g, budget, stall, boardURL, "", token, &res, true)
	default:
		eff.runCollab(ctx, pb, b, g, budget, stall, boardURL, liveWorkerBoardURL, token, &res, false)
	}

	// Unconditionally strip any newly-created *_test.go files (preserving
	// starter tests recorded at OrigBaseSHA) so agent-written test helpers
	// can never collide with hidden verifier tests.
	stripCtx, stripCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	stripped, stripErr := g.StripNewTestFiles(stripCtx)
	stripCancel()
	if stripErr == nil && len(stripped) > 0 {
		postBoardFinding(context.WithoutCancel(ctx), b, "stripped newly-added test file(s): "+strings.Join(stripped, ", "))
	}

	res.BaseSHA = g.BaseSHA()
	res.TokensUsed = budget.TokensUsed()
	res.PromptTokens, res.OutputTokens, res.CachedTokens, res.ThoughtTokens = budget.Breakdown()
	res.EstimatedCostUSD = budget.EstimatedCostUSD()
	if wc := budget.WorkerCosts(); len(wc) > 0 {
		res.WorkerCosts = wc
	}
	res.StalledWorkers = stall.StalledWorkers()
	res.Duration = time.Since(start)
	return res
}

func (o *Orchestrator) runCollab(
	ctx context.Context,
	pb phaseBudget,
	b board.Store,
	g *gate.Gate,
	budget *BudgetTracker,
	stall *StallDetector,
	boardURL, liveBoardURL, token string,
	res *RunResult,
	singleOnly bool,
) {
	subtasks := o.cfg.Subtasks
	var sharedTypes, committedPath string
	if singleOnly {
		subtasks = []SubtaskSpec{{WorkerID: "single-1", Prompt: o.cfg.Prompt}}
	} else if len(subtasks) == 0 && o.useContractFirst() {
		subtasks, sharedTypes, committedPath = o.planContractFirst(ctx, pb, b, g, budget, boardURL, token)
	}
	if len(subtasks) == 0 {
		subtasks = decomposeFiles(o.cfg.RepoDir, o.cfg.Prompt, o.cfg.Workers)
	}
	if len(subtasks) == 0 {
		subtasks = []SubtaskSpec{{WorkerID: "worker-1", Prompt: o.cfg.Prompt}}
	}

	var (
		merged      atomic.Int64
		rejected    atomic.Int64
		errMu       sync.Mutex
		workerErr   = make(map[string]string)
		completedMu sync.Mutex
		completed   = make(map[string]bool)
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
	clearErr := func(id string) {
		errMu.Lock()
		delete(workerErr, id)
		errMu.Unlock()
	}
	markCompleted := func(id string) {
		completedMu.Lock()
		completed[id] = true
		completedMu.Unlock()
	}
	collectIncomplete := func(specs []SubtaskSpec) []incompleteSubtask {
		completedMu.Lock()
		errMu.Lock()
		defer errMu.Unlock()
		defer completedMu.Unlock()
		var out []incompleteSubtask
		for _, st := range specs {
			if completed[st.WorkerID] {
				continue
			}
			out = append(out, incompleteSubtask{
				Spec:   st,
				Reason: workerErr[st.WorkerID],
			})
		}
		return out
	}

	withTestWriter := o.useTestWriter(singleOnly)
	var (
		twCtx    context.Context
		cancelTW context.CancelFunc
	)
	if !singleOnly && pb.enabled {
		if twDur := pb.waveTimeout(time.Now(), 1); twDur > 0 {
			twCtx, cancelTW = context.WithTimeout(ctx, twDur)
		}
	}
	if twCtx == nil {
		twCtx, cancelTW = context.WithCancel(ctx)
	}
	var twCh <-chan contractTestOutcome
	defer func() {
		cancelTW()
		if twCh != nil {
			<-twCh
		}
	}()

	waves := buildWaves(subtasks)
	workerRole := "worker"
	if singleOnly {
		workerRole = "single"
	}

	var (
		waveVerifyErr       string
		lastWaveNeedsVerify bool
		lastWaveIdx         int
	)
	for waveIdx, wave := range waves {
		starterSection := FormatStarterFiles(o.cfg.RepoDir)
		if waveIdx == 0 && withTestWriter {
			twCh = o.startContractTests(twCtx, g, budget, boardURL, liveBoardURL, token, starterSection, sharedTypes, committedPath, subtasks)
		}
		waveCtx := ctx
		cancelWave := func() {}
		if !singleOnly && pb.enabled {
			waveCtx, cancelWave = withPhaseTimeout(ctx, pb.waveTimeout(time.Now(), len(waves)-waveIdx))
		}
		deferVerify := len(wave) > 1 && len(o.cfg.VerifyCmd) > 0
		var (
			wg         sync.WaitGroup
			waveMerged atomic.Int64
		)
		for _, st := range wave {
			wg.Add(1)
			go func(spec SubtaskSpec) {
				defer wg.Done()
				wt, err := createWorktree(waveCtx, o.cfg.RepoDir, g.BaseSHA())
				if err != nil {
					recordErr(spec.WorkerID, err.Error())
					if waveCtx.Err() == nil {
						stall.RecordError(spec.WorkerID, err.Error())
					}
					return
				}
				defer removeWorktree(o.cfg.RepoDir, wt)

				if len(spec.OwnedPaths) > 0 {
					if _, err := b.Claim(waveCtx, spec.WorkerID, spec.OwnedPaths, o.cfg.ClaimTTL); err != nil {
						_, _ = b.Post(ctx, board.Entry{
							Kind: board.KindMessage,
							From: "orchestrator",
							To:   "@" + spec.WorkerID,
							Body: "claim conflict: " + err.Error(),
						})
						recordErr(spec.WorkerID, "claim conflict: "+err.Error())
						if waveCtx.Err() == nil {
							stall.RecordError(spec.WorkerID, err.Error())
						}
						return
					}
					defer func() { _ = b.Release(context.Background(), spec.WorkerID, nil) }()
				}

				var feedback string
				for attempt := 0; attempt <= o.cfg.MaxRetries; attempt++ {
					if exceeded, reason := budget.Exceeded(); exceeded {
						recordErr(spec.WorkerID, "budget exceeded: "+reason)
						return
					}
					if waveCtx.Err() != nil {
						recordErr(spec.WorkerID, waveCtx.Err().Error())
						return
					}
					baseSHA := g.BaseSHA()
					if attempt > 0 {
						if err := resetWorktree(waveCtx, wt, baseSHA); err != nil {
							recordErr(spec.WorkerID, err.Error())
							if waveCtx.Err() == nil {
								stall.RecordError(spec.WorkerID, err.Error())
							}
							return
						}
					}
					var basePatch string
					if baseSHA != g.OrigBaseSHA() {
						if p, perr := gitDiffBetween(waveCtx, o.cfg.RepoDir, g.OrigBaseSHA(), baseSHA); perr == nil {
							basePatch = p
						}
					}
					task := WorkerTask{
						WorkerID:       spec.WorkerID,
						Role:           workerRole,
						Agent:          o.agentForRole(workerRole),
						Prompt:         buildCollabPrompt(spec, o.cfg.Prompt, starterSection, feedback, deferVerify, liveBoardURL != ""),
						WorkDir:        wt,
						BaseSHA:        baseSHA,
						BasePatch:      basePatch,
						OwnedPaths:     spec.OwnedPaths,
						Attempt:        attempt,
						Feedback:       feedback,
						BoardURL:       boardURL,
						LiveBoardURL:   liveBoardURL,
						Token:          token,
						Model:          o.cfg.ModelWorker,
						Temperature:    o.cfg.Temperature,
						ThinkingBudget: o.cfg.ThinkingBudget,
						ThinkingLevel:  o.thinkingLevelForRole(workerRole),
						MaxTurns:       o.maxTurnsForRole(workerRole),
					}
					wres, err := o.cfg.Backend.RunWorker(waveCtx, task)
					budget.AddWorkerResult(task.WorkerID, o.costModelHint(task.Model, task.Agent), wres)
					if err != nil {
						feedback = err.Error()
						recordErr(spec.WorkerID, feedback)
						rejected.Add(1)
						if waveCtx.Err() != nil {
							return
						}
						if stall.RecordError(spec.WorkerID, feedback) {
							return
						}
						continue
					}
					if wres.Submitted {
						clearErr(spec.WorkerID)
						markCompleted(spec.WorkerID)
						merged.Add(1)
						waveMerged.Add(1)
						stall.RecordProgress(spec.WorkerID)
						return
					}
					patch := wres.Patch
					if patch == "" {
						var perr error
						patch, perr = gate.CaptureDiff(waveCtx, wt)
						if perr != nil {
							feedback = perr.Error()
							recordErr(spec.WorkerID, feedback)
							if waveCtx.Err() != nil {
								return
							}
							if stall.RecordError(spec.WorkerID, feedback) {
								return
							}
							continue
						}
					}
					if strings.TrimSpace(patch) == "" {
						recordErr(spec.WorkerID, "empty patch")
						return
					}
					gres := g.Submit(waveCtx, gate.Submission{
						Worker:     spec.WorkerID,
						BaseSHA:    baseSHA,
						Patch:      patch,
						Summary:    wres.Summary,
						SkipVerify: deferVerify,
					})
					if gres.Accepted {
						clearErr(spec.WorkerID)
						markCompleted(spec.WorkerID)
						merged.Add(1)
						waveMerged.Add(1)
						stall.RecordProgress(spec.WorkerID)
						postBoardFinding(ctx, b, formatMergedPatchSummary(spec.WorkerID, spec.OwnedPaths, wres.Summary))
						return
					}
					rejected.Add(1)
					feedback = strings.TrimSpace(gres.Error + "\n" + gres.Output)
					recordErr(spec.WorkerID, feedback)
					if waveCtx.Err() != nil {
						return
					}
					if stall.RecordError(spec.WorkerID, feedback) {
						return
					}
				}
			}(st)
		}
		wg.Wait()
		cancelWave()

		isLastWave := waveIdx == len(waves)-1
		waveIncomplete := collectIncomplete(wave)
		needMissingTakeover := !singleOnly && hasMissingOwnedFiles(waveIncomplete)
		if (deferVerify || needMissingTakeover) && waveMerged.Load() > 0 && ctx.Err() == nil {
			if isLastWave && twCh != nil {
				// Defer final verification and missing-file takeover to the contract-test barrier right after the loop.
				lastWaveNeedsVerify = true
				lastWaveIdx = waveIdx
			} else if exceeded, _ := budget.Exceeded(); !exceeded {
				vres := g.Verify(ctx)
				if !vres.Accepted || needMissingTakeover {
					verifyErr := ""
					if !vres.Accepted {
						verifyErr = strings.TrimSpace(vres.Error + "\n" + vres.Output)
						waveVerifyErr = verifyErr
					}
					if o.runWaveIntegrator(ctx, g, budget, boardURL, liveBoardURL, token, waveIdx, verifyErr, waveIncomplete) {
						merged.Add(1)
						waveVerifyErr = ""
						for _, inc := range waveIncomplete {
							markCompleted(inc.Spec.WorkerID)
						}
					}
				}
			}
		}
	}

	allIncomplete := collectIncomplete(subtasks)
	if twCh != nil {
		if merged.Load() == 0 || ctx.Err() != nil {
			cancelTW()
			<-twCh
			twCh = nil
		} else {
			twOut := <-twCh
			twCh = nil
			for _, msg := range twOut.errs {
				postBoardFinding(ctx, b, msg)
			}
			if len(twOut.files) > 0 {
				contractPassed, fallbackErr := o.runContractTestBarrier(ctx, pb, b, g, budget, boardURL, liveBoardURL, token, twOut.files, allIncomplete, &merged, res)
				if fallbackErr != "" {
					waveVerifyErr = fallbackErr
				} else if contractPassed && lastWaveNeedsVerify && len(o.cfg.VerifyCmd) > 0 && !isPlainGoTestVerify(o.cfg.VerifyCmd) && ctx.Err() == nil {
					vres := g.Verify(ctx)
					if !vres.Accepted {
						waveVerifyErr = strings.TrimSpace(vres.Error + "\n" + vres.Output)
					}
				}
			} else {
				needFallbackTakeover := !singleOnly && hasMissingOwnedFiles(allIncomplete)
				if (lastWaveNeedsVerify || needFallbackTakeover) && ctx.Err() == nil {
					if exceeded, _ := budget.Exceeded(); !exceeded {
						vres := g.Verify(ctx)
						if !vres.Accepted || needFallbackTakeover {
							verifyErr := ""
							if !vres.Accepted {
								verifyErr = strings.TrimSpace(vres.Error + "\n" + vres.Output)
								waveVerifyErr = verifyErr
							}
							if o.runWaveIntegrator(ctx, g, budget, boardURL, liveBoardURL, token, lastWaveIdx, verifyErr, allIncomplete) {
								merged.Add(1)
								waveVerifyErr = ""
								for _, inc := range allIncomplete {
									markCompleted(inc.Spec.WorkerID)
								}
							}
						}
					}
				}
			}
		}
	} else if !singleOnly && merged.Load() > 0 && hasMissingOwnedFiles(allIncomplete) && ctx.Err() == nil {
		if exceeded, _ := budget.Exceeded(); !exceeded {
			vres := g.Verify(ctx)
			verifyErr := ""
			if !vres.Accepted {
				verifyErr = strings.TrimSpace(vres.Error + "\n" + vres.Output)
				waveVerifyErr = verifyErr
			}
			if o.runWaveIntegrator(ctx, g, budget, boardURL, liveBoardURL, token, len(waves)-1, verifyErr, allIncomplete) {
				merged.Add(1)
				waveVerifyErr = ""
			}
		}
	}

	res.Merged = int(merged.Load())
	res.Rejected = int(rejected.Load())
	if res.Merged > 0 {
		if waveVerifyErr != "" {
			res.Error = "wave verification failed: " + truncateError(waveVerifyErr, 1024)
			res.Success = false
		} else {
			res.Success = true
		}
		return
	}
	res.Error = summarizeWorkerErrors(ctx, budget, workerErr)
}

type specAttempt struct {
	worker         string
	patch          string
	score          float64
	runtime        time.Duration
	profileSummary string
	passed         bool
	output         string
	errMsg         string
}

func (o *Orchestrator) runSpeculative(
	ctx context.Context,
	pb phaseBudget,
	b board.Store,
	g *gate.Gate,
	budget *BudgetTracker,
	stall *StallDetector,
	boardURL, liveBoardURL, token string,
	res *RunResult,
) {
	var (
		wg         sync.WaitGroup
		accepted   atomic.Int64
		rejected   atomic.Int64
		attemptsMu sync.Mutex
		attempts   []specAttempt
	)
	recordAttempt := func(a specAttempt) {
		attemptsMu.Lock()
		attempts = append(attempts, a)
		attemptsMu.Unlock()
	}

	rounds := max(1, o.cfg.Rounds)
	isOpt := isOptimizationPrompt(o.cfg.Prompt)
	// When a non-optimization repo has zero starter *_test.go files and uses
	// plain `go test` (or no verifier), `go test ./...` passes trivially with
	// `[no test files]` for any compiling patch. Skip StopOnFirstPass so all
	// divergent debug personas complete, and let Round 2 synthesize the union
	// of their fixes.
	testFreeDebug := !isOpt && len(g.OrigTestFiles()) == 0 && (len(o.cfg.VerifyCmd) == 0 || isPlainGoTestVerify(o.cfg.VerifyCmd))
	stopOnFirst := (o.cfg.StopOnFirstPass == nil || *o.cfg.StopOnFirstPass) && !isOpt && !testFreeDebug
	var (
		roundCtx    context.Context
		cancelRound context.CancelFunc
	)
	if rounds > 1 && pb.enabled {
		if r1Dur := pb.specRound1Timeout(time.Now()); r1Dur > 0 {
			roundCtx, cancelRound = context.WithTimeout(ctx, r1Dur)
		}
	}
	if roundCtx == nil {
		roundCtx, cancelRound = context.WithCancel(ctx)
	}
	defer cancelRound()

	var (
		cancelledSiblings atomic.Int64
		earlyStopped      atomic.Bool
	)
	triggerEarlyStop := func() {
		earlyStopped.Store(true)
		cancelRound()
	}

	origSHA := g.OrigBaseSHA()
	origTestFiles := g.OrigTestFiles()
	starterSection := FormatStarterFiles(o.cfg.RepoDir)
	useEquiv := o.useEquivOracle(isOpt)
	specCtx, cancelSpec := context.WithCancel(roundCtx)
	defer cancelSpec()
	auxCount := 0
	if useEquiv {
		auxCount = 1
	}
	quorum := newStragglerQuorum(o.cfg.StragglerGrace, o.cfg.Workers, auxCount, cancelSpec)
	defer quorum.stop()

	var equivCh <-chan testWriterOutcome
	if useEquiv {
		rawEquivCh := o.startEquivOracle(roundCtx, origSHA, origTestFiles, budget, boardURL, liveBoardURL, token, starterSection)
		wrappedEquivCh := make(chan testWriterOutcome, 1)
		go func() {
			defer close(wrappedEquivCh)
			defer quorum.markAuxDone()
			wrappedEquivCh <- <-rawEquivCh
		}()
		equivCh = wrappedEquivCh
	}

	type pendingSpecCandidate struct {
		worker  string
		patch   string
		summary string
	}
	var (
		pendingMu sync.Mutex
		pending   []pendingSpecCandidate
	)

	specMaxTurns := o.maxTurnsForRole("speculative")
	if o.cfg.Strategy == StrategyTournament && o.cfg.MaxTurns <= 0 {
		specMaxTurns = DefaultTournamentBuilderMaxTurns
	}

	for i := 0; i < o.cfg.Workers; i++ {
		workerID := fmt.Sprintf("spec-%d", i+1)
		persona := speculativePersona(i, isOpt)
		workerAgent := o.builderAgent(i, "speculative")
		workerModel := o.builderModel(i, o.cfg.ModelWorker)
		wg.Add(1)
		go func(id string, p specPersona, agentName, modelName string) {
			defer wg.Done()
			hasValidPatch := false
			defer func() { quorum.markBuilderDone(hasValidPatch) }()

			if exceeded, _ := budget.Exceeded(); exceeded {
				return
			}
			if specCtx.Err() != nil {
				if (earlyStopped.Load() || quorum.wasTriggered()) && ctx.Err() == nil {
					cancelledSiblings.Add(1)
				}
				return
			}
			wt, err := createWorktree(specCtx, o.cfg.RepoDir, origSHA)
			if err != nil {
				if (earlyStopped.Load() || quorum.wasTriggered()) && ctx.Err() == nil {
					cancelledSiblings.Add(1)
				} else if specCtx.Err() == nil {
					stall.RecordError(id, err.Error())
				}
				return
			}
			defer removeWorktree(o.cfg.RepoDir, wt)

			prompt := fmt.Sprintf("%s\n\n%s\n%s\nHypothesis angle (%s): %s\nCheck the shared board for sibling findings before finalizing.", o.cfg.Prompt, InPlaceEditRule, starterSection, p.Name, p.Instruction)
			if isOpt {
				prompt += "\n" + optimizationBenchmarkHint
			}
			if liveBoardURL != "" {
				prompt += "\n" + liveBoardWorkerPromptHint
			}
			specThinkingLevel := o.thinkingLevelForRole("speculative")
			if isOpt {
				if tl := strings.TrimSpace(o.cfg.ThinkingLevel); tl != "" {
					specThinkingLevel = tl
				}
			}
			wres, err := o.cfg.Backend.RunWorker(specCtx, WorkerTask{
				WorkerID:       id,
				Role:           "speculative",
				Agent:          agentName,
				Prompt:         prompt,
				WorkDir:        wt,
				BaseSHA:        origSHA,
				BoardURL:       boardURL,
				LiveBoardURL:   liveBoardURL,
				Token:          token,
				Model:          modelName,
				FallbackModels: o.fallbackModelsFor(modelName),
				Temperature:    o.cfg.Temperature,
				ThinkingBudget: o.cfg.ThinkingBudget,
				ThinkingLevel:  specThinkingLevel,
				MaxTurns:       specMaxTurns,
			})
			budget.AddWorkerResult(id, o.costModelHint(modelName, agentName), wres)
			salvaged := err != nil && strings.TrimSpace(wres.Patch) != ""
			if err != nil && !salvaged {
				if specCtx.Err() != nil && ctx.Err() == nil {
					// Cancelled early because a sibling already passed with Score >= 1.0,
					// straggler quorum fired, or Round 1 hit its phase budget ceiling.
					if earlyStopped.Load() || quorum.wasTriggered() {
						cancelledSiblings.Add(1)
					}
					return
				}
				rejected.Add(1)
				stall.RecordError(id, err.Error())
				_, _ = b.Post(context.WithoutCancel(roundCtx), board.Entry{
					Kind: board.KindFinding,
					From: id,
					To:   "@all",
					Body: "worker error: " + err.Error(),
				})
				return
			}
			if wres.Submitted {
				hasValidPatch = true
				accepted.Add(1)
				stall.RecordProgress(id)
				if stopOnFirst {
					if best := g.Best(); best != nil && best.Score >= 1.0 {
						triggerEarlyStop()
					}
				}
				return
			}
			if earlyStopped.Load() && ctx.Err() == nil {
				cancelledSiblings.Add(1)
				return
			}
			if ctx.Err() != nil {
				return
			}
			if !salvaged && specCtx.Err() != nil {
				if quorum.wasTriggered() {
					cancelledSiblings.Add(1)
				}
				return
			}
			patch := wres.Patch
			if patch == "" {
				var perr error
				patch, perr = gate.CaptureDiff(roundCtx, wt)
				if perr != nil {
					if (earlyStopped.Load() || quorum.wasTriggered()) && specCtx.Err() != nil && ctx.Err() == nil {
						cancelledSiblings.Add(1)
					}
					return
				}
			}
			if earlyStopped.Load() && ctx.Err() == nil {
				cancelledSiblings.Add(1)
				return
			}
			if strings.TrimSpace(patch) == "" {
				return
			}
			if salvaged {
				postBoardFinding(ctx, b, fmt.Sprintf("salvaged partial diff from %s (%d bytes) after: %s", id, len(patch), truncateError(err.Error(), 160)))
			}
			hasValidPatch = true
			if useEquiv {
				pendingMu.Lock()
				pending = append(pending, pendingSpecCandidate{
					worker:  id,
					patch:   patch,
					summary: wres.Summary,
				})
				pendingMu.Unlock()
				return
			}
			submitCtx := roundCtx
			if (salvaged || roundCtx.Err() != nil) && ctx.Err() == nil {
				submitCtx = ctx
			}
			gres := g.Submit(submitCtx, gate.Submission{
				Worker:  id,
				BaseSHA: origSHA,
				Patch:   patch,
				Summary: wres.Summary,
			})
			recordAttempt(specAttempt{
				worker:         id,
				patch:          patch,
				score:          gres.Score,
				runtime:        gres.Runtime,
				profileSummary: gres.ProfileSummary,
				passed:         gres.Accepted,
				output:         gres.Output,
				errMsg:         gres.Error,
			})
			if gres.Accepted {
				accepted.Add(1)
				stall.RecordProgress(id)
				if stopOnFirst && gres.Score >= 1.0 {
					triggerEarlyStop()
				}
			} else {
				if submitCtx.Err() == nil {
					rejected.Add(1)
					stall.RecordError(id, gres.Error)
				} else if earlyStopped.Load() && ctx.Err() == nil {
					cancelledSiblings.Add(1)
				}
			}
		}(workerID, persona, workerAgent, workerModel)
	}
	wg.Wait()
	quorum.stop()
	if quorum.wasTriggered() {
		postBoardFinding(ctx, b, fmt.Sprintf("speculative straggler quorum reached (%d/%d workers finished with patches); cancelled straggler(s) after %s grace", quorum.patchCount(), o.cfg.Workers, o.cfg.StragglerGrace))
	}

	var equivTestContent string
	if equivCh != nil {
		equivRes := <-equivCh
		if equivRes.err != nil {
			postBoardFinding(ctx, b, "equivalence oracle (w-equiv) skipped: "+equivRes.err.Error())
		} else if strings.TrimSpace(equivRes.content) != "" {
			validated, verr := o.validateEquivOracle(ctx, origSHA, equivRes.content)
			if verr != nil {
				postBoardFinding(ctx, b, "equivalence oracle (w-equiv) rejected: "+verr.Error())
			} else {
				equivTestContent = validated
				postBoardFinding(ctx, b, "equivalence oracle (w-equiv) validated "+contractTestFilename+" against starter reference under -race")
			}
		}
	}
	cancelRound()
	res.CancelledSiblings = int(cancelledSiblings.Load())

	if useEquiv && len(pending) > 0 {
		sort.Slice(pending, func(i, j int) bool { return pending[i].worker < pending[j].worker })
		for _, cand := range pending {
			if ctx.Err() != nil {
				break
			}
			if equivTestContent != "" {
				eqOK, eqOut, eqErr := o.checkSpecEquivalence(ctx, origSHA, origTestFiles, cand.patch, equivTestContent)
				if !eqOK {
					rejected.Add(1)
					stall.RecordError(cand.worker, eqErr)
					recordAttempt(specAttempt{
						worker: cand.worker,
						patch:  cand.patch,
						score:  0,
						passed: false,
						output: eqOut,
						errMsg: eqErr,
					})
					postBoardFinding(ctx, b, fmt.Sprintf("speculative equivalence FAIL from %s: %s\n%s", cand.worker, eqErr, truncateError(eqOut, 2048)))
					continue
				}
			}
			gres := g.Submit(ctx, gate.Submission{
				Worker:  cand.worker,
				BaseSHA: origSHA,
				Patch:   cand.patch,
				Summary: cand.summary,
			})
			recordAttempt(specAttempt{
				worker:         cand.worker,
				patch:          cand.patch,
				score:          gres.Score,
				runtime:        gres.Runtime,
				profileSummary: gres.ProfileSummary,
				passed:         gres.Accepted,
				output:         gres.Output,
				errMsg:         gres.Error,
			})
			if gres.Accepted {
				accepted.Add(1)
				stall.RecordProgress(cand.worker)
			} else if ctx.Err() == nil {
				rejected.Add(1)
				stall.RecordError(cand.worker, gres.Error)
			}
		}
	}

	effectiveRounds := rounds
	if isOpt && rounds == 1 && g.Best() == nil && len(topSpecAttempts(attempts, 2)) > 0 {
		// Run a single recovery synthesis round ONLY when Round 1 produced zero
		// passing candidates; normal passing light-speculative runs skip
		// spec-synth-r2 and spec-synth-r3 completely.
		effectiveRounds = 2
	}
	var r2Attempt *specAttempt
	for round := 2; round <= effectiveRounds; round++ {
		if exceeded, _ := budget.Exceeded(); exceeded || ctx.Err() != nil {
			break
		}
		if !testFreeDebug {
			if best := g.Best(); best != nil && best.Score >= 1.0 {
				break
			}
		}
		if isOpt && round == 3 && r2Attempt != nil && r2Attempt.passed {
			o.runOptFocusedRound3(ctx, b, g, budget, stall, boardURL, liveBoardURL, token, origSHA, origTestFiles, equivTestContent, *r2Attempt, attempts, &accepted, &rejected)
			continue
		}
		topK := 2
		if testFreeDebug && o.cfg.Workers > topK {
			topK = o.cfg.Workers
		}
		top := topSpecAttempts(attempts, topK)
		if len(top) == 0 {
			break
		}
		synthID := fmt.Sprintf("spec-synth-r%d", round)
		wt, err := createWorktree(ctx, o.cfg.RepoDir, origSHA)
		if err != nil {
			break
		}
		synthStarter := FormatLocalizedFiles(wt, nil, defaultLocalizedInlineBytes)
		synthPrompt := buildSynthesisPrompt(o.cfg.Prompt, synthStarter, round, top, isOpt, testFreeDebug, equivTestContent)
		synthAgent := o.agentForRole("integrator")
		synthModel := o.modelForIntegrator(o.cfg.ModelWorker)
		wres, err := o.cfg.Backend.RunWorker(ctx, WorkerTask{
			WorkerID:       synthID,
			Role:           "speculative",
			Agent:          synthAgent,
			Prompt:         synthPrompt,
			WorkDir:        wt,
			BaseSHA:        origSHA,
			BoardURL:       boardURL,
			LiveBoardURL:   liveBoardURL,
			Token:          token,
			Model:          synthModel,
			FallbackModels: o.fallbackModelsFor(synthModel),
			Temperature:    o.cfg.Temperature,
			ThinkingBudget: o.cfg.ThinkingBudget,
			ThinkingLevel:  o.thinkingLevelForRole("integrator"),
			MaxTurns:       o.maxTurnsForRole("speculative"),
		})
		budget.AddWorkerResult(synthID, o.costModelHint(synthModel, synthAgent), wres)
		var patch string
		salvaged := err != nil && strings.TrimSpace(wres.Patch) != ""
		if salvaged {
			patch = wres.Patch
		} else if err == nil && !wres.Submitted {
			patch = wres.Patch
			if patch == "" {
				patch, _ = gate.CaptureDiff(ctx, wt)
			}
		}
		removeWorktree(o.cfg.RepoDir, wt)
		if err != nil && !salvaged {
			rejected.Add(1)
			stall.RecordError(synthID, err.Error())
			continue
		}
		if salvaged {
			postBoardFinding(ctx, b, fmt.Sprintf("salvaged partial diff from %s (%d bytes) after: %s", synthID, len(patch), truncateError(err.Error(), 160)))
		}
		if wres.Submitted {
			accepted.Add(1)
			stall.RecordProgress(synthID)
			continue
		}
		if strings.TrimSpace(patch) == "" {
			continue
		}
		if equivTestContent != "" {
			eqOK, eqOut, eqErr := o.checkSpecEquivalence(ctx, origSHA, origTestFiles, patch, equivTestContent)
			if !eqOK {
				rejected.Add(1)
				stall.RecordError(synthID, eqErr)
				recordAttempt(specAttempt{
					worker: synthID,
					patch:  patch,
					score:  0,
					passed: false,
					output: eqOut,
					errMsg: eqErr,
				})
				postBoardFinding(ctx, b, fmt.Sprintf("speculative equivalence FAIL from %s: %s\n%s", synthID, eqErr, truncateError(eqOut, 2048)))
				continue
			}
		}
		gres := g.Submit(ctx, gate.Submission{
			Worker:   synthID,
			BaseSHA:  origSHA,
			Patch:    patch,
			Summary:  wres.Summary,
			Priority: round,
		})
		attempt := specAttempt{
			worker:         synthID,
			patch:          patch,
			score:          gres.Score,
			runtime:        gres.Runtime,
			profileSummary: gres.ProfileSummary,
			passed:         gres.Accepted,
			output:         gres.Output,
			errMsg:         gres.Error,
		}
		recordAttempt(attempt)
		if round == 2 {
			cp := attempt
			r2Attempt = &cp
		}
		if gres.Accepted {
			accepted.Add(1)
			stall.RecordProgress(synthID)
			if gres.Score >= 1.0 {
				break
			}
		} else {
			rejected.Add(1)
			stall.RecordError(synthID, gres.Error)
		}
	}

	// Profile-guided spec-synth-r3 on optimization tasks when Rounds == 2,
	// Round 2 succeeded (passing w-equiv + gate with score < 1.0), and at least
	// 100s wall budget remains. Adopted strictly iff it passes w-equiv AND is
	// strictly faster than the best candidate so far.
	if isOpt && rounds == 2 && r2Attempt != nil && r2Attempt.passed && r2Attempt.score < 1.0 && ctx.Err() == nil {
		if exceeded, _ := budget.Exceeded(); !exceeded && pb.enabled && pb.remaining(time.Now()) >= minOptSynthR3Remaining {
			o.runOptFocusedRound3(ctx, b, g, budget, stall, boardURL, liveBoardURL, token, origSHA, origTestFiles, equivTestContent, *r2Attempt, attempts, &accepted, &rejected)
		}
	}

	res.Rejected = int(rejected.Load())
	if best, err := g.ApplyBest(ctx); err == nil {
		res.Success = true
		res.Merged = 1
		res.BestWorker = best.Worker
		res.BestScore = best.Score
		res.BestScoreSet = true
	} else {
		res.Error = err.Error()
	}
}

func topSpecAttempts(attempts []specAttempt, k int) []specAttempt {
	var valid []specAttempt
	for _, a := range attempts {
		if strings.TrimSpace(a.patch) != "" {
			valid = append(valid, a)
		}
	}
	sort.SliceStable(valid, func(i, j int) bool {
		if valid[i].passed != valid[j].passed {
			return valid[i].passed
		}
		if valid[i].score != valid[j].score {
			return valid[i].score > valid[j].score
		}
		return len(valid[i].output)+len(valid[i].errMsg) < len(valid[j].output)+len(valid[j].errMsg)
	})
	if len(valid) > k {
		valid = valid[:k]
	}
	return valid
}

func (o *Orchestrator) runOptFocusedRound3(
	ctx context.Context,
	b board.Store,
	g *gate.Gate,
	budget *BudgetTracker,
	stall *StallDetector,
	boardURL, liveBoardURL, token string,
	origSHA string,
	origTestFiles map[string]struct{},
	equivTestContent string,
	r2 specAttempt,
	attempts []specAttempt,
	accepted, rejected *atomic.Int64,
) {
	const synthID = "spec-synth-r3"
	bestBefore := g.Best()
	var bestAttempt *specAttempt
	if bestBefore != nil {
		for i := range attempts {
			if attempts[i].worker == bestBefore.Worker && attempts[i].passed {
				cp := attempts[i]
				bestAttempt = &cp
				break
			}
		}
	}

	r2Label := fmt.Sprintf("score=%.4f", r2.score)
	if r2.runtime > 0 {
		r2Label = gate.FormatRuntime(r2.runtime)
	}
	postBoardFinding(ctx, b, fmt.Sprintf("launching profile-guided %s (Round 2 reached %s)", synthID, r2Label))

	wt, err := createWorktree(ctx, o.cfg.RepoDir, origSHA)
	if err != nil {
		return
	}
	synthStarter := FormatLocalizedFiles(wt, nil, defaultLocalizedInlineBytes)
	synthPrompt := buildOptRound3Prompt(o.cfg.Prompt, synthStarter, r2, bestAttempt, equivTestContent)
	synthAgent := o.agentForRole("integrator")
	synthModel := o.modelForIntegrator(o.cfg.ModelWorker)
	wres, err := o.cfg.Backend.RunWorker(ctx, WorkerTask{
		WorkerID:       synthID,
		Role:           "speculative",
		Agent:          synthAgent,
		Prompt:         synthPrompt,
		WorkDir:        wt,
		BaseSHA:        origSHA,
		BoardURL:       boardURL,
		LiveBoardURL:   liveBoardURL,
		Token:          token,
		Model:          synthModel,
		FallbackModels: o.fallbackModelsFor(synthModel),
		Temperature:    o.cfg.Temperature,
		ThinkingBudget: o.cfg.ThinkingBudget,
		ThinkingLevel:  o.thinkingLevelForRole("integrator"),
		MaxTurns:       o.maxTurnsForRole("speculative"),
	})
	budget.AddWorkerResult(synthID, o.costModelHint(synthModel, synthAgent), wres)
	var patch string
	salvaged := err != nil && strings.TrimSpace(wres.Patch) != ""
	if salvaged {
		patch = wres.Patch
	} else if err == nil && !wres.Submitted {
		patch = wres.Patch
		if patch == "" {
			patch, _ = gate.CaptureDiff(ctx, wt)
		}
	}
	removeWorktree(o.cfg.RepoDir, wt)
	if err != nil && !salvaged {
		rejected.Add(1)
		stall.RecordError(synthID, err.Error())
		return
	}
	if salvaged {
		postBoardFinding(ctx, b, fmt.Sprintf("salvaged partial diff from %s (%d bytes) after: %s", synthID, len(patch), truncateError(err.Error(), 160)))
	}
	if wres.Submitted {
		accepted.Add(1)
		stall.RecordProgress(synthID)
		return
	}
	if strings.TrimSpace(patch) == "" {
		return
	}
	if equivTestContent != "" {
		eqOK, eqOut, eqErr := o.checkSpecEquivalence(ctx, origSHA, origTestFiles, patch, equivTestContent)
		if !eqOK {
			rejected.Add(1)
			stall.RecordError(synthID, eqErr)
			postBoardFinding(ctx, b, fmt.Sprintf("speculative equivalence FAIL from %s: %s\n%s", synthID, eqErr, truncateError(eqOut, 2048)))
			return
		}
	}

	// Priority: -1 ensures ties never displace Round 1/2; Round 3 is adopted
	// strictly iff its verified score/runtime beats the prior best.
	gres := g.Submit(ctx, gate.Submission{
		Worker:   synthID,
		BaseSHA:  origSHA,
		Patch:    patch,
		Summary:  wres.Summary,
		Priority: -1,
	})
	if !gres.Accepted {
		rejected.Add(1)
		stall.RecordError(synthID, gres.Error)
		return
	}
	bestAfter := g.Best()
	if bestAfter != nil && bestAfter.Worker == synthID {
		accepted.Add(1)
		stall.RecordProgress(synthID)
		r3Label := fmt.Sprintf("score=%.4f", gres.Score)
		if gres.Runtime > 0 {
			r3Label = gate.FormatRuntime(gres.Runtime)
		}
		prevLabel := r2Label
		if bestBefore != nil {
			if bestBefore.Runtime > 0 {
				prevLabel = gate.FormatRuntime(bestBefore.Runtime)
			} else {
				prevLabel = fmt.Sprintf("score=%.4f", bestBefore.Score)
			}
		}
		postBoardFinding(ctx, b, fmt.Sprintf("%s adopted (strictly faster: %s -> %s)", synthID, prevLabel, r3Label))
	} else {
		prevWorker := r2.worker
		if bestBefore != nil {
			prevWorker = bestBefore.Worker
		}
		r3Label := fmt.Sprintf("score=%.4f", gres.Score)
		if gres.Runtime > 0 {
			r3Label = gate.FormatRuntime(gres.Runtime)
		}
		postBoardFinding(ctx, b, fmt.Sprintf("%s not adopted (not strictly faster than %s; r3=%s)", synthID, prevWorker, r3Label))
	}
}

func buildOptRound3Prompt(rootPrompt, starterSection string, r2 specAttempt, bestBefore *specAttempt, equivTestContent string) string {
	var sb strings.Builder
	sb.WriteString(rootPrompt)
	fmt.Fprintf(&sb, "\n\n%s\n", InPlaceEditRule)
	if starterSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", starterSection)
	}
	r2Label := fmt.Sprintf("score=%.4f", r2.score)
	if r2.runtime > 0 {
		r2Label = gate.FormatRuntime(r2.runtime)
	}
	fmt.Fprintf(&sb, "\nRound 3 focused optimization (spec-synth-r3): Round 2 reached %s; eliminate the top remaining CPU/alloc bottleneck in the fresh pprof profile while keeping w-equiv green!\n", r2Label)
	if bestBefore != nil && bestBefore.worker != r2.worker && bestBefore.runtime > 0 && (r2.runtime == 0 || bestBefore.runtime < r2.runtime) {
		fmt.Fprintf(&sb, "Current fastest passing baseline is %s (%s); Round 3 will only be adopted if it passes w-equiv AND is strictly faster.\n", bestBefore.worker, gate.FormatRuntime(bestBefore.runtime))
	} else {
		sb.WriteString("Round 3 will only be adopted if it passes w-equiv AND is strictly faster than Round 2.\n")
	}
	sb.WriteString("Use read_files selectively on the target .go files you need, apply surgical patch_file edits (do not rewrite untouched files in full), and run focused profiling/benchmark iterations before calling done.\n")
	sb.WriteString(optimizationBenchmarkHint + "\n")
	if strings.TrimSpace(equivTestContent) != "" {
		fmt.Fprintf(&sb, "\nDifferential equivalence oracle (%s): your candidate MUST pass every edge case (empty filters \"\", empty ranges, half-open boundaries, input slice immutability, concurrent -race, exact reference agreement) under `go test -race -timeout 30s ./...` before it will be scored or accepted:\n```go\n%s\n```\n", contractTestFilename, truncateHeadTailError(equivTestContent, maxEquivSynthSnippetBytes))
	}
	r2Status := "PASS"
	if r2.runtime > 0 {
		r2Status = "PASS in " + gate.FormatRuntime(r2.runtime)
	}
	fmt.Fprintf(&sb, "\n### Round 2 baseline (%s, %s, score=%.4f)\n", r2.worker, r2Status, r2.score)
	if ps := strings.TrimSpace(r2.profileSummary); ps != "" {
		sb.WriteString("Fresh Round 2 pprof & benchmark summary:\n```\n")
		sb.WriteString(truncateError(ps, 2048))
		sb.WriteString("\n```\n")
	}
	sb.WriteString("Round 2 diff:\n```diff\n")
	sb.WriteString(truncateError(r2.patch, 24*1024))
	sb.WriteString("\n```\n")
	if bestBefore != nil && bestBefore.worker != r2.worker && strings.TrimSpace(bestBefore.patch) != "" {
		bestStatus := "PASS"
		if bestBefore.runtime > 0 {
			bestStatus = "PASS in " + gate.FormatRuntime(bestBefore.runtime)
		}
		fmt.Fprintf(&sb, "\n### Faster prior candidate (%s, %s, score=%.4f)\n", bestBefore.worker, bestStatus, bestBefore.score)
		if ps := strings.TrimSpace(bestBefore.profileSummary); ps != "" {
			sb.WriteString("Profile & benchmark summary:\n```\n")
			sb.WriteString(truncateError(ps, 2048))
			sb.WriteString("\n```\n")
		}
		sb.WriteString("Diff:\n```diff\n")
		sb.WriteString(truncateError(bestBefore.patch, 12*1024))
		sb.WriteString("\n```\n")
	}
	return sb.String()
}

func buildSynthesisPrompt(rootPrompt, starterSection string, round int, top []specAttempt, isOpt, testFreeDebug bool, equivTestContent string) string {
	var sb strings.Builder
	sb.WriteString(rootPrompt)
	fmt.Fprintf(&sb, "\n\n%s\n", InPlaceEditRule)
	if starterSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", starterSection)
	}
	if isOpt {
		var timings []string
		for _, a := range top {
			if a.passed && a.runtime > 0 {
				timings = append(timings, fmt.Sprintf("%s: PASS in %s", a.worker, gate.FormatRuntime(a.runtime)))
			}
		}
		if len(timings) > 0 {
			fmt.Fprintf(&sb, "\nRound %d synthesis (optimization; %s). ", round, strings.Join(timings, "; "))
		} else {
			fmt.Fprintf(&sb, "\nRound %d synthesis (optimization): previous attempts did not reach SCORE >= 1.0. ", round)
		}
		sb.WriteString("Combine the fastest algorithms, data structures, and parallelism from the top attempts below, use the benchmark/profile hotspots to eliminate remaining CPU and allocation bottlenecks, and optimize further.\n")
		sb.WriteString("Use read_files selectively on the target .go files you need, apply surgical patch_file edits (do not rewrite untouched files in full), and run focused profiling/benchmark iterations before calling done.\n")
		sb.WriteString(optimizationBenchmarkHint + "\n")
		if strings.TrimSpace(equivTestContent) != "" {
			fmt.Fprintf(&sb, "\nDifferential equivalence oracle (%s): your candidate MUST pass every edge case (empty filters \"\", empty ranges, half-open boundaries, input slice immutability, concurrent -race, exact reference agreement) under `go test -race -timeout 30s ./...` before it will be scored or accepted:\n```go\n%s\n```\n", contractTestFilename, truncateHeadTailError(equivTestContent, maxEquivSynthSnippetBytes))
		}
	} else if testFreeDebug {
		fmt.Fprintf(&sb, "\nRound %d synthesis (test-free debug): this repository has no starter tests, so each Round 1 persona audited a different bug class. ", round)
		sb.WriteString("Inspect ALL Round 1 diffs below, synthesize the UNION of every valid bug fix (deadlocks/lock ordering, data races, channel/goroutine leaks, ring-buffer/condvar/TTL/dedup invariants), write a thorough temporary -race test suite covering every requirement in PROMPT.md, run `go test -race -timeout 30s ./...` until every test passes cleanly, and call done.\n")
	} else {
		fmt.Fprintf(&sb, "\nRound %d synthesis: previous attempts did not reach SCORE >= 1.0. ", round)
		sb.WriteString("Combine the best parts of the top attempts below and fix all remaining verifier errors.\n")
	}
	for i, a := range top {
		status := "FAIL"
		if a.passed {
			status = "PASS"
			if a.runtime > 0 {
				status = "PASS in " + gate.FormatRuntime(a.runtime)
			}
		}
		fmt.Fprintf(&sb, "\n### Attempt %d (%s, %s, score=%.4f)\n", i+1, a.worker, status, a.score)
		if ps := strings.TrimSpace(a.profileSummary); ps != "" {
			sb.WriteString("Profile & benchmark summary:\n```\n")
			sb.WriteString(truncateError(ps, 2048))
			sb.WriteString("\n```\n")
		}
		sb.WriteString("Diff:\n```diff\n")
		sb.WriteString(truncateError(a.patch, 12*1024))
		sb.WriteString("\n```\n")
		feedback := strings.TrimSpace(a.errMsg + "\n" + a.output)
		if feedback != "" {
			sb.WriteString("Verifier output:\n```\n")
			sb.WriteString(truncateError(feedback, 4*1024))
			sb.WriteString("\n```\n")
		}
	}
	return sb.String()
}

func buildCollabPrompt(spec SubtaskSpec, rootPrompt, starterSection, feedback string, deferVerify, withLiveBoard bool) string {
	var sb strings.Builder
	if spec.Prompt != "" {
		sb.WriteString(spec.Prompt)
	} else {
		sb.WriteString(rootPrompt)
	}
	if deferVerify {
		if hasSubdirOwnedPath(spec.OwnedPaths) {
			fmt.Fprintf(&sb, "\n\n%s", parallelPackageEditRule)
		} else {
			fmt.Fprintf(&sb, "\n\n%s", parallelWaveEditRule)
		}
	} else {
		fmt.Fprintf(&sb, "\n\n%s", InPlaceEditRule)
	}
	if withLiveBoard {
		fmt.Fprintf(&sb, "\n\n%s", liveBoardWorkerPromptHint)
	}
	if starterSection != "" {
		fmt.Fprintf(&sb, "\n\n%s", starterSection)
	}
	if len(spec.OwnedPaths) > 0 {
		fmt.Fprintf(&sb, "\n\nAssigned file scope: %s. Edit ONLY these assigned files (do NOT modify files owned by other workers).", strings.Join(spec.OwnedPaths, ", "))
	}
	if feedback != "" {
		fmt.Fprintf(&sb, "\n\nPrevious submission was rejected with:\n%s\nPlease rebase mentally on the latest tree and fix.", feedback)
	}
	return sb.String()
}

func hasSubdirOwnedPath(paths []string) bool {
	for _, p := range paths {
		if strings.Contains(filepath.ToSlash(p), "/") {
			return true
		}
	}
	return false
}

func hasMissingOwnedFiles(items []incompleteSubtask) bool {
	for _, it := range items {
		if len(it.Spec.OwnedPaths) > 0 {
			return true
		}
	}
	return false
}

func formatIncompleteSubtasks(items []incompleteSubtask) string {
	if len(items) == 0 {
		return ""
	}
	var sb strings.Builder
	sb.WriteString("Incomplete / missing subtasks (these workers failed or returned an empty patch; you MUST implement their missing files and contracts):\n")
	for _, it := range items {
		files := strings.Join(it.Spec.OwnedPaths, ", ")
		if files == "" {
			files = "(unspecified files)"
		}
		fmt.Fprintf(&sb, "- %s [files: %s]", it.Spec.WorkerID, files)
		if reason := strings.TrimSpace(it.Reason); reason != "" {
			fmt.Fprintf(&sb, " (failure: %s)", truncateError(reason, 200))
		}
		sb.WriteByte('\n')
		if c := strings.TrimSpace(it.Spec.Contract); c != "" {
			fmt.Fprintf(&sb, "  Contract: %s\n", c)
		}
	}
	return strings.TrimRight(sb.String(), "\n")
}

const (
	maxInlineStarterBytes       = 64 * 1024
	defaultLocalizedInlineBytes = 16 * 1024
	maxLocalizedInventoryBytes  = 4 * 1024
)

// FormatLocalizedFiles returns a compact repository file inventory using the
// exact "Existing starter files" header (so fastagent does not re-inline the
// entire repo) and inlines ONLY files matching culpritFiles up to
// maxInlineBytes (default 16 KB). Test files (*_test.go) are skipped unless
// explicitly named in culpritFiles. When culpritFiles is empty, only the file
// list and byte sizes (<4 KB) are emitted so the worker reads selectively.
func FormatLocalizedFiles(repoDir string, culpritFiles []string, maxInlineBytes int) string {
	if repoDir == "" {
		return ""
	}
	if maxInlineBytes <= 0 {
		maxInlineBytes = defaultLocalizedInlineBytes
	}

	type repoFileInfo struct {
		rel  string
		size int64
	}
	var files []repoFileInfo
	byRel := make(map[string]repoFileInfo)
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
		rel, rerr := filepath.Rel(repoDir, p)
		if rerr != nil {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		norm := filepath.ToSlash(rel)
		entry := repoFileInfo{rel: norm, size: info.Size()}
		files = append(files, entry)
		byRel[norm] = entry
		return nil
	})
	if len(files) == 0 {
		return ""
	}
	sort.Slice(files, func(i, j int) bool { return files[i].rel < files[j].rel })

	var sb strings.Builder
	sb.WriteString("Existing starter files in /workspace:\n")
	omittedInventory := 0
	for i, f := range files {
		line := fmt.Sprintf("- /workspace/%s (%d bytes)\n", f.rel, f.size)
		if sb.Len()+len(line)+64 > maxLocalizedInventoryBytes {
			omittedInventory = len(files) - i
			break
		}
		sb.WriteString(line)
	}
	if omittedInventory > 0 {
		fmt.Fprintf(&sb, "- ... (%d more files; use list_files if needed)\n", omittedInventory)
	}

	type inlineEntry struct {
		rel     string
		content string
	}
	var (
		inlined    []inlineEntry
		totalBytes int
		seenCulpr  = make(map[string]struct{}, len(culpritFiles))
	)
	for _, raw := range culpritFiles {
		trimmed := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
		trimmed = strings.TrimPrefix(trimmed, "/workspace/")
		norm := normalizeRepoPath(trimmed)
		if norm == "" || norm == "PROMPT.md" {
			continue
		}
		if _, dup := seenCulpr[norm]; dup {
			continue
		}
		seenCulpr[norm] = struct{}{}
		if _, exists := byRel[norm]; !exists {
			continue
		}
		data, rerr := os.ReadFile(filepath.Join(repoDir, filepath.FromSlash(norm)))
		if rerr != nil || bytes.IndexByte(data, 0) != -1 {
			continue
		}
		if totalBytes+len(data) > maxInlineBytes {
			continue
		}
		totalBytes += len(data)
		inlined = append(inlined, inlineEntry{rel: norm, content: string(data)})
	}

	if len(inlined) > 0 {
		sb.WriteString("\nLocalized culprit file contents (only culprit files inlined below; use read_files selectively for any other file):\n")
		for _, e := range inlined {
			lang := codeFenceLang(e.rel)
			fmt.Fprintf(&sb, "\n### /workspace/%s\n```%s\n%s", e.rel, lang, e.content)
			if !strings.HasSuffix(e.content, "\n") {
				sb.WriteByte('\n')
			}
			sb.WriteString("```\n")
		}
	} else {
		sb.WriteString("\n(File contents omitted to keep prompt compact; call read_files selectively on only the file(s) you need to inspect.)\n")
	}
	return strings.TrimRight(sb.String(), "\n")
}

// FormatStarterFiles returns a sorted listing of existing starter files under
// repoDir formatted as /workspace/<rel> paths for inclusion in worker prompts.
// When the combined size of non-hidden starter files (excluding PROMPT.md) is
// at most 64 KB and none are binary, their full contents are inlined so workers
// can skip the initial list_files/read_files round-trip.
func FormatStarterFiles(repoDir string) string {
	if repoDir == "" {
		return ""
	}
	var files []string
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
		rel, rerr := filepath.Rel(repoDir, p)
		if rerr != nil {
			return nil
		}
		files = append(files, filepath.ToSlash(rel))
		return nil
	})
	if len(files) == 0 {
		return ""
	}
	sort.Strings(files)

	type inlineEntry struct {
		rel     string
		content string
	}
	var (
		inlined    []inlineEntry
		totalBytes int
		canInline  = true
	)
	for _, f := range files {
		if f == "PROMPT.md" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(repoDir, filepath.FromSlash(f)))
		if err != nil || bytes.IndexByte(data, 0) != -1 {
			canInline = false
			break
		}
		totalBytes += len(data)
		if totalBytes > maxInlineStarterBytes {
			canInline = false
			break
		}
		inlined = append(inlined, inlineEntry{rel: f, content: string(data)})
	}

	var sb strings.Builder
	sb.WriteString("Existing starter files in /workspace:\n")
	for _, f := range files {
		sb.WriteString("- /workspace/")
		sb.WriteString(f)
		sb.WriteByte('\n')
	}
	if canInline && len(inlined) > 0 {
		sb.WriteString("\nStarter file contents (all inlined below; do not call list_files or read_files on them before editing):\n")
		for _, e := range inlined {
			lang := codeFenceLang(e.rel)
			fmt.Fprintf(&sb, "\n### /workspace/%s\n```%s\n%s", e.rel, lang, e.content)
			if !strings.HasSuffix(e.content, "\n") {
				sb.WriteByte('\n')
			}
			sb.WriteString("```\n")
		}
	}
	return strings.TrimRight(sb.String(), "\n")
}

func codeFenceLang(path string) string {
	switch filepath.Ext(path) {
	case ".go":
		return "go"
	case ".mod":
		return "gomod"
	case ".json":
		return "json"
	case ".yaml", ".yml":
		return "yaml"
	case ".md":
		return "markdown"
	case ".sh":
		return "sh"
	default:
		return ""
	}
}

func listRepoFiles(repoDir string) []string {
	var files []string
	_ = filepath.WalkDir(repoDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "verify" || name == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(repoDir, p)
		if err != nil {
			return nil
		}
		if strings.HasSuffix(rel, ".go") && !strings.HasSuffix(rel, "_test.go") {
			files = append(files, filepath.ToSlash(rel))
		}
		return nil
	})
	sort.Strings(files)
	return files
}

func decomposeFiles(repoDir, prompt string, maxWorkers int) []SubtaskSpec {
	files := listRepoFiles(repoDir)
	if len(files) == 0 {
		return nil
	}
	n := min(len(files), maxWorkers)
	buckets := make([][]string, n)
	for i, f := range files {
		buckets[i%n] = append(buckets[i%n], f)
	}
	out := make([]SubtaskSpec, n)
	for i, paths := range buckets {
		out[i] = SubtaskSpec{
			WorkerID:   fmt.Sprintf("worker-%d", i+1),
			Prompt:     prompt,
			OwnedPaths: paths,
		}
	}
	return out
}

func createWorktree(ctx context.Context, repoDir, sha string) (string, error) {
	return gate.CreateWorktree(ctx, repoDir, sha)
}

func resetWorktree(ctx context.Context, wt, sha string) error {
	if out, err := exec.CommandContext(ctx, "git", "-C", wt, "reset", "--hard", sha).CombinedOutput(); err != nil {
		return fmt.Errorf("git reset: %v (%s)", err, string(out))
	}
	if out, err := exec.CommandContext(ctx, "git", "-C", wt, "clean", "-fd").CombinedOutput(); err != nil {
		return fmt.Errorf("git clean: %v (%s)", err, string(out))
	}
	return nil
}

func (o *Orchestrator) runWaveIntegrator(
	ctx context.Context,
	g *gate.Gate,
	budget *BudgetTracker,
	boardURL, liveBoardURL, token string,
	waveIdx int,
	verifyErr string,
	incomplete []incompleteSubtask,
) bool {
	baseSHA := g.BaseSHA()
	preBuilds, _ := g.CheckGoBuild(ctx)
	wt, err := createWorktree(ctx, o.cfg.RepoDir, baseSHA)
	if err != nil {
		return false
	}
	defer removeWorktree(o.cfg.RepoDir, wt)

	var basePatch string
	if baseSHA != g.OrigBaseSHA() {
		if p, perr := gitDiffBetween(ctx, o.cfg.RepoDir, g.OrigBaseSHA(), baseSHA); perr == nil {
			basePatch = p
		}
	}
	workerID := fmt.Sprintf("integrator-w%d", waveIdx)
	starterSection := FormatStarterFiles(wt)
	var pb strings.Builder
	pb.WriteString(o.cfg.Prompt)
	fmt.Fprintf(&pb, "\n\n%s\n", InPlaceEditRule)
	if incSection := formatIncompleteSubtasks(incomplete); incSection != "" {
		fmt.Fprintf(&pb, "\n%s\n", incSection)
	}
	if strings.TrimSpace(verifyErr) != "" {
		fmt.Fprintf(&pb, "\nParallel wave %d patches were merged, but verification failed:\n%s\n", waveIdx, truncateError(verifyErr, 4096))
	} else {
		fmt.Fprintf(&pb, "\nParallel wave %d completed with incomplete subtasks listed above.\n", waveIdx)
	}
	if len(incomplete) > 0 {
		pb.WriteString("\nWrite any missing files/contracts from the incomplete subtasks above AND fix all integration, compile, or test failures in place.\n")
	} else {
		pb.WriteString("\nFix only the integration, compile, or test failures in place.\n")
	}
	if starterSection != "" {
		fmt.Fprintf(&pb, "\n%s", starterSection)
	}
	prompt := pb.String()

	integAgent := o.agentForRole("integrator")
	integModel := o.modelForIntegrator(o.cfg.ModelWorker)
	wres, err := o.cfg.Backend.RunWorker(ctx, WorkerTask{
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
	if err != nil {
		return false
	}
	patch := wres.Patch
	if patch == "" {
		patch, err = gate.CaptureDiff(ctx, wt)
		if err != nil {
			return false
		}
	}
	if strings.TrimSpace(patch) == "" {
		return false
	}
	gres := g.Submit(ctx, gate.Submission{
		Worker:  workerID,
		BaseSHA: baseSHA,
		Patch:   patch,
		Summary: wres.Summary,
	})
	if !gres.Accepted {
		return false
	}
	// Strict monotonic compile-guard: never leave a non-compiling commit on
	// baseSHA when the prior baseSHA already compiled cleanly.
	if preBuilds {
		if postBuilds, _ := g.CheckGoBuild(ctx); !postBuilds {
			_ = g.ResetBase(context.WithoutCancel(ctx), baseSHA)
			return false
		}
	}
	return true
}

func summarizeWorkerErrors(ctx context.Context, budget *BudgetTracker, workerErr map[string]string) string {
	if len(workerErr) > 0 {
		ids := make([]string, 0, len(workerErr))
		for id := range workerErr {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		parts := make([]string, 0, len(ids))
		for _, id := range ids {
			parts = append(parts, fmt.Sprintf("%s: %s", id, workerErr[id]))
		}
		return truncateError(strings.Join(parts, "; "), 1024)
	}
	if exceeded, reason := budget.Exceeded(); exceeded {
		return "budget exceeded: " + reason
	}
	if ctx.Err() != nil {
		return ctx.Err().Error()
	}
	return "no worker patches were merged"
}

func truncateError(s string, maxLen int) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxLen || maxLen <= 0 {
		return s
	}
	return s[:maxLen] + "... (truncated)"
}

func removeWorktree(repoDir, wt string) {
	gate.RemoveWorktree(repoDir, wt)
}

func gitDiffBetween(ctx context.Context, repoDir, fromSHA, toSHA string) (string, error) {
	out, err := exec.CommandContext(ctx, "git", "-C", repoDir, "diff", fromSHA, toSHA).Output()
	if err != nil {
		return "", err
	}
	return string(out), nil
}

func isPlainGoTestVerify(cmd []string) bool {
	joined := strings.TrimSpace(strings.Join(cmd, " "))
	return strings.Contains(joined, "go test") && !strings.Contains(joined, "&&") && !strings.Contains(joined, ";") && !strings.Contains(joined, "|")
}

func randomToken() (string, error) {
	var buf [32]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}
