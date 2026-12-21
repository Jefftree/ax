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

// Command ax-swarm runs the modular swarm coordination server, the in-sandbox
// MCP tool bridge, or a full local swarm run compatible with bench/tier2.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/google/ax/internal/swarm/axbackend"
	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/fastagent"
	"github.com/google/ax/internal/swarm/gate"
	"github.com/google/ax/internal/swarm/mcp"
	"github.com/google/ax/internal/swarm/orchestrator"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch os.Args[1] {
	case "serve":
		err = runServe(ctx, os.Args[2:])
	case "mcp":
		err = runMCP(ctx, os.Args[2:])
	case "run":
		err = runSwarm(ctx, os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "ax-swarm %s: %v\n", os.Args[1], err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: ax-swarm <serve|mcp|run> [flags]")
}

func runServe(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	listen := fs.String("listen", "127.0.0.1:0", "listen address")
	repoDir := fs.String("repo", ".", "git repository directory")
	mode := fs.String("mode", string(gate.ModeCollaborative), "gate mode: collaborative or speculative")
	verifyCmd := fs.String("verify", "", "verify command (executed via bash -c)")
	fastCheck := fs.String("fast-check", "", "optional fast pre-check command (executed via bash -c)")
	tokenEnv := fs.String("token-env", "AX_SWARM_TOKEN", "env var holding bearer token")
	tokenFile := fs.String("token-file", "", "file holding bearer token")
	postgresURL := fs.String("postgres-url", "", "optional PostgreSQL URL for persistent board store")
	swarmID := fs.String("swarm-id", "default", "swarm namespace in PostgreSQL")
	if err := fs.Parse(args); err != nil {
		return err
	}

	token, err := mcp.LoadToken(*tokenEnv, *tokenFile)
	if err != nil {
		var buf [32]byte
		if _, rerr := rand.Read(buf[:]); rerr != nil {
			return rerr
		}
		token = hex.EncodeToString(buf[:])
		fmt.Fprintln(os.Stderr, "warning: no bearer token supplied; generated ephemeral token (set --token-env or --token-file to share with workers)")
	}

	var b board.Store
	if *postgresURL != "" {
		pool, err := pgxpool.New(ctx, *postgresURL)
		if err != nil {
			return err
		}
		defer pool.Close()
		b, err = board.NewPostgresStore(ctx, pool, *swarmID)
		if err != nil {
			return err
		}
	} else {
		b = board.NewMemoryStore()
	}
	defer b.Close()

	g, err := gate.New(ctx, gate.Config{
		RepoDir:   *repoDir,
		Mode:      gate.Mode(*mode),
		FastCheck: shellArgv(*fastCheck),
		VerifyCmd: shellArgv(*verifyCmd),
		Board:     b,
	})
	if err != nil {
		return err
	}

	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: mcp.NewHTTPServer(b, g, token, nil)}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()
	fmt.Fprintf(os.Stdout, "http://%s\n", ln.Addr().String())
	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func runMCP(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("mcp", flag.ExitOnError)
	serverURL := fs.String("url", os.Getenv("AX_SWARM_URL"), "swarm HTTP server URL")
	worker := fs.String("worker", os.Getenv("AX_SWARM_WORKER"), "worker identifier")
	workDir := fs.String("workdir", defaultEnv("AX_SWARM_WORKDIR", "."), "worker git repository directory")
	tokenEnv := fs.String("token-env", "AX_SWARM_TOKEN", "env var holding bearer token")
	tokenFile := fs.String("token-file", "", "file holding bearer token")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *serverURL == "" {
		return fmt.Errorf("--url or AX_SWARM_URL is required")
	}
	if *worker == "" {
		return fmt.Errorf("--worker or AX_SWARM_WORKER is required")
	}
	token, err := mcp.LoadToken(*tokenEnv, *tokenFile)
	if err != nil {
		return err
	}
	client := mcp.NewClient(*serverURL, token, *worker)
	srv := mcp.NewServer(client, *workDir)
	return srv.ServeStdio(ctx, os.Stdin, os.Stdout)
}

func runSwarm(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	taskDir := fs.String("task-dir", defaultEnv("WORKDIR", "."), "target repository or Tier 2 task directory")
	promptPath := fs.String("prompt", os.Getenv("PROMPT"), "path to PROMPT.md (defaults to <task-dir>/PROMPT.md)")
	strategy := fs.String("strategy", string(orchestrator.StrategyAuto), "strategy: auto, smart, collab, speculative, tournament")
	mode := fs.String("mode", "", "execution mode: auto, smart, collab, speculative, tournament, single (overrides --strategy)")
	preferTournament := fs.Bool("prefer-tournament", false, "when --mode=auto, route non-single tasks to tournament instead of collab/speculative")
	preferFast := fs.Bool("prefer-fast", false, "when --mode=smart, route small single-package tasks to single instead of lightweight tournament")
	multiPkgCollab := fs.Bool("multipkg-collab", true, "when --mode=smart, route repos with 3+ decoupled sibling Go packages to package-scoped collab")
	workers := fs.Int("workers", 3, "number of parallel workers (defaults to 2 in tournament mode unless explicitly set)")
	maxRetries := fs.Int("max-retries", 1, "max retries per worker on gate rejection")
	backendKind := fs.String("backend", "subprocess", "worker backend: subprocess or ax")
	workerCmd := fs.String("worker-cmd", os.Getenv("AX_SWARM_WORKER_CMD"), "shell command to execute each worker (subprocess backend)")
	axServer := fs.String("ax-server", defaultEnv("AX_SERVER", "127.0.0.1:8080"), "ax-server gRPC address (ax backend)")
	atespace := fs.String("atespace", v1alpha1.DefaultAtespace, "AX atespace (ax backend)")
	gateway := fs.String("gateway", "gemini-gw", "AX egress gateway name (ax backend)")
	agentName := fs.String("agent", "agy", "agent harness name: agy, claude, codex, or fast (ax backend)")
	agentCoordinator := fs.String("agent-coordinator", "", "optional agent harness override for coordinator and spec auditor: fast, agy, claude, or codex")
	agentWorker := fs.String("agent-worker", "", "optional agent harness override for workers, test-writer, and speculative attempts: fast, agy, claude, or codex")
	agentIntegrator := fs.String("agent-integrator", "", "optional agent harness override for integrator and speculative synthesis turns: fast, agy, claude, or codex")
	escalationAgent := fs.String("escalation-agent", "", "optional agent harness override for failure-aware synth-escalate pass: fast, agy, claude, or codex")
	builderAgentsFlag := fs.String("builder-agents", "", "optional comma-separated round-robin agent harnesses for parallel tournament/speculative builders (e.g. fast,agy)")
	modelName := fs.String("model", "", "optional model override (ax backend)")
	modelCoordinator := fs.String("model-coordinator", "", "optional model override for coordinator turns")
	modelWorker := fs.String("model-worker", "", "optional model override for worker and speculative turns")
	modelIntegrator := fs.String("model-integrator", "", "optional model override for integrator and synthesis turns")
	modelAuditor := fs.String("model-auditor", "", "optional model override for adversarial spec auditor (w-review)")
	escalationModel := fs.String("escalation-model", "", "optional heavyweight model override for failure-aware synth-escalate pass (also accepts <agent>/<model>)")
	builderModelsFlag := fs.String("builder-models", "", "optional comma-separated round-robin models for parallel tournament/speculative builders (e.g. gemini-3-flash-preview,gemini-4-neon)")
	temp := fs.Float64("temp", -1, "optional sampling temperature (<0 leaves backend/agent default)")
	thinkingBudget := fs.Int("thinking-budget", -2, "optional Gemini thinking budget (0 disables, -1 dynamic, -2 unset)")
	thinkingLevel := fs.String("thinking-level", "", "optional Gemini 3 thinking level: MINIMAL, LOW, MEDIUM, HIGH (overrides --thinking-budget)")
	thinkingLevelWorker := fs.String("thinking-level-worker", "", "optional Gemini 3 thinking level for parallel workers and test-writer (defaults to --thinking-level)")
	reqTimeout := fs.Duration("req-timeout", fastagent.DefaultRequestTimeout, "per-request total LLM HTTP timeout for fast agent workers")
	firstByteTimeout := fs.Duration("first-byte-timeout", 0, "first-byte SSE idle timeout waiting for chunk 1 on fast agent workers (0 = 60s for LOW/MINIMAL thinking, 90s otherwise)")
	chunkTimeout := fs.Duration("chunk-timeout", fastagent.DefaultChunkTimeout, "per-chunk SSE idle timeout for fast agent workers")
	maxTurns := fs.Int("max-turns", 0, "max LLM turns per worker (0 uses role defaults: 25 workers, 32 tournament builders, 3 coordinator, 30 integrator/single)")
	withTestWriter := fs.Bool("with-test-writer", true, "spawn a parallel test-writer worker in collab/tournament mode")
	withDualTestOracle := fs.Bool("dual-test-oracle", true, "run parallel functional (w-test-spec) and chaos/concurrency (w-test-chaos) test writers instead of a single w-test (defaults true in tournament)")
	withLiveOracleStream := fs.Bool("live-oracle-stream", true, "stream finished contract oracle tests into active tournament builders and short-circuit Phase 1 on first clean 100% pass")
	withSpecAuditor := fs.Bool("with-spec-auditor", true, "run a fast adversarial spec auditor (w-review) after contract tests pass")
	stopOnFirstPass := fs.Bool("stop-on-first-pass", true, "cancel remaining speculative workers as soon as one passes with SCORE >= 1.0")
	rounds := fs.Int("rounds", 1, "speculative rounds (>1 runs cross-branch synthesis on top 2 attempts when SCORE < 1.0)")
	autoSingleThreshold := fs.Int("auto-single-threshold", 0, "when --mode=auto and total starter .go bytes <= threshold (and <=6 files), route directly to single (0 disables)")
	image := fs.String("image", os.Getenv("AX_UNIHARNESS_IMAGE"), "digest-pinned container image for creating cached workspaces (ax backend)")
	workspaceName := fs.String("workspace", "", "optional pre-created AX Workspace name (ax backend)")
	useFork := fs.Bool("fork", true, "spawn workers via ForkSession from a shared base session (ax backend)")
	fidelity := fs.String("fidelity", "memory", "snapshot fidelity: memory, rootfs, or volumes (ax backend)")
	idleGrace := fs.Int("idle-grace", 60, "session idle-suspend grace period in seconds (ax backend)")
	verifyCmd := fs.String("verify", "", "verify command (executed via bash -c; defaults to 'go test ./...' if go.mod exists)")
	fastCheck := fs.String("fast-check", "", "optional fast pre-check command (executed via bash -c)")
	maxTokens := fs.Int64("max-tokens", 0, "optional token budget (0 = unlimited)")
	budgetUSD := fs.Float64("budget-usd", 0, "optional hard cumulative USD cost cap (0 = unlimited)")
	timeout := fs.Duration("timeout", 15*time.Minute, "wall-clock timeout")
	wallBudget := fs.Duration("wall-budget", 0, "optional explicit wall-time budget for per-phase deadline partitioning (e.g. 460s; defaults to --timeout)")
	stragglerGrace := fs.Duration("straggler-grace", orchestrator.DefaultStragglerGrace, "grace period before cancelling straggler builders once quorum (>=2 patches + w-test) is reached in 3+ builder tournaments (0 disables)")
	liveBoardURL := fs.String("live-board-url", os.Getenv("AX_SWARM_LIVE_BOARD_URL"), "optional in-cluster live swarm board base URL passed to workers (e.g. http://ax-swarm-board.ax-system.svc.cluster.local:8090)")
	boardAdminURL := fs.String("board-admin-url", os.Getenv("AX_SWARM_BOARD_ADMIN_URL"), "optional local/admin URL for registering swarm boards (e.g. http://127.0.0.1:18090; defaults to --live-board-url)")
	boardAdminToken := fs.String("board-admin-token", os.Getenv("AX_SWARM_BOARD_ADMIN_TOKEN"), "optional admin bearer token for swarm board registration")
	if err := fs.Parse(args); err != nil {
		return err
	}

	effectiveMode := strings.ToLower(strings.TrimSpace(*mode))
	if effectiveMode == "" {
		effectiveMode = strings.ToLower(strings.TrimSpace(*strategy))
	}
	switch effectiveMode {
	case "auto", "smart", "collab", "speculative", "tournament", "single":
	default:
		return fmt.Errorf("unsupported mode %q (want auto, smart, collab, speculative, tournament, or single)", effectiveMode)
	}

	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})
	numWorkers := *workers
	if !visited["workers"] {
		switch {
		case effectiveMode == "smart":
			numWorkers = 0
		case effectiveMode == "tournament" || (effectiveMode == "auto" && *preferTournament):
			numWorkers = 2
		}
	}

	absDir, err := filepath.Abs(*taskDir)
	if err != nil {
		return err
	}
	pp := *promptPath
	if pp == "" {
		pp = filepath.Join(absDir, "PROMPT.md")
	}
	promptBytes, err := os.ReadFile(pp)
	if err != nil {
		return fmt.Errorf("read prompt %s: %w", pp, err)
	}

	defaultAgent, err := parseAgentFlag("--agent", *agentName, false)
	if err != nil {
		return err
	}
	coordAgent, err := parseAgentFlag("--agent-coordinator", *agentCoordinator, true)
	if err != nil {
		return err
	}
	if coordAgent == "" {
		coordAgent = defaultAgent
	}
	workerAgent, err := parseAgentFlag("--agent-worker", *agentWorker, true)
	if err != nil {
		return err
	}
	if workerAgent == "" {
		workerAgent = defaultAgent
	}
	integAgent, err := parseAgentFlag("--agent-integrator", *agentIntegrator, true)
	if err != nil {
		return err
	}
	if integAgent == "" {
		integAgent = defaultAgent
	}
	escAgent, err := parseAgentFlag("--escalation-agent", *escalationAgent, true)
	if err != nil {
		return err
	}
	if math.IsNaN(*budgetUSD) || math.IsInf(*budgetUSD, 0) || *budgetUSD < 0 {
		return errors.New("--budget-usd must be a finite non-negative number")
	}
	builderAgents, err := parseAgentListFlag("--builder-agents", *builderAgentsFlag)
	if err != nil {
		return err
	}
	builderModels := parseCSVList(*builderModelsFlag)

	var tempPtr *float64
	if *temp >= 0 {
		t := *temp
		tempPtr = &t
	}
	var thinkingBudgetPtr *int
	if *thinkingBudget != -2 {
		b := *thinkingBudget
		thinkingBudgetPtr = &b
	}
	coordModel := *modelCoordinator
	if coordModel == "" {
		coordModel = *modelName
	}
	workerModel := *modelWorker
	if workerModel == "" {
		workerModel = *modelName
	}
	if effectiveMode == "auto" && *autoSingleThreshold > 0 {
		if orchestrator.SelectStrategyWithThreshold(string(promptBytes), absDir, orchestrator.StrategyAuto, *autoSingleThreshold) == orchestrator.StrategySingle {
			effectiveMode = "single"
		}
	}
	var multiPkgCollabPtr *bool
	if visited["multipkg-collab"] {
		v := *multiPkgCollab
		multiPkgCollabPtr = &v
	}
	if effectiveMode == "smart" {
		plan := orchestrator.ClassifyRepoWithOptions(absDir, string(promptBytes), orchestrator.ClassifyOptions{
			PreferFast:     *preferFast,
			MultiPkgCollab: multiPkgCollabPtr,
			Model:          coordModel,
		})
		if plan.Strategy == orchestrator.StrategySingle {
			effectiveMode = "single"
			if strings.TrimSpace(*thinkingLevel) == "" && plan.ThinkingLevel != "" {
				*thinkingLevel = plan.ThinkingLevel
			}
		}
	}

	var backend orchestrator.WorkerBackend
	switch strings.ToLower(strings.TrimSpace(*backendKind)) {
	case "subprocess":
		backend = &orchestrator.SubprocessBackend{Command: *workerCmd}
	case "ax":
		parsedFidelity, ferr := axbackend.ParseSnapshotFidelity(*fidelity)
		if ferr != nil {
			return ferr
		}
		target := strings.TrimPrefix(*axServer, "http://")
		conn, derr := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if derr != nil {
			return fmt.Errorf("dial ax-server %s: %w", *axServer, derr)
		}
		defer conn.Close()
		var extraEnv map[string]string
		if *modelName != "" && defaultAgent == "agy" {
			extraEnv = map[string]string{"AGY_MODEL": *modelName}
		}
		axb, berr := axbackend.New(axbackend.Config{
			AXClient:            v1alpha1.NewAXClient(conn),
			AgentClient:         v1alpha1.NewAgentServiceClient(conn),
			Atespace:            *atespace,
			Gateway:             *gateway,
			Agent:               defaultAgent,
			Model:               *modelName,
			ModelCoordinator:    coordModel,
			ModelWorker:         workerModel,
			ModelIntegrator:     strings.TrimSpace(*modelIntegrator),
			ModelAuditor:        strings.TrimSpace(*modelAuditor),
			Temperature:         tempPtr,
			ThinkingBudget:      thinkingBudgetPtr,
			ThinkingLevel:       strings.TrimSpace(*thinkingLevel),
			ThinkingLevelWorker: strings.TrimSpace(*thinkingLevelWorker),
			RequestTimeout:      *reqTimeout,
			FirstByteTimeout:    *firstByteTimeout,
			ChunkTimeout:        *chunkTimeout,
			MaxTurns:            *maxTurns,
			Image:               *image,
			WorkspaceName:       *workspaceName,
			UseFork:             *useFork && effectiveMode != "single",
			SnapshotFidelity:    parsedFidelity,
			IdleGraceSeconds:    int32(*idleGrace),
			Env:                 extraEnv,
		})
		if berr != nil {
			return berr
		}
		defer func() {
			cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_ = axb.Close(cleanCtx)
		}()
		backend = axb
	default:
		return fmt.Errorf("unsupported backend %q (want subprocess or ax)", *backendKind)
	}

	if effectiveMode == "single" {
		runCtx := ctx
		if *timeout > 0 {
			var cancel context.CancelFunc
			runCtx, cancel = context.WithTimeout(ctx, *timeout)
			defer cancel()
		}
		singleMaxTurns := *maxTurns
		if singleMaxTurns <= 0 {
			singleMaxTurns = orchestrator.DefaultSingleMaxTurns
		}
		resJSON, werr := runSingleMode(runCtx, singleModeConfig{
			AbsDir:         absDir,
			Prompt:         string(promptBytes),
			Backend:        backend,
			Agent:          workerAgent,
			Model:          workerModel,
			Temperature:    tempPtr,
			ThinkingBudget: thinkingBudgetPtr,
			ThinkingLevel:  strings.TrimSpace(*thinkingLevel),
			MaxTurns:       singleMaxTurns,
			MaxRetries:     max(0, *maxRetries),
			MaxCostUSD:     *budgetUSD,
		})
		emitRunJSON(resJSON)
		if werr != nil {
			return fmt.Errorf("single worker failed: %w", werr)
		}
		return nil
	}

	vCmd := *verifyCmd
	if vCmd == "" {
		if _, err := os.Stat(filepath.Join(absDir, "go.mod")); err == nil {
			vCmd = "GOTOOLCHAIN=local go test ./..."
		}
	}

	// Tier 2 copies task fixtures into a plain directory without .git; initialize
	// a temporary baseline commit if needed and clean .git up on exit.
	cleanupGit, err := ensureGitRepo(ctx, absDir)
	if err != nil {
		return err
	}
	defer cleanupGit()

	stopFirst := *stopOnFirstPass
	var withTWPtr *bool
	if visited["with-test-writer"] || effectiveMode != "smart" {
		v := *withTestWriter
		withTWPtr = &v
	}
	var withDualOracle *bool
	if visited["dual-test-oracle"] {
		v := *withDualTestOracle
		withDualOracle = &v
	}
	var withLiveOracleStreamPtr *bool
	if visited["live-oracle-stream"] {
		v := *withLiveOracleStream
		withLiveOracleStreamPtr = &v
	}
	var withSAPtr *bool
	if visited["with-spec-auditor"] || effectiveMode != "smart" {
		v := *withSpecAuditor
		withSAPtr = &v
	}
	roundsVal := *rounds
	if effectiveMode == "smart" && !visited["rounds"] {
		roundsVal = 0
	}
	stragglerGraceVal := max(*stragglerGrace, 0)
	if effectiveMode == "smart" && !visited["straggler-grace"] {
		stragglerGraceVal = 0
	}
	orch, err := orchestrator.New(orchestrator.Config{
		RepoDir:              absDir,
		Prompt:               string(promptBytes),
		Strategy:             orchestrator.Strategy(effectiveMode),
		PreferTournament:     *preferTournament,
		PreferFast:           *preferFast,
		MultiPkgCollab:       multiPkgCollabPtr,
		Workers:              numWorkers,
		MaxRetries:           *maxRetries,
		FastCheck:            shellArgv(*fastCheck),
		VerifyCmd:            shellArgv(vCmd),
		VerifyTimeout:        2 * time.Minute,
		MaxTokens:            *maxTokens,
		MaxCostUSD:           *budgetUSD,
		MaxWallClock:         *timeout,
		WallBudget:           *wallBudget,
		StragglerGrace:       stragglerGraceVal,
		WithTestWriter:       withTWPtr,
		WithDualTestOracle:   withDualOracle,
		WithLiveOracleStream: withLiveOracleStreamPtr,
		WithSpecAuditor:      withSAPtr,
		StopOnFirstPass:      &stopFirst,
		Rounds:               roundsVal,
		AutoSingleThreshold:  *autoSingleThreshold,
		MaxTurns:             *maxTurns,
		AgentCoordinator:     coordAgent,
		AgentWorker:          workerAgent,
		AgentIntegrator:      integAgent,
		EscalationAgent:      escAgent,
		BuilderAgents:        builderAgents,
		ModelCoordinator:     coordModel,
		ModelWorker:          workerModel,
		ModelIntegrator:      strings.TrimSpace(*modelIntegrator),
		ModelAuditor:         strings.TrimSpace(*modelAuditor),
		EscalationModel:      strings.TrimSpace(*escalationModel),
		BuilderModels:        builderModels,
		Temperature:          tempPtr,
		ThinkingBudget:       thinkingBudgetPtr,
		ThinkingLevel:        strings.TrimSpace(*thinkingLevel),
		ThinkingLevelWorker:  strings.TrimSpace(*thinkingLevelWorker),
		LiveBoardURL:         strings.TrimSpace(*liveBoardURL),
		BoardAdminURL:        strings.TrimSpace(*boardAdminURL),
		BoardAdminToken:      strings.TrimSpace(*boardAdminToken),
		Backend:              backend,
	})
	if err != nil {
		return err
	}

	res := orch.Run(ctx)
	emitRunJSON(runJSON{
		Tokens:             res.TokensUsed,
		PromptTokens:       res.PromptTokens,
		OutputTokens:       res.OutputTokens,
		CachedTokens:       res.CachedTokens,
		ThoughtTokens:      res.ThoughtTokens,
		EstimatedCostUSD:   res.EstimatedCostUSD,
		Escalated:          res.Escalated,
		EscalationImproved: res.EscalationImproved,
		Error:              res.Error,
		Strategy:           string(res.Strategy),
		Merged:             res.Merged,
		CancelledSiblings:  res.CancelledSiblings,
	})
	if !res.Success {
		return fmt.Errorf("swarm did not succeed: %s", res.Error)
	}
	return nil
}

type singleModeConfig struct {
	AbsDir         string
	Prompt         string
	Backend        orchestrator.WorkerBackend
	Agent          string
	Model          string
	Temperature    *float64
	ThinkingBudget *int
	ThinkingLevel  string
	MaxTurns       int
	MaxRetries     int
	MaxCostUSD     float64
}

func runSingleMode(ctx context.Context, cfg singleModeConfig) (runJSON, error) {
	origTestFiles := gate.SnapshotTestFiles(cfg.AbsDir)
	origAPI := gate.SnapshotExportedAPI(cfg.AbsDir)
	basePrompt := cfg.Prompt + "\n\n" + orchestrator.InPlaceEditRule
	if starter := orchestrator.FormatStarterFiles(cfg.AbsDir); starter != "" {
		basePrompt += "\n\n" + starter
	}
	retries := max(0, cfg.MaxRetries)
	singleMaxTurns := cfg.MaxTurns
	if singleMaxTurns <= 0 {
		singleMaxTurns = orchestrator.DefaultSingleMaxTurns
	}

	var (
		totalTokens      int64
		promptTokens     int64
		outputTokens     int64
		cachedTokens     int64
		thoughtTokens    int64
		estimatedCostUSD float64
		feedback         string
		merged           int
		salvagedBackup   string
		errMsg           string
		werr             error
	)
	defer func() {
		if salvagedBackup != "" {
			_ = os.RemoveAll(salvagedBackup)
		}
	}()
	costModel := orchestrator.CostModelHint(cfg.Model, cfg.Agent)
	addTokens := func(wres orchestrator.WorkerResult) {
		totalTokens += wres.Tokens
		promptTokens += wres.PromptTokens
		outputTokens += wres.OutputTokens
		cachedTokens += wres.CachedTokens
		thoughtTokens += wres.ThoughtTokens
		estimatedCostUSD += orchestrator.EstimateWorkerResultCostUSD(costModel, wres)
	}

	for attempt := 0; attempt <= retries; attempt++ {
		if cfg.MaxCostUSD > 0 && estimatedCostUSD >= cfg.MaxCostUSD {
			errMsg = fmt.Sprintf("USD budget exceeded ($%.4f/$%.4f)", estimatedCostUSD, cfg.MaxCostUSD)
			werr = errors.New(errMsg)
			break
		}
		prompt := basePrompt
		if feedback != "" {
			prompt += "\n\nPrevious attempt was rejected:\n" + feedback + "\nPlease fix it in place."
		}
		var wres orchestrator.WorkerResult
		wres, werr = cfg.Backend.RunWorker(ctx, orchestrator.WorkerTask{
			WorkerID:       "single-1",
			Role:           "single",
			Agent:          cfg.Agent,
			Prompt:         prompt,
			WorkDir:        cfg.AbsDir,
			Attempt:        attempt,
			Feedback:       feedback,
			Model:          cfg.Model,
			Temperature:    cfg.Temperature,
			ThinkingBudget: cfg.ThinkingBudget,
			ThinkingLevel:  cfg.ThinkingLevel,
			MaxTurns:       singleMaxTurns,
		})
		addTokens(wres)
		errMsg = wres.Error
		if werr != nil {
			if errMsg == "" {
				errMsg = werr.Error()
			}
			if strings.TrimSpace(wres.Patch) != "" {
				if backupDir, ok := trySalvageSinglePatch(ctx, cfg.AbsDir, origAPI, cfg.Prompt, wres.Patch, true); ok {
					salvagedBackup = backupDir
					merged = 1
					errMsg = ""
					werr = nil
				}
			}
			break
		}
		if strings.TrimSpace(wres.Patch) == "" {
			merged = 1
			break
		}
		if verr := gate.ValidatePatchForRepo(wres.Patch, cfg.AbsDir); verr != nil {
			feedback = verr.Error()
			errMsg = verr.Error()
			werr = verr
			continue
		}
		if aerr := applyPatch(ctx, cfg.AbsDir, wres.Patch); aerr != nil {
			errMsg = aerr.Error()
			werr = aerr
		} else {
			merged = 1
		}
		break
	}

	// Enforce starter exported API contract once on the resulting workspace;
	// if drifted, run one targeted repair retry directly on the edited files.
	if werr == nil && merged == 1 && ctx.Err() == nil && (cfg.MaxCostUSD <= 0 || estimatedCostUSD < cfg.MaxCostUSD) {
		if violations := gate.CheckExportedAPIWithPrompt(origAPI, cfg.AbsDir, cfg.Prompt); len(violations) > 0 {
			driftMsg := gate.FormatAPIViolations(violations)
			repairPrompt := cfg.Prompt + "\n\n" + orchestrator.InPlaceEditRule +
				"\n\nExported API contract check failed on your changes:\n" + driftMsg +
				"\n\nRestore ONLY the exact starter exported signatures listed above (use unexported helpers if extra parameters are needed), verify `go build ./...`, and call done immediately."
			if curFiles := orchestrator.FormatStarterFiles(cfg.AbsDir); curFiles != "" {
				repairPrompt += "\n\n" + curFiles
			}
			repairTurns := min(singleMaxTurns, 10)
			rres, rerr := cfg.Backend.RunWorker(ctx, orchestrator.WorkerTask{
				WorkerID:       "single-api-repair",
				Role:           "single",
				Agent:          cfg.Agent,
				Prompt:         repairPrompt,
				WorkDir:        cfg.AbsDir,
				Attempt:        retries + 1,
				Feedback:       driftMsg,
				Model:          cfg.Model,
				Temperature:    cfg.Temperature,
				ThinkingBudget: cfg.ThinkingBudget,
				ThinkingLevel:  cfg.ThinkingLevel,
				MaxTurns:       repairTurns,
			})
			addTokens(rres)
			if rerr != nil {
				salvagedRepair := false
				if strings.TrimSpace(rres.Patch) != "" {
					if _, ok := trySalvageSinglePatch(ctx, cfg.AbsDir, origAPI, cfg.Prompt, rres.Patch, false); ok {
						salvagedRepair = true
					}
				}
				if salvagedRepair {
					errMsg = ""
					werr = nil
				} else {
					errMsg = rres.Error
					if errMsg == "" {
						errMsg = rerr.Error()
					}
					werr = rerr
				}
			} else if strings.TrimSpace(rres.Patch) != "" {
				if verr := gate.ValidatePatchForRepo(rres.Patch, cfg.AbsDir); verr != nil {
					errMsg = verr.Error()
					werr = verr
				} else if aerr := applyPatch(ctx, cfg.AbsDir, rres.Patch); aerr != nil {
					errMsg = aerr.Error()
					werr = aerr
				}
			}
			if werr == nil {
				if remaining := gate.CheckExportedAPIWithPrompt(origAPI, cfg.AbsDir, cfg.Prompt); len(remaining) > 0 {
					errMsg = gate.FormatAPIViolations(remaining)
					werr = fmt.Errorf("exported API drift remains after repair: %s", errMsg)
				}
			}
			if werr != nil && salvagedBackup != "" {
				_ = restoreSingleDir(salvagedBackup, cfg.AbsDir)
				merged = 0
			}
		}
	}

	_, _ = gate.StripNewTestFilesFromDir(cfg.AbsDir, origTestFiles)
	return runJSON{
		Tokens:           totalTokens,
		PromptTokens:     promptTokens,
		OutputTokens:     outputTokens,
		CachedTokens:     cachedTokens,
		ThoughtTokens:    thoughtTokens,
		EstimatedCostUSD: estimatedCostUSD,
		Error:            errMsg,
		Strategy:         "single",
		Merged:           merged,
	}, werr
}

type runJSON struct {
	Tokens             int64   `json:"tokens"`
	PromptTokens       int64   `json:"prompt_tokens,omitempty"`
	OutputTokens       int64   `json:"output_tokens,omitempty"`
	CachedTokens       int64   `json:"cached_tokens,omitempty"`
	ThoughtTokens      int64   `json:"thought_tokens,omitempty"`
	EstimatedCostUSD   float64 `json:"estimated_cost_usd,omitempty"`
	Escalated          bool    `json:"escalated,omitempty"`
	EscalationImproved bool    `json:"escalation_improved,omitempty"`
	Error              string  `json:"error,omitempty"`
	Strategy           string  `json:"strategy"`
	Merged             int     `json:"merged"`
	CancelledSiblings  int     `json:"cancelled_siblings"`
}

func emitRunJSON(resp runJSON) {
	// Emit Tier 2 runner's expected final JSON line: {"tokens": N, "error": "..."}.
	raw, _ := json.Marshal(resp)
	fmt.Println(string(raw))
	_ = os.Stdout.Sync()
}

func applyPatch(ctx context.Context, dir, patch string) error {
	cmd := exec.CommandContext(ctx, "git", "apply", "--whitespace=nowarn", "-")
	cmd.Dir = dir
	cmd.Stdin = strings.NewReader(patch)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("git apply: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// trySalvageSinglePatch validates and tests a non-empty salvaged partial patch
// in an isolated copy of dir: if it applies cleanly, compiles under
// `go build ./...`, and either introduces zero exported API violations or
// allowAPIDrift is true (so the caller can hand it to single-api-repair), it
// applies the patch to dir and returns true. When allowAPIDrift is true and
// drift exists, it returns a temporary backup directory so the caller can
// cleanly restore dir if repair fails.
func trySalvageSinglePatch(ctx context.Context, dir string, origAPI gate.OrigAPISnapshot, prompt, patch string, allowAPIDrift bool) (string, bool) {
	if strings.TrimSpace(patch) == "" {
		return "", false
	}
	if err := gate.ValidatePatchForRepo(patch, dir); err != nil {
		return "", false
	}
	salvageCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()

	tmpDir, err := os.MkdirTemp("", "ax-single-salvage-*")
	if err != nil {
		return "", false
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	if err := copySingleDir(dir, tmpDir); err != nil {
		return "", false
	}
	if err := applyPatch(salvageCtx, tmpDir, patch); err != nil {
		return "", false
	}
	if !checkSingleGoBuild(salvageCtx, tmpDir) {
		return "", false
	}
	hasDrift := len(gate.CheckExportedAPIWithPrompt(origAPI, tmpDir, prompt)) > 0
	if hasDrift && !allowAPIDrift {
		return "", false
	}
	var backupDir string
	if hasDrift {
		var berr error
		backupDir, berr = os.MkdirTemp("", "ax-single-backup-*")
		if berr != nil {
			return "", false
		}
		if err := copySingleDir(dir, backupDir); err != nil {
			_ = os.RemoveAll(backupDir)
			return "", false
		}
	}
	if err := applyPatch(salvageCtx, dir, patch); err != nil {
		if backupDir != "" {
			_ = os.RemoveAll(backupDir)
		}
		return "", false
	}
	return backupDir, true
}

func restoreSingleDir(backupDir, dst string) error {
	entries, err := os.ReadDir(dst)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if name == ".git" || name == ".ax" || name == ".uniharness" || name == "verify" {
			continue
		}
		_ = os.RemoveAll(filepath.Join(dst, name))
	}
	return copySingleDir(backupDir, dst)
}

func checkSingleGoBuild(ctx context.Context, dir string) bool {
	if _, err := os.Stat(filepath.Join(dir, "go.mod")); err != nil {
		return true
	}
	cmd := exec.CommandContext(ctx, "go", "build", "./...")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOTOOLCHAIN=local")
	return cmd.Run() == nil
}

func copySingleDir(src, dst string) error {
	return filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p == src {
			return nil
		}
		name := d.Name()
		if d.IsDir() {
			if name == ".git" || name == ".ax" || name == ".uniharness" || name == "verify" {
				return filepath.SkipDir
			}
			rel, rerr := filepath.Rel(src, p)
			if rerr != nil {
				return rerr
			}
			return os.MkdirAll(filepath.Join(dst, rel), 0o755)
		}
		rel, rerr := filepath.Rel(src, p)
		if rerr != nil {
			return rerr
		}
		data, rerr := os.ReadFile(p)
		if rerr != nil {
			return rerr
		}
		perm := fs.FileMode(0o644)
		if info, serr := d.Info(); serr == nil {
			perm = info.Mode().Perm()
		}
		return os.WriteFile(filepath.Join(dst, rel), data, perm)
	})
}

func ensureGitRepo(ctx context.Context, dir string) (func(), error) {
	if _, err := os.Stat(filepath.Join(dir, ".git")); err == nil {
		return func() {}, nil
	}
	steps := [][]string{
		{"init", "-b", "main"},
		{"config", "user.name", "ax-swarm"},
		{"config", "user.email", "ax-swarm@local"},
		{"add", "-A"},
		{"commit", "-m", "baseline"},
	}
	for _, args := range steps {
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			return nil, fmt.Errorf("git %v: %v (%s)", args, err, string(out))
		}
	}
	return func() { _ = os.RemoveAll(filepath.Join(dir, ".git")) }, nil
}

func shellArgv(cmd string) []string {
	if strings.TrimSpace(cmd) == "" {
		return nil
	}
	return []string{"bash", "-c", cmd}
}

func parseAgentFlag(flagName, raw string, allowEmpty bool) (string, error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" {
		if allowEmpty {
			return "", nil
		}
		return "", fmt.Errorf("%s is required (want fast, agy, claude, or codex)", flagName)
	}
	switch v {
	case "fast", "agy", "claude", "codex":
		return v, nil
	default:
		return "", fmt.Errorf("unsupported %s %q (want fast, agy, claude, or codex)", flagName, raw)
	}
}

func parseCSVList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if v := strings.TrimSpace(part); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func parseAgentListFlag(flagName, raw string) ([]string, error) {
	items := parseCSVList(raw)
	if len(items) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		a, err := parseAgentFlag(flagName, item, false)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, nil
}

func defaultEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
