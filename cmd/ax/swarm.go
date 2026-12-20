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

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/google/ax/client"
	"github.com/google/ax/internal/swarm/orchestrator"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"go.yaml.in/yaml/v4"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

const swarmUsage = `Usage:
  ax swarm <subcommand> [flags]

Manage and run server-side multi-agent swarms on ax-server.

Subcommands:
  plan [flags]            Preview AST-aware strategy routing, worker count, and cost estimate (zero network calls)
  run [flags]             Submit a swarm from a directory or --repo, stream events, apply/output diff, and emit JSON summary
  continue <id> [flags]   Continue a completed, failed, or cancelled swarm from its diff and board findings
  get <id>                Show detailed status and metrics for a swarm
  list [--state <state>]  List swarms in the active atespace
  watch <id>              Stream real-time events for a swarm until completion
  diff <id>               Fetch (or --apply <dir>) the verified unified diff for a swarm
  board <id>              Inspect a swarm's coordination board entries and active file claims
  metrics [<id>]          Show token, cache, USD cost, and outcome metrics for a swarm or the atespace
  cancel <id>             Cancel a pending or running swarm`

const swarmMaxMsgBytes = 32 * 1024 * 1024

func isSwarmHelpOrEmpty(args []string) (help bool, err error) {
	if len(args) == 0 {
		return true, errors.New("missing swarm subcommand")
	}
	switch args[0] {
	case "-h", "--help", "help":
		return true, nil
	case "plan", "run", "continue", "get", "list", "watch", "diff", "board", "metrics", "cancel":
		return false, nil
	default:
		return true, fmt.Errorf("unknown swarm subcommand %q", args[0])
	}
}

func getSwarmClient(serverURL string) (v1alpha1.SwarmServiceClient, *grpc.ClientConn, error) {
	dialOpts := append(activeTrace.dialOptions(),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(swarmMaxMsgBytes),
			grpc.MaxCallSendMsgSize(swarmMaxMsgBytes),
		),
	)
	_, conn, err := client.Dial(context.Background(), client.Options{ServerURL: serverURL}, dialOpts...)
	if err != nil {
		return nil, nil, err
	}
	return v1alpha1.NewSwarmServiceClient(conn), conn, nil
}

func runSwarmCmd(serverURL, atespace string, args []string) error {
	if help, err := isSwarmHelpOrEmpty(args); help || err != nil {
		fmt.Println(swarmUsage)
		return err
	}
	// `ax swarm plan` is strictly local static AST inspection with zero network calls.
	if args[0] == "plan" {
		return runSwarmPlan(args[1:], os.Stdout, os.Stderr)
	}

	sc, conn, err := getSwarmClient(serverURL)
	if err != nil {
		return err
	}
	defer conn.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	return executeSwarmSubcommand(ctx, sc, atespace, args[0], args[1:], os.Stdout, os.Stderr)
}

func executeSwarmSubcommand(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace, sub string, args []string, stdout, stderr io.Writer) error {
	switch sub {
	case "plan":
		return runSwarmPlan(args, stdout, stderr)
	case "run":
		return runSwarmRun(ctx, sc, atespace, args, stdout, stderr)
	case "continue":
		return runSwarmContinue(ctx, sc, atespace, args, stdout, stderr)
	case "get":
		return runSwarmGet(ctx, sc, atespace, args, stdout, stderr)
	case "list":
		return runSwarmList(ctx, sc, atespace, args, stdout, stderr)
	case "watch":
		return runSwarmWatch(ctx, sc, atespace, args, stdout, stderr)
	case "diff":
		return runSwarmDiff(ctx, sc, atespace, args, stdout, stderr)
	case "board":
		return runSwarmBoard(ctx, sc, atespace, args, stdout, stderr)
	case "metrics":
		return runSwarmMetrics(ctx, sc, atespace, args, stdout, stderr)
	case "cancel":
		return runSwarmCancel(ctx, sc, atespace, args, stdout, stderr)
	default:
		return fmt.Errorf("unknown swarm subcommand %q", sub)
	}
}

type swarmRunJSON struct {
	SwarmID            string  `json:"swarm_id,omitempty"`
	ParentSwarmID      string  `json:"parent_swarm_id,omitempty"`
	Tokens             int64   `json:"tokens"`
	PromptTokens       int64   `json:"prompt_tokens,omitempty"`
	OutputTokens       int64   `json:"output_tokens,omitempty"`
	CachedTokens       int64   `json:"cached_tokens,omitempty"`
	ThoughtTokens      int64   `json:"thought_tokens,omitempty"`
	NonCachedTokens    int64   `json:"non_cached_tokens,omitempty"`
	EstimatedCostUSD   float64 `json:"estimated_cost_usd,omitempty"`
	Escalated          bool    `json:"escalated,omitempty"`
	EscalationImproved bool    `json:"escalation_improved,omitempty"`
	Error              string  `json:"error,omitempty"`
	Strategy           string  `json:"strategy"`
	Merged             int     `json:"merged"`
	CancelledSiblings  int     `json:"cancelled_siblings"`
	BestScore          float64 `json:"best_score,omitempty"`
	State              string  `json:"state,omitempty"`
}

func runSwarmPlan(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ax swarm plan", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		dir            = fs.String("dir", ".", "target repository or task directory to analyze locally")
		promptText     = fs.String("prompt", "", "task prompt text (if empty, reads --prompt-file or <dir>/PROMPT.md when present)")
		promptFile     = fs.String("prompt-file", "", "optional path to prompt file")
		preferFast     = fs.Bool("prefer-fast", false, "route small single-package repos to single mode instead of lightweight tournament")
		multiPkgCollab = fs.Bool("multipkg-collab", true, "route repos with 3+ decoupled sibling Go packages to package-scoped collab")
		modelName      = fs.String("model", "", "optional model hint for USD cost estimation (defaults to Gemini Flash)")
		asJSON         = fs.Bool("json", false, "emit structured JSON output")
	)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}

	absDir, err := filepath.Abs(*dir)
	if err != nil {
		return err
	}
	info, err := os.Stat(absDir)
	if err != nil {
		return fmt.Errorf("stat %s: %w", absDir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", absDir)
	}

	prompt := strings.TrimSpace(*promptText)
	if prompt == "" {
		if pp := strings.TrimSpace(*promptFile); pp != "" {
			data, rerr := os.ReadFile(pp)
			if rerr != nil {
				return fmt.Errorf("read prompt file %s: %w", pp, rerr)
			}
			prompt = string(data)
		} else if data, rerr := os.ReadFile(filepath.Join(absDir, "PROMPT.md")); rerr == nil {
			prompt = string(data)
		}
	}

	var multiPkgCollabPtr *bool
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "multipkg-collab" {
			v := *multiPkgCollab
			multiPkgCollabPtr = &v
		}
	})
	plan := orchestrator.ClassifyRepoWithOptions(absDir, prompt, orchestrator.ClassifyOptions{
		PreferFast:     *preferFast,
		MultiPkgCollab: multiPkgCollabPtr,
		Model:          strings.TrimSpace(*modelName),
	})

	if *asJSON {
		raw, err := json.MarshalIndent(plan, "", "  ")
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintln(stdout, string(raw))
		return nil
	}

	tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintf(tw, "Directory:\t%s\n", absDir)
	_, _ = fmt.Fprintf(tw, "Strategy:\t%s\n", plan.Strategy)
	_, _ = fmt.Fprintf(tw, "Profile:\t%s\n", plan.Profile)
	_, _ = fmt.Fprintf(tw, "Workers:\t%d (rounds=%d", plan.Workers, plan.Rounds)
	if plan.PackageScoped {
		_, _ = fmt.Fprint(tw, ", package-scoped")
	}
	_, _ = fmt.Fprintln(tw, ")")
	if plan.ThinkingLevel != "" {
		_, _ = fmt.Fprintf(tw, "Thinking Level:\t%s\n", plan.ThinkingLevel)
	}
	_, _ = fmt.Fprintf(tw, "Oracles / Audit:\ttest-writer=%v dual-oracle=%v live-stream=%v auditor=%v equiv-oracle=%v\n",
		plan.WithTestWriter, plan.DualOracle, plan.LiveOracleStream, plan.WithSpecAuditor, plan.WithEquivOracle)
	if plan.StragglerGraceSec > 0 {
		_, _ = fmt.Fprintf(tw, "Straggler Grace:\t%ds\n", plan.StragglerGraceSec)
	}
	_, _ = fmt.Fprintf(tw, "Packages:\t%d (decoupled=%d", plan.PackageCount, plan.DecoupledPackages)
	if len(plan.ContractPackageDirs) > 0 {
		_, _ = fmt.Fprintf(tw, ", contract=%s", strings.Join(plan.ContractPackageDirs, ","))
	}
	_, _ = fmt.Fprintln(tw, ")")
	_, _ = fmt.Fprintf(tw, "Starter Bytes:\t%d (%d files, stubs=%d / %.0f%%)\n",
		plan.StarterBytes, plan.FileCount, plan.StubFiles, plan.StubRatio*100)
	_, _ = fmt.Fprintf(tw, "Estimated USD:\t$%.2f (recommended --budget-usd=%.2f)\n",
		plan.EstimatedUSD, plan.BudgetSuggestUSD)
	_, _ = fmt.Fprintf(tw, "Reason:\t%s\n", plan.Reason)
	if err := tw.Flush(); err != nil {
		return err
	}

	if len(plan.PackageGraph) > 1 {
		decoupledSet := make(map[string]bool, len(plan.DecoupledPackageDirs))
		for _, d := range plan.DecoupledPackageDirs {
			decoupledSet[d] = true
		}
		_, _ = fmt.Fprintln(stdout, "\nPackage Graph:")
		ptw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(ptw, "  DIR\tPACKAGE\tFILES\tBYTES\tROLE\tINTERNAL_DEPS")
		for _, node := range plan.PackageGraph {
			role := "dependent"
			switch {
			case node.IsContract:
				role = "contract"
			case decoupledSet[node.Dir]:
				role = "decoupled"
			}
			deps := "-"
			if len(node.InternalDeps) > 0 {
				deps = strings.Join(node.InternalDeps, ", ")
			}
			_, _ = fmt.Fprintf(ptw, "  %s\t%s\t%d\t%d\t%s\t%s\n",
				node.Dir, node.Name, len(node.Files), node.Bytes, role, deps)
		}
		return ptw.Flush()
	}
	return nil
}

func runSwarmContinue(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ax swarm continue", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		swarmID         = fs.String("id", "", "optional client-chosen ID for the new child swarm")
		promptText      = fs.String("prompt", "", "optional follow-up guidance appended to parent context")
		promptFile      = fs.String("prompt-file", "", "optional file containing follow-up guidance")
		mode            = fs.String("mode", "", "optional execution mode override (auto, smart, collab, tournament, speculative, coordinator, or single)")
		workers         = fs.Int("workers", 0, "optional parallel worker count override (0 inherits parent/mode default)")
		rounds          = fs.Int("rounds", 0, "optional multi-round synthesis count override")
		modelName       = fs.String("model", "", "optional default model override")
		modelAuditor    = fs.String("model-auditor", "", "optional model override for adversarial spec auditor (w-review)")
		escalationModel = fs.String("escalation-model", "", "optional heavyweight model override for failure-aware synth-escalate pass")
		escalationAgent = fs.String("escalation-agent", "", "optional agent harness override for synth-escalate (fast, agy, claude, codex)")
		budgetTokens    = fs.Int64("budget-tokens", 0, "optional hard cumulative token budget override")
		budgetUSD       = fs.Float64("budget-usd", 0, "optional hard cumulative USD cost cap override")
		wallBudget      = fs.Duration("wall-budget", 0, "optional wall-clock budget override (e.g. 460s)")
		timeout         = fs.Duration("timeout", 0, "optional hard wall-clock timeout override (e.g. 15m)")
		verifyCmd       = fs.String("verify", "", "optional verification shell command override")
		watch           = fs.Bool("watch", true, "stream events live until completion and fetch/apply cumulative diff")
		applyDir        = fs.String("dir", "", "optional directory to apply the cumulative verified diff to when --watch is true")
		outDiff         = fs.String("out-diff", "", "optional file path to write the cumulative verified unified diff")
	)

	parentID, err := parseOnePositional(fs, args, "parent swarm id")
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if math.IsNaN(*budgetUSD) || math.IsInf(*budgetUSD, 0) || *budgetUSD < 0 {
		return errors.New("--budget-usd must be a finite non-negative number")
	}

	followUp := strings.TrimSpace(*promptText)
	if followUp == "" && strings.TrimSpace(*promptFile) != "" {
		data, rerr := os.ReadFile(strings.TrimSpace(*promptFile))
		if rerr != nil {
			return fmt.Errorf("read --prompt-file %s: %w", *promptFile, rerr)
		}
		followUp = string(data)
	}

	var absApplyDir string
	if strings.TrimSpace(*applyDir) != "" {
		absApplyDir, err = filepath.Abs(strings.TrimSpace(*applyDir))
		if err != nil {
			return err
		}
	}

	req := &v1alpha1.ContinueSwarmRequest{
		Atespace:          atespace,
		ParentSwarmId:     strings.TrimSpace(parentID),
		Id:                strings.TrimSpace(*swarmID),
		Prompt:            followUp,
		Mode:              strings.TrimSpace(*mode),
		Workers:           int32(*workers),
		Rounds:            int32(*rounds),
		Model:             strings.TrimSpace(*modelName),
		ModelAuditor:      strings.TrimSpace(*modelAuditor),
		EscalationModel:   strings.TrimSpace(*escalationModel),
		EscalationAgent:   strings.TrimSpace(*escalationAgent),
		BudgetTokens:      *budgetTokens,
		BudgetUsd:         *budgetUSD,
		WallBudgetSeconds: int32(wallBudget.Seconds()),
		TimeoutSeconds:    int32(timeout.Seconds()),
		VerifyCmd:         strings.TrimSpace(*verifyCmd),
	}

	runStart := time.Now()
	created, err := sc.ContinueSwarm(ctx, req)
	if err != nil {
		return fmt.Errorf("continue swarm %s: %w", parentID, err)
	}
	if !*watch {
		_, _ = fmt.Fprintf(stdout, "swarm.ax.io/%s created (parent=%s)\n", created.GetId(), created.GetParentSwarmId())
		return nil
	}

	streamElapsed, err := streamEventsToWriter(ctx, sc, atespace, created.GetId(), 0, stderr)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			_, _ = fmt.Fprintf(stderr, "detached from swarm %s (still running on server; run 'ax swarm cancel %s' to stop)\n", created.GetId(), created.GetId())
		}
		return err
	}

	diffResp, err := sc.GetSwarmDiff(ctx, &v1alpha1.GetSwarmDiffRequest{
		Atespace: atespace,
		Id:       created.GetId(),
	})
	if err != nil {
		return fmt.Errorf("get swarm diff: %w", err)
	}

	var applyErr error
	if outPath := strings.TrimSpace(*outDiff); outPath != "" {
		if err := os.WriteFile(outPath, []byte(diffResp.GetDiff()), 0o644); err != nil {
			applyErr = fmt.Errorf("write --out-diff %s: %w", outPath, err)
		} else {
			_, _ = fmt.Fprintf(stderr, "wrote cumulative diff (%d bytes) to %s\n", len(diffResp.GetDiff()), outPath)
		}
	}
	if applyErr == nil && absApplyDir != "" && strings.TrimSpace(diffResp.GetDiff()) != "" {
		if err := applyPatchToDir(ctx, absApplyDir, diffResp.GetDiff()); err != nil {
			applyErr = fmt.Errorf("%w (note: continue emits a cumulative diff from the original starter baseline)", err)
		} else {
			_, _ = fmt.Fprintf(stderr, "applied cumulative swarm %s diff to %s\n", created.GetId(), absApplyDir)
		}
	} else if applyErr == nil && absApplyDir == "" && strings.TrimSpace(*outDiff) == "" && strings.TrimSpace(diffResp.GetDiff()) != "" {
		_, _ = fmt.Fprintf(stderr, "\n--- Verified Diff ---\n%s", diffResp.GetDiff())
		if !strings.HasSuffix(diffResp.GetDiff(), "\n") {
			_, _ = fmt.Fprintln(stderr)
		}
	}

	errMsg := diffResp.GetError()
	if applyErr != nil {
		if errMsg != "" {
			errMsg += "; "
		}
		errMsg += applyErr.Error()
	}

	wall := time.Since(runStart)
	if streamElapsed > wall {
		wall = streamElapsed
	}
	writeSwarmSummaryTable(stderr, swarmSummaryInfo{
		SwarmID:            created.GetId(),
		ParentSwarmID:      created.GetParentSwarmId(),
		State:              formatSwarmState(diffResp.GetState()),
		Strategy:           diffResp.GetStrategy(),
		Merged:             diffResp.GetMerged(),
		TotalTokens:        diffResp.GetTotalTokens(),
		NonCachedTokens:    diffResp.GetNonCachedTokens(),
		EstimatedCostUSD:   diffResp.GetEstimatedCostUsd(),
		Escalated:          diffResp.GetEscalated(),
		EscalationImproved: diffResp.GetEscalationImproved(),
		Wall:               wall,
		DiffBytes:          len(diffResp.GetDiff()),
		BestWorker:         diffResp.GetBestWorker(),
		BestScore:          diffResp.GetBestScore(),
		Error:              errMsg,
	})

	summary := swarmRunJSON{
		SwarmID:            created.GetId(),
		ParentSwarmID:      created.GetParentSwarmId(),
		Tokens:             diffResp.GetTotalTokens(),
		PromptTokens:       diffResp.GetPromptTokens(),
		OutputTokens:       diffResp.GetOutputTokens(),
		CachedTokens:       diffResp.GetCachedTokens(),
		ThoughtTokens:      diffResp.GetThoughtTokens(),
		NonCachedTokens:    diffResp.GetNonCachedTokens(),
		EstimatedCostUSD:   diffResp.GetEstimatedCostUsd(),
		Escalated:          diffResp.GetEscalated(),
		EscalationImproved: diffResp.GetEscalationImproved(),
		Error:              errMsg,
		Strategy:           diffResp.GetStrategy(),
		Merged:             int(diffResp.GetMerged()),
		CancelledSiblings:  int(diffResp.GetCancelledSiblings()),
		BestScore:          diffResp.GetBestScore(),
		State:              formatSwarmState(diffResp.GetState()),
	}
	raw, _ := json.Marshal(summary)
	_, _ = fmt.Fprintln(stdout, string(raw))

	if applyErr != nil {
		return applyErr
	}
	if diffResp.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED {
		return fmt.Errorf("swarm %s finished with state %s: %s", created.GetId(), formatSwarmState(diffResp.GetState()), errMsg)
	}
	return nil
}

func runSwarmRun(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ax swarm run", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		dir                  = fs.String("dir", ".", "target repository or task directory (optional when --repo is set)")
		gitRepo              = fs.String("repo", "", "git repository URL (https:// or file://) cloned shallowly on ax-server")
		gitRef               = fs.String("ref", "", "optional git branch, tag, or commit ref to checkout with --repo")
		gitSubdir            = fs.String("subdir", "", "optional repository subdirectory to target with --repo")
		outDiff              = fs.String("out-diff", "", "optional file path to write the final verified unified diff")
		promptText           = fs.String("prompt", "", "task prompt text (if empty, reads --prompt-file or <dir>/PROMPT.md)")
		promptFile           = fs.String("prompt-file", "", "path to prompt file (defaults to <dir>/PROMPT.md when --prompt is empty)")
		swarmID              = fs.String("id", "", "optional client-chosen swarm ID")
		mode                 = fs.String("mode", "auto", "execution mode: auto, smart, collab, tournament, speculative, coordinator, or single")
		workers              = fs.Int("workers", 0, "number of parallel workers (0 uses mode default)")
		rounds               = fs.Int("rounds", 0, "multi-round synthesis rounds")
		gateway              = fs.String("gateway", "", "AX egress gateway name")
		image                = fs.String("image", os.Getenv("AX_UNIHARNESS_IMAGE"), "digest-pinned container image")
		agentName            = fs.String("agent", "", "default agent harness (fast, agy, claude, codex)")
		agentCoordinator     = fs.String("agent-coordinator", "", "agent harness override for coordinator/auditor")
		agentWorker          = fs.String("agent-worker", "", "agent harness override for workers")
		agentIntegrator      = fs.String("agent-integrator", "", "agent harness override for integrator/synthesizer")
		escalationAgent      = fs.String("escalation-agent", "", "agent harness override for failure-aware synth-escalate pass (fast, agy, claude, codex)")
		builderAgents        = fs.String("builder-agents", "", "comma-separated round-robin agent harnesses for parallel builders (e.g. fast,agy)")
		modelName            = fs.String("model", "", "default model override")
		modelCoordinator     = fs.String("model-coordinator", "", "model override for coordinator")
		modelWorker          = fs.String("model-worker", "", "model override for workers")
		modelIntegrator      = fs.String("model-integrator", "", "model override for integrator/synthesizer")
		modelAuditor         = fs.String("model-auditor", "", "model override for adversarial spec auditor (w-review)")
		escalationModel      = fs.String("escalation-model", "", "heavyweight model override for failure-aware synth-escalate pass (also accepts <agent>/<model>)")
		builderModels        = fs.String("builder-models", "", "comma-separated round-robin models for parallel builders (e.g. gemini-3-flash-preview,gemini-4-neon)")
		temp                 = fs.Float64("temp", -1, "optional sampling temperature (<0 leaves backend/agent default)")
		thinkingBudget       = fs.Int("thinking-budget", -2, "optional Gemini thinking budget (0 disables, -1 dynamic, -2 unset)")
		thinkingLevel        = fs.String("thinking-level", "", "Gemini thinking level (MINIMAL, LOW, MEDIUM, HIGH)")
		thinkingLevelWorker  = fs.String("thinking-level-worker", "", "Gemini thinking level for parallel workers")
		budgetTokens         = fs.Int64("budget-tokens", 0, "hard cumulative token budget (0 = unlimited)")
		budgetUSD            = fs.Float64("budget-usd", 0, "hard cumulative USD cost cap (0 = unlimited)")
		wallBudget           = fs.Duration("wall-budget", 0, "wall-clock budget for phase partitioning (e.g. 460s)")
		stragglerGrace       = fs.Duration("straggler-grace", 30*time.Second, "grace period before cancelling straggler builders once quorum is reached in 3+ builder tournaments (0 disables)")
		timeout              = fs.Duration("timeout", 0, "hard wall-clock timeout (e.g. 15m)")
		withTestWriter       = fs.Bool("with-test-writer", true, "spawn parallel test-writer worker")
		withDualTestOracle   = fs.Bool("dual-test-oracle", true, "run parallel functional (w-test-spec) and chaos/concurrency (w-test-chaos) test writers (defaults true in tournament)")
		withLiveOracleStream = fs.Bool("live-oracle-stream", true, "stream finished contract oracle tests into active tournament builders and short-circuit Phase 1 on first clean 100% pass")
		withSpecAuditor      = fs.Bool("with-spec-auditor", true, "run adversarial spec auditor in collab/tournament mode")
		useFork              = fs.Bool("fork", true, "spawn workers via ForkSession from a warm base session")
		stopOnFirstPass      = fs.Bool("stop-on-first-pass", true, "cancel remaining speculative workers on first passing SCORE >= 1.0")
		preferTournament     = fs.Bool("prefer-tournament", false, "when --mode=auto, route non-single tasks to tournament")
		preferFast           = fs.Bool("prefer-fast", false, "when --mode=smart, route small single-package tasks to single instead of lightweight tournament")
		multiPkgCollab       = fs.Bool("multipkg-collab", true, "when --mode=smart, route repos with 3+ decoupled sibling Go packages to package-scoped collab")
		autoSingleThreshold  = fs.Int("auto-single-threshold", 0, "auto-single byte threshold for small Go repos")
		maxRetries           = fs.Int("max-retries", -1, "max retries per worker on gate rejection (<0 uses server default)")
		maxTurns             = fs.Int("max-turns", 0, "max LLM turns per worker (0 uses role defaults: 32 tournament builders, 25 workers, 30 integrator/single)")
		workspaceName        = fs.String("workspace", "", "optional pre-created AX Workspace name")
		verifyCmd            = fs.String("verify", "", "verification shell command")
		fastCheck            = fs.String("fast-check", "", "optional fast pre-check shell command")
		liveBoardURL         = fs.String("live-board-url", "", "optional live board base URL override")
		fidelity             = fs.String("fidelity", "", "snapshot fidelity: memory, rootfs, or volumes")
		watch                = fs.Bool("watch", true, "stream events live until completion and fetch/apply diff")
		apply                = fs.Bool("apply", true, "apply the verified diff back to --dir when --watch is true (ignored by default when --repo is set)")
	)

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}

	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { visited[f.Name] = true })

	if math.IsNaN(*budgetUSD) || math.IsInf(*budgetUSD, 0) || *budgetUSD < 0 {
		return errors.New("--budget-usd must be a finite non-negative number")
	}
	repoURL := strings.TrimSpace(*gitRepo)
	refStr := strings.TrimSpace(*gitRef)
	subdirStr := strings.TrimSpace(*gitSubdir)
	if repoURL == "" && (refStr != "" || subdirStr != "") {
		return errors.New("--ref and --subdir require --repo")
	}

	var (
		absDir string
		files  []*v1alpha1.File
	)
	if repoURL == "" || visited["dir"] {
		var err error
		absDir, err = filepath.Abs(*dir)
		if err != nil {
			return err
		}
	}

	prompt := strings.TrimSpace(*promptText)
	if prompt == "" {
		pp := strings.TrimSpace(*promptFile)
		if pp == "" {
			if absDir == "" {
				return errors.New("prompt is required when using --repo (pass --prompt or --prompt-file)")
			}
			pp = filepath.Join(absDir, "PROMPT.md")
		}
		data, rerr := os.ReadFile(pp)
		if rerr != nil {
			return fmt.Errorf("prompt is required (pass --prompt or --prompt-file; reading %s: %w)", pp, rerr)
		}
		prompt = string(data)
	}

	if repoURL == "" {
		var err error
		files, err = collectDirFiles(absDir)
		if err != nil {
			return err
		}
	}

	req := &v1alpha1.CreateSwarmRequest{
		Atespace:            atespace,
		Id:                  strings.TrimSpace(*swarmID),
		Prompt:              prompt,
		Mode:                strings.TrimSpace(*mode),
		Workers:             int32(*workers),
		Rounds:              int32(*rounds),
		Gateway:             strings.TrimSpace(*gateway),
		Image:               strings.TrimSpace(*image),
		Agent:               strings.TrimSpace(*agentName),
		AgentCoordinator:    strings.TrimSpace(*agentCoordinator),
		AgentWorker:         strings.TrimSpace(*agentWorker),
		AgentIntegrator:     strings.TrimSpace(*agentIntegrator),
		EscalationAgent:     strings.TrimSpace(*escalationAgent),
		BuilderAgents:       parseSwarmCSV(*builderAgents, true),
		Model:               strings.TrimSpace(*modelName),
		ModelCoordinator:    strings.TrimSpace(*modelCoordinator),
		ModelWorker:         strings.TrimSpace(*modelWorker),
		ModelIntegrator:     strings.TrimSpace(*modelIntegrator),
		ModelAuditor:        strings.TrimSpace(*modelAuditor),
		EscalationModel:     strings.TrimSpace(*escalationModel),
		BuilderModels:       parseSwarmCSV(*builderModels, false),
		ThinkingLevel:       strings.TrimSpace(*thinkingLevel),
		ThinkingLevelWorker: strings.TrimSpace(*thinkingLevelWorker),
		BudgetTokens:        *budgetTokens,
		BudgetUsd:           *budgetUSD,
		WallBudgetSeconds:   int32(wallBudget.Seconds()),
		TimeoutSeconds:      int32(timeout.Seconds()),
		Files:               files,
		WorkspaceName:       strings.TrimSpace(*workspaceName),
		GitRepo:             repoURL,
		GitRef:              refStr,
		GitSubdir:           subdirStr,
		VerifyCmd:           strings.TrimSpace(*verifyCmd),
		FastCheck:           strings.TrimSpace(*fastCheck),
		LiveBoardUrl:        strings.TrimSpace(*liveBoardURL),
		PreferTournament:    *preferTournament,
		PreferFast:          *preferFast,
		AutoSingleThreshold: int32(*autoSingleThreshold),
		MaxTurns:            int32(*maxTurns),
		Fidelity:            strings.TrimSpace(*fidelity),
	}
	if visited["with-test-writer"] {
		v := *withTestWriter
		req.WithTestWriter = &v
	}
	if visited["dual-test-oracle"] {
		v := *withDualTestOracle
		req.WithDualTestOracle = &v
	}
	if visited["live-oracle-stream"] {
		v := *withLiveOracleStream
		req.WithLiveOracleStream = &v
	}
	if visited["with-spec-auditor"] {
		v := *withSpecAuditor
		req.WithSpecAuditor = &v
	}
	if visited["fork"] {
		v := *useFork
		req.Fork = &v
	}
	if visited["stop-on-first-pass"] {
		v := *stopOnFirstPass
		req.StopOnFirstPass = &v
	}
	if visited["multipkg-collab"] {
		v := *multiPkgCollab
		req.MultipkgCollab = &v
	}
	if visited["straggler-grace"] {
		if *stragglerGrace < 0 {
			return errors.New("--straggler-grace must be non-negative")
		}
		sec := int32(stragglerGrace.Seconds())
		if *stragglerGrace > 0 && sec == 0 {
			sec = 1
		}
		req.StragglerGraceSeconds = &sec
	}
	if visited["temp"] {
		if math.IsNaN(*temp) || math.IsInf(*temp, 0) {
			return errors.New("--temp must be a finite number")
		}
		if *temp >= 0 {
			v := *temp
			req.Temperature = &v
		}
	}
	if visited["thinking-budget"] {
		if *thinkingBudget < -2 {
			return errors.New("--thinking-budget must be >= -1 (or -2 to leave unset)")
		}
		if *thinkingBudget != -2 {
			v := int32(*thinkingBudget)
			req.ThinkingBudget = &v
		}
	}
	if *maxRetries >= 0 {
		v := int32(*maxRetries)
		req.MaxRetries = &v
	}

	runStart := time.Now()
	created, err := sc.CreateSwarm(ctx, req)
	if err != nil {
		return fmt.Errorf("create swarm: %w", err)
	}
	if !*watch {
		_, _ = fmt.Fprintf(stdout, "swarm.ax.io/%s created\n", created.GetId())
		return nil
	}

	streamElapsed, err := streamEventsToWriter(ctx, sc, atespace, created.GetId(), 0, stderr)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			_, _ = fmt.Fprintf(stderr, "detached from swarm %s (still running on server; run 'ax swarm cancel %s' to stop)\n", created.GetId(), created.GetId())
		}
		return err
	}

	diffResp, err := sc.GetSwarmDiff(ctx, &v1alpha1.GetSwarmDiffRequest{
		Atespace: atespace,
		Id:       created.GetId(),
	})
	if err != nil {
		return fmt.Errorf("get swarm diff: %w", err)
	}

	var applyErr error
	shouldApply := (repoURL == "" && *apply) || (repoURL != "" && visited["dir"] && visited["apply"] && *apply)
	if outPath := strings.TrimSpace(*outDiff); outPath != "" {
		if err := os.WriteFile(outPath, []byte(diffResp.GetDiff()), 0o644); err != nil {
			applyErr = fmt.Errorf("write --out-diff %s: %w", outPath, err)
		} else {
			_, _ = fmt.Fprintf(stderr, "wrote verified diff (%d bytes) to %s\n", len(diffResp.GetDiff()), outPath)
		}
	}
	if applyErr == nil && shouldApply && absDir != "" && strings.TrimSpace(diffResp.GetDiff()) != "" {
		applyErr = applyPatchToDir(ctx, absDir, diffResp.GetDiff())
	} else if applyErr == nil && repoURL != "" && strings.TrimSpace(*outDiff) == "" && strings.TrimSpace(diffResp.GetDiff()) != "" {
		_, _ = fmt.Fprintf(stderr, "\n--- Verified Diff ---\n%s", diffResp.GetDiff())
		if !strings.HasSuffix(diffResp.GetDiff(), "\n") {
			_, _ = fmt.Fprintln(stderr)
		}
	}

	errMsg := diffResp.GetError()
	if applyErr != nil {
		if errMsg != "" {
			errMsg += "; "
		}
		errMsg += applyErr.Error()
	}

	wall := time.Since(runStart)
	if streamElapsed > wall {
		wall = streamElapsed
	}
	writeSwarmSummaryTable(stderr, swarmSummaryInfo{
		SwarmID:            created.GetId(),
		State:              formatSwarmState(diffResp.GetState()),
		Strategy:           diffResp.GetStrategy(),
		Merged:             diffResp.GetMerged(),
		TotalTokens:        diffResp.GetTotalTokens(),
		NonCachedTokens:    diffResp.GetNonCachedTokens(),
		EstimatedCostUSD:   diffResp.GetEstimatedCostUsd(),
		Escalated:          diffResp.GetEscalated(),
		EscalationImproved: diffResp.GetEscalationImproved(),
		Wall:               wall,
		DiffBytes:          len(diffResp.GetDiff()),
		BestWorker:         diffResp.GetBestWorker(),
		BestScore:          diffResp.GetBestScore(),
		Error:              errMsg,
	})

	summary := swarmRunJSON{
		SwarmID:            created.GetId(),
		Tokens:             diffResp.GetTotalTokens(),
		PromptTokens:       diffResp.GetPromptTokens(),
		OutputTokens:       diffResp.GetOutputTokens(),
		CachedTokens:       diffResp.GetCachedTokens(),
		ThoughtTokens:      diffResp.GetThoughtTokens(),
		NonCachedTokens:    diffResp.GetNonCachedTokens(),
		EstimatedCostUSD:   diffResp.GetEstimatedCostUsd(),
		Escalated:          diffResp.GetEscalated(),
		EscalationImproved: diffResp.GetEscalationImproved(),
		Error:              errMsg,
		Strategy:           diffResp.GetStrategy(),
		Merged:             int(diffResp.GetMerged()),
		CancelledSiblings:  int(diffResp.GetCancelledSiblings()),
		BestScore:          diffResp.GetBestScore(),
		State:              formatSwarmState(diffResp.GetState()),
	}
	raw, _ := json.Marshal(summary)
	_, _ = fmt.Fprintln(stdout, string(raw))

	if applyErr != nil {
		return applyErr
	}
	if diffResp.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED {
		return fmt.Errorf("swarm %s finished with state %s: %s", created.GetId(), formatSwarmState(diffResp.GetState()), errMsg)
	}
	return nil
}

func runSwarmGet(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ax swarm get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("o", "", "output format: json or yaml")

	id, err := parseOnePositional(fs, args, "swarm id")
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	sw, err := sc.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Atespace: atespace, Id: id})
	if err != nil {
		return fmt.Errorf("get swarm %s: %w", id, err)
	}
	switch strings.ToLower(strings.TrimSpace(*output)) {
	case "json":
		raw, err := (protojson.MarshalOptions{Multiline: true, Indent: "  "}).Marshal(sw)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintln(stdout, string(raw))
		return nil
	case "yaml":
		raw, err := protojson.Marshal(sw)
		if err != nil {
			return err
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			return err
		}
		y, err := yaml.Marshal(m)
		if err != nil {
			return err
		}
		_, _ = stdout.Write(y)
		return nil
	case "":
		strategy := sw.GetResolvedStrategy()
		if strategy == "" {
			strategy = sw.GetMode()
		}
		_, _ = fmt.Fprintf(stdout, "ID:               %s\n", sw.GetId())
		if sw.GetParentSwarmId() != "" {
			_, _ = fmt.Fprintf(stdout, "Parent Swarm:     %s\n", sw.GetParentSwarmId())
		}
		_, _ = fmt.Fprintf(stdout, "Atespace:         %s\n", sw.GetAtespace())
		_, _ = fmt.Fprintf(stdout, "State:            %s\n", formatSwarmState(sw.GetState()))
		_, _ = fmt.Fprintf(stdout, "Mode / Strategy:  %s / %s\n", sw.GetMode(), strategy)
		_, _ = fmt.Fprintf(stdout, "Workers:          %d\n", sw.GetWorkers())
		_, _ = fmt.Fprintf(stdout, "Merged / Reject:  %d / %d\n", sw.GetMerged(), sw.GetRejected())
		_, _ = fmt.Fprintf(stdout, "Best Score:       %.4f", sw.GetBestScore())
		if sw.GetBestWorker() != "" {
			_, _ = fmt.Fprintf(stdout, " (%s)", sw.GetBestWorker())
		}
		_, _ = fmt.Fprintln(stdout)
		_, _ = fmt.Fprintf(stdout, "Tokens:           %d total (%d non-cached, %d cached)\n", sw.GetTotalTokens(), sw.GetNonCachedTokens(), sw.GetCachedTokens())
		_, _ = fmt.Fprintf(stdout, "Est. Cost USD:    $%.4f\n", sw.GetEstimatedCostUsd())
		if sw.GetBudgetTokens() > 0 {
			_, _ = fmt.Fprintf(stdout, "Budget Tokens:    %d\n", sw.GetBudgetTokens())
		}
		if sw.GetBudgetUsd() > 0 {
			_, _ = fmt.Fprintf(stdout, "Budget USD:       $%.4f\n", sw.GetBudgetUsd())
		}
		if sw.GetEscalated() {
			_, _ = fmt.Fprintf(stdout, "Escalated:        true (improved=%v)\n", sw.GetEscalationImproved())
		}
		if sw.GetGitRepo() != "" {
			repoInfo := sw.GetGitRepo()
			if sw.GetGitRef() != "" {
				repoInfo += "@" + sw.GetGitRef()
			}
			if sw.GetGitSubdir() != "" {
				repoInfo += " (" + sw.GetGitSubdir() + ")"
			}
			_, _ = fmt.Fprintf(stdout, "Git Repo:         %s\n", repoInfo)
		}
		if sw.GetCreateTime() != nil {
			_, _ = fmt.Fprintf(stdout, "Created:          %s\n", sw.GetCreateTime().AsTime().Local().Format(time.RFC3339))
		}
		if sw.GetFinishTime() != nil {
			_, _ = fmt.Fprintf(stdout, "Finished:         %s\n", sw.GetFinishTime().AsTime().Local().Format(time.RFC3339))
		}
		if sw.GetError() != "" {
			_, _ = fmt.Fprintf(stdout, "Error:            %s\n", sw.GetError())
		}
		return nil
	default:
		return fmt.Errorf("unsupported output format %q (want json or yaml)", *output)
	}
}

func runSwarmList(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ax swarm list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	stateFlag := fs.String("state", "", "filter by state: pending, running, succeeded, failed, or cancelled")
	pageSize := fs.Int("limit", 50, "maximum number of swarms to return")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	st, err := parseSwarmState(*stateFlag)
	if err != nil {
		return err
	}
	resp, err := sc.ListSwarms(ctx, &v1alpha1.ListSwarmsRequest{
		Atespace: atespace,
		State:    st,
		PageSize: int32(*pageSize),
	})
	if err != nil {
		return fmt.Errorf("list swarms: %w", err)
	}
	if len(resp.GetSwarms()) == 0 {
		_, _ = fmt.Fprintf(stdout, "No swarms found in atespace %q.\n", atespace)
		return nil
	}
	tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "ID\tSTATE\tSTRATEGY\tWORKERS\tMERGED\tTOKENS\tCOST\tSCORE\tAGE")
	for _, sw := range resp.GetSwarms() {
		strategy := sw.GetResolvedStrategy()
		if strategy == "" {
			strategy = sw.GetMode()
		}
		age := "<unknown>"
		if sw.GetCreateTime() != nil {
			age = formatAge(time.Since(sw.GetCreateTime().AsTime()))
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%d\t%d\t$%.4f\t%.3f\t%s\n",
			sw.GetId(),
			formatSwarmState(sw.GetState()),
			strategy,
			sw.GetWorkers(),
			sw.GetMerged(),
			sw.GetTotalTokens(),
			sw.GetEstimatedCostUsd(),
			sw.GetBestScore(),
			age,
		)
	}
	return tw.Flush()
}

func runSwarmWatch(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ax swarm watch", flag.ContinueOnError)
	fs.SetOutput(stderr)
	sinceSeq := fs.Int64("since-seq", 0, "replay events after sequence number")

	id, err := parseOnePositional(fs, args, "swarm id")
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	streamElapsed, err := streamEventsToWriter(ctx, sc, atespace, id, *sinceSeq, stdout)
	if err != nil {
		return err
	}
	if diffResp, derr := sc.GetSwarmDiff(ctx, &v1alpha1.GetSwarmDiffRequest{Atespace: atespace, Id: id}); derr == nil {
		wall := streamElapsed
		if sw, gerr := sc.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Atespace: atespace, Id: id}); gerr == nil {
			if sw.GetStartTime() != nil && sw.GetFinishTime() != nil {
				if d := sw.GetFinishTime().AsTime().Sub(sw.GetStartTime().AsTime()); d > 0 {
					wall = d
				}
			}
		}
		writeSwarmSummaryTable(stdout, swarmSummaryInfo{
			SwarmID:            id,
			State:              formatSwarmState(diffResp.GetState()),
			Strategy:           diffResp.GetStrategy(),
			Merged:             diffResp.GetMerged(),
			TotalTokens:        diffResp.GetTotalTokens(),
			NonCachedTokens:    diffResp.GetNonCachedTokens(),
			EstimatedCostUSD:   diffResp.GetEstimatedCostUsd(),
			Escalated:          diffResp.GetEscalated(),
			EscalationImproved: diffResp.GetEscalationImproved(),
			Wall:               wall,
			DiffBytes:          len(diffResp.GetDiff()),
			BestWorker:         diffResp.GetBestWorker(),
			BestScore:          diffResp.GetBestScore(),
			Error:              diffResp.GetError(),
		})
		if diffResp.GetState() == v1alpha1.SwarmState_SWARM_STATE_FAILED || diffResp.GetState() == v1alpha1.SwarmState_SWARM_STATE_CANCELLED {
			if errMsg := strings.TrimSpace(diffResp.GetError()); errMsg != "" {
				return fmt.Errorf("swarm %s finished with state %s: %s", id, formatSwarmState(diffResp.GetState()), errMsg)
			}
			return fmt.Errorf("swarm %s finished with state %s", id, formatSwarmState(diffResp.GetState()))
		}
	}
	return nil
}

func runSwarmDiff(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ax swarm diff", flag.ContinueOnError)
	fs.SetOutput(stderr)
	applyDir := fs.String("apply", "", "apply the diff directly to the given directory")

	id, err := parseOnePositional(fs, args, "swarm id")
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	resp, err := sc.GetSwarmDiff(ctx, &v1alpha1.GetSwarmDiffRequest{Atespace: atespace, Id: id})
	if err != nil {
		return fmt.Errorf("get swarm diff %s: %w", id, err)
	}
	if strings.TrimSpace(resp.GetDiff()) == "" {
		msg := fmt.Sprintf("swarm %s is %s; no diff available", id, formatSwarmState(resp.GetState()))
		if errMsg := strings.TrimSpace(resp.GetError()); errMsg != "" {
			msg += ": " + errMsg
		}
		_, _ = fmt.Fprintln(stderr, msg)
		return nil
	}
	if strings.TrimSpace(*applyDir) != "" {
		abs, err := filepath.Abs(*applyDir)
		if err != nil {
			return err
		}
		if err := applyPatchToDir(ctx, abs, resp.GetDiff()); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(stderr, "applied swarm %s diff to %s\n", id, abs)
		return nil
	}
	_, _ = io.WriteString(stdout, resp.GetDiff())
	return nil
}

func runSwarmCancel(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ax swarm cancel", flag.ContinueOnError)
	fs.SetOutput(stderr)
	id, err := parseOnePositional(fs, args, "swarm id")
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	sw, err := sc.CancelSwarm(ctx, &v1alpha1.CancelSwarmRequest{Atespace: atespace, Id: id})
	if err != nil {
		return fmt.Errorf("cancel swarm %s: %w", id, err)
	}
	_, _ = fmt.Fprintf(stdout, "swarm.ax.io/%s %s\n", sw.GetId(), strings.ToLower(formatSwarmState(sw.GetState())))
	return nil
}

type swarmBoardEntryJSON struct {
	Seq       int64             `json:"seq"`
	Kind      string            `json:"kind"`
	From      string            `json:"from"`
	To        string            `json:"to,omitempty"`
	Body      string            `json:"body"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	CreatedAt string            `json:"created_at,omitempty"`
}

type swarmBoardClaimJSON struct {
	Worker    string   `json:"worker"`
	Paths     []string `json:"paths"`
	ExpiresAt string   `json:"expires_at,omitempty"`
}

type swarmBoardJSON struct {
	SwarmID string                `json:"swarm_id"`
	State   string                `json:"state"`
	Entries []swarmBoardEntryJSON `json:"entries"`
	Claims  []swarmBoardClaimJSON `json:"claims"`
}

func runSwarmBoard(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ax swarm board", flag.ContinueOnError)
	fs.SetOutput(stderr)
	kind := fs.String("kind", "", "filter by entry kind: finding, message, or artifact")
	sinceSeq := fs.Int64("since-seq", 0, "show entries with seq > since-seq")
	full := fs.Bool("full", false, "print raw oracle file source instead of a 1-line summary")
	asJSON := fs.Bool("json", false, "emit structured JSON output")

	id, err := parseOnePositional(fs, args, "swarm id")
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	resp, err := sc.GetSwarmBoard(ctx, &v1alpha1.GetSwarmBoardRequest{
		Atespace: atespace,
		Id:       id,
		Kind:     strings.TrimSpace(*kind),
		SinceSeq: *sinceSeq,
	})
	if err != nil {
		return fmt.Errorf("get swarm board %s: %w", id, err)
	}

	if *asJSON {
		out := swarmBoardJSON{
			SwarmID: resp.GetSwarmId(),
			State:   formatSwarmState(resp.GetState()),
			Entries: make([]swarmBoardEntryJSON, 0, len(resp.GetEntries())),
			Claims:  make([]swarmBoardClaimJSON, 0, len(resp.GetClaims())),
		}
		for _, e := range resp.GetEntries() {
			ej := swarmBoardEntryJSON{
				Seq:      e.GetSeq(),
				Kind:     e.GetKind(),
				From:     e.GetFrom(),
				To:       e.GetTo(),
				Body:     e.GetBody(),
				Metadata: e.GetMetadata(),
			}
			if e.GetCreatedAt() != nil {
				ej.CreatedAt = e.GetCreatedAt().AsTime().UTC().Format(time.RFC3339)
			}
			out.Entries = append(out.Entries, ej)
		}
		for _, c := range resp.GetClaims() {
			cj := swarmBoardClaimJSON{
				Worker: c.GetWorker(),
				Paths:  c.GetPaths(),
			}
			if c.GetExpiresAt() != nil {
				cj.ExpiresAt = c.GetExpiresAt().AsTime().UTC().Format(time.RFC3339)
			}
			out.Claims = append(out.Claims, cj)
		}
		raw, err := json.MarshalIndent(out, "", "  ")
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintln(stdout, string(raw))
		return nil
	}

	_, _ = fmt.Fprintf(stdout, "Swarm: %s (%s)\n", resp.GetSwarmId(), formatSwarmState(resp.GetState()))
	entries := resp.GetEntries()
	if len(entries) == 0 {
		_, _ = fmt.Fprintln(stdout, "Entries (0): none")
	} else {
		_, _ = fmt.Fprintf(stdout, "Entries (%d):\n", len(entries))
		for _, e := range entries {
			ts := "--:--:--"
			if e.GetCreatedAt() != nil {
				ts = e.GetCreatedAt().AsTime().Local().Format("15:04:05")
			}
			target := e.GetTo()
			if target == "" {
				target = "@all"
			}
			_, _ = fmt.Fprintf(stdout, "  #%d [%s] %-8s %s -> %s\n", e.GetSeq(), ts, e.GetKind(), e.GetFrom(), target)
			if !*full && e.GetKind() == "artifact" && strings.TrimSpace(e.GetMetadata()["oracle_file"]) != "" {
				meta := e.GetMetadata()
				oracleFile := strings.TrimSpace(meta["oracle_file"])
				asserting := strings.TrimSpace(meta["oracle_asserting_tests"])
				total := strings.TrimSpace(meta["oracle_total_tests"])
				if asserting != "" || total != "" {
					if asserting == "" {
						asserting = "?"
					}
					if total == "" {
						total = "?"
					}
					_, _ = fmt.Fprintf(stdout, "    [oracle file: %s, %d bytes, asserting=%s/%s]\n", oracleFile, len(e.GetBody()), asserting, total)
				} else {
					_, _ = fmt.Fprintf(stdout, "    [oracle file: %s, %d bytes]\n", oracleFile, len(e.GetBody()))
				}
			} else {
				for _, line := range strings.Split(strings.TrimRight(e.GetBody(), "\n"), "\n") {
					_, _ = fmt.Fprintf(stdout, "    %s\n", line)
				}
			}
		}
	}

	claims := resp.GetClaims()
	if len(claims) == 0 {
		_, _ = fmt.Fprintln(stdout, "Active Claims (0): none")
	} else {
		_, _ = fmt.Fprintf(stdout, "Active Claims (%d):\n", len(claims))
		tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
		for _, c := range claims {
			exp := ""
			if c.GetExpiresAt() != nil {
				exp = c.GetExpiresAt().AsTime().Local().Format(time.RFC3339)
			}
			_, _ = fmt.Fprintf(tw, "  %s\t%s\texpires %s\n", c.GetWorker(), strings.Join(c.GetPaths(), ", "), exp)
		}
		if err := tw.Flush(); err != nil {
			return err
		}
	}
	return nil
}

type swarmSingleMetricsJSON struct {
	SwarmID            string  `json:"swarm_id"`
	State              string  `json:"state"`
	Strategy           string  `json:"strategy"`
	Workers            int32   `json:"workers"`
	DurationSeconds    float64 `json:"duration_seconds"`
	TotalTokens        int64   `json:"total_tokens"`
	PromptTokens       int64   `json:"prompt_tokens"`
	OutputTokens       int64   `json:"output_tokens"`
	CachedTokens       int64   `json:"cached_tokens"`
	ThoughtTokens      int64   `json:"thought_tokens"`
	NonCachedTokens    int64   `json:"non_cached_tokens"`
	CacheHitPercent    float64 `json:"cache_hit_percent"`
	EstimatedCostUSD   float64 `json:"estimated_cost_usd"`
	Escalated          bool    `json:"escalated,omitempty"`
	EscalationImproved bool    `json:"escalation_improved,omitempty"`
	Merged             int32   `json:"merged"`
	Rejected           int32   `json:"rejected"`
	CancelledSiblings  int32   `json:"cancelled_siblings"`
	BestScore          float64 `json:"best_score"`
	BestWorker         string  `json:"best_worker,omitempty"`
}

type swarmStrategyMetricsJSON struct {
	Strategy          string  `json:"strategy"`
	Count             int     `json:"count"`
	Succeeded         int     `json:"succeeded"`
	Failed            int     `json:"failed"`
	TotalTokens       int64   `json:"total_tokens"`
	AvgTokens         float64 `json:"avg_tokens"`
	TotalCostUSD      float64 `json:"total_cost_usd"`
	AvgCostUSD        float64 `json:"avg_cost_usd"`
	CostPerPassingUSD float64 `json:"cost_per_passing_usd"`
}

type swarmFleetMetricsJSON struct {
	Atespace           string                     `json:"atespace"`
	TotalSwarms        int                        `json:"total_swarms"`
	Succeeded          int                        `json:"succeeded"`
	Failed             int                        `json:"failed"`
	Cancelled          int                        `json:"cancelled"`
	Running            int                        `json:"running"`
	Pending            int                        `json:"pending"`
	PassRatePercent    float64                    `json:"pass_rate_percent"`
	TotalTokens        int64                      `json:"total_tokens"`
	NonCachedTokens    int64                      `json:"non_cached_tokens"`
	CachedTokens       int64                      `json:"cached_tokens"`
	CacheHitPercent    float64                    `json:"cache_hit_percent"`
	AvgTokens          float64                    `json:"avg_tokens"`
	TotalCostUSD       float64                    `json:"total_cost_usd"`
	AvgCostUSD         float64                    `json:"avg_cost_usd"`
	CostPerPassingUSD  float64                    `json:"cost_per_passing_usd"`
	Escalated          int                        `json:"escalated,omitempty"`
	EscalationImproved int                        `json:"escalation_improved,omitempty"`
	AvgDurationSec     float64                    `json:"avg_duration_seconds"`
	Merged             int64                      `json:"merged"`
	Rejected           int64                      `json:"rejected"`
	CancelledSiblings  int64                      `json:"cancelled_siblings"`
	Truncated          bool                       `json:"truncated,omitempty"`
	Strategies         []swarmStrategyMetricsJSON `json:"strategies"`
}

func runSwarmMetrics(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ax swarm metrics", flag.ContinueOnError)
	fs.SetOutput(stderr)
	stateFlag := fs.String("state", "", "filter fleet metrics by state: pending, running, succeeded, failed, or cancelled")
	limit := fs.Int("limit", 100, "maximum number of swarms to aggregate")
	asJSON := fs.Bool("json", false, "emit structured JSON output")

	id, err := parseOptionalPositional(fs, args, "swarm id")
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if id != "" {
		sw, err := sc.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Atespace: atespace, Id: id})
		if err != nil {
			return fmt.Errorf("get swarm %s: %w", id, err)
		}
		strategy := sw.GetResolvedStrategy()
		if strategy == "" {
			strategy = sw.GetMode()
		}
		var durSec float64
		if sw.GetStartTime() != nil {
			if sw.GetFinishTime() != nil {
				durSec = max(sw.GetFinishTime().AsTime().Sub(sw.GetStartTime().AsTime()).Seconds(), 0)
			} else if sw.GetState() == v1alpha1.SwarmState_SWARM_STATE_RUNNING {
				durSec = max(time.Since(sw.GetStartTime().AsTime()).Seconds(), 0)
			}
		}
		var cachePct float64
		if sw.GetPromptTokens() > 0 {
			cachePct = float64(sw.GetCachedTokens()) * 100.0 / float64(sw.GetPromptTokens())
		} else if sw.GetTotalTokens() > 0 {
			cachePct = float64(sw.GetCachedTokens()) * 100.0 / float64(sw.GetTotalTokens())
		}
		m := swarmSingleMetricsJSON{
			SwarmID:            sw.GetId(),
			State:              formatSwarmState(sw.GetState()),
			Strategy:           strategy,
			Workers:            sw.GetWorkers(),
			DurationSeconds:    durSec,
			TotalTokens:        sw.GetTotalTokens(),
			PromptTokens:       sw.GetPromptTokens(),
			OutputTokens:       sw.GetOutputTokens(),
			CachedTokens:       sw.GetCachedTokens(),
			ThoughtTokens:      sw.GetThoughtTokens(),
			NonCachedTokens:    sw.GetNonCachedTokens(),
			CacheHitPercent:    cachePct,
			EstimatedCostUSD:   sw.GetEstimatedCostUsd(),
			Escalated:          sw.GetEscalated(),
			EscalationImproved: sw.GetEscalationImproved(),
			Merged:             sw.GetMerged(),
			Rejected:           sw.GetRejected(),
			CancelledSiblings:  sw.GetCancelledSiblings(),
			BestScore:          sw.GetBestScore(),
			BestWorker:         sw.GetBestWorker(),
		}
		if *asJSON {
			raw, err := json.MarshalIndent(m, "", "  ")
			if err != nil {
				return err
			}
			_, _ = fmt.Fprintln(stdout, string(raw))
			return nil
		}
		_, _ = fmt.Fprintf(stdout, "Swarm:             %s (%s)\n", m.SwarmID, m.State)
		_, _ = fmt.Fprintf(stdout, "Strategy:          %s (workers=%d)\n", m.Strategy, m.Workers)
		_, _ = fmt.Fprintf(stdout, "Duration:          %.1fs\n", m.DurationSeconds)
		_, _ = fmt.Fprintf(stdout, "Tokens:            %d total (%d non-cached, %d cached, %.1f%% cache hit)\n",
			m.TotalTokens, m.NonCachedTokens, m.CachedTokens, m.CacheHitPercent)
		_, _ = fmt.Fprintf(stdout, "Token Breakdown:   prompt=%d output=%d thought=%d\n",
			m.PromptTokens, m.OutputTokens, m.ThoughtTokens)
		_, _ = fmt.Fprintf(stdout, "Est. Cost USD:     $%.4f\n", m.EstimatedCostUSD)
		if m.Escalated {
			_, _ = fmt.Fprintf(stdout, "Escalated:         true (improved=%v)\n", m.EscalationImproved)
		}
		_, _ = fmt.Fprintf(stdout, "Patches:           merged=%d rejected=%d cancelled_siblings=%d\n",
			m.Merged, m.Rejected, m.CancelledSiblings)
		_, _ = fmt.Fprintf(stdout, "Best Score:        %.4f", m.BestScore)
		if m.BestWorker != "" {
			_, _ = fmt.Fprintf(stdout, " (%s)", m.BestWorker)
		}
		_, _ = fmt.Fprintln(stdout)
		return nil
	}

	st, err := parseSwarmState(*stateFlag)
	if err != nil {
		return err
	}
	resp, err := sc.ListSwarms(ctx, &v1alpha1.ListSwarmsRequest{
		Atespace: atespace,
		State:    st,
		PageSize: int32(*limit),
	})
	if err != nil {
		return fmt.Errorf("list swarms: %w", err)
	}

	fleet := swarmFleetMetricsJSON{
		Atespace:    atespace,
		TotalSwarms: len(resp.GetSwarms()),
		Truncated:   resp.GetNextPageToken() != "",
	}
	var (
		totalPrompt   int64
		totalDurSec   float64
		durSamples    int
		avgDenom      int
		byStrategy    = make(map[string]*swarmStrategyMetricsJSON)
		stratAvgDenom = make(map[string]int)
	)
	for _, sw := range resp.GetSwarms() {
		switch sw.GetState() {
		case v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED:
			fleet.Succeeded++
		case v1alpha1.SwarmState_SWARM_STATE_FAILED:
			fleet.Failed++
		case v1alpha1.SwarmState_SWARM_STATE_CANCELLED:
			fleet.Cancelled++
		case v1alpha1.SwarmState_SWARM_STATE_RUNNING:
			fleet.Running++
		case v1alpha1.SwarmState_SWARM_STATE_PENDING:
			fleet.Pending++
		}
		fleet.TotalTokens += sw.GetTotalTokens()
		fleet.NonCachedTokens += sw.GetNonCachedTokens()
		fleet.CachedTokens += sw.GetCachedTokens()
		fleet.TotalCostUSD += sw.GetEstimatedCostUsd()
		if sw.GetEscalated() {
			fleet.Escalated++
			if sw.GetEscalationImproved() {
				fleet.EscalationImproved++
			}
		}
		totalPrompt += sw.GetPromptTokens()
		fleet.Merged += int64(sw.GetMerged())
		fleet.Rejected += int64(sw.GetRejected())
		fleet.CancelledSiblings += int64(sw.GetCancelledSiblings())
		if sw.GetStartTime() != nil {
			if sw.GetFinishTime() != nil {
				totalDurSec += max(sw.GetFinishTime().AsTime().Sub(sw.GetStartTime().AsTime()).Seconds(), 0)
				durSamples++
			} else if sw.GetState() == v1alpha1.SwarmState_SWARM_STATE_RUNNING {
				totalDurSec += max(time.Since(sw.GetStartTime().AsTime()).Seconds(), 0)
				durSamples++
			}
		}
		strat := sw.GetResolvedStrategy()
		if strat == "" {
			strat = sw.GetMode()
		}
		if strat == "" {
			strat = "unknown"
		}
		sm := byStrategy[strat]
		if sm == nil {
			sm = &swarmStrategyMetricsJSON{Strategy: strat}
			byStrategy[strat] = sm
		}
		sm.Count++
		sm.TotalTokens += sw.GetTotalTokens()
		sm.TotalCostUSD += sw.GetEstimatedCostUsd()
		zeroTokenActive := (sw.GetState() == v1alpha1.SwarmState_SWARM_STATE_PENDING ||
			sw.GetState() == v1alpha1.SwarmState_SWARM_STATE_RUNNING) && sw.GetTotalTokens() == 0
		if !zeroTokenActive {
			avgDenom++
			stratAvgDenom[strat]++
		}
		if sw.GetState() == v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED {
			sm.Succeeded++
		} else if sw.GetState() == v1alpha1.SwarmState_SWARM_STATE_FAILED {
			sm.Failed++
		}
	}
	completed := fleet.Succeeded + fleet.Failed
	if completed > 0 {
		fleet.PassRatePercent = float64(fleet.Succeeded) * 100.0 / float64(completed)
	}
	if avgDenom > 0 {
		fleet.AvgTokens = float64(fleet.TotalTokens) / float64(avgDenom)
		fleet.AvgCostUSD = fleet.TotalCostUSD / float64(avgDenom)
	}
	if fleet.Succeeded > 0 {
		fleet.CostPerPassingUSD = fleet.TotalCostUSD / float64(fleet.Succeeded)
	}
	if totalPrompt > 0 {
		fleet.CacheHitPercent = float64(fleet.CachedTokens) * 100.0 / float64(totalPrompt)
	} else if fleet.TotalTokens > 0 {
		fleet.CacheHitPercent = float64(fleet.CachedTokens) * 100.0 / float64(fleet.TotalTokens)
	}
	if durSamples > 0 {
		fleet.AvgDurationSec = totalDurSec / float64(durSamples)
	}
	stratNames := make([]string, 0, len(byStrategy))
	for name := range byStrategy {
		stratNames = append(stratNames, name)
	}
	sort.Strings(stratNames)
	fleet.Strategies = make([]swarmStrategyMetricsJSON, 0, len(stratNames))
	for _, name := range stratNames {
		sm := byStrategy[name]
		if denom := stratAvgDenom[name]; denom > 0 {
			sm.AvgTokens = float64(sm.TotalTokens) / float64(denom)
			sm.AvgCostUSD = sm.TotalCostUSD / float64(denom)
		}
		if sm.Succeeded > 0 {
			sm.CostPerPassingUSD = sm.TotalCostUSD / float64(sm.Succeeded)
		}
		fleet.Strategies = append(fleet.Strategies, *sm)
	}

	if *asJSON {
		raw, err := json.MarshalIndent(fleet, "", "  ")
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintln(stdout, string(raw))
		if fleet.Truncated {
			_, _ = fmt.Fprintf(stderr, "Note: results truncated at --limit=%d; pass a higher --limit to aggregate more swarms.\n", *limit)
		}
		return nil
	}
	if fleet.TotalSwarms == 0 {
		_, _ = fmt.Fprintf(stdout, "No swarms found in atespace %q.\n", atespace)
		return nil
	}
	_, _ = fmt.Fprintf(stdout, "Atespace:          %s\n", fleet.Atespace)
	_, _ = fmt.Fprintf(stdout, "Swarms:            %d total (succeeded=%d failed=%d cancelled=%d running=%d pending=%d, pass_rate=%.1f%%)\n",
		fleet.TotalSwarms, fleet.Succeeded, fleet.Failed, fleet.Cancelled, fleet.Running, fleet.Pending, fleet.PassRatePercent)
	_, _ = fmt.Fprintf(stdout, "Tokens:            %d total (avg=%.0f/swarm, non_cached=%d, cached=%d, cache_hit=%.1f%%)\n",
		fleet.TotalTokens, fleet.AvgTokens, fleet.NonCachedTokens, fleet.CachedTokens, fleet.CacheHitPercent)
	perPassing := "n/a"
	if fleet.Succeeded > 0 {
		perPassing = fmt.Sprintf("$%.4f/passing-swarm", fleet.CostPerPassingUSD)
	}
	_, _ = fmt.Fprintf(stdout, "Cost (USD):        $%.4f total (avg=$%.4f/swarm, %s)\n",
		fleet.TotalCostUSD, fleet.AvgCostUSD, perPassing)
	if fleet.Escalated > 0 {
		_, _ = fmt.Fprintf(stdout, "Escalations:       %d fired (%d improved)\n", fleet.Escalated, fleet.EscalationImproved)
	}
	_, _ = fmt.Fprintf(stdout, "Avg Duration:      %.1fs\n", fleet.AvgDurationSec)
	_, _ = fmt.Fprintf(stdout, "Patches:           merged=%d rejected=%d cancelled_siblings=%d\n",
		fleet.Merged, fleet.Rejected, fleet.CancelledSiblings)
	if len(fleet.Strategies) > 0 {
		_, _ = fmt.Fprintln(stdout, "\nBy Strategy:")
		tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "  STRATEGY\tCOUNT\tSUCCEEDED\tFAILED\tTOTAL_TOKENS\tAVG_TOKENS\tTOTAL_USD\tAVG_USD")
		for _, sm := range fleet.Strategies {
			_, _ = fmt.Fprintf(tw, "  %s\t%d\t%d\t%d\t%d\t%.0f\t$%.4f\t$%.4f\n",
				sm.Strategy, sm.Count, sm.Succeeded, sm.Failed, sm.TotalTokens, sm.AvgTokens, sm.TotalCostUSD, sm.AvgCostUSD)
		}
		if err := tw.Flush(); err != nil {
			return err
		}
	}
	if fleet.Truncated {
		_, _ = fmt.Fprintf(stdout, "\nNote: showing first %d swarms (more available; pass a higher --limit to include older swarms).\n", fleet.TotalSwarms)
	}
	return nil
}

type swarmSummaryInfo struct {
	SwarmID            string
	ParentSwarmID      string
	State              string
	Strategy           string
	Merged             int32
	TotalTokens        int64
	NonCachedTokens    int64
	EstimatedCostUSD   float64
	Escalated          bool
	EscalationImproved bool
	Wall               time.Duration
	DiffBytes          int
	BestWorker         string
	BestScore          float64
	Error              string
}

func writeSwarmSummaryTable(w io.Writer, info swarmSummaryInfo) {
	_, _ = fmt.Fprintln(w, "\n--- Swarm Summary ---")
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintf(tw, "Swarm ID:\t%s\n", info.SwarmID)
	if info.ParentSwarmID != "" {
		_, _ = fmt.Fprintf(tw, "Parent Swarm:\t%s\n", info.ParentSwarmID)
	}
	_, _ = fmt.Fprintf(tw, "State:\t%s\n", info.State)
	_, _ = fmt.Fprintf(tw, "Strategy:\t%s\n", info.Strategy)
	_, _ = fmt.Fprintf(tw, "Merged:\t%d\n", info.Merged)
	_, _ = fmt.Fprintf(tw, "Total/NC Tokens:\t%d / %d (%s / %s)\n",
		info.TotalTokens, info.NonCachedTokens,
		formatCompactTokens(info.TotalTokens), formatCompactTokens(info.NonCachedTokens))
	_, _ = fmt.Fprintf(tw, "Est. Cost USD:\t$%.4f\n", info.EstimatedCostUSD)
	if info.Escalated {
		_, _ = fmt.Fprintf(tw, "Escalated:\ttrue (improved=%v)\n", info.EscalationImproved)
	}
	_, _ = fmt.Fprintf(tw, "Wall:\t%.1fs\n", max(info.Wall.Seconds(), 0))
	_, _ = fmt.Fprintf(tw, "Diff Bytes:\t%d\n", info.DiffBytes)
	if info.BestWorker != "" {
		_, _ = fmt.Fprintf(tw, "Best Worker:\t%s (score=%.4f)\n", info.BestWorker, info.BestScore)
	}
	if strings.TrimSpace(info.Error) != "" {
		_, _ = fmt.Fprintf(tw, "Error:\t%s\n", strings.TrimSpace(info.Error))
	}
	_ = tw.Flush()
}

func formatSwarmPhaseBadge(ev *v1alpha1.SwarmEvent) string {
	kind := strings.ToLower(strings.TrimSpace(ev.GetKind()))
	worker := strings.TrimSpace(ev.GetWorkerId())
	msg := strings.ToLower(ev.GetMessage())
	switch {
	case kind == "state":
		return "STATE"
	case kind == "budget":
		return "BUDGET"
	case kind == "error":
		return "ERROR"
	case strings.Contains(msg, "tournament round 1 matrix"):
		return "MATRIX"
	case worker == "synth-escalate" || strings.Contains(msg, "escalating to synth-escalate"):
		return "ESCAL"
	case worker == "w-test" || strings.HasPrefix(worker, "w-test-") || worker == "w-equiv":
		return "ORACLE"
	case worker == "w-review" || worker == "integrator-audit" || strings.Contains(msg, "spec auditor"):
		return "AUDIT"
	case strings.HasPrefix(worker, "synth-") || strings.HasPrefix(worker, "integrator-") || strings.HasPrefix(worker, "spec-synth-"):
		return "SYNTH"
	case len(worker) == 2 && worker[0] == 'b' && worker[1] >= '0' && worker[1] <= '9':
		return "BUILD"
	case strings.HasPrefix(worker, "spec-"):
		return "SPEC"
	case kind == "artifact":
		return "GATE"
	case kind == "finding":
		return "FINDING"
	case kind == "phase":
		return "PHASE"
	case kind == "worker":
		return "WORKER"
	default:
		if kind == "" {
			return "EVENT"
		}
		return strings.ToUpper(kind)
	}
}

func formatCompactTokens(n int64) string {
	switch {
	case n >= 1_000_000:
		return fmt.Sprintf("%.2fM", float64(n)/1_000_000)
	case n >= 1_000:
		return fmt.Sprintf("%.1fk", float64(n)/1_000)
	default:
		return fmt.Sprintf("%d", n)
	}
}

func formatSwarmEventLine(ev *v1alpha1.SwarmEvent, elapsed time.Duration) string {
	if elapsed < 0 {
		elapsed = 0
	}
	tsTag := fmt.Sprintf("[+%.1fs]", elapsed.Seconds())
	badge := formatSwarmPhaseBadge(ev)
	worker := strings.TrimSpace(ev.GetWorkerId())
	if worker == "" {
		worker = "swarm"
	}
	tok := formatCompactTokens(ev.GetTokensUsed())
	lines := strings.Split(strings.TrimRight(ev.GetMessage(), "\n"), "\n")
	head := ""
	if len(lines) > 0 {
		head = strings.TrimSpace(lines[0])
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "%-9s [%-7s] %-16s tok=%-7s %s", tsTag, badge, worker, tok, head)
	for _, cont := range lines[1:] {
		if trimmed := strings.TrimSpace(cont); trimmed != "" {
			fmt.Fprintf(&sb, "\n%-48s %s", "", trimmed)
		}
	}
	return sb.String()
}

func streamEventsToWriter(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace, id string, sinceSeq int64, w io.Writer) (time.Duration, error) {
	_, _ = fmt.Fprintf(w, "==> Swarm %s\n", id)
	var (
		hasStart  bool
		startTime time.Time
		lastTime  time.Time
	)
	lastSeq := sinceSeq
	const maxRetries = 5
	attempt := 0
	for {
		stream, err := sc.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{
			Atespace: atespace,
			Id:       id,
			SinceSeq: lastSeq,
		})
		if err != nil {
			if ctx.Err() != nil {
				return max(lastTime.Sub(startTime), 0), ctx.Err()
			}
			if isRetryableSwarmErr(err) && attempt < maxRetries {
				attempt++
				if serr := sleepContext(ctx, time.Duration(attempt)*200*time.Millisecond); serr != nil {
					return max(lastTime.Sub(startTime), 0), serr
				}
				continue
			}
			return max(lastTime.Sub(startTime), 0), fmt.Errorf("stream swarm events %s: %w", id, err)
		}
		for {
			ev, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				if !hasStart {
					return 0, nil
				}
				return max(lastTime.Sub(startTime), 0), nil
			}
			if err != nil {
				if ctx.Err() != nil {
					return max(lastTime.Sub(startTime), 0), ctx.Err()
				}
				if isRetryableSwarmErr(err) && attempt < maxRetries {
					attempt++
					break
				}
				return max(lastTime.Sub(startTime), 0), fmt.Errorf("receiving swarm event %s: %w", id, err)
			}
			// Reset consecutive retry counter after each successfully received event.
			attempt = 0
			if ev.GetSeq() <= lastSeq {
				continue
			}
			lastSeq = ev.GetSeq()
			evTime := time.Now()
			if ev.GetTimestamp() != nil {
				evTime = ev.GetTimestamp().AsTime()
			}
			if !hasStart {
				startTime = evTime
				hasStart = true
			}
			if evTime.After(lastTime) || lastTime.IsZero() {
				lastTime = evTime
			}
			_, _ = fmt.Fprintln(w, formatSwarmEventLine(ev, evTime.Sub(startTime)))
		}
		if serr := sleepContext(ctx, time.Duration(attempt)*200*time.Millisecond); serr != nil {
			return max(lastTime.Sub(startTime), 0), serr
		}
	}
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func isRetryableSwarmErr(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return true
	default:
		return false
	}
}

func collectDirFiles(root string) ([]*v1alpha1.File, error) {
	var rels []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if p == root {
			return nil
		}
		name := d.Name()
		if d.IsDir() {
			switch name {
			case ".git", ".ax", ".uniharness", "verify", "vendor":
				return filepath.SkipDir
			}
			if strings.HasPrefix(name, ".") {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(name, ".") || !d.Type().IsRegular() {
			return nil
		}
		rel, rerr := filepath.Rel(root, p)
		if rerr != nil {
			return rerr
		}
		rels = append(rels, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("collecting files from %s: %w", root, err)
	}
	sort.Strings(rels)

	files := make([]*v1alpha1.File, 0, len(rels))
	for _, rel := range rels {
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			return nil, fmt.Errorf("reading %s: %w", rel, err)
		}
		files = append(files, &v1alpha1.File{
			Path:    rel,
			Content: string(data),
		})
	}
	return files, nil
}

func applyPatchToDir(ctx context.Context, dir, patch string) error {
	cmd := exec.CommandContext(ctx, "git", "apply", "--whitespace=nowarn", "-")
	cmd.Dir = dir
	cmd.Stdin = strings.NewReader(patch)
	// If dir is not itself a git repo, stop git from walking upward into an
	// enclosing repository so relative patch paths resolve directly inside dir.
	if _, err := os.Stat(filepath.Join(dir, ".git")); err != nil {
		parent := filepath.Dir(dir)
		cmd.Env = append(os.Environ(), "GIT_CEILING_DIRECTORIES="+parent)
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("git apply in %s: %v (%s)", dir, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func parseOnePositional(fs *flag.FlagSet, args []string, label string) (string, error) {
	var pos []string
	for rest := args; ; {
		if err := fs.Parse(rest); err != nil {
			return "", err
		}
		if fs.NArg() == 0 {
			break
		}
		pos = append(pos, fs.Arg(0))
		rest = fs.Args()[1:]
	}
	if len(pos) != 1 {
		return "", fmt.Errorf("expected one %s, got %d", label, len(pos))
	}
	return pos[0], nil
}

func parseOptionalPositional(fs *flag.FlagSet, args []string, label string) (string, error) {
	var pos []string
	for rest := args; ; {
		if err := fs.Parse(rest); err != nil {
			return "", err
		}
		if fs.NArg() == 0 {
			break
		}
		pos = append(pos, fs.Arg(0))
		rest = fs.Args()[1:]
	}
	if len(pos) > 1 {
		return "", fmt.Errorf("expected at most one %s, got %d", label, len(pos))
	}
	if len(pos) == 0 {
		return "", nil
	}
	return pos[0], nil
}

func formatSwarmState(st v1alpha1.SwarmState) string {
	switch st {
	case v1alpha1.SwarmState_SWARM_STATE_PENDING:
		return "Pending"
	case v1alpha1.SwarmState_SWARM_STATE_RUNNING:
		return "Running"
	case v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED:
		return "Succeeded"
	case v1alpha1.SwarmState_SWARM_STATE_FAILED:
		return "Failed"
	case v1alpha1.SwarmState_SWARM_STATE_CANCELLED:
		return "Cancelled"
	default:
		return "Unspecified"
	}
}

func parseSwarmCSV(raw string, lower bool) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		v := strings.TrimSpace(part)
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

func parseSwarmState(raw string) (v1alpha1.SwarmState, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return v1alpha1.SwarmState_SWARM_STATE_UNSPECIFIED, nil
	case "pending":
		return v1alpha1.SwarmState_SWARM_STATE_PENDING, nil
	case "running":
		return v1alpha1.SwarmState_SWARM_STATE_RUNNING, nil
	case "succeeded":
		return v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED, nil
	case "failed":
		return v1alpha1.SwarmState_SWARM_STATE_FAILED, nil
	case "cancelled", "canceled":
		return v1alpha1.SwarmState_SWARM_STATE_CANCELLED, nil
	default:
		return v1alpha1.SwarmState_SWARM_STATE_UNSPECIFIED, fmt.Errorf("unknown swarm state %q", raw)
	}
}
