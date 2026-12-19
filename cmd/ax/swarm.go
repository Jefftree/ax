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
  run [flags]             Submit a swarm from a directory, stream events, apply diff, and emit JSON summary
  get <id>                Show detailed status and metrics for a swarm
  list [--state <state>]  List swarms in the active atespace
  watch <id>              Stream real-time events for a swarm until completion
  diff <id>               Fetch (or --apply <dir>) the verified unified diff for a swarm
  cancel <id>             Cancel a pending or running swarm`

const swarmMaxMsgBytes = 32 * 1024 * 1024

func isSwarmHelpOrEmpty(args []string) (help bool, err error) {
	if len(args) == 0 {
		return true, errors.New("missing swarm subcommand")
	}
	switch args[0] {
	case "-h", "--help", "help":
		return true, nil
	case "run", "get", "list", "watch", "diff", "cancel":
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
	case "run":
		return runSwarmRun(ctx, sc, atespace, args, stdout, stderr)
	case "get":
		return runSwarmGet(ctx, sc, atespace, args, stdout)
	case "list":
		return runSwarmList(ctx, sc, atespace, args, stdout)
	case "watch":
		return runSwarmWatch(ctx, sc, atespace, args, stdout)
	case "diff":
		return runSwarmDiff(ctx, sc, atespace, args, stdout, stderr)
	case "cancel":
		return runSwarmCancel(ctx, sc, atespace, args, stdout)
	default:
		return fmt.Errorf("unknown swarm subcommand %q", sub)
	}
}

type swarmRunJSON struct {
	SwarmID           string  `json:"swarm_id,omitempty"`
	Tokens            int64   `json:"tokens"`
	PromptTokens      int64   `json:"prompt_tokens,omitempty"`
	OutputTokens      int64   `json:"output_tokens,omitempty"`
	CachedTokens      int64   `json:"cached_tokens,omitempty"`
	ThoughtTokens     int64   `json:"thought_tokens,omitempty"`
	NonCachedTokens   int64   `json:"non_cached_tokens,omitempty"`
	Error             string  `json:"error,omitempty"`
	Strategy          string  `json:"strategy"`
	Merged            int     `json:"merged"`
	CancelledSiblings int     `json:"cancelled_siblings"`
	BestScore         float64 `json:"best_score,omitempty"`
	State             string  `json:"state,omitempty"`
}

func runSwarmRun(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ax swarm run", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		dir                 = fs.String("dir", ".", "target repository or task directory")
		promptText          = fs.String("prompt", "", "task prompt text (if empty, reads --prompt-file or <dir>/PROMPT.md)")
		promptFile          = fs.String("prompt-file", "", "path to prompt file (defaults to <dir>/PROMPT.md when --prompt is empty)")
		swarmID             = fs.String("id", "", "optional client-chosen swarm ID")
		mode                = fs.String("mode", "auto", "execution mode: auto, collab, tournament, speculative, or single")
		workers             = fs.Int("workers", 0, "number of parallel workers (0 uses mode default)")
		rounds              = fs.Int("rounds", 0, "multi-round synthesis rounds")
		gateway             = fs.String("gateway", "", "AX egress gateway name")
		image               = fs.String("image", os.Getenv("AX_UNIHARNESS_IMAGE"), "digest-pinned container image")
		agentName           = fs.String("agent", "", "default agent harness (fast, agy, claude, codex)")
		agentCoordinator    = fs.String("agent-coordinator", "", "agent harness override for coordinator/auditor")
		agentWorker         = fs.String("agent-worker", "", "agent harness override for workers")
		agentIntegrator     = fs.String("agent-integrator", "", "agent harness override for integrator/synthesizer")
		builderAgents       = fs.String("builder-agents", "", "comma-separated round-robin agent harnesses for parallel builders (e.g. fast,agy)")
		modelName           = fs.String("model", "", "default model override")
		modelCoordinator    = fs.String("model-coordinator", "", "model override for coordinator")
		modelWorker         = fs.String("model-worker", "", "model override for workers")
		modelIntegrator     = fs.String("model-integrator", "", "model override for integrator/synthesizer")
		modelAuditor        = fs.String("model-auditor", "", "model override for adversarial spec auditor (w-review)")
		builderModels       = fs.String("builder-models", "", "comma-separated round-robin models for parallel builders (e.g. gemini-3-flash-preview,gemini-4-neon)")
		thinkingLevel       = fs.String("thinking-level", "", "Gemini thinking level (MINIMAL, LOW, MEDIUM, HIGH)")
		thinkingLevelWorker = fs.String("thinking-level-worker", "", "Gemini thinking level for parallel workers")
		budgetTokens        = fs.Int64("budget-tokens", 0, "hard cumulative token budget (0 = unlimited)")
		wallBudget          = fs.Duration("wall-budget", 0, "wall-clock budget for phase partitioning (e.g. 460s)")
		timeout             = fs.Duration("timeout", 0, "hard wall-clock timeout (e.g. 15m)")
		withTestWriter      = fs.Bool("with-test-writer", true, "spawn parallel test-writer worker")
		withSpecAuditor     = fs.Bool("with-spec-auditor", true, "run adversarial spec auditor in collab mode")
		useFork             = fs.Bool("fork", true, "spawn workers via ForkSession from a warm base session")
		stopOnFirstPass     = fs.Bool("stop-on-first-pass", true, "cancel remaining speculative workers on first passing SCORE >= 1.0")
		preferTournament    = fs.Bool("prefer-tournament", false, "when --mode=auto, route non-single tasks to tournament")
		autoSingleThreshold = fs.Int("auto-single-threshold", 0, "auto-single byte threshold for small Go repos")
		maxRetries          = fs.Int("max-retries", -1, "max retries per worker on gate rejection (<0 uses server default)")
		maxTurns            = fs.Int("max-turns", 0, "max LLM turns per worker")
		workspaceName       = fs.String("workspace", "", "optional pre-created AX Workspace name")
		verifyCmd           = fs.String("verify", "", "verification shell command")
		fastCheck           = fs.String("fast-check", "", "optional fast pre-check shell command")
		liveBoardURL        = fs.String("live-board-url", "", "optional live board base URL override")
		fidelity            = fs.String("fidelity", "", "snapshot fidelity: memory, rootfs, or volumes")
		watch               = fs.Bool("watch", true, "stream events live until completion and fetch/apply diff")
		apply               = fs.Bool("apply", true, "apply the verified diff back to --dir when --watch is true")
	)

	if err := fs.Parse(args); err != nil {
		return err
	}

	absDir, err := filepath.Abs(*dir)
	if err != nil {
		return err
	}
	prompt := strings.TrimSpace(*promptText)
	if prompt == "" {
		pp := strings.TrimSpace(*promptFile)
		if pp == "" {
			pp = filepath.Join(absDir, "PROMPT.md")
		}
		data, rerr := os.ReadFile(pp)
		if rerr != nil {
			return fmt.Errorf("prompt is required (pass --prompt or --prompt-file; reading %s: %w)", pp, rerr)
		}
		prompt = string(data)
	}

	files, err := collectDirFiles(absDir)
	if err != nil {
		return err
	}

	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { visited[f.Name] = true })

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
		BuilderAgents:       parseSwarmCSV(*builderAgents, true),
		Model:               strings.TrimSpace(*modelName),
		ModelCoordinator:    strings.TrimSpace(*modelCoordinator),
		ModelWorker:         strings.TrimSpace(*modelWorker),
		ModelIntegrator:     strings.TrimSpace(*modelIntegrator),
		ModelAuditor:        strings.TrimSpace(*modelAuditor),
		BuilderModels:       parseSwarmCSV(*builderModels, false),
		ThinkingLevel:       strings.TrimSpace(*thinkingLevel),
		ThinkingLevelWorker: strings.TrimSpace(*thinkingLevelWorker),
		BudgetTokens:        *budgetTokens,
		WallBudgetSeconds:   int32(wallBudget.Seconds()),
		TimeoutSeconds:      int32(timeout.Seconds()),
		Files:               files,
		WorkspaceName:       strings.TrimSpace(*workspaceName),
		VerifyCmd:           strings.TrimSpace(*verifyCmd),
		FastCheck:           strings.TrimSpace(*fastCheck),
		LiveBoardUrl:        strings.TrimSpace(*liveBoardURL),
		PreferTournament:    *preferTournament,
		AutoSingleThreshold: int32(*autoSingleThreshold),
		MaxTurns:            int32(*maxTurns),
		Fidelity:            strings.TrimSpace(*fidelity),
	}
	if visited["with-test-writer"] {
		v := *withTestWriter
		req.WithTestWriter = &v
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
	if *maxRetries >= 0 {
		v := int32(*maxRetries)
		req.MaxRetries = &v
	}

	created, err := sc.CreateSwarm(ctx, req)
	if err != nil {
		return fmt.Errorf("create swarm: %w", err)
	}
	if !*watch {
		_, _ = fmt.Fprintf(stdout, "swarm.ax.io/%s created\n", created.GetId())
		return nil
	}

	if err := streamEventsToWriter(ctx, sc, atespace, created.GetId(), 0, stderr); err != nil {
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
	if *apply && strings.TrimSpace(diffResp.GetDiff()) != "" {
		applyErr = applyPatchToDir(ctx, absDir, diffResp.GetDiff())
	}

	errMsg := diffResp.GetError()
	if applyErr != nil {
		if errMsg != "" {
			errMsg += "; "
		}
		errMsg += applyErr.Error()
	}

	summary := swarmRunJSON{
		SwarmID:           created.GetId(),
		Tokens:            diffResp.GetTotalTokens(),
		PromptTokens:      diffResp.GetPromptTokens(),
		OutputTokens:      diffResp.GetOutputTokens(),
		CachedTokens:      diffResp.GetCachedTokens(),
		ThoughtTokens:     diffResp.GetThoughtTokens(),
		NonCachedTokens:   diffResp.GetNonCachedTokens(),
		Error:             errMsg,
		Strategy:          diffResp.GetStrategy(),
		Merged:            int(diffResp.GetMerged()),
		CancelledSiblings: int(diffResp.GetCancelledSiblings()),
		BestScore:         diffResp.GetBestScore(),
		State:             formatSwarmState(diffResp.GetState()),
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

func runSwarmGet(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace string, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("ax swarm get", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	output := fs.String("o", "", "output format: json or yaml")

	id, err := parseOnePositional(fs, args, "swarm id")
	if err != nil {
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
		if sw.GetBudgetTokens() > 0 {
			_, _ = fmt.Fprintf(stdout, "Budget Tokens:    %d\n", sw.GetBudgetTokens())
		}
		if sw.GetCreateTime() != nil {
			_, _ = fmt.Fprintf(stdout, "Created:          %s\n", sw.GetCreateTime().AsTime().Format(time.RFC3339))
		}
		if sw.GetFinishTime() != nil {
			_, _ = fmt.Fprintf(stdout, "Finished:         %s\n", sw.GetFinishTime().AsTime().Format(time.RFC3339))
		}
		if sw.GetError() != "" {
			_, _ = fmt.Fprintf(stdout, "Error:            %s\n", sw.GetError())
		}
		return nil
	default:
		return fmt.Errorf("unsupported output format %q (want json or yaml)", *output)
	}
}

func runSwarmList(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace string, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("ax swarm list", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	stateFlag := fs.String("state", "", "filter by state: pending, running, succeeded, failed, or cancelled")
	pageSize := fs.Int("limit", 50, "maximum number of swarms to return")
	if err := fs.Parse(args); err != nil {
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
	_, _ = fmt.Fprintln(tw, "ID\tSTATE\tSTRATEGY\tWORKERS\tMERGED\tTOKENS\tSCORE\tAGE")
	for _, sw := range resp.GetSwarms() {
		strategy := sw.GetResolvedStrategy()
		if strategy == "" {
			strategy = sw.GetMode()
		}
		age := "<unknown>"
		if sw.GetCreateTime() != nil {
			age = formatAge(time.Since(sw.GetCreateTime().AsTime()))
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%d\t%d\t%.3f\t%s\n",
			sw.GetId(),
			formatSwarmState(sw.GetState()),
			strategy,
			sw.GetWorkers(),
			sw.GetMerged(),
			sw.GetTotalTokens(),
			sw.GetBestScore(),
			age,
		)
	}
	return tw.Flush()
}

func runSwarmWatch(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace string, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("ax swarm watch", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	sinceSeq := fs.Int64("since-seq", 0, "replay events after sequence number")

	id, err := parseOnePositional(fs, args, "swarm id")
	if err != nil {
		return err
	}
	return streamEventsToWriter(ctx, sc, atespace, id, *sinceSeq, stdout)
}

func runSwarmDiff(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ax swarm diff", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	applyDir := fs.String("apply", "", "apply the diff directly to the given directory")

	id, err := parseOnePositional(fs, args, "swarm id")
	if err != nil {
		return err
	}
	resp, err := sc.GetSwarmDiff(ctx, &v1alpha1.GetSwarmDiffRequest{Atespace: atespace, Id: id})
	if err != nil {
		return fmt.Errorf("get swarm diff %s: %w", id, err)
	}
	if strings.TrimSpace(*applyDir) != "" {
		if strings.TrimSpace(resp.GetDiff()) == "" {
			_, _ = fmt.Fprintf(stderr, "swarm %s has an empty diff\n", id)
			return nil
		}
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

func runSwarmCancel(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace string, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("ax swarm cancel", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	id, err := parseOnePositional(fs, args, "swarm id")
	if err != nil {
		return err
	}
	sw, err := sc.CancelSwarm(ctx, &v1alpha1.CancelSwarmRequest{Atespace: atespace, Id: id})
	if err != nil {
		return fmt.Errorf("cancel swarm %s: %w", id, err)
	}
	_, _ = fmt.Fprintf(stdout, "swarm.ax.io/%s %s\n", sw.GetId(), strings.ToLower(formatSwarmState(sw.GetState())))
	return nil
}

func streamEventsToWriter(ctx context.Context, sc v1alpha1.SwarmServiceClient, atespace, id string, sinceSeq int64, w io.Writer) error {
	shortID := id
	if len(shortID) > 8 {
		shortID = shortID[:8]
	}
	lastSeq := sinceSeq
	const maxRetries = 5
	for attempt := 0; ; attempt++ {
		stream, err := sc.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{
			Atespace: atespace,
			Id:       id,
			SinceSeq: lastSeq,
		})
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if isRetryableSwarmErr(err) && attempt < maxRetries {
				time.Sleep(time.Duration(attempt+1) * 200 * time.Millisecond)
				continue
			}
			return fmt.Errorf("stream swarm events %s: %w", id, err)
		}
		for {
			ev, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if isRetryableSwarmErr(err) && attempt < maxRetries {
					break
				}
				return fmt.Errorf("receiving swarm event %s: %w", id, err)
			}
			if ev.GetSeq() <= lastSeq {
				continue
			}
			lastSeq = ev.GetSeq()
			ts := ""
			if ev.GetTimestamp() != nil {
				ts = ev.GetTimestamp().AsTime().Local().Format("15:04:05")
			}
			worker := ev.GetWorkerId()
			if worker == "" {
				worker = "swarm"
			}
			_, _ = fmt.Fprintf(w, "[%s %s #%d %s/%s tokens=%d] %s\n",
				ts, shortID, ev.GetSeq(), ev.GetKind(), worker, ev.GetTokensUsed(), ev.GetMessage())
		}
		time.Sleep(time.Duration(attempt+1) * 200 * time.Millisecond)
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
