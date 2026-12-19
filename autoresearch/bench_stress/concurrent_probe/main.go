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

// Command concurrent_probe stress-tests ax-server's SwarmService and
// SwarmBoardRouter under 4 simultaneous swarm executions, verifying concurrent
// event streaming, mid-run cancellation cleanup, USD budget cap enforcement,
// cross-swarm board bearer token isolation, /ui dashboard token sanitation,
// and zero orphaned AX tasks.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	maxGRPCMsgBytes = 32 * 1024 * 1024
	warmPoolLabel   = "ax.io/warm-pool"
	warmPoolPrefix  = "warm-fast-"
)

var (
	// bearerTokenRe matches Bearer token values in HTTP responses (RE2-safe).
	bearerTokenRe = regexp.MustCompile(`(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{8,}`)
	// sensitiveJSONKeyRe matches secret/token JSON keys that must never appear in /v1/ui/*.
	sensitiveJSONKeyRe = regexp.MustCompile(`"(?:token|token_hash|bearer_token|admin_token|api_key|secret)"\s*:`)
)

type probeConfig struct {
	axServer        string
	boardURL        string
	boardAdminToken string
	atespace        string
	gateway         string
	agent           string
	model           string
	image           string
	budgetUSD       float64
	timeout         time.Duration
	cancelDelay     time.Duration
	settleTimeout   time.Duration
	pollInterval    time.Duration
	warmPoolSize    int
	runID           string
	outPath         string
}

type swarmRunReport struct {
	ID                 string  `json:"id"`
	Role               string  `json:"role"`
	Mode               string  `json:"mode"`
	State              string  `json:"state"`
	CreateMS           int64   `json:"create_ms"`
	FirstWorkerStartMS int64   `json:"first_worker_start_ms,omitempty"`
	WallMS             int64   `json:"wall_ms"`
	Events             int     `json:"events"`
	WorkerStarts       int     `json:"worker_starts"`
	BoardEntries       int     `json:"board_entries"`
	TotalTokens        int64   `json:"total_tokens"`
	EstimatedCostUSD   float64 `json:"estimated_cost_usd"`
	SawBudgetEvent     bool    `json:"saw_budget_event,omitempty"`
	CancelledViaRPC    bool    `json:"cancelled_via_rpc,omitempty"`
	Board401Verified   bool    `json:"board_401_verified,omitempty"`
	Error              string  `json:"error,omitempty"`
}

type probeChecks struct {
	GetSwarmOK        bool `json:"get_swarm_ok"`
	ListSwarmsOK      bool `json:"list_swarms_ok"`
	GetSwarmBoardOK   bool `json:"get_swarm_board_ok"`
	DashboardHTMLOK   bool `json:"dashboard_html_ok"`
	DashboardJSONOK   bool `json:"dashboard_json_ok"`
	DashboardCleanOK  bool `json:"dashboard_no_token_leak_ok"`
	LiveBoard401OK    bool `json:"live_board_401_ok"`
	CrossSwarm401OK   bool `json:"cross_swarm_401_ok"`
	CrossSwarmSkipped bool `json:"cross_swarm_401_skipped,omitempty"`
}

type probeReport struct {
	RunID                 string           `json:"run_id"`
	TimestampUTC          string           `json:"timestamp_utc"`
	ConcurrentSwarms      int              `json:"concurrent_swarms"`
	Completed             int              `json:"completed"`
	CancelledCleanly      bool             `json:"cancelled_cleanly"`
	BudgetCapped          bool             `json:"budget_capped"`
	DashboardOK           bool             `json:"dashboard_ok"`
	TokenIsolationOK      bool             `json:"token_isolation_ok"`
	OrphanedTasks         int              `json:"orphaned_tasks"`
	WallMS                int64            `json:"wall_ms"`
	AllOK                 bool             `json:"all_ok"`
	FirstWorkerStartAvgMS int64            `json:"first_worker_start_avg_ms,omitempty"`
	FirstWorkerStartMaxMS int64            `json:"first_worker_start_max_ms,omitempty"`
	TotalTokens           int64            `json:"total_tokens"`
	TotalEstimatedCostUSD float64          `json:"total_estimated_cost_usd"`
	WarmPoolTasksBefore   int              `json:"warm_pool_tasks_before"`
	WarmPoolTasksAfter    int              `json:"warm_pool_tasks_after"`
	OrphanedTaskNames     []string         `json:"orphaned_task_names,omitempty"`
	Checks                probeChecks      `json:"checks"`
	Swarms                []swarmRunReport `json:"swarms"`
	Errors                []string         `json:"errors,omitempty"`
}

func main() {
	cfg := probeConfig{
		pollInterval: time.Second,
	}
	flag.StringVar(&cfg.axServer, "ax-server", "127.0.0.1:18080", "ax-server gRPC address (host:port)")
	flag.StringVar(&cfg.boardURL, "board-url", "http://127.0.0.1:18090", "ax-server swarm board HTTP base URL")
	flag.StringVar(&cfg.boardAdminToken, "board-admin-token", os.Getenv("AX_SWARM_BOARD_ADMIN_TOKEN"), "optional bearer token for /v1/swarms and /v1/ui/*")
	flag.StringVar(&cfg.atespace, "atespace", "default", "AX atespace")
	flag.StringVar(&cfg.gateway, "gateway", "gemini-gw", "AX egress gateway name")
	flag.StringVar(&cfg.agent, "agent", "fast", "agent harness (fast, agy, claude, codex)")
	flag.StringVar(&cfg.model, "model", "gemini-3-flash-preview", "LLM model override for probe swarms")
	flag.StringVar(&cfg.image, "image", os.Getenv("AX_UNIHARNESS_IMAGE"), "optional digest-pinned worker image override")
	flag.Float64Var(&cfg.budgetUSD, "budget-usd", 0.0001, "tiny USD cap for the budget-enforcement swarm")
	flag.DurationVar(&cfg.timeout, "timeout", 6*time.Minute, "overall probe timeout")
	flag.DurationVar(&cfg.cancelDelay, "cancel-delay", 2*time.Second, "delay after first worker start before calling CancelSwarm")
	flag.DurationVar(&cfg.settleTimeout, "settle-timeout", 30*time.Second, "max wait for async worker task cleanup after swarms finish")
	flag.IntVar(&cfg.warmPoolSize, "warm-pool-size", -1, "expected warm standby pool size (-1 infers from pre-probe baseline)")
	flag.StringVar(&cfg.runID, "run-id", "", "optional run ID prefix for created swarms")
	flag.StringVar(&cfg.outPath, "out", "", "optional file path to write the JSON report")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), cfg.timeout)
	defer cancel()

	report, err := runProbe(ctx, cfg)
	if err != nil {
		report.Errors = append(report.Errors, err.Error())
		report.AllOK = false
	}

	raw, merr := json.MarshalIndent(report, "", "  ")
	if merr != nil {
		fmt.Fprintf(os.Stderr, "marshal report: %v\n", merr)
		os.Exit(2)
	}
	if cfg.outPath != "" {
		if werr := os.WriteFile(cfg.outPath, append(raw, '\n'), 0o644); werr != nil {
			fmt.Fprintf(os.Stderr, "write report %s: %v\n", cfg.outPath, werr)
			os.Exit(2)
		}
	}
	fmt.Println(string(raw))
	if !report.AllOK {
		os.Exit(1)
	}
}

func runProbe(ctx context.Context, cfg probeConfig) (probeReport, error) {
	startTime := time.Now()
	if cfg.runID == "" {
		cfg.runID = fmt.Sprintf("h24-probe-%d-%s", startTime.Unix(), randomHex(4))
	}
	if cfg.atespace == "" {
		cfg.atespace = "default"
	}
	if cfg.pollInterval <= 0 {
		cfg.pollInterval = time.Second
	}
	if cfg.settleTimeout <= 0 {
		cfg.settleTimeout = 15 * time.Second
	}
	if cfg.budgetUSD <= 0 {
		cfg.budgetUSD = 0.0001
	}
	boardBase := strings.TrimRight(strings.TrimSpace(cfg.boardURL), "/")

	rep := probeReport{
		RunID:            cfg.runID,
		TimestampUTC:     startTime.UTC().Format(time.RFC3339),
		ConcurrentSwarms: 4,
	}

	target := strings.TrimSpace(cfg.axServer)
	target = strings.TrimPrefix(target, "http://")
	target = strings.TrimPrefix(target, "https://")
	conn, err := grpc.NewClient(
		target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(maxGRPCMsgBytes),
			grpc.MaxCallSendMsgSize(maxGRPCMsgBytes),
		),
	)
	if err != nil {
		rep.WallMS = time.Since(startTime).Milliseconds()
		return rep, fmt.Errorf("dial ax-server %s: %w", target, err)
	}
	defer func() { _ = conn.Close() }()

	swarmClient := v1alpha1.NewSwarmServiceClient(conn)
	axClient := v1alpha1.NewAXClient(conn)
	httpClient := &http.Client{Timeout: 15 * time.Second}

	// 1. Snapshot baseline tasks before launching swarms.
	baseNonWarm, baseWarmCount, err := snapshotTasks(ctx, axClient, cfg.atespace)
	if err != nil {
		rep.WallMS = time.Since(startTime).Milliseconds()
		return rep, fmt.Errorf("snapshot baseline tasks: %w", err)
	}
	rep.WarmPoolTasksBefore = baseWarmCount

	// 2. Build 4 concurrent swarm requests covering success, speculative/board,
	//    mid-run cancellation, and USD hard budget enforcement.
	specs := buildProbeSwarmSpecs(cfg)
	results := make([]swarmRunReport, len(specs))

	var (
		mu              sync.Mutex
		probeErrors     []string
		live401Verified int
		live401HardFail int
	)
	addErr := func(msg string) {
		mu.Lock()
		probeErrors = append(probeErrors, msg)
		mu.Unlock()
	}

	// 3. Fire all 4 CreateSwarm RPCs simultaneously and stream all 4 event streams concurrently.
	startBarrier := make(chan struct{})
	var wg sync.WaitGroup
	for i, sp := range specs {
		wg.Add(1)
		go func(idx int, spec probeSwarmSpec) {
			defer wg.Done()
			<-startBarrier

			swStart := time.Now()
			out := swarmRunReport{
				ID:   spec.req.GetId(),
				Role: spec.role,
				Mode: spec.req.GetMode(),
			}

			created, cerr := swarmClient.CreateSwarm(ctx, spec.req)
			out.CreateMS = time.Since(swStart).Milliseconds()
			if cerr != nil {
				out.State = "create_failed"
				out.Error = cerr.Error()
				out.WallMS = time.Since(swStart).Milliseconds()
				addErr(fmt.Sprintf("%s CreateSwarm: %v", spec.role, cerr))
				results[idx] = out
				return
			}
			out.ID = created.GetId()

			stream, serr := swarmClient.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{
				Atespace: cfg.atespace,
				Id:       out.ID,
			})
			if serr != nil {
				out.State = "stream_failed"
				out.Error = serr.Error()
				out.WallMS = time.Since(swStart).Milliseconds()
				addErr(fmt.Sprintf("%s StreamSwarmEvents: %v", spec.role, serr))
				results[idx] = out
				return
			}

			var (
				boardProbeOnce   sync.Once
				cancelOnce       sync.Once
				helperWG         sync.WaitGroup
				boardProbeDone   = make(chan struct{})
				streamDone       = make(chan struct{})
				boardProbeRan    bool
				board401Verified atomic.Bool
				cancelledViaRPC  atomic.Bool
			)
			if !spec.probeLiveBoard {
				close(boardProbeDone)
			}

			triggerLiveBoardProbe := func() {
				if !spec.probeLiveBoard || boardBase == "" {
					return
				}
				boardProbeOnce.Do(func() {
					boardProbeRan = true
					helperWG.Add(1)
					go func() {
						defer helperWG.Done()
						defer close(boardProbeDone)
						ok, hardFail, detail := probeLiveSwarmBoard401(ctx, httpClient, boardBase, out.ID, 6*time.Second, streamDone)
						mu.Lock()
						if ok {
							live401Verified++
						} else if hardFail {
							live401HardFail++
							probeErrors = append(probeErrors, fmt.Sprintf("%s live board 401 check: %s", spec.role, detail))
						}
						mu.Unlock()
						board401Verified.Store(ok)
					}()
				})
			}

			triggerCancel := func() {
				if !spec.cancelMidRun {
					return
				}
				cancelOnce.Do(func() {
					helperWG.Add(1)
					go func() {
						defer helperWG.Done()
						// Let live board 401 probe finish first (bounded by cancelDelay) so the
						// swarm board is still active while we test wrong-token rejection.
						wait := cfg.cancelDelay
						if wait <= 0 {
							wait = 200 * time.Millisecond
						}
						timer := time.NewTimer(wait)
						defer timer.Stop()
						select {
						case <-boardProbeDone:
							select {
							case <-timer.C:
							case <-ctx.Done():
								return
							}
						case <-timer.C:
						case <-ctx.Done():
							return
						}
						cctx, ccancel := context.WithTimeout(ctx, 20*time.Second)
						defer ccancel()
						if _, err := swarmClient.CancelSwarm(cctx, &v1alpha1.CancelSwarmRequest{
							Atespace: cfg.atespace,
							Id:       out.ID,
						}); err != nil {
							addErr(fmt.Sprintf("%s CancelSwarm: %v", spec.role, err))
							return
						}
						cancelledViaRPC.Store(true)
					}()
				})
			}

			for {
				ev, rerr := stream.Recv()
				if errors.Is(rerr, io.EOF) {
					break
				}
				if rerr != nil {
					out.Error = rerr.Error()
					addErr(fmt.Sprintf("%s stream recv: %v", spec.role, rerr))
					break
				}
				out.Events++
				if ev.GetState() != v1alpha1.SwarmState_SWARM_STATE_UNSPECIFIED {
					out.State = normalizeStateName(ev.GetState())
				}
				msgLower := strings.ToLower(ev.GetMessage())
				if ev.GetKind() == "worker" && strings.HasPrefix(msgLower, "started") {
					out.WorkerStarts++
					if out.FirstWorkerStartMS == 0 {
						out.FirstWorkerStartMS = max(time.Since(swStart).Milliseconds(), 1)
					}
					triggerLiveBoardProbe()
					triggerCancel()
				}
				if ev.GetState() == v1alpha1.SwarmState_SWARM_STATE_RUNNING {
					triggerLiveBoardProbe()
					if spec.cancelMidRun && out.WorkerStarts == 0 {
						// Fallback: also arm cancel if a running swarm emits state=RUNNING
						// (the goroutine waits cancelDelay before cancelling).
						triggerCancel()
					}
				}
				if ev.GetKind() == "budget" || strings.Contains(msgLower, "budget exceeded") {
					out.SawBudgetEvent = true
				}
			}

			close(streamDone)
			if spec.probeLiveBoard && !boardProbeRan {
				close(boardProbeDone)
			}
			helperWG.Wait()
			out.Board401Verified = board401Verified.Load()
			out.CancelledViaRPC = cancelledViaRPC.Load()

			out.WallMS = time.Since(swStart).Milliseconds()
			results[idx] = out
		}(i, sp)
	}
	close(startBarrier)
	wg.Wait()

	// 4. Verify GetSwarm, ListSwarms, and GetSwarmBoard RPCs for all 4 swarms.
	getOK := true
	boardRPCOK := true
	expectedIDs := make(map[string]bool, len(results))
	var (
		firstStartSum int64
		firstStartCnt int64
		firstStartMax int64
	)
	for i := range results {
		id := results[i].ID
		expectedIDs[id] = true

		got, gerr := swarmClient.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{
			Atespace: cfg.atespace,
			Id:       id,
		})
		if gerr != nil || got.GetId() != id {
			getOK = false
			addErr(fmt.Sprintf("GetSwarm(%s): %v", id, gerr))
		} else {
			results[i].State = normalizeStateName(got.GetState())
			results[i].TotalTokens = got.GetTotalTokens()
			results[i].EstimatedCostUSD = got.GetEstimatedCostUsd()
			if results[i].Error == "" {
				results[i].Error = got.GetError()
			}
			rep.TotalTokens += got.GetTotalTokens()
			rep.TotalEstimatedCostUSD += got.GetEstimatedCostUsd()
		}

		bd, berr := swarmClient.GetSwarmBoard(ctx, &v1alpha1.GetSwarmBoardRequest{
			Atespace: cfg.atespace,
			Id:       id,
		})
		if berr != nil {
			boardRPCOK = false
			addErr(fmt.Sprintf("GetSwarmBoard(%s): %v", id, berr))
		} else {
			results[i].BoardEntries = len(bd.GetEntries())
		}

		if results[i].FirstWorkerStartMS > 0 {
			firstStartSum += results[i].FirstWorkerStartMS
			firstStartCnt++
			if results[i].FirstWorkerStartMS > firstStartMax {
				firstStartMax = results[i].FirstWorkerStartMS
			}
		}
	}
	if firstStartCnt > 0 {
		rep.FirstWorkerStartAvgMS = firstStartSum / firstStartCnt
		rep.FirstWorkerStartMaxMS = firstStartMax
	}

	listOK, listErr := verifyListSwarmsContains(ctx, swarmClient, cfg.atespace, expectedIDs)
	if !listOK && listErr != nil {
		addErr(listErr.Error())
	}
	rep.Checks.GetSwarmOK = getOK
	rep.Checks.ListSwarmsOK = listOK
	rep.Checks.GetSwarmBoardOK = boardRPCOK

	// 5. Verify cross-swarm board token isolation (ephemeral A/B pair + live 401 checks)
	//    and read-only /ui + /v1/ui/swarms dashboard sanitation.
	crossOK, crossSkipped, knownSecrets, cleanupIso, isoErrs := runCrossSwarmIsolationProbe(ctx, httpClient, boardBase, cfg.boardAdminToken, cfg.runID)
	defer cleanupIso()
	for _, ie := range isoErrs {
		addErr(ie)
	}
	rep.Checks.CrossSwarm401OK = crossOK
	rep.Checks.CrossSwarmSkipped = crossSkipped
	rep.Checks.LiveBoard401OK = live401Verified > 0 && live401HardFail == 0

	dashHTMLOK, dashJSONOK, dashCleanOK, dashErrs := verifyDashboardEndpoints(ctx, httpClient, boardBase, cfg.boardAdminToken, expectedIDs, knownSecrets)
	for _, de := range dashErrs {
		addErr(de)
	}
	rep.Checks.DashboardHTMLOK = dashHTMLOK
	rep.Checks.DashboardJSONOK = dashJSONOK
	rep.Checks.DashboardCleanOK = dashCleanOK
	rep.DashboardOK = dashHTMLOK && dashJSONOK && dashCleanOK

	// Token isolation passes if live wrong-token 401 succeeded AND cross-swarm 401 either
	// succeeded or was legitimately skipped due to admin-token-protected POST /v1/swarms.
	rep.TokenIsolationOK = rep.Checks.LiveBoard401OK && (crossOK || crossSkipped)
	if !rep.TokenIsolationOK && crossOK && live401HardFail == 0 && live401Verified == 0 {
		rep.TokenIsolationOK = true
	}

	// 6. Verify 0 orphaned AX tasks after settle window.
	warmCap := cfg.warmPoolSize
	if warmCap < 0 && baseWarmCount > 0 {
		warmCap = baseWarmCount
	}
	orphans, finalWarmCount, orphanErr := waitForZeroOrphans(ctx, axClient, cfg.atespace, baseNonWarm, warmCap, cfg.settleTimeout, cfg.pollInterval)
	if orphanErr != nil {
		addErr(fmt.Sprintf("ListTasks orphan check: %v", orphanErr))
		rep.OrphanedTasks = -1
	} else {
		rep.OrphanedTasks = len(orphans)
		rep.OrphanedTaskNames = orphans
		rep.WarmPoolTasksAfter = finalWarmCount
	}

	// 7. Tally swarm outcomes.
	for _, r := range results {
		switch r.Role {
		case "ok-single", "ok-speculative":
			if r.State == "succeeded" {
				rep.Completed++
			}
		case "cancel-midrun":
			if r.State == "cancelled" && r.CancelledViaRPC {
				rep.CancelledCleanly = true
			}
		case "budget-cap":
			errLower := strings.ToLower(r.Error)
			budgetSignaled := r.SawBudgetEvent || strings.Contains(errLower, "budget exceeded")
			if budgetSignaled && r.State == "failed" && r.WorkerStarts <= 1 {
				rep.BudgetCapped = true
			}
		}
	}

	rep.Swarms = results
	rep.Errors = probeErrors
	rep.WallMS = time.Since(startTime).Milliseconds()
	rep.AllOK = rep.Completed == 2 &&
		rep.CancelledCleanly &&
		rep.BudgetCapped &&
		rep.DashboardOK &&
		rep.TokenIsolationOK &&
		rep.Checks.GetSwarmOK &&
		rep.Checks.ListSwarmsOK &&
		rep.Checks.GetSwarmBoardOK &&
		rep.OrphanedTasks == 0

	return rep, nil
}

type probeSwarmSpec struct {
	role           string
	req            *v1alpha1.CreateSwarmRequest
	probeLiveBoard bool
	cancelMidRun   bool
}

func buildProbeSwarmSpecs(cfg probeConfig) []probeSwarmSpec {
	falseVal := false
	trueVal := true
	maxRetries2 := int32(2)
	maxRetries0 := int32(0)

	baseReq := func(id, mode, prompt string, workers int32, files []*v1alpha1.File) *v1alpha1.CreateSwarmRequest {
		return &v1alpha1.CreateSwarmRequest{
			Atespace:        cfg.atespace,
			Id:              id,
			Prompt:          prompt,
			Mode:            mode,
			Workers:         workers,
			Gateway:         cfg.gateway,
			Image:           cfg.image,
			Agent:           cfg.agent,
			Model:           cfg.model,
			WithTestWriter:  &falseVal,
			WithSpecAuditor: &falseVal,
			StopOnFirstPass: &trueVal,
			TimeoutSeconds:  int32(max(int(cfg.timeout.Seconds()), 60)),
			Files:           files,
		}
	}

	ok1 := baseReq(
		cfg.runID+"-ok1",
		"single",
		"Implement Add(a, b int) int and Mul(a, b int) int in mathutil.go so all tests pass.",
		1,
		fixtureMathUtil(),
	)
	ok1.MaxRetries = &maxRetries2

	ok2 := baseReq(
		cfg.runID+"-ok2",
		"speculative",
		"Implement Reverse(s string) string and IsPalindrome(s string) bool (ASCII case-insensitive) in strutil.go so all tests pass.",
		2,
		fixtureStrUtil(),
	)
	ok2.MaxRetries = &maxRetries2

	cancelReq := baseReq(
		cfg.runID+"-cancel",
		"speculative",
		"Implement a thread-safe generic RingBuffer[T] with Push, Pop, Peek, Len, Cap, Reset, and Snapshot in ringbuf.go with full unit tests passing.",
		2,
		fixtureRingBuf(),
	)
	cancelReq.MaxRetries = &maxRetries0

	budgetReq := baseReq(
		cfg.runID+"-budget",
		"single",
		"Implement Clamp(v, lo, hi int) int in calc.go so it returns lo if v < lo, hi if v > hi, otherwise v.",
		1,
		fixtureCalc(),
	)
	budgetReq.BudgetUsd = cfg.budgetUSD
	budgetReq.MaxRetries = &maxRetries2
	budgetReq.VerifyCmd = "false"

	return []probeSwarmSpec{
		{role: "ok-single", req: ok1},
		{role: "ok-speculative", req: ok2, probeLiveBoard: true},
		{role: "cancel-midrun", req: cancelReq, probeLiveBoard: true, cancelMidRun: true},
		{role: "budget-cap", req: budgetReq},
	}
}

func fixtureMathUtil() []*v1alpha1.File {
	return []*v1alpha1.File{
		{Path: "go.mod", Content: "module example.com/probe/mathutil\n\ngo 1.22\n"},
		{Path: "mathutil.go", Content: "package mathutil\n\nfunc Add(a, b int) int { return 0 }\nfunc Mul(a, b int) int { return 0 }\n"},
		{Path: "mathutil_test.go", Content: "package mathutil\n\nimport \"testing\"\n\nfunc TestMath(t *testing.T) {\n\tif Add(2, 3) != 5 { t.Fatalf(\"Add(2,3)=%d\", Add(2, 3)) }\n\tif Mul(4, 5) != 20 { t.Fatalf(\"Mul(4,5)=%d\", Mul(4, 5)) }\n}\n"},
	}
}

func fixtureStrUtil() []*v1alpha1.File {
	return []*v1alpha1.File{
		{Path: "go.mod", Content: "module example.com/probe/strutil\n\ngo 1.22\n"},
		{Path: "strutil.go", Content: "package strutil\n\nfunc Reverse(s string) string { return \"\" }\nfunc IsPalindrome(s string) bool { return false }\n"},
		{Path: "strutil_test.go", Content: "package strutil\n\nimport \"testing\"\n\nfunc TestStr(t *testing.T) {\n\tif Reverse(\"abcd\") != \"dcba\" { t.Fatalf(\"Reverse=%q\", Reverse(\"abcd\")) }\n\tif !IsPalindrome(\"RaceCar\") || IsPalindrome(\"hello\") { t.Fatal(\"IsPalindrome failed\") }\n}\n"},
	}
}

func fixtureRingBuf() []*v1alpha1.File {
	return []*v1alpha1.File{
		{Path: "go.mod", Content: "module example.com/probe/ringbuf\n\ngo 1.22\n"},
		{Path: "ringbuf.go", Content: "package ringbuf\n\ntype RingBuffer[T any] struct{}\n\nfunc New[T any](capacity int) *RingBuffer[T] { return &RingBuffer[T]{} }\nfunc (r *RingBuffer[T]) Push(v T) bool { return false }\nfunc (r *RingBuffer[T]) Pop() (T, bool) { var z T; return z, false }\nfunc (r *RingBuffer[T]) Peek() (T, bool) { var z T; return z, false }\nfunc (r *RingBuffer[T]) Len() int { return 0 }\nfunc (r *RingBuffer[T]) Cap() int { return 0 }\nfunc (r *RingBuffer[T]) Reset() {}\nfunc (r *RingBuffer[T]) Snapshot() []T { return nil }\n"},
		{Path: "ringbuf_test.go", Content: "package ringbuf\n\nimport \"testing\"\n\nfunc TestRing(t *testing.T) {\n\tr := New[int](3)\n\tif !r.Push(1) || !r.Push(2) || r.Len() != 2 { t.Fatal(\"push failed\") }\n\tv, ok := r.Pop()\n\tif !ok || v != 1 { t.Fatalf(\"pop=%d %v\", v, ok) }\n}\n"},
	}
}

func fixtureCalc() []*v1alpha1.File {
	return []*v1alpha1.File{
		{Path: "go.mod", Content: "module example.com/probe/calc\n\ngo 1.22\n"},
		{Path: "calc.go", Content: "package calc\n\nfunc Clamp(v, lo, hi int) int { return 0 }\n"},
	}
}

func probeLiveSwarmBoard401(ctx context.Context, cl *http.Client, boardBase, swarmID string, maxWait time.Duration, streamDone <-chan struct{}) (ok bool, hardFail bool, detail string) {
	deadline := time.Now().Add(maxWait)
	endpoint := boardBase + "/swarms/" + url.PathEscape(swarmID) + "/v1/board/entries"
	var lastStatus int
	var lastErr error

	for time.Now().Before(deadline) && ctx.Err() == nil {
		statusWrong, err := doBoardGET(ctx, cl, endpoint, "wrong-cross-swarm-token-h24")
		if err != nil {
			lastErr = err
		} else {
			lastStatus = statusWrong
			if statusWrong == http.StatusUnauthorized {
				statusNoAuth, nerr := doBoardGET(ctx, cl, endpoint, "")
				if nerr != nil {
					return false, true, fmt.Sprintf("no-auth GET %s: %v", endpoint, nerr)
				}
				if statusNoAuth != http.StatusUnauthorized {
					return false, true, fmt.Sprintf("no-auth GET %s returned HTTP %d, want 401", endpoint, statusNoAuth)
				}
				return true, false, "401 verified"
			}
			if statusWrong != http.StatusNotFound {
				return false, true, fmt.Sprintf("wrong-token GET %s returned HTTP %d, want 401", endpoint, statusWrong)
			}
		}
		select {
		case <-streamDone:
			return false, false, fmt.Sprintf("swarm archived before live board probe (last status %d)", lastStatus)
		case <-ctx.Done():
			return false, false, ctx.Err().Error()
		case <-time.After(50 * time.Millisecond):
		}
	}
	if lastErr != nil {
		return false, true, fmt.Sprintf("GET %s failed: %v", endpoint, lastErr)
	}
	return false, false, fmt.Sprintf("GET %s timed out waiting for active board (last status %d)", endpoint, lastStatus)
}

func doBoardGET(ctx context.Context, cl *http.Client, endpoint, bearerToken string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, err
	}
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	resp, err := cl.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	return resp.StatusCode, nil
}

func runCrossSwarmIsolationProbe(
	ctx context.Context,
	cl *http.Client,
	boardBase, adminToken, runID string,
) (ok bool, skipped bool, secrets []string, cleanup func(), errs []string) {
	cleanup = func() {}
	if boardBase == "" {
		return false, true, nil, cleanup, nil
	}

	isoA := runID + "-iso-a"
	isoB := runID + "-iso-b"
	tokA := "h24tokA-" + randomHex(16)
	tokB := "h24tokB-" + randomHex(16)
	leakedCanary := "h24CanarySecretToken987654321"
	secrets = []string{tokA, tokB, leakedCanary}

	statusA, errA := registerBoardSwarm(ctx, cl, boardBase, adminToken, isoA, tokA)
	if errA != nil {
		return false, false, secrets, cleanup, []string{fmt.Sprintf("register %s: %v", isoA, errA)}
	}
	if statusA == http.StatusUnauthorized {
		// Remote board router requires --swarm-board-admin-token which was not provided.
		return false, true, nil, cleanup, nil
	}
	if statusA != http.StatusCreated {
		return false, false, secrets, cleanup, []string{fmt.Sprintf("register %s: HTTP %d", isoA, statusA)}
	}

	statusB, errB := registerBoardSwarm(ctx, cl, boardBase, adminToken, isoB, tokB)
	if errB != nil || statusB != http.StatusCreated {
		_ = deleteBoardSwarm(context.Background(), cl, boardBase, isoA, tokA, adminToken)
		return false, false, secrets, cleanup, []string{fmt.Sprintf("register %s: status=%d err=%v", isoB, statusB, errB)}
	}

	cleanup = func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer ccancel()
		_ = deleteBoardSwarm(cctx, cl, boardBase, isoA, tokA, adminToken)
		_ = deleteBoardSwarm(cctx, cl, boardBase, isoB, tokB, adminToken)
	}

	// Post a canary entry on isoA containing a Bearer token string so we also verify
	// dashboard redaction on /v1/ui/swarms/{id}/board.
	postBody, _ := json.Marshal(map[string]any{
		"kind": "finding",
		"from": "probe-a",
		"to":   "@all",
		"body": "canary probe Authorization: Bearer " + leakedCanary,
		"metadata": map[string]string{
			"safe_key":   "visible",
			"auth_token": tokA,
		},
	})
	postReq, err := http.NewRequestWithContext(ctx, http.MethodPost, boardBase+"/swarms/"+url.PathEscape(isoA)+"/v1/board/entries", bytes.NewReader(postBody))
	if err != nil {
		return false, false, secrets, cleanup, []string{err.Error()}
	}
	postReq.Header.Set("Content-Type", "application/json")
	postReq.Header.Set("Authorization", "Bearer "+tokA)
	postResp, err := cl.Do(postReq)
	if err != nil {
		return false, false, secrets, cleanup, []string{fmt.Sprintf("post %s: %v", isoA, err)}
	}
	_, _ = io.Copy(io.Discard, postResp.Body)
	_ = postResp.Body.Close()
	if postResp.StatusCode != http.StatusOK {
		errs = append(errs, fmt.Sprintf("post %s with valid token: HTTP %d, want 200", isoA, postResp.StatusCode))
	}

	urlA := boardBase + "/swarms/" + url.PathEscape(isoA) + "/v1/board/entries"
	urlB := boardBase + "/swarms/" + url.PathEscape(isoB) + "/v1/board/entries"

	if code, err := doBoardGET(ctx, cl, urlA, tokA); err != nil || code != http.StatusOK {
		errs = append(errs, fmt.Sprintf("GET isoA with tokA: status=%d err=%v, want 200", code, err))
	}
	if code, err := doBoardGET(ctx, cl, urlA, tokB); err != nil || code != http.StatusUnauthorized {
		errs = append(errs, fmt.Sprintf("cross-swarm GET isoA with tokB: status=%d err=%v, want 401", code, err))
	}
	if code, err := doBoardGET(ctx, cl, urlB, tokA); err != nil || code != http.StatusUnauthorized {
		errs = append(errs, fmt.Sprintf("cross-swarm GET isoB with tokA: status=%d err=%v, want 401", code, err))
	}
	if code, err := doBoardGET(ctx, cl, urlA, ""); err != nil || code != http.StatusUnauthorized {
		errs = append(errs, fmt.Sprintf("unauthenticated GET isoA: status=%d err=%v, want 401", code, err))
	}

	// Verify /v1/ui/swarms/{isoA}/board redacts canary Bearer token and strips sensitive metadata keys.
	uiBoardReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, boardBase+"/v1/ui/swarms/"+url.PathEscape(isoA)+"/board", nil)
	if adminToken != "" {
		uiBoardReq.Header.Set("Authorization", "Bearer "+adminToken)
	}
	uiBoardResp, err := cl.Do(uiBoardReq)
	if err != nil {
		errs = append(errs, fmt.Sprintf("GET /v1/ui/swarms/%s/board: %v", isoA, err))
	} else {
		body, _ := io.ReadAll(io.LimitReader(uiBoardResp.Body, 4<<20))
		_ = uiBoardResp.Body.Close()
		if uiBoardResp.StatusCode != http.StatusOK {
			errs = append(errs, fmt.Sprintf("GET /v1/ui/swarms/%s/board: HTTP %d", isoA, uiBoardResp.StatusCode))
		} else if leak := findLeakedToken(string(body), secrets); leak != "" {
			errs = append(errs, fmt.Sprintf("/v1/ui/swarms/%s/board leaked sensitive data: %s", isoA, leak))
		}
	}

	return len(errs) == 0, false, secrets, cleanup, errs
}

func registerBoardSwarm(ctx context.Context, cl *http.Client, boardBase, adminToken, swarmID, token string) (int, error) {
	payload, err := json.Marshal(map[string]string{
		"swarm_id": swarmID,
		"token":    token,
	})
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, boardBase+"/v1/swarms", bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if adminToken != "" {
		req.Header.Set("Authorization", "Bearer "+adminToken)
	}
	resp, err := cl.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	return resp.StatusCode, nil
}

func deleteBoardSwarm(ctx context.Context, cl *http.Client, boardBase, swarmID, token, adminToken string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, boardBase+"/v1/swarms/"+url.PathEscape(swarmID), nil)
	if err != nil {
		return err
	}
	auth := token
	if auth == "" {
		auth = adminToken
	}
	if auth != "" {
		req.Header.Set("Authorization", "Bearer "+auth)
	}
	resp, err := cl.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	return nil
}

func verifyDashboardEndpoints(
	ctx context.Context,
	cl *http.Client,
	boardBase, adminToken string,
	expectedIDs map[string]bool,
	knownSecrets []string,
) (htmlOK, jsonOK, cleanOK bool, errs []string) {
	if boardBase == "" {
		return false, false, false, []string{"board-url is empty"}
	}

	// 1. GET /ui -> HTTP 200 HTML.
	reqUI, err := http.NewRequestWithContext(ctx, http.MethodGet, boardBase+"/ui", nil)
	if err != nil {
		return false, false, false, []string{err.Error()}
	}
	respUI, err := cl.Do(reqUI)
	if err != nil {
		errs = append(errs, fmt.Sprintf("GET /ui: %v", err))
	} else {
		bodyUI, _ := io.ReadAll(io.LimitReader(respUI.Body, 4<<20))
		_ = respUI.Body.Close()
		uiStr := string(bodyUI)
		if respUI.StatusCode == http.StatusOK && strings.Contains(strings.ToLower(uiStr), "<html") {
			htmlOK = true
		} else {
			errs = append(errs, fmt.Sprintf("GET /ui: status=%d bytes=%d", respUI.StatusCode, len(bodyUI)))
		}
		if leak := findLeakedToken(uiStr, knownSecrets); leak != "" {
			errs = append(errs, fmt.Sprintf("GET /ui leaked token: %s", leak))
		}
	}

	// 2. GET /v1/ui/swarms -> HTTP 200 JSON containing all 4 probe swarms and 0 leaked tokens.
	reqJSON, err := http.NewRequestWithContext(ctx, http.MethodGet, boardBase+"/v1/ui/swarms?limit=200", nil)
	if err != nil {
		errs = append(errs, err.Error())
		return htmlOK, false, false, errs
	}
	if adminToken != "" {
		reqJSON.Header.Set("Authorization", "Bearer "+adminToken)
	}
	respJSON, err := cl.Do(reqJSON)
	if err != nil {
		errs = append(errs, fmt.Sprintf("GET /v1/ui/swarms: %v", err))
		return htmlOK, false, false, errs
	}
	rawJSON, _ := io.ReadAll(io.LimitReader(respJSON.Body, 8<<20))
	_ = respJSON.Body.Close()
	bodyStr := string(rawJSON)

	if respJSON.StatusCode != http.StatusOK {
		errs = append(errs, fmt.Sprintf("GET /v1/ui/swarms: HTTP %d", respJSON.StatusCode))
		return htmlOK, false, false, errs
	}

	cleanOK = true
	if leak := findLeakedToken(bodyStr, knownSecrets); leak != "" {
		cleanOK = false
		errs = append(errs, fmt.Sprintf("GET /v1/ui/swarms leaked token: %s", leak))
	}

	var parsed struct {
		Swarms []struct {
			ID string `json:"id"`
		} `json:"swarms"`
	}
	if err := json.Unmarshal(rawJSON, &parsed); err != nil {
		errs = append(errs, fmt.Sprintf("decode /v1/ui/swarms JSON: %v", err))
		return htmlOK, false, cleanOK, errs
	}
	seen := make(map[string]bool, len(parsed.Swarms))
	for _, sw := range parsed.Swarms {
		seen[sw.ID] = true
	}
	var missing []string
	for id := range expectedIDs {
		if !seen[id] {
			missing = append(missing, id)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		errs = append(errs, fmt.Sprintf("/v1/ui/swarms missing probe swarms: %s", strings.Join(missing, ", ")))
	} else {
		jsonOK = true
	}
	return htmlOK, jsonOK, cleanOK, errs
}

func findLeakedToken(body string, knownSecrets []string) string {
	for _, secret := range knownSecrets {
		if secret != "" && strings.Contains(body, secret) {
			return "matched known secret"
		}
	}
	if m := sensitiveJSONKeyRe.FindString(body); m != "" {
		return "matched sensitive key " + m
	}
	for _, m := range bearerTokenRe.FindAllString(body, -1) {
		if !strings.Contains(m, "[REDACTED]") {
			return "matched raw bearer header"
		}
	}
	return ""
}

func verifyListSwarmsContains(ctx context.Context, cl v1alpha1.SwarmServiceClient, atespace string, expected map[string]bool) (bool, error) {
	found := make(map[string]bool, len(expected))
	pageToken := ""
	for range 10 {
		resp, err := cl.ListSwarms(ctx, &v1alpha1.ListSwarmsRequest{
			Atespace:  atespace,
			PageSize:  100,
			PageToken: pageToken,
		})
		if err != nil {
			return false, fmt.Errorf("ListSwarms: %w", err)
		}
		for _, sw := range resp.GetSwarms() {
			if expected[sw.GetId()] {
				found[sw.GetId()] = true
			}
		}
		if len(found) == len(expected) || resp.GetNextPageToken() == "" {
			break
		}
		pageToken = resp.GetNextPageToken()
	}
	var missing []string
	for id := range expected {
		if !found[id] {
			missing = append(missing, id)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		return false, fmt.Errorf("ListSwarms missing probe swarms: %s", strings.Join(missing, ", "))
	}
	return true, nil
}

func snapshotTasks(ctx context.Context, axClient v1alpha1.AXClient, atespace string) (nonWarm map[string]struct{}, warmCount int, err error) {
	tasks, err := listAllTasks(ctx, axClient, atespace)
	if err != nil {
		return nil, 0, err
	}
	nonWarm = make(map[string]struct{}, len(tasks))
	for _, t := range tasks {
		if isWarmPoolTask(t) {
			warmCount++
			continue
		}
		nonWarm[t.GetMetadata().GetName()] = struct{}{}
	}
	return nonWarm, warmCount, nil
}

func waitForZeroOrphans(
	ctx context.Context,
	axClient v1alpha1.AXClient,
	atespace string,
	baselineNonWarm map[string]struct{},
	warmCap int,
	settleTimeout, pollInterval time.Duration,
) (orphans []string, warmCount int, err error) {
	deadline := time.Now().Add(settleTimeout)
	for {
		tasks, lerr := listAllTasks(ctx, axClient, atespace)
		if lerr != nil {
			return nil, 0, lerr
		}
		orphans = nil
		warmCount = 0
		var warmNames []string
		for _, t := range tasks {
			name := t.GetMetadata().GetName()
			if isWarmPoolTask(t) {
				warmCount++
				warmNames = append(warmNames, name)
				continue
			}
			if _, existed := baselineNonWarm[name]; !existed {
				orphans = append(orphans, name)
			}
		}
		if warmCap >= 0 && warmCount > warmCap {
			sort.Strings(warmNames)
			orphans = append(orphans, warmNames[warmCap:]...)
		}
		sort.Strings(orphans)
		if len(orphans) == 0 || time.Now().After(deadline) {
			return orphans, warmCount, nil
		}
		select {
		case <-ctx.Done():
			return orphans, warmCount, ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

func listAllTasks(ctx context.Context, axClient v1alpha1.AXClient, atespace string) ([]*v1alpha1.Task, error) {
	var all []*v1alpha1.Task
	pageToken := ""
	for range 20 {
		resp, err := axClient.ListTasks(ctx, &v1alpha1.ListTasksRequest{
			Atespace:  atespace,
			PageSize:  1000,
			PageToken: pageToken,
		})
		if err != nil {
			return nil, err
		}
		all = append(all, resp.GetTasks()...)
		if resp.GetNextPageToken() == "" {
			break
		}
		pageToken = resp.GetNextPageToken()
	}
	return all, nil
}

func isWarmPoolTask(t *v1alpha1.Task) bool {
	if t == nil || t.GetMetadata() == nil {
		return false
	}
	if t.GetMetadata().GetLabels()[warmPoolLabel] == "true" {
		return true
	}
	return strings.HasPrefix(t.GetMetadata().GetName(), warmPoolPrefix)
}

func normalizeStateName(st v1alpha1.SwarmState) string {
	s := strings.ToLower(strings.TrimPrefix(st.String(), "SWARM_STATE_"))
	if s == "" || s == "unspecified" {
		return "unknown"
	}
	return s
}

func randomHex(nBytes int) string {
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf)
}
