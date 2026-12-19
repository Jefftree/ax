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
	"bytes"
	"context"
	"encoding/json"
	"math"
	"net"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/orchestrator"
	swarmservice "github.com/google/ax/internal/swarm/service"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestH28OfflineSwarmPlanMainDispatchWithoutClusterOrKubectl(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "ax")
	if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build ax: %v\n%s", err, string(out))
	}

	repoDir := writeSampleTaskDir(t)
	emptyHome := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Strip PATH, KUBECONFIG, AX_SERVER, and HOME so tunnel.EnsureServerURL / kubectl would fail if reached.
	cmd := exec.CommandContext(ctx, binary, "swarm", "plan", "--dir", repoDir, "--json")
	cmd.Env = []string{
		"HOME=" + emptyHome,
		"KUBECONFIG=" + filepath.Join(emptyHome, "nonexistent-kubeconfig"),
		"AX_SERVER=",
		"PATH=/nonexistent",
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("offline ax swarm plan failed: %v\nstdout:\n%s\nstderr:\n%s", err, stdout.String(), stderr.String())
	}

	var plan orchestrator.RepoPlan
	if err := json.Unmarshal(stdout.Bytes(), &plan); err != nil {
		t.Fatalf("invalid plan JSON: %v\nstdout:\n%s", err, stdout.String())
	}
	if plan.Strategy == "" || plan.Workers <= 0 {
		t.Fatalf("unexpected offline plan: %+v", plan)
	}
}

func TestH28CLITempThinkingBudgetAndFlagHelpStderr(t *testing.T) {
	var (
		mu       sync.Mutex
		captured *v1alpha1.CreateSwarmRequest
	)
	svc := swarmservice.New(swarmservice.Options{
		Store:       swarmservice.NewMemorySwarmStore(),
		TempBaseDir: t.TempDir(),
		BackendFactory: func(_ context.Context, _ string, req *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			mu.Lock()
			captured = req
			mu.Unlock()
			return cliMockBackend{fn: func(_ context.Context, _ orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				return orchestrator.WorkerResult{Summary: "ok", Tokens: 10}, nil
			}}, nil, nil
		},
	})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gsrv := grpc.NewServer()
	v1alpha1.RegisterSwarmServiceServer(gsrv, svc)
	go func() { _ = gsrv.Serve(lis) }()
	t.Cleanup(func() {
		svc.Close()
		gsrv.Stop()
		_ = lis.Close()
	})
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	sc := v1alpha1.NewSwarmServiceClient(conn)

	dir := writeSampleTaskDir(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var stdout, stderr bytes.Buffer
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "run", []string{
		"--dir", dir,
		"--mode", "single",
		"--temp", "0.35",
		"--thinking-budget", "2048",
		"--with-test-writer=false",
		"--with-spec-auditor=false",
		"--watch=false",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("run with --temp and --thinking-budget: %v", err)
	}

	var gotReq *v1alpha1.CreateSwarmRequest
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		gotReq = captured
		mu.Unlock()
		if gotReq != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if gotReq == nil || gotReq.Temperature == nil || gotReq.GetTemperature() != 0.35 {
		t.Fatalf("Temperature = %v, want 0.35", gotReq.GetTemperature())
	}
	if gotReq.ThinkingBudget == nil || gotReq.GetThinkingBudget() != 2048 {
		t.Fatalf("ThinkingBudget = %v, want 2048", gotReq.GetThinkingBudget())
	}

	// Verify --help prints to stderr (not discarded) and exits cleanly on all subcommands.
	for _, sub := range []string{"get", "list", "watch", "diff", "cancel", "board", "metrics"} {
		stdout.Reset()
		stderr.Reset()
		if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, sub, []string{"--help"}, &stdout, &stderr); err != nil {
			t.Fatalf("ax swarm %s --help returned error: %v", sub, err)
		}
		if !strings.Contains(stderr.String(), "Usage of ax swarm "+sub) {
			t.Fatalf("ax swarm %s --help did not print usage to stderr; got:\n%s", sub, stderr.String())
		}
	}
}

func TestH28CLIBoardOracleCollapseDiffEmptyWatchAndMetricsMath(t *testing.T) {
	store := swarmservice.NewMemorySwarmStore()
	ctx := context.Background()
	now := time.Now().UTC()

	// Seed representative swarms directly in store for board, diff, and metrics tests.
	if err := store.CreateSwarm(ctx, &v1alpha1.Swarm{
		Id:               "sw-oracle",
		Atespace:         v1alpha1.DefaultAtespace,
		State:            v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED,
		Mode:             "tournament",
		ResolvedStrategy: "tournament",
		Workers:          2,
		TotalTokens:      1000,
		PromptTokens:     800,
		CachedTokens:     200,
		NonCachedTokens:  800,
		EstimatedCostUsd: 0.20,
		StartTime:        timestamppb.New(now.Add(-40 * time.Second)),
		FinishTime:       timestamppb.New(now.Add(-10 * time.Second)),
		CreateTime:       timestamppb.New(now.Add(-45 * time.Second)),
	}); err != nil {
		t.Fatal(err)
	}
	oracleSrc := "package demo\n// RAW_ORACLE_SOURCE_MARKER\nimport \"testing\"\nfunc TestSpec_One(t *testing.T) {}\n"
	claimExp := now.Add(5 * time.Minute)
	if err := store.SaveBoard(ctx, v1alpha1.DefaultAtespace, "sw-oracle", []board.Entry{
		{
			Seq:       1,
			Kind:      board.KindArtifact,
			From:      "w-test-spec",
			To:        "@all",
			Body:      oracleSrc,
			CreatedAt: now.Add(-30 * time.Second),
			Metadata: map[string]string{
				"oracle_file":            "swarm_contract_spec_test.go",
				"oracle_asserting_tests": "6",
				"oracle_total_tests":     "8",
			},
		},
	}, []board.Claim{
		{Path: "calc.go", Owner: "b1", ExpiresAt: claimExp},
	}); err != nil {
		t.Fatal(err)
	}

	// Failed swarm with empty diff.
	if err := store.CreateSwarm(ctx, &v1alpha1.Swarm{
		Id:               "sw-failed-nodiff",
		Atespace:         v1alpha1.DefaultAtespace,
		State:            v1alpha1.SwarmState_SWARM_STATE_FAILED,
		Mode:             "tournament",
		ResolvedStrategy: "tournament",
		Workers:          2,
		TotalTokens:      500,
		NonCachedTokens:  500,
		EstimatedCostUsd: 0.10,
		Error:            "compile error in worker",
		StartTime:        timestamppb.New(now.Add(-20 * time.Second)),
		FinishTime:       timestamppb.New(now.Add(-10 * time.Second)),
		CreateTime:       timestamppb.New(now.Add(-25 * time.Second)),
	}); err != nil {
		t.Fatal(err)
	}
	// Cancelled swarm: must NOT count in pass-rate denominator.
	if err := store.CreateSwarm(ctx, &v1alpha1.Swarm{
		Id:               "sw-cancelled",
		Atespace:         v1alpha1.DefaultAtespace,
		State:            v1alpha1.SwarmState_SWARM_STATE_CANCELLED,
		Mode:             "tournament",
		ResolvedStrategy: "tournament",
		TotalTokens:      300,
		NonCachedTokens:  300,
		EstimatedCostUsd: 0.06,
		Error:            "cancelled",
		StartTime:        timestamppb.New(now.Add(-15 * time.Second)),
		FinishTime:       timestamppb.New(now.Add(-5 * time.Second)),
		CreateTime:       timestamppb.New(now.Add(-16 * time.Second)),
	}); err != nil {
		t.Fatal(err)
	}
	// Running 0-token swarm: live duration should be > 0, and must NOT dilute AvgTokens / AvgCostUSD.
	if err := store.CreateSwarm(ctx, &v1alpha1.Swarm{
		Id:               "sw-running-zero",
		Atespace:         v1alpha1.DefaultAtespace,
		State:            v1alpha1.SwarmState_SWARM_STATE_RUNNING,
		Mode:             "tournament",
		ResolvedStrategy: "tournament",
		TotalTokens:      0,
		EstimatedCostUsd: 0,
		StartTime:        timestamppb.New(now.Add(-25 * time.Second)),
		CreateTime:       timestamppb.New(now.Add(-26 * time.Second)),
	}); err != nil {
		t.Fatal(err)
	}
	// Pending 0-token swarm: must NOT dilute AvgTokens / AvgCostUSD.
	if err := store.CreateSwarm(ctx, &v1alpha1.Swarm{
		Id:               "sw-pending-zero",
		Atespace:         v1alpha1.DefaultAtespace,
		State:            v1alpha1.SwarmState_SWARM_STATE_PENDING,
		Mode:             "tournament",
		ResolvedStrategy: "tournament",
		TotalTokens:      0,
		EstimatedCostUsd: 0,
		CreateTime:       timestamppb.New(now.Add(-5 * time.Second)),
	}); err != nil {
		t.Fatal(err)
	}

	svc := swarmservice.New(swarmservice.Options{Store: store})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gsrv := grpc.NewServer()
	v1alpha1.RegisterSwarmServiceServer(gsrv, svc)
	go func() { _ = gsrv.Serve(lis) }()
	t.Cleanup(func() {
		svc.Close()
		gsrv.Stop()
		_ = lis.Close()
	})
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	sc := v1alpha1.NewSwarmServiceClient(conn)

	// 1. `ax swarm board` collapses oracle_file body by default and prints raw source with --full.
	var stdout, stderr bytes.Buffer
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "board", []string{"sw-oracle"}, &stdout, &stderr); err != nil {
		t.Fatalf("board default: %v", err)
	}
	wantSummary := "[oracle file: swarm_contract_spec_test.go, "
	if !strings.Contains(stdout.String(), wantSummary) || !strings.Contains(stdout.String(), "asserting=6/8]") {
		t.Fatalf("expected collapsed oracle summary, got:\n%s", stdout.String())
	}
	if strings.Contains(stdout.String(), "RAW_ORACLE_SOURCE_MARKER") {
		t.Fatalf("raw oracle source should be collapsed by default:\n%s", stdout.String())
	}
	wantLocalExp := claimExp.Local().Format(time.RFC3339)
	if !strings.Contains(stdout.String(), wantLocalExp) {
		t.Fatalf("expected claim expiry in local time %q, got:\n%s", wantLocalExp, stdout.String())
	}

	stdout.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "board", []string{"sw-oracle", "--full"}, &stdout, &stderr); err != nil {
		t.Fatalf("board --full: %v", err)
	}
	if !strings.Contains(stdout.String(), "RAW_ORACLE_SOURCE_MARKER") {
		t.Fatalf("expected raw oracle source with --full, got:\n%s", stdout.String())
	}

	// 2. `ax swarm diff` prints clear empty-state diagnostic on stderr and keeps stdout empty.
	stdout.Reset()
	stderr.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "diff", []string{"sw-failed-nodiff"}, &stdout, &stderr); err != nil {
		t.Fatalf("diff empty: %v", err)
	}
	if stdout.Len() != 0 {
		t.Fatalf("expected empty stdout for empty diff, got %q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "swarm sw-failed-nodiff is Failed; no diff available: compile error in worker") {
		t.Fatalf("unexpected empty diff diagnostic on stderr: %q", stderr.String())
	}

	// 3. `ax swarm watch` exits non-zero on FAILED and CANCELLED.
	for _, id := range []string{"sw-failed-nodiff", "sw-cancelled"} {
		stdout.Reset()
		stderr.Reset()
		if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "watch", []string{id}, &stdout, &stderr); err == nil {
			t.Fatalf("expected ax swarm watch %s to exit non-zero", id)
		}
	}

	// 4. `ax swarm metrics <running-id>` computes live elapsed duration > 0.
	stdout.Reset()
	stderr.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "metrics", []string{"sw-running-zero", "--json"}, &stdout, &stderr); err != nil {
		t.Fatalf("metrics running single: %v", err)
	}
	var singleM swarmSingleMetricsJSON
	if err := json.Unmarshal(stdout.Bytes(), &singleM); err != nil {
		t.Fatalf("unmarshal single metrics: %v", err)
	}
	if singleM.DurationSeconds < 20 {
		t.Fatalf("expected live Running DurationSeconds >= 20, got %.2f", singleM.DurationSeconds)
	}

	// 5. Fleet metrics math:
	//    - Succeeded=1, Failed=1, Cancelled=1 -> pass_rate = 1/(1+1) = 50.0% (NOT 33.3%!)
	//    - TotalTokens = 1000+500+300 = 1800 across 3 non-zero-active swarms -> AvgTokens = 600 (NOT 1800/5 = 360!)
	//    - TotalCostUSD = 0.20+0.10+0.06 = 0.36 across 3 non-zero-active swarms -> AvgCostUSD = 0.12 (NOT 0.36/5 = 0.072!)
	stdout.Reset()
	stderr.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "metrics", []string{"--json"}, &stdout, &stderr); err != nil {
		t.Fatalf("metrics fleet json: %v", err)
	}
	var fleetM swarmFleetMetricsJSON
	if err := json.Unmarshal(stdout.Bytes(), &fleetM); err != nil {
		t.Fatalf("unmarshal fleet metrics: %v", err)
	}
	if math.Abs(fleetM.PassRatePercent-50.0) > 0.01 {
		t.Fatalf("PassRatePercent = %.2f, want 50.0 (excluding Cancelled)", fleetM.PassRatePercent)
	}
	if math.Abs(fleetM.AvgTokens-600.0) > 0.01 {
		t.Fatalf("AvgTokens = %.2f, want 600.0 (excluding 0-token Pending/Running)", fleetM.AvgTokens)
	}
	if math.Abs(fleetM.AvgCostUSD-0.12) > 0.0001 {
		t.Fatalf("AvgCostUSD = %.4f, want 0.1200 (excluding 0-token Pending/Running)", fleetM.AvgCostUSD)
	}
	if fleetM.Truncated {
		t.Fatal("expected Truncated=false when all swarms fit within default limit")
	}

	// 6. Pagination truncation note when NextPageToken != "".
	stdout.Reset()
	stderr.Reset()
	if err := executeSwarmSubcommand(ctx, sc, v1alpha1.DefaultAtespace, "metrics", []string{"--limit", "2"}, &stdout, &stderr); err != nil {
		t.Fatalf("metrics --limit 2: %v", err)
	}
	if !strings.Contains(stdout.String(), "showing first 2 swarms") {
		t.Fatalf("expected truncation note in human metrics output, got:\n%s", stdout.String())
	}
}

type flakySwarmStreamServer struct {
	v1alpha1.UnimplementedSwarmServiceServer
	streamCalls atomic.Int32
}

func (f *flakySwarmStreamServer) StreamSwarmEvents(req *v1alpha1.StreamSwarmEventsRequest, stream v1alpha1.SwarmService_StreamSwarmEventsServer) error {
	call := f.streamCalls.Add(1)
	nextSeq := req.GetSinceSeq() + 1
	// Emit 1 event per call and drop with Unavailable for the first 7 calls (> maxRetries=5!).
	// Because retry counter resets after every received event, all 7 drops must recover cleanly.
	state := v1alpha1.SwarmState_SWARM_STATE_RUNNING
	if call >= 8 {
		state = v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED
	}
	if err := stream.Send(&v1alpha1.SwarmEvent{
		Seq:       nextSeq,
		Kind:      "state",
		WorkerId:  "orchestrator",
		Message:   "step",
		State:     state,
		Timestamp: timestamppb.Now(),
	}); err != nil {
		return err
	}
	if call < 8 {
		return status.Error(codes.Unavailable, "transient proxy reset")
	}
	return nil
}

func (f *flakySwarmStreamServer) GetSwarmDiff(_ context.Context, _ *v1alpha1.GetSwarmDiffRequest) (*v1alpha1.GetSwarmDiffResponse, error) {
	return &v1alpha1.GetSwarmDiffResponse{State: v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED, Strategy: "single"}, nil
}

func (f *flakySwarmStreamServer) GetSwarm(_ context.Context, _ *v1alpha1.GetSwarmRequest) (*v1alpha1.Swarm, error) {
	return &v1alpha1.Swarm{Id: "sw-flaky", State: v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED}, nil
}

func TestH28StreamEventsResetsRetryCounterOnProgress(t *testing.T) {
	flaky := &flakySwarmStreamServer{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gsrv := grpc.NewServer()
	v1alpha1.RegisterSwarmServiceServer(gsrv, flaky)
	go func() { _ = gsrv.Serve(lis) }()
	t.Cleanup(func() {
		gsrv.Stop()
		_ = lis.Close()
	})
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	sc := v1alpha1.NewSwarmServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var out bytes.Buffer
	if _, err := streamEventsToWriter(ctx, sc, v1alpha1.DefaultAtespace, "sw-flaky", 0, &out); err != nil {
		t.Fatalf("expected streamEventsToWriter to survive 7 spaced transient drops, got: %v", err)
	}
	if flaky.streamCalls.Load() != 8 {
		t.Fatalf("stream calls = %d, want 8", flaky.streamCalls.Load())
	}
}
