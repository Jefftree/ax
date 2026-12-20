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

package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/orchestrator"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestH28ServerSideOpinionatedDefaultsAndAutoFallback(t *testing.T) {
	var (
		mu    sync.Mutex
		tasks = make(map[string]orchestrator.WorkerTask)
	)
	svc := New(Options{
		Store:                  NewMemorySwarmStore(),
		TempBaseDir:            t.TempDir(),
		DefaultAgent:           "fast",
		DefaultModel:           "gemini-3-flash-preview",
		DefaultAuditorModel:    "gemini-pro-latest",
		DefaultEscalationModel: "gemini-4-carbon",
		DefaultGateway:         "gemini-gw",
		BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return funcWorkerBackend{fn: func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				mu.Lock()
				tasks[task.WorkerID] = task
				mu.Unlock()
				switch task.WorkerID {
				case "w-test-spec":
					src := "package calc\nimport \"testing\"\nfunc TestSpec_Add(t *testing.T) { if Add(2, 3) != 5 { t.Fatal(\"bad\") } }\n"
					return orchestrator.WorkerResult{Summary: "spec", Tokens: 50}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)
				case "w-test-chaos":
					src := "package calc\nimport \"testing\"\nfunc TestChaos_Add(t *testing.T) { if Add(0, 0) != 0 { t.Fatal(\"bad\") } }\n"
					return orchestrator.WorkerResult{Summary: "chaos", Tokens: 50}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(src), 0o644)
				case "w-review":
					return orchestrator.WorkerResult{Summary: `{"gaps":[]}`, Tokens: 40}, nil
				case "b1", "b2", "synth-r2":
					// Write a non-empty but still wrong implementation so synth-escalate fires using DefaultEscalationModel.
					broken := "package calc\n\nfunc Add(a, b int) int { return a * b }\n"
					return orchestrator.WorkerResult{Summary: "wrong", Tokens: 50}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(broken), 0o644)
				case "synth-escalate":
					fixed := "package calc\n\nfunc Add(a, b int) int { return a + b }\n"
					return orchestrator.WorkerResult{Summary: "fixed via escalation", Tokens: 100}, os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(fixed), 0o644)
				default:
					return orchestrator.WorkerResult{Summary: "noop", Tokens: 10}, nil
				}
			}}, nil, nil
		},
	})
	cl := startTestSwarmGRPCServer(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	// Zero-flag request: omits Agent, Model, ModelAuditor, EscalationModel, Gateway.
	withSA := true
	created, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:              "swarm-h28-defaults",
		Prompt:          "Fix Add in calc.go to return a + b.",
		Mode:            "tournament",
		Workers:         2,
		Rounds:          1,
		WithSpecAuditor: &withSA,
		Files:           sampleGoFiles(),
	})
	if err != nil {
		t.Fatalf("CreateSwarm: %v", err)
	}
	if created.GetGateway() != "gemini-gw" {
		t.Fatalf("Gateway = %q, want gemini-gw from server DefaultGateway", created.GetGateway())
	}

	st, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: created.GetId()})
	if err != nil {
		t.Fatalf("StreamSwarmEvents: %v", err)
	}
	for {
		if _, err := st.Recv(); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("Recv: %v", err)
		}
	}

	got, err := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: created.GetId()})
	if err != nil {
		t.Fatalf("GetSwarm: %v", err)
	}
	if got.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED || !got.GetEscalated() || !got.GetEscalationImproved() {
		t.Fatalf("expected SUCCEEDED with escalation improved, got state=%v escalated=%v improved=%v err=%q",
			got.GetState(), got.GetEscalated(), got.GetEscalationImproved(), got.GetError())
	}

	mu.Lock()
	defer mu.Unlock()
	if b1 := tasks["b1"]; b1.Agent != "fast" || b1.Model != "gemini-3-flash-preview" {
		t.Fatalf("b1 = (agent=%q model=%q), want (fast, gemini-3-flash-preview)", b1.Agent, b1.Model)
	}
	if esc := tasks["synth-escalate"]; esc.Agent != "fast" || esc.Model != "gemini-4-carbon" {
		t.Fatalf("synth-escalate = (agent=%q model=%q), want (fast, gemini-4-carbon)", esc.Agent, esc.Model)
	} else if !slices.Equal(esc.FallbackModels, []string{"gemini-3-flash-preview"}) {
		t.Fatalf("synth-escalate FallbackModels = %v, want [gemini-3-flash-preview]", esc.FallbackModels)
	}
	aud, ok := tasks["w-review"]
	if !ok {
		t.Fatalf("expected w-review auditor to run with DefaultAuditorModel; ran workers=%v", tasks)
	}
	if aud.Model != "gemini-pro-latest" {
		t.Fatalf("w-review model = %q, want gemini-pro-latest", aud.Model)
	}
	if !slices.Equal(aud.FallbackModels, []string{"gemini-3-flash-preview"}) {
		t.Fatalf("w-review FallbackModels = %v, want [gemini-3-flash-preview]", aud.FallbackModels)
	}

	// Verify allSwarmAgentsFastWithEscalation respects non-fast server default escalation models.
	if allSwarmAgentsFastWithEscalation(&v1alpha1.CreateSwarmRequest{}, "fast", "agy/gemini-3.1-pro-low") {
		t.Fatal("expected agy server default escalation model to disable FastImage")
	}
	if !allSwarmAgentsFastWithEscalation(&v1alpha1.CreateSwarmRequest{}, "fast", "gemini-4-carbon") {
		t.Fatal("expected fast-harness server default escalation model to keep FastImage")
	}
}

func TestH28MilestoneLogWriterForwardsAndCapsEvents(t *testing.T) {
	store := NewMemorySwarmStore()
	svc := New(Options{Store: store})
	defer svc.Close()

	ctx := context.Background()
	if err := store.CreateSwarm(ctx, &v1alpha1.Swarm{
		Id:       "swarm-milestone-1",
		Atespace: v1alpha1.DefaultAtespace,
		State:    v1alpha1.SwarmState_SWARM_STATE_RUNNING,
	}); err != nil {
		t.Fatal(err)
	}

	w := svc.newMilestoneLogWriter(v1alpha1.DefaultAtespace, "swarm-milestone-1")
	lines := []string{
		"[b1] [fastagent] turn=1 dur=500ms tools=read_file tokens=100\n",                                    // noise -> dropped
		"[b1] [fastagent] fallback from=gemini-4-carbon to=gemini-3-flash-preview reason=http_503\n",        // kept
		"[b2] [fastagent] restored best compiling checkpoint (pass=4 fail=0)\n",                             // kept
		"[synth-r2] [axbackend] sandbox crashed (RST_STREAM); retrying worker synth-r2 with GOMAXPROCS=2\n", // kept
		"[w-review] replacing crashed session sess-1 with fresh session\n",                                  // kept
	}
	for _, l := range lines {
		if _, err := w.Write([]byte(l)); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}

	// Flood 100 more milestone lines to verify hard cap at maxMilestoneLogEvents (64).
	for i := range 100 {
		_, _ = fmt.Fprintf(w, "[b1] [fastagent] fallback from=m1 to=m2 reason=burst_%d\n", i)
	}

	events, err := store.ListEvents(ctx, v1alpha1.DefaultAtespace, "swarm-milestone-1", 0)
	if err != nil {
		t.Fatalf("ListEvents: %v", err)
	}
	if len(events) != maxMilestoneLogEvents {
		t.Fatalf("emitted %d milestone events, want hard cap %d", len(events), maxMilestoneLogEvents)
	}
	if events[0].GetWorkerId() != "b1" || !strings.Contains(events[0].GetMessage(), "[fastagent] fallback") {
		t.Fatalf("unexpected event[0]: worker=%q msg=%q", events[0].GetWorkerId(), events[0].GetMessage())
	}
	if events[1].GetWorkerId() != "b2" || !strings.Contains(events[1].GetMessage(), "[fastagent] restored") {
		t.Fatalf("unexpected event[1]: worker=%q msg=%q", events[1].GetWorkerId(), events[1].GetMessage())
	}
	if events[2].GetWorkerId() != "synth-r2" || !strings.Contains(events[2].GetMessage(), "sandbox crashed") {
		t.Fatalf("unexpected event[2]: worker=%q msg=%q", events[2].GetWorkerId(), events[2].GetMessage())
	}
	if events[3].GetWorkerId() != "w-review" || !strings.Contains(events[3].GetMessage(), "replacing crashed session") {
		t.Fatalf("unexpected event[3]: worker=%q msg=%q", events[3].GetWorkerId(), events[3].GetMessage())
	}
	for _, ev := range events {
		if strings.Contains(ev.GetMessage(), "tools=read_file") {
			t.Fatalf("noisy non-milestone line leaked into SwarmEvents: %q", ev.GetMessage())
		}
	}
}

func TestH28SandboxVerifyTransientCrashRetryAndDynamicTTL(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package p\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	crashCases := []struct {
		name string
		err  error
	}{
		{"unavailable", status.Error(codes.Unavailable, "transport closed")},
		{"rst_stream", errors.New("stream error: RST_STREAM code=INTERNAL_ERROR")},
		{"task_crashed", status.Error(codes.Internal, "session actor TASK_STATE_CRASHED")},
		{"transport_closing", errors.New("rpc error: transport is closing")},
		{"eof", io.EOF},
	}

	for _, tc := range crashCases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			fakeAgent := &pooledMockAgentServer{
				execHandler: func(_ context.Context, _ *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error) {
					if calls.Add(1) == 1 {
						return nil, tc.err
					}
					return &v1alpha1.ExecSessionResponse{ExitCode: 0, Stdout: []byte("ok after crash retry\n")}, nil
				},
			}
			inproc, err := NewInProcClients(nil, fakeAgent)
			if err != nil {
				t.Fatal(err)
			}
			defer inproc.Close()

			runner, err := NewSandboxVerifyRunner(SandboxVerifyConfig{
				AgentClient: inproc.AgentClient,
				SwarmID:     "swarm-crash-" + tc.name,
				TTLSeconds:  1020,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = runner.Close(context.Background()) }()

			out, err := runner.Run(context.Background(), dir, nil, []string{"go", "test", "./..."})
			if err != nil || out != "ok after crash retry\n" {
				t.Fatalf("expected single crash retry to succeed, out=%q err=%v", out, err)
			}
			fakeAgent.mu.Lock()
			created := len(fakeAgent.createdIDs)
			deleted := len(fakeAgent.deletedIDs)
			fakeAgent.mu.Unlock()
			if created != 2 {
				t.Fatalf("created sessions = %d, want 2 (broken slot replaced)", created)
			}
			if deleted != 1 {
				t.Fatalf("deleted broken sessions = %d, want 1", deleted)
			}
		})
	}

	t.Run("defaultVerifyRunnerFactory sets dynamic TTL > 600s for 15m swarm", func(t *testing.T) {
		fakeAX := &fakeInProcAXServer{}
		fakeAgent := &fakeInProcAgentServer{stdout: []byte("ok\n")}
		inproc, err := NewInProcClients(fakeAX, fakeAgent)
		if err != nil {
			t.Fatal(err)
		}
		defer inproc.Close()

		svc := New(Options{
			InProc:            inproc,
			DefaultImage:      "example.com/uni@sha256:1111111111111111111111111111111111111111111111111111111111111111",
			DefaultFastImage:  "example.com/fast@sha256:2222222222222222222222222222222222222222222222222222222222222222",
			DefaultGateway:    "gemini-gw",
			SandboxVerifyMode: "true",
			DefaultTimeout:    15 * time.Minute,
		})
		defer svc.Close()

		vr, closeVR, err := svc.defaultVerifyRunnerFactory(context.Background(), "swarm-ttl-1", &v1alpha1.CreateSwarmRequest{
			Gateway: "gemini-gw",
		})
		if err != nil {
			t.Fatalf("defaultVerifyRunnerFactory: %v", err)
		}
		defer func() { _ = closeVR(context.Background()) }()

		if _, err := vr(context.Background(), dir, nil, []string{"go", "test", "./..."}); err != nil {
			t.Fatalf("vr: %v", err)
		}
		if len(fakeAgent.createdReqs) != 1 {
			t.Fatalf("createdReqs = %d, want 1", len(fakeAgent.createdReqs))
		}
		req := fakeAgent.createdReqs[0]
		if req.GetTtlSeconds() != 1020 {
			t.Fatalf("verifier session TtlSeconds = %d, want 1020 (900s + 120s buffer)", req.GetTtlSeconds())
		}
		if req.GetGateway() != nil {
			t.Fatalf("verifier session Gateway = %+v, want nil (zero egress by default)", req.GetGateway())
		}
		if req.GetLabels()["ax.io/egress"] != "none" || req.GetLabels()["ax-swarm/role"] != "verifier" {
			t.Fatalf("verifier session labels = %v, want ax.io/egress=none and ax-swarm/role=verifier", req.GetLabels())
		}
	})
}

func TestH28ContinueClearsBuilderModelsAndSmartPersistsWorkersAndSkipsFork(t *testing.T) {
	// 1. ContinueSwarm clears stale BuilderModels when --model override is set.
	parent := &v1alpha1.Swarm{Id: "p1", Mode: "tournament", Prompt: "base prompt"}
	parentReq := &v1alpha1.CreateSwarmRequest{
		Prompt:           "base prompt",
		Mode:             "tournament",
		Model:            "gemini-3-flash-preview",
		ModelCoordinator: "gemini-3-flash-preview",
		ModelWorker:      "gemini-3-flash-preview",
		ModelIntegrator:  "gemini-4-carbon",
		BuilderModels:    []string{"gemini-3-flash-preview", "gemini-4-neon"},
	}
	childOverride := buildContinuationRequest(v1alpha1.DefaultAtespace, parent, parentReq, "", []board.Entry{}, &v1alpha1.ContinueSwarmRequest{
		ParentSwarmId: "p1",
		Model:         "gemini-pro-latest",
	})
	if childOverride.GetModel() != "gemini-pro-latest" {
		t.Fatalf("child Model = %q, want gemini-pro-latest", childOverride.GetModel())
	}
	if len(childOverride.GetBuilderModels()) != 0 {
		t.Fatalf("expected BuilderModels cleared on --model override, got %v", childOverride.GetBuilderModels())
	}
	if childOverride.GetModelCoordinator() != "" || childOverride.GetModelWorker() != "" || childOverride.GetModelIntegrator() != "" {
		t.Fatalf("expected per-role models cleared on --model override, got %+v", childOverride)
	}

	childInherit := buildContinuationRequest(v1alpha1.DefaultAtespace, parent, parentReq, "", nil, &v1alpha1.ContinueSwarmRequest{
		ParentSwarmId: "p1",
		Prompt:        "keep models",
	})
	if !slices.Equal(childInherit.GetBuilderModels(), []string{"gemini-3-flash-preview", "gemini-4-neon"}) {
		t.Fatalf("expected BuilderModels inherited when --model omitted, got %v", childInherit.GetBuilderModels())
	}

	// 2. Smart mode persists resolved Workers > 0 AND disables ForkSession when resolved to single!
	var (
		mu           sync.Mutex
		capturedReqs = make(map[string]*v1alpha1.CreateSwarmRequest)
	)
	svc := New(Options{
		Store:       NewMemorySwarmStore(),
		TempBaseDir: t.TempDir(),
		BackendFactory: func(_ context.Context, swarmID string, req *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			mu.Lock()
			capturedReqs[swarmID] = req
			mu.Unlock()
			return funcWorkerBackend{fn: func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				if task.Role == "test-writer" {
					src := "package calc\nimport \"testing\"\nfunc TestSpec_Add(t *testing.T) { if Add(2, 3) != 5 { t.Fatal(\"bad\") } }\n"
					return orchestrator.WorkerResult{Summary: "spec", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(src), 0o644)
				}
				fixed := "package calc\n\nfunc Add(a, b int) int { return a + b }\n"
				if err := os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(fixed), 0o644); err != nil {
					return orchestrator.WorkerResult{}, err
				}
				return orchestrator.WorkerResult{Summary: "fixed", Tokens: 100}, nil
			}}, nil, nil
		},
	})
	cl := startTestSwarmGRPCServer(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	drain := func(id string) *v1alpha1.Swarm {
		t.Helper()
		st, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: id})
		if err != nil {
			t.Fatalf("StreamSwarmEvents(%s): %v", id, err)
		}
		for {
			if _, err := st.Recv(); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				t.Fatalf("Recv(%s): %v", id, err)
			}
		}
		got, err := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: id})
		if err != nil {
			t.Fatalf("GetSwarm(%s): %v", id, err)
		}
		return got
	}

	// 2a. smart + prefer_fast -> resolves to single, Workers=1 persisted, Fork=false on backendReq.
	swSingle, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:         "swarm-smart-single-w",
		Prompt:     "Fix Add in calc.go.",
		Mode:       "smart",
		PreferFast: true,
		Files:      sampleGoFiles(),
	})
	if err != nil {
		t.Fatalf("CreateSwarm smart single: %v", err)
	}
	gotSingle := drain(swSingle.GetId())
	if gotSingle.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED || gotSingle.GetWorkers() != 1 || gotSingle.GetResolvedStrategy() != "single" {
		t.Fatalf("smart single got state=%v workers=%d strategy=%q, want SUCCEEDED/1/single",
			gotSingle.GetState(), gotSingle.GetWorkers(), gotSingle.GetResolvedStrategy())
	}
	mu.Lock()
	reqSingle := capturedReqs["swarm-smart-single-w"]
	mu.Unlock()
	if reqSingle == nil || reqSingle.Fork == nil || reqSingle.GetFork() {
		t.Fatalf("expected smart single backendReq.Fork=false to skip ForkSession overhead, got %+v", reqSingle.GetFork())
	}

	// 2b. smart (default) -> resolves to light-tournament, Workers=2 persisted, Fork stays unset (true).
	swTourney, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:     "swarm-smart-tourney-w",
		Prompt: "Fix Add in calc.go.",
		Mode:   "smart",
		Files:  sampleGoFiles(),
	})
	if err != nil {
		t.Fatalf("CreateSwarm smart tourney: %v", err)
	}
	gotTourney := drain(swTourney.GetId())
	if gotTourney.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED || gotTourney.GetWorkers() != 2 || gotTourney.GetResolvedStrategy() != "tournament" {
		t.Fatalf("smart tournament got state=%v workers=%d strategy=%q, want SUCCEEDED/2/tournament",
			gotTourney.GetState(), gotTourney.GetWorkers(), gotTourney.GetResolvedStrategy())
	}
	mu.Lock()
	reqTourney := capturedReqs["swarm-smart-tourney-w"]
	mu.Unlock()
	if reqTourney == nil || (reqTourney.Fork != nil && !reqTourney.GetFork()) {
		t.Fatalf("expected multi-worker smart tournament to keep Fork enabled, got %+v", reqTourney.Fork)
	}
}

type inProcFactoryMockAgent struct {
	v1alpha1.UnimplementedAgentServiceServer
	mu         sync.Mutex
	createReqs []*v1alpha1.CreateSessionRequest
	forkReqs   []*v1alpha1.ForkSessionRequest
	execReqs   []*v1alpha1.ExecSessionRequest
	stderr     []byte
}

func (m *inProcFactoryMockAgent) CreateSession(_ context.Context, req *v1alpha1.CreateSessionRequest) (*v1alpha1.Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.createReqs = append(m.createReqs, req)
	return &v1alpha1.Session{Id: req.GetSessionId(), Atespace: req.GetAtespace()}, nil
}

func (m *inProcFactoryMockAgent) ForkSession(_ context.Context, req *v1alpha1.ForkSessionRequest) (*v1alpha1.Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.forkReqs = append(m.forkReqs, req)
	return &v1alpha1.Session{Id: req.GetSessionId(), Atespace: req.GetAtespace()}, nil
}

func (m *inProcFactoryMockAgent) DeleteSession(_ context.Context, _ *v1alpha1.DeleteSessionRequest) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func (m *inProcFactoryMockAgent) ExecSession(_ context.Context, req *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error) {
	m.mu.Lock()
	m.execReqs = append(m.execReqs, req)
	stderr := m.stderr
	m.mu.Unlock()
	cmd := strings.Join(req.GetCommand(), " ")
	if strings.Contains(cmd, "git diff") {
		return &v1alpha1.ExecSessionResponse{ExitCode: 0}, nil
	}
	return &v1alpha1.ExecSessionResponse{
		ExitCode: 0,
		Stdout:   []byte("{\"summary\":\"ok\",\"tokens\":25}\n"),
		Stderr:   stderr,
	}, nil
}

func TestH28InProcBackendFactoryDefaultsTTLSkipForkAndMilestoneLog(t *testing.T) {
	const (
		uniImg  = "example.com/uni@sha256:1111111111111111111111111111111111111111111111111111111111111111"
		fastImg = "example.com/fast@sha256:2222222222222222222222222222222222222222222222222222222222222222"
	)
	fakeAX := &fakeInProcAXServer{}
	fakeAgent := &inProcFactoryMockAgent{
		stderr: []byte("[fastagent] turn=1 dur=50ms tokens=10\n[fastagent] fallback from=gemini-4-carbon to=gemini-3-flash-preview reason=http_503\n"),
	}
	inproc, err := NewInProcClients(fakeAX, fakeAgent)
	if err != nil {
		t.Fatal(err)
	}
	defer inproc.Close()

	store := NewMemorySwarmStore()
	svc := New(Options{
		Store:            store,
		InProc:           inproc,
		DefaultImage:     uniImg,
		DefaultFastImage: fastImg,
		DefaultAgent:     "fast",
		DefaultModel:     "gemini-3-flash-preview",
		DefaultGateway:   "gemini-gw",
		DefaultTimeout:   15 * time.Minute,
	})
	defer svc.Close()

	ctx := context.Background()
	if err := store.CreateSwarm(ctx, &v1alpha1.Swarm{
		Id:       "sw-inproc-1",
		Atespace: v1alpha1.DefaultAtespace,
		State:    v1alpha1.SwarmState_SWARM_STATE_RUNNING,
	}); err != nil {
		t.Fatal(err)
	}

	// Single-worker smart request omits Agent, Model, Gateway, Image, Fork.
	backend, closeFn, err := svc.backendFactory(ctx, "sw-inproc-1", &v1alpha1.CreateSwarmRequest{
		Prompt:  "Fix bug",
		Mode:    "smart",
		Workers: 1,
	})
	if err != nil {
		t.Fatalf("backendFactory: %v", err)
	}
	defer func() { _ = closeFn(ctx) }()

	dir := t.TempDir()
	if err := materializeFiles(dir, sampleGoFiles()); err != nil {
		t.Fatal(err)
	}
	if _, err := backend.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID: "single-1",
		Role:     "single",
		Prompt:   "Fix Add",
		WorkDir:  dir,
	}); err != nil {
		t.Fatalf("RunWorker: %v", err)
	}

	fakeAgent.mu.Lock()
	creates := len(fakeAgent.createReqs)
	forks := len(fakeAgent.forkReqs)
	var sessReq *v1alpha1.CreateSessionRequest
	if creates > 0 {
		sessReq = fakeAgent.createReqs[0]
	}
	var execCmd string
	if len(fakeAgent.execReqs) > 0 {
		execCmd = strings.Join(fakeAgent.execReqs[0].GetCommand(), " ")
	}
	fakeAgent.mu.Unlock()

	if creates != 1 || forks != 0 {
		t.Fatalf("smart single worker created %d sessions and %d forks, want 1 and 0 (no ForkSession overhead)", creates, forks)
	}
	if sessReq.GetAgent() != "fast" || sessReq.GetGateway().GetName() != "gemini-gw" || sessReq.GetTtlSeconds() != 1020 {
		t.Fatalf("unexpected session defaults: agent=%q gateway=%q ttl=%d", sessReq.GetAgent(), sessReq.GetGateway().GetName(), sessReq.GetTtlSeconds())
	}
	if !strings.Contains(execCmd, "--model gemini-3-flash-preview") {
		t.Fatalf("expected default model gemini-3-flash-preview in fast-agent argv, got %q", execCmd)
	}
	fakeAX.mu.Lock()
	var wsImg string
	for _, ws := range fakeAX.workspaces {
		wsImg = ws.GetSpec().GetProfile().GetImage()
	}
	fakeAX.mu.Unlock()
	if wsImg != fastImg {
		t.Fatalf("workspace image = %q, want FastImage %q", wsImg, fastImg)
	}

	events, err := store.ListEvents(ctx, v1alpha1.DefaultAtespace, "sw-inproc-1", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].GetWorkerId() != "single-1" || !strings.Contains(events[0].GetMessage(), "[fastagent] fallback") {
		t.Fatalf("expected 1 milestone fallback SwarmEvent from axbackend Log, got %+v", events)
	}
}
