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

	"github.com/google/ax/internal/swarm/axbackend"
	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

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
		"[b1] turn=1 dur=500ms tools=read_file tokens=100\n",                                                // noise -> dropped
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
		_, _ = fmt.Fprintf(w, "[b1] [axbackend] sandbox crashed (burst_%d); retrying worker b1\n", i)
	}

	events, err := store.ListEvents(ctx, v1alpha1.DefaultAtespace, "swarm-milestone-1", 0)
	if err != nil {
		t.Fatalf("ListEvents: %v", err)
	}
	if len(events) != maxMilestoneLogEvents {
		t.Fatalf("emitted %d milestone events, want hard cap %d", len(events), maxMilestoneLogEvents)
	}
	if events[0].GetWorkerId() != "synth-r2" || !strings.Contains(events[0].GetMessage(), "sandbox crashed") {
		t.Fatalf("unexpected event[0]: worker=%q msg=%q", events[0].GetWorkerId(), events[0].GetMessage())
	}
	if events[1].GetWorkerId() != "w-review" || !strings.Contains(events[1].GetMessage(), "replacing crashed session") {
		t.Fatalf("unexpected event[1]: worker=%q msg=%q", events[1].GetWorkerId(), events[1].GetMessage())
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
			InProc:               inproc,
			DefaultImage:         "example.com/uni@sha256:1111111111111111111111111111111111111111111111111111111111111111",
			DefaultVerifierImage: "example.com/verifier@sha256:2222222222222222222222222222222222222222222222222222222222222222",
			DefaultGateway:       "gemini-gw",
			SandboxVerifyMode:    "true",
			DefaultTimeout:       15 * time.Minute,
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

func TestH28ContinueClearsPerRoleModelsOnOverride(t *testing.T) {
	parent := &v1alpha1.Swarm{Id: "p1", Mode: "coordinator", Prompt: "base prompt"}
	parentReq := &v1alpha1.CreateSwarmRequest{
		Prompt:           "base prompt",
		Mode:             "coordinator",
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
}

type inProcFactoryMockAgent struct {
	v1alpha1.UnimplementedAgentServiceServer
	mu         sync.Mutex
	createReqs []*v1alpha1.CreateSessionRequest
	forkReqs   []*v1alpha1.ForkSessionRequest
	sendReqs   []*v1alpha1.SendEventsRequest
	execReqs   []*v1alpha1.ExecSessionRequest
	crashFirst bool
	sendCalls  int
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

func (m *inProcFactoryMockAgent) SendEvents(_ context.Context, req *v1alpha1.SendEventsRequest) (*v1alpha1.Session, error) {
	m.mu.Lock()
	m.sendReqs = append(m.sendReqs, req)
	m.sendCalls++
	crash := m.crashFirst && m.sendCalls == 1
	m.mu.Unlock()
	if crash {
		return nil, status.Error(codes.Unavailable, "RST_STREAM")
	}
	return &v1alpha1.Session{Id: req.GetSessionId(), LastSeq: 1}, nil
}

func (m *inProcFactoryMockAgent) StreamEvents(_ *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
	if err := stream.Send(&v1alpha1.Event{
		Seq: 2,
		Type: &v1alpha1.Event_Output{
			Output: &v1alpha1.OutputEvent{Text: "ok"},
		},
	}); err != nil {
		return err
	}
	return stream.Send(&v1alpha1.Event{
		Seq: 3,
		Type: &v1alpha1.Event_State{
			State: &v1alpha1.SessionStateEvent{
				State: v1alpha1.SessionState_SESSION_STATE_IDLE,
				Usage: &v1alpha1.Usage{TotalTokens: 25},
			},
		},
	})
}

func (m *inProcFactoryMockAgent) ExecSession(_ context.Context, req *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error) {
	m.mu.Lock()
	m.execReqs = append(m.execReqs, req)
	m.mu.Unlock()
	return &v1alpha1.ExecSessionResponse{ExitCode: 0}, nil
}

func TestH28InProcBackendFactoryDefaultsTTLSkipForkAndMilestoneLog(t *testing.T) {
	const uniImg = "example.com/uni@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	fakeAX := &fakeInProcAXServer{}
	fakeAgent := &inProcFactoryMockAgent{crashFirst: true}
	inproc, err := NewInProcClients(fakeAX, fakeAgent)
	if err != nil {
		t.Fatal(err)
	}
	defer inproc.Close()

	store := NewMemorySwarmStore()
	svc := New(Options{
		Store:          store,
		InProc:         inproc,
		DefaultImage:   uniImg,
		DefaultAgent:   "agy",
		DefaultModel:   "gemini-3-flash-preview",
		DefaultGateway: "gemini-gw",
		DefaultTimeout: 15 * time.Minute,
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

	forkOff := false
	backend, closeFn, err := svc.backendFactory(ctx, "sw-inproc-1", &v1alpha1.CreateSwarmRequest{
		Prompt: "Fix bug",
		Mode:   "coordinator",
		Fork:   &forkOff,
	})
	if err != nil {
		t.Fatalf("backendFactory: %v", err)
	}
	defer func() { _ = closeFn(ctx) }()

	dir := t.TempDir()
	if err := materializeFiles(dir, sampleGoFiles()); err != nil {
		t.Fatal(err)
	}
	if _, err := backend.RunWorker(ctx, axbackend.WorkerTask{
		WorkerID: "w1",
		Role:     "builder",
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
	fakeAgent.mu.Unlock()

	if creates != 2 || forks != 0 {
		t.Fatalf("worker created %d sessions and %d forks, want 2 (1 initial + 1 crash replacement) and 0", creates, forks)
	}
	if sessReq.GetAgent() != "agy" || sessReq.GetGateway().GetName() != "gemini-gw" || sessReq.GetTtlSeconds() != 1020 {
		t.Fatalf("unexpected session defaults: agent=%q gateway=%q ttl=%d", sessReq.GetAgent(), sessReq.GetGateway().GetName(), sessReq.GetTtlSeconds())
	}
	fakeAX.mu.Lock()
	var wsImg string
	for _, ws := range fakeAX.workspaces {
		wsImg = ws.GetSpec().GetProfile().GetImage()
	}
	fakeAX.mu.Unlock()
	if wsImg != uniImg {
		t.Fatalf("workspace image = %q, want DefaultImage %q", wsImg, uniImg)
	}

	events, err := store.ListEvents(ctx, v1alpha1.DefaultAtespace, "sw-inproc-1", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) == 0 || events[0].GetWorkerId() != "w1" || !strings.Contains(events[0].GetMessage(), "sandbox crashed") {
		t.Fatalf("expected crash-retry milestone SwarmEvent from axbackend Log, got %+v", events)
	}
}
