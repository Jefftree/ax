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

package defaultagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/metadata"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	uharness "github.com/google/ax/internal/uniharness/harness"
	userver "github.com/google/ax/internal/uniharness/server"
	usession "github.com/google/ax/internal/uniharness/session"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const testImage = "localhost:5001/uniharness@sha256:0000000000000000000000000000000000000000000000000000000000000000"

type fakeTaskLifecycle struct {
	mu          sync.Mutex
	tasks       map[string]*v1alpha1.Task
	taskStates  map[string]v1alpha1.TaskState
	gateways    map[string]*v1alpha1.Gateway
	resumed     map[string]int
	suspended   map[string]int
	deleted     map[string]int
	listPageCap int
	listCalls   int
	resumeErr   func(atespace, name string) error
	onResume    func(atespace, name string)
	onSuspend   func(atespace, name string)
}

func newFakeTaskLifecycle() *fakeTaskLifecycle {
	return &fakeTaskLifecycle{
		tasks:      make(map[string]*v1alpha1.Task),
		taskStates: make(map[string]v1alpha1.TaskState),
		gateways:   make(map[string]*v1alpha1.Gateway),
		resumed:    make(map[string]int),
		suspended:  make(map[string]int),
		deleted:    make(map[string]int),
	}
}

func (f *fakeTaskLifecycle) CreateTask(_ context.Context, req *v1alpha1.CreateTaskRequest) (*v1alpha1.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t := proto.CloneOf(req.GetTask())
	key := t.GetMetadata().GetAtespace() + "/" + t.GetMetadata().GetName()
	f.tasks[key] = t
	f.taskStates[key] = v1alpha1.TaskState_TASK_STATE_SUSPENDED
	return t, nil
}

func (f *fakeTaskLifecycle) ListTasks(_ context.Context, req *v1alpha1.ListTasksRequest) (*v1alpha1.ListTasksResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls++
	var keys []string
	for k, t := range f.tasks {
		if req.GetAtespace() == "" || req.GetAtespace() == "*" || t.GetMetadata().GetAtespace() == req.GetAtespace() {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)

	offset := 0
	if tok := req.GetPageToken(); tok != "" {
		n, err := strconv.Atoi(tok)
		if err != nil || n < 0 {
			return nil, status.Error(codes.InvalidArgument, "invalid page_token")
		}
		offset = n
	}
	pageSize := int(req.GetPageSize())
	if pageSize <= 0 {
		pageSize = 50
	}
	if f.listPageCap > 0 && pageSize > f.listPageCap {
		pageSize = f.listPageCap
	}
	if offset >= len(keys) {
		return &v1alpha1.ListTasksResponse{}, nil
	}
	end := min(offset+pageSize, len(keys))
	out := make([]*v1alpha1.Task, 0, end-offset)
	for _, k := range keys[offset:end] {
		cp := proto.CloneOf(f.tasks[k])
		if cp.Status == nil {
			cp.Status = &v1alpha1.TaskStatus{}
		}
		cp.Status.State = f.taskStates[k]
		out = append(out, cp)
	}
	var next string
	if end < len(keys) {
		next = strconv.Itoa(end)
	}
	return &v1alpha1.ListTasksResponse{Tasks: out, NextPageToken: next}, nil
}

func (f *fakeTaskLifecycle) ResumeTask(_ context.Context, req *v1alpha1.ResumeTaskRequest) (*v1alpha1.Task, error) {
	f.mu.Lock()
	key := req.GetAtespace() + "/" + req.GetName()
	errFn := f.resumeErr
	hook := f.onResume
	f.mu.Unlock()
	if errFn != nil {
		if err := errFn(req.GetAtespace(), req.GetName()); err != nil {
			return nil, err
		}
	}
	if hook != nil {
		hook(req.GetAtespace(), req.GetName())
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resumed[key]++
	f.taskStates[key] = v1alpha1.TaskState_TASK_STATE_RUNNING
	return f.tasks[key], nil
}

func (f *fakeTaskLifecycle) SuspendTask(_ context.Context, req *v1alpha1.SuspendTaskRequest) (*v1alpha1.Task, error) {
	f.mu.Lock()
	hook := f.onSuspend
	f.mu.Unlock()
	if hook != nil {
		hook(req.GetAtespace(), req.GetName())
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	key := req.GetAtespace() + "/" + req.GetName()
	f.suspended[key]++
	f.taskStates[key] = v1alpha1.TaskState_TASK_STATE_SUSPENDED
	return f.tasks[key], nil
}

func (f *fakeTaskLifecycle) DeleteTask(_ context.Context, req *v1alpha1.DeleteTaskRequest) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := req.GetAtespace() + "/" + req.GetName()
	delete(f.tasks, key)
	delete(f.taskStates, key)
	f.deleted[key]++
	return &emptypb.Empty{}, nil
}

func (f *fakeTaskLifecycle) GetGateway(_ context.Context, req *v1alpha1.GetGatewayRequest) (*v1alpha1.Gateway, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := req.GetAtespace() + "/" + req.GetName()
	gw, ok := f.gateways[key]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "gateway %s not found", key)
	}
	return gw, nil
}

func (f *fakeTaskLifecycle) CreateGateway(_ context.Context, req *v1alpha1.CreateGatewayRequest) (*v1alpha1.Gateway, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	gw := req.GetGateway()
	key := gw.GetMetadata().GetAtespace() + "/" + gw.GetMetadata().GetName()
	f.gateways[key] = gw
	return gw, nil
}

type stubHarness struct{}

func (stubHarness) Name() string            { return "stub" }
func (stubHarness) DisplayName() string     { return "Stub" }
func (stubHarness) Binary() (string, error) { return "/bin/true", nil }
func (stubHarness) Run(_ context.Context, req uharness.Request, emit func(uharness.Event)) (uharness.Result, error) {
	out := "echo:" + req.Prompt
	emit(uharness.Event{Type: uharness.EventText, Text: out})
	return uharness.Result{NativeSessionID: "stub-cli-session", Text: out}, nil
}
func (stubHarness) Compact(_ context.Context, _ uharness.Request, _ func(uharness.Event)) (uharness.Result, error) {
	return uharness.Result{
		NativeSessionID: "stub-cli-session",
		Usage:           &uharness.Usage{InputTokens: 4, OutputTokens: 2, TotalTokens: 6},
	}, nil
}

type blockingHarness struct {
	started chan struct{}
	release chan struct{}
}

func (blockingHarness) Name() string            { return "block" }
func (blockingHarness) DisplayName() string     { return "Block" }
func (blockingHarness) Binary() (string, error) { return "/bin/true", nil }
func (b blockingHarness) Run(ctx context.Context, req uharness.Request, emit func(uharness.Event)) (uharness.Result, error) {
	select {
	case b.started <- struct{}{}:
	default:
	}
	select {
	case <-b.release:
		emit(uharness.Event{Type: uharness.EventText, Text: "done:" + req.Prompt})
		return uharness.Result{NativeSessionID: "block-cli", Text: "done:" + req.Prompt}, nil
	case <-ctx.Done():
		return uharness.Result{}, ctx.Err()
	}
}
func (blockingHarness) Compact(context.Context, uharness.Request, func(uharness.Event)) (uharness.Result, error) {
	return uharness.Result{NativeSessionID: "block-cli"}, nil
}

type askHarness struct{}

func (askHarness) Name() string            { return "ask" }
func (askHarness) DisplayName() string     { return "Ask" }
func (askHarness) Binary() (string, error) { return "/bin/true", nil }
func (askHarness) Run(ctx context.Context, req uharness.Request, emit func(uharness.Event)) (uharness.Result, error) {
	dec := req.Approve(ctx, uharness.PermissionRequest{
		Tool:  "Bash",
		Title: "echo ok",
		Input: json.RawMessage(`{"command":"echo ok"}`),
	})
	if !dec.Allow {
		return uharness.Result{NativeSessionID: "ask-cli", Text: "denied"}, nil
	}
	emit(uharness.Event{Type: uharness.EventText, Text: "approved"})
	return uharness.Result{NativeSessionID: "ask-cli", Text: "approved"}, nil
}
func (askHarness) Compact(context.Context, uharness.Request, func(uharness.Event)) (uharness.Result, error) {
	return uharness.Result{NativeSessionID: "ask-cli"}, nil
}

func startTestUniharness(t *testing.T) string {
	t.Helper()
	return startTestUniharnessWithHarness(t, stubHarness{})
}

func startTestUniharnessWithHarness(t *testing.T, h uharness.Harness) string {
	t.Helper()
	reg := uharness.NewRegistry(h)
	mgr, err := usession.NewManager(usession.Config{WorkDir: t.TempDir()}, reg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mgr.Shutdown)
	api, err := userver.New(mgr, userver.Config{Agent: h.Name()})
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = api.GRPCServer().Serve(lis) }()
	t.Cleanup(api.GRPCServer().Stop)
	return lis.Addr().String()
}

func dialLocalAddr(addr string) ActorDialer {
	return func(_ context.Context, _, _ string) (v1alpha1.AgentServiceClient, func(), error) {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, nil, err
		}
		return v1alpha1.NewAgentServiceClient(conn), func() { _ = conn.Close() }, nil
	}
}

func serveControlPlane(t *testing.T, srv *UniharnessServer) v1alpha1.AgentServiceClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	v1alpha1.RegisterAgentServiceServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		gs.Stop()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn.Close()
		gs.Stop()
	})
	return v1alpha1.NewAgentServiceClient(conn)
}

func newFastTestServer(t *testing.T, st store.Store, tasks TaskLifecycle, dial ActorDialer) *UniharnessServer {
	t.Helper()
	srv := NewUniharnessServer(st, tasks, UniharnessOptions{
		Image:        testImage,
		PollInterval: 15 * time.Millisecond,
		DialActor:    dial,
	})
	srv.reconnectBaseDelay = 10 * time.Millisecond
	srv.reconnectMaxDelay = 30 * time.Millisecond
	srv.maxReconnectFailures = 4
	srv.idleDrainTimeout = 60 * time.Millisecond
	t.Cleanup(srv.Close)
	return srv
}

func TestUniharnessServer_Lifecycle(t *testing.T) {
	addr := startTestUniharness(t)
	st := memory.NewStore()
	tasks := newFakeTaskLifecycle()
	srv := newFastTestServer(t, st, tasks, dialLocalAddr(addr))

	ctx := context.Background()
	sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Gateway: &v1alpha1.GatewayRef{Name: "custom-gw"},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	taskKey := "default/" + SessionTaskName(sess.GetId())
	if tasks.tasks[taskKey] == nil {
		t.Fatalf("expected Task %s to be created", taskKey)
	}
	if got := tasks.tasks[taskKey].GetSpec().GetGateway().GetName(); got != "custom-gw" {
		t.Fatalf("task gateway = %q, want custom-gw", got)
	}
	if tasks.gateways["default/"+supportedAgents[defaultAgentName].gatewayName] != nil {
		t.Fatalf("did not expect default gateway to be created when CreateSession specifies gateway")
	}
	if tasks.resumed[taskKey] != 0 {
		t.Fatalf("CreateSession should not resume Task yet, resumed=%d", tasks.resumed[taskKey])
	}

	// First Send resumes the Task, persists events, and suspends once idle.
	if _, err := srv.Send(ctx, &v1alpha1.SendRequest{
		SessionId: sess.GetId(),
		Input:     &v1alpha1.InputEvent{Text: "hello"},
	}); err != nil {
		t.Fatalf("Send 1: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool {
		rec, err := st.GetSession(ctx, "default", sess.GetId())
		return err == nil && rec.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
	}, "session to return to IDLE after turn 1")

	tasks.mu.Lock()
	if tasks.suspended[taskKey] < 1 {
		t.Fatalf("expected task to be suspended before IDLE, got suspended=%d", tasks.suspended[taskKey])
	}
	tasks.mu.Unlock()

	events, err := st.ListSessionEvents(ctx, "default", sess.GetId(), 0)
	if err != nil {
		t.Fatalf("ListSessionEvents: %v", err)
	}
	var sawOutput bool
	for _, ev := range events {
		if ev.GetOutput().GetText() == "echo:hello" {
			sawOutput = true
		}
	}
	if !sawOutput {
		t.Fatalf("expected persisted output event echo:hello, got %v", events)
	}

	// Second Send resumes the suspended Task again.
	if _, err := srv.Send(ctx, &v1alpha1.SendRequest{
		SessionId: sess.GetId(),
		Input:     &v1alpha1.InputEvent{Text: "again"},
	}); err != nil {
		t.Fatalf("Send 2: %v", err)
	}
	tasks.mu.Lock()
	if tasks.resumed[taskKey] != 2 {
		t.Errorf("resumed = %d, want 2", tasks.resumed[taskKey])
	}
	tasks.mu.Unlock()
	waitFor(t, 5*time.Second, func() bool {
		rec, err := st.GetSession(ctx, "default", sess.GetId())
		return err == nil && rec.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
	}, "session to return to IDLE after turn 2")

	// DeleteSession deletes the backing Task and removes the session.
	if _, err := srv.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{SessionId: sess.GetId()}); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	if tasks.deleted[taskKey] != 1 {
		t.Errorf("deleted = %d, want 1", tasks.deleted[taskKey])
	}
	if tasks.tasks[taskKey] != nil {
		t.Errorf("expected task %s to be deleted", taskKey)
	}
	if _, err := srv.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: sess.GetId()}); status.Code(err) != codes.NotFound {
		t.Errorf("GetSession after delete = %v, want NotFound", err)
	}
}

func TestUniharnessServer_Agents(t *testing.T) {
	st := memory.NewStore()
	tasks := newFakeTaskLifecycle()
	srv := NewUniharnessServer(st, tasks, UniharnessOptions{
		Image: testImage,
	})
	defer srv.Close()

	ctx := context.Background()
	cases := []struct {
		reqAgent    string
		wantAgent   string
		wantEnv     string
		wantGateway string
	}{
		{reqAgent: "", wantAgent: "agy", wantEnv: "GEMINI_API_KEY", wantGateway: "uniharness-gemini"},
		{reqAgent: "agy", wantAgent: "agy", wantEnv: "GEMINI_API_KEY", wantGateway: "uniharness-gemini"},
		{reqAgent: "claude", wantAgent: "claude", wantEnv: "ANTHROPIC_API_KEY", wantGateway: "uniharness-anthropic"},
		{reqAgent: "codex", wantAgent: "codex", wantEnv: "OPENAI_API_KEY", wantGateway: "uniharness-openai"},
	}
	for _, tc := range cases {
		sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Agent: tc.reqAgent})
		if err != nil {
			t.Fatalf("CreateSession(agent=%q): %v", tc.reqAgent, err)
		}
		taskKey := "default/" + SessionTaskName(sess.GetId())
		task := tasks.tasks[taskKey]
		if task == nil {
			t.Fatalf("agent=%q: task not created", tc.reqAgent)
		}
		if got := task.GetSpec().GetGateway().GetName(); got != tc.wantGateway {
			t.Errorf("agent=%q: gateway = %q, want %q", tc.reqAgent, got, tc.wantGateway)
		}
		envMap := make(map[string]string)
		for _, e := range task.GetSpec().GetEnv() {
			envMap[e.GetName()] = e.GetValue()
		}
		if envMap[tc.wantEnv] != "placeholder" {
			t.Errorf("agent=%q: env[%s] = %q, want placeholder", tc.reqAgent, tc.wantEnv, envMap[tc.wantEnv])
		}
		if envMap["AX_AGENT_ADDR"] != metadata.DefaultAgentServiceAddr {
			t.Errorf("agent=%q: env[AX_AGENT_ADDR] = %q, want %q", tc.reqAgent, envMap["AX_AGENT_ADDR"], metadata.DefaultAgentServiceAddr)
		}
		var sawAgentFlag bool
		cmds := task.GetSpec().GetCommands()
		for i := 0; i+1 < len(cmds); i++ {
			if cmds[i] == "-agent" && cmds[i+1] == tc.wantAgent {
				sawAgentFlag = true
			}
		}
		if !sawAgentFlag {
			t.Errorf("agent=%q: commands %v missing -agent %s", tc.reqAgent, cmds, tc.wantAgent)
		}
	}

	if _, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Agent: "unknown"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("CreateSession(agent=unknown) = %v, want InvalidArgument", err)
	}
}

func TestUniharnessServer_NonDefaultAtespace(t *testing.T) {
	addr := startTestUniharness(t)
	st := memory.NewStore()
	tasks := newFakeTaskLifecycle()
	srv := newFastTestServer(t, st, tasks, dialLocalAddr(addr))

	ctx := context.Background()
	sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Atespace: "team-a",
	})
	if err != nil {
		t.Fatalf("CreateSession(team-a): %v", err)
	}
	if sess.GetAtespace() != "team-a" {
		t.Fatalf("atespace = %q, want team-a", sess.GetAtespace())
	}
	taskKey := "team-a/" + SessionTaskName(sess.GetId())
	if tasks.tasks[taskKey] == nil {
		t.Fatalf("expected task %s to exist", taskKey)
	}
	if tasks.gateways["team-a/"+supportedAgents[defaultAgentName].gatewayName] == nil {
		t.Fatalf("expected default gateway in team-a")
	}

	sent, err := srv.Send(ctx, &v1alpha1.SendRequest{
		Atespace:  "team-a",
		SessionId: sess.GetId(),
		Input:     &v1alpha1.InputEvent{Text: "hello team-a"},
	})
	if err != nil {
		t.Fatalf("Send(team-a): %v", err)
	}
	if sent.GetAtespace() != "team-a" {
		t.Fatalf("Send atespace = %q, want team-a", sent.GetAtespace())
	}
	waitFor(t, 5*time.Second, func() bool {
		rec, err := st.GetSession(ctx, "team-a", sess.GetId())
		return err == nil && rec.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
	}, "team-a session to become IDLE")

	got, err := srv.GetSession(ctx, &v1alpha1.GetSessionRequest{Atespace: "team-a", SessionId: sess.GetId()})
	if err != nil || got.GetAtespace() != "team-a" {
		t.Fatalf("GetSession(team-a) = %v, %v", got, err)
	}
	if _, err := srv.GetSession(ctx, &v1alpha1.GetSessionRequest{Atespace: "default", SessionId: sess.GetId()}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetSession(default) = %v, want NotFound", err)
	}

	compResp, err := srv.CompactSession(ctx, &v1alpha1.CompactSessionRequest{Atespace: "team-a", SessionId: sess.GetId()})
	if err != nil || compResp.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE {
		t.Fatalf("CompactSession(team-a) = %v, %v", compResp, err)
	}

	if _, err := srv.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{Atespace: "team-a", SessionId: sess.GetId()}); err != nil {
		t.Fatalf("DeleteSession(team-a): %v", err)
	}
}

func TestUniharnessServer_CreateSessionValidationNoGhostRow(t *testing.T) {
	st := memory.NewStore()
	tasks := newFakeTaskLifecycle()
	srv := NewUniharnessServer(st, tasks, UniharnessOptions{Image: testImage})
	defer srv.Close()

	ctx := context.Background()
	cases := []struct {
		name string
		req  *v1alpha1.CreateSessionRequest
	}{
		{
			name: "invalid atespace caps",
			req:  &v1alpha1.CreateSessionRequest{Atespace: "Bad_Space", SessionId: uuid.NewString()},
		},
		{
			name: "invalid atespace dot",
			req:  &v1alpha1.CreateSessionRequest{Atespace: "team.a", SessionId: uuid.NewString()},
		},
		{
			name: "empty gateway name",
			req:  &v1alpha1.CreateSessionRequest{SessionId: uuid.NewString(), Gateway: &v1alpha1.GatewayRef{}},
		},
		{
			name: "invalid gateway name",
			req:  &v1alpha1.CreateSessionRequest{SessionId: uuid.NewString(), Gateway: &v1alpha1.GatewayRef{Name: "Bad_Gateway"}},
		},
		{
			name: "unsupported agent",
			req:  &v1alpha1.CreateSessionRequest{SessionId: uuid.NewString(), Agent: "unknown"},
		},
		{
			name: "non-uuid session id",
			req:  &v1alpha1.CreateSessionRequest{SessionId: "not-a-uuid"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := srv.CreateSession(ctx, tc.req); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("CreateSession = %v, want InvalidArgument", err)
			}
			if _, err := st.GetSession(ctx, atespaceOrDefault(tc.req.GetAtespace()), tc.req.GetSessionId()); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("expected no ghost session row in store, got err=%v", err)
			}
		})
	}
	if len(tasks.tasks) != 0 {
		t.Fatalf("expected 0 tasks created for invalid requests, got %d", len(tasks.tasks))
	}
}

func TestUniharnessServer_CompactSession(t *testing.T) {
	ctx := context.Background()

	t.Run("rejects while running without touching task", func(t *testing.T) {
		bh := blockingHarness{started: make(chan struct{}, 1), release: make(chan struct{})}
		addr := startTestUniharnessWithHarness(t, bh)
		st := memory.NewStore()
		tasks := newFakeTaskLifecycle()
		var dialCount atomic.Int32
		srv := newFastTestServer(t, st, tasks, func(ctx context.Context, ns, name string) (v1alpha1.AgentServiceClient, func(), error) {
			dialCount.Add(1)
			return dialLocalAddr(addr)(ctx, ns, name)
		})

		sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := srv.Send(ctx, &v1alpha1.SendRequest{
			SessionId: sess.GetId(),
			Input:     &v1alpha1.InputEvent{Text: "working"},
		}); err != nil {
			t.Fatal(err)
		}
		<-bh.started

		taskKey := "default/" + SessionTaskName(sess.GetId())
		dialsBefore := dialCount.Load()
		tasks.mu.Lock()
		resumedBefore := tasks.resumed[taskKey]
		suspendedBefore := tasks.suspended[taskKey]
		tasks.mu.Unlock()

		if _, err := srv.CompactSession(ctx, &v1alpha1.CompactSessionRequest{SessionId: sess.GetId()}); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("CompactSession while RUNNING = %v, want FailedPrecondition", err)
		}
		tasks.mu.Lock()
		if tasks.resumed[taskKey] != resumedBefore || tasks.suspended[taskKey] != suspendedBefore {
			t.Fatalf("CompactSession while RUNNING touched task lifecycle: resumed %d->%d suspended %d->%d",
				resumedBefore, tasks.resumed[taskKey], suspendedBefore, tasks.suspended[taskKey])
		}
		tasks.mu.Unlock()
		if dialCount.Load() != dialsBefore {
			t.Fatalf("CompactSession while RUNNING dialed actor")
		}

		close(bh.release)
		waitFor(t, 5*time.Second, func() bool {
			rec, err := st.GetSession(ctx, "default", sess.GetId())
			return err == nil && rec.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
		}, "blocking turn to finish")
	})

	t.Run("idle compaction advances remote_seq and next Send succeeds", func(t *testing.T) {
		addr := startTestUniharness(t)
		st := memory.NewStore()
		tasks := newFakeTaskLifecycle()
		srv := newFastTestServer(t, st, tasks, dialLocalAddr(addr))

		sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{})
		if err != nil {
			t.Fatal(err)
		}
		taskKey := "default/" + SessionTaskName(sess.GetId())

		// Compacting before any turn fails in uniharness and must roll back + suspend.
		if _, err := srv.CompactSession(ctx, &v1alpha1.CompactSessionRequest{SessionId: sess.GetId()}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("CompactSession before turn 1 = %v, want InvalidArgument", err)
		}
		rec, err := st.GetSession(ctx, "default", sess.GetId())
		if err != nil || rec.Session.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE {
			t.Fatalf("session state after failed compaction = %v, %v; want IDLE", rec, err)
		}
		tasks.mu.Lock()
		if tasks.suspended[taskKey] != 1 {
			t.Fatalf("expected failed compaction to suspend resumed task, suspended=%d", tasks.suspended[taskKey])
		}
		tasks.mu.Unlock()

		// Turn 1.
		if _, err := srv.Send(ctx, &v1alpha1.SendRequest{
			SessionId: sess.GetId(),
			Input:     &v1alpha1.InputEvent{Text: "turn-1"},
		}); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 5*time.Second, func() bool {
			r, err := st.GetSession(ctx, "default", sess.GetId())
			return err == nil && r.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
		}, "turn 1 IDLE")

		stBefore, err := srv.loadState(ctx, "default", sess.GetId())
		if err != nil || stBefore.RemoteSeq == 0 {
			t.Fatalf("remote_seq after turn 1 = %+v, %v", stBefore, err)
		}

		// Compact while IDLE.
		resp, err := srv.CompactSession(ctx, &v1alpha1.CompactSessionRequest{SessionId: sess.GetId()})
		if err != nil {
			t.Fatalf("CompactSession: %v", err)
		}
		if resp.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE || resp.GetUsage().GetTotalTokens() != 6 {
			t.Fatalf("CompactSession resp = %v", resp)
		}
		stAfter, err := srv.loadState(ctx, "default", sess.GetId())
		if err != nil || stAfter.RemoteSeq <= stBefore.RemoteSeq {
			t.Fatalf("remote_seq did not advance past compaction: before=%d after=%d err=%v", stBefore.RemoteSeq, stAfter.RemoteSeq, err)
		}
		rec, err = st.GetSession(ctx, "default", sess.GetId())
		if err != nil || rec.Session.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE {
			t.Fatalf("state after compaction = %v, %v; want IDLE", rec, err)
		}
		tasks.mu.Lock()
		suspendedAfterCompact := tasks.suspended[taskKey]
		tasks.mu.Unlock()

		// Turn 2 must NOT trip on compaction's IDLE event and must persist turn-2 output.
		if _, err := srv.Send(ctx, &v1alpha1.SendRequest{
			SessionId: sess.GetId(),
			Input:     &v1alpha1.InputEvent{Text: "turn-2"},
		}); err != nil {
			t.Fatalf("Send turn 2 after compaction: %v", err)
		}
		waitFor(t, 5*time.Second, func() bool {
			tasks.mu.Lock()
			defer tasks.mu.Unlock()
			return tasks.suspended[taskKey] > suspendedAfterCompact
		}, "turn 2 suspend after compaction")
		waitFor(t, 5*time.Second, func() bool {
			r, err := st.GetSession(ctx, "default", sess.GetId())
			return err == nil && r.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
		}, "turn 2 IDLE")

		events, err := st.ListSessionEvents(ctx, "default", sess.GetId(), 0)
		if err != nil {
			t.Fatal(err)
		}
		var sawCompactIdle, sawTurn2 bool
		for _, ev := range events {
			if ev.GetState().GetCompaction() && ev.GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE {
				sawCompactIdle = true
			}
			if ev.GetOutput().GetText() == "echo:turn-2" {
				sawTurn2 = true
			}
		}
		if !sawCompactIdle || !sawTurn2 {
			t.Fatalf("expected compaction IDLE (%v) and turn-2 output (%v) in events", sawCompactIdle, sawTurn2)
		}
	})
}

func TestUniharnessServer_Recover(t *testing.T) {
	ctx := context.Background()
	addr := startTestUniharness(t)
	st := memory.NewStore()
	tasks := newFakeTaskLifecycle()
	tasks.listPageCap = 25 // Force >50 tasks to span 3+ pages.
	srv := newFastTestServer(t, st, tasks, dialLocalAddr(addr))

	// Create 60 non-session tasks so session tasks sit across multiple pages.
	for i := range 60 {
		name := fmt.Sprintf("other-task-%03d", i)
		if _, err := tasks.CreateTask(ctx, &v1alpha1.CreateTaskRequest{
			Task: &v1alpha1.Task{
				Metadata: &v1alpha1.ObjectMeta{Name: name, Atespace: "default"},
			},
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Create an IDLE session whose Task is still TASK_STATE_RUNNING (leaked).
	leakedIdle, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Atespace: "team-a",
		Gateway:  &v1alpha1.GatewayRef{Name: "gw"},
	})
	if err != nil {
		t.Fatal(err)
	}
	leakedKey := "team-a/" + SessionTaskName(leakedIdle.GetId())
	tasks.mu.Lock()
	tasks.taskStates[leakedKey] = v1alpha1.TaskState_TASK_STATE_RUNNING
	tasks.mu.Unlock()

	// Create an IDLE session whose Task is already SUSPENDED (must NOT be suspended again).
	alreadySuspended, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Gateway: &v1alpha1.GatewayRef{Name: "gw"},
	})
	if err != nil {
		t.Fatal(err)
	}
	suspendedKey := "default/" + SessionTaskName(alreadySuspended.GetId())

	// Create a RUNNING session that has completed events waiting in uniharness.
	runningSess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Atespace: "team-a",
		Gateway:  &v1alpha1.GatewayRef{Name: "gw"},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Seed remote uniharness directly and mark store RUNNING without starting a watcher
	// (simulating an ax-server crash mid-turn).
	client, closeFn, err := dialLocalAddr(addr)(ctx, "team-a", SessionTaskName(runningSess.GetId()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Atespace: "team-a", SessionId: runningSess.GetId()}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Send(ctx, &v1alpha1.SendRequest{
		Atespace:  "team-a",
		SessionId: runningSess.GetId(),
		Input:     &v1alpha1.InputEvent{Text: "recover-me"},
	}); err != nil {
		t.Fatal(err)
	}
	closeFn()

	rec, err := st.GetSession(ctx, "team-a", runningSess.GetId())
	if err != nil {
		t.Fatal(err)
	}
	rec.Session.State = v1alpha1.SessionState_SESSION_STATE_RUNNING
	if err := st.UpdateSession(ctx, rec, nil, nil); err != nil {
		t.Fatal(err)
	}
	runningKey := "team-a/" + SessionTaskName(runningSess.GetId())
	tasks.mu.Lock()
	tasks.taskStates[runningKey] = v1alpha1.TaskState_TASK_STATE_RUNNING
	tasks.mu.Unlock()

	if err := srv.Recover(ctx); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if tasks.listCalls < 3 {
		t.Fatalf("expected Recover to paginate ListTasks across >=3 pages, got %d calls", tasks.listCalls)
	}

	tasks.mu.Lock()
	if tasks.suspended[leakedKey] != 1 {
		t.Errorf("leaked idle task suspended = %d, want 1", tasks.suspended[leakedKey])
	}
	if tasks.suspended[suspendedKey] != 0 {
		t.Errorf("already-suspended idle task suspended = %d, want 0", tasks.suspended[suspendedKey])
	}
	tasks.mu.Unlock()

	// Watcher reattached to runningSess should drain events, suspend, and transition to IDLE.
	waitFor(t, 5*time.Second, func() bool {
		r, err := st.GetSession(ctx, "team-a", runningSess.GetId())
		return err == nil && r.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
	}, "recovered running session to finish")
	events, err := st.ListSessionEvents(ctx, "team-a", runningSess.GetId(), 0)
	if err != nil {
		t.Fatal(err)
	}
	var sawRecovered bool
	for _, ev := range events {
		if ev.GetOutput().GetText() == "echo:recover-me" {
			sawRecovered = true
		}
	}
	if !sawRecovered {
		t.Fatalf("expected recovered output echo:recover-me, got %v", events)
	}
}

type scriptedAgentServer struct {
	v1alpha1.UnimplementedAgentServiceServer

	mu            sync.Mutex
	getSessionFn  func(req *v1alpha1.GetSessionRequest) (*v1alpha1.Session, error)
	streamFn      func(req *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error
	sendErr       error
	seenSinceSeqs []int64
}

func (s *scriptedAgentServer) CreateSession(_ context.Context, req *v1alpha1.CreateSessionRequest) (*v1alpha1.Session, error) {
	return &v1alpha1.Session{Id: req.GetSessionId(), Atespace: req.GetAtespace(), State: v1alpha1.SessionState_SESSION_STATE_IDLE}, nil
}

func (s *scriptedAgentServer) GetSession(_ context.Context, req *v1alpha1.GetSessionRequest) (*v1alpha1.Session, error) {
	s.mu.Lock()
	fn := s.getSessionFn
	s.mu.Unlock()
	if fn != nil {
		return fn(req)
	}
	return &v1alpha1.Session{Id: req.GetSessionId(), Atespace: req.GetAtespace(), State: v1alpha1.SessionState_SESSION_STATE_RUNNING}, nil
}

func (s *scriptedAgentServer) Send(_ context.Context, req *v1alpha1.SendRequest) (*v1alpha1.Session, error) {
	s.mu.Lock()
	err := s.sendErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &v1alpha1.Session{Id: req.GetSessionId(), Atespace: req.GetAtespace(), State: v1alpha1.SessionState_SESSION_STATE_RUNNING}, nil
}

func (s *scriptedAgentServer) StreamEvents(req *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
	s.mu.Lock()
	s.seenSinceSeqs = append(s.seenSinceSeqs, req.GetSinceSeq())
	fn := s.streamFn
	s.mu.Unlock()
	if fn != nil {
		return fn(req, stream)
	}
	return nil
}

func startScriptedAgent(t *testing.T, impl *scriptedAgentServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	v1alpha1.RegisterAgentServiceServer(gs, impl)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	return lis.Addr().String()
}

func TestUniharnessServer_WatchSessionReconnectAndReconcile(t *testing.T) {
	ctx := context.Background()

	t.Run("reconnects on transient errors using remote_seq", func(t *testing.T) {
		var attempt atomic.Int32
		scripted := &scriptedAgentServer{
			streamFn: func(req *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
				n := attempt.Add(1)
				switch n {
				case 1:
					if err := stream.Send(&v1alpha1.Event{
						Seq:  1,
						Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: "part-1"}},
					}); err != nil {
						return err
					}
					return status.Error(codes.Unavailable, "router 5m timeout")
				case 2:
					if err := stream.Send(&v1alpha1.Event{
						Seq:  2,
						Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: "part-2"}},
					}); err != nil {
						return err
					}
					return status.Error(codes.ResourceExhausted, "slow consumer drop")
				default:
					// Also include a compaction IDLE event that must NOT prematurely suspend.
					if err := stream.Send(&v1alpha1.Event{
						Seq:  3,
						Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{State: v1alpha1.SessionState_SESSION_STATE_IDLE, Compaction: true}},
					}); err != nil {
						return err
					}
					if err := stream.Send(&v1alpha1.Event{
						Seq:  4,
						Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: "part-3"}},
					}); err != nil {
						return err
					}
					return stream.Send(&v1alpha1.Event{
						Seq:  5,
						Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{State: v1alpha1.SessionState_SESSION_STATE_IDLE}},
					})
				}
			},
		}
		addr := startScriptedAgent(t, scripted)
		st := memory.NewStore()
		tasks := newFakeTaskLifecycle()
		srv := newFastTestServer(t, st, tasks, dialLocalAddr(addr))

		sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Gateway: &v1alpha1.GatewayRef{Name: "gw"}})
		if err != nil {
			t.Fatal(err)
		}
		// Seed a synthetic store event so LastSeq (1) != RemoteSeq (0), proving
		// watchSession uses RemoteSeq from GetSessionState rather than rec.LastSeq.
		rec, err := st.GetSession(ctx, "default", sess.GetId())
		if err != nil {
			t.Fatal(err)
		}
		if err := st.UpdateSession(ctx, rec, []*v1alpha1.Event{{
			Type: &v1alpha1.Event_Error{Error: &v1alpha1.ErrorEvent{Text: "prior synthetic"}},
		}}, nil); err != nil {
			t.Fatal(err)
		}

		if _, err := srv.Send(ctx, &v1alpha1.SendRequest{
			SessionId: sess.GetId(),
			Input:     &v1alpha1.InputEvent{Text: "go"},
		}); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 5*time.Second, func() bool {
			r, err := st.GetSession(ctx, "default", sess.GetId())
			return err == nil && r.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
		}, "reconnecting watcher to finish")

		scripted.mu.Lock()
		gotSince := slices.Clone(scripted.seenSinceSeqs)
		scripted.mu.Unlock()
		wantSince := []int64{0, 1, 2}
		if !slices.Equal(gotSince, wantSince) {
			t.Fatalf("reconnect SinceSeqs = %v, want %v", gotSince, wantSince)
		}
		events, err := st.ListSessionEvents(ctx, "default", sess.GetId(), 0)
		if err != nil {
			t.Fatal(err)
		}
		var outputs []string
		for _, ev := range events {
			if txt := ev.GetOutput().GetText(); txt != "" {
				outputs = append(outputs, txt)
			}
		}
		if !slices.Equal(outputs, []string{"part-1", "part-2", "part-3"}) {
			t.Fatalf("persisted outputs = %v, want [part-1 part-2 part-3]", outputs)
		}
	})

	t.Run("reconciles IDLE when live actor is IDLE with no unread events", func(t *testing.T) {
		scripted := &scriptedAgentServer{
			getSessionFn: func(req *v1alpha1.GetSessionRequest) (*v1alpha1.Session, error) {
				return &v1alpha1.Session{Id: req.GetSessionId(), State: v1alpha1.SessionState_SESSION_STATE_IDLE}, nil
			},
			streamFn: func(_ *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
				<-stream.Context().Done()
				return status.FromContextError(stream.Context().Err()).Err()
			},
		}
		addr := startScriptedAgent(t, scripted)
		st := memory.NewStore()
		tasks := newFakeTaskLifecycle()
		srv := newFastTestServer(t, st, tasks, dialLocalAddr(addr))

		sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Gateway: &v1alpha1.GatewayRef{Name: "gw"}})
		if err != nil {
			t.Fatal(err)
		}
		rec, err := st.GetSession(ctx, "default", sess.GetId())
		if err != nil {
			t.Fatal(err)
		}
		rec.Session.State = v1alpha1.SessionState_SESSION_STATE_RUNNING
		if err := st.UpdateSession(ctx, rec, nil, nil); err != nil {
			t.Fatal(err)
		}

		srv.ensureWatcher("default", sess.GetId())
		waitFor(t, 5*time.Second, func() bool {
			r, err := st.GetSession(ctx, "default", sess.GetId())
			return err == nil && r.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
		}, "live IDLE reconciliation")
		taskKey := "default/" + SessionTaskName(sess.GetId())
		tasks.mu.Lock()
		if tasks.suspended[taskKey] != 1 {
			t.Fatalf("suspended = %d, want 1", tasks.suspended[taskKey])
		}
		tasks.mu.Unlock()
	})

	t.Run("reconciles IDLE after max consecutive transient failures", func(t *testing.T) {
		st := memory.NewStore()
		tasks := newFakeTaskLifecycle()
		srv := newFastTestServer(t, st, tasks, func(context.Context, string, string) (v1alpha1.AgentServiceClient, func(), error) {
			return nil, nil, status.Error(codes.Unavailable, "actor unreachable")
		})
		srv.maxReconnectFailures = 3

		sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Gateway: &v1alpha1.GatewayRef{Name: "gw"}})
		if err != nil {
			t.Fatal(err)
		}
		rec, err := st.GetSession(ctx, "default", sess.GetId())
		if err != nil {
			t.Fatal(err)
		}
		rec.Session.State = v1alpha1.SessionState_SESSION_STATE_RUNNING
		if err := st.UpdateSession(ctx, rec, nil, nil); err != nil {
			t.Fatal(err)
		}

		srv.ensureWatcher("default", sess.GetId())
		waitFor(t, 5*time.Second, func() bool {
			r, err := st.GetSession(ctx, "default", sess.GetId())
			return err == nil && r.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
		}, "unreachable actor reconciliation")
		events, err := st.ListSessionEvents(ctx, "default", sess.GetId(), 0)
		if err != nil || len(events) == 0 || events[len(events)-1].GetState().GetError() == "" {
			t.Fatalf("expected synthetic IDLE error event, got %v, %v", events, err)
		}
	})
}

type conflictInjectStore struct {
	store.Store
	mu       sync.Mutex
	onUpdate func(ctx context.Context, rec *store.SessionRecord, events []*v1alpha1.Event, state []byte) error
}

func (c *conflictInjectStore) UpdateSession(ctx context.Context, rec *store.SessionRecord, events []*v1alpha1.Event, state []byte) error {
	c.mu.Lock()
	fn := c.onUpdate
	c.mu.Unlock()
	if fn != nil {
		if err := fn(ctx, rec, events, state); err != nil {
			return err
		}
	}
	return c.Store.UpdateSession(ctx, rec, events, state)
}

func TestUniharnessServer_WatchSessionConflictDedupeAndIdleRetry(t *testing.T) {
	ctx := context.Background()
	scripted := &scriptedAgentServer{
		streamFn: func(_ *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
			for _, ev := range []*v1alpha1.Event{
				{Seq: 1, Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: "msg-1"}}},
				{Seq: 2, Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{State: v1alpha1.SessionState_SESSION_STATE_IDLE}}},
			} {
				if err := stream.Send(ev); err != nil {
					return err
				}
			}
			<-stream.Context().Done()
			return nil
		},
	}
	addr := startScriptedAgent(t, scripted)
	base := memory.NewStore()
	var injectedDup, injectedIdleConflict atomic.Bool
	wrapped := &conflictInjectStore{
		Store: base,
		onUpdate: func(ctx context.Context, rec *store.SessionRecord, events []*v1alpha1.Event, _ []byte) error {
			if len(events) == 1 && events[0].GetOutput().GetText() == "msg-1" && injectedDup.CompareAndSwap(false, true) {
				// Simulate a peer replica persisting remote seq 1 concurrently.
				peer, err := base.GetSession(ctx, rec.Session.GetAtespace(), rec.Session.GetId())
				if err != nil {
					return err
				}
				return base.UpdateSession(ctx, peer, []*v1alpha1.Event{proto.CloneOf(events[0])}, marshalState(uniharnessState{RemoteSeq: 1}))
			}
			if len(events) == 1 && events[0].GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE && injectedIdleConflict.CompareAndSwap(false, true) {
				// Simulate an unrelated metadata bump causing ErrConflict on the IDLE write.
				peer, err := base.GetSession(ctx, rec.Session.GetAtespace(), rec.Session.GetId())
				if err != nil {
					return err
				}
				return base.UpdateSession(ctx, peer, nil, nil)
			}
			return nil
		},
	}
	tasks := newFakeTaskLifecycle()
	srv := newFastTestServer(t, wrapped, tasks, dialLocalAddr(addr))

	sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Gateway: &v1alpha1.GatewayRef{Name: "gw"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Send(ctx, &v1alpha1.SendRequest{
		SessionId: sess.GetId(),
		Input:     &v1alpha1.InputEvent{Text: "go"},
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, func() bool {
		r, err := base.GetSession(ctx, "default", sess.GetId())
		return err == nil && r.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
	}, "IDLE persisted after CAS retry")

	events, err := base.ListSessionEvents(ctx, "default", sess.GetId(), 0)
	if err != nil {
		t.Fatal(err)
	}
	var msg1Count, idleCount int
	for _, ev := range events {
		if ev.GetOutput().GetText() == "msg-1" {
			msg1Count++
		}
		if ev.GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE {
			idleCount++
		}
	}
	if msg1Count != 1 {
		t.Fatalf("msg-1 persisted %d times, want 1 (deduped on conflict)", msg1Count)
	}
	if idleCount != 1 {
		t.Fatalf("IDLE persisted %d times, want 1 (retried on conflict)", idleCount)
	}
}

func TestUniharnessServer_SendCASAndRollback(t *testing.T) {
	ctx := context.Background()

	t.Run("concurrent Send allows only one winner", func(t *testing.T) {
		bh := blockingHarness{started: make(chan struct{}, 1), release: make(chan struct{})}
		addr := startTestUniharnessWithHarness(t, bh)
		st := memory.NewStore()
		tasks := newFakeTaskLifecycle()
		srv := newFastTestServer(t, st, tasks, dialLocalAddr(addr))

		sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Gateway: &v1alpha1.GatewayRef{Name: "gw"}})
		if err != nil {
			t.Fatal(err)
		}

		const workers = 6
		var wg sync.WaitGroup
		var okCount, busyCount atomic.Int32
		start := make(chan struct{})
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, err := srv.Send(ctx, &v1alpha1.SendRequest{
					SessionId: sess.GetId(),
					Input:     &v1alpha1.InputEvent{Text: "race"},
				})
				switch status.Code(err) {
				case codes.OK:
					okCount.Add(1)
				case codes.FailedPrecondition:
					busyCount.Add(1)
				default:
					t.Errorf("unexpected concurrent Send err: %v", err)
				}
			}()
		}
		close(start)
		wg.Wait()

		if okCount.Load() != 1 || busyCount.Load() != workers-1 {
			t.Fatalf("ok=%d busy=%d, want 1 and %d", okCount.Load(), busyCount.Load(), workers-1)
		}
		taskKey := "default/" + SessionTaskName(sess.GetId())
		tasks.mu.Lock()
		if tasks.resumed[taskKey] != 1 {
			t.Fatalf("ResumeTask called %d times, want 1", tasks.resumed[taskKey])
		}
		tasks.mu.Unlock()

		close(bh.release)
		waitFor(t, 5*time.Second, func() bool {
			r, err := st.GetSession(ctx, "default", sess.GetId())
			return err == nil && r.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
		}, "blocking turn to complete")
	})

	t.Run("rollback on ResumeTask, dial, and client.Send errors", func(t *testing.T) {
		scripted := &scriptedAgentServer{sendErr: status.Error(codes.Internal, "harness boom")}
		addr := startScriptedAgent(t, scripted)
		st := memory.NewStore()
		tasks := newFakeTaskLifecycle()
		var failDial atomic.Bool
		srv := newFastTestServer(t, st, tasks, func(ctx context.Context, ns, name string) (v1alpha1.AgentServiceClient, func(), error) {
			if failDial.Load() {
				return nil, nil, status.Error(codes.Unavailable, "dial failed")
			}
			return dialLocalAddr(addr)(ctx, ns, name)
		})

		sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Gateway: &v1alpha1.GatewayRef{Name: "gw"}})
		if err != nil {
			t.Fatal(err)
		}
		taskKey := "default/" + SessionTaskName(sess.GetId())

		// 1. ResumeTask failure: rollback state to IDLE, do NOT suspend.
		tasks.resumeErr = func(_, _ string) error { return status.Error(codes.Unavailable, "resume boom") }
		if _, err := srv.Send(ctx, &v1alpha1.SendRequest{SessionId: sess.GetId(), Input: &v1alpha1.InputEvent{Text: "a"}}); err == nil {
			t.Fatal("expected ResumeTask failure")
		}
		tasks.resumeErr = nil
		rec, err := st.GetSession(ctx, "default", sess.GetId())
		if err != nil || rec.Session.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE {
			t.Fatalf("state after ResumeTask error = %v, %v; want IDLE", rec, err)
		}
		if tasks.suspended[taskKey] != 0 {
			t.Fatalf("SuspendTask should not be called if ResumeTask failed, got %d", tasks.suspended[taskKey])
		}

		// 2. Dial failure after ResumeTask: rollback to IDLE AND suspend.
		failDial.Store(true)
		if _, err := srv.Send(ctx, &v1alpha1.SendRequest{SessionId: sess.GetId(), Input: &v1alpha1.InputEvent{Text: "b"}}); err == nil {
			t.Fatal("expected dial failure")
		}
		failDial.Store(false)
		rec, err = st.GetSession(ctx, "default", sess.GetId())
		if err != nil || rec.Session.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE {
			t.Fatalf("state after dial error = %v, %v; want IDLE", rec, err)
		}
		if tasks.suspended[taskKey] != 1 {
			t.Fatalf("expected SuspendTask after dial failure, got %d", tasks.suspended[taskKey])
		}

		// 3. client.Send failure after ResumeTask: rollback to IDLE AND suspend.
		if _, err := srv.Send(ctx, &v1alpha1.SendRequest{SessionId: sess.GetId(), Input: &v1alpha1.InputEvent{Text: "c"}}); err == nil {
			t.Fatal("expected client.Send failure")
		}
		rec, err = st.GetSession(ctx, "default", sess.GetId())
		if err != nil || rec.Session.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE {
			t.Fatalf("state after client.Send error = %v, %v; want IDLE", rec, err)
		}
		if tasks.suspended[taskKey] != 2 {
			t.Fatalf("expected SuspendTask after client.Send failure, got %d", tasks.suspended[taskKey])
		}
	})
}

func TestUniharnessServer_CancelAndAnswerPermission(t *testing.T) {
	ctx := context.Background()
	addr := startTestUniharnessWithHarness(t, askHarness{})
	st := memory.NewStore()
	tasks := newFakeTaskLifecycle()
	var dialCount atomic.Int32
	srv := newFastTestServer(t, st, tasks, func(ctx context.Context, ns, name string) (v1alpha1.AgentServiceClient, func(), error) {
		dialCount.Add(1)
		return dialLocalAddr(addr)(ctx, ns, name)
	})

	sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Gateway: &v1alpha1.GatewayRef{Name: "gw"}})
	if err != nil {
		t.Fatal(err)
	}

	// Cancel and AnswerPermission on an IDLE session must return
	// FailedPrecondition without dialing the actor.
	if _, err := srv.Cancel(ctx, &v1alpha1.CancelRequest{SessionId: sess.GetId()}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Cancel(IDLE) = %v, want FailedPrecondition", err)
	}
	if _, err := srv.AnswerPermission(ctx, &v1alpha1.AnswerPermissionRequest{
		SessionId: sess.GetId(),
		Id:        "perm-1",
		Decision:  v1alpha1.PermissionDecision_PERMISSION_DECISION_ALLOW,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("AnswerPermission(IDLE) = %v, want FailedPrecondition", err)
	}
	if dialCount.Load() != 0 {
		t.Fatalf("dialCount = %d, want 0 when session is IDLE", dialCount.Load())
	}

	// Running session accepts AnswerPermission and finishes cleanly.
	if _, err := srv.Send(ctx, &v1alpha1.SendRequest{
		SessionId: sess.GetId(),
		Input:     &v1alpha1.InputEvent{Text: "ask"},
	}); err != nil {
		t.Fatal(err)
	}
	var permID string
	waitFor(t, 5*time.Second, func() bool {
		got, err := srv.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: sess.GetId()})
		if err != nil || len(got.GetPendingPermissions()) == 0 {
			return false
		}
		permID = got.GetPendingPermissions()[0].GetId()
		return true
	}, "pending permission to appear")

	if _, err := srv.AnswerPermission(ctx, &v1alpha1.AnswerPermissionRequest{
		SessionId: sess.GetId(),
		Id:        permID,
		Decision:  v1alpha1.PermissionDecision_PERMISSION_DECISION_ALLOW,
	}); err != nil {
		t.Fatalf("AnswerPermission(RUNNING): %v", err)
	}
	waitFor(t, 5*time.Second, func() bool {
		r, err := st.GetSession(ctx, "default", sess.GetId())
		return err == nil && r.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
	}, "session to finish after permission approval")
}

func TestUniharnessServer_StreamEventsReplayFollowAndRecreate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	addr := startTestUniharness(t)
	st := memory.NewStore()
	tasks := newFakeTaskLifecycle()
	srv := newFastTestServer(t, st, tasks, dialLocalAddr(addr))
	client := serveControlPlane(t, srv)

	id := uuid.NewString()
	if _, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		SessionId: id,
		Gateway:   &v1alpha1.GatewayRef{Name: "gw"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Send(ctx, &v1alpha1.SendRequest{
		SessionId: id,
		Input:     &v1alpha1.InputEvent{Text: "first"},
	}); err != nil {
		t.Fatal(err)
	}

	stream, err := client.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{SessionId: id})
	if err != nil {
		t.Fatal(err)
	}
	var lastSeq int64
	for {
		ev, err := stream.Recv()
		if err != nil {
			t.Fatalf("stream.Recv: %v", err)
		}
		lastSeq = ev.GetSeq()
		if ev.GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE {
			break
		}
	}

	// Delete the session and recreate a brand-new session with the exact same
	// UUID directly in the store (simulating delete+recreate between polls).
	if err := st.DeleteSession(ctx, "default", id); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Millisecond)
	recreatedTime := timestamppb.Now()
	newRec := &store.SessionRecord{Session: &v1alpha1.Session{
		Id:         id,
		Atespace:   "default",
		State:      v1alpha1.SessionState_SESSION_STATE_IDLE,
		CreateTime: recreatedTime,
		UpdateTime: recreatedTime,
	}}
	if err := st.CreateSession(ctx, newRec, []*v1alpha1.Event{
		{Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: "from-new-session"}}},
	}, nil); err != nil {
		t.Fatal(err)
	}

	ev, err := stream.Recv()
	if err != nil {
		t.Fatalf("expected synthetic CLOSED event after recreate, got err=%v", err)
	}
	if ev.GetState().GetState() != v1alpha1.SessionState_SESSION_STATE_CLOSED || ev.GetSeq() != lastSeq+1 {
		t.Fatalf("event after recreate = %v, want CLOSED with seq %d", ev, lastSeq+1)
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF after CLOSED, got %v", err)
	}

	// Verify normal DeleteSession also terminates an active StreamEvents cleanly.
	stream2, err := client.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{SessionId: id})
	if err != nil {
		t.Fatal(err)
	}
	firstEv, err := stream2.Recv()
	if err != nil || firstEv.GetOutput().GetText() != "from-new-session" {
		t.Fatalf("stream2 replay = %v, %v", firstEv, err)
	}
	if _, err := client.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{SessionId: id}); err != nil {
		t.Fatal(err)
	}
	closedEv, err := stream2.Recv()
	if err != nil || closedEv.GetState().GetState() != v1alpha1.SessionState_SESSION_STATE_CLOSED {
		t.Fatalf("stream2 delete event = %v, %v; want CLOSED", closedEv, err)
	}
	if _, err := stream2.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("stream2 after CLOSED = %v, want EOF", err)
	}
}

func TestUniharnessServer_GetSessionPreservesControlPlaneFields(t *testing.T) {
	ctx := context.Background()
	wrongTime := timestamppb.New(time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC))
	scripted := &scriptedAgentServer{
		getSessionFn: func(req *v1alpha1.GetSessionRequest) (*v1alpha1.Session, error) {
			return &v1alpha1.Session{
				Id:         req.GetSessionId(),
				Atespace:   "default", // differs from team-a
				State:      v1alpha1.SessionState_SESSION_STATE_IDLE,
				CreateTime: wrongTime,
				PendingPermissions: []*v1alpha1.PermissionRequest{
					{Id: "perm-1", Tool: "Bash", Title: "run"},
				},
			}, nil
		},
	}
	addr := startScriptedAgent(t, scripted)
	st := memory.NewStore()
	tasks := newFakeTaskLifecycle()
	var dialCount atomic.Int32
	srv := newFastTestServer(t, st, tasks, func(ctx context.Context, ns, name string) (v1alpha1.AgentServiceClient, func(), error) {
		dialCount.Add(1)
		return dialLocalAddr(addr)(ctx, ns, name)
	})

	created, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Atespace: "team-a",
		Gateway:  &v1alpha1.GatewayRef{Name: "gw"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// While IDLE, GetSession does NOT dial the actor.
	idleGot, err := srv.GetSession(ctx, &v1alpha1.GetSessionRequest{Atespace: "team-a", SessionId: created.GetId()})
	if err != nil || idleGot.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE {
		t.Fatalf("GetSession(IDLE) = %v, %v", idleGot, err)
	}
	if dialCount.Load() != 0 {
		t.Fatalf("GetSession(IDLE) dialed actor %d times, want 0", dialCount.Load())
	}

	// Mark RUNNING in store; GetSession merges PendingPermissions while
	// preserving Atespace, CreateTime, and RUNNING state.
	rec, err := st.GetSession(ctx, "team-a", created.GetId())
	if err != nil {
		t.Fatal(err)
	}
	rec.Session.State = v1alpha1.SessionState_SESSION_STATE_RUNNING
	if err := st.UpdateSession(ctx, rec, nil, nil); err != nil {
		t.Fatal(err)
	}

	got, err := srv.GetSession(ctx, &v1alpha1.GetSessionRequest{Atespace: "team-a", SessionId: created.GetId()})
	if err != nil {
		t.Fatalf("GetSession(RUNNING): %v", err)
	}
	if got.GetAtespace() != "team-a" {
		t.Errorf("atespace = %q, want team-a", got.GetAtespace())
	}
	if got.GetState() != v1alpha1.SessionState_SESSION_STATE_RUNNING {
		t.Errorf("state = %v, want RUNNING (must not report IDLE before SuspendTask)", got.GetState())
	}
	if !proto.Equal(got.GetCreateTime(), created.GetCreateTime()) {
		t.Errorf("create_time = %v, want %v", got.GetCreateTime(), created.GetCreateTime())
	}
	if len(got.GetPendingPermissions()) != 1 || got.GetPendingPermissions()[0].GetId() != "perm-1" {
		t.Errorf("pending_permissions = %v, want [perm-1]", got.GetPendingPermissions())
	}
}

func TestUniharnessServer_CancelRunningAndTerminalReconcile(t *testing.T) {
	ctx := context.Background()

	t.Run("Cancel while RUNNING interrupts turn and suspends", func(t *testing.T) {
		bh := blockingHarness{started: make(chan struct{}, 1), release: make(chan struct{})}
		defer close(bh.release)
		addr := startTestUniharnessWithHarness(t, bh)
		st := memory.NewStore()
		tasks := newFakeTaskLifecycle()
		srv := newFastTestServer(t, st, tasks, dialLocalAddr(addr))

		sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Gateway: &v1alpha1.GatewayRef{Name: "gw"}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := srv.Send(ctx, &v1alpha1.SendRequest{
			SessionId: sess.GetId(),
			Input:     &v1alpha1.InputEvent{Text: "cancel-me"},
		}); err != nil {
			t.Fatal(err)
		}
		<-bh.started
		if _, err := srv.Cancel(ctx, &v1alpha1.CancelRequest{SessionId: sess.GetId()}); err != nil {
			t.Fatalf("Cancel(RUNNING): %v", err)
		}
		waitFor(t, 5*time.Second, func() bool {
			r, err := st.GetSession(ctx, "default", sess.GetId())
			return err == nil && r.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
		}, "canceled session to become IDLE")
		events, err := st.ListSessionEvents(ctx, "default", sess.GetId(), 0)
		if err != nil || len(events) == 0 || events[len(events)-1].GetState().GetError() != "canceled" {
			t.Fatalf("expected terminal canceled event, got %v, %v", events, err)
		}
	})

	t.Run("terminal NotFound reconciles immediately without retrying", func(t *testing.T) {
		var probeCalls atomic.Int32
		scripted := &scriptedAgentServer{
			getSessionFn: func(*v1alpha1.GetSessionRequest) (*v1alpha1.Session, error) {
				probeCalls.Add(1)
				return nil, status.Error(codes.NotFound, "session vanished")
			},
		}
		addr := startScriptedAgent(t, scripted)
		st := memory.NewStore()
		tasks := newFakeTaskLifecycle()
		srv := newFastTestServer(t, st, tasks, dialLocalAddr(addr))

		sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Gateway: &v1alpha1.GatewayRef{Name: "gw"}})
		if err != nil {
			t.Fatal(err)
		}
		rec, err := st.GetSession(ctx, "default", sess.GetId())
		if err != nil {
			t.Fatal(err)
		}
		rec.Session.State = v1alpha1.SessionState_SESSION_STATE_RUNNING
		if err := st.UpdateSession(ctx, rec, nil, nil); err != nil {
			t.Fatal(err)
		}
		srv.ensureWatcher("default", sess.GetId())
		waitFor(t, 5*time.Second, func() bool {
			r, err := st.GetSession(ctx, "default", sess.GetId())
			return err == nil && r.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
		}, "terminal NotFound reconciliation")
		if got := probeCalls.Load(); got != 1 {
			t.Fatalf("probeCalls = %d, want 1 (no retries on terminal error)", got)
		}
	})

	t.Run("ensureWatcher exit does not clobber replacement watcher", func(t *testing.T) {
		releaseFirst := make(chan struct{})
		firstEntered := make(chan struct{}, 1)
		secondEntered := make(chan struct{}, 1)
		var dialNum atomic.Int32

		st := memory.NewStore()
		tasks := newFakeTaskLifecycle()
		srv := newFastTestServer(t, st, tasks, func(ctx context.Context, _, _ string) (v1alpha1.AgentServiceClient, func(), error) {
			if dialNum.Add(1) == 1 {
				select {
				case firstEntered <- struct{}{}:
				default:
				}
				<-releaseFirst
				return nil, nil, status.Error(codes.Canceled, "stopped")
			}
			select {
			case secondEntered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, nil, status.FromContextError(ctx.Err()).Err()
		})

		sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Gateway: &v1alpha1.GatewayRef{Name: "gw"}})
		if err != nil {
			t.Fatal(err)
		}
		rec, err := st.GetSession(ctx, "default", sess.GetId())
		if err != nil {
			t.Fatal(err)
		}
		rec.Session.State = v1alpha1.SessionState_SESSION_STATE_RUNNING
		if err := st.UpdateSession(ctx, rec, nil, nil); err != nil {
			t.Fatal(err)
		}

		srv.ensureWatcher("default", sess.GetId())
		<-firstEntered
		srv.stopWatcher("default", sess.GetId())
		srv.ensureWatcher("default", sess.GetId())
		<-secondEntered

		// Letting the first watcher exit must not remove the second watcher.
		close(releaseFirst)
		time.Sleep(30 * time.Millisecond)

		srv.mu.Lock()
		_, stillTracked := srv.watchers[sessionKey("default", sess.GetId())]
		srv.mu.Unlock()
		if !stillTracked {
			t.Fatal("replacement watcher entry was deleted by exiting old watcher")
		}
	})

	t.Run("Send resets remote_seq when remote session is recreated fresh", func(t *testing.T) {
		addr1 := startTestUniharness(t)
		addr2 := startTestUniharness(t) // fresh uniharness simulating wiped .uniharness dir
		var currentAddr atomic.Pointer[string]
		currentAddr.Store(&addr1)

		st := memory.NewStore()
		tasks := newFakeTaskLifecycle()
		srv := newFastTestServer(t, st, tasks, func(ctx context.Context, ns, name string) (v1alpha1.AgentServiceClient, func(), error) {
			return dialLocalAddr(*currentAddr.Load())(ctx, ns, name)
		})

		sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Gateway: &v1alpha1.GatewayRef{Name: "gw"}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := srv.Send(ctx, &v1alpha1.SendRequest{
			SessionId: sess.GetId(),
			Input:     &v1alpha1.InputEvent{Text: "before-wipe"},
		}); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 5*time.Second, func() bool {
			r, err := st.GetSession(ctx, "default", sess.GetId())
			return err == nil && r.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
		}, "turn 1 IDLE")

		// Point to a brand-new uniharness instance whose remote seq starts at 0.
		currentAddr.Store(&addr2)
		if _, err := srv.Send(ctx, &v1alpha1.SendRequest{
			SessionId: sess.GetId(),
			Input:     &v1alpha1.InputEvent{Text: "after-wipe"},
		}); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 5*time.Second, func() bool {
			r, err := st.GetSession(ctx, "default", sess.GetId())
			return err == nil && r.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
		}, "turn 2 after wipe IDLE")

		events, err := st.ListSessionEvents(ctx, "default", sess.GetId(), 0)
		if err != nil {
			t.Fatal(err)
		}
		var sawAfter bool
		for _, ev := range events {
			if ev.GetOutput().GetText() == "echo:after-wipe" {
				sawAfter = true
			}
		}
		if !sawAfter {
			t.Fatalf("expected echo:after-wipe persisted after remote session reset, got %v", events)
		}
	})

	t.Run("DeleteSession retries CLOSED event on conflict", func(t *testing.T) {
		base := memory.NewStore()
		var injected atomic.Bool
		wrapped := &conflictInjectStore{
			Store: base,
			onUpdate: func(ctx context.Context, rec *store.SessionRecord, events []*v1alpha1.Event, _ []byte) error {
				if len(events) == 1 && events[0].GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_CLOSED && injected.CompareAndSwap(false, true) {
					peer, err := base.GetSession(ctx, rec.Session.GetAtespace(), rec.Session.GetId())
					if err != nil {
						return err
					}
					return base.UpdateSession(ctx, peer, nil, nil)
				}
				return nil
			},
		}
		tasks := newFakeTaskLifecycle()
		srv := newFastTestServer(t, wrapped, tasks, dialLocalAddr(startTestUniharness(t)))

		sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Gateway: &v1alpha1.GatewayRef{Name: "gw"}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := srv.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{SessionId: sess.GetId()}); err != nil {
			t.Fatalf("DeleteSession: %v", err)
		}
		if !injected.Load() {
			t.Fatal("expected conflict to be injected on DeleteSession CLOSED write")
		}
		if _, err := base.GetSession(ctx, "default", sess.GetId()); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("expected session deleted, got %v", err)
		}
	})
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
