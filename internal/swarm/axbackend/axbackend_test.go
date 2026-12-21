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

package axbackend

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

type mockExecCall struct {
	sessionID string
	command   []string
	cwd       string
	stdin     string
	env       map[string]string
}

type mockAXServer struct {
	v1alpha1.UnimplementedAXServer
	v1alpha1.UnimplementedAgentServiceServer

	mu              sync.Mutex
	workspaces      map[string]*v1alpha1.Workspace
	createWSCount   int
	getWSCount      int
	sessions        map[string]*v1alpha1.Session
	createReqs      []*v1alpha1.CreateSessionRequest
	forkReqs        []*v1alpha1.ForkSessionRequest
	sendReqs        []*v1alpha1.SendEventsRequest
	deletedSessions []string
	execCalls       []mockExecCall

	// Stream scripting per sessionID.
	eventsBySession map[string][]*v1alpha1.Event
	streamDrops     map[string][]error // injected once per StreamEvents call when non-empty
	diffBySession   map[string]string
	execHook        func(ctx context.Context, req *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error)
	sendHook        func(ctx context.Context, req *v1alpha1.SendEventsRequest) (*v1alpha1.Session, error)
	idleErr         string
	streamSinceSeqs []int64
}

func newMockAXServer() *mockAXServer {
	return &mockAXServer{
		workspaces:      make(map[string]*v1alpha1.Workspace),
		sessions:        make(map[string]*v1alpha1.Session),
		eventsBySession: make(map[string][]*v1alpha1.Event),
		streamDrops:     make(map[string][]error),
		diffBySession:   make(map[string]string),
	}
}

func (m *mockAXServer) GetWorkspace(_ context.Context, req *v1alpha1.GetWorkspaceRequest) (*v1alpha1.Workspace, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.getWSCount++
	ws, ok := m.workspaces[req.GetName()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "workspace %s not found", req.GetName())
	}
	return proto.CloneOf(ws), nil
}

func (m *mockAXServer) CreateWorkspace(_ context.Context, req *v1alpha1.CreateWorkspaceRequest) (*v1alpha1.Workspace, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ws := proto.CloneOf(req.GetWorkspace())
	name := ws.GetMetadata().GetName()
	if _, exists := m.workspaces[name]; exists {
		return nil, status.Errorf(codes.AlreadyExists, "workspace %s already exists", name)
	}
	m.createWSCount++
	ws.Status = &v1alpha1.WorkspaceStatus{Phase: v1alpha1.WorkspacePhaseReady}
	m.workspaces[name] = ws
	return proto.CloneOf(ws), nil
}

func (m *mockAXServer) CreateSession(_ context.Context, req *v1alpha1.CreateSessionRequest) (*v1alpha1.Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.createReqs = append(m.createReqs, proto.CloneOf(req))
	sess := &v1alpha1.Session{
		Id:       req.GetSessionId(),
		Atespace: req.GetAtespace(),
		State:    v1alpha1.SessionState_SESSION_STATE_IDLE,
		Labels:   req.GetLabels(),
	}
	m.sessions[sess.Id] = sess
	return proto.CloneOf(sess), nil
}

func (m *mockAXServer) ForkSession(_ context.Context, req *v1alpha1.ForkSessionRequest) (*v1alpha1.Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.sessions[req.GetSourceSessionId()]; !ok {
		return nil, status.Errorf(codes.NotFound, "source session %s not found", req.GetSourceSessionId())
	}
	m.forkReqs = append(m.forkReqs, proto.CloneOf(req))
	sess := &v1alpha1.Session{
		Id:              req.GetSessionId(),
		Atespace:        req.GetAtespace(),
		State:           v1alpha1.SessionState_SESSION_STATE_IDLE,
		ParentSessionId: req.GetSourceSessionId(),
		Labels:          req.GetLabels(),
	}
	m.sessions[sess.Id] = sess
	return proto.CloneOf(sess), nil
}

func (m *mockAXServer) SendEvents(ctx context.Context, req *v1alpha1.SendEventsRequest) (*v1alpha1.Session, error) {
	m.mu.Lock()
	hook := m.sendHook
	m.mu.Unlock()
	if hook != nil {
		if resp, err := hook(ctx, req); resp != nil || err != nil {
			return resp, err
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	sess, ok := m.sessions[req.GetSessionId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "session %s not found", req.GetSessionId())
	}
	m.sendReqs = append(m.sendReqs, proto.CloneOf(req))
	baseSeq := int64(len(m.eventsBySession[sess.Id]))
	m.eventsBySession[sess.Id] = append(m.eventsBySession[sess.Id],
		&v1alpha1.Event{
			Seq:  baseSeq + 1,
			Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{State: v1alpha1.SessionState_SESSION_STATE_RUNNING}},
		},
		&v1alpha1.Event{
			Seq:  baseSeq + 2,
			Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: "part1-"}},
		},
		&v1alpha1.Event{
			Seq:  baseSeq + 3,
			Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: "part2"}},
		},
		&v1alpha1.Event{
			Seq: baseSeq + 4,
			Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{
				State: v1alpha1.SessionState_SESSION_STATE_IDLE,
				Usage: &v1alpha1.Usage{TotalTokens: 1234},
				Error: m.idleErr,
			}},
		},
	)
	out := proto.CloneOf(sess)
	out.State = v1alpha1.SessionState_SESSION_STATE_RUNNING
	out.LastSeq = baseSeq
	return out, nil
}

func (m *mockAXServer) StreamEvents(req *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
	m.mu.Lock()
	id := req.GetSessionId()
	m.streamSinceSeqs = append(m.streamSinceSeqs, req.GetSinceSeq())
	var events []*v1alpha1.Event
	for _, ev := range m.eventsBySession[id] {
		if ev.GetSeq() > req.GetSinceSeq() {
			events = append(events, proto.CloneOf(ev))
		}
	}
	var dropErr error
	if drops := m.streamDrops[id]; len(drops) > 0 {
		dropErr = drops[0]
		m.streamDrops[id] = drops[1:]
	}
	m.mu.Unlock()

	for i, ev := range events {
		if err := stream.Send(ev); err != nil {
			return err
		}
		if dropErr != nil && i == 1 {
			return dropErr
		}
	}
	if dropErr != nil {
		return dropErr
	}
	return nil
}

func (m *mockAXServer) ExecSession(ctx context.Context, req *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error) {
	m.mu.Lock()
	envCopy := make(map[string]string, len(req.GetEnv()))
	for k, v := range req.GetEnv() {
		envCopy[k] = v
	}
	m.execCalls = append(m.execCalls, mockExecCall{
		sessionID: req.GetSessionId(),
		command:   append([]string(nil), req.GetCommand()...),
		cwd:       req.GetCwd(),
		stdin:     string(req.GetStdin()),
		env:       envCopy,
	})
	hook := m.execHook
	diff := m.diffBySession[req.GetSessionId()]
	m.mu.Unlock()

	if hook != nil {
		if resp, err := hook(ctx, req); resp != nil || err != nil {
			return resp, err
		}
	}
	joined := strings.Join(req.GetCommand(), " ")
	if strings.Contains(joined, "git diff") {
		if diff == "" {
			diff = "diff --git a/main.go b/main.go\n+edited\n"
		}
		return &v1alpha1.ExecSessionResponse{ExitCode: 0, Stdout: []byte(diff)}, nil
	}
	return &v1alpha1.ExecSessionResponse{ExitCode: 0}, nil
}

func (m *mockAXServer) DeleteSession(_ context.Context, req *v1alpha1.DeleteSessionRequest) (*emptypb.Empty, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deletedSessions = append(m.deletedSessions, req.GetSessionId())
	delete(m.sessions, req.GetSessionId())
	return &emptypb.Empty{}, nil
}

func startMockServer(t *testing.T) (*mockAXServer, v1alpha1.AXClient, v1alpha1.AgentServiceClient) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	mock := newMockAXServer()
	v1alpha1.RegisterAXServer(srv, mock)
	v1alpha1.RegisterAgentServiceServer(srv, mock)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return mock, v1alpha1.NewAXClient(conn), v1alpha1.NewAgentServiceClient(conn)
}

func makeStarterDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	mustWrite(t, filepath.Join(dir, "go.mod"), "module example.com/t\n\ngo 1.22\n")
	mustWrite(t, filepath.Join(dir, "main.go"), "package main\nfunc main() {}\n")
	mustWrite(t, filepath.Join(dir, ".git", "HEAD"), "ref: refs/heads/main\n")
	mustWrite(t, filepath.Join(dir, "verify", "hidden_test.go"), "package main\n")
	return dir
}

func mustWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestWorkspaceCachingAndFork(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	dir := makeStarterDir(t)

	b, err := New(Config{
		AXClient:           axClient,
		AgentClient:        agentClient,
		Gateway:            "gemini-gw",
		Agent:              "agy",
		Model:              "gemini-3.1-pro-low",
		Image:              "example.com/uniharness@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		UseFork:            true,
		SnapshotFidelity:   ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		IdleGraceSeconds:   60,
		ReconnectBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx := context.Background()
	res1, err := b.RunWorker(ctx, WorkerTask{WorkerID: "w1", Prompt: "fix a", WorkDir: dir})
	if err != nil {
		t.Fatalf("RunWorker w1: %v", err)
	}
	res2, err := b.RunWorker(ctx, WorkerTask{WorkerID: "w2", Prompt: "fix b", WorkDir: dir})
	if err != nil {
		t.Fatalf("RunWorker w2: %v", err)
	}

	if res1.Summary != "part1-part2" || res1.Tokens != 1234 || !strings.Contains(res1.Patch, "+edited") {
		t.Fatalf("unexpected res1: %+v", res1)
	}
	if res2.Tokens != 1234 {
		t.Fatalf("unexpected res2: %+v", res2)
	}

	if mock.createWSCount != 1 {
		t.Fatalf("createWSCount = %d, want 1", mock.createWSCount)
	}
	for _, ws := range mock.workspaces {
		if len(ws.GetSpec().GetSetup().GetFiles()) != 2 {
			t.Fatalf("expected 2 inline files (excluding .git and verify), got %d", len(ws.GetSpec().GetSetup().GetFiles()))
		}
		if len(ws.GetSpec().GetSetup().GetCommands()) != 1 || !strings.Contains(ws.GetSpec().GetSetup().GetCommands()[0], "git init") {
			t.Fatalf("expected git init command, got %v", ws.GetSpec().GetSetup().GetCommands())
		}
	}

	// Fork mode: 1 base CreateSession + 2 ForkSessions.
	if len(mock.createReqs) != 1 {
		t.Fatalf("createReqs = %d, want 1 base session", len(mock.createReqs))
	}
	if !mock.createReqs[0].GetDebug() {
		t.Fatal("expected base session Debug=true")
	}
	if mock.createReqs[0].GetGateway().GetName() != "gemini-gw" {
		t.Fatalf("gateway = %q, want gemini-gw", mock.createReqs[0].GetGateway().GetName())
	}
	if mock.createReqs[0].GetSnapshotFidelity() != ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY {
		t.Fatalf("fidelity = %v, want MEMORY", mock.createReqs[0].GetSnapshotFidelity())
	}
	if len(mock.forkReqs) != 2 {
		t.Fatalf("forkReqs = %d, want 2", len(mock.forkReqs))
	}

	// A second backend instance should reuse the server-side Workspace without recreating it.
	b2, err := New(Config{
		AXClient:           axClient,
		AgentClient:        agentClient,
		Image:              "example.com/uniharness@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		UseFork:            false,
		ReconnectBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New b2: %v", err)
	}
	if _, err := b2.RunWorker(ctx, WorkerTask{WorkerID: "w3", Prompt: "fix c", WorkDir: dir}); err != nil {
		t.Fatalf("RunWorker w3: %v", err)
	}
	if mock.createWSCount != 1 {
		t.Fatalf("expected server-side workspace cache hit, createWSCount = %d", mock.createWSCount)
	}
	if len(mock.createReqs) != 2 || len(mock.forkReqs) != 2 {
		t.Fatalf("createReqs=%d forkReqs=%d, want 2 and 2", len(mock.createReqs), len(mock.forkReqs))
	}

	if err := b.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(mock.deletedSessions) != 3 {
		t.Fatalf("deletedSessions = %d, want 3", len(mock.deletedSessions))
	}
}

func TestStreamReconnectAndRetryPatchSync(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	dir := makeStarterDir(t)

	b, err := New(Config{
		AXClient:           axClient,
		AgentClient:        agentClient,
		Image:              "example.com/uniharness@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		UseFork:            false,
		ReconnectBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx := context.Background()
	wsName, err := b.ensureWorkspace(ctx, dir)
	if err != nil {
		t.Fatalf("ensureWorkspace: %v", err)
	}
	ws, err := b.ensureWorkerSession(ctx, "w1", wsName, false)
	if err != nil {
		t.Fatalf("ensureWorkerSession: %v", err)
	}
	mock.mu.Lock()
	mock.streamDrops[ws.id] = []error{
		status.Error(codes.Unavailable, "transient router reset"),
		io.EOF,
	}
	mock.mu.Unlock()

	res, err := b.RunWorker(ctx, WorkerTask{WorkerID: "w1", Prompt: "attempt 0", WorkDir: dir, Attempt: 0})
	if err != nil {
		t.Fatalf("attempt 0: %v", err)
	}
	if res.Summary != "part1-part2" || res.Tokens != 1234 {
		t.Fatalf("unexpected attempt 0 result: %+v", res)
	}
	if len(mock.streamSinceSeqs) < 2 || mock.streamSinceSeqs[1] != 2 {
		t.Fatalf("expected reconnect with since_seq=2, got %v", mock.streamSinceSeqs)
	}
	if mock.sendReqs[0].GetPermissionMode() != v1alpha1.PermissionMode_PERMISSION_MODE_BYPASS {
		t.Fatalf("permission mode = %v, want BYPASS", mock.sendReqs[0].GetPermissionMode())
	}
	if mock.sendReqs[0].GetIdempotencyKey() == "" {
		t.Fatal("expected non-empty idempotency key")
	}

	// Retry attempt 1 with an updated BasePatch.
	basePatch := "diff --git a/other.go b/other.go\n+merged\n"
	mock.mu.Lock()
	mock.diffBySession[ws.id] = "diff --git a/main.go b/main.go\n+retry-fix\n"
	mock.mu.Unlock()

	resRetry, err := b.RunWorker(ctx, WorkerTask{
		WorkerID:  "w1",
		Prompt:    "attempt 1",
		WorkDir:   dir,
		Attempt:   1,
		BasePatch: basePatch,
	})
	if err != nil {
		t.Fatalf("attempt 1: %v", err)
	}
	if !strings.Contains(resRetry.Patch, "+retry-fix") {
		t.Fatalf("unexpected retry patch: %q", resRetry.Patch)
	}
	if len(mock.createReqs) != 1 {
		t.Fatalf("expected session reuse, createReqs = %d", len(mock.createReqs))
	}
	if len(mock.execCalls) != 3 {
		t.Fatalf("execCalls = %d, want 3", len(mock.execCalls))
	}
	if mock.execCalls[1].stdin != basePatch || !strings.Contains(strings.Join(mock.execCalls[1].command, " "), "git apply") {
		t.Fatalf("expected sync patch exec call, got %+v", mock.execCalls[1])
	}
}

func TestAXBackendNoBasePatchDoubleApply(t *testing.T) {
	dirOrig := t.TempDir()
	_ = os.WriteFile(filepath.Join(dirOrig, "go.mod"), []byte("module demo\n"), 0o644)
	dirWave := t.TempDir()
	_ = os.WriteFile(filepath.Join(dirWave, "go.mod"), []byte("module demo\n"), 0o644)
	_ = os.WriteFile(filepath.Join(dirWave, "shared.go"), []byte("package demo\n"), 0o644)

	t.Run("reuses orig workspace and applies BasePatch once", func(t *testing.T) {
		mock, axClient, agentClient := startMockServer(t)
		b, err := New(Config{
			AXClient:    axClient,
			AgentClient: agentClient,
			Agent:       "agy",
			Image:       "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000000",
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()

		if _, err := b.RunWorker(ctx, WorkerTask{WorkerID: "coordinator", WorkDir: dirOrig}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.RunWorker(ctx, WorkerTask{
			WorkerID:  "w1",
			WorkDir:   dirWave,
			BasePatch: "diff --git a/shared.go b/shared.go\n",
		}); err != nil {
			t.Fatal(err)
		}
		if mock.createWSCount != 1 {
			t.Fatalf("expected 1 workspace (reused across waves), got %d", mock.createWSCount)
		}
		sawSync := false
		for _, ec := range mock.execCalls {
			if strings.Contains(strings.Join(ec.command, " "), "git apply") {
				sawSync = true
			}
		}
		if !sawSync {
			t.Fatal("expected git apply sync call when reusing orig workspace with BasePatch")
		}
	})

	t.Run("skips syncBasePatch on attempt 0 when workspace was created from BaseSHA", func(t *testing.T) {
		mock, axClient, agentClient := startMockServer(t)
		b, err := New(Config{
			AXClient:    axClient,
			AgentClient: agentClient,
			Agent:       "agy",
			Image:       "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000000",
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.RunWorker(context.Background(), WorkerTask{
			WorkerID:  "w1",
			WorkDir:   dirWave,
			BasePatch: "diff --git a/shared.go b/shared.go\n",
		}); err != nil {
			t.Fatal(err)
		}
		for _, ec := range mock.execCalls {
			if strings.Contains(strings.Join(ec.command, " "), "git apply") {
				t.Fatalf("unexpected git apply double-apply on fresh BaseSHA workspace")
			}
		}
	})
}

func TestAXBackendPerRoleAgentAndModelRouting(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	dir := makeStarterDir(t)

	b, err := New(Config{
		AXClient:           axClient,
		AgentClient:        agentClient,
		Gateway:            "gemini-gw",
		Agent:              "agy",
		Model:              "gemini-3.8-flash-medium",
		ModelCoordinator:   "gemini-3.1-pro-low",
		ModelWorker:        "gemini-3.8-flash-medium",
		Image:              "example.com/uniharness@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		UseFork:            true,
		ReconnectBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx := context.Background()

	// 1. Coordinator uses ModelCoordinator.
	if _, err := b.RunWorker(ctx, WorkerTask{
		WorkerID: "coordinator",
		Role:     "agent-coordinator",
		Agent:    "agy",
		Prompt:   "plan",
		WorkDir:  dir,
	}); err != nil {
		t.Fatalf("coordinator agy: %v", err)
	}
	// 2. Worker with explicit distinct agy model gets its own base session.
	if _, err := b.RunWorker(ctx, WorkerTask{
		WorkerID: "b1",
		Role:     "builder",
		Agent:    "agy",
		Model:    "gemini-4-neon-low",
		Prompt:   "build 1",
		WorkDir:  dir,
	}); err != nil {
		t.Fatalf("b1 agy: %v", err)
	}
	// 3. Claude worker gets claude base session (Gemini default model stripped).
	if _, err := b.RunWorker(ctx, WorkerTask{
		WorkerID: "b2",
		Role:     "builder",
		Agent:    "claude",
		Prompt:   "build 2",
		WorkDir:  dir,
	}); err != nil {
		t.Fatalf("b2 claude: %v", err)
	}
	// 4. Codex worker gets codex base session.
	if _, err := b.RunWorker(ctx, WorkerTask{
		WorkerID: "b3",
		Role:     "builder",
		Agent:    "codex",
		Prompt:   "build 3",
		WorkDir:  dir,
	}); err != nil {
		t.Fatalf("b3 codex: %v", err)
	}
	// 5. Unsupported "fast" agent is rejected cleanly.
	if _, err := b.RunWorker(ctx, WorkerTask{
		WorkerID: "bad",
		Role:     "builder",
		Agent:    "fast",
		Prompt:   "bad",
		WorkDir:  dir,
	}); err == nil || !strings.Contains(err.Error(), "unsupported agent") {
		t.Fatalf("expected unsupported agent error for fast, got %v", err)
	}

	if len(mock.createReqs) != 4 {
		t.Fatalf("createReqs = %d, want 4 distinct base sessions", len(mock.createReqs))
	}
	if len(mock.forkReqs) != 4 {
		t.Fatalf("forkReqs = %d, want 4", len(mock.forkReqs))
	}
	if len(mock.sendReqs) != 4 {
		t.Fatalf("sendReqs = %d, want 4", len(mock.sendReqs))
	}
	if err := b.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(mock.deletedSessions) != 8 {
		t.Fatalf("deletedSessions = %d, want 8", len(mock.deletedSessions))
	}
}

func TestAXBackendPartialDiffSalvage(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	mock.idleErr = "stuck loop detected"
	dir := makeStarterDir(t)

	b, err := New(Config{
		AXClient:           axClient,
		AgentClient:        agentClient,
		Agent:              "agy",
		Image:              "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		ReconnectBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	res, werr := b.RunWorker(context.Background(), WorkerTask{
		WorkerID: "b1",
		Role:     "builder",
		Prompt:   "fix",
		WorkDir:  dir,
	})
	if werr == nil || !res.Partial || !strings.Contains(res.Patch, "+edited") {
		t.Fatalf("expected session worker partial salvage, got res=%+v err=%v", res, werr)
	}

	beforeCalls := len(mock.execCalls)
	audRes, audErr := b.RunWorker(context.Background(), WorkerTask{
		WorkerID:      "coordinator",
		Role:          "agent-coordinator",
		AllowTextOnly: true,
		Prompt:        "coord",
		WorkDir:       dir,
	})
	if audErr == nil || audRes.Partial || audRes.Patch != "" {
		t.Fatalf("expected coordinator to skip partial diff salvage, got res=%+v err=%v", audRes, audErr)
	}
	if len(mock.execCalls) != beforeCalls {
		t.Fatalf("expected zero ExecSession calls on failed coordinator, got +%d", len(mock.execCalls)-beforeCalls)
	}
}

func TestAXBackendBuilderExcludesLiveOracles(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	dir := makeStarterDir(t)

	b, err := New(Config{
		AXClient:    axClient,
		AgentClient: agentClient,
		Agent:       "agy",
		Image:       "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if _, err := b.RunWorker(ctx, WorkerTask{
		WorkerID: "b1",
		Role:     "builder",
		Prompt:   "build",
		WorkDir:  dir,
	}); err != nil {
		t.Fatalf("builder RunWorker: %v", err)
	}
	if _, err := b.RunWorker(ctx, WorkerTask{
		WorkerID: "w-test-spec",
		Role:     "test-writer",
		Prompt:   "write tests",
		WorkDir:  dir,
	}); err != nil {
		t.Fatalf("test-writer RunWorker: %v", err)
	}

	if len(mock.execCalls) != 2 {
		t.Fatalf("expected 2 ExecSession git-diff calls, got %d", len(mock.execCalls))
	}
	builderDiffCmd := strings.Join(mock.execCalls[0].command, " ")
	if !strings.Contains(builderDiffCmd, "':!swarm_contract_*_test.go'") || !strings.Contains(builderDiffCmd, "':!swarm_contract_test.go'") {
		t.Fatalf("builder diff script must exclude injected oracle files, got: %s", builderDiffCmd)
	}
	twDiffCmd := strings.Join(mock.execCalls[1].command, " ")
	if strings.Contains(twDiffCmd, "swarm_contract_") {
		t.Fatalf("test-writer diff script must NOT exclude swarm_contract_*_test.go, got: %s", twDiffCmd)
	}

	// Execute real gitBuilderDiffScript against a temp git repo containing 0444 oracle files.
	repoDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(repoDir, "impl.go"), []byte("package demo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	initCmd := exec.Command("sh", "-c", gitInitScript)
	initCmd.Dir = repoDir
	if out, err := initCmd.CombinedOutput(); err != nil {
		t.Fatalf("gitInitScript: %v (%s)", err, string(out))
	}
	if err := os.WriteFile(filepath.Join(repoDir, "impl.go"), []byte("package demo\nfunc OK() bool { return true }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, oracleFile := range []string{"swarm_contract_spec_test.go", "swarm_contract_chaos_test.go", "swarm_contract_test.go"} {
		p := filepath.Join(repoDir, oracleFile)
		if err := os.WriteFile(p, []byte("package demo\n"), 0o444); err != nil {
			t.Fatal(err)
		}
	}
	diffCmd := exec.Command("sh", "-c", gitBuilderDiffScript)
	diffCmd.Dir = repoDir
	diffOut, err := diffCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("gitBuilderDiffScript: %v (%s)", err, string(diffOut))
	}
	diffStr := string(diffOut)
	if !strings.Contains(diffStr, "func OK() bool { return true }") {
		t.Fatalf("expected impl.go diff in gitBuilderDiffScript output, got:\n%s", diffStr)
	}
	for _, oracleFile := range []string{"swarm_contract_spec_test.go", "swarm_contract_chaos_test.go", "swarm_contract_test.go"} {
		if strings.Contains(diffStr, oracleFile) {
			t.Fatalf("expected %s excluded from gitBuilderDiffScript output, got:\n%s", oracleFile, diffStr)
		}
	}
}

func TestAXBackendSandboxCrashRetry(t *testing.T) {
	t.Run("recovers from RST_STREAM INTERNAL_ERROR with fresh non-forked session, GOMAXPROCS=2, and BasePatch resync", func(t *testing.T) {
		mock, axClient, agentClient := startMockServer(t)
		var logBuf bytes.Buffer
		dir := makeStarterDir(t)

		b, err := New(Config{
			AXClient:           axClient,
			AgentClient:        agentClient,
			Agent:              "agy",
			Image:              "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
			UseFork:            true,
			Log:                &logBuf,
			ReconnectBaseDelay: time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}

		ctx := context.Background()
		if _, err := b.RunWorker(ctx, WorkerTask{
			WorkerID: "b1",
			Role:     "builder",
			Prompt:   "seed",
			WorkDir:  dir,
		}); err != nil {
			t.Fatalf("seed b1: %v", err)
		}

		var (
			hookMu           sync.Mutex
			repairCalls      int
			crashedSessionID string
			retrySessionID   string
			syncSessions     []string
			syncPatches      []string
		)
		mock.mu.Lock()
		mock.execHook = func(_ context.Context, req *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error) {
			if strings.Contains(strings.Join(req.GetCommand(), " "), "git apply --whitespace=nowarn") {
				hookMu.Lock()
				syncSessions = append(syncSessions, req.GetSessionId())
				syncPatches = append(syncPatches, string(req.GetStdin()))
				hookMu.Unlock()
				return &v1alpha1.ExecSessionResponse{ExitCode: 0}, nil
			}
			return nil, nil
		}
		mock.sendHook = func(_ context.Context, req *v1alpha1.SendEventsRequest) (*v1alpha1.Session, error) {
			if req.GetInput().GetText() != "repair failing test" {
				return nil, nil
			}
			hookMu.Lock()
			repairCalls++
			attempt := repairCalls
			if attempt == 1 {
				crashedSessionID = req.GetSessionId()
				hookMu.Unlock()
				return nil, status.Error(codes.Internal, "stream terminated by RST_STREAM with error code: INTERNAL_ERROR")
			}
			retrySessionID = req.GetSessionId()
			hookMu.Unlock()
			return nil, nil
		}
		mock.mu.Unlock()

		basePatch := "diff --git a/main.go b/main.go\n+base-winner-change\n"
		res, err := b.RunWorker(ctx, WorkerTask{
			WorkerID:     "w-repair",
			Role:         "builder",
			Prompt:       "repair failing test",
			WorkDir:      dir,
			BasePatch:    basePatch,
			LiveBoardURL: "http://ax-swarm-board:8090/swarms/s1",
			Token:        "tok",
		})
		if err != nil {
			t.Fatalf("expected crash retry to succeed, got err: %v", err)
		}
		if res.Summary != "part1-part2" || res.Tokens != 1234 || !strings.Contains(res.Patch, "+edited") {
			t.Fatalf("unexpected recovered result: %+v", res)
		}

		hookMu.Lock()
		gotCalls := repairCalls
		gotCrashed := crashedSessionID
		gotRetry := retrySessionID
		gotSyncSessions := append([]string(nil), syncSessions...)
		gotSyncPatches := append([]string(nil), syncPatches...)
		hookMu.Unlock()

		if gotCalls != 2 {
			t.Fatalf("expected 2 attempts (crash + 1 retry), got %d", gotCalls)
		}
		if gotCrashed == "" || gotRetry == "" || gotCrashed == gotRetry {
			t.Fatalf("expected fresh replacement session ID: crashed=%q retry=%q", gotCrashed, gotRetry)
		}
		if len(gotSyncSessions) != 2 || gotSyncSessions[0] != gotCrashed || gotSyncSessions[1] != gotRetry {
			t.Fatalf("expected BasePatch synced on both crashed and retry sessions, got sessions=%v", gotSyncSessions)
		}
		if gotSyncPatches[1] != basePatch {
			t.Fatalf("expected exact BasePatch resynced on retry, got %q", gotSyncPatches[1])
		}

		mock.mu.Lock()
		deleted := append([]string(nil), mock.deletedSessions...)
		createReqs := append([]*v1alpha1.CreateSessionRequest(nil), mock.createReqs...)
		forkReqs := append([]*v1alpha1.ForkSessionRequest(nil), mock.forkReqs...)
		mock.mu.Unlock()

		sawDeleted := false
		for _, id := range deleted {
			if id == gotCrashed {
				sawDeleted = true
				break
			}
		}
		if !sawDeleted {
			t.Fatalf("expected crashed session %q deleted, got %v", gotCrashed, deleted)
		}
		if len(createReqs) != 2 || len(forkReqs) != 2 {
			t.Fatalf("expected 2 CreateSession and 2 ForkSession, got create=%d fork=%d", len(createReqs), len(forkReqs))
		}
		retryEnv := make(map[string]string)
		for _, ev := range createReqs[1].GetEnv() {
			retryEnv[ev.GetName()] = ev.GetValue()
		}
		if retryEnv["GOMAXPROCS"] != "2" || retryEnv["GOMEMLIMIT"] != "3GiB" || retryEnv["AX_SWARM_BOARD_URL"] != "http://ax-swarm-board:8090/swarms/s1" {
			t.Fatalf("unexpected retry CreateSession env: %+v", retryEnv)
		}
		if !strings.Contains(logBuf.String(), "[axbackend] sandbox crashed (") || !strings.Contains(logBuf.String(), "; retrying worker w-repair with GOMAXPROCS=2") {
			t.Fatalf("expected crash retry log line, got %q", logBuf.String())
		}
	})

	t.Run("caps crash retries at 1 when replacement sandbox also crashes", func(t *testing.T) {
		mock, axClient, agentClient := startMockServer(t)
		dir := makeStarterDir(t)

		b, err := New(Config{
			AXClient:    axClient,
			AgentClient: agentClient,
			Agent:       "agy",
			Image:       "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		})
		if err != nil {
			t.Fatal(err)
		}

		var (
			mu    sync.Mutex
			calls int
		)
		mock.mu.Lock()
		mock.sendHook = func(_ context.Context, _ *v1alpha1.SendEventsRequest) (*v1alpha1.Session, error) {
			mu.Lock()
			calls++
			mu.Unlock()
			return nil, status.Error(codes.Unavailable, "TASK_STATE_CRASHED: transport is closing")
		}
		mock.mu.Unlock()

		_, werr := b.RunWorker(context.Background(), WorkerTask{
			WorkerID: "b1",
			Role:     "builder",
			Prompt:   "crash twice",
			WorkDir:  dir,
		})
		if werr == nil {
			t.Fatal("expected error after exhausting 1 crash retry")
		}
		mu.Lock()
		gotCalls := calls
		mu.Unlock()
		if gotCalls != 2 {
			t.Fatalf("expected exactly 2 attempts (initial + 1 retry), got %d", gotCalls)
		}
	})

	t.Run("does not retry when context is cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if isTransientSandboxCrash(ctx, status.Error(codes.Internal, "RST_STREAM INTERNAL_ERROR")) {
			t.Fatal("expected false when ctx is already cancelled")
		}
		if !isTransientSandboxCrash(context.Background(), status.Error(codes.Internal, "RST_STREAM INTERNAL_ERROR")) {
			t.Fatal("expected true for RST_STREAM INTERNAL_ERROR with live ctx")
		}
		if !isTransientSandboxCrash(context.Background(), status.Error(codes.Unknown, "actor entered TASK_STATE_CRASHED")) {
			t.Fatal("expected true for TASK_STATE_CRASHED with live ctx")
		}
		if !isTransientSandboxCrash(context.Background(), status.Error(codes.Unavailable, "transport is closing")) {
			t.Fatal("expected true for Unavailable transport is closing with live ctx")
		}
		if isTransientSandboxCrash(context.Background(), status.Error(codes.InvalidArgument, "bad prompt")) {
			t.Fatal("expected false for non-crash InvalidArgument")
		}
	})
}

func TestAXBackendAgyACPModelGuard(t *testing.T) {
	cases := []struct {
		agent string
		in    string
		want  string
	}{
		{"agy", "gemini-3-flash-preview", ""},
		{"agy", "gemini-2.5-pro", ""},
		{"agy", "gemini-2.5-flash", ""},
		{"agy", "gemini-flash-latest", ""},
		{"agy", "gemini-pro-latest", ""},
		{"agy", "gemini-4-neon", ""},
		{"agy", "models/gemini-3-flash-preview", ""},
		{"agy", "gemini-3.8-flash-minimal", ""},
		{"agy", "gemini-3.8-flash-xhigh", ""},
		{"agy", "gemini-4-neon-max", ""},
		{"agy", "gemini-3.1-pro-medium", ""},
		{"agy", "gemini-3.1-pro-xhigh", ""},
		{"agy", "gemini-3.1-pro-low", "gemini-3.1-pro-low"},
		{"agy", "gemini-3.1-pro-high", "gemini-3.1-pro-high"},
		{"agy", "gemini-3.8-flash-low", "gemini-3.8-flash-low"},
		{"agy", "gemini-3.8-flash-medium", "gemini-3.8-flash-medium"},
		{"agy", "gemini-4-neon-low", "gemini-4-neon-low"},
		{"agy", "gemini-4-neon-xhigh", "gemini-4-neon-xhigh"},
		{"agy", "gemini-4-carbon-low", "gemini-4-carbon-low"},
		{"claude", "gemini-3-flash-preview", ""},
		{"claude", "claude-sonnet-4-6", "claude-sonnet-4-6"},
	}
	for _, tc := range cases {
		if got := sanitizeModelForAgent(tc.agent, tc.in); got != tc.want {
			t.Errorf("sanitizeModelForAgent(%q, %q) = %q, want %q", tc.agent, tc.in, got, tc.want)
		}
	}

	mock, axClient, agentClient := startMockServer(t)
	dir := makeStarterDir(t)

	b, err := New(Config{
		AXClient:           axClient,
		AgentClient:        agentClient,
		Gateway:            "gemini-gw",
		Agent:              "agy",
		Model:              "gemini-3-flash-preview",
		ModelWorker:        "gemini-3-flash-preview",
		Env:                map[string]string{"AGY_MODEL": "gemini-3-flash-preview", "KEEP_ME": "1"},
		Image:              "example.com/uniharness@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		UseFork:            true,
		ReconnectBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if _, err := b.RunWorker(ctx, WorkerTask{WorkerID: "b3", Role: "builder", Agent: "agy", Prompt: "p3", WorkDir: dir}); err != nil {
		t.Fatalf("b3 agy default: %v", err)
	}
	if _, err := b.RunWorker(ctx, WorkerTask{WorkerID: "b4", Role: "builder", Agent: "agy", Model: "gemini-3.8-flash-medium", Prompt: "p4", WorkDir: dir}); err != nil {
		t.Fatalf("b4 agy explicit: %v", err)
	}

	var defaultAgyReq, explicitAgyReq *v1alpha1.CreateSessionRequest
	for _, req := range mock.createReqs {
		if req.GetAgent() != "agy" {
			continue
		}
		if req.GetModel() == "" {
			defaultAgyReq = req
		} else if req.GetModel() == "gemini-3.8-flash-medium" {
			explicitAgyReq = req
		} else {
			t.Fatalf("unexpected agy CreateSessionRequest model %q", req.GetModel())
		}
	}
	if defaultAgyReq == nil {
		t.Fatalf("expected default agy CreateSessionRequest with empty Model, got %+v", mock.createReqs)
	}
	var sawKeep bool
	for _, e := range defaultAgyReq.GetEnv() {
		if e.GetName() == "AGY_MODEL" {
			t.Fatalf("default agy request leaked AGY_MODEL=%q", e.GetValue())
		}
		if e.GetName() == "KEEP_ME" && e.GetValue() == "1" {
			sawKeep = true
		}
	}
	if !sawKeep {
		t.Fatalf("default agy request dropped unrelated env var KEEP_ME: %+v", defaultAgyReq.GetEnv())
	}
	if explicitAgyReq == nil {
		t.Fatalf("expected explicit agy CreateSessionRequest with gemini-3.8-flash-medium")
	}
	var sawExplicitEnv bool
	for _, e := range explicitAgyReq.GetEnv() {
		if e.GetName() == "AGY_MODEL" && e.GetValue() == "gemini-3.8-flash-medium" {
			sawExplicitEnv = true
		}
	}
	if !sawExplicitEnv {
		t.Fatalf("explicit agy request missing AGY_MODEL=gemini-3.8-flash-medium, got %+v", explicitAgyReq.GetEnv())
	}
}
