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

	"github.com/google/ax/internal/swarm/orchestrator"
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
	eventsBySession   map[string][]*v1alpha1.Event
	streamDrops       map[string][]error // injected once per StreamEvents call when non-empty
	diffBySession     map[string]string
	fastAgentStdout   string
	fastAgentStderr   string
	fastAgentExitCode int32
	execHook          func(ctx context.Context, req *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error)
	idleErr           string
	streamSinceSeqs   []int64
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

func (m *mockAXServer) SendEvents(_ context.Context, req *v1alpha1.SendEventsRequest) (*v1alpha1.Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sess, ok := m.sessions[req.GetSessionId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "session %s not found", req.GetSessionId())
	}
	m.sendReqs = append(m.sendReqs, proto.CloneOf(req))
	baseSeq := int64(len(m.eventsBySession[sess.Id]))
	// Append default scripted events if caller didn't pre-populate beyond baseSeq.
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
	fastStdout := m.fastAgentStdout
	fastStderr := m.fastAgentStderr
	fastExit := m.fastAgentExitCode
	diff := m.diffBySession[req.GetSessionId()]
	m.mu.Unlock()

	if hook != nil {
		if resp, err := hook(ctx, req); resp != nil || err != nil {
			return resp, err
		}
	}
	joined := strings.Join(req.GetCommand(), " ")
	if strings.Contains(joined, "ax-swarm-agent") && (fastStdout != "" || fastExit != 0) {
		return &v1alpha1.ExecSessionResponse{ExitCode: fastExit, Stdout: []byte(fastStdout), Stderr: []byte(fastStderr)}, nil
	}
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
		Model:              "gemini-2.5-pro",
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
	res1, err := b.RunWorker(ctx, orchestrator.WorkerTask{WorkerID: "w1", Prompt: "fix a", WorkDir: dir})
	if err != nil {
		t.Fatalf("RunWorker w1: %v", err)
	}
	res2, err := b.RunWorker(ctx, orchestrator.WorkerTask{WorkerID: "w2", Prompt: "fix b", WorkDir: dir})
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
	if _, err := b2.RunWorker(ctx, orchestrator.WorkerTask{WorkerID: "w3", Prompt: "fix c", WorkDir: dir}); err != nil {
		t.Fatalf("RunWorker w3: %v", err)
	}
	if mock.createWSCount != 1 {
		t.Fatalf("expected server-side workspace cache hit, createWSCount = %d", mock.createWSCount)
	}
	// Non-fork mode created 1 additional CreateSession (total 2), 0 additional forks (total 2).
	if len(mock.createReqs) != 2 || len(mock.forkReqs) != 2 {
		t.Fatalf("createReqs=%d forkReqs=%d, want 2 and 2", len(mock.createReqs), len(mock.forkReqs))
	}

	if err := b.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// 2 worker sessions + 1 base session deleted.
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

	// Pre-create workspace and inject a stream drop on first StreamEvents call for the next session.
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

	res, err := b.RunWorker(ctx, orchestrator.WorkerTask{WorkerID: "w1", Prompt: "attempt 0", WorkDir: dir, Attempt: 0})
	if err != nil {
		t.Fatalf("attempt 0: %v", err)
	}
	if res.Summary != "part1-part2" || res.Tokens != 1234 {
		t.Fatalf("unexpected attempt 0 result: %+v", res)
	}
	// Should have called StreamEvents with advancing since_seq (0 -> 2 -> 4 or similar).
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

	resRetry, err := b.RunWorker(ctx, orchestrator.WorkerTask{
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
	// Session must be reused across retries.
	if len(mock.createReqs) != 1 {
		t.Fatalf("expected session reuse, createReqs = %d", len(mock.createReqs))
	}
	// Expect 3 ExecSession calls: diff(a0), sync(a1), diff(a1).
	if len(mock.execCalls) != 3 {
		t.Fatalf("execCalls = %d, want 3", len(mock.execCalls))
	}
	if mock.execCalls[1].stdin != basePatch || !strings.Contains(strings.Join(mock.execCalls[1].command, " "), "git apply") {
		t.Fatalf("expected sync patch exec call, got %+v", mock.execCalls[1])
	}
}

func TestAXBackendFastAgent(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	mock.fastAgentStdout = "{\"summary\":\"fast ok\",\"tokens\":420}\n"

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	temp := 0.3
	b, err := New(Config{
		AXClient:         axClient,
		AgentClient:      agentClient,
		Agent:            "fast",
		Model:            "gemini-2.5-pro",
		ModelCoordinator: "gemini-2.5-pro",
		ModelWorker:      "gemini-2.5-flash",
		Temperature:      &temp,
		FastPreflight:    "go test ./...",
		Image:            "example.com/img@sha256:abc",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	res, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID: "w1",
		Role:     "worker",
		Prompt:   "implement foo",
		WorkDir:  dir,
	})
	if err != nil {
		t.Fatalf("RunWorker fast failed: %v", err)
	}
	if res.Summary != "fast ok" || res.Tokens != 420 || !strings.Contains(res.Patch, "+edited") {
		t.Fatalf("unexpected fast result: %+v", res)
	}
	if len(mock.sendReqs) != 0 {
		t.Fatalf("expected 0 SendEvents in fast mode, got %d", len(mock.sendReqs))
	}
	if len(mock.createReqs) != 1 || mock.createReqs[0].GetAgent() != "fast" {
		t.Fatalf("expected session agent fast for fast mode, got %+v", mock.createReqs)
	}
	if len(mock.execCalls) != 2 {
		t.Fatalf("expected 2 exec calls (fast agent + git diff), got %d", len(mock.execCalls))
	}
	cmdStr := strings.Join(mock.execCalls[0].command, " ")
	for _, want := range []string{"ax-swarm-agent", "--model gemini-2.5-flash", "--temp 0.3", "--max-turns 25", "--preflight go test ./...", "--prompt-file -"} {
		if !strings.Contains(cmdStr, want) {
			t.Errorf("fast exec command missing %q: %s", want, cmdStr)
		}
	}
	if strings.Contains(cmdStr, "--allow-text-only") {
		t.Errorf("worker should not receive --allow-text-only: %s", cmdStr)
	}
	if mock.execCalls[0].stdin != "implement foo" {
		t.Errorf("fast exec stdin = %q, want %q", mock.execCalls[0].stdin, "implement foo")
	}

	// Coordinator should use ModelCoordinator, --allow-text-only, --max-turns 3, and omit --preflight.
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID: "coordinator",
		Role:     "coordinator",
		Prompt:   "plan",
		WorkDir:  dir,
	}); err != nil {
		t.Fatalf("coordinator RunWorker fast failed: %v", err)
	}
	coordCmd := strings.Join(mock.execCalls[2].command, " ")
	if !strings.Contains(coordCmd, "--model gemini-2.5-pro") {
		t.Errorf("coordinator missing model override: %s", coordCmd)
	}
	if !strings.Contains(coordCmd, "--max-turns 3") {
		t.Errorf("coordinator missing --max-turns 3: %s", coordCmd)
	}
	if !strings.Contains(coordCmd, "--allow-text-only") {
		t.Errorf("coordinator missing --allow-text-only: %s", coordCmd)
	}
	if strings.Contains(coordCmd, "--preflight") {
		t.Errorf("coordinator should not receive --preflight: %s", coordCmd)
	}

	// Integrator defaults to --max-turns 30 without --allow-text-only.
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID: "integrator-r1",
		Role:     "integrator",
		Prompt:   "repair",
		WorkDir:  dir,
	}); err != nil {
		t.Fatalf("integrator RunWorker fast failed: %v", err)
	}
	integCmd := strings.Join(mock.execCalls[4].command, " ")
	if !strings.Contains(integCmd, "--max-turns 30") || strings.Contains(integCmd, "--allow-text-only") {
		t.Errorf("unexpected integrator flags: %s", integCmd)
	}

	// test-writer omits --preflight and --allow-text-only, and respects explicit task.MaxTurns.
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID: "w-test",
		Role:     "test-writer",
		Prompt:   "write tests",
		WorkDir:  dir,
		MaxTurns: 18,
	}); err != nil {
		t.Fatalf("test-writer RunWorker fast failed: %v", err)
	}
	twCmd := strings.Join(mock.execCalls[6].command, " ")
	if !strings.Contains(twCmd, "--max-turns 18") || strings.Contains(twCmd, "--preflight") || strings.Contains(twCmd, "--allow-text-only") {
		t.Errorf("unexpected test-writer flags: %s", twCmd)
	}
}

func TestAXBackendFastAgentStderrAndH7Flags(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	mock.fastAgentStdout = "{\"summary\":\"ok\",\"tokens\":10}\n"
	mock.fastAgentStderr = "[fastagent] turn=1 dur=500ms tools=write_files tokens=10\n"

	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n"), 0o644)
	tb := 1024
	var logBuf bytes.Buffer
	b, err := New(Config{
		AXClient:       axClient,
		AgentClient:    agentClient,
		Agent:          "fast",
		ThinkingBudget: &tb,
		ThinkingLevel:  "LOW",
		RequestTimeout: 120 * time.Second,
		Image:          "example.com/img@sha256:abc",
		Log:            &logBuf,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.RunWorker(context.Background(), orchestrator.WorkerTask{
		WorkerID: "spec-1",
		Role:     "speculative",
		Prompt:   "go",
		WorkDir:  dir,
	}); err != nil {
		t.Fatal(err)
	}
	cmdStr := strings.Join(mock.execCalls[0].command, " ")
	if !strings.Contains(cmdStr, "--thinking-level LOW") || strings.Contains(cmdStr, "--thinking-budget") {
		t.Errorf("expected --thinking-level LOW without --thinking-budget: %s", cmdStr)
	}
	if !strings.Contains(cmdStr, "--req-timeout 2m0s") {
		t.Errorf("expected --req-timeout 2m0s: %s", cmdStr)
	}
	if !strings.Contains(logBuf.String(), "[spec-1] [fastagent] turn=1") {
		t.Errorf("expected prefixed stderr, got %q", logBuf.String())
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
		mock.fastAgentStdout = `{"summary":"ok","tokens":10}` + "\n"
		tb := 1024
		b, err := New(Config{
			AXClient:       axClient,
			AgentClient:    agentClient,
			Agent:          "fast",
			Image:          "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000000",
			ThinkingBudget: &tb,
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{WorkerID: "coordinator", WorkDir: dirOrig}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
			WorkerID:  "w1",
			WorkDir:   dirWave,
			BasePatch: "diff --git a/shared.go b/shared.go\n",
		}); err != nil {
			t.Fatal(err)
		}
		if mock.createWSCount != 1 {
			t.Fatalf("expected 1 workspace (reused across waves), got %d", mock.createWSCount)
		}
		var sawSync, sawTimeout, sawBudget bool
		for _, ec := range mock.execCalls {
			joined := strings.Join(ec.command, " ")
			if strings.Contains(joined, "git apply") {
				sawSync = true
			}
			if strings.Contains(joined, "--timeout 1m4") {
				sawTimeout = true
			}
			if strings.Contains(joined, "--thinking-budget 1024") {
				sawBudget = true
			}
		}
		if !sawSync || !sawTimeout || !sawBudget {
			t.Fatalf("sawSync=%v sawTimeout=%v sawBudget=%v", sawSync, sawTimeout, sawBudget)
		}
	})

	t.Run("skips syncBasePatch on attempt 0 when workspace was created from BaseSHA", func(t *testing.T) {
		mock, axClient, agentClient := startMockServer(t)
		mock.fastAgentStdout = `{"summary":"ok","tokens":10}` + "\n"
		b, err := New(Config{
			AXClient:    axClient,
			AgentClient: agentClient,
			Agent:       "fast",
			Image:       "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000000",
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.RunWorker(context.Background(), orchestrator.WorkerTask{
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

func TestAXBackendFastAgentLiveBoardEnvOptIn(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	mock.fastAgentStdout = "{\"summary\":\"ok\",\"tokens\":20}\n"

	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n"), 0o644)
	b, err := New(Config{
		AXClient:    axClient,
		AgentClient: agentClient,
		Agent:       "fast",
		Image:       "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Without LiveBoardURL, ExecSession must NOT pass AX_SWARM_BOARD_* env vars.
	if _, err := b.RunWorker(context.Background(), orchestrator.WorkerTask{
		WorkerID: "w-off",
		Role:     "worker",
		Prompt:   "work",
		WorkDir:  dir,
		BoardURL: "http://127.0.0.1:9999",
		Token:    "local-tok",
	}); err != nil {
		t.Fatalf("RunWorker off: %v", err)
	}
	if len(mock.execCalls[0].env) != 0 {
		t.Fatalf("expected empty ExecSession env when LiveBoardURL is unset, got %v", mock.execCalls[0].env)
	}

	// With LiveBoardURL, ExecSession passes AX_SWARM_BOARD_URL, AX_SWARM_BOARD_TOKEN, AX_SWARM_WORKER_ID.
	const liveURL = "http://ax-swarm-board.ax-system.svc.cluster.local:8090/swarms/swarm-abc"
	if _, err := b.RunWorker(context.Background(), orchestrator.WorkerTask{
		WorkerID:     "w-on",
		Role:         "worker",
		Prompt:       "work",
		WorkDir:      dir,
		LiveBoardURL: liveURL,
		Token:        "live-tok",
	}); err != nil {
		t.Fatalf("RunWorker on: %v", err)
	}
	gotEnv := mock.execCalls[2].env
	if gotEnv["AX_SWARM_BOARD_URL"] != liveURL || gotEnv["AX_SWARM_BOARD_TOKEN"] != "live-tok" || gotEnv["AX_SWARM_WORKER_ID"] != "w-on" {
		t.Fatalf("unexpected live board ExecSession env: %v", gotEnv)
	}
}

func TestAXBackendH11ChunkTimeoutAndWorkerThinkingLevel(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	mock.fastAgentStdout = "{\"summary\":\"ok\",\"tokens\":20}\n"

	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n"), 0o644)
	b, err := New(Config{
		AXClient:            axClient,
		AgentClient:         agentClient,
		Agent:               "fast",
		ThinkingLevel:       "MEDIUM",
		ThinkingLevelWorker: "LOW",
		RequestTimeout:      240 * time.Second,
		FirstByteTimeout:    90 * time.Second,
		ChunkTimeout:        45 * time.Second,
		Image:               "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	for _, tc := range []struct {
		workerID string
		role     string
		wantTL   string
	}{
		{"coordinator", "coordinator", "MEDIUM"},
		{"w1", "worker", "LOW"},
		{"w-test", "test-writer", "LOW"},
		{"integrator-r1", "integrator", "MEDIUM"},
	} {
		if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
			WorkerID: tc.workerID,
			Role:     tc.role,
			Prompt:   "go",
			WorkDir:  dir,
		}); err != nil {
			t.Fatalf("RunWorker %s: %v", tc.workerID, err)
		}
	}

	// Each RunWorker executes fast-agent then git-diff (indices 0, 2, 4, 6).
	for i, want := range []string{"MEDIUM", "LOW", "LOW", "MEDIUM"} {
		cmdStr := strings.Join(mock.execCalls[i*2].command, " ")
		if !strings.Contains(cmdStr, "--thinking-level "+want) {
			t.Errorf("call %d missing --thinking-level %s: %s", i, want, cmdStr)
		}
		if !strings.Contains(cmdStr, "--chunk-timeout 45s") {
			t.Errorf("call %d missing --chunk-timeout 45s: %s", i, cmdStr)
		}
		if !strings.Contains(cmdStr, "--first-byte-timeout 1m30s") {
			t.Errorf("call %d missing --first-byte-timeout 1m30s: %s", i, cmdStr)
		}
		if !strings.Contains(cmdStr, "--req-timeout 4m0s") {
			t.Errorf("call %d missing --req-timeout 4m0s: %s", i, cmdStr)
		}
	}
}

func TestAXBackendPerRoleAgentRouting(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	mock.fastAgentStdout = "{\"summary\":\"fast ok\",\"tokens\":50}\n"

	dir := makeStarterDir(t)
	b, err := New(Config{
		AXClient:            axClient,
		AgentClient:         agentClient,
		Gateway:             "gemini-gw",
		Agent:               "fast",
		Model:               "gemini-2.5-flash",
		ModelCoordinator:    "gemini-3.1-pro-low",
		ModelWorker:         "gemini-2.5-flash",
		ThinkingLevel:       "MEDIUM",
		ThinkingLevelWorker: "LOW",
		FastPreflight:       "go test ./...",
		Image:               "example.com/uniharness@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		UseFork:             true,
		ReconnectBaseDelay:  time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx := context.Background()

	// 1. Coordinator explicitly routed to agy -> runs via runSessionWorker (SendEvents + StreamEvents).
	resCoord, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID:      "coordinator",
		Role:          "coordinator",
		Agent:         "agy",
		AllowTextOnly: true,
		Prompt:        "plan",
		WorkDir:       dir,
	})
	if err != nil {
		t.Fatalf("coordinator agy: %v", err)
	}
	if resCoord.Summary != "part1-part2" || resCoord.Tokens != 1234 {
		t.Fatalf("unexpected agy coordinator result: %+v", resCoord)
	}

	// 2. Worker routed to fast (explicit or default) -> runs via runFastWorker (ExecSession).
	resW1, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID: "w1",
		Role:     "worker",
		Agent:    "fast",
		Prompt:   "code",
		WorkDir:  dir,
	})
	if err != nil {
		t.Fatalf("w1 fast: %v", err)
	}
	if resW1.Summary != "fast ok" || resW1.Tokens != 50 {
		t.Fatalf("unexpected fast worker result: %+v", resW1)
	}

	// 3. Spec auditor routed to agy -> reuses agy base session and runs via runSessionWorker.
	resRevAgy, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID:      "w-review",
		Role:          "auditor",
		Agent:         "agy",
		AllowTextOnly: true,
		MaxTurns:      4,
		Prompt:        "audit",
		WorkDir:       dir,
	})
	if err != nil {
		t.Fatalf("w-review agy: %v", err)
	}
	if resRevAgy.Summary != "part1-part2" {
		t.Fatalf("unexpected agy w-review result: %+v", resRevAgy)
	}

	// 4. Spec auditor routed to fast -> runs via runFastWorker with --allow-text-only, --max-turns 4, ModelCoordinator, no --preflight.
	resRevFast, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID:      "w-review-fast",
		Role:          "auditor",
		Agent:         "fast",
		AllowTextOnly: true,
		MaxTurns:      4,
		Prompt:        "audit fast",
		WorkDir:       dir,
	})
	if err != nil {
		t.Fatalf("w-review-fast: %v", err)
	}
	if resRevFast.Summary != "fast ok" {
		t.Fatalf("unexpected fast w-review result: %+v", resRevFast)
	}

	// 5. Integrator routed to claude -> creates claude base session and runs via runSessionWorker.
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID: "integrator-r1",
		Role:     "integrator",
		Agent:    "claude",
		Prompt:   "integrate",
		WorkDir:  dir,
	}); err != nil {
		t.Fatalf("integrator claude: %v", err)
	}

	// Expect 3 distinct base sessions (agy, fast, claude) and 5 forks (one per worker).
	if len(mock.createReqs) != 3 {
		t.Fatalf("createReqs = %d, want 3 base sessions (agy, fast, claude)", len(mock.createReqs))
	}
	baseAgents := map[string]*v1alpha1.CreateSessionRequest{}
	for _, req := range mock.createReqs {
		baseAgents[req.GetAgent()] = req
	}
	for _, a := range []string{"agy", "fast", "claude"} {
		if _, ok := baseAgents[a]; !ok {
			t.Fatalf("missing base session for agent %q; got %v", a, baseAgents)
		}
	}
	// Verify agy base session received ModelCoordinator and AGY_MODEL env.
	agyBase := baseAgents["agy"]
	if agyBase.GetModel() != "gemini-3.1-pro-low" {
		t.Fatalf("agy base model = %q, want gemini-3.1-pro-low", agyBase.GetModel())
	}
	sawAgyEnv := false
	for _, e := range agyBase.GetEnv() {
		if e.GetName() == "AGY_MODEL" && e.GetValue() == "gemini-3.1-pro-low" {
			sawAgyEnv = true
		}
	}
	if !sawAgyEnv {
		t.Fatalf("agy base session missing AGY_MODEL=gemini-3.1-pro-low, got env=%v", agyBase.GetEnv())
	}
	if len(mock.forkReqs) != 5 {
		t.Fatalf("forkReqs = %d, want 5", len(mock.forkReqs))
	}
	// SendEvents should have been called exactly 3 times (coordinator agy, w-review agy, integrator claude), never for fast.
	if len(mock.sendReqs) != 3 {
		t.Fatalf("sendReqs = %d, want 3 (only non-fast roles)", len(mock.sendReqs))
	}
	// Verify fast auditor ExecSession received --allow-text-only, --max-turns 4, --model gemini-3.1-pro-low, --thinking-level MEDIUM, and no --preflight.
	var fastAuditorCmd string
	for _, ec := range mock.execCalls {
		if ec.stdin == "audit fast" {
			fastAuditorCmd = strings.Join(ec.command, " ")
		}
	}
	for _, want := range []string{"--allow-text-only", "--max-turns 4", "--model gemini-3.1-pro-low", "--thinking-level MEDIUM"} {
		if !strings.Contains(fastAuditorCmd, want) {
			t.Errorf("fast auditor cmd missing %q: %s", want, fastAuditorCmd)
		}
	}
	if strings.Contains(fastAuditorCmd, "--preflight") {
		t.Errorf("fast auditor should not receive --preflight: %s", fastAuditorCmd)
	}

	if err := b.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// 5 worker sessions + 3 base sessions deleted.
	if len(mock.deletedSessions) != 8 {
		t.Fatalf("deletedSessions = %d, want 8", len(mock.deletedSessions))
	}
}

func TestAXBackendHeterogeneousModelsAndRoleModels(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	mock.fastAgentStdout = "{\"summary\":\"fast ok\",\"tokens\":30}\n"

	dir := makeStarterDir(t)
	b, err := New(Config{
		AXClient:           axClient,
		AgentClient:        agentClient,
		Gateway:            "gemini-gw",
		Agent:              "fast",
		Model:              "gemini-2.5-flash",
		ModelCoordinator:   "gemini-2.5-pro",
		ModelWorker:        "gemini-2.5-flash",
		ModelIntegrator:    "gemini-4-carbon",
		ModelAuditor:       "gemini-4-neon",
		Image:              "example.com/uniharness@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		UseFork:            true,
		Env:                map[string]string{"AGY_MODEL": "gemini-2.5-flash"},
		ReconnectBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Two fast builders with different models share ONE fast base session.
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{WorkerID: "b1", Role: "builder", Agent: "fast", Model: "gemini-3-flash-preview", Prompt: "p1", WorkDir: dir}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{WorkerID: "b2", Role: "builder", Agent: "fast", Model: "gemini-4-neon", Prompt: "p2", WorkDir: dir}); err != nil {
		t.Fatal(err)
	}
	// Two agy builders with different valid agy ACP models get DISTINCT agy base sessions + AGY_MODEL env vars.
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{WorkerID: "b3", Role: "builder", Agent: "agy", Model: "gemini-3.1-pro-low", Prompt: "p3", WorkDir: dir}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{WorkerID: "b4", Role: "builder", Agent: "agy", Model: "gemini-4-neon-low", Prompt: "p4", WorkDir: dir}); err != nil {
		t.Fatal(err)
	}
	// Integrator and auditor resolve ModelIntegrator and ModelAuditor when task.Model is empty.
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{WorkerID: "synth-r2", Role: "integrator", Agent: "fast", Prompt: "synth", WorkDir: dir}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{WorkerID: "w-review", Role: "auditor", Agent: "fast", Prompt: "audit", WorkDir: dir}); err != nil {
		t.Fatal(err)
	}

	// Expect 3 base sessions total: 1 shared fast + 2 distinct agy models.
	if len(mock.createReqs) != 3 {
		t.Fatalf("createReqs = %d, want 3 (1 fast + 2 agy models)", len(mock.createReqs))
	}
	agyModels := map[string]string{}
	for _, req := range mock.createReqs {
		if req.GetAgent() == "agy" {
			var agyEnv string
			for _, e := range req.GetEnv() {
				if e.GetName() == "AGY_MODEL" {
					agyEnv = e.GetValue()
				}
			}
			agyModels[req.GetModel()] = agyEnv
		}
	}
	if agyModels["gemini-3.1-pro-low"] != "gemini-3.1-pro-low" || agyModels["gemini-4-neon-low"] != "gemini-4-neon-low" {
		t.Fatalf("unexpected agy base session models/AGY_MODEL: %v", agyModels)
	}

	var sawSynthCarbon, sawAuditNeon bool
	for _, ec := range mock.execCalls {
		cmd := strings.Join(ec.command, " ")
		if ec.stdin == "synth" && strings.Contains(cmd, "--model gemini-4-carbon") {
			sawSynthCarbon = true
		}
		if ec.stdin == "audit" && strings.Contains(cmd, "--model gemini-4-neon") {
			sawAuditNeon = true
		}
	}
	if !sawSynthCarbon || !sawAuditNeon {
		t.Fatalf("expected ModelIntegrator=gemini-4-carbon (%v) and ModelAuditor=gemini-4-neon (%v)", sawSynthCarbon, sawAuditNeon)
	}
}

func TestAXBackendPartialDiffSalvageAndBuilderMaxTurns(t *testing.T) {
	t.Run("salvages diff on fast worker max turns error and defaults builder to 32 turns", func(t *testing.T) {
		mock, axClient, agentClient := startMockServer(t)
		mock.fastAgentExitCode = 1
		mock.fastAgentStdout = `{"summary":"partial","tokens":500,"prompt_tokens":400,"output_tokens":100,"error":"max turns reached (32)"}` + "\n"
		var logBuf bytes.Buffer
		dir := makeStarterDir(t)

		b, err := New(Config{
			AXClient:    axClient,
			AgentClient: agentClient,
			Agent:       "fast",
			Image:       "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
			Log:         &logBuf,
		})
		if err != nil {
			t.Fatal(err)
		}

		res, werr := b.RunWorker(context.Background(), orchestrator.WorkerTask{
			WorkerID: "b1",
			Role:     "builder",
			Prompt:   "implement all",
			WorkDir:  dir,
		})
		if werr == nil || !strings.Contains(werr.Error(), "salvaged=true") || !strings.Contains(werr.Error(), "max turns reached (32)") {
			t.Fatalf("expected salvaged max-turns error, got werr=%v", werr)
		}
		if !res.Partial || !strings.Contains(res.Patch, "+edited") {
			t.Fatalf("expected Partial=true with salvaged patch, got %+v", res)
		}
		if res.Tokens != 500 || res.Error != "max turns reached (32)" {
			t.Fatalf("unexpected token/error fields: %+v", res)
		}
		if !strings.Contains(logBuf.String(), "salvaged=true") {
			t.Fatalf("expected salvaged=true log entry, got %q", logBuf.String())
		}
		if len(mock.execCalls) < 2 || !strings.Contains(strings.Join(mock.execCalls[0].command, " "), "--max-turns 32") {
			t.Fatalf("expected builder default --max-turns 32, got execCalls=%+v", mock.execCalls)
		}
	})

	t.Run("salvages diff on cancelled straggler context via WithoutCancel", func(t *testing.T) {
		mock, axClient, agentClient := startMockServer(t)
		var (
			mu            sync.Mutex
			diffCtxAlive  bool
			agentReturned bool
		)
		mock.execHook = func(ctx context.Context, req *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error) {
			joined := strings.Join(req.GetCommand(), " ")
			if strings.Contains(joined, "ax-swarm-agent") {
				<-ctx.Done()
				mu.Lock()
				agentReturned = true
				mu.Unlock()
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			if strings.Contains(joined, "git diff") {
				mu.Lock()
				diffCtxAlive = ctx.Err() == nil
				mu.Unlock()
				return &v1alpha1.ExecSessionResponse{ExitCode: 0, Stdout: []byte("diff --git a/main.go b/main.go\n+salvaged-from-cancel\n")}, nil
			}
			return nil, nil
		}

		dir := makeStarterDir(t)
		b, err := New(Config{
			AXClient:    axClient,
			AgentClient: agentClient,
			Agent:       "fast",
			Image:       "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		})
		if err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()

		res, werr := b.RunWorker(ctx, orchestrator.WorkerTask{
			WorkerID: "b3",
			Role:     "builder",
			Prompt:   "slow work",
			WorkDir:  dir,
		})
		if werr == nil || !strings.Contains(werr.Error(), "salvaged=true") {
			t.Fatalf("expected salvaged error on cancelled context, got %v", werr)
		}
		if !res.Partial || !strings.Contains(res.Patch, "+salvaged-from-cancel") {
			t.Fatalf("expected salvaged patch on cancel, got %+v", res)
		}
		mu.Lock()
		gotAlive, gotReturned := diffCtxAlive, agentReturned
		mu.Unlock()
		if !gotReturned || !gotAlive {
			t.Fatalf("expected live WithoutCancel context on salvage captureDiff (returned=%v alive=%v)", gotReturned, gotAlive)
		}
	})

	t.Run("salvages diff on session worker error and skips salvage on text-only auditor", func(t *testing.T) {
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

		res, werr := b.RunWorker(context.Background(), orchestrator.WorkerTask{
			WorkerID: "b1",
			Role:     "builder",
			Prompt:   "fix",
			WorkDir:  dir,
		})
		if werr == nil || !res.Partial || !strings.Contains(res.Patch, "+edited") {
			t.Fatalf("expected session worker partial salvage, got res=%+v err=%v", res, werr)
		}

		beforeCalls := len(mock.execCalls)
		audRes, audErr := b.RunWorker(context.Background(), orchestrator.WorkerTask{
			WorkerID:      "w-review",
			Role:          "auditor",
			AllowTextOnly: true,
			Prompt:        "audit",
			WorkDir:       dir,
		})
		if audErr == nil || audRes.Partial || audRes.Patch != "" {
			t.Fatalf("expected auditor to skip partial diff salvage, got res=%+v err=%v", audRes, audErr)
		}
		if len(mock.execCalls) != beforeCalls {
			t.Fatalf("expected zero ExecSession calls on failed auditor, got +%d", len(mock.execCalls)-beforeCalls)
		}
	})
}

func TestAXBackendBuilderExcludesLiveOraclesAndIntegratorDisablesOracle(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	dir := makeStarterDir(t)

	b, err := New(Config{
		AXClient:    axClient,
		AgentClient: agentClient,
		Agent:       "fast",
		Image:       "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	liveURL := "http://ax-swarm-board.ax-system.svc.cluster.local:8090/swarms/s-h21"

	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID:     "b1",
		Role:         "builder",
		Prompt:       "build",
		WorkDir:      dir,
		LiveBoardURL: liveURL,
		Token:        "tok",
	}); err != nil {
		t.Fatalf("builder RunWorker: %v", err)
	}
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID: "w-test-spec",
		Role:     "test-writer",
		Prompt:   "write tests",
		WorkDir:  dir,
	}); err != nil {
		t.Fatalf("test-writer RunWorker: %v", err)
	}
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID:     "synth-r2",
		Role:         "integrator",
		Prompt:       "synthesize",
		WorkDir:      dir,
		LiveBoardURL: liveURL,
		Token:        "tok",
	}); err != nil {
		t.Fatalf("integrator RunWorker: %v", err)
	}

	// Exec calls come in pairs: (fast-agent, git-diff) per worker.
	if len(mock.execCalls) != 6 {
		t.Fatalf("expected 6 ExecSession calls, got %d", len(mock.execCalls))
	}
	builderAgentEnv := mock.execCalls[0].env
	if builderAgentEnv["AX_SWARM_DISABLE_LIVE_ORACLE"] != "" {
		t.Fatalf("builder must not disable live oracle, got env=%v", builderAgentEnv)
	}
	builderDiffCmd := strings.Join(mock.execCalls[1].command, " ")
	if !strings.Contains(builderDiffCmd, "':!swarm_contract_*_test.go'") || !strings.Contains(builderDiffCmd, "':!swarm_contract_test.go'") {
		t.Fatalf("builder diff script must exclude injected oracle files, got: %s", builderDiffCmd)
	}
	twDiffCmd := strings.Join(mock.execCalls[3].command, " ")
	if strings.Contains(twDiffCmd, "swarm_contract_") {
		t.Fatalf("test-writer diff script must NOT exclude swarm_contract_*_test.go, got: %s", twDiffCmd)
	}
	integAgentEnv := mock.execCalls[4].env
	if integAgentEnv["AX_SWARM_DISABLE_LIVE_ORACLE"] != "1" {
		t.Fatalf("integrator must set AX_SWARM_DISABLE_LIVE_ORACLE=1, got env=%v", integAgentEnv)
	}

	// Execute real gitBuilderDiffScript against a temp git repo containing a 0444
	// injected oracle file and verify it excludes oracle files while keeping impl edits.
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
		mock.fastAgentStdout = `{"summary":"recovered ok","tokens":420,"prompt_tokens":300,"output_tokens":120}` + "\n"
		var logBuf bytes.Buffer
		dir := makeStarterDir(t)

		b, err := New(Config{
			AXClient:           axClient,
			AgentClient:        agentClient,
			Agent:              "fast",
			Image:              "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
			UseFork:            true,
			Log:                &logBuf,
			ReconnectBaseDelay: time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}

		ctx := context.Background()
		// Seed origWSName via a normal builder call with empty BasePatch so synth-r2
		// must sync its BasePatch onto the workspace session.
		if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
			WorkerID: "b1",
			Role:     "builder",
			Prompt:   "seed",
			WorkDir:  dir,
		}); err != nil {
			t.Fatalf("seed b1: %v", err)
		}

		var (
			hookMu           sync.Mutex
			synthAgentCalls  int
			crashedSessionID string
			retrySessionID   string
			retryEnv         map[string]string
			syncSessions     []string
			syncPatches      []string
		)
		mock.mu.Lock()
		mock.execHook = func(_ context.Context, req *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error) {
			joined := strings.Join(req.GetCommand(), " ")
			if strings.Contains(joined, "git apply --whitespace=nowarn") {
				hookMu.Lock()
				syncSessions = append(syncSessions, req.GetSessionId())
				syncPatches = append(syncPatches, string(req.GetStdin()))
				hookMu.Unlock()
				return &v1alpha1.ExecSessionResponse{ExitCode: 0}, nil
			}
			if strings.Contains(joined, "ax-swarm-agent") && string(req.GetStdin()) == "repair failing test" {
				hookMu.Lock()
				synthAgentCalls++
				attempt := synthAgentCalls
				if attempt == 1 {
					crashedSessionID = req.GetSessionId()
					hookMu.Unlock()
					return nil, status.Error(codes.Internal, "stream terminated by RST_STREAM with error code: INTERNAL_ERROR")
				}
				retrySessionID = req.GetSessionId()
				retryEnv = make(map[string]string, len(req.GetEnv()))
				for k, v := range req.GetEnv() {
					retryEnv[k] = v
				}
				hookMu.Unlock()
				return nil, nil // fall through to default fastAgentStdout success
			}
			return nil, nil
		}
		mock.mu.Unlock()

		basePatch := "diff --git a/main.go b/main.go\n+base-winner-change\n"
		res, err := b.RunWorker(ctx, orchestrator.WorkerTask{
			WorkerID:     "synth-r2",
			Role:         "integrator",
			Prompt:       "repair failing test",
			WorkDir:      dir,
			BasePatch:    basePatch,
			LiveBoardURL: "http://ax-swarm-board:8090/swarms/s1",
			Token:        "tok",
		})
		if err != nil {
			t.Fatalf("expected crash retry to succeed, got err: %v", err)
		}
		if res.Summary != "recovered ok" || res.Tokens != 420 || !strings.Contains(res.Patch, "+edited") {
			t.Fatalf("unexpected recovered result: %+v", res)
		}

		hookMu.Lock()
		gotCalls := synthAgentCalls
		gotCrashed := crashedSessionID
		gotRetry := retrySessionID
		gotEnv := retryEnv
		gotSyncSessions := append([]string(nil), syncSessions...)
		gotSyncPatches := append([]string(nil), syncPatches...)
		hookMu.Unlock()

		if gotCalls != 2 {
			t.Fatalf("expected 2 fast-agent attempts (crash + 1 retry), got %d", gotCalls)
		}
		if gotCrashed == "" || gotRetry == "" || gotCrashed == gotRetry {
			t.Fatalf("expected fresh replacement session ID: crashed=%q retry=%q", gotCrashed, gotRetry)
		}
		if gotEnv["GOMAXPROCS"] != "2" || gotEnv["GOMEMLIMIT"] != "3GiB" {
			t.Fatalf("expected GOMAXPROCS=2 and GOMEMLIMIT=3GiB in retry ExecSession.Env, got %v", gotEnv)
		}
		if gotEnv["AX_SWARM_BOARD_URL"] != "http://ax-swarm-board:8090/swarms/s1" {
			t.Fatalf("expected LiveBoardURL env preserved on retry, got %v", gotEnv)
		}
		if len(gotSyncSessions) != 2 || gotSyncSessions[0] != gotCrashed || gotSyncSessions[1] != gotRetry {
			t.Fatalf("expected BasePatch synced on both crashed and retry sessions, got sessions=%v (crashed=%q retry=%q)", gotSyncSessions, gotCrashed, gotRetry)
		}
		if gotSyncPatches[1] != basePatch {
			t.Fatalf("expected exact BasePatch resynced on retry, got %q", gotSyncPatches[1])
		}

		mock.mu.Lock()
		deleted := append([]string(nil), mock.deletedSessions...)
		createReqs := append([]*v1alpha1.CreateSessionRequest(nil), mock.createReqs...)
		forkReqs := append([]*v1alpha1.ForkSessionRequest(nil), mock.forkReqs...)
		mock.mu.Unlock()

		// Crashed session must have been deleted cleanly.
		sawDeleted := false
		for _, id := range deleted {
			if id == gotCrashed {
				sawDeleted = true
				break
			}
		}
		if !sawDeleted {
			t.Fatalf("expected crashed session %q to be deleted, deletedSessions=%v", gotCrashed, deleted)
		}
		// Replacement session must be non-forked (CreateSession, not ForkSession).
		// Expect 2 CreateSessions total: 1 warm base + 1 fresh non-forked replacement for synth-r2.
		// Expect 2 ForkSessions total: b1 + initial synth-r2 (never a 3rd fork).
		if len(createReqs) != 2 || len(forkReqs) != 2 {
			t.Fatalf("expected 2 CreateSession (base + fresh non-forked retry) and 2 ForkSession, got create=%d fork=%d", len(createReqs), len(forkReqs))
		}
		if createReqs[1].GetSessionId() != gotRetry {
			t.Fatalf("expected 2nd CreateSession to be retry session %q, got %q", gotRetry, createReqs[1].GetSessionId())
		}
		if !strings.Contains(logBuf.String(), "[axbackend] sandbox crashed (") || !strings.Contains(logBuf.String(), "; retrying worker synth-r2 with GOMAXPROCS=2") {
			t.Fatalf("expected crash retry log line, got %q", logBuf.String())
		}
	})

	t.Run("caps crash retries at 1 when replacement sandbox also crashes", func(t *testing.T) {
		mock, axClient, agentClient := startMockServer(t)
		dir := makeStarterDir(t)

		b, err := New(Config{
			AXClient:    axClient,
			AgentClient: agentClient,
			Agent:       "fast",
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
		mock.execHook = func(_ context.Context, req *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error) {
			if strings.Contains(strings.Join(req.GetCommand(), " "), "ax-swarm-agent") {
				mu.Lock()
				calls++
				mu.Unlock()
				return nil, status.Error(codes.Unavailable, "TASK_STATE_CRASHED: transport is closing")
			}
			return nil, nil
		}
		mock.mu.Unlock()

		_, werr := b.RunWorker(context.Background(), orchestrator.WorkerTask{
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
		// REST-only Gemini IDs cleared for agy so agy falls back to its default (gemini-3.1-pro-low).
		{"agy", "gemini-3-flash-preview", ""},
		{"agy", "gemini-2.5-pro", ""},
		{"agy", "gemini-2.5-flash", ""},
		{"agy", "gemini-flash-latest", ""},
		{"agy", "gemini-pro-latest", ""},
		{"agy", "gemini-4-neon", ""},
		{"agy", "models/gemini-3-flash-preview", ""},
		// Effort tiers rejected by agy 1.5.32 session/set_model (-32602 Unknown model ID).
		{"agy", "gemini-3.8-flash-minimal", ""},
		{"agy", "gemini-3.8-flash-xhigh", ""},
		{"agy", "gemini-4-neon-max", ""},
		{"agy", "gemini-3.1-pro-medium", ""},
		{"agy", "gemini-3.1-pro-xhigh", ""},
		// Valid agy ACP effort-suffixed IDs preserved verbatim.
		{"agy", "gemini-3.1-pro-low", "gemini-3.1-pro-low"},
		{"agy", "gemini-3.1-pro-high", "gemini-3.1-pro-high"},
		{"agy", "gemini-3.8-flash-low", "gemini-3.8-flash-low"},
		{"agy", "gemini-3.8-flash-medium", "gemini-3.8-flash-medium"},
		{"agy", "gemini-4-neon-low", "gemini-4-neon-low"},
		{"agy", "gemini-4-neon-xhigh", "gemini-4-neon-xhigh"},
		{"agy", "gemini-4-carbon-low", "gemini-4-carbon-low"},
		// fast preserves all REST IDs untouched.
		{"fast", "gemini-3-flash-preview", "gemini-3-flash-preview"},
		{"fast", "gemini-2.5-flash", "gemini-2.5-flash"},
		// Other harnesses (claude/codex) drop inherited Gemini IDs while preserving native IDs.
		{"claude", "gemini-3-flash-preview", ""},
		{"claude", "claude-sonnet-4-6", "claude-sonnet-4-6"},
	}
	for _, tc := range cases {
		if got := sanitizeModelForAgent(tc.agent, tc.in); got != tc.want {
			t.Errorf("sanitizeModelForAgent(%q, %q) = %q, want %q", tc.agent, tc.in, got, tc.want)
		}
	}

	// End-to-end session creation: default fast model gemini-3-flash-preview + REST AGY_MODEL env
	// must NOT leak into agy CreateSessionRequest.Model or AGY_MODEL, while explicit valid agy ACP
	// models are forwarded cleanly.
	mock, axClient, agentClient := startMockServer(t)
	mock.fastAgentStdout = "{\"summary\":\"fast ok\",\"tokens\":20}\n"
	dir := makeStarterDir(t)

	b, err := New(Config{
		AXClient:           axClient,
		AgentClient:        agentClient,
		Gateway:            "gemini-gw",
		Agent:              "fast",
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

	// b1 (fast) keeps gemini-3-flash-preview.
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{WorkerID: "b1", Role: "builder", Agent: "fast", Prompt: "p1", WorkDir: dir}); err != nil {
		t.Fatalf("b1 fast: %v", err)
	}
	// b3 (agy, no explicit task.Model -> inherits gemini-3-flash-preview) clears model & strips REST AGY_MODEL.
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{WorkerID: "b3", Role: "builder", Agent: "agy", Prompt: "p3", WorkDir: dir}); err != nil {
		t.Fatalf("b3 agy default: %v", err)
	}
	// b4 (agy, explicit valid ACP ID) keeps gemini-3.8-flash-medium in both Model and AGY_MODEL.
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{WorkerID: "b4", Role: "builder", Agent: "agy", Model: "gemini-3.8-flash-medium", Prompt: "p4", WorkDir: dir}); err != nil {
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
