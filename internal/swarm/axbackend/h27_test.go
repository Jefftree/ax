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
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/fastagent"
	"github.com/google/ax/internal/swarm/orchestrator"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestAXBackendH27TestWriterSystemPromptAndFallbackModels(t *testing.T) {
	mock, axClient, agentClient := startMockServer(t)
	mock.fastAgentStdout = "{\"summary\":\"ok\",\"tokens\":10}\n"

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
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
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID:       "w-test-spec",
		Role:           "test-writer",
		Prompt:         "write tests",
		WorkDir:        dir,
		Model:          "gemini-4-carbon",
		FallbackModels: []string{"gemini-3-flash-preview", "gemini-4-carbon"},
	}); err != nil {
		t.Fatalf("RunWorker w-test-spec: %v", err)
	}
	if _, err := b.RunWorker(ctx, orchestrator.WorkerTask{
		WorkerID: "w-equiv",
		Role:     "test-writer",
		Prompt:   "write equiv tests",
		WorkDir:  dir,
		Model:    "gemini-3-flash-preview",
	}); err != nil {
		t.Fatalf("RunWorker w-equiv: %v", err)
	}

	// Call 0 is fast-agent for w-test-spec; call 2 is fast-agent for w-equiv.
	specCmd := mock.execCalls[0].command
	sysIdx := slices.Index(specCmd, "--system-prompt")
	if sysIdx < 0 || sysIdx+1 >= len(specCmd) || specCmd[sysIdx+1] != fastagent.TestWriterSystemPrompt {
		t.Fatalf("w-test-spec missing exact --system-prompt argv, got %v", specCmd)
	}
	fbIdx := slices.Index(specCmd, "--fallback-models")
	if fbIdx < 0 || fbIdx+1 >= len(specCmd) || specCmd[fbIdx+1] != "gemini-3-flash-preview" {
		t.Fatalf("w-test-spec missing deduplicated --fallback-models argv, got %v", specCmd)
	}

	equivCmd := mock.execCalls[2].command
	if slices.Contains(equivCmd, "--system-prompt") {
		t.Fatalf("w-equiv must not receive stub-only --system-prompt, got %v", equivCmd)
	}
}

type asyncWorkspaceAXServer struct {
	v1alpha1.UnimplementedAXServer
	v1alpha1.UnimplementedAgentServiceServer

	mu            sync.Mutex
	workspaces    map[string]*v1alpha1.Workspace
	initialPhase  string
	finalPhase    string
	finalError    string
	flipAfter     time.Duration
	createWSCount atomic.Int32
	getWSCount    atomic.Int32
}

func newAsyncWorkspaceAXServer(t *testing.T, initialPhase, finalPhase, finalError string, flipAfter time.Duration) (*asyncWorkspaceAXServer, v1alpha1.AXClient, v1alpha1.AgentServiceClient) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	mock := &asyncWorkspaceAXServer{
		workspaces:   make(map[string]*v1alpha1.Workspace),
		initialPhase: initialPhase,
		finalPhase:   finalPhase,
		finalError:   finalError,
		flipAfter:    flipAfter,
	}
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

func (m *asyncWorkspaceAXServer) GetWorkspace(_ context.Context, req *v1alpha1.GetWorkspaceRequest) (*v1alpha1.Workspace, error) {
	m.getWSCount.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	ws, ok := m.workspaces[req.GetName()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "workspace %s not found", req.GetName())
	}
	return proto.CloneOf(ws), nil
}

func (m *asyncWorkspaceAXServer) CreateWorkspace(_ context.Context, req *v1alpha1.CreateWorkspaceRequest) (*v1alpha1.Workspace, error) {
	m.mu.Lock()
	ws := proto.CloneOf(req.GetWorkspace())
	name := ws.GetMetadata().GetName()
	if _, exists := m.workspaces[name]; exists {
		m.mu.Unlock()
		return nil, status.Errorf(codes.AlreadyExists, "workspace %s already exists", name)
	}
	m.createWSCount.Add(1)
	ws.Status = &v1alpha1.WorkspaceStatus{Phase: m.initialPhase}
	m.workspaces[name] = ws
	out := proto.CloneOf(ws)
	flipAfter := m.flipAfter
	finalPhase := m.finalPhase
	finalErr := m.finalError
	m.mu.Unlock()

	if flipAfter > 0 && finalPhase != "" {
		time.AfterFunc(flipAfter, func() {
			m.mu.Lock()
			if cur, ok := m.workspaces[name]; ok {
				cur.Status = &v1alpha1.WorkspaceStatus{
					Phase:          finalPhase,
					LastSetupError: finalErr,
				}
			}
			m.mu.Unlock()
		})
	}
	return out, nil
}

func TestAXBackendEnsureWorkspaceWaitsUntilReady(t *testing.T) {
	mock, axClient, agentClient := newAsyncWorkspaceAXServer(
		t,
		v1alpha1.WorkspacePhasePreparing,
		v1alpha1.WorkspacePhaseReady,
		"",
		150*time.Millisecond,
	)
	dir := makeStarterDir(t)
	b, err := New(Config{
		AXClient:    axClient,
		AgentClient: agentClient,
		Agent:       "fast",
		Image:       "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	const concurrency = 5
	start := time.Now()
	var (
		wg      sync.WaitGroup
		results = make([]string, concurrency)
		errs    = make([]error, concurrency)
	)
	for i := range concurrency {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			results[idx], errs[idx] = b.ensureWorkspace(ctx, dir)
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)

	if elapsed < 140*time.Millisecond {
		t.Fatalf("ensureWorkspace returned too early (%s < 140ms) before WorkspacePhaseReady", elapsed)
	}
	if got := mock.createWSCount.Load(); got != 1 {
		t.Fatalf("CreateWorkspace count = %d, want 1 (singleflight coalesce)", got)
	}
	for i := range concurrency {
		if errs[i] != nil {
			t.Fatalf("caller %d failed: %v", i, errs[i])
		}
		if results[i] == "" || results[i] != results[0] {
			t.Fatalf("caller %d wsName = %q, want %q", i, results[i], results[0])
		}
	}

	// Verify workspace is cached after Ready: a 6th call must not poll GetWorkspace again.
	getsBefore := mock.getWSCount.Load()
	cachedName, err := b.ensureWorkspace(context.Background(), dir)
	if err != nil {
		t.Fatalf("cached ensureWorkspace: %v", err)
	}
	if cachedName != results[0] {
		t.Fatalf("cached wsName = %q, want %q", cachedName, results[0])
	}
	if mock.getWSCount.Load() != getsBefore {
		t.Fatalf("expected cache hit with zero extra GetWorkspace calls (before=%d after=%d)", getsBefore, mock.getWSCount.Load())
	}

	// Verify a second AXBackend hitting an AlreadyExists / Pending workspace still
	// polls until Ready before returning.
	mockPending, axPending, agentPending := newAsyncWorkspaceAXServer(
		t,
		"Pending",
		v1alpha1.WorkspacePhaseReady,
		"",
		120*time.Millisecond,
	)
	// Pre-populate workspace in Pending phase to simulate sibling process / AlreadyExists.
	wsName := results[0]
	mockPending.mu.Lock()
	mockPending.workspaces[wsName] = &v1alpha1.Workspace{
		Metadata: &v1alpha1.ObjectMeta{Name: wsName},
		Status:   &v1alpha1.WorkspaceStatus{Phase: "Pending"},
	}
	mockPending.mu.Unlock()
	time.AfterFunc(120*time.Millisecond, func() {
		mockPending.mu.Lock()
		mockPending.workspaces[wsName].Status = &v1alpha1.WorkspaceStatus{Phase: v1alpha1.WorkspacePhaseReady}
		mockPending.mu.Unlock()
	})
	bPending, err := New(Config{
		AXClient:    axPending,
		AgentClient: agentPending,
		Agent:       "fast",
		Image:       "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
	})
	if err != nil {
		t.Fatalf("New bPending: %v", err)
	}
	pStart := time.Now()
	gotPending, err := bPending.ensureWorkspace(context.Background(), dir)
	if err != nil {
		t.Fatalf("bPending ensureWorkspace: %v", err)
	}
	if gotPending != wsName {
		t.Fatalf("bPending wsName = %q, want %q", gotPending, wsName)
	}
	if time.Since(pStart) < 100*time.Millisecond {
		t.Fatalf("bPending returned before Pending -> Ready transition (%s)", time.Since(pStart))
	}
}

func TestAXBackendEnsureWorkspaceFailedDoesNotCache(t *testing.T) {
	mock, axClient, agentClient := newAsyncWorkspaceAXServer(
		t,
		v1alpha1.WorkspacePhasePreparing,
		v1alpha1.WorkspacePhaseFailed,
		"git init exited 128",
		80*time.Millisecond,
	)
	dir := makeStarterDir(t)
	b, err := New(Config{
		AXClient:    axClient,
		AgentClient: agentClient,
		Agent:       "fast",
		Image:       "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	const concurrency = 3
	var (
		wg   sync.WaitGroup
		errs = make([]error, concurrency)
	)
	for i := range concurrency {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, errs[idx] = b.ensureWorkspace(ctx, dir)
		}(i)
	}
	wg.Wait()

	for i, callErr := range errs {
		if callErr == nil {
			t.Fatalf("caller %d succeeded on Failed workspace, want error", i)
		}
		if !strings.Contains(callErr.Error(), "git init exited 128") {
			t.Fatalf("caller %d err = %v, want setup error text", i, callErr)
		}
	}

	// Failed workspace must NOT be cached: a subsequent call must re-query and still fail.
	b.mu.Lock()
	cacheLen := len(b.wsCache)
	b.mu.Unlock()
	if cacheLen != 0 {
		t.Fatalf("wsCache len = %d after Failed workspace, want 0", cacheLen)
	}
	if _, err := b.ensureWorkspace(context.Background(), dir); err == nil {
		t.Fatal("expected second ensureWorkspace call on Failed workspace to return error")
	}

	// Verify sibling ctx cancellation while waiting does not hang or poison the flight.
	mockSlow, axSlow, agentSlow := newAsyncWorkspaceAXServer(
		t,
		v1alpha1.WorkspacePhasePreparing,
		v1alpha1.WorkspacePhaseReady,
		"",
		200*time.Millisecond,
	)
	bSlow, err := New(Config{
		AXClient:    axSlow,
		AgentClient: agentSlow,
		Agent:       "fast",
		Image:       "example.com/img@sha256:0000000000000000000000000000000000000000000000000000000000000001",
	})
	if err != nil {
		t.Fatalf("New bSlow: %v", err)
	}
	cancelCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	var (
		slowWG     sync.WaitGroup
		leaderName string
		leaderErr  error
		waiterErr  error
	)
	slowWG.Add(2)
	go func() {
		defer slowWG.Done()
		leaderName, leaderErr = bSlow.ensureWorkspace(context.Background(), dir)
	}()
	go func() {
		defer slowWG.Done()
		time.Sleep(10 * time.Millisecond)
		_, waiterErr = bSlow.ensureWorkspace(cancelCtx, dir)
	}()
	slowWG.Wait()
	if !errors.Is(waiterErr, context.DeadlineExceeded) {
		t.Fatalf("canceled sibling err = %v, want DeadlineExceeded", waiterErr)
	}
	if leaderErr != nil || leaderName == "" {
		t.Fatalf("live caller failed after sibling cancel: name=%q err=%v", leaderName, leaderErr)
	}
	if mockSlow.createWSCount.Load() != 1 || mock.createWSCount.Load() != 1 {
		t.Fatalf("unexpected createWSCount: slow=%d failed=%d", mockSlow.createWSCount.Load(), mock.createWSCount.Load())
	}
}
