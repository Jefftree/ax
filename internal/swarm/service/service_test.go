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
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/mcp"
	"github.com/google/ax/internal/swarm/orchestrator"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type funcWorkerBackend struct {
	fn func(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error)
}

func (f funcWorkerBackend) RunWorker(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
	return f.fn(ctx, task)
}

func startTestSwarmGRPCServer(t *testing.T, svc *Service) v1alpha1.SwarmServiceClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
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
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return v1alpha1.NewSwarmServiceClient(conn)
}

func sampleGoFiles() []*v1alpha1.File {
	return []*v1alpha1.File{
		{Path: "go.mod", Content: "module example.com/calc\n\ngo 1.22\n"},
		{Path: "calc.go", Content: "package calc\n\nfunc Add(a, b int) int { return a - b }\n"},
		{Path: "calc_test.go", Content: "package calc\n\nimport \"testing\"\n\nfunc TestAdd(t *testing.T) {\n\tif got := Add(2, 3); got != 5 {\n\t\tt.Fatalf(\"got %d want 5\", got)\n\t}\n}\n"},
	}
}

func TestSwarmServiceEndToEndGRPC(t *testing.T) {
	tempBase := t.TempDir()
	router := mcp.NewSwarmBoardRouter(mcp.SwarmBoardRouterOptions{})
	t.Cleanup(func() { _ = router.Close() })

	var seenLiveBoardURL atomic.Value
	backend := funcWorkerBackend{
		fn: func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
			if task.LiveBoardURL != "" {
				seenLiveBoardURL.Store(task.LiveBoardURL)
			}
			// Fix calc.go directly in the worker's isolated git worktree.
			fixed := "package calc\n\nfunc Add(a, b int) int { return a + b }\n"
			if err := os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(fixed), 0o644); err != nil {
				return orchestrator.WorkerResult{}, err
			}
			return orchestrator.WorkerResult{
				Summary:       "fixed Add implementation",
				Tokens:        1000,
				PromptTokens:  700,
				OutputTokens:  250,
				CachedTokens:  200,
				ThoughtTokens: 50,
			}, nil
		},
	}

	svc := New(Options{
		Store:              NewMemorySwarmStore(),
		BoardRouter:        router,
		LiveBoardPublicURL: "http://ax-swarm-board.ax-system.svc.cluster.local:8090",
		TempBaseDir:        tempBase,
		BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return backend, nil, nil
		},
	})
	cl := startTestSwarmGRPCServer(t, svc)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	withTW := false
	withSA := false
	created, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:              "swarm-e2e-1",
		Prompt:          "Fix Add bug in calc.go so TestAdd passes",
		Mode:            "speculative",
		Workers:         2,
		Files:           sampleGoFiles(),
		WithTestWriter:  &withTW,
		WithSpecAuditor: &withSA,
	})
	if err != nil {
		t.Fatalf("CreateSwarm: %v", err)
	}
	if created.GetId() != "swarm-e2e-1" {
		t.Fatalf("id = %q, want swarm-e2e-1", created.GetId())
	}

	// Stream live events from seq 0 until terminal state.
	stream, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{
		Id:       created.GetId(),
		SinceSeq: 0,
	})
	if err != nil {
		t.Fatalf("StreamSwarmEvents: %v", err)
	}
	var events []*v1alpha1.SwarmEvent
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("stream.Recv: %v", err)
		}
		events = append(events, ev)
	}
	if len(events) < 3 {
		t.Fatalf("expected >= 3 events, got %d", len(events))
	}
	for i := 1; i < len(events); i++ {
		if events[i].GetSeq() <= events[i-1].GetSeq() {
			t.Fatalf("non-monotonic seq at %d: %d <= %d", i, events[i].GetSeq(), events[i-1].GetSeq())
		}
	}
	lastEv := events[len(events)-1]
	if lastEv.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED {
		t.Fatalf("terminal event state = %v (msg=%q), want SUCCEEDED", lastEv.GetState(), lastEv.GetMessage())
	}

	// Verify in-process live board URL was wired to workers with our swarm ID.
	if gotURL, _ := seenLiveBoardURL.Load().(string); gotURL != "http://ax-swarm-board.ax-system.svc.cluster.local:8090/swarms/swarm-e2e-1" {
		t.Fatalf("worker LiveBoardURL = %q, want .../swarms/swarm-e2e-1", gotURL)
	}

	// Historical replay with since_seq skips earlier events and terminates immediately.
	replayStream, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{
		Id:       created.GetId(),
		SinceSeq: 1,
	})
	if err != nil {
		t.Fatalf("StreamSwarmEvents replay: %v", err)
	}
	var replayed []*v1alpha1.SwarmEvent
	for {
		ev, err := replayStream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("replay.Recv: %v", err)
		}
		replayed = append(replayed, ev)
	}
	if len(replayed) != len(events)-1 {
		t.Fatalf("replayed %d events, want %d", len(replayed), len(events)-1)
	}

	// Verify GetSwarm metrics.
	got, err := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: created.GetId()})
	if err != nil {
		t.Fatalf("GetSwarm: %v", err)
	}
	if got.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED {
		t.Fatalf("GetSwarm state = %v, want SUCCEEDED", got.GetState())
	}
	if got.GetTotalTokens() < 1000 {
		t.Fatalf("TotalTokens = %d, want >= 1000", got.GetTotalTokens())
	}
	if got.GetNonCachedTokens() != got.GetTotalTokens()-got.GetCachedTokens() {
		t.Fatalf("NonCachedTokens = %d, want %d", got.GetNonCachedTokens(), got.GetTotalTokens()-got.GetCachedTokens())
	}
	if got.GetBestScore() < 1.0 {
		t.Fatalf("BestScore = %v, want >= 1.0", got.GetBestScore())
	}

	// Verify GetSwarmDiff returns a valid patch that fixes a fresh copy of the repo.
	diffResp, err := cl.GetSwarmDiff(ctx, &v1alpha1.GetSwarmDiffRequest{Id: created.GetId()})
	if err != nil {
		t.Fatalf("GetSwarmDiff: %v", err)
	}
	if !strings.Contains(diffResp.GetDiff(), "+func Add(a, b int) int { return a + b }") {
		t.Fatalf("unexpected diff:\n%s", diffResp.GetDiff())
	}
	if diffResp.GetMerged() < 1 || diffResp.GetStrategy() != "speculative" {
		t.Fatalf("unexpected diff metadata: merged=%d strategy=%q", diffResp.GetMerged(), diffResp.GetStrategy())
	}

	verifyDir := t.TempDir()
	if err := materializeFiles(verifyDir, sampleGoFiles()); err != nil {
		t.Fatalf("materialize verify dir: %v", err)
	}
	applyCmd := exec.CommandContext(ctx, "git", "apply", "--whitespace=nowarn", "-")
	applyCmd.Dir = verifyDir
	applyCmd.Stdin = strings.NewReader(diffResp.GetDiff())
	if out, err := applyCmd.CombinedOutput(); err != nil {
		t.Fatalf("git apply diff failed: %v (%s)", err, string(out))
	}
	testCmd := exec.CommandContext(ctx, "go", "test", "./...")
	testCmd.Dir = verifyDir
	testCmd.Env = append(os.Environ(), "GOTOOLCHAIN=local")
	if out, err := testCmd.CombinedOutput(); err != nil {
		t.Fatalf("go test on patched repo failed: %v (%s)", err, string(out))
	}

	// Verify staging repo was cleaned up.
	if _, err := os.Stat(filepath.Join(tempBase, "swarm-e2e-1")); !os.IsNotExist(err) {
		t.Fatalf("expected staging dir to be cleaned up, stat err=%v", err)
	}

	// Verify ListSwarms filtering and pagination.
	withTW2 := false
	withSA2 := false
	_, err = cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:              "swarm-e2e-2",
		Prompt:          "Fix Add bug in calc.go",
		Mode:            "single",
		Files:           sampleGoFiles(),
		WithTestWriter:  &withTW2,
		WithSpecAuditor: &withSA2,
	})
	if err != nil {
		t.Fatalf("CreateSwarm 2: %v", err)
	}
	st2, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: "swarm-e2e-2"})
	if err != nil {
		t.Fatalf("StreamSwarmEvents 2: %v", err)
	}
	for {
		if _, err := st2.Recv(); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("st2.Recv: %v", err)
		}
	}

	page1, err := cl.ListSwarms(ctx, &v1alpha1.ListSwarmsRequest{
		State:    v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED,
		PageSize: 1,
	})
	if err != nil {
		t.Fatalf("ListSwarms page 1: %v", err)
	}
	if len(page1.GetSwarms()) != 1 || page1.GetNextPageToken() == "" {
		t.Fatalf("page1 = %d items, next=%q", len(page1.GetSwarms()), page1.GetNextPageToken())
	}
	page2, err := cl.ListSwarms(ctx, &v1alpha1.ListSwarmsRequest{
		State:     v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED,
		PageSize:  1,
		PageToken: page1.GetNextPageToken(),
	})
	if err != nil {
		t.Fatalf("ListSwarms page 2: %v", err)
	}
	if len(page2.GetSwarms()) != 1 || page2.GetSwarms()[0].GetId() == page1.GetSwarms()[0].GetId() {
		t.Fatalf("unexpected page2: %v", page2.GetSwarms())
	}
}

func TestSwarmServiceCancelActiveAndIdempotent(t *testing.T) {
	started := make(chan struct{}, 1)
	tempBase := t.TempDir()

	svc := New(Options{
		Store:       NewMemorySwarmStore(),
		TempBaseDir: tempBase,
		BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return funcWorkerBackend{
				fn: func(ctx context.Context, _ orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
					select {
					case started <- struct{}{}:
					default:
					}
					<-ctx.Done()
					return orchestrator.WorkerResult{Tokens: 42}, ctx.Err()
				},
			}, nil, nil
		},
	})
	cl := startTestSwarmGRPCServer(t, svc)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	withTW := false
	withSA := false
	sw, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:              "swarm-cancel-1",
		Prompt:          "Long running task",
		Mode:            "single",
		Files:           sampleGoFiles(),
		WithTestWriter:  &withTW,
		WithSpecAuditor: &withSA,
	})
	if err != nil {
		t.Fatalf("CreateSwarm: %v", err)
	}

	// Open live stream concurrently before cancelling.
	streamDone := make(chan v1alpha1.SwarmState, 1)
	streamErr := make(chan error, 1)
	go func() {
		st, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: sw.GetId()})
		if err != nil {
			streamErr <- err
			return
		}
		var last v1alpha1.SwarmState
		for {
			ev, err := st.Recv()
			if errors.Is(err, io.EOF) {
				streamDone <- last
				return
			}
			if err != nil {
				streamErr <- err
				return
			}
			last = ev.GetState()
		}
	}()

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for worker to start")
	}

	cancelled, err := cl.CancelSwarm(ctx, &v1alpha1.CancelSwarmRequest{Id: sw.GetId()})
	if err != nil {
		t.Fatalf("CancelSwarm: %v", err)
	}
	if cancelled.GetState() != v1alpha1.SwarmState_SWARM_STATE_CANCELLED {
		t.Fatalf("cancelled state = %v, want CANCELLED", cancelled.GetState())
	}

	select {
	case err := <-streamErr:
		t.Fatalf("stream error: %v", err)
	case finalState := <-streamDone:
		if finalState != v1alpha1.SwarmState_SWARM_STATE_CANCELLED {
			t.Fatalf("stream final state = %v, want CANCELLED", finalState)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for stream EOF after cancel")
	}

	// Calling CancelSwarm again on a terminal swarm is idempotent.
	again, err := cl.CancelSwarm(ctx, &v1alpha1.CancelSwarmRequest{Id: sw.GetId()})
	if err != nil {
		t.Fatalf("second CancelSwarm: %v", err)
	}
	if again.GetState() != v1alpha1.SwarmState_SWARM_STATE_CANCELLED {
		t.Fatalf("second cancel state = %v, want CANCELLED", again.GetState())
	}
}

func TestSwarmServiceHardTokenBudgetEnforcement(t *testing.T) {
	var calls atomic.Int32
	svc := New(Options{
		Store:       NewMemorySwarmStore(),
		TempBaseDir: t.TempDir(),
		BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return funcWorkerBackend{
				fn: func(_ context.Context, _ orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
					calls.Add(1)
					return orchestrator.WorkerResult{
						Summary: "expensive turn",
						Tokens:  600,
					}, errors.New("retryable error")
				},
			}, nil, nil
		},
	})
	cl := startTestSwarmGRPCServer(t, svc)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	withTW := false
	withSA := false
	retries := int32(3)
	sw, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:              "swarm-budget-1",
		Prompt:          "Fix bug",
		Mode:            "single",
		BudgetTokens:    500,
		MaxRetries:      &retries,
		Files:           sampleGoFiles(),
		WithTestWriter:  &withTW,
		WithSpecAuditor: &withSA,
	})
	if err != nil {
		t.Fatalf("CreateSwarm: %v", err)
	}

	st, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: sw.GetId()})
	if err != nil {
		t.Fatalf("StreamSwarmEvents: %v", err)
	}
	sawBudgetEvent := false
	for {
		ev, err := st.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		if ev.GetKind() == "budget" {
			sawBudgetEvent = true
		}
	}
	if !sawBudgetEvent {
		t.Fatal("expected a budget event when hard token budget was exceeded")
	}
	got, err := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: sw.GetId()})
	if err != nil {
		t.Fatalf("GetSwarm: %v", err)
	}
	if got.GetState() != v1alpha1.SwarmState_SWARM_STATE_FAILED {
		t.Fatalf("state = %v, want FAILED", got.GetState())
	}
	if !strings.Contains(got.GetError(), "token budget exceeded") {
		t.Fatalf("error = %q, want token budget exceeded", got.GetError())
	}
	if calls.Load() != 1 {
		t.Fatalf("worker calls = %d, want 1 (hard budget must block retries)", calls.Load())
	}
}

func TestSwarmServiceValidationAndErrors(t *testing.T) {
	svc := New(Options{
		Store: NewMemorySwarmStore(),
		BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return funcWorkerBackend{fn: func(_ context.Context, _ orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				return orchestrator.WorkerResult{}, nil
			}}, nil, nil
		},
	})
	cl := startTestSwarmGRPCServer(t, svc)
	ctx := context.Background()

	cases := []struct {
		name string
		req  *v1alpha1.CreateSwarmRequest
	}{
		{"empty prompt", &v1alpha1.CreateSwarmRequest{}},
		{"bad mode", &v1alpha1.CreateSwarmRequest{Prompt: "hi", Mode: "bogus"}},
		{"bad agent", &v1alpha1.CreateSwarmRequest{Prompt: "hi", Agent: "unknown"}},
		{"negative budget", &v1alpha1.CreateSwarmRequest{Prompt: "hi", BudgetTokens: -1}},
		{"path traversal", &v1alpha1.CreateSwarmRequest{Prompt: "hi", Files: []*v1alpha1.File{{Path: "../escape.go", Content: "x"}}}},
		{"git path", &v1alpha1.CreateSwarmRequest{Prompt: "hi", Files: []*v1alpha1.File{{Path: ".git/config", Content: "x"}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := cl.CreateSwarm(ctx, tc.req); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("got code %v (%v), want InvalidArgument", status.Code(err), err)
			}
		})
	}

	if _, err := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: "does-not-exist"}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetSwarm missing: got %v, want NotFound", status.Code(err))
	}
	if _, err := cl.CancelSwarm(ctx, &v1alpha1.CancelSwarmRequest{Id: "does-not-exist"}); status.Code(err) != codes.NotFound {
		t.Fatalf("CancelSwarm missing: got %v, want NotFound", status.Code(err))
	}
	if _, err := cl.GetSwarmDiff(ctx, &v1alpha1.GetSwarmDiffRequest{Id: "does-not-exist"}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetSwarmDiff missing: got %v, want NotFound", status.Code(err))
	}

	// Duplicate ID returns AlreadyExists.
	_, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{Id: "dup-id", Prompt: "p", Mode: "single"})
	if err != nil {
		t.Fatalf("first create: %v", err)
	}
	if _, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{Id: "dup-id", Prompt: "p", Mode: "single"}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("duplicate create: got %v, want AlreadyExists", status.Code(err))
	}
}

type fakeInProcAXServer struct {
	v1alpha1.UnimplementedAXServer
	mu         sync.Mutex
	workspaces map[string]*v1alpha1.Workspace
}

func (f *fakeInProcAXServer) GetWorkspace(_ context.Context, req *v1alpha1.GetWorkspaceRequest) (*v1alpha1.Workspace, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ws, ok := f.workspaces[req.GetName()]
	if !ok {
		return nil, status.Error(codes.NotFound, "workspace not found")
	}
	return ws, nil
}

func (f *fakeInProcAXServer) CreateWorkspace(_ context.Context, req *v1alpha1.CreateWorkspaceRequest) (*v1alpha1.Workspace, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.workspaces == nil {
		f.workspaces = make(map[string]*v1alpha1.Workspace)
	}
	ws := req.GetWorkspace()
	f.workspaces[ws.GetMetadata().GetName()] = ws
	return ws, nil
}

type fakeInProcAgentServer struct {
	v1alpha1.UnimplementedAgentServiceServer
	mu          sync.Mutex
	createdIDs  []string
	createdReqs []*v1alpha1.CreateSessionRequest
	deletedIDs  []string
	execCount   int
	execSessIDs []string
	lastExecReq *v1alpha1.ExecSessionRequest
	execFiles   map[string]string
	exitCode    int32
	stdout      []byte
	stderr      []byte
}

func (f *fakeInProcAgentServer) CreateSession(_ context.Context, req *v1alpha1.CreateSessionRequest) (*v1alpha1.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := req.GetSessionId()
	f.createdIDs = append(f.createdIDs, id)
	f.createdReqs = append(f.createdReqs, req)
	return &v1alpha1.Session{Id: id, Atespace: req.GetAtespace()}, nil
}

func (f *fakeInProcAgentServer) DeleteSession(_ context.Context, req *v1alpha1.DeleteSessionRequest) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletedIDs = append(f.deletedIDs, req.GetSessionId())
	return &emptypb.Empty{}, nil
}

func (f *fakeInProcAgentServer) ExecSession(_ context.Context, req *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.execCount++
	f.execSessIDs = append(f.execSessIDs, req.GetSessionId())
	f.lastExecReq = req
	f.execFiles = make(map[string]string)
	gz, err := gzip.NewReader(bytes.NewReader(req.GetStdin()))
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		raw, err := io.ReadAll(tr)
		if err != nil {
			return nil, err
		}
		f.execFiles[hdr.Name] = string(raw)
	}
	return &v1alpha1.ExecSessionResponse{
		ExitCode: f.exitCode,
		Stdout:   f.stdout,
		Stderr:   f.stderr,
	}, nil
}

func TestInProcClientsAndSandboxVerifyRunner(t *testing.T) {
	fakeAX := &fakeInProcAXServer{}
	fakeAgent := &fakeInProcAgentServer{
		exitCode: 0,
		stdout:   []byte("ok example.com/calc 0.01s\n"),
	}
	inproc, err := NewInProcClients(fakeAX, fakeAgent)
	if err != nil {
		t.Fatalf("NewInProcClients: %v", err)
	}
	defer inproc.Close()

	runner, err := NewSandboxVerifyRunner(SandboxVerifyConfig{
		AXClient:    inproc.AXClient,
		AgentClient: inproc.AgentClient,
		SwarmID:     "swarm-sbx-1",
		Image:       "example.com/fast@sha256:1111111111111111111111111111111111111111111111111111111111111111",
	})
	if err != nil {
		t.Fatalf("NewSandboxVerifyRunner: %v", err)
	}

	dir := t.TempDir()
	if err := materializeFiles(dir, sampleGoFiles()); err != nil {
		t.Fatalf("materialize: %v", err)
	}
	// .git must be skipped from tar upload.
	if err := os.MkdirAll(filepath.Join(dir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".git", "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	out, err := runner.Run(ctx, dir, []string{"GOTOOLCHAIN=local"}, []string{"go", "test", "./..."})
	if err != nil {
		t.Fatalf("runner.Run pass: %v", err)
	}
	if !strings.Contains(out, "ok example.com/calc") {
		t.Fatalf("unexpected stdout: %q", out)
	}
	if fakeAgent.execFiles["calc.go"] == "" || fakeAgent.execFiles[".git/HEAD"] != "" {
		t.Fatalf("unexpected tar files: %v", fakeAgent.execFiles)
	}
	if fakeAgent.lastExecReq.GetEnv()["GOTOOLCHAIN"] != "local" {
		t.Fatalf("env missing GOTOOLCHAIN=local: %v", fakeAgent.lastExecReq.GetEnv())
	}

	// Second call reuses the same warm verification session and propagates failures.
	fakeAgent.exitCode = 1
	fakeAgent.stdout = []byte("FAIL example.com/calc\n")
	out, err = runner.Run(ctx, dir, nil, []string{"go", "test", "./..."})
	if err == nil || !strings.Contains(out, "FAIL") {
		t.Fatalf("expected failure output, got out=%q err=%v", out, err)
	}

	// Third sequential Verify call also reuses the single warm fast verifier session.
	fakeAgent.exitCode = 0
	fakeAgent.stdout = []byte("ok example.com/calc 0.02s\n")
	out, err = runner.Run(ctx, dir, []string{"GOTOOLCHAIN=local"}, []string{"go", "vet", "./..."})
	if err != nil || !strings.Contains(out, "ok example.com/calc") {
		t.Fatalf("third verify call failed: out=%q err=%v", out, err)
	}
	if len(fakeAgent.createdIDs) != 1 {
		t.Fatalf("expected 3 sequential Verify calls to create only 1 verifier session, got %d", len(fakeAgent.createdIDs))
	}
	if fakeAgent.execCount != 3 {
		t.Fatalf("expected 3 ExecSession calls, got %d", fakeAgent.execCount)
	}
	for i, sid := range fakeAgent.execSessIDs {
		if sid != fakeAgent.createdIDs[0] {
			t.Fatalf("exec[%d] used session %q, want pooled session %q", i, sid, fakeAgent.createdIDs[0])
		}
	}
	if fakeAgent.createdReqs[0].GetAgent() != "fast" {
		t.Fatalf("verifier session agent = %q, want fast", fakeAgent.createdReqs[0].GetAgent())
	}
	// Verify script cleans /tmp/verify-* between calls without exec bypassing trap EXIT.
	joinedCmd := strings.Join(fakeAgent.lastExecReq.GetCommand(), " ")
	if !strings.Contains(joinedCmd, "rm -rf /tmp/verify-*") || strings.Contains(joinedCmd, `exec "$@"`) {
		t.Fatalf("unexpected sandbox verify cleanup script: %s", joinedCmd)
	}

	if err := runner.Close(ctx); err != nil {
		t.Fatalf("runner.Close: %v", err)
	}
	if len(fakeAgent.deletedIDs) != 1 || fakeAgent.deletedIDs[0] != fakeAgent.createdIDs[0] {
		t.Fatalf("expected verifier session deleted once, got %v", fakeAgent.deletedIDs)
	}
}

func TestSwarmServiceRecover(t *testing.T) {
	store := NewMemorySwarmStore()
	ctx := context.Background()
	if err := store.CreateSwarm(ctx, &v1alpha1.Swarm{
		Id:       "orphan-1",
		Atespace: v1alpha1.DefaultAtespace,
		State:    v1alpha1.SwarmState_SWARM_STATE_RUNNING,
	}); err != nil {
		t.Fatalf("CreateSwarm: %v", err)
	}
	svc := New(Options{Store: store})
	if err := svc.Recover(ctx); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	rec, err := store.GetSwarm(ctx, v1alpha1.DefaultAtespace, "orphan-1")
	if err != nil {
		t.Fatalf("GetSwarm: %v", err)
	}
	if rec.Swarm.GetState() != v1alpha1.SwarmState_SWARM_STATE_FAILED {
		t.Fatalf("recovered state = %v, want FAILED", rec.Swarm.GetState())
	}
	events, err := store.ListEvents(ctx, v1alpha1.DefaultAtespace, "orphan-1", 0)
	if err != nil || len(events) != 1 || events[0].GetState() != v1alpha1.SwarmState_SWARM_STATE_FAILED {
		t.Fatalf("expected terminal recovery event, got %v (err=%v)", events, err)
	}
}

func TestSwarmServiceHeterogeneousRoutingValidationAndImageSelection(t *testing.T) {
	// Verify allSwarmAgentsFast disables FastImage whenever any builder/role agent is non-fast.
	if !allSwarmAgentsFast(&v1alpha1.CreateSwarmRequest{Agent: "fast", BuilderAgents: []string{"fast", "fast"}}, "fast") {
		t.Fatal("expected all-fast swarm to qualify for FastImage")
	}
	if allSwarmAgentsFast(&v1alpha1.CreateSwarmRequest{Agent: "fast", BuilderAgents: []string{"fast", "agy"}}, "fast") {
		t.Fatal("expected mixed fast+agy BuilderAgents to require full uniharness Image")
	}
	if allSwarmAgentsFast(&v1alpha1.CreateSwarmRequest{Agent: "fast", AgentIntegrator: "claude"}, "fast") {
		t.Fatal("expected claude AgentIntegrator to require full uniharness Image")
	}

	var (
		mu    sync.Mutex
		tasks = make(map[string]orchestrator.WorkerTask)
	)
	svc := New(Options{
		Store:       NewMemorySwarmStore(),
		TempBaseDir: t.TempDir(),
		BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return funcWorkerBackend{fn: func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				mu.Lock()
				tasks[task.WorkerID] = task
				mu.Unlock()
				fixed := "package calc\n\nfunc Add(a, b int) int { return a + b }\n"
				if err := os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(fixed), 0o644); err != nil {
					return orchestrator.WorkerResult{}, err
				}
				return orchestrator.WorkerResult{Summary: "ok", Tokens: 100}, nil
			}}, nil, nil
		},
	})
	cl := startTestSwarmGRPCServer(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Invalid builder_agents must be rejected with InvalidArgument.
	if _, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Prompt:        "fix",
		BuilderAgents: []string{"fast", "bogus"},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid builder_agents code = %v (%v), want InvalidArgument", status.Code(err), err)
	}

	stopFirst := false
	withTW := false
	withSA := false
	sw, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:              "swarm-het-1",
		Prompt:          "Fix Add bug",
		Mode:            "speculative",
		Workers:         2,
		StopOnFirstPass: &stopFirst,
		WithTestWriter:  &withTW,
		WithSpecAuditor: &withSA,
		Agent:           "fast",
		BuilderModels:   []string{"gemini-3-flash-preview", "gemini-4-neon"},
		BuilderAgents:   []string{"fast", "agy"},
		ModelIntegrator: "gemini-4-carbon",
		ModelAuditor:    "gemini-4-neon",
		Files:           sampleGoFiles(),
	})
	if err != nil {
		t.Fatalf("CreateSwarm: %v", err)
	}
	st, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: sw.GetId()})
	if err != nil {
		t.Fatalf("StreamSwarmEvents: %v", err)
	}
	var sawModelInEvents bool
	for {
		ev, err := st.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		if strings.Contains(ev.GetMessage(), "model=gemini-4-neon") {
			sawModelInEvents = true
		}
	}
	if !sawModelInEvents {
		t.Fatal("expected streamed worker events to include heterogeneous model=gemini-4-neon")
	}

	mu.Lock()
	defer mu.Unlock()
	if tasks["spec-1"].Model != "gemini-3-flash-preview" || tasks["spec-1"].Agent != "fast" {
		t.Fatalf("spec-1 = (%q, %q), want (gemini-3-flash-preview, fast)", tasks["spec-1"].Model, tasks["spec-1"].Agent)
	}
	if tasks["spec-2"].Model != "gemini-4-neon" || tasks["spec-2"].Agent != "agy" {
		t.Fatalf("spec-2 = (%q, %q), want (gemini-4-neon, agy)", tasks["spec-2"].Model, tasks["spec-2"].Agent)
	}
}

func TestSwarmServiceGetSwarmBoardPostMortemAndFiltering(t *testing.T) {
	router := mcp.NewSwarmBoardRouter(mcp.SwarmBoardRouterOptions{})
	t.Cleanup(func() { _ = router.Close() })
	httpSrv := httptest.NewServer(router)
	t.Cleanup(httpSrv.Close)

	var workerToken atomic.Value
	svc := New(Options{
		Store:              NewMemorySwarmStore(),
		BoardRouter:        router,
		LiveBoardPublicURL: httpSrv.URL,
		TempBaseDir:        t.TempDir(),
		BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return funcWorkerBackend{fn: func(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				if task.LiveBoardURL != "" && task.Token != "" {
					workerToken.Store(task.Token)
					cl := mcp.NewClient(task.LiveBoardURL, task.Token, task.WorkerID)
					_, _ = cl.Post(ctx, board.KindFinding, "@all", "root cause: Add subtracted instead of added")
					_, _ = cl.Claim(ctx, []string{"calc.go", "calc_test.go"}, 5*time.Minute)
				}
				fixed := "package calc\n\nfunc Add(a, b int) int { return a + b }\n"
				if err := os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(fixed), 0o644); err != nil {
					return orchestrator.WorkerResult{}, err
				}
				return orchestrator.WorkerResult{Summary: "fixed Add", Tokens: 200}, nil
			}}, nil, nil
		},
	})
	cl := startTestSwarmGRPCServer(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// NotFound and InvalidArgument checks.
	if _, err := cl.GetSwarmBoard(ctx, &v1alpha1.GetSwarmBoardRequest{Id: "does-not-exist"}); status.Code(err) != codes.NotFound {
		t.Fatalf("missing swarm code = %v, want NotFound", status.Code(err))
	}
	if _, err := cl.GetSwarmBoard(ctx, &v1alpha1.GetSwarmBoardRequest{Id: "swarm-board-1", Kind: "bogus"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid kind code = %v, want InvalidArgument", status.Code(err))
	}

	withTW := false
	withSA := false
	sw, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:              "swarm-board-1",
		Prompt:          "Fix Add bug in calc.go",
		Mode:            "speculative",
		Workers:         2,
		Files:           sampleGoFiles(),
		WithTestWriter:  &withTW,
		WithSpecAuditor: &withSA,
	})
	if err != nil {
		t.Fatalf("CreateSwarm: %v", err)
	}
	st, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: sw.GetId()})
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

	// Post-completion worker HTTP writes must be rejected once archived.
	if tok, _ := workerToken.Load().(string); tok != "" {
		postClient := mcp.NewClient(httpSrv.URL+"/swarms/"+sw.GetId(), tok, "late-worker")
		if _, err := postClient.Post(ctx, board.KindFinding, "@all", "late write"); err == nil {
			t.Fatal("expected archived board to reject post-completion worker HTTP writes")
		}
	}

	// Post-mortem GetSwarmBoard must still return entries and active claims!
	boardResp, err := cl.GetSwarmBoard(ctx, &v1alpha1.GetSwarmBoardRequest{Id: sw.GetId()})
	if err != nil {
		t.Fatalf("GetSwarmBoard: %v", err)
	}
	if boardResp.GetSwarmId() != sw.GetId() || boardResp.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED {
		t.Fatalf("unexpected board header: id=%q state=%v", boardResp.GetSwarmId(), boardResp.GetState())
	}
	var sawWorkerFinding bool
	for _, e := range boardResp.GetEntries() {
		if e.GetKind() == "finding" && strings.Contains(e.GetBody(), "root cause: Add subtracted") {
			sawWorkerFinding = true
		}
	}
	if !sawWorkerFinding {
		t.Fatalf("expected post-mortem worker finding in board entries, got %+v", boardResp.GetEntries())
	}
	if len(boardResp.GetClaims()) == 0 {
		t.Fatal("expected active file claims to remain queryable in GetSwarmBoard")
	}
	var sawCalcClaim bool
	for _, c := range boardResp.GetClaims() {
		if c.GetExpiresAt() == nil {
			t.Errorf("claim missing expires_at: %+v", c)
		}
		for _, p := range c.GetPaths() {
			if p == "calc.go" {
				sawCalcClaim = true
			}
		}
	}
	if !sawCalcClaim {
		t.Fatalf("expected calc.go in active claims, got %+v", boardResp.GetClaims())
	}

	// Filter by kind and since_seq.
	findingsOnly, err := cl.GetSwarmBoard(ctx, &v1alpha1.GetSwarmBoardRequest{
		Id:       sw.GetId(),
		Kind:     "finding",
		SinceSeq: boardResp.GetEntries()[0].GetSeq(),
	})
	if err != nil {
		t.Fatalf("GetSwarmBoard filtered: %v", err)
	}
	for _, e := range findingsOnly.GetEntries() {
		if e.GetKind() != "finding" {
			t.Errorf("expected only findings, got kind=%q", e.GetKind())
		}
		if e.GetSeq() <= boardResp.GetEntries()[0].GetSeq() {
			t.Errorf("expected seq > %d, got %d", boardResp.GetEntries()[0].GetSeq(), e.GetSeq())
		}
	}
}

func TestSwarmServiceGetSwarmBoardSingleModeStoreFallback(t *testing.T) {
	svc := New(Options{
		Store:       NewMemorySwarmStore(),
		TempBaseDir: t.TempDir(),
		BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return funcWorkerBackend{fn: func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				fixed := "package calc\n\nfunc Add(a, b int) int { return a + b }\n"
				if err := os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(fixed), 0o644); err != nil {
					return orchestrator.WorkerResult{}, err
				}
				return orchestrator.WorkerResult{Summary: "fixed in single mode", Tokens: 150}, nil
			}}, nil, nil
		},
	})
	cl := startTestSwarmGRPCServer(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	withTW := false
	withSA := false
	sw, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:              "swarm-single-board",
		Prompt:          "Fix Add",
		Mode:            "single",
		Files:           sampleGoFiles(),
		WithTestWriter:  &withTW,
		WithSpecAuditor: &withSA,
	})
	if err != nil {
		t.Fatalf("CreateSwarm: %v", err)
	}
	st, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: sw.GetId()})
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

	boardResp, err := cl.GetSwarmBoard(ctx, &v1alpha1.GetSwarmBoardRequest{Id: sw.GetId()})
	if err != nil {
		t.Fatalf("GetSwarmBoard single: %v", err)
	}
	if len(boardResp.GetEntries()) == 0 {
		t.Fatal("expected single-mode gate artifact entry to be retained in SwarmStore board")
	}
	if boardResp.GetEntries()[0].GetKind() != "artifact" {
		t.Fatalf("expected artifact entry, got %+v", boardResp.GetEntries()[0])
	}
}

func TestSwarmServiceValidationStragglerGraceNegative(t *testing.T) {
	neg := int32(-1)
	err := validateCreateSwarmRequest(&v1alpha1.CreateSwarmRequest{
		Prompt:                "fix bug",
		StragglerGraceSeconds: &neg,
	})
	if err == nil || !strings.Contains(err.Error(), "straggler_grace_seconds") {
		t.Fatalf("expected straggler_grace_seconds validation error, got %v", err)
	}
}

func TestSwarmServiceH20ValidationAndImageSelection(t *testing.T) {
	// Verify allSwarmAgentsFast requires full uniharness image when escalation uses non-fast harness.
	if allSwarmAgentsFast(&v1alpha1.CreateSwarmRequest{Agent: "fast", EscalationAgent: "agy"}, "fast") {
		t.Fatal("expected EscalationAgent=agy to require full uniharness Image")
	}
	if allSwarmAgentsFast(&v1alpha1.CreateSwarmRequest{Agent: "fast", EscalationModel: "agy/gemini-3.1-pro-low"}, "fast") {
		t.Fatal("expected EscalationModel=agy/... to require full uniharness Image")
	}
	if !allSwarmAgentsFast(&v1alpha1.CreateSwarmRequest{Agent: "fast", EscalationModel: "gemini-pro-latest"}, "fast") {
		t.Fatal("expected EscalationModel on fast harness to keep FastImage")
	}

	cases := []struct {
		name string
		req  *v1alpha1.CreateSwarmRequest
	}{
		{"negative budget_usd", &v1alpha1.CreateSwarmRequest{Prompt: "p", BudgetUsd: -0.01}},
		{"bad escalation_agent", &v1alpha1.CreateSwarmRequest{Prompt: "p", EscalationAgent: "bogus"}},
		{"http scheme rejected", &v1alpha1.CreateSwarmRequest{Prompt: "p", GitRepo: "http://example.com/repo.git"}},
		{"ssh scheme rejected", &v1alpha1.CreateSwarmRequest{Prompt: "p", GitRepo: "ssh://git@github.com/a/b.git"}},
		{"ext scheme rejected", &v1alpha1.CreateSwarmRequest{Prompt: "p", GitRepo: "ext::sh -c id"}},
		{"bare path rejected", &v1alpha1.CreateSwarmRequest{Prompt: "p", GitRepo: "/tmp/some-repo"}},
		{"shell metachars in repo", &v1alpha1.CreateSwarmRequest{Prompt: "p", GitRepo: "https://github.com/a/b;rm"}},
		{"git_ref without git_repo", &v1alpha1.CreateSwarmRequest{Prompt: "p", GitRef: "main"}},
		{"git_ref leading dash", &v1alpha1.CreateSwarmRequest{Prompt: "p", GitRepo: "https://github.com/a/b.git", GitRef: "--upload-pack=evil"}},
		{"git_ref double dot", &v1alpha1.CreateSwarmRequest{Prompt: "p", GitRepo: "https://github.com/a/b.git", GitRef: "main..evil"}},
		{"git_subdir without git_repo", &v1alpha1.CreateSwarmRequest{Prompt: "p", GitSubdir: "pkg"}},
		{"git_subdir traversal", &v1alpha1.CreateSwarmRequest{Prompt: "p", GitRepo: "https://github.com/a/b.git", GitSubdir: "../etc"}},
		{"git_subdir dotgit", &v1alpha1.CreateSwarmRequest{Prompt: "p", GitRepo: "https://github.com/a/b.git", GitSubdir: ".git/hooks"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateCreateSwarmRequest(tc.req); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func createLocalBareGitRepo(t *testing.T) (bareURL, branchName, branchSHA string) {
	t.Helper()
	ctx := context.Background()
	work := t.TempDir()
	bare := filepath.Join(t.TempDir(), "remote.git")

	runGit := func(dir string, args ...string) string {
		cmd := exec.CommandContext(ctx, "git", args...)
		if dir != "" {
			cmd.Dir = dir
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v (%s)", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}

	runGit("", "init", "--bare", bare)
	runGit(work, "init", "-b", "main")
	runGit(work, "config", "user.name", "tester")
	runGit(work, "config", "user.email", "tester@example.com")

	writeFile := func(rel, content string) {
		dst := filepath.Join(work, rel)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", rel, err)
		}
		if err := os.WriteFile(dst, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}

	// Commit on main with Multiply bug + subpkg with Sub bug.
	writeFile("go.mod", "module example.com/gitcalc\n\ngo 1.22\n")
	writeFile("calc.go", "package gitcalc\n\nfunc Calc(a, b int) int { return a - b }\n")
	writeFile("calc_test.go", "package gitcalc\n\nimport \"testing\"\n\nfunc TestCalc(t *testing.T) {\n\tif Calc(2, 3) != 5 { t.Fatal(\"want 5\") }\n}\n")
	writeFile("subpkg/go.mod", "module example.com/subpkg\n\ngo 1.22\n")
	writeFile("subpkg/sub.go", "package subpkg\n\nfunc Double(n int) int { return n }\n")
	writeFile("subpkg/sub_test.go", "package subpkg\n\nimport \"testing\"\n\nfunc TestDouble(t *testing.T) {\n\tif Double(4) != 8 { t.Fatal(\"want 8\") }\n}\n")
	runGit(work, "add", "-A")
	runGit(work, "commit", "-m", "init main")
	runGit(work, "remote", "add", "origin", "file://"+bare)
	runGit(work, "push", "origin", "main")

	// Branch feature-mul has a distinct bug so we prove the exact branch was checked out.
	branchName = "feature-mul"
	runGit(work, "checkout", "-b", branchName)
	writeFile("calc.go", "package gitcalc\n\nfunc Calc(a, b int) int { return a + b } // feature-mul marker\n")
	writeFile("calc_test.go", "package gitcalc\n\nimport \"testing\"\n\nfunc TestCalc(t *testing.T) {\n\tif Calc(3, 4) != 12 { t.Fatal(\"want 12\") }\n}\n")
	runGit(work, "add", "-A")
	runGit(work, "commit", "-m", "feature-mul")
	branchSHA = runGit(work, "rev-parse", "HEAD")
	runGit(work, "push", "origin", branchName)

	return "file://" + bare, branchName, branchSHA
}

func TestSwarmServiceGitRepoCloneRefAndSubdir(t *testing.T) {
	bareURL, branchName, branchSHA := createLocalBareGitRepo(t)

	svc := New(Options{
		Store:       NewMemorySwarmStore(),
		TempBaseDir: t.TempDir(),
		BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return funcWorkerBackend{fn: func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				if data, err := os.ReadFile(filepath.Join(task.WorkDir, "calc.go")); err == nil && strings.Contains(string(data), "feature-mul marker") {
					fixed := "package gitcalc\n\nfunc Calc(a, b int) int { return a * b } // feature-mul marker\n"
					if err := os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(fixed), 0o644); err != nil {
						return orchestrator.WorkerResult{}, err
					}
					return orchestrator.WorkerResult{
						Summary:      "fixed feature-mul Calc",
						Tokens:       100_000,
						PromptTokens: 80_000,
						OutputTokens: 20_000,
					}, nil
				}
				if _, err := os.Stat(filepath.Join(task.WorkDir, "sub.go")); err == nil {
					fixed := "package subpkg\n\nfunc Double(n int) int { return n * 2 }\n"
					if err := os.WriteFile(filepath.Join(task.WorkDir, "sub.go"), []byte(fixed), 0o644); err != nil {
						return orchestrator.WorkerResult{}, err
					}
					return orchestrator.WorkerResult{
						Summary:      "fixed subpkg Double",
						Tokens:       50_000,
						PromptTokens: 40_000,
						OutputTokens: 10_000,
					}, nil
				}
				return orchestrator.WorkerResult{}, errors.New("unexpected cloned workspace contents")
			}}, nil, nil
		},
	})
	cl := startTestSwarmGRPCServer(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	drainStream := func(id string) {
		st, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: id})
		if err != nil {
			t.Fatalf("StreamSwarmEvents %s: %v", id, err)
		}
		for {
			_, err := st.Recv()
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				t.Fatalf("Recv %s: %v", id, err)
			}
		}
	}

	// 1. Clone specific branch via file:// URL (no inline Files, no WorkspaceName).
	withTW := false
	withSA := false
	sw, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:              "swarm-git-branch",
		Prompt:          "Fix Calc in feature-mul branch",
		Mode:            "single",
		Model:           "gemini-3-flash-preview",
		GitRepo:         bareURL,
		GitRef:          branchName,
		WithTestWriter:  &withTW,
		WithSpecAuditor: &withSA,
	})
	if err != nil {
		t.Fatalf("CreateSwarm git branch: %v", err)
	}
	drainStream(sw.GetId())

	got, err := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: sw.GetId()})
	if err != nil {
		t.Fatalf("GetSwarm: %v", err)
	}
	if got.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED {
		t.Fatalf("state = %v (err=%q), want SUCCEEDED", got.GetState(), got.GetError())
	}
	if got.GetGitRepo() != bareURL || got.GetGitRef() != branchName {
		t.Fatalf("unexpected git metadata: repo=%q ref=%q", got.GetGitRepo(), got.GetGitRef())
	}
	if got.GetEstimatedCostUsd() <= 0 {
		t.Fatalf("expected positive EstimatedCostUsd, got %f", got.GetEstimatedCostUsd())
	}
	diffResp, err := cl.GetSwarmDiff(ctx, &v1alpha1.GetSwarmDiffRequest{Id: sw.GetId()})
	if err != nil {
		t.Fatalf("GetSwarmDiff: %v", err)
	}
	if !strings.Contains(diffResp.GetDiff(), "+func Calc(a, b int) int { return a * b }") {
		t.Fatalf("unexpected git-repo diff:\n%s", diffResp.GetDiff())
	}
	if diffResp.GetEstimatedCostUsd() != got.GetEstimatedCostUsd() {
		t.Fatalf("GetSwarmDiff cost %.6f != GetSwarm cost %.6f", diffResp.GetEstimatedCostUsd(), got.GetEstimatedCostUsd())
	}

	// 2. Clone by explicit commit SHA.
	swSHA, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:              "swarm-git-sha",
		Prompt:          "Fix Calc at explicit SHA",
		Mode:            "single",
		Model:           "gemini-3-flash-preview",
		GitRepo:         bareURL,
		GitRef:          branchSHA,
		WithTestWriter:  &withTW,
		WithSpecAuditor: &withSA,
	})
	if err != nil {
		t.Fatalf("CreateSwarm git sha: %v", err)
	}
	drainStream(swSHA.GetId())
	gotSHA, err := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: swSHA.GetId()})
	if err != nil || gotSHA.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED {
		t.Fatalf("git sha swarm failed: state=%v err=%q rpcErr=%v", gotSHA.GetState(), gotSHA.GetError(), err)
	}

	// 3. Clone with git_subdir targeting subpkg/.
	swSub, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:              "swarm-git-subdir",
		Prompt:          "Fix Double in subpkg",
		Mode:            "single",
		Model:           "gemini-3-flash-preview",
		GitRepo:         bareURL,
		GitRef:          "main",
		GitSubdir:       "subpkg",
		WithTestWriter:  &withTW,
		WithSpecAuditor: &withSA,
	})
	if err != nil {
		t.Fatalf("CreateSwarm git subdir: %v", err)
	}
	drainStream(swSub.GetId())
	diffSub, err := cl.GetSwarmDiff(ctx, &v1alpha1.GetSwarmDiffRequest{Id: swSub.GetId()})
	if err != nil {
		t.Fatalf("GetSwarmDiff subdir: %v", err)
	}
	if diffSub.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED || !strings.Contains(diffSub.GetDiff(), "+func Double(n int) int { return n * 2 }") {
		t.Fatalf("unexpected subdir diff/state: state=%v err=%q diff=%s", diffSub.GetState(), diffSub.GetError(), diffSub.GetDiff())
	}
}

func TestSwarmServiceBudgetUSDHardCapBlocksRetries(t *testing.T) {
	var calls atomic.Int32
	svc := New(Options{
		Store:       NewMemorySwarmStore(),
		TempBaseDir: t.TempDir(),
		BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return funcWorkerBackend{fn: func(_ context.Context, _ orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				calls.Add(1)
				// On gemini-pro-latest: 100k output tokens = $1.00 (> $0.50 cap).
				return orchestrator.WorkerResult{
					Summary:      "expensive attempt",
					Tokens:       100_000,
					OutputTokens: 100_000,
				}, errors.New("retryable error")
			}}, nil, nil
		},
	})
	cl := startTestSwarmGRPCServer(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	withTW := false
	withSA := false
	retries := int32(3)
	sw, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:              "swarm-budget-usd-1",
		Prompt:          "Fix bug",
		Mode:            "single",
		Model:           "gemini-pro-latest",
		BudgetUsd:       0.50,
		MaxRetries:      &retries,
		Files:           sampleGoFiles(),
		WithTestWriter:  &withTW,
		WithSpecAuditor: &withSA,
	})
	if err != nil {
		t.Fatalf("CreateSwarm: %v", err)
	}

	st, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: sw.GetId()})
	if err != nil {
		t.Fatalf("StreamSwarmEvents: %v", err)
	}
	sawUSDBudgetEvent := false
	for {
		ev, err := st.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		if ev.GetKind() == "budget" && strings.Contains(ev.GetMessage(), "USD budget exceeded") {
			sawUSDBudgetEvent = true
		}
	}
	if !sawUSDBudgetEvent {
		t.Fatal("expected budget event mentioning USD budget exceeded")
	}
	got, err := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: sw.GetId()})
	if err != nil {
		t.Fatalf("GetSwarm: %v", err)
	}
	if got.GetState() != v1alpha1.SwarmState_SWARM_STATE_FAILED {
		t.Fatalf("state = %v, want FAILED", got.GetState())
	}
	if got.GetEstimatedCostUsd() < 0.99 {
		t.Fatalf("EstimatedCostUsd = %.4f, want >= 1.00", got.GetEstimatedCostUsd())
	}
	if calls.Load() != 1 {
		t.Fatalf("worker calls = %d, want 1 (USD cap must stop retries)", calls.Load())
	}
}

func TestSwarmServiceLiveOracleCompactEventAndToggle(t *testing.T) {
	router := mcp.NewSwarmBoardRouter(mcp.SwarmBoardRouterOptions{})
	defer router.Close()

	specSrc := "package demo\nimport \"testing\"\n// HUGE_ORACLE_BODY_SHOULD_NOT_FLOOD_EVENTS\nfunc TestSpec_Add(t *testing.T) { if Add(2, 3) != 5 { t.Fatal(\"bad\") } }\n"
	chaosSrc := "package demo\nimport \"testing\"\nfunc TestChaos_Add(t *testing.T) { if Add(0, 0) != 0 { t.Fatal(\"bad\") } }\n"

	svc := New(Options{
		Store:       NewMemorySwarmStore(),
		TempBaseDir: t.TempDir(),
		BoardRouter: router,
		BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return funcWorkerBackend{fn: func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				switch task.WorkerID {
				case "w-test-spec":
					return orchestrator.WorkerResult{Summary: "spec", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(specSrc), 0o644)
				case "w-test-chaos":
					return orchestrator.WorkerResult{Summary: "chaos", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(chaosSrc), 0o644)
				case "b1", "b2":
					fixed := "package demo\n\nfunc Add(a, b int) int { return a + b }\n"
					return orchestrator.WorkerResult{Summary: "fixed", Tokens: 20}, os.WriteFile(filepath.Join(task.WorkDir, "math.go"), []byte(fixed), 0o644)
				default:
					return orchestrator.WorkerResult{}, nil
				}
			}}, nil, nil
		},
	})
	cl := startTestSwarmGRPCServer(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	withSA := false
	sw, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:              "swarm-live-oracle-1",
		Prompt:          "Fix Add(a, b) to return a + b.",
		Mode:            "tournament",
		Workers:         2,
		Files:           sampleGoFiles(),
		WithSpecAuditor: &withSA,
	})
	if err != nil {
		t.Fatalf("CreateSwarm: %v", err)
	}

	st, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: sw.GetId()})
	if err != nil {
		t.Fatalf("StreamSwarmEvents: %v", err)
	}
	sawCompactOracleEvent := false
	for {
		ev, err := st.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		if strings.Contains(ev.GetMessage(), "HUGE_ORACLE_BODY_SHOULD_NOT_FLOOD_EVENTS") {
			t.Fatalf("SwarmEvent must summarize live oracle artifact compactly, got raw source: %s", ev.GetMessage())
		}
		if strings.Contains(ev.GetMessage(), "published live oracle swarm_contract_spec_test.go") {
			sawCompactOracleEvent = true
		}
	}
	if !sawCompactOracleEvent {
		t.Fatal("expected compact published live oracle event in SwarmEvent stream")
	}

	// Verify full KindArtifact with metadata is still stored on the board for live workers / post-mortem inspection.
	boardResp, err := cl.GetSwarmBoard(ctx, &v1alpha1.GetSwarmBoardRequest{Id: sw.GetId(), Kind: "artifact"})
	if err != nil {
		t.Fatalf("GetSwarmBoard: %v", err)
	}
	foundSpec := false
	for _, e := range boardResp.GetEntries() {
		if e.GetMetadata()["oracle_file"] == "swarm_contract_spec_test.go" && strings.Contains(e.GetBody(), "HUGE_ORACLE_BODY_SHOULD_NOT_FLOOD_EVENTS") {
			foundSpec = true
		}
	}
	if !foundSpec {
		t.Fatalf("expected full oracle KindArtifact on GetSwarmBoard, got %+v", boardResp.GetEntries())
	}

	// Verify WithLiveOracleStream=false suppresses oracle artifact publication.
	liveOff := false
	swOff, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:                   "swarm-live-oracle-off",
		Prompt:               "Fix Add(a, b) to return a + b.",
		Mode:                 "tournament",
		Workers:              2,
		Files:                sampleGoFiles(),
		WithSpecAuditor:      &withSA,
		WithLiveOracleStream: &liveOff,
	})
	if err != nil {
		t.Fatalf("CreateSwarm off: %v", err)
	}
	stOff, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: swOff.GetId()})
	if err != nil {
		t.Fatalf("StreamSwarmEvents off: %v", err)
	}
	for {
		if _, err := stOff.Recv(); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("Recv off: %v", err)
		}
	}
	boardOff, err := cl.GetSwarmBoard(ctx, &v1alpha1.GetSwarmBoardRequest{Id: swOff.GetId(), Kind: "artifact"})
	if err != nil {
		t.Fatalf("GetSwarmBoard off: %v", err)
	}
	for _, e := range boardOff.GetEntries() {
		if e.GetMetadata()["oracle_file"] != "" {
			t.Fatalf("unexpected oracle artifact when WithLiveOracleStream=false: %+v", e)
		}
	}
}

func TestContinueSwarmEndToEndGRPC(t *testing.T) {
	tempBase := t.TempDir()
	router := mcp.NewSwarmBoardRouter(mcp.SwarmBoardRouterOptions{})
	t.Cleanup(func() { _ = router.Close() })

	starterFiles := []*v1alpha1.File{
		{Path: "go.mod", Content: "module example.com/twocalc\n\ngo 1.22\n"},
		{Path: "add.go", Content: "package twocalc\n\nfunc Add(a, b int) int { return a - b }\n"},
		{Path: "mul.go", Content: "package twocalc\n\nfunc Mul(a, b int) int { return a + b }\n"},
		{Path: "calc_test.go", Content: "package twocalc\n\nimport \"testing\"\n\nfunc TestCalc(t *testing.T) {\n\tif got := Add(2, 3); got != 5 {\n\t\tt.Fatalf(\"Add(2,3)=%d want 5\", got)\n\t}\n\tif got := Mul(3, 4); got != 12 {\n\t\tt.Fatalf(\"Mul(3,4)=%d want 12\", got)\n\t}\n}\n"},
	}

	var (
		mu           sync.Mutex
		capturedReqs = make(map[string]*v1alpha1.CreateSwarmRequest)
		childSawAdd  string
		childPrompt  string
		grandSawMul  string
	)

	svc := New(Options{
		Store:       NewMemorySwarmStore(),
		BoardRouter: router,
		TempBaseDir: tempBase,
		BackendFactory: func(_ context.Context, swarmID string, req *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			mu.Lock()
			capturedReqs[swarmID] = req
			mu.Unlock()
			return funcWorkerBackend{fn: func(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				switch swarmID {
				case "swarm-parent-1":
					switch task.WorkerID {
					case "coordinator":
						plan := `{"tasks":[{"id":"w1","files":["add.go"],"contract":"fix Add"},{"id":"w2","files":["mul.go"],"contract":"fix Mul"}]}`
						return orchestrator.WorkerResult{Summary: plan, Tokens: 40}, nil
					case "w1":
						fixedAdd := "package twocalc\n\nfunc Add(a, b int) int { return a + b }\n"
						if err := os.WriteFile(filepath.Join(task.WorkDir, "add.go"), []byte(fixedAdd), 0o644); err != nil {
							return orchestrator.WorkerResult{}, err
						}
						if task.BoardURL != "" {
							bc := mcp.NewClient(task.BoardURL, task.Token, task.WorkerID)
							_, _ = bc.Post(ctx, board.KindFinding, "@all", "add.go fixed; mul.go still uses + instead of *")
						}
						return orchestrator.WorkerResult{Summary: "fixed add.go", Tokens: 200}, nil
					default:
						return orchestrator.WorkerResult{Error: "simulated w2 failure", Tokens: 100}, errors.New("simulated w2 failure")
					}
				case "swarm-child-1":
					addBytes, err := os.ReadFile(filepath.Join(task.WorkDir, "add.go"))
					if err != nil {
						return orchestrator.WorkerResult{}, err
					}
					mu.Lock()
					childSawAdd = string(addBytes)
					childPrompt = task.Prompt
					mu.Unlock()
					fixedMul := "package twocalc\n\nfunc Mul(a, b int) int { return a * b }\n"
					if err := os.WriteFile(filepath.Join(task.WorkDir, "mul.go"), []byte(fixedMul), 0o644); err != nil {
						return orchestrator.WorkerResult{}, err
					}
					return orchestrator.WorkerResult{Summary: "fixed mul.go", Tokens: 300}, nil
				case "swarm-grandchild-1":
					mulBytes, err := os.ReadFile(filepath.Join(task.WorkDir, "mul.go"))
					if err != nil {
						return orchestrator.WorkerResult{}, err
					}
					mu.Lock()
					grandSawMul = string(mulBytes)
					mu.Unlock()
					updatedMul := "package twocalc\n\n// Mul multiplies two integers.\nfunc Mul(a, b int) int { return a * b }\n"
					if err := os.WriteFile(filepath.Join(task.WorkDir, "mul.go"), []byte(updatedMul), 0o644); err != nil {
						return orchestrator.WorkerResult{}, err
					}
					return orchestrator.WorkerResult{Summary: "documented Mul", Tokens: 150}, nil
				default:
					return orchestrator.WorkerResult{Summary: "noop", Tokens: 10}, nil
				}
			}}, nil, nil
		},
	})
	cl := startTestSwarmGRPCServer(t, svc)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	drainStream := func(id string) {
		t.Helper()
		st, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: id})
		if err != nil {
			t.Fatalf("StreamSwarmEvents(%s): %v", id, err)
		}
		for {
			_, err := st.Recv()
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				t.Fatalf("Recv(%s): %v", id, err)
			}
		}
	}

	noTW := false
	noSA := false
	zeroRetries := int32(0)
	parent, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:              "swarm-parent-1",
		Prompt:          "Fix Add in add.go and Mul in mul.go.",
		Mode:            "collab",
		Workers:         2,
		MaxRetries:      &zeroRetries,
		WithTestWriter:  &noTW,
		WithSpecAuditor: &noSA,
		Files:           starterFiles,
		VerifyCmd:       "go test ./...",
	})
	if err != nil {
		t.Fatalf("CreateSwarm parent: %v", err)
	}
	drainStream(parent.GetId())

	parentFinal, err := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: parent.GetId()})
	if err != nil {
		t.Fatalf("GetSwarm parent: %v", err)
	}
	if parentFinal.GetState() != v1alpha1.SwarmState_SWARM_STATE_FAILED {
		t.Fatalf("expected parent FAILED with partial progress, got %v", parentFinal.GetState())
	}
	parentDiffResp, err := cl.GetSwarmDiff(ctx, &v1alpha1.GetSwarmDiffRequest{Id: parent.GetId()})
	if err != nil {
		t.Fatalf("GetSwarmDiff parent: %v", err)
	}
	if !strings.Contains(parentDiffResp.GetDiff(), "a + b") || strings.Contains(parentDiffResp.GetDiff(), "a * b") {
		t.Fatalf("expected parent diff to contain only add.go fix, got:\n%s", parentDiffResp.GetDiff())
	}

	// Continue from the failed parent with follow-up prompt and overrides.
	child, err := cl.ContinueSwarm(ctx, &v1alpha1.ContinueSwarmRequest{
		ParentSwarmId:     parent.GetId(),
		Id:                "swarm-child-1",
		Prompt:            "Fix Mul in mul.go so all tests pass.",
		Mode:              "single",
		ModelAuditor:      "gemini-4-neon",
		EscalationModel:   "agy/gemini-3.1-pro-low",
		EscalationAgent:   "agy",
		BudgetUsd:         1.50,
		WallBudgetSeconds: 180,
	})
	if err != nil {
		t.Fatalf("ContinueSwarm child: %v", err)
	}
	if child.GetParentSwarmId() != parent.GetId() {
		t.Fatalf("child ParentSwarmId = %q, want %q", child.GetParentSwarmId(), parent.GetId())
	}
	drainStream(child.GetId())

	childFinal, err := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: child.GetId()})
	if err != nil {
		t.Fatalf("GetSwarm child: %v", err)
	}
	if childFinal.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED {
		t.Fatalf("child state = %v (err=%q), want SUCCEEDED", childFinal.GetState(), childFinal.GetError())
	}
	if childFinal.GetParentSwarmId() != parent.GetId() {
		t.Fatalf("persisted child ParentSwarmId = %q, want %q", childFinal.GetParentSwarmId(), parent.GetId())
	}
	if childFinal.GetBudgetUsd() != 1.50 || childFinal.GetWallBudgetSeconds() != 180 {
		t.Fatalf("expected child budget overrides (1.50 / 180s), got %.2f / %ds", childFinal.GetBudgetUsd(), childFinal.GetWallBudgetSeconds())
	}

	mu.Lock()
	gotChildAdd := childSawAdd
	gotChildPrompt := childPrompt
	gotChildReq := capturedReqs["swarm-child-1"]
	mu.Unlock()

	if !strings.Contains(gotChildAdd, "return a + b") {
		t.Fatalf("child worktree did not start with parent's applied add.go diff; got:\n%s", gotChildAdd)
	}
	for _, wantSub := range []string{
		"swarm-parent-1",
		"add.go fixed; mul.go still uses + instead of *",
		"Fix Mul in mul.go so all tests pass.",
	} {
		if !strings.Contains(gotChildPrompt, wantSub) {
			t.Fatalf("child prompt missing %q:\n%s", wantSub, gotChildPrompt)
		}
	}
	if gotChildReq.GetModelAuditor() != "gemini-4-neon" || gotChildReq.GetEscalationModel() != "agy/gemini-3.1-pro-low" || gotChildReq.GetEscalationAgent() != "agy" {
		t.Fatalf("child overrides not propagated: %+v", gotChildReq)
	}

	// Verify child diff is cumulative (orig -> child) covering BOTH add.go and mul.go.
	childDiffResp, err := cl.GetSwarmDiff(ctx, &v1alpha1.GetSwarmDiffRequest{Id: child.GetId()})
	if err != nil {
		t.Fatalf("GetSwarmDiff child: %v", err)
	}
	if !strings.Contains(childDiffResp.GetDiff(), "return a + b") || !strings.Contains(childDiffResp.GetDiff(), "return a * b") {
		t.Fatalf("expected cumulative diff (orig -> child) touching both add.go and mul.go, got:\n%s", childDiffResp.GetDiff())
	}

	// Apply cumulative diff to a clean copy of the ORIGINAL starter files and verify `go test ./...`.
	verifyDir := t.TempDir()
	if err := materializeFiles(verifyDir, starterFiles); err != nil {
		t.Fatalf("materialize verifyDir: %v", err)
	}
	applyCmd := exec.CommandContext(ctx, "git", "apply", "--whitespace=nowarn", "-")
	applyCmd.Dir = verifyDir
	applyCmd.Env = append(os.Environ(), "GIT_CEILING_DIRECTORIES="+filepath.Dir(verifyDir))
	applyCmd.Stdin = strings.NewReader(childDiffResp.GetDiff())
	if out, err := applyCmd.CombinedOutput(); err != nil {
		t.Fatalf("apply cumulative diff onto orig failed: %v\n%s", err, string(out))
	}
	testCmd := exec.CommandContext(ctx, "go", "test", "./...")
	testCmd.Dir = verifyDir
	if out, err := testCmd.CombinedOutput(); err != nil {
		t.Fatalf("go test after applying cumulative diff failed: %v\n%s", err, string(out))
	}

	// Verify parent audit trail remained completely untouched.
	parentCheck, err := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: parent.GetId()})
	if err != nil || parentCheck.GetState() != v1alpha1.SwarmState_SWARM_STATE_FAILED {
		t.Fatalf("parent state mutated: %v %v", parentCheck, err)
	}
	parentDiffAfter, err := cl.GetSwarmDiff(ctx, &v1alpha1.GetSwarmDiffRequest{Id: parent.GetId()})
	if err != nil || parentDiffAfter.GetDiff() != parentDiffResp.GetDiff() {
		t.Fatalf("parent diff mutated after continuation")
	}

	// Verify multi-hop continuation (parent -> child -> grandchild) remains cumulative from orig.
	grand, err := cl.ContinueSwarm(ctx, &v1alpha1.ContinueSwarmRequest{
		ParentSwarmId: child.GetId(),
		Id:            "swarm-grandchild-1",
		Prompt:        "Add doc comment on Mul.",
		Mode:          "single",
	})
	if err != nil {
		t.Fatalf("ContinueSwarm grandchild: %v", err)
	}
	drainStream(grand.GetId())

	mu.Lock()
	gotGrandMul := grandSawMul
	mu.Unlock()
	if !strings.Contains(gotGrandMul, "return a * b") {
		t.Fatalf("grandchild worktree missing child's mul.go fix: %s", gotGrandMul)
	}
	grandDiff, err := cl.GetSwarmDiff(ctx, &v1alpha1.GetSwarmDiffRequest{Id: grand.GetId()})
	if err != nil {
		t.Fatalf("GetSwarmDiff grandchild: %v", err)
	}
	if !strings.Contains(grandDiff.GetDiff(), "return a + b") || !strings.Contains(grandDiff.GetDiff(), "Mul multiplies two integers") {
		t.Fatalf("expected grandchild cumulative diff (orig -> grandchild), got:\n%s", grandDiff.GetDiff())
	}
}

func TestContinueSwarmRejectsRunningAndMissingParent(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var closeOnce sync.Once
	t.Cleanup(func() { closeOnce.Do(func() { close(release) }) })

	svc := New(Options{
		Store:       NewMemorySwarmStore(),
		TempBaseDir: t.TempDir(),
		BackendFactory: func(_ context.Context, swarmID string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return funcWorkerBackend{fn: func(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				if swarmID == "swarm-running-parent" {
					select {
					case <-started:
					default:
						close(started)
					}
					select {
					case <-ctx.Done():
						return orchestrator.WorkerResult{Error: ctx.Err().Error()}, ctx.Err()
					case <-release:
					}
				}
				fixed := "package calc\n\nfunc Add(a, b int) int { return a + b }\n"
				_ = os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(fixed), 0o644)
				return orchestrator.WorkerResult{Summary: "fixed", Tokens: 100}, nil
			}}, nil, nil
		},
	})
	cl := startTestSwarmGRPCServer(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Missing parent returns NotFound.
	_, err := cl.ContinueSwarm(ctx, &v1alpha1.ContinueSwarmRequest{
		ParentSwarmId: "does-not-exist",
	})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("missing parent code = %v (%v), want NotFound", status.Code(err), err)
	}

	noTW := false
	noSA := false
	_, err = cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:              "swarm-running-parent",
		Prompt:          "Fix Add",
		Mode:            "single",
		WithTestWriter:  &noTW,
		WithSpecAuditor: &noSA,
		Files:           sampleGoFiles(),
	})
	if err != nil {
		t.Fatalf("CreateSwarm: %v", err)
	}

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for running parent worker")
	}

	// Actively running parent must be rejected with FailedPrecondition.
	_, err = cl.ContinueSwarm(ctx, &v1alpha1.ContinueSwarmRequest{
		ParentSwarmId: "swarm-running-parent",
		Prompt:        "try too early",
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("running parent code = %v (%v), want FailedPrecondition", status.Code(err), err)
	}

	// Cancel parent -> now continuation MUST be accepted and succeed.
	cancelled, err := cl.CancelSwarm(ctx, &v1alpha1.CancelSwarmRequest{Id: "swarm-running-parent"})
	if err != nil {
		t.Fatalf("CancelSwarm: %v", err)
	}
	if cancelled.GetState() != v1alpha1.SwarmState_SWARM_STATE_CANCELLED {
		t.Fatalf("expected CANCELLED parent, got %v", cancelled.GetState())
	}

	cont, err := cl.ContinueSwarm(ctx, &v1alpha1.ContinueSwarmRequest{
		ParentSwarmId: "swarm-running-parent",
		Id:            "swarm-from-cancelled",
		Prompt:        "Resume after cancel and finish Add.",
	})
	if err != nil {
		t.Fatalf("ContinueSwarm after cancel: %v", err)
	}
	st, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: cont.GetId()})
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
	got, err := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: cont.GetId()})
	if err != nil || got.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED {
		t.Fatalf("expected SUCCEEDED continuation from cancelled parent, got %+v err=%v", got, err)
	}
}

func TestSwarmServiceSmartMode(t *testing.T) {
	svc := New(Options{
		Store:       NewMemorySwarmStore(),
		TempBaseDir: t.TempDir(),
		BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return funcWorkerBackend{fn: func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				fixed := "package calc\n\nfunc Add(a, b int) int { return a + b }\n"
				if err := os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(fixed), 0o644); err != nil {
					return orchestrator.WorkerResult{}, err
				}
				return orchestrator.WorkerResult{Summary: "fixed Add", Tokens: 120}, nil
			}}, nil, nil
		},
	})
	cl := startTestSwarmGRPCServer(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	sw, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
		Id:         "swarm-smart-fast",
		Prompt:     "Fix Add in calc.go.",
		Mode:       "smart",
		PreferFast: true,
		Files:      sampleGoFiles(),
	})
	if err != nil {
		t.Fatalf("CreateSwarm smart: %v", err)
	}
	st, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: sw.GetId()})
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
	got, err := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: sw.GetId()})
	if err != nil {
		t.Fatalf("GetSwarm: %v", err)
	}
	if got.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED {
		t.Fatalf("smart swarm failed: %+v", got)
	}
	if got.GetResolvedStrategy() != "single" {
		t.Fatalf("ResolvedStrategy = %q, want single", got.GetResolvedStrategy())
	}
}
