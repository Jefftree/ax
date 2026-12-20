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
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type pooledMockAgentServer struct {
	v1alpha1.UnimplementedAgentServiceServer

	mu            sync.Mutex
	createdIDs    []string
	createReqs    []*v1alpha1.CreateSessionRequest
	deletedIDs    []string
	execSessIDs   []string
	activeExec    int
	maxActiveExec int
	execHandler   func(ctx context.Context, req *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error)
}

func (m *pooledMockAgentServer) CreateSession(_ context.Context, req *v1alpha1.CreateSessionRequest) (*v1alpha1.Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := req.GetSessionId()
	if id == "" {
		id = fmt.Sprintf("sess-%d", len(m.createdIDs)+1)
	}
	m.createdIDs = append(m.createdIDs, id)
	m.createReqs = append(m.createReqs, req)
	return &v1alpha1.Session{Id: id}, nil
}

func (m *pooledMockAgentServer) DeleteSession(_ context.Context, req *v1alpha1.DeleteSessionRequest) (*emptypb.Empty, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deletedIDs = append(m.deletedIDs, req.GetSessionId())
	return &emptypb.Empty{}, nil
}

func (m *pooledMockAgentServer) ExecSession(ctx context.Context, req *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error) {
	m.mu.Lock()
	m.activeExec++
	if m.activeExec > m.maxActiveExec {
		m.maxActiveExec = m.activeExec
	}
	m.execSessIDs = append(m.execSessIDs, req.GetSessionId())
	handler := m.execHandler
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		m.activeExec--
		m.mu.Unlock()
	}()

	if handler != nil {
		return handler(ctx, req)
	}
	return &v1alpha1.ExecSessionResponse{ExitCode: 0, Stdout: []byte("ok\n")}, nil
}

func TestSandboxVerifyRunnerParallelPool(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/pool\n\ngo 1.22\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package pool\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Barrier requires 3 simultaneous ExecSession calls before releasing; would
	// deadlock immediately if SandboxVerifyRunner serialized execs.
	var arrived atomic.Int32
	allThreeIn := make(chan struct{})
	var closeBarrierOnce sync.Once

	fakeAX := &fakeInProcAXServer{}
	fakeAgent := &pooledMockAgentServer{
		execHandler: func(ctx context.Context, req *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error) {
			if arrived.Add(1) == 3 {
				closeBarrierOnce.Do(func() { close(allThreeIn) })
			}
			select {
			case <-allThreeIn:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &v1alpha1.ExecSessionResponse{
				ExitCode: 0,
				Stdout:   []byte("ok:" + req.GetSessionId() + "\n"),
			}, nil
		},
	}
	inproc, err := NewInProcClients(fakeAX, fakeAgent)
	if err != nil {
		t.Fatal(err)
	}
	defer inproc.Close()

	runner, err := NewSandboxVerifyRunner(SandboxVerifyConfig{
		AXClient:    inproc.AXClient,
		AgentClient: inproc.AgentClient,
		SwarmID:     "swarm-pool-test",
		Image:       "example.com/fast@sha256:2222222222222222222222222222222222222222222222222222222222222222",
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Launch 5 concurrent calls against a 3-slot pool: 3 run truly in parallel,
	// and the remaining 2 reuse warm slots without ever creating >3 sessions!
	const totalCalls = 5
	var wg sync.WaitGroup
	errs := make([]error, totalCalls)
	for i := 0; i < totalCalls; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, errs[idx] = runner.Run(ctx, dir, []string{"GOTOOLCHAIN=local"}, []string{"go", "test", "./..."})
		}(i)
	}
	wg.Wait()
	for i, runErr := range errs {
		if runErr != nil {
			t.Fatalf("parallel Run[%d] failed: %v", i, runErr)
		}
	}

	fakeAgent.mu.Lock()
	maxActive := fakeAgent.maxActiveExec
	createdCount := len(fakeAgent.createdIDs)
	execCount := len(fakeAgent.execSessIDs)
	fakeAgent.mu.Unlock()

	if maxActive != 3 {
		t.Fatalf("max concurrent ExecSession calls = %d, want 3 (bounded parallel pool)", maxActive)
	}
	if createdCount != 3 {
		t.Fatalf("created verifier sessions = %d, want 3 (warm slot reuse)", createdCount)
	}
	if execCount != totalCalls {
		t.Fatalf("total ExecSession calls = %d, want %d", execCount, totalCalls)
	}

	if err := runner.Close(ctx); err != nil {
		t.Fatalf("runner.Close: %v", err)
	}
	fakeAgent.mu.Lock()
	deletedCount := len(fakeAgent.deletedIDs)
	fakeAgent.mu.Unlock()
	if deletedCount != 3 {
		t.Fatalf("Close deleted %d sessions, want 3", deletedCount)
	}
}

func TestSandboxVerifyRunnerInvalidationAndNotFoundRetry(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package p\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var callNum atomic.Int32
	fakeAgent := &pooledMockAgentServer{
		execHandler: func(_ context.Context, _ *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error) {
			switch callNum.Add(1) {
			case 1:
				// First call hits NotFound -> runner invalidates dead session and retries on fresh one.
				return nil, status.Error(codes.NotFound, "session expired")
			case 2:
				return &v1alpha1.ExecSessionResponse{ExitCode: 0, Stdout: []byte("retry ok\n")}, nil
			default:
				// Third call hits DeadlineExceeded -> runner discards & deletes poisoned session.
				return nil, status.Error(codes.DeadlineExceeded, "exec hung")
			}
		},
	}
	inproc, err := NewInProcClients(nil, fakeAgent)
	if err != nil {
		t.Fatal(err)
	}
	defer inproc.Close()

	runner, err := NewSandboxVerifyRunner(SandboxVerifyConfig{
		AgentClient: inproc.AgentClient,
		SwarmID:     "swarm-inv-test",
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	out, err := runner.Run(ctx, dir, nil, []string{"go", "build", "./..."})
	if err != nil || out != "retry ok\n" {
		t.Fatalf("expected NotFound retry to succeed, out=%q err=%v", out, err)
	}

	// Next call reuses the healthy session, hits DeadlineExceeded, and deletes it on discard.
	if _, err := runner.Run(ctx, dir, nil, []string{"go", "test", "./..."}); err == nil {
		t.Fatal("expected DeadlineExceeded error")
	}

	// Close should not double-delete the already-discarded session.
	if err := runner.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	fakeAgent.mu.Lock()
	defer fakeAgent.mu.Unlock()
	if len(fakeAgent.createdIDs) != 2 {
		t.Fatalf("created sessions = %d, want 2", len(fakeAgent.createdIDs))
	}
	if len(fakeAgent.deletedIDs) != 1 || fakeAgent.deletedIDs[0] != fakeAgent.createdIDs[1] {
		t.Fatalf("expected exactly the poisoned session %q deleted once, got %v", fakeAgent.createdIDs[1], fakeAgent.deletedIDs)
	}
}

func TestSandboxVerifyRunnerZeroEgressByDefault(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "verify.py"), []byte("print('VERDICT=PASS')\n"), 0o444); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(dir, "verify.py"), 0o644) })

	fakeAX := &fakeInProcAXServer{}
	fakeAgent := &pooledMockAgentServer{}
	inproc, err := NewInProcClients(fakeAX, fakeAgent)
	if err != nil {
		t.Fatal(err)
	}
	defer inproc.Close()

	runner, err := NewSandboxVerifyRunner(SandboxVerifyConfig{
		AXClient:    inproc.AXClient,
		AgentClient: inproc.AgentClient,
		SwarmID:     "swarm-zero-egress",
		Image:       "example.com/fast@sha256:2222222222222222222222222222222222222222222222222222222222222222",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = runner.Close(context.Background()) }()

	if _, err := runner.Run(context.Background(), dir, nil, []string{"python3", "verify.py"}); err != nil {
		t.Fatalf("runner.Run: %v", err)
	}

	fakeAgent.mu.Lock()
	defer fakeAgent.mu.Unlock()
	if len(fakeAgent.createReqs) != 1 {
		t.Fatalf("createReqs = %d, want 1", len(fakeAgent.createReqs))
	}
	req := fakeAgent.createReqs[0]
	if req.GetGateway() != nil {
		t.Fatalf("verifier CreateSessionRequest unexpectedly set Gateway=%+v, want nil (zero egress)", req.GetGateway())
	}
	if req.GetLabels()["ax.io/egress"] != "none" {
		t.Fatalf("verifier labels = %v, want ax.io/egress=none", req.GetLabels())
	}
	if req.GetLabels()["ax-swarm/role"] != "verifier" {
		t.Fatalf("verifier labels = %v, want ax-swarm/role=verifier", req.GetLabels())
	}
	if len(req.GetEnv()) != 0 {
		t.Fatalf("verifier CreateSessionRequest unexpectedly injected env=%v", req.GetEnv())
	}
}
