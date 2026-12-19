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
	"context"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/mcp"
	"github.com/google/ax/internal/swarm/orchestrator"
	swarmservice "github.com/google/ax/internal/swarm/service"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
)

type fakeAXServer struct {
	v1alpha1.UnimplementedAXServer
	mu    sync.Mutex
	tasks map[string]*v1alpha1.Task
}

func newFakeAXServer() *fakeAXServer {
	s := &fakeAXServer{tasks: make(map[string]*v1alpha1.Task)}
	// Seed 4 standby warm-pool tasks just like --warm-pool-size=4.
	for _, name := range []string{"warm-fast-1", "warm-fast-2", "warm-fast-3", "warm-fast-4"} {
		s.tasks[name] = &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{
				Name:     name,
				Atespace: "default",
				Labels:   map[string]string{warmPoolLabel: "true"},
			},
		}
	}
	return s
}

func (s *fakeAXServer) addTask(name string) {
	s.mu.Lock()
	s.tasks[name] = &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{
			Name:     name,
			Atespace: "default",
			Labels:   map[string]string{"ax-swarm/role": "worker"},
		},
	}
	s.mu.Unlock()
}

func (s *fakeAXServer) deleteTask(name string) {
	s.mu.Lock()
	delete(s.tasks, name)
	s.mu.Unlock()
}

func (s *fakeAXServer) ListTasks(_ context.Context, _ *v1alpha1.ListTasksRequest) (*v1alpha1.ListTasksResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*v1alpha1.Task, 0, len(s.tasks))
	for _, t := range s.tasks {
		out = append(out, t)
	}
	return &v1alpha1.ListTasksResponse{Tasks: out}, nil
}

type funcWorkerBackend struct {
	fn func(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error)
}

func (f funcWorkerBackend) RunWorker(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
	return f.fn(ctx, task)
}

func TestRunProbeEndToEndInProcess(t *testing.T) {
	router := mcp.NewSwarmBoardRouter(mcp.SwarmBoardRouterOptions{})
	defer router.Close()

	fakeAX := newFakeAXServer()

	svc := swarmservice.New(swarmservice.Options{
		Store:       swarmservice.NewMemorySwarmStore(),
		TempBaseDir: t.TempDir(),
		BoardRouter: router,
		BackendFactory: func(_ context.Context, swarmID string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
			return funcWorkerBackend{fn: func(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
				taskName := "worker-" + swarmID + "-" + task.WorkerID
				fakeAX.addTask(taskName)
				defer fakeAX.deleteTask(taskName)

				switch {
				case strings.HasSuffix(swarmID, "-ok1"):
					src := "package mathutil\n\nfunc Add(a, b int) int { return a + b }\nfunc Mul(a, b int) int { return a * b }\n"
					if err := os.WriteFile(filepath.Join(task.WorkDir, "mathutil.go"), []byte(src), 0o644); err != nil {
						return orchestrator.WorkerResult{}, err
					}
					return orchestrator.WorkerResult{
						Summary:      "implemented mathutil",
						Tokens:       1200,
						PromptTokens: 900,
						OutputTokens: 300,
					}, nil

				case strings.HasSuffix(swarmID, "-ok2"):
					src := "package strutil\n\nimport \"strings\"\n\nfunc Reverse(s string) string {\n\tr := []rune(s)\n\tfor i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {\n\t\tr[i], r[j] = r[j], r[i]\n\t}\n\treturn string(r)\n}\n\nfunc IsPalindrome(s string) bool {\n\tl := strings.ToLower(s)\n\treturn l == Reverse(l)\n}\n"
					if err := os.WriteFile(filepath.Join(task.WorkDir, "strutil.go"), []byte(src), 0o644); err != nil {
						return orchestrator.WorkerResult{}, err
					}
					// Small delay so concurrent streaming and live board 401 probe overlap.
					select {
					case <-time.After(150 * time.Millisecond):
					case <-ctx.Done():
						return orchestrator.WorkerResult{}, ctx.Err()
					}
					return orchestrator.WorkerResult{
						Summary:      "implemented strutil",
						Tokens:       1400,
						PromptTokens: 1000,
						OutputTokens: 400,
					}, nil

				case strings.HasSuffix(swarmID, "-cancel"):
					// Block until CancelSwarm cancels our context.
					<-ctx.Done()
					return orchestrator.WorkerResult{Tokens: 200, PromptTokens: 200}, ctx.Err()

				case strings.HasSuffix(swarmID, "-budget"):
					src := "package calc\n\nfunc Clamp(v, lo, hi int) int {\n\tif v < lo { return lo }\n\tif v > hi { return hi }\n\treturn v\n}\n"
					if err := os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644); err != nil {
						return orchestrator.WorkerResult{}, err
					}
					// On gemini-3-flash-preview: 10k prompt + 5k output = $0.0045 > $0.0001 cap.
					return orchestrator.WorkerResult{
						Summary:      "implemented calc",
						Tokens:       15000,
						PromptTokens: 10000,
						OutputTokens: 5000,
					}, nil

				default:
					return orchestrator.WorkerResult{}, nil
				}
			}}, nil, nil
		},
	})
	defer svc.Close()
	router.SetDashboardProvider(svc.DashboardProvider())

	boardSrv := httptest.NewServer(router)
	defer boardSrv.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gsrv := grpc.NewServer()
	v1alpha1.RegisterSwarmServiceServer(gsrv, svc)
	v1alpha1.RegisterAXServer(gsrv, fakeAX)
	go func() { _ = gsrv.Serve(ln) }()
	defer gsrv.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rep, err := runProbe(ctx, probeConfig{
		axServer:      ln.Addr().String(),
		boardURL:      boardSrv.URL,
		atespace:      "default",
		gateway:       "gemini-gw",
		agent:         "fast",
		model:         "gemini-3-flash-preview",
		budgetUSD:     0.0001,
		timeout:       30 * time.Second,
		cancelDelay:   250 * time.Millisecond,
		settleTimeout: 5 * time.Second,
		pollInterval:  100 * time.Millisecond,
		warmPoolSize:  4,
		runID:         "h24-unit-test",
	})
	if err != nil {
		t.Fatalf("runProbe returned error: %v", err)
	}
	if !rep.AllOK {
		t.Fatalf("probe AllOK=false: completed=%d cancelled=%v budget=%v dashboard=%v iso=%v orphans=%d checks=%+v errors=%v swarms=%+v",
			rep.Completed, rep.CancelledCleanly, rep.BudgetCapped, rep.DashboardOK, rep.TokenIsolationOK,
			rep.OrphanedTasks, rep.Checks, rep.Errors, rep.Swarms)
	}
	if rep.ConcurrentSwarms != 4 || rep.Completed != 2 {
		t.Fatalf("unexpected counts: concurrent=%d completed=%d", rep.ConcurrentSwarms, rep.Completed)
	}
	if !rep.Checks.LiveBoard401OK || !rep.Checks.CrossSwarm401OK {
		t.Fatalf("expected both live and cross-swarm 401 checks to pass: %+v", rep.Checks)
	}
	if rep.WarmPoolTasksBefore != 4 || rep.WarmPoolTasksAfter != 4 || rep.OrphanedTasks != 0 {
		t.Fatalf("unexpected task pool accounting: before=%d after=%d orphans=%d",
			rep.WarmPoolTasksBefore, rep.WarmPoolTasksAfter, rep.OrphanedTasks)
	}
}
