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
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/axbackend"
	"github.com/google/ax/internal/swarm/mcp"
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
	return &fakeAXServer{tasks: make(map[string]*v1alpha1.Task)}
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
	fn func(ctx context.Context, task axbackend.WorkerTask) (axbackend.WorkerResult, error)
}

func (f funcWorkerBackend) RunWorker(ctx context.Context, task axbackend.WorkerTask) (axbackend.WorkerResult, error) {
	return f.fn(ctx, task)
}

func probeCoordPost(url, token string, in, out any) (int, error) {
	raw, err := json.Marshal(in)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, err
	}
	if out != nil && resp.StatusCode < 300 && len(body) > 0 {
		if err := json.Unmarshal(body, out); err != nil {
			return resp.StatusCode, err
		}
	}
	return resp.StatusCode, nil
}

func TestRunProbeEndToEndInProcess(t *testing.T) {
	router := mcp.NewSwarmBoardRouter(mcp.SwarmBoardRouterOptions{})
	defer router.Close()

	fakeAX := newFakeAXServer()
	boardSrv := httptest.NewServer(router)
	defer boardSrv.Close()

	svc := swarmservice.New(swarmservice.Options{
		Store:              swarmservice.NewMemorySwarmStore(),
		TempBaseDir:        t.TempDir(),
		BoardRouter:        router,
		LiveBoardPublicURL: boardSrv.URL,
		BackendFactory: func(_ context.Context, swarmID string, _ *v1alpha1.CreateSwarmRequest) (axbackend.WorkerBackend, func(context.Context) error, error) {
			return funcWorkerBackend{fn: func(ctx context.Context, task axbackend.WorkerTask) (axbackend.WorkerResult, error) {
				taskName := "worker-" + swarmID + "-" + task.WorkerID
				fakeAX.addTask(taskName)
				defer fakeAX.deleteTask(taskName)

				if task.WorkerID == "coordinator" {
					switch {
					case strings.HasSuffix(swarmID, "-cancel"):
						<-ctx.Done()
						return axbackend.WorkerResult{Tokens: 200, PromptTokens: 200}, ctx.Err()
					case strings.HasSuffix(swarmID, "-budget"):
						// On gemini-3-flash-preview: 10k prompt + 5k output = $0.0045 > $0.0001 cap.
						return axbackend.WorkerResult{
							Summary:      "budget exceeded turn",
							Tokens:       15000,
							PromptTokens: 10000,
							OutputTokens: 5000,
						}, errors.New("budget cap hit")
					default:
						var sp mcp.SpawnWorkerResponse
						if code, err := probeCoordPost(task.CoordURL+"/spawn_worker", task.CoordToken, mcp.SpawnWorkerRequest{
							WorkerID: "w1",
							Role:     "builder",
							Prompt:   "implement task",
						}, &sp); err != nil || code != http.StatusOK {
							return axbackend.WorkerResult{}, errors.New("spawn_worker failed")
						}
						var wr mcp.WaitWorkersResponse
						if code, err := probeCoordPost(task.CoordURL+"/wait_workers", task.CoordToken, mcp.WaitWorkersRequest{
							WorkerIDs: []string{"w1"},
							WaitAll:   true,
							TimeoutS:  30,
						}, &wr); err != nil || code != http.StatusOK || wr.TimedOut {
							return axbackend.WorkerResult{}, errors.New("wait_workers failed")
						}
						var fin mcp.FinishSwarmResponse
						if code, err := probeCoordPost(task.CoordURL+"/finish_swarm", task.CoordToken, mcp.FinishSwarmRequest{
							WorkerID: "w1",
							Summary:  "done",
						}, &fin); err != nil || code != http.StatusOK {
							return axbackend.WorkerResult{}, errors.New("finish_swarm failed")
						}
						return axbackend.WorkerResult{Summary: "coordinator done"}, nil
					}
				}

				switch {
				case strings.HasSuffix(swarmID, "-ok1"):
					src := "package mathutil\n\nfunc Add(a, b int) int { return a + b }\nfunc Mul(a, b int) int { return a * b }\n"
					if err := os.WriteFile(filepath.Join(task.WorkDir, "mathutil.go"), []byte(src), 0o644); err != nil {
						return axbackend.WorkerResult{}, err
					}
					return axbackend.WorkerResult{
						Summary:      "implemented mathutil",
						Tokens:       1200,
						PromptTokens: 900,
						OutputTokens: 300,
					}, nil

				case strings.HasSuffix(swarmID, "-ok2"):
					src := "package strutil\n\nimport \"strings\"\n\nfunc Reverse(s string) string {\n\tr := []rune(s)\n\tfor i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {\n\t\tr[i], r[j] = r[j], r[i]\n\t}\n\treturn string(r)\n}\n\nfunc IsPalindrome(s string) bool {\n\tl := strings.ToLower(s)\n\treturn l == Reverse(l)\n}\n"
					if err := os.WriteFile(filepath.Join(task.WorkDir, "strutil.go"), []byte(src), 0o644); err != nil {
						return axbackend.WorkerResult{}, err
					}
					// Small delay so concurrent streaming and live board 401 probe overlap.
					select {
					case <-time.After(150 * time.Millisecond):
					case <-ctx.Done():
						return axbackend.WorkerResult{}, ctx.Err()
					}
					return axbackend.WorkerResult{
						Summary:      "implemented strutil",
						Tokens:       1400,
						PromptTokens: 1000,
						OutputTokens: 400,
					}, nil

				default:
					return axbackend.WorkerResult{}, nil
				}
			}}, nil, nil
		},
	})
	defer svc.Close()
	router.SetDashboardProvider(svc.DashboardProvider())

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
		agent:         "agy",
		model:         "gemini-3-flash-preview",
		budgetUSD:     0.0001,
		timeout:       30 * time.Second,
		cancelDelay:   250 * time.Millisecond,
		settleTimeout: 5 * time.Second,
		pollInterval:  100 * time.Millisecond,
		warmPoolSize:  0,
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
	if rep.OrphanedTasks != 0 {
		t.Fatalf("unexpected orphaned tasks: %d", rep.OrphanedTasks)
	}
}
