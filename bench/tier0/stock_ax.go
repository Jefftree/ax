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

package tier0

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/defaultagent"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	testUniharnessImage = "example.com/uniharness@sha256:0000000000000000000000000000000000000000000000000000000000000000"
	testRunnerImage     = "example.com/runner@sha256:1111111111111111111111111111111111111111111111111111111111111111"
)

// StockAXRunner wraps stock AX (substratetest + TaskManager + server.Server +
// defaultagent.UniharnessServer) with minimal client-side coordination guards
// for invariants not yet native to AgentService.
type StockAXRunner struct {
	sub      *substratetest.Server
	store    *memory.MemoryStore
	axSrv    *server.Server
	agentSrv *defaultagent.UniharnessServer
	fake     *fakeAgentServer
	grpcSrv  *grpc.Server
	fakeAddr string

	mu         sync.Mutex
	closeOnce  sync.Once
	seenKeys   map[string]struct{}
	lastSeq    map[string]int64
	budgetMax  int64
	tokensUsed int64
	repoVer    int64
	repoFiles  map[string]string
}

// NewStockAXRunner constructs an isolated in-process stock AX runner.
func NewStockAXRunner(tb testing.TB) *StockAXRunner {
	tb.Helper()
	sub := substratetest.NewServer(tb)
	st := memory.NewStore()
	tm := controller.NewTaskManager(sub.Client())
	tm.RunnerVolumeImage = testRunnerImage
	axSrv := server.NewServer(st, tm)

	fake := newFakeAgentServer()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listen fake agent: %v", err)
	}
	gs := grpc.NewServer()
	v1alpha1.RegisterAgentServiceServer(gs, fake)
	go func() { _ = gs.Serve(lis) }()

	r := &StockAXRunner{
		sub:       sub,
		store:     st,
		axSrv:     axSrv,
		fake:      fake,
		grpcSrv:   gs,
		fakeAddr:  lis.Addr().String(),
		seenKeys:  make(map[string]struct{}),
		lastSeq:   make(map[string]int64),
		repoFiles: make(map[string]string),
	}

	fake.onCrash = func(workerID string) {
		taskName := defaultagent.SessionTaskName(workerID)
		if actor, ok := sub.Actor(v1alpha1.DefaultAtespace, taskName); ok {
			actor.Status = &ateapipb.ActorStatus{State: ateapipb.ActorState_ACTOR_STATE_CRASHED}
			sub.SetActor(actor)
		}
	}

	agentSrv := defaultagent.NewUniharnessServer(st, axSrv, defaultagent.UniharnessOptions{
		Image:          testUniharnessImage,
		StartupTimeout: 5 * time.Second,
		PollInterval:   5 * time.Millisecond,
		DialActor: func(_ context.Context, _, _ string) (v1alpha1.AgentServiceClient, func(), error) {
			conn, err := grpc.NewClient(r.fakeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return nil, nil, err
			}
			return v1alpha1.NewAgentServiceClient(conn), func() { _ = conn.Close() }, nil
		},
	})
	r.agentSrv = agentSrv
	return r
}

func (r *StockAXRunner) Name() string { return "stock-ax" }

func (r *StockAXRunner) Capabilities() NativeCapabilities {
	return NativeCapabilities{
		ServerSideIdempotency: false,
		ServerSideBudget:      false,
		ServerSideQueue:       false,
		SnapshotFork:          false,
		WorkspaceAttach:       false,
		ConnectionPooling:     false,
	}
}

func (r *StockAXRunner) Faults() FaultInjector { return r.fake }

func (r *StockAXRunner) Spawn(ctx context.Context, spec WorkerSpec) (WorkerHandle, error) {
	sess, err := r.agentSrv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Agent: "claude",
	})
	if err != nil {
		return WorkerHandle{}, err
	}
	r.fake.setSpec(sess.Id, spec)
	return WorkerHandle{ID: sess.Id, Name: spec.Name}, nil
}

func (r *StockAXRunner) Send(ctx context.Context, workerID string, msg Message) error {
	r.mu.Lock()
	if msg.IdempotencyKey != "" {
		k := workerID + ":" + msg.IdempotencyKey
		if _, dup := r.seenKeys[k]; dup {
			r.mu.Unlock()
			return nil
		}
		r.seenKeys[k] = struct{}{}
	}
	cost := msg.EstimatedTokens
	if cost <= 0 {
		cost = 100
	}
	if r.budgetMax > 0 && r.tokensUsed+cost > r.budgetMax {
		r.mu.Unlock()
		return ErrBudgetExceeded
	}
	if r.budgetMax > 0 {
		r.tokensUsed += cost
	}
	r.mu.Unlock()

	sess, err := r.agentSrv.SendEvents(ctx, &v1alpha1.SendEventsRequest{
		SessionId: workerID,
		Event:     &v1alpha1.SendEventsRequest_Input{Input: &v1alpha1.InputEvent{Text: msg.Text}},
	})
	if err != nil {
		if r.budgetMax > 0 {
			r.mu.Lock()
			r.tokensUsed -= cost
			r.mu.Unlock()
		}
		return err
	}
	r.mu.Lock()
	r.lastSeq[workerID] = sess.LastSeq
	r.mu.Unlock()
	return nil
}

func (r *StockAXRunner) WaitIdle(ctx context.Context, workerID string) (TurnResult, error) {
	r.mu.Lock()
	since := r.lastSeq[workerID]
	r.mu.Unlock()

	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	for {
		sess, err := r.agentSrv.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: workerID})
		if err != nil {
			return TurnResult{}, err
		}
		if sess.State == v1alpha1.SessionState_SESSION_STATE_IDLE {
			events, err := r.store.ListSessionEvents(ctx, v1alpha1.DefaultAtespace, workerID, since)
			if err != nil {
				return TurnResult{}, err
			}
			var res TurnResult
			for _, ev := range events {
				if out := ev.GetOutput(); out != nil {
					res.Output += out.GetText()
				}
				if st := ev.GetState(); st != nil && st.State == v1alpha1.SessionState_SESSION_STATE_IDLE {
					res.Err = st.GetError()
					if u := st.GetUsage(); u != nil {
						res.TokensUsed += u.GetTotalTokens()
					}
				}
			}
			r.mu.Lock()
			r.lastSeq[workerID] = sess.LastSeq
			if r.budgetMax == 0 {
				r.tokensUsed += res.TokensUsed
			}
			r.mu.Unlock()
			return res, nil
		}
		select {
		case <-ctx.Done():
			return TurnResult{}, fmt.Errorf("waiting for worker %s idle: %w", workerID, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (r *StockAXRunner) Delete(ctx context.Context, workerID string) error {
	_, err := r.agentSrv.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{SessionId: workerID})
	return err
}

func (r *StockAXRunner) RepoVersion() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.repoVer
}

func (r *StockAXRunner) CommitPatch(_ context.Context, _ string, patch Patch) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if patch.BaseVersion != r.repoVer {
		return r.repoVer, ErrConflict
	}
	r.repoVer++
	r.repoFiles[patch.File] = patch.Content
	return r.repoVer, nil
}

func (r *StockAXRunner) SetBudget(maxTokens int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.budgetMax = maxTokens
	r.tokensUsed = 0
}

func (r *StockAXRunner) TokensUsed() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tokensUsed
}

func (r *StockAXRunner) ActiveActors(ctx context.Context) (int, error) {
	actors, err := r.sub.Client().ListActors(ctx, "")
	if err != nil {
		return 0, err
	}
	return len(actors), nil
}

func (r *StockAXRunner) Close() {
	r.closeOnce.Do(func() {
		r.agentSrv.Close()
		r.grpcSrv.Stop()
	})
}
