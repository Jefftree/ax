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
	"errors"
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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var errStreamDone = errors.New("stream done")

// AXSwarmH1Runner exercises UniharnessServer with all H1 native capabilities
// enabled: pooled router gRPC connections, async idle-suspend grace period,
// in-process pubsub StreamEvents wakeup, server-side idempotency, server-side
// FIFO queueing, server-side budget enforcement, workspace attach, and fork.
type AXSwarmH1Runner struct {
	sub      *substratetest.Server
	store    *memory.MemoryStore
	axSrv    *server.Server
	agentSrv *defaultagent.UniharnessServer
	fake     *fakeAgentServer
	grpcSrv  *grpc.Server

	mu        sync.Mutex
	closeOnce sync.Once
	lastSeq   map[string]int64
	repoVer   int64
	repoFiles map[string]string
}

// NewAXSwarmH1Runner constructs an isolated in-process H1 runner adapter.
func NewAXSwarmH1Runner(tb testing.TB) *AXSwarmH1Runner {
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

	r := &AXSwarmH1Runner{
		sub:       sub,
		store:     st,
		axSrv:     axSrv,
		fake:      fake,
		grpcSrv:   gs,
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

	r.agentSrv = defaultagent.NewUniharnessServer(st, axSrv, defaultagent.UniharnessOptions{
		Image:            testUniharnessImage,
		RouterURL:        "http://" + lis.Addr().String(),
		StartupTimeout:   5 * time.Second,
		PollInterval:     5 * time.Second,
		IdleSuspendGrace: 60 * time.Second,
		AllowBypass:      true,
	})
	return r
}

func (r *AXSwarmH1Runner) Name() string { return "ax-swarm-h1" }

func (r *AXSwarmH1Runner) Capabilities() NativeCapabilities {
	return NativeCapabilities{
		ServerSideIdempotency: true,
		ServerSideBudget:      true,
		ServerSideQueue:       true,
		SnapshotFork:          true,
		WorkspaceAttach:       true,
		ConnectionPooling:     true,
	}
}

func (r *AXSwarmH1Runner) Faults() FaultInjector { return r.fake }

func (r *AXSwarmH1Runner) Spawn(ctx context.Context, spec WorkerSpec) (WorkerHandle, error) {
	sess, err := r.agentSrv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Agent: "claude",
	})
	if err != nil {
		return WorkerHandle{}, err
	}
	r.fake.setSpec(sess.Id, spec)
	return WorkerHandle{ID: sess.Id, Name: spec.Name}, nil
}

func (r *AXSwarmH1Runner) Send(ctx context.Context, workerID string, msg Message) error {
	sess, err := r.agentSrv.SendEvents(ctx, &v1alpha1.SendEventsRequest{
		SessionId:       workerID,
		IdempotencyKey:  msg.IdempotencyKey,
		EstimatedTokens: msg.EstimatedTokens,
		Event:           &v1alpha1.SendEventsRequest_Input{Input: &v1alpha1.InputEvent{Text: msg.Text}},
	})
	if err != nil {
		if status.Code(err) == codes.ResourceExhausted {
			return ErrBudgetExceeded
		}
		return err
	}
	r.mu.Lock()
	if sess.LastSeq > r.lastSeq[workerID] {
		r.lastSeq[workerID] = sess.LastSeq
	}
	r.mu.Unlock()
	return nil
}

type idleStreamCollector struct {
	grpc.ServerStreamingServer[v1alpha1.Event]
	ctx     context.Context
	res     TurnResult
	lastSeq int64
}

func (c *idleStreamCollector) Context() context.Context { return c.ctx }

func (c *idleStreamCollector) Send(ev *v1alpha1.Event) error {
	if ev.GetSeq() > c.lastSeq {
		c.lastSeq = ev.GetSeq()
	}
	if out := ev.GetOutput(); out != nil {
		c.res.Output += out.GetText()
	}
	if st := ev.GetState(); st != nil && (st.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE || st.GetState() == v1alpha1.SessionState_SESSION_STATE_CLOSED) {
		c.res.Err = st.GetError()
		if u := st.GetUsage(); u != nil {
			c.res.TokensUsed += u.GetTotalTokens()
		}
		return errStreamDone
	}
	return nil
}

func (r *AXSwarmH1Runner) WaitIdle(ctx context.Context, workerID string) (TurnResult, error) {
	r.mu.Lock()
	since := r.lastSeq[workerID]
	r.mu.Unlock()

	rec, err := r.store.GetSession(ctx, v1alpha1.DefaultAtespace, workerID)
	if err != nil {
		return TurnResult{}, err
	}
	if rec.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE && rec.LastSeq <= since {
		return TurnResult{}, nil
	}

	col := &idleStreamCollector{ctx: ctx, lastSeq: since}
	err = r.agentSrv.StreamEvents(&v1alpha1.StreamEventsRequest{
		SessionId: workerID,
		SinceSeq:  since,
	}, col)
	if err != nil && !errors.Is(err, errStreamDone) {
		return TurnResult{}, fmt.Errorf("streaming events for worker %s: %w", workerID, err)
	}
	if ctx.Err() != nil && !errors.Is(err, errStreamDone) {
		return TurnResult{}, fmt.Errorf("waiting for worker %s idle: %w", workerID, ctx.Err())
	}
	r.mu.Lock()
	if col.lastSeq > r.lastSeq[workerID] {
		r.lastSeq[workerID] = col.lastSeq
	}
	r.mu.Unlock()
	return col.res, nil
}

func (r *AXSwarmH1Runner) Delete(ctx context.Context, workerID string) error {
	_, err := r.agentSrv.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{SessionId: workerID})
	return err
}

func (r *AXSwarmH1Runner) RepoVersion() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.repoVer
}

func (r *AXSwarmH1Runner) CommitPatch(_ context.Context, _ string, patch Patch) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if patch.BaseVersion != r.repoVer {
		return r.repoVer, ErrConflict
	}
	r.repoVer++
	r.repoFiles[patch.File] = patch.Content
	return r.repoVer, nil
}

func (r *AXSwarmH1Runner) SetBudget(maxTokens int64) {
	r.agentSrv.SetBudget(v1alpha1.DefaultAtespace, maxTokens)
}

func (r *AXSwarmH1Runner) TokensUsed() int64 {
	return r.agentSrv.TokensUsed(v1alpha1.DefaultAtespace)
}

func (r *AXSwarmH1Runner) ActiveActors(ctx context.Context) (int, error) {
	actors, err := r.sub.Client().ListActors(ctx, "")
	if err != nil {
		return 0, err
	}
	return len(actors), nil
}

func (r *AXSwarmH1Runner) Close() {
	r.closeOnce.Do(func() {
		r.agentSrv.Close()
		r.grpcSrv.Stop()
	})
}
