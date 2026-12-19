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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/guest"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	testBaseImage = "localhost:5001/uniharness@sha256:0000000000000000000000000000000000000000000000000000000000000001"
	testFastImage = "localhost:5001/fast-agent@sha256:0000000000000000000000000000000000000000000000000000000000000002"
)

// storeBackedTaskLifecycle wraps fakeTaskLifecycle and mirrors CreateTask /
// DeleteTask into a memory.Store so ExecSession, ForkSession, and Recover see
// pooled tasks identically to ax-server.
type storeBackedTaskLifecycle struct {
	*fakeTaskLifecycle
	st          store.Store
	createDelay time.Duration
	resumeDelay time.Duration

	createCalls        atomic.Int64
	sessionCreateCalls atomic.Int64
	warmCreateCalls    atomic.Int64
}

func newStoreBackedTaskLifecycle(st store.Store) *storeBackedTaskLifecycle {
	return &storeBackedTaskLifecycle{
		fakeTaskLifecycle: newFakeTaskLifecycle(),
		st:                st,
	}
}

func (f *storeBackedTaskLifecycle) CreateTask(ctx context.Context, req *v1alpha1.CreateTaskRequest) (*v1alpha1.Task, error) {
	f.createCalls.Add(1)
	if strings.HasPrefix(req.GetTask().GetMetadata().GetName(), warmPoolTaskPrefix) {
		f.warmCreateCalls.Add(1)
	} else {
		f.sessionCreateCalls.Add(1)
	}
	if f.createDelay > 0 {
		select {
		case <-time.After(f.createDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	t, err := f.fakeTaskLifecycle.CreateTask(ctx, req)
	if err != nil {
		return nil, err
	}
	_ = f.st.SaveTask(ctx, t)
	return t, nil
}

func (f *storeBackedTaskLifecycle) ResumeTask(ctx context.Context, req *v1alpha1.ResumeTaskRequest) (*v1alpha1.Task, error) {
	if f.resumeDelay > 0 {
		select {
		case <-time.After(f.resumeDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return f.fakeTaskLifecycle.ResumeTask(ctx, req)
}

func (f *storeBackedTaskLifecycle) DeleteTask(ctx context.Context, req *v1alpha1.DeleteTaskRequest) (*emptypb.Empty, error) {
	resp, err := f.fakeTaskLifecycle.DeleteTask(ctx, req)
	if err != nil {
		return nil, err
	}
	_ = f.st.DeleteTask(ctx, req.GetAtespace(), req.GetName())
	return resp, nil
}

func (f *storeBackedTaskLifecycle) taskCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.tasks)
}

func (f *storeBackedTaskLifecycle) snapshotTaskNames() map[string]v1alpha1.TaskState {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]v1alpha1.TaskState, len(f.tasks))
	for k := range f.tasks {
		out[k] = f.states[k]
	}
	return out
}

func TestSessionPool_DisabledCreatesZeroBackgroundTasks(t *testing.T) {
	for _, tc := range []struct {
		name      string
		poolSize  int
		fastImage string
	}{
		{name: "size_zero", poolSize: 0, fastImage: testFastImage},
		{name: "empty_fast_image", poolSize: 2, fastImage: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := memory.NewStore()
			tasks := newStoreBackedTaskLifecycle(st)
			srv := NewUniharnessServer(st, tasks, UniharnessOptions{
				Image:        testBaseImage,
				FastImage:    tc.fastImage,
				WarmPoolSize: tc.poolSize,
				DialActor: func(context.Context, string, string) (v1alpha1.AgentServiceClient, func(), error) {
					return nil, func() {}, nil
				},
			})
			time.Sleep(50 * time.Millisecond)
			if got := tasks.createCalls.Load(); got != 0 {
				srv.Close()
				t.Fatalf("expected 0 background CreateTask calls when disabled, got %d", got)
			}
			if stats := srv.WarmPoolStats(); stats.Size != 0 || stats.Ready != 0 {
				srv.Close()
				t.Fatalf("unexpected pool stats when disabled: %+v", stats)
			}
			srv.Close()
		})
	}
}

func TestSessionPool_PreWarmClaimRefillAndZeroOrphansOnClose(t *testing.T) {
	st := memory.NewStore()
	tasks := newStoreBackedTaskLifecycle(st)
	// Simulate non-trivial cold provisioning latency so a hot-path miss would
	// take >= 60ms, whereas a warm-pool claim completes in < 5ms.
	tasks.createDelay = 30 * time.Millisecond
	tasks.resumeDelay = 30 * time.Millisecond

	var (
		execMu       sync.Mutex
		execTaskName string
	)
	srv := NewUniharnessServer(st, tasks, UniharnessOptions{
		Image:                   testBaseImage,
		FastImage:               testFastImage,
		AllowExec:               true,
		IdleSuspendGrace:        -time.Second,
		DefaultSnapshotFidelity: ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		WarmPoolSize:            2,
		WarmPoolGateway:         "gemini-gw",
		DialActor: func(context.Context, string, string) (v1alpha1.AgentServiceClient, func(), error) {
			return nil, func() {}, nil
		},
		ExecActor: func(_ context.Context, _, taskName string, opts guest.ExecOptions) (int, error) {
			execMu.Lock()
			execTaskName = taskName
			execMu.Unlock()
			_, _ = opts.Stdout.Write([]byte("warm-ok"))
			return 0, nil
		},
	})

	// Wait for the pool to pre-warm 2 RUNNING fast-agent tasks.
	waitFor(t, 3*time.Second, func() bool {
		return srv.WarmPoolStats().Ready == 2
	}, "warm pool to pre-warm 2 tasks")
	prewarmed := tasks.snapshotTaskNames()
	if len(prewarmed) != 2 {
		srv.Close()
		t.Fatalf("expected 2 pre-warmed tasks, got %d (%v)", len(prewarmed), prewarmed)
	}
	for k, state := range prewarmed {
		if !strings.HasPrefix(k, "default/"+warmPoolTaskPrefix) {
			srv.Close()
			t.Fatalf("unexpected pre-warmed task name %q", k)
		}
		if state != v1alpha1.TaskState_TASK_STATE_RUNNING {
			srv.Close()
			t.Fatalf("expected pre-warmed task %q to be RUNNING, got %v", k, state)
		}
	}

	// Claim 1 actor via CreateSession on the hot path: must take < 5ms with
	// 0 synchronous CreateTask calls for the session (only async warm refill).
	// Warm one-time process-wide protobuf/json reflection tables before timing
	// so -race standalone runs measure actual claim latency rather than first-call init.
	_, _ = json.Marshal(harnessState{})
	_ = proto.Clone(&v1alpha1.Session{})
	ctx := context.Background()
	start := time.Now()
	sess, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Agent:   "fast",
		Gateway: &v1alpha1.GatewayRef{Name: "gemini-gw"},
	})
	claimDur := time.Since(start)
	if err != nil {
		srv.Close()
		t.Fatalf("CreateSession warm claim: %v", err)
	}
	t.Logf("SessionPool hot-path CreateSession claim latency: %s (hits=%d)", claimDur, srv.WarmPoolStats().Hits)
	if claimDur >= 5*time.Millisecond {
		srv.Close()
		t.Fatalf("warm-pool claim latency = %s, want < 5ms", claimDur)
	}
	if got := tasks.sessionCreateCalls.Load(); got != 0 {
		srv.Close()
		t.Fatalf("expected 0 session CreateTask calls on hot path, got %d", got)
	}
	if srv.WarmPoolStats().Hits != 1 {
		srv.Close()
		t.Fatalf("WarmPoolStats().Hits = %d, want 1", srv.WarmPoolStats().Hits)
	}

	// Verify the session was bound directly to one of the 2 pre-warmed tasks
	// and ExecSession runs with 0 additional ResumeTask calls.
	rec, err := st.GetSession(ctx, v1alpha1.DefaultAtespace, sess.GetId())
	if err != nil {
		srv.Close()
		t.Fatalf("GetSession: %v", err)
	}
	hs, err := srv.loadState(ctx, rec)
	if err != nil {
		srv.Close()
		t.Fatalf("loadState: %v", err)
	}
	claimedKey := "default/" + hs.TaskName
	if _, ok := prewarmed[claimedKey]; !ok {
		srv.Close()
		t.Fatalf("session bound to %q, expected one of pre-warmed %v", claimedKey, prewarmed)
	}

	tasks.mu.Lock()
	resumesBeforeExec := tasks.resumed[claimedKey]
	tasks.mu.Unlock()
	execResp, err := srv.ExecSession(ctx, &v1alpha1.ExecSessionRequest{
		SessionId: sess.GetId(),
		Command:   []string{"echo", "hi"},
	})
	if err != nil {
		srv.Close()
		t.Fatalf("ExecSession on claimed warm task: %v", err)
	}
	if execResp.GetExitCode() != 0 || string(execResp.GetStdout()) != "warm-ok" {
		srv.Close()
		t.Fatalf("unexpected ExecSession resp: %+v", execResp)
	}
	execMu.Lock()
	gotExecTask := execTaskName
	execMu.Unlock()
	if gotExecTask != hs.TaskName {
		srv.Close()
		t.Fatalf("ExecActor task = %q, want %q", gotExecTask, hs.TaskName)
	}
	tasks.mu.Lock()
	resumesAfterExec := tasks.resumed[claimedKey]
	tasks.mu.Unlock()
	if resumesAfterExec != resumesBeforeExec {
		srv.Close()
		t.Fatalf("expected 0 extra ResumeTask calls on already-RUNNING warm actor, got %d -> %d", resumesBeforeExec, resumesAfterExec)
	}

	// Wait for background async refill to bring Ready back to 2 (3 total provisioned).
	waitFor(t, 3*time.Second, func() bool {
		stats := srv.WarmPoolStats()
		return stats.Ready == 2 && stats.Provisioned >= 3
	}, "warm pool async refill to Ready==2")
	if got := tasks.createCalls.Load(); got != 3 {
		srv.Close()
		t.Fatalf("expected 3 total CreateTask calls after 1 claim + refill, got %d", got)
	}

	// Delete the claimed session -> its pooled task must be deleted cleanly.
	if _, err := srv.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{SessionId: sess.GetId()}); err != nil {
		srv.Close()
		t.Fatalf("DeleteSession: %v", err)
	}
	if tasks.taskCount() != 2 {
		srv.Close()
		t.Fatalf("expected 2 remaining standby tasks after deleting claimed session, got %d", tasks.taskCount())
	}

	// Close must delete ALL unused standby tasks (0 orphans).
	srv.Close()
	if rem := tasks.taskCount(); rem != 0 {
		t.Fatalf("expected 0 orphan tasks after Close(), got %d (%v)", rem, tasks.snapshotTaskNames())
	}
}

func TestSessionPool_BypassNonMatchingAndReturnOnDuplicateSessionID(t *testing.T) {
	st := memory.NewStore()
	tasks := newStoreBackedTaskLifecycle(st)
	srv := NewUniharnessServer(st, tasks, UniharnessOptions{
		Image:           testBaseImage,
		FastImage:       testFastImage,
		WarmPoolSize:    2,
		WarmPoolGateway: "gemini-gw",
		DialActor: func(context.Context, string, string) (v1alpha1.AgentServiceClient, func(), error) {
			return nil, func() {}, nil
		},
	})
	defer srv.Close()

	waitFor(t, 2*time.Second, func() bool {
		return srv.WarmPoolStats().Ready == 2
	}, "warm pool to reach Ready==2")
	ctx := context.Background()

	// Non-matching requests must bypass the pool without touching standby actors.
	nonMatching := []*v1alpha1.CreateSessionRequest{
		{Agent: "fast", Gateway: &v1alpha1.GatewayRef{Name: "other-gw"}},
		{Agent: "fast", Gateway: &v1alpha1.GatewayRef{Name: "gemini-gw"}, SourceTag: "tag-1"},
		{Agent: "fast", Gateway: &v1alpha1.GatewayRef{Name: "gemini-gw"}, Workspace: &v1alpha1.WorkspaceRef{Name: "ws-1"}},
		{Agent: "agy", Gateway: &v1alpha1.GatewayRef{Name: "gemini-gw"}},
		{Agent: "fast", Gateway: &v1alpha1.GatewayRef{Name: "gemini-gw"}, Env: []*v1alpha1.EnvVar{{Name: "FOO", Value: "1"}}},
	}
	for i, req := range nonMatching {
		sess, err := srv.CreateSession(ctx, req)
		if err != nil {
			t.Fatalf("non-matching case %d CreateSession: %v", i, err)
		}
		if _, err := srv.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{SessionId: sess.GetId()}); err != nil {
			t.Fatalf("non-matching case %d DeleteSession: %v", i, err)
		}
	}
	if stats := srv.WarmPoolStats(); stats.Hits != 0 || stats.Ready != 2 {
		t.Fatalf("expected non-matching requests to bypass pool, got stats=%+v", stats)
	}

	// Duplicate session_id must return the claimed standby actor back to the pool.
	fixedID := uuid.NewString()
	first, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		SessionId: fixedID,
		Agent:     "fast",
		Gateway:   &v1alpha1.GatewayRef{Name: "gemini-gw"},
	})
	if err != nil {
		t.Fatalf("first CreateSession: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return srv.WarmPoolStats().Ready == 2
	}, "warm pool to reach Ready==2")
	if _, err := srv.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		SessionId: fixedID,
		Agent:     "fast",
		Gateway:   &v1alpha1.GatewayRef{Name: "gemini-gw"},
	}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("duplicate session_id code = %v, want AlreadyExists", status.Code(err))
	}
	if _, err := srv.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{SessionId: first.GetId()}); err != nil {
		t.Fatalf("DeleteSession first: %v", err)
	}
	srv.Close()
	if rem := tasks.taskCount(); rem != 0 {
		t.Fatalf("expected 0 orphan tasks after duplicate error + Close, got %d", rem)
	}
}

func TestSessionPool_RecoverCleansOrphanedWarmTasksOnly(t *testing.T) {
	st := memory.NewStore()
	tasks := newStoreBackedTaskLifecycle(st)
	ctx := context.Background()

	// Seed an orphaned warm-fast task from a previous crashed server process.
	orphanName := warmPoolTaskPrefix + uuid.NewString()
	_, err := tasks.CreateTask(ctx, &v1alpha1.CreateTaskRequest{
		Task: &v1alpha1.Task{
			ApiVersion: v1alpha1.APIVersion,
			Kind:       v1alpha1.KindTask,
			Metadata:   &v1alpha1.ObjectMeta{Name: orphanName, Atespace: v1alpha1.DefaultAtespace},
			Spec:       &v1alpha1.TaskSpec{Debug: true},
		},
	})
	if err != nil {
		t.Fatalf("seed orphan task: %v", err)
	}

	srv := NewUniharnessServer(st, tasks, UniharnessOptions{
		Image:           testBaseImage,
		FastImage:       testFastImage,
		WarmPoolSize:    1,
		WarmPoolGateway: "gemini-gw",
		DialActor: func(context.Context, string, string) (v1alpha1.AgentServiceClient, func(), error) {
			return nil, func() {}, nil
		},
	})
	waitFor(t, 2*time.Second, func() bool {
		return srv.WarmPoolStats().Ready == 1
	}, "warm pool to reach Ready==1")

	if err := srv.Recover(ctx); err != nil {
		srv.Close()
		t.Fatalf("Recover: %v", err)
	}
	snap := tasks.snapshotTaskNames()
	if _, stillThere := snap["default/"+orphanName]; stillThere {
		srv.Close()
		t.Fatalf("expected Recover to delete orphaned warm task %q", orphanName)
	}
	if len(snap) != 1 || srv.WarmPoolStats().Ready != 1 {
		srv.Close()
		t.Fatalf("expected Recover to preserve current server's own warm task, got snap=%v stats=%+v", snap, srv.WarmPoolStats())
	}
	srv.Close()
	if rem := tasks.taskCount(); rem != 0 {
		t.Fatalf("expected 0 tasks after Close, got %d", rem)
	}
}
