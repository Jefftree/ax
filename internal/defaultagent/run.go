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
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type queuedInput struct {
	Text            string                  `json:"text"`
	PermissionMode  v1alpha1.PermissionMode `json:"permission_mode,omitempty"`
	IdempotencyKey  string                  `json:"idempotency_key,omitempty"`
	EstimatedTokens int64                   `json:"estimated_tokens,omitempty"`
}

// harnessState lives in the store's private session state. Seq belongs to the
// sandbox, whose event log can diverge from AX's log after an interruption.
type harnessState struct {
	Model               string           `json:"Model,omitempty"`
	Agent               string           `json:"Agent,omitempty"`
	TaskName            string           `json:"TaskName,omitempty"`
	Seq                 int64            `json:"Seq,omitempty"`
	Compaction          bool             `json:"Compaction,omitempty"`
	Interrupted         bool             `json:"Interrupted,omitempty"`
	Run                 int64            `json:"Run,omitempty"`
	IdleSuspendSeconds  *int32           `json:"IdleSuspendSeconds,omitempty"`
	TTLSeconds          int32            `json:"TTLSeconds,omitempty"`
	BudgetTokens        int64            `json:"BudgetTokens,omitempty"`
	UsedTokens          int64            `json:"UsedTokens,omitempty"`
	ReservedTokens      int64            `json:"ReservedTokens,omitempty"`
	CurrentTurnReserved int64            `json:"CurrentTurnReserved,omitempty"`
	SeenKeys            map[string]int64 `json:"SeenKeys,omitempty"`
	Queue               []queuedInput    `json:"Queue,omitempty"`
}

func (s *UniharnessServer) loadState(ctx context.Context, rec *store.SessionRecord) (harnessState, error) {
	data, err := s.store.GetSessionState(ctx, rec.Session.Atespace, rec.Session.Id)
	if err != nil {
		return harnessState{}, err
	}
	if len(data) == 0 {
		// Older sessions mirrored the harness log one-for-one.
		return harnessState{Seq: rec.LastSeq}, nil
	}
	var state harnessState
	err = json.Unmarshal(data, &state)
	return state, err
}

func taskNameForState(sessionID string, state harnessState) string {
	if state.TaskName != "" {
		return state.TaskName
	}
	return SessionTaskName(sessionID)
}

func (s *UniharnessServer) ensureTaskRunning(ctx context.Context, space, name string, state harnessState) error {
	if s.idleSuspendGraceFor(state) != 0 || state.TaskName != "" {
		if task, err := s.tasks.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: space, Name: name}); err == nil &&
			task.GetStatus().GetState() == v1alpha1.TaskState_TASK_STATE_RUNNING {
			return nil
		}
	}
	_, err := s.tasks.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: space, Name: name})
	return err
}

// sendOrEnqueue handles SendEvents with server-side idempotency deduplication,
// reservation-based budget enforcement, and FIFO queueing when RUNNING.
func (s *UniharnessServer) sendOrEnqueue(ctx context.Context, req *v1alpha1.SendEventsRequest) (*v1alpha1.Session, error) {
	space := atespaceOrDefault(req.GetAtespace())
	id := req.GetSessionId()
	estimated := req.GetEstimatedTokens()
	if estimated < 0 {
		return nil, status.Error(codes.InvalidArgument, "estimated_tokens: must be non-negative")
	}

	// CompactSession is synchronous and holds the session lock while blocking,
	// so reject overlapping sends during compaction before waiting on the lock.
	if preRec, err := s.store.GetSession(ctx, space, id); err == nil && preRec.Session.State == v1alpha1.SessionState_SESSION_STATE_RUNNING {
		if preState, lErr := s.loadState(ctx, preRec); lErr == nil && preState.Compaction {
			return nil, status.Errorf(codes.FailedPrecondition, "session %q is currently compacting", id)
		}
	}

	unlock, err := s.locker.Lock(ctx, "Session", space, id)
	if err != nil {
		return nil, err
	}
	defer unlock()

	rec, err := s.store.GetSession(ctx, space, id)
	if errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.NotFound, "session %q not found in atespace %q", id, space)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "getting session: %v", err)
	}
	state, err := s.loadState(ctx, rec)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "loading session state: %v", err)
	}

	idemKey := req.GetIdempotencyKey()
	if idemKey != "" {
		if seq, dup := state.SeenKeys[idemKey]; dup {
			out := proto.CloneOf(rec.Session)
			out.LastSeq = seq
			out.QueuedInputs = int32(len(state.Queue))
			out.UsedTokens = state.UsedTokens
			out.BudgetTokens = state.BudgetTokens
			return out, nil
		}
	}

	if rec.Session.State == v1alpha1.SessionState_SESSION_STATE_RUNNING && state.Compaction {
		return nil, status.Errorf(codes.FailedPrecondition, "session %q is currently compacting", id)
	}
	if rec.Session.State != v1alpha1.SessionState_SESSION_STATE_IDLE && rec.Session.State != v1alpha1.SessionState_SESSION_STATE_RUNNING {
		return nil, status.Errorf(codes.FailedPrecondition, "session %q is not accepting inputs (%s)", id, rec.Session.State)
	}

	// Check per-session budget before taking the atespace reservation.
	if state.BudgetTokens > 0 {
		cur := state.UsedTokens + state.ReservedTokens
		if (estimated > 0 && cur+estimated > state.BudgetTokens) || (estimated == 0 && cur >= state.BudgetTokens) {
			return nil, status.Errorf(codes.ResourceExhausted, "session %q token budget exceeded (%d/%d)", id, cur, state.BudgetTokens)
		}
	}
	if err := s.reserveBudget(space, estimated); err != nil {
		return nil, err
	}
	releaseOnErr := true
	defer func() {
		if releaseOnErr {
			s.releaseBudget(space, estimated)
		}
	}()

	if idemKey != "" {
		if state.SeenKeys == nil {
			state.SeenKeys = make(map[string]int64)
		}
		state.SeenKeys[idemKey] = rec.LastSeq
	}
	state.ReservedTokens += estimated

	if rec.Session.State == v1alpha1.SessionState_SESSION_STATE_RUNNING {
		state.Queue = append(state.Queue, queuedInput{
			Text:            req.GetInput().GetText(),
			PermissionMode:  req.GetPermissionMode(),
			IdempotencyKey:  idemKey,
			EstimatedTokens: estimated,
		})
		data, err := json.Marshal(state)
		if err != nil {
			return nil, err
		}
		rec.Session.QueuedInputs = int32(len(state.Queue))
		rec.Session.UpdateTime = timestamppb.Now()
		if err := s.store.UpdateSession(ctx, rec, nil, data); err != nil {
			return nil, err
		}
		releaseOnErr = false
		s.notifySubscribers(space, id)
		out := proto.CloneOf(rec.Session)
		out.LastSeq = rec.LastSeq
		return out, nil
	}

	state.CurrentTurnReserved = estimated
	result, err := s.dispatchInputLocked(ctx, space, id, rec, state, req.GetInput(), req.GetPermissionMode())
	if err != nil {
		if status.Code(err) == codes.InvalidArgument || result == nil {
			// dispatchInputLocked already rolled back session state when safe;
			// releaseOnErr remains true so the atespace reservation is freed.
			return nil, err
		}
		// Transport failure after commit: watcher reconciles the turn and budget.
		releaseOnErr = false
		return nil, err
	}
	releaseOnErr = false
	return result, nil
}

// dispatchInputLocked resumes the task (if needed), persists RUNNING, sends the
// input to the harness, and starts the event watcher. Caller must hold s.locker
// for (space, id). On transport error after commit, it returns a non-nil
// session alongside the error so the caller knows a watcher now owns the turn.
func (s *UniharnessServer) dispatchInputLocked(
	ctx context.Context,
	space, id string,
	rec *store.SessionRecord,
	state harnessState,
	input *v1alpha1.InputEvent,
	permMode v1alpha1.PermissionMode,
) (*v1alpha1.Session, error) {
	s.cancelIdleTimer(space, id)
	name := taskNameForState(id, state)
	if err := s.ensureTaskRunning(ctx, space, name, state); err != nil {
		return nil, fmt.Errorf("resuming task for session %s: %w", id, err)
	}
	suspendOnError := true
	defer func() {
		if suspendOnError {
			s.scheduleIdleSuspend(space, id, rec.Version, state)
		}
	}()
	client, closeFn, err := s.dial(ctx, space, name)
	if err != nil {
		return nil, err
	}
	defer closeFn()
	remote, err := s.ensureRemoteSession(ctx, client, id, state)
	if err != nil {
		return nil, err
	}
	if remote.State == v1alpha1.SessionState_SESSION_STATE_RUNNING {
		suspendOnError = false
		return nil, status.Errorf(codes.FailedPrecondition, "session %q is already running in the harness", id)
	}

	state.Seq = remote.LastSeq
	state.Interrupted = false
	state.Run = rec.Version + 1
	state.Compaction = false
	data, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	rec.Session.State = v1alpha1.SessionState_SESSION_STATE_RUNNING
	rec.Session.QueuedInputs = int32(len(state.Queue))
	rec.Session.UsedTokens = state.UsedTokens
	rec.Session.BudgetTokens = state.BudgetTokens
	rec.Session.UpdateTime = timestamppb.Now()
	if err = s.store.UpdateSession(ctx, rec, nil, data); err != nil {
		return nil, err
	}
	s.notifySubscribers(space, id)

	seq := rec.LastSeq
	result, err := client.SendEvents(ctx, &v1alpha1.SendEventsRequest{
		SessionId:      id,
		Event:          &v1alpha1.SendEventsRequest_Input{Input: input},
		PermissionMode: permMode,
	})
	if err == nil {
		result.LastSeq = seq
		result.QueuedInputs = int32(len(state.Queue))
		result.UsedTokens = state.UsedTokens
		result.BudgetTokens = state.BudgetTokens
	}
	if status.Code(err) == codes.InvalidArgument {
		state.ReservedTokens = max(0, state.ReservedTokens-state.CurrentTurnReserved)
		state.CurrentTurnReserved = 0
		rbData, _ := json.Marshal(state)
		rec.Session.State = v1alpha1.SessionState_SESSION_STATE_IDLE
		rec.Session.UpdateTime = timestamppb.Now()
		rollback, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.startupTimeout)
		defer cancel()
		if e := s.store.UpdateSession(rollback, rec, nil, rbData); e == nil {
			s.notifySubscribers(space, id)
			return nil, err
		}
	}
	suspendOnError = false
	s.startWatcher(rec, state, nil)
	if err != nil {
		return rec.Session, err
	}
	return result, nil
}

func (s *UniharnessServer) triggerQueueDrain(space, id string) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.wg.Add(1)
	s.mu.Unlock()
	go func() {
		defer s.wg.Done()
		s.drainQueue(space, id)
	}()
}

func (s *UniharnessServer) drainQueue(space, id string) {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), s.startupTimeout+10*time.Second)
		unlock, err := s.locker.Lock(ctx, "Session", space, id)
		if err != nil {
			cancel()
			return
		}
		rec, err := s.store.GetSession(ctx, space, id)
		if err != nil {
			unlock()
			cancel()
			return
		}
		if rec.Session.State != v1alpha1.SessionState_SESSION_STATE_IDLE {
			unlock()
			cancel()
			return
		}
		state, err := s.loadState(ctx, rec)
		if err != nil || len(state.Queue) == 0 {
			ver := rec.Version
			unlock()
			cancel()
			if err == nil {
				s.scheduleIdleSuspend(space, id, ver, state)
			}
			return
		}
		item := state.Queue[0]
		state.Queue = state.Queue[1:]
		state.CurrentTurnReserved = item.EstimatedTokens
		res, dispatchErr := s.dispatchInputLocked(ctx, space, id, rec, state, &v1alpha1.InputEvent{Text: item.Text}, item.PermissionMode)
		if dispatchErr != nil && (status.Code(dispatchErr) == codes.InvalidArgument || res == nil) {
			slog.Warn("dispatching queued session input failed", "session", id, "error", dispatchErr)
			state.ReservedTokens = max(0, state.ReservedTokens-item.EstimatedTokens)
			state.CurrentTurnReserved = 0
			s.releaseBudget(space, item.EstimatedTokens)
			if data, mErr := json.Marshal(state); mErr == nil {
				rec.Session.QueuedInputs = int32(len(state.Queue))
				rec.Session.UpdateTime = timestamppb.Now()
				_ = s.store.UpdateSession(ctx, rec, nil, data)
				s.notifySubscribers(space, id)
			}
			unlock()
			cancel()
			continue
		}
		unlock()
		cancel()
		return
	}
}

// run serializes resume and dispatch with recovery and suspension for
// synchronous operations such as CompactSession.
func (s *UniharnessServer) run(ctx context.Context, space, id string, compact bool, dispatch func(v1alpha1.AgentServiceClient, int64) error) (*watcher, error) {
	rec, err := s.store.GetSession(ctx, space, id)
	if errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.NotFound, "session %q not found in atespace %q", id, space)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "getting session: %v", err)
	}
	if rec.Session.State != v1alpha1.SessionState_SESSION_STATE_IDLE {
		return nil, status.Errorf(codes.FailedPrecondition, "session %q is already running", id)
	}
	unlock, err := s.locker.Lock(ctx, "Session", space, id)
	if err != nil {
		return nil, err
	}
	defer unlock()
	current, err := s.store.GetSession(ctx, space, id)
	if err != nil {
		return nil, err
	}
	if current.Version != rec.Version {
		return nil, status.Errorf(codes.FailedPrecondition, "session %q changed while starting", id)
	}
	state, err := s.loadState(ctx, rec)
	if err != nil {
		return nil, err
	}
	s.cancelIdleTimer(space, id)
	name := taskNameForState(id, state)
	if err = s.ensureTaskRunning(ctx, space, name, state); err != nil {
		return nil, fmt.Errorf("resuming task for session %s: %w", id, err)
	}
	// Until dispatch, this call owns cleanup of the newly resumed Task.
	suspendOnError := true
	defer func() {
		if suspendOnError {
			s.scheduleIdleSuspend(space, id, rec.Version, state)
		}
	}()
	client, closeFn, err := s.dial(ctx, space, name)
	if err != nil {
		return nil, err
	}
	defer closeFn()
	remote, err := s.ensureRemoteSession(ctx, client, id, state)
	if err != nil {
		return nil, err
	}

	if remote.State == v1alpha1.SessionState_SESSION_STATE_RUNNING {
		suspendOnError = false
		return nil, status.Errorf(codes.FailedPrecondition, "session %q is already running in the harness", id)
	}

	// A restored sandbox may have emitted an IDLE for a previously interrupted
	// turn, or reverted to an older snapshot. Start at its actual log tail.
	state.Seq = remote.LastSeq
	state.Interrupted = false
	state.Run = rec.Version + 1
	state.Compaction = compact
	data, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	rec.Session.State = v1alpha1.SessionState_SESSION_STATE_RUNNING
	rec.Session.UpdateTime = timestamppb.Now()
	if err = s.store.UpdateSession(ctx, rec, nil, data); err != nil {
		return nil, err
	}
	s.notifySubscribers(space, id)

	// CompactSession is synchronous and may itself request permissions.
	// Follow its events while the RPC is pending. The session lock keeps
	// suspension from racing the RPC response.
	seq := rec.LastSeq
	var w *watcher
	dispatched := make(chan struct{})
	if compact {
		w = s.startWatcher(rec, state, dispatched)
	}
	err = dispatch(client, seq)
	close(dispatched)
	if status.Code(err) == codes.InvalidArgument {
		// A rejected operation produced no events. Release the reservation
		// before returning so the caller can correct and retry immediately.
		if w != nil {
			w.cancel()
			<-w.done
		}
		rec.Session.State = v1alpha1.SessionState_SESSION_STATE_IDLE
		rec.Session.UpdateTime = timestamppb.Now()
		rollback, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.startupTimeout)
		defer cancel()
		if e := s.store.UpdateSession(rollback, rec, nil, nil); e == nil {
			s.notifySubscribers(space, id)
			return nil, err
		}
		w = nil
	}
	// A transport failure does not tell us whether the harness accepted the
	// request. Reconcile its log even if the caller went away.
	suspendOnError = false
	if w == nil {
		w = s.startWatcher(rec, state, nil)
	}
	return w, err
}

func (s *UniharnessServer) ensureRemoteSession(ctx context.Context, client v1alpha1.AgentServiceClient, id string, state harnessState) (*v1alpha1.Session, error) {
	ctx, cancel := context.WithTimeout(ctx, s.startupTimeout)
	defer cancel()
	delay := 10 * time.Millisecond
	for {
		remote, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: id, Model: state.Model})
		if status.Code(err) == codes.AlreadyExists {
			remote, err = client.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: id})
		}
		if err == nil {
			if remote.State != v1alpha1.SessionState_SESSION_STATE_RUNNING || !state.Interrupted {
				return remote, nil
			}
			// A memory snapshot can restore the interrupted operation itself.
			// The control plane has already ended it, so stop it before reuse.
			_, err = client.CancelSession(ctx, &v1alpha1.CancelSessionRequest{SessionId: id})
			if status.Code(err) == codes.FailedPrecondition {
				err = nil
			}
		}
		if err != nil && status.Code(err) != codes.Unavailable {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-time.After(delay):
		}
		delay = min(delay*2, 200*time.Millisecond)
	}
}
