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
	"sync"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeSession struct {
	id            string
	state         v1alpha1.SessionState
	events        []*v1alpha1.Event
	execCount     int
	tokensPerTurn int64
	workDelay     time.Duration
	crashed       bool
	subs          map[chan struct{}]struct{}
}

// fakeAgentServer is a deterministic in-process AgentServiceServer simulating
// an in-sandbox uniharness instance with fault injection.
type fakeAgentServer struct {
	v1alpha1.UnimplementedAgentServiceServer

	mu         sync.Mutex
	sessions   map[string]*fakeSession
	configs    map[string]WorkerSpec
	dropNext   map[string]int // workerID -> drop after N events sent on next stream (-1 = none)
	crashNext  map[string]bool
	onTurnRecv func(workerID string, at time.Time)
	onCrash    func(workerID string)
}

func newFakeAgentServer() *fakeAgentServer {
	return &fakeAgentServer{
		sessions:  make(map[string]*fakeSession),
		configs:   make(map[string]WorkerSpec),
		dropNext:  make(map[string]int),
		crashNext: make(map[string]bool),
	}
}

func (f *fakeAgentServer) setSpec(workerID string, spec WorkerSpec) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.configs[workerID] = spec
}

func (f *fakeAgentServer) DropNextStream(workerID string, afterEvents int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dropNext[workerID] = afterEvents
}

func (f *fakeAgentServer) CrashWorker(workerID string) {
	f.mu.Lock()
	f.crashNext[workerID] = true
	if s, ok := f.sessions[workerID]; ok {
		s.crashed = true
		f.notifyLocked(s)
	}
	cb := f.onCrash
	f.mu.Unlock()
	if cb != nil {
		cb(workerID)
	}
}

func (f *fakeAgentServer) ExecCount(workerID string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s, ok := f.sessions[workerID]; ok {
		return s.execCount
	}
	return 0
}

func (f *fakeAgentServer) notifyLocked(s *fakeSession) {
	for ch := range s.subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (f *fakeAgentServer) appendEventLocked(s *fakeSession, ev *v1alpha1.Event) {
	ev.Seq = int64(len(s.events) + 1)
	if ev.Time == nil {
		ev.Time = timestamppb.Now()
	}
	s.events = append(s.events, ev)
	f.notifyLocked(s)
}

func (f *fakeAgentServer) CreateSession(_ context.Context, req *v1alpha1.CreateSessionRequest) (*v1alpha1.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := req.GetSessionId()
	if f.crashNext[id] {
		return nil, status.Error(codes.Unavailable, "worker crashed")
	}
	if _, exists := f.sessions[id]; exists {
		return nil, status.Error(codes.AlreadyExists, "session exists")
	}
	spec := f.configs[id]
	tokens := spec.TokensPerTurn
	if tokens <= 0 {
		tokens = 100
	}
	s := &fakeSession{
		id:            id,
		state:         v1alpha1.SessionState_SESSION_STATE_IDLE,
		tokensPerTurn: tokens,
		workDelay:     spec.WorkDelay,
		subs:          make(map[chan struct{}]struct{}),
	}
	f.sessions[id] = s
	return &v1alpha1.Session{Id: id, State: s.state, LastSeq: 0}, nil
}

func (f *fakeAgentServer) GetSession(_ context.Context, req *v1alpha1.GetSessionRequest) (*v1alpha1.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := req.GetSessionId()
	s, ok := f.sessions[id]
	if !ok {
		return nil, status.Error(codes.NotFound, "session not found")
	}
	if s.crashed {
		return nil, status.Error(codes.NotFound, "harness session crashed")
	}
	return &v1alpha1.Session{
		Id:      s.id,
		State:   s.state,
		LastSeq: int64(len(s.events)),
	}, nil
}

func (f *fakeAgentServer) SendEvents(_ context.Context, req *v1alpha1.SendEventsRequest) (*v1alpha1.Session, error) {
	now := time.Now()
	f.mu.Lock()
	id := req.GetSessionId()
	s, ok := f.sessions[id]
	if !ok {
		f.mu.Unlock()
		return nil, status.Error(codes.NotFound, "session not found")
	}
	if s.crashed || f.crashNext[id] {
		s.crashed = true
		f.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "worker crashed")
	}
	if s.state == v1alpha1.SessionState_SESSION_STATE_RUNNING {
		f.mu.Unlock()
		return nil, status.Error(codes.FailedPrecondition, "already running")
	}
	s.state = v1alpha1.SessionState_SESSION_STATE_RUNNING
	s.execCount++
	delay := s.workDelay
	tokens := s.tokensPerTurn
	text := req.GetInput().GetText()
	cb := f.onTurnRecv
	f.appendEventLocked(s, &v1alpha1.Event{
		Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{State: v1alpha1.SessionState_SESSION_STATE_RUNNING}},
	})
	f.appendEventLocked(s, &v1alpha1.Event{
		Type: &v1alpha1.Event_Input{Input: &v1alpha1.InputEvent{Text: text}},
	})
	f.mu.Unlock()

	if cb != nil {
		cb(id, now)
	}

	go func() {
		if delay > 0 {
			time.Sleep(delay)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if s.crashed {
			f.notifyLocked(s)
			return
		}
		f.appendEventLocked(s, &v1alpha1.Event{
			Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: fmt.Sprintf("ok:%s", text)}},
		})
		s.state = v1alpha1.SessionState_SESSION_STATE_IDLE
		f.appendEventLocked(s, &v1alpha1.Event{
			Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{
				State: v1alpha1.SessionState_SESSION_STATE_IDLE,
				Usage: &v1alpha1.Usage{TotalTokens: tokens},
			}},
		})
	}()

	return &v1alpha1.Session{Id: id, State: v1alpha1.SessionState_SESSION_STATE_RUNNING}, nil
}

func (f *fakeAgentServer) StreamEvents(req *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
	id := req.GetSessionId()
	since := req.GetSinceSeq()
	f.mu.Lock()
	s, ok := f.sessions[id]
	if !ok || s.crashed {
		f.mu.Unlock()
		return status.Error(codes.NotFound, "session not found")
	}
	dropAfter, shouldDrop := f.dropNext[id]
	if shouldDrop {
		delete(f.dropNext, id)
	}
	ch := make(chan struct{}, 1)
	s.subs[ch] = struct{}{}
	f.mu.Unlock()

	defer func() {
		f.mu.Lock()
		delete(s.subs, ch)
		f.mu.Unlock()
	}()

	sent := 0
	for {
		f.mu.Lock()
		if s.crashed {
			f.mu.Unlock()
			return status.Error(codes.Unavailable, "worker crashed mid-stream")
		}
		var batch []*v1alpha1.Event
		for _, ev := range s.events {
			if ev.Seq > since {
				batch = append(batch, ev)
			}
		}
		f.mu.Unlock()

		for _, ev := range batch {
			if shouldDrop && sent >= dropAfter {
				// Simulate a 300s proxy/router stream drop.
				return status.Error(codes.Unavailable, "simulated stream drop")
			}
			if err := stream.Send(ev); err != nil {
				return err
			}
			since = ev.Seq
			sent++
			if st := ev.GetState(); st != nil && st.State == v1alpha1.SessionState_SESSION_STATE_CLOSED {
				return nil
			}
		}

		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-ch:
		}
	}
}

func (f *fakeAgentServer) CancelSession(_ context.Context, req *v1alpha1.CancelSessionRequest) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[req.GetSessionId()]
	if !ok {
		return nil, status.Error(codes.NotFound, "session not found")
	}
	if s.state != v1alpha1.SessionState_SESSION_STATE_RUNNING {
		return nil, status.Error(codes.FailedPrecondition, "not running")
	}
	s.state = v1alpha1.SessionState_SESSION_STATE_IDLE
	f.appendEventLocked(s, &v1alpha1.Event{
		Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{
			State: v1alpha1.SessionState_SESSION_STATE_IDLE,
			Error: "canceled",
		}},
	})
	return &emptypb.Empty{}, nil
}

func (f *fakeAgentServer) DeleteSession(_ context.Context, req *v1alpha1.DeleteSessionRequest) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := req.GetSessionId()
	if s, ok := f.sessions[id]; ok {
		s.state = v1alpha1.SessionState_SESSION_STATE_CLOSED
		f.appendEventLocked(s, &v1alpha1.Event{
			Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{State: v1alpha1.SessionState_SESSION_STATE_CLOSED}},
		})
		delete(f.sessions, id)
	}
	return &emptypb.Empty{}, nil
}
