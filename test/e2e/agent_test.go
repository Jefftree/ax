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

package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestE2E_AgentService verifies the full AgentService lifecycle backed by
// uniharness running inside a per-session AX Task in a non-default atespace:
//   - CreateSession creates a suspended backing session-<id> Task.
//   - Turn 1 Send resumes the Task, streams assistant text until IDLE, and
//     suspends the backing Task.
//   - Turn 2 Send resumes the suspended Task with --resume and durable
//     HOME=/workspace state preserved across the Substrate snapshot.
//   - CompactSession completes cleanly and does not poison Turn 3.
//   - DeleteSession publishes SESSION_STATE_CLOSED to active streams and
//     removes both the session and its backing Task.
func TestE2E_AgentService(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()

	ns := uniqueName("agent-e2e")
	gwName := uniqueName("agent-gw")
	// Register Gateway cleanup first so LIFO cleanup deletes the Session (and
	// its backing Task that binds this Gateway) before deleting the Gateway.
	env.deleteOnCleanup(t, ns, "gateway", gwName)

	if _, err := env.AXClient.CreateGateway(ctx, &v1alpha1.CreateGatewayRequest{
		Gateway: &v1alpha1.Gateway{
			ApiVersion: v1alpha1.APIVersion,
			Kind:       v1alpha1.KindGateway,
			Metadata: &v1alpha1.ObjectMeta{
				Name:     gwName,
				Atespace: ns,
			},
			Spec: &v1alpha1.GatewaySpec{
				Egress: []*ateapipb.EgressRule{
					{
						Https: &ateapipb.HttpsRule{
							Hostnames: []string{"example.com"},
						},
					},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateGateway(%s/%s): %v", ns, gwName, err)
	}

	// 1. CreateSession in a non-default atespace with the fake claude harness.
	sess, err := env.AgentClient.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Atespace: ns,
		Agent:    "claude",
		Gateway:  &v1alpha1.GatewayRef{Name: gwName},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessionID := sess.GetId()
	if sessionID == "" {
		t.Fatal("CreateSession returned empty session ID")
	}
	if sess.GetAtespace() != ns {
		t.Fatalf("CreateSession atespace = %q, want %q", sess.GetAtespace(), ns)
	}
	if sess.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE {
		t.Fatalf("CreateSession state = %v, want IDLE", sess.GetState())
	}

	taskName := "session-" + strings.ToLower(sessionID)
	t.Cleanup(func() {
		delCtx, delCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer delCancel()
		if _, err := env.AgentClient.DeleteSession(delCtx, &v1alpha1.DeleteSessionRequest{
			Atespace:  ns,
			SessionId: sessionID,
		}); err != nil && status.Code(err) != codes.NotFound {
			t.Logf("cleanup: DeleteSession(%s/%s): %v", ns, sessionID, err)
		}
	})
	assertState(t, env.getTask(t, ns, taskName), v1alpha1.TaskState_TASK_STATE_SUSPENDED)

	// 2. Turn 1: Send + StreamEvents until IDLE, verify output and Task suspend.
	turn1Out, lastSeq := sendAndWaitAgentTurn(t, ctx, ns, sessionID, "turn1-hello", 0)
	assertContains(t, "turn 1 output", turn1Out,
		"uid=1000", "home=/workspace", "resumed=false", "prev_turns=0", "prompt=turn1-hello")
	waitForTaskState(t, ctx, ns, taskName, v1alpha1.TaskState_TASK_STATE_SUSPENDED)

	// 3. Turn 2: verify suspend -> resume continuity and durable HOME=/workspace state.
	turn2Out, lastSeq := sendAndWaitAgentTurn(t, ctx, ns, sessionID, "turn2-resume", lastSeq)
	assertContains(t, "turn 2 output", turn2Out,
		"uid=1000", "home=/workspace", "resumed=true", "prev_turns=1", "prompt=turn2-resume")
	waitForTaskState(t, ctx, ns, taskName, v1alpha1.TaskState_TASK_STATE_SUSPENDED)

	// 4. CompactSession -> Turn 3: verify compaction succeeds and does not poison Turn 3.
	compactResp, err := env.AgentClient.CompactSession(ctx, &v1alpha1.CompactSessionRequest{
		Atespace:  ns,
		SessionId: sessionID,
	})
	if err != nil {
		t.Fatalf("CompactSession: %v", err)
	}
	if compactResp.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE {
		t.Fatalf("CompactSession state = %v, want IDLE", compactResp.GetState())
	}
	if compactResp.GetError() != "" {
		t.Fatalf("CompactSession returned error: %q", compactResp.GetError())
	}
	waitForTaskState(t, ctx, ns, taskName, v1alpha1.TaskState_TASK_STATE_SUSPENDED)

	turn3Out, lastSeq := sendAndWaitAgentTurn(t, ctx, ns, sessionID, "turn3-after-compact", lastSeq)
	assertContains(t, "turn 3 output", turn3Out,
		"uid=1000", "home=/workspace", "resumed=true", "prev_turns=3", "prompt=turn3-after-compact")
	waitForTaskState(t, ctx, ns, taskName, v1alpha1.TaskState_TASK_STATE_SUSPENDED)

	// 5. DeleteSession: verify active StreamEvents sees SESSION_STATE_CLOSED and
	// both the session and backing Task are deleted.
	closeCtx, closeCancel := context.WithTimeout(ctx, 30*time.Second)
	defer closeCancel()
	sinceForClose := lastSeq - 1
	if sinceForClose < 0 {
		sinceForClose = 0
	}
	closeStream, err := env.AgentClient.StreamEvents(closeCtx, &v1alpha1.StreamEventsRequest{
		Atespace:  ns,
		SessionId: sessionID,
		SinceSeq:  sinceForClose,
	})
	if err != nil {
		t.Fatalf("StreamEvents before DeleteSession: %v", err)
	}
	// Drain up to lastSeq so the server-side subscription is registered before
	// DeleteSession publishes SESSION_STATE_CLOSED.
	for {
		ev, err := closeStream.Recv()
		if err != nil {
			t.Fatalf("priming close StreamEvents: %v", err)
		}
		if ev.GetSeq() >= lastSeq {
			break
		}
	}

	closedCh := make(chan error, 1)
	go func() {
		sawClosed := false
		for {
			ev, err := closeStream.Recv()
			if errors.Is(err, io.EOF) {
				if !sawClosed {
					closedCh <- errors.New("StreamEvents reached EOF without SESSION_STATE_CLOSED")
					return
				}
				closedCh <- nil
				return
			}
			if err != nil {
				closedCh <- fmt.Errorf("StreamEvents waiting for CLOSED: %w", err)
				return
			}
			if st := ev.GetState(); st != nil && st.GetState() == v1alpha1.SessionState_SESSION_STATE_CLOSED {
				sawClosed = true
			}
		}
	}()

	if _, err := env.AgentClient.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{
		Atespace:  ns,
		SessionId: sessionID,
	}); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	if err := <-closedCh; err != nil {
		t.Fatal(err)
	}

	if _, err := env.AXClient.GetTask(ctx, &v1alpha1.GetTaskRequest{
		Atespace: ns,
		Name:     taskName,
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetTask(%s/%s) after DeleteSession = %v, want NotFound", ns, taskName, err)
	}
	if _, err := env.AgentClient.GetSession(ctx, &v1alpha1.GetSessionRequest{
		Atespace:  ns,
		SessionId: sessionID,
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetSession(%s/%s) after DeleteSession = %v, want NotFound", ns, sessionID, err)
	}
}

// sendAndWaitAgentTurn sends prompt to sessionID and streams events after
// sinceSeq until a non-compaction SESSION_STATE_IDLE event arrives, returning
// the concatenated assistant OutputEvent text and highest event sequence number.
func sendAndWaitAgentTurn(t *testing.T, ctx context.Context, atespace, sessionID, prompt string, sinceSeq int64) (string, int64) {
	t.Helper()
	if _, err := env.AgentClient.Send(ctx, &v1alpha1.SendRequest{
		Atespace:  atespace,
		SessionId: sessionID,
		Input:     &v1alpha1.InputEvent{Text: prompt},
	}); err != nil {
		t.Fatalf("Send(%q): %v", prompt, err)
	}

	turnCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	stream, err := env.AgentClient.StreamEvents(turnCtx, &v1alpha1.StreamEventsRequest{
		Atespace:  atespace,
		SessionId: sessionID,
		SinceSeq:  sinceSeq,
	})
	if err != nil {
		t.Fatalf("StreamEvents(%q): %v", prompt, err)
	}

	var out strings.Builder
	lastSeq := sinceSeq
	for {
		ev, err := stream.Recv()
		if err != nil {
			t.Fatalf("StreamEvents.Recv(%q): %v (output so far: %q)", prompt, err, out.String())
		}
		if ev.GetSeq() > lastSeq {
			lastSeq = ev.GetSeq()
		}
		switch typ := ev.GetType().(type) {
		case *v1alpha1.Event_Output:
			out.WriteString(typ.Output.GetText())
		case *v1alpha1.Event_Error:
			t.Fatalf("unexpected ErrorEvent during %q: %s", prompt, typ.Error.GetText())
		case *v1alpha1.Event_State:
			if typ.State.GetCompaction() {
				continue
			}
			switch typ.State.GetState() {
			case v1alpha1.SessionState_SESSION_STATE_IDLE:
				if msg := typ.State.GetError(); msg != "" {
					t.Fatalf("turn %q ended with error: %s", prompt, msg)
				}
				return out.String(), lastSeq
			case v1alpha1.SessionState_SESSION_STATE_CLOSED:
				t.Fatalf("session closed unexpectedly during turn %q", prompt)
			}
		}
	}
}

func waitForTaskState(t *testing.T, ctx context.Context, atespace, name string, want v1alpha1.TaskState) {
	t.Helper()
	err := poll(30*time.Second, 250*time.Millisecond, func() error {
		task, err := env.AXClient.GetTask(ctx, &v1alpha1.GetTaskRequest{
			Atespace: atespace,
			Name:     name,
		})
		if err != nil {
			return err
		}
		if got := task.GetStatus().GetState(); got != want {
			return fmt.Errorf("task %s/%s state = %v, want %v", atespace, name, got, want)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
