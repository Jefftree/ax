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

package metadata

import (
	"context"
	"net"
	"testing"
	"time"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type stubAgentService struct {
	v1alpha1.UnimplementedAgentServiceServer
}

func (stubAgentService) GetSession(_ context.Context, req *v1alpha1.GetSessionRequest) (*v1alpha1.Session, error) {
	return &v1alpha1.Session{
		Id:    req.GetSessionId(),
		State: v1alpha1.SessionState_SESSION_STATE_IDLE,
	}, nil
}

func (stubAgentService) StreamEvents(_ *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
	for i := int64(1); i <= 2; i++ {
		if err := stream.Send(&v1alpha1.Event{
			Seq:  i,
			Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: "hi"}},
		}); err != nil {
			return err
		}
	}
	return nil
}

func TestServer_ProxiesAgentService(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcSrv := grpc.NewServer()
	v1alpha1.RegisterAgentServiceServer(grpcSrv, stubAgentService{})
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	srv := NewServer(0, nil, nil, ServerOptions{
		AgentServiceAddr: lis.Addr().String(),
	})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	}()

	conn, err := grpc.NewClient(srv.probeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	client := v1alpha1.NewAgentServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sess, err := client.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: "550e8400-e29b-41d4-a716-446655440000"})
	if err != nil {
		t.Fatalf("GetSession through proxy: %v", err)
	}
	if sess.GetId() != "550e8400-e29b-41d4-a716-446655440000" {
		t.Fatalf("session id = %q, want 550e8400-e29b-41d4-a716-446655440000", sess.GetId())
	}

	stream, err := client.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{SessionId: sess.GetId()})
	if err != nil {
		t.Fatalf("StreamEvents through proxy: %v", err)
	}
	var count int
	for {
		ev, err := stream.Recv()
		if err != nil {
			break
		}
		count++
		if ev.GetOutput().GetText() != "hi" {
			t.Errorf("event %d output = %q, want hi", count, ev.GetOutput().GetText())
		}
	}
	if count != 2 {
		t.Errorf("received %d streamed events, want 2", count)
	}
}

func startStubAgentService(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcSrv := grpc.NewServer()
	v1alpha1.RegisterAgentServiceServer(grpcSrv, stubAgentService{})
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)
	return lis.Addr().String()
}

func startMetadataServer(t *testing.T, task *v1alpha1.Task, opts ...ServerOptions) *Server {
	t.Helper()
	srv := NewServer(0, task, nil, opts...)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})
	return srv
}

func TestServer_AgentProxyDisabledByDefault(t *testing.T) {
	t.Setenv("AX_AGENT_ADDR", "")
	srv := startMetadataServer(t, nil)

	conn, err := grpc.NewClient(srv.probeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = v1alpha1.NewAgentServiceClient(conn).GetSession(ctx, &v1alpha1.GetSessionRequest{
		SessionId: "550e8400-e29b-41d4-a716-446655440000",
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("GetSession without opt-in = %v, want Unimplemented", err)
	}
}

func TestServer_AgentProxyOptInViaUpdateState(t *testing.T) {
	t.Setenv("AX_AGENT_ADDR", "")
	agentAddr := startStubAgentService(t)

	srv := startMetadataServer(t, nil, ServerOptions{AcceptPushes: true})
	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "session-task", Atespace: "default"},
		Spec: &v1alpha1.TaskSpec{
			Env: []*v1alpha1.EnvVar{{Name: "AX_AGENT_ADDR", Value: agentAddr}},
		},
	}
	srv.UpdateState(task, nil)

	conn, err := grpc.NewClient(srv.probeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	sess, err := v1alpha1.NewAgentServiceClient(conn).GetSession(ctx, &v1alpha1.GetSessionRequest{
		SessionId: "550e8400-e29b-41d4-a716-446655440000",
	})
	if err != nil {
		t.Fatalf("GetSession after UpdateState opt-in: %v", err)
	}
	if sess.GetId() != "550e8400-e29b-41d4-a716-446655440000" {
		t.Fatalf("session id = %q", sess.GetId())
	}

	// Non-pushed NewServer with AX_AGENT_ADDR in task.Spec.Env also works.
	srv2 := startMetadataServer(t, task)
	conn2, err := grpc.NewClient(srv2.probeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn2.Close()
	if _, err := v1alpha1.NewAgentServiceClient(conn2).GetSession(ctx, &v1alpha1.GetSessionRequest{
		SessionId: "550e8400-e29b-41d4-a716-446655440000",
	}); err != nil {
		t.Fatalf("GetSession with NewServer task env opt-in: %v", err)
	}
}

func TestServer_AgentProxyOptInViaEnv(t *testing.T) {
	agentAddr := startStubAgentService(t)
	t.Setenv("AX_AGENT_ADDR", agentAddr)

	srv := startMetadataServer(t, nil)
	conn, err := grpc.NewClient(srv.probeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := v1alpha1.NewAgentServiceClient(conn).GetSession(ctx, &v1alpha1.GetSessionRequest{
		SessionId: "550e8400-e29b-41d4-a716-446655440000",
	}); err != nil {
		t.Fatalf("GetSession via env AX_AGENT_ADDR: %v", err)
	}
}

func TestServer_AgentProxyRejectsNonLoopback(t *testing.T) {
	for _, tc := range []struct {
		addr string
		want bool
	}{
		{"127.0.0.1:7777", true},
		{"[::1]:7777", true},
		{"localhost:7777", true},
		{"LOCALHOST:7777", true},
		{"169.254.169.254:80", false},
		{"example.com:7777", false},
		{"0.0.0.0:7777", false},
		{":7777", false},
		{"127.0.0.1:0", false},
		{"127.0.0.1:99999", false},
		{"http://127.0.0.1:7777", false},
		{"127.0.0.1", false},
	} {
		if got := isLoopbackAddr(tc.addr); got != tc.want {
			t.Errorf("isLoopbackAddr(%q) = %v, want %v", tc.addr, got, tc.want)
		}
	}

	t.Setenv("AX_AGENT_ADDR", "")
	// Non-loopback option must not enable proxying.
	srvOpt := startMetadataServer(t, nil, ServerOptions{AgentServiceAddr: "169.254.169.254:80"})
	connOpt, err := grpc.NewClient(srvOpt.probeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer connOpt.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := v1alpha1.NewAgentServiceClient(connOpt).GetSession(ctx, &v1alpha1.GetSessionRequest{
		SessionId: "550e8400-e29b-41d4-a716-446655440000",
	}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("non-loopback option GetSession = %v, want Unimplemented", err)
	}

	// Non-loopback task.Spec.Env via UpdateState must not enable proxying.
	srvTask := startMetadataServer(t, nil, ServerOptions{AcceptPushes: true})
	srvTask.UpdateState(&v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "bad-addr", Atespace: "default"},
		Spec: &v1alpha1.TaskSpec{
			Env: []*v1alpha1.EnvVar{{Name: "AX_AGENT_ADDR", Value: "example.com:7777"}},
		},
	}, nil)
	connTask, err := grpc.NewClient(srvTask.probeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer connTask.Close()
	if _, err := v1alpha1.NewAgentServiceClient(connTask).GetSession(ctx, &v1alpha1.GetSessionRequest{
		SessionId: "550e8400-e29b-41d4-a716-446655440000",
	}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("non-loopback task env GetSession = %v, want Unimplemented", err)
	}
}

func TestServer_AgentProxyIndependentOfDebug(t *testing.T) {
	t.Setenv("AX_AGENT_ADDR", "")
	agentAddr := startStubAgentService(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Case 1: spec.debug=true without AX_AGENT_ADDR -> guest works, AgentService disabled.
	debugOnly := startMetadataServer(t, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "debug-only", Atespace: "default"},
		Spec:     &v1alpha1.TaskSpec{Debug: true},
	})
	conn1, err := grpc.NewClient(debugOnly.probeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn1.Close()
	if _, err := ateenvv1alpha.NewProcessServiceClient(conn1).StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
		Command: []string{"echo", "ok"},
	}); err != nil {
		t.Fatalf("debug-only StartProcess failed: %v", err)
	}
	if _, err := v1alpha1.NewAgentServiceClient(conn1).GetSession(ctx, &v1alpha1.GetSessionRequest{
		SessionId: "550e8400-e29b-41d4-a716-446655440000",
	}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("debug-only AgentService = %v, want Unimplemented", err)
	}

	// Case 2: spec.debug=false with AX_AGENT_ADDR -> AgentService works, guest disabled.
	agentOnly := startMetadataServer(t, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "agent-only", Atespace: "default"},
		Spec: &v1alpha1.TaskSpec{
			Debug: false,
			Env:   []*v1alpha1.EnvVar{{Name: "AX_AGENT_ADDR", Value: agentAddr}},
		},
	})
	conn2, err := grpc.NewClient(agentOnly.probeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn2.Close()
	if _, err := v1alpha1.NewAgentServiceClient(conn2).GetSession(ctx, &v1alpha1.GetSessionRequest{
		SessionId: "550e8400-e29b-41d4-a716-446655440000",
	}); err != nil {
		t.Fatalf("agent-only AgentService failed: %v", err)
	}
	if _, err := ateenvv1alpha.NewProcessServiceClient(conn2).StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
		Command: []string{"echo", "no"},
	}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("agent-only StartProcess = %v, want Unimplemented", err)
	}
}
