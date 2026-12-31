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
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type stubAgentService struct {
	v1alpha1.UnimplementedAgentServiceServer
}

func (stubAgentService) GetSession(_ context.Context, req *v1alpha1.AgentServiceGetSessionRequest) (*v1alpha1.AgentSession, error) {
	return &v1alpha1.AgentSession{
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

	sess, err := client.GetSession(ctx, &v1alpha1.AgentServiceGetSessionRequest{SessionId: "550e8400-e29b-41d4-a716-446655440000"})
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

func TestServer_DoesNotProxySessionService(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcSrv := grpc.NewServer()
	v1alpha1.RegisterAgentServiceServer(grpcSrv, stubAgentService{})
	v1alpha1.RegisterSessionServiceServer(grpcSrv, v1alpha1.UnimplementedSessionServiceServer{})

	var upstreamHits atomic.Int32
	upstream := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			upstreamHits.Add(1)
			grpcSrv.ServeHTTP(w, r)
		}),
	}
	upstream.Protocols = new(http.Protocols)
	upstream.Protocols.SetUnencryptedHTTP2(true)
	go func() { _ = upstream.Serve(lis) }()
	defer upstream.Close()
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

	h2cProtocols := new(http.Protocols)
	h2cProtocols.SetUnencryptedHTTP2(true)
	httpClient := &http.Client{
		Transport: &http.Transport{Protocols: h2cProtocols},
		Timeout:   5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	for _, path := range []string{
		"/ax.v1alpha1.SessionService/AppendEvent",
		"/ax.v1alpha1.SessionService/GetSession",
		"/ax.v1alpha1.AgentService/../ax.v1alpha1.SessionService/GetSession",
		"/ax.v1alpha1.AgentService/..%2fax.v1alpha1.SessionService/GetSession",
		"/ax.v1alpha1.AgentService/%2e%2e/ax.v1alpha1.SessionService/GetSession",
		"/ax.v1alpha1.AgentService/foo/../../ax.v1alpha1.SessionService/GetSession",
		"/ax.v1alpha1.AgentService/",
	} {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://"+srv.probeAddr+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/grpc")
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("POST %s status = %d, want %d", path, resp.StatusCode, http.StatusNotFound)
		}
	}
	if hits := upstreamHits.Load(); hits != 0 {
		t.Errorf("upstream received %d requests, want 0", hits)
	}

	// AgentService requests on the same server continue to proxy normally.
	conn, err := grpc.NewClient(srv.probeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := v1alpha1.NewAgentServiceClient(conn).GetSession(ctx, &v1alpha1.AgentServiceGetSessionRequest{
		SessionId: "550e8400-e29b-41d4-a716-446655440000",
	})
	if err != nil {
		t.Fatalf("AgentService.GetSession through proxy: %v", err)
	}
	if sess.GetId() != "550e8400-e29b-41d4-a716-446655440000" {
		t.Errorf("session id = %q, want 550e8400-e29b-41d4-a716-446655440000", sess.GetId())
	}
}
