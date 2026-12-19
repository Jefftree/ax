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
	"crypto/tls"
	"strings"
	"sync"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	gmetadata "google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type routerPool struct {
	mu     sync.Mutex
	conns  map[string]*grpc.ClientConn
	closed bool
}

func newRouterPool() *routerPool {
	return &routerPool{
		conns: make(map[string]*grpc.ClientConn),
	}
}

func (p *routerPool) getOrDial(target string, useTLS bool, tlsCfg *tls.Config) (*grpc.ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, status.Error(codes.Unavailable, "router connection pool is closed")
	}
	if conn, ok := p.conns[target]; ok {
		return conn, nil
	}
	creds := insecure.NewCredentials()
	if useTLS {
		if tlsCfg != nil {
			creds = credentials.NewTLS(tlsCfg.Clone())
		} else {
			creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
		}
	}
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, err
	}
	p.conns[target] = conn
	return conn, nil
}

func (p *routerPool) close() {
	p.mu.Lock()
	p.closed = true
	conns := p.conns
	p.conns = nil
	p.mu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

// NewPooledRouterDialer returns an ActorDialer that reuses a single pooled
// grpc.ClientConn per router target and injects the ate-target-actor header per
// RPC, along with a close function that shuts down all pooled connections.
func NewPooledRouterDialer(routerURL string, tlsCfg *tls.Config) (ActorDialer, func()) {
	pool := newRouterPool()
	useTLS := strings.HasPrefix(routerURL, "https://")
	target := strings.TrimPrefix(strings.TrimPrefix(routerURL, "https://"), "http://")
	dial := func(_ context.Context, atespace, taskName string) (v1alpha1.AgentServiceClient, func(), error) {
		if target == "" {
			return nil, nil, status.Error(codes.FailedPrecondition, "router URL is not configured")
		}
		targetActor := atespace + "/" + taskName
		conn, err := pool.getOrDial(target, useTLS, tlsCfg)
		if err != nil {
			return nil, nil, status.Errorf(codes.Unavailable, "dialing actor %s: %v", targetActor, err)
		}
		return &routedAgentClient{
			client:      v1alpha1.NewAgentServiceClient(conn),
			targetActor: targetActor,
		}, func() {}, nil
	}
	return dial, pool.close
}

type routedAgentClient struct {
	client      v1alpha1.AgentServiceClient
	targetActor string
}

func (c *routedAgentClient) withTarget(ctx context.Context) context.Context {
	return gmetadata.AppendToOutgoingContext(ctx, "ate-target-actor", c.targetActor)
}

func (c *routedAgentClient) CreateSession(ctx context.Context, in *v1alpha1.CreateSessionRequest, opts ...grpc.CallOption) (*v1alpha1.Session, error) {
	return c.client.CreateSession(c.withTarget(ctx), in, opts...)
}

func (c *routedAgentClient) SendEvents(ctx context.Context, in *v1alpha1.SendEventsRequest, opts ...grpc.CallOption) (*v1alpha1.Session, error) {
	return c.client.SendEvents(c.withTarget(ctx), in, opts...)
}

func (c *routedAgentClient) GetSession(ctx context.Context, in *v1alpha1.GetSessionRequest, opts ...grpc.CallOption) (*v1alpha1.Session, error) {
	return c.client.GetSession(c.withTarget(ctx), in, opts...)
}

func (c *routedAgentClient) StreamEvents(ctx context.Context, in *v1alpha1.StreamEventsRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[v1alpha1.Event], error) {
	return c.client.StreamEvents(c.withTarget(ctx), in, opts...)
}

func (c *routedAgentClient) CancelSession(ctx context.Context, in *v1alpha1.CancelSessionRequest, opts ...grpc.CallOption) (*emptypb.Empty, error) {
	return c.client.CancelSession(c.withTarget(ctx), in, opts...)
}

func (c *routedAgentClient) AnswerPermission(ctx context.Context, in *v1alpha1.AnswerPermissionRequest, opts ...grpc.CallOption) (*emptypb.Empty, error) {
	return c.client.AnswerPermission(c.withTarget(ctx), in, opts...)
}

func (c *routedAgentClient) CompactSession(ctx context.Context, in *v1alpha1.CompactSessionRequest, opts ...grpc.CallOption) (*v1alpha1.CompactionResponse, error) {
	return c.client.CompactSession(c.withTarget(ctx), in, opts...)
}

func (c *routedAgentClient) DeleteSession(ctx context.Context, in *v1alpha1.DeleteSessionRequest, opts ...grpc.CallOption) (*emptypb.Empty, error) {
	return c.client.DeleteSession(c.withTarget(ctx), in, opts...)
}

func (c *routedAgentClient) ListSessions(ctx context.Context, in *v1alpha1.ListSessionsRequest, opts ...grpc.CallOption) (*v1alpha1.ListSessionsResponse, error) {
	return c.client.ListSessions(c.withTarget(ctx), in, opts...)
}

func (c *routedAgentClient) ForkSession(ctx context.Context, in *v1alpha1.ForkSessionRequest, opts ...grpc.CallOption) (*v1alpha1.Session, error) {
	return c.client.ForkSession(c.withTarget(ctx), in, opts...)
}

func (c *routedAgentClient) ExecSession(ctx context.Context, in *v1alpha1.ExecSessionRequest, opts ...grpc.CallOption) (*v1alpha1.ExecSessionResponse, error) {
	return c.client.ExecSession(c.withTarget(ctx), in, opts...)
}
