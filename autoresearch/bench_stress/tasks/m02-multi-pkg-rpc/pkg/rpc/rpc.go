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

package rpc

import (
	"context"
	"net"

	"example.com/minirpc/pkg/wire"
)

// ServerConfig configures an RPC Server.
type ServerConfig struct {
	Codec    wire.Codec
	Registry wire.Registry
}

// Server serves multiplexed RPC requests over net.Conn (e.g. net.Pipe) or net.Listener.
type Server struct {
	cfg ServerConfig
}

// NewServer constructs a validated RPC Server.
func NewServer(cfg ServerConfig) (*Server, error) {
	return nil, wire.ErrNotImplemented
}

// ServeConn handles multiplexed frames on a single connection until EOF, ctx cancellation, or Close.
func (s *Server) ServeConn(ctx context.Context, conn net.Conn) error {
	return wire.ErrNotImplemented
}

// Serve accepts connections on ln and serves each concurrently until ctx cancellation or Close.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	return wire.ErrNotImplemented
}

// Close gracefully closes the server, active listeners/connections, and waits for handlers.
func (s *Server) Close() error {
	return nil
}

// ClientConfig configures an RPC Client.
type ClientConfig struct {
	Transport wire.Transport
}

// Client issues multiplexed RPC calls over a wire.Transport.
type Client struct {
	cfg ClientConfig
}

// NewClient constructs a validated RPC Client.
func NewClient(cfg ClientConfig) (*Client, error) {
	return nil, wire.ErrNotImplemented
}

// Call invokes method with payload and optional headers, propagating ctx deadlines and cancellation.
func (c *Client) Call(ctx context.Context, method string, payload []byte, headers map[string]string) (wire.Response, error) {
	return wire.Response{}, wire.ErrNotImplemented
}

// HealthCheck verifies transport/server liveness via ping/pong.
func (c *Client) HealthCheck(ctx context.Context) error {
	return wire.ErrNotImplemented
}

// Close closes the underlying transport.
func (c *Client) Close() error {
	return nil
}
