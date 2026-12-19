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

package pool

import (
	"context"
	"net"
	"time"

	"example.com/minirpc/pkg/wire"
)

// BreakerState reports the circuit breaker state of a Pool.
type BreakerState string

const (
	StateClosed   BreakerState = "closed"
	StateOpen     BreakerState = "open"
	StateHalfOpen BreakerState = "half-open"
)

// Config configures a multiplexed client connection Pool.
type Config struct {
	Dial             func(ctx context.Context) (net.Conn, error)
	Codec            wire.Codec
	MaxConns         int
	MaxRetries       int
	RetryBackoff     time.Duration
	FailureThreshold int
	ResetTimeout     time.Duration
	Now              func() time.Time
}

// Pool multiplexes concurrent RPC frames across pooled connections with
// retry policy, circuit breaker protection, and ping/pong health probes.
type Pool struct {
	cfg Config
}

var _ wire.Transport = (*Pool)(nil)

// New creates a validated Pool.
func New(cfg Config) (*Pool, error) {
	return nil, wire.ErrNotImplemented
}

func (p *Pool) RoundTrip(ctx context.Context, req wire.Frame) (wire.Frame, error) {
	return wire.Frame{}, wire.ErrNotImplemented
}

func (p *Pool) HealthCheck(ctx context.Context) error {
	return wire.ErrNotImplemented
}

// BreakerState returns the current circuit breaker state (closed, open, or half-open).
func (p *Pool) BreakerState() BreakerState {
	return StateClosed
}

func (p *Pool) Close() error {
	return nil
}
