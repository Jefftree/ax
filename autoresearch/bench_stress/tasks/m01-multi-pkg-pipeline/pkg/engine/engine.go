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

package engine

import (
	"context"
	"time"

	"example.com/pipeline/pkg/contract"
)

// Config configures the concurrent streaming pipeline Engine.
type Config struct {
	Source           contract.Source
	Processors       []contract.Processor
	Sink             contract.Sink
	Workers          int
	BufferSize       int
	BatchSize        int
	FlushInterval    time.Duration
	OnTransformError func(rec contract.Record, stage string, err error)
}

// Engine orchestrates Source -> []Processor -> Sink with bounded backpressure,
// graceful drain on cancellation, and live atomic metrics snapshots.
type Engine struct {
	cfg Config
}

// New creates a validated Engine.
func New(cfg Config) (*Engine, error) {
	return nil, contract.ErrNotImplemented
}

// Run executes the pipeline until Source returns io.EOF, a fatal error occurs,
// or ctx is cancelled (gracefully draining all in-flight records into Sink).
func (e *Engine) Run(ctx context.Context) (contract.MetricsSnapshot, error) {
	return contract.MetricsSnapshot{}, contract.ErrNotImplemented
}

// Metrics returns a thread-safe point-in-time snapshot of pipeline counters.
func (e *Engine) Metrics() contract.MetricsSnapshot {
	return contract.MetricsSnapshot{}
}
