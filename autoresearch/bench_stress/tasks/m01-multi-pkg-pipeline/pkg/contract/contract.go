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

// Package contract defines the frozen inter-package types, error sentinels,
// and interfaces for the multi-package streaming pipeline. Do NOT modify this file.
package contract

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrNotImplemented is returned by starter stubs prior to implementation.
	ErrNotImplemented = errors.New("not implemented")
	// ErrInvalidRecord indicates a malformed input line or schema violation.
	ErrInvalidRecord = errors.New("invalid record")
	// ErrDrop signals that a Processor intentionally filtered out a record.
	ErrDrop = errors.New("drop record")
	// ErrClosed indicates an operation was attempted on a closed component.
	ErrClosed = errors.New("closed")
	// ErrDeadLettered indicates a batch failed all delivery retries and its
	// records were captured in the sink's dead-letter queue.
	ErrDeadLettered = errors.New("dead lettered")
)

// Record is a single data item flowing through the pipeline.
type Record struct {
	ID        string            `json:"id"`
	Key       string            `json:"key"`
	Payload   []byte            `json:"payload"`
	Attrs     map[string]string `json:"attrs,omitempty"`
	Timestamp time.Time         `json:"timestamp"`
}

// Clone returns a deep copy of r so callers cannot alias Payload or Attrs.
func (r Record) Clone() Record {
	out := r
	if r.Payload != nil {
		out.Payload = make([]byte, len(r.Payload))
		copy(out.Payload, r.Payload)
	}
	if r.Attrs != nil {
		out.Attrs = make(map[string]string, len(r.Attrs))
		for k, v := range r.Attrs {
			out.Attrs[k] = v
		}
	}
	return out
}

// DeadLetter records a failed delivery captured in a sink's dead-letter queue.
type DeadLetter struct {
	Record   Record
	Stage    string
	Reason   string
	Attempts int
	FailedAt time.Time
}

// Source produces validated Records until io.EOF or context cancellation.
type Source interface {
	Next(ctx context.Context) (Record, error)
	Close() error
}

// Processor transforms, deduplicates, enriches, or filters a single Record.
// Returning (Record{}, ErrDrop) filters the record without error.
type Processor interface {
	Name() string
	Process(ctx context.Context, rec Record) (Record, error)
}

// Sink persists batches of processed Records atomically with DLQ tracking.
type Sink interface {
	WriteBatch(ctx context.Context, batch []Record) error
	Flush(ctx context.Context) error
	DeadLetters() []DeadLetter
	Close() error
}

// MetricsSnapshot captures point-in-time pipeline execution counters.
// After Run returns cleanly or finishes draining on cancellation:
//
//	InFlight == 0
//	Ingested == Dropped + TransformErr + Delivered + DeadLettered
type MetricsSnapshot struct {
	Ingested     int64
	Dropped      int64
	TransformErr int64
	Delivered    int64
	DeadLettered int64
	Batches      int64
	InFlight     int64
}
