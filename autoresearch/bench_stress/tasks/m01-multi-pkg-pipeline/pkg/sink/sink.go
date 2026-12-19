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

package sink

import (
	"context"
	"time"

	"example.com/pipeline/pkg/contract"
)

// WriterFunc delivers one atomic batch of records downstream.
type WriterFunc func(ctx context.Context, batch []contract.Record) error

// Options configures a BatchSink.
type Options struct {
	BatchSize    int
	MaxRetries   int
	RetryBackoff time.Duration
	MaxDLQ       int
	Now          func() time.Time
}

// BatchSink buffers records into fixed-size batches, retries failed writes,
// and captures permanently failed batches in a bounded dead-letter queue.
type BatchSink struct {
	opts Options
}

var _ contract.Sink = (*BatchSink)(nil)

// NewBatchSink constructs a BatchSink delivering chunks through writer.
func NewBatchSink(writer WriterFunc, opts Options) (*BatchSink, error) {
	return nil, contract.ErrNotImplemented
}

func (s *BatchSink) WriteBatch(ctx context.Context, batch []contract.Record) error {
	return contract.ErrNotImplemented
}

func (s *BatchSink) Flush(ctx context.Context) error {
	return contract.ErrNotImplemented
}

func (s *BatchSink) DeadLetters() []contract.DeadLetter {
	return nil
}

func (s *BatchSink) Close() error {
	return nil
}

// NewAtomicFileWriter returns a WriterFunc that writes each batch as JSONL
// into dir/batch-<seq>.jsonl using write-to-temp + fsync + atomic rename.
func NewAtomicFileWriter(dir string) WriterFunc {
	return func(ctx context.Context, batch []contract.Record) error {
		return contract.ErrNotImplemented
	}
}
