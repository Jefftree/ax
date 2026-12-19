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

package transform

import (
	"context"
	"time"

	"example.com/pipeline/pkg/contract"
)

// DedupProcessor drops records whose key was already seen within a sliding window.
type DedupProcessor struct {
	name string
}

var _ contract.Processor = (*DedupProcessor)(nil)

// NewDedupProcessor creates a thread-safe bounded windowed deduplicator.
func NewDedupProcessor(name string, window time.Duration, maxEntries int, now func() time.Time) *DedupProcessor {
	return &DedupProcessor{name: name}
}

func (p *DedupProcessor) Name() string { return p.name }

func (p *DedupProcessor) Process(ctx context.Context, rec contract.Record) (contract.Record, error) {
	return contract.Record{}, contract.ErrNotImplemented
}

// EnrichProcessor adds static and/or dynamic attributes to a cloned record.
type EnrichProcessor struct {
	name string
}

var _ contract.Processor = (*EnrichProcessor)(nil)

// NewEnrichProcessor creates a processor applying staticAttrs then fn (if non-nil).
func NewEnrichProcessor(name string, staticAttrs map[string]string, fn func(context.Context, contract.Record) (map[string]string, error)) *EnrichProcessor {
	return &EnrichProcessor{name: name}
}

func (p *EnrichProcessor) Name() string { return p.name }

func (p *EnrichProcessor) Process(ctx context.Context, rec contract.Record) (contract.Record, error) {
	return contract.Record{}, contract.ErrNotImplemented
}

// FilterProcessor drops records that fail pred by returning contract.ErrDrop.
type FilterProcessor struct {
	name string
}

var _ contract.Processor = (*FilterProcessor)(nil)

// NewFilterProcessor creates a predicate filter processor.
func NewFilterProcessor(name string, pred func(contract.Record) bool) *FilterProcessor {
	return &FilterProcessor{name: name}
}

func (p *FilterProcessor) Name() string { return p.name }

func (p *FilterProcessor) Process(ctx context.Context, rec contract.Record) (contract.Record, error) {
	return contract.Record{}, contract.ErrNotImplemented
}

// Chain executes multiple Processors sequentially, short-circuiting on drop or error.
type Chain struct {
	name string
}

var _ contract.Processor = (*Chain)(nil)

// NewChain composes stages sequentially under one Processor.
func NewChain(name string, stages ...contract.Processor) *Chain {
	return &Chain{name: name}
}

func (c *Chain) Name() string { return c.name }

func (c *Chain) Process(ctx context.Context, rec contract.Record) (contract.Record, error) {
	return contract.Record{}, contract.ErrNotImplemented
}
