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

package ingest

import (
	"context"
	"io"

	"example.com/pipeline/pkg/contract"
)

// Format identifies the input encoding parsed by Source.
type Format string

const (
	FormatJSONL Format = "jsonl"
	FormatCSV   Format = "csv"
)

// Schema defines validation constraints applied to every parsed record.
type Schema struct {
	RequireID       bool
	RequireKey      bool
	RequiredAttrs   []string
	MaxPayloadBytes int
}

// Options configures a streaming Source.
type Options struct {
	Format       Format
	Schema       Schema
	MaxLineBytes int
	SkipInvalid  bool
	OnInvalid    func(raw string, err error)
}

// Source parses framed JSONL or CSV input into contract.Records.
type Source struct {
	opts Options
}

var _ contract.Source = (*Source)(nil)

// NewSource creates a Source reading from r according to opts.
func NewSource(r io.Reader, opts Options) (*Source, error) {
	return nil, contract.ErrNotImplemented
}

// Next returns the next valid record, io.EOF at end of stream, or an error.
func (s *Source) Next(ctx context.Context) (contract.Record, error) {
	return contract.Record{}, contract.ErrNotImplemented
}

// Skipped returns the total number of invalid records skipped when SkipInvalid is true.
func (s *Source) Skipped() int64 {
	return 0
}

// Close closes the source and any underlying io.Closer.
func (s *Source) Close() error {
	return nil
}
