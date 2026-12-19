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

package lsm

// BloomFilter is a compact probabilistic membership filter.
type BloomFilter struct{}

// NewBloomFilter builds a Bloom filter for the given keys using bitsPerKey bits per key.
func NewBloomFilter(keys [][]byte, bitsPerKey int) *BloomFilter { return &BloomFilter{} }

// DecodeBloomFilter restores a Bloom filter from bytes produced by Bytes().
func DecodeBloomFilter(data []byte) (*BloomFilter, error) { return nil, ErrCorrupt }

// MayContain returns true if key might be in the set (never false negative).
func (b *BloomFilter) MayContain(key []byte) bool { return false }

// Bytes serializes the Bloom filter.
func (b *BloomFilter) Bytes() []byte { return nil }
