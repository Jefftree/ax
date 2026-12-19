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

import "errors"

var (
	ErrNotFound  = errors.New("lsm: key not found")
	ErrClosed    = errors.New("lsm: db closed")
	ErrCorrupt   = errors.New("lsm: corrupt data")
	ErrEmptyKey  = errors.New("lsm: empty key")
)

const (
	DefaultMemTableSize = 64 * 1024 // 64 KiB
	DefaultBlockSize    = 4096      // 4 KiB
	DefaultBloomBpk     = 10        // 10 bits per key (~0.8% FPR)
	DefaultL0Trigger    = 4         // compact L0 -> L1 when L0 has >= 4 tables
)

// Options configures DB behavior. Zero fields take defaults above.
type Options struct {
	MemTableSize int
	BlockSize    int
	BloomBitsKey int
	L0Trigger    int
	SyncWrites   bool
}

// Entry represents a single key-value pair or tombstone.
type Entry struct {
	Key       []byte
	Value     []byte
	Tombstone bool
}

// Stats reports basic LSM tree metrics.
type Stats struct {
	LevelFiles []int // number of SSTable files per level (index 0 = L0, 1 = L1, ...)
	Compacts   int64 // total completed compactions
	Flushes    int64 // total memtable flushes to L0
}
