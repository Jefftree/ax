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

// SSTable represents an immutable sorted string table on disk.
type SSTable struct{}

// WriteSSTable writes sorted unique entries to path with 4KB (or blockSize) data blocks,
// an index block, a bloom filter block, and a CRC-checked footer with magic bytes.
func WriteSSTable(path string, entries []Entry, blockSize, bloomBitsPerKey int) (*SSTable, error) {
	return nil, ErrNotFound
}

// OpenSSTable opens an existing SSTable, validating its footer magic and checksum.
func OpenSSTable(path string) (*SSTable, error) { return nil, ErrNotFound }

func (t *SSTable) Get(key []byte) (Entry, bool, error) { return Entry{}, false, nil }
func (t *SSTable) Scan(start, end []byte) ([]Entry, error) {
	return nil, nil
}
func (t *SSTable) MinKey() []byte { return nil }
func (t *SSTable) MaxKey() []byte { return nil }
func (t *SSTable) Path() string   { return "" }
func (t *SSTable) Close() error   { return nil }
