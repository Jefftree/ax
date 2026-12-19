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

// DB is a concurrent-safe multi-level LSM-tree key-value engine.
type DB struct{}

// Iterator yields live (non-tombstone) entries in sorted ascending key order over a snapshot.
type Iterator struct{}

func Open(dir string, opts Options) (*DB, error)        { return &DB{}, nil }
func (db *DB) Put(key, value []byte) error              { return nil }
func (db *DB) Get(key []byte) ([]byte, error)           { return nil, ErrNotFound }
func (db *DB) Delete(key []byte) error                  { return nil }
func (db *DB) Flush() error                             { return nil }
func (db *DB) Stats() Stats                             { return Stats{} }
func (db *DB) Close() error                             { return nil }
func (db *DB) Scan(start, end []byte) (*Iterator, error) { return &Iterator{}, nil }

func (it *Iterator) Next() bool    { return false }
func (it *Iterator) Key() []byte   { return nil }
func (it *Iterator) Value() []byte { return nil }
func (it *Iterator) Close() error  { return nil }
