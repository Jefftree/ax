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

// SkipList is a concurrency-safe ordered in-memory table (memtable).
type SkipList struct{}

func NewSkipList() *SkipList                     { return &SkipList{} }
func (s *SkipList) Put(key, value []byte)        {}
func (s *SkipList) Delete(key []byte)            {}
func (s *SkipList) Get(key []byte) (Entry, bool) { return Entry{}, false }
func (s *SkipList) Entries() []Entry             { return nil }
func (s *SkipList) ApproxSize() int              { return 0 }
func (s *SkipList) Len() int                     { return 0 }
