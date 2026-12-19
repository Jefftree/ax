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

package sqlmvcc

// BTree is an ordered B-tree mapping SQL Value keys to row IDs (allowing duplicate keys).
type BTree struct{}

func NewBTree(degree int) *BTree                           { return &BTree{} }
func (b *BTree) Insert(key Value, rowID uint64)            {}
func (b *BTree) Delete(key Value, rowID uint64)            {}
func (b *BTree) Get(key Value) []uint64                    { return nil }
func (b *BTree) Range(min, max *Value) []uint64            { return nil }
