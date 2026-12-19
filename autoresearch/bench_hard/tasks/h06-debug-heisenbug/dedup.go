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

package heisenbroker

import (
	"sync"
	"time"
)

type dedupEntry struct {
	seq       uint64
	expiresAt time.Time
}

// DedupCache tracks recently seen message IDs to deduplicate retries within ttl.
type DedupCache struct {
	mu      sync.Mutex
	ttl     time.Duration
	entries map[string]dedupEntry
	now     func() time.Time
}

func NewDedupCache(ttl time.Duration, now func() time.Time) *DedupCache {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	if now == nil {
		now = time.Now
	}
	return &DedupCache{
		ttl:     ttl,
		entries: make(map[string]dedupEntry),
		now:     now,
	}
}

// Lookup returns (seq, true) if id was previously seen and has not expired.
func (d *DedupCache) Lookup(id string) (uint64, bool) {
	if id == "" {
		return 0, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	e, ok := d.entries[id]
	if !ok {
		return 0, false
	}
	return e.seq, true
}

// Record stores id -> seq with expiry now + ttl.
func (d *DedupCache) Record(id string, seq uint64) {
	if id == "" {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.entries[id] = dedupEntry{
		seq:       seq,
		expiresAt: d.now().Add(d.ttl),
	}
}

// Len returns the number of entries currently held in the dedup map.
func (d *DedupCache) Len() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.entries)
}
