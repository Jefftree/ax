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

package racefix

import (
	"hash/fnv"
	"sync"
	"time"
)

type entry struct {
	val  string
	exp  time.Time
	hits int64
}

type shard struct {
	mu    sync.RWMutex
	items map[string]*entry
}

type Cache struct {
	shards []*shard
	stopCh chan struct{}
}

func NewCache(numShards int) *Cache {
	if numShards <= 0 {
		numShards = 16
	}
	shards := make([]*shard, numShards)
	for i := range shards {
		shards[i] = &shard{items: make(map[string]*entry)}
	}
	return &Cache{
		shards: shards,
		stopCh: make(chan struct{}),
	}
}

func (c *Cache) shardIndex(key string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32()) % len(c.shards)
}

func (c *Cache) Set(key, val string, ttl time.Duration) {
	s := c.shards[c.shardIndex(key)]
	s.mu.Lock()
	defer s.mu.Unlock()
	var exp time.Time
	if ttl > 0 {
		exp = time.Now().Add(ttl)
	}
	s.items[key] = &entry{val: val, exp: exp}
}

func (c *Cache) Get(key string) (string, bool) {
	s := c.shards[c.shardIndex(key)]
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.items[key]
	if !ok || (!e.exp.IsZero() && time.Now().After(e.exp)) {
		return "", false
	}
	// BUG 1: mutating e.hits under RLock races with concurrent Get calls.
	e.hits++
	return e.val, true
}

func (c *Cache) Swap(a, b string) {
	ia, ib := c.shardIndex(a), c.shardIndex(b)
	if ia == ib {
		s := c.shards[ia]
		s.mu.Lock()
		defer s.mu.Unlock()
		s.items[a], s.items[b] = s.items[b], s.items[a]
		return
	}
	// BUG 2: lock order depends on argument order -> AB/BA deadlock.
	sa, sb := c.shards[ia], c.shards[ib]
	sa.mu.Lock()
	defer sa.mu.Unlock()
	time.Sleep(time.Microsecond)
	sb.mu.Lock()
	defer sb.mu.Unlock()
	sa.items[a], sb.items[b] = sb.items[b], sa.items[a]
}

func (c *Cache) StartJanitor(interval time.Duration) {
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				now := time.Now()
				for _, s := range c.shards {
					s.mu.Lock()
					for k, e := range s.items {
						if !e.exp.IsZero() && now.After(e.exp) {
							delete(s.items, k)
						}
					}
					s.mu.Unlock()
				}
			case <-c.stopCh:
				return
			}
		}
	}()
}

func (c *Cache) Close() {
	// BUG 3: forgot to close stopCh (and must also be safe to call twice).
	c.stopCh = make(chan struct{})
}
