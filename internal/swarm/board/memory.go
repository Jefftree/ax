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

package board

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"
)

const subscriberBufferSize = 64

type subscriber struct {
	target string
	ch     chan Entry
	closed bool
}

// MemoryStore is an in-memory, concurrency-safe Store implementation suitable
// for unit tests and single-process swarm runs.
type MemoryStore struct {
	mu      sync.RWMutex
	entries []Entry
	nextSeq int64
	claims  map[string]Claim
	subs    map[uint64]*subscriber
	nextSub uint64
	closed  bool
	now     func() time.Time
}

// NewMemoryStore creates a new in-memory Store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		nextSeq: 1,
		claims:  make(map[string]Claim),
		subs:    make(map[uint64]*subscriber),
		now:     time.Now,
	}
}

// WithClock overrides the clock used for timestamps and claim TTL evaluation.
func (s *MemoryStore) WithClock(fn func() time.Time) *MemoryStore {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = fn
	return s
}

// Post appends an entry to the board and notifies matching subscribers.
func (s *MemoryStore) Post(_ context.Context, entry Entry) (Entry, error) {
	if !ValidKind(entry.Kind) {
		return Entry{}, fmt.Errorf("invalid entry kind %q", entry.Kind)
	}
	if entry.From == "" {
		return Entry{}, fmt.Errorf("entry.from is required")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return Entry{}, fmt.Errorf("board store is closed")
	}

	saved := cloneEntry(entry)
	saved.Seq = s.nextSeq
	s.nextSeq++
	if saved.CreatedAt.IsZero() {
		saved.CreatedAt = s.now().UTC()
	}
	s.entries = append(s.entries, saved)

	for _, sub := range s.subs {
		if sub.closed || !MatchesTarget(saved, sub.target) {
			continue
		}
		select {
		case sub.ch <- cloneEntry(saved):
		default:
			// Slow subscriber: drop oldest unread message to stay non-blocking.
			select {
			case <-sub.ch:
			default:
			}
			select {
			case sub.ch <- cloneEntry(saved):
			default:
			}
		}
	}

	return cloneEntry(saved), nil
}

// Read returns entries with Seq > sinceSeq matching filter.
func (s *MemoryStore) Read(_ context.Context, sinceSeq int64, filter Filter) ([]Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var out []Entry
	for _, e := range s.entries {
		if e.Seq <= sinceSeq {
			continue
		}
		if filter.Kind != "" && e.Kind != filter.Kind {
			continue
		}
		if filter.From != "" && NormalizeTarget(e.From) != NormalizeTarget(filter.From) {
			continue
		}
		if filter.ExcludeFrom != "" && NormalizeTarget(e.From) == NormalizeTarget(filter.ExcludeFrom) {
			continue
		}
		if filter.To != "" && !MatchesTarget(e, filter.To) {
			continue
		}
		out = append(out, cloneEntry(e))
		if filter.Limit > 0 && len(out) >= filter.Limit {
			break
		}
	}
	return out, nil
}

// Subscribe returns a channel that receives future entries matching target.
// The channel is closed when ctx is canceled or the store is closed.
func (s *MemoryStore) Subscribe(ctx context.Context, target string) (<-chan Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, fmt.Errorf("board store is closed")
	}

	id := s.nextSub
	s.nextSub++
	sub := &subscriber{
		target: target,
		ch:     make(chan Entry, subscriberBufferSize),
	}
	s.subs[id] = sub

	context.AfterFunc(ctx, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if cur, ok := s.subs[id]; ok {
			delete(s.subs, id)
			if !cur.closed {
				cur.closed = true
				close(cur.ch)
			}
		}
	})

	return sub.ch, nil
}

// Claim atomically acquires advisory leases on all given paths for worker.
func (s *MemoryStore) Claim(_ context.Context, worker string, paths []string, ttl time.Duration) ([]Claim, error) {
	if worker == "" {
		return nil, fmt.Errorf("worker is required")
	}
	if ttl <= 0 {
		return nil, fmt.Errorf("ttl must be positive")
	}

	normalized := make([]string, 0, len(paths))
	seen := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		np := NormalizePath(p)
		if _, dup := seen[np]; dup {
			continue
		}
		seen[np] = struct{}{}
		normalized = append(normalized, np)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now().UTC()
	s.purgeExpiredLocked(now)

	for _, req := range normalized {
		for _, held := range s.claims {
			if held.Owner != worker && PathsOverlap(req, held.Path) {
				return nil, &ConflictError{
					Requested: req,
					Held:      held.Path,
					Owner:     held.Owner,
					ExpiresAt: held.ExpiresAt,
				}
			}
		}
	}

	expires := now.Add(ttl)
	granted := make([]Claim, 0, len(normalized))
	for _, req := range normalized {
		c := Claim{Path: req, Owner: worker, ExpiresAt: expires}
		s.claims[req] = c
		granted = append(granted, c)
	}
	sort.Slice(granted, func(i, j int) bool { return granted[i].Path < granted[j].Path })
	return granted, nil
}

// Release releases the specified paths owned by worker. If paths is empty, all
// claims owned by worker are released.
func (s *MemoryStore) Release(_ context.Context, worker string, paths []string) error {
	if worker == "" {
		return fmt.Errorf("worker is required")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if len(paths) == 0 {
		for k, c := range s.claims {
			if c.Owner == worker {
				delete(s.claims, k)
			}
		}
		return nil
	}

	for _, p := range paths {
		np := NormalizePath(p)
		if c, ok := s.claims[np]; ok && c.Owner == worker {
			delete(s.claims, np)
		}
	}
	return nil
}

// Renew extends active leases held by worker on all given paths.
func (s *MemoryStore) Renew(_ context.Context, worker string, paths []string, ttl time.Duration) ([]Claim, error) {
	if worker == "" {
		return nil, fmt.Errorf("worker is required")
	}
	if ttl <= 0 {
		return nil, fmt.Errorf("ttl must be positive")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now().UTC()
	s.purgeExpiredLocked(now)

	normalized := make([]string, 0, len(paths))
	for _, p := range paths {
		np := NormalizePath(p)
		c, ok := s.claims[np]
		if !ok || c.Owner != worker {
			return nil, fmt.Errorf("%w: %q", ErrClaimNotHeld, np)
		}
		normalized = append(normalized, np)
	}

	expires := now.Add(ttl)
	out := make([]Claim, 0, len(normalized))
	for _, np := range normalized {
		c := Claim{Path: np, Owner: worker, ExpiresAt: expires}
		s.claims[np] = c
		out = append(out, c)
	}
	return out, nil
}

// ListClaims returns all currently active claims sorted by path.
func (s *MemoryStore) ListClaims(_ context.Context) ([]Claim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.purgeExpiredLocked(s.now().UTC())
	out := make([]Claim, 0, len(s.claims))
	for _, c := range s.claims {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

// Close closes all active subscriber channels.
func (s *MemoryStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true
	for id, sub := range s.subs {
		delete(s.subs, id)
		if !sub.closed {
			sub.closed = true
			close(sub.ch)
		}
	}
	return nil
}

func (s *MemoryStore) purgeExpiredLocked(now time.Time) {
	for k, c := range s.claims {
		if !c.ExpiresAt.After(now) {
			delete(s.claims, k)
		}
	}
}
