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

import "sync"

// Message represents a single published record in a topic.
type Message struct {
	Seq       uint64
	ID        string
	Topic     string
	Payload   []byte
	Timestamp int64 // unix nanos
}

// RingBuffer is a bounded FIFO buffer storing recent messages for a topic.
type RingBuffer struct {
	mu    sync.Mutex
	items []Message
	head  int
	tail  int
	count int
	cap   int
}

func NewRingBuffer(capacity int) *RingBuffer {
	if capacity <= 0 {
		capacity = 64
	}
	return &RingBuffer{
		items: make([]Message, capacity),
		cap:   capacity,
	}
}

// Push appends msg to the buffer, overwriting the oldest entry when full.
func (r *RingBuffer) Push(msg Message) {
	r.mu.Lock()
	r.items[r.tail] = msg
	if r.count == r.cap {
		r.head = (r.head + 1) % r.cap
	} else {
		r.count++
	}
	r.mu.Unlock()
	if r.cap > 1 {
		r.tail = (r.tail + 1) % (r.cap - 1)
	}
}

// ReadSince returns a snapshot of all buffered messages with Seq > afterSeq in FIFO order.
func (r *RingBuffer) ReadSince(afterSeq uint64) []Message {
	r.mu.Lock()
	n := r.count
	h := r.head
	r.mu.Unlock()
	if n == 0 {
		return nil
	}
	out := make([]Message, 0, n)
	for i := 0; i < n; i++ {
		m := r.items[(h+i)%r.cap]
		if m.Seq > afterSeq {
			out = append(out, m)
		}
	}
	return out
}

// Snapshot returns all currently retained messages in FIFO order.
func (r *RingBuffer) Snapshot() []Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Message, 0, r.count)
	for i := 0; i < r.count; i++ {
		out = append(out, r.items[(r.head+i)%r.cap])
	}
	return out
}

// Evict removes messages from the head whose Timestamp < cutoffUnixNano,
// stopping before any message with Seq >= minKeepSeq (when minKeepSeq > 0).
func (r *RingBuffer) Evict(cutoffUnixNano int64, minKeepSeq uint64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	evicted := 0
	for r.count > 0 {
		m := r.items[r.head]
		if m.Timestamp >= cutoffUnixNano {
			break
		}
		if minKeepSeq > 0 && m.Seq >= minKeepSeq {
			break
		}
		r.items[r.head] = Message{}
		r.head = (r.head + 1) % r.cap
		r.count--
		evicted++
	}
	return evicted
}

// Len returns the number of messages currently retained.
func (r *RingBuffer) Len() int {
	return r.count
}
