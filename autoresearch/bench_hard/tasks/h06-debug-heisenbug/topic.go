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
	"context"
	"sync"
)

// Topic holds a ring buffer of messages and the active subscriber set.
type Topic struct {
	name   string
	broker *Broker
	mu     sync.Mutex
	cond   *sync.Cond
	ring   *RingBuffer
	subs   map[string]*Subscriber
	next   uint64
	closed bool
}

func newTopic(name string, broker *Broker, ringCap int) *Topic {
	t := &Topic{
		name:   name,
		broker: broker,
		ring:   NewRingBuffer(ringCap),
		subs:   make(map[string]*Subscriber),
	}
	t.cond = sync.NewCond(&t.mu)
	return t
}

func (t *Topic) addSub(id string, bufSize int, replay bool) *Subscriber {
	t.mu.Lock()
	defer t.mu.Unlock()
	var startAfter uint64
	if !replay {
		startAfter = t.next
	}
	sub := newSubscriber(id, t, bufSize, startAfter)
	t.subs[id] = sub
	if replay {
		for _, m := range t.ring.ReadSince(0) {
			go sub.deliver(m)
		}
	}
	return sub
}

func (t *Topic) removeSub(id string) {
	t.mu.Lock()
	sub, ok := t.subs[id]
	if ok {
		delete(t.subs, id)
	}
	t.mu.Unlock()
	if ok {
		sub.close()
	}
}

func (t *Topic) publish(msgID string, payload []byte, ts int64) (uint64, error) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return 0, ErrClosed
	}
	// Check duplicate and update global counter via broker.
	if seq, dup := t.broker.dedup.Lookup(msgID); dup {
		t.mu.Unlock()
		return seq, nil
	}
	t.next++
	seq := t.next
	cp := append([]byte(nil), payload...)
	msg := Message{
		Seq:       seq,
		ID:        msgID,
		Topic:     t.name,
		Payload:   cp,
		Timestamp: ts,
	}
	t.ring.Push(msg)
	t.broker.dedup.Record(msgID, seq)
	t.broker.recordStat(t.name)

	subs := make([]*Subscriber, 0, len(t.subs))
	for _, s := range t.subs {
		subs = append(subs, s)
	}
	t.cond.Signal()
	t.mu.Unlock()

	for _, s := range subs {
		go s.deliver(msg)
	}
	return seq, nil
}

func (t *Topic) waitAfter(ctx context.Context, after uint64, done <-chan struct{}) (Message, error) {
	stop := context.AfterFunc(ctx, func() {
		t.mu.Lock()
		t.cond.Broadcast()
		t.mu.Unlock()
	})
	defer stop()

	go func() {
		select {
		case <-done:
			t.mu.Lock()
			t.cond.Broadcast()
			t.mu.Unlock()
		case <-ctx.Done():
		}
	}()

	t.mu.Lock()
	defer t.mu.Unlock()
	for {
		if msgs := t.ring.ReadSince(after); len(msgs) > 0 {
			return msgs[0], nil
		}
		if t.closed {
			return Message{}, ErrClosed
		}
		select {
		case <-ctx.Done():
			return Message{}, ctx.Err()
		case <-done:
			return Message{}, ErrUnsubscribed
		default:
		}
		t.cond.Wait()
	}
}

func (t *Topic) minUnackedSeq() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	var min uint64
	for _, s := range t.subs {
		a := s.AckedSeq()
		nextUnacked := a + 1
		if min == 0 || nextUnacked < min {
			min = nextUnacked
		}
	}
	return min
}

func (t *Topic) retainedCount() int {
	return t.ring.Len()
}

func (t *Topic) retainedMessages() []Message {
	return t.ring.Snapshot()
}

func (t *Topic) close() {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	subs := make([]*Subscriber, 0, len(t.subs))
	for _, s := range t.subs {
		subs = append(subs, s)
	}
	t.subs = make(map[string]*Subscriber)
	t.cond.Broadcast()
	t.mu.Unlock()

	for _, s := range subs {
		s.close()
	}
}
