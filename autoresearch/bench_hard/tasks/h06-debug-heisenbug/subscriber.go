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
	"sync/atomic"
)

// Subscriber receives messages published to a single topic.
type Subscriber struct {
	id     string
	topic  *Topic
	ch     chan Message
	done   chan struct{}
	closed atomic.Bool
	mu     sync.Mutex
	acked  uint64
	cursor uint64
}

func newSubscriber(id string, topic *Topic, bufSize int, startAfter uint64) *Subscriber {
	if bufSize <= 0 {
		bufSize = 16
	}
	return &Subscriber{
		id:     id,
		topic:  topic,
		ch:     make(chan Message, bufSize),
		done:   make(chan struct{}),
		acked:  startAfter,
		cursor: startAfter,
	}
}

// ID returns the subscriber's unique identifier.
func (s *Subscriber) ID() string { return s.id }

// Messages returns the channel delivering published messages.
func (s *Subscriber) Messages() <-chan Message { return s.ch }

// Ack marks all messages up through seq (inclusive) as acknowledged by this subscriber.
func (s *Subscriber) Ack(seq uint64) {
	s.mu.Lock()
	if seq > s.acked {
		s.acked = seq
	}
	s.mu.Unlock()
}

// AckedSeq returns the highest sequence number acknowledged by this subscriber.
func (s *Subscriber) AckedSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.acked
}

// WaitNext blocks until the topic has a message with Seq > s.cursor or ctx/subscriber is done.
func (s *Subscriber) WaitNext(ctx context.Context) (Message, error) {
	s.mu.Lock()
	after := s.cursor
	s.mu.Unlock()

	msg, err := s.topic.waitAfter(ctx, after, s.done)
	if err != nil {
		return Message{}, err
	}
	s.mu.Lock()
	if msg.Seq > s.cursor {
		s.cursor = msg.Seq
	}
	s.mu.Unlock()
	return msg, nil
}

// deliver pushes msg to the subscriber channel.
func (s *Subscriber) deliver(msg Message) {
	if s.closed.Load() {
		return
	}
	s.ch <- msg
}

func (s *Subscriber) close() {
	if s.closed.Swap(true) {
		return
	}
	close(s.done)
	close(s.ch)
}
