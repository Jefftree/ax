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
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrClosed       = errors.New("heisenbroker: broker closed")
	ErrUnsubscribed = errors.New("heisenbroker: unsubscribed")
	ErrEmptyTopic   = errors.New("heisenbroker: empty topic")
)

type Config struct {
	RingCapacity  int
	RetentionTTL  time.Duration
	SweepInterval time.Duration
	DedupTTL      time.Duration
	Now           func() time.Time
}

type Broker struct {
	cfg       Config
	now       func() time.Time
	mu        sync.Mutex
	topics    map[string]*Topic
	published map[string]int64
	dedup     *DedupCache
	closed    bool
	stopCh    chan struct{}
	wg        sync.WaitGroup
	subSeq    atomic.Uint64
}

func NewBroker(cfg Config) *Broker {
	if cfg.RingCapacity <= 0 {
		cfg.RingCapacity = 128
	}
	if cfg.RetentionTTL <= 0 {
		cfg.RetentionTTL = time.Minute
	}
	if cfg.DedupTTL <= 0 {
		cfg.DedupTTL = time.Minute
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	b := &Broker{
		cfg:       cfg,
		now:       now,
		topics:    make(map[string]*Topic),
		published: make(map[string]int64),
		dedup:     NewDedupCache(cfg.DedupTTL, now),
		stopCh:    make(chan struct{}),
	}
	b.startRetentionLoop()
	return b
}

func (b *Broker) getOrCreateTopicLocked(name string) *Topic {
	t, ok := b.topics[name]
	if !ok {
		t = newTopic(name, b, b.cfg.RingCapacity)
		b.topics[name] = t
	}
	return t
}

func (b *Broker) recordStat(topic string) {
	b.mu.Lock()
	b.published[topic]++
	b.mu.Unlock()
}

// Publish publishes payload to topic with optional deduplication key msgID.
// Returns the assigned sequence number (or the original sequence number if msgID is an active duplicate).
func (b *Broker) Publish(topic, msgID string, payload []byte) (uint64, error) {
	if topic == "" {
		return 0, ErrEmptyTopic
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return 0, ErrClosed
	}
	t := b.getOrCreateTopicLocked(topic)
	b.mu.Unlock()
	return t.publish(msgID, payload, b.now().UnixNano())
}

// Subscribe registers a new subscriber on topic with channel buffer size bufSize.
// If replay is true, buffered retained messages are delivered first.
func (b *Broker) Subscribe(topic string, bufSize int, replay bool) (*Subscriber, error) {
	if topic == "" {
		return nil, ErrEmptyTopic
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrClosed
	}
	t := b.getOrCreateTopicLocked(topic)
	id := fmt.Sprintf("sub-%d", b.subSeq.Add(1))
	return t.addSub(id, bufSize, replay), nil
}

// Unsubscribe removes the subscriber from its topic and releases its resources.
func (b *Broker) Unsubscribe(sub *Subscriber) {
	if sub == nil || sub.topic == nil {
		return
	}
	sub.topic.removeSub(sub.id)
}

// Retained returns a snapshot of currently retained messages for topic.
func (b *Broker) Retained(topic string) []Message {
	b.mu.Lock()
	t, ok := b.topics[topic]
	b.mu.Unlock()
	if !ok {
		return nil
	}
	return t.retainedMessages()
}

// RetainedLen returns the count of retained messages for topic.
func (b *Broker) RetainedLen(topic string) int {
	b.mu.Lock()
	t, ok := b.topics[topic]
	b.mu.Unlock()
	if !ok {
		return 0
	}
	return t.retainedCount()
}

// PublishedCount returns the total number of non-duplicate messages published to topic.
func (b *Broker) PublishedCount(topic string) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.published[topic]
}

// DedupSize returns the current number of entries stored in the dedup cache.
func (b *Broker) DedupSize() int {
	return b.dedup.Len()
}

// Close shuts down the broker, stops background sweeps, and closes all topics and subscribers.
func (b *Broker) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	topics := make([]*Topic, 0, len(b.topics))
	for _, t := range b.topics {
		topics = append(topics, t)
	}
	close(b.stopCh)
	b.mu.Unlock()

	for _, t := range topics {
		t.close()
	}
	b.wg.Wait()
	return nil
}
