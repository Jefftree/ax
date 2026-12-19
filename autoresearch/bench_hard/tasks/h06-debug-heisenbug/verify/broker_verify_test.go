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
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// 1. AB/BA deadlock between Subscribe (b.mu -> t.mu) and Publish (t.mu -> b.mu).
func TestNoDeadlockSubscribePublish(t *testing.T) {
	b := NewBroker(Config{RingCapacity: 64})
	defer b.Close()

	done := make(chan struct{})
	go func() {
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for j := 0; j < 200; j++ {
					_, _ = b.Publish("events", "", []byte("x"))
				}
			}(i)
		}
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 200; j++ {
					sub, err := b.Subscribe("events", 8, false)
					if err == nil {
						b.Unsubscribe(sub)
					}
				}
			}()
		}
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(8 * time.Second):
		t.Fatal("deadlock detected between concurrent Subscribe and Publish")
	}
}

// 2. Data race on RingBuffer head/tail/count/items under concurrent Push + ReadSince + Len.
func TestRingBufferNoRace(t *testing.T) {
	rb := NewRingBuffer(32)
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := uint64(1); i <= 2000; i++ {
			rb.Push(Message{Seq: i, Payload: []byte("p")})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 2000; i++ {
			_ = rb.ReadSince(uint64(i / 2))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 2000; i++ {
			_ = rb.Len()
		}
	}()
	wg.Wait()
	if rb.Len() != 32 {
		t.Fatalf("expected len 32, got %d", rb.Len())
	}
}

// 3. Goroutine leak on Unsubscribe with full subscriber channel.
func TestNoGoroutineLeakOnUnsubscribeFullChan(t *testing.T) {
	runtime.GC()
	time.Sleep(30 * time.Millisecond)
	before := runtime.NumGoroutine()

	b := NewBroker(Config{RingCapacity: 64})
	defer b.Close()

	for i := 0; i < 10; i++ {
		sub, err := b.Subscribe("leak", 1, false)
		if err != nil {
			t.Fatal(err)
		}
		// Flood full channel without reading.
		for j := 0; j < 20; j++ {
			_, _ = b.Publish("leak", "", []byte("data"))
		}
		time.Sleep(10 * time.Millisecond)
		b.Unsubscribe(sub)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if runtime.NumGoroutine() <= before+5 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	after := runtime.NumGoroutine()
	t.Fatalf("goroutine leak after Unsubscribe: before=%d after=%d", before, after)
}

// 4. Ring buffer off-by-one wrap-around drops slots.
func TestRingBufferWrapAroundExact(t *testing.T) {
	const capN = 10
	b := NewBroker(Config{RingCapacity: capN})
	defer b.Close()

	for i := 1; i <= 35; i++ {
		seq, err := b.Publish("ring", "", []byte(fmt.Sprintf("m-%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		if seq != uint64(i) {
			t.Fatalf("seq=%d want %d", seq, i)
		}
	}
	got := b.Retained("ring")
	if len(got) != capN {
		t.Fatalf("retained len=%d want %d", len(got), capN)
	}
	for i := 0; i < capN; i++ {
		wantSeq := uint64(35 - capN + 1 + i)
		if got[i].Seq != wantSeq {
			seqs := make([]uint64, len(got))
			for j, m := range got {
				seqs[j] = m.Seq
			}
			t.Fatalf("retained[%d].Seq=%d want %d (all=%v)", i, got[i].Seq, wantSeq, seqs)
		}
	}
}

// 5. Lost wakeup when multiple subscribers block in WaitNext.
func TestWaitNextNoLostWakeup(t *testing.T) {
	b := NewBroker(Config{RingCapacity: 64})
	defer b.Close()

	const nSubs = 6
	subs := make([]*Subscriber, nSubs)
	for i := 0; i < nSubs; i++ {
		s, err := b.Subscribe("wake", 4, false)
		if err != nil {
			t.Fatal(err)
		}
		subs[i] = s
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errCh := make(chan error, nSubs)
	for i, s := range subs {
		wg.Add(1)
		go func(id int, sub *Subscriber) {
			defer wg.Done()
			msg, err := sub.WaitNext(ctx)
			if err != nil {
				errCh <- fmt.Errorf("sub %d WaitNext: %v", id, err)
				return
			}
			if string(msg.Payload) != "ping" {
				errCh <- fmt.Errorf("sub %d got %q", id, msg.Payload)
			}
		}(i, s)
	}
	time.Sleep(80 * time.Millisecond)
	if _, err := b.Publish("wake", "", []byte("ping")); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

// 6. Retention TTL must not evict still-unacked messages.
func TestRetentionPreservesUnacked(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	b := NewBroker(Config{
		RingCapacity: 32,
		RetentionTTL: 10 * time.Second,
		Now:          clk.Now,
	})
	defer b.Close()

	sub, err := b.Subscribe("ret", 8, false)
	if err != nil {
		t.Fatal(err)
	}
	s1, _ := b.Publish("ret", "", []byte("one"))
	s2, _ := b.Publish("ret", "", []byte("two"))
	s3, _ := b.Publish("ret", "", []byte("three"))
	sub.Ack(s1)

	clk.Advance(20 * time.Second)
	evicted := b.SweepRetention()
	if evicted != 1 {
		t.Fatalf("evicted=%d want 1 (only acked seq %d)", evicted, s1)
	}
	ret := b.Retained("ret")
	if len(ret) != 2 || ret[0].Seq != s2 || ret[1].Seq != s3 {
		t.Fatalf("retained=%+v want [%d, %d]", ret, s2, s3)
	}
	sub.Ack(s3)
	if ev2 := b.SweepRetention(); ev2 != 2 {
		t.Fatalf("after ack all, evicted=%d want 2", ev2)
	}
	if b.RetainedLen("ret") != 0 {
		t.Fatalf("expected 0 retained, got %d", b.RetainedLen("ret"))
	}
}

// 7. Dedup TTL expiration and bounded size.
func TestDedupExpirationAndCleanup(t *testing.T) {
	clk := &fakeClock{t: time.Unix(2000, 0)}
	b := NewBroker(Config{
		RingCapacity: 64,
		DedupTTL:     5 * time.Second,
		Now:          clk.Now,
	})
	defer b.Close()

	s1, err := b.Publish("dd", "id-1", []byte("first"))
	if err != nil {
		t.Fatal(err)
	}
	s1Dup, err := b.Publish("dd", "id-1", []byte("first-retry"))
	if err != nil || s1Dup != s1 {
		t.Fatalf("expected active duplicate seq %d, got %d (%v)", s1, s1Dup, err)
	}
	for i := 0; i < 500; i++ {
		_, _ = b.Publish("dd", fmt.Sprintf("bulk-%d", i), []byte("x"))
	}

	clk.Advance(10 * time.Second)
	// After TTL, id-1 must be treated as a new message and old entries purged.
	s2, err := b.Publish("dd", "id-1", []byte("fresh"))
	if err != nil {
		t.Fatal(err)
	}
	if s2 == s1 {
		t.Fatalf("expired dedup ID returned stale seq %d", s1)
	}
	_ = b.SweepRetention()
	if sz := b.DedupSize(); sz > 10 {
		t.Fatalf("dedup map leaked expired entries: size=%d", sz)
	}
}

// 8. Close() racing with Publish() must not panic or race.
func TestClosePublishNoPanicOrRace(t *testing.T) {
	for round := 0; round < 20; round++ {
		b := NewBroker(Config{RingCapacity: 32})
		_, _ = b.Subscribe("cls", 1, false)
		_, _ = b.Subscribe("cls", 1, false)
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 50; j++ {
					_, _ = b.Publish("cls", "", []byte("msg"))
				}
			}()
		}
		time.Sleep(time.Millisecond)
		_ = b.Close()
		wg.Wait()
	}
}
