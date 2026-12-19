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
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestConcurrentGetNoRace(t *testing.T) {
	c := NewCache(8)
	c.Set("k", "v", 0)
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				if v, ok := c.Get("k"); !ok || v != "v" {
					t.Errorf("got %q %v", v, ok)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestSwapNoDeadlock(t *testing.T) {
	c := NewCache(4)
	// Pick two keys guaranteed to be in different shards.
	k1 := "alpha"
	k2 := ""
	for i := range 1000 {
		cand := fmt.Sprintf("beta-%d", i)
		if c.shardIndex(cand) != c.shardIndex(k1) {
			k2 = cand
			break
		}
	}
	c.Set(k1, "1", 0)
	c.Set(k2, "2", 0)

	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(2)
			go func() {
				defer wg.Done()
				for range 200 {
					c.Swap(k1, k2)
				}
			}()
			go func() {
				defer wg.Done()
				for range 200 {
					c.Swap(k2, k1)
				}
			}()
		}
		wg.Wait()
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Swap deadlocked")
	}
}

func TestJanitorNoLeak(t *testing.T) {
	runtime.GC()
	before := runtime.NumGoroutine()
	for range 20 {
		c := NewCache(4)
		c.StartJanitor(time.Hour)
		c.Close()
		c.Close() // idempotent
	}
	time.Sleep(50 * time.Millisecond)
	after := runtime.NumGoroutine()
	if after > before+3 {
		t.Fatalf("goroutine leak: before=%d after=%d", before, after)
	}
}

func TestPoolNoStaleReadAfterInvalidate(t *testing.T) {
	p := NewPool()
	started := make(chan struct{})
	release := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = p.GetOrCreate("k", func() (string, error) {
			close(started)
			<-release
			return "stale", nil
		})
	}()
	<-started
	p.Invalidate("k")
	close(release)
	wg.Wait()

	got, err := p.GetOrCreate("k", func() (string, error) { return "fresh", nil })
	if err != nil {
		t.Fatal(err)
	}
	if got != "fresh" {
		t.Fatalf("got stale value %q, want fresh", got)
	}
}
