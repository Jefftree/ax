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

package ratelimiter

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTokenBucket(t *testing.T) {
	b := NewTokenBucket(10, 5)
	t0 := time.Unix(100, 0)
	if !b.AllowN(t0, 3) || !b.AllowN(t0, 2) || b.Allow(t0) {
		t.Fatal("burst check failed")
	}
	// Backwards clock must not refill.
	if b.Allow(t0.Add(-time.Second)) {
		t.Fatal("backwards clock refilled")
	}
	// +250ms at 10/s = 2.5 tokens.
	t1 := t0.Add(250 * time.Millisecond)
	if !b.AllowN(t1, 2) || b.Allow(t1) {
		t.Fatal("refill check failed")
	}
}

func TestSlidingWindow(t *testing.T) {
	sw := NewSlidingWindow(3, time.Second)
	t0 := time.Unix(100, 0)
	if !sw.Allow(t0) || !sw.Allow(t0.Add(400*time.Millisecond)) || !sw.Allow(t0.Add(800*time.Millisecond)) {
		t.Fatal("expected first 3 allowed")
	}
	if sw.Allow(t0.Add(900 * time.Millisecond)) {
		t.Fatal("expected 4th denied")
	}
	if !sw.Allow(t0.Add(time.Second)) {
		t.Fatal("expected allowed after first event expired")
	}
	if sw.Allow(t0.Add(1100 * time.Millisecond)) {
		t.Fatal("expected denied")
	}
}

func TestConcurrencyInvariants(t *testing.T) {
	t0 := time.Unix(100, 0)
	tb := NewTokenBucket(1, 20)
	sw := NewSlidingWindow(20, time.Minute)
	var tbOK, swOK atomic.Int32
	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if tb.Allow(t0) {
				tbOK.Add(1)
			}
			if sw.Allow(t0) {
				swOK.Add(1)
			}
		}()
	}
	wg.Wait()
	if tbOK.Load() != 20 || swOK.Load() != 20 {
		t.Fatalf("tbOK=%d swOK=%d want 20", tbOK.Load(), swOK.Load())
	}
}

func TestRegistryAndMiddleware(t *testing.T) {
	t0 := time.Unix(100, 0)
	reg := NewRegistry(func(string) Limiter { return NewTokenBucket(1, 1) })
	if !reg.Allow("a", t0) || reg.Allow("a", t0) || !reg.Allow("b", t0) {
		t.Fatal("per-key isolation failed")
	}
	if reg.Len() != 2 {
		t.Fatalf("Len = %d", reg.Len())
	}
	reg.Allow("b", t0.Add(5*time.Second))
	ev := reg.EvictIdle(t0.Add(10*time.Second), 6*time.Second)
	if ev != 1 || reg.Len() != 1 {
		t.Fatalf("ev=%d len=%d", ev, reg.Len())
	}

	now := t0.Add(20 * time.Second)
	mw := Middleware(reg, func(r *http.Request) string { return r.Header.Get("X-Key") }, func() time.Time { return now })
	h := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }))

	for i, want := range []int{200, 429} {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("X-Key", "client1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("req %d: got %d want %d", i, rec.Code, want)
		}
	}
}
