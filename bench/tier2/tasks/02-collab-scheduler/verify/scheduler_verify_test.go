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

package scheduler

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestValidation(t *testing.T) {
	s := New(2)
	if err := s.Add(Job{ID: "a"}); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(s.Add(Job{ID: "a"}), ErrDuplicateJob) {
		t.Fatal("expected ErrDuplicateJob")
	}
	_ = s.Add(Job{ID: "b", Deps: []string{"nope"}})
	if !errors.Is(s.Validate(), ErrMissingDep) {
		t.Fatal("expected ErrMissingDep")
	}

	c := New(2)
	_ = c.Add(Job{ID: "a", Deps: []string{"b"}})
	_ = c.Add(Job{ID: "b", Deps: []string{"a"}})
	if !errors.Is(c.Validate(), ErrCycle) {
		t.Fatal("expected ErrCycle")
	}
}

func TestPriorityAndOrder(t *testing.T) {
	s := New(1)
	var order []string
	var mu sync.Mutex
	rec := func(id string) func(context.Context) error {
		return func(context.Context) error {
			mu.Lock()
			order = append(order, id)
			mu.Unlock()
			return nil
		}
	}
	_ = s.Add(Job{ID: "root", Priority: 1, Fn: rec("root")})
	_ = s.Add(Job{ID: "low", Priority: 1, Deps: []string{"root"}, Fn: rec("low")})
	_ = s.Add(Job{ID: "high", Priority: 10, Deps: []string{"root"}, Fn: rec("high")})
	_ = s.Add(Job{ID: "mid", Priority: 5, Deps: []string{"root"}, Fn: rec("mid")})
	res := s.Run(context.Background())
	if !slices.Equal(order, []string{"root", "high", "mid", "low"}) {
		t.Fatalf("order = %v", order)
	}
	for _, id := range order {
		if res[id].Status != StatusSucceeded || res[id].Attempts != 1 {
			t.Fatalf("%s: %+v", id, res[id])
		}
	}
}

func TestConcurrencyLimit(t *testing.T) {
	s := New(3)
	var active, peak atomic.Int32
	for _, id := range []string{"1", "2", "3", "4", "5", "6", "7", "8"} {
		_ = s.Add(Job{ID: id, Fn: func(context.Context) error {
			cur := active.Add(1)
			for {
				p := peak.Load()
				if cur <= p || peak.CompareAndSwap(p, cur) {
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
			active.Add(-1)
			return nil
		}})
	}
	res := s.Run(context.Background())
	if len(res) != 8 {
		t.Fatalf("got %d results", len(res))
	}
	if peak.Load() > 3 {
		t.Fatalf("peak concurrency %d > 3", peak.Load())
	}
}

func TestRetryAndSkip(t *testing.T) {
	s := New(2)
	var tries atomic.Int32
	boom := errors.New("boom")
	_ = s.Add(Job{ID: "flaky", MaxRetries: 2, Fn: func(context.Context) error {
		if tries.Add(1) < 3 {
			return boom
		}
		return nil
	}})
	_ = s.Add(Job{ID: "fail", MaxRetries: 1, Fn: func(context.Context) error { return boom }})
	_ = s.Add(Job{ID: "child", Deps: []string{"fail"}, Fn: func(context.Context) error { return nil }})
	res := s.Run(context.Background())
	if res["flaky"].Status != StatusSucceeded || res["flaky"].Attempts != 3 {
		t.Fatalf("flaky = %+v", res["flaky"])
	}
	if res["fail"].Status != StatusFailed || res["fail"].Attempts != 2 {
		t.Fatalf("fail = %+v", res["fail"])
	}
	if res["child"].Status != StatusSkipped || res["child"].Attempts != 0 {
		t.Fatalf("child = %+v", res["child"])
	}
}

func TestCancel(t *testing.T) {
	s := New(1)
	ctx, cancel := context.WithCancel(context.Background())
	_ = s.Add(Job{ID: "a", Fn: func(c context.Context) error {
		cancel()
		return c.Err()
	}})
	_ = s.Add(Job{ID: "b", Deps: []string{"a"}, Fn: func(context.Context) error { return nil }})
	res := s.Run(ctx)
	if res["a"].Status != StatusCanceled || res["b"].Status != StatusCanceled {
		t.Fatalf("res = %+v", res)
	}
}
