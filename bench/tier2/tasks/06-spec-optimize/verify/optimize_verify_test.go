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

package optimize

import (
	"fmt"
	"testing"
	"time"
)

func buildCorpus(n int) []string {
	levels := []string{"INFO", "WARN", "ERROR", "DEBUG"}
	svcs := []string{"api", "auth", "billing", "worker", "search"}
	msgs := []string{
		"request completed successfully",
		"cache miss for user profile",
		"timeout waiting for upstream db",
		"timeout retrying rpc call",
		"token refreshed",
	}
	lines := make([]string, n)
	for i := range n {
		lines[i] = fmt.Sprintf("2026-01-01T00:00:00Z level=%s service=%s latency_ms=%d msg=%s",
			levels[i%len(levels)],
			svcs[(i*3)%len(svcs)],
			(i*37)%1000,
			msgs[i%len(msgs)],
		)
	}
	return lines
}

func TestCorrectness(t *testing.T) {
	lines := []string{
		"2026-01-01T00:00:00Z level=INFO service=api latency_ms=10 msg=ok timeout",
		"2026-01-01T00:00:01Z level=ERROR service=auth latency_ms=500 msg=TIMEOUT db",
		"malformed line",
		"2026-01-01T00:00:02Z level=ERROR service=api latency_ms=100 msg=timeout rpc",
		"2026-01-01T00:00:03Z level=WARN service=api latency_ms=20 msg=healthy",
	}
	got := ParseAndAggregate(lines, "", "timeout")
	if got.Count != 3 || got.ErrorCount != 2 || got.TopService != "api" || got.P95Latency != 100 {
		t.Fatalf("got %+v", got)
	}
	gotErr := ParseAndAggregate(lines, "error", "")
	if gotErr.Count != 2 || gotErr.ErrorCount != 2 || gotErr.TopService != "api" {
		t.Fatalf("gotErr %+v", gotErr)
	}
	empty := ParseAndAggregate(lines, "FATAL", "")
	if empty != (Stats{}) {
		t.Fatalf("empty = %+v", empty)
	}
}

func TestPerformanceTarget(t *testing.T) {
	const target = 25 * time.Millisecond
	lines := buildCorpus(20000)
	// Warmup
	_ = ParseAndAggregate(lines[:100], "", "timeout")
	start := time.Now()
	st := ParseAndAggregate(lines, "", "timeout")
	elapsed := time.Since(start)
	t.Logf("elapsed=%v target=%v count=%d p95=%d top=%s", elapsed, target, st.Count, st.P95Latency, st.TopService)
	if st.Count == 0 {
		t.Fatal("unexpected zero count")
	}
	if elapsed > target {
		t.Fatalf("too slow: %v > target %v", elapsed, target)
	}
}
