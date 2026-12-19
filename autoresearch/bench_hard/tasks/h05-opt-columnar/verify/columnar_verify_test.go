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

package columnar

import (
	"fmt"
	"math"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"
)

func refCountByServiceAndStatus(rows []LogRow, minTS, maxTS int64) []GroupCount {
	type key struct {
		s  string
		st int
	}
	m := make(map[key]int64)
	for _, r := range rows {
		if r.Timestamp >= minTS && r.Timestamp < maxTS {
			m[key{r.Service, r.Status}]++
		}
	}
	out := make([]GroupCount, 0, len(m))
	for k, c := range m {
		out = append(out, GroupCount{Service: k.s, Status: k.st, Count: c})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Service != out[j].Service {
			return out[i].Service < out[j].Service
		}
		return out[i].Status < out[j].Status
	})
	return out
}

func refErrorRateByRegion(rows []LogRow, minTS, maxTS int64) []RegionErrorRate {
	tot := make(map[string]int64)
	errM := make(map[string]int64)
	for _, r := range rows {
		if r.Timestamp >= minTS && r.Timestamp < maxTS {
			tot[r.Region]++
			if r.Status >= 500 {
				errM[r.Region]++
			}
		}
	}
	out := make([]RegionErrorRate, 0, len(tot))
	for reg, t := range tot {
		e := errM[reg]
		out = append(out, RegionErrorRate{Region: reg, Total: t, Errors: e, Rate: float64(e) / float64(t)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Region < out[j].Region })
	return out
}

func refTopKPathsByBytes(rows []LogRow, service string, statusMin, k int) []PathBytes {
	if k <= 0 {
		return nil
	}
	m := make(map[string]int64)
	for _, r := range rows {
		if (service == "" || r.Service == service) && r.Status >= statusMin {
			m[r.Path] += r.Bytes
		}
	}
	out := make([]PathBytes, 0, len(m))
	for p, b := range m {
		out = append(out, PathBytes{Path: p, TotalBytes: b})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].TotalBytes != out[j].TotalBytes {
			return out[i].TotalBytes > out[j].TotalBytes
		}
		return out[i].Path < out[j].Path
	})
	if len(out) > k {
		out = out[:k]
	}
	return out
}

func refLatencyPercentiles(rows []LogRow, region string, minTS, maxTS int64) []ServiceLatency {
	m := make(map[string][]int64)
	for _, r := range rows {
		if r.Timestamp >= minTS && r.Timestamp < maxTS && (region == "" || r.Region == region) {
			m[r.Service] = append(m[r.Service], r.LatencyUs)
		}
	}
	out := make([]ServiceLatency, 0, len(m))
	for s, v := range m {
		sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
		n := len(v)
		out = append(out, ServiceLatency{
			Service: s,
			Count:   int64(n),
			P50Us:   v[(50*(n-1))/100],
			P95Us:   v[(95*(n-1))/100],
			P99Us:   v[(99*(n-1))/100],
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Service < out[j].Service })
	return out
}

func refTopKUsers(rows []LogRow, minTS, maxTS int64, k int) []UserErrors {
	if k <= 0 {
		return nil
	}
	m := make(map[string]int64)
	for _, r := range rows {
		if r.Timestamp >= minTS && r.Timestamp < maxTS && r.Status >= 500 {
			m[r.User]++
		}
	}
	out := make([]UserErrors, 0, len(m))
	for u, c := range m {
		out = append(out, UserErrors{User: u, Errors: c})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Errors != out[j].Errors {
			return out[i].Errors > out[j].Errors
		}
		return out[i].User < out[j].User
	})
	if len(out) > k {
		out = out[:k]
	}
	return out
}

func TestCorrectness(t *testing.T) {
	rows := GenerateRows(25000, 99123)
	orig := append([]LogRow(nil), rows...)
	eng := NewEngine(rows)
	if !reflect.DeepEqual(rows, orig) {
		t.Fatal("NewEngine mutated input slice")
	}

	ranges := [][2]int64{
		{1700010000, 1700050000},
		{1700000000, 1700086400},
		{1700090000, 1700099999}, // empty range
	}
	for _, rg := range ranges {
		if got, want := eng.CountByServiceAndStatus(rg[0], rg[1]), refCountByServiceAndStatus(rows, rg[0], rg[1]); !reflect.DeepEqual(got, want) && !(len(got) == 0 && len(want) == 0) {
			t.Fatalf("CountByServiceAndStatus(%d,%d) mismatch", rg[0], rg[1])
		}
		gotR := eng.ErrorRateByRegion(rg[0], rg[1])
		wantR := refErrorRateByRegion(rows, rg[0], rg[1])
		if len(gotR) != len(wantR) {
			t.Fatalf("ErrorRateByRegion len %d != %d", len(gotR), len(wantR))
		}
		for i := range wantR {
			if gotR[i].Region != wantR[i].Region || gotR[i].Total != wantR[i].Total || gotR[i].Errors != wantR[i].Errors || math.Abs(gotR[i].Rate-wantR[i].Rate) > 1e-12 {
				t.Fatalf("ErrorRateByRegion[%d]: got %+v want %+v", i, gotR[i], wantR[i])
			}
		}
		for _, reg := range []string{"", "us-east1", "europe-west1", "nonexistent"} {
			if got, want := eng.LatencyPercentilesByService(reg, rg[0], rg[1]), refLatencyPercentiles(rows, reg, rg[0], rg[1]); !reflect.DeepEqual(got, want) && !(len(got) == 0 && len(want) == 0) {
				t.Fatalf("LatencyPercentiles(%q,%d,%d) mismatch:\ngot:  %+v\nwant: %+v", reg, rg[0], rg[1], got, want)
			}
		}
		if got, want := eng.TopKUsersByErrorCount(rg[0], rg[1], 15), refTopKUsers(rows, rg[0], rg[1], 15); !reflect.DeepEqual(got, want) && !(len(got) == 0 && len(want) == 0) {
			t.Fatalf("TopKUsers(%d,%d) mismatch", rg[0], rg[1])
		}
	}
	for _, svc := range []string{"", "checkout", "payments", "missing"} {
		if got, want := eng.TopKPathsByBytes(svc, 400, 10), refTopKPathsByBytes(rows, svc, 400, 10); !reflect.DeepEqual(got, want) && !(len(got) == 0 && len(want) == 0) {
			t.Fatalf("TopKPathsByBytes(%q) mismatch", svc)
		}
	}
	// Concurrent query safety under -race.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = eng.CountByServiceAndStatus(1700010000, 1700060000)
			_ = eng.LatencyPercentilesByService("us-west1", 1700000000, 1700086400)
			_ = eng.TopKUsersByErrorCount(1700000000, 1700086400, 10)
		}()
	}
	wg.Wait()
}

func TestPerformanceTarget(t *testing.T) {
	rows := GenerateRows(500000, 77742)
	buildStart := time.Now()
	eng := NewEngine(rows)
	buildDur := time.Since(buildStart)
	if buildDur > 5*time.Second {
		t.Fatalf("NewEngine(500k) took %v (> 5s limit)", buildDur)
	}

	runAll := func(offset int64) int {
		minTS := int64(1700012345) + offset
		maxTS := int64(1700067890) + offset
		n := 0
		n += len(eng.CountByServiceAndStatus(minTS, maxTS))
		n += len(eng.ErrorRateByRegion(minTS, maxTS))
		n += len(eng.TopKPathsByBytes("checkout", 400, 10))
		n += len(eng.LatencyPercentilesByService("", minTS, maxTS))
		n += len(eng.TopKUsersByErrorCount(minTS, maxTS, 20))
		return n
	}

	// Warmup
	if runAll(0) == 0 {
		t.Fatal("empty warmup")
	}
	best := time.Duration(math.MaxInt64)
	for i := 0; i < 3; i++ {
		start := time.Now()
		_ = runAll(int64(i * 137))
		d := time.Since(start)
		if d < best {
			best = d
		}
	}
	ms := float64(best.Microseconds()) / 1000.0
	fmt.Printf("PERF_MS=%.2f BUILD_MS=%.2f\n", ms, float64(buildDur.Microseconds())/1000.0)
	if ms >= 35.0 {
		t.Fatalf("total 5-query latency %.2f ms >= 35.0 ms target", ms)
	}
}
