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
	"sort"
	"strconv"
	"strings"
)

// Engine is a naive log-line-oriented analytics engine (deliberately slow baseline).
// Replace its internals with a fast columnar / dictionary-encoded / parallel layout.
type Engine struct {
	lines []string
}

// NewEngine ingests rows into the engine. Must not mutate the input slice.
func NewEngine(rows []LogRow) *Engine {
	lines := make([]string, len(rows))
	for i, r := range rows {
		lines[i] = fmt.Sprintf("ts=%d service=%s region=%s path=%s user=%s status=%d latency=%d bytes=%d",
			r.Timestamp, r.Service, r.Region, r.Path, r.User, r.Status, r.LatencyUs, r.Bytes)
	}
	return &Engine{lines: lines}
}

func parseLine(line string) map[string]string {
	m := make(map[string]string, 8)
	for _, tok := range strings.Fields(line) {
		k, v, ok := strings.Cut(tok, "=")
		if ok {
			m[k] = v
		}
	}
	return m
}

// CountByServiceAndStatus returns counts for rows with minTS <= Timestamp < maxTS,
// sorted by Service asc, Status asc.
func (e *Engine) CountByServiceAndStatus(minTS, maxTS int64) []GroupCount {
	counts := make(map[string]int64)
	meta := make(map[string]GroupCount)
	for _, line := range e.lines {
		r := parseLine(line)
		ts, _ := strconv.ParseInt(r["ts"], 10, 64)
		if ts < minTS || ts >= maxTS {
			continue
		}
		svc := r["service"]
		st, _ := strconv.Atoi(r["status"])
		key := fmt.Sprintf("%s|%d", svc, st)
		counts[key]++
		meta[key] = GroupCount{Service: svc, Status: st}
	}
	res := make([]GroupCount, 0, len(counts))
	for k, c := range counts {
		m := meta[k]
		m.Count = c
		res = append(res, m)
	}
	sort.Slice(res, func(i, j int) bool {
		if res[i].Service != res[j].Service {
			return res[i].Service < res[j].Service
		}
		return res[i].Status < res[j].Status
	})
	return res
}

// ErrorRateByRegion returns per-region total and error (Status >= 500) counts
// for minTS <= Timestamp < maxTS, sorted by Region asc.
func (e *Engine) ErrorRateByRegion(minTS, maxTS int64) []RegionErrorRate {
	totals := make(map[string]int64)
	errs := make(map[string]int64)
	for _, line := range e.lines {
		r := parseLine(line)
		ts, _ := strconv.ParseInt(r["ts"], 10, 64)
		if ts < minTS || ts >= maxTS {
			continue
		}
		reg := r["region"]
		totals[reg]++
		st, _ := strconv.Atoi(r["status"])
		if st >= 500 {
			errs[reg]++
		}
	}
	res := make([]RegionErrorRate, 0, len(totals))
	for reg, tot := range totals {
		ec := errs[reg]
		res = append(res, RegionErrorRate{
			Region: reg,
			Total:  tot,
			Errors: ec,
			Rate:   float64(ec) / float64(tot),
		})
	}
	sort.Slice(res, func(i, j int) bool { return res[i].Region < res[j].Region })
	return res
}

// TopKPathsByBytes returns the top k paths by summed Bytes for rows matching
// service (or all services if service == "") and Status >= statusMin,
// sorted by TotalBytes desc, Path asc.
func (e *Engine) TopKPathsByBytes(service string, statusMin int, k int) []PathBytes {
	if k <= 0 {
		return nil
	}
	sums := make(map[string]int64)
	for _, line := range e.lines {
		r := parseLine(line)
		if service != "" && r["service"] != service {
			continue
		}
		st, _ := strconv.Atoi(r["status"])
		if st < statusMin {
			continue
		}
		b, _ := strconv.ParseInt(r["bytes"], 10, 64)
		sums[r["path"]] += b
	}
	res := make([]PathBytes, 0, len(sums))
	for p, b := range sums {
		res = append(res, PathBytes{Path: p, TotalBytes: b})
	}
	sort.Slice(res, func(i, j int) bool {
		if res[i].TotalBytes != res[j].TotalBytes {
			return res[i].TotalBytes > res[j].TotalBytes
		}
		return res[i].Path < res[j].Path
	})
	if len(res) > k {
		res = res[:k]
	}
	return res
}

// LatencyPercentilesByService returns exact P50/P95/P99 latency (nearest-rank
// index (p * (n - 1)) / 100 on sorted LatencyUs) per service for rows matching
// region (or all regions if region == "") and minTS <= Timestamp < maxTS,
// sorted by Service asc.
func (e *Engine) LatencyPercentilesByService(region string, minTS, maxTS int64) []ServiceLatency {
	buckets := make(map[string][]int64)
	for _, line := range e.lines {
		r := parseLine(line)
		ts, _ := strconv.ParseInt(r["ts"], 10, 64)
		if ts < minTS || ts >= maxTS {
			continue
		}
		if region != "" && r["region"] != region {
			continue
		}
		lat, _ := strconv.ParseInt(r["latency"], 10, 64)
		svc := r["service"]
		buckets[svc] = append(buckets[svc], lat)
	}
	res := make([]ServiceLatency, 0, len(buckets))
	for svc, vals := range buckets {
		sort.Slice(vals, func(i, j int) bool { return vals[i] < vals[j] })
		n := len(vals)
		res = append(res, ServiceLatency{
			Service: svc,
			Count:   int64(n),
			P50Us:   vals[(50*(n-1))/100],
			P95Us:   vals[(95*(n-1))/100],
			P99Us:   vals[(99*(n-1))/100],
		})
	}
	sort.Slice(res, func(i, j int) bool { return res[i].Service < res[j].Service })
	return res
}

// TopKUsersByErrorCount returns the top k users by error (Status >= 500) count
// for minTS <= Timestamp < maxTS, sorted by Errors desc, User asc.
func (e *Engine) TopKUsersByErrorCount(minTS, maxTS int64, k int) []UserErrors {
	if k <= 0 {
		return nil
	}
	errs := make(map[string]int64)
	for _, line := range e.lines {
		r := parseLine(line)
		ts, _ := strconv.ParseInt(r["ts"], 10, 64)
		if ts < minTS || ts >= maxTS {
			continue
		}
		st, _ := strconv.Atoi(r["status"])
		if st < 500 {
			continue
		}
		errs[r["user"]]++
	}
	res := make([]UserErrors, 0, len(errs))
	for u, c := range errs {
		res = append(res, UserErrors{User: u, Errors: c})
	}
	sort.Slice(res, func(i, j int) bool {
		if res[i].Errors != res[j].Errors {
			return res[i].Errors > res[j].Errors
		}
		return res[i].User < res[j].User
	})
	if len(res) > k {
		res = res[:k]
	}
	return res
}
