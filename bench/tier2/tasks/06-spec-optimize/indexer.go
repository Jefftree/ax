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
	"regexp"
	"sort"
	"strconv"
	"strings"
)

type Stats struct {
	Count      int
	ErrorCount int
	P95Latency int
	TopService string
}

// ParseAndAggregate is a correct but intentionally slow baseline implementation.
func ParseAndAggregate(lines []string, filterLevel string, substr string) Stats {
	var stats Stats
	var latencies []int
	svcCounts := make(map[string]int)
	wantLevel := strings.ToLower(filterLevel)
	wantSub := strings.ToLower(substr)

	for _, line := range lines {
		re := regexp.MustCompile(`^\S+\s+level=(\S+)\s+service=(\S+)\s+latency_ms=(\d+)\s+msg=(.*)$`)
		m := re.FindStringSubmatch(line)
		if len(m) != 5 {
			continue
		}
		level := strings.ToLower(fmt.Sprintf("%s", m[1]))
		svc := fmt.Sprintf("%s", m[2])
		lat, err := strconv.Atoi(m[3])
		if err != nil {
			continue
		}
		msg := strings.ToLower(fmt.Sprintf("%s", m[4]))
		if wantLevel != "" && level != wantLevel {
			continue
		}
		if wantSub != "" && !strings.Contains(msg, wantSub) {
			continue
		}
		stats.Count++
		if level == "error" {
			stats.ErrorCount++
		}
		latencies = append(latencies, lat)
		svcCounts[svc]++
	}

	if len(latencies) > 0 {
		sort.Ints(latencies)
		idx := int(float64(len(latencies)-1) * 0.95)
		stats.P95Latency = latencies[idx]
	}
	best := -1
	for svc, c := range svcCounts {
		if c > best || (c == best && (stats.TopService == "" || svc < stats.TopService)) {
			best = c
			stats.TopService = svc
		}
	}
	return stats
}
