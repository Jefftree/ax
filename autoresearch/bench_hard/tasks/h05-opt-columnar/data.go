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
	"math/rand"
)

// GenerateRows produces n deterministic synthetic log rows for the given seed.
func GenerateRows(n int, seed int64) []LogRow {
	rng := rand.New(rand.NewSource(seed))
	services := []string{
		"auth", "billing", "catalog", "checkout", "edge", "gateway", "inventory", "media",
		"notify", "orders", "payments", "profile", "recommend", "search", "shipping", "telemetry",
	}
	regions := []string{
		"us-east1", "us-west1", "us-central1", "europe-west1",
		"europe-north1", "asia-east1", "asia-south1", "southamerica-east1",
	}
	paths := make([]string, 200)
	for i := range paths {
		paths[i] = fmt.Sprintf("/api/v1/resource/%03d", i)
	}
	users := make([]string, 20000)
	for i := range users {
		users[i] = fmt.Sprintf("u-%05d", i)
	}
	statuses := []int{200, 200, 200, 200, 200, 201, 204, 400, 401, 403, 404, 429, 500, 502, 503}

	const baseTS int64 = 1700000000
	rows := make([]LogRow, n)
	for i := 0; i < n; i++ {
		// Unsorted timestamps spread over 1 day (86400s).
		ts := baseTS + rng.Int63n(86400)
		// Slightly skewed user distribution so top-K has interesting ties/peaks.
		var u int
		if rng.Intn(5) == 0 {
			u = rng.Intn(500)
		} else {
			u = rng.Intn(len(users))
		}
		lat := int64(200) + rng.Int63n(50000)
		if rng.Intn(20) == 0 {
			lat += rng.Int63n(500000)
		}
		rows[i] = LogRow{
			Timestamp: ts,
			Service:   services[rng.Intn(len(services))],
			Region:    regions[rng.Intn(len(regions))],
			Path:      paths[rng.Intn(len(paths))],
			User:      users[u],
			Status:    statuses[rng.Intn(len(statuses))],
			LatencyUs: lat,
			Bytes:     int64(128) + rng.Int63n(16384),
		}
	}
	return rows
}
