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

// LogRow is a single synthetic HTTP/RPC access log record.
type LogRow struct {
	Timestamp int64  // unix seconds
	Service   string // low cardinality (~16 values)
	Region    string // low cardinality (~8 values)
	Path      string // medium cardinality (~200 values)
	User      string // high cardinality (~20,000 values)
	Status    int    // HTTP status code (200, 201, 204, 400, 401, 403, 404, 429, 500, 502, 503)
	LatencyUs int64  // latency in microseconds
	Bytes     int64  // response payload bytes
}

type GroupCount struct {
	Service string
	Status  int
	Count   int64
}

type RegionErrorRate struct {
	Region string
	Total  int64
	Errors int64 // Status >= 500
	Rate   float64
}

type PathBytes struct {
	Path       string
	TotalBytes int64
}

type ServiceLatency struct {
	Service string
	Count   int64
	P50Us   int64
	P95Us   int64
	P99Us   int64
}

type UserErrors struct {
	User   string
	Errors int64
}
