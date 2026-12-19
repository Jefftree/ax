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

import "testing"

func TestSmoke(t *testing.T) {
	rows := GenerateRows(1000, 1)
	eng := NewEngine(rows)
	if got := eng.CountByServiceAndStatus(1700000000, 1700086400); len(got) == 0 {
		t.Fatal("expected non-empty counts")
	}
	if got := eng.ErrorRateByRegion(1700000000, 1700086400); len(got) == 0 {
		t.Fatal("expected non-empty region error rates")
	}
	if got := eng.TopKPathsByBytes("auth", 200, 5); len(got) != 5 {
		t.Fatalf("expected 5 paths, got %d", len(got))
	}
	if got := eng.LatencyPercentilesByService("us-east1", 1700000000, 1700086400); len(got) == 0 {
		t.Fatal("expected non-empty percentiles")
	}
	if got := eng.TopKUsersByErrorCount(1700000000, 1700086400, 5); len(got) == 0 {
		t.Fatal("expected non-empty top users")
	}
}
