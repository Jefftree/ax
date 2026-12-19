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

package query

import (
	"fmt"
	"math"
	"testing"
)

func sampleTable() Table {
	return Table{
		Columns: []string{"dept", "name", "salary"},
		Rows: []map[string]any{
			{"dept": "eng", "name": "alice", "salary": int64(200)},
			{"dept": "eng", "name": "bob", "salary": int64(150)},
			{"dept": "sales", "name": "carol", "salary": int64(120)},
			{"dept": "sales", "name": "dave", "salary": int64(180)},
			{"dept": "ops", "name": "eve", "salary": int64(100)},
		},
	}
}

func asFloat(v any) float64 {
	switch x := v.(type) {
	case int:
		return float64(x)
	case int64:
		return float64(x)
	case float64:
		return x
	default:
		panic(fmt.Sprintf("not a number: %T %v", v, v))
	}
}

func TestFilterOrderLimit(t *testing.T) {
	rows, err := Execute(sampleTable(), "SELECT name, salary WHERE (dept = 'eng' OR dept = 'sales') AND salary >= 150 ORDER BY salary DESC LIMIT 2")
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(rows) != 2 || rows[0]["name"] != "alice" || rows[1]["name"] != "dave" {
		t.Fatalf("rows = %v", rows)
	}
}

func TestGroupByAggregates(t *testing.T) {
	rows, err := Execute(sampleTable(), "SELECT dept, COUNT(*) AS cnt, SUM(salary) AS total, AVG(salary) AS avg_sal, MIN(salary) AS lo, MAX(salary) AS hi GROUP BY dept ORDER BY dept ASC")
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("len = %d rows=%v", len(rows), rows)
	}
	eng := rows[0]
	if eng["dept"] != "eng" || asFloat(eng["cnt"]) != 2 || asFloat(eng["total"]) != 350 || math.Abs(asFloat(eng["avg_sal"])-175) > 1e-9 || asFloat(eng["lo"]) != 150 || asFloat(eng["hi"]) != 200 {
		t.Fatalf("eng = %v", eng)
	}
}

func TestSyntaxError(t *testing.T) {
	if _, err := Execute(sampleTable(), "SELECT FROM WHERE"); err == nil {
		t.Fatal("expected syntax error")
	}
}
