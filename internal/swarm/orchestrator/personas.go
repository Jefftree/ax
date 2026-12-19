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

package orchestrator

// specPersona defines an orthogonal exploration persona for a speculative worker.
type specPersona struct {
	Name        string
	Instruction string
}

var optSpecPersonas = []specPersona{
	{
		Name:        "Zero-Alloc Columnar / Byte-Scanner",
		Instruction: "Replace row-maps, temporary strings, and regexes with flat typed slices, dictionary-encoded IDs, and custom zero-alloc byte scanning.",
	},
	{
		Name:        "Parallel Sharded Accumulators",
		Instruction: "Partition data into GOMAXPROCS shards with per-worker local accumulators merged once at the end, avoiding lock contention and shared allocations.",
	},
	{
		Name:        "Algorithmic / Index-First",
		Instruction: "Pre-index or pre-aggregate hot dimensions, use radix/bucket/quickselect instead of full sorts, and eliminate redundant passes.",
	},
}

var debugSpecPersonas = []specPersona{
	{
		Name:        "Lock Hierarchy & Lifecycle Auditor",
		Instruction: "Map every lock acquisition order, fix AB/BA deadlocks, channel close races, and goroutine leaks first.",
	},
	{
		Name:        "Data-Race & Invariant Auditor",
		Instruction: "Focus on go test -race memory visibility, ring-buffer wrap-around/off-by-one bugs, condvar spurious/lost wakeups, and TTL/dedup leaks.",
	},
	{
		Name:        "Reproducer-Driven Debugger",
		Instruction: "Immediately write a short targeted -race reproducer test covering every requirement and bug class in PROMPT.md, observe exact failures, and fix systematically (leaving tests clean or removing temporary debug files before calling done).",
	},
}

// speculativePersona returns an orthogonal persona for zero-based worker index i
// (matching spec-1 -> 0, spec-2 -> 1, spec-3 -> 2) tailored to optimization vs
// debug/correctness tasks.
func speculativePersona(workerIdx int, isOpt bool) specPersona {
	if workerIdx < 0 {
		workerIdx = 0
	}
	if isOpt {
		return optSpecPersonas[workerIdx%len(optSpecPersonas)]
	}
	return debugSpecPersonas[workerIdx%len(debugSpecPersonas)]
}
