# Task 06: Optimize Log Line Indexer & Aggregator

Optimize `ParseAndAggregate(lines []string, filterLevel string, substr string) Stats` in `indexer.go`.

Log line format:
`<timestamp> level=<LEVEL> service=<SERVICE> latency_ms=<INT> msg=<REST OF LINE>`

Rules:
- Skip lines that do not match the expected format (missing required fields or non-integer latency).
- If `filterLevel != ""`, include only lines where `level` matches `filterLevel` (case-insensitive).
- If `substr != ""`, include only lines where `msg` contains `substr` (case-insensitive).
- `Stats.Count`: number of matching lines.
- `Stats.ErrorCount`: number of matching lines whose `level` is `ERROR` (case-insensitive).
- `Stats.P95Latency`: 95th percentile latency among matching lines (index `int(float64(len-1)*0.95)` on sorted latencies; 0 if empty).
- `Stats.TopService`: service with the highest count among matching lines (tie-break lexicographically smallest; `""` if empty).

The starter implementation is correct but deliberately slow (compiles a regexp per line and allocates heavily).
Make it pass both correctness tests and the performance target (at least 10x faster than baseline, < 15ms per 20,000-line batch on typical CPU).
Standard library only.
