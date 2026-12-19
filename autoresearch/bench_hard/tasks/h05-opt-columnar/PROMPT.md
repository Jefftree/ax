# Task h05: Columnar Analytics Engine Optimization

Optimize the working (but slow) row-oriented log analytics engine in package `columnar` (`engine.go`) without changing any exported types or method signatures in `types.go` or `engine.go`.

## Files

- `types.go`: Pre-defined `LogRow` and query result structs. Do not change.
- `data.go`: Deterministic synthetic data generator `GenerateRows`. Do not change.
- `engine.go`: `Engine` (`NewEngine`, `CountByServiceAndStatus`, `ErrorRateByRegion`, `TopKPathsByBytes`, `LatencyPercentilesByService`, `TopKUsersByErrorCount`). Currently stores raw `logfmt` strings and parses them into a map on every query.
- `engine_test.go`: Smoke test.

## Performance Target & Scoring

- The hidden verifier constructs `Engine` on **500,000** rows (with a hidden seed; `NewEngine` must finish in `< 5s` and must **not** mutate the input `[]LogRow` slice) and runs the **5 queries** with arbitrary parameters (measured with **`GOMAXPROCS=4`**, no `-race` during timing).
- Total wall-clock time for a full 5-query pass (minimum of 3 runs after 1 warmup run) must be **`< 35 ms`** (roughly a ~30–40x speedup over the naive baseline).
- **Correctness is verified first** under `-race` with randomized parameters against an independent reference implementation:
  - Incorrect output -> `SCORE=0.0`
  - Correct output -> smooth partial credit `0.20..0.95` based on latency improvement from baseline down to `35 ms`, and `SCORE=1.0` (`exit 0`) iff `< 35 ms`.
- **Standard library only** (no cgo, no external packages).
- Concurrent calls to query methods on the same `*Engine` must be race-free (do not share mutable scratch buffers across goroutines without `sync.Pool` or per-call allocation).

## Exact Semantics

- All time ranges are half-open: `minTS <= Timestamp < maxTS`.
- `service == ""` in `TopKPathsByBytes` matches all services; `region == ""` in `LatencyPercentilesByService` matches all regions.
- Errors are rows with `Status >= 500`.
- Percentiles are **exact** nearest-rank on sorted `LatencyUs`: `vals[(p * (n - 1)) / 100]` for `p` in `{50, 95, 99}`. (Hint: exact `quickselect` / introselect or radix sort / bounded-range counting avoids `O(n log n)` full comparison sort!)
- Do **not** hardcode query answers or assume `LogRow` cardinality/values beyond arbitrary strings and `int`/`int64` values.
