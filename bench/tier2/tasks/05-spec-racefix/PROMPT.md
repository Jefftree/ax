# Task 05: Fix 4 Subtle Concurrency Bugs

Package `racefix` (`cache.go` and `pool.go`) has 4 subtle concurrency bugs:
1. A data race under `go test -race` when reading entries concurrently.
2. A lock-ordering deadlock when swapping keys concurrently across shards.
3. A goroutine leak when starting and closing the cache janitor.
4. A stale-read bug in `Pool.GetOrCreate` when `Invalidate` runs while `loader` is executing concurrently (a load started before `Invalidate` must not populate the pool with stale data).

Preserve the public API and pass `go test -race ./...`. Standard library only.
