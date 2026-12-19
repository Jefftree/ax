# Task 03: Rate Limiter Suite

Implement thread-safe rate limiters in package `ratelimiter`:
- `bucket.go`: `Limiter` interface (`Allow(now time.Time) bool`, `AllowN(now time.Time, n int) bool`) and `NewTokenBucket(ratePerSec float64, burst int) *TokenBucket` (starts full at `burst`, refills continuously up to `burst`, never goes backward if `now` moves backward).
- `window.go`: `NewSlidingWindow(limit int, window time.Duration) *SlidingWindow` (exact sliding-window log; allows at most `limit` events in `(now-window, now]`).
- `registry.go`: `NewRegistry(factory func(key string) Limiter) *Registry`, `Allow(key string, now time.Time) bool`, `Len() int`, `EvictIdle(now time.Time, maxIdle time.Duration) int`.
- `middleware.go`: `Middleware(reg *Registry, keyFn func(*http.Request) string, nowFn func() time.Time) func(http.Handler) http.Handler` returning HTTP `429 Too Many Requests` when rejected.

Requirements:
- Standard library only; pass `go test -race ./...`.
- Under concurrent calls at the same timestamp, `TokenBucket` must never allow more than `burst` tokens and `SlidingWindow` must never allow more than `limit`.
