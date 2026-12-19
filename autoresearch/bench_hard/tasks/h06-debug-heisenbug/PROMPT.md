# Task h06: Debug Concurrent Pub/Sub Message Broker

The `heisenbroker` package is an in-memory concurrent pub/sub message broker with bounded ring-buffer retention, subscriber acknowledgements, message-ID deduplication, and condvar-based `WaitNext`. It compiles, but contains **multiple subtle, interlocking concurrency and correctness bugs** spread across all 6 files (`broker.go`, `topic.go`, `subscriber.go`, `ringbuf.go`, `retention.go`, `dedup.go`).

## Your Goal

Find and fix all bugs while keeping all exported types, functions, methods, and error variables intact (Go standard library only). The hidden verifier runs 8 targeted deterministic and stress tests under `go test -race -timeout 20s` (one per bug class).

## Required Contract

1. **No deadlocks**: Concurrent `Publish` and `Subscribe` / `Unsubscribe` / `Close` across the same or different topics must never deadlock (enforce a strict lock ordering).
2. **Race-free ring buffer**: `Push`, `ReadSince`, `Snapshot`, `Evict`, and `Len` must be completely free of data races under `-race`.
3. **No goroutine leaks on `Unsubscribe`**: If a subscriber's channel is full and it stops reading, calling `Unsubscribe(sub)` must promptly release/exit any blocked delivery goroutines (and `Publish` must never leak goroutines).
4. **Exact ring buffer wrap-around**: When pushing `M > RingCapacity` messages, `Retained(topic)` must contain the exact last `RingCapacity` messages in strictly ascending `Seq` order with no gaps, duplicates, or dropped slots (and `Len() == RingCapacity`).
5. **No lost wakeups in `WaitNext`**: When multiple subscribers are concurrently blocked in `WaitNext(ctx)` on the same topic and a message is published, **all** of them must wake up promptly and receive the message (not just one). Also `WaitNext` must unblock promptly on `ctx` cancellation, `Unsubscribe`, or `Broker.Close()` without leaking goroutines.
6. **Retention preserves unacked messages**: `SweepRetention()` (and background sweeps) must evict expired messages (`Timestamp < now - RetentionTTL`) from the head of each topic's ring buffer, **stopping before** any message with `Seq >= minUnackedSeq` across currently active subscribers (where a subscriber's next unacked seq is `AckedSeq() + 1`). Once all subscribers ack past a message (or unsubscribe), it becomes eligible for eviction.
7. **Dedup TTL expiration & bounded memory**: `DedupCache` must expire entries once `now >= expiresAt` — expired message IDs must be treated as **new** messages (assigned a new `Seq`, not returning the stale `Seq`), and expired entries must be purged (e.g., on `Record`/`Lookup` or `SweepRetention`) so `DedupSize()` does not grow unboundedly.
8. **Safe concurrent `Close()` and `Publish()`**: Calling `Close()` concurrently with `Publish()` and active delivery goroutines must never panic (e.g., send on closed channel) or trigger a data race. After `Close()`, `Publish` and `Subscribe` return `ErrClosed`.
