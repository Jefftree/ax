# Task m01: Multi-Package Streaming Pipeline (`pkg/ingest`, `pkg/transform`, `pkg/sink`, `pkg/engine`)

Implement a concurrent, standard-library-only Go streaming data pipeline organized across four decoupled packages that all depend ONLY on the frozen exported interfaces in `pkg/contract/contract.go` (do NOT modify `pkg/contract/contract.go`).

## Package Responsibilities & Exact Specifications

### 1. `pkg/ingest` (`pkg/ingest/ingest.go`) — implements `contract.Source`
- `NewSource(r io.Reader, opts Options) (*Source, error)`:
  - Returns an error if `r == nil` or `opts.Format` is not `FormatJSONL` or `FormatCSV`.
  - `opts.MaxLineBytes` defaults to `1 << 20` (1 MiB) when `<= 0`.
- `Next(ctx context.Context) (contract.Record, error)`:
  - Checks `ctx.Err()` before reading; returns `contract.ErrClosed` if already closed.
  - **JSONL (`FormatJSONL`)**:
    - Reads line-delimited JSON using framing that supports lines larger than 64 KiB up to `MaxLineBytes`.
    - Skips blank/whitespace-only lines.
    - Lines exceeding `MaxLineBytes` are treated as invalid (`contract.ErrInvalidRecord`) without aborting the remaining stream when `SkipInvalid` is true.
    - Each JSON object has fields: `id` (string), `key` (string), `payload` (string converted to raw UTF-8 `[]byte`), `attrs` (`map[string]string`), `timestamp` (optional RFC3339 / RFC3339Nano string; non-empty unparseable timestamp is invalid).
  - **CSV (`FormatCSV`)**:
    - Reads RFC 4180 CSV via `encoding/csv` (handling quoted commas, escaped quotes, and embedded newlines).
    - First row is the header row; columns `id`, `key`, `payload`, `timestamp` populate the matching `Record` fields, and any column prefixed `attr:` (e.g. `attr:env`) populates `Record.Attrs["env"]` when its cell value is non-empty.
    - Data rows with wrong field count or invalid non-empty RFC3339/RFC3339Nano `timestamp` are treated as invalid (`contract.ErrInvalidRecord`).
  - **Schema validation**:
    - `Schema.RequireID`: `Record.ID` must be non-empty.
    - `Schema.RequireKey`: `Record.Key` must be non-empty.
    - `Schema.RequiredAttrs`: every listed key must exist in `Record.Attrs` with a non-empty value.
    - `Schema.MaxPayloadBytes`: if `> 0`, `len(Record.Payload) <= MaxPayloadBytes`.
    - Any violation wraps `contract.ErrInvalidRecord`.
  - **Invalid record handling**:
    - If `opts.SkipInvalid` is false, `Next` returns an error wrapping `contract.ErrInvalidRecord`.
    - If `opts.SkipInvalid` is true, `Next` increments `Skipped()`, invokes `opts.OnInvalid(raw, err)` if non-nil, and advances to the next record until a valid record or `io.EOF`.
- `Skipped() int64`: thread-safe count of skipped invalid records.
- `Close() error`: idempotent; closes underlying `io.Closer` if `r` implements `io.Closer`.

### 2. `pkg/transform` (`pkg/transform/transform.go`) — implements `contract.Processor`
All processors must be concurrency-safe (`-race` clean), respect `ctx.Err()`, and NEVER mutate the caller's input `Record.Payload` or `Record.Attrs` map in place (always clone before modifying).
- `NewDedupProcessor(name string, window time.Duration, maxEntries int, now func() time.Time) *DedupProcessor`:
  - Deduplicates by `rec.Key` (falling back to `rec.ID` when `rec.Key == ""`).
  - `now` defaults to `time.Now` when nil.
  - If the key was seen within `window` (`now().Sub(lastSeen) < window`, or forever when `window <= 0`), returns `contract.Record{}, contract.ErrDrop`.
  - Otherwise records `now()` as `lastSeen` and returns `rec.Clone(), nil`.
  - If `maxEntries > 0`, first evicts expired entries; if still at `>= maxEntries`, evicts the oldest entry (earliest `lastSeen`) before inserting the new key.
- `NewEnrichProcessor(name string, staticAttrs map[string]string, fn func(context.Context, contract.Record) (map[string]string, error)) *EnrichProcessor`:
  - Makes a defensive copy of `staticAttrs` at construction.
  - On `Process`: clones `rec`, ensures `Attrs` map is initialized, applies `staticAttrs`, then if `fn != nil` invokes `fn(ctx, out)` and merges returned attributes (overwriting existing keys). Propagates any error from `fn`.
- `NewFilterProcessor(name string, pred func(contract.Record) bool) *FilterProcessor`:
  - Returns `contract.Record{}, contract.ErrDrop` if `pred != nil && !pred(rec)`, else `rec.Clone(), nil`.
- `NewChain(name string, stages ...contract.Processor) *Chain`:
  - Runs each non-nil stage in order, passing the output of stage `i` to stage `i+1`, short-circuiting immediately on `ctx.Err()`, `contract.ErrDrop`, or any error.

### 3. `pkg/sink` (`pkg/sink/sink.go`) — implements `contract.Sink`
- `NewBatchSink(writer WriterFunc, opts Options) (*BatchSink, error)`:
  - Returns an error if `writer == nil`.
  - Defaults: `BatchSize = 16` if `<= 0`; `RetryBackoff = 5*time.Millisecond` if `< 0`; `Now = time.Now` if nil. `MaxRetries` is retries after the first attempt (`0` = 1 total attempt, `2` = up to 3 total attempts).
- `WriteBatch(ctx context.Context, batch []contract.Record) error`:
  - Thread-safe; returns `contract.ErrClosed` if closed.
  - Deep-clones records into the internal buffer; whenever buffered length `>= BatchSize`, flushes full `BatchSize` chunks via `writer`.
- `Flush(ctx context.Context) error`:
  - Flushes all remaining buffered records in chunks of at most `BatchSize`.
  - For each chunk, attempts `writer(ctx, clonedChunk)` up to `1 + MaxRetries` times, waiting `RetryBackoff` between retries (aborting wait immediately on `ctx.Done()`).
  - If a chunk fails all attempts (or `ctx` cancels during retry): appends one `contract.DeadLetter` per record in that chunk (`Record: rec.Clone()`, `Stage: "sink"`, `Reason: lastErr.Error()`, `Attempts: attempts`, `FailedAt: now()`), enforces `MaxDLQ` (if `> 0`, keeps only the most recent `MaxDLQ` entries), removes the failed chunk from the buffer so it is never double-delivered, and returns an error wrapping `contract.ErrDeadLettered` (or `ctx.Err()` if cancelled before any attempt).
- `DeadLetters() []contract.DeadLetter`: returns a deep copy of all captured dead letters (remains readable after `Close()`).
- `Close() error`: idempotent; marks the sink closed.
- `NewAtomicFileWriter(dir string) WriterFunc`:
  - Thread-safe; writes each batch to `<dir>/batch-<6-digit-seq>.jsonl` (one JSON-marshaled `contract.Record` per line) by writing to a temp file in `dir`, calling `Sync()` + `Close()`, and atomically `os.Rename`ing to the final `.jsonl` path (cleaning up the temp file on failure so no partial/temp files are left behind).

### 4. `pkg/engine` (`pkg/engine/engine.go`)
- `New(cfg Config) (*Engine, error)`:
  - Returns an error if `cfg.Source == nil` or `cfg.Sink == nil`.
  - Defaults: `Workers = 4`, `BufferSize = 16`, `BatchSize = 8`, `FlushInterval = 25*time.Millisecond` when `<= 0`.
- `Run(ctx context.Context) (contract.MetricsSnapshot, error)`:
  - Runs three stages connected by bounded channels of capacity `BufferSize`:
    1. Reader pulling from `Source.Next(ctx)` -> increments `Ingested` and `InFlight` -> sends into `inCh`. Stops on `io.EOF`, `ctx.Done()`, or non-EOF source error.
    2. `Workers` concurrent processor goroutines reading `inCh` -> running `Processors` sequentially:
       - `errors.Is(err, contract.ErrDrop)` -> increments `Dropped`, decrements `InFlight`.
       - other `err != nil` -> increments `TransformErr`, decrements `InFlight`, invokes `OnTransformError(rec, stageName, err)` if non-nil, and continues processing remaining records.
       - success -> sends processed record to `outCh`.
    3. Sink flusher reading `outCh`, accumulating up to `BatchSize` records or flushing on `FlushInterval`, calling `Sink.WriteBatch` and final `Sink.Flush`.
  - **Backpressure**: bounded `inCh` and `outCh` throttle `Source.Next` when `Sink` is slow so `InFlight` stays bounded.
  - **Graceful drain**: when `ctx` is cancelled (or `Source` finishes), stop reading new records from `Source`, close `inCh`, let workers drain all already-ingested records to `outCh`, and flush all remaining records through `Sink.WriteBatch` + `Sink.Flush` using a non-cancelled drain context (e.g. `context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)`).
  - **DLQ resilience**: if `Sink.WriteBatch` or `Sink.Flush` returns an error wrapping `contract.ErrDeadLettered`, do NOT abort the pipeline — continue draining remaining records and account dead-lettered vs delivered records accurately using the sink's `DeadLetters()` delta.
  - **Conservation invariant**: when `Run` returns, `InFlight == 0` and `Ingested == Dropped + TransformErr + Delivered + DeadLettered`.
  - Returns `(snapshot, nil)` on clean `io.EOF`, `(snapshot, ctx.Err())` after draining on cancellation, or `(snapshot, sourceOrFatalSinkErr)` on fatal error.
- `Metrics() contract.MetricsSnapshot`: thread-safe live counter snapshot safe to call concurrently with `Run`.

## Constraints
- Go 1.22 standard library only (zero external dependencies).
- Do NOT modify `pkg/contract/contract.go`.
- Must pass `go test -race ./...` cleanly across all packages.
