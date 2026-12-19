# Task m02: Multi-Package Multiplexed RPC Stack (`pkg/codec`, `pkg/registry`, `pkg/pool`, `pkg/rpc`)

Implement a concurrent, standard-library-only Go multiplexed binary RPC framework organized across four decoupled packages that all depend ONLY on the frozen exported contract in `pkg/wire/wire.go` (do NOT modify `pkg/wire/wire.go`).

## Package Responsibilities & Exact Specifications

### 1. `pkg/codec` (`pkg/codec/codec.go`) — implements `wire.Codec`
- `NewBinaryCodec(opts Options) *BinaryCodec`:
  - `opts.MaxFrameBytes` defaults to `4 << 20` (4 MiB) when `<= 0`.
  - `opts.CompressThreshold` when `> 0` automatically gzip-compresses any payload with `len(f.Payload) >= CompressThreshold` and sets `wire.FlagCompressed` on the wire. If `f.Flags & wire.FlagCompressed != 0` is already set by the caller, compress regardless of threshold.
- **Big-endian binary wire format**:
  - Outer header (10 bytes): `[Magic:4B (wire.FrameMagic)][Version:1B (wire.ProtocolVersion)][Flags:1B][BodyLen:4B]`
  - Body (`BodyLen` bytes, must be `<= MaxFrameBytes`):
    - `[ID:8B][Status:2B][DeadlineMs:8B][MethodLen:2B][Method bytes][HeaderCount:2B]`
    - For each header (keys sorted lexicographically for deterministic encoding): `[KeyLen:2B][Key bytes][ValLen:2B][Val bytes]`
    - `[PayloadLen:4B][Payload bytes (gzip-compressed when FlagCompressed is set)]`
  - Trailer (4 bytes): `[CRC32-IEEE:4B]` computed over the 10-byte outer header concatenated with the `BodyLen`-byte body.
- `Encode(w io.Writer, f wire.Frame) error`:
  - Validates encoded body length `<= MaxFrameBytes` (returns `wire.ErrFrameTooLarge` if exceeded).
  - Does not mutate caller's `f.Headers` or `f.Payload`.
  - Writes the full encoded frame to `w`.
- `Decode(r io.Reader) (wire.Frame, error)`:
  - Reads the 10-byte outer header; returns `io.EOF` cleanly when zero bytes remain at a frame boundary, or an error wrapping `wire.ErrCorruptFrame` on unexpected EOF / truncated frame.
  - Validates `Magic == wire.FrameMagic` and `Version == wire.ProtocolVersion` (else wraps `wire.ErrCorruptFrame`).
  - Validates `BodyLen <= MaxFrameBytes` (else wraps `wire.ErrFrameTooLarge`).
  - Reads `BodyLen` bytes + 4-byte trailer and verifies CRC32-IEEE checksum (mismatch wraps `wire.ErrCorruptFrame`).
  - Decodes all fields with strict bounds checks (truncated body wraps `wire.ErrCorruptFrame`).
  - If `Flags & wire.FlagCompressed != 0`, gzip-decompresses the payload (enforcing a hard decompressed limit of `MaxFrameBytes`, returning `wire.ErrFrameTooLarge` if exceeded or `wire.ErrCorruptFrame` on invalid gzip) while preserving `Flags` (including `FlagCompressed`) on the returned `wire.Frame` and setting `Payload` to the decompressed bytes.

### 2. `pkg/registry` (`pkg/registry/registry.go`) — implements `wire.Registry`
- `New() *Registry`: returns an empty thread-safe registry (`sync.RWMutex`).
- `Register(service, method string, h wire.Handler) error`:
  - Rejects empty `service`, empty `method`, or `h == nil` with an error.
  - Registers under full key `service + "." + method`.
  - Returns `wire.ErrMethodExists` if already registered.
- `RegisterService(service string, receiver any) error`:
  - Rejects empty `service` or `receiver == nil`.
  - Uses `reflect` to discover all exported methods on `receiver` matching exact signature `func(context.Context, wire.Request) (wire.Response, error)`.
  - Returns an error if zero matching methods exist.
  - Atomically registers all discovered methods under `service + "." + methodName`; if any collides with an existing method, returns `wire.ErrMethodExists` without partially registering any methods.
- `Use(mw ...wire.Middleware)`:
  - Appends non-nil middleware in registration order so the first registered middleware executes outermost (`mw[0](mw[1](handler))`).
- `Dispatch(ctx context.Context, req wire.Request, deadline time.Duration) (wire.Response, error)`:
  - Looks up `req.Method`; returns `wire.ErrMethodNotFound` if unregistered.
  - Deep-clones `req.Headers` and `req.Payload` so handlers/middleware cannot alias caller slices/maps.
  - If `deadline > 0`, derives `ctx, cancel = context.WithTimeout(ctx, deadline)` (respecting any tighter deadline already present on `ctx`).
  - Executes middleware chain around the handler.
  - If the handler returns an error wrapping `context.DeadlineExceeded` (or `ctx.Err() == context.DeadlineExceeded`), wrap with `wire.ErrDeadlineExceeded` (e.g. `fmt.Errorf("%w: %w", wire.ErrDeadlineExceeded, err)`).
- `Methods() []string`: returns lexicographically sorted registered `"Service.Method"` names.

### 3. `pkg/pool` (`pkg/pool/pool.go`) — implements `wire.Transport`
- `New(cfg Config) (*Pool, error)`:
  - Returns an error if `cfg.Dial == nil` or `cfg.Codec == nil`.
  - Defaults: `MaxConns = 2` if `<= 0`; `RetryBackoff = 10*time.Millisecond` if `< 0`; `FailureThreshold = 3` if `<= 0`; `ResetTimeout = 500*time.Millisecond` if `<= 0`; `Now = time.Now` if nil.
- **Multiplexing**:
  - Manages up to `MaxConns` persistent connections (lazily dialed on demand and shared concurrently across callers).
  - Each connection runs a dedicated reader goroutine demultiplexing response frames by `Frame.ID` to pending per-call channels, and serializes writes with a per-connection mutex. Slow calls must NEVER head-of-line block fast concurrent calls on the same connection.
  - Assigns unique monotonic non-zero `Frame.ID` values atomically.
  - If `req.DeadlineMs == 0` and `ctx` has a deadline, sets `req.DeadlineMs = max(1, time.Until(dl).Milliseconds())`.
  - If `ctx` cancels while waiting for a response, removes the pending waiter and returns `ctx.Err()` without tearing down unrelated in-flight calls on that connection.
- **Circuit Breaker**:
  - Starts in `StateClosed`.
  - Consecutive transport/dial errors or `wire.CodeUnavailable` responses reaching `FailureThreshold` trip the breaker to `StateOpen` (recording `openedAt = now()`).
  - While `StateOpen` and `now().Sub(openedAt) < ResetTimeout`, `RoundTrip` immediately returns `wire.ErrCircuitOpen` without dialing or retrying.
  - Once `now().Sub(openedAt) >= ResetTimeout`, `BreakerState()` reports `StateHalfOpen` and `RoundTrip` allows a probe call: success resets consecutive failures to 0 and transitions to `StateClosed`; failure immediately re-opens (`StateOpen`, updating `openedAt = now()`).
  - Application-level errors (`CodeInvalidArgument`, `CodeNotFound`, etc.) do NOT count as transport failures and do NOT trip the breaker.
- **Retry Policy**:
  - Retries up to `MaxRetries` times ONLY on dial/IO transport failures or response frames with `Status == wire.CodeUnavailable` (evicting dead connections and redialing), respecting `RetryBackoff` and `ctx.Done()`.
  - Never retries when `ctx.Err() != nil`, when the circuit breaker is open (`wire.ErrCircuitOpen`), or on non-`CodeUnavailable` application errors.
- `HealthCheck(ctx context.Context) error`: sends a `wire.Frame{Flags: wire.FlagPing}` via a pooled connection and verifies a matching `wire.FlagPong` response with the same `ID`.
- `Close() error`: idempotent; closes all pooled connections and fails any pending waiters with `wire.ErrPoolClosed`.

### 4. `pkg/rpc` (`pkg/rpc/rpc.go`)
- `NewServer(cfg ServerConfig) (*Server, error)`: validates `cfg.Codec != nil` and `cfg.Registry != nil`.
- `Server.ServeConn(ctx context.Context, conn net.Conn) error`:
  - Serves multiplexed frames on a single connection (works over `net.Pipe()` as well as TCP connections).
  - Handles `wire.FlagPing` immediately by replying `wire.Frame{ID: f.ID, Flags: wire.FlagResponse | wire.FlagPong}`.
  - Dispatches each normal request in its own goroutine so slow handlers never block concurrent calls on the same connection; serializes response `Codec.Encode` writes per connection.
  - Propagates `f.DeadlineMs` (when `> 0`) as `time.Duration(f.DeadlineMs) * time.Millisecond` to `Registry.Dispatch`.
  - Maps handler errors to response frames with `Flags: wire.FlagResponse | wire.FlagError` and `Status`:
    - `*wire.RPCError` -> `rpcErr.Code` and `rpcErr.Message`
    - `wire.ErrMethodNotFound` -> `wire.CodeNotFound`
    - `wire.ErrDeadlineExceeded` or `context.DeadlineExceeded` -> `wire.CodeDeadlineExceeded`
    - `context.Canceled` -> `wire.CodeCanceled`
    - anything else -> `wire.CodeInternal`
  - Unblocks reads and drains handler goroutines cleanly on `ctx` cancellation, EOF, or `Close()`.
- `Server.Serve(ctx context.Context, ln net.Listener) error`:
  - Accepts connections concurrently and serves each with `ServeConn`; shuts down cleanly on `ctx` cancellation or `Close()`.
- `Server.Close() error`: idempotent; closes tracked listeners/connections and waits for active goroutines to exit.
- `NewClient(cfg ClientConfig) (*Client, error)`: validates `cfg.Transport != nil`.
- `Client.Call(ctx context.Context, method string, payload []byte, headers map[string]string) (wire.Response, error)`:
  - Sends a request `wire.Frame` via `Transport.RoundTrip`.
  - If response has `FlagError` or `Status != wire.CodeOK`, returns `&wire.RPCError{Code: resp.Status, Message: string(resp.Payload)}`.
  - Otherwise returns `wire.Response{Headers: resp.Headers, Payload: resp.Payload}, nil`.
- `Client.HealthCheck(ctx context.Context) error` and `Client.Close() error`: delegate to `Transport`.

## Constraints
- Go 1.22 standard library only (zero external dependencies).
- Do NOT modify `pkg/wire/wire.go`.
- Must pass `go test -race ./...` cleanly across all packages.
