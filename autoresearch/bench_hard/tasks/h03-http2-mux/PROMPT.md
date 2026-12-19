# Task h03: HTTP/2 Framing, HPACK & Multiplexed Stream Engine

Implement an HTTP/2 framing layer, HPACK header compressor/decompressor, RFC 9113 stream state machine, flow control, and multiplexed connection over `net.Conn` in package `h2mux` (Go standard library only).

## Files

- `types.go`: Pre-defined constants, frame types, flags, error codes, `ProtoError`, `Frame`, `Setting`, `HeaderField`, `StreamState`, and the full RFC 7541 Appendix A `StaticTable`. Do not break any exported signature.
- `frame.go`: `ReadFrame`, `WriteFrame`, `EncodeSettings`, `DecodeSettings`.
- `hpack.go`: `HPACKEncoder`, `HPACKDecoder` (RFC 7541 integer prefix coding, static + dynamic table, dynamic table eviction, dynamic table size update).
- `flow.go`: `FlowWindow` (`NewFlowWindow`, `Available`, `Consume`, `Add`).
- `stream.go`: `Stream` (`NewStream`, `State`, `Transition`, `Headers`, `Read`, `Write`, `CloseWrite`, `Reset`).
- `conn.go`: `Config`, `Conn` (`NewConn`, `OpenStream`, `SendHeaders`, `Ping`, `GoAway`, `Close`).

## Exact Requirements

1. **Standard library only**, must pass `go test -race ./...`.
2. **Framing (`frame.go`)**:
   - 9-byte big-endian header: 24-bit length, 8-bit type, 8-bit flags, 1-bit reserved (ignored on read, 0 on write) + 31-bit stream ID.
   - `ReadFrame` must return `ProtoError{Code: ErrCodeFrameSize}` if `Length > maxFrameSize` (when `maxFrameSize > 0`).
   - `DecodeSettings` must return `ProtoError{Code: ErrCodeFrameSize}` if `len(payload)%6 != 0`.
3. **HPACK (`hpack.go`)**:
   - Implement RFC 7541 **without Huffman encoding** (`H=0` on all emitted strings; if a decoded string has `H=1`, return `ProtoError{Code: ErrCodeCompression}`). This keeps the spec 100% self-contained.
   - Support:
     - Indexed Header Field (`1xxxxxxx`, 7-bit prefix)
     - Literal Header Field with Incremental Indexing (`01xxxxxx`, 6-bit prefix)
     - Literal Header Field without Indexing (`0000xxxx`, 4-bit prefix)
     - Literal Header Field Never Indexed (`0001xxxx`, 4-bit prefix) — use for `Sensitive: true` fields; must NOT be inserted into the dynamic table!
     - Dynamic Table Size Update (`001xxxxx`, 5-bit prefix)
   - Dynamic table entry size = `len(name) + len(value) + 32` (RFC 7541 §4.1). Evict FIFO (oldest at highest index) when inserting exceeds `maxTableSize`. Inserting an entry larger than `maxTableSize` empties the table without error.
   - Encoder must emit indexed representation when an exact `(Name, Value)` match exists in static or dynamic table, and insert non-sensitive misses into the dynamic table (so repeated headers shrink dramatically).
   - Decoder must return `ProtoError{Code: ErrCodeCompression}` on invalid index (0 or out of bounds) or truncated input.
4. **Flow Control (`flow.go`)**:
   - `Consume(n)` deducts `n` if `n >= 0 && available >= n` and returns `true`; otherwise leaves window unchanged and returns `false`.
   - `Add(delta)` rejects `delta <= 0` with `ProtoError{Code: ErrCodeProtocol}` and rejects overflow `available + delta > MaxWindowSize` with `ProtoError{Code: ErrCodeFlowControl}`.
   - On `Conn`, `Stream.Write` must respect **both** the stream send window and the connection send window, splitting writes into `<= MaxFrameSize` DATA frames, and blocking until peer `WINDOW_UPDATE` arrives (or stream/conn closes).
   - When receiving DATA frames, automatically send `WINDOW_UPDATE` on the stream and connection once data is consumed via `Stream.Read` (or as it is buffered/read, so a small initial window like 1024 bytes backpressures the sender until the reader reads!). **Important**: wait to send `WINDOW_UPDATE` until `Stream.Read` consumes bytes so flow-control backpressure actually holds when the peer stops reading.
5. **Stream State Machine (`stream.go`)**:
   - Follow RFC 9113 §5.1 transitions in `Transition(frameType, flags, outbound)`:
     - `StateIdle`: `HEADERS` -> `StateOpen` (or `StateHalfClosedLocal`/`StateHalfClosedRemote` if `FlagEndStream`). `PUSH_PROMISE` -> `StateReservedLocal`/`StateReservedRemote`. `DATA` / `RST_STREAM` -> `ProtoError{Code: ErrCodeProtocol}`.
     - `StateOpen`: `FlagEndStream` on `DATA`/`HEADERS` -> `StateHalfClosedLocal` (outbound) or `StateHalfClosedRemote` (inbound). `RST_STREAM` -> `StateClosed`.
     - `StateHalfClosedLocal`: outbound `DATA`/`HEADERS` -> `ProtoError{Code: ErrCodeStreamClosed}`. Inbound `FlagEndStream` -> `StateClosed`.
     - `StateHalfClosedRemote`: inbound `DATA`/`HEADERS` -> `ProtoError{Code: ErrCodeStreamClosed}`. Outbound `FlagEndStream` -> `StateClosed`.
     - `StateClosed`: `DATA`/`HEADERS` -> `ProtoError{Code: ErrCodeStreamClosed}`. `RST_STREAM`/`WINDOW_UPDATE`/`PRIORITY` tolerated.
6. **Connection (`conn.go`)**:
   - Client sends `ClientPreface` + initial `SETTINGS`; server reads and validates `ClientPreface` (do **not** deadlock over synchronous `net.Pipe()` — send client preface/settings concurrently or write settings asynchronously after checking preface).
   - Respond to non-ACK `SETTINGS` with an empty `SETTINGS` ACK (`FlagAck`), and to non-ACK `PING` with a `PING` ACK echoing the 8-byte payload.
   - `OpenStream` / `SendHeaders` must fragment header blocks exceeding peer `MaxFrameSize` into `HEADERS` (without `FlagEndHeaders`) followed by `CONTINUATION` frames (last with `FlagEndHeaders`).
   - Receiver must reassemble `HEADERS` + `CONTINUATION` blocks before decoding HPACK and invoking `cfg.OnStream(stream)` (in a goroutine so the reader loop never stalls!). If any other frame arrives while expecting `CONTINUATION`, send `GOAWAY(ErrCodeProtocol)` and close.
   - `GoAway(code)` sends `GOAWAY` (8-byte payload: 31-bit `lastStreamID` + 32-bit `errCode`) and causes subsequent `OpenStream` calls to fail, while existing open streams can finish draining.
   - `Stream.Read` returns `io.EOF` once all inbound DATA has been read and the remote side sent `END_STREAM`, or an error if reset/closed.
