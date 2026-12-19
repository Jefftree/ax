# Task 01: Concurrent KV Store with WAL, TTL, and HTTP API

Implement a thread-safe in-memory key-value store in package `kvstore` split across four files:
- `storage.go`: `Store`, `Options`, `Open(walPath string, opts Options) (*Store, error)`, `Set`, `Get`, `Delete`, `Keys`, `Close`.
- `wal.go`: Append-only write-ahead log (SET with absolute expiry unix-nano and DELETE). Replayed on `Open`. If `walPath == ""`, run purely in memory.
- `ttl.go`: Expiration helpers using `Options.Now` (defaults to `time.Now`). Expired keys are never returned by `Get` or `Keys`.
- `api.go`: `NewHandler(s *Store) http.Handler`:
  - `GET /kv/{key}` -> `200 OK` with raw value bytes, or `404 Not Found`.
  - `PUT /kv/{key}?ttl=100ms` -> stores body bytes, optional `ttl` duration query param (`400` on invalid duration), returns `204 No Content`.
  - `DELETE /kv/{key}` -> returns `204 No Content`.
  - `GET /kv` -> `200 OK` with JSON array of sorted non-expired keys.

Requirements:
- Standard library only.
- Must pass `go test -race ./...`.
- `Get` must return a copy of the stored slice (mutations by caller must not affect the store).
- `Keys` must return keys sorted lexicographically.
- Values may contain arbitrary bytes (including newlines and NULs) and must survive WAL replay.
