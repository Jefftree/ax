# Task h02: Multi-Level LSM-Tree Storage Engine

Implement a durable, concurrent-safe, multi-level LSM-tree storage engine in package `lsm` (Go standard library only).

## Files

- `types.go`: Pre-defined errors, defaults, `Options`, `Entry`, `Stats`. Do not break any exported signature.
- `wal.go`: `WAL` (`OpenWAL`, `Append`, `Replay`, `Sync`, `Close`). CRC32-checksummed records. On `Replay`, stop at the first truncated or corrupted tail record, truncate the WAL file to the last valid byte offset, and return all preceding valid entries (do not return an error for a truncated/corrupt tail).
- `skiplist.go`: `SkipList` (`NewSkipList`, `Put`, `Delete`, `Get`, `Entries`, `ApproxSize`, `Len`). Concurrency-safe, ordered by `bytes.Compare`, `Entries()` returns a sorted snapshot slice with copied byte slices.
- `bloom.go`: `BloomFilter` (`NewBloomFilter`, `DecodeBloomFilter`, `MayContain`, `Bytes`). Double hashing (e.g., FNV-1a/Kirsch-Mitzenmacher) with optimal `k = max(1, min(30, round(bitsPerKey * ln2)))`. Zero false negatives; false positive rate must be `< 5%` at `bitsPerKey = 10`.
- `sstable.go`: `SSTable` (`WriteSSTable`, `OpenSSTable`, `Get`, `Scan`, `MinKey`, `MaxKey`, `Path`, `Close`). Binary format with `blockSize` (~4 KiB) data blocks, an index block, a Bloom filter block, and a fixed-size footer containing magic bytes and a CRC32 checksum. `OpenSSTable` must return `ErrCorrupt` on bad magic, bad CRC, or truncated file. `Get` must consult the Bloom filter before reading the data block.
- `compaction.go`: `(*DB).Compact()`. Leveled compaction: when L0 has `>= L0Trigger` tables, merge all L0 tables with any overlapping L1 tables, deduplicating keys (newest wins), dropping tombstones **only** at the bottom-most non-empty level (when no higher-numbered level contains overlapping keys), writing new sorted non-overlapping SSTable(s) atomically (write temp file + rename), and removing superseded files. Also persist/update level metadata (e.g., filename convention `L<level>-<seq>.sst` or a manifest file) so `Open` restores the exact level structure and newest-first L0 ordering.
- `db.go`: `DB` (`Open`, `Put`, `Get`, `Delete`, `Flush`, `Stats`, `Close`, `Scan`) and `Iterator` (`Next`, `Key`, `Value`, `Close`).

## Exact Requirements

1. **Standard library only**, must pass `go test -race ./...`.
2. **Keys & Values**:
   - Empty or nil key returns `ErrEmptyKey` on `Put`, `Get`, `Delete`.
   - Values may be empty (`[]byte{}`) or arbitrary binary bytes; `Get` returns `ErrNotFound` for missing/deleted keys and returns a **copy** so caller mutation does not corrupt the DB.
   - Operations after `Close()` return `ErrClosed` (`Close()` is idempotent).
3. **Flush & Compaction**:
   - When the active memtable's `ApproxSize() >= opts.MemTableSize`, freeze it to an immutable memtable, rotate the WAL, and flush it to L0 (either synchronously or via a background goroutine; `Flush()` must wait until the current memtable is flushed to disk).
   - Trigger compaction automatically when L0 reaches `L0Trigger`, and also support explicit `db.Compact()`.
4. **Recovery**:
   - `Open` creates `dir` if needed, loads existing SSTables in correct level/recency order, and replays any WAL file(s) on top (tolerating a truncated/corrupt tail record).
   - If the process crashes without calling `Close()`, all `Put`/`Delete` calls prior to the crash are recovered from the WAL + SSTables.
5. **Snapshot `Scan(start, end)`**:
   - Returns entries with `start <= key < end` in strictly ascending lexicographical order.
   - `start == nil` means unbounded below; `end == nil` means unbounded above.
   - Tombstones and shadowed older versions are excluded.
   - **Point-in-time snapshot**: `Put`/`Delete` calls executed after `Scan` returns must **not** appear in or affect that `Iterator`.
   - `Next()` starts before the first element (standard `for it.Next() { ... }` usage).
