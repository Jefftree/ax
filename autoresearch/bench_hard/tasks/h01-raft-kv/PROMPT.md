# Task h01: Raft Consensus & Linearizable KV Store

Implement a Raft consensus module and a linearizable, snapshotting key-value store in package `raftkv` (Go standard library only).

## Files

- `types.go`: Pre-defined exported types, errors, and interfaces. Do not break any exported signature.
- `raft.go`: `Raft`, `NewRaft`, `GetState`, `Start`, `Kill`, `Killed`, persistence via `Persister` (e.g. `encoding/gob`), and the applier goroutine delivering `ApplyMsg` to `applyCh` in strict index order without holding `rf.mu`.
- `election.go`: Randomized election timeouts, heartbeat timer, `RequestVote` handler, and leader election.
- `replication.go`: Log replication, fast conflict backtracking (`ConflictTerm` / `ConflictIndex`), `AppendEntries` handler, and commitment rules (including the Figure 8 rule: a leader only advances `commitIndex` for entries from its *current* term).
- `snapshot.go`: `Snapshot(index int, snapshot []byte)` log compaction and `InstallSnapshot` RPC handling/sending when `nextIndex[peer] <= lastIncludedIndex`.
- `kv.go`: `KVServer` (`NewKVServer`, `Raft`, `Execute`, `Kill`) and `Clerk` (`NewClerk`, `Get`, `Put`, `Append`).

## Exact Requirements

1. **Standard library only**, must compile and pass `go test -race ./...`.
2. **Persistence**: Persist `currentTerm`, `votedFor`, `lastIncludedIndex`, `lastIncludedTerm`, and `log` via `persister.Save(raftState, snapshot)` before responding to RPCs or mutating those fields. Restore from `persister.ReadRaftState()` on `NewRaft` (register `KVOp` with `gob.Register` if using `encoding/gob`).
3. **Timing**: Use an election timeout in roughly `150ms–300ms` (or `200ms–400ms`) and leader heartbeats every `~40ms–60ms` so elections settle in under 1 second under normal conditions without flooding RPCs.
4. **Figure 8 rule**: A leader must never directly commit a log entry from a previous term by counting replicas; it only advances `commitIndex` when a majority holds an entry from `currentTerm`.
5. **Fast backtracking**: Populate `ConflictTerm` and `ConflictIndex` in `AppendEntriesReply` and advance/rewind `nextIndex` accordingly so deeply diverged followers catch up within a few RTTs.
6. **Snapshots**:
   - `Raft.Snapshot(index, snapshot)` discards log entries `<= index`, keeping `lastIncludedIndex`/`lastIncludedTerm` and a dummy sentinel at slice index 0. Ignore stale calls (`index <= lastIncludedIndex`).
   - `InstallSnapshot` installs newer snapshots (`LastIncludedIndex > lastIncludedIndex`), discards covered log entries (or the whole log if the entry at `LastIncludedIndex` mismatches term), and emits `ApplyMsg{SnapshotValid: true, ...}` on `applyCh`.
   - `KVServer` persists both KV state and per-client deduplication table in its snapshot. When `maxRaftState > 0` and `persister.RaftStateSize() >= maxRaftState`, call `rf.Snapshot(lastApplied, data)`. On restart (`NewKVServer`), restore state from `persister.ReadSnapshot()` if non-empty.
7. **Linearizable KV + Deduplication**:
   - `OpGet` returns `""` (and `Err: nil`) for missing keys. `OpPut` overwrites. `OpAppend` appends `req.Value` to the existing value (or sets it if missing).
   - Every `OpPut` / `OpAppend` with the same `(ClientID, Seq)` (or `Seq <= lastSeq[ClientID]`) must execute at most once and return the cached/successful reply without re-applying.
   - `KVServer.Execute` must return `ErrWrongLeader` if not leader or if leadership/term changes before commitment, `ErrTimeout` (or `ctx.Err()`) when `ctx` is canceled, and `ErrClosed` if killed.
   - `Clerk` assigns a unique `ClientID` (e.g. `crypto/rand` or `math/rand`) and monotonically increasing `Seq` starting at 1, remembers the last leader index, and retries across all endpoints on `ErrWrongLeader` / `ErrTimeout` until `ctx` expires.
8. **Clean shutdown**: `Kill()` stops background goroutines promptly and does not block waiting on `applyCh` sends.
