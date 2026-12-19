# Task h04: Transactional In-Memory SQL Engine with MVCC & B-Tree Index

Implement a concurrency-safe transactional in-memory SQL engine with a B-tree index and MVCC snapshot isolation in package `sqlmvcc` (Go standard library only).

## Files

- `types.go`: Pre-defined errors, `ValueKind`, `Value`, constructors, `CompareValues`, `ColumnDef`, `Row`, `Result`. Do not break any exported signature.
- `lexer.go`: `TokenKind`, `Token`, `Tokenize`. Case-insensitive SQL keywords, identifiers, integer/float literals (including negative numbers), single-quoted strings (with `''` escaping), `TRUE`/`FALSE`/`NULL`, operators (`=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `+`, `-`, `*`, `/`), punctuation (`,`, `(`, `)`, `.`, `;`).
- `parser.go`: `Stmt`, `Parse`. Recursive-descent parser (trailing `;` optional).
- `btree.go`: `BTree` (`NewBTree`, `Insert`, `Delete`, `Get`, `Range`). Balanced B-tree mapping `Value` keys to `uint64` row IDs (allowing duplicate keys). `Range(min, max)` returns all row IDs with `min <= key <= max` in sorted key order (`nil` means unbounded). `degree < 2` defaults to e.g. 16.
- `mvcc.go`: `Tx` (`ID`, `Exec`, `Commit`, `Rollback`). MVCC snapshot isolation with first-committer-wins write-write conflict detection.
- `engine.go`: `Engine` (`NewEngine`, `Begin`, `Exec`). `Engine.Exec` runs a single statement in an auto-commit transaction (and also supports `BEGIN`, `COMMIT`, `ROLLBACK` statements on `Tx` — or standalone on `Engine` for convenience).

## Supported SQL Subset

1. `CREATE TABLE name (col TYPE [PRIMARY KEY], ...)`
   - Types: `INT`/`INTEGER`, `FLOAT`/`REAL`, `TEXT`/`VARCHAR`, `BOOL`/`BOOLEAN`.
   - Duplicate table name returns `ErrExists`.
2. `CREATE INDEX idx_name ON table_name (col_name)`
   - Builds a `BTree` index over existing rows and keeps it updated on `INSERT`/`UPDATE`/`DELETE`.
   - Duplicate index name returns `ErrExists`; missing table/column returns `ErrNotFound`.
3. `INSERT INTO table [(col1, col2, ...)] VALUES (v1, v2, ...), ...`
   - Supports multi-row inserts. Omitted columns default to `NULL`.
   - Sets `Result.RowsAffected` to number of inserted rows.
4. `SELECT [expr [AS alias], ...] FROM table [alias] [(INNER|LEFT [OUTER]) JOIN table2 [alias2] ON cond] [WHERE cond] [GROUP BY col, ...] [HAVING cond] [ORDER BY expr [ASC|DESC], ...] [LIMIT n] [OFFSET m]`
   - `*` expands all columns (in table/join order).
   - Qualified names `t.col` (using table name or alias) and unqualified `col`.
   - Arithmetic `+`, `-`, `*`, `/` in projections and `SET`.
   - Predicates in `WHERE`/`ON`/`HAVING`: `AND`, `OR`, `NOT`, parentheses, `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `IS NULL`, `IS NOT NULL`, `LIKE` (`%` = any sequence, `_` = any single char, case-sensitive).
   - **NULL semantics**: any comparison (`=`, `!=`, `<`, `<=`, `>`, `>=`, `LIKE`) involving `NULL` evaluates to unknown/false (never matches `WHERE`/`ON`). Use `IS NULL` / `IS NOT NULL` to test for `NULL`. `NULL` equals `NULL` when grouping in `GROUP BY`.
   - Aggregates: `COUNT(*)`, `COUNT(col)` (ignores `NULL`), `SUM(col)`, `AVG(col)` (returns `KindFloat`, ignores `NULL`, `NULL` if no non-null rows), `MIN(col)`, `MAX(col)` (ignores `NULL`). `COUNT(*)`/`COUNT(col)` return `KindInt` (`0` if empty).
   - **Index acceleration**: Simple `WHERE col = lit` and `WHERE col >= lit AND col <= lit` (or single-sided `<`, `<=`, `>`, `>=`) on an indexed column MUST consult the `BTree` index instead of scanning all rows (verified by running 500 lookups on a 20,000-row table in `< 500ms` under `-race`).
5. `UPDATE table SET col = expr, ... [WHERE cond]`
   - Sets `Result.RowsAffected` to updated row count.
6. `DELETE FROM table [WHERE cond]`
   - Sets `Result.RowsAffected` to deleted row count.
7. `BEGIN`, `COMMIT`, `ROLLBACK` (both via `Engine.Begin()`/`tx.Commit()`/`tx.Rollback()` and SQL strings).

## MVCC Snapshot Isolation Requirements

- Each `Tx` takes a monotonically increasing snapshot timestamp `snapTS` at `Begin()`.
- A transaction sees:
  1. All versions committed with `commitTS <= snapTS` (and not superseded/deleted by a version committed with `commitTS <= snapTS`), AND
  2. Its own uncommitted writes (read-your-own-writes).
- **No dirty reads**: Uncommitted writes of `T1` are invisible to `T2`.
- **No non-repeatable reads / phantom reads**: Writes committed by `T2` after `T1` began are invisible to `T1`.
- **First-committer-wins**: If `T1` and `T2` both modify (UPDATE or DELETE) the same row concurrently (one commits at `commitTS > other.snapTS`), the first to call `Commit()` succeeds and the second MUST return `ErrConflict` (and leave all its writes rolled back). (Detecting at write time or commit time is fine as long as the error wraps/is `ErrConflict` and the second transaction's writes do not leak.)
- `Rollback()` discards all buffered/uncommitted writes of `Tx`. Subsequent `Exec` on a committed or rolled-back `Tx` returns `ErrTxClosed`.
- Must be 100% concurrency-safe and pass `go test -race ./...`.
