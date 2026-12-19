# Task 04: Mini SQL-Like Query Engine

Implement an in-memory query engine in package `query`:
- `types.go`: `Table` (`Columns []string`, `Rows []map[string]any`).
- `lexer.go`: Tokenizer (case-insensitive keywords: SELECT, WHERE, AND, OR, GROUP, BY, ORDER, ASC, DESC, LIMIT, AS, COUNT, SUM, AVG, MIN, MAX; identifiers; integer literals; single-quoted strings; operators `=`, `!=`, `<`, `<=`, `>`, `>=`, `(`, `)`, `,`, `*`).
- `parser.go`: Recursive-descent parser into an AST.
- `eval.go`: `Execute(table Table, sql string) ([]map[string]any, error)` supporting projection, `WHERE` (with `AND` binding tighter than `OR` and parentheses), `ORDER BY` (`ASC`/`DESC`), `LIMIT`.
- `agg.go`: `GROUP BY <col>` and aggregates `COUNT(*)`, `SUM(col)`, `AVG(col)`, `MIN(col)`, `MAX(col)` with optional `AS alias`.

Notes:
- Return `int64` for `COUNT(*)`; `float64` for `AVG`; numeric comparisons should handle `int`, `int64`, and `float64` cleanly (convert to `float64` when comparing numbers, preserve `int64` or `float64` for SUM/MIN/MAX).
- Return an error on syntax errors or unknown columns/functions.
- Standard library only; pass `go test -race ./...`.
