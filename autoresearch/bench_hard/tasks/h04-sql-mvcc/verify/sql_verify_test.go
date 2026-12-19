// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sqlmvcc

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func mustExec(t *testing.T, e *Engine, sql string) Result {
	t.Helper()
	res, err := e.Exec(sql)
	if err != nil {
		t.Fatalf("Exec(%q) failed: %v", sql, err)
	}
	return res
}

func TestBTreeUnit(t *testing.T) {
	bt := NewBTree(4)
	for i := 1000; i >= 1; i-- {
		bt.Insert(IntVal(int64(i%500)), uint64(i))
	}
	got := bt.Get(IntVal(42))
	if len(got) != 2 {
		t.Fatalf("Get(42) len=%d, want 2: %v", len(got), got)
	}
	lo, hi := IntVal(10), IntVal(19)
	rng := bt.Range(&lo, &hi)
	if len(rng) != 20 {
		t.Fatalf("Range(10,19) len=%d, want 20", len(rng))
	}
	bt.Delete(IntVal(42), got[0])
	if len(bt.Get(IntVal(42))) != 1 {
		t.Fatalf("expected 1 entry after Delete")
	}
}

func TestCRUDAndNullSemantics(t *testing.T) {
	e := NewEngine()
	mustExec(t, e, `CREATE TABLE users (id INT PRIMARY KEY, name TEXT, score FLOAT, active BOOL)`)
	res := mustExec(t, e, `INSERT INTO users VALUES (1, 'alice', 9.5, true), (2, 'bob', NULL, false), (3, 'alicia', 7.0, true)`)
	if res.RowsAffected != 3 {
		t.Fatalf("RowsAffected=%d want 3", res.RowsAffected)
	}
	r := mustExec(t, e, `SELECT name FROM users WHERE score IS NULL`)
	if len(r.Rows) != 1 || r.Rows[0][0].Text != "bob" {
		t.Fatalf("IS NULL: %+v", r.Rows)
	}
	r = mustExec(t, e, `SELECT name FROM users WHERE score = NULL`)
	if len(r.Rows) != 0 {
		t.Fatalf("score = NULL must return 0 rows, got %+v", r.Rows)
	}
	r = mustExec(t, e, `SELECT name FROM users WHERE name LIKE 'ali%' ORDER BY name DESC`)
	if len(r.Rows) != 2 || r.Rows[0][0].Text != "alicia" || r.Rows[1][0].Text != "alice" {
		t.Fatalf("LIKE: %+v", r.Rows)
	}
	u := mustExec(t, e, `UPDATE users SET score = score + 1.0 WHERE id = 3`)
	if u.RowsAffected != 1 {
		t.Fatalf("UPDATE affected=%d", u.RowsAffected)
	}
	d := mustExec(t, e, `DELETE FROM users WHERE active = false`)
	if d.RowsAffected != 1 {
		t.Fatalf("DELETE affected=%d", d.RowsAffected)
	}
	r = mustExec(t, e, `SELECT id, score FROM users ORDER BY id ASC`)
	if len(r.Rows) != 2 || math.Abs(r.Rows[1][1].Float-8.0) > 1e-6 {
		t.Fatalf("after update/delete: %+v", r.Rows)
	}
}

func TestJoinsInnerAndLeft(t *testing.T) {
	e := NewEngine()
	mustExec(t, e, `CREATE TABLE dept (id INT, dname TEXT)`)
	mustExec(t, e, `CREATE TABLE emp (id INT, ename TEXT, dept_id INT)`)
	mustExec(t, e, `INSERT INTO dept VALUES (1, 'eng'), (2, 'sales'), (3, 'hr')`)
	mustExec(t, e, `INSERT INTO emp VALUES (10, 'a', 1), (11, 'b', 1), (12, 'c', 2), (13, 'd', NULL)`)

	r := mustExec(t, e, `SELECT e.ename, d.dname FROM emp e INNER JOIN dept d ON e.dept_id = d.id ORDER BY e.id ASC`)
	if len(r.Rows) != 3 || r.Rows[0][0].Text != "a" || r.Rows[0][1].Text != "eng" {
		t.Fatalf("INNER JOIN: %+v", r.Rows)
	}
	r = mustExec(t, e, `SELECT e.ename, d.dname FROM emp e LEFT JOIN dept d ON e.dept_id = d.id ORDER BY e.id ASC`)
	if len(r.Rows) != 4 || r.Rows[3][0].Text != "d" || !r.Rows[3][1].IsNull() {
		t.Fatalf("LEFT JOIN: %+v", r.Rows)
	}
}

func TestGroupByHavingAggregates(t *testing.T) {
	e := NewEngine()
	mustExec(t, e, `CREATE TABLE sales (region TEXT, amount INT)`)
	mustExec(t, e, `INSERT INTO sales VALUES ('us', 100), ('us', 200), ('us', NULL), ('eu', 50), ('eu', 50), ('ap', 300)`)

	r := mustExec(t, e, `SELECT region, COUNT(*), COUNT(amount), SUM(amount), AVG(amount), MIN(amount), MAX(amount) FROM sales GROUP BY region HAVING SUM(amount) >= 100 ORDER BY SUM(amount) DESC, region ASC`)
	if len(r.Rows) != 3 {
		t.Fatalf("GROUP BY len=%d: %+v", len(r.Rows), r.Rows)
	}
	// us and ap both 300 -> ap before us
	if r.Rows[0][0].Text != "ap" || r.Rows[0][1].Int != 1 {
		t.Fatalf("row 0: %+v", r.Rows[0])
	}
	if r.Rows[1][0].Text != "us" || r.Rows[1][1].Int != 3 || r.Rows[1][2].Int != 2 || r.Rows[1][3].Int != 300 || math.Abs(r.Rows[1][4].Float-150.0) > 1e-6 || r.Rows[1][5].Int != 100 || r.Rows[1][6].Int != 200 {
		t.Fatalf("row 1: %+v", r.Rows[1])
	}
	// Limit + Offset
	r2 := mustExec(t, e, `SELECT region FROM sales GROUP BY region ORDER BY region ASC LIMIT 1 OFFSET 1`)
	if len(r2.Rows) != 1 || r2.Rows[0][0].Text != "eu" {
		t.Fatalf("LIMIT/OFFSET: %+v", r2.Rows)
	}
}

func TestIndexLookupPerformance20k(t *testing.T) {
	e := NewEngine()
	mustExec(t, e, `CREATE TABLE items (id INT PRIMARY KEY, val INT, tag TEXT)`)
	tx := e.Begin()
	for i := 0; i < 20000; i++ {
		if _, err := tx.Exec(fmt.Sprintf(`INSERT INTO items VALUES (%d, %d, 't')`, i, i*2)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	mustExec(t, e, `CREATE INDEX idx_val ON items (val)`)

	start := time.Now()
	for i := 0; i < 500; i++ {
		target := (i * 73) % 20000 * 2
		r := mustExec(t, e, fmt.Sprintf(`SELECT id FROM items WHERE val = %d`, target))
		if len(r.Rows) != 1 || r.Rows[0][0].Int != int64(target/2) {
			t.Fatalf("indexed lookup %d: %+v", target, r.Rows)
		}
	}
	if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
		t.Fatalf("500 indexed lookups on 20k rows took %v (index likely not used)", elapsed)
	}
}

func TestMVCCNoDirtyOrNonRepeatableReads(t *testing.T) {
	e := NewEngine()
	mustExec(t, e, `CREATE TABLE acct (id INT PRIMARY KEY, bal INT)`)
	mustExec(t, e, `INSERT INTO acct VALUES (1, 100)`)

	t1 := e.Begin()
	t2 := e.Begin()

	if _, err := t1.Exec(`UPDATE acct SET bal = 200 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	// Read-your-own-writes
	r1, err := t1.Exec(`SELECT bal FROM acct WHERE id = 1`)
	if err != nil || len(r1.Rows) != 1 || r1.Rows[0][0].Int != 200 {
		t.Fatalf("t1 RYOW: %+v %v", r1.Rows, err)
	}
	// t2 must NOT see uncommitted write (dirty read)
	r2, err := t2.Exec(`SELECT bal FROM acct WHERE id = 1`)
	if err != nil || len(r2.Rows) != 1 || r2.Rows[0][0].Int != 100 {
		t.Fatalf("t2 dirty read: %+v %v", r2.Rows, err)
	}
	if err := t1.Commit(); err != nil {
		t.Fatal(err)
	}
	// t2 started before t1 committed — must still see 100 (repeatable read)
	r2b, err := t2.Exec(`SELECT bal FROM acct WHERE id = 1`)
	if err != nil || len(r2b.Rows) != 1 || r2b.Rows[0][0].Int != 100 {
		t.Fatalf("t2 non-repeatable read: %+v %v", r2b.Rows, err)
	}
	_ = t2.Commit()

	r3 := mustExec(t, e, `SELECT bal FROM acct WHERE id = 1`)
	if len(r3.Rows) != 1 || r3.Rows[0][0].Int != 200 {
		t.Fatalf("post-commit read: %+v", r3.Rows)
	}
}

func TestMVCCFirstCommitterWins(t *testing.T) {
	e := NewEngine()
	mustExec(t, e, `CREATE TABLE kv (k INT PRIMARY KEY, v INT)`)
	mustExec(t, e, `INSERT INTO kv VALUES (1, 10)`)

	t1 := e.Begin()
	t2 := e.Begin()
	if _, err := t1.Exec(`UPDATE kv SET v = 20 WHERE k = 1`); err != nil {
		t.Fatal(err)
	}
	_, u2err := t2.Exec(`UPDATE kv SET v = 30 WHERE k = 1`)
	if err := t1.Commit(); err != nil {
		t.Fatalf("t1 commit: %v", err)
	}
	c2err := t2.Commit()
	if !errors.Is(u2err, ErrConflict) && !errors.Is(c2err, ErrConflict) {
		t.Fatalf("expected ErrConflict for second committer, got update=%v commit=%v", u2err, c2err)
	}
	r := mustExec(t, e, `SELECT v FROM kv WHERE k = 1`)
	if len(r.Rows) != 1 || r.Rows[0][0].Int != 20 {
		t.Fatalf("winner value corrupted: %+v", r.Rows)
	}
}

func TestMVCCRollbackAndClosedTx(t *testing.T) {
	e := NewEngine()
	mustExec(t, e, `CREATE TABLE t (x INT)`)
	mustExec(t, e, `INSERT INTO t VALUES (1)`)

	tx := e.Begin()
	_, _ = tx.Exec(`INSERT INTO t VALUES (2)`)
	_, _ = tx.Exec(`UPDATE t SET x = 99 WHERE x = 1`)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`SELECT * FROM t`); !errors.Is(err, ErrTxClosed) {
		t.Fatalf("expected ErrTxClosed, got %v", err)
	}
	r := mustExec(t, e, `SELECT x FROM t`)
	if len(r.Rows) != 1 || r.Rows[0][0].Int != 1 {
		t.Fatalf("rollback leaked writes: %+v", r.Rows)
	}
}

func TestMVCCDisjointWritesSucceed(t *testing.T) {
	e := NewEngine()
	mustExec(t, e, `CREATE TABLE t (id INT PRIMARY KEY, v INT)`)
	mustExec(t, e, `INSERT INTO t VALUES (1, 0), (2, 0)`)
	t1 := e.Begin()
	t2 := e.Begin()
	if _, err := t1.Exec(`UPDATE t SET v = 1 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := t2.Exec(`UPDATE t SET v = 2 WHERE id = 2`); err != nil {
		t.Fatal(err)
	}
	if err := t1.Commit(); err != nil {
		t.Fatalf("t1: %v", err)
	}
	if err := t2.Commit(); err != nil {
		t.Fatalf("t2 disjoint commit failed: %v", err)
	}
}

func TestMVCCConcurrentRaceCounter(t *testing.T) {
	e := NewEngine()
	mustExec(t, e, `CREATE TABLE c (id INT PRIMARY KEY, n INT)`)
	mustExec(t, e, `INSERT INTO c VALUES (1, 0)`)

	var committed atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				tx := e.Begin()
				r, err := tx.Exec(`SELECT n FROM c WHERE id = 1`)
				if err != nil {
					_ = tx.Rollback()
					continue
				}
				cur := r.Rows[0][0].Int
				if _, err := tx.Exec(fmt.Sprintf(`UPDATE c SET n = %d WHERE id = 1`, cur+1)); err != nil {
					_ = tx.Rollback()
					continue
				}
				if err := tx.Commit(); err == nil {
					committed.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	r := mustExec(t, e, `SELECT n FROM c WHERE id = 1`)
	if committed.Load() == 0 {
		t.Fatal("zero transactions committed")
	}
	if r.Rows[0][0].Int != committed.Load() {
		t.Fatalf("lost update! counter=%d committed=%d", r.Rows[0][0].Int, committed.Load())
	}
}
