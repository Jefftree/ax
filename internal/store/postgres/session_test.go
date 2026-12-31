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

package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func randomHexBytes(t *testing.T, rawBytes int) string {
	t.Helper()
	b := make([]byte, rawBytes)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return hex.EncodeToString(b)
}

func TestListTasksBySessionLongIDMigrationAndPlan(t *testing.T) {
	connURL := emptySchema(t, "ax_tasks_session_id_mig")
	ctx := t.Context()
	pool := openPool(t, connURL)

	migrations, err := fs.Sub(migrationFiles, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	provider, err := newMigrationProvider(ctx, stdlib.OpenDBFromPool(pool), migrations)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.UpTo(ctx, 3); err != nil {
		t.Fatalf("UpTo(3): %v", err)
	}
	if err := provider.Close(); err != nil {
		t.Fatal(err)
	}

	// 20 KiB random hex string exceeds the PostgreSQL btree index entry limit.
	longID := randomHexBytes(t, 10*1024)
	if _, err := pool.Exec(ctx, `
		INSERT INTO tasks (atespace, name, data, saved_at)
		VALUES ('ns-a', 'before-mig', $1::jsonb, clock_timestamp())`,
		fmt.Sprintf(`{"metadata":{"atespace":"ns-a","name":"before-mig"},"spec":{"sessionId":%q}}`, longID)); err != nil {
		t.Fatalf("insert pre-migration task: %v", err)
	}

	s, err := Open(ctx, connURL, Options{})
	if err != nil {
		t.Fatalf("Open applying migration 4: %v", err)
	}
	defer func() { _ = s.Close() }()

	if err := s.SaveTask(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "ns-b", Name: "after-mig"},
		Spec:     &v1alpha1.TaskSpec{SessionId: longID},
	}); err != nil {
		t.Fatalf("SaveTask post-migration: %v", err)
	}

	got, err := s.ListTasksBySession(ctx, "*", longID, 10, 0)
	if err != nil {
		t.Fatalf("ListTasksBySession: %v", err)
	}
	names := make([]string, len(got))
	for i, task := range got {
		names[i] = task.GetMetadata().GetName()
	}
	if !slices.Equal(names, []string{"after-mig", "before-mig"}) {
		t.Fatalf("ListTasksBySession = %v, want [after-mig before-mig]", names)
	}

	// Verify the planner uses tasks_session_id_idx when sequential scans are off.
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL enable_seqscan = off`); err != nil {
			return err
		}
		rows, err := tx.Query(ctx,
			`EXPLAIN SELECT data FROM tasks WHERE md5(data #>> '{spec,sessionId}') = md5($1) AND data #>> '{spec,sessionId}' = $1 ORDER BY saved_at DESC, atespace, name LIMIT 10`,
			longID)
		if err != nil {
			return err
		}
		lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		plan := strings.Join(lines, "\n")
		if !strings.Contains(plan, "tasks_session_id_idx") {
			return fmt.Errorf("expected query plan to use tasks_session_id_idx, got:\n%s", plan)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestSessionLockTimeoutAndContextCancel(t *testing.T) {
	s := openTest(t, Options{})
	ctx := t.Context()
	ss := s.Sessions()

	if _, err := ss.Create(ctx, &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "locked"}}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	holder, err := pgx.Connect(ctx, testURL(t))
	if err != nil {
		t.Fatalf("Connect holder: %v", err)
	}
	defer func() { _ = holder.Close(context.Background()) }()
	tx, err := holder.Begin(ctx)
	if err != nil {
		t.Fatalf("holder Begin: %v", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	var uid string
	if err := tx.QueryRow(ctx, `SELECT uid FROM session_logs WHERE atespace = 'default' AND name = 'locked' FOR UPDATE`).Scan(&uid); err != nil {
		t.Fatalf("holder lock: %v", err)
	}

	// Caller context deadline is returned directly, not converted to ErrSessionBusy.
	shortCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	_, err = ss.AppendEvent(shortCtx, store.AppendEventParams{
		SessionName: "locked",
		Event:       &v1alpha1.SessionEvent{Type: "note"},
	})
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, store.ErrSessionBusy) {
		t.Fatalf("AppendEvent with short ctx = %v, want DeadlineExceeded (not ErrSessionBusy)", err)
	}

	// Longer caller context hits Postgres 2s lock_timeout and returns ErrSessionBusy.
	longCtx, cancelLong := context.WithTimeout(ctx, 6*time.Second)
	defer cancelLong()
	_, err = ss.AppendEvent(longCtx, store.AppendEventParams{
		SessionName: "locked",
		Event:       &v1alpha1.SessionEvent{Type: "note"},
	})
	if !errors.Is(err, store.ErrSessionBusy) {
		t.Fatalf("AppendEvent lock timeout = %v, want ErrSessionBusy", err)
	}
}

func TestSessionDeleteExpiredSkipLockedOrdering(t *testing.T) {
	s := openTest(t, Options{})
	ctx := t.Context()
	ss := s.Sessions()

	for _, tc := range []struct {
		name string
		ttl  time.Duration
	}{
		{"oldest", 300 * time.Millisecond},
		{"second", 450 * time.Millisecond},
		{"third", 600 * time.Millisecond},
	} {
		if _, err := ss.Create(ctx, &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Name: tc.name},
			Spec:     &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(time.Now().Add(tc.ttl))},
		}); err != nil {
			t.Fatalf("Create %s: %v", tc.name, err)
		}
	}
	expired := false
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := ss.Get(ctx, "default", "third"); errors.Is(err, store.ErrNotFound) {
			expired = true
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !expired {
		t.Fatal("session third did not expire before deadline")
	}

	// Lock "oldest" in a separate transaction so DeleteExpired skips it.
	holder, err := pgx.Connect(ctx, testURL(t))
	if err != nil {
		t.Fatalf("Connect holder: %v", err)
	}
	defer func() { _ = holder.Close(context.Background()) }()
	tx, err := holder.Begin(ctx)
	if err != nil {
		t.Fatalf("holder Begin: %v", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `SELECT 1 FROM session_logs WHERE atespace = 'default' AND name = 'oldest' FOR UPDATE`); err != nil {
		t.Fatalf("lock oldest: %v", err)
	}

	// DeleteExpired(1) must skip locked "oldest" and delete "second" (next oldest).
	n, err := ss.DeleteExpired(ctx, 1)
	if err != nil || n != 1 {
		t.Fatalf("DeleteExpired(1) = %d, %v; want 1, nil", n, err)
	}
	remaining := func() []string {
		t.Helper()
		rows, err := s.pool.Query(ctx, `SELECT name FROM session_logs ORDER BY name`)
		if err != nil {
			t.Fatal(err)
		}
		names, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		return names
	}
	if got := remaining(); !slices.Equal(got, []string{"oldest", "third"}) {
		t.Fatalf("remaining after DeleteExpired(1) = %v, want [oldest third]", got)
	}

	// Release the lock on "oldest"; the next DeleteExpired(1) deletes "oldest" before "third".
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback holder: %v", err)
	}
	n, err = ss.DeleteExpired(ctx, 1)
	if err != nil || n != 1 {
		t.Fatalf("DeleteExpired(1) after unlock = %d, %v; want 1, nil", n, err)
	}
	if got := remaining(); !slices.Equal(got, []string{"third"}) {
		t.Fatalf("remaining after second sweep = %v, want [third]", got)
	}

	n, err = ss.DeleteExpired(ctx, 10)
	if err != nil || n != 1 {
		t.Fatalf("DeleteExpired(10) = %d, %v; want 1, nil", n, err)
	}
	if got := remaining(); len(got) != 0 {
		t.Fatalf("remaining after third sweep = %v, want empty", got)
	}
}

func TestSessionWriteSemaphorePreservesPoolHeadroom(t *testing.T) {
	u, err := url.Parse(testURL(t))
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("pool_max_conns", "4")
	u.RawQuery = q.Encode()

	ctx := t.Context()
	s, err := Open(ctx, u.String(), Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = s.Close() }()
	if _, err := s.pool.Exec(ctx, `TRUNCATE session_log_events, session_logs`); err != nil {
		t.Fatal(err)
	}
	if got := cap(s.sessionSem); got != 2 {
		t.Fatalf("cap(sessionSem) = %d, want 2", got)
	}
	ss := s.Sessions()
	if _, err := ss.Create(ctx, &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "hot"}}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	holder, err := pgx.Connect(ctx, testURL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Close(context.Background()) }()
	tx, err := holder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `SELECT 1 FROM session_logs WHERE atespace = 'default' AND name = 'hot' FOR UPDATE`); err != nil {
		t.Fatal(err)
	}

	waitCtx, cancelWaiters := context.WithCancel(ctx)
	defer cancelWaiters()
	var wg sync.WaitGroup
	for range cap(s.sessionSem) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = ss.AppendEvent(waitCtx, store.AppendEventParams{
				SessionName: "hot",
				Event:       &v1alpha1.SessionEvent{Type: "note"},
			})
		}()
	}

	deadline := time.Now().Add(2 * time.Second)
	for len(s.sessionSem) < cap(s.sessionSem) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if len(s.sessionSem) != cap(s.sessionSem) {
		t.Fatalf("semaphore len = %d, want %d", len(s.sessionSem), cap(s.sessionSem))
	}

	// Non-write operations still succeed while the write semaphore is full.
	readCtx, cancelRead := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancelRead()
	if _, err := ss.Get(readCtx, "default", "hot"); err != nil {
		t.Fatalf("Get while write semaphore full: %v", err)
	}
	if _, _, err := ss.List(readCtx, "*", 10, 0, 0); err != nil {
		t.Fatalf("List while write semaphore full: %v", err)
	}

	// An extra write waiter is rejected when its context expires without taking a pool conn.
	extraCtx, cancelExtra := context.WithTimeout(ctx, 80*time.Millisecond)
	defer cancelExtra()
	if _, err := ss.AppendEvent(extraCtx, store.AppendEventParams{
		SessionName: "hot",
		Event:       &v1alpha1.SessionEvent{Type: "note"},
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("extra AppendEvent = %v, want DeadlineExceeded", err)
	}

	cancelWaiters()
	wg.Wait()
}

func TestSessionListEarlyCloseReleasesConn(t *testing.T) {
	s := openTest(t, Options{})
	ctx := t.Context()
	ss := s.Sessions()

	for i := range 25 {
		if _, err := ss.Create(ctx, &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Name: fmt.Sprintf("s-%02d", i)},
			Spec:     &v1alpha1.SessionSpec{DisplayName: strings.Repeat("d", 100)},
		}); err != nil {
			t.Fatalf("Create %d: %v", i, err)
		}
	}
	for i := range 25 {
		if _, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "s-00",
			Event:       &v1alpha1.SessionEvent{Type: "note", BlobRef: strings.Repeat("b", 100+i)},
		}); err != nil {
			t.Fatalf("AppendEvent %d: %v", i, err)
		}
	}

	if items, more, err := ss.List(ctx, "*", 25, 0, 1); err != nil || !more || len(items) != 1 {
		t.Fatalf("List early close = %d, %v, %v", len(items), more, err)
	}
	if res, err := ss.ListEvents(ctx, store.ListEventsParams{SessionName: "s-00", Limit: 25, MaxBytes: 1}); err != nil || !res.HasMore || len(res.Events) != 1 {
		t.Fatalf("ListEvents early close = %d, %v, %v", len(res.Events), res.HasMore, err)
	}
	if acquired := s.pool.Stat().AcquiredConns(); acquired != 0 {
		t.Fatalf("AcquiredConns = %d, want 0 after early close", acquired)
	}
}

func TestSessionListEventsKeysetBatching(t *testing.T) {
	s := openTest(t, Options{})
	ctx := t.Context()
	ss := s.Sessions()
	const maxBytes = 3 * 1024 * 1024

	for _, n := range []int{15, 16, 17, 50} {
		name := fmt.Sprintf("small-%d", n)
		if _, err := ss.Create(ctx, &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: name}}); err != nil {
			t.Fatalf("Create %s: %v", name, err)
		}
		for range n {
			if _, err := ss.AppendEvent(ctx, store.AppendEventParams{
				SessionName: name,
				Event:       &v1alpha1.SessionEvent{Type: "note"},
			}); err != nil {
				t.Fatalf("AppendEvent %s: %v", name, err)
			}
		}

		res, err := ss.ListEvents(ctx, store.ListEventsParams{SessionName: name, Limit: int64(n), MaxBytes: maxBytes})
		if err != nil || res.HasMore || len(res.Events) != n {
			t.Fatalf("%s limit=%d: got len=%d hasMore=%v err=%v", name, n, len(res.Events), res.HasMore, err)
		}
		for i, ev := range res.Events {
			if ev.Seq != int64(i+1) {
				t.Fatalf("%s[%d].Seq = %d, want %d", name, i, ev.Seq, i+1)
			}
		}

		resMinus, err := ss.ListEvents(ctx, store.ListEventsParams{SessionName: name, Limit: int64(n - 1), MaxBytes: maxBytes})
		if err != nil || !resMinus.HasMore || len(resMinus.Events) != n-1 {
			t.Fatalf("%s limit=%d: got len=%d hasMore=%v err=%v", name, n-1, len(resMinus.Events), resMinus.HasMore, err)
		}

		all, err := ss.ListEvents(ctx, store.ListEventsParams{SessionName: name, Limit: 1000, MaxBytes: maxBytes})
		if err != nil || all.HasMore || len(all.Events) != n {
			t.Fatalf("%s limit=1000: got len=%d hasMore=%v err=%v", name, len(all.Events), all.HasMore, err)
		}
	}

	// 20 x 256 KiB events with page_size=1000 return all 20 across pages with no skips or duplicates.
	if _, err := ss.Create(ctx, &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "large-20"}}); err != nil {
		t.Fatalf("Create large-20: %v", err)
	}
	payload, err := structpb.NewStruct(map[string]any{
		"s": strings.Repeat("a", apivalidation.MaxSessionEventPayloadBytes-8),
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		if _, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "large-20",
			Event:       &v1alpha1.SessionEvent{Type: "note", Payload: payload},
		}); err != nil {
			t.Fatalf("AppendEvent large %d: %v", i, err)
		}
	}
	var (
		gotSeqs  []int64
		afterSeq int64
		pages    int
	)
	for {
		res, err := ss.ListEvents(ctx, store.ListEventsParams{
			SessionName: "large-20",
			AfterSeq:    afterSeq,
			Limit:       1000,
			MaxBytes:    maxBytes,
		})
		if err != nil {
			t.Fatalf("ListEvents large page %d: %v", pages, err)
		}
		pages++
		for _, ev := range res.Events {
			gotSeqs = append(gotSeqs, ev.Seq)
			afterSeq = ev.Seq
		}
		if !res.HasMore {
			break
		}
	}
	if pages < 2 || len(gotSeqs) != 20 {
		t.Fatalf("large-20: pages=%d len=%d, want pages>=2 len=20", pages, len(gotSeqs))
	}
	for i, seq := range gotSeqs {
		if seq != int64(i+1) {
			t.Fatalf("large-20[%d] = %d, want %d", i, seq, i+1)
		}
	}
	if acquired := s.pool.Stat().AcquiredConns(); acquired != 0 {
		t.Fatalf("AcquiredConns = %d, want 0", acquired)
	}
}

func TestSessionDeleteExpiredChunkedAndSkipLocked(t *testing.T) {
	s := openTest(t, Options{})
	ctx := t.Context()
	ps := s.Sessions().(*sessionStore)
	ps.deleteChunkSize = 3

	lockedSess, err := ps.Create(ctx, &v1alpha1.Session{
		Metadata: &v1alpha1.ObjectMeta{Name: "locked"},
		Spec:     &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(time.Now().Add(300 * time.Millisecond))},
	})
	if err != nil {
		t.Fatalf("Create locked: %v", err)
	}
	chunkedSess, err := ps.Create(ctx, &v1alpha1.Session{
		Metadata: &v1alpha1.ObjectMeta{Name: "chunked"},
		Spec:     &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(time.Now().Add(450 * time.Millisecond))},
	})
	if err != nil {
		t.Fatalf("Create chunked: %v", err)
	}
	for i := range 2 {
		if _, err := ps.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "locked",
			Event:       &v1alpha1.SessionEvent{Type: fmt.Sprintf("l-%d", i)},
		}); err != nil {
			t.Fatalf("AppendEvent locked %d: %v", i, err)
		}
	}
	for i := range 10 {
		if _, err := ps.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "chunked",
			Event:       &v1alpha1.SessionEvent{Type: fmt.Sprintf("c-%d", i)},
		}); err != nil {
			t.Fatalf("AppendEvent chunked %d: %v", i, err)
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := ps.Get(ctx, "default", "chunked"); errors.Is(err, store.ErrNotFound) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("chunked session did not expire before deadline")
		}
		time.Sleep(15 * time.Millisecond)
	}

	holder, err := pgx.Connect(ctx, testURL(t))
	if err != nil {
		t.Fatalf("Connect holder: %v", err)
	}
	defer func() { _ = holder.Close(context.Background()) }()
	tx, err := holder.Begin(ctx)
	if err != nil {
		t.Fatalf("holder Begin: %v", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `SELECT 1 FROM session_logs WHERE uid = $1 FOR UPDATE`, lockedSess.Metadata.Uid); err != nil {
		t.Fatalf("lock victim: %v", err)
	}

	n, err := ps.DeleteExpired(ctx, 10)
	if err != nil || n != 1 {
		t.Fatalf("DeleteExpired(10) = %d, %v; want 1, nil", n, err)
	}

	countEvents := func(uid string) int {
		t.Helper()
		var cnt int
		if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM session_log_events WHERE session_uid = $1`, uid).Scan(&cnt); err != nil {
			t.Fatal(err)
		}
		return cnt
	}
	if got := countEvents(chunkedSess.Metadata.Uid); got != 0 {
		t.Fatalf("chunked remaining events = %d, want 0", got)
	}
	if got := countEvents(lockedSess.Metadata.Uid); got != 2 {
		t.Fatalf("locked remaining events = %d, want 2", got)
	}
}

func TestSessionSemaphoreWaitTimeoutAndCancel(t *testing.T) {
	ps := &sessionStore{
		sem:             make(chan struct{}, 1),
		lockWaitTimeout: 40 * time.Millisecond,
	}
	ps.sem <- struct{}{}

	start := time.Now()
	if _, err := ps.acquire(t.Context()); !errors.Is(err, store.ErrSessionBusy) {
		t.Fatalf("acquire on full semaphore = %v, want ErrSessionBusy", err)
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("acquire took %v, want bounded wait near 40ms", elapsed)
	}

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ps.acquire(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("acquire with canceled ctx (full) = %v, want context.Canceled", err)
	}

	ps.lockWaitTimeout = 2 * time.Second
	waitCtx, cancelWait := context.WithCancel(t.Context())
	go func() {
		time.Sleep(25 * time.Millisecond)
		cancelWait()
	}()
	if _, err := ps.acquire(waitCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("acquire canceled while waiting = %v, want context.Canceled", err)
	}

	<-ps.sem
	if _, err := ps.acquire(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("acquire with canceled ctx (empty) = %v, want context.Canceled", err)
	}
}
