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

package board

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestMemoryStorePostReadSubscribe(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore()
	defer st.Close()

	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	chA, err := st.Subscribe(subCtx, "@worker-a")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	e1, err := st.Post(ctx, Entry{Kind: KindFinding, From: "coord", Body: "use sync.RWMutex"})
	if err != nil || e1.Seq != 1 {
		t.Fatalf("post e1: %v seq=%d", err, e1.Seq)
	}
	_, err = st.Post(ctx, Entry{Kind: KindMessage, From: "coord", To: "@worker-b", Body: "for b"})
	if err != nil {
		t.Fatalf("post e2: %v", err)
	}
	e3, err := st.Post(ctx, Entry{Kind: KindMessage, From: "coord", To: "@worker-a", Body: "for a"})
	if err != nil || e3.Seq != 3 {
		t.Fatalf("post e3: %v", err)
	}

	// Subscriber for worker-a should receive e1 (broadcast finding) and e3 (targeted), skipping e2.
	got1 := <-chA
	got2 := <-chA
	if got1.Seq != 1 || got2.Seq != 3 {
		t.Fatalf("unexpected subscription seqs: %d, %d", got1.Seq, got2.Seq)
	}

	// Cancel closes subscriber channel.
	cancel()
	select {
	case _, ok := <-chA:
		if ok {
			t.Fatal("expected closed channel after cancel")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for subscription close")
	}

	// Read with filter.
	msgs, err := st.Read(ctx, 1, Filter{Kind: KindMessage, To: "worker-a"})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(msgs) != 1 || msgs[0].Seq != 3 {
		t.Fatalf("unexpected filtered read: %+v", msgs)
	}

	// Read with ExcludeFrom skips self-authored entries.
	if _, err := st.Post(ctx, Entry{Kind: KindFinding, From: "worker-a", Body: "self finding"}); err != nil {
		t.Fatalf("post e4: %v", err)
	}
	others, err := st.Read(ctx, 0, Filter{To: "worker-a", ExcludeFrom: "@worker-a"})
	if err != nil {
		t.Fatalf("read exclude_from: %v", err)
	}
	if len(others) != 2 || others[0].Seq != 1 || others[1].Seq != 3 {
		t.Fatalf("unexpected exclude_from read: %+v", others)
	}
}

func TestMemoryStoreClaimsOverlapAndTTL(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	st := NewMemoryStore().WithClock(func() time.Time { return now })
	defer st.Close()

	if _, err := st.Claim(ctx, "w1", []string{"pkg/kv/storage.go", "pkg/wal"}, 5*time.Minute); err != nil {
		t.Fatalf("w1 claim: %v", err)
	}

	// Overlap with nested file inside claimed directory must fail atomically.
	_, err := st.Claim(ctx, "w2", []string{"pkg/other.go", "pkg/wal/log.go"}, 5*time.Minute)
	var ce *ConflictError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ConflictError, got %v", err)
	}
	if ce.Owner != "w1" || ce.Held != "pkg/wal" {
		t.Fatalf("unexpected conflict details: %+v", ce)
	}

	// Verify atomicity: pkg/other.go was not claimed by w2.
	claims, err := st.ListClaims(ctx)
	if err != nil || len(claims) != 2 {
		t.Fatalf("expected 2 claims, got %+v (err=%v)", claims, err)
	}

	// Same worker can re-claim / extend.
	if _, err := st.Renew(ctx, "w1", []string{"pkg/kv/storage.go"}, 10*time.Minute); err != nil {
		t.Fatalf("renew: %v", err)
	}

	// Advance clock past 5m (pkg/wal expires, pkg/kv/storage.go still active).
	now = now.Add(6 * time.Minute)
	if _, err := st.Claim(ctx, "w2", []string{"pkg/wal/log.go"}, 5*time.Minute); err != nil {
		t.Fatalf("expected w2 to claim expired pkg/wal/log.go: %v", err)
	}
	if _, err := st.Claim(ctx, "w2", []string{"pkg/kv/storage.go"}, 5*time.Minute); !errors.As(err, &ce) {
		t.Fatalf("expected renewed claim to still conflict, got %v", err)
	}

	// Release all for w1.
	if err := st.Release(ctx, "w1", nil); err != nil {
		t.Fatalf("release: %v", err)
	}
	if _, err := st.Claim(ctx, "w2", []string{"pkg/kv/storage.go"}, 5*time.Minute); err != nil {
		t.Fatalf("expected w2 to claim released file: %v", err)
	}
}
