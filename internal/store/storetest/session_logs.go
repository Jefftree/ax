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

package storetest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func waitUntilSessionExpired(t *testing.T, ctx context.Context, ss store.SessionStore, atespace, name string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		_, err := ss.Get(ctx, atespace, name)
		if errors.Is(err, store.ErrNotFound) {
			return
		}
		if err != nil {
			t.Fatalf("Get(%s/%s) while waiting for expiry: %v", atespace, name, err)
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("session %s/%s did not expire before deadline", atespace, name)
}

func mustStruct(t *testing.T, m map[string]any) *structpb.Struct {
	t.Helper()
	s, err := structpb.NewStruct(m)
	if err != nil {
		t.Fatalf("structpb.NewStruct: %v", err)
	}
	return s
}

func ptrInt64(v int64) *int64 { return &v }

// TestSessionLogs runs the shared conformance suite against a fresh
// store.SessionStore returned by newStore for each subtest.
func TestSessionLogs(t *testing.T, newStore func(t *testing.T) store.SessionStore) {
	t.Helper()

	t.Run("CRUDAndServerAssignedFields", func(t *testing.T) {
		ctx := t.Context()
		ss := newStore(t)

		oldTS := timestamppb.New(time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC))
		input := &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{
				Name:       "sess-1",
				Uid:        "caller-uid",
				Owner:      "caller-owner",
				CreateTime: oldTS,
				UpdateTime: oldTS,
				DeleteTime: oldTS,
				Labels:     map[string]string{"env": "dev"},
			},
			Spec:   &v1alpha1.SessionSpec{DisplayName: "first session"},
			Status: &v1alpha1.SessionStatus{LastSeq: 99},
		}
		created, err := ss.Create(ctx, input)
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		// Caller input is not mutated, and server-assigned fields are replaced.
		if input.Metadata.Uid != "caller-uid" || input.Metadata.Atespace != "" {
			t.Fatalf("Create mutated caller input: %+v", input.Metadata)
		}
		if created.GetMetadata().GetAtespace() != v1alpha1.DefaultAtespace {
			t.Fatalf("atespace = %q, want %q", created.GetMetadata().GetAtespace(), v1alpha1.DefaultAtespace)
		}
		if created.Metadata.Uid == "" || created.Metadata.Uid == "caller-uid" {
			t.Fatalf("uid = %q, want generated UUID", created.Metadata.Uid)
		}
		if created.Metadata.Owner != "" {
			t.Fatalf("owner = %q, want empty", created.Metadata.Owner)
		}
		if created.Metadata.DeleteTime != nil {
			t.Fatalf("delete_time = %v, want nil", created.Metadata.DeleteTime)
		}
		if created.Metadata.CreateTime == nil || proto.Equal(created.Metadata.CreateTime, oldTS) {
			t.Fatalf("create_time = %v, want server timestamp", created.Metadata.CreateTime)
		}
		if !proto.Equal(created.Metadata.UpdateTime, created.Metadata.CreateTime) {
			t.Fatalf("update_time = %v, want create_time %v", created.Metadata.UpdateTime, created.Metadata.CreateTime)
		}
		if created.ApiVersion != v1alpha1.APIVersion || created.Kind != v1alpha1.KindSession {
			t.Fatalf("type meta = (%q, %q), want (%q, %q)", created.ApiVersion, created.Kind, v1alpha1.APIVersion, v1alpha1.KindSession)
		}
		if created.GetStatus().GetLastSeq() != 0 {
			t.Fatalf("last_seq = %d, want 0", created.GetStatus().GetLastSeq())
		}
		if created.GetSpec().GetDisplayName() != "first session" || created.Metadata.Labels["env"] != "dev" {
			t.Fatalf("unexpected created session: %+v", created)
		}

		// Mutating returned proto does not affect subsequent reads.
		created.Spec.DisplayName = "mutated"
		created.Metadata.Labels["env"] = "prod"
		got, err := ss.Get(ctx, "", "sess-1")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.GetSpec().GetDisplayName() != "first session" || got.Metadata.Labels["env"] != "dev" {
			t.Fatalf("Get saw caller mutation: %+v", got)
		}

		// Duplicate create returns ErrSessionExists.
		if _, err := ss.Create(ctx, &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "sess-1"},
		}); !errors.Is(err, store.ErrSessionExists) {
			t.Fatalf("duplicate Create = %v, want ErrSessionExists", err)
		}

		// Same name in another atespace succeeds independently.
		other, err := ss.Create(ctx, &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Atespace: "ns-b", Name: "sess-1"},
		})
		if err != nil {
			t.Fatalf("Create in ns-b: %v", err)
		}
		if other.Metadata.Uid == got.Metadata.Uid {
			t.Fatalf("ns-b session reused uid %q", other.Metadata.Uid)
		}
		if other.Spec != nil || other.Status == nil || other.Status.LastSeq != 0 || other.ApiVersion != v1alpha1.APIVersion || other.Kind != v1alpha1.KindSession {
			t.Fatalf("nil-spec session = %+v, want nil spec, status.last_seq 0, and type meta", other)
		}

		// Delete succeeds once, then returns ErrNotFound.
		if err := ss.Delete(ctx, "", "sess-1"); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if _, err := ss.Get(ctx, "default", "sess-1"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("Get after Delete = %v, want ErrNotFound", err)
		}
		if err := ss.Delete(ctx, "default", "sess-1"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("second Delete = %v, want ErrNotFound", err)
		}
		if _, err := ss.Get(ctx, "ns-b", "sess-1"); err != nil {
			t.Fatalf("Get ns-b after deleting default: %v", err)
		}
	})

	t.Run("ExpireTimeValidationTruncationAndReplacement", func(t *testing.T) {
		ctx := t.Context()
		ss := newStore(t)

		past := time.Now().Add(-time.Second)
		if _, err := ss.Create(ctx, &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Name: "past"},
			Spec:     &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(past)},
		}); !errors.Is(err, store.ErrInvalidExpireTime) {
			t.Fatalf("Create with past expire_time = %v, want ErrInvalidExpireTime", err)
		}

		// Sub-microsecond nanoseconds are truncated.
		rawExp := time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond).Add(789 * time.Nanosecond)
		wantExp := rawExp.Truncate(time.Microsecond)
		s1, err := ss.Create(ctx, &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Name: "trunc"},
			Spec:     &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(rawExp)},
		})
		if err != nil {
			t.Fatalf("Create with nanos: %v", err)
		}
		if !s1.GetSpec().GetExpireTime().AsTime().Equal(wantExp) {
			t.Fatalf("Create expire_time = %v, want %v", s1.GetSpec().GetExpireTime().AsTime(), wantExp)
		}
		got, err := ss.Get(ctx, "default", "trunc")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if !got.GetSpec().GetExpireTime().AsTime().Equal(wantExp) {
			t.Fatalf("Get expire_time = %v, want %v", got.GetSpec().GetExpireTime().AsTime(), wantExp)
		}

		// Create with expired TTL fails even when an active session already exists.
		if _, err := ss.Create(ctx, &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Name: "trunc"},
			Spec:     &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(past)},
		}); !errors.Is(err, store.ErrInvalidExpireTime) {
			t.Fatalf("Create duplicate with past expire_time = %v, want ErrInvalidExpireTime", err)
		}

		// Short-lived session expires, hides old events, and can be replaced with a fresh UID.
		short, err := ss.Create(ctx, &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Name: "ephemeral"},
			Spec:     &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(time.Now().Add(450 * time.Millisecond))},
		})
		if err != nil {
			t.Fatalf("Create ephemeral: %v", err)
		}
		if _, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "ephemeral",
			Event:       &v1alpha1.SessionEvent{Type: "tool_call", IdempotencyKey: "k1"},
		}); err != nil {
			t.Fatalf("AppendEvent before expiry: %v", err)
		}
		waitUntilSessionExpired(t, ctx, ss, "default", "ephemeral")

		if _, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "ephemeral",
			Event:       &v1alpha1.SessionEvent{Type: "tool_call"},
		}); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("AppendEvent expired = %v, want ErrNotFound", err)
		}
		if _, err := ss.ListEvents(ctx, store.ListEventsParams{SessionName: "ephemeral"}); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("ListEvents expired = %v, want ErrNotFound", err)
		}

		replaced, err := ss.Create(ctx, &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Name: "ephemeral"},
			Spec:     &v1alpha1.SessionSpec{DisplayName: "fresh"},
		})
		if err != nil {
			t.Fatalf("Create replacing expired: %v", err)
		}
		if replaced.Metadata.Uid == short.Metadata.Uid || replaced.GetStatus().GetLastSeq() != 0 || replaced.GetSpec().GetExpireTime() != nil {
			t.Fatalf("replaced session = %+v, old uid = %q", replaced, short.Metadata.Uid)
		}
		// Old idempotency key is reusable with a different body on the new UID.
		ev, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "ephemeral",
			Event:       &v1alpha1.SessionEvent{Type: "different", IdempotencyKey: "k1"},
		})
		if err != nil || ev.Seq != 1 {
			t.Fatalf("AppendEvent after replace = %+v, %v; want seq 1", ev, err)
		}

		// Delete on an expired session removes it and returns ErrNotFound.
		if _, err := ss.Create(ctx, &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Name: "exp-del"},
			Spec:     &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(time.Now().Add(450 * time.Millisecond))},
		}); err != nil {
			t.Fatalf("Create exp-del: %v", err)
		}
		waitUntilSessionExpired(t, ctx, ss, "default", "exp-del")
		if err := ss.Delete(ctx, "default", "exp-del"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("Delete expired = %v, want ErrNotFound", err)
		}
		if n, err := ss.DeleteExpired(ctx, 10); err != nil || n != 0 {
			t.Fatalf("DeleteExpired after deleting expired = %d, %v; want 0, nil", n, err)
		}
	})

	t.Run("AppendEventGuardsIdempotencyAndPayloads", func(t *testing.T) {
		ctx := t.Context()
		ss := newStore(t)

		if _, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "missing",
			Event:       &v1alpha1.SessionEvent{Type: "tool_call"},
		}); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("AppendEvent missing = %v, want ErrNotFound", err)
		}

		sess, err := ss.Create(ctx, &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "s1"}})
		if err != nil {
			t.Fatalf("Create s1: %v", err)
		}
		other, err := ss.Create(ctx, &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "s2"}})
		if err != nil {
			t.Fatalf("Create s2: %v", err)
		}

		// Wrong expected_session_uid fails.
		if _, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName:        "s1",
			ExpectedSessionUID: other.Metadata.Uid,
			Event:              &v1alpha1.SessionEvent{Type: "tool_call"},
		}); !errors.Is(err, store.ErrSessionUIDMismatch) {
			t.Fatalf("wrong expected_session_uid = %v, want ErrSessionUIDMismatch", err)
		}

		// expected_seq=1 on empty session fails.
		if _, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "s1",
			ExpectedSeq: ptrInt64(1),
			Event:       &v1alpha1.SessionEvent{Type: "tool_call"},
		}); !errors.Is(err, store.ErrSessionSeqMismatch) {
			t.Fatalf("expected_seq=1 on empty = %v, want ErrSessionSeqMismatch", err)
		}

		// expected_seq=0 succeeds; caller output-only fields and PayloadJSON (when Payload==nil) are ignored.
		e1, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName:        "s1",
			ExpectedSessionUID: sess.Metadata.Uid,
			ExpectedSeq:        ptrInt64(0),
			PayloadJSON:        []byte(`{"ignored":true}`),
			Event: &v1alpha1.SessionEvent{
				Seq:            42,
				Uid:            "caller-ev-uid",
				CreateTime:     timestamppb.New(time.Unix(1, 0)),
				Author:         "my-agent",
				TaskName:       "diagnose-1",
				Type:           "tool_call",
				IdempotencyKey: "k-nil",
				BlobRef:        "blob://1",
			},
		})
		if err != nil {
			t.Fatalf("AppendEvent e1: %v", err)
		}
		if e1.Seq != 1 || e1.Uid == "" || e1.Uid == "caller-ev-uid" || e1.Payload != nil || e1.IdempotencyKey != "k-nil" {
			t.Fatalf("e1 = %+v", e1)
		}

		// expected_seq=0 now fails for a new event.
		if _, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "s1",
			ExpectedSeq: ptrInt64(0),
			Event:       &v1alpha1.SessionEvent{Type: "tool_call"},
		}); !errors.Is(err, store.ErrSessionSeqMismatch) {
			t.Fatalf("stale expected_seq=0 = %v, want ErrSessionSeqMismatch", err)
		}

		// Append e2 with empty struct payload (distinct from nil) and pre-compacted PayloadJSON.
		e2, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "s1",
			PayloadJSON: []byte(`{}`),
			Event: &v1alpha1.SessionEvent{
				Type:           "tool_result",
				IdempotencyKey: "k-empty",
				Payload:        &structpb.Struct{},
			},
		})
		if err != nil {
			t.Fatalf("AppendEvent e2: %v", err)
		}
		if e2.Seq != 2 || e2.Payload == nil {
			t.Fatalf("e2 = %+v, want seq 2 and non-nil empty payload", e2)
		}

		// Retry k-nil with stale expected_seq=0 even after last_seq advanced to 2.
		replay1, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "s1",
			ExpectedSeq: ptrInt64(0),
			Event: &v1alpha1.SessionEvent{
				Author:         "my-agent",
				TaskName:       "diagnose-1",
				Type:           "tool_call",
				IdempotencyKey: "k-nil",
				BlobRef:        "blob://1",
			},
		})
		if err != nil || !proto.Equal(replay1, e1) {
			t.Fatalf("replay1 = %+v, %v; want %+v", replay1, err, e1)
		}

		// Reusing k-nil with empty {} payload fails ErrIdempotencyMismatch, and vice versa.
		if _, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "s1",
			Event: &v1alpha1.SessionEvent{
				Author:         "my-agent",
				TaskName:       "diagnose-1",
				Type:           "tool_call",
				IdempotencyKey: "k-nil",
				BlobRef:        "blob://1",
				Payload:        &structpb.Struct{},
			},
		}); !errors.Is(err, store.ErrIdempotencyMismatch) {
			t.Fatalf("nil vs empty payload mismatch = %v, want ErrIdempotencyMismatch", err)
		}
		if _, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "s1",
			Event: &v1alpha1.SessionEvent{
				Type:           "tool_result",
				IdempotencyKey: "k-empty",
			},
		}); !errors.Is(err, store.ErrIdempotencyMismatch) {
			t.Fatalf("empty vs nil payload mismatch = %v, want ErrIdempotencyMismatch", err)
		}

		// Mismatches on each caller body field.
		for _, tc := range []struct {
			name string
			ev   *v1alpha1.SessionEvent
		}{
			{"author", &v1alpha1.SessionEvent{Author: "other", TaskName: "diagnose-1", Type: "tool_call", IdempotencyKey: "k-nil", BlobRef: "blob://1"}},
			{"task_name", &v1alpha1.SessionEvent{Author: "my-agent", TaskName: "diagnose-2", Type: "tool_call", IdempotencyKey: "k-nil", BlobRef: "blob://1"}},
			{"type", &v1alpha1.SessionEvent{Author: "my-agent", TaskName: "diagnose-1", Type: "other", IdempotencyKey: "k-nil", BlobRef: "blob://1"}},
			{"blob_ref", &v1alpha1.SessionEvent{Author: "my-agent", TaskName: "diagnose-1", Type: "tool_call", IdempotencyKey: "k-nil", BlobRef: "blob://2"}},
		} {
			if _, err := ss.AppendEvent(ctx, store.AppendEventParams{SessionName: "s1", Event: tc.ev}); !errors.Is(err, store.ErrIdempotencyMismatch) {
				t.Fatalf("mismatch on %s = %v, want ErrIdempotencyMismatch", tc.name, err)
			}
		}

		// Same idempotency_key in a different session succeeds with a different body.
		otherEv, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "s2",
			Event:       &v1alpha1.SessionEvent{Type: "other", IdempotencyKey: "k-nil"},
		})
		if err != nil || otherEv.Seq != 1 {
			t.Fatalf("same key on s2 = %+v, %v", otherEv, err)
		}

		// Payload with NUL bytes in key and value, 1e308 precision, and unknown protobuf fields.
		nulKey := "k\x00key"
		nulVal := "v\x00val"
		p := mustStruct(t, map[string]any{
			nulKey:  nulVal,
			"huge":  1e308,
			"count": float64(42),
		})
		unknownRaw := protowire.AppendTag(nil, 99, protowire.VarintType)
		unknownRaw = protowire.AppendVarint(unknownRaw, 7)
		pWithUnknown := proto.CloneOf(p)
		pWithUnknown.ProtoReflect().SetUnknown(unknownRaw)

		e3, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "s1",
			Event: &v1alpha1.SessionEvent{
				Type:           "payload_edge",
				IdempotencyKey: "k-edge",
				Payload:        pWithUnknown,
			},
		})
		if err != nil {
			t.Fatalf("AppendEvent e3: %v", err)
		}
		if e3.Payload.Fields[nulKey].GetStringValue() != nulVal {
			t.Fatalf("NUL payload = %q, want %q", e3.Payload.Fields[nulKey].GetStringValue(), nulVal)
		}
		if e3.Payload.Fields["huge"].GetNumberValue() != 1e308 {
			t.Fatalf("huge = %v, want 1e308", e3.Payload.Fields["huge"].GetNumberValue())
		}
		// Retry without unknown fields matches, and retry with different unknown fields matches.
		replayClean, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "s1",
			Event: &v1alpha1.SessionEvent{
				Type:           "payload_edge",
				IdempotencyKey: "k-edge",
				Payload:        p,
			},
		})
		if err != nil || !proto.Equal(replayClean, e3) {
			t.Fatalf("replayClean = %+v, %v; want %+v", replayClean, err, e3)
		}
		replayUnknown, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "s1",
			Event: &v1alpha1.SessionEvent{
				Type:           "payload_edge",
				IdempotencyKey: "k-edge",
				Payload:        pWithUnknown,
			},
		})
		if err != nil || !proto.Equal(replayUnknown, e3) {
			t.Fatalf("replayUnknown = %+v, %v; want %+v", replayUnknown, err, e3)
		}

		// Delete-and-recreate allows reusing idempotency_key with a different body.
		if err := ss.Delete(ctx, "default", "s1"); err != nil {
			t.Fatalf("Delete s1: %v", err)
		}
		if _, err := ss.Create(ctx, &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "s1"}}); err != nil {
			t.Fatalf("recreate s1: %v", err)
		}
		reEv, err := ss.AppendEvent(ctx, store.AppendEventParams{
			SessionName: "s1",
			Event:       &v1alpha1.SessionEvent{Type: "fresh", IdempotencyKey: "k-nil"},
		})
		if err != nil || reEv.Seq != 1 {
			t.Fatalf("AppendEvent after recreate = %+v, %v", reEv, err)
		}
	})

	t.Run("ListEventsFilteringGuardsAndMaxBytes", func(t *testing.T) {
		ctx := t.Context()
		ss := newStore(t)

		if _, err := ss.ListEvents(ctx, store.ListEventsParams{SessionName: "missing"}); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("ListEvents missing = %v, want ErrNotFound", err)
		}
		sess, err := ss.Create(ctx, &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "ev-list"}})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		types := []string{"alpha", "beta", "gamma", "alpha", "beta"}
		appended := make([]*v1alpha1.SessionEvent, 0, len(types))
		for i, typ := range types {
			ev, err := ss.AppendEvent(ctx, store.AppendEventParams{
				SessionName: "ev-list",
				Event: &v1alpha1.SessionEvent{
					Type:    typ,
					Payload: mustStruct(t, map[string]any{"data": strings.Repeat("x", 200+i*10)}),
				},
			})
			if err != nil {
				t.Fatalf("AppendEvent %d: %v", i, err)
			}
			appended = append(appended, ev)
		}

		// UID guards.
		if _, err := ss.ListEvents(ctx, store.ListEventsParams{
			SessionName:        "ev-list",
			ExpectedSessionUID: "wrong",
		}); !errors.Is(err, store.ErrSessionUIDMismatch) {
			t.Fatalf("ExpectedSessionUID mismatch = %v, want ErrSessionUIDMismatch", err)
		}
		if _, err := ss.ListEvents(ctx, store.ListEventsParams{
			SessionName:     "ev-list",
			TokenSessionUID: "wrong",
		}); !errors.Is(err, store.ErrSessionUIDMismatch) {
			t.Fatalf("TokenSessionUID mismatch = %v, want ErrSessionUIDMismatch", err)
		}

		// Matching guards + after_seq + limit pagination.
		res, err := ss.ListEvents(ctx, store.ListEventsParams{
			SessionName:        "ev-list",
			AfterSeq:           1,
			ExpectedSessionUID: sess.Metadata.Uid,
			TokenSessionUID:    sess.Metadata.Uid,
			Limit:              2,
		})
		if err != nil || !res.HasMore || res.SessionUID != sess.Metadata.Uid || len(res.Events) != 2 || res.Events[0].Seq != 2 || res.Events[1].Seq != 3 {
			t.Fatalf("ListEvents page = %+v, %v", res, err)
		}

		// Types filter OR.
		filtered, err := ss.ListEvents(ctx, store.ListEventsParams{
			SessionName: "ev-list",
			Types:       []string{"alpha", "gamma"},
		})
		if err != nil || filtered.HasMore {
			t.Fatalf("filtered = %+v, %v", filtered, err)
		}
		var gotSeqs []int64
		for _, ev := range filtered.Events {
			gotSeqs = append(gotSeqs, ev.Seq)
		}
		if !slices.Equal(gotSeqs, []int64{1, 3, 4}) {
			t.Fatalf("filtered seqs = %v, want [1 3 4]", gotSeqs)
		}

		// Empty result on non-matching type still returns SessionUID.
		none, err := ss.ListEvents(ctx, store.ListEventsParams{
			SessionName: "ev-list",
			Types:       []string{"none"},
		})
		if err != nil || none.HasMore || len(none.Events) != 0 || none.SessionUID != sess.Metadata.Uid {
			t.Fatalf("none = %+v, %v", none, err)
		}

		// maxBytes short page fits first two events, stops before third.
		b0 := store.SessionEventWireBytes(appended[0])
		b1 := store.SessionEventWireBytes(appended[1])
		byBytes, err := ss.ListEvents(ctx, store.ListEventsParams{
			SessionName: "ev-list",
			Limit:       10,
			MaxBytes:    b0 + b1,
		})
		if err != nil || !byBytes.HasMore || len(byBytes.Events) != 2 {
			t.Fatalf("byBytes = len %d hasMore=%v err=%v; want 2, true, nil", len(byBytes.Events), byBytes.HasMore, err)
		}

		// Single oversized event exceeding maxBytes is still returned.
		oversized, err := ss.ListEvents(ctx, store.ListEventsParams{
			SessionName: "ev-list",
			Limit:       10,
			MaxBytes:    1,
		})
		if err != nil || !oversized.HasMore || len(oversized.Events) != 1 || oversized.Events[0].Seq != 1 {
			t.Fatalf("oversized = %+v, %v; want [seq 1], hasMore=true", oversized, err)
		}
		lastOversized, err := ss.ListEvents(ctx, store.ListEventsParams{
			SessionName: "ev-list",
			AfterSeq:    4,
			Limit:       10,
			MaxBytes:    1,
		})
		if err != nil || lastOversized.HasMore || len(lastOversized.Events) != 1 || lastOversized.Events[0].Seq != 5 {
			t.Fatalf("lastOversized = %+v, %v; want [seq 5], hasMore=false", lastOversized, err)
		}
	})

	t.Run("ListSessionsOrderingAtespaceAndMaxBytes", func(t *testing.T) {
		ctx := t.Context()
		ss := newStore(t)

		makeSess := func(atespace, name, pad string, ttl time.Duration) *v1alpha1.Session {
			t.Helper()
			s := &v1alpha1.Session{
				Metadata: &v1alpha1.ObjectMeta{
					Atespace: atespace,
					Name:     name,
					Labels:   map[string]string{"pad": pad},
				},
			}
			if ttl > 0 {
				s.Spec = &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(time.Now().Add(ttl))}
			}
			out, err := ss.Create(ctx, s)
			if err != nil {
				t.Fatalf("Create %s/%s: %v", atespace, name, err)
			}
			time.Sleep(2 * time.Millisecond)
			return out
		}
		s1 := makeSess("ns-a", "s1", strings.Repeat("a", 200), 0)
		s2 := makeSess("ns-b", "s2", strings.Repeat("b", 200), 0)
		s3 := makeSess("ns-a", "s3", strings.Repeat("c", 200), 0)
		_ = makeSess("ns-a", "expired", "x", 400*time.Millisecond)
		waitUntilSessionExpired(t, ctx, ss, "ns-a", "expired")

		keys := func(items []*v1alpha1.Session) []string {
			out := make([]string, len(items))
			for i, it := range items {
				out[i] = it.Metadata.Atespace + "/" + it.Metadata.Name
			}
			return out
		}
		for _, ns := range []string{"", "*"} {
			got, more, err := ss.List(ctx, ns, 10, 0, 0)
			if err != nil || more || !slices.Equal(keys(got), []string{"ns-a/s3", "ns-b/s2", "ns-a/s1"}) {
				t.Fatalf("List(%q) = %v, more=%v, err=%v", ns, keys(got), more, err)
			}
		}
		gotA, more, err := ss.List(ctx, "ns-a", 1, 0, 0)
		if err != nil || !more || !slices.Equal(keys(gotA), []string{"ns-a/s3"}) {
			t.Fatalf("List(ns-a, 1, 0) = %v, more=%v, err=%v", keys(gotA), more, err)
		}
		gotA2, more, err := ss.List(ctx, "ns-a", 1, 1, 0)
		if err != nil || more || !slices.Equal(keys(gotA2), []string{"ns-a/s1"}) {
			t.Fatalf("List(ns-a, 1, 1) = %v, more=%v, err=%v", keys(gotA2), more, err)
		}

		// maxBytes short page and oversized single session.
		b3 := store.SessionWireBytes(s3)
		b2 := store.SessionWireBytes(s2)
		_ = s1
		byBytes, more, err := ss.List(ctx, "*", 10, 0, b3+b2)
		if err != nil || !more || !slices.Equal(keys(byBytes), []string{"ns-a/s3", "ns-b/s2"}) {
			t.Fatalf("List maxBytes = %v, more=%v, err=%v", keys(byBytes), more, err)
		}
		oversized, more, err := ss.List(ctx, "*", 10, 0, 1)
		if err != nil || !more || !slices.Equal(keys(oversized), []string{"ns-a/s3"}) {
			t.Fatalf("List oversized = %v, more=%v, err=%v", keys(oversized), more, err)
		}
	})

	t.Run("DeleteExpired", func(t *testing.T) {
		ctx := t.Context()
		ss := newStore(t)

		if n, err := ss.DeleteExpired(ctx, 0); err != nil || n != 0 {
			t.Fatalf("DeleteExpired(0) = %d, %v", n, err)
		}
		for _, tc := range []struct {
			name string
			ttl  time.Duration
		}{
			{"exp-1", 400 * time.Millisecond},
			{"exp-2", 500 * time.Millisecond},
			{"keep-ttl", time.Hour},
			{"keep-none", 0},
		} {
			s := &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: tc.name}}
			if tc.ttl > 0 {
				s.Spec = &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(time.Now().Add(tc.ttl))}
			}
			if _, err := ss.Create(ctx, s); err != nil {
				t.Fatalf("Create %s: %v", tc.name, err)
			}
		}
		waitUntilSessionExpired(t, ctx, ss, "default", "exp-1")
		waitUntilSessionExpired(t, ctx, ss, "default", "exp-2")

		if n, err := ss.DeleteExpired(ctx, 1); err != nil || n != 1 {
			t.Fatalf("DeleteExpired(1) = %d, %v; want 1, nil", n, err)
		}
		if n, err := ss.DeleteExpired(ctx, 10); err != nil || n != 1 {
			t.Fatalf("DeleteExpired(10) = %d, %v; want 1, nil", n, err)
		}
		if n, err := ss.DeleteExpired(ctx, 10); err != nil || n != 0 {
			t.Fatalf("DeleteExpired(10) empty = %d, %v; want 0, nil", n, err)
		}
		for _, keep := range []string{"keep-ttl", "keep-none"} {
			if _, err := ss.Get(ctx, "default", keep); err != nil {
				t.Fatalf("Get(%s) after DeleteExpired: %v", keep, err)
			}
		}
	})

	t.Run("ConcurrentAppendsGapless", func(t *testing.T) {
		ctx := t.Context()
		ss := newStore(t)

		if _, err := ss.Create(ctx, &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "conc"}}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		const n = 50
		start := make(chan struct{})
		errs := make(chan error, n)
		seqs := make(chan int64, n)
		var wg sync.WaitGroup
		for i := range n {
			payload := mustStruct(t, map[string]any{"i": float64(i)})
			wg.Add(1)
			go func(payload *structpb.Struct) {
				defer wg.Done()
				<-start
				ev, err := ss.AppendEvent(ctx, store.AppendEventParams{
					SessionName: "conc",
					Event: &v1alpha1.SessionEvent{
						Type:    "step",
						Payload: payload,
					},
				})
				if err != nil {
					errs <- err
					return
				}
				seqs <- ev.Seq
			}(payload)
		}
		close(start)
		wg.Wait()
		close(errs)
		close(seqs)

		for err := range errs {
			t.Fatalf("AppendEvent error: %v", err)
		}
		got := make([]int64, 0, n)
		for seq := range seqs {
			got = append(got, seq)
		}
		slices.Sort(got)
		if len(got) != n {
			t.Fatalf("got %d seqs, want %d", len(got), n)
		}
		for i := range n {
			if got[i] != int64(i+1) {
				t.Fatalf("seq[%d] = %d, want %d", i, got[i], i+1)
			}
		}
		sess, err := ss.Get(ctx, "default", "conc")
		if err != nil || sess.GetStatus().GetLastSeq() != n {
			t.Fatalf("Get last_seq = %+v, %v; want %d", sess, err, n)
		}
	})

	t.Run("ConcurrentDuplicateIdempotencyKey", func(t *testing.T) {
		ctx := t.Context()
		ss := newStore(t)

		if _, err := ss.Create(ctx, &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "idem"}}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		const n = 20
		start := make(chan struct{})
		results := make([]*v1alpha1.SessionEvent, n)
		errs := make([]error, n)
		var wg sync.WaitGroup
		for i := range n {
			payload := mustStruct(t, map[string]any{"ok": true})
			wg.Add(1)
			go func(i int, payload *structpb.Struct) {
				defer wg.Done()
				<-start
				results[i], errs[i] = ss.AppendEvent(ctx, store.AppendEventParams{
					SessionName: "idem",
					ExpectedSeq: ptrInt64(0),
					Event: &v1alpha1.SessionEvent{
						Author:         "my-agent",
						Type:           "tool_call",
						IdempotencyKey: "same-key",
						Payload:        payload,
					},
				})
			}(i, payload)
		}
		close(start)
		wg.Wait()

		for i := range n {
			if errs[i] != nil {
				t.Fatalf("goroutine %d err: %v", i, errs[i])
			}
			if !proto.Equal(results[i], results[0]) {
				t.Fatalf("goroutine %d got %+v, want %+v", i, results[i], results[0])
			}
		}
		if results[0].Seq != 1 {
			t.Fatalf("seq = %d, want 1", results[0].Seq)
		}
		sess, err := ss.Get(ctx, "default", "idem")
		if err != nil || sess.GetStatus().GetLastSeq() != 1 {
			t.Fatalf("last_seq = %+v, %v; want 1", sess, err)
		}
	})

	t.Run("ConcurrentAppendRacingDelete", func(t *testing.T) {
		ctx := t.Context()
		ss := newStore(t)

		if _, err := ss.Create(ctx, &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "race-del"}}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		const n = 20
		start := make(chan struct{})
		errs := make(chan error, n+1)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- ss.Delete(ctx, "default", "race-del")
		}()
		for i := range n {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				_, err := ss.AppendEvent(ctx, store.AppendEventParams{
					SessionName: "race-del",
					Event:       &v1alpha1.SessionEvent{Type: fmt.Sprintf("t-%d", i)},
				})
				if err != nil && !errors.Is(err, store.ErrNotFound) {
					errs <- err
				}
			}(i)
		}
		close(start)
		wg.Wait()
		close(errs)

		for err := range errs {
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		}
		if _, err := ss.Get(ctx, "default", "race-del"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("Get after delete = %v, want ErrNotFound", err)
		}
	})

	t.Run("ConcurrentCreateRacingExpired", func(t *testing.T) {
		ctx := t.Context()
		ss := newStore(t)

		old, err := ss.Create(ctx, &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Name: "race-exp"},
			Spec:     &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(time.Now().Add(450 * time.Millisecond))},
		})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		waitUntilSessionExpired(t, ctx, ss, "default", "race-exp")

		const n = 20
		start := make(chan struct{})
		type outcome struct {
			uid string
			err error
		}
		out := make(chan outcome, n)
		var wg sync.WaitGroup
		for range n {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				s, err := ss.Create(ctx, &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "race-exp"}})
				if err != nil {
					out <- outcome{err: err}
					return
				}
				out <- outcome{uid: s.Metadata.Uid}
			}()
		}
		close(start)
		wg.Wait()
		close(out)

		var winnerUID string
		wins, exists := 0, 0
		for o := range out {
			switch {
			case o.err == nil:
				wins++
				winnerUID = o.uid
			case errors.Is(o.err, store.ErrSessionExists):
				exists++
			default:
				t.Fatalf("unexpected error: %v", o.err)
			}
		}
		if wins != 1 || exists != n-1 {
			t.Fatalf("wins=%d exists=%d, want 1 and %d", wins, exists, n-1)
		}
		if winnerUID == old.Metadata.Uid {
			t.Fatalf("winner reused expired uid %q", old.Metadata.Uid)
		}
		got, err := ss.Get(ctx, "default", "race-exp")
		if err != nil || got.Metadata.Uid != winnerUID {
			t.Fatalf("Get = %+v, %v; want uid %q", got, err, winnerUID)
		}
	})
}

// TestListTasksBySession checks store.Store.ListTasksBySession on an empty store.
func TestListTasksBySession(t *testing.T, s store.Store) {
	t.Helper()
	ctx := t.Context()

	longID := strings.Repeat("s", 20*1024)
	seed := []struct {
		atespace  string
		name      string
		sessionID string
	}{
		{"ns-a", "t1", "sess-a"},
		{"ns-a", "t2", "sess-a"},
		{"ns-b", "t3", "sess-a"},
		{"ns-a", "t4", "sess-other"},
		{"ns-a", "t5", ""},
		{"ns-a", "t-long", longID},
	}
	for _, tc := range seed {
		if err := s.SaveTask(ctx, &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Atespace: tc.atespace, Name: tc.name},
			Spec:     &v1alpha1.TaskSpec{SessionId: tc.sessionID},
		}); err != nil {
			t.Fatalf("SaveTask(%s): %v", tc.name, err)
		}
	}

	sortedKeys := func(tasks []*v1alpha1.Task) []string {
		out := make([]string, len(tasks))
		for i, task := range tasks {
			out[i] = task.GetMetadata().GetAtespace() + "/" + task.GetMetadata().GetName()
		}
		slices.Sort(out)
		return out
	}

	for _, ns := range []string{"", "*"} {
		got, err := s.ListTasksBySession(ctx, ns, "sess-a", 10, 0)
		if err != nil || !slices.Equal(sortedKeys(got), []string{"ns-a/t1", "ns-a/t2", "ns-b/t3"}) {
			t.Fatalf("ListTasksBySession(%q, sess-a) = %v, %v", ns, sortedKeys(got), err)
		}
	}

	gotA, err := s.ListTasksBySession(ctx, "ns-a", "sess-a", 10, 0)
	if err != nil || !slices.Equal(sortedKeys(gotA), []string{"ns-a/t1", "ns-a/t2"}) {
		t.Fatalf("ListTasksBySession(ns-a, sess-a) = %v, %v", sortedKeys(gotA), err)
	}

	// Pagination covers every matching task without duplicates across pages.
	p1, err := s.ListTasksBySession(ctx, "*", "sess-a", 2, 0)
	if err != nil || len(p1) != 2 {
		t.Fatalf("page 1 = %v, %v", sortedKeys(p1), err)
	}
	p2, err := s.ListTasksBySession(ctx, "*", "sess-a", 2, 2)
	if err != nil || len(p2) != 1 {
		t.Fatalf("page 2 = %v, %v", sortedKeys(p2), err)
	}
	combined := sortedKeys(append(p1, p2...))
	if !slices.Equal(combined, []string{"ns-a/t1", "ns-a/t2", "ns-b/t3"}) {
		t.Fatalf("paginated combined = %v", combined)
	}
	p3, err := s.ListTasksBySession(ctx, "*", "sess-a", 2, 10)
	if err != nil || len(p3) != 0 {
		t.Fatalf("page 3 = %v, %v; want empty", sortedKeys(p3), err)
	}
	// limit <= 0 applies the default limit.
	def, err := s.ListTasksBySession(ctx, "*", "sess-a", 0, 0)
	if err != nil || len(def) != 3 {
		t.Fatalf("default limit = %d, %v; want 3", len(def), err)
	}

	// Missing, empty, and NUL-byte session IDs return empty with nil error.
	for _, id := range []string{"missing", "", "sess\x00a"} {
		got, err := s.ListTasksBySession(ctx, "*", id, 10, 0)
		if err != nil || len(got) != 0 {
			t.Fatalf("ListTasksBySession(%q) = %v, %v; want empty, nil", id, sortedKeys(got), err)
		}
	}

	// 20 KiB session_id matches cleanly.
	gotLong, err := s.ListTasksBySession(ctx, "ns-a", longID, 10, 0)
	if err != nil || !slices.Equal(sortedKeys(gotLong), []string{"ns-a/t-long"}) {
		t.Fatalf("ListTasksBySession(20KiB) = %v, %v", sortedKeys(gotLong), err)
	}
}
