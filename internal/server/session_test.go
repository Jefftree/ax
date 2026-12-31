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

package server_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func startSessionGRPCClient(t *testing.T, sessions store.SessionStore) v1alpha1.SessionServiceClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	v1alpha1.RegisterSessionServiceServer(grpcSrv, server.NewSessionServer(sessions))
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)

	// Default client options intentionally keep the 4 MiB max receive message cap.
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return v1alpha1.NewSessionServiceClient(conn)
}

func newTestSessionClock(start time.Time) (func() time.Time, func(time.Duration)) {
	var mu sync.Mutex
	now := start
	get := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}
	return get, advance
}

func encodeRawToken(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal token: %v", err)
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

type stubSessionStore struct {
	store.SessionStore
	appendErr      error
	deleteExpiredF func(ctx context.Context, limit int) (int, error)
}

func (s *stubSessionStore) AppendEvent(_ context.Context, _ store.AppendEventParams) (*v1alpha1.SessionEvent, error) {
	return nil, s.appendErr
}

func (s *stubSessionStore) DeleteExpired(ctx context.Context, limit int) (int, error) {
	if s.deleteExpiredF != nil {
		return s.deleteExpiredF(ctx, limit)
	}
	return 0, nil
}

func TestSessionServer_NilRequests(t *testing.T) {
	srv := server.NewSessionServer(memory.NewStore().Sessions())
	ctx := context.Background()

	cases := []struct {
		name string
		call func() error
	}{
		{"CreateSession", func() error { _, err := srv.CreateSession(ctx, nil); return err }},
		{"GetSession", func() error { _, err := srv.GetSession(ctx, nil); return err }},
		{"ListSessions", func() error { _, err := srv.ListSessions(ctx, nil); return err }},
		{"DeleteSession", func() error { _, err := srv.DeleteSession(ctx, nil); return err }},
		{"AppendEvent", func() error { _, err := srv.AppendEvent(ctx, nil); return err }},
		{"ListEvents", func() error { _, err := srv.ListEvents(ctx, nil); return err }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.call(); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("%s(nil) = %v, want InvalidArgument", tc.name, err)
			}
		})
	}
}

func TestSessionServer_CRUDAndTTL(t *testing.T) {
	base := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	getNow, advance := newTestSessionClock(base)
	mem := memory.NewStore()
	mem.SetClock(getNow)
	client := startSessionGRPCClient(t, mem.Sessions())
	ctx := context.Background()

	staleTS := timestamppb.New(base.Add(-time.Hour))
	in := &v1alpha1.Session{
		ApiVersion: "wrong/v0",
		Kind:       "Wrong",
		Metadata: &v1alpha1.ObjectMeta{
			Name:       "sess-1",
			Uid:        "caller-uid",
			Owner:      "caller-owner",
			Labels:     map[string]string{"env": "dev"},
			CreateTime: staleTS,
			UpdateTime: staleTS,
			DeleteTime: staleTS,
		},
		Spec: &v1alpha1.SessionSpec{
			DisplayName: "Initial",
			ExpireTime:  timestamppb.New(base.Add(10 * time.Minute)),
		},
		Status: &v1alpha1.SessionStatus{LastSeq: 99},
	}
	created, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Session: in})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if created.GetApiVersion() != v1alpha1.APIVersion || created.GetKind() != v1alpha1.KindSession {
		t.Errorf("type meta = (%q, %q), want (%q, %q)", created.GetApiVersion(), created.GetKind(), v1alpha1.APIVersion, v1alpha1.KindSession)
	}
	meta := created.GetMetadata()
	if meta.GetAtespace() != v1alpha1.DefaultAtespace {
		t.Errorf("atespace = %q, want %q", meta.GetAtespace(), v1alpha1.DefaultAtespace)
	}
	if meta.GetUid() == "" || meta.GetUid() == "caller-uid" {
		t.Errorf("uid = %q, want fresh server UID", meta.GetUid())
	}
	if meta.GetOwner() != "" {
		t.Errorf("owner = %q, want empty", meta.GetOwner())
	}
	if !meta.GetCreateTime().AsTime().Equal(base) || !meta.GetUpdateTime().AsTime().Equal(base) {
		t.Errorf("timestamps = (%v, %v), want %v", meta.GetCreateTime().AsTime(), meta.GetUpdateTime().AsTime(), base)
	}
	if meta.GetDeleteTime() != nil {
		t.Errorf("delete_time = %v, want nil", meta.GetDeleteTime())
	}
	if created.GetStatus() == nil || created.GetStatus().GetLastSeq() != 0 {
		t.Errorf("status = %v, want last_seq 0", created.GetStatus())
	}
	if created.GetSpec().GetDisplayName() != "Initial" || created.GetMetadata().GetLabels()["env"] != "dev" {
		t.Errorf("unexpected created session fields: %+v", created)
	}

	// nil spec succeeds with nil spec preserved and status.last_seq == 0.
	minimal, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Session: &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Name: "sess-nil-spec"},
			Status:   &v1alpha1.SessionStatus{LastSeq: 7},
		},
	})
	if err != nil {
		t.Fatalf("CreateSession nil spec: %v", err)
	}
	if minimal.GetSpec() != nil || minimal.GetStatus() == nil || minimal.GetStatus().GetLastSeq() != 0 {
		t.Errorf("minimal = %+v, want nil spec and status.last_seq 0", minimal)
	}

	// Duplicate active session fails with AlreadyExists.
	if _, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Session: &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "sess-1"}},
	}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("duplicate CreateSession = %v, want AlreadyExists", err)
	}

	// Past or equal expire_time on create fails with InvalidArgument.
	if _, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Session: &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Name: "sess-past"},
			Spec:     &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(base)},
		},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreateSession expire_time == now = %v, want InvalidArgument", err)
	}

	// GetSession defaults empty atespace.
	got, err := client.GetSession(ctx, &v1alpha1.GetSessionRequest{Name: "sess-1"})
	if err != nil || !proto.Equal(got, created) {
		t.Fatalf("GetSession = (%v, %v), want %v", got, err, created)
	}
	if _, err := client.GetSession(ctx, &v1alpha1.GetSessionRequest{Name: "missing"}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetSession missing = %v, want NotFound", err)
	}

	// Save a task sharing the session name and append an event; delete should
	// remove the session and its events without touching the task.
	advance(time.Minute)
	if err := mem.SaveTask(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "diagnose-1", Atespace: v1alpha1.DefaultAtespace},
		Spec:     &v1alpha1.TaskSpec{SessionId: "sess-1"},
	}); err != nil {
		t.Fatalf("SaveTask: %v", err)
	}
	if _, err := client.AppendEvent(ctx, &v1alpha1.AppendEventRequest{
		SessionName: "sess-1",
		Event:       &v1alpha1.SessionEvent{Author: "my-agent", TaskName: "diagnose-1", Type: "tool_call"},
	}); err != nil {
		t.Fatalf("AppendEvent: %v", err)
	}
	if _, err := client.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{Name: "sess-1"}); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	if _, err := client.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{Name: "sess-1"}); status.Code(err) != codes.NotFound {
		t.Fatalf("DeleteSession second time = %v, want NotFound", err)
	}
	if _, err := mem.GetTask(ctx, v1alpha1.DefaultAtespace, "diagnose-1"); err != nil {
		t.Fatalf("task was affected by DeleteSession: %v", err)
	}

	// Recreating the same name gets a fresh UID and empty event log.
	recreated, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Session: &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Name: "sess-1"},
			Spec:     &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(getNow().Add(time.Minute))},
		},
	})
	if err != nil {
		t.Fatalf("recreate CreateSession: %v", err)
	}
	if recreated.GetMetadata().GetUid() == meta.GetUid() || recreated.GetStatus().GetLastSeq() != 0 {
		t.Fatalf("recreated = (%q, %d), want new UID and last_seq 0", recreated.GetMetadata().GetUid(), recreated.GetStatus().GetLastSeq())
	}
	evResp, err := client.ListEvents(ctx, &v1alpha1.ListEventsRequest{SessionName: "sess-1"})
	if err != nil || len(evResp.GetEvents()) != 0 {
		t.Fatalf("ListEvents after recreate = (%v, %v), want empty", evResp.GetEvents(), err)
	}

	// Once expired, Get/Delete return NotFound.
	advance(time.Minute)
	if _, err := client.GetSession(ctx, &v1alpha1.GetSessionRequest{Name: "sess-1"}); status.Code(err) != codes.NotFound {
		t.Errorf("GetSession expired = %v, want NotFound", err)
	}
	if _, err := client.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{Name: "sess-1"}); status.Code(err) != codes.NotFound {
		t.Errorf("DeleteSession expired = %v, want NotFound", err)
	}
}

func TestSessionServer_ListSessions(t *testing.T) {
	base := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	getNow, advance := newTestSessionClock(base)
	mem := memory.NewStore()
	mem.SetClock(getNow)
	client := startSessionGRPCClient(t, mem.Sessions())
	ctx := context.Background()

	for _, tc := range []struct {
		ns  string
		ttl time.Duration
		n   string
	}{
		{"default", 0, "a"},
		{"team-b", 0, "b"},
		{"default", time.Minute, "expired"},
	} {
		var spec *v1alpha1.SessionSpec
		if tc.ttl > 0 {
			spec = &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(base.Add(tc.ttl))}
		}
		if _, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
			Session: &v1alpha1.Session{
				Metadata: &v1alpha1.ObjectMeta{Name: tc.n, Atespace: tc.ns},
				Spec:     spec,
			},
		}); err != nil {
			t.Fatalf("CreateSession %s/%s: %v", tc.ns, tc.n, err)
		}
		advance(time.Second)
	}
	advance(time.Minute)

	for _, ns := range []string{"", "*"} {
		resp, err := client.ListSessions(ctx, &v1alpha1.ListSessionsRequest{Atespace: ns})
		if err != nil {
			t.Fatalf("ListSessions(%q): %v", ns, err)
		}
		names := resourceNames(resp.GetSessions())
		slices.Sort(names)
		if !slices.Equal(names, []string{"a", "b"}) {
			t.Errorf("ListSessions(%q) = %v, want [a b]", ns, names)
		}
	}
	resp, err := client.ListSessions(ctx, &v1alpha1.ListSessionsRequest{Atespace: "team-b"})
	if err != nil || !slices.Equal(resourceNames(resp.GetSessions()), []string{"b"}) {
		t.Fatalf("ListSessions(team-b) = (%v, %v), want [b]", resourceNames(resp.GetSessions()), err)
	}
	if _, err := client.ListSessions(ctx, &v1alpha1.ListSessionsRequest{PageSize: -1}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ListSessions negative page_size = %v, want InvalidArgument", err)
	}

	// Default page size 50 and cap 1000.
	for i := range 1001 {
		if _, err := mem.Sessions().Create(ctx, &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Name: fmt.Sprintf("s-%04d", i), Atespace: "big"},
		}); err != nil {
			t.Fatalf("Create %d: %v", i, err)
		}
	}
	defResp, err := client.ListSessions(ctx, &v1alpha1.ListSessionsRequest{Atespace: "big"})
	if err != nil || len(defResp.GetSessions()) != 50 || defResp.GetNextPageToken() == "" {
		t.Fatalf("default ListSessions = (%d, token=%q, %v), want 50 with token", len(defResp.GetSessions()), defResp.GetNextPageToken(), err)
	}
	capResp, err := client.ListSessions(ctx, &v1alpha1.ListSessionsRequest{Atespace: "big", PageSize: 5000})
	if err != nil || len(capResp.GetSessions()) != 1000 || capResp.GetNextPageToken() == "" {
		t.Fatalf("capped ListSessions = (%d, token=%q, %v), want 1000 with token", len(capResp.GetSessions()), capResp.GetNextPageToken(), err)
	}

	// Invalid and mismatched tokens.
	badTokens := []struct {
		name  string
		ns    string
		token string
	}{
		{"mismatched atespace", "other", defResp.GetNextPageToken()},
		{"malformed base64", "big", "not-valid-base64!"},
		{"negative offset", "big", encodeRawToken(t, map[string]any{"atespace": "big", "offset": -1})},
		{"unknown field", "big", encodeRawToken(t, map[string]any{"atespace": "big", "offset": 1, "extra": 1})},
		{"trailing junk", "big", base64.RawURLEncoding.EncodeToString([]byte(`{"atespace":"big","offset":1}junk`))},
		{"json null", "", base64.RawURLEncoding.EncodeToString([]byte(`null`))},
	}
	for _, tc := range badTokens {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := client.ListSessions(ctx, &v1alpha1.ListSessionsRequest{Atespace: tc.ns, PageToken: tc.token}); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("ListSessions(%q, %s) = %v, want InvalidArgument", tc.ns, tc.name, err)
			}
		})
	}
}

func TestSessionServer_ListSessionsByteBudget(t *testing.T) {
	mem := memory.NewStore()
	client := startSessionGRPCClient(t, mem.Sessions())
	ctx := context.Background()

	const total = 220
	bigVal := strings.Repeat("v", apivalidation.MaxSessionLabelsBytes-1)
	want := make([]string, 0, total)
	for i := range total {
		name := fmt.Sprintf("sess-%03d", i)
		want = append(want, name)
		if _, err := mem.Sessions().Create(ctx, &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{
				Name:     name,
				Atespace: "default",
				Labels:   map[string]string{"k": bigVal},
			},
		}); err != nil {
			t.Fatalf("Create %s: %v", name, err)
		}
	}

	var (
		got   []string
		token string
		pages int
	)
	for {
		resp, err := client.ListSessions(ctx, &v1alpha1.ListSessionsRequest{
			Atespace:  "default",
			PageSize:  1000,
			PageToken: token,
		})
		if err != nil {
			t.Fatalf("ListSessions page %d: %v", pages, err)
		}
		pages++
		for _, s := range resp.GetSessions() {
			got = append(got, s.GetMetadata().GetName())
		}
		token = resp.GetNextPageToken()
		if token == "" {
			break
		}
	}
	if pages < 2 {
		t.Fatalf("pages = %d, want >= 2 under 3 MiB budget", pages)
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("got %d sessions, want %d with no skips or duplicates", len(got), len(want))
	}
}

func TestSessionServer_AppendEventAndStatusCodes(t *testing.T) {
	base := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	getNow, advance := newTestSessionClock(base)
	mem := memory.NewStore()
	mem.SetClock(getNow)
	client := startSessionGRPCClient(t, mem.Sessions())
	ctx := context.Background()

	// Missing session -> NotFound.
	if _, err := client.AppendEvent(ctx, &v1alpha1.AppendEventRequest{
		SessionName: "missing",
		Event:       &v1alpha1.SessionEvent{Type: "tool_call"},
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("AppendEvent missing = %v, want NotFound", err)
	}

	sess, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Session: &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Name: "sess-1"},
			Spec:     &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(base.Add(time.Hour))},
		},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	uid := sess.GetMetadata().GetUid()

	// UID mismatch -> FailedPrecondition.
	if _, err := client.AppendEvent(ctx, &v1alpha1.AppendEventRequest{
		SessionName:        "sess-1",
		ExpectedSessionUid: "wrong-uid",
		Event:              &v1alpha1.SessionEvent{Type: "tool_call"},
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("AppendEvent uid mismatch = %v, want FailedPrecondition", err)
	}

	// NUL byte inside payload succeeds; output-only fields on input are ignored.
	zero := int64(0)
	payloadWithNUL, err := structpb.NewStruct(map[string]any{"msg": "a\x00b"})
	if err != nil {
		t.Fatal(err)
	}
	ev1, err := client.AppendEvent(ctx, &v1alpha1.AppendEventRequest{
		SessionName:        "sess-1",
		ExpectedSessionUid: uid,
		ExpectedSeq:        &zero,
		Event: &v1alpha1.SessionEvent{
			Seq:            77,
			Uid:            "caller-ev-uid",
			CreateTime:     timestamppb.New(base.Add(-time.Hour)),
			Author:         "my-agent",
			TaskName:       "diagnose-1",
			Type:           "tool_call",
			IdempotencyKey: "idem-1",
			BlobRef:        "blob://example/1",
			Payload:        payloadWithNUL,
		},
	})
	if err != nil {
		t.Fatalf("AppendEvent ev1: %v", err)
	}
	if ev1.GetSeq() != 1 || ev1.GetUid() == "" || ev1.GetUid() == "caller-ev-uid" || !ev1.GetCreateTime().AsTime().Equal(base) {
		t.Fatalf("unexpected ev1 server fields: %+v", ev1)
	}
	if ev1.GetPayload().GetFields()["msg"].GetStringValue() != "a\x00b" {
		t.Errorf("payload msg = %q, want a\\x00b", ev1.GetPayload().GetFields()["msg"].GetStringValue())
	}

	// Seq mismatch -> Aborted.
	if _, err := client.AppendEvent(ctx, &v1alpha1.AppendEventRequest{
		SessionName: "sess-1",
		ExpectedSeq: &zero,
		Event:       &v1alpha1.SessionEvent{Type: "tool_call"},
	}); status.Code(err) != codes.Aborted {
		t.Fatalf("AppendEvent seq mismatch = %v, want Aborted", err)
	}

	// Append seq 2, then replay idem-1 with a bumped expected_seq (lost-response retry).
	ev2, err := client.AppendEvent(ctx, &v1alpha1.AppendEventRequest{
		SessionName: "sess-1",
		Event:       &v1alpha1.SessionEvent{Type: "tool_result"},
	})
	if err != nil || ev2.GetSeq() != 2 {
		t.Fatalf("AppendEvent ev2 = (%v, %v), want seq 2", ev2, err)
	}
	bumped := int64(5)
	replay, err := client.AppendEvent(ctx, &v1alpha1.AppendEventRequest{
		SessionName:        "sess-1",
		ExpectedSessionUid: uid,
		ExpectedSeq:        &bumped,
		Event: &v1alpha1.SessionEvent{
			Author:         "my-agent",
			TaskName:       "diagnose-1",
			Type:           "tool_call",
			IdempotencyKey: "idem-1",
			BlobRef:        "blob://example/1",
			Payload:        payloadWithNUL,
		},
	})
	if err != nil || !proto.Equal(replay, ev1) {
		t.Fatalf("idempotent replay = (%v, %v), want %v", replay, err, ev1)
	}

	// Idempotency key reuse with different body -> InvalidArgument.
	if _, err := client.AppendEvent(ctx, &v1alpha1.AppendEventRequest{
		SessionName: "sess-1",
		Event: &v1alpha1.SessionEvent{
			Author:         "my-agent",
			TaskName:       "diagnose-1",
			Type:           "tool_call",
			IdempotencyKey: "idem-1",
			BlobRef:        "blob://example/different",
			Payload:        payloadWithNUL,
		},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("idempotency mismatch = %v, want InvalidArgument", err)
	}

	// Validation rejections -> InvalidArgument.
	oversized, err := structpb.NewStruct(map[string]any{"s": strings.Repeat("a", apivalidation.MaxSessionEventPayloadBytes)})
	if err != nil {
		t.Fatal(err)
	}
	deep := &structpb.Struct{}
	for range apivalidation.MaxSessionEventPayloadDepth {
		deep = &structpb.Struct{Fields: map[string]*structpb.Value{"n": structpb.NewStructValue(deep)}}
	}
	invalidEvents := []struct {
		name string
		ev   *v1alpha1.SessionEvent
	}{
		{"oversized payload", &v1alpha1.SessionEvent{Type: "tool_call", Payload: oversized}},
		{"NaN payload", &v1alpha1.SessionEvent{Type: "tool_call", Payload: &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewNumberValue(math.NaN())}}}},
		{"depth over 100", &v1alpha1.SessionEvent{Type: "tool_call", Payload: deep}},
		{"NUL in author", &v1alpha1.SessionEvent{Type: "tool_call", Author: "bad\x00author"}},
		{"NUL in type", &v1alpha1.SessionEvent{Type: "bad\x00type"}},
	}
	for _, tc := range invalidEvents {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := client.AppendEvent(ctx, &v1alpha1.AppendEventRequest{
				SessionName: "sess-1",
				Event:       tc.ev,
			}); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("AppendEvent(%s) = %v, want InvalidArgument", tc.name, err)
			}
		})
	}

	// Expired session -> NotFound.
	advance(time.Hour)
	if _, err := client.AppendEvent(ctx, &v1alpha1.AppendEventRequest{
		SessionName: "sess-1",
		Event:       &v1alpha1.SessionEvent{Type: "tool_call"},
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("AppendEvent expired = %v, want NotFound", err)
	}

	// Store error mapping via stub (Unavailable, Canceled, DeadlineExceeded, Internal without leak).
	for _, tc := range []struct {
		name       string
		err        error
		wantCode   codes.Code
		forbidText []string
	}{
		{
			name:       "busy hides driver text",
			err:        fmt.Errorf("%w: ERROR: canceling statement due to lock timeout (SQLSTATE 55P03)", store.ErrSessionBusy),
			wantCode:   codes.Unavailable,
			forbidText: []string{"SQLSTATE", "55P03", "canceling statement"},
		},
		{name: "canceled", err: context.Canceled, wantCode: codes.Canceled},
		{name: "wrapped deadline", err: fmt.Errorf("query: %w", context.DeadlineExceeded), wantCode: codes.DeadlineExceeded},
		{name: "internal hides raw error", err: errors.New("secret database internals"), wantCode: codes.Internal, forbidText: []string{"secret database internals"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stubClient := startSessionGRPCClient(t, &stubSessionStore{appendErr: tc.err})
			_, err := stubClient.AppendEvent(ctx, &v1alpha1.AppendEventRequest{
				SessionName: "sess-1",
				Event:       &v1alpha1.SessionEvent{Type: "tool_call"},
			})
			st := status.Convert(err)
			if st.Code() != tc.wantCode {
				t.Fatalf("code = %v, want %v (err=%v)", st.Code(), tc.wantCode, err)
			}
			for _, forbid := range tc.forbidText {
				if strings.Contains(st.Message(), forbid) {
					t.Fatalf("error message leaked %q: %q", forbid, st.Message())
				}
			}
		})
	}
}

func TestSessionServer_ListEventsAndTokens(t *testing.T) {
	mem := memory.NewStore()
	client := startSessionGRPCClient(t, mem.Sessions())
	ctx := context.Background()

	sess, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Session: &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "sess-1"}},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	uid1 := sess.GetMetadata().GetUid()

	typesSeq := []string{"alpha", "beta", "gamma", "alpha", "beta", "alpha"}
	for _, typ := range typesSeq {
		if _, err := client.AppendEvent(ctx, &v1alpha1.AppendEventRequest{
			SessionName: "sess-1",
			Event:       &v1alpha1.SessionEvent{Type: typ},
		}); err != nil {
			t.Fatalf("AppendEvent %s: %v", typ, err)
		}
	}

	// Unsorted/duplicate types and empty vs "default" atespace normalize identically across pages.
	p1, err := client.ListEvents(ctx, &v1alpha1.ListEventsRequest{
		Atespace:           "",
		SessionName:        "sess-1",
		AfterSeq:           1,
		Types:              []string{"beta", "alpha", "beta"},
		PageSize:           2,
		ExpectedSessionUid: uid1,
	})
	if err != nil {
		t.Fatalf("ListEvents p1: %v", err)
	}
	if len(p1.GetEvents()) != 2 || p1.GetEvents()[0].GetSeq() != 2 || p1.GetEvents()[1].GetSeq() != 4 || p1.GetNextPageToken() == "" {
		t.Fatalf("p1 = (%v, token=%q), want seqs [2 4] with token", p1.GetEvents(), p1.GetNextPageToken())
	}
	p2, err := client.ListEvents(ctx, &v1alpha1.ListEventsRequest{
		Atespace:           "default",
		SessionName:        "sess-1",
		AfterSeq:           1,
		Types:              []string{"alpha", "beta"},
		PageSize:           2,
		PageToken:          p1.GetNextPageToken(),
		ExpectedSessionUid: uid1,
	})
	if err != nil {
		t.Fatalf("ListEvents p2: %v", err)
	}
	if len(p2.GetEvents()) != 2 || p2.GetEvents()[0].GetSeq() != 5 || p2.GetEvents()[1].GetSeq() != 6 || p2.GetNextPageToken() != "" {
		t.Fatalf("p2 = (%v, token=%q), want seqs [5 6] and empty token", p2.GetEvents(), p2.GetNextPageToken())
	}

	// Token mismatches and malformed tokens -> InvalidArgument.
	badReqs := []struct {
		name string
		req  *v1alpha1.ListEventsRequest
	}{
		{"wrong atespace", &v1alpha1.ListEventsRequest{Atespace: "other", SessionName: "sess-1", AfterSeq: 1, Types: []string{"alpha", "beta"}, PageToken: p1.GetNextPageToken()}},
		{"wrong session_name", &v1alpha1.ListEventsRequest{SessionName: "sess-2", AfterSeq: 1, Types: []string{"alpha", "beta"}, PageToken: p1.GetNextPageToken()}},
		{"wrong after_seq", &v1alpha1.ListEventsRequest{SessionName: "sess-1", AfterSeq: 0, Types: []string{"alpha", "beta"}, PageToken: p1.GetNextPageToken()}},
		{"wrong types", &v1alpha1.ListEventsRequest{SessionName: "sess-1", AfterSeq: 1, Types: []string{"alpha"}, PageToken: p1.GetNextPageToken()}},
		{"malformed base64", &v1alpha1.ListEventsRequest{SessionName: "sess-1", PageToken: "bad!"}},
		{"empty session_uid", &v1alpha1.ListEventsRequest{SessionName: "sess-1", PageToken: encodeRawToken(t, map[string]any{"atespace": "default", "session_name": "sess-1", "session_uid": "", "after_seq": 0, "last_seq": 1})}},
		{"last_seq equals after_seq", &v1alpha1.ListEventsRequest{SessionName: "sess-1", AfterSeq: 2, PageToken: encodeRawToken(t, map[string]any{"atespace": "default", "session_name": "sess-1", "session_uid": uid1, "after_seq": 2, "last_seq": 2})}},
		{"last_seq below after_seq", &v1alpha1.ListEventsRequest{SessionName: "sess-1", AfterSeq: 2, PageToken: encodeRawToken(t, map[string]any{"atespace": "default", "session_name": "sess-1", "session_uid": uid1, "after_seq": 2, "last_seq": 1})}},
		{"unknown field", &v1alpha1.ListEventsRequest{SessionName: "sess-1", PageToken: encodeRawToken(t, map[string]any{"atespace": "default", "session_name": "sess-1", "session_uid": uid1, "after_seq": 0, "last_seq": 1, "extra": true})}},
		{"trailing junk", &v1alpha1.ListEventsRequest{SessionName: "sess-1", PageToken: base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"atespace":"default","session_name":"sess-1","session_uid":%q,"after_seq":0,"last_seq":1}junk`, uid1)))}},
	}
	for _, tc := range badReqs {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := client.ListEvents(ctx, tc.req); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("ListEvents(%s) = %v, want InvalidArgument", tc.name, err)
			}
		})
	}

	// expected_session_uid mismatch -> FailedPrecondition.
	if _, err := client.ListEvents(ctx, &v1alpha1.ListEventsRequest{
		SessionName:        "sess-1",
		ExpectedSessionUid: "other-uid",
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ListEvents expected_session_uid mismatch = %v, want FailedPrecondition", err)
	}

	// Delete session: token UID != expected_session_uid still hits store and returns NotFound.
	if _, err := client.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{Name: "sess-1"}); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	if _, err := client.ListEvents(ctx, &v1alpha1.ListEventsRequest{
		SessionName:        "sess-1",
		AfterSeq:           1,
		Types:              []string{"alpha", "beta"},
		PageToken:          p1.GetNextPageToken(),
		ExpectedSessionUid: "other-uid",
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("ListEvents deleted with conflicting UIDs = %v, want NotFound", err)
	}

	// Recreate session: both stale page_token UID and stale expected_session_uid fail with FailedPrecondition.
	if _, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Session: &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "sess-1"}},
	}); err != nil {
		t.Fatalf("recreate CreateSession: %v", err)
	}
	if _, err := client.ListEvents(ctx, &v1alpha1.ListEventsRequest{
		SessionName: "sess-1",
		AfterSeq:    1,
		Types:       []string{"alpha", "beta"},
		PageToken:   p1.GetNextPageToken(),
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ListEvents stale page_token after recreate = %v, want FailedPrecondition", err)
	}
	if _, err := client.ListEvents(ctx, &v1alpha1.ListEventsRequest{
		SessionName:        "sess-1",
		AfterSeq:           6,
		ExpectedSessionUid: uid1,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ListEvents stale expected_session_uid after recreate = %v, want FailedPrecondition", err)
	}
}

func TestSessionServer_ListEventsWireBudget(t *testing.T) {
	ctx := context.Background()

	// {"ab":[0,0,...,0]} is exactly 262144 bytes compacted JSON (131068 zeros),
	// expanding to ~1.4 MiB each in protobuf structpb wire format.
	zeros := make([]*structpb.Value, 131068)
	for i := range zeros {
		zeros[i] = structpb.NewNumberValue(0)
	}
	zeroArrayPayload := &structpb.Struct{
		Fields: map[string]*structpb.Value{
			"ab": structpb.NewListValue(&structpb.ListValue{Values: zeros}),
		},
	}
	stringPayload, err := structpb.NewStruct(map[string]any{
		"s": strings.Repeat("a", apivalidation.MaxSessionEventPayloadBytes-8),
	})
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name      string
		payload   *structpb.Struct
		count     int
		wantPages int
	}{
		// 3 events of ~1.4 MiB each exceed both the 3 MiB page budget and 4 MiB default gRPC cap.
		{"zero array 256KiB", zeroArrayPayload, 3, 2},
		{"string 256KiB", stringPayload, 20, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewStore()
			client := startSessionGRPCClient(t, mem.Sessions())
			if _, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "big-sess"}},
			}); err != nil {
				t.Fatalf("CreateSession: %v", err)
			}
			for i := range tc.count {
				if _, err := client.AppendEvent(ctx, &v1alpha1.AppendEventRequest{
					SessionName: "big-sess",
					Event:       &v1alpha1.SessionEvent{Type: "tool_call", Payload: tc.payload},
				}); err != nil {
					t.Fatalf("AppendEvent %d: %v", i, err)
				}
			}
			var (
				gotSeqs []int64
				token   string
				pages   int
			)
			for {
				resp, err := client.ListEvents(ctx, &v1alpha1.ListEventsRequest{
					SessionName: "big-sess",
					PageSize:    1000,
					PageToken:   token,
				})
				if err != nil {
					t.Fatalf("ListEvents page %d: %v", pages, err)
				}
				pages++
				for _, ev := range resp.GetEvents() {
					gotSeqs = append(gotSeqs, ev.GetSeq())
				}
				token = resp.GetNextPageToken()
				if token == "" {
					break
				}
			}
			if pages < tc.wantPages {
				t.Fatalf("pages = %d, want >= %d", pages, tc.wantPages)
			}
			if len(gotSeqs) != tc.count {
				t.Fatalf("got %d events, want %d", len(gotSeqs), tc.count)
			}
			for i, seq := range gotSeqs {
				if seq != int64(i+1) {
					t.Fatalf("event %d seq = %d, want %d", i, seq, i+1)
				}
			}
		})
	}
}

func TestSessionServer_ConcurrentAppendAndPoll(t *testing.T) {
	mem := memory.NewStore()
	client := startSessionGRPCClient(t, mem.Sessions())
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sess, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Session: &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "concurrent"}},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	uid := sess.GetMetadata().GetUid()

	const total = 50
	var (
		writersWG sync.WaitGroup
		appendErr = make(chan error, total)
		pollErr   = make(chan error, 1)
		pollDone  = make(chan struct{})
	)
	seen := make(map[int64]int, total)
	seenKeys := make(map[string]int, total)
	go func() {
		defer close(pollDone)
		var afterSeq int64
		for len(seen) < total {
			resp, err := client.ListEvents(ctx, &v1alpha1.ListEventsRequest{
				SessionName:        "concurrent",
				AfterSeq:           afterSeq,
				PageSize:           7,
				ExpectedSessionUid: uid,
			})
			if err != nil {
				pollErr <- err
				return
			}
			for _, ev := range resp.GetEvents() {
				seen[ev.GetSeq()]++
				seenKeys[ev.GetIdempotencyKey()]++
				afterSeq = ev.GetSeq()
			}
			if len(resp.GetEvents()) == 0 {
				time.Sleep(time.Millisecond)
			}
		}
	}()

	start := make(chan struct{})
	for i := range total {
		writersWG.Add(1)
		go func(i int) {
			defer writersWG.Done()
			<-start
			_, err := client.AppendEvent(ctx, &v1alpha1.AppendEventRequest{
				SessionName:        "concurrent",
				ExpectedSessionUid: uid,
				Event: &v1alpha1.SessionEvent{
					Author:         "my-agent",
					Type:           "tool_call",
					IdempotencyKey: fmt.Sprintf("k-%02d", i),
				},
			})
			if err != nil {
				appendErr <- err
			}
		}(i)
	}
	close(start)
	writersWG.Wait()
	close(appendErr)
	for err := range appendErr {
		t.Fatalf("AppendEvent: %v", err)
	}
	<-pollDone
	select {
	case err := <-pollErr:
		t.Fatalf("ListEvents poll: %v", err)
	default:
	}

	if len(seen) != total || len(seenKeys) != total {
		t.Fatalf("seen %d seqs and %d keys, want %d", len(seen), len(seenKeys), total)
	}
	for i := range total {
		if seen[int64(i+1)] != 1 {
			t.Errorf("seq %d seen %d times, want 1", i+1, seen[int64(i+1)])
		}
		if seenKeys[fmt.Sprintf("k-%02d", i)] != 1 {
			t.Errorf("key k-%02d seen %d times, want 1", i, seenKeys[fmt.Sprintf("k-%02d", i)])
		}
	}
}

func TestRunSessionReaper(t *testing.T) {
	base := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	getNow, advance := newTestSessionClock(base)
	mem := memory.NewStore()
	mem.SetClock(getNow)
	ctx := context.Background()

	// Create two sessions, advance so the first is already expired at startup
	// and the second expires after a later clock advance.
	for _, s := range []struct {
		name string
		ttl  time.Duration
	}{
		{"first", time.Minute},
		{"second", 2 * time.Minute},
	} {
		if _, err := mem.Sessions().Create(ctx, &v1alpha1.Session{
			Metadata: &v1alpha1.ObjectMeta{Name: s.name},
			Spec:     &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(base.Add(s.ttl))},
		}); err != nil {
			t.Fatalf("Create %s: %v", s.name, err)
		}
	}
	advance(time.Minute)

	var (
		calls     atomic.Int32
		deleted   atomic.Int32
		firstTick = make(chan struct{})
	)
	wrapped := &stubSessionStore{
		deleteExpiredF: func(ctx context.Context, limit int) (int, error) {
			if calls.Add(1) == 1 {
				close(firstTick)
				return 0, errors.New("transient store failure")
			}
			n, err := mem.Sessions().DeleteExpired(ctx, limit)
			deleted.Add(int32(n))
			return n, err
		},
	}

	reaperCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.RunSessionReaper(reaperCtx, wrapped, 5*time.Millisecond, 2*time.Millisecond, 10)
	}()

	select {
	case <-firstTick:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("reaper did not run immediate startup tick")
	}

	waitDeleted := func(want int32) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if deleted.Load() >= want {
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
		cancel()
		t.Fatalf("reaper deleted %d sessions, want %d", deleted.Load(), want)
	}
	waitDeleted(1)

	advance(time.Minute)
	waitDeleted(2)

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reaper did not stop promptly after cancel")
	}

	// Verify immediate deletion on the very first tick with a long interval.
	mem2 := memory.NewStore()
	mem2.SetClock(getNow)
	if _, err := mem2.Sessions().Create(ctx, &v1alpha1.Session{
		Metadata: &v1alpha1.ObjectMeta{Name: "imm"},
		Spec:     &v1alpha1.SessionSpec{ExpireTime: timestamppb.New(getNow().Add(time.Second))},
	}); err != nil {
		t.Fatal(err)
	}
	advance(time.Second)
	var immDone sync.WaitGroup
	immDone.Add(1)
	immTicked := make(chan struct{})
	immStore := &stubSessionStore{
		deleteExpiredF: func(ctx context.Context, limit int) (int, error) {
			n, err := mem2.Sessions().DeleteExpired(ctx, limit)
			if n == 1 {
				close(immTicked)
			}
			return n, err
		},
	}
	immCtx, immCancel := context.WithCancel(ctx)
	go func() {
		defer immDone.Done()
		server.RunSessionReaper(immCtx, immStore, time.Hour, 0, 10)
	}()
	select {
	case <-immTicked:
	case <-time.After(2 * time.Second):
		immCancel()
		t.Fatal("reaper did not delete expired session on immediate startup tick")
	}
	immCancel()
	immDone.Wait()
}

type spyTaskListStore struct {
	store.Store
	listTasksCalls          atomic.Int32
	listTasksBySessionCalls atomic.Int32
}

func (s *spyTaskListStore) ListTasks(ctx context.Context, atespace string, limit, offset int64) ([]*v1alpha1.Task, error) {
	s.listTasksCalls.Add(1)
	return s.Store.ListTasks(ctx, atespace, limit, offset)
}

func (s *spyTaskListStore) ListTasksBySession(ctx context.Context, atespace, sessionID string, limit, offset int64) ([]*v1alpha1.Task, error) {
	s.listTasksBySessionCalls.Add(1)
	return s.Store.ListTasksBySession(ctx, atespace, sessionID, limit, offset)
}

func TestListTasks_SessionIDFilter(t *testing.T) {
	mem := memory.NewStore()
	spy := &spyTaskListStore{Store: mem}
	srv := server.NewServer(spy, newTestTaskManager(substratetest.NewServer(t)))
	ctx := context.Background()

	legacyID := "Legacy/Session With Spaces:123"
	for _, tc := range []struct {
		ns, name, sid string
	}{
		{"default", "t1", "s1"},
		{"default", "t2", "s1"},
		{"default", "t3", "s1"},
		{"team-b", "t4", "s1"},
		{"default", "t5", "s2"},
		{"default", "t6", legacyID},
	} {
		if err := mem.SaveTask(ctx, &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: tc.name, Atespace: tc.ns},
			Spec:     &v1alpha1.TaskSpec{SessionId: tc.sid},
		}); err != nil {
			t.Fatalf("SaveTask %s: %v", tc.name, err)
		}
	}

	// Empty session_id uses normal ListTasks.
	all, err := srv.ListTasks(ctx, &v1alpha1.ListTasksRequest{Atespace: "default"})
	if err != nil || len(all.GetTasks()) != 5 {
		t.Fatalf("ListTasks unfiltered = (%d, %v), want 5", len(all.GetTasks()), err)
	}
	if spy.listTasksCalls.Load() != 1 || spy.listTasksBySessionCalls.Load() != 0 {
		t.Fatalf("calls = (list=%d, bySession=%d), want (1, 0)", spy.listTasksCalls.Load(), spy.listTasksBySessionCalls.Load())
	}

	// "" and "*" search across all atespaces.
	for _, ns := range []string{"", "*"} {
		resp, err := srv.ListTasks(ctx, &v1alpha1.ListTasksRequest{Atespace: ns, SessionId: "s1"})
		if err != nil {
			t.Fatalf("ListTasks(%q, s1): %v", ns, err)
		}
		if got := resourceNames(resp.GetTasks()); !slices.Equal(got, []string{"t1", "t2", "t3", "t4"}) {
			t.Errorf("ListTasks(%q, s1) = %v, want [t1 t2 t3 t4]", ns, got)
		}
	}

	// Unvalidated legacy session ID matches exactly.
	legacyResp, err := srv.ListTasks(ctx, &v1alpha1.ListTasksRequest{Atespace: "default", SessionId: legacyID})
	if err != nil || !slices.Equal(resourceNames(legacyResp.GetTasks()), []string{"t6"}) {
		t.Fatalf("ListTasks legacy = (%v, %v), want [t6]", resourceNames(legacyResp.GetTasks()), err)
	}

	// NUL byte returns empty list without error.
	nulResp, err := srv.ListTasks(ctx, &v1alpha1.ListTasksRequest{Atespace: "default", SessionId: "s1\x00"})
	if err != nil || len(nulResp.GetTasks()) != 0 {
		t.Fatalf("ListTasks NUL = (%v, %v), want empty", nulResp.GetTasks(), err)
	}

	// Pagination across multiple pages in a specific atespace.
	p1, err := srv.ListTasks(ctx, &v1alpha1.ListTasksRequest{Atespace: "default", SessionId: "s1", PageSize: 2})
	if err != nil || !slices.Equal(resourceNames(p1.GetTasks()), []string{"t1", "t2"}) || p1.GetNextPageToken() == "" {
		t.Fatalf("p1 = (%v, token=%q, %v), want [t1 t2] with token", resourceNames(p1.GetTasks()), p1.GetNextPageToken(), err)
	}
	p2, err := srv.ListTasks(ctx, &v1alpha1.ListTasksRequest{Atespace: "default", SessionId: "s1", PageSize: 2, PageToken: p1.GetNextPageToken()})
	if err != nil || !slices.Equal(resourceNames(p2.GetTasks()), []string{"t3"}) || p2.GetNextPageToken() != "" {
		t.Fatalf("p2 = (%v, token=%q, %v), want [t3] and empty token", resourceNames(p2.GetTasks()), p2.GetNextPageToken(), err)
	}

	// Token rejected when session_id changes (including "" <-> "s1").
	unfilteredP1, err := srv.ListTasks(ctx, &v1alpha1.ListTasksRequest{Atespace: "default", PageSize: 2})
	if err != nil || unfilteredP1.GetNextPageToken() == "" {
		t.Fatalf("unfilteredP1 = (%q, %v), want token", unfilteredP1.GetNextPageToken(), err)
	}
	for _, tc := range []struct {
		name, sid, token string
	}{
		{"s1 to empty", "", p1.GetNextPageToken()},
		{"s1 to s2", "s2", p1.GetNextPageToken()},
		{"empty to s1", "s1", unfilteredP1.GetNextPageToken()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := srv.ListTasks(ctx, &v1alpha1.ListTasksRequest{
				Atespace:  "default",
				SessionId: tc.sid,
				PageToken: tc.token,
			}); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("ListTasks(%s) = %v, want InvalidArgument", tc.name, err)
			}
		})
	}
}
