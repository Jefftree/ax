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

package apivalidation_test

import (
	"bytes"
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func nestedStruct(depth int) *structpb.Struct {
	cur := &structpb.Struct{}
	for i := 1; i < depth; i++ {
		cur = &structpb.Struct{Fields: map[string]*structpb.Value{
			"a": structpb.NewStructValue(cur),
		}}
	}
	return cur
}

func nestedListInStruct(totalDepth int) *structpb.Struct {
	cur := &structpb.ListValue{}
	for i := 2; i < totalDepth; i++ {
		cur = &structpb.ListValue{Values: []*structpb.Value{
			structpb.NewListValue(cur),
		}}
	}
	return &structpb.Struct{Fields: map[string]*structpb.Value{
		"a": structpb.NewListValue(cur),
	}}
}

func TestValidateCreateSessionRequest(t *testing.T) {
	ctx := context.Background()
	sessPath := field.NewPath("session")
	validTS := timestamppb.New(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	// "é" is 1 rune and 2 UTF-8 bytes; 128 * 2 = 256 bytes, 128 * 2 + 1 = 257 bytes.
	utf8_256 := strings.Repeat("é", 128)
	utf8_257 := utf8_256 + "a"

	tests := []struct {
		name string
		req  *v1alpha1.CreateSessionRequest
		want field.ErrorList
	}{
		{
			name: "minimal valid",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "diagnose-1"}},
			},
		},
		{
			name: "lowercase UUID name",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "550e8400-e29b-41d4-a716-446655440000"}},
			},
		},
		{
			name: "uppercase UUID name rejected",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{Name: "550E8400-E29B-41D4-A716-446655440000"}},
			},
			want: field.ErrorList{field.Invalid(sessPath.Child("metadata", "name"), nil, "").WithOrigin("format=k8s-short-name")},
		},
		{
			name: "missing session",
			req:  &v1alpha1.CreateSessionRequest{},
			want: field.ErrorList{field.Required(sessPath, "")},
		},
		{
			name: "missing metadata",
			req:  &v1alpha1.CreateSessionRequest{Session: &v1alpha1.Session{}},
			want: field.ErrorList{field.Required(sessPath.Child("metadata"), "")},
		},
		{
			name: "missing name",
			req:  &v1alpha1.CreateSessionRequest{Session: &v1alpha1.Session{Metadata: &v1alpha1.ObjectMeta{}}},
			want: field.ErrorList{field.Required(sessPath.Child("metadata", "name"), "")},
		},
		{
			name: "display_name exact 256 ASCII bytes",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{
					Metadata: &v1alpha1.ObjectMeta{Name: "diagnose-1"},
					Spec: &v1alpha1.SessionSpec{
						DisplayName: strings.Repeat("a", apivalidation.MaxSessionDisplayNameBytes),
						ExpireTime:  validTS,
					},
				},
			},
		},
		{
			name: "display_name 257 ASCII bytes rejected",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{
					Metadata: &v1alpha1.ObjectMeta{Name: "diagnose-1"},
					Spec: &v1alpha1.SessionSpec{
						DisplayName: strings.Repeat("a", apivalidation.MaxSessionDisplayNameBytes+1),
					},
				},
			},
			want: field.ErrorList{field.TooLong(sessPath.Child("spec", "display_name"), nil, apivalidation.MaxSessionDisplayNameBytes).WithOrigin("maxBytes")},
		},
		{
			name: "display_name exact 256 multi-byte UTF-8 bytes",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{
					Metadata: &v1alpha1.ObjectMeta{Name: "diagnose-1"},
					Spec:     &v1alpha1.SessionSpec{DisplayName: utf8_256},
				},
			},
		},
		{
			name: "display_name 257 multi-byte UTF-8 bytes rejected",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{
					Metadata: &v1alpha1.ObjectMeta{Name: "diagnose-1"},
					Spec:     &v1alpha1.SessionSpec{DisplayName: utf8_257},
				},
			},
			want: field.ErrorList{field.TooLong(sessPath.Child("spec", "display_name"), nil, apivalidation.MaxSessionDisplayNameBytes).WithOrigin("maxBytes")},
		},
		{
			name: "display_name with NUL rejected",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{
					Metadata: &v1alpha1.ObjectMeta{Name: "diagnose-1"},
					Spec:     &v1alpha1.SessionSpec{DisplayName: "bad\x00name"},
				},
			},
			want: field.ErrorList{field.Invalid(sessPath.Child("spec", "display_name"), nil, "")},
		},
		{
			name: "labels exact 16 KiB",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{
					Metadata: &v1alpha1.ObjectMeta{
						Name:   "diagnose-1",
						Labels: map[string]string{"k": strings.Repeat("v", apivalidation.MaxSessionLabelsBytes-1)},
					},
				},
			},
		},
		{
			name: "labels 16 KiB + 1 byte rejected",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{
					Metadata: &v1alpha1.ObjectMeta{
						Name:   "diagnose-1",
						Labels: map[string]string{"k": strings.Repeat("v", apivalidation.MaxSessionLabelsBytes)},
					},
				},
			},
			want: field.ErrorList{field.TooLong(sessPath.Child("metadata", "labels"), nil, apivalidation.MaxSessionLabelsBytes)},
		},
		{
			name: "oversized labels with NUL returns only TooLong",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{
					Metadata: &v1alpha1.ObjectMeta{
						Name: "diagnose-1",
						Labels: map[string]string{
							"bad\x00key": "bad\x00val",
							"big":        strings.Repeat("v", apivalidation.MaxSessionLabelsBytes),
						},
					},
				},
			},
			want: field.ErrorList{field.TooLong(sessPath.Child("metadata", "labels"), nil, apivalidation.MaxSessionLabelsBytes)},
		},
		{
			name: "label key with NUL rejected",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{
					Metadata: &v1alpha1.ObjectMeta{
						Name:   "diagnose-1",
						Labels: map[string]string{"bad\x00key": "ok"},
					},
				},
			},
			want: field.ErrorList{field.Invalid(sessPath.Child("metadata", "labels").Key("bad\x00key"), nil, "")},
		},
		{
			name: "label value with NUL rejected",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{
					Metadata: &v1alpha1.ObjectMeta{
						Name:   "diagnose-1",
						Labels: map[string]string{"env": "bad\x00val"},
					},
				},
			},
			want: field.ErrorList{field.Invalid(sessPath.Child("metadata", "labels").Key("env"), nil, "")},
		},
		{
			name: "invalid expire_time rejected",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{
					Metadata: &v1alpha1.ObjectMeta{Name: "diagnose-1"},
					Spec: &v1alpha1.SessionSpec{
						ExpireTime: &timestamppb.Timestamp{Seconds: 0, Nanos: 1_000_000_000},
					},
				},
			},
			want: field.ErrorList{field.Invalid(sessPath.Child("spec", "expire_time"), nil, "")},
		},
		{
			name: "expire_time out of range rejected",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{
					Metadata: &v1alpha1.ObjectMeta{Name: "diagnose-1"},
					Spec: &v1alpha1.SessionSpec{
						ExpireTime: &timestamppb.Timestamp{Seconds: 253402300800},
					},
				},
			},
			want: field.ErrorList{field.Invalid(sessPath.Child("spec", "expire_time"), nil, "")},
		},
		{
			name: "client-supplied status allowed and ignored by server",
			req: &v1alpha1.CreateSessionRequest{
				Session: &v1alpha1.Session{
					Metadata: &v1alpha1.ObjectMeta{Name: "diagnose-1"},
					Status:   &v1alpha1.SessionStatus{LastSeq: 42},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, apivalidation.ValidateCreateSessionRequest(ctx, tt.req), tt.want)
		})
	}
}

func TestValidateGetAndDeleteSessionRequest(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct {
		name     string
		atespace string
		sessName string
		want     field.ErrorList
	}{
		{name: "valid default atespace", sessName: "diagnose-1"},
		{name: "valid explicit atespace", atespace: "team-a", sessName: "diagnose-1"},
		{name: "missing name", want: field.ErrorList{field.Required(field.NewPath("name"), "")}},
		{name: "invalid name", sessName: "Bad_Name", want: field.ErrorList{field.Invalid(field.NewPath("name"), nil, "").WithOrigin("format=k8s-short-name")}},
		{name: "invalid atespace", atespace: "Team-A", sessName: "diagnose-1", want: field.ErrorList{field.Invalid(field.NewPath("atespace"), nil, "").WithOrigin("format=k8s-short-name")}},
	} {
		t.Run("get/"+tt.name, func(t *testing.T) {
			assertValidateErr(t, apivalidation.ValidateGetSessionRequest(ctx, &v1alpha1.GetSessionRequest{
				Atespace: tt.atespace,
				Name:     tt.sessName,
			}), tt.want)
		})
		t.Run("delete/"+tt.name, func(t *testing.T) {
			assertValidateErr(t, apivalidation.ValidateDeleteSessionRequest(ctx, &v1alpha1.DeleteSessionRequest{
				Atespace: tt.atespace,
				Name:     tt.sessName,
			}), tt.want)
		})
	}
}

func TestValidateListSessionsRequest(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name string
		req  *v1alpha1.ListSessionsRequest
		want field.ErrorList
	}{
		{name: "empty atespace", req: &v1alpha1.ListSessionsRequest{}},
		{name: "wildcard atespace", req: &v1alpha1.ListSessionsRequest{Atespace: "*"}},
		{name: "default atespace", req: &v1alpha1.ListSessionsRequest{Atespace: "default", PageSize: 50}},
		{
			name: "atespace with NUL rejected",
			req:  &v1alpha1.ListSessionsRequest{Atespace: "team\x00a"},
			want: field.ErrorList{field.Invalid(field.NewPath("atespace"), nil, "")},
		},
		{
			name: "negative page_size rejected",
			req:  &v1alpha1.ListSessionsRequest{PageSize: -1},
			want: field.ErrorList{field.Invalid(field.NewPath("page_size"), nil, "").WithOrigin("minimum")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, apivalidation.ValidateListSessionsRequest(ctx, tt.req), tt.want)
		})
	}
}

func TestValidateAppendEventRequest(t *testing.T) {
	ctx := context.Background()
	evPath := field.NewPath("event")
	zero := int64(0)
	neg := int64(-1)
	pos := int64(7)
	// Compact JSON for {"p":"<n x's>"} is n + 8 bytes.
	exactPayload := mustStruct(t, map[string]any{"p": strings.Repeat("x", apivalidation.MaxSessionEventPayloadBytes-8)})
	overPayload := mustStruct(t, map[string]any{"p": strings.Repeat("x", apivalidation.MaxSessionEventPayloadBytes-7)})
	utf8_256 := strings.Repeat("é", 128)
	utf8_257 := utf8_256 + "a"

	reqWith := func(ev *v1alpha1.SessionEvent) *v1alpha1.AppendEventRequest {
		return &v1alpha1.AppendEventRequest{SessionName: "diagnose-1", Event: ev}
	}

	tests := []struct {
		name string
		req  *v1alpha1.AppendEventRequest
		want field.ErrorList
	}{
		{
			name: "minimal valid",
			req:  reqWith(&v1alpha1.SessionEvent{Type: "tool_call"}),
		},
		{
			name: "full valid with expected_seq 0",
			req: &v1alpha1.AppendEventRequest{
				Atespace:           "team-a",
				SessionName:        "diagnose-1",
				ExpectedSessionUid: strings.Repeat("u", apivalidation.MaxSessionExpectedUIDBytes),
				ExpectedSeq:        &zero,
				Event: &v1alpha1.SessionEvent{
					Author:         "my-agent",
					TaskName:       "diagnose-1",
					Type:           "tool_call",
					IdempotencyKey: utf8_256,
					Payload:        mustStruct(t, map[string]any{"cmd": "go test ./..."}),
					BlobRef:        strings.Repeat("b", apivalidation.MaxSessionEventBlobRefBytes),
				},
			},
		},
		{
			name: "expected_seq positive",
			req: &v1alpha1.AppendEventRequest{
				SessionName: "diagnose-1",
				ExpectedSeq: &pos,
				Event:       &v1alpha1.SessionEvent{Type: "tool_call"},
			},
		},
		{
			name: "expected_seq negative rejected",
			req: &v1alpha1.AppendEventRequest{
				SessionName: "diagnose-1",
				ExpectedSeq: &neg,
				Event:       &v1alpha1.SessionEvent{Type: "tool_call"},
			},
			want: field.ErrorList{field.Invalid(field.NewPath("expected_seq"), nil, "").WithOrigin("minimum")},
		},
		{
			name: "missing session_name and event",
			req:  &v1alpha1.AppendEventRequest{},
			want: field.ErrorList{
				field.Required(field.NewPath("session_name"), ""),
				field.Required(evPath, ""),
			},
		},
		{
			name: "missing event.type",
			req:  reqWith(&v1alpha1.SessionEvent{}),
			want: field.ErrorList{field.Required(evPath.Child("type"), "")},
		},
		{
			name: "expected_session_uid 129 bytes rejected",
			req: &v1alpha1.AppendEventRequest{
				SessionName:        "diagnose-1",
				ExpectedSessionUid: strings.Repeat("u", apivalidation.MaxSessionExpectedUIDBytes+1),
				Event:              &v1alpha1.SessionEvent{Type: "tool_call"},
			},
			want: field.ErrorList{field.TooLong(field.NewPath("expected_session_uid"), nil, apivalidation.MaxSessionExpectedUIDBytes).WithOrigin("maxBytes")},
		},
		{
			name: "expected_session_uid with NUL rejected",
			req: &v1alpha1.AppendEventRequest{
				SessionName:        "diagnose-1",
				ExpectedSessionUid: "uid\x001",
				Event:              &v1alpha1.SessionEvent{Type: "tool_call"},
			},
			want: field.ErrorList{field.Invalid(field.NewPath("expected_session_uid"), nil, "")},
		},
		{
			name: "author 257 multi-byte UTF-8 rejected",
			req:  reqWith(&v1alpha1.SessionEvent{Author: utf8_257, Type: "tool_call"}),
			want: field.ErrorList{field.TooLong(evPath.Child("author"), nil, apivalidation.MaxSessionEventFieldBytes).WithOrigin("maxBytes")},
		},
		{
			name: "type 257 ASCII bytes rejected",
			req:  reqWith(&v1alpha1.SessionEvent{Type: strings.Repeat("t", apivalidation.MaxSessionEventFieldBytes+1)}),
			want: field.ErrorList{field.TooLong(evPath.Child("type"), nil, apivalidation.MaxSessionEventFieldBytes).WithOrigin("maxBytes")},
		},
		{
			name: "idempotency_key 257 multi-byte UTF-8 rejected",
			req:  reqWith(&v1alpha1.SessionEvent{Type: "tool_call", IdempotencyKey: utf8_257}),
			want: field.ErrorList{field.TooLong(evPath.Child("idempotency_key"), nil, apivalidation.MaxSessionEventFieldBytes).WithOrigin("maxBytes")},
		},
		{
			name: "blob_ref 2049 bytes rejected",
			req:  reqWith(&v1alpha1.SessionEvent{Type: "tool_call", BlobRef: strings.Repeat("b", apivalidation.MaxSessionEventBlobRefBytes+1)}),
			want: field.ErrorList{field.TooLong(evPath.Child("blob_ref"), nil, apivalidation.MaxSessionEventBlobRefBytes).WithOrigin("maxBytes")},
		},
		{
			name: "author with NUL rejected",
			req:  reqWith(&v1alpha1.SessionEvent{Author: "a\x00b", Type: "tool_call"}),
			want: field.ErrorList{field.Invalid(evPath.Child("author"), nil, "")},
		},
		{
			name: "task_name with NUL rejected",
			req:  reqWith(&v1alpha1.SessionEvent{TaskName: "a\x00b", Type: "tool_call"}),
			want: field.ErrorList{field.Invalid(evPath.Child("task_name"), nil, "").WithOrigin("format=k8s-short-name")},
		},
		{
			name: "type with NUL rejected",
			req:  reqWith(&v1alpha1.SessionEvent{Type: "a\x00b"}),
			want: field.ErrorList{field.Invalid(evPath.Child("type"), nil, "")},
		},
		{
			name: "idempotency_key with NUL rejected",
			req:  reqWith(&v1alpha1.SessionEvent{Type: "tool_call", IdempotencyKey: "k\x001"}),
			want: field.ErrorList{field.Invalid(evPath.Child("idempotency_key"), nil, "")},
		},
		{
			name: "blob_ref with NUL rejected",
			req:  reqWith(&v1alpha1.SessionEvent{Type: "tool_call", BlobRef: "s3://bucket/a\x00b"}),
			want: field.ErrorList{field.Invalid(evPath.Child("blob_ref"), nil, "")},
		},
		{
			name: "empty payload object allowed",
			req:  reqWith(&v1alpha1.SessionEvent{Type: "tool_call", Payload: &structpb.Struct{}}),
		},
		{
			name: "payload with NUL byte allowed",
			req:  reqWith(&v1alpha1.SessionEvent{Type: "tool_call", Payload: mustStruct(t, map[string]any{"out": "a\x00b", "k\x00": "v"})}),
		},
		{
			name: "payload exact 262144 compacted bytes",
			req:  reqWith(&v1alpha1.SessionEvent{Type: "tool_call", Payload: exactPayload}),
		},
		{
			name: "payload 262145 compacted bytes rejected",
			req:  reqWith(&v1alpha1.SessionEvent{Type: "tool_call", Payload: overPayload}),
			want: field.ErrorList{field.TooLong(evPath.Child("payload"), nil, apivalidation.MaxSessionEventPayloadBytes)},
		},
		{
			name: "payload depth 100 structs allowed",
			req:  reqWith(&v1alpha1.SessionEvent{Type: "tool_call", Payload: nestedStruct(apivalidation.MaxSessionEventPayloadDepth)}),
		},
		{
			name: "payload depth 101 structs rejected",
			req:  reqWith(&v1alpha1.SessionEvent{Type: "tool_call", Payload: nestedStruct(apivalidation.MaxSessionEventPayloadDepth + 1)}),
			want: field.ErrorList{field.Invalid(evPath.Child("payload"), nil, "")},
		},
		{
			name: "payload depth 100 lists allowed",
			req:  reqWith(&v1alpha1.SessionEvent{Type: "tool_call", Payload: nestedListInStruct(apivalidation.MaxSessionEventPayloadDepth)}),
		},
		{
			name: "payload depth 101 lists rejected",
			req:  reqWith(&v1alpha1.SessionEvent{Type: "tool_call", Payload: nestedListInStruct(apivalidation.MaxSessionEventPayloadDepth + 1)}),
			want: field.ErrorList{field.Invalid(evPath.Child("payload"), nil, "")},
		},
		{
			name: "payload NaN rejected",
			req: reqWith(&v1alpha1.SessionEvent{
				Type:    "tool_call",
				Payload: &structpb.Struct{Fields: map[string]*structpb.Value{"n": structpb.NewNumberValue(math.NaN())}},
			}),
			want: field.ErrorList{field.Invalid(evPath.Child("payload"), nil, "")},
		},
		{
			name: "payload +Inf rejected",
			req: reqWith(&v1alpha1.SessionEvent{
				Type:    "tool_call",
				Payload: &structpb.Struct{Fields: map[string]*structpb.Value{"n": structpb.NewNumberValue(math.Inf(1))}},
			}),
			want: field.ErrorList{field.Invalid(evPath.Child("payload"), nil, "")},
		},
		{
			name: "payload -Inf rejected",
			req: reqWith(&v1alpha1.SessionEvent{
				Type:    "tool_call",
				Payload: &structpb.Struct{Fields: map[string]*structpb.Value{"n": structpb.NewNumberValue(math.Inf(-1))}},
			}),
			want: field.ErrorList{field.Invalid(evPath.Child("payload"), nil, "")},
		},
		{
			name: "payload nil Value rejected",
			req: reqWith(&v1alpha1.SessionEvent{
				Type:    "tool_call",
				Payload: &structpb.Struct{Fields: map[string]*structpb.Value{"n": nil}},
			}),
			want: field.ErrorList{field.Invalid(evPath.Child("payload"), nil, "")},
		},
		{
			name: "payload unset Value.Kind rejected",
			req: reqWith(&v1alpha1.SessionEvent{
				Type:    "tool_call",
				Payload: &structpb.Struct{Fields: map[string]*structpb.Value{"n": {}}},
			}),
			want: field.ErrorList{field.Invalid(evPath.Child("payload"), nil, "")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, apivalidation.ValidateAppendEventRequest(ctx, tt.req), tt.want)
		})
	}
}

func TestCompactSessionPayload(t *testing.T) {
	got, err := apivalidation.CompactSessionPayload(nil)
	if err != nil || got != nil {
		t.Fatalf("CompactSessionPayload(nil) = (%q, %v), want (nil, nil)", got, err)
	}

	got, err = apivalidation.CompactSessionPayload(&structpb.Struct{})
	if err != nil || string(got) != "{}" {
		t.Fatalf("CompactSessionPayload({}) = (%q, %v), want (\"{}\", nil)", got, err)
	}

	got, err = apivalidation.CompactSessionPayload(mustStruct(t, map[string]any{"s": "a\x00b"}))
	if err != nil || string(got) != `{"s":"a\u0000b"}` {
		t.Fatalf("CompactSessionPayload(NUL) = (%q, %v), want compacted escaped JSON", got, err)
	}

	exact := mustStruct(t, map[string]any{"p": strings.Repeat("x", apivalidation.MaxSessionEventPayloadBytes-8)})
	got, err = apivalidation.CompactSessionPayload(exact)
	if err != nil || len(got) != apivalidation.MaxSessionEventPayloadBytes {
		t.Fatalf("CompactSessionPayload(exact) len=%d err=%v", len(got), err)
	}

	over := mustStruct(t, map[string]any{"p": strings.Repeat("x", apivalidation.MaxSessionEventPayloadBytes-7)})
	if _, err := apivalidation.CompactSessionPayload(over); err == nil {
		t.Fatal("CompactSessionPayload(over) = nil error, want error")
	}

	// Each NUL byte expands to 6 bytes (\u0000). {"p":""} is 8 bytes;
	// 8 + 43689*6 + 2 = 262144, and +3 = 262145.
	nulExact := mustStruct(t, map[string]any{"p": strings.Repeat("\x00", 43689) + "xx"})
	got, err = apivalidation.CompactSessionPayload(nulExact)
	if err != nil || len(got) != apivalidation.MaxSessionEventPayloadBytes {
		t.Fatalf("CompactSessionPayload(nulExact) len=%d err=%v", len(got), err)
	}

	nulOver := mustStruct(t, map[string]any{"p": strings.Repeat("\x00", 43689) + "xxx"})
	if _, err := apivalidation.CompactSessionPayload(nulOver); err == nil {
		t.Fatal("CompactSessionPayload(nulOver) = nil error, want error")
	}

	// Verify 2-byte escapes (\b, \f, \n, \r, \t, ", \) do not overestimate size.
	escUnit := "\b\f\n\r\t\"\\"
	escExact := mustStruct(t, map[string]any{"p": strings.Repeat(escUnit, 18724)})
	got, err = apivalidation.CompactSessionPayload(escExact)
	if err != nil || len(got) != apivalidation.MaxSessionEventPayloadBytes {
		t.Fatalf("CompactSessionPayload(escExact) len=%d err=%v", len(got), err)
	}

	// Large 4 MiB string of NUL bytes is rejected before expanding to 24 MiB.
	nul4MiB := mustStruct(t, map[string]any{"p": strings.Repeat("\x00", 4<<20)})
	if _, err := apivalidation.CompactSessionPayload(nul4MiB); err == nil {
		t.Fatal("CompactSessionPayload(nul4MiB) = nil error, want error")
	}

	// Mixed primitive tokens at exact boundary: {"a":null,"b":true,"c":false,"d":1,"e":[1,2]} (45 bytes).
	mixed := mustStruct(t, map[string]any{"a": nil, "b": true, "c": false, "d": 1, "e": []any{1, 2}})
	if got, err := apivalidation.CompactSessionPayload(mixed); err != nil || len(got) != 45 {
		t.Fatalf("CompactSessionPayload(mixed) = (%q, %v), want len 45", got, err)
	}

	for name, s := range map[string]*structpb.Struct{
		"nil struct value":      {Fields: map[string]*structpb.Value{"s": {Kind: &structpb.Value_StructValue{StructValue: nil}}}},
		"nil list value":        {Fields: map[string]*structpb.Value{"l": {Kind: &structpb.Value_ListValue{ListValue: nil}}}},
		"typed nil NullValue":   {Fields: map[string]*structpb.Value{"v": {Kind: (*structpb.Value_NullValue)(nil)}}},
		"typed nil BoolValue":   {Fields: map[string]*structpb.Value{"v": {Kind: (*structpb.Value_BoolValue)(nil)}}},
		"typed nil StringValue": {Fields: map[string]*structpb.Value{"v": {Kind: (*structpb.Value_StringValue)(nil)}}},
		"typed nil NumberValue": {Fields: map[string]*structpb.Value{"v": {Kind: (*structpb.Value_NumberValue)(nil)}}},
		"typed nil StructValue": {Fields: map[string]*structpb.Value{"v": {Kind: (*structpb.Value_StructValue)(nil)}}},
		"typed nil ListValue":   {Fields: map[string]*structpb.Value{"v": {Kind: (*structpb.Value_ListValue)(nil)}}},
	} {
		if _, err := apivalidation.CompactSessionPayload(s); err == nil {
			t.Errorf("CompactSessionPayload(%s) = nil error, want error", name)
		}
	}

	// Verify exact float64 length matching against protojson at 262144 vs 262145 bytes.
	for _, tc := range []struct {
		name string
		val  float64
	}{
		{"zero", 0},
		{"neg_zero", math.Copysign(0, -1)},
		{"1e-7", 1e-7},
		{"1e-6", 1e-6},
		{"1e-9", 1e-9},
		{"1e-10", 1e-10},
		{"1e20", 1e20},
		{"1e21", 1e21},
		{"neg_max_float64", -math.MaxFloat64},
		{"smallest_nonzero", math.SmallestNonzeroFloat64},
	} {
		t.Run("float/"+tc.name, func(t *testing.T) {
			sample, err := apivalidation.CompactSessionPayload(&structpb.Struct{
				Fields: map[string]*structpb.Value{"n": structpb.NewNumberValue(tc.val)},
			})
			if err != nil {
				t.Fatalf("sample CompactSessionPayload(%v): %v", tc.val, err)
			}
			// {"n":<num>} has 6 framing bytes; {"n":<num>,"p":"<pad>"} has 13 framing bytes.
			numLen := len(sample) - 6
			pad := strings.Repeat("x", apivalidation.MaxSessionEventPayloadBytes-13-numLen)
			exact := &structpb.Struct{Fields: map[string]*structpb.Value{
				"n": structpb.NewNumberValue(tc.val),
				"p": structpb.NewStringValue(pad),
			}}
			got, err := apivalidation.CompactSessionPayload(exact)
			if err != nil || len(got) != apivalidation.MaxSessionEventPayloadBytes {
				t.Fatalf("exact(%v) len=%d err=%v, want len=%d", tc.val, len(got), err, apivalidation.MaxSessionEventPayloadBytes)
			}
			over := &structpb.Struct{Fields: map[string]*structpb.Value{
				"n": structpb.NewNumberValue(tc.val),
				"p": structpb.NewStringValue(pad + "x"),
			}}
			var overErr error
			allocs := testing.AllocsPerRun(5, func() {
				_, overErr = apivalidation.CompactSessionPayload(over)
			})
			if overErr == nil {
				t.Fatalf("over(%v) = nil error, want error", tc.val)
			}
			if allocs > 10 {
				t.Fatalf("over(%v) allocated %.0f times; expected rejection before marshaling", tc.val, allocs)
			}
		})
	}

	// 131069 x -math.MaxFloat64 (~3.2 MiB marshaled) must be rejected before marshaling.
	bigFloats := make([]*structpb.Value, 131069)
	for i := range bigFloats {
		bigFloats[i] = structpb.NewNumberValue(-math.MaxFloat64)
	}
	bigFloatPayload := &structpb.Struct{Fields: map[string]*structpb.Value{
		"n": {Kind: &structpb.Value_ListValue{ListValue: &structpb.ListValue{Values: bigFloats}}},
	}}
	var bigErr error
	allocs := testing.AllocsPerRun(5, func() {
		_, bigErr = apivalidation.CompactSessionPayload(bigFloatPayload)
	})
	if bigErr == nil || !strings.Contains(bigErr.Error(), "exceeds maximum compacted JSON size") {
		t.Fatalf("bigFloatPayload err = %v, want size error", bigErr)
	}
	if allocs > 10 {
		t.Fatalf("bigFloatPayload allocated %.0f times; expected rejection before marshaling", allocs)
	}
}

func TestValidateAndCompactAppendEventRequest(t *testing.T) {
	ctx := context.Background()

	assertExactErrors := func(t *testing.T, got, want field.ErrorList) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("errs = %v (len %d), want %v (len %d)", got, len(got), want, len(want))
		}
		for i := range got {
			if got[i].Type != want[i].Type || got[i].Field != want[i].Field || got[i].Detail != want[i].Detail || got[i].Origin != want[i].Origin {
				t.Fatalf("err[%d] = %+v, want %+v", i, got[i], want[i])
			}
		}
	}

	t.Run("nil event", func(t *testing.T) {
		req := &v1alpha1.AppendEventRequest{SessionName: "diagnose-1"}
		payload, errs := apivalidation.ValidateAndCompactAppendEventRequest(ctx, req)
		if payload != nil {
			t.Fatalf("payload = %q, want nil", payload)
		}
		assertExactErrors(t, errs, apivalidation.ValidateAppendEventRequest(ctx, req))
	})

	t.Run("nil payload", func(t *testing.T) {
		req := &v1alpha1.AppendEventRequest{
			SessionName: "diagnose-1",
			Event:       &v1alpha1.SessionEvent{Type: "tool_call"},
		}
		payload, errs := apivalidation.ValidateAndCompactAppendEventRequest(ctx, req)
		if payload != nil || len(errs) != 0 {
			t.Fatalf("got (%q, %v), want (nil, nil)", payload, errs)
		}
	})

	t.Run("valid payload", func(t *testing.T) {
		orig := mustStruct(t, map[string]any{"out": "a\x00b", "n": -math.MaxFloat64})
		req := &v1alpha1.AppendEventRequest{
			SessionName: "diagnose-1",
			Event:       &v1alpha1.SessionEvent{Author: "my-agent", Type: "tool_call", Payload: orig},
		}
		got, errs := apivalidation.ValidateAndCompactAppendEventRequest(ctx, req)
		if len(errs) != 0 {
			t.Fatalf("unexpected errs: %v", errs)
		}
		if req.Event.Payload != orig {
			t.Fatal("ValidateAndCompactAppendEventRequest mutated req.Event.Payload")
		}
		want, err := apivalidation.CompactSessionPayload(orig)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("payload = %q, want %q", got, want)
		}
	})

	t.Run("invalid non-payload field suppresses returned payload", func(t *testing.T) {
		req := &v1alpha1.AppendEventRequest{
			SessionName: "diagnose-1",
			Event:       &v1alpha1.SessionEvent{Payload: &structpb.Struct{}},
		}
		got, errs := apivalidation.ValidateAndCompactAppendEventRequest(ctx, req)
		if got != nil {
			t.Fatalf("payload = %q, want nil on invalid request", got)
		}
		assertExactErrors(t, errs, apivalidation.ValidateAppendEventRequest(ctx, req))
	})

	for name, badPayload := range map[string]*structpb.Struct{
		"oversized": mustStruct(t, map[string]any{"p": strings.Repeat("x", apivalidation.MaxSessionEventPayloadBytes-7)}),
		"depth 101": nestedStruct(apivalidation.MaxSessionEventPayloadDepth + 1),
		"NaN":       {Fields: map[string]*structpb.Value{"n": structpb.NewNumberValue(math.NaN())}},
		"typed nil": {Fields: map[string]*structpb.Value{"v": {Kind: (*structpb.Value_StringValue)(nil)}}},
	} {
		t.Run("invalid payload/"+name, func(t *testing.T) {
			req := &v1alpha1.AppendEventRequest{
				SessionName: "diagnose-1",
				Event:       &v1alpha1.SessionEvent{Type: "tool_call", Payload: badPayload},
			}
			got, errs := apivalidation.ValidateAndCompactAppendEventRequest(ctx, req)
			if got != nil {
				t.Fatalf("payload = %q, want nil", got)
			}
			assertExactErrors(t, errs, apivalidation.ValidateAppendEventRequest(ctx, req))
		})
	}
}

func TestValidateListEventsRequest(t *testing.T) {
	ctx := context.Background()
	makeTypes := func(n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = "tool_call"
		}
		return out
	}

	tests := []struct {
		name string
		req  *v1alpha1.ListEventsRequest
		want field.ErrorList
	}{
		{
			name: "minimal valid",
			req:  &v1alpha1.ListEventsRequest{SessionName: "diagnose-1"},
		},
		{
			name: "32 types valid",
			req:  &v1alpha1.ListEventsRequest{SessionName: "diagnose-1", Types: makeTypes(apivalidation.MaxSessionEventTypesFilter)},
		},
		{
			name: "33 types rejected",
			req:  &v1alpha1.ListEventsRequest{SessionName: "diagnose-1", Types: makeTypes(apivalidation.MaxSessionEventTypesFilter + 1)},
			want: field.ErrorList{field.TooMany(field.NewPath("types"), apivalidation.MaxSessionEventTypesFilter+1, apivalidation.MaxSessionEventTypesFilter).WithOrigin("maxItems")},
		},
		{
			name: "33 types with NUL returns only TooMany",
			req: func() *v1alpha1.ListEventsRequest {
				ts := makeTypes(apivalidation.MaxSessionEventTypesFilter + 1)
				ts[0] = "bad\x00type"
				ts[len(ts)-1] = "also\x00bad"
				return &v1alpha1.ListEventsRequest{SessionName: "diagnose-1", Types: ts}
			}(),
			want: field.ErrorList{field.TooMany(field.NewPath("types"), apivalidation.MaxSessionEventTypesFilter+1, apivalidation.MaxSessionEventTypesFilter).WithOrigin("maxItems")},
		},
		{
			name: "empty type element rejected",
			req:  &v1alpha1.ListEventsRequest{SessionName: "diagnose-1", Types: []string{"tool_call", ""}},
			want: field.ErrorList{field.TooShort(field.NewPath("types").Index(1), "", 1).WithOrigin("minLength")},
		},
		{
			name: "type element 256 bytes valid",
			req:  &v1alpha1.ListEventsRequest{SessionName: "diagnose-1", Types: []string{strings.Repeat("é", 128)}},
		},
		{
			name: "type element 257 bytes rejected",
			req:  &v1alpha1.ListEventsRequest{SessionName: "diagnose-1", Types: []string{strings.Repeat("é", 128) + "a"}},
			want: field.ErrorList{field.TooLong(field.NewPath("types").Index(0), nil, apivalidation.MaxSessionEventFieldBytes).WithOrigin("maxBytes")},
		},
		{
			name: "type element with NUL rejected",
			req:  &v1alpha1.ListEventsRequest{SessionName: "diagnose-1", Types: []string{"tool\x00call"}},
			want: field.ErrorList{field.Invalid(field.NewPath("types").Index(0), nil, "")},
		},
		{
			name: "expected_session_uid with NUL rejected",
			req:  &v1alpha1.ListEventsRequest{SessionName: "diagnose-1", ExpectedSessionUid: "uid\x001"},
			want: field.ErrorList{field.Invalid(field.NewPath("expected_session_uid"), nil, "")},
		},
		{
			name: "expected_session_uid 129 bytes rejected",
			req:  &v1alpha1.ListEventsRequest{SessionName: "diagnose-1", ExpectedSessionUid: strings.Repeat("u", apivalidation.MaxSessionExpectedUIDBytes+1)},
			want: field.ErrorList{field.TooLong(field.NewPath("expected_session_uid"), nil, apivalidation.MaxSessionExpectedUIDBytes).WithOrigin("maxBytes")},
		},
		{
			name: "negative after_seq rejected",
			req:  &v1alpha1.ListEventsRequest{SessionName: "diagnose-1", AfterSeq: -1},
			want: field.ErrorList{field.Invalid(field.NewPath("after_seq"), nil, "").WithOrigin("minimum")},
		},
		{
			name: "negative page_size rejected",
			req:  &v1alpha1.ListEventsRequest{SessionName: "diagnose-1", PageSize: -1},
			want: field.ErrorList{field.Invalid(field.NewPath("page_size"), nil, "").WithOrigin("minimum")},
		},
		{
			name: "missing session_name",
			req:  &v1alpha1.ListEventsRequest{},
			want: field.ErrorList{field.Required(field.NewPath("session_name"), "")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, apivalidation.ValidateListEventsRequest(ctx, tt.req), tt.want)
		})
	}
}
