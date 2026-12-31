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

package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

const repeatedFieldEnvelopeBytes = 16

var (
	// ErrSessionExists reports that an active session with the same atespace
	// and name already exists.
	ErrSessionExists = errors.New("session already exists")
	// ErrSessionUIDMismatch reports that the target session's UID did not match
	// the expected UID or page-token UID.
	ErrSessionUIDMismatch = errors.New("session UID mismatch")
	// ErrSessionSeqMismatch reports that the target session's last_seq did not
	// match the expected sequence number.
	ErrSessionSeqMismatch = errors.New("session sequence mismatch")
	// ErrIdempotencyMismatch reports that an idempotency key was reused with
	// different caller event fields.
	ErrIdempotencyMismatch = errors.New("idempotency key reused with different event content")
	// ErrInvalidExpireTime reports that expire_time is missing validity or is
	// not strictly in the future relative to the store clock.
	ErrInvalidExpireTime = errors.New("expire time must be in the future")
	// ErrSessionBusy reports that acquiring a session write lock timed out.
	ErrSessionBusy = errors.New("session is busy")
)

// AppendEventParams configures a SessionStore.AppendEvent call.
type AppendEventParams struct {
	Atespace    string
	SessionName string
	Event       *v1alpha1.SessionEvent
	// PayloadJSON holds optional pre-compacted UTF-8 JSON for Event.Payload. It
	// is ignored when Event.Payload is nil. When Event.Payload is non-nil and
	// PayloadJSON is empty, the store marshals and compacts Event.Payload.
	PayloadJSON        []byte
	ExpectedSessionUID string
	ExpectedSeq        *int64
}

// ListEventsParams configures a SessionStore.ListEvents call.
type ListEventsParams struct {
	Atespace    string
	SessionName string
	AfterSeq    int64
	// Types is an optional exact-match OR filter on SessionEvent.type. Empty
	// matches all event types.
	Types              []string
	ExpectedSessionUID string
	TokenSessionUID    string
	Limit              int64
	// MaxBytes caps the cumulative protobuf wire size of returned events. At
	// least one event is always returned when any match exists. Values <= 0
	// disable the byte cap.
	MaxBytes int
}

// ListEventsResult holds one page of events returned by SessionStore.ListEvents.
type ListEventsResult struct {
	Events     []*v1alpha1.SessionEvent
	SessionUID string
	HasMore    bool
}

// SessionStore defines durable storage for SessionService sessions and their
// append-only event logs. Implementations own the clock used for timestamps
// and TTL expiration checks.
type SessionStore interface {
	Create(ctx context.Context, session *v1alpha1.Session) (*v1alpha1.Session, error)
	Get(ctx context.Context, atespace, name string) (*v1alpha1.Session, error)
	List(ctx context.Context, atespace string, limit, offset int64, maxBytes int) ([]*v1alpha1.Session, bool, error)
	Delete(ctx context.Context, atespace, name string) error
	AppendEvent(ctx context.Context, params AppendEventParams) (*v1alpha1.SessionEvent, error)
	ListEvents(ctx context.Context, params ListEventsParams) (ListEventsResult, error)
	DeleteExpired(ctx context.Context, limit int) (int, error)
}

// SameSessionEventBody reports whether a and b have identical caller-supplied
// event body fields (author, task_name, type, blob_ref, and payload),
// preserving the distinction between a nil payload and an empty struct payload.
func SameSessionEventBody(a, b *v1alpha1.SessionEvent) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.Author != b.Author || a.TaskName != b.TaskName || a.Type != b.Type || a.BlobRef != b.BlobRef {
		return false
	}
	if (a.Payload == nil) != (b.Payload == nil) {
		return false
	}
	return proto.Equal(a.Payload, b.Payload)
}

// CompactStructJSON marshals s to compacted UTF-8 JSON. It returns nil, nil
// when s is nil.
func CompactStructJSON(s *structpb.Struct) ([]byte, error) {
	if s == nil {
		return nil, nil
	}
	raw, err := protojson.Marshal(s)
	if err != nil {
		return nil, fmt.Errorf("marshaling payload: %w", err)
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		return nil, fmt.Errorf("compacting payload: %w", err)
	}
	return buf.Bytes(), nil
}

// NeedsStructJSONRoundTrip reports whether s contains any non-canonical or
// invalid protobuf structure that must be normalized through JSON (unknown
// fields, nil entries or containers, unset Value kinds, typed-nil oneof
// wrappers, non-zero NullValue, or non-finite numbers).
func NeedsStructJSONRoundTrip(s *structpb.Struct) bool {
	if s == nil {
		return false
	}
	if len(s.ProtoReflect().GetUnknown()) > 0 {
		return true
	}
	for _, v := range s.Fields {
		if needsValueJSONRoundTrip(v) {
			return true
		}
	}
	return false
}

func needsListJSONRoundTrip(l *structpb.ListValue) bool {
	if l == nil {
		return true
	}
	if len(l.ProtoReflect().GetUnknown()) > 0 {
		return true
	}
	for _, v := range l.Values {
		if needsValueJSONRoundTrip(v) {
			return true
		}
	}
	return false
}

func needsValueJSONRoundTrip(v *structpb.Value) bool {
	if v == nil || v.Kind == nil {
		return true
	}
	if len(v.ProtoReflect().GetUnknown()) > 0 {
		return true
	}
	switch k := v.Kind.(type) {
	case *structpb.Value_NullValue:
		return k == nil || k.NullValue != structpb.NullValue_NULL_VALUE
	case *structpb.Value_NumberValue:
		return k == nil || math.IsNaN(k.NumberValue) || math.IsInf(k.NumberValue, 0)
	case *structpb.Value_StringValue:
		return k == nil
	case *structpb.Value_BoolValue:
		return k == nil
	case *structpb.Value_StructValue:
		return k == nil || k.StructValue == nil || NeedsStructJSONRoundTrip(k.StructValue)
	case *structpb.Value_ListValue:
		return k == nil || needsListJSONRoundTrip(k.ListValue)
	default:
		return true
	}
}

// RoundTripStructJSON decodes raw JSON into a fresh structpb.Struct, returning
// nil, nil when raw is empty. Round-tripping strips protobuf unknown fields.
func RoundTripStructJSON(raw []byte) (*structpb.Struct, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var s structpb.Struct
	if err := protojson.Unmarshal(raw, &s); err != nil {
		return nil, fmt.Errorf("unmarshaling payload: %w", err)
	}
	return &s, nil
}

// SessionEventWireBytes returns the serialized protobuf size of ev plus a fixed
// allowance for the enclosing repeated-field tag and length varint.
func SessionEventWireBytes(ev *v1alpha1.SessionEvent) int {
	return proto.Size(ev) + repeatedFieldEnvelopeBytes
}

// SessionWireBytes returns the serialized protobuf size of s plus a fixed
// allowance for the enclosing repeated-field tag and length varint.
func SessionWireBytes(s *v1alpha1.Session) int {
	return proto.Size(s) + repeatedFieldEnvelopeBytes
}
