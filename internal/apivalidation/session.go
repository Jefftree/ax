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

package apivalidation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

const (
	MaxSessionDisplayNameBytes  = 256
	MaxSessionLabelsBytes       = 16 * 1024
	MaxSessionEventFieldBytes   = 256
	MaxSessionEventBlobRefBytes = 2048
	MaxSessionEventPayloadBytes = 256 * 1024
	MaxSessionEventPayloadDepth = 100
	MaxSessionEventTypesFilter  = 32
	MaxSessionExpectedUIDBytes  = 128
)

var errSessionPayloadTooLarge = errors.New("payload exceeds maximum compacted JSON size")

func ValidateCreateSessionRequest(ctx context.Context, req *v1alpha1.CreateSessionRequest) field.ErrorList {
	op := operation.Operation{Type: operation.Create}
	return Validate_CreateSessionRequest(ctx, op, nil, req, nil)
}

func ValidateGetSessionRequest(ctx context.Context, req *v1alpha1.GetSessionRequest) field.ErrorList {
	op := operation.Operation{Type: operation.Create}
	return Validate_GetSessionRequest(ctx, op, nil, req, nil)
}

func ValidateListSessionsRequest(ctx context.Context, req *v1alpha1.ListSessionsRequest) field.ErrorList {
	op := operation.Operation{Type: operation.Create}
	return Validate_ListSessionsRequest(ctx, op, nil, req, nil)
}

func ValidateDeleteSessionRequest(ctx context.Context, req *v1alpha1.DeleteSessionRequest) field.ErrorList {
	op := operation.Operation{Type: operation.Create}
	return Validate_DeleteSessionRequest(ctx, op, nil, req, nil)
}

func ValidateAppendEventRequest(ctx context.Context, req *v1alpha1.AppendEventRequest) field.ErrorList {
	op := operation.Operation{Type: operation.Create}
	return Validate_AppendEventRequest(ctx, op, nil, req, nil)
}

// ValidateAndCompactAppendEventRequest validates req and returns the compacted
// JSON encoding of req.Event.Payload (or nil when unset) without compacting the
// payload twice.
func ValidateAndCompactAppendEventRequest(ctx context.Context, req *v1alpha1.AppendEventRequest) ([]byte, field.ErrorList) {
	if req.Event == nil {
		return nil, ValidateAppendEventRequest(ctx, req)
	}
	evCopy := &v1alpha1.SessionEvent{
		Seq:            req.Event.Seq,
		Uid:            req.Event.Uid,
		CreateTime:     req.Event.CreateTime,
		Author:         req.Event.Author,
		TaskName:       req.Event.TaskName,
		Type:           req.Event.Type,
		IdempotencyKey: req.Event.IdempotencyKey,
		BlobRef:        req.Event.BlobRef,
	}
	reqCopy := &v1alpha1.AppendEventRequest{
		Atespace:           req.Atespace,
		SessionName:        req.SessionName,
		Event:              evCopy,
		ExpectedSessionUid: req.ExpectedSessionUid,
		ExpectedSeq:        req.ExpectedSeq,
	}
	errs := ValidateAppendEventRequest(ctx, reqCopy)
	payload, err := CompactSessionPayload(req.Event.Payload)
	if err != nil {
		return nil, append(errs, sessionPayloadFieldError(field.NewPath("event", "payload"), err))
	}
	if len(errs) > 0 {
		return nil, errs
	}
	return payload, nil
}

func ValidateListEventsRequest(ctx context.Context, req *v1alpha1.ListEventsRequest) field.ErrorList {
	op := operation.Operation{Type: operation.Create}
	return Validate_ListEventsRequest(ctx, op, nil, req, nil)
}

// CompactSessionPayload validates payload and returns its compacted JSON
// encoding. It returns nil, nil when payload is nil.
//
// Nesting depth counts the root object as depth 1 and allows at most
// MaxSessionEventPayloadDepth levels of nested objects and arrays. Unset
// structpb values, nil nested containers, and non-finite numbers (NaN and Inf)
// are rejected. NUL bytes inside payload strings remain allowed and are
// escaped as \u0000 by JSON encoding.
func CompactSessionPayload(payload *structpb.Struct) ([]byte, error) {
	if payload == nil {
		return nil, nil
	}
	used := 0
	if err := validatePayloadStruct(payload, 1, &used); err != nil {
		return nil, err
	}
	raw, err := protojson.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encoding payload: %w", err)
	}
	var buf bytes.Buffer
	buf.Grow(min(len(raw), MaxSessionEventPayloadBytes+1))
	if err := json.Compact(&buf, raw); err != nil {
		return nil, fmt.Errorf("compacting payload: %w", err)
	}
	if buf.Len() > MaxSessionEventPayloadBytes {
		return nil, fmt.Errorf("%w: %d bytes > %d", errSessionPayloadTooLarge, buf.Len(), MaxSessionEventPayloadBytes)
	}
	return buf.Bytes(), nil
}

func addPayloadBytes(used *int, n int) error {
	if n > MaxSessionEventPayloadBytes-*used {
		return fmt.Errorf("%w: > %d bytes", errSessionPayloadTooLarge, MaxSessionEventPayloadBytes)
	}
	*used += n
	return nil
}

func addPayloadStringBytes(used *int, s string) error {
	if err := addPayloadBytes(used, 2); err != nil {
		return err
	}
	if err := addPayloadBytes(used, len(s)); err != nil {
		return err
	}
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '\b', '\f', '\n', '\r', '\t', '"', '\\':
			if err := addPayloadBytes(used, 1); err != nil {
				return err
			}
		default:
			if c < 0x20 {
				if err := addPayloadBytes(used, 5); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func validatePayloadStruct(s *structpb.Struct, depth int, used *int) error {
	if s == nil {
		return errors.New("payload contains a nil struct value")
	}
	if depth > MaxSessionEventPayloadDepth {
		return fmt.Errorf("payload exceeds maximum nesting depth of %d", MaxSessionEventPayloadDepth)
	}
	if err := addPayloadBytes(used, 2); err != nil {
		return err
	}
	if n := len(s.Fields); n > 0 {
		if err := addPayloadBytes(used, n); err != nil {
			return err
		}
		if err := addPayloadBytes(used, n-1); err != nil {
			return err
		}
	}
	for k, v := range s.Fields {
		if err := addPayloadStringBytes(used, k); err != nil {
			return err
		}
		if err := validatePayloadValue(v, depth, used); err != nil {
			return err
		}
	}
	return nil
}

// payloadFloatBytes returns the exact byte length protojson emits for a finite
// float64, matching google.golang.org/protobuf/internal/encoding/json.WriteFloat
// (including trimming the leading zero in negative single-digit exponents such
// as e-07 -> e-7).
func payloadFloatBytes(v float64) int {
	format := byte('f')
	if abs := math.Abs(v); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	var scratch [32]byte
	out := strconv.AppendFloat(scratch[:0], v, format, -1, 64)
	if format == 'e' && len(out) >= 4 && out[len(out)-4] == 'e' && out[len(out)-3] == '-' && out[len(out)-2] == '0' {
		return len(out) - 1
	}
	return len(out)
}

func validatePayloadValue(v *structpb.Value, depth int, used *int) error {
	if v == nil || v.Kind == nil {
		return errors.New("payload contains an unset value")
	}
	switch k := v.Kind.(type) {
	case *structpb.Value_NullValue:
		if k == nil {
			return errors.New("payload contains an unset value")
		}
		return addPayloadBytes(used, 4)
	case *structpb.Value_BoolValue:
		if k == nil {
			return errors.New("payload contains an unset value")
		}
		if k.BoolValue {
			return addPayloadBytes(used, 4)
		}
		return addPayloadBytes(used, 5)
	case *structpb.Value_StringValue:
		if k == nil {
			return errors.New("payload contains an unset value")
		}
		return addPayloadStringBytes(used, k.StringValue)
	case *structpb.Value_NumberValue:
		if k == nil {
			return errors.New("payload contains an unset value")
		}
		if math.IsNaN(k.NumberValue) || math.IsInf(k.NumberValue, 0) {
			return errors.New("payload numbers must be finite")
		}
		return addPayloadBytes(used, payloadFloatBytes(k.NumberValue))
	case *structpb.Value_StructValue:
		if k == nil {
			return errors.New("payload contains an unset value")
		}
		return validatePayloadStruct(k.StructValue, depth+1, used)
	case *structpb.Value_ListValue:
		if k == nil {
			return errors.New("payload contains an unset value")
		}
		if k.ListValue == nil {
			return errors.New("payload contains a nil list value")
		}
		if depth+1 > MaxSessionEventPayloadDepth {
			return fmt.Errorf("payload exceeds maximum nesting depth of %d", MaxSessionEventPayloadDepth)
		}
		if err := addPayloadBytes(used, 2); err != nil {
			return err
		}
		if n := len(k.ListValue.Values); n > 1 {
			if err := addPayloadBytes(used, n-1); err != nil {
				return err
			}
		}
		for _, elem := range k.ListValue.Values {
			if err := validatePayloadValue(elem, depth+1, used); err != nil {
				return err
			}
		}
		return nil
	default:
		return errors.New("payload contains an unsupported value kind")
	}
}

func rejectNUL(fldPath *field.Path, s string) *field.Error {
	if strings.IndexByte(s, 0) >= 0 {
		return field.Invalid(fldPath, field.OmitValueType{}, "must not contain NUL bytes")
	}
	return nil
}

func ValidateCustom_Session(_ context.Context, _ operation.Operation, fldPath *field.Path, s, _ *v1alpha1.Session) field.ErrorList {
	if s == nil {
		return nil
	}
	var errs field.ErrorList
	if labels := s.GetMetadata().GetLabels(); len(labels) > 0 {
		labelsPath := fldPath.Child("metadata", "labels")
		totalBytes := 0
		for k, v := range labels {
			if len(k) > MaxSessionLabelsBytes-totalBytes || len(v) > MaxSessionLabelsBytes-totalBytes-len(k) {
				return append(errs, field.TooLong(labelsPath, nil, MaxSessionLabelsBytes))
			}
			totalBytes += len(k) + len(v)
		}
		for _, k := range slices.Sorted(maps.Keys(labels)) {
			v := labels[k]
			if strings.IndexByte(k, 0) >= 0 || strings.IndexByte(v, 0) >= 0 {
				errs = append(errs, field.Invalid(labelsPath.Key(k), field.OmitValueType{}, "must not contain NUL bytes"))
			}
		}
	}
	return errs
}

func ValidateCustom_SessionSpec(_ context.Context, _ operation.Operation, fldPath *field.Path, spec, _ *v1alpha1.SessionSpec) field.ErrorList {
	if spec == nil {
		return nil
	}
	var errs field.ErrorList
	if err := rejectNUL(fldPath.Child("display_name"), spec.DisplayName); err != nil {
		errs = append(errs, err)
	}
	if spec.ExpireTime != nil {
		if err := spec.ExpireTime.CheckValid(); err != nil {
			errs = append(errs, field.Invalid(fldPath.Child("expire_time"), field.OmitValueType{}, err.Error()))
		}
	}
	return errs
}

func sessionPayloadFieldError(fldPath *field.Path, err error) *field.Error {
	if errors.Is(err, errSessionPayloadTooLarge) {
		return field.TooLong(fldPath, nil, MaxSessionEventPayloadBytes)
	}
	return field.Invalid(fldPath, field.OmitValueType{}, err.Error())
}

func ValidateCustom_SessionEvent(_ context.Context, _ operation.Operation, fldPath *field.Path, ev, _ *v1alpha1.SessionEvent) field.ErrorList {
	if ev == nil {
		return nil
	}
	var errs field.ErrorList
	for _, f := range []struct {
		name string
		val  string
	}{
		{"author", ev.Author},
		{"type", ev.Type},
		{"idempotency_key", ev.IdempotencyKey},
		{"blob_ref", ev.BlobRef},
	} {
		if err := rejectNUL(fldPath.Child(f.name), f.val); err != nil {
			errs = append(errs, err)
		}
	}
	if _, err := CompactSessionPayload(ev.Payload); err != nil {
		errs = append(errs, sessionPayloadFieldError(fldPath.Child("payload"), err))
	}
	return errs
}

func ValidateCustom_ListSessionsRequest(_ context.Context, _ operation.Operation, fldPath *field.Path, req, _ *v1alpha1.ListSessionsRequest) field.ErrorList {
	if req == nil {
		return nil
	}
	if err := rejectNUL(fldPath.Child("atespace"), req.Atespace); err != nil {
		return field.ErrorList{err}
	}
	return nil
}

func ValidateCustom_AppendEventRequest(_ context.Context, _ operation.Operation, fldPath *field.Path, req, _ *v1alpha1.AppendEventRequest) field.ErrorList {
	if req == nil {
		return nil
	}
	if err := rejectNUL(fldPath.Child("expected_session_uid"), req.ExpectedSessionUid); err != nil {
		return field.ErrorList{err}
	}
	return nil
}

func ValidateCustom_ListEventsRequest(_ context.Context, _ operation.Operation, fldPath *field.Path, req, _ *v1alpha1.ListEventsRequest) field.ErrorList {
	if req == nil {
		return nil
	}
	var errs field.ErrorList
	if len(req.Types) <= MaxSessionEventTypesFilter {
		for i, typ := range req.Types {
			if err := rejectNUL(fldPath.Child("types").Index(i), typ); err != nil {
				errs = append(errs, err)
			}
		}
	}
	if err := rejectNUL(fldPath.Child("expected_session_uid"), req.ExpectedSessionUid); err != nil {
		errs = append(errs, err)
	}
	return errs
}
