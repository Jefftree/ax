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

package store_test

import (
	"math"
	"testing"

	"github.com/google/ax/internal/store"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/types/known/structpb"
)

func unknownFieldBytes() []byte {
	var b []byte
	b = protowire.AppendTag(b, 99, protowire.VarintType)
	b = protowire.AppendVarint(b, 1)
	return b
}

func TestNeedsStructJSONRoundTrip(t *testing.T) {
	clean, err := structpb.NewStruct(map[string]any{
		"str":  "hello",
		"num":  42.5,
		"bool": true,
		"null": nil,
		"list": []any{1, "two", false, nil, map[string]any{"k": "v"}},
		"obj":  map[string]any{"nested": []any{}},
	})
	if err != nil {
		t.Fatal(err)
	}

	rootUnknown := &structpb.Struct{}
	rootUnknown.ProtoReflect().SetUnknown(unknownFieldBytes())

	nestedUnknown := &structpb.Struct{}
	nestedUnknown.ProtoReflect().SetUnknown(unknownFieldBytes())

	valUnknown := structpb.NewStringValue("ok")
	valUnknown.ProtoReflect().SetUnknown(unknownFieldBytes())

	listUnknown := &structpb.ListValue{}
	listUnknown.ProtoReflect().SetUnknown(unknownFieldBytes())

	cases := []struct {
		name string
		in   *structpb.Struct
		want bool
	}{
		{"nil struct", nil, false},
		{"empty struct", &structpb.Struct{}, false},
		{"clean struct", clean, false},
		{"root unknown fields", rootUnknown, true},
		{"nested struct unknown fields", &structpb.Struct{Fields: map[string]*structpb.Value{"a": structpb.NewStructValue(nestedUnknown)}}, true},
		{"value unknown fields", &structpb.Struct{Fields: map[string]*structpb.Value{"a": valUnknown}}, true},
		{"list unknown fields", &structpb.Struct{Fields: map[string]*structpb.Value{"a": structpb.NewListValue(listUnknown)}}, true},
		{"non-zero NullValue", &structpb.Struct{Fields: map[string]*structpb.Value{"a": {Kind: &structpb.Value_NullValue{NullValue: structpb.NullValue(1)}}}}, true},
		{"NaN", &structpb.Struct{Fields: map[string]*structpb.Value{"a": structpb.NewNumberValue(math.NaN())}}, true},
		{"+Inf", &structpb.Struct{Fields: map[string]*structpb.Value{"a": structpb.NewNumberValue(math.Inf(1))}}, true},
		{"-Inf", &structpb.Struct{Fields: map[string]*structpb.Value{"a": structpb.NewNumberValue(math.Inf(-1))}}, true},
		{"nil map entry", &structpb.Struct{Fields: map[string]*structpb.Value{"a": nil}}, true},
		{"nil list entry", &structpb.Struct{Fields: map[string]*structpb.Value{"a": structpb.NewListValue(&structpb.ListValue{Values: []*structpb.Value{nil}})}}, true},
		{"nil struct container", &structpb.Struct{Fields: map[string]*structpb.Value{"a": {Kind: &structpb.Value_StructValue{StructValue: nil}}}}, true},
		{"nil list container", &structpb.Struct{Fields: map[string]*structpb.Value{"a": {Kind: &structpb.Value_ListValue{ListValue: nil}}}}, true},
		{"unset kind", &structpb.Struct{Fields: map[string]*structpb.Value{"a": {}}}, true},
		{"typed-nil NullValue wrapper", &structpb.Struct{Fields: map[string]*structpb.Value{"a": {Kind: (*structpb.Value_NullValue)(nil)}}}, true},
		{"typed-nil NumberValue wrapper", &structpb.Struct{Fields: map[string]*structpb.Value{"a": {Kind: (*structpb.Value_NumberValue)(nil)}}}, true},
		{"typed-nil StringValue wrapper", &structpb.Struct{Fields: map[string]*structpb.Value{"a": {Kind: (*structpb.Value_StringValue)(nil)}}}, true},
		{"typed-nil BoolValue wrapper", &structpb.Struct{Fields: map[string]*structpb.Value{"a": {Kind: (*structpb.Value_BoolValue)(nil)}}}, true},
		{"typed-nil StructValue wrapper", &structpb.Struct{Fields: map[string]*structpb.Value{"a": {Kind: (*structpb.Value_StructValue)(nil)}}}, true},
		{"typed-nil ListValue wrapper", &structpb.Struct{Fields: map[string]*structpb.Value{"a": {Kind: (*structpb.Value_ListValue)(nil)}}}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := store.NeedsStructJSONRoundTrip(tc.in); got != tc.want {
				t.Fatalf("NeedsStructJSONRoundTrip(%s) = %v, want %v", tc.name, got, tc.want)
			}
		})
	}

	if allocs := testing.AllocsPerRun(100, func() {
		if store.NeedsStructJSONRoundTrip(clean) {
			t.Fatal("expected clean struct to return false")
		}
	}); allocs != 0 {
		t.Fatalf("NeedsStructJSONRoundTrip allocated %v times per call, want 0", allocs)
	}
}
