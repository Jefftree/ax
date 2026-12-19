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

package h2mux

type HPACKEncoder struct{}
type HPACKDecoder struct{}

func NewHPACKEncoder(maxTableSize uint32) *HPACKEncoder { return &HPACKEncoder{} }
func (e *HPACKEncoder) SetMaxDynamicTableSize(size uint32) {}
func (e *HPACKEncoder) Encode(fields []HeaderField) []byte { return nil }
func (e *HPACKEncoder) DynamicTableSize() uint32           { return 0 }
func (e *HPACKEncoder) DynamicTableLen() int               { return 0 }

func NewHPACKDecoder(maxTableSize uint32) *HPACKDecoder { return &HPACKDecoder{} }
func (d *HPACKDecoder) SetMaxDynamicTableSize(size uint32) {}
func (d *HPACKDecoder) Decode(block []byte) ([]HeaderField, error) {
	return nil, ProtoError{Code: ErrCodeCompression, Reason: "not implemented"}
}
func (d *HPACKDecoder) DynamicTableSize() uint32 { return 0 }
func (d *HPACKDecoder) DynamicTableLen() int     { return 0 }
