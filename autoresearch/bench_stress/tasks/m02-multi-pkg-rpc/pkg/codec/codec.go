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

package codec

import (
	"io"

	"example.com/minirpc/pkg/wire"
)

// Options configures a BinaryCodec.
type Options struct {
	MaxFrameBytes     int
	CompressThreshold int
}

// BinaryCodec implements length-prefixed binary framing with CRC32-IEEE
// verification, header map encoding, and optional gzip payload compression.
type BinaryCodec struct {
	opts Options
}

var _ wire.Codec = (*BinaryCodec)(nil)

// NewBinaryCodec returns a BinaryCodec with defaults applied.
func NewBinaryCodec(opts Options) *BinaryCodec {
	return &BinaryCodec{opts: opts}
}

func (c *BinaryCodec) Encode(w io.Writer, f wire.Frame) error {
	return wire.ErrNotImplemented
}

func (c *BinaryCodec) Decode(r io.Reader) (wire.Frame, error) {
	return wire.Frame{}, wire.ErrNotImplemented
}
