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

import "io"

// ReadFrame reads a single HTTP/2 frame from r, validating length <= maxFrameSize
// and masking the reserved bit on StreamID.
func ReadFrame(r io.Reader, maxFrameSize uint32) (Frame, error) {
	return Frame{}, io.EOF
}

// WriteFrame writes a single HTTP/2 frame header (9 bytes) and payload to w.
func WriteFrame(w io.Writer, f Frame) error {
	return nil
}

// EncodeSettings / DecodeSettings encode and decode SETTINGS payloads (6 bytes per setting).
func EncodeSettings(settings []Setting) []byte          { return nil }
func DecodeSettings(payload []byte) ([]Setting, error)  { return nil, nil }
