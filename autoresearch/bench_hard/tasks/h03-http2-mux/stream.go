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

// Stream represents a single HTTP/2 stream's state and buffered inbound data.
type Stream struct {
	ID uint32
}

func NewStream(id uint32) *Stream { return &Stream{ID: id} }
func (s *Stream) State() StreamState { return StateIdle }

// Transition validates and applies an RFC 9113 state transition.
// outbound is true when sending the frame, false when receiving it.
func (s *Stream) Transition(frameType FrameType, flags Flags, outbound bool) error {
	return ProtoError{Code: ErrCodeProtocol, StreamID: s.ID, Reason: "not implemented"}
}

func (s *Stream) Headers() []HeaderField         { return nil }
func (s *Stream) Read(p []byte) (int, error)     { return 0, nil }
func (s *Stream) Write(p []byte) (int, error)    { return 0, nil }
func (s *Stream) CloseWrite() error              { return nil }
func (s *Stream) Reset(code ErrCode) error       { return nil }
