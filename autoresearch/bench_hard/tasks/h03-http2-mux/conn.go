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

import (
	"context"
	"net"
)

type Config struct {
	IsServer             bool
	InitialWindowSize    uint32 // defaults to DefaultInitialWindowSize
	MaxFrameSize         uint32 // defaults to DefaultMaxFrameSize
	MaxHeaderTableSize   uint32 // defaults to DefaultHeaderTableSize
	MaxConcurrentStreams uint32 // defaults to 100
	OnStream             func(*Stream)
}

type Conn struct{}

// NewConn performs the HTTP/2 connection preface / initial SETTINGS exchange
// and starts reader/writer loops over raw.
func NewConn(raw net.Conn, cfg Config) (*Conn, error) {
	return &Conn{}, nil
}

// OpenStream allocates the next stream ID (odd for client, even for server) and
// sends HEADERS (splitting into CONTINUATION if larger than peer MaxFrameSize).
func (c *Conn) OpenStream(ctx context.Context, headers []HeaderField, endStream bool) (*Stream, error) {
	return nil, ProtoError{Code: ErrCodeInternal, Reason: "not implemented"}
}

// SendHeaders sends HEADERS on an existing stream (e.g., server response headers).
func (c *Conn) SendHeaders(ctx context.Context, streamID uint32, headers []HeaderField, endStream bool) error {
	return ProtoError{Code: ErrCodeInternal, Reason: "not implemented"}
}

// Ping sends a PING frame and waits for the matching ACK.
func (c *Conn) Ping(ctx context.Context, data [8]byte) error {
	return ProtoError{Code: ErrCodeInternal, Reason: "not implemented"}
}

// GoAway sends a GOAWAY frame with the last processed peer stream ID and stops accepting new streams.
func (c *Conn) GoAway(code ErrCode) error { return nil }

// Close closes the connection and unblocks all waiting streams.
func (c *Conn) Close() error { return nil }
