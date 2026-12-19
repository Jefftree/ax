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

// Package wire defines the frozen inter-package frame format, error sentinels,
// and interfaces for the multi-package multiplexed RPC system. Do NOT modify this file.
package wire

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"
)

const (
	// FrameMagic identifies minirpc binary frames ("MRPC").
	FrameMagic uint32 = 0x4D525043
	// ProtocolVersion is the binary frame format version.
	ProtocolVersion uint8 = 1

	// Frame flags (bitmask).
	FlagCompressed uint8 = 1 << 0 // payload is gzip-compressed on the wire
	FlagResponse   uint8 = 1 << 1 // frame is a response (0 = request)
	FlagError      uint8 = 1 << 2 // response carries an RPC error in Status/Payload
	FlagPing       uint8 = 1 << 3 // health-probe ping frame
	FlagPong       uint8 = 1 << 4 // health-probe pong frame
)

// StatusCode classifies RPC outcomes carried in response frames.
type StatusCode uint16

const (
	CodeOK               StatusCode = 0
	CodeInvalidArgument  StatusCode = 1
	CodeNotFound         StatusCode = 2
	CodeDeadlineExceeded StatusCode = 3
	CodeCanceled         StatusCode = 4
	CodeUnavailable      StatusCode = 5
	CodeInternal         StatusCode = 6
)

var (
	// ErrNotImplemented is returned by starter stubs prior to implementation.
	ErrNotImplemented = errors.New("not implemented")
	// ErrCorruptFrame indicates an invalid magic, version, CRC32, or truncated binary frame.
	ErrCorruptFrame = errors.New("corrupt frame")
	// ErrFrameTooLarge indicates an encoded or decoded frame exceeds MaxFrameBytes.
	ErrFrameTooLarge = errors.New("frame too large")
	// ErrMethodNotFound indicates the requested Service.Method is not registered.
	ErrMethodNotFound = errors.New("method not found")
	// ErrMethodExists indicates a duplicate Service.Method registration.
	ErrMethodExists = errors.New("method already registered")
	// ErrCircuitOpen indicates the client pool circuit breaker is open.
	ErrCircuitOpen = errors.New("circuit breaker open")
	// ErrPoolClosed indicates the connection pool has been closed.
	ErrPoolClosed = errors.New("pool closed")
	// ErrDeadlineExceeded indicates an RPC call exceeded its propagated deadline.
	ErrDeadlineExceeded = errors.New("deadline exceeded")
)

// RPCError carries a structured status code and message across the wire.
type RPCError struct {
	Code    StatusCode
	Message string
}

func (e *RPCError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("rpc error (code=%d): %s", e.Code, e.Message)
}

// Unwrap maps well-known RPC status codes to standard sentinels so errors.Is works.
func (e *RPCError) Unwrap() error {
	if e == nil {
		return nil
	}
	switch e.Code {
	case CodeNotFound:
		return ErrMethodNotFound
	case CodeDeadlineExceeded:
		return ErrDeadlineExceeded
	case CodeCanceled:
		return context.Canceled
	default:
		return nil
	}
}

// Frame is the multiplexed wire envelope transmitted over a connection.
type Frame struct {
	ID         uint64            // Correlation ID for concurrent multiplexing
	Flags      uint8             // Bitmask of Flag*
	Status     StatusCode        // Response status code (CodeOK for requests)
	Method     string            // "Service.Method" (empty for ping/pong)
	DeadlineMs int64             // Optional remaining deadline in milliseconds (0 = none)
	Headers    map[string]string // Key-value metadata headers
	Payload    []byte            // Raw (uncompressed) payload bytes
}

// Codec encodes and decodes length-prefixed binary frames with CRC32 integrity.
type Codec interface {
	Encode(w io.Writer, f Frame) error
	Decode(r io.Reader) (Frame, error)
}

// Request is passed into registered handlers and middleware.
type Request struct {
	Method  string
	Headers map[string]string
	Payload []byte
}

// Response is returned by registered handlers and middleware.
type Response struct {
	Headers map[string]string
	Payload []byte
}

// Handler processes a single RPC call.
type Handler func(ctx context.Context, req Request) (Response, error)

// Middleware wraps a Handler.
type Middleware func(next Handler) Handler

// Registry stores service/method handlers and middleware and dispatches RPCs.
type Registry interface {
	Register(service, method string, h Handler) error
	RegisterService(service string, receiver any) error
	Use(mw ...Middleware)
	Dispatch(ctx context.Context, req Request, deadline time.Duration) (Response, error)
	Methods() []string
}

// Transport executes multiplexed RPC calls over a managed connection pool.
type Transport interface {
	RoundTrip(ctx context.Context, req Frame) (Frame, error)
	HealthCheck(ctx context.Context) error
	Close() error
}
