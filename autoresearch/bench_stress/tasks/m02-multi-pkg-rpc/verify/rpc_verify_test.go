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

package verify_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"example.com/minirpc/pkg/codec"
	"example.com/minirpc/pkg/pool"
	"example.com/minirpc/pkg/registry"
	"example.com/minirpc/pkg/rpc"
	"example.com/minirpc/pkg/wire"
)

func TestCodecRoundTripAndCompression(t *testing.T) {
	c := codec.NewBinaryCodec(codec.Options{
		MaxFrameBytes:     64 * 1024,
		CompressThreshold: 128,
	})

	// 1. Small binary payload (with NULs and newlines) stays uncompressed.
	small := wire.Frame{
		ID:         42,
		Flags:      0,
		Status:     wire.CodeOK,
		Method:     "Echo.Ping",
		DeadlineMs: 2500,
		Headers:    map[string]string{"x-trace": "abc", "x-user": "alice"},
		Payload:    []byte{0, 1, 2, '\n', '\r', 255, 'z'},
	}
	var buf bytes.Buffer
	if err := c.Encode(&buf, small); err != nil {
		t.Fatalf("Encode small: %v", err)
	}
	gotSmall, err := c.Decode(&buf)
	if err != nil {
		t.Fatalf("Decode small: %v", err)
	}
	if gotSmall.ID != 42 || gotSmall.Method != "Echo.Ping" || gotSmall.DeadlineMs != 2500 {
		t.Fatalf("small header mismatch: %+v", gotSmall)
	}
	if gotSmall.Flags&wire.FlagCompressed != 0 {
		t.Fatalf("small frame should not be compressed: flags=%#x", gotSmall.Flags)
	}
	if !bytes.Equal(gotSmall.Payload, small.Payload) || gotSmall.Headers["x-trace"] != "abc" || gotSmall.Headers["x-user"] != "alice" {
		t.Fatalf("small body mismatch: payload=%v headers=%v", gotSmall.Payload, gotSmall.Headers)
	}

	// 2. Large repetitive payload compresses automatically below raw size and preserves FlagCompressed.
	bigPayload := bytes.Repeat([]byte("compressible-rpc-body-"), 200) // 4400 bytes
	big := wire.Frame{
		ID:      99,
		Method:  "Blob.Put",
		Headers: map[string]string{"k": "v"},
		Payload: bigPayload,
	}
	var compBuf bytes.Buffer
	if err := c.Encode(&compBuf, big); err != nil {
		t.Fatalf("Encode big: %v", err)
	}
	if compBuf.Len() >= len(bigPayload)/2 {
		t.Fatalf("expected compressed frame < %d bytes, got %d bytes", len(bigPayload)/2, compBuf.Len())
	}
	gotBig, err := c.Decode(&compBuf)
	if err != nil {
		t.Fatalf("Decode big: %v", err)
	}
	if gotBig.Flags&wire.FlagCompressed == 0 {
		t.Fatalf("expected FlagCompressed set on decoded frame, flags=%#x", gotBig.Flags)
	}
	if !bytes.Equal(gotBig.Payload, bigPayload) {
		t.Fatalf("decompressed payload len=%d != want %d", len(gotBig.Payload), len(bigPayload))
	}

	// 3. Oversized payload rejected with ErrFrameTooLarge.
	smallLimit := codec.NewBinaryCodec(codec.Options{MaxFrameBytes: 64})
	if err := smallLimit.Encode(&bytes.Buffer{}, wire.Frame{
		ID:      1,
		Method:  "Too.Big",
		Payload: bytes.Repeat([]byte("a"), 256),
	}); !errors.Is(err, wire.ErrFrameTooLarge) {
		t.Fatalf("oversized Encode err = %v, want ErrFrameTooLarge", err)
	}
}

func TestCodecCorruptionDetection(t *testing.T) {
	c := codec.NewBinaryCodec(codec.Options{MaxFrameBytes: 1024})
	var raw bytes.Buffer
	if err := c.Encode(&raw, wire.Frame{
		ID:      7,
		Method:  "Math.Add",
		Headers: map[string]string{"a": "1"},
		Payload: []byte("hello world"),
	}); err != nil {
		t.Fatalf("Encode: %v", err)
	}
	orig := raw.Bytes()

	// 1. Clean EOF on empty stream.
	if _, err := c.Decode(bytes.NewReader(nil)); !errors.Is(err, io.EOF) {
		t.Fatalf("empty Decode err = %v, want io.EOF", err)
	}

	// 2. Flip a byte in the body -> CRC32 mismatch -> ErrCorruptFrame.
	corruptBody := append([]byte(nil), orig...)
	corruptBody[len(corruptBody)-8] ^= 0xFF
	if _, err := c.Decode(bytes.NewReader(corruptBody)); !errors.Is(err, wire.ErrCorruptFrame) {
		t.Fatalf("flipped body err = %v, want ErrCorruptFrame", err)
	}

	// 3. Bad magic bytes -> ErrCorruptFrame.
	badMagic := append([]byte(nil), orig...)
	badMagic[0] ^= 0x01
	if _, err := c.Decode(bytes.NewReader(badMagic)); !errors.Is(err, wire.ErrCorruptFrame) {
		t.Fatalf("bad magic err = %v, want ErrCorruptFrame", err)
	}

	// 4. Truncated frame -> ErrCorruptFrame.
	if _, err := c.Decode(bytes.NewReader(orig[:len(orig)-3])); !errors.Is(err, wire.ErrCorruptFrame) {
		t.Fatalf("truncated frame err = %v, want ErrCorruptFrame", err)
	}
}

type sampleReflectService struct{}

func (s *sampleReflectService) Echo(_ context.Context, req wire.Request) (wire.Response, error) {
	return wire.Response{
		Headers: map[string]string{"echoed": req.Headers["in"]},
		Payload: append([]byte("echo:"), req.Payload...),
	}, nil
}

func (s *sampleReflectService) Slow(ctx context.Context, _ wire.Request) (wire.Response, error) {
	select {
	case <-time.After(500 * time.Millisecond):
		return wire.Response{Payload: []byte("done")}, nil
	case <-ctx.Done():
		return wire.Response{}, ctx.Err()
	}
}

func (s *sampleReflectService) IgnoredHelper(_ string) {}

func TestRegistryReflectionMiddlewareAndDeadline(t *testing.T) {
	reg := registry.New()
	if err := reg.RegisterService("Sample", &sampleReflectService{}); err != nil {
		t.Fatalf("RegisterService: %v", err)
	}
	if err := reg.Register("Manual", "Double", func(_ context.Context, req wire.Request) (wire.Response, error) {
		return wire.Response{Payload: append(append([]byte(nil), req.Payload...), req.Payload...)}, nil
	}); err != nil {
		t.Fatalf("Register Manual.Double: %v", err)
	}
	// Duplicate must return ErrMethodExists.
	if err := reg.Register("Sample", "Echo", func(_ context.Context, _ wire.Request) (wire.Response, error) {
		return wire.Response{}, nil
	}); !errors.Is(err, wire.ErrMethodExists) {
		t.Fatalf("duplicate Register err = %v, want ErrMethodExists", err)
	}
	if got := reg.Methods(); !slices.Equal(got, []string{"Manual.Double", "Sample.Echo", "Sample.Slow"}) {
		t.Fatalf("Methods() = %v", got)
	}

	var order []string
	var mu sync.Mutex
	reg.Use(
		func(next wire.Handler) wire.Handler {
			return func(ctx context.Context, req wire.Request) (wire.Response, error) {
				mu.Lock()
				order = append(order, "mw1-in")
				mu.Unlock()
				if req.Headers == nil {
					req.Headers = map[string]string{}
				}
				req.Headers["in"] = "from-mw1"
				resp, err := next(ctx, req)
				mu.Lock()
				order = append(order, "mw1-out")
				mu.Unlock()
				return resp, err
			}
		},
		func(next wire.Handler) wire.Handler {
			return func(ctx context.Context, req wire.Request) (wire.Response, error) {
				mu.Lock()
				order = append(order, "mw2-in")
				mu.Unlock()
				resp, err := next(ctx, req)
				mu.Lock()
				order = append(order, "mw2-out")
				mu.Unlock()
				return resp, err
			}
		},
	)

	callerHeaders := map[string]string{"caller": "orig"}
	resp, err := reg.Dispatch(context.Background(), wire.Request{
		Method:  "Sample.Echo",
		Headers: callerHeaders,
		Payload: []byte("hi"),
	}, time.Second)
	if err != nil {
		t.Fatalf("Dispatch Echo: %v", err)
	}
	if string(resp.Payload) != "echo:hi" || resp.Headers["echoed"] != "from-mw1" {
		t.Fatalf("Echo resp = %+v", resp)
	}
	if _, mutated := callerHeaders["in"]; mutated {
		t.Fatalf("Dispatch mutated caller headers map: %v", callerHeaders)
	}
	if !slices.Equal(order, []string{"mw1-in", "mw2-in", "mw2-out", "mw1-out"}) {
		t.Fatalf("middleware order = %v", order)
	}

	// Unknown method -> ErrMethodNotFound.
	if _, err := reg.Dispatch(context.Background(), wire.Request{Method: "No.Such"}, 0); !errors.Is(err, wire.ErrMethodNotFound) {
		t.Fatalf("unknown method err = %v, want ErrMethodNotFound", err)
	}

	// Deadline propagation -> ErrDeadlineExceeded.
	if _, err := reg.Dispatch(context.Background(), wire.Request{Method: "Sample.Slow"}, 30*time.Millisecond); !errors.Is(err, wire.ErrDeadlineExceeded) {
		t.Fatalf("Slow deadline err = %v, want ErrDeadlineExceeded", err)
	}
}

func TestPoolCircuitBreakerAndRetry(t *testing.T) {
	c := codec.NewBinaryCodec(codec.Options{})
	var (
		clockMu sync.Mutex
		now     = time.Unix(5000, 0)
		mode    atomic.Int32 // 0=ok, 1=fail-dial, 2=unavailable-once-then-ok, 3=invalid-arg
		dials   atomic.Int32
		calls   atomic.Int32
	)
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	dial := func(_ context.Context) (net.Conn, error) {
		dials.Add(1)
		if mode.Load() == 1 {
			return nil, errors.New("connection refused")
		}
		clientConn, serverConn := net.Pipe()
		go func() {
			defer serverConn.Close()
			var wmu sync.Mutex
			for {
				f, err := c.Decode(serverConn)
				if err != nil {
					return
				}
				var resp wire.Frame
				if f.Flags&wire.FlagPing != 0 {
					resp = wire.Frame{ID: f.ID, Flags: wire.FlagResponse | wire.FlagPong}
				} else {
					m := mode.Load()
					n := calls.Add(1)
					switch {
					case m == 2 && n == 1:
						resp = wire.Frame{ID: f.ID, Flags: wire.FlagResponse | wire.FlagError, Status: wire.CodeUnavailable, Payload: []byte("temp unavailable")}
					case m == 3:
						resp = wire.Frame{ID: f.ID, Flags: wire.FlagResponse | wire.FlagError, Status: wire.CodeInvalidArgument, Payload: []byte("bad arg")}
					default:
						resp = wire.Frame{ID: f.ID, Flags: wire.FlagResponse, Status: wire.CodeOK, Payload: []byte("ok")}
					}
				}
				wmu.Lock()
				_ = c.Encode(serverConn, resp)
				wmu.Unlock()
			}
		}()
		return clientConn, nil
	}

	p, err := pool.New(pool.Config{
		Dial:             dial,
		Codec:            c,
		MaxConns:         2,
		MaxRetries:       2,
		RetryBackoff:     time.Millisecond,
		FailureThreshold: 2,
		ResetTimeout:     200 * time.Millisecond,
		Now:              clock,
	})
	if err != nil {
		t.Fatalf("pool.New: %v", err)
	}
	defer p.Close()

	// 1. Retry succeeds when first call returns CodeUnavailable.
	mode.Store(2)
	resp, err := p.RoundTrip(context.Background(), wire.Frame{Method: "Svc.Ping"})
	if err != nil || resp.Status != wire.CodeOK || string(resp.Payload) != "ok" {
		t.Fatalf("retry on CodeUnavailable failed: resp=%+v err=%v", resp, err)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 attempts on CodeUnavailable retry, got %d", calls.Load())
	}

	// 2. Application error CodeInvalidArgument must NOT retry and must NOT trip circuit breaker.
	mode.Store(3)
	beforeCalls := calls.Load()
	resp, err = p.RoundTrip(context.Background(), wire.Frame{Method: "Svc.Bad"})
	if err != nil || resp.Status != wire.CodeInvalidArgument {
		t.Fatalf("CodeInvalidArgument resp=%+v err=%v", resp, err)
	}
	if calls.Load()-beforeCalls != 1 {
		t.Fatalf("CodeInvalidArgument should not retry: attempts=%d", calls.Load()-beforeCalls)
	}
	if p.BreakerState() != pool.StateClosed {
		t.Fatalf("breaker state = %s after app error, want closed", p.BreakerState())
	}

	// 3. Close existing pool and open a fresh one with MaxRetries=0 to test exact circuit breaker state transitions.
	_ = p.Close()
	mode.Store(1) // dial fails
	p2, err := pool.New(pool.Config{
		Dial:             dial,
		Codec:            c,
		MaxConns:         1,
		MaxRetries:       0,
		FailureThreshold: 2,
		ResetTimeout:     200 * time.Millisecond,
		Now:              clock,
	})
	if err != nil {
		t.Fatalf("pool.New p2: %v", err)
	}
	defer p2.Close()

	_, _ = p2.RoundTrip(context.Background(), wire.Frame{Method: "Svc.A"})
	_, _ = p2.RoundTrip(context.Background(), wire.Frame{Method: "Svc.B"})
	if p2.BreakerState() != pool.StateOpen {
		t.Fatalf("breaker state after 2 failures = %s, want open", p2.BreakerState())
	}
	dialsBefore := dials.Load()
	if _, err := p2.RoundTrip(context.Background(), wire.Frame{Method: "Svc.C"}); !errors.Is(err, wire.ErrCircuitOpen) {
		t.Fatalf("open circuit err = %v, want ErrCircuitOpen", err)
	}
	if dials.Load() != dialsBefore {
		t.Fatalf("open circuit should fast-fail without dialing")
	}

	// Advance clock past ResetTimeout -> half-open -> successful probe closes circuit.
	advance(250 * time.Millisecond)
	if p2.BreakerState() != pool.StateHalfOpen {
		t.Fatalf("breaker state after ResetTimeout = %s, want half-open", p2.BreakerState())
	}
	mode.Store(0)
	if resp, err := p2.RoundTrip(context.Background(), wire.Frame{Method: "Svc.Probe"}); err != nil || string(resp.Payload) != "ok" {
		t.Fatalf("half-open probe failed: resp=%+v err=%v", resp, err)
	}
	if p2.BreakerState() != pool.StateClosed {
		t.Fatalf("breaker state after probe success = %s, want closed", p2.BreakerState())
	}
}

func TestRPCNetPipeMultiplexing(t *testing.T) {
	c := codec.NewBinaryCodec(codec.Options{})
	reg := registry.New()

	slowEntered := make(chan struct{})
	releaseSlow := make(chan struct{})
	if err := reg.Register("Mux", "Slow", func(ctx context.Context, req wire.Request) (wire.Response, error) {
		close(slowEntered)
		select {
		case <-releaseSlow:
			return wire.Response{Payload: append([]byte("slow:"), req.Payload...)}, nil
		case <-ctx.Done():
			return wire.Response{}, ctx.Err()
		}
	}); err != nil {
		t.Fatalf("Register Slow: %v", err)
	}
	if err := reg.Register("Mux", "Fast", func(_ context.Context, req wire.Request) (wire.Response, error) {
		return wire.Response{Payload: append([]byte("fast:"), req.Payload...)}, nil
	}); err != nil {
		t.Fatalf("Register Fast: %v", err)
	}

	srv, err := rpc.NewServer(rpc.ServerConfig{Codec: c, Registry: reg})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Close()

	clientConn, serverConn := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.ServeConn(ctx, serverConn) }()

	var used atomic.Bool
	p, err := pool.New(pool.Config{
		Dial: func(_ context.Context) (net.Conn, error) {
			if used.Swap(true) {
				return nil, errors.New("only one pipe connection allowed")
			}
			return clientConn, nil
		},
		Codec:    c,
		MaxConns: 1,
	})
	if err != nil {
		t.Fatalf("pool.New: %v", err)
	}
	cl, err := rpc.NewClient(rpc.ClientConfig{Transport: p})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cl.Close()

	slowDone := make(chan error, 1)
	go func() {
		resp, cerr := cl.Call(ctx, "Mux.Slow", []byte("one"), nil)
		if cerr == nil && string(resp.Payload) != "slow:one" {
			cerr = fmt.Errorf("slow payload = %q", resp.Payload)
		}
		slowDone <- cerr
	}()

	select {
	case <-slowEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Mux.Slow to enter handler")
	}

	// All 12 concurrent Fast calls MUST complete while Slow is still blocked on the same net.Pipe()!
	var wg sync.WaitGroup
	errCh := make(chan error, 12)
	for i := range 12 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			payload := fmt.Sprintf("f-%d", idx)
			resp, cerr := cl.Call(ctx, "Mux.Fast", []byte(payload), nil)
			if cerr != nil {
				errCh <- cerr
				return
			}
			if string(resp.Payload) != "fast:"+payload {
				errCh <- fmt.Errorf("got %q want %q", resp.Payload, "fast:"+payload)
			}
		}(i)
	}
	fastDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(fastDone)
	}()
	select {
	case <-fastDone:
	case <-time.After(3 * time.Second):
		close(releaseSlow)
		t.Fatal("head-of-line blocking detected: Fast calls blocked behind Slow call on net.Pipe")
	}
	close(errCh)
	for cerr := range errCh {
		t.Fatalf("Fast call error: %v", cerr)
	}

	close(releaseSlow)
	if err := <-slowDone; err != nil {
		t.Fatalf("Slow call error: %v", err)
	}
}

type kvRPCService struct {
	mu   sync.RWMutex
	data map[string]string
}

func (k *kvRPCService) Put(_ context.Context, req wire.Request) (wire.Response, error) {
	key := req.Headers["key"]
	if key == "" {
		return wire.Response{}, &wire.RPCError{Code: wire.CodeInvalidArgument, Message: "missing key header"}
	}
	k.mu.Lock()
	k.data[key] = string(req.Payload)
	k.mu.Unlock()
	return wire.Response{Headers: map[string]string{"stored": key}, Payload: []byte("ok")}, nil
}

func (k *kvRPCService) Get(_ context.Context, req wire.Request) (wire.Response, error) {
	key := req.Headers["key"]
	k.mu.RLock()
	v, ok := k.data[key]
	k.mu.RUnlock()
	if !ok {
		return wire.Response{}, &wire.RPCError{Code: wire.CodeNotFound, Message: "key not found"}
	}
	return wire.Response{Headers: map[string]string{"key": key}, Payload: []byte(v)}, nil
}

func TestRPCNetListenerConcurrentMiddlewareAndHealth(t *testing.T) {
	c := codec.NewBinaryCodec(codec.Options{CompressThreshold: 128})
	reg := registry.New()
	if err := reg.RegisterService("KV", &kvRPCService{data: map[string]string{}}); err != nil {
		t.Fatalf("RegisterService KV: %v", err)
	}
	var mwHits atomic.Int64
	reg.Use(func(next wire.Handler) wire.Handler {
		return func(ctx context.Context, req wire.Request) (wire.Response, error) {
			mwHits.Add(1)
			resp, err := next(ctx, req)
			if err == nil {
				if resp.Headers == nil {
					resp.Headers = map[string]string{}
				}
				resp.Headers["x-mw"] = "applied"
			}
			return resp, err
		}
	})

	srv, err := rpc.NewServer(rpc.ServerConfig{Codec: c, Registry: reg})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	srvCtx, srvCancel := context.WithCancel(context.Background())
	defer srvCancel()
	go func() { _ = srv.Serve(srvCtx, ln) }()

	addr := ln.Addr().String()
	p, err := pool.New(pool.Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		},
		Codec:    c,
		MaxConns: 4,
	})
	if err != nil {
		t.Fatalf("pool.New: %v", err)
	}
	cl, err := rpc.NewClient(rpc.ClientConfig{Transport: p})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cl.Close()

	if err := cl.HealthCheck(context.Background()); err != nil {
		t.Fatalf("HealthCheck: %v", err)
	}

	// Verify structured error mapping.
	if _, err := cl.Call(context.Background(), "KV.Put", []byte("v"), nil); err == nil {
		t.Fatal("expected invalid argument error")
	} else {
		var rpcErr *wire.RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != wire.CodeInvalidArgument {
			t.Fatalf("err = %v, want CodeInvalidArgument", err)
		}
	}
	if _, err := cl.Call(context.Background(), "No.Method", nil, nil); !errors.Is(err, wire.ErrMethodNotFound) {
		t.Fatalf("unknown method err = %v, want ErrMethodNotFound", err)
	}

	// 32 concurrent goroutines x 8 Put+Get pairs with compressible payloads under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 32*8)
	for g := range 32 {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := range 8 {
				key := fmt.Sprintf("k-%d-%d", gid, i)
				val := strings.Repeat(fmt.Sprintf("val-%d-%d-", gid, i), 25)
				resp, cerr := cl.Call(context.Background(), "KV.Put", []byte(val), map[string]string{"key": key})
				if cerr != nil {
					errCh <- cerr
					return
				}
				if resp.Headers["x-mw"] != "applied" {
					errCh <- fmt.Errorf("missing middleware header: %v", resp.Headers)
					return
				}
				got, cerr := cl.Call(context.Background(), "KV.Get", nil, map[string]string{"key": key})
				if cerr != nil {
					errCh <- cerr
					return
				}
				if string(got.Payload) != val {
					errCh <- fmt.Errorf("key %s mismatch", key)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for cerr := range errCh {
		t.Fatalf("concurrent RPC error: %v", cerr)
	}
	if mwHits.Load() < 32*8*2 {
		t.Fatalf("mwHits = %d, want >= %d", mwHits.Load(), 32*8*2)
	}
}

func TestRPCCancellationAndDeadlineE2E(t *testing.T) {
	c := codec.NewBinaryCodec(codec.Options{})
	reg := registry.New()

	var serverSawDeadline atomic.Bool
	if err := reg.Register("Time", "Wait", func(ctx context.Context, _ wire.Request) (wire.Response, error) {
		<-ctx.Done()
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			serverSawDeadline.Store(true)
		}
		return wire.Response{}, ctx.Err()
	}); err != nil {
		t.Fatalf("Register Wait: %v", err)
	}
	if err := reg.Register("Time", "Fast", func(_ context.Context, req wire.Request) (wire.Response, error) {
		return wire.Response{Payload: req.Payload}, nil
	}); err != nil {
		t.Fatalf("Register Fast: %v", err)
	}

	srv, err := rpc.NewServer(rpc.ServerConfig{Codec: c, Registry: reg})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	srvCtx, srvCancel := context.WithCancel(context.Background())
	defer srvCancel()
	go func() { _ = srv.Serve(srvCtx, ln) }()

	addr := ln.Addr().String()
	p, err := pool.New(pool.Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		},
		Codec:    c,
		MaxConns: 1,
	})
	if err != nil {
		t.Fatalf("pool.New: %v", err)
	}
	cl, err := rpc.NewClient(rpc.ClientConfig{Transport: p})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cl.Close()

	// 1. Propagate short deadline to server.
	dlCtx, dlCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer dlCancel()
	_, err = cl.Call(dlCtx, "Time.Wait", nil, nil)
	if err == nil || (!errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, wire.ErrDeadlineExceeded)) {
		t.Fatalf("deadline call err = %v, want DeadlineExceeded", err)
	}
	// Give server handler a brief moment to record deadline observation.
	deadlineWait := time.Now().Add(500 * time.Millisecond)
	for !serverSawDeadline.Load() && time.Now().Before(deadlineWait) {
		time.Sleep(10 * time.Millisecond)
	}
	if !serverSawDeadline.Load() {
		t.Fatal("server handler did not observe propagated deadline expiration")
	}

	// 2. Client-side cancellation of one call must NOT break sibling calls on the same connection.
	cancelCtx, cancelCall := context.WithCancel(context.Background())
	go func() {
		time.Sleep(30 * time.Millisecond)
		cancelCall()
	}()
	if _, err := cl.Call(cancelCtx, "Time.Wait", nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled call err = %v, want context.Canceled", err)
	}
	resp, err := cl.Call(context.Background(), "Time.Fast", []byte("alive"), nil)
	if err != nil || string(resp.Payload) != "alive" {
		t.Fatalf("sibling call after cancel failed: resp=%+v err=%v", resp, err)
	}
}

func TestRPCE2ERecoveryAndGracefulShutdown(t *testing.T) {
	c := codec.NewBinaryCodec(codec.Options{})
	reg := registry.New()
	if err := reg.Register("Health", "Echo", func(_ context.Context, req wire.Request) (wire.Response, error) {
		return wire.Response{Payload: req.Payload}, nil
	}); err != nil {
		t.Fatalf("Register Echo: %v", err)
	}

	srv1, err := rpc.NewServer(rpc.ServerConfig{Codec: c, Registry: reg})
	if err != nil {
		t.Fatalf("NewServer 1: %v", err)
	}
	ln1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen 1: %v", err)
	}

	// Listener wrapper that drops the very first accepted connection to simulate peer crash.
	var accepted atomic.Int32
	dropFirstLn := &dropFirstListener{Listener: ln1, count: &accepted}
	ctx1, cancel1 := context.WithCancel(context.Background())
	go func() { _ = srv1.Serve(ctx1, dropFirstLn) }()

	var (
		addrMu   sync.RWMutex
		currAddr = ln1.Addr().String()
		clockMu  sync.Mutex
		now      = time.Unix(9000, 0)
	)
	p, err := pool.New(pool.Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			addrMu.RLock()
			a := currAddr
			addrMu.RUnlock()
			return (&net.Dialer{Timeout: 500 * time.Millisecond}).DialContext(ctx, "tcp", a)
		},
		Codec:            c,
		MaxConns:         2,
		MaxRetries:       2,
		RetryBackoff:     5 * time.Millisecond,
		FailureThreshold: 2,
		ResetTimeout:     200 * time.Millisecond,
		Now: func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		},
	})
	if err != nil {
		t.Fatalf("pool.New: %v", err)
	}
	cl, err := rpc.NewClient(rpc.ClientConfig{Transport: p})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	// First call hits dropped connection, retries cleanly, and succeeds!
	resp, err := cl.Call(context.Background(), "Health.Echo", []byte("recovered"), nil)
	if err != nil || string(resp.Payload) != "recovered" {
		t.Fatalf("call after dropped first conn failed: resp=%+v err=%v", resp, err)
	}

	// Shut down server 1 completely -> calls fail and trip circuit breaker open.
	cancel1()
	_ = srv1.Close()

	for range 3 {
		_, _ = cl.Call(context.Background(), "Health.Echo", []byte("down"), nil)
	}
	if p.BreakerState() != pool.StateOpen {
		t.Fatalf("expected breaker open after server shutdown, got %s", p.BreakerState())
	}

	// Start server 2 on a new port, advance clock past ResetTimeout, verify recovery to closed.
	srv2, err := rpc.NewServer(rpc.ServerConfig{Codec: c, Registry: reg})
	if err != nil {
		t.Fatalf("NewServer 2: %v", err)
	}
	ln2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen 2: %v", err)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	go func() { _ = srv2.Serve(ctx2, ln2) }()

	addrMu.Lock()
	currAddr = ln2.Addr().String()
	addrMu.Unlock()
	clockMu.Lock()
	now = now.Add(300 * time.Millisecond)
	clockMu.Unlock()

	resp, err = cl.Call(context.Background(), "Health.Echo", []byte("back-up"), nil)
	if err != nil || string(resp.Payload) != "back-up" {
		t.Fatalf("call after server restart failed: resp=%+v err=%v", resp, err)
	}
	if p.BreakerState() != pool.StateClosed {
		t.Fatalf("expected breaker closed after recovery, got %s", p.BreakerState())
	}

	// Clean graceful shutdown.
	if err := cl.Close(); err != nil {
		t.Fatalf("Client.Close: %v", err)
	}
	cancel2()
	if err := srv2.Close(); err != nil {
		t.Fatalf("Server.Close: %v", err)
	}
}

type dropFirstListener struct {
	net.Listener
	count *atomic.Int32
}

func (l *dropFirstListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if l.count.Add(1) == 1 {
			_ = c.Close()
			continue
		}
		return c, nil
	}
}
