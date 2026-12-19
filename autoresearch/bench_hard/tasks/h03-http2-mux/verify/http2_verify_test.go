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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestFrameEncodeDecodeAndMaxSize(t *testing.T) {
	var buf bytes.Buffer
	in := Frame{
		Type:     FrameData,
		Flags:    FlagEndStream,
		StreamID: 0x1234567,
		Payload:  []byte("hello http2"),
	}
	if err := WriteFrame(&buf, in); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	raw := buf.Bytes()
	if len(raw) != FrameHeaderLen+len(in.Payload) {
		t.Fatalf("frame len %d", len(raw))
	}
	// Set reserved bit in stream ID — ReadFrame must mask it off.
	raw[5] |= 0x80
	out, err := ReadFrame(bytes.NewReader(raw), DefaultMaxFrameSize)
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if out.Type != in.Type || out.Flags != in.Flags || out.StreamID != in.StreamID || !bytes.Equal(out.Payload, in.Payload) {
		t.Fatalf("frame mismatch: got %+v, want %+v", out, in)
	}
	// Exceed max frame size.
	_, err = ReadFrame(bytes.NewReader(raw), 4)
	var pe ProtoError
	if !errors.As(err, &pe) || pe.Code != ErrCodeFrameSize {
		t.Fatalf("expected ErrCodeFrameSize, got %v", err)
	}
	// Settings round-trip + bad length.
	sp := EncodeSettings([]Setting{{ID: SettingMaxFrameSize, Val: 32768}, {ID: SettingInitialWindowSize, Val: 1024}})
	ds, err := DecodeSettings(sp)
	if err != nil || len(ds) != 2 || ds[0].Val != 32768 {
		t.Fatalf("DecodeSettings: %+v %v", ds, err)
	}
	if _, err := DecodeSettings([]byte{1, 2, 3}); !errors.As(err, &pe) || pe.Code != ErrCodeFrameSize {
		t.Fatalf("expected ErrCodeFrameSize for bad settings, got %v", err)
	}
}

func TestHPACKStaticDynamicEvictionAndSensitive(t *testing.T) {
	enc := NewHPACKEncoder(128)
	dec := NewHPACKDecoder(128)

	hdrs := []HeaderField{
		{Name: ":method", Value: "GET"},
		{Name: ":path", Value: "/"},
		{Name: "x-custom-a", Value: "value-one"}, // 10+9+32 = 51
		{Name: "authorization", Value: "secret-tok", Sensitive: true},
	}
	b1 := enc.Encode(hdrs)
	b2 := enc.Encode(hdrs)
	if len(b1) == 0 || len(b2) >= len(b1) {
		t.Fatalf("expected second encode to be smaller via dynamic table: len1=%d len2=%d", len(b1), len(b2))
	}
	if enc.DynamicTableLen() != 1 {
		t.Fatalf("expected 1 dynamic entry (sensitive must not be indexed), got %d", enc.DynamicTableLen())
	}
	d1, err := dec.Decode(b1)
	if err != nil || len(d1) != len(hdrs) {
		t.Fatalf("Decode 1: %+v %v", d1, err)
	}
	if !d1[3].Sensitive {
		t.Fatalf("expected Sensitive=true on decoded authorization header")
	}
	d2, err := dec.Decode(b2)
	if err != nil || d2[2].Value != "value-one" {
		t.Fatalf("Decode 2: %+v %v", d2, err)
	}
	// Trigger eviction with two more 60-byte entries (120 + 51 > 128).
	more := []HeaderField{
		{Name: "x-pad-1", Value: strings.Repeat("a", 25)}, // 7+25+32=64
		{Name: "x-pad-2", Value: strings.Repeat("b", 25)}, // 7+25+32=64
	}
	bm := enc.Encode(more)
	if _, err := dec.Decode(bm); err != nil {
		t.Fatalf("Decode eviction: %v", err)
	}
	if enc.DynamicTableSize() > 128 || dec.DynamicTableSize() > 128 {
		t.Fatalf("dynamic table exceeded max 128: enc=%d dec=%d", enc.DynamicTableSize(), dec.DynamicTableSize())
	}
	// Oversized entry empties dynamic table without error.
	big := []HeaderField{{Name: "x-huge", Value: strings.Repeat("z", 200)}}
	bb := enc.Encode(big)
	if enc.DynamicTableLen() != 0 {
		t.Fatalf("expected empty table after oversized entry, got %d", enc.DynamicTableLen())
	}
	if _, err := dec.Decode(bb); err != nil {
		t.Fatalf("Decode oversized: %v", err)
	}
	// Invalid index 0.
	if _, err := dec.Decode([]byte{0x80}); err == nil {
		t.Fatalf("expected error for invalid index 0")
	}
}

func TestFlowWindowBounds(t *testing.T) {
	fw := NewFlowWindow(100)
	if fw.Available() != 100 || !fw.Consume(60) || fw.Available() != 40 {
		t.Fatalf("unexpected window after consume 60: %d", fw.Available())
	}
	if fw.Consume(50) || fw.Available() != 40 {
		t.Fatalf("consume should fail without mutating window")
	}
	var pe ProtoError
	if err := fw.Add(0); !errors.As(err, &pe) || pe.Code != ErrCodeProtocol {
		t.Fatalf("expected ErrCodeProtocol for zero add, got %v", err)
	}
	if err := fw.Add(MaxWindowSize); !errors.As(err, &pe) || pe.Code != ErrCodeFlowControl {
		t.Fatalf("expected ErrCodeFlowControl for overflow, got %v", err)
	}
}

func TestStreamStateMachine(t *testing.T) {
	s := NewStream(1)
	if err := s.Transition(FrameData, 0, true); err == nil {
		t.Fatal("DATA on idle must fail")
	}
	if err := s.Transition(FrameHeaders, 0, true); err != nil || s.State() != StateOpen {
		t.Fatalf("HEADERS on idle: state=%v err=%v", s.State(), err)
	}
	if err := s.Transition(FrameData, FlagEndStream, true); err != nil || s.State() != StateHalfClosedLocal {
		t.Fatalf("DATA+END_STREAM out: state=%v err=%v", s.State(), err)
	}
	if err := s.Transition(FrameData, 0, true); err == nil {
		t.Fatal("outbound DATA on half-closed(local) must fail")
	}
	if err := s.Transition(FrameData, FlagEndStream, false); err != nil || s.State() != StateClosed {
		t.Fatalf("DATA+END_STREAM in: state=%v err=%v", s.State(), err)
	}
	if err := s.Transition(FrameData, 0, false); err == nil {
		t.Fatal("DATA on closed must fail")
	}
}

func newPipePair(t *testing.T, clientCfg, serverCfg Config) (*Conn, *Conn) {
	t.Helper()
	cRaw, sRaw := net.Pipe()
	serverCfg.IsServer = true
	var (
		cc, sc *Conn
		ce, se error
		wg     sync.WaitGroup
	)
	wg.Add(2)
	go func() { defer wg.Done(); cc, ce = NewConn(cRaw, clientCfg) }()
	go func() { defer wg.Done(); sc, se = NewConn(sRaw, serverCfg) }()
	wg.Wait()
	if ce != nil || se != nil {
		t.Fatalf("NewConn failed: client=%v server=%v", ce, se)
	}
	t.Cleanup(func() {
		_ = cc.Close()
		_ = sc.Close()
	})
	return cc, sc
}

func TestPingAndSettingsAck(t *testing.T) {
	cc, _ := newPipePair(t, Config{}, Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	payload := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	if err := cc.Ping(ctx, payload); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}

func TestMultiplexedConcurrentStreams(t *testing.T) {
	var sc *Conn
	cc, server := newPipePair(t, Config{}, Config{
		OnStream: func(st *Stream) {
			body, err := io.ReadAll(st)
			if err != nil {
				return
			}
			_ = sc.SendHeaders(context.Background(), st.ID, []HeaderField{{Name: ":status", Value: "200"}}, false)
			_, _ = st.Write(bytes.ToUpper(body))
			_ = st.CloseWrite()
		},
	})
	sc = server

	const n = 20
	var wg sync.WaitGroup
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			st, err := cc.OpenStream(ctx, []HeaderField{
				{Name: ":method", Value: "POST"},
				{Name: ":path", Value: fmt.Sprintf("/s/%d", id)},
			}, false)
			if err != nil {
				errCh <- err
				return
			}
			msg := fmt.Sprintf("stream-%d-payload", id)
			if _, err := st.Write([]byte(msg)); err != nil {
				errCh <- err
				return
			}
			if err := st.CloseWrite(); err != nil {
				errCh <- err
				return
			}
			resp, err := io.ReadAll(st)
			if err != nil {
				errCh <- err
				return
			}
			if string(resp) != strings.ToUpper(msg) {
				errCh <- fmt.Errorf("stream %d: got %q, want %q", id, resp, strings.ToUpper(msg))
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestFlowControlBackpressureAndRelease(t *testing.T) {
	srvStreamCh := make(chan *Stream, 1)
	cc, _ := newPipePair(t, Config{}, Config{
		InitialWindowSize: 512,
		OnStream: func(st *Stream) {
			srvStreamCh <- st
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Give initial SETTINGS time to arrive.
	if err := cc.Ping(ctx, [8]byte{9}); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	st, err := cc.OpenStream(ctx, []HeaderField{{Name: ":method", Value: "POST"}}, false)
	if err != nil {
		t.Fatal(err)
	}
	srvSt := <-srvStreamCh
	data := bytes.Repeat([]byte("x"), 4096)
	done := make(chan error, 1)
	go func() {
		_, err := st.Write(data)
		_ = st.CloseWrite()
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("Write of 4096 bytes should have blocked on 512-byte window, returned: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	got, err := io.ReadAll(srvSt)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("server read: len=%d err=%v", len(got), err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Write error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Write stayed blocked after reader drained stream")
	}
}

func TestFragmentedHeadersContinuation(t *testing.T) {
	gotCh := make(chan []HeaderField, 1)
	cc, _ := newPipePair(t, Config{MaxFrameSize: 16384}, Config{
		MaxFrameSize: 16384,
		OnStream: func(st *Stream) {
			gotCh <- st.Headers()
		},
	})
	// Build a large header block (> 20KB) to force HEADERS + CONTINUATION.
	hdrs := []HeaderField{{Name: ":method", Value: "GET"}}
	for i := 0; i < 400; i++ {
		hdrs = append(hdrs, HeaderField{
			Name:  fmt.Sprintf("x-h-%03d", i),
			Value: strings.Repeat("v", 50),
		})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := cc.OpenStream(ctx, hdrs, true); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	select {
	case got := <-gotCh:
		if len(got) != len(hdrs) || got[399].Name != hdrs[399].Name {
			t.Fatalf("headers mismatch: got %d, want %d", len(got), len(hdrs))
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for fragmented headers")
	}
}

func TestStreamResetAndGoAway(t *testing.T) {
	srvCh := make(chan *Stream, 1)
	cc, sc := newPipePair(t, Config{}, Config{
		OnStream: func(st *Stream) { srvCh <- st },
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := cc.OpenStream(ctx, []HeaderField{{Name: ":method", Value: "GET"}}, false)
	if err != nil {
		t.Fatal(err)
	}
	srvSt := <-srvCh
	if err := sc.GoAway(ErrCodeNo); err != nil {
		t.Fatalf("GoAway: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	if _, err := cc.OpenStream(ctx, []HeaderField{{Name: ":method", Value: "GET"}}, true); err == nil {
		t.Fatal("expected OpenStream to fail after GOAWAY")
	}
	if err := st.Reset(ErrCodeCancel); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	buf := make([]byte, 16)
	if _, err := srvSt.Read(buf); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("expected reset error on peer read, got %v", err)
	}
}

func TestInvalidContinuationTriggersGoAway(t *testing.T) {
	cRaw, sRaw := net.Pipe()
	defer cRaw.Close()
	defer sRaw.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		sc, err := NewConn(sRaw, Config{IsServer: true})
		if err == nil {
			defer sc.Close()
			time.Sleep(500 * time.Millisecond)
		}
	}()
	// Send client preface + empty SETTINGS.
	_ = cRaw.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.WriteString(cRaw, ClientPreface); err != nil {
		t.Fatal(err)
	}
	_ = WriteFrame(cRaw, Frame{Type: FrameSettings})
	// Send HEADERS without END_HEADERS, then interleaved PING (illegal).
	_ = WriteFrame(cRaw, Frame{Type: FrameHeaders, StreamID: 1, Payload: []byte{0x82}})
	_ = WriteFrame(cRaw, Frame{Type: FramePing, Payload: make([]byte, 8)})

	sawGoAway := false
	_ = cRaw.SetReadDeadline(time.Now().Add(2 * time.Second))
	for i := 0; i < 10; i++ {
		f, err := ReadFrame(cRaw, DefaultMaxFrameSize)
		if err != nil {
			break
		}
		if f.Type == FrameGoAway {
			sawGoAway = true
			break
		}
	}
	if !sawGoAway {
		t.Fatal("expected GOAWAY after interleaved frame during CONTINUATION")
	}
}
