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

package tunnel

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// startFakeConnectProxy starts an HTTP or TLS server that terminates HTTP/1.1
// CONNECT requests, records the outer authority and TargetActorHeader, and
// relays the tunnel to backendAddr.
func startFakeConnectProxy(t *testing.T, useTLS bool, backendAddr string) (addr string, tlsCfg *tls.Config, lastReq func() (host, actor string)) {
	t.Helper()
	var (
		mu       sync.Mutex
		gotHost  string
		gotActor string
	)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "CONNECT required", http.StatusMethodNotAllowed)
			return
		}
		mu.Lock()
		gotHost = r.Host
		gotActor = r.Header.Get(TargetActorHeader)
		mu.Unlock()

		upstream, err := net.Dial("tcp", backendAddr)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			_ = upstream.Close()
			http.Error(w, "hijack unsupported", http.StatusInternalServerError)
			return
		}
		clientConn, rw, err := hj.Hijack()
		if err != nil {
			_ = upstream.Close()
			return
		}
		if _, err := rw.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			_ = clientConn.Close()
			_ = upstream.Close()
			return
		}
		if err := rw.Flush(); err != nil {
			_ = clientConn.Close()
			_ = upstream.Close()
			return
		}
		go func() {
			defer clientConn.Close()
			defer upstream.Close()
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				_, _ = io.Copy(upstream, rw)
				if cw, ok := upstream.(interface{ CloseWrite() error }); ok {
					_ = cw.CloseWrite()
				}
			}()
			go func() {
				defer wg.Done()
				_, _ = io.Copy(clientConn, upstream)
				if cw, ok := clientConn.(interface{ CloseWrite() error }); ok {
					_ = cw.CloseWrite()
				}
			}()
			wg.Wait()
		}()
	})

	var srv *httptest.Server
	if useTLS {
		srv = httptest.NewTLSServer(handler)
		roots := x509.NewCertPool()
		roots.AddCert(srv.Certificate())
		tlsCfg = &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    roots,
			// Verify DialRouterConnect strips h2 ALPN so CONNECT stays HTTP/1.1.
			NextProtos: []string{"h2", "http/1.1"},
		}
	} else {
		srv = httptest.NewServer(handler)
	}
	t.Cleanup(srv.Close)

	return srv.URL, tlsCfg, func() (string, string) {
		mu.Lock()
		defer mu.Unlock()
		return gotHost, gotActor
	}
}

func TestDialRouterConnect_HTTPAndTLS(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok:"+r.URL.Path)
	}))
	defer backend.Close()
	backendAddr := backend.Listener.Addr().String()

	for _, tc := range []struct {
		name      string
		useTLS    bool
		stripURL  bool
		target    string
		port      int
		wantHost  string
		wantActor string
	}{
		{
			name:      "https URL with TLS config",
			useTLS:    true,
			target:    "default/task-1",
			port:      8098,
			wantHost:  "task-1:8098",
			wantActor: "default/task-1",
		},
		{
			name:      "bare host:port with TLS config",
			useTLS:    true,
			stripURL:  true,
			target:    "team-a/worker-2",
			port:      8098,
			wantHost:  "worker-2:8098",
			wantActor: "team-a/worker-2",
		},
		{
			name:      "http URL plaintext",
			useTLS:    false,
			target:    "default/setup-1",
			port:      8098,
			wantHost:  "setup-1:8098",
			wantActor: "default/setup-1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			routerURL, tlsCfg, lastReq := startFakeConnectProxy(t, tc.useTLS, backendAddr)
			routerAddr := routerURL
			if tc.stripURL {
				routerAddr = strings.TrimPrefix(strings.TrimPrefix(routerURL, "https://"), "http://")
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			conn, err := DialRouterConnect(ctx, routerAddr, tlsCfg, tc.target, tc.port)
			if err != nil {
				t.Fatalf("DialRouterConnect: %v", err)
			}
			defer conn.Close()

			if _, err := io.WriteString(conn, "GET /readyz HTTP/1.1\r\nHost: "+tc.wantHost+"\r\nConnection: close\r\n\r\n"); err != nil {
				t.Fatalf("writing tunneled request: %v", err)
			}
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatalf("reading tunneled response: %v", err)
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK || string(body) != "ok:/readyz" {
				t.Fatalf("tunneled response = %d %q, want 200 %q", resp.StatusCode, body, "ok:/readyz")
			}
			gotHost, gotActor := lastReq()
			if gotHost != tc.wantHost || gotActor != tc.wantActor {
				t.Errorf("CONNECT saw host=%q actor=%q, want %q %q", gotHost, gotActor, tc.wantHost, tc.wantActor)
			}
		})
	}
}

func TestDialRouterConnect_Rejected(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "not authorized", http.StatusForbidden)
	}))
	defer srv.Close()

	_, err := DialRouterConnect(context.Background(), srv.URL, nil, "default/task-1", 8098)
	var rejected *ConnectRejectedError
	if !errors.As(err, &rejected) {
		t.Fatalf("DialRouterConnect error = %T (%v), want *ConnectRejectedError", err, err)
	}
	if rejected.StatusCode != http.StatusForbidden || rejected.Destination != "task-1:8098" || !strings.Contains(rejected.Message, "not authorized") {
		t.Fatalf("ConnectRejectedError = %+v, want 403 for task-1:8098 with body", rejected)
	}
}

func TestParseRouterConnectAddr(t *testing.T) {
	for _, tc := range []struct {
		name       string
		raw        string
		defaultTLS bool
		wantAddr   string
		wantTLS    bool
	}{
		{
			name:     "portless https defaults to RouterConnectPort 8444",
			raw:      "https://atenet-router.ate-system.svc.cluster.local",
			wantAddr: "atenet-router.ate-system.svc.cluster.local:8444",
			wantTLS:  true,
		},
		{
			name:     "explicit https port preserved",
			raw:      "https://atenet-router.ate-system.svc.cluster.local:9444",
			wantAddr: "atenet-router.ate-system.svc.cluster.local:9444",
			wantTLS:  true,
		},
		{
			name:       "portless http defaults to 80 and ignores defaultTLS",
			raw:        "http://127.0.0.1",
			defaultTLS: true,
			wantAddr:   "127.0.0.1:80",
			wantTLS:    false,
		},
		{
			name:       "bare host:port honors defaultTLS",
			raw:        "127.0.0.1:8444",
			defaultTLS: true,
			wantAddr:   "127.0.0.1:8444",
			wantTLS:    true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr, useTLS, err := parseRouterConnectAddr(tc.raw, tc.defaultTLS)
			if err != nil {
				t.Fatalf("parseRouterConnectAddr(%q): %v", tc.raw, err)
			}
			if addr != tc.wantAddr || useTLS != tc.wantTLS {
				t.Errorf("parseRouterConnectAddr(%q, %v) = (%q, %v), want (%q, %v)", tc.raw, tc.defaultTLS, addr, useTLS, tc.wantAddr, tc.wantTLS)
			}
		})
	}
}

func TestInClusterRouterTLSConfig(t *testing.T) {
	cfg := InClusterRouterTLSConfig()
	if cfg.MinVersion != tls.VersionTLS12 {
		t.Errorf("MinVersion = %v, want TLS 1.2", cfg.MinVersion)
	}
	if cfg.ServerName != routerServerName {
		t.Errorf("ServerName = %q, want %q", cfg.ServerName, routerServerName)
	}
	if cfg.GetClientCertificate == nil {
		t.Fatal("GetClientCertificate is nil")
	}
}

func TestDialRouterConnect_PreservesBufferedBytes(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()

	go func() {
		conn, err := lis.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = http.ReadRequest(bufio.NewReader(conn))
		// Send CONNECT response and immediate payload in a single write so
		// bufio.Reader buffers part of the payload past the header boundary.
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\n\r\nimmediate-payload")
	}()

	conn, err := DialRouterConnect(context.Background(), "http://"+lis.Addr().String(), nil, "default/task-1", 8098)
	if err != nil {
		t.Fatalf("DialRouterConnect: %v", err)
	}
	defer conn.Close()

	got, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("reading tunneled payload: %v", err)
	}
	if string(got) != "immediate-payload" {
		t.Fatalf("payload = %q, want %q", got, "immediate-payload")
	}
}

func TestDialRouterConnect_ContextCanceled(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()

	accepted := make(chan struct{})
	go func() {
		conn, err := lis.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		close(accepted)
		// Never answer the CONNECT request.
		_, _ = io.Copy(io.Discard, conn)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err = DialRouterConnect(ctx, "http://"+lis.Addr().String(), nil, "default/task-1", 8098)
	if err == nil {
		t.Fatal("expected error when CONNECT hangs until context timeout")
	}
	<-accepted
}

func TestDialRouterConnect_ValidationErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		addr string
		port int
	}{
		{"empty address", "", 8098},
		{"unsupported scheme", "ftp://router:8444", 8098},
		{"port zero", "http://127.0.0.1:8444", 0},
		{"port too large", "http://127.0.0.1:8444", 70000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DialRouterConnect(context.Background(), tc.addr, nil, "default/task-1", tc.port); err == nil {
				t.Fatalf("expected error for addr=%q port=%d", tc.addr, tc.port)
			}
		})
	}
}
