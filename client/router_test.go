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

package client

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// newTestMTLS generates a CA, a server certificate valid for 127.0.0.1 and
// atenet-router.ate-system.svc, and a client certificate signed by that CA.
func newTestMTLS(t *testing.T) (serverTLS, clientTLS *tls.Config) {
	t.Helper()
	now := time.Now()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPool := x509.NewCertPool()
	caPool.AddCert(caCert)

	signLeaf := func(serial int64, cn string, extUsage x509.ExtKeyUsage, dnsNames []string, ips []net.IP) tls.Certificate {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    now.Add(-time.Hour),
			NotAfter:     now.Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{extUsage},
			DNSNames:     dnsNames,
			IPAddresses:  ips,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{
			Certificate: [][]byte{der, caDER},
			PrivateKey:  key,
		}
	}

	serverCert := signLeaf(2, "atenet-router.ate-system.svc", x509.ExtKeyUsageServerAuth,
		[]string{"atenet-router.ate-system.svc"}, []net.IP{net.ParseIP("127.0.0.1")})
	clientCert := signLeaf(3, "spiffe://cluster.local/ns/ax-system/sa/ax-server", x509.ExtKeyUsageClientAuth, nil, nil)

	serverTLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{serverCert},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		// Mirror atenet-router Envoy advertising both h2 and http/1.1.
		NextProtos: []string{"h2", "http/1.1"},
	}
	clientTLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		RootCAs:      caPool,
		Certificates: []tls.Certificate{clientCert},
		ServerName:   "atenet-router.ate-system.svc",
		NextProtos:   []string{"h2", "http/1.1"},
	}
	return serverTLS, clientTLS
}

func TestDialRouter_MTLSAndRoundTripper(t *testing.T) {
	serverTLS, clientTLS := newTestMTLS(t)

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
			http.Error(w, "missing verified client cert", http.StatusUnauthorized)
			return
		}
		if r.ProtoMajor != 1 {
			http.Error(w, fmt.Sprintf("expected HTTP/1.1, got HTTP/%d.%d", r.ProtoMajor, r.ProtoMinor), http.StatusBadRequest)
			return
		}
		w.Header().Set("X-Observed-Actor", r.Header.Get("ate-target-actor"))
		w.Header().Set("X-Observed-ALPN", r.TLS.NegotiatedProtocol)
		_, _ = io.WriteString(w, "ok")
	}))
	srv.EnableHTTP2 = true
	srv.TLS = serverTLS
	srv.StartTLS()
	t.Cleanup(srv.Close)

	router, err := DialRouter(context.Background(), RouterOptions{
		RouterURL: srv.URL + "/",
		TLSConfig: clientTLS,
	})
	if err != nil {
		t.Fatalf("DialRouter() error = %v", err)
	}
	t.Cleanup(func() { _ = router.Close() })

	if got := router.BaseURL(); got != srv.URL {
		t.Errorf("BaseURL() = %q, want %q", got, srv.URL)
	}
	// Caller's TLSConfig must not be mutated; router's TLSConfig pins http/1.1.
	if len(clientTLS.NextProtos) != 2 || clientTLS.NextProtos[0] != "h2" {
		t.Errorf("caller TLSConfig.NextProtos was mutated: %v", clientTLS.NextProtos)
	}
	gotTLS := router.TLSConfig()
	if gotTLS == nil || len(gotTLS.NextProtos) != 1 || gotTLS.NextProtos[0] != "http/1.1" {
		t.Fatalf("router.TLSConfig().NextProtos = %v, want [http/1.1]", gotTLS.NextProtos)
	}
	// Mutating the returned copy must not affect the router's own config.
	gotTLS.NextProtos = []string{"h2"}
	if got := router.TLSConfig().NextProtos; len(got) != 1 || got[0] != "http/1.1" {
		t.Errorf("mutating returned TLSConfig affected router: %v", got)
	}

	for _, tc := range []struct {
		name      string
		atespace  string
		actor     string
		wantActor string
	}{
		{"explicit atespace", "prod", "task-1", "prod/task-1"},
		{"default atespace", "", "task-2", "default/task-2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, router.BaseURL()+"/v1/version", nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := router.HTTPClient(tc.atespace, tc.actor).Do(req)
			if err != nil {
				t.Fatalf("HTTPClient.Do() error = %v", err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK || string(body) != "ok" {
				t.Fatalf("response = %d %q, want 200 ok", resp.StatusCode, body)
			}
			if got := resp.Header.Get("X-Observed-Actor"); got != tc.wantActor {
				t.Errorf("ate-target-actor = %q, want %q", got, tc.wantActor)
			}
			if got := resp.Header.Get("X-Observed-ALPN"); got != "http/1.1" {
				t.Errorf("negotiated ALPN = %q, want http/1.1", got)
			}
			// RoundTripper must not mutate the caller's request headers.
			if got := req.Header.Get("ate-target-actor"); got != "" {
				t.Errorf("caller request mutated with ate-target-actor=%q", got)
			}
		})
	}
}

func TestRouter_OpenLocalProxy_StreamingAndUpgrade(t *testing.T) {
	serverTLS, clientTLS := newTestMTLS(t)
	releaseSecondChunk := make(chan struct{})

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/stream", func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
			http.Error(w, "missing client cert", http.StatusUnauthorized)
			return
		}
		if got := r.Header.Get("ate-target-actor"); got != "prod/task-42" {
			http.Error(w, "bad target actor: "+got, http.StatusBadRequest)
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flusher", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "event-1\n")
		flusher.Flush()
		select {
		case <-releaseSecondChunk:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, "event-2\n")
		flusher.Flush()
	})
	mux.HandleFunc("/v1/ws", func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
			http.Error(w, "missing client cert", http.StatusUnauthorized)
			return
		}
		if r.ProtoMajor != 1 {
			http.Error(w, "expected HTTP/1.1 for upgrade", http.StatusBadRequest)
			return
		}
		if got := r.Header.Get("ate-target-actor"); got != "prod/task-42" {
			http.Error(w, "bad target actor: "+got, http.StatusBadRequest)
			return
		}
		if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			http.Error(w, "missing Upgrade: websocket", http.StatusBadRequest)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "no hijacker", http.StatusInternalServerError)
			return
		}
		conn, rw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()

		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nX-Target-Actor: " + r.Header.Get("ate-target-actor") + "\r\n\r\n")
		_ = rw.Flush()

		for {
			line, err := rw.ReadString('\n')
			if err != nil {
				return
			}
			_, _ = rw.WriteString("echo:" + line)
			if err := rw.Flush(); err != nil {
				return
			}
		}
	})

	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.TLS = serverTLS
	srv.StartTLS()
	t.Cleanup(srv.Close)

	router, err := DialRouter(context.Background(), RouterOptions{
		RouterURL: srv.URL,
		TLSConfig: clientTLS,
	})
	if err != nil {
		t.Fatalf("DialRouter() error = %v", err)
	}
	t.Cleanup(func() { _ = router.Close() })

	proxyURL, closeProxy, err := router.OpenLocalProxy(context.Background(), "prod", "task-42")
	if err != nil {
		t.Fatalf("OpenLocalProxy() error = %v", err)
	}
	t.Cleanup(closeProxy)

	if !strings.HasPrefix(proxyURL, "http://127.0.0.1:") {
		t.Fatalf("OpenLocalProxy() URL = %q, want http://127.0.0.1:<port>", proxyURL)
	}

	// 1. Streaming HTTP: first chunk arrives immediately before the second is written.
	resp, err := http.Get(proxyURL + "/v1/stream")
	if err != nil {
		t.Fatalf("GET /v1/stream via local proxy: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET /v1/stream = %d %q, want 200", resp.StatusCode, body)
	}
	sr := bufio.NewReader(resp.Body)
	chunk1, err := sr.ReadString('\n')
	if err != nil {
		t.Fatalf("reading chunk 1: %v", err)
	}
	if chunk1 != "event-1\n" {
		t.Fatalf("chunk 1 = %q, want event-1\\n", chunk1)
	}
	close(releaseSecondChunk)
	chunk2, err := sr.ReadString('\n')
	if err != nil {
		t.Fatalf("reading chunk 2: %v", err)
	}
	if chunk2 != "event-2\n" {
		t.Fatalf("chunk 2 = %q, want event-2\\n", chunk2)
	}

	// 2. HTTP 101 Switching Protocols (WebSocket upgrade) through local proxy -> mTLS server.
	proxyAddr := strings.TrimPrefix(proxyURL, "http://")
	conn, err := net.DialTimeout("tcp", proxyAddr, 2*time.Second)
	if err != nil {
		t.Fatalf("dialing local proxy: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	upgradeReq := "GET /v1/ws HTTP/1.1\r\n" +
		"Host: " + proxyAddr + "\r\n" +
		"Connection: Upgrade\r\n" +
		"Upgrade: websocket\r\n" +
		"Sec-WebSocket-Version: 13\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
	if _, err := io.WriteString(conn, upgradeReq); err != nil {
		t.Fatalf("writing upgrade request: %v", err)
	}

	br := bufio.NewReader(conn)
	upResp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("reading upgrade response: %v", err)
	}
	if upResp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade status = %d, want 101", upResp.StatusCode)
	}
	if got := upResp.Header.Get("X-Target-Actor"); got != "prod/task-42" {
		t.Errorf("X-Target-Actor = %q, want prod/task-42", got)
	}

	for _, msg := range []string{"hello\n", "world\n"} {
		if _, err := io.WriteString(conn, msg); err != nil {
			t.Fatalf("writing %q on upgraded conn: %v", msg, err)
		}
		reply, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("reading echo for %q: %v", msg, err)
		}
		if reply != "echo:"+msg {
			t.Fatalf("upgraded reply = %q, want %q", reply, "echo:"+msg)
		}
	}

	// 3. Closing proxy stops accepting new connections and is idempotent.
	closeProxy()
	closeProxy()
	if c, err := net.DialTimeout("tcp", proxyAddr, 200*time.Millisecond); err == nil {
		c.Close()
		t.Errorf("local proxy still accepted connections after closeFn")
	}
}

func TestDialRouter_EnvPortForwardAndErrors(t *testing.T) {
	isolate(t)
	t.Setenv("AX_ROUTER_URL", "http://127.0.0.1:9443/")

	// FromEnv reads AX_ROUTER_URL when RouterURL and Context are empty.
	r, err := DialRouter(context.Background(), RouterOptions{FromEnv: true})
	if err != nil {
		t.Fatalf("DialRouter(FromEnv) error = %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })
	if got := r.BaseURL(); got != "http://127.0.0.1:9443" {
		t.Errorf("BaseURL() = %q, want http://127.0.0.1:9443", got)
	}
	if r.TLSConfig() != nil {
		t.Errorf("expected nil TLSConfig for plain http RouterURL")
	}

	// Empty actor rejected by OpenLocalProxy.
	if _, _, err := r.OpenLocalProxy(context.Background(), "default", ""); err == nil {
		t.Errorf("OpenLocalProxy with empty actor succeeded, want error")
	}

	// Invalid RouterURL rejected.
	if _, err := DialRouter(context.Background(), RouterOptions{RouterURL: "atenet-router:443"}); err == nil {
		t.Errorf("DialRouter with schemeless URL succeeded, want error")
	}

	// No kubeconfig context when RouterURL is empty returns ErrNoContext.
	t.Setenv("AX_ROUTER_URL", "")
	if _, err := DialRouter(context.Background(), RouterOptions{}); !errors.Is(err, ErrNoContext) {
		t.Errorf("DialRouter without context = %v, want ErrNoContext", err)
	}

	// Explicit context without kubectl returns ErrKubectlNotFound.
	t.Setenv("PATH", t.TempDir())
	if _, err := DialRouter(context.Background(), RouterOptions{Context: "kind-local"}); !errors.Is(err, ErrKubectlNotFound) {
		t.Errorf("DialRouter without kubectl = %v, want ErrKubectlNotFound", err)
	}

	// Port-forward path via fake kubectl stays alive after dial ctx cancels.
	serverTLS, clientTLS := newTestMTLS(t)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.Header.Get("ate-target-actor"))
	}))
	srv.TLS = serverTLS
	srv.StartTLS()
	t.Cleanup(srv.Close)
	srvPort := srv.Listener.Addr().(*net.TCPAddr).Port

	binDir := t.TempDir()
	fakeKubectl := filepath.Join(binDir, "kubectl")
	script := fmt.Sprintf("#!/bin/sh\necho 'Forwarding from 127.0.0.1:%d -> 443'\nsleep 60\n", srvPort)
	if err := os.WriteFile(fakeKubectl, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir)

	dialCtx, cancelDial := context.WithCancel(context.Background())
	pfRouter, err := DialRouter(dialCtx, RouterOptions{
		Context:   "kind-local",
		TLSConfig: clientTLS,
	})
	if err != nil {
		t.Fatalf("DialRouter(port-forward) error = %v", err)
	}
	t.Cleanup(func() { _ = pfRouter.Close() })
	// Cancelling dialCtx must not tear down the established port-forward.
	cancelDial()

	if want := fmt.Sprintf("https://127.0.0.1:%d", srvPort); pfRouter.BaseURL() != want {
		t.Fatalf("port-forward BaseURL() = %q, want %q", pfRouter.BaseURL(), want)
	}
	resp, err := pfRouter.HTTPClient("ns1", "actor1").Get(pfRouter.BaseURL() + "/ping")
	if err != nil {
		t.Fatalf("GET via port-forwarded router: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "ns1/actor1" {
		t.Fatalf("body = %q, want ns1/actor1", body)
	}
}
