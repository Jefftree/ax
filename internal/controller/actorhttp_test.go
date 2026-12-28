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

package controller_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/tunnel"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

// newConnectRouterServer returns an HTTP server that terminates HTTP/1.1
// CONNECT tunnels and relays them to backendAddr, standing in for
// atenet-router's CONNECT listener in unit tests.
func newConnectRouterServer(backendAddr string, onConnect func(host, actor string)) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "CONNECT required", http.StatusMethodNotAllowed)
			return
		}
		if onConnect != nil {
			onConnect(r.Host, r.Header.Get(tunnel.TargetActorHeader))
		}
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
	}))
}

func startConnectRouter(t *testing.T, backendAddr string, onConnect func(host, actor string)) string {
	t.Helper()
	srv := newConnectRouterServer(backendAddr, onConnect)
	t.Cleanup(srv.Close)
	return srv.URL
}

// fakeRunner serves the runner's blocking setup push endpoint behind a fake
// CONNECT router.
type fakeRunner struct {
	transientErrors int32  // how many pushes answer 503 first
	pushCode        int    // reply to the setup push after transientErrors; 0 means 200
	reason          string // body of a failed push
	pushes          atomic.Int32
	body            atomic.Value
	target          atomic.Value // ate-target-actor header on the outer CONNECT
	connectHost     atomic.Value // authority on the outer CONNECT
}

func (f *fakeRunner) start(t *testing.T) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+v1alpha1.RunnerSetupPath, func(w http.ResponseWriter, r *http.Request) {
		attempt := f.pushes.Add(1)
		b, _ := io.ReadAll(r.Body)
		f.body.Store(string(b))
		if attempt <= f.transientErrors {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if f.pushCode != 0 && f.pushCode != http.StatusOK {
			msg := f.reason
			if msg == "" {
				msg = "busy with other work"
			}
			http.Error(w, msg, f.pushCode)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	backend := httptest.NewServer(mux)
	t.Cleanup(backend.Close)
	return startConnectRouter(t, backend.Listener.Addr().String(), func(host, actor string) {
		f.connectHost.Store(host)
		f.target.Store(actor)
	})
}

func newTestSetupRunner(routerURL string) *controller.HTTPSetupRunner {
	r := controller.NewHTTPSetupRunner(routerURL)
	r.PollInterval = 10 * time.Millisecond
	return r
}

func setupWorkspace() *v1alpha1.Workspace {
	return &v1alpha1.Workspace{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "repo", Uid: "ws-uid"},
		Spec:     &v1alpha1.WorkspaceSpec{},
	}
}

func TestHTTPSetupRunner_PushesAndWaits(t *testing.T) {
	f := &fakeRunner{transientErrors: 2}
	runner := newTestSetupRunner(f.start(t))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := runner.RunSetup(ctx, "default", "setup-1", setupWorkspace()); err != nil {
		t.Fatalf("RunSetup: %v", err)
	}
	if got := f.pushes.Load(); got != 3 {
		t.Errorf("pushes = %d, want 3", got)
	}
	if body, _ := f.body.Load().(string); !strings.Contains(body, "name: repo") {
		t.Errorf("pushed body %q does not carry the Workspace", body)
	}
	if got, _ := f.target.Load().(string); got != "default/setup-1" {
		t.Errorf("CONNECT ate-target-actor = %q, want default/setup-1", got)
	}
	wantHost := net.JoinHostPort("setup-1", strconv.Itoa(v1alpha1.DefaultRunnerPort))
	if got, _ := f.connectHost.Load().(string); got != wantHost {
		t.Errorf("CONNECT authority = %q, want %q", got, wantHost)
	}
}

func TestHTTPSetupRunner_SetupFailed(t *testing.T) {
	f := &fakeRunner{pushCode: http.StatusInternalServerError, reason: "git clone failed"}
	runner := newTestSetupRunner(f.start(t))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := runner.RunSetup(ctx, "default", "setup-1", setupWorkspace())
	if err == nil || !strings.Contains(err.Error(), "git clone failed") {
		t.Fatalf("RunSetup error = %v, want the runner's reason", err)
	}
	if got := f.pushes.Load(); got != 1 {
		t.Errorf("pushes = %d, want 1 (a 500 setup failure is not retried)", got)
	}
}

func TestHTTPSetupRunner_RejectedPushIsNotRetried(t *testing.T) {
	f := &fakeRunner{pushCode: http.StatusConflict}
	runner := newTestSetupRunner(f.start(t))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := runner.RunSetup(ctx, "default", "setup-1", setupWorkspace())
	if err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("RunSetup error = %v, want the 409 rejection", err)
	}
	if got := f.pushes.Load(); got != 1 {
		t.Errorf("pushes = %d, want 1 (a 4xx is not retried)", got)
	}
}

func TestHTTPSetupRunner_NoRouter(t *testing.T) {
	start := time.Now()
	err := newTestSetupRunner("").RunSetup(context.Background(), "default", "setup-1", setupWorkspace())
	if err == nil || !strings.Contains(err.Error(), "router URL is not set") {
		t.Fatalf("RunSetup error = %v, want router URL is not set", err)
	}
	if time.Since(start) > time.Second {
		t.Errorf("RunSetup took %v; without a router URL it must fail at once", time.Since(start))
	}
}

func TestHTTPSetupRunner_Connect4xxNotRetried(t *testing.T) {
	for _, code := range []int{http.StatusForbidden, http.StatusNotFound, http.StatusMethodNotAllowed} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			var attempts atomic.Int32
			router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				attempts.Add(1)
				http.Error(w, "connect rejected", code)
			}))
			defer router.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := newTestSetupRunner(router.URL).RunSetup(ctx, "default", "setup-1", setupWorkspace())
			var rejected *tunnel.ConnectRejectedError
			if !errors.As(err, &rejected) || rejected.StatusCode != code {
				t.Fatalf("RunSetup error = %v, want ConnectRejectedError with status %d", err, code)
			}
			if got := attempts.Load(); got != 1 {
				t.Errorf("CONNECT attempts = %d, want 1 (4xx CONNECT rejection must not retry)", got)
			}
		})
	}
}

func TestHTTPSetupRunner_Connect5xxRetried(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	var attempts atomic.Int32
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) <= 2 {
			http.Error(w, "router restarting", http.StatusServiceUnavailable)
			return
		}
		upstream, err := net.Dial("tcp", backend.Listener.Addr().String())
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		clientConn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			_ = upstream.Close()
			return
		}
		_, _ = rw.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n")
		_ = rw.Flush()
		go func() {
			defer clientConn.Close()
			defer upstream.Close()
			var wg sync.WaitGroup
			wg.Add(2)
			go func() { defer wg.Done(); _, _ = io.Copy(upstream, rw) }()
			go func() { defer wg.Done(); _, _ = io.Copy(clientConn, upstream) }()
			wg.Wait()
		}()
	}))
	defer router.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := newTestSetupRunner(router.URL).RunSetup(ctx, "default", "setup-1", setupWorkspace()); err != nil {
		t.Fatalf("RunSetup after transient 503 CONNECT: %v", err)
	}
	if got := attempts.Load(); got != 3 {
		t.Errorf("CONNECT attempts = %d, want 3", got)
	}
}
