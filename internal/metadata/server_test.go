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

package metadata

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gopkg.in/yaml.v3"
)

func TestMetadataServer(t *testing.T) {
	task := &v1alpha1.Task{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindTask,
		Metadata: &v1alpha1.ObjectMeta{
			Name:     "task123",
			Atespace: "default",
			Uid:      "550e8400-e29b-41d4-a716-446655440000",
		},
		Spec: &v1alpha1.TaskSpec{
			Profile: &v1alpha1.Profile{Image: "ghcr.io/test/img"},
			Debug:   true,
		},
		Status: &v1alpha1.TaskStatus{
			State: v1alpha1.TaskState_TASK_STATE_RUNNING,
		},
	}

	ws := &v1alpha1.Workspace{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindWorkspace,
		Metadata: &v1alpha1.ObjectMeta{
			Name:     "ws-default",
			Atespace: "default",
		},
		Spec: &v1alpha1.WorkspaceSpec{},
	}

	srv := NewServer(0, task, ws)
	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start server: %v", err)
	}
	defer srv.Stop(context.Background())

	// Wait briefly for listen
	time.Sleep(50 * time.Millisecond)

	// Test /healthz
	resp, err := http.Get("http://" + srv.probeAddr + "/healthz")
	if err != nil {
		t.Fatalf("healthz request failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}

	// Test /readyz before workspace ready
	resp, err = http.Get("http://" + srv.probeAddr + "/readyz")
	if err != nil {
		t.Fatalf("readyz request failed: %v", err)
	}
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 Service Unavailable before setup, got %d", resp.StatusCode)
	}

	// Mark workspace ready
	srv.SetWorkspaceReady(true)

	// Test /readyz after workspace ready
	resp, err = http.Get("http://" + srv.probeAddr + "/readyz")
	if err != nil {
		t.Fatalf("readyz request failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK after setup, got %d", resp.StatusCode)
	}

	// Test /readyz?check=workspace gated independently from /readyz
	srv.SetWorkspaceCheckReady(false)
	resp, err = http.Get("http://" + srv.probeAddr + "/readyz")
	if err != nil {
		t.Fatalf("readyz request failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK on /readyz when checkReady=false, got %d", resp.StatusCode)
	}
	resp, err = http.Get("http://" + srv.probeAddr + "/readyz?check=workspace")
	if err != nil {
		t.Fatalf("readyz?check=workspace request failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on /readyz?check=workspace when checkReady=false, got %d", resp.StatusCode)
	}
	srv.SetWorkspaceCheckReady(true)
	resp, err = http.Get("http://" + srv.probeAddr + "/readyz?check=workspace")
	if err != nil {
		t.Fatalf("readyz?check=workspace request failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK on /readyz?check=workspace when checkReady=true, got %d", resp.StatusCode)
	}

	// Test /metadata/v1alpha1/ax/task
	resp, err = http.Get(srv.MetadataURL() + "/metadata/v1alpha1/ax/task")
	if err != nil {
		t.Fatalf("get task metadata failed: %v", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	var fetchedTask v1alpha1.Task
	if err := yaml.Unmarshal(body, &fetchedTask); err != nil {
		t.Fatalf("unmarshaling task yaml: %v", err)
	}
	if fetchedTask.Metadata.Name != "task123" {
		t.Errorf("expected task name 'task123', got %s", fetchedTask.Metadata.Name)
	}

	// Test /metadata/v1alpha1/ax/workspace returns the bound workspace
	resp, err = http.Get(srv.MetadataURL() + "/metadata/v1alpha1/ax/workspace")
	if err != nil {
		t.Fatalf("get workspace metadata failed: %v", err)
	}
	defer resp.Body.Close()
	body, _ = io.ReadAll(resp.Body)
	var fetchedWS v1alpha1.Workspace
	if err := yaml.Unmarshal(body, &fetchedWS); err != nil {
		t.Fatalf("unmarshaling workspace yaml: %v", err)
	}
	if fetchedWS.Metadata.Name != "ws-default" {
		t.Errorf("expected workspace 'ws-default', got %s", fetchedWS.Metadata.Name)
	}

	// Test multiplexed gRPC ProcessService on the same port
	grpcConn, err := grpc.NewClient(srv.probeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dialing gRPC: %v", err)
	}
	defer grpcConn.Close()

	procClient := ateenvv1alpha.NewProcessServiceClient(grpcConn)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	startResp, err := procClient.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
		Command: []string{"echo", "hello-from-guest"},
	})
	if err != nil {
		t.Fatalf("StartProcess via multiplexed port failed: %v", err)
	}
	if startResp.GetProcessId() == "" {
		t.Errorf("expected non-empty process ID")
	}
}

func TestMetadataServer_GuestServicesRequireDebug(t *testing.T) {
	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "no-debug", Atespace: "default"},
		Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: "ghcr.io/test/img"}},
	}

	srv := NewServer(0, task, nil)
	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start server: %v", err)
	}
	defer srv.Stop(context.Background())
	time.Sleep(100 * time.Millisecond)

	// HTTP metadata still works.
	resp, err := http.Get(srv.MetadataURL() + "/metadata/v1alpha1/ax/task")
	if err != nil {
		t.Fatalf("task metadata request failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from task metadata, got %d", resp.StatusCode)
	}

	// Guest gRPC is not served.
	grpcConn, err := grpc.NewClient(srv.probeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("failed to create grpc client: %v", err)
	}
	defer grpcConn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = ateenvv1alpha.NewProcessServiceClient(grpcConn).StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
		Command: []string{"echo", "hi"},
	})
	if err == nil {
		t.Fatalf("expected StartProcess to fail when spec.debug is false")
	}
}

func TestMetadataServer_MetadataOnlyOnLoopback(t *testing.T) {
	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "loopback", Atespace: "default"},
		Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: "ghcr.io/test/img"}},
	}

	srv := NewServer(0, task, nil)
	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start server: %v", err)
	}
	defer srv.Stop(context.Background())
	time.Sleep(100 * time.Millisecond)

	metadataHost, metadataPort, err := net.SplitHostPort(strings.TrimPrefix(srv.MetadataURL(), "http://"))
	if err != nil {
		t.Fatalf("parsing MetadataURL %q: %v", srv.MetadataURL(), err)
	}
	if metadataHost != "127.0.0.1" {
		t.Errorf("metadata listener bound to %q, want 127.0.0.1", metadataHost)
	}

	// The metadata endpoints are not served on the probe port.
	for _, path := range []string{"/metadata/v1alpha1/ax/task", "/metadata/v1alpha1/ax/workspace"} {
		resp, err := http.Get("http://" + srv.probeAddr + path)
		if err != nil {
			t.Fatalf("request to probe port failed: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("GET %s on the probe port: expected 404, got %d", path, resp.StatusCode)
		}
	}

	// The metadata port does not accept connections on non-loopback addresses.
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatalf("listing interface addresses: %v", err)
	}
	checked := false
	for _, a := range addrs {
		ipNet, ok := a.(*net.IPNet)
		if !ok || ipNet.IP.IsLoopback() || ipNet.IP.IsLinkLocalUnicast() || ipNet.IP.To4() == nil {
			continue
		}
		checked = true
		conn, err := net.DialTimeout("tcp", net.JoinHostPort(ipNet.IP.String(), metadataPort), time.Second)
		if err == nil {
			conn.Close()
			t.Errorf("metadata port accepted a connection on %s", ipNet.IP)
		}
	}
	if !checked {
		t.Log("no non-loopback IPv4 address found; skipped the external address check")
	}
}

func TestMetadataServer_Pushes(t *testing.T) {
	srv := NewServer(0, nil, nil, ServerOptions{AcceptPushes: true})
	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start server: %v", err)
	}
	defer srv.Stop(context.Background())
	base := "http://" + srv.probeAddr

	post := func(path, body string) int {
		t.Helper()
		resp, err := http.Post(base+path, "application/yaml", strings.NewReader(body))
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	recv := func() Push {
		t.Helper()
		select {
		case p := <-srv.Pushes():
			return p
		case <-time.After(5 * time.Second):
			t.Fatal("no push delivered")
			return Push{}
		}
	}

	wsYAML := "metadata: {atespace: default, name: ws1, uid: w1}\nspec: {}\n"
	if code := post(v1alpha1.RunnerSetupPath, "{not yaml"); code != http.StatusBadRequest {
		t.Fatalf("bad setup body: got %d, want 400", code)
	}
	if code := post(v1alpha1.RunnerSetupPath, wsYAML); code != http.StatusAccepted {
		t.Fatalf("setup push: got %d, want 202", code)
	}
	if p := recv(); p.Task != nil || p.Workspace.GetMetadata().GetName() != "ws1" {
		t.Fatalf("setup push delivered %+v", p)
	}
	if code := post(v1alpha1.RunnerSetupPath, wsYAML); code != http.StatusOK {
		t.Fatalf("repeated setup push: got %d, want 200", code)
	}
	if code := post(v1alpha1.RunnerSetupPath, strings.Replace(wsYAML, "ws1", "ws2", 1)); code != http.StatusConflict {
		t.Fatalf("other setup push: got %d, want 409", code)
	}

	taskYAML := "metadata: {atespace: default, name: t1, uid: u1}\nspec: {futureField: 1}\n---\n" + wsYAML
	if code := post(v1alpha1.RunnerTaskPath, taskYAML); code != http.StatusAccepted {
		t.Fatalf("task push: got %d, want 202", code)
	}
	if p := recv(); p.Task.GetMetadata().GetName() != "t1" || p.Workspace.GetMetadata().GetName() != "ws1" {
		t.Fatalf("task push delivered %+v", p)
	}
	if code := post(v1alpha1.RunnerTaskPath, taskYAML); code != http.StatusOK {
		t.Fatalf("repeated task push: got %d, want 200", code)
	}
	if code := post(v1alpha1.RunnerTaskPath, strings.Replace(taskYAML, "uid: u1", "uid: u2", 1)); code != http.StatusConflict {
		t.Fatalf("task push of another uid: got %d, want 409", code)
	}
	if code := post(v1alpha1.RunnerSetupPath, wsYAML); code != http.StatusConflict {
		t.Fatalf("setup push while running a task: got %d, want 409", code)
	}

	srv.SetWorkspaceReady(true)
	srv.SetSetupFailed(errors.New("git clone failed"))
	resp, err := http.Get(base + "/readyz?check=workspace")
	if err != nil {
		t.Fatalf("readyz: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError || !strings.Contains(string(body), "git clone failed") {
		t.Fatalf("readyz?check=workspace after failure = %d %q, want 500 with the reason", resp.StatusCode, body)
	}
}

func TestMetadataServer_PushesOffByDefault(t *testing.T) {
	srv := NewServer(0, nil, nil)
	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start server: %v", err)
	}
	defer srv.Stop(context.Background())
	resp, err := http.Post("http://"+srv.probeAddr+v1alpha1.RunnerTaskPath, "application/yaml", strings.NewReader("metadata: {name: t1}\n"))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusOK {
		t.Fatalf("task push without AcceptPushes: got %d, want it refused", resp.StatusCode)
	}
}

func TestMetadataServer_FallbackHandler(t *testing.T) {
	var fallbackHits atomic.Int32
	customMux := http.NewServeMux()
	customMux.HandleFunc("/v1/version", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"version":"1.0"}`)
	})
	fallback := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallbackHits.Add(1)
		customMux.ServeHTTP(w, r)
	})

	srv := NewServer(0, nil, nil, ServerOptions{
		AcceptPushes: true,
		Handler:      fallback,
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start server: %v", err)
	}
	defer srv.Stop(context.Background())
	srv.SetWorkspaceReady(true)

	base := "http://" + srv.probeAddr

	// Custom route goes to fallback handler.
	resp, err := http.Get(base + "/v1/version")
	if err != nil {
		t.Fatalf("GET /v1/version: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != `{"version":"1.0"}` {
		t.Fatalf("GET /v1/version = %d %q, want 200 %q", resp.StatusCode, body, `{"version":"1.0"}`)
	}

	// Probe endpoints remain owned by the server.
	for _, path := range []string{"/healthz", "/readyz"} {
		before := fallbackHits.Load()
		resp, err := http.Get(base + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", path, resp.StatusCode)
		}
		if fallbackHits.Load() != before {
			t.Fatalf("GET %s reached fallback handler", path)
		}
	}

	// Non-POST requests to push endpoints return 405 and never reach fallback.
	before := fallbackHits.Load()
	resp, err = http.Get(base + v1alpha1.RunnerTaskPath)
	if err != nil {
		t.Fatalf("GET %s: %v", v1alpha1.RunnerTaskPath, err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET %s = %d, want 405", v1alpha1.RunnerTaskPath, resp.StatusCode)
	}
	if allow := resp.Header.Get("Allow"); allow != http.MethodPost {
		t.Fatalf("GET %s Allow = %q, want POST", v1alpha1.RunnerTaskPath, allow)
	}
	if fallbackHits.Load() != before {
		t.Fatalf("GET %s reached fallback handler", v1alpha1.RunnerTaskPath)
	}

	// Other paths under /runner/v1alpha1/ return 404 and never reach fallback.
	before = fallbackHits.Load()
	resp, err = http.Get(base + "/runner/v1alpha1/unknown")
	if err != nil {
		t.Fatalf("GET /runner/v1alpha1/unknown: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /runner/v1alpha1/unknown = %d, want 404", resp.StatusCode)
	}
	if fallbackHits.Load() != before {
		t.Fatalf("GET /runner/v1alpha1/unknown reached fallback handler")
	}

	// POST /runner/v1alpha1/task still delivers the push and enables gRPC when debug is true.
	before = fallbackHits.Load()
	taskYAML := "metadata: {atespace: default, name: t1, uid: u1}\nspec: {debug: true}\n"
	resp, err = http.Post(base+v1alpha1.RunnerTaskPath, "application/yaml", strings.NewReader(taskYAML))
	if err != nil {
		t.Fatalf("POST %s: %v", v1alpha1.RunnerTaskPath, err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST %s = %d, want 202", v1alpha1.RunnerTaskPath, resp.StatusCode)
	}
	if fallbackHits.Load() != before {
		t.Fatalf("POST %s reached fallback handler", v1alpha1.RunnerTaskPath)
	}

	select {
	case p := <-srv.Pushes():
		srv.UpdateState(p.Task, p.Workspace)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for task push")
	}

	// Guest gRPC still works on the same port alongside the fallback handler.
	before = fallbackHits.Load()
	grpcConn, err := grpc.NewClient(srv.probeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dialing gRPC: %v", err)
	}
	defer grpcConn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	startResp, err := ateenvv1alpha.NewProcessServiceClient(grpcConn).StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
		Command: []string{"echo", "ok"},
	})
	if err != nil {
		t.Fatalf("StartProcess failed: %v", err)
	}
	if startResp.GetProcessId() == "" {
		t.Fatalf("expected non-empty process ID")
	}
	if fallbackHits.Load() != before {
		t.Fatalf("gRPC call reached fallback handler")
	}
}

func TestMetadataServer_FallbackHandlerReservesPushPathsWhenDisabled(t *testing.T) {
	var hit atomic.Bool
	srv := NewServer(0, nil, nil, ServerOptions{
		AcceptPushes: false,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hit.Store(true)
			w.WriteHeader(http.StatusOK)
		}),
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start server: %v", err)
	}
	defer srv.Stop(context.Background())

	resp, err := http.Post("http://"+srv.probeAddr+v1alpha1.RunnerTaskPath, "application/yaml", strings.NewReader("metadata: {name: t1}\n"))
	if err != nil {
		t.Fatalf("POST %s: %v", v1alpha1.RunnerTaskPath, err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("POST %s with AcceptPushes=false = %d, want 404", v1alpha1.RunnerTaskPath, resp.StatusCode)
	}
	if hit.Load() {
		t.Fatalf("POST %s leaked to fallback handler when AcceptPushes=false", v1alpha1.RunnerTaskPath)
	}
}

func TestMetadataServer_FallbackHandlerStreamingAndHijack(t *testing.T) {
	releaseSecondChunk := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/stream", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "flusher unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "chunk-1\n")
		flusher.Flush()
		select {
		case <-releaseSecondChunk:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, "chunk-2\n")
		flusher.Flush()
	})
	mux.HandleFunc("/v1/upgrade", func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "hijacker unsupported", http.StatusInternalServerError)
			return
		}
		conn, rw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
		_ = rw.Flush()
		line, err := rw.ReadString('\n')
		if err != nil {
			return
		}
		_, _ = fmt.Fprintf(rw, "echo:%s", line)
		_ = rw.Flush()
	})

	srv := NewServer(0, nil, nil, ServerOptions{Handler: mux})
	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start server: %v", err)
	}
	defer srv.Stop(context.Background())

	// 1. Streaming via http.Flusher: first chunk arrives before second chunk is released.
	resp, err := http.Get("http://" + srv.probeAddr + "/v1/stream")
	if err != nil {
		t.Fatalf("GET /v1/stream: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/stream = %d, want 200", resp.StatusCode)
	}
	reader := bufio.NewReader(resp.Body)
	first, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("reading first streamed chunk: %v", err)
	}
	if first != "chunk-1\n" {
		t.Fatalf("first chunk = %q, want %q", first, "chunk-1\n")
	}
	close(releaseSecondChunk)
	second, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("reading second streamed chunk: %v", err)
	}
	if second != "chunk-2\n" {
		t.Fatalf("second chunk = %q, want %q", second, "chunk-2\n")
	}

	// 2. HTTP/1.1 connection hijack via http.Hijacker.
	conn, err := net.DialTimeout("tcp", srv.probeAddr, 2*time.Second)
	if err != nil {
		t.Fatalf("dialing probeAddr: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	rawReq := "GET /v1/upgrade HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"
	if _, err := io.WriteString(conn, rawReq); err != nil {
		t.Fatalf("writing upgrade request: %v", err)
	}
	br := bufio.NewReader(conn)
	upgradeResp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("reading upgrade response: %v", err)
	}
	if upgradeResp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade status = %d, want 101", upgradeResp.StatusCode)
	}
	if _, err := io.WriteString(conn, "hello\n"); err != nil {
		t.Fatalf("writing on hijacked conn: %v", err)
	}
	got, err := br.ReadString('\n')
	if err != nil {
		t.Fatalf("reading from hijacked conn: %v", err)
	}
	if got != "echo:hello\n" {
		t.Fatalf("hijacked echo = %q, want %q", got, "echo:hello\n")
	}
}
