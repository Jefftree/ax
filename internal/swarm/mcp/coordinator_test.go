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

package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/ax/internal/swarm/board"
)

type stubCoordinatorController struct {
	mu           sync.Mutex
	spawnCalls   []SpawnWorkerRequest
	waitCalls    []WaitWorkersRequest
	diffCalls    []GetDiffRequest
	verifyCalls  []VerifyPatchRequest
	publishCalls []PublishReadonlyRequest
	cancelCalls  []CancelWorkerRequest
	finishCalls  []FinishSwarmRequest

	spawnErr error
}

func (s *stubCoordinatorController) SpawnWorker(_ context.Context, req SpawnWorkerRequest) (SpawnWorkerResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.spawnCalls = append(s.spawnCalls, req)
	if s.spawnErr != nil {
		return SpawnWorkerResponse{}, s.spawnErr
	}
	id := req.WorkerID
	if id == "" {
		id = fmt.Sprintf("w-%d", len(s.spawnCalls))
	}
	return SpawnWorkerResponse{WorkerID: id, Status: "running"}, nil
}

func (s *stubCoordinatorController) WaitWorkers(_ context.Context, req WaitWorkersRequest) (WaitWorkersResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.waitCalls = append(s.waitCalls, req)
	return WaitWorkersResponse{
		Workers:        []WorkerStatus{{WorkerID: "w-1", State: "completed", Tokens: 123, DiffBytes: 42}},
		CompletedCount: 1,
	}, nil
}

func (s *stubCoordinatorController) GetDiff(_ context.Context, req GetDiffRequest) (GetDiffResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.diffCalls = append(s.diffCalls, req)
	return GetDiffResponse{WorkerID: req.WorkerID, Diff: "diff --git a/x.go b/x.go\n", Bytes: 25, TotalBytes: 25}, nil
}

func (s *stubCoordinatorController) VerifyPatch(_ context.Context, req VerifyPatchRequest) (VerifyPatchResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.verifyCalls = append(s.verifyCalls, req)
	return VerifyPatchResponse{Passed: true, Compiles: true, PassCount: 3, Output: "PASS\n"}, nil
}

func (s *stubCoordinatorController) PublishReadonly(_ context.Context, req PublishReadonlyRequest) (PublishReadonlyResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.publishCalls = append(s.publishCalls, req)
	return PublishReadonlyResponse{Published: true, Filename: req.Filename, Seq: 7, SHA256: "abc"}, nil
}

func (s *stubCoordinatorController) CancelWorker(_ context.Context, req CancelWorkerRequest) (CancelWorkerResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cancelCalls = append(s.cancelCalls, req)
	return CancelWorkerResponse{WorkerID: req.WorkerID, Cancelled: true, State: "cancelled"}, nil
}

func (s *stubCoordinatorController) FinishSwarm(_ context.Context, req FinishSwarmRequest) (FinishSwarmResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.finishCalls = append(s.finishCalls, req)
	return FinishSwarmResponse{Finished: true, WorkerID: req.WorkerID, DiffBytes: 25}, nil
}

func doTestJSON(t *testing.T, method, endpoint, token string, body any) (int, []byte) {
	t.Helper()
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, endpoint, r)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do %s %s: %v", method, endpoint, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp.StatusCode, raw
}

func TestTwoTierAuthSecurityAndNoDashboardLeak(t *testing.T) {
	ctx := context.Background()
	router := NewSwarmBoardRouter(SwarmBoardRouterOptions{})
	t.Cleanup(func() { _ = router.Close() })

	ctrlA := &stubCoordinatorController{}
	ctrlB := &stubCoordinatorController{}

	const (
		swarmA     = "swarm-sec-a"
		workerTokA = "worker-secret-a-0001"
		coordTokA  = "coord-secret-a-9999"
		swarmB     = "swarm-sec-b"
		workerTokB = "worker-secret-b-0002"
		coordTokB  = "coord-secret-b-8888"
	)

	// Identical worker and coordinator tokens must be rejected.
	if err := router.RegisterSwarmWithCoordinator(ctx, "swarm-dup-tok", workerTokA, workerTokA, ctrlA); err == nil {
		t.Fatal("expected error when worker and coordinator tokens match")
	}

	if err := router.RegisterSwarmWithCoordinator(ctx, swarmA, workerTokA, coordTokA, ctrlA); err != nil {
		t.Fatalf("RegisterSwarmWithCoordinator A: %v", err)
	}
	if err := router.RegisterSwarmWithCoordinator(ctx, swarmB, workerTokB, coordTokB, ctrlB); err != nil {
		t.Fatalf("RegisterSwarmWithCoordinator B: %v", err)
	}

	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)

	// 1. Worker token calling coordinator REST endpoints -> 403 Forbidden.
	for _, action := range []string{
		"spawn_worker", "wait_workers", "get_diff", "verify_patch",
		"publish_readonly", "cancel_worker", "finish_swarm",
	} {
		code, raw := doTestJSON(t, http.MethodPost, srv.URL+"/v1/swarms/"+swarmA+"/coord/"+action, workerTokA, map[string]any{"prompt": "hi"})
		if code != http.StatusForbidden {
			t.Fatalf("worker token on /coord/%s = HTTP %d (%s), want 403", action, code, string(raw))
		}
	}

	// 2. Cross-swarm coordinator token -> 401 Unauthorized.
	for _, endpoint := range []string{
		srv.URL + "/v1/swarms/" + swarmB + "/coord/spawn_worker",
		srv.URL + "/swarms/" + swarmB + "/mcp",
		srv.URL + "/swarms/" + swarmB + "/v1/board/entries",
	} {
		code, raw := doTestJSON(t, http.MethodPost, endpoint, coordTokA, map[string]any{"prompt": "cross"})
		if code != http.StatusUnauthorized {
			t.Fatalf("cross-swarm coord token on %s = HTTP %d (%s), want 401", endpoint, code, string(raw))
		}
	}

	// 3. Unauthenticated request -> 401 Unauthorized.
	if code, _ := doTestJSON(t, http.MethodPost, srv.URL+"/v1/swarms/"+swarmA+"/coord/spawn_worker", "", map[string]any{}); code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /coord/spawn_worker = %d, want 401", code)
	}
	if code, _ := doTestJSON(t, http.MethodPost, srv.URL+"/swarms/"+swarmA+"/mcp", "", RPCRequest{JSONRPC: "2.0", ID: json.RawMessage("1"), Method: "tools/list"}); code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /mcp = %d, want 401", code)
	}

	// 4. Worker token CAN still read/post/claim/release on the board.
	clientA := NewClient(srv.URL+"/swarms/"+swarmA, workerTokA, "w-1")
	if _, err := clientA.Post(ctx, board.KindFinding, "@all", "worker finding ok"); err != nil {
		t.Fatalf("worker board post failed: %v", err)
	}
	if entries, err := clientA.ReadEntries(ctx, 0, board.Filter{}); err != nil || len(entries) != 1 {
		t.Fatalf("worker board read: len=%d err=%v", len(entries), err)
	}

	// 5. Dashboard UI JSON must NEVER leak CoordinatorToken or WorkerToken.
	for _, uiPath := range []string{"/v1/ui/swarms", "/v1/ui/summary", "/v1/ui/swarms/" + swarmA + "/board"} {
		code, raw := doTestJSON(t, http.MethodGet, srv.URL+uiPath, "", nil)
		if code != http.StatusOK {
			t.Fatalf("GET %s = %d (%s)", uiPath, code, string(raw))
		}
		body := string(raw)
		for _, secret := range []string{coordTokA, coordTokB, workerTokA, workerTokB} {
			if strings.Contains(body, secret) {
				t.Fatalf("dashboard %s leaked secret %q!", uiPath, secret)
			}
		}
	}

	// 6. Archiving the swarm immediately revokes coordinator access.
	if err := router.ArchiveSwarm(ctx, swarmA); err != nil {
		t.Fatalf("ArchiveSwarm: %v", err)
	}
	code, _ := doTestJSON(t, http.MethodPost, srv.URL+"/v1/swarms/"+swarmA+"/coord/spawn_worker", coordTokA, map[string]any{"prompt": "late"})
	if code != http.StatusNotFound {
		t.Fatalf("expected 404 after ArchiveSwarm, got %d", code)
	}
}

func TestMCPToolDiscoveryAndInvocationRoleGating(t *testing.T) {
	ctx := context.Background()
	router := NewSwarmBoardRouter(SwarmBoardRouterOptions{})
	t.Cleanup(func() { _ = router.Close() })

	ctrl := &stubCoordinatorController{}
	const (
		swarmID   = "swarm-mcp-1"
		workerTok = "worker-mcp-secret"
		coordTok  = "coord-mcp-secret"
	)
	if err := router.RegisterSwarmWithCoordinator(ctx, swarmID, workerTok, coordTok, ctrl); err != nil {
		t.Fatalf("RegisterSwarmWithCoordinator: %v", err)
	}
	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)

	mcpURL := srv.URL + "/swarms/" + swarmID + "/mcp"

	// 1. Worker token tools/list exposes ONLY the 4 board tools, ZERO ax_* tools.
	code, raw := doTestJSON(t, http.MethodPost, mcpURL, workerTok, RPCRequest{
		JSONRPC: "2.0",
		ID:      json.RawMessage("1"),
		Method:  "tools/list",
	})
	if code != http.StatusOK {
		t.Fatalf("worker tools/list HTTP %d: %s", code, string(raw))
	}
	var workerList struct {
		Result struct {
			Tools []Tool `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(raw, &workerList); err != nil {
		t.Fatalf("decode worker tools/list: %v", err)
	}
	workerToolNames := make(map[string]bool)
	for _, tool := range workerList.Result.Tools {
		workerToolNames[tool.Name] = true
		if strings.HasPrefix(tool.Name, "ax_") {
			t.Fatalf("worker tools/list exposed coordinator tool %q", tool.Name)
		}
	}
	for _, want := range []string{"board_read", "board_post", "board_claim", "board_release"} {
		if !workerToolNames[want] {
			t.Fatalf("worker tools/list missing %q: %+v", want, workerToolNames)
		}
	}

	// 2. Worker token calling ANY ax_* tool via MCP -> HTTP 403 + JSON-RPC permission denied.
	for _, toolName := range []string{
		"ax_spawn_worker", "ax_wait_workers", "ax_get_diff",
		"ax_verify_patch", "ax_publish_readonly", "ax_cancel_worker", "ax_finish_swarm",
	} {
		params, _ := json.Marshal(ToolCallParams{Name: toolName, Arguments: json.RawMessage(`{"prompt":"boom"}`)})
		code, raw := doTestJSON(t, http.MethodPost, mcpURL, workerTok, RPCRequest{
			JSONRPC: "2.0",
			ID:      json.RawMessage("2"),
			Method:  "tools/call",
			Params:  params,
		})
		if code != http.StatusForbidden {
			t.Fatalf("worker MCP call %s = HTTP %d (%s), want 403", toolName, code, string(raw))
		}
		var rpcResp RPCResponse
		if err := json.Unmarshal(raw, &rpcResp); err != nil || rpcResp.Error == nil || rpcResp.Error.Code != rpcErrPermissionDenied {
			t.Fatalf("worker MCP call %s unexpected error payload: %s", toolName, string(raw))
		}
	}

	// 3. Coordinator token tools/list exposes the 4 board tools + all 7 ax_* coordinator tools.
	code, raw = doTestJSON(t, http.MethodPost, mcpURL, coordTok, RPCRequest{
		JSONRPC: "2.0",
		ID:      json.RawMessage("3"),
		Method:  "tools/list",
	})
	if code != http.StatusOK {
		t.Fatalf("coord tools/list HTTP %d: %s", code, string(raw))
	}
	var coordList struct {
		Result struct {
			Tools []Tool `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(raw, &coordList); err != nil {
		t.Fatalf("decode coord tools/list: %v", err)
	}
	coordToolNames := make(map[string]bool)
	for _, tool := range coordList.Result.Tools {
		coordToolNames[tool.Name] = true
	}
	wantAll := []string{
		"board_read", "board_post", "board_claim", "board_release",
		"ax_spawn_worker", "ax_wait_workers", "ax_get_diff",
		"ax_verify_patch", "ax_publish_readonly", "ax_cancel_worker", "ax_finish_swarm",
	}
	for _, want := range wantAll {
		if !coordToolNames[want] {
			t.Fatalf("coord tools/list missing %q: %+v", want, coordToolNames)
		}
	}

	// 4. Coordinator invokes all 7 ax_* tools + board tools over MCP cleanly.
	callMCP := func(name string, args any) ToolCallResult {
		t.Helper()
		rawArgs, _ := json.Marshal(args)
		params, _ := json.Marshal(ToolCallParams{Name: name, Arguments: rawArgs})
		code, raw := doTestJSON(t, http.MethodPost, mcpURL, coordTok, RPCRequest{
			JSONRPC: "2.0",
			ID:      json.RawMessage("10"),
			Method:  "tools/call",
			Params:  params,
		})
		if code != http.StatusOK {
			t.Fatalf("MCP %s HTTP %d: %s", name, code, string(raw))
		}
		var resp struct {
			Result ToolCallResult `json:"result"`
			Error  *RPCError      `json:"error"`
		}
		if err := json.Unmarshal(raw, &resp); err != nil || resp.Error != nil {
			t.Fatalf("MCP %s decode/error: err=%v rpc=%+v raw=%s", name, err, resp.Error, string(raw))
		}
		if resp.Result.IsError {
			t.Fatalf("MCP %s returned tool error: %+v", name, resp.Result)
		}
		return resp.Result
	}

	res := callMCP("ax_spawn_worker", map[string]any{"worker_id": "w-a", "prompt": "implement feature"})
	if !strings.Contains(res.Content[0].Text, `"worker_id":"w-a"`) {
		t.Fatalf("unexpected spawn result: %s", res.Content[0].Text)
	}
	res = callMCP("ax_publish_readonly", map[string]any{"filename": "swarm_contract_spec_test.go", "content": "package p"})
	if !strings.Contains(res.Content[0].Text, `"published":true`) {
		t.Fatalf("unexpected publish result: %s", res.Content[0].Text)
	}
	res = callMCP("ax_wait_workers", map[string]any{"wait_all": false, "timeout_s": 5})
	if !strings.Contains(res.Content[0].Text, `"completed_count":1`) {
		t.Fatalf("unexpected wait result: %s", res.Content[0].Text)
	}
	res = callMCP("ax_get_diff", map[string]any{"worker_id": "w-a"})
	if !strings.Contains(res.Content[0].Text, `"diff --git`) {
		t.Fatalf("unexpected diff result: %s", res.Content[0].Text)
	}
	res = callMCP("ax_verify_patch", map[string]any{"worker_id": "w-a", "extra_files": map[string]string{"hidden_test.go": "package p"}})
	if !strings.Contains(res.Content[0].Text, `"passed":true`) {
		t.Fatalf("unexpected verify result: %s", res.Content[0].Text)
	}
	res = callMCP("ax_cancel_worker", map[string]any{"worker_id": "w-a"})
	if !strings.Contains(res.Content[0].Text, `"cancelled":true`) {
		t.Fatalf("unexpected cancel result: %s", res.Content[0].Text)
	}
	res = callMCP("ax_finish_swarm", map[string]any{"worker_id": "w-a", "summary": "all green"})
	if !strings.Contains(res.Content[0].Text, `"finished":true`) {
		t.Fatalf("unexpected finish result: %s", res.Content[0].Text)
	}

	// Board tools over MCP also work and reject worker oracle_file spoofing.
	callMCP("board_post", map[string]any{"kind": "finding", "body": "coord note"})
	res = callMCP("board_read", map[string]any{"since_seq": 0})
	if !strings.Contains(res.Content[0].Text, "coord note") {
		t.Fatalf("board_read missing coord note: %s", res.Content[0].Text)
	}
	callMCP("board_claim", map[string]any{"paths": []string{"a.go"}})
	callMCP("board_release", map[string]any{"paths": []string{"a.go"}})

	// Verify REST error status mapping (429 Too Many Requests for ErrCoordResourceExhausted).
	ctrl.mu.Lock()
	ctrl.spawnErr = fmt.Errorf("%w: max workers reached", ErrCoordResourceExhausted)
	ctrl.mu.Unlock()
	code, raw = doTestJSON(t, http.MethodPost, srv.URL+"/v1/swarms/"+swarmID+"/coord/spawn_worker", coordTok, map[string]any{"prompt": "overflow"})
	if code != http.StatusTooManyRequests {
		t.Fatalf("resource exhausted HTTP %d (%s), want 429", code, string(raw))
	}
}

func TestMCPStreamableHTTPProtocolCompatibility(t *testing.T) {
	ctx := context.Background()
	router := NewSwarmBoardRouter(SwarmBoardRouterOptions{})
	t.Cleanup(func() { _ = router.Close() })

	ctrl := &stubCoordinatorController{}
	const (
		swarmID   = "swarm-mcp-proto"
		workerTok = "worker-proto-secret"
		coordTok  = "coord-proto-secret"
	)
	if err := router.RegisterSwarmWithCoordinator(ctx, swarmID, workerTok, coordTok, ctrl); err != nil {
		t.Fatalf("RegisterSwarmWithCoordinator: %v", err)
	}
	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)

	mcpURL := srv.URL + "/swarms/" + swarmID + "/mcp"

	// 1. agy 1.5.32 probes server/discover before initialize; returning JSON-RPC -32601
	// triggers its clean fallback to standard initialize.
	code, raw := doTestJSON(t, http.MethodPost, mcpURL, coordTok, RPCRequest{
		JSONRPC: "2.0",
		ID:      json.RawMessage("0"),
		Method:  "server/discover",
		Params:  json.RawMessage(`{}`),
	})
	if code != http.StatusOK {
		t.Fatalf("server/discover HTTP %d: %s", code, string(raw))
	}
	var discoverResp RPCResponse
	if err := json.Unmarshal(raw, &discoverResp); err != nil || discoverResp.Error == nil || discoverResp.Error.Code != -32601 {
		t.Fatalf("server/discover unexpected response: %s", string(raw))
	}

	// 2. initialize negotiates supported Streamable HTTP protocol versions (including 2025-11-25 used by agy 1.5.32).
	for _, tc := range []struct {
		reqVersion  string
		wantVersion string
	}{
		{"2025-11-25", "2025-11-25"},
		{"2025-03-26", "2025-03-26"},
		{"2024-11-05", "2024-11-05"},
		{"2099-01-01", "2024-11-05"},
		{"", "2024-11-05"},
	} {
		params, _ := json.Marshal(map[string]any{"protocolVersion": tc.reqVersion})
		code, raw = doTestJSON(t, http.MethodPost, mcpURL, coordTok, RPCRequest{
			JSONRPC: "2.0",
			ID:      json.RawMessage("1"),
			Method:  "initialize",
			Params:  params,
		})
		if code != http.StatusOK {
			t.Fatalf("initialize(%q) HTTP %d: %s", tc.reqVersion, code, string(raw))
		}
		var initResp struct {
			Result struct {
				ProtocolVersion string `json:"protocolVersion"`
			} `json:"result"`
		}
		if err := json.Unmarshal(raw, &initResp); err != nil {
			t.Fatalf("decode initialize(%q): %v", tc.reqVersion, err)
		}
		if initResp.Result.ProtocolVersion != tc.wantVersion {
			t.Fatalf("initialize(%q) protocolVersion = %q, want %q", tc.reqVersion, initResp.Result.ProtocolVersion, tc.wantVersion)
		}
	}

	// 3. Notifications (omitted id, null id, or notifications/* method) return 202 Accepted with empty body.
	for _, body := range []map[string]any{
		{"jsonrpc": "2.0", "method": "notifications/initialized"},
		{"jsonrpc": "2.0", "id": nil, "method": "notifications/initialized"},
		{"jsonrpc": "2.0", "method": "notifications/roots/list_changed"},
	} {
		code, raw = doTestJSON(t, http.MethodPost, mcpURL, coordTok, body)
		if code != http.StatusAccepted || len(raw) != 0 {
			t.Fatalf("notification %v = HTTP %d body=%q, want 202 empty", body, code, string(raw))
		}
	}

	// 4. ping returns HTTP 200 JSON-RPC empty result.
	code, raw = doTestJSON(t, http.MethodPost, mcpURL, coordTok, RPCRequest{
		JSONRPC: "2.0",
		ID:      json.RawMessage("2"),
		Method:  "ping",
	})
	if code != http.StatusOK || !strings.Contains(string(raw), `"result":{}`) {
		t.Fatalf("ping HTTP %d: %s", code, string(raw))
	}

	// 5. tools/call with null arguments works cleanly for optional-arg tools like ax_wait_workers.
	code, raw = doTestJSON(t, http.MethodPost, mcpURL, coordTok, RPCRequest{
		JSONRPC: "2.0",
		ID:      json.RawMessage("3"),
		Method:  "tools/call",
		Params:  json.RawMessage(`{"name":"ax_wait_workers","arguments":null}`),
	})
	var nullArgResp struct {
		Result ToolCallResult `json:"result"`
		Error  *RPCError      `json:"error"`
	}
	if code != http.StatusOK || json.Unmarshal(raw, &nullArgResp) != nil || nullArgResp.Error != nil ||
		nullArgResp.Result.IsError || len(nullArgResp.Result.Content) == 0 ||
		!strings.Contains(nullArgResp.Result.Content[0].Text, `"completed_count":1`) {
		t.Fatalf("tools/call null args HTTP %d: %s", code, string(raw))
	}

	// 6. GET returns 405 with Allow header; DELETE returns 204 No Content.
	req, err := http.NewRequest(http.MethodGet, mcpURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+coordTok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed || resp.Header.Get("Allow") != "POST, DELETE" {
		t.Fatalf("GET /mcp = HTTP %d Allow=%q, want 405 Allow=POST, DELETE", resp.StatusCode, resp.Header.Get("Allow"))
	}

	code, _ = doTestJSON(t, http.MethodDelete, mcpURL, coordTok, nil)
	if code != http.StatusNoContent {
		t.Fatalf("DELETE /mcp = HTTP %d, want 204", code)
	}
}
