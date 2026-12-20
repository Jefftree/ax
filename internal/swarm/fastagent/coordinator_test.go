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

package fastagent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestCoordinatorToolsRegisteredOnlyWhenConfigured(t *testing.T) {
	coordTools := []string{
		"ax_spawn_worker",
		"ax_wait_workers",
		"ax_get_diff",
		"ax_verify_patch",
		"ax_publish_readonly",
		"ax_cancel_worker",
		"ax_finish_swarm",
	}

	t.Run("disabled without CoordURL", func(t *testing.T) {
		var seenTools map[string]bool
		geminiSrv := newScriptedServer(t, func(_ int, _ *http.Request, body GenerateRequest) (int, any) {
			seenTools = make(map[string]bool)
			for _, tool := range body.Tools {
				for _, fd := range tool.FunctionDeclarations {
					seenTools[fd.Name] = true
				}
			}
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{Name: "done", Args: mustRaw(t, map[string]string{"summary": "ok"})},
				}}}}},
			}
		})
		cl, err := NewClient(ClientConfig{BaseURL: geminiSrv.URL, APIKey: "k"})
		if err != nil {
			t.Fatal(err)
		}
		ag, err := New(Config{Client: cl, WorkDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ag.Run(context.Background(), "hello"); err != nil {
			t.Fatalf("Run: %v", err)
		}
		for _, name := range coordTools {
			if seenTools[name] {
				t.Fatalf("tool %q must NOT be registered when CoordURL is unset", name)
			}
		}
	})

	t.Run("enabled and dispatches all 7 primitives", func(t *testing.T) {
		const coordTok = "fastagent-coord-secret"
		var (
			mu      sync.Mutex
			actions []string
		)
		coordSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+coordTok {
				http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
				return
			}
			action := strings.TrimPrefix(r.URL.Path, "/v1/swarms/s1/coord/")
			mu.Lock()
			actions = append(actions, action)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			switch action {
			case "spawn_worker":
				_ = json.NewEncoder(w).Encode(map[string]any{"worker_id": "w-1", "status": "running"})
			case "publish_readonly":
				_ = json.NewEncoder(w).Encode(map[string]any{"published": true, "filename": "swarm_contract_spec_test.go", "seq": 1})
			case "wait_workers":
				_ = json.NewEncoder(w).Encode(map[string]any{"workers": []map[string]any{{"worker_id": "w-1", "state": "completed"}}, "completed_count": 1})
			case "get_diff":
				_ = json.NewEncoder(w).Encode(map[string]any{"worker_id": "w-1", "diff": "diff --git a/a.go b/a.go\n"})
			case "verify_patch":
				_ = json.NewEncoder(w).Encode(map[string]any{"passed": true, "compiles": true, "pass_count": 2})
			case "cancel_worker":
				_ = json.NewEncoder(w).Encode(map[string]any{"worker_id": "w-2", "cancelled": true})
			case "finish_swarm":
				_ = json.NewEncoder(w).Encode(map[string]any{"finished": true, "worker_id": "w-1", "diff_bytes": 25})
			default:
				http.Error(w, `{"error":"unknown action"}`, http.StatusNotFound)
			}
		}))
		t.Cleanup(coordSrv.Close)

		var seenTools map[string]bool
		geminiSrv := newScriptedServer(t, func(reqNum int, _ *http.Request, body GenerateRequest) (int, any) {
			if reqNum == 1 {
				seenTools = make(map[string]bool)
				for _, tool := range body.Tools {
					for _, fd := range tool.FunctionDeclarations {
						seenTools[fd.Name] = true
					}
				}
				return http.StatusOK, GenerateResponse{
					Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{
						{FunctionCall: &FunctionCall{Name: "ax_spawn_worker", Args: mustRaw(t, map[string]any{"prompt": "fix bug"})}},
						{FunctionCall: &FunctionCall{Name: "ax_publish_readonly", Args: mustRaw(t, map[string]any{"filename": "swarm_contract_spec_test.go", "content": "package p"})}},
					}}}},
				}
			}
			if reqNum == 2 {
				return http.StatusOK, GenerateResponse{
					Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{
						{FunctionCall: &FunctionCall{Name: "ax_wait_workers", Args: mustRaw(t, map[string]any{"wait_all": true, "timeout_s": 10})}},
						{FunctionCall: &FunctionCall{Name: "ax_get_diff", Args: mustRaw(t, map[string]any{"worker_id": "w-1"})}},
						{FunctionCall: &FunctionCall{Name: "ax_verify_patch", Args: mustRaw(t, map[string]any{"worker_id": "w-1"})}},
						{FunctionCall: &FunctionCall{Name: "ax_cancel_worker", Args: mustRaw(t, map[string]any{"worker_id": "w-2"})}},
					}}}},
				}
			}
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{
					{FunctionCall: &FunctionCall{Name: "ax_finish_swarm", Args: mustRaw(t, map[string]any{"worker_id": "w-1", "summary": "verified"})}},
					{FunctionCall: &FunctionCall{Name: "done", Args: mustRaw(t, map[string]any{"summary": "all done"})}},
				}}}},
			}
		})

		cl, err := NewClient(ClientConfig{BaseURL: geminiSrv.URL, APIKey: "k"})
		if err != nil {
			t.Fatal(err)
		}
		ag, err := New(Config{
			Client:     cl,
			WorkDir:    t.TempDir(),
			CoordURL:   coordSrv.URL + "/v1/swarms/s1/coord",
			CoordToken: coordTok,
			MaxTurns:   5,
		})
		if err != nil {
			t.Fatal(err)
		}
		res, err := ag.Run(context.Background(), "orchestrate fix")
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if res.Summary != "all done" {
			t.Fatalf("summary = %q, want all done", res.Summary)
		}
		for _, name := range coordTools {
			if !seenTools[name] {
				t.Fatalf("expected coordinator tool %q to be registered", name)
			}
		}

		mu.Lock()
		gotSet := make(map[string]bool, len(actions))
		for _, a := range actions {
			gotSet[a] = true
		}
		mu.Unlock()
		for _, want := range []string{"spawn_worker", "publish_readonly", "wait_workers", "get_diff", "verify_patch", "cancel_worker", "finish_swarm"} {
			if !gotSet[want] {
				t.Fatalf("expected coordinator REST action %q to be dispatched, got %v", want, actions)
			}
		}
	})
}
