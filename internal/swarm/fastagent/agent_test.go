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
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func mustRaw(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal args: %v", err)
	}
	return b
}

func newScriptedServer(t *testing.T, handler func(reqNum int, r *http.Request, body GenerateRequest) (int, any)) *httptest.Server {
	t.Helper()
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body GenerateRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		code, resp := handler(int(n.Add(1)), r, body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		switch v := resp.(type) {
		case string:
			_, _ = w.Write([]byte(v))
		default:
			_ = json.NewEncoder(w).Encode(v)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestAgentParallelWriteRunAndDone(t *testing.T) {
	dir := t.TempDir()
	var gotKey, gotPath string
	var gotReq GenerateRequest

	srv := newScriptedServer(t, func(reqNum int, r *http.Request, body GenerateRequest) (int, any) {
		switch reqNum {
		case 1:
			gotKey = r.Header.Get("x-goog-api-key")
			gotPath = r.URL.Path
			gotReq = body
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{
					Content: Content{
						Role: "model",
						Parts: []Part{
							{FunctionCall: &FunctionCall{
								Name: "write_files",
								Args: mustRaw(t, map[string]any{
									"files": []map[string]string{
										{"path": "sub/a.txt", "content": "alpha\n"},
										{"path": "b.txt", "content": "beta\n"},
									},
								}),
							}},
							{FunctionCall: &FunctionCall{
								Name: "run_cmd",
								Args: mustRaw(t, map[string]string{"cmd": "echo hello"}),
							}},
						},
					},
				}},
				UsageMetadata: &UsageMetadata{
					PromptTokenCount:     100,
					CandidatesTokenCount: 25,
					TotalTokenCount:      125,
				},
			}
		case 2:
			// Verify both tool responses were returned in order.
			last := body.Contents[len(body.Contents)-1]
			if len(last.Parts) != 2 || last.Parts[0].FunctionResponse.Name != "write_files" || last.Parts[1].FunctionResponse.Name != "run_cmd" {
				t.Errorf("unexpected function responses: %+v", last.Parts)
			}
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{
					Content: Content{
						Role: "model",
						Parts: []Part{
							{FunctionCall: &FunctionCall{
								Name: "done",
								Args: mustRaw(t, map[string]string{"summary": "wrote files"}),
							}},
						},
					},
				}},
				UsageMetadata: &UsageMetadata{
					PromptTokenCount:        150,
					CandidatesTokenCount:    10,
					CachedContentTokenCount: 80,
					ThoughtsTokenCount:      5,
					TotalTokenCount:         165,
				},
			}
		default:
			t.Fatalf("unexpected request %d", reqNum)
			return http.StatusInternalServerError, "unexpected"
		}
	})

	budget := 1024
	temp := 0.25
	client, err := NewClient(ClientConfig{
		BaseURL:        srv.URL,
		APIKey:         "test-key",
		Model:          "gemini-2.5-pro",
		ThinkingBudget: &budget,
		Temperature:    &temp,
		RetryBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := New(Config{
		Client:  client,
		WorkDir: dir,
	})
	if err != nil {
		t.Fatal(err)
	}

	res, err := agent.Run(context.Background(), "create two files")
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if gotKey != "test-key" {
		t.Errorf("x-goog-api-key = %q, want test-key", gotKey)
	}
	if gotPath != "/v1beta/models/gemini-2.5-pro:generateContent" {
		t.Errorf("path = %q", gotPath)
	}
	if gotReq.GenerationConfig == nil || gotReq.GenerationConfig.Temperature == nil || *gotReq.GenerationConfig.Temperature != 0.25 {
		t.Errorf("unexpected temperature: %+v", gotReq.GenerationConfig)
	}
	if gotReq.GenerationConfig.ThinkingConfig == nil || *gotReq.GenerationConfig.ThinkingConfig.ThinkingBudget != 1024 {
		t.Errorf("unexpected thinking config: %+v", gotReq.GenerationConfig.ThinkingConfig)
	}
	if res.Summary != "wrote files" || res.Turns != 2 {
		t.Errorf("unexpected result: %+v", res)
	}
	if res.Tokens != 290 || res.PromptTokens != 250 || res.OutputTokens != 35 || res.CachedTokens != 80 || res.ThoughtTokens != 5 {
		t.Errorf("unexpected token totals: %+v", res)
	}

	data, err := os.ReadFile(filepath.Join(dir, "sub/a.txt"))
	if err != nil || string(data) != "alpha\n" {
		t.Errorf("sub/a.txt = %q, err=%v", string(data), err)
	}
}

func TestAgentPreflightRejectionAndDirtyTracking(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "flag.txt"), []byte("bad"), 0o644); err != nil {
		t.Fatal(err)
	}
	counterFile := filepath.Join(dir, "preflight.count")
	preflightCmd := `echo x >> preflight.count && grep -qx good flag.txt`

	var sawPreflightFail bool
	srv := newScriptedServer(t, func(reqNum int, _ *http.Request, body GenerateRequest) (int, any) {
		switch reqNum {
		case 1:
			// Prematurely call done while flag.txt is "bad".
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{
					Content: Content{Parts: []Part{{
						FunctionCall: &FunctionCall{
							Name: "done",
							Args: mustRaw(t, map[string]string{"summary": "premature"}),
						},
					}}},
				}},
			}
		case 2:
			last := body.Contents[len(body.Contents)-1]
			raw, _ := json.Marshal(last.Parts[0].FunctionResponse.Response)
			if strings.Contains(string(raw), "preflight_failed") {
				sawPreflightFail = true
			}
			// Fix flag.txt via patch_file.
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{
					Content: Content{Parts: []Part{{
						FunctionCall: &FunctionCall{
							Name: "patch_file",
							Args: mustRaw(t, map[string]string{
								"path":    "flag.txt",
								"old_str": "bad",
								"new_str": "good",
							}),
						},
					}}},
				}},
			}
		case 3:
			// Run preflight explicitly via run_cmd; this clears dirty so done won't re-run it.
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{
					Content: Content{Parts: []Part{{
						FunctionCall: &FunctionCall{
							Name: "run_cmd",
							Args: mustRaw(t, map[string]string{"cmd": preflightCmd}),
						},
					}}},
				}},
			}
		case 4:
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{
					Content: Content{Parts: []Part{{
						FunctionCall: &FunctionCall{
							Name: "done",
							Args: mustRaw(t, map[string]string{"summary": "fixed"}),
						},
					}}},
				}},
			}
		default:
			t.Fatalf("unexpected request %d", reqNum)
			return http.StatusInternalServerError, "unexpected"
		}
	})

	client, err := NewClient(ClientConfig{BaseURL: srv.URL, RetryBaseDelay: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := New(Config{
		Client:       client,
		WorkDir:      dir,
		PreflightCmd: preflightCmd,
	})
	if err != nil {
		t.Fatal(err)
	}

	res, err := agent.Run(context.Background(), "fix flag.txt")
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if !sawPreflightFail {
		t.Errorf("expected preflight_failed response on premature done")
	}
	if res.Summary != "fixed" || res.Turns != 4 {
		t.Errorf("unexpected result: %+v", res)
	}
	// Preflight should have run twice total: once rejected on turn 1, once via run_cmd on turn 3 (not again on turn 4).
	counts, err := os.ReadFile(counterFile)
	if err != nil {
		t.Fatalf("read counter: %v", err)
	}
	if got := len(strings.Fields(string(counts))); got != 2 {
		t.Errorf("preflight ran %d times, want 2", got)
	}
}

func TestPathTraversalRejected(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	secret := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(secret, []byte("top-secret"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "escape-link")); err != nil {
		t.Fatal(err)
	}

	tb, err := newToolbox(dir, time.Second)
	if err != nil {
		t.Fatal(err)
	}

	badPaths := []string{
		"../etc/passwd",
		"sub/../../etc/passwd",
		"/etc/passwd",
		"escape-link/secret.txt",
		"escape-link/new-file.txt",
	}
	for _, p := range badPaths {
		if _, err := tb.resolvePath(p); err == nil {
			t.Errorf("resolvePath(%q) succeeded, want error", p)
		}
	}

	out := tb.readFiles(mustRaw(t, map[string]any{"paths": []string{"../etc/passwd"}}))
	raw, _ := json.Marshal(out.response)
	if !strings.Contains(string(raw), "escapes workspace root") {
		t.Errorf("expected traversal error, got %s", raw)
	}
}

func TestRetry429AndMaxTurns(t *testing.T) {
	dir := t.TempDir()
	var attempts atomic.Int32

	srv := newScriptedServer(t, func(reqNum int, _ *http.Request, _ GenerateRequest) (int, any) {
		n := attempts.Add(1)
		if n <= 2 {
			return http.StatusTooManyRequests, `{"error":"rate limited"}`
		}
		// Never call done; keep listing files until maxTurns triggers.
		return http.StatusOK, GenerateResponse{
			Candidates: []Candidate{{
				Content: Content{Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "list_files",
						Args: mustRaw(t, map[string]string{"dir": "."}),
					},
				}}},
			}},
			UsageMetadata: &UsageMetadata{
				PromptTokenCount:     10,
				CandidatesTokenCount: 5,
				TotalTokenCount:      15,
			},
		}
	})

	client, err := NewClient(ClientConfig{
		BaseURL:        srv.URL,
		MaxRetries:     4,
		RetryBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := New(Config{
		Client:   client,
		WorkDir:  dir,
		MaxTurns: 3,
	})
	if err != nil {
		t.Fatal(err)
	}

	res, err := agent.Run(context.Background(), "loop forever")
	if err == nil || !strings.Contains(err.Error(), "max turns reached") {
		t.Fatalf("expected max turns error, got err=%v res=%+v", err, res)
	}
	if attempts.Load() != 5 {
		t.Errorf("HTTP attempts = %d, want 5 (2 retries + 3 turns)", attempts.Load())
	}
	if res.Turns != 3 || res.Tokens != 45 || res.PromptTokens != 30 || res.OutputTokens != 15 {
		t.Errorf("unexpected result: %+v", res)
	}
}

func TestPruneContentsPreservesPromptWritesAndRecentTurns(t *testing.T) {
	big := strings.Repeat("x", 2000)
	contents := []Content{
		{Role: "user", Parts: []Part{{Text: "INITIAL PROMPT " + big}}},
	}
	// Turn 1: old read_files (should be pruned).
	contents = append(contents,
		Content{Role: "model", Parts: []Part{{FunctionCall: &FunctionCall{Name: "read_files"}}}},
		Content{Role: "user", Parts: []Part{{FunctionResponse: &FunctionResponse{
			Name:     "read_files",
			Response: map[string]any{"files": map[string]any{"old.go": big}},
		}}}},
	)
	// Turn 2: old write_files (must NOT be pruned).
	contents = append(contents,
		Content{Role: "model", Parts: []Part{{FunctionCall: &FunctionCall{Name: "write_files"}}}},
		Content{Role: "user", Parts: []Part{{FunctionResponse: &FunctionResponse{
			Name:     "write_files",
			Response: map[string]any{"files": map[string]any{"new.go": big}},
		}}}},
	)
	// Turn 3: recent read_files (must NOT be pruned with keepRecentTurns=1).
	contents = append(contents,
		Content{Role: "model", Parts: []Part{{FunctionCall: &FunctionCall{Name: "read_files"}}}},
		Content{Role: "user", Parts: []Part{{FunctionResponse: &FunctionResponse{
			Name:     "read_files",
			Response: map[string]any{"files": map[string]any{"recent.go": big}},
		}}}},
	)

	pruneContents(contents, 5000, 1)

	if !strings.HasPrefix(contents[0].Parts[0].Text, "INITIAL PROMPT ") || !strings.Contains(contents[0].Parts[0].Text, big) {
		t.Errorf("initial prompt was unexpectedly modified")
	}
	oldResp, _ := json.Marshal(contents[2].Parts[0].FunctionResponse.Response)
	if !strings.Contains(string(oldResp), "[pruned:") {
		t.Errorf("expected old read_files response to be pruned, got %s", oldResp)
	}
	writeResp, _ := json.Marshal(contents[4].Parts[0].FunctionResponse.Response)
	if !strings.Contains(string(writeResp), big) {
		t.Errorf("expected write_files response to be preserved, got %s", writeResp)
	}
	recentResp, _ := json.Marshal(contents[6].Parts[0].FunctionResponse.Response)
	if !strings.Contains(string(recentResp), big) {
		t.Errorf("expected recent read_files response to be preserved, got %s", recentResp)
	}
}

func TestParallelExecutionActuallyConcurrent(t *testing.T) {
	dir := t.TempDir()
	tb, err := newToolbox(dir, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	calls := []*FunctionCall{
		{Name: "run_cmd", Args: mustRaw(t, map[string]string{"cmd": "sleep 0.15 && echo 1"})},
		{Name: "run_cmd", Args: mustRaw(t, map[string]string{"cmd": "sleep 0.15 && echo 2"})},
		{Name: "run_cmd", Args: mustRaw(t, map[string]string{"cmd": "sleep 0.15 && echo 3"})},
	}
	start := time.Now()
	outcomes := tb.executeParallel(context.Background(), calls)
	elapsed := time.Since(start)
	if len(outcomes) != 3 {
		t.Fatalf("got %d outcomes, want 3", len(outcomes))
	}
	for i, o := range outcomes {
		if !o.cmdSuccess {
			t.Errorf("outcome[%d] failed: %+v", i, o.response)
		}
	}
	if elapsed > 380*time.Millisecond {
		t.Errorf("parallel commands took %s, expected <380ms (sequential would be >=450ms)", elapsed)
	}
}

func TestEnsureGoTestTimeout(t *testing.T) {
	cases := []struct {
		in, want string
	}{
		{"go test ./...", "go test -timeout 15s ./..."},
		{"go test -race ./...", "go test -timeout 15s -race ./..."},
		{"GOTOOLCHAIN=local go test -v ./...", "GOTOOLCHAIN=local go test -timeout 15s -v ./..."},
		{"go test -timeout 30s ./...", "go test -timeout 30s ./..."},
		{"echo ok && go test ./...", "echo ok && go test -timeout 15s ./..."},
		{"go build ./...", "go build ./..."},
	}
	for _, tc := range cases {
		if got := ensureGoTestTimeout(tc.in); got != tc.want {
			t.Errorf("ensureGoTestTimeout(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestExecShellKillsProcessGroup(t *testing.T) {
	tb, err := newToolbox(t.TempDir(), 200*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	code, _, timedOut := tb.execShell(context.Background(), "sh -c 'sleep 30' & wait", 200*time.Millisecond)
	elapsed := time.Since(start)
	if !timedOut || code != 124 {
		t.Fatalf("got code=%d timedOut=%v, want 124/true", code, timedOut)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("execShell took %s; grandchild likely kept pipe open", elapsed)
	}
}

func TestThinkingLevelOverridesBudget(t *testing.T) {
	var gotReq GenerateRequest
	srv := newScriptedServer(t, func(_ int, _ *http.Request, body GenerateRequest) (int, any) {
		gotReq = body
		return http.StatusOK, GenerateResponse{
			Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{Text: "ok"}}}}},
		}
	})
	budget := 1024
	client, err := NewClient(ClientConfig{
		BaseURL:        srv.URL,
		Model:          "gemini-3-flash-preview",
		ThinkingBudget: &budget,
		ThinkingLevel:  "low",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Generate(context.Background(), "", []Content{{Role: "user", Parts: []Part{{Text: "hi"}}}}, nil); err != nil {
		t.Fatal(err)
	}
	tc := gotReq.GenerationConfig.ThinkingConfig
	if tc == nil || tc.ThinkingLevel != "LOW" || tc.ThinkingBudget != nil {
		t.Fatalf("got ThinkingConfig=%+v, want ThinkingLevel=LOW ThinkingBudget=nil", tc)
	}
	if DefaultRequestTimeout != 120*time.Second {
		t.Fatalf("DefaultRequestTimeout=%s, want 120s", DefaultRequestTimeout)
	}
}
