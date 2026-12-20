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
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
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
	if gotPath != "/v1beta/models/gemini-2.5-pro:streamGenerateContent" {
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
		{"go test -timeout 30s ./...", "go test -timeout 20s ./..."},
		{"go test -timeout 10s ./...", "go test -timeout 10s ./..."},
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
	if tc == nil || tc.ThinkingLevel != "LOW" || tc.ThinkingBudget != nil || !tc.IncludeThoughts {
		t.Fatalf("got ThinkingConfig=%+v, want ThinkingLevel=LOW ThinkingBudget=nil IncludeThoughts=true", tc)
	}
	if DefaultRequestTimeout != 240*time.Second {
		t.Fatalf("DefaultRequestTimeout=%s, want 240s", DefaultRequestTimeout)
	}
	if DefaultChunkTimeout != 45*time.Second {
		t.Fatalf("DefaultChunkTimeout=%s, want 45s", DefaultChunkTimeout)
	}

	// Streaming with no explicit level/budget still requests includeThoughts so
	// thinking models emit periodic SSE chunks instead of stalling before headers.
	gotReq = GenerateRequest{}
	defClient, err := NewClient(ClientConfig{
		BaseURL: srv.URL,
		Model:   "gemini-4-neon",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := defClient.Generate(context.Background(), "", []Content{{Role: "user", Parts: []Part{{Text: "hi"}}}}, nil); err != nil {
		t.Fatal(err)
	}
	if tc := gotReq.GenerationConfig.ThinkingConfig; tc == nil || !tc.IncludeThoughts || tc.ThinkingLevel != "" || tc.ThinkingBudget != nil {
		t.Fatalf("default streaming ThinkingConfig=%+v, want IncludeThoughts=true only", tc)
	}

	// ThinkingBudget=0 must not set IncludeThoughts.
	gotReq = GenerateRequest{}
	zero := 0
	noThinkClient, err := NewClient(ClientConfig{
		BaseURL:        srv.URL,
		Model:          "gemini-2.5-flash",
		ThinkingBudget: &zero,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := noThinkClient.Generate(context.Background(), "", []Content{{Role: "user", Parts: []Part{{Text: "hi"}}}}, nil); err != nil {
		t.Fatal(err)
	}
	if tc := gotReq.GenerationConfig.ThinkingConfig; tc == nil || tc.IncludeThoughts || tc.ThinkingBudget == nil || *tc.ThinkingBudget != 0 {
		t.Fatalf("zero-budget ThinkingConfig=%+v, want ThinkingBudget=0 IncludeThoughts=false", tc)
	}
}

func TestAgentTextOnlyNudgeAndAllowTextOnly(t *testing.T) {
	t.Run("nudges worker and succeeds after tool call", func(t *testing.T) {
		dir := t.TempDir()
		var sawNudge bool
		srv := newScriptedServer(t, func(reqNum int, _ *http.Request, body GenerateRequest) (int, any) {
			switch reqNum {
			case 1:
				return http.StatusOK, GenerateResponse{
					Candidates:    []Candidate{{Content: Content{Role: "model", Parts: []Part{{Text: "I would edit main.go like this..."}}}}},
					UsageMetadata: &UsageMetadata{TotalTokenCount: 50},
				}
			case 2:
				last := body.Contents[len(body.Contents)-1]
				if len(last.Parts) > 0 && strings.Contains(last.Parts[0].Text, "You returned plain text without calling a tool") {
					sawNudge = true
				}
				return http.StatusOK, GenerateResponse{
					Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{
						{FunctionCall: &FunctionCall{
							Name: "write_files",
							Args: mustRaw(t, map[string]any{
								"files": []map[string]string{{"path": "out.txt", "content": "applied\n"}},
							}),
						}},
						{FunctionCall: &FunctionCall{
							Name: "done",
							Args: mustRaw(t, map[string]string{"summary": "wrote out.txt"}),
						}},
					}}}},
					UsageMetadata: &UsageMetadata{TotalTokenCount: 60},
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
		agent, err := New(Config{Client: client, WorkDir: dir})
		if err != nil {
			t.Fatal(err)
		}
		res, err := agent.Run(context.Background(), "write out.txt")
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if !sawNudge {
			t.Fatal("expected text-only nudge on turn 2")
		}
		if res.Turns != 2 || res.Summary != "wrote out.txt" || res.Tokens != 110 {
			t.Fatalf("unexpected result: %+v", res)
		}
		data, err := os.ReadFile(filepath.Join(dir, "out.txt"))
		if err != nil || string(data) != "applied\n" {
			t.Fatalf("out.txt = %q, err=%v", string(data), err)
		}
	})

	t.Run("exits on 3rd consecutive text-only response", func(t *testing.T) {
		dir := t.TempDir()
		var calls int
		srv := newScriptedServer(t, func(reqNum int, _ *http.Request, _ GenerateRequest) (int, any) {
			calls = reqNum
			return http.StatusOK, GenerateResponse{
				Candidates:    []Candidate{{Content: Content{Role: "model", Parts: []Part{{Text: "plain-" + strings.Repeat("x", reqNum)}}}}},
				UsageMetadata: &UsageMetadata{TotalTokenCount: 10},
			}
		})
		client, err := NewClient(ClientConfig{BaseURL: srv.URL, RetryBaseDelay: time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		agent, err := New(Config{Client: client, WorkDir: dir, MaxTurns: 10})
		if err != nil {
			t.Fatal(err)
		}
		res, err := agent.Run(context.Background(), "do task")
		if err != nil {
			t.Fatalf("expected clean exit on 3rd text-only response, got err=%v", err)
		}
		if calls != 3 || res.Turns != 3 || res.Summary != "plain-xxx" || res.Tokens != 30 {
			t.Fatalf("unexpected result: calls=%d res=%+v", calls, res)
		}
	})

	t.Run("AllowTextOnly exits immediately on turn 1", func(t *testing.T) {
		dir := t.TempDir()
		srv := newScriptedServer(t, func(reqNum int, _ *http.Request, _ GenerateRequest) (int, any) {
			if reqNum > 1 {
				t.Fatalf("unexpected turn %d when AllowTextOnly=true", reqNum)
			}
			return http.StatusOK, GenerateResponse{
				Candidates:    []Candidate{{Content: Content{Role: "model", Parts: []Part{{Text: `{"tasks":[]}`}}}}},
				UsageMetadata: &UsageMetadata{TotalTokenCount: 25},
			}
		})
		client, err := NewClient(ClientConfig{BaseURL: srv.URL, RetryBaseDelay: time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		agent, err := New(Config{Client: client, WorkDir: dir, AllowTextOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		res, err := agent.Run(context.Background(), "plan")
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if res.Turns != 1 || res.Summary != `{"tasks":[]}` {
			t.Fatalf("unexpected result: %+v", res)
		}
	})
}

func TestAgentStuckLoopHintAndAbort(t *testing.T) {
	t.Run("hint at 3 and abort at 5 with accumulated tokens", func(t *testing.T) {
		dir := t.TempDir()
		var sawHintAtTurn4 bool
		// Command fails with the same stderr error plus varying timing suffix (0.001s..0.005s).
		cmdScript := `n=$(cat count 2>/dev/null || echo 0); n=$((n+1)); echo $n > count; echo "compile error: undefined Foo (0.00${n}s)" >&2; exit 2`
		srv := newScriptedServer(t, func(reqNum int, _ *http.Request, body GenerateRequest) (int, any) {
			if reqNum == 4 {
				last := body.Contents[len(body.Contents)-1]
				raw, _ := json.Marshal(last.Parts)
				if strings.Contains(string(raw), "You repeated the exact same action/error 3 times") {
					sawHintAtTurn4 = true
				}
			}
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "run_cmd",
						Args: mustRaw(t, map[string]string{"cmd": cmdScript}),
					},
				}}}}},
				UsageMetadata: &UsageMetadata{
					PromptTokenCount:     80,
					CandidatesTokenCount: 20,
					TotalTokenCount:      100,
				},
			}
		})
		client, err := NewClient(ClientConfig{BaseURL: srv.URL, RetryBaseDelay: time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		agent, err := New(Config{Client: client, WorkDir: dir, MaxTurns: 10})
		if err != nil {
			t.Fatal(err)
		}
		res, err := agent.Run(context.Background(), "fix build")
		if err == nil || !strings.Contains(err.Error(), "stuck loop detected") {
			t.Fatalf("expected stuck loop detected error, got err=%v res=%+v", err, res)
		}
		if !sawHintAtTurn4 {
			t.Fatal("expected recovery hint after 3rd identical turn")
		}
		if res.Turns != 5 || res.Tokens != 500 || res.PromptTokens != 400 || res.OutputTokens != 100 || res.Error != "stuck loop detected" {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("recovers when model changes strategy after turn 3 hint", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("hello\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		srv := newScriptedServer(t, func(reqNum int, _ *http.Request, _ GenerateRequest) (int, any) {
			if reqNum <= 3 {
				return http.StatusOK, GenerateResponse{
					Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
						FunctionCall: &FunctionCall{
							Name: "patch_file",
							Args: mustRaw(t, map[string]string{"path": "a.txt", "old_str": "missing", "new_str": "ok"}),
						},
					}}}}},
					UsageMetadata: &UsageMetadata{TotalTokenCount: 20},
				}
			}
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{
					{FunctionCall: &FunctionCall{
						Name: "write_files",
						Args: mustRaw(t, map[string]any{
							"files": []map[string]string{{"path": "a.txt", "content": "recovered\n"}},
						}),
					}},
					{FunctionCall: &FunctionCall{
						Name: "done",
						Args: mustRaw(t, map[string]string{"summary": "recovered"}),
					}},
				}}}},
				UsageMetadata: &UsageMetadata{TotalTokenCount: 30},
			}
		})
		client, err := NewClient(ClientConfig{BaseURL: srv.URL, RetryBaseDelay: time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		agent, err := New(Config{Client: client, WorkDir: dir, MaxTurns: 10})
		if err != nil {
			t.Fatal(err)
		}
		res, err := agent.Run(context.Background(), "update a.txt")
		if err != nil {
			t.Fatalf("expected recovery, got err=%v", err)
		}
		if res.Turns != 4 || res.Summary != "recovered" {
			t.Fatalf("unexpected result: %+v", res)
		}
	})
}

func TestFormatInlineStarterFiles64KB(t *testing.T) {
	dir48 := t.TempDir()
	body48 := strings.Repeat("a", 48*1024)
	if err := os.WriteFile(filepath.Join(dir48, "big.go"), []byte(body48), 0o644); err != nil {
		t.Fatal(err)
	}
	tb48, err := newToolbox(dir48, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if out := formatInlineStarterFiles(tb48); !strings.Contains(out, body48) {
		t.Fatalf("expected 48 KB starter file to be inlined")
	}

	dir70 := t.TempDir()
	body70 := strings.Repeat("b", 70*1024)
	if err := os.WriteFile(filepath.Join(dir70, "huge.go"), []byte(body70), 0o644); err != nil {
		t.Fatal(err)
	}
	tb70, err := newToolbox(dir70, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if out := formatInlineStarterFiles(tb70); strings.Contains(out, body70) {
		t.Fatalf("expected 70 KB starter file not to be inlined")
	}
}

func TestAgentMaxTokensNudgeAndFinishReasonLogging(t *testing.T) {
	if DefaultMaxOutputTokens != 65536 {
		t.Fatalf("DefaultMaxOutputTokens = %d, want 65536", DefaultMaxOutputTokens)
	}

	t.Run("nudges on MAX_TOKENS even when AllowTextOnly and recovers", func(t *testing.T) {
		dir := t.TempDir()
		var (
			sawMaxTokensNudge bool
			gotMaxOutTokens   int
			logBuf            bytes.Buffer
		)
		srv := newScriptedServer(t, func(reqNum int, _ *http.Request, body GenerateRequest) (int, any) {
			switch reqNum {
			case 1:
				gotMaxOutTokens = body.GenerationConfig.MaxOutputTokens
				return http.StatusOK, GenerateResponse{
					Candidates: []Candidate{{
						FinishReason: "MAX_TOKENS",
						Content:      Content{Role: "model", Parts: nil},
					}},
					UsageMetadata: &UsageMetadata{TotalTokenCount: 100},
				}
			case 2:
				last := body.Contents[len(body.Contents)-1]
				if len(last.Parts) > 0 && strings.Contains(last.Parts[0].Text, "hit MAX_TOKENS before completing or calling a tool") {
					sawMaxTokensNudge = true
				}
				// Ensure previous empty model turn was filled with a non-empty placeholder part.
				prev := body.Contents[len(body.Contents)-2]
				if prev.Role != "model" || len(prev.Parts) == 0 {
					t.Errorf("expected non-empty placeholder model turn before nudge, got %+v", prev)
				}
				return http.StatusOK, GenerateResponse{
					Candidates: []Candidate{{
						FinishReason: "STOP",
						Content: Content{Role: "model", Parts: []Part{
							{FunctionCall: &FunctionCall{
								Name: "write_files",
								Args: mustRaw(t, map[string]any{
									"files": []map[string]string{{"path": "ok.txt", "content": "fixed\n"}},
								}),
							}},
							{FunctionCall: &FunctionCall{
								Name: "done",
								Args: mustRaw(t, map[string]string{"summary": "recovered from max_tokens"}),
							}},
						}},
					}},
					UsageMetadata: &UsageMetadata{TotalTokenCount: 80},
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
			Client:        client,
			WorkDir:       dir,
			AllowTextOnly: true,
			Log:           &logBuf,
		})
		if err != nil {
			t.Fatal(err)
		}
		res, err := agent.Run(context.Background(), "create ok.txt")
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if gotMaxOutTokens != 65536 {
			t.Fatalf("request maxOutputTokens = %d, want 65536", gotMaxOutTokens)
		}
		if !sawMaxTokensNudge {
			t.Fatal("expected MAX_TOKENS nudge even when AllowTextOnly=true")
		}
		if res.Turns != 2 || res.Summary != "recovered from max_tokens" || res.Tokens != 180 {
			t.Fatalf("unexpected result: %+v", res)
		}
		logOut := logBuf.String()
		if !strings.Contains(logOut, "finish=MAX_TOKENS") || !strings.Contains(logOut, "finish=STOP") || !strings.Contains(logOut, "nudge=max_tokens") {
			t.Fatalf("missing finish reason or nudge logs:\n%s", logOut)
		}
	})

	t.Run("never treats repeated MAX_TOKENS as done even when AllowTextOnly", func(t *testing.T) {
		dir := t.TempDir()
		var calls int
		srv := newScriptedServer(t, func(reqNum int, _ *http.Request, _ GenerateRequest) (int, any) {
			calls = reqNum
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{
					FinishReason: "MAX_TOKENS",
					Content:      Content{Role: "model", Parts: []Part{{Text: "truncated"}}},
				}},
				UsageMetadata: &UsageMetadata{TotalTokenCount: 50},
			}
		})
		client, err := NewClient(ClientConfig{BaseURL: srv.URL, RetryBaseDelay: time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		agent, err := New(Config{
			Client:        client,
			WorkDir:       dir,
			AllowTextOnly: true,
			MaxTurns:      10,
		})
		if err != nil {
			t.Fatal(err)
		}
		res, err := agent.Run(context.Background(), "write code")
		if err == nil || !strings.Contains(err.Error(), "MAX_TOKENS") {
			t.Fatalf("expected MAX_TOKENS error after 2 nudges, got err=%v res=%+v", err, res)
		}
		if calls != 3 || res.Turns != 3 || res.Tokens != 150 {
			t.Fatalf("unexpected calls/result: calls=%d res=%+v", calls, res)
		}
	})
}

func TestLiveBoardMidTurnSharingPassiveInjectionAndCursor(t *testing.T) {
	const boardToken = "live-secret-token"
	var (
		mu             sync.Mutex
		nextSeq        int64
		entries        []boardEntry
		postedFindings []boardEntry
		claimedPaths   map[string]string // path -> owner
		getCalls       int
	)
	claimedPaths = map[string]string{"locked.go": "worker-2"}

	addEntry := func(kind, from, to, body string) boardEntry {
		mu.Lock()
		defer mu.Unlock()
		nextSeq++
		e := boardEntry{Seq: nextSeq, Kind: kind, From: from, To: to, Body: body}
		entries = append(entries, e)
		return e
	}

	boardSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+boardToken {
			http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/board/entries":
			var req boardEntry
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			saved := addEntry(req.Kind, req.From, req.To, req.Body)
			mu.Lock()
			postedFindings = append(postedFindings, saved)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(saved)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/board/entries":
			sinceSeq, _ := strconv.ParseInt(r.URL.Query().Get("since_seq"), 10, 64)
			excludeFrom := normalizeBoardTarget(r.URL.Query().Get("exclude_from"))
			toFilter := normalizeBoardTarget(r.URL.Query().Get("to"))
			mu.Lock()
			getCalls++
			var out []boardEntry
			for _, e := range entries {
				if e.Seq <= sinceSeq {
					continue
				}
				if excludeFrom != "" && normalizeBoardTarget(e.From) == excludeFrom {
					continue
				}
				if toFilter != "" && !boardMatchesTarget(e.To, toFilter) {
					continue
				}
				out = append(out, e)
			}
			mu.Unlock()
			if out == nil {
				out = []boardEntry{}
			}
			_ = json.NewEncoder(w).Encode(out)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/board/claims":
			var req struct {
				Worker string   `json:"worker"`
				Paths  []string `json:"paths"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			defer mu.Unlock()
			for _, p := range req.Paths {
				if owner, taken := claimedPaths[p]; taken && owner != req.Worker {
					w.WriteHeader(http.StatusConflict)
					_ = json.NewEncoder(w).Encode(map[string]string{"error": "path " + p + " owned by " + owner})
					return
				}
			}
			var granted []map[string]any
			for _, p := range req.Paths {
				claimedPaths[p] = req.Worker
				granted = append(granted, map[string]any{"path": p, "owner": req.Worker})
			}
			_ = json.NewEncoder(w).Encode(granted)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(boardSrv.Close)

	// Pre-seed a sibling finding, a targeted @worker-1 message, and a @worker-2 message
	// that worker-1 must NOT see.
	addEntry("finding", "worker-2", "@all", "root cause: WAL flush missing mutex")
	addEntry("message", "orchestrator", "@worker-1", "use Storage.FlushLocked()")
	addEntry("message", "orchestrator", "@worker-2", "private note for worker-2")

	var (
		turn1ToolNames []string
		turn2Footer    string
		turn3Footer    string
		turn4Footer    string
		claimConflict  bool
	)

	geminiSrv := newScriptedServer(t, func(reqNum int, _ *http.Request, body GenerateRequest) (int, any) {
		switch reqNum {
		case 1:
			for _, tool := range body.Tools {
				for _, fd := range tool.FunctionDeclarations {
					turn1ToolNames = append(turn1ToolNames, fd.Name)
				}
			}
			// Mid-turn: share a finding AND run a regular tool in parallel.
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{
					{FunctionCall: &FunctionCall{
						Name: "swarm_share_finding",
						Args: mustRaw(t, map[string]string{"body": "interface Decision: KeyValue uses []byte"}),
					}},
					{FunctionCall: &FunctionCall{
						Name: "run_cmd",
						Args: mustRaw(t, map[string]string{"cmd": "echo step1"}),
					}},
				}}}},
			}
		case 2:
			last := body.Contents[len(body.Contents)-1]
			if m, ok := last.Parts[len(last.Parts)-1].FunctionResponse.Response.(map[string]any); ok {
				if s, ok := m["swarm_board_updates"].(string); ok {
					turn2Footer = s
				}
			}
			// Now run a command with no new sibling posts; cursor must avoid duplicating turn 1 updates.
			// Also test swarm_claim_files hitting a conflict on locked.go.
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{
					{FunctionCall: &FunctionCall{
						Name: "swarm_claim_files",
						Args: mustRaw(t, map[string]any{"paths": []string{"locked.go"}}),
					}},
				}}}},
			}
		case 3:
			last := body.Contents[len(body.Contents)-1]
			if m, ok := last.Parts[len(last.Parts)-1].FunctionResponse.Response.(map[string]any); ok {
				if s, ok := m["swarm_board_updates"].(string); ok {
					turn3Footer = s
				}
				if c, ok := m["conflict"].(bool); ok {
					claimConflict = c
				}
			}
			// While worker-1 is about to run turn 3's tool, sibling worker-3 posts a brand new finding!
			addEntry("finding", "worker-3", "@all", "new finding from worker-3 on turn 3")
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{
					{FunctionCall: &FunctionCall{
						Name: "run_cmd",
						Args: mustRaw(t, map[string]string{"cmd": "echo step3"}),
					}},
				}}}},
			}
		case 4:
			last := body.Contents[len(body.Contents)-1]
			if m, ok := last.Parts[len(last.Parts)-1].FunctionResponse.Response.(map[string]any); ok {
				if s, ok := m["swarm_board_updates"].(string); ok {
					turn4Footer = s
				}
			}
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{
					{FunctionCall: &FunctionCall{
						Name: "done",
						Args: mustRaw(t, map[string]string{"summary": "synced and done"}),
					}},
				}}}},
			}
		default:
			t.Fatalf("unexpected Gemini request %d", reqNum)
			return http.StatusInternalServerError, "unexpected"
		}
	})

	client, err := NewClient(ClientConfig{BaseURL: geminiSrv.URL, RetryBaseDelay: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := New(Config{
		Client:     client,
		WorkDir:    t.TempDir(),
		BoardURL:   boardSrv.URL,
		BoardToken: boardToken,
		WorkerID:   "worker-1",
	})
	if err != nil {
		t.Fatal(err)
	}

	res, err := agent.Run(context.Background(), "implement kv")
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if res.Summary != "synced and done" || res.Turns != 4 {
		t.Fatalf("unexpected result: %+v", res)
	}

	// Verify board tools were registered when BoardURL != "".
	hasShare, hasClaim := false, false
	for _, name := range turn1ToolNames {
		if name == "swarm_share_finding" {
			hasShare = true
		}
		if name == "swarm_claim_files" {
			hasClaim = true
		}
	}
	if !hasShare || !hasClaim {
		t.Fatalf("expected board tools registered, got %v", turn1ToolNames)
	}

	// (a) Verify swarm_share_finding posted mid-turn.
	mu.Lock()
	gotPosted := append([]boardEntry(nil), postedFindings...)
	gotPolls := getCalls
	mu.Unlock()
	if len(gotPosted) != 1 || gotPosted[0].From != "worker-1" || !strings.Contains(gotPosted[0].Body, "KeyValue uses []byte") {
		t.Fatalf("unexpected posted findings: %+v", gotPosted)
	}
	if gotPolls != 3 {
		t.Fatalf("expected 3 passive polls (turns 1-3, none on final done turn 4), got %d", gotPolls)
	}

	// (b) Verify sibling finding + targeted @worker-1 message were passively injected on turn 2,
	// while private @worker-2 message and worker-1's own finding were excluded.
	if !strings.Contains(turn2Footer, liveBoardFooterHeader) ||
		!strings.Contains(turn2Footer, "WAL flush missing mutex") ||
		!strings.Contains(turn2Footer, "Storage.FlushLocked()") {
		t.Fatalf("turn 2 footer missing sibling updates: %q", turn2Footer)
	}
	if strings.Contains(turn2Footer, "private note for worker-2") || strings.Contains(turn2Footer, "KeyValue uses []byte") {
		t.Fatalf("turn 2 footer leaked private or self entry: %q", turn2Footer)
	}

	// (c) Verify cursor advanced so turn 3 had NO duplicate updates, and turn 4 got ONLY worker-3's new finding.
	if turn3Footer != "" {
		t.Fatalf("expected empty turn 3 footer (cursor should prevent duplicates), got %q", turn3Footer)
	}
	if !claimConflict {
		t.Fatalf("expected swarm_claim_files to report conflict=true for locked.go")
	}
	if !strings.Contains(turn4Footer, "new finding from worker-3 on turn 3") || strings.Contains(turn4Footer, "WAL flush missing mutex") {
		t.Fatalf("turn 4 footer should contain only worker-3's new finding, got %q", turn4Footer)
	}
}

func TestBoardToolsOmittedWhenBoardURLUnset(t *testing.T) {
	var gotTools []string
	var gotSystem string
	srv := newScriptedServer(t, func(reqNum int, _ *http.Request, body GenerateRequest) (int, any) {
		if reqNum == 1 {
			if body.SystemInstruction != nil && len(body.SystemInstruction.Parts) > 0 {
				gotSystem = body.SystemInstruction.Parts[0].Text
			}
			for _, tool := range body.Tools {
				for _, fd := range tool.FunctionDeclarations {
					gotTools = append(gotTools, fd.Name)
				}
			}
		}
		return http.StatusOK, GenerateResponse{
			Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
				FunctionCall: &FunctionCall{
					Name: "done",
					Args: mustRaw(t, map[string]string{"summary": "done"}),
				},
			}}}}},
		}
	})

	client, err := NewClient(ClientConfig{BaseURL: srv.URL, RetryBaseDelay: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := New(Config{
		Client:  client,
		WorkDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := agent.Run(context.Background(), "single task"); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if len(gotTools) != 6 {
		t.Fatalf("expected exactly 6 base tools when BoardURL is empty, got %d: %v", len(gotTools), gotTools)
	}
	for _, name := range gotTools {
		if strings.HasPrefix(name, "swarm_") {
			t.Fatalf("unexpected swarm tool %q declared when BoardURL is empty", name)
		}
	}
	if strings.Contains(gotSystem, "LIVE SWARM BOARD") {
		t.Fatalf("unexpected live board hint in system prompt when BoardURL is empty")
	}
}

func TestLiveBoardPollFailureIsNonFatal(t *testing.T) {
	// Board server returns 500 on every call; worker must still succeed cleanly.
	brokenBoard := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"error":"board down"}`, http.StatusInternalServerError)
	}))
	t.Cleanup(brokenBoard.Close)

	geminiSrv := newScriptedServer(t, func(reqNum int, _ *http.Request, _ GenerateRequest) (int, any) {
		if reqNum == 1 {
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "run_cmd",
						Args: mustRaw(t, map[string]string{"cmd": "echo ok"}),
					},
				}}}}},
			}
		}
		return http.StatusOK, GenerateResponse{
			Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
				FunctionCall: &FunctionCall{
					Name: "done",
					Args: mustRaw(t, map[string]string{"summary": "survived board outage"}),
				},
			}}}}},
		}
	})

	client, err := NewClient(ClientConfig{BaseURL: geminiSrv.URL, RetryBaseDelay: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := New(Config{
		Client:       client,
		WorkDir:      t.TempDir(),
		BoardURL:     brokenBoard.URL,
		BoardToken:   "tok",
		WorkerID:     "w1",
		BoardTimeout: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := agent.Run(context.Background(), "work despite outage")
	if err != nil || res.Summary != "survived board outage" {
		t.Fatalf("expected non-fatal completion, got res=%+v err=%v", res, err)
	}
}

func TestSSEStreamingMultiChunkPartsUsageFinishAndTTFT(t *testing.T) {
	dir := t.TempDir()
	largeContent := strings.Repeat("line\n", 20000) // ~100 KB (> 64 KB default bufio.Scanner limit)

	var (
		mu              sync.Mutex
		reqCount        int
		gotPath         string
		gotAlt          string
		turn2ModelParts []Part
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body GenerateRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		reqCount++
		n := reqCount
		if n == 1 {
			gotPath = r.URL.Path
			gotAlt = r.URL.Query().Get("alt")
		} else if n == 2 && len(body.Contents) >= 2 {
			turn2ModelParts = append([]Part(nil), body.Contents[1].Parts...)
		}
		mu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)

		writeChunk := func(v any) {
			raw, err := json.Marshal(v)
			if err != nil {
				t.Errorf("marshal chunk: %v", err)
				return
			}
			_, _ = w.Write([]byte("data: "))
			_, _ = w.Write(raw)
			_, _ = w.Write([]byte("\n\n"))
			if flusher != nil {
				flusher.Flush()
			}
		}

		switch n {
		case 1:
			// SSE keepalive comment before first token.
			_, _ = w.Write([]byte(": keepalive\n\n"))
			if flusher != nil {
				flusher.Flush()
			}
			time.Sleep(15 * time.Millisecond)
			writeChunk(GenerateResponse{
				Candidates: []Candidate{{
					Content: Content{
						Role:  "model",
						Parts: []Part{{Text: "plan step 1; ", Thought: true}},
					},
				}},
			})
			writeChunk(GenerateResponse{
				Candidates: []Candidate{{
					Content: Content{
						Role:  "model",
						Parts: []Part{{Text: "plan step 2", Thought: true, ThoughtSignature: "sig-thought-1"}},
					},
				}},
			})
			writeChunk(GenerateResponse{
				Candidates: []Candidate{{
					Content: Content{
						Role:  "model",
						Parts: []Part{{Text: "Writing "}},
					},
				}},
			})
			writeChunk(GenerateResponse{
				Candidates: []Candidate{{
					Content: Content{
						Role:  "model",
						Parts: []Part{{Text: "large file."}},
					},
				}},
			})
			writeChunk(GenerateResponse{
				Candidates: []Candidate{{
					Content: Content{
						Role: "model",
						Parts: []Part{{
							ThoughtSignature: "sig-fc-1",
							FunctionCall: &FunctionCall{
								Name: "write_files",
								Args: mustRaw(t, map[string]any{
									"files": []map[string]string{{"path": "big.txt", "content": largeContent}},
								}),
							},
						}},
					},
				}},
				UsageMetadata: &UsageMetadata{
					PromptTokenCount:     200,
					CandidatesTokenCount: 50,
					TotalTokenCount:      250,
				},
			})
			// Final metadata + finishReason chunk overrides intermediate usage.
			writeChunk(GenerateResponse{
				Candidates: []Candidate{{
					FinishReason: "STOP",
					Content:      Content{Role: "model"},
				}},
				UsageMetadata: &UsageMetadata{
					PromptTokenCount:        200,
					CandidatesTokenCount:    300,
					CachedContentTokenCount: 100,
					ThoughtsTokenCount:      40,
					TotalTokenCount:         540,
				},
			})
		case 2:
			writeChunk(GenerateResponse{
				Candidates: []Candidate{{
					FinishReason: "STOP",
					Content: Content{
						Role: "model",
						Parts: []Part{{
							FunctionCall: &FunctionCall{
								Name: "done",
								Args: mustRaw(t, map[string]string{"summary": "streamed ok"}),
							},
						}},
					},
				}},
				UsageMetadata: &UsageMetadata{
					PromptTokenCount:     100,
					CandidatesTokenCount: 10,
					TotalTokenCount:      110,
				},
			})
		default:
			t.Errorf("unexpected request %d", n)
		}
	}))
	t.Cleanup(srv.Close)

	client, err := NewClient(ClientConfig{
		BaseURL:        srv.URL,
		Model:          "gemini-3-flash-preview",
		RetryBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	var logBuf bytes.Buffer
	agent, err := New(Config{
		Client:  client,
		WorkDir: dir,
		Log:     &logBuf,
	})
	if err != nil {
		t.Fatal(err)
	}

	res, err := agent.Run(context.Background(), "write big.txt")
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if gotPath != "/v1beta/models/gemini-3-flash-preview:streamGenerateContent" || gotAlt != "sse" {
		t.Fatalf("endpoint path=%q alt=%q, want streamGenerateContent + alt=sse", gotPath, gotAlt)
	}
	if res.Summary != "streamed ok" || res.Turns != 2 || res.Tokens != 650 || res.CachedTokens != 100 || res.ThoughtTokens != 40 {
		t.Fatalf("unexpected result: %+v", res)
	}
	data, err := os.ReadFile(filepath.Join(dir, "big.txt"))
	if err != nil || string(data) != largeContent {
		t.Fatalf("big.txt mismatch: len=%d want=%d err=%v", len(data), len(largeContent), err)
	}

	// Verify turn 2 echoed back merged thought+signature, merged text, and functionCall+signature cleanly.
	if len(turn2ModelParts) != 3 {
		t.Fatalf("turn2ModelParts len=%d, want 3: %+v", len(turn2ModelParts), turn2ModelParts)
	}
	if !turn2ModelParts[0].Thought || turn2ModelParts[0].Text != "plan step 1; plan step 2" || turn2ModelParts[0].ThoughtSignature != "sig-thought-1" {
		t.Fatalf("unexpected merged thought part: %+v", turn2ModelParts[0])
	}
	if turn2ModelParts[1].Thought || turn2ModelParts[1].Text != "Writing large file." {
		t.Fatalf("unexpected merged text part: %+v", turn2ModelParts[1])
	}
	if turn2ModelParts[2].FunctionCall == nil || turn2ModelParts[2].FunctionCall.Name != "write_files" || turn2ModelParts[2].ThoughtSignature != "sig-fc-1" {
		t.Fatalf("unexpected functionCall part: %+v", turn2ModelParts[2])
	}

	logOut := logBuf.String()
	if !strings.Contains(logOut, "ttft=") || !strings.Contains(logOut, "dur=") || !strings.Contains(logOut, "finish=STOP") {
		t.Fatalf("expected ttft/dur/finish in stderr log, got:\n%s", logOut)
	}
}

func TestSSEPerChunkIdleTimeout(t *testing.T) {
	t.Run("slow steady chunks exceeding ChunkTimeout total succeed", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			attempts.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher, _ := w.(http.Flusher)

			parts := []string{"a", "b", "c", "d", "e"}
			for i, p := range parts {
				chunk := GenerateResponse{
					Candidates: []Candidate{{
						Content: Content{Role: "model", Parts: []Part{{Text: p}}},
					}},
				}
				if i == len(parts)-1 {
					chunk.Candidates[0].FinishReason = "STOP"
				}
				raw, _ := json.Marshal(chunk)
				_, _ = w.Write([]byte("data: " + string(raw) + "\n\n"))
				if flusher != nil {
					flusher.Flush()
				}
				if i < len(parts)-1 {
					time.Sleep(55 * time.Millisecond)
				}
			}
		}))
		t.Cleanup(srv.Close)

		client, err := NewClient(ClientConfig{
			BaseURL:        srv.URL,
			Timeout:        3 * time.Second,
			ChunkTimeout:   140 * time.Millisecond, // total ~220ms > ChunkTimeout, each gap 55ms < ChunkTimeout
			RetryBaseDelay: time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Generate(context.Background(), "", []Content{{Role: "user", Parts: []Part{{Text: "hi"}}}}, nil)
		if err != nil {
			t.Fatalf("expected steady stream to succeed, got err=%v", err)
		}
		if attempts.Load() != 1 {
			t.Fatalf("attempts = %d, want 1", attempts.Load())
		}
		if got := resp.Candidates[0].Content.Parts[0].Text; got != "abcde" {
			t.Fatalf("merged text = %q, want abcde", got)
		}
		if resp.TTFT >= 140*time.Millisecond {
			t.Fatalf("expected TTFT < 140ms, got %s", resp.TTFT)
		}
	})

	t.Run("stalled stream exceeding ChunkTimeout gap fails and retries once", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := attempts.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher, _ := w.(http.Flusher)

			if n == 1 {
				raw, _ := json.Marshal(GenerateResponse{
					Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{Text: "partial"}}}}},
				})
				_, _ = w.Write([]byte("data: " + string(raw) + "\n\n"))
				if flusher != nil {
					flusher.Flush()
				}
				// Stall until client cancels via idle timeout.
				select {
				case <-r.Context().Done():
				case <-time.After(3 * time.Second):
				}
				return
			}
			raw, _ := json.Marshal(GenerateResponse{
				Candidates: []Candidate{{
					FinishReason: "STOP",
					Content:      Content{Role: "model", Parts: []Part{{Text: "recovered"}}},
				}},
			})
			_, _ = w.Write([]byte("data: " + string(raw) + "\n\n"))
			if flusher != nil {
				flusher.Flush()
			}
		}))
		t.Cleanup(srv.Close)

		client, err := NewClient(ClientConfig{
			BaseURL:        srv.URL,
			Timeout:        3 * time.Second,
			ChunkTimeout:   90 * time.Millisecond,
			RetryBaseDelay: 5 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		resp, err := client.Generate(context.Background(), "", []Content{{Role: "user", Parts: []Part{{Text: "hi"}}}}, nil)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("expected recovery on retry 1, got err=%v", err)
		}
		if attempts.Load() != 2 {
			t.Fatalf("attempts = %d, want 2", attempts.Load())
		}
		if got := resp.Candidates[0].Content.Parts[0].Text; got != "recovered" {
			t.Fatalf("text = %q, want recovered", got)
		}
		if elapsed > 1500*time.Millisecond {
			t.Fatalf("elapsed=%s; idle timer should abort stall at ~90ms, not wait for 3s total timeout", elapsed)
		}
	})

	t.Run("consecutive stalls abort after 1 timeout retry", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
			}
		}))
		t.Cleanup(srv.Close)

		client, err := NewClient(ClientConfig{
			BaseURL:          srv.URL,
			Timeout:          3 * time.Second,
			FirstByteTimeout: 70 * time.Millisecond,
			ChunkTimeout:     70 * time.Millisecond,
			RetryBaseDelay:   5 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.Generate(context.Background(), "", []Content{{Role: "user", Parts: []Part{{Text: "hi"}}}}, nil)
		if err == nil || !strings.Contains(err.Error(), "idle timeout") {
			t.Fatalf("expected idle timeout error, got %v", err)
		}
		if attempts.Load() != 2 {
			t.Fatalf("attempts = %d, want 2 (1 initial + 1 timeout retry)", attempts.Load())
		}
	})
}

func TestRateLimit429And503SeparateRetryBudget(t *testing.T) {
	t.Run("defaults give 5 rate-limit retries with 2s base delay", func(t *testing.T) {
		c, err := NewClient(ClientConfig{})
		if err != nil {
			t.Fatal(err)
		}
		if DefaultModel != "gemini-3-flash-preview" || c.ActiveModel() != "gemini-3-flash-preview" {
			t.Fatalf("DefaultModel=%q ActiveModel=%q, want gemini-3-flash-preview", DefaultModel, c.ActiveModel())
		}
		if c.cfg.MaxRateLimitRetries != 5 || c.cfg.RateLimitBaseDelay != 2*time.Second || c.maxTimeoutRetries != 1 {
			t.Fatalf("unexpected retry defaults: maxRL=%d rlBase=%s maxTO=%d", c.cfg.MaxRateLimitRetries, c.cfg.RateLimitBaseDelay, c.maxTimeoutRetries)
		}
	})

	t.Run("HTTP 429 recovers on attempt 4 with default retry budgets", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			n := attempts.Add(1)
			if n <= 3 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"error":{"code":429,"status":"RESOURCE_EXHAUSTED"}}`))
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			raw, _ := json.Marshal(GenerateResponse{
				Candidates: []Candidate{{
					FinishReason: "STOP",
					Content:      Content{Role: "model", Parts: []Part{{Text: "recovered on attempt 4"}}},
				}},
			})
			_, _ = w.Write([]byte("data: " + string(raw) + "\n\n"))
		}))
		t.Cleanup(srv.Close)

		// Leave MaxRetries and MaxRateLimitRetries at zero (defaults: 2 transient, 5 rate-limit).
		client, err := NewClient(ClientConfig{
			BaseURL:        srv.URL,
			RetryBaseDelay: time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Generate(context.Background(), "", []Content{{Role: "user", Parts: []Part{{Text: "hi"}}}}, nil)
		if err != nil {
			t.Fatalf("expected 429 recovery on attempt 4, got err=%v", err)
		}
		if attempts.Load() != 4 {
			t.Fatalf("attempts = %d, want 4", attempts.Load())
		}
		if got := resp.Candidates[0].Content.Parts[0].Text; got != "recovered on attempt 4" {
			t.Fatalf("text = %q", got)
		}
	})

	t.Run("HTTP 503 allows 5 retries (6 attempts) and fails on 6th consecutive 503", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			attempts.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"overloaded"}`))
		}))
		t.Cleanup(srv.Close)

		client, err := NewClient(ClientConfig{
			BaseURL:        srv.URL,
			RetryBaseDelay: time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.Generate(context.Background(), "", []Content{{Role: "user", Parts: []Part{{Text: "hi"}}}}, nil)
		if err == nil || !strings.Contains(err.Error(), "status 503") {
			t.Fatalf("expected 503 error, got %v", err)
		}
		if attempts.Load() != 6 {
			t.Fatalf("attempts = %d, want 6 (1 initial + 5 retries)", attempts.Load())
		}
	})

	t.Run("respects Retry-After header", func(t *testing.T) {
		if got := computeRetryWait(2*time.Second, 7*time.Second, maxRateLimitDelay); got != 7*time.Second {
			t.Fatalf("computeRetryWait with Retry-After=7s got %s, want 7s", got)
		}
		if got := computeRetryWait(2*time.Second, 120*time.Second, maxRateLimitDelay); got != maxRetryAfterDelay {
			t.Fatalf("computeRetryWait with huge Retry-After got %s, want cap %s", got, maxRetryAfterDelay)
		}
	})
}

func TestSSEFirstByteTimeoutVsChunkTimeout(t *testing.T) {
	if DefaultFirstByteTimeout != 90*time.Second {
		t.Fatalf("DefaultFirstByteTimeout = %s, want 90s", DefaultFirstByteTimeout)
	}

	writeSSEChunk := func(w http.ResponseWriter, flusher http.Flusher, text, finish string) {
		chunk := GenerateResponse{
			Candidates: []Candidate{{
				FinishReason: finish,
				Content:      Content{Role: "model", Parts: []Part{{Text: text}}},
			}},
		}
		raw, _ := json.Marshal(chunk)
		_, _ = w.Write([]byte("data: " + string(raw) + "\n\n"))
		if flusher != nil {
			flusher.Flush()
		}
	}

	t.Run("60ms pre-header first-byte delay succeeds with FirstByteTimeout=200ms ChunkTimeout=30ms", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			time.Sleep(60 * time.Millisecond)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher, _ := w.(http.Flusher)
			writeSSEChunk(w, flusher, "hello ", "")
			time.Sleep(5 * time.Millisecond)
			writeSSEChunk(w, flusher, "world", "STOP")
		}))
		t.Cleanup(srv.Close)

		client, err := NewClient(ClientConfig{
			BaseURL:          srv.URL,
			Timeout:          3 * time.Second,
			FirstByteTimeout: 200 * time.Millisecond,
			ChunkTimeout:     30 * time.Millisecond,
			MaxRetries:       -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Generate(context.Background(), "", []Content{{Role: "user", Parts: []Part{{Text: "hi"}}}}, nil)
		if err != nil {
			t.Fatalf("expected 60ms pre-header first-byte delay to succeed, got err=%v", err)
		}
		if got := resp.Candidates[0].Content.Parts[0].Text; got != "hello world" {
			t.Fatalf("text = %q, want %q", got, "hello world")
		}
	})

	t.Run("60ms post-header pre-chunk1 delay succeeds with FirstByteTimeout=200ms ChunkTimeout=30ms", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher, _ := w.(http.Flusher)
			// Keepalive before chunk 1 must not shorten FirstByteTimeout to ChunkTimeout.
			_, _ = w.Write([]byte(": keepalive\n\n"))
			if flusher != nil {
				flusher.Flush()
			}
			time.Sleep(60 * time.Millisecond)
			writeSSEChunk(w, flusher, "ok", "STOP")
		}))
		t.Cleanup(srv.Close)

		client, err := NewClient(ClientConfig{
			BaseURL:          srv.URL,
			Timeout:          3 * time.Second,
			FirstByteTimeout: 200 * time.Millisecond,
			ChunkTimeout:     30 * time.Millisecond,
			MaxRetries:       -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Generate(context.Background(), "", []Content{{Role: "user", Parts: []Part{{Text: "hi"}}}}, nil)
		if err != nil {
			t.Fatalf("expected 60ms post-header first-byte delay to succeed, got err=%v", err)
		}
		if got := resp.Candidates[0].Content.Parts[0].Text; got != "ok" {
			t.Fatalf("text = %q, want %q", got, "ok")
		}
	})

	t.Run("50ms mid-stream stall fails with FirstByteTimeout=200ms ChunkTimeout=30ms", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher, _ := w.(http.Flusher)
			writeSSEChunk(w, flusher, "chunk1", "")
			// Mid-stream stall of 50ms exceeds ChunkTimeout (30ms).
			select {
			case <-r.Context().Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
			writeSSEChunk(w, flusher, "chunk2", "STOP")
		}))
		t.Cleanup(srv.Close)

		client, err := NewClient(ClientConfig{
			BaseURL:          srv.URL,
			Timeout:          3 * time.Second,
			FirstByteTimeout: 200 * time.Millisecond,
			ChunkTimeout:     30 * time.Millisecond,
			MaxRetries:       -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.Generate(context.Background(), "", []Content{{Role: "user", Parts: []Part{{Text: "hi"}}}}, nil)
		if err == nil || !strings.Contains(err.Error(), "idle timeout") {
			t.Fatalf("expected mid-stream chunk idle timeout error, got %v", err)
		}
		if strings.Contains(err.Error(), "first-byte") {
			t.Fatalf("expected chunk idle timeout after chunk 1, got first-byte timeout: %v", err)
		}
	})

	t.Run("first-byte stall exceeding FirstByteTimeout fails with first-byte timeout", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(200 * time.Millisecond):
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		client, err := NewClient(ClientConfig{
			BaseURL:          srv.URL,
			Timeout:          3 * time.Second,
			FirstByteTimeout: 40 * time.Millisecond,
			ChunkTimeout:     30 * time.Millisecond,
			MaxRetries:       -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.Generate(context.Background(), "", []Content{{Role: "user", Parts: []Part{{Text: "hi"}}}}, nil)
		if err == nil || !strings.Contains(err.Error(), "first-byte idle timeout") {
			t.Fatalf("expected first-byte idle timeout error, got %v", err)
		}
	})
}

func TestThinkingLevelGatedToGemini3(t *testing.T) {
	runCase := func(t *testing.T, model, level string, budget *int, force, disableStream bool) *ThinkingConfig {
		t.Helper()
		var gotReq GenerateRequest
		srv := newScriptedServer(t, func(_ int, _ *http.Request, body GenerateRequest) (int, any) {
			gotReq = body
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{Text: "ok"}}}}},
			}
		})
		c, err := NewClient(ClientConfig{
			BaseURL:            srv.URL,
			Model:              model,
			ThinkingLevel:      level,
			ThinkingBudget:     budget,
			ForceThinkingLevel: force,
			DisableStreaming:   disableStream,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Generate(context.Background(), "", []Content{{Role: "user", Parts: []Part{{Text: "hi"}}}}, nil); err != nil {
			t.Fatal(err)
		}
		return gotReq.GenerationConfig.ThinkingConfig
	}

	t.Run("gemini-3, gemini-4, and -latest models send thinkingLevel", func(t *testing.T) {
		for _, m := range []string{"gemini-3-flash-preview", "gemini-3.8-flash", "models/gemini-3-pro", "gemini-4-carbon", "gemini-4-neon", "gemini-pro-latest", "gemini-flash-latest"} {
			tc := runCase(t, m, "medium", nil, false, false)
			if tc == nil || tc.ThinkingLevel != "MEDIUM" || !tc.IncludeThoughts {
				t.Fatalf("model %s: ThinkingConfig=%+v, want ThinkingLevel=MEDIUM IncludeThoughts=true", m, tc)
			}
		}
	})

	t.Run("pro and gemini-4 clamp MINIMAL thinkingLevel to LOW while flash keeps MINIMAL", func(t *testing.T) {
		for _, m := range []string{"gemini-4-carbon", "gemini-pro-latest", "gemini-3.1-pro-preview"} {
			tc := runCase(t, m, "MINIMAL", nil, false, false)
			if tc == nil || tc.ThinkingLevel != "LOW" || !tc.IncludeThoughts {
				t.Fatalf("model %s: ThinkingConfig=%+v, want clamped ThinkingLevel=LOW IncludeThoughts=true", m, tc)
			}
		}
		flashTC := runCase(t, "gemini-3-flash-preview", "MINIMAL", nil, false, false)
		if flashTC == nil || flashTC.ThinkingLevel != "MINIMAL" || flashTC.IncludeThoughts {
			t.Fatalf("flash MINIMAL: ThinkingConfig=%+v, want ThinkingLevel=MINIMAL IncludeThoughts=false", flashTC)
		}
	})

	t.Run("gemini-2.5 maps ThinkingLevel to ThinkingBudget when budget unset", func(t *testing.T) {
		cases := map[string]int{
			"MINIMAL": 512,
			"LOW":     2048,
			"MEDIUM":  8192,
			"HIGH":    16384,
		}
		for lvl, wantBudget := range cases {
			tc := runCase(t, "gemini-2.5-pro", lvl, nil, false, false)
			if tc == nil || tc.ThinkingLevel != "" || tc.ThinkingBudget == nil || *tc.ThinkingBudget != wantBudget || !tc.IncludeThoughts {
				t.Fatalf("gemini-2.5-pro %s: ThinkingConfig=%+v, want ThinkingBudget=%d IncludeThoughts=true", lvl, tc, wantBudget)
			}
		}
	})

	t.Run("non-thinkingLevel model honors explicit ThinkingBudget", func(t *testing.T) {
		b := 2048
		tc := runCase(t, "gemini-2.5-pro", "MEDIUM", &b, false, false)
		if tc == nil || tc.ThinkingLevel != "" || tc.ThinkingBudget == nil || *tc.ThinkingBudget != 2048 {
			t.Fatalf("ThinkingConfig=%+v, want ThinkingBudget=2048 and empty ThinkingLevel", tc)
		}
	})

	t.Run("non-streaming without thinking config omits ThinkingConfig completely", func(t *testing.T) {
		tc := runCase(t, "gemini-4-carbon", "", nil, false, true)
		if tc != nil {
			t.Fatalf("ThinkingConfig=%+v, want nil", tc)
		}
	})

	t.Run("ForceThinkingLevel overrides model gating", func(t *testing.T) {
		tc := runCase(t, "gemini-2.5-pro", "HIGH", nil, true, false)
		if tc == nil || tc.ThinkingLevel != "HIGH" {
			t.Fatalf("ThinkingConfig=%+v, want forced ThinkingLevel=HIGH", tc)
		}
	})
}

func TestClientRetryLogsToStderrH26(t *testing.T) {
	var attempts int
	srv := newScriptedServer(t, func(attempt int, _ *http.Request, _ GenerateRequest) (int, any) {
		attempts = attempt
		switch attempt {
		case 1:
			return http.StatusServiceUnavailable, map[string]any{"error": map[string]any{"code": 503, "message": "high demand"}}
		case 2:
			return http.StatusTooManyRequests, map[string]any{"error": map[string]any{"code": 429, "message": "rate limited"}}
		default:
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{Text: "ok"}}}}},
			}
		}
	})
	var logBuf bytes.Buffer
	c, err := NewClient(ClientConfig{
		BaseURL:            srv.URL,
		Model:              "gemini-4-carbon",
		ThinkingLevel:      "LOW",
		RateLimitBaseDelay: 5 * time.Millisecond,
		RetryBaseDelay:     5 * time.Millisecond,
		Log:                &logBuf,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Generate(context.Background(), "", []Content{{Role: "user", Parts: []Part{{Text: "hi"}}}}, nil); err != nil {
		t.Fatalf("Generate failed after retries: %v", err)
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
	logs := logBuf.String()
	if !strings.Contains(logs, "[fastagent] retry model=gemini-4-carbon attempt=1 reason=http_503 wait=") {
		t.Fatalf("missing 503 retry log:\n%s", logs)
	}
	if !strings.Contains(logs, "[fastagent] retry model=gemini-4-carbon attempt=2 reason=http_429 wait=") {
		t.Fatalf("missing 429 retry log:\n%s", logs)
	}
}

func TestDefaultPromptAndContextDefaultsH16(t *testing.T) {
	if DefaultMaxContextChars != 72000 {
		t.Fatalf("DefaultMaxContextChars = %d, want 72000", DefaultMaxContextChars)
	}
	wantHint := "Never hold a mutex across blocking channel sends, RPCs, or synchronous io.Reader/io.Writer calls; always run go test -race -timeout 15s when testing concurrency."
	if !strings.Contains(DefaultSystemPrompt, wantHint) {
		t.Fatalf("DefaultSystemPrompt missing Go concurrency hygiene hint:\n%s", DefaultSystemPrompt)
	}
}

func TestReadFilesDedupAndInvalidation(t *testing.T) {
	dir := t.TempDir()
	starterBody := "package demo\n\n// " + strings.Repeat("S", 3000) + "\nfunc Starter() int { return 1 }\n"
	if err := os.WriteFile(filepath.Join(dir, "starter.go"), []byte(starterBody), 0o644); err != nil {
		t.Fatal(err)
	}
	extraBody := "package demo\n\n// " + strings.Repeat("E", 3000) + "\nfunc Extra() int { return 2 }\n"
	if err := os.WriteFile(filepath.Join(dir, "extra.go"), []byte(extraBody), 0o644); err != nil {
		t.Fatal(err)
	}

	var respHistory []string
	srv := newScriptedServer(t, func(reqNum int, _ *http.Request, body GenerateRequest) (int, any) {
		if reqNum > 1 {
			last := body.Contents[len(body.Contents)-1]
			raw, _ := json.Marshal(last)
			respHistory = append(respHistory, string(raw))
		}
		switch reqNum {
		case 1:
			// Turn 1: redundantly read Turn-0 inlined starter.go -> should dedup!
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "read_files",
						Args: mustRaw(t, map[string]any{"paths": []string{"./starter.go"}}),
					},
				}}}}},
			}
		case 2:
			// Turn 2: sliced read of starter.go must still return actual requested lines!
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "read_files",
						Args: mustRaw(t, map[string]any{"paths": []string{"starter.go"}, "start_line": 1, "end_line": 1}),
					},
				}}}}},
			}
		case 3:
			// Turn 3: modify starter.go externally on disk (via run_cmd) so hash changes.
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "run_cmd",
						Args: mustRaw(t, map[string]string{"cmd": "printf '\\n// modified\\n' >> starter.go"}),
					},
				}}}}},
			}
		case 4:
			// Turn 4: read modified starter.go -> cache miss -> full updated content!
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "read_files",
						Args: mustRaw(t, map[string]any{"paths": []string{"starter.go"}}),
					},
				}}}}},
			}
		case 5:
			// Turn 5: read starter.go again while unchanged -> dedup against Turn 4!
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "read_files",
						Args: mustRaw(t, map[string]any{"paths": []string{"starter.go"}}),
					},
				}}}}},
			}
		case 6:
			// Turn 6: pad context with large run_cmd output so Turn 4's read_files gets pruned!
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "run_cmd",
						Args: mustRaw(t, map[string]string{"cmd": "head -c 5000 /dev/zero | tr '\\0' 'Z'"}),
					},
				}}}}},
			}
		case 7:
			// Turn 7 (KeepRecentTurns=1): before Turn 7, pruneContents prunes Turn 4's read_files!
			// Re-reading starter.go must now return FULL content even though 7-4=3 <= 6!
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "read_files",
						Args: mustRaw(t, map[string]any{"paths": []string{"starter.go"}}),
					},
				}}}}},
			}
		case 8:
			// Turn 8: patch starter.go -> clears cache -> next read must return full content!
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "patch_file",
						Args: mustRaw(t, map[string]string{"path": "starter.go", "old_str": "return 1", "new_str": "return 99"}),
					},
				}}}}},
			}
		case 9:
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "read_files",
						Args: mustRaw(t, map[string]any{"paths": []string{"starter.go"}}),
					},
				}}}}},
			}
		case 10:
			// Turn 10: extra.go was last seen at Turn 0 (10 - 0 > 6) -> window expired -> full content!
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "read_files",
						Args: mustRaw(t, map[string]any{"paths": []string{"extra.go"}}),
					},
				}}}}},
			}
		default:
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "done",
						Args: mustRaw(t, map[string]string{"summary": "ok"}),
					},
				}}}}},
			}
		}
	})

	client, err := NewClient(ClientConfig{BaseURL: srv.URL, RetryBaseDelay: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ag, err := New(Config{
		Client:          client,
		WorkDir:         dir,
		MaxContextChars: 9000,
		KeepRecentTurns: 1,
		MaxTurns:        15,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Simulate orchestrator-style fenced starter files already inlined in prompt.
	prompt := "Implement demo.\n\nExisting starter files in /workspace:\n- /workspace/extra.go\n- /workspace/starter.go\n\nStarter file contents (all inlined below):\n\n### /workspace/extra.go\n```go\n" + extraBody + "```\n\n### /workspace/starter.go\n```go\n" + starterBody + "```"
	if _, err := ag.Run(context.Background(), prompt); err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	if len(respHistory) < 10 {
		t.Fatalf("expected >=10 tool response turns, got %d", len(respHistory))
	}
	// Turn 1 response (index 0): deduped against Turn 0!
	if !strings.Contains(respHistory[0], "[unchanged since turn 0; exact content already in context above]") {
		t.Fatalf("Turn 1 read_files should dedup against Turn 0, got: %s", respHistory[0])
	}
	// Turn 2 response (index 1): sliced read returns actual line 1!
	if !strings.Contains(respHistory[1], "package demo") || strings.Contains(respHistory[1], "unchanged since") {
		t.Fatalf("Turn 2 sliced read should return line 1, got: %s", respHistory[1])
	}
	// Turn 4 response (index 3): modified file returns full content!
	if !strings.Contains(respHistory[3], "// modified") || strings.Contains(respHistory[3], "unchanged since") {
		t.Fatalf("Turn 4 read after modification should return full content, got: %s", respHistory[3])
	}
	// Turn 5 response (index 4): unchanged re-read dedups against Turn 4!
	if !strings.Contains(respHistory[4], "[unchanged since turn 4; exact content already in context above]") {
		t.Fatalf("Turn 5 read_files should dedup against Turn 4, got: %s", respHistory[4])
	}
	// Turn 7 response (index 6): Turn 4 was pruned, so Turn 7 MUST return full content!
	if !strings.Contains(respHistory[6], "// modified") || strings.Contains(respHistory[6], "unchanged since") {
		t.Fatalf("Turn 7 read after Turn 4 pruning must return full content, got: %s", respHistory[6])
	}
	// Turn 9 response (index 8): after patch_file on Turn 8, must return full patched content!
	if !strings.Contains(respHistory[8], "return 99") || strings.Contains(respHistory[8], "unchanged since") {
		t.Fatalf("Turn 9 read after patch_file must return full content, got: %s", respHistory[8])
	}
	// Turn 10 response (index 9): extra.go was > 6 turns old -> returns full content!
	if !strings.Contains(respHistory[9], "func Extra()") || strings.Contains(respHistory[9], "unchanged since") {
		t.Fatalf("Turn 10 read after >6 turn window must return full content, got: %s", respHistory[9])
	}
}

func TestCompactGoTestOutput(t *testing.T) {
	t.Run("strips verbose passing blocks while preserving FAIL, DATA RACE, panic, and summaries", func(t *testing.T) {
		var sb strings.Builder
		for i := 1; i <= 40; i++ {
			sb.WriteString("=== RUN   TestPass" + strconv.Itoa(i) + "\n")
			sb.WriteString("=== RUN   TestPass" + strconv.Itoa(i) + "/sub1\n")
			sb.WriteString("    verbose_test.go:12: " + strings.Repeat("noise ", 30) + "\n")
			sb.WriteString("--- PASS: TestPass" + strconv.Itoa(i) + " (0.01s)\n")
			sb.WriteString("    --- PASS: TestPass" + strconv.Itoa(i) + "/sub1 (0.01s)\n")
		}
		sb.WriteString("=== RUN   TestBrokenRace\n")
		sb.WriteString("==================\n")
		sb.WriteString("WARNING: DATA RACE\n")
		sb.WriteString("Write at 0x00c00001a0b0 by goroutine 9:\n")
		sb.WriteString("  example.com/pkg.(*Store).Set()\n")
		sb.WriteString("      /workspace/store.go:42 +0x55\n")
		sb.WriteString("Previous read at 0x00c00001a0b0 by goroutine 8:\n")
		sb.WriteString("  example.com/pkg.(*Store).Get()\n")
		sb.WriteString("      /workspace/store.go:29 +0x31\n")
		sb.WriteString("==================\n")
		sb.WriteString("    store_test.go:88: expected 42, got 0\n")
		sb.WriteString("--- FAIL: TestBrokenRace (0.02s)\n")
		for i := 41; i <= 80; i++ {
			sb.WriteString("=== RUN   TestPass" + strconv.Itoa(i) + "\n")
			sb.WriteString("    verbose_test.go:20: " + strings.Repeat("morenoise ", 25) + "\n")
			sb.WriteString("--- PASS: TestPass" + strconv.Itoa(i) + " (0.01s)\n")
		}
		sb.WriteString("=== RUN   TestPanicCase\n")
		sb.WriteString("panic: runtime error: invalid memory address\n")
		sb.WriteString("goroutine 15 [running]:\n")
		sb.WriteString("example.com/pkg.Crash()\n")
		sb.WriteString("FAIL\texample.com/pkg\t0.421s\n")
		sb.WriteString("FAIL\n")

		raw := sb.String()
		if len(raw) <= maxCmdOutBytes {
			t.Fatalf("expected raw test log > %d bytes, got %d", maxCmdOutBytes, len(raw))
		}
		compacted := compactGoTestOutput(raw)
		if len(compacted) >= len(raw)/3 {
			t.Fatalf("expected >=67%% compaction, raw=%d compacted=%d", len(raw), len(compacted))
		}
		if !strings.Contains(compacted, "omitted 80 passing test(s)") {
			t.Fatalf("missing omitted count summary:\n%s", compacted)
		}
		for _, want := range []string{
			"WARNING: DATA RACE",
			"/workspace/store.go:42",
			"store_test.go:88: expected 42, got 0",
			"--- FAIL: TestBrokenRace",
			"panic: runtime error: invalid memory address",
			"FAIL\texample.com/pkg\t0.421s",
		} {
			if !strings.Contains(compacted, want) {
				t.Errorf("compacted output lost critical diagnostic %q:\n%s", want, compacted)
			}
		}
		for _, unwanted := range []string{"TestPass1", "TestPass40", "TestPass80", "morenoise"} {
			if strings.Contains(compacted, unwanted) {
				t.Errorf("compacted output still contains passing noise %q", unwanted)
			}
		}
	})

	t.Run("preserves DATA RACE even when emitted during a passing test", func(t *testing.T) {
		raw := strings.Join([]string{
			"=== RUN   TestClean",
			"    clean_test.go:1: " + strings.Repeat("ok ", 80),
			"--- PASS: TestClean (0.01s)",
			"=== RUN   TestRacyPass",
			"==================",
			"WARNING: DATA RACE",
			"Write at 0x1234 by goroutine 5:",
			"==================",
			"--- PASS: TestRacyPass (0.01s)",
			"FAIL\texample.com/pkg\t0.05s",
		}, "\n")
		compacted := compactGoTestOutput(raw)
		if !strings.Contains(compacted, "WARNING: DATA RACE") || !strings.Contains(compacted, "Write at 0x1234") {
			t.Fatalf("DATA RACE inside passing test was stripped:\n%s", compacted)
		}
		if strings.Contains(compacted, "TestClean") {
			t.Fatalf("TestClean should have been stripped:\n%s", compacted)
		}
	})

	t.Run("preserves compiler errors verbatim", func(t *testing.T) {
		raw := "# example.com/pkg [example.com/pkg.test]\n./engine.go:19:2: undefined: Foo\nFAIL\texample.com/pkg [build failed]\n"
		if got := compactGoTestOutput(raw); got != raw {
			t.Fatalf("compiler error output was altered:\ngot:  %q\nwant: %q", got, raw)
		}
	})

	t.Run("run_cmd compacts failing go test >4KB before 12KB head/tail cap", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/compactdemo\n\ngo 1.22\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		var testSrc strings.Builder
		testSrc.WriteString("package compactdemo\n\nimport (\n\t\"strings\"\n\t\"testing\"\n)\n\n")
		for i := 1; i <= 30; i++ {
			testSrc.WriteString("func TestPassA" + strconv.Itoa(i) + "(t *testing.T) { t.Log(strings.Repeat(\"a\", 300)) }\n")
		}
		testSrc.WriteString("func TestMiddleFailure(t *testing.T) { t.Fatalf(\"CRITICAL_MIDDLE_FAILURE_MARKER\") }\n")
		for i := 1; i <= 30; i++ {
			testSrc.WriteString("func TestPassB" + strconv.Itoa(i) + "(t *testing.T) { t.Log(strings.Repeat(\"b\", 300)) }\n")
		}
		if err := os.WriteFile(filepath.Join(dir, "demo_test.go"), []byte(testSrc.String()), 0o644); err != nil {
			t.Fatal(err)
		}

		tb, err := newToolbox(dir, 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		out := tb.runCmd(context.Background(), mustRaw(t, map[string]string{
			"cmd": "GOTOOLCHAIN=local go test -v ./...",
		}))
		if out.cmdSuccess || out.exitCode == 0 {
			t.Fatalf("expected failing go test, got %+v", out)
		}
		// Without compaction, ~20KB of passing tests before+after would push
		// CRITICAL_MIDDLE_FAILURE_MARKER into the truncated middle of the 12KB cap!
		if !strings.Contains(out.output, "CRITICAL_MIDDLE_FAILURE_MARKER") {
			t.Fatalf("middle failure marker was truncated out:\n%s", out.output)
		}
		if !strings.Contains(out.output, "omitted 60 passing test(s)") {
			t.Fatalf("expected 60 passing tests omitted, got:\n%s", out.output)
		}
		if strings.Contains(out.output, "...[truncated") {
			t.Fatalf("expected compacted output to fit under 12KB without head/tail truncation, len=%d", len(out.output))
		}
	})
}

func TestPruneContentsSupersededWritesAndSynthetic15TurnSavings(t *testing.T) {
	t.Run("collapses superseded older write_files while keeping latest write, receipts, and board footers", func(t *testing.T) {
		oldBody := "package p\n// v1 " + strings.Repeat("A", 3000) + "\n"
		midBody := "package p\n// v2 " + strings.Repeat("B", 3000) + "\n"
		latestBody := "package p\n// v3 " + strings.Repeat("C", 3000) + "\n"
		untouchedBody := "package p\n// keep " + strings.Repeat("K", 3000) + "\n"
		boardFooter := "[LIVE SWARM BOARD UPDATES]\n- [#1 finding from w2]: keep lock order"

		contents := []Content{
			{Role: "user", Parts: []Part{{Text: "INITIAL PROMPT"}}},
			// Turn 1: writes a.go (v1) + keep.go
			{Role: "model", Parts: []Part{{
				ThoughtSignature: "sig-t1",
				FunctionCall: &FunctionCall{
					Name: "write_files",
					Args: mustRaw(t, map[string]any{
						"files": []map[string]string{
							{"path": "a.go", "content": oldBody},
							{"path": "keep.go", "content": untouchedBody},
						},
					}),
				},
			}}},
			{Role: "user", Parts: []Part{{FunctionResponse: &FunctionResponse{
				Name: "write_files",
				Response: map[string]any{
					"files": map[string]any{
						"a.go":    map[string]any{"ok": true, "bytes": len(oldBody)},
						"keep.go": map[string]any{"ok": true, "bytes": len(untouchedBody)},
					},
					"swarm_board_updates": boardFooter,
				},
			}}}},
			// Turn 2: overwrites a.go (v2) + big run_cmd with board footer
			{Role: "model", Parts: []Part{
				{FunctionCall: &FunctionCall{
					Name: "write_files",
					Args: mustRaw(t, map[string]any{
						"files": []map[string]string{{"path": "./a.go", "content": midBody}},
					}),
				}},
				{FunctionCall: &FunctionCall{Name: "run_cmd", Args: mustRaw(t, map[string]string{"cmd": "go test"})}},
			}},
			{Role: "user", Parts: []Part{
				{FunctionResponse: &FunctionResponse{
					Name: "write_files",
					Response: map[string]any{
						"files": map[string]any{"./a.go": map[string]any{"ok": true, "bytes": len(midBody)}},
					},
				}},
				{FunctionResponse: &FunctionResponse{
					Name: "run_cmd",
					Response: map[string]any{
						"exit_code":           1,
						"output":              strings.Repeat("log ", 1000),
						"swarm_board_updates": boardFooter,
					},
				}},
			}},
			// Turn 3 (recent with keepRecentTurns=1): overwrites a.go (v3)
			{Role: "model", Parts: []Part{{FunctionCall: &FunctionCall{
				Name: "write_files",
				Args: mustRaw(t, map[string]any{
					"files": []map[string]string{{"path": "a.go", "content": latestBody}},
				}),
			}}}},
			{Role: "user", Parts: []Part{{FunctionResponse: &FunctionResponse{
				Name: "write_files",
				Response: map[string]any{
					"files": map[string]any{"a.go": map[string]any{"ok": true, "bytes": len(latestBody)}},
				},
			}}}},
		}

		pruneContents(contents, 8000, 1)

		// Turn 1: a.go collapsed to superseded marker pointing to turn 3; keep.go & ThoughtSignature preserved!
		if contents[1].Parts[0].ThoughtSignature != "sig-t1" {
			t.Fatalf("ThoughtSignature lost on Turn 1 write_files")
		}
		var t1Parsed writeFilesArgs
		if err := json.Unmarshal(contents[1].Parts[0].FunctionCall.Args, &t1Parsed); err != nil {
			t.Fatalf("unmarshal Turn 1 args: %v", err)
		}
		if len(t1Parsed.Files) != 2 {
			t.Fatalf("Turn 1 files len = %d, want 2", len(t1Parsed.Files))
		}
		if t1Parsed.Files[0].Content != "[superseded by newer write in turn 3]" {
			t.Fatalf("expected Turn 1 a.go collapsed, got: %q", t1Parsed.Files[0].Content)
		}
		if t1Parsed.Files[1].Content != untouchedBody {
			t.Fatalf("Turn 1 non-superseded keep.go was unexpectedly modified: len=%d want=%d", len(t1Parsed.Files[1].Content), len(untouchedBody))
		}
		// Turn 2: a.go also collapsed to superseded marker; run_cmd pruned while keeping board footer!
		var t2Parsed writeFilesArgs
		if err := json.Unmarshal(contents[3].Parts[0].FunctionCall.Args, &t2Parsed); err != nil {
			t.Fatalf("unmarshal Turn 2 args: %v", err)
		}
		if len(t2Parsed.Files) != 1 || t2Parsed.Files[0].Content != "[superseded by newer write in turn 3]" {
			t.Fatalf("expected Turn 2 a.go collapsed, got: %+v", t2Parsed.Files)
		}
		t2Resp, _ := json.Marshal(contents[4].Parts[1].FunctionResponse.Response)
		if !strings.Contains(string(t2Resp), "[LIVE SWARM BOARD UPDATES]") {
			t.Fatalf("board footer lost on Turn 2 run_cmd: %s", t2Resp)
		}
		// Turn 3 (latest): full content preserved!
		var t3Parsed writeFilesArgs
		if err := json.Unmarshal(contents[5].Parts[0].FunctionCall.Args, &t3Parsed); err != nil {
			t.Fatalf("unmarshal Turn 3 args: %v", err)
		}
		if len(t3Parsed.Files) != 1 || t3Parsed.Files[0].Content != latestBody {
			t.Fatalf("Turn 3 latest a.go content was unexpectedly modified")
		}
		// Receipts in Turn 1/2/3 preserved intact.
		t1Receipt, _ := json.Marshal(contents[2].Parts[0].FunctionResponse.Response)
		if !strings.Contains(string(t1Receipt), `"ok":true`) || !strings.Contains(string(t1Receipt), "[LIVE SWARM BOARD UPDATES]") {
			t.Fatalf("Turn 1 receipt damaged: %s", t1Receipt)
		}
	})

	t.Run("synthetic 15-turn multi-edit session measures >40pct cumulative context char reduction", func(t *testing.T) {
		dir := t.TempDir()
		starterEngine := "package synth\n\n// " + strings.Repeat("E", 9500) + "\nfunc Run() int { return 0 }\n"
		starterTypes := "package synth\n\n// " + strings.Repeat("T", 4500) + "\ntype Config struct{ N int }\n"
		if err := os.WriteFile(filepath.Join(dir, "engine.go"), []byte(starterEngine), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "types.go"), []byte(starterTypes), 0o644); err != nil {
			t.Fatal(err)
		}

		makeVersion := func(ver int) string {
			return "package synth\n\n// version " + strconv.Itoa(ver) + " " + strings.Repeat("V", 9500) + "\nfunc Run() int { return " + strconv.Itoa(ver) + " }\n"
		}

		// Run actual 15-turn Agent loop with H16 optimizations (DefaultMaxContextChars=72000,
		// KeepRecentTurns=4, SHA-256 read_files dedup, superseded write_files collapse).
		var (
			h16CumChars   int
			h16FinalChars int
			h16MaxChars   int
		)
		srv := newScriptedServer(t, func(reqNum int, _ *http.Request, body GenerateRequest) (int, any) {
			raw, _ := json.Marshal(body.Contents)
			n := len(raw)
			h16CumChars += n
			h16FinalChars = n
			if n > h16MaxChars {
				h16MaxChars = n
			}

			switch reqNum {
			case 1:
				// Redundant read of inlined starter files.
				return http.StatusOK, GenerateResponse{Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{Name: "read_files", Args: mustRaw(t, map[string]any{"paths": []string{"engine.go", "types.go"}})},
				}}}}}}
			case 2, 4, 6, 8, 10, 12, 13, 14:
				// 8 full overwrites of ~9.5KB engine.go across the 15-turn run.
				return http.StatusOK, GenerateResponse{Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{Name: "write_files", Args: mustRaw(t, map[string]any{
						"files": []map[string]string{{"path": "engine.go", "content": makeVersion(reqNum)}},
					})},
				}}}}}}
			case 3, 5, 9:
				// Repeated reads of unchanged engine.go + types.go.
				return http.StatusOK, GenerateResponse{Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{Name: "read_files", Args: mustRaw(t, map[string]any{"paths": []string{"engine.go", "types.go"}})},
				}}}}}}
			case 7, 11:
				// Verbose test output (~8KB).
				return http.StatusOK, GenerateResponse{Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{Name: "run_cmd", Args: mustRaw(t, map[string]string{"cmd": "head -c 8000 /dev/zero | tr '\\0' 'L'"})},
				}}}}}}
			default:
				return http.StatusOK, GenerateResponse{Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{Name: "done", Args: mustRaw(t, map[string]string{"summary": "converged"})},
				}}}}}}
			}
		})

		client, err := NewClient(ClientConfig{BaseURL: srv.URL, RetryBaseDelay: time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		ag, err := New(Config{
			Client:   client,
			WorkDir:  dir,
			MaxTurns: 20,
		})
		if err != nil {
			t.Fatal(err)
		}
		res, err := ag.Run(context.Background(), "Implement synth engine.")
		if err != nil {
			t.Fatalf("H16 synthetic run failed: %v", err)
		}
		if res.Turns != 15 {
			t.Fatalf("turns = %d, want 15", res.Turns)
		}

		// Simulate identical 15-turn baseline (pre-H16: 120K cap, no read_files dedup,
		// no superseded write_files collapse) to measure exact char/token delta.
		tbBase, err := newToolbox(dir, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(dir, "engine.go"), []byte(starterEngine), 0o644)
		basePrompt := "Implement synth engine.\n\n" + formatInlineStarterFiles(tbBase)
		baseContents := []Content{{Role: "user", Parts: []Part{{Text: basePrompt}}}}
		var (
			baseCumChars   int
			baseFinalChars int
		)
		curEngine := starterEngine
		for turn := 1; turn <= 15; turn++ {
			// Pre-H16 pruning: 120,000 char cap, only read_files/run_cmd responses pruned.
			if cutoff := len(baseContents) - 8; cutoff > 1 {
				sizes := make([]int, len(baseContents))
				total := 0
				for i := range baseContents {
					b, _ := json.Marshal(baseContents[i])
					sizes[i] = len(b)
					total += len(b)
				}
				for i := 1; i < cutoff && total > 120000; i++ {
					if baseContents[i].Role != "user" {
						continue
					}
					for j := range baseContents[i].Parts {
						fr := baseContents[i].Parts[j].FunctionResponse
						if fr == nil || (fr.Name != "read_files" && fr.Name != "run_cmd") {
							continue
						}
						b, _ := json.Marshal(fr.Response)
						if len(b) > minPruneResponseBytes {
							fr.Response = map[string]any{"pruned": "[pruned]"}
						}
					}
					b, _ := json.Marshal(baseContents[i])
					total -= sizes[i] - len(b)
					sizes[i] = len(b)
				}
			}
			raw, _ := json.Marshal(baseContents)
			baseCumChars += len(raw)
			baseFinalChars = len(raw)

			switch turn {
			case 1, 3, 5, 9:
				baseContents = append(baseContents,
					Content{Role: "model", Parts: []Part{{FunctionCall: &FunctionCall{Name: "read_files", Args: mustRaw(t, map[string]any{"paths": []string{"engine.go", "types.go"}})}}}},
					Content{Role: "user", Parts: []Part{{FunctionResponse: &FunctionResponse{Name: "read_files", Response: map[string]any{
						"files": map[string]any{
							"engine.go": map[string]any{"content": curEngine, "bytes": len(curEngine)},
							"types.go":  map[string]any{"content": starterTypes, "bytes": len(starterTypes)},
						},
					}}}}},
				)
			case 2, 4, 6, 8, 10, 12, 13, 14:
				curEngine = makeVersion(turn)
				baseContents = append(baseContents,
					Content{Role: "model", Parts: []Part{{FunctionCall: &FunctionCall{Name: "write_files", Args: mustRaw(t, map[string]any{
						"files": []map[string]string{{"path": "engine.go", "content": curEngine}},
					})}}}},
					Content{Role: "user", Parts: []Part{{FunctionResponse: &FunctionResponse{Name: "write_files", Response: map[string]any{
						"files": map[string]any{"engine.go": map[string]any{"ok": true, "bytes": len(curEngine)}},
					}}}}},
				)
			case 7, 11:
				baseContents = append(baseContents,
					Content{Role: "model", Parts: []Part{{FunctionCall: &FunctionCall{Name: "run_cmd", Args: mustRaw(t, map[string]string{"cmd": "head -c 8000 /dev/zero | tr '\\0' 'L'"})}}}},
					Content{Role: "user", Parts: []Part{{FunctionResponse: &FunctionResponse{Name: "run_cmd", Response: map[string]any{
						"exit_code": 0, "output": strings.Repeat("L", 8000),
					}}}}},
				)
			}
		}

		cumReductionPct := 100.0 * float64(baseCumChars-h16CumChars) / float64(baseCumChars)
		finalReductionPct := 100.0 * float64(baseFinalChars-h16FinalChars) / float64(baseFinalChars)
		t.Logf("15-turn synthetic benchmark: cumulative chars %d -> %d (-%.1f%%, ~%d -> ~%d prompt tokens); final-turn chars %d -> %d (-%.1f%%); H16 peak=%d",
			baseCumChars, h16CumChars, cumReductionPct, baseCumChars/4, h16CumChars/4, baseFinalChars, h16FinalChars, finalReductionPct, h16MaxChars)

		if cumReductionPct < 35.0 {
			t.Fatalf("cumulative char reduction = %.1f%%, want >= 35%% (base=%d h16=%d)", cumReductionPct, baseCumChars, h16CumChars)
		}
		if finalReductionPct < 40.0 {
			t.Fatalf("final-turn char reduction = %.1f%%, want >= 40%% (base=%d h16=%d)", finalReductionPct, baseFinalChars, h16FinalChars)
		}
	})
}

func TestLiveOracleInjectionReadOnlyTamperAndPathTraversal(t *testing.T) {
	const boardToken = "oracle-secret-token"

	oracleContent := "package demo\n\nimport \"testing\"\n\n// SENTINEL_ORACLE_BODY_DO_NOT_DUMP_INLINE\n" +
		strings.Repeat("// padding line for realistic 4KB oracle test file\n", 80) +
		"func TestSpec_Contract(t *testing.T) { if Value() != 42 { t.Fatal(\"bad\") } }\n"
	oracleSHA := sha256Hex([]byte(oracleContent))

	var (
		mu      sync.Mutex
		nextSeq int64
		entries []boardEntry
	)
	addArtifact := func(from string, body string, meta map[string]string) {
		mu.Lock()
		defer mu.Unlock()
		nextSeq++
		entries = append(entries, boardEntry{
			Seq:      nextSeq,
			Kind:     "artifact",
			From:     from,
			To:       "@all",
			Body:     body,
			Metadata: meta,
		})
	}
	addArtifact("w-test-spec", oracleContent, map[string]string{
		"oracle_file":   "swarm_contract_spec_test.go",
		"oracle_sha256": oracleSHA,
	})
	// Invalid path traversal and corrupted checksum entries MUST be rejected.
	addArtifact("evil", "package evil\n", map[string]string{"oracle_file": "../evil_test.go"})
	addArtifact("evil", "package evil\n", map[string]string{"oracle_file": "sub/swarm_contract_spec_test.go"})
	addArtifact("evil", "package evil\n", map[string]string{"oracle_file": "swarm_contract_../evil_test.go"})
	addArtifact("w-test-chaos", "package demo\n", map[string]string{
		"oracle_file":   "swarm_contract_chaos_test.go",
		"oracle_sha256": "0000000000000000000000000000000000000000000000000000000000000000",
	})

	boardSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+boardToken {
			http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
			return
		}
		sinceSeq, _ := strconv.ParseInt(r.URL.Query().Get("since_seq"), 10, 64)
		mu.Lock()
		var out []boardEntry
		for _, e := range entries {
			if e.Seq > sinceSeq {
				out = append(out, e)
			}
		}
		mu.Unlock()
		if out == nil {
			out = []boardEntry{}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	}))
	t.Cleanup(boardSrv.Close)

	parentDir := t.TempDir()
	workDir := filepath.Join(parentDir, "workspace")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatal(err)
	}

	var (
		turn2Banner       string
		writeFilesResp    map[string]any
		patchFileResp     map[string]any
		readOracleResp    map[string]any
		turn3BoardUpdates string
	)

	geminiSrv := newScriptedServer(t, func(reqNum int, _ *http.Request, body GenerateRequest) (int, any) {
		switch reqNum {
		case 1:
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "run_cmd",
						Args: mustRaw(t, map[string]string{"cmd": "echo build"}),
					},
				}}}}},
			}
		case 2:
			last := body.Contents[len(body.Contents)-1]
			if m, ok := last.Parts[0].FunctionResponse.Response.(map[string]any); ok {
				if s, ok := m["swarm_board_updates"].(string); ok {
					turn2Banner = s
				}
			}
			// Attempt to overwrite via write_files (direct + ./alias) and weaken via patch_file,
			// while also writing a legitimate production file impl.go.
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{
					{FunctionCall: &FunctionCall{
						Name: "write_files",
						Args: mustRaw(t, map[string]any{
							"files": []map[string]string{
								{"path": "impl.go", "content": "package demo\nfunc Value() int { return 42 }\n"},
								{"path": "swarm_contract_spec_test.go", "content": "package demo\n// tampered\n"},
								{"path": "./swarm_contract_spec_test.go", "content": "package demo\n// tampered alias\n"},
							},
						}),
					}},
					{FunctionCall: &FunctionCall{
						Name: "patch_file",
						Args: mustRaw(t, map[string]string{
							"path":    "swarm_contract_spec_test.go",
							"old_str": "Value() != 42",
							"new_str": "false",
						}),
					}},
					{FunctionCall: &FunctionCall{
						Name: "read_files",
						Args: mustRaw(t, map[string]any{"paths": []string{"swarm_contract_spec_test.go"}}),
					}},
				}}}},
			}
		case 3:
			last := body.Contents[len(body.Contents)-1]
			for _, p := range last.Parts {
				if p.FunctionResponse == nil {
					continue
				}
				m, _ := p.FunctionResponse.Response.(map[string]any)
				switch p.FunctionResponse.Name {
				case "write_files":
					writeFilesResp = m
				case "patch_file":
					patchFileResp = m
				case "read_files":
					readOracleResp = m
				}
				if s, ok := m["swarm_board_updates"].(string); ok {
					turn3BoardUpdates = s
				}
			}
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{
						Name: "done",
						Args: mustRaw(t, map[string]string{"summary": "implemented"}),
					},
				}}}}},
			}
		default:
			t.Fatalf("unexpected Gemini request %d", reqNum)
			return http.StatusInternalServerError, "unexpected"
		}
	})

	client, err := NewClient(ClientConfig{BaseURL: geminiSrv.URL, RetryBaseDelay: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := New(Config{
		Client:     client,
		WorkDir:    workDir,
		BoardURL:   boardSrv.URL,
		BoardToken: boardToken,
		WorkerID:   "b1",
	})
	if err != nil {
		t.Fatal(err)
	}

	res, err := agent.Run(context.Background(), "implement Value() == 42")
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if res.Summary != "implemented" {
		t.Fatalf("Summary = %q, want implemented", res.Summary)
	}

	// 1. Verify crisp banner was injected and full Go body was NOT dumped inline.
	wantBanner := `[LIVE ORACLE INJECTED: swarm_contract_spec_test.go (read-only) written to /workspace. Run "go test -race -timeout 15s ./..." against it and fix all failures before calling done.]`
	if turn2Banner != wantBanner {
		t.Fatalf("turn2Banner = %q, want %q", turn2Banner, wantBanner)
	}
	if strings.Contains(turn2Banner, "SENTINEL_ORACLE_BODY_DO_NOT_DUMP_INLINE") {
		t.Fatalf("live oracle body must not be dumped inline into board footer: %q", turn2Banner)
	}
	if turn3BoardUpdates != "" {
		t.Fatalf("expected no duplicate oracle banner on turn 3, got %q", turn3BoardUpdates)
	}

	// 2. Verify swarm_contract_spec_test.go is on disk with 0444 permissions and untouched content.
	oraclePath := filepath.Join(workDir, "swarm_contract_spec_test.go")
	info, err := os.Stat(oraclePath)
	if err != nil {
		t.Fatalf("expected injected oracle on disk: %v", err)
	}
	if info.Mode().Perm() != 0o444 {
		t.Fatalf("oracle mode = %o, want 0444", info.Mode().Perm())
	}
	gotBytes, err := os.ReadFile(oraclePath)
	if err != nil || string(gotBytes) != oracleContent {
		t.Fatalf("oracle content tampered or unreadable: err=%v len=%d", err, len(gotBytes))
	}

	// 3. Verify path traversal and mismatched-SHA artifacts were rejected.
	for _, rejected := range []string{
		filepath.Join(parentDir, "evil_test.go"),
		filepath.Join(workDir, "sub", "swarm_contract_spec_test.go"),
		filepath.Join(workDir, "swarm_contract_chaos_test.go"),
	} {
		if _, err := os.Stat(rejected); !os.IsNotExist(err) {
			t.Fatalf("rejected oracle path %s unexpectedly exists (err=%v)", rejected, err)
		}
	}

	// 4. Verify write_files and patch_file rejected read-only oracle tampering,
	// while normal impl.go write and read_files on the oracle succeeded.
	filesMap, _ := writeFilesResp["files"].(map[string]any)
	implRes, _ := filesMap["impl.go"].(map[string]any)
	if okVal, _ := implRes["ok"].(bool); !okVal {
		t.Fatalf("expected impl.go write to succeed, got %+v", implRes)
	}
	for _, roKey := range []string{"swarm_contract_spec_test.go", "./swarm_contract_spec_test.go"} {
		roRes, _ := filesMap[roKey].(map[string]any)
		errStr, _ := roRes["error"].(string)
		if !strings.Contains(errStr, "read-only") {
			t.Fatalf("expected write_files(%q) read-only error, got %+v", roKey, roRes)
		}
	}
	if errStr, _ := patchFileResp["error"].(string); !strings.Contains(errStr, "read-only") {
		t.Fatalf("expected patch_file read-only error, got %+v", patchFileResp)
	}
	readMap, _ := readOracleResp["files"].(map[string]any)
	readEntry, _ := readMap["swarm_contract_spec_test.go"].(map[string]any)
	if content, _ := readEntry["content"].(string); !strings.Contains(content, "TestSpec_Contract") {
		t.Fatalf("expected read_files on read-only oracle to succeed, got %+v", readEntry)
	}

	// 5. Verify DisableLiveOracle suppresses board oracle injection while STILL refusing edits to swarm_contract*_test.go.
	t.Run("DisableLiveOracle skips board injection yet keeps contract tests read-only", func(t *testing.T) {
		integDir := t.TempDir()
		existing := "package demo\n// canonical integrator copy\n"
		if err := os.WriteFile(filepath.Join(integDir, "swarm_contract_spec_test.go"), []byte(existing), 0o644); err != nil {
			t.Fatal(err)
		}
		var patchErr string
		integSrv := newScriptedServer(t, func(reqNum int, _ *http.Request, body GenerateRequest) (int, any) {
			switch reqNum {
			case 1:
				return http.StatusOK, GenerateResponse{
					Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
						FunctionCall: &FunctionCall{Name: "run_cmd", Args: mustRaw(t, map[string]string{"cmd": "echo integ"})},
					}}}}},
				}
			case 2:
				return http.StatusOK, GenerateResponse{
					Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
						FunctionCall: &FunctionCall{
							Name: "patch_file",
							Args: mustRaw(t, map[string]string{
								"path":    "swarm_contract_spec_test.go",
								"old_str": "canonical integrator copy",
								"new_str": "tampered by integrator",
							}),
						},
					}}}}},
				}
			default:
				last := body.Contents[len(body.Contents)-1]
				if m, ok := last.Parts[0].FunctionResponse.Response.(map[string]any); ok {
					patchErr, _ = m["error"].(string)
				}
				return http.StatusOK, GenerateResponse{
					Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
						FunctionCall: &FunctionCall{Name: "done", Args: mustRaw(t, map[string]string{"summary": "ok"})},
					}}}}},
				}
			}
		})
		ic, err := NewClient(ClientConfig{BaseURL: integSrv.URL, RetryBaseDelay: time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		ia, err := New(Config{
			Client:            ic,
			WorkDir:           integDir,
			BoardURL:          boardSrv.URL,
			BoardToken:        boardToken,
			WorkerID:          "synth-r2",
			DisableLiveOracle: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ia.Run(context.Background(), "repair"); err != nil {
			t.Fatalf("integrator Run: %v", err)
		}
		if !strings.Contains(patchErr, "refused to modify read-only oracle test file") {
			t.Fatalf("expected integrator patch_file on swarm_contract_spec_test.go to be refused even when DisableLiveOracle=true, got err=%q", patchErr)
		}
		got, err := os.ReadFile(filepath.Join(integDir, "swarm_contract_spec_test.go"))
		if err != nil || string(got) != existing {
			t.Fatalf("expected canonical oracle test file untouched (neither overwritten by board nor patched by integrator): err=%v content=%q", err, string(got))
		}
	})
}
