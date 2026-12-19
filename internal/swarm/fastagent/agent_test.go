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
