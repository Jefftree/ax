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
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestH27TestWriterSystemPromptAndLocalizedSkip(t *testing.T) {
	for _, want := range []string{
		"go test -c -o /dev/null ./...",
		"NEVER run `go test ./...`",
		"t.Errorf",
		"t.Fatalf",
	} {
		if !strings.Contains(TestWriterSystemPrompt, want) {
			t.Fatalf("TestWriterSystemPrompt missing %q:\n%s", want, TestWriterSystemPrompt)
		}
	}

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "secret.go"), []byte("package p\nconst Secret = \"must-not-auto-inline\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var firstPrompt string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req GenerateRequest
		_ = json.Unmarshal(body, &req)
		if firstPrompt == "" && len(req.Contents) > 0 && len(req.Contents[0].Parts) > 0 {
			firstPrompt = req.Contents[0].Parts[0].Text
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(GenerateResponse{
			Candidates: []Candidate{{
				Content: Content{
					Role: "model",
					Parts: []Part{{
						FunctionCall: &FunctionCall{
							Name: "done",
							Args: json.RawMessage(`{"summary":"ok"}`),
						},
					}},
				},
				FinishReason: "STOP",
			}},
		})
	}))
	defer srv.Close()

	client, err := NewClient(ClientConfig{
		BaseURL:          srv.URL,
		Model:            "gemini-3-flash-preview",
		DisableStreaming: true,
		Log:              io.Discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := New(Config{
		Client:  client,
		WorkDir: dir,
		Log:     io.Discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	localizedPrompt := "Fix bug.\n\nExisting starter files in /workspace:\n- /workspace/secret.go (48 bytes)\n"
	if _, err := agent.Run(context.Background(), localizedPrompt); err != nil {
		t.Fatalf("Agent.Run: %v", err)
	}
	if strings.Contains(firstPrompt, "must-not-auto-inline") {
		t.Fatalf("fastagent re-inlined repo despite Existing starter files header:\n%s", firstPrompt)
	}
}

func TestH27MonotonicBestCheckpointRestore(t *testing.T) {
	initTestRepo := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		files := map[string]string{
			"go.mod": "module example.com/ckpt\n\ngo 1.22\n",
			"calc.go": `package ckpt

func A() int { return 0 }
func B() int { return 0 }
`,
		}
		for name, content := range files {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}

	oracleSpec := `package ckpt

import "testing"

func TestSpec_A(t *testing.T) {
	if A() != 1 {
		t.Fatalf("A() = %d, want 1", A())
	}
}

func TestSpec_B(t *testing.T) {
	if B() != 2 {
		t.Fatalf("B() = %d, want 2", B())
	}
}
`

	t.Run("restores best compiling checkpoint on broken final tree while never modifying 0444 oracle", func(t *testing.T) {
		dir := initTestRepo(t)
		var turn atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			n := turn.Add(1)
			var fc *FunctionCall
			switch n {
			case 1:
				fc = &FunctionCall{
					Name: "write_files",
					Args: mustJSON(t, map[string]any{
						"files": []map[string]string{{
							"path":    "calc.go",
							"content": "package ckpt\n\nfunc A() int { return 1 }\nfunc B() int { return 2 }\n",
						}},
					}),
				}
			case 2:
				fc = &FunctionCall{
					Name: "run_cmd",
					Args: mustJSON(t, map[string]any{"cmd": "GOTOOLCHAIN=local go test -v ./..."}),
				}
			case 3:
				// Introduce unused var compile error AND an extra broken file, then finish.
				fc = &FunctionCall{
					Name: "write_files",
					Args: mustJSON(t, map[string]any{
						"files": []map[string]string{
							{
								"path":    "calc.go",
								"content": "package ckpt\n\nfunc A() int { unused := 1; return 1 }\nfunc B() int { return 2 }\n",
							},
							{
								"path":    "broken_extra.go",
								"content": "package ckpt\nfunc Broken() { undefinedSym() }\n",
							},
						},
					}),
				}
			default:
				fc = &FunctionCall{
					Name: "done",
					Args: json.RawMessage(`{"summary":"done with accidental compile error"}`),
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(GenerateResponse{
				Candidates: []Candidate{{
					Content:      Content{Role: "model", Parts: []Part{{FunctionCall: fc}}},
					FinishReason: "STOP",
				}},
			})
		}))
		defer srv.Close()

		var logBuf bytes.Buffer
		client, err := NewClient(ClientConfig{
			BaseURL:          srv.URL,
			Model:            "gemini-3-flash-preview",
			DisableStreaming: true,
			Log:              &logBuf,
		})
		if err != nil {
			t.Fatal(err)
		}
		agent, err := New(Config{
			Client:  client,
			WorkDir: dir,
			Log:     &logBuf,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Install 0444 read-only live oracle file prior to run (simulating hot-injected oracle).
		if _, err := agent.tools.installReadOnlyOracle("swarm_contract_spec_test.go", oracleSpec); err != nil {
			t.Fatal(err)
		}
		// Keep read-only status across Run() by installing an additional 0444 file on disk directly
		// (Run resets in-memory map, and restore must also honor 0444 mode bits!).
		if err := os.Chmod(filepath.Join(dir, "swarm_contract_spec_test.go"), 0o444); err != nil {
			t.Fatal(err)
		}

		if _, err := agent.Run(context.Background(), "Fix calc.go"); err != nil {
			t.Fatalf("Agent.Run: %v", err)
		}

		calcData, err := os.ReadFile(filepath.Join(dir, "calc.go"))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(calcData), "unused") || !strings.Contains(string(calcData), "return 2") {
			t.Fatalf("expected calc.go restored to compiling snapshot, got:\n%s", string(calcData))
		}
		if _, err := os.Stat(filepath.Join(dir, "broken_extra.go")); !os.IsNotExist(err) {
			t.Fatalf("expected broken_extra.go created after checkpoint to be removed, err=%v", err)
		}
		oracleData, err := os.ReadFile(filepath.Join(dir, "swarm_contract_spec_test.go"))
		if err != nil || string(oracleData) != oracleSpec {
			t.Fatalf("0444 read-only oracle file must NEVER be modified or deleted: err=%v", err)
		}
		if info, err := os.Stat(filepath.Join(dir, "swarm_contract_spec_test.go")); err != nil || info.Mode().Perm() != 0o444 {
			t.Fatalf("expected 0444 oracle mode preserved, err=%v mode=%v", err, info.Mode().Perm())
		}
		if !strings.Contains(logBuf.String(), "[fastagent] restored best compiling checkpoint (pass=2 fail=0)") {
			t.Fatalf("missing checkpoint restore log:\n%s", logBuf.String())
		}
	})

	t.Run("restores higher-pass checkpoint on max-turns exit after test regression", func(t *testing.T) {
		dir := initTestRepo(t)
		// Write a regular test file so go test runs real assertions.
		if err := os.WriteFile(filepath.Join(dir, "swarm_contract_spec_test.go"), []byte(oracleSpec), 0o444); err != nil {
			t.Fatal(err)
		}
		var turn atomic.Int32
		var agentRef *Agent
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			n := turn.Add(1)
			var fc *FunctionCall
			switch n {
			case 1:
				fc = &FunctionCall{
					Name: "write_files",
					Args: mustJSON(t, map[string]any{
						"files": []map[string]string{{
							"path":    "calc.go",
							"content": "package ckpt\n\nfunc A() int { return 1 }\nfunc B() int { return 2 }\n",
						}},
					}),
				}
			case 2:
				fc = &FunctionCall{
					Name: "run_cmd",
					Args: mustJSON(t, map[string]any{"cmd": "GOTOOLCHAIN=local go test -v ./..."}),
				}
			case 3:
				// Inject a second 0444 live oracle AFTER the best checkpoint was captured!
				_, _ = agentRef.tools.installReadOnlyOracle("swarm_contract_chaos_test.go", "package ckpt\nimport \"testing\"\nfunc TestChaos_Noop(t *testing.T) { if A() != 1 { t.Fatal(\"A\") } }\n")
				// Regress B() to fail while still compiling.
				fc = &FunctionCall{
					Name: "write_files",
					Args: mustJSON(t, map[string]any{
						"files": []map[string]string{{
							"path":    "calc.go",
							"content": "package ckpt\n\nfunc A() int { return 1 }\nfunc B() int { return 999 }\n",
						}},
					}),
				}
			default:
				fc = &FunctionCall{
					Name: "run_cmd",
					Args: mustJSON(t, map[string]any{"cmd": "GOTOOLCHAIN=local go test -v ./..."}),
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(GenerateResponse{
				Candidates: []Candidate{{
					Content:      Content{Role: "model", Parts: []Part{{FunctionCall: fc}}},
					FinishReason: "STOP",
				}},
			})
		}))
		defer srv.Close()

		var logBuf bytes.Buffer
		client, err := NewClient(ClientConfig{
			BaseURL:          srv.URL,
			Model:            "gemini-3-flash-preview",
			DisableStreaming: true,
			Log:              &logBuf,
		})
		if err != nil {
			t.Fatal(err)
		}
		agent, err := New(Config{
			Client:   client,
			WorkDir:  dir,
			MaxTurns: 4,
			Log:      &logBuf,
		})
		if err != nil {
			t.Fatal(err)
		}
		agentRef = agent

		_, runErr := agent.Run(context.Background(), "Fix calc.go")
		if runErr == nil || !strings.Contains(runErr.Error(), "max turns") {
			t.Fatalf("expected max turns error, got %v", runErr)
		}
		calcData, err := os.ReadFile(filepath.Join(dir, "calc.go"))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(calcData), "return 2") || strings.Contains(string(calcData), "999") {
			t.Fatalf("expected calc.go restored to 2/2 checkpoint after regression, got:\n%s", string(calcData))
		}
		// Post-checkpoint 0444 live oracle must still exist untouched!
		if _, err := os.Stat(filepath.Join(dir, "swarm_contract_chaos_test.go")); err != nil {
			t.Fatalf("post-checkpoint read-only oracle was wrongly removed: %v", err)
		}
		if !strings.Contains(logBuf.String(), "[fastagent] restored best compiling checkpoint (pass=2 fail=0)") {
			t.Fatalf("missing checkpoint restore log:\n%s", logBuf.String())
		}
	})
}

func TestH27FallbackModelsChainAndThoughtStripping(t *testing.T) {
	t.Run("2 consecutive 503s switch model, strip prior Thought/ThoughtSignature, and stay sticky", func(t *testing.T) {
		type seenReq struct {
			path string
			body GenerateRequest
		}
		var (
			mu          sync.Mutex
			reqs        []seenReq
			carbonCount int
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			var gr GenerateRequest
			_ = json.Unmarshal(raw, &gr)
			mu.Lock()
			reqs = append(reqs, seenReq{path: r.URL.Path, body: gr})
			isCarbon := strings.Contains(r.URL.Path, "gemini-4-carbon")
			if isCarbon {
				carbonCount++
			}
			cCount := carbonCount
			mu.Unlock()

			if isCarbon {
				if cCount == 1 {
					// Turn 1 succeeds on primary with Thought + ThoughtSignature.
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(GenerateResponse{
						Candidates: []Candidate{{
							Content: Content{
								Role: "model",
								Parts: []Part{
									{Text: "deep primary thought", Thought: true, ThoughtSignature: "sig-carbon-thought"},
									{Text: "hello from carbon", ThoughtSignature: "sig-carbon-text"},
								},
							},
							FinishReason: "STOP",
						}},
					})
					return
				}
				// Turn 2 gets 2 consecutive 503s on primary!
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"code":503,"message":"overloaded"}}`))
				return
			}

			// Fallback model (gemini-3-flash-preview) rejects any foreign carbon ThoughtSignature with 400!
			for _, c := range gr.Contents {
				for _, p := range c.Parts {
					if p.Thought || strings.Contains(p.ThoughtSignature, "carbon") {
						w.WriteHeader(http.StatusBadRequest)
						_, _ = w.Write([]byte(`{"error":{"code":400,"message":"thought signature belongs to a different model"}}`))
						return
					}
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(GenerateResponse{
				Candidates: []Candidate{{
					Content: Content{
						Role: "model",
						Parts: []Part{
							{Text: "fallback reply", ThoughtSignature: "sig-flash-own"},
						},
					},
					FinishReason: "STOP",
				}},
			})
		}))
		defer srv.Close()

		var logBuf bytes.Buffer
		client, err := NewClient(ClientConfig{
			BaseURL:            srv.URL,
			Model:              "gemini-4-carbon",
			FallbackModels:     []string{"gemini-3-flash-preview"},
			ThinkingLevel:      "LOW",
			DisableStreaming:   true,
			RetryBaseDelay:     time.Millisecond,
			RateLimitBaseDelay: time.Millisecond,
			Log:                &logBuf,
		})
		if err != nil {
			t.Fatal(err)
		}

		// Turn 1 on gemini-4-carbon.
		contents := []Content{{Role: "user", Parts: []Part{{Text: "turn 1"}}}}
		resp1, err := client.Generate(context.Background(), "sys", contents, nil)
		if err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		contents = append(contents, resp1.Candidates[0].Content)
		contents = append(contents, Content{Role: "user", Parts: []Part{{Text: "turn 2"}}})

		// Turn 2: 2x 503 on gemini-4-carbon -> switches to gemini-3-flash-preview and succeeds!
		resp2, err := client.Generate(context.Background(), "sys", contents, nil)
		if err != nil {
			t.Fatalf("turn 2 fallback failed: %v", err)
		}
		if client.ActiveModel() != "gemini-3-flash-preview" {
			t.Fatalf("ActiveModel = %q, want gemini-3-flash-preview", client.ActiveModel())
		}
		if !strings.Contains(logBuf.String(), "[fastagent] fallback from=gemini-4-carbon to=gemini-3-flash-preview reason=http_503") {
			t.Fatalf("missing fallback log:\n%s", logBuf.String())
		}

		// Turn 3: sticky on gemini-3-flash-preview; strips turn 1 carbon thought/sig while preserving turn 2 flash own sig!
		contents = append(contents, resp2.Candidates[0].Content)
		contents = append(contents, Content{Role: "user", Parts: []Part{{Text: "turn 3"}}})
		if _, err := client.Generate(context.Background(), "sys", contents, nil); err != nil {
			t.Fatalf("turn 3 sticky fallback failed: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		// Expected requests: T1 carbon (200), T2 carbon #1 (503), T2 carbon #2 (503), T2 flash (200), T3 flash (200).
		if len(reqs) != 5 {
			t.Fatalf("expected 5 HTTP requests, got %d", len(reqs))
		}
		if !strings.Contains(reqs[4].path, "gemini-3-flash-preview") {
			t.Fatalf("turn 3 should stay sticky on fallback, got path %q", reqs[4].path)
		}
		// Verify Turn 3 preserved fallback model's own ThoughtSignature in turn 2 model content (index 3).
		if got := reqs[4].body.Contents[3].Parts[0].ThoughtSignature; got != "sig-flash-own" {
			t.Fatalf("expected fallback's own ThoughtSignature preserved on turn 3, got %q", got)
		}
		// Verify caller's original contents slice was NOT mutated.
		if !contents[1].Parts[0].Thought || contents[1].Parts[1].ThoughtSignature != "sig-carbon-text" {
			t.Fatal("stripThoughtParts must not mutate caller's contents slice")
		}
	})

	t.Run("1 first-byte idle timeout switches immediately and adapts ThinkingConfig for non-v3 fallback", func(t *testing.T) {
		var (
			mu          sync.Mutex
			fallbackReq GenerateRequest
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			if strings.Contains(r.URL.Path, "gemini-4-carbon") {
				// Stall past FirstByteTimeout (50ms).
				select {
				case <-r.Context().Done():
					return
				case <-time.After(2 * time.Second):
					return
				}
			}
			var gr GenerateRequest
			_ = json.Unmarshal(raw, &gr)
			mu.Lock()
			fallbackReq = gr
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(GenerateResponse{
				Candidates: []Candidate{{
					Content:      Content{Role: "model", Parts: []Part{{Text: "ok"}}},
					FinishReason: "STOP",
				}},
			})
		}))
		defer srv.Close()

		var logBuf bytes.Buffer
		client, err := NewClient(ClientConfig{
			BaseURL:          srv.URL,
			Model:            "gemini-4-carbon",
			FallbackModels:   []string{"gemini-2.5-flash"},
			ThinkingLevel:    "LOW",
			FirstByteTimeout: 50 * time.Millisecond,
			ChunkTimeout:     50 * time.Millisecond,
			RetryBaseDelay:   time.Millisecond,
			Log:              &logBuf,
		})
		if err != nil {
			t.Fatal(err)
		}
		contents := []Content{
			{Role: "user", Parts: []Part{{Text: "hi"}}},
			{Role: "model", Parts: []Part{{Text: "thinking", Thought: true}, {Text: "ans", ThoughtSignature: "old-sig"}}},
			{Role: "user", Parts: []Part{{Text: "next"}}},
		}
		if _, err := client.Generate(context.Background(), "sys", contents, nil); err != nil {
			t.Fatalf("timeout fallback failed: %v", err)
		}
		if !strings.Contains(logBuf.String(), "[fastagent] fallback from=gemini-4-carbon to=gemini-2.5-flash reason=first_byte_timeout") {
			t.Fatalf("missing timeout fallback log:\n%s", logBuf.String())
		}
		mu.Lock()
		defer mu.Unlock()
		// gemini-2.5-flash does not support thinkingLevel; must map LOW -> ThinkingBudget=2048.
		tc := fallbackReq.GenerationConfig.ThinkingConfig
		if tc == nil || tc.ThinkingLevel != "" || tc.ThinkingBudget == nil || *tc.ThinkingBudget != 2048 {
			t.Fatalf("expected rebuilt ThinkingConfig with ThinkingBudget=2048 for gemini-2.5-flash, got %+v", tc)
		}
		// Prior Thought/ThoughtSignature stripped.
		for _, p := range fallbackReq.Contents[1].Parts {
			if p.Thought || p.ThoughtSignature != "" {
				t.Fatalf("expected prior thought/signature stripped on fallback, got %+v", p)
			}
		}
	})

	t.Run("FirstByteTimeout defaults to 60s for LOW/MINIMAL and 90s otherwise; MaxTimeoutRetries capped at 1", func(t *testing.T) {
		cLow, err := NewClient(ClientConfig{Model: "gemini-3-flash-preview", ThinkingLevel: "LOW", MaxTimeoutRetries: 5})
		if err != nil {
			t.Fatal(err)
		}
		if cLow.cfg.FirstByteTimeout != 60*time.Second || cLow.maxTimeoutRetries != 1 {
			t.Fatalf("LOW client = (fb=%s maxTO=%d), want (60s, 1)", cLow.cfg.FirstByteTimeout, cLow.maxTimeoutRetries)
		}

		cMin, err := NewClient(ClientConfig{Model: "gemini-3-flash-preview", ThinkingLevel: "minimal"})
		if err != nil {
			t.Fatal(err)
		}
		if cMin.cfg.FirstByteTimeout != 60*time.Second {
			t.Fatalf("MINIMAL client FirstByteTimeout = %s, want 60s", cMin.cfg.FirstByteTimeout)
		}

		cMed, err := NewClient(ClientConfig{Model: "gemini-3-flash-preview", ThinkingLevel: "MEDIUM"})
		if err != nil {
			t.Fatal(err)
		}
		if cMed.cfg.FirstByteTimeout != 90*time.Second {
			t.Fatalf("MEDIUM client FirstByteTimeout = %s, want 90s", cMed.cfg.FirstByteTimeout)
		}
	})
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
