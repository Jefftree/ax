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
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func validateStrictGemini3Request(gr GenerateRequest, forbiddenSigSubstring string) (int, string) {
	if len(gr.Contents) == 0 {
		return http.StatusBadRequest, `{"error":{"code":400,"message":"contents must not be empty","status":"INVALID_ARGUMENT"}}`
	}
	prevRole := ""
	for i, c := range gr.Contents {
		role := normalizeContentRole(c.Role)
		if prevRole != "" && role == prevRole {
			return http.StatusBadRequest, fmt.Sprintf(`{"error":{"code":400,"message":"non-alternating roles at index %d (%s followed by %s)","status":"INVALID_ARGUMENT"}}`, i, prevRole, role)
		}
		prevRole = role
		for j, p := range c.Parts {
			if p.Thought {
				return http.StatusBadRequest, fmt.Sprintf(`{"error":{"code":400,"message":"unexpected thought part at [%d][%d]","status":"INVALID_ARGUMENT"}}`, i, j)
			}
			if forbiddenSigSubstring != "" && strings.Contains(p.ThoughtSignature, forbiddenSigSubstring) {
				return http.StatusBadRequest, fmt.Sprintf(`{"error":{"code":400,"message":"foreign thought_signature at [%d][%d]","status":"INVALID_ARGUMENT"}}`, i, j)
			}
			if p.FunctionCall != nil && strings.TrimSpace(p.ThoughtSignature) == "" {
				return http.StatusBadRequest, fmt.Sprintf(`{"error":{"code":400,"message":"Function call is missing a thought_signature in functionCall parts. Additional data, function call %q, position %d.","status":"INVALID_ARGUMENT"}}`, p.FunctionCall.Name, i)
			}
		}
	}
	if prevRole != "user" {
		return http.StatusBadRequest, fmt.Sprintf(`{"error":{"code":400,"message":"contents must end with user role, got %s","status":"INVALID_ARGUMENT"}}`, prevRole)
	}
	return http.StatusOK, ""
}

func TestH31FallbackSanitizesFunctionCallsForStrictGemini3(t *testing.T) {
	for _, tc := range []struct {
		name           string
		triggerTimeout bool
		wantReason     string
	}{
		{
			name:           "2x 503 on Turn 3 with prior functionCall/functionResponse history",
			triggerTimeout: false,
			wantReason:     "http_503",
		},
		{
			name:           "turn_duration_timeout on Turn 3 with prior functionCall/functionResponse history",
			triggerTimeout: true,
			wantReason:     "turn_duration_timeout",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu            sync.Mutex
				proCalls      int
				flashCalls    int
				flashRequests []GenerateRequest
			)

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _ := io.ReadAll(r.Body)
				var gr GenerateRequest
				_ = json.Unmarshal(raw, &gr)

				mu.Lock()
				isPro := strings.Contains(r.URL.Path, "gemini-pro-latest")
				if isPro {
					proCalls++
				} else {
					flashCalls++
					flashRequests = append(flashRequests, gr)
				}
				pCall := proCalls
				fCall := flashCalls
				mu.Unlock()

				if isPro {
					switch pCall {
					case 1:
						w.Header().Set("Content-Type", "application/json")
						_ = json.NewEncoder(w).Encode(GenerateResponse{
							Candidates: []Candidate{{
								Content: Content{
									Role: "model",
									Parts: []Part{
										{Text: "pro thinking turn 1", Thought: true, ThoughtSignature: "sig-pro-thought-1"},
										{
											FunctionCall: &FunctionCall{
												Name: "read_files",
												Args: json.RawMessage(`{"paths":["mvcc.go"]}`),
											},
											ThoughtSignature: "sig-pro-fc-1",
										},
									},
								},
								FinishReason: "STOP",
							}},
						})
						return
					case 2:
						w.Header().Set("Content-Type", "application/json")
						_ = json.NewEncoder(w).Encode(GenerateResponse{
							Candidates: []Candidate{{
								Content: Content{
									Role: "model",
									Parts: []Part{
										{Text: "pro thinking turn 2", Thought: true, ThoughtSignature: "sig-pro-thought-2"},
										{
											FunctionCall: &FunctionCall{
												Name: "patch_file",
												Args: json.RawMessage(`{"path":"mvcc.go","old_str":"a","new_str":"b"}`),
											},
											ThoughtSignature: "sig-pro-fc-2",
										},
									},
								},
								FinishReason: "STOP",
							}},
						})
						return
					default:
						if tc.triggerTimeout {
							w.Header().Set("Content-Type", "text/event-stream")
							flusher, ok := w.(http.Flusher)
							if !ok {
								http.Error(w, "no flusher", http.StatusInternalServerError)
								return
							}
							for i := 0; i < 80; i++ {
								select {
								case <-r.Context().Done():
									return
								default:
								}
								_, _ = fmt.Fprintf(w, "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"tick %d \",\"thought\":true}]}}]}\n\n", i)
								flusher.Flush()
								select {
								case <-r.Context().Done():
									return
								case <-time.After(20 * time.Millisecond):
								}
							}
							return
						}
						w.WriteHeader(http.StatusServiceUnavailable)
						_, _ = w.Write([]byte(`{"error":{"code":503,"message":"overloaded"}}`))
						return
					}
				}

				// Strict Gemini 3 validation on fallback requests.
				if status, errBody := validateStrictGemini3Request(gr, "sig-pro"); status != http.StatusOK {
					w.WriteHeader(status)
					_, _ = w.Write([]byte(errBody))
					return
				}

				w.Header().Set("Content-Type", "application/json")
				if fCall == 1 {
					// Fallback Turn 3 returns its own signed functionCall.
					_ = json.NewEncoder(w).Encode(GenerateResponse{
						Candidates: []Candidate{{
							Content: Content{
								Role: "model",
								Parts: []Part{{
									FunctionCall: &FunctionCall{
										Name: "run_cmd",
										Args: json.RawMessage(`{"cmd":"go test ./..."}`),
									},
									ThoughtSignature: "sig-flash-fc-3",
								}},
							},
							FinishReason: "STOP",
						}},
					})
					return
				}
				// Fallback Turn 4 returns final done response.
				_ = json.NewEncoder(w).Encode(GenerateResponse{
					Candidates: []Candidate{{
						Content: Content{
							Role:  "model",
							Parts: []Part{{Text: "all green on flash"}},
						},
						FinishReason: "STOP",
					}},
				})
			}))
			defer srv.Close()

			var logBuf bytes.Buffer
			clientCfg := ClientConfig{
				BaseURL:            srv.URL,
				Model:              "gemini-pro-latest",
				FallbackModels:     []string{"gemini-3-flash-preview"},
				ThinkingLevel:      "LOW",
				Timeout:            5 * time.Second,
				FirstByteTimeout:   200 * time.Millisecond,
				ChunkTimeout:       150 * time.Millisecond,
				RetryBaseDelay:     time.Millisecond,
				RateLimitBaseDelay: time.Millisecond,
				Log:                &logBuf,
			}
			if tc.triggerTimeout {
				clientCfg.MaxTurnDuration = 100 * time.Millisecond
			}
			client, err := NewClient(clientCfg)
			if err != nil {
				t.Fatal(err)
			}

			origPrompt := "Fix MVCC conflict detection in mvcc.go verbatim prompt"
			contents := []Content{{Role: "user", Parts: []Part{{Text: origPrompt}}}}

			// Turn 1: primary issues read_files functionCall.
			resp1, err := client.Generate(context.Background(), "sys", contents, nil)
			if err != nil {
				t.Fatalf("turn 1: %v", err)
			}
			contents = append(contents, resp1.Candidates[0].Content)
			contents = append(contents, Content{
				Role: "user",
				Parts: []Part{{
					FunctionResponse: &FunctionResponse{
						Name:     "read_files",
						Response: map[string]any{"files": map[string]any{"mvcc.go": map[string]any{"content": "package mvcc\n" + strings.Repeat("x", 3500)}}},
					},
				}},
			})

			// Turn 2: primary issues patch_file functionCall.
			resp2, err := client.Generate(context.Background(), "sys", contents, nil)
			if err != nil {
				t.Fatalf("turn 2: %v", err)
			}
			contents = append(contents, resp2.Candidates[0].Content)
			contents = append(contents, Content{
				Role: "user",
				Parts: []Part{{
					FunctionResponse: &FunctionResponse{
						Name:     "patch_file",
						Response: map[string]any{"ok": true, "path": "mvcc.go"},
					},
				}},
			})

			// Turn 3: primary fails (2x 503 or turn_duration_timeout) -> fallback to gemini-3-flash-preview.
			resp3, err := client.Generate(context.Background(), "sys", contents, nil)
			if err != nil {
				t.Fatalf("turn 3 fallback failed: %v\nlogs:\n%s", err, logBuf.String())
			}
			if client.ActiveModel() != "gemini-3-flash-preview" {
				t.Fatalf("ActiveModel = %q, want gemini-3-flash-preview", client.ActiveModel())
			}
			wantLog := fmt.Sprintf("[fastagent] fallback from=gemini-pro-latest to=gemini-3-flash-preview reason=%s", tc.wantReason)
			if !strings.Contains(logBuf.String(), wantLog) {
				t.Fatalf("missing fallback log %q:\n%s", wantLog, logBuf.String())
			}

			// Turn 4: sticky on gemini-3-flash-preview with its own signed functionCall + functionResponse.
			contents = append(contents, resp3.Candidates[0].Content)
			contents = append(contents, Content{
				Role: "user",
				Parts: []Part{{
					FunctionResponse: &FunctionResponse{
						Name:     "run_cmd",
						Response: map[string]any{"exit_code": 0, "output": "PASS"},
					},
				}},
			})
			resp4, err := client.Generate(context.Background(), "sys", contents, nil)
			if err != nil {
				t.Fatalf("turn 4 sticky fallback failed: %v", err)
			}
			if got := resp4.Candidates[0].Content.Parts[0].Text; got != "all green on flash" {
				t.Fatalf("turn 4 text = %q, want %q", got, "all green on flash")
			}

			mu.Lock()
			defer mu.Unlock()
			if len(flashRequests) != 2 {
				t.Fatalf("expected 2 fallback requests, got %d", len(flashRequests))
			}

			// Turn 3 fallback request must preserve Turn-0 verbatim and have ZERO functionCall/functionResponse parts.
			req3 := flashRequests[0]
			if len(req3.Contents) == 0 || len(req3.Contents[0].Parts) == 0 || req3.Contents[0].Parts[0].Text != origPrompt {
				t.Fatalf("Turn-0 prompt not preserved verbatim: %+v", req3.Contents)
			}
			var combinedTurn3 strings.Builder
			for i, c := range req3.Contents {
				for _, p := range c.Parts {
					if p.FunctionCall != nil || p.FunctionResponse != nil {
						t.Fatalf("fallback Turn 3 req[%d] must not contain raw functionCall/functionResponse: %+v", i, p)
					}
					combinedTurn3.WriteString(p.Text)
					combinedTurn3.WriteByte('\n')
				}
			}
			if !strings.Contains(combinedTurn3.String(), "[previous tool calls:") || !strings.Contains(combinedTurn3.String(), "read_files(") {
				t.Fatalf("fallback Turn 3 missing summarized tool calls:\n%s", combinedTurn3.String())
			}
			if !strings.Contains(combinedTurn3.String(), "[previous tool results:") || !strings.Contains(combinedTurn3.String(), "...[truncated]") {
				t.Fatalf("fallback Turn 3 missing capped tool results:\n%s", combinedTurn3.String())
			}

			// Turn 4 sticky request must preserve Turn 3's signed functionCall from gemini-3-flash-preview!
			req4 := flashRequests[1]
			sawSignedFlashFC := false
			for _, c := range req4.Contents {
				for _, p := range c.Parts {
					if p.FunctionCall != nil && p.FunctionCall.Name == "run_cmd" && p.ThoughtSignature == "sig-flash-fc-3" {
						sawSignedFlashFC = true
					}
				}
			}
			if !sawSignedFlashFC {
				t.Fatalf("Turn 4 did not preserve fallback model's own signed functionCall: %+v", req4.Contents)
			}

			// Caller's original contents slice must remain completely untouched.
			if contents[1].Parts[0].Thought != true || contents[1].Parts[1].FunctionCall == nil || contents[1].Parts[1].ThoughtSignature != "sig-pro-fc-1" {
				t.Fatalf("caller's contents[1] was mutated: %+v", contents[1])
			}
			if contents[2].Parts[0].FunctionResponse == nil {
				t.Fatalf("caller's contents[2] was mutated: %+v", contents[2])
			}
		})
	}

	t.Run("sanitizeContentsForFallback merges adjacent same-role turns and always ends on user", func(t *testing.T) {
		in := []Content{
			{Role: "user", Parts: []Part{{Text: "task prompt"}}},
			{Role: "model", Parts: []Part{{Text: "only thought", Thought: true}}},
			{Role: "user", Parts: []Part{{Text: "follow-up nudge"}}},
			{Role: "model", Parts: []Part{{
				FunctionCall:     &FunctionCall{Name: "run_cmd", Args: json.RawMessage(`{"cmd":"go test ./..."}`)},
				ThoughtSignature: "sig-old",
			}}},
		}
		got := sanitizeContentsForFallback(in, len(in))
		if status, msg := validateStrictGemini3Request(GenerateRequest{Contents: got}, "sig-old"); status != http.StatusOK {
			t.Fatalf("sanitized request failed strict validation: %s (got=%+v)", msg, got)
		}
		if got[0].Parts[0].Text != "task prompt" {
			t.Fatalf("Turn-0 not preserved: %+v", got[0])
		}
		if len(in[0].Parts) != 1 {
			t.Fatalf("caller Turn-0 Parts slice was mutated: %+v", in[0].Parts)
		}
		if normalizeContentRole(got[len(got)-1].Role) != "user" {
			t.Fatalf("expected sanitized contents to end on user, got %+v", got[len(got)-1])
		}
	})
}

func TestH31OracleRefusalLogging(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "swarm_contract_chaos_test.go"), []byte("package demo\nfunc TestChaos() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "swarm_contract_spec_test.go"), []byte("package demo\nfunc TestSpec() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "impl.go"), []byte("package demo\nfunc X() int { return 0 }\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	srv := newScriptedServer(t, func(reqNum int, _ *http.Request, _ GenerateRequest) (int, any) {
		switch reqNum {
		case 1:
			// Emit write_files and patch_file in parallel in the same turn to exercise concurrency under -race.
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{
					{
						FunctionCall: &FunctionCall{
							Name: "write_files",
							Args: mustRaw(t, map[string]any{
								"files": []map[string]string{
									{"path": "swarm_contract_chaos_test.go", "content": "package demo\n"},
									{"path": "swarm_contract_spec_test.go", "content": "package demo\n"},
									{"path": "impl.go", "content": "package demo\nfunc X() int { return 1 }\n"},
								},
							}),
						},
					},
					{
						FunctionCall: &FunctionCall{
							Name: "patch_file",
							Args: mustRaw(t, map[string]string{
								"path":    "swarm_contract_chaos_test.go",
								"old_str": "TestChaos",
								"new_str": "TestWeak",
							}),
						},
					},
				}}}},
			}
		default:
			return http.StatusOK, GenerateResponse{
				Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
					FunctionCall: &FunctionCall{Name: "done", Args: mustRaw(t, map[string]string{"summary": "fixed impl.go"})},
				}}}}},
			}
		}
	})

	var logBuf bytes.Buffer
	client, err := NewClient(ClientConfig{BaseURL: srv.URL, RetryBaseDelay: time.Millisecond, Log: &logBuf})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := New(Config{
		Client:            client,
		WorkDir:           dir,
		DisableLiveOracle: true,
		Log:               &logBuf,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := agent.Run(context.Background(), "fix impl.go"); err != nil {
		t.Fatalf("Run: %v", err)
	}

	logs := logBuf.String()
	if got := strings.Count(logs, "[fastagent] oracle_refused=swarm_contract_chaos_test.go"); got != 2 {
		t.Fatalf("expected 2 chaos oracle_refused logs (write_files + patch_file), got %d:\n%s", got, logs)
	}
	if got := strings.Count(logs, "[fastagent] oracle_refused=swarm_contract_spec_test.go"); got != 1 {
		t.Fatalf("expected 1 spec oracle_refused log, got %d:\n%s", got, logs)
	}
	if strings.Contains(logs, "[fastagent] oracle_refused=impl.go") {
		t.Fatalf("impl.go must not trigger oracle_refused:\n%s", logs)
	}
}
