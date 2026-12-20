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
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestH29PerTurnMaxDurationFallbackTrigger(t *testing.T) {
	t.Run("default MaxTurnDuration is 120s only when FallbackModels configured", func(t *testing.T) {
		cNoFB, err := NewClient(ClientConfig{
			Model: "gemini-3-flash-preview",
		})
		if err != nil {
			t.Fatal(err)
		}
		if cNoFB.cfg.MaxTurnDuration != 0 {
			t.Fatalf("single-model MaxTurnDuration = %v, want 0 (disabled)", cNoFB.cfg.MaxTurnDuration)
		}

		cWithFB, err := NewClient(ClientConfig{
			Model:          "gemini-4-carbon",
			FallbackModels: []string{"gemini-3-flash-preview"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if cWithFB.cfg.MaxTurnDuration != DefaultMaxTurnDuration {
			t.Fatalf("fallback-enabled MaxTurnDuration = %v, want %v", cWithFB.cfg.MaxTurnDuration, DefaultMaxTurnDuration)
		}
	})

	t.Run("slow-trickling SSE exceeding MaxTurnDuration under ChunkTimeout triggers sticky fallback", func(t *testing.T) {
		var (
			mu          sync.Mutex
			reqPaths    []string
			carbonCalls int
			flashCalls  int
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			var gr GenerateRequest
			_ = json.Unmarshal(raw, &gr)

			mu.Lock()
			reqPaths = append(reqPaths, r.URL.Path)
			isCarbon := strings.Contains(r.URL.Path, "gemini-4-carbon")
			if isCarbon {
				carbonCalls++
			} else {
				flashCalls++
			}
			cCall := carbonCalls
			mu.Unlock()

			if isCarbon {
				if cCall == 1 {
					// Turn 1 succeeds on primary with ThoughtSignature so we verify stripping on fallback.
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(GenerateResponse{
						Candidates: []Candidate{{
							Content: Content{
								Role: "model",
								Parts: []Part{
									{Text: "carbon thought", Thought: true, ThoughtSignature: "sig-carbon-t1"},
									{Text: "turn 1 ok", ThoughtSignature: "sig-carbon-text"},
								},
							},
							FinishReason: "STOP",
						}},
					})
					return
				}
				// Turn 2 trickles SSE thought chunks every 25ms (well under ChunkTimeout=150ms)
				// for 2s total — exceeding MaxTurnDuration=120ms without hitting ChunkTimeout.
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
					case <-time.After(25 * time.Millisecond):
					}
				}
				return
			}

			// Fallback model must NOT receive primary model Thought/ThoughtSignature.
			for _, c := range gr.Contents {
				for _, p := range c.Parts {
					if p.Thought || strings.Contains(p.ThoughtSignature, "carbon") {
						w.WriteHeader(http.StatusBadRequest)
						_, _ = w.Write([]byte(`{"error":{"code":400,"message":"foreign thought signature"}}`))
						return
					}
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(GenerateResponse{
				Candidates: []Candidate{{
					Content: Content{
						Role:  "model",
						Parts: []Part{{Text: "recovered on flash"}},
					},
					FinishReason: "STOP",
				}},
			})
		}))
		defer srv.Close()

		var logBuf bytes.Buffer
		client, err := NewClient(ClientConfig{
			BaseURL:          srv.URL,
			Model:            "gemini-4-carbon",
			FallbackModels:   []string{"gemini-3-flash-preview"},
			ThinkingLevel:    "LOW",
			Timeout:          5 * time.Second,
			FirstByteTimeout: 200 * time.Millisecond,
			ChunkTimeout:     150 * time.Millisecond,
			MaxTurnDuration:  120 * time.Millisecond,
			RetryBaseDelay:   time.Millisecond,
			Log:              &logBuf,
		})
		if err != nil {
			t.Fatal(err)
		}

		parentCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Turn 1 succeeds on gemini-4-carbon.
		contents := []Content{{Role: "user", Parts: []Part{{Text: "turn 1"}}}}
		resp1, err := client.Generate(parentCtx, "sys", contents, nil)
		if err != nil {
			t.Fatalf("turn 1 failed: %v", err)
		}
		contents = append(contents, resp1.Candidates[0].Content)
		contents = append(contents, Content{Role: "user", Parts: []Part{{Text: "turn 2"}}})

		// Turn 2 trickles past MaxTurnDuration=120ms -> immediate sticky fallback to flash!
		start := time.Now()
		resp2, err := client.Generate(parentCtx, "sys", contents, nil)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("turn 2 should recover via fallback, got err: %v\nlogs:\n%s", err, logBuf.String())
		}
		if elapsed >= 2*time.Second {
			t.Fatalf("turn 2 took %s, expected fast MaxTurnDuration fallback", elapsed)
		}
		if got := resp2.Candidates[0].Content.Parts[0].Text; got != "recovered on flash" {
			t.Fatalf("turn 2 text = %q, want %q", got, "recovered on flash")
		}
		if client.ActiveModel() != "gemini-3-flash-preview" {
			t.Fatalf("ActiveModel = %q, want gemini-3-flash-preview", client.ActiveModel())
		}
		if !strings.Contains(logBuf.String(), "[fastagent] fallback from=gemini-4-carbon to=gemini-3-flash-preview reason=turn_duration_timeout") {
			t.Fatalf("expected turn_duration_timeout fallback log, got:\n%s", logBuf.String())
		}

		// Turn 3 remains sticky on gemini-3-flash-preview without touching gemini-4-carbon.
		contents = append(contents, resp2.Candidates[0].Content)
		contents = append(contents, Content{Role: "user", Parts: []Part{{Text: "turn 3"}}})
		if _, err := client.Generate(parentCtx, "sys", contents, nil); err != nil {
			t.Fatalf("turn 3 sticky fallback failed: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		if carbonCalls != 2 || flashCalls != 2 {
			t.Fatalf("calls = (carbon=%d, flash=%d), want (2, 2); paths=%v", carbonCalls, flashCalls, reqPaths)
		}
	})

	t.Run("parent context expiry does not trigger fallback", func(t *testing.T) {
		var flashCalls int
		var mu sync.Mutex
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.URL.Path, "gemini-3-flash-preview") {
				mu.Lock()
				flashCalls++
				mu.Unlock()
			}
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		defer srv.Close()
		defer close(release)

		client, err := NewClient(ClientConfig{
			BaseURL:          srv.URL,
			Model:            "gemini-4-carbon",
			FallbackModels:   []string{"gemini-3-flash-preview"},
			Timeout:          5 * time.Second,
			FirstByteTimeout: 2 * time.Second,
			ChunkTimeout:     2 * time.Second,
			MaxTurnDuration:  2 * time.Second,
			RetryBaseDelay:   time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
		defer cancel()
		_, err = client.Generate(ctx, "sys", []Content{{Role: "user", Parts: []Part{{Text: "hi"}}}}, nil)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected parent context DeadlineExceeded, got %v", err)
		}
		mu.Lock()
		gotFlash := flashCalls
		mu.Unlock()
		if gotFlash != 0 {
			t.Fatalf("expected 0 fallback calls when parent ctx expired, got %d", gotFlash)
		}
	})
}
