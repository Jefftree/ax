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

// Package fastagent implements a minimal, zero-external-dependency Go agent
// loop talking directly to the Gemini REST generateContent API.
package fastagent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultBaseURL         = "https://generativelanguage.googleapis.com"
	DefaultModel           = "gemini-2.5-pro"
	DefaultMaxOutputTokens = 65536
	DefaultRequestTimeout  = 120 * time.Second
	defaultMaxHTTPRetries  = 2
	defaultRetryBaseDelay  = 500 * time.Millisecond
	maxRetryDelay          = 15 * time.Second
	maxErrorBodyBytes      = 4096
)

// ClientConfig configures a Gemini REST Client.
type ClientConfig struct {
	BaseURL         string
	APIKey          string
	Model           string
	ThinkingBudget  *int
	ThinkingLevel   string
	MaxOutputTokens int
	Temperature     *float64
	Timeout         time.Duration
	MaxRetries      int
	RetryBaseDelay  time.Duration
	HTTPClient      *http.Client
}

// Client is a lightweight Gemini REST API client for generateContent.
type Client struct {
	cfg        ClientConfig
	httpClient *http.Client
	temp       float64
}

// NewClient creates a Gemini REST client with defaults applied.
func NewClient(cfg ClientConfig) (*Client, error) {
	if strings.TrimSpace(cfg.BaseURL) == "" {
		if env := strings.TrimSpace(os.Getenv("GEMINI_BASE_URL")); env != "" {
			cfg.BaseURL = env
		} else {
			cfg.BaseURL = DefaultBaseURL
		}
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.APIKey == "" {
		cfg.APIKey = os.Getenv("GEMINI_API_KEY")
	}
	if strings.TrimSpace(cfg.Model) == "" {
		cfg.Model = DefaultModel
	}
	if cfg.MaxOutputTokens <= 0 {
		cfg.MaxOutputTokens = DefaultMaxOutputTokens
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultRequestTimeout
	}
	if cfg.MaxRetries < 0 {
		cfg.MaxRetries = 0
	} else if cfg.MaxRetries == 0 {
		cfg.MaxRetries = defaultMaxHTTPRetries
	}
	if cfg.RetryBaseDelay <= 0 {
		cfg.RetryBaseDelay = defaultRetryBaseDelay
	}
	temp := 0.0
	if cfg.Temperature != nil {
		temp = *cfg.Temperature
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{}
	}
	return &Client{
		cfg:        cfg,
		httpClient: hc,
		temp:       temp,
	}, nil
}

// Content represents a single Gemini conversation turn.
type Content struct {
	Role  string `json:"role,omitempty"`
	Parts []Part `json:"parts"`
}

// Part represents a single piece of a Gemini Content message.
type Part struct {
	Text             string            `json:"text,omitempty"`
	Thought          bool              `json:"thought,omitempty"`
	ThoughtSignature string            `json:"thoughtSignature,omitempty"`
	FunctionCall     *FunctionCall     `json:"functionCall,omitempty"`
	FunctionResponse *FunctionResponse `json:"functionResponse,omitempty"`
}

// FunctionCall represents a tool call emitted by the model.
type FunctionCall struct {
	Name string          `json:"name"`
	Args json.RawMessage `json:"args,omitempty"`
}

// FunctionResponse represents the result of a tool call returned to the model.
type FunctionResponse struct {
	Name     string `json:"name"`
	Response any    `json:"response"`
}

// Tool wraps function declarations for Gemini function calling.
type Tool struct {
	FunctionDeclarations []FunctionDeclaration `json:"functionDeclarations"`
}

// FunctionDeclaration describes one callable tool in JSON Schema form.
type FunctionDeclaration struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters,omitempty"`
}

// GenerateRequest is the request payload for models.generateContent.
type GenerateRequest struct {
	SystemInstruction *Content          `json:"systemInstruction,omitempty"`
	Contents          []Content         `json:"contents"`
	Tools             []Tool            `json:"tools,omitempty"`
	GenerationConfig  *GenerationConfig `json:"generationConfig,omitempty"`
}

// GenerationConfig holds sampling and output settings.
type GenerationConfig struct {
	Temperature     *float64        `json:"temperature,omitempty"`
	MaxOutputTokens int             `json:"maxOutputTokens,omitempty"`
	ThinkingConfig  *ThinkingConfig `json:"thinkingConfig,omitempty"`
}

// ThinkingConfig configures Gemini's reasoning token budget or level.
// Gemini 3 models use ThinkingLevel and reject requests specifying both fields.
type ThinkingConfig struct {
	ThinkingBudget *int   `json:"thinkingBudget,omitempty"`
	ThinkingLevel  string `json:"thinkingLevel,omitempty"`
}

// GenerateResponse is the response payload from models.generateContent.
type GenerateResponse struct {
	Candidates    []Candidate    `json:"candidates"`
	UsageMetadata *UsageMetadata `json:"usageMetadata,omitempty"`
	FinishReason  string         `json:"finishReason,omitempty"`
}

// Candidate is a single generated response candidate.
type Candidate struct {
	Content      Content `json:"content"`
	FinishReason string  `json:"finishReason,omitempty"`
}

// UsageMetadata mirrors Gemini's token usage fields.
type UsageMetadata struct {
	PromptTokenCount        int64 `json:"promptTokenCount"`
	CandidatesTokenCount    int64 `json:"candidatesTokenCount"`
	CachedContentTokenCount int64 `json:"cachedContentTokenCount"`
	ThoughtsTokenCount      int64 `json:"thoughtsTokenCount"`
	TotalTokenCount         int64 `json:"totalTokenCount"`
}

// Usage holds aggregated token counts across turns.
type Usage struct {
	PromptTokens  int64 `json:"prompt_tokens"`
	OutputTokens  int64 `json:"output_tokens"`
	CachedTokens  int64 `json:"cached_tokens"`
	ThoughtTokens int64 `json:"thought_tokens"`
	TotalTokens   int64 `json:"total_tokens"`
}

// Add accumulates a response's UsageMetadata into u.
func (u *Usage) Add(m *UsageMetadata) {
	if m == nil {
		return
	}
	u.PromptTokens += m.PromptTokenCount
	u.OutputTokens += m.CandidatesTokenCount
	u.CachedTokens += m.CachedContentTokenCount
	u.ThoughtTokens += m.ThoughtsTokenCount
	total := m.TotalTokenCount
	if total == 0 {
		total = m.PromptTokenCount + m.CandidatesTokenCount + m.ThoughtsTokenCount
	}
	u.TotalTokens += total
}

// Generate sends a generateContent request with retries on transient errors.
func (c *Client) Generate(ctx context.Context, systemPrompt string, contents []Content, tools []Tool) (*GenerateResponse, error) {
	temp := c.temp
	genCfg := &GenerationConfig{
		Temperature:     &temp,
		MaxOutputTokens: c.cfg.MaxOutputTokens,
	}
	if lvl := strings.ToUpper(strings.TrimSpace(c.cfg.ThinkingLevel)); lvl != "" {
		genCfg.ThinkingConfig = &ThinkingConfig{ThinkingLevel: lvl}
	} else if c.cfg.ThinkingBudget != nil {
		b := *c.cfg.ThinkingBudget
		genCfg.ThinkingConfig = &ThinkingConfig{ThinkingBudget: &b}
	}
	reqBody := GenerateRequest{
		Contents:         contents,
		Tools:            tools,
		GenerationConfig: genCfg,
	}
	if systemPrompt != "" {
		reqBody.SystemInstruction = &Content{
			Parts: []Part{{Text: systemPrompt}},
		}
	}

	payload, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	endpoint := fmt.Sprintf("%s/v1beta/models/%s:generateContent", c.cfg.BaseURL, url.PathEscape(c.cfg.Model))
	delay := c.cfg.RetryBaseDelay

	var (
		lastErr        error
		timeoutRetries int
	)
	for attempt := 0; attempt <= c.cfg.MaxRetries; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		resp, retryAfter, retryable, err := c.doOnce(ctx, endpoint, payload)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if errors.Is(err, context.DeadlineExceeded) {
			timeoutRetries++
			if timeoutRetries > 1 {
				return nil, err
			}
		}
		if !retryable || attempt == c.cfg.MaxRetries {
			return nil, err
		}
		wait := delay
		if retryAfter > 0 {
			wait = retryAfter
		} else {
			// Add small jitter (0.75x - 1.25x) to avoid thundering herd across workers.
			wait = time.Duration(float64(wait) * (0.75 + 0.5*rand.Float64()))
		}
		if wait > maxRetryDelay {
			wait = maxRetryDelay
		}
		if err := sleepCtx(ctx, wait); err != nil {
			return nil, err
		}
		delay = min(delay*2, maxRetryDelay)
	}
	return nil, lastErr
}

func (c *Client) doOnce(ctx context.Context, endpoint string, payload []byte) (*GenerateResponse, time.Duration, bool, error) {
	reqCtx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, 0, false, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.cfg.APIKey != "" {
		req.Header.Set("x-goog-api-key", c.cfg.APIKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, 0, false, ctx.Err()
		}
		// Retry transient network errors and per-request timeouts.
		return nil, 0, true, fmt.Errorf("gemini http request: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		if ctx.Err() != nil {
			return nil, 0, false, ctx.Err()
		}
		return nil, 0, true, fmt.Errorf("read gemini response: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		msg := strings.TrimSpace(string(body))
		if len(msg) > maxErrorBodyBytes {
			msg = msg[:maxErrorBodyBytes] + "...[truncated]"
		}
		httpErr := fmt.Errorf("gemini API status %d: %s", resp.StatusCode, msg)
		if isRetryableStatus(resp.StatusCode) {
			return nil, parseRetryAfter(resp.Header.Get("Retry-After")), true, httpErr
		}
		return nil, 0, false, httpErr
	}

	var out GenerateResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, 0, false, fmt.Errorf("decode gemini response: %w", err)
	}
	if len(out.Candidates) == 0 {
		return nil, 0, false, errors.New("gemini API returned no candidates")
	}
	if out.Candidates[0].FinishReason != "" {
		out.FinishReason = out.Candidates[0].FinishReason
	}
	return &out, 0, false, nil
}

func isRetryableStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func parseRetryAfter(val string) time.Duration {
	val = strings.TrimSpace(val)
	if val == "" {
		return 0
	}
	if secs, err := strconv.Atoi(val); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(val); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
