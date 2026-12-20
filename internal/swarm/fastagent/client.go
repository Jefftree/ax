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
// loop talking directly to the Gemini REST streaming generateContent API.
package fastagent

import (
	"bufio"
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
	"sync"
	"time"
	"unicode/utf8"
)

const (
	DefaultBaseURL                     = "https://generativelanguage.googleapis.com"
	DefaultModel                       = "gemini-3-flash-preview"
	DefaultMaxOutputTokens             = 65536
	DefaultRequestTimeout              = 240 * time.Second
	DefaultFirstByteTimeout            = 90 * time.Second
	DefaultLowThinkingFirstByteTimeout = 60 * time.Second
	DefaultChunkTimeout                = 45 * time.Second
	DefaultMaxTurnDuration             = 120 * time.Second

	defaultMaxHTTPRetries       = 2
	defaultMaxTimeoutRetries    = 1
	defaultMaxRateLimitRetries  = 5
	fallbackRateLimitThreshold  = 2
	defaultRetryBaseDelay       = 500 * time.Millisecond
	defaultRateLimitBaseDelay   = 2 * time.Second
	maxRetryDelay               = 15 * time.Second
	maxRateLimitDelay           = 30 * time.Second
	maxRetryAfterDelay          = 60 * time.Second
	maxErrorBodyBytes           = 4096
	maxSSETokenBytes            = 4 * 1024 * 1024
	maxFallbackToolSummaryChars = 2000
)

var (
	errFirstByteTimeout    = errors.New("stream first-byte idle timeout")
	errChunkIdleTimeout    = errors.New("stream chunk idle timeout")
	errTurnDurationTimeout = errors.New("turn max duration timeout")
)

// ClientConfig configures a Gemini REST Client.
type ClientConfig struct {
	BaseURL             string
	APIKey              string
	Model               string
	FallbackModels      []string
	ThinkingBudget      *int
	ThinkingLevel       string
	ForceThinkingLevel  bool
	MaxOutputTokens     int
	Temperature         *float64
	Timeout             time.Duration
	FirstByteTimeout    time.Duration
	ChunkTimeout        time.Duration
	MaxTurnDuration     time.Duration
	DisableStreaming    bool
	MaxRetries          int
	MaxTimeoutRetries   int
	MaxRateLimitRetries int
	RetryBaseDelay      time.Duration
	RateLimitBaseDelay  time.Duration
	HTTPClient          *http.Client
	Log                 io.Writer
}

// Client is a lightweight Gemini REST API client for generateContent.
type Client struct {
	cfg               ClientConfig
	httpClient        *http.Client
	log               io.Writer
	temp              float64
	maxTimeoutRetries int
	modelChain        []string

	mu                 sync.Mutex
	activeModelIdx     int
	stripThoughtBefore int
}

// DefaultFirstByteTimeoutForThinking returns the default first-byte SSE idle
// timeout for thinkingLevel: 60s for LOW/MINIMAL and 90s otherwise.
func DefaultFirstByteTimeoutForThinking(thinkingLevel string) time.Duration {
	switch strings.ToUpper(strings.TrimSpace(thinkingLevel)) {
	case "LOW", "MINIMAL":
		return DefaultLowThinkingFirstByteTimeout
	default:
		return DefaultFirstByteTimeout
	}
}

// ActiveModel returns the currently active Gemini model (which may have
// switched to a FallbackModels entry after repeated 429/503 or stream timeout).
func (c *Client) ActiveModel() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.activeModelIdx >= 0 && c.activeModelIdx < len(c.modelChain) {
		return c.modelChain[c.activeModelIdx]
	}
	return c.cfg.Model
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
	cfg.Model = strings.TrimSpace(cfg.Model)
	if cfg.Model == "" {
		cfg.Model = DefaultModel
	}
	modelChain := make([]string, 0, 1+len(cfg.FallbackModels))
	seenModels := map[string]struct{}{strings.ToLower(cfg.Model): {}}
	modelChain = append(modelChain, cfg.Model)
	var cleanFallbacks []string
	for _, fm := range cfg.FallbackModels {
		fm = strings.TrimSpace(fm)
		if fm == "" {
			continue
		}
		key := strings.ToLower(fm)
		if _, dup := seenModels[key]; dup {
			continue
		}
		seenModels[key] = struct{}{}
		cleanFallbacks = append(cleanFallbacks, fm)
		modelChain = append(modelChain, fm)
	}
	cfg.FallbackModels = cleanFallbacks

	if cfg.MaxOutputTokens <= 0 {
		cfg.MaxOutputTokens = DefaultMaxOutputTokens
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultRequestTimeout
	}
	if cfg.FirstByteTimeout <= 0 {
		cfg.FirstByteTimeout = DefaultFirstByteTimeoutForThinking(cfg.ThinkingLevel)
	}
	if cfg.ChunkTimeout <= 0 {
		cfg.ChunkTimeout = DefaultChunkTimeout
	}
	if cfg.MaxTurnDuration < 0 {
		cfg.MaxTurnDuration = 0
	} else if cfg.MaxTurnDuration == 0 && len(cfg.FallbackModels) > 0 {
		cfg.MaxTurnDuration = DefaultMaxTurnDuration
	}
	var maxTimeoutRetries int
	if cfg.MaxRetries < 0 {
		cfg.MaxRetries = 0
		cfg.MaxRateLimitRetries = 0
	} else {
		if cfg.MaxRetries == 0 {
			cfg.MaxRetries = defaultMaxHTTPRetries
		}
		if cfg.MaxTimeoutRetries < 0 {
			maxTimeoutRetries = 0
		} else if cfg.MaxTimeoutRetries > 0 && cfg.MaxTimeoutRetries < defaultMaxTimeoutRetries {
			maxTimeoutRetries = cfg.MaxTimeoutRetries
		} else {
			maxTimeoutRetries = defaultMaxTimeoutRetries
		}
		if cfg.MaxRateLimitRetries < 0 {
			cfg.MaxRateLimitRetries = 0
		} else if cfg.MaxRateLimitRetries == 0 {
			cfg.MaxRateLimitRetries = defaultMaxRateLimitRetries
		}
	}
	explicitRetryBase := cfg.RetryBaseDelay > 0
	if cfg.RetryBaseDelay <= 0 {
		cfg.RetryBaseDelay = defaultRetryBaseDelay
	}
	if cfg.RateLimitBaseDelay <= 0 {
		if explicitRetryBase {
			cfg.RateLimitBaseDelay = cfg.RetryBaseDelay
		} else {
			cfg.RateLimitBaseDelay = defaultRateLimitBaseDelay
		}
	}
	temp := 0.0
	if cfg.Temperature != nil {
		temp = *cfg.Temperature
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{}
	}
	logW := cfg.Log
	if logW == nil {
		logW = os.Stderr
	}
	return &Client{
		cfg:               cfg,
		httpClient:        hc,
		log:               logW,
		temp:              temp,
		maxTimeoutRetries: maxTimeoutRetries,
		modelChain:        modelChain,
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
	ThinkingBudget  *int   `json:"thinkingBudget,omitempty"`
	ThinkingLevel   string `json:"thinkingLevel,omitempty"`
	IncludeThoughts bool   `json:"includeThoughts,omitempty"`
}

// GenerateResponse is the response payload from models.generateContent or
// merged SSE chunks from models.streamGenerateContent.
type GenerateResponse struct {
	Candidates    []Candidate    `json:"candidates"`
	UsageMetadata *UsageMetadata `json:"usageMetadata,omitempty"`
	FinishReason  string         `json:"finishReason,omitempty"`
	TTFT          time.Duration  `json:"-"`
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

type errClass int

const (
	errFatal errClass = iota
	errRateLimit
	errTimeout
	errTransient
)

func (c *Client) buildRequest(model, systemPrompt string, contents []Content, tools []Tool, stripThoughtBefore int) ([]byte, string, error) {
	temp := c.temp
	genCfg := &GenerationConfig{
		Temperature:     &temp,
		MaxOutputTokens: c.cfg.MaxOutputTokens,
	}
	if lvl := normalizeThinkingLevel(model, c.cfg.ThinkingLevel); lvl != "" {
		if c.cfg.ForceThinkingLevel || SupportsThinkingLevel(model) {
			genCfg.ThinkingConfig = &ThinkingConfig{
				ThinkingLevel:   lvl,
				IncludeThoughts: !c.cfg.DisableStreaming && lvl != "MINIMAL",
			}
		} else if c.cfg.ThinkingBudget != nil {
			b := *c.cfg.ThinkingBudget
			genCfg.ThinkingConfig = &ThinkingConfig{
				ThinkingBudget:  &b,
				IncludeThoughts: !c.cfg.DisableStreaming && b != 0,
			}
		} else if mapped, ok := thinkingLevelToBudget(lvl); ok {
			b := mapped
			genCfg.ThinkingConfig = &ThinkingConfig{
				ThinkingBudget:  &b,
				IncludeThoughts: !c.cfg.DisableStreaming && b != 0,
			}
		} else if !c.cfg.DisableStreaming {
			genCfg.ThinkingConfig = &ThinkingConfig{
				IncludeThoughts: true,
			}
		}
	} else if c.cfg.ThinkingBudget != nil {
		b := *c.cfg.ThinkingBudget
		genCfg.ThinkingConfig = &ThinkingConfig{
			ThinkingBudget:  &b,
			IncludeThoughts: !c.cfg.DisableStreaming && b != 0,
		}
	} else if !c.cfg.DisableStreaming {
		genCfg.ThinkingConfig = &ThinkingConfig{
			IncludeThoughts: true,
		}
	}
	reqContents := sanitizeContentsForFallback(contents, stripThoughtBefore)
	reqBody := GenerateRequest{
		Contents:         reqContents,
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
		return nil, "", fmt.Errorf("marshal request: %w", err)
	}

	endpoint := fmt.Sprintf("%s/v1beta/models/%s:streamGenerateContent?alt=sse", c.cfg.BaseURL, url.PathEscape(model))
	if c.cfg.DisableStreaming {
		endpoint = fmt.Sprintf("%s/v1beta/models/%s:generateContent", c.cfg.BaseURL, url.PathEscape(model))
	}
	return payload, endpoint, nil
}

// sanitizeContentsForFallback returns a new contents slice safe to send after
// switching Gemini models mid-conversation. It preserves Turn-0 (contents[0],
// the original user task prompt) verbatim, drops Thought parts and clears
// ThoughtSignature on prior turns before limit, converts any prior turns before
// limit containing functionCall/functionResponse parts into plain-text
// summaries (capped at maxFallbackToolSummaryChars per tool call/result) so
// strict Gemini 3 models never return HTTP 400 on unsigned functionCall parts,
// enforces strict alternating user/model roles (merging adjacent same-role text
// turns), and guarantees the returned history ends on a user turn. It never
// mutates caller's contents slice.
func sanitizeContentsForFallback(contents []Content, limit int) []Content {
	if limit <= 0 || len(contents) == 0 {
		return contents
	}
	if limit > len(contents) {
		limit = len(contents)
	}

	out := make([]Content, 0, len(contents)+1)
	out = append(out, Content{
		Role:  contents[0].Role,
		Parts: append([]Part(nil), contents[0].Parts...),
	})

	appendSanitized := func(role string, parts []Part) {
		if len(parts) == 0 {
			return
		}
		if len(out) > 0 && normalizeContentRole(out[len(out)-1].Role) == normalizeContentRole(role) {
			out[len(out)-1].Parts = append(out[len(out)-1].Parts, parts...)
			return
		}
		out = append(out, Content{
			Role:  role,
			Parts: parts,
		})
	}

	for i := 1; i < limit; i++ {
		c := contents[i]
		role := normalizeContentRole(c.Role)
		var (
			textParts []Part
			callDescs []string
			respDescs []string
		)
		for _, p := range c.Parts {
			if p.Thought {
				continue
			}
			if p.FunctionCall != nil {
				callDescs = append(callDescs, formatFallbackFunctionCall(p.FunctionCall))
				continue
			}
			if p.FunctionResponse != nil {
				respDescs = append(respDescs, formatFallbackFunctionResponse(p.FunctionResponse))
				continue
			}
			if p.Text != "" {
				textParts = append(textParts, Part{Text: p.Text})
			}
		}
		if len(callDescs) > 0 {
			textParts = append(textParts, Part{
				Text: "[previous tool calls: " + strings.Join(callDescs, ", ") + "]",
			})
		}
		if len(respDescs) > 0 {
			textParts = append(textParts, Part{
				Text: "[previous tool results: " + strings.Join(respDescs, "; ") + "]",
			})
		}
		if len(textParts) == 0 {
			continue
		}
		appendSanitized(role, textParts)
	}

	if limit < len(contents) {
		tail := contents[limit:]
		if len(out) > 0 && len(tail) > 0 {
			lastRole := normalizeContentRole(out[len(out)-1].Role)
			nextRole := normalizeContentRole(tail[0].Role)
			if lastRole == nextRole {
				if lastRole == "model" {
					out = append(out, Content{
						Role:  "user",
						Parts: []Part{{Text: "Continue."}},
					})
				} else if isPlainTextParts(tail[0].Parts) {
					out[len(out)-1].Parts = append(out[len(out)-1].Parts, tail[0].Parts...)
					tail = tail[1:]
				} else {
					out = append(out, Content{
						Role:  "model",
						Parts: []Part{{Text: "Acknowledged."}},
					})
				}
			}
		}
		out = append(out, tail...)
	}

	if len(out) > 0 && normalizeContentRole(out[len(out)-1].Role) != "user" {
		out = append(out, Content{
			Role:  "user",
			Parts: []Part{{Text: "Continue from the previous tool outputs above."}},
		})
	}
	return out
}

func normalizeContentRole(role string) string {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case "model":
		return "model"
	default:
		return "user"
	}
}

func isPlainTextParts(parts []Part) bool {
	for _, p := range parts {
		if p.Thought || p.ThoughtSignature != "" || p.FunctionCall != nil || p.FunctionResponse != nil {
			return false
		}
	}
	return true
}

func formatFallbackFunctionCall(fc *FunctionCall) string {
	if fc == nil {
		return ""
	}
	argsStr := ""
	if trimmed := bytes.TrimSpace(fc.Args); len(trimmed) > 0 && string(trimmed) != "null" {
		var compact bytes.Buffer
		if err := json.Compact(&compact, trimmed); err == nil {
			argsStr = compact.String()
		} else {
			argsStr = string(trimmed)
		}
		argsStr = truncateFallbackString(argsStr, maxFallbackToolSummaryChars)
	}
	return fmt.Sprintf("%s(%s)", fc.Name, argsStr)
}

func formatFallbackFunctionResponse(fr *FunctionResponse) string {
	if fr == nil {
		return ""
	}
	var resStr string
	if b, err := json.Marshal(fr.Response); err == nil {
		resStr = string(b)
	} else {
		resStr = fmt.Sprintf("%v", fr.Response)
	}
	resStr = truncateFallbackString(resStr, maxFallbackToolSummaryChars)
	return fmt.Sprintf("%s=%s", fr.Name, resStr)
}

func truncateFallbackString(s string, maxChars int) string {
	if maxChars <= 0 || len(s) <= maxChars {
		return s
	}
	const suffix = "...[truncated]"
	if maxChars <= len(suffix) {
		return s[:maxChars]
	}
	cut := maxChars - len(suffix)
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + suffix
}

// Generate sends a streaming generateContent request (with automatic fallback
// to plain JSON responses) and retries transient errors with separate budgets
// for rate limits (429/503), timeouts/idle stalls, and other transient faults.
// When FallbackModels are configured, after 2 consecutive 429/503 errors or 1
// stream/request timeout it switches to the next fallback model, strips prior
// model thoughts/thoughtSignatures, and rebuilds the request payload.
func (c *Client) Generate(ctx context.Context, systemPrompt string, contents []Content, tools []Tool) (*GenerateResponse, error) {
	c.mu.Lock()
	curIdx := c.activeModelIdx
	stripBefore := c.stripThoughtBefore
	c.mu.Unlock()
	if curIdx < 0 || curIdx >= len(c.modelChain) {
		curIdx = 0
	}
	activeModel := c.modelChain[curIdx]

	payload, endpoint, err := c.buildRequest(activeModel, systemPrompt, contents, tools, stripBefore)
	if err != nil {
		return nil, err
	}

	var (
		rateLimitRetries      int
		consecutiveRateLimits int
		timeoutRetries        int
		transientRetries      int
		transientDelay        = c.cfg.RetryBaseDelay
		rateLimitDelay        = c.cfg.RateLimitBaseDelay
	)

	tryFallback := func(reason string) bool {
		if curIdx+1 >= len(c.modelChain) {
			return false
		}
		prevModel := activeModel
		nextIdx := curIdx + 1
		nextModel := c.modelChain[nextIdx]
		nextStrip := len(contents)
		nextPayload, nextEndpoint, berr := c.buildRequest(nextModel, systemPrompt, contents, tools, nextStrip)
		if berr != nil {
			return false
		}
		curIdx = nextIdx
		activeModel = nextModel
		stripBefore = nextStrip
		payload = nextPayload
		endpoint = nextEndpoint

		c.mu.Lock()
		if curIdx > c.activeModelIdx {
			c.activeModelIdx = curIdx
		}
		if stripBefore > c.stripThoughtBefore {
			c.stripThoughtBefore = stripBefore
		}
		c.mu.Unlock()

		rateLimitRetries = 0
		consecutiveRateLimits = 0
		timeoutRetries = 0
		transientRetries = 0
		transientDelay = c.cfg.RetryBaseDelay
		rateLimitDelay = c.cfg.RateLimitBaseDelay

		if c.log != nil {
			_, _ = fmt.Fprintf(c.log, "[fastagent] fallback from=%s to=%s reason=%s\n", prevModel, activeModel, reason)
		}
		return true
	}

	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		attemptCtx := ctx
		var cancelTurn context.CancelFunc
		if maxTurn := c.cfg.MaxTurnDuration; maxTurn > 0 {
			attemptCtx, cancelTurn = context.WithTimeout(ctx, maxTurn)
		}
		resp, retryAfter, cls, err := c.doOnce(attemptCtx, endpoint, payload)
		turnTimedOut := cancelTurn != nil && errors.Is(attemptCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil
		if cancelTurn != nil {
			cancelTurn()
		}
		if err != nil && turnTimedOut {
			cls = errTimeout
			err = fmt.Errorf("turn max duration exceeded after %s: %w", c.cfg.MaxTurnDuration, errTurnDurationTimeout)
		}
		if err == nil {
			return resp, nil
		}

		var (
			wait    time.Duration
			attempt int
		)
		switch cls {
		case errFatal:
			return nil, err
		case errRateLimit:
			consecutiveRateLimits++
			if consecutiveRateLimits >= fallbackRateLimitThreshold && tryFallback(retryReasonLabel(cls, err)) {
				continue
			}
			if rateLimitRetries >= c.cfg.MaxRateLimitRetries {
				return nil, err
			}
			rateLimitRetries++
			attempt = rateLimitRetries
			wait = computeRetryWait(rateLimitDelay, retryAfter, maxRateLimitDelay)
			rateLimitDelay = min(rateLimitDelay*2, maxRateLimitDelay)
		case errTimeout:
			consecutiveRateLimits = 0
			if tryFallback(retryReasonLabel(cls, err)) {
				continue
			}
			if timeoutRetries >= c.maxTimeoutRetries {
				return nil, err
			}
			timeoutRetries++
			attempt = timeoutRetries
			wait = computeRetryWait(transientDelay, retryAfter, maxRetryDelay)
			transientDelay = min(transientDelay*2, maxRetryDelay)
		case errTransient:
			consecutiveRateLimits = 0
			if transientRetries >= c.cfg.MaxRetries {
				return nil, err
			}
			transientRetries++
			attempt = transientRetries
			wait = computeRetryWait(transientDelay, retryAfter, maxRetryDelay)
			transientDelay = min(transientDelay*2, maxRetryDelay)
		default:
			return nil, err
		}
		if c.log != nil {
			_, _ = fmt.Fprintf(c.log, "[fastagent] retry model=%s attempt=%d reason=%s wait=%s\n",
				activeModel, attempt, retryReasonLabel(cls, err), wait.Round(time.Millisecond))
		}
		if err := sleepCtx(ctx, wait); err != nil {
			return nil, err
		}
	}
}

type idleResetReader struct {
	r       io.Reader
	onBytes func()
}

func (ir *idleResetReader) Read(p []byte) (int, error) {
	n, err := ir.r.Read(p)
	if n > 0 && ir.onBytes != nil {
		ir.onBytes()
	}
	return n, err
}

func (c *Client) doOnce(ctx context.Context, endpoint string, payload []byte) (*GenerateResponse, time.Duration, errClass, error) {
	reqStart := time.Now()
	reqCtx, reqCancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer reqCancel()

	streamCtx, cancelStream := context.WithCancelCause(reqCtx)
	defer cancelStream(nil)

	var (
		timerMu       sync.Mutex
		idleTimer     *time.Timer
		stopped       bool
		sawFirstChunk bool
	)
	markFirstChunk := func() {
		timerMu.Lock()
		defer timerMu.Unlock()
		sawFirstChunk = true
		if !stopped && idleTimer != nil && c.cfg.ChunkTimeout > 0 {
			idleTimer.Reset(c.cfg.ChunkTimeout)
		}
	}
	resetChunkIdle := func() {
		timerMu.Lock()
		defer timerMu.Unlock()
		if !stopped && idleTimer != nil && sawFirstChunk && c.cfg.ChunkTimeout > 0 {
			idleTimer.Reset(c.cfg.ChunkTimeout)
		}
	}
	stopIdle := func() {
		timerMu.Lock()
		defer timerMu.Unlock()
		stopped = true
		if idleTimer != nil {
			idleTimer.Stop()
		}
	}
	initialTimeout := c.cfg.FirstByteTimeout
	if initialTimeout <= 0 {
		initialTimeout = c.cfg.ChunkTimeout
	}
	if initialTimeout > 0 {
		idleTimer = time.AfterFunc(initialTimeout, func() {
			timerMu.Lock()
			if stopped {
				timerMu.Unlock()
				return
			}
			cause := errFirstByteTimeout
			if sawFirstChunk {
				cause = errChunkIdleTimeout
			}
			timerMu.Unlock()
			cancelStream(cause)
		})
		defer stopIdle()
	}

	req, err := http.NewRequestWithContext(streamCtx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, 0, errFatal, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if !c.cfg.DisableStreaming {
		req.Header.Set("Accept", "text/event-stream, application/json")
	}
	if c.cfg.APIKey != "" {
		req.Header.Set("x-goog-api-key", c.cfg.APIKey)
	}

	classifyIOErr := func(prefix string, ioErr error) (errClass, error) {
		stopIdle()
		if ctx.Err() != nil {
			return errFatal, ctx.Err()
		}
		if errors.Is(context.Cause(streamCtx), errFirstByteTimeout) {
			return errTimeout, fmt.Errorf("%s: first-byte idle timeout after %s: %w", prefix, initialTimeout, errFirstByteTimeout)
		}
		if errors.Is(context.Cause(streamCtx), errChunkIdleTimeout) {
			return errTimeout, fmt.Errorf("%s: idle timeout after %s: %w", prefix, c.cfg.ChunkTimeout, errChunkIdleTimeout)
		}
		if errors.Is(reqCtx.Err(), context.DeadlineExceeded) || errors.Is(ioErr, context.DeadlineExceeded) {
			return errTimeout, fmt.Errorf("%s: request timeout after %s: %w", prefix, c.cfg.Timeout, context.DeadlineExceeded)
		}
		return errTransient, fmt.Errorf("%s: %w", prefix, ioErr)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		cls, wrapped := classifyIOErr("gemini http request", err)
		return nil, 0, cls, wrapped
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		errBodyReader := &idleResetReader{r: resp.Body, onBytes: markFirstChunk}
		body, rerr := io.ReadAll(io.LimitReader(errBodyReader, maxErrorBodyBytes+1))
		stopIdle()
		if rerr != nil {
			cls, wrapped := classifyIOErr("read gemini error response", rerr)
			return nil, 0, cls, wrapped
		}
		msg := strings.TrimSpace(string(body))
		if len(msg) > maxErrorBodyBytes {
			msg = msg[:maxErrorBodyBytes] + "...[truncated]"
		}
		httpErr := fmt.Errorf("gemini API status %d: %s", resp.StatusCode, msg)
		cls := classifyHTTPStatus(resp.StatusCode)
		if cls != errFatal {
			return nil, parseRetryAfter(resp.Header.Get("Retry-After")), cls, httpErr
		}
		return nil, 0, errFatal, httpErr
	}

	contentType := strings.ToLower(resp.Header.Get("Content-Type"))
	if strings.Contains(contentType, "text/event-stream") {
		sseReader := &idleResetReader{r: resp.Body, onBytes: resetChunkIdle}
		out, streamCls, serr := parseSSEResponse(sseReader, reqStart, markFirstChunk)
		stopIdle()
		if serr != nil {
			if streamCls != errFatal {
				return nil, 0, streamCls, serr
			}
			// Check whether an underlying read/context cancellation caused the scan failure.
			cause := context.Cause(streamCtx)
			if ctx.Err() != nil || errors.Is(cause, errFirstByteTimeout) || errors.Is(cause, errChunkIdleTimeout) || errors.Is(reqCtx.Err(), context.DeadlineExceeded) || errors.Is(serr, errStreamRead) {
				cls, wrapped := classifyIOErr("read gemini sse stream", serr)
				return nil, 0, cls, wrapped
			}
			return nil, 0, errFatal, serr
		}
		return out, 0, errFatal, nil
	}

	// Automatic fallback for non-streaming JSON responses (application/json mocks or proxies).
	jsonReader := &idleResetReader{r: resp.Body, onBytes: markFirstChunk}
	body, err := io.ReadAll(jsonReader)
	stopIdle()
	if err != nil {
		cls, wrapped := classifyIOErr("read gemini response", err)
		return nil, 0, cls, wrapped
	}
	out, cls, perr := parseJSONResponse(body, time.Since(reqStart))
	if perr != nil {
		return nil, 0, cls, perr
	}
	return out, 0, errFatal, nil
}

var errStreamRead = errors.New("sse stream read error")

type sseChunk struct {
	Candidates    []Candidate    `json:"candidates"`
	UsageMetadata *UsageMetadata `json:"usageMetadata,omitempty"`
	FinishReason  string         `json:"finishReason,omitempty"`
	Error         *apiErrorBody  `json:"error,omitempty"`
}

type apiErrorBody struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Status  string `json:"status"`
}

type responseAccumulator struct {
	role         string
	parts        []Part
	usage        *UsageMetadata
	finishReason string
	sawCandidate bool
	ttft         time.Duration
	gotFirst     bool
}

func (acc *responseAccumulator) addChunk(chunk sseChunk, elapsed time.Duration) (errClass, error) {
	if chunk.Error != nil {
		code := chunk.Error.Code
		msg := strings.TrimSpace(chunk.Error.Message)
		if chunk.Error.Status != "" {
			msg = chunk.Error.Status + ": " + msg
		}
		return classifyHTTPStatus(code), fmt.Errorf("gemini API stream error %d: %s", code, msg)
	}
	if !acc.gotFirst && (len(chunk.Candidates) > 0 || chunk.UsageMetadata != nil) {
		acc.ttft = elapsed
		acc.gotFirst = true
	}
	if chunk.UsageMetadata != nil {
		acc.usage = chunk.UsageMetadata
	}
	if chunk.FinishReason != "" {
		acc.finishReason = chunk.FinishReason
	}
	if len(chunk.Candidates) > 0 {
		acc.sawCandidate = true
		cand := chunk.Candidates[0]
		if cand.Content.Role != "" && acc.role == "" {
			acc.role = cand.Content.Role
		}
		if cand.FinishReason != "" {
			acc.finishReason = cand.FinishReason
		}
		for _, p := range cand.Content.Parts {
			acc.parts = appendMergedPart(acc.parts, p)
		}
	}
	return errFatal, nil
}

func (acc *responseAccumulator) build() (*GenerateResponse, error) {
	if !acc.sawCandidate {
		return nil, errors.New("gemini API returned no candidates")
	}
	role := acc.role
	if role == "" {
		role = "model"
	}
	return &GenerateResponse{
		Candidates: []Candidate{{
			Content: Content{
				Role:  role,
				Parts: acc.parts,
			},
			FinishReason: acc.finishReason,
		}},
		UsageMetadata: acc.usage,
		FinishReason:  acc.finishReason,
		TTFT:          acc.ttft,
	}, nil
}

func appendMergedPart(parts []Part, p Part) []Part {
	if p.FunctionCall != nil || p.FunctionResponse != nil {
		return append(parts, p)
	}
	if p.Text == "" && p.ThoughtSignature == "" {
		return parts
	}
	if len(parts) > 0 {
		prev := &parts[len(parts)-1]
		if prev.FunctionCall == nil && prev.FunctionResponse == nil &&
			prev.Thought == p.Thought && prev.ThoughtSignature == "" {
			prev.Text += p.Text
			if p.ThoughtSignature != "" {
				prev.ThoughtSignature = p.ThoughtSignature
			}
			return parts
		}
	}
	return append(parts, p)
}

func parseSSEResponse(r io.Reader, reqStart time.Time, onDataChunk func()) (*GenerateResponse, errClass, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), maxSSETokenBytes)

	var (
		acc       responseAccumulator
		eventData strings.Builder
	)
	flush := func() (errClass, error) {
		raw := strings.TrimSpace(eventData.String())
		eventData.Reset()
		if raw == "" || raw == "[DONE]" {
			return errFatal, nil
		}
		if onDataChunk != nil {
			onDataChunk()
		}
		var chunk sseChunk
		if err := json.Unmarshal([]byte(raw), &chunk); err != nil {
			return errFatal, fmt.Errorf("decode gemini sse chunk: %w", err)
		}
		return acc.addChunk(chunk, time.Since(reqStart))
	}

	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if eventData.Len() > 0 {
				if cls, err := flush(); err != nil {
					return nil, cls, err
				}
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if after, ok := strings.CutPrefix(line, "data:"); ok {
			payload := strings.TrimPrefix(after, " ")
			if eventData.Len() > 0 {
				// Handle proxies that omit blank lines between compact JSON data events.
				if json.Valid([]byte(eventData.String())) {
					if cls, err := flush(); err != nil {
						return nil, cls, err
					}
				} else {
					eventData.WriteByte('\n')
				}
			}
			eventData.WriteString(payload)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, errFatal, fmt.Errorf("%w: %w", errStreamRead, err)
	}
	if eventData.Len() > 0 {
		if cls, err := flush(); err != nil {
			return nil, cls, err
		}
	}
	out, err := acc.build()
	if err != nil {
		return nil, errFatal, err
	}
	return out, errFatal, nil
}

func parseJSONResponse(body []byte, elapsed time.Duration) (*GenerateResponse, errClass, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		var chunks []sseChunk
		if err := json.Unmarshal(trimmed, &chunks); err != nil {
			return nil, errFatal, fmt.Errorf("decode gemini response array: %w", err)
		}
		var acc responseAccumulator
		for _, ch := range chunks {
			if cls, err := acc.addChunk(ch, elapsed); err != nil {
				return nil, cls, err
			}
		}
		out, err := acc.build()
		if err != nil {
			return nil, errFatal, err
		}
		return out, errFatal, nil
	}

	var out GenerateResponse
	if err := json.Unmarshal(trimmed, &out); err != nil {
		return nil, errFatal, fmt.Errorf("decode gemini response: %w", err)
	}
	if len(out.Candidates) == 0 {
		return nil, errFatal, errors.New("gemini API returned no candidates")
	}
	if out.Candidates[0].FinishReason != "" {
		out.FinishReason = out.Candidates[0].FinishReason
	}
	out.TTFT = elapsed
	return &out, errFatal, nil
}

// SupportsThinkingLevel reports whether model accepts Gemini's thinkingLevel
// field (Gemini 3, Gemini 4 such as gemini-4-carbon, and -latest aliases).
func SupportsThinkingLevel(model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	m = strings.TrimPrefix(m, "models/")
	return strings.HasPrefix(m, "gemini-3") ||
		strings.HasPrefix(m, "gemini-4") ||
		m == "gemini-pro-latest" ||
		m == "gemini-flash-latest"
}

func supportsMinimalThinkingLevel(model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	m = strings.TrimPrefix(m, "models/")
	return strings.Contains(m, "flash")
}

func normalizeThinkingLevel(model, level string) string {
	lvl := strings.ToUpper(strings.TrimSpace(level))
	if lvl == "" {
		return ""
	}
	if lvl == "MINIMAL" && SupportsThinkingLevel(model) && !supportsMinimalThinkingLevel(model) {
		// Pro and Gemini 4 models reject thinkingLevel=MINIMAL with 400 INVALID_ARGUMENT.
		return "LOW"
	}
	return lvl
}

func thinkingLevelToBudget(level string) (int, bool) {
	switch strings.ToUpper(strings.TrimSpace(level)) {
	case "MINIMAL":
		return 512, true
	case "LOW":
		return 2048, true
	case "MEDIUM":
		return 8192, true
	case "HIGH":
		return 16384, true
	default:
		return 0, false
	}
}

func retryReasonLabel(cls errClass, err error) string {
	if err != nil {
		if errors.Is(err, errFirstByteTimeout) {
			return "first_byte_timeout"
		}
		if errors.Is(err, errChunkIdleTimeout) {
			return "chunk_idle_timeout"
		}
		if errors.Is(err, errTurnDurationTimeout) {
			return "turn_duration_timeout"
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return "request_timeout"
		}
		msg := err.Error()
		for _, code := range []string{"429", "503", "500", "502", "504"} {
			if strings.Contains(msg, "status "+code) || strings.Contains(msg, "error "+code) {
				return "http_" + code
			}
		}
	}
	switch cls {
	case errRateLimit:
		return "rate_limit"
	case errTimeout:
		return "timeout"
	case errTransient:
		return "transient"
	default:
		return "error"
	}
}

func classifyHTTPStatus(code int) errClass {
	switch code {
	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
		return errRateLimit
	case http.StatusInternalServerError, http.StatusBadGateway, http.StatusGatewayTimeout:
		return errTransient
	default:
		return errFatal
	}
}

func computeRetryWait(baseDelay, retryAfter, maxDelay time.Duration) time.Duration {
	if retryAfter > 0 {
		if retryAfter > maxRetryAfterDelay {
			return maxRetryAfterDelay
		}
		return retryAfter
	}
	// Add jitter (0.75x - 1.25x) to avoid thundering herd across workers.
	wait := time.Duration(float64(baseDelay) * (0.75 + 0.5*rand.Float64()))
	if wait > maxDelay {
		wait = maxDelay
	}
	return wait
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
