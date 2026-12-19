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
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/gate"
)

const defaultClaimTTL = 5 * time.Minute

// LoadToken reads a bearer token from envVar or tokenFile without logging it.
func LoadToken(envVar, tokenFile string) (string, error) {
	if envVar != "" {
		if v := strings.TrimSpace(os.Getenv(envVar)); v != "" {
			return v, nil
		}
	}
	if tokenFile != "" {
		raw, err := os.ReadFile(tokenFile)
		if err != nil {
			return "", fmt.Errorf("read token file: %w", err)
		}
		if v := strings.TrimSpace(string(raw)); v != "" {
			return v, nil
		}
	}
	return "", fmt.Errorf("bearer token not configured")
}

// HTTPServer exposes the swarm board and gate over authenticated JSON HTTP.
type HTTPServer struct {
	board      board.Store
	gate       *gate.Gate
	token      string
	budgetFunc func() BudgetInfo
	mux        *http.ServeMux
}

// NewHTTPServer creates an authenticated HTTP handler for board and gate.
func NewHTTPServer(b board.Store, g *gate.Gate, token string, budgetFunc func() BudgetInfo) *HTTPServer {
	s := &HTTPServer{
		board:      b,
		gate:       g,
		token:      token,
		budgetFunc: budgetFunc,
		mux:        http.NewServeMux(),
	}
	s.mux.HandleFunc("POST /v1/post", s.auth(s.handlePost))
	s.mux.HandleFunc("GET /v1/read", s.auth(s.handleRead))
	s.mux.HandleFunc("POST /v1/claim", s.auth(s.handleClaim))
	s.mux.HandleFunc("POST /v1/release", s.auth(s.handleRelease))
	s.mux.HandleFunc("POST /v1/submit", s.auth(s.handleSubmit))
	s.mux.HandleFunc("GET /v1/status", s.auth(s.handleStatus))
	return s
}

// ServeHTTP dispatches HTTP requests to the authenticated handler mux.
func (s *HTTPServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *HTTPServer) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.token == "" {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "server token unset"})
			return
		}
		hdr := r.Header.Get("Authorization")
		got, ok := strings.CutPrefix(hdr, "Bearer ")
		if !ok || subtle.ConstantTimeCompare([]byte(got), []byte(s.token)) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next(w, r)
	}
}

func (s *HTTPServer) handlePost(w http.ResponseWriter, r *http.Request) {
	var req PostRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	entry, err := s.board.Post(r.Context(), board.Entry{
		Kind:     req.Kind,
		From:     req.From,
		To:       req.To,
		Body:     req.Body,
		Metadata: req.Metadata,
	})
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, entry)
}

func (s *HTTPServer) handleRead(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var sinceSeq int64
	if raw := q.Get("since_seq"); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid since_seq"})
			return
		}
		sinceSeq = v
	}
	var limit int
	if raw := q.Get("limit"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid limit"})
			return
		}
		limit = v
	}
	entries, err := s.board.Read(r.Context(), sinceSeq, board.Filter{
		Kind:  board.Kind(q.Get("kind")),
		To:    q.Get("to"),
		From:  q.Get("from"),
		Limit: limit,
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if entries == nil {
		entries = []board.Entry{}
	}
	writeJSON(w, http.StatusOK, entries)
}

func (s *HTTPServer) handleClaim(w http.ResponseWriter, r *http.Request) {
	var req ClaimRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	ttl := defaultClaimTTL
	if req.TTLSeconds > 0 {
		ttl = time.Duration(req.TTLSeconds) * time.Second
	}
	claims, err := s.board.Claim(r.Context(), req.Worker, req.Paths, ttl)
	if err != nil {
		var ce *board.ConflictError
		code := http.StatusBadRequest
		if errors.As(err, &ce) {
			code = http.StatusConflict
		}
		writeJSON(w, code, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, claims)
}

func (s *HTTPServer) handleRelease(w http.ResponseWriter, r *http.Request) {
	var req ReleaseRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := s.board.Release(r.Context(), req.Worker, req.Paths); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *HTTPServer) handleSubmit(w http.ResponseWriter, r *http.Request) {
	if s.gate == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "gate not configured"})
		return
	}
	var sub gate.Submission
	if err := json.NewDecoder(io.LimitReader(r.Body, 16<<20)).Decode(&sub); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	res := s.gate.Submit(r.Context(), sub)
	writeJSON(w, http.StatusOK, res)
}

func (s *HTTPServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	all, err := s.board.Read(r.Context(), 0, board.Filter{})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if len(all) > 20 {
		all = all[len(all)-20:]
	}
	claims, err := s.board.ListClaims(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	resp := StatusResponse{
		BoardTail: all,
		Claims:    claims,
	}
	if s.gate != nil {
		resp.BaseSHA = s.gate.BaseSHA()
		resp.Leaderboard = s.gate.Leaderboard()
	}
	if s.budgetFunc != nil {
		resp.Budget = s.budgetFunc()
	}
	writeJSON(w, http.StatusOK, resp)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// Client talks to an authenticated HTTPServer on behalf of a single worker.
type Client struct {
	baseURL    string
	token      string
	worker     string
	httpClient *http.Client
}

// NewClient constructs a Client for baseURL using a bearer token.
func NewClient(baseURL, token, worker string) *Client {
	return &Client{
		baseURL:    strings.TrimRight(baseURL, "/"),
		token:      token,
		worker:     worker,
		httpClient: &http.Client{Timeout: 3 * time.Minute},
	}
}

// Post posts a board entry authored by this client's worker.
func (c *Client) Post(ctx context.Context, kind board.Kind, to, body string) (board.Entry, error) {
	var out board.Entry
	err := c.doJSON(ctx, http.MethodPost, "/v1/post", PostRequest{
		Kind: kind,
		From: c.worker,
		To:   to,
		Body: body,
	}, &out)
	return out, err
}

// Read reads board entries after sinceSeq.
func (c *Client) Read(ctx context.Context, sinceSeq int64, kind board.Kind, limit int) ([]board.Entry, error) {
	q := url.Values{}
	q.Set("since_seq", strconv.FormatInt(sinceSeq, 10))
	if kind != "" {
		q.Set("kind", string(kind))
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	if c.worker != "" {
		q.Set("to", c.worker)
	}
	var out []board.Entry
	err := c.doJSON(ctx, http.MethodGet, "/v1/read?"+q.Encode(), nil, &out)
	return out, err
}

// Claim requests advisory leases for paths.
func (c *Client) Claim(ctx context.Context, paths []string, ttl time.Duration) ([]board.Claim, error) {
	var out []board.Claim
	err := c.doJSON(ctx, http.MethodPost, "/v1/claim", ClaimRequest{
		Worker:     c.worker,
		Paths:      paths,
		TTLSeconds: int(ttl.Seconds()),
	}, &out)
	return out, err
}

// Release releases advisory leases for paths (or all if empty).
func (c *Client) Release(ctx context.Context, paths []string) error {
	return c.doJSON(ctx, http.MethodPost, "/v1/release", ReleaseRequest{
		Worker: c.worker,
		Paths:  paths,
	}, nil)
}

// Submit sends a git diff patch to the serialized gate.
func (c *Client) Submit(ctx context.Context, sub gate.Submission) (gate.Result, error) {
	if sub.Worker == "" {
		sub.Worker = c.worker
	}
	var out gate.Result
	err := c.doJSON(ctx, http.MethodPost, "/v1/submit", sub, &out)
	return out, err
}

// Status returns the current swarm status snapshot.
func (c *Client) Status(ctx context.Context) (StatusResponse, error) {
	var out StatusResponse
	err := c.doJSON(ctx, http.MethodGet, "/v1/status", nil, &out)
	return out, err
}

func (c *Client) doJSON(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		var apiErr struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(raw, &apiErr) == nil && apiErr.Error != "" {
			return fmt.Errorf("http %d: %s", resp.StatusCode, apiErr.Error)
		}
		return fmt.Errorf("http %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(raw) > 0 {
		return json.Unmarshal(raw, out)
	}
	return nil
}
