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
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var validSwarmIDRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// SwarmBoardRouterOptions configures a multi-swarm HTTP board router.
type SwarmBoardRouterOptions struct {
	// Pool enables PostgreSQL persistence for swarm registrations, board
	// entries, and file claims. When nil, each swarm uses an in-memory Store.
	Pool *pgxpool.Pool
	// AdminToken, when non-empty, requires Authorization: Bearer <AdminToken>
	// on POST /v1/swarms (and also authorizes DELETE on any swarm) as well as
	// read-only /v1/ui/* dashboard JSON endpoints.
	AdminToken string
	// DashboardProvider optionally supplies persisted swarm summaries and
	// post-mortem board history for the read-only /ui dashboard.
	DashboardProvider DashboardProvider
}

type swarmBoardEntry struct {
	store     board.Store
	handler   *HTTPServer
	tokenHash [32]byte
	archived  bool
}

// SwarmBoardRouter serves isolated, per-swarm coordination boards under
// /swarms/{swarmID}/v1/... with constant-time bearer token isolation and
// lifecycle registration endpoints.
type SwarmBoardRouter struct {
	pool          *pgxpool.Pool
	adminHash     [32]byte
	hasAdminToken bool

	mu                sync.RWMutex
	swarms            map[string]*swarmBoardEntry
	dashboardProvider DashboardProvider
}

// NewSwarmBoardRouter creates a multi-swarm board HTTP handler.
func NewSwarmBoardRouter(opts SwarmBoardRouterOptions) *SwarmBoardRouter {
	r := &SwarmBoardRouter{
		pool:              opts.Pool,
		swarms:            make(map[string]*swarmBoardEntry),
		dashboardProvider: opts.DashboardProvider,
	}
	if opts.AdminToken != "" {
		r.adminHash = sha256.Sum256([]byte(opts.AdminToken))
		r.hasAdminToken = true
	}
	return r
}

// CreateSwarmRequest is the JSON payload for POST /v1/swarms.
type CreateSwarmRequest struct {
	SwarmID string `json:"swarm_id"`
	Token   string `json:"token,omitempty"`
}

// CreateSwarmResponse is returned by POST /v1/swarms.
type CreateSwarmResponse struct {
	SwarmID string `json:"swarm_id"`
	Token   string `json:"token,omitempty"`
}

// Close closes all cached per-swarm board stores.
func (r *SwarmBoardRouter) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	var errs []error
	for id, entry := range r.swarms {
		if err := entry.store.Close(); err != nil {
			errs = append(errs, err)
		}
		delete(r.swarms, id)
	}
	return errors.Join(errs...)
}

// ServeHTTP routes /healthz, the read-only /ui dashboard, swarm lifecycle
// endpoints, and /swarms/{id}/... board API calls.
func (r *SwarmBoardRouter) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	path := req.URL.Path
	switch {
	case req.Method == http.MethodGet && path == "/healthz":
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	case req.Method == http.MethodGet && (path == "/ui" || path == "/ui/"):
		r.handleDashboardUI(w, req)
		return
	case req.Method == http.MethodGet && (path == "/v1/ui/swarms" || path == "/v1/ui/summary"):
		r.handleDashboardSwarms(w, req)
		return
	case req.Method == http.MethodGet && strings.HasPrefix(path, "/v1/ui/swarms/"):
		r.handleDashboardSwarmSubresource(w, req, strings.TrimPrefix(path, "/v1/ui/swarms/"))
		return
	case req.Method == http.MethodPost && (path == "/v1/swarms" || path == "/swarms"):
		r.handleCreateSwarm(w, req)
		return
	case strings.HasPrefix(path, "/v1/swarms/"):
		rest := strings.TrimPrefix(path, "/v1/swarms/")
		if swarmID, sub, ok := strings.Cut(rest, "/"); ok {
			if sub == "mcp" || strings.HasPrefix(sub, "coord/") {
				r.handleSwarmRequest(w, req, swarmID, "/"+sub)
				return
			}
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
			return
		}
		if req.Method == http.MethodDelete {
			r.handleDeleteSwarm(w, req, rest)
			return
		}
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	case strings.HasPrefix(path, "/swarms/"):
		rest := strings.TrimPrefix(path, "/swarms/")
		slash := strings.IndexByte(rest, '/')
		if slash == -1 {
			if req.Method == http.MethodDelete {
				r.handleDeleteSwarm(w, req, rest)
				return
			}
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
			return
		}
		swarmID := rest[:slash]
		subPath := rest[slash:]
		r.handleSwarmRequest(w, req, swarmID, subPath)
		return
	default:
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
	}
}

func (r *SwarmBoardRouter) handleCreateSwarm(w http.ResponseWriter, req *http.Request) {
	if r.hasAdminToken && !r.matchesAdminToken(bearerFromRequest(req)) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	var body CreateSwarmRequest
	if err := json.NewDecoder(io.LimitReader(req.Body, 1<<16)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	swarmID := strings.TrimSpace(body.SwarmID)
	if !validSwarmIDRe.MatchString(swarmID) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid swarm_id"})
		return
	}
	generatedToken := ""
	tok := strings.TrimSpace(body.Token)
	if tok == "" {
		var buf [32]byte
		if _, err := rand.Read(buf[:]); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "generate token: " + err.Error()})
			return
		}
		tok = hex.EncodeToString(buf[:])
		generatedToken = tok
	}
	if err := r.RegisterSwarm(req.Context(), swarmID, tok); err != nil {
		if errors.Is(err, ErrSwarmExists) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, CreateSwarmResponse{
		SwarmID: swarmID,
		Token:   generatedToken,
	})
}

// ErrSwarmExists is returned when attempting to register a swarm_id that
// already exists.
var ErrSwarmExists = errors.New("swarm already exists")

// ErrSwarmNotFound is returned when a requested swarm_id does not exist.
var ErrSwarmNotFound = errors.New("swarm not found")

// RegisterSwarm registers an isolated swarm board with bearer token auth.
func (r *SwarmBoardRouter) RegisterSwarm(ctx context.Context, swarmID, token string) error {
	if !validSwarmIDRe.MatchString(swarmID) {
		return fmt.Errorf("invalid swarm_id %q", swarmID)
	}
	if token == "" {
		return fmt.Errorf("token is required")
	}
	hash := sha256.Sum256([]byte(token))

	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.swarms[swarmID]; exists {
		return fmt.Errorf("%w: %s", ErrSwarmExists, swarmID)
	}

	var store board.Store
	if r.pool != nil {
		tag, err := r.pool.Exec(ctx, `
			INSERT INTO swarm_boards (swarm_id, token_hash)
			VALUES ($1, $2)
			ON CONFLICT (swarm_id) DO NOTHING
		`, swarmID, hex.EncodeToString(hash[:]))
		if err != nil {
			return fmt.Errorf("register swarm in postgres: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("%w: %s", ErrSwarmExists, swarmID)
		}
		ps, err := board.NewPostgresStoreWithOptions(ctx, r.pool, swarmID, board.PostgresOptions{
			SkipSchemaInit: true,
			DisableListen:  true,
		})
		if err != nil {
			return err
		}
		store = ps
	} else {
		store = board.NewMemoryStore()
	}

	r.swarms[swarmID] = &swarmBoardEntry{
		store:     store,
		handler:   NewHTTPServerWithTokenHash(store, nil, hash, nil),
		tokenHash: hash,
	}
	return nil
}

// RegisterSwarmWithCoordinator atomically registers an isolated swarm board
// with distinct worker and coordinator bearer tokens and attaches ctrl for
// coordinator-scoped MCP and REST endpoints.
func (r *SwarmBoardRouter) RegisterSwarmWithCoordinator(
	ctx context.Context,
	swarmID, workerToken, coordToken string,
	ctrl CoordinatorController,
) error {
	if strings.TrimSpace(coordToken) == "" {
		return errors.New("coordinator token is required")
	}
	if ctrl == nil {
		return errors.New("coordinator controller is required")
	}
	workerHash := sha256.Sum256([]byte(workerToken))
	coordHash := sha256.Sum256([]byte(strings.TrimSpace(coordToken)))
	if subtle.ConstantTimeCompare(workerHash[:], coordHash[:]) == 1 {
		return errors.New("coordinator token must be distinct from worker token")
	}
	if err := r.RegisterSwarm(ctx, swarmID, workerToken); err != nil {
		return err
	}
	if err := r.AttachCoordinator(swarmID, coordToken, ctrl); err != nil {
		_ = r.DeleteSwarm(context.WithoutCancel(ctx), swarmID)
		return err
	}
	return nil
}

// AttachCoordinator attaches a scoped coordinator token and controller to an
// already-registered live swarm board.
func (r *SwarmBoardRouter) AttachCoordinator(swarmID, coordToken string, ctrl CoordinatorController) error {
	r.mu.RLock()
	entry, ok := r.swarms[swarmID]
	r.mu.RUnlock()
	if !ok || entry == nil || entry.archived || entry.handler == nil {
		return fmt.Errorf("%w: %s", ErrSwarmNotFound, swarmID)
	}
	return entry.handler.SetCoordinator(coordToken, ctrl)
}

// Store returns the in-process board.Store registered for swarmID, allowing
// in-process callers inside ax-server to mirror board activity without an HTTP hop.
func (r *SwarmBoardRouter) Store(swarmID string) (board.Store, bool) {
	r.mu.RLock()
	entry, ok := r.swarms[swarmID]
	r.mu.RUnlock()
	if !ok || entry == nil || entry.store == nil || entry.archived {
		return nil, false
	}
	return entry.store, true
}

// HasBoard reports whether swarmID has an in-memory live or archived board
// entry tracked by this router.
func (r *SwarmBoardRouter) HasBoard(swarmID string) bool {
	r.mu.RLock()
	entry, ok := r.swarms[swarmID]
	r.mu.RUnlock()
	return ok && entry != nil && entry.store != nil
}

// ReadBoard returns board entries (with seq > sinceSeq matching filter) and
// active file-scope claims for swarmID, including archived/post-mortem boards.
func (r *SwarmBoardRouter) ReadBoard(ctx context.Context, swarmID string, sinceSeq int64, filter board.Filter) ([]board.Entry, []board.Claim, error) {
	if !validSwarmIDRe.MatchString(swarmID) {
		return nil, nil, fmt.Errorf("invalid swarm_id %q", swarmID)
	}
	r.mu.RLock()
	entry, ok := r.swarms[swarmID]
	r.mu.RUnlock()
	if ok && entry != nil && entry.store != nil {
		entries, err := entry.store.Read(ctx, sinceSeq, filter)
		if err != nil {
			return nil, nil, err
		}
		claims, err := entry.store.ListClaims(ctx)
		if err != nil {
			return nil, nil, err
		}
		return entries, claims, nil
	}
	if r.pool == nil {
		return nil, nil, ErrSwarmNotFound
	}
	ps, err := board.NewPostgresStoreWithOptions(ctx, r.pool, swarmID, board.PostgresOptions{
		SkipSchemaInit: true,
		DisableListen:  true,
	})
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = ps.Close() }()
	entries, err := ps.Read(ctx, sinceSeq, filter)
	if err != nil {
		return nil, nil, err
	}
	claims, err := ps.ListClaims(ctx)
	if err != nil {
		return nil, nil, err
	}
	return entries, claims, nil
}

// ArchiveSwarm disables live worker HTTP access for swarmID while retaining
// persisted board entries and claims for post-mortem inspection via ReadBoard.
func (r *SwarmBoardRouter) ArchiveSwarm(ctx context.Context, swarmID string) error {
	r.mu.Lock()
	entry, ok := r.swarms[swarmID]
	if ok && entry != nil && entry.handler != nil {
		entry.handler.ClearCoordinator()
	}
	if r.pool != nil {
		if ok {
			delete(r.swarms, swarmID)
		}
		r.mu.Unlock()
		var errs []error
		if ok && entry != nil && entry.store != nil {
			if err := entry.store.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if _, err := r.pool.Exec(ctx, "DELETE FROM swarm_boards WHERE swarm_id = $1", swarmID); err != nil {
			errs = append(errs, fmt.Errorf("archive swarm registration: %w", err))
		}
		return errors.Join(errs...)
	}
	if ok && entry != nil {
		entry.archived = true
	}
	r.mu.Unlock()
	return nil
}

func (r *SwarmBoardRouter) handleDeleteSwarm(w http.ResponseWriter, req *http.Request, swarmID string) {
	if !validSwarmIDRe.MatchString(swarmID) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid swarm_id"})
		return
	}
	entry, err := r.lookupSwarm(req.Context(), swarmID)
	if err != nil {
		if errors.Is(err, ErrSwarmNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "swarm not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if entry.archived {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "swarm not found"})
		return
	}
	tok := bearerFromRequest(req)
	if !entry.handler.matchesToken(tok) && !r.matchesAdminToken(tok) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if err := r.DeleteSwarm(req.Context(), swarmID); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "swarm_id": swarmID})
}

// DeleteSwarm closes and removes a swarm board and purges its stored data.
func (r *SwarmBoardRouter) DeleteSwarm(ctx context.Context, swarmID string) error {
	r.mu.Lock()
	entry, ok := r.swarms[swarmID]
	if ok {
		if entry != nil && entry.handler != nil {
			entry.handler.ClearCoordinator()
		}
		delete(r.swarms, swarmID)
	}
	r.mu.Unlock()

	var errs []error
	if ok && entry.store != nil {
		if err := entry.store.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if r.pool != nil {
		if _, err := r.pool.Exec(ctx, "DELETE FROM swarm_boards WHERE swarm_id = $1", swarmID); err != nil {
			errs = append(errs, fmt.Errorf("delete swarm registration: %w", err))
		}
		if err := board.DeleteSwarmData(ctx, r.pool, swarmID); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (r *SwarmBoardRouter) handleSwarmRequest(w http.ResponseWriter, req *http.Request, swarmID, subPath string) {
	if !validSwarmIDRe.MatchString(swarmID) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid swarm_id"})
		return
	}
	entry, err := r.lookupSwarm(req.Context(), swarmID)
	if err != nil {
		if errors.Is(err, ErrSwarmNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "swarm not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if entry.archived {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "swarm not found"})
		return
	}
	cloned := req.Clone(req.Context())
	cloned.URL.Path = subPath
	cloned.URL.RawPath = ""
	entry.handler.ServeHTTP(w, cloned)
}

func (r *SwarmBoardRouter) lookupSwarm(ctx context.Context, swarmID string) (*swarmBoardEntry, error) {
	r.mu.RLock()
	entry, ok := r.swarms[swarmID]
	r.mu.RUnlock()
	if ok {
		return entry, nil
	}
	if r.pool == nil {
		return nil, ErrSwarmNotFound
	}

	var hashHex string
	err := r.pool.QueryRow(ctx, "SELECT token_hash FROM swarm_boards WHERE swarm_id = $1", swarmID).Scan(&hashHex)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrSwarmNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("load swarm %s: %w", swarmID, err)
	}
	rawHash, err := hex.DecodeString(hashHex)
	if err != nil || len(rawHash) != sha256.Size {
		return nil, fmt.Errorf("corrupt token hash for swarm %s", swarmID)
	}
	var hash [32]byte
	copy(hash[:], rawHash)

	ps, err := board.NewPostgresStoreWithOptions(ctx, r.pool, swarmID, board.PostgresOptions{
		SkipSchemaInit: true,
		DisableListen:  true,
	})
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	if existing, exists := r.swarms[swarmID]; exists {
		r.mu.Unlock()
		_ = ps.Close()
		return existing, nil
	}
	created := &swarmBoardEntry{
		store:     ps,
		handler:   NewHTTPServerWithTokenHash(ps, nil, hash, nil),
		tokenHash: hash,
	}
	r.swarms[swarmID] = created
	r.mu.Unlock()
	return created, nil
}

func (r *SwarmBoardRouter) matchesAdminToken(tok string) bool {
	if !r.hasAdminToken || tok == "" {
		return false
	}
	gotHash := sha256.Sum256([]byte(tok))
	return subtle.ConstantTimeCompare(gotHash[:], r.adminHash[:]) == 1
}

func bearerFromRequest(req *http.Request) string {
	got, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return ""
	}
	return got
}

// SwarmAdminClient manages swarm board lifecycles on a remote SwarmBoardRouter.
type SwarmAdminClient struct {
	baseURL    string
	adminToken string
	httpClient *http.Client
}

// NewSwarmAdminClient creates a client targeting a SwarmBoardRouter endpoint.
func NewSwarmAdminClient(baseURL, adminToken string) *SwarmAdminClient {
	return &SwarmAdminClient{
		baseURL:    strings.TrimRight(baseURL, "/"),
		adminToken: adminToken,
		httpClient: &http.Client{Timeout: 10 * time.Second},
	}
}

// CreateSwarm registers swarmID with bearer token on the remote router.
func (c *SwarmAdminClient) CreateSwarm(ctx context.Context, swarmID, token string) error {
	raw, err := json.Marshal(CreateSwarmRequest{SwarmID: swarmID, Token: token})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/swarms", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.adminToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.adminToken)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("register swarm %s: http %d: %s", swarmID, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}

// DeleteSwarm deletes swarmID using the swarm's bearer token (or admin token).
func (c *SwarmAdminClient) DeleteSwarm(ctx context.Context, swarmID, token string) error {
	endpoint := c.baseURL + "/v1/swarms/" + url.PathEscape(swarmID)
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint, nil)
	if err != nil {
		return err
	}
	authTok := token
	if authTok == "" {
		authTok = c.adminToken
	}
	if authTok != "" {
		req.Header.Set("Authorization", "Bearer "+authTok)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && resp.StatusCode != http.StatusNotFound {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("delete swarm %s: http %d: %s", swarmID, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}

// SwarmClient returns a board HTTP Client bound to /swarms/<swarmID>.
func (c *SwarmAdminClient) SwarmClient(swarmID, token, worker string) *Client {
	cl := NewClient(c.baseURL+"/swarms/"+url.PathEscape(swarmID), token, worker)
	cl.httpClient = &http.Client{Timeout: 5 * time.Second}
	return cl
}
