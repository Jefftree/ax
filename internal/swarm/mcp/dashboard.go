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
	"context"
	_ "embed"
	"errors"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/ax/internal/swarm/board"
)

//go:embed dashboard.html
var dashboardHTML []byte

const (
	defaultDashboardSwarmLimit = 50
	maxDashboardSwarmLimit     = 200
	maxDashboardBodyBytes      = 16 * 1024
	dashboardCSP               = "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src 'self' data:"
)

var bearerValueRe = regexp.MustCompile(`(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{4,}`)

// DashboardBoardCounts holds lightweight aggregate board counts for one swarm
// without loading full board entry bodies.
type DashboardBoardCounts struct {
	EntryCount       int
	OracleInjections int
	ActiveClaimCount int
}

// DashboardProvider supplies read-only swarm summaries and persisted board
// history to the embedded /ui dashboard on SwarmBoardRouter.
type DashboardProvider interface {
	ListSwarmSummaries(ctx context.Context, atespace string, limit int) ([]DashboardSwarmSummary, error)
	GetSwarmBoard(ctx context.Context, atespace, swarmID string, sinceSeq int64) ([]board.Entry, []board.Claim, error)
}

// DashboardBoardCounter is an optional extension to DashboardProvider that
// computes batched entry, oracle, and active claim counts for multiple swarms
// in a single query, avoiding N+1 full-body reads on /v1/ui/swarms.
type DashboardBoardCounter interface {
	CountSwarmBoards(ctx context.Context, atespace string, swarmIDs []string) (map[string]DashboardBoardCounts, error)
}

// DashboardSwarmSummary is a sanitized, read-only operational summary of one
// swarm run returned by GET /v1/ui/swarms and GET /v1/ui/summary. Bearer
// tokens, token hashes, and credentials are never included.
type DashboardSwarmSummary struct {
	ID                 string    `json:"id"`
	Atespace           string    `json:"atespace,omitempty"`
	State              string    `json:"state"`
	Mode               string    `json:"mode,omitempty"`
	Strategy           string    `json:"strategy,omitempty"`
	Workers            int32     `json:"workers,omitempty"`
	Tokens             int64     `json:"tokens"`
	PromptTokens       int64     `json:"prompt_tokens,omitempty"`
	OutputTokens       int64     `json:"output_tokens,omitempty"`
	CachedTokens       int64     `json:"cached_tokens,omitempty"`
	ThoughtTokens      int64     `json:"thought_tokens,omitempty"`
	NonCachedTokens    int64     `json:"non_cached_tokens"`
	BudgetTokens       int64     `json:"budget_tokens,omitempty"`
	EstimatedCostUSD   float64   `json:"estimated_cost_usd"`
	BudgetUSD          float64   `json:"budget_usd,omitempty"`
	Merged             int32     `json:"merged,omitempty"`
	Rejected           int32     `json:"rejected,omitempty"`
	CancelledSiblings  int32     `json:"cancelled_siblings,omitempty"`
	BestWorker         string    `json:"best_worker,omitempty"`
	BestScore          float64   `json:"best_score,omitempty"`
	Escalated          bool      `json:"escalated"`
	EscalationImproved bool      `json:"escalation_improved,omitempty"`
	Error              string    `json:"error,omitempty"`
	BoardEntryCount    int       `json:"board_entry_count"`
	OracleInjections   int       `json:"oracle_injections"`
	ActiveClaimCount   int       `json:"active_claim_count"`
	CreateTime         time.Time `json:"create_time,omitempty"`
	StartTime          time.Time `json:"start_time,omitempty"`
	FinishTime         time.Time `json:"finish_time,omitempty"`
	UpdateTime         time.Time `json:"update_time,omitempty"`
}

// DashboardSummaryResponse is the JSON payload returned by GET /v1/ui/swarms
// and GET /v1/ui/summary.
type DashboardSummaryResponse struct {
	GeneratedAt           time.Time               `json:"generated_at"`
	TotalSwarms           int                     `json:"total_swarms"`
	ActiveSwarms          int                     `json:"active_swarms"`
	TotalTokens           int64                   `json:"total_tokens"`
	TotalNonCachedTokens  int64                   `json:"total_non_cached_tokens"`
	TotalEstimatedCostUSD float64                 `json:"total_estimated_cost_usd"`
	EscalatedSwarms       int                     `json:"escalated_swarms"`
	TotalOracleInjections int                     `json:"total_oracle_injections"`
	Swarms                []DashboardSwarmSummary `json:"swarms"`
}

// DashboardBoardEntry is a sanitized board timeline item for the read-only UI.
type DashboardBoardEntry struct {
	Seq           int64             `json:"seq"`
	Kind          board.Kind        `json:"kind"`
	Category      string            `json:"category"`
	From          string            `json:"from"`
	To            string            `json:"to,omitempty"`
	Body          string            `json:"body"`
	BodyTruncated bool              `json:"body_truncated,omitempty"`
	Metadata      map[string]string `json:"metadata,omitempty"`
	CreatedAt     time.Time         `json:"created_at"`
}

// DashboardBoardResponse is returned by GET /v1/ui/swarms/{id}/board.
type DashboardBoardResponse struct {
	SwarmID          string                `json:"swarm_id"`
	EntryCount       int                   `json:"entry_count"`
	OracleInjections int                   `json:"oracle_injections"`
	Entries          []DashboardBoardEntry `json:"entries"`
	Claims           []board.Claim         `json:"claims"`
}

// SetDashboardProvider attaches a read-only swarm summary/history provider to
// this router for the embedded /ui dashboard.
func (r *SwarmBoardRouter) SetDashboardProvider(p DashboardProvider) {
	r.mu.Lock()
	r.dashboardProvider = p
	r.mu.Unlock()
}

func (r *SwarmBoardRouter) getDashboardProvider() DashboardProvider {
	r.mu.RLock()
	p := r.dashboardProvider
	r.mu.RUnlock()
	return p
}

func (r *SwarmBoardRouter) handleDashboardUI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", dashboardCSP)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(dashboardHTML)
}

func (r *SwarmBoardRouter) handleDashboardSwarms(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if r.hasAdminToken && !r.matchesAdminToken(bearerFromRequest(req)) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}

	limit := defaultDashboardSwarmLimit
	if raw := strings.TrimSpace(req.URL.Query().Get("limit")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid limit"})
			return
		}
		if parsed > maxDashboardSwarmLimit {
			parsed = maxDashboardSwarmLimit
		}
		limit = parsed
	}
	atespace := strings.TrimSpace(req.URL.Query().Get("atespace"))

	ctx := req.Context()
	provider := r.getDashboardProvider()

	var summaries []DashboardSwarmSummary
	seen := make(map[string]int)
	if provider != nil {
		list, err := provider.ListSwarmSummaries(ctx, atespace, limit)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		for _, item := range list {
			item.Error = redactBearerTokens(item.Error)
			seen[item.ID] = len(summaries)
			summaries = append(summaries, item)
		}
	}

	// Merge any live or archived boards tracked directly by SwarmBoardRouter
	// (e.g., standalone router or CLI-registered swarms without a SwarmStore).
	routerIDs := r.snapshotSwarmIDs(ctx, limit)
	for _, info := range routerIDs {
		if _, exists := seen[info.id]; exists {
			continue
		}
		if len(summaries) >= limit {
			break
		}
		st := "running"
		if info.archived {
			st = "archived"
		}
		seen[info.id] = len(summaries)
		summaries = append(summaries, DashboardSwarmSummary{
			ID:       info.id,
			State:    st,
			Strategy: "board",
		})
	}

	// Enrich every summary with batched board entry count, oracle injection count,
	// and active claims count without fetching full entry payloads or leaking tokens.
	swarmIDs := make([]string, 0, len(summaries))
	for _, item := range summaries {
		swarmIDs = append(swarmIDs, item.ID)
	}
	boardCounts := r.countDashboardBoards(ctx, atespace, swarmIDs, provider)

	resp := DashboardSummaryResponse{
		GeneratedAt: time.Now().UTC(),
		Swarms:      make([]DashboardSwarmSummary, 0, len(summaries)),
	}
	for _, item := range summaries {
		if c, ok := boardCounts[item.ID]; ok {
			item.BoardEntryCount = c.EntryCount
			item.ActiveClaimCount = c.ActiveClaimCount
			item.OracleInjections = c.OracleInjections
		}

		resp.TotalSwarms++
		if isActiveDashboardState(item.State) {
			resp.ActiveSwarms++
		}
		resp.TotalTokens += item.Tokens
		resp.TotalNonCachedTokens += item.NonCachedTokens
		resp.TotalEstimatedCostUSD += item.EstimatedCostUSD
		if item.Escalated {
			resp.EscalatedSwarms++
		}
		resp.TotalOracleInjections += item.OracleInjections
		resp.Swarms = append(resp.Swarms, item)
	}

	writeJSON(w, http.StatusOK, resp)
}

func (r *SwarmBoardRouter) handleDashboardSwarmSubresource(w http.ResponseWriter, req *http.Request, rest string) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if r.hasAdminToken && !r.matchesAdminToken(bearerFromRequest(req)) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}

	swarmID, subPath, ok := strings.Cut(rest, "/")
	if !ok || subPath != "board" {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	if !validSwarmIDRe.MatchString(swarmID) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid swarm_id"})
		return
	}

	var sinceSeq int64
	if raw := strings.TrimSpace(req.URL.Query().Get("since_seq")); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid since_seq"})
			return
		}
		sinceSeq = v
	}
	atespace := strings.TrimSpace(req.URL.Query().Get("atespace"))

	entries, claims, err := r.readDashboardBoard(req.Context(), atespace, swarmID, sinceSeq, r.getDashboardProvider())
	if err != nil {
		if errors.Is(err, ErrSwarmNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "swarm not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	outEntries := make([]DashboardBoardEntry, 0, len(entries))
	oracles := 0
	for _, e := range entries {
		if isOracleBoardEntry(e) {
			oracles++
		}
		outEntries = append(outEntries, sanitizeDashboardEntry(e))
	}
	if claims == nil {
		claims = []board.Claim{}
	}

	writeJSON(w, http.StatusOK, DashboardBoardResponse{
		SwarmID:          swarmID,
		EntryCount:       len(outEntries),
		OracleInjections: oracles,
		Entries:          outEntries,
		Claims:           claims,
	})
}

type routerSwarmInfo struct {
	id       string
	archived bool
}

func (r *SwarmBoardRouter) snapshotSwarmIDs(ctx context.Context, limit int) []routerSwarmInfo {
	r.mu.RLock()
	seen := make(map[string]routerSwarmInfo, len(r.swarms))
	for id, entry := range r.swarms {
		seen[id] = routerSwarmInfo{id: id, archived: entry != nil && entry.archived}
	}
	r.mu.RUnlock()

	if r.pool != nil {
		rows, err := r.pool.Query(ctx, "SELECT swarm_id FROM swarm_boards ORDER BY swarm_id ASC LIMIT $1", limit)
		if err == nil {
			defer rows.Close()
			for rows.Next() {
				var id string
				if scanErr := rows.Scan(&id); scanErr == nil && id != "" {
					if _, ok := seen[id]; !ok {
						seen[id] = routerSwarmInfo{id: id, archived: false}
					}
				}
			}
		}
	}

	out := make([]routerSwarmInfo, 0, len(seen))
	for _, info := range seen {
		out = append(out, info)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].archived != out[j].archived {
			return !out[i].archived
		}
		return out[i].id < out[j].id
	})
	return out
}

func (r *SwarmBoardRouter) countDashboardBoards(ctx context.Context, atespace string, swarmIDs []string, provider DashboardProvider) map[string]DashboardBoardCounts {
	out := make(map[string]DashboardBoardCounts, len(swarmIDs))
	if len(swarmIDs) == 0 {
		return out
	}

	// When backed by Postgres, count all swarms in a single batched query
	// (letting a DashboardBoardCounter inspect in-memory active boards first).
	if r.pool != nil {
		if counter, ok := provider.(DashboardBoardCounter); ok {
			if counts, err := counter.CountSwarmBoards(ctx, atespace, swarmIDs); err == nil {
				return counts
			}
		}
		if counts, err := r.countPostgresBoards(ctx, swarmIDs); err == nil {
			return counts
		}
	}

	// For in-memory router boards, read directly from RAM; batch the remaining
	// provider-backed IDs through DashboardBoardCounter when available.
	var remaining []string
	for _, id := range swarmIDs {
		if r.pool == nil && r.HasBoard(id) {
			if entries, claims, err := r.ReadBoard(ctx, id, 0, board.Filter{}); err == nil {
				out[id] = summarizeBoardCounts(entries, claims)
				continue
			}
		}
		remaining = append(remaining, id)
	}
	if len(remaining) == 0 {
		return out
	}

	if counter, ok := provider.(DashboardBoardCounter); ok {
		if counts, err := counter.CountSwarmBoards(ctx, atespace, remaining); err == nil {
			for id, c := range counts {
				out[id] = c
			}
			return out
		}
	}

	// Fallback for legacy DashboardProvider implementations that do not
	// implement DashboardBoardCounter.
	for _, id := range remaining {
		if entries, claims, err := r.readDashboardBoard(ctx, atespace, id, 0, provider); err == nil {
			out[id] = summarizeBoardCounts(entries, claims)
		}
	}
	return out
}

func (r *SwarmBoardRouter) countPostgresBoards(ctx context.Context, swarmIDs []string) (map[string]DashboardBoardCounts, error) {
	out := make(map[string]DashboardBoardCounts, len(swarmIDs))
	if r.pool == nil || len(swarmIDs) == 0 {
		return out, nil
	}
	rows, err := r.pool.Query(ctx, `
		SELECT
			swarm_id,
			COUNT(*)::int,
			COUNT(*) FILTER (
				WHERE kind = 'artifact'
				  AND NULLIF(btrim(COALESCE(metadata->>'oracle_file', '')), '') IS NOT NULL
			)::int
		FROM swarm_board_entries
		WHERE swarm_id = ANY($1)
		GROUP BY swarm_id
	`, swarmIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var entries, oracles int
		if err := rows.Scan(&id, &entries, &oracles); err != nil {
			return nil, err
		}
		c := out[id]
		c.EntryCount = entries
		c.OracleInjections = oracles
		out[id] = c
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	claimRows, err := r.pool.Query(ctx, `
		SELECT swarm_id, COUNT(*)::int
		FROM swarm_board_claims
		WHERE swarm_id = ANY($1) AND expires_at > now()
		GROUP BY swarm_id
	`, swarmIDs)
	if err != nil {
		return nil, err
	}
	defer claimRows.Close()
	for claimRows.Next() {
		var id string
		var claims int
		if err := claimRows.Scan(&id, &claims); err != nil {
			return nil, err
		}
		c := out[id]
		c.ActiveClaimCount = claims
		out[id] = c
	}
	if err := claimRows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func summarizeBoardCounts(entries []board.Entry, claims []board.Claim) DashboardBoardCounts {
	oracles := 0
	for _, e := range entries {
		if isOracleBoardEntry(e) {
			oracles++
		}
	}
	return DashboardBoardCounts{
		EntryCount:       len(entries),
		OracleInjections: oracles,
		ActiveClaimCount: len(claims),
	}
}

func (r *SwarmBoardRouter) readDashboardBoard(ctx context.Context, atespace, swarmID string, sinceSeq int64, provider DashboardProvider) ([]board.Entry, []board.Claim, error) {
	if r.HasBoard(swarmID) {
		return r.ReadBoard(ctx, swarmID, sinceSeq, board.Filter{})
	}
	if provider != nil {
		entries, claims, err := provider.GetSwarmBoard(ctx, atespace, swarmID, sinceSeq)
		if err == nil {
			return entries, claims, nil
		}
		if !errors.Is(err, ErrSwarmNotFound) {
			return nil, nil, err
		}
	}
	if r.pool != nil {
		return r.ReadBoard(ctx, swarmID, sinceSeq, board.Filter{})
	}
	return nil, nil, ErrSwarmNotFound
}

func isActiveDashboardState(state string) bool {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "running", "pending":
		return true
	default:
		return false
	}
}

func isOracleBoardEntry(e board.Entry) bool {
	return e.Kind == board.KindArtifact && strings.TrimSpace(e.Metadata["oracle_file"]) != ""
}

func classifyDashboardEntry(e board.Entry) string {
	if e.Kind == board.KindArtifact && strings.TrimSpace(e.Metadata["oracle_file"]) != "" {
		return "oracle"
	}
	lower := strings.ToLower(e.Body)
	if strings.Contains(lower, "tournament round 1 matrix:") ||
		strings.Contains(lower, "tournament winner ") ||
		strings.Contains(lower, "improved tournament winner") ||
		strings.Contains(lower, "early-pass short-circuit") {
		return "matrix"
	}
	if e.From == "w-review" ||
		strings.Contains(lower, "spec audit") ||
		strings.Contains(lower, "audit gap") ||
		strings.Contains(lower, "integrator-audit") {
		return "audit"
	}
	if strings.Contains(lower, "escalating to synth-escalate") ||
		strings.Contains(lower, "synth-escalate") ||
		strings.Contains(lower, "salvaged partial diff") ||
		strings.Contains(lower, "straggler quorum") {
		return "escalation"
	}
	if strings.Contains(lower, "live oracle") {
		return "oracle"
	}
	switch e.Kind {
	case board.KindMessage:
		return "message"
	case board.KindArtifact:
		return "artifact"
	default:
		return "finding"
	}
}

func sanitizeDashboardEntry(e board.Entry) DashboardBoardEntry {
	body := redactBearerTokens(e.Body)
	truncated := false
	if len(body) > maxDashboardBodyBytes {
		body = body[:maxDashboardBodyBytes]
		truncated = true
	}
	return DashboardBoardEntry{
		Seq:           e.Seq,
		Kind:          e.Kind,
		Category:      classifyDashboardEntry(e),
		From:          e.From,
		To:            e.To,
		Body:          body,
		BodyTruncated: truncated,
		Metadata:      sanitizeDashboardMetadata(e.Metadata),
		CreatedAt:     e.CreatedAt,
	}
}

func sanitizeDashboardMetadata(meta map[string]string) map[string]string {
	if len(meta) == 0 {
		return nil
	}
	var out map[string]string
	for k, v := range meta {
		if isSensitiveMetadataKey(k) {
			continue
		}
		if out == nil {
			out = make(map[string]string, len(meta))
		}
		out[k] = redactBearerTokens(v)
	}
	return out
}

func isSensitiveMetadataKey(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	for _, marker := range []string{
		"token", "secret", "password", "passwd", "authorization",
		"api_key", "apikey", "credential", "bearer", "cookie", "private_key",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

func redactBearerTokens(s string) string {
	if s == "" {
		return s
	}
	return bearerValueRe.ReplaceAllString(s, "Bearer [REDACTED]")
}
