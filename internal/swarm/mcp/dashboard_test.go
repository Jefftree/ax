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
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/board"
)

type stubDashboardProvider struct {
	swarms []DashboardSwarmSummary
	boards map[string][]board.Entry
	claims map[string][]board.Claim
}

func (p *stubDashboardProvider) ListSwarmSummaries(_ context.Context, _ string, limit int) ([]DashboardSwarmSummary, error) {
	if limit > 0 && len(p.swarms) > limit {
		return append([]DashboardSwarmSummary(nil), p.swarms[:limit]...), nil
	}
	return append([]DashboardSwarmSummary(nil), p.swarms...), nil
}

func (p *stubDashboardProvider) GetSwarmBoard(_ context.Context, _, swarmID string, sinceSeq int64) ([]board.Entry, []board.Claim, error) {
	entries, ok := p.boards[swarmID]
	if !ok {
		return nil, nil, ErrSwarmNotFound
	}
	var filtered []board.Entry
	for _, e := range entries {
		if e.Seq > sinceSeq {
			filtered = append(filtered, e)
		}
	}
	return filtered, p.claims[swarmID], nil
}

func TestSwarmBoardDashboardEndpointsAndTokenSanitization(t *testing.T) {
	ctx := context.Background()
	const (
		tokenAlpha = "super-secret-swarm-alpha-bearer-999"
		tokenBeta  = "super-secret-swarm-beta-bearer-888"
	)

	provider := &stubDashboardProvider{
		swarms: []DashboardSwarmSummary{
			{
				ID:               "swarm-alpha",
				Atespace:         "default",
				State:            "running",
				Mode:             "tournament",
				Strategy:         "tournament",
				Workers:          3,
				Tokens:           120000,
				NonCachedTokens:  45000,
				EstimatedCostUSD: 0.185,
				Escalated:        true,
				BestWorker:       "b1",
				BestScore:        0.85,
				CreateTime:       time.Now().UTC().Add(-2 * time.Minute),
			},
			{
				ID:               "swarm-historic",
				Atespace:         "default",
				State:            "succeeded",
				Mode:             "auto",
				Strategy:         "tournament",
				Tokens:           80000,
				NonCachedTokens:  30000,
				EstimatedCostUSD: 0.09,
				BestWorker:       "synth-r2",
				BestScore:        1.0,
				CreateTime:       time.Now().UTC().Add(-10 * time.Minute),
			},
		},
		boards: map[string][]board.Entry{
			"swarm-historic": {
				{
					Seq:       1,
					Kind:      board.KindFinding,
					From:      "orchestrator",
					To:        "@all",
					Body:      "tournament Round 1 matrix: b1=5/6, b2=4/6; winner=b1",
					CreatedAt: time.Now().UTC().Add(-9 * time.Minute),
				},
			},
		},
	}

	router := NewSwarmBoardRouter(SwarmBoardRouterOptions{
		DashboardProvider: provider,
	})
	defer router.Close()

	srv := httptest.NewServer(router)
	defer srv.Close()

	admin := NewSwarmAdminClient(srv.URL, "")
	if err := admin.CreateSwarm(ctx, "swarm-alpha", tokenAlpha); err != nil {
		t.Fatalf("CreateSwarm alpha: %v", err)
	}
	if err := admin.CreateSwarm(ctx, "swarm-beta", tokenBeta); err != nil {
		t.Fatalf("CreateSwarm beta: %v", err)
	}

	alphaClient := admin.SwarmClient("swarm-alpha", tokenAlpha, "w-test-spec")
	if _, err := alphaClient.PostEntry(ctx, board.Entry{
		Kind: board.KindArtifact,
		From: "w-test-spec",
		To:   "@all",
		Body: "package demo\nfunc TestOracle(t *testing.T) {}",
		Metadata: map[string]string{
			"oracle_file":   "swarm_contract_spec_test.go",
			"oracle_sha256": "deadbeef1234567890",
			"auth_token":    tokenAlpha,
			"api_key":       "secret-api-key",
		},
	}); err != nil {
		t.Fatalf("post oracle: %v", err)
	}
	if _, err := alphaClient.PostEntry(ctx, board.Entry{
		Kind: board.KindFinding,
		From: "w-review",
		To:   "@all",
		Body: "spec audit found 1 gap (leaked header Bearer " + tokenAlpha + ")",
	}); err != nil {
		t.Fatalf("post audit: %v", err)
	}
	if _, err := alphaClient.ClaimFor(ctx, "b1", []string{"conn.go"}, time.Minute); err != nil {
		t.Fatalf("claim conn.go: %v", err)
	}

	// 1. GET /ui returns HTTP 200 text/html with zero external CDN dependencies.
	uiResp, err := http.Get(srv.URL + "/ui")
	if err != nil {
		t.Fatalf("GET /ui: %v", err)
	}
	uiBodyBytes, _ := io.ReadAll(uiResp.Body)
	uiResp.Body.Close()
	uiBody := string(uiBodyBytes)
	if uiResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /ui status = %d, want 200", uiResp.StatusCode)
	}
	if ct := uiResp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("GET /ui Content-Type = %q, want text/html", ct)
	}
	if csp := uiResp.Header.Get("Content-Security-Policy"); !strings.Contains(csp, "default-src 'none'") {
		t.Fatalf("GET /ui missing strict CSP, got %q", csp)
	}
	if strings.Contains(uiBody, "https://") || strings.Contains(uiBody, "http://") {
		if strings.Contains(uiBody, "cdn.") || strings.Contains(uiBody, "unpkg") || strings.Contains(uiBody, "googleapis.com") {
			t.Fatalf("GET /ui must be zero-CDN, found external URL")
		}
	}
	if !strings.Contains(uiBody, "READ-ONLY") {
		t.Fatalf("GET /ui missing read-only indicator")
	}

	// 2. GET /v1/ui/swarms and GET /v1/ui/summary return sanitized summaries with ZERO tokens leaked.
	for _, endpoint := range []string{"/v1/ui/swarms", "/v1/ui/summary"} {
		resp, err := http.Get(srv.URL + endpoint)
		if err != nil {
			t.Fatalf("GET %s: %v", endpoint, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200: %s", endpoint, resp.StatusCode, string(raw))
		}
		rawStr := string(raw)
		if strings.Contains(rawStr, tokenAlpha) || strings.Contains(rawStr, tokenBeta) || strings.Contains(rawStr, "token_hash") {
			t.Fatalf("GET %s leaked bearer token or hash:\n%s", endpoint, rawStr)
		}

		var summary DashboardSummaryResponse
		if err := json.Unmarshal(raw, &summary); err != nil {
			t.Fatalf("unmarshal %s: %v", endpoint, err)
		}
		// Expect 3 swarms: swarm-alpha + swarm-historic (from provider) + swarm-beta (live router-only).
		if summary.TotalSwarms != 3 || len(summary.Swarms) != 3 {
			t.Fatalf("%s total_swarms=%d len=%d, want 3", endpoint, summary.TotalSwarms, len(summary.Swarms))
		}
		if summary.ActiveSwarms != 2 {
			t.Fatalf("%s active_swarms=%d, want 2 (alpha + beta)", endpoint, summary.ActiveSwarms)
		}
		if summary.TotalTokens != 200000 || summary.TotalNonCachedTokens != 75000 {
			t.Fatalf("%s unexpected token totals: %+v", endpoint, summary)
		}
		if summary.EscalatedSwarms != 1 || summary.TotalOracleInjections != 1 {
			t.Fatalf("%s unexpected escalated/oracle counts: %+v", endpoint, summary)
		}
		byID := make(map[string]DashboardSwarmSummary, len(summary.Swarms))
		for _, sw := range summary.Swarms {
			byID[sw.ID] = sw
		}
		alpha := byID["swarm-alpha"]
		if alpha.BoardEntryCount != 2 || alpha.OracleInjections != 1 || alpha.ActiveClaimCount != 1 || !alpha.Escalated || alpha.Strategy != "tournament" || alpha.Mode != "tournament" {
			t.Fatalf("%s unexpected swarm-alpha summary: %+v", endpoint, alpha)
		}
		hist := byID["swarm-historic"]
		if hist.BoardEntryCount != 1 || hist.State != "succeeded" {
			t.Fatalf("%s unexpected swarm-historic summary: %+v", endpoint, hist)
		}
	}

	// 3. GET /v1/ui/swarms/{id}/board returns categorized, sanitized timeline + claims.
	boardResp, err := http.Get(srv.URL + "/v1/ui/swarms/swarm-alpha/board")
	if err != nil {
		t.Fatalf("GET board: %v", err)
	}
	boardRaw, _ := io.ReadAll(boardResp.Body)
	boardResp.Body.Close()
	if boardResp.StatusCode != http.StatusOK {
		t.Fatalf("GET board status = %d, want 200: %s", boardResp.StatusCode, string(boardRaw))
	}
	if strings.Contains(string(boardRaw), tokenAlpha) || strings.Contains(string(boardRaw), "secret-api-key") {
		t.Fatalf("GET board leaked sensitive token/api_key:\n%s", string(boardRaw))
	}
	var boardData DashboardBoardResponse
	if err := json.Unmarshal(boardRaw, &boardData); err != nil {
		t.Fatalf("unmarshal board: %v", err)
	}
	if boardData.EntryCount != 2 || boardData.OracleInjections != 1 || len(boardData.Claims) != 1 {
		t.Fatalf("unexpected boardData: %+v", boardData)
	}
	if boardData.Entries[0].Category != "oracle" || boardData.Entries[0].Metadata["oracle_file"] != "swarm_contract_spec_test.go" {
		t.Fatalf("expected entry 0 classified as oracle with oracle_file, got %+v", boardData.Entries[0])
	}
	if _, leaked := boardData.Entries[0].Metadata["auth_token"]; leaked {
		t.Fatalf("expected auth_token stripped from metadata: %+v", boardData.Entries[0].Metadata)
	}
	if boardData.Entries[1].Category != "audit" || !strings.Contains(boardData.Entries[1].Body, "Bearer [REDACTED]") {
		t.Fatalf("expected entry 1 classified as audit with bearer redacted, got %+v", boardData.Entries[1])
	}
	if boardData.Claims[0].Path != "conn.go" || boardData.Claims[0].Owner != "b1" {
		t.Fatalf("unexpected claim: %+v", boardData.Claims[0])
	}

	// 4. Read-only enforcement: mutating methods on /ui or /v1/ui/* must fail.
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/ui"},
		{http.MethodDelete, "/v1/ui/swarms"},
		{http.MethodPost, "/v1/ui/swarms/swarm-alpha/board"},
	} {
		req, _ := http.NewRequestWithContext(ctx, tc.method, srv.URL+tc.path, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", tc.method, tc.path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound && resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("%s %s = %d, want 404/405", tc.method, tc.path, resp.StatusCode)
		}
	}

	// 5. Cross-swarm bearer token auth on /swarms/{id}/v1/... remains completely intact.
	cross := admin.SwarmClient("swarm-beta", tokenAlpha, "w1")
	if _, err := cross.ReadEntries(ctx, 0, board.Filter{}); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401 on cross-swarm board read, got %v", err)
	}
	if _, err := cross.Post(ctx, board.KindFinding, "@all", "nope"); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401 on cross-swarm board write, got %v", err)
	}
}

func TestSwarmBoardDashboardOptionalAdminToken(t *testing.T) {
	ctx := context.Background()
	router := NewSwarmBoardRouter(SwarmBoardRouterOptions{
		AdminToken: "admin-dashboard-secret",
	})
	defer router.Close()

	srv := httptest.NewServer(router)
	defer srv.Close()

	admin := NewSwarmAdminClient(srv.URL, "admin-dashboard-secret")
	if err := admin.CreateSwarm(ctx, "s-locked", "swarm-tok-123"); err != nil {
		t.Fatalf("CreateSwarm: %v", err)
	}

	// Static HTML shell is served at GET /ui (no secrets inside).
	uiResp, err := http.Get(srv.URL + "/ui")
	if err != nil {
		t.Fatal(err)
	}
	uiResp.Body.Close()
	if uiResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /ui = %d, want 200", uiResp.StatusCode)
	}

	// JSON endpoints require AdminToken when configured.
	for _, ep := range []string{"/v1/ui/swarms", "/v1/ui/summary", "/v1/ui/swarms/s-locked/board"} {
		resp, err := http.Get(srv.URL + ep)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("unauthenticated GET %s = %d, want 401", ep, resp.StatusCode)
		}

		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+ep, nil)
		req.Header.Set("Authorization", "Bearer admin-dashboard-secret")
		authResp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(authResp.Body)
		authResp.Body.Close()
		if authResp.StatusCode != http.StatusOK {
			t.Fatalf("authenticated GET %s = %d, want 200: %s", ep, authResp.StatusCode, string(raw))
		}
		if strings.Contains(string(raw), "swarm-tok-123") || strings.Contains(string(raw), "admin-dashboard-secret") {
			t.Fatalf("authenticated GET %s leaked secret token:\n%s", ep, string(raw))
		}
	}
}

type batchedCountingDashboardProvider struct {
	stubDashboardProvider
	getBoardCalls   int
	countBoardCalls int
	lastCountIDs    []string
}

func (p *batchedCountingDashboardProvider) GetSwarmBoard(ctx context.Context, atespace, swarmID string, sinceSeq int64) ([]board.Entry, []board.Claim, error) {
	p.getBoardCalls++
	return p.stubDashboardProvider.GetSwarmBoard(ctx, atespace, swarmID, sinceSeq)
}

func (p *batchedCountingDashboardProvider) CountSwarmBoards(_ context.Context, _ string, swarmIDs []string) (map[string]DashboardBoardCounts, error) {
	p.countBoardCalls++
	p.lastCountIDs = append([]string(nil), swarmIDs...)
	out := make(map[string]DashboardBoardCounts, len(swarmIDs))
	for _, id := range swarmIDs {
		entries := p.boards[id]
		oracles := 0
		for _, e := range entries {
			if isOracleBoardEntry(e) {
				oracles++
			}
		}
		out[id] = DashboardBoardCounts{
			EntryCount:       len(entries),
			OracleInjections: oracles,
			ActiveClaimCount: len(p.claims[id]),
		}
	}
	return out, nil
}

func TestSwarmBoardDashboardBatchedCountsAndNoDoubleCountOracles(t *testing.T) {
	provider := &batchedCountingDashboardProvider{
		stubDashboardProvider: stubDashboardProvider{
			swarms: []DashboardSwarmSummary{
				{ID: "sw-1", State: "succeeded", Strategy: "tournament", Workers: 2},
				{ID: "sw-2", State: "failed", Strategy: "tournament", Workers: 3},
				{ID: "sw-3", State: "running", Strategy: "collab", Workers: 2},
			},
			boards: map[string][]board.Entry{
				"sw-1": {
					// Real oracle artifact + accompanying KindFinding announcement must count as 1, NOT 2!
					{
						Seq:      1,
						Kind:     board.KindArtifact,
						From:     "w-test-spec",
						Body:     "package p\nfunc TestSpec(t *testing.T) {}",
						Metadata: map[string]string{"oracle_file": "swarm_contract_spec_test.go"},
					},
					{
						Seq:  2,
						Kind: board.KindFinding,
						From: "orchestrator",
						Body: "live oracle published swarm_contract_spec_test.go (w-test-spec): asserting=4/4",
					},
				},
				"sw-2": {
					{
						Seq:  1,
						Kind: board.KindFinding,
						From: "orchestrator",
						Body: "live oracle disabled",
					},
				},
			},
			claims: map[string][]board.Claim{
				"sw-3": {{Path: "a.go", Owner: "w1", ExpiresAt: time.Now().Add(time.Minute)}},
			},
		},
	}

	router := NewSwarmBoardRouter(SwarmBoardRouterOptions{DashboardProvider: provider})
	defer router.Close()
	srv := httptest.NewServer(router)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/v1/ui/swarms")
	if err != nil {
		t.Fatalf("GET /v1/ui/swarms: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d: %s", resp.StatusCode, string(raw))
	}

	if provider.countBoardCalls != 1 {
		t.Fatalf("CountSwarmBoards calls = %d, want 1 batched call", provider.countBoardCalls)
	}
	if provider.getBoardCalls != 0 {
		t.Fatalf("GetSwarmBoard calls = %d, want 0 (no N+1 full-body reads)", provider.getBoardCalls)
	}
	if len(provider.lastCountIDs) != 3 {
		t.Fatalf("batched IDs = %v, want 3 swarm IDs", provider.lastCountIDs)
	}

	var summary DashboardSummaryResponse
	if err := json.Unmarshal(raw, &summary); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if summary.TotalOracleInjections != 1 {
		t.Fatalf("TotalOracleInjections = %d, want 1 (must not double-count KindFinding log entry)", summary.TotalOracleInjections)
	}
	byID := make(map[string]DashboardSwarmSummary)
	for _, s := range summary.Swarms {
		byID[s.ID] = s
	}
	if byID["sw-1"].BoardEntryCount != 2 || byID["sw-1"].OracleInjections != 1 {
		t.Fatalf("sw-1 counts = %+v, want entries=2 oracles=1", byID["sw-1"])
	}
	if byID["sw-2"].BoardEntryCount != 1 || byID["sw-2"].OracleInjections != 0 {
		t.Fatalf("sw-2 counts = %+v, want entries=1 oracles=0", byID["sw-2"])
	}
	if byID["sw-3"].ActiveClaimCount != 1 {
		t.Fatalf("sw-3 active claims = %d, want 1", byID["sw-3"].ActiveClaimCount)
	}

	// Verify /v1/ui/swarms/sw-1/board also reports OracleInjections=1 (not 2).
	bResp, err := http.Get(srv.URL + "/v1/ui/swarms/sw-1/board")
	if err != nil {
		t.Fatalf("GET board: %v", err)
	}
	bRaw, _ := io.ReadAll(bResp.Body)
	bResp.Body.Close()
	var bData DashboardBoardResponse
	if err := json.Unmarshal(bRaw, &bData); err != nil {
		t.Fatalf("unmarshal board: %v", err)
	}
	if bData.EntryCount != 2 || bData.OracleInjections != 1 {
		t.Fatalf("board response = %+v, want EntryCount=2 OracleInjections=1", bData)
	}

	// Verify dashboard HTML includes DOM fingerprint, details state preservation, and terminal poll skip.
	uiResp, err := http.Get(srv.URL + "/ui")
	if err != nil {
		t.Fatalf("GET /ui: %v", err)
	}
	uiRaw, _ := io.ReadAll(uiResp.Body)
	uiResp.Body.Close()
	uiHTML := string(uiRaw)
	for _, want := range []string{"detailFingerprint", "isTerminalState", "data-entry-key", "lastLoadedBoardTerminal"} {
		if !strings.Contains(uiHTML, want) {
			t.Fatalf("dashboard.html missing %q", want)
		}
	}
}
