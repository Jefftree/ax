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

package service

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/mcp"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

func TestServiceDashboardProviderIntegration(t *testing.T) {
	ctx := context.Background()
	store := NewMemorySwarmStore()
	router := mcp.NewSwarmBoardRouter(mcp.SwarmBoardRouterOptions{})
	defer router.Close()

	svc := New(Options{
		Store:       store,
		BoardRouter: router,
	})
	defer svc.Close()
	router.SetDashboardProvider(svc.DashboardProvider())

	if err := store.CreateSwarm(ctx, &v1alpha1.Swarm{
		Id:               "sw-dashboard-1",
		Atespace:         v1alpha1.DefaultAtespace,
		State:            v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED,
		Mode:             "tournament",
		ResolvedStrategy: "tournament",
		Workers:          3,
		TotalTokens:      90000,
		NonCachedTokens:  35000,
		EstimatedCostUsd: 0.1234,
		Escalated:        true,
		BestWorker:       "synth-escalate",
		BestScore:        1.0,
	}); err != nil {
		t.Fatalf("CreateSwarm: %v", err)
	}
	if err := store.SaveBoard(ctx, v1alpha1.DefaultAtespace, "sw-dashboard-1", []board.Entry{
		{
			Seq:       1,
			Kind:      board.KindArtifact,
			From:      "w-test-spec",
			To:        "@all",
			Body:      "package demo",
			Metadata:  map[string]string{"oracle_file": "swarm_contract_spec_test.go"},
			CreatedAt: time.Now().UTC(),
		},
		{
			Seq:       2,
			Kind:      board.KindFinding,
			From:      "orchestrator",
			To:        "@all",
			Body:      "tournament Round 1 matrix: b1=5/6, b2=4/6; winner=b1",
			CreatedAt: time.Now().UTC(),
		},
	}, nil); err != nil {
		t.Fatalf("SaveBoard: %v", err)
	}

	srv := httptest.NewServer(router)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/v1/ui/swarms")
	if err != nil {
		t.Fatalf("GET /v1/ui/swarms: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/ui/swarms = %d: %s", resp.StatusCode, string(raw))
	}

	var summary mcp.DashboardSummaryResponse
	if err := json.Unmarshal(raw, &summary); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if summary.TotalSwarms != 1 || len(summary.Swarms) != 1 {
		t.Fatalf("expected 1 swarm, got %+v", summary)
	}
	sw := summary.Swarms[0]
	if sw.ID != "sw-dashboard-1" || sw.State != "succeeded" || sw.Strategy != "tournament" ||
		sw.Tokens != 90000 || sw.NonCachedTokens != 35000 || !sw.Escalated ||
		sw.BoardEntryCount != 2 || sw.OracleInjections != 1 {
		t.Fatalf("unexpected swarm summary: %+v", sw)
	}

	bResp, err := http.Get(srv.URL + "/v1/ui/swarms/sw-dashboard-1/board")
	if err != nil {
		t.Fatalf("GET board: %v", err)
	}
	bRaw, _ := io.ReadAll(bResp.Body)
	bResp.Body.Close()
	if bResp.StatusCode != http.StatusOK {
		t.Fatalf("GET board = %d: %s", bResp.StatusCode, string(bRaw))
	}
	var bData mcp.DashboardBoardResponse
	if err := json.Unmarshal(bRaw, &bData); err != nil {
		t.Fatalf("unmarshal board: %v", err)
	}
	if bData.EntryCount != 2 || bData.Entries[0].Category != "oracle" || bData.Entries[1].Category != "matrix" {
		t.Fatalf("unexpected board data: %+v", bData)
	}

	// Verify batched CountBoardSummaryBySwarm counts only real oracle artifacts (not finding logs)
	// and filters expired claims accurately across multiple swarms.
	if err := store.CreateSwarm(ctx, &v1alpha1.Swarm{
		Id:       "sw-dashboard-2",
		Atespace: v1alpha1.DefaultAtespace,
		State:    v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED,
	}); err != nil {
		t.Fatalf("CreateSwarm 2: %v", err)
	}
	if err := store.SaveBoard(ctx, v1alpha1.DefaultAtespace, "sw-dashboard-2", []board.Entry{
		{Seq: 1, Kind: board.KindArtifact, From: "w-test-spec", Body: "package p", Metadata: map[string]string{"oracle_file": "swarm_contract_spec_test.go"}},
		{Seq: 2, Kind: board.KindFinding, From: "orchestrator", Body: "live oracle published swarm_contract_spec_test.go (w-test-spec): asserting=3/3"},
	}, []board.Claim{
		{Path: "active.go", Owner: "b1", ExpiresAt: time.Now().UTC().Add(5 * time.Minute)},
		{Path: "expired.go", Owner: "b2", ExpiresAt: time.Now().UTC().Add(-time.Minute)},
	}); err != nil {
		t.Fatalf("SaveBoard 2: %v", err)
	}

	counter, ok := svc.DashboardProvider().(mcp.DashboardBoardCounter)
	if !ok {
		t.Fatal("expected service DashboardProvider to implement mcp.DashboardBoardCounter")
	}
	counts, err := counter.CountSwarmBoards(ctx, v1alpha1.DefaultAtespace, []string{"sw-dashboard-1", "sw-dashboard-2"})
	if err != nil {
		t.Fatalf("CountSwarmBoards: %v", err)
	}
	if counts["sw-dashboard-1"].EntryCount != 2 || counts["sw-dashboard-1"].OracleInjections != 1 {
		t.Fatalf("sw-dashboard-1 counts = %+v, want entries=2 oracles=1", counts["sw-dashboard-1"])
	}
	if counts["sw-dashboard-2"].EntryCount != 2 || counts["sw-dashboard-2"].OracleInjections != 1 || counts["sw-dashboard-2"].ActiveClaimCount != 1 {
		t.Fatalf("sw-dashboard-2 counts = %+v, want entries=2 oracles=1 activeClaims=1", counts["sw-dashboard-2"])
	}
}
