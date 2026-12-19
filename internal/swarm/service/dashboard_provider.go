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
	"errors"
	"strings"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/mcp"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

type serviceDashboardProvider struct {
	svc *Service
}

var (
	_ mcp.DashboardProvider     = (*serviceDashboardProvider)(nil)
	_ mcp.DashboardBoardCounter = (*serviceDashboardProvider)(nil)
)

// DashboardProvider returns a read-only mcp.DashboardProvider backed by this
// Service's SwarmStore and live/post-mortem board history.
func (s *Service) DashboardProvider() mcp.DashboardProvider {
	return &serviceDashboardProvider{svc: s}
}

func (p *serviceDashboardProvider) ListSwarmSummaries(ctx context.Context, atespace string, limit int) ([]mcp.DashboardSwarmSummary, error) {
	swarms, err := p.svc.store.ListSwarms(ctx, atespace, v1alpha1.SwarmState_SWARM_STATE_UNSPECIFIED, limit, 0)
	if err != nil {
		return nil, err
	}
	out := make([]mcp.DashboardSwarmSummary, 0, len(swarms))
	for _, sw := range swarms {
		strategy := strings.TrimSpace(sw.GetResolvedStrategy())
		if strategy == "" {
			strategy = strings.TrimSpace(sw.GetMode())
		}
		state := strings.ToLower(strings.TrimPrefix(sw.GetState().String(), "SWARM_STATE_"))
		if state == "" || state == "unspecified" {
			state = "unknown"
		}
		summary := mcp.DashboardSwarmSummary{
			ID:                 sw.GetId(),
			Atespace:           sw.GetAtespace(),
			State:              state,
			Mode:               sw.GetMode(),
			Strategy:           strategy,
			Workers:            sw.GetWorkers(),
			Tokens:             sw.GetTotalTokens(),
			PromptTokens:       sw.GetPromptTokens(),
			OutputTokens:       sw.GetOutputTokens(),
			CachedTokens:       sw.GetCachedTokens(),
			ThoughtTokens:      sw.GetThoughtTokens(),
			NonCachedTokens:    sw.GetNonCachedTokens(),
			BudgetTokens:       sw.GetBudgetTokens(),
			EstimatedCostUSD:   sw.GetEstimatedCostUsd(),
			BudgetUSD:          sw.GetBudgetUsd(),
			Merged:             sw.GetMerged(),
			Rejected:           sw.GetRejected(),
			CancelledSiblings:  sw.GetCancelledSiblings(),
			BestWorker:         sw.GetBestWorker(),
			BestScore:          sw.GetBestScore(),
			Escalated:          sw.GetEscalated(),
			EscalationImproved: sw.GetEscalationImproved(),
			Error:              sw.GetError(),
		}
		if ts := sw.GetCreateTime(); ts != nil {
			summary.CreateTime = ts.AsTime()
		}
		if ts := sw.GetStartTime(); ts != nil {
			summary.StartTime = ts.AsTime()
		}
		if ts := sw.GetFinishTime(); ts != nil {
			summary.FinishTime = ts.AsTime()
		}
		if ts := sw.GetUpdateTime(); ts != nil {
			summary.UpdateTime = ts.AsTime()
		}
		out = append(out, summary)
	}
	return out, nil
}

func (p *serviceDashboardProvider) GetSwarmBoard(ctx context.Context, atespace, swarmID string, sinceSeq int64) ([]board.Entry, []board.Claim, error) {
	entries, claims, err := p.svc.readSwarmBoard(ctx, swarmKey{
		atespace: defaultAtespace(atespace),
		id:       swarmID,
	}, sinceSeq, board.Filter{})
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, nil, mcp.ErrSwarmNotFound
		}
		return nil, nil, err
	}
	return entries, claims, nil
}

func (p *serviceDashboardProvider) CountSwarmBoards(ctx context.Context, atespace string, swarmIDs []string) (map[string]mcp.DashboardBoardCounts, error) {
	out := make(map[string]mcp.DashboardBoardCounts, len(swarmIDs))
	if len(swarmIDs) == 0 {
		return out, nil
	}
	space := defaultAtespace(atespace)
	var storeIDs []string
	for _, id := range swarmIDs {
		key := swarmKey{atespace: space, id: id}
		p.svc.runMu.Lock()
		active := p.svc.activeBoards[key]
		p.svc.runMu.Unlock()
		if active != nil {
			entries, rerr := active.Read(ctx, 0, board.Filter{})
			if rerr == nil {
				claims, cerr := active.ListClaims(ctx)
				if cerr == nil {
					oracles := 0
					for _, e := range entries {
						if e.Kind == board.KindArtifact && strings.TrimSpace(e.Metadata["oracle_file"]) != "" {
							oracles++
						}
					}
					out[id] = mcp.DashboardBoardCounts{
						EntryCount:       len(entries),
						OracleInjections: oracles,
						ActiveClaimCount: len(claims),
					}
					continue
				}
			}
		}
		storeIDs = append(storeIDs, id)
	}
	if len(storeIDs) == 0 {
		return out, nil
	}
	counts, err := p.svc.store.CountBoardSummaryBySwarm(ctx, space, storeIDs)
	if err != nil {
		return nil, err
	}
	for id, c := range counts {
		out[id] = mcp.DashboardBoardCounts{
			EntryCount:       c.EntryCount,
			OracleInjections: c.OracleInjections,
			ActiveClaimCount: c.ActiveClaimCount,
		}
	}
	return out, nil
}
