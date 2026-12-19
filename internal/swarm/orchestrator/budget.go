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

package orchestrator

import (
	"fmt"
	"sync"
	"time"

	"github.com/google/ax/internal/swarm/mcp"
)

// BudgetTracker tracks token, USD cost, and wall-clock consumption across a swarm run.
type BudgetTracker struct {
	mu               sync.Mutex
	maxTokens        int64
	maxWallClock     time.Duration
	maxCostUSD       float64
	tokensUsed       int64
	promptTokens     int64
	outputTokens     int64
	cachedTokens     int64
	thoughtTokens    int64
	estimatedCostUSD float64
	workerCosts      map[string]float64
	startedAt        time.Time
}

// NewBudgetTracker creates a BudgetTracker. Zero limits mean unlimited.
func NewBudgetTracker(maxTokens int64, maxWallClock time.Duration) *BudgetTracker {
	return NewBudgetTrackerWithCost(maxTokens, maxWallClock, 0)
}

// NewBudgetTrackerWithCost creates a BudgetTracker enforcing optional token,
// wall-clock, and USD cost caps. Zero limits mean unlimited.
func NewBudgetTrackerWithCost(maxTokens int64, maxWallClock time.Duration, maxCostUSD float64) *BudgetTracker {
	if maxCostUSD < 0 {
		maxCostUSD = 0
	}
	return &BudgetTracker{
		maxTokens:    maxTokens,
		maxWallClock: maxWallClock,
		maxCostUSD:   maxCostUSD,
		workerCosts:  make(map[string]float64),
		startedAt:    time.Now(),
	}
}

// Add records additional token usage.
func (b *BudgetTracker) Add(tokens int64) {
	if tokens <= 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tokensUsed += tokens
}

// AddResult records total tokens and any available breakdown from res.
func (b *BudgetTracker) AddResult(res WorkerResult) {
	b.AddWorkerResult("", "", res)
}

// AddWorkerResult records tokens and model-attributed USD cost for workerID,
// returning the estimated USD cost added by res.
func (b *BudgetTracker) AddWorkerResult(workerID, model string, res WorkerResult) float64 {
	cost := EstimateWorkerResultCostUSD(model, res)
	b.mu.Lock()
	defer b.mu.Unlock()
	if res.Tokens > 0 {
		b.tokensUsed += res.Tokens
	}
	if res.PromptTokens > 0 {
		b.promptTokens += res.PromptTokens
	}
	if res.OutputTokens > 0 {
		b.outputTokens += res.OutputTokens
	}
	if res.CachedTokens > 0 {
		b.cachedTokens += res.CachedTokens
	}
	if res.ThoughtTokens > 0 {
		b.thoughtTokens += res.ThoughtTokens
	}
	if cost > 0 {
		b.estimatedCostUSD += cost
		if workerID != "" {
			if b.workerCosts == nil {
				b.workerCosts = make(map[string]float64)
			}
			b.workerCosts[workerID] += cost
		}
	}
	return cost
}

// EstimatedCostUSD returns the cumulative estimated USD cost recorded so far.
func (b *BudgetTracker) EstimatedCostUSD() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.estimatedCostUSD
}

// WorkerCosts returns a copy of cumulative estimated USD spend per worker ID.
func (b *BudgetTracker) WorkerCosts() map[string]float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make(map[string]float64, len(b.workerCosts))
	for k, v := range b.workerCosts {
		out[k] = v
	}
	return out
}

// Breakdown returns cumulative prompt, output, cached, and thought tokens.
func (b *BudgetTracker) Breakdown() (prompt, output, cached, thought int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.promptTokens, b.outputTokens, b.cachedTokens, b.thoughtTokens
}

// TokensUsed returns cumulative tokens recorded so far.
func (b *BudgetTracker) TokensUsed() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.tokensUsed
}

// Exceeded reports whether the token, USD cost, or wall-clock limit has been hit.
func (b *BudgetTracker) Exceeded() (bool, string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.maxTokens > 0 && b.tokensUsed >= b.maxTokens {
		return true, fmt.Sprintf("token budget exceeded (%d/%d)", b.tokensUsed, b.maxTokens)
	}
	if b.maxCostUSD > 0 && b.estimatedCostUSD >= b.maxCostUSD {
		return true, fmt.Sprintf("USD budget exceeded ($%.4f/$%.4f)", b.estimatedCostUSD, b.maxCostUSD)
	}
	if b.maxWallClock > 0 && time.Since(b.startedAt) >= b.maxWallClock {
		return true, fmt.Sprintf("wall-clock budget exceeded (%s/%s)", time.Since(b.startedAt).Round(time.Second), b.maxWallClock)
	}
	return false, ""
}

// Snapshot returns an MCP-compatible budget summary.
func (b *BudgetTracker) Snapshot() mcp.BudgetInfo {
	b.mu.Lock()
	defer b.mu.Unlock()
	var rem int64
	if b.maxTokens > 0 {
		rem = max(b.maxTokens-b.tokensUsed, 0)
	}
	return mcp.BudgetInfo{
		TokensUsed:       b.tokensUsed,
		MaxTokens:        b.maxTokens,
		BudgetRemaining:  rem,
		WallClockSec:     int64(time.Since(b.startedAt).Seconds()),
		EstimatedCostUSD: b.estimatedCostUSD,
		MaxCostUSD:       b.maxCostUSD,
	}
}
