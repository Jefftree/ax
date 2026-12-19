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

import "strings"

// ModelPricing defines per-million-token USD pricing for a model family.
// PromptTokens reported by backends include CachedTokens, so uncached input
// is computed as max(promptTokens - cachedTokens, 0). ThoughtTokens are billed
// at the OutputPerMillion rate alongside OutputTokens.
type ModelPricing struct {
	Family           string
	InputPerMillion  float64
	CachedPerMillion float64
	OutputPerMillion float64
}

var (
	// PricingGeminiFlash covers Gemini 3 Flash and earlier Flash variants.
	PricingGeminiFlash = ModelPricing{
		Family:           "gemini-flash",
		InputPerMillion:  0.15,
		CachedPerMillion: 0.0375,
		OutputPerMillion: 0.60,
	}
	// PricingGeminiPro covers Gemini 3.1 Pro, gemini-pro-latest, and Pro variants.
	PricingGeminiPro = ModelPricing{
		Family:           "gemini-pro",
		InputPerMillion:  1.25,
		CachedPerMillion: 0.3125,
		OutputPerMillion: 10.00,
	}
	// PricingGemini4 covers Gemini 4 Neon and Gemini 4 Carbon models.
	PricingGemini4 = ModelPricing{
		Family:           "gemini-4",
		InputPerMillion:  1.25,
		CachedPerMillion: 0.3125,
		OutputPerMillion: 10.00,
	}
	// PricingClaude covers Anthropic Claude models.
	PricingClaude = ModelPricing{
		Family:           "claude",
		InputPerMillion:  3.00,
		CachedPerMillion: 0.30,
		OutputPerMillion: 15.00,
	}
	// PricingCodex covers OpenAI Codex / GPT coding models.
	PricingCodex = ModelPricing{
		Family:           "codex",
		InputPerMillion:  2.00,
		CachedPerMillion: 0.50,
		OutputPerMillion: 8.00,
	}
	// PricingFallback is a conservative Pro-tier default for unrecognized models
	// so --budget-usd caps never under-estimate spend on unknown deployments.
	PricingFallback = ModelPricing{
		Family:           "default",
		InputPerMillion:  1.25,
		CachedPerMillion: 0.3125,
		OutputPerMillion: 10.00,
	}
)

// PricingForModel resolves a model identifier (including optional harness or
// provider prefixes such as "agy/gemini-3.1-pro-low" or "models/gemini-3-flash-preview")
// to its USD per-million-token pricing tier.
func PricingForModel(model string) ModelPricing {
	m := strings.ToLower(strings.TrimSpace(model))
	if m == "" {
		return PricingFallback
	}
	if strings.Contains(m, "claude") || strings.Contains(m, "sonnet") || strings.Contains(m, "opus") || strings.Contains(m, "haiku") {
		return PricingClaude
	}
	if strings.Contains(m, "codex") || strings.Contains(m, "gpt-") || strings.Contains(m, "openai") {
		return PricingCodex
	}
	if strings.Contains(m, "flash") {
		return PricingGeminiFlash
	}
	if strings.Contains(m, "gemini-4") || strings.Contains(m, "neon") || strings.Contains(m, "carbon") {
		return PricingGemini4
	}
	if strings.Contains(m, "gemini") {
		return PricingGeminiPro
	}
	return PricingFallback
}

// CostModelHint returns model when non-empty, or falls back to agent when agent
// identifies a priced family (such as "claude" or "codex").
func CostModelHint(model, agent string) string {
	if m := strings.TrimSpace(model); m != "" {
		return m
	}
	switch strings.ToLower(strings.TrimSpace(agent)) {
	case "claude", "codex":
		return strings.ToLower(strings.TrimSpace(agent))
	default:
		return ""
	}
}

// EstimateCostUSD calculates the estimated USD cost for a single turn or
// cumulative token breakdown using PricingForModel(model).
//
// promptTokens is the total input token count (which includes cachedTokens);
// uncached input is billed as max(promptTokens - cachedTokens, 0).
// outputTokens and thoughtTokens are billed together at OutputPerMillion.
func EstimateCostUSD(model string, promptTokens, cachedTokens, outputTokens, thoughtTokens int64) float64 {
	if promptTokens < 0 {
		promptTokens = 0
	}
	if cachedTokens < 0 {
		cachedTokens = 0
	}
	if outputTokens < 0 {
		outputTokens = 0
	}
	if thoughtTokens < 0 {
		thoughtTokens = 0
	}
	uncachedInput := max(promptTokens-cachedTokens, 0)
	totalOutput := outputTokens + thoughtTokens
	if uncachedInput == 0 && cachedTokens == 0 && totalOutput == 0 {
		return 0
	}
	p := PricingForModel(model)
	return (float64(uncachedInput)*p.InputPerMillion +
		float64(cachedTokens)*p.CachedPerMillion +
		float64(totalOutput)*p.OutputPerMillion) / 1_000_000.0
}

// EstimateWorkerResultCostUSD estimates USD cost for a WorkerResult. When only
// aggregate Tokens are reported without a prompt/output breakdown, it applies a
// conservative 80% uncached input / 20% output split.
func EstimateWorkerResultCostUSD(model string, res WorkerResult) float64 {
	if res.PromptTokens > 0 || res.OutputTokens > 0 || res.CachedTokens > 0 || res.ThoughtTokens > 0 {
		return EstimateCostUSD(model, res.PromptTokens, res.CachedTokens, res.OutputTokens, res.ThoughtTokens)
	}
	if res.Tokens <= 0 {
		return 0
	}
	estPrompt := (res.Tokens * 8) / 10
	estOutput := res.Tokens - estPrompt
	return EstimateCostUSD(model, estPrompt, 0, estOutput, 0)
}
