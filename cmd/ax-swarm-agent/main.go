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

// Command ax-swarm-agent runs a minimal, zero-external-dependency Go agent loop
// directly against the Gemini REST API and emits a single JSON result line.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/ax/internal/swarm/fastagent"
)

const thinkingBudgetUnset = -2

func main() {
	defaultTemp := 0.0
	if raw := strings.TrimSpace(os.Getenv("AX_SWARM_TEMP")); raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			defaultTemp = v
		}
	}

	defaultThinkingBudget := thinkingBudgetUnset
	if raw := strings.TrimSpace(os.Getenv("AX_SWARM_THINKING_BUDGET")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil {
			defaultThinkingBudget = v
		}
	}

	defaultMaxTurns := fastagent.DefaultMaxTurns
	if raw := strings.TrimSpace(os.Getenv("AX_SWARM_MAX_TURNS")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			defaultMaxTurns = v
		}
	}

	workDir := flag.String("workdir", defaultEnv("AX_SWARM_WORKDIR", "."), "workspace root directory")
	prompt := flag.String("prompt", "", "task prompt text")
	promptFile := flag.String("prompt-file", "", "path to prompt file, or '-' for stdin (defaults to AX_SWARM_PROMPT env)")
	model := flag.String("model", defaultEnv("AX_SWARM_MODEL", fastagent.DefaultModel), "Gemini model name")
	fallbackModels := flag.String("fallback-models", os.Getenv("AX_SWARM_FALLBACK_MODELS"), "optional comma-separated fallback Gemini models on 429/503 or stream timeout (env: AX_SWARM_FALLBACK_MODELS)")
	temp := flag.Float64("temp", defaultTemp, "sampling temperature")
	thinkingBudget := flag.Int("thinking-budget", defaultThinkingBudget, "optional Gemini thinking budget (0 disables, -1 dynamic)")
	thinkingLevel := flag.String("thinking-level", defaultEnv("AX_SWARM_THINKING_LEVEL", ""), "optional Gemini 3 thinking level (MINIMAL, LOW, MEDIUM, HIGH; overrides --thinking-budget)")
	maxOutputTokens := flag.Int("max-output-tokens", fastagent.DefaultMaxOutputTokens, "max output tokens per request")
	maxTurns := flag.Int("max-turns", defaultMaxTurns, "max model turns")
	maxTokens := flag.Int64("max-tokens", 0, "optional total token budget (0 = unlimited)")
	maxContextChars := flag.Int("max-context-chars", fastagent.DefaultMaxContextChars, "prune older tool outputs above this serialized size")
	allowTextOnly := flag.Bool("allow-text-only", false, "allow plain-text exit without calling any tool")
	preflight := flag.String("preflight", "", "optional shell command that must pass before done() succeeds")
	timeout := flag.Duration("timeout", 10*time.Minute, "overall run timeout (0 = unlimited)")
	reqTimeout := flag.Duration("req-timeout", fastagent.DefaultRequestTimeout, "per-request total HTTP timeout")
	firstByteTimeout := flag.Duration("first-byte-timeout", 0, "first-byte SSE idle timeout waiting for chunk 1 (0 = 60s for LOW/MINIMAL thinking, 90s otherwise)")
	chunkTimeout := flag.Duration("chunk-timeout", fastagent.DefaultChunkTimeout, "per-chunk SSE idle timeout")
	cmdTimeout := flag.Duration("cmd-timeout", 30*time.Second, "per-command execution timeout")
	baseURL := flag.String("base-url", defaultEnv("GEMINI_BASE_URL", fastagent.DefaultBaseURL), "Gemini REST API base URL")
	systemPrompt := flag.String("system-prompt", os.Getenv("AX_SWARM_SYSTEM_PROMPT"), "optional system prompt override (env: AX_SWARM_SYSTEM_PROMPT)")
	boardURL := flag.String("board-url", os.Getenv("AX_SWARM_BOARD_URL"), "optional live swarm board URL (env: AX_SWARM_BOARD_URL)")
	boardToken := flag.String("board-token", os.Getenv("AX_SWARM_BOARD_TOKEN"), "bearer token for the live swarm board (env: AX_SWARM_BOARD_TOKEN)")
	coordURL := flag.String("coord-url", os.Getenv("AX_SWARM_COORD_URL"), "optional coordinator REST base URL (env: AX_SWARM_COORD_URL)")
	coordToken := flag.String("coord-token", os.Getenv("AX_SWARM_COORD_TOKEN"), "scoped coordinator bearer token (env: AX_SWARM_COORD_TOKEN)")
	workerID := flag.String("worker-id", defaultEnv("AX_SWARM_WORKER_ID", os.Getenv("AX_SWARM_WORKER")), "worker identifier for live swarm board attribution (env: AX_SWARM_WORKER_ID)")
	disableLiveOracle := flag.Bool("disable-live-oracle", envBool("AX_SWARM_DISABLE_LIVE_ORACLE"), "disable hot-injection of read-only live oracle test files from the board (env: AX_SWARM_DISABLE_LIVE_ORACLE)")
	allowOracleWrite := flag.Bool("allow-oracle-write", envBool("AX_SWARM_ALLOW_ORACLE_WRITE"), "allow writing swarm_contract*_test.go oracle test files (only for test-writer workers; env: AX_SWARM_ALLOW_ORACLE_WRITE)")
	flag.Parse()

	promptText, err := loadPrompt(*prompt, *promptFile)
	if err != nil {
		emitAndExit(fastagent.Result{Error: err.Error()}, 1)
	}

	var budgetPtr *int
	if *thinkingBudget != thinkingBudgetUnset {
		b := *thinkingBudget
		budgetPtr = &b
	}
	t := *temp

	client, err := fastagent.NewClient(fastagent.ClientConfig{
		BaseURL:          *baseURL,
		Model:            *model,
		FallbackModels:   splitCSV(*fallbackModels),
		ThinkingBudget:   budgetPtr,
		ThinkingLevel:    strings.TrimSpace(*thinkingLevel),
		MaxOutputTokens:  *maxOutputTokens,
		Temperature:      &t,
		Timeout:          *reqTimeout,
		FirstByteTimeout: *firstByteTimeout,
		ChunkTimeout:     *chunkTimeout,
		Log:              os.Stderr,
	})
	if err != nil {
		emitAndExit(fastagent.Result{Error: err.Error()}, 1)
	}

	agent, err := fastagent.New(fastagent.Config{
		Client:            client,
		WorkDir:           *workDir,
		SystemPrompt:      *systemPrompt,
		PreflightCmd:      *preflight,
		CmdTimeout:        *cmdTimeout,
		MaxTurns:          *maxTurns,
		MaxTokens:         *maxTokens,
		MaxContextChars:   *maxContextChars,
		AllowTextOnly:     *allowTextOnly,
		BoardURL:          strings.TrimSpace(*boardURL),
		BoardToken:        strings.TrimSpace(*boardToken),
		CoordURL:          strings.TrimSpace(*coordURL),
		CoordToken:        strings.TrimSpace(*coordToken),
		WorkerID:          strings.TrimSpace(*workerID),
		DisableLiveOracle: *disableLiveOracle,
		AllowOracleWrite:  *allowOracleWrite,
		Log:               os.Stderr,
	})
	if err != nil {
		emitAndExit(fastagent.Result{Error: err.Error()}, 1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	}

	res, runErr := agent.Run(ctx, promptText)
	if runErr != nil {
		if res.Error == "" {
			res.Error = runErr.Error()
		}
		emitAndExit(res, 1)
	}
	emitAndExit(res, 0)
}

func loadPrompt(inline, filePath string) (string, error) {
	if inline != "" {
		return inline, nil
	}
	if filePath == "" {
		filePath = os.Getenv("AX_SWARM_PROMPT")
	}
	if filePath == "-" {
		data, err := io.ReadAll(os.Stdin)
		if err != nil {
			return "", fmt.Errorf("read prompt from stdin: %w", err)
		}
		if len(data) == 0 {
			return "", fmt.Errorf("prompt from stdin is empty")
		}
		return string(data), nil
	}
	if filePath == "" {
		return "", fmt.Errorf("--prompt, --prompt-file, or AX_SWARM_PROMPT is required")
	}
	data, err := os.ReadFile(filePath)
	if err != nil {
		return "", fmt.Errorf("read prompt %s: %w", filePath, err)
	}
	return string(data), nil
}

func emitAndExit(res fastagent.Result, code int) {
	raw, _ := json.Marshal(res)
	fmt.Println(string(raw))
	_ = os.Stdout.Sync()
	os.Exit(code)
}

func defaultEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envBool(key string) bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	return v == "1" || v == "true" || v == "yes"
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if s := strings.TrimSpace(part); s != "" {
			out = append(out, s)
		}
	}
	return out
}
