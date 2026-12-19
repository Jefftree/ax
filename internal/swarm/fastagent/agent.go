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

package fastagent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const (
	DefaultMaxTurns         = 25
	DefaultMaxContextChars  = 120000
	DefaultKeepRecentTurns  = 4
	minPruneResponseBytes   = 512
	maxInlineStarterBytes   = 64 * 1024
	maxTextOnlyNudges       = 2
	maxTokensNudges         = 2
	stuckLoopHintThreshold  = 3
	stuckLoopAbortThreshold = 5
	stuckLoopMaxStderrChars = 500

	textOnlyNudgePrompt   = "You returned plain text without calling a tool. Call write_files or patch_file to apply your edits to disk, run_cmd to verify, and then call done."
	maxTokensNudgePrompt  = "Your response hit MAX_TOKENS before completing or calling a tool. Keep reasoning brief and immediately emit write_files or patch_file calls."
	stuckLoopRecoveryHint = "You repeated the exact same action/error 3 times. Change strategy, inspect the root cause, or call done with your current best state."

	// DefaultSystemPrompt is tuned for low-turn, high-throughput Go coding swarms.
	DefaultSystemPrompt = `You are a fast, precise Go coding agent operating inside an isolated workspace.
Edit ONLY files in the repository root (/workspace). NEVER create a nested go.mod or duplicate subdirectory package. Run go test ./... at the repo root before finishing.
Minimize turns and token usage:
1. If starter file contents are already inlined in the prompt, start editing immediately without calling list_files or read_files. Otherwise read all relevant starter files in a single read_files call (call list_files only if needed).
2. Plan carefully and write or update all needed files in a single write_files call (or minimal patch_file calls).
3. Run tests once with run_cmd (e.g. "go test -race ./...") at the repo root and fix any failures.
4. As soon as the task is complete and verified, call done immediately with a concise summary (or the exact requested output). No fluff.`

	liveBoardSystemHint = "\n5. Live swarm board is active: call swarm_share_finding whenever you define an unexported helper/struct field, make an interface decision, or uncover a tricky bug/root cause affecting siblings, and heed any [LIVE SWARM BOARD UPDATES] appended to tool responses."
)

// Config configures a fastagent Agent loop.
type Config struct {
	Client           *Client
	WorkDir          string
	SystemPrompt     string
	PreflightCmd     string
	CmdTimeout       time.Duration
	PreflightTimeout time.Duration
	MaxTurns         int
	MaxTokens        int64
	MaxContextChars  int
	KeepRecentTurns  int
	AllowTextOnly    bool
	BoardURL         string
	BoardToken       string
	WorkerID         string
	BoardTimeout     time.Duration
	BoardHTTPClient  *http.Client
	Log              io.Writer
}

// Result is the final JSON-serializable summary of an Agent run.
type Result struct {
	Summary       string `json:"summary,omitempty"`
	Tokens        int64  `json:"tokens"`
	PromptTokens  int64  `json:"prompt_tokens"`
	OutputTokens  int64  `json:"output_tokens"`
	CachedTokens  int64  `json:"cached_tokens"`
	ThoughtTokens int64  `json:"thought_tokens"`
	Turns         int    `json:"turns"`
	Error         string `json:"error,omitempty"`
}

// Agent drives the tool-calling loop against a Gemini Client.
type Agent struct {
	cfg   Config
	tools *toolbox
	board *boardClient
	decls []Tool
}

// New creates an Agent with defaults applied.
func New(cfg Config) (*Agent, error) {
	if cfg.Client == nil {
		return nil, errors.New("fastagent: Client is required")
	}
	bc := newBoardClient(cfg.BoardURL, cfg.BoardToken, cfg.WorkerID, cfg.BoardTimeout, cfg.BoardHTTPClient)
	if cfg.SystemPrompt == "" {
		cfg.SystemPrompt = DefaultSystemPrompt
		if bc != nil {
			cfg.SystemPrompt += liveBoardSystemHint
		}
	}
	if cfg.CmdTimeout <= 0 {
		cfg.CmdTimeout = defaultCmdTime
	}
	if cfg.PreflightTimeout <= 0 {
		cfg.PreflightTimeout = max(2*cfg.CmdTimeout, 60*time.Second)
	}
	if cfg.MaxTurns <= 0 {
		cfg.MaxTurns = DefaultMaxTurns
	}
	if cfg.MaxContextChars <= 0 {
		cfg.MaxContextChars = DefaultMaxContextChars
	}
	if cfg.KeepRecentTurns <= 0 {
		cfg.KeepRecentTurns = DefaultKeepRecentTurns
	}
	tb, err := newToolbox(cfg.WorkDir, cfg.CmdTimeout)
	if err != nil {
		return nil, err
	}
	tb.board = bc
	return &Agent{
		cfg:   cfg,
		tools: tb,
		board: bc,
		decls: toolDeclarations(bc != nil),
	}, nil
}

// Run executes the agent loop for prompt until done, cancellation, or a cap is hit.
func (a *Agent) Run(ctx context.Context, prompt string) (Result, error) {
	initialPrompt := prompt
	if !strings.Contains(initialPrompt, "Existing starter files") {
		if section := formatInlineStarterFiles(a.tools); section != "" {
			initialPrompt = initialPrompt + "\n\n" + section
		}
	}
	contents := []Content{{
		Role:  "user",
		Parts: []Part{{Text: initialPrompt}},
	}}
	preflight := strings.TrimSpace(a.cfg.PreflightCmd)
	dirty := preflight != ""

	var (
		usage                Usage
		turns                int
		consecutiveTextOnly  int
		consecutiveMaxTokens int
		lastTurnFP           string
		repeatCount          int
		lastBoardSeq         int64
	)

	makeResult := func(summary, errMsg string) Result {
		return Result{
			Summary:       summary,
			Tokens:        usage.TotalTokens,
			PromptTokens:  usage.PromptTokens,
			OutputTokens:  usage.OutputTokens,
			CachedTokens:  usage.CachedTokens,
			ThoughtTokens: usage.ThoughtTokens,
			Turns:         turns,
			Error:         errMsg,
		}
	}

	for turn := 1; turn <= a.cfg.MaxTurns; turn++ {
		if err := ctx.Err(); err != nil {
			res := makeResult("", err.Error())
			return res, err
		}
		if a.cfg.MaxTokens > 0 && usage.TotalTokens >= a.cfg.MaxTokens {
			err := fmt.Errorf("token budget exceeded (%d >= %d)", usage.TotalTokens, a.cfg.MaxTokens)
			return makeResult("", err.Error()), err
		}

		pruneContents(contents, a.cfg.MaxContextChars, a.cfg.KeepRecentTurns)

		turnStart := time.Now()
		resp, err := a.cfg.Client.Generate(ctx, a.cfg.SystemPrompt, contents, a.decls)
		turns = turn
		if err != nil {
			if a.cfg.Log != nil {
				_, _ = fmt.Fprintf(a.cfg.Log, "[fastagent] turn=%d dur=%dms err=%q tokens=%d\n", turn, time.Since(turnStart).Milliseconds(), err.Error(), usage.TotalTokens)
			}
			return makeResult("", err.Error()), err
		}
		usage.Add(resp.UsageMetadata)

		finishReason := resp.FinishReason
		if finishReason == "" && len(resp.Candidates) > 0 {
			finishReason = resp.Candidates[0].FinishReason
		}

		modelContent := resp.Candidates[0].Content
		if modelContent.Role == "" {
			modelContent.Role = "model"
		}
		if len(modelContent.Parts) == 0 && strings.EqualFold(finishReason, "MAX_TOKENS") {
			modelContent.Parts = []Part{{Text: "[response truncated at MAX_TOKENS]"}}
		}
		contents = append(contents, modelContent)

		var calls []*FunctionCall
		var textParts []string
		for i := range modelContent.Parts {
			p := &modelContent.Parts[i]
			if p.FunctionCall != nil {
				calls = append(calls, p.FunctionCall)
			} else if p.Text != "" && !p.Thought {
				textParts = append(textParts, p.Text)
			}
		}

		if a.cfg.Log != nil {
			names := make([]string, len(calls))
			for i, fc := range calls {
				names[i] = fc.Name
			}
			toolList := strings.Join(names, ",")
			if toolList == "" {
				toolList = "none"
			}
			logFinish := finishReason
			if logFinish == "" {
				logFinish = "UNKNOWN"
			}
			_, _ = fmt.Fprintf(a.cfg.Log, "[fastagent] turn=%d ttft=%dms dur=%dms tools=%s finish=%s tokens=%d\n", turn, resp.TTFT.Milliseconds(), time.Since(turnStart).Milliseconds(), toolList, logFinish, usage.TotalTokens)
		}

		if len(calls) == 0 {
			lastTurnFP = ""
			repeatCount = 0
			summary := strings.TrimSpace(strings.Join(textParts, "\n"))
			if strings.EqualFold(finishReason, "MAX_TOKENS") {
				consecutiveTextOnly = 0
				consecutiveMaxTokens++
				if consecutiveMaxTokens <= maxTokensNudges {
					if a.cfg.Log != nil {
						_, _ = fmt.Fprintf(a.cfg.Log, "[fastagent] turn=%d nudge=max_tokens count=%d tokens=%d\n", turn, consecutiveMaxTokens, usage.TotalTokens)
					}
					contents = append(contents, Content{
						Role:  "user",
						Parts: []Part{{Text: maxTokensNudgePrompt}},
					})
					continue
				}
				err := errors.New("response hit MAX_TOKENS repeatedly without calling a tool")
				return makeResult(summary, err.Error()), err
			}
			consecutiveMaxTokens = 0
			if !a.cfg.AllowTextOnly {
				consecutiveTextOnly++
				if consecutiveTextOnly <= maxTextOnlyNudges {
					if a.cfg.Log != nil {
						_, _ = fmt.Fprintf(a.cfg.Log, "[fastagent] turn=%d nudge=text_only count=%d tokens=%d\n", turn, consecutiveTextOnly, usage.TotalTokens)
					}
					contents = append(contents, Content{
						Role:  "user",
						Parts: []Part{{Text: textOnlyNudgePrompt}},
					})
					continue
				}
				return makeResult(summary, ""), nil
			}
			if preflight != "" && dirty {
				code, out, timedOut := a.tools.execShell(ctx, preflight, a.cfg.PreflightTimeout)
				if code == 0 && !timedOut {
					return makeResult(summary, ""), nil
				}
				contents = append(contents, Content{
					Role: "user",
					Parts: []Part{{
						Text: fmt.Sprintf("Preflight check %q failed (exit %d). Fix the failure and then call done.\n\n%s", preflight, code, out),
					}},
				})
				continue
			}
			return makeResult(summary, ""), nil
		}
		consecutiveTextOnly = 0
		consecutiveMaxTokens = 0

		// Execute all non-"done" calls in parallel first.
		outcomes := a.tools.executeParallel(ctx, calls)

		batchMutated := false
		batchCoveredPreflight := false
		for i, fc := range calls {
			if fc.Name == "done" {
				continue
			}
			o := outcomes[i]
			if o.mutated {
				batchMutated = true
			}
			if preflight != "" && o.cmdSuccess && cmdCoversPreflight(o.cmd, preflight) {
				batchCoveredPreflight = true
			}
		}
		if batchMutated {
			dirty = true
		} else if batchCoveredPreflight {
			dirty = false
		}

		respParts := make([]Part, 0, len(calls))
		finished := false
		var finalSummary string
		preflightChecked := false
		var preflightCode int
		var preflightOut string
		var preflightTimedOut bool

		for i, fc := range calls {
			if fc.Name != "done" {
				respParts = append(respParts, Part{
					FunctionResponse: &FunctionResponse{
						Name:     fc.Name,
						Response: outcomes[i].response,
					},
				})
				continue
			}
			var args struct {
				Summary string `json:"summary"`
			}
			_ = json.Unmarshal(fc.Args, &args)

			if preflight != "" && dirty {
				if !preflightChecked {
					preflightCode, preflightOut, preflightTimedOut = a.tools.execShell(ctx, preflight, a.cfg.PreflightTimeout)
					preflightChecked = true
				}
				if preflightCode != 0 || preflightTimedOut {
					respMap := map[string]any{
						"status":    "preflight_failed",
						"cmd":       preflight,
						"exit_code": preflightCode,
						"output":    preflightOut,
					}
					if preflightTimedOut {
						respMap["timed_out"] = true
					}
					respParts = append(respParts, Part{
						FunctionResponse: &FunctionResponse{
							Name:     "done",
							Response: respMap,
						},
					})
					continue
				}
				dirty = false
			}

			finished = true
			finalSummary = strings.TrimSpace(args.Summary)
			respParts = append(respParts, Part{
				FunctionResponse: &FunctionResponse{
					Name:     "done",
					Response: map[string]any{"status": "ok"},
				},
			})
		}

		if finished {
			return makeResult(finalSummary, ""), nil
		}

		preflightFailed := preflightChecked && (preflightCode != 0 || preflightTimedOut)
		fp := buildTurnFingerprint(calls, outcomes, preflightFailed, preflightCode, preflightOut)
		if fp != "" && fp == lastTurnFP {
			repeatCount++
		} else {
			lastTurnFP = fp
			repeatCount = 1
		}
		if repeatCount >= stuckLoopAbortThreshold {
			err := errors.New("stuck loop detected")
			if a.cfg.Log != nil {
				_, _ = fmt.Fprintf(a.cfg.Log, "[fastagent] turn=%d abort=stuck_loop repeats=%d tokens=%d\n", turn, repeatCount, usage.TotalTokens)
			}
			return makeResult("", err.Error()), err
		}
		if repeatCount >= stuckLoopHintThreshold && len(respParts) > 0 {
			if a.cfg.Log != nil {
				_, _ = fmt.Fprintf(a.cfg.Log, "[fastagent] turn=%d hint=stuck_loop repeats=%d tokens=%d\n", turn, repeatCount, usage.TotalTokens)
			}
			hint := stuckLoopRecoveryHint
			if repeatCount > stuckLoopHintThreshold {
				hint = fmt.Sprintf("%s (repeated %d times; next identical repeat will abort)", stuckLoopRecoveryHint, repeatCount)
			}
			if lastFR := respParts[len(respParts)-1].FunctionResponse; lastFR != nil {
				if m, ok := lastFR.Response.(map[string]any); ok {
					m["recovery_hint"] = hint
				}
			}
		}

		if a.board != nil && len(respParts) > 0 {
			updates, nextSeq, berr := a.board.fetchUpdates(ctx, lastBoardSeq)
			if berr != nil {
				if a.cfg.Log != nil {
					_, _ = fmt.Fprintf(a.cfg.Log, "[fastagent] turn=%d board_poll_err=%q\n", turn, berr.Error())
				}
			} else {
				if nextSeq > lastBoardSeq {
					lastBoardSeq = nextSeq
				}
				if footer := formatBoardUpdates(updates); footer != "" {
					if lastFR := respParts[len(respParts)-1].FunctionResponse; lastFR != nil {
						if m, ok := lastFR.Response.(map[string]any); ok {
							m["swarm_board_updates"] = footer
						}
					}
					if a.cfg.Log != nil {
						_, _ = fmt.Fprintf(a.cfg.Log, "[fastagent] turn=%d board_updates=%d last_seq=%d\n", turn, len(updates), lastBoardSeq)
					}
				}
			}
		}

		contents = append(contents, Content{
			Role:  "user",
			Parts: respParts,
		})
	}

	err := fmt.Errorf("max turns reached (%d)", a.cfg.MaxTurns)
	return makeResult("", err.Error()), err
}

func formatInlineStarterFiles(tb *toolbox) string {
	files, err := tb.listWorkspaceFiles(tb.root)
	if err != nil || len(files) == 0 {
		return ""
	}
	type entry struct {
		rel     string
		content string
	}
	var (
		inlined   []entry
		total     int
		canInline = true
	)
	for _, f := range files {
		if f == "PROMPT.md" {
			continue
		}
		data, rerr := os.ReadFile(filepath.Join(tb.root, filepath.FromSlash(f)))
		if rerr != nil || bytes.IndexByte(data, 0) != -1 {
			canInline = false
			break
		}
		total += len(data)
		if total > maxInlineStarterBytes {
			canInline = false
			break
		}
		inlined = append(inlined, entry{rel: f, content: string(data)})
	}
	var sb strings.Builder
	sb.WriteString("Existing starter files in /workspace:\n")
	for _, f := range files {
		sb.WriteString("- /workspace/")
		sb.WriteString(f)
		sb.WriteByte('\n')
	}
	if canInline && len(inlined) > 0 {
		sb.WriteString("\nStarter file contents (all inlined below; do not call list_files or read_files on them before editing):\n")
		for _, e := range inlined {
			fmt.Fprintf(&sb, "\n### /workspace/%s\n```\n%s", e.rel, e.content)
			if !strings.HasSuffix(e.content, "\n") {
				sb.WriteByte('\n')
			}
			sb.WriteString("```\n")
		}
	}
	return strings.TrimRight(sb.String(), "\n")
}

func cmdCoversPreflight(cmd, preflight string) bool {
	c := strings.TrimSpace(cmd)
	p := strings.TrimSpace(preflight)
	if p == "" {
		return false
	}
	return c == p || strings.Contains(c, p)
}

var (
	durationTokenRe = regexp.MustCompile(`\b\d+\.\d+s\b`)
	multiSpaceRe    = regexp.MustCompile(`\s+`)
)

func normalizeJSON(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "{}"
	}
	var v any
	if err := json.Unmarshal(trimmed, &v); err != nil {
		return string(trimmed)
	}
	b, err := json.Marshal(v)
	if err != nil {
		return string(trimmed)
	}
	return string(b)
}

func normalizeOutputPrefix(s string, maxChars int) string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return ""
	}
	if maxChars > 0 && len(trimmed) > maxChars {
		trimmed = trimmed[:maxChars]
	}
	trimmed = durationTokenRe.ReplaceAllString(trimmed, "<T>s")
	trimmed = multiSpaceRe.ReplaceAllString(trimmed, " ")
	return strings.TrimSpace(trimmed)
}

func buildTurnFingerprint(calls []*FunctionCall, outcomes []toolOutcome, preflightFailed bool, preflightCode int, preflightOut string) string {
	if len(calls) == 0 {
		return ""
	}
	h := sha256.New()
	for i, fc := range calls {
		_, _ = fmt.Fprintf(h, "%s\x00%s\x00", fc.Name, normalizeJSON(fc.Args))
		switch fc.Name {
		case "run_cmd":
			errText := outcomes[i].stderr
			if strings.TrimSpace(errText) == "" {
				errText = outcomes[i].output
			}
			_, _ = fmt.Fprintf(h, "rc=%d\x00%s\x00", outcomes[i].exitCode, normalizeOutputPrefix(errText, stuckLoopMaxStderrChars))
		case "done":
			if preflightFailed {
				_, _ = fmt.Fprintf(h, "pf=%d\x00%s\x00", preflightCode, normalizeOutputPrefix(preflightOut, stuckLoopMaxStderrChars))
			}
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

// pruneContents replaces older large read_files/run_cmd tool responses with
// compact "[pruned: N bytes]" markers once serialized conversation size exceeds
// maxChars. It preserves contents[0] (the user prompt), the most recent
// keepRecentTurns*2 messages, and all write/patch calls and responses.
func pruneContents(contents []Content, maxChars, keepRecentTurns int) {
	if maxChars <= 0 {
		return
	}
	keepTail := keepRecentTurns * 2
	cutoff := len(contents) - keepTail
	if cutoff <= 1 {
		return
	}

	sizes := make([]int, len(contents))
	total := 0
	for i := range contents {
		raw, _ := json.Marshal(contents[i])
		sizes[i] = len(raw)
		total += len(raw)
	}
	if total <= maxChars {
		return
	}

	for i := 1; i < cutoff && total > maxChars; i++ {
		if contents[i].Role != "user" {
			continue
		}
		changed := false
		for j := range contents[i].Parts {
			fr := contents[i].Parts[j].FunctionResponse
			if fr == nil || (fr.Name != "read_files" && fr.Name != "run_cmd") {
				continue
			}
			raw, err := json.Marshal(fr.Response)
			if err != nil || len(raw) <= minPruneResponseBytes {
				continue
			}
			var savedBoardUpdates any
			if m, ok := fr.Response.(map[string]any); ok {
				if _, already := m["pruned"]; already {
					continue
				}
				savedBoardUpdates = m["swarm_board_updates"]
			}
			pruned := map[string]any{
				"pruned": fmt.Sprintf("[pruned: %d bytes]", len(raw)),
			}
			if savedBoardUpdates != nil {
				pruned["swarm_board_updates"] = savedBoardUpdates
			}
			fr.Response = pruned
			changed = true
		}
		if changed {
			raw, _ := json.Marshal(contents[i])
			total -= sizes[i] - len(raw)
			sizes[i] = len(raw)
		}
	}
}
