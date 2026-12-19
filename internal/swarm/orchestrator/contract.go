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
	"context"
	"encoding/json"
	"fmt"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/gate"
)

// ContractPlan is the structured decomposition returned by the coordinator turn
// in contract-first collaborative mode.
type ContractPlan struct {
	SharedTypes string         `json:"shared_types,omitempty"`
	Tasks       []ContractTask `json:"tasks"`
}

// ContractTask defines a single worker assignment and its dependency edges.
type ContractTask struct {
	ID        string   `json:"id"`
	Files     []string `json:"files,omitempty"`
	Contract  string   `json:"contract"`
	DependsOn []string `json:"depends_on,omitempty"`
}

func (o *Orchestrator) useContractFirst() bool {
	if o.cfg.Workers <= 1 {
		return false
	}
	if o.cfg.ContractFirst != nil {
		return *o.cfg.ContractFirst
	}
	return true
}

// planContractFirst runs one short coordinator turn to agree on shared types,
// disjoint file contracts, and dependency waves. On failure or unparseable JSON
// it returns nil so the caller falls back to round-robin decomposition.
func (o *Orchestrator) planContractFirst(
	ctx context.Context,
	pb phaseBudget,
	b board.Store,
	g *gate.Gate,
	budget *BudgetTracker,
	boardURL, token string,
) ([]SubtaskSpec, string, string) {
	if exceeded, _ := budget.Exceeded(); exceeded || ctx.Err() != nil {
		return nil, "", ""
	}
	coordCtx, cancelCoord := withPhaseTimeout(ctx, pb.coordinatorTimeout(time.Now()))
	defer cancelCoord()

	baseSHA := g.BaseSHA()
	wt, err := createWorktree(coordCtx, o.cfg.RepoDir, baseSHA)
	if err != nil {
		return nil, "", ""
	}
	defer removeWorktree(o.cfg.RepoDir, wt)

	files := listRepoFiles(o.cfg.RepoDir)
	starterSection := FormatStarterFiles(o.cfg.RepoDir)
	coordPrompt := buildCoordinatorPrompt(o.cfg.Prompt, files, starterSection, o.cfg.Workers)
	coordAgent := o.agentForRole("coordinator")
	wres, err := o.cfg.Backend.RunWorker(coordCtx, WorkerTask{
		WorkerID:       "coordinator",
		Role:           "coordinator",
		Agent:          coordAgent,
		AllowTextOnly:  true,
		Prompt:         coordPrompt,
		WorkDir:        wt,
		BaseSHA:        baseSHA,
		BoardURL:       boardURL,
		Token:          token,
		Model:          o.cfg.ModelCoordinator,
		FallbackModels: o.fallbackModelsFor(o.cfg.ModelCoordinator),
		Temperature:    o.cfg.Temperature,
		ThinkingBudget: o.cfg.ThinkingBudget,
		ThinkingLevel:  o.thinkingLevelForRole("coordinator"),
		MaxTurns:       o.maxTurnsForRole("coordinator"),
	})
	budget.AddWorkerResult("coordinator", o.costModelHint(o.cfg.ModelCoordinator, coordAgent), wres)
	if err != nil {
		postCoordinatorFallback(ctx, b, "coordinator error: "+err.Error())
		return nil, "", ""
	}

	plan, err := parseContractPlan(wres.Summary)
	if err != nil {
		postCoordinatorFallback(ctx, b, "invalid coordinator JSON: "+err.Error())
		return nil, "", ""
	}

	var committedPath string
	if relPath, content, ok := extractSharedTypesFile(plan.SharedTypes); ok {
		if _, cerr := g.CommitBaseFile(ctx, relPath, content, "swarm(coordinator): add shared types"); cerr == nil {
			committedPath = relPath
		}
	}

	if b != nil {
		if summary := formatContractBoardSummary(plan, committedPath); summary != "" {
			_, _ = b.Post(ctx, board.Entry{
				Kind: board.KindFinding,
				From: "coordinator",
				To:   "@all",
				Body: summary,
			})
		}
	}

	out := make([]SubtaskSpec, 0, len(plan.Tasks))
	for _, ct := range plan.Tasks {
		out = append(out, SubtaskSpec{
			WorkerID:   ct.ID,
			Prompt:     buildContractWorkerPrompt(o.cfg.Prompt, ct, plan.Tasks, plan.SharedTypes, committedPath),
			Contract:   ct.Contract,
			OwnedPaths: ct.Files,
			DependsOn:  ct.DependsOn,
		})
	}
	return out, plan.SharedTypes, committedPath
}

func postCoordinatorFallback(ctx context.Context, b board.Store, reason string) {
	if b == nil {
		return
	}
	_, _ = b.Post(ctx, board.Entry{
		Kind: board.KindFinding,
		From: "orchestrator",
		To:   "@all",
		Body: "contract-first planning fell back to round-robin: " + reason,
	})
}

func buildCoordinatorPrompt(rootPrompt string, files []string, starterSection string, maxWorkers int) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "You are the coordinator for a %d-worker parallel implementation.\n", maxWorkers)
	sb.WriteString("Do NOT write full implementations, do NOT edit files, and do NOT run tests.\n")
	sb.WriteString("Reply with ONLY a single compact JSON object matching this exact schema (no prose outside the JSON):\n")
	sb.WriteString(`{"shared_types": "<go code or '// path.go' followed by go code>", "tasks": [{"id": "w1", "files": ["wal.go"], "contract": "exact exported signatures and behavior", "depends_on": []}]}`)
	sb.WriteString("\n\nRules:\n")
	fmt.Fprintf(&sb, "- Produce at most %d tasks with disjoint file ownership.\n", maxWorkers)
	sb.WriteString("- STRONGLY PREFER a single parallel wave (\"depends_on\": [] on ALL tasks) whenever all files are in the same Go package so all workers and test-writer start together at t=0 without wave-1 starvation. Only set non-empty \"depends_on\" if a task strictly depends on generated files from a different package (no cycles).\n")
	sb.WriteString("- Put ALL shared structs (including EVERY exported and unexported field name/type accessed across files in the package), interfaces, sentinel errors, and constants in \"shared_types\" as valid Go (with a package declaration) ONLY when needed beyond the starter files; otherwise leave \"shared_types\" empty (\"\").\n")
	sb.WriteString("- Do NOT redeclare types or functions that already exist in starter files.\n")
	sb.WriteString("- In every task's \"contract\", explicitly specify EVERY exported AND unexported function/method/helper signature and shared struct field that sibling files will call or reference so all parallel files compile cleanly against each other on the first merge.\n")
	sb.WriteString("- Assign ONLY files in the repository root (/workspace); NEVER propose a nested go.mod or duplicate subdirectory package.\n")
	if starterSection != "" {
		fmt.Fprintf(&sb, "\n%s\n", starterSection)
	} else if len(files) > 0 {
		fmt.Fprintf(&sb, "\nExisting files:\n- %s\n", strings.Join(files, "\n- "))
	} else {
		sb.WriteString("\nExisting files: (none)\n")
	}
	fmt.Fprintf(&sb, "\nTask:\n%s\n", rootPrompt)
	return sb.String()
}

func buildContractWorkerPrompt(rootPrompt string, ct ContractTask, allTasks []ContractTask, sharedTypes, committedPath string) string {
	var sb strings.Builder
	sb.WriteString(rootPrompt)
	if trimmed := strings.TrimSpace(sharedTypes); trimmed != "" {
		if committedPath != "" {
			fmt.Fprintf(&sb, "\n\nShared types contract (already committed in %s; do not redeclare):\n```go\n%s\n```", committedPath, trimmed)
		} else {
			fmt.Fprintf(&sb, "\n\nShared types contract (must match exactly):\n```go\n%s\n```", trimmed)
		}
	}
	if strings.TrimSpace(ct.Contract) != "" {
		fmt.Fprintf(&sb, "\n\nYour contract (%s):\n%s", ct.ID, strings.TrimSpace(ct.Contract))
	}
	var siblings []string
	for _, other := range allTasks {
		if other.ID == ct.ID {
			continue
		}
		oc := strings.TrimSpace(other.Contract)
		if oc == "" && len(other.Files) == 0 {
			continue
		}
		files := strings.Join(other.Files, ", ")
		if files == "" {
			files = "unscoped"
		}
		if oc != "" {
			siblings = append(siblings, fmt.Sprintf("- %s (%s): %s", other.ID, files, oc))
		} else {
			siblings = append(siblings, fmt.Sprintf("- %s (%s)", other.ID, files))
		}
	}
	if len(siblings) > 0 {
		fmt.Fprintf(&sb, "\n\nSibling contracts (do NOT edit their files; match these exact signatures/fields when calling across files):\n%s", strings.Join(siblings, "\n"))
	}
	return sb.String()
}

func parseContractPlan(raw string) (*ContractPlan, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, fmt.Errorf("empty response")
	}
	if idx := strings.Index(s, "```"); idx != -1 {
		rest := s[idx+3:]
		if nl := strings.IndexByte(rest, '\n'); nl != -1 {
			rest = rest[nl+1:]
		}
		if end := strings.Index(rest, "```"); end != -1 {
			s = strings.TrimSpace(rest[:end])
		}
	}
	if !strings.HasPrefix(s, "{") {
		start := strings.IndexByte(s, '{')
		end := strings.LastIndexByte(s, '}')
		if start == -1 || end <= start {
			return nil, fmt.Errorf("no JSON object found")
		}
		s = s[start : end+1]
	}

	var plan ContractPlan
	if err := json.Unmarshal([]byte(s), &plan); err != nil {
		return nil, err
	}
	if len(plan.Tasks) == 0 {
		return nil, fmt.Errorf("plan contains no tasks")
	}
	seen := make(map[string]bool, len(plan.Tasks))
	for i := range plan.Tasks {
		id := strings.TrimSpace(plan.Tasks[i].ID)
		if id == "" {
			id = fmt.Sprintf("worker-%d", i+1)
		}
		if seen[id] {
			return nil, fmt.Errorf("duplicate task id %q", id)
		}
		seen[id] = true
		plan.Tasks[i].ID = id
		if len(plan.Tasks[i].Files) == 0 && strings.TrimSpace(plan.Tasks[i].Contract) == "" {
			return nil, fmt.Errorf("task %q has neither files nor contract", id)
		}
	}
	return &plan, nil
}

// extractSharedTypesFile returns (relPath, content, true) if shared is valid Go
// source (optionally prefixed by a "// path/to/file.go" line). Otherwise false,
// in which case shared is injected into worker prompts without committing.
func extractSharedTypesFile(shared string) (string, string, bool) {
	trimmed := strings.TrimSpace(shared)
	if trimmed == "" {
		return "", "", false
	}
	relPath := "shared_types.go"
	content := trimmed
	if nl := strings.IndexByte(trimmed, '\n'); nl != -1 {
		first := strings.TrimSpace(trimmed[:nl])
		if after, ok := strings.CutPrefix(first, "//"); ok {
			candidate := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(after), "file:"))
			clean := filepath.Clean(candidate)
			if strings.HasSuffix(clean, ".go") && !filepath.IsAbs(clean) && !strings.HasPrefix(clean, "..") && !strings.ContainsAny(clean, " \t") {
				relPath = filepath.ToSlash(clean)
				content = strings.TrimSpace(trimmed[nl+1:])
			}
		}
	}
	if !strings.HasSuffix(content, "\n") {
		content += "\n"
	}
	if _, err := parser.ParseFile(token.NewFileSet(), relPath, content, 0); err != nil {
		return "", "", false
	}
	return relPath, content, true
}

// buildWaves groups subtasks into dependency-ordered parallel waves using
// Kahn's algorithm. Unknown or self dependencies are ignored; any remaining
// tasks involved in a cycle are placed into a final wave so none are dropped.
func buildWaves(subtasks []SubtaskSpec) [][]SubtaskSpec {
	if len(subtasks) == 0 {
		return nil
	}
	byID := make(map[string]int, len(subtasks))
	for i, st := range subtasks {
		byID[st.WorkerID] = i
	}
	inDeg := make([]int, len(subtasks))
	dependents := make([][]int, len(subtasks))
	for i, st := range subtasks {
		seenDep := make(map[int]bool)
		for _, dep := range st.DependsOn {
			j, ok := byID[dep]
			if !ok || j == i || seenDep[j] {
				continue
			}
			seenDep[j] = true
			inDeg[i]++
			dependents[j] = append(dependents[j], i)
		}
	}
	placed := make([]bool, len(subtasks))
	remaining := len(subtasks)
	var waves [][]SubtaskSpec
	for remaining > 0 {
		var waveIdx []int
		for i := range subtasks {
			if !placed[i] && inDeg[i] == 0 {
				waveIdx = append(waveIdx, i)
			}
		}
		if len(waveIdx) == 0 {
			// Cycle: emit all remaining tasks together rather than dropping them.
			var tail []SubtaskSpec
			for i, st := range subtasks {
				if !placed[i] {
					tail = append(tail, st)
				}
			}
			waves = append(waves, tail)
			break
		}
		wave := make([]SubtaskSpec, 0, len(waveIdx))
		for _, i := range waveIdx {
			placed[i] = true
			remaining--
			wave = append(wave, subtasks[i])
		}
		for _, i := range waveIdx {
			for _, depIdx := range dependents[i] {
				inDeg[depIdx]--
			}
		}
		waves = append(waves, wave)
	}
	return waves
}
