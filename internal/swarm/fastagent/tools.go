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
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	maxReadFileBytes       = 32 * 1024
	maxCmdOutBytes         = 12 * 1024
	goTestCompactThreshold = 4 * 1024
	readDedupWindowTurns   = 6
	defaultCmdTime         = 35 * time.Second
	maxGoTestTimeout       = 20 * time.Second
)

func toolDeclarations(includeBoard, includeCoord bool) []Tool {
	decls := []FunctionDeclaration{
		{
			Name:        "read_files",
			Description: "Read one or more files in a single call. Paths are relative to the workspace root. Optional 1-indexed inclusive start_line/end_line slice each file.",
			Parameters: map[string]any{
				"type": "OBJECT",
				"properties": map[string]any{
					"paths": map[string]any{
						"type":        "ARRAY",
						"items":       map[string]any{"type": "STRING"},
						"description": "Relative file paths to read.",
					},
					"start_line": map[string]any{
						"type":        "INTEGER",
						"description": "Optional 1-indexed starting line (inclusive).",
					},
					"end_line": map[string]any{
						"type":        "INTEGER",
						"description": "Optional 1-indexed ending line (inclusive).",
					},
				},
				"required": []string{"paths"},
			},
		},
		{
			Name:        "write_files",
			Description: "Create or overwrite one or more files in a single call, creating parent directories automatically.",
			Parameters: map[string]any{
				"type": "OBJECT",
				"properties": map[string]any{
					"files": map[string]any{
						"type": "ARRAY",
						"items": map[string]any{
							"type": "OBJECT",
							"properties": map[string]any{
								"path":    map[string]any{"type": "STRING"},
								"content": map[string]any{"type": "STRING"},
							},
							"required": []string{"path", "content"},
						},
						"description": "Files to write.",
					},
				},
				"required": []string{"files"},
			},
		},
		{
			Name:        "patch_file",
			Description: "Replace one exact unique substring in a file. Fails if old_str is not found or matches more than once.",
			Parameters: map[string]any{
				"type": "OBJECT",
				"properties": map[string]any{
					"path":    map[string]any{"type": "STRING"},
					"old_str": map[string]any{"type": "STRING"},
					"new_str": map[string]any{"type": "STRING"},
				},
				"required": []string{"path", "old_str", "new_str"},
			},
		},
		{
			Name:        "list_files",
			Description: "List non-hidden files under a directory relative to the workspace root (skips .git, .ax, .uniharness, verify).",
			Parameters: map[string]any{
				"type": "OBJECT",
				"properties": map[string]any{
					"dir": map[string]any{
						"type":        "STRING",
						"description": "Directory relative to workspace root (defaults to '.').",
					},
				},
			},
		},
		{
			Name:        "run_cmd",
			Description: "Execute a shell command via 'sh -c' in the workspace root. Returns exit code and head/tail-truncated output (max 12 KB).",
			Parameters: map[string]any{
				"type": "OBJECT",
				"properties": map[string]any{
					"cmd": map[string]any{
						"type":        "STRING",
						"description": "Shell command to run.",
					},
				},
				"required": []string{"cmd"},
			},
		},
		{
			Name:        "done",
			Description: "Signal task completion with a concise summary.",
			Parameters: map[string]any{
				"type": "OBJECT",
				"properties": map[string]any{
					"summary": map[string]any{
						"type":        "STRING",
						"description": "Concise summary of the completed work (or final JSON if requested).",
					},
				},
				"required": []string{"summary"},
			},
		},
	}
	if includeBoard {
		decls = append(decls,
			FunctionDeclaration{
				Name:        "swarm_share_finding",
				Description: "Broadcast an interface decision, root cause, or failing-test insight to sibling workers on the live swarm board.",
				Parameters: map[string]any{
					"type": "OBJECT",
					"properties": map[string]any{
						"body": map[string]any{
							"type":        "STRING",
							"description": "Concise finding to share with sibling workers.",
						},
						"to": map[string]any{
							"type":        "STRING",
							"description": "Optional recipient (@worker or @all; defaults to @all).",
						},
					},
					"required": []string{"body"},
				},
			},
			FunctionDeclaration{
				Name:        "swarm_claim_files",
				Description: "Claim advisory file-scope leases on one or more repo paths to avoid concurrent edits with sibling workers.",
				Parameters: map[string]any{
					"type": "OBJECT",
					"properties": map[string]any{
						"paths": map[string]any{
							"type":        "ARRAY",
							"items":       map[string]any{"type": "STRING"},
							"description": "Relative repository file paths to claim.",
						},
					},
					"required": []string{"paths"},
				},
			},
		)
	}
	if includeCoord {
		decls = append(decls, coordinatorToolDeclarations()...)
	}
	return []Tool{{FunctionDeclarations: decls}}
}

type seenFileEntry struct {
	hash       string
	turn       int
	contentIdx int
}

type toolbox struct {
	root             string
	cmdTimeout       time.Duration
	allowOracleWrite bool
	board            *boardClient
	coord            *coordClient
	logMu            sync.Mutex
	log              io.Writer

	seenMu          sync.Mutex
	seenFiles       map[string]seenFileEntry
	readOnlyFiles   map[string]struct{}
	currentTurn     int
	currentModelIdx int
	currentRespIdx  int
}

func newToolbox(workDir string, cmdTimeout time.Duration) (*toolbox, error) {
	if strings.TrimSpace(workDir) == "" {
		workDir = "."
	}
	abs, err := filepath.Abs(workDir)
	if err != nil {
		return nil, fmt.Errorf("resolve workdir: %w", err)
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		abs = resolved
	}
	if cmdTimeout <= 0 {
		cmdTimeout = defaultCmdTime
	}
	return &toolbox{
		root:          abs,
		cmdTimeout:    cmdTimeout,
		seenFiles:     make(map[string]seenFileEntry),
		readOnlyFiles: make(map[string]struct{}),
	}, nil
}

func (t *toolbox) resetFileCache() {
	t.seenMu.Lock()
	t.seenFiles = make(map[string]seenFileEntry)
	t.readOnlyFiles = make(map[string]struct{})
	t.currentTurn = 0
	t.currentModelIdx = 0
	t.currentRespIdx = 0
	t.seenMu.Unlock()
}

func (t *toolbox) markReadOnlyFile(canonRel string) {
	t.seenMu.Lock()
	if t.readOnlyFiles == nil {
		t.readOnlyFiles = make(map[string]struct{})
	}
	t.readOnlyFiles[canonRel] = struct{}{}
	t.seenMu.Unlock()
}

// isOracleTestPath reports whether relPath targets a swarm contract oracle
// test file (basename starting with "swarm_contract" and ending with "_test.go",
// e.g. swarm_contract_test.go, swarm_contract_spec_test.go,
// swarm_contract_chaos_test.go, swarm_contract_equiv_test.go).
func isOracleTestPath(relPath string) bool {
	base := filepath.Base(filepath.ToSlash(strings.TrimSpace(relPath)))
	return strings.HasPrefix(base, "swarm_contract") && strings.HasSuffix(base, "_test.go")
}

func (t *toolbox) isExplicitlyReadOnly(canonRel string) bool {
	t.seenMu.Lock()
	_, ok := t.readOnlyFiles[canonRel]
	t.seenMu.Unlock()
	return ok
}

func (t *toolbox) isReadOnlyFile(canonRel string) bool {
	if !t.allowOracleWrite && isOracleTestPath(canonRel) {
		return true
	}
	return t.isExplicitlyReadOnly(canonRel)
}

func (t *toolbox) logOracleRefused(path string) {
	w := t.log
	if w == nil {
		w = os.Stderr
	}
	t.logMu.Lock()
	_, _ = fmt.Fprintf(w, "[fastagent] oracle_refused=%s\n", path)
	t.logMu.Unlock()
}

func (t *toolbox) isReadOnlyTarget(full string) (string, bool) {
	canonRel := t.canonicalRel(full)
	if t.isReadOnlyFile(canonRel) {
		return canonRel, true
	}
	if resolved, err := resolveExistingAncestor(full); err == nil {
		resRel := t.canonicalRel(resolved)
		if t.isReadOnlyFile(resRel) {
			return resRel, true
		}
	}
	return canonRel, false
}

func (t *toolbox) installReadOnlyOracle(filename, content string) (bool, error) {
	if !isSafeOracleFilename(filename) {
		return false, fmt.Errorf("invalid live oracle filename %q", filename)
	}
	full, err := t.resolvePath(filename)
	if err != nil {
		return false, err
	}
	canonRel := t.canonicalRel(full)
	data := []byte(content)
	newHash := sha256Hex(data)

	// Idempotent: if already installed with identical bytes and protected, skip rewrite and banner.
	if existing, rerr := os.ReadFile(full); rerr == nil && sha256Hex(existing) == newHash && t.isExplicitlyReadOnly(canonRel) {
		return false, nil
	}

	// Atomically write to a temp sibling, chmod 0444, and rename into place so
	// even replacing an existing 0444 file succeeds cleanly without EACCES.
	tmp, err := os.CreateTemp(filepath.Dir(full), ".ax-oracle-*.tmp")
	if err != nil {
		return false, fmt.Errorf("create temp oracle file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return false, fmt.Errorf("write temp oracle file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return false, fmt.Errorf("close temp oracle file: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o444); err != nil {
		return false, fmt.Errorf("chmod temp oracle file: %w", err)
	}
	if err := os.Rename(tmpPath, full); err != nil {
		return false, fmt.Errorf("install oracle file %s: %w", canonRel, err)
	}
	cleanupTmp = false

	t.markReadOnlyFile(canonRel)
	t.forgetFileSeen(canonRel)
	return true, nil
}

func (t *toolbox) setTurnContext(turn, modelIdx, respIdx int) {
	t.seenMu.Lock()
	t.currentTurn = turn
	t.currentModelIdx = modelIdx
	t.currentRespIdx = respIdx
	t.seenMu.Unlock()
}

func (t *toolbox) turnContext() (turn, modelIdx, respIdx int) {
	t.seenMu.Lock()
	defer t.seenMu.Unlock()
	return t.currentTurn, t.currentModelIdx, t.currentRespIdx
}

func (t *toolbox) recordFileSeen(canonRel, hash string, turn, contentIdx int) {
	t.seenMu.Lock()
	if t.seenFiles == nil {
		t.seenFiles = make(map[string]seenFileEntry)
	}
	t.seenFiles[canonRel] = seenFileEntry{
		hash:       hash,
		turn:       turn,
		contentIdx: contentIdx,
	}
	t.seenMu.Unlock()
}

func (t *toolbox) forgetFileSeen(canonRel string) {
	t.seenMu.Lock()
	delete(t.seenFiles, canonRel)
	t.seenMu.Unlock()
}

func (t *toolbox) lookupUnchangedFile(canonRel, hash string, curTurn int) (int, bool) {
	if curTurn <= 0 {
		return 0, false
	}
	t.seenMu.Lock()
	entry, ok := t.seenFiles[canonRel]
	t.seenMu.Unlock()
	if !ok {
		return 0, false
	}
	if entry.hash == hash && entry.turn < curTurn && curTurn-entry.turn <= readDedupWindowTurns {
		return entry.turn, true
	}
	return 0, false
}

func (t *toolbox) invalidateContentIndices(indices []int) {
	if len(indices) == 0 {
		return
	}
	pruned := make(map[int]bool, len(indices))
	for _, idx := range indices {
		pruned[idx] = true
	}
	t.seenMu.Lock()
	for k, entry := range t.seenFiles {
		if pruned[entry.contentIdx] {
			delete(t.seenFiles, k)
		}
	}
	t.seenMu.Unlock()
}

func (t *toolbox) canonicalRel(full string) string {
	rel, err := filepath.Rel(t.root, full)
	if err != nil {
		return filepath.ToSlash(full)
	}
	return filepath.ToSlash(rel)
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

type toolOutcome struct {
	name       string
	response   map[string]any
	mutated    bool
	cmd        string
	cmdSuccess bool
	exitCode   int
	timedOut   bool
	stderr     string
	output     string
	rawOutput  string
}

// executeParallel runs all non-"done" function calls concurrently and returns
// their outcomes aligned with calls' indices (entries for "done" remain empty).
func (t *toolbox) executeParallel(ctx context.Context, calls []*FunctionCall) []toolOutcome {
	outcomes := make([]toolOutcome, len(calls))
	var wg sync.WaitGroup
	for i, fc := range calls {
		if fc.Name == "done" {
			continue
		}
		wg.Add(1)
		go func(idx int, call *FunctionCall) {
			defer wg.Done()
			outcomes[idx] = t.executeOne(ctx, call)
		}(i, fc)
	}
	wg.Wait()
	return outcomes
}

func (t *toolbox) executeOne(ctx context.Context, fc *FunctionCall) toolOutcome {
	switch fc.Name {
	case "read_files":
		return t.readFiles(fc.Args)
	case "write_files":
		return t.writeFiles(fc.Args)
	case "patch_file":
		return t.patchFile(fc.Args)
	case "list_files":
		return t.listFiles(fc.Args)
	case "run_cmd":
		return t.runCmd(ctx, fc.Args)
	case "swarm_share_finding":
		return t.swarmShareFinding(ctx, fc.Args)
	case "swarm_claim_files":
		return t.swarmClaimFiles(ctx, fc.Args)
	default:
		if action, ok := coordActionForTool(fc.Name); ok {
			return t.execCoordTool(ctx, fc.Name, action, fc.Args)
		}
		return toolOutcome{
			name:     fc.Name,
			response: map[string]any{"error": fmt.Sprintf("unknown tool %q", fc.Name)},
		}
	}
}

func (t *toolbox) resolvePath(rel string) (string, error) {
	if strings.TrimSpace(rel) == "" {
		return "", errors.New("path is required")
	}
	if filepath.IsAbs(rel) {
		return "", fmt.Errorf("path %q escapes workspace root", rel)
	}
	joined := filepath.Clean(filepath.Join(t.root, rel))
	if !isWithinRoot(t.root, joined) {
		return "", fmt.Errorf("path %q escapes workspace root", rel)
	}
	// Resolve symlinks on the deepest existing ancestor to block symlink escapes.
	if resolved, err := resolveExistingAncestor(joined); err == nil {
		if !isWithinRoot(t.root, resolved) {
			return "", fmt.Errorf("path %q escapes workspace root via symlink", rel)
		}
	}
	return joined, nil
}

func resolveExistingAncestor(p string) (string, error) {
	cur := p
	var suffix []string
	for {
		resolved, err := filepath.EvalSymlinks(cur)
		if err == nil {
			for i := len(suffix) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, suffix[i])
			}
			return resolved, nil
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", err
		}
		suffix = append(suffix, filepath.Base(cur))
		cur = parent
	}
}

func isWithinRoot(root, target string) bool {
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

func (t *toolbox) readFiles(raw json.RawMessage) toolOutcome {
	var args struct {
		Paths     []string `json:"paths"`
		StartLine int      `json:"start_line"`
		EndLine   int      `json:"end_line"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return toolOutcome{name: "read_files", response: map[string]any{"error": fmt.Sprintf("invalid args: %v", err)}}
	}
	if len(args.Paths) == 0 {
		return toolOutcome{name: "read_files", response: map[string]any{"error": "paths is required"}}
	}
	curTurn, _, curRespIdx := t.turnContext()
	sliced := args.StartLine > 0 || args.EndLine > 0
	files := make(map[string]any, len(args.Paths))
	for _, p := range args.Paths {
		full, err := t.resolvePath(p)
		if err != nil {
			files[p] = map[string]any{"error": err.Error()}
			continue
		}
		data, err := os.ReadFile(full)
		if err != nil {
			files[p] = map[string]any{"error": err.Error()}
			continue
		}
		canonRel := t.canonicalRel(full)
		hash := sha256Hex(data)
		if !sliced {
			if prevTurn, unchanged := t.lookupUnchangedFile(canonRel, hash, curTurn); unchanged {
				files[p] = map[string]any{
					"content":   fmt.Sprintf("[unchanged since turn %d; exact content already in context above]", prevTurn),
					"unchanged": true,
					"bytes":     len(data),
				}
				continue
			}
		}
		content := string(data)
		totalLines := 0
		if sliced {
			lines := strings.Split(content, "\n")
			totalLines = len(lines)
			start := max(args.StartLine, 1)
			end := args.EndLine
			if end <= 0 || end > len(lines) {
				end = len(lines)
			}
			if start > len(lines) || start > end {
				content = ""
			} else {
				content = strings.Join(lines[start-1:end], "\n")
			}
		}
		truncated := false
		if len(content) > maxReadFileBytes {
			content = content[:maxReadFileBytes] + fmt.Sprintf("\n...[truncated: %d bytes total]", len(data))
			truncated = true
		}
		if !sliced && !truncated && curTurn > 0 {
			t.recordFileSeen(canonRel, hash, curTurn, curRespIdx)
		}
		entry := map[string]any{
			"content": content,
			"bytes":   len(data),
		}
		if truncated {
			entry["truncated"] = true
		}
		if totalLines > 0 {
			entry["total_lines"] = totalLines
		}
		files[p] = entry
	}
	return toolOutcome{
		name:     "read_files",
		response: map[string]any{"files": files},
	}
}

func (t *toolbox) writeFiles(raw json.RawMessage) toolOutcome {
	var args struct {
		Files []struct {
			Path    string `json:"path"`
			Content string `json:"content"`
		} `json:"files"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return toolOutcome{name: "write_files", response: map[string]any{"error": fmt.Sprintf("invalid args: %v", err)}}
	}
	if len(args.Files) == 0 {
		return toolOutcome{name: "write_files", response: map[string]any{"error": "files is required"}}
	}
	curTurn, curModelIdx, _ := t.turnContext()
	results := make(map[string]any, len(args.Files))
	mutated := false
	for _, f := range args.Files {
		full, err := t.resolvePath(f.Path)
		if err != nil {
			results[f.Path] = map[string]any{"error": err.Error()}
			continue
		}
		if roPath, isRO := t.isReadOnlyTarget(full); isRO {
			t.logOracleRefused(roPath)
			results[f.Path] = map[string]any{"error": fmt.Sprintf("refused to modify read-only oracle test file %s; fix the implementation instead", roPath)}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			results[f.Path] = map[string]any{"error": err.Error()}
			continue
		}
		if err := os.WriteFile(full, []byte(f.Content), 0o644); err != nil {
			results[f.Path] = map[string]any{"error": err.Error()}
			continue
		}
		if curTurn > 0 {
			t.recordFileSeen(t.canonicalRel(full), sha256Hex([]byte(f.Content)), curTurn, curModelIdx)
		}
		results[f.Path] = map[string]any{"ok": true, "bytes": len(f.Content)}
		mutated = true
	}
	return toolOutcome{
		name:     "write_files",
		response: map[string]any{"files": results},
		mutated:  mutated,
	}
}

func (t *toolbox) patchFile(raw json.RawMessage) toolOutcome {
	var args struct {
		Path   string `json:"path"`
		OldStr string `json:"old_str"`
		NewStr string `json:"new_str"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return toolOutcome{name: "patch_file", response: map[string]any{"error": fmt.Sprintf("invalid args: %v", err)}}
	}
	if args.OldStr == "" {
		return toolOutcome{name: "patch_file", response: map[string]any{"error": "old_str must not be empty"}}
	}
	full, err := t.resolvePath(args.Path)
	if err != nil {
		return toolOutcome{name: "patch_file", response: map[string]any{"error": err.Error()}}
	}
	if roPath, isRO := t.isReadOnlyTarget(full); isRO {
		t.logOracleRefused(roPath)
		return toolOutcome{name: "patch_file", response: map[string]any{"error": fmt.Sprintf("refused to modify read-only oracle test file %s; fix the implementation instead", roPath)}}
	}
	data, err := os.ReadFile(full)
	if err != nil {
		return toolOutcome{name: "patch_file", response: map[string]any{"error": err.Error()}}
	}
	src := string(data)
	count := strings.Count(src, args.OldStr)
	if count == 0 {
		return toolOutcome{name: "patch_file", response: map[string]any{"error": fmt.Sprintf("old_str not found in %s", args.Path)}}
	}
	if count > 1 {
		return toolOutcome{name: "patch_file", response: map[string]any{"error": fmt.Sprintf("old_str is ambiguous in %s (%d matches)", args.Path, count)}}
	}
	updated := strings.Replace(src, args.OldStr, args.NewStr, 1)
	info, _ := os.Stat(full)
	perm := fs.FileMode(0o644)
	if info != nil {
		perm = info.Mode().Perm()
	}
	if err := os.WriteFile(full, []byte(updated), perm); err != nil {
		return toolOutcome{name: "patch_file", response: map[string]any{"error": err.Error()}}
	}
	t.forgetFileSeen(t.canonicalRel(full))
	return toolOutcome{
		name:     "patch_file",
		response: map[string]any{"ok": true, "path": args.Path, "bytes": len(updated)},
		mutated:  true,
	}
}

func (t *toolbox) listFiles(raw json.RawMessage) toolOutcome {
	var args struct {
		Dir string `json:"dir"`
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &args); err != nil {
			return toolOutcome{name: "list_files", response: map[string]any{"error": fmt.Sprintf("invalid args: %v", err)}}
		}
	}
	dir := strings.TrimSpace(args.Dir)
	if dir == "" {
		dir = "."
	}
	full, err := t.resolvePath(dir)
	if err != nil {
		return toolOutcome{name: "list_files", response: map[string]any{"error": err.Error()}}
	}
	files, err := t.listWorkspaceFiles(full)
	if err != nil {
		return toolOutcome{name: "list_files", response: map[string]any{"error": err.Error()}}
	}
	return toolOutcome{
		name:     "list_files",
		response: map[string]any{"files": files},
	}
}

func (t *toolbox) listWorkspaceFiles(full string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(full, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p == full {
			return nil
		}
		name := d.Name()
		if d.IsDir() {
			if strings.HasPrefix(name, ".") || name == "verify" || name == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(name, ".") {
			return nil
		}
		rel, rerr := filepath.Rel(t.root, p)
		if rerr != nil {
			return rerr
		}
		files = append(files, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	return files, nil
}

func (t *toolbox) runCmd(ctx context.Context, raw json.RawMessage) toolOutcome {
	var args struct {
		Cmd string `json:"cmd"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return toolOutcome{name: "run_cmd", response: map[string]any{"error": fmt.Sprintf("invalid args: %v", err)}}
	}
	if strings.TrimSpace(args.Cmd) == "" {
		return toolOutcome{name: "run_cmd", response: map[string]any{"error": "cmd is required"}}
	}
	exitCode, out, stderrOut, rawOut, timedOut := t.execShellDetailed(ctx, ensureGoTestTimeout(args.Cmd), t.cmdTimeout)
	resp := map[string]any{
		"exit_code": exitCode,
		"output":    out,
	}
	if timedOut {
		resp["timed_out"] = true
	}
	return toolOutcome{
		name:       "run_cmd",
		response:   resp,
		cmd:        args.Cmd,
		cmdSuccess: exitCode == 0 && !timedOut,
		exitCode:   exitCode,
		timedOut:   timedOut,
		stderr:     stderrOut,
		output:     out,
		rawOutput:  rawOut,
	}
}

func (t *toolbox) swarmShareFinding(ctx context.Context, raw json.RawMessage) toolOutcome {
	if t.board == nil {
		return toolOutcome{name: "swarm_share_finding", response: map[string]any{"error": "live swarm board not configured"}}
	}
	var args struct {
		Body string `json:"body"`
		To   string `json:"to"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return toolOutcome{name: "swarm_share_finding", response: map[string]any{"error": fmt.Sprintf("invalid args: %v", err)}}
	}
	entry, err := t.board.shareFinding(ctx, args.Body, args.To)
	if err != nil {
		return toolOutcome{name: "swarm_share_finding", response: map[string]any{"ok": false, "error": err.Error()}}
	}
	return toolOutcome{
		name: "swarm_share_finding",
		response: map[string]any{
			"ok":  true,
			"seq": entry.Seq,
		},
	}
}

func (t *toolbox) swarmClaimFiles(ctx context.Context, raw json.RawMessage) toolOutcome {
	if t.board == nil {
		return toolOutcome{name: "swarm_claim_files", response: map[string]any{"error": "live swarm board not configured"}}
	}
	var args struct {
		Paths []string `json:"paths"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return toolOutcome{name: "swarm_claim_files", response: map[string]any{"error": fmt.Sprintf("invalid args: %v", err)}}
	}
	claims, conflict, err := t.board.claimFiles(ctx, args.Paths)
	if err != nil {
		resp := map[string]any{"ok": false, "error": err.Error()}
		if conflict {
			resp["conflict"] = true
		}
		return toolOutcome{name: "swarm_claim_files", response: resp}
	}
	return toolOutcome{
		name: "swarm_claim_files",
		response: map[string]any{
			"ok":     true,
			"claims": claims,
		},
	}
}

var (
	goTestCmdRe         = regexp.MustCompile(`(^|[;&|]\s*|&&\s*|\|\|\s*)((?:[A-Za-z_][A-Za-z0-9_]*=\S+\s+)*go\s+test)(\s|$)`)
	goTestTimeoutFlagRe = regexp.MustCompile(`(--?(?:test\.)?timeout)(=|\s+)(\S+)`)
)

func ensureGoTestTimeout(command string) string {
	if !goTestCmdRe.MatchString(command) {
		return command
	}
	if goTestTimeoutFlagRe.MatchString(command) {
		// Clamp any explicit -timeout > maxGoTestTimeout (or <= 0, which
		// disables Go's test timeout) strictly below defaultCmdTime so Go
		// always fires its own timeout alarm and dumps goroutine stacks for
		// DistillGoroutineDump before SIGKILL.
		return goTestTimeoutFlagRe.ReplaceAllStringFunc(command, func(match string) string {
			parts := goTestTimeoutFlagRe.FindStringSubmatch(match)
			if len(parts) != 4 {
				return match
			}
			flagName, sep, rawVal := parts[1], parts[2], parts[3]
			dur, err := time.ParseDuration(rawVal)
			if err != nil {
				return match
			}
			if dur <= 0 || dur > maxGoTestTimeout {
				return flagName + sep + maxGoTestTimeout.String()
			}
			return match
		})
	}
	return goTestCmdRe.ReplaceAllString(command, "${1}${2} -timeout 15s${3}")
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (t *toolbox) execShell(ctx context.Context, command string, timeout time.Duration) (int, string, bool) {
	code, out, _, _, timedOut := t.execShellDetailed(ctx, command, timeout)
	return code, out, timedOut
}

func (t *toolbox) execShellDetailed(ctx context.Context, command string, timeout time.Duration) (int, string, string, string, bool) {
	if timeout <= 0 {
		timeout = t.cmdTimeout
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(runCtx, "sh", "-c", command)
	cmd.Dir = t.root
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	cmd.WaitDelay = 2 * time.Second
	var combined, stderrBuf lockedBuffer
	cmd.Stdout = &combined
	cmd.Stderr = io.MultiWriter(&combined, &stderrBuf)
	err := cmd.Run()

	uncompacted := combined.String()
	rawCombined := uncompacted
	rawStderr := stderrBuf.String()
	isTimeout := errors.Is(runCtx.Err(), context.DeadlineExceeded)
	if isTimeout || err != nil {
		if len(rawCombined) > goTestCompactThreshold && goTestCmdRe.MatchString(command) {
			rawCombined = compactGoTestOutput(rawCombined)
		} else if HasGoroutineDeadlockDump(rawCombined) {
			rawCombined = DistillGoroutineDump(rawCombined)
		}
	}
	out := truncateHeadTail(rawCombined, maxCmdOutBytes)
	stderrOut := truncateHeadTail(rawStderr, maxCmdOutBytes)
	if isTimeout {
		return 124, out + fmt.Sprintf("\n[command timed out after %s]", timeout), stderrOut, uncompacted, true
	}
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return exitErr.ExitCode(), out, stderrOut, uncompacted, false
		}
		if out != "" {
			out += "\n"
		}
		return 1, out + err.Error(), stderrOut, uncompacted, false
	}
	return 0, out, stderrOut, uncompacted, false
}

func truncateHeadTail(s string, maxBytes int) string {
	if len(s) <= maxBytes || maxBytes <= 0 {
		return s
	}
	half := maxBytes / 2
	omitted := len(s) - maxBytes
	return s[:half] + fmt.Sprintf("\n...[truncated %d bytes]...\n", omitted) + s[len(s)-half:]
}

var (
	goTestRunRe        = regexp.MustCompile(`^=== RUN\s+(\S+)`)
	goTestPauseContRe  = regexp.MustCompile(`^=== (?:PAUSE|CONT)\s+(\S+)`)
	goTestTopPassRe    = regexp.MustCompile(`^--- PASS:\s+(\S+)`)
	goTestTopFailRe    = regexp.MustCompile(`^--- FAIL:\s+(\S+)`)
	goTestIndentPassRe = regexp.MustCompile(`^\s+--- PASS:\s+(\S+)`)
)

func topTestName(name string) string {
	if i := strings.IndexByte(name, '/'); i >= 0 {
		return name[:i]
	}
	return name
}

func isGoTestDangerLine(line string) bool {
	trimmed := strings.TrimSpace(line)
	if trimmed == "FAIL" {
		return true
	}
	for _, marker := range []string{
		"WARNING: DATA RACE",
		"race detected",
		"--- FAIL:",
		"FAIL\t",
		"panic:",
		"fatal error:",
		"[build failed]",
		"[setup failed]",
	} {
		if strings.Contains(line, marker) {
			return true
		}
	}
	return false
}

// compactGoTestOutput strips verbose passing `=== RUN` / `--- PASS:` test blocks
// from failing `go test` output while preserving compilation errors,
// `WARNING: DATA RACE` blocks, `--- FAIL:` blocks, `panic:` stacks, and
// package summary lines verbatim.
func compactGoTestOutput(output string) string {
	if HasGoroutineDeadlockDump(output) {
		return DistillGoroutineDump(output)
	}
	lines := strings.Split(output, "\n")
	passedTop := make(map[string]bool)
	failedTop := make(map[string]bool)
	for _, line := range lines {
		if m := goTestTopFailRe.FindStringSubmatch(line); len(m) > 1 {
			failedTop[m[1]] = true
		} else if m := goTestTopPassRe.FindStringSubmatch(line); len(m) > 1 {
			passedTop[m[1]] = true
		}
	}
	for name := range failedTop {
		delete(passedTop, name)
	}
	if len(passedTop) == 0 {
		return output
	}

	var (
		kept              []string
		pending           []string
		activePassed      = make(map[string]bool)
		skipIndentPassFor string
		strippedCount     int
		inRaceBlock       bool
	)
	flushPending := func() {
		if len(pending) > 0 {
			kept = append(kept, pending...)
			pending = pending[:0]
		}
		clear(activePassed)
	}

	for i, line := range lines {
		if inRaceBlock {
			kept = append(kept, line)
			if strings.TrimSpace(line) == "==================" {
				inRaceBlock = false
			}
			continue
		}
		if strings.TrimSpace(line) == "==================" && i+1 < len(lines) && strings.Contains(lines[i+1], "WARNING: DATA RACE") {
			skipIndentPassFor = ""
			flushPending()
			kept = append(kept, line)
			inRaceBlock = true
			continue
		}

		if skipIndentPassFor != "" {
			if m := goTestIndentPassRe.FindStringSubmatch(line); len(m) > 1 && topTestName(m[1]) == skipIndentPassFor {
				continue
			}
			skipIndentPassFor = ""
		}

		if isGoTestDangerLine(line) {
			flushPending()
			kept = append(kept, line)
			continue
		}

		if m := goTestRunRe.FindStringSubmatch(line); len(m) > 1 {
			top := topTestName(m[1])
			if passedTop[top] {
				activePassed[top] = true
				pending = append(pending, line)
				continue
			}
			flushPending()
			kept = append(kept, line)
			continue
		}

		if m := goTestPauseContRe.FindStringSubmatch(line); len(m) > 1 {
			top := topTestName(m[1])
			if passedTop[top] {
				activePassed[top] = true
				pending = append(pending, line)
				continue
			}
			flushPending()
			kept = append(kept, line)
			continue
		}

		if m := goTestTopPassRe.FindStringSubmatch(line); len(m) > 1 {
			name := m[1]
			if passedTop[name] {
				if activePassed[name] {
					delete(activePassed, name)
					strippedCount++
					skipIndentPassFor = name
					if len(activePassed) == 0 {
						pending = pending[:0]
					} else {
						pending = append(pending, line)
					}
					continue
				}
				if len(activePassed) == 0 {
					strippedCount++
					skipIndentPassFor = name
					continue
				}
			}
		}

		if len(activePassed) > 0 {
			if strings.HasPrefix(line, "ok  \t") || strings.HasPrefix(line, "ok\t") || strings.HasPrefix(line, "?\t") {
				flushPending()
				kept = append(kept, line)
				continue
			}
			pending = append(pending, line)
			continue
		}

		kept = append(kept, line)
	}
	flushPending()

	if strippedCount == 0 {
		return output
	}
	header := fmt.Sprintf("[compacted go test output: omitted %d passing test(s); showing failures, races, panics, and summaries]", strippedCount)
	compacted := header + "\n" + strings.Join(kept, "\n")
	if len(compacted) >= len(output) {
		return output
	}
	return compacted
}
