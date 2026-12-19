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
	maxReadFileBytes = 32 * 1024
	maxCmdOutBytes   = 12 * 1024
	defaultCmdTime   = 30 * time.Second
)

func toolDeclarations(includeBoard bool) []Tool {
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
	return []Tool{{FunctionDeclarations: decls}}
}

type toolbox struct {
	root       string
	cmdTimeout time.Duration
	board      *boardClient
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
		root:       abs,
		cmdTimeout: cmdTimeout,
	}, nil
}

type toolOutcome struct {
	name       string
	response   map[string]any
	mutated    bool
	cmd        string
	cmdSuccess bool
	exitCode   int
	stderr     string
	output     string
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
		content := string(data)
		totalLines := 0
		if args.StartLine > 0 || args.EndLine > 0 {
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
	results := make(map[string]any, len(args.Files))
	mutated := false
	for _, f := range args.Files {
		full, err := t.resolvePath(f.Path)
		if err != nil {
			results[f.Path] = map[string]any{"error": err.Error()}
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
	exitCode, out, stderrOut, timedOut := t.execShellWithStderr(ctx, ensureGoTestTimeout(args.Cmd), t.cmdTimeout)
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
		stderr:     stderrOut,
		output:     out,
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

var goTestCmdRe = regexp.MustCompile(`(^|[;&|]\s*|&&\s*|\|\|\s*)((?:[A-Za-z_][A-Za-z0-9_]*=\S+\s+)*go\s+test)(\s|$)`)

func ensureGoTestTimeout(command string) string {
	if strings.Contains(command, "-timeout") || strings.Contains(command, "-test.timeout") {
		return command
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
	code, out, _, timedOut := t.execShellWithStderr(ctx, command, timeout)
	return code, out, timedOut
}

func (t *toolbox) execShellWithStderr(ctx context.Context, command string, timeout time.Duration) (int, string, string, bool) {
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

	out := truncateHeadTail(combined.String(), maxCmdOutBytes)
	stderrOut := truncateHeadTail(stderrBuf.String(), maxCmdOutBytes)
	if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
		return 124, out + fmt.Sprintf("\n[command timed out after %s]", timeout), stderrOut, true
	}
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return exitErr.ExitCode(), out, stderrOut, false
		}
		if out != "" {
			out += "\n"
		}
		return 1, out + err.Error(), stderrOut, false
	}
	return 0, out, stderrOut, false
}

func truncateHeadTail(s string, maxBytes int) string {
	if len(s) <= maxBytes || maxBytes <= 0 {
		return s
	}
	half := maxBytes / 2
	omitted := len(s) - maxBytes
	return s[:half] + fmt.Sprintf("\n...[truncated %d bytes]...\n", omitted) + s[len(s)-half:]
}
