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

package gate

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// IsContractTestPath reports whether path targets a swarm contract test oracle
// file (basename starting with "swarm_contract" and ending with "_test.go",
// e.g. swarm_contract_test.go, swarm_contract_spec_test.go,
// swarm_contract_chaos_test.go, swarm_contract_equiv_test.go).
func IsContractTestPath(path string) bool {
	norm := normalizeDiffPath(path)
	if norm == "" {
		return false
	}
	base := filepath.Base(norm)
	return strings.HasPrefix(base, "swarm_contract") && strings.HasSuffix(base, "_test.go")
}

// StripContractTestDiffs removes all unified git diff sections touching any
// swarm_contract*_test.go oracle file and returns the cleaned diff alongside
// the deduplicated list of stripped relative paths.
func StripContractTestDiffs(diff string) (string, []string) {
	return StripDiffFiles(diff, IsContractTestPath)
}

// StripDiffFiles parses a unified git diff ("diff --git ...") into per-file
// sections, dropping every section for which drop(path) returns true on either
// the old or new path. It returns the cleaned diff and the deduplicated list of
// dropped paths in encounter order.
func StripDiffFiles(diff string, drop func(path string) bool) (string, []string) {
	if diff == "" || drop == nil {
		return diff, nil
	}
	lines := strings.SplitAfter(diff, "\n")
	var (
		out      strings.Builder
		stripped []string
		seenDrop = make(map[string]struct{})
		secStart = -1
		inHeader bool
		secPaths []string
	)
	flush := func(end int) {
		if secStart < 0 || secStart >= end {
			return
		}
		var matched string
		for _, p := range secPaths {
			if drop(p) {
				matched = p
				break
			}
		}
		if matched != "" {
			if _, ok := seenDrop[matched]; !ok {
				seenDrop[matched] = struct{}{}
				stripped = append(stripped, matched)
			}
			return
		}
		for i := secStart; i < end; i++ {
			out.WriteString(lines[i])
		}
	}

	for i, line := range lines {
		if strings.HasPrefix(line, "diff --git ") {
			flush(i)
			secStart = i
			inHeader = true
			secPaths = secPaths[:0]
			aPath, bPath := parseDiffGitHeader(line)
			if bPath != "" {
				secPaths = append(secPaths, bPath)
			}
			if aPath != "" && aPath != bPath {
				secPaths = append(secPaths, aPath)
			}
			continue
		}
		if secStart < 0 {
			out.WriteString(line)
			continue
		}
		if inHeader {
			trimmed := strings.TrimRight(line, "\r\n")
			switch {
			case strings.HasPrefix(trimmed, "@@ "):
				inHeader = false
			case strings.HasPrefix(trimmed, "+++ "):
				if p := parseDiffHeaderPath(strings.TrimPrefix(trimmed, "+++ "), "b/"); p != "" {
					secPaths = append(secPaths, p)
				}
			case strings.HasPrefix(trimmed, "--- "):
				if p := parseDiffHeaderPath(strings.TrimPrefix(trimmed, "--- "), "a/"); p != "" {
					secPaths = append(secPaths, p)
				}
			case strings.HasPrefix(trimmed, "rename from "):
				if p := normalizeDiffPath(strings.TrimPrefix(trimmed, "rename from ")); p != "" {
					secPaths = append(secPaths, p)
				}
			case strings.HasPrefix(trimmed, "rename to "):
				if p := normalizeDiffPath(strings.TrimPrefix(trimmed, "rename to ")); p != "" {
					secPaths = append(secPaths, p)
				}
			}
		}
	}
	flush(len(lines))
	return out.String(), stripped
}

func parseDiffGitHeader(line string) (aPath, bPath string) {
	rest := strings.TrimSpace(strings.TrimPrefix(strings.TrimRight(line, "\r\n"), "diff --git "))
	if rest == "" {
		return "", ""
	}
	if strings.HasPrefix(rest, "\"") {
		tok1, rem := nextDiffToken(rest)
		tok2, _ := nextDiffToken(strings.TrimSpace(rem))
		return parseDiffHeaderPath(tok1, "a/"), parseDiffHeaderPath(tok2, "b/")
	}
	if strings.HasPrefix(rest, "a/") {
		if idx := strings.Index(rest, " b/"); idx > 0 {
			return parseDiffHeaderPath(rest[:idx], "a/"), parseDiffHeaderPath(rest[idx+1:], "b/")
		}
	}
	fields := strings.Fields(rest)
	if len(fields) >= 2 {
		return parseDiffHeaderPath(fields[0], "a/"), parseDiffHeaderPath(fields[1], "b/")
	}
	return "", ""
}

func nextDiffToken(s string) (tok, rest string) {
	if s == "" {
		return "", ""
	}
	if s[0] != '"' {
		if idx := strings.IndexAny(s, " \t"); idx >= 0 {
			return s[:idx], s[idx:]
		}
		return s, ""
	}
	escaped := false
	for i := 1; i < len(s); i++ {
		if escaped {
			escaped = false
			continue
		}
		if s[i] == '\\' {
			escaped = true
			continue
		}
		if s[i] == '"' {
			return s[:i+1], s[i+1:]
		}
	}
	return s, ""
}

func parseDiffHeaderPath(raw, prefix string) string {
	s := strings.TrimSpace(raw)
	if idx := strings.IndexByte(s, '\t'); idx >= 0 {
		s = s[:idx]
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		if unq, err := strconv.Unquote(s); err == nil {
			s = unq
		}
	}
	if s == "" || s == "/dev/null" {
		return ""
	}
	s = strings.TrimPrefix(s, prefix)
	return normalizeDiffPath(s)
}

func normalizeDiffPath(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || s == "/dev/null" {
		return ""
	}
	clean := filepath.ToSlash(filepath.Clean(s))
	if clean == "." {
		return ""
	}
	return clean
}

// CaptureDiff returns a unified git diff of all tracked and untracked changes
// relative to HEAD in workDir without modifying workDir's real git index.
func CaptureDiff(ctx context.Context, workDir string) (string, error) {
	tmpIdx, err := os.CreateTemp("", "ax-swarm-idx-*")
	if err != nil {
		return "", fmt.Errorf("create temp index: %w", err)
	}
	tmpIdxPath := tmpIdx.Name()
	_ = tmpIdx.Close()
	defer os.Remove(tmpIdxPath)

	_ = os.Remove(tmpIdxPath)
	env := []string{"GIT_INDEX_FILE=" + tmpIdxPath}
	// Populate the temp index from HEAD without copying the worktree's index
	// file. Copying the file advances its mtime and can defeat git's racy-git
	// check when a worker writes a same-size edit within the same tick.
	if out, err := gitOutput(ctx, workDir, env, "read-tree", "HEAD"); err != nil {
		return "", fmt.Errorf("read HEAD into temp index: %v (%s)", err, out)
	}
	if out, err := gitOutput(ctx, workDir, env, "add", "-A"); err != nil {
		return "", fmt.Errorf("stage changes in temp index: %v (%s)", err, out)
	}
	diff, err := gitOutput(ctx, workDir, env, "diff", "--cached", "HEAD")
	if err != nil {
		return "", fmt.Errorf("git diff: %v (%s)", err, diff)
	}
	return diff, nil
}
