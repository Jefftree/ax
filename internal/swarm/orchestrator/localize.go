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
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

var (
	goFileLineRefRe = regexp.MustCompile(`(?:^|[\s(\['"<>])([^\s:(\['"<>]+\.go):\d+`)
	goFileRefRe     = regexp.MustCompile(`(?:^|[\s(\['"<>` + "`" + `])([A-Za-z0-9_./-]+\.go)(?:$|[\s:),.\]}'"<>` + "`" + `])`)
	anyPassLineRe   = regexp.MustCompile(`^\s*--- PASS:\s+(\S+)`)
	anyFailLineRe   = regexp.MustCompile(`^\s*--- FAIL:\s+(\S+)`)
	anyRunLineRe    = regexp.MustCompile(`^\s*===\s+(?:RUN|CONT)\s+(\S+)`)
	goSrcStdlibRe   = regexp.MustCompile(`(?:^|/)(?:go|golang)(?:[0-9]+(?:\.[0-9]+)*)?/src/([^/]+)/`)
)

// goStdlibTopDirs enumerates top-level packages in the Go standard library so
// stdlib stack frames (e.g. /usr/local/go/src/net/conn.go:100) are never
// confused with repository files sharing a basename (e.g. conn.go).
var goStdlibTopDirs = map[string]struct{}{
	"archive": {}, "bufio": {}, "bytes": {}, "cmp": {}, "compress": {},
	"container": {}, "context": {}, "crypto": {}, "database": {}, "debug": {},
	"embed": {}, "encoding": {}, "errors": {}, "expvar": {}, "flag": {},
	"fmt": {}, "go": {}, "hash": {}, "html": {}, "image": {}, "index": {},
	"internal": {}, "io": {}, "iter": {}, "log": {}, "maps": {}, "math": {},
	"mime": {}, "net": {}, "os": {}, "path": {}, "plugin": {}, "reflect": {},
	"regexp": {}, "runtime": {}, "slices": {}, "sort": {}, "strconv": {},
	"strings": {}, "structs": {}, "sync": {}, "syscall": {}, "testing": {},
	"text": {}, "time": {}, "unicode": {}, "unique": {}, "unsafe": {},
}

// localizeFailingFiles extracts non-test repo .go culprit files referenced in
// testOutput relative to repoDir.
func localizeFailingFiles(repoDir, testOutput string) []string {
	if strings.TrimSpace(repoDir) == "" || strings.TrimSpace(testOutput) == "" {
		return nil
	}
	return ExtractCulpritFiles(testOutput, listRepoFiles(repoDir))
}

// localizeAuditCulpritFiles combines culprit files extracted from failed
// verification/race output with non-test repo .go filenames referenced directly
// in spec audit gap descriptions.
func localizeAuditCulpritFiles(repoDir, failOutput string, gaps []string) []string {
	if strings.TrimSpace(repoDir) == "" {
		return nil
	}
	repoFiles := listRepoFiles(repoDir)
	if len(repoFiles) == 0 {
		return nil
	}
	var out []string
	seen := make(map[string]struct{})
	appendUnique := func(items []string) {
		for _, f := range items {
			if _, dup := seen[f]; dup {
				continue
			}
			seen[f] = struct{}{}
			out = append(out, f)
		}
	}
	if strings.TrimSpace(failOutput) != "" {
		appendUnique(ExtractCulpritFiles(failOutput, repoFiles))
	}
	if len(gaps) > 0 {
		appendUnique(ExtractGapCulpritFiles(gaps, repoFiles))
	}
	return out
}

// ExtractGapCulpritFiles matches non-test repository .go filenames mentioned in
// spec audit gap descriptions against repoFiles in first-seen order.
func ExtractGapCulpritFiles(gaps []string, repoFiles []string) []string {
	if len(gaps) == 0 || len(repoFiles) == 0 {
		return nil
	}
	known, exactSet, byBase := buildRepoGoFileIndex(repoFiles)
	if len(known) == 0 {
		return nil
	}
	var culprits []string
	seen := make(map[string]struct{})
	for _, gap := range gaps {
		for _, m := range goFileRefRe.FindAllStringSubmatch(gap, -1) {
			if len(m) < 2 {
				continue
			}
			matched, ok := matchRepoGoFile(m[1], exactSet, known, byBase)
			if !ok {
				continue
			}
			if _, dup := seen[matched]; dup {
				continue
			}
			seen[matched] = struct{}{}
			culprits = append(culprits, matched)
		}
	}
	return culprits
}

func buildRepoGoFileIndex(repoFiles []string) ([]string, map[string]struct{}, map[string][]string) {
	known := make([]string, 0, len(repoFiles))
	seenKnown := make(map[string]struct{}, len(repoFiles))
	exactSet := make(map[string]struct{}, len(repoFiles))
	byBase := make(map[string][]string, len(repoFiles))
	for _, raw := range repoFiles {
		norm := normalizeRepoPath(raw)
		if !isNonTestGoFile(norm) {
			continue
		}
		if _, dup := seenKnown[norm]; dup {
			continue
		}
		seenKnown[norm] = struct{}{}
		exactSet[norm] = struct{}{}
		known = append(known, norm)
		base := path.Base(norm)
		byBase[base] = append(byBase[base], norm)
	}
	// Prefer longest suffix match first so nested files (e.g. pkg/conn.go)
	// take precedence over a root file with the same basename (conn.go).
	sort.SliceStable(known, func(i, j int) bool {
		if len(known[i]) != len(known[j]) {
			return len(known[i]) > len(known[j])
		}
		return known[i] < known[j]
	})
	return known, exactSet, byBase
}

// ExtractCulpritFiles parses compiler errors (./conn.go:233:...), panic stacks
// (conn.go:233), WARNING: DATA RACE stacks, and --- FAIL: blocks in testOutput
// and returns unique non-test repository .go filenames matched against
// repoFiles in first-seen order. Test files (including swarm_contract_*_test.go)
// and Go stdlib/module-cache paths are excluded.
func ExtractCulpritFiles(testOutput string, repoFiles []string) []string {
	if strings.TrimSpace(testOutput) == "" || len(repoFiles) == 0 {
		return nil
	}

	known, exactSet, byBase := buildRepoGoFileIndex(repoFiles)
	if len(known) == 0 {
		return nil
	}

	relevant := extractFailureRelevantLines(testOutput)
	var culprits []string
	seenCulprit := make(map[string]struct{})
	for _, line := range relevant {
		matches := goFileLineRefRe.FindAllStringSubmatch(line, -1)
		for _, m := range matches {
			if len(m) < 2 {
				continue
			}
			matched, ok := matchRepoGoFile(m[1], exactSet, known, byBase)
			if !ok {
				continue
			}
			if _, dup := seenCulprit[matched]; dup {
				continue
			}
			seenCulprit[matched] = struct{}{}
			culprits = append(culprits, matched)
		}
	}
	return culprits
}

// FilterUnifiedDiffByFiles extracts `diff --git a/<f> b/<f>` sections matching
// files in priority order (capped at maxBytes). If files is empty or no diff
// sections match, it falls back to the full diff truncated to maxBytes.
func FilterUnifiedDiffByFiles(diff string, files []string, maxBytes int) string {
	trimmed := strings.TrimSpace(diff)
	if trimmed == "" {
		return ""
	}
	prio := make(map[string]int, len(files))
	for _, f := range files {
		norm := normalizeRepoPath(f)
		if norm == "" {
			continue
		}
		if _, exists := prio[norm]; !exists {
			prio[norm] = len(prio)
		}
	}
	if len(prio) == 0 {
		return truncateError(diff, maxBytes)
	}

	sections := splitUnifiedDiffSections(diff)
	if len(sections) == 0 {
		return truncateError(diff, maxBytes)
	}

	type matchedSection struct {
		priority int
		order    int
		text     string
	}
	var matched []matchedSection
	for i, sec := range sections {
		aPath, bPath := parseGitDiffHeaderPaths(sec)
		bestPrio := -1
		if p, ok := prio[aPath]; ok {
			bestPrio = p
		}
		if p, ok := prio[bPath]; ok && (bestPrio == -1 || p < bestPrio) {
			bestPrio = p
		}
		if bestPrio >= 0 {
			matched = append(matched, matchedSection{
				priority: bestPrio,
				order:    i,
				text:     strings.TrimRight(sec, "\n"),
			})
		}
	}
	if len(matched) == 0 {
		return truncateError(diff, maxBytes)
	}

	sort.SliceStable(matched, func(i, j int) bool {
		if matched[i].priority != matched[j].priority {
			return matched[i].priority < matched[j].priority
		}
		return matched[i].order < matched[j].order
	})

	var sb strings.Builder
	for i, m := range matched {
		if i > 0 {
			sb.WriteByte('\n')
		}
		sb.WriteString(m.text)
	}
	return truncateError(sb.String(), maxBytes)
}

func extractFailureRelevantLines(testOutput string) []string {
	lines := strings.Split(testOutput, "\n")

	failedTests := make(map[string]bool)
	passedTests := make(map[string]bool)
	for _, line := range lines {
		if m := anyFailLineRe.FindStringSubmatch(line); len(m) > 1 {
			failedTests[m[1]] = true
		}
	}
	for _, line := range lines {
		if m := anyPassLineRe.FindStringSubmatch(line); len(m) > 1 {
			if !failedTests[m[1]] {
				passedTests[m[1]] = true
			}
		}
	}

	out := make([]string, 0, len(lines))
	activeTest := ""
	inRace := false
	inPanic := false

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)

		if strings.Contains(line, "WARNING: DATA RACE") {
			inRace = true
			out = append(out, line)
			continue
		}
		if inRace {
			out = append(out, line)
			if trimmed == "==================" {
				inRace = false
			}
			continue
		}

		if strings.HasPrefix(trimmed, "panic:") ||
			strings.HasPrefix(trimmed, "fatal error:") ||
			strings.HasPrefix(trimmed, "goroutine ") {
			inPanic = true
			out = append(out, line)
			continue
		}
		if inPanic {
			if anyRunLineRe.MatchString(line) || anyPassLineRe.MatchString(line) || anyFailLineRe.MatchString(line) {
				inPanic = false
			} else {
				out = append(out, line)
				continue
			}
		}

		if m := anyRunLineRe.FindStringSubmatch(line); len(m) > 1 {
			activeTest = m[1]
		} else if m := anyFailLineRe.FindStringSubmatch(line); len(m) > 1 {
			activeTest = m[1]
		} else if m := anyPassLineRe.FindStringSubmatch(line); len(m) > 1 {
			activeTest = m[1]
		} else if strings.HasPrefix(line, "FAIL\t") ||
			strings.HasPrefix(line, "ok  \t") ||
			strings.HasPrefix(line, "PASS") ||
			strings.HasPrefix(line, "# ") {
			activeTest = ""
		}

		if activeTest != "" && passedTests[activeTest] {
			continue
		}
		out = append(out, line)
	}
	return out
}

func normalizeRepoPath(p string) string {
	p = strings.TrimSpace(strings.ReplaceAll(p, "\\", "/"))
	p = strings.TrimPrefix(p, "./")
	if p == "" || p == "." {
		return ""
	}
	cleaned := path.Clean(p)
	cleaned = strings.TrimPrefix(cleaned, "./")
	if cleaned == "." {
		return ""
	}
	return cleaned
}

func isNonTestGoFile(p string) bool {
	if p == "" || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
		return false
	}
	return true
}

func isStdlibOrExternalGoPath(rawPath string) bool {
	p := strings.TrimSpace(strings.ReplaceAll(rawPath, "\\", "/"))
	if p == "" {
		return true
	}
	if strings.Contains(p, "/pkg/mod/") || strings.Contains(p, "/vendor/") {
		return true
	}
	if goroot := strings.TrimSpace(filepath.ToSlash(os.Getenv("GOROOT"))); goroot != "" {
		goroot = strings.TrimRight(goroot, "/")
		if strings.HasPrefix(p, goroot+"/") {
			return true
		}
	}
	for _, prefix := range []string{"/usr/local/go/", "/usr/lib/go/", "/usr/lib/golang/", "/opt/go/"} {
		if strings.HasPrefix(p, prefix) {
			return true
		}
	}
	if m := goSrcStdlibRe.FindStringSubmatch(p); len(m) > 1 {
		if _, isStd := goStdlibTopDirs[m[1]]; isStd {
			return true
		}
	}
	return false
}

func matchRepoGoFile(rawCand string, exactSet map[string]struct{}, knownLongestFirst []string, byBase map[string][]string) (string, bool) {
	rawCand = strings.TrimSpace(strings.ReplaceAll(rawCand, "\\", "/"))
	if rawCand == "" || !strings.HasSuffix(rawCand, ".go") || strings.HasSuffix(rawCand, "_test.go") {
		return "", false
	}
	if isStdlibOrExternalGoPath(rawCand) {
		return "", false
	}
	cand := normalizeRepoPath(rawCand)
	if cand == "" {
		return "", false
	}
	if _, ok := exactSet[cand]; ok {
		return cand, true
	}
	for _, kf := range knownLongestFirst {
		if strings.HasSuffix(cand, "/"+kf) {
			return kf, true
		}
	}
	if !strings.Contains(cand, "/") {
		if matches := byBase[cand]; len(matches) == 1 {
			return matches[0], true
		}
	}
	return "", false
}

func splitUnifiedDiffSections(diff string) []string {
	lines := strings.Split(diff, "\n")
	var sections []string
	var cur []string
	inSection := false
	for _, line := range lines {
		if strings.HasPrefix(line, "diff --git ") {
			if inSection {
				sections = append(sections, strings.Join(cur, "\n"))
			}
			cur = []string{line}
			inSection = true
			continue
		}
		if inSection {
			cur = append(cur, line)
		}
	}
	if inSection {
		sections = append(sections, strings.Join(cur, "\n"))
	}
	return sections
}

func parseGitDiffHeaderPaths(section string) (string, string) {
	first := section
	if nl := strings.IndexByte(section, '\n'); nl >= 0 {
		first = section[:nl]
	}
	rest, ok := strings.CutPrefix(first, "diff --git ")
	if !ok {
		return "", ""
	}
	fields := strings.Fields(rest)
	if len(fields) < 2 {
		return "", ""
	}
	cleanPart := func(tok, prefix string) string {
		tok = strings.Trim(tok, `"`)
		tok = strings.TrimPrefix(tok, prefix)
		return normalizeRepoPath(tok)
	}
	return cleanPart(fields[0], "a/"), cleanPart(fields[1], "b/")
}
