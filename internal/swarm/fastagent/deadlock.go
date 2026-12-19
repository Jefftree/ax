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
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

const (
	deadlockSummaryHeader    = "=== DISTILLED DEADLOCK SUMMARY ==="
	deadlockSummaryFooter    = "=== END DISTILLED DEADLOCK SUMMARY ==="
	maxDistilledGoroutines   = 6
	maxFramesPerGoroutine    = 8
	maxDeadlockSummaryBytes  = 2600
	maxDeadlockTotalOutBytes = 2950
)

var (
	goroutineHeaderRe = regexp.MustCompile(`^goroutine\s+(\d+)\s+\[([^\]]+)\]:\s*$`)
	createdByGoroutRe = regexp.MustCompile(`\s+in goroutine \d+\s*$`)
	fileLineOffsetRe  = regexp.MustCompile(`^(.+\.go:\d+)(?:\s+\+0x[0-9a-fA-F]+)?$`)
)

type stackFrame struct {
	rawFunc  string
	normFunc string
	rawPath  string
	shortLoc string
}

type parsedGoroutine struct {
	id            int
	stateRaw      string
	baseState     string
	hasWait       bool
	frames        []stackFrame
	createdByFunc string
	createdByLoc  string
}

type distilledGroup struct {
	firstID       int
	stateRaw      string
	baseState     string
	frames        []stackFrame
	createdByFunc string
	createdByLoc  string
	count         int
	score         int
	key           string
}

// HasGoroutineDeadlockDump reports whether out looks like a Go test timeout or
// runtime deadlock goroutine stack dump that has not already been distilled.
func HasGoroutineDeadlockDump(out string) bool {
	if strings.Contains(out, deadlockSummaryHeader) {
		return false
	}
	if !strings.Contains(out, "panic: test timed out after") &&
		!strings.Contains(out, "fatal error: all goroutines are asleep - deadlock!") {
		return false
	}
	for _, line := range strings.Split(out, "\n") {
		if goroutineHeaderRe.MatchString(line) {
			return true
		}
	}
	return false
}

// DistillGoroutineDump detects Go test timeout and runtime deadlock goroutine
// stack dumps, filters noise/idle goroutines, deduplicates identical stacks,
// prioritizes blocked lock/channel/select/cond/pipe goroutines, and emits a
// compact (< 3 KB) summary block at the top of the failure output.
//
// Non-timeout/non-deadlock output is returned unchanged.
func DistillGoroutineDump(out string) string {
	if !HasGoroutineDeadlockDump(out) {
		return out
	}

	lines := strings.Split(out, "\n")
	var (
		triggerLine  string
		runningTests []string
		statusLines  []string
		tailFails    []string
		goroutines   []parsedGoroutine
	)

	inRunningTests := false
	seenGoroutine := false
	for i := 0; i < len(lines); {
		line := lines[i]
		trimmed := strings.TrimSpace(line)

		if m := goroutineHeaderRe.FindStringSubmatch(line); len(m) == 3 {
			seenGoroutine = true
			inRunningTests = false
			id, _ := strconv.Atoi(m[1])
			stateRaw := strings.TrimSpace(m[2])
			baseState := stateRaw
			hasWait := false
			if comma := strings.IndexByte(stateRaw, ','); comma >= 0 {
				baseState = strings.TrimSpace(stateRaw[:comma])
				rest := stateRaw[comma+1:]
				if strings.Contains(rest, "minute") || strings.Contains(rest, "second") {
					hasWait = true
				}
			}
			g := parsedGoroutine{
				id:        id,
				stateRaw:  stateRaw,
				baseState: baseState,
				hasWait:   hasWait,
			}
			i++
			for i < len(lines) {
				cur := lines[i]
				curTrim := strings.TrimSpace(cur)
				if curTrim == "" {
					i++
					break
				}
				if goroutineHeaderRe.MatchString(cur) {
					break
				}
				if strings.HasPrefix(cur, "FAIL\t") || strings.HasPrefix(cur, "exit status ") || curTrim == "FAIL" {
					break
				}
				if strings.HasPrefix(cur, "created by ") {
					fn := strings.TrimPrefix(cur, "created by ")
					fn = createdByGoroutRe.ReplaceAllString(strings.TrimSpace(fn), "")
					g.createdByFunc = normalizeFuncCall(fn)
					i++
					if i < len(lines) && strings.HasPrefix(lines[i], "\t") {
						_, short := parseFileLine(strings.TrimSpace(lines[i]))
						g.createdByLoc = short
						i++
					}
					continue
				}
				if strings.HasPrefix(cur, "...") || strings.HasPrefix(cur, "\t") {
					i++
					continue
				}
				fn := strings.TrimSpace(cur)
				i++
				var rawPath, shortLoc string
				if i < len(lines) && strings.HasPrefix(lines[i], "\t") {
					rawPath, shortLoc = parseFileLine(strings.TrimSpace(lines[i]))
					i++
				}
				g.frames = append(g.frames, stackFrame{
					rawFunc:  fn,
					normFunc: normalizeFuncCall(fn),
					rawPath:  rawPath,
					shortLoc: shortLoc,
				})
			}
			goroutines = append(goroutines, g)
			continue
		}

		if !seenGoroutine {
			if triggerLine == "" && (strings.Contains(line, "panic: test timed out after") ||
				strings.Contains(line, "fatal error: all goroutines are asleep - deadlock!")) {
				triggerLine = trimmed
				inRunningTests = false
			} else if trimmed == "running tests:" {
				inRunningTests = true
			} else if inRunningTests {
				if strings.HasPrefix(line, "\t") || strings.HasPrefix(line, "  ") {
					if trimmed != "" {
						runningTests = append(runningTests, trimmed)
					}
				} else {
					inRunningTests = false
				}
			}
			if isConciseGoTestStatusLine(line) {
				statusLines = append(statusLines, line)
			}
		} else {
			if strings.HasPrefix(line, "FAIL\t") || strings.HasPrefix(line, "exit status ") || trimmed == "FAIL" {
				tailFails = append(tailFails, line)
			}
		}
		i++
	}

	if len(goroutines) == 0 {
		return out
	}

	groups := make(map[string]*distilledGroup)
	filteredCount := 0
	var fallbackCandidates []parsedGoroutine

	for _, g := range goroutines {
		keptFrames, score, keep := classifyGoroutine(g)
		if !keep {
			filteredCount++
			if hasAnyUserFrame(g) && !isRuntimeAlarmGoroutine(g) {
				fallbackCandidates = append(fallbackCandidates, g)
			}
			continue
		}
		addGroup(groups, g, keptFrames, score)
	}

	// If every goroutine was classified as noise (e.g. an unusual custom wait),
	// fall back to goroutines containing non-stdlib user frames so we never emit
	// an empty deadlock summary.
	if len(groups) == 0 && len(fallbackCandidates) > 0 {
		for _, g := range fallbackCandidates {
			frames := selectRelevantFrames(g)
			if len(frames) == 0 {
				continue
			}
			filteredCount--
			addGroup(groups, g, frames, 25)
		}
	}

	ranked := make([]*distilledGroup, 0, len(groups))
	for _, grp := range groups {
		ranked = append(ranked, grp)
	}
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].score != ranked[j].score {
			return ranked[i].score > ranked[j].score
		}
		if ranked[i].count != ranked[j].count {
			return ranked[i].count > ranked[j].count
		}
		return ranked[i].firstID < ranked[j].firstID
	})

	shown := ranked
	if len(shown) > maxDistilledGoroutines {
		shown = shown[:maxDistilledGoroutines]
	}

	var sb strings.Builder
	sb.WriteString(deadlockSummaryHeader)
	sb.WriteByte('\n')
	if triggerLine != "" {
		fmt.Fprintf(&sb, "Trigger: %s\n", triggerLine)
	}
	if len(runningTests) > 0 {
		shownTests := runningTests
		if len(shownTests) > 6 {
			shownTests = shownTests[:6]
		}
		fmt.Fprintf(&sb, "Running tests: %s\n", strings.Join(shownTests, ", "))
	}
	fmt.Fprintf(&sb, "Goroutines: %d total, %d distinct blocked stacks (showing top %d; %d noise/idle filtered)\n",
		len(goroutines), len(ranked), len(shown), filteredCount)

	for idx, grp := range shown {
		var entry strings.Builder
		dupTag := ""
		if grp.count > 1 {
			dupTag = fmt.Sprintf(" [x%d identical goroutines]", grp.count)
		}
		fmt.Fprintf(&entry, "\n#%d goroutine %d [%s]%s:\n", idx+1, grp.firstID, grp.stateRaw, dupTag)
		for _, f := range grp.frames {
			fmt.Fprintf(&entry, "  %s\n", f.normFunc)
			if f.shortLoc != "" {
				fmt.Fprintf(&entry, "    %s\n", f.shortLoc)
			}
		}
		if grp.createdByFunc != "" {
			if grp.createdByLoc != "" {
				fmt.Fprintf(&entry, "  created by %s (%s)\n", grp.createdByFunc, grp.createdByLoc)
			} else {
				fmt.Fprintf(&entry, "  created by %s\n", grp.createdByFunc)
			}
		}
		if sb.Len()+entry.Len()+len(deadlockSummaryFooter)+2 > maxDeadlockSummaryBytes {
			fmt.Fprintf(&sb, "\n... (%d more distinct blocked stack(s) omitted to stay under 3 KB)\n", len(shown)-idx)
			break
		}
		sb.WriteString(entry.String())
	}
	sb.WriteByte('\n')
	sb.WriteString(deadlockSummaryFooter)

	// Append concise test status lines (prioritizing failures, hung === RUN,
	// and package FAIL lines, then passes) while keeping total output < 3 KB.
	contextLines := selectConciseTestContext(statusLines, tailFails, maxDeadlockTotalOutBytes-sb.Len()-1)
	if len(contextLines) > 0 {
		sb.WriteByte('\n')
		sb.WriteString(strings.Join(contextLines, "\n"))
	}
	return sb.String()
}

func addGroup(groups map[string]*distilledGroup, g parsedGoroutine, keptFrames []stackFrame, score int) {
	createdFunc := ""
	createdLoc := ""
	if g.createdByFunc != "" && isUserFuncName(g.createdByFunc) {
		createdFunc = g.createdByFunc
		createdLoc = g.createdByLoc
	}
	var keyBuf strings.Builder
	keyBuf.WriteString(g.baseState)
	for _, f := range keptFrames {
		keyBuf.WriteByte('|')
		keyBuf.WriteString(f.normFunc)
		keyBuf.WriteByte('@')
		keyBuf.WriteString(f.shortLoc)
	}
	if createdFunc != "" {
		keyBuf.WriteString("|cb:")
		keyBuf.WriteString(createdFunc)
		keyBuf.WriteByte('@')
		keyBuf.WriteString(createdLoc)
	}
	key := keyBuf.String()
	if existing, ok := groups[key]; ok {
		existing.count++
		if g.id < existing.firstID {
			existing.firstID = g.id
		}
		if score > existing.score {
			existing.score = score
		}
		if g.hasWait && !strings.Contains(existing.stateRaw, ",") {
			existing.stateRaw = g.stateRaw
		}
		return
	}
	groups[key] = &distilledGroup{
		firstID:       g.id,
		stateRaw:      g.stateRaw,
		baseState:     g.baseState,
		frames:        keptFrames,
		createdByFunc: createdFunc,
		createdByLoc:  createdLoc,
		count:         1,
		score:         score,
		key:           key,
	}
}

func classifyGoroutine(g parsedGoroutine) ([]stackFrame, int, bool) {
	if isNoiseState(g.baseState) || isRuntimeAlarmGoroutine(g) {
		return nil, 0, false
	}

	isLock := isLockBlockState(g.baseState)
	isChanSel := isChanOrSelectState(g.baseState)
	hasPipe := false
	hasSyncLockFrame := false
	userFrameCount := 0
	topNonRuntime := ""
	topIsPollOrSignal := false

	for _, f := range g.frames {
		if isPipeFrame(f.normFunc) {
			hasPipe = true
		}
		if isSyncBlockFrame(f.normFunc) {
			hasSyncLockFrame = true
		}
		if isUserFrame(f.normFunc, f.rawPath) {
			userFrameCount++
		}
		if topNonRuntime == "" && !isPureRuntimeFrame(f.normFunc, f.rawPath) {
			topNonRuntime = f.normFunc
			if strings.HasPrefix(f.normFunc, "internal/poll.") ||
				strings.HasPrefix(f.normFunc, "os/signal.") ||
				strings.HasPrefix(f.normFunc, "runtime.sig") ||
				strings.Contains(f.normFunc, "signal_recv") {
				topIsPollOrSignal = true
			}
		}
	}

	// Filter runtime / poll / signal / idle test-runner noise.
	if topNonRuntime == "" || topIsPollOrSignal {
		return nil, 0, false
	}
	if isTestingRunnerFrame(topNonRuntime) && !isLock && !hasSyncLockFrame && !hasPipe {
		return nil, 0, false
	}
	if !isLock && !hasSyncLockFrame && !hasPipe && !isChanSel && userFrameCount == 0 {
		return nil, 0, false
	}
	// Running/runnable goroutines without lock/pipe/channel involvement are
	// usually unrelated background workers or the stack dumper itself.
	if (g.baseState == "running" || g.baseState == "runnable") && !isLock && !hasPipe && userFrameCount == 0 {
		return nil, 0, false
	}

	frames := selectRelevantFrames(g)
	if len(frames) == 0 {
		return nil, 0, false
	}

	score := 0
	if isLock || hasSyncLockFrame {
		score += 100
	}
	if hasPipe {
		score += 95
	}
	if isChanSel {
		score += 70
	}
	if userFrameCount > 0 {
		score += 50 + min(userFrameCount*5, 20)
	}
	if g.hasWait {
		score += 10
	}
	if g.createdByFunc != "" && isUserFuncName(g.createdByFunc) {
		score += 5
	}
	return frames, score, true
}

func selectRelevantFrames(g parsedGoroutine) []stackFrame {
	var out []stackFrame
	for _, f := range g.frames {
		if isPureRuntimeFrame(f.normFunc, f.rawPath) {
			continue
		}
		if isTestingRunnerFrame(f.normFunc) {
			continue
		}
		if strings.HasPrefix(f.normFunc, "internal/poll.") ||
			strings.HasPrefix(f.normFunc, "syscall.") ||
			strings.HasPrefix(f.normFunc, "os/signal.") {
			continue
		}
		if isSyncInternalSlowFrame(f.normFunc) {
			continue
		}
		if isPipeFrame(f.normFunc) || isSyncBlockFrame(f.normFunc) || isUserFrame(f.normFunc, f.rawPath) {
			out = append(out, f)
			if len(out) >= maxFramesPerGoroutine {
				break
			}
		}
	}
	return out
}

func hasAnyUserFrame(g parsedGoroutine) bool {
	for _, f := range g.frames {
		if isUserFrame(f.normFunc, f.rawPath) {
			return true
		}
	}
	return false
}

func isRuntimeAlarmGoroutine(g parsedGoroutine) bool {
	for _, f := range g.frames {
		if strings.Contains(f.normFunc, "testing.(*M).startAlarm") ||
			strings.Contains(f.normFunc, "runtime/debug.Stack") ||
			strings.Contains(f.normFunc, "signal.signal_recv") ||
			strings.Contains(f.normFunc, "os/signal.signal_recv") ||
			strings.HasPrefix(f.normFunc, "runtime.gcBgMarkWorker") ||
			strings.HasPrefix(f.normFunc, "runtime.bgsweep") ||
			strings.HasPrefix(f.normFunc, "runtime.bgscavenge") ||
			strings.HasPrefix(f.normFunc, "runtime.forcegchelper") ||
			strings.HasPrefix(f.normFunc, "runtime.runfinq") {
			return true
		}
	}
	return false
}

func isNoiseState(baseState string) bool {
	switch baseState {
	case "sleep",
		"GC assist wait",
		"GC scavenge wait",
		"GC sweep wait",
		"GC worker (idle)",
		"finalizer wait",
		"force gc (idle)",
		"syscall",
		"IO wait",
		"debug call",
		"trace reader (blocked)":
		return true
	default:
		return strings.HasPrefix(baseState, "GC ")
	}
}

func isLockBlockState(baseState string) bool {
	switch baseState {
	case "sync.Mutex.Lock",
		"sync.RWMutex.Lock",
		"sync.RWMutex.RLock",
		"semacquire",
		"sync.Cond.Wait",
		"sync.WaitGroup.Wait":
		return true
	default:
		return false
	}
}

func isChanOrSelectState(baseState string) bool {
	switch baseState {
	case "chan send", "chan receive", "select":
		return true
	default:
		return false
	}
}

func isPipeFrame(fn string) bool {
	return strings.HasPrefix(fn, "net.(*pipe).Write") ||
		strings.HasPrefix(fn, "net.(*pipe).Read") ||
		strings.HasPrefix(fn, "net.(*pipe).write") ||
		strings.HasPrefix(fn, "net.(*pipe).read") ||
		strings.HasPrefix(fn, "io.(*pipe).write") ||
		strings.HasPrefix(fn, "io.(*pipe).read") ||
		strings.HasPrefix(fn, "io.(*PipeWriter).Write") ||
		strings.HasPrefix(fn, "io.(*PipeReader).Read")
}

func isSyncBlockFrame(fn string) bool {
	return strings.HasPrefix(fn, "sync.(*Mutex).Lock") ||
		strings.HasPrefix(fn, "sync.(*RWMutex).Lock") ||
		strings.HasPrefix(fn, "sync.(*RWMutex).RLock") ||
		strings.HasPrefix(fn, "sync.(*Cond).Wait") ||
		strings.HasPrefix(fn, "sync.(*WaitGroup).Wait") ||
		strings.HasPrefix(fn, "sync.(*Once).Do") ||
		strings.HasPrefix(fn, "sync.(*Once).doSlow")
}

func isSyncInternalSlowFrame(fn string) bool {
	return strings.HasPrefix(fn, "sync.(*Mutex).lockSlow") ||
		strings.HasPrefix(fn, "sync.(*RWMutex).rLockSlow") ||
		strings.HasPrefix(fn, "sync.runtime_Semacquire") ||
		strings.HasPrefix(fn, "internal/sync.")
}

func isPureRuntimeFrame(fn, rawPath string) bool {
	if strings.HasPrefix(fn, "runtime.") ||
		strings.HasPrefix(fn, "runtime/") ||
		strings.HasPrefix(fn, "internal/runtime/") ||
		strings.HasPrefix(fn, "internal/sync.") ||
		strings.HasPrefix(fn, "time.Sleep") ||
		strings.HasPrefix(fn, "testing.Main") ||
		strings.HasPrefix(fn, "testing.(*M).") {
		return true
	}
	if fn == "main.main()" && strings.HasSuffix(rawPath, "_testmain.go") {
		return true
	}
	return false
}

func isTestingRunnerFrame(fn string) bool {
	return strings.HasPrefix(fn, "testing.(*T).Run") ||
		strings.HasPrefix(fn, "testing.tRunner") ||
		strings.HasPrefix(fn, "testing.(*B).Run") ||
		strings.HasPrefix(fn, "testing.(*common).") ||
		strings.HasPrefix(fn, "testing.(*M).") ||
		strings.HasPrefix(fn, "testing.Main")
}

func isUserFrame(fn, rawPath string) bool {
	if isPureRuntimeFrame(fn, rawPath) || isTestingRunnerFrame(fn) {
		return false
	}
	if strings.HasSuffix(rawPath, "_testmain.go") {
		return false
	}
	if isStdlibPath(rawPath) {
		return false
	}
	return isUserFuncName(fn)
}

func isStdlibPath(rawPath string) bool {
	if rawPath == "" {
		return false
	}
	p := strings.ReplaceAll(rawPath, "\\", "/")
	if strings.Contains(p, "/go/src/") || strings.Contains(p, "/goroot/src/") {
		return true
	}
	for _, seg := range []string{
		"/src/runtime/",
		"/src/internal/",
		"/src/testing/",
		"/src/syscall/",
		"/src/sync/",
		"/src/net/",
		"/src/io/",
		"/src/os/",
		"/src/time/",
		"/src/context/",
		"/src/reflect/",
		"/src/bufio/",
		"/src/crypto/",
		"/src/database/",
	} {
		if strings.Contains(p, seg) {
			return true
		}
	}
	return false
}

func isUserFuncName(fn string) bool {
	for _, pfx := range []string{
		"runtime.", "runtime/",
		"internal/",
		"testing.",
		"syscall.",
		"os/signal.", "os.", "signal.",
		"sync.", "sync/",
		"net.", "net/",
		"io.", "io/",
		"time.",
		"context.",
		"reflect.",
		"bufio.",
		"fmt.",
		"strings.",
		"bytes.",
		"encoding/",
		"crypto/",
		"database/",
	} {
		if strings.HasPrefix(fn, pfx) {
			return false
		}
	}
	return fn != ""
}

// normalizeFuncCall strips pointer/value arguments from the trailing call
// parentheses while preserving method receivers like (*Store).Transfer(...).
func normalizeFuncCall(fn string) string {
	fn = strings.TrimSpace(fn)
	if !strings.HasSuffix(fn, ")") {
		return fn
	}
	depth := 0
	openIdx := -1
	for i := len(fn) - 1; i >= 0; i-- {
		switch fn[i] {
		case ')':
			depth++
		case '(':
			depth--
			if depth == 0 {
				openIdx = i
			}
		}
		if openIdx != -1 {
			break
		}
	}
	if openIdx == -1 {
		return fn
	}
	args := strings.TrimSpace(fn[openIdx+1 : len(fn)-1])
	if args == "" {
		return fn[:openIdx] + "()"
	}
	return fn[:openIdx] + "(...)"
}

func parseFileLine(s string) (rawPath, shortLoc string) {
	s = strings.TrimSpace(s)
	if m := fileLineOffsetRe.FindStringSubmatch(s); len(m) == 2 {
		s = m[1]
	} else if sp := strings.IndexByte(s, ' '); sp >= 0 {
		s = s[:sp]
	}
	colon := strings.LastIndexByte(s, ':')
	if colon == -1 {
		return s, filepath.Base(s)
	}
	filePart := s[:colon]
	linePart := s[colon+1:]
	slashPath := strings.ReplaceAll(filePart, "\\", "/")
	if idx := strings.Index(slashPath, "/go/src/"); idx >= 0 {
		return filePart, slashPath[idx+len("/go/src/"):] + ":" + linePart
	}
	return filePart, filepath.Base(slashPath) + ":" + linePart
}

func isConciseGoTestStatusLine(line string) bool {
	if goTestRunRe.MatchString(line) || goTestTopPassRe.MatchString(line) || goTestTopFailRe.MatchString(line) {
		return true
	}
	if strings.HasPrefix(line, "FAIL\t") || strings.HasPrefix(line, "ok  \t") || strings.HasPrefix(line, "ok\t") {
		return true
	}
	return strings.Contains(line, "WARNING: DATA RACE")
}

func selectConciseTestContext(statusLines, tailFails []string, budget int) []string {
	if budget <= 0 {
		return nil
	}
	passed := make(map[string]bool)
	for _, line := range statusLines {
		if m := goTestTopPassRe.FindStringSubmatch(line); len(m) > 1 {
			passed[m[1]] = true
		}
	}
	var highPri, lowPri []string
	for _, line := range statusLines {
		switch {
		case goTestTopFailRe.MatchString(line) || strings.HasPrefix(line, "FAIL\t") || strings.Contains(line, "WARNING: DATA RACE"):
			highPri = append(highPri, line)
		case goTestRunRe.MatchString(line):
			m := goTestRunRe.FindStringSubmatch(line)
			if len(m) > 1 && !passed[topTestName(m[1])] {
				highPri = append(highPri, line)
			}
		case goTestTopPassRe.MatchString(line):
			lowPri = append(lowPri, line)
		}
	}
	highPri = append(highPri, tailFails...)

	var out []string
	used := 0
	appendWithin := func(candidates []string) {
		for _, line := range candidates {
			need := len(line)
			if len(out) > 0 {
				need++
			}
			if used+need > budget {
				break
			}
			out = append(out, line)
			used += need
		}
	}
	appendWithin(highPri)
	appendWithin(lowPri)
	return out
}
