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

// Command runner executes the 6 offline-verifiable Tier 2 Go coding tasks
// against a pluggable backend and computes the composite autoresearch score.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

type taskResult struct {
	Task         string  `json:"task"`
	Passed       bool    `json:"passed"`
	TaskScore    float64 `json:"task_score"`
	WallClockSec float64 `json:"wall_clock_s"`
	Tokens       int64   `json:"tokens"`
	Error        string  `json:"error,omitempty"`
}

type tier2Report struct {
	Backend       string       `json:"backend"`
	TimestampUTC  string       `json:"timestamp_utc"`
	TasksTotal    int          `json:"tasks_total"`
	TasksPassed   int          `json:"tasks_passed"`
	PassRate      float64      `json:"pass_rate"`
	WallClockSec  float64      `json:"wall_clock_s"`
	TotalTokens   int64        `json:"total_tokens"`
	NormWallClock float64      `json:"norm_wall_clock"`
	NormTokens    float64      `json:"norm_tokens"`
	Score         float64      `json:"score"`
	Results       []taskResult `json:"results"`
}

type backendResponse struct {
	Tokens int64  `json:"tokens"`
	Error  string `json:"error,omitempty"`
}

func main() {
	var (
		backend        = flag.String("backend", "verify-only", "backend: verify-only, single-agent, stock-ax-fanout, ax-swarm, exec")
		backendCmd     = flag.String("backend-cmd", "", "external command for exec/single-agent/stock-ax-fanout/ax-swarm (receives WORKDIR and PROMPT env vars)")
		tasksDir       = flag.String("tasks-dir", "bench/tier2/tasks", "directory containing 01-*..06-* task fixtures")
		filter         = flag.String("filter", "", "optional substring filter on task directory name")
		outPath        = flag.String("out", "", "optional path to write JSON report")
		taskTimeout    = flag.Duration("timeout", 15*time.Minute, "per-task execution timeout")
		baselineWallS  = flag.Float64("baseline-wall-s", 300.0, "normalization baseline wall clock seconds")
		baselineTokens = flag.Float64("baseline-tokens", 100000.0, "normalization baseline total tokens")
	)
	flag.Parse()

	entries, err := os.ReadDir(*tasksDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "reading tasks dir %s: %v\n", *tasksDir, err)
		os.Exit(2)
	}
	var taskNames []string
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		if *filter != "" && !strings.Contains(e.Name(), *filter) {
			continue
		}
		taskNames = append(taskNames, e.Name())
	}
	sort.Strings(taskNames)
	if len(taskNames) == 0 {
		fmt.Fprintf(os.Stderr, "no tasks matched in %s\n", *tasksDir)
		os.Exit(2)
	}

	rep := tier2Report{
		Backend:      *backend,
		TimestampUTC: time.Now().UTC().Format(time.RFC3339),
		TasksTotal:   len(taskNames),
	}

	for _, name := range taskNames {
		srcDir := filepath.Join(*tasksDir, name)
		res := runTask(srcDir, name, *backend, *backendCmd, *taskTimeout)
		rep.Results = append(rep.Results, res)
		if res.Passed {
			rep.TasksPassed++
		}
		rep.WallClockSec += res.WallClockSec
		rep.TotalTokens += res.Tokens
	}

	rep.PassRate = float64(rep.TasksPassed) / float64(rep.TasksTotal)
	rep.NormWallClock = math.Max(rep.WallClockSec / *baselineWallS, 0.01)
	if rep.TotalTokens > 0 {
		rep.NormTokens = math.Max(float64(rep.TotalTokens) / *baselineTokens, 0.01)
	} else {
		rep.NormTokens = 1.0
	}
	rep.Score = rep.PassRate / (rep.NormWallClock * rep.NormTokens)

	raw, _ := json.MarshalIndent(rep, "", "  ")
	if *outPath != "" {
		if err := os.WriteFile(*outPath, raw, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "writing %s: %v\n", *outPath, err)
			os.Exit(1)
		}
	}
	fmt.Println(string(raw))
	fmt.Printf("TIER2_SUMMARY backend=%s passed=%d/%d pass_rate=%.3f wall_s=%.2f tokens=%d score=%.4f\n",
		rep.Backend, rep.TasksPassed, rep.TasksTotal, rep.PassRate, rep.WallClockSec, rep.TotalTokens, rep.Score)
}

func runTask(srcDir, name, backend, backendCmd string, timeout time.Duration) taskResult {
	res := taskResult{Task: name}
	workDir, err := os.MkdirTemp("", "ax-tier2-"+name+"-")
	if err != nil {
		res.Error = fmt.Sprintf("mktemp: %v", err)
		return res
	}
	defer os.RemoveAll(workDir)

	if err := copyDirExcluding(srcDir, workDir, "verify"); err != nil {
		res.Error = fmt.Sprintf("copy task: %v", err)
		return res
	}

	start := time.Now()
	if backend != "verify-only" {
		if backendCmd == "" {
			res.Error = fmt.Sprintf("backend %q requires --backend-cmd (or AX_TIER2_BACKEND_CMD)", backend)
			res.WallClockSec = time.Since(start).Seconds()
			return res
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		cmd := exec.CommandContext(ctx, "bash", "-c", backendCmd)
		cmd.Dir = workDir
		cmd.Env = append(os.Environ(),
			"AX_TIER2_BACKEND="+backend,
			"AX_TIER2_TASK="+name,
			"WORKDIR="+workDir,
			"PROMPT="+filepath.Join(workDir, "PROMPT.md"),
		)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		runErr := cmd.Run()
		cancel()
		var br backendResponse
		if lines := strings.Split(strings.TrimSpace(stdout.String()), "\n"); len(lines) > 0 {
			_ = json.Unmarshal([]byte(lines[len(lines)-1]), &br)
		}
		res.Tokens = br.Tokens
		if runErr != nil {
			res.Error = fmt.Sprintf("backend failed: %v (%s)", runErr, strings.TrimSpace(stderr.String()))
			res.WallClockSec = time.Since(start).Seconds()
			return res
		}
		if br.Error != "" {
			res.Error = br.Error
			res.WallClockSec = time.Since(start).Seconds()
			return res
		}
	}

	verifyScript, err := filepath.Abs(filepath.Join(srcDir, "verify", "verify.sh"))
	if err != nil {
		res.Error = err.Error()
		res.WallClockSec = time.Since(start).Seconds()
		return res
	}
	vctx, vcancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer vcancel()
	vcmd := exec.CommandContext(vctx, verifyScript, workDir)
	out, verr := vcmd.CombinedOutput()
	res.WallClockSec = time.Since(start).Seconds()
	res.TaskScore = parseScore(string(out))
	if verr == nil {
		res.Passed = true
		if res.TaskScore == 0 {
			res.TaskScore = 1.0
		}
	} else {
		lines := strings.Split(strings.TrimSpace(string(out)), "\n")
		tail := lines[len(lines)-1]
		if len(tail) > 200 {
			tail = tail[:200]
		}
		res.Error = fmt.Sprintf("verify failed: %s", tail)
	}
	return res
}

func parseScore(out string) float64 {
	for _, line := range strings.Split(out, "\n") {
		if after, ok := strings.CutPrefix(strings.TrimSpace(line), "SCORE="); ok {
			if v, err := strconv.ParseFloat(after, 64); err == nil {
				return v
			}
		}
	}
	return 0
}

func copyDirExcluding(src, dst, excludeTop string) error {
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		if rel == excludeTop || strings.HasPrefix(rel, excludeTop+string(filepath.Separator)) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, info.Mode())
	})
}
