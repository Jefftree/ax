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

// Package gate implements a serialized verifier and merge/select gate for git
// patch submissions in collaborative and speculative swarm modes.
package gate

import (
	"bytes"
	"context"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/fastagent"
)

// Mode controls how accepted patches are integrated.
type Mode string

const (
	// ModeCollaborative merges passing patches sequentially onto the staging
	// branch, advancing baseSHA on each accepted submission.
	ModeCollaborative Mode = "collaborative"
	// ModeSpeculative evaluates every patch independently against origBaseSHA
	// and tracks the highest-scoring passing patch on a leaderboard.
	ModeSpeculative Mode = "speculative"
)

const (
	maxBoardOutputBytes    = 4096
	defaultBenchGOMAXPROCS = 4
)

var hostNumCPU = runtime.NumCPU

// VerifyRunner executes a verification or build command for dir and returns its
// combined stdout/stderr output. When nil in Config, Gate runs commands locally
// via os/exec.
type VerifyRunner func(ctx context.Context, dir string, extraEnv, argv []string) (string, error)

// Config configures a Gate.
type Config struct {
	RepoDir         string
	Prompt          string
	Mode            Mode
	RankBySpeed     bool
	FastCheck       []string
	VerifyCmd       []string
	FastTimeout     time.Duration
	VerifyTimeout   time.Duration
	VerifyRunner    VerifyRunner
	Board           board.Store
	Env             []string
	BenchGOMAXPROCS int
	GitAuthorName   string
	GitAuthorEmail  string
}

// Submission is a single worker patch submitted to the gate.
type Submission struct {
	Worker       string            `json:"worker"`
	BaseSHA      string            `json:"base_sha,omitempty"`
	Patch        string            `json:"patch"`
	Summary      string            `json:"summary,omitempty"`
	Metadata     map[string]string `json:"metadata,omitempty"`
	SkipVerify   bool              `json:"skip_verify,omitempty"`
	SkipAPICheck bool              `json:"skip_api_check,omitempty"`
	Priority     int               `json:"priority,omitempty"`
}

// Result describes the outcome of verifying and (if collaborative) merging a
// submission.
type Result struct {
	Accepted       bool          `json:"accepted"`
	NewBaseSHA     string        `json:"new_base_sha,omitempty"`
	Score          float64       `json:"score"`
	Runtime        time.Duration `json:"runtime,omitempty"`
	ProfileSummary string        `json:"profile_summary,omitempty"`
	Stage          string        `json:"stage"`
	Output         string        `json:"output,omitempty"`
	Error          string        `json:"error,omitempty"`
	Duration       time.Duration `json:"duration"`
	SubmittedAt    time.Time     `json:"submitted_at"`
}

// LeaderEntry records a passing speculative submission.
type LeaderEntry struct {
	Worker         string        `json:"worker"`
	Summary        string        `json:"summary,omitempty"`
	Score          float64       `json:"score"`
	Runtime        time.Duration `json:"runtime,omitempty"`
	Priority       int           `json:"priority,omitempty"`
	ProfileSummary string        `json:"profile_summary,omitempty"`
	Patch          string        `json:"-"`
	BaseSHA        string        `json:"base_sha"`
	SubmittedAt    time.Time     `json:"submitted_at"`
}

// Gate serializes patch verification and integration against a git repository.
type Gate struct {
	cfg Config

	mu            sync.Mutex
	origBaseSHA   string
	baseSHA       string
	origTestFiles map[string]struct{}
	origAPI       OrigAPISnapshot
	leaderboard   []LeaderEntry
}

// New creates a Gate rooted at cfg.RepoDir.
func New(ctx context.Context, cfg Config) (*Gate, error) {
	if cfg.RepoDir == "" {
		return nil, fmt.Errorf("repo dir is required")
	}
	if cfg.Mode == "" {
		cfg.Mode = ModeCollaborative
	}
	if cfg.Mode != ModeCollaborative && cfg.Mode != ModeSpeculative {
		return nil, fmt.Errorf("invalid gate mode %q", cfg.Mode)
	}
	if cfg.FastTimeout <= 0 {
		cfg.FastTimeout = 30 * time.Second
	}
	if cfg.VerifyTimeout <= 0 {
		cfg.VerifyTimeout = 2 * time.Minute
	}
	if cfg.BenchGOMAXPROCS == 0 {
		cfg.BenchGOMAXPROCS = defaultBenchGOMAXPROCS
	}
	if cfg.GitAuthorName == "" {
		cfg.GitAuthorName = "ax-swarm"
	}
	if cfg.GitAuthorEmail == "" {
		cfg.GitAuthorEmail = "ax-swarm@local"
	}

	head, err := gitOutput(ctx, cfg.RepoDir, nil, "rev-parse", "HEAD")
	if err != nil {
		return nil, fmt.Errorf("resolve HEAD in %s: %w", cfg.RepoDir, err)
	}
	sha := strings.TrimSpace(head)
	return &Gate{
		cfg:           cfg,
		origBaseSHA:   sha,
		baseSHA:       sha,
		origTestFiles: snapshotTestFilesAtCommit(ctx, cfg.RepoDir, sha),
		origAPI:       snapshotExportedAPIAtCommit(ctx, cfg.RepoDir, sha),
	}, nil
}

// BaseSHA returns the current accepted base commit SHA.
func (g *Gate) BaseSHA() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.baseSHA
}

// Verify runs the configured VerifyCmd against the current BaseSHA in an
// isolated worktree. Returns Accepted=true when VerifyCmd is unset or passes.
func (g *Gate) Verify(ctx context.Context) Result {
	return g.VerifyWith(ctx, g.cfg.VerifyCmd)
}

// VerifyWith runs cmd against the current BaseSHA in an isolated worktree.
// Returns Accepted=true when cmd is empty or exits 0.
func (g *Gate) VerifyWith(ctx context.Context, cmd []string, defaultEnv ...string) Result {
	start := time.Now().UTC()
	res := Result{SubmittedAt: start, Stage: "verify"}
	if len(cmd) == 0 {
		res.Accepted = true
		res.Score = 1.0
		res.Duration = time.Since(start)
		return res
	}
	g.mu.Lock()
	targetSHA := g.baseSHA
	origAPI := g.origAPI
	g.mu.Unlock()

	tmpDir, err := CreateWorktree(ctx, g.cfg.RepoDir, targetSHA)
	if err != nil {
		res.Error = err.Error()
		res.Duration = time.Since(start)
		return res
	}
	defer RemoveWorktree(g.cfg.RepoDir, tmpDir)

	if violations := CheckExportedAPIWithPrompt(origAPI, tmpDir, g.cfg.Prompt); len(violations) > 0 {
		msg := FormatAPIViolations(violations)
		res.Stage = "api_check"
		res.Output = msg
		res.Error = msg
		res.Duration = time.Since(start)
		return res
	}

	env := make([]string, 0, len(defaultEnv)+len(g.cfg.Env))
	env = append(env, defaultEnv...)
	env = append(env, g.cfg.Env...)

	vctx, cancel := context.WithTimeout(ctx, g.cfg.VerifyTimeout)
	out, err := g.runVerifyCmd(vctx, tmpDir, env, cmd)
	cancel()
	importsCleaned := false
	if err != nil {
		if cleaned, cerr := CleanUnusedImports(tmpDir, out); cerr == nil && cleaned {
			importsCleaned = true
			rctx, rcancel := context.WithTimeout(ctx, g.cfg.VerifyTimeout)
			out, err = g.runVerifyCmd(rctx, tmpDir, env, cmd)
			rcancel()
		}
	}
	if err != nil {
		out = fastagent.DistillGoroutineDump(out)
	}
	res.Output = out
	if score, ok := ParseScore(out); ok {
		res.Score = score
	}
	if err != nil {
		res.Error = fmt.Sprintf("verify failed: %v", err)
		res.Duration = time.Since(start)
		return res
	}
	if res.Score == 0 {
		if _, ok := ParseScore(out); !ok {
			res.Score = 1.0
		}
	}
	finalSHA := targetSHA
	if importsCleaned && g.cfg.Mode == ModeCollaborative {
		g.mu.Lock()
		if g.baseSHA == targetSHA {
			if newSHA, _, cerr := g.commitAndAdvance(ctx, tmpDir, Submission{
				Worker:  "gate-imports",
				Summary: "auto-clean unused imports",
			}); cerr == nil && newSHA != "" {
				g.baseSHA = newSHA
				finalSHA = newSHA
			}
		}
		g.mu.Unlock()
	}
	res.Accepted = true
	res.NewBaseSHA = finalSHA
	res.Duration = time.Since(start)
	return res
}

// CheckGoBuild verifies whether the current BaseSHA compiles with `go build ./...`
// (auto-cleaning unused imports once if needed). Non-Go repos without a root
// go.mod return (true, "").
func (g *Gate) CheckGoBuild(ctx context.Context) (bool, string) {
	if !hasGoMod(g.cfg.RepoDir) {
		return true, ""
	}
	vres := g.VerifyWith(ctx, []string{"go", "build", "./..."}, "GOTOOLCHAIN=local")
	return vres.Accepted, strings.TrimSpace(vres.Output)
}

// OrigBaseSHA returns the initial commit SHA when the gate was created.
func (g *Gate) OrigBaseSHA() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.origBaseSHA
}

// OrigAPI returns the exported Go API snapshot recorded at OrigBaseSHA.
func (g *Gate) OrigAPI() OrigAPISnapshot {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.origAPI
}

// CheckExportedAPI verifies worktreeDir against the exported Go API snapshot
// recorded at OrigBaseSHA.
func (g *Gate) CheckExportedAPI(worktreeDir string) []string {
	g.mu.Lock()
	orig := g.origAPI
	prompt := g.cfg.Prompt
	g.mu.Unlock()
	return CheckExportedAPIWithPrompt(orig, worktreeDir, prompt)
}

// Leaderboard returns a snapshot of passing speculative submissions ordered by
// descending score.
func (g *Gate) Leaderboard() []LeaderEntry {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]LeaderEntry, len(g.leaderboard))
	copy(out, g.leaderboard)
	return out
}

// Best returns the highest-scoring passing speculative entry, or nil if none.
func (g *Gate) Best() *LeaderEntry {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.leaderboard) == 0 {
		return nil
	}
	best := g.leaderboard[0]
	return &best
}

// Submit verifies a patch in an isolated temporary git worktree. Calls are
// strictly serialized so collaborative merges remain deterministic.
func (g *Gate) Submit(ctx context.Context, sub Submission) Result {
	start := time.Now().UTC()
	res := Result{SubmittedAt: start, Stage: "none"}
	if sub.Worker == "" {
		res.Error = "worker is required"
		res.Duration = time.Since(start)
		return res
	}
	if strings.TrimSpace(sub.Patch) == "" {
		res.Error = "empty patch"
		res.Duration = time.Since(start)
		return res
	}
	if err := ValidatePatchForRepo(sub.Patch, g.cfg.RepoDir); err != nil {
		res.Stage = "validate"
		res.Error = err.Error()
		res.Duration = time.Since(start)
		g.postRejection(ctx, sub, res)
		return res
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	targetSHA := g.baseSHA
	if g.cfg.Mode == ModeSpeculative {
		targetSHA = g.origBaseSHA
	}

	tmpDir, err := CreateWorktree(ctx, g.cfg.RepoDir, targetSHA)
	if err != nil {
		res.Stage = "apply"
		res.Error = err.Error()
		res.Duration = time.Since(start)
		return res
	}
	defer RemoveWorktree(g.cfg.RepoDir, tmpDir)

	// Stage 1: apply patch.
	res.Stage = "apply"
	if out, err := applyPatch(ctx, tmpDir, sub.Patch); err != nil {
		res.Output = out
		res.Error = fmt.Sprintf("patch apply failed: %v", err)
		res.Duration = time.Since(start)
		g.postRejection(ctx, sub, res)
		return res
	}

	// Stage 1b: enforce starter exported Go API contract.
	if !sub.SkipAPICheck {
		if violations := CheckExportedAPIWithPrompt(g.origAPI, tmpDir, g.cfg.Prompt); len(violations) > 0 {
			res.Stage = "api_check"
			res.Error = FormatAPIViolations(violations)
			res.Duration = time.Since(start)
			g.postRejection(ctx, sub, res)
			return res
		}
	}

	// Stage 2: optional fast check.
	importsCleaned := false
	if len(g.cfg.FastCheck) > 0 {
		res.Stage = "fast_check"
		fctx, cancel := context.WithTimeout(ctx, g.cfg.FastTimeout)
		out, err := g.runVerifyCmd(fctx, tmpDir, g.cfg.Env, g.cfg.FastCheck)
		cancel()
		if err != nil {
			if cleaned, cerr := CleanUnusedImports(tmpDir, out); cerr == nil && cleaned {
				importsCleaned = true
				rctx, rcancel := context.WithTimeout(ctx, g.cfg.FastTimeout)
				out, err = g.runVerifyCmd(rctx, tmpDir, g.cfg.Env, g.cfg.FastCheck)
				rcancel()
			}
		}
		if err != nil {
			res.Output = fastagent.DistillGoroutineDump(out)
			res.Error = fmt.Sprintf("fast check failed: %v", err)
			res.Duration = time.Since(start)
			g.postRejection(ctx, sub, res)
			return res
		}
	}

	// Stage 3: deterministic verify command.
	if len(g.cfg.VerifyCmd) > 0 && !sub.SkipVerify {
		res.Stage = "verify"
		vctx, cancel := context.WithTimeout(ctx, g.cfg.VerifyTimeout)
		verifyStart := time.Now()
		out, err := g.runVerifyCmd(vctx, tmpDir, g.cfg.Env, g.cfg.VerifyCmd)
		verifyDur := time.Since(verifyStart)
		cancel()
		if err != nil {
			if cleaned, cerr := CleanUnusedImports(tmpDir, out); cerr == nil && cleaned {
				importsCleaned = true
				rctx, rcancel := context.WithTimeout(ctx, g.cfg.VerifyTimeout)
				verifyStart = time.Now()
				out, err = g.runVerifyCmd(rctx, tmpDir, g.cfg.Env, g.cfg.VerifyCmd)
				verifyDur = time.Since(verifyStart)
				rcancel()
			}
		}
		if err != nil {
			out = fastagent.DistillGoroutineDump(out)
		}
		res.Output = out
		hasExplicitScore := false
		if score, ok := ParseScore(out); ok {
			res.Score = score
			hasExplicitScore = true
		}
		if err != nil {
			res.Error = fmt.Sprintf("verify failed: %v", err)
			res.Duration = time.Since(start)
			g.postRejection(ctx, sub, res)
			return res
		}
		if g.cfg.RankBySpeed && !hasExplicitScore {
			measuredDur, benchOut, profileSummary := g.measureSpeed(ctx, tmpDir, verifyDur)
			res.Runtime = measuredDur
			res.ProfileSummary = profileSummary
			if benchOut != "" {
				if res.Output != "" && !strings.HasSuffix(res.Output, "\n") {
					res.Output += "\n"
				}
				res.Output += benchOut
			}
			res.Score = ScoreFromElapsed(measuredDur)
		} else if g.cfg.RankBySpeed && res.ProfileSummary == "" {
			if benchLines := extractBenchLines(res.Output); benchLines != "" {
				res.ProfileSummary = truncate(benchLines, maxProfileSummaryBytes)
			}
		}
	}
	if res.Score == 0 {
		if _, ok := ParseScore(res.Output); !ok {
			res.Score = 1.0
		}
	}

	if g.cfg.Mode == ModeCollaborative {
		res.Stage = "commit"
		newSHA, out, err := g.commitAndAdvance(ctx, tmpDir, sub)
		if err != nil {
			res.Output = out
			res.Error = fmt.Sprintf("commit failed: %v", err)
			res.Duration = time.Since(start)
			g.postRejection(ctx, sub, res)
			return res
		}
		g.baseSHA = newSHA
		res.Accepted = true
		res.NewBaseSHA = newSHA
		res.Duration = time.Since(start)
		g.postCollabAccepted(ctx, sub, res)
		return res
	}

	// Speculative mode: record on leaderboard.
	effectivePatch := sub.Patch
	if importsCleaned {
		if cleanedPatch, perr := CaptureDiff(ctx, tmpDir); perr == nil && strings.TrimSpace(cleanedPatch) != "" {
			effectivePatch = cleanedPatch
		}
	}
	entry := LeaderEntry{
		Worker:         sub.Worker,
		Summary:        sub.Summary,
		Score:          res.Score,
		Runtime:        res.Runtime,
		Priority:       sub.Priority,
		ProfileSummary: res.ProfileSummary,
		Patch:          effectivePatch,
		BaseSHA:        targetSHA,
		SubmittedAt:    start,
	}
	prevBest := -1e308
	prevBestRuntime := time.Duration(0)
	prevBestPriority := 0
	if len(g.leaderboard) > 0 {
		prevBest = g.leaderboard[0].Score
		prevBestRuntime = g.leaderboard[0].Runtime
		prevBestPriority = g.leaderboard[0].Priority
	}
	g.leaderboard = append(g.leaderboard, entry)
	sort.Slice(g.leaderboard, func(i, j int) bool {
		if g.leaderboard[i].Score != g.leaderboard[j].Score {
			return g.leaderboard[i].Score > g.leaderboard[j].Score
		}
		if g.cfg.RankBySpeed && g.leaderboard[i].Runtime > 0 && g.leaderboard[j].Runtime > 0 && g.leaderboard[i].Runtime != g.leaderboard[j].Runtime {
			return g.leaderboard[i].Runtime < g.leaderboard[j].Runtime
		}
		if g.leaderboard[i].Priority != g.leaderboard[j].Priority {
			return g.leaderboard[i].Priority > g.leaderboard[j].Priority
		}
		return g.leaderboard[i].SubmittedAt.Before(g.leaderboard[j].SubmittedAt)
	})
	isNewLeader := len(g.leaderboard) == 1 ||
		entry.Score > prevBest ||
		(entry.Score == prevBest && g.cfg.RankBySpeed && entry.Runtime > 0 && prevBestRuntime > 0 && entry.Runtime < prevBestRuntime) ||
		(entry.Score == prevBest && (!g.cfg.RankBySpeed || entry.Runtime == prevBestRuntime || entry.Runtime == 0 || prevBestRuntime == 0) && entry.Priority > prevBestPriority)

	res.Accepted = true
	res.Duration = time.Since(start)
	g.postSpeculativeResult(ctx, sub, res, isNewLeader)
	return res
}

// ApplyBest applies the highest-scoring passing speculative patch onto RepoDir
// and commits it, advancing BaseSHA.
func (g *Gate) ApplyBest(ctx context.Context) (*LeaderEntry, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if len(g.leaderboard) == 0 {
		return nil, fmt.Errorf("no passing speculative submissions")
	}
	best := g.leaderboard[0]
	if g.baseSHA != g.origBaseSHA {
		if out, err := gitOutput(ctx, g.cfg.RepoDir, nil, "reset", "--hard", g.origBaseSHA); err != nil {
			return nil, fmt.Errorf("reset to orig base: %v (%s)", err, out)
		}
	}
	if out, err := applyPatch(ctx, g.cfg.RepoDir, best.Patch); err != nil {
		return nil, fmt.Errorf("apply best patch from %s: %v (%s)", best.Worker, err, out)
	}
	if _, err := gitOutput(ctx, g.cfg.RepoDir, nil, "add", "-A"); err != nil {
		return nil, fmt.Errorf("git add: %w", err)
	}
	msg := fmt.Sprintf("swarm(%s): %s (score=%.4f)", best.Worker, fallbackSummary(best.Summary), best.Score)
	if out, err := gitOutput(ctx, g.cfg.RepoDir, g.gitAuthorEnv(), "commit", "-m", msg); err != nil {
		return nil, fmt.Errorf("git commit: %v (%s)", err, out)
	}
	sha, err := gitOutput(ctx, g.cfg.RepoDir, nil, "rev-parse", "HEAD")
	if err != nil {
		return nil, err
	}
	g.baseSHA = strings.TrimSpace(sha)
	return &best, nil
}

// CommitBaseFile writes relPath to RepoDir (if it does not already exist),
// commits it, and advances BaseSHA. Used to seed coordinator shared types
// before wave 0 workers launch.
func (g *Gate) CommitBaseFile(ctx context.Context, relPath, content, message string) (string, error) {
	clean := filepath.Clean(relPath)
	if filepath.IsAbs(clean) || clean == "." || strings.HasPrefix(clean, "..") {
		return "", fmt.Errorf("invalid relative path %q", relPath)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	full := filepath.Join(g.cfg.RepoDir, clean)
	if _, err := os.Stat(full); err == nil {
		return "", fmt.Errorf("file %q already exists", clean)
	}
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		return "", err
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		return "", err
	}
	if out, err := gitOutput(ctx, g.cfg.RepoDir, nil, "add", "--", clean); err != nil {
		_ = os.Remove(full)
		return "", fmt.Errorf("git add %s: %v (%s)", clean, err, out)
	}
	if out, err := gitOutput(ctx, g.cfg.RepoDir, g.gitAuthorEnv(), "commit", "-m", message); err != nil {
		_, _ = gitOutput(context.Background(), g.cfg.RepoDir, nil, "reset", "--", clean)
		_ = os.Remove(full)
		return "", fmt.Errorf("git commit %s: %v (%s)", clean, err, out)
	}
	sha, err := gitOutput(ctx, g.cfg.RepoDir, nil, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	g.baseSHA = strings.TrimSpace(sha)
	return g.baseSHA, nil
}

// RemoveBaseFile removes relPath from RepoDir and updates BaseSHA. If HEAD's
// sole change relative to HEAD~1 was creating relPath, it resets back to HEAD~1
// to keep history clean; otherwise it commits the removal so git diff
// OrigBaseSHA..BaseSHA contains no trace of relPath. Idempotent when relPath
// does not exist.
func (g *Gate) RemoveBaseFile(ctx context.Context, relPath, message string) (string, error) {
	clean := filepath.Clean(relPath)
	if filepath.IsAbs(clean) || clean == "." || strings.HasPrefix(clean, "..") {
		return "", fmt.Errorf("invalid relative path %q", relPath)
	}
	slash := filepath.ToSlash(clean)

	g.mu.Lock()
	defer g.mu.Unlock()

	full := filepath.Join(g.cfg.RepoDir, clean)
	_, statErr := os.Stat(full)
	_, trackedErr := gitOutput(ctx, g.cfg.RepoDir, nil, "ls-files", "--error-unmatch", "--", slash)
	if statErr != nil && trackedErr != nil {
		return g.baseSHA, nil
	}

	if g.baseSHA != g.origBaseSHA {
		if changed, err := gitOutput(ctx, g.cfg.RepoDir, nil, "diff-tree", "--no-commit-id", "--name-only", "-r", "HEAD"); err == nil {
			lines := strings.Split(strings.TrimSpace(changed), "\n")
			if len(lines) == 1 && filepath.ToSlash(strings.TrimSpace(lines[0])) == slash {
				if _, prevErr := gitOutput(ctx, g.cfg.RepoDir, nil, "cat-file", "-e", "HEAD~1:"+slash); prevErr != nil {
					if out, rerr := gitOutput(ctx, g.cfg.RepoDir, nil, "reset", "--hard", "HEAD~1"); rerr != nil {
						return "", fmt.Errorf("git reset HEAD~1: %v (%s)", rerr, out)
					}
					sha, err := gitOutput(ctx, g.cfg.RepoDir, nil, "rev-parse", "HEAD")
					if err != nil {
						return "", err
					}
					g.baseSHA = strings.TrimSpace(sha)
					return g.baseSHA, nil
				}
			}
		}
	}

	if trackedErr == nil {
		if out, err := gitOutput(ctx, g.cfg.RepoDir, nil, "rm", "-f", "--", slash); err != nil {
			return "", fmt.Errorf("git rm %s: %v (%s)", slash, err, out)
		}
		if out, err := gitOutput(ctx, g.cfg.RepoDir, g.gitAuthorEnv(), "commit", "-m", message); err != nil {
			return "", fmt.Errorf("git commit remove %s: %v (%s)", slash, err, out)
		}
		sha, err := gitOutput(ctx, g.cfg.RepoDir, nil, "rev-parse", "HEAD")
		if err != nil {
			return "", err
		}
		g.baseSHA = strings.TrimSpace(sha)
	}
	_ = os.Remove(full)
	return g.baseSHA, nil
}

// ResetBase hard-resets RepoDir to sha and updates BaseSHA.
func (g *Gate) ResetBase(ctx context.Context, sha string) error {
	if strings.TrimSpace(sha) == "" {
		return fmt.Errorf("sha is required")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if out, err := gitOutput(ctx, g.cfg.RepoDir, nil, "reset", "--hard", sha); err != nil {
		return fmt.Errorf("git reset %s: %v (%s)", sha, err, out)
	}
	resolved, err := gitOutput(ctx, g.cfg.RepoDir, nil, "rev-parse", "HEAD")
	if err != nil {
		return err
	}
	g.baseSHA = strings.TrimSpace(resolved)
	return nil
}

var repoWorktreeLocks sync.Map // clean repoDir -> *sync.Mutex

func lockRepoWorktree(repoDir string) func() {
	key := filepath.Clean(repoDir)
	v, _ := repoWorktreeLocks.LoadOrStore(key, &sync.Mutex{})
	mu := v.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// CreateWorktree adds a detached git worktree at sha, serialized per repository
// so concurrent workers and gate submissions do not race on .git/worktrees.
func CreateWorktree(ctx context.Context, repoDir, sha string) (string, error) {
	dir, err := os.MkdirTemp("", "ax-swarm-wt-*")
	if err != nil {
		return "", err
	}
	_ = os.RemoveAll(dir)
	unlock := lockRepoWorktree(repoDir)
	defer unlock()
	if out, err := gitOutput(ctx, repoDir, nil, "worktree", "add", "--detach", dir, sha); err != nil {
		_ = os.RemoveAll(dir)
		return "", fmt.Errorf("git worktree add: %v (%s)", err, out)
	}
	return dir, nil
}

// RemoveWorktree removes a detached git worktree, serialized per repository.
func RemoveWorktree(repoDir, wt string) {
	unlock := lockRepoWorktree(repoDir)
	defer unlock()
	_, _ = gitOutput(context.Background(), repoDir, nil, "worktree", "remove", "--force", wt)
	_ = os.RemoveAll(wt)
}

func (g *Gate) commitAndAdvance(ctx context.Context, tmpDir string, sub Submission) (string, string, error) {
	if out, err := gitOutput(ctx, tmpDir, nil, "add", "-A"); err != nil {
		return "", out, err
	}
	msg := fmt.Sprintf("swarm(%s): %s", sub.Worker, fallbackSummary(sub.Summary))
	if out, err := gitOutput(ctx, tmpDir, g.gitAuthorEnv(), "commit", "-m", msg); err != nil {
		return "", out, err
	}
	shaOut, err := gitOutput(ctx, tmpDir, nil, "rev-parse", "HEAD")
	if err != nil {
		return "", shaOut, err
	}
	newSHA := strings.TrimSpace(shaOut)
	if out, err := gitOutput(ctx, g.cfg.RepoDir, nil, "merge", "--ff-only", newSHA); err != nil {
		return "", out, fmt.Errorf("fast-forward %s: %w", newSHA, err)
	}
	return newSHA, "", nil
}

func (g *Gate) gitAuthorEnv() []string {
	return []string{
		"GIT_AUTHOR_NAME=" + g.cfg.GitAuthorName,
		"GIT_AUTHOR_EMAIL=" + g.cfg.GitAuthorEmail,
		"GIT_COMMITTER_NAME=" + g.cfg.GitAuthorName,
		"GIT_COMMITTER_EMAIL=" + g.cfg.GitAuthorEmail,
	}
}

func (g *Gate) postCollabAccepted(ctx context.Context, sub Submission, res Result) {
	if g.cfg.Board == nil {
		return
	}
	_, _ = g.cfg.Board.Post(ctx, board.Entry{
		Kind: board.KindArtifact,
		From: "gate",
		To:   "@all",
		Body: fmt.Sprintf("merged patch from %s -> %s (%s)", sub.Worker, shortSHA(res.NewBaseSHA), fallbackSummary(sub.Summary)),
		Metadata: map[string]string{
			"worker":       sub.Worker,
			"new_base_sha": res.NewBaseSHA,
			"score":        strconv.FormatFloat(res.Score, 'f', 4, 64),
		},
	})
}

func (g *Gate) postSpeculativeResult(ctx context.Context, sub Submission, res Result, isLeader bool) {
	if g.cfg.Board == nil {
		return
	}
	tag := ""
	if isLeader {
		tag = " [NEW LEADER]"
	}
	meta := map[string]string{
		"worker": sub.Worker,
		"status": "pass",
		"score":  strconv.FormatFloat(res.Score, 'f', 4, 64),
		"leader": strconv.FormatBool(isLeader),
	}
	body := fmt.Sprintf("speculative PASS from %s: SCORE=%.4f%s (%s)", sub.Worker, res.Score, tag, fallbackSummary(sub.Summary))
	if g.cfg.RankBySpeed && res.Runtime > 0 {
		rt := FormatRuntime(res.Runtime)
		meta["runtime_ms"] = strconv.FormatFloat(float64(res.Runtime)/float64(time.Millisecond), 'f', 2, 64)
		body = fmt.Sprintf("%s: PASS in %s (SCORE=%.4f)%s (%s)", sub.Worker, rt, res.Score, tag, fallbackSummary(sub.Summary))
	}
	if summary := strings.TrimSpace(res.ProfileSummary); summary != "" {
		meta["profile_summary"] = summary
		body += "\n" + truncate(summary, 1024)
	}
	_, _ = g.cfg.Board.Post(ctx, board.Entry{
		Kind:     board.KindFinding,
		From:     "gate",
		To:       "@all",
		Body:     body,
		Metadata: meta,
	})
}

func (g *Gate) postRejection(ctx context.Context, sub Submission, res Result) {
	if g.cfg.Board == nil {
		return
	}
	snippet := truncate(strings.TrimSpace(res.Output), maxBoardOutputBytes)
	body := fmt.Sprintf("submission rejected at stage=%s: %s", res.Stage, res.Error)
	if snippet != "" {
		body += "\n" + snippet
	}
	if g.cfg.Mode == ModeSpeculative {
		_, _ = g.cfg.Board.Post(ctx, board.Entry{
			Kind: board.KindFinding,
			From: "gate",
			To:   "@all",
			Body: fmt.Sprintf("speculative FAIL from %s (SCORE=%.4f): %s", sub.Worker, res.Score, body),
			Metadata: map[string]string{
				"worker": sub.Worker,
				"status": "fail",
				"stage":  res.Stage,
				"score":  strconv.FormatFloat(res.Score, 'f', 4, 64),
			},
		})
		return
	}
	_, _ = g.cfg.Board.Post(ctx, board.Entry{
		Kind: board.KindMessage,
		From: "gate",
		To:   "@" + board.NormalizeTarget(sub.Worker),
		Body: body,
		Metadata: map[string]string{
			"worker":   sub.Worker,
			"status":   "rejected",
			"stage":    res.Stage,
			"base_sha": g.baseSHA,
		},
	})
}

// ValidatePatchForRepo checks patch against in-place edit rules for repoDir,
// requiring at least one touched .go file when repoDir contains a root go.mod.
func ValidatePatchForRepo(patch, repoDir string) error {
	requireGo := false
	if repoDir != "" {
		if _, err := os.Stat(filepath.Join(repoDir, "go.mod")); err == nil {
			requireGo = true
		}
	}
	return ValidatePatch(patch, requireGo)
}

// ValidatePatch rejects patches that add a nested go.mod (outside root go.mod)
// or, when requireGoFiles is true, touch zero .go files.
func ValidatePatch(patch string, requireGoFiles bool) error {
	var (
		hasGoFile bool
		isNewFile bool
		curPath   string
	)
	recordPath := func(p string, added bool) error {
		p = strings.TrimSpace(p)
		if p == "" || p == "/dev/null" {
			return nil
		}
		p = strings.TrimPrefix(p, "a/")
		p = strings.TrimPrefix(p, "b/")
		p = filepath.ToSlash(filepath.Clean(p))
		if added && p != "go.mod" && filepath.Base(p) == "go.mod" {
			return fmt.Errorf("rejected: do not create nested go.mod; edit existing root .go files in place")
		}
		if strings.HasSuffix(p, ".go") {
			hasGoFile = true
		}
		return nil
	}
	for _, line := range strings.Split(patch, "\n") {
		switch {
		case strings.HasPrefix(line, "diff --git "):
			isNewFile = false
			curPath = ""
			fields := strings.Fields(line)
			if len(fields) >= 4 {
				curPath = fields[3]
			}
		case strings.HasPrefix(line, "new file mode "):
			isNewFile = true
		case line == "--- /dev/null":
			isNewFile = true
		case strings.HasPrefix(line, "+++ "):
			p := strings.TrimSpace(strings.TrimPrefix(line, "+++ "))
			if idx := strings.IndexByte(p, '\t'); idx != -1 {
				p = p[:idx]
			}
			if p == "/dev/null" {
				if err := recordPath(curPath, false); err != nil {
					return err
				}
			} else if err := recordPath(p, isNewFile); err != nil {
				return err
			}
		}
	}
	if requireGoFiles && !hasGoFile {
		return fmt.Errorf("rejected: patch touches zero .go files; edit existing root .go files in place")
	}
	return nil
}

var goBenchNsRe = regexp.MustCompile(`(?m)^Benchmark\S+\s+\d+\s+([0-9]+(?:\.[0-9]+)?)\s+ns/op\b`)

// ScoreFromElapsed maps a positive measured duration to a speed score
// 1.0 / (1.0 + elapsedSec), strictly capped below 0.999 so multi-round
// optimization synthesis always triggers when Rounds > 1.
func ScoreFromElapsed(d time.Duration) float64 {
	elapsedSec := d.Seconds()
	if elapsedSec < 0 {
		elapsedSec = 0
	}
	score := 1.0 / (1.0 + elapsedSec)
	if score >= 0.999 {
		score = 0.9989
	}
	return score
}

// FormatRuntime renders a measured duration as a compact millisecond string.
func FormatRuntime(d time.Duration) string {
	ms := float64(d) / float64(time.Millisecond)
	if ms >= 10 {
		return fmt.Sprintf("%.0fms", ms)
	}
	if ms >= 1 {
		return fmt.Sprintf("%.1fms", ms)
	}
	if ms > 0 {
		return fmt.Sprintf("%.2fms", ms)
	}
	return "0ms"
}

const (
	maxProfileSummaryBytes = 2048
	pprofTimeout           = 5 * time.Second
)

func (g *Gate) measureSpeed(ctx context.Context, tmpDir string, verifyDur time.Duration) (time.Duration, string, string) {
	if isGoTestCmd(g.cfg.VerifyCmd) && hasGoMod(tmpDir) {
		env := withLocalToolchain(g.cfg.Env)
		timeout := min(g.cfg.VerifyTimeout, 30*time.Second)
		benchPkgs := findBenchmarkPackages(tmpDir)
		if len(benchPkgs) > 0 {
			if len(benchPkgs) == 1 && g.cfg.VerifyRunner == nil {
				if profDir, derr := os.MkdirTemp("", "ax-swarm-prof-*"); derr == nil {
					cpuProf := filepath.Join(profDir, "cpu.prof")
					memProf := filepath.Join(profDir, "mem.prof")
					testBin := filepath.Join(profDir, "bench.test")
					bctx, cancel := context.WithTimeout(ctx, timeout)
					out, err := g.runVerifyCmd(bctx, tmpDir, env, []string{
						"go", "test", "-bench=.", "-benchmem", "-run=^$", "-benchtime=500ms",
						"-cpuprofile=" + cpuProf, "-memprofile=" + memProf, "-o", testBin, benchPkgs[0],
					})
					cancel()
					if err == nil {
						if dur, ok := parseGoBenchDuration(out); ok {
							summary := buildProfileSummary(ctx, tmpDir, env, out, cpuProf, memProf)
							_ = os.RemoveAll(profDir)
							return dur, out, summary
						}
					}
					_ = os.RemoveAll(profDir)
				}
			}
			bctx, cancel := context.WithTimeout(ctx, timeout)
			out, err := g.runVerifyCmd(bctx, tmpDir, env, []string{"go", "test", "-bench=.", "-benchmem", "-run=^$", "-benchtime=500ms", "./..."})
			cancel()
			if err == nil {
				if dur, ok := parseGoBenchDuration(out); ok {
					summary := buildProfileSummary(ctx, tmpDir, env, out, "", "")
					return dur, out, summary
				}
			}
		}

		testPkgs := findGoTestPackages(tmpDir)
		if len(testPkgs) == 1 && g.cfg.VerifyRunner == nil {
			if profDir, derr := os.MkdirTemp("", "ax-swarm-prof-*"); derr == nil {
				cpuProf := filepath.Join(profDir, "cpu.prof")
				memProf := filepath.Join(profDir, "mem.prof")
				testBin := filepath.Join(profDir, "pkg.test")
				tctx, cancel := context.WithTimeout(ctx, timeout)
				t0 := time.Now()
				_, err := g.runVerifyCmd(tctx, tmpDir, env, []string{
					"go", "test", "-count=1",
					"-cpuprofile=" + cpuProf, "-memprofile=" + memProf, "-o", testBin, testPkgs[0],
				})
				dur := time.Since(t0)
				cancel()
				if err == nil {
					summary := buildProfileSummary(ctx, tmpDir, env, "", cpuProf, memProf)
					_ = os.RemoveAll(profDir)
					return dur, "", summary
				}
				_ = os.RemoveAll(profDir)
			}
		}

		tctx, cancel := context.WithTimeout(ctx, timeout)
		t0 := time.Now()
		_, err := g.runVerifyCmd(tctx, tmpDir, env, []string{"go", "test", "-count=1", "./..."})
		dur := time.Since(t0)
		cancel()
		if err == nil {
			return dur, "", ""
		}
	}
	return verifyDur, "", ""
}

func buildProfileSummary(ctx context.Context, tmpDir string, env []string, benchOut, cpuProf, memProf string) string {
	var sections []string
	if benchLines := extractBenchLines(benchOut); benchLines != "" {
		sections = append(sections, "Benchmark:\n"+benchLines)
	}
	if cpuTop := runPprofTop(ctx, tmpDir, env, cpuProf, false); cpuTop != "" {
		sections = append(sections, "CPU top:\n"+cpuTop)
	}
	if memTop := runPprofTop(ctx, tmpDir, env, memProf, true); memTop != "" {
		sections = append(sections, "Alloc top:\n"+memTop)
	}
	if len(sections) == 0 {
		return ""
	}
	return truncate(strings.Join(sections, "\n"), maxProfileSummaryBytes)
}

func extractBenchLines(output string) string {
	var lines []string
	for _, line := range strings.Split(output, "\n") {
		trimmed := strings.TrimSpace(line)
		if goBenchNsRe.MatchString(trimmed) {
			lines = append(lines, trimmed)
		}
	}
	return strings.Join(lines, "\n")
}

func runPprofTop(ctx context.Context, tmpDir string, env []string, profPath string, allocSpace bool) string {
	if profPath == "" {
		return ""
	}
	info, err := os.Stat(profPath)
	if err != nil || info.Size() == 0 {
		return ""
	}
	args := []string{"go", "tool", "pprof", "-top", "-nodecount=8"}
	if allocSpace {
		args = append(args, "-alloc_space")
	}
	args = append(args, profPath)

	pctx, cancel := context.WithTimeout(ctx, pprofTimeout)
	out, err := runCmd(pctx, tmpDir, env, args)
	cancel()
	if err != nil {
		return ""
	}
	return extractPprofTopTable(out)
}

func extractPprofTopTable(out string) string {
	lines := strings.Split(out, "\n")
	headerIdx := -1
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "flat") && strings.Contains(trimmed, "flat%") && strings.Contains(trimmed, "cum%") {
			headerIdx = i
			break
		}
	}
	if headerIdx == -1 {
		return ""
	}
	var kept []string
	for _, line := range lines[headerIdx:] {
		trimmed := strings.TrimRight(line, " \t\r")
		if strings.TrimSpace(trimmed) == "" {
			continue
		}
		kept = append(kept, trimmed)
		if len(kept) >= 9 { // header + up to 8 nodes
			break
		}
	}
	if len(kept) <= 1 {
		return ""
	}
	return strings.Join(kept, "\n")
}

func parseGoBenchDuration(output string) (time.Duration, bool) {
	matches := goBenchNsRe.FindAllStringSubmatch(output, -1)
	if len(matches) == 0 {
		return 0, false
	}
	var totalNs float64
	for _, m := range matches {
		if v, err := strconv.ParseFloat(m[1], 64); err == nil && v >= 0 {
			totalNs += v
		}
	}
	if totalNs <= 0 {
		return 0, false
	}
	return time.Duration(totalNs), true
}

func isGoTestCmd(cmd []string) bool {
	joined := strings.TrimSpace(strings.Join(cmd, " "))
	return strings.Contains(joined, "go test") && !strings.Contains(joined, "&&") && !strings.Contains(joined, ";") && !strings.Contains(joined, "|")
}

func hasGoMod(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, "go.mod"))
	return err == nil
}

func withLocalToolchain(env []string) []string {
	for _, kv := range env {
		if strings.HasPrefix(kv, "GOTOOLCHAIN=") {
			return env
		}
	}
	out := make([]string, 0, len(env)+1)
	out = append(out, env...)
	out = append(out, "GOTOOLCHAIN=local")
	return out
}

func findBenchmarkPackages(dir string) []string {
	pkgSet := make(map[string]struct{})
	fset := token.NewFileSet()
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == ".ax" || name == ".uniharness" || name == "verify" || name == "vendor" {
				return filepath.SkipDir
			}
			if p != dir && strings.HasPrefix(name, ".") {
				return filepath.SkipDir
			}
			return nil
		}
		name := d.Name()
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, "_test.go") {
			return nil
		}
		f, perr := parser.ParseFile(fset, p, nil, 0)
		if perr != nil {
			return nil
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || !strings.HasPrefix(fn.Name.Name, "Benchmark") || fn.Type == nil || fn.Type.Params == nil {
				continue
			}
			if len(fn.Type.Params.List) == 1 {
				pkgSet[relGoPkg(dir, filepath.Dir(p))] = struct{}{}
				break
			}
		}
		return nil
	})
	return sortedKeys(pkgSet)
}

func findGoTestPackages(dir string) []string {
	pkgSet := make(map[string]struct{})
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == ".ax" || name == ".uniharness" || name == "verify" || name == "vendor" {
				return filepath.SkipDir
			}
			if p != dir && strings.HasPrefix(name, ".") {
				return filepath.SkipDir
			}
			return nil
		}
		name := d.Name()
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, "_test.go") {
			return nil
		}
		pkgSet[relGoPkg(dir, filepath.Dir(p))] = struct{}{}
		return nil
	})
	return sortedKeys(pkgSet)
}

func relGoPkg(root, pkgDir string) string {
	rel, err := filepath.Rel(root, pkgDir)
	if err != nil || rel == "." {
		return "."
	}
	return "./" + filepath.ToSlash(rel)
}

func sortedKeys(m map[string]struct{}) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// ParseScore extracts the last numeric SCORE=<float> line from command output.
func ParseScore(output string) (float64, bool) {
	var (
		score float64
		found bool
	)
	for _, line := range strings.Split(output, "\n") {
		trimmed := strings.TrimSpace(line)
		if after, ok := strings.CutPrefix(trimmed, "SCORE="); ok {
			if v, err := strconv.ParseFloat(strings.TrimSpace(after), 64); err == nil {
				score = v
				found = true
			}
		}
	}
	return score, found
}

func applyPatch(ctx context.Context, dir, patch string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", "apply", "--3way", "--whitespace=nowarn", "-")
	cmd.Dir = dir
	cmd.Stdin = strings.NewReader(patch)
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return buf.String(), err
}

func gitOutput(ctx context.Context, dir string, extraEnv []string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return buf.String(), err
}

func (g *Gate) runVerifyCmd(ctx context.Context, dir string, extraEnv, argv []string) (string, error) {
	if g.cfg.VerifyRunner != nil {
		return g.cfg.VerifyRunner(ctx, dir, extraEnv, argv)
	}
	return runCmd(ctx, dir, g.benchEnvForCmd(extraEnv, argv), argv)
}

func (g *Gate) benchEnvForCmd(extraEnv, argv []string) []string {
	maxProcs := g.cfg.BenchGOMAXPROCS
	if maxProcs == 0 {
		maxProcs = defaultBenchGOMAXPROCS
	}
	if maxProcs < 0 || hostNumCPU() <= maxProcs {
		return extraEnv
	}
	joined := strings.Join(argv, " ")
	if !strings.Contains(joined, "-bench") {
		return extraEnv
	}
	if strings.Contains(joined, "GOMAXPROCS=") || hasEnvKey(extraEnv, "GOMAXPROCS") || strings.TrimSpace(os.Getenv("GOMAXPROCS")) != "" {
		return extraEnv
	}
	out := make([]string, 0, len(extraEnv)+1)
	out = append(out, extraEnv...)
	out = append(out, "GOMAXPROCS="+strconv.Itoa(maxProcs))
	return out
}

func hasEnvKey(env []string, key string) bool {
	prefix := key + "="
	for _, kv := range env {
		if strings.HasPrefix(kv, prefix) {
			return true
		}
	}
	return false
}

func runCmd(ctx context.Context, dir string, extraEnv, argv []string) (string, error) {
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = dir
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return buf.String(), err
}

func fallbackSummary(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "update"
	}
	return s
}

func shortSHA(sha string) string {
	if len(sha) > 8 {
		return sha[:8]
	}
	return sha
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "\n... (truncated)"
}
