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

package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/ax/internal/swarm/axbackend"
	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/gate"
	"github.com/google/ax/internal/swarm/mcp"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

const (
	// StrategyCoordinator is the resolved strategy label for coordinator-mode swarms.
	StrategyCoordinator = "coordinator"

	defaultCoordMaxConcurrent    = 6
	minCoordMaxTotalSpawns       = 8
	defaultCoordWaitTimeoutS     = 60
	maxCoordWaitTimeoutS         = 300
	defaultCoordGetDiffMaxBytes  = 64 * 1024
	maxCoordGetDiffMaxBytes      = 512 * 1024
	defaultCoordVerifyCmd        = "go test -race -v -timeout 20s ./..."
	defaultCoordVerifyTimeoutS   = 45
	minCoordVerifyTimeoutS       = 5
	maxCoordVerifyTimeoutS       = 180
	maxCoordVerifyOutputBytes    = 8 * 1024
	defaultCoordWorkerMaxTimeout = 600
	defaultCoordMaxTurns         = 40
	coordPostFinishGrace         = 15 * time.Second
	coordWorkerCancelTimeout     = 5 * time.Second
	maxCoordInventoryFiles       = 60
)

var (
	validCoordWorkerIDRe     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	validCoordReadonlyFileRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	coordGoTestRunRe         = regexp.MustCompile(`(?m)^=== RUN\s+(\S+)`)
	coordGoTestTopPassRe     = regexp.MustCompile(`(?m)^--- PASS:\s+(\S+)`)
	coordGoTestTopFailRe     = regexp.MustCompile(`(?m)^--- FAIL:\s+(\S+)`)
	coordGoCmdRe             = regexp.MustCompile(`(?:^|[;&|]\s*|&&\s*|\|\|\s*)(?:[A-Za-z_][A-Za-z0-9_]*=\S*\s+)*go\s+(?:test|build|vet|run)\b`)
)

// workerSessionCanceller is optionally implemented by backends (such as
// axbackend.AXBackend) that can delete an individual worker's remote session
// immediately upon cancellation.
type workerSessionCanceller interface {
	CancelWorker(ctx context.Context, workerID string) error
}

type coordWorker struct {
	id            string
	role          string
	agent         string
	model         string
	state         string // "running", "completed", "failed", "cancelled"
	startedAt     time.Time
	finishedAt    time.Time
	tokens        int64
	costUSD       float64
	diff          string
	strippedFiles []string
	summary       string
	errMsg        string
	observedDone  bool
	cancel        context.CancelFunc
}

type swarmCoordinatorConfig struct {
	service              *Service
	key                  swarmKey
	swarmCtx             context.Context
	req                  *v1alpha1.CreateSwarmRequest
	repoDir              string
	headSHA              string
	origStarterFiles     map[string]struct{}
	origTestFiles        map[string]struct{}
	backend              axbackend.WorkerBackend
	rawBackend           axbackend.WorkerBackend
	verifyRunner         gate.VerifyRunner
	board                board.Store
	tracker              *liveTokenTracker
	liveWorkerBoardURL   string
	workerToken          string
	defaultAgent         string
	defaultModel         string
	defaultThinkingLevel string
	maxTotalSpawns       int
	maxConcurrent        int
}

// swarmCoordinator implements mcp.CoordinatorController for one active
// coordinator-mode swarm, enforcing server-side worker concurrency, spawn
// count, token/USD/wall budgets, diff sanitization, and clean session teardown.
type swarmCoordinator struct {
	cfg swarmCoordinatorConfig

	mu                sync.Mutex
	nextWorkerNum     int
	totalSpawns       int
	activeCount       int
	workers           map[string]*coordWorker
	workerOrder       []string
	publishedReadonly map[string]struct{}
	verifyExtraFiles  map[string]struct{}
	notifyCh          chan struct{}
	finished          bool
	finishCh          chan struct{}
	winningPatch      string
	winningWorker     string
	finishSummary     string
	cancelledSiblings int

	wg sync.WaitGroup
}

var _ mcp.CoordinatorController = (*swarmCoordinator)(nil)

func newSwarmCoordinator(cfg swarmCoordinatorConfig) *swarmCoordinator {
	if cfg.maxTotalSpawns <= 0 {
		cfg.maxTotalSpawns = max(int(cfg.req.GetWorkers())*3, minCoordMaxTotalSpawns)
	}
	if cfg.maxConcurrent <= 0 {
		cfg.maxConcurrent = defaultCoordMaxConcurrent
	}
	if cfg.origStarterFiles == nil {
		cfg.origStarterFiles = snapshotCoordStarterFiles(cfg.repoDir)
	}
	if cfg.origTestFiles == nil {
		cfg.origTestFiles = snapshotCoordTestFiles(cfg.repoDir)
	}
	return &swarmCoordinator{
		cfg:               cfg,
		workers:           make(map[string]*coordWorker),
		publishedReadonly: make(map[string]struct{}),
		verifyExtraFiles:  make(map[string]struct{}),
		notifyCh:          make(chan struct{}),
		finishCh:          make(chan struct{}),
	}
}

func (c *swarmCoordinator) setLiveWorkerBoardURL(u string) {
	c.mu.Lock()
	c.cfg.liveWorkerBoardURL = u
	c.mu.Unlock()
}

func (c *swarmCoordinator) setBoard(b board.Store) {
	c.mu.Lock()
	c.cfg.board = b
	c.mu.Unlock()
}

func (c *swarmCoordinator) getBoard() board.Store {
	c.mu.Lock()
	b := c.cfg.board
	c.mu.Unlock()
	return b
}

func (c *swarmCoordinator) broadcastLocked() {
	close(c.notifyCh)
	c.notifyCh = make(chan struct{})
}

func (c *swarmCoordinator) isPublishedReadonly(path string) bool {
	norm := filepath.ToSlash(filepath.Clean(path))
	base := filepath.Base(norm)
	c.mu.Lock()
	_, okNorm := c.publishedReadonly[norm]
	_, okBase := c.publishedReadonly[base]
	c.mu.Unlock()
	return okNorm || okBase
}

func (c *swarmCoordinator) isNonStarterVerifyExtra(path string) bool {
	norm := filepath.ToSlash(filepath.Clean(path))
	if _, isStarter := c.cfg.origStarterFiles[norm]; isStarter {
		return false
	}
	c.mu.Lock()
	_, ok := c.verifyExtraFiles[norm]
	c.mu.Unlock()
	return ok
}

func (c *swarmCoordinator) stripProtectedDiffs(diff string) (string, []string) {
	if diff == "" {
		return "", nil
	}
	return gate.StripDiffFiles(diff, func(p string) bool {
		norm := filepath.ToSlash(filepath.Clean(p))
		return gate.IsContractTestPath(norm) || c.isPublishedReadonly(norm) || c.isNonStarterVerifyExtra(norm)
	})
}

func (c *swarmCoordinator) SpawnWorker(_ context.Context, req mcp.SpawnWorkerRequest) (mcp.SpawnWorkerResponse, error) {
	prompt := strings.TrimSpace(req.Prompt)
	if prompt == "" {
		return mcp.SpawnWorkerResponse{}, fmt.Errorf("%w: prompt is required", mcp.ErrCoordInvalidArgument)
	}
	agent := strings.ToLower(strings.TrimSpace(req.Agent))
	if agent == "" {
		agent = c.cfg.defaultAgent
	}
	switch agent {
	case "agy", "claude", "codex":
	default:
		return mcp.SpawnWorkerResponse{}, fmt.Errorf("%w: unsupported agent %q (want agy, claude, or codex)", mcp.ErrCoordInvalidArgument, req.Agent)
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = c.cfg.defaultModel
	}
	role := strings.ToLower(strings.TrimSpace(req.Role))
	if role == "" {
		role = "builder"
	}
	thinkingLevel := strings.TrimSpace(req.ThinkingLevel)
	if thinkingLevel == "" {
		thinkingLevel = c.cfg.defaultThinkingLevel
	}

	if err := c.cfg.swarmCtx.Err(); err != nil {
		return mcp.SpawnWorkerResponse{}, fmt.Errorf("%w: swarm wall budget or context expired: %v", mcp.ErrCoordResourceExhausted, err)
	}
	if c.cfg.tracker != nil {
		if tokenOver, usdOver, reason := c.cfg.tracker.exceeded(); tokenOver || usdOver {
			return mcp.SpawnWorkerResponse{}, fmt.Errorf("%w: %s", mcp.ErrCoordResourceExhausted, reason)
		}
	}

	c.mu.Lock()
	if c.finished {
		c.mu.Unlock()
		return mcp.SpawnWorkerResponse{}, fmt.Errorf("%w: swarm already finished", mcp.ErrCoordConflict)
	}
	if c.totalSpawns >= c.cfg.maxTotalSpawns {
		total := c.totalSpawns
		maxTotal := c.cfg.maxTotalSpawns
		c.mu.Unlock()
		return mcp.SpawnWorkerResponse{}, fmt.Errorf("%w: max total workers reached (%d/%d)", mcp.ErrCoordResourceExhausted, total, maxTotal)
	}
	if c.activeCount >= c.cfg.maxConcurrent {
		active := c.activeCount
		maxConc := c.cfg.maxConcurrent
		c.mu.Unlock()
		return mcp.SpawnWorkerResponse{}, fmt.Errorf("%w: max concurrent workers reached (%d/%d)", mcp.ErrCoordResourceExhausted, active, maxConc)
	}

	workerID := strings.TrimSpace(req.WorkerID)
	if workerID == "" {
		for {
			c.nextWorkerNum++
			cand := fmt.Sprintf("w-%d", c.nextWorkerNum)
			if _, exists := c.workers[cand]; !exists {
				workerID = cand
				break
			}
		}
	} else {
		if !validCoordWorkerIDRe.MatchString(workerID) {
			c.mu.Unlock()
			return mcp.SpawnWorkerResponse{}, fmt.Errorf("%w: invalid worker_id %q", mcp.ErrCoordInvalidArgument, workerID)
		}
		if _, exists := c.workers[workerID]; exists {
			c.mu.Unlock()
			return mcp.SpawnWorkerResponse{}, fmt.Errorf("%w: worker_id %q already exists", mcp.ErrCoordConflict, workerID)
		}
	}

	wctx, wcancel := context.WithCancel(c.cfg.swarmCtx)
	if req.TimeoutS > 0 {
		timeoutS := min(req.TimeoutS, defaultCoordWorkerMaxTimeout)
		var tcancel context.CancelFunc
		wctx, tcancel = context.WithTimeout(wctx, time.Duration(timeoutS)*time.Second)
		origCancel := wcancel
		wcancel = func() {
			tcancel()
			origCancel()
		}
	}

	cw := &coordWorker{
		id:        workerID,
		role:      role,
		agent:     agent,
		model:     model,
		state:     "running",
		startedAt: time.Now(),
		cancel:    wcancel,
	}
	c.workers[workerID] = cw
	c.workerOrder = append(c.workerOrder, workerID)
	c.totalSpawns++
	c.activeCount++
	liveBoardURL := c.cfg.liveWorkerBoardURL
	c.wg.Add(1)
	c.mu.Unlock()

	go c.runWorker(wctx, wcancel, cw, prompt, thinkingLevel, req.BasePatch, req.MaxTurns, liveBoardURL)

	return mcp.SpawnWorkerResponse{
		WorkerID: workerID,
		Status:   "running",
	}, nil
}

func (c *swarmCoordinator) runWorker(
	wctx context.Context,
	wcancel context.CancelFunc,
	cw *coordWorker,
	prompt, thinkingLevel, basePatch string,
	maxTurns int,
	liveBoardURL string,
) {
	defer c.wg.Done()
	defer wcancel()

	var (
		wres          axbackend.WorkerResult
		werr          error
		cleanPatch    string
		strippedFiles []string
	)

	wt, wtErr := gate.CreateWorktree(wctx, c.cfg.repoDir, c.cfg.headSHA)
	if wtErr != nil {
		werr = fmt.Errorf("create worker worktree: %w", wtErr)
	} else {
		defer gate.RemoveWorktree(c.cfg.repoDir, wt)
		if strings.TrimSpace(basePatch) != "" {
			if out, aerr := applyPatchText(wctx, wt, basePatch); aerr != nil {
				werr = fmt.Errorf("apply base_patch: %v (%s)", aerr, strings.TrimSpace(out))
			}
		}
		if werr == nil {
			task := axbackend.WorkerTask{
				WorkerID:      cw.id,
				Role:          cw.role,
				Agent:         cw.agent,
				Prompt:        prompt,
				WorkDir:       wt,
				BaseSHA:       c.cfg.headSHA,
				BasePatch:     basePatch,
				LiveBoardURL:  liveBoardURL,
				Token:         c.cfg.workerToken,
				Model:         cw.model,
				ThinkingLevel: thinkingLevel,
				MaxTurns:      maxTurns,
				ExtraEnv: map[string]string{
					"GOMEMLIMIT": "3GiB",
					"GOMAXPROCS": "4",
				},
			}
			wres, werr = c.cfg.backend.RunWorker(wctx, task)

			rawPatch := wres.Patch
			if werr == nil {
				if rawPatch == "" {
					if captured, cerr := gate.CaptureDiff(context.WithoutCancel(wctx), wt); cerr == nil {
						rawPatch = captured
					}
				} else if strings.TrimSpace(basePatch) != "" {
					if composed, cerr := composePatchOverBase(context.WithoutCancel(wctx), c.cfg.repoDir, c.cfg.headSHA, basePatch, rawPatch); cerr == nil {
						rawPatch = composed
					}
				}
			} else if wres.Partial && strings.TrimSpace(rawPatch) != "" {
				if strings.TrimSpace(basePatch) != "" {
					if composed, cerr := composePatchOverBase(context.WithoutCancel(wctx), c.cfg.repoDir, c.cfg.headSHA, basePatch, rawPatch); cerr == nil {
						rawPatch = composed
					}
				}
			}
			cleanPatch, strippedFiles = c.stripProtectedDiffs(rawPatch)
		}
	}

	costUSD := EstimateWorkerResultCostUSD(CostModelHint(cw.model, cw.agent), wres)

	c.mu.Lock()
	cw.finishedAt = time.Now()
	cw.tokens = wres.Tokens
	cw.costUSD = costUSD
	cw.summary = strings.TrimSpace(wres.Summary)
	cw.diff = cleanPatch
	cw.strippedFiles = strippedFiles
	if cw.state != "cancelled" {
		switch {
		case errors.Is(wctx.Err(), context.Canceled):
			cw.state = "cancelled"
			if cw.errMsg == "" {
				cw.errMsg = "cancelled"
			}
		case errors.Is(wctx.Err(), context.DeadlineExceeded):
			cw.state = "failed"
			cw.errMsg = "worker timed out"
		case werr != nil:
			cw.state = "failed"
			cw.errMsg = werr.Error()
		default:
			cw.state = "completed"
		}
	}
	if c.activeCount > 0 {
		c.activeCount--
	}
	c.broadcastLocked()
	c.mu.Unlock()
}

func (c *swarmCoordinator) WaitWorkers(ctx context.Context, req mcp.WaitWorkersRequest) (mcp.WaitWorkersResponse, error) {
	timeoutS := req.TimeoutS
	if timeoutS <= 0 {
		timeoutS = defaultCoordWaitTimeoutS
	}
	if timeoutS > maxCoordWaitTimeoutS {
		timeoutS = maxCoordWaitTimeoutS
	}

	c.mu.Lock()
	for _, id := range req.WorkerIDs {
		if _, ok := c.workers[id]; !ok {
			c.mu.Unlock()
			return mcp.WaitWorkersResponse{}, fmt.Errorf("%w: unknown worker_id %q", mcp.ErrCoordNotFound, id)
		}
	}
	c.mu.Unlock()

	timer := time.NewTimer(time.Duration(timeoutS) * time.Second)
	defer timer.Stop()

	explicitIDs := len(req.WorkerIDs) > 0
	for {
		c.mu.Lock()
		targetIDs := req.WorkerIDs
		if !explicitIDs {
			targetIDs = c.workerOrder
		}

		ready := false
		if len(targetIDs) == 0 {
			ready = true
		} else if req.WaitAll {
			ready = true
			for _, id := range targetIDs {
				if cw := c.workers[id]; cw != nil && cw.state == "running" {
					ready = false
					break
				}
			}
		} else if explicitIDs {
			for _, id := range targetIDs {
				if cw := c.workers[id]; cw != nil && cw.state != "running" {
					ready = true
					break
				}
			}
		} else {
			anyRunning := false
			for _, id := range targetIDs {
				cw := c.workers[id]
				if cw == nil {
					continue
				}
				if cw.state == "running" {
					anyRunning = true
				} else if !cw.observedDone {
					ready = true
					break
				}
			}
			if !anyRunning {
				ready = true
			}
		}

		if ready {
			resp := c.snapshotWorkersLocked(targetIDs, false)
			c.mu.Unlock()
			return resp, nil
		}
		ch := c.notifyCh
		c.mu.Unlock()

		select {
		case <-ch:
		case <-timer.C:
			c.mu.Lock()
			targetIDs := req.WorkerIDs
			if !explicitIDs {
				targetIDs = c.workerOrder
			}
			resp := c.snapshotWorkersLocked(targetIDs, true)
			c.mu.Unlock()
			return resp, nil
		case <-ctx.Done():
			return mcp.WaitWorkersResponse{}, ctx.Err()
		case <-c.cfg.swarmCtx.Done():
			c.mu.Lock()
			targetIDs := req.WorkerIDs
			if !explicitIDs {
				targetIDs = c.workerOrder
			}
			resp := c.snapshotWorkersLocked(targetIDs, true)
			c.mu.Unlock()
			return resp, nil
		}
	}
}

func (c *swarmCoordinator) snapshotWorkersLocked(targetIDs []string, timedOut bool) mcp.WaitWorkersResponse {
	now := time.Now()
	statuses := make([]mcp.WorkerStatus, 0, len(targetIDs))
	active := 0
	completed := 0
	for _, id := range targetIDs {
		cw := c.workers[id]
		if cw == nil {
			continue
		}
		end := cw.finishedAt
		if end.IsZero() {
			end = now
		}
		dur := end.Sub(cw.startedAt).Seconds()
		if dur < 0 {
			dur = 0
		}
		if cw.state == "running" {
			active++
		} else {
			cw.observedDone = true
			completed++
		}
		statuses = append(statuses, mcp.WorkerStatus{
			WorkerID:  cw.id,
			Role:      cw.role,
			Agent:     cw.agent,
			Model:     cw.model,
			State:     cw.state,
			DurationS: dur,
			Tokens:    cw.tokens,
			CostUSD:   cw.costUSD,
			DiffBytes: len(cw.diff),
			Summary:   cw.summary,
			Error:     cw.errMsg,
		})
	}
	return mcp.WaitWorkersResponse{
		Workers:        statuses,
		ActiveCount:    active,
		CompletedCount: completed,
		TimedOut:       timedOut,
	}
}

func (c *swarmCoordinator) GetDiff(_ context.Context, req mcp.GetDiffRequest) (mcp.GetDiffResponse, error) {
	id := strings.TrimSpace(req.WorkerID)
	if id == "" {
		return mcp.GetDiffResponse{}, fmt.Errorf("%w: worker_id is required", mcp.ErrCoordInvalidArgument)
	}
	c.mu.Lock()
	cw, ok := c.workers[id]
	if !ok {
		c.mu.Unlock()
		return mcp.GetDiffResponse{}, fmt.Errorf("%w: unknown worker_id %q", mcp.ErrCoordNotFound, id)
	}
	diff := cw.diff
	stripped := slices.Clone(cw.strippedFiles)
	c.mu.Unlock()

	cleanDiff, extraStripped := c.stripProtectedDiffs(diff)
	if len(extraStripped) > 0 {
		seen := make(map[string]struct{}, len(stripped)+len(extraStripped))
		for _, p := range stripped {
			seen[p] = struct{}{}
		}
		for _, p := range extraStripped {
			if _, dup := seen[p]; !dup {
				seen[p] = struct{}{}
				stripped = append(stripped, p)
			}
		}
	}

	maxBytes := req.MaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultCoordGetDiffMaxBytes
	}
	if maxBytes > maxCoordGetDiffMaxBytes {
		maxBytes = maxCoordGetDiffMaxBytes
	}
	totalBytes := len(cleanDiff)
	truncated := false
	if totalBytes > maxBytes {
		cleanDiff = cleanDiff[:maxBytes]
		truncated = true
	}
	return mcp.GetDiffResponse{
		WorkerID:      id,
		Diff:          cleanDiff,
		Bytes:         len(cleanDiff),
		TotalBytes:    totalBytes,
		Truncated:     truncated,
		StrippedFiles: stripped,
	}, nil
}

func (c *swarmCoordinator) VerifyPatch(ctx context.Context, req mcp.VerifyPatchRequest) (mcp.VerifyPatchResponse, error) {
	start := time.Now()
	patch := req.Patch
	workerID := strings.TrimSpace(req.WorkerID)
	if strings.TrimSpace(patch) == "" && workerID != "" {
		c.mu.Lock()
		cw, ok := c.workers[workerID]
		if !ok {
			c.mu.Unlock()
			return mcp.VerifyPatchResponse{}, fmt.Errorf("%w: unknown worker_id %q", mcp.ErrCoordNotFound, workerID)
		}
		if cw.state == "running" && strings.TrimSpace(cw.diff) == "" {
			c.mu.Unlock()
			return mcp.VerifyPatchResponse{}, fmt.Errorf("%w: worker %q is still running", mcp.ErrCoordConflict, workerID)
		}
		patch = cw.diff
		c.mu.Unlock()
	}

	// Validate all extra_files paths upfront before touching disk.
	cleanedExtra := make(map[string]string, len(req.ExtraFiles))
	for p, content := range req.ExtraFiles {
		rel, err := cleanRelativeFilePath(p)
		if err != nil {
			return mcp.VerifyPatchResponse{}, fmt.Errorf("%w: extra_files[%q]: %v", mcp.ErrCoordInvalidArgument, p, err)
		}
		cleanedExtra[rel] = content
	}
	if len(cleanedExtra) > 0 {
		c.mu.Lock()
		for rel := range cleanedExtra {
			c.verifyExtraFiles[rel] = struct{}{}
		}
		c.mu.Unlock()
	}

	cleanPatch, _ := c.stripProtectedDiffs(patch)

	wt, err := gate.CreateWorktree(ctx, c.cfg.repoDir, c.cfg.headSHA)
	if err != nil {
		return mcp.VerifyPatchResponse{}, fmt.Errorf("create verify worktree: %w", err)
	}
	var roPaths []string
	defer func() {
		for _, p := range roPaths {
			_ = os.Chmod(p, 0o644)
		}
		gate.RemoveWorktree(c.cfg.repoDir, wt)
	}()

	if strings.TrimSpace(cleanPatch) != "" {
		if out, aerr := applyPatchText(ctx, wt, cleanPatch); aerr != nil {
			return mcp.VerifyPatchResponse{
				Passed:    false,
				Compiles:  false,
				DurationS: time.Since(start).Seconds(),
				Output:    truncateCoordOutput(out, maxCoordVerifyOutputBytes),
				Error:     fmt.Sprintf("patch apply failed: %v", aerr),
			}, nil
		}
	}

	// Write extra_files read-only (0444) after patch apply so hidden tests cannot
	// be overwritten by the candidate patch.
	extraKeys := make([]string, 0, len(cleanedExtra))
	for rel := range cleanedExtra {
		extraKeys = append(extraKeys, rel)
	}
	sort.Strings(extraKeys)
	for _, rel := range extraKeys {
		dst := filepath.Join(wt, rel)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return mcp.VerifyPatchResponse{}, fmt.Errorf("mkdir for extra file %s: %w", rel, err)
		}
		_ = os.Remove(dst)
		if err := os.WriteFile(dst, []byte(cleanedExtra[rel]), 0o444); err != nil {
			return mcp.VerifyPatchResponse{}, fmt.Errorf("write extra file %s: %w", rel, err)
		}
		_ = os.Chmod(dst, 0o444)
		roPaths = append(roPaths, dst)
	}

	cmdStr := strings.TrimSpace(req.Cmd)
	if cmdStr == "" {
		cmdStr = defaultCoordVerifyCmd
	}
	timeoutS := req.TimeoutS
	if timeoutS <= 0 {
		timeoutS = defaultCoordVerifyTimeoutS
	}
	if timeoutS < minCoordVerifyTimeoutS {
		timeoutS = minCoordVerifyTimeoutS
	}
	if timeoutS > maxCoordVerifyTimeoutS {
		timeoutS = maxCoordVerifyTimeoutS
	}

	vctx, vcancel := context.WithTimeout(ctx, time.Duration(timeoutS)*time.Second)
	defer vcancel()

	extraEnv := []string{"GOTOOLCHAIN=local", "GOMEMLIMIT=3GiB", "GOMAXPROCS=4"}
	argv := []string{"bash", "-c", cmdStr}

	var (
		rawOut string
		runErr error
	)
	if c.cfg.verifyRunner != nil {
		rawOut, runErr = c.cfg.verifyRunner(vctx, wt, extraEnv, argv)
	} else {
		rawOut, runErr = runLocalVerifyCmd(vctx, wt, extraEnv, argv)
	}

	isGoCmd := isGoVerifyCmd(cmdStr)
	timedOut := errors.Is(vctx.Err(), context.DeadlineExceeded) ||
		(isGoCmd && runErr != nil && (strings.Contains(rawOut, "test timed out") || strings.Contains(rawOut, "panic: test timed out")))

	passed, compiles, passCount, failCount, hasRace := parseCoordVerifyOutput(isGoCmd, rawOut, runErr, timedOut)
	out := truncateCoordOutput(rawOut, maxCoordVerifyOutputBytes)

	resp := mcp.VerifyPatchResponse{
		Passed:    passed,
		Compiles:  compiles,
		PassCount: passCount,
		FailCount: failCount,
		HasRace:   hasRace,
		TimedOut:  timedOut,
		DurationS: time.Since(start).Seconds(),
		Output:    out,
	}
	if runErr != nil && !passed {
		resp.Error = runErr.Error()
	}

	if c.cfg.service != nil {
		var tokens int64
		if c.cfg.tracker != nil {
			tokens = c.cfg.tracker.currentTotal()
		}
		_, _ = c.cfg.service.publishEvent(context.WithoutCancel(ctx), c.cfg.key.atespace, c.cfg.key.id, &v1alpha1.SwarmEvent{
			Kind:       "phase",
			WorkerId:   "coordinator",
			Message:    fmt.Sprintf("ax_verify_patch(worker=%q): passed=%v compiles=%v pass=%d fail=%d race=%v timed_out=%v dur=%.1fs", workerID, passed, compiles, passCount, failCount, hasRace, timedOut, resp.DurationS),
			State:      v1alpha1.SwarmState_SWARM_STATE_RUNNING,
			TokensUsed: tokens,
		})
	}

	return resp, nil
}

func (c *swarmCoordinator) PublishReadonly(ctx context.Context, req mcp.PublishReadonlyRequest) (mcp.PublishReadonlyResponse, error) {
	filename := strings.TrimSpace(req.Filename)
	if !isSafeCoordReadonlyFilename(filename) {
		return mcp.PublishReadonlyResponse{}, fmt.Errorf("%w: invalid filename %q (must be a safe root-level filename)", mcp.ErrCoordInvalidArgument, req.Filename)
	}
	if strings.TrimSpace(req.Content) == "" {
		return mcp.PublishReadonlyResponse{}, fmt.Errorf("%w: content is required", mcp.ErrCoordInvalidArgument)
	}
	sum := sha256.Sum256([]byte(req.Content))
	shaHex := hex.EncodeToString(sum[:])

	b := c.getBoard()
	if b == nil {
		return mcp.PublishReadonlyResponse{}, errors.New("swarm board not configured")
	}
	saved, err := b.Post(ctx, board.Entry{
		Kind: board.KindArtifact,
		From: "coordinator",
		To:   "@all",
		Body: req.Content,
		Metadata: map[string]string{
			"oracle_file":   filename,
			"oracle_sha256": shaHex,
			"readonly":      "true",
		},
	})
	if err != nil {
		return mcp.PublishReadonlyResponse{}, fmt.Errorf("publish readonly file to board: %w", err)
	}

	c.mu.Lock()
	c.publishedReadonly[filename] = struct{}{}
	c.mu.Unlock()

	return mcp.PublishReadonlyResponse{
		Published: true,
		Filename:  filename,
		Seq:       saved.Seq,
		SHA256:    shaHex,
	}, nil
}

func (c *swarmCoordinator) CancelWorker(ctx context.Context, req mcp.CancelWorkerRequest) (mcp.CancelWorkerResponse, error) {
	id := strings.TrimSpace(req.WorkerID)
	if id == "" {
		return mcp.CancelWorkerResponse{}, fmt.Errorf("%w: worker_id is required", mcp.ErrCoordInvalidArgument)
	}

	c.mu.Lock()
	cw, ok := c.workers[id]
	if !ok {
		c.mu.Unlock()
		return mcp.CancelWorkerResponse{}, fmt.Errorf("%w: unknown worker_id %q", mcp.ErrCoordNotFound, id)
	}
	if cw.state != "running" {
		st := cw.state
		c.mu.Unlock()
		return mcp.CancelWorkerResponse{
			WorkerID:  id,
			Cancelled: false,
			State:     st,
		}, nil
	}
	cancelFn := cw.cancel
	cw.state = "cancelled"
	cw.finishedAt = time.Now()
	cw.errMsg = "cancelled by coordinator"
	c.cancelledSiblings++
	c.broadcastLocked()
	c.mu.Unlock()

	if cancelFn != nil {
		cancelFn()
	}
	c.cancelWorkerSession(ctx, id)

	return mcp.CancelWorkerResponse{
		WorkerID:  id,
		Cancelled: true,
		State:     "cancelled",
	}, nil
}

func (c *swarmCoordinator) FinishSwarm(ctx context.Context, req mcp.FinishSwarmRequest) (mcp.FinishSwarmResponse, error) {
	rawPatch := req.Patch
	workerID := strings.TrimSpace(req.WorkerID)
	if workerID == "" && strings.TrimSpace(rawPatch) == "" {
		return mcp.FinishSwarmResponse{}, fmt.Errorf("%w: worker_id or non-empty patch is required", mcp.ErrCoordInvalidArgument)
	}
	var priorStripped []string
	if strings.TrimSpace(rawPatch) == "" && workerID != "" {
		c.mu.Lock()
		cw, ok := c.workers[workerID]
		if !ok {
			c.mu.Unlock()
			return mcp.FinishSwarmResponse{}, fmt.Errorf("%w: unknown worker_id %q", mcp.ErrCoordNotFound, workerID)
		}
		rawPatch = cw.diff
		priorStripped = append([]string(nil), cw.strippedFiles...)
		c.mu.Unlock()
	}

	// Strip tampered contract tests, published readonly files, non-starter
	// verify extra_files, and any non-starter test files (*_test.go, test_*.py, *_test.py).
	cleanPatch, stripped := gate.StripDiffFiles(rawPatch, func(p string) bool {
		norm := filepath.ToSlash(filepath.Clean(p))
		if gate.IsContractTestPath(norm) || c.isPublishedReadonly(norm) || c.isNonStarterVerifyExtra(norm) {
			return true
		}
		if isCoordTestFilePath(norm) {
			if _, isStarter := c.cfg.origTestFiles[norm]; !isStarter {
				return true
			}
		}
		return false
	})
	if len(priorStripped) > 0 {
		seen := make(map[string]struct{}, len(priorStripped)+len(stripped))
		merged := make([]string, 0, len(priorStripped)+len(stripped))
		for _, p := range append(priorStripped, stripped...) {
			if _, dup := seen[p]; !dup {
				seen[p] = struct{}{}
				merged = append(merged, p)
			}
		}
		sort.Strings(merged)
		stripped = merged
	}

	// Validate the cleaned final patch applies cleanly onto the staging repo before accepting.
	if strings.TrimSpace(cleanPatch) != "" {
		wt, err := gate.CreateWorktree(ctx, c.cfg.repoDir, c.cfg.headSHA)
		if err != nil {
			return mcp.FinishSwarmResponse{}, fmt.Errorf("create finish validation worktree: %w", err)
		}
		out, aerr := applyPatchText(ctx, wt, cleanPatch)
		gate.RemoveWorktree(c.cfg.repoDir, wt)
		if aerr != nil {
			return mcp.FinishSwarmResponse{}, fmt.Errorf("%w: final patch does not apply cleanly: %v (%s)", mcp.ErrCoordInvalidArgument, aerr, strings.TrimSpace(out))
		}
	}

	type runningCancel struct {
		id     string
		cancel context.CancelFunc
	}
	var toCancel []runningCancel

	c.mu.Lock()
	if c.finished {
		c.mu.Unlock()
		return mcp.FinishSwarmResponse{}, fmt.Errorf("%w: swarm already finished", mcp.ErrCoordConflict)
	}
	c.finished = true
	c.winningPatch = cleanPatch
	c.winningWorker = workerID
	c.finishSummary = strings.TrimSpace(req.Summary)
	for _, cw := range c.workers {
		if cw.state == "running" {
			cw.state = "cancelled"
			cw.finishedAt = time.Now()
			cw.errMsg = "cancelled on ax_finish_swarm"
			toCancel = append(toCancel, runningCancel{id: cw.id, cancel: cw.cancel})
		}
	}
	c.cancelledSiblings += len(toCancel)
	c.broadcastLocked()
	close(c.finishCh)
	c.mu.Unlock()

	for _, item := range toCancel {
		if item.cancel != nil {
			item.cancel()
		}
		c.cancelWorkerSession(ctx, item.id)
	}

	if b := c.getBoard(); b != nil {
		msg := fmt.Sprintf("ax_finish_swarm selected worker=%q diff_bytes=%d cancelled_siblings=%d", workerID, len(cleanPatch), len(toCancel))
		if sum := strings.TrimSpace(req.Summary); sum != "" {
			if len(sum) > 300 {
				sum = sum[:300] + "..."
			}
			msg += ": " + sum
		}
		_, _ = b.Post(context.WithoutCancel(ctx), board.Entry{
			Kind: board.KindFinding,
			From: "coordinator",
			To:   "@all",
			Body: msg,
		})
	}

	return mcp.FinishSwarmResponse{
		Finished:         true,
		WorkerID:         workerID,
		DiffBytes:        len(cleanPatch),
		StrippedFiles:    stripped,
		CancelledWorkers: len(toCancel),
	}, nil
}

func (c *swarmCoordinator) cancelWorkerSession(ctx context.Context, workerID string) {
	canceller, ok := c.cfg.rawBackend.(workerSessionCanceller)
	if !ok {
		return
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), coordWorkerCancelTimeout)
	defer cancel()
	_ = canceller.CancelWorker(cctx, workerID)
}

// Shutdown cancels all remaining worker goroutines and waits for them to exit
// so no background workers or sessions outlive the swarm.
func (c *swarmCoordinator) Shutdown(ctx context.Context) {
	c.mu.Lock()
	var cancels []struct {
		id     string
		cancel context.CancelFunc
	}
	for _, cw := range c.workers {
		if cw.state == "running" {
			cw.state = "cancelled"
			cw.finishedAt = time.Now()
			if cw.errMsg == "" {
				cw.errMsg = "cancelled on swarm shutdown"
			}
			cancels = append(cancels, struct {
				id     string
				cancel context.CancelFunc
			}{id: cw.id, cancel: cw.cancel})
		}
	}
	c.broadcastLocked()
	c.mu.Unlock()

	for _, item := range cancels {
		if item.cancel != nil {
			item.cancel()
		}
		c.cancelWorkerSession(ctx, item.id)
	}
	c.wg.Wait()
}

func (c *swarmCoordinator) resultSnapshot() (finished bool, winningPatch, winningWorker, finishSummary string, cancelledSiblings, totalSpawns int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.finished, c.winningPatch, c.winningWorker, c.finishSummary, c.cancelledSiblings, c.totalSpawns
}

func (c *swarmCoordinator) activeWorkerCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.activeCount
}

// dualBoardStore mirrors coordinator board writes to both local (which emits
// SwarmEvents) and the SwarmBoardRouter's live store (which workers poll over :8090).
type dualBoardStore struct {
	local  board.Store
	router board.Store
}

func (d *dualBoardStore) Post(ctx context.Context, entry board.Entry) (board.Entry, error) {
	saved, err := d.local.Post(ctx, entry)
	if err != nil {
		return saved, err
	}
	if d.router != nil {
		rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		if rsaved, rerr := d.router.Post(rctx, entry); rerr == nil && rsaved.Seq > 0 {
			saved = rsaved
		}
		rcancel()
	}
	return saved, nil
}

func (d *dualBoardStore) Read(ctx context.Context, sinceSeq int64, filter board.Filter) ([]board.Entry, error) {
	if d.router != nil {
		return d.router.Read(ctx, sinceSeq, filter)
	}
	return d.local.Read(ctx, sinceSeq, filter)
}

func (d *dualBoardStore) Subscribe(ctx context.Context, target string) (<-chan board.Entry, error) {
	if d.router != nil {
		return d.router.Subscribe(ctx, target)
	}
	return d.local.Subscribe(ctx, target)
}

func (d *dualBoardStore) Claim(ctx context.Context, worker string, paths []string, ttl time.Duration) ([]board.Claim, error) {
	claims, err := d.local.Claim(ctx, worker, paths, ttl)
	if err != nil {
		return claims, err
	}
	if d.router != nil {
		rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		_, _ = d.router.Claim(rctx, worker, paths, ttl)
		rcancel()
	}
	return claims, nil
}

func (d *dualBoardStore) Release(ctx context.Context, worker string, paths []string) error {
	if err := d.local.Release(ctx, worker, paths); err != nil {
		return err
	}
	if d.router != nil {
		rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		_ = d.router.Release(rctx, worker, paths)
		rcancel()
	}
	return nil
}

func (d *dualBoardStore) Renew(ctx context.Context, worker string, paths []string, ttl time.Duration) ([]board.Claim, error) {
	if d.router != nil {
		return d.router.Renew(ctx, worker, paths, ttl)
	}
	return d.local.Renew(ctx, worker, paths, ttl)
}

func (d *dualBoardStore) ListClaims(ctx context.Context) ([]board.Claim, error) {
	if d.router != nil {
		return d.router.ListClaims(ctx)
	}
	return d.local.ListClaims(ctx)
}

func (d *dualBoardStore) Close() error {
	return nil
}

type coordExecParams struct {
	execCtx         context.Context
	key             swarmKey
	run             *activeRun
	req             *v1alpha1.CreateSwarmRequest
	sw              *v1alpha1.Swarm
	repoDir         string
	origSHA         string
	headSHA         string
	coordAgent      string
	coordModel      string
	workerAgent     string
	workerModel     string
	liveBoardURL    string
	maxWall         time.Duration
	rawBackend      axbackend.WorkerBackend
	trackedBackend  axbackend.WorkerBackend
	verifyRunner    gate.VerifyRunner
	mirroredBoard   board.Store
	tracker         *liveTokenTracker
	res             *swarmRunResult
	finalDiff       *string
	budgetHit       *atomic.Bool
	budgetMsg       *atomic.Value
	flushLocalBoard func()
	persistFinal    func(state v1alpha1.SwarmState, errMsg string)
}

func (s *Service) executeCoordinatorSwarm(p coordExecParams) {
	swarmCtx := p.execCtx
	var cancelWall context.CancelFunc
	if p.maxWall > 0 {
		swarmCtx, cancelWall = context.WithTimeout(p.execCtx, p.maxWall)
		defer cancelWall()
	}

	workerToken, err := generateRandomHexToken()
	if err != nil {
		p.persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("generate worker token: %v", err))
		return
	}
	coordToken, err := generateRandomHexToken()
	if err != nil {
		p.persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("generate coordinator token: %v", err))
		return
	}

	origStarterFiles := snapshotCoordStarterFiles(p.repoDir)
	origTestFiles := snapshotCoordTestFiles(p.repoDir)
	maxTotalSpawns := max(int(p.req.GetWorkers())*3, minCoordMaxTotalSpawns)
	workerThinking := firstNonEmpty(strings.TrimSpace(p.req.GetThinkingLevelWorker()), strings.TrimSpace(p.req.GetThinkingLevel()))

	coord := newSwarmCoordinator(swarmCoordinatorConfig{
		service:              s,
		key:                  p.key,
		swarmCtx:             swarmCtx,
		req:                  p.req,
		repoDir:              p.repoDir,
		headSHA:              p.headSHA,
		origStarterFiles:     origStarterFiles,
		origTestFiles:        origTestFiles,
		backend:              p.trackedBackend,
		rawBackend:           p.rawBackend,
		verifyRunner:         p.verifyRunner,
		board:                p.mirroredBoard,
		tracker:              p.tracker,
		workerToken:          workerToken,
		defaultAgent:         p.workerAgent,
		defaultModel:         p.workerModel,
		defaultThinkingLevel: workerThinking,
		maxTotalSpawns:       maxTotalSpawns,
		maxConcurrent:        defaultCoordMaxConcurrent,
	})
	defer coord.Shutdown(context.Background())

	var (
		liveWorkerBoardURL string
		coordMCPURL        string
		coordRESTURL       string
		ephemeralSrv       *http.Server
	)

	liveBase := strings.TrimRight(strings.TrimSpace(p.liveBoardURL), "/")
	boardArchived := false
	archiveBoard := func() {
		if boardArchived || s.opts.BoardRouter == nil {
			return
		}
		boardArchived = true
		cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.opts.BoardRouter.ArchiveSwarm(cleanCtx, p.key.id)
	}
	if s.opts.BoardRouter != nil {
		if err := s.opts.BoardRouter.RegisterSwarmWithCoordinator(swarmCtx, p.key.id, workerToken, coordToken, coord); err != nil {
			p.persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("register coordinator board: %v", err))
			return
		}
		p.res.BoardPersisted = true
		defer archiveBoard()
		if routerStore, ok := s.opts.BoardRouter.Store(p.key.id); ok {
			coord.setBoard(&dualBoardStore{local: p.mirroredBoard, router: routerStore})
		}
		if liveBase == "" {
			ln, lerr := net.Listen("tcp", "127.0.0.1:0")
			if lerr != nil {
				p.persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("listen local coordinator router: %v", lerr))
				return
			}
			ephemeralSrv = &http.Server{Handler: s.opts.BoardRouter}
			go func() { _ = ephemeralSrv.Serve(ln) }()
			liveBase = "http://" + ln.Addr().String()
		}
		liveWorkerBoardURL = liveBase + "/swarms/" + p.key.id
		coordMCPURL = liveBase + "/swarms/" + p.key.id + "/mcp"
		coordRESTURL = liveBase + "/v1/swarms/" + p.key.id + "/coord"
	} else {
		httpSrv := mcp.NewHTTPServer(p.mirroredBoard, workerToken, nil)
		if err := httpSrv.SetCoordinator(coordToken, coord); err != nil {
			p.persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("configure coordinator server: %v", err))
			return
		}
		ln, lerr := net.Listen("tcp", "127.0.0.1:0")
		if lerr != nil {
			p.persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("listen local coordinator server: %v", lerr))
			return
		}
		ephemeralSrv = &http.Server{Handler: httpSrv}
		go func() { _ = ephemeralSrv.Serve(ln) }()
		localBase := "http://" + ln.Addr().String()
		liveWorkerBoardURL = localBase
		coordMCPURL = localBase + "/mcp"
		coordRESTURL = localBase + "/coord"
	}
	if ephemeralSrv != nil {
		defer func() {
			shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = ephemeralSrv.Shutdown(shutCtx)
		}()
	}
	coord.setLiveWorkerBoardURL(liveWorkerBoardURL)

	p.sw.ResolvedStrategy = StrategyCoordinator
	if err := s.store.UpdateSwarm(swarmCtx, p.sw, nil); err != nil {
		slog.Warn("persisting coordinator strategy", "swarm_id", p.key.id, "error", err)
	}
	_, _ = s.publishEvent(swarmCtx, p.key.atespace, p.key.id, &v1alpha1.SwarmEvent{
		Kind:     "phase",
		WorkerId: "coordinator",
		Message:  fmt.Sprintf("starting agent coordinator (agent=%s model=%s max_workers=%d)", p.coordAgent, p.coordModel, maxTotalSpawns),
		State:    v1alpha1.SwarmState_SWARM_STATE_RUNNING,
	})

	coordWT, wtErr := gate.CreateWorktree(swarmCtx, p.repoDir, p.headSHA)
	if wtErr != nil {
		p.persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("create coordinator worktree: %v", wtErr))
		return
	}
	defer gate.RemoveWorktree(p.repoDir, coordWT)

	coordPrompt := buildCoordinatorPrompt(p.req.GetPrompt(), p.repoDir, maxTotalSpawns, defaultCoordMaxConcurrent, p.req.GetBudgetUsd(), p.maxWall)
	coordMaxTurns := int(p.req.GetMaxTurns())
	if coordMaxTurns <= 0 {
		coordMaxTurns = defaultCoordMaxTurns
	}

	coordCtx, cancelCoord := context.WithCancel(swarmCtx)
	defer cancelCoord()

	// After ax_finish_swarm succeeds, allow a brief grace window for the
	// coordinator turn to conclude naturally (reporting final token usage), then
	// cancel so a verbose model cannot hang after finishing.
	coordDone := make(chan struct{})
	go func() {
		select {
		case <-coord.finishCh:
			t := time.NewTimer(coordPostFinishGrace)
			defer t.Stop()
			select {
			case <-coordDone:
			case <-t.C:
				cancelCoord()
			case <-swarmCtx.Done():
			}
		case <-coordDone:
		case <-swarmCtx.Done():
		}
	}()

	_, coordErr := p.trackedBackend.RunWorker(coordCtx, axbackend.WorkerTask{
		WorkerID:      "coordinator",
		Role:          "agent-coordinator",
		Agent:         p.coordAgent,
		Prompt:        coordPrompt,
		WorkDir:       coordWT,
		BaseSHA:       p.headSHA,
		LiveBoardURL:  liveWorkerBoardURL,
		Token:         workerToken,
		CoordURL:      coordRESTURL,
		CoordMCPURL:   coordMCPURL,
		CoordToken:    coordToken,
		Model:         p.coordModel,
		ThinkingLevel: strings.TrimSpace(p.req.GetThinkingLevel()),
		MaxTurns:      coordMaxTurns,
		DisableFork:   true,
		ExtraEnv: map[string]string{
			"GOMEMLIMIT": "3GiB",
			"GOMAXPROCS": "4",
		},
	})
	close(coordDone)

	// Ensure all spawned worker goroutines and sessions have fully unwound,
	// and archive the live board before publishing the terminal SwarmEvent.
	coord.Shutdown(context.Background())
	archiveBoard()
	p.flushLocalBoard()

	finished, winningPatch, winningWorker, _, cancelledSiblings, totalSpawns := coord.resultSnapshot()

	// Commit the selected winning patch onto repoDir and compute cumulative diff
	// relative to origSHA (so ContinueSwarm works identically).
	finalSHA := p.headSHA
	mergedCount := 0
	var applyFinalErr error
	if finished && strings.TrimSpace(winningPatch) != "" {
		commitCtx, commitCancel := context.WithTimeout(context.Background(), 15*time.Second)
		sha, aerr := applyCoordinatorWinningPatch(commitCtx, p.repoDir, winningWorker, winningPatch)
		commitCancel()
		if aerr != nil {
			applyFinalErr = aerr
		} else {
			finalSHA = sha
			mergedCount = 1
		}
	}
	if finalSHA != "" && finalSHA != p.origSHA {
		diffCtx, diffCancel := context.WithTimeout(context.Background(), 15*time.Second)
		if d, derr := gitDiffRange(diffCtx, p.repoDir, p.origSHA, finalSHA); derr == nil {
			*p.finalDiff = d
		}
		diffCancel()
	}

	tTotal, tPrompt, tOut, tCached, tThought, tCost := p.tracker.snapshot()
	p.res.Strategy = StrategyCoordinator
	p.res.Workers = max(totalSpawns, 1)
	p.res.BaseSHA = finalSHA
	p.res.TokensUsed = tTotal
	p.res.PromptTokens = tPrompt
	p.res.OutputTokens = tOut
	p.res.CachedTokens = tCached
	p.res.ThoughtTokens = tThought
	p.res.EstimatedCostUSD = tCost
	p.res.Merged = mergedCount
	p.res.CancelledSiblings = cancelledSiblings
	p.res.BestWorker = winningWorker

	switch {
	case p.run.cancelled.Load():
		p.persistFinal(v1alpha1.SwarmState_SWARM_STATE_CANCELLED, "cancelled")
	case p.budgetHit.Load():
		msg, _ := p.budgetMsg.Load().(string)
		if msg == "" {
			msg = fmt.Sprintf("token budget exceeded (%d/%d)", tTotal, p.req.GetBudgetTokens())
		}
		p.persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, msg)
	case applyFinalErr != nil:
		p.persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("apply winning patch: %v", applyFinalErr))
	case finished:
		p.res.Success = true
		p.res.BestScore = 1.0
		p.res.BestScoreSet = true
		p.persistFinal(v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED, "")
	case coordErr != nil:
		p.persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, coordErr.Error())
	default:
		p.persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, "coordinator exited without calling ax_finish_swarm")
	}
}

func buildCoordinatorPrompt(userPrompt, repoDir string, maxTotal, maxConcurrent int, budgetUSD float64, maxWall time.Duration) string {
	var sb strings.Builder
	sb.WriteString("You are the coordinator for an AX coding swarm. Orchestrate isolated workers to solve and verify the task below.\n\n")
	fmt.Fprintf(&sb, "Budget: up to %d total worker spawns (%d concurrent)", maxTotal, maxConcurrent)
	if budgetUSD > 0 {
		fmt.Fprintf(&sb, ", $%.2f USD cap", budgetUSD)
	}
	if maxWall > 0 {
		fmt.Fprintf(&sb, ", %s wall-clock limit", maxWall.Round(time.Second))
	}
	sb.WriteString(".\n\n")
	sb.WriteString("Coordinator tools available:\n")
	sb.WriteString("- ax_spawn_worker: spawn an isolated worker asynchronously (optional role, agent, model, thinking_level, base_patch, max_turns, timeout_s).\n")
	sb.WriteString("- ax_wait_workers: block until any (default) or all (wait_all=true) workers complete.\n")
	sb.WriteString("- ax_get_diff: inspect a worker's clean unified git diff.\n")
	sb.WriteString("- ax_verify_patch: run verification (default `go test -race -v -timeout 20s ./...`, or a custom `cmd` such as `python3 verify.py` / `pytest`) on a worker/patch plus optional read-only extra_files (e.g. hidden tests or verify scripts).\n")
	sb.WriteString("- ax_publish_readonly: push an immutable read-only file (e.g. swarm_contract_spec_test.go) to running workers via the board.\n")
	sb.WriteString("- ax_cancel_worker: cancel a slow or unneeded worker.\n")
	sb.WriteString("- ax_finish_swarm: select the final winning worker_id (or patch) with a summary to complete the swarm.\n\n")
	sb.WriteString("Verify the winning candidate with ax_verify_patch before calling ax_finish_swarm.\n")

	if inv := formatRepoInventory(repoDir); inv != "" {
		sb.WriteString("\nRepository files:\n")
		sb.WriteString(inv)
		sb.WriteByte('\n')
	}

	sb.WriteString("\nTask:\n")
	sb.WriteString(strings.TrimSpace(userPrompt))
	return sb.String()
}

func formatRepoInventory(repoDir string) string {
	type fileInfo struct {
		path string
		size int64
	}
	var items []fileInfo
	_ = filepath.WalkDir(repoDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if p == repoDir {
			return nil
		}
		name := d.Name()
		if d.IsDir() {
			if strings.HasPrefix(name, ".") || name == "verify" || name == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(name, ".") || !d.Type().IsRegular() {
			return nil
		}
		rel, rerr := filepath.Rel(repoDir, p)
		if rerr != nil {
			return nil
		}
		var sz int64
		if info, ierr := d.Info(); ierr == nil {
			sz = info.Size()
		}
		items = append(items, fileInfo{path: filepath.ToSlash(rel), size: sz})
		return nil
	})
	if len(items) == 0 {
		return ""
	}
	sort.Slice(items, func(i, j int) bool { return items[i].path < items[j].path })
	var sb strings.Builder
	limit := min(len(items), maxCoordInventoryFiles)
	for i := 0; i < limit; i++ {
		fmt.Fprintf(&sb, "- %s (%d bytes)\n", items[i].path, items[i].size)
	}
	if len(items) > limit {
		fmt.Fprintf(&sb, "- ... (%d more files)\n", len(items)-limit)
	}
	return strings.TrimRight(sb.String(), "\n")
}

func generateRandomHexToken() (string, error) {
	var buf [32]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}

func isSafeCoordReadonlyFilename(name string) bool {
	if name == "" || name != strings.TrimSpace(name) {
		return false
	}
	if strings.Contains(name, "..") || strings.ContainsAny(name, `/\`) || strings.ContainsRune(name, '\x00') {
		return false
	}
	if filepath.Base(name) != name {
		return false
	}
	return validCoordReadonlyFileRe.MatchString(name)
}

func applyPatchText(ctx context.Context, dir, patch string) (string, error) {
	if !strings.HasSuffix(patch, "\n") {
		patch += "\n"
	}
	cmd := exec.CommandContext(ctx, "git", "apply", "--whitespace=nowarn", "-")
	cmd.Dir = dir
	cmd.Stdin = strings.NewReader(patch)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func composePatchOverBase(ctx context.Context, repoDir, headSHA, basePatch, workerPatch string) (string, error) {
	wt, err := gate.CreateWorktree(ctx, repoDir, headSHA)
	if err != nil {
		return "", err
	}
	defer gate.RemoveWorktree(repoDir, wt)

	if _, err := applyPatchText(ctx, wt, basePatch); err != nil {
		return "", err
	}
	if _, err := applyPatchText(ctx, wt, workerPatch); err != nil {
		// Fallback: workerPatch may already be a full diff relative to headSHA.
		wtDirect, derr := gate.CreateWorktree(ctx, repoDir, headSHA)
		if derr != nil {
			return "", err
		}
		defer gate.RemoveWorktree(repoDir, wtDirect)
		if _, aerr := applyPatchText(ctx, wtDirect, workerPatch); aerr == nil {
			return workerPatch, nil
		}
		return "", err
	}
	return gate.CaptureDiff(ctx, wt)
}

func applyCoordinatorWinningPatch(ctx context.Context, repoDir, workerID, diff string) (string, error) {
	if out, err := applyPatchText(ctx, repoDir, diff); err != nil {
		return "", fmt.Errorf("git apply: %v (%s)", err, strings.TrimSpace(out))
	}
	msg := "swarm(coordinator): accept winning patch"
	if workerID != "" {
		msg = fmt.Sprintf("swarm(coordinator): accept patch from %s", workerID)
	}
	for _, args := range [][]string{
		{"add", "-A"},
		{"commit", "--allow-empty", "-m", msg},
	} {
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = repoDir
		if out, err := cmd.CombinedOutput(); err != nil {
			return "", fmt.Errorf("git %v: %v (%s)", args, err, strings.TrimSpace(string(out)))
		}
	}
	out, err := exec.CommandContext(ctx, "git", "-C", repoDir, "rev-parse", "HEAD").Output()
	if err != nil {
		return "", fmt.Errorf("git rev-parse HEAD: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

func runLocalVerifyCmd(ctx context.Context, dir string, extraEnv, argv []string) (string, error) {
	if len(argv) == 0 {
		return "", nil
	}
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), extraEnv...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	cmd.WaitDelay = 2 * time.Second
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return buf.String(), err
}

func isGoVerifyCmd(cmd string) bool {
	return coordGoCmdRe.MatchString(strings.TrimSpace(cmd))
}

func isCoordTestFilePath(p string) bool {
	base := filepath.Base(filepath.ToSlash(filepath.Clean(p)))
	if strings.HasSuffix(base, "_test.go") {
		return true
	}
	if strings.HasSuffix(base, ".py") && (strings.HasPrefix(base, "test_") || strings.HasSuffix(base, "_test.py")) {
		return true
	}
	return false
}

func snapshotCoordStarterFiles(dir string) map[string]struct{} {
	out := make(map[string]struct{})
	if strings.TrimSpace(dir) == "" {
		return out
	}
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || p == dir {
			return nil
		}
		name := d.Name()
		if d.IsDir() {
			if strings.HasPrefix(name, ".") || name == "verify" || name == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(name, ".") || !d.Type().IsRegular() {
			return nil
		}
		rel, rerr := filepath.Rel(dir, p)
		if rerr != nil {
			return nil
		}
		out[filepath.ToSlash(filepath.Clean(rel))] = struct{}{}
		return nil
	})
	return out
}

func snapshotCoordTestFiles(dir string) map[string]struct{} {
	out := make(map[string]struct{})
	for rel := range snapshotCoordStarterFiles(dir) {
		if isCoordTestFilePath(rel) {
			out[rel] = struct{}{}
		}
	}
	return out
}

func parseCoordVerifyOutput(isGoCmd bool, rawOut string, runErr error, timedOut bool) (passed, compiles bool, passCount, failCount int, hasRace bool) {
	if !isGoCmd {
		if runErr == nil && !timedOut {
			return true, true, 0, 0, false
		}
		return false, !looksLikeNonGoCompileError(rawOut), 0, 0, false
	}

	hasRace = strings.Contains(rawOut, "WARNING: DATA RACE") || strings.Contains(rawOut, "race detected")

	failed := make(map[string]bool)
	passedSet := make(map[string]bool)
	started := make(map[string]bool)
	for _, m := range coordGoTestTopFailRe.FindAllStringSubmatch(rawOut, -1) {
		if len(m) > 1 {
			failed[m[1]] = true
		}
	}
	for _, m := range coordGoTestTopPassRe.FindAllStringSubmatch(rawOut, -1) {
		if len(m) > 1 && !failed[m[1]] {
			passedSet[m[1]] = true
		}
	}
	if runErr != nil || timedOut {
		for _, m := range coordGoTestRunRe.FindAllStringSubmatch(rawOut, -1) {
			if len(m) > 1 {
				name := m[1]
				if idx := strings.IndexByte(name, '/'); idx >= 0 {
					name = name[:idx]
				}
				started[name] = true
			}
		}
		for name := range started {
			if !passedSet[name] && !failed[name] {
				failed[name] = true
			}
		}
	}

	passCount = len(passedSet)
	failCount = len(failed)

	if runErr == nil && !timedOut {
		compiles = true
		passed = !hasRace
		return passed, compiles, passCount, failCount, hasRace
	}

	if strings.Contains(rawOut, "[build failed]") || strings.Contains(rawOut, "[setup failed]") {
		compiles = false
	} else if passCount > 0 || failCount > 0 || hasRace || timedOut ||
		strings.Contains(rawOut, "=== RUN") || strings.Contains(rawOut, "FAIL\t") || strings.Contains(rawOut, "panic:") {
		compiles = true
	} else {
		compiles = !looksLikeCoordCompileError(rawOut)
	}
	return false, compiles, passCount, failCount, hasRace
}

func looksLikeNonGoCompileError(out string) bool {
	for _, marker := range []string{
		"SyntaxError:",
		"IndentationError:",
		"TabError:",
		"CompileError:",
		"[build failed]",
		"[setup failed]",
	} {
		if strings.Contains(out, marker) {
			return true
		}
	}
	return false
}

func looksLikeCoordCompileError(out string) bool {
	for _, marker := range []string{
		"[build failed]",
		"[setup failed]",
		"undefined:",
		"cannot use ",
		"syntax error:",
		"imported and not used",
		"declared and not used",
		"too many arguments",
		"not enough arguments",
		"redeclared in this block",
		"missing return",
	} {
		if strings.Contains(out, marker) {
			return true
		}
	}
	return false
}

func truncateCoordOutput(s string, maxBytes int) string {
	if len(s) <= maxBytes || maxBytes <= 0 {
		return s
	}
	const sep = "\n...[truncated]...\n"
	if maxBytes <= len(sep)+2 {
		return s[:maxBytes]
	}
	keep := maxBytes - len(sep)
	head := keep / 2
	tail := keep - head
	return s[:head] + sep + s[len(s)-tail:]
}
