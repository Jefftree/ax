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

// Package axbackend implements orchestrator.WorkerBackend against a live AX
// control plane (AXClient + AgentServiceClient), using content-addressed
// Workspace caching, optional ForkSession copy-on-write spawning, streaming
// reconnects via since_seq, and zero-token diff/patch sync via ExecSession.
package axbackend

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/ax/internal/swarm/fastagent"
	"github.com/google/ax/internal/swarm/orchestrator"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultReconnectBaseDelay     = 200 * time.Millisecond
	maxReconnectDelay             = 5 * time.Second
	defaultSessionTTLSeconds      = 600
	sessionTTLBufferSeconds       = 120
	maxWorkerStderrBytes          = 16 * 1024
	defaultWorkerFastMaxTurns     = 25
	defaultBuilderFastMaxTurns    = 32
	coordinatorFastMaxTurns       = 3
	agentCoordinatorFastMaxTurns  = 40
	auditorFastMaxTurns           = 4
	defaultIntegratorFastMaxTurns = 30
	partialDiffSalvageTimeout     = 10 * time.Second
	crashSessionDeleteTimeout     = 10 * time.Second
	crashRetryGoMemLimit          = "3GiB"
	crashRetryGoMaxProcs          = "2"

	gitInitScript = `export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0='*'; git init -b main && git config user.email ax@local && git config user.name ax && mkdir -p .git/info && printf '.ax/\n.uniharness/\n' >> .git/info/exclude && git add -A && git commit -q -m base --allow-empty && { [ "$(id -u)" -ne 0 ] || chown -R "$(stat -c '%u:%g' .)" .; }`

	gitDiffScript = `export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0='*'; TMPIDX=$(mktemp) && (cp .git/index "$TMPIDX" 2>/dev/null || rm -f "$TMPIDX") && GIT_INDEX_FILE="$TMPIDX" git add -A && GIT_INDEX_FILE="$TMPIDX" git diff --cached HEAD -- . ':!.ax' ':!.uniharness'; RC=$?; rm -f "$TMPIDX"; exit $RC`

	gitBuilderDiffScript = `export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0='*'; TMPIDX=$(mktemp) && (cp .git/index "$TMPIDX" 2>/dev/null || rm -f "$TMPIDX") && GIT_INDEX_FILE="$TMPIDX" git add -A && GIT_INDEX_FILE="$TMPIDX" git diff --cached HEAD -- . ':!.ax' ':!.uniharness' ':!swarm_contract_test.go' ':!swarm_contract_*_test.go'; RC=$?; rm -f "$TMPIDX"; exit $RC`

	gitResetScript = `export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0='*'; git reset -q --hard $(git rev-list --max-parents=0 HEAD) && git clean -q -fd -e .ax -e .uniharness`

	gitSyncPatchScript = `set -e; export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0='*'; git reset -q --hard $(git rev-list --max-parents=0 HEAD) && git clean -q -fd -e .ax -e .uniharness && git apply --whitespace=nowarn - && git add -A && git commit -q -m sync-base --allow-empty && { [ "$(id -u)" -ne 0 ] || chown -R "$(stat -c '%u:%g' .)" .; }`

	fastAgentExecScript = `if [ -x /ax/ax-swarm-agent ]; then BIN=/ax/ax-swarm-agent; elif [ -x /usr/local/bin/ax-swarm-agent ]; then BIN=/usr/local/bin/ax-swarm-agent; else BIN=ax-swarm-agent; fi; exec "$BIN" "$@"`
)

// Config configures an AXBackend.
type Config struct {
	AXClient            v1alpha1.AXClient
	AgentClient         v1alpha1.AgentServiceClient
	Atespace            string
	Gateway             string
	Agent               string
	Model               string
	ModelCoordinator    string
	ModelWorker         string
	ModelIntegrator     string
	ModelAuditor        string
	Temperature         *float64
	ThinkingBudget      *int
	ThinkingLevel       string
	ThinkingLevelWorker string
	RequestTimeout      time.Duration
	FirstByteTimeout    time.Duration
	ChunkTimeout        time.Duration
	MaxTurns            int
	FastAgentBin        string
	FastPreflight       string
	Log                 io.Writer
	Image               string
	WorkspaceName       string
	UseFork             bool
	SnapshotFidelity    ateapipb.SnapshotFidelity
	IdleGraceSeconds    int32
	TTLSeconds          int32
	MaxWallClock        time.Duration
	Env                 map[string]string
	ReconnectBaseDelay  time.Duration
}

type workerSession struct {
	id               string
	agent            string
	model            string
	lastSeq          int64
	workspaceHasBase bool
}

type wsFlight struct {
	done chan struct{}
	name string
	err  error
}

var workspaceReadyPollBackoffs = []time.Duration{
	100 * time.Millisecond,
	250 * time.Millisecond,
	500 * time.Millisecond,
}

func workspaceReadyPollDelay(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	if attempt >= len(workspaceReadyPollBackoffs) {
		return workspaceReadyPollBackoffs[len(workspaceReadyPollBackoffs)-1]
	}
	return workspaceReadyPollBackoffs[attempt]
}

func isWorkspaceReadyPhase(phase string) bool {
	return phase == "" || phase == v1alpha1.WorkspacePhaseReady
}

func workspaceFailedError(wsName, lastErr string) error {
	if msg := strings.TrimSpace(lastErr); msg != "" {
		return fmt.Errorf("workspace %s failed setup: %s", wsName, msg)
	}
	return fmt.Errorf("workspace %s is in Failed phase", wsName)
}

// AXBackend executes swarm workers as remote AX AgentService sessions.
type AXBackend struct {
	cfg   Config
	runID string

	mu              sync.Mutex
	origWSName      string                    // workspace rooted at OrigBaseSHA (reused across waves)
	wsCache         map[string]string         // content hash -> ready workspace name
	wsInFlight      map[string]*wsFlight      // content hash -> in-flight create/readiness wait
	baseSessions    map[string]string         // wsName + "\x00" + agent -> warm base session ID
	sessions        map[string]*workerSession // workerID -> active session state
	retiredSessions []string                  // previous session IDs replaced on agent switch

	logMu sync.Mutex
}

// ComputeSessionTTLSeconds returns a session TTL covering maxWall plus a
// teardown buffer, floored at defaultSessionTTLSeconds (600s).
func ComputeSessionTTLSeconds(maxWall time.Duration) int32 {
	if maxWall <= 0 {
		return defaultSessionTTLSeconds
	}
	secs := int64(maxWall.Seconds()) + sessionTTLBufferSeconds
	if secs < defaultSessionTTLSeconds {
		return defaultSessionTTLSeconds
	}
	const maxInt32 = int64(^uint32(0) >> 1)
	if secs > maxInt32 {
		return int32(maxInt32)
	}
	return int32(secs)
}

// New constructs an AXBackend with defaults applied.
func New(cfg Config) (*AXBackend, error) {
	if cfg.AXClient == nil {
		return nil, errors.New("axbackend: AXClient is required")
	}
	if cfg.AgentClient == nil {
		return nil, errors.New("axbackend: AgentClient is required")
	}
	if cfg.Atespace == "" {
		cfg.Atespace = v1alpha1.DefaultAtespace
	}
	if cfg.Agent == "" {
		cfg.Agent = "agy"
	}
	if cfg.SnapshotFidelity == ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED {
		cfg.SnapshotFidelity = ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	}
	if cfg.ReconnectBaseDelay <= 0 {
		cfg.ReconnectBaseDelay = defaultReconnectBaseDelay
	}
	if cfg.TTLSeconds <= 0 {
		cfg.TTLSeconds = ComputeSessionTTLSeconds(cfg.MaxWallClock)
	}
	return &AXBackend{
		cfg:          cfg,
		runID:        uuid.NewString()[:8],
		wsCache:      make(map[string]string),
		wsInFlight:   make(map[string]*wsFlight),
		baseSessions: make(map[string]string),
		sessions:     make(map[string]*workerSession),
	}, nil
}

// ParseSnapshotFidelity parses "memory", "rootfs", or "volumes".
func ParseSnapshotFidelity(v string) (ateapipb.SnapshotFidelity, error) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "", "memory":
		return ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, nil
	case "rootfs":
		return ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS, nil
	case "volumes":
		return ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES, nil
	default:
		return ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED, fmt.Errorf("invalid snapshot fidelity %q (want memory, rootfs, or volumes)", v)
	}
}

// RunWorker executes one worker turn on a remote AX session, syncing any
// updated base patch on retry and extracting the resulting git diff via
// ExecSession without spending LLM tokens.
func (b *AXBackend) RunWorker(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
	if task.WorkerID == "" {
		return orchestrator.WorkerResult{}, errors.New("axbackend: worker ID is required")
	}
	wsName, wsHasBase, err := b.resolveWorkspace(ctx, task)
	if err != nil {
		return orchestrator.WorkerResult{}, fmt.Errorf("ensuring workspace for %s: %w", task.WorkerID, err)
	}

	agentName := b.resolveAgent(task)
	modelName := sanitizeModelForAgent(agentName, b.resolveModel(task))
	sessionEnv := buildSessionEnvForTask(agentName, task)
	disableFork := task.DisableFork || strings.TrimSpace(task.CoordToken) != ""
	ws, err := b.ensureWorkerSessionWithOptions(ctx, task.WorkerID, wsName, agentName, modelName, wsHasBase, disableFork, sessionEnv)
	if err != nil {
		return orchestrator.WorkerResult{}, fmt.Errorf("ensuring session for %s: %w", task.WorkerID, err)
	}

	var (
		totalUsage tokenUsage
		extraEnv   map[string]string
	)
	for crashAttempt := 0; ; crashAttempt++ {
		needsSync := task.Attempt > 0 || (task.BasePatch != "" && !ws.workspaceHasBase)
		if needsSync {
			patchToApply := task.BasePatch
			if ws.workspaceHasBase {
				// Workspace root already contains the initial BasePatch; only reset on retry.
				patchToApply = ""
			}
			if syncErr := b.syncBasePatch(ctx, ws.id, patchToApply); syncErr != nil {
				if crashAttempt == 0 && isTransientSandboxCrash(ctx, syncErr) {
					extraEnv = crashRetryEnv()
					b.forwardWorkerStderr(task.WorkerID, []byte(fmt.Sprintf("[axbackend] sandbox crashed (%s); retrying worker %s with GOMAXPROCS=2\n", syncErr.Error(), task.WorkerID)))
					nextWS, rerr := b.replaceCrashedSession(ctx, task.WorkerID, ws.id, wsName, agentName, modelName, wsHasBase, mergeStringMaps(sessionEnv, extraEnv))
					if rerr != nil {
						return orchestrator.WorkerResult{}, fmt.Errorf("recreating crashed session for %s: %w", task.WorkerID, rerr)
					}
					ws = nextWS
					continue
				}
				return orchestrator.WorkerResult{}, fmt.Errorf("syncing base patch for %s: %w", task.WorkerID, syncErr)
			}
		}

		var (
			summary string
			usage   tokenUsage
			turnErr error
		)
		if agentName == "fast" {
			summary, usage, turnErr = b.runFastWorker(ctx, ws.id, task, extraEnv)
		} else {
			summary, usage, turnErr = b.runSessionWorker(ctx, ws, task, crashAttempt)
		}
		totalUsage.add(usage)

		if turnErr != nil {
			if crashAttempt == 0 && isTransientSandboxCrash(ctx, turnErr) {
				extraEnv = crashRetryEnv()
				b.forwardWorkerStderr(task.WorkerID, []byte(fmt.Sprintf("[axbackend] sandbox crashed (%s); retrying worker %s with GOMAXPROCS=2\n", turnErr.Error(), task.WorkerID)))
				nextWS, rerr := b.replaceCrashedSession(ctx, task.WorkerID, ws.id, wsName, agentName, modelName, wsHasBase, mergeStringMaps(sessionEnv, extraEnv))
				if rerr != nil {
					return orchestrator.WorkerResult{
						Summary:       summary,
						Tokens:        totalUsage.total,
						PromptTokens:  totalUsage.prompt,
						OutputTokens:  totalUsage.output,
						CachedTokens:  totalUsage.cached,
						ThoughtTokens: totalUsage.thought,
						Error:         rerr.Error(),
					}, fmt.Errorf("recreating crashed session for %s: %w", task.WorkerID, rerr)
				}
				ws = nextWS
				continue
			}

			res := orchestrator.WorkerResult{
				Summary:       summary,
				Tokens:        totalUsage.total,
				PromptTokens:  totalUsage.prompt,
				OutputTokens:  totalUsage.output,
				CachedTokens:  totalUsage.cached,
				ThoughtTokens: totalUsage.thought,
				Error:         turnErr.Error(),
			}
			if shouldSalvagePartialDiff(task) {
				salvageCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), partialDiffSalvageTimeout)
				patch, serr := b.captureDiff(salvageCtx, ws.id, task.Role)
				cancel()
				if serr == nil && strings.TrimSpace(patch) != "" {
					res.Patch = patch
					res.Partial = true
					b.forwardWorkerStderr(task.WorkerID, []byte(fmt.Sprintf("[axbackend] salvaged=true bytes=%d err=%q\n", len(patch), turnErr.Error())))
					return res, fmt.Errorf("worker %s turn failed (salvaged=true): %w", task.WorkerID, turnErr)
				}
			}
			return res, fmt.Errorf("worker %s turn failed: %w", task.WorkerID, turnErr)
		}

		patch, err := b.captureDiff(ctx, ws.id, task.Role)
		if err != nil {
			if crashAttempt == 0 && isTransientSandboxCrash(ctx, err) {
				extraEnv = crashRetryEnv()
				b.forwardWorkerStderr(task.WorkerID, []byte(fmt.Sprintf("[axbackend] sandbox crashed (%s); retrying worker %s with GOMAXPROCS=2\n", err.Error(), task.WorkerID)))
				nextWS, rerr := b.replaceCrashedSession(ctx, task.WorkerID, ws.id, wsName, agentName, modelName, wsHasBase, mergeStringMaps(sessionEnv, extraEnv))
				if rerr != nil {
					return orchestrator.WorkerResult{
						Summary:       summary,
						Tokens:        totalUsage.total,
						PromptTokens:  totalUsage.prompt,
						OutputTokens:  totalUsage.output,
						CachedTokens:  totalUsage.cached,
						ThoughtTokens: totalUsage.thought,
						Error:         rerr.Error(),
					}, fmt.Errorf("recreating crashed session for %s: %w", task.WorkerID, rerr)
				}
				ws = nextWS
				continue
			}
			return orchestrator.WorkerResult{
				Summary:       summary,
				Tokens:        totalUsage.total,
				PromptTokens:  totalUsage.prompt,
				OutputTokens:  totalUsage.output,
				CachedTokens:  totalUsage.cached,
				ThoughtTokens: totalUsage.thought,
				Error:         err.Error(),
			}, fmt.Errorf("capturing diff for %s: %w", task.WorkerID, err)
		}

		return orchestrator.WorkerResult{
			Summary:       summary,
			Tokens:        totalUsage.total,
			PromptTokens:  totalUsage.prompt,
			OutputTokens:  totalUsage.output,
			CachedTokens:  totalUsage.cached,
			ThoughtTokens: totalUsage.thought,
			Patch:         patch,
		}, nil
	}
}

// CancelWorker immediately deletes the active sandbox session associated with
// workerID (if any) so cancelled workers reclaim compute immediately.
func (b *AXBackend) CancelWorker(ctx context.Context, workerID string) error {
	if strings.TrimSpace(workerID) == "" {
		return nil
	}
	b.mu.Lock()
	ws, ok := b.sessions[workerID]
	if ok {
		delete(b.sessions, workerID)
	}
	b.mu.Unlock()
	if !ok || ws == nil || ws.id == "" {
		return nil
	}
	_, err := b.cfg.AgentClient.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{
		Atespace:  b.cfg.Atespace,
		SessionId: ws.id,
	})
	if err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("deleting cancelled worker session %s: %w", ws.id, err)
	}
	return nil
}

// Close deletes all worker and cached base sessions created by this backend.
// Cached Workspaces are intentionally preserved for reuse across runs/reps.
func (b *AXBackend) Close(ctx context.Context) error {
	b.mu.Lock()
	ids := make([]string, 0, len(b.sessions)+len(b.baseSessions)+len(b.retiredSessions))
	for _, ws := range b.sessions {
		ids = append(ids, ws.id)
	}
	for _, id := range b.baseSessions {
		ids = append(ids, id)
	}
	ids = append(ids, b.retiredSessions...)
	b.sessions = make(map[string]*workerSession)
	b.baseSessions = make(map[string]string)
	b.retiredSessions = nil
	b.mu.Unlock()

	var errs []error
	for _, id := range ids {
		if _, err := b.cfg.AgentClient.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{
			Atespace:  b.cfg.Atespace,
			SessionId: id,
		}); err != nil && status.Code(err) != codes.NotFound {
			errs = append(errs, fmt.Errorf("deleting session %s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

func (b *AXBackend) resolveWorkspace(ctx context.Context, task orchestrator.WorkerTask) (wsName string, hasBase bool, err error) {
	if b.cfg.WorkspaceName != "" {
		return b.cfg.WorkspaceName, false, nil
	}
	if task.BasePatch != "" {
		b.mu.Lock()
		orig := b.origWSName
		b.mu.Unlock()
		if orig != "" {
			return orig, false, nil
		}
	}
	wsName, err = b.ensureWorkspace(ctx, task.WorkDir)
	if err != nil {
		return "", false, err
	}
	if task.BasePatch == "" {
		b.mu.Lock()
		if b.origWSName == "" {
			b.origWSName = wsName
		}
		b.mu.Unlock()
		return wsName, false, nil
	}
	// No prior OrigBaseSHA workspace was cached; wsName was created directly from
	// task.WorkDir which already includes task.BasePatch.
	return wsName, true, nil
}

func (b *AXBackend) ensureWorkspace(ctx context.Context, workDir string) (string, error) {
	if b.cfg.WorkspaceName != "" {
		return b.cfg.WorkspaceName, nil
	}
	if workDir == "" {
		return "", errors.New("workDir is required when WorkspaceName is not set")
	}

	hash, files, err := hashAndCollectFiles(workDir)
	if err != nil {
		return "", err
	}
	wsName := "swarm-ws-" + hash[:16]

	for {
		b.mu.Lock()
		if cached, ok := b.wsCache[hash]; ok {
			b.mu.Unlock()
			return cached, nil
		}
		if b.wsInFlight == nil {
			b.wsInFlight = make(map[string]*wsFlight)
		}
		if flight, ok := b.wsInFlight[hash]; ok {
			b.mu.Unlock()
			select {
			case <-flight.done:
				if flight.err != nil {
					if ctx.Err() == nil && (errors.Is(flight.err, context.Canceled) || errors.Is(flight.err, context.DeadlineExceeded)) {
						continue
					}
					return "", flight.err
				}
				return flight.name, nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		flight := &wsFlight{done: make(chan struct{})}
		b.wsInFlight[hash] = flight
		b.mu.Unlock()

		readyName, ensureErr := b.ensureWorkspaceReady(ctx, hash, wsName, files)

		b.mu.Lock()
		if ensureErr == nil {
			b.wsCache[hash] = readyName
		}
		flight.name = readyName
		flight.err = ensureErr
		delete(b.wsInFlight, hash)
		close(flight.done)
		b.mu.Unlock()

		if ensureErr != nil {
			return "", ensureErr
		}
		return readyName, nil
	}
}

func (b *AXBackend) ensureWorkspaceReady(ctx context.Context, hash, wsName string, files []*v1alpha1.File) (string, error) {
	existing, err := b.cfg.AXClient.GetWorkspace(ctx, &v1alpha1.GetWorkspaceRequest{
		Atespace: b.cfg.Atespace,
		Name:     wsName,
	})
	if err == nil {
		phase := existing.GetStatus().GetPhase()
		switch {
		case isWorkspaceReadyPhase(phase):
			return wsName, nil
		case phase == v1alpha1.WorkspacePhaseFailed:
			return "", workspaceFailedError(wsName, existing.GetStatus().GetLastSetupError())
		default:
			if werr := b.waitWorkspaceReady(ctx, wsName, true); werr != nil {
				return "", werr
			}
			return wsName, nil
		}
	}
	if status.Code(err) != codes.NotFound {
		return "", fmt.Errorf("getting workspace %s: %w", wsName, err)
	}

	if b.cfg.Image == "" {
		return "", fmt.Errorf("image is required to create workspace %s (set --image or AX_UNIHARNESS_IMAGE, or pass --workspace)", wsName)
	}

	ws := &v1alpha1.Workspace{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindWorkspace,
		Metadata: &v1alpha1.ObjectMeta{
			Name:     wsName,
			Atespace: b.cfg.Atespace,
			Labels:   map[string]string{"ax-swarm/content-sha256": hash[:16]},
		},
		Spec: &v1alpha1.WorkspaceSpec{
			Profile: &v1alpha1.Profile{
				Image:            b.cfg.Image,
				SnapshotFidelity: b.cfg.SnapshotFidelity,
			},
			Setup: &v1alpha1.WorkspaceSetup{
				Files:    files,
				Commands: []string{gitInitScript},
			},
		},
	}
	created, err := b.cfg.AXClient.CreateWorkspace(ctx, &v1alpha1.CreateWorkspaceRequest{Workspace: ws})
	if err != nil {
		if status.Code(err) != codes.AlreadyExists {
			return "", fmt.Errorf("creating workspace %s: %w", wsName, err)
		}
		if werr := b.waitWorkspaceReady(ctx, wsName, false); werr != nil {
			return "", werr
		}
		return wsName, nil
	}

	phase := created.GetStatus().GetPhase()
	switch phase {
	case v1alpha1.WorkspacePhaseReady:
		return wsName, nil
	case v1alpha1.WorkspacePhaseFailed:
		return "", workspaceFailedError(wsName, created.GetStatus().GetLastSetupError())
	case "":
		if werr := b.waitWorkspaceReady(ctx, wsName, false); werr != nil {
			return "", werr
		}
		return wsName, nil
	default:
		if werr := b.waitWorkspaceReady(ctx, wsName, true); werr != nil {
			return "", werr
		}
		return wsName, nil
	}
}

func (b *AXBackend) waitWorkspaceReady(ctx context.Context, wsName string, waitFirst bool) error {
	for attempt := 0; ; attempt++ {
		if waitFirst || attempt > 0 {
			delayIdx := attempt
			if !waitFirst {
				delayIdx = attempt - 1
			}
			timer := time.NewTimer(workspaceReadyPollDelay(delayIdx))
			select {
			case <-ctx.Done():
				timer.Stop()
				return fmt.Errorf("waiting for workspace %s ready: %w", wsName, ctx.Err())
			case <-timer.C:
			}
		}
		ws, err := b.cfg.AXClient.GetWorkspace(ctx, &v1alpha1.GetWorkspaceRequest{
			Atespace: b.cfg.Atespace,
			Name:     wsName,
		})
		if err != nil {
			return fmt.Errorf("polling workspace %s readiness: %w", wsName, err)
		}
		phase := ws.GetStatus().GetPhase()
		switch {
		case isWorkspaceReadyPhase(phase):
			return nil
		case phase == v1alpha1.WorkspacePhaseFailed:
			return workspaceFailedError(wsName, ws.GetStatus().GetLastSetupError())
		}
	}
}

func baseSessionKey(wsName, agentName, modelName string) string {
	if agentName == "fast" {
		return wsName + "\x00" + agentName
	}
	return wsName + "\x00" + agentName + "\x00" + strings.TrimSpace(modelName)
}

func (b *AXBackend) ensureBaseSession(ctx context.Context, wsName, agentName, modelName string, baseEnv map[string]string) (string, error) {
	key := baseSessionKey(wsName, agentName, modelName)
	b.mu.Lock()
	if id, ok := b.baseSessions[key]; ok {
		b.mu.Unlock()
		return id, nil
	}
	b.mu.Unlock()

	req := b.newCreateSessionRequestWithEnv(ctx, wsName, agentName, modelName, map[string]string{
		"ax-swarm/role":      "base",
		"ax-swarm/run":       b.runID,
		"ax-swarm/workspace": wsName,
		"ax-swarm/agent":     agentName,
	}, baseEnv)
	sess, err := b.cfg.AgentClient.CreateSession(ctx, req)
	if err != nil {
		return "", fmt.Errorf("creating base session for %s (%s): %w", wsName, agentName, err)
	}

	b.mu.Lock()
	if existing, ok := b.baseSessions[key]; ok {
		b.mu.Unlock()
		// Another concurrent worker won the race; clean up our extra base session.
		_, _ = b.cfg.AgentClient.DeleteSession(context.WithoutCancel(ctx), &v1alpha1.DeleteSessionRequest{
			Atespace:  b.cfg.Atespace,
			SessionId: sess.GetId(),
		})
		return existing, nil
	}
	b.baseSessions[key] = sess.GetId()
	b.mu.Unlock()
	return sess.GetId(), nil
}

func (b *AXBackend) ensureWorkerSession(ctx context.Context, workerID, wsName string, wsHasBase bool) (*workerSession, error) {
	agentName := strings.ToLower(strings.TrimSpace(b.cfg.Agent))
	return b.ensureWorkerSessionWithOptions(ctx, workerID, wsName, agentName, sanitizeModelForAgent(agentName, b.cfg.Model), wsHasBase, false, nil)
}

func (b *AXBackend) ensureWorkerSessionWithOptions(ctx context.Context, workerID, wsName, agentName, modelName string, wsHasBase, disableFork bool, sessionEnv map[string]string) (*workerSession, error) {
	normModel := strings.TrimSpace(modelName)
	b.mu.Lock()
	if ws, ok := b.sessions[workerID]; ok && ws.agent == agentName && (agentName == "fast" || ws.model == normModel) {
		b.mu.Unlock()
		return ws, nil
	}
	b.mu.Unlock()

	labels := map[string]string{
		"ax-swarm/role":   "worker",
		"ax-swarm/run":    b.runID,
		"ax-swarm/worker": workerID,
		"ax-swarm/agent":  agentName,
	}

	var sess *v1alpha1.Session
	var err error
	if b.cfg.UseFork && !disableFork {
		var baseEnv map[string]string
		if agentName != "fast" {
			baseEnv = sessionEnv
		}
		baseID, berr := b.ensureBaseSession(ctx, wsName, agentName, modelName, baseEnv)
		if berr != nil {
			return nil, berr
		}
		sess, err = b.cfg.AgentClient.ForkSession(ctx, &v1alpha1.ForkSessionRequest{
			Atespace:        b.cfg.Atespace,
			SourceSessionId: baseID,
			SessionId:       uuid.NewString(),
			Labels:          labels,
		})
	} else {
		sess, err = b.cfg.AgentClient.CreateSession(ctx, b.newCreateSessionRequestWithEnv(ctx, wsName, agentName, modelName, labels, sessionEnv))
	}
	if err != nil {
		return nil, err
	}

	ws := &workerSession{id: sess.GetId(), agent: agentName, model: normModel, lastSeq: sess.GetLastSeq(), workspaceHasBase: wsHasBase}
	b.mu.Lock()
	if prev, ok := b.sessions[workerID]; ok && prev.id != ws.id {
		b.retiredSessions = append(b.retiredSessions, prev.id)
	}
	b.sessions[workerID] = ws
	b.mu.Unlock()
	return ws, nil
}

func (b *AXBackend) replaceCrashedSession(
	ctx context.Context,
	workerID, crashedSessionID, wsName, agentName, modelName string,
	wsHasBase bool,
	extraEnv map[string]string,
) (*workerSession, error) {
	b.mu.Lock()
	if cur, ok := b.sessions[workerID]; ok && cur.id == crashedSessionID {
		delete(b.sessions, workerID)
	}
	b.mu.Unlock()

	if crashedSessionID != "" {
		delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), crashSessionDeleteTimeout)
		_, _ = b.cfg.AgentClient.DeleteSession(delCtx, &v1alpha1.DeleteSessionRequest{
			Atespace:  b.cfg.Atespace,
			SessionId: crashedSessionID,
		})
		cancel()
	}

	labels := map[string]string{
		"ax-swarm/role":   "worker",
		"ax-swarm/run":    b.runID,
		"ax-swarm/worker": workerID,
		"ax-swarm/agent":  agentName,
	}
	sess, err := b.cfg.AgentClient.CreateSession(ctx, b.newCreateSessionRequestWithEnv(ctx, wsName, agentName, modelName, labels, extraEnv))
	if err != nil {
		return nil, err
	}

	ws := &workerSession{
		id:               sess.GetId(),
		agent:            agentName,
		model:            strings.TrimSpace(modelName),
		lastSeq:          sess.GetLastSeq(),
		workspaceHasBase: wsHasBase,
	}
	b.mu.Lock()
	if prev, ok := b.sessions[workerID]; ok && prev.id != ws.id {
		b.retiredSessions = append(b.retiredSessions, prev.id)
	}
	b.sessions[workerID] = ws
	b.mu.Unlock()
	return ws, nil
}

func (b *AXBackend) resolveAgent(task orchestrator.WorkerTask) string {
	if a := strings.ToLower(strings.TrimSpace(task.Agent)); a != "" {
		return a
	}
	return strings.ToLower(strings.TrimSpace(b.cfg.Agent))
}

func (b *AXBackend) runSessionWorker(ctx context.Context, ws *workerSession, task orchestrator.WorkerTask, crashAttempt int) (string, tokenUsage, error) {
	idemKey := fmt.Sprintf("%s-%s-a%d", b.runID, task.WorkerID, task.Attempt)
	if crashAttempt > 0 {
		idemKey = fmt.Sprintf("%s-r%d", idemKey, crashAttempt)
	}
	sent, err := b.cfg.AgentClient.SendEvents(ctx, &v1alpha1.SendEventsRequest{
		Atespace:       b.cfg.Atespace,
		SessionId:      ws.id,
		PermissionMode: v1alpha1.PermissionMode_PERMISSION_MODE_BYPASS,
		IdempotencyKey: idemKey,
		Event: &v1alpha1.SendEventsRequest_Input{
			Input: &v1alpha1.InputEvent{Text: task.Prompt},
		},
	})
	if err != nil {
		return "", tokenUsage{}, fmt.Errorf("sending prompt to %s: %w", task.WorkerID, err)
	}

	b.mu.Lock()
	prevSeq := ws.lastSeq
	b.mu.Unlock()
	sinceSeq := max(prevSeq, sent.GetLastSeq())
	summary, usage, nextSeq, turnErr := b.streamTurn(ctx, ws.id, sinceSeq)
	b.mu.Lock()
	ws.lastSeq = nextSeq
	b.mu.Unlock()
	return summary, usage, turnErr
}

func (b *AXBackend) resolveModel(task orchestrator.WorkerTask) string {
	if task.Model != "" {
		return task.Model
	}
	if task.Role == "auditor" && b.cfg.ModelAuditor != "" {
		return b.cfg.ModelAuditor
	}
	if task.Role == "integrator" && b.cfg.ModelIntegrator != "" {
		return b.cfg.ModelIntegrator
	}
	if (task.Role == "coordinator" || task.Role == "agent-coordinator" || task.Role == "auditor") && b.cfg.ModelCoordinator != "" {
		return b.cfg.ModelCoordinator
	}
	if task.Role != "coordinator" && task.Role != "agent-coordinator" && task.Role != "auditor" && b.cfg.ModelWorker != "" {
		return b.cfg.ModelWorker
	}
	return b.cfg.Model
}

// isAgyACPModel reports whether model is a valid agy ACP model identifier.
// agy ACP requires effort-suffixed Gemini 3/4 IDs (e.g. gemini-3.1-pro-low,
// gemini-3.8-flash-medium, gemini-4-neon-low, gemini-4-carbon-low) and rejects
// Gemini REST-only IDs (gemini-3-flash-preview, gemini-2.5-*, *-latest, or
// bare Gemini IDs without an effort suffix) as well as effort tiers that agy
// rejects with -32602 Unknown model ID (such as -minimal, -max, or
// gemini-3.1-pro-medium).
func isAgyACPModel(model string) bool {
	lower := strings.ToLower(strings.TrimSpace(model))
	if lower == "" || strings.HasPrefix(lower, "models/") {
		return false
	}
	if !strings.HasPrefix(lower, "gemini-") {
		return true
	}
	for _, prefix := range []string{"gemini-1.", "gemini-2.0-", "gemini-2.5-"} {
		if strings.HasPrefix(lower, prefix) {
			return false
		}
	}
	for _, suffix := range []string{"-preview", "-latest", "-exp", "-minimal", "-max"} {
		if strings.HasSuffix(lower, suffix) {
			return false
		}
	}
	if strings.HasPrefix(lower, "gemini-3.1-pro-") {
		return lower == "gemini-3.1-pro-low" || lower == "gemini-3.1-pro-high"
	}
	if strings.HasPrefix(lower, "gemini-3.") && strings.Contains(lower, "-flash-") {
		for _, effort := range []string{"-low", "-medium", "-high"} {
			if strings.HasSuffix(lower, effort) {
				return true
			}
		}
		return false
	}
	for _, effort := range []string{"-low", "-medium", "-high", "-xhigh"} {
		if strings.HasSuffix(lower, effort) {
			return true
		}
	}
	return false
}

// sanitizeModelForAgent guards non-fast harnesses from receiving incompatible
// Gemini REST-only model IDs inherited from shared default --model flags.
func sanitizeModelForAgent(agentName, model string) string {
	m := strings.TrimSpace(model)
	if m == "" {
		return ""
	}
	switch strings.ToLower(strings.TrimSpace(agentName)) {
	case "", "fast":
		return m
	case "agy":
		if isAgyACPModel(m) {
			return m
		}
		return ""
	default:
		lower := strings.ToLower(m)
		if strings.HasPrefix(lower, "gemini-") || strings.HasPrefix(lower, "models/gemini-") {
			return ""
		}
		return m
	}
}

type tokenUsage struct {
	total   int64
	prompt  int64
	output  int64
	cached  int64
	thought int64
}

func (u *tokenUsage) add(other tokenUsage) {
	u.total += other.total
	u.prompt += other.prompt
	u.output += other.output
	u.cached += other.cached
	u.thought += other.thought
}

func (b *AXBackend) resolveThinkingLevel(task orchestrator.WorkerTask) string {
	if tl := strings.TrimSpace(task.ThinkingLevel); tl != "" {
		return tl
	}
	switch task.Role {
	case "coordinator", "agent-coordinator", "auditor", "integrator", "single":
		return strings.TrimSpace(b.cfg.ThinkingLevel)
	default:
		if tl := strings.TrimSpace(b.cfg.ThinkingLevelWorker); tl != "" {
			return tl
		}
		return strings.TrimSpace(b.cfg.ThinkingLevel)
	}
}

func (b *AXBackend) runFastWorker(ctx context.Context, sessionID string, task orchestrator.WorkerTask, extraEnv map[string]string) (string, tokenUsage, error) {
	args := []string{
		"--workdir", v1alpha1.DefaultWorkspacePath,
		"--prompt-file", "-",
	}
	resolvedModel := b.resolveModel(task)
	if resolvedModel != "" {
		args = append(args, "--model", resolvedModel)
	}
	if len(task.FallbackModels) > 0 {
		seen := make(map[string]struct{}, len(task.FallbackModels)+1)
		if resolvedModel != "" {
			seen[strings.ToLower(strings.TrimSpace(resolvedModel))] = struct{}{}
		}
		var fallbacks []string
		for _, fm := range task.FallbackModels {
			fm = strings.TrimSpace(fm)
			if fm == "" {
				continue
			}
			key := strings.ToLower(fm)
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			fallbacks = append(fallbacks, fm)
		}
		if len(fallbacks) > 0 {
			args = append(args, "--fallback-models", strings.Join(fallbacks, ","))
		}
	}
	if task.Role == "test-writer" {
		args = append(args, "--allow-oracle-write")
		if task.WorkerID != "w-equiv" {
			args = append(args, "--system-prompt", fastagent.TestWriterSystemPrompt)
		}
	}
	temp := task.Temperature
	if temp == nil {
		temp = b.cfg.Temperature
	}
	if temp != nil {
		args = append(args, "--temp", strconv.FormatFloat(*temp, 'f', -1, 64))
	}
	if tl := b.resolveThinkingLevel(task); tl != "" {
		args = append(args, "--thinking-level", tl)
	} else {
		tb := task.ThinkingBudget
		if tb == nil {
			tb = b.cfg.ThinkingBudget
		}
		if tb != nil {
			args = append(args, "--thinking-budget", strconv.Itoa(*tb))
		}
	}
	if b.cfg.RequestTimeout > 0 {
		args = append(args, "--req-timeout", b.cfg.RequestTimeout.String())
	}
	if b.cfg.FirstByteTimeout > 0 {
		args = append(args, "--first-byte-timeout", b.cfg.FirstByteTimeout.String())
	}
	if b.cfg.ChunkTimeout > 0 {
		args = append(args, "--chunk-timeout", b.cfg.ChunkTimeout.String())
	}
	maxTurns := task.MaxTurns
	if maxTurns <= 0 {
		switch task.Role {
		case "coordinator":
			maxTurns = coordinatorFastMaxTurns
		case "agent-coordinator":
			if b.cfg.MaxTurns > 0 {
				maxTurns = b.cfg.MaxTurns
			} else {
				maxTurns = agentCoordinatorFastMaxTurns
			}
		case "auditor":
			maxTurns = auditorFastMaxTurns
		case "builder":
			if b.cfg.MaxTurns > 0 {
				maxTurns = b.cfg.MaxTurns
			} else {
				maxTurns = defaultBuilderFastMaxTurns
			}
		case "integrator", "single":
			if b.cfg.MaxTurns > 0 {
				maxTurns = b.cfg.MaxTurns
			} else {
				maxTurns = defaultIntegratorFastMaxTurns
			}
		default:
			if b.cfg.MaxTurns > 0 {
				maxTurns = b.cfg.MaxTurns
			} else {
				maxTurns = defaultWorkerFastMaxTurns
			}
		}
	}
	args = append(args, "--max-turns", strconv.Itoa(maxTurns))
	if task.AllowTextOnly || task.Role == "coordinator" || task.Role == "auditor" {
		args = append(args, "--allow-text-only")
	}
	if deadline, ok := ctx.Deadline(); ok {
		rem := time.Until(deadline) - 15*time.Second
		if rem < 5*time.Second {
			rem = 5 * time.Second
		}
		if rem > 10*time.Minute {
			rem = 10 * time.Minute
		}
		args = append(args, "--timeout", rem.Truncate(time.Second).String())
	}
	if b.cfg.FastPreflight != "" && !task.AllowTextOnly && task.Role != "coordinator" && task.Role != "agent-coordinator" && task.Role != "test-writer" && task.Role != "auditor" {
		args = append(args, "--preflight", b.cfg.FastPreflight)
	}

	var cmd []string
	if bin := strings.TrimSpace(b.cfg.FastAgentBin); bin != "" {
		cmd = append([]string{bin}, args...)
	} else {
		cmd = append([]string{"sh", "-c", fastAgentExecScript, "_"}, args...)
	}

	var execEnv map[string]string
	if task.LiveBoardURL != "" || task.CoordURL != "" || len(task.ExtraEnv) > 0 || len(extraEnv) > 0 {
		execEnv = make(map[string]string, len(task.ExtraEnv)+len(extraEnv)+6)
		for k, v := range task.ExtraEnv {
			execEnv[k] = v
		}
		for k, v := range extraEnv {
			execEnv[k] = v
		}
		if task.LiveBoardURL != "" {
			execEnv["AX_SWARM_BOARD_URL"] = task.LiveBoardURL
			execEnv["AX_SWARM_BOARD_TOKEN"] = task.Token
			execEnv["AX_SWARM_WORKER_ID"] = task.WorkerID
			if task.Role == "integrator" || task.Role == "agent-coordinator" {
				execEnv["AX_SWARM_DISABLE_LIVE_ORACLE"] = "1"
			}
		}
		if task.CoordURL != "" && task.CoordToken != "" {
			execEnv["AX_SWARM_COORD_URL"] = task.CoordURL
			execEnv["AX_SWARM_COORD_TOKEN"] = task.CoordToken
			execEnv["AX_SWARM_DISABLE_LIVE_ORACLE"] = "1"
		}
	}

	resp, err := b.cfg.AgentClient.ExecSession(ctx, &v1alpha1.ExecSessionRequest{
		Atespace:  b.cfg.Atespace,
		SessionId: sessionID,
		Command:   cmd,
		Cwd:       v1alpha1.DefaultWorkspacePath,
		Stdin:     []byte(task.Prompt),
		Env:       execEnv,
	})
	if err != nil {
		return "", tokenUsage{}, err
	}
	b.forwardWorkerStderr(task.WorkerID, resp.GetStderr())

	var parsed struct {
		Summary       string `json:"summary"`
		Tokens        int64  `json:"tokens"`
		PromptTokens  int64  `json:"prompt_tokens"`
		OutputTokens  int64  `json:"output_tokens"`
		CachedTokens  int64  `json:"cached_tokens"`
		ThoughtTokens int64  `json:"thought_tokens"`
		Error         string `json:"error"`
	}
	if lines := strings.Split(strings.TrimSpace(string(resp.GetStdout())), "\n"); len(lines) > 0 {
		_ = json.Unmarshal([]byte(lines[len(lines)-1]), &parsed)
	}
	usage := tokenUsage{
		total:   parsed.Tokens,
		prompt:  parsed.PromptTokens,
		output:  parsed.OutputTokens,
		cached:  parsed.CachedTokens,
		thought: parsed.ThoughtTokens,
	}
	if resp.GetExitCode() != 0 {
		msg := strings.TrimSpace(parsed.Error)
		if msg == "" {
			msg = strings.TrimSpace(string(resp.GetStderr()))
		}
		if msg == "" {
			msg = fmt.Sprintf("ax-swarm-agent exited %d", resp.GetExitCode())
		}
		return parsed.Summary, usage, errors.New(msg)
	}
	if parsed.Error != "" {
		return parsed.Summary, usage, errors.New(parsed.Error)
	}
	return parsed.Summary, usage, nil
}

func (b *AXBackend) forwardWorkerStderr(workerID string, stderr []byte) {
	if len(stderr) == 0 {
		return
	}
	w := b.cfg.Log
	if w == nil {
		w = os.Stderr
	}
	truncated := 0
	data := stderr
	if len(data) > maxWorkerStderrBytes {
		truncated = len(data) - maxWorkerStderrBytes
		data = data[truncated:]
	}
	text := strings.TrimRight(string(data), "\r\n")
	if text == "" {
		return
	}
	b.logMu.Lock()
	defer b.logMu.Unlock()
	if truncated > 0 {
		_, _ = fmt.Fprintf(w, "[%s] ... (%d stderr bytes truncated)\n", workerID, truncated)
	}
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			continue
		}
		_, _ = fmt.Fprintf(w, "[%s] %s\n", workerID, line)
	}
}

func (b *AXBackend) effectiveSessionTTL(ctx context.Context) int32 {
	ttl := b.cfg.TTLSeconds
	if ttl <= 0 {
		ttl = defaultSessionTTLSeconds
	}
	if ctx != nil {
		if deadline, ok := ctx.Deadline(); ok {
			if ctxTTL := ComputeSessionTTLSeconds(time.Until(deadline)); ctxTTL > ttl {
				ttl = ctxTTL
			}
		}
	}
	return ttl
}

func (b *AXBackend) newCreateSessionRequestWithEnv(ctx context.Context, wsName, agentName, modelName string, labels, extraEnv map[string]string) *v1alpha1.CreateSessionRequest {
	idle := b.cfg.IdleGraceSeconds
	sessionAgent := strings.ToLower(strings.TrimSpace(agentName))
	if sessionAgent == "" {
		sessionAgent = strings.ToLower(strings.TrimSpace(b.cfg.Agent))
	}
	sessionModel := strings.TrimSpace(modelName)
	if sessionModel == "" {
		sessionModel = strings.TrimSpace(b.cfg.Model)
	}
	sessionModel = sanitizeModelForAgent(sessionAgent, sessionModel)
	req := &v1alpha1.CreateSessionRequest{
		Atespace:           b.cfg.Atespace,
		Agent:              sessionAgent,
		SessionId:          uuid.NewString(),
		Model:              sessionModel,
		Workspace:          &v1alpha1.WorkspaceRef{Name: wsName},
		Labels:             labels,
		IdleSuspendSeconds: &idle,
		SnapshotFidelity:   b.cfg.SnapshotFidelity,
		Debug:              true,
	}
	if ttl := b.effectiveSessionTTL(ctx); ttl > 0 {
		req.TtlSeconds = ttl
	}
	if b.cfg.Gateway != "" {
		req.Gateway = &v1alpha1.GatewayRef{Name: b.cfg.Gateway}
	}
	envMap := make(map[string]string, len(b.cfg.Env)+len(extraEnv)+1)
	for k, v := range b.cfg.Env {
		envMap[k] = v
	}
	for k, v := range extraEnv {
		envMap[k] = v
	}
	if sessionAgent == "agy" {
		if sessionModel != "" {
			envMap["AGY_MODEL"] = sessionModel
		} else if existing, exists := envMap["AGY_MODEL"]; exists {
			if sanitized := sanitizeModelForAgent("agy", existing); sanitized != "" {
				envMap["AGY_MODEL"] = sanitized
			} else {
				delete(envMap, "AGY_MODEL")
			}
		}
	}
	if len(envMap) > 0 {
		keys := make([]string, 0, len(envMap))
		for k := range envMap {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			req.Env = append(req.Env, &v1alpha1.EnvVar{Name: k, Value: envMap[k]})
		}
	}
	return req
}

func (b *AXBackend) streamTurn(ctx context.Context, sessionID string, sinceSeq int64) (string, tokenUsage, int64, error) {
	var (
		out   strings.Builder
		delay = b.cfg.ReconnectBaseDelay
	)
	for {
		stream, err := b.cfg.AgentClient.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{
			Atespace:  b.cfg.Atespace,
			SessionId: sessionID,
			SinceSeq:  sinceSeq,
		})
		if err != nil {
			if isRetryableStreamErr(ctx, err) {
				if err := sleepWithContext(ctx, delay); err != nil {
					return strings.TrimSpace(out.String()), tokenUsage{}, sinceSeq, err
				}
				delay = min(delay*2, maxReconnectDelay)
				continue
			}
			return strings.TrimSpace(out.String()), tokenUsage{}, sinceSeq, err
		}

		for {
			ev, err := stream.Recv()
			if err != nil {
				if isRetryableStreamErr(ctx, err) {
					break
				}
				return strings.TrimSpace(out.String()), tokenUsage{}, sinceSeq, err
			}
			if ev.GetSeq() <= sinceSeq {
				continue
			}
			sinceSeq = ev.GetSeq()
			delay = b.cfg.ReconnectBaseDelay

			if o := ev.GetOutput(); o != nil {
				out.WriteString(o.GetText())
			}
			if st := ev.GetState(); st != nil {
				switch st.GetState() {
				case v1alpha1.SessionState_SESSION_STATE_IDLE:
					usage := extractUsage(st.GetUsage())
					if st.GetError() != "" {
						return strings.TrimSpace(out.String()), usage, sinceSeq, errors.New(st.GetError())
					}
					return strings.TrimSpace(out.String()), usage, sinceSeq, nil
				case v1alpha1.SessionState_SESSION_STATE_CLOSED:
					return strings.TrimSpace(out.String()), extractUsage(st.GetUsage()), sinceSeq, errors.New("session closed while running")
				}
			}
		}

		if err := sleepWithContext(ctx, delay); err != nil {
			return strings.TrimSpace(out.String()), tokenUsage{}, sinceSeq, err
		}
		delay = min(delay*2, maxReconnectDelay)
	}
}

func shouldSalvagePartialDiff(task orchestrator.WorkerTask) bool {
	if task.AllowTextOnly {
		return false
	}
	switch task.Role {
	case "coordinator", "agent-coordinator", "auditor":
		return false
	default:
		return true
	}
}

func buildSessionEnvForTask(agentName string, task orchestrator.WorkerTask) map[string]string {
	if agentName == "fast" {
		return nil
	}
	var env map[string]string
	set := func(k, v string) {
		if k == "" || v == "" {
			return
		}
		if env == nil {
			env = make(map[string]string)
		}
		env[k] = v
	}
	for k, v := range task.ExtraEnv {
		set(k, v)
	}
	if strings.TrimSpace(task.CoordToken) != "" {
		set("AX_SWARM_BOARD_URL", task.LiveBoardURL)
		set("AX_SWARM_MCP_URL", task.CoordMCPURL)
		set("AX_SWARM_COORD_URL", task.CoordURL)
		set("AX_SWARM_COORD_TOKEN", task.CoordToken)
	} else if strings.TrimSpace(task.LiveBoardURL) != "" && strings.TrimSpace(task.Token) != "" {
		set("AX_SWARM_BOARD_URL", task.LiveBoardURL)
		set("AX_SWARM_BOARD_TOKEN", task.Token)
	}
	return env
}

func mergeStringMaps(base, override map[string]string) map[string]string {
	if len(base) == 0 && len(override) == 0 {
		return nil
	}
	out := make(map[string]string, len(base)+len(override))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range override {
		out[k] = v
	}
	return out
}

func (b *AXBackend) captureDiff(ctx context.Context, sessionID, role string) (string, error) {
	script := gitDiffScript
	if role == "builder" {
		script = gitBuilderDiffScript
	}
	resp, err := b.cfg.AgentClient.ExecSession(ctx, &v1alpha1.ExecSessionRequest{
		Atespace:  b.cfg.Atespace,
		SessionId: sessionID,
		Command:   []string{"sh", "-c", script},
		Cwd:       v1alpha1.DefaultWorkspacePath,
	})
	if err != nil {
		return "", err
	}
	if resp.GetExitCode() != 0 {
		return "", fmt.Errorf("git diff exited %d: %s", resp.GetExitCode(), strings.TrimSpace(string(resp.GetStderr())))
	}
	return string(resp.GetStdout()), nil
}

func (b *AXBackend) syncBasePatch(ctx context.Context, sessionID, basePatch string) error {
	script := gitResetScript
	var stdin []byte
	if basePatch != "" {
		script = gitSyncPatchScript
		stdin = []byte(basePatch)
	}
	resp, err := b.cfg.AgentClient.ExecSession(ctx, &v1alpha1.ExecSessionRequest{
		Atespace:  b.cfg.Atespace,
		SessionId: sessionID,
		Command:   []string{"sh", "-c", script},
		Cwd:       v1alpha1.DefaultWorkspacePath,
		Stdin:     stdin,
	})
	if err != nil {
		return err
	}
	if resp.GetExitCode() != 0 {
		return fmt.Errorf("sync base patch exited %d: %s", resp.GetExitCode(), strings.TrimSpace(string(resp.GetStderr())))
	}
	return nil
}

func extractUsage(u *v1alpha1.Usage) tokenUsage {
	if u == nil {
		return tokenUsage{}
	}
	total := u.GetTotalTokens()
	if total == 0 {
		total = u.GetInputTokens() + u.GetOutputTokens()
	}
	return tokenUsage{
		total:  total,
		prompt: u.GetInputTokens(),
		output: u.GetOutputTokens(),
		cached: u.GetCachedTokens(),
	}
}

func crashRetryEnv() map[string]string {
	return map[string]string{
		"GOMEMLIMIT": crashRetryGoMemLimit,
		"GOMAXPROCS": crashRetryGoMaxProcs,
	}
}

func isTransientSandboxCrash(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	if status.Code(err) == codes.Unavailable {
		return true
	}
	msg := err.Error()
	upper := strings.ToUpper(msg)
	return strings.Contains(upper, "TASK_STATE_CRASHED") ||
		strings.Contains(upper, "RST_STREAM") ||
		strings.Contains(upper, "INTERNAL_ERROR") ||
		strings.Contains(strings.ToLower(msg), "transport is closing")
}

func isRetryableStreamErr(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	if errors.Is(err, io.EOF) {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return true
	default:
		return false
	}
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func hashAndCollectFiles(root string) (string, []*v1alpha1.File, error) {
	var rels []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", ".ax", ".uniharness", "verify", "vendor":
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() || d.Name() == ".git" {
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		rels = append(rels, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		return "", nil, fmt.Errorf("walking workspace %s: %w", root, err)
	}
	sort.Strings(rels)

	h := sha256.New()
	files := make([]*v1alpha1.File, 0, len(rels))
	for _, rel := range rels {
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			return "", nil, fmt.Errorf("reading %s: %w", rel, err)
		}
		_, _ = fmt.Fprintf(h, "%s\x00%d\x00", rel, len(data))
		_, _ = h.Write(data)
		files = append(files, &v1alpha1.File{
			Path:    rel,
			Content: string(data),
		})
	}
	return hex.EncodeToString(h.Sum(nil)), files, nil
}
