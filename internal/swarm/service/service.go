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
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/ax/internal/swarm/axbackend"
	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/gate"
	"github.com/google/ax/internal/swarm/mcp"
	"github.com/google/ax/internal/swarm/orchestrator"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// DefaultSwarmAgent is the opinionated server-side default worker harness
	// when a CreateSwarmRequest omits agent.
	DefaultSwarmAgent = "fast"
	// DefaultSwarmModel is the opinionated server-side default worker model
	// when a CreateSwarmRequest omits model.
	DefaultSwarmModel = "gemini-3-flash-preview"

	defaultSwarmTimeout   = 15 * time.Minute
	gitCloneTimeout       = 2 * time.Minute
	defaultListPageSize   = 50
	maxListPageSize       = 1000
	eventSubBufferSize    = 256
	cancelWaitTimeout     = 5 * time.Second
	persistCleanupTimeout = 10 * time.Second
)

var (
	validSwarmIDRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	validGitRefRe  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/@-]{0,255}$`)
)

// VerifyRunnerFactory builds an optional pluggable VerifyRunner (and cleanup
// callback) for a single swarm execution. Returning (nil, nil, nil) uses local
// command execution inside ax-server.
type VerifyRunnerFactory func(ctx context.Context, swarmID string, req *v1alpha1.CreateSwarmRequest) (gate.VerifyRunner, func(context.Context) error, error)

// Options configures a server-side SwarmService instance.
type Options struct {
	// Store persists swarms and their event streams. Defaults to an in-memory store.
	Store SwarmStore
	// InProc provides zero-hop in-process AXClient and AgentServiceClient access.
	InProc *InProcClients
	// BackendFactory optionally overrides worker backend construction (e.g. for tests).
	BackendFactory BackendFactory
	// VerifyRunnerFactory optionally overrides verification command execution.
	VerifyRunnerFactory VerifyRunnerFactory
	// BoardRouter is ax-server's in-process SwarmBoardRouter for zero-hop live boards.
	BoardRouter *mcp.SwarmBoardRouter
	// LiveBoardPublicURL is the cluster-reachable base URL passed to sandboxed workers
	// (e.g. http://ax-swarm-board.ax-system.svc.cluster.local:8090).
	LiveBoardPublicURL string
	// DefaultImage is the server fallback digest-pinned image when a request omits image.
	DefaultImage string
	// DefaultFastImage is the optional slim image fallback for agent="fast".
	DefaultFastImage string
	// DefaultAgent is the server fallback agent harness when a request omits agent (defaults to "fast").
	DefaultAgent string
	// DefaultModel is the server fallback model when a request omits model (defaults to "gemini-3-flash-preview").
	DefaultModel string
	// DefaultAuditorModel is the optional server fallback model for adversarial spec auditor (w-review).
	DefaultAuditorModel string
	// DefaultEscalationModel is the optional server fallback escalation model (also accepts "<agent>/<model>").
	DefaultEscalationModel string
	// DefaultGateway is the optional server fallback AX egress gateway when a request omits gateway.
	DefaultGateway string
	// DefaultFidelity is the fallback SnapshotFidelity when a request omits fidelity.
	DefaultFidelity ateapipb.SnapshotFidelity
	// SandboxVerifyMode controls verification execution: "auto" (use local go when
	// present, otherwise sandbox ExecSession), "true"/"always", or "false"/"local".
	SandboxVerifyMode string
	// TempBaseDir holds isolated staging repositories (defaults to os.TempDir()/ax-swarms).
	TempBaseDir string
	// DefaultTimeout bounds swarms that omit both timeout_seconds and wall_budget_seconds.
	DefaultTimeout time.Duration
}

type activeRun struct {
	cancel    context.CancelFunc
	cancelled atomic.Bool
	done      chan struct{}
}

type eventSub struct {
	ch chan *v1alpha1.SwarmEvent
}

// Service implements v1alpha1.SwarmServiceServer inside ax-server.
type Service struct {
	v1alpha1.UnimplementedSwarmServiceServer

	opts           Options
	store          SwarmStore
	backendFactory BackendFactory
	verifyFactory  VerifyRunnerFactory
	tempBaseDir    string
	defaultTimeout time.Duration

	runMu          sync.Mutex
	runs           map[swarmKey]*activeRun
	activeBoards   map[swarmKey]board.Store
	activeTrackers map[swarmKey]*liveTokenTracker
	closed         bool
	wg             sync.WaitGroup

	subMu   sync.Mutex
	subs    map[swarmKey]map[uint64]*eventSub
	nextSub uint64
}

// New creates a server-side SwarmService.
func New(opts Options) *Service {
	st := opts.Store
	if st == nil {
		st = NewMemorySwarmStore()
	}
	tempBase := strings.TrimSpace(opts.TempBaseDir)
	if tempBase == "" {
		tempBase = filepath.Join(os.TempDir(), "ax-swarms")
	}
	defTimeout := opts.DefaultTimeout
	if defTimeout <= 0 {
		defTimeout = defaultSwarmTimeout
	}
	opts.DefaultAgent = firstNonEmpty(strings.ToLower(strings.TrimSpace(opts.DefaultAgent)), DefaultSwarmAgent)
	opts.DefaultModel = firstNonEmpty(strings.TrimSpace(opts.DefaultModel), DefaultSwarmModel)
	opts.DefaultAuditorModel = strings.TrimSpace(opts.DefaultAuditorModel)
	opts.DefaultEscalationModel = strings.TrimSpace(opts.DefaultEscalationModel)
	opts.DefaultGateway = strings.TrimSpace(opts.DefaultGateway)

	s := &Service{
		opts:           opts,
		store:          st,
		backendFactory: opts.BackendFactory,
		verifyFactory:  opts.VerifyRunnerFactory,
		tempBaseDir:    tempBase,
		defaultTimeout: defTimeout,
		runs:           make(map[swarmKey]*activeRun),
		activeBoards:   make(map[swarmKey]board.Store),
		activeTrackers: make(map[swarmKey]*liveTokenTracker),
		subs:           make(map[swarmKey]map[uint64]*eventSub),
	}
	if s.backendFactory == nil && opts.InProc != nil {
		s.backendFactory = NewInProcBackendFactory(opts.InProc, InProcBackendDefaults{
			Image:            opts.DefaultImage,
			FastImage:        opts.DefaultFastImage,
			Agent:            opts.DefaultAgent,
			Model:            opts.DefaultModel,
			AuditorModel:     opts.DefaultAuditorModel,
			EscalationModel:  opts.DefaultEscalationModel,
			Gateway:          opts.DefaultGateway,
			SnapshotFidelity: opts.DefaultFidelity,
			IdleGraceSeconds: 60,
			DefaultTimeout:   defTimeout,
			LogFactory:       s.newMilestoneLogWriter,
		})
	}
	if s.verifyFactory == nil {
		s.verifyFactory = s.defaultVerifyRunnerFactory
	}
	return s
}

func (s *Service) newMilestoneLogWriter(atespace, swarmID string) io.Writer {
	key := swarmKey{atespace: defaultAtespace(atespace), id: swarmID}
	return newMilestoneLogWriter(maxMilestoneLogEvents, func(workerID, msg string) {
		var tokens int64
		s.runMu.Lock()
		tracker := s.activeTrackers[key]
		s.runMu.Unlock()
		if tracker != nil {
			tokens = tracker.currentTotal()
		}
		pctx, pcancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer pcancel()
		_, _ = s.publishEvent(pctx, key.atespace, key.id, &v1alpha1.SwarmEvent{
			Kind:       "worker",
			WorkerId:   workerID,
			Message:    msg,
			State:      v1alpha1.SwarmState_SWARM_STATE_RUNNING,
			TokensUsed: tokens,
		})
	})
}

// Recover transitions any orphaned PENDING or RUNNING swarms left over from a
// previous ax-server process into FAILED so clients never block indefinitely.
func (s *Service) Recover(ctx context.Context) error {
	for _, st := range []v1alpha1.SwarmState{v1alpha1.SwarmState_SWARM_STATE_PENDING, v1alpha1.SwarmState_SWARM_STATE_RUNNING} {
		swarms, err := s.store.ListSwarms(ctx, v1alpha1.DefaultAtespace, st, maxListPageSize, 0)
		if err != nil {
			return err
		}
		for _, sw := range swarms {
			now := timestamppb.Now()
			sw.State = v1alpha1.SwarmState_SWARM_STATE_FAILED
			sw.Error = "ax-server restarted while swarm was active"
			sw.FinishTime = now
			sw.UpdateTime = now
			if err := s.store.UpdateSwarm(ctx, sw, nil); err != nil {
				slog.Warn("recovering orphaned swarm", "swarm_id", sw.GetId(), "error", err)
				continue
			}
			_, _ = s.publishEvent(ctx, sw.GetAtespace(), sw.GetId(), &v1alpha1.SwarmEvent{
				Kind:       "state",
				WorkerId:   "ax-server",
				Message:    sw.Error,
				State:      v1alpha1.SwarmState_SWARM_STATE_FAILED,
				TokensUsed: sw.GetTotalTokens(),
			})
		}
	}
	return nil
}

// Close cancels all in-flight swarms and waits for their goroutines to unwind.
func (s *Service) Close() {
	s.runMu.Lock()
	s.closed = true
	for _, run := range s.runs {
		run.cancelled.Store(true)
		run.cancel()
	}
	s.runMu.Unlock()
	s.wg.Wait()
}

// CreateSwarm validates the request, persists the initial PENDING swarm, starts
// asynchronous in-process orchestration, and returns the created Swarm.
func (s *Service) CreateSwarm(ctx context.Context, req *v1alpha1.CreateSwarmRequest) (*v1alpha1.Swarm, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if err := validateCreateSwarmRequest(req); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if s.backendFactory == nil {
		return nil, status.Error(codes.FailedPrecondition, "swarm worker backend is not configured")
	}
	return s.launchSwarm(ctx, req, "", "")
}

// ContinueSwarm creates and launches a child swarm seeded from a terminal
// parent swarm's original starter files/repo, persisted winning diff, and
// archived coordination board findings.
func (s *Service) ContinueSwarm(ctx context.Context, req *v1alpha1.ContinueSwarmRequest) (*v1alpha1.Swarm, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if err := validateContinueSwarmRequest(req); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if s.backendFactory == nil {
		return nil, status.Error(codes.FailedPrecondition, "swarm worker backend is not configured")
	}

	space := defaultAtespace(req.GetAtespace())
	parentID := strings.TrimSpace(req.GetParentSwarmId())
	parentRec, err := s.store.GetSwarm(ctx, space, parentID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "parent swarm %q not found", parentID)
		}
		return nil, status.Errorf(codes.Internal, "getting parent swarm: %v", err)
	}
	if !isTerminalState(parentRec.Swarm.GetState()) {
		stName := strings.ToLower(strings.TrimPrefix(parentRec.Swarm.GetState().String(), "SWARM_STATE_"))
		return nil, status.Errorf(codes.FailedPrecondition, "parent swarm %q is still %s; wait for completion or cancel before continuing", parentID, stName)
	}

	parentReq, err := s.store.GetSwarmRequest(ctx, space, parentID)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, status.Errorf(codes.Internal, "getting parent swarm request: %v", err)
	}
	boardEntries, _, berr := s.readSwarmBoard(ctx, swarmKey{atespace: space, id: parentID}, 0, board.Filter{})
	if berr != nil {
		slog.Warn("reading parent swarm board for continuation", "parent_swarm_id", parentID, "error", berr)
	}

	childReq := buildContinuationRequest(space, parentRec.Swarm, parentReq, parentRec.Diff, boardEntries, req)
	if err := validateCreateSwarmRequest(childReq); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid continuation request: %v", err)
	}
	return s.launchSwarm(ctx, childReq, parentID, parentRec.Diff)
}

func (s *Service) launchSwarm(ctx context.Context, req *v1alpha1.CreateSwarmRequest, parentID, parentDiff string) (*v1alpha1.Swarm, error) {
	atespace := defaultAtespace(req.GetAtespace())
	id := strings.TrimSpace(req.GetId())
	if id == "" {
		id = uuid.NewString()
	}
	mode := normalizeMode(req.GetMode())
	workers := req.GetWorkers()
	if workers == 0 && mode != "smart" {
		switch {
		case mode == "single":
			workers = 1
		case mode == "tournament" || (mode == "auto" && req.GetPreferTournament()):
			workers = 2
		default:
			workers = 3
		}
	}
	gateway := firstNonEmpty(strings.TrimSpace(req.GetGateway()), s.opts.DefaultGateway)

	now := timestamppb.Now()
	sw := &v1alpha1.Swarm{
		Id:                id,
		Atespace:          atespace,
		State:             v1alpha1.SwarmState_SWARM_STATE_PENDING,
		Mode:              mode,
		Prompt:            req.GetPrompt(),
		Workers:           workers,
		Gateway:           gateway,
		WorkspaceName:     strings.TrimSpace(req.GetWorkspaceName()),
		BudgetTokens:      req.GetBudgetTokens(),
		BudgetUsd:         req.GetBudgetUsd(),
		WallBudgetSeconds: req.GetWallBudgetSeconds(),
		GitRepo:           strings.TrimSpace(req.GetGitRepo()),
		GitRef:            strings.TrimSpace(req.GetGitRef()),
		GitSubdir:         strings.TrimSpace(req.GetGitSubdir()),
		ParentSwarmId:     parentID,
		CreateTime:        now,
		UpdateTime:        now,
	}

	reqCopy := proto.Clone(req).(*v1alpha1.CreateSwarmRequest)
	reqCopy.Atespace = atespace
	reqCopy.Id = id
	reqCopy.Mode = mode
	reqCopy.Workers = workers
	reqCopy.Gateway = gateway

	key := swarmKey{atespace: atespace, id: id}
	s.runMu.Lock()
	if s.closed {
		s.runMu.Unlock()
		return nil, status.Error(codes.Unavailable, "swarm service is shutting down")
	}
	if err := s.store.CreateSwarm(ctx, sw); err != nil {
		s.runMu.Unlock()
		if errors.Is(err, ErrAlreadyExists) {
			return nil, status.Errorf(codes.AlreadyExists, "swarm %q already exists in atespace %q", id, atespace)
		}
		return nil, status.Errorf(codes.Internal, "creating swarm: %v", err)
	}
	if err := s.store.SaveSwarmRequest(ctx, atespace, id, reqCopy); err != nil {
		slog.Warn("persisting swarm request snapshot", "swarm_id", id, "error", err)
	}
	createMsg := fmt.Sprintf("swarm created (mode=%s workers=%d)", mode, workers)
	if parentID != "" {
		createMsg = fmt.Sprintf("swarm created (mode=%s workers=%d parent=%s)", mode, workers, parentID)
	}
	ev, err := s.publishEvent(ctx, atespace, id, &v1alpha1.SwarmEvent{
		Kind:     "state",
		WorkerId: "orchestrator",
		Message:  createMsg,
		State:    v1alpha1.SwarmState_SWARM_STATE_PENDING,
	})
	if err == nil && ev != nil {
		sw.LastSeq = ev.GetSeq()
		sw.UpdateTime = ev.GetTimestamp()
	}

	runCtx, cancel := context.WithCancel(context.Background())
	run := &activeRun{
		cancel: cancel,
		done:   make(chan struct{}),
	}
	s.runs[key] = run
	s.wg.Add(1)
	s.runMu.Unlock()

	go s.executeSwarm(runCtx, key, run, reqCopy, proto.Clone(sw).(*v1alpha1.Swarm), parentID, parentDiff)
	return sw, nil
}

// GetSwarm fetches the persisted Swarm record.
func (s *Service) GetSwarm(ctx context.Context, req *v1alpha1.GetSwarmRequest) (*v1alpha1.Swarm, error) {
	if req == nil || strings.TrimSpace(req.GetId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	rec, err := s.store.GetSwarm(ctx, req.GetAtespace(), strings.TrimSpace(req.GetId()))
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "swarm %q not found", req.GetId())
		}
		return nil, status.Errorf(codes.Internal, "getting swarm: %v", err)
	}
	return rec.Swarm, nil
}

// ListSwarms returns swarms in the requested atespace ordered newest-first.
func (s *Service) ListSwarms(ctx context.Context, req *v1alpha1.ListSwarmsRequest) (*v1alpha1.ListSwarmsResponse, error) {
	if req == nil {
		req = &v1alpha1.ListSwarmsRequest{}
	}
	space := defaultAtespace(req.GetAtespace())
	limit := int(req.GetPageSize())
	if limit < 0 {
		return nil, status.Error(codes.InvalidArgument, "page_size must be non-negative")
	}
	if limit == 0 {
		limit = defaultListPageSize
	}
	if limit > maxListPageSize {
		limit = maxListPageSize
	}
	offset, err := decodePageToken(space, req.GetState(), req.GetPageToken())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	swarms, err := s.store.ListSwarms(ctx, space, req.GetState(), limit+1, offset)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "listing swarms: %v", err)
	}
	var nextToken string
	if len(swarms) > limit {
		swarms = swarms[:limit]
		nextToken = encodePageToken(space, req.GetState(), offset+limit)
	}
	return &v1alpha1.ListSwarmsResponse{
		Swarms:        swarms,
		NextPageToken: nextToken,
	}, nil
}

// CancelSwarm cancels a pending or running swarm, returning its final state.
func (s *Service) CancelSwarm(ctx context.Context, req *v1alpha1.CancelSwarmRequest) (*v1alpha1.Swarm, error) {
	if req == nil || strings.TrimSpace(req.GetId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	space := defaultAtespace(req.GetAtespace())
	id := strings.TrimSpace(req.GetId())
	rec, err := s.store.GetSwarm(ctx, space, id)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "swarm %q not found", id)
		}
		return nil, status.Errorf(codes.Internal, "getting swarm: %v", err)
	}
	if isTerminalState(rec.Swarm.GetState()) {
		return rec.Swarm, nil
	}

	key := swarmKey{atespace: space, id: id}
	s.runMu.Lock()
	run := s.runs[key]
	s.runMu.Unlock()

	if run != nil {
		run.cancelled.Store(true)
		run.cancel()
		waitTimer := time.NewTimer(cancelWaitTimeout)
		defer waitTimer.Stop()
		select {
		case <-run.done:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-waitTimer.C:
		}
		updated, gerr := s.store.GetSwarm(ctx, space, id)
		if gerr == nil {
			return updated.Swarm, nil
		}
		rec.Swarm.State = v1alpha1.SwarmState_SWARM_STATE_CANCELLED
		return rec.Swarm, nil
	}

	// No live goroutine tracked (e.g. stale DB row); mark cancelled directly.
	now := timestamppb.Now()
	rec.Swarm.State = v1alpha1.SwarmState_SWARM_STATE_CANCELLED
	if rec.Swarm.Error == "" {
		rec.Swarm.Error = "cancelled"
	}
	rec.Swarm.FinishTime = now
	rec.Swarm.UpdateTime = now
	if err := s.store.UpdateSwarm(ctx, rec.Swarm, nil); err != nil {
		return nil, status.Errorf(codes.Internal, "updating cancelled swarm: %v", err)
	}
	if ev, perr := s.publishEvent(ctx, space, id, &v1alpha1.SwarmEvent{
		Kind:       "state",
		WorkerId:   "orchestrator",
		Message:    "swarm cancelled",
		State:      v1alpha1.SwarmState_SWARM_STATE_CANCELLED,
		TokensUsed: rec.Swarm.GetTotalTokens(),
	}); perr == nil && ev != nil {
		rec.Swarm.LastSeq = ev.GetSeq()
		rec.Swarm.UpdateTime = ev.GetTimestamp()
	}
	return rec.Swarm, nil
}

// GetSwarmDiff returns the final unified diff and token/score summary for a swarm.
func (s *Service) GetSwarmDiff(ctx context.Context, req *v1alpha1.GetSwarmDiffRequest) (*v1alpha1.GetSwarmDiffResponse, error) {
	if req == nil || strings.TrimSpace(req.GetId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	rec, err := s.store.GetSwarm(ctx, req.GetAtespace(), strings.TrimSpace(req.GetId()))
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "swarm %q not found", req.GetId())
		}
		return nil, status.Errorf(codes.Internal, "getting swarm diff: %v", err)
	}
	sw := rec.Swarm
	strategy := sw.GetResolvedStrategy()
	if strategy == "" {
		strategy = sw.GetMode()
	}
	return &v1alpha1.GetSwarmDiffResponse{
		Diff:               rec.Diff,
		Strategy:           strategy,
		Merged:             sw.GetMerged(),
		BestScore:          sw.GetBestScore(),
		TotalTokens:        sw.GetTotalTokens(),
		NonCachedTokens:    sw.GetNonCachedTokens(),
		PromptTokens:       sw.GetPromptTokens(),
		OutputTokens:       sw.GetOutputTokens(),
		CachedTokens:       sw.GetCachedTokens(),
		ThoughtTokens:      sw.GetThoughtTokens(),
		CancelledSiblings:  sw.GetCancelledSiblings(),
		BestWorker:         sw.GetBestWorker(),
		Error:              sw.GetError(),
		State:              sw.GetState(),
		EstimatedCostUsd:   sw.GetEstimatedCostUsd(),
		Escalated:          sw.GetEscalated(),
		EscalationImproved: sw.GetEscalationImproved(),
	}, nil
}

// StreamSwarmEvents replays retained events after since_seq and follows live
// events until the swarm reaches a terminal state.
func (s *Service) StreamSwarmEvents(req *v1alpha1.StreamSwarmEventsRequest, stream v1alpha1.SwarmService_StreamSwarmEventsServer) error {
	if req == nil || strings.TrimSpace(req.GetId()) == "" {
		return status.Error(codes.InvalidArgument, "id is required")
	}
	ctx := stream.Context()
	space := defaultAtespace(req.GetAtespace())
	id := strings.TrimSpace(req.GetId())
	key := swarmKey{atespace: space, id: id}

	if _, err := s.store.GetSwarm(ctx, space, id); err != nil {
		if errors.Is(err, ErrNotFound) {
			return status.Errorf(codes.NotFound, "swarm %q not found", id)
		}
		return status.Errorf(codes.Internal, "getting swarm: %v", err)
	}

	// Subscribe BEFORE listing retained events so nothing published in between
	// can be missed. Duplicates are filtered via lastSentSeq.
	subID, ch := s.subscribe(key)
	defer s.unsubscribe(key, subID)

	events, err := s.store.ListEvents(ctx, space, id, req.GetSinceSeq())
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return status.Errorf(codes.NotFound, "swarm %q not found", id)
		}
		return status.Errorf(codes.Internal, "listing swarm events: %v", err)
	}

	lastSentSeq := req.GetSinceSeq()
	for _, ev := range events {
		if ev.GetSeq() <= lastSentSeq {
			continue
		}
		if err := stream.Send(ev); err != nil {
			return err
		}
		lastSentSeq = ev.GetSeq()
		if isTerminalState(ev.GetState()) {
			return nil
		}
	}

	// Re-check persisted state in case the swarm finished before subscribe or
	// the caller passed since_seq >= terminal event seq.
	rec, err := s.store.GetSwarm(ctx, space, id)
	if err != nil {
		return status.Errorf(codes.Internal, "re-checking swarm state: %v", err)
	}
	if isTerminalState(rec.Swarm.GetState()) && rec.Swarm.GetLastSeq() <= lastSentSeq {
		return nil
	}

	for {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case ev, ok := <-ch:
			if !ok {
				return nil
			}
			if ev.GetSeq() <= lastSentSeq {
				continue
			}
			if err := stream.Send(ev); err != nil {
				return err
			}
			lastSentSeq = ev.GetSeq()
			if isTerminalState(ev.GetState()) {
				return nil
			}
		}
	}
}

// GetSwarmBoard returns the coordination board entries and active file-scope
// claims for a swarm, supporting both live inspection and post-mortem queries
// after swarm completion.
func (s *Service) GetSwarmBoard(ctx context.Context, req *v1alpha1.GetSwarmBoardRequest) (*v1alpha1.GetSwarmBoardResponse, error) {
	if req == nil || strings.TrimSpace(req.GetId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	if req.GetSinceSeq() < 0 {
		return nil, status.Error(codes.InvalidArgument, "since_seq must be non-negative")
	}
	kindStr := strings.ToLower(strings.TrimSpace(req.GetKind()))
	var kind board.Kind
	if kindStr != "" {
		kind = board.Kind(kindStr)
		if !board.ValidKind(kind) {
			return nil, status.Errorf(codes.InvalidArgument, "unsupported board kind %q (want finding, message, or artifact)", req.GetKind())
		}
	}

	space := defaultAtespace(req.GetAtespace())
	id := strings.TrimSpace(req.GetId())
	rec, err := s.store.GetSwarm(ctx, space, id)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "swarm %q not found", id)
		}
		return nil, status.Errorf(codes.Internal, "getting swarm: %v", err)
	}

	filter := board.Filter{Kind: kind}
	sinceSeq := req.GetSinceSeq()
	entries, claims, err := s.readSwarmBoard(ctx, swarmKey{atespace: space, id: id}, sinceSeq, filter)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "reading swarm board: %v", err)
	}

	return &v1alpha1.GetSwarmBoardResponse{
		SwarmId: id,
		State:   rec.Swarm.GetState(),
		Entries: toProtoBoardEntries(entries),
		Claims:  toProtoBoardClaims(claims),
	}, nil
}

func (s *Service) readSwarmBoard(ctx context.Context, key swarmKey, sinceSeq int64, filter board.Filter) ([]board.Entry, []board.Claim, error) {
	if s.opts.BoardRouter != nil && s.opts.BoardRouter.HasBoard(key.id) {
		return s.opts.BoardRouter.ReadBoard(ctx, key.id, sinceSeq, filter)
	}

	s.runMu.Lock()
	active := s.activeBoards[key]
	s.runMu.Unlock()
	if active != nil {
		entries, err := active.Read(ctx, sinceSeq, filter)
		if err != nil {
			return nil, nil, err
		}
		claims, err := active.ListClaims(ctx)
		if err != nil {
			return nil, nil, err
		}
		return entries, claims, nil
	}

	if s.opts.BoardRouter != nil {
		entries, claims, err := s.opts.BoardRouter.ReadBoard(ctx, key.id, sinceSeq, filter)
		if err == nil {
			return entries, claims, nil
		}
		if !errors.Is(err, mcp.ErrSwarmNotFound) {
			return nil, nil, err
		}
	}

	return s.store.GetBoard(ctx, key.atespace, key.id, sinceSeq, filter)
}

func toProtoBoardEntries(entries []board.Entry) []*v1alpha1.SwarmBoardEntry {
	out := make([]*v1alpha1.SwarmBoardEntry, 0, len(entries))
	for _, e := range entries {
		pe := &v1alpha1.SwarmBoardEntry{
			Seq:  e.Seq,
			Kind: string(e.Kind),
			From: e.From,
			To:   e.To,
			Body: e.Body,
		}
		if len(e.Metadata) > 0 {
			pe.Metadata = make(map[string]string, len(e.Metadata))
			for k, v := range e.Metadata {
				pe.Metadata[k] = v
			}
		}
		if !e.CreatedAt.IsZero() {
			pe.CreatedAt = timestamppb.New(e.CreatedAt.UTC())
		}
		out = append(out, pe)
	}
	return out
}

func toProtoBoardClaims(claims []board.Claim) []*v1alpha1.SwarmBoardClaim {
	if len(claims) == 0 {
		return nil
	}
	type grouped struct {
		paths     []string
		expiresAt time.Time
	}
	byWorker := make(map[string]*grouped)
	for _, c := range claims {
		g := byWorker[c.Owner]
		if g == nil {
			g = &grouped{expiresAt: c.ExpiresAt}
			byWorker[c.Owner] = g
		}
		g.paths = append(g.paths, c.Path)
		if c.ExpiresAt.After(g.expiresAt) {
			g.expiresAt = c.ExpiresAt
		}
	}
	workers := make([]string, 0, len(byWorker))
	for w := range byWorker {
		workers = append(workers, w)
	}
	sort.Strings(workers)
	out := make([]*v1alpha1.SwarmBoardClaim, 0, len(workers))
	for _, w := range workers {
		g := byWorker[w]
		sort.Strings(g.paths)
		pc := &v1alpha1.SwarmBoardClaim{
			Worker: w,
			Paths:  g.paths,
		}
		if !g.expiresAt.IsZero() {
			pc.ExpiresAt = timestamppb.New(g.expiresAt.UTC())
		}
		out = append(out, pc)
	}
	return out
}

func (s *Service) executeSwarm(
	runCtx context.Context,
	key swarmKey,
	run *activeRun,
	req *v1alpha1.CreateSwarmRequest,
	sw *v1alpha1.Swarm,
	parentID string,
	parentDiff string,
) {
	defer func() {
		s.runMu.Lock()
		delete(s.runs, key)
		delete(s.activeTrackers, key)
		s.runMu.Unlock()
		close(run.done)
		s.wg.Done()
	}()

	var (
		finalDiff string
		finalErr  string
		res       orchestrator.RunResult
		budgetHit atomic.Bool
		budgetMsg atomic.Value
	)

	// Dedicated child context so central hard token-budget cancellation is
	// distinguished cleanly from external CancelSwarm cancellation.
	execCtx, cancelExec := context.WithCancel(runCtx)
	defer cancelExec()

	persistFinal := func(state v1alpha1.SwarmState, errMsg string) {
		now := timestamppb.Now()
		sw.State = state
		if res.Strategy != "" {
			sw.ResolvedStrategy = string(res.Strategy)
		} else if sw.ResolvedStrategy == "" {
			sw.ResolvedStrategy = sw.Mode
		}
		if res.Workers > 0 {
			sw.Workers = int32(res.Workers)
		}
		sw.TotalTokens = max(sw.TotalTokens, res.TokensUsed)
		sw.PromptTokens = max(sw.PromptTokens, res.PromptTokens)
		sw.OutputTokens = max(sw.OutputTokens, res.OutputTokens)
		sw.CachedTokens = max(sw.CachedTokens, res.CachedTokens)
		sw.ThoughtTokens = max(sw.ThoughtTokens, res.ThoughtTokens)
		sw.NonCachedTokens = max(sw.TotalTokens-sw.CachedTokens, 0)
		sw.EstimatedCostUsd = max(sw.EstimatedCostUsd, res.EstimatedCostUSD)
		sw.Escalated = res.Escalated
		sw.EscalationImproved = res.EscalationImproved
		sw.Merged = int32(res.Merged)
		sw.Rejected = int32(res.Rejected)
		sw.CancelledSiblings = int32(res.CancelledSiblings)
		sw.BestWorker = res.BestWorker
		sw.BestScore = res.BestScore
		if state == v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED && !res.BestScoreSet && sw.BestScore == 0 {
			sw.BestScore = 1.0
		}
		sw.Error = errMsg
		sw.FinishTime = now
		sw.UpdateTime = now

		pctx, pcancel := context.WithTimeout(context.Background(), persistCleanupTimeout)
		defer pcancel()
		if err := s.store.UpdateSwarm(pctx, sw, &finalDiff); err != nil {
			slog.Warn("persisting terminal swarm state", "swarm_id", key.id, "error", err)
		}
		msg := fmt.Sprintf("swarm %s (strategy=%s merged=%d tokens=%d cost=$%.4f)", strings.ToLower(strings.TrimPrefix(state.String(), "SWARM_STATE_")), sw.ResolvedStrategy, sw.Merged, sw.TotalTokens, sw.EstimatedCostUsd)
		if sw.Escalated {
			msg += fmt.Sprintf(" [escalated improved=%v]", sw.EscalationImproved)
		}
		if errMsg != "" {
			msg += ": " + errMsg
		}
		_, _ = s.publishEvent(pctx, key.atespace, key.id, &v1alpha1.SwarmEvent{
			Kind:       "state",
			WorkerId:   "orchestrator",
			Message:    msg,
			State:      state,
			TokensUsed: sw.TotalTokens,
		})
	}

	// Transition PENDING -> RUNNING.
	if run.cancelled.Load() {
		persistFinal(v1alpha1.SwarmState_SWARM_STATE_CANCELLED, "cancelled")
		return
	}
	startNow := timestamppb.Now()
	sw.State = v1alpha1.SwarmState_SWARM_STATE_RUNNING
	sw.StartTime = startNow
	sw.UpdateTime = startNow
	if err := s.store.UpdateSwarm(execCtx, sw, nil); err != nil {
		if run.cancelled.Load() {
			persistFinal(v1alpha1.SwarmState_SWARM_STATE_CANCELLED, "cancelled")
			return
		}
		persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("mark running: %v", err))
		return
	}
	_, _ = s.publishEvent(execCtx, key.atespace, key.id, &v1alpha1.SwarmEvent{
		Kind:     "state",
		WorkerId: "orchestrator",
		Message:  "swarm running",
		State:    v1alpha1.SwarmState_SWARM_STATE_RUNNING,
	})

	// Materialize staging repo under os.TempDir()/ax-swarms/<id>.
	repoDir := filepath.Join(s.tempBaseDir, sanitizeDirName(key.id))
	if err := os.RemoveAll(repoDir); err != nil {
		persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("reset staging dir: %v", err))
		return
	}
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("create staging dir: %v", err))
		return
	}
	defer func() { _ = os.RemoveAll(repoDir) }()

	files := req.GetFiles()
	gitRepo := strings.TrimSpace(req.GetGitRepo())
	gitRef := strings.TrimSpace(req.GetGitRef())
	gitSubdir := strings.TrimSpace(req.GetGitSubdir())
	var origSHA string
	if len(files) == 0 && strings.TrimSpace(req.GetWorkspaceName()) == "" && gitRepo != "" {
		cloneCtx, cloneCancel := context.WithTimeout(execCtx, gitCloneTimeout)
		var cerr error
		origSHA, cerr = cloneGitRepoInto(cloneCtx, repoDir, gitRepo, gitRef, gitSubdir)
		cloneCancel()
		if cerr != nil {
			if run.cancelled.Load() {
				persistFinal(v1alpha1.SwarmState_SWARM_STATE_CANCELLED, "cancelled")
				return
			}
			persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("clone git repo: %v", cerr))
			return
		}
		cloneDesc := gitRepo
		if gitRef != "" {
			cloneDesc += "@" + gitRef
		}
		if gitSubdir != "" {
			cloneDesc += " (subdir=" + gitSubdir + ")"
		}
		_, _ = s.publishEvent(execCtx, key.atespace, key.id, &v1alpha1.SwarmEvent{
			Kind:     "phase",
			WorkerId: "orchestrator",
			Message:  fmt.Sprintf("cloned %s (base=%s)", cloneDesc, shortSHA(origSHA)),
			State:    v1alpha1.SwarmState_SWARM_STATE_RUNNING,
		})
	} else {
		if len(files) == 0 && req.GetWorkspaceName() != "" && s.opts.InProc != nil && s.opts.InProc.AXClient != nil {
			if ws, werr := s.opts.InProc.AXClient.GetWorkspace(execCtx, &v1alpha1.GetWorkspaceRequest{
				Atespace: key.atespace,
				Name:     req.GetWorkspaceName(),
			}); werr == nil && ws.GetSpec().GetSetup() != nil {
				files = ws.GetSpec().GetSetup().GetFiles()
			}
		}
		if err := materializeFiles(repoDir, files); err != nil {
			persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("materialize files: %v", err))
			return
		}
		var err error
		origSHA, err = initGitBaseline(execCtx, repoDir)
		if err != nil {
			if run.cancelled.Load() {
				persistFinal(v1alpha1.SwarmState_SWARM_STATE_CANCELLED, "cancelled")
				return
			}
			persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("init staging repo: %v", err))
			return
		}
	}

	headSHA := origSHA
	if strings.TrimSpace(parentDiff) != "" {
		appliedSHA, aerr := applyParentDiffCommit(execCtx, repoDir, parentID, parentDiff)
		if aerr != nil {
			if run.cancelled.Load() {
				persistFinal(v1alpha1.SwarmState_SWARM_STATE_CANCELLED, "cancelled")
				return
			}
			persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("apply parent swarm %s diff: %v", parentID, aerr))
			return
		}
		headSHA = appliedSHA
		_, _ = s.publishEvent(execCtx, key.atespace, key.id, &v1alpha1.SwarmEvent{
			Kind:     "phase",
			WorkerId: "orchestrator",
			Message:  fmt.Sprintf("applied parent swarm %s diff (%d bytes, base=%s)", parentID, len(parentDiff), shortSHA(headSHA)),
			State:    v1alpha1.SwarmState_SWARM_STATE_RUNNING,
		})
	}

	var multiPkgCollabPtr *bool
	if req.MultipkgCollab != nil {
		v := req.GetMultipkgCollab()
		multiPkgCollabPtr = &v
	}

	defaultAgent := firstNonEmpty(strings.ToLower(strings.TrimSpace(req.GetAgent())), s.opts.DefaultAgent, DefaultSwarmAgent)
	defaultModel := firstNonEmpty(strings.TrimSpace(req.GetModel()), s.opts.DefaultModel, DefaultSwarmModel)
	coordAgent := firstNonEmpty(strings.ToLower(strings.TrimSpace(req.GetAgentCoordinator())), defaultAgent)
	workerAgent := firstNonEmpty(strings.ToLower(strings.TrimSpace(req.GetAgentWorker())), defaultAgent)
	integAgent := firstNonEmpty(strings.ToLower(strings.TrimSpace(req.GetAgentIntegrator())), defaultAgent)
	coordModel := firstNonEmpty(strings.TrimSpace(req.GetModelCoordinator()), defaultModel)
	workerModel := firstNonEmpty(strings.TrimSpace(req.GetModelWorker()), defaultModel)
	integratorModel := strings.TrimSpace(req.GetModelIntegrator())
	auditorModel := firstNonEmpty(strings.TrimSpace(req.GetModelAuditor()), s.opts.DefaultAuditorModel)
	escalationModel := firstNonEmpty(strings.TrimSpace(req.GetEscalationModel()), s.opts.DefaultEscalationModel)
	builderModels := cleanStringList(req.GetBuilderModels(), false)
	builderAgents := cleanStringList(req.GetBuilderAgents(), true)

	// Pre-resolve smart/auto classification on the materialized repo so:
	// (1) sw.Workers and sw.ResolvedStrategy are persisted immediately while RUNNING,
	// (2) single-worker smart/auto runs skip ForkSession base-session overhead.
	var (
		preResolvedSingle  bool
		preResolvedWorkers int32
	)
	switch req.GetMode() {
	case "smart":
		plan := orchestrator.ClassifyRepoWithOptions(repoDir, req.GetPrompt(), orchestrator.ClassifyOptions{
			PreferFast:     req.GetPreferFast(),
			MultiPkgCollab: multiPkgCollabPtr,
			Model:          firstNonEmpty(coordModel, workerModel),
		})
		sw.ResolvedStrategy = string(plan.Strategy)
		if plan.Strategy == orchestrator.StrategySingle {
			preResolvedSingle = true
			preResolvedWorkers = 1
		} else if req.GetWorkers() > 0 {
			preResolvedWorkers = req.GetWorkers()
		} else if plan.Workers > 0 {
			preResolvedWorkers = int32(plan.Workers)
		} else {
			preResolvedWorkers = 2
		}
		if sw.Workers != preResolvedWorkers {
			sw.Workers = preResolvedWorkers
		}
		if err := s.store.UpdateSwarm(execCtx, sw, nil); err != nil {
			slog.Warn("persisting initial smart classification", "swarm_id", key.id, "error", err)
		}
	case "auto":
		strat := orchestrator.SelectStrategyWithThreshold(req.GetPrompt(), repoDir, orchestrator.StrategyAuto, int(req.GetAutoSingleThreshold()))
		if strat == orchestrator.StrategySingle {
			preResolvedSingle = true
			preResolvedWorkers = 1
			sw.ResolvedStrategy = string(strat)
			sw.Workers = 1
			if err := s.store.UpdateSwarm(execCtx, sw, nil); err != nil {
				slog.Warn("persisting initial auto-single classification", "swarm_id", key.id, "error", err)
			}
		}
	}

	// Track live token usage, USD cost, and enforce central budget caps.
	tracker := &liveTokenTracker{
		service:      s,
		key:          key,
		swarm:        proto.Clone(sw).(*v1alpha1.Swarm),
		budgetTokens: req.GetBudgetTokens(),
		budgetUSD:    req.GetBudgetUsd(),
		cancelBudget: func(reason string) {
			if budgetHit.CompareAndSwap(false, true) {
				budgetMsg.Store(reason)
				cancelExec()
			}
		},
	}
	s.runMu.Lock()
	s.activeTrackers[key] = tracker
	s.runMu.Unlock()

	// Build worker backend and optional sandbox verify runner. When continuing
	// from a parent diff on a WorkspaceName-backed swarm, clear WorkspaceName
	// for the backend so workers materialize from the updated staging repoDir.
	backendReq := req
	needClone := (strings.TrimSpace(parentDiff) != "" && strings.TrimSpace(req.GetWorkspaceName()) != "") ||
		(preResolvedSingle && req.Fork == nil) ||
		(preResolvedWorkers > 0 && req.GetWorkers() == 0)
	if needClone {
		backendReq = proto.Clone(req).(*v1alpha1.CreateSwarmRequest)
		if strings.TrimSpace(parentDiff) != "" && strings.TrimSpace(backendReq.GetWorkspaceName()) != "" {
			backendReq.WorkspaceName = ""
		}
		if preResolvedWorkers > 0 && backendReq.GetWorkers() == 0 {
			backendReq.Workers = preResolvedWorkers
		}
		if preResolvedSingle && backendReq.Fork == nil {
			noFork := false
			backendReq.Fork = &noFork
		}
	}
	rawBackend, closeBackend, err := s.backendFactory(execCtx, key.id, backendReq)
	if err != nil {
		if run.cancelled.Load() {
			persistFinal(v1alpha1.SwarmState_SWARM_STATE_CANCELLED, "cancelled")
			return
		}
		persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("init worker backend: %v", err))
		return
	}
	if closeBackend != nil {
		defer func() {
			cctx, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer ccancel()
			_ = closeBackend(cctx)
		}()
	}

	var verifyRunner gate.VerifyRunner
	if s.verifyFactory != nil {
		vr, closeVR, verr := s.verifyFactory(execCtx, key.id, backendReq)
		if verr != nil {
			persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("init verify runner: %v", verr))
			return
		}
		verifyRunner = vr
		if closeVR != nil {
			defer func() {
				cctx, ccancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer ccancel()
				_ = closeVR(cctx)
			}()
		}
	}

	trackedBackend := &trackingWorkerBackend{
		inner:   rawBackend,
		tracker: tracker,
	}

	// Mirror board events synchronously into swarm_events + live pubsub.
	localBoard := board.NewMemoryStore()
	s.runMu.Lock()
	s.activeBoards[key] = localBoard
	s.runMu.Unlock()
	boardFlushed := false
	flushLocalBoard := func() {
		if boardFlushed {
			return
		}
		boardFlushed = true
		if !res.BoardPersisted {
			fctx, fcancel := context.WithTimeout(context.Background(), persistCleanupTimeout)
			entries, rerr := localBoard.Read(fctx, 0, board.Filter{})
			claims, cerr := localBoard.ListClaims(fctx)
			if rerr == nil && cerr == nil && (len(entries) > 0 || len(claims) > 0) {
				if serr := s.store.SaveBoard(fctx, key.atespace, key.id, entries, claims); serr != nil {
					slog.Warn("persisting swarm board snapshot", "swarm_id", key.id, "error", serr)
				}
			}
			fcancel()
		}
		s.runMu.Lock()
		delete(s.activeBoards, key)
		s.runMu.Unlock()
	}
	defer func() {
		flushLocalBoard()
		_ = localBoard.Close()
	}()
	mirroredBoard := &eventMirrorBoard{
		local:   localBoard,
		service: s,
		key:     key,
		tracker: tracker,
	}

	verifyCmd := strings.TrimSpace(req.GetVerifyCmd())
	if verifyCmd == "" {
		if _, serr := os.Stat(filepath.Join(repoDir, "go.mod")); serr == nil {
			verifyCmd = "GOTOOLCHAIN=local go test ./..."
		}
	}

	wallBudget := time.Duration(req.GetWallBudgetSeconds()) * time.Second
	stragglerGrace := orchestrator.DefaultStragglerGrace
	if req.GetMode() == "smart" && req.StragglerGraceSeconds == nil {
		stragglerGrace = 0
	}
	if req.StragglerGraceSeconds != nil {
		stragglerGrace = time.Duration(req.GetStragglerGraceSeconds()) * time.Second
	}
	maxWall := resolveRequestMaxWall(req, s.defaultTimeout)

	maxRetries := 1
	if req.MaxRetries != nil {
		maxRetries = int(req.GetMaxRetries())
	}
	var withTWPtr *bool
	if req.WithTestWriter != nil {
		v := req.GetWithTestWriter()
		withTWPtr = &v
	}
	var withDualOracle *bool
	if req.WithDualTestOracle != nil {
		v := req.GetWithDualTestOracle()
		withDualOracle = &v
	}
	var withLiveOracleStream *bool
	if req.WithLiveOracleStream != nil {
		v := req.GetWithLiveOracleStream()
		withLiveOracleStream = &v
	}
	var withSAPtr *bool
	if req.WithSpecAuditor != nil {
		v := req.GetWithSpecAuditor()
		withSAPtr = &v
	}
	stopFirst := true
	if req.StopOnFirstPass != nil {
		stopFirst = req.GetStopOnFirstPass()
	}

	var tempPtr *float64
	if req.Temperature != nil {
		v := req.GetTemperature()
		tempPtr = &v
	}
	var tbPtr *int
	if req.ThinkingBudget != nil {
		v := int(req.GetThinkingBudget())
		tbPtr = &v
	}

	liveBoardURL := strings.TrimSpace(req.GetLiveBoardUrl())
	if liveBoardURL == "" {
		liveBoardURL = strings.TrimSpace(s.opts.LiveBoardPublicURL)
	}

	if req.GetMode() == "coordinator" {
		s.executeCoordinatorSwarm(coordExecParams{
			execCtx:         execCtx,
			key:             key,
			run:             run,
			req:             req,
			sw:              sw,
			repoDir:         repoDir,
			origSHA:         origSHA,
			headSHA:         headSHA,
			coordAgent:      coordAgent,
			coordModel:      coordModel,
			workerAgent:     workerAgent,
			workerModel:     workerModel,
			liveBoardURL:    liveBoardURL,
			maxWall:         maxWall,
			rawBackend:      rawBackend,
			trackedBackend:  trackedBackend,
			verifyRunner:    verifyRunner,
			mirroredBoard:   mirroredBoard,
			tracker:         tracker,
			res:             &res,
			finalDiff:       &finalDiff,
			budgetHit:       &budgetHit,
			budgetMsg:       &budgetMsg,
			flushLocalBoard: flushLocalBoard,
			persistFinal:    persistFinal,
		})
		return
	}

	orch, err := orchestrator.New(orchestrator.Config{
		RepoDir:              repoDir,
		Prompt:               req.GetPrompt(),
		Strategy:             orchestrator.Strategy(req.GetMode()),
		PreferTournament:     req.GetPreferTournament(),
		PreferFast:           req.GetPreferFast(),
		MultiPkgCollab:       multiPkgCollabPtr,
		Workers:              int(req.GetWorkers()),
		MaxRetries:           maxRetries,
		FastCheck:            shellArgv(req.GetFastCheck()),
		VerifyCmd:            shellArgv(verifyCmd),
		VerifyTimeout:        2 * time.Minute,
		VerifyRunner:         verifyRunner,
		MaxTokens:            req.GetBudgetTokens(),
		MaxCostUSD:           req.GetBudgetUsd(),
		MaxWallClock:         maxWall,
		WallBudget:           wallBudget,
		StragglerGrace:       stragglerGrace,
		WithTestWriter:       withTWPtr,
		WithDualTestOracle:   withDualOracle,
		WithLiveOracleStream: withLiveOracleStream,
		WithSpecAuditor:      withSAPtr,
		StopOnFirstPass:      &stopFirst,
		Rounds:               int(req.GetRounds()),
		AutoSingleThreshold:  int(req.GetAutoSingleThreshold()),
		MaxTurns:             int(req.GetMaxTurns()),
		AgentCoordinator:     coordAgent,
		AgentWorker:          workerAgent,
		AgentIntegrator:      integAgent,
		EscalationAgent:      strings.ToLower(strings.TrimSpace(req.GetEscalationAgent())),
		BuilderAgents:        builderAgents,
		ModelCoordinator:     coordModel,
		ModelWorker:          workerModel,
		ModelIntegrator:      integratorModel,
		ModelAuditor:         auditorModel,
		EscalationModel:      escalationModel,
		BuilderModels:        builderModels,
		Temperature:          tempPtr,
		ThinkingBudget:       tbPtr,
		ThinkingLevel:        strings.TrimSpace(req.GetThinkingLevel()),
		ThinkingLevelWorker:  strings.TrimSpace(req.GetThinkingLevelWorker()),
		Board:                mirroredBoard,
		SwarmID:              key.id,
		BoardRouter:          s.opts.BoardRouter,
		RetainBoard:          true,
		LiveBoardURL:         liveBoardURL,
		Backend:              trackedBackend,
	})
	if err != nil {
		persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, fmt.Sprintf("init orchestrator: %v", err))
		return
	}

	res = orch.Run(execCtx)
	flushLocalBoard()

	// Capture final unified diff relative to original starter baseline commit
	// (for continued swarms, this yields the cumulative diff: orig -> child).
	diffCtx, diffCancel := context.WithTimeout(context.Background(), 15*time.Second)
	targetSHA := res.BaseSHA
	if targetSHA == "" {
		targetSHA = headSHA
	}
	if targetSHA != "" && targetSHA != origSHA {
		if d, derr := gitDiffRange(diffCtx, repoDir, origSHA, targetSHA); derr == nil {
			finalDiff = d
		}
	}
	diffCancel()

	// Merge tracked token counts and USD cost with orchestrator result in case
	// a cancelled turn bypassed budget.AddWorkerResult.
	tTotal, tPrompt, tOut, tCached, tThought, tCost := tracker.snapshot()
	if tTotal > res.TokensUsed {
		res.TokensUsed = tTotal
		res.PromptTokens = tPrompt
		res.OutputTokens = tOut
		res.CachedTokens = tCached
		res.ThoughtTokens = tThought
	}
	if tCost > res.EstimatedCostUSD {
		res.EstimatedCostUSD = tCost
	}

	switch {
	case run.cancelled.Load():
		finalErr = "cancelled"
		persistFinal(v1alpha1.SwarmState_SWARM_STATE_CANCELLED, finalErr)
	case budgetHit.Load():
		if msg, ok := budgetMsg.Load().(string); ok && msg != "" {
			finalErr = msg
		} else {
			finalErr = fmt.Sprintf("token budget exceeded (%d/%d)", res.TokensUsed, req.GetBudgetTokens())
		}
		persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, finalErr)
	case res.Success:
		persistFinal(v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED, "")
	default:
		finalErr = res.Error
		if finalErr == "" {
			finalErr = "swarm did not succeed"
		}
		persistFinal(v1alpha1.SwarmState_SWARM_STATE_FAILED, finalErr)
	}
}

func (s *Service) defaultVerifyRunnerFactory(_ context.Context, swarmID string, req *v1alpha1.CreateSwarmRequest) (gate.VerifyRunner, func(context.Context) error, error) {
	mode := strings.ToLower(strings.TrimSpace(s.opts.SandboxVerifyMode))
	if mode == "" {
		mode = "auto"
	}
	useSandbox := false
	switch mode {
	case "false", "local", "off", "0":
		useSandbox = false
	case "true", "always", "sandbox", "1":
		useSandbox = true
	case "auto":
		if _, err := exec.LookPath("go"); err != nil {
			useSandbox = true
		}
	default:
		return nil, nil, fmt.Errorf("invalid sandbox verify mode %q (want auto, true, or false)", mode)
	}
	if !useSandbox {
		return nil, nil, nil
	}
	if s.opts.InProc == nil || s.opts.InProc.AgentClient == nil {
		// Fall back to local runner when no in-process AgentClient is wired.
		return nil, nil, nil
	}
	// The verifier session always runs agent="fast", so prefer the slim
	// AX_FAST_AGENT_IMAGE (pre-warmed /opt/go-cache) whenever configured.
	image := firstNonEmpty(s.opts.DefaultFastImage, strings.TrimSpace(req.GetImage()), s.opts.DefaultImage)
	fidelity := s.opts.DefaultFidelity
	if f := strings.TrimSpace(req.GetFidelity()); f != "" {
		if parsed, err := axbackend.ParseSnapshotFidelity(f); err == nil {
			fidelity = parsed
		}
	}
	// Verifier sessions run zero-egress (Gateway: "") by default so untrusted
	// candidate code evaluated during verification cannot exfiltrate hidden
	// tests or make external network calls.
	runner, err := NewSandboxVerifyRunner(SandboxVerifyConfig{
		AXClient:         s.opts.InProc.AXClient,
		AgentClient:      s.opts.InProc.AgentClient,
		Atespace:         defaultAtespace(req.GetAtespace()),
		SwarmID:          swarmID,
		Image:            image,
		WorkspaceName:    strings.TrimSpace(req.GetWorkspaceName()),
		Agent:            "fast",
		SnapshotFidelity: fidelity,
		TTLSeconds:       axbackend.ComputeSessionTTLSeconds(resolveRequestMaxWall(req, s.defaultTimeout)),
	})
	if err != nil {
		return nil, nil, err
	}
	return runner.Run, runner.Close, nil
}

func (s *Service) publishEvent(ctx context.Context, atespace, id string, ev *v1alpha1.SwarmEvent) (*v1alpha1.SwarmEvent, error) {
	saved, err := s.store.AppendEvent(ctx, atespace, id, ev)
	if err != nil {
		return nil, err
	}
	key := swarmKey{atespace: defaultAtespace(atespace), id: id}
	s.subMu.Lock()
	for _, sub := range s.subs[key] {
		cloned := proto.Clone(saved).(*v1alpha1.SwarmEvent)
		select {
		case sub.ch <- cloned:
		default:
			// Slow subscriber: drop oldest event so recent/terminal events always deliver.
			select {
			case <-sub.ch:
			default:
			}
			select {
			case sub.ch <- cloned:
			default:
			}
		}
	}
	s.subMu.Unlock()
	return saved, nil
}

func (s *Service) subscribe(key swarmKey) (uint64, <-chan *v1alpha1.SwarmEvent) {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	id := s.nextSub
	s.nextSub++
	sub := &eventSub{ch: make(chan *v1alpha1.SwarmEvent, eventSubBufferSize)}
	if s.subs[key] == nil {
		s.subs[key] = make(map[uint64]*eventSub)
	}
	s.subs[key][id] = sub
	return id, sub.ch
}

func (s *Service) unsubscribe(key swarmKey, id uint64) {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	if m := s.subs[key]; m != nil {
		delete(m, id)
		if len(m) == 0 {
			delete(s.subs, key)
		}
	}
}

type liveTokenTracker struct {
	service      *Service
	key          swarmKey
	swarm        *v1alpha1.Swarm
	budgetTokens int64
	budgetUSD    float64
	cancelBudget func(reason string)

	mu               sync.Mutex
	totalTokens      int64
	promptTokens     int64
	outputTokens     int64
	cachedTokens     int64
	thoughtTokens    int64
	estimatedCostUSD float64
	usdEventSent     bool
}

func (t *liveTokenTracker) currentTotal() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.totalTokens
}

func (t *liveTokenTracker) snapshot() (total, prompt, output, cached, thought int64, costUSD float64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.totalTokens, t.promptTokens, t.outputTokens, t.cachedTokens, t.thoughtTokens, t.estimatedCostUSD
}

func (t *liveTokenTracker) exceeded() (tokenOver bool, usdOver bool, reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.budgetTokens > 0 && t.totalTokens >= t.budgetTokens {
		return true, false, fmt.Sprintf("token budget exceeded (%d/%d)", t.totalTokens, t.budgetTokens)
	}
	if t.budgetUSD > 0 && t.estimatedCostUSD >= t.budgetUSD {
		return false, true, fmt.Sprintf("USD budget exceeded ($%.4f/$%.4f)", t.estimatedCostUSD, t.budgetUSD)
	}
	return false, false, ""
}

func (t *liveTokenTracker) record(model, agent string, wres orchestrator.WorkerResult) (total int64, turnCost float64, tokenOver bool, emitUSDEvent bool, reason string) {
	turnCost = orchestrator.EstimateWorkerResultCostUSD(orchestrator.CostModelHint(model, agent), wres)
	t.mu.Lock()
	if wres.Tokens > 0 {
		t.totalTokens += wres.Tokens
	}
	if wres.PromptTokens > 0 {
		t.promptTokens += wres.PromptTokens
	}
	if wres.OutputTokens > 0 {
		t.outputTokens += wres.OutputTokens
	}
	if wres.CachedTokens > 0 {
		t.cachedTokens += wres.CachedTokens
	}
	if wres.ThoughtTokens > 0 {
		t.thoughtTokens += wres.ThoughtTokens
	}
	if turnCost > 0 {
		t.estimatedCostUSD += turnCost
	}
	total = t.totalTokens
	prompt := t.promptTokens
	output := t.outputTokens
	cached := t.cachedTokens
	thought := t.thoughtTokens
	cost := t.estimatedCostUSD
	if t.budgetTokens > 0 && total >= t.budgetTokens {
		tokenOver = true
		reason = fmt.Sprintf("token budget exceeded (%d/%d)", total, t.budgetTokens)
	} else if t.budgetUSD > 0 && cost >= t.budgetUSD && !t.usdEventSent {
		t.usdEventSent = true
		emitUSDEvent = true
		reason = fmt.Sprintf("USD budget exceeded ($%.4f/$%.4f)", cost, t.budgetUSD)
	}
	t.swarm.TotalTokens = total
	t.swarm.PromptTokens = prompt
	t.swarm.OutputTokens = output
	t.swarm.CachedTokens = cached
	t.swarm.ThoughtTokens = thought
	t.swarm.NonCachedTokens = max(total-cached, 0)
	t.swarm.EstimatedCostUsd = cost
	snap := proto.Clone(t.swarm).(*v1alpha1.Swarm)
	t.mu.Unlock()

	uctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_ = t.service.store.UpdateSwarm(uctx, snap, nil)
	cancel()
	return total, turnCost, tokenOver, emitUSDEvent, reason
}

type trackingWorkerBackend struct {
	inner   orchestrator.WorkerBackend
	tracker *liveTokenTracker
}

func (b *trackingWorkerBackend) RunWorker(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
	if tokenOver, usdOver, reason := b.tracker.exceeded(); tokenOver || usdOver {
		if tokenOver {
			b.tracker.cancelBudget(reason)
		}
		return orchestrator.WorkerResult{Error: reason}, errors.New(reason)
	}

	evCtx := context.WithoutCancel(ctx)
	startParts := []string{fmt.Sprintf("role=%s", task.Role)}
	if a := strings.TrimSpace(task.Agent); a != "" {
		startParts = append(startParts, "agent="+a)
	}
	if m := strings.TrimSpace(task.Model); m != "" {
		startParts = append(startParts, "model="+m)
	}
	startParts = append(startParts, fmt.Sprintf("attempt=%d", task.Attempt))
	_, _ = b.tracker.service.publishEvent(evCtx, b.tracker.key.atespace, b.tracker.key.id, &v1alpha1.SwarmEvent{
		Kind:       "worker",
		WorkerId:   task.WorkerID,
		Message:    fmt.Sprintf("started (%s)", strings.Join(startParts, " ")),
		State:      v1alpha1.SwarmState_SWARM_STATE_RUNNING,
		TokensUsed: b.tracker.currentTotal(),
	})

	wres, err := b.inner.RunWorker(ctx, task)
	total, turnCost, tokenOver, emitUSDEvent, reason := b.tracker.record(task.Model, task.Agent, wres)

	costTag := ""
	if turnCost > 0 {
		costTag = fmt.Sprintf(" cost=$%.4f", turnCost)
	}
	msg := fmt.Sprintf("finished (role=%s tokens=%d%s)", task.Role, wres.Tokens, costTag)
	if err != nil {
		if wres.Partial && strings.TrimSpace(wres.Patch) != "" {
			msg = fmt.Sprintf("partial (role=%s tokens=%d%s salvaged=true patch_bytes=%d): %v", task.Role, wres.Tokens, costTag, len(wres.Patch), err)
		} else {
			msg = fmt.Sprintf("failed (role=%s tokens=%d%s): %v", task.Role, wres.Tokens, costTag, err)
		}
	} else if s := strings.TrimSpace(wres.Summary); s != "" {
		if len(s) > 200 {
			s = s[:200] + "..."
		}
		msg += ": " + s
	}
	_, _ = b.tracker.service.publishEvent(evCtx, b.tracker.key.atespace, b.tracker.key.id, &v1alpha1.SwarmEvent{
		Kind:       "worker",
		WorkerId:   task.WorkerID,
		Message:    msg,
		State:      v1alpha1.SwarmState_SWARM_STATE_RUNNING,
		TokensUsed: total,
	})
	if tokenOver || emitUSDEvent {
		_, _ = b.tracker.service.publishEvent(evCtx, b.tracker.key.atespace, b.tracker.key.id, &v1alpha1.SwarmEvent{
			Kind:       "budget",
			WorkerId:   "orchestrator",
			Message:    reason,
			State:      v1alpha1.SwarmState_SWARM_STATE_RUNNING,
			TokensUsed: total,
		})
		if tokenOver {
			b.tracker.cancelBudget(reason)
		}
	}
	return wres, err
}

// eventMirrorBoard wraps a local board.Store and synchronously mirrors every
// Post into SwarmService's persistent event stream and live subscribers.
type eventMirrorBoard struct {
	local   board.Store
	service *Service
	key     swarmKey
	tracker *liveTokenTracker
}

func (m *eventMirrorBoard) Post(ctx context.Context, entry board.Entry) (board.Entry, error) {
	saved, err := m.local.Post(ctx, entry)
	if err != nil {
		return saved, err
	}
	msg := saved.Body
	if saved.Kind == board.KindArtifact && saved.Metadata != nil {
		if oracleFile := strings.TrimSpace(saved.Metadata["oracle_file"]); oracleFile != "" {
			if sha := shortSHA(strings.TrimSpace(saved.Metadata["oracle_sha256"])); sha != "" {
				msg = fmt.Sprintf("published live oracle %s (%d bytes, sha256=%s)", oracleFile, len(saved.Body), sha)
			} else {
				msg = fmt.Sprintf("published live oracle %s (%d bytes)", oracleFile, len(saved.Body))
			}
		}
	}
	_, _ = m.service.publishEvent(context.WithoutCancel(ctx), m.key.atespace, m.key.id, &v1alpha1.SwarmEvent{
		Kind:       string(saved.Kind),
		WorkerId:   saved.From,
		Message:    msg,
		State:      v1alpha1.SwarmState_SWARM_STATE_RUNNING,
		TokensUsed: m.tracker.currentTotal(),
	})
	return saved, nil
}

func (m *eventMirrorBoard) Read(ctx context.Context, sinceSeq int64, filter board.Filter) ([]board.Entry, error) {
	return m.local.Read(ctx, sinceSeq, filter)
}

func (m *eventMirrorBoard) Subscribe(ctx context.Context, target string) (<-chan board.Entry, error) {
	return m.local.Subscribe(ctx, target)
}

func (m *eventMirrorBoard) Claim(ctx context.Context, worker string, paths []string, ttl time.Duration) ([]board.Claim, error) {
	return m.local.Claim(ctx, worker, paths, ttl)
}

func (m *eventMirrorBoard) Release(ctx context.Context, worker string, paths []string) error {
	return m.local.Release(ctx, worker, paths)
}

func (m *eventMirrorBoard) Renew(ctx context.Context, worker string, paths []string, ttl time.Duration) ([]board.Claim, error) {
	return m.local.Renew(ctx, worker, paths, ttl)
}

func (m *eventMirrorBoard) ListClaims(ctx context.Context) ([]board.Claim, error) {
	return m.local.ListClaims(ctx)
}

func (m *eventMirrorBoard) Close() error {
	return m.local.Close()
}

const (
	continuationMarker          = "\n\n<!-- AX_SWARM_CONTINUATION -->\n"
	maxContinuationFindings     = 10
	maxContinuationFindingChars = 300
	maxContinuationBoardBytes   = 3072
)

func validateContinueSwarmRequest(req *v1alpha1.ContinueSwarmRequest) error {
	if strings.TrimSpace(req.GetParentSwarmId()) == "" {
		return errors.New("parent_swarm_id is required")
	}
	if id := strings.TrimSpace(req.GetId()); id != "" && !validSwarmIDRe.MatchString(id) {
		return fmt.Errorf("invalid id %q", id)
	}
	if rawMode := strings.TrimSpace(req.GetMode()); rawMode != "" {
		switch normalizeMode(rawMode) {
		case "auto", "smart", "collab", "speculative", "tournament", "coordinator", "single":
		default:
			return fmt.Errorf("unsupported mode %q (want auto, smart, collab, speculative, tournament, coordinator, or single)", req.GetMode())
		}
	}
	if ea := strings.ToLower(strings.TrimSpace(req.GetEscalationAgent())); ea != "" {
		switch ea {
		case "fast", "agy", "claude", "codex":
		default:
			return fmt.Errorf("unsupported escalation_agent %q (want fast, agy, claude, or codex)", req.GetEscalationAgent())
		}
	}
	if req.GetWorkers() < 0 {
		return errors.New("workers must be non-negative")
	}
	if req.GetRounds() < 0 {
		return errors.New("rounds must be non-negative")
	}
	if req.GetBudgetTokens() < 0 {
		return errors.New("budget_tokens must be non-negative")
	}
	if bUSD := req.GetBudgetUsd(); math.IsNaN(bUSD) || math.IsInf(bUSD, 0) || bUSD < 0 {
		return errors.New("budget_usd must be a finite non-negative number")
	}
	if req.GetWallBudgetSeconds() < 0 {
		return errors.New("wall_budget_seconds must be non-negative")
	}
	if req.GetTimeoutSeconds() < 0 {
		return errors.New("timeout_seconds must be non-negative")
	}
	return nil
}

func buildContinuationRequest(
	atespace string,
	parent *v1alpha1.Swarm,
	parentReq *v1alpha1.CreateSwarmRequest,
	parentDiff string,
	boardEntries []board.Entry,
	contReq *v1alpha1.ContinueSwarmRequest,
) *v1alpha1.CreateSwarmRequest {
	var child *v1alpha1.CreateSwarmRequest
	if parentReq != nil {
		child = proto.Clone(parentReq).(*v1alpha1.CreateSwarmRequest)
	} else {
		child = &v1alpha1.CreateSwarmRequest{
			Prompt:            parent.GetPrompt(),
			Mode:              parent.GetMode(),
			Workers:           parent.GetWorkers(),
			Gateway:           parent.GetGateway(),
			WorkspaceName:     parent.GetWorkspaceName(),
			BudgetTokens:      parent.GetBudgetTokens(),
			BudgetUsd:         parent.GetBudgetUsd(),
			WallBudgetSeconds: parent.GetWallBudgetSeconds(),
			GitRepo:           parent.GetGitRepo(),
			GitRef:            parent.GetGitRef(),
			GitSubdir:         parent.GetGitSubdir(),
		}
	}

	child.Atespace = atespace
	child.Id = strings.TrimSpace(contReq.GetId())

	if rawMode := strings.TrimSpace(contReq.GetMode()); rawMode != "" {
		newMode := normalizeMode(rawMode)
		if newMode != normalizeMode(child.GetMode()) && contReq.GetWorkers() == 0 {
			child.Workers = 0
		}
		child.Mode = newMode
	}
	if contReq.GetWorkers() > 0 {
		child.Workers = contReq.GetWorkers()
	}
	if contReq.GetRounds() > 0 {
		child.Rounds = contReq.GetRounds()
	}
	if m := strings.TrimSpace(contReq.GetModel()); m != "" {
		child.Model = m
		child.ModelCoordinator = ""
		child.ModelWorker = ""
		child.ModelIntegrator = ""
		child.BuilderModels = nil
	}
	if ma := strings.TrimSpace(contReq.GetModelAuditor()); ma != "" {
		child.ModelAuditor = ma
	}
	if em := strings.TrimSpace(contReq.GetEscalationModel()); em != "" {
		child.EscalationModel = em
	}
	if ea := strings.TrimSpace(contReq.GetEscalationAgent()); ea != "" {
		child.EscalationAgent = ea
	}
	if contReq.GetBudgetTokens() > 0 {
		child.BudgetTokens = contReq.GetBudgetTokens()
	}
	if contReq.GetBudgetUsd() > 0 {
		child.BudgetUsd = contReq.GetBudgetUsd()
	}
	if contReq.GetWallBudgetSeconds() > 0 {
		child.WallBudgetSeconds = contReq.GetWallBudgetSeconds()
	}
	if contReq.GetTimeoutSeconds() > 0 {
		child.TimeoutSeconds = contReq.GetTimeoutSeconds()
	}
	if vc := strings.TrimSpace(contReq.GetVerifyCmd()); vc != "" {
		child.VerifyCmd = vc
	}

	basePrompt := child.GetPrompt()
	if strings.TrimSpace(basePrompt) == "" {
		basePrompt = parent.GetPrompt()
	}
	child.Prompt = buildContinuationPrompt(basePrompt, parent, parentDiff, boardEntries, contReq.GetPrompt())
	return child
}

func stripPriorContinuation(prompt string) string {
	if idx := strings.Index(prompt, continuationMarker); idx != -1 {
		return strings.TrimSpace(prompt[:idx])
	}
	return strings.TrimSpace(prompt)
}

func buildContinuationPrompt(parentPrompt string, parent *v1alpha1.Swarm, parentDiff string, entries []board.Entry, followUp string) string {
	var sb strings.Builder
	base := stripPriorContinuation(parentPrompt)
	if base != "" {
		sb.WriteString(base)
	}
	sb.WriteString(continuationMarker)
	fmt.Fprintf(&sb, "## Continuation Context (from parent swarm %s)\n", parent.GetId())

	stateStr := strings.ToLower(strings.TrimPrefix(parent.GetState().String(), "SWARM_STATE_"))
	strat := parent.GetResolvedStrategy()
	if strat == "" {
		strat = parent.GetMode()
	}
	fmt.Fprintf(&sb, "- Parent status: state=%s strategy=%s best_score=%.4f", stateStr, strat, parent.GetBestScore())
	if bw := strings.TrimSpace(parent.GetBestWorker()); bw != "" {
		fmt.Fprintf(&sb, " best_worker=%s", bw)
	}
	sb.WriteByte('\n')
	if errMsg := strings.TrimSpace(parent.GetError()); errMsg != "" {
		if len(errMsg) > 500 {
			errMsg = errMsg[:500] + "..."
		}
		fmt.Fprintf(&sb, "- Parent error: %s\n", errMsg)
	}
	if strings.TrimSpace(parentDiff) != "" {
		changed := extractDiffFiles(parentDiff)
		if len(changed) > 0 {
			fmt.Fprintf(&sb, "- Applied parent diff (%d bytes) already committed in /workspace modifying: %s. Build directly on top of these changes rather than starting from scratch.\n", len(parentDiff), strings.Join(changed, ", "))
		} else {
			fmt.Fprintf(&sb, "- Applied parent diff (%d bytes) already committed in /workspace. Build directly on top of these changes rather than starting from scratch.\n", len(parentDiff))
		}
	} else {
		sb.WriteString("- Parent produced no committed diff; /workspace starts from the original baseline.\n")
	}

	if findings := formatParentBoardFindings(entries); findings != "" {
		sb.WriteString("\n### Key Findings From Parent Board\n")
		sb.WriteString(findings)
		sb.WriteByte('\n')
	}

	sb.WriteString("\n### Follow-up Instructions\n")
	if fu := strings.TrimSpace(followUp); fu != "" {
		sb.WriteString(fu)
	} else {
		sb.WriteString("Continue from the parent swarm's applied changes in /workspace. Resolve any remaining test failures, edge cases, or spec gaps noted above and verify all tests pass.")
	}
	return sb.String()
}

func formatParentBoardFindings(entries []board.Entry) string {
	if len(entries) == 0 {
		return ""
	}
	type item struct {
		from string
		body string
	}
	var filtered []item
	seen := make(map[string]bool)
	for _, e := range entries {
		if e.Kind == board.KindArtifact && e.Metadata != nil && strings.TrimSpace(e.Metadata["oracle_file"]) != "" {
			continue
		}
		body := strings.TrimSpace(e.Body)
		if body == "" {
			continue
		}
		// Collapse multiline bodies to single concise bullet lines.
		body = strings.Join(strings.Fields(body), " ")
		if len(body) > maxContinuationFindingChars {
			body = body[:maxContinuationFindingChars] + "..."
		}
		key := e.From + "|" + body
		if seen[key] {
			continue
		}
		seen[key] = true
		filtered = append(filtered, item{from: e.From, body: body})
	}
	if len(filtered) == 0 {
		return ""
	}
	if len(filtered) > maxContinuationFindings {
		filtered = filtered[len(filtered)-maxContinuationFindings:]
	}
	var sb strings.Builder
	for _, it := range filtered {
		from := strings.TrimSpace(it.from)
		if from == "" {
			from = "board"
		}
		line := fmt.Sprintf("- [%s] %s\n", from, it.body)
		if sb.Len()+len(line) > maxContinuationBoardBytes {
			break
		}
		sb.WriteString(line)
	}
	return strings.TrimRight(sb.String(), "\n")
}

func extractDiffFiles(diff string) []string {
	seen := make(map[string]bool)
	var files []string
	for _, line := range strings.Split(diff, "\n") {
		rest, ok := strings.CutPrefix(line, "diff --git ")
		if !ok {
			continue
		}
		parts := strings.Fields(rest)
		if len(parts) < 2 {
			continue
		}
		p := strings.TrimPrefix(parts[1], "b/")
		if p == "" || seen[p] {
			continue
		}
		seen[p] = true
		files = append(files, p)
	}
	sort.Strings(files)
	return files
}

func applyParentDiffCommit(ctx context.Context, repoDir, parentID, diff string) (string, error) {
	if !strings.HasSuffix(diff, "\n") {
		diff += "\n"
	}
	applyCmd := exec.CommandContext(ctx, "git", "apply", "--whitespace=nowarn", "-")
	applyCmd.Dir = repoDir
	applyCmd.Stdin = strings.NewReader(diff)
	if out, err := applyCmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("git apply: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	for _, args := range [][]string{
		{"add", "-A"},
		{"commit", "--allow-empty", "-m", fmt.Sprintf("swarm(continue): baseline from parent %s", parentID)},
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

func validateCreateSwarmRequest(req *v1alpha1.CreateSwarmRequest) error {
	if strings.TrimSpace(req.GetPrompt()) == "" {
		return errors.New("prompt is required")
	}
	if id := strings.TrimSpace(req.GetId()); id != "" && !validSwarmIDRe.MatchString(id) {
		return fmt.Errorf("invalid id %q", id)
	}
	mode := normalizeMode(req.GetMode())
	switch mode {
	case "auto", "smart", "collab", "speculative", "tournament", "coordinator", "single":
	default:
		return fmt.Errorf("unsupported mode %q (want auto, smart, collab, speculative, tournament, coordinator, or single)", req.GetMode())
	}
	for name, val := range map[string]string{
		"agent":             req.GetAgent(),
		"agent_coordinator": req.GetAgentCoordinator(),
		"agent_worker":      req.GetAgentWorker(),
		"agent_integrator":  req.GetAgentIntegrator(),
		"escalation_agent":  req.GetEscalationAgent(),
	} {
		v := strings.ToLower(strings.TrimSpace(val))
		if v == "" {
			continue
		}
		switch v {
		case "fast", "agy", "claude", "codex":
		default:
			return fmt.Errorf("unsupported %s %q (want fast, agy, claude, or codex)", name, val)
		}
	}
	for i, val := range req.GetBuilderAgents() {
		v := strings.ToLower(strings.TrimSpace(val))
		switch v {
		case "fast", "agy", "claude", "codex":
		default:
			return fmt.Errorf("unsupported builder_agents[%d] %q (want fast, agy, claude, or codex)", i, val)
		}
	}
	if req.GetWorkers() < 0 {
		return errors.New("workers must be non-negative")
	}
	if req.GetRounds() < 0 {
		return errors.New("rounds must be non-negative")
	}
	if req.GetBudgetTokens() < 0 {
		return errors.New("budget_tokens must be non-negative")
	}
	if bUSD := req.GetBudgetUsd(); math.IsNaN(bUSD) || math.IsInf(bUSD, 0) || bUSD < 0 {
		return errors.New("budget_usd must be a finite non-negative number")
	}
	if req.GetWallBudgetSeconds() < 0 {
		return errors.New("wall_budget_seconds must be non-negative")
	}
	if req.GetTimeoutSeconds() < 0 {
		return errors.New("timeout_seconds must be non-negative")
	}
	if req.GetMaxTurns() < 0 {
		return errors.New("max_turns must be non-negative")
	}
	if req.StragglerGraceSeconds != nil && req.GetStragglerGraceSeconds() < 0 {
		return errors.New("straggler_grace_seconds must be non-negative")
	}
	if req.MaxRetries != nil && req.GetMaxRetries() < 0 {
		return errors.New("max_retries must be non-negative")
	}
	gitRepo := strings.TrimSpace(req.GetGitRepo())
	gitRef := strings.TrimSpace(req.GetGitRef())
	gitSubdir := strings.TrimSpace(req.GetGitSubdir())
	if gitRepo != "" {
		if err := validateGitRepoURL(gitRepo); err != nil {
			return fmt.Errorf("invalid git_repo: %w", err)
		}
	}
	if gitRef != "" {
		if gitRepo == "" {
			return errors.New("git_ref requires git_repo")
		}
		if err := validateGitRef(gitRef); err != nil {
			return fmt.Errorf("invalid git_ref: %w", err)
		}
	}
	if gitSubdir != "" {
		if gitRepo == "" {
			return errors.New("git_subdir requires git_repo")
		}
		if containsShellMetachars(gitSubdir) {
			return errors.New("invalid git_subdir: contains disallowed characters")
		}
		if _, err := cleanRelativeFilePath(gitSubdir); err != nil {
			return fmt.Errorf("invalid git_subdir %q: %w", gitSubdir, err)
		}
	}
	for _, f := range req.GetFiles() {
		if _, err := cleanRelativeFilePath(f.GetPath()); err != nil {
			return fmt.Errorf("invalid file path %q: %w", f.GetPath(), err)
		}
	}
	return nil
}

const shellMetachars = ";|&`$()<>\\'\"*?!\n\r\t\x00"

func containsShellMetachars(s string) bool {
	return strings.ContainsAny(s, shellMetachars)
}

func validateGitRepoURL(raw string) error {
	if raw == "" {
		return errors.New("url is empty")
	}
	if strings.HasPrefix(raw, "-") {
		return errors.New("url must not start with '-'")
	}
	if strings.ContainsAny(raw, " \t\n\r") || containsShellMetachars(raw) {
		return errors.New("url contains whitespace or shell metacharacters")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		if strings.TrimSpace(u.Host) == "" {
			return errors.New("https url requires a host")
		}
	case "file":
		if strings.TrimSpace(u.Path) == "" {
			return errors.New("file url requires a path")
		}
		if strings.Contains(u.Path, "..") {
			return errors.New("file url must not contain '..'")
		}
	default:
		return fmt.Errorf("unsupported scheme %q (want https:// or file://)", u.Scheme)
	}
	return nil
}

func validateGitRef(ref string) error {
	if ref == "" {
		return nil
	}
	if strings.HasPrefix(ref, "-") || strings.HasPrefix(ref, "/") || strings.HasSuffix(ref, "/") || strings.HasSuffix(ref, ".lock") {
		return fmt.Errorf("disallowed ref format %q", ref)
	}
	if strings.Contains(ref, "..") || strings.Contains(ref, "@{") || strings.Contains(ref, "//") {
		return fmt.Errorf("disallowed ref sequence in %q", ref)
	}
	if containsShellMetachars(ref) || !validGitRefRe.MatchString(ref) {
		return fmt.Errorf("ref %q contains disallowed characters", ref)
	}
	return nil
}

func cloneGitRepoInto(ctx context.Context, repoDir, gitRepo, gitRef, gitSubdir string) (string, error) {
	cloneDir := repoDir
	if gitSubdir != "" {
		cloneDir = repoDir + ".clone"
		if err := os.RemoveAll(cloneDir); err != nil {
			return "", fmt.Errorf("reset clone dir: %w", err)
		}
		defer func() { _ = os.RemoveAll(cloneDir) }()
	} else {
		if err := os.RemoveAll(cloneDir); err != nil {
			return "", fmt.Errorf("reset repo dir: %w", err)
		}
	}

	safeGitArgs := []string{"-c", "protocol.ext.allow=never", "-c", "core.hooksPath=/dev/null"}
	runGit := func(dir string, args ...string) (string, error) {
		fullArgs := append(append([]string(nil), safeGitArgs...), args...)
		cmd := exec.CommandContext(ctx, "git", fullArgs...)
		if dir != "" {
			cmd.Dir = dir
		}
		cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_ASKPASS=true")
		out, err := cmd.CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}

	if gitRef == "" {
		if out, err := runGit("", "clone", "--depth", "1", "--", gitRepo, cloneDir); err != nil {
			return "", fmt.Errorf("git clone %s: %v (%s)", gitRepo, err, out)
		}
	} else {
		// Fast path: shallow clone directly at branch or tag.
		if _, err := runGit("", "clone", "--depth", "1", "--branch", gitRef, "--", gitRepo, cloneDir); err != nil {
			// Fallback for commit SHAs or non-branch refs: clone default branch,
			// then fetch and checkout the requested ref.
			_ = os.RemoveAll(cloneDir)
			if out, cerr := runGit("", "clone", "--depth", "1", "--", gitRepo, cloneDir); cerr != nil {
				return "", fmt.Errorf("git clone %s: %v (%s)", gitRepo, cerr, out)
			}
			checkedOut := false
			if _, ferr := runGit(cloneDir, "fetch", "--depth", "1", "origin", "--", gitRef); ferr == nil {
				if _, coErr := runGit(cloneDir, "checkout", "-B", "ax-swarm-base", "FETCH_HEAD"); coErr == nil {
					checkedOut = true
				}
			}
			if !checkedOut {
				if _, coErr := runGit(cloneDir, "checkout", "-B", "ax-swarm-base", gitRef); coErr == nil {
					checkedOut = true
				}
			}
			if !checkedOut {
				_, _ = runGit(cloneDir, "fetch", "--unshallow")
				_, _ = runGit(cloneDir, "fetch", "origin")
				if out, coErr := runGit(cloneDir, "checkout", "-B", "ax-swarm-base", gitRef); coErr != nil {
					return "", fmt.Errorf("git checkout ref %q: %v (%s)", gitRef, coErr, out)
				}
			}
		}
	}

	if gitSubdir != "" {
		cleanSub, err := cleanRelativeFilePath(gitSubdir)
		if err != nil {
			return "", fmt.Errorf("invalid git_subdir: %w", err)
		}
		srcDir := filepath.Join(cloneDir, cleanSub)
		info, err := os.Stat(srcDir)
		if err != nil || !info.IsDir() {
			return "", fmt.Errorf("git_subdir %q not found in cloned repo", gitSubdir)
		}
		realClone, err := filepath.EvalSymlinks(cloneDir)
		if err != nil {
			return "", fmt.Errorf("resolve clone dir: %w", err)
		}
		realSrc, err := filepath.EvalSymlinks(srcDir)
		if err != nil {
			return "", fmt.Errorf("resolve git_subdir: %w", err)
		}
		if realSrc != realClone && !strings.HasPrefix(realSrc, realClone+string(filepath.Separator)) {
			return "", fmt.Errorf("git_subdir %q escapes repository root via symlink", gitSubdir)
		}
		if err := copySubdirTree(realSrc, repoDir); err != nil {
			return "", fmt.Errorf("extract git_subdir %q: %w", gitSubdir, err)
		}
		return initGitBaseline(ctx, repoDir)
	}

	// Ensure HEAD is on a local branch with author identity configured for gate commits.
	if out, err := runGit(repoDir, "checkout", "-B", "ax-swarm-base"); err != nil {
		return "", fmt.Errorf("git checkout base branch: %v (%s)", err, out)
	}
	if out, err := runGit(repoDir, "config", "user.name", "ax-swarm"); err != nil {
		return "", fmt.Errorf("git config user.name: %v (%s)", err, out)
	}
	if out, err := runGit(repoDir, "config", "user.email", "ax-swarm@local"); err != nil {
		return "", fmt.Errorf("git config user.email: %v (%s)", err, out)
	}
	sha, err := runGit(repoDir, "rev-parse", "HEAD")
	if err != nil {
		return "", fmt.Errorf("git rev-parse HEAD: %v (%s)", err, sha)
	}
	return sha, nil
}

func copySubdirTree(srcRoot, dstRoot string) error {
	return filepath.WalkDir(srcRoot, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if p == srcRoot {
			return nil
		}
		if d.IsDir() && d.Name() == ".git" {
			return filepath.SkipDir
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		rel, err := filepath.Rel(srcRoot, p)
		if err != nil {
			return err
		}
		dst := filepath.Join(dstRoot, rel)
		if d.IsDir() {
			return os.MkdirAll(dst, 0o755)
		}
		if !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		return os.WriteFile(dst, data, info.Mode().Perm())
	})
}

func shortSHA(sha string) string {
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}

func cleanRelativeFilePath(p string) (string, error) {
	if strings.TrimSpace(p) == "" {
		return "", errors.New("path is empty")
	}
	if strings.ContainsRune(p, '\x00') {
		return "", errors.New("path contains NUL byte")
	}
	slashed := strings.ReplaceAll(p, "\\", "/")
	if strings.HasPrefix(slashed, "/") || filepath.IsAbs(p) {
		return "", errors.New("path must be relative")
	}
	cleaned := filepath.Clean(filepath.FromSlash(slashed))
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
		return "", errors.New("path escapes repository root")
	}
	slashClean := filepath.ToSlash(cleaned)
	if slashClean == ".git" || strings.HasPrefix(slashClean, ".git/") {
		return "", errors.New("path must not target .git")
	}
	return cleaned, nil
}

func materializeFiles(repoDir string, files []*v1alpha1.File) error {
	for _, f := range files {
		rel, err := cleanRelativeFilePath(f.GetPath())
		if err != nil {
			return err
		}
		dst := filepath.Join(repoDir, rel)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return fmt.Errorf("mkdir for %s: %w", rel, err)
		}
		if err := os.WriteFile(dst, []byte(f.GetContent()), 0o644); err != nil {
			return fmt.Errorf("write %s: %w", rel, err)
		}
	}
	return nil
}

func initGitBaseline(ctx context.Context, dir string) (string, error) {
	steps := [][]string{
		{"init", "-b", "main"},
		{"config", "user.name", "ax-swarm"},
		{"config", "user.email", "ax-swarm@local"},
		{"add", "-A"},
		{"commit", "--allow-empty", "-m", "baseline"},
	}
	for _, args := range steps {
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			return "", fmt.Errorf("git %v: %v (%s)", args, err, strings.TrimSpace(string(out)))
		}
	}
	out, err := exec.CommandContext(ctx, "git", "-C", dir, "rev-parse", "HEAD").Output()
	if err != nil {
		return "", fmt.Errorf("git rev-parse HEAD: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

func gitDiffRange(ctx context.Context, dir, fromSHA, toSHA string) (string, error) {
	out, err := exec.CommandContext(ctx, "git", "-C", dir, "diff", fromSHA, toSHA).Output()
	if err != nil {
		return "", err
	}
	return string(out), nil
}

func normalizeMode(mode string) string {
	m := strings.ToLower(strings.TrimSpace(mode))
	if m == "" {
		return "auto"
	}
	if m == "agent-coord" {
		return "coordinator"
	}
	return m
}

func isTerminalState(st v1alpha1.SwarmState) bool {
	switch st {
	case v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED,
		v1alpha1.SwarmState_SWARM_STATE_FAILED,
		v1alpha1.SwarmState_SWARM_STATE_CANCELLED:
		return true
	default:
		return false
	}
}

func shellArgv(cmd string) []string {
	if strings.TrimSpace(cmd) == "" {
		return nil
	}
	return []string{"bash", "-c", cmd}
}

func resolveRequestMaxWall(req *v1alpha1.CreateSwarmRequest, fallback time.Duration) time.Duration {
	if fallback <= 0 {
		fallback = defaultSwarmTimeout
	}
	if req == nil {
		return fallback
	}
	if ts := time.Duration(req.GetTimeoutSeconds()) * time.Second; ts > 0 {
		return ts
	}
	if wb := time.Duration(req.GetWallBudgetSeconds()) * time.Second; wb > 0 {
		return wb
	}
	return fallback
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func cleanStringList(items []string, lower bool) []string {
	var out []string
	for _, item := range items {
		v := strings.TrimSpace(item)
		if v == "" {
			continue
		}
		if lower {
			v = strings.ToLower(v)
		}
		out = append(out, v)
	}
	return out
}

func sanitizeDirName(id string) string {
	var sb strings.Builder
	for _, r := range id {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			sb.WriteRune(r)
		} else {
			sb.WriteByte('_')
		}
	}
	if sb.Len() == 0 {
		return "swarm"
	}
	return sb.String()
}

type swarmPageCursor struct {
	Atespace string              `json:"a"`
	State    v1alpha1.SwarmState `json:"s,omitempty"`
	Offset   int                 `json:"o"`
}

func encodePageToken(atespace string, st v1alpha1.SwarmState, offset int) string {
	raw, _ := json.Marshal(swarmPageCursor{Atespace: atespace, State: st, Offset: offset})
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodePageToken(atespace string, st v1alpha1.SwarmState, token string) (int, error) {
	if token == "" {
		return 0, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return 0, errors.New("invalid page_token")
	}
	var cur swarmPageCursor
	if err := json.Unmarshal(raw, &cur); err != nil {
		return 0, errors.New("invalid page_token")
	}
	if cur.Atespace != atespace || cur.State != st || cur.Offset < 0 {
		return 0, errors.New("page_token does not match request filters")
	}
	return cur.Offset, nil
}
