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

// Package defaultagent serves ax.v1alpha1.AgentService by running uniharness in
// a per-session AX Task (session-<uuid>).
package defaultagent

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/guest"
	"github.com/google/ax/internal/lock"
	"github.com/google/ax/internal/metadata"
	"github.com/google/ax/internal/model"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/uniharness/session"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// uniharnessBinary is the ax-server binary path inside Dockerfile.uniharness.
	uniharnessBinary = "/usr/local/bin/ax-server"
	// sessionTaskPrefix prefixes every per-session Task name.
	sessionTaskPrefix = "session-"
	// defaultAgentName is the harness used when CreateSessionRequest.agent is empty.
	defaultAgentName = "agy"
	// defaultStartupTimeout bounds how long SendEvents waits for uniharness inside a
	// newly resumed Task to begin accepting AgentService RPCs.
	defaultStartupTimeout = 15 * time.Second
	// defaultEventPollInterval is how often StreamEvents polls the store as a
	// fallback for updates written by another ax-server replica (local writes
	// wake subscribers immediately via in-process pubsub).
	defaultEventPollInterval = 5 * time.Second
	// defaultReapInterval is how often the background reaper checks for expired
	// sessions whose ttl_seconds deadline has elapsed.
	defaultReapInterval = 30 * time.Second
)

type agentProfile struct {
	name        string
	envVar      string
	gatewayName string
	hostname    string
	header      string
	prefix      string
	secretName  string
	secretKey   string
}

var supportedAgents = map[string]agentProfile{
	"agy": {
		name:        "agy",
		envVar:      "GEMINI_API_KEY",
		gatewayName: "uniharness-gemini",
		hostname:    "generativelanguage.googleapis.com",
		header:      "x-goog-api-key",
		secretName:  model.DefaultSecretName,
		secretKey:   model.DefaultSecretKey,
	},
	"claude": {
		name:        "claude",
		envVar:      "ANTHROPIC_API_KEY",
		gatewayName: "uniharness-anthropic",
		hostname:    "api.anthropic.com",
		header:      "x-api-key",
		secretName:  "anthropic-api-secret",
		secretKey:   "ANTHROPIC_API_KEY",
	},
	"codex": {
		name:        "codex",
		envVar:      "OPENAI_API_KEY",
		gatewayName: "uniharness-openai",
		hostname:    "api.openai.com",
		header:      "Authorization",
		prefix:      "Bearer ",
		secretName:  "openai-api-secret",
		secretKey:   "OPENAI_API_KEY",
	},
	"fast": {
		name:        "fast",
		envVar:      "GEMINI_API_KEY",
		gatewayName: "uniharness-gemini",
		hostname:    "generativelanguage.googleapis.com",
		header:      "x-goog-api-key",
		secretName:  model.DefaultSecretName,
		secretKey:   model.DefaultSecretKey,
	},
}

// TaskLifecycle is the subset of ax-server's Task and Gateway RPCs that
// UniharnessServer uses to create, resume, suspend, and delete per-session Tasks.
type TaskLifecycle interface {
	GetTask(ctx context.Context, req *v1alpha1.GetTaskRequest) (*v1alpha1.Task, error)
	CreateTask(ctx context.Context, req *v1alpha1.CreateTaskRequest) (*v1alpha1.Task, error)
	ResumeTask(ctx context.Context, req *v1alpha1.ResumeTaskRequest) (*v1alpha1.Task, error)
	SuspendTask(ctx context.Context, req *v1alpha1.SuspendTaskRequest) (*v1alpha1.Task, error)
	DeleteTask(ctx context.Context, req *v1alpha1.DeleteTaskRequest) (*emptypb.Empty, error)
	GetGateway(ctx context.Context, req *v1alpha1.GetGatewayRequest) (*v1alpha1.Gateway, error)
	CreateGateway(ctx context.Context, req *v1alpha1.CreateGatewayRequest) (*v1alpha1.Gateway, error)
}

// TaskSnapshotter is optionally implemented by TaskLifecycle providers that
// support synchronous snapshot-and-tag for ForkSession.
type TaskSnapshotter interface {
	SnapshotTask(ctx context.Context, atespace, name, tagName string) error
}

// ActorDialer opens an AgentServiceClient routed to a session's Task actor.
type ActorDialer func(ctx context.Context, atespace, taskName string) (client v1alpha1.AgentServiceClient, closeFn func(), err error)

// ActorExecer runs a command inside a debug-enabled session's Task actor via
// the guest daemon.
type ActorExecer func(ctx context.Context, atespace, taskName string, opts guest.ExecOptions) (int, error)

// UniharnessOptions configures a UniharnessServer.
type UniharnessOptions struct {
	// Locker serializes session transitions across ax-server replicas.
	Locker lock.Locker
	// Image is the digest-pinned container image containing uniharness
	// (Dockerfile.uniharness).
	Image string
	// FastImage is the optional digest-pinned container image used when
	// CreateSessionRequest.agent == "fast" (defaults to Image when empty).
	FastImage string
	// RouterURL is the atenet-router base URL (for example
	// https://atenet-router.ate-system.svc.cluster.local:443). Ignored when
	// DialActor is set.
	RouterURL string
	// RouterTLS is the TLS configuration used when RouterURL is https://.
	RouterTLS *tls.Config
	// DialActor overrides how UniharnessServer connects to a session's Task
	// actor (used in unit tests).
	DialActor ActorDialer
	// StartupTimeout bounds how long SendEvents waits for uniharness inside a resumed
	// Task to accept its first RPC.
	StartupTimeout time.Duration
	// PollInterval overrides how often StreamEvents polls the store.
	PollInterval time.Duration
	// IdleSuspendGrace is the delay before suspending an idle session's Task.
	// 0 suspends immediately (asynchronously outside the session lock);
	// negative values disable automatic idle suspension.
	IdleSuspendGrace time.Duration
	// AllowBypass passes -allow-bypass when launching uniharness inside session
	// Tasks so sessions can use PERMISSION_MODE_BYPASS.
	AllowBypass bool
	// AllowExec enables ExecSession on sessions created with debug: true.
	AllowExec bool
	// ExecActor overrides how UniharnessServer executes commands inside a
	// session's Task actor (used in unit tests).
	ExecActor ActorExecer
	// DefaultSnapshotFidelity sets the snapshot fidelity for session Tasks when
	// CreateSessionRequest.snapshot_fidelity is unspecified.
	DefaultSnapshotFidelity ateapipb.SnapshotFidelity
	// DefaultBudgetTokens sets an optional default token budget ceiling for the
	// default atespace (0 means unlimited).
	DefaultBudgetTokens int64
	// ReapInterval overrides how often expired sessions are reaped (defaults to 30s).
	ReapInterval time.Duration
	// WarmPoolSize enables a background standby pool of up to N pre-booted,
	// RUNNING fast-agent tasks when > 0 and FastImage != "". 0 disables pooling.
	WarmPoolSize int
	// WarmPoolGateway sets the Gateway name bound to standby warm pool tasks
	// (defaults to DefaultWarmPoolGateway, "gemini-gw", when empty).
	WarmPoolGateway string
	// WarmPoolAtespace sets the atespace for standby warm pool tasks (defaults
	// to v1alpha1.DefaultAtespace when empty).
	WarmPoolAtespace string
}

type cachedForkTag struct {
	tagName  string
	srcState harnessState
	srcTask  *v1alpha1.Task
}

type forkSnapshotCall struct {
	done chan struct{}
	res  cachedForkTag
	err  error
}

type sessionTTL struct {
	atespace  string
	id        string
	ttl       time.Duration
	expiresAt time.Time
}

// UniharnessServer serves ax.v1alpha1.AgentService by running uniharness in a
// per-session AX Task (session-<uuid>). It owns the session and Task lifecycle:
// creating the Task, resuming it on input, persisting streamed events,
// suspending it when the session goes idle, deleting it on DeleteSession, and
// recovering active sessions after an ax-server restart.
type UniharnessServer struct {
	v1alpha1.UnimplementedAgentServiceServer

	store                   store.Store
	locker                  lock.Locker
	tasks                   TaskLifecycle
	image                   string
	fastImage               string
	dial                    ActorDialer
	closeDialer             func()
	execActor               ActorExecer
	startupTimeout          time.Duration
	pollInterval            time.Duration
	idleSuspendGrace        time.Duration
	allowBypass             bool
	allowExec               bool
	defaultSnapshotFidelity ateapipb.SnapshotFidelity
	pool                    *SessionPool

	mu          sync.Mutex
	closed      bool
	watchers    map[string]*watcher
	idleTimers  map[string]*time.Timer
	idleGen     map[string]uint64
	subscribers map[string]map[chan struct{}]struct{}
	sessionTTLs map[string]*sessionTTL
	reapStop    chan struct{}
	wg          sync.WaitGroup

	forkMu       sync.Mutex
	forkTagCache map[string]cachedForkTag
	forkInflight map[string]*forkSnapshotCall
	forkGen      map[string]uint64

	budgetMu       sync.Mutex
	budgetLimit    map[string]int64
	budgetReserved map[string]int64
	budgetUsed     map[string]int64
}

// SessionTaskName returns the Task name for sessionID. Because sessionID is a
// canonical UUID, the result is always a valid 44-character RFC 1123 label.
func SessionTaskName(sessionID string) string {
	return sessionTaskPrefix + strings.ToLower(sessionID)
}

// NewUniharnessServer constructs a UniharnessServer backed by s and tasks.
func NewUniharnessServer(s store.Store, tasks TaskLifecycle, opts UniharnessOptions) *UniharnessServer {
	if opts.Locker == nil {
		opts.Locker = lock.NewMemoryLocker()
	}
	dial := opts.DialActor
	var closeDialer func()
	if dial == nil {
		dial, closeDialer = NewPooledRouterDialer(opts.RouterURL, opts.RouterTLS)
	}
	execActor := opts.ExecActor
	if execActor == nil {
		execActor = newRouterExecer(opts.RouterURL, opts.RouterTLS)
	}
	startupTimeout := opts.StartupTimeout
	if startupTimeout <= 0 {
		startupTimeout = defaultStartupTimeout
	}
	pollInterval := opts.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultEventPollInterval
	}
	reapInterval := opts.ReapInterval
	if reapInterval <= 0 {
		reapInterval = defaultReapInterval
	}
	srv := &UniharnessServer{
		store:                   s,
		locker:                  opts.Locker,
		tasks:                   tasks,
		image:                   opts.Image,
		fastImage:               opts.FastImage,
		dial:                    dial,
		closeDialer:             closeDialer,
		execActor:               execActor,
		startupTimeout:          startupTimeout,
		pollInterval:            pollInterval,
		idleSuspendGrace:        opts.IdleSuspendGrace,
		allowBypass:             opts.AllowBypass,
		allowExec:               opts.AllowExec,
		defaultSnapshotFidelity: opts.DefaultSnapshotFidelity,
		watchers:                make(map[string]*watcher),
		idleTimers:              make(map[string]*time.Timer),
		idleGen:                 make(map[string]uint64),
		subscribers:             make(map[string]map[chan struct{}]struct{}),
		sessionTTLs:             make(map[string]*sessionTTL),
		reapStop:                make(chan struct{}),
		forkTagCache:            make(map[string]cachedForkTag),
		forkInflight:            make(map[string]*forkSnapshotCall),
		forkGen:                 make(map[string]uint64),
		budgetLimit:             make(map[string]int64),
		budgetReserved:          make(map[string]int64),
		budgetUsed:              make(map[string]int64),
	}
	if opts.DefaultBudgetTokens > 0 {
		srv.SetBudget(v1alpha1.DefaultAtespace, opts.DefaultBudgetTokens)
	}
	if opts.WarmPoolSize > 0 && strings.TrimSpace(opts.FastImage) != "" {
		warmGW := strings.TrimSpace(opts.WarmPoolGateway)
		if warmGW == "" {
			warmGW = DefaultWarmPoolGateway
		}
		// Pre-warm lazy validator initialization so the first hot-path warm
		// claim does not pay one-time regex compilation overhead.
		_ = apivalidation.ValidateCreateSessionRequest(context.Background(), &v1alpha1.CreateSessionRequest{
			Agent:   "fast",
			Gateway: &v1alpha1.GatewayRef{Name: warmGW},
		})
		srv.pool = newSessionPool(sessionPoolConfig{
			size:     opts.WarmPoolSize,
			atespace: atespaceOrDefault(opts.WarmPoolAtespace),
			image:    opts.FastImage,
			gateway:  warmGW,
			fidelity: opts.DefaultSnapshotFidelity,
			tasks:    tasks,
		})
	}
	srv.wg.Add(1)
	go srv.reapLoop(reapInterval)
	return srv
}

// WarmPoolStats returns point-in-time counters for the standby actor pool
// (all zeros when WarmPoolSize == 0).
func (s *UniharnessServer) WarmPoolStats() SessionPoolStats {
	return s.pool.Stats()
}

// Close cancels all background session watchers, stops idle-suspend timers,
// cleans up any unused warm-pool standby actors, waits for in-flight goroutines
// to exit, and closes pooled router connections.
func (s *UniharnessServer) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.reapStop)
	}
	for k, t := range s.idleTimers {
		t.Stop()
		delete(s.idleTimers, k)
	}
	for k, w := range s.watchers {
		w.cancel()
		delete(s.watchers, k)
	}
	s.mu.Unlock()
	s.wg.Wait()
	if s.closeDialer != nil {
		s.closeDialer()
	}
}

// Recover scans existing session Tasks after an ax-server restart, re-attaching
// event watchers to sessions left RUNNING and suspending idle sessions whose
// Tasks are still running.
func (s *UniharnessServer) Recover(ctx context.Context) error {
	tasks, err := s.store.ListTasks(ctx, "*", 0, 0)
	if err != nil {
		return fmt.Errorf("listing tasks for session recovery: %w", err)
	}
	var warmTasks []*v1alpha1.Task
	for _, t := range tasks {
		name := t.GetMetadata().GetName()
		if strings.HasPrefix(name, warmPoolTaskPrefix) {
			warmTasks = append(warmTasks, t)
			continue
		}
		if !strings.HasPrefix(name, sessionTaskPrefix) {
			continue
		}
		sessionID := strings.TrimPrefix(name, sessionTaskPrefix)
		if err := uuid.Validate(sessionID); err != nil {
			continue
		}
		atespace := atespaceOrDefault(t.GetMetadata().GetAtespace())
		if err := s.recoverSession(ctx, atespace, sessionID); err != nil && !errors.Is(err, store.ErrNotFound) {
			slog.Warn("recovering session", "session", sessionID, "error", err)
		}
	}
	if len(warmTasks) > 0 {
		// Reconcile warm-fast-* tasks left over from a prior server process:
		// recover any claimed session pointing to them and delete unclaimed orphans.
		bySpace := make(map[string][]*v1alpha1.Task)
		for _, t := range warmTasks {
			space := atespaceOrDefault(t.GetMetadata().GetAtespace())
			bySpace[space] = append(bySpace[space], t)
		}
		for space, spaceTasks := range bySpace {
			claimedByTask := make(map[string]string)
			if recs, lErr := s.store.ListSessions(ctx, space); lErr == nil {
				for _, rec := range recs {
					if st, sErr := s.loadState(ctx, rec); sErr == nil && st.TaskName != "" {
						claimedByTask[st.TaskName] = rec.Session.GetId()
					}
				}
			}
			for _, t := range spaceTasks {
				name := t.GetMetadata().GetName()
				if s.pool != nil && s.pool.OwnsTask(name) {
					continue
				}
				if sid, ok := claimedByTask[name]; ok {
					if err := s.recoverSession(ctx, space, sid); err != nil && !errors.Is(err, store.ErrNotFound) {
						slog.Warn("recovering pooled session", "session", sid, "task", name, "error", err)
					}
					continue
				}
				if _, err := s.tasks.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Atespace: space, Name: name}); err != nil && status.Code(err) != codes.NotFound {
					slog.Warn("deleting orphaned warm pool task", "atespace", space, "task", name, "error", err)
				}
			}
		}
	}
	return ctx.Err()
}

func (s *UniharnessServer) resolveTaskName(ctx context.Context, rec *store.SessionRecord) string {
	if st, err := s.loadState(ctx, rec); err == nil {
		return taskNameForState(rec.Session.GetId(), st)
	}
	return SessionTaskName(rec.Session.GetId())
}

func (s *UniharnessServer) recoverSession(ctx context.Context, space, id string) error {
	unlock, err := s.locker.Lock(ctx, "Session", space, id)
	if err != nil {
		return err
	}
	defer unlock()
	rec, err := s.store.GetSession(ctx, space, id)
	if err != nil {
		return err
	}
	state, stateErr := s.loadState(ctx, rec)
	if stateErr == nil && state.TTLSeconds > 0 {
		s.setSessionTTL(space, id, time.Duration(state.TTLSeconds)*time.Second)
	}
	switch rec.Session.GetState() {
	case v1alpha1.SessionState_SESSION_STATE_RUNNING:
		if stateErr != nil {
			return stateErr
		}
		s.startWatcher(rec, state, nil)
	case v1alpha1.SessionState_SESSION_STATE_IDLE:
		// The task store intentionally omits actor state.
		taskName := taskNameForState(id, state)
		task, err := s.tasks.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: space, Name: taskName})
		if err != nil {
			return err
		}
		if task.GetStatus().GetState() == v1alpha1.TaskState_TASK_STATE_RUNNING {
			s.suspendTask(space, id, taskName)
		}
	}
	return nil
}

func atespaceOrDefault(atespace string) string {
	if atespace == "" {
		return v1alpha1.DefaultAtespace
	}
	return atespace
}

func sessionKey(atespace, id string) string {
	return atespaceOrDefault(atespace) + "/" + id
}

// CreateSession implements v1alpha1.AgentServiceServer. It creates the session
// record and its backing Task (in Suspended state until the first SendEvents).
func (s *UniharnessServer) CreateSession(ctx context.Context, req *v1alpha1.CreateSessionRequest) (*v1alpha1.Session, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing request")
	}
	agentName := req.GetAgent()
	if agentName == "" {
		agentName = defaultAgentName
	}
	taskImage := s.image
	if agentName == "fast" && s.fastImage != "" {
		taskImage = s.fastImage
	}
	if taskImage == "" {
		return nil, status.Error(codes.FailedPrecondition, "uniharness image is not configured")
	}
	if errs := apivalidation.ValidateCreateSessionRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	if err := session.ValidateModel(req.GetModel()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if req.GetTtlSeconds() < 0 {
		return nil, status.Error(codes.InvalidArgument, "ttl_seconds: must be non-negative")
	}
	profile, ok := supportedAgents[agentName]
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "agent: unsupported agent %q (want agy, claude, codex, or fast)", agentName)
	}
	id := req.GetSessionId()
	if id == "" {
		id = uuid.NewString()
	} else if err := uuid.Validate(id); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "session_id: must be a UUID, got %q", id)
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	now := timestamppb.Now()
	var idleSec *int32
	if req.IdleSuspendSeconds != nil {
		v := req.GetIdleSuspendSeconds()
		idleSec = &v
	}
	fidelity := req.GetSnapshotFidelity()
	if fidelity == ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED {
		fidelity = s.defaultSnapshotFidelity
	}
	zeroEgress := isZeroEgressSession(req)
	reqGatewayName := profile.gatewayName
	if req.GetGateway() != nil && req.GetGateway().GetName() != "" {
		reqGatewayName = req.GetGateway().GetName()
	}

	// Fast path: claim a pre-booted RUNNING standby fast-agent actor from the
	// warm pool when the request has matching image/gateway and no workspace,
	// source_tag, custom command, custom env, or custom resources. Never claim
	// a gateway-bound warm actor for a zero-egress session (e.g. verifiers).
	var claimed warmActor
	var claimedFromPool bool
	if s.pool != nil &&
		!zeroEgress &&
		profile.name == "fast" &&
		req.GetSourceTag() == "" &&
		req.GetWorkspace().GetName() == "" &&
		len(req.GetCommands()) == 0 &&
		len(req.GetEnv()) == 0 &&
		req.GetResources() == nil {
		claimed, claimedFromPool = s.pool.Claim(atespace, taskImage, reqGatewayName, fidelity)
	}

	rec := &store.SessionRecord{Session: &v1alpha1.Session{
		Id:              id,
		Atespace:        atespace,
		State:           v1alpha1.SessionState_SESSION_STATE_IDLE,
		CreateTime:      now,
		UpdateTime:      now,
		Labels:          maps.Clone(req.GetLabels()),
		ParentSessionId: req.GetParentSessionId(),
		BudgetTokens:    req.GetBudgetTokens(),
	}}
	hs := harnessState{
		Model:              req.GetModel(),
		Agent:              profile.name,
		BudgetTokens:       req.GetBudgetTokens(),
		IdleSuspendSeconds: idleSec,
		TTLSeconds:         req.GetTtlSeconds(),
	}
	if claimedFromPool {
		hs.TaskName = claimed.TaskName
	}
	state, err := json.Marshal(hs)
	if err != nil {
		if claimedFromPool {
			s.pool.Return(claimed)
		}
		return nil, err
	}
	if err := s.store.CreateSession(ctx, rec, nil, state); err != nil {
		if claimedFromPool {
			s.pool.Return(claimed)
		}
		if errors.Is(err, store.ErrConflict) {
			return nil, status.Errorf(codes.AlreadyExists, "session %q already exists", id)
		}
		return nil, status.Errorf(codes.Internal, "creating session: %v", err)
	}

	if claimedFromPool {
		if req.GetTtlSeconds() > 0 {
			s.setSessionTTL(atespace, id, time.Duration(req.GetTtlSeconds())*time.Second)
		}
		return rec.Session, nil
	}

	taskName := SessionTaskName(id)
	var cmd []string
	if len(req.GetCommands()) > 0 {
		cmd = slices.Clone(req.GetCommands())
	} else if profile.name == "fast" {
		cmd = []string{"sleep", "infinity"}
	} else {
		cmd = []string{
			uniharnessBinary,
			"uniharness",
			"-addr", metadata.DefaultAgentServiceAddr,
			"-agent", profile.name,
			"-config-dir", "/workspace/.uniharness",
			"-workdir", "/workspace",
		}
		if s.allowBypass {
			cmd = append(cmd, "-allow-bypass")
		}
	}
	var gwRef *v1alpha1.GatewayRef
	switch {
	case req.GetGateway() != nil && req.GetGateway().GetName() != "":
		gwRef = req.GetGateway()
	case zeroEgress:
		// Leave gwRef nil so Substrate attaches no EgressPolicy (zero egress).
	default:
		if err := s.ensureDefaultGateway(ctx, atespace, profile); err != nil {
			_ = s.store.DeleteSession(context.WithoutCancel(ctx), atespace, id)
			return nil, err
		}
		gwRef = &v1alpha1.GatewayRef{Name: profile.gatewayName}
	}
	apiKeyEnvVar := profile.envVar
	if zeroEgress {
		apiKeyEnvVar = ""
	}
	envVars := mergeSessionEnv(apiKeyEnvVar, req.GetEnv())
	task := &v1alpha1.Task{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindTask,
		Metadata: &v1alpha1.ObjectMeta{
			Name:     taskName,
			Atespace: atespace,
			Labels:   maps.Clone(req.GetLabels()),
		},
		Spec: &v1alpha1.TaskSpec{
			Profile: &v1alpha1.Profile{
				Image:            taskImage,
				Resources:        req.SessionResources(),
				SnapshotFidelity: fidelity,
			},
			Commands:  cmd,
			Gateway:   gwRef,
			Workspace: req.GetWorkspace(),
			SourceTag: req.GetSourceTag(),
			Env:       envVars,
			SessionId: id,
			Debug:     req.GetDebug() || profile.name == "fast",
		},
	}
	if _, err := s.tasks.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: task}); err != nil {
		_ = s.store.DeleteSession(context.WithoutCancel(ctx), atespace, id)
		return nil, fmt.Errorf("creating task for session %s: %w", id, err)
	}
	if req.GetTtlSeconds() > 0 {
		s.setSessionTTL(atespace, id, time.Duration(req.GetTtlSeconds())*time.Second)
	}
	return rec.Session, nil
}

// isZeroEgressSession reports whether req requests a network-isolated session
// (such as a swarm verifier) that must run with no egress Gateway and no API
// key placeholder injected.
func isZeroEgressSession(req *v1alpha1.CreateSessionRequest) bool {
	if req.GetGateway() != nil && req.GetGateway().GetName() != "" {
		return false
	}
	labels := req.GetLabels()
	return labels["ax.io/egress"] == "none" || labels["ax-swarm/role"] == "verifier"
}

func mergeSessionEnv(apiKeyEnvVar string, extra []*v1alpha1.EnvVar) []*v1alpha1.EnvVar {
	out := make([]*v1alpha1.EnvVar, 0, len(extra)+1)
	seen := make(map[string]struct{}, len(extra)+1)
	// The egress Gateway replaces the API key header with the real Secret
	// outside the sandbox; the placeholder enables API-key auth in the harness
	// without exposing credentials inside the sandbox.
	if apiKeyEnvVar != "" {
		out = append(out, &v1alpha1.EnvVar{Name: apiKeyEnvVar, Value: "placeholder"})
		seen[apiKeyEnvVar] = struct{}{}
	}
	for _, ev := range extra {
		if ev == nil || ev.GetName() == "" {
			continue
		}
		if _, dup := seen[ev.GetName()]; dup {
			continue
		}
		seen[ev.GetName()] = struct{}{}
		out = append(out, proto.CloneOf(ev))
	}
	return out
}

func (s *UniharnessServer) ensureDefaultGateway(ctx context.Context, atespace string, profile agentProfile) error {
	_, err := s.tasks.GetGateway(ctx, &v1alpha1.GetGatewayRequest{Atespace: atespace, Name: profile.gatewayName})
	if err == nil {
		return nil
	}
	if status.Code(err) != codes.NotFound {
		return err
	}
	gw := &v1alpha1.Gateway{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindGateway,
		Metadata: &v1alpha1.ObjectMeta{
			Name:     profile.gatewayName,
			Atespace: atespace,
		},
		Spec: &v1alpha1.GatewaySpec{
			Egress: []*ateapipb.EgressRule{
				{
					Https: &ateapipb.HttpsRule{
						Hostnames: []string{profile.hostname},
						Effects: &ateapipb.HttpRuleEffects{
							ReplaceHeaders: []*ateapipb.CredentialHeader{
								{
									Header:        profile.header,
									Prefix:        profile.prefix,
									CredentialUri: fmt.Sprintf("ate-secret://k8s.io/default/%s/%s/%s", atespace, profile.secretName, profile.secretKey),
								},
							},
						},
					},
				},
			},
		},
	}
	if _, err := s.tasks.CreateGateway(ctx, &v1alpha1.CreateGatewayRequest{Gateway: gw}); err != nil && status.Code(err) != codes.AlreadyExists {
		return fmt.Errorf("creating default uniharness gateway: %w", err)
	}
	return nil
}

// SendEvents implements v1alpha1.AgentServiceServer. It deduplicates repeated
// idempotency keys, enforces token budgets, enqueues inputs when the session is
// already RUNNING, or resumes the Task and dispatches the input when IDLE.
func (s *UniharnessServer) SendEvents(ctx context.Context, req *v1alpha1.SendEventsRequest) (*v1alpha1.Session, error) {
	id := req.GetSessionId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id: required")
	}
	input := req.GetInput().GetText()
	if err := session.ValidateInput(input); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	s.invalidateForkTag(atespace, id)
	s.touchSessionTTL(atespace, id)
	return s.sendOrEnqueue(ctx, req)
}

// GetSession implements v1alpha1.AgentServiceServer.
func (s *UniharnessServer) GetSession(ctx context.Context, req *v1alpha1.GetSessionRequest) (*v1alpha1.Session, error) {
	id := req.GetSessionId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id: required")
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	rec, err := s.store.GetSession(ctx, atespace, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "session %q not found in atespace %q", id, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting session: %v", err)
	}
	if rec.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_RUNNING {
		taskName := s.resolveTaskName(ctx, rec)
		if client, closeFn, err := s.dial(ctx, atespace, taskName); err == nil {
			live, liveErr := client.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: id})
			closeFn()
			if liveErr == nil {
				// Only the store can publish IDLE, after suspension and event persistence.
				live.State = rec.Session.State
				live.LastSeq = rec.LastSeq
				live.Labels = rec.Session.Labels
				live.ParentSessionId = rec.Session.ParentSessionId
				live.BudgetTokens = rec.Session.BudgetTokens
				live.UsedTokens = rec.Session.UsedTokens
				live.QueuedInputs = rec.Session.QueuedInputs
				return live, nil
			}
		}
	}
	rec.Session.LastSeq = rec.LastSeq
	return rec.Session, nil
}

// StreamEvents implements v1alpha1.AgentServiceServer. It replays persisted
// events from the store and follows new events until SESSION_STATE_CLOSED.
func (s *UniharnessServer) StreamEvents(req *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
	id := req.GetSessionId()
	if id == "" {
		return status.Error(codes.InvalidArgument, "session_id: required")
	}
	if req.GetSinceSeq() < 0 {
		return status.Error(codes.InvalidArgument, "since_seq: must be non-negative")
	}
	ctx := stream.Context()
	atespace := atespaceOrDefault(req.GetAtespace())
	if _, err := s.store.GetSession(ctx, atespace, id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return status.Errorf(codes.NotFound, "session %q not found in atespace %q", id, atespace)
		}
		return status.Errorf(codes.Internal, "getting session: %v", err)
	}
	s.touchSessionTTL(atespace, id)

	ch, unsub := s.subscribe(atespace, id)
	defer unsub()

	since := req.GetSinceSeq()
	ticker := time.NewTicker(s.pollInterval)
	defer ticker.Stop()

	for {
		events, err := s.store.ListSessionEvents(ctx, atespace, id, since)
		if err != nil {
			return status.Errorf(codes.Internal, "listing session events: %v", err)
		}
		for _, ev := range events {
			if err := stream.Send(ev); err != nil {
				return err
			}
			since = ev.GetSeq()
			if st := ev.GetState(); st != nil && st.GetState() == v1alpha1.SessionState_SESSION_STATE_CLOSED {
				return nil
			}
		}
		if _, err := s.store.GetSession(ctx, atespace, id); errors.Is(err, store.ErrNotFound) {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ch:
			s.touchSessionTTL(atespace, id)
		case <-ticker.C:
			s.touchSessionTTL(atespace, id)
		}
	}
}

// ensureRunningForControl checks both stored session state and live backing
// Task state before dialing the router so CancelSession / AnswerPermission
// never accidentally wake a suspended actor.
func (s *UniharnessServer) ensureRunningForControl(ctx context.Context, atespace, id string) (string, error) {
	rec, err := s.store.GetSession(ctx, atespace, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return "", status.Errorf(codes.NotFound, "session %q not found in atespace %q", id, atespace)
		}
		return "", status.Errorf(codes.Internal, "getting session: %v", err)
	}
	if rec.Session.GetState() != v1alpha1.SessionState_SESSION_STATE_RUNNING {
		return "", status.Errorf(codes.FailedPrecondition, "session %q is not running", id)
	}
	taskName := s.resolveTaskName(ctx, rec)
	task, err := s.tasks.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: atespace, Name: taskName})
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return "", status.Errorf(codes.FailedPrecondition, "session %q task is not running", id)
		}
		return "", err
	}
	if st := task.GetStatus().GetState(); st != v1alpha1.TaskState_TASK_STATE_RUNNING {
		return "", status.Errorf(codes.FailedPrecondition, "session %q task is not running (%s)", id, st)
	}
	return taskName, nil
}

// CancelSession implements v1alpha1.AgentServiceServer.
func (s *UniharnessServer) CancelSession(ctx context.Context, req *v1alpha1.CancelSessionRequest) (*emptypb.Empty, error) {
	id := req.GetSessionId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id: required")
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	taskName, err := s.ensureRunningForControl(ctx, atespace, id)
	if err != nil {
		return nil, err
	}
	client, closeFn, err := s.dial(ctx, atespace, taskName)
	if err != nil {
		return nil, err
	}
	defer closeFn()
	return client.CancelSession(ctx, &v1alpha1.CancelSessionRequest{SessionId: id})
}

// AnswerPermission implements v1alpha1.AgentServiceServer.
func (s *UniharnessServer) AnswerPermission(ctx context.Context, req *v1alpha1.AnswerPermissionRequest) (*emptypb.Empty, error) {
	id := req.GetSessionId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id: required")
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	taskName, err := s.ensureRunningForControl(ctx, atespace, id)
	if err != nil {
		return nil, err
	}
	client, closeFn, err := s.dial(ctx, atespace, taskName)
	if err != nil {
		return nil, err
	}
	defer closeFn()
	return client.AnswerPermission(ctx, &v1alpha1.AnswerPermissionRequest{SessionId: id, Id: req.GetId(), Decision: req.GetDecision(), Message: req.GetMessage()})
}

// CompactSession implements v1alpha1.AgentServiceServer.
func (s *UniharnessServer) CompactSession(ctx context.Context, req *v1alpha1.CompactSessionRequest) (*v1alpha1.CompactionResponse, error) {
	id := req.GetSessionId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id: required")
	}
	s.invalidateForkTag(atespaceOrDefault(req.GetAtespace()), id)
	var resp *v1alpha1.CompactionResponse
	w, err := s.run(ctx, atespaceOrDefault(req.GetAtespace()), id, true, func(client v1alpha1.AgentServiceClient, _ int64) error {
		var err error
		resp, err = client.CompactSession(ctx, &v1alpha1.CompactSessionRequest{SessionId: id})
		return err
	})
	if err != nil {
		return nil, err
	}
	// Do not let the caller start the next turn before its predecessor's
	// terminal event is durable and the task has been suspended.
	select {
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-w.done:
		return resp, nil
	}
}

// DeleteSession implements v1alpha1.AgentServiceServer. It stops any watcher,
// closes the session in uniharness, deletes the backing Task, and removes the
// session from the store.
func (s *UniharnessServer) DeleteSession(ctx context.Context, req *v1alpha1.DeleteSessionRequest) (*emptypb.Empty, error) {
	id := req.GetSessionId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id: required")
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	s.invalidateForkTag(atespace, id)
	s.deleteSessionTTL(atespace, id)
	rec, err := s.store.GetSession(ctx, atespace, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "session %q not found in atespace %q", id, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting session: %v", err)
	}

	s.cancelIdleTimer(atespace, id)
	s.stopWatcher(atespace, id)

	var reservedToRelease int64
	taskName := SessionTaskName(id)
	if st, lErr := s.loadState(ctx, rec); lErr == nil {
		reservedToRelease = st.ReservedTokens
		taskName = taskNameForState(id, st)
	}
	if rec.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_RUNNING {
		notifyCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		if client, closeFn, err := s.dial(notifyCtx, atespace, taskName); err == nil {
			_, _ = client.DeleteSession(notifyCtx, &v1alpha1.DeleteSessionRequest{SessionId: id})
			closeFn()
		}
		cancel()
	}

	// Publish CLOSED before deleting so active StreamEvents clients terminate cleanly.
	now := timestamppb.Now()
	rec.Session.State = v1alpha1.SessionState_SESSION_STATE_CLOSED
	rec.Session.UpdateTime = now
	_ = s.store.UpdateSession(ctx, rec, []*v1alpha1.Event{{
		Time: now,
		Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{State: v1alpha1.SessionState_SESSION_STATE_CLOSED}},
	}}, nil)
	s.notifySubscribers(atespace, id)

	if _, err := s.tasks.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Atespace: atespace, Name: taskName}); err != nil && status.Code(err) != codes.NotFound {
		return nil, fmt.Errorf("deleting task %s/%s: %w", atespace, taskName, err)
	}
	if err := s.store.DeleteSession(ctx, atespace, id); err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.Internal, "deleting session: %v", err)
	}
	if reservedToRelease > 0 {
		s.releaseBudget(atespace, reservedToRelease)
	}
	s.notifySubscribers(atespace, id)
	return &emptypb.Empty{}, nil
}

// ListSessions implements v1alpha1.AgentServiceServer.
func (s *UniharnessServer) ListSessions(ctx context.Context, req *v1alpha1.ListSessionsRequest) (*v1alpha1.ListSessionsResponse, error) {
	atespace := atespaceOrDefault(req.GetAtespace())
	recs, err := s.store.ListSessions(ctx, atespace)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "listing sessions: %v", err)
	}
	selector := req.GetLabelSelector()
	resp := &v1alpha1.ListSessionsResponse{}
	for _, rec := range recs {
		if !matchesLabels(rec.Session.GetLabels(), selector) {
			continue
		}
		sess := proto.CloneOf(rec.Session)
		sess.LastSeq = rec.LastSeq
		resp.Sessions = append(resp.Sessions, sess)
	}
	return resp, nil
}

func matchesLabels(labels, selector map[string]string) bool {
	for k, v := range selector {
		if labels[k] != v {
			return false
		}
	}
	return true
}

// ForkSession implements v1alpha1.AgentServiceServer. It snapshots and tags the
// source session's actor via SuspendActorAndWaitForSnapshot + CreateTag, then
// creates a new child session initialized from that tag.
func (s *UniharnessServer) ForkSession(ctx context.Context, req *v1alpha1.ForkSessionRequest) (*v1alpha1.Session, error) {
	sourceID := req.GetSourceSessionId()
	if sourceID == "" {
		return nil, status.Error(codes.InvalidArgument, "source_session_id: required")
	}
	childID := req.GetSessionId()
	if childID == "" {
		childID = uuid.NewString()
	} else if err := uuid.Validate(childID); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "session_id: must be a UUID, got %q", childID)
	}
	snapshotter, ok := s.tasks.(TaskSnapshotter)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "task snapshotter is not configured")
	}
	atespace := atespaceOrDefault(req.GetAtespace())

	cached, err := s.getOrSnapshotForkTag(ctx, atespace, sourceID, snapshotter)
	if err != nil {
		return nil, err
	}

	return s.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		Atespace:           atespace,
		Agent:              cached.srcState.Agent,
		SessionId:          childID,
		Gateway:            cached.srcTask.GetSpec().GetGateway(),
		Model:              cached.srcState.Model,
		Resources:          cached.srcTask.GetSpec().GetProfile().GetResources(),
		Workspace:          cached.srcTask.GetSpec().GetWorkspace(),
		SourceTag:          cached.tagName,
		Env:                cached.srcTask.GetSpec().GetEnv(),
		Labels:             req.GetLabels(),
		ParentSessionId:    sourceID,
		IdleSuspendSeconds: cached.srcState.IdleSuspendSeconds,
		TtlSeconds:         cached.srcState.TTLSeconds,
		SnapshotFidelity:   cached.srcTask.GetSpec().GetProfile().GetSnapshotFidelity(),
		Debug:              cached.srcTask.GetSpec().GetDebug(),
	})
}

func (s *UniharnessServer) getOrSnapshotForkTag(ctx context.Context, atespace, sourceID string, snapshotter TaskSnapshotter) (cachedForkTag, error) {
	key := sessionKey(atespace, sourceID)
	s.forkMu.Lock()
	if cached, ok := s.forkTagCache[key]; ok {
		s.forkMu.Unlock()
		return cached, nil
	}
	if call, ok := s.forkInflight[key]; ok {
		s.forkMu.Unlock()
		select {
		case <-call.done:
			return call.res, call.err
		case <-ctx.Done():
			return cachedForkTag{}, ctx.Err()
		}
	}
	gen := s.forkGen[key]
	call := &forkSnapshotCall{done: make(chan struct{})}
	s.forkInflight[key] = call
	s.forkMu.Unlock()

	res, err := s.snapshotSourceSession(ctx, atespace, sourceID, snapshotter)

	s.forkMu.Lock()
	delete(s.forkInflight, key)
	if err == nil && s.forkGen[key] == gen {
		s.forkTagCache[key] = res
	}
	call.res = res
	call.err = err
	close(call.done)
	s.forkMu.Unlock()
	return res, err
}

func (s *UniharnessServer) snapshotSourceSession(ctx context.Context, atespace, sourceID string, snapshotter TaskSnapshotter) (cachedForkTag, error) {
	unlock, err := s.locker.Lock(ctx, "Session", atespace, sourceID)
	if err != nil {
		return cachedForkTag{}, err
	}
	defer unlock()

	srcRec, err := s.store.GetSession(ctx, atespace, sourceID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return cachedForkTag{}, status.Errorf(codes.NotFound, "session %q not found in atespace %q", sourceID, atespace)
		}
		return cachedForkTag{}, status.Errorf(codes.Internal, "getting source session: %v", err)
	}
	if srcRec.Session.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE {
		return cachedForkTag{}, status.Errorf(codes.FailedPrecondition, "session %q must be idle to fork", sourceID)
	}
	srcState, err := s.loadState(ctx, srcRec)
	if err != nil {
		return cachedForkTag{}, status.Errorf(codes.Internal, "loading source session state: %v", err)
	}
	srcTaskName := taskNameForState(sourceID, srcState)
	srcTask, err := s.store.GetTask(ctx, atespace, srcTaskName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return cachedForkTag{}, status.Errorf(codes.NotFound, "source task for session %q not found", sourceID)
		}
		return cachedForkTag{}, status.Errorf(codes.Internal, "getting source task: %v", err)
	}
	s.cancelIdleTimer(atespace, sourceID)
	tagName := "fork-" + strings.ToLower(sourceID) + "-" + uuid.NewString()[:8]
	if err := snapshotter.SnapshotTask(ctx, atespace, srcTaskName, tagName); err != nil {
		return cachedForkTag{}, fmt.Errorf("snapshotting source session %s: %w", sourceID, err)
	}
	return cachedForkTag{
		tagName:  tagName,
		srcState: srcState,
		srcTask:  srcTask,
	}, nil
}

func (s *UniharnessServer) invalidateForkTag(atespace, id string) {
	key := sessionKey(atespace, id)
	s.forkMu.Lock()
	delete(s.forkTagCache, key)
	s.forkGen[key]++
	s.forkMu.Unlock()
}

func (s *UniharnessServer) setSessionTTL(atespace, id string, ttl time.Duration) {
	key := sessionKey(atespace, id)
	s.mu.Lock()
	if !s.closed {
		s.sessionTTLs[key] = &sessionTTL{
			atespace:  atespace,
			id:        id,
			ttl:       ttl,
			expiresAt: time.Now().Add(ttl),
		}
	}
	s.mu.Unlock()
}

func (s *UniharnessServer) touchSessionTTL(atespace, id string) {
	key := sessionKey(atespace, id)
	s.mu.Lock()
	if entry, ok := s.sessionTTLs[key]; ok {
		entry.expiresAt = time.Now().Add(entry.ttl)
	}
	s.mu.Unlock()
}

func (s *UniharnessServer) deleteSessionTTL(atespace, id string) {
	key := sessionKey(atespace, id)
	s.mu.Lock()
	delete(s.sessionTTLs, key)
	s.mu.Unlock()
}

func (s *UniharnessServer) reapLoop(interval time.Duration) {
	defer s.wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-s.reapStop:
			return
		case <-ticker.C:
			s.reapExpiredSessions()
		}
	}
}

func (s *UniharnessServer) reapExpiredSessions() {
	now := time.Now()
	var expired []sessionTTL
	s.mu.Lock()
	for _, entry := range s.sessionTTLs {
		if !now.Before(entry.expiresAt) {
			expired = append(expired, *entry)
		}
	}
	s.mu.Unlock()
	for _, entry := range expired {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		_, err := s.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{
			Atespace:  entry.atespace,
			SessionId: entry.id,
		})
		cancel()
		if err != nil && status.Code(err) != codes.NotFound {
			slog.Warn("reaping expired session", "atespace", entry.atespace, "session", entry.id, "error", err)
		} else if err == nil {
			slog.Info("reaped expired session", "atespace", entry.atespace, "session", entry.id, "ttl", entry.ttl)
		}
	}
}

func newRouterExecer(routerURL string, routerTLS *tls.Config) ActorExecer {
	useTLS := strings.HasPrefix(routerURL, "https://")
	return func(ctx context.Context, atespace, taskName string, opts guest.ExecOptions) (int, error) {
		if routerURL == "" {
			return 1, status.Error(codes.FailedPrecondition, "router URL is not configured")
		}
		var tlsCfg *tls.Config
		if useTLS {
			if routerTLS != nil {
				tlsCfg = routerTLS.Clone()
			} else {
				tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
			}
		}
		gc, err := guest.DialTLS(routerURL, atespace+"/"+taskName, tlsCfg)
		if err != nil {
			return 1, status.Errorf(codes.Unavailable, "dialing guest daemon for %s/%s: %v", atespace, taskName, err)
		}
		defer gc.Close()
		return gc.Exec(ctx, opts)
	}
}

// ExecSession implements v1alpha1.AgentServiceServer. It runs a command inside
// a debug-enabled session's sandbox via the guest daemon without invoking the
// agent LLM, resuming the backing Task on demand if it was suspended.
func (s *UniharnessServer) ExecSession(ctx context.Context, req *v1alpha1.ExecSessionRequest) (*v1alpha1.ExecSessionResponse, error) {
	if !s.allowExec {
		return nil, status.Error(codes.FailedPrecondition, "session exec is disabled on this server")
	}
	id := req.GetSessionId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id: required")
	}
	if len(req.GetCommand()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "command: required")
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	s.invalidateForkTag(atespace, id)
	s.touchSessionTTL(atespace, id)
	defer s.touchSessionTTL(atespace, id)
	rec, err := s.store.GetSession(ctx, atespace, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "session %q not found in atespace %q", id, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting session: %v", err)
	}
	taskName := s.resolveTaskName(ctx, rec)
	storedTask, err := s.store.GetTask(ctx, atespace, taskName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "task for session %q not found", id)
		}
		return nil, status.Errorf(codes.Internal, "getting session task: %v", err)
	}
	if !storedTask.GetSpec().GetDebug() {
		return nil, status.Errorf(codes.FailedPrecondition, "session %q was not created with debug enabled", id)
	}

	s.cancelIdleTimer(atespace, id)
	liveTask, err := s.tasks.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: atespace, Name: taskName})
	if err != nil {
		return nil, err
	}
	resumed := false
	if liveTask.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_RUNNING {
		if _, err := s.tasks.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: atespace, Name: taskName}); err != nil {
			return nil, fmt.Errorf("resuming task for session %s: %w", id, err)
		}
		resumed = true
	}
	defer func() {
		if resumed || rec.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE {
			if st, lErr := s.loadState(context.WithoutCancel(ctx), rec); lErr == nil {
				s.scheduleIdleSuspend(atespace, id, rec.Version, st)
			}
		}
	}()

	cwd := req.GetCwd()
	if cwd == "" {
		cwd = v1alpha1.DefaultWorkspacePath
	}
	var stdout, stderr bytes.Buffer
	opts := guest.ExecOptions{
		Command: req.GetCommand(),
		Cwd:     cwd,
		Env:     req.GetEnv(),
		Stdout:  &stdout,
		Stderr:  &stderr,
	}
	if len(req.GetStdin()) > 0 {
		opts.Stdin = bytes.NewReader(req.GetStdin())
	}
	code, err := s.execActor(ctx, atespace, taskName, opts)
	if err != nil {
		return nil, err
	}
	return &v1alpha1.ExecSessionResponse{
		ExitCode: int32(code),
		Stdout:   stdout.Bytes(),
		Stderr:   stderr.Bytes(),
	}, nil
}

func (s *UniharnessServer) idleSuspendGraceFor(state harnessState) time.Duration {
	if state.IdleSuspendSeconds != nil {
		sec := *state.IdleSuspendSeconds
		if sec < 0 {
			return -time.Second
		}
		return time.Duration(sec) * time.Second
	}
	return s.idleSuspendGrace
}

func (s *UniharnessServer) cancelIdleTimer(atespace, id string) {
	key := sessionKey(atespace, id)
	s.mu.Lock()
	s.idleGen[key]++
	if t, ok := s.idleTimers[key]; ok {
		t.Stop()
		delete(s.idleTimers, key)
	}
	s.mu.Unlock()
}

func (s *UniharnessServer) isIdleGenCurrent(key string, gen uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed && s.idleGen[key] == gen
}

func (s *UniharnessServer) scheduleIdleSuspend(atespace, id string, expectedVersion int64, state harnessState) {
	grace := s.idleSuspendGraceFor(state)
	if grace < 0 {
		return
	}
	key := sessionKey(atespace, id)
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.idleGen[key]++
	gen := s.idleGen[key]
	if old, ok := s.idleTimers[key]; ok {
		old.Stop()
		delete(s.idleTimers, key)
	}
	if grace == 0 {
		s.wg.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.wg.Done()
			s.suspendIfStillIdle(atespace, id, expectedVersion, gen)
		}()
		return
	}
	var timer *time.Timer
	timer = time.AfterFunc(grace, func() {
		s.mu.Lock()
		if s.closed || s.idleTimers[key] != timer {
			s.mu.Unlock()
			return
		}
		delete(s.idleTimers, key)
		s.wg.Add(1)
		s.mu.Unlock()
		defer s.wg.Done()
		s.suspendIfStillIdle(atespace, id, expectedVersion, gen)
	})
	s.idleTimers[key] = timer
	s.mu.Unlock()
}

func (s *UniharnessServer) suspendIfStillIdle(atespace, id string, expectedVersion int64, expectedGen uint64) {
	key := sessionKey(atespace, id)
	if !s.isIdleGenCurrent(key, expectedGen) {
		return
	}
	lockCtx, cancelLock := context.WithTimeout(context.Background(), 5*time.Second)
	unlock, err := s.locker.Lock(lockCtx, "Session", atespace, id)
	cancelLock()
	if err != nil {
		return
	}
	defer unlock()
	if !s.isIdleGenCurrent(key, expectedGen) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	rec, err := s.store.GetSession(ctx, atespace, id)
	cancel()
	if err != nil || rec.Session.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE || rec.Version != expectedVersion {
		return
	}
	taskName := s.resolveTaskName(context.Background(), rec)
	s.suspendTask(atespace, id, taskName)
}

// SetBudget configures a hard token budget ceiling for atespace (0 disables the
// cap) and resets the accumulated usage counters for that atespace.
func (s *UniharnessServer) SetBudget(atespace string, maxTokens int64) {
	space := atespaceOrDefault(atespace)
	s.budgetMu.Lock()
	defer s.budgetMu.Unlock()
	if maxTokens <= 0 {
		delete(s.budgetLimit, space)
	} else {
		s.budgetLimit[space] = maxTokens
	}
	s.budgetUsed[space] = 0
	s.budgetReserved[space] = 0
}

// TokensUsed returns the total committed plus currently reserved tokens for atespace.
func (s *UniharnessServer) TokensUsed(atespace string) int64 {
	space := atespaceOrDefault(atespace)
	s.budgetMu.Lock()
	defer s.budgetMu.Unlock()
	return s.budgetUsed[space] + s.budgetReserved[space]
}

func (s *UniharnessServer) reserveBudget(space string, estimated int64) error {
	s.budgetMu.Lock()
	defer s.budgetMu.Unlock()
	limit := s.budgetLimit[space]
	if limit > 0 {
		cur := s.budgetUsed[space] + s.budgetReserved[space]
		if (estimated > 0 && cur+estimated > limit) || (estimated == 0 && cur >= limit) {
			return status.Errorf(codes.ResourceExhausted, "atespace %q token budget exceeded (%d/%d)", space, cur, limit)
		}
	}
	if estimated > 0 {
		s.budgetReserved[space] += estimated
	}
	return nil
}

func (s *UniharnessServer) releaseBudget(space string, reserved int64) {
	if reserved <= 0 {
		return
	}
	s.budgetMu.Lock()
	s.budgetReserved[space] = max(0, s.budgetReserved[space]-reserved)
	s.budgetMu.Unlock()
}

func (s *UniharnessServer) reconcileBudget(space string, reserved, actual int64) {
	s.budgetMu.Lock()
	if reserved > 0 {
		s.budgetReserved[space] = max(0, s.budgetReserved[space]-reserved)
	}
	if actual > 0 {
		s.budgetUsed[space] += actual
	}
	s.budgetMu.Unlock()
}

func (s *UniharnessServer) suspendTask(atespace, id, taskName string) {
	if taskName == "" {
		taskName = SessionTaskName(id)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := s.tasks.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{
		Atespace: atespace,
		Name:     taskName,
	}); err != nil && status.Code(err) != codes.NotFound {
		slog.Warn("suspending idle session task", "atespace", atespace, "session", id, "task", taskName, "error", err)
	}
}

func (s *UniharnessServer) subscribe(atespace, id string) (<-chan struct{}, func()) {
	key := sessionKey(atespace, id)
	ch := make(chan struct{}, 1)
	s.mu.Lock()
	if s.subscribers[key] == nil {
		s.subscribers[key] = make(map[chan struct{}]struct{})
	}
	s.subscribers[key][ch] = struct{}{}
	s.mu.Unlock()
	return ch, func() {
		s.mu.Lock()
		delete(s.subscribers[key], ch)
		if len(s.subscribers[key]) == 0 {
			delete(s.subscribers, key)
		}
		s.mu.Unlock()
	}
}

func (s *UniharnessServer) notifySubscribers(atespace, id string) {
	key := sessionKey(atespace, id)
	s.mu.Lock()
	for ch := range s.subscribers[key] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
}
