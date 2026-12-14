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
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/metadata"
	"github.com/google/ax/internal/model"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	gmetadata "google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	// uniharnessBinary is the ax-server binary path inside Dockerfile.uniharness.
	uniharnessBinary = "/usr/local/bin/ax-server"
	// sessionTaskPrefix prefixes every per-session Task name.
	sessionTaskPrefix = "session-"
	// defaultAgentName is the harness used when CreateSessionRequest.agent is empty.
	defaultAgentName = "agy"
	// defaultStartupTimeout bounds how long Send waits for uniharness inside a
	// newly resumed Task to begin accepting AgentService RPCs.
	defaultStartupTimeout = 15 * time.Second
	// defaultEventPollInterval is how often StreamEvents polls the store for
	// updates written by another ax-server replica.
	defaultEventPollInterval = time.Second
	// defaultReconnectBaseDelay is the initial backoff between watchSession
	// reconnect attempts after a transient stream error.
	defaultReconnectBaseDelay = 200 * time.Millisecond
	// defaultReconnectMaxDelay caps watchSession reconnect backoff.
	defaultReconnectMaxDelay = 5 * time.Second
	// defaultMaxReconnectFailures is how many consecutive failed reconnect
	// attempts (with no events received) watchSession tolerates before
	// reconciling the session to IDLE and suspending its Task.
	defaultMaxReconnectFailures = 10
	// defaultIdleDrainTimeout bounds how long watchSession waits for buffered
	// replay events when the live uniharness session already reports IDLE.
	defaultIdleDrainTimeout = 250 * time.Millisecond
	// defaultCompactionDrainTimeout bounds draining compaction events from
	// uniharness after CompactSession completes.
	defaultCompactionDrainTimeout = 5 * time.Second
	// defaultRecoverPageSize is the ListTasks page size used by Recover.
	defaultRecoverPageSize = 1000
	// maxCASRetries bounds optimistic-concurrency retries against the store.
	maxCASRetries = 16
)

// uniharnessState is persisted in the store's opaque session state column so
// uniharness's remote event cursor stays decoupled from the store's local
// event sequence numbers.
type uniharnessState struct {
	RemoteSeq int64 `json:"remote_seq"`
}

type watcherEntry struct {
	cancel context.CancelFunc
}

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
}

// TaskLifecycle is the subset of ax-server's Task and Gateway RPCs that
// UniharnessServer uses to create, list, resume, suspend, and delete
// per-session Tasks.
type TaskLifecycle interface {
	CreateTask(ctx context.Context, req *v1alpha1.CreateTaskRequest) (*v1alpha1.Task, error)
	ListTasks(ctx context.Context, req *v1alpha1.ListTasksRequest) (*v1alpha1.ListTasksResponse, error)
	ResumeTask(ctx context.Context, req *v1alpha1.ResumeTaskRequest) (*v1alpha1.Task, error)
	SuspendTask(ctx context.Context, req *v1alpha1.SuspendTaskRequest) (*v1alpha1.Task, error)
	DeleteTask(ctx context.Context, req *v1alpha1.DeleteTaskRequest) (*emptypb.Empty, error)
	GetGateway(ctx context.Context, req *v1alpha1.GetGatewayRequest) (*v1alpha1.Gateway, error)
	CreateGateway(ctx context.Context, req *v1alpha1.CreateGatewayRequest) (*v1alpha1.Gateway, error)
}

// ActorDialer opens an AgentServiceClient routed to a session's Task actor.
type ActorDialer func(ctx context.Context, atespace, taskName string) (client v1alpha1.AgentServiceClient, closeFn func(), err error)

// UniharnessOptions configures a UniharnessServer.
type UniharnessOptions struct {
	// Image is the digest-pinned container image containing uniharness
	// (Dockerfile.uniharness).
	Image string
	// RouterURL is the atenet-router base URL (for example
	// https://atenet-router.ate-system.svc.cluster.local:443). Ignored when
	// DialActor is set.
	RouterURL string
	// RouterTLS is the TLS configuration used when RouterURL is https://.
	RouterTLS *tls.Config
	// DialActor overrides how UniharnessServer connects to a session's Task
	// actor (used in unit tests).
	DialActor ActorDialer
	// StartupTimeout bounds how long Send waits for uniharness inside a resumed
	// Task to accept its first RPC.
	StartupTimeout time.Duration
	// PollInterval overrides how often StreamEvents polls the store.
	PollInterval time.Duration
}

// UniharnessServer serves ax.v1alpha1.AgentService by running uniharness in a
// per-session AX Task (session-<uuid>). It owns the session and Task lifecycle:
// creating the Task, resuming it on input, persisting streamed events,
// suspending it when the session goes idle, deleting it on DeleteSession, and
// recovering active sessions after an ax-server restart.
type UniharnessServer struct {
	v1alpha1.UnimplementedAgentServiceServer

	store                store.Store
	tasks                TaskLifecycle
	image                string
	dial                 ActorDialer
	startupTimeout       time.Duration
	pollInterval         time.Duration
	reconnectBaseDelay   time.Duration
	reconnectMaxDelay    time.Duration
	maxReconnectFailures int
	idleDrainTimeout     time.Duration

	mu          sync.Mutex
	watchers    map[string]*watcherEntry
	subscribers map[string]map[chan struct{}]struct{}
	wg          sync.WaitGroup
}

// SessionTaskName returns the Task name for sessionID. Because sessionID is a
// canonical UUID, the result is always a valid 44-character RFC 1123 label.
func SessionTaskName(sessionID string) string {
	return sessionTaskPrefix + strings.ToLower(sessionID)
}

// NewUniharnessServer constructs a UniharnessServer backed by s and tasks.
func NewUniharnessServer(s store.Store, tasks TaskLifecycle, opts UniharnessOptions) *UniharnessServer {
	dial := opts.DialActor
	if dial == nil {
		dial = newRouterDialer(opts.RouterURL, opts.RouterTLS)
	}
	startupTimeout := opts.StartupTimeout
	if startupTimeout <= 0 {
		startupTimeout = defaultStartupTimeout
	}
	pollInterval := opts.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultEventPollInterval
	}
	return &UniharnessServer{
		store:                s,
		tasks:                tasks,
		image:                opts.Image,
		dial:                 dial,
		startupTimeout:       startupTimeout,
		pollInterval:         pollInterval,
		reconnectBaseDelay:   defaultReconnectBaseDelay,
		reconnectMaxDelay:    defaultReconnectMaxDelay,
		maxReconnectFailures: defaultMaxReconnectFailures,
		idleDrainTimeout:     defaultIdleDrainTimeout,
		watchers:             make(map[string]*watcherEntry),
		subscribers:          make(map[string]map[chan struct{}]struct{}),
	}
}

// Close cancels all background session watchers and waits for them to exit.
func (s *UniharnessServer) Close() {
	s.mu.Lock()
	for k, entry := range s.watchers {
		entry.cancel()
		delete(s.watchers, k)
	}
	s.mu.Unlock()
	s.wg.Wait()
}

// Recover scans existing session Tasks after an ax-server restart, re-attaching
// event watchers to sessions left RUNNING and suspending idle sessions whose
// Tasks are still running.
func (s *UniharnessServer) Recover(ctx context.Context) error {
	var pageToken string
	for {
		resp, err := s.tasks.ListTasks(ctx, &v1alpha1.ListTasksRequest{
			Atespace:  "*",
			PageSize:  defaultRecoverPageSize,
			PageToken: pageToken,
		})
		if err != nil {
			return fmt.Errorf("listing tasks for session recovery: %w", err)
		}
		for _, t := range resp.GetTasks() {
			name := t.GetMetadata().GetName()
			if !strings.HasPrefix(name, sessionTaskPrefix) {
				continue
			}
			sessionID := strings.TrimPrefix(name, sessionTaskPrefix)
			if err := uuid.Validate(sessionID); err != nil {
				continue
			}
			atespace := atespaceOrDefault(t.GetMetadata().GetAtespace())
			rec, err := s.store.GetSession(ctx, atespace, sessionID)
			if err != nil {
				continue
			}
			switch rec.Session.GetState() {
			case v1alpha1.SessionState_SESSION_STATE_RUNNING:
				s.ensureWatcher(atespace, sessionID)
			case v1alpha1.SessionState_SESSION_STATE_IDLE:
				if st := t.GetStatus().GetState(); st == v1alpha1.TaskState_TASK_STATE_RUNNING || st == v1alpha1.TaskState_TASK_STATE_RESUMING {
					s.suspendTask(atespace, sessionID)
				}
			}
		}
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			break
		}
	}
	return nil
}

func newRouterDialer(routerURL string, tlsCfg *tls.Config) ActorDialer {
	useTLS := strings.HasPrefix(routerURL, "https://")
	target := strings.TrimPrefix(strings.TrimPrefix(routerURL, "https://"), "http://")
	return func(_ context.Context, atespace, taskName string) (v1alpha1.AgentServiceClient, func(), error) {
		if target == "" {
			return nil, nil, status.Error(codes.FailedPrecondition, "router URL is not configured")
		}
		creds := insecure.NewCredentials()
		if useTLS {
			if tlsCfg != nil {
				creds = credentials.NewTLS(tlsCfg.Clone())
			} else {
				creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
			}
		}
		targetActor := atespace + "/" + taskName
		conn, err := grpc.NewClient(target,
			grpc.WithTransportCredentials(creds),
			grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				ctx = gmetadata.AppendToOutgoingContext(ctx, "ate-target-actor", targetActor)
				return invoker(ctx, method, req, reply, cc, opts...)
			}),
			grpc.WithChainStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
				ctx = gmetadata.AppendToOutgoingContext(ctx, "ate-target-actor", targetActor)
				return streamer(ctx, desc, cc, method, opts...)
			}),
		)
		if err != nil {
			return nil, nil, status.Errorf(codes.Unavailable, "dialing actor %s: %v", targetActor, err)
		}
		return v1alpha1.NewAgentServiceClient(conn), func() { _ = conn.Close() }, nil
	}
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
// record and its backing Task (in Suspended state until the first Send).
func (s *UniharnessServer) CreateSession(ctx context.Context, req *v1alpha1.CreateSessionRequest) (*v1alpha1.Session, error) {
	if s.image == "" {
		return nil, status.Error(codes.FailedPrecondition, "uniharness image is not configured")
	}
	if req == nil {
		req = &v1alpha1.CreateSessionRequest{}
	}
	if errs := apivalidation.Validate_CreateSessionRequest(ctx, operation.Operation{Type: operation.Create}, nil, req, nil); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	if errs := validation.IsDNS1123Label(atespace); len(errs) > 0 {
		return nil, status.Errorf(codes.InvalidArgument, "atespace: %s", strings.Join(errs, "; "))
	}
	agentName := req.GetAgent()
	if agentName == "" {
		agentName = defaultAgentName
	}
	profile, ok := supportedAgents[agentName]
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "agent: unsupported agent %q (want agy, claude, or codex)", agentName)
	}
	id := req.GetSessionId()
	if id == "" {
		id = uuid.NewString()
	} else if err := uuid.Validate(id); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "session_id: must be a UUID, got %q", id)
	}

	now := timestamppb.Now()
	rec := &store.SessionRecord{Session: &v1alpha1.Session{
		Id:         id,
		Atespace:   atespace,
		State:      v1alpha1.SessionState_SESSION_STATE_IDLE,
		CreateTime: now,
		UpdateTime: now,
	}}
	if err := s.store.CreateSession(ctx, rec, nil, marshalState(uniharnessState{})); err != nil {
		if errors.Is(err, store.ErrConflict) {
			return nil, status.Errorf(codes.AlreadyExists, "session %q already exists", id)
		}
		return nil, status.Errorf(codes.Internal, "creating session: %v", err)
	}

	taskName := SessionTaskName(id)
	cmd := []string{
		uniharnessBinary,
		"uniharness",
		"-addr", metadata.DefaultAgentServiceAddr,
		"-agent", profile.name,
		"-config-dir", "/workspace/.uniharness",
		"-workdir", "/workspace",
	}
	var gwRef *v1alpha1.GatewayRef
	if req.GetGateway() != nil {
		gwRef = req.GetGateway()
	} else {
		if err := s.ensureDefaultGateway(ctx, atespace, profile); err != nil {
			_ = s.store.DeleteSession(context.WithoutCancel(ctx), atespace, id)
			return nil, err
		}
		gwRef = &v1alpha1.GatewayRef{Name: profile.gatewayName}
	}
	task := &v1alpha1.Task{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindTask,
		Metadata: &v1alpha1.ObjectMeta{
			Name:     taskName,
			Atespace: atespace,
		},
		Spec: &v1alpha1.TaskSpec{
			Profile:  &v1alpha1.Profile{Image: s.image},
			Commands: cmd,
			Gateway:  gwRef,
			Env: []*v1alpha1.EnvVar{
				// The egress Gateway replaces the API key header with the real
				// Secret outside the sandbox; the placeholder enables API-key
				// auth in the harness without exposing credentials inside the
				// sandbox.
				{Name: profile.envVar, Value: "placeholder"},
				// Opt the runner into proxying /ax.v1alpha1.AgentService/ to
				// the in-sandbox uniharness process.
				{Name: "AX_AGENT_ADDR", Value: metadata.DefaultAgentServiceAddr},
			},
			SessionId: id,
		},
	}
	if _, err := s.tasks.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: task}); err != nil {
		_ = s.store.DeleteSession(context.WithoutCancel(ctx), atespace, id)
		return nil, fmt.Errorf("creating task for session %s: %w", id, err)
	}
	return rec.Session, nil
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

// Send implements v1alpha1.AgentServiceServer. It atomically marks the session
// RUNNING, resumes its Task, forwards the input to uniharness, and starts an
// event watcher that suspends the Task once the session goes idle.
func (s *UniharnessServer) Send(ctx context.Context, req *v1alpha1.SendRequest) (*v1alpha1.Session, error) {
	id := req.GetSessionId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id: required")
	}
	input := req.GetInput().GetText()
	if strings.TrimSpace(input) == "" {
		return nil, status.Error(codes.InvalidArgument, "input.text: must not be blank")
	}
	atespace := atespaceOrDefault(req.GetAtespace())

	rec, err := s.acquireRunning(ctx, atespace, id)
	if err != nil {
		return nil, err
	}
	resumed := false
	rollback := func() {
		if resumed {
			s.suspendTask(atespace, id)
		}
		s.releaseRunning(atespace, id)
	}

	taskName := SessionTaskName(id)
	if _, err := s.tasks.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: atespace, Name: taskName}); err != nil {
		rollback()
		return nil, fmt.Errorf("resuming task for session %s: %w", id, err)
	}
	resumed = true

	client, closeFn, err := s.dial(ctx, atespace, taskName)
	if err != nil {
		rollback()
		return nil, err
	}
	defer closeFn()

	// Ensure the session exists inside uniharness (idempotent across restores).
	created, err := s.ensureRemoteSession(ctx, client, atespace, id)
	if err != nil {
		rollback()
		return nil, err
	}
	if created {
		if st, err := s.loadState(ctx, atespace, id); err == nil && st.RemoteSeq > 0 {
			if err := s.resetRemoteSeq(ctx, atespace, id); err != nil {
				rollback()
				return nil, status.Errorf(codes.Internal, "resetting remote event cursor: %v", err)
			}
		}
	}

	sess, err := client.Send(ctx, &v1alpha1.SendRequest{
		Atespace:       atespace,
		SessionId:      id,
		Input:          req.GetInput(),
		PermissionMode: req.GetPermissionMode(),
	})
	if err != nil {
		rollback()
		return nil, err
	}

	s.ensureWatcher(atespace, id)

	out := proto.CloneOf(rec.Session)
	out.PendingPermissions = sess.GetPendingPermissions()
	return out, nil
}

func (s *UniharnessServer) ensureRemoteSession(ctx context.Context, client v1alpha1.AgentServiceClient, atespace, id string) (created bool, err error) {
	deadline := time.Now().Add(s.startupTimeout)
	for {
		_, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
			Atespace:  atespace,
			SessionId: id,
		})
		if err == nil {
			return true, nil
		}
		if status.Code(err) == codes.AlreadyExists {
			return false, nil
		}
		if status.Code(err) != codes.Unavailable || time.Now().After(deadline) {
			return false, err
		}
		select {
		case <-ctx.Done():
			return false, status.FromContextError(ctx.Err()).Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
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
	sess := proto.CloneOf(rec.Session)
	if sess.GetState() == v1alpha1.SessionState_SESSION_STATE_RUNNING {
		if client, closeFn, err := s.dial(ctx, atespace, SessionTaskName(id)); err == nil {
			live, liveErr := client.GetSession(ctx, &v1alpha1.GetSessionRequest{Atespace: atespace, SessionId: id})
			closeFn()
			if liveErr == nil {
				// Preserve control-plane atespace, timestamps, and state so
				// GetSession never reports IDLE before SuspendTask completes.
				sess.PendingPermissions = live.GetPendingPermissions()
			}
		}
	}
	return sess, nil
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
	rec, err := s.store.GetSession(ctx, atespace, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return status.Errorf(codes.NotFound, "session %q not found in atespace %q", id, atespace)
		}
		return status.Errorf(codes.Internal, "getting session: %v", err)
	}
	created := rec.Session.GetCreateTime()

	ch, unsub := s.subscribe(atespace, id)
	defer unsub()

	since := req.GetSinceSeq()
	ticker := time.NewTicker(s.pollInterval)
	defer ticker.Stop()

	for {
		cur, err := s.store.GetSession(ctx, atespace, id)
		switch {
		case errors.Is(err, store.ErrNotFound), err == nil && !proto.Equal(created, cur.Session.GetCreateTime()):
			return stream.Send(&v1alpha1.Event{
				Seq:  since + 1,
				Time: timestamppb.Now(),
				Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{
					State: v1alpha1.SessionState_SESSION_STATE_CLOSED,
				}},
			})
		case err != nil:
			if ctx.Err() != nil {
				return nil
			}
			return status.Errorf(codes.Internal, "getting session: %v", err)
		}

		if cur.LastSeq > since {
			events, err := s.store.ListSessionEvents(ctx, atespace, id, since)
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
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
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ch:
		case <-ticker.C:
		}
	}
}

// Cancel implements v1alpha1.AgentServiceServer.
func (s *UniharnessServer) Cancel(ctx context.Context, req *v1alpha1.CancelRequest) (*emptypb.Empty, error) {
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
	if rec.Session.GetState() != v1alpha1.SessionState_SESSION_STATE_RUNNING {
		return nil, status.Errorf(codes.FailedPrecondition, "session %q is not running", id)
	}
	client, closeFn, err := s.dial(ctx, atespace, SessionTaskName(id))
	if err != nil {
		return nil, err
	}
	defer closeFn()
	return client.Cancel(ctx, &v1alpha1.CancelRequest{Atespace: atespace, SessionId: id})
}

// AnswerPermission implements v1alpha1.AgentServiceServer.
func (s *UniharnessServer) AnswerPermission(ctx context.Context, req *v1alpha1.AnswerPermissionRequest) (*emptypb.Empty, error) {
	id := req.GetSessionId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id: required")
	}
	if req.GetId() == "" {
		return nil, status.Error(codes.InvalidArgument, "id: required")
	}
	if req.GetDecision() != v1alpha1.PermissionDecision_PERMISSION_DECISION_ALLOW &&
		req.GetDecision() != v1alpha1.PermissionDecision_PERMISSION_DECISION_DENY {
		return nil, status.Error(codes.InvalidArgument, "decision must be ALLOW or DENY")
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	rec, err := s.store.GetSession(ctx, atespace, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "session %q not found in atespace %q", id, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting session: %v", err)
	}
	if rec.Session.GetState() != v1alpha1.SessionState_SESSION_STATE_RUNNING {
		return nil, status.Errorf(codes.FailedPrecondition, "session %q is not running", id)
	}
	client, closeFn, err := s.dial(ctx, atespace, SessionTaskName(id))
	if err != nil {
		return nil, err
	}
	defer closeFn()
	return client.AnswerPermission(ctx, &v1alpha1.AnswerPermissionRequest{
		Atespace:  atespace,
		SessionId: id,
		Id:        req.GetId(),
		Decision:  req.GetDecision(),
		Message:   req.GetMessage(),
	})
}

// CompactSession implements v1alpha1.AgentServiceServer.
func (s *UniharnessServer) CompactSession(ctx context.Context, req *v1alpha1.CompactSessionRequest) (*v1alpha1.CompactionResponse, error) {
	id := req.GetSessionId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id: required")
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	if _, err := s.acquireRunning(ctx, atespace, id); err != nil {
		return nil, err
	}

	resumed := false
	rollback := func() {
		if resumed {
			s.suspendTask(atespace, id)
		}
		s.releaseRunning(atespace, id)
	}

	taskName := SessionTaskName(id)
	if _, err := s.tasks.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: atespace, Name: taskName}); err != nil {
		rollback()
		return nil, fmt.Errorf("resuming task for compaction: %w", err)
	}
	resumed = true

	client, closeFn, err := s.dial(ctx, atespace, taskName)
	if err != nil {
		rollback()
		return nil, err
	}
	var closeOnce sync.Once
	closeClient := func() { closeOnce.Do(closeFn) }
	defer closeClient()

	created, err := s.ensureRemoteSession(ctx, client, atespace, id)
	if err != nil {
		rollback()
		return nil, err
	}
	if created {
		if st, err := s.loadState(ctx, atespace, id); err == nil && st.RemoteSeq > 0 {
			_ = s.resetRemoteSeq(ctx, atespace, id)
		}
	}

	st, err := s.loadState(ctx, atespace, id)
	if err != nil {
		rollback()
		return nil, status.Errorf(codes.Internal, "reading session state: %v", err)
	}

	resp, err := client.CompactSession(ctx, &v1alpha1.CompactSessionRequest{Atespace: atespace, SessionId: id})
	if err != nil {
		if ctx.Err() != nil {
			cancelCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			_, _ = client.Cancel(cancelCtx, &v1alpha1.CancelRequest{Atespace: atespace, SessionId: id})
			cancel()
		}
		closeClient()
		rollback()
		return nil, err
	}

	// Drain compaction events while the Task is still running so remote_seq
	// advances past compaction's IDLE event before the next Send.
	drainCtx, drainCancel := context.WithTimeout(context.Background(), defaultCompactionDrainTimeout)
	drained, maxRemoteSeq, drainErr := drainCompactionEvents(drainCtx, client, atespace, id, st.RemoteSeq)
	drainCancel()
	if drainErr != nil {
		slog.Warn("draining compaction events", "atespace", atespace, "session", id, "error", drainErr)
	}
	closeClient()

	// Suspend the backing Task before publishing IDLE so an immediate next
	// Send does not race ResumeTask against SuspendTask.
	s.suspendTask(atespace, id)

	s.finishCompaction(atespace, id, drained, maxRemoteSeq)
	return resp, nil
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
	rec, err := s.store.GetSession(ctx, atespace, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "session %q not found in atespace %q", id, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting session: %v", err)
	}

	s.stopWatcher(atespace, id)

	taskName := SessionTaskName(id)
	if rec.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_RUNNING {
		notifyCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		if client, closeFn, err := s.dial(notifyCtx, atespace, taskName); err == nil {
			_, _ = client.DeleteSession(notifyCtx, &v1alpha1.DeleteSessionRequest{Atespace: atespace, SessionId: id})
			closeFn()
		}
		cancel()
	}

	// Publish CLOSED before deleting so active StreamEvents clients terminate cleanly.
	for range maxCASRetries {
		cur, getErr := s.store.GetSession(ctx, atespace, id)
		if getErr != nil {
			break
		}
		if cur.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_CLOSED {
			break
		}
		now := timestamppb.Now()
		cur.Session.State = v1alpha1.SessionState_SESSION_STATE_CLOSED
		cur.Session.UpdateTime = now
		updErr := s.store.UpdateSession(ctx, cur, []*v1alpha1.Event{{
			Time: now,
			Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{State: v1alpha1.SessionState_SESSION_STATE_CLOSED}},
		}}, nil)
		if updErr == nil || !errors.Is(updErr, store.ErrConflict) {
			break
		}
	}
	s.notifySubscribers(atespace, id)

	if _, err := s.tasks.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Atespace: atespace, Name: taskName}); err != nil && status.Code(err) != codes.NotFound {
		return nil, fmt.Errorf("deleting task %s/%s: %w", atespace, taskName, err)
	}
	if err := s.store.DeleteSession(ctx, atespace, id); err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.Internal, "deleting session: %v", err)
	}
	s.notifySubscribers(atespace, id)
	return &emptypb.Empty{}, nil
}

func (s *UniharnessServer) acquireRunning(ctx context.Context, atespace, id string) (*store.SessionRecord, error) {
	for range maxCASRetries {
		rec, err := s.store.GetSession(ctx, atespace, id)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil, status.Errorf(codes.NotFound, "session %q not found in atespace %q", id, atespace)
			}
			return nil, status.Errorf(codes.Internal, "getting session: %v", err)
		}
		switch rec.Session.GetState() {
		case v1alpha1.SessionState_SESSION_STATE_RUNNING:
			return nil, status.Errorf(codes.FailedPrecondition, "session %q is already running", id)
		case v1alpha1.SessionState_SESSION_STATE_CLOSED:
			return nil, status.Errorf(codes.FailedPrecondition, "session %q is closed", id)
		}
		rec.Session.State = v1alpha1.SessionState_SESSION_STATE_RUNNING
		rec.Session.UpdateTime = timestamppb.Now()
		err = s.store.UpdateSession(ctx, rec, nil, nil)
		if err == nil {
			s.notifySubscribers(atespace, id)
			return rec, nil
		}
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "session %q not found in atespace %q", id, atespace)
		}
		if errors.Is(err, store.ErrConflict) {
			continue
		}
		return nil, status.Errorf(codes.Internal, "updating session state: %v", err)
	}
	return nil, status.Errorf(codes.Aborted, "session %q contended while transitioning to RUNNING", id)
}

func (s *UniharnessServer) releaseRunning(atespace, id string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for range maxCASRetries {
		rec, err := s.store.GetSession(ctx, atespace, id)
		if err != nil {
			return
		}
		if rec.Session.GetState() != v1alpha1.SessionState_SESSION_STATE_RUNNING {
			return
		}
		rec.Session.State = v1alpha1.SessionState_SESSION_STATE_IDLE
		rec.Session.UpdateTime = timestamppb.Now()
		err = s.store.UpdateSession(ctx, rec, nil, nil)
		if err == nil {
			s.notifySubscribers(atespace, id)
			return
		}
		if !errors.Is(err, store.ErrConflict) {
			slog.Warn("rolling back session state to IDLE", "atespace", atespace, "session", id, "error", err)
			return
		}
	}
}

func marshalState(st uniharnessState) []byte {
	b, err := json.Marshal(st)
	if err != nil {
		return []byte(`{"remote_seq":0}`)
	}
	return b
}

func (s *UniharnessServer) loadState(ctx context.Context, atespace, id string) (uniharnessState, error) {
	raw, err := s.store.GetSessionState(ctx, atespace, id)
	if err != nil {
		return uniharnessState{}, err
	}
	if len(raw) == 0 {
		return uniharnessState{}, nil
	}
	var st uniharnessState
	if err := json.Unmarshal(raw, &st); err != nil {
		return uniharnessState{}, fmt.Errorf("decoding session state: %w", err)
	}
	return st, nil
}

func (s *UniharnessServer) resetRemoteSeq(ctx context.Context, atespace, id string) error {
	for range maxCASRetries {
		rec, err := s.store.GetSession(ctx, atespace, id)
		if err != nil {
			return err
		}
		err = s.store.UpdateSession(ctx, rec, nil, marshalState(uniharnessState{RemoteSeq: 0}))
		if err == nil {
			return nil
		}
		if errors.Is(err, store.ErrConflict) {
			continue
		}
		return err
	}
	return store.ErrConflict
}

func drainCompactionEvents(ctx context.Context, client v1alpha1.AgentServiceClient, atespace, id string, since int64) ([]*v1alpha1.Event, int64, error) {
	stream, err := client.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{
		Atespace:  atespace,
		SessionId: id,
		SinceSeq:  since,
	})
	if err != nil {
		return nil, since, err
	}
	maxSeq := since
	var drained []*v1alpha1.Event
	for {
		ev, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return drained, maxSeq, nil
			}
			return drained, maxSeq, err
		}
		if ev.GetSeq() <= maxSeq {
			continue
		}
		maxSeq = ev.GetSeq()
		drained = append(drained, ev)
		if st := ev.GetState(); st != nil {
			if (st.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE && st.GetCompaction()) ||
				st.GetState() == v1alpha1.SessionState_SESSION_STATE_CLOSED {
				return drained, maxSeq, nil
			}
		}
	}
}

func (s *UniharnessServer) finishCompaction(atespace, id string, drained []*v1alpha1.Event, maxRemoteSeq int64) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for range maxCASRetries {
		rec, err := s.store.GetSession(ctx, atespace, id)
		if err != nil {
			return
		}
		if rec.Session.GetState() != v1alpha1.SessionState_SESSION_STATE_RUNNING {
			return
		}
		stored, err := s.loadState(ctx, atespace, id)
		if err != nil {
			slog.Warn("reading session state after compaction", "atespace", atespace, "session", id, "error", err)
			return
		}
		var toAppend []*v1alpha1.Event
		newRemoteSeq := stored.RemoteSeq
		for _, ev := range drained {
			if ev.GetSeq() > stored.RemoteSeq {
				toAppend = append(toAppend, proto.CloneOf(ev))
				if ev.GetSeq() > newRemoteSeq {
					newRemoteSeq = ev.GetSeq()
				}
			}
		}
		if maxRemoteSeq > newRemoteSeq {
			newRemoteSeq = maxRemoteSeq
		}
		rec.Session.State = v1alpha1.SessionState_SESSION_STATE_IDLE
		rec.Session.UpdateTime = timestamppb.Now()
		var stateBytes []byte
		if newRemoteSeq > stored.RemoteSeq {
			stateBytes = marshalState(uniharnessState{RemoteSeq: newRemoteSeq})
		}
		err = s.store.UpdateSession(ctx, rec, toAppend, stateBytes)
		if err == nil {
			s.notifySubscribers(atespace, id)
			return
		}
		if !errors.Is(err, store.ErrConflict) {
			slog.Warn("persisting compaction completion", "atespace", atespace, "session", id, "error", err)
			return
		}
	}
}

func (s *UniharnessServer) ensureWatcher(atespace, id string) {
	key := sessionKey(atespace, id)
	s.mu.Lock()
	if _, exists := s.watchers[key]; exists {
		s.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	entry := &watcherEntry{cancel: cancel}
	s.watchers[key] = entry
	s.wg.Add(1)
	s.mu.Unlock()

	go func() {
		defer s.wg.Done()
		defer func() {
			s.mu.Lock()
			if s.watchers[key] == entry {
				delete(s.watchers, key)
			}
			s.mu.Unlock()
		}()
		s.watchSession(ctx, atespace, id)
	}()
}

func (s *UniharnessServer) stopWatcher(atespace, id string) {
	key := sessionKey(atespace, id)
	s.mu.Lock()
	if entry, ok := s.watchers[key]; ok {
		entry.cancel()
		delete(s.watchers, key)
	}
	s.mu.Unlock()
}

func (s *UniharnessServer) watchSession(ctx context.Context, atespace, id string) {
	consecutiveFailures := 0
	for {
		if ctx.Err() != nil {
			return
		}
		rec, err := s.store.GetSession(ctx, atespace, id)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) || ctx.Err() != nil {
				return
			}
			consecutiveFailures++
			if consecutiveFailures >= s.maxReconnectFailures {
				slog.Warn("giving up watching session after store errors", "atespace", atespace, "session", id, "error", err)
				return
			}
			if !sleepContext(ctx, s.reconnectDelay(consecutiveFailures)) {
				return
			}
			continue
		}
		if rec.Session.GetState() != v1alpha1.SessionState_SESSION_STATE_RUNNING {
			return
		}
		st, err := s.loadState(ctx, atespace, id)
		if err != nil {
			slog.Warn("reading session state", "atespace", atespace, "session", id, "error", err)
			return
		}

		done, receivedAny, streamErr := s.watchSessionOnce(ctx, atespace, id, st.RemoteSeq)
		if done || ctx.Err() != nil {
			return
		}
		if receivedAny {
			consecutiveFailures = 0
		} else {
			consecutiveFailures++
		}
		if streamErr != nil && !isTransientStreamError(streamErr) {
			slog.Warn("uniharness event stream failed terminally; reconciling session to IDLE",
				"atespace", atespace, "session", id, "error", streamErr)
			s.reconcileIdle(atespace, id, fmt.Sprintf("agent session interrupted: %v", streamErr))
			return
		}
		if consecutiveFailures >= s.maxReconnectFailures {
			slog.Warn("uniharness event stream unreachable after retries; reconciling session to IDLE",
				"atespace", atespace, "session", id, "attempts", consecutiveFailures, "error", streamErr)
			s.reconcileIdle(atespace, id, fmt.Sprintf("agent session unreachable: %v", streamErr))
			return
		}
		if streamErr != nil && !errors.Is(streamErr, io.EOF) {
			slog.Warn("uniharness event stream interrupted; reconnecting",
				"atespace", atespace, "session", id, "attempt", consecutiveFailures, "error", streamErr)
		}
		delay := s.reconnectBaseDelay
		if consecutiveFailures > 0 {
			delay = s.reconnectDelay(consecutiveFailures)
		}
		if !sleepContext(ctx, delay) {
			return
		}
	}
}

func (s *UniharnessServer) watchSessionOnce(ctx context.Context, atespace, id string, remoteSeq int64) (done bool, receivedAny bool, err error) {
	client, closeFn, err := s.dial(ctx, atespace, SessionTaskName(id))
	if err != nil {
		return false, false, err
	}
	defer closeFn()

	probeCtx, probeCancel := context.WithTimeout(ctx, 5*time.Second)
	live, liveErr := client.GetSession(probeCtx, &v1alpha1.GetSessionRequest{Atespace: atespace, SessionId: id})
	probeCancel()
	if liveErr != nil {
		return false, false, liveErr
	}
	liveState := live.GetState()
	liveIdle := liveState == v1alpha1.SessionState_SESSION_STATE_IDLE || liveState == v1alpha1.SessionState_SESSION_STATE_CLOSED

	streamCtx, cancelStream := context.WithCancel(ctx)
	defer cancelStream()

	var drainTimer *time.Timer
	var drainTimedOut atomic.Bool
	if liveIdle {
		drainTimer = time.AfterFunc(s.idleDrainTimeout, func() {
			drainTimedOut.Store(true)
			cancelStream()
		})
		defer drainTimer.Stop()
	}

	stream, err := client.StreamEvents(streamCtx, &v1alpha1.StreamEventsRequest{
		Atespace:  atespace,
		SessionId: id,
		SinceSeq:  remoteSeq,
	})
	if err != nil {
		return false, false, err
	}

	for {
		ev, err := stream.Recv()
		timerStopped := true
		if drainTimer != nil {
			timerStopped = drainTimer.Stop()
		}
		if err != nil {
			if ctx.Err() == nil && (drainTimedOut.Load() || (liveState == v1alpha1.SessionState_SESSION_STATE_CLOSED && errors.Is(err, io.EOF))) {
				s.reconcileIdle(atespace, id, "")
				return true, receivedAny, nil
			}
			return false, receivedAny, err
		}
		evSeq := ev.GetSeq()
		if evSeq <= remoteSeq {
			if drainTimer != nil {
				if !timerStopped || drainTimedOut.Load() {
					return false, receivedAny, status.Error(codes.Unavailable, "drain window elapsed during replay")
				}
				drainTimer.Reset(s.idleDrainTimeout)
			}
			continue
		}

		newRemoteSeq, finished, persistErr := s.persistRemoteEvent(ctx, atespace, id, ev)
		if persistErr != nil {
			slog.Warn("persisting uniharness event", "atespace", atespace, "session", id, "seq", evSeq, "error", persistErr)
			return false, receivedAny, status.Errorf(codes.Unavailable, "persisting event: %v", persistErr)
		}
		receivedAny = true
		remoteSeq = newRemoteSeq
		if finished {
			return true, true, nil
		}
		if drainTimer != nil {
			if !timerStopped || drainTimedOut.Load() {
				return false, true, status.Error(codes.Unavailable, "drain window elapsed during replay")
			}
			drainTimer.Reset(s.idleDrainTimeout)
		}
	}
}

func (s *UniharnessServer) persistRemoteEvent(ctx context.Context, atespace, id string, ev *v1alpha1.Event) (newRemoteSeq int64, finished bool, err error) {
	evSeq := ev.GetSeq()
	var becameIdle, closed bool
	if st := ev.GetState(); st != nil {
		becameIdle = st.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE && !st.GetCompaction()
		closed = st.GetState() == v1alpha1.SessionState_SESSION_STATE_CLOSED
	}

	suspended := false
	for range maxCASRetries {
		rec, err := s.store.GetSession(ctx, atespace, id)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return evSeq, true, nil
			}
			return 0, false, err
		}
		stored, err := s.loadState(ctx, atespace, id)
		if err != nil {
			return 0, false, err
		}
		if evSeq <= stored.RemoteSeq {
			// Another replica already persisted this event; skip without duplicating.
			done := becameIdle || closed || rec.Session.GetState() != v1alpha1.SessionState_SESSION_STATE_RUNNING
			return stored.RemoteSeq, done, nil
		}
		if rec.Session.GetState() == v1alpha1.SessionState_SESSION_STATE_CLOSED {
			return stored.RemoteSeq, true, nil
		}
		if becameIdle && !suspended {
			// Suspend the backing Task before publishing IDLE so a client
			// sending the next turn immediately does not race ResumeTask
			// against SuspendTask.
			s.suspendTask(atespace, id)
			suspended = true
		}

		rec.Session.UpdateTime = timestamppb.Now()
		switch {
		case becameIdle:
			rec.Session.State = v1alpha1.SessionState_SESSION_STATE_IDLE
		case closed:
			rec.Session.State = v1alpha1.SessionState_SESSION_STATE_CLOSED
		}
		evCopy := proto.CloneOf(ev)
		stateBytes := marshalState(uniharnessState{RemoteSeq: evSeq})
		err = s.store.UpdateSession(ctx, rec, []*v1alpha1.Event{evCopy}, stateBytes)
		if err == nil {
			s.notifySubscribers(atespace, id)
			return evSeq, becameIdle || closed, nil
		}
		if errors.Is(err, store.ErrNotFound) {
			return evSeq, true, nil
		}
		if errors.Is(err, store.ErrConflict) {
			continue
		}
		return stored.RemoteSeq, false, err
	}
	return 0, false, store.ErrConflict
}

func (s *UniharnessServer) reconcileIdle(atespace, id, errMsg string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	suspended := false
	for range maxCASRetries {
		rec, err := s.store.GetSession(ctx, atespace, id)
		if err != nil {
			return
		}
		if rec.Session.GetState() != v1alpha1.SessionState_SESSION_STATE_RUNNING {
			return
		}
		if !suspended {
			s.suspendTask(atespace, id)
			suspended = true
		}
		now := timestamppb.Now()
		rec.Session.State = v1alpha1.SessionState_SESSION_STATE_IDLE
		rec.Session.UpdateTime = now
		idleEv := &v1alpha1.Event{
			Time: now,
			Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{
				State: v1alpha1.SessionState_SESSION_STATE_IDLE,
				Error: errMsg,
			}},
		}
		err = s.store.UpdateSession(ctx, rec, []*v1alpha1.Event{idleEv}, nil)
		if err == nil {
			s.notifySubscribers(atespace, id)
			return
		}
		if !errors.Is(err, store.ErrConflict) {
			slog.Warn("reconciling session to IDLE", "atespace", atespace, "session", id, "error", err)
			return
		}
	}
}

func (s *UniharnessServer) reconnectDelay(attempt int) time.Duration {
	if attempt <= 1 {
		return s.reconnectBaseDelay
	}
	shift := min(attempt-1, 10)
	d := s.reconnectBaseDelay << shift
	if d <= 0 || d > s.reconnectMaxDelay {
		return s.reconnectMaxDelay
	}
	return d
}

func isTransientStreamError(err error) bool {
	if errors.Is(err, io.EOF) {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded,
		codes.Aborted, codes.Internal, codes.Unknown, codes.Canceled:
		// Envoy/atenet-router stream resets (such as the 5m route timeout or
		// HTTP/2 RST_STREAM) surface as Internal, Unknown, Canceled, or
		// Unavailable. Retry with backoff while the parent context is live.
		return true
	default:
		return false
	}
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (s *UniharnessServer) suspendTask(atespace, id string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := s.tasks.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{
		Atespace: atespace,
		Name:     SessionTaskName(id),
	}); err != nil && status.Code(err) != codes.NotFound {
		slog.Warn("suspending idle session task", "atespace", atespace, "session", id, "error", err)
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
