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
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/google/ax/internal/swarm/axbackend"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

const (
	inProcBufSize            = 4 * 1024 * 1024
	inProcMaxMsgBytes        = 32 * 1024 * 1024
	maxMilestoneLogEvents    = 64
	maxMilestoneMessageBytes = 512
)

// InProcClients holds zero-hop in-memory gRPC clients wired directly to
// ax-server's AXServer and AgentServiceServer via bufconn.
type InProcClients struct {
	AXClient    v1alpha1.AXClient
	AgentClient v1alpha1.AgentServiceClient

	srv  *grpc.Server
	lis  *bufconn.Listener
	conn *grpc.ClientConn
}

// NewInProcClients constructs an in-process bufconn gRPC loopback connecting
// directly to axSrv and agentSrv without any TCP or port-forward hop.
func NewInProcClients(axSrv v1alpha1.AXServer, agentSrv v1alpha1.AgentServiceServer) (*InProcClients, error) {
	if axSrv == nil && agentSrv == nil {
		return nil, errors.New("at least one of axSrv or agentSrv is required")
	}
	lis := bufconn.Listen(inProcBufSize)
	srv := grpc.NewServer(
		grpc.MaxRecvMsgSize(inProcMaxMsgBytes),
		grpc.MaxSendMsgSize(inProcMaxMsgBytes),
	)
	if axSrv != nil {
		v1alpha1.RegisterAXServer(srv, axSrv)
	}
	if agentSrv != nil {
		v1alpha1.RegisterAgentServiceServer(srv, agentSrv)
	}
	go func() {
		_ = srv.Serve(lis)
	}()

	conn, err := grpc.NewClient(
		"passthrough:///ax-inproc",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(inProcMaxMsgBytes),
			grpc.MaxCallSendMsgSize(inProcMaxMsgBytes),
		),
	)
	if err != nil {
		srv.Stop()
		_ = lis.Close()
		return nil, fmt.Errorf("dial in-process gRPC server: %w", err)
	}

	out := &InProcClients{
		srv:  srv,
		lis:  lis,
		conn: conn,
	}
	if axSrv != nil {
		out.AXClient = v1alpha1.NewAXClient(conn)
	}
	if agentSrv != nil {
		out.AgentClient = v1alpha1.NewAgentServiceClient(conn)
	}
	return out, nil
}

// Close tears down the in-process gRPC client connection, server, and listener.
func (c *InProcClients) Close() error {
	if c == nil {
		return nil
	}
	var errs []error
	if c.conn != nil {
		if err := c.conn.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if c.srv != nil {
		c.srv.Stop()
	}
	if c.lis != nil {
		if err := c.lis.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// InProcBackendDefaults supplies server-level fallback settings when a
// CreateSwarmRequest leaves image, agent, model, gateway, or fidelity unset.
type InProcBackendDefaults struct {
	Image            string
	Agent            string
	Model            string
	Gateway          string
	SnapshotFidelity ateapipb.SnapshotFidelity
	IdleGraceSeconds int32
	DefaultTimeout   time.Duration
	// LogFactory optionally returns a per-swarm io.Writer wired into
	// axbackend.Config.Log (for example to surface milestone lines as SwarmEvents).
	LogFactory func(atespace, swarmID string) io.Writer
}

// BackendFactory constructs the WorkerBackend and optional cleanup callback
// for a single swarm execution.
type BackendFactory func(ctx context.Context, swarmID string, req *v1alpha1.CreateSwarmRequest) (axbackend.WorkerBackend, func(context.Context) error, error)

// NewInProcBackendFactory returns a BackendFactory that creates an
// axbackend.AXBackend talking to ax-server in-process via clients.
func NewInProcBackendFactory(clients *InProcClients, defaults InProcBackendDefaults) BackendFactory {
	return func(_ context.Context, swarmID string, req *v1alpha1.CreateSwarmRequest) (axbackend.WorkerBackend, func(context.Context) error, error) {
		if clients == nil || clients.AXClient == nil || clients.AgentClient == nil {
			return nil, nil, errors.New("in-process AXClient and AgentClient are required")
		}
		fidelity := defaults.SnapshotFidelity
		if f := strings.TrimSpace(req.GetFidelity()); f != "" {
			parsed, err := axbackend.ParseSnapshotFidelity(f)
			if err != nil {
				return nil, nil, err
			}
			fidelity = parsed
		}
		if fidelity == ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED {
			fidelity = ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
		}

		agentName := firstNonEmpty(
			strings.ToLower(strings.TrimSpace(req.GetAgent())),
			strings.ToLower(strings.TrimSpace(defaults.Agent)),
			DefaultSwarmAgent,
		)
		image := firstNonEmpty(strings.TrimSpace(req.GetImage()), defaults.Image)

		useFork := true
		if req.Fork != nil {
			useFork = req.GetFork()
		}

		defaultModel := firstNonEmpty(
			strings.TrimSpace(req.GetModel()),
			strings.TrimSpace(defaults.Model),
			DefaultSwarmModel,
		)
		coordModel := firstNonEmpty(strings.TrimSpace(req.GetModelCoordinator()), defaultModel)
		workerModel := firstNonEmpty(strings.TrimSpace(req.GetModelWorker()), defaultModel)
		gateway := firstNonEmpty(strings.TrimSpace(req.GetGateway()), strings.TrimSpace(defaults.Gateway))

		var extraEnv map[string]string
		if defaultModel != "" && agentName == "agy" {
			extraEnv = map[string]string{"AGY_MODEL": defaultModel}
		}

		idleGrace := defaults.IdleGraceSeconds
		if idleGrace == 0 {
			idleGrace = 60
		}

		defTimeout := defaults.DefaultTimeout
		if defTimeout <= 0 {
			defTimeout = defaultSwarmTimeout
		}
		maxWall := resolveRequestMaxWall(req, defTimeout)
		ttlSeconds := axbackend.ComputeSessionTTLSeconds(maxWall)

		atespace := defaultAtespace(req.GetAtespace())
		var logWriter io.Writer
		if defaults.LogFactory != nil && swarmID != "" {
			logWriter = defaults.LogFactory(atespace, swarmID)
		}

		axb, err := axbackend.New(axbackend.Config{
			AXClient:         clients.AXClient,
			AgentClient:      clients.AgentClient,
			Atespace:         atespace,
			Gateway:          gateway,
			Agent:            agentName,
			Model:            defaultModel,
			ModelCoordinator: coordModel,
			ModelWorker:      workerModel,
			MaxTurns:         int(req.GetMaxTurns()),
			Log:              logWriter,
			Image:            image,
			WorkspaceName:    strings.TrimSpace(req.GetWorkspaceName()),
			UseFork:          useFork,
			SnapshotFidelity: fidelity,
			IdleGraceSeconds: idleGrace,
			TTLSeconds:       ttlSeconds,
			MaxWallClock:     maxWall,
			Env:              extraEnv,
		})
		if err != nil {
			return nil, nil, err
		}
		return axb, axb.Close, nil
	}
}

// milestoneLogWriter filters axbackend worker stderr lines and forwards key
// operational milestones (fallback switches, checkpoint restores, crash retries)
// into a callback, bounded at maxLines emissions per swarm.
type milestoneLogWriter struct {
	mu       sync.Mutex
	buf      strings.Builder
	emitted  int
	maxLines int
	emit     func(workerID, msg string)
}

func newMilestoneLogWriter(maxLines int, emit func(workerID, msg string)) io.Writer {
	if maxLines <= 0 {
		maxLines = maxMilestoneLogEvents
	}
	return &milestoneLogWriter{
		maxLines: maxLines,
		emit:     emit,
	}
}

func (w *milestoneLogWriter) Write(p []byte) (int, error) {
	if len(p) == 0 || w.emit == nil {
		return len(p), nil
	}
	type pending struct {
		workerID string
		msg      string
	}
	var toEmit []pending

	w.mu.Lock()
	if w.emitted >= w.maxLines {
		w.mu.Unlock()
		return len(p), nil
	}
	w.buf.Write(p)
	raw := w.buf.String()
	lastNL := strings.LastIndexByte(raw, '\n')
	if lastNL >= 0 {
		complete := raw[:lastNL]
		w.buf.Reset()
		w.buf.WriteString(raw[lastNL+1:])
		for _, line := range strings.Split(complete, "\n") {
			if w.emitted >= w.maxLines {
				break
			}
			line = strings.TrimSpace(strings.TrimRight(line, "\r"))
			if line == "" {
				continue
			}
			workerID, msg := parseWorkerLogLine(line)
			if !isMilestoneLogLine(msg) {
				continue
			}
			if len(msg) > maxMilestoneMessageBytes {
				msg = msg[:maxMilestoneMessageBytes] + "..."
			}
			w.emitted++
			toEmit = append(toEmit, pending{workerID: workerID, msg: msg})
		}
	}
	w.mu.Unlock()

	for _, item := range toEmit {
		w.emit(item.workerID, item.msg)
	}
	return len(p), nil
}

func parseWorkerLogLine(line string) (workerID, msg string) {
	if strings.HasPrefix(line, "[") {
		if end := strings.IndexByte(line, ']'); end > 1 {
			candidate := strings.TrimSpace(line[1:end])
			rest := strings.TrimSpace(line[end+1:])
			if candidate != "" && rest != "" && candidate != "axbackend" {
				return candidate, rest
			}
		}
	}
	return "axbackend", line
}

func isMilestoneLogLine(msg string) bool {
	lower := strings.ToLower(msg)
	return strings.Contains(lower, "[axbackend] sandbox crashed") ||
		strings.Contains(lower, "crash retry") ||
		strings.Contains(lower, "replacing crashed session")
}
