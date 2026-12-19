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
	"net"
	"strings"

	"github.com/google/ax/internal/swarm/axbackend"
	"github.com/google/ax/internal/swarm/fastagent"
	"github.com/google/ax/internal/swarm/orchestrator"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

const (
	inProcBufSize     = 4 * 1024 * 1024
	inProcMaxMsgBytes = 32 * 1024 * 1024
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
// CreateSwarmRequest leaves image or fidelity unset.
type InProcBackendDefaults struct {
	Image            string
	FastImage        string
	SnapshotFidelity ateapipb.SnapshotFidelity
	IdleGraceSeconds int32
}

// BackendFactory constructs the WorkerBackend and optional cleanup callback
// for a single swarm execution.
type BackendFactory func(ctx context.Context, swarmID string, req *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error)

// NewInProcBackendFactory returns a BackendFactory that creates an
// axbackend.AXBackend talking to ax-server in-process via clients.
func NewInProcBackendFactory(clients *InProcClients, defaults InProcBackendDefaults) BackendFactory {
	return func(_ context.Context, _ string, req *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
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

		agentName := strings.ToLower(strings.TrimSpace(req.GetAgent()))
		if agentName == "" {
			agentName = "agy"
		}
		image := strings.TrimSpace(req.GetImage())
		if image == "" {
			if allSwarmAgentsFast(req, agentName) && defaults.FastImage != "" {
				image = defaults.FastImage
			} else {
				image = defaults.Image
			}
		}

		useFork := true
		if req.Fork != nil {
			useFork = req.GetFork()
		}
		mode := strings.ToLower(strings.TrimSpace(req.GetMode()))
		if mode == "single" {
			useFork = false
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

		coordModel := strings.TrimSpace(req.GetModelCoordinator())
		if coordModel == "" {
			coordModel = strings.TrimSpace(req.GetModel())
		}
		workerModel := strings.TrimSpace(req.GetModelWorker())
		if workerModel == "" {
			workerModel = strings.TrimSpace(req.GetModel())
		}

		var extraEnv map[string]string
		if req.GetModel() != "" && agentName == "agy" {
			extraEnv = map[string]string{"AGY_MODEL": req.GetModel()}
		}

		idleGrace := defaults.IdleGraceSeconds
		if idleGrace == 0 {
			idleGrace = 60
		}

		axb, err := axbackend.New(axbackend.Config{
			AXClient:            clients.AXClient,
			AgentClient:         clients.AgentClient,
			Atespace:            defaultAtespace(req.GetAtespace()),
			Gateway:             strings.TrimSpace(req.GetGateway()),
			Agent:               agentName,
			Model:               strings.TrimSpace(req.GetModel()),
			ModelCoordinator:    coordModel,
			ModelWorker:         workerModel,
			ModelIntegrator:     strings.TrimSpace(req.GetModelIntegrator()),
			ModelAuditor:        strings.TrimSpace(req.GetModelAuditor()),
			Temperature:         tempPtr,
			ThinkingBudget:      tbPtr,
			ThinkingLevel:       strings.TrimSpace(req.GetThinkingLevel()),
			ThinkingLevelWorker: strings.TrimSpace(req.GetThinkingLevelWorker()),
			RequestTimeout:      fastagent.DefaultRequestTimeout,
			FirstByteTimeout:    fastagent.DefaultFirstByteTimeout,
			ChunkTimeout:        fastagent.DefaultChunkTimeout,
			MaxTurns:            int(req.GetMaxTurns()),
			Image:               image,
			WorkspaceName:       strings.TrimSpace(req.GetWorkspaceName()),
			UseFork:             useFork,
			SnapshotFidelity:    fidelity,
			IdleGraceSeconds:    idleGrace,
			Env:                 extraEnv,
		})
		if err != nil {
			return nil, nil, err
		}
		return axb, axb.Close, nil
	}
}

func allSwarmAgentsFast(req *v1alpha1.CreateSwarmRequest, defaultAgent string) bool {
	if defaultAgent != "fast" {
		return false
	}
	for _, roleAgent := range []string{
		req.GetAgentCoordinator(),
		req.GetAgentWorker(),
		req.GetAgentIntegrator(),
		req.GetEscalationAgent(),
	} {
		v := strings.ToLower(strings.TrimSpace(roleAgent))
		if v != "" && v != "fast" {
			return false
		}
	}
	if escAgent, _ := orchestrator.ParseEscalationTarget(req.GetEscalationAgent(), req.GetEscalationModel(), defaultAgent, ""); escAgent != "" && escAgent != "fast" {
		return false
	}
	for _, ba := range req.GetBuilderAgents() {
		v := strings.ToLower(strings.TrimSpace(ba))
		if v != "" && v != "fast" {
			return false
		}
	}
	return true
}
