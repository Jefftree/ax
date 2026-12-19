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

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/defaultagent"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store/postgres"
	"github.com/google/ax/internal/substrate"
	"github.com/google/ax/internal/swarm/mcp"
	swarmservice "github.com/google/ax/internal/swarm/service"
	"github.com/google/ax/internal/telemetry"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/jackc/pgx/v5/pgconn"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
)

const (
	defaultStoreURL = "postgres://ax@localhost:5432/ax?sslmode=disable"
	// openTimeout bounds connecting to the store and applying its schema
	// migrations at startup. The startupProbe in deploy/ax-server.yaml allows
	// for it. "ax-server migrate" applies migrations that need longer.
	openTimeout = time.Minute
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "uniharness" {
		if err := runUniharness(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "uniharness:", err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "migrate" {
		if err := runMigrate(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "migrate:", err)
			os.Exit(1)
		}
		return
	}

	var (
		listenAddr                  string
		metricsAddr                 string
		swarmBoardAddr              string
		swarmBoardPublicURL         string
		swarmBoardAdminToken        string
		swarmSandboxVerify          string
		swarmDefaultAgent           string
		swarmDefaultModel           string
		swarmDefaultAuditorModel    string
		swarmDefaultEscalationModel string
		swarmDefaultGateway         string
		storeURL                    string
		substrateEndpoint           string
		substrateAuthority          string
		substrateTokenFile          string
		substrateCAFile             string
		substrateInsecureTLS        bool
		substratePlaintext          bool
		routerURL                   string
		runnerVolumeImage           string
		uniharnessImage             string
		fastAgentImage              string
		warmPoolSize                int
		warmPoolGateway             string
		idleSuspendGrace            time.Duration
		uniharnessAllowBypass       bool
		uniharnessAllowExec         bool
		defaultSnapshotFidelity     string
	)

	flag.StringVar(&listenAddr, "addr", ":8080", "HTTP listen address")
	flag.StringVar(&metricsAddr, "metrics-addr", ":9090", "Listen address for Prometheus /metrics; empty disables it")
	flag.StringVar(&swarmBoardAddr, "swarm-board-addr", ":8090", "Listen address for the multi-swarm coordination board HTTP API (env: AX_SWARM_BOARD_ADDR); empty disables it")
	flag.StringVar(&swarmBoardPublicURL, "swarm-board-public-url", "", "Optional cluster-reachable base URL of the swarm board passed to sandboxed workers (e.g. http://ax-swarm-board.ax-system.svc.cluster.local:8090; env: AX_SWARM_BOARD_PUBLIC_URL)")
	flag.StringVar(&swarmBoardAdminToken, "swarm-board-admin-token", "", "Optional bearer token required to create swarm boards (env: AX_SWARM_BOARD_ADMIN_TOKEN)")
	flag.StringVar(&swarmSandboxVerify, "swarm-sandbox-verify", "auto", "SwarmService verification mode: auto (local go if present, else ExecSession sandbox), true, or false (env: AX_SWARM_SANDBOX_VERIFY)")
	flag.StringVar(&swarmDefaultAgent, "swarm-default-agent", swarmservice.DefaultSwarmAgent, "Default SwarmService agent harness when a request omits agent (fast, agy, claude, or codex; env: AX_SWARM_DEFAULT_AGENT)")
	flag.StringVar(&swarmDefaultModel, "swarm-default-model", swarmservice.DefaultSwarmModel, "Default SwarmService model when a request omits model (env: AX_SWARM_DEFAULT_MODEL)")
	flag.StringVar(&swarmDefaultAuditorModel, "swarm-default-auditor-model", "", "Optional default SwarmService model for adversarial spec auditor w-review (env: AX_SWARM_DEFAULT_AUDITOR_MODEL)")
	flag.StringVar(&swarmDefaultEscalationModel, "swarm-default-escalation-model", "", "Optional default SwarmService heavyweight escalation model (also accepts <agent>/<model>; env: AX_SWARM_DEFAULT_ESCALATION_MODEL)")
	flag.StringVar(&swarmDefaultGateway, "swarm-default-gateway", "", "Optional default SwarmService AX egress gateway when a request omits gateway (env: AX_SWARM_DEFAULT_GATEWAY)")
	flag.StringVar(&storeURL, "store", defaultStoreURL, "PostgreSQL connection URL (env: AX_STORE). libpq variables such as PGPASSWORD fill in what it leaves out")
	flag.StringVar(&substrateEndpoint, "substrate-endpoint", "api.ate-system.svc.cluster.local:443", "Agent Substrate Control API endpoint")
	flag.StringVar(&substrateAuthority, "substrate-authority", "api.ate-system.svc", "Authority / TLS ServerName for Substrate endpoint")
	flag.StringVar(&substrateTokenFile, "substrate-token-file", "", "Path to bearer token file for Substrate auth")
	flag.StringVar(&substrateCAFile, "substrate-ca-file", "", "Path to CA PEM file for Substrate TLS")
	flag.BoolVar(&substrateInsecureTLS, "substrate-insecure-tls", false, "Skip Substrate TLS verification")
	flag.BoolVar(&substratePlaintext, "substrate-plaintext", false, "Use insecure plaintext gRPC connection to Substrate")
	flag.StringVar(&routerURL, "router-url", "https://atenet-router.ate-system.svc.cluster.local:443", "Agent Substrate router (atenet-router) base URL, no trailing slash")
	flag.StringVar(&runnerVolumeImage, "runner-volume-image", "", "Digest-pinned runner volume image (Dockerfile.runner-volume) to mount read-only into task containers and run the runner from (env: AX_RUNNER_VOLUME_IMAGE)")
	flag.StringVar(&uniharnessImage, "uniharness-image", "", "Digest-pinned uniharness image (Dockerfile.uniharness) to run AgentService sessions in Tasks (env: AX_UNIHARNESS_IMAGE)")
	flag.StringVar(&fastAgentImage, "fast-agent-image", "", "Optional digest-pinned slim worker image for AgentService sessions with agent=fast (defaults to --uniharness-image; env: AX_FAST_AGENT_IMAGE)")
	flag.IntVar(&warmPoolSize, "warm-pool-size", 0, "Number of pre-booted warm standby fast-agent actor tasks to maintain (0 disables; env: AX_WARM_POOL_SIZE)")
	flag.StringVar(&warmPoolGateway, "warm-pool-gateway", defaultagent.DefaultWarmPoolGateway, "Gateway name bound to pre-warmed standby fast-agent actor tasks (env: AX_WARM_POOL_GATEWAY)")
	flag.DurationVar(&idleSuspendGrace, "idle-suspend-grace", 60*time.Second, "Grace period before suspending an idle AgentService session task (0 = immediate, negative = disabled)")
	flag.BoolVar(&uniharnessAllowBypass, "uniharness-allow-bypass", true, "Pass -allow-bypass when launching uniharness inside session tasks")
	flag.BoolVar(&uniharnessAllowExec, "uniharness-allow-exec", true, "Allow ExecSession RPC on debug-enabled AgentService sessions")
	flag.StringVar(&defaultSnapshotFidelity, "default-snapshot-fidelity", "memory", "Default Substrate snapshot fidelity for AgentService session tasks (memory, rootfs, volumes)")
	flag.Parse()

	if envAddr := os.Getenv("ADDR"); envAddr != "" {
		listenAddr = envAddr
	}
	if envBoardAddr, ok := os.LookupEnv("AX_SWARM_BOARD_ADDR"); ok {
		swarmBoardAddr = envBoardAddr
	}
	if envBoardPublic := os.Getenv("AX_SWARM_BOARD_PUBLIC_URL"); envBoardPublic != "" {
		swarmBoardPublicURL = envBoardPublic
	}
	if envBoardAdmin := os.Getenv("AX_SWARM_BOARD_ADMIN_TOKEN"); envBoardAdmin != "" {
		swarmBoardAdminToken = envBoardAdmin
	}
	if envSandboxVerify := os.Getenv("AX_SWARM_SANDBOX_VERIFY"); envSandboxVerify != "" {
		swarmSandboxVerify = envSandboxVerify
	}
	if v := strings.TrimSpace(os.Getenv("AX_SWARM_DEFAULT_AGENT")); v != "" {
		swarmDefaultAgent = v
	}
	if v := strings.TrimSpace(os.Getenv("AX_SWARM_DEFAULT_MODEL")); v != "" {
		swarmDefaultModel = v
	}
	if v := strings.TrimSpace(os.Getenv("AX_SWARM_DEFAULT_AUDITOR_MODEL")); v != "" {
		swarmDefaultAuditorModel = v
	}
	if v := strings.TrimSpace(os.Getenv("AX_SWARM_DEFAULT_ESCALATION_MODEL")); v != "" {
		swarmDefaultEscalationModel = v
	}
	if v := strings.TrimSpace(os.Getenv("AX_SWARM_DEFAULT_GATEWAY")); v != "" {
		swarmDefaultGateway = v
	}
	// TODO: Reject or warn on passwords embedded in the store URL. They end up
	// in process args and pod specs; credentials should come from PGPASSWORD,
	// a password file, or a Secret instead.
	if envStore := os.Getenv("AX_STORE"); envStore != "" {
		storeURL = envStore
	}
	if envImage := os.Getenv("AX_RUNNER_VOLUME_IMAGE"); envImage != "" {
		runnerVolumeImage = envImage
	}
	if envImage := os.Getenv("AX_UNIHARNESS_IMAGE"); envImage != "" {
		uniharnessImage = envImage
	}
	if envImage := os.Getenv("AX_FAST_AGENT_IMAGE"); envImage != "" {
		fastAgentImage = envImage
	}
	if envWarmSize := strings.TrimSpace(os.Getenv("AX_WARM_POOL_SIZE")); envWarmSize != "" {
		parsedSize, err := strconv.Atoi(envWarmSize)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid AX_WARM_POOL_SIZE %q: %v\n", envWarmSize, err)
			os.Exit(1)
		}
		warmPoolSize = parsedSize
	}
	if envWarmGW := strings.TrimSpace(os.Getenv("AX_WARM_POOL_GATEWAY")); envWarmGW != "" {
		warmPoolGateway = envWarmGW
	}

	logger := slog.New(telemetry.NewLogHandler(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})))
	slog.SetDefault(logger)

	if err := validateRunnerVolumeImage(runnerVolumeImage); err != nil {
		slog.Error("invalid runner volume image", "error", err)
		os.Exit(1)
	}
	if uniharnessImage != "" {
		if err := validateRunnerVolumeImage(uniharnessImage); err != nil {
			slog.Error("invalid uniharness image", "error", err)
			os.Exit(1)
		}
	}
	if fastAgentImage != "" {
		if err := validateRunnerVolumeImage(fastAgentImage); err != nil {
			slog.Error("invalid fast agent image", "error", err)
			os.Exit(1)
		}
	}
	if warmPoolSize < 0 {
		slog.Error("invalid warm pool size", "warmPoolSize", warmPoolSize)
		os.Exit(1)
	}
	if err := validateRouterURL(routerURL); err != nil {
		slog.Error("invalid router URL", "error", err)
		os.Exit(1)
	}
	if err := validateSwarmDefaultAgent(swarmDefaultAgent); err != nil {
		slog.Error("invalid swarm default agent", "error", err)
		os.Exit(1)
	}
	parsedFidelity, err := parseSnapshotFidelity(defaultSnapshotFidelity)
	if err != nil {
		slog.Error("invalid default snapshot fidelity", "error", err)
		os.Exit(1)
	}

	tel, err := telemetry.Init(context.Background(), "ax-server")
	if err != nil {
		slog.Error("initializing telemetry", "error", err)
		os.Exit(1)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tel.Shutdown(ctx); err != nil {
			slog.Warn("flushing telemetry", "error", err)
		}
	}()

	slog.Info("starting ax-server",
		"listenAddr", listenAddr,
		"metricsAddr", metricsAddr,
		"swarmBoardAddr", swarmBoardAddr,
		"store", describeStore(storeURL),
		"substrateEndpoint", substrateEndpoint,
		"runnerVolumeImage", runnerVolumeImage,
	)

	openCtx, openCancel := context.WithTimeout(context.Background(), openTimeout)
	backend, err := postgres.Open(openCtx, storeURL, postgres.Options{})
	openCancel()
	if errors.Is(err, postgres.ErrMigrationTimeout) {
		slog.Error(`schema migrations did not finish within the startup limit. Run "ax-server migrate" with the same store, which has no limit, then start ax-server again`,
			"store", describeStore(storeURL), "limit", openTimeout.String(), "error", err)
		os.Exit(1)
	}
	if err != nil {
		slog.Error("opening store", "store", describeStore(storeURL), "error", err)
		os.Exit(1)
	}
	defer backend.Close()

	subClient, err := substrate.NewClientWithOptions(substrate.ClientOptions{
		Target:      substrateEndpoint,
		Authority:   substrateAuthority,
		TokenFile:   substrateTokenFile,
		CAFile:      substrateCAFile,
		InsecureTLS: substrateInsecureTLS,
		Plaintext:   substratePlaintext,
	}, grpc.WithStatsHandler(telemetry.ClientStatsHandler()))
	if err != nil {
		slog.Error("initializing substrate client", "error", err)
		os.Exit(1)
	}
	defer subClient.Close()

	manager := controller.NewTaskManager(subClient)
	manager.RunnerVolumeImage = runnerVolumeImage
	manager.RouterURL = routerURL
	manager.GatewayStore = backend
	workspaces := controller.NewWorkspaceManager(subClient, controller.WorkspaceManagerOptions{
		Locker:      backend,
		Store:       backend,
		SetupRunner: controller.NewHTTPSetupRunner(routerURL),
		RunnerImage: runnerVolumeImage,
	})
	manager.WorkspaceManager = workspaces
	srv := server.NewServer(backend, manager, server.Options{
		Locker:           backend,
		WorkspaceManager: workspaces,
	})
	agents := defaultagent.NewUniharnessServer(backend, srv, defaultagent.UniharnessOptions{
		Locker:                  backend,
		Image:                   uniharnessImage,
		FastImage:               fastAgentImage,
		RouterURL:               routerURL,
		RouterTLS:               controller.RouterTLSConfig(),
		IdleSuspendGrace:        idleSuspendGrace,
		AllowBypass:             uniharnessAllowBypass,
		AllowExec:               uniharnessAllowExec,
		DefaultSnapshotFidelity: parsedFidelity,
		WarmPoolSize:            warmPoolSize,
		WarmPoolGateway:         warmPoolGateway,
	})
	defer agents.Close()
	v1alpha1.RegisterAgentServiceServer(srv.GRPCServer(), agents)
	recoverCtx, recoverCancel := context.WithTimeout(context.Background(), time.Minute)
	if err := agents.Recover(recoverCtx); err != nil {
		slog.Warn("recovering uniharness sessions", "error", err)
	}
	recoverCancel()

	// Multi-swarm live coordination board runs on its own port so a dedicated
	// NetworkPolicy can allow atenet-egress onto :8090 while keeping :8080 isolated.
	var (
		swarmBoardServer *http.Server
		swarmBoardRouter *mcp.SwarmBoardRouter
	)
	if swarmBoardAddr != "" {
		swarmBoardRouter = mcp.NewSwarmBoardRouter(mcp.SwarmBoardRouterOptions{
			Pool:       backend.Pool(),
			AdminToken: swarmBoardAdminToken,
		})
	}

	inprocClients, err := swarmservice.NewInProcClients(srv, agents)
	if err != nil {
		slog.Error("initializing in-process swarm clients", "error", err)
		os.Exit(1)
	}
	swarmSvc := swarmservice.New(swarmservice.Options{
		Store:                  swarmservice.NewPostgresSwarmStore(backend.Pool()),
		InProc:                 inprocClients,
		BoardRouter:            swarmBoardRouter,
		LiveBoardPublicURL:     swarmBoardPublicURL,
		DefaultImage:           uniharnessImage,
		DefaultFastImage:       fastAgentImage,
		DefaultAgent:           swarmDefaultAgent,
		DefaultModel:           swarmDefaultModel,
		DefaultAuditorModel:    swarmDefaultAuditorModel,
		DefaultEscalationModel: swarmDefaultEscalationModel,
		DefaultGateway:         swarmDefaultGateway,
		DefaultFidelity:        parsedFidelity,
		SandboxVerifyMode:      swarmSandboxVerify,
	})
	v1alpha1.RegisterSwarmServiceServer(srv.GRPCServer(), swarmSvc)
	if swarmBoardRouter != nil {
		swarmBoardRouter.SetDashboardProvider(swarmSvc.DashboardProvider())
	}
	recoverSwarmCtx, recoverSwarmCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := swarmSvc.Recover(recoverSwarmCtx); err != nil {
		slog.Warn("recovering orphaned swarms", "error", err)
	}
	recoverSwarmCancel()

	httpServer := &http.Server{
		Addr:    listenAddr,
		Handler: srv.Handler(),
	}
	httpServer.Protocols = new(http.Protocols)
	httpServer.Protocols.SetHTTP1(true)
	httpServer.Protocols.SetUnencryptedHTTP2(true)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	go func() {
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("HTTP server failed", "error", err)
			os.Exit(1)
		}
	}()

	// Metrics get their own listener so the probe and API port stays as it is.
	var metricsServer *http.Server
	if metricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", tel.MetricsHandler())
		metricsServer = &http.Server{Addr: metricsAddr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
		go func() {
			if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				slog.Error("metrics server failed", "error", err)
				os.Exit(1)
			}
		}()
	}

	if swarmBoardRouter != nil {
		swarmBoardServer = &http.Server{
			Addr:              swarmBoardAddr,
			Handler:           swarmBoardRouter,
			ReadHeaderTimeout: 10 * time.Second,
		}
		go func() {
			if err := swarmBoardServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				slog.Error("swarm board server failed", "error", err)
				os.Exit(1)
			}
		}()
	}

	<-ctx.Done()
	slog.Info("shutting down ax-server")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	_ = httpServer.Shutdown(shutdownCtx)
	if metricsServer != nil {
		_ = metricsServer.Shutdown(shutdownCtx)
	}
	if swarmBoardServer != nil {
		_ = swarmBoardServer.Shutdown(shutdownCtx)
	}
	swarmSvc.Close()
	_ = inprocClients.Close()
	if swarmBoardRouter != nil {
		_ = swarmBoardRouter.Close()
	}
}

// validateRunnerVolumeImage checks that the runner volume image is pinned by
// digest, which Substrate requires of image volumes, so it cannot be empty.
// Failing at startup beats failing every task's template creation later.
func validateRunnerVolumeImage(image string) error {
	if _, err := name.NewDigest(image); err != nil {
		return fmt.Errorf("%q must be pinned by digest (name@sha256:...): %w", image, err)
	}
	return nil
}

// validateRouterURL checks that the router URL is an http:// or https:// URL,
// so it cannot be empty. ax-server reaches every actor through the router, so
// a URL that cannot work is rejected at startup.
func validateRouterURL(routerURL string) error {
	if !strings.HasPrefix(routerURL, "http://") && !strings.HasPrefix(routerURL, "https://") {
		return fmt.Errorf("%q must be an http:// or https:// URL", routerURL)
	}
	return nil
}

func validateSwarmDefaultAgent(v string) error {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "", "fast", "agy", "claude", "codex":
		return nil
	default:
		return fmt.Errorf("%q must be fast, agy, claude, or codex", v)
	}
}

func parseSnapshotFidelity(v string) (ateapipb.SnapshotFidelity, error) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "", "memory":
		return ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, nil
	case "rootfs":
		return ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS, nil
	case "volumes":
		return ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES, nil
	default:
		return ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED, fmt.Errorf("%q must be memory, rootfs, or volumes", v)
	}
}

// describeStore summarizes a store connection string for logs. It parses the
// string the way the store does, so URLs, query parameters and keyword/value
// DSNs are all handled, and reports only the user, host, port and database.
// Passwords and other connection parameters are never included.
func describeStore(connString string) string {
	cfg, err := pgconn.ParseConfig(connString)
	if err != nil {
		return "<unparseable>"
	}
	return fmt.Sprintf("%s@%s/%s", cfg.User, net.JoinHostPort(cfg.Host, strconv.Itoa(int(cfg.Port))), cfg.Database)
}
