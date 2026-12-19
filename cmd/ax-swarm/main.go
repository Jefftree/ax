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

// Command ax-swarm runs the modular swarm coordination server, the in-sandbox
// MCP tool bridge, or a full local swarm run compatible with bench/tier2.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/gate"
	"github.com/google/ax/internal/swarm/mcp"
	"github.com/google/ax/internal/swarm/orchestrator"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch os.Args[1] {
	case "serve":
		err = runServe(ctx, os.Args[2:])
	case "mcp":
		err = runMCP(ctx, os.Args[2:])
	case "run":
		err = runSwarm(ctx, os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "ax-swarm %s: %v\n", os.Args[1], err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: ax-swarm <serve|mcp|run> [flags]")
}

func runServe(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	listen := fs.String("listen", "127.0.0.1:0", "listen address")
	repoDir := fs.String("repo", ".", "git repository directory")
	mode := fs.String("mode", string(gate.ModeCollaborative), "gate mode: collaborative or speculative")
	verifyCmd := fs.String("verify", "", "verify command (executed via bash -c)")
	fastCheck := fs.String("fast-check", "", "optional fast pre-check command (executed via bash -c)")
	tokenEnv := fs.String("token-env", "AX_SWARM_TOKEN", "env var holding bearer token")
	tokenFile := fs.String("token-file", "", "file holding bearer token")
	postgresURL := fs.String("postgres-url", "", "optional PostgreSQL URL for persistent board store")
	swarmID := fs.String("swarm-id", "default", "swarm namespace in PostgreSQL")
	if err := fs.Parse(args); err != nil {
		return err
	}

	token, err := mcp.LoadToken(*tokenEnv, *tokenFile)
	if err != nil {
		var buf [32]byte
		if _, rerr := rand.Read(buf[:]); rerr != nil {
			return rerr
		}
		token = hex.EncodeToString(buf[:])
		fmt.Fprintln(os.Stderr, "warning: no bearer token supplied; generated ephemeral token (set --token-env or --token-file to share with workers)")
	}

	var b board.Store
	if *postgresURL != "" {
		pool, err := pgxpool.New(ctx, *postgresURL)
		if err != nil {
			return err
		}
		defer pool.Close()
		b, err = board.NewPostgresStore(ctx, pool, *swarmID)
		if err != nil {
			return err
		}
	} else {
		b = board.NewMemoryStore()
	}
	defer b.Close()

	g, err := gate.New(ctx, gate.Config{
		RepoDir:   *repoDir,
		Mode:      gate.Mode(*mode),
		FastCheck: shellArgv(*fastCheck),
		VerifyCmd: shellArgv(*verifyCmd),
		Board:     b,
	})
	if err != nil {
		return err
	}

	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: mcp.NewHTTPServer(b, g, token, nil)}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()
	fmt.Fprintf(os.Stdout, "http://%s\n", ln.Addr().String())
	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func runMCP(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("mcp", flag.ExitOnError)
	serverURL := fs.String("url", os.Getenv("AX_SWARM_URL"), "swarm HTTP server URL")
	worker := fs.String("worker", os.Getenv("AX_SWARM_WORKER"), "worker identifier")
	workDir := fs.String("workdir", defaultEnv("AX_SWARM_WORKDIR", "."), "worker git repository directory")
	tokenEnv := fs.String("token-env", "AX_SWARM_TOKEN", "env var holding bearer token")
	tokenFile := fs.String("token-file", "", "file holding bearer token")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *serverURL == "" {
		return fmt.Errorf("--url or AX_SWARM_URL is required")
	}
	if *worker == "" {
		return fmt.Errorf("--worker or AX_SWARM_WORKER is required")
	}
	token, err := mcp.LoadToken(*tokenEnv, *tokenFile)
	if err != nil {
		return err
	}
	client := mcp.NewClient(*serverURL, token, *worker)
	srv := mcp.NewServer(client, *workDir)
	return srv.ServeStdio(ctx, os.Stdin, os.Stdout)
}

func runSwarm(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	taskDir := fs.String("task-dir", defaultEnv("WORKDIR", "."), "target repository or Tier 2 task directory")
	promptPath := fs.String("prompt", os.Getenv("PROMPT"), "path to PROMPT.md (defaults to <task-dir>/PROMPT.md)")
	strategy := fs.String("strategy", string(orchestrator.StrategyAuto), "strategy: auto, collab, speculative")
	workers := fs.Int("workers", 3, "number of parallel workers")
	maxRetries := fs.Int("max-retries", 1, "max retries per worker on gate rejection")
	workerCmd := fs.String("worker-cmd", os.Getenv("AX_SWARM_WORKER_CMD"), "shell command to execute each worker")
	verifyCmd := fs.String("verify", "", "verify command (executed via bash -c; defaults to 'go test ./...' if go.mod exists)")
	fastCheck := fs.String("fast-check", "", "optional fast pre-check command (executed via bash -c)")
	maxTokens := fs.Int64("max-tokens", 0, "optional token budget (0 = unlimited)")
	timeout := fs.Duration("timeout", 15*time.Minute, "wall-clock timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}

	absDir, err := filepath.Abs(*taskDir)
	if err != nil {
		return err
	}
	pp := *promptPath
	if pp == "" {
		pp = filepath.Join(absDir, "PROMPT.md")
	}
	promptBytes, err := os.ReadFile(pp)
	if err != nil {
		return fmt.Errorf("read prompt %s: %w", pp, err)
	}

	vCmd := *verifyCmd
	if vCmd == "" {
		if _, err := os.Stat(filepath.Join(absDir, "go.mod")); err == nil {
			vCmd = "GOTOOLCHAIN=local go test ./..."
		}
	}

	// Tier 2 copies task fixtures into a plain directory without .git; initialize
	// a temporary baseline commit if needed and clean .git up on exit.
	cleanupGit, err := ensureGitRepo(ctx, absDir)
	if err != nil {
		return err
	}
	defer cleanupGit()

	orch, err := orchestrator.New(orchestrator.Config{
		RepoDir:       absDir,
		Prompt:        string(promptBytes),
		Strategy:      orchestrator.Strategy(*strategy),
		Workers:       *workers,
		MaxRetries:    *maxRetries,
		FastCheck:     shellArgv(*fastCheck),
		VerifyCmd:     shellArgv(vCmd),
		VerifyTimeout: 2 * time.Minute,
		MaxTokens:     *maxTokens,
		MaxWallClock:  *timeout,
		Backend:       &orchestrator.SubprocessBackend{Command: *workerCmd},
	})
	if err != nil {
		return err
	}

	res := orch.Run(ctx)
	// Emit Tier 2 runner's expected final JSON line: {"tokens": N, "error": "..."}.
	resp := struct {
		Tokens   int64                 `json:"tokens"`
		Error    string                `json:"error,omitempty"`
		Strategy orchestrator.Strategy `json:"strategy"`
		Merged   int                   `json:"merged"`
	}{
		Tokens:   res.TokensUsed,
		Error:    res.Error,
		Strategy: res.Strategy,
		Merged:   res.Merged,
	}
	raw, _ := json.Marshal(resp)
	fmt.Println(string(raw))
	if !res.Success {
		return fmt.Errorf("swarm did not succeed: %s", res.Error)
	}
	return nil
}

func ensureGitRepo(ctx context.Context, dir string) (func(), error) {
	if _, err := os.Stat(filepath.Join(dir, ".git")); err == nil {
		return func() {}, nil
	}
	steps := [][]string{
		{"init", "-b", "main"},
		{"config", "user.name", "ax-swarm"},
		{"config", "user.email", "ax-swarm@local"},
		{"add", "-A"},
		{"commit", "-m", "baseline"},
	}
	for _, args := range steps {
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			return nil, fmt.Errorf("git %v: %v (%s)", args, err, string(out))
		}
	}
	return func() { _ = os.RemoveAll(filepath.Join(dir, ".git")) }, nil
}

func shellArgv(cmd string) []string {
	if strings.TrimSpace(cmd) == "" {
		return nil
	}
	return []string{"bash", "-c", cmd}
}

func defaultEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
