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
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/ax/internal/swarm/axbackend"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultSandboxVerifyMaxSlots      = 3
	sandboxVerifyDiscardDeleteTimeout = 10 * time.Second

	sandboxVerifyScript = `set -e
chmod -R u+w /tmp/verify-* 2>/dev/null || true
rm -rf /tmp/verify-*
VERDIR=$(mktemp -d /tmp/verify-XXXXXX)
cleanup() { chmod -R u+w "$VERDIR" 2>/dev/null || true; rm -rf "$VERDIR"; }
trap cleanup EXIT
tar -xzf - -C "$VERDIR"
cd "$VERDIR"
rc=0
"$@" || rc=$?
exit "$rc"`
)

// SandboxVerifyConfig configures a SandboxVerifyRunner that executes
// verification commands inside ephemeral debug-enabled AgentService sessions
// via ExecSession (so ax-server does not need a local Go/gcc toolchain).
type SandboxVerifyConfig struct {
	AXClient      v1alpha1.AXClient
	AgentClient   v1alpha1.AgentServiceClient
	Atespace      string
	SwarmID       string
	Image         string
	WorkspaceName string
	// Gateway optionally attaches an egress Gateway to verifier sessions. Leave
	// empty (default) for zero-egress isolation (no external network, no API keys).
	Gateway          string
	Agent            string
	SnapshotFidelity ateapipb.SnapshotFidelity
	MaxSlots         int
	TTLSeconds       int32
}

// SandboxVerifyRunner streams worktree snapshots as tar.gz archives into a
// bounded pool of lazily-created warm verifier sessions (default 3) per Swarm
// so parallel candidate evaluations execute concurrently inside isolated
// /tmp/verify-* directories.
type SandboxVerifyRunner struct {
	cfg      SandboxVerifyConfig
	maxSlots int

	sem      chan struct{} // bounds concurrent ExecSession calls to maxSlots
	wsOnceMu sync.Mutex    // serializes one-time lazy verifier workspace setup

	mu            sync.Mutex // guards closed, workspaceName, idle, and allSessions
	closed        bool
	workspaceName string
	idle          []string            // LIFO stack of warm idle sessions
	allSessions   map[string]struct{} // all live sessions owned by this runner
}

// NewSandboxVerifyRunner creates a SandboxVerifyRunner with defaults applied.
func NewSandboxVerifyRunner(cfg SandboxVerifyConfig) (*SandboxVerifyRunner, error) {
	if cfg.AgentClient == nil {
		return nil, errors.New("sandbox verify: AgentClient is required")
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
	if cfg.TTLSeconds <= 0 {
		cfg.TTLSeconds = axbackend.ComputeSessionTTLSeconds(0)
	}
	maxSlots := cfg.MaxSlots
	if maxSlots <= 0 {
		maxSlots = defaultSandboxVerifyMaxSlots
	}
	return &SandboxVerifyRunner{
		cfg:         cfg,
		maxSlots:    maxSlots,
		sem:         make(chan struct{}, maxSlots),
		allSessions: make(map[string]struct{}),
	}, nil
}

// Run satisfies gate.VerifyRunner by packing dir into an in-memory tar.gz
// archive, checking out a warm verifier session from the bounded slot pool,
// cleaning /tmp/verify-* between calls, and running argv.
func (r *SandboxVerifyRunner) Run(ctx context.Context, dir string, extraEnv, argv []string) (string, error) {
	if len(argv) == 0 {
		return "", nil
	}
	archive, err := tarDirGzip(dir)
	if err != nil {
		return "", fmt.Errorf("packing verify dir: %w", err)
	}
	envMap := make(map[string]string, len(extraEnv))
	for _, kv := range extraEnv {
		if k, v, ok := strings.Cut(kv, "="); ok && k != "" {
			envMap[k] = v
		}
	}
	cmd := make([]string, 0, 4+len(argv))
	cmd = append(cmd, "sh", "-c", sandboxVerifyScript, "_")
	cmd = append(cmd, argv...)

	select {
	case r.sem <- struct{}{}:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	defer func() { <-r.sem }()

	var resp *v1alpha1.ExecSessionResponse
	for attempt := 0; attempt < 2; attempt++ {
		sessID, serr := r.checkoutSession(ctx)
		if serr != nil {
			return "", serr
		}
		resp, err = r.cfg.AgentClient.ExecSession(ctx, &v1alpha1.ExecSessionRequest{
			Atespace:  r.cfg.Atespace,
			SessionId: sessID,
			Command:   cmd,
			Cwd:       v1alpha1.DefaultWorkspacePath,
			Stdin:     archive,
			Env:       envMap,
		})
		if err != nil {
			isNotFound := status.Code(err) == codes.NotFound
			r.discardSession(ctx, sessID, isNotFound)
			if attempt == 0 && isRetryableVerifyExecErr(ctx, err) {
				continue
			}
			return "", fmt.Errorf("sandbox verify exec: %w", err)
		}
		r.returnSession(sessID)
		break
	}
	var out bytes.Buffer
	out.Write(resp.GetStdout())
	if len(resp.GetStderr()) > 0 {
		if out.Len() > 0 && !bytes.HasSuffix(out.Bytes(), []byte("\n")) {
			out.WriteByte('\n')
		}
		out.Write(resp.GetStderr())
	}
	if resp.GetExitCode() != 0 {
		return out.String(), fmt.Errorf("sandbox verify exited %d", resp.GetExitCode())
	}
	return out.String(), nil
}

func (r *SandboxVerifyRunner) returnSession(sessID string) {
	if sessID == "" {
		return
	}
	r.mu.Lock()
	if !r.closed {
		if _, tracked := r.allSessions[sessID]; tracked {
			r.idle = append(r.idle, sessID)
		}
	}
	r.mu.Unlock()
}

func (r *SandboxVerifyRunner) discardSession(ctx context.Context, sessID string, alreadyNotFound bool) {
	if sessID == "" {
		return
	}
	r.mu.Lock()
	_, owned := r.allSessions[sessID]
	delete(r.allSessions, sessID)
	r.mu.Unlock()

	if !owned || alreadyNotFound {
		return
	}
	delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sandboxVerifyDiscardDeleteTimeout)
	defer cancel()
	_, _ = r.cfg.AgentClient.DeleteSession(delCtx, &v1alpha1.DeleteSessionRequest{
		Atespace:  r.cfg.Atespace,
		SessionId: sessID,
	})
}

// Close marks the runner closed and deletes all pooled verification sessions.
func (r *SandboxVerifyRunner) Close(ctx context.Context) error {
	r.mu.Lock()
	r.closed = true
	ids := make([]string, 0, len(r.allSessions))
	for sessID := range r.allSessions {
		ids = append(ids, sessID)
	}
	r.idle = nil
	clear(r.allSessions)
	r.mu.Unlock()

	sort.Strings(ids)
	var errs []error
	for _, sessID := range ids {
		if _, err := r.cfg.AgentClient.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{
			Atespace:  r.cfg.Atespace,
			SessionId: sessID,
		}); err != nil && status.Code(err) != codes.NotFound {
			errs = append(errs, fmt.Errorf("deleting sandbox verify session %s: %w", sessID, err))
		}
	}
	return errors.Join(errs...)
}

func (r *SandboxVerifyRunner) checkoutSession(ctx context.Context) (string, error) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return "", errors.New("sandbox verify runner is closed")
	}
	if n := len(r.idle); n > 0 {
		sessID := r.idle[n-1]
		r.idle = r.idle[:n-1]
		r.mu.Unlock()
		return sessID, nil
	}
	r.mu.Unlock()

	wsName, err := r.ensureWorkspace(ctx)
	if err != nil {
		return "", err
	}
	ttl := r.cfg.TTLSeconds
	if ttl <= 0 {
		ttl = axbackend.ComputeSessionTTLSeconds(0)
	}
	if deadline, ok := ctx.Deadline(); ok {
		if ctxTTL := axbackend.ComputeSessionTTLSeconds(time.Until(deadline)); ctxTTL > ttl {
			ttl = ctxTTL
		}
	}
	idle := int32(60)
	labels := map[string]string{
		"ax-swarm/role":  "verifier",
		"ax-swarm/swarm": r.cfg.SwarmID,
	}
	if r.cfg.Gateway == "" {
		labels["ax.io/egress"] = "none"
	}
	req := &v1alpha1.CreateSessionRequest{
		Atespace:           r.cfg.Atespace,
		Agent:              r.cfg.Agent,
		SessionId:          uuid.NewString(),
		Commands:           []string{"sleep", "infinity"},
		Labels:             labels,
		IdleSuspendSeconds: &idle,
		SnapshotFidelity:   r.cfg.SnapshotFidelity,
		Debug:              true,
		TtlSeconds:         ttl,
	}
	if wsName != "" {
		req.Workspace = &v1alpha1.WorkspaceRef{Name: wsName}
	}
	if r.cfg.Gateway != "" {
		req.Gateway = &v1alpha1.GatewayRef{Name: r.cfg.Gateway}
	}
	sess, err := r.cfg.AgentClient.CreateSession(ctx, req)
	if err != nil {
		return "", fmt.Errorf("creating sandbox verify session: %w", err)
	}
	sessID := sess.GetId()

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sandboxVerifyDiscardDeleteTimeout)
		defer cancel()
		_, _ = r.cfg.AgentClient.DeleteSession(delCtx, &v1alpha1.DeleteSessionRequest{
			Atespace:  r.cfg.Atespace,
			SessionId: sessID,
		})
		return "", errors.New("sandbox verify runner is closed")
	}
	r.allSessions[sessID] = struct{}{}
	r.mu.Unlock()
	return sessID, nil
}

func (r *SandboxVerifyRunner) ensureWorkspace(ctx context.Context) (string, error) {
	if r.cfg.WorkspaceName != "" {
		return r.cfg.WorkspaceName, nil
	}
	r.mu.Lock()
	cached := r.workspaceName
	r.mu.Unlock()
	if cached != "" {
		return cached, nil
	}

	r.wsOnceMu.Lock()
	defer r.wsOnceMu.Unlock()

	r.mu.Lock()
	cached = r.workspaceName
	r.mu.Unlock()
	if cached != "" {
		return cached, nil
	}

	wsName, err := r.ensureWorkspaceLocked(ctx)
	if err != nil {
		return "", err
	}
	if wsName != "" {
		r.mu.Lock()
		r.workspaceName = wsName
		r.mu.Unlock()
	}
	return wsName, nil
}

func (r *SandboxVerifyRunner) ensureWorkspaceLocked(ctx context.Context) (string, error) {
	if r.cfg.WorkspaceName != "" {
		return r.cfg.WorkspaceName, nil
	}
	if r.cfg.AXClient == nil || r.cfg.Image == "" {
		return "", nil
	}
	sum := sha256.Sum256([]byte(r.cfg.Image))
	wsName := "swarm-verify-ws-" + hex.EncodeToString(sum[:6])
	existing, err := r.cfg.AXClient.GetWorkspace(ctx, &v1alpha1.GetWorkspaceRequest{
		Atespace: r.cfg.Atespace,
		Name:     wsName,
	})
	if err == nil && existing.GetStatus().GetPhase() != v1alpha1.WorkspacePhaseFailed {
		return wsName, nil
	}
	if err != nil && status.Code(err) != codes.NotFound {
		return "", fmt.Errorf("getting verify workspace %s: %w", wsName, err)
	}
	ws := &v1alpha1.Workspace{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindWorkspace,
		Metadata: &v1alpha1.ObjectMeta{
			Name:     wsName,
			Atespace: r.cfg.Atespace,
			Labels:   map[string]string{"ax-swarm/role": "verifier"},
		},
		Spec: &v1alpha1.WorkspaceSpec{
			Profile: &v1alpha1.Profile{
				Image:            r.cfg.Image,
				SnapshotFidelity: r.cfg.SnapshotFidelity,
			},
		},
	}
	if _, err := r.cfg.AXClient.CreateWorkspace(ctx, &v1alpha1.CreateWorkspaceRequest{Workspace: ws}); err != nil && status.Code(err) != codes.AlreadyExists {
		return "", fmt.Errorf("creating verify workspace %s: %w", wsName, err)
	}
	return wsName, nil
}

func isRetryableVerifyExecErr(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	switch status.Code(err) {
	case codes.NotFound, codes.Unavailable:
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	msg := err.Error()
	upper := strings.ToUpper(msg)
	return strings.Contains(upper, "TASK_STATE_CRASHED") ||
		strings.Contains(upper, "RST_STREAM") ||
		strings.Contains(strings.ToLower(msg), "transport is closing") ||
		strings.Contains(upper, "EOF")
}

func tarDirGzip(root string) ([]byte, error) {
	var rels []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", ".ax", ".uniharness":
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() || d.Name() == ".git" {
			return nil
		}
		rel, rerr := filepath.Rel(root, p)
		if rerr != nil {
			return rerr
		}
		rels = append(rels, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(rels)

	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, rel := range rels {
		full := filepath.Join(root, filepath.FromSlash(rel))
		info, err := os.Stat(full)
		if err != nil {
			_ = tw.Close()
			_ = gz.Close()
			return nil, err
		}
		data, err := os.ReadFile(full)
		if err != nil {
			_ = tw.Close()
			_ = gz.Close()
			return nil, err
		}
		hdr := &tar.Header{
			Name: rel,
			Mode: int64(info.Mode().Perm()),
			Size: int64(len(data)),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			_ = tw.Close()
			_ = gz.Close()
			return nil, err
		}
		if _, err := tw.Write(data); err != nil {
			_ = tw.Close()
			_ = gz.Close()
			return nil, err
		}
	}
	if err := tw.Close(); err != nil {
		_ = gz.Close()
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
