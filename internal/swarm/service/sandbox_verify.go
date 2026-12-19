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
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const sandboxVerifyScript = `set -e
rm -rf /tmp/verify-*
VERDIR=$(mktemp -d /tmp/verify-XXXXXX)
cleanup() { rm -rf "$VERDIR"; }
trap cleanup EXIT
tar -xzf - -C "$VERDIR"
cd "$VERDIR"
rc=0
"$@" || rc=$?
exit "$rc"`

// SandboxVerifyConfig configures a SandboxVerifyRunner that executes
// verification commands inside an ephemeral debug-enabled AgentService session
// via ExecSession (so ax-server does not need a local Go/gcc toolchain).
type SandboxVerifyConfig struct {
	AXClient         v1alpha1.AXClient
	AgentClient      v1alpha1.AgentServiceClient
	Atespace         string
	SwarmID          string
	Image            string
	WorkspaceName    string
	Gateway          string
	Agent            string
	SnapshotFidelity ateapipb.SnapshotFidelity
}

// SandboxVerifyRunner streams worktree snapshots as tar.gz archives into a
// single lazily-created warm verifier session per Swarm and executes
// verification commands sequentially inside clean /tmp/verify-* directories.
type SandboxVerifyRunner struct {
	cfg SandboxVerifyConfig

	execMu    sync.Mutex // serializes verification execs on the pooled verifier session
	mu        sync.Mutex // guards sessionID and closed
	sessionID string
	closed    bool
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
		cfg.Agent = "fast"
	}
	if cfg.SnapshotFidelity == ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED {
		cfg.SnapshotFidelity = ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	}
	return &SandboxVerifyRunner{cfg: cfg}, nil
}

// Run satisfies gate.VerifyRunner by packing dir into an in-memory tar.gz
// archive, sending it over ExecSession stdin into the Swarm's pooled warm
// verifier session, cleaning /tmp/verify-* between calls, and running argv.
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

	r.execMu.Lock()
	defer r.execMu.Unlock()

	var resp *v1alpha1.ExecSessionResponse
	for attempt := 0; attempt < 2; attempt++ {
		sessID, serr := r.ensureSession(ctx)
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
			if attempt == 0 && status.Code(err) == codes.NotFound {
				r.invalidateSession(sessID)
				continue
			}
			return "", fmt.Errorf("sandbox verify exec: %w", err)
		}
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

func (r *SandboxVerifyRunner) invalidateSession(sessID string) {
	r.mu.Lock()
	if r.sessionID == sessID {
		r.sessionID = ""
	}
	r.mu.Unlock()
}

// Close deletes the ephemeral verification session if one was created.
func (r *SandboxVerifyRunner) Close(ctx context.Context) error {
	r.mu.Lock()
	r.closed = true
	sessID := r.sessionID
	r.sessionID = ""
	r.mu.Unlock()
	if sessID == "" {
		return nil
	}
	if _, err := r.cfg.AgentClient.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{
		Atespace:  r.cfg.Atespace,
		SessionId: sessID,
	}); err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("deleting sandbox verify session %s: %w", sessID, err)
	}
	return nil
}

func (r *SandboxVerifyRunner) ensureSession(ctx context.Context) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return "", errors.New("sandbox verify runner is closed")
	}
	if r.sessionID != "" {
		return r.sessionID, nil
	}

	wsName, err := r.ensureWorkspaceLocked(ctx)
	if err != nil {
		return "", err
	}
	idle := int32(60)
	req := &v1alpha1.CreateSessionRequest{
		Atespace:           r.cfg.Atespace,
		Agent:              r.cfg.Agent,
		SessionId:          uuid.NewString(),
		Labels:             map[string]string{"ax-swarm/role": "verifier", "ax-swarm/swarm": r.cfg.SwarmID},
		IdleSuspendSeconds: &idle,
		SnapshotFidelity:   r.cfg.SnapshotFidelity,
		Debug:              true,
		TtlSeconds:         600,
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
	r.sessionID = sess.GetId()
	return r.sessionID, nil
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
