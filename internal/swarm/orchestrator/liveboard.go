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

package orchestrator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/internal/swarm/mcp"
)

const liveBoardMirrorTimeout = 2 * time.Second

// mirrorBoardStore wraps a local board.Store and mirrors writes (Post, Claim,
// Release) to either an in-process SwarmBoardRouter store or a remote HTTP
// SwarmBoardRouter namespace on a best-effort basis.
type mirrorBoardStore struct {
	local  board.Store
	inproc board.Store
	remote *mcp.Client
}

func newMirrorBoardStore(local board.Store, remote *mcp.Client) *mirrorBoardStore {
	return &mirrorBoardStore{local: local, remote: remote}
}

func newInProcMirrorBoardStore(local, inproc board.Store) *mirrorBoardStore {
	return &mirrorBoardStore{local: local, inproc: inproc}
}

func (m *mirrorBoardStore) Post(ctx context.Context, entry board.Entry) (board.Entry, error) {
	saved, err := m.local.Post(ctx, entry)
	if err != nil {
		return saved, err
	}
	if m.inproc != nil {
		mctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), liveBoardMirrorTimeout)
		_, _ = m.inproc.Post(mctx, saved)
		cancel()
	} else if m.remote != nil {
		mctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), liveBoardMirrorTimeout)
		_, _ = m.remote.PostEntry(mctx, saved)
		cancel()
	}
	return saved, nil
}

func (m *mirrorBoardStore) Read(ctx context.Context, sinceSeq int64, filter board.Filter) ([]board.Entry, error) {
	return m.local.Read(ctx, sinceSeq, filter)
}

func (m *mirrorBoardStore) Subscribe(ctx context.Context, target string) (<-chan board.Entry, error) {
	return m.local.Subscribe(ctx, target)
}

func (m *mirrorBoardStore) Claim(ctx context.Context, worker string, paths []string, ttl time.Duration) ([]board.Claim, error) {
	claims, err := m.local.Claim(ctx, worker, paths, ttl)
	if err != nil {
		return claims, err
	}
	if m.inproc != nil {
		mctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), liveBoardMirrorTimeout)
		_, _ = m.inproc.Claim(mctx, worker, paths, ttl)
		cancel()
	} else if m.remote != nil {
		mctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), liveBoardMirrorTimeout)
		_, _ = m.remote.ClaimFor(mctx, worker, paths, ttl)
		cancel()
	}
	return claims, nil
}

func (m *mirrorBoardStore) Release(ctx context.Context, worker string, paths []string) error {
	if err := m.local.Release(ctx, worker, paths); err != nil {
		return err
	}
	if m.inproc != nil {
		mctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), liveBoardMirrorTimeout)
		_ = m.inproc.Release(mctx, worker, paths)
		cancel()
	} else if m.remote != nil {
		mctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), liveBoardMirrorTimeout)
		_ = m.remote.ReleaseFor(mctx, worker, paths)
		cancel()
	}
	return nil
}

func (m *mirrorBoardStore) Renew(ctx context.Context, worker string, paths []string, ttl time.Duration) ([]board.Claim, error) {
	return m.local.Renew(ctx, worker, paths, ttl)
}

func (m *mirrorBoardStore) ListClaims(ctx context.Context) ([]board.Claim, error) {
	return m.local.ListClaims(ctx)
}

func (m *mirrorBoardStore) Close() error {
	return m.local.Close()
}

func randomSwarmID() (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return "swarm-" + hex.EncodeToString(buf[:]), nil
}

func formatContractBoardSummary(plan *ContractPlan, committedPath string) string {
	if plan == nil || len(plan.Tasks) == 0 {
		return ""
	}
	var sb strings.Builder
	sb.WriteString("coordinator contract: ")
	if committedPath != "" {
		fmt.Fprintf(&sb, "shared types committed in %s; ", committedPath)
	}
	for i, t := range plan.Tasks {
		if i > 0 {
			sb.WriteString(" | ")
		}
		files := strings.Join(t.Files, ",")
		if files == "" {
			files = "unscoped"
		}
		contract := strings.TrimSpace(t.Contract)
		if len(contract) > 160 {
			contract = contract[:160] + "..."
		}
		fmt.Fprintf(&sb, "%s(%s): %s", t.ID, files, contract)
		if sb.Len() > 1100 {
			sb.WriteString(" | ...")
			break
		}
	}
	return sb.String()
}

func formatMergedPatchSummary(workerID string, ownedPaths []string, summary string) string {
	scope := strings.Join(ownedPaths, ",")
	if scope == "" {
		scope = "repo"
	}
	msg := strings.TrimSpace(summary)
	if msg == "" {
		msg = "merged"
	}
	if len(msg) > 240 {
		msg = msg[:240] + "..."
	}
	return fmt.Sprintf("merged patch from %s (%s): %s", workerID, scope, msg)
}
