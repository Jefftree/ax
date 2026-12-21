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

// Package gate provides generic git worktree, diff capture/stripping, and
// test-file snapshot utilities used by the AX swarm coordinator and verifier.
package gate

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
)

// VerifyRunner executes a verification command for dir and returns its
// combined stdout/stderr output.
type VerifyRunner func(ctx context.Context, dir string, extraEnv, argv []string) (string, error)

// repoWorktreeLocks serializes `git worktree add/remove` per repository so
// concurrent workers and verifications do not race on .git/worktrees metadata.
var repoWorktreeLocks sync.Map // clean repoDir -> *sync.Mutex

func lockRepoWorktree(repoDir string) func() {
	key := filepath.Clean(repoDir)
	v, _ := repoWorktreeLocks.LoadOrStore(key, &sync.Mutex{})
	mu := v.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// CreateWorktree adds a detached git worktree at sha, serialized per repository
// so concurrent workers and verifications do not race on .git/worktrees.
func CreateWorktree(ctx context.Context, repoDir, sha string) (string, error) {
	dir, err := os.MkdirTemp("", "ax-swarm-wt-*")
	if err != nil {
		return "", err
	}
	_ = os.RemoveAll(dir)
	unlock := lockRepoWorktree(repoDir)
	defer unlock()
	if out, err := gitOutput(ctx, repoDir, nil, "worktree", "add", "--detach", dir, sha); err != nil {
		_ = os.RemoveAll(dir)
		return "", fmt.Errorf("git worktree add: %v (%s)", err, out)
	}
	return dir, nil
}

// RemoveWorktree removes a detached git worktree, serialized per repository.
func RemoveWorktree(repoDir, wt string) {
	unlock := lockRepoWorktree(repoDir)
	defer unlock()
	_, _ = gitOutput(context.Background(), repoDir, nil, "worktree", "remove", "--force", wt)
	_ = os.RemoveAll(wt)
}

func gitOutput(ctx context.Context, dir string, extraEnv []string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return buf.String(), err
}
