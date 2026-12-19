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

package gate

import (
	"context"
	"fmt"
	"os"
)

// CaptureDiff returns a unified git diff of all tracked and untracked changes
// relative to HEAD in workDir without modifying workDir's real git index.
func CaptureDiff(ctx context.Context, workDir string) (string, error) {
	tmpIdx, err := os.CreateTemp("", "ax-swarm-idx-*")
	if err != nil {
		return "", fmt.Errorf("create temp index: %w", err)
	}
	tmpIdxPath := tmpIdx.Name()
	_ = tmpIdx.Close()
	defer os.Remove(tmpIdxPath)

	_ = os.Remove(tmpIdxPath)
	env := []string{"GIT_INDEX_FILE=" + tmpIdxPath}
	// Populate the temp index from HEAD without copying the worktree's index
	// file. Copying the file advances its mtime and can defeat git's racy-git
	// check when a worker writes a same-size edit within the same tick.
	if out, err := gitOutput(ctx, workDir, env, "read-tree", "HEAD"); err != nil {
		return "", fmt.Errorf("read HEAD into temp index: %v (%s)", err, out)
	}
	if out, err := gitOutput(ctx, workDir, env, "add", "-A"); err != nil {
		return "", fmt.Errorf("stage changes in temp index: %v (%s)", err, out)
	}
	diff, err := gitOutput(ctx, workDir, env, "diff", "--cached", "HEAD")
	if err != nil {
		return "", fmt.Errorf("git diff: %v (%s)", err, diff)
	}
	return diff, nil
}
