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
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// SnapshotTestFiles returns the set of relative slash-separated *_test.go paths
// currently present under dir (skipping .git, .ax, .uniharness, verify, vendor,
// and hidden directories/files).
func SnapshotTestFiles(dir string) map[string]struct{} {
	out := make(map[string]struct{})
	if strings.TrimSpace(dir) == "" {
		return out
	}
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if p == dir {
			return nil
		}
		name := d.Name()
		if d.IsDir() {
			if isSkippedTestWalkDir(name) {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, "_test.go") {
			return nil
		}
		rel, rerr := filepath.Rel(dir, p)
		if rerr != nil {
			return nil
		}
		out[filepath.ToSlash(filepath.Clean(rel))] = struct{}{}
		return nil
	})
	return out
}

func snapshotTestFilesAtCommit(ctx context.Context, repoDir, sha string) map[string]struct{} {
	out, err := gitOutput(ctx, repoDir, nil, "ls-tree", "-r", "--name-only", sha)
	if err != nil {
		return SnapshotTestFiles(repoDir)
	}
	res := make(map[string]struct{})
	for _, line := range strings.Split(out, "\n") {
		p := strings.TrimSpace(line)
		if p == "" {
			continue
		}
		p = filepath.ToSlash(filepath.Clean(p))
		if isIgnoredTestPath(p) || !strings.HasSuffix(p, "_test.go") {
			continue
		}
		res[p] = struct{}{}
	}
	return res
}

// StripNewTestFilesFromDir deletes every *_test.go file under dir whose
// relative path is neither in origTestFiles nor in keepExtra, returning the
// sorted list of removed relative paths. Starter tests in origTestFiles are
// preserved intact.
func StripNewTestFilesFromDir(dir string, origTestFiles map[string]struct{}, keepExtra ...string) ([]string, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, nil
	}
	keep := make(map[string]struct{}, len(origTestFiles)+len(keepExtra))
	for p := range origTestFiles {
		keep[filepath.ToSlash(filepath.Clean(p))] = struct{}{}
	}
	for _, p := range keepExtra {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			keep[filepath.ToSlash(filepath.Clean(trimmed))] = struct{}{}
		}
	}

	var toDelete []string
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return nil
		}
		if p == dir {
			return nil
		}
		name := d.Name()
		if d.IsDir() {
			if isSkippedTestWalkDir(name) {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, "_test.go") {
			return nil
		}
		rel, rerr := filepath.Rel(dir, p)
		if rerr != nil {
			return nil
		}
		norm := filepath.ToSlash(filepath.Clean(rel))
		if _, ok := keep[norm]; ok {
			return nil
		}
		toDelete = append(toDelete, norm)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(toDelete)
	var removed []string
	for _, rel := range toDelete {
		if rerr := os.Remove(filepath.Join(dir, filepath.FromSlash(rel))); rerr != nil && !os.IsNotExist(rerr) {
			return removed, fmt.Errorf("remove %s: %w", rel, rerr)
		}
		removed = append(removed, rel)
	}
	return removed, nil
}

// OrigTestFiles returns a copy of the *_test.go file set recorded at OrigBaseSHA.
func (g *Gate) OrigTestFiles() map[string]struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make(map[string]struct{}, len(g.origTestFiles))
	for k := range g.origTestFiles {
		out[k] = struct{}{}
	}
	return out
}

// StripNewTestFiles removes all newly-created *_test.go files (not present at
// OrigBaseSHA) from both the staging branch and working tree of RepoDir while
// preserving all starter *_test.go files.
func (g *Gate) StripNewTestFiles(ctx context.Context) ([]string, error) {
	return g.StripNewTestFilesKeeping(ctx)
}

// StripNewTestFilesKeeping removes all newly-created *_test.go files (not
// present at OrigBaseSHA and not listed in keepExtra) from both the staging
// branch and working tree of RepoDir while preserving starter *_test.go files
// and any explicitly kept paths.
func (g *Gate) StripNewTestFilesKeeping(ctx context.Context, keepExtra ...string) ([]string, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	keep := make(map[string]struct{}, len(g.origTestFiles)+len(keepExtra))
	for p := range g.origTestFiles {
		keep[p] = struct{}{}
	}
	for _, p := range keepExtra {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			keep[filepath.ToSlash(filepath.Clean(trimmed))] = struct{}{}
		}
	}

	removedSet := make(map[string]struct{})
	var trackedToRemove []string

	if out, err := gitOutput(ctx, g.cfg.RepoDir, nil, "ls-files"); err == nil {
		for _, line := range strings.Split(out, "\n") {
			p := strings.TrimSpace(line)
			if p == "" {
				continue
			}
			norm := filepath.ToSlash(filepath.Clean(p))
			if isIgnoredTestPath(norm) || !strings.HasSuffix(norm, "_test.go") {
				continue
			}
			if _, ok := keep[norm]; ok {
				continue
			}
			trackedToRemove = append(trackedToRemove, norm)
		}
	}
	sort.Strings(trackedToRemove)

	if len(trackedToRemove) > 0 {
		rmArgs := append([]string{"rm", "-f", "--"}, trackedToRemove...)
		if out, err := gitOutput(ctx, g.cfg.RepoDir, nil, rmArgs...); err != nil {
			return nil, fmt.Errorf("git rm new test files: %v (%s)", err, out)
		}
		if out, err := gitOutput(ctx, g.cfg.RepoDir, g.gitAuthorEnv(), "commit", "-m", "swarm: strip newly-added test files"); err != nil {
			return nil, fmt.Errorf("git commit strip new test files: %v (%s)", err, out)
		}
		sha, err := gitOutput(ctx, g.cfg.RepoDir, nil, "rev-parse", "HEAD")
		if err != nil {
			return nil, err
		}
		g.baseSHA = strings.TrimSpace(sha)
		for _, p := range trackedToRemove {
			removedSet[p] = struct{}{}
		}
	}

	untrackedRemoved, err := StripNewTestFilesFromDir(g.cfg.RepoDir, g.origTestFiles, keepExtra...)
	if err != nil {
		return sortedKeys(removedSet), err
	}
	for _, p := range untrackedRemoved {
		removedSet[p] = struct{}{}
	}
	return sortedKeys(removedSet), nil
}

func isSkippedTestWalkDir(name string) bool {
	return name == ".git" || name == ".ax" || name == ".uniharness" || name == "verify" || name == "vendor" || strings.HasPrefix(name, ".")
}

func isIgnoredTestPath(norm string) bool {
	parts := strings.Split(norm, "/")
	for i, part := range parts {
		if i < len(parts)-1 && isSkippedTestWalkDir(part) {
			return true
		}
		if i == len(parts)-1 && strings.HasPrefix(part, ".") {
			return true
		}
	}
	return false
}
