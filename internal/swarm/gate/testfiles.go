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

func isSkippedTestWalkDir(name string) bool {
	return name == ".git" || name == ".ax" || name == ".uniharness" || name == "verify" || name == "vendor" || strings.HasPrefix(name, ".")
}
