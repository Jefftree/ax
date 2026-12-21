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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func initTestRepo(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		full := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	runGit(t, dir, "init", "-b", "main")
	runGit(t, dir, "config", "user.name", "test")
	runGit(t, dir, "config", "user.email", "test@local")
	runGit(t, dir, "add", "-A")
	runGit(t, dir, "commit", "-m", "initial")
	return dir
}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return string(out)
}

func TestWorktreeCaptureDiffAndStripDiffFiles(t *testing.T) {
	repo := initTestRepo(t, map[string]string{
		"main.go": "package demo\n",
	})
	head := strings.TrimSpace(runGit(t, repo, "rev-parse", "HEAD"))

	wt, err := CreateWorktree(context.Background(), repo, head)
	if err != nil {
		t.Fatalf("CreateWorktree: %v", err)
	}
	defer RemoveWorktree(repo, wt)

	if err := os.WriteFile(filepath.Join(wt, "main.go"), []byte("package demo\nfunc OK() bool { return true }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wt, "swarm_contract_spec_test.go"), []byte("package demo\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	diff, err := CaptureDiff(context.Background(), wt)
	if err != nil {
		t.Fatalf("CaptureDiff: %v", err)
	}
	if !strings.Contains(diff, "func OK() bool { return true }") || !strings.Contains(diff, "swarm_contract_spec_test.go") {
		t.Fatalf("unexpected captured diff:\n%s", diff)
	}

	clean, stripped := StripContractTestDiffs(diff)
	if len(stripped) != 1 || stripped[0] != "swarm_contract_spec_test.go" {
		t.Fatalf("stripped = %v, want [swarm_contract_spec_test.go]", stripped)
	}
	if strings.Contains(clean, "swarm_contract_spec_test.go") || !strings.Contains(clean, "func OK() bool { return true }") {
		t.Fatalf("unexpected cleaned diff:\n%s", clean)
	}
}

func TestStripNewTestFilesFromDirPreservesStarterTests(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "engine_test.go"), []byte("package strip\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	orig := SnapshotTestFiles(dir)
	if err := os.WriteFile(filepath.Join(dir, "broker_unit_test.go"), []byte("package strip\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "swarm_contract_test.go"), []byte("package strip\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	strippedDir, err := StripNewTestFilesFromDir(dir, orig)
	if err != nil {
		t.Fatalf("StripNewTestFilesFromDir: %v", err)
	}
	if len(strippedDir) != 2 {
		t.Fatalf("strippedDir = %v, want 2", strippedDir)
	}
	if _, err := os.Stat(filepath.Join(dir, "engine_test.go")); err != nil {
		t.Fatalf("starter engine_test.go should be preserved in dir: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "broker_unit_test.go")); !os.IsNotExist(err) {
		t.Fatalf("broker_unit_test.go should be removed from dir")
	}
}
