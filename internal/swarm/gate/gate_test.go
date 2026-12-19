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

	"github.com/google/ax/internal/swarm/board"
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

func makePatch(t *testing.T, repoDir, filename, newContent string) string {
	t.Helper()
	tmp := t.TempDir()
	_ = os.RemoveAll(tmp)
	runGit(t, repoDir, "worktree", "add", "--detach", tmp, "HEAD")
	defer func() {
		_, _ = exec.Command("git", "-C", repoDir, "worktree", "remove", "--force", tmp).CombinedOutput()
	}()
	full := filepath.Join(tmp, filename)
	if err := os.WriteFile(full, []byte(newContent), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, tmp, "add", "-N", filename)
	return runGit(t, tmp, "diff", "HEAD")
}

func TestParseScore(t *testing.T) {
	v, ok := ParseScore("ok\nSCORE=0.42\nSCORE=0.95\n")
	if !ok || v != 0.95 {
		t.Fatalf("got (%v, %v), want (0.95, true)", v, ok)
	}
	if _, ok := ParseScore("no score here"); ok {
		t.Fatal("expected ok=false")
	}
}

func TestGateFastCheckAbortsBeforeVerify(t *testing.T) {
	repo := initTestRepo(t, map[string]string{"a.txt": "hello\n"})
	marker := filepath.Join(t.TempDir(), "verify-ran")
	b := board.NewMemoryStore()
	defer b.Close()

	g, err := New(context.Background(), Config{
		RepoDir:   repo,
		Mode:      ModeCollaborative,
		FastCheck: []string{"bash", "-c", "echo fast-fail >&2; exit 1"},
		VerifyCmd: []string{"bash", "-c", "touch " + marker + "; exit 0"},
		Board:     b,
	})
	if err != nil {
		t.Fatal(err)
	}
	patch := makePatch(t, repo, "a.txt", "world\n")
	res := g.Submit(context.Background(), Submission{Worker: "w1", Patch: patch})
	if res.Accepted || res.Stage != "fast_check" {
		t.Fatalf("expected fast_check rejection, got %+v", res)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatal("verify command should not have run after fast_check failure")
	}
	msgs, _ := b.Read(context.Background(), 0, board.Filter{To: "w1"})
	if len(msgs) != 1 || !strings.Contains(msgs[0].Body, "fast-fail") {
		t.Fatalf("expected targeted rejection message, got %+v", msgs)
	}
}

func TestGateSpeculativeLeaderboardAndApplyBest(t *testing.T) {
	repo := initTestRepo(t, map[string]string{"val.txt": "0.0\n"})
	b := board.NewMemoryStore()
	defer b.Close()

	g, err := New(context.Background(), Config{
		RepoDir:   repo,
		Mode:      ModeSpeculative,
		VerifyCmd: []string{"bash", "-c", "echo SCORE=$(cat val.txt)"},
		Board:     b,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		worker string
		val    string
	}{
		{"w1", "0.2"},
		{"w2", "0.9"},
		{"w3", "0.5"},
	} {
		patch := makePatch(t, repo, "val.txt", tc.val+"\n")
		res := g.Submit(context.Background(), Submission{Worker: tc.worker, Patch: patch, Summary: "try " + tc.val})
		if !res.Accepted {
			t.Fatalf("%s rejected: %+v", tc.worker, res)
		}
	}
	best, err := g.ApplyBest(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if best.Worker != "w2" || best.Score != 0.9 {
		t.Fatalf("unexpected best: %+v", best)
	}
	raw, err := os.ReadFile(filepath.Join(repo, "val.txt"))
	if err != nil || strings.TrimSpace(string(raw)) != "0.9" {
		t.Fatalf("expected applied val.txt=0.9, got %q (err=%v)", string(raw), err)
	}
}

func TestValidatePatchGuards(t *testing.T) {
	nestedGoMod := `diff --git a/sub/go.mod b/sub/go.mod
new file mode 100644
--- /dev/null
+++ b/sub/go.mod
@@ -0,0 +1 @@
+module example.com/sub
diff --git a/sub/foo.go b/sub/foo.go
new file mode 100644
--- /dev/null
+++ b/sub/foo.go
@@ -0,0 +1 @@
+package sub
`
	if err := ValidatePatch(nestedGoMod, true); err == nil || !strings.Contains(err.Error(), "nested go.mod") {
		t.Fatalf("expected nested go.mod rejection, got %v", err)
	}

	rootGoModEdit := `diff --git a/go.mod b/go.mod
--- a/go.mod
+++ b/go.mod
@@ -1 +1,2 @@
 module example.com/root
+// comment
diff --git a/foo.go b/foo.go
--- a/foo.go
+++ b/foo.go
@@ -1 +1 @@
-package root
+package root
`
	if err := ValidatePatch(rootGoModEdit, true); err != nil {
		t.Fatalf("expected root go.mod + foo.go allowed, got %v", err)
	}

	noGoFiles := `diff --git a/README.md b/README.md
--- a/README.md
+++ b/README.md
@@ -1 +1 @@
-old
+new
`
	if err := ValidatePatch(noGoFiles, true); err == nil || !strings.Contains(err.Error(), "zero .go files") {
		t.Fatalf("expected zero .go files rejection, got %v", err)
	}
	if err := ValidatePatch(noGoFiles, false); err != nil {
		t.Fatalf("expected non-Go repo allowed, got %v", err)
	}
}
