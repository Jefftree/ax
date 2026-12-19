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

func TestGateRankBySpeedOrderingAndCap(t *testing.T) {
	t.Run("ranks by VerifyCmd runtime and posts timing to board", func(t *testing.T) {
		repo := initTestRepo(t, map[string]string{"delay.txt": "0.15\n"})
		b := board.NewMemoryStore()
		defer b.Close()

		g, err := New(context.Background(), Config{
			RepoDir:     repo,
			Mode:        ModeSpeculative,
			RankBySpeed: true,
			VerifyCmd:   []string{"bash", "-c", "sleep $(cat delay.txt)"},
			Board:       b,
		})
		if err != nil {
			t.Fatal(err)
		}

		slowPatch := makePatch(t, repo, "delay.txt", "0.20\n")
		fastPatch := makePatch(t, repo, "delay.txt", "0.01\n")

		resSlow := g.Submit(context.Background(), Submission{Worker: "spec-1", Patch: slowPatch, Summary: "slow"})
		resFast := g.Submit(context.Background(), Submission{Worker: "spec-2", Patch: fastPatch, Summary: "fast"})
		if !resSlow.Accepted || !resFast.Accepted {
			t.Fatalf("expected both accepted: slow=%+v fast=%+v", resSlow, resFast)
		}
		if resFast.Score <= resSlow.Score {
			t.Fatalf("expected fast score (%f) > slow score (%f)", resFast.Score, resSlow.Score)
		}
		if resFast.Score >= 0.999 || resSlow.Score >= 0.999 {
			t.Fatalf("expected speed scores strictly < 0.999, got fast=%f slow=%f", resFast.Score, resSlow.Score)
		}
		if resFast.Runtime <= 0 || resSlow.Runtime <= resFast.Runtime {
			t.Fatalf("unexpected runtimes: fast=%s slow=%s", resFast.Runtime, resSlow.Runtime)
		}
		best := g.Best()
		if best == nil || best.Worker != "spec-2" {
			t.Fatalf("expected spec-2 on top of leaderboard, got %+v", best)
		}
		findings, err := b.Read(context.Background(), 0, board.Filter{Kind: board.KindFinding})
		if err != nil || len(findings) != 2 {
			t.Fatalf("expected 2 findings, got %+v (err=%v)", findings, err)
		}
		if !strings.Contains(findings[0].Body, "spec-1: PASS in ") || !strings.Contains(findings[1].Body, "spec-2: PASS in ") {
			t.Fatalf("expected PASS timing in findings, got %q and %q", findings[0].Body, findings[1].Body)
		}
	})

	t.Run("ranks Go benchmarks by ns/op", func(t *testing.T) {
		repo := initTestRepo(t, map[string]string{
			"go.mod": "module example.com/spd\n\ngo 1.22\n",
			"work.go": `package spd

import "time"

func Work() { time.Sleep(5 * time.Millisecond) }
`,
			"work_test.go": `package spd

import "testing"

func TestWork(t *testing.T) { Work() }

func BenchmarkWork(b *testing.B) {
	for i := 0; i < b.N; i++ {
		Work()
	}
}
`,
		})
		g, err := New(context.Background(), Config{
			RepoDir:     repo,
			Mode:        ModeSpeculative,
			RankBySpeed: true,
			VerifyCmd:   []string{"go", "test", "./..."},
			Env:         []string{"GOTOOLCHAIN=local"},
		})
		if err != nil {
			t.Fatal(err)
		}

		slowPatch := makePatch(t, repo, "work.go", "package spd\n\nimport \"time\"\n\nfunc Work() { time.Sleep(40 * time.Millisecond) }\n")
		fastPatch := makePatch(t, repo, "work.go", "package spd\n\nimport \"time\"\n\nfunc Work() { time.Sleep(2 * time.Millisecond) }\n")

		resSlow := g.Submit(context.Background(), Submission{Worker: "spec-1", Patch: slowPatch})
		resFast := g.Submit(context.Background(), Submission{Worker: "spec-2", Patch: fastPatch})
		if !resSlow.Accepted || !resFast.Accepted {
			t.Fatalf("expected both accepted: slow=%+v fast=%+v", resSlow, resFast)
		}
		if resFast.Score <= resSlow.Score || resFast.Score >= 0.999 {
			t.Fatalf("unexpected bench scores: fast=%f (%s) slow=%f (%s)", resFast.Score, resFast.Runtime, resSlow.Score, resSlow.Runtime)
		}
		if !strings.Contains(resFast.Output, "BenchmarkWork") || g.Best().Worker != "spec-2" {
			t.Fatalf("expected BenchmarkWork output and spec-2 best, got best=%+v out=%q", g.Best(), resFast.Output)
		}
	})
}

func TestGateProfileSummaryCapture(t *testing.T) {
	repo := initTestRepo(t, map[string]string{
		"go.mod": "module example.com/prof\n\ngo 1.22\n",
		"work.go": `package prof

func Work(n int) int {
	buf := make([]int, n)
	sum := 0
	for i := range buf {
		buf[i] = i
		sum += buf[i]
	}
	return sum
}
`,
		"work_test.go": `package prof

import "testing"

func TestWork(t *testing.T) {
	if Work(10) != 45 {
		t.Fatal("wrong sum")
	}
}

func BenchmarkWork(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = Work(4096)
	}
}
`,
	})
	b := board.NewMemoryStore()
	defer b.Close()

	g, err := New(context.Background(), Config{
		RepoDir:     repo,
		Mode:        ModeSpeculative,
		RankBySpeed: true,
		VerifyCmd:   []string{"go", "test", "./..."},
		Env:         []string{"GOTOOLCHAIN=local"},
		Board:       b,
	})
	if err != nil {
		t.Fatal(err)
	}

	patch := makePatch(t, repo, "work.go", `package prof

func Work(n int) int {
	buf := make([]int, n)
	sum := 0
	for i := range buf {
		buf[i] = i
		sum += buf[i]
	}
	return sum
}
// touched
`)
	res := g.Submit(context.Background(), Submission{Worker: "spec-1", Patch: patch, Summary: "alloc impl"})
	if !res.Accepted {
		t.Fatalf("expected accepted, got %+v", res)
	}
	for _, want := range []string{"BenchmarkWork", "ns/op", "B/op", "allocs/op"} {
		if !strings.Contains(res.ProfileSummary, want) {
			t.Fatalf("ProfileSummary missing %q:\n%s", want, res.ProfileSummary)
		}
	}
	findings, err := b.Read(context.Background(), 0, board.Filter{Kind: board.KindFinding})
	if err != nil || len(findings) != 1 {
		t.Fatalf("expected 1 finding, got %+v (err=%v)", findings, err)
	}
	if !strings.Contains(findings[0].Body, "B/op") || findings[0].Metadata["profile_summary"] == "" {
		t.Fatalf("board finding missing profile summary: body=%q meta=%v", findings[0].Body, findings[0].Metadata)
	}

	// Verify pprof top table extraction handles both populated and empty outputs.
	sample := "File: t.test\nType: cpu\n      flat  flat%   sum%        cum   cum%\n     250ms   100%   100%      250ms   100%  example.com/prof.Work\n"
	got := extractPprofTopTable(sample)
	if !strings.Contains(got, "example.com/prof.Work") || strings.Contains(got, "File:") {
		t.Fatalf("unexpected extracted pprof table:\n%s", got)
	}
	if empty := extractPprofTopTable("Showing nodes accounting for 0, 0% of 0 total\n"); empty != "" {
		t.Fatalf("expected empty table for 0 samples, got %q", empty)
	}
}

func TestCleanUnusedImports(t *testing.T) {
	t.Run("removes unused fmt while preserving strings and comments", func(t *testing.T) {
		dir := t.TempDir()
		src := `// Copyright 2026 Google LLC
package demo

// Keep this package note.

import (
	// unused fmt comment
	"fmt"
	// used for string joining
	"strings"
)

// Join joins parts cleanly.
func Join(parts []string) string {
	return strings.Join(parts, ",")
}
`
		target := filepath.Join(dir, "join.go")
		if err := os.WriteFile(target, []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}

		stderr := "# example.com/demo\n./join.go:8:2: \"fmt\" imported and not used\n"
		cleaned, err := CleanUnusedImports(dir, stderr)
		if err != nil {
			t.Fatalf("CleanUnusedImports: %v", err)
		}
		if !cleaned {
			t.Fatal("expected cleaned=true")
		}

		gotBytes, err := os.ReadFile(target)
		if err != nil {
			t.Fatal(err)
		}
		got := string(gotBytes)
		if strings.Contains(got, `"fmt"`) {
			t.Fatalf("expected unused \"fmt\" removed, got:\n%s", got)
		}
		for _, want := range []string{
			"// Copyright 2026 Google LLC",
			"// Keep this package note.",
			"// used for string joining",
			`"strings"`,
			"// Join joins parts cleanly.",
		} {
			if !strings.Contains(got, want) {
				t.Fatalf("expected %q preserved, got:\n%s", want, got)
			}
		}
	})

	t.Run("removes empty import GenDecl and aliased unused import", func(t *testing.T) {
		dir := t.TempDir()
		singleSrc := `// Header comment
package demo

import myfmt "fmt"

// Val returns 42.
func Val() int { return 42 }
`
		target := filepath.Join(dir, "val.go")
		if err := os.WriteFile(target, []byte(singleSrc), 0o644); err != nil {
			t.Fatal(err)
		}
		stderr := `val.go:4:8: "fmt" imported and not used as myfmt`
		cleaned, err := CleanUnusedImports(dir, stderr)
		if err != nil || !cleaned {
			t.Fatalf("CleanUnusedImports got cleaned=%v err=%v", cleaned, err)
		}
		gotBytes, _ := os.ReadFile(target)
		got := string(gotBytes)
		if strings.Contains(got, "import") || strings.Contains(got, `"fmt"`) {
			t.Fatalf("expected empty import decl removed, got:\n%s", got)
		}
		if !strings.Contains(got, "// Header comment") || !strings.Contains(got, "// Val returns 42.") {
			t.Fatalf("expected comments preserved, got:\n%s", got)
		}
	})

	t.Run("Gate.Submit and VerifyWith auto-clean unused import and pass", func(t *testing.T) {
		repo := initTestRepo(t, map[string]string{
			"go.mod": "module example.com/imp\n\ngo 1.22\n",
			"lib.go": "package imp\n\nfunc Hello() string { return \"old\" }\n",
			"lib_test.go": `package imp

import "testing"

func TestHello(t *testing.T) {
	if Hello() != "HELLO" {
		t.Fatalf("got %q", Hello())
	}
}
`,
		})
		g, err := New(context.Background(), Config{
			RepoDir:   repo,
			Mode:      ModeCollaborative,
			VerifyCmd: []string{"go", "test", "./..."},
			Env:       []string{"GOTOOLCHAIN=local"},
		})
		if err != nil {
			t.Fatal(err)
		}
		badImportSrc := `package imp

import (
	"fmt"
	"strings"
)

func Hello() string { return strings.ToUpper("hello") }
`
		patch := makePatch(t, repo, "lib.go", badImportSrc)
		res := g.Submit(context.Background(), Submission{Worker: "w1", Patch: patch, Summary: "upper"})
		if !res.Accepted {
			t.Fatalf("expected Gate.Submit to auto-clean unused fmt and accept, got %+v", res)
		}
		raw, err := os.ReadFile(filepath.Join(repo, "lib.go"))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), `"fmt"`) || !strings.Contains(string(raw), `"strings"`) {
			t.Fatalf("unexpected committed lib.go:\n%s", string(raw))
		}

		// Also verify VerifyWith cleans unused imports when SkipVerify committed one.
		badAgain := `package imp

import (
	"fmt"
	"strings"
)

func Hello() string { return strings.ToUpper("hello") }
// note
`
		patch2 := makePatch(t, repo, "lib.go", badAgain)
		sres := g.Submit(context.Background(), Submission{Worker: "w2", Patch: patch2, SkipVerify: true})
		if !sres.Accepted {
			t.Fatalf("SkipVerify submit failed: %+v", sres)
		}
		ok, out := g.CheckGoBuild(context.Background())
		if !ok {
			t.Fatalf("expected CheckGoBuild to auto-clean unused import and pass, out=%s", out)
		}
		raw2, _ := os.ReadFile(filepath.Join(repo, "lib.go"))
		if strings.Contains(string(raw2), `"fmt"`) {
			t.Fatalf("expected CheckGoBuild to persist cleaned import to repo:\n%s", string(raw2))
		}
	})
}

func TestStripNewTestFilesPreservesStarterTests(t *testing.T) {
	repo := initTestRepo(t, map[string]string{
		"go.mod":         "module example.com/strip\n\ngo 1.22\n",
		"broker.go":      "package strip\n\nfunc Run() int { return 1 }\n",
		"engine_test.go": "package strip\n\nimport \"testing\"\n\nfunc TestEngine(t *testing.T) { _ = Run() }\n",
	})
	g, err := New(context.Background(), Config{
		RepoDir: repo,
		Mode:    ModeCollaborative,
	})
	if err != nil {
		t.Fatal(err)
	}
	origSHA := g.OrigBaseSHA()

	// Commit production edit + agent-created broker_unit_test.go + swarm_contract_test.go.
	if _, err := g.CommitBaseFile(context.Background(), "broker_unit_test.go", "package strip\ntype fakeClock struct{}\n", "add unit test"); err != nil {
		t.Fatal(err)
	}
	if _, err := g.CommitBaseFile(context.Background(), "swarm_contract_test.go", "package strip\ntype fakeClock struct{}\n", "add contract test"); err != nil {
		t.Fatal(err)
	}
	// Also leave an untracked helper test file on disk.
	if err := os.WriteFile(filepath.Join(repo, "extra_debug_test.go"), []byte("package strip\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	removed, err := g.StripNewTestFiles(context.Background())
	if err != nil {
		t.Fatalf("StripNewTestFiles: %v", err)
	}
	if len(removed) != 3 {
		t.Fatalf("removed = %v, want 3 files", removed)
	}
	// Starter engine_test.go MUST be preserved.
	if _, err := os.Stat(filepath.Join(repo, "engine_test.go")); err != nil {
		t.Fatalf("starter engine_test.go should be preserved: %v", err)
	}
	for _, gone := range []string{"broker_unit_test.go", "swarm_contract_test.go", "extra_debug_test.go"} {
		if _, err := os.Stat(filepath.Join(repo, gone)); !os.IsNotExist(err) {
			t.Fatalf("expected %s stripped from workdir (err=%v)", gone, err)
		}
	}
	diff := runGit(t, repo, "diff", origSHA, g.BaseSHA())
	if strings.Contains(diff, "broker_unit_test.go") || strings.Contains(diff, "swarm_contract_test.go") {
		t.Fatalf("stripped test files leaked into git diff:\n%s", diff)
	}

	// Verify StripNewTestFilesFromDir (used by --mode single) preserves starter tests.
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "engine_test.go"), []byte("package strip\n"), 0o644)
	orig := SnapshotTestFiles(dir)
	_ = os.WriteFile(filepath.Join(dir, "broker_unit_test.go"), []byte("package strip\n"), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "swarm_contract_test.go"), []byte("package strip\n"), 0o644)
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
