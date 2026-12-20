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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestH31SpecAuditPromptRestrictsToProductionDefects(t *testing.T) {
	const wantDirective = "Report ONLY production implementation defects (bugs, races, missing spec behavior in non-test .go files). NEVER report missing tests, test coverage gaps, or *_test.go suggestions — the repair pass is strictly forbidden from editing or creating *_test.go files."

	t.Run("buildSpecAuditPrompt includes production-only directive with and without contract tests", func(t *testing.T) {
		withTests := buildSpecAuditPrompt(
			"Implement Foo() returning 42.",
			"diff --git a/foo.go b/foo.go\n+func Foo() int { return 42 }\n",
			[]contractTestFile{
				{Filename: "swarm_contract_spec_test.go", Content: "package demo\nfunc TestSpec_Foo(t *testing.T) {}\n"},
				{Filename: "swarm_contract_chaos_test.go", Content: "package demo\nfunc TestChaos_Foo(t *testing.T) {}\n"},
			},
		)
		withoutTests := buildSpecAuditPrompt(
			"Implement Foo() returning 42.",
			"diff --git a/foo.go b/foo.go\n+func Foo() int { return 42 }\n",
			nil,
		)
		for name, prompt := range map[string]string{
			"with_contract_tests":    withTests,
			"without_contract_tests": withoutTests,
		} {
			if !strings.Contains(prompt, wantDirective) {
				t.Fatalf("%s prompt missing production-only directive %q:\n%s", name, wantDirective, prompt)
			}
			for _, forbidden := range []string{
				"OR untested in swarm_contract_*_test.go",
				"untested spec clauses",
				"and explicitly covered by tests",
			} {
				if strings.Contains(prompt, forbidden) {
					t.Fatalf("%s prompt still contains forbidden test-gap wording %q:\n%s", name, forbidden, prompt)
				}
			}
		}
	})

	t.Run("rendered w-review worker prompt carries production-only directive", func(t *testing.T) {
		repo := initGoRepo(t, map[string]string{
			"go.mod": "module example.com/h31audit\n\ngo 1.22\n",
			"foo.go": "package h31audit\n\nfunc Foo() int { return 0 }\n",
		})

		var (
			mu           sync.Mutex
			reviewPrompt string
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			switch task.WorkerID {
			case "b1", "b2":
				return WorkerResult{Summary: "impl", Tokens: 10}, os.WriteFile(
					filepath.Join(task.WorkDir, "foo.go"),
					[]byte("package h31audit\n\nfunc Foo() int { return 42 }\n"),
					0o644,
				)
			case "w-test-spec":
				src := "package h31audit\n\nimport \"testing\"\n\nfunc TestSpec_Foo(t *testing.T) { if Foo() != 42 { t.Fatal(\"bad\") } }\n"
				return WorkerResult{Summary: "spec", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_spec_test.go"), []byte(src), 0o644)
			case "w-test-chaos":
				src := "package h31audit\n\nimport \"testing\"\n\nfunc TestChaos_Foo(t *testing.T) { if Foo() != 42 { t.Fatal(\"bad\") } }\n"
				return WorkerResult{Summary: "chaos", Tokens: 10}, os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_chaos_test.go"), []byte(src), 0o644)
			case "w-review":
				mu.Lock()
				reviewPrompt = task.Prompt
				mu.Unlock()
				return WorkerResult{Summary: `{"verdict":"PASS","gaps":[]}`, Tokens: 10}, nil
			default:
				return WorkerResult{}, nil
			}
		}}

		dualTrue := true
		auditTrue := true
		orch, err := New(Config{
			RepoDir:            repo,
			Prompt:             "Implement Foo() returning 42.",
			Strategy:           StrategyTournament,
			Workers:            2,
			Rounds:             1,
			WithDualTestOracle: &dualTrue,
			WithSpecAuditor:    &auditTrue,
			VerifyCmd:          []string{"go", "test", "-race", "./..."},
			Env:                []string{"GOTOOLCHAIN=local"},
			Backend:            backend,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := orch.Run(context.Background())
		if !res.Success {
			t.Fatalf("expected tournament success, got %+v", res)
		}
		mu.Lock()
		gotPrompt := reviewPrompt
		mu.Unlock()
		if !strings.Contains(gotPrompt, wantDirective) {
			t.Fatalf("rendered w-review prompt missing directive %q:\n%s", wantDirective, gotPrompt)
		}
	})
}
