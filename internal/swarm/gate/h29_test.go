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
	"strings"
	"testing"
)

func TestH29GateBenchGOMAXPROCSInjection(t *testing.T) {
	t.Setenv("GOMAXPROCS", "")

	repo := initTestRepo(t, map[string]string{
		"go.mod": "module example.com/benchmaxprocs\n\ngo 1.22\n",
		"lib.go": "package benchmaxprocs\n\nfunc Work(n int) int {\n\ts := 0\n\tfor i := 0; i < n; i++ {\n\t\ts += i\n\t}\n\treturn s\n}\n",
		"lib_test.go": `package benchmaxprocs

import (
	"runtime"
	"testing"
)

func TestWork(t *testing.T) {
	if Work(4) != 6 {
		t.Fatal("bad")
	}
}

func BenchmarkWork(b *testing.B) {
	b.Logf("OBSERVED_GOMAXPROCS=%d", runtime.GOMAXPROCS(0))
	for i := 0; i < b.N; i++ {
		_ = Work(64)
	}
}
`,
	})

	t.Run("benchEnvForCmd injects GOMAXPROCS=4 only for -bench when host CPUs > 4 and unset", func(t *testing.T) {
		origNumCPU := hostNumCPU
		hostNumCPU = func() int { return 64 }
		defer func() { hostNumCPU = origNumCPU }()

		g, err := New(context.Background(), Config{RepoDir: repo})
		if err != nil {
			t.Fatal(err)
		}

		// Benchmark command without GOMAXPROCS -> injects GOMAXPROCS=4.
		env := g.benchEnvForCmd([]string{"GOTOOLCHAIN=local"}, []string{"go", "test", "-bench=.", "-run=^$", "./..."})
		if !hasEnvKey(env, "GOMAXPROCS") || env[len(env)-1] != "GOMAXPROCS=4" {
			t.Fatalf("expected GOMAXPROCS=4 injected for -bench, got %v", env)
		}

		// Non-benchmark command -> no injection.
		envNoBench := g.benchEnvForCmd([]string{"GOTOOLCHAIN=local"}, []string{"go", "test", "-race", "./..."})
		if hasEnvKey(envNoBench, "GOMAXPROCS") {
			t.Fatalf("expected no GOMAXPROCS injection without -bench, got %v", envNoBench)
		}

		// Explicit GOMAXPROCS in argv -> no injection.
		envArgv := g.benchEnvForCmd(nil, []string{"bash", "-c", "GOMAXPROCS=8 go test -bench=. ./..."})
		if hasEnvKey(envArgv, "GOMAXPROCS") {
			t.Fatalf("expected no GOMAXPROCS injection when set in argv, got %v", envArgv)
		}

		// Explicit GOMAXPROCS in extraEnv -> preserved as-is.
		envExplicit := g.benchEnvForCmd([]string{"GOMAXPROCS=2"}, []string{"go", "test", "-bench=.", "./..."})
		if len(envExplicit) != 1 || envExplicit[0] != "GOMAXPROCS=2" {
			t.Fatalf("expected explicit extraEnv GOMAXPROCS=2 preserved, got %v", envExplicit)
		}

		// Host with <=4 CPUs -> no injection.
		hostNumCPU = func() int { return 4 }
		envSmallHost := g.benchEnvForCmd(nil, []string{"go", "test", "-bench=.", "./..."})
		if hasEnvKey(envSmallHost, "GOMAXPROCS") {
			t.Fatalf("expected no GOMAXPROCS injection when NumCPU<=4, got %v", envSmallHost)
		}
		hostNumCPU = func() int { return 64 }

		// Explicit negative BenchGOMAXPROCS disables injection.
		gDisabled, err := New(context.Background(), Config{RepoDir: repo, BenchGOMAXPROCS: -1})
		if err != nil {
			t.Fatal(err)
		}
		if envDis := gDisabled.benchEnvForCmd(nil, []string{"go", "test", "-bench=.", "./..."}); hasEnvKey(envDis, "GOMAXPROCS") {
			t.Fatalf("expected BenchGOMAXPROCS=-1 to disable injection, got %v", envDis)
		}
	})

	t.Run("explicit process env GOMAXPROCS suppresses injection", func(t *testing.T) {
		origNumCPU := hostNumCPU
		hostNumCPU = func() int { return 64 }
		defer func() { hostNumCPU = origNumCPU }()
		t.Setenv("GOMAXPROCS", "7")

		g, err := New(context.Background(), Config{RepoDir: repo})
		if err != nil {
			t.Fatal(err)
		}
		env := g.benchEnvForCmd(nil, []string{"go", "test", "-bench=.", "./..."})
		if hasEnvKey(env, "GOMAXPROCS") {
			t.Fatalf("expected process env GOMAXPROCS to suppress injection, got %v", env)
		}
	})

	t.Run("host subprocess measureSpeed benchmarks with GOMAXPROCS=4 on >4 CPU host", func(t *testing.T) {
		if hostNumCPU() <= defaultBenchGOMAXPROCS {
			t.Skip("host has <= 4 CPUs; subprocess check requires > 4 CPUs")
		}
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
		patch := makePatch(t, repo, "lib.go", "package benchmaxprocs\n\nfunc Work(n int) int {\n\treturn n * (n - 1) / 2\n}\n")
		res := g.Submit(context.Background(), Submission{
			Worker:  "spec-1",
			Patch:   patch,
			Summary: "closed form",
		})
		if !res.Accepted {
			t.Fatalf("expected submission accepted, got %+v", res)
		}
		if !strings.Contains(res.Output, "BenchmarkWork-4") {
			t.Fatalf("expected host benchmark to run under GOMAXPROCS=4 (BenchmarkWork-4), got output:\n%s", res.Output)
		}
	})
}
