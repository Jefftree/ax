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
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/board"
)

func writeClassifyRepo(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for rel, content := range files {
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", rel, err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}
	return dir
}

func TestClassifyRepoSmallFourFileRepo(t *testing.T) {
	dir := writeClassifyRepo(t, map[string]string{
		"go.mod":     "module example.com/kv\n\ngo 1.22\n",
		"storage.go": "package kv\n\nimport \"errors\"\n\nvar ErrNotImplemented = errors.New(\"not implemented\")\n\ntype Store struct{}\n\nfunc Open(path string) (*Store, error) { return nil, ErrNotImplemented }\nfunc (s *Store) Set(k string, v []byte) error { return ErrNotImplemented }\n",
		"wal.go":     "package kv\n\ntype WAL struct{}\n\nfunc (w *WAL) Append(k string, v []byte) error { return ErrNotImplemented }\n",
		"ttl.go":     "package kv\n\ntype Clock struct{}\n\nfunc (c *Clock) Expired() bool { return false }\n",
		"api.go":     "package kv\n\ntype Server struct{}\n\nfunc (s *Server) Start() error { return ErrNotImplemented }\n",
		// Ignored files: hidden dir, verify/, test files.
		"storage_test.go":    "package kv\n",
		"verify/hidden.go":   "package verify\n\nfunc Hidden() { _ = 1; _ = 2; _ = 3 }\n",
		".hidden/ignored.go": "package hidden\n",
	})

	prompt := "Implement a concurrent in-memory KV store with WAL, TTL, and HTTP API."
	plan := ClassifyRepo(dir, prompt)

	if plan.Strategy != StrategyTournament {
		t.Fatalf("Strategy = %s, want tournament", plan.Strategy)
	}
	if plan.Profile != ProfileLightTournament {
		t.Fatalf("Profile = %s, want %s", plan.Profile, ProfileLightTournament)
	}
	if plan.Workers != 2 || plan.Rounds != 1 {
		t.Fatalf("Workers/Rounds = %d/%d, want 2/1", plan.Workers, plan.Rounds)
	}
	if plan.DualOracle || !plan.WithSpecAuditor || plan.LiveOracleStream {
		t.Fatalf("expected DualOracle=false, WithSpecAuditor=true, LiveOracleStream=false, got %+v", plan)
	}
	if plan.ThinkingLevel != "LOW" {
		t.Fatalf("ThinkingLevel = %q, want LOW", plan.ThinkingLevel)
	}
	if plan.PackageCount != 1 || plan.FileCount != 4 {
		t.Fatalf("PackageCount/FileCount = %d/%d, want 1/4", plan.PackageCount, plan.FileCount)
	}
	if plan.StarterBytes <= 0 || plan.StarterBytes > smallRepoMaxBytes {
		t.Fatalf("StarterBytes = %d, want (0, %d]", plan.StarterBytes, smallRepoMaxBytes)
	}
	if plan.HasNonStub {
		t.Fatalf("expected HasNonStub=false on stub repo, got true (stubFiles=%d)", plan.StubFiles)
	}
	if plan.EstimatedUSD <= 0 || plan.EstimatedUSD > 0.30 {
		t.Fatalf("EstimatedUSD = %.2f, want around $0.20", plan.EstimatedUSD)
	}
	if plan.Reason == "" {
		t.Fatal("expected non-empty Reason")
	}

	// --prefer-fast routes small repos directly to single worker.
	fastPlan := ClassifyRepoWithOptions(dir, prompt, ClassifyOptions{PreferFast: true})
	if fastPlan.Strategy != StrategySingle || fastPlan.Profile != ProfileSingleFast || fastPlan.Workers != 1 {
		t.Fatalf("PreferFast plan = %+v, want single/single-fast/1", fastPlan)
	}
	if fastPlan.EstimatedUSD >= plan.EstimatedUSD {
		t.Fatalf("expected single-fast est ($%.2f) < light-tournament est ($%.2f)", fastPlan.EstimatedUSD, plan.EstimatedUSD)
	}
}

func TestClassifyRepoHardSinglePackageSystems(t *testing.T) {
	pad := "// " + strings.Repeat("specification commentary ", 50) + "\n"
	dir := writeClassifyRepo(t, map[string]string{
		"go.mod":       "module example.com/raftkv\n\ngo 1.22\n",
		"types.go":     "package raftkv\n" + pad + "type ApplyMsg struct { Index int }\n",
		"raft.go":      "package raftkv\n" + pad + "import \"sync\"\ntype Raft struct { mu sync.Mutex }\nfunc (r *Raft) GetState() (int, bool) { r.mu.Lock(); defer r.mu.Unlock(); return 0, false }\n",
		"election.go":  "package raftkv\n" + pad + "func (r *Raft) RequestVote() error { return nil }\n",
		"log.go":       "package raftkv\n" + pad + "func (r *Raft) AppendEntries() error { return nil }\n",
		"snapshot.go":  "package raftkv\n" + pad + "func (r *Raft) Snapshot() error { return nil }\n",
		"kv_server.go": "package raftkv\n" + pad + "func (r *Raft) Execute() error { return nil }\n",
	})

	prompt := "Implement a Raft consensus module and linearizable snapshotting KV store."
	plan := ClassifyRepo(dir, prompt)

	if plan.Strategy != StrategyTournament {
		t.Fatalf("Strategy = %s, want tournament", plan.Strategy)
	}
	if plan.Profile != ProfileFullTournament {
		t.Fatalf("Profile = %s, want %s", plan.Profile, ProfileFullTournament)
	}
	if plan.Workers != 3 || plan.Rounds != 2 {
		t.Fatalf("Workers/Rounds = %d/%d, want 3/2", plan.Workers, plan.Rounds)
	}
	if !plan.DualOracle || !plan.LiveOracleStream || !plan.WithSpecAuditor {
		t.Fatalf("expected DualOracle=true, LiveOracleStream=true, WithSpecAuditor=true; got %+v", plan)
	}
	if plan.StragglerGrace != DefaultStragglerGrace || plan.StragglerGraceSec != 30 {
		t.Fatalf("StragglerGrace = %v (%ds), want 30s", plan.StragglerGrace, plan.StragglerGraceSec)
	}
	if plan.PackageCount != 1 || plan.FileCount != 6 {
		t.Fatalf("PackageCount/FileCount = %d/%d, want 1/6", plan.PackageCount, plan.FileCount)
	}
	if !plan.HasComplexSystemsCue {
		t.Fatal("expected HasComplexSystemsCue=true for Raft prompt")
	}

	// Even a compact 3-file repo with an explicit LSM-Tree / MVCC cue must route to full-tournament.
	smallHardDir := writeClassifyRepo(t, map[string]string{
		"go.mod": "module example.com/lsm\n\ngo 1.22\n",
		"db.go":  "package lsm\n\nfunc Open() error { return nil }\n",
		"wal.go": "package lsm\n\nfunc Append() error { return nil }\n",
	})
	cuePlan := ClassifyRepo(smallHardDir, "Build a multi-level LSM-tree storage engine with SSTable compaction.")
	if cuePlan.Strategy != StrategyTournament || cuePlan.Profile != ProfileFullTournament {
		t.Fatalf("expected complex systems cue to force full-tournament, got %+v", cuePlan)
	}
}

func TestClassifyRepoMultiPackageDecoupledPipeline(t *testing.T) {
	makeMultiPkgRepo := func(t *testing.T, padPerFile int) string {
		t.Helper()
		pad := ""
		if padPerFile > 0 {
			pad = "// " + strings.Repeat("x", padPerFile) + "\n"
		}
		return writeClassifyRepo(t, map[string]string{
			"go.mod": "module example.com/pipeline\n\ngo 1.22\n",
			"pkg/contract/contract.go": `package contract

import (
	"context"
	"errors"
)

` + pad + `var ErrNotImplemented = errors.New("not implemented")

type Record struct {
	ID string
}

type Processor interface {
	Process(ctx context.Context, r Record) (Record, error)
}
`,
			"pkg/ingest/ingest.go": `package ingest

import "example.com/pipeline/pkg/contract"

` + pad + `type Source struct{}

func (s *Source) Next() (contract.Record, error) { return contract.Record{}, contract.ErrNotImplemented }
`,
			"pkg/transform/transform.go": `package transform

import (
	"context"
	"example.com/pipeline/pkg/contract"
)

` + pad + `type Dedup struct{}

func (d *Dedup) Process(ctx context.Context, r contract.Record) (contract.Record, error) {
	return contract.Record{}, contract.ErrNotImplemented
}
`,
			"pkg/sink/sink.go": `package sink

import "example.com/pipeline/pkg/contract"

` + pad + `type BatchSink struct{}

func (b *BatchSink) Write(recs []contract.Record) error { return contract.ErrNotImplemented }
`,
			"pkg/engine/engine.go": `package engine

import "example.com/pipeline/pkg/contract"

` + pad + `type Engine struct{}

func (e *Engine) Run(p contract.Processor) error { return contract.ErrNotImplemented }
`,
		})
	}

	prompt := "Implement the 4 pipeline packages (ingest, transform, sink, engine) conforming to pkg/contract."

	// 1. Compact ~12 KB 4-pkg repo stays on light-tournament (or single-fast with PreferFast)
	// unless explicitly overridden, while still surfacing the full 5-node PackageGraph.
	compactDir := makeMultiPkgRepo(t, 2200)
	compactPlan := ClassifyRepo(compactDir, prompt)
	if compactPlan.StarterBytes < 10000 || compactPlan.StarterBytes > minMultiPkgCollabBytes {
		t.Fatalf("compact StarterBytes = %d, want (10000, %d]", compactPlan.StarterBytes, minMultiPkgCollabBytes)
	}
	if compactPlan.Strategy != StrategyTournament || compactPlan.Profile != ProfileLightTournament {
		t.Fatalf("12KB 4-pkg default = %s/%s, want tournament/light-tournament", compactPlan.Strategy, compactPlan.Profile)
	}
	if compactPlan.DecoupledPackages != 4 || compactPlan.PackageCount != 5 || len(compactPlan.PackageGraph) != 5 {
		t.Fatalf("12KB 4-pkg graph = (pkgs=%d decoupled=%d graph=%d), want (5, 4, 5)",
			compactPlan.PackageCount, compactPlan.DecoupledPackages, len(compactPlan.PackageGraph))
	}
	compactFast := ClassifyRepoWithOptions(compactDir, prompt, ClassifyOptions{PreferFast: true})
	if compactFast.Strategy != StrategySingle || compactFast.Profile != ProfileSingleFast {
		t.Fatalf("12KB 4-pkg PreferFast = %s/%s, want single/single-fast", compactFast.Strategy, compactFast.Profile)
	}
	forceCollab := true
	compactForced := ClassifyRepoWithOptions(compactDir, prompt, ClassifyOptions{MultiPkgCollab: &forceCollab})
	if compactForced.Strategy != StrategyCollab || compactForced.Profile != ProfileMultiPkgCollab || compactForced.Workers != 4 {
		t.Fatalf("12KB 4-pkg explicit MultiPkgCollab=true = %+v, want collab/multi-pkg-collab/4", compactForced)
	}

	// 2. Large ~25 KB (> 20 KB) 4-pkg repo triggers multi-pkg-collab automatically.
	dir := makeMultiPkgRepo(t, 4800)
	plan := ClassifyRepo(dir, prompt)
	if plan.StarterBytes <= minMultiPkgCollabBytes {
		t.Fatalf("25KB StarterBytes = %d, want > %d", plan.StarterBytes, minMultiPkgCollabBytes)
	}
	if plan.Strategy != StrategyCollab {
		t.Fatalf("Strategy = %s, want collab", plan.Strategy)
	}
	if plan.Profile != ProfileMultiPkgCollab {
		t.Fatalf("Profile = %s, want %s", plan.Profile, ProfileMultiPkgCollab)
	}
	if plan.Workers != 4 {
		t.Fatalf("Workers = %d, want 4", plan.Workers)
	}
	if !plan.PackageScoped {
		t.Fatal("expected PackageScoped=true")
	}
	if plan.PackageCount != 5 {
		t.Fatalf("PackageCount = %d, want 5", plan.PackageCount)
	}
	if plan.DecoupledPackages != 4 {
		t.Fatalf("DecoupledPackages = %d (%v), want 4", plan.DecoupledPackages, plan.DecoupledPackageDirs)
	}
	if len(plan.ContractPackageDirs) != 1 || plan.ContractPackageDirs[0] != "pkg/contract" {
		t.Fatalf("ContractPackageDirs = %v, want [pkg/contract]", plan.ContractPackageDirs)
	}

	// Verify deterministic package-scoped subtask planning.
	subtasks := PlanPackageSubtasks(plan, prompt)
	if len(subtasks) != 4 {
		t.Fatalf("PlanPackageSubtasks len = %d, want 4", len(subtasks))
	}
	seenPaths := make(map[string]bool)
	for _, st := range subtasks {
		if len(st.OwnedPaths) != 1 {
			t.Fatalf("expected 1 owned path per worker, got %+v", st)
		}
		if strings.HasPrefix(st.OwnedPaths[0], "pkg/contract/") {
			t.Fatalf("frozen contract package must never be assigned to a worker: %+v", st)
		}
		if seenPaths[st.OwnedPaths[0]] {
			t.Fatalf("duplicate owned path %s", st.OwnedPaths[0])
		}
		seenPaths[st.OwnedPaths[0]] = true
		if len(st.DependsOn) != 0 {
			t.Fatalf("expected wave-0 decoupled worker to have no deps, got %+v", st)
		}
	}

	// Verify --multipkg-collab=false flips large multi-pkg repo to full-tournament.
	disableCollab := false
	tourneyPlan := ClassifyRepoWithOptions(dir, prompt, ClassifyOptions{MultiPkgCollab: &disableCollab})
	if tourneyPlan.Strategy != StrategyTournament || tourneyPlan.Profile != ProfileFullTournament {
		t.Fatalf("MultiPkgCollab=false plan = %+v, want tournament/full-tournament", tourneyPlan)
	}

	// Verify a tightly coupled linear package chain (a -> b -> c -> d) is NOT decoupled.
	chainDir := writeClassifyRepo(t, map[string]string{
		"go.mod": "module example.com/chain\n\ngo 1.22\n",
		"pkg/a/a.go": `package a
import "example.com/chain/pkg/b"
func A() int { return b.B() }
`,
		"pkg/b/b.go": `package b
import "example.com/chain/pkg/c"
func B() int { return c.C() }
`,
		"pkg/c/c.go": `package c
import "example.com/chain/pkg/d"
func C() int { return d.D() }
`,
		"pkg/d/d.go": `package d
func D() int { return 0 }
`,
	})
	chainPlan := ClassifyRepo(chainDir, "Implement the coupled pipeline chain.")
	if chainPlan.DecoupledPackages != 1 {
		t.Fatalf("linear chain DecoupledPackages = %d (%v), want 1", chainPlan.DecoupledPackages, chainPlan.DecoupledPackageDirs)
	}
	if chainPlan.Strategy != StrategyTournament || chainPlan.Profile != ProfileFullTournament {
		t.Fatalf("linear chain plan = %+v, want tournament/full-tournament", chainPlan)
	}
}

func TestClassifyRepoOptimizationNonStubVsStub(t *testing.T) {
	realOptDir := writeClassifyRepo(t, map[string]string{
		"go.mod": "module example.com/opt\n\ngo 1.22\n",
		"indexer.go": `package opt

import (
	"regexp"
	"sort"
	"strconv"
	"strings"
)

type Stats struct {
	Count int
	P95   int
}

func ParseAndAggregate(lines []string, filter string) Stats {
	var vals []int
	re := regexp.MustCompile("lat=(\\d+)")
	for _, line := range lines {
		if filter != "" && !strings.Contains(line, filter) {
			continue
		}
		m := re.FindStringSubmatch(line)
		if len(m) == 2 {
			if n, err := strconv.Atoi(m[1]); err == nil {
				vals = append(vals, n)
			}
		}
	}
	sort.Ints(vals)
	p95 := 0
	if len(vals) > 0 {
		p95 = vals[(len(vals)*95)/100]
	}
	return Stats{Count: len(vals), P95: p95}
}
`,
	})

	optPrompt := "Optimize ParseAndAggregate to beat the benchmark target (< 50ms) and reduce allocations."
	plan := ClassifyRepo(realOptDir, optPrompt)
	if plan.Strategy != StrategySpeculative {
		t.Fatalf("Strategy = %s, want speculative", plan.Strategy)
	}
	if plan.Profile != ProfileLightSpeculative {
		t.Fatalf("Profile = %s, want %s", plan.Profile, ProfileLightSpeculative)
	}
	if plan.Workers != 2 || plan.Rounds != 1 || !plan.WithEquivOracle || plan.ThinkingLevel != "MEDIUM" {
		t.Fatalf("expected workers=2 rounds=1 withEquivOracle=true thinking=MEDIUM, got %+v", plan)
	}
	if !plan.IsOptimization || !plan.HasNonStub {
		t.Fatalf("expected IsOptimization=true HasNonStub=true, got %+v", plan)
	}

	// Small opt repo with --prefer-fast routes to single-fast.
	fastOptPlan := ClassifyRepoWithOptions(realOptDir, optPrompt, ClassifyOptions{PreferFast: true})
	if fastOptPlan.Strategy != StrategySingle || fastOptPlan.Profile != ProfileSingleFast || fastOptPlan.Workers != 1 {
		t.Fatalf("small opt PreferFast = %+v, want single/single-fast/1", fastOptPlan)
	}

	// Larger opt repo (> 4096 B, e.g. h05-opt-columnar) keeps full 3w/2r speculative-opt.
	pad := "// " + strings.Repeat("columnar engine specification ", 150) + "\n"
	largeOptDir := writeClassifyRepo(t, map[string]string{
		"go.mod": "module example.com/optlarge\n\ngo 1.22\n",
		"engine.go": "package optlarge\n\n" + pad + `
import "sort"

func Aggregate(vals []int) int {
	cp := append([]int(nil), vals...)
	sort.Ints(cp)
	if len(cp) == 0 {
		return 0
	}
	return cp[(len(cp)*95)/100]
}
`,
	})
	largePlan := ClassifyRepo(largeOptDir, optPrompt)
	if largePlan.StarterBytes <= smallOptMaxBytes {
		t.Fatalf("expected largeOptDir StarterBytes > %d, got %d", smallOptMaxBytes, largePlan.StarterBytes)
	}
	if largePlan.Strategy != StrategySpeculative || largePlan.Profile != ProfileSpeculativeOpt {
		t.Fatalf("large opt repo = %s/%s, want speculative/speculative-opt", largePlan.Strategy, largePlan.Profile)
	}
	if largePlan.Workers != 3 || largePlan.Rounds != 2 || !largePlan.WithEquivOracle {
		t.Fatalf("large opt repo expected workers=3 rounds=2 withEquivOracle=true, got %+v", largePlan)
	}
	if plan.EstimatedUSD >= largePlan.EstimatedUSD {
		t.Fatalf("expected light-speculative est ($%.2f) < speculative-opt est ($%.2f)", plan.EstimatedUSD, largePlan.EstimatedUSD)
	}

	// Stub-only repo with optimization wording must NOT route to speculative.
	stubOptDir := writeClassifyRepo(t, map[string]string{
		"go.mod":     "module example.com/stubopt\n\ngo 1.22\n",
		"indexer.go": "package stubopt\n\nimport \"errors\"\n\nvar ErrNotImplemented = errors.New(\"not implemented\")\n\nfunc ParseAndAggregate(lines []string) error { return ErrNotImplemented }\n",
	})
	stubPlan := ClassifyRepo(stubOptDir, optPrompt)
	if stubPlan.Strategy == StrategySpeculative {
		t.Fatalf("stub-only repo must not route to speculative, got %+v", stubPlan)
	}
	if stubPlan.HasNonStub {
		t.Fatalf("expected HasNonStub=false on stub repo, got true")
	}
}

func TestClassifyRepoTier2Tasks(t *testing.T) {
	tasksRoot := filepath.Join("..", "..", "..", "bench", "tier2", "tasks")
	cases := []struct {
		dir         string
		wantStrat   Strategy
		wantProfile string
	}{
		{"01-collab-kvstore", StrategyTournament, ProfileLightTournament},
		{"02-collab-scheduler", StrategyTournament, ProfileLightTournament},
		{"03-collab-ratelimiter", StrategyTournament, ProfileLightTournament},
		{"04-collab-query", StrategyTournament, ProfileLightTournament},
		{"05-spec-racefix", StrategyTournament, ProfileLightTournament},
		{"06-spec-optimize", StrategySpeculative, ProfileLightSpeculative},
	}
	for _, tc := range cases {
		t.Run(tc.dir, func(t *testing.T) {
			taskDir := filepath.Join(tasksRoot, tc.dir)
			promptBytes, err := os.ReadFile(filepath.Join(taskDir, "PROMPT.md"))
			if err != nil {
				t.Fatalf("read PROMPT.md: %v", err)
			}
			plan := ClassifyRepo(taskDir, string(promptBytes))
			if plan.Strategy != tc.wantStrat || plan.Profile != tc.wantProfile {
				t.Fatalf("%s: got %s/%s (reason=%s), want %s/%s",
					tc.dir, plan.Strategy, plan.Profile, plan.Reason, tc.wantStrat, tc.wantProfile)
			}
		})
	}

	// Verify hard 10 KB optimization benchmark stays on full 3w/2r speculative-opt.
	h05Dir := filepath.Join("..", "..", "..", "autoresearch", "bench_hard", "tasks", "h05-opt-columnar")
	if promptBytes, err := os.ReadFile(filepath.Join(h05Dir, "PROMPT.md")); err == nil {
		plan := ClassifyRepo(h05Dir, string(promptBytes))
		if plan.Strategy != StrategySpeculative || plan.Profile != ProfileSpeculativeOpt || plan.Workers != 3 || plan.Rounds != 2 {
			t.Fatalf("h05-opt-columnar: got %s/%s (%dw/%dr), want speculative/speculative-opt (3w/2r)",
				plan.Strategy, plan.Profile, plan.Workers, plan.Rounds)
		}
	}
}

func TestOrchestratorSmartModeMultiPkgCollabExecution(t *testing.T) {
	pad := "// " + strings.Repeat("p", 5500) + "\n"
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/multipkg\n\ngo 1.22\n",
		"pkg/contract/contract.go": `package contract

import "errors"

` + pad + `var ErrNotImplemented = errors.New("not implemented")

type Item struct {
	Value int
}

type Stage interface {
	Run(Item) (Item, error)
}
`,
		"pkg/alpha/alpha.go": `package alpha

import "example.com/multipkg/pkg/contract"

` + pad + `func Apply(it contract.Item) (contract.Item, error) { return it, contract.ErrNotImplemented }
`,
		"pkg/beta/beta.go": `package beta

import "example.com/multipkg/pkg/contract"

` + pad + `func Apply(it contract.Item) (contract.Item, error) { return it, contract.ErrNotImplemented }
`,
		"pkg/gamma/gamma.go": `package gamma

import "example.com/multipkg/pkg/contract"

` + pad + `func Apply(it contract.Item) (contract.Item, error) { return it, contract.ErrNotImplemented }
`,
		"pkg/alpha/alpha_test.go": `package alpha

import (
	"testing"
	"example.com/multipkg/pkg/contract"
)

func TestAlpha(t *testing.T) {
	got, err := Apply(contract.Item{Value: 1})
	if err != nil || got.Value != 2 {
		t.Fatalf("got %+v err=%v", got, err)
	}
}
`,
		"pkg/beta/beta_test.go": `package beta

import (
	"testing"
	"example.com/multipkg/pkg/contract"
)

func TestBeta(t *testing.T) {
	got, err := Apply(contract.Item{Value: 2})
	if err != nil || got.Value != 4 {
		t.Fatalf("got %+v err=%v", got, err)
	}
}
`,
		"pkg/gamma/gamma_test.go": `package gamma

import (
	"testing"
	"example.com/multipkg/pkg/contract"
)

func TestGamma(t *testing.T) {
	got, err := Apply(contract.Item{Value: 3})
	if err != nil || got.Value != 6 {
		t.Fatalf("got %+v err=%v", got, err)
	}
}
`,
	})

	var (
		mu      sync.Mutex
		workers []string
	)
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		mu.Lock()
		workers = append(workers, task.WorkerID)
		mu.Unlock()
		switch task.WorkerID {
		case "pkg-alpha":
			code := "package alpha\n\nimport \"example.com/multipkg/pkg/contract\"\n\nfunc Apply(it contract.Item) (contract.Item, error) { return contract.Item{Value: it.Value * 2}, nil }\n"
			return WorkerResult{Summary: "implement alpha", Tokens: 100}, os.WriteFile(filepath.Join(task.WorkDir, "pkg/alpha/alpha.go"), []byte(code), 0o644)
		case "pkg-beta":
			code := "package beta\n\nimport \"example.com/multipkg/pkg/contract\"\n\nfunc Apply(it contract.Item) (contract.Item, error) { return contract.Item{Value: it.Value * 2}, nil }\n"
			return WorkerResult{Summary: "implement beta", Tokens: 100}, os.WriteFile(filepath.Join(task.WorkDir, "pkg/beta/beta.go"), []byte(code), 0o644)
		case "pkg-gamma":
			code := "package gamma\n\nimport \"example.com/multipkg/pkg/contract\"\n\nfunc Apply(it contract.Item) (contract.Item, error) { return contract.Item{Value: it.Value * 2}, nil }\n"
			return WorkerResult{Summary: "implement gamma", Tokens: 100}, os.WriteFile(filepath.Join(task.WorkDir, "pkg/gamma/gamma.go"), []byte(code), 0o644)
		case "w-review":
			return WorkerResult{Summary: `{"verdict":"PASS"}`, Tokens: 50}, nil
		default:
			return WorkerResult{Summary: "noop", Tokens: 10}, nil
		}
	}}

	b := board.NewMemoryStore()
	defer b.Close()

	noAudit := false
	orch, err := New(Config{
		RepoDir:         repo,
		Prompt:          "Implement Apply in alpha, beta, and gamma to double Item.Value.",
		Strategy:        StrategySmart,
		VerifyCmd:       []string{"go", "test", "./..."},
		WithSpecAuditor: &noAudit,
		Board:           b,
		Backend:         backend,
		MaxWallClock:    45 * time.Second,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("smart multi-pkg collab failed: %+v", res)
	}
	if res.Strategy != StrategyCollab {
		t.Fatalf("Strategy = %s, want collab", res.Strategy)
	}

	sort.Strings(workers)
	want := []string{"pkg-alpha", "pkg-beta", "pkg-gamma"}
	if strings.Join(workers, ",") != strings.Join(want, ",") {
		t.Fatalf("workers = %v, want %v (no coordinator turn expected)", workers, want)
	}

	entries, err := b.Read(context.Background(), 0, board.Filter{Kind: board.KindFinding})
	if err != nil {
		t.Fatalf("board.Read: %v", err)
	}
	foundSmartNote := false
	for _, e := range entries {
		if strings.Contains(e.Body, "smart router selected profile=multi-pkg-collab") {
			foundSmartNote = true
			break
		}
	}
	if !foundSmartNote {
		t.Fatalf("expected smart router board finding, got %+v", entries)
	}
}

func TestOrchestratorSmartModeLightTournamentExecution(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/smallkv\n\ngo 1.22\n",
		"kv.go": `package smallkv

import "errors"

var ErrNotImplemented = errors.New("not implemented")

func Add(a, b int) (int, error) { return 0, ErrNotImplemented }
`,
		"kv_test.go": `package smallkv

import "testing"

func TestAdd(t *testing.T) {
	got, err := Add(2, 3)
	if err != nil || got != 5 {
		t.Fatalf("got %d err=%v", got, err)
	}
}
`,
	})

	var (
		mu             sync.Mutex
		workers        []string
		thinkingByWork = make(map[string]string)
	)
	backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
		mu.Lock()
		workers = append(workers, task.WorkerID)
		thinkingByWork[task.WorkerID] = task.ThinkingLevel
		mu.Unlock()
		if strings.HasPrefix(task.WorkerID, "b") {
			code := "package smallkv\n\nimport \"errors\"\n\nvar ErrNotImplemented = errors.New(\"not implemented\")\n\nfunc Add(a, b int) (int, error) { return a + b, nil }\n"
			return WorkerResult{Summary: "implement Add", Tokens: 80}, os.WriteFile(filepath.Join(task.WorkDir, "kv.go"), []byte(code), 0o644)
		}
		if task.WorkerID == "w-review" {
			return WorkerResult{Summary: `{"verdict":"PASS","gaps":[]}`, Tokens: 20}, nil
		}
		return WorkerResult{Summary: "noop", Tokens: 10}, nil
	}}

	orch, err := New(Config{
		RepoDir:      repo,
		Prompt:       "Implement Add in kv.go.",
		Strategy:     StrategySmart,
		VerifyCmd:    []string{"go", "test", "./..."},
		Backend:      backend,
		MaxWallClock: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	res := orch.Run(context.Background())
	if !res.Success {
		t.Fatalf("smart light-tournament failed: %+v", res)
	}
	if res.Strategy != StrategyTournament {
		t.Fatalf("Strategy = %s, want tournament", res.Strategy)
	}
	sort.Strings(workers)
	sawReview := false
	for _, w := range workers {
		if w == "b3" || w == "w-test-spec" || w == "w-test-chaos" {
			t.Fatalf("unexpected heavyweight worker %q in light-tournament: %v", w, workers)
		}
		if w == "w-review" {
			sawReview = true
		}
	}
	if !sawReview {
		t.Fatalf("expected w-review spec auditor to run in light-tournament, got %v", workers)
	}
	var builders []string
	for _, w := range workers {
		if strings.HasPrefix(w, "b") {
			builders = append(builders, w)
		}
	}
	if strings.Join(builders, ",") != "b1,b2" {
		t.Fatalf("expected 2 lightweight builders [b1,b2], got %v (all=%v)", builders, workers)
	}
	for id, tl := range thinkingByWork {
		if id == "w-review" {
			if tl != "MEDIUM" {
				t.Fatalf("w-review thinking level = %q, want MEDIUM", tl)
			}
			continue
		}
		if tl != "LOW" {
			t.Fatalf("worker %s thinking level = %q, want LOW", id, tl)
		}
	}
}

func TestOrchestratorSmartModeLightSpeculativeExecution(t *testing.T) {
	makeSmallOptRepo := func(t *testing.T) string {
		t.Helper()
		return initGoRepo(t, map[string]string{
			"go.mod": "module example.com/smallopt\n\ngo 1.22\n",
			"opt.go": `package smallopt

func Sum(xs []int) int {
	total := 0
	for i := 0; i < len(xs); i++ {
		for j := 0; j < 1; j++ {
			total += xs[i]
		}
	}
	return total
}
`,
			"opt_test.go": `package smallopt

import "testing"

func TestSum(t *testing.T) {
	if got := Sum([]int{1, 2, 3}); got != 6 {
		t.Fatalf("got %d, want 6", got)
	}
}
`,
		})
	}
	prompt := "Optimize Sum benchmark to run faster (< 10ms) while preserving exact results."

	t.Run("passing Round 1 runs 2 MEDIUM workers + LOW w-equiv and skips spec-synth-r2/r3", func(t *testing.T) {
		repo := makeSmallOptRepo(t)
		var (
			mu         sync.Mutex
			seenLevels = make(map[string]string)
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			mu.Lock()
			seenLevels[task.WorkerID] = task.ThinkingLevel
			mu.Unlock()
			switch task.WorkerID {
			case "w-equiv":
				src := "package smallopt\nimport \"testing\"\nfunc TestEquivSum(t *testing.T) { if Sum(nil) != 0 || Sum([]int{4, 5}) != 9 { t.Fatal(\"mismatch\") } }\n"
				return WorkerResult{Summary: "equiv", Tokens: 40}, os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(src), 0o644)
			case "spec-1", "spec-2":
				src := "package smallopt\n\nfunc Sum(xs []int) int {\n\ttotal := 0\n\tfor _, x := range xs {\n\t\ttotal += x\n\t}\n\treturn total\n}\n"
				return WorkerResult{Summary: task.WorkerID, Tokens: 60}, os.WriteFile(filepath.Join(task.WorkDir, "opt.go"), []byte(src), 0o644)
			default:
				return WorkerResult{Summary: "unexpected", Tokens: 10}, nil
			}
		}}

		orch, err := New(Config{
			RepoDir:      repo,
			Prompt:       prompt,
			Strategy:     StrategySmart,
			VerifyCmd:    []string{"go", "test", "./..."},
			Env:          []string{"GOTOOLCHAIN=local"},
			Backend:      backend,
			MaxWallClock: 30 * time.Second,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		res := orch.Run(context.Background())
		if !res.Success || res.Strategy != StrategySpeculative || res.Profile != ProfileLightSpeculative {
			t.Fatalf("expected light-speculative success, got %+v", res)
		}
		mu.Lock()
		defer mu.Unlock()
		for _, id := range []string{"spec-1", "spec-2"} {
			if seenLevels[id] != "MEDIUM" {
				t.Fatalf("%s ThinkingLevel = %q, want MEDIUM (all=%v)", id, seenLevels[id], seenLevels)
			}
		}
		if seenLevels["w-equiv"] != "LOW" {
			t.Fatalf("w-equiv ThinkingLevel = %q, want LOW (all=%v)", seenLevels["w-equiv"], seenLevels)
		}
		for _, forbidden := range []string{"spec-3", "spec-synth-r2", "spec-synth-r3"} {
			if _, ok := seenLevels[forbidden]; ok {
				t.Fatalf("unexpected worker %q in passing light-speculative run: %v", forbidden, seenLevels)
			}
		}
	})

	t.Run("runs recovery spec-synth-r2 when both Round-1 workers fail w-equiv", func(t *testing.T) {
		repo := makeSmallOptRepo(t)
		var (
			mu   sync.Mutex
			seen = make(map[string]bool)
		)
		backend := funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			mu.Lock()
			seen[task.WorkerID] = true
			mu.Unlock()
			switch task.WorkerID {
			case "w-equiv":
				src := "package smallopt\nimport \"testing\"\nfunc TestEquivEmpty(t *testing.T) { if Sum(nil) != 0 { t.Fatal(\"empty\") } }\n"
				return WorkerResult{Summary: "equiv", Tokens: 40}, os.WriteFile(filepath.Join(task.WorkDir, contractTestFilename), []byte(src), 0o644)
			case "spec-1", "spec-2":
				// Broken on empty slice (panics on xs[0]).
				src := "package smallopt\n\nfunc Sum(xs []int) int {\n\ttotal := xs[0]\n\tfor _, x := range xs[1:] {\n\t\ttotal += x\n\t}\n\treturn total\n}\n"
				return WorkerResult{Summary: task.WorkerID, Tokens: 60}, os.WriteFile(filepath.Join(task.WorkDir, "opt.go"), []byte(src), 0o644)
			case "spec-synth-r2":
				src := "package smallopt\n\nfunc Sum(xs []int) int {\n\ttotal := 0\n\tfor _, x := range xs {\n\t\ttotal += x\n\t}\n\treturn total\n}\n"
				return WorkerResult{Summary: "fix empty slice", Tokens: 60}, os.WriteFile(filepath.Join(task.WorkDir, "opt.go"), []byte(src), 0o644)
			default:
				return WorkerResult{Summary: "unexpected", Tokens: 10}, nil
			}
		}}

		orch, err := New(Config{
			RepoDir:      repo,
			Prompt:       prompt,
			Strategy:     StrategySmart,
			VerifyCmd:    []string{"go", "test", "./..."},
			Env:          []string{"GOTOOLCHAIN=local"},
			Backend:      backend,
			MaxWallClock: 30 * time.Second,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		res := orch.Run(context.Background())
		if !res.Success || res.BestWorker != "spec-synth-r2" {
			t.Fatalf("expected recovery spec-synth-r2 win, got %+v", res)
		}
		mu.Lock()
		defer mu.Unlock()
		if !seen["spec-synth-r2"] || seen["spec-synth-r3"] {
			t.Fatalf("expected spec-synth-r2=true spec-synth-r3=false, got %v", seen)
		}
	})
}
