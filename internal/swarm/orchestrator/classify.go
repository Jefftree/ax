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
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	// ProfileSpeculativeOpt runs 3-worker 2-round speculative optimization with w-equiv.
	ProfileSpeculativeOpt = "speculative-opt"
	// ProfileLightSpeculative runs a 2-worker 1-round speculative optimization with w-equiv (thinking=MEDIUM) for small repos.
	ProfileLightSpeculative = "light-speculative"
	// ProfileLightTournament runs a low-cost 2-worker 1-round tournament (thinking=LOW).
	ProfileLightTournament = "light-tournament"
	// ProfileSingleFast runs a single worker for small repos when --prefer-fast is set.
	ProfileSingleFast = "single-fast"
	// ProfileMultiPkgCollab runs package-scoped parallel collab across decoupled packages.
	ProfileMultiPkgCollab = "multi-pkg-collab"
	// ProfileFullTournament runs a 3-worker 2-round tournament with dual oracle, live streaming, and spec auditor.
	ProfileFullTournament = "full-tournament"

	smallOptMaxBytes       = 4096
	smallRepoMaxBytes      = 6000
	smallRepoMaxFiles      = 5
	minDecoupledPkgs       = 3
	minMultiPkgCollabBytes = 20000
	maxMultiPkgWorker      = 4
)

var complexSystemsCueRe = regexp.MustCompile(
	`(?i)(\b(raft|paxos|consensus|linearizab(?:le|ility)|lsm[- ]?tree|sstable|compaction|http2|hpack|mvcc|serializab(?:le|ility)|b[- ]?tree|btree|heisenbug|2pc)\b|http/2|snapshot\s+isolation|two[- ]?phase\s+commit|distributed\s+lock|garbage\s+collector|bytecode\s+vm|jit\s+compiler)`,
)

// ClassifyOptions tunes AST-aware repository classification for --mode smart
// and `ax swarm plan`.
type ClassifyOptions struct {
	// PreferFast routes small single-package tasks to StrategySingle instead of
	// lightweight tournament.
	PreferFast bool
	// MultiPkgCollab overrides automatic multi-package collab routing. When nil
	// (default), multi-pkg-collab triggers automatically only when
	// decoupledPackages >= 3 and starterBytes > 20000. Setting true forces
	// multi-pkg-collab for any repo with >= 3 decoupled packages; setting false
	// disables it.
	MultiPkgCollab *bool
	// Model optionally selects a pricing tier for EstimatedUSD (defaults to Gemini Flash).
	Model string
}

// PackageNode summarizes a single Go package discovered in the repository AST.
type PackageNode struct {
	Dir            string   `json:"dir"`
	Name           string   `json:"name"`
	ImportPath     string   `json:"import_path,omitempty"`
	Files          []string `json:"files"`
	Bytes          int      `json:"bytes"`
	InternalDeps   []string `json:"internal_deps,omitempty"`
	ImportedBy     []string `json:"imported_by,omitempty"`
	IsStub         bool     `json:"is_stub"`
	IsContract     bool     `json:"is_contract,omitempty"`
	ExportedTypes  int      `json:"exported_types"`
	InterfaceCount int      `json:"interface_count"`
}

// RepoPlan is the deterministic routing decision and static AST analysis
// produced by ClassifyRepo / ClassifyRepoWithOptions.
type RepoPlan struct {
	Strategy          Strategy      `json:"strategy"`
	Profile           string        `json:"profile"`
	Workers           int           `json:"workers"`
	Rounds            int           `json:"rounds"`
	DualOracle        bool          `json:"dual_oracle"`
	LiveOracleStream  bool          `json:"live_oracle_stream"`
	WithTestWriter    bool          `json:"with_test_writer"`
	WithEquivOracle   bool          `json:"with_equiv_oracle"`
	WithSpecAuditor   bool          `json:"with_spec_auditor"`
	PackageScoped     bool          `json:"package_scoped"`
	ThinkingLevel     string        `json:"thinking_level,omitempty"`
	StragglerGrace    time.Duration `json:"-"`
	StragglerGraceSec int           `json:"straggler_grace_seconds"`
	Reason            string        `json:"reason"`
	EstimatedUSD      float64       `json:"estimated_usd"`
	BudgetSuggestUSD  float64       `json:"recommended_budget_usd"`

	ModulePath           string        `json:"module_path,omitempty"`
	PackageCount         int           `json:"packages"`
	FileCount            int           `json:"files"`
	StarterBytes         int           `json:"starter_bytes"`
	StubFiles            int           `json:"stub_files"`
	StubRatio            float64       `json:"stub_ratio"`
	HasNonStub           bool          `json:"has_non_stub"`
	DecoupledPackages    int           `json:"decoupled_packages"`
	DecoupledPackageDirs []string      `json:"decoupled_package_dirs,omitempty"`
	ContractPackageDirs  []string      `json:"contract_package_dirs,omitempty"`
	IsOptimization       bool          `json:"is_optimization"`
	HasComplexSystemsCue bool          `json:"has_complex_systems_cue"`
	PackageGraph         []PackageNode `json:"package_graph,omitempty"`
}

// ClassifyRepo inspects starter Go files in repoDir using go/parser and go/ast
// alongside prompt intent and returns the recommended swarm strategy and
// configuration. Zero network calls are performed.
func ClassifyRepo(repoDir, prompt string) RepoPlan {
	return ClassifyRepoWithOptions(repoDir, prompt, ClassifyOptions{})
}

// ClassifyRepoWithOptions extends ClassifyRepo with routing flags and an
// optional model hint for USD cost estimation.
func ClassifyRepoWithOptions(repoDir, prompt string, opts ClassifyOptions) RepoPlan {
	plan := analyzeRepoAST(repoDir, prompt)

	multiPkgExplicit := opts.MultiPkgCollab != nil
	multiPkgCollab := true
	if multiPkgExplicit {
		multiPkgCollab = *opts.MultiPkgCollab
	}
	allowMultiPkgCollab := multiPkgCollab && plan.DecoupledPackages >= minDecoupledPkgs &&
		(plan.StarterBytes > minMultiPkgCollabBytes || (multiPkgExplicit && *opts.MultiPkgCollab))
	compactMultiPkg := plan.DecoupledPackages >= minDecoupledPkgs &&
		plan.StarterBytes <= minMultiPkgCollabBytes &&
		!plan.HasComplexSystemsCue &&
		!allowMultiPkgCollab

	switch {
	case plan.IsOptimization && plan.HasNonStub:
		if plan.StarterBytes <= smallOptMaxBytes {
			if opts.PreferFast {
				plan.Strategy = StrategySingle
				plan.Profile = ProfileSingleFast
				plan.Workers = 1
				plan.Rounds = 1
				plan.WithTestWriter = false
				plan.WithEquivOracle = false
				plan.WithSpecAuditor = false
				plan.DualOracle = false
				plan.LiveOracleStream = false
				plan.ThinkingLevel = "LOW"
				plan.Reason = fmt.Sprintf(
					"small optimization prompt with non-stub baseline (%d files, %dB <= %dB, %.0f%% stubs) with --prefer-fast; routing to single worker",
					plan.FileCount, plan.StarterBytes, smallOptMaxBytes, plan.StubRatio*100,
				)
			} else {
				plan.Strategy = StrategySpeculative
				plan.Profile = ProfileLightSpeculative
				plan.Workers = 2
				plan.Rounds = 1
				plan.WithTestWriter = true
				plan.WithEquivOracle = true
				plan.WithSpecAuditor = false
				plan.DualOracle = false
				plan.LiveOracleStream = false
				plan.ThinkingLevel = "MEDIUM"
				plan.Reason = fmt.Sprintf(
					"small optimization prompt with non-stub baseline (%d files, %dB <= %dB, %.0f%% stubs); routing to lightweight 2-worker 1-round speculative search with differential equivalence oracle (thinking=MEDIUM)",
					plan.FileCount, plan.StarterBytes, smallOptMaxBytes, plan.StubRatio*100,
				)
			}
		} else {
			plan.Strategy = StrategySpeculative
			plan.Profile = ProfileSpeculativeOpt
			plan.Workers = 3
			plan.Rounds = 2
			plan.WithTestWriter = true
			plan.WithEquivOracle = true
			plan.WithSpecAuditor = false
			plan.DualOracle = false
			plan.LiveOracleStream = false
			plan.Reason = fmt.Sprintf(
				"optimization prompt with non-stub baseline (%d files, %dB, %.0f%% stubs); routing to 3-worker 2-round speculative search with differential equivalence oracle",
				plan.FileCount, plan.StarterBytes, plan.StubRatio*100,
			)
		}

	case allowMultiPkgCollab:
		plan.Strategy = StrategyCollab
		plan.Profile = ProfileMultiPkgCollab
		plan.Workers = min(plan.DecoupledPackages, maxMultiPkgWorker)
		plan.Rounds = 1
		plan.WithTestWriter = true
		plan.DualOracle = false
		plan.LiveOracleStream = false
		plan.WithSpecAuditor = true
		plan.PackageScoped = true
		contractNote := "no shared contract pkg"
		if len(plan.ContractPackageDirs) > 0 {
			contractNote = "shared contract: " + strings.Join(plan.ContractPackageDirs, ", ")
		}
		plan.Reason = fmt.Sprintf(
			"multi-package repo with %d decoupled sibling Go packages (%d total pkgs, %dB, %s); routing to package-scoped collab (%d workers)",
			plan.DecoupledPackages, plan.PackageCount, plan.StarterBytes, contractNote, plan.Workers,
		)

	case compactMultiPkg:
		if opts.PreferFast {
			plan.Strategy = StrategySingle
			plan.Profile = ProfileSingleFast
			plan.Workers = 1
			plan.Rounds = 1
			plan.WithTestWriter = false
			plan.DualOracle = false
			plan.LiveOracleStream = false
			plan.WithSpecAuditor = false
			plan.ThinkingLevel = "LOW"
			plan.Reason = fmt.Sprintf(
				"compact multi-package repo (%d decoupled pkgs, %dB <= %dB) with --prefer-fast; routing to single worker (use --multipkg-collab=true to force package-scoped collab)",
				plan.DecoupledPackages, plan.StarterBytes, minMultiPkgCollabBytes,
			)
		} else {
			plan.Strategy = StrategyTournament
			plan.Profile = ProfileLightTournament
			plan.Workers = 2
			plan.Rounds = 1
			plan.WithTestWriter = true
			plan.DualOracle = false
			plan.LiveOracleStream = false
			plan.WithSpecAuditor = true
			plan.ThinkingLevel = "LOW"
			plan.Reason = fmt.Sprintf(
				"compact multi-package repo (%d decoupled pkgs, %dB <= %dB); routing to lightweight 2-worker 1-round tournament with spec auditor (use --multipkg-collab=true to force package-scoped collab)",
				plan.DecoupledPackages, plan.StarterBytes, minMultiPkgCollabBytes,
			)
		}

	case plan.StarterBytes <= smallRepoMaxBytes && plan.FileCount <= smallRepoMaxFiles && plan.PackageCount <= 1 && !plan.HasComplexSystemsCue:
		if opts.PreferFast {
			plan.Strategy = StrategySingle
			plan.Profile = ProfileSingleFast
			plan.Workers = 1
			plan.Rounds = 1
			plan.WithTestWriter = false
			plan.DualOracle = false
			plan.LiveOracleStream = false
			plan.WithSpecAuditor = false
			plan.ThinkingLevel = "LOW"
			plan.Reason = fmt.Sprintf(
				"small single-package repo (%d files, %dB <= %dB, %d pkg, no complex systems cues) with --prefer-fast; routing to single worker",
				plan.FileCount, plan.StarterBytes, smallRepoMaxBytes, plan.PackageCount,
			)
		} else {
			plan.Strategy = StrategyTournament
			plan.Profile = ProfileLightTournament
			plan.Workers = 2
			plan.Rounds = 1
			plan.WithTestWriter = true
			plan.DualOracle = false
			plan.LiveOracleStream = false
			plan.WithSpecAuditor = true
			plan.ThinkingLevel = "LOW"
			plan.Reason = fmt.Sprintf(
				"small single-package repo (%d files, %dB <= %dB, %d pkg, no complex systems cues); routing to lightweight 2-worker 1-round tournament (thinking=LOW, no dual-oracle, with auditor)",
				plan.FileCount, plan.StarterBytes, smallRepoMaxBytes, plan.PackageCount,
			)
		}

	default:
		plan.Strategy = StrategyTournament
		plan.Profile = ProfileFullTournament
		plan.Workers = 3
		plan.Rounds = 2
		plan.WithTestWriter = true
		plan.DualOracle = true
		plan.LiveOracleStream = true
		plan.WithSpecAuditor = true
		plan.StragglerGrace = DefaultStragglerGrace
		plan.StragglerGraceSec = int(DefaultStragglerGrace.Seconds())
		plan.Reason = buildFullTournamentReason(plan, multiPkgCollab)
	}

	plan.EstimatedUSD = estimatePlanCostUSD(plan, opts.Model)
	plan.BudgetSuggestUSD = recommendBudgetUSD(plan.EstimatedUSD)
	return plan
}

func buildFullTournamentReason(plan RepoPlan, multiPkgCollab bool) string {
	var factors []string
	if plan.HasComplexSystemsCue {
		factors = append(factors, "complex systems cues")
	}
	if plan.StarterBytes > smallRepoMaxBytes {
		factors = append(factors, fmt.Sprintf("%dB > %dB", plan.StarterBytes, smallRepoMaxBytes))
	}
	if plan.FileCount > smallRepoMaxFiles {
		factors = append(factors, fmt.Sprintf("%d files > %d", plan.FileCount, smallRepoMaxFiles))
	}
	if !multiPkgCollab && plan.DecoupledPackages >= minDecoupledPkgs {
		factors = append(factors, fmt.Sprintf("%d decoupled pkgs (--multipkg-collab=false)", plan.DecoupledPackages))
	} else if plan.PackageCount > 1 {
		factors = append(factors, fmt.Sprintf("%d coupled pkgs (%d decoupled < %d)", plan.PackageCount, plan.DecoupledPackages, minDecoupledPkgs))
	}
	if len(factors) == 0 {
		factors = append(factors, "cohesive systems repo")
	}
	return fmt.Sprintf(
		"cohesive hard systems repo (%s); routing to full 3-worker 2-round tournament (dual-oracle, live-oracle-stream, auditor, straggler-grace=30s)",
		strings.Join(factors, ", "),
	)
}

type pkgAccum struct {
	node          PackageNode
	rawImports    map[string]struct{}
	totalFiles    int
	stubFiles     int
	funcFiles     int
	stubFuncFiles int
	realFuncs     int
}

func analyzeRepoAST(repoDir, prompt string) RepoPlan {
	plan := RepoPlan{
		IsOptimization:       isOptimizationPrompt(prompt),
		HasComplexSystemsCue: hasComplexSystemsCue(prompt),
	}
	if strings.TrimSpace(repoDir) == "" {
		return plan
	}

	plan.ModulePath = parseGoModModulePath(filepath.Join(repoDir, "go.mod"))

	pkgMap := make(map[string]*pkgAccum)
	fset := token.NewFileSet()
	var (
		totalRealFuncs int
		filesWithFuncs int
		stubFuncFiles  int
	)

	_ = filepath.WalkDir(repoDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", ".ax", ".uniharness", "verify", "vendor":
				return filepath.SkipDir
			}
			if p != repoDir && strings.HasPrefix(d.Name(), ".") {
				return filepath.SkipDir
			}
			return nil
		}
		name := d.Name()
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		rel, rerr := filepath.Rel(repoDir, p)
		if rerr != nil {
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		pkgDir := filepath.ToSlash(filepath.Dir(rel))
		if pkgDir == "" {
			pkgDir = "."
		}
		src, rerr := os.ReadFile(p)
		if rerr != nil {
			return nil
		}

		plan.FileCount++
		plan.StarterBytes += len(src)

		acc := pkgMap[pkgDir]
		if acc == nil {
			impPath := ""
			if plan.ModulePath != "" {
				if pkgDir == "." {
					impPath = plan.ModulePath
				} else {
					impPath = plan.ModulePath + "/" + pkgDir
				}
			}
			acc = &pkgAccum{
				node: PackageNode{
					Dir:        pkgDir,
					ImportPath: impPath,
				},
				rawImports: make(map[string]struct{}),
			}
			pkgMap[pkgDir] = acc
		}
		acc.node.Files = append(acc.node.Files, relSlash)
		acc.node.Bytes += len(src)
		acc.totalFiles++

		file, perr := parser.ParseFile(fset, p, src, parser.ParseComments)
		if perr != nil {
			lower := strings.ToLower(string(src))
			if strings.Contains(lower, "todo") || strings.Contains(lower, "not implemented") || strings.Contains(lower, "errnotimplemented") {
				plan.StubFiles++
				acc.stubFiles++
			}
			return nil
		}

		if acc.node.Name == "" && file.Name != nil {
			acc.node.Name = file.Name.Name
		}
		for _, imp := range file.Imports {
			if imp == nil || imp.Path == nil {
				continue
			}
			if unq, uerr := strconv.Unquote(imp.Path.Value); uerr == nil && unq != "" {
				acc.rawImports[unq] = struct{}{}
			}
		}

		hasTODO := false
		for _, cg := range file.Comments {
			upper := strings.ToUpper(cg.Text())
			if strings.Contains(upper, "TODO") || strings.Contains(upper, "FIXME") {
				hasTODO = true
				break
			}
		}

		var (
			fileFuncs     int
			fileStubFuncs int
			fileRealFuncs int
		)
		for _, decl := range file.Decls {
			switch dt := decl.(type) {
			case *ast.GenDecl:
				if dt.Tok != token.TYPE {
					continue
				}
				for _, spec := range dt.Specs {
					ts, ok := spec.(*ast.TypeSpec)
					if !ok {
						continue
					}
					if ts.Name != nil && ts.Name.IsExported() {
						acc.node.ExportedTypes++
					}
					if _, isIface := ts.Type.(*ast.InterfaceType); isIface {
						acc.node.InterfaceCount++
					}
				}
			case *ast.FuncDecl:
				if dt.Body == nil {
					continue
				}
				fileFuncs++
				if isStubFuncDecl(dt) {
					fileStubFuncs++
				} else {
					fileRealFuncs++
					totalRealFuncs++
					acc.realFuncs++
				}
			}
		}

		isStubFile := false
		if fileFuncs > 0 {
			filesWithFuncs++
			acc.funcFiles++
			if fileStubFuncs*2 >= fileFuncs || hasTODO {
				isStubFile = true
				stubFuncFiles++
				acc.stubFuncFiles++
			}
		} else if hasTODO {
			isStubFile = true
		}
		if isStubFile {
			plan.StubFiles++
			acc.stubFiles++
		}
		return nil
	})

	plan.PackageCount = len(pkgMap)
	if plan.FileCount > 0 {
		plan.StubRatio = math.Round((float64(plan.StubFiles)/float64(plan.FileCount))*1000) / 1000
	}
	if plan.FileCount > 0 && totalRealFuncs > 0 && stubFuncFiles*2 < filesWithFuncs {
		plan.HasNonStub = true
	}

	// Build internal package dependency graph.
	pkgDirs := make([]string, 0, len(pkgMap))
	for dir := range pkgMap {
		pkgDirs = append(pkgDirs, dir)
	}
	sort.Strings(pkgDirs)

	for _, dir := range pkgDirs {
		acc := pkgMap[dir]
		sort.Strings(acc.node.Files)
		if acc.funcFiles > 0 {
			acc.node.IsStub = acc.stubFuncFiles*2 >= acc.funcFiles || acc.realFuncs == 0
		} else {
			acc.node.IsStub = acc.stubFiles > 0
		}

		depsSet := make(map[string]struct{})
		for imp := range acc.rawImports {
			target, ok := resolveInternalImport(imp, plan.ModulePath, pkgMap)
			if !ok || target == dir {
				continue
			}
			depsSet[target] = struct{}{}
		}
		for dep := range depsSet {
			acc.node.InternalDeps = append(acc.node.InternalDeps, dep)
			pkgMap[dep].node.ImportedBy = append(pkgMap[dep].node.ImportedBy, dir)
		}
		sort.Strings(acc.node.InternalDeps)
	}

	contractSet := make(map[string]bool)
	for _, dir := range pkgDirs {
		acc := pkgMap[dir]
		sort.Strings(acc.node.ImportedBy)
		if len(acc.node.InternalDeps) == 0 && len(acc.node.ImportedBy) >= 2 && !acc.node.IsStub && (acc.node.InterfaceCount > 0 || acc.node.ExportedTypes > 0) {
			acc.node.IsContract = true
			contractSet[dir] = true
			plan.ContractPackageDirs = append(plan.ContractPackageDirs, dir)
		}
	}

	if plan.PackageCount >= 2 {
		for _, dir := range pkgDirs {
			if contractSet[dir] {
				continue
			}
			acc := pkgMap[dir]
			hasImplDep := false
			for _, dep := range acc.node.InternalDeps {
				if !contractSet[dep] {
					hasImplDep = true
					break
				}
			}
			if !hasImplDep {
				plan.DecoupledPackageDirs = append(plan.DecoupledPackageDirs, dir)
			}
		}
		plan.DecoupledPackages = len(plan.DecoupledPackageDirs)
	}

	plan.PackageGraph = make([]PackageNode, 0, len(pkgDirs))
	for _, dir := range pkgDirs {
		plan.PackageGraph = append(plan.PackageGraph, pkgMap[dir].node)
	}
	return plan
}

func resolveInternalImport(imp, modulePath string, pkgMap map[string]*pkgAccum) (string, bool) {
	if modulePath != "" {
		if imp == modulePath {
			if _, ok := pkgMap["."]; ok {
				return ".", true
			}
			return "", false
		}
		if rest, ok := strings.CutPrefix(imp, modulePath+"/"); ok {
			if _, exists := pkgMap[rest]; exists {
				return rest, true
			}
		}
		return "", false
	}
	// Fallback when go.mod is absent: match against known relative subpackage suffixes.
	for dir := range pkgMap {
		if dir == "." {
			continue
		}
		if imp == dir || strings.HasSuffix(imp, "/"+dir) {
			return dir, true
		}
	}
	return "", false
}

func parseGoModModulePath(goModPath string) string {
	data, err := os.ReadFile(goModPath)
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "//") {
			continue
		}
		fields := strings.Fields(trimmed)
		if len(fields) >= 2 && fields[0] == "module" {
			mod := fields[1]
			if unq, err := strconv.Unquote(mod); err == nil {
				mod = unq
			}
			return strings.TrimRight(mod, "/")
		}
	}
	return ""
}

func isStubFuncDecl(fn *ast.FuncDecl) bool {
	if isTrivialStubFunc(fn) {
		return true
	}
	if fn == nil || fn.Body == nil {
		return false
	}
	if funcBodyHasStubMarker(fn.Body) {
		return true
	}
	// Starter stubs frequently wrap a trivial return in mu.Lock() / defer mu.Unlock().
	if len(fn.Body.List) <= 3 {
		if _, lastRet := fn.Body.List[len(fn.Body.List)-1].(*ast.ReturnStmt); lastRet {
			allLockBoilerplate := true
			for _, st := range fn.Body.List[:len(fn.Body.List)-1] {
				if !isLockBoilerplateStmt(st) {
					allLockBoilerplate = false
					break
				}
			}
			if allLockBoilerplate {
				return true
			}
		}
	}
	return false
}

func funcBodyHasStubMarker(body *ast.BlockStmt) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		if found || n == nil {
			return false
		}
		switch x := n.(type) {
		case *ast.Ident:
			if strings.EqualFold(x.Name, "ErrNotImplemented") {
				found = true
				return false
			}
		case *ast.BasicLit:
			if x.Kind == token.STRING {
				lower := strings.ToLower(x.Value)
				if strings.Contains(lower, "not implemented") || strings.Contains(lower, "unimplemented") {
					found = true
					return false
				}
			}
		case *ast.CallExpr:
			if id, ok := x.Fun.(*ast.Ident); ok && id.Name == "panic" && len(body.List) <= 2 {
				found = true
				return false
			}
		}
		return true
	})
	return found
}

func isLockBoilerplateStmt(st ast.Stmt) bool {
	var call *ast.CallExpr
	switch s := st.(type) {
	case *ast.ExprStmt:
		call, _ = s.X.(*ast.CallExpr)
	case *ast.DeferStmt:
		call = s.Call
	default:
		return false
	}
	if call == nil {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel == nil {
		return false
	}
	switch sel.Sel.Name {
	case "Lock", "Unlock", "RLock", "RUnlock":
		return true
	default:
		return false
	}
}

func hasComplexSystemsCue(prompt string) bool {
	return complexSystemsCueRe.MatchString(prompt)
}

func estimatePlanCostUSD(plan RepoPlan, model string) float64 {
	costModel := strings.TrimSpace(model)
	if costModel == "" {
		// Default baseline pricing matches the Gemini Flash worker fleet.
		costModel = "gemini-3-flash-preview"
	}
	var promptTok, cachedTok, outputTok, thoughtTok int64
	switch plan.Profile {
	case ProfileSingleFast:
		promptTok, cachedTok, outputTok, thoughtTok = 250_000, 150_000, 45_000, 45_000
	case ProfileLightTournament:
		promptTok, cachedTok, outputTok, thoughtTok = 700_000, 450_000, 120_000, 120_000
	case ProfileMultiPkgCollab:
		w := int64(max(plan.Workers, 1))
		promptTok = 300_000 * w
		cachedTok = 180_000 * w
		outputTok = 55_000 * w
		thoughtTok = 65_000 * w
	case ProfileLightSpeculative:
		promptTok, cachedTok, outputTok, thoughtTok = 600_000, 380_000, 100_000, 110_000
	case ProfileSpeculativeOpt:
		promptTok, cachedTok, outputTok, thoughtTok = 1_600_000, 1_000_000, 260_000, 280_000
	default: // ProfileFullTournament
		promptTok, cachedTok, outputTok, thoughtTok = 2_700_000, 1_700_000, 420_000, 480_000
	}
	usd := EstimateCostUSD(costModel, promptTok, cachedTok, outputTok, thoughtTok)
	return math.Round(usd*100) / 100
}

func recommendBudgetUSD(est float64) float64 {
	if est <= 0 {
		return 0.50
	}
	suggested := math.Ceil(est*2.0*4.0) / 4.0 // round up to nearest $0.25
	if suggested < 0.50 {
		return 0.50
	}
	return suggested
}

// PlanPackageSubtasks builds deterministic, package-scoped SubtaskSpecs from a
// multi-package RepoPlan. Decoupled sibling packages run in parallel in Wave 0;
// any higher-level packages importing them run in subsequent dependency waves.
// Frozen contract packages are never assigned for modification.
func PlanPackageSubtasks(plan RepoPlan, rootPrompt string) []SubtaskSpec {
	if !plan.PackageScoped || len(plan.PackageGraph) == 0 {
		return nil
	}
	contractSet := make(map[string]bool, len(plan.ContractPackageDirs))
	for _, c := range plan.ContractPackageDirs {
		contractSet[c] = true
	}

	var (
		wave0Pkgs  []PackageNode
		higherPkgs []PackageNode
	)
	decoupledSet := make(map[string]bool, len(plan.DecoupledPackageDirs))
	for _, d := range plan.DecoupledPackageDirs {
		decoupledSet[d] = true
	}
	for _, node := range plan.PackageGraph {
		if contractSet[node.Dir] || len(node.Files) == 0 {
			continue
		}
		if decoupledSet[node.Dir] {
			wave0Pkgs = append(wave0Pkgs, node)
		} else {
			higherPkgs = append(higherPkgs, node)
		}
	}
	if len(wave0Pkgs) == 0 {
		return nil
	}

	workers := plan.Workers
	if workers <= 0 {
		workers = min(len(wave0Pkgs), maxMultiPkgWorker)
	}
	workers = min(workers, len(wave0Pkgs))

	// Partition wave-0 decoupled packages across workers (preserving whole-package ownership).
	buckets := make([][]PackageNode, workers)
	for i, pkg := range wave0Pkgs {
		buckets[i%workers] = append(buckets[i%workers], pkg)
	}

	pkgOwner := make(map[string]string, len(plan.PackageGraph))
	usedIDs := make(map[string]bool, len(buckets)+len(higherPkgs))
	allocWorkerID := func(preferred, fallback string) string {
		id := preferred
		if id == "" || usedIDs[id] {
			id = fallback
		}
		for suffix := 2; usedIDs[id]; suffix++ {
			id = fmt.Sprintf("%s-%d", fallback, suffix)
		}
		usedIDs[id] = true
		return id
	}
	var out []SubtaskSpec

	for i, bucket := range buckets {
		preferred := ""
		if len(bucket) == 1 && bucket[0].Name != "" {
			preferred = "pkg-" + bucket[0].Name
		}
		workerID := allocWorkerID(preferred, fmt.Sprintf("pkg-worker-%d", i+1))
		var (
			paths []string
			dirs  []string
		)
		for _, pkg := range bucket {
			pkgOwner[pkg.Dir] = workerID
			dirs = append(dirs, pkg.Dir)
			paths = append(paths, pkg.Files...)
		}
		sort.Strings(paths)
		contractNote := formatPackageScopeNote(dirs, plan.ContractPackageDirs)
		out = append(out, SubtaskSpec{
			WorkerID:   workerID,
			Prompt:     rootPrompt + "\n\n" + contractNote,
			Contract:   contractNote,
			OwnedPaths: paths,
		})
	}

	for i, pkg := range higherPkgs {
		preferred := ""
		if pkg.Name != "" {
			preferred = "pkg-" + pkg.Name
		}
		workerID := allocWorkerID(preferred, fmt.Sprintf("pkg-integ-%d", i+1))
		pkgOwner[pkg.Dir] = workerID
	}

	for _, pkg := range higherPkgs {
		workerID := pkgOwner[pkg.Dir]
		depSet := make(map[string]struct{})
		for _, depDir := range pkg.InternalDeps {
			if contractSet[depDir] {
				continue
			}
			if owner := pkgOwner[depDir]; owner != "" && owner != workerID {
				depSet[owner] = struct{}{}
			}
		}
		deps := make([]string, 0, len(depSet))
		for d := range depSet {
			deps = append(deps, d)
		}
		sort.Strings(deps)
		paths := append([]string(nil), pkg.Files...)
		sort.Strings(paths)
		contractNote := formatPackageScopeNote([]string{pkg.Dir}, plan.ContractPackageDirs)
		out = append(out, SubtaskSpec{
			WorkerID:   workerID,
			Prompt:     rootPrompt + "\n\n" + contractNote,
			Contract:   contractNote,
			OwnedPaths: paths,
			DependsOn:  deps,
		})
	}
	return out
}

func formatPackageScopeNote(pkgDirs, contractDirs []string) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "Package-scoped assignment: implement ONLY Go package(s) %s.", strings.Join(pkgDirs, ", "))
	if len(contractDirs) > 0 {
		fmt.Fprintf(&sb, " Import and conform strictly to the frozen shared contract package(s) (%s); do NOT modify contract packages or sibling packages.", strings.Join(contractDirs, ", "))
	} else {
		sb.WriteString(" Do NOT modify sibling packages outside your assigned scope.")
	}
	return sb.String()
}
