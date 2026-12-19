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
	"bytes"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

var (
	// Matches modern Go compiler diagnostics:
	//   foo.go:5:2: "fmt" imported and not used
	//   ./sub/foo.go:5:2: "fmt" imported and not used as f
	unusedImportModernRe = regexp.MustCompile(`^([^\s:]+\.go):(\d+):(?:\d+:)?\s+"([^"]+)"\s+imported and not used(?:\s+as\s+(\S+))?`)
	// Matches legacy Go compiler diagnostics:
	//   foo.go:5:2: imported and not used: "fmt"
	//   foo.go:5:2: imported and not used: "fmt" as f
	unusedImportLegacyRe = regexp.MustCompile(`^([^\s:]+\.go):(\d+):(?:\d+:)?\s+imported and not used:\s+"([^"]+)"(?:\s+as\s+(\S+))?`)
)

type unusedImportTarget struct {
	line    int
	pkgPath string
	alias   string
}

// CleanUnusedImports parses Go compiler stderr for "<file.go>:<line>:<col>:
// \"<pkg>\" imported and not used" diagnostics, removes ONLY the unused
// ast.ImportSpec nodes (and any now-empty import GenDecl) using go/parser and
// go/format, and rewrites the affected files inside worktreeDir. Returns true
// when at least one file was modified.
func CleanUnusedImports(worktreeDir, stderr string) (bool, error) {
	if strings.TrimSpace(worktreeDir) == "" || strings.TrimSpace(stderr) == "" {
		return false, nil
	}
	absRoot, err := filepath.Abs(worktreeDir)
	if err != nil {
		return false, err
	}

	byFile := parseUnusedImportErrors(absRoot, stderr)
	if len(byFile) == 0 {
		return false, nil
	}

	changedAny := false
	for absPath, targets := range byFile {
		changed, ferr := cleanUnusedImportsInFile(absPath, targets)
		if ferr != nil {
			return changedAny, ferr
		}
		if changed {
			changedAny = true
		}
	}
	return changedAny, nil
}

func parseUnusedImportErrors(absRoot, stderr string) map[string][]unusedImportTarget {
	result := make(map[string][]unusedImportTarget)
	type seenKey struct {
		path    string
		line    int
		pkgPath string
		alias   string
	}
	seen := make(map[seenKey]bool)

	for _, rawLine := range strings.Split(stderr, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || !strings.Contains(line, "imported and not used") {
			continue
		}
		m := unusedImportModernRe.FindStringSubmatch(line)
		if m == nil {
			m = unusedImportLegacyRe.FindStringSubmatch(line)
		}
		if m == nil {
			continue
		}
		fileRef := filepath.Clean(m[1])
		lineNum, _ := strconv.Atoi(m[2])
		pkgPath := m[3]
		alias := ""
		if len(m) > 4 {
			alias = strings.TrimSpace(m[4])
		}

		absFile := fileRef
		if !filepath.IsAbs(absFile) {
			absFile = filepath.Join(absRoot, fileRef)
		}
		absFile = filepath.Clean(absFile)
		rel, rerr := filepath.Rel(absRoot, absFile)
		if rerr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			continue
		}

		k := seenKey{path: absFile, line: lineNum, pkgPath: pkgPath, alias: alias}
		if seen[k] {
			continue
		}
		seen[k] = true
		result[absFile] = append(result[absFile], unusedImportTarget{
			line:    lineNum,
			pkgPath: pkgPath,
			alias:   alias,
		})
	}
	return result
}

func cleanUnusedImportsInFile(absPath string, targets []unusedImportTarget) (bool, error) {
	info, err := os.Stat(absPath)
	if err != nil {
		return false, nil
	}
	src, err := os.ReadFile(absPath)
	if err != nil {
		return false, err
	}

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, absPath, src, parser.ParseComments)
	if err != nil {
		// Do not attempt to rewrite files with syntax errors.
		return false, nil
	}

	removedSpecs := make(map[*ast.ImportSpec]bool)
	dropComments := make(map[*ast.CommentGroup]bool)

	// Match each target against import specs, preferring exact line match first.
	for _, tgt := range targets {
		var exact, fallback *ast.ImportSpec
		fallbackCount := 0
		for _, decl := range file.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok || gd.Tok != token.IMPORT {
				continue
			}
			for _, sp := range gd.Specs {
				is, ok := sp.(*ast.ImportSpec)
				if !ok || removedSpecs[is] {
					continue
				}
				impPath, uerr := strconv.Unquote(is.Path.Value)
				if uerr != nil || impPath != tgt.pkgPath {
					continue
				}
				if tgt.alias != "" && (is.Name == nil || is.Name.Name != tgt.alias) {
					continue
				}
				if tgt.line > 0 && fset.Position(is.Pos()).Line == tgt.line {
					exact = is
					break
				}
				fallback = is
				fallbackCount++
			}
			if exact != nil {
				break
			}
		}
		chosen := exact
		if chosen == nil && fallbackCount == 1 {
			chosen = fallback
		}
		if chosen != nil {
			removedSpecs[chosen] = true
			if chosen.Doc != nil {
				dropComments[chosen.Doc] = true
			}
			if chosen.Comment != nil {
				dropComments[chosen.Comment] = true
			}
		}
	}

	if len(removedSpecs) == 0 {
		return false, nil
	}

	// Rebuild declarations, dropping removed specs and now-empty import GenDecls.
	newDecls := make([]ast.Decl, 0, len(file.Decls))
	for _, decl := range file.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.IMPORT {
			newDecls = append(newDecls, decl)
			continue
		}
		keptSpecs := make([]ast.Spec, 0, len(gd.Specs))
		for _, sp := range gd.Specs {
			if is, ok := sp.(*ast.ImportSpec); ok && removedSpecs[is] {
				continue
			}
			keptSpecs = append(keptSpecs, sp)
		}
		if len(keptSpecs) == 0 {
			if gd.Doc != nil {
				dropComments[gd.Doc] = true
			}
			continue
		}
		gd.Specs = keptSpecs
		newDecls = append(newDecls, gd)
	}
	file.Decls = newDecls

	// Keep file.Imports in sync.
	newImports := make([]*ast.ImportSpec, 0, len(file.Imports))
	for _, is := range file.Imports {
		if !removedSpecs[is] {
			newImports = append(newImports, is)
		}
	}
	file.Imports = newImports

	// Remove ONLY comments explicitly attached to removed specs/decls so all
	// other comments (file headers, comments on kept imports, function docs) stay intact.
	if len(dropComments) > 0 {
		newComments := make([]*ast.CommentGroup, 0, len(file.Comments))
		for _, cg := range file.Comments {
			if !dropComments[cg] {
				newComments = append(newComments, cg)
			}
		}
		file.Comments = newComments
	}

	var buf bytes.Buffer
	if err := format.Node(&buf, fset, file); err != nil {
		return false, err
	}
	if bytes.Equal(buf.Bytes(), src) {
		return false, nil
	}
	if err := os.WriteFile(absPath, buf.Bytes(), info.Mode().Perm()); err != nil {
		return false, err
	}
	return true, nil
}
