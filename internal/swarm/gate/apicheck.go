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
	"context"
	"fmt"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// OrigAPISnapshot captures all exported top-level Go declarations from non-test
// .go files at OrigBaseSHA, grouped by relative slash-separated package directory.
type OrigAPISnapshot struct {
	Packages map[string]*PackageAPI
}

// IsEmpty reports whether the snapshot recorded any Go packages.
func (s OrigAPISnapshot) IsEmpty() bool {
	return len(s.Packages) == 0
}

// PackageAPI holds the exported declaration contract of a single Go package directory.
type PackageAPI struct {
	Name        string
	Funcs       map[string]string       // func name -> normalized signature
	Methods     map[string]string       // "RecvType.MethodName" -> normalized signature
	Types       map[string]ExportedType // exported type name -> shape
	Consts      map[string]struct{}     // exported const names
	Vars        map[string]struct{}     // exported var names
	hasParseErr bool
}

// ExportedType describes the exported shape of a top-level Go type declaration.
type ExportedType struct {
	Kind       string            // "struct", "interface", "alias", "defined"
	Underlying string            // normalized underlying type for alias/defined
	Fields     map[string]string // struct: exported field name -> normalized type
	Methods    map[string]string // interface: method/embed key -> normalized signature/type
}

func newPackageAPI() *PackageAPI {
	return &PackageAPI{
		Funcs:   make(map[string]string),
		Methods: make(map[string]string),
		Types:   make(map[string]ExportedType),
		Consts:  make(map[string]struct{}),
		Vars:    make(map[string]struct{}),
	}
}

// SnapshotExportedAPI parses all non-test .go files under dir (skipping .git,
// .ax, .uniharness, verify, vendor, and hidden directories/files) and returns
// an OrigAPISnapshot of their exported top-level API.
func SnapshotExportedAPI(dir string) OrigAPISnapshot {
	snap := OrigAPISnapshot{Packages: make(map[string]*PackageAPI)}
	if strings.TrimSpace(dir) == "" {
		return snap
	}
	fset := token.NewFileSet()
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
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		rel, rerr := filepath.Rel(dir, p)
		if rerr != nil {
			return nil
		}
		src, rerr := os.ReadFile(p)
		if rerr != nil {
			return nil
		}
		pkgDir := filepath.ToSlash(filepath.Clean(filepath.Dir(rel)))
		pkg := snap.Packages[pkgDir]
		if pkg == nil {
			pkg = newPackageAPI()
			snap.Packages[pkgDir] = pkg
		}
		collectFileAPI(fset, pkg, p, src)
		return nil
	})
	return snap
}

func snapshotExportedAPIAtCommit(ctx context.Context, repoDir, sha string) OrigAPISnapshot {
	out, err := gitOutput(ctx, repoDir, nil, "ls-tree", "-r", "--name-only", sha)
	if err != nil {
		return SnapshotExportedAPI(repoDir)
	}
	snap := OrigAPISnapshot{Packages: make(map[string]*PackageAPI)}
	fset := token.NewFileSet()
	for _, line := range strings.Split(out, "\n") {
		rel := strings.TrimSpace(line)
		if rel == "" {
			continue
		}
		norm := filepath.ToSlash(filepath.Clean(rel))
		if isIgnoredTestPath(norm) || !strings.HasSuffix(norm, ".go") || strings.HasSuffix(norm, "_test.go") {
			continue
		}
		src, serr := gitOutput(ctx, repoDir, nil, "show", sha+":"+norm)
		if serr != nil {
			continue
		}
		pkgDir := path.Dir(norm)
		pkg := snap.Packages[pkgDir]
		if pkg == nil {
			pkg = newPackageAPI()
			snap.Packages[pkgDir] = pkg
		}
		collectFileAPI(fset, pkg, norm, []byte(src))
	}
	return snap
}

// CheckExportedAPI compares all starter exported declarations recorded in orig
// against the current non-test .go files in worktreeDir.
//
// Adding new exported/unexported fields or methods on structs and adding new
// top-level symbols is allowed; removing or mutating any existing starter
// exported function, method, struct field type, interface contract, type
// definition, const, or var is reported as a crisp violation message.
func CheckExportedAPI(orig OrigAPISnapshot, worktreeDir string) []string {
	return CheckExportedAPIWithPrompt(orig, worktreeDir, "")
}

// CheckExportedAPIWithPrompt compares all starter exported declarations
// recorded in orig against worktreeDir, additionally allowing strictly additive
// exported methods on an existing exported interface ONLY when the added
// method's exact identifier name appears in prompt.
//
// Removing or mutating any existing starter exported function, method, struct
// field, interface method, type definition, const, or var — or adding an
// interface method not named in prompt — is still reported as API drift.
func CheckExportedAPIWithPrompt(orig OrigAPISnapshot, worktreeDir, prompt string) []string {
	if len(orig.Packages) == 0 || strings.TrimSpace(worktreeDir) == "" {
		return nil
	}
	curr := SnapshotExportedAPI(worktreeDir)

	pkgDirs := make([]string, 0, len(orig.Packages))
	for d := range orig.Packages {
		pkgDirs = append(pkgDirs, d)
	}
	sort.Strings(pkgDirs)

	var violations []string
	for _, pkgDir := range pkgDirs {
		origPkg := orig.Packages[pkgDir]
		if origPkg == nil {
			continue
		}
		prefix := ""
		if pkgDir != "." && pkgDir != "" {
			prefix = fmt.Sprintf("[%s] ", pkgDir)
		}

		gotPkg := curr.Packages[pkgDir]
		if gotPkg == nil {
			violations = append(violations, fmt.Sprintf("API DRIFT: %spackage %q was removed; restore the starter Go package in place", prefix, origPkg.Name))
			continue
		}
		if origPkg.Name != "" && gotPkg.Name != "" && !gotPkg.hasParseErr && origPkg.Name != gotPkg.Name {
			violations = append(violations, fmt.Sprintf("API DRIFT: %spackage name changed from %q to %q; restore the exact starter package name", prefix, origPkg.Name, gotPkg.Name))
		}

		// 1. Exported top-level functions.
		for _, name := range sortedMapKeys(origPkg.Funcs) {
			origSig := origPkg.Funcs[name]
			gotSig, ok := gotPkg.Funcs[name]
			if !ok {
				if !gotPkg.hasParseErr {
					violations = append(violations, fmt.Sprintf("API DRIFT: %sexported func %s (%q) was removed; restore the exact starter exported signature", prefix, name, origSig))
				}
				continue
			}
			if gotSig != origSig {
				violations = append(violations, fmt.Sprintf("API DRIFT: %sexported func %s changed from %q to %q; restore the exact starter exported signature (use an unexported helper if extra params are needed)", prefix, name, origSig, gotSig))
			}
		}

		// 2. Exported methods on exported receiver types.
		for _, key := range sortedMapKeys(origPkg.Methods) {
			origSig := origPkg.Methods[key]
			gotSig, ok := gotPkg.Methods[key]
			if !ok {
				if !gotPkg.hasParseErr {
					violations = append(violations, fmt.Sprintf("API DRIFT: %sexported method %s (%q) was removed; restore the exact starter exported signature", prefix, key, origSig))
				}
				continue
			}
			if gotSig != origSig {
				violations = append(violations, fmt.Sprintf("API DRIFT: %sexported method %s changed from %q to %q; restore the exact starter exported signature (use an unexported helper if extra params are needed)", prefix, key, origSig, gotSig))
			}
		}

		// 3. Exported types (structs, interfaces, aliases, defined types).
		for _, name := range sortedTypeKeys(origPkg.Types) {
			origT := origPkg.Types[name]
			gotT, ok := gotPkg.Types[name]
			if !ok {
				if !gotPkg.hasParseErr {
					violations = append(violations, fmt.Sprintf("API DRIFT: %sexported type %s (%s) was removed; restore the starter exported type", prefix, name, origT.Kind))
				}
				continue
			}
			if gotT.Kind != origT.Kind {
				violations = append(violations, fmt.Sprintf("API DRIFT: %sexported type %s changed kind from %s to %s; restore the starter exported type", prefix, name, origT.Kind, gotT.Kind))
				continue
			}
			switch origT.Kind {
			case "struct":
				for _, fieldName := range sortedMapKeys(origT.Fields) {
					origFieldType := origT.Fields[fieldName]
					gotFieldType, exists := gotT.Fields[fieldName]
					if !exists {
						if !gotPkg.hasParseErr {
							violations = append(violations, fmt.Sprintf("API DRIFT: %sexported struct field %s.%s (%q) was removed; restore the starter exported field (you may add new fields, but do not remove starter exported fields)", prefix, name, fieldName, origFieldType))
						}
						continue
					}
					if gotFieldType != origFieldType {
						violations = append(violations, fmt.Sprintf("API DRIFT: %sexported struct field %s.%s changed type from %q to %q; restore the exact starter field type", prefix, name, fieldName, origFieldType, gotFieldType))
					}
				}
			case "interface":
				for _, mName := range sortedMapKeys(origT.Methods) {
					origMSig := origT.Methods[mName]
					gotMSig, exists := gotT.Methods[mName]
					if !exists {
						if !gotPkg.hasParseErr {
							violations = append(violations, fmt.Sprintf("API DRIFT: %sexported interface %s lost method %q; restore the exact starter interface contract", prefix, name, origMSig))
						}
						continue
					}
					if gotMSig != origMSig {
						violations = append(violations, fmt.Sprintf("API DRIFT: %sexported interface %s method %s changed from %q to %q; restore the exact starter interface contract", prefix, name, mName, origMSig, gotMSig))
					}
				}
				for _, mName := range sortedMapKeys(gotT.Methods) {
					if _, exists := origT.Methods[mName]; !exists {
						if !strings.HasPrefix(mName, "<embed>") && promptMentionsIdent(prompt, mName) {
							continue
						}
						violations = append(violations, fmt.Sprintf("API DRIFT: %sexported interface %s added unexpected method %q; do not widen starter interfaces because external callers/mocks will fail to compile", prefix, name, gotT.Methods[mName]))
					}
				}
			case "alias", "defined":
				if gotT.Underlying != origT.Underlying {
					violations = append(violations, fmt.Sprintf("API DRIFT: %sexported type %s changed underlying type from %q to %q; restore the exact starter exported type", prefix, name, origT.Underlying, gotT.Underlying))
				}
			}
		}

		// 4. Exported constants.
		for _, name := range sortedKeys(origPkg.Consts) {
			if _, ok := gotPkg.Consts[name]; !ok && !gotPkg.hasParseErr {
				violations = append(violations, fmt.Sprintf("API DRIFT: %sexported const %s was removed; restore the starter exported constant", prefix, name))
			}
		}

		// 5. Exported variables.
		for _, name := range sortedKeys(origPkg.Vars) {
			if _, ok := gotPkg.Vars[name]; !ok && !gotPkg.hasParseErr {
				violations = append(violations, fmt.Sprintf("API DRIFT: %sexported var %s was removed; restore the starter exported variable", prefix, name))
			}
		}
	}

	return violations
}

// FormatAPIViolations renders API drift violations as a newline-separated block.
func FormatAPIViolations(violations []string) string {
	return strings.Join(violations, "\n")
}

func isGoIdentRune(r rune) bool {
	return r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r)
}

// promptMentionsIdent reports whether prompt contains ident as an exact
// case-sensitive Go exported identifier token (bounded by non-identifier runes).
func promptMentionsIdent(prompt, ident string) bool {
	if prompt == "" || ident == "" || !ast.IsExported(ident) {
		return false
	}
	for off := 0; off < len(prompt); {
		idx := strings.Index(prompt[off:], ident)
		if idx < 0 {
			return false
		}
		start := off + idx
		end := start + len(ident)
		leftOK := true
		if start > 0 {
			r, _ := utf8.DecodeLastRuneInString(prompt[:start])
			leftOK = !isGoIdentRune(r)
		}
		rightOK := true
		if end < len(prompt) {
			r, _ := utf8.DecodeRuneInString(prompt[end:])
			rightOK = !isGoIdentRune(r)
		}
		if leftOK && rightOK {
			return true
		}
		off = start + 1
	}
	return false
}

func collectFileAPI(fset *token.FileSet, pkg *PackageAPI, filename string, src []byte) {
	file, err := parser.ParseFile(fset, filename, src, 0)
	if err != nil {
		pkg.hasParseErr = true
		return
	}
	if pkg.Name == "" && file.Name != nil {
		pkg.Name = file.Name.Name
	}

	// Build local import alias -> canonical package base name map so aliasing
	// `"time"` as `tm "time"` does not produce false API drift on `tm.Time`.
	importAliases := make(map[string]string)
	for _, imp := range file.Imports {
		if imp.Name == nil || imp.Name.Name == "." || imp.Name.Name == "_" {
			continue
		}
		if unq, uerr := strconv.Unquote(imp.Path.Value); uerr == nil {
			importAliases[imp.Name.Name] = path.Base(unq)
		}
	}

	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			if d.Name == nil || !ast.IsExported(d.Name.Name) {
				continue
			}
			if d.Recv == nil || len(d.Recv.List) == 0 {
				pkg.Funcs[d.Name.Name] = "func " + d.Name.Name + formatFuncSig(fset, d.Type, importAliases)
			} else {
				baseType, recvStr, exported := formatReceiver(fset, d.Recv, importAliases)
				if !exported {
					continue
				}
				key := baseType + "." + d.Name.Name
				pkg.Methods[key] = fmt.Sprintf("func (%s) %s%s", recvStr, d.Name.Name, formatFuncSig(fset, d.Type, importAliases))
			}

		case *ast.GenDecl:
			switch d.Tok {
			case token.TYPE:
				for _, sp := range d.Specs {
					ts, ok := sp.(*ast.TypeSpec)
					if !ok || ts.Name == nil || !ast.IsExported(ts.Name.Name) {
						continue
					}
					pkg.Types[ts.Name.Name] = extractExportedType(fset, ts, importAliases)
				}
			case token.CONST:
				for _, sp := range d.Specs {
					vs, ok := sp.(*ast.ValueSpec)
					if !ok {
						continue
					}
					for _, ident := range vs.Names {
						if ident != nil && ast.IsExported(ident.Name) {
							pkg.Consts[ident.Name] = struct{}{}
						}
					}
				}
			case token.VAR:
				for _, sp := range d.Specs {
					vs, ok := sp.(*ast.ValueSpec)
					if !ok {
						continue
					}
					for _, ident := range vs.Names {
						if ident != nil && ast.IsExported(ident.Name) {
							pkg.Vars[ident.Name] = struct{}{}
						}
					}
				}
			}
		}
	}
}

func extractExportedType(fset *token.FileSet, ts *ast.TypeSpec, aliases map[string]string) ExportedType {
	if ts.Assign.IsValid() {
		return ExportedType{
			Kind:       "alias",
			Underlying: formatTypeExpr(fset, ts.Type, aliases),
		}
	}
	switch t := ts.Type.(type) {
	case *ast.StructType:
		fields := make(map[string]string)
		if t.Fields != nil {
			for _, f := range t.Fields.List {
				ftype := formatTypeExpr(fset, f.Type, aliases)
				if len(f.Names) == 0 {
					embName := embeddedFieldName(f.Type)
					if ast.IsExported(embName) {
						fields[embName] = ftype
					}
					continue
				}
				for _, n := range f.Names {
					if n != nil && ast.IsExported(n.Name) {
						fields[n.Name] = ftype
					}
				}
			}
		}
		return ExportedType{
			Kind:   "struct",
			Fields: fields,
		}
	case *ast.InterfaceType:
		methods := make(map[string]string)
		if t.Methods != nil {
			for _, m := range t.Methods.List {
				if len(m.Names) == 0 {
					emb := formatTypeExpr(fset, m.Type, aliases)
					methods["<embed>"+emb] = emb
					continue
				}
				for _, n := range m.Names {
					if n == nil {
						continue
					}
					if ft, ok := m.Type.(*ast.FuncType); ok {
						methods[n.Name] = n.Name + formatFuncSig(fset, ft, aliases)
					} else {
						methods[n.Name] = n.Name + " " + formatTypeExpr(fset, m.Type, aliases)
					}
				}
			}
		}
		return ExportedType{
			Kind:    "interface",
			Methods: methods,
		}
	default:
		return ExportedType{
			Kind:       "defined",
			Underlying: formatTypeExpr(fset, ts.Type, aliases),
		}
	}
}

func embeddedFieldName(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.StarExpr:
		return embeddedFieldName(e.X)
	case *ast.Ident:
		return e.Name
	case *ast.SelectorExpr:
		return e.Sel.Name
	case *ast.IndexExpr:
		return embeddedFieldName(e.X)
	case *ast.IndexListExpr:
		return embeddedFieldName(e.X)
	default:
		return ""
	}
}

func formatReceiver(fset *token.FileSet, recv *ast.FieldList, aliases map[string]string) (baseType, recvStr string, exported bool) {
	if recv == nil || len(recv.List) == 0 {
		return "", "", false
	}
	expr := recv.List[0].Type
	ptr := false
	if star, ok := expr.(*ast.StarExpr); ok {
		ptr = true
		expr = star.X
	}
	var genericSuffix string
	switch e := expr.(type) {
	case *ast.Ident:
		baseType = e.Name
	case *ast.IndexExpr:
		if id, ok := e.X.(*ast.Ident); ok {
			baseType = id.Name
		}
		genericSuffix = "[" + formatTypeExpr(fset, e.Index, aliases) + "]"
	case *ast.IndexListExpr:
		if id, ok := e.X.(*ast.Ident); ok {
			baseType = id.Name
		}
		parts := make([]string, 0, len(e.Indices))
		for _, idx := range e.Indices {
			parts = append(parts, formatTypeExpr(fset, idx, aliases))
		}
		genericSuffix = "[" + strings.Join(parts, ", ") + "]"
	default:
		baseType = formatTypeExpr(fset, expr, aliases)
	}
	if ptr {
		recvStr = "*" + baseType + genericSuffix
	} else {
		recvStr = baseType + genericSuffix
	}
	return baseType, recvStr, ast.IsExported(baseType)
}

func formatFuncSig(fset *token.FileSet, ft *ast.FuncType, aliases map[string]string) string {
	if ft == nil {
		return "()"
	}
	var sb strings.Builder
	if ft.TypeParams != nil && len(ft.TypeParams.List) > 0 {
		var tparams []string
		for _, f := range ft.TypeParams.List {
			constraint := formatTypeExpr(fset, f.Type, aliases)
			if len(f.Names) == 0 {
				tparams = append(tparams, constraint)
				continue
			}
			for _, n := range f.Names {
				tparams = append(tparams, n.Name+" "+constraint)
			}
		}
		sb.WriteByte('[')
		sb.WriteString(strings.Join(tparams, ", "))
		sb.WriteByte(']')
	}

	params := formatFieldTypes(fset, ft.Params, aliases)
	sb.WriteByte('(')
	sb.WriteString(strings.Join(params, ", "))
	sb.WriteByte(')')

	results := formatFieldTypes(fset, ft.Results, aliases)
	switch len(results) {
	case 0:
	case 1:
		sb.WriteByte(' ')
		sb.WriteString(results[0])
	default:
		sb.WriteString(" (")
		sb.WriteString(strings.Join(results, ", "))
		sb.WriteByte(')')
	}
	return sb.String()
}

func formatFieldTypes(fset *token.FileSet, fl *ast.FieldList, aliases map[string]string) []string {
	if fl == nil || len(fl.List) == 0 {
		return nil
	}
	var out []string
	for _, f := range fl.List {
		t := formatTypeExpr(fset, f.Type, aliases)
		count := len(f.Names)
		if count == 0 {
			count = 1
		}
		for i := 0; i < count; i++ {
			out = append(out, t)
		}
	}
	return out
}

func formatTypeExpr(fset *token.FileSet, expr ast.Expr, aliases map[string]string) string {
	if expr == nil {
		return ""
	}
	switch e := expr.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.StarExpr:
		return "*" + formatTypeExpr(fset, e.X, aliases)
	case *ast.ArrayType:
		if e.Len == nil {
			return "[]" + formatTypeExpr(fset, e.Elt, aliases)
		}
		return "[" + formatTypeExpr(fset, e.Len, aliases) + "]" + formatTypeExpr(fset, e.Elt, aliases)
	case *ast.MapType:
		return "map[" + formatTypeExpr(fset, e.Key, aliases) + "]" + formatTypeExpr(fset, e.Value, aliases)
	case *ast.ChanType:
		val := formatTypeExpr(fset, e.Value, aliases)
		switch e.Dir {
		case ast.SEND:
			return "chan<- " + val
		case ast.RECV:
			return "<-chan " + val
		default:
			return "chan " + val
		}
	case *ast.SelectorExpr:
		if id, ok := e.X.(*ast.Ident); ok {
			if canon, found := aliases[id.Name]; found {
				return canon + "." + e.Sel.Name
			}
		}
		return formatTypeExpr(fset, e.X, aliases) + "." + e.Sel.Name
	case *ast.Ellipsis:
		if e.Elt == nil {
			return "..."
		}
		return "..." + formatTypeExpr(fset, e.Elt, aliases)
	case *ast.FuncType:
		return "func" + formatFuncSig(fset, e, aliases)
	case *ast.InterfaceType:
		if e.Methods == nil || len(e.Methods.List) == 0 {
			return "any"
		}
		var parts []string
		for _, m := range e.Methods.List {
			if len(m.Names) == 0 {
				parts = append(parts, formatTypeExpr(fset, m.Type, aliases))
				continue
			}
			for _, n := range m.Names {
				if ft, ok := m.Type.(*ast.FuncType); ok {
					parts = append(parts, n.Name+formatFuncSig(fset, ft, aliases))
				} else {
					parts = append(parts, n.Name+" "+formatTypeExpr(fset, m.Type, aliases))
				}
			}
		}
		sort.Strings(parts)
		return "interface{" + strings.Join(parts, "; ") + "}"
	case *ast.StructType:
		if e.Fields == nil || len(e.Fields.List) == 0 {
			return "struct{}"
		}
		var parts []string
		for _, f := range e.Fields.List {
			ft := formatTypeExpr(fset, f.Type, aliases)
			if len(f.Names) == 0 {
				parts = append(parts, ft)
				continue
			}
			for _, n := range f.Names {
				parts = append(parts, n.Name+" "+ft)
			}
		}
		return "struct{" + strings.Join(parts, "; ") + "}"
	case *ast.IndexExpr:
		return formatTypeExpr(fset, e.X, aliases) + "[" + formatTypeExpr(fset, e.Index, aliases) + "]"
	case *ast.IndexListExpr:
		parts := make([]string, 0, len(e.Indices))
		for _, idx := range e.Indices {
			parts = append(parts, formatTypeExpr(fset, idx, aliases))
		}
		return formatTypeExpr(fset, e.X, aliases) + "[" + strings.Join(parts, ", ") + "]"
	case *ast.ParenExpr:
		return "(" + formatTypeExpr(fset, e.X, aliases) + ")"
	default:
		var buf bytes.Buffer
		_ = printer.Fprint(&buf, fset, expr)
		return strings.TrimSpace(buf.String())
	}
}

func sortedMapKeys(m map[string]string) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sortedTypeKeys(m map[string]ExportedType) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
