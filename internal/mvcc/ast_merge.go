package mvcc

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
)

// Conflict codes returned in model.ASTMergeResult.ConflictCode.
const (
	ConflictSemanticOrder = "CONFLICT_SEMANTIC_ORDER"
	ConflictNonAdditive   = "CONFLICT_NON_ADDITIVE"
)

func rejectMerge(code, detail string) (model.ASTMergeResult, error) {
	return model.ASTMergeResult{
		Merged:       false,
		ConflictCode: code,
		Detail:       detail,
	}, nil
}

type parsedImport struct {
	alias string
	path  string
	raw   string
}

type parsedDecl struct {
	key     string
	kind    string // func | method | type | const | var
	name    string
	src     string
	hasIota bool
	hubKey  string
	fnDecl  *ast.FuncDecl
}

type parsedRouteStmt struct {
	route RouteKey
	src   string
}

func extractImportsMap(fset *token.FileSet, file *ast.File) map[string]parsedImport {
	out := make(map[string]parsedImport, len(file.Imports))
	for _, imp := range file.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		alias := ""
		if imp.Name != nil {
			alias = imp.Name.Name
		}
		out[p] = parsedImport{
			alias: alias,
			path:  p,
			raw:   renderNode(fset, imp),
		}
	}
	return out
}

func nodeContainsIdent(n ast.Node, target string) bool {
	found := false
	ast.Inspect(n, func(cur ast.Node) bool {
		if found || cur == nil {
			return false
		}
		if id, ok := cur.(*ast.Ident); ok && id.Name == target {
			found = true
			return false
		}
		return true
	})
	return found
}

func extractTopDecls(fset *token.FileSet, file *ast.File) (order []string, byKey map[string]parsedDecl) {
	byKey = make(map[string]parsedDecl)
	add := func(d parsedDecl) {
		if _, exists := byKey[d.key]; exists {
			return
		}
		order = append(order, d.key)
		byKey[d.key] = d
	}

	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			funcName := d.Name.Name
			kind := "func"
			keyName := funcName
			if d.Recv != nil && len(d.Recv.List) > 0 {
				kind = "method"
				keyName = receiverBaseName(d.Recv.List[0].Type) + "." + funcName
			}
			key := kind + ":" + keyName
			add(parsedDecl{
				key:    key,
				kind:   kind,
				name:   keyName,
				src:    renderNode(fset, d),
				hubKey: keyName,
				fnDecl: d,
			})

		case *ast.GenDecl:
			if d.Tok == token.IMPORT {
				continue
			}
			blockHasIota := false
			if d.Tok == token.CONST {
				for _, sp := range d.Specs {
					if vs, ok := sp.(*ast.ValueSpec); ok {
						for _, val := range vs.Values {
							if nodeContainsIdent(val, "iota") {
								blockHasIota = true
								break
							}
						}
					}
				}
			}
			for _, spec := range d.Specs {
				switch s := spec.(type) {
				case *ast.TypeSpec:
					single := &ast.GenDecl{Tok: token.TYPE, Specs: []ast.Spec{s}}
					add(parsedDecl{
						key:  "type:" + s.Name.Name,
						kind: "type",
						name: s.Name.Name,
						src:  renderNode(fset, single),
					})
				case *ast.ValueSpec:
					tok := d.Tok
					kind := "var"
					if tok == token.CONST {
						kind = "const"
					}
					specIota := blockHasIota && len(s.Values) == 0
					for _, val := range s.Values {
						if nodeContainsIdent(val, "iota") {
							specIota = true
							break
						}
					}
					if len(s.Names) == 1 {
						single := &ast.GenDecl{Tok: tok, Specs: []ast.Spec{s}}
						add(parsedDecl{
							key:     kind + ":" + s.Names[0].Name,
							kind:    kind,
							name:    s.Names[0].Name,
							src:     renderNode(fset, single),
							hasIota: specIota,
						})
					} else {
						names := make([]string, len(s.Names))
						for i, nm := range s.Names {
							names[i] = nm.Name
						}
						single := &ast.GenDecl{Tok: tok, Specs: []ast.Spec{s}}
						add(parsedDecl{
							key:     kind + ":" + strings.Join(names, ","),
							kind:    kind,
							name:    strings.Join(names, ","),
							src:     renderNode(fset, single),
							hasIota: specIota,
						})
					}
				}
			}
		}
	}
	return order, byKey
}

func isHubFunc(d parsedDecl, hubSet map[string]struct{}) bool {
	if hubSet == nil || d.fnDecl == nil {
		return false
	}
	if _, ok := hubSet[d.fnDecl.Name.Name]; ok {
		return true
	}
	if _, ok := hubSet[d.hubKey]; ok {
		return true
	}
	return false
}

func funcHeaderString(fset *token.FileSet, fn *ast.FuncDecl) string {
	hdr := &ast.FuncDecl{Recv: fn.Recv, Name: fn.Name, Type: fn.Type}
	return renderNode(fset, hdr)
}

func extractStmtStrings(fset *token.FileSet, fn *ast.FuncDecl) []string {
	if fn.Body == nil {
		return nil
	}
	out := make([]string, len(fn.Body.List))
	for i, st := range fn.Body.List {
		out[i] = renderNode(fset, st)
	}
	return out
}

func diffOrderedSubsequence(base, side []string) (addedIndices []int, ok bool) {
	bi := 0
	for si, s := range side {
		if bi < len(base) && s == base[bi] {
			bi++
			continue
		}
		addedIndices = append(addedIndices, si)
	}
	if bi != len(base) {
		return nil, false
	}
	return addedIndices, true
}

func methodsOverlap(a, b string) bool {
	return a == b || a == "ANY" || b == "ANY"
}

func splitRouteSegments(p string) []string {
	p = strings.TrimSpace(p)
	p = strings.TrimPrefix(p, "/")
	p = strings.TrimSuffix(p, "/")
	if p == "" {
		return nil
	}
	return strings.Split(p, "/")
}

func isWildcardSeg(seg string) bool {
	return strings.HasPrefix(seg, "*") || (strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "...}"))
}

func isParamSeg(seg string) bool {
	return strings.HasPrefix(seg, ":") || (strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}"))
}

// routesCollide returns (collides, isSemanticOrderConflict).
func routesCollide(a, b RouteKey) (bool, bool) {
	if !methodsOverlap(a.Method, b.Method) {
		return false, false
	}
	sa := splitRouteSegments(a.Path)
	sb := splitRouteSegments(b.Path)

	if a.Path == b.Path {
		return true, false
	}

	minLen := len(sa)
	if len(sb) < minLen {
		minLen = len(sb)
	}
	hasDynamic := false
	for i := 0; i < minLen; i++ {
		wa, wb := isWildcardSeg(sa[i]), isWildcardSeg(sb[i])
		if wa || wb {
			// A wildcard matches everything at or beneath this segment.
			return true, true
		}
		pa, pb := isParamSeg(sa[i]), isParamSeg(sb[i])
		if pa || pb {
			hasDynamic = true
			continue
		}
		if sa[i] != sb[i] {
			return false, false
		}
	}
	if len(sa) != len(sb) {
		return false, false
	}
	if hasDynamic {
		return true, true
	}
	return false, false
}

func parseAllRoutesFromFunc(fn *ast.FuncDecl) []RouteKey {
	if fn == nil || fn.Body == nil {
		return nil
	}
	var routes []RouteKey
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		rt, isRoute, isLit, _ := parseRouteCall(call)
		if isRoute && isLit {
			routes = append(routes, rt)
		}
		return true
	})
	return routes
}

func validateAddedHubStmt(fset *token.FileSet, stmt ast.Stmt) (parsedRouteStmt, string, string) {
	exprStmt, ok := stmt.(*ast.ExprStmt)
	if !ok {
		return parsedRouteStmt{}, ConflictSemanticOrder, "non-expression statement added inside hub function"
	}
	call, ok := exprStmt.X.(*ast.CallExpr)
	if !ok {
		return parsedRouteStmt{}, ConflictSemanticOrder, "non-call statement added inside hub function"
	}
	rt, isRoute, isLit, isMW := parseRouteCall(call)
	if isMW {
		return parsedRouteStmt{}, ConflictSemanticOrder, fmt.Sprintf("middleware call %q forbidden in AST auto-merge", renderNode(fset, call.Fun))
	}
	if !isRoute {
		return parsedRouteStmt{}, ConflictSemanticOrder, fmt.Sprintf("non-route call %q forbidden in hub function AST auto-merge", renderNode(fset, call.Fun))
	}
	if !isLit {
		return parsedRouteStmt{}, ConflictSemanticOrder, fmt.Sprintf("non-literal route path %q forbidden in AST auto-merge", renderNode(fset, call))
	}
	return parsedRouteStmt{route: rt, src: renderNode(fset, stmt)}, "", ""
}

func buildMergedHubFunc(fset *token.FileSet, baseFn *ast.FuncDecl, addedRoutes []parsedRouteStmt) string {
	hdr := funcHeaderString(fset, baseFn)
	baseStmts := extractStmtStrings(fset, baseFn)

	sort.Slice(addedRoutes, func(i, j int) bool {
		if addedRoutes[i].route.Path != addedRoutes[j].route.Path {
			return addedRoutes[i].route.Path < addedRoutes[j].route.Path
		}
		if addedRoutes[i].route.Method != addedRoutes[j].route.Method {
			return addedRoutes[i].route.Method < addedRoutes[j].route.Method
		}
		return addedRoutes[i].src < addedRoutes[j].src
	})

	insertAt := len(baseStmts)
	if baseFn.Body != nil && len(baseFn.Body.List) > 0 {
		if _, isRet := baseFn.Body.List[len(baseFn.Body.List)-1].(*ast.ReturnStmt); isRet {
			insertAt = len(baseStmts) - 1
		}
	}

	var b strings.Builder
	b.WriteString(hdr)
	b.WriteString(" {\n")
	for i := 0; i < insertAt; i++ {
		b.WriteString("\t")
		b.WriteString(baseStmts[i])
		b.WriteString("\n")
	}
	for _, rt := range addedRoutes {
		b.WriteString("\t")
		b.WriteString(rt.src)
		b.WriteString("\n")
	}
	for i := insertAt; i < len(baseStmts); i++ {
		b.WriteString("\t")
		b.WriteString(baseStmts[i])
		b.WriteString("\n")
	}
	b.WriteString("}")
	return b.String()
}

// ResolveASTMerge performs a strict deny-by-default whitelist 3-way AST merge for Go files.
// Only pure additive non-side-effect imports, standalone func/type (no init()), non-iota const,
// and literal-path leaf routes inside configured HubFuncs are allowed.
func ResolveASTMerge(in model.ASTMergeInput) (model.ASTMergeResult, error) {
	lang := strings.ToLower(strings.TrimSpace(in.Language))
	if lang == "" {
		switch strings.ToLower(filepath.Ext(in.RelPath)) {
		case ".go":
			lang = "go"
		case ".ts", ".tsx", ".js", ".jsx":
			lang = "ts"
		}
	}
	if lang != "go" {
		return rejectMerge(ConflictNonAdditive, fmt.Sprintf("AST merge whitelist only supports Go (got %q)", lang))
	}

	fset := token.NewFileSet()
	baseFile, err := parser.ParseFile(fset, in.RelPath, in.BaseContent, parser.ParseComments)
	if err != nil {
		return rejectMerge(ConflictNonAdditive, fmt.Sprintf("base parse error: %v", err))
	}
	oursFile, err := parser.ParseFile(fset, in.RelPath, in.OursContent, parser.ParseComments)
	if err != nil {
		return rejectMerge(ConflictNonAdditive, fmt.Sprintf("ours parse error: %v", err))
	}
	theirsFile, err := parser.ParseFile(fset, in.RelPath, in.TheirsContent, parser.ParseComments)
	if err != nil {
		return rejectMerge(ConflictNonAdditive, fmt.Sprintf("theirs parse error: %v", err))
	}

	if baseFile.Name.Name != oursFile.Name.Name || baseFile.Name.Name != theirsFile.Name.Name {
		return rejectMerge(ConflictNonAdditive, "package name mismatch across base/ours/theirs")
	}

	// 1. Merge imports (pure additive, no blank/dot imports).
	baseImps := extractImportsMap(fset, baseFile)
	oursImps := extractImportsMap(fset, oursFile)
	theirsImps := extractImportsMap(fset, theirsFile)

	mergedImps := make(map[string]parsedImport, len(baseImps))
	for p, imp := range baseImps {
		mergedImps[p] = imp
	}

	addedImpKeys := make(map[string]struct{})
	for sideName, sideImps := range map[string]map[string]parsedImport{"ours": oursImps, "theirs": theirsImps} {
		for p, baseImp := range baseImps {
			sImp, ok := sideImps[p]
			if !ok {
				return rejectMerge(ConflictNonAdditive, fmt.Sprintf("%s deleted import %q", sideName, p))
			}
			if sImp.alias != baseImp.alias {
				return rejectMerge(ConflictNonAdditive, fmt.Sprintf("%s modified import alias for %q", sideName, p))
			}
		}
		for p, sImp := range sideImps {
			if _, inBase := baseImps[p]; inBase {
				continue
			}
			if sImp.alias == "_" {
				return rejectMerge(ConflictSemanticOrder, fmt.Sprintf("side-effect blank import _ %q forbidden", p))
			}
			if sImp.alias == "." {
				return rejectMerge(ConflictSemanticOrder, fmt.Sprintf("dot import . %q forbidden", p))
			}
			if exist, already := mergedImps[p]; already {
				if exist.alias != sImp.alias {
					return rejectMerge(ConflictNonAdditive, fmt.Sprintf("conflicting import aliases for %q (%q vs %q)", p, exist.alias, sImp.alias))
				}
				continue
			}
			mergedImps[p] = sImp
			addedImpKeys[p] = struct{}{}
		}
	}

	// 2. Merge top-level declarations.
	baseOrder, baseDecls := extractTopDecls(fset, baseFile)
	_, oursDecls := extractTopDecls(fset, oursFile)
	_, theirsDecls := extractTopDecls(fset, theirsFile)

	hubSet := toSet(in.HubFuncs)
	mergedBaseSrc := make(map[string]string, len(baseDecls))
	var addedRoutesSummary []string

	for _, key := range baseOrder {
		bd := baseDecls[key]
		od, oOk := oursDecls[key]
		td, tOk := theirsDecls[key]
		if !oOk {
			return rejectMerge(ConflictNonAdditive, fmt.Sprintf("ours deleted existing declaration %s", key))
		}
		if !tOk {
			return rejectMerge(ConflictNonAdditive, fmt.Sprintf("theirs deleted existing declaration %s", key))
		}

		oChanged := od.src != bd.src
		tChanged := td.src != bd.src
		if !oChanged && !tChanged {
			mergedBaseSrc[key] = bd.src
			continue
		}

		if bd.kind == "func" && bd.name == "init" {
			return rejectMerge(ConflictSemanticOrder, "modifying init() is forbidden")
		}

		if !isHubFunc(bd, hubSet) {
			return rejectMerge(ConflictNonAdditive, fmt.Sprintf("non-additive modification of existing declaration %s", key))
		}

		// Hub function: require identical signature and pure additive literal-path leaf routes.
		baseHdr := funcHeaderString(fset, bd.fnDecl)
		if funcHeaderString(fset, od.fnDecl) != baseHdr || funcHeaderString(fset, td.fnDecl) != baseHdr {
			return rejectMerge(ConflictNonAdditive, fmt.Sprintf("signature change on hub function %s", key))
		}
		baseStmts := extractStmtStrings(fset, bd.fnDecl)
		oursStmts := extractStmtStrings(fset, od.fnDecl)
		theirsStmts := extractStmtStrings(fset, td.fnDecl)

		oAddedIdx, oOkSub := diffOrderedSubsequence(baseStmts, oursStmts)
		if !oOkSub {
			return rejectMerge(ConflictSemanticOrder, fmt.Sprintf("ours reordered or deleted base statements in hub function %s", key))
		}
		tAddedIdx, tOkSub := diffOrderedSubsequence(baseStmts, theirsStmts)
		if !tOkSub {
			return rejectMerge(ConflictSemanticOrder, fmt.Sprintf("theirs reordered or deleted base statements in hub function %s", key))
		}

		var addedRoutes []parsedRouteStmt
		seenStmt := make(map[string]struct{})
		for _, idx := range oAddedIdx {
			rt, code, detail := validateAddedHubStmt(fset, od.fnDecl.Body.List[idx])
			if code != "" {
				return rejectMerge(code, detail)
			}
			if _, dup := seenStmt[rt.src]; !dup {
				seenStmt[rt.src] = struct{}{}
				addedRoutes = append(addedRoutes, rt)
			}
		}
		for _, idx := range tAddedIdx {
			rt, code, detail := validateAddedHubStmt(fset, td.fnDecl.Body.List[idx])
			if code != "" {
				return rejectMerge(code, detail)
			}
			if _, dup := seenStmt[rt.src]; !dup {
				seenStmt[rt.src] = struct{}{}
				addedRoutes = append(addedRoutes, rt)
			}
		}

		// Check collisions across base routes + all added routes.
		allRoutes := parseAllRoutesFromFunc(bd.fnDecl)
		for _, ar := range addedRoutes {
			for _, exist := range allRoutes {
				if col, semOrder := routesCollide(exist, ar.route); col {
					if semOrder {
						return rejectMerge(ConflictSemanticOrder, fmt.Sprintf("radix route collision: %s %s vs %s %s", exist.Method, exist.Path, ar.route.Method, ar.route.Path))
					}
					return rejectMerge(ConflictNonAdditive, fmt.Sprintf("duplicate route: %s %s", ar.route.Method, ar.route.Path))
				}
			}
			allRoutes = append(allRoutes, ar.route)
			addedRoutesSummary = append(addedRoutesSummary, fmt.Sprintf("%s@%s:%s", key, ar.route.Method, ar.route.Path))
		}

		mergedBaseSrc[key] = buildMergedHubFunc(fset, bd.fnDecl, addedRoutes)
	}

	// Collect added top-level declarations from ours and theirs.
	addedDecls := make(map[string]parsedDecl)
	for _, side := range []struct {
		name  string
		decls map[string]parsedDecl
	}{
		{"ours", oursDecls},
		{"theirs", theirsDecls},
	} {
		// Deterministic iteration order.
		keys := make([]string, 0, len(side.decls))
		for k := range side.decls {
			if _, inBase := baseDecls[k]; !inBase {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)

		for _, k := range keys {
			d := side.decls[k]
			switch d.kind {
			case "func":
				if d.name == "init" {
					return rejectMerge(ConflictSemanticOrder, "adding init() is forbidden in AST auto-merge")
				}
			case "method", "type":
				// Allowed standalone additive declaration.
			case "const":
				if d.hasIota {
					return rejectMerge(ConflictSemanticOrder, fmt.Sprintf("iota const %s forbidden in AST auto-merge", k))
				}
			case "var":
				return rejectMerge(ConflictSemanticOrder, fmt.Sprintf("package-level var %s forbidden in AST auto-merge", k))
			default:
				return rejectMerge(ConflictNonAdditive, fmt.Sprintf("unsupported declaration kind %q (%s)", d.kind, k))
			}

			if exist, dup := addedDecls[k]; dup {
				if exist.src != d.src {
					return rejectMerge(ConflictNonAdditive, fmt.Sprintf("conflicting newly added declaration %s", k))
				}
				continue
			}
			addedDecls[k] = d
		}
	}

	// 3. Deterministically render merged Go source.
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "package %s\n\n", baseFile.Name.Name)

	if len(mergedImps) > 0 {
		impPaths := make([]string, 0, len(mergedImps))
		for p := range mergedImps {
			impPaths = append(impPaths, p)
		}
		sort.Strings(impPaths)
		if len(impPaths) == 1 {
			fmt.Fprintf(&buf, "import %s\n\n", mergedImps[impPaths[0]].raw)
		} else {
			buf.WriteString("import (\n")
			for _, p := range impPaths {
				fmt.Fprintf(&buf, "\t%s\n", mergedImps[p].raw)
			}
			buf.WriteString(")\n\n")
		}
	}

	for _, key := range baseOrder {
		buf.WriteString(mergedBaseSrc[key])
		buf.WriteString("\n\n")
	}

	addedDeclKeys := make([]string, 0, len(addedDecls))
	for k := range addedDecls {
		addedDeclKeys = append(addedDeclKeys, k)
	}
	sort.Strings(addedDeclKeys)
	for _, k := range addedDeclKeys {
		buf.WriteString(addedDecls[k].src)
		buf.WriteString("\n\n")
	}

	formatted, err := format.Source(buf.Bytes())
	if err != nil {
		return rejectMerge(ConflictNonAdditive, fmt.Sprintf("format merged go source: %v", err))
	}

	// 4. Verify merged Go code re-parses cleanly.
	verifyFset := token.NewFileSet()
	if _, err := parser.ParseFile(verifyFset, in.RelPath, formatted, parser.AllErrors); err != nil {
		return rejectMerge(ConflictNonAdditive, fmt.Sprintf("merged go re-parse failed: %v", err))
	}

	addedImpList := make([]string, 0, len(addedImpKeys))
	for p := range addedImpKeys {
		addedImpList = append(addedImpList, p)
	}
	sort.Strings(addedImpList)
	sort.Strings(addedRoutesSummary)

	recipe := struct {
		RelPath      string   `json:"rel_path"`
		Language     string   `json:"language"`
		AddedImports []string `json:"added_imports"`
		AddedDecls   []string `json:"added_decls"`
		AddedRoutes  []string `json:"added_routes"`
		MergedSHA256 string   `json:"merged_sha256"`
	}{
		RelPath:      NormalizeRelPath(in.RelPath),
		Language:     lang,
		AddedImports: addedImpList,
		AddedDecls:   addedDeclKeys,
		AddedRoutes:  addedRoutesSummary,
		MergedSHA256: crypto.SHA256Hex(formatted),
	}
	recipeHash, err := crypto.CanonicalSHA256(recipe)
	if err != nil {
		return model.ASTMergeResult{}, fmt.Errorf("compute recipe hash: %w", err)
	}

	return model.ASTMergeResult{
		MergedContent: formatted,
		RecipeHash:    recipeHash,
		Merged:        true,
	}, nil
}
