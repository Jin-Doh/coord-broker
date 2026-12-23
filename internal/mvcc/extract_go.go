package mvcc

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
)

// SymbolKind classifies extracted AST symbols.
type SymbolKind string

const (
	SymbolFunc     SymbolKind = "func"
	SymbolMethod   SymbolKind = "method"
	SymbolType     SymbolKind = "type"
	SymbolField    SymbolKind = "field"
	SymbolVar      SymbolKind = "var"
	SymbolConst    SymbolKind = "const"
	SymbolImports  SymbolKind = "imports"
	SymbolCallSite SymbolKind = "callsite"
	SymbolFile     SymbolKind = "file"
)

// RouteKey identifies an HTTP route registration inside a hub function.
type RouteKey struct {
	Method string `json:"method"`
	Path   string `json:"path"`
}

// SymbolInfo describes a single extracted AST symbol with canonical identity and hashes.
type SymbolInfo struct {
	ID       string     `json:"id"`
	Kind     SymbolKind `json:"kind"`
	Name     string     `json:"name"`
	Exported bool       `json:"exported"`
	SigHash  string     `json:"sig_hash"`
	BodyHash string     `json:"body_hash,omitempty"`
	Line     int        `json:"line,omitempty"`
	EndLine  int        `json:"end_line,omitempty"`
	Fallback bool       `json:"fallback,omitempty"`
	Detail   string     `json:"detail,omitempty"`
	Route    *RouteKey  `json:"route,omitempty"`
}

// NormalizeRelPath converts a relative file path to clean slash-separated form.
func NormalizeRelPath(rel string) string {
	rel = strings.TrimSpace(strings.ReplaceAll(rel, "\\", "/"))
	rel = strings.TrimPrefix(rel, "./")
	if rel == "" {
		return ""
	}
	cleaned := path.Clean(rel)
	if cleaned == "." {
		return ""
	}
	return cleaned
}

// FormatFileFallbackSymbol returns the conservative file-level symbol ID for parse failures.
func FormatFileFallbackSymbol(lang, relPath string) string {
	return fmt.Sprintf("%s:%s::file", lang, NormalizeRelPath(relPath))
}

func formatGoSymbol(relPath, suffix string) string {
	return fmt.Sprintf("go:%s::%s", NormalizeRelPath(relPath), suffix)
}

func renderNode(fset *token.FileSet, n ast.Node) string {
	if n == nil {
		return ""
	}
	var b strings.Builder
	_ = printer.Fprint(&b, fset, n)
	return strings.TrimSpace(b.String())
}

func receiverBaseName(expr ast.Expr) string {
	switch t := expr.(type) {
	case *ast.StarExpr:
		return receiverBaseName(t.X)
	case *ast.Ident:
		return t.Name
	case *ast.IndexExpr:
		return receiverBaseName(t.X)
	case *ast.IndexListExpr:
		return receiverBaseName(t.X)
	default:
		return ""
	}
}

func toSet(items []string) map[string]struct{} {
	if len(items) == 0 {
		return nil
	}
	s := make(map[string]struct{}, len(items))
	for _, it := range items {
		it = strings.TrimSpace(it)
		if it != "" {
			s[it] = struct{}{}
		}
	}
	return s
}

var leafRouteMethods = map[string]string{
	"GET":        "GET",
	"Get":        "GET",
	"POST":       "POST",
	"Post":       "POST",
	"PUT":        "PUT",
	"Put":        "PUT",
	"PATCH":      "PATCH",
	"Patch":      "PATCH",
	"DELETE":     "DELETE",
	"Delete":     "DELETE",
	"HEAD":       "HEAD",
	"Head":       "HEAD",
	"OPTIONS":    "OPTIONS",
	"Options":    "OPTIONS",
	"Handle":     "ANY",
	"HandleFunc": "ANY",
	"Any":        "ANY",
}

var middlewareMethods = map[string]struct{}{
	"Use":       {},
	"With":      {},
	"Group":     {},
	"Mount":     {},
	"Route":     {},
	"Subrouter": {},
}

func parseRouteCall(call *ast.CallExpr) (route RouteKey, isRoute bool, isLiteral bool, isMiddleware bool) {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel == nil {
		return RouteKey{}, false, false, false
	}
	name := sel.Sel.Name
	if _, mw := middlewareMethods[name]; mw {
		return RouteKey{}, false, false, true
	}
	method, ok := leafRouteMethods[name]
	if !ok {
		return RouteKey{}, false, false, false
	}
	if len(call.Args) == 0 {
		return RouteKey{}, true, false, false
	}
	lit, ok := call.Args[0].(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return RouteKey{}, true, false, false
	}
	rawPath, err := strconv.Unquote(lit.Value)
	if err != nil {
		return RouteKey{}, true, false, false
	}
	rawPath = strings.TrimSpace(rawPath)
	// Support Go 1.22+ ServeMux pattern syntax: "POST /v1/foo".
	if method == "ANY" {
		parts := strings.Fields(rawPath)
		if len(parts) == 2 {
			upper := strings.ToUpper(parts[0])
			switch upper {
			case "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS":
				method = upper
				rawPath = parts[1]
			}
		}
	}
	// Support echo/gin/chi Handle("POST", "/v1/foo", handler).
	if name == "Handle" && len(call.Args) >= 2 {
		if lit2, ok2 := call.Args[1].(*ast.BasicLit); ok2 && lit2.Kind == token.STRING {
			if p2, err2 := strconv.Unquote(lit2.Value); err2 == nil && strings.HasPrefix(p2, "/") {
				upper := strings.ToUpper(rawPath)
				switch upper {
				case "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS", "ANY":
					method = upper
					rawPath = strings.TrimSpace(p2)
				}
			}
		}
	}
	if rawPath == "" {
		return RouteKey{}, true, false, false
	}
	return RouteKey{Method: method, Path: rawPath}, true, true, false
}

// ExtractGoSymbols parses Go source and returns canonical symbol IDs, signature hashes,
// and hub-function @call:METHOD:PATH call-site symbols.
// On syntax errors it returns a conservative file-level fallback symbol and the parse error.
func ExtractGoSymbols(relPath string, src []byte, hubFuncs []string) ([]SymbolInfo, error) {
	rel := NormalizeRelPath(relPath)
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, rel, src, parser.ParseComments)
	if err != nil {
		fallback := SymbolInfo{
			ID:       FormatFileFallbackSymbol("go", rel),
			Kind:     SymbolFile,
			Name:     rel,
			SigHash:  crypto.SHA256Hex(src),
			Fallback: true,
			Detail:   err.Error(),
		}
		return []SymbolInfo{fallback}, err
	}

	hubSet := toSet(hubFuncs)
	var out []SymbolInfo

	if len(file.Imports) > 0 {
		imps := make([]string, 0, len(file.Imports))
		for _, imp := range file.Imports {
			imps = append(imps, renderNode(fset, imp))
		}
		sort.Strings(imps)
		first := file.Imports[0]
		last := file.Imports[len(file.Imports)-1]
		out = append(out, SymbolInfo{
			ID:       formatGoSymbol(rel, "imports"),
			Kind:     SymbolImports,
			Name:     "imports",
			SigHash:  crypto.SHA256Hex([]byte(strings.Join(imps, "\n"))),
			Line:     fset.Position(first.Pos()).Line,
			EndLine:  fset.Position(last.End()).Line,
		})
	}

	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			funcName := d.Name.Name
			var (
				symSuffix string
				kind      SymbolKind
				keyName   string
			)
			if d.Recv != nil && len(d.Recv.List) > 0 {
				recv := receiverBaseName(d.Recv.List[0].Type)
				keyName = recv + "." + funcName
				symSuffix = "method:" + keyName
				kind = SymbolMethod
			} else {
				keyName = funcName
				symSuffix = "func:" + keyName
				kind = SymbolFunc
			}
			sigDecl := &ast.FuncDecl{Recv: d.Recv, Name: d.Name, Type: d.Type}
			sigStr := renderNode(fset, sigDecl)
			var bodyStr string
			if d.Body != nil {
				bodyStr = renderNode(fset, d.Body)
			}
			id := formatGoSymbol(rel, symSuffix)
			out = append(out, SymbolInfo{
				ID:       id,
				Kind:     kind,
				Name:     keyName,
				Exported: ast.IsExported(funcName),
				SigHash:  crypto.SHA256Hex([]byte(sigStr)),
				BodyHash: crypto.SHA256Hex([]byte(bodyStr)),
				Line:     fset.Position(d.Pos()).Line,
				EndLine:  fset.Position(d.End()).Line,
			})

			isHub := false
			if hubSet != nil {
				if _, ok := hubSet[funcName]; ok {
					isHub = true
				} else if _, ok := hubSet[keyName]; ok {
					isHub = true
				}
			}
			if isHub && d.Body != nil {
				for _, stmt := range d.Body.List {
					exprStmt, ok := stmt.(*ast.ExprStmt)
					if !ok {
						continue
					}
					call, ok := exprStmt.X.(*ast.CallExpr)
					if !ok {
						continue
					}
					rt, isRoute, isLit, _ := parseRouteCall(call)
					if isRoute && isLit {
						rtCopy := rt
						callSuffix := fmt.Sprintf("%s@call:%s:%s", symSuffix, rt.Method, rt.Path)
						out = append(out, SymbolInfo{
							ID:      formatGoSymbol(rel, callSuffix),
							Kind:    SymbolCallSite,
							Name:    fmt.Sprintf("%s %s", rt.Method, rt.Path),
							SigHash: crypto.SHA256Hex([]byte(renderNode(fset, call))),
							Line:    fset.Position(call.Pos()).Line,
							EndLine: fset.Position(call.End()).Line,
							Route:   &rtCopy,
						})
					}
				}
			}

		case *ast.GenDecl:
			for _, spec := range d.Specs {
				switch s := spec.(type) {
				case *ast.TypeSpec:
					tname := s.Name.Name
					out = append(out, SymbolInfo{
						ID:       formatGoSymbol(rel, "type:"+tname),
						Kind:     SymbolType,
						Name:     tname,
						Exported: ast.IsExported(tname),
						SigHash:  crypto.SHA256Hex([]byte(renderNode(fset, s))),
						Line:     fset.Position(s.Pos()).Line,
						EndLine:  fset.Position(s.End()).Line,
					})
					switch st := s.Type.(type) {
					case *ast.StructType:
						if st.Fields == nil {
							continue
						}
						for _, f := range st.Fields.List {
							fSig := renderNode(fset, f)
							if len(f.Names) == 0 {
								embName := receiverBaseName(f.Type)
								if embName == "" {
									continue
								}
								out = append(out, SymbolInfo{
									ID:       formatGoSymbol(rel, "type:"+tname+"#"+embName),
									Kind:     SymbolField,
									Name:     tname + "#" + embName,
									Exported: ast.IsExported(tname) && ast.IsExported(embName),
									SigHash:  crypto.SHA256Hex([]byte(fSig)),
									Line:     fset.Position(f.Pos()).Line,
									EndLine:  fset.Position(f.End()).Line,
								})
								continue
							}
							for _, fn := range f.Names {
								var tagStr string
								if f.Tag != nil {
									tagStr = renderNode(fset, f.Tag)
								}
								out = append(out, SymbolInfo{
									ID:       formatGoSymbol(rel, "type:"+tname+"#"+fn.Name),
									Kind:     SymbolField,
									Name:     tname + "#" + fn.Name,
									Exported: ast.IsExported(tname) && ast.IsExported(fn.Name),
									SigHash:  crypto.SHA256Hex([]byte(fn.Name + " " + renderNode(fset, f.Type) + " " + tagStr)),
									Line:     fset.Position(fn.Pos()).Line,
									EndLine:  fset.Position(fn.End()).Line,
								})
							}
						}
					case *ast.InterfaceType:
						if st.Methods == nil {
							continue
						}
						for _, m := range st.Methods.List {
							if len(m.Names) == 0 {
								continue
							}
							for _, mn := range m.Names {
								out = append(out, SymbolInfo{
									ID:       formatGoSymbol(rel, "type:"+tname+"#"+mn.Name),
									Kind:     SymbolField,
									Name:     tname + "#" + mn.Name,
									Exported: ast.IsExported(tname) && ast.IsExported(mn.Name),
									SigHash:  crypto.SHA256Hex([]byte(mn.Name + " " + renderNode(fset, m.Type))),
									Line:     fset.Position(mn.Pos()).Line,
									EndLine:  fset.Position(mn.End()).Line,
								})
							}
						}
					}

				case *ast.ValueSpec:
					kind := SymbolVar
					prefix := "var:"
					if d.Tok == token.CONST {
						kind = SymbolConst
						prefix = "var:"
					}
					for idx, name := range s.Names {
						var valStr string
						if idx < len(s.Values) {
							valStr = renderNode(fset, s.Values[idx])
						}
						var typeStr string
						if s.Type != nil {
							typeStr = renderNode(fset, s.Type)
						}
						sig := fmt.Sprintf("%s %s %s = %s", d.Tok.String(), name.Name, typeStr, valStr)
						out = append(out, SymbolInfo{
							ID:       formatGoSymbol(rel, prefix+name.Name),
							Kind:     kind,
							Name:     name.Name,
							Exported: ast.IsExported(name.Name),
							SigHash:  crypto.SHA256Hex([]byte(strings.TrimSpace(sig))),
							Line:     fset.Position(name.Pos()).Line,
							EndLine:  fset.Position(s.End()).Line,
						})
					}
				}
			}
		}
	}

	return out, nil
}

// ExtractGoSignatures returns a map from canonical symbol ID to SymbolInfo.
func ExtractGoSignatures(relPath string, src []byte, hubFuncs []string) (map[string]SymbolInfo, error) {
	syms, err := ExtractGoSymbols(relPath, src, hubFuncs)
	m := make(map[string]SymbolInfo, len(syms))
	for _, s := range syms {
		m[s.ID] = s
	}
	return m, err
}

// ExtractGoImports returns unquoted import paths present in a Go source file.
func ExtractGoImports(src []byte) ([]string, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "", src, parser.ImportsOnly)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(file.Imports))
	for _, imp := range file.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		out = append(out, p)
	}
	sort.Strings(out)
	return out, nil
}

// ExtractGoRoutes parses a Go file and returns all literal-path leaf routes inside hubFuncs
// (or across all top-level functions if hubFuncs is empty).
func ExtractGoRoutes(relPath string, src []byte, hubFuncs []string) ([]RouteKey, error) {
	rel := NormalizeRelPath(relPath)
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, rel, src, 0)
	if err != nil {
		return nil, err
	}
	hubSet := toSet(hubFuncs)
	var routes []RouteKey
	for _, decl := range file.Decls {
		fd, ok := decl.(*ast.FuncDecl)
		if !ok || fd.Body == nil {
			continue
		}
		if hubSet != nil {
			keyName := fd.Name.Name
			if fd.Recv != nil && len(fd.Recv.List) > 0 {
				keyName = receiverBaseName(fd.Recv.List[0].Type) + "." + fd.Name.Name
			}
			_, ok1 := hubSet[fd.Name.Name]
			_, ok2 := hubSet[keyName]
			if !ok1 && !ok2 {
				continue
			}
		}
		ast.Inspect(fd.Body, func(n ast.Node) bool {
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
	}
	return routes, nil
}
