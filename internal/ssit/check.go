package ssit

import (
	"bytes"
	"context"
	"fmt"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/Jin-Doh/coord-broker/internal/mvcc"
)

// RouteKey identifies an HTTP route checked by Tier 0 semantic verification.
type RouteKey struct {
	Method string `json:"method"`
	Path   string `json:"path"`
}

// SandboxedRunFn executes optional Tier 1 package-scoped go vet in a caller-provided sandbox.
type SandboxedRunFn func(ctx context.Context, pkgPatterns []string, env []string) (exitCode int, stdout, stderr []byte, err error)

// SemanticFinding describes one Tier 0 or Tier 1 check finding on a folded shadow tree.
type SemanticFinding struct {
	Kind              string   `json:"kind"`     // duplicate_route | duplicate_migration_seq | symbol_sig_diff | go_vet
	Severity          string   `json:"severity"` // error | warning
	Path              string   `json:"path,omitempty"`
	Detail            string   `json:"detail"`
	AffectedImporters []string `json:"affected_importers,omitempty"`
	Route             *RouteKey `json:"route,omitempty"`
	MigrationSeq      string   `json:"migration_seq,omitempty"`
	SymbolID          string   `json:"symbol_id,omitempty"`
}

// SymbolSigDiff captures a modified or deleted exported Go symbol signature.
type SymbolSigDiff struct {
	RelPath           string   `json:"rel_path"`
	SymbolID          string   `json:"symbol_id"`
	OldSigHash        string   `json:"old_sig_hash"`
	NewSigHash        string   `json:"new_sig_hash,omitempty"`
	Kind              string   `json:"kind"` // modified | deleted
	AffectedImporters []string `json:"affected_importers,omitempty"`
}

// CheckOptions configures Tier 0 in-process semantic verification and optional Tier 1 go vet.
type CheckOptions struct {
	RepoRoot       string
	ShadowObjDir   string
	RealObjDir     string
	BaseTreeOID    string
	TargetTreeOID  string
	HubFuncs       []string
	MigrationDirs  []string
	ModulePath     string
	EnableTier1Vet bool
	RunFn          SandboxedRunFn
}

// CheckResult reports all Tier 0 and optional Tier 1 findings.
type CheckResult struct {
	Findings []SemanticFinding
	SigDiffs []SymbolSigDiff
}

// HasErrors reports whether any error-severity finding was detected.
func (r CheckResult) HasErrors() bool {
	for _, f := range r.Findings {
		if f.Severity == "error" {
			return true
		}
	}
	return false
}

var migrationSeqRe = regexp.MustCompile(`^(\d{3,})[_.-]`)

// RunSemanticChecks executes Tier 0 in-process semantic verification (duplicate routes,
// duplicate migration sequence numbers, Go symbol signature diffs with importer notifications)
// and optional Tier 1 package-scoped go vet via opts.RunFn.
func RunSemanticChecks(ctx context.Context, opts CheckOptions) (CheckResult, error) {
	var env []string
	if opts.ShadowObjDir != "" {
		env = append(env, "GIT_OBJECT_DIRECTORY="+opts.ShadowObjDir)
		if opts.RealObjDir != "" {
			env = append(env, "GIT_ALTERNATE_OBJECT_DIRECTORIES="+opts.RealObjDir)
		}
	}

	var res CheckResult

	// Enumerate all files in target tree.
	lsOut, stderr, _, err := runGitEnv(ctx, opts.RepoRoot, env, nil, "ls-tree", "-r", "-z", "--name-only", opts.TargetTreeOID)
	if err != nil {
		return res, fmt.Errorf("ls-tree target %s: %w (%s)", opts.TargetTreeOID, err, strings.TrimSpace(string(stderr)))
	}
	var allFiles []string
	for _, raw := range bytes.Split(lsOut, []byte{0}) {
		if p := normalizeRelPath(string(raw)); p != "" {
			allFiles = append(allFiles, p)
		}
	}
	sort.Strings(allFiles)

	// Enumerate changed files between base and target.
	changedSet := make(map[string]struct{})
	var changedFiles []string
	if opts.BaseTreeOID != "" && opts.BaseTreeOID != opts.TargetTreeOID {
		diffOut, _, _, err := runGitEnv(ctx, opts.RepoRoot, env, nil, "diff-tree", "-r", "-z", "--name-only", opts.BaseTreeOID, opts.TargetTreeOID)
		if err == nil {
			for _, raw := range bytes.Split(diffOut, []byte{0}) {
				if p := normalizeRelPath(string(raw)); p != "" {
					changedSet[p] = struct{}{}
					changedFiles = append(changedFiles, p)
				}
			}
			sort.Strings(changedFiles)
		}
	}

	// 1. Duplicate MigrationSeq check.
	migDirs := opts.MigrationDirs
	if len(migDirs) == 0 {
		migDirs = []string{"migrations", "db/migrations"}
	}
	seqSeen := make(map[string][]string) // dir|seq -> []paths
	for _, rel := range allFiles {
		dir := path.Dir(rel)
		inMigDir := false
		for _, md := range migDirs {
			nmd := normalizeRelPath(md)
			if dir == nmd || strings.HasPrefix(dir, nmd+"/") {
				inMigDir = true
				break
			}
		}
		if !inMigDir {
			continue
		}
		base := path.Base(rel)
		if m := migrationSeqRe.FindStringSubmatch(base); len(m) == 2 {
			key := dir + "|" + m[1]
			seqSeen[key] = append(seqSeen[key], rel)
		}
	}
	seqKeys := make([]string, 0, len(seqSeen))
	for k := range seqSeen {
		seqKeys = append(seqKeys, k)
	}
	sort.Strings(seqKeys)
	for _, k := range seqKeys {
		paths := seqSeen[k]
		if len(paths) < 2 {
			continue
		}
		parts := strings.SplitN(k, "|", 2)
		res.Findings = append(res.Findings, SemanticFinding{
			Kind:         "duplicate_migration_seq",
			Severity:     "error",
			Path:         paths[0],
			MigrationSeq: parts[1],
			Detail:       fmt.Sprintf("duplicate migration sequence %s in %s: %s", parts[1], parts[0], strings.Join(paths, ", ")),
		})
	}

	// Read Go imports across target tree once if we need importer resolution, and check duplicate routes.
	goFiles := make([]string, 0)
	for _, rel := range allFiles {
		if strings.ToLower(filepath.Ext(rel)) == ".go" {
			goFiles = append(goFiles, rel)
		}
	}

	// 2. Duplicate RouteKey{Method, Path} check across Go files (when HubFuncs configured or across changed files).
	routeOwners := make(map[RouteKey][]string)
	fileImports := make(map[string][]string)
	for _, rel := range goFiles {
		blob, err := readTreeBlob(ctx, opts.RepoRoot, env, opts.TargetTreeOID, rel)
		if err != nil {
			continue
		}
		if imps, err := mvcc.ExtractGoImports(blob); err == nil {
			fileImports[rel] = imps
		}
		routes, err := mvcc.ExtractGoRoutes(rel, blob, opts.HubFuncs)
		if err != nil {
			continue
		}
		for _, rt := range routes {
			key := RouteKey{Method: rt.Method, Path: rt.Path}
			routeOwners[key] = append(routeOwners[key], rel)
		}
	}
	routeKeys := make([]RouteKey, 0, len(routeOwners))
	for rk := range routeOwners {
		routeKeys = append(routeKeys, rk)
	}
	sort.Slice(routeKeys, func(i, j int) bool {
		if routeKeys[i].Path != routeKeys[j].Path {
			return routeKeys[i].Path < routeKeys[j].Path
		}
		return routeKeys[i].Method < routeKeys[j].Method
	})
	for _, rk := range routeKeys {
		owners := routeOwners[rk]
		if len(owners) < 2 {
			continue
		}
		rkCopy := rk
		res.Findings = append(res.Findings, SemanticFinding{
			Kind:     "duplicate_route",
			Severity: "error",
			Path:     owners[0],
			Route:    &rkCopy,
			Detail:   fmt.Sprintf("duplicate route %s %s across %s", rk.Method, rk.Path, strings.Join(owners, ", ")),
		})
	}

	// 3. Go SymbolSigDiff notification to importers.
	modPath := strings.TrimSpace(opts.ModulePath)
	if modPath == "" {
		if goMod, err := readTreeBlob(ctx, opts.RepoRoot, env, opts.TargetTreeOID, "go.mod"); err == nil {
			for _, line := range strings.Split(string(goMod), "\n") {
				line = strings.TrimSpace(line)
				if strings.HasPrefix(line, "module ") {
					modPath = strings.TrimSpace(strings.TrimPrefix(line, "module "))
					break
				}
			}
		}
	}

	for _, rel := range changedFiles {
		if strings.ToLower(filepath.Ext(rel)) != ".go" {
			continue
		}
		oldBlob, err := readTreeBlob(ctx, opts.RepoRoot, env, opts.BaseTreeOID, rel)
		if err != nil {
			// Newly added file: no prior exported signatures broken.
			continue
		}
		oldSigs, err := mvcc.ExtractGoSignatures(rel, oldBlob, opts.HubFuncs)
		if err != nil {
			continue
		}

		var newSigs map[string]mvcc.SymbolInfo
		newBlob, newErr := readTreeBlob(ctx, opts.RepoRoot, env, opts.TargetTreeOID, rel)
		if newErr == nil {
			newSigs, _ = mvcc.ExtractGoSignatures(rel, newBlob, opts.HubFuncs)
		}

		pkgDir := path.Dir(rel)
		importers := findImporters(pkgDir, modPath, rel, fileImports)

		oldIDs := make([]string, 0, len(oldSigs))
		for id := range oldSigs {
			oldIDs = append(oldIDs, id)
		}
		sort.Strings(oldIDs)

		for _, id := range oldIDs {
			oldSym := oldSigs[id]
			if !oldSym.Exported {
				continue
			}
			newSym, ok := newSigs[id]
			if !ok {
				diff := SymbolSigDiff{
					RelPath:           rel,
					SymbolID:          id,
					OldSigHash:        oldSym.SigHash,
					Kind:              "deleted",
					AffectedImporters: importers,
				}
				res.SigDiffs = append(res.SigDiffs, diff)
				res.Findings = append(res.Findings, SemanticFinding{
					Kind:              "symbol_sig_diff",
					Severity:          "warning",
					Path:              rel,
					SymbolID:          id,
					AffectedImporters: importers,
					Detail:            fmt.Sprintf("exported symbol %s deleted (importers: %d)", id, len(importers)),
				})
				continue
			}
			if newSym.SigHash != oldSym.SigHash {
				diff := SymbolSigDiff{
					RelPath:           rel,
					SymbolID:          id,
					OldSigHash:        oldSym.SigHash,
					NewSigHash:        newSym.SigHash,
					Kind:              "modified",
					AffectedImporters: importers,
				}
				res.SigDiffs = append(res.SigDiffs, diff)
				res.Findings = append(res.Findings, SemanticFinding{
					Kind:              "symbol_sig_diff",
					Severity:          "warning",
					Path:              rel,
					SymbolID:          id,
					AffectedImporters: importers,
					Detail:            fmt.Sprintf("exported symbol %s signature changed (importers: %d)", id, len(importers)),
				})
			}
		}
	}

	// 4. Optional Tier 1 package-scoped go vet via injectable sandboxed runner.
	if opts.EnableTier1Vet && opts.RunFn != nil && len(changedFiles) > 0 {
		pkgSet := make(map[string]struct{})
		for _, rel := range changedFiles {
			if strings.ToLower(filepath.Ext(rel)) != ".go" {
				continue
			}
			dir := path.Dir(rel)
			if dir == "." || dir == "" {
				pkgSet["."] = struct{}{}
			} else {
				pkgSet["./"+dir] = struct{}{}
			}
		}
		if len(pkgSet) > 0 {
			pkgs := make([]string, 0, len(pkgSet))
			for p := range pkgSet {
				pkgs = append(pkgs, p)
			}
			sort.Strings(pkgs)
			exitCode, stdout, stderr, err := opts.RunFn(ctx, pkgs, env)
			if err != nil || exitCode != 0 {
				detail := strings.TrimSpace(string(stderr))
				if detail == "" {
					detail = strings.TrimSpace(string(stdout))
				}
				if err != nil && detail == "" {
					detail = err.Error()
				}
				res.Findings = append(res.Findings, SemanticFinding{
					Kind:     "go_vet",
					Severity: "error",
					Detail:   fmt.Sprintf("go vet failed (exit %d) on %s: %s", exitCode, strings.Join(pkgs, ", "), detail),
				})
			}
		}
	}

	return res, nil
}

func findImporters(pkgDir, modPath, sourceRel string, fileImports map[string][]string) []string {
	var targetImport string
	if modPath != "" {
		if pkgDir == "." || pkgDir == "" {
			targetImport = modPath
		} else {
			targetImport = modPath + "/" + pkgDir
		}
	}
	suffix := "/" + pkgDir
	var importers []string
	for rel, imps := range fileImports {
		if rel == sourceRel || path.Dir(rel) == pkgDir {
			continue
		}
		matched := false
		for _, imp := range imps {
			if targetImport != "" && imp == targetImport {
				matched = true
				break
			}
			if targetImport == "" && pkgDir != "." && pkgDir != "" && (imp == pkgDir || strings.HasSuffix(imp, suffix)) {
				matched = true
				break
			}
		}
		if matched {
			importers = append(importers, rel)
		}
	}
	sort.Strings(importers)
	return importers
}
