package ssit

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Jin-Doh/coord-broker/internal/reconcile"
)

func gitMust(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=test",
		"GIT_AUTHOR_EMAIL=test@local",
		"GIT_COMMITTER_NAME=test",
		"GIT_COMMITTER_EMAIL=test@local",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s failed: %v\n%s", strings.Join(args, " "), err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func writeFile(t *testing.T, root, rel, content string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", full, err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", full, err)
	}
}

func listObjectFiles(t *testing.T, objDir string) int {
	t.Helper()
	count := 0
	_ = filepath.WalkDir(objDir, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			count++
		}
		return nil
	})
	return count
}

func setupTestRepo(t *testing.T) (repoRoot, baseSHA string) {
	t.Helper()
	repoRoot = t.TempDir()
	gitMust(t, repoRoot, "init", "-b", "main")
	writeFile(t, repoRoot, "go.mod", "module example.com/demo\n\ngo 1.24\n")
	writeFile(t, repoRoot, "api/routes.go", `package api

func RegisterRoutes(r Router) {
	r.Get("/v1/health", healthHandler)
}
`)
	writeFile(t, repoRoot, "pkg/svc/svc.go", `package svc

func Process(id string) string {
	return id
}
`)
	writeFile(t, repoRoot, "cmd/app/main.go", `package main

import "example.com/demo/pkg/svc"

func main() {
	_ = svc.Process("ok")
}
`)
	writeFile(t, repoRoot, "migrations/00001_init.sql", "CREATE TABLE t (id INT);\n")
	gitMust(t, repoRoot, "add", "-A")
	gitMust(t, repoRoot, "commit", "-m", "base")
	baseSHA = gitMust(t, repoRoot, "rev-parse", "HEAD")
	return repoRoot, baseSHA
}

func addWorktree(t *testing.T, repoRoot, branch, baseSHA string) string {
	t.Helper()
	wt := filepath.Join(t.TempDir(), branch)
	gitMust(t, repoRoot, "worktree", "add", "-b", branch, wt, baseSHA)
	return wt
}

func TestFolderZeroPollutionASTMergeAndQuarantine(t *testing.T) {
	repoRoot, baseSHA := setupTestRepo(t)
	wtA := addWorktree(t, repoRoot, "wt-a", baseSHA)
	wtB := addWorktree(t, repoRoot, "wt-b", baseSHA)
	wtBad := addWorktree(t, repoRoot, "wt-bad", baseSHA)
	wtC := addWorktree(t, repoRoot, "wt-c", baseSHA)

	// wtA & wtB both add disjoint leaf routes to api/routes.go (dirty, uncommitted!) -> AST merge!
	writeFile(t, wtA, "api/routes.go", `package api

func RegisterRoutes(r Router) {
	r.Get("/v1/health", healthHandler)
	r.Post("/v1/alpha", alphaHandler)
}
`)
	writeFile(t, wtB, "api/routes.go", `package api

func RegisterRoutes(r Router) {
	r.Get("/v1/health", healthHandler)
	r.Post("/v1/beta", betaHandler)
}
`)
	// wtBad adds forbidden middleware -> must be quarantined while wtC continues folding!
	writeFile(t, wtBad, "api/routes.go", `package api

func RegisterRoutes(r Router) {
	r.Get("/v1/health", healthHandler)
	r.Use(evilMiddleware)
}
`)
	// wtC adds an untracked new file cleanly.
	writeFile(t, wtC, "notes/release.txt", "ready\n")

	realObjDir := filepath.Join(repoRoot, ".git", "objects")
	beforeObjs := listObjectFiles(t, realObjDir)
	beforeRefs := gitMust(t, repoRoot, "show-ref")

	res, err := NewFolder().Fold(context.Background(), FoldOptions{
		RepoRoot: repoRoot,
		BaseOID:  baseSHA,
		Participants: []WorktreeParticipant{
			{ID: "wt-a", WorktreePath: wtA},
			{ID: "wt-b", WorktreePath: wtB},
			{ID: "wt-bad", WorktreePath: wtBad},
			{ID: "wt-c", WorktreePath: wtC},
		},
		HubFuncs: []string{"RegisterRoutes"},
		ASTMerge: true,
	})
	if err != nil {
		t.Fatalf("Fold failed: %v", err)
	}
	defer func() { _ = res.Cleanup() }()

	// Verify ZERO pollution on real repo objects and refs.
	if afterObjs := listObjectFiles(t, realObjDir); afterObjs != beforeObjs {
		t.Fatalf("real .git/objects polluted: before=%d after=%d", beforeObjs, afterObjs)
	}
	if afterRefs := gitMust(t, repoRoot, "show-ref"); afterRefs != beforeRefs {
		t.Fatalf("real git refs mutated:\nbefore:\n%s\nafter:\n%s", beforeRefs, afterRefs)
	}

	if got := strings.Join(res.Snapshot.Included, ","); got != "wt-a,wt-b,wt-c" {
		t.Fatalf("unexpected Included=%s Quarantined=%v Reasons=%v", got, res.Snapshot.Quarantined, res.QuarantineReasons)
	}
	if got := strings.Join(res.Snapshot.Quarantined, ","); got != "wt-bad" {
		t.Fatalf("expected wt-bad quarantined, got %v", res.Snapshot.Quarantined)
	}

	// Materialize delta into clean dstDir and verify AST-merged content + wtC untracked file.
	baseTree := gitMust(t, repoRoot, "rev-parse", baseSHA+"^{tree}")
	dstDir := t.TempDir()
	matRes, err := NewTreeMaterializer().Materialize(context.Background(), MaterializeOptions{
		RepoRoot:      repoRoot,
		ShadowObjDir:  res.Snapshot.ShadowObjDir,
		RealObjDir:    res.Snapshot.RealObjDir,
		BaseTreeOID:   baseTree,
		TargetTreeOID: res.Snapshot.FoldedTreeOID,
		DstDir:        dstDir,
	})
	if err != nil {
		t.Fatalf("Materialize failed: %v", err)
	}
	if len(matRes.WrittenPaths) < 2 {
		t.Fatalf("expected at least 2 materialized delta paths, got %v", matRes.WrittenPaths)
	}
	routesBytes, err := os.ReadFile(filepath.Join(dstDir, "api/routes.go"))
	if err != nil {
		t.Fatalf("read materialized routes.go: %v", err)
	}
	routesStr := string(routesBytes)
	if !strings.Contains(routesStr, "/v1/alpha") || !strings.Contains(routesStr, "/v1/beta") || strings.Contains(routesStr, "evilMiddleware") {
		t.Fatalf("unexpected merged routes.go:\n%s", routesStr)
	}
	if _, err := os.Stat(filepath.Join(dstDir, "notes/release.txt")); err != nil {
		t.Fatalf("expected wt-c untracked file materialized: %v", err)
	}

	// VerifyTreeCAS
	if err := VerifyTreeCAS(res.Snapshot.FoldedTreeOID, res.Snapshot.FoldedTreeOID); err != nil {
		t.Fatalf("VerifyTreeCAS should succeed on match: %v", err)
	}
	if err := VerifyTreeCAS("deadbeef", res.Snapshot.FoldedTreeOID); !errors.Is(err, ErrCASTreeMismatch) {
		t.Fatalf("expected ErrCASTreeMismatch, got %v", err)
	}
}

func TestFolderBudgetAndUnstableIndex(t *testing.T) {
	repoRoot, baseSHA := setupTestRepo(t)
	wtBig := addWorktree(t, repoRoot, "wt-big", baseSHA)

	// Exceed 5 MiB single file cap.
	bigData := bytes.Repeat([]byte("a"), MaxSingleFileBytes+1024)
	if err := os.WriteFile(filepath.Join(wtBig, "huge.bin"), bigData, 0o644); err != nil {
		t.Fatalf("write huge.bin: %v", err)
	}
	_, err := NewFolder().Fold(context.Background(), FoldOptions{
		RepoRoot: repoRoot,
		BaseOID:  baseSHA,
		Participants: []WorktreeParticipant{
			{ID: "wt-big", WorktreePath: wtBig},
		},
	})
	if !errors.Is(err, reconcile.ErrSnapshotBudgetExceeded) {
		t.Fatalf("expected ErrSnapshotBudgetExceeded, got %v", err)
	}

	// Corrupt DIRC index checksum -> ErrSnapshotUnstable.
	wtCorrupt := addWorktree(t, repoRoot, "wt-corrupt", baseSHA)
	idxPath := gitMust(t, wtCorrupt, "rev-parse", "--git-path", "index")
	if !filepath.IsAbs(idxPath) {
		idxPath = filepath.Join(wtCorrupt, idxPath)
	}
	idxData, err := os.ReadFile(idxPath)
	if err != nil {
		t.Fatalf("read index: %v", err)
	}
	idxData[len(idxData)-1] ^= 0xff
	if err := os.WriteFile(idxPath, idxData, 0o600); err != nil {
		t.Fatalf("corrupt index: %v", err)
	}
	_, err = NewFolder().Fold(context.Background(), FoldOptions{
		RepoRoot: repoRoot,
		BaseOID:  baseSHA,
		Participants: []WorktreeParticipant{
			{ID: "wt-corrupt", WorktreePath: wtCorrupt},
		},
	})
	if !errors.Is(err, reconcile.ErrSnapshotUnstable) {
		t.Fatalf("expected ErrSnapshotUnstable, got %v", err)
	}
}

func TestMaterializerRejectsSymlinkEscapeAndONoFollow(t *testing.T) {
	repoRoot, baseSHA := setupTestRepo(t)
	baseTree := gitMust(t, repoRoot, "rev-parse", baseSHA+"^{tree}")

	// Add an escaping 120000 symlink blob in a branch.
	wtEsc := addWorktree(t, repoRoot, "wt-esc", baseSHA)
	if err := os.Symlink("../../etc/passwd", filepath.Join(wtEsc, "escape")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	gitMust(t, wtEsc, "add", "escape")
	gitMust(t, wtEsc, "commit", "-m", "escape symlink")
	escTree := gitMust(t, wtEsc, "rev-parse", "HEAD^{tree}")

	dstDir := t.TempDir()
	if _, err := NewTreeMaterializer().Materialize(context.Background(), MaterializeOptions{
		RepoRoot:      repoRoot,
		BaseTreeOID:   baseTree,
		TargetTreeOID: escTree,
		DstDir:        dstDir,
	}); !errors.Is(err, ErrSymlinkEscape) {
		t.Fatalf("expected ErrSymlinkEscape for escaping 120000 blob, got %v", err)
	}

	// Pre-existing symlink at destination MUST be rejected via O_NOFOLLOW.
	wtFile := addWorktree(t, repoRoot, "wt-file", baseSHA)
	writeFile(t, wtFile, "victim.txt", "overwrite")
	gitMust(t, wtFile, "add", "victim.txt")
	gitMust(t, wtFile, "commit", "-m", "add victim")
	fileTree := gitMust(t, wtFile, "rev-parse", "HEAD^{tree}")

	outside := filepath.Join(t.TempDir(), "outside.txt")
	_ = os.WriteFile(outside, []byte("secret"), 0o600)
	dstDir2 := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(dstDir2, "victim.txt")); err != nil {
		t.Fatalf("create dst symlink: %v", err)
	}
	if _, err := NewTreeMaterializer().Materialize(context.Background(), MaterializeOptions{
		RepoRoot:      repoRoot,
		BaseTreeOID:   baseTree,
		TargetTreeOID: fileTree,
		DstDir:        dstDir2,
	}); !errors.Is(err, ErrSymlinkEscape) {
		t.Fatalf("expected ErrSymlinkEscape on O_NOFOLLOW destination symlink, got %v", err)
	}
}

func TestTier0SemanticChecksAndTier1Vet(t *testing.T) {
	repoRoot, baseSHA := setupTestRepo(t)
	wt := addWorktree(t, repoRoot, "wt-sem", baseSHA)

	// Duplicate migration sequence 00001, duplicate route GET /v1/health, and exported sig change in pkg/svc.
	writeFile(t, wt, "migrations/00001_dup.sql", "CREATE TABLE u (id INT);\n")
	writeFile(t, wt, "api/routes2.go", `package api

func RegisterRoutes(r Router) {
	r.Get("/v1/health", otherHandler)
}
`)
	writeFile(t, wt, "pkg/svc/svc.go", `package svc

func Process(id int) string {
	return ""
}
`)

	res, err := NewFolder().Fold(context.Background(), FoldOptions{
		RepoRoot: repoRoot,
		BaseOID:  baseSHA,
		Participants: []WorktreeParticipant{
			{ID: "wt-sem", WorktreePath: wt},
		},
		HubFuncs: []string{"RegisterRoutes"},
	})
	if err != nil {
		t.Fatalf("Fold failed: %v", err)
	}
	defer func() { _ = res.Cleanup() }()

	baseTree := gitMust(t, repoRoot, "rev-parse", baseSHA+"^{tree}")
	vetCalled := false
	chk, err := RunSemanticChecks(context.Background(), CheckOptions{
		RepoRoot:       repoRoot,
		ShadowObjDir:   res.Snapshot.ShadowObjDir,
		RealObjDir:     res.Snapshot.RealObjDir,
		BaseTreeOID:    baseTree,
		TargetTreeOID:  res.Snapshot.FoldedTreeOID,
		HubFuncs:       []string{"RegisterRoutes"},
		EnableTier1Vet: true,
		RunFn: func(ctx context.Context, pkgPatterns []string, env []string) (int, []byte, []byte, error) {
			vetCalled = true
			return 1, nil, []byte("vet failure"), nil
		},
	})
	if err != nil {
		t.Fatalf("RunSemanticChecks failed: %v", err)
	}
	if !vetCalled {
		t.Fatal("expected Tier 1 RunFn to be called")
	}

	kinds := make(map[string]bool)
	for _, f := range chk.Findings {
		kinds[f.Kind] = true
	}
	for _, want := range []string{"duplicate_route", "duplicate_migration_seq", "symbol_sig_diff", "go_vet"} {
		if !kinds[want] {
			t.Errorf("missing finding kind %q; got findings=%+v", want, chk.Findings)
		}
	}

	if len(chk.SigDiffs) != 1 || len(chk.SigDiffs[0].AffectedImporters) != 1 || chk.SigDiffs[0].AffectedImporters[0] != "cmd/app/main.go" {
		t.Fatalf("expected importer notification for cmd/app/main.go, got %+v", chk.SigDiffs)
	}
}
