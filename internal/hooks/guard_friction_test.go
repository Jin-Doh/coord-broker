package hooks

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
)

func initFrictionTestRepo(t *testing.T, files map[string]string) (repoDir, repoRoot, wtPath string) {
	t.Helper()
	repoDir = t.TempDir()
	runGit := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@local",
			"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@local",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v (%s)", args, err, string(out))
		}
	}
	runGit(repoDir, "init", "-b", "main")
	for rel, content := range files {
		full := filepath.Join(repoDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	runGit(repoDir, "add", ".")
	runGit(repoDir, "commit", "-m", "init")

	var ok bool
	repoRoot, wtPath, _, _, _, ok = reconcile.ResolveGitInfo(context.Background(), repoDir)
	if !ok {
		t.Fatal("ResolveGitInfo failed")
	}
	return repoDir, repoRoot, wtPath
}

func TestAdvisoryOnlyGeneratedFilesCrossWorktreeVsSameWorktree(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	repo, repoRoot, mainWT := initFrictionTestRepo(t, map[string]string{
		"contracts/openapi.json":      `{"openapi":"3.1.0"}` + "\n",
		"web/src/api/schema.d.ts":     "export type A = string;\n",
		"api/v1/service.pb.go":        "package v1\n",
		"internal/gen/types.gen.go":   "package gen\n",
		"web/src/client.generated.ts": "export const x = 1;\n",
		"web/src/ui.generated.tsx":    "export const UI = () => null;\n",
		"docs/swagger.json":           "{}\n",
		"spec/openapi.yaml":           "openapi: 3.1.0\n",
		"spec/openapi.yml":            "openapi: 3.1.0\n",
		"internal/service.go":         "package internal\n",
		"deploy/openapi.json":         "{}\n",
	})

	// Create a real second git worktree to verify live worktree overlap as well as claimed/touched.
	otherWT := filepath.Join(t.TempDir(), "wt-other")
	cmd := exec.Command("git", "-C", repo, "worktree", "add", "-b", "feat/other", otherWT, "main")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git worktree add failed: %v (%s)", err, string(out))
	}
	if err := os.WriteFile(filepath.Join(otherWT, "contracts/openapi.json"), []byte(`{"openapi":"3.1.0","info":{"version":"2"}}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Register self in mainWT and sibling in otherWT.
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "self-main",
		RepoRoot:     repoRoot,
		WorktreePath: mainWT,
		Branch:       "main",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sib-other-wt",
		RepoRoot:     repoRoot,
		WorktreePath: otherWT,
		Branch:       "feat/other",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{
			"contracts/openapi.json",
			"web/src/api/schema.d.ts",
			"api/v1/service.pb.go",
			"internal/gen/types.gen.go",
			"web/src/client.generated.ts",
			"web/src/ui.generated.tsx",
			"docs/swagger.json",
			"spec/openapi.yaml",
			"spec/openapi.yml",
			"internal/service.go",
			"deploy/openapi.json",
		},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Cross-worktree generated files -> Allowed=true with Advisory populated!
	genFiles := []string{
		"contracts/openapi.json",
		"web/src/api/schema.d.ts",
		"api/v1/service.pb.go",
		"internal/gen/types.gen.go",
		"web/src/client.generated.ts",
		"web/src/ui.generated.tsx",
		"docs/swagger.json",
		"spec/openapi.yaml",
		"spec/openapi.yml",
	}
	commitRes, err := checkFilesAgainstSiblings(ctx, st, repoRoot, mainWT, "self-main", "commit", genFiles)
	if err != nil {
		t.Fatal(err)
	}
	if !commitRes.Allowed || len(commitRes.Blocked) != 0 {
		t.Fatalf("expected cross-worktree generated files allowed, got %+v", commitRes)
	}
	if len(commitRes.Advisory) != 1 || commitRes.Advisory[0].OtherSessionID != "sib-other-wt" || len(commitRes.Advisory[0].OverlapPaths) != len(genFiles) {
		t.Fatalf("expected 1 advisory conflict covering all %d generated files, got %+v", len(genFiles), commitRes.Advisory)
	}

	editRes, err := CheckEditGuard(ctx, st, filepath.Join(repo, "contracts/openapi.json"), repo, "self-main")
	if err != nil {
		t.Fatal(err)
	}
	if !editRes.Allowed || len(editRes.Blocked) != 0 || len(editRes.Advisory) != 1 {
		t.Fatalf("expected cross-worktree CheckEditGuard on openapi.json allowed with advisory, got %+v", editRes)
	}

	// 2. Cross-worktree non-generated file -> hard blocked.
	hardRes, err := checkFilesAgainstSiblings(ctx, st, repoRoot, mainWT, "self-main", "commit", []string{"contracts/openapi.json", "internal/service.go"})
	if err != nil {
		t.Fatal(err)
	}
	if hardRes.Allowed || len(hardRes.Blocked) != 1 || len(hardRes.Advisory) != 0 {
		t.Fatalf("expected mixed generated+code commit hard-blocked without advisory downgrade, got %+v", hardRes)
	}
	if len(hardRes.Blocked[0].OverlapPaths) != 1 || hardRes.Blocked[0].OverlapPaths[0] != "internal/service.go" {
		t.Fatalf("expected hard block specifically on internal/service.go, got %+v", hardRes.Blocked[0])
	}

	// 3. Serial merge train path (deploy/openapi.json) MUST NOT downgrade to advisory even though basename is openapi.json.
	trainRes, err := checkFilesAgainstSiblings(ctx, st, repoRoot, mainWT, "self-main", "commit", []string{"deploy/openapi.json"})
	if err != nil {
		t.Fatal(err)
	}
	if trainRes.Allowed || len(trainRes.Blocked) == 0 {
		t.Fatalf("expected deploy/openapi.json (serial merge train) hard-blocked, got %+v", trainRes)
	}

	// 4. Advisory in claimed + hard conflict in live worktree MUST still hard-block (must not skip worktree check).
	if err := os.WriteFile(filepath.Join(otherWT, "internal/service.go"), []byte("package internal // wt edit\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sib-other-wt",
		RepoRoot:     repoRoot,
		WorktreePath: otherWT,
		Branch:       "feat/other",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"contracts/openapi.json"}, // only advisory in claims; hard file only in live worktree!
	}); err != nil {
		t.Fatal(err)
	}
	wtMixRes, err := checkFilesAgainstSiblings(ctx, st, repoRoot, mainWT, "self-main", "commit", []string{"contracts/openapi.json", "internal/service.go"})
	if err != nil {
		t.Fatal(err)
	}
	if wtMixRes.Allowed || len(wtMixRes.Blocked) != 1 || wtMixRes.Blocked[0].Source != "worktree" {
		t.Fatalf("expected live worktree hard conflict caught even after advisory claim match, got %+v", wtMixRes)
	}

	// 5. Same-worktree overlap on contracts/openapi.json MUST remain hard-blocked.
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sib-same-wt",
		RepoRoot:     repoRoot,
		WorktreePath: mainWT,
		Branch:       "main",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"contracts/openapi.json"},
	}); err != nil {
		t.Fatal(err)
	}
	sameWTRes, err := checkFilesAgainstSiblings(ctx, st, repoRoot, mainWT, "self-main", "commit", []string{"contracts/openapi.json"})
	if err != nil {
		t.Fatal(err)
	}
	if sameWTRes.Allowed || len(sameWTRes.Blocked) != 1 || sameWTRes.Blocked[0].OtherSessionID != "sib-same-wt" {
		t.Fatalf("expected same-worktree openapi.json overlap hard-blocked, got %+v", sameWTRes)
	}
	sameEditRes, err := CheckEditGuard(ctx, st, filepath.Join(repo, "contracts/openapi.json"), repo, "self-main")
	if err != nil {
		t.Fatal(err)
	}
	if sameEditRes.Allowed || len(sameEditRes.Blocked) != 1 || sameEditRes.Blocked[0].OtherSessionID != "sib-same-wt" {
		t.Fatalf("expected same-worktree CheckEditGuard hard-blocked, got %+v", sameEditRes)
	}
}

func TestRepoPolicyConfigAdvisoryAndSecretGuardIgnorePaths(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	policyJSON := `{
		"advisory_only_paths": [
			"docs/api-snapshot.md",
			"generated/clients/**",
			"web/src/rpc/*.mock.ts",
			"*.lock.json"
		],
		"secret_guard_ignore_paths": [
			"testdata/fixtures/**",
			"docs/examples/fake-key.txt"
		]
	}`
	repo, repoRoot, mainWT := initFrictionTestRepo(t, map[string]string{
		".coord-policy.json":           policyJSON,
		"docs/api-snapshot.md":         "snapshot\n",
		"generated/clients/v1/user.ts": "export {}\n",
		"web/src/rpc/chat.mock.ts":     "export {}\n",
		"pkg/deps.lock.json":           "{}\n",
		"pkg/real.go":                  "package pkg\n",
	})

	cfg := LoadRepoPolicyConfig(repoRoot)
	if len(cfg.AdvisoryOnlyPaths) != 4 {
		t.Fatalf("expected 4 AdvisoryOnlyPaths, got %+v", cfg.AdvisoryOnlyPaths)
	}
	ignorePaths := RepoSecretGuardIgnorePaths(repoRoot)
	if len(ignorePaths) != 2 || ignorePaths[0] != "testdata/fixtures/**" || ignorePaths[1] != "docs/examples/fake-key.txt" {
		t.Fatalf("unexpected SecretGuardIgnorePaths: %+v", ignorePaths)
	}

	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "self-pol",
		RepoRoot:     repoRoot,
		WorktreePath: mainWT,
		Branch:       "main",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sib-pol",
		RepoRoot:     repoRoot,
		WorktreePath: filepath.Join(t.TempDir(), "other-wt"),
		Branch:       "feat/other",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{
			"docs/api-snapshot.md",
			"generated/clients/v1/user.ts",
			"web/src/rpc/chat.mock.ts",
			"pkg/deps.lock.json",
			"pkg/real.go",
		},
	}); err != nil {
		t.Fatal(err)
	}

	customAdvisory := []string{
		"docs/api-snapshot.md",
		"generated/clients/v1/user.ts",
		"web/src/rpc/chat.mock.ts",
		"pkg/deps.lock.json",
	}
	res, err := checkFilesAgainstSiblings(ctx, st, repoRoot, mainWT, "self-pol", "commit", customAdvisory)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Allowed || len(res.Blocked) != 0 || len(res.Advisory) != 1 || len(res.Advisory[0].OverlapPaths) != 4 {
		t.Fatalf("expected custom advisory_only_paths allowed with 4 advisory paths, got %+v", res)
	}

	// Non-matching file in same repo MUST still hard-block.
	hardRes, err := CheckEditGuard(ctx, st, filepath.Join(repo, "pkg/real.go"), repo, "self-pol")
	if err != nil {
		t.Fatal(err)
	}
	if hardRes.Allowed || len(hardRes.Blocked) != 1 {
		t.Fatalf("expected pkg/real.go hard-blocked, got %+v", hardRes)
	}
}

func TestConfirmedSubagentSiblingSkippedInGuard(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	repo, repoRoot, mainWT := initFrictionTestRepo(t, map[string]string{
		"internal/app.go":   "package internal\n",
		"internal/other.go": "package internal\n",
	})

	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "self-root",
		RepoRoot:     repoRoot,
		WorktreePath: mainWT,
		Branch:       "main",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Subagent owned by another parent session claiming internal/app.go -> MUST be skipped.
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:            "sub-of-other",
		ParentConversationID: "other-root-parent",
		RepoRoot:             repoRoot,
		WorktreePath:         filepath.Join(t.TempDir(), "other-wt"),
		Branch:               "feat/other",
		Status:               model.StatusImplementing,
		ClaimedPaths:         []string{"internal/app.go"},
	}); err != nil {
		t.Fatal(err)
	}

	// 2. Subagent owned by self claiming internal/app.go -> MUST also be skipped.
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:            "sub-of-self",
		ParentConversationID: "self-root",
		RepoRoot:             repoRoot,
		WorktreePath:         filepath.Join(t.TempDir(), "self-sub-wt"),
		Branch:               "main",
		Status:               model.StatusImplementing,
		ClaimedPaths:         []string{"internal/app.go"},
	}); err != nil {
		t.Fatal(err)
	}

	editRes, err := CheckEditGuard(ctx, st, filepath.Join(repo, "internal/app.go"), repo, "self-root")
	if err != nil {
		t.Fatal(err)
	}
	if !editRes.Allowed || len(editRes.Blocked) != 0 {
		t.Fatalf("expected confirmed subagent siblings skipped in CheckEditGuard, got %+v", editRes)
	}

	commitRes, err := checkFilesAgainstSiblings(ctx, st, repoRoot, mainWT, "self-root", "commit", []string{"internal/app.go"})
	if err != nil {
		t.Fatal(err)
	}
	if !commitRes.Allowed || len(commitRes.Blocked) != 0 {
		t.Fatalf("expected confirmed subagent siblings skipped in checkFilesAgainstSiblings, got %+v", commitRes)
	}

	// 3. Regular top-level sibling (ParentConversationID == "") MUST still block!
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "top-level-sib",
		RepoRoot:     repoRoot,
		WorktreePath: filepath.Join(t.TempDir(), "top-wt"),
		Branch:       "feat/top",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"internal/other.go"},
	}); err != nil {
		t.Fatal(err)
	}
	blockedRes, err := checkFilesAgainstSiblings(ctx, st, repoRoot, mainWT, "self-root", "commit", []string{"internal/other.go"})
	if err != nil {
		t.Fatal(err)
	}
	if blockedRes.Allowed || len(blockedRes.Blocked) != 1 || blockedRes.Blocked[0].OtherSessionID != "top-level-sib" {
		t.Fatalf("expected top-level sibling to still block, got %+v", blockedRes)
	}
}

func TestSQLiteReadOnlyModeAndSafePragmaGuard(t *testing.T) {
	cwd := t.TempDir()

	allowed := []string{
		`sqlite3 -readonly -line broker.db "PRAGMA table_info(sessions)"`,
		`sqlite3 -readonly -column broker.db "PRAGMA table_xinfo('sessions')"`,
		`sqlite3 -readonly -json broker.db "PRAGMA index_list(sessions)"`,
		`sqlite3 -readonly -header -table broker.db "PRAGMA index_info(idx_sessions_repo)"`,
		`sqlite3 -readonly broker.db "PRAGMA foreign_key_list(session_goals)"`,
		`sqlite3 -readonly broker.db "PRAGMA database_list"`,
		`sqlite3 -readonly broker.db "PRAGMA user_version;"`,
		`sqlite3 -line -readonly broker.db "PRAGMA main.table_info(sessions)"`,
		`sqlite3 "file:/tmp/broker.db?mode=ro" -line "PRAGMA table_info(sessions)"`,
		`sqlite3 "file:/tmp/broker.db?mode=ro&immutable=1" "PRAGMA table_info(sessions)"`,
		`sqlite3 -readonly -line broker.db "SELECT COUNT(*) FROM sessions"`,
		`sqlite3 -line broker.db "SELECT COUNT(*) FROM sessions"`,
		`sqlite3 -readonly -separator '|' -nullvalue NULL broker.db "SELECT edited_at FROM sessions"`,
		`sqlite3 -readonly -lookaside 100 10 broker.db "PRAGMA table_info(sessions)"`,
		`sqlite3 -readonly -pagecache 1024 10 broker.db "SELECT 1"`,
	}
	for _, cmd := range allowed {
		m := InspectCommandGate(cmd, cwd)
		if m.IsOperatorOnlyCLI {
			t.Fatalf("expected safe read-only sqlite3 command ALLOWED: %q (got %+v)", cmd, m)
		}
	}

	blocked := []string{
		// Missing -readonly / mode=ro for PRAGMA
		`sqlite3 broker.db "PRAGMA table_info(sessions)"`,
		`sqlite3 -line broker.db "PRAGMA table_info(sessions)"`,
		`sqlite3 broker.db "PRAGMA table_info(sessions)" -readonly`,
		// Mutating PRAGMAs even with -readonly
		`sqlite3 -readonly broker.db "PRAGMA journal_mode=DELETE"`,
		`sqlite3 -readonly broker.db "PRAGMA user_version = 99"`,
		`sqlite3 -readonly broker.db "PRAGMA user_version(99)"`,
		`sqlite3 -readonly broker.db "PRAGMA wal_checkpoint(TRUNCATE)"`,
		`sqlite3 -readonly broker.db "PRAGMA synchronous=OFF"`,
		// Chained write statements with safe PRAGMA
		`sqlite3 -readonly broker.db "PRAGMA table_info(sessions); DELETE FROM sessions"`,
		`sqlite3 -readonly broker.db "PRAGMA table_info(sessions); UPDATE sessions SET status='done'"`,
		`sqlite3 -readonly broker.db "PRAGMA table_info(sessions); PRAGMA journal_mode=DELETE"`,
		`sqlite3 -readonly broker.db "PRAGMA table_info(sessions)" "DELETE FROM sessions"`,
		// Unsafe flags / dot commands / ATTACH
		`sqlite3 -readonly -cmd ".open /tmp/broker.db" broker.db "PRAGMA table_info(sessions)"`,
		`sqlite3 -readonly -output /tmp/dump.txt broker.db "SELECT 1"`,
		`sqlite3 -readonly -interactive broker.db "SELECT 1"`,
		`sqlite3 -readonly broker.db ".open /tmp/broker.db" "PRAGMA table_info(sessions)"`,
		`sqlite3 -readonly :memory: "ATTACH DATABASE '/tmp/broker.db' AS b; PRAGMA table_info(sessions)"`,
		`sqlite3 -readonly broker.db "VACUUM"`,
		// Sec P0-3: bare -readonly / mode=ro without explicit safe query, stdin redirect, non-literal pipe, unresolved query
		`sqlite3 -readonly broker.db`,
		`sqlite3 "file:/tmp/broker.db?mode=ro"`,
		`sqlite3 -readonly broker.db < /tmp/evil.sql`,
		`sqlite3 -readonly broker.db "SELECT 1" < /tmp/evil.sql`,
		`cat /tmp/evil.sql | sqlite3 -readonly broker.db`,
		`sqlite3 -readonly broker.db "$(cat /tmp/evil.sql)"`,
		`sqlite3 -readonly broker.db "SELECT $(cat /tmp/evil.sql)"`,
		`sqlite3 -readonly broker.db "$UNSET_SQL"`,
		// Sec P0-3: SQLite CLI file-writing / shell functions inside SELECT
		`sqlite3 -readonly broker.db "SELECT writefile('/tmp/pwn', 'x')"`,
		`sqlite3 -readonly broker.db "SELECT writefile ('/tmp/pwn', 'x')"`,
		`sqlite3 -readonly broker.db "SELECT writefile/*c*/('/tmp/pwn', 'x')"`,
		`sqlite3 -readonly broker.db "SELECT edit('x', 'sh -c id')"`,
		`sqlite3 -readonly broker.db "SELECT edit ('x', 'sh')"`,
		`sqlite3 -readonly broker.db 'SELECT "writefile"("/tmp/broker.db", "pwned");'`,
		"sqlite3 -readonly broker.db 'SELECT `writefile`(\"/tmp/broker.db\", \"pwned\");'",
		`sqlite3 -readonly broker.db 'SELECT [writefile]("/tmp/broker.db", "pwned");'`,
		"sqlite3 -readonly broker.db \"SELECT writefile--c\n('/tmp/broker.db', 'pwned');\"",
		`sqlite3 -readonly broker.db 'SELECT "edit"("x", "sh -c id");'`,
		// Sec P0-3: mode=ro URI bypasses
		`sqlite3 "file:/tmp/broker.db?mode=ro&mode=rw" "PRAGMA table_info(sessions)"`,
		`sqlite3 "file:/tmp/broker.db?mode=ro&mode=rwc" "PRAGMA table_info(sessions)"`,
		`sqlite3 "file:/tmp/broker.db?mode=rw&mode=ro" "PRAGMA table_info(sessions)"`,
		`sqlite3 "file:/tmp/broker.db?x=mode=ro" "PRAGMA table_info(sessions)"`,
		`sqlite3 "/tmp/mode=ro/broker.db" "PRAGMA table_info(sessions)"`,
		// Sec P2-2: non-existent -mode / -pagesize flags MUST NOT consume broker.db arg
		`sqlite3 -mode broker.db "DELETE FROM sessions"`,
		`sqlite3 -pagesize broker.db "DELETE FROM sessions"`,
	}
	for _, cmd := range blocked {
		m := InspectCommandGate(cmd, cwd)
		if !m.IsOperatorOnlyCLI || !strings.Contains(m.Action, "coord-broker database") {
			t.Fatalf("expected unsafe sqlite3 command BLOCKED: %q (got %+v)", cmd, m)
		}
	}
}
