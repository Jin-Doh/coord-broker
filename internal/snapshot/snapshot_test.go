package snapshot

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

func initTestRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	mustGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
	}
	mustGit("init", "-b", "main")
	mustGit("config", "user.name", "Test")
	mustGit("config", "user.email", "test@local")
	if err := os.WriteFile(filepath.Join(dir, "app.go"), []byte("package main\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustGit("add", "app.go")
	mustGit("commit", "-m", "initial")
	return dir
}

func openTestManager(t *testing.T) (*Manager, *store.Store) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "broker.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	mgr, err := NewManager(Config{
		Store:             st,
		BaseDir:           filepath.Join(t.TempDir(), "snaps"),
		MinFreeBytes:      1024,
		QuiescenceTimeout: 250 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return mgr, st
}

func createWALDB(t *testing.T, path string, val string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(2000)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`PRAGMA journal_mode=WAL; CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT); INSERT INTO kv(k, v) VALUES ('state', ?);`, val); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestCreateCheckpointDeltaShadowTreeAndSQLiteVacuum(t *testing.T) {
	mgr, _ := openTestManager(t)
	repo := initTestRepo(t)
	ctx := context.Background()

	// Create a live WAL SQLite DB inside the worktree.
	dbPath := filepath.Join(repo, "local.db")
	liveDB := createWALDB(t, dbPath, "v1-green")
	defer func() { _ = liveDB.Close() }()

	// Record real index bytes to prove zero-pollution shadow write-tree.
	idxPath := filepath.Join(repo, ".git", "index")
	idxBefore, err := os.ReadFile(idxPath)
	if err != nil {
		t.Fatal(err)
	}

	// Modify tracked file without staging.
	appPath := filepath.Join(repo, "app.go")
	if err := os.WriteFile(appPath, []byte("package main\nfunc main() { println(\"green\") }\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	ckpt, err := mgr.CreateCheckpoint(ctx, CreateCheckpointOpts{
		SessionID:     "sess-1",
		RepoRoot:      repo,
		WorktreePath:  repo,
		TriggerTool:   "edit_file",
		TouchedPaths:  []string{"app.go"},
		UseShadowTree: true,
	})
	if err != nil {
		t.Fatalf("CreateCheckpoint failed: %v", err)
	}
	if ckpt.RollbackScope != RollbackScopeLocal {
		t.Fatalf("unexpected rollback scope: %q", ckpt.RollbackScope)
	}
	if ckpt.ShadowTreeSHA == "" || ckpt.StagedTreeSHA == "" {
		t.Fatalf("expected shadow & staged tree SHAs, got shadow=%q staged=%q", ckpt.ShadowTreeSHA, ckpt.StagedTreeSHA)
	}
	if ckpt.ShadowTreeSHA == ckpt.StagedTreeSHA {
		t.Fatalf("expected shadow tree to include unstaged app.go edit")
	}

	// Verify real .git/index was NOT modified.
	idxAfter, err := os.ReadFile(idxPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(idxBefore) != string(idxAfter) {
		t.Fatalf("shadow tree mutated real .git/index!")
	}

	// Promote green and verify LatestGreenCheckpoint.
	if err := mgr.PromoteGreen(ckpt.CkptID, "go test ./..."); err != nil {
		t.Fatalf("PromoteGreen failed: %v", err)
	}
	green, err := mgr.LatestGreenCheckpoint("sess-1")
	if err != nil || green.CkptID != ckpt.CkptID || !green.Pinned {
		t.Fatalf("LatestGreenCheckpoint mismatch: %+v err=%v", green, err)
	}

	// Break app.go and SQLite DB, then restore in place.
	if err := os.WriteFile(appPath, []byte("BROKEN sk-1234567890abcdefghijklmnop\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := liveDB.Exec(`UPDATE kv SET v = 'v2-broken' WHERE k = 'state'`); err != nil {
		t.Fatal(err)
	}

	// Verify active BEGIN EXCLUSIVE writer triggers ErrWorktreeBusy.
	conn, err := liveDB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "BEGIN EXCLUSIVE"); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.RestoreCheckpoint(ctx, "sess-1", ckpt.CkptID, RestoreOpts{}); !errors.Is(err, ErrWorktreeBusy) {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		_ = conn.Close()
		t.Fatalf("expected ErrWorktreeBusy with active SQLite writer, got %v", err)
	}
	_, _ = conn.ExecContext(ctx, "ROLLBACK")
	_ = conn.Close()

	// Release writer and restore successfully.
	res, err := mgr.RestoreCheckpoint(ctx, "sess-1", ckpt.CkptID, RestoreOpts{})
	if err != nil {
		t.Fatalf("RestoreCheckpoint failed: %v", err)
	}
	if res.RestoredFiles != 1 || res.RestoredDBs != 1 || res.QuarantinedCkptID == "" {
		t.Fatalf("unexpected RestoreResult: %+v", res)
	}
	gotApp, _ := os.ReadFile(appPath)
	if !strings.Contains(string(gotApp), "green") {
		t.Fatalf("app.go not restored: %q", gotApp)
	}
	// Verify restored SQLite DB has v1-green.
	checkDB, err := sql.Open("sqlite", "file:"+dbPath)
	if err != nil {
		t.Fatal(err)
	}
	var gotVal string
	if err := checkDB.QueryRow(`SELECT v FROM kv WHERE k = 'state'`).Scan(&gotVal); err != nil {
		_ = checkDB.Close()
		t.Fatal(err)
	}
	_ = checkDB.Close()
	if gotVal != "v1-green" {
		t.Fatalf("SQLite DB not restored: got %q want v1-green", gotVal)
	}

	// Export migration state and confirm secrets redacted in diff & post-mortem.
	pkt, err := mgr.ExportMigrationState(ctx, "sess-1")
	if err != nil {
		t.Fatalf("ExportMigrationState failed: %v", err)
	}
	if pkt.LastGreenCkptID != ckpt.CkptID || pkt.QuarantinedCkptID != res.QuarantinedCkptID {
		t.Fatalf("unexpected migration packet: %+v", pkt)
	}
	if pkt.PreserveDiffPath != "" {
		diffBytes, _ := os.ReadFile(pkt.PreserveDiffPath)
		if strings.Contains(string(diffBytes), "sk-1234567890abcdefghijklmnop") {
			t.Fatalf("secret leaked in preserve.diff: %s", diffBytes)
		}
	}

	// Second restore allowed (max=2), third must fail with ErrRollbackLimitExceeded.
	if _, err := mgr.RestoreCheckpoint(ctx, "sess-1", ckpt.CkptID, RestoreOpts{}); err != nil {
		t.Fatalf("second restore should succeed: %v", err)
	}
	if _, err := mgr.RestoreCheckpoint(ctx, "sess-1", ckpt.CkptID, RestoreOpts{}); !errors.Is(err, ErrRollbackLimitExceeded) {
		t.Fatalf("expected ErrRollbackLimitExceeded on 3rd restore, got %v", err)
	}
}

func TestRestoreGuardsSiblingAndPushedHead(t *testing.T) {
	mgr, st := openTestManager(t)
	repo := initTestRepo(t)
	ctx := context.Background()

	ckpt, err := mgr.CreateCheckpoint(ctx, CreateCheckpointOpts{
		SessionID:    "sess-a",
		RepoRoot:     repo,
		WorktreePath: repo,
		TouchedPaths: []string{"app.go"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Sibling active session sharing same worktree blocks restore.
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-b",
		RepoRoot:     repo,
		WorktreePath: repo,
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.RestoreCheckpoint(ctx, "sess-a", ckpt.CkptID, RestoreOpts{}); !errors.Is(err, ErrSharedWorktree) {
		t.Fatalf("expected ErrSharedWorktree, got %v", err)
	}

	// Pushed HEAD protection when HEAD advances and is pushed to a bare origin.
	bare := t.TempDir()
	runCmd := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	runCmd(bare, "init", "--bare")
	runCmd(repo, "remote", "add", "origin", bare)
	if err := os.WriteFile(filepath.Join(repo, "app.go"), []byte("package main\n// pushed\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runCmd(repo, "add", "app.go")
	runCmd(repo, "commit", "-m", "pushed commit")
	runCmd(repo, "push", "-u", "origin", "main")

	if _, err := mgr.RestoreCheckpoint(ctx, "sess-a", ckpt.CkptID, RestoreOpts{AllowShared: true}); !errors.Is(err, ErrPushedHeadProtected) {
		t.Fatalf("expected ErrPushedHeadProtected, got %v", err)
	}
}

func TestForkCoWWorktree(t *testing.T) {
	mgr, _ := openTestManager(t)
	repo := initTestRepo(t)
	ctx := context.Background()

	appPath := filepath.Join(repo, "app.go")
	if err := os.WriteFile(appPath, []byte("package main\n// v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	ckpt, err := mgr.CreateCheckpoint(ctx, CreateCheckpointOpts{
		SessionID:    "sess-fork",
		RepoRoot:     repo,
		WorktreePath: repo,
		TouchedPaths: []string{"app.go"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(appPath, []byte("package main\n// dirty password=supersecretvalue\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	fork, err := mgr.ForkCoWWorktree(ctx, repo, ckpt.CkptID, "fork/recovery")
	if err != nil {
		t.Fatalf("ForkCoWWorktree failed: %v", err)
	}
	forkApp, err := os.ReadFile(filepath.Join(fork.ForkDir, "app.go"))
	if err != nil || !strings.Contains(string(forkApp), "// v1") {
		t.Fatalf("fork did not restore checkpoint file: %q err=%v", forkApp, err)
	}
	diffRaw, err := os.ReadFile(fork.PreserveDiffPath)
	if err != nil {
		t.Fatalf("missing preserve.diff: %v", err)
	}
	if strings.Contains(string(diffRaw), "supersecretvalue") {
		t.Fatalf("secret leaked in fork preserve.diff: %s", diffRaw)
	}
}

func TestVerifyExecVerdict(t *testing.T) {
	_, st := openTestManager(t)
	kp, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	v := model.SignedPolicyVerdict{
		RequestID:        "req-1",
		SessionID:        "sess-1",
		Cwd:              "/tmp/wt",
		CanonicalASTHash: "abc123",
		Nonce:            "nonce-1",
		Decision:         "allow_once",
		ApprovedBy:       "operator",
		IssuedAt:         now.Add(-5 * time.Second),
		ExpiresAt:        now.Add(5 * time.Minute),
	}
	sig, err := crypto.SignCanonical(kp.Private, v)
	if err != nil {
		t.Fatal(err)
	}
	v.Ed25519Sig = sig

	// Valid first use succeeds.
	if err := VerifyExecVerdict(st, kp.Public, v, "sess-1", "/tmp/wt", "abc123", now); err != nil {
		t.Fatalf("expected valid verdict, got %v", err)
	}
	// Replay MUST fail with ErrNonceReplayed.
	if err := VerifyExecVerdict(st, kp.Public, v, "sess-1", "/tmp/wt", "abc123", now); !errors.Is(err, ErrNonceReplayed) {
		t.Fatalf("expected ErrNonceReplayed, got %v", err)
	}

	// Wrong binding fails.
	v2 := v
	v2.Nonce = "nonce-2"
	v2.Ed25519Sig = ""
	v2.Ed25519Sig, _ = crypto.SignCanonical(kp.Private, v2)
	if err := VerifyExecVerdict(st, kp.Public, v2, "sess-other", "/tmp/wt", "abc123", now); !errors.Is(err, ErrInvalidVerdict) {
		t.Fatalf("expected ErrInvalidVerdict on session mismatch, got %v", err)
	}

	// Expired verdict fails.
	if err := VerifyExecVerdict(st, kp.Public, v2, "sess-1", "/tmp/wt", "abc123", now.Add(10*time.Minute)); !errors.Is(err, ErrInvalidVerdict) {
		t.Fatalf("expected ErrInvalidVerdict on expiry, got %v", err)
	}

	// KILL_SWITCH rejects even valid freshly signed verdict.
	if _, err := st.DB().Exec(`INSERT INTO daemon_flags (key, value, updated_at) VALUES ('KILL_SWITCH', '1', ?)`, now.Format(timeLayout)); err != nil {
		t.Fatal(err)
	}
	if err := VerifyExecVerdict(st, kp.Public, v2, "sess-1", "/tmp/wt", "abc123", now); !errors.Is(err, ErrKillSwitchActive) {
		t.Fatalf("expected ErrKillSwitchActive, got %v", err)
	}
}
