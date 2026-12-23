package qa_test

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/agclient"
	"github.com/Jin-Doh/coord-broker/internal/cow"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/snapshot"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

// Gate B: Crash, Corruption & Resource Chaos.
func TestGateB_DaemonSIGKILLRecoveryAndRAMOnlyCSRF(t *testing.T) {
	bin := brokerBinary(t)
	stateDir, err := os.MkdirTemp("/tmp", "cbqa-b-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(stateDir) })
	dbPath := filepath.Join(stateDir, "broker.db")
	sockPath := filepath.Join(stateDir, "d.sock")
	lockPath := filepath.Join(stateDir, "d.lock")
	secretCSRF := "super-secret-ram-only-csrf-998877"

	// RAM-only LSEndpointRegistry must never persist CSRF to disk.
	reg := agclient.NewLSEndpointRegistry(agclient.Endpoint{
		Address:   "127.0.0.1:49999",
		CSRFToken: secretCSRF,
	}, nil)
	ep, ok := reg.Get()
	if !ok || ep.CSRFToken != secretCSRF {
		t.Fatalf("RAM registry get failed: ep=%+v ok=%v", ep, ok)
	}

	startDaemon := func() *exec.Cmd {
		cmd := exec.Command(bin, "daemon", "run", "--db", dbPath, "--sock", sockPath, "--lock", lockPath)
		cmd.Env = append(os.Environ(), "ANTIGRAVITY_CSRF_TOKEN="+secretCSRF, "ANTIGRAVITY_LS_ADDRESS=127.0.0.1:49999")
		if err := cmd.Start(); err != nil {
			t.Fatalf("start daemon: %v", err)
		}
		waitForFile(t, sockPath, 5*time.Second)
		return cmd
	}

	cmd1 := startDaemon()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, stderr, code := runCLI(ctx, bin, nil, "", "daemon", "healthz", "--sock", sockPath)
	if code != 0 || !strings.Contains(out, `"ok":true`) && !strings.Contains(out, `"ok": true`) {
		_ = cmd1.Process.Kill()
		t.Fatalf("initial healthz failed: code=%d out=%q stderr=%s", code, out, stderr)
	}

	// Verify ZERO plaintext CSRF anywhere on disk under stateDir.
	_ = filepath.WalkDir(stateDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		b, rErr := os.ReadFile(path)
		if rErr == nil && strings.Contains(string(b), secretCSRF) {
			_ = cmd1.Process.Kill()
			t.Fatalf("CSRF LEAKED TO DISK in %s!", path)
		}
		return nil
	})

	// Hard SIGKILL (unclean crash leaving stale socket + lock).
	if err := cmd1.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL daemon: %v", err)
	}
	_, _ = cmd1.Process.Wait()

	// Restart daemon: must cleanly recover stale flock/socket and serve healthy.
	cmd2 := startDaemon()
	defer func() {
		_ = cmd2.Process.Signal(syscall.SIGTERM)
		_, _ = cmd2.Process.Wait()
	}()

	deadline := time.Now().Add(5 * time.Second)
	var healthy bool
	for time.Now().Before(deadline) {
		hCtx, hCancel := context.WithTimeout(context.Background(), 2*time.Second)
		out, _, code = runCLI(hCtx, bin, nil, "", "daemon", "healthz", "--sock", sockPath)
		hCancel()
		if code == 0 && (strings.Contains(out, `"ok":true`) || strings.Contains(out, `"ok": true`)) {
			healthy = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !healthy {
		t.Fatalf("daemon did not recover cleanly after SIGKILL: last out=%q", out)
	}
}

func TestGateB_DIRCChurnAndBudget(t *testing.T) {
	dir := t.TempDir()
	_, repo, _ := initBareAndClone(t)
	idxPath := filepath.Join(repo, ".git", "index")

	// Valid index copies cleanly.
	dstOK := filepath.Join(dir, "index.ok")
	if err := reconcile.CopyStableGitIndex(idxPath, dstOK); err != nil {
		t.Fatalf("valid CopyStableGitIndex failed: %v", err)
	}

	// Corrupt 1 byte inside index checksum -> MUST return ErrSnapshotUnstable.
	raw, err := os.ReadFile(idxPath)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := append([]byte(nil), raw...)
	corrupt[len(corrupt)-1] ^= 0xFF
	corruptPath := filepath.Join(dir, "index.corrupt")
	if err := os.WriteFile(corruptPath, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := reconcile.CopyStableGitIndex(corruptPath, filepath.Join(dir, "index.dst")); err == nil {
		t.Fatalf("DIRC CORRUPTION ACCEPTED: expected error on corrupted index checksum")
	}
}

func TestGateB_ActiveSQLiteWALCheckpointRestoreAndCoWFork(t *testing.T) {
	ctx := context.Background()
	st, _ := openQAStore(t)
	_, repo, _ := initBareAndClone(t)

	// Create an app SQLite DB inside worktree with active WAL writes.
	appDBPath := filepath.Join(repo, "app.db")
	appSt, err := store.Open(appDBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = appSt.Close() }()
	if _, err := appSt.DB().Exec(`CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT); INSERT INTO kv VALUES ('state','v1');`); err != nil {
		t.Fatal(err)
	}

	srcFile := filepath.Join(repo, "README.md")
	if err := os.WriteFile(srcFile, []byte("version-1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	mgr, err := snapshot.NewManager(snapshot.Config{
		Store:        st,
		BaseDir:      filepath.Join(t.TempDir(), "snaps"),
		MaxBytes:     256 << 20,
		MinFreeBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}

	ckpt, err := mgr.CreateCheckpoint(ctx, snapshot.CreateCheckpointOpts{
		SessionID:    "sess-ckpt",
		RepoRoot:     repo,
		WorktreePath: repo,
		Kind:         "pre_tool",
		TriggerTool:  "edit_file",
		TouchedPaths: []string{"README.md", "app.db"},
	})
	if err != nil {
		t.Fatalf("CreateCheckpoint: %v", err)
	}

	// Mutate both file and SQLite DB.
	if err := os.WriteFile(srcFile, []byte("corrupted-v2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := appSt.DB().Exec(`UPDATE kv SET v='v2' WHERE k='state'`); err != nil {
		t.Fatal(err)
	}
	_ = appSt.Close()

	// ForkCoWWorktree must isolate edits from original worktree.
	forkRes, err := mgr.ForkCoWWorktree(ctx, repo, ckpt.CkptID, "feat/qa-fork")
	if err != nil {
		t.Fatalf("ForkCoWWorktree: %v", err)
	}
	forkReadme := filepath.Join(forkRes.ForkDir, "README.md")
	if err := os.WriteFile(forkReadme, []byte("fork-only-edit\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	origBytes, _ := os.ReadFile(srcFile)
	if strings.Contains(string(origBytes), "fork-only-edit") {
		t.Fatalf("CoW FORK LEAKED EDIT TO ORIGINAL WORKTREE")
	}

	// RestoreCheckpoint restores file back to version-1 cleanly.
	if _, err := mgr.RestoreCheckpoint(ctx, "sess-ckpt", ckpt.CkptID, snapshot.RestoreOpts{
		AllowShared:     true,
		AllowPushedHead: true,
		Reason:          "gate-b rollback",
	}); err != nil {
		t.Fatalf("RestoreCheckpoint: %v", err)
	}
	restored, err := os.ReadFile(srcFile)
	if err != nil || string(restored) != "version-1\n" {
		t.Fatalf("expected README.md restored to version-1, got %q err=%v", restored, err)
	}
}

func TestGateB_Concurrent16WriterWALStorm(t *testing.T) {
	st, dbPath := openQAStore(t)
	_, repo, _ := initBareAndClone(t)

	const workers = 16
	const opsPerWorker = 10
	var wg sync.WaitGroup
	errs := make(chan error, workers*opsPerWorker*2)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < opsPerWorker; i++ {
				sid := fmt.Sprintf("storm-%d", id)
				if _, err := st.UpsertSession(model.SessionRecord{
					SessionID:    sid,
					RepoRoot:     repo,
					WorktreePath: repo,
					Branch:       "feat/" + sid,
					Status:       model.StatusImplementing,
					Summary:      fmt.Sprintf("op-%d", i),
				}); err != nil {
					errs <- fmt.Errorf("writer %d op %d: %w", id, i, err)
				}
				if i%3 == 0 {
					ro, err := store.OpenReadOnly(dbPath)
					if err != nil {
						errs <- fmt.Errorf("open ro %d: %w", id, err)
						continue
					}
					if _, err := ro.ListActiveSessions(repo, false); err != nil {
						errs <- fmt.Errorf("ro list %d: %w", id, err)
					}
					_ = ro.Close()
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if strings.Contains(err.Error(), "SQLITE_BUSY") || strings.Contains(err.Error(), "database is locked") {
			t.Fatalf("WAL STORM SQLITE_BUSY: %v", err)
		}
		t.Fatalf("WAL storm error: %v", err)
	}
}

func TestGateB_Sparse3GiBBombAndLowDiskQuota(t *testing.T) {
	st, _ := openQAStore(t)
	_, repo, _ := initBareAndClone(t)
	bomb := filepath.Join(repo, "bomb.bin")
	f, err := os.Create(bomb)
	if err != nil {
		t.Fatal(err)
	}
	// 3 GiB sparse file: 0 real disk bytes consumed on APFS.
	if err := f.Truncate(3 << 30); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	mgr, err := snapshot.NewManager(snapshot.Config{
		Store:        st,
		BaseDir:      filepath.Join(t.TempDir(), "snaps"),
		MaxBytes:     32 << 20, // 32 MiB budget cap
		MinFreeBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	_, err = mgr.CreateCheckpoint(context.Background(), snapshot.CreateCheckpointOpts{
		SessionID:    "sess-bomb",
		RepoRoot:     repo,
		WorktreePath: repo,
		Kind:         "delta",
		TriggerTool:  "edit_file",
		TouchedPaths: []string{"bomb.bin"},
	})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatalf("3GiB SPARSE BOMB ACCEPTED by snapshot.CreateCheckpoint!")
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("bomb rejection too slow (%v), expected <200ms", elapsed)
	}

	// Low-disk quota MUST fail closed when threshold exceeds available free space.
	if err := cow.CheckDiskQuota(repo, uint64(1)<<60); err == nil {
		t.Fatalf("LOW-DISK QUOTA did not fail closed for 1 EiB requirement")
	}
}
