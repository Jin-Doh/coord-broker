package qa_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/cow"
	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/snapshot"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

func TestReliability_DIRCCorruptionRejected(t *testing.T) {
	repo := initTempGitRepo(t)
	idxPath := filepath.Join(repo, ".git", "index")
	dir := t.TempDir()

	if err := reconcile.CopyStableGitIndex(idxPath, filepath.Join(dir, "index.ok")); err != nil {
		t.Fatalf("valid CopyStableGitIndex failed: %v", err)
	}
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
		t.Fatal("expected error on corrupted git index checksum")
	}
}

func TestReliability_CoWCheckpointRestoreForkAndSparseBomb(t *testing.T) {
	ctx := context.Background()
	st, _ := openQAStore(t)
	repo := initTempGitRepo(t)
	srcFile := filepath.Join(repo, "README.md")
	if err := os.WriteFile(srcFile, []byte("version-1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	mgr, err := snapshot.NewManager(snapshot.Config{
		Store:        st,
		BaseDir:      filepath.Join(t.TempDir(), "snaps"),
		MaxBytes:     32 << 20,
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
		TouchedPaths: []string{"README.md"},
	})
	if err != nil {
		t.Fatalf("CreateCheckpoint: %v", err)
	}
	if err := os.WriteFile(srcFile, []byte("mutated-v2\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	forkRes, err := mgr.ForkCoWWorktree(ctx, repo, ckpt.CkptID, "feat/qa-fork")
	if err != nil {
		t.Fatalf("ForkCoWWorktree: %v", err)
	}
	if err := os.WriteFile(filepath.Join(forkRes.ForkDir, "README.md"), []byte("fork-only\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if orig, _ := os.ReadFile(srcFile); strings.Contains(string(orig), "fork-only") {
		t.Fatal("CoW fork leaked edits to original worktree")
	}

	if _, err := mgr.RestoreCheckpoint(ctx, "sess-ckpt", ckpt.CkptID, snapshot.RestoreOpts{
		AllowShared:     true,
		AllowPushedHead: true,
		Reason:          "qa rollback",
	}); err != nil {
		t.Fatalf("RestoreCheckpoint: %v", err)
	}
	if restored, _ := os.ReadFile(srcFile); string(restored) != "version-1\n" {
		t.Fatalf("expected restored version-1, got %q", restored)
	}

	// 3 GiB sparse file bomb MUST be rejected before cloning.
	bomb := filepath.Join(repo, "bomb.bin")
	f, err := os.Create(bomb)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(3 << 30); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	start := time.Now()
	if _, err := mgr.CreateCheckpoint(ctx, snapshot.CreateCheckpointOpts{
		SessionID:    "sess-bomb",
		RepoRoot:     repo,
		WorktreePath: repo,
		Kind:         "delta",
		TriggerTool:  "edit_file",
		TouchedPaths: []string{"bomb.bin"},
	}); err == nil {
		t.Fatal("expected 3 GiB sparse bomb rejected")
	}
	if time.Since(start) > 200*time.Millisecond {
		t.Fatalf("sparse bomb rejection too slow: %v", time.Since(start))
	}
	if err := cow.CheckDiskQuota(repo, uint64(1)<<60); err == nil {
		t.Fatal("expected low-disk quota check to fail closed")
	}
}

func TestReliability_Concurrent16WriterWALAndReadOnlyKillState(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openQAStore(t)
	repo := initTempGitRepo(t)

	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pol.TriggerKill(ctx, 1, "ro-check", "qa"); err != nil {
		t.Fatal(err)
	}
	ro, err := store.OpenReadOnly(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	polRO, err := policy.New(ro, policy.Config{})
	if err != nil {
		_ = ro.Close()
		t.Fatal(err)
	}
	ks, err := polRO.GetKillState(ctx)
	_ = ro.Close()
	if err != nil || ks.Level != 1 || ks.Reason != "ro-check" {
		t.Fatalf("GetKillState on read-only DB failed: ks=%+v err=%v", ks, err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 256)
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				sid := fmt.Sprintf("storm-%d", id)
				if _, err := st.UpsertSession(model.SessionRecord{
					SessionID:    sid,
					RepoRoot:     repo,
					WorktreePath: repo,
					Branch:       "feat/" + sid,
					Status:       model.StatusImplementing,
				}); err != nil {
					errs <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("WAL storm error: %v", err)
	}
}

func TestReliability_SafeHaltSignedUnkillAndStopHookCLI(t *testing.T) {
	bin := brokerBinary(t)
	ctx := context.Background()
	st, dbPath := openQAStore(t)
	repo := initTempGitRepo(t)
	opKP := mustKeyPair(t)
	opPubB64 := crypto.PublicBase64(opKP.Public)

	pol, err := policy.New(st, policy.Config{OperatorPub: opKP.Public})
	if err != nil {
		t.Fatal(err)
	}
	ks, err := pol.LatchSafeHalt(ctx, "qa-latch", "qa")
	if err != nil {
		t.Fatal(err)
	}
	now := waitTime().Truncate(time.Second)
	exp := now.Add(5 * time.Minute)
	if _, _, code := runCLI(ctx, bin, nil, "", "unkill", "--db", dbPath, "--operator-pub", opPubB64, "--sig", "bad", "--nonce", "n0", "--epoch", fmt.Sprintf("%d", ks.KillEpoch), "--issued-at", now.Format(time.RFC3339), "--expires-at", exp.Format(time.RFC3339)); code == 0 {
		t.Fatal("unsigned unkill succeeded")
	}

	trPath := filepath.Join(t.TempDir(), "tr.jsonl")
	if err := os.WriteFile(trPath, []byte(`{"type":"PLANNER_RESPONSE","text":"150초 후 완료 여부를 확인해 보고드리겠습니다."}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	stopPayload, _ := json.Marshal(map[string]any{
		"conversationId":     "qa-stop",
		"cwd":                repo,
		"terminationReason":  "NO_TOOL_CALL",
		"fullyIdle":          true,
		"continuationActive": false,
		"transcriptPath":     trPath,
	})
	stdout, stderr, code := runCLI(ctx, bin, []string{"COORD_BROKER_DB=" + dbPath}, string(stopPayload), "hook", "stop")
	if code != 0 || !strings.Contains(stdout, `"continue"`) {
		t.Fatalf("expected Korean false-wait stop hook intercepted, code=%d out=%q err=%s", code, stdout, stderr)
	}
}
