package qa_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/invariant"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/mvcc"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"github.com/Jin-Doh/coord-broker/internal/scheduler"
	"github.com/Jin-Doh/coord-broker/internal/snapshot"
	"github.com/Jin-Doh/coord-broker/internal/store"
	"github.com/Jin-Doh/coord-broker/internal/train"
)

// Gate E: Full Live End-to-End Scenario using the real compiled coord-broker binary.
func TestGateE_FullLiveE2E_2a24205aRescueMergeShipAndRestart(t *testing.T) {
	bin := brokerBinary(t)
	ctx := context.Background()
	stateDir, err := os.MkdirTemp("/tmp", "cbqa-e-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(stateDir) })
	dbPath := filepath.Join(stateDir, "broker.db")
	sockPath := filepath.Join(stateDir, "d.sock")
	lockPath := filepath.Join(stateDir, "d.lock")
	bareDir, repo, baseSHA := initBareAndClone(t)

	// 1. Replay 2a24205a Korean false-wait stop promise via REAL compiled CLI hook!
	transcriptPath := filepath.Join(stateDir, "transcript.jsonl")
	trLine := `{"type":"PLANNER_RESPONSE","text":"150초 후 완료 여부를 확인해 보고드리겠습니다."}` + "\n"
	if err := os.WriteFile(transcriptPath, []byte(trLine), 0o600); err != nil {
		t.Fatal(err)
	}
	stopPayload, _ := json.Marshal(map[string]any{
		"conversationId":     "conv-2a24205a",
		"cwd":                repo,
		"terminationReason":  "NO_TOOL_CALL",
		"fullyIdle":          true,
		"continuationActive": false,
		"transcriptPath":     transcriptPath,
	})
	stdout, stderr, code := runCLI(ctx, bin, []string{"COORD_BROKER_DB=" + dbPath}, string(stopPayload), "hook", "stop")
	if code != 0 {
		t.Fatalf("hook stop failed: code=%d stderr=%s", code, stderr)
	}
	if !strings.Contains(stdout, `"continue"`) || !strings.Contains(stdout, "coord-broker watch") {
		t.Fatalf("expected 2a24205a Korean false-wait stop hook intercepted, got %q", stdout)
	}

	// 2. Mode B 5-AND rescue evaluation + inferred pending external extraction.
	now := time.Now().UTC()
	inferred := scheduler.ExtractInferredPendingExternal("curl https://gitlab.example/api/v4/pipelines/42", 0, `{"id":42,"status":"running"}`, now)
	dec := scheduler.EvaluateRescue(scheduler.RescueInput{
		PrevRunState:          "RUN_STATE_IDLE",
		CurrRunState:          "RUN_STATE_IDLE",
		PrevUpdateTime:        "2026-12-22T03:00:00Z",
		CurrUpdateTime:        "2026-12-22T03:00:00Z",
		IsHumanWait:           false,
		HasUnfinishedEvidence: true,
		PendingExternal:       inferred,
		HostID:                "workstation-1",
		LocalHostID:           "workstation-1",
		HostActive:            true,
		OutOfHookFence:        true,
	})
	if !dec.ShouldRescue {
		t.Fatalf("expected Mode B 5-AND rescue to trigger, got %+v (inferred=%+v)", dec, inferred)
	}

	// 3. CoW Fork Baton-Pass preserving original worktree.
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "conv-2a24205a",
		RepoRoot:     repo,
		WorktreePath: repo,
		Branch:       "main",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	mgr, err := snapshot.NewManager(snapshot.Config{
		Store:        st,
		BaseDir:      filepath.Join(stateDir, "snaps"),
		MaxBytes:     128 << 20,
		MinFreeBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	ckpt, err := mgr.CreateCheckpoint(ctx, snapshot.CreateCheckpointOpts{
		SessionID:    "conv-2a24205a",
		RepoRoot:     repo,
		WorktreePath: repo,
		Kind:         "baton_pass",
		TriggerTool:  "stop_hook",
		TouchedPaths: []string{"README.md"},
	})
	if err != nil {
		t.Fatalf("CreateCheckpoint: %v", err)
	}
	forkRes, err := mgr.ForkCoWWorktree(ctx, repo, ckpt.CkptID, "feat/baton-fork")
	if err != nil {
		t.Fatalf("ForkCoWWorktree: %v", err)
	}
	if _, err := os.Stat(filepath.Join(forkRes.ForkDir, "README.md")); err != nil {
		t.Fatalf("baton fork missing README.md: %v", err)
	}

	// 4. AST semantic merge: additive disjoint Go functions auto-merge; non-additive/same-symbol edit fails closed.
	baseGo := "package p\n\nfunc A() int { return 1 }\n"
	leftGo := "package p\n\nfunc A() int { return 1 }\n\nfunc C() int { return 10 }\n"
	rightGo := "package p\n\nfunc A() int { return 1 }\n\nfunc D() int { return 20 }\n"
	disjointRes, err := mvcc.ResolveASTMerge(model.ASTMergeInput{
		RelPath:       "p.go",
		Language:      "go",
		BaseContent:   []byte(baseGo),
		OursContent:   []byte(leftGo),
		TheirsContent: []byte(rightGo),
	})
	if err != nil || !disjointRes.Merged || !strings.Contains(string(disjointRes.MergedContent), "func C()") || !strings.Contains(string(disjointRes.MergedContent), "func D()") {
		t.Fatalf("expected additive disjoint Go AST merge to succeed, got res=%+v err=%v", disjointRes, err)
	}

	leftMod := "package p\n\nfunc A() int { return 10 }\n"
	rightConflict := "package p\n\nfunc A() int { return 999 }\n"
	conflictRes, err := mvcc.ResolveASTMerge(model.ASTMergeInput{
		RelPath:       "p.go",
		Language:      "go",
		BaseContent:   []byte(baseGo),
		OursContent:   []byte(leftMod),
		TheirsContent: []byte(rightConflict),
	})
	if err == nil && conflictRes.Merged {
		t.Fatalf("expected same-symbol conflict to fail closed, got %+v", conflictRes)
	}

	// 5. Ship Train with deferred regen running ONCE (R_tip), SignedProof, and CAS push to bare origin/main!
	runGit(t, repo, "checkout", "-b", "feat/e2e-1", baseSHA)
	if err := os.WriteFile(filepath.Join(repo, "f1.txt"), []byte("one\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, repo, "add", "f1.txt")
	runGit(t, repo, "commit", "-m", "e2e-1")

	runGit(t, repo, "checkout", "-b", "feat/e2e-2", baseSHA)
	if err := os.WriteFile(filepath.Join(repo, "f2.txt"), []byte("two\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, repo, "add", "f2.txt")
	runGit(t, repo, "commit", "-m", "e2e-2")
	runGit(t, repo, "checkout", "main")

	eng, err := train.New(st, train.Config{})
	if err != nil {
		t.Fatal(err)
	}
	it1, err := eng.EnqueueShip(ctx, train.EnqueueRequest{
		ItemID: "e2e-1", RepoRoot: repo, SessionID: "s1", Branch: "feat/e2e-1", BaseSHA: baseSHA, TouchedFiles: []string{"f1.txt"},
	})
	if err != nil {
		t.Fatal(err)
	}
	it2, err := eng.EnqueueShip(ctx, train.EnqueueRequest{
		ItemID: "e2e-2", RepoRoot: repo, SessionID: "s2", Branch: "feat/e2e-2", BaseSHA: baseSHA, TouchedFiles: []string{"f2.txt"},
	})
	if err != nil {
		t.Fatal(err)
	}

	regenCalls := 0
	trRes, err := eng.BuildIntegrationTrain(ctx, repo, []model.ShipItem{it1, it2}, baseSHA, func(ctx context.Context, wtPath string, env []string) error {
		regenCalls++
		return nil
	})
	if err != nil {
		t.Fatalf("BuildIntegrationTrain: %v", err)
	}
	// BuildIntegrationTrain runs a single R_tip regen pass with a dual-run determinism check (2 invocations total for a 2-item batch, not 2*2=4).
	if regenCalls != 2 {
		t.Fatalf("expected single dual-run hermetic R_tip regen check (2 calls) for 2-item batch, got %d", regenCalls)
	}

	nodeKP := mustKeyPair(t)
	proof, err := invariant.SignProof("qa-node", nodeKP.Private, model.SignedProof{
		ProofID:         "pf-e2e-1",
		RepoRoot:        repo,
		SessionID:       "conv-2a24205a",
		InvariantID:     "inv-e2e",
		PredicateHash:   "pred-e2e",
		TreeOID:         trRes.FinalTreeOID,
		RunnerKind:      "go_test",
		CmdHash:         "e2e-verify",
		ExitCode:        0,
		StdoutDigest:    "ok",
		SandboxEnforced: true,
		IssuedAt:        time.Now().UTC(),
		ExpiresAt:       time.Now().UTC().Add(time.Hour),
	})
	if err != nil || !invariant.VerifyProofSignature(nodeKP.Public, proof) {
		t.Fatalf("SignedProof sign/verify failed: err=%v", err)
	}

	if err := eng.PromoteTrain(ctx, train.PromoteRequest{
		TrainID:             trRes.TrainID,
		ExpectedBaseMainSHA: baseSHA,
		VerifiedTreeOID:     trRes.FinalTreeOID,
		VerifiedExitCode:    0,
	}); err != nil {
		t.Fatalf("PromoteTrain: %v", err)
	}
	pushedMain := runGit(t, bareDir, "rev-parse", "refs/heads/main")
	if pushedMain == baseSHA {
		t.Fatalf("expected origin/main advanced after PromoteTrain, still at %s", baseSHA)
	}

	// 6. Persist a Decision + KillSwitch L1, restart REAL daemon binary, confirm persistence!
	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pol.TriggerKill(ctx, 1, "e2e-freeze", "qa"); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	dCmd := exec.Command(bin, "daemon", "run", "--db", dbPath, "--sock", sockPath, "--lock", lockPath)
	if err := dCmd.Start(); err != nil {
		t.Fatalf("start daemon: %v", err)
	}
	waitForFile(t, sockPath, 5*time.Second)
	defer func() {
		_ = dCmd.Process.Kill()
		_, _ = dCmd.Process.Wait()
	}()

	hOut, _, hCode := runCLI(ctx, bin, nil, "", "daemon", "healthz", "--sock", sockPath)
	if hCode != 0 || (!strings.Contains(hOut, `"ok":true`) && !strings.Contains(hOut, `"ok": true`)) {
		t.Fatalf("daemon healthz failed: code=%d out=%q", hCode, hOut)
	}

	// Re-open DB read-only and verify KillSwitch persisted across restart.
	stRO, err := store.OpenReadOnly(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stRO.Close() }()
	polRO, err := policy.New(stRO, policy.Config{})
	if err != nil {
		t.Fatal(err)
	}
	ks, err := polRO.GetKillState(ctx)
	if err != nil || ks.Level != 1 || ks.Reason != "e2e-freeze" {
		t.Fatalf("KillSwitch did not persist across restart: ks=%+v err=%v", ks, err)
	}

	// Smoke-check mesh repouid CLI.
	uidOut, uidErr, uidCode := runCLI(ctx, bin, nil, "", "mesh", "repouid", "--origin", "https://gitlab.example/team/coord-broker.git")
	if uidCode != 0 {
		t.Fatalf("mesh repouid failed: code=%d out=%q err=%s", uidCode, uidOut, uidErr)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(uidOut), &parsed); err != nil {
		t.Fatalf("mesh repouid returned non-JSON: %q err=%v", uidOut, err)
	}
}
