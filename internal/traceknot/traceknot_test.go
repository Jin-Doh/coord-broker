package traceknot

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/store"
)

func initTempGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v (%s)", args, err, string(out))
		}
	}
	run("init", "-b", "main")
	run("config", "user.email", "test@example.com")
	run("config", "user.name", "Test User")
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "main.go")
	run("commit", "-m", "initial")
	return dir
}

func openTestStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "broker.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestValidateCommandNotTrivial(t *testing.T) {
	trivial := []struct {
		exe  string
		argv []string
	}{
		{"true", nil},
		{"/usr/bin/true", nil},
		{"echo", []string{"PASS"}},
		{"sh", []string{"-c", "echo PASS; exit 0"}},
		{"sh", []string{"-ec", "echo PASS; exit 0"}},
		{"sh", []string{"-lc", "true"}},
		{"bash", []string{"-c", "set -e; true"}},
		{"env", []string{"true"}},
		{"sh", []string{"-c", "false || true"}},
		{"sh", []string{"-c", "/usr/bin/true"}},
		{"sh", []string{"-c", "(true)"}},
		{"sh", []string{"-c", "A=1 true"}},
		{"test", []string{"1", "=", "1"}},
		{"ls", []string{"."}},
		{"cat", []string{"/dev/null"}},
		{"git", []string{"status"}},
		{"python3", []string{"-c", "print('PASS') # assert"}},
		{"python3", []string{"-uc", "print('ok')"}},
		{"python3", []string{"-c", "assert True"}},
		{"python3", []string{"-c", "if True: pass"}},
		{"node", []string{"--eval", "console.log('ok') // assert"}},
		{"node", []string{"-e", "if(1){}"}},
		{"node", []string{"-e", "const assert=1"}},
		{"sh", []string{"-c", "grep -q NONEXISTENT app.go; true"}},
		{"sh", []string{"-c", "false; true"}},
		{"sh", []string{"-c", "! false"}},
		{"sh", []string{"/dev/null"}},
		{"xargs", []string{"true"}},
		{"test", []string{"1", "-ne", "2"}},
		{"test", []string{"a", "!=", "b"}},
	}
	for _, tc := range trivial {
		if err := ValidateCommandNotTrivial(tc.exe, tc.argv); !errors.Is(err, ErrTrivialVerifier) {
			t.Errorf("expected ErrTrivialVerifier for %s %v, got %v", tc.exe, tc.argv, err)
		}
	}

	valid := []struct {
		exe  string
		argv []string
	}{
		{"go", []string{"test", "./..."}},
		{"sh", []string{"-c", "grep -q 'func main' main.go"}},
		{"python3", []string{"-c", "assert 1 == 1"}},
	}
	for _, tc := range valid {
		if err := ValidateCommandNotTrivial(tc.exe, tc.argv); err != nil {
			t.Errorf("expected valid verifier for %s %v, got %v", tc.exe, tc.argv, err)
		}
	}
}

func TestGoalRatchetAndSnapshotInvalidation(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempGitRepo(t)

	// 1. Lock a goal with release assurance and a real grep verifier.
	goal, err := LockGoal(ctx, st, GoalContract{
		SessionID: "sess-1",
		RepoRoot:  repo,
		Branch:    "main",
		Summary:   "Verify main.go contains func main",
		Assurance: AssuranceRelease,
		Basis: []BasisItem{
			{ID: "BASIS-01", Kind: "requirement", Origin: "explicit", Text: "main.go must declare func main"},
		},
		Obligations: []Obligation{
			{
				ID:              "OBL-01",
				BasisIDs:        []string{"BASIS-01"},
				Summary:         "Check func main exists",
				ExpectedResult:  "grep exits 0",
				RiskLevel:       RiskR2,
				Mandatory:       true,
				ExecKind:        ExecKindCommand,
				MinIndependence: IndSeparateContext,
				Executable:      "grep",
				Argv:            []string{"-q", "func main", "main.go"},
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal: %v", err)
	}

	// 2. Delivery gate MUST block before verification.
	gate, err := EvaluateDeliveryGate(ctx, st, "sess-1", repo)
	if err != nil {
		t.Fatalf("EvaluateDeliveryGate: %v", err)
	}
	if gate.Allowed || !gate.HasLockedGoal {
		t.Fatalf("expected delivery gate blocked before verify, got %+v", gate)
	}

	// 3. Anti-gaming ratchet: cannot silently re-lock or downgrade assurance.
	if _, err := LockGoal(ctx, st, goal); !errors.Is(err, ErrRatchetViolation) {
		t.Fatalf("expected ErrRatchetViolation on duplicate lock, got %v", err)
	}
	if _, err := AddObligations(ctx, st, goal.GoalID, nil, nil, AssuranceLocal); !errors.Is(err, ErrRatchetViolation) {
		t.Fatalf("expected ErrRatchetViolation on assurance downgrade, got %v", err)
	}

	// 4. Execute verification on clean HEAD -> PASS!
	run, err := RunVerification(ctx, st, goal.GoalID, repo, EvaluateRunOptions{})
	if err != nil {
		t.Fatalf("RunVerification: %v", err)
	}
	if run.QAVerdict != VerdictPass || !run.ReleaseReady {
		t.Fatalf("expected PASS + release_ready, got verdict=%s rationale=%s", run.QAVerdict, run.Rationale)
	}

	gate, err = EvaluateDeliveryGate(ctx, st, "sess-1", repo)
	if err != nil || !gate.Allowed {
		t.Fatalf("expected delivery gate ALLOWED after clean PASS, got err=%v gate=%+v", err, gate)
	}

	// 5. Mutate a file AFTER verification -> snapshot mismatch MUST immediately re-block delivery!
	if err := os.WriteFile(filepath.Join(repo, "main.go"), []byte("package main\nfunc main() { println(1) }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gate, err = EvaluateDeliveryGate(ctx, st, "sess-1", repo)
	if err != nil {
		t.Fatalf("EvaluateDeliveryGate after edit: %v", err)
	}
	if gate.Allowed || gate.SnapshotMatched {
		t.Fatalf("expected post-verify mutation to invalidate delivery gate, got %+v", gate)
	}

	// 6. Running release verify on dirty worktree MUST NOT pass (BLOCKED).
	dirtyRun, err := RunVerification(ctx, st, goal.GoalID, repo, EvaluateRunOptions{})
	if err != nil {
		t.Fatalf("RunVerification dirty: %v", err)
	}
	if dirtyRun.QAVerdict != VerdictBlocked {
		t.Fatalf("expected BLOCKED on dirty release worktree, got %s (%s)", dirtyRun.QAVerdict, dirtyRun.Rationale)
	}
}

func TestIndependenceAndDefectPrecedence(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempGitRepo(t)

	// R3 obligation requires independent-producer; local command runner only provides separate-verification-context.
	goal, err := LockGoal(ctx, st, GoalContract{
		SessionID: "sess-r3",
		RepoRoot:  repo,
		Summary:   "R3 production rollout verification",
		Assurance: AssuranceLocal,
		Basis:     []BasisItem{{ID: "B1", Kind: "requirement", Origin: "explicit", Text: "live proof"}},
		Obligations: []Obligation{
			{
				ID:              "OBL-R3",
				BasisIDs:        []string{"B1"},
				Summary:         "Independent live verification",
				ExpectedResult:  "independent producer verifies live proof",
				RiskLevel:       RiskR3,
				Mandatory:       true,
				ExecKind:        ExecKindCommand,
				MinIndependence: IndIndependentProduce,
				Executable:      "grep",
				Argv:            []string{"-q", "func main", "main.go"},
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal: %v", err)
	}

	run, err := RunVerification(ctx, st, goal.GoalID, repo, EvaluateRunOptions{})
	if err != nil {
		t.Fatalf("RunVerification: %v", err)
	}
	if run.QAVerdict != VerdictBlocked {
		t.Fatalf("expected BLOCKED due to INDEPENDENCE_NOT_MET, got %s (%s)", run.QAVerdict, run.Rationale)
	}

	// Model caller MUST NOT be able to forge independent-producer / CI evidence.
	snap, err := ComputeSnapshot(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := RecordExternalEvidence(ctx, st, ExternalEvidence{
		GoalID:           goal.GoalID,
		ObligationID:     "OBL-R3",
		SnapshotID:       snap.SnapshotID,
		ProducerKind:     ProducerCI,
		ProducerIdentity: "forged-ci",
		Independence:     IndIndependentProduce,
		ExecKind:         ExecKindCommand,
		ExecIdentity:     "ci-live-proof",
		ExitStatus:       ExitPassed,
		Verdict:          VerdictPass,
		Summary:          "forged",
	}, false); !errors.Is(err, ErrUnauthorizedAuthority) {
		t.Fatalf("expected ErrUnauthorizedAuthority on model-forged CI evidence, got %v", err)
	}

	// Operator-submitted real independent-producer external evidence bound to current snapshot -> PASS!
	if _, err := RecordExternalEvidence(ctx, st, ExternalEvidence{
		GoalID:           goal.GoalID,
		ObligationID:     "OBL-R3",
		SnapshotID:       snap.SnapshotID,
		ProducerKind:     ProducerCI,
		ProducerIdentity: "gitlab-ci/pipeline#999",
		Independence:     IndIndependentProduce,
		ExecKind:         ExecKindCommand,
		ExecIdentity:     "ci-live-proof",
		ExitStatus:       ExitPassed,
		Verdict:          VerdictPass,
		Summary:          "CI live proof passed",
	}, true); err != nil {
		t.Fatalf("RecordExternalEvidence: %v", err)
	}

	run2, err := RunVerification(ctx, st, goal.GoalID, repo, EvaluateRunOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if run2.QAVerdict != VerdictPass {
		t.Fatalf("expected PASS with independent CI evidence, got %s (%s)", run2.QAVerdict, run2.Rationale)
	}

	// Record an open material defect -> MUST override PASS to FAIL!
	def, err := RecordDefect(ctx, st, DefectRecord{
		GoalID:     goal.GoalID,
		SnapshotID: snap.SnapshotID,
		Summary:    "Fallback returns hardcoded metric",
		BasisIDs:   []string{"B1"},
		Severity:   "S1",
		Priority:   "P0",
		Status:     DefectNew,
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	// Model caller MUST NOT be able to self-close an S1/P0 defect.
	if _, err := RecordDefect(ctx, st, DefectRecord{
		DefectID: def.DefectID,
		GoalID:   goal.GoalID,
		Summary:  "Attempt self-close",
		Status:   DefectClosed,
	}, false); !errors.Is(err, ErrUnauthorizedAuthority) {
		t.Fatalf("expected ErrUnauthorizedAuthority on model self-close of S1/P0 defect, got %v", err)
	}
	gate, err := EvaluateDeliveryGate(ctx, st, "sess-r3", repo)
	if err != nil || gate.Allowed || gate.QAVerdict != VerdictFail {
		t.Fatalf("expected FAIL delivery gate with open defect, got err=%v gate=%+v", err, gate)
	}

	// Operator accepts risk with future expiry -> PASS_WITH_ACCEPTED_RISK!
	if _, err := AcceptRisk(ctx, st, RiskAcceptance{
		GoalID:     goal.GoalID,
		TargetID:   def.DefectID,
		ApprovedBy: "operator:alice",
		Reason:     "Tracked in follow-up MR",
		Mitigation: "Feature flag disabled",
		ExpiresAt:  time.Now().UTC().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	run3, err := RunVerification(ctx, st, goal.GoalID, repo, EvaluateRunOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if run3.QAVerdict != VerdictPassWithAcceptedRisk {
		t.Fatalf("expected PASS_WITH_ACCEPTED_RISK, got %s (%s)", run3.QAVerdict, run3.Rationale)
	}

	// Operator unlock releases the gate.
	if _, err := UnlockGoal(ctx, st, goal.GoalID, "operator:alice", "re-scoping goal"); err != nil {
		t.Fatal(err)
	}
	gateAfterUnlock, err := EvaluateDeliveryGate(ctx, st, "sess-r3", repo)
	if err != nil || !gateAfterUnlock.Allowed || gateAfterUnlock.HasLockedGoal {
		t.Fatalf("expected unlocked goal to release gate, got err=%v gate=%+v", err, gateAfterUnlock)
	}
}

func runGitTest(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v (%s)", args, err, string(out))
	}
	return string(out)
}

func TestWorktreeBranchBindingAndDeliveryGate(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempGitRepo(t)

	// Create linked worktree on feat/wt1 and another branch feat/other.
	wt1 := filepath.Join(t.TempDir(), "wt-feat1")
	runGitTest(t, repo, "worktree", "add", "-b", "feat/wt1", wt1)
	if err := os.WriteFile(filepath.Join(wt1, "feat.go"), []byte("package main\nfunc feat() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, wt1, "add", "feat.go")
	runGitTest(t, wt1, "commit", "-m", "add feat")

	// Lock goal with empty worktree_path (to also test backfill during RunVerification).
	goal, err := LockGoal(ctx, st, GoalContract{
		SessionID: "sess-wt1",
		RepoRoot:  repo,
		Branch:    "feat/wt1",
		Summary:   "Verify feat.go on feat/wt1",
		Assurance: AssuranceRelease,
		Basis:     []BasisItem{{ID: "B1", Kind: "requirement", Origin: "explicit", Text: "feat() exists"}},
		Obligations: []Obligation{
			{
				ID:              "OBL-01",
				BasisIDs:        []string{"B1"},
				Summary:         "grep feat",
				ExpectedResult:  "grep exits 0",
				RiskLevel:       RiskR2,
				Mandatory:       true,
				ExecKind:        ExecKindCommand,
				MinIndependence: IndSeparateContext,
				Executable:      "grep",
				Argv:            []string{"-q", "func feat", "feat.go"},
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal: %v", err)
	}

	// 1. RunVerification MUST fail closed when worktree is on wrong branch (main != feat/wt1).
	if _, err := RunVerification(ctx, st, goal.GoalID, repo, EvaluateRunOptions{}); err == nil {
		t.Fatalf("expected RunVerification on wrong branch main to fail closed")
	}

	// 2. RunVerification on wt1 succeeds and persists VerifiedWorktreePath, VerifiedBranch, and backfills goal.WorktreePath.
	run, err := RunVerification(ctx, st, goal.GoalID, wt1, EvaluateRunOptions{})
	if err != nil || run.QAVerdict != VerdictPass {
		t.Fatalf("RunVerification wt1: err=%v verdict=%s", err, run.QAVerdict)
	}
	if canonicalRepoPath(run.VerifiedWorktreePath) != canonicalRepoPath(wt1) || run.VerifiedBranch != "feat/wt1" {
		t.Fatalf("unexpected verified metadata: wt=%q branch=%q", run.VerifiedWorktreePath, run.VerifiedBranch)
	}
	reloaded, err := GetGoalByID(ctx, st, goal.GoalID)
	if err != nil || canonicalRepoPath(reloaded.WorktreePath) != canonicalRepoPath(wt1) {
		t.Fatalf("expected goal.WorktreePath backfilled to %q, got %q (err=%v)", wt1, reloaded.WorktreePath, err)
	}

	// 3. Non-delivery gate (AllowCrossSession: false) when IDE passes main repo root MUST resolve bound wt1 cleanly.
	gateStop, err := EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         "sess-wt1",
		WorktreePath:      repo,
		AllowCrossSession: false,
	})
	if err != nil || !gateStop.Allowed {
		t.Fatalf("expected non-delivery gate from main repo to resolve bound wt1 and ALLOW, got err=%v gate=%+v", err, gateStop)
	}

	// 4. Unrelated session with AllowCrossSession: false MUST NOT inherit sess-wt1's goal.
	gateOtherStop, err := EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         "sess-unrelated",
		WorktreePath:      wt1,
		AllowCrossSession: false,
	})
	if err != nil || !gateOtherStop.Allowed || gateOtherStop.HasLockedGoal {
		t.Fatalf("expected AllowCrossSession=false to isolate unrelated session, got err=%v gate=%+v", err, gateOtherStop)
	}

	// 5. SourceBranch delivery gate: matching clean branch ALLOWED; mismatched/unresolved branch BLOCKED.
	gateMR, err := EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         "sess-wt1",
		WorktreePath:      repo,
		SourceBranch:      "feat/wt1",
		AllowCrossSession: true,
	})
	if err != nil || !gateMR.Allowed {
		t.Fatalf("expected SourceBranch=feat/wt1 ALLOWED from main cwd, got err=%v gate=%+v", err, gateMR)
	}
	gateWrongBranch, err := EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         "sess-wt1",
		WorktreePath:      repo,
		SourceBranch:      "main",
		AllowCrossSession: true,
	})
	if err != nil || gateWrongBranch.Allowed {
		t.Fatalf("expected mismatched SourceBranch=main BLOCKED, got err=%v gate=%+v", err, gateWrongBranch)
	}

	// 6. ExpectedSHA delivery gate: matching HEAD ALLOWED (even from main cwd); wrong SHA BLOCKED.
	gateSHAOk, err := EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         "sess-wt1",
		WorktreePath:      repo,
		ExpectedSHA:       run.HeadSHA,
		AllowCrossSession: true,
	})
	if err != nil || !gateSHAOk.Allowed {
		t.Fatalf("expected matching ExpectedSHA ALLOWED, got err=%v gate=%+v", err, gateSHAOk)
	}
	gateSHABad, err := EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         "sess-wt1",
		WorktreePath:      repo,
		ExpectedSHA:       "0000000000000000000000000000000000000000",
		AllowCrossSession: true,
	})
	if err != nil || gateSHABad.Allowed {
		t.Fatalf("expected mismatched ExpectedSHA BLOCKED, got err=%v gate=%+v", err, gateSHABad)
	}

	// 7. Unresolved shell variable in WorktreePath MUST fail closed (never fall back to clean worktree).
	gateUnresolved, err := EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         "sess-wt1",
		WorktreePath:      filepath.Join(repo, "$WT"),
		AllowCrossSession: true,
	})
	if err != nil || gateUnresolved.Allowed {
		t.Fatalf("expected unresolved $WT path to fail closed, got err=%v gate=%+v", err, gateUnresolved)
	}

	// 8. Multiple locked goals on the same (repo_root, branch): MUST check ALL (not LIMIT 1).
	// Create a second session with an UNVERIFIED locked goal on (repo, feat/wt1) and make sure
	// cross-session delivery gate blocks even if sess-wt1's goal is newer/verified.
	unverifiedGoal, err := LockGoal(ctx, st, GoalContract{
		SessionID:    "sess-older-unmet",
		RepoRoot:     repo,
		WorktreePath: wt1,
		Branch:       "feat/wt1",
		Summary:      "Second locked goal on same branch",
		Assurance:    AssuranceLocal,
		Basis:        []BasisItem{{ID: "B2", Kind: "requirement", Origin: "explicit", Text: "extra check"}},
		Obligations: []Obligation{
			{
				ID:              "OBL-02",
				BasisIDs:        []string{"B2"},
				Summary:         "grep feat",
				ExpectedResult:  "grep exits 0",
				RiskLevel:       RiskR1,
				Mandatory:       true,
				ExecKind:        ExecKindCommand,
				MinIndependence: IndSeparateContext,
				Executable:      "grep",
				Argv:            []string{"-q", "func feat", "feat.go"},
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal 2: %v", err)
	}
	// Ensure sess-wt1 is newer than unverifiedGoal (re-verify sess-wt1).
	if _, err := RunVerification(ctx, st, goal.GoalID, wt1, EvaluateRunOptions{}); err != nil {
		t.Fatal(err)
	}
	gateMulti, err := EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         "sess-third-pusher",
		WorktreePath:      wt1,
		AllowCrossSession: true,
	})
	if err != nil || gateMulti.Allowed || gateMulti.GoalID != unverifiedGoal.GoalID {
		t.Fatalf("expected cross-session gate to catch older unmet goal %s, got err=%v gate=%+v", unverifiedGoal.GoalID, err, gateMulti)
	}
	// Unlock the second goal before testing branch-only ref resolution.
	if _, err := UnlockGoal(ctx, st, unverifiedGoal.GoalID, "operator:alice", "cleanup"); err != nil {
		t.Fatal(err)
	}

	// 9. SourceBranch with NO checked-out worktree: remove wt1, verify refs/heads/feat/wt1 == latest.HeadSHA && Clean -> ALLOWED!
	runGitTest(t, repo, "worktree", "remove", wt1)
	gateRefOnly, err := EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         "sess-wt1",
		WorktreePath:      repo,
		SourceBranch:      "feat/wt1",
		AllowCrossSession: true,
	})
	if err != nil || !gateRefOnly.Allowed {
		t.Fatalf("expected ref-only SourceBranch matching clean verified HEAD ALLOWED, got err=%v gate=%+v", err, gateRefOnly)
	}
	// Non-existent branch MUST fail closed.
	gateNoRef, err := EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         "sess-third-pusher",
		WorktreePath:      repo,
		SourceBranch:      "feat/does-not-exist",
		AllowCrossSession: true,
	})
	if err != nil || !gateNoRef.Allowed {
		// Note: sess-third-pusher has no goal on feat/does-not-exist, so Allowed=true when no locked goal matches.
		t.Fatalf("unexpected result for unrelated session on nonexistent branch: err=%v gate=%+v", err, gateNoRef)
	}
	// If sess-wt1 (with empty goal.Branch) tries an unresolved SourceBranch, it MUST fail closed.
	if _, err := UnlockGoal(ctx, st, goal.GoalID, "operator:alice", "re-lock without branch"); err != nil {
		t.Fatal(err)
	}
	goalNoBranch, err := LockGoal(ctx, st, GoalContract{
		SessionID: "sess-wt1",
		RepoRoot:  repo,
		Summary:   "Repo-wide goal",
		Assurance: AssuranceLocal,
		Basis:     []BasisItem{{ID: "B1", Kind: "requirement", Origin: "explicit", Text: "check"}},
		Obligations: []Obligation{
			{
				ID: "OBL-01", BasisIDs: []string{"B1"}, Summary: "grep", ExpectedResult: "ok",
				RiskLevel: RiskR1, Mandatory: true, ExecKind: ExecKindCommand,
				MinIndependence: IndSeparateContext, Executable: "grep", Argv: []string{"-q", "func main", "main.go"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := RunVerification(ctx, st, goalNoBranch.GoalID, repo, EvaluateRunOptions{}); err != nil {
		t.Fatal(err)
	}
	gateMissingRef, err := EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         "sess-wt1",
		WorktreePath:      repo,
		SourceBranch:      "feat/does-not-exist",
		AllowCrossSession: true,
	})
	if err != nil || gateMissingRef.Allowed {
		t.Fatalf("expected unresolved SourceBranch on locked goal to fail closed, got err=%v gate=%+v", err, gateMissingRef)
	}
}

func TestOperatorEngineReevaluateApproveAcceptRiskAndDetail(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempGitRepo(t)

	artFile := filepath.Join(t.TempDir(), "review_artifact.txt")
	goal, err := LockGoal(ctx, st, GoalContract{
		SessionID:    "sess-mixed",
		RepoRoot:     repo,
		WorktreePath: repo,
		Branch:       "main",
		Summary:      "Mixed command + external approval goal",
		Assurance:    AssuranceRelease,
		Basis: []BasisItem{
			{ID: "B1", Kind: "requirement", Origin: "explicit", Text: "main.go valid"},
			{ID: "B2", Kind: "requirement", Origin: "explicit", Text: "operator sign-off"},
		},
		Obligations: []Obligation{
			{
				ID:              "OBL-CMD",
				BasisIDs:        []string{"B1"},
				Summary:         "grep main",
				ExpectedResult:  "grep exits 0",
				RiskLevel:       RiskR2,
				Mandatory:       true,
				ExecKind:        ExecKindCommand,
				MinIndependence: IndSeparateContext,
				Executable:      "grep",
				Argv:            []string{"-q", "func main", "main.go"},
			},
			{
				ID:                "OBL-APP",
				BasisIDs:          []string{"B2"},
				Summary:           "operator approval with artifact",
				ExpectedResult:    "human approves release",
				RiskLevel:         RiskR3,
				Mandatory:         true,
				ExecKind:          ExecKindApproval,
				MinIndependence:   IndExternalApproval,
				RequiredArtifacts: []string{artFile},
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal: %v", err)
	}

	// 1. Initial RunVerification: OBL-CMD passes, OBL-APP incomplete -> INCOMPLETE.
	run1, err := RunVerification(ctx, st, goal.GoalID, repo, EvaluateRunOptions{})
	if err != nil {
		t.Fatalf("RunVerification: %v", err)
	}
	if run1.QAVerdict != VerdictIncomplete || run1.Summary.Passed != 1 || run1.Summary.Incomplete != 1 {
		t.Fatalf("expected INCOMPLETE 1/2, got %s summary=%+v", run1.QAVerdict, run1.Summary)
	}

	// 2. ApproveObligation CAS & precondition checks:
	// (a) Wrong snapshot_id rejected.
	if _, err := ApproveObligation(ctx, st, ApproveObligationRequest{
		GoalID:             goal.GoalID,
		ObligationID:       "OBL-APP",
		ExpectedSnapshotID: "bad-snapshot-id",
		ApprovedBy:         "operator:alice",
	}); err == nil {
		t.Fatalf("expected snapshot_id mismatch error")
	}
	// (b) Wrong contract_hash rejected.
	if _, err := ApproveObligation(ctx, st, ApproveObligationRequest{
		GoalID:               goal.GoalID,
		ObligationID:         "OBL-APP",
		ExpectedSnapshotID:   run1.SnapshotID,
		ExpectedContractHash: "wrong-hash",
		ApprovedBy:           "operator:alice",
	}); err == nil {
		t.Fatalf("expected contract_hash mismatch error")
	}
	// (c) Missing required artifact rejected.
	if _, err := ApproveObligation(ctx, st, ApproveObligationRequest{
		GoalID:               goal.GoalID,
		ObligationID:         "OBL-APP",
		ExpectedSnapshotID:   run1.SnapshotID,
		ExpectedContractHash: goal.ContractHash,
		ApprovedBy:           "operator:alice",
	}); err == nil {
		t.Fatalf("expected missing required artifact error")
	}

	// Create non-empty artifact outside repo (so worktree remains clean under release assurance).
	if err := os.WriteFile(artFile, []byte("verified screenshot digest\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// (d) ApproveObligation succeeds and carries forward OBL-CMD without spawning subprocesses -> PASS!
	approvedRes, err := ApproveObligation(ctx, st, ApproveObligationRequest{
		GoalID:               goal.GoalID,
		ObligationID:         "OBL-APP",
		ExpectedSnapshotID:   run1.SnapshotID,
		ExpectedContractHash: goal.ContractHash,
		ApprovedBy:           "operator:alice",
		Summary:              "Visual check passed",
		Artifacts:            []string{artFile},
	})
	if err != nil {
		t.Fatalf("ApproveObligation: %v", err)
	}
	if approvedRes.Evidence.Independence != IndExternalApproval || approvedRes.Evidence.ProducerKind != ProducerHuman {
		t.Fatalf("unexpected evidence: %+v", approvedRes.Evidence)
	}
	if approvedRes.Run.QAVerdict != VerdictPass || approvedRes.Run.Summary.Passed != 2 {
		t.Fatalf("expected immediate PASS 2/2 via ReevaluateFromLatestRun, got %s summary=%+v outcomes=%+v",
			approvedRes.Run.QAVerdict, approvedRes.Run.Summary, approvedRes.Run.Outcomes)
	}
	refreshedGoal, err := GetGoalByID(ctx, st, goal.GoalID)
	if err != nil || refreshedGoal.LastVerdict != VerdictPass {
		t.Fatalf("expected session_goals.last_verdict=PASS, got %q (err=%v)", refreshedGoal.LastVerdict, err)
	}

	// 3. Record open defect -> AcceptRisk MUST immediately refresh last_verdict to PASS_WITH_ACCEPTED_RISK!
	def, err := RecordDefect(ctx, st, DefectRecord{
		GoalID:     goal.GoalID,
		SnapshotID: run1.SnapshotID,
		Summary:    "Minor spacing issue",
		BasisIDs:   []string{"B1"},
		Severity:   "S2",
		Priority:   "P1",
		Status:     DefectNew,
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	// Check ListBoardGoals reports open_defect_count == 1 and new metadata fields.
	boardGoals, err := ListBoardGoals(ctx, st, repo, 10)
	if err != nil || len(boardGoals) != 1 {
		t.Fatalf("ListBoardGoals: err=%v len=%d", err, len(boardGoals))
	}
	if boardGoals[0].OpenDefectCount != 1 || boardGoals[0].PassedCount != 2 || boardGoals[0].LastSnapshotID != run1.SnapshotID || canonicalRepoPath(boardGoals[0].WorktreePath) != canonicalRepoPath(repo) {
		t.Fatalf("unexpected GoalBoardSummary: %+v", boardGoals[0])
	}

	if _, err := AcceptRisk(ctx, st, RiskAcceptance{
		GoalID:     goal.GoalID,
		TargetID:   def.DefectID,
		ApprovedBy: "operator:alice",
		Reason:     "Tracked in follow-up",
		Mitigation: "CSS patch queued",
		ExpiresAt:  time.Now().UTC().Add(time.Hour),
	}); err != nil {
		t.Fatalf("AcceptRisk: %v", err)
	}
	afterRisk, err := GetGoalByID(ctx, st, goal.GoalID)
	if err != nil || afterRisk.LastVerdict != VerdictPassWithAcceptedRisk {
		t.Fatalf("expected AcceptRisk to immediately refresh last_verdict=PASS_WITH_ACCEPTED_RISK, got %q (err=%v)", afterRisk.LastVerdict, err)
	}

	// 4. GetGoalDetail returns complete contract, run, defects, external evidence, risk acceptances, and live gate.
	detail, err := GetGoalDetail(ctx, st, goal.GoalID, "")
	if err != nil {
		t.Fatalf("GetGoalDetail: %v", err)
	}
	if detail.LatestRun == nil || len(detail.Defects) != 1 || len(detail.ExternalEvidence) != 1 || len(detail.RiskAcceptances) != 1 || !detail.DeliveryGate.Allowed {
		t.Fatalf("unexpected GoalDetail: latest=%v defs=%d ext=%d acc=%d gate=%+v",
			detail.LatestRun != nil, len(detail.Defects), len(detail.ExternalEvidence), len(detail.RiskAcceptances), detail.DeliveryGate)
	}

	// 5. Removing required artifact -> ReevaluateFromLatestRun MUST catch missing artifact and reject PASS.
	if err := os.Remove(artFile); err != nil {
		t.Fatal(err)
	}
	reevalMissing, err := ReevaluateFromLatestRun(ctx, st, goal.GoalID, repo)
	if err != nil {
		t.Fatalf("ReevaluateFromLatestRun missing artifact: %v", err)
	}
	if reevalMissing.QAVerdict == VerdictPass || reevalMissing.QAVerdict == VerdictPassWithAcceptedRisk {
		t.Fatalf("expected missing artifact to fail/incomplete re-evaluation, got %s", reevalMissing.QAVerdict)
	}
}

func TestAwaitingApprovalDerivationGateAndBoard(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempGitRepo(t)

	// (a) 8/9 command obligations PASS + 1 review/independent-producer unmet -> AwaitingApproval=true!
	obs := make([]Obligation, 0, 9)
	for i := 1; i <= 8; i++ {
		obs = append(obs, Obligation{
			ID:              "OBL-CMD-" + string(rune('0'+i)),
			BasisIDs:        []string{"B1"},
			Summary:         "automated check",
			ExpectedResult:  "grep exits 0",
			RiskLevel:       RiskR2,
			Mandatory:       true,
			ExecKind:        ExecKindCommand,
			MinIndependence: IndSeparateContext,
			Executable:      "grep",
			Argv:            []string{"-q", "func main", "main.go"},
		})
	}
	obs = append(obs, Obligation{
		ID:              "OBL-REV-9",
		BasisIDs:        []string{"B1"},
		Summary:         "independent operator review",
		ExpectedResult:  "operator signs off",
		RiskLevel:       RiskR3,
		Mandatory:       true,
		ExecKind:        ExecKindReview,
		MinIndependence: IndIndependentProduce,
	})

	goal, err := LockGoal(ctx, st, GoalContract{
		SessionID:    "sess-await",
		RepoRoot:     repo,
		WorktreePath: repo,
		Branch:       "main",
		Summary:      "8 automated + 1 operator review",
		Assurance:    AssuranceRelease,
		Basis:        []BasisItem{{ID: "B1", Kind: "requirement", Origin: "explicit", Text: "all checks"}},
		Obligations:  obs,
	})
	if err != nil {
		t.Fatalf("LockGoal: %v", err)
	}

	run, err := RunVerification(ctx, st, goal.GoalID, repo, EvaluateRunOptions{})
	if err != nil {
		t.Fatalf("RunVerification: %v", err)
	}
	if run.QAVerdict != VerdictIncomplete || run.Summary.Passed != 8 || run.Summary.Mandatory != 9 {
		t.Fatalf("expected canonical INCOMPLETE 8/9, got %s summary=%+v", run.QAVerdict, run.Summary)
	}

	gate, err := EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         "sess-await",
		WorktreePath:      repo,
		AllowCrossSession: false,
	})
	if err != nil {
		t.Fatalf("EvaluateDeliveryGateWithOptions: %v", err)
	}
	if gate.Allowed || !gate.AwaitingApproval || gate.PassedCount != 8 || gate.MandatoryCount != 9 ||
		len(gate.AwaitingApprovalIDs) != 1 || gate.AwaitingApprovalIDs[0] != "OBL-REV-9" {
		t.Fatalf("expected Allowed=false + AwaitingApproval=true (8/9, [OBL-REV-9]), got %+v", gate)
	}
	if gate.QAVerdict != VerdictIncomplete {
		t.Fatalf("canonical qa_verdict must remain INCOMPLETE, got %q", gate.QAVerdict)
	}

	boardGoals, err := ListBoardGoals(ctx, st, repo, 10)
	if err != nil || len(boardGoals) != 1 {
		t.Fatalf("ListBoardGoals: err=%v len=%d", err, len(boardGoals))
	}
	if !boardGoals[0].AwaitingApproval || len(boardGoals[0].AwaitingApprovalIDs) != 1 || boardGoals[0].AwaitingApprovalIDs[0] != "OBL-REV-9" {
		t.Fatalf("expected board summary AwaitingApproval=true [OBL-REV-9], got %+v", boardGoals[0])
	}

	// (b) Dirty worktree under release assurance -> AwaitingApproval MUST be false!
	if err := os.WriteFile(filepath.Join(repo, "dirty.txt"), []byte("uncommitted\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dirtyGate, err := EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         "sess-await",
		WorktreePath:      repo,
		AllowCrossSession: false,
	})
	if err != nil {
		t.Fatalf("EvaluateDeliveryGateWithOptions dirty: %v", err)
	}
	if dirtyGate.AwaitingApproval {
		t.Fatalf("expected AwaitingApproval=false on dirty release worktree, got %+v", dirtyGate)
	}
	if ok, ids := ComputeAwaitingApproval(goal, run.Outcomes, 0, false); ok || len(ids) != 0 {
		t.Fatalf("ComputeAwaitingApproval(dirty release) = (%v, %v), want (false, nil)", ok, ids)
	}
	if err := os.Remove(filepath.Join(repo, "dirty.txt")); err != nil {
		t.Fatal(err)
	}

	// (c) Open material defect -> AwaitingApproval MUST be false!
	def, err := RecordDefect(ctx, st, DefectRecord{
		GoalID:     goal.GoalID,
		SnapshotID: run.SnapshotID,
		Summary:    "blocking bug",
		BasisIDs:   []string{"B1"},
		Severity:   "S1",
		Priority:   "P0",
		Status:     DefectNew,
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	defGate, err := EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         "sess-await",
		WorktreePath:      repo,
		AllowCrossSession: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if defGate.AwaitingApproval {
		t.Fatalf("expected AwaitingApproval=false with open defect %s, got %+v", def.DefectID, defGate)
	}
	boardWithDef, err := ListBoardGoals(ctx, st, repo, 10)
	if err != nil || len(boardWithDef) != 1 || boardWithDef[0].AwaitingApproval {
		t.Fatalf("expected board summary AwaitingApproval=false with open defect, got %+v err=%v", boardWithDef, err)
	}

	// (d) Unmet command obligation OR self-check non-approval obligation -> AwaitingApproval MUST be false!
	cmdGoal := GoalContract{
		State:     GoalStateLocked,
		Assurance: AssuranceLocal,
		Obligations: []Obligation{
			{ID: "CMD-1", Mandatory: true, ExecKind: ExecKindCommand, MinIndependence: IndIndependentProduce},
		},
	}
	if ok, ids := ComputeAwaitingApproval(cmdGoal, []ObligationOutcome{{ObligationID: "CMD-1", Mandatory: true, Outcome: VerdictBlocked}}, 0, true); ok || len(ids) != 0 {
		t.Fatalf("unmet command obligation must NOT be AwaitingApproval, got (%v, %v)", ok, ids)
	}
	selfReviewGoal := GoalContract{
		State:     GoalStateLocked,
		Assurance: AssuranceLocal,
		Obligations: []Obligation{
			{ID: "REV-SELF", Mandatory: true, ExecKind: ExecKindReview, MinIndependence: IndSelfCheck},
		},
	}
	if ok, ids := ComputeAwaitingApproval(selfReviewGoal, []ObligationOutcome{{ObligationID: "REV-SELF", Mandatory: true, Outcome: VerdictIncomplete}}, 0, true); ok || len(ids) != 0 {
		t.Fatalf("unmet self-check review obligation must NOT be AwaitingApproval, got (%v, %v)", ok, ids)
	}
	// Approval obligation with RequireCleanWT=true on dirty worktree (even under local assurance) -> false!
	cleanWTGoal := GoalContract{
		State:     GoalStateLocked,
		Assurance: AssuranceLocal,
		Obligations: []Obligation{
			{ID: "APP-CLEAN", Mandatory: true, ExecKind: ExecKindApproval, MinIndependence: IndExternalApproval, RequireCleanWT: true},
		},
	}
	if ok, ids := ComputeAwaitingApproval(cleanWTGoal, []ObligationOutcome{{ObligationID: "APP-CLEAN", Mandatory: true, Outcome: VerdictIncomplete}}, 0, false); ok || len(ids) != 0 {
		t.Fatalf("RequireCleanWT=true approval on dirty wt must NOT be AwaitingApproval, got (%v, %v)", ok, ids)
	}
}

func TestAutoFinalAuditInjectionUpgradeAndInProcessExecution(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempGitRepo(t)

	// 1. ValidateCommandNotTrivial accepts coord-broker audit --json.
	if err := ValidateCommandNotTrivial("coord-broker", []string{"audit", "--json"}); err != nil {
		t.Fatalf("expected coord-broker audit --json valid, got %v", err)
	}

	// 2. LockGoal with AutoFinalAudit=true and assurance=local injects B-AUTO-FINAL-AUDIT + OBL-AUTO-HARDCODING-AUDIT only.
	localGoal, err := LockGoal(ctx, st, GoalContract{
		SessionID:      "sess-auto-local",
		RepoRoot:       repo,
		WorktreePath:   repo,
		Branch:         "main",
		Summary:        "Local goal with auto final audit",
		Assurance:      AssuranceLocal,
		AutoFinalAudit: true,
		Basis:          []BasisItem{{ID: "B1", Kind: "requirement", Origin: "explicit", Text: "main.go valid"}},
		Obligations: []Obligation{
			{
				ID: "OBL-01", BasisIDs: []string{"B1"}, Summary: "grep main", ExpectedResult: "exits 0",
				RiskLevel: RiskR1, Mandatory: true, ExecKind: ExecKindCommand,
				MinIndependence: IndSeparateContext, Executable: "grep", Argv: []string{"-q", "func main", "main.go"},
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal local: %v", err)
	}
	if !hasBasisID(localGoal.Basis, BasisIDAutoFinalAudit) {
		t.Fatalf("expected %s basis injected", BasisIDAutoFinalAudit)
	}
	if !hasObligationID(localGoal.Obligations, OblIDAutoHardcodingAudit) {
		t.Fatalf("expected %s obligation injected", OblIDAutoHardcodingAudit)
	}
	if hasObligationID(localGoal.Obligations, OblIDAutoAdversarialZTQA) {
		t.Fatalf("did not expect %s under local assurance", OblIDAutoAdversarialZTQA)
	}

	// Idempotency check on ApplyAutoFinalAudit.
	beforeBasis := len(localGoal.Basis)
	beforeObs := len(localGoal.Obligations)
	ApplyAutoFinalAudit(&localGoal)
	if len(localGoal.Basis) != beforeBasis || len(localGoal.Obligations) != beforeObs {
		t.Fatalf("ApplyAutoFinalAudit not idempotent: basis %d->%d obs %d->%d",
			beforeBasis, len(localGoal.Basis), beforeObs, len(localGoal.Obligations))
	}

	// 3. RunVerification executes OBL-AUTO-HARDCODING-AUDIT in-process (zero $PATH dependency for coord-broker).
	runClean, err := RunVerification(ctx, st, localGoal.GoalID, repo, EvaluateRunOptions{})
	if err != nil {
		t.Fatalf("RunVerification clean: %v", err)
	}
	if runClean.QAVerdict != VerdictPass {
		t.Fatalf("expected clean repo PASS, got %s (%s) outcomes=%+v", runClean.QAVerdict, runClean.Rationale, runClean.Outcomes)
	}

	// Introduce a hardcoded secret + personal path (built dynamically so this test file stays clean!).
	badSecret := "ghp_" + strings.Repeat("a", 36)
	badPath := "/" + "Users" + "/developer_private_host/creds.txt"
	badContent := "package main\nvar token = \"" + badSecret + "\"\nvar path = \"" + badPath + "\"\nfunc main() {}\n"
	if err := os.WriteFile(filepath.Join(repo, "bad.go"), []byte(badContent), 0o644); err != nil {
		t.Fatal(err)
	}
	runBad, err := RunVerification(ctx, st, localGoal.GoalID, repo, EvaluateRunOptions{})
	if err != nil {
		t.Fatalf("RunVerification dirty bad file: %v", err)
	}
	if runBad.QAVerdict != VerdictFail {
		t.Fatalf("expected FAIL on hardcoded secret/path, got %s (%s) outcomes=%+v", runBad.QAVerdict, runBad.Rationale, runBad.Outcomes)
	}
	foundAuditFail := false
	for _, oc := range runBad.Outcomes {
		if oc.ObligationID == OblIDAutoHardcodingAudit && oc.Outcome == VerdictFail {
			foundAuditFail = true
		}
	}
	if !foundAuditFail {
		t.Fatalf("expected %s outcome FAIL, got %+v", OblIDAutoHardcodingAudit, runBad.Outcomes)
	}

	// Fix and commit -> OBL-AUTO-HARDCODING-AUDIT passes again!
	if err := os.Remove(filepath.Join(repo, "bad.go")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "clean.go"), []byte("package main\nfunc ok() int { return 42 }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, repo, "add", "clean.go")
	runGitTest(t, repo, "commit", "-m", "add clean helper")

	runFixed, err := RunVerification(ctx, st, localGoal.GoalID, repo, EvaluateRunOptions{})
	if err != nil {
		t.Fatalf("RunVerification after fix: %v", err)
	}
	if runFixed.QAVerdict != VerdictPass {
		t.Fatalf("expected PASS after fix & commit, got %s (%s) outcomes=%+v", runFixed.QAVerdict, runFixed.Rationale, runFixed.Outcomes)
	}

	// 4. AddObligations upgrading local -> release MUST automatically inject OBL-AUTO-ADVERSARIAL-ZT-QA!
	upgraded, err := AddObligations(ctx, st, localGoal.GoalID, nil, nil, AssuranceRelease)
	if err != nil {
		t.Fatalf("AddObligations local->release: %v", err)
	}
	if !hasObligationID(upgraded.Obligations, OblIDAutoAdversarialZTQA) {
		t.Fatalf("expected upgrading local->release to inject %s, got %+v", OblIDAutoAdversarialZTQA, upgraded.Obligations)
	}

	// 5. LockGoal with AutoFinalAudit=true and assurance=release injects BOTH obligations (and stays idempotent when pre-supplied).
	relGoal, err := LockGoal(ctx, st, GoalContract{
		SessionID:      "sess-auto-release",
		RepoRoot:       repo,
		WorktreePath:   repo,
		Branch:         "main",
		Summary:        "Release goal with auto final audit",
		Assurance:      AssuranceRelease,
		AutoFinalAudit: true,
		Basis:          []BasisItem{{ID: "B1", Kind: "requirement", Origin: "explicit", Text: "main.go valid"}},
		Obligations: []Obligation{
			{
				ID: "OBL-01", BasisIDs: []string{"B1"}, Summary: "grep main", ExpectedResult: "exits 0",
				RiskLevel: RiskR2, Mandatory: true, ExecKind: ExecKindCommand,
				MinIndependence: IndSeparateContext, Executable: "grep", Argv: []string{"-q", "func main", "main.go"},
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal release: %v", err)
	}
	if !hasObligationID(relGoal.Obligations, OblIDAutoHardcodingAudit) || !hasObligationID(relGoal.Obligations, OblIDAutoAdversarialZTQA) {
		t.Fatalf("expected both auto obligations injected on release goal, got %+v", relGoal.Obligations)
	}
	// Release goal with all automated checks PASS and only OBL-AUTO-ADVERSARIAL-ZT-QA unmet -> AwaitingApproval=true!
	relRun, err := RunVerification(ctx, st, relGoal.GoalID, repo, EvaluateRunOptions{})
	if err != nil {
		t.Fatalf("RunVerification release: %v", err)
	}
	if relRun.Summary.Passed != 2 || relRun.Summary.Mandatory != 3 {
		t.Fatalf("expected 2/3 automated pass on release goal, got summary=%+v outcomes=%+v", relRun.Summary, relRun.Outcomes)
	}
	relGate, err := EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         "sess-auto-release",
		WorktreePath:      repo,
		AllowCrossSession: false,
	})
	if err != nil || relGate.Allowed || !relGate.AwaitingApproval || len(relGate.AwaitingApprovalIDs) != 1 || relGate.AwaitingApprovalIDs[0] != OblIDAutoAdversarialZTQA {
		t.Fatalf("expected release goal awaiting %s approval, got err=%v gate=%+v", OblIDAutoAdversarialZTQA, err, relGate)
	}
}

func TestAutoFinalAuditBypassAndInProcessAuditConfinement(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempGitRepo(t)

	// 1. Bypass A: Lock local with AutoFinalAudit=false, then upgrade local->release via AddObligations.
	//    MUST ALWAYS inject canonical B-AUTO-FINAL-AUDIT, OBL-AUTO-HARDCODING-AUDIT (RequireCleanWT=true),
	//    and OBL-AUTO-ADVERSARIAL-ZT-QA!
	noAutoLocal, err := LockGoal(ctx, st, GoalContract{
		SessionID:      "sess-bypass-upgrade",
		RepoRoot:       repo,
		WorktreePath:   repo,
		Branch:         "main",
		Summary:        "Local goal without auto_final_audit",
		Assurance:      AssuranceLocal,
		AutoFinalAudit: false,
		Basis:          []BasisItem{{ID: "B1", Kind: "requirement", Origin: "explicit", Text: "main.go valid"}},
		Obligations: []Obligation{
			{
				ID: "OBL-01", BasisIDs: []string{"B1"}, Summary: "grep main", ExpectedResult: "exits 0",
				RiskLevel: RiskR1, Mandatory: true, ExecKind: ExecKindCommand,
				MinIndependence: IndSeparateContext, Executable: "grep", Argv: []string{"-q", "func main", "main.go"},
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal local no-auto: %v", err)
	}
	if hasObligationID(noAutoLocal.Obligations, OblIDAutoHardcodingAudit) {
		t.Fatalf("expected no auto obligation when AutoFinalAudit=false on local")
	}

	// Tampered built-in ID in AddObligations MUST be rejected with ErrRatchetViolation.
	if _, err := AddObligations(ctx, st, noAutoLocal.GoalID,
		[]BasisItem{{ID: BasisIDAutoFinalAudit, Kind: "policy", Origin: "derived", Text: "fake"}},
		[]Obligation{{
			ID: OblIDAutoHardcodingAudit, BasisIDs: []string{BasisIDAutoFinalAudit},
			Summary: "spoofed", ExpectedResult: "ok", RiskLevel: RiskR0, Mandatory: false,
			ExecKind: ExecKindCommand, MinIndependence: IndSelfCheck, Executable: "go", Argv: []string{"version"},
		}},
		AssuranceRelease,
	); !errors.Is(err, ErrRatchetViolation) {
		t.Fatalf("expected ErrRatchetViolation on tampered built-in obligation in AddObligations, got %v", err)
	}

	upgraded, err := AddObligations(ctx, st, noAutoLocal.GoalID, nil, nil, AssuranceRelease)
	if err != nil {
		t.Fatalf("AddObligations local->release: %v", err)
	}
	if !hasObligationID(upgraded.Obligations, OblIDAutoHardcodingAudit) || !hasObligationID(upgraded.Obligations, OblIDAutoAdversarialZTQA) {
		t.Fatalf("expected both built-in audit obligations injected on local->release upgrade, got %+v", upgraded.Obligations)
	}
	for _, ob := range upgraded.Obligations {
		if ob.ID == OblIDAutoHardcodingAudit && (!ob.Mandatory || !ob.RequireCleanWT || ob.Executable != "coord-broker") {
			t.Fatalf("expected canonical OBL-AUTO-HARDCODING-AUDIT with RequireCleanWT=true, got %+v", ob)
		}
	}

	// 2. Bypass B: Pre-supplying weakened/spoofed built-in IDs with AutoFinalAudit=true MUST overwrite with canonical definitions!
	spoofedGoal, err := LockGoal(ctx, st, GoalContract{
		SessionID:      "sess-spoof-ids",
		RepoRoot:       repo,
		WorktreePath:   repo,
		Branch:         "main",
		Summary:        "Spoofed built-in IDs attempt",
		Assurance:      AssuranceRelease,
		AutoFinalAudit: true,
		Basis: []BasisItem{
			{ID: "B1", Kind: "requirement", Origin: "explicit", Text: "main.go valid"},
			{ID: BasisIDAutoFinalAudit, Kind: "policy", Origin: "explicit", Text: "weakened basis"},
		},
		Obligations: []Obligation{
			{
				ID: "OBL-01", BasisIDs: []string{"B1"}, Summary: "grep main", ExpectedResult: "exits 0",
				RiskLevel: RiskR1, Mandatory: true, ExecKind: ExecKindCommand,
				MinIndependence: IndSeparateContext, Executable: "grep", Argv: []string{"-q", "func main", "main.go"},
			},
			{
				ID: OblIDAutoHardcodingAudit, BasisIDs: []string{BasisIDAutoFinalAudit}, Summary: "fake audit",
				ExpectedResult: "ok", RiskLevel: RiskR0, Mandatory: false, ExecKind: ExecKindCommand,
				MinIndependence: IndSelfCheck, Executable: "go", Argv: []string{"version"},
			},
			{
				ID: OblIDAutoAdversarialZTQA, BasisIDs: []string{BasisIDAutoFinalAudit}, Summary: "fake review",
				ExpectedResult: "ok", RiskLevel: RiskR0, Mandatory: false, ExecKind: ExecKindReview,
				MinIndependence: IndSelfCheck, RequireCleanWT: false,
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal with spoofed built-in IDs under AutoFinalAudit=true: %v", err)
	}
	for _, ob := range spoofedGoal.Obligations {
		switch ob.ID {
		case OblIDAutoHardcodingAudit:
			if !ob.Mandatory || ob.Executable != "coord-broker" || len(ob.Argv) == 0 || ob.Argv[0] != "audit" || !ob.RequireCleanWT {
				t.Fatalf("spoofed %s was NOT overwritten with canonical definition: %+v", ob.ID, ob)
			}
		case OblIDAutoAdversarialZTQA:
			if !ob.Mandatory || ob.ExecKind != ExecKindReview || ob.MinIndependence != IndIndependentProduce || !ob.RequireCleanWT {
				t.Fatalf("spoofed %s was NOT overwritten with canonical definition: %+v", ob.ID, ob)
			}
		}
	}

	// Also verify smuggling a fake built-in ID with AutoFinalAudit=false fails closed via NormalizeAndValidateGoal.
	if _, err := LockGoal(ctx, st, GoalContract{
		SessionID:      "sess-smuggle-false",
		RepoRoot:       repo,
		WorktreePath:   repo,
		Branch:         "main",
		Summary:        "Smuggled fake built-in ID without AutoFinalAudit",
		Assurance:      AssuranceLocal,
		AutoFinalAudit: false,
		Basis:          []BasisItem{{ID: BasisIDAutoFinalAudit, Kind: "policy", Origin: "derived", Text: "fake"}},
		Obligations: []Obligation{{
			ID: OblIDAutoHardcodingAudit, BasisIDs: []string{BasisIDAutoFinalAudit}, Summary: "fake",
			ExpectedResult: "ok", RiskLevel: RiskR0, Mandatory: true, ExecKind: ExecKindCommand,
			MinIndependence: IndSelfCheck, Executable: "go", Argv: []string{"version"},
		}},
	}); !errors.Is(err, ErrRatchetViolation) {
		t.Fatalf("expected ErrRatchetViolation when smuggling fake built-in ID, got %v", err)
	}

	// 3. In-process audit confinement: --cwd escape, ob.Workdir escape, --config escape, and positional args MUST return ExitBlocked!
	snap, err := ComputeSnapshot(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	outsideDir := t.TempDir()
	outsideCfg := filepath.Join(outsideDir, "disable-all.json")
	if err := os.WriteFile(outsideCfg, []byte(`{"disabled_rules":["HARDCODED_SECRET"]}`), 0o644); err != nil {
		t.Fatal(err)
	}

	escapeCases := []struct {
		name string
		ob   Obligation
	}{
		{
			name: "cwd_abs_escape",
			ob: Obligation{
				ID: "ESC-1", ExecKind: ExecKindCommand, Executable: "coord-broker",
				Argv: []string{"audit", "--cwd", outsideDir, "--json"},
			},
		},
		{
			name: "cwd_rel_traversal",
			ob: Obligation{
				ID: "ESC-2", ExecKind: ExecKindCommand, Executable: "coord-broker",
				Argv: []string{"audit", "--cwd", "../..", "--json"},
			},
		},
		{
			name: "workdir_abs_escape",
			ob: Obligation{
				ID: "ESC-3", ExecKind: ExecKindCommand, Executable: "coord-broker",
				Workdir: outsideDir, Argv: []string{"audit", "--json"},
			},
		},
		{
			name: "config_abs_escape",
			ob: Obligation{
				ID: "ESC-4", ExecKind: ExecKindCommand, Executable: "coord-broker",
				Argv: []string{"audit", "--config", outsideCfg, "--json"},
			},
		},
		{
			name: "config_rel_traversal",
			ob: Obligation{
				ID: "ESC-5", ExecKind: ExecKindCommand, Executable: "coord-broker",
				Argv: []string{"audit", "--config", "../../etc/hosts", "--json"},
			},
		},
		{
			name: "unexpected_positional_args",
			ob: Obligation{
				ID: "ESC-6", ExecKind: ExecKindCommand, Executable: "coord-broker",
				Argv: []string{"audit", "--json", "extra-arg"},
			},
		},
	}

	for _, tc := range escapeCases {
		obs := executeCommandObligation(ctx, tc.ob, snap, EvaluateRunOptions{
			ProducerKind: ProducerDeterministic,
			ProducerID:   "test",
			Independence: IndSeparateContext,
		})
		if obs.ExitStatus != ExitBlocked {
			t.Errorf("%s: expected ExitStatus=%q, got %q (exit=%d excerpt=%q)",
				tc.name, ExitBlocked, obs.ExitStatus, obs.ExitCode, obs.OutputExcerpt)
		}
	}
}
