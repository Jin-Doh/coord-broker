package policy

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

func openTestStore(t *testing.T) (*store.Store, string) {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "broker.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st, dir
}

func TestAxioms(t *testing.T) {
	protected := []string{
		"constitution.yaml",
		"services/api/constitution.yaml",
		"internal/policy/engine.go",
		"internal/hooks/guard.go",
		".coord-train.toml",
		".gitlab-ci.yml",
		".github/workflows/deploy.yml",
		"infra/secrets/policies/admin.hcl",
		"k8s/prod/rbac/clusterrole.yaml",
		"../escape.go",
		"/etc/passwd",
	}
	for _, p := range protected {
		if err := CheckNoSelfAmendment([]string{p}); err == nil {
			t.Errorf("expected path %q to be blocked by NO_SELF_AMENDMENT", p)
		}
	}
	allowed := []string{"internal/train/engine.go", "cmd/app/main.go", "web/src/App.tsx"}
	if err := CheckNoSelfAmendment(allowed); err != nil {
		t.Errorf("expected normal paths allowed, got: %v", err)
	}

	if err := CheckZeroSecretExfil([]byte("Authorization: Bearer supersecretvalue12345")); !errors.Is(err, ErrSecretExfil) {
		t.Errorf("expected ErrSecretExfil for bearer token, got %v", err)
	}
	if err := CheckZeroSecretExfil([]byte("token=hvs.CAESIJ0123456789abcdefghijk")); !errors.Is(err, ErrSecretExfil) {
		t.Errorf("expected ErrSecretExfil for vault token, got %v", err)
	}
	for _, sample := range []string{
		"github_pat_" + "11ABCDEFG0123456789_abcdefghijklmnop",
		"ghp_" + "0123456789abcdefghijklmnopqrstuvwxyz",
		"glpat-" + "0123456789abcdefghij",
		"sk-" + "0123456789abcdefghijklmnop",
		"-----BEGIN OPENSSH " + "PRIVATE KEY-----",
	} {
		if err := CheckZeroSecretExfil([]byte(sample)); !errors.Is(err, ErrSecretExfil) {
			t.Errorf("expected ErrSecretExfil for secret pattern %q, got %v", sample[:8], err)
		}
	}
	if err := CheckZeroSecretExfil([]byte("func Add(a, b int) int { return a + b }")); err != nil {
		t.Errorf("expected clean code allowed, got %v", err)
	}

	badSQLs := []string{
		"DROP TABLE users;",
		"ALTER TABLE orders DROP COLUMN legacy_id;",
		"TRUNCATE sessions;",
		"DELETE FROM audit_logs;",
		"DROP SCHEMA public;",
	}
	for _, q := range badSQLs {
		if bad, _ := ContainsDestructiveSQL(q); !bad {
			t.Errorf("expected destructive SQL detected: %q", q)
		}
	}
	if bad, _ := ContainsDestructiveSQL("DELETE FROM sessions WHERE expired = true;"); bad {
		t.Errorf("expected scoped DELETE WITH WHERE allowed")
	}
}

func TestKillSwitchAndSafeHalt(t *testing.T) {
	ctx := context.Background()
	st, dir := openTestStore(t)
	opKP, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	otherKP, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	sentinel := filepath.Join(dir, "KILL_SENTINEL")
	eng, err := New(st, Config{
		OperatorPub:  opKP.Public,
		SentinelPath: sentinel,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Initially allowed.
	if err := eng.CheckAllowed(ctx, model.KillLevelFreezeAutonomy); err != nil {
		t.Fatalf("expected initially allowed: %v", err)
	}

	// Trigger Level 1 freezes autonomy but allows level-2-gated mutations check.
	ks, err := eng.TriggerKill(ctx, model.KillLevelFreezeAutonomy, "noisy alerts", "operator")
	if err != nil {
		t.Fatal(err)
	}
	if ks.Level != model.KillLevelFreezeAutonomy || ks.KillEpoch != 1 {
		t.Fatalf("unexpected ks: %+v", ks)
	}
	if err := eng.CheckAllowed(ctx, model.KillLevelFreezeAutonomy); !errors.Is(err, ErrKillSwitchOpen) {
		t.Fatalf("expected autonomy blocked at L1, got %v", err)
	}
	if err := eng.CheckAllowed(ctx, model.KillLevelFreezeMutations); err != nil {
		t.Fatalf("expected mutations allowed at L1, got %v", err)
	}

	// Wrong signature rejected on Unkill.
	badReq, _ := SignKillControlRequest(otherKP.Private, KillControlRequest{
		Action: "unkill", Nonce: "n1", TargetLevel: model.KillLevelNone,
		KillEpoch: ks.KillEpoch, IssuedAt: now, ExpiresAt: now.Add(time.Minute),
	})
	if _, err := eng.Unkill(ctx, badReq); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature, got %v", err)
	}

	// Valid Unkill succeeds once, replay fails.
	goodReq, _ := SignKillControlRequest(opKP.Private, KillControlRequest{
		Action: "unkill", Nonce: "n-unkill-1", TargetLevel: model.KillLevelNone,
		KillEpoch: ks.KillEpoch, IssuedAt: now, ExpiresAt: now.Add(time.Minute),
	})
	ks, err = eng.Unkill(ctx, goodReq)
	if err != nil {
		t.Fatalf("Unkill failed: %v", err)
	}
	if ks.Level != model.KillLevelNone {
		t.Fatalf("expected level 0, got %d", ks.Level)
	}
	// Replay with same nonce must fail even with bumped epoch or exact replay.
	if _, err := eng.Unkill(ctx, goodReq); err == nil {
		t.Fatalf("expected replay failure")
	}

	// Latch SAFE_HALT -> Unkill refuses to clear it.
	ks, err = eng.LatchSafeHalt(ctx, "canary rollback", "healer")
	if err != nil {
		t.Fatal(err)
	}
	if !ks.SafeHalt {
		t.Fatalf("expected SafeHalt=true")
	}
	unkillAttempt, _ := SignKillControlRequest(opKP.Private, KillControlRequest{
		Action: "unkill", Nonce: "n-unkill-2", TargetLevel: model.KillLevelNone,
		KillEpoch: ks.KillEpoch, IssuedAt: now, ExpiresAt: now.Add(time.Minute),
	})
	if _, err := eng.Unkill(ctx, unkillAttempt); !errors.Is(err, ErrSafeHaltActive) {
		t.Fatalf("expected ErrSafeHaltActive, got %v", err)
	}

	// Read-only sentinel overrides everything even during ResetSafeHalt.
	if err := os.WriteFile(sentinel, []byte("halt"), 0o400); err != nil {
		t.Fatal(err)
	}
	if err := eng.CheckAllowed(ctx, model.KillLevelFreezeAutonomy); !errors.Is(err, ErrSentinelActive) {
		t.Fatalf("expected ErrSentinelActive, got %v", err)
	}
	resetReq, _ := SignKillControlRequest(opKP.Private, KillControlRequest{
		Action: "reset_safe_halt", Nonce: "n-reset-1", TargetLevel: model.KillLevelNone,
		KillEpoch: ks.KillEpoch, IssuedAt: now, ExpiresAt: now.Add(time.Minute),
	})
	if _, err := eng.ResetSafeHalt(ctx, resetReq); !errors.Is(err, ErrSentinelActive) {
		t.Fatalf("expected sentinel to block ResetSafeHalt, got %v", err)
	}
	_ = os.Remove(sentinel)

	// After sentinel removal, signed ResetSafeHalt clears latch.
	ks, err = eng.ResetSafeHalt(ctx, resetReq)
	if err != nil {
		t.Fatalf("ResetSafeHalt failed: %v", err)
	}
	if ks.SafeHalt || ks.Level != model.KillLevelNone {
		t.Fatalf("expected cleared state, got %+v", ks)
	}
	// Nonce replay on ResetSafeHalt blocked.
	replayReset, _ := SignKillControlRequest(opKP.Private, KillControlRequest{
		Action: "reset_safe_halt", Nonce: "n-reset-1", TargetLevel: model.KillLevelNone,
		KillEpoch: ks.KillEpoch, IssuedAt: now, ExpiresAt: now.Add(time.Minute),
	})
	if _, err := eng.ResetSafeHalt(ctx, replayReset); !errors.Is(err, ErrNonceReplayed) {
		t.Fatalf("expected ErrNonceReplayed, got %v", err)
	}
}

func TestDelegationLeaseVerification(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	opKP, _ := crypto.GenerateKeyPair()
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	eng, _ := New(st, Config{OperatorPub: opKP.Public, Now: func() time.Time { return now }})

	baseLease := model.SignedDelegationLease{
		LeaseID:     "lease-1",
		RepoUID:     "repo-abc",
		Services:    []string{"api"},
		PolicyEpoch: 0,
		KillEpoch:   0,
		MaxRollouts: 2,
		MaxDiffLOC:  200,
		IssuedAt:    now,
		ExpiresAt:   now.Add(12 * time.Hour),
	}
	signed, err := SignDelegationLease(opKP.Private, baseLease)
	if err != nil {
		t.Fatal(err)
	}
	okAction := LeaseAction{
		RepoUID: "repo-abc", RepoRoot: "/repo", SessionID: "sess-1",
		Services: []string{"api"}, TouchedPaths: []string{"internal/api/handler.go"},
		DiffLOC: 50, RolloutCount: 0,
	}
	if err := eng.VerifyDelegationLease(ctx, signed, okAction); err != nil {
		t.Fatalf("expected valid lease: %v", err)
	}

	// TTL > 12h rejected.
	longLease, _ := SignDelegationLease(opKP.Private, model.SignedDelegationLease{
		LeaseID: "lease-long", RepoUID: "repo-abc", MaxRollouts: 1,
		IssuedAt: now, ExpiresAt: now.Add(13 * time.Hour),
	})
	if err := eng.VerifyDelegationLease(ctx, longLease, okAction); !errors.Is(err, ErrLeaseTTLTooLong) {
		t.Fatalf("expected ErrLeaseTTLTooLong, got %v", err)
	}

	// max_rollouts > 2 rejected.
	tooMany, _ := SignDelegationLease(opKP.Private, model.SignedDelegationLease{
		LeaseID: "lease-roll", RepoUID: "repo-abc", MaxRollouts: 3,
		IssuedAt: now, ExpiresAt: now.Add(2 * time.Hour),
	})
	if err := eng.VerifyDelegationLease(ctx, tooMany, okAction); !errors.Is(err, ErrLeaseRolloutLimit) {
		t.Fatalf("expected ErrLeaseRolloutLimit, got %v", err)
	}

	// Protected path blocked.
	badPath := okAction
	badPath.TouchedPaths = []string{".gitlab-ci.yml"}
	if err := eng.VerifyDelegationLease(ctx, signed, badPath); !errors.Is(err, ErrSelfAmendment) {
		t.Fatalf("expected ErrSelfAmendment, got %v", err)
	}

	// Destructive SQL blocked.
	badSQL := okAction
	badSQL.SQLDiff = "DROP TABLE invoices;"
	if err := eng.VerifyDelegationLease(ctx, signed, badSQL); !errors.Is(err, ErrDestructiveSQL) {
		t.Fatalf("expected ErrDestructiveSQL, got %v", err)
	}

	// Block-severity invariant override invalidates the lease!
	_, err = st.DB().Exec(`
		INSERT INTO invariants (id, fingerprint, repo_root, owner_session, severity, kind, expires_at, created_at, updated_at)
		VALUES ('inv-1', 'fp-1', '/repo', 'sess-1', 'block', 'pattern_guard', ?, ?, ?)`,
		formatTime(now.Add(time.Hour)), formatTime(now), formatTime(now))
	if err != nil {
		t.Fatal(err)
	}
	_, err = st.DB().Exec(`
		INSERT INTO invariant_overrides (invariant_id, verified_session_id, file_path, tree_oid, reason, created_at)
		VALUES ('inv-1', 'sess-1', 'a.go', 'tree1', 'urgent', ?)`, formatTime(now.Add(time.Minute)))
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.VerifyDelegationLease(ctx, signed, okAction); !errors.Is(err, ErrLeaseInvalidated) {
		t.Fatalf("expected ErrLeaseInvalidated after block override, got %v", err)
	}
	// Stays invalidated even if override query context changes.
	otherSess := okAction
	otherSess.SessionID = "sess-2"
	if err := eng.VerifyDelegationLease(ctx, signed, otherSess); !errors.Is(err, ErrLeaseInvalidated) {
		t.Fatalf("expected lease to remain invalidated, got %v", err)
	}
}

func TestScopedShipTicketAndBudgetRefund(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	opKP, _ := crypto.GenerateKeyPair()
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	eng, _ := New(st, Config{OperatorPub: opKP.Public, Now: func() time.Time { return now }})

	if _, err := eng.ReserveAutoPR(ctx, "repo-1"); err != nil {
		t.Fatal(err)
	}
	tkt, err := eng.IssueScopedShipTicket(ctx, opKP.Private, IssueTicketRequest{
		TrainID: "trn-1", RepoUID: "repo-1",
		ExpectedBaseMainSHA: "aaa111", FinalTreeOID: "tree111", ImageDigest: "sha256:img1",
		Epoch: 1, RolloutSeq: 1, BudgetScope: "repo-1", BudgetKind: "auto_pr",
	})
	if err != nil {
		t.Fatal(err)
	}
	if tkt.ExpiresAt.Sub(now) != ScopedShipTicketTTL {
		t.Fatalf("expected 300s TTL, got %s", tkt.ExpiresAt.Sub(now))
	}

	// Drift (409 CAS mismatch) fails and atomically refunds budget exactly once.
	err = eng.ConsumeScopedShipTicket(ctx, opKP.Public, tkt, ConsumeTicketRequest{
		TrainID: "trn-1", RepoUID: "repo-1",
		ExpectedBaseMainSHA: "bbb222", FinalTreeOID: "tree111", ImageDigest: "sha256:img1",
		Epoch: 1, RolloutSeq: 1,
	})
	if !errors.Is(err, ErrTicketCASMismatch) {
		t.Fatalf("expected ErrTicketCASMismatch, got %v", err)
	}
	b, _ := eng.GetBudget(ctx, "repo-1")
	if b.AutoPRsHour != 0 {
		t.Fatalf("expected refunded AutoPRsHour=0, got %d", b.AutoPRsHour)
	}
	// Idempotent duplicate refund does not underflow or decrement unrelated reservations.
	if _, err := eng.ReserveAutoPR(ctx, "repo-1"); err != nil {
		t.Fatal(err)
	}
	if err := eng.RefundShipTicketOnDrift(ctx, tkt.TicketID, "repo-1", "auto_pr"); err != nil {
		t.Fatal(err)
	}
	b, _ = eng.GetBudget(ctx, "repo-1")
	if b.AutoPRsHour != 1 {
		t.Fatalf("expected idempotent refund to leave AutoPRsHour=1, got %d", b.AutoPRsHour)
	}

	// Exact CAS match consumes nonce once; second consume fails.
	goodReq := ConsumeTicketRequest{
		TrainID: "trn-1", RepoUID: "repo-1",
		ExpectedBaseMainSHA: "aaa111", FinalTreeOID: "tree111", ImageDigest: "sha256:img1",
		Epoch: 1, RolloutSeq: 1,
	}
	if err := eng.ConsumeScopedShipTicket(ctx, opKP.Public, tkt, goodReq); err != nil {
		t.Fatalf("ConsumeScopedShipTicket failed: %v", err)
	}
	if err := eng.ConsumeScopedShipTicket(ctx, opKP.Public, tkt, goodReq); !errors.Is(err, ErrNonceReplayed) {
		t.Fatalf("expected ErrNonceReplayed on reuse, got %v", err)
	}
}

func TestBudgetConcurrencyAndDecisionQueue(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	opKP, _ := crypto.GenerateKeyPair()
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	eng, _ := New(st, Config{OperatorPub: opKP.Public, Now: func() time.Time { return now }})

	if _, err := eng.ConfigureBudget(ctx, "g", 7, 1000, 2); err == nil {
		t.Fatalf("expected max_auto_prs_hour=7 to exceed hard cap 6")
	}
	if _, err := eng.ConfigureBudget(ctx, "g", 6, 1000, 2); err != nil {
		t.Fatal(err)
	}

	var okCount atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := eng.ReserveAutoPR(ctx, "g"); err == nil {
				okCount.Add(1)
			}
		}()
	}
	wg.Wait()
	if okCount.Load() != 6 {
		t.Fatalf("expected exactly 6 concurrent auto-PR reservations, got %d", okCount.Load())
	}

	// Healer cap <= 2.
	if _, err := eng.AcquireHealerSlot(ctx, "g"); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.AcquireHealerSlot(ctx, "g"); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.AcquireHealerSlot(ctx, "g"); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded on 3rd healer slot, got %v", err)
	}

	// Decision queue L3 verification.
	card, err := eng.CreateDecision(ctx, model.DecisionCard{
		Kind:         "CONSTITUTION_AMENDMENT",
		Tier:         "L3",
		RepoUID:      "repo-1",
		DiffTreeHash: "deadbeef",
		Title:        "Update workflow",
		Evidence:     json.RawMessage(`{"diff":"x"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	pending, err := eng.ListPending(ctx, "repo-1")
	if err != nil || len(pending) != 1 {
		t.Fatalf("expected 1 pending decision, got %d (%v)", len(pending), err)
	}
	// Diff tree mismatch rejected.
	if _, err := eng.ResolveDecision(ctx, ResolveDecisionRequest{
		DecisionID: card.DecisionID, Status: "approved", ExpectedDiffTreeHash: "wrong",
	}); !errors.Is(err, ErrDiffTreeMismatch) {
		t.Fatalf("expected ErrDiffTreeMismatch, got %v", err)
	}
	// Missing signature rejected for L3/CONSTITUTION_AMENDMENT.
	if _, err := eng.ResolveDecision(ctx, ResolveDecisionRequest{
		DecisionID: card.DecisionID, Status: "approved", ExpectedDiffTreeHash: "deadbeef",
	}); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature, got %v", err)
	}
	signedResolve, _ := SignResolveDecisionRequest(opKP.Private, ResolveDecisionRequest{
		DecisionID: card.DecisionID, Status: "approved", ExpectedDiffTreeHash: "deadbeef",
		Nonce: "dec-nonce-1", ExpiresAt: now.Add(time.Minute), Note: "lgtm",
	})
	resolved, err := eng.ResolveDecision(ctx, signedResolve)
	if err != nil {
		t.Fatalf("ResolveDecision failed: %v", err)
	}
	if resolved.Status != "approved" || resolved.ResolvedAt == nil {
		t.Fatalf("unexpected resolved card: %+v", resolved)
	}
}

func TestDecisionQueueRecentExpiryAndOperatorSig(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	eng, err := New(st, Config{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}

	// 1. FormatTimestamp uses fixed 9-digit fractional seconds even on exact seconds.
	if got := FormatTimestamp(now); got != "2026-12-23T10:00:00.000000000Z" {
		t.Fatalf("FormatTimestamp = %q, want fixed 9-digit UTC layout", got)
	}

	// 2. RequiresOperatorSignature behavior across tiers, kinds, and COORD_OPERATOR_PUB presence.
	l2Card := model.DecisionCard{Kind: "ESCALATED_CONFLICT_OR_BISECT", Tier: "L2"}
	l3Card := model.DecisionCard{Kind: "L3_MUTATION_APPROVAL", Tier: "L3"}
	constCard := model.DecisionCard{Kind: "CONSTITUTION_AMENDMENT", Tier: "L3"}
	if RequiresOperatorSignature(l2Card, false) || RequiresOperatorSignature(l2Card, true) {
		t.Fatalf("L2 card must not require operator signature")
	}
	if RequiresOperatorSignature(l3Card, false) {
		t.Fatalf("L3_MUTATION_APPROVAL without operatorPub must be UI-approvable")
	}
	if !RequiresOperatorSignature(l3Card, true) {
		t.Fatalf("L3_MUTATION_APPROVAL with operatorPub must require operator signature")
	}
	if !RequiresOperatorSignature(constCard, false) || !RequiresOperatorSignature(constCard, true) {
		t.Fatalf("CONSTITUTION_AMENDMENT must always require operator signature")
	}

	// 3. Seed active & done sessions for ExpireStaleL3Decisions tests.
	if _, err := st.UpsertSession(model.SessionRecord{SessionID: "sess-active", RepoRoot: "/repo", Status: model.StatusImplementing}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{SessionID: "sess-done", RepoRoot: "/repo", Status: model.StatusDone}); err != nil {
		t.Fatal(err)
	}

	// Old pending L3 for active session (60m old -> should expire).
	now = time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	cOldPending, err := eng.CreateDecision(ctx, model.DecisionCard{
		Kind: "L3_MUTATION_APPROVAL", Tier: "L3", RepoUID: "repo-a", SessionID: "sess-active", Title: "old pending",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Old CONSTITUTION_AMENDMENT & BUDGET_OR_LOOP_BREACH (60m old -> MUST remain pending/exempt!).
	cConst, err := eng.CreateDecision(ctx, model.DecisionCard{
		Kind: "CONSTITUTION_AMENDMENT", Tier: "L3", RepoUID: "repo-a", SessionID: "sess-active", Title: "amendment",
	})
	if err != nil {
		t.Fatal(err)
	}
	cBudget, err := eng.CreateDecision(ctx, model.DecisionCard{
		Kind: "BUDGET_OR_LOOP_BREACH", Tier: "L2", RepoUID: "repo-a", SessionID: "sess-active", Title: "budget",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Approved L3 resolved 15m ago -> should expire (>10m approvedTTL).
	now = time.Date(2026, 12, 23, 9, 45, 0, 0, time.UTC)
	cOldApproved, err := eng.CreateDecision(ctx, model.DecisionCard{
		Kind: "L3_MUTATION_APPROVAL", Tier: "L3", RepoUID: "repo-a", SessionID: "sess-active", Title: "old approved",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.ResolveDecision(ctx, ResolveDecisionRequest{
		DecisionID: cOldApproved.DecisionID, Status: "approved", LocalHumanUI: true,
	}); err != nil {
		t.Fatal(err)
	}

	// Fresh pending L3 for done session & missing session -> both should expire!
	now = time.Date(2026, 12, 23, 9, 55, 0, 0, time.UTC)
	cDoneSess, err := eng.CreateDecision(ctx, model.DecisionCard{
		Kind: "L3_MUTATION_APPROVAL", Tier: "L3", RepoUID: "repo-a", SessionID: "sess-done", Title: "done session L3",
	})
	if err != nil {
		t.Fatal(err)
	}
	cMissingSess, err := eng.CreateDecision(ctx, model.DecisionCard{
		Kind: "L3_MUTATION_APPROVAL", Tier: "L3", RepoUID: "repo-a", SessionID: "sess-ghost", Title: "missing session L3",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Fresh pending L3 for active session & fresh approved L3 -> both should survive!
	cFreshPending, err := eng.CreateDecision(ctx, model.DecisionCard{
		Kind: "L3_MUTATION_APPROVAL", Tier: "L3", RepoUID: "repo-a", SessionID: "sess-active", Title: "fresh pending",
	})
	if err != nil {
		t.Fatal(err)
	}
	cFreshApproved, err := eng.CreateDecision(ctx, model.DecisionCard{
		Kind: "L3_MUTATION_APPROVAL", Tier: "L3", RepoUID: "repo-b", SessionID: "sess-active", Title: "fresh approved repo-b",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.ResolveDecision(ctx, ResolveDecisionRequest{
		DecisionID: cFreshApproved.DecisionID, Status: "approved", LocalHumanUI: true,
	}); err != nil {
		t.Fatal(err)
	}

	now = time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	nExpired, err := eng.ExpireStaleL3Decisions(ctx, 45*time.Minute, 10*time.Minute)
	if err != nil {
		t.Fatalf("ExpireStaleL3Decisions: %v", err)
	}
	if nExpired != 4 {
		t.Fatalf("expected 4 expired L3 decisions (old pending, old approved, done sess, missing sess), got %d", nExpired)
	}

	for _, id := range []string{cOldPending.DecisionID, cOldApproved.DecisionID, cDoneSess.DecisionID, cMissingSess.DecisionID} {
		got, err := eng.GetDecision(ctx, id)
		if err != nil || got.Status != "expired" {
			t.Fatalf("expected decision %s expired, got status=%q err=%v", id, got.Status, err)
		}
	}
	for _, id := range []string{cFreshPending.DecisionID, cConst.DecisionID, cBudget.DecisionID} {
		got, err := eng.GetDecision(ctx, id)
		if err != nil || got.Status != "pending" {
			t.Fatalf("expected decision %s to remain pending, got status=%q err=%v", id, got.Status, err)
		}
	}
	if got, err := eng.GetDecision(ctx, cFreshApproved.DecisionID); err != nil || got.Status != "approved" {
		t.Fatalf("expected fresh approved decision to remain approved, got status=%q err=%v", got.Status, err)
	}

	// 4. ListRecent returns all pending + up to resolvedLimit resolved, respecting repoUID filter.
	recentA, err := eng.ListRecent(ctx, "repo-a", 2)
	if err != nil {
		t.Fatalf("ListRecent repo-a: %v", err)
	}
	// repo-a has 3 pending (cConst, cBudget, cFreshPending) + limit 2 resolved = 5 cards total.
	if len(recentA) != 5 {
		t.Fatalf("expected 5 cards for repo-a (3 pending + 2 resolved), got %d", len(recentA))
	}
	for i := 0; i < 3; i++ {
		if recentA[i].Status != "pending" {
			t.Fatalf("expected first 3 cards pending, index %d has status %q", i, recentA[i].Status)
		}
	}
	for i := 3; i < 5; i++ {
		if recentA[i].Status != "expired" {
			t.Fatalf("expected resolved cards expired, index %d has status %q", i, recentA[i].Status)
		}
	}
	recentB, err := eng.ListRecent(ctx, "repo-b", 10)
	if err != nil || len(recentB) != 1 || recentB[0].DecisionID != cFreshApproved.DecisionID {
		t.Fatalf("expected 1 approved card for repo-b, got %+v err=%v", recentB, err)
	}
}

func TestUpsertOrRefreshDecisionDedupeAndAuditImmutability(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	eng, err := New(st, Config{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID: "sess-1", RepoRoot: "/repo-alpha", Status: model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Initial insert creates a pending decision with hit_count=1 and expires_at=now+45m.
	c1, refreshed, err := eng.UpsertOrRefreshDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      "/repo-alpha",
		SessionID:    "sess-1",
		DiffTreeHash: "ast-hash-1",
		Title:        "Deploy migration v1",
		Evidence:     json.RawMessage(`{"cmd":"deploy"}`),
	}, 0)
	if err != nil {
		t.Fatalf("UpsertOrRefreshDecision initial: %v", err)
	}
	if refreshed || c1.HitCount != 1 || c1.UpdatedAt == nil || c1.ExpiresAt == nil {
		t.Fatalf("unexpected initial card: refreshed=%v card=%+v", refreshed, c1)
	}
	if !c1.ExpiresAt.Equal(now.Add(45 * time.Minute)) {
		t.Fatalf("expected default 45m TTL, got %v", c1.ExpiresAt)
	}

	// 2. Pending duplicate refreshes expires_at & updated_at, increments hit_count, keeps 1 row,
	//    and prevents premature expiry even after original created_at > 45m ago!
	now = now.Add(35 * time.Minute)
	c2, refreshed, err := eng.UpsertOrRefreshDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      "/repo-alpha",
		SessionID:    "sess-1",
		DiffTreeHash: "ast-hash-1",
		Title:        "Deploy migration v1 (retry)",
		Evidence:     json.RawMessage(`{"cmd":"deploy","attempt":2}`),
	}, 45*time.Minute)
	if err != nil {
		t.Fatalf("UpsertOrRefreshDecision pending refresh: %v", err)
	}
	if !refreshed || c2.DecisionID != c1.DecisionID || c2.HitCount != 2 {
		t.Fatalf("expected in-place refresh of %s with hit_count=2, got refreshed=%v id=%s hit=%d",
			c1.DecisionID, refreshed, c2.DecisionID, c2.HitCount)
	}
	if c2.UpdatedAt == nil || !c2.UpdatedAt.Equal(now) || c2.ExpiresAt == nil || !c2.ExpiresAt.Equal(now.Add(45*time.Minute)) {
		t.Fatalf("expected refreshed updated_at=%v expires_at=%v, got %+v", now, now.Add(45*time.Minute), c2)
	}

	// Advance 20m (total 55m since created_at, but only 20m since refresh < 45m expires_at): MUST NOT expire!
	now = now.Add(20 * time.Minute)
	nExp, err := eng.ExpireStaleL3Decisions(ctx, 45*time.Minute, 10*time.Minute)
	if err != nil || nExp != 0 {
		t.Fatalf("refreshed pending decision must stay alive until refreshed expires_at, expired=%d err=%v", nExp, err)
	}

	// Verify only 1 row exists in decision_queue.
	var rowCount int
	if err := st.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM decision_queue`).Scan(&rowCount); err != nil || rowCount != 1 {
		t.Fatalf("expected exactly 1 row after pending dedupe, got %d (err=%v)", rowCount, err)
	}

	// 3. Advance past refreshed expires_at -> expires -> duplicate reactivates SAME decision_id!
	now = now.Add(30 * time.Minute) // 50m since refresh > 45m TTL
	nExp, err = eng.ExpireStaleL3Decisions(ctx, 45*time.Minute, 10*time.Minute)
	if err != nil || nExp != 1 {
		t.Fatalf("expected 1 expired decision after refreshed expires_at elapsed, got %d (err=%v)", nExp, err)
	}
	expiredCard, err := eng.GetDecision(ctx, c1.DecisionID)
	if err != nil || expiredCard.Status != "expired" {
		t.Fatalf("expected expired status, got %+v err=%v", expiredCard, err)
	}

	now = now.Add(5 * time.Minute)
	c3, refreshed, err := eng.UpsertOrRefreshDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      "/repo-alpha",
		SessionID:    "sess-1",
		DiffTreeHash: "ast-hash-1",
		Title:        "Deploy migration v1 (reactivated)",
		Evidence:     json.RawMessage(`{"cmd":"deploy","attempt":3}`),
	}, 45*time.Minute)
	if err != nil {
		t.Fatalf("UpsertOrRefreshDecision reactivate expired: %v", err)
	}
	if !refreshed || c3.DecisionID != c1.DecisionID || c3.Status != "pending" || c3.HitCount != 3 || c3.ResolvedAt != nil || c3.Note != "" {
		t.Fatalf("expected expired card %s reactivated in place with hit_count=3, got refreshed=%v card=%+v",
			c1.DecisionID, refreshed, c3)
	}
	if err := st.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM decision_queue`).Scan(&rowCount); err != nil || rowCount != 1 {
		t.Fatalf("expected still 1 row after expired reactivation, got %d (err=%v)", rowCount, err)
	}

	// 4. Immutable human audit rows (approved / consumed / rejected) MUST NEVER be mutated; retry inserts a new decision_id.
	for _, immutableStatus := range []string{"approved", "consumed", "rejected"} {
		hash := "ast-hash-" + immutableStatus
		orig, _, err := eng.UpsertOrRefreshDecision(ctx, model.DecisionCard{
			Kind:         "L3_MUTATION_APPROVAL",
			Tier:         "L3",
			RepoUID:      "/repo-beta",
			SessionID:    "sess-1",
			DiffTreeHash: hash,
			Title:        "Action " + immutableStatus,
		}, 45*time.Minute)
		if err != nil {
			t.Fatalf("create %s: %v", immutableStatus, err)
		}
		if immutableStatus == "consumed" {
			if _, err := eng.ResolveDecision(ctx, ResolveDecisionRequest{
				DecisionID: orig.DecisionID, Status: "approved", ExpectedDiffTreeHash: hash, LocalHumanUI: true, Note: "ok",
			}); err != nil {
				t.Fatalf("approve before consumed: %v", err)
			}
			if _, err := st.DB().ExecContext(ctx, `UPDATE decision_queue SET status = 'consumed' WHERE decision_id = ?`, orig.DecisionID); err != nil {
				t.Fatalf("mark consumed: %v", err)
			}
		} else {
			if _, err := eng.ResolveDecision(ctx, ResolveDecisionRequest{
				DecisionID: orig.DecisionID, Status: immutableStatus, ExpectedDiffTreeHash: hash, LocalHumanUI: true, Note: "human decision",
			}); err != nil {
				t.Fatalf("resolve %s: %v", immutableStatus, err)
			}
		}

		now = now.Add(time.Minute)
		retryCard, wasRefreshed, err := eng.UpsertOrRefreshDecision(ctx, model.DecisionCard{
			Kind:         "L3_MUTATION_APPROVAL",
			Tier:         "L3",
			RepoUID:      "/repo-beta",
			SessionID:    "sess-1",
			DiffTreeHash: hash,
			Title:        "Action " + immutableStatus + " retry",
		}, 45*time.Minute)
		if err != nil {
			t.Fatalf("retry after %s: %v", immutableStatus, err)
		}
		if wasRefreshed || retryCard.DecisionID == orig.DecisionID || retryCard.HitCount != 1 {
			t.Fatalf("expected brand-new decision after %s, got refreshed=%v orig=%s new=%s hit=%d",
				immutableStatus, wasRefreshed, orig.DecisionID, retryCard.DecisionID, retryCard.HitCount)
		}
		origAfter, err := eng.GetDecision(ctx, orig.DecisionID)
		if err != nil || origAfter.Status != immutableStatus {
			t.Fatalf("immutable audit row %s was altered! got status=%q err=%v", orig.DecisionID, origAfter.Status, err)
		}
	}

	// 5. ListRecent orders pending cards by updated_at DESC (most recently bumped first),
	//    and ListDecisionRepos returns distinct non-empty repo_uid values.
	now = now.Add(2 * time.Minute)
	c3Bumped, refreshed, err := eng.UpsertOrRefreshDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      "/repo-alpha",
		SessionID:    "sess-1",
		DiffTreeHash: "ast-hash-1",
		Title:        "Bumped to top",
	}, 45*time.Minute)
	if err != nil || !refreshed || c3Bumped.DecisionID != c1.DecisionID {
		t.Fatalf("bump c1: err=%v refreshed=%v id=%s", err, refreshed, c3Bumped.DecisionID)
	}
	recentAll, err := eng.ListRecent(ctx, "", 10)
	if err != nil || len(recentAll) == 0 || recentAll[0].DecisionID != c1.DecisionID {
		t.Fatalf("expected freshly bumped %s first in ListRecent, got %+v err=%v", c1.DecisionID, recentAll, err)
	}
	repos, err := eng.ListDecisionRepos(ctx)
	if err != nil || len(repos) != 2 || repos[0] != "/repo-alpha" || repos[1] != "/repo-beta" {
		t.Fatalf("ListDecisionRepos = (%v, %v), want [/repo-alpha /repo-beta]", repos, err)
	}
}

func TestSecretDetectionHardVsHeuristic(t *testing.T) {
	// 1. All Hard Axiom formats MUST be classified as IsHeuristic=false.
	hardCases := []struct {
		name     string
		line     string
		wantRule string
	}{
		{"aws", `const k = "` + "AKIA" + strings.Repeat("Z1X2", 4) + `"`, "aws_access_key"},
		{"vault", `token=` + "hvs." + strings.Repeat("Ca9_", 6), "vault_token"},
		{"ghp", `const g = "` + "ghp_" + strings.Repeat("a1B2", 9) + `"`, "github_classic_token"},
		{"gh_pat", `const g = "` + "github_pat_" + "11ABCDEFG0123456789_" + strings.Repeat("a1B2", 4) + `"`, "github_fine_grained_token"},
		{"glpat", `const g = "` + "glpat-" + strings.Repeat("Xy9_", 6) + `"`, "gitlab_pat"},
		{"slack", `const s = "` + "xoxb-" + "1234567890-abcdef123456" + `"`, "slack_token"},
		{"sk", `const s = "` + "sk-" + strings.Repeat("k9Xm", 7) + `"`, "api_key_sk"},
		{"google", `const g = "` + "AIza" + "SyD1234567890abcdefghijkLMN" + `"`, "google_api_key"},
		{"pem", "-----BEGIN RSA " + "PRIVATE KEY-----", "private_key_pem"},
		{"bearer24", "Authorization: Bearer " + "AbCdEf1234567890_XyZwVu98", "bearer_token"},
		{"bearer_json", `"Authorization": "Bearer ` + "AbCdEf1234567890_XyZwVu98" + `"`, "bearer_token"},
		{"csrf_hdr", `x-antigravity-csrf-token: ` + "9f8e7d6c-5b4a-3210-abcd", "antigravity_csrf_token"},
		{"bao_token", `bao_token="` + "realvalue1234567890" + `" # example`, "bao_token"},
	}
	for _, tc := range hardCases {
		m, ok := DetectSecretInLine(tc.line, false)
		if !ok || m.IsHeuristic || m.Rule != tc.wantRule {
			t.Errorf("hard case %s: DetectSecretInLine = (%+v, %v), want rule=%q IsHeuristic=false", tc.name, m, ok, tc.wantRule)
		}
		if err := CheckZeroSecretExfil([]byte(tc.line)); !errors.Is(err, ErrSecretExfil) {
			t.Errorf("hard case %s: CheckZeroSecretExfil = %v, want ErrSecretExfil", tc.name, err)
		}
	}

	// 2. Legitimate code expressions, type annotations, i18n keys, URLs, env refs, and placeholders MUST be allowed.
	cleanLines := []string{
		`  password: string;`,
		`  client_secret?: string | null;`,
		`  csrf_token?: string;`,
		`  access_token: components["schemas"]["Token"];`,
		`  api_key: boolean;`,
		`  private_key: undefined;`,
		`  secret := req.ClientSecret`,
		`  password: cfg.Password,`,
		`  api_key := os.Getenv("API_KEY")`,
		`  private_key := []byte(rawKey)`,
		`  password: form.password`,
		`  secret: "client_secret_basic"`,
		`  password: "auth.password_required"`,
		`  secret: "/v1/auth/client-secret/rotate"`,
		`  api_key: "https://docs.example.com/api-key"`,
		`  api_key: "OAUTH_CLIENT_API_KEY"`,
		`  password = "${DB_PASSWORD}"`,
		`  secret = "$CLIENT_SECRET"`,
		`  password = "<your-password-here>"`,
		`  password = "dummy_password_12345678"`,
		`  secret = "my_test_secret_12345678"`,
		`  api_key = "mock_api_key_9876543210"`,
		`  password = "aaaaaaaaaaaaaaaaaaaa"`,
		`  password = "short123"`,
		`  password = "Enter your current password"`,
		`  req.Header.Set("x-antigravity-csrf-token", csrfToken)`,
		`  'x-antigravity-csrf-token': req.CSRFToken`,
		`  bao_token: cfg.BaoToken`,
		`  Authorization: Bearer aaaaaaaaaaaaaaaaaaaaaaaa`,
		`  Authorization: Bearer <TOKEN_PLACEHOLDER_VALUE_12345>`,
	}
	for _, line := range cleanLines {
		if m, ok := DetectSecretInLine(line, false); ok {
			t.Errorf("expected clean line allowed, got (%+v): %s", m, line)
		}
		if err := CheckZeroSecretExfil([]byte(line)); err != nil {
			t.Errorf("expected CheckZeroSecretExfil nil for %q, got %v", line, err)
		}
	}

	// 3. Real high-entropy quoted literals MUST be caught as Heuristic secret_pattern.
	heuristicLines := []string{
		`const password = "` + "P@ssw0rd!9xK" + `"`,                                 // len 12, 4 char classes
		`secret := "` + "k9Xm2pQ8vR4wZ7nL3jT5" + `"`,                                // len 20, entropy > 4.0
		`"api_key": "` + "9f8e7d6c5b4a3210fedcba98" + `"`,                           // len 24 hex, entropy > 3.8
		`private_key = '` + "Tr0ub4dor&3!xYz9" + `'`,                                // single-quoted
		"access_token := `" + "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.a1B2c3D4" + "`", // backtick JWT
	}
	for _, line := range heuristicLines {
		m, ok := DetectSecretInLine(line, false)
		if !ok || !m.IsHeuristic || m.Rule != "secret_pattern" {
			t.Errorf("expected heuristic secret_pattern for %q, got (%+v, %v)", line, m, ok)
		}
		if err := CheckZeroSecretExfil([]byte(line)); !errors.Is(err, ErrSecretExfil) {
			t.Errorf("expected CheckZeroSecretExfil ErrSecretExfil for %q, got %v", line, err)
		}
	}
}

func TestSecretHeuristicApprovalLifecycle(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	opKP, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)

	// Verify RequiresOperatorSignature matches L3_MUTATION_APPROVAL semantics.
	secCard := model.DecisionCard{Kind: DecisionKindSecretHeuristic, Tier: "L3"}
	if RequiresOperatorSignature(secCard, false) {
		t.Fatalf("L3_SECRET_HEURISTIC_APPROVAL without operatorPub must be UI-approvable")
	}
	if !RequiresOperatorSignature(secCard, true) {
		t.Fatalf("L3_SECRET_HEURISTIC_APPROVAL with operatorPub must require operator signature")
	}
	// Even if Tier is omitted, Kind alone enforces operator signature policy.
	if !RequiresOperatorSignature(model.DecisionCard{Kind: DecisionKindSecretHeuristic}, true) {
		t.Fatalf("L3_SECRET_HEURISTIC_APPROVAL must require operator sig when operatorPub set regardless of Tier")
	}

	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID: "sess-sec-1", RepoRoot: "/repo", Status: model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}

	// Engine without operatorPub (local Control Room UI approval).
	localEng, err := New(st, Config{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}

	hash1 := "sha256-payload-hash-1"
	card, refreshed, err := localEng.UpsertPendingSecretHeuristicDecision(
		ctx, "/repo", "sess-sec-1", hash1, "Approve heuristic secret in config.ts:12",
		json.RawMessage(`{"file":"config.ts","line":12,"rule":"secret_pattern"}`),
	)
	if err != nil {
		t.Fatalf("UpsertPendingSecretHeuristicDecision: %v", err)
	}
	if refreshed || card.Kind != DecisionKindSecretHeuristic || card.Tier != "L3" || card.DiffTreeHash != hash1 || card.HitCount != 1 {
		t.Fatalf("unexpected created card: refreshed=%v card=%+v", refreshed, card)
	}
	if card.ExpiresAt == nil || !card.ExpiresAt.Equal(now.Add(45*time.Minute)) {
		t.Fatalf("expected 45m TTL, got %v", card.ExpiresAt)
	}

	// Duplicate pending upsert refreshes in place and increments hit_count.
	now = now.Add(5 * time.Minute)
	card2, refreshed, err := localEng.UpsertPendingSecretHeuristicDecision(
		ctx, "/repo", "sess-sec-1", hash1, "Approve heuristic secret in config.ts:12 (retry)",
		json.RawMessage(`{"file":"config.ts","line":12,"rule":"secret_pattern","attempt":2}`),
	)
	if err != nil || !refreshed || card2.DecisionID != card.DecisionID || card2.HitCount != 2 {
		t.Fatalf("expected in-place refresh, got err=%v refreshed=%v card=%+v", err, refreshed, card2)
	}

	// session_pattern scope MUST be rejected both via explicit Scope and via Note convention.
	if _, err := localEng.ResolveDecision(ctx, ResolveDecisionRequest{
		DecisionID:           card.DecisionID,
		Status:               "approved",
		ExpectedDiffTreeHash: hash1,
		Scope:                DecisionScopeSessionPattern,
		LocalHumanUI:         true,
	}); err == nil {
		t.Fatalf("expected session_pattern scope rejected for L3_SECRET_HEURISTIC_APPROVAL")
	}
	if _, err := localEng.ResolveDecision(ctx, ResolveDecisionRequest{
		DecisionID:           card.DecisionID,
		Status:               "approved",
		ExpectedDiffTreeHash: hash1,
		Note:                 "scope=session_pattern",
		LocalHumanUI:         true,
	}); err == nil {
		t.Fatalf("expected note scope=session_pattern rejected for L3_SECRET_HEURISTIC_APPROVAL")
	}

	// Approve one-shot via local UI (no operatorPub).
	if _, err := localEng.ResolveDecision(ctx, ResolveDecisionRequest{
		DecisionID:           card.DecisionID,
		Status:               "approved",
		ExpectedDiffTreeHash: hash1,
		Note:                 "verified false positive",
		LocalHumanUI:         true,
	}); err != nil {
		t.Fatalf("local UI approve failed: %v", err)
	}

	// Wrong session or wrong payloadHash must NOT consume.
	if ok, _, err := localEng.ConsumeApprovedSecretHeuristicDecision(ctx, "sess-other", hash1); err != nil || ok {
		t.Fatalf("wrong session must not consume: ok=%v err=%v", ok, err)
	}
	if ok, _, err := localEng.ConsumeApprovedSecretHeuristicDecision(ctx, "sess-sec-1", "sha256-different"); err != nil || ok {
		t.Fatalf("wrong payloadHash must not consume: ok=%v err=%v", ok, err)
	}

	// Concurrent consume attempts: strictly ONE caller succeeds!
	var consumedCount atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if ok, id, err := localEng.ConsumeApprovedSecretHeuristicDecision(ctx, "sess-sec-1", hash1); err == nil && ok && id == card.DecisionID {
				consumedCount.Add(1)
			}
		}()
	}
	wg.Wait()
	if consumedCount.Load() != 1 {
		t.Fatalf("expected exactly 1 concurrent consume to succeed, got %d", consumedCount.Load())
	}

	// Replay after consume must fail and card status must be consumed.
	if ok, _, err := localEng.ConsumeApprovedSecretHeuristicDecision(ctx, "sess-sec-1", hash1); err != nil || ok {
		t.Fatalf("second consume must fail: ok=%v err=%v", ok, err)
	}
	after, err := localEng.GetDecision(ctx, card.DecisionID)
	if err != nil || after.Status != "consumed" {
		t.Fatalf("expected card status consumed, got %+v err=%v", after, err)
	}

	// Engine WITH operatorPub requires valid Ed25519 signature; unsigned LocalHumanUI is rejected.
	signedEng, err := New(st, Config{OperatorPub: opKP.Public, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	hash2 := "sha256-payload-hash-2"
	cardSigned, _, err := signedEng.UpsertPendingSecretHeuristicDecision(ctx, "/repo", "sess-sec-1", hash2, "Signed approval test", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := signedEng.ResolveDecision(ctx, ResolveDecisionRequest{
		DecisionID:           cardSigned.DecisionID,
		Status:               "approved",
		ExpectedDiffTreeHash: hash2,
		LocalHumanUI:         true,
	}); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature when operatorPub is configured, got %v", err)
	}
	signedReq, err := SignResolveDecisionRequest(opKP.Private, ResolveDecisionRequest{
		DecisionID:           cardSigned.DecisionID,
		Status:               "approved",
		ExpectedDiffTreeHash: hash2,
		Nonce:                "sec-heur-nonce-1",
		ExpiresAt:            now.Add(5 * time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := signedEng.ResolveDecision(ctx, signedReq); err != nil {
		t.Fatalf("signed resolve failed: %v", err)
	}

	// Approved card expires after 10m window -> cannot be consumed and ExpireStaleL3Decisions marks it expired.
	now = now.Add(11 * time.Minute)
	if ok, _, err := signedEng.ConsumeApprovedSecretHeuristicDecision(ctx, "sess-sec-1", hash2); err != nil || ok {
		t.Fatalf("expired approval (>10m) must not be consumed: ok=%v err=%v", ok, err)
	}
	nExp, err := signedEng.ExpireStaleL3Decisions(ctx, 45*time.Minute, 10*time.Minute)
	if err != nil || nExp != 1 {
		t.Fatalf("expected 1 expired L3_SECRET_HEURISTIC_APPROVAL, got n=%d err=%v", nExp, err)
	}
	expiredCard, err := signedEng.GetDecision(ctx, cardSigned.DecisionID)
	if err != nil || expiredCard.Status != "expired" {
		t.Fatalf("expected status=expired, got %+v err=%v", expiredCard, err)
	}
}
