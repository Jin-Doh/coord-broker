package invariant

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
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
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st, dir
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal json: %v", err)
	}
	return b
}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func TestPredicatesAndWitnessValidation(t *testing.T) {
	t.Run("ast_call_contract_overnight_briefing_pipe", func(t *testing.T) {
		inv := model.InvariantRecord{
			Kind: KindASTCallContract,
			Spec: mustJSON(t, ASTCallContractSpec{
				CallTarget:      "RunBriefingPipe",
				ArgField:        "ActorRole",
				ForbiddenValues: []string{"system"},
				RequiredValues:  []string{"owner"},
			}),
			Witness: mustJSON(t, WitnessSpec{
				FilePath: "pipe.go",
				MustFail: `package p
func run() { RunBriefingPipe(ctx, Req{ActorRole: "system"}) }`,
				MustPass: `package p
func run() { RunBriefingPipe(ctx, Req{ActorRole: "owner"}) }`,
			}),
		}
		if err := ValidateWitness(inv, nil); err != nil {
			t.Fatalf("expected valid witness, got %v", err)
		}

		// Local variable indirection must also be caught.
		res, err := EvalStatic(inv, "caller.go", []byte(`package p
func bad() {
	role := "system"
	svc.RunBriefingPipe(ctx, &Req{ActorRole: role})
}`))
		if err != nil {
			t.Fatalf("eval error: %v", err)
		}
		if !res.Violated {
			t.Fatalf("expected violation for indirect ActorRole=system")
		}

		// Missing required field must be caught.
		res, err = EvalStatic(inv, "caller.go", []byte(`package p
func bad() {
	RunBriefingPipe(ctx, Req{Prompt: "hi"})
}`))
		if err != nil {
			t.Fatalf("eval error: %v", err)
		}
		if !res.Violated {
			t.Fatalf("expected violation for missing ActorRole field")
		}

		// Bad witness where must_fail actually passes must be rejected.
		badWitness := mustJSON(t, WitnessSpec{
			FilePath: "pipe.go",
			MustFail: `package p
func ok() { RunBriefingPipe(ctx, Req{ActorRole: "owner"}) }`,
			MustPass: `package p
func ok2() { RunBriefingPipe(ctx, Req{ActorRole: "owner"}) }`,
		})
		if err := ValidateWitness(inv, badWitness); err == nil {
			t.Fatal("expected error for invalid must_fail witness")
		}
	})

	t.Run("sql_rls_contract_acp_handoffs", func(t *testing.T) {
		inv := model.InvariantRecord{
			Kind: KindSQLRLSContract,
			Spec: mustJSON(t, SQLRLSContractSpec{
				Tables:              []string{"acp_handoffs"},
				Operations:          []string{"INSERT", "UPDATE"},
				RequiredColumns:     []string{"owner_user_id"},
				AllowEnclosingCalls: []string{"WithOwnerTx"},
			}),
			Witness: mustJSON(t, WitnessSpec{
				FilePath: "repo.sql",
				MustFail: "INSERT INTO acp_handoffs (payload) VALUES ('abc');",
				MustPass: "INSERT INTO acp_handoffs (owner_user_id, payload) VALUES ($1, 'abc');",
			}),
		}
		if err := ValidateWitness(inv, nil); err != nil {
			t.Fatalf("expected valid witness, got %v", err)
		}

		// Go file with WithOwnerTx wrapper passes.
		goPass := []byte(`package repo
func save(ctx context.Context) error {
	return WithOwnerTx(ctx, func(tx Tx) error {
		return tx.Exec("INSERT INTO acp_handoffs (payload) VALUES ($1)", "x")
	})
}`)
		res, err := EvalStatic(inv, "repo.go", goPass)
		if err != nil {
			t.Fatalf("eval goPass: %v", err)
		}
		if res.Violated {
			t.Fatalf("expected WithOwnerTx to satisfy sql_rls_contract, got %s", res.Reason)
		}

		// Go file without WithOwnerTx and without owner_user_id fails.
		goFail := []byte(`package repo
func save(ctx context.Context, db DB) error {
	return db.Exec("UPDATE acp_handoffs SET payload = $1 WHERE id = $2", "x", 1)
}`)
		res, err = EvalStatic(inv, "repo.go", goFail)
		if err != nil {
			t.Fatalf("eval goFail: %v", err)
		}
		if !res.Violated {
			t.Fatal("expected UPDATE acp_handoffs without owner_user_id or WithOwnerTx to fail")
		}

		// Comments mentioning acp_handoffs must not false-positive.
		sqlComment := []byte("-- INSERT INTO acp_handoffs (payload) VALUES ('x');\nSELECT 1;")
		res, err = EvalStatic(inv, "query.sql", sqlComment)
		if err != nil {
			t.Fatalf("eval comment: %v", err)
		}
		if res.Violated {
			t.Fatalf("expected comment to be ignored, got %s", res.Reason)
		}
	})

	t.Run("route_acl_contract_internal_rfc1918", func(t *testing.T) {
		inv := model.InvariantRecord{
			Kind: KindRouteACLContract,
			Spec: mustJSON(t, RouteACLContractSpec{
				PathPrefix:            "/internal/",
				RequireCIDRExceptions: []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"},
			}),
			Witness: mustJSON(t, WitnessSpec{
				FilePath: "nginx.conf",
				MustFail: "location /internal/ {\n  deny private;\n}\n",
				MustPass: "location /internal/ {\n  deny private;\n  allow 10.0.0.0/8;\n  allow 172.16.0.0/12;\n  allow 192.168.0.0/16;\n}\n",
			}),
		}
		if err := ValidateWitness(inv, nil); err != nil {
			t.Fatalf("expected valid witness, got %v", err)
		}

		// Without private-IP blocking directive, rule stays clean.
		res, err := EvalStatic(inv, "nginx.conf", []byte("location /internal/ {\n  proxy_pass http://app;\n}\n"))
		if err != nil {
			t.Fatalf("eval clean nginx: %v", err)
		}
		if res.Violated {
			t.Fatalf("expected clean config without private block, got %s", res.Reason)
		}

		// Missing one RFC1918 CIDR fails.
		res, err = EvalStatic(inv, "nginx.conf", []byte("location /internal/ {\n  deny 10.0.0.0/8;\n  allow 10.0.0.0/8;\n  allow 172.16.0.0/12;\n}\n"))
		if err != nil {
			t.Fatalf("eval missing cidr: %v", err)
		}
		if !res.Violated {
			t.Fatal("expected violation when 192.168.0.0/16 exception is missing")
		}
	})

	t.Run("pattern_guard_context_window", func(t *testing.T) {
		inv := model.InvariantRecord{
			Kind: KindPatternGuard,
			Spec: mustJSON(t, PatternGuardSpec{
				Pattern:            `InsecureSkipVerify\s*:\s*true`,
				Mode:               PolarityForbid,
				ContextPattern:     `tls\.Config`,
				ContextWindowLines: 3,
			}),
			Witness: mustJSON(t, WitnessSpec{
				FilePath: "http.go",
				MustFail: "&tls.Config{\n\tInsecureSkipVerify: true,\n}",
				MustPass: "&tls.Config{\n\tMinVersion: tls.VersionTLS13,\n}",
			}),
		}
		if err := ValidateWitness(inv, nil); err != nil {
			t.Fatalf("expected valid witness, got %v", err)
		}
	})

	t.Run("exec_probe_allowlist_and_no_shell", func(t *testing.T) {
		good := model.InvariantRecord{
			Kind: KindExecProbe,
			Spec: mustJSON(t, ExecProbeSpec{
				RunnerKind: RunnerGoTest,
				Package:    "./internal/auth/...",
				TestName:   "TestRBACEnforced",
			}),
			Witness: mustJSON(t, WitnessSpec{
				MustFail: "failing test case description",
				MustPass: "passing test case description",
			}),
		}
		if err := ValidateWitness(good, nil); err != nil {
			t.Fatalf("expected valid exec_probe, got %v", err)
		}

		badCases := []struct {
			name string
			spec json.RawMessage
		}{
			{"arbitrary_shell_field", json.RawMessage(`{"runner_kind":"go_test","test_name":"TestFoo","command":"rm -rf /"}`)},
			{"bad_runner_kind", json.RawMessage(`{"runner_kind":"bash","test_name":"TestFoo"}`)},
			{"bad_test_name_prefix", json.RawMessage(`{"runner_kind":"go_test","test_name":"foo;id"}`)},
			{"bad_package_traversal", json.RawMessage(`{"runner_kind":"go_test","package":"../../etc","test_name":"TestFoo"}`)},
			{"bad_http_target_injection", json.RawMessage(`{"runner_kind":"http_contract","target":"http://x;whoami"}`)},
		}
		for _, tc := range badCases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := ParseAndValidateSpec(KindExecProbe, tc.spec)
				if err == nil {
					t.Fatalf("expected rejection for %s", tc.name)
				}
			})
		}
	})
}

func TestLedgerClashDetectionDisjointFiles(t *testing.T) {
	st, dir := openTestStore(t)
	ledger, err := NewLedger(st, WithEpochDir(filepath.Join(dir, "epoch")))
	if err != nil {
		t.Fatalf("new ledger: %v", err)
	}
	ctx := context.Background()
	repo := filepath.Join(dir, "repo")

	// Session A declares on internal/briefing/*.go: RunBriefingPipe MUST use ActorRole: "owner".
	_, err = ledger.Register(ctx, model.InvariantRecord{
		RepoRoot:       repo,
		OwnerSession:   "sess-a",
		AuthorityClass: model.AuthorityProdImmunity,
		Kind:           KindASTCallContract,
		TargetGlobs:    []string{"internal/briefing/*.go"},
		Spec: mustJSON(t, ASTCallContractSpec{
			CallTarget:     "RunBriefingPipe",
			ArgField:       "ActorRole",
			RequiredValues: []string{"owner"},
		}),
		Witness: mustJSON(t, WitnessSpec{
			FilePath: "a.go",
			MustFail: `package a
func f() { RunBriefingPipe(ctx, Req{ActorRole: "guest"}) }`,
			MustPass: `package a
func f() { RunBriefingPipe(ctx, Req{ActorRole: "owner"}) }`,
		}),
	})
	if err != nil {
		t.Fatalf("register sess-a rule: %v", err)
	}

	// Session B on a DISJOINT file glob tries to forbid ActorRole: "owner" -> ClashError!
	_, err = ledger.Register(ctx, model.InvariantRecord{
		RepoRoot:       repo,
		OwnerSession:   "sess-b",
		AuthorityClass: model.AuthorityProdImmunity,
		Kind:           KindASTCallContract,
		TargetGlobs:    []string{"internal/worker/*.go"},
		Spec: mustJSON(t, ASTCallContractSpec{
			CallTarget:      "RunBriefingPipe",
			ArgField:        "ActorRole",
			ForbiddenValues: []string{"owner"},
		}),
		Witness: mustJSON(t, WitnessSpec{
			FilePath: "b.go",
			MustFail: `package b
func f() { RunBriefingPipe(ctx, Req{ActorRole: "owner"}) }`,
			MustPass: `package b
func f() { RunBriefingPipe(ctx, Req{ActorRole: "system"}) }`,
		}),
	})
	var clash *ClashError
	if !errors.As(err, &clash) {
		t.Fatalf("expected ClashError on disjoint-file contradiction, got %v", err)
	}
	if clash.ExistingOwner != "sess-a" {
		t.Fatalf("expected clash owner sess-a, got %q", clash.ExistingOwner)
	}

	// Compatible rule forbidding "system" must succeed.
	_, err = ledger.Register(ctx, model.InvariantRecord{
		RepoRoot:       repo,
		OwnerSession:   "sess-c",
		AuthorityClass: model.AuthorityProdImmunity,
		Kind:           KindASTCallContract,
		TargetGlobs:    []string{"internal/scheduler/*.go"},
		Spec: mustJSON(t, ASTCallContractSpec{
			CallTarget:      "RunBriefingPipe",
			ArgField:        "ActorRole",
			ForbiddenValues: []string{"system"},
		}),
		Witness: mustJSON(t, WitnessSpec{
			FilePath: "c.go",
			MustFail: `package c
func f() { RunBriefingPipe(ctx, Req{ActorRole: "system"}) }`,
			MustPass: `package c
func f() { RunBriefingPipe(ctx, Req{ActorRole: "owner"}) }`,
		}),
	})
	if err != nil {
		t.Fatalf("expected compatible rule to succeed, got %v", err)
	}
}

func TestLedgerAuthorityClassesAndFPCircuitBreaker(t *testing.T) {
	st, dir := openTestStore(t)
	opKP, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatalf("generate operator key: %v", err)
	}
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	ledger, err := NewLedger(st,
		WithOperatorPubKey(opKP.Public),
		WithEpochDir(filepath.Join(dir, "epoch")),
		WithClock(func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}),
		WithFileCounter(func(string, []string, []string) (int, int, error) {
			return 1, 100, nil // 1% radius
		}),
		WithBaselineHitCounter(func(model.InvariantRecord) (int, error) {
			return 0, nil
		}),
	)
	if err != nil {
		t.Fatalf("new ledger: %v", err)
	}
	ctx := context.Background()
	repo := filepath.Join(dir, "repo")

	makeSpec := func(pat string) (json.RawMessage, json.RawMessage) {
		return mustJSON(t, PatternGuardSpec{Pattern: pat, Mode: PolarityForbid}),
			mustJSON(t, WitnessSpec{MustFail: pat, MustPass: "clean_line"})
	}

	// 1. constitutional: agent override always fails, quarantine forbidden.
	sp, wit := makeSpec("CONST_BAD_TOKEN")
	constInv, err := ledger.Register(ctx, model.InvariantRecord{
		RepoRoot:       repo,
		OwnerSession:   "constitution",
		AuthorityClass: model.AuthorityConstitutional,
		Severity:       SeverityBlock,
		Kind:           KindPatternGuard,
		Spec:           sp,
		Witness:        wit,
	})
	if err != nil {
		t.Fatalf("register constitutional: %v", err)
	}
	if _, err := ledger.OverrideInvariant(ctx, constInv.ID, "sess-1", "a.go", "tree1", "try"); !errors.Is(err, ErrConstitutionalImmutable) {
		t.Fatalf("expected ErrConstitutionalImmutable, got %v", err)
	}
	if err := ledger.QuarantineByAgent(ctx, constInv.ID, "try"); !errors.Is(err, ErrConstitutionalImmutable) {
		t.Fatalf("expected ErrConstitutionalImmutable on quarantine, got %v", err)
	}

	// 2. prod_immunity: agent quarantine forbidden, operator_ed25519 required, override invalidates lease.
	sp, wit = makeSpec("PROD_BAD_TOKEN")
	prodInv, err := ledger.Register(ctx, model.InvariantRecord{
		RepoRoot:       repo,
		OwnerSession:   "immunity",
		AuthorityClass: model.AuthorityProdImmunity,
		Severity:       SeverityBlock,
		Kind:           KindPatternGuard,
		Spec:           sp,
		Witness:        wit,
	})
	if err != nil {
		t.Fatalf("register prod_immunity: %v", err)
	}
	ovRes, err := ledger.OverrideInvariant(ctx, prodInv.ID, "sess-1", "b.go", "tree1", "emergency hotfix")
	if err != nil {
		t.Fatalf("override prod_immunity: %v", err)
	}
	if !ovRes.InvalidatesDelegationLease {
		t.Fatal("expected prod_immunity override to mark InvalidatesDelegationLease=true")
	}
	if err := ledger.QuarantineByAgent(ctx, prodInv.ID, "agent try"); !errors.Is(err, ErrQuarantineForbidden) {
		t.Fatalf("expected ErrQuarantineForbidden, got %v", err)
	}

	// Sign quarantine request with operator_ed25519.
	qReq := SignedQuarantineRequest{
		InvariantID: prodInv.ID,
		Reason:      "operator verified FP",
		IssuedAt:    now,
		ExpiresAt:   now.Add(15 * time.Minute),
		Nonce:       "nonce-op-1",
	}
	sig, err := crypto.SignCanonical(opKP.Private, unsignedQuarantinePayload{
		InvariantID: qReq.InvariantID,
		Reason:      qReq.Reason,
		IssuedAt:    qReq.IssuedAt,
		ExpiresAt:   qReq.ExpiresAt,
		Nonce:       qReq.Nonce,
	})
	if err != nil {
		t.Fatalf("sign quarantine: %v", err)
	}
	// Wrong key must fail.
	otherKP, _ := crypto.GenerateKeyPair()
	badSig, _ := crypto.SignCanonical(otherKP.Private, unsignedQuarantinePayload{
		InvariantID: qReq.InvariantID, Reason: qReq.Reason, IssuedAt: qReq.IssuedAt, ExpiresAt: qReq.ExpiresAt, Nonce: "nonce-bad",
	})
	badReq := qReq
	badReq.Nonce = "nonce-bad"
	badReq.Ed25519Sig = badSig
	if err := ledger.QuarantineWithOperatorSig(ctx, badReq); !errors.Is(err, ErrOperatorSigRequired) {
		t.Fatalf("expected ErrOperatorSigRequired for wrong key, got %v", err)
	}

	qReq.Ed25519Sig = sig
	if err := ledger.QuarantineWithOperatorSig(ctx, qReq); err != nil {
		t.Fatalf("operator quarantine failed: %v", err)
	}
	// Replay must fail.
	if err := ledger.QuarantineWithOperatorSig(ctx, qReq); !errors.Is(err, ErrNonceReplayed) {
		t.Fatalf("expected ErrNonceReplayed, got %v", err)
	}
	gotProd, err := ledger.Get(ctx, prodInv.ID)
	if err != nil || gotProd.State != StateQuarantined {
		t.Fatalf("expected quarantined state, got state=%q err=%v", gotProd.State, err)
	}

	// 3. session_ephemeral: severity capped at warn, TTL <= 4h, max 3/hour/session, FP circuit breaker.
	sp, wit = makeSpec("EPHEM_BAD_1")
	ep1, err := ledger.Register(ctx, model.InvariantRecord{
		RepoRoot:       repo,
		OwnerSession:   "sess-e",
		AuthorityClass: model.AuthoritySessionEphemeral,
		Severity:       SeverityBlock, // MUST cap to warn
		Kind:           KindPatternGuard,
		Spec:           sp,
		Witness:        wit,
		ExpiresAt:      now.Add(24 * time.Hour), // MUST clamp to 4h
	})
	if err != nil {
		t.Fatalf("register ep1: %v", err)
	}
	if ep1.Severity != SeverityWarn {
		t.Fatalf("expected severity capped to warn, got %q", ep1.Severity)
	}
	if ep1.ExpiresAt.Sub(now) != MaxSessionEphemeralTTL {
		t.Fatalf("expected TTL clamped to %v, got %v", MaxSessionEphemeralTTL, ep1.ExpiresAt.Sub(now))
	}

	// Register 2 more in same hour (total 3 allowed), 4th rejected.
	for i := 2; i <= 3; i++ {
		sp, wit = makeSpec(fmt.Sprintf("EPHEM_BAD_%d", i))
		if _, err := ledger.Register(ctx, model.InvariantRecord{
			RepoRoot: repo, OwnerSession: "sess-e", AuthorityClass: model.AuthoritySessionEphemeral,
			Kind: KindPatternGuard, Spec: sp, Witness: wit,
		}); err != nil {
			t.Fatalf("register ep%d: %v", i, err)
		}
	}
	sp, wit = makeSpec("EPHEM_BAD_4")
	if _, err := ledger.Register(ctx, model.InvariantRecord{
		RepoRoot: repo, OwnerSession: "sess-e", AuthorityClass: model.AuthoritySessionEphemeral,
		Kind: KindPatternGuard, Spec: sp, Witness: wit,
	}); !errors.Is(err, ErrRateLimitExceeded) {
		t.Fatalf("expected ErrRateLimitExceeded on 4th ephemeral rule, got %v", err)
	}

	// FP circuit breaker: 2 true hits + 1 override by sess-1 (rate 0.33, distinct 1) -> stays active.
	_ = ledger.RecordTrueHit(ctx, ep1.ID)
	_ = ledger.RecordTrueHit(ctx, ep1.ID)
	r1, err := ledger.OverrideInvariant(ctx, ep1.ID, "sess-1", "x.go", "t1", "fp")
	if err != nil || r1.CircuitBreakerTripped {
		t.Fatalf("breaker must NOT trip on 1 distinct session: tripped=%v err=%v", r1.CircuitBreakerTripped, err)
	}
	// Same session overrides again (distinct still 1, rate 0.50) -> MUST NOT trip!
	r2, err := ledger.OverrideInvariant(ctx, ep1.ID, "sess-1", "x.go", "t2", "fp again")
	if err != nil || r2.CircuitBreakerTripped {
		t.Fatalf("breaker must NOT trip when distinct sessions < 2: tripped=%v err=%v", r2.CircuitBreakerTripped, err)
	}
	// Second distinct session overrides (distinct=2, override=3, total=5, rate=0.60 > 0.35) -> TRIPS!
	r3, err := ledger.OverrideInvariant(ctx, ep1.ID, "sess-2", "y.go", "t3", "also fp")
	if err != nil || !r3.CircuitBreakerTripped || r3.NewState != StateQuarantined {
		t.Fatalf("expected FP circuit breaker trip to quarantined, got %+v err=%v", r3, err)
	}

	// Blast radius >15% forces shadow.
	wideLedger, err := NewLedger(st,
		WithEpochDir(filepath.Join(dir, "epoch")),
		WithFileCounter(func(string, []string, []string) (int, int, error) {
			return 20, 100, nil // 20% > 15%
		}),
		WithBaselineHitCounter(func(model.InvariantRecord) (int, error) { return 0, nil }),
	)
	if err != nil {
		t.Fatalf("new wideLedger: %v", err)
	}
	sp, wit = makeSpec("WIDE_RULE")
	wideInv, err := wideLedger.Register(ctx, model.InvariantRecord{
		RepoRoot: repo, OwnerSession: "sess-wide", AuthorityClass: model.AuthoritySessionEphemeral,
		State: StateActive, Kind: KindPatternGuard, Spec: sp, Witness: wit,
	})
	if err != nil {
		t.Fatalf("register wideInv: %v", err)
	}
	if wideInv.State != StateShadow {
		t.Fatalf("expected >15%% glob radius to force shadow, got %q", wideInv.State)
	}

	// Baseline hits >5 forces shadow.
	noisyLedger, err := NewLedger(st,
		WithEpochDir(filepath.Join(dir, "epoch")),
		WithFileCounter(func(string, []string, []string) (int, int, error) { return 1, 100, nil }),
		WithBaselineHitCounter(func(model.InvariantRecord) (int, error) { return 6, nil }),
	)
	if err != nil {
		t.Fatalf("new noisyLedger: %v", err)
	}
	sp, wit = makeSpec("NOISY_RULE")
	noisyInv, err := noisyLedger.Register(ctx, model.InvariantRecord{
		RepoRoot: repo, OwnerSession: "sess-noisy", AuthorityClass: model.AuthoritySessionEphemeral,
		State: StateActive, Kind: KindPatternGuard, Spec: sp, Witness: wit,
	})
	if err != nil {
		t.Fatalf("register noisyInv: %v", err)
	}
	if noisyInv.State != StateShadow {
		t.Fatalf("expected >5 HEAD baseline hits to force shadow, got %q", noisyInv.State)
	}
}

func TestLedgerEpochIncidentsAndGraduation(t *testing.T) {
	st, dir := openTestStore(t)
	ledger, err := NewLedger(st, WithEpochDir(filepath.Join(dir, "epoch")))
	if err != nil {
		t.Fatalf("new ledger: %v", err)
	}
	ctx := context.Background()
	repo := filepath.Join(dir, "repo")

	// Epoch bump writes atomic .epoch file.
	e1, err := ledger.BumpImmunityEpoch(ctx, repo)
	if err != nil {
		t.Fatalf("bump epoch: %v", err)
	}
	fileEpoch, err := ledger.ReadEpochFile(repo)
	if err != nil || fileEpoch != e1 {
		t.Fatalf("epoch file mismatch: file=%d db=%d err=%v", fileEpoch, e1, err)
	}

	// Ingest all 3 remote incident templates.
	templates := []model.RemoteIncidentSignal{
		{IncidentID: "inc-1", ErrorClass: "http_403_rbac", FailingEndpoint: "/admin/"},
		{IncidentID: "inc-2", ErrorClass: "pg_rls_42501", FailingTable: "acp_handoffs"},
		{IncidentID: "inc-3", ErrorClass: "proxy_cidr_block", FailingEndpoint: "/internal/"},
	}
	var ids []string
	for _, sig := range templates {
		inv, err := ledger.IngestRemoteIncident(ctx, repo, sig)
		if err != nil {
			t.Fatalf("ingest %s: %v", sig.ErrorClass, err)
		}
		if inv.State != StateShadow || inv.Severity != SeverityWarn {
			t.Fatalf("expected safe shadow/warn rule for %s, got state=%q sev=%q", sig.ErrorClass, inv.State, inv.Severity)
		}
		if inv.AuthorityClass != model.AuthorityProdImmunity {
			t.Fatalf("expected prod_immunity authority, got %q", inv.AuthorityClass)
		}
		// Idempotent re-ingest returns same ID.
		inv2, err := ledger.IngestRemoteIncident(ctx, repo, sig)
		if err != nil || inv2.ID != inv.ID {
			t.Fatalf("expected idempotent ingest for %s: got %s vs %s err=%v", sig.ErrorClass, inv2.ID, inv.ID, err)
		}
		ids = append(ids, inv.ID)
	}

	// Graduate one invariant.
	grad, err := ledger.GraduateInvariant(ctx, ids[0], "origin/main:TestAdminRBAC")
	if err != nil {
		t.Fatalf("graduate: %v", err)
	}
	if grad.State != StateGraduated || grad.GraduatedRef != "origin/main:TestAdminRBAC" {
		t.Fatalf("unexpected graduated state: %+v", grad)
	}
	dbEpoch, _ := ledger.ImmunityEpoch(ctx, repo)
	diskEpoch, _ := ledger.ReadEpochFile(repo)
	if dbEpoch != diskEpoch || dbEpoch <= e1 {
		t.Fatalf("expected synced incremented epoch, db=%d disk=%d prev=%d", dbEpoch, diskEpoch, e1)
	}
}

func TestFirewallStage1AndStage3FailClosedRealGit(t *testing.T) {
	st, dir := openTestStore(t)
	nodeKP, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatalf("generate node key: %v", err)
	}
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	ledger, err := NewLedger(st,
		WithEpochDir(filepath.Join(dir, "epoch")),
		WithClock(func() time.Time { return now }),
		WithFileCounter(func(string, []string, []string) (int, int, error) { return 1, 100, nil }),
		WithBaselineHitCounter(func(model.InvariantRecord) (int, error) { return 0, nil }),
	)
	if err != nil {
		t.Fatalf("new ledger: %v", err)
	}
	fw, err := NewFirewall(ledger)
	if err != nil {
		t.Fatalf("new firewall: %v", err)
	}

	// Create real git repo with two trees: badTree and goodTree.
	repo := filepath.Join(dir, "repo")
	if err := os.MkdirAll(filepath.Join(repo, "internal", "pipe"), 0o755); err != nil {
		t.Fatal(err)
	}
	runGit(t, repo, "init")
	badSrc := `package pipe
func Call() { RunBriefingPipe(nil, Req{ActorRole: "system"}) }
`
	goodSrc := `package pipe
func Call() { RunBriefingPipe(nil, Req{ActorRole: "owner"}) }
`
	if err := os.WriteFile(filepath.Join(repo, "internal/pipe/pipe.go"), []byte(badSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, repo, "add", ".")
	runGit(t, repo, "commit", "-m", "bad")
	badTree := runGit(t, repo, "rev-parse", "HEAD^{tree}")

	if err := os.WriteFile(filepath.Join(repo, "internal/pipe/pipe.go"), []byte(goodSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, repo, "add", ".")
	runGit(t, repo, "commit", "-m", "good")
	goodTree := runGit(t, repo, "rev-parse", "HEAD^{tree}")

	ctx := context.Background()
	// Register T0 block AST rule.
	staticInv, err := ledger.Register(ctx, model.InvariantRecord{
		RepoRoot:        repo,
		OwnerSession:    "sys",
		AuthorityClass:  model.AuthorityConstitutional,
		State:           StateActive,
		Tier:            TierT0,
		Severity:        SeverityBlock,
		Kind:            KindASTCallContract,
		TargetGlobs:     []string{"internal/**/*.go"},
		PrefilterTokens: []string{"RunBriefingPipe"},
		Spec: mustJSON(t, ASTCallContractSpec{
			CallTarget:      "RunBriefingPipe",
			ArgField:        "ActorRole",
			ForbiddenValues: []string{"system"},
			RequiredValues:  []string{"owner"},
		}),
		Witness: mustJSON(t, WitnessSpec{
			FilePath: "pipe.go",
			MustFail: badSrc,
			MustPass: goodSrc,
		}),
	})
	if err != nil {
		t.Fatalf("register staticInv: %v", err)
	}

	// Register T0 exec_probe rule requiring SignedProof.
	probeInv, err := ledger.Register(ctx, model.InvariantRecord{
		RepoRoot:       repo,
		OwnerSession:   "sys",
		AuthorityClass: model.AuthorityProdImmunity,
		State:          StateActive,
		Tier:           TierT0,
		Severity:       SeverityBlock,
		Kind:           KindExecProbe,
		TargetGlobs:    []string{"internal/**/*.go"},
		Spec: mustJSON(t, ExecProbeSpec{
			RunnerKind: RunnerGoTest,
			Package:    "./internal/pipe",
			TestName:   "TestBriefingOwnerRole",
		}),
		Witness: mustJSON(t, WitnessSpec{
			MustFail: "system actor rejected",
			MustPass: "owner actor accepted",
		}),
	})
	if err != nil {
		t.Fatalf("register probeInv: %v", err)
	}

	// Stage 1: blocks bad candidate bytes.
	pre, err := fw.EvalPreToolUse(ctx, repo, "internal/pipe/pipe.go", []byte(badSrc), 0)
	if err != nil {
		t.Fatalf("stage1 bad: %v", err)
	}
	if !pre.Blocked || pre.Allowed {
		t.Fatalf("expected stage1 block on badSrc, got %+v", pre)
	}

	// Stage 1: allows good candidate bytes.
	pre, err = fw.EvalPreToolUse(ctx, repo, "internal/pipe/pipe.go", []byte(goodSrc), 0)
	if err != nil || !pre.Allowed {
		t.Fatalf("expected stage1 allow on goodSrc, got %+v err=%v", pre, err)
	}

	// Stage 1: prefilter skips invalid Go syntax when token absent.
	pre, err = fw.EvalPreToolUse(ctx, repo, "internal/pipe/other.go", []byte("not valid go {{{"), 0)
	if err != nil || !pre.Allowed {
		t.Fatalf("expected prefilter fast-path skip, got %+v err=%v", pre, err)
	}

	// Stage 1: timeout returns TimedOut=true.
	slowFW, _ := NewFirewall(ledger, WithEvalHook(func(ctx context.Context, _ model.InvariantRecord) {
		select {
		case <-ctx.Done():
		case <-time.After(200 * time.Millisecond):
		}
	}))
	preTimeout, err := slowFW.EvalPreToolUse(ctx, repo, "internal/pipe/pipe.go", []byte(goodSrc), 25*time.Millisecond)
	if err != nil {
		t.Fatalf("stage1 timeout err: %v", err)
	}
	if !preTimeout.TimedOut || preTimeout.Allowed {
		t.Fatalf("expected TimedOut=true and Allowed=false, got %+v", preTimeout)
	}

	// SignProof refuses unsandboxed proofs.
	_, err = SignProof("node-1", nodeKP.Private, model.SignedProof{
		RepoRoot: repo, InvariantID: probeInv.ID, PredicateHash: probeInv.PredicateHash,
		TreeOID: goodTree, SandboxEnforced: false, ExitCode: 0,
	})
	if !errors.Is(err, ErrSandboxNotEnforced) {
		t.Fatalf("expected ErrSandboxNotEnforced, got %v", err)
	}

	nodePubs := map[string]ed25519.PublicKey{"node-1": nodeKP.Public}

	// Stage 3 on badTree MUST fail closed even though working tree is already clean (goodSrc)!
	gate, err := fw.VerifyGateProofs(ctx, repo, badTree, []string{"internal/pipe/pipe.go"}, nodePubs, now)
	if err != nil {
		t.Fatalf("verify badTree err: %v", err)
	}
	if gate.Passed || len(gate.Failures) < 2 {
		t.Fatalf("expected fail-closed rejection for badTree (static+missing proof), got %+v", gate)
	}

	// Stage 3 on goodTree without proof MUST fail closed.
	gate, err = fw.VerifyGateProofs(ctx, repo, goodTree, []string{"internal/pipe/pipe.go"}, nodePubs, now)
	if err != nil || gate.Passed {
		t.Fatalf("expected fail-closed rejection for missing proof, got %+v err=%v", gate, err)
	}

	// Store tampered / invalid proofs -> MUST still fail closed.
	expiredProof, err := SignProof("node-1", nodeKP.Private, model.SignedProof{
		RepoRoot: repo, InvariantID: probeInv.ID, PredicateHash: probeInv.PredicateHash,
		TreeOID: goodTree, RunnerKind: RunnerGoTest, ExitCode: 0, SandboxEnforced: true,
		IssuedAt: now.Add(-2 * time.Hour), ExpiresAt: now.Add(-time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := fw.StoreProof(ctx, expiredProof); err != nil {
		t.Fatal(err)
	}
	gate, err = fw.VerifyGateProofs(ctx, repo, goodTree, []string{"internal/pipe/pipe.go"}, nodePubs, now)
	if err != nil || gate.Passed {
		t.Fatalf("expected expired proof to fail closed, got %+v err=%v", gate, err)
	}

	badExitProof, err := SignProof("node-1", nodeKP.Private, model.SignedProof{
		RepoRoot: repo, InvariantID: probeInv.ID, PredicateHash: probeInv.PredicateHash,
		TreeOID: goodTree, RunnerKind: RunnerGoTest, ExitCode: 1, SandboxEnforced: true,
		IssuedAt: now, ExpiresAt: now.Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = fw.StoreProof(ctx, badExitProof)

	wrongHashProof, err := SignProof("node-1", nodeKP.Private, model.SignedProof{
		RepoRoot: repo, InvariantID: probeInv.ID, PredicateHash: "deadbeef",
		TreeOID: goodTree, RunnerKind: RunnerGoTest, ExitCode: 0, SandboxEnforced: true,
		IssuedAt: now, ExpiresAt: now.Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = fw.StoreProof(ctx, wrongHashProof)

	tamperedProof, err := SignProof("node-1", nodeKP.Private, model.SignedProof{
		RepoRoot: repo, InvariantID: probeInv.ID, PredicateHash: probeInv.PredicateHash,
		TreeOID: goodTree, RunnerKind: RunnerGoTest, ExitCode: 0, SandboxEnforced: true,
		IssuedAt: now, ExpiresAt: now.Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	tamperedProof.StdoutDigest = "forged"
	_ = fw.StoreProof(ctx, tamperedProof)

	gate, err = fw.VerifyGateProofs(ctx, repo, goodTree, []string{"internal/pipe/pipe.go"}, nodePubs, now)
	if err != nil || gate.Passed {
		t.Fatalf("expected invalid/tampered proofs to fail closed, got %+v err=%v", gate, err)
	}

	// Valid proof passes!
	validProof, err := SignProof("node-1", nodeKP.Private, model.SignedProof{
		RepoRoot: repo, InvariantID: probeInv.ID, PredicateHash: probeInv.PredicateHash,
		TreeOID: goodTree, RunnerKind: RunnerGoTest, CmdHash: "abc", StdoutDigest: "def",
		ExitCode: 0, SandboxEnforced: true, IssuedAt: now, ExpiresAt: now.Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := fw.StoreProof(ctx, validProof); err != nil {
		t.Fatal(err)
	}
	gate, err = fw.VerifyGateProofs(ctx, repo, goodTree, []string{"internal/pipe/pipe.go"}, nodePubs, now)
	if err != nil || !gate.Passed || gate.VerifiedProofs != 1 || gate.CheckedRules != 2 {
		t.Fatalf("expected gate PASS on valid tree+proof, got %+v err=%v", gate, err)
	}

	// Alerts record + atomic single-delivery pop.
	_, err = fw.RecordAlert(ctx, model.InvariantAlert{
		RepoRoot: repo, SessionID: "sess-a", InvariantID: staticInv.ID, Severity: SeverityWarn, FilePath: "x.go",
	})
	if err != nil {
		t.Fatalf("record alert: %v", err)
	}
	pop1, err := fw.PopUnreadAlerts(ctx, "sess-a")
	if err != nil || len(pop1) != 1 {
		t.Fatalf("expected 1 unread alert, got %d err=%v", len(pop1), err)
	}
	pop2, err := fw.PopUnreadAlerts(ctx, "sess-a")
	if err != nil || len(pop2) != 0 {
		t.Fatalf("expected 0 unread alerts on second pop, got %d err=%v", len(pop2), err)
	}
}

func TestConcurrentRaceSafety(t *testing.T) {
	st, dir := openTestStore(t)
	ledger, err := NewLedger(st,
		WithEpochDir(filepath.Join(dir, "epoch")),
		WithFileCounter(func(string, []string, []string) (int, int, error) { return 1, 100, nil }),
		WithBaselineHitCounter(func(model.InvariantRecord) (int, error) { return 0, nil }),
	)
	if err != nil {
		t.Fatal(err)
	}
	fw, err := NewFirewall(ledger)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	repo := filepath.Join(dir, "repo")

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			pat := fmt.Sprintf("RACE_PAT_%d", i)
			inv, err := ledger.Register(ctx, model.InvariantRecord{
				RepoRoot:       repo,
				OwnerSession:   fmt.Sprintf("sess-%d", i),
				AuthorityClass: model.AuthoritySessionEphemeral,
				Kind:           KindPatternGuard,
				Spec:           mustJSON(t, PatternGuardSpec{Pattern: pat}),
				Witness:        mustJSON(t, WitnessSpec{MustFail: pat, MustPass: "ok"}),
			})
			if err != nil {
				t.Errorf("concurrent register %d: %v", i, err)
				return
			}
			_, _ = fw.EvalPreToolUse(ctx, repo, "a.go", []byte(pat), 0)
			_, _ = fw.RecordAlert(ctx, model.InvariantAlert{
				RepoRoot: repo, SessionID: fmt.Sprintf("sess-%d", i), InvariantID: inv.ID, Severity: SeverityWarn,
			})
			_, _ = fw.PopUnreadAlerts(ctx, fmt.Sprintf("sess-%d", i))
			_, _ = ledger.OverrideInvariant(ctx, inv.ID, fmt.Sprintf("ov-%d", i), "a.go", "t1", "test")
		}()
	}
	wg.Wait()
}
