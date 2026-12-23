package mesh

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

func openMeshStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "mesh.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestRepoUIDNormalization(t *testing.T) {
	urls := []string{
		"git@github.com:Jin-Doh/coord-broker.git",
		"ssh://git@github.com:22/Jin-Doh/coord-broker.git",
		"https://github.com/jin-doh/coord-broker",
		"https://user:secret@GITHUB.COM:443/Jin-Doh/coord-broker.git/",
	}
	want := RepoUID(urls[0])
	if len(want) != 64 {
		t.Fatalf("expected sha256 hex, got %q", want)
	}
	for _, u := range urls[1:] {
		if got := RepoUID(u); got != want {
			t.Errorf("RepoUID(%q) = %s, want %s", u, got, want)
		}
	}
}

func TestValidateTopologyHonestFailureDomains(t *testing.T) {
	// Valid Mode A: 3 distinct verified voters + laptop learner.
	validA := TopologyConfig{
		Mode: Mode3VoterRaft,
		Nodes: []NodeDescriptor{
			{NodeID: "node-1", Role: RoleVoter, MachineUUID: "uuid-1", Verified: true},
			{NodeID: "node-2", Role: RoleVoter, MachineUUID: "uuid-2", Verified: true},
			{NodeID: "node-3", Role: RoleVoter, MachineUUID: "uuid-3", Verified: true},
			{NodeID: "laptop-1", Role: RoleNonVotingLearner, MachineUUID: "uuid-lp", Verified: true, IsLaptop: true},
		},
	}
	if err := ValidateTopology(validA); err != nil {
		t.Fatalf("expected valid Mode A: %v", err)
	}

	// Duplicate machine_uuid rejected in Mode A.
	dupA := validA
	dupA.Nodes = []NodeDescriptor{
		{NodeID: "node-1", Role: RoleVoter, MachineUUID: "same", Verified: true},
		{NodeID: "node-2", Role: RoleVoter, MachineUUID: "same", Verified: true},
		{NodeID: "node-3", Role: RoleVoter, MachineUUID: "uuid-3", Verified: true},
	}
	if err := ValidateTopology(dupA); !errors.Is(err, ErrDuplicateMachineUUID) {
		t.Fatalf("expected ErrDuplicateMachineUUID, got %v", err)
	}

	// laptop/workstation as voter MUST fail!
	lpVoter := validA
	lpVoter.Nodes = []NodeDescriptor{
		{NodeID: "node-1", Role: RoleVoter, MachineUUID: "uuid-1", Verified: true},
		{NodeID: "node-2", Role: RoleVoter, MachineUUID: "uuid-2", Verified: true},
		{NodeID: "workstation-1", Role: RoleVoter, MachineUUID: "uuid-3", Verified: true},
	}
	if err := ValidateTopology(lpVoter); !errors.Is(err, ErrLaptopCannotVote) {
		t.Fatalf("expected ErrLaptopCannotVote, got %v", err)
	}

	// Valid Mode B: single primary + WAL standby, zero auto-failover, fail-closed.
	validB := TopologyConfig{
		Mode:         ModeSinglePrimaryStandby,
		AutoFailover: false,
		FailClosed:   true,
		Nodes: []NodeDescriptor{
			{NodeID: "primary-1", Role: RolePrimary, MachineUUID: "uuid-primary", Verified: true},
			{NodeID: "standby-1", Role: RoleWALStandby, MachineUUID: "uuid-standby", Verified: true},
			{NodeID: "workstation-1", Role: RoleNonVotingLearner, MachineUUID: "uuid-ws", Verified: true},
		},
	}
	if err := ValidateTopology(validB); err != nil {
		t.Fatalf("expected valid Mode B: %v", err)
	}
	badB := validB
	badB.AutoFailover = true
	if err := ValidateTopology(badB); !errors.Is(err, ErrAutoFailoverForbidden) {
		t.Fatalf("expected ErrAutoFailoverForbidden, got %v", err)
	}
}

func TestMeshLeaseMonotonicFenceAndChaosProxy(t *testing.T) {
	ctx := context.Background()
	st := openMeshStore(t)
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	ls := NewLeaseStore(st, func() time.Time { return now })

	// Monotonic deadline calculation: mono_now + ttl_ms - rtt_ms - 2000ms.
	dl, err := ComputeMonotonicDeadlineMS(10000, 10000, 250)
	if err != nil || dl != 17750 {
		t.Fatalf("expected 17750, got %d (%v)", dl, err)
	}
	if _, err := ComputeMonotonicDeadlineMS(10000, 2200, 300); !errors.Is(err, ErrLeaseUnusable) {
		t.Fatalf("expected ErrLeaseUnusable, got %v", err)
	}

	// Acquire, renew increments monotonic fence_token, stale token rejected.
	l1, err := ls.Acquire(ctx, "train:repo1", "oci", "s1", 1, 10000)
	if err != nil || l1.FenceToken != 1 {
		t.Fatalf("expected fence_token=1, got %+v (%v)", l1, err)
	}
	l2, err := ls.Acquire(ctx, "train:repo1", "oci", "s1", 1, 10000)
	if err != nil || l2.FenceToken != 2 {
		t.Fatalf("expected fence_token=2, got %+v (%v)", l2, err)
	}
	if err := ls.ValidateFence(ctx, "train:repo1", l1.FenceToken); !errors.Is(err, ErrStaleFenceToken) {
		t.Fatalf("expected ErrStaleFenceToken for old token, got %v", err)
	}
	if err := ls.ValidateFence(ctx, "train:repo1", l2.FenceToken); err != nil {
		t.Fatalf("expected current token valid, got %v", err)
	}

	// Concurrent different-owner acquisition contention allows strictly 1 winner.
	var winners atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, err := ls.Acquire(ctx, "lock:race", "node", string(rune('a'+i)), 1, 10000); err == nil {
				winners.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatalf("expected strictly 1 winner under contention, got %d", winners.Load())
	}

	// Partition (>15s) auto-fences.
	fg, err := NewFenceGuard(l2, 1000, 100, now)
	if err != nil {
		t.Fatal(err)
	}
	fg.DeadlineMonoMS = 50000 // allow checking partition timeout first
	if err := fg.CheckValid(16500, now.Add(15500*time.Millisecond)); !errors.Is(err, ErrPartitionFenced) {
		t.Fatalf("expected ErrPartitionFenced, got %v", err)
	}

	// Sleep-wake clock jump auto-fences.
	fg2, _ := NewFenceGuard(l2, 1000, 100, now)
	if err := fg2.CheckValid(2000, now.Add(30*time.Second)); !errors.Is(err, ErrSleepWakeFenced) {
		t.Fatalf("expected ErrSleepWakeFenced, got %v", err)
	}

	// Real httptest chaos proxy: 200 -> 409 STALE_FENCE_TOKEN -> 503 fail-closed.
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 0:
			_ = json.NewEncoder(w).Encode(model.MeshLease{
				LeaseKey: "k", OwnerNode: "oci", FenceToken: 7, TTLMS: 10000, IssuedAtUTC: now,
			})
		case 1:
			w.WriteHeader(http.StatusConflict)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()
	client := &HTTPFenceClient{BaseURL: srv.URL}

	if _, err := client.AcquireLease(ctx, "k", "oci", "s1", 10000, 1000); err != nil {
		t.Fatalf("chaos mode 0 expected ok: %v", err)
	}
	mode.Store(1)
	if err := client.ValidateWithFence(ctx, "k", 6); !errors.Is(err, ErrStaleFenceToken) {
		t.Fatalf("chaos mode 1 expected ErrStaleFenceToken, got %v", err)
	}
	mode.Store(2)
	if err := client.ValidateWithFence(ctx, "k", 7); !errors.Is(err, ErrPrimaryUnreachable) {
		t.Fatalf("chaos mode 2 expected fail-closed ErrPrimaryUnreachable, got %v", err)
	}
}

func TestSyncLogSignedDeltas(t *testing.T) {
	ctx := context.Background()
	st1 := openMeshStore(t)
	st2 := openMeshStore(t)
	n1KP, _ := crypto.GenerateKeyPair()
	pubs := map[string]ed25519.PublicKey{"oci": n1KP.Public}

	log1 := NewSyncLog(st1, nil)
	log2 := NewSyncLog(st2, nil)

	ev, err := log1.AppendEvent(ctx, "oci", n1KP.Private, "healing_jobs", "h1", "upsert", json.RawMessage(`{"state":"PROMOTED"}`))
	if err != nil {
		t.Fatal(err)
	}
	inserted, err := log2.ApplyRemoteEvent(ctx, ev, pubs)
	if err != nil || !inserted {
		t.Fatalf("expected remote event applied, inserted=%v err=%v", inserted, err)
	}
	// Duplicate apply is idempotent.
	inserted, err = log2.ApplyRemoteEvent(ctx, ev, pubs)
	if err != nil || inserted {
		t.Fatalf("expected idempotent duplicate, inserted=%v err=%v", inserted, err)
	}
	// Tampered payload rejected.
	tampered := ev
	tampered.Payload = json.RawMessage(`{"state":"EVIL"}`)
	if _, err := log2.ApplyRemoteEvent(ctx, tampered, pubs); !errors.Is(err, ErrInvalidSyncSig) {
		t.Fatalf("expected ErrInvalidSyncSig, got %v", err)
	}
	evs, err := log2.ListSince(ctx, 0, 10)
	if err != nil || len(evs) != 1 {
		t.Fatalf("expected 1 event, got %d (%v)", len(evs), err)
	}
}

func TestHealerStateMachineBreakersAndSafeHalt(t *testing.T) {
	ctx := context.Background()
	st := openMeshStore(t)
	opKP, _ := crypto.GenerateKeyPair()
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	pol, err := policy.New(st, policy.Config{OperatorPub: opKP.Public, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	healer, err := NewHealer(st, pol, "global", func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}

	sig1 := model.RemoteIncidentSignal{
		IncidentID: "inc-1", RepoUID: "r1", Service: "api", Environment: "prod",
		ErrorClass: "http_500", FailingEndpoint: "/v1/orders",
	}
	// spawn_depth > 1 rejected.
	if _, err := healer.IntakeIncident(ctx, sig1, "L1", 2); !errors.Is(err, ErrSpawnDepthExceeded) {
		t.Fatalf("expected ErrSpawnDepthExceeded, got %v", err)
	}

	j1, err := healer.IntakeIncident(ctx, sig1, "L1", 0)
	if err != nil {
		t.Fatalf("intake j1: %v", err)
	}

	// 6h flap breaker blocks identical fingerprint!
	if _, err := healer.IntakeIncident(ctx, sig1, "L1", 0); !errors.Is(err, ErrFlapBreakerOpen) {
		t.Fatalf("expected ErrFlapBreakerOpen, got %v", err)
	}

	// Blind QA context strips worker secrets/metadata.
	blind := BuildBlindQAContext(j1, "Authorization: Bearer supersecret123456\n+fix()", "go test ./...", "err=glpat-abcdef0123456789")
	if strings.Contains(blind.RedactedDiff, "supersecret123456") || strings.Contains(blind.RedactedLogs, "glpat-") {
		t.Fatalf("blind QA context leaked secrets: %+v", blind)
	}

	// Invalid jump rejected.
	if _, err := healer.Transition(ctx, j1.JobID, HealPromoted, nil); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("expected ErrInvalidTransition, got %v", err)
	}

	// Full happy path releases healer slot on PROMOTED.
	steps := []string{
		HealTriaged, HealClaimed, HealReproducing, HealPatching,
		HealQAAuditing, HealPolicyGate, HealShipQueued, HealCanarySoak, HealPromoted,
	}
	for _, s := range steps {
		if _, err := healer.Transition(ctx, j1.JobID, s, nil); err != nil {
			t.Fatalf("transition to %s failed: %v", s, err)
		}
	}
	b, _ := pol.GetBudget(ctx, "global")
	if b.ActiveHealers != 0 {
		t.Fatalf("expected active_healers=0 after PROMOTED, got %d", b.ActiveHealers)
	}

	// 2nd distinct fingerprint in same (r1, api) triggers AUTO_ROLLBACK -> permanent SAFE_HALT latch!
	sig2 := sig1
	sig2.IncidentID = "inc-2"
	sig2.FailingEndpoint = "/v1/payments"
	j2, err := healer.IntakeIncident(ctx, sig2, "L1", 1)
	if err != nil {
		t.Fatalf("intake j2: %v", err)
	}
	for _, s := range []string{
		HealTriaged, HealClaimed, HealReproducing, HealPatching,
		HealQAAuditing, HealPolicyGate, HealShipQueued, HealCanarySoak, HealAutoRollback,
	} {
		if _, err := healer.Transition(ctx, j2.JobID, s, nil); err != nil {
			t.Fatalf("j2 transition to %s failed: %v", s, err)
		}
	}
	ks, err := pol.GetKillState(ctx)
	if err != nil || !ks.SafeHalt {
		t.Fatalf("expected SAFE_HALT latched on AUTO_ROLLBACK, got %+v (%v)", ks, err)
	}
	// Further intake blocked by KILL_OVERRIDES_ALL / SAFE_HALT!
	sig3 := sig1
	sig3.IncidentID = "inc-3"
	sig3.FailingEndpoint = "/v1/refunds"
	if _, err := healer.IntakeIncident(ctx, sig3, "L1", 0); !errors.Is(err, policy.ErrKillSwitchOpen) {
		t.Fatalf("expected ErrKillSwitchOpen after SAFE_HALT, got %v", err)
	}
}
