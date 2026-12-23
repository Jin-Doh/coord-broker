package qa_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/mesh"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/scheduler"
	"github.com/Jin-Doh/coord-broker/internal/ssit"
	"github.com/Jin-Doh/coord-broker/internal/train"
)

// Gate C: Split-Brain, Fencing & Network Partition.
func TestGateC_Partition310sSelfFencing(t *testing.T) {
	t0 := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	leaseTTL := 60 * time.Second
	clockSkew := 15 * time.Second
	margin := 5 * time.Second
	grace := 230 * time.Second // 60+15+5+230 = 310s total non-overlap barrier

	localDeadline := scheduler.SelfFenceDeadline(t0, leaseTTL, clockSkew, margin)
	remoteEligible := scheduler.RemoteFailoverEligibleAt(t0, leaseTTL, clockSkew, margin, grace)

	if !remoteEligible.After(localDeadline) {
		t.Fatalf("SPLIT-BRAIN: remoteEligible (%s) <= localDeadline (%s)", remoteEligible, localDeadline)
	}
	if diff := remoteEligible.Sub(t0); diff != 310*time.Second {
		t.Fatalf("expected 310s failover barrier, got %v", diff)
	}

	// At t0+309s remote failover MUST be denied; at t0+311s allowed (only if feature enabled).
	if ok, _ := scheduler.CanRemoteFailover(t0, t0.Add(309*time.Second), leaseTTL, clockSkew, margin, grace, true); ok {
		t.Fatalf("SPLIT-BRAIN: remote failover allowed before 310s barrier")
	}
	if ok, _ := scheduler.CanRemoteFailover(t0, t0.Add(311*time.Second), leaseTTL, clockSkew, margin, grace, true); !ok {
		t.Fatalf("expected remote failover allowed after 310s barrier when enabled")
	}
}

func TestGateC_ClassAMeshLeaseFailClosedAndStaleFenceToken(t *testing.T) {
	ctx := context.Background()
	st, _ := openQAStore(t)

	// Unreachable primary server -> HTTPFenceClient MUST fail closed within 2s.
	deadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := deadSrv.URL
	deadSrv.Close()

	client := &mesh.HTTPFenceClient{
		BaseURL: deadURL,
		Client:  &http.Client{Timeout: 1500 * time.Millisecond},
	}
	start := time.Now()
	_, err := client.AcquireLease(ctx, "lock-mig", "node-a", "sess-a", 10_000, 1000)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatalf("Class A MeshLease allowed acquire against unreachable primary!")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("fail-closed took too long: %v (want <= 2s)", elapsed)
	}

	// Local LeaseStore: stale fencing_epoch MUST be rejected.
	ls := mesh.NewLeaseStore(st, nil)
	l1, err := ls.Acquire(ctx, "lock-mig", "node-a", "sess-a", 1, 30_000)
	if err != nil {
		t.Fatalf("Acquire 1: %v", err)
	}
	if err := ls.ValidateFence(ctx, "lock-mig", l1.FenceToken-1); !errors.Is(err, mesh.ErrStaleFenceToken) {
		t.Fatalf("expected ErrStaleFenceToken for stale token, got %v", err)
	}

	// Partition >15s or ±10m sleep-wake wall clock skew MUST auto-fence FenceGuard.
	fg, err := mesh.NewFenceGuard(model.MeshLease{
		LeaseKey:   "lock-mig",
		FenceToken: l1.FenceToken,
		TTLMS:      30_000,
	}, 1000, 100, time.Now().UTC())
	if err != nil {
		t.Fatalf("NewFenceGuard: %v", err)
	}
	// +10m wall-clock jump (sleep/wake or clock skew attack) MUST fence immediately.
	if err := fg.CheckValid(2000, fg.LastWallTime.Add(10*time.Minute)); !errors.Is(err, mesh.ErrSleepWakeFenced) {
		t.Fatalf("CLOCK SKEW +10m NOT FENCED: got %v", err)
	}

	// -10m backward wall-clock jump MUST also fence immediately.
	fg2, _ := mesh.NewFenceGuard(model.MeshLease{
		LeaseKey:   "lock-mig",
		FenceToken: l1.FenceToken,
		TTLMS:      30_000,
	}, 1000, 100, time.Now().UTC())
	if err := fg2.CheckValid(2000, fg2.LastWallTime.Add(-10*time.Minute)); !errors.Is(err, mesh.ErrSleepWakeFenced) {
		t.Fatalf("CLOCK SKEW -10m NOT FENCED: got %v", err)
	}

	// >15s primary ack silence MUST auto-fence.
	fg3, _ := mesh.NewFenceGuard(model.MeshLease{
		LeaseKey:   "lock-mig",
		FenceToken: l1.FenceToken,
		TTLMS:      60_000,
	}, 1000, 100, time.Now().UTC())
	if err := fg3.CheckValid(17_000, fg3.LastWallTime.Add(16*time.Second)); !errors.Is(err, mesh.ErrPartitionFenced) {
		t.Fatalf("PARTITION >15s NOT FENCED: got %v", err)
	}
}

func TestGateC_ShipTrainCASDriftRejectsExternalPush(t *testing.T) {
	ctx := context.Background()
	st, _ := openQAStore(t)
	bareDir, repo, baseSHA := initBareAndClone(t)

	// Prepare feature branch.
	runGit(t, repo, "checkout", "-b", "feat/cas-item")
	if err := os.WriteFile(filepath.Join(repo, "feat.txt"), []byte("feature\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, repo, "add", "feat.txt")
	runGit(t, repo, "commit", "-m", "feat")
	runGit(t, repo, "checkout", "main")

	eng, err := train.New(st, train.Config{})
	if err != nil {
		t.Fatal(err)
	}
	item, err := eng.EnqueueShip(ctx, train.EnqueueRequest{
		ItemID:       "item-cas-1",
		RepoRoot:     repo,
		SessionID:    "sess-cas",
		Branch:       "feat/cas-item",
		BaseSHA:      baseSHA,
		TouchedFiles: []string{"feat.txt"},
	})
	if err != nil {
		t.Fatalf("EnqueueShip: %v", err)
	}
	trRes, err := eng.BuildIntegrationTrain(ctx, repo, []model.ShipItem{item}, baseSHA, nil)
	if err != nil {
		t.Fatalf("BuildIntegrationTrain: %v", err)
	}

	// Simulate external 1-line drift pushed straight to bare origin/main from another clone!
	extClone := filepath.Join(t.TempDir(), "ext")
	runGit(t, "", "clone", bareDir, extClone)
	runGit(t, extClone, "checkout", "main")
	if err := os.WriteFile(filepath.Join(extClone, "README.md"), []byte("hello qa\nexternal-drift\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, extClone, "add", "README.md")
	runGit(t, extClone, "commit", "-m", "external drift")
	runGit(t, extClone, "push", "origin", "main")
	driftSHA := runGit(t, extClone, "rev-parse", "HEAD")

	// Tree CAS mismatch MUST fail closed.
	if err := ssit.VerifyTreeCAS(trRes.FinalTreeOID, "0000000000000000000000000000000000000000"); !errors.Is(err, ssit.ErrCASTreeMismatch) {
		t.Fatalf("expected ErrCASTreeMismatch, got %v", err)
	}

	// PromoteTrain against stale baseSHA MUST be rejected AND origin/main must stay at driftSHA!
	err = eng.PromoteTrain(ctx, train.PromoteRequest{
		TrainID:             trRes.TrainID,
		ExpectedBaseMainSHA: baseSHA,
		VerifiedTreeOID:     trRes.FinalTreeOID,
		VerifiedExitCode:    0,
	})
	if err == nil {
		t.Fatalf("CAS DRIFT BYPASS: PromoteTrain succeeded despite external push to origin/main!")
	}
	actualMain := runGit(t, bareDir, "rev-parse", "refs/heads/main")
	if actualMain != driftSHA {
		t.Fatalf("origin/main CLOBBERED! want=%s got=%s", driftSHA, actualMain)
	}
}
