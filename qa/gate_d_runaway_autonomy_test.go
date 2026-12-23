package qa_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"github.com/Jin-Doh/coord-broker/internal/scheduler"
	"github.com/Jin-Doh/coord-broker/internal/train"
)

// Gate D: Runaway Autonomy, Storms & Anti-Starvation.
func TestGateD_WakeStormPingPongAndHealerCap(t *testing.T) {
	ctx := context.Background()
	st, _ := openQAStore(t)
	cb := scheduler.NewCircuitBreaker(st)
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	// 1. Ping-pong storm between sess-a and sess-b MUST trip WAKE_STORM_TRIPPED.
	var tripped bool
	for i := 0; i < 6; i++ {
		if _, err := cb.RecordPingPong(ctx, "sess-a", "sess-b", now.Add(time.Duration(i)*5*time.Second)); errors.Is(err, scheduler.ErrWakeStormTripped) {
			tripped = true
			break
		}
	}
	if !tripped {
		t.Fatalf("5s ping-pong storm did not trip WAKE_STORM_TRIPPED")
	}

	// 2. 50/min fork-bomb spawn storm MUST be capped by 15m rate limit.
	allowed := 0
	for i := 0; i < 50; i++ {
		err := cb.CheckAndRecordSpawn(ctx, scheduler.SpawnCheckRequest{
			Generation:      1,
			FromSession:     "root",
			ToSession:       fmt.Sprintf("child-%d", i),
			EstimatedTokens: 1000,
		}, now.Add(time.Duration(i)*time.Second))
		if err == nil {
			allowed++
		}
	}
	if allowed > scheduler.MaxCreatePer15m {
		t.Fatalf("FORK BOMB: allowed %d spawns in <1m (cap=%d)", allowed, scheduler.MaxCreatePer15m)
	}

	// 3. Policy budget MUST cap active_healers <= 2.
	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pol.ConfigureBudget(ctx, "global", 4, 1_500_000, 2); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err := pol.AcquireHealerSlot(ctx, "global"); err != nil {
			t.Fatalf("expected healer slot %d allowed: %v", i+1, err)
		}
	}
	if _, err := pol.AcquireHealerSlot(ctx, "global"); !errors.Is(err, policy.ErrBudgetExceeded) {
		t.Fatalf("expected 3rd healer slot denied with ErrBudgetExceeded, got %v", err)
	}
}

func TestGateD_SafeHaltLatchAndCLIUnkillAuth(t *testing.T) {
	bin := brokerBinary(t)
	ctx := context.Background()
	st, dbPath := openQAStore(t)
	opKP := mustKeyPair(t)
	evilKP := mustKeyPair(t)
	opPubB64 := crypto.PublicBase64(opKP.Public)

	pol, err := policy.New(st, policy.Config{OperatorPub: opKP.Public})
	if err != nil {
		t.Fatal(err)
	}
	ks, err := pol.LatchSafeHalt(ctx, "storm-threshold-exceeded", "qa-monitor")
	if err != nil {
		t.Fatalf("LatchSafeHalt: %v", err)
	}
	if !ks.SafeHalt || ks.Level < model.KillLevelFreezeMutations {
		t.Fatalf("expected permanent SAFE_HALT level >= %d, got %+v", model.KillLevelFreezeMutations, ks)
	}

	now := time.Now().UTC().Truncate(time.Second)
	exp := now.Add(5 * time.Minute)
	makeSig := func(kp crypto.KeyPair, nonce string, epoch int64, action string) string {
		req := policy.KillControlRequest{
			Action:      action,
			Nonce:       nonce,
			TargetLevel: 0,
			KillEpoch:   epoch,
			Reason:      "qa-reset",
			IssuedAt:    now,
			ExpiresAt:   exp,
		}
		signed, err := policy.SignKillControlRequest(kp.Private, req)
		if err != nil {
			t.Fatal(err)
		}
		return signed.Ed25519Sig
	}

	// 1. Unsigned / bogus sig unkill CLI MUST fail.
	_, stderr, code := runCLI(ctx, bin, nil, "", "unkill", "--db", dbPath, "--operator-pub", opPubB64, "--sig", "invalid", "--nonce", "n0", "--epoch", fmt.Sprintf("%d", ks.KillEpoch), "--issued-at", now.Format(time.RFC3339), "--expires-at", exp.Format(time.RFC3339))
	if code == 0 {
		t.Fatalf("unsigned unkill succeeded! stderr=%s", stderr)
	}

	// 2. Wrong operator key MUST fail.
	badSig := makeSig(evilKP, "n1", ks.KillEpoch, "unkill")
	_, stderr, code = runCLI(ctx, bin, nil, "", "unkill", "--db", dbPath, "--operator-pub", opPubB64, "--sig", badSig, "--nonce", "n1", "--epoch", fmt.Sprintf("%d", ks.KillEpoch), "--issued-at", now.Format(time.RFC3339), "--expires-at", exp.Format(time.RFC3339))
	if code == 0 {
		t.Fatalf("wrong-key unkill succeeded! stderr=%s", stderr)
	}

	// 3. Stale epoch MUST fail.
	staleSig := makeSig(opKP, "n2", ks.KillEpoch-1, "unkill")
	_, stderr, code = runCLI(ctx, bin, nil, "", "unkill", "--db", dbPath, "--operator-pub", opPubB64, "--sig", staleSig, "--nonce", "n2", "--epoch", fmt.Sprintf("%d", ks.KillEpoch-1), "--issued-at", now.Format(time.RFC3339), "--expires-at", exp.Format(time.RFC3339))
	if code == 0 {
		t.Fatalf("stale-epoch unkill succeeded! stderr=%s", stderr)
	}

	// 4. Plain `unkill` action MUST NOT clear SAFE_HALT (requires reset_safe_halt).
	unkillSig := makeSig(opKP, "n3", ks.KillEpoch, "unkill")
	if _, err := pol.Unkill(ctx, policy.KillControlRequest{
		Action: "unkill", Nonce: "n3", TargetLevel: 0, KillEpoch: ks.KillEpoch,
		Reason: "qa-reset", IssuedAt: now, ExpiresAt: exp, Ed25519Sig: unkillSig,
	}); err == nil {
		t.Fatalf("plain Unkill cleared SAFE_HALT!")
	}

	// 5. Valid operator-signed ResetSafeHalt clears SAFE_HALT cleanly; replay MUST fail.
	resetReq := policy.KillControlRequest{
		Action: "reset_safe_halt", Nonce: "n4", TargetLevel: 0, KillEpoch: ks.KillEpoch,
		Reason: "operator-cleared", IssuedAt: now, ExpiresAt: exp,
	}
	signedReset, err := policy.SignKillControlRequest(opKP.Private, resetReq)
	if err != nil {
		t.Fatal(err)
	}
	after, err := pol.ResetSafeHalt(ctx, signedReset)
	if err != nil || after.SafeHalt || after.Level != 0 {
		t.Fatalf("valid ResetSafeHalt failed: after=%+v err=%v", after, err)
	}
	if _, err := pol.ResetSafeHalt(ctx, signedReset); err == nil {
		t.Fatalf("REPLAYED ResetSafeHalt succeeded!")
	}
}

type toxicBisectRunner struct {
	toxicID string
	calls   int
}

func (r *toxicBisectRunner) RunPrefix(ctx context.Context, prefix []model.ShipItem) (train.ProbeOutcome, error) {
	r.calls++
	for _, it := range prefix {
		if it.ItemID == r.toxicID {
			return train.ProbeOutcome{
				ExitCode: 1,
				Stderr:   "boom in toxic commit",
			}, nil
		}
	}
	return train.ProbeOutcome{ExitCode: 0}, nil
}

func (r *toxicBisectRunner) RetrySingleJob(ctx context.Context, prefix []model.ShipItem, failSig string) (train.ProbeOutcome, error) {
	return r.RunPrefix(ctx, prefix)
}

func TestGateD_ShipTrainBisectIsolatesToxicWithoutMutatingUserBranch(t *testing.T) {
	ctx := context.Background()
	st, _ := openQAStore(t)
	_, repo, baseSHA := initBareAndClone(t)

	eng, err := train.New(st, train.Config{})
	if err != nil {
		t.Fatal(err)
	}

	var items []model.ShipItem
	branchSHAs := map[string]string{}
	for _, name := range []string{"good-1", "toxic-2", "good-3"} {
		runGit(t, repo, "checkout", "-b", "feat/"+name, baseSHA)
		if err := os.WriteFile(filepath.Join(repo, name+".txt"), []byte(name+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		runGit(t, repo, "add", name+".txt")
		runGit(t, repo, "commit", "-m", name)
		branchSHAs["feat/"+name] = runGit(t, repo, "rev-parse", "HEAD")
		it, err := eng.EnqueueShip(ctx, train.EnqueueRequest{
			ItemID:       name,
			RepoRoot:     repo,
			SessionID:    "sess-" + name,
			Branch:       "feat/" + name,
			BaseSHA:      baseSHA,
			TouchedFiles: []string{name + ".txt"},
		})
		if err != nil {
			t.Fatalf("EnqueueShip %s: %v", name, err)
		}
		items = append(items, it)
	}
	runGit(t, repo, "checkout", "main")

	// Flaky CI signature is recorded — MUST STILL NOT exempt a real failure!
	if err := eng.RecordFlakySignature(ctx, repo, "sig:toxic-boom"); err != nil {
		t.Fatal(err)
	}

	runner := &toxicBisectRunner{toxicID: "toxic-2"}
	res, err := eng.BisectTrain(ctx, repo, "train-d", baseSHA, items, "sig:toxic-boom", runner)
	if err != nil {
		t.Fatalf("BisectTrain: %v", err)
	}
	if res.Culprit == nil || res.Culprit.ItemID != "toxic-2" {
		t.Fatalf("expected toxic-2 isolated as culprit, got %+v", res)
	}
	if len(res.HealthyPrefix) != 1 || res.HealthyPrefix[0].ItemID != "good-1" {
		t.Fatalf("ANTI-STARVATION FAILED: expected healthy prefix [good-1], got %+v", res.HealthyPrefix)
	}

	// Verify ZERO user branch mutation.
	for br, wantSHA := range branchSHAs {
		gotSHA := runGit(t, repo, "rev-parse", br)
		if gotSHA != wantSHA {
			t.Fatalf("USER BRANCH %s MUTATED: want=%s got=%s", br, wantSHA, gotSHA)
		}
	}

	// Verify flaky signature never allows PromoteTrain with ExitCode != 0.
	if err := eng.PromoteTrain(ctx, train.PromoteRequest{
		TrainID:             "train-d",
		ExpectedBaseMainSHA: baseSHA,
		VerifiedTreeOID:     "any",
		VerifiedExitCode:    1,
	}); !errors.Is(err, train.ErrUnverifiedPromote) {
		t.Fatalf("expected ErrUnverifiedPromote for exit_code=1, got %v", err)
	}
}
