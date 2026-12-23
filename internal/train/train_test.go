package train

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

type gitFixture struct {
	t      *testing.T
	bare   string
	repo   string
	mainSHA string
}

func newGitFixture(t *testing.T) gitFixture {
	t.Helper()
	ctx := context.Background()
	tmp := t.TempDir()
	bare := filepath.Join(tmp, "origin.git")
	repo := filepath.Join(tmp, "repo")
	if _, _, err := runGit(ctx, tmp, nil, "init", "--bare", "-b", "main", bare); err != nil {
		t.Fatalf("init bare: %v", err)
	}
	if _, _, err := runGit(ctx, tmp, nil, "clone", bare, repo); err != nil {
		t.Fatalf("clone: %v", err)
	}
	env := []string{
		"GIT_AUTHOR_NAME=dev", "GIT_AUTHOR_EMAIL=dev@local",
		"GIT_COMMITTER_NAME=dev", "GIT_COMMITTER_EMAIL=dev@local",
	}
	_, _, _ = runGit(ctx, repo, nil, "config", "user.name", "dev")
	_, _, _ = runGit(ctx, repo, nil, "config", "user.email", "dev@local")
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("base\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runGit(ctx, repo, env, "add", "."); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runGit(ctx, repo, env, "commit", "-m", "init"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runGit(ctx, repo, env, "push", "-u", "origin", "main"); err != nil {
		t.Fatal(err)
	}
	sha, err := resolveRefSHA(ctx, repo, "HEAD")
	if err != nil {
		t.Fatal(err)
	}
	return gitFixture{t: t, bare: bare, repo: repo, mainSHA: sha}
}

func (f gitFixture) createBranchCommit(branch, filename, content string) string {
	f.t.Helper()
	ctx := context.Background()
	env := []string{
		"GIT_AUTHOR_NAME=dev", "GIT_AUTHOR_EMAIL=dev@local",
		"GIT_COMMITTER_NAME=dev", "GIT_COMMITTER_EMAIL=dev@local",
	}
	wtDir := filepath.Join(f.t.TempDir(), "wt")
	if _, _, err := runGit(ctx, f.repo, env, "worktree", "add", "-b", branch, wtDir, f.mainSHA); err != nil {
		f.t.Fatalf("worktree add %s: %v", branch, err)
	}
	defer func() { _, _, _ = runGit(ctx, f.repo, env, "worktree", "remove", "--force", wtDir) }()
	if err := os.WriteFile(filepath.Join(wtDir, filename), []byte(content), 0o644); err != nil {
		f.t.Fatal(err)
	}
	if _, _, err := runGit(ctx, wtDir, env, "add", filename); err != nil {
		f.t.Fatal(err)
	}
	if _, _, err := runGit(ctx, wtDir, env, "commit", "-m", "feat: "+filename); err != nil {
		f.t.Fatal(err)
	}
	sha, err := resolveRefSHA(ctx, wtDir, "HEAD")
	if err != nil {
		f.t.Fatal(err)
	}
	return sha
}

func openTrainStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "train.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestEnqueuePinDAGMigrationBarrierAndAging(t *testing.T) {
	ctx := context.Background()
	f := newGitFixture(t)
	st := openTrainStore(t)
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	eng, err := New(st, Config{Remote: "origin", Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}

	shaA := f.createBranchCommit("feat/a", "a.txt", "A\n")
	shaB := f.createBranchCommit("feat/b", "b.txt", "B\n")
	shaC := f.createBranchCommit("feat/c", "c.txt", "C\n")

	itemA, err := eng.EnqueueShip(ctx, EnqueueRequest{
		ItemID: "a", RepoRoot: f.repo, SessionID: "s1", Branch: "feat/a",
		Migration: &MigrationSpec{Seq: 1, Reversible: true},
	})
	if err != nil {
		t.Fatalf("enqueue a: %v", err)
	}
	if itemA.PinnedSHA != shaA {
		t.Fatalf("expected pinned SHA %s, got %s", shaA, itemA.PinnedSHA)
	}
	// Verify immutable pin ref exists and user branch untouched.
	gotPin, err := resolveRefSHA(ctx, f.repo, PinnedRefPrefix+"a")
	if err != nil || gotPin != shaA {
		t.Fatalf("pin ref mismatch: %s (%v)", gotPin, err)
	}
	gotBranch, _ := resolveRefSHA(ctx, f.repo, "refs/heads/feat/a")
	if gotBranch != shaA {
		t.Fatalf("user branch mutated! got %s want %s", gotBranch, shaA)
	}

	// Higher migration seq auto-depends on lower seq; irreversible migration becomes Solo Barrier!
	itemB, err := eng.EnqueueShip(ctx, EnqueueRequest{
		ItemID: "b", RepoRoot: f.repo, SessionID: "s2", Branch: "feat/b",
		Migration: &MigrationSpec{Seq: 2, Reversible: false, ExpandContract: false},
	})
	if err != nil {
		t.Fatalf("enqueue b: %v", err)
	}
	if itemB.Priority != PriorityMigrationBarrier {
		t.Fatalf("expected migration_barrier priority, got %s", itemB.Priority)
	}

	// Cycle check rejects cyclic dep via Kahn algorithm.
	if _, err := eng.EnqueueShip(ctx, EnqueueRequest{
		ItemID: "c", RepoRoot: f.repo, SessionID: "s3", Branch: "feat/c",
		DependsOn: []string{"b"},
	}); err != nil {
		t.Fatalf("enqueue c: %v", err)
	}
	if err := CheckNoCycle([]string{"a", "b", "c"}, []model.ShipDep{
		{ItemID: "b", DependsOnItemID: "a"},
		{ItemID: "c", DependsOnItemID: "b"},
		{ItemID: "a", DependsOnItemID: "c"},
	}); !errors.Is(err, ErrCyclicDAG) {
		t.Fatalf("expected ErrCyclicDAG, got %v", err)
	}
	_ = shaB
	_ = shaC

	// Anti-starvation aging: record 2 delays on "c" and advance time > 20m -> AGED_HIGH slot 0.
	if err := eng.RecordDelay(ctx, f.repo, "c", "batch full"); err != nil {
		t.Fatal(err)
	}
	if err := eng.RecordDelay(ctx, f.repo, "c", "batch full"); err != nil {
		t.Fatal(err)
	}
	plan, err := eng.PlanNextBatch(ctx, f.repo, 8)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.AgedHighIDs["c"] {
		t.Fatalf("expected c marked AGED_HIGH after 2 delays")
	}
	// Because b depends on a, and c depends on b, a runs first in normal batch while b waits as Solo Barrier.
	if len(plan.Items) != 1 || plan.Items[0].ItemID != "a" {
		t.Fatalf("expected only [a] runnable before barrier b, got %+v", plan.Items)
	}

	// External drifts >= 3 forces Solo Express.
	for i := 0; i < 3; i++ {
		if err := eng.RecordExternalDrift(ctx, f.repo, "a", fmt.Sprintf("drift-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	plan, err = eng.PlanNextBatch(ctx, f.repo, 8)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Solo || plan.SoloReason != "solo_express" || plan.Items[0].ItemID != "a" {
		t.Fatalf("expected solo_express for a, got %+v", plan)
	}
}

func TestTwoLayerIntegrationDeterminismAndNoUnverifiedPromote(t *testing.T) {
	ctx := context.Background()
	f := newGitFixture(t)
	st := openTrainStore(t)
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	eng, _ := New(st, Config{Remote: "origin", Now: func() time.Time { return now }})

	sha1 := f.createBranchCommit("feat/one", "one.txt", "one\n")
	sha2 := f.createBranchCommit("feat/two", "two.txt", "two\n")
	it1, _ := eng.EnqueueShip(ctx, EnqueueRequest{ItemID: "i1", RepoRoot: f.repo, SessionID: "s1", Branch: "feat/one"})
	it2, _ := eng.EnqueueShip(ctx, EnqueueRequest{ItemID: "i2", RepoRoot: f.repo, SessionID: "s2", Branch: "feat/two"})

	// Non-deterministic regen MUST fail closed!
	counter := 0
	_, err := eng.BuildIntegrationTrain(ctx, f.repo, []model.ShipItem{it1, it2}, f.mainSHA, func(ctx context.Context, wt string, env []string) error {
		counter++
		return os.WriteFile(filepath.Join(wt, "gen.txt"), []byte(fmt.Sprintf("run-%d\n", counter)), 0o644)
	})
	if !errors.Is(err, ErrNonDeterministicRegen) {
		t.Fatalf("expected ErrNonDeterministicRegen, got %v", err)
	}

	// Deterministic hermetic regen succeeds and commits R_tip on top of S_1..S_M with attribution trailers.
	res, err := eng.BuildIntegrationTrain(ctx, f.repo, []model.ShipItem{it1, it2}, f.mainSHA, func(ctx context.Context, wt string, env []string) error {
		joined := strings.Join(env, ";")
		if !strings.Contains(joined, "TZ=UTC") || !strings.Contains(joined, "LC_ALL=C") || !strings.Contains(joined, "SOURCE_DATE_EPOCH=") {
			return fmt.Errorf("missing hermetic env: %s", joined)
		}
		return os.WriteFile(filepath.Join(wt, "gen.txt"), []byte("deterministic-output\n"), 0o644)
	})
	if err != nil {
		t.Fatalf("BuildIntegrationTrain failed: %v", err)
	}
	if res.TrainHeadSHA == res.Layer1SHA {
		t.Fatalf("expected R_tip commit on top of Layer1SHA")
	}
	// Verify attribution trailers present in git log.
	logOut, _, err := runGit(ctx, f.repo, nil, "log", "--format=%B", res.BaseMainSHA+".."+res.TrainHeadSHA)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Coord-Item-ID: i1", "Coord-Item-ID: i2", "Coord-Layer: R_tip"} {
		if !strings.Contains(logOut, want) {
			t.Errorf("missing trailer %q in:\n%s", want, logOut)
		}
	}
	// Verify user branches remained untouched!
	if b1, _ := resolveRefSHA(ctx, f.repo, "refs/heads/feat/one"); b1 != sha1 {
		t.Fatalf("feat/one mutated!")
	}
	if b2, _ := resolveRefSHA(ctx, f.repo, "refs/heads/feat/two"); b2 != sha2 {
		t.Fatalf("feat/two mutated!")
	}

	// Non-zero exit code blocked even if flaky_signatures contains something!
	_ = eng.RecordFlakySignature(ctx, f.repo, "sig-flaky")
	if err := eng.PromoteTrain(ctx, PromoteRequest{
		TrainID: res.TrainID, ExpectedBaseMainSHA: f.mainSHA,
		VerifiedTreeOID: res.FinalTreeOID, VerifiedExitCode: 1,
	}); !errors.Is(err, ErrUnverifiedPromote) {
		t.Fatalf("expected ErrUnverifiedPromote, got %v", err)
	}

	// Simulate origin/main moving ahead -> INV-NO-UNVERIFIED-PROMOTE blocks promote (no fast-rebase bypass!).
	otherClone := filepath.Join(t.TempDir(), "other")
	if _, _, err := runGit(ctx, filepath.Dir(otherClone), nil, "clone", f.bare, otherClone); err != nil {
		t.Fatal(err)
	}
	env := []string{"GIT_AUTHOR_NAME=other", "GIT_AUTHOR_EMAIL=o@local", "GIT_COMMITTER_NAME=other", "GIT_COMMITTER_EMAIL=o@local"}
	_ = os.WriteFile(filepath.Join(otherClone, "other.txt"), []byte("concurrent\n"), 0o644)
	_, _, _ = runGit(ctx, otherClone, env, "add", "other.txt")
	_, _, _ = runGit(ctx, otherClone, env, "commit", "-m", "concurrent main")
	if _, _, err := runGit(ctx, otherClone, env, "push", "origin", "main"); err != nil {
		t.Fatal(err)
	}
	if err := eng.PromoteTrain(ctx, PromoteRequest{
		TrainID: res.TrainID, ExpectedBaseMainSHA: f.mainSHA,
		VerifiedTreeOID: res.FinalTreeOID, VerifiedExitCode: 0,
	}); !errors.Is(err, ErrBaseMainDrift) {
		t.Fatalf("expected ErrBaseMainDrift, got %v", err)
	}

	// Fresh train on new main SHA promotes cleanly via atomic CAS push!
	newMainSHA, err := lsRemoteMainSHA(ctx, f.repo, "origin")
	if err != nil {
		t.Fatal(err)
	}
	res2, err := eng.BuildIntegrationTrain(ctx, f.repo, []model.ShipItem{it1, it2}, newMainSHA, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.PromoteTrain(ctx, PromoteRequest{
		TrainID: res2.TrainID, ExpectedBaseMainSHA: newMainSHA,
		VerifiedTreeOID: res2.FinalTreeOID, VerifiedExitCode: 0,
	}); err != nil {
		t.Fatalf("PromoteTrain failed: %v", err)
	}
	afterMain, _ := lsRemoteMainSHA(ctx, f.repo, "origin")
	if afterMain != res2.TrainHeadSHA {
		t.Fatalf("expected origin/main=%s, got %s", res2.TrainHeadSHA, afterMain)
	}
}

type fakeBisectRunner struct {
	failIdx       int
	failStderr    string
	retryOutcomes []ProbeOutcome
	retryIdx      int
}

func (r *fakeBisectRunner) RunPrefix(_ context.Context, prefix []model.ShipItem) (ProbeOutcome, error) {
	if len(prefix)-1 >= r.failIdx {
		return ProbeOutcome{ExitCode: 1, Stderr: r.failStderr}, nil
	}
	return ProbeOutcome{ExitCode: 0}, nil
}

func (r *fakeBisectRunner) RetrySingleJob(_ context.Context, _ []model.ShipItem, _ string) (ProbeOutcome, error) {
	if r.retryIdx >= len(r.retryOutcomes) {
		return ProbeOutcome{ExitCode: 1, Stderr: r.failStderr}, nil
	}
	out := r.retryOutcomes[r.retryIdx]
	r.retryIdx++
	return out, nil
}

func TestClassifyAndBisect(t *testing.T) {
	ctx := context.Background()
	if got := ClassifyFailure(1, 429, "rate limit"); got != model.FailureInfraTransient {
		t.Fatalf("expected INFRA_TRANSIENT for 429, got %s", got)
	}
	if got := ClassifyFailure(1, 503, ""); got != model.FailureInfraTransient {
		t.Fatalf("expected INFRA_TRANSIENT for 503, got %s", got)
	}
	if got := ClassifyFailure(137, 0, "killed"); got != model.FailureInfraTransient {
		t.Fatalf("expected INFRA_TRANSIENT for OOM/137, got %s", got)
	}
	if got := ClassifyFailure(1, 0, "runner lost while running job"); got != model.FailureInfraTransient {
		t.Fatalf("expected INFRA_TRANSIENT for runner lost, got %s", got)
	}
	if got := ClassifyFailure(1, 0, "FAIL TestAuth: expected 200 got 403"); got != model.FailureCodeRegression {
		t.Fatalf("expected CODE_REGRESSION, got %s", got)
	}

	f := newGitFixture(t)
	st := openTrainStore(t)
	eng, _ := New(st, Config{Remote: "origin"})
	items := make([]model.ShipItem, 4)
	for i := 0; i < 4; i++ {
		br := fmt.Sprintf("feat/bis-%d", i)
		f.createBranchCommit(br, fmt.Sprintf("bis%d.txt", i), "x\n")
		it, err := eng.EnqueueShip(ctx, EnqueueRequest{
			ItemID: fmt.Sprintf("b%d", i), RepoRoot: f.repo, SessionID: "s1", Branch: br,
		})
		if err != nil {
			t.Fatal(err)
		}
		items[i] = it
	}

	failMsg := "FAIL TestOrder at 2026-12-22T12:00:00Z expected 42 got 0"
	failSig := ComputeFailSig(failMsg)

	// Flaky retry (only 1 of 2 reproduces) -> blame-only flaky_signatures, NO ejection!
	flakyRunner := &fakeBisectRunner{
		failIdx: 2, failStderr: failMsg,
		retryOutcomes: []ProbeOutcome{
			{ExitCode: 1, Stderr: failMsg},
			{ExitCode: 0},
		},
	}
	br1, err := eng.BisectTrain(ctx, f.repo, "trn-flaky", f.mainSHA, items, failSig, flakyRunner)
	if err != nil {
		t.Fatalf("bisect flaky: %v", err)
	}
	if br1.Culprit != nil || !br1.FlakyRecorded || br1.LLMTokensUsed != 0 {
		t.Fatalf("expected flaky recorded with no culprit & 0 tokens, got %+v", br1)
	}
	if ok, _ := eng.IsBlameOnlyFlaky(ctx, f.repo, failSig); !ok {
		t.Fatalf("expected failSig in flaky_signatures")
	}

	// 2 consecutive identical fail_sig reproductions -> eject b2 with FaultTicket!
	realRunner := &fakeBisectRunner{
		failIdx: 2, failStderr: "FAIL TestOrder at 2026-12-22T12:05:99Z expected 42 got 0",
		retryOutcomes: []ProbeOutcome{
			{ExitCode: 1, Stderr: "FAIL TestOrder at 2026-12-22T12:06:01Z expected 42 got 0"},
			{ExitCode: 1, Stderr: "FAIL TestOrder at 2026-12-22T12:06:02Z expected 42 got 0"},
		},
	}
	br2, err := eng.BisectTrain(ctx, f.repo, "trn-real", f.mainSHA, items, failSig, realRunner)
	if err != nil {
		t.Fatalf("bisect real: %v", err)
	}
	if br2.Culprit == nil || br2.Culprit.ItemID != "b2" || br2.FaultTicket == nil {
		t.Fatalf("expected b2 ejected with FaultTicket, got %+v", br2)
	}
	if br2.PipelinesUsed > MaxBisectPipelines || br2.LLMTokensUsed != 0 {
		t.Fatalf("budget violation: pipelines=%d tokens=%d", br2.PipelinesUsed, br2.LLMTokensUsed)
	}

	// Ejection count 2 -> solo_only; ejection count 3 -> BLOCKED_ESCALATED!
	_ = eng.EjectItem(ctx, "b2", *br2.FaultTicket)
	itB2, _ := eng.GetItem(ctx, "b2")
	if itB2.EjectionCount != 2 || itB2.State != StateQueued {
		t.Fatalf("expected ejection_count=2 queued, got %+v", itB2)
	}
	_ = eng.EjectItem(ctx, "b2", *br2.FaultTicket)
	itB2, _ = eng.GetItem(ctx, "b2")
	if itB2.EjectionCount != 3 || itB2.State != StateBlockedEscalated {
		t.Fatalf("expected BLOCKED_ESCALATED at 3 ejections, got %+v", itB2)
	}
}
