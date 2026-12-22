package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "nested", "broker.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(%q): %v", dbPath, err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Errorf("Close(): %v", err)
		}
	})
	return st
}

func TestDefaultDBPath(t *testing.T) {
	t.Setenv("COORD_BROKER_DB", "/tmp/custom-broker.db")
	if got := DefaultDBPath(); got != "/tmp/custom-broker.db" {
		t.Fatalf("DefaultDBPath() = %q, want /tmp/custom-broker.db", got)
	}
	t.Setenv("COORD_BROKER_DB", "")
	got := DefaultDBPath()
	if !strings.HasSuffix(got, filepath.Join(".local", "state", "coord-broker", "broker.db")) {
		t.Fatalf("DefaultDBPath() = %q, unexpected suffix", got)
	}
}

func TestSessionUpsertGetListAndPendingExternal(t *testing.T) {
	st := openTestStore(t)

	if _, err := st.GetSession("missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetSession(missing) err = %v, want ErrNotFound", err)
	}

	s1, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-1",
		RepoRoot:     "/repo/a",
		WorktreePath: "/repo/a/wt1",
		Branch:       "feat/one",
	})
	if err != nil {
		t.Fatalf("UpsertSession(s1): %v", err)
	}
	if s1.Status != model.StatusAnalyzing {
		t.Fatalf("default status = %q, want %q", s1.Status, model.StatusAnalyzing)
	}
	if s1.ClaimedPaths == nil || s1.ClaimedResources == nil || s1.DelegatedIssues == nil {
		t.Fatalf("expected non-nil empty slices, got %+v", s1)
	}

	_, err = st.UpsertSession(model.SessionRecord{
		SessionID: "sess-2",
		RepoRoot:  "/repo/a",
		Status:    model.StatusDone,
	})
	if err != nil {
		t.Fatalf("UpsertSession(s2): %v", err)
	}
	_, err = st.UpsertSession(model.SessionRecord{
		SessionID: "sess-3",
		RepoRoot:  "/repo/b",
		Status:    model.StatusImplementing,
	})
	if err != nil {
		t.Fatalf("UpsertSession(s3): %v", err)
	}

	activeA, err := st.ListActiveSessions("/repo/a", false)
	if err != nil {
		t.Fatalf("ListActiveSessions(a, false): %v", err)
	}
	if len(activeA) != 1 || activeA[0].SessionID != "sess-1" {
		t.Fatalf("activeA = %+v, want [sess-1]", activeA)
	}

	allA, err := st.ListActiveSessions("/repo/a", true)
	if err != nil {
		t.Fatalf("ListActiveSessions(a, true): %v", err)
	}
	if len(allA) != 2 {
		t.Fatalf("allA len = %d, want 2", len(allA))
	}

	// SetPendingExternal on a brand-new session creates a minimal row.
	pe := &model.PendingExternal{
		Kind:      "gitlab-pipeline",
		Ref:       "12345",
		Note:      "waiting for ci",
		StartedAt: time.Now().UTC().Truncate(time.Second),
	}
	if err := st.SetPendingExternal("sess-new", pe); err != nil {
		t.Fatalf("SetPendingExternal(set): %v", err)
	}
	gotNew, err := st.GetSession("sess-new")
	if err != nil {
		t.Fatalf("GetSession(sess-new): %v", err)
	}
	if gotNew.PendingExternal == nil || gotNew.PendingExternal.Ref != "12345" {
		t.Fatalf("PendingExternal = %+v, want ref=12345", gotNew.PendingExternal)
	}
	if err := st.SetPendingExternal("sess-new", nil); err != nil {
		t.Fatalf("SetPendingExternal(clear): %v", err)
	}
	gotCleared, err := st.GetSession("sess-new")
	if err != nil {
		t.Fatalf("GetSession(sess-new after clear): %v", err)
	}
	if gotCleared.PendingExternal != nil {
		t.Fatalf("expected PendingExternal nil, got %+v", gotCleared.PendingExternal)
	}
}

func TestRecordTouchedPathRuntimeStateAndAgreedCoordination(t *testing.T) {
	st := openTestStore(t)

	if err := st.RecordTouchedPath("s-touch", "/repo/t", "/repo/t/wt", "feat/t", "sha1", 0, "./core/a.go"); err != nil {
		t.Fatalf("RecordTouchedPath(1): %v", err)
	}
	if err := st.RecordTouchedPath("s-touch", "/repo/t", "/repo/t/wt", "feat/t", "sha2", 1, "core/b.go"); err != nil {
		t.Fatalf("RecordTouchedPath(2): %v", err)
	}
	if err := st.RecordTouchedPath("s-touch", "/repo/t", "/repo/t/wt", "feat/t", "sha2", 1, "core/a.go"); err != nil {
		t.Fatalf("RecordTouchedPath(dup): %v", err)
	}
	rec, err := st.GetSession("s-touch")
	if err != nil {
		t.Fatal(err)
	}
	if rec.Status != model.StatusImplementing || len(rec.TouchedPaths) != 2 || rec.TouchedPaths[0] != "core/a.go" || rec.TouchedPaths[1] != "core/b.go" {
		t.Fatalf("unexpected touched session: %+v", rec)
	}

	ts := time.Date(2026, 12, 22, 7, 30, 0, 0, time.UTC)
	if err := st.UpdateSessionRuntimeState("s-touch", "Live Title", "RUN_STATE_IDLE", ts); err != nil {
		t.Fatal(err)
	}
	rec, err = st.GetSession("s-touch")
	if err != nil {
		t.Fatal(err)
	}
	if rec.Title != "Live Title" || rec.RunState != "RUN_STATE_IDLE" || rec.LastActiveAt == nil || !rec.LastActiveAt.Equal(ts) {
		t.Fatalf("unexpected runtime state: %+v", rec)
	}

	agreed, err := st.HasAgreedCoordination("s-touch", "s-peer", "/repo/t")
	if err != nil || agreed {
		t.Fatalf("expected no agreement yet, got %v err=%v", agreed, err)
	}
	th, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo/t",
		InitiatorSession: "s-touch",
		TargetSession:    "s-peer",
		Intent:           "sync",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReplyCoordination(th.Thread.ThreadID, "s-peer", "ack", 0, json.RawMessage(`{}`), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CommitCoordination(CommitRequest{
		ThreadID:     th.Thread.ThreadID,
		ActorSession: "s-peer",
		Agreed:       true,
	}); err != nil {
		t.Fatal(err)
	}
	agreed, err = st.HasAgreedCoordination("s-peer", "s-touch", "/repo/t")
	if err != nil || !agreed {
		t.Fatalf("expected agreed coordination=true, got %v err=%v", agreed, err)
	}
}

func TestTouchHeartbeatPreservesClaims(t *testing.T) {
	st := openTestStore(t)

	// New session created via TouchHeartbeat.
	created, err := st.TouchHeartbeat("sess-hb-new", "/repo/x", "/repo/x/wt", "main", "abc123", 3)
	if err != nil {
		t.Fatalf("TouchHeartbeat(new): %v", err)
	}
	if created.Status != model.StatusAnalyzing || created.BehindMain != 3 || created.BaseCommitSHA != "abc123" {
		t.Fatalf("unexpected created heartbeat session: %+v", created)
	}

	pe := &model.PendingExternal{Kind: "gitlab-mr", Ref: "42", StartedAt: time.Now().UTC()}
	_, err = st.UpsertSession(model.SessionRecord{
		SessionID:        "sess-rich",
		RepoRoot:         "/repo/r",
		WorktreePath:     "/repo/r/wt1",
		Branch:           "feat/old",
		BaseCommitSHA:    "oldsha",
		BehindMain:       5,
		Status:           model.StatusImplementing,
		Summary:          "implementing broker",
		ClaimedPaths:     []string{"internal/store/"},
		ClaimedResources: []string{"pg:migrations"},
		DelegatedIssues:  []model.DelegatedIssue{{Issue: "PS-1", Owner: "sess-rich"}},
		PendingExternal:  pe,
	})
	if err != nil {
		t.Fatalf("UpsertSession(rich): %v", err)
	}

	time.Sleep(5 * time.Millisecond)
	updated, err := st.TouchHeartbeat("sess-rich", "/repo/r", "/repo/r/wt1", "feat/new", "newsha", 0)
	if err != nil {
		t.Fatalf("TouchHeartbeat(rich): %v", err)
	}
	if updated.Branch != "feat/new" || updated.BaseCommitSHA != "newsha" || updated.BehindMain != 0 {
		t.Fatalf("git metadata not updated: %+v", updated)
	}
	if updated.Status != model.StatusImplementing {
		t.Fatalf("status wiped: got %q, want %q", updated.Status, model.StatusImplementing)
	}
	if updated.Summary != "implementing broker" {
		t.Fatalf("summary wiped: got %q", updated.Summary)
	}
	if len(updated.ClaimedPaths) != 1 || updated.ClaimedPaths[0] != "internal/store/" {
		t.Fatalf("claimed_paths wiped: %+v", updated.ClaimedPaths)
	}
	if len(updated.ClaimedResources) != 1 || updated.ClaimedResources[0] != "pg:migrations" {
		t.Fatalf("claimed_resources wiped: %+v", updated.ClaimedResources)
	}
	if len(updated.DelegatedIssues) != 1 || updated.DelegatedIssues[0].Issue != "PS-1" {
		t.Fatalf("delegated_issues wiped: %+v", updated.DelegatedIssues)
	}
	if updated.PendingExternal == nil || updated.PendingExternal.Ref != "42" {
		t.Fatalf("pending_external wiped: %+v", updated.PendingExternal)
	}
}

func TestResourceLockLifecycleAndContention(t *testing.T) {
	st := openTestStore(t)

	if err := st.ReleaseResourceLock("/repo", "db", "a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ReleaseResourceLock(missing) = %v, want ErrNotFound", err)
	}

	lock, err := st.AcquireResourceLock("/repo", "db", "sess-a", "migrating", 10*time.Second)
	if err != nil {
		t.Fatalf("AcquireResourceLock(a): %v", err)
	}
	if lock.OwnerSession != "sess-a" {
		t.Fatalf("owner = %q, want sess-a", lock.OwnerSession)
	}

	// Same session can renew.
	if _, err := st.AcquireResourceLock("/repo", "db", "sess-a", "still migrating", 10*time.Second); err != nil {
		t.Fatalf("renew by owner failed: %v", err)
	}

	// Other session gets *LockConflictError.
	_, err = st.AcquireResourceLock("/repo", "db", "sess-b", "want db", 10*time.Second)
	var conflict *LockConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("expected *LockConflictError, got %T (%v)", err, err)
	}
	if conflict.OwnerSession != "sess-a" || conflict.Resource != "db" {
		t.Fatalf("unexpected conflict details: %+v", conflict)
	}

	// Wrong owner cannot release unexpired lock.
	if err := st.ReleaseResourceLock("/repo", "db", "sess-b"); !errors.As(err, &conflict) {
		t.Fatalf("wrong owner release = %v, want *LockConflictError", err)
	}

	if err := st.ReleaseResourceLock("/repo", "db", "sess-a"); err != nil {
		t.Fatalf("owner release failed: %v", err)
	}
	got, err := st.GetResourceLock("/repo", "db")
	if err != nil || got != nil {
		t.Fatalf("GetResourceLock after release = (%+v, %v), want (nil, nil)", got, err)
	}

	// Short TTL expiry purge.
	if _, err := st.AcquireResourceLock("/repo", "ci-port", "sess-a", "e2e", 40*time.Millisecond); err != nil {
		t.Fatalf("AcquireResourceLock(short): %v", err)
	}
	time.Sleep(80 * time.Millisecond)
	locks, err := st.ListResourceLocks("/repo")
	if err != nil {
		t.Fatalf("ListResourceLocks: %v", err)
	}
	if len(locks) != 0 {
		t.Fatalf("expected expired lock purged, got %+v", locks)
	}

	// Concurrent contention: exactly 1 winner out of 16 goroutines.
	const workers = 16
	var (
		wg        sync.WaitGroup
		winners   atomic.Int32
		conflicts atomic.Int32
		otherErrs atomic.Int32
		start     = make(chan struct{})
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			_, err := st.AcquireResourceLock("/repo", "hot-lock", fmt.Sprintf("w-%02d", id), "race", 30*time.Second)
			if err == nil {
				winners.Add(1)
				return
			}
			var lc *LockConflictError
			if errors.As(err, &lc) {
				conflicts.Add(1)
				return
			}
			otherErrs.Add(1)
		}(i)
	}
	close(start)
	wg.Wait()

	if winners.Load() != 1 || conflicts.Load() != workers-1 || otherErrs.Load() != 0 {
		t.Fatalf("lock race: winners=%d conflicts=%d otherErrs=%d", winners.Load(), conflicts.Load(), otherErrs.Load())
	}
}

func TestCoordRoundsAndEscalation(t *testing.T) {
	st := openTestStore(t)

	_, err := st.UpsertSession(model.SessionRecord{SessionID: "sess-a", RepoRoot: "/repo", Status: model.StatusImplementing})
	if err != nil {
		t.Fatalf("UpsertSession(a): %v", err)
	}
	_, err = st.UpsertSession(model.SessionRecord{SessionID: "sess-b", RepoRoot: "/repo", Status: model.StatusAnalyzing})
	if err != nil {
		t.Fatalf("UpsertSession(b): %v", err)
	}

	// Round 1 open.
	r1, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-a",
		TargetSession:    "sess-b",
		Intent:           "propose",
		Payload:          json.RawMessage(`{"paths":["core/a.go"]}`),
	})
	if err != nil {
		t.Fatalf("round 1: %v", err)
	}
	if r1.Escalated || r1.Thread.CurrentRound != 1 || r1.Thread.Status != model.ThreadOpen {
		t.Fatalf("unexpected r1: %+v", r1)
	}
	if !strings.Contains(r1.WakeupInstruction, "thread="+r1.Thread.ThreadID) ||
		!strings.Contains(r1.WakeupInstruction, "round=1") ||
		!strings.Contains(r1.WakeupInstruction, "from=sess-a") {
		t.Fatalf("unexpected wakeup instruction: %q", r1.WakeupInstruction)
	}

	// Both sessions must now be coordinating.
	sa, _ := st.GetSession("sess-a")
	sb, _ := st.GetSession("sess-b")
	if sa.Status != model.StatusCoordinating || sb.Status != model.StatusCoordinating {
		t.Fatalf("expected both coordinating, got a=%s b=%s", sa.Status, sb.Status)
	}

	// Round 2 reply (auto-increment round=0).
	r2, err := st.ReplyCoordination(r1.Thread.ThreadID, "sess-b", "counter", 0, json.RawMessage(`{"paths":["core/a.go","core/b.go"]}`), 0)
	if err != nil {
		t.Fatalf("round 2: %v", err)
	}
	if r2.Thread.CurrentRound != 2 || r2.Escalated {
		t.Fatalf("unexpected r2: %+v", r2)
	}

	// Round 3 reply.
	r3, err := st.ReplyCoordination(r1.Thread.ThreadID, "sess-a", "revise", 3, json.RawMessage(`{"note":"final offer"}`), 0)
	if err != nil {
		t.Fatalf("round 3: %v", err)
	}
	if r3.Thread.CurrentRound != 3 || r3.Escalated || len(r3.Thread.Rounds) != 3 {
		t.Fatalf("unexpected r3: %+v", r3)
	}

	// Round 4 auto-escalates with err == nil and restores prev statuses.
	r4, err := st.ReplyCoordination(r1.Thread.ThreadID, "sess-b", "still-disagree", 0, json.RawMessage(`{"note":"no"}`), 0)
	if err != nil {
		t.Fatalf("round 4 returned err: %v", err)
	}
	if !r4.Escalated || r4.Thread.Status != model.ThreadEscalated {
		t.Fatalf("expected escalated thread, got %+v", r4)
	}
	if !strings.Contains(r4.EscalationSummary, "R1 sess-a") || !strings.Contains(r4.EscalationSummary, "R3 sess-a") {
		t.Fatalf("escalation summary missing rounds: %q", r4.EscalationSummary)
	}

	sa, _ = st.GetSession("sess-a")
	sb, _ = st.GetSession("sess-b")
	if sa.Status != model.StatusImplementing || sb.Status != model.StatusAnalyzing {
		t.Fatalf("prev statuses not restored: a=%s (want implementing) b=%s (want analyzing)", sa.Status, sb.Status)
	}

	// Further replies on closed thread fail with ErrThreadClosed.
	if _, err := st.ReplyCoordination(r1.Thread.ThreadID, "sess-a", "late", 0, nil, 0); !errors.Is(err, ErrThreadClosed) {
		t.Fatalf("reply on closed thread = %v, want ErrThreadClosed", err)
	}
}

func TestCoordCommitAgreedAndRejected(t *testing.T) {
	st := openTestStore(t)

	_, _ = st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-a",
		RepoRoot:     "/repo",
		Status:       model.StatusAnalyzing,
		ClaimedPaths: []string{"a.go", "shared.go"},
	})
	_, _ = st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-b",
		RepoRoot:     "/repo",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"shared.go"},
	})

	openRes, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-a",
		TargetSession:    "sess-b",
		Intent:           "split",
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	if _, err := st.ReplyCoordination(openRes.Thread.ThreadID, "sess-b", "accept", 0, json.RawMessage(`{}`), 0); err != nil {
		t.Fatalf("reply sess-b: %v", err)
	}
	committed, err := st.CommitCoordination(CommitRequest{
		ThreadID:     openRes.Thread.ThreadID,
		ActorSession: "sess-a",
		Agreed:       true,
		OwnershipUpdates: []model.OwnershipUpdate{
			{
				SessionID:       "sess-a",
				ClaimedPaths:    []string{"a.go"},
				DelegatedIssues: []model.DelegatedIssue{{Issue: "PS-9", Owner: "sess-a", FromSession: "sess-b"}},
				Status:          model.StatusImplementing,
			},
			{
				SessionID:    "sess-b",
				ClaimedPaths: []string{}, // explicit clear
			},
		},
	})
	if err != nil {
		t.Fatalf("commit agreed: %v", err)
	}
	if committed.Status != model.ThreadAgreed {
		t.Fatalf("status = %q, want agreed", committed.Status)
	}

	sa, _ := st.GetSession("sess-a")
	sb, _ := st.GetSession("sess-b")
	if sa.Status != model.StatusImplementing || len(sa.ClaimedPaths) != 1 || sa.ClaimedPaths[0] != "a.go" {
		t.Fatalf("sess-a after commit: %+v", sa)
	}
	if sb.Status != model.StatusImplementing || len(sb.ClaimedPaths) != 0 {
		t.Fatalf("sess-b after commit: %+v", sb)
	}

	// Open second thread and reject.
	open2, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-a",
		TargetSession:    "sess-b",
		Intent:           "dispute",
	})
	if err != nil {
		t.Fatalf("open2: %v", err)
	}
	esc, err := st.CommitCoordination(CommitRequest{
		ThreadID:     open2.Thread.ThreadID,
		ActorSession: "sess-b",
		Agreed:       false,
	})
	if err != nil {
		t.Fatalf("commit rejected: %v", err)
	}
	if esc.Status != model.ThreadEscalated || esc.EscalationSummary == "" {
		t.Fatalf("expected escalated with summary, got %+v", esc)
	}
	sa, _ = st.GetSession("sess-a")
	sb, _ = st.GetSession("sess-b")
	if sa.Status != model.StatusImplementing || sb.Status != model.StatusImplementing {
		t.Fatalf("sessions not restored after reject: a=%s b=%s", sa.Status, sb.Status)
	}
}

func TestCoordGateBlocksThirdSession(t *testing.T) {
	st := openTestStore(t)

	_, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-a",
		TargetSession:    "sess-b",
		Intent:           "negotiate",
	})
	if err != nil {
		t.Fatalf("open a-b: %v", err)
	}

	if _, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-c",
		TargetSession:    "sess-a",
		Intent:           "interrupt-a",
	}); !errors.Is(err, ErrSessionBusy) {
		t.Fatalf("c->a err = %v, want ErrSessionBusy", err)
	}

	if _, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-b",
		TargetSession:    "sess-c",
		Intent:           "interrupt-b",
	}); !errors.Is(err, ErrSessionBusy) {
		t.Fatalf("b->c err = %v, want ErrSessionBusy", err)
	}

	// Orphan coordinating status without an open thread also blocks.
	_, _ = st.UpsertSession(model.SessionRecord{SessionID: "sess-orphan", RepoRoot: "/repo", Status: model.StatusCoordinating})
	if _, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-c",
		TargetSession:    "sess-orphan",
		Intent:           "test-orphan",
	}); !errors.Is(err, ErrSessionBusy) {
		t.Fatalf("c->orphan err = %v, want ErrSessionBusy", err)
	}
}

func TestCoordLeaseTTLExpiryRecovery(t *testing.T) {
	st := openTestStore(t)

	_, _ = st.UpsertSession(model.SessionRecord{SessionID: "sess-a", RepoRoot: "/repo", Status: model.StatusImplementing})
	_, _ = st.UpsertSession(model.SessionRecord{SessionID: "sess-b", RepoRoot: "/repo", Status: model.StatusAnalyzing})

	openRes, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-a",
		TargetSession:    "sess-b",
		Intent:           "short-lease",
		LeaseTTL:         50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("open short lease: %v", err)
	}

	pendingBefore, err := st.ListPendingThreadsFor("sess-b")
	if err != nil || len(pendingBefore) != 1 {
		t.Fatalf("pendingBefore = (%+v, %v), want 1", pendingBefore, err)
	}

	time.Sleep(100 * time.Millisecond)

	thr, err := st.GetThread(openRes.Thread.ThreadID)
	if err != nil {
		t.Fatalf("GetThread after expiry: %v", err)
	}
	if thr.Status != model.ThreadExpired {
		t.Fatalf("thread status = %q, want expired", thr.Status)
	}

	pendingAfter, err := st.ListPendingThreadsFor("sess-b")
	if err != nil || len(pendingAfter) != 0 {
		t.Fatalf("pendingAfter = (%+v, %v), want 0", pendingAfter, err)
	}

	sa, _ := st.GetSession("sess-a")
	sb, _ := st.GetSession("sess-b")
	if sa.Status != model.StatusImplementing || sb.Status != model.StatusAnalyzing {
		t.Fatalf("statuses after expiry: a=%s b=%s", sa.Status, sb.Status)
	}

	// Third session can now coordinate with sess-a.
	if _, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-c",
		TargetSession:    "sess-a",
		Intent:           "fresh",
	}); err != nil {
		t.Fatalf("expected sess-a available after expiry, got %v", err)
	}
}

func TestCoordDeadlockStressABvsBA(t *testing.T) {
	st := openTestStore(t)

	const iterations = 25
	for i := 0; i < iterations; i++ {
		var (
			wg      sync.WaitGroup
			start   = make(chan struct{})
			okCount atomic.Int32
			busyCnt atomic.Int32
			badErrs atomic.Int32
			winID   atomic.Value
		)
		pairs := [][2]string{{"alpha", "beta"}, {"beta", "alpha"}}
		for _, p := range pairs {
			wg.Add(1)
			go func(initS, targetS string) {
				defer wg.Done()
				<-start
				res, err := st.OpenOrAdvanceCoordination(CoordRequest{
					RepoRoot:         "/repo",
					InitiatorSession: initS,
					TargetSession:    targetS,
					Intent:           "race",
				})
				if err == nil {
					okCount.Add(1)
					winID.Store(res.Thread.ThreadID)
					return
				}
				if errors.Is(err, ErrSessionBusy) {
					busyCnt.Add(1)
					return
				}
				badErrs.Add(1)
				t.Errorf("iter %d (%s->%s) unexpected err: %v", i, initS, targetS, err)
			}(p[0], p[1])
		}
		close(start)
		wg.Wait()

		if okCount.Load() != 1 || busyCnt.Load() != 1 || badErrs.Load() != 0 {
			t.Fatalf("iter %d: ok=%d busy=%d bad=%d", i, okCount.Load(), busyCnt.Load(), badErrs.Load())
		}
		tid, _ := winID.Load().(string)
		th, err := st.GetThread(tid)
		if err != nil {
			t.Fatalf("iter %d get(%s): %v", i, tid, err)
		}
		if _, err := st.ReplyCoordination(tid, th.TargetSession, "accept", 0, json.RawMessage(`{}`), 0); err != nil {
			t.Fatalf("iter %d reply(%s): %v", i, tid, err)
		}
		if _, err := st.CommitCoordination(CommitRequest{ThreadID: tid, Agreed: true}); err != nil {
			t.Fatalf("iter %d commit(%s): %v", i, tid, err)
		}
	}
}

func TestHandoffJobsCRUD(t *testing.T) {
	st := openTestStore(t)

	if _, err := st.GetHandoffJob("missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetHandoffJob(missing) = %v, want ErrNotFound", err)
	}

	t0 := time.Now().UTC().Truncate(time.Second)
	for i := 1; i <= 3; i++ {
		err := st.UpsertHandoffJob(model.HandoffJob{
			ID:        fmt.Sprintf("job-%d", i),
			TenantID:  "tenant-1",
			RoomID:    "room-1",
			Target:    "mac-mini",
			Payload:   json.RawMessage(`{"task":"run"}`),
			Status:    "queued",
			UpdatedAt: t0.Add(time.Duration(i) * time.Second),
		})
		if err != nil {
			t.Fatalf("UpsertHandoffJob(%d): %v", i, err)
		}
	}

	// Update job-2.
	if err := st.UpsertHandoffJob(model.HandoffJob{
		ID:             "job-2",
		TenantID:       "tenant-1",
		Target:         "mac-mini",
		Payload:        json.RawMessage(`{"task":"run"}`),
		Status:         "done",
		Result:         json.RawMessage(`{"ok":true}`),
		LocalSessionID: "sess-local",
		UpdatedAt:      t0.Add(10 * time.Second),
	}); err != nil {
		t.Fatalf("update job-2: %v", err)
	}

	got, err := st.GetHandoffJob("job-2")
	if err != nil {
		t.Fatalf("GetHandoffJob(job-2): %v", err)
	}
	if got.Status != "done" || got.LocalSessionID != "sess-local" || string(got.Result) != `{"ok":true}` {
		t.Fatalf("unexpected job-2: %+v", got)
	}

	jobs, err := st.ListHandoffJobs(2)
	if err != nil {
		t.Fatalf("ListHandoffJobs(2): %v", err)
	}
	if len(jobs) != 2 || jobs[0].ID != "job-2" || jobs[1].ID != "job-3" {
		t.Fatalf("unexpected list order: %+v", jobs)
	}
}

func TestColdStartConcurrentOpenWAL(t *testing.T) {
	const (
		rounds  = 5
		workers = 8
	)
	for round := 0; round < rounds; round++ {
		dbPath := filepath.Join(t.TempDir(), fmt.Sprintf("cold-%d.db", round))
		var (
			wg    sync.WaitGroup
			start = make(chan struct{})
			errs  = make(chan error, workers)
		)
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				st, err := Open(dbPath)
				if err != nil {
					errs <- fmt.Errorf("round %d worker %d Open: %w", round, id, err)
					return
				}
				if _, err := st.UpsertSession(model.SessionRecord{
					SessionID: fmt.Sprintf("cold-%d", id),
					RepoRoot:  "/repo",
				}); err != nil {
					errs <- fmt.Errorf("round %d worker %d UpsertSession: %w", round, id, err)
				}
				if err := st.Close(); err != nil {
					errs <- fmt.Errorf("round %d worker %d Close: %w", round, id, err)
				}
			}(i)
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
	}
}

func TestUpsertSessionPreservesPendingExternal(t *testing.T) {
	st := openTestStore(t)

	pe := &model.PendingExternal{
		Kind:      "gitlab-pipeline",
		Ref:       "999",
		Note:      "waiting",
		StartedAt: time.Now().UTC().Truncate(time.Second),
	}
	if err := st.SetPendingExternal("sess-pe", pe); err != nil {
		t.Fatalf("SetPendingExternal: %v", err)
	}

	// UpsertSession with PendingExternal: nil must preserve existing pending_external.
	updated, err := st.UpsertSession(model.SessionRecord{
		SessionID: "sess-pe",
		RepoRoot:  "/repo",
		Status:    model.StatusImplementing,
		Summary:   "updated summary",
	})
	if err != nil {
		t.Fatalf("UpsertSession(nil pending): %v", err)
	}
	if updated.PendingExternal == nil || updated.PendingExternal.Ref != "999" {
		t.Fatalf("returned PendingExternal = %+v, want ref=999", updated.PendingExternal)
	}
	fetched, err := st.GetSession("sess-pe")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if fetched.PendingExternal == nil || fetched.PendingExternal.Ref != "999" {
		t.Fatalf("fetched PendingExternal = %+v, want ref=999", fetched.PendingExternal)
	}

	// UpsertSession with non-nil PendingExternal replaces it.
	pe2 := &model.PendingExternal{
		Kind:      "gitlab-mr",
		Ref:       "42",
		StartedAt: time.Now().UTC().Truncate(time.Second),
	}
	replaced, err := st.UpsertSession(model.SessionRecord{
		SessionID:       "sess-pe",
		RepoRoot:        "/repo",
		Status:          model.StatusImplementing,
		PendingExternal: pe2,
	})
	if err != nil {
		t.Fatalf("UpsertSession(replace pending): %v", err)
	}
	if replaced.PendingExternal == nil || replaced.PendingExternal.Ref != "42" {
		t.Fatalf("replaced PendingExternal = %+v, want ref=42", replaced.PendingExternal)
	}

	// Only SetPendingExternal(nil) clears it.
	if err := st.SetPendingExternal("sess-pe", nil); err != nil {
		t.Fatalf("SetPendingExternal(nil): %v", err)
	}
	cleared, err := st.GetSession("sess-pe")
	if err != nil {
		t.Fatalf("GetSession(after clear): %v", err)
	}
	if cleared.PendingExternal != nil {
		t.Fatalf("expected nil PendingExternal after clear, got %+v", cleared.PendingExternal)
	}
}

func TestCoordResultJSONTagsAndUnknownThreadID(t *testing.T) {
	st := openTestStore(t)

	// Unknown non-empty ThreadID must return ErrNotFound, not create a thread.
	if _, err := st.OpenOrAdvanceCoordination(CoordRequest{
		ThreadID:         "thr-nonexistent-typo",
		RepoRoot:         "/repo",
		InitiatorSession: "sess-a",
		TargetSession:    "sess-b",
		Intent:           "typo",
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown ThreadID err = %v, want ErrNotFound", err)
	}
	if _, err := st.GetThread("thr-nonexistent-typo"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetThread(typo) err = %v, want ErrNotFound", err)
	}

	res, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-a",
		TargetSession:    "sess-b",
		Intent:           "propose",
	})
	if err != nil {
		t.Fatalf("OpenOrAdvanceCoordination: %v", err)
	}
	raw, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("json.Marshal(CoordResult): %v", err)
	}
	s := string(raw)
	for _, want := range []string{`"thread":`, `"escalated":`, `"wakeup_instruction":`} {
		if !strings.Contains(s, want) {
			t.Fatalf("CoordResult JSON missing %s: %s", want, s)
		}
	}
	for _, forbid := range []string{`"Thread":`, `"Escalated":`, `"EscalationSummary":`, `"WakeupInstruction":`} {
		if strings.Contains(s, forbid) {
			t.Fatalf("CoordResult JSON contains PascalCase key %s: %s", forbid, s)
		}
	}
}

func TestReleaseResourceLockTrimsWhitespace(t *testing.T) {
	st := openTestStore(t)

	if _, err := st.AcquireResourceLock("/repo", "deploy:prod", "sess-a", "deploy", 10*time.Second); err != nil {
		t.Fatalf("AcquireResourceLock: %v", err)
	}
	if err := st.ReleaseResourceLock("/repo", "  deploy:prod  ", "  sess-a  "); err != nil {
		t.Fatalf("ReleaseResourceLock with whitespace: %v", err)
	}
	lock, err := st.GetResourceLock("/repo", "deploy:prod")
	if err != nil || lock != nil {
		t.Fatalf("expected lock released, got (%+v, %v)", lock, err)
	}
}

func TestBoardStoreHelpers(t *testing.T) {
	st := openTestStore(t)

	if _, err := st.UpsertSession(model.SessionRecord{SessionID: "s-done-1", RepoRoot: "/repo/a", Status: model.StatusImplementing}); err != nil {
		t.Fatal(err)
	}
	if err := st.SetPendingExternal("s-done-1", &model.PendingExternal{Kind: "gitlab-pipeline", Ref: "123", StartedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	marked, err := st.MarkSessionDone("s-done-1")
	if err != nil {
		t.Fatalf("MarkSessionDone: %v", err)
	}
	if marked.Status != model.StatusDone || marked.PendingExternal != nil {
		t.Fatalf("expected done & nil PendingExternal, got %+v", marked)
	}

	if _, err := st.AcquireResourceLock("/repo/a", "merge:main", "other-owner", "merge", 60*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := st.ForceReleaseResourceLock("/repo/a", "merge:main"); err != nil {
		t.Fatalf("ForceReleaseResourceLock: %v", err)
	}
	lock, err := st.GetResourceLock("/repo/a", "merge:main")
	if err != nil || lock != nil {
		t.Fatalf("expected force-released lock, got (%+v, %v)", lock, err)
	}

	res, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo/a",
		InitiatorSession: "s-1",
		TargetSession:    "s-2",
		Intent:           "sync",
		Payload:          json.RawMessage(`{"x":1}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	recent, err := st.ListRecentThreads("/repo/a", 10)
	if err != nil {
		t.Fatalf("ListRecentThreads: %v", err)
	}
	if len(recent) != 1 || recent[0].ThreadID != res.Thread.ThreadID || len(recent[0].Rounds) != 1 {
		t.Fatalf("unexpected recent threads: %+v", recent)
	}
}

func TestOverseerNotesLifecycle(t *testing.T) {
	st := openTestStore(t)

	if _, err := st.AddOverseerNote("", "hi"); err == nil {
		t.Fatal("expected error for empty session_id")
	}
	if _, err := st.AddOverseerNote("s1", "   "); err == nil {
		t.Fatal("expected error for empty note")
	}
	if _, err := st.AddOverseerNote("s1", strings.Repeat("가", 301)); err == nil {
		t.Fatal("expected error for >300 rune note")
	}

	n1, err := st.AddOverseerNote("s1", "origin/main 먼저 리베이스하세요\n그리고 테스트 실행")
	if err != nil {
		t.Fatalf("AddOverseerNote: %v", err)
	}
	if strings.Contains(n1.Note, "\n") {
		t.Fatalf("expected newline flattened to space, got %q", n1.Note)
	}

	active, err := st.ListOverseerNotes("s1", false)
	if err != nil || len(active) != 1 || active[0].DeliveredAt != nil || active[0].AckedAt != nil {
		t.Fatalf("unexpected active notes: %+v err=%v", active, err)
	}

	if err := st.MarkOverseerNotesDelivered([]string{n1.ID}); err != nil {
		t.Fatalf("MarkOverseerNotesDelivered: %v", err)
	}
	delivered, err := st.ListOverseerNotes("s1", false)
	if err != nil || len(delivered) != 1 || delivered[0].DeliveredAt == nil {
		t.Fatalf("expected delivered_at set, got %+v err=%v", delivered, err)
	}

	if err := st.AckOverseerNote(n1.ID); err != nil {
		t.Fatalf("AckOverseerNote: %v", err)
	}
	afterAck, err := st.ListOverseerNotes("s1", false)
	if err != nil || len(afterAck) != 0 {
		t.Fatalf("expected 0 active notes after ack, got %+v err=%v", afterAck, err)
	}
	withAcked, err := st.ListOverseerNotes("s1", true)
	if err != nil || len(withAcked) != 1 || withAcked[0].AckedAt == nil {
		t.Fatalf("expected acked note with includeAcked=true, got %+v err=%v", withAcked, err)
	}
	if err := st.AckOverseerNote("note-missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing note, got %v", err)
	}
}
