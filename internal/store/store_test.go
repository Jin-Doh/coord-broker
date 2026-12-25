package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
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

func TestCoordAllowsMultipleDistinctPeersAndBlocksDuplicatePair(t *testing.T) {
	st := openTestStore(t)

	_, _ = st.UpsertSession(model.SessionRecord{SessionID: "sess-a", RepoRoot: "/repo", Status: model.StatusImplementing})
	_, _ = st.UpsertSession(model.SessionRecord{SessionID: "sess-b", RepoRoot: "/repo", Status: model.StatusAnalyzing})
	_, _ = st.UpsertSession(model.SessionRecord{SessionID: "sess-c", RepoRoot: "/repo", Status: model.StatusImplementing})

	ab, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-a",
		TargetSession:    "sess-b",
		Intent:           "negotiate-ab",
	})
	if err != nil {
		t.Fatalf("open a-b: %v", err)
	}

	// Duplicate pair in either direction MUST still return ErrSessionBusy.
	if _, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-b",
		TargetSession:    "sess-a",
		Intent:           "dup-ba",
	}); !errors.Is(err, ErrSessionBusy) {
		t.Fatalf("dup b->a err = %v, want ErrSessionBusy", err)
	}

	// Distinct peers MUST be allowed concurrently without blocking on a single global open thread.
	ca, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-c",
		TargetSession:    "sess-a",
		Intent:           "negotiate-ca",
	})
	if err != nil {
		t.Fatalf("c->a should succeed concurrently, got err = %v", err)
	}
	bc, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-b",
		TargetSession:    "sess-c",
		Intent:           "negotiate-bc",
	})
	if err != nil {
		t.Fatalf("b->c should succeed concurrently, got err = %v", err)
	}

	pendingA, err := st.ListPendingThreadsFor("sess-a")
	if err != nil || len(pendingA) != 2 {
		t.Fatalf("pendingA = (%d, %v), want 2", len(pendingA), err)
	}

	// Closing ab while ca is still open keeps sess-a in coordinating status.
	if _, err := st.ReplyCoordination(ab.Thread.ThreadID, "sess-b", "accept", 0, json.RawMessage(`{}`), 0); err != nil {
		t.Fatalf("reply ab: %v", err)
	}
	if _, err := st.CommitCoordination(CommitRequest{ThreadID: ab.Thread.ThreadID, ActorSession: "sess-a", Agreed: true}); err != nil {
		t.Fatalf("commit ab: %v", err)
	}
	sa, _ := st.GetSession("sess-a")
	if sa.Status != model.StatusCoordinating {
		t.Fatalf("sess-a status while ca still open = %q, want coordinating", sa.Status)
	}

	// Closing ca (the last open thread for sess-a) restores sess-a to its true original status (implementing, not analyzing).
	if _, err := st.ReplyCoordination(ca.Thread.ThreadID, "sess-a", "accept", 0, json.RawMessage(`{}`), 0); err != nil {
		t.Fatalf("reply ca: %v", err)
	}
	if _, err := st.CommitCoordination(CommitRequest{ThreadID: ca.Thread.ThreadID, ActorSession: "sess-c", Agreed: true}); err != nil {
		t.Fatalf("commit ca: %v", err)
	}
	sa, _ = st.GetSession("sess-a")
	if sa.Status != model.StatusImplementing {
		t.Fatalf("sess-a status after all threads closed = %q, want implementing", sa.Status)
	}

	// Clean up bc and verify sess-b/sess-c restore properly.
	if _, err := st.ReplyCoordination(bc.Thread.ThreadID, "sess-c", "accept", 0, json.RawMessage(`{}`), 0); err != nil {
		t.Fatalf("reply bc: %v", err)
	}
	if _, err := st.CommitCoordination(CommitRequest{ThreadID: bc.Thread.ThreadID, ActorSession: "sess-b", Agreed: true}); err != nil {
		t.Fatalf("commit bc: %v", err)
	}
	sb, _ := st.GetSession("sess-b")
	sc, _ := st.GetSession("sess-c")
	if sb.Status != model.StatusAnalyzing || sc.Status != model.StatusImplementing {
		t.Fatalf("restored statuses: b=%q (want analyzing), c=%q (want implementing)", sb.Status, sc.Status)
	}

	// Orphan coordinating status without any open thread no longer deadlocks new negotiations.
	_, _ = st.UpsertSession(model.SessionRecord{SessionID: "sess-orphan", RepoRoot: "/repo", Status: model.StatusCoordinating})
	if _, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-c",
		TargetSession:    "sess-orphan",
		Intent:           "recover-orphan",
	}); err != nil {
		t.Fatalf("c->orphan should recover without ErrSessionBusy, got %v", err)
	}
}

func TestCommitRejectsThirdPartyOwnershipTamperingAndPreservesCoordinating(t *testing.T) {
	st := openTestStore(t)
	_, _ = st.UpsertSession(model.SessionRecord{SessionID: "sess-a", RepoRoot: "/repo", Status: model.StatusAnalyzing})
	_, _ = st.UpsertSession(model.SessionRecord{SessionID: "sess-b", RepoRoot: "/repo", Status: model.StatusAnalyzing})
	_, _ = st.UpsertSession(model.SessionRecord{SessionID: "sess-c", RepoRoot: "/repo", Status: model.StatusImplementing, ClaimedPaths: []string{"secret/core.go"}})

	ab, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot: "/repo", InitiatorSession: "sess-a", TargetSession: "sess-b", Intent: "split",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReplyCoordination(ab.Thread.ThreadID, "sess-b", "ok", 0, json.RawMessage(`{}`), 0); err != nil {
		t.Fatal(err)
	}
	ac, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot: "/repo", InitiatorSession: "sess-a", TargetSession: "sess-c", Intent: "split2",
	})
	if err != nil {
		t.Fatal(err)
	}

	// P0-4: Committing ab with an ownership update targeting non-participant sess-c MUST fail.
	if _, err := st.CommitCoordination(CommitRequest{
		ThreadID:     ab.Thread.ThreadID,
		ActorSession: "sess-a",
		Agreed:       true,
		OwnershipUpdates: []model.OwnershipUpdate{
			{SessionID: "sess-c", ClaimedPaths: []string{}, Status: model.StatusDone},
		},
	}); err == nil {
		t.Fatal("expected third-party ownership update rejected")
	}
	sc, _ := st.GetSession("sess-c")
	if len(sc.ClaimedPaths) != 1 || sc.ClaimedPaths[0] != "secret/core.go" {
		t.Fatalf("sess-c was tampered: %+v", sc)
	}

	// P2-1: Committing ab with explicit status=implementing for sess-a while ac is still open MUST keep sess-a coordinating,
	// and restore sess-a to implementing once ac closes.
	if _, err := st.CommitCoordination(CommitRequest{
		ThreadID:     ab.Thread.ThreadID,
		ActorSession: "sess-a",
		Agreed:       true,
		OwnershipUpdates: []model.OwnershipUpdate{
			{SessionID: "sess-a", Status: model.StatusImplementing},
		},
	}); err != nil {
		t.Fatalf("commit ab: %v", err)
	}
	sa, _ := st.GetSession("sess-a")
	if sa.Status != model.StatusCoordinating {
		t.Fatalf("sess-a status while ac still open = %q, want coordinating", sa.Status)
	}
	if _, err := st.ReplyCoordination(ac.Thread.ThreadID, "sess-c", "ok", 0, json.RawMessage(`{}`), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CommitCoordination(CommitRequest{ThreadID: ac.Thread.ThreadID, ActorSession: "sess-a", Agreed: true}); err != nil {
		t.Fatal(err)
	}
	sa, _ = st.GetSession("sess-a")
	if sa.Status != model.StatusImplementing {
		t.Fatalf("sess-a status after ac closed = %q, want implementing", sa.Status)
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

func TestSchemaMigrationV6AndSessionParent(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "mig.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Verify expected v6 columns and indexes exist.
	colChecks := []struct {
		table string
		col   string
	}{
		{"session_goals", "worktree_path"},
		{"goal_verifications", "verified_worktree_path"},
		{"goal_verifications", "verified_branch"},
		{"sessions", "parent_conversation_id"},
		{"sessions", "not_found_strikes"},
		{"sessions", "last_not_found_at"},
		{"pair_path_waivers", "waiver_id"},
	}
	for _, cc := range colChecks {
		var count int
		if err := st.DB().QueryRow(
			`SELECT COUNT(1) FROM pragma_table_info(?) WHERE name = ?`,
			cc.table, cc.col,
		).Scan(&count); err != nil || count != 1 {
			t.Fatalf("expected column %s.%s to exist, count=%d err=%v", cc.table, cc.col, count, err)
		}
	}
	for _, idx := range []string{
		"idx_pair_path_waivers_lookup",
		"idx_decision_queue_status_repo_created",
		"idx_decision_queue_l3_lookup",
	} {
		var count int
		if err := st.DB().QueryRow(
			`SELECT COUNT(1) FROM sqlite_master WHERE type = 'index' AND name = ?`, idx,
		).Scan(&count); err != nil || count != 1 {
			t.Fatalf("expected index %s to exist, count=%d err=%v", idx, count, err)
		}
	}

	// Verify SetSessionParent and UpsertSession preservation.
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID: "sub-1",
		RepoRoot:  "/repo/a",
		Status:    model.StatusAnalyzing,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SetSessionParent("sub-1", "parent-root"); err != nil {
		t.Fatalf("SetSessionParent: %v", err)
	}
	got, err := st.GetSession("sub-1")
	if err != nil || got.ParentConversationID != "parent-root" {
		t.Fatalf("expected parent_conversation_id=parent-root, got %+v err=%v", got, err)
	}
	// UpsertSession with empty ParentConversationID preserves existing parent.
	updated, err := st.UpsertSession(model.SessionRecord{
		SessionID: "sub-1",
		RepoRoot:  "/repo/a",
		Status:    model.StatusImplementing,
	})
	if err != nil || updated.ParentConversationID != "parent-root" {
		t.Fatalf("UpsertSession wiped ParentConversationID: %+v err=%v", updated, err)
	}

	// Simulate older schema user_version=5 and reopen to confirm idempotent migration.
	if _, err := st.DB().Exec(`PRAGMA user_version = 5;`); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen v5->v6 idempotent migration failed: %v", err)
	}
	defer func() { _ = st2.Close() }()
	var ver int
	if err := st2.DB().QueryRow(`PRAGMA user_version;`).Scan(&ver); err != nil || ver != schemaVersion {
		t.Fatalf("expected user_version=%d, got %d err=%v", schemaVersion, ver, err)
	}
}

func TestTouchHeartbeatPreservesLinkedWorktreeAndTouchedPaths(t *testing.T) {
	st := openTestStore(t)
	tmp := t.TempDir()
	mainRepo := filepath.Join(tmp, "repo")
	linkedWT := filepath.Join(tmp, "wt-1")
	linkedWT2 := filepath.Join(tmp, "wt-2")
	otherRepo := filepath.Join(tmp, "other-repo")
	for _, dir := range []string{mainRepo, linkedWT, linkedWT2, otherRepo} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:     "sess-wt",
		RepoRoot:      mainRepo,
		WorktreePath:  linkedWT,
		Branch:        "feat/isolated",
		BaseCommitSHA: "sha-wt-1",
		BehindMain:    2,
		Status:        model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordTouchedPath("sess-wt", mainRepo, linkedWT, "feat/isolated", "sha-wt-1", 2, "core/foo.go"); err != nil {
		t.Fatal(err)
	}

	// Heartbeat from main repo checkout must NOT clobber linked worktree, branch, sha, or touched_paths!
	got, err := st.TouchHeartbeat("sess-wt", mainRepo, mainRepo, "main", "sha-main", 0)
	if err != nil {
		t.Fatalf("TouchHeartbeat(main): %v", err)
	}
	if got.WorktreePath != linkedWT || got.Branch != "feat/isolated" || got.BaseCommitSHA != "sha-wt-1" {
		t.Fatalf("TouchHeartbeat clobbered linked WT: %+v", got)
	}
	if len(got.TouchedPaths) != 1 || got.TouchedPaths[0] != "core/foo.go" {
		t.Fatalf("TouchHeartbeat wiped touched_paths: %+v", got.TouchedPaths)
	}

	// Heartbeat with the SAME linked worktree MUST update branch/sha.
	got2, err := st.TouchHeartbeat("sess-wt", mainRepo, linkedWT, "feat/isolated-v2", "sha-wt-2", 1)
	if err != nil {
		t.Fatalf("TouchHeartbeat(same linked WT): %v", err)
	}
	if got2.Branch != "feat/isolated-v2" || got2.BaseCommitSHA != "sha-wt-2" || got2.BehindMain != 1 {
		t.Fatalf("same linked WT did not update: %+v", got2)
	}

	// Switching to a different linked worktree MUST update.
	got3, err := st.TouchHeartbeat("sess-wt", mainRepo, linkedWT2, "feat/two", "sha-wt-3", 0)
	if err != nil {
		t.Fatalf("TouchHeartbeat(linkedWT2): %v", err)
	}
	if got3.WorktreePath != linkedWT2 || got3.Branch != "feat/two" {
		t.Fatalf("switch to linkedWT2 did not update: %+v", got3)
	}

	// Deleting linkedWT2 on disk allows TouchHeartbeat(main) to update back to main.
	if err := os.RemoveAll(linkedWT2); err != nil {
		t.Fatal(err)
	}
	got4, err := st.TouchHeartbeat("sess-wt", mainRepo, mainRepo, "main", "sha-main-2", 0)
	if err != nil {
		t.Fatalf("TouchHeartbeat(after deleted WT): %v", err)
	}
	if got4.WorktreePath != mainRepo || got4.Branch != "main" {
		t.Fatalf("deleted linked WT did not fall back to main: %+v", got4)
	}

	// Switching to a different repo_root MUST update even if existing is a live linked WT.
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-wt",
		RepoRoot:     mainRepo,
		WorktreePath: linkedWT,
		Branch:       "feat/isolated",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	got5, err := st.TouchHeartbeat("sess-wt", otherRepo, otherRepo, "main", "sha-other", 0)
	if err != nil {
		t.Fatalf("TouchHeartbeat(otherRepo): %v", err)
	}
	if got5.RepoRoot != otherRepo || got5.WorktreePath != otherRepo {
		t.Fatalf("other repo did not update: %+v", got5)
	}
}

func TestMarkSessionDoneAtomicCleanupAndNonResurrection(t *testing.T) {
	st := openTestStore(t)

	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:        "sess-a",
		RepoRoot:         "/repo/a",
		WorktreePath:     "/repo/a/wt-a",
		Branch:           "feat/a",
		Status:           model.StatusImplementing,
		ClaimedPaths:     []string{"core/a.go"},
		ClaimedResources: []string{"pg:mig"},
		PendingExternal:  &model.PendingExternal{Kind: "gitlab-pipeline", Ref: "77", StartedAt: time.Now().UTC()},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordTouchedPath("sess-a", "/repo/a", "/repo/a/wt-a", "feat/a", "sha1", 0, "core/a.go"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID: "sess-b",
		RepoRoot:  "/repo/a",
		Status:    model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.AcquireResourceLock("/repo/a", "deploy:stg", "sess-a", "deploy", 5*time.Minute); err != nil {
		t.Fatal(err)
	}
	thrRes, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo/a",
		InitiatorSession: "sess-a",
		TargetSession:    "sess-b",
		Intent:           "propose",
	})
	if err != nil {
		t.Fatal(err)
	}

	nowStr := formatTime(time.Now().UTC())
	for _, row := range []struct {
		id, kind, status string
	}{
		{"dec-l3-pend", "L3_MUTATION_APPROVAL", "pending"},
		{"dec-l3-appr", "L3_MUTATION_APPROVAL", "approved"},
		{"dec-l3-sec-pend", "L3_SECRET_HEURISTIC_APPROVAL", "pending"},
		{"dec-l3-sec-appr", "L3_SECRET_HEURISTIC_APPROVAL", "approved"},
		{"dec-const", "CONSTITUTION_AMENDMENT", "pending"},
	} {
		if _, err := st.DB().Exec(`
			INSERT INTO decision_queue (decision_id, kind, tier, repo_uid, session_id, title, evidence_json, status, created_at)
			VALUES (?, ?, 'L3', '/repo/a', 'sess-a', 'test', '{}', ?, ?)`,
			row.id, row.kind, row.status, nowStr,
		); err != nil {
			t.Fatal(err)
		}
	}

	done, err := st.MarkSessionDone("sess-a")
	if err != nil {
		t.Fatalf("MarkSessionDone: %v", err)
	}
	if done.Status != model.StatusDone || done.PendingExternal != nil ||
		len(done.ClaimedPaths) != 0 || len(done.TouchedPaths) != 0 || len(done.ClaimedResources) != 0 {
		t.Fatalf("MarkSessionDone did not clear session fields: %+v", done)
	}

	lock, err := st.GetResourceLock("/repo/a", "deploy:stg")
	if err != nil || lock != nil {
		t.Fatalf("expected resource lock deleted, got (%+v, %v)", lock, err)
	}

	thr, err := st.GetThread(thrRes.Thread.ThreadID)
	if err != nil || thr.Status != model.ThreadExpired {
		t.Fatalf("expected open thread expired, got (%+v, %v)", thr, err)
	}
	sb, err := st.GetSession("sess-b")
	if err != nil || sb.Status != model.StatusImplementing {
		t.Fatalf("expected peer sess-b restored to implementing, got (%+v, %v)", sb, err)
	}

	for _, id := range []string{"dec-l3-pend", "dec-l3-appr", "dec-l3-sec-pend", "dec-l3-sec-appr"} {
		var status, note, resolvedAt string
		if err := st.DB().QueryRow(
			`SELECT status, note, resolved_at FROM decision_queue WHERE decision_id = ?`, id,
		).Scan(&status, &note, &resolvedAt); err != nil {
			t.Fatal(err)
		}
		if status != "expired" || note != "session done" || len(resolvedAt) != len(timeLayout) {
			t.Fatalf("decision %s = (status=%q, note=%q, resolved_at=%q), want expired/'session done'/fixed-9-digit", id, status, note, resolvedAt)
		}
	}
	var constStatus string
	if err := st.DB().QueryRow(`SELECT status FROM decision_queue WHERE decision_id = 'dec-const'`).Scan(&constStatus); err != nil || constStatus != "pending" {
		t.Fatalf("expected CONSTITUTION_AMENDMENT untouched, got %q err=%v", constStatus, err)
	}

	// Gate F.8: RecordTouchedPath on a done session MUST NOT resurrect it or populate touched_paths.
	if err := st.RecordTouchedPath("sess-a", "/repo/a", "/repo/a/wt-a", "feat/a", "sha2", 0, "core/resumed.go"); err != nil {
		t.Fatalf("RecordTouchedPath(done): %v", err)
	}
	stillDone, err := st.GetSession("sess-a")
	if err != nil {
		t.Fatal(err)
	}
	if stillDone.Status != model.StatusDone || len(stillDone.TouchedPaths) != 0 {
		t.Fatalf("RecordTouchedPath resurrected done session: %+v", stillDone)
	}

	// Explicit UpsertSession re-registers normally.
	reReg, err := st.UpsertSession(model.SessionRecord{
		SessionID: "sess-a",
		RepoRoot:  "/repo/a",
		Status:    model.StatusImplementing,
	})
	if err != nil || reReg.Status != model.StatusImplementing {
		t.Fatalf("explicit UpsertSession re-registration failed: %+v err=%v", reReg, err)
	}
}

func TestPairPathWaiversAndCanonicalRepoRoot(t *testing.T) {
	st := openTestStore(t)
	tmp := t.TempDir()
	realRepo := filepath.Join(tmp, "real-repo")
	if err := os.MkdirAll(realRepo, 0o755); err != nil {
		t.Fatal(err)
	}
	linkRepo := filepath.Join(tmp, "link-repo")
	if err := os.Symlink(realRepo, linkRepo); err != nil {
		t.Fatal(err)
	}

	// Open thread via symlinked repo root, verify HasAgreedCoordination matches via real repo root.
	th, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         linkRepo,
		InitiatorSession: "s1",
		TargetSession:    "s2",
		Intent:           "sync",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReplyCoordination(th.Thread.ThreadID, "s2", "ok", 0, json.RawMessage(`{}`), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CommitCoordination(CommitRequest{ThreadID: th.Thread.ThreadID, ActorSession: "s2", Agreed: true}); err != nil {
		t.Fatal(err)
	}
	agreed, err := st.HasAgreedCoordination("s2", "s1", realRepo)
	if err != nil || !agreed {
		t.Fatalf("expected canonical HasAgreedCoordination=true across symlink, got %v err=%v", agreed, err)
	}

	// Pair path waivers: unordered pair, prefix matching, revoke, and expiry.
	w, err := st.CreatePairPathWaiver(linkRepo, "sess-z", "sess-a", "./internal/store/", "paired refactor", "op-1", time.Hour)
	if err != nil {
		t.Fatalf("CreatePairPathWaiver: %v", err)
	}
	if w.SessionA != "sess-a" || w.SessionB != "sess-z" || w.PathPrefix != "internal/store" {
		t.Fatalf("unexpected normalized waiver: %+v", w)
	}

	list, err := st.ListActivePairPathWaivers(realRepo)
	if err != nil || len(list) != 1 || list[0].WaiverID != w.WaiverID {
		t.Fatalf("ListActivePairPathWaivers = (%+v, %v)", list, err)
	}

	for _, tc := range []struct {
		target string
		want   bool
	}{
		{"internal/store", true},
		{"internal/store/sqlite.go", true},
		{"./internal/store/sub/a.go", true},
		{"internal/store2/sqlite.go", false},
		{"internal/model/types.go", false},
	} {
		ok, err := st.HasActivePairPathWaiver(realRepo, "sess-z", "sess-a", tc.target)
		if err != nil || ok != tc.want {
			t.Fatalf("HasActivePairPathWaiver(%q) = (%v, %v), want %v", tc.target, ok, err, tc.want)
		}
	}

	// File-scoped waiver must NOT match parent directory.
	wFile, err := st.CreatePairPathWaiver(realRepo, "sess-a", "sess-b", "core/main.go", "single file", "", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := st.HasActivePairPathWaiver(realRepo, "sess-b", "sess-a", "core"); err != nil || ok {
		t.Fatalf("file waiver must not cover parent dir: ok=%v err=%v", ok, err)
	}
	if ok, err := st.HasActivePairPathWaiver(realRepo, "sess-b", "sess-a", "core/main.go"); err != nil || !ok {
		t.Fatalf("file waiver should cover exact file: ok=%v err=%v", ok, err)
	}
	_ = wFile

	if err := st.RevokePairPathWaiver(w.WaiverID); err != nil {
		t.Fatalf("RevokePairPathWaiver: %v", err)
	}
	if ok, err := st.HasActivePairPathWaiver(realRepo, "sess-a", "sess-z", "internal/store/sqlite.go"); err != nil || ok {
		t.Fatalf("revoked waiver should not match: ok=%v err=%v", ok, err)
	}
	if err := st.RevokePairPathWaiver("wvr-missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing waiver, got %v", err)
	}

	// Short TTL waiver expires.
	if _, err := st.CreatePairPathWaiver(realRepo, "sess-x", "sess-y", "docs/", "short", "", 30*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	if ok, err := st.HasActivePairPathWaiver(realRepo, "sess-x", "sess-y", "docs/a.md"); err != nil || ok {
		t.Fatalf("expired waiver should not match: ok=%v err=%v", ok, err)
	}
}

func TestOperatorResolveThread(t *testing.T) {
	st := openTestStore(t)

	_, _ = st.UpsertSession(model.SessionRecord{SessionID: "op-a", RepoRoot: "/repo/op", Status: model.StatusImplementing, ClaimedPaths: []string{"shared.go"}})
	_, _ = st.UpsertSession(model.SessionRecord{SessionID: "op-b", RepoRoot: "/repo/op", Status: model.StatusAnalyzing, ClaimedPaths: []string{"shared.go"}})

	// Open thread with only 1 round (no peer reply): CommitCoordination rejects, OperatorResolveThread succeeds.
	open1, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo/op",
		InitiatorSession: "op-a",
		TargetSession:    "op-b",
		Intent:           "propose",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Third-party ownership update must still be rejected.
	if _, err := st.OperatorResolveThread(open1.Thread.ThreadID, model.ThreadAgreed, "bad", []model.OwnershipUpdate{
		{SessionID: "op-intruder", ClaimedPaths: []string{}},
	}); err == nil {
		t.Fatal("expected third-party ownership update rejected")
	}

	resolved, err := st.OperatorResolveThread(open1.Thread.ThreadID, model.ThreadAgreed, "op-a owns shared.go", []model.OwnershipUpdate{
		{SessionID: "op-b", ClaimedPaths: []string{}},
	})
	if err != nil {
		t.Fatalf("OperatorResolveThread(open->agreed): %v", err)
	}
	if resolved.Status != model.ThreadAgreed || !strings.Contains(resolved.EscalationSummary, "op-a owns shared.go") {
		t.Fatalf("unexpected resolved thread: %+v", resolved)
	}
	sa, _ := st.GetSession("op-a")
	sb, _ := st.GetSession("op-b")
	if sa.Status != model.StatusImplementing || sb.Status != model.StatusAnalyzing || len(sb.ClaimedPaths) != 0 {
		t.Fatalf("sessions not restored/updated: a=%+v b=%+v", sa, sb)
	}
	if agreed, err := st.HasAgreedCoordination("op-a", "op-b", "/repo/op"); err != nil || !agreed {
		t.Fatalf("expected HasAgreedCoordination=true after operator agree, got %v err=%v", agreed, err)
	}

	// Escalated thread can be resolved as expired or agreed by operator.
	open2, err := st.OpenOrAdvanceCoordination(CoordRequest{
		RepoRoot:         "/repo/op",
		InitiatorSession: "op-a",
		TargetSession:    "op-b",
		Intent:           "dispute",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CommitCoordination(CommitRequest{ThreadID: open2.Thread.ThreadID, ActorSession: "op-a", Agreed: false}); err != nil {
		t.Fatal(err)
	}
	expThr, err := st.OperatorResolveThread(open2.Thread.ThreadID, model.ThreadExpired, "dismissed by operator", nil)
	if err != nil {
		t.Fatalf("OperatorResolveThread(escalated->expired): %v", err)
	}
	if expThr.Status != model.ThreadExpired || !strings.Contains(expThr.EscalationSummary, "dismissed by operator") {
		t.Fatalf("unexpected expired thread: %+v", expThr)
	}
}

func TestNotFoundStrikesAndPruneBlockedAndAncientPending(t *testing.T) {
	st := openTestStore(t)

	if _, err := st.UpsertSession(model.SessionRecord{SessionID: "s-404", RepoRoot: "/r", Status: model.StatusAnalyzing}); err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)
	prune, cnt, err := st.RecordNotFoundStrike("s-404", t0, 3, 30*time.Second)
	if err != nil || prune || cnt != 1 {
		t.Fatalf("strike 1: prune=%v cnt=%d err=%v", prune, cnt, err)
	}
	// Burst call within 30s does not increment.
	prune, cnt, err = st.RecordNotFoundStrike("s-404", t0.Add(10*time.Second), 3, 30*time.Second)
	if err != nil || prune || cnt != 1 {
		t.Fatalf("burst strike: prune=%v cnt=%d err=%v", prune, cnt, err)
	}
	prune, cnt, err = st.RecordNotFoundStrike("s-404", t0.Add(35*time.Second), 3, 30*time.Second)
	if err != nil || prune || cnt != 2 {
		t.Fatalf("strike 2: prune=%v cnt=%d err=%v", prune, cnt, err)
	}
	prune, cnt, err = st.RecordNotFoundStrike("s-404", t0.Add(70*time.Second), 3, 30*time.Second)
	if err != nil || !prune || cnt != 3 {
		t.Fatalf("strike 3: prune=%v cnt=%d err=%v", prune, cnt, err)
	}
	if err := st.ClearNotFoundStrike("s-404"); err != nil {
		t.Fatalf("ClearNotFoundStrike: %v", err)
	}
	prune, cnt, err = st.RecordNotFoundStrike("s-404", t0.Add(80*time.Second), 3, 30*time.Second)
	if err != nil || prune || cnt != 1 {
		t.Fatalf("strike after clear: prune=%v cnt=%d err=%v", prune, cnt, err)
	}

	// PruneStaleSessions: ancient pending_external (>12h), recent pending_external (2h),
	// long-idle blocked (>= 2*staleAfter), mid-idle blocked (1.5*staleAfter).
	now := time.Now().UTC()
	staleAfter := 20 * time.Minute

	seed := []struct {
		rec   model.SessionRecord
		hbAge time.Duration
	}{
		{
			rec: model.SessionRecord{
				SessionID:       "s-ancient-pe",
				RepoRoot:        "/r",
				Status:          model.StatusAnalyzing,
				PendingExternal: &model.PendingExternal{Kind: "deploy", Ref: "rollout", StartedAt: now.Add(-15 * time.Hour)},
			},
			hbAge: 15 * time.Hour,
		},
		{
			rec: model.SessionRecord{
				SessionID:       "s-recent-pe",
				RepoRoot:        "/r",
				Status:          model.StatusAnalyzing,
				PendingExternal: &model.PendingExternal{Kind: "gitlab-pipeline", Ref: "99", StartedAt: now.Add(-2 * time.Hour)},
			},
			hbAge: 2 * time.Hour,
		},
		{
			rec: model.SessionRecord{
				SessionID:    "s-blocked-old",
				RepoRoot:     "/r",
				Status:       model.StatusBlocked,
				ClaimedPaths: []string{"docs/old.md"},
			},
			hbAge: 50 * time.Minute,
		},
		{
			rec: model.SessionRecord{
				SessionID: "s-blocked-mid",
				RepoRoot:  "/r",
				Status:    model.StatusBlocked,
			},
			hbAge: 30 * time.Minute,
		},
	}
	for _, s := range seed {
		if _, err := st.UpsertSession(s.rec); err != nil {
			t.Fatal(err)
		}
		hbStr := formatTime(now.Add(-s.hbAge))
		if _, err := st.DB().Exec(`UPDATE sessions SET heartbeat_at = ?, updated_at = ? WHERE session_id = ?`, hbStr, hbStr, s.rec.SessionID); err != nil {
			t.Fatal(err)
		}
	}

	n, err := st.PruneStaleSessions(staleAfter)
	if err != nil {
		t.Fatalf("PruneStaleSessions: %v", err)
	}
	if n != 2 {
		t.Fatalf("expected 2 pruned (s-ancient-pe + s-blocked-old), got %d", n)
	}
	sAncient, _ := st.GetSession("s-ancient-pe")
	sRecent, _ := st.GetSession("s-recent-pe")
	sBlkOld, _ := st.GetSession("s-blocked-old")
	sBlkMid, _ := st.GetSession("s-blocked-mid")
	if sAncient.Status != model.StatusDone || sAncient.PendingExternal != nil {
		t.Fatalf("s-ancient-pe should be done/cleared, got %+v", sAncient)
	}
	if sRecent.Status != model.StatusAnalyzing || sRecent.PendingExternal == nil {
		t.Fatalf("s-recent-pe should remain active, got %+v", sRecent)
	}
	if sBlkOld.Status != model.StatusDone || len(sBlkOld.ClaimedPaths) != 0 {
		t.Fatalf("s-blocked-old should be done with cleared claims, got %+v", sBlkOld)
	}
	if sBlkMid.Status != model.StatusBlocked {
		t.Fatalf("s-blocked-mid should stay blocked at 1.5x threshold, got %+v", sBlkMid)
	}

	// Explicit includeBlocked=true prunes s-blocked-mid (>= 1x staleAfter).
	n2, err := st.PruneStaleSessionsWithOptions(staleAfter, true)
	if err != nil || n2 != 1 {
		t.Fatalf("PruneStaleSessionsWithOptions(includeBlocked=true) = (%d, %v), want 1", n2, err)
	}
	sBlkMid, _ = st.GetSession("s-blocked-mid")
	if sBlkMid.Status != model.StatusDone {
		t.Fatalf("s-blocked-mid should be done after includeBlocked=true, got %+v", sBlkMid)
	}
}

func TestSchemaMigrationV7DecisionQueue(t *testing.T) {
	// 1. Verify fresh v7 schema has updated_at, expires_at, and hit_count on decision_queue.
	freshPath := filepath.Join(t.TempDir(), "fresh-v7.db")
	stFresh, err := Open(freshPath)
	if err != nil {
		t.Fatalf("Open(fresh): %v", err)
	}
	defer func() { _ = stFresh.Close() }()

	for _, col := range []string{"updated_at", "expires_at", "hit_count"} {
		var count int
		if err := stFresh.DB().QueryRow(
			`SELECT COUNT(1) FROM pragma_table_info('decision_queue') WHERE name = ?`, col,
		).Scan(&count); err != nil || count != 1 {
			t.Fatalf("expected decision_queue.%s on fresh DB, count=%d err=%v", col, count, err)
		}
	}

	// 2. Build a pre-v7 SQLite DB (user_version=6) with legacy decision_queue lacking v7 columns and an existing row.
	legacyPath := filepath.Join(t.TempDir(), "legacy-v6.db")
	rawDB, err := sql.Open("sqlite", legacyPath)
	if err != nil {
		t.Fatalf("sql.Open(legacy): %v", err)
	}
	legacyDDL := []string{
		`CREATE TABLE decision_queue (
			decision_id TEXT PRIMARY KEY,
			kind TEXT NOT NULL,
			tier TEXT NOT NULL,
			repo_uid TEXT NOT NULL DEFAULT '',
			session_id TEXT NOT NULL DEFAULT '',
			job_id TEXT NOT NULL DEFAULT '',
			head_sha TEXT NOT NULL DEFAULT '',
			diff_tree_hash TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL,
			evidence_json TEXT NOT NULL DEFAULT '{}',
			status TEXT NOT NULL DEFAULT 'pending',
			note TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			resolved_at TEXT NOT NULL DEFAULT ''
		);`,
		`INSERT INTO decision_queue (decision_id, kind, tier, repo_uid, session_id, diff_tree_hash, title, status, created_at)
		 VALUES ('dec-legacy-1', 'L3_MUTATION_APPROVAL', 'L3', '/repo/demo', 'sess-1', 'hash-1', 'legacy card', 'pending', '2026-01-01T00:00:00.000000000Z');`,
		`PRAGMA user_version = 6;`,
	}
	for _, stmt := range legacyDDL {
		if _, err := rawDB.Exec(stmt); err != nil {
			_ = rawDB.Close()
			t.Fatalf("legacy DDL %q: %v", stmt, err)
		}
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close raw legacy DB: %v", err)
	}

	// Reopen via Open() -> must migrate v6 -> v7 and preserve existing row with defaults.
	stMigrated, err := Open(legacyPath)
	if err != nil {
		t.Fatalf("Open(legacy->v7): %v", err)
	}
	defer func() { _ = stMigrated.Close() }()

	var ver int
	if err := stMigrated.DB().QueryRow(`PRAGMA user_version;`).Scan(&ver); err != nil || ver != schemaVersion {
		t.Fatalf("expected user_version=%d after migration, got %d err=%v", schemaVersion, ver, err)
	}
	var (
		title     string
		updatedAt string
		expiresAt string
		hitCount  int
	)
	if err := stMigrated.DB().QueryRow(
		`SELECT title, updated_at, expires_at, hit_count FROM decision_queue WHERE decision_id = 'dec-legacy-1'`,
	).Scan(&title, &updatedAt, &expiresAt, &hitCount); err != nil {
		t.Fatalf("query migrated row: %v", err)
	}
	if title != "legacy card" || updatedAt != "" || expiresAt != "" || hitCount != 1 {
		t.Fatalf("unexpected migrated row: title=%q updated_at=%q expires_at=%q hit_count=%d", title, updatedAt, expiresAt, hitCount)
	}

	// Verify model.DecisionCard JSON serialization for new fields.
	now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	exp := now.Add(45 * time.Minute)
	card := model.DecisionCard{
		DecisionID: "dec-json-1",
		Kind:       "L3_MUTATION_APPROVAL",
		Tier:       "L3",
		Title:      "deploy check",
		Status:     "pending",
		HitCount:   3,
		CreatedAt:  now,
		UpdatedAt:  &now,
		ExpiresAt:  &exp,
	}
	raw, err := json.Marshal(card)
	if err != nil {
		t.Fatalf("marshal DecisionCard: %v", err)
	}
	s := string(raw)
	for _, want := range []string{`"hit_count":3`, `"updated_at":`, `"expires_at":`} {
		if !strings.Contains(s, want) {
			t.Fatalf("DecisionCard JSON missing %s: %s", want, s)
		}
	}
}

func TestSchemaMigrationV7ToV8HookDenialsAndIndex(t *testing.T) {
	ctx := context.Background()
	legacyPath := filepath.Join(t.TempDir(), "legacy-v7.db")
	rawDB, err := sql.Open("sqlite", legacyPath)
	if err != nil {
		t.Fatalf("sql.Open(v7): %v", err)
	}
	v7DDL := []string{
		`CREATE TABLE session_goals (
			goal_id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL,
			repo_root TEXT NOT NULL DEFAULT '',
			worktree_path TEXT NOT NULL DEFAULT '',
			branch TEXT NOT NULL DEFAULT '',
			summary TEXT NOT NULL DEFAULT '',
			assurance TEXT NOT NULL DEFAULT 'local',
			state TEXT NOT NULL DEFAULT 'locked',
			contract_hash TEXT NOT NULL,
			basis_json TEXT NOT NULL DEFAULT '[]',
			obligations_json TEXT NOT NULL DEFAULT '[]',
			last_verdict TEXT NOT NULL DEFAULT 'INCOMPLETE',
			last_snapshot_id TEXT NOT NULL DEFAULT '',
			last_head_sha TEXT NOT NULL DEFAULT '',
			last_run_id TEXT NOT NULL DEFAULT '',
			last_verified_at TEXT NOT NULL DEFAULT '',
			unlocked_by TEXT NOT NULL DEFAULT '',
			unlock_reason TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		);`,
		`PRAGMA user_version = 7;`,
	}
	for _, stmt := range v7DDL {
		if _, err := rawDB.Exec(stmt); err != nil {
			_ = rawDB.Close()
			t.Fatalf("v7 DDL %q: %v", stmt, err)
		}
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close raw v7 DB: %v", err)
	}

	// Verify OpenReadOnly + SummarizeHookFriction on pre-v8 DB (no hook_denials table) fails gracefully.
	roPre, err := OpenReadOnly(legacyPath)
	if err != nil {
		t.Fatalf("OpenReadOnly(pre-v8): %v", err)
	}
	preSum, err := roPre.SummarizeHookFriction(ctx, "", time.Time{}, 10)
	_ = roPre.Close()
	if err != nil || preSum.Total != 0 {
		t.Fatalf("expected graceful empty summary on pre-v8 read-only DB, got total=%d err=%v", preSum.Total, err)
	}

	// Open normally -> must migrate v7 -> v8 with hook_denials table + indexes + session_goals index.
	st, err := Open(legacyPath)
	if err != nil {
		t.Fatalf("Open(v7->v8): %v", err)
	}
	defer func() { _ = st.Close() }()

	var ver int
	if err := st.DB().QueryRow(`PRAGMA user_version;`).Scan(&ver); err != nil || ver != 8 {
		t.Fatalf("expected user_version=8 after migration, got %d err=%v", ver, err)
	}
	for _, idx := range []string{
		"idx_hook_denials_created_rule",
		"idx_hook_denials_repo_created",
		"idx_session_goals_repo_branch_state",
	} {
		var cnt int
		if err := st.DB().QueryRow(
			`SELECT COUNT(1) FROM sqlite_master WHERE type='index' AND name = ?`, idx,
		).Scan(&cnt); err != nil || cnt != 1 {
			t.Fatalf("expected index %s after v8 migration, count=%d err=%v", idx, cnt, err)
		}
	}
}

func TestRecordHookDenialRedactionTruncationRetentionAndReadOnlySummary(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "friction.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	repoA := filepath.Join(t.TempDir(), "repo-a")
	repoB := filepath.Join(t.TempDir(), "repo-b")
	if err := os.MkdirAll(repoA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(repoB, 0o755); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	fakeGH := "ghp_" + "AbCdEfGhIjKlMnOpQrStUvWxYz012345"
	fakeBearer := "Authorization: Bearer " + "eyJhbGciOiJIUzI1NiJ9.syntheticpayload123456"
	fakePass := "password=" + "SyntheticPass987654"

	// Overlong multibyte target (>120 runes) & reason (>240 runes) containing synthetic secrets.
	longTarget := strings.Repeat("한글경로/", 35) + fakeGH
	longReason := "blocked " + fakeBearer + " and " + fakePass + " " + strings.Repeat("상세설명", 80)

	if err := st.RecordHookDenial(ctx, model.HookDenialRecord{
		SessionID: "sess-1",
		RepoRoot:  repoA,
		HookEvent: "PreToolUse",
		Rule:      "secret_guard",
		Target:    longTarget,
		Reason:    longReason,
		CreatedAt: now.Add(-10 * time.Minute),
	}); err != nil {
		t.Fatalf("RecordHookDenial(1): %v", err)
	}
	if err := st.RecordHookDenial(ctx, model.HookDenialRecord{
		SessionID: "sess-1",
		RepoRoot:  repoA,
		HookEvent: "PreToolUse",
		Rule:      "secret_guard",
		Target:    "git push origin main",
		Reason:    "unverified goal",
		CreatedAt: now.Add(-5 * time.Minute),
	}); err != nil {
		t.Fatalf("RecordHookDenial(2): %v", err)
	}
	if err := st.RecordHookDenial(ctx, model.HookDenialRecord{
		SessionID: "sess-2",
		RepoRoot:  repoA,
		HookEvent: "Stop",
		Rule:      "stop_guard",
		Target:    "response",
		Reason:    "false wait detected",
		CreatedAt: now.Add(-2 * time.Minute),
	}); err != nil {
		t.Fatalf("RecordHookDenial(3): %v", err)
	}
	if err := st.RecordHookDenial(ctx, model.HookDenialRecord{
		SessionID: "sess-3",
		RepoRoot:  repoB,
		HookEvent: "PreToolUse",
		Rule:      "delivery_gate",
		Target:    "mr_create",
		Reason:    "goal incomplete",
		CreatedAt: now.Add(-1 * time.Minute),
	}); err != nil {
		t.Fatalf("RecordHookDenial(4): %v", err)
	}

	// Verify redaction and rune truncation directly in DB.
	var storedTarget, storedReason string
	if err := st.DB().QueryRow(`SELECT target, reason FROM hook_denials ORDER BY id ASC LIMIT 1`).Scan(&storedTarget, &storedReason); err != nil {
		t.Fatalf("query stored denial: %v", err)
	}
	for _, secret := range []string{fakeGH, "eyJhbGciOiJIUzI1NiJ9", "SyntheticPass987654"} {
		if strings.Contains(storedTarget, secret) || strings.Contains(storedReason, secret) {
			t.Fatalf("secret leaked into hook_denials: target=%q reason=%q", storedTarget, storedReason)
		}
	}
	if !strings.Contains(storedReason, "[REDACTED]") {
		t.Fatalf("expected [REDACTED] marker in stored reason, got %q", storedReason)
	}
	if len([]rune(storedTarget)) > maxHookDenialTargetRunes {
		t.Fatalf("expected target <= %d runes, got %d", maxHookDenialTargetRunes, len([]rune(storedTarget)))
	}
	if len([]rune(storedReason)) > maxHookDenialReasonRunes {
		t.Fatalf("expected reason <= %d runes, got %d", maxHookDenialReasonRunes, len([]rune(storedReason)))
	}

	// Verify SummarizeHookFriction works cleanly on a read-only connection.
	ro, err := OpenReadOnly(dbPath)
	if err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	defer func() { _ = ro.Close() }()

	sumA, err := ro.SummarizeHookFriction(ctx, repoA, now.Add(-30*time.Minute), 2)
	if err != nil {
		t.Fatalf("SummarizeHookFriction(repoA): %v", err)
	}
	if sumA.Total != 3 {
		t.Fatalf("expected repoA total=3, got %d", sumA.Total)
	}
	if len(sumA.ByRule) != 2 || sumA.ByRule[0].Rule != "secret_guard" || sumA.ByRule[0].Count != 2 || sumA.ByRule[1].Rule != "stop_guard" || sumA.ByRule[1].Count != 1 {
		t.Fatalf("unexpected repoA ByRule: %+v", sumA.ByRule)
	}
	if len(sumA.Recent) != 2 || sumA.Recent[0].Rule != "stop_guard" || sumA.Recent[1].Rule != "secret_guard" {
		t.Fatalf("unexpected repoA Recent: %+v", sumA.Recent)
	}

	sumWindow, err := ro.SummarizeHookFriction(ctx, "", now.Add(-3*time.Minute), 10)
	if err != nil {
		t.Fatalf("SummarizeHookFriction(window): %v", err)
	}
	if sumWindow.Total != 2 {
		t.Fatalf("expected 3m window total=2, got %d", sumWindow.Total)
	}

	// Verify additional high-confidence secret formats (Sec P1-2) are redacted before persistence.
	fakeAWS := "AKIA" + "IOSFODNN7EXAMPLE"
	fakeVault := "hvs." + "CAESIJ1234567890abcdefGHIJ"
	fakeGHPat := "github_pat_" + "11ABCDEFG0123456789_abcdefghijklmnop"
	fakeSlack := "xoxb-" + "123456789012-123456789012-aBcDeFgHiJkLmNoP"
	fakeBao := "s.syntheticBaoToken12345"
	fakePEM := "-----BEGIN " + "EC PRIVATE KEY-----"
	if err := st.RecordHookDenial(ctx, model.HookDenialRecord{
		SessionID: "sess-sec",
		RepoRoot:  repoA,
		HookEvent: "PreToolUse",
		Rule:      "secret_guard_hard",
		Target:    fakeAWS + " " + fakeVault,
		Reason:    fakeGHPat + " " + fakeSlack + " bao_token=" + fakeBao + " " + fakePEM,
		CreatedAt: now,
	}); err != nil {
		t.Fatalf("RecordHookDenial(sec): %v", err)
	}
	var secTarget, secReason string
	if err := st.DB().QueryRow(`SELECT target, reason FROM hook_denials WHERE session_id = 'sess-sec' ORDER BY id DESC LIMIT 1`).Scan(&secTarget, &secReason); err != nil {
		t.Fatalf("query sec denial: %v", err)
	}
	for _, secret := range []string{fakeAWS, fakeVault, fakeGHPat, fakeSlack, fakeBao, fakePEM} {
		if strings.Contains(secTarget, secret) || strings.Contains(secReason, secret) {
			t.Fatalf("Sec P1-2: secret %q leaked into hook_denials: target=%q reason=%q", secret, secTarget, secReason)
		}
	}

	// Verify opportunistic retention pruning at id % 100 == 0 drops rows older than 14 days.
	oldStr := formatTime(now.Add(-20 * 24 * time.Hour))
	if _, err := st.DB().Exec(`INSERT INTO hook_denials (id, session_id, repo_root, hook_event, rule, target, reason, created_at) VALUES (99, 'old-s', ?, 'PreToolUse', 'old_rule', 't', 'r', ?)`, canonicalPath(repoA), oldStr); err != nil {
		t.Fatalf("insert old denial row: %v", err)
	}
	if err := st.RecordHookDenial(ctx, model.HookDenialRecord{
		SessionID: "sess-trigger",
		RepoRoot:  repoA,
		HookEvent: "PreToolUse",
		Rule:      "trigger_prune",
		Target:    "t",
		Reason:    "r",
		CreatedAt: now,
	}); err != nil {
		t.Fatalf("RecordHookDenial(id=100): %v", err)
	}
	var oldCnt int
	if err := st.DB().QueryRow(`SELECT COUNT(1) FROM hook_denials WHERE rule = 'old_rule'`).Scan(&oldCnt); err != nil {
		t.Fatalf("query old_rule count: %v", err)
	}
	if oldCnt != 0 {
		t.Fatalf("expected 20-day-old hook_denial pruned on id%%100==0, got count=%d", oldCnt)
	}
}

func TestReopenSessionIfDoneAndRecordTouchedPathNonResurrection(t *testing.T) {
	st := openTestStore(t)

	if reopened, err := st.ReopenSessionIfDone("missing-session"); err != nil || reopened {
		t.Fatalf("expected (false, nil) for missing session, got (%t, %v)", reopened, err)
	}

	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-reopen",
		RepoRoot:     "/repo/r",
		WorktreePath: "/repo/r/wt",
		Branch:       "feat/reopen",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatalf("UpsertSession: %v", err)
	}
	// Already implementing -> ReopenSessionIfDone is a no-op returning false.
	if reopened, err := st.ReopenSessionIfDone("sess-reopen"); err != nil || reopened {
		t.Fatalf("expected (false, nil) for implementing session, got (%t, %v)", reopened, err)
	}

	// Mark done, then verify RecordTouchedPath preserves StatusDone and empty touched_paths (Gate F.8).
	doneRec, err := st.MarkSessionDone("sess-reopen")
	if err != nil || doneRec.Status != model.StatusDone {
		t.Fatalf("MarkSessionDone: rec=%+v err=%v", doneRec, err)
	}
	if err := st.RecordTouchedPath("sess-reopen", "/repo/r", "/repo/r/wt", "feat/reopen", "sha-late", 0, "internal/late.go"); err != nil {
		t.Fatalf("RecordTouchedPath(done): %v", err)
	}
	stillDone, err := st.GetSession("sess-reopen")
	if err != nil || stillDone.Status != model.StatusDone || len(stillDone.TouchedPaths) != 0 {
		t.Fatalf("expected RecordTouchedPath to preserve StatusDone and empty touched_paths, got %+v err=%v", stillDone, err)
	}

	// Explicit ReopenSessionIfDone reopens the done session to implementing, after which RecordTouchedPath records normally.
	if reopened, err := st.ReopenSessionIfDone("sess-reopen"); err != nil || !reopened {
		t.Fatalf("expected (true, nil) reopening done session, got (%t, %v)", reopened, err)
	}
	cur, err := st.GetSession("sess-reopen")
	if err != nil || cur.Status != model.StatusImplementing {
		t.Fatalf("expected status=implementing after ReopenSessionIfDone, got %+v err=%v", cur, err)
	}
	if err := st.RecordTouchedPath("sess-reopen", "/repo/r", "/repo/r/wt", "feat/reopen", "sha-new", 0, "internal/api.go"); err != nil {
		t.Fatalf("RecordTouchedPath(after reopen): %v", err)
	}
	cur2, err := st.GetSession("sess-reopen")
	if err != nil || cur2.Status != model.StatusImplementing || len(cur2.TouchedPaths) != 1 || cur2.TouchedPaths[0] != "internal/api.go" {
		t.Fatalf("expected implementing session with [internal/api.go], got %+v err=%v", cur2, err)
	}
}

func TestSupersedePassedGoalsBlocksStaleHeadSHABypass(t *testing.T) {
	st := openTestStore(t)
	now := time.Now().UTC()
	oldTS := formatTime(now.Add(-5 * time.Minute))

	// Register session initially at sha1 with a verified PASS goal pinned to sha1.
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:     "sess-stale-head",
		RepoRoot:      "/repo/sec",
		WorktreePath:  "/repo/sec",
		Branch:        "feat/sec",
		BaseCommitSHA: "sha1",
		Status:        model.StatusImplementing,
	}); err != nil {
		t.Fatalf("UpsertSession(1): %v", err)
	}
	if _, err := st.DB().Exec(`
		INSERT INTO session_goals (
			goal_id, session_id, repo_root, worktree_path, branch, summary, assurance, state,
			contract_hash, last_verdict, last_snapshot_id, last_head_sha, last_run_id, last_verified_at,
			created_at, updated_at
		) VALUES ('goal-sec-1', 'sess-stale-head', '/repo/sec', '/repo/sec', 'feat/sec', 'test', 'local', 'locked',
		          'chash-1', 'PASS', 'snap-1', 'sha1', 'run-1', ?, ?, ?)`,
		oldTS, oldTS, oldTS,
	); err != nil {
		t.Fatalf("insert session_goals: %v", err)
	}
	if _, err := st.DB().Exec(`
		INSERT INTO goal_verifications (
			run_id, goal_id, session_id, contract_hash, snapshot_id, head_sha,
			verified_worktree_path, verified_branch, worktree_clean, assurance, qa_verdict,
			release_ready, created_at
		) VALUES ('run-1', 'goal-sec-1', 'sess-stale-head', 'chash-1', 'snap-1', 'sha1',
		          '/repo/sec', 'feat/sec', 1, 'local', 'PASS', 1, ?)`,
		oldTS,
	); err != nil {
		t.Fatalf("insert goal_verifications: %v", err)
	}

	// Commit new unverified code (sha2 != last_head_sha sha1) and attempt UpsertSession(status="done").
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:     "sess-stale-head",
		RepoRoot:      "/repo/sec",
		WorktreePath:  "/repo/sec",
		Branch:        "feat/sec",
		BaseCommitSHA: "sha2",
		Status:        model.StatusDone,
	}); err != nil {
		t.Fatalf("UpsertSession(done, sha2): %v", err)
	}
	var state string
	if err := st.DB().QueryRow(`SELECT state FROM session_goals WHERE goal_id = 'goal-sec-1'`).Scan(&state); err != nil {
		t.Fatalf("query goal state after UpsertSession: %v", err)
	}
	if state != "locked" {
		t.Fatalf("Sec P1-1 bypass: stale PASS goal (last_head_sha=sha1) was superseded on done at sha2 (state=%q)", state)
	}

	// MarkSessionDone, empty-SHA UpsertSession(done), and PruneStaleSessions MUST ALSO refuse to supersede the stale PASS goal.
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-stale-head",
		RepoRoot:     "/repo/sec",
		WorktreePath: "/repo/sec",
		Branch:       "feat/sec",
		Status:       model.StatusDone,
	}); err != nil {
		t.Fatalf("UpsertSession(done, empty sha): %v", err)
	}
	if _, err := st.MarkSessionDone("sess-stale-head"); err != nil {
		t.Fatalf("MarkSessionDone(sha2): %v", err)
	}
	if _, err := st.PruneStaleSessions(time.Minute); err != nil {
		t.Fatalf("PruneStaleSessions: %v", err)
	}
	if err := st.DB().QueryRow(`SELECT state FROM session_goals WHERE goal_id = 'goal-sec-1'`).Scan(&state); err != nil {
		t.Fatalf("query goal state after MarkSessionDone/Prune: %v", err)
	}
	if state != "locked" {
		t.Fatalf("Sec P1-1 bypass: stale PASS goal was superseded by MarkSessionDone/PruneStaleSessions (state=%q)", state)
	}

	// When the goal is freshly verified at sha2 (matching live base_commit_sha), marking done supersedes it cleanly.
	if _, err := st.DB().Exec(`
		INSERT INTO goal_verifications (
			run_id, goal_id, session_id, contract_hash, snapshot_id, head_sha,
			verified_worktree_path, verified_branch, worktree_clean, assurance, qa_verdict,
			release_ready, created_at
		) VALUES ('run-2', 'goal-sec-1', 'sess-stale-head', 'chash-1', 'snap-2', 'sha2',
		          '/repo/sec', 'feat/sec', 1, 'local', 'PASS', 1, ?)`,
		formatTime(now),
	); err != nil {
		t.Fatalf("insert goal_verifications(2): %v", err)
	}
	if _, err := st.DB().Exec(`
		UPDATE session_goals SET last_snapshot_id = 'snap-2', last_head_sha = 'sha2', last_run_id = 'run-2', last_verified_at = ?
		WHERE goal_id = 'goal-sec-1'`,
		formatTime(now),
	); err != nil {
		t.Fatalf("update session_goals to sha2: %v", err)
	}
	if _, err := st.MarkSessionDone("sess-stale-head"); err != nil {
		t.Fatalf("MarkSessionDone(verified sha2): %v", err)
	}
	if err := st.DB().QueryRow(`SELECT state FROM session_goals WHERE goal_id = 'goal-sec-1'`).Scan(&state); err != nil {
		t.Fatalf("query goal state after verified done: %v", err)
	}
	if state != "superseded" {
		t.Fatalf("expected verified sha2 goal to be superseded on done, got %q", state)
	}
}
