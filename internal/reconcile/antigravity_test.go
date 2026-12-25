package reconcile

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/agclient"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

func TestReconcileAntigravitySessions(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "ag.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	seed := []model.SessionRecord{
		{SessionID: "sub-idle", RepoRoot: "/r", Status: model.StatusAnalyzing},
		{SessionID: "sub-run", RepoRoot: "/r", Status: model.StatusAnalyzing},
		{SessionID: "top-arch", RepoRoot: "/r", Status: model.StatusAnalyzing},
		{SessionID: "top-gone", RepoRoot: "/r", Status: model.StatusAnalyzing},
		{SessionID: "top-live", RepoRoot: "/r", Status: model.StatusAnalyzing},
	}
	for _, s := range seed {
		if _, err := st.UpsertSession(s); err != nil {
			t.Fatal(err)
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/product.v1.ConversationService/GetConversation" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("x-antigravity-csrf-token") != "tok-1" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var req agGetConvRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad req", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.ConversationID {
		case "sub-idle":
			_ = json.NewEncoder(w).Encode(agGetConvResponse{
				ID:       "sub-idle",
				Metadata: agConvMetadata{ParentConversationID: "top-live"},
				State:    agConvState{RunState: "RUN_STATE_IDLE"},
			})
		case "sub-run":
			_ = json.NewEncoder(w).Encode(agGetConvResponse{
				ID:       "sub-run",
				Metadata: agConvMetadata{ParentConversationID: "top-live"},
				State:    agConvState{RunState: "RUN_STATE_RUNNING", Summary: "Running worker"},
			})
		case "top-arch":
			_ = json.NewEncoder(w).Encode(agGetConvResponse{
				ID:          "top-arch",
				Annotations: agConvAnnotations{Archived: true, Title: "Old task"},
				State:       agConvState{RunState: "RUN_STATE_IDLE"},
			})
		case "top-gone":
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "not_found"})
		case "top-live":
			_ = json.NewEncoder(w).Encode(agGetConvResponse{
				ID:          "top-live",
				Annotations: agConvAnnotations{Title: "Main Feature Work"},
				State:       agConvState{RunState: "RUN_STATE_RUNNING", Summary: "Fallback summary"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	pruned, enriched := ReconcileAntigravitySessions(context.Background(), st, srv.URL, "tok-1", 20*time.Minute)
	// V8 fix: single 404 on top-gone must NOT immediately prune (only sub-idle + top-arch = 2).
	if pruned != 2 || enriched != 2 {
		t.Fatalf("expected pruned=2 enriched=2 (top-gone protected from single 404), got pruned=%d enriched=%d", pruned, enriched)
	}

	active, err := st.ListActiveSessions("", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 3 {
		t.Fatalf("expected 3 active sessions (top-gone kept after 1st 404), got %+v", active)
	}
	top, err := st.GetSession("top-live")
	if err != nil || top.Title != "Main Feature Work" {
		t.Fatalf("expected enriched title on top-live, got %+v err=%v", top, err)
	}
	if top.RunState != "RUN_STATE_RUNNING" {
		t.Fatalf("expected RunState persisted on top-live, got %q", top.RunState)
	}
	subRun, err := st.GetSession("sub-run")
	if err != nil || subRun.ParentConversationID != "top-live" {
		t.Fatalf("expected ParentConversationID cached on sub-run, got %+v err=%v", subRun, err)
	}
}

func TestEvaluateSessionStalled(t *testing.T) {
	now := time.Date(2026, 12, 22, 8, 0, 0, 0, time.UTC)
	old := now.Add(-30 * time.Minute)
	midRunning := now.Add(-20 * time.Minute)
	zombie := now.Add(-23 * time.Hour)
	recent := now.Add(-2 * time.Minute)

	cases := []struct {
		name        string
		sess        model.SessionRecord
		wantStalled bool
	}{
		{
			name:        "done never stalled",
			sess:        model.SessionRecord{Status: model.StatusDone, RunState: "RUN_STATE_IDLE", HeartbeatAt: old},
			wantStalled: false,
		},
		{
			name:        "running under 2x threshold is not stalled",
			sess:        model.SessionRecord{Status: model.StatusImplementing, RunState: "RUN_STATE_RUNNING", HeartbeatAt: midRunning},
			wantStalled: false,
		},
		{
			name:        "running at 2x threshold is stalled",
			sess:        model.SessionRecord{Status: model.StatusImplementing, RunState: "RUN_STATE_RUNNING", HeartbeatAt: old},
			wantStalled: true,
		},
		{
			name:        "running 23h zombie is stalled",
			sess:        model.SessionRecord{Status: model.StatusImplementing, RunState: "RUN_STATE_RUNNING", HeartbeatAt: zombie},
			wantStalled: true,
		},
		{
			name:        "idle implementing past threshold is stalled",
			sess:        model.SessionRecord{Status: model.StatusImplementing, RunState: "RUN_STATE_IDLE", HeartbeatAt: old, LastActiveAt: &old},
			wantStalled: true,
		},
		{
			name:        "idle implementing recent is not stalled",
			sess:        model.SessionRecord{Status: model.StatusImplementing, RunState: "RUN_STATE_IDLE", HeartbeatAt: recent},
			wantStalled: false,
		},
		{
			name:        "idle analyzing with pending external past threshold is stalled",
			sess:        model.SessionRecord{Status: model.StatusAnalyzing, RunState: "RUN_STATE_IDLE", HeartbeatAt: old, PendingExternal: &model.PendingExternal{Kind: "gitlab-pipeline", Ref: "123"}},
			wantStalled: true,
		},
		{
			name:        "no run_state past 2x threshold is stalled",
			sess:        model.SessionRecord{Status: model.StatusImplementing, HeartbeatAt: now.Add(-35 * time.Minute)},
			wantStalled: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stalled, reason, idleSec := EvaluateSessionStalled(tc.sess, now, 15*time.Minute)
			if stalled != tc.wantStalled {
				t.Fatalf("stalled=%v (reason=%q, idle=%ds), want %v", stalled, reason, idleSec, tc.wantStalled)
			}
			if stalled && reason == "" {
				t.Fatalf("expected non-empty stalled reason")
			}
		})
	}
}

func TestReconcileParallelFetchPersistent404AndDeletedWorktree(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "par.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	// 8 active sessions; each LS call sleeps 120ms. Serially 8*120ms=960ms; with 4 workers ~240ms.
	for i := 0; i < 8; i++ {
		if _, err := st.UpsertSession(model.SessionRecord{
			SessionID: fmt.Sprintf("par-%d", i),
			RepoRoot:  "/r",
			Status:    model.StatusImplementing,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Session with deleted worktree and stale RUN_STATE_RUNNING (2h idle).
	deletedWT := filepath.Join(t.TempDir(), "gone-wt")
	if err := os.MkdirAll(deletedWT, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(deletedWT); err != nil {
		t.Fatal(err)
	}
	if !isWorktreeCleanAndMerged(context.Background(), deletedWT) {
		t.Fatalf("expected isWorktreeCleanAndMerged=true for deleted worktree %s", deletedWT)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "impl-deleted-wt",
		RepoRoot:     "/r",
		WorktreePath: deletedWT,
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	twoHoursAgo := time.Now().UTC().Add(-2 * time.Hour).Format("2006-01-02T15:04:05.000000000Z")
	if _, err := st.DB().Exec(`UPDATE sessions SET heartbeat_at = ?, run_state = 'RUN_STATE_RUNNING' WHERE session_id = 'impl-deleted-wt'`, twoHoursAgo); err != nil {
		t.Fatal(err)
	}

	// Session returning 404 with heartbeat > 120s ago; verify persistent strike increment in SQLite.
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID: "gone-404",
		RepoRoot:  "/r",
		Status:    model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	fiveMinAgo := time.Now().UTC().Add(-5 * time.Minute).Format("2006-01-02T15:04:05.000000000Z")
	if _, err := st.DB().Exec(`UPDATE sessions SET heartbeat_at = ?, not_found_strikes = 2, last_not_found_at = ? WHERE session_id = 'gone-404'`, fiveMinAgo, fiveMinAgo); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req agGetConvRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad req", http.StatusBadRequest)
			return
		}
		time.Sleep(120 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		if req.ConversationID == "gone-404" {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "not_found"})
			return
		}
		if req.ConversationID == "impl-deleted-wt" {
			_ = json.NewEncoder(w).Encode(agGetConvResponse{
				ID:    req.ConversationID,
				State: agConvState{RunState: "RUN_STATE_IDLE"},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(agGetConvResponse{
			ID:          req.ConversationID,
			Annotations: agConvAnnotations{Title: "Title " + req.ConversationID},
			State:       agConvState{RunState: "RUN_STATE_RUNNING"},
		})
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 900*time.Millisecond)
	defer cancel()
	pruned, enriched := ReconcileAntigravitySessions(ctx, st, srv.URL, "tok-1", 20*time.Minute)
	if enriched != 8 {
		t.Fatalf("expected all 8 parallel sessions enriched under 900ms, got enriched=%d", enriched)
	}
	if pruned != 2 {
		t.Fatalf("expected pruned=2 (gone-404 on 3rd persistent strike + impl-deleted-wt), got pruned=%d", pruned)
	}
	s404, _ := st.GetSession("gone-404")
	sDel, _ := st.GetSession("impl-deleted-wt")
	if s404.Status != model.StatusDone || sDel.Status != model.StatusDone {
		t.Fatalf("expected both gone-404 and impl-deleted-wt marked done, got %s and %s", s404.Status, sDel.Status)
	}
}

func TestZombieReapThresholdConfig(t *testing.T) {
	t.Setenv("COORD_ZOMBIE_MINUTES", "")
	if got := ZombieReapThreshold(); got != 2*time.Hour {
		t.Fatalf("default ZombieReapThreshold() = %s, want 2h", got)
	}

	t.Setenv("COORD_ZOMBIE_MINUTES", "90")
	if got := ZombieReapThreshold(); got != 90*time.Minute {
		t.Fatalf("COORD_ZOMBIE_MINUTES=90 -> %s, want 90m", got)
	}

	t.Setenv("COORD_ZOMBIE_MINUTES", "10")
	if got := ZombieReapThreshold(); got != 30*time.Minute {
		t.Fatalf("COORD_ZOMBIE_MINUTES=10 -> %s, want clamped 30m", got)
	}

	t.Setenv("COORD_ZOMBIE_MINUTES", "invalid")
	if got := ZombieReapThreshold(); got != 2*time.Hour {
		t.Fatalf("COORD_ZOMBIE_MINUTES=invalid -> %s, want 2h", got)
	}
}

func TestReconcileZombieAutoReap(t *testing.T) {
	t.Setenv("COORD_ZOMBIE_MINUTES", "")

	st, err := store.Open(filepath.Join(t.TempDir(), "zombie.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	// Create a non-git dirty dir simulating a shared main workspace where isWorktreeCleanAndMerged returns false.
	sharedDirtyWT := t.TempDir()
	if err := os.WriteFile(filepath.Join(sharedDirtyWT, "dirty.txt"), []byte("uncommitted"), 0o644); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	ts := func(d time.Duration) string {
		return now.Add(d).Format("2006-01-02T15:04:05.000000000Z")
	}

	freshPending := now.Add(-3 * time.Hour)
	ancientPending := now.Add(-15 * time.Hour)

	seeds := []model.SessionRecord{
		{
			SessionID:    "zombie-impl",
			RepoRoot:     sharedDirtyWT,
			WorktreePath: sharedDirtyWT,
			Status:       model.StatusImplementing,
			ClaimedPaths: []string{"internal/bridge/handoff.go"},
		},
		{
			SessionID:    "zombie-blocked",
			RepoRoot:     sharedDirtyWT,
			WorktreePath: sharedDirtyWT,
			Status:       model.StatusBlocked,
			ClaimedPaths: []string{"internal/wakeup/wakeup.go"},
		},
		{
			SessionID:    "recent-impl",
			RepoRoot:     sharedDirtyWT,
			WorktreePath: sharedDirtyWT,
			Status:       model.StatusImplementing,
			ClaimedPaths: []string{"internal/reconcile/antigravity.go"},
		},
		{
			SessionID:    "running-old",
			RepoRoot:     sharedDirtyWT,
			WorktreePath: sharedDirtyWT,
			Status:       model.StatusImplementing,
			ClaimedPaths: []string{"cmd/coord-broker/main.go"},
		},
		{
			SessionID:       "pending-fresh",
			RepoRoot:        sharedDirtyWT,
			WorktreePath:    sharedDirtyWT,
			Status:          model.StatusImplementing,
			PendingExternal: &model.PendingExternal{Kind: "gitlab-pipeline", Ref: "42", StartedAt: freshPending},
		},
		{
			SessionID:       "pending-ancient",
			RepoRoot:        sharedDirtyWT,
			WorktreePath:    sharedDirtyWT,
			Status:          model.StatusImplementing,
			ClaimedPaths:    []string{"README.md"},
			PendingExternal: &model.PendingExternal{Kind: "gitlab-pipeline", Ref: "43", StartedAt: ancientPending},
		},
	}
	for _, s := range seeds {
		if _, err := st.UpsertSession(s); err != nil {
			t.Fatal(err)
		}
	}

	// Age timestamps directly in SQLite.
	updates := []struct {
		id       string
		age      time.Duration
		runState string
	}{
		{"zombie-impl", -3 * time.Hour, "RUN_STATE_IDLE"},
		{"zombie-blocked", -4 * time.Hour, ""},
		{"recent-impl", -30 * time.Minute, "RUN_STATE_IDLE"},
		{"running-old", -5 * time.Hour, "RUN_STATE_RUNNING"},
		{"pending-fresh", -3 * time.Hour, "RUN_STATE_IDLE"},
		{"pending-ancient", -15 * time.Hour, "RUN_STATE_IDLE"},
	}
	for _, u := range updates {
		oldStr := ts(u.age)
		if _, err := st.DB().Exec(
			`UPDATE sessions SET heartbeat_at = ?, updated_at = ?, last_active_at = ?, run_state = ? WHERE session_id = ?`,
			oldStr, oldStr, oldStr, u.runState, u.id,
		); err != nil {
			t.Fatal(err)
		}
	}

	// Run ReconcileAntigravitySessions with NO LS env (lsAddr="", csrfToken="").
	pruned, _ := ReconcileAntigravitySessions(context.Background(), st, "", "", 0)
	if pruned != 3 {
		t.Fatalf("expected pruned=3 (zombie-impl, zombie-blocked, pending-ancient), got %d", pruned)
	}

	for _, id := range []string{"zombie-impl", "zombie-blocked", "pending-ancient"} {
		got, err := st.GetSession(id)
		if err != nil {
			t.Fatalf("GetSession(%s): %v", id, err)
		}
		if got.Status != model.StatusDone {
			t.Errorf("session %s status=%q, want done", id, got.Status)
		}
		if len(got.ClaimedPaths) != 0 || len(got.ClaimedResources) != 0 {
			t.Errorf("session %s still holds claims after zombie reap: paths=%v resources=%v", id, got.ClaimedPaths, got.ClaimedResources)
		}
	}

	for _, id := range []string{"recent-impl", "running-old", "pending-fresh"} {
		got, err := st.GetSession(id)
		if err != nil {
			t.Fatalf("GetSession(%s): %v", id, err)
		}
		if got.Status == model.StatusDone {
			t.Errorf("session %s should NOT have been reaped, got status=done", id)
		}
	}

	// Verify COORD_ZOMBIE_MINUTES override (45m) does not reap 30m-idle recent-impl,
	// then reaps it once aged to 50m.
	t.Setenv("COORD_ZOMBIE_MINUTES", "45")
	if p2, _ := ReconcileAntigravitySessions(context.Background(), st, "", "", 0); p2 != 0 {
		t.Fatalf("expected 0 pruned for 30m-idle session with 45m threshold, got %d", p2)
	}
	fiftyMinAgo := ts(-50 * time.Minute)
	if _, err := st.DB().Exec(`UPDATE sessions SET heartbeat_at = ?, updated_at = ?, last_active_at = ? WHERE session_id = 'recent-impl'`, fiftyMinAgo, fiftyMinAgo, fiftyMinAgo); err != nil {
		t.Fatal(err)
	}
	if p3, _ := ReconcileAntigravitySessions(context.Background(), st, "", "", 0); p3 != 1 {
		t.Fatalf("expected 1 pruned for 50m-idle session with 45m threshold, got %d", p3)
	}
	gotRecent, _ := st.GetSession("recent-impl")
	if gotRecent.Status != model.StatusDone {
		t.Fatalf("expected recent-impl marked done, got %q", gotRecent.Status)
	}
}

func TestReconcileMultiHopRootConversationIDAndSelfEcho(t *testing.T) {
	// Verify agclient.ConversationMetadata decodes rootConversationId alongside parentConversationId.
	var agConv agclient.Conversation
	if err := json.Unmarshal([]byte(`{
		"id": "sub-hop2",
		"metadata": {"parentConversationId": "sub-hop1", "rootConversationId": "root-main"}
	}`), &agConv); err != nil {
		t.Fatalf("unmarshal agclient.Conversation: %v", err)
	}
	if agConv.Metadata.ParentConversationID != "sub-hop1" || agConv.Metadata.RootConversationID != "root-main" {
		t.Fatalf("agclient metadata = %+v, want parent=sub-hop1 root=root-main", agConv.Metadata)
	}

	st, err := store.Open(filepath.Join(t.TempDir(), "multihop.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	seeds := []model.SessionRecord{
		{SessionID: "root-main", RepoRoot: "/r", Status: model.StatusImplementing},
		{SessionID: "sub-hop2-run", RepoRoot: "/r", Status: model.StatusImplementing},
		{SessionID: "sub-hop2-idle", RepoRoot: "/r", Status: model.StatusAnalyzing},
		{SessionID: "sub-root-only-idle", RepoRoot: "/r", Status: model.StatusAnalyzing},
	}
	for _, s := range seeds {
		if _, err := st.UpsertSession(s); err != nil {
			t.Fatal(err)
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req agGetConvRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad req", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.ConversationID {
		case "root-main":
			// Simulate LS echoing rootConversationId == own ID for a top-level conversation.
			_ = json.NewEncoder(w).Encode(agGetConvResponse{
				ID:       "root-main",
				Metadata: agConvMetadata{RootConversationID: "root-main"},
				State:    agConvState{RunState: "RUN_STATE_IDLE"},
			})
		case "sub-hop2-run":
			_ = json.NewEncoder(w).Encode(agGetConvResponse{
				ID: "sub-hop2-run",
				Metadata: agConvMetadata{
					ParentConversationID: "sub-hop1",
					RootConversationID:   "root-main",
				},
				State: agConvState{RunState: "RUN_STATE_RUNNING"},
			})
		case "sub-hop2-idle":
			_ = json.NewEncoder(w).Encode(agGetConvResponse{
				ID: "sub-hop2-idle",
				Metadata: agConvMetadata{
					ParentConversationID: "sub-hop1",
					RootConversationID:   "root-main",
				},
				State: agConvState{RunState: "RUN_STATE_IDLE"},
			})
		case "sub-root-only-idle":
			_ = json.NewEncoder(w).Encode(agGetConvResponse{
				ID:       "sub-root-only-idle",
				Metadata: agConvMetadata{RootConversationID: "root-main"},
				State:    agConvState{RunState: "RUN_STATE_IDLE"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	pruned, _ := ReconcileAntigravitySessions(context.Background(), st, srv.URL, "tok-1", 20*time.Minute)
	if pruned != 2 {
		t.Fatalf("expected pruned=2 (sub-hop2-idle + sub-root-only-idle), got %d", pruned)
	}

	rootSess, _ := st.GetSession("root-main")
	if rootSess.ParentConversationID != "" || rootSess.Status == model.StatusDone {
		t.Fatalf("root-main must remain top-level active even if LS echoes rootConversationId==id, got %+v", rootSess)
	}

	hop2Run, _ := st.GetSession("sub-hop2-run")
	if hop2Run.ParentConversationID != "root-main" || hop2Run.Status == model.StatusDone {
		t.Fatalf("sub-hop2-run should cache root-main and remain active while running, got %+v", hop2Run)
	}

	for _, id := range []string{"sub-hop2-idle", "sub-root-only-idle"} {
		got, _ := st.GetSession(id)
		if got.ParentConversationID != "root-main" || got.Status != model.StatusDone {
			t.Fatalf("%s should cache root-main and be marked done, got %+v", id, got)
		}
	}
}

func TestSyncSubagentParentsAndNegativeCache(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "sync.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	// Seed:
	// - already-cached: has ParentConversationID -> MUST NOT be queried
	// - already-done: status=done -> MUST NOT be queried
	// - root-1, root-2: top-level active sessions
	// - sub-run: 2-hop running subagent -> caches rootConversationId, stays active
	// - sub-idle: 1-hop idle subagent -> caches parentConversationId, marked done
	// - flaky-503: transient LS error -> must not fail caller, must not be negative-cached
	seeds := []model.SessionRecord{
		{SessionID: "already-cached", RepoRoot: "/r", Status: model.StatusImplementing, ParentConversationID: "root-1"},
		{SessionID: "already-done", RepoRoot: "/r", Status: model.StatusDone},
		{SessionID: "root-1", RepoRoot: "/r", Status: model.StatusImplementing},
		{SessionID: "root-2", RepoRoot: "/r", Status: model.StatusAnalyzing},
		{SessionID: "sub-run", RepoRoot: "/r", Status: model.StatusImplementing},
		{SessionID: "sub-idle", RepoRoot: "/r", Status: model.StatusAnalyzing},
		{SessionID: "flaky-503", RepoRoot: "/r", Status: model.StatusImplementing},
	}
	for _, s := range seeds {
		if _, err := st.UpsertSession(s); err != nil {
			t.Fatal(err)
		}
	}

	var (
		mu       sync.Mutex
		calls    = map[string]int{}
		flakyFix atomic.Bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req agGetConvRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad req", http.StatusBadRequest)
			return
		}
		mu.Lock()
		calls[req.ConversationID]++
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		switch req.ConversationID {
		case "root-1", "root-2":
			_ = json.NewEncoder(w).Encode(agGetConvResponse{
				ID:       req.ConversationID,
				Metadata: agConvMetadata{RootConversationID: req.ConversationID},
				State:    agConvState{RunState: "RUN_STATE_IDLE"},
			})
		case "sub-run":
			_ = json.NewEncoder(w).Encode(agGetConvResponse{
				ID: "sub-run",
				Metadata: agConvMetadata{
					ParentConversationID: "sub-mid",
					RootConversationID:   "root-1",
				},
				State: agConvState{RunState: "RUN_STATE_RUNNING"},
			})
		case "sub-idle":
			_ = json.NewEncoder(w).Encode(agGetConvResponse{
				ID:       "sub-idle",
				Metadata: agConvMetadata{ParentConversationID: "root-2"},
				State:    agConvState{RunState: "RUN_STATE_IDLE"},
			})
		case "flaky-503":
			if !flakyFix.Load() {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(agGetConvResponse{
				ID:       "flaky-503",
				Metadata: agConvMetadata{RootConversationID: "root-1"},
				State:    agConvState{RunState: "RUN_STATE_RUNNING"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// 1. Direct SyncSubagentParents with maxSessions=2 MUST cap LS queries to at most 2 sessions.
	updatedLimited := SyncSubagentParents(context.Background(), st, srv.URL, "tok-1", 2)
	mu.Lock()
	totalFirst := 0
	for id, n := range calls {
		totalFirst += n
		if id == "already-cached" || id == "already-done" {
			t.Errorf("SyncSubagentParents queried excluded session %q", id)
		}
	}
	mu.Unlock()
	if totalFirst != 2 {
		t.Fatalf("maxSessions=2 expected exactly 2 LS queries, got %d (updated=%d)", totalFirst, updatedLimited)
	}

	// Reset call counts and test SubagentParentSyncer with negative cache TTL.
	mu.Lock()
	calls = map[string]int{}
	mu.Unlock()

	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	syncer := NewSubagentParentSyncer(60*time.Second, func() time.Time { return now })

	// Sweep 1: caches remaining uncached subagents (sub-run, sub-idle) and negatively caches root-1, root-2.
	syncer.Sync(context.Background(), st, srv.URL, "tok-1", 16)

	subRun, _ := st.GetSession("sub-run")
	if subRun.ParentConversationID != "root-1" || subRun.Status == model.StatusDone {
		t.Fatalf("sub-run = %+v, want parent=root-1 active", subRun)
	}
	subIdle, _ := st.GetSession("sub-idle")
	if subIdle.ParentConversationID != "root-2" || subIdle.Status != model.StatusDone {
		t.Fatalf("sub-idle = %+v, want parent=root-2 done", subIdle)
	}

	mu.Lock()
	r1After1 := calls["root-1"]
	r2After1 := calls["root-2"]
	flakyAfter1 := calls["flaky-503"]
	mu.Unlock()
	if r1After1 != 1 || r2After1 != 1 || flakyAfter1 != 1 {
		t.Fatalf("sweep 1 calls: root-1=%d root-2=%d flaky-503=%d, want 1 each", r1After1, r2After1, flakyAfter1)
	}

	// Sweep 2 (10s later, within 60s TTL): root-1 and root-2 MUST NOT be re-queried!
	// flaky-503 recovers and gets cached because transient 503 was NOT negative-cached.
	now = now.Add(10 * time.Second)
	flakyFix.Store(true)
	updated2 := syncer.Sync(context.Background(), st, srv.URL, "tok-1", 16)
	if updated2 != 1 {
		t.Fatalf("sweep 2 expected updated=1 (flaky-503 recovered), got %d", updated2)
	}
	gotFlaky, _ := st.GetSession("flaky-503")
	if gotFlaky.ParentConversationID != "root-1" {
		t.Fatalf("flaky-503 parent = %q, want root-1", gotFlaky.ParentConversationID)
	}
	mu.Lock()
	if calls["root-1"] != 1 || calls["root-2"] != 1 {
		t.Fatalf("negative cache failed: root-1=%d root-2=%d, want 1 each", calls["root-1"], calls["root-2"])
	}
	mu.Unlock()

	// Sweep 3 (after 60s TTL expires): root-1 and root-2 are re-queried once.
	now = now.Add(65 * time.Second)
	syncer.Sync(context.Background(), st, srv.URL, "tok-1", 16)
	mu.Lock()
	if calls["root-1"] != 2 || calls["root-2"] != 2 {
		t.Fatalf("post-TTL sweep expected root-1=2 root-2=2, got %d and %d", calls["root-1"], calls["root-2"])
	}
	if calls["already-cached"] != 0 || calls["already-done"] != 0 {
		t.Fatalf("excluded sessions queried: already-cached=%d already-done=%d", calls["already-cached"], calls["already-done"])
	}
	mu.Unlock()
}

func TestSubagentParentSyncerNegativeCacheHardCap(t *testing.T) {
	base := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	syncer := NewSubagentParentSyncer(10*time.Minute, func() time.Time { return base })

	// 1. Insert 800 fresh (non-expired) distinct sessions within TTL.
	//    Cache size MUST NEVER exceed maxConfirmedCacheEntries (512), and oldest entries must be evicted.
	const total = 800
	for i := 0; i < total; i++ {
		now := base.Add(time.Duration(i) * time.Millisecond)
		id := fmt.Sprintf("top-%04d", i)
		syncer.recordTopLevel(id, now)

		syncer.mu.Lock()
		size := len(syncer.confirmed)
		syncer.mu.Unlock()
		if size > maxConfirmedCacheEntries {
			t.Fatalf("negative cache exceeded hard cap at i=%d: len=%d > %d", i, size, maxConfirmedCacheEntries)
		}
	}

	syncer.mu.Lock()
	finalSize := len(syncer.confirmed)
	syncer.mu.Unlock()
	if finalSize != maxConfirmedCacheEntries {
		t.Fatalf("final negative cache size = %d, want %d", finalSize, maxConfirmedCacheEntries)
	}

	checkNow := base.Add(time.Duration(total) * time.Millisecond)
	// Oldest 288 entries (0..287) must have been evicted.
	for i := 0; i < total-maxConfirmedCacheEntries; i++ {
		id := fmt.Sprintf("top-%04d", i)
		if syncer.isConfirmedTopLevel(id, checkNow) {
			t.Fatalf("expected oldest entry %s to be evicted, still cached", id)
		}
	}
	// Newest 512 entries (288..799) must remain cached.
	for i := total - maxConfirmedCacheEntries; i < total; i++ {
		id := fmt.Sprintf("top-%04d", i)
		if !syncer.isConfirmedTopLevel(id, checkNow) {
			t.Fatalf("expected recent entry %s to remain cached, was evicted", id)
		}
	}

	// 2. Expired entries are pruned before evicting fresh entries.
	syncer2 := NewSubagentParentSyncer(60*time.Second, func() time.Time { return base })
	for i := 0; i < 400; i++ {
		syncer2.recordTopLevel(fmt.Sprintf("old-%04d", i), base)
	}
	later := base.Add(90 * time.Second)
	for i := 0; i < 200; i++ {
		syncer2.recordTopLevel(fmt.Sprintf("fresh-%04d", i), later)
	}
	syncer2.mu.Lock()
	size2 := len(syncer2.confirmed)
	syncer2.mu.Unlock()
	if size2 != 200 {
		t.Fatalf("expected 400 expired entries pruned leaving 200 fresh entries, got %d", size2)
	}
	if !syncer2.isConfirmedTopLevel("fresh-0000", later) || !syncer2.isConfirmedTopLevel("fresh-0199", later) {
		t.Fatalf("expected all 200 fresh entries preserved after pruning expired entries")
	}
}
