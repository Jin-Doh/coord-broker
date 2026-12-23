package reconcile

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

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
