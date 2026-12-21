package reconcile

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
	if pruned != 3 || enriched != 2 {
		t.Fatalf("expected pruned=3 enriched=2, got pruned=%d enriched=%d", pruned, enriched)
	}

	active, err := st.ListActiveSessions("", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 2 {
		t.Fatalf("expected 2 active sessions, got %+v", active)
	}
	top, err := st.GetSession("top-live")
	if err != nil || top.Title != "Main Feature Work" {
		t.Fatalf("expected enriched title on top-live, got %+v err=%v", top, err)
	}
}
