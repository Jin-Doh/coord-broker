package bridge

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

func openBridgeTestStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "bridge.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestBridgePollOnceAuditAndPatchAndDedup(t *testing.T) {
	st := openBridgeTestStore(t)

	// Create mock ergo executable emitting JSON.
	mockErgo := filepath.Join(t.TempDir(), "mock-ergo.sh")
	script := "#!/bin/sh\necho '{\"response\":\"audit clean\",\"args\":\"'\"$*\"'\"}'\n"
	if err := os.WriteFile(mockErgo, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	const (
		authSecret = "super-secret-master-token-xyz"
		csrfSecret = "super-secret-csrf-token-abc"
	)

	var (
		mu             sync.Mutex
		patched        = map[string]patchHandoffRequest{}
		lsPrompt       string
		lsCSRF         string
		lsConnectProto string
	)

	lsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/product.v1.ConversationService/CreateConversation" {
			http.NotFound(w, r)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var req createConversationRequest
		_ = json.Unmarshal(body, &req)
		mu.Lock()
		lsPrompt = ""
		if len(req.Prompt) > 0 {
			lsPrompt = req.Prompt[0].Text
		}
		lsCSRF = r.Header.Get("x-antigravity-csrf-token")
		lsConnectProto = r.Header.Get("Connect-Protocol-Version")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"conversationId":"conv-local-42"}`))
	}))
	defer lsSrv.Close()

	fakeRepo := t.TempDir()
	auditPayload, _ := json.Marshal(map[string]any{"mode": "audit_only", "prompt": "review auth", "repo_root": fakeRepo, "files": []string{"auth.go"}})
	patchPayload, _ := json.Marshal(map[string]any{"mode": "patch_and_mr", "prompt": "fix typo in README", "repo_root": fakeRepo, "title": "Fix typo"})
	masterSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+authSecret {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/v1/acp/handoffs" {
			jobs := []model.HandoffJob{
				{
					ID:      "h-audit-1",
					Target:  "audit",
					Status:  "pending",
					Payload: json.RawMessage(auditPayload),
				},
				{
					ID:      "h-patch-1",
					Target:  "local-agy",
					Status:  "pending",
					Payload: json.RawMessage(patchPayload),
				},
				{
					ID:      "h-skip-target",
					Target:  "other-worker",
					Status:  "pending",
					Payload: json.RawMessage(`{"mode":"audit_only","prompt":"skip me"}`),
				},
				{
					ID:      "h-skip-done",
					Target:  "local-agy",
					Status:  "completed",
					Payload: json.RawMessage(`{"mode":"audit_only","prompt":"already done"}`),
				},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(jobs)
			return
		}
		if r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/v1/acp/handoffs/") {
			id := strings.TrimPrefix(r.URL.Path, "/v1/acp/handoffs/")
			body, _ := io.ReadAll(r.Body)
			var p patchHandoffRequest
			_ = json.Unmarshal(body, &p)
			mu.Lock()
			patched[id] = p
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer masterSrv.Close()

	br := New(st, Config{
		MasterURL: masterSrv.URL,
		AuthToken: authSecret,
		LSAddress: strings.TrimPrefix(lsSrv.URL, "http://"),
		CSRFToken: csrfSecret,
		ErgoBin:   mockErgo,
	})

	count, err := br.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2 processed jobs, got %d", count)
	}

	// Second poll skips already recorded IDs.
	count2, err := br.PollOnce(context.Background())
	if err != nil || count2 != 0 {
		t.Fatalf("expected 0 on second poll, got %d (err=%v)", count2, err)
	}

	// Verify audit job saved in local DB without secrets.
	auditJob, err := st.GetHandoffJob("h-audit-1")
	if err != nil {
		t.Fatal(err)
	}
	if auditJob.Status != "completed" || !strings.Contains(string(auditJob.Result), "audit clean") || !strings.Contains(string(auditJob.Result), "--fast") {
		t.Fatalf("unexpected audit job: %+v result=%s", auditJob, string(auditJob.Result))
	}

	// Verify patch_and_mr prompt & headers.
	patchJob, err := st.GetHandoffJob("h-patch-1")
	if err != nil {
		t.Fatal(err)
	}
	if patchJob.Status != "completed" || patchJob.LocalSessionID != "conv-local-42" {
		t.Fatalf("unexpected patch job: %+v", patchJob)
	}
	mu.Lock()
	defer mu.Unlock()
	if lsCSRF != csrfSecret || lsConnectProto != "1" {
		t.Fatalf("unexpected LS headers: csrf=%v connect=%q", lsCSRF == csrfSecret, lsConnectProto)
	}
	if !strings.Contains(lsPrompt, "coord_register_session") || !strings.Contains(lsPrompt, "Do NOT auto-merge") {
		t.Fatalf("patch prompt missing mandatory safety clauses: %q", lsPrompt)
	}
	if len(patched) != 2 {
		t.Fatalf("expected 2 PATCH callbacks, got %d", len(patched))
	}
	if strings.Contains(string(auditJob.Result), authSecret) || strings.Contains(string(patchJob.Result), csrfSecret) {
		t.Fatalf("secret leaked into DB results")
	}
}

func TestBridgeRedactsSecretsOnError(t *testing.T) {
	st := openBridgeTestStore(t)
	const (
		authSecret = "tok-leak-test-999"
		csrfSecret = "csrf-leak-test-888"
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "bad token "+authSecret+" and "+csrfSecret, http.StatusInternalServerError)
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL: srv.URL,
		AuthToken: authSecret,
		CSRFToken: csrfSecret,
	})
	_, err := br.PollOnce(context.Background())
	if err == nil {
		t.Fatal("expected error on 500")
	}
	if strings.Contains(err.Error(), authSecret) || strings.Contains(err.Error(), csrfSecret) {
		t.Fatalf("secret leaked in error: %v", err)
	}
	if !strings.Contains(err.Error(), "[REDACTED:AUTH_TOKEN]") || !strings.Contains(err.Error(), "[REDACTED:CSRF_TOKEN]") {
		t.Fatalf("expected redaction markers in error: %v", err)
	}
}

func TestBridgePatchFailureMarksReportFailed(t *testing.T) {
	st := openBridgeTestStore(t)

	mockErgo := filepath.Join(t.TempDir(), "mock-ergo.sh")
	script := "#!/bin/sh\necho '{\"response\":\"audit ok\"}'\n"
	if err := os.WriteFile(mockErgo, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/v1/acp/handoffs" {
			jobs := []model.HandoffJob{
				{
					ID:      "h-patch-500",
					Target:  "audit",
					Status:  "pending",
					Payload: json.RawMessage(`{"mode":"audit_only","prompt":"check patch err"}`),
				},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(jobs)
			return
		}
		if r.Method == http.MethodPatch && r.URL.Path == "/v1/acp/handoffs/h-patch-500" {
			http.Error(w, "upstream down", http.StatusInternalServerError)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL: srv.URL,
		ErgoBin:   mockErgo,
	})

	processed, err := br.PollOnce(context.Background())
	if processed != 1 || err == nil {
		t.Fatalf("expected processed=1 and non-nil error on PATCH 500, got processed=%d err=%v", processed, err)
	}

	job, getErr := st.GetHandoffJob("h-patch-500")
	if getErr != nil {
		t.Fatal(getErr)
	}
	if job.Status != "report_failed" {
		t.Fatalf("expected status report_failed, got %q", job.Status)
	}
	if !strings.Contains(string(job.Result), "audit ok") {
		t.Fatalf("expected execution result preserved on report_failed, got %s", string(job.Result))
	}
}
