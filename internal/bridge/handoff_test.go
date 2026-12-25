package bridge

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	repoDir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repoDir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	runGit("config", "user.email", "test@example.com")
	runGit("config", "user.name", "Test")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "init")
	auditPayload, _ := json.Marshal(map[string]any{"mode": "audit_only", "prompt": "review auth", "repo_root": repoDir, "files": []string{"auth.go"}})
	patchPayload, _ := json.Marshal(map[string]any{"mode": "patch_and_mr", "taint_level": "trusted_master", "prompt": "fix typo in README", "repo_root": repoDir, "title": "Fix typo"})

	// Create mock agy executable emitting repo-bound read-only JSON.
	mockAgy := filepath.Join(t.TempDir(), "mock-agy.sh")
	script := "#!/bin/sh\nif [ \"$1\" = \"server\" ]; then echo 'Status: running'; exit 0; fi\necho '{\"conversation_id\":\"conv-audit-1\",\"status\":\"SUCCESS\",\"response\":\"audit clean\",\"cwd\":\"'\"$(pwd)\"'\",\"args\":\"'\"$*\"'\"}'\n"
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	const (
		authSecret = "super-secret-master-token-xyz"
		csrfSecret = "super-secret-csrf-token-abc"
	)

	var (
		mu             sync.Mutex
		fetchQuery     string
		claimedIDs     []string
		completed      = map[string]completeHandoffRequest{}
		lsRawBody      []byte
		lsCSRF         string
		lsConnectProto string
	)

	lsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/product.v1.ConversationService/CreateConversation" {
			http.NotFound(w, r)
			return
		}
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		lsRawBody = append([]byte(nil), body...)
		lsCSRF = r.Header.Get("x-antigravity-csrf-token")
		lsConnectProto = r.Header.Get("Connect-Protocol-Version")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"conversationId":"conv-local-42"}`))
	}))
	defer lsSrv.Close()

	masterSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+authSecret {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs" {
			mu.Lock()
			fetchQuery = r.URL.RawQuery
			mu.Unlock()
			jobs := []remoteHandoffJob{
				{
					HandoffJob: model.HandoffJob{
						ID:      "h-audit-1",
						Target:  "audit",
						Status:  "pending",
						Payload: json.RawMessage(auditPayload),
					},
				},
				{
					HandoffJob: model.HandoffJob{
						ID:      "h-patch-1",
						Target:  "antigravity",
						Status:  "pending",
						Payload: json.RawMessage(patchPayload),
					},
				},
				{
					HandoffJob: model.HandoffJob{
						ID:      "h-skip-target",
						Target:  "other-worker",
						Status:  "pending",
						Payload: json.RawMessage(`{"mode":"audit_only","prompt":"skip me"}`),
					},
				},
				{
					HandoffJob: model.HandoffJob{
						ID:      "h-skip-done",
						Target:  "local-agy",
						Status:  "completed",
						Payload: json.RawMessage(`{"mode":"audit_only","prompt":"already done"}`),
					},
				},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"handoffs": jobs})
			return
		}
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v1/mem-gw/handoffs/") {
			rest := strings.TrimPrefix(r.URL.Path, "/v1/mem-gw/handoffs/")
			parts := strings.Split(rest, "/")
			if len(parts) != 2 {
				http.NotFound(w, r)
				return
			}
			id, action := parts[0], parts[1]
			switch action {
			case "claim":
				mu.Lock()
				claimedIDs = append(claimedIDs, id)
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"ok": true,
					"handoff": map[string]any{
						"id":            id,
						"fencing_token": 7,
					},
				})
				return
			case "complete":
				body, _ := io.ReadAll(r.Body)
				var req completeHandoffRequest
				_ = json.Unmarshal(body, &req)
				mu.Lock()
				completed[id] = req
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
				return
			case "heartbeat":
				w.WriteHeader(http.StatusOK)
				return
			}
		}
		http.NotFound(w, r)
	}))
	defer masterSrv.Close()

	br := New(st, Config{
		MasterURL: masterSrv.URL,
		AuthToken: authSecret,
		LSAddress: strings.TrimPrefix(lsSrv.URL, "http://"),
		CSRFToken: csrfSecret,
		AgyBin:    mockAgy,
	})
	t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

	count, err := br.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if execErr := br.WaitExec(); execErr != nil {
		t.Fatalf("WaitExec: %v", execErr)
	}
	if count != 2 {
		t.Fatalf("expected 2 processed jobs, got %d", count)
	}

	// Second poll skips already recorded IDs.
	count2, err := br.PollOnce(context.Background())
	if err != nil || count2 != 0 {
		t.Fatalf("expected 0 on second poll, got %d (err=%v)", count2, err)
	}
	if execErr := br.WaitExec(); execErr != nil {
		t.Fatalf("WaitExec poll2: %v", execErr)
	}

	// Verify audit job saved in local DB without secrets.
	auditJob, err := st.GetHandoffJob("h-audit-1")
	if err != nil {
		t.Fatal(err)
	}
	if auditJob.Status != "completed" || !strings.Contains(string(auditJob.Result), "audit clean") || !strings.Contains(string(auditJob.Result), "--mode plan") || strings.Contains(string(auditJob.Result), "--fast") {
		t.Fatalf("unexpected audit job: %+v result=%s", auditJob, string(auditJob.Result))
	}

	// Verify patch_and_mr stays dispatched locally (B09: no premature complete on LS dispatch)
	// and preserves prompt, headers, and strict prompt:[{"text":...}] wire shape.
	patchJob, err := st.GetHandoffJob("h-patch-1")
	if err != nil {
		t.Fatal(err)
	}
	if patchJob.Status != "dispatched" || patchJob.LocalSessionID != "conv-local-42" {
		t.Fatalf("unexpected patch job: %+v", patchJob)
	}
	var patchDisp dispatchResultPayload
	if err := json.Unmarshal(patchJob.Result, &patchDisp); err == nil && patchDisp.WorktreePath != "" {
		t.Cleanup(func() {
			_ = exec.Command("git", "-C", repoDir, "worktree", "remove", "--force", patchDisp.WorktreePath).Run()
			_ = os.RemoveAll(patchDisp.WorktreePath)
		})
		if berr := verifyWorktreePatchBranchWithPrefix(context.Background(), patchDisp.WorktreePath, defaultPatchBranchPrefix); berr != nil {
			t.Fatalf("expected LS isolated worktree verified on coord-auto/* branch, got %v", berr)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if fetchQuery != "status=pending&limit=20" {
		t.Fatalf("unexpected fetch query: %q", fetchQuery)
	}
	if len(claimedIDs) != 2 {
		t.Fatalf("expected 2 CAS claims, got %v", claimedIDs)
	}
	if lsCSRF != csrfSecret || lsConnectProto != "1" {
		t.Fatalf("unexpected LS headers: csrf=%v connect=%q", lsCSRF == csrfSecret, lsConnectProto)
	}

	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(lsRawBody, &rawMap); err != nil {
		t.Fatalf("unmarshal raw LS body: %v", err)
	}
	var blocks []map[string]string
	if err := json.Unmarshal(rawMap["prompt"], &blocks); err != nil || len(blocks) != 1 || blocks[0]["text"] == "" {
		t.Fatalf("CreateConversation prompt must be [{\"text\":...}], got %s", string(rawMap["prompt"]))
	}
	lsPrompt := blocks[0]["text"]
	for _, required := range []string{
		"COORD_SWARM_BOT=1",
		"COORD_ROLE=maker",
		"coord_register_session",
		"Tier-0",
		"evals/golden_replay/**",
		"Do NOT auto-merge",
		"do NOT auto-deploy",
		"fencing_token=7",
		`handoff_id="h-patch-1"`,
		"complete_handoff",
		"AGENTS.md",
		".gitlab-ci.yml",
		".github/workflows/",
		"db/migrations/",
		"quality-ratchet.json",
	} {
		if !strings.Contains(lsPrompt, required) {
			t.Fatalf("patch prompt missing mandatory safety clause %q: %q", required, lsPrompt)
		}
	}
	if len(completed) != 1 {
		t.Fatalf("expected 1 complete callback (audit_only; LS patch_and_mr stays sent), got %d: %+v", len(completed), completed)
	}
	if req := completed["h-audit-1"]; req.FencingToken != 7 || req.Status != "completed" || req.Summary == "" {
		t.Fatalf("unexpected complete callback for h-audit-1: %+v", req)
	}
	if strings.Contains(string(auditJob.Result), authSecret) || strings.Contains(string(patchJob.Result), csrfSecret) {
		t.Fatalf("secret leaked into DB results")
	}
}

func TestBridgeClaim409SkipsCleanly(t *testing.T) {
	st := openBridgeTestStore(t)
	var completeCalled atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{HandoffJob: model.HandoffJob{ID: "h-race", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"audit_only","prompt":"hi"}`)}},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/mem-gw/handoffs/h-race/claim":
			http.Error(w, "already claimed", http.StatusConflict)
		case strings.HasSuffix(r.URL.Path, "/complete"):
			completeCalled.Store(true)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	mockAgy := filepath.Join(t.TempDir(), "mock-agy.sh")
	if err := os.WriteFile(mockAgy, []byte("#!/bin/sh\nif [ \"$1\" = \"server\" ]; then echo 'Status: running'; exit 0; fi\necho '{\"status\":\"SUCCESS\",\"response\":\"audit ok\"}'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	br := New(st, Config{MasterURL: srv.URL, AgyBin: mockAgy})
	n, err := br.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("expected clean skip on claim 409, got err=%v", err)
	}
	if n != 0 || completeCalled.Load() {
		t.Fatalf("expected processed=0 and no complete call, got n=%d complete=%v", n, completeCalled.Load())
	}
	if _, getErr := st.GetHandoffJob("h-race"); getErr == nil {
		t.Fatalf("expected skipped 409 job not persisted in local DB")
	}
}

func TestBridgeHeartbeat409RevokesAndCancels(t *testing.T) {
	st := openBridgeTestStore(t)

	// Slow script that waits 5s unless cancelled by ctx.
	slowAgy := filepath.Join(t.TempDir(), "slow-agy.sh")
	if err := os.WriteFile(slowAgy, []byte("#!/bin/sh\nif [ \"$1\" = \"server\" ]; then echo 'Status: running'; exit 0; fi\nsleep 5\necho '{\"status\":\"SUCCESS\",\"response\":\"audit ok\"}'\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	var (
		hbCount        atomic.Int32
		hbFencingToken atomic.Int64
		completeCalled atomic.Bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{HandoffJob: model.HandoffJob{ID: "h-hb-revoke", Target: "audit", Status: "pending", Payload: json.RawMessage(`{"mode":"audit_only","prompt":"slow"}`)}},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/mem-gw/handoffs/h-hb-revoke/claim":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "handoff": map[string]any{"fencing_token": 42}})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/mem-gw/handoffs/h-hb-revoke/heartbeat":
			var req heartbeatHandoffRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			hbFencingToken.Store(req.FencingToken)
			hbCount.Add(1)
			http.Error(w, "stale fencing token", http.StatusConflict)
		case strings.HasSuffix(r.URL.Path, "/complete"):
			completeCalled.Store(true)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL:         srv.URL,
		AgyBin:            slowAgy,
		HeartbeatInterval: 25 * time.Millisecond,
	})

	start := time.Now()
	_, err := br.PollOnce(context.Background())
	if err == nil {
		err = br.WaitExec()
	}
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("expected clean revocation without error, got %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("expected heartbeat 409 to cancel subprocess quickly, took %s", elapsed)
	}
	if hbCount.Load() < 1 || hbFencingToken.Load() != 42 {
		t.Fatalf("unexpected heartbeat state: count=%d token=%d", hbCount.Load(), hbFencingToken.Load())
	}
	if completeCalled.Load() {
		t.Fatalf("revoked handoff MUST NOT call /complete")
	}
	job, getErr := st.GetHandoffJob("h-hb-revoke")
	if getErr != nil {
		t.Fatal(getErr)
	}
	if job.Status != "revoked" {
		t.Fatalf("expected local job status revoked, got %q", job.Status)
	}
}

func TestBridgeComplete409MarksRevokedWithoutRetry(t *testing.T) {
	st := openBridgeTestStore(t)
	mockAgy := filepath.Join(t.TempDir(), "mock-agy.sh")
	if err := os.WriteFile(mockAgy, []byte("#!/bin/sh\nif [ \"$1\" = \"server\" ]; then echo 'Status: running'; exit 0; fi\necho '{\"status\":\"SUCCESS\",\"response\":\"audit findings clean\"}'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	var completeHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{HandoffJob: model.HandoffJob{ID: "h-comp-409", Target: "audit", Status: "pending", Payload: json.RawMessage(`{"mode":"audit_only","prompt":"done"}`)}},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/mem-gw/handoffs/h-comp-409/claim":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 9})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/mem-gw/handoffs/h-comp-409/complete":
			completeHits.Add(1)
			http.Error(w, "fencing token expired", http.StatusConflict)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{MasterURL: srv.URL, AgyBin: mockAgy})
	if _, err := br.PollOnce(context.Background()); err != nil {
		t.Fatalf("expected no error on complete 409, got %v", err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("expected no async error on complete 409, got %v", err)
	}
	if completeHits.Load() != 1 {
		t.Fatalf("expected single complete attempt (no retry), got %d", completeHits.Load())
	}
	job, err := st.GetHandoffJob("h-comp-409")
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != "revoked" {
		t.Fatalf("expected status revoked, got %q", job.Status)
	}
}

func TestBridgeTaintLevelFailClosedForPatchAndMR(t *testing.T) {
	st := openBridgeTestStore(t)
	var (
		lsMu       sync.Mutex
		lsPrompts  []string
		lsCalls    atomic.Int32
	)
	lsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		lsMu.Lock()
		lsPrompts = append(lsPrompts, string(body))
		lsMu.Unlock()
		lsCalls.Add(1)
		_, _ = w.Write([]byte(`{"conversationId":"conv-ext-patch"}`))
	}))
	defer lsSrv.Close()

	var (
		mu       sync.Mutex
		statuses = map[string]completeHandoffRequest{}
	)
	jobs := []remoteHandoffJob{
		{HandoffJob: model.HandoffJob{ID: "t-empty", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"patch_and_mr","prompt":"no taint"}`)}},
		{HandoffJob: model.HandoffJob{ID: "t-unknown", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"patch_and_mr","taint_level":"rogue_taint","prompt":"unknown taint"}`)}},
		{
			TaintLevel: "untrusted_external",
			HandoffJob: model.HandoffJob{ID: "t-downgrade", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"patch_and_mr","taint_level":"trusted_master","prompt":"spoof"}`)},
		},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{"handoffs": jobs})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 1})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/mem-gw/handoffs/"), "/complete")
			var req completeHandoffRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			statuses[id] = req
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL:           srv.URL,
		LSAddress:           strings.TrimPrefix(lsSrv.URL, "http://"),
		MinDispatchInterval: time.Nanosecond,
	})
	t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })
	if _, err := br.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("WaitExec: %v", err)
	}
	// Empty and unknown taint labels must still fail closed.
	for _, id := range []string{"t-empty", "t-unknown"} {
		local, err := st.GetHandoffJob(id)
		if err != nil {
			t.Fatalf("missing local record for %s: %v", id, err)
		}
		if local.Status != "failed" || !strings.Contains(string(local.Result), "taint_level") {
			t.Fatalf("expected failed taint rejection for %s, got %+v result=%s", id, local, string(local.Result))
		}
		mu.Lock()
		req := statuses[id]
		mu.Unlock()
		if req.Status != "failed" || !strings.Contains(req.Summary, "taint_level") {
			t.Fatalf("expected server complete=failed taint rejection for %s, got %+v", id, req)
		}
	}
	// Known external taint (including attempted payload downgrade) is allowed under Single-Last-Line
	// physical boundaries, and MUST preserve the unlaundered untrusted_external badge in prompt + Result.
	if lsCalls.Load() != 1 {
		t.Fatalf("expected 1 LS CreateConversation for t-downgrade, got %d", lsCalls.Load())
	}
	localExt, err := st.GetHandoffJob("t-downgrade")
	if err != nil || localExt.Status != "dispatched" {
		t.Fatalf("expected t-downgrade dispatched under Single-Last-Line, got %+v err=%v", localExt, err)
	}
	if !strings.Contains(string(localExt.Result), "[external-taint: taint=untrusted_external]") {
		t.Fatalf("expected unlaundered external taint badge in Result, got %s", string(localExt.Result))
	}
	lsMu.Lock()
	gotPrompt := strings.Join(lsPrompts, "\n")
	lsMu.Unlock()
	if !strings.Contains(gotPrompt, "[external-taint: taint=untrusted_external]") || !strings.Contains(gotPrompt, "coord-auto/") {
		t.Fatalf("expected LS prompt to include unlaundered external taint badge and coord-auto/ boundary, got %s", gotPrompt)
	}
}

func TestScrubbedEnvAllowlistAndBotRole(t *testing.T) {
	base := []string{
		"PATH=/usr/bin:/bin",
		"HOME=/home/worker",
		"GOPATH=/home/worker/go",
		"TMPDIR=/tmp",
		"AWS_SECRET_ACCESS_KEY=aws-secret",
		"OPENAI_API_KEY=sk-openai",
		"ANTHROPIC_API_KEY=sk-ant",
		"GEMINI_API_KEY=gemini-secret",
		"HUB_API_TOKEN=hub-secret",
		"BRIDGE_GW_TOKEN=bridge-gw-secret",
		"INTERNAL_API_TOKEN=internal-secret",
		"MASTER_ENCRYPTION_KEY=master-key-secret",
		"DATABASE_URL=postgres://user:pass@localhost/db",
		"GITHUB_TOKEN=ghp_secret",
		"VAULT_TOKEN=secret-vault",
		"SSH_AUTH_SOCK=/tmp/agent.sock",
		"ANTIGRAVITY_GITLAB_TOKEN=glpat-secret",
		"GITLAB_PRIVATE_TOKEN=glpat-priv",
		"CLOUD_CLI_KEY=cloud-secret",
		"CLOUD_TENANCY=tenant-id-xyz",
		"COORD_SWARM_BOT=0",
		"COORD_ROLE=admin",
		"UNKNOWN_CUSTOM_SECRET=drop-me",
	}
	got := scrubbedEnv(base)
	envMap := make(map[string]string, len(got))
	for _, kv := range got {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			t.Fatalf("malformed env entry %q", kv)
		}
		envMap[k] = v
	}
	forbidden := []string{
		"AWS_SECRET_ACCESS_KEY",
		"OPENAI_API_KEY",
		"ANTHROPIC_API_KEY",
		"GEMINI_API_KEY",
		"HUB_API_TOKEN",
		"BRIDGE_GW_TOKEN",
		"INTERNAL_API_TOKEN",
		"MASTER_ENCRYPTION_KEY",
		"DATABASE_URL",
		"GITHUB_TOKEN",
		"VAULT_TOKEN",
		"SSH_AUTH_SOCK",
		"ANTIGRAVITY_GITLAB_TOKEN",
		"GITLAB_PRIVATE_TOKEN",
		"CLOUD_CLI_KEY",
		"CLOUD_TENANCY",
		"UNKNOWN_CUSTOM_SECRET",
	}
	for _, k := range forbidden {
		if _, exists := envMap[k]; exists {
			t.Fatalf("expected %s dropped by strict allowlist in scrubbedEnv", k)
		}
	}
	if envMap["PATH"] != "/usr/bin:/bin" || envMap["HOME"] != "/home/worker" || envMap["GOPATH"] != "/home/worker/go" || envMap["TMPDIR"] != "/tmp" {
		t.Fatalf("expected allowlisted env vars kept, got %v", envMap)
	}
	if envMap["COORD_SWARM_BOT"] != "1" || envMap["COORD_ROLE"] != "maker" {
		t.Fatalf("expected COORD_SWARM_BOT=1 and COORD_ROLE=maker, got bot=%q role=%q", envMap["COORD_SWARM_BOT"], envMap["COORD_ROLE"])
	}
}

func TestBridgeCoreSpecPayloadCompatibility(t *testing.T) {
	st := openBridgeTestStore(t)

	// Record args received by mock ergo per invocation to avoid concurrent overwrite races.
	argsDir := filepath.Join(t.TempDir(), "ergo-args")
	if err := os.MkdirAll(argsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	mockAgy := filepath.Join(t.TempDir(), "mock-agy.sh")
	script := "#!/bin/sh\nif [ \"$1\" = \"server\" ]; then echo 'Status: running'; exit 0; fi\nprintf '%s' \"$*\" > '" + argsDir + "/'\"$$\"'.txt'\necho '{\"status\":\"SUCCESS\",\"response\":\"core spec audited\"}'\n"
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	var (
		mu        sync.Mutex
		completed = map[string]completeHandoffRequest{}
		lsCalls   atomic.Int32
	)
	lsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lsCalls.Add(1)
		_, _ = w.Write([]byte(`{"conversationId":"should-not-spawn"}`))
	}))
	defer lsSrv.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			jobs := []remoteHandoffJob{
				{
					TaintLevel: "trusted_master",
					HandoffJob: model.HandoffJob{
						ID:     "h-core-dev-1",
						Target: "antigravity",
						Status: "pending",
						Payload: json.RawMessage(`{
							"role_tier": "neon",
							"spec": "Investigate flaky heartbeat test",
							"trigger": "ci_failure",
							"tried_failed": "Retried once, still races",
							"raw_evidence": "WARNING: DATA RACE at handoff.go:472"
						}`),
					},
				},
				{
					TaintLevel: "untrusted_external",
					HandoffJob: model.HandoffJob{
						ID:     "h-core-cs-1",
						Target: "antigravity",
						Status: "pending",
						Payload: json.RawMessage(`{
							"role_tier": "neon",
							"spec": "Customer reported upload timeout",
							"trigger": "customer_feedback_handoff",
							"tried_failed": "Initial triage done",
							"raw_evidence": {"id":"fb-99","msg":"504 on large file"},
							"feedback_id": "fb-99"
						}`),
					},
				},
				{
					TaintLevel: "unknown_external_taint",
					HandoffJob: model.HandoffJob{
						ID:     "h-core-patch-blocked",
						Target: "antigravity",
						Status: "pending",
						Payload: json.RawMessage(`{
							"mode": "patch_and_mr",
							"role_tier": "neon",
							"spec": "Should be rejected by unknown taint check",
							"trigger": "customer_feedback_handoff"
						}`),
					},
				},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"handoffs": jobs})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 5})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/mem-gw/handoffs/"), "/complete")
			var req completeHandoffRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			completed[id] = req
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL: srv.URL,
		LSAddress: strings.TrimPrefix(lsSrv.URL, "http://"),
		AgyBin:    mockAgy,
	})
	processed, err := br.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if execErr := br.WaitExec(); execErr != nil {
		t.Fatalf("WaitExec: %v", execErr)
	}
	if processed != 3 {
		t.Fatalf("expected 3 processed jobs, got %d", processed)
	}
	if lsCalls.Load() != 0 {
		t.Fatalf("expected no auto-promotion to patch_and_mr and taint block, got %d LS calls", lsCalls.Load())
	}

	devJob, err := st.GetHandoffJob("h-core-dev-1")
	if err != nil || devJob.Status != "completed" {
		t.Fatalf("expected h-core-dev-1 completed via audit_only, got %+v err=%v", devJob, err)
	}
	csJob, err := st.GetHandoffJob("h-core-cs-1")
	if err != nil || csJob.Status != "completed" {
		t.Fatalf("expected h-core-cs-1 completed via audit_only, got %+v err=%v", csJob, err)
	}
	entries, err := os.ReadDir(argsDir)
	if err != nil {
		t.Fatal(err)
	}
	var allArgs strings.Builder
	for _, e := range entries {
		b, rerr := os.ReadFile(filepath.Join(argsDir, e.Name()))
		if rerr != nil {
			t.Fatal(rerr)
		}
		allArgs.Write(b)
		allArgs.WriteByte('\n')
	}
	combinedArgs := allArgs.String()
	for _, want := range []string{"Customer reported upload timeout", "customer_feedback_handoff", "Initial triage done", `"id":"fb-99"`, "fb-99"} {
		if !strings.Contains(combinedArgs, want) {
			t.Fatalf("expected derived prompt args to contain %q, got %q", want, combinedArgs)
		}
	}

	blockedJob, err := st.GetHandoffJob("h-core-patch-blocked")
	if err != nil || blockedJob.Status != "failed" || !strings.Contains(string(blockedJob.Result), "taint_level") {
		t.Fatalf("expected explicit patch_and_mr with customer_user taint rejected, got %+v err=%v", blockedJob, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if completed["h-core-dev-1"].Status != "completed" || completed["h-core-cs-1"].Status != "completed" || completed["h-core-patch-blocked"].Status != "failed" {
		t.Fatalf("unexpected complete callbacks: %+v", completed)
	}
}

func TestBridgeForkBombHardCaps(t *testing.T) {
	st := openBridgeTestStore(t)

	var (
		clockMu sync.Mutex
		now     = time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advanceClock := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}
	var lsCalls atomic.Int32
	lsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lsCalls.Add(1)
		_, _ = w.Write([]byte(`{"conversationId":"conv-cap"}`))
	}))
	defer lsSrv.Close()

	var (
		mu       sync.Mutex
		jobs     []remoteHandoffJob
		complete = map[string]completeHandoffRequest{}
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			mu.Lock()
			cp := append([]remoteHandoffJob(nil), jobs...)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"handoffs": cp})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 1})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/mem-gw/handoffs/"), "/complete")
			var req completeHandoffRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			complete[id] = req
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL: srv.URL,
		LSAddress: strings.TrimPrefix(lsSrv.URL, "http://"),
		Now:       nowFn,
	})
	t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

	// 1. spawn_depth > 1 rejected.
	mu.Lock()
	jobs = []remoteHandoffJob{
		{HandoffJob: model.HandoffJob{ID: "fb-depth", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"patch_and_mr","taint_level":"trusted_master","spawn_depth":2,"prompt":"too deep"}`)}},
	}
	mu.Unlock()
	if _, err := br.PollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatal(err)
	}
	if lsCalls.Load() != 0 {
		t.Fatalf("expected spawn_depth=2 rejected without spawning LS")
	}
	if j, _ := st.GetHandoffJob("fb-depth"); j.Status != "failed" || !strings.Contains(string(j.Result), "spawn_depth") {
		t.Fatalf("unexpected fb-depth status: %+v %s", j, string(j.Result))
	}

	// 2. minDispatchInterval=30s allows first patch_and_mr and defers second within 10s, plus idempotency_key dedup.
	// Advance clock past fb-depth's dispatch timestamp so fb-ok-1 is eligible.
	advanceClock(31 * time.Second)
	mu.Lock()
	jobs = []remoteHandoffJob{
		{HandoffJob: model.HandoffJob{ID: "fb-ok-1", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"patch_and_mr","taint_level":"trusted_master","idempotency_key":"idem-1","ticket_id":"T-100","prompt":"first"}`)}},
		{HandoffJob: model.HandoffJob{ID: "fb-idem-dup", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"patch_and_mr","taint_level":"trusted_master","idempotency_key":"idem-1","prompt":"dup"}`)}},
		{HandoffJob: model.HandoffJob{ID: "fb-rate-2", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"patch_and_mr","taint_level":"trusted_master","ticket_id":"T-100","prompt":"second"}`)}},
	}
	mu.Unlock()
	if _, err := br.PollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatal(err)
	}
	if lsCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 spawn due to idem+rate caps, got %d", lsCalls.Load())
	}

	// 3. Advance clock past minDispatchInterval -> fb-rate-2 is attempted, rejected by maxAutoSummonsPerTicket=1 for T-100.
	advanceClock(31 * time.Second)
	if _, err := br.PollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatal(err)
	}
	if lsCalls.Load() != 1 {
		t.Fatalf("expected T-100 ticket summon cap to prevent second spawn, got %d", lsCalls.Load())
	}
	if j, _ := st.GetHandoffJob("fb-rate-2"); j.Status != "failed" || !strings.Contains(string(j.Result), "maxAutoSummonsPerTicket") {
		t.Fatalf("expected fb-rate-2 rejected by ticket cap, got %+v %s", j, string(j.Result))
	}

	// 4. Concurrency cap checks.
	if !br.tryReserveSlot(true) || !br.tryReserveSlot(true) || br.tryReserveSlot(true) {
		t.Fatalf("expected maxWorktrees=2 enforced")
	}
	br.releaseSlot(true)
	if !br.tryReserveSlot(false) || !br.tryReserveSlot(false) || br.tryReserveSlot(false) {
		t.Fatalf("expected maxConcurrentLegions=3 enforced")
	}
	br.releaseSlot(false)
	br.releaseSlot(false)
	br.releaseSlot(true)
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

func TestBridgeCompleteFailureMarksReportFailed(t *testing.T) {
	st := openBridgeTestStore(t)

	mockAgy := filepath.Join(t.TempDir(), "mock-agy.sh")
	script := "#!/bin/sh\nif [ \"$1\" = \"server\" ]; then echo 'Status: running'; exit 0; fi\necho '{\"status\":\"SUCCESS\",\"response\":\"audit ok\"}'\n"
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			jobs := []remoteHandoffJob{
				{
					HandoffJob: model.HandoffJob{
						ID:      "h-complete-500",
						Target:  "audit",
						Status:  "pending",
						Payload: json.RawMessage(`{"mode":"audit_only","prompt":"check complete err"}`),
					},
				},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"handoffs": jobs})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/mem-gw/handoffs/h-complete-500/claim":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 3})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/mem-gw/handoffs/h-complete-500/complete":
			http.Error(w, "upstream down", http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL: srv.URL,
		AgyBin:    mockAgy,
	})

	processed, pollErr := br.PollOnce(context.Background())
	execErr := br.WaitExec()
	if processed != 1 || (pollErr == nil && execErr == nil) {
		t.Fatalf("expected processed=1 and non-nil error on complete 500, got processed=%d pollErr=%v execErr=%v", processed, pollErr, execErr)
	}

	job, getErr := st.GetHandoffJob("h-complete-500")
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

func TestBridgeCensorReviewTrustedMasterDispatchesBreaker(t *testing.T) {
	st := openBridgeTestStore(t)

	const (
		authSecret = "censor-auth-secret"
		csrfSecret = "censor-csrf-secret"
	)

	var (
		mu             sync.Mutex
		lsRawBody      []byte
		lsCSRF         string
		lsConnectProto string
		completeCalled atomic.Bool
	)
	lsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/product.v1.ConversationService/CreateConversation" {
			http.NotFound(w, r)
			return
		}
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		lsRawBody = append([]byte(nil), body...)
		lsCSRF = r.Header.Get("x-antigravity-csrf-token")
		lsConnectProto = r.Header.Get("Connect-Protocol-Version")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"conversationId":"conv-breaker-99"}`))
	}))
	defer lsSrv.Close()

	fakeRepo := t.TempDir()
	censorPayload, _ := json.Marshal(map[string]any{
		"mode":      "censor_review",
		"spec":      "Audit tenant RLS changes",
		"repo_root": fakeRepo,
		"files":     []string{"core/internal/store/rls.go"},
		"title":     "Censor: RLS audit",
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			jobs := []remoteHandoffJob{
				{
					TaintLevel: "trusted_master",
					HandoffJob: model.HandoffJob{
						ID:      "h-censor-1",
						Target:  "antigravity",
						Status:  "pending",
						Payload: json.RawMessage(censorPayload),
					},
				},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"handoffs": jobs})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/mem-gw/handoffs/h-censor-1/claim":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 17})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			completeCalled.Store(true)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL: srv.URL,
		AuthToken: authSecret,
		LSAddress: strings.TrimPrefix(lsSrv.URL, "http://"),
		CSRFToken: csrfSecret,
	})
	t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

	processed, err := br.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if execErr := br.WaitExec(); execErr != nil {
		t.Fatalf("WaitExec: %v", execErr)
	}
	if processed != 1 {
		t.Fatalf("expected 1 processed censor_review job, got %d", processed)
	}
	if completeCalled.Load() {
		t.Fatalf("censor_review MUST NOT call /complete on dispatch; Breaker reports verdict via the remote handoff completion API/tool")
	}

	// Second poll skips dispatched job locally so Breaker is not re-spawned.
	processed2, err := br.PollOnce(context.Background())
	if err != nil || processed2 != 0 {
		t.Fatalf("expected 0 on second poll, got %d (err=%v)", processed2, err)
	}

	job, err := st.GetHandoffJob("h-censor-1")
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != "dispatched" || job.LocalSessionID != "conv-breaker-99" {
		t.Fatalf("unexpected censor_review local job: %+v", job)
	}

	mu.Lock()
	defer mu.Unlock()
	if lsCSRF != csrfSecret || lsConnectProto != "1" {
		t.Fatalf("unexpected LS headers: csrfMatch=%v connect=%q", lsCSRF == csrfSecret, lsConnectProto)
	}

	var req createConversationRequest
	if err := json.Unmarshal(lsRawBody, &req); err != nil {
		t.Fatalf("unmarshal LS body: %v", err)
	}
	if len(req.Prompt) != 1 || req.Prompt[0].Text == "" {
		t.Fatalf("expected single prompt block, got %+v", req.Prompt)
	}
	prompt := req.Prompt[0].Text
	for _, want := range []string{
		"mode=censor_review",
		"COORD_SWARM_BOT=1",
		"COORD_ROLE=breaker",
		"READ-ONLY",
		"ZERO file edits",
		"ZERO git commits",
		"AGENTS.md",
		"Zero-Debt",
		"FORCE RLS",
		"SSRF",
		"Taint",
		"dir-file-cap=25",
		"PASS or FAIL",
		"remote handoff completion API/tool",
		`handoff_id="h-censor-1"`,
		"fencing_token=17",
		"Audit tenant RLS changes",
	} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("censor_review prompt missing %q: %q", want, prompt)
		}
	}
	foundBreakerTag := false
	for _, tag := range req.Tags {
		if tag == "coord:role:breaker" {
			foundBreakerTag = true
		}
	}
	if !foundBreakerTag {
		t.Fatalf("expected coord:role:breaker tag, got %v", req.Tags)
	}
}

func TestBridgeCensorReviewTaintFailClosed(t *testing.T) {
	st := openBridgeTestStore(t)
	var lsCalls atomic.Int32
	lsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lsCalls.Add(1)
		_, _ = w.Write([]byte(`{"conversationId":"should-not-spawn"}`))
	}))
	defer lsSrv.Close()

	var (
		mu       sync.Mutex
		statuses = map[string]completeHandoffRequest{}
	)
	jobs := []remoteHandoffJob{
		{HandoffJob: model.HandoffJob{ID: "c-empty", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"censor_review","prompt":"no taint"}`)}},
		{HandoffJob: model.HandoffJob{ID: "c-customer", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"censor_review","taint_level":"customer_user","prompt":"cust"}`)}},
		{HandoffJob: model.HandoffJob{ID: "c-untrusted", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"censor_review","taint_level":"untrusted_external","prompt":"ext"}`)}},
		{
			TaintLevel: "untrusted_external",
			HandoffJob: model.HandoffJob{ID: "c-downgrade", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"censor_review","taint_level":"trusted_master","prompt":"spoof"}`)},
		},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{"handoffs": jobs})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 1})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/mem-gw/handoffs/"), "/complete")
			var req completeHandoffRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			statuses[id] = req
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL: srv.URL,
		LSAddress: strings.TrimPrefix(lsSrv.URL, "http://"),
	})
	if _, err := br.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if lsCalls.Load() != 0 {
		t.Fatalf("LS CreateConversation MUST NOT be called for untrusted/empty taint, got %d calls", lsCalls.Load())
	}
	for _, j := range jobs {
		local, err := st.GetHandoffJob(j.ID)
		if err != nil {
			t.Fatalf("missing local record for %s: %v", j.ID, err)
		}
		if local.Status != "failed" || !strings.Contains(string(local.Result), "taint_level") {
			t.Fatalf("expected failed taint rejection for %s, got %+v result=%s", j.ID, local, string(local.Result))
		}
		mu.Lock()
		req := statuses[j.ID]
		mu.Unlock()
		if req.Status != "failed" || !strings.Contains(req.Summary, "taint_level") {
			t.Fatalf("expected server complete=failed taint rejection for %s, got %+v", j.ID, req)
		}
	}
}

func TestBridgeCensorReviewMissingLSAddressRetriesCleanly(t *testing.T) {
	st := openBridgeTestStore(t)

	var (
		claimCalled    atomic.Bool
		completeCalled atomic.Bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{
						TaintLevel: "trusted_master",
						HandoffJob: model.HandoffJob{
							ID:      "h-censor-no-ls",
							Target:  "antigravity",
							Status:  "pending",
							Payload: json.RawMessage(`{"mode":"censor_review","idempotency_key":"idem-censor-1","spec":"Review PR"}`),
						},
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			claimCalled.Store(true)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 2})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			completeCalled.Store(true)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL: srv.URL,
		LSAddress: "",
	})
	processed, err := br.PollOnce(context.Background())
	if err == nil || !strings.Contains(err.Error(), "LSAddress") {
		t.Fatalf("expected retryable LSAddress error, got processed=%d err=%v", processed, err)
	}
	if processed != 0 {
		t.Fatalf("expected processed=0 when LSAddress empty, got %d", processed)
	}
	if claimCalled.Load() {
		t.Fatalf("expected no claim when LSAddress empty so lease is preserved")
	}
	if completeCalled.Load() {
		t.Fatalf("expected handoff NOT permanently failed when LSAddress empty")
	}
	if _, getErr := st.GetHandoffJob("h-censor-no-ls"); getErr == nil {
		t.Fatalf("expected retryable censor_review job not persisted locally")
	}

	// Direct processJob invocation also returns retryable error (reportFailed=true) without persisting.
	directJob := remoteHandoffJob{
		TaintLevel: "trusted_master",
		HandoffJob: model.HandoffJob{
			ID:     "h-censor-direct",
			Target: "antigravity",
			Status: "pending",
		},
	}
	directPayload := handoffPayload{Mode: "censor_review", Spec: "Review PR"}
	normalizeHandoffPayload(&directPayload)
	if directPayload.Mode != "censor_review" {
		t.Fatalf("expected normalizeHandoffPayload to preserve censor_review, got %q", directPayload.Mode)
	}
	reportFailed, revoked, directErr := br.processJob(context.Background(), srv.URL, directJob, directPayload, 5)
	if !reportFailed || revoked || directErr == nil || !strings.Contains(directErr.Error(), "LSAddress") {
		t.Fatalf("expected reportFailed=true retryable LSAddress error, got reportFailed=%v revoked=%v err=%v", reportFailed, revoked, directErr)
	}
	if _, getErr := st.GetHandoffJob("h-censor-direct"); getErr == nil {
		t.Fatalf("expected direct retryable censor_review job not persisted locally")
	}
}

func TestNormalizeHandoffPayloadPreservesCensorReview(t *testing.T) {
	p := handoffPayload{
		Mode: "censor_review",
		Spec: "Check SSRF defenses",
	}
	normalizeHandoffPayload(&p)
	if p.Mode != "censor_review" {
		t.Fatalf("expected mode censor_review preserved, got %q", p.Mode)
	}
	if !strings.Contains(p.Prompt, "Check SSRF defenses") {
		t.Fatalf("expected prompt derived from spec, got %q", p.Prompt)
	}
}

func TestBridgeRequeuedDispatchedWithIdempotencyKey(t *testing.T) {
	st := openBridgeTestStore(t)

	var (
		mu          sync.Mutex
		curToken    int64 = 6
		lsCalls     atomic.Int32
		claimTokens atomic.Int64
	)
	lsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lsCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"conversationId":"conv-requeue-1"}`))
	}))
	defer lsSrv.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			mu.Lock()
			tok := curToken
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{
						TaintLevel:     "trusted_master",
						FencingToken:   tok,
						IdempotencyKey: "auto-pain:llm_timeout:2026-12-22",
						HandoffJob: model.HandoffJob{
							ID:      "h-requeue-idem-1",
							Target:  "antigravity",
							Status:  "pending",
							Payload: json.RawMessage(`{"mode":"censor_review","spec":"Audit pain event","idempotency_key":"auto-pain:llm_timeout:2026-12-22"}`),
						},
					},
				},
			})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/claim"):
			mu.Lock()
			tok := curToken
			mu.Unlock()
			claimTokens.Store(tok)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": tok})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL: srv.URL,
		LSAddress: strings.TrimPrefix(lsSrv.URL, "http://"),
	})
	t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

	if _, err := br.PollOnce(context.Background()); err != nil {
		t.Fatalf("poll1 failed: %v", err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("poll1 WaitExec failed: %v", err)
	}
	if lsCalls.Load() != 1 {
		t.Fatalf("poll1 expected lsCalls=1, got %d", lsCalls.Load())
	}

	// Same fencing token must stay skipped.
	if _, err := br.PollOnce(context.Background()); err != nil {
		t.Fatalf("poll2 failed: %v", err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("poll2 WaitExec failed: %v", err)
	}
	if lsCalls.Load() != 1 {
		t.Fatalf("poll2 expected lsCalls=1 (same token), got %d", lsCalls.Load())
	}

	// Requeued with bumped fencing token must re-dispatch even with identical idempotency_key.
	mu.Lock()
	curToken = 7
	mu.Unlock()
	if _, err := br.PollOnce(context.Background()); err != nil {
		t.Fatalf("poll3 failed: %v", err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("poll3 WaitExec failed: %v", err)
	}
	if lsCalls.Load() != 2 || claimTokens.Load() != 7 {
		t.Fatalf("poll3 expected lsCalls=2 claimToken=7, got ls=%d tok=%d", lsCalls.Load(), claimTokens.Load())
	}
}

func TestBridgeCensorReviewHeadlessAgySuccessAndEnvIsolation(t *testing.T) {
	st := openBridgeTestStore(t)

	const (
		authSecret = "headless-auth-secret-111"
		csrfSecret = "headless-csrf-secret-222"
	)

	// Inject secrets into process env to prove scrubbedEnvWithRole drops them.
	t.Setenv("BRIDGE_GW_TOKEN", "leaked-bridge-gw")
	t.Setenv("COORD_BRIDGE_TOKEN", "leaked-bridge-tok")
	t.Setenv("AUTH_TOKEN", "leaked-auth-tok")
	t.Setenv("CSRF_TOKEN", "leaked-csrf-tok")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "leaked-aws")
	t.Setenv("SSH_AUTH_SOCK", "/tmp/leaked-agent.sock")
	t.Setenv("VAULT_TOKEN", "leaked-vault")
	t.Setenv("COORD_SWARM_BOT", "0")
	t.Setenv("COORD_ROLE", "admin")

	tmpDir := t.TempDir()
	argsFile := filepath.Join(tmpDir, "agy-args.bin")
	envFile := filepath.Join(tmpDir, "agy-env.txt")
	mockAgy := filepath.Join(tmpDir, "mock-agy.sh")
	script := "#!/bin/sh\n" +
		"printf '%s\\0' \"$@\" > '" + argsFile + "'\n" +
		"env > '" + envFile + "'\n" +
		"printf '{\"result\":\"PASS: clean review token=%s\"}\\n' '" + authSecret + "'\n"
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	var (
		mu             sync.Mutex
		claimCalled    int
		completed      = map[string]completeHandoffRequest{}
		heartbeatCount atomic.Int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{
						TaintLevel: "trusted_master",
						HandoffJob: model.HandoffJob{
							ID:     "h-headless-ok",
							Target: "antigravity",
							Status: "pending",
							Payload: json.RawMessage(`{
								"mode": "censor_review",
								"spec": "Audit SSRF guards",
								"files": ["core/internal/browser/ssrf.go"]
							}`),
						},
					},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/mem-gw/handoffs/h-headless-ok/claim":
			mu.Lock()
			claimCalled++
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 23})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/mem-gw/handoffs/h-headless-ok/heartbeat":
			heartbeatCount.Add(1)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/mem-gw/handoffs/h-headless-ok/complete":
			var req completeHandoffRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			completed["h-headless-ok"] = req
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL: srv.URL,
		AuthToken: authSecret,
		CSRFToken: csrfSecret,
		LSAddress: "",
		AgyBin:    mockAgy,
	})

	processed, err := br.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if execErr := br.WaitExec(); execErr != nil {
		t.Fatalf("WaitExec: %v", execErr)
	}
	if processed != 1 {
		t.Fatalf("expected processed=1, got %d", processed)
	}

	// Verify exact argv passed to agy.
	rawArgs, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("read argsFile: %v", err)
	}
	argParts := strings.Split(strings.TrimSuffix(string(rawArgs), "\x00"), "\x00")
	if len(argParts) != 9 {
		t.Fatalf("expected exactly 9 argv entries, got %d: %#v", len(argParts), argParts)
	}
	if argParts[0] != "-p" ||
		argParts[2] != "--output-format" || argParts[3] != "json" ||
		argParts[4] != "--mode" || argParts[5] != "plan" ||
		argParts[6] != "--sandbox" ||
		argParts[7] != "--print-timeout" || argParts[8] != "10m" {
		t.Fatalf("unexpected agy argv: %#v", argParts)
	}
	prompt := argParts[1]
	if !strings.HasPrefix(prompt, "[coord-broker handoff id=h-headless-ok ") {
		t.Fatalf("prompt must start with safe bracket header, got %q", prompt)
	}
	for _, want := range []string{"COORD_SWARM_BOT=1", "COORD_ROLE=breaker", "STRICT READ-ONLY", "Audit SSRF guards", "core/internal/browser/ssrf.go"} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("headless prompt missing %q: %q", want, prompt)
		}
	}

	// Verify strict allowlist env and breaker role.
	rawEnv, err := os.ReadFile(envFile)
	if err != nil {
		t.Fatalf("read envFile: %v", err)
	}
	envMap := map[string]string{}
	for _, line := range strings.Split(string(rawEnv), "\n") {
		if k, v, ok := strings.Cut(line, "="); ok {
			envMap[k] = v
		}
	}
	if envMap["COORD_SWARM_BOT"] != "1" || envMap["COORD_ROLE"] != "breaker" {
		t.Fatalf("expected COORD_SWARM_BOT=1 and COORD_ROLE=breaker, got bot=%q role=%q", envMap["COORD_SWARM_BOT"], envMap["COORD_ROLE"])
	}
	for _, forbidden := range []string{"BRIDGE_GW_TOKEN", "COORD_BRIDGE_TOKEN", "AUTH_TOKEN", "CSRF_TOKEN", "AWS_SECRET_ACCESS_KEY", "SSH_AUTH_SOCK", "VAULT_TOKEN"} {
		if _, exists := envMap[forbidden]; exists {
			t.Fatalf("forbidden env var %s leaked to headless agy", forbidden)
		}
	}

	// Verify fenced /complete callback and secret redaction.
	mu.Lock()
	req := completed["h-headless-ok"]
	claims := claimCalled
	mu.Unlock()
	if claims != 1 {
		t.Fatalf("expected 1 claim call, got %d", claims)
	}
	if req.Status != "completed" || req.FencingToken != 23 {
		t.Fatalf("unexpected complete callback: %+v", req)
	}
	if strings.Contains(req.Summary, authSecret) || !strings.Contains(req.Summary, "[REDACTED:AUTH_TOKEN]") {
		t.Fatalf("expected redacted auth secret in summary, got %q", req.Summary)
	}
	if !strings.Contains(req.Summary, "PASS: clean review") {
		t.Fatalf("expected extracted JSON result in summary, got %q", req.Summary)
	}

	local, err := st.GetHandoffJob("h-headless-ok")
	if err != nil {
		t.Fatal(err)
	}
	if local.Status != "completed" || strings.Contains(string(local.Result), authSecret) {
		t.Fatalf("unexpected local job: %+v result=%s", local, string(local.Result))
	}
	// Heartbeat loop default interval is 30s; fast exit should not send spurious heartbeats.
	if heartbeatCount.Load() != 0 {
		t.Fatalf("expected 0 heartbeats on instant exit with 30s default interval, got %d", heartbeatCount.Load())
	}
}

func TestBridgeCensorReviewHeadlessAgyFailureRedactsAndFences(t *testing.T) {
	st := openBridgeTestStore(t)

	const authSecret = "fail-secret-999"
	mockAgy := filepath.Join(t.TempDir(), "mock-agy-fail.sh")
	script := "#!/bin/sh\necho 'boom token=" + authSecret + "' >&2\nexit 1\n"
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	var (
		mu  sync.Mutex
		req completeHandoffRequest
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{
						TaintLevel: "trusted_master",
						HandoffJob: model.HandoffJob{
							ID:      "h-headless-fail",
							Target:  "antigravity",
							Status:  "pending",
							Payload: json.RawMessage(`{"mode":"censor_review","spec":"Check diff"}`),
						},
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 31})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			mu.Lock()
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL: srv.URL,
		AuthToken: authSecret,
		LSAddress: "",
		AgyBin:    mockAgy,
	})
	if n, err := br.PollOnce(context.Background()); err != nil || n != 1 {
		t.Fatalf("expected processed=1 err=nil, got n=%d err=%v", n, err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("WaitExec: %v", err)
	}

	mu.Lock()
	got := req
	mu.Unlock()
	if got.Status != "failed" || got.FencingToken != 31 {
		t.Fatalf("expected failed complete with fencing_token=31, got %+v", got)
	}
	if strings.Contains(got.Summary, authSecret) || !strings.Contains(got.Summary, "[REDACTED:AUTH_TOKEN]") {
		t.Fatalf("expected redacted stderr in failed summary, got %q", got.Summary)
	}
	local, err := st.GetHandoffJob("h-headless-fail")
	if err != nil {
		t.Fatal(err)
	}
	if local.Status != "failed" {
		t.Fatalf("expected local status failed, got %q", local.Status)
	}
}

func TestBridgeCensorReviewHeadlessAgyHeartbeat409Revokes(t *testing.T) {
	st := openBridgeTestStore(t)

	slowAgy := filepath.Join(t.TempDir(), "slow-agy.sh")
	if err := os.WriteFile(slowAgy, []byte("#!/bin/sh\nsleep 5\necho '{\"result\":\"should-not-finish\"}'\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	var (
		hbCount        atomic.Int32
		hbFencingToken atomic.Int64
		completeCalled atomic.Bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{
						TaintLevel: "trusted_master",
						HandoffJob: model.HandoffJob{
							ID:      "h-headless-hb-revoke",
							Target:  "antigravity",
							Status:  "pending",
							Payload: json.RawMessage(`{"mode":"censor_review","spec":"Slow review"}`),
						},
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 77})
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			var req heartbeatHandoffRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			hbFencingToken.Store(req.FencingToken)
			if hbCount.Add(1) == 1 {
				w.WriteHeader(http.StatusOK)
				return
			}
			http.Error(w, "lease revoked", http.StatusConflict)
		case strings.HasSuffix(r.URL.Path, "/complete"):
			completeCalled.Store(true)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL:         srv.URL,
		LSAddress:         "",
		AgyBin:            slowAgy,
		HeartbeatInterval: 25 * time.Millisecond,
	})

	start := time.Now()
	_, err := br.PollOnce(context.Background())
	if err == nil {
		err = br.WaitExec()
	}
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("expected clean revocation without error, got %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("expected 409 heartbeat revocation to cancel agy quickly, took %s", elapsed)
	}
	if hbCount.Load() < 2 || hbFencingToken.Load() != 77 {
		t.Fatalf("unexpected heartbeat state: count=%d token=%d", hbCount.Load(), hbFencingToken.Load())
	}
	if completeCalled.Load() {
		t.Fatalf("revoked headless censor_review MUST NOT call /complete")
	}
	job, err := st.GetHandoffJob("h-headless-hb-revoke")
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != "revoked" {
		t.Fatalf("expected local job status revoked, got %q", job.Status)
	}
}

func TestBridgeCensorReviewHeadlessAgyUntrustedTaintNeverClaimsOrRuns(t *testing.T) {
	st := openBridgeTestStore(t)

	marker := filepath.Join(t.TempDir(), "agy-ran")
	mockAgy := filepath.Join(t.TempDir(), "mock-agy.sh")
	if err := os.WriteFile(mockAgy, []byte("#!/bin/sh\necho ran >> '"+marker+"'\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	var (
		claimCalls    atomic.Int32
		completeCalls atomic.Int32
	)
	jobs := []remoteHandoffJob{
		{HandoffJob: model.HandoffJob{ID: "hu-empty", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"censor_review","spec":"no taint"}`)}},
		{HandoffJob: model.HandoffJob{ID: "hu-customer", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"censor_review","taint_level":"customer_user","spec":"cust"}`)}},
		{HandoffJob: model.HandoffJob{ID: "hu-untrusted", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"censor_review","taint_level":"untrusted_external","spec":"ext"}`)}},
		{
			TaintLevel: "untrusted_external",
			HandoffJob: model.HandoffJob{ID: "hu-downgrade", Target: "antigravity", Status: "pending", Payload: json.RawMessage(`{"mode":"censor_review","taint_level":"trusted_master","spec":"spoof"}`)},
		},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{"handoffs": jobs})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			claimCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 1})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			completeCalls.Add(1)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL: srv.URL,
		LSAddress: "",
		AgyBin:    mockAgy,
	})
	if _, err := br.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("WaitExec: %v", err)
	}
	// B08: permanent validation failure reports failed to Master (claim -> complete failed)
	// regardless of LSAddress, while STILL NEVER invoking headless agy.
	if claimCalls.Load() != int32(len(jobs)) || completeCalls.Load() != int32(len(jobs)) {
		t.Fatalf("untrusted taint MUST claim and complete(failed) remotely, got claims=%d completes=%d", claimCalls.Load(), completeCalls.Load())
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("mock agy MUST NOT be invoked for untrusted taint")
	}
	for _, j := range jobs {
		local, err := st.GetHandoffJob(j.ID)
		if err != nil {
			t.Fatalf("expected local rejection record for %s: %v", j.ID, err)
		}
		if local.Status != "failed" || !strings.Contains(string(local.Result), "taint_level") {
			t.Fatalf("unexpected local status for %s: %+v result=%s", j.ID, local, string(local.Result))
		}
	}
}

func TestBridgePatchAndMRFailClosedWithoutLSAddressEvenWithAgyBin(t *testing.T) {
	st := openBridgeTestStore(t)

	marker := filepath.Join(t.TempDir(), "agy-ran")
	mockAgy := filepath.Join(t.TempDir(), "mock-agy.sh")
	if err := os.WriteFile(mockAgy, []byte("#!/bin/sh\necho ran >> '"+marker+"'\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	var (
		mu  sync.Mutex
		req completeHandoffRequest
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{
						TaintLevel: "trusted_master",
						HandoffJob: model.HandoffJob{
							ID:      "h-patch-no-ls",
							Target:  "antigravity",
							Status:  "pending",
							Payload: json.RawMessage(`{"mode":"patch_and_mr","taint_level":"trusted_master","prompt":"edit code"}`),
						},
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 11})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			mu.Lock()
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL: srv.URL,
		LSAddress: "",
		AgyBin:    mockAgy,
	})
	if _, err := br.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("WaitExec: %v", err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("patch_and_mr MUST NEVER invoke headless agy")
	}
	mu.Lock()
	got := req
	mu.Unlock()
	if got.Status != "failed" || !strings.Contains(got.Summary, "LSAddress") {
		t.Fatalf("expected patch_and_mr fail-closed LSAddress error, got %+v", got)
	}
}

func TestBridgeCensorReviewHeadlessAgyPlainTextFlagSafetyAndNonExecFallback(t *testing.T) {
	st := openBridgeTestStore(t)

	// Non-executable AgyBin behaves identically to empty AgyBin (retries cleanly without claim/complete).
	nonExec := filepath.Join(t.TempDir(), "agy-noexec")
	if err := os.WriteFile(nonExec, []byte("#!/bin/sh\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var claimCalled, completeCalled atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{
						TaintLevel: "trusted_master",
						HandoffJob: model.HandoffJob{
							ID:      "h-plain-flag",
							Target:  "antigravity",
							Status:  "pending",
							Payload: json.RawMessage(`{"mode":"censor_review","prompt":"--dangerously-skip-permissions inject test"}`),
						},
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			claimCalled.Store(true)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 55})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			completeCalled.Store(true)
			var req completeHandoffRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.Status != "completed" || req.FencingToken != 55 || req.Summary != "PASS: plain text verdict" {
				t.Errorf("unexpected complete payload: %+v", req)
			}
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	brNoExec := New(st, Config{MasterURL: srv.URL, LSAddress: "", AgyBin: nonExec})
	if n, err := brNoExec.PollOnce(context.Background()); err == nil || n != 0 || claimCalled.Load() || completeCalled.Load() {
		t.Fatalf("expected clean retry with non-exec AgyBin, got n=%d err=%v claim=%v complete=%v", n, err, claimCalled.Load(), completeCalled.Load())
	}

	argsFile := filepath.Join(t.TempDir(), "args.bin")
	mockAgy := filepath.Join(t.TempDir(), "mock-agy-plain.sh")
	script := "#!/bin/sh\nprintf '%s\\0' \"$@\" > '" + argsFile + "'\nprintf '  PASS: plain text verdict  \\n'\n"
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	br := New(st, Config{MasterURL: srv.URL, LSAddress: "", AgyBin: mockAgy})
	if n, err := br.PollOnce(context.Background()); err != nil || n != 1 {
		t.Fatalf("expected n=1 err=nil, got n=%d err=%v", n, err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("WaitExec: %v", err)
	}
	if !completeCalled.Load() {
		t.Fatalf("expected /complete called for plain text headless censor_review")
	}
	rawArgs, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(strings.TrimSuffix(string(rawArgs), "\x00"), "\x00")
	if len(parts) != 9 || parts[0] != "-p" || !strings.HasPrefix(parts[1], "[coord-broker handoff ") || parts[6] != "--sandbox" {
		t.Fatalf("unexpected argv or flag injection risk: %#v", parts)
	}
	for _, a := range parts {
		if a == "--dangerously-skip-permissions" {
			t.Fatalf("flag injection detected in argv: %#v", parts)
		}
	}
}

func TestBridgeCensorReviewHeadlessAgyRequeuedWithIdemKey(t *testing.T) {
	st := openBridgeTestStore(t)

	// Pre-seed a previously dispatched censor_review job with token 6 and an idempotency key.
	if err := st.UpsertHandoffJob(model.HandoffJob{
		ID:      "h-headless-requeue",
		Target:  "antigravity",
		Status:  "dispatched",
		Payload: json.RawMessage(`{"mode":"censor_review","spec":"Audit pain event","idempotency_key":"auto-pain:headless:1"}`),
		Result:  json.RawMessage(`{"mode":"censor_review","fencing_token":6}`),
	}); err != nil {
		t.Fatal(err)
	}

	mockAgy := filepath.Join(t.TempDir(), "mock-agy-rq.sh")
	if err := os.WriteFile(mockAgy, []byte("#!/bin/sh\nprintf '{\"response\":\"PASS: requeued\"}\\n'\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	var (
		mu       sync.Mutex
		compReq  completeHandoffRequest
		curToken int64 = 7
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{
						TaintLevel:     "trusted_master",
						FencingToken:   curToken,
						IdempotencyKey: "auto-pain:headless:1",
						HandoffJob: model.HandoffJob{
							ID:      "h-headless-requeue",
							Target:  "antigravity",
							Status:  "pending",
							Payload: json.RawMessage(`{"mode":"censor_review","spec":"Audit pain event","idempotency_key":"auto-pain:headless:1"}`),
						},
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": curToken})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			mu.Lock()
			_ = json.NewDecoder(r.Body).Decode(&compReq)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{MasterURL: srv.URL, LSAddress: "", AgyBin: mockAgy})
	if n, err := br.PollOnce(context.Background()); err != nil || n != 1 {
		t.Fatalf("expected requeued job processed via headless agy, got n=%d err=%v", n, err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("WaitExec: %v", err)
	}
	mu.Lock()
	got := compReq
	mu.Unlock()
	if got.Status != "completed" || got.FencingToken != 7 || got.Summary != "PASS: requeued" {
		t.Fatalf("unexpected requeue complete callback: %+v", got)
	}
}

func TestExtractAgySummaryAndDefaultAgyBin(t *testing.T) {
	if got := extractAgySummary(`{"result":"r","response":"resp","text":"txt"}`); got != "r" {
		t.Fatalf("expected result precedence, got %q", got)
	}
	if got := extractAgySummary(`{"response":"resp","text":"txt"}`); got != "resp" {
		t.Fatalf("expected response fallback, got %q", got)
	}
	if got := extractAgySummary(`{"text":"txt"}`); got != "txt" {
		t.Fatalf("expected text fallback, got %q", got)
	}
	if got := extractAgySummary(`{"other":1}`); got != `{"other":1}` {
		t.Fatalf("expected raw JSON fallback, got %q", got)
	}
	if got := extractAgySummary("  plain  "); got != "plain" {
		t.Fatalf("expected trimmed plain text, got %q", got)
	}

	t.Setenv("COORD_AGY_BIN", "/custom/bin/agy")
	if got := DefaultAgyBin(); got != "/custom/bin/agy" {
		t.Fatalf("expected COORD_AGY_BIN override, got %q", got)
	}
}

func TestTruncateSummaryUTF8KoreanAndDefaultAgyBinHomeDir(t *testing.T) {
	// 4500 Korean runes (13,500 UTF-8 bytes) must truncate cleanly at 4000 runes with zero U+FFFD.
	longKR := strings.Repeat("가나다라마", 900)
	got := truncateSummary("  " + longKR + "  ")
	if len([]rune(got)) != maxSummaryRunes {
		t.Fatalf("expected %d runes, got %d", maxSummaryRunes, len([]rune(got)))
	}
	if strings.ContainsRune(got, '\uFFFD') {
		t.Fatalf("truncateSummary corrupted UTF-8 with replacement rune")
	}
	if got != string([]rune(longKR)[:maxSummaryRunes]) {
		t.Fatalf("truncateSummary rune slice mismatch")
	}
	// JSON marshal must round-trip cleanly with no invalid UTF-8 replacement.
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal truncated summary: %v", err)
	}
	if strings.Contains(string(encoded), `\ufffd`) {
		t.Fatalf("JSON-encoded summary contains \\ufffd")
	}

	// Short multi-byte string stays unchanged.
	shortKR := "검수 통과: 보안 이슈 없음"
	if gotShort := truncateSummary(" " + shortKR + " "); gotShort != shortKR {
		t.Fatalf("expected %q, got %q", shortKR, gotShort)
	}

	// defaultAgyBinPath uses os.UserHomeDir() (HOME override) rather than a hardcoded user path.
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	wantPath := filepath.Join(fakeHome, ".local", "bin", "agy")
	if gotPath := defaultAgyBinPath(); gotPath != wantPath {
		t.Fatalf("defaultAgyBinPath() = %q, want %q", gotPath, wantPath)
	}
	t.Setenv("COORD_AGY_BIN", "")
	if gotBin := DefaultAgyBin(); gotBin != "" {
		t.Fatalf("expected empty DefaultAgyBin when ~/.local/bin/agy missing, got %q", gotBin)
	}
	if err := os.MkdirAll(filepath.Dir(wantPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(wantPath, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if gotBin := DefaultAgyBin(); gotBin != wantPath {
		t.Fatalf("DefaultAgyBin() = %q, want %q", gotBin, wantPath)
	}
}

func TestValidateModeTaintAuditOnlyFailClosed(t *testing.T) {
	// Known taint values (and empty) pass for audit_only.
	for _, allowed := range []string{"", "trusted_master", "trusted_operator", "trusted_internal", "customer_user", "untrusted_external"} {
		if err := validateModeTaint("h-audit-ok", "audit_only", allowed); err != nil {
			t.Fatalf("expected audit_only with taint=%q allowed, got %v", allowed, err)
		}
	}
	// Unknown or malformed taint values MUST fail closed for audit_only.
	for _, bad := range []string{"unknown_taint", "rogue", "admin", "trusted_master;drop", "../evil"} {
		if err := validateModeTaint("h-audit-bad", "audit_only", bad); err == nil {
			t.Fatalf("expected audit_only with malformed/unknown taint=%q rejected fail-closed", bad)
		}
	}
	// Unknown mode must also fail closed.
	if err := validateModeTaint("h-bad-mode", "arbitrary_mode", "trusted_master"); err == nil {
		t.Fatal("expected unsupported mode rejected fail-closed")
	}

	// End-to-end PollOnce check: audit_only with unknown taint fails closed without invoking agy.
	st := openBridgeTestStore(t)
	marker := filepath.Join(t.TempDir(), "agy-ran-on-bad-taint")
	mockAgy := filepath.Join(t.TempDir(), "mock-agy.sh")
	if err := os.WriteFile(mockAgy, []byte("#!/bin/sh\ntouch '"+marker+"'\necho '{\"status\":\"SUCCESS\",\"response\":\"bad\"}'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	var (
		mu       sync.Mutex
		compReq  completeHandoffRequest
		gotComp  bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{
						TaintLevel: "malformed_taint_xyz",
						HandoffJob: model.HandoffJob{
							ID:      "h-audit-bad-taint-e2e",
							Target:  "audit",
							Status:  "pending",
							Payload: json.RawMessage(`{"mode":"audit_only","prompt":"should fail taint"}`),
						},
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 4})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			mu.Lock()
			_ = json.NewDecoder(r.Body).Decode(&compReq)
			gotComp = true
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{MasterURL: srv.URL, AgyBin: mockAgy})
	if _, err := br.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("WaitExec: %v", err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatal("agy MUST NOT run for audit_only with unknown taint")
	}
	mu.Lock()
	defer mu.Unlock()
	if !gotComp || compReq.Status != "failed" || !strings.Contains(compReq.Summary, "taint_level") {
		t.Fatalf("expected failed complete callback for bad audit_only taint, got called=%v req=%+v", gotComp, compReq)
	}
}

func TestRunPatchAndMRWithBadgeVerifiesIsolatedWorktreeAndBranchPrefix(t *testing.T) {
	repoDir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repoDir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	runGit("config", "user.email", "test@example.com")
	runGit("config", "user.name", "Test")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "init")

	var (
		mu       sync.Mutex
		lsPrompt string
	)
	lsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req createConversationRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		if len(req.Prompt) > 0 {
			lsPrompt = req.Prompt[0].Text
		}
		mu.Unlock()
		_, _ = w.Write([]byte(`{"conversationId":"conv-ls-wt-1"}`))
	}))
	defer lsSrv.Close()

	br := New(nil, Config{LSAddress: strings.TrimPrefix(lsSrv.URL, "http://")})

	// 1. Invalid BranchPrefix fails closed before creating worktree or calling LS.
	if _, _, err := br.runPatchAndMRWithBadge(context.Background(), model.HandoffJob{ID: "h-ls-bad-prefix", Target: "antigravity"}, handoffPayload{
		Mode:         "patch_and_mr",
		Prompt:       "fix",
		RepoRoot:     repoDir,
		BranchPrefix: "../evil/",
	}, 1, ""); err == nil {
		t.Fatal("expected invalid BranchPrefix to fail closed on LS patch path")
	}

	// 2. Custom BranchPrefix creates isolated worktree checked out on custom-auto/* and verifies it.
	localID, resJSON, err := br.runPatchAndMRWithBadge(context.Background(), model.HandoffJob{ID: "h-ls-good-wt", Target: "antigravity"}, handoffPayload{
		Mode:         "patch_and_mr",
		Prompt:       "fix bug",
		RepoRoot:     repoDir,
		BranchPrefix: "custom-auto/",
	}, 2, "")
	if err != nil || localID != "conv-ls-wt-1" {
		t.Fatalf("runPatchAndMRWithBadge failed: id=%q err=%v", localID, err)
	}
	var disp dispatchResultPayload
	if err := json.Unmarshal(resJSON, &disp); err != nil {
		t.Fatalf("unmarshal dispatchResultPayload: %v", err)
	}
	if disp.WorktreePath == "" {
		t.Fatal("expected isolated WorktreePath populated on LS dispatch result")
	}
	t.Cleanup(func() {
		_ = exec.Command("git", "-C", repoDir, "worktree", "remove", "--force", disp.WorktreePath).Run()
		_ = os.RemoveAll(disp.WorktreePath)
	})
	if err := verifyWorktreePatchBranchWithPrefix(context.Background(), disp.WorktreePath, "custom-auto/"); err != nil {
		t.Fatalf("expected LS isolated worktree verified on custom-auto/* branch, got %v", err)
	}
	mu.Lock()
	gotPrompt := lsPrompt
	mu.Unlock()
	if !strings.Contains(gotPrompt, "custom-auto/") || !strings.Contains(gotPrompt, disp.WorktreePath) {
		t.Fatalf("expected LS prompt to contain custom-auto/ and isolated worktree path, got:\n%s", gotPrompt)
	}
}
