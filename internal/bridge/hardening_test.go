package bridge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

func TestBridgeAsyncWorkerPoolRunsConcurrently(t *testing.T) {
	st := openBridgeTestStore(t)

	// Script sleeps 250ms before completing. Two jobs running concurrently must finish well under 450ms.
	slowAgy := filepath.Join(t.TempDir(), "slow-agy.sh")
	if err := os.WriteFile(slowAgy, []byte("#!/bin/sh\nif [ \"$1\" = \"server\" ]; then echo 'Status: running'; exit 0; fi\nsleep 0.25\necho '{\"status\":\"SUCCESS\",\"response\":\"audit ok\"}'\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	var completedCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{HandoffJob: model.HandoffJob{ID: "async-1", Target: "audit", Status: "pending", Payload: json.RawMessage(`{"mode":"audit_only","prompt":"p1"}`)}},
					{HandoffJob: model.HandoffJob{ID: "async-2", Target: "audit", Status: "pending", Payload: json.RawMessage(`{"mode":"audit_only","prompt":"p2"}`)}},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 1})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			completedCount.Add(1)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{MasterURL: srv.URL, AgyBin: slowAgy})
	t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

	start := time.Now()
	n, err := br.PollOnce(context.Background())
	pollDur := time.Since(start)
	if err != nil || n != 2 {
		t.Fatalf("PollOnce got n=%d err=%v", n, err)
	}
	// PollOnce must return promptly without blocking on the 250ms subprocesses.
	if pollDur > 200*time.Millisecond {
		t.Fatalf("PollOnce blocked synchronously for %s", pollDur)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("WaitExec: %v", err)
	}
	totalDur := time.Since(start)
	if completedCount.Load() != 2 {
		t.Fatalf("expected 2 completed jobs, got %d", completedCount.Load())
	}
	if totalDur > 600*time.Millisecond {
		t.Fatalf("expected concurrent execution, took %s", totalDur)
	}
}

func TestBridgePreClaimAtomicReservationRollbackOnClaimError(t *testing.T) {
	st := openBridgeTestStore(t)
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

	lsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"conversationId":"conv-ok-after-rollback"}`))
	}))
	defer lsSrv.Close()

	var (
		mu             sync.Mutex
		failFirstClaim = true
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{
						TaintLevel: "trusted_master",
						HandoffJob: model.HandoffJob{
							ID:      "rb-1",
							Target:  "antigravity",
							Status:  "pending",
							Payload: json.RawMessage(`{"mode":"patch_and_mr","taint_level":"trusted_master","idempotency_key":"idem-rb","prompt":"first"}`),
						},
					},
					{
						TaintLevel: "trusted_master",
						HandoffJob: model.HandoffJob{
							ID:      "rb-2",
							Target:  "antigravity",
							Status:  "pending",
							Payload: json.RawMessage(`{"mode":"patch_and_mr","taint_level":"trusted_master","idempotency_key":"idem-rb","prompt":"second"}`),
						},
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/rb-1/claim"):
			mu.Lock()
			fail := failFirstClaim
			failFirstClaim = false
			mu.Unlock()
			if fail {
				http.Error(w, "conflict", http.StatusConflict)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 2})
		case strings.HasSuffix(r.URL.Path, "/rb-2/claim"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 3})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL:       srv.URL,
		LSAddress:       strings.TrimPrefix(lsSrv.URL, "http://"),
		MaxLSDispatches: 1,
		Now:             func() time.Time { return now },
	})
	t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

	// rb-1 hits 409 on /claim -> inflight, activeLSDispatches, lastDispatch, and activeIdemKeys MUST all roll back
	// so rb-2 (in the exact same PollOnce at the exact same clock tick with the exact same idemKey and MaxLSDispatches=1!) succeeds.
	n, err := br.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("WaitExec: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected rb-2 processed after rb-1 claim 409 rollback, got n=%d", n)
	}
	if _, err := st.GetHandoffJob("rb-1"); err == nil {
		t.Fatalf("rb-1 must not be persisted after 409 claim")
	}
	j2, err := st.GetHandoffJob("rb-2")
	if err != nil || j2.Status != "dispatched" {
		t.Fatalf("expected rb-2 dispatched after rollback, got %+v err=%v", j2, err)
	}
}

func TestBridgeRequeueReacceptanceAllEligibleStatuses(t *testing.T) {
	st := openBridgeTestStore(t)

	mockAgy := filepath.Join(t.TempDir(), "mock-agy.sh")
	if err := os.WriteFile(mockAgy, []byte("#!/bin/sh\nif [ \"$1\" = \"server\" ]; then echo 'Status: running'; exit 0; fi\necho '{\"status\":\"SUCCESS\",\"response\":\"requeue audit ok\"}'\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	// Pre-seed all 4 re-acceptable statuses + 2 terminal statuses that must remain skipped.
	seeds := []struct {
		id         string
		status     string
		prevToken  int64
		newToken   int64
		wantReexec bool
	}{
		{"rq-running", "running", 3, 4, true},
		{"rq-revoked", "revoked", 3, 4, true},
		{"rq-report-failed", "report_failed", 3, 4, true},
		{"rq-dispatched", "dispatched", 3, 4, true},
		{"rq-same-token", "revoked", 5, 5, false},
		{"rq-completed", "completed", 3, 4, false},
		{"rq-failed", "failed", 3, 4, false},
	}
	remoteJobs := make([]remoteHandoffJob, 0, len(seeds))
	for _, s := range seeds {
		if err := st.UpsertHandoffJob(model.HandoffJob{
			ID:      s.id,
			Target:  "audit",
			Status:  s.status,
			Payload: json.RawMessage(`{"mode":"audit_only","prompt":"requeue check"}`),
			Result:  mustMarshalJSON(runningResultPayload{FencingToken: s.prevToken}),
		}); err != nil {
			t.Fatal(err)
		}
		remoteJobs = append(remoteJobs, remoteHandoffJob{
			FencingToken: s.newToken,
			HandoffJob: model.HandoffJob{
				ID:      s.id,
				Target:  "audit",
				Status:  "pending",
				Payload: json.RawMessage(`{"mode":"audit_only","prompt":"requeue check"}`),
			},
		})
	}

	var (
		mu      sync.Mutex
		claimed = map[string]bool{}
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{"handoffs": remoteJobs})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/mem-gw/handoffs/"), "/claim")
			mu.Lock()
			claimed[id] = true
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 4})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{MasterURL: srv.URL, AgyBin: mockAgy, MaxLegions: 5})
	t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

	n, err := br.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("WaitExec: %v", err)
	}
	if n != 4 {
		t.Fatalf("expected 4 requeued jobs accepted, got %d (claimed=%v)", n, claimed)
	}
	for _, s := range seeds {
		if claimed[s.id] != s.wantReexec {
			t.Errorf("job %s (status=%s prev=%d new=%d): claimed=%v want=%v", s.id, s.status, s.prevToken, s.newToken, claimed[s.id], s.wantReexec)
		}
	}
}

func TestBridgeActiveOnlyIdemKeysAllowsSameDayRetryAfterTerminalFinish(t *testing.T) {
	st := openBridgeTestStore(t)
	mockAgy := filepath.Join(t.TempDir(), "mock-agy.sh")
	if err := os.WriteFile(mockAgy, []byte("#!/bin/sh\nif [ \"$1\" = \"server\" ]; then echo 'Status: running'; exit 0; fi\necho '{\"status\":\"SUCCESS\",\"response\":\"requeue audit ok\"}'\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	var (
		mu   sync.Mutex
		jobs []remoteHandoffJob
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
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{MasterURL: srv.URL, AgyBin: mockAgy})
	t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

	// Poll 1: job-a and job-b share the same idemKey in one batch -> job-b deduplicated while job-a is active.
	mu.Lock()
	jobs = []remoteHandoffJob{
		{HandoffJob: model.HandoffJob{ID: "idem-a", Target: "audit", Status: "pending", Payload: json.RawMessage(`{"mode":"audit_only","idempotency_key":"dev:same-day","prompt":"run 1"}`)}},
		{HandoffJob: model.HandoffJob{ID: "idem-b", Target: "audit", Status: "pending", Payload: json.RawMessage(`{"mode":"audit_only","idempotency_key":"dev:same-day","prompt":"dup while active"}`)}},
	}
	mu.Unlock()
	n1, err := br.PollOnce(context.Background())
	if err != nil || n1 != 1 {
		t.Fatalf("poll1 expected n=1 err=nil, got n=%d err=%v", n1, err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("poll1 WaitExec: %v", err)
	}

	// Poll 2: job-a is now completed (terminal) -> activeIdemKeys cleared -> same-day retry job-c MUST run!
	mu.Lock()
	jobs = []remoteHandoffJob{
		{HandoffJob: model.HandoffJob{ID: "idem-c", Target: "audit", Status: "pending", Payload: json.RawMessage(`{"mode":"audit_only","idempotency_key":"dev:same-day","prompt":"same-day retry"}`)}},
	}
	mu.Unlock()
	n2, err := br.PollOnce(context.Background())
	if err != nil || n2 != 1 {
		t.Fatalf("poll2 expected same-day retry accepted (n=1), got n=%d err=%v", n2, err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("poll2 WaitExec: %v", err)
	}

	// Fresh Bridge instance loading from SQLite must ALSO not block on completed jobs.
	br2 := New(st, Config{MasterURL: srv.URL, AgyBin: mockAgy})
	t.Cleanup(func() { br2.ShutdownAndWait(2 * time.Second) })
	mu.Lock()
	jobs = []remoteHandoffJob{
		{HandoffJob: model.HandoffJob{ID: "idem-d", Target: "audit", Status: "pending", Payload: json.RawMessage(`{"mode":"audit_only","idempotency_key":"dev:same-day","prompt":"post-restart retry"}`)}},
	}
	mu.Unlock()
	n3, err := br2.PollOnce(context.Background())
	if err != nil || n3 != 1 {
		t.Fatalf("poll3 on fresh Bridge expected n=1, got n=%d err=%v", n3, err)
	}
	if err := br2.WaitExec(); err != nil {
		t.Fatalf("poll3 WaitExec: %v", err)
	}
}

func TestBridgePermanentValidationFailureClaimThenRetryCompleteAndReportFailed(t *testing.T) {
	st := openBridgeTestStore(t)

	var (
		mu               sync.Mutex
		completeAttempts = map[string]int{}
		curToken         = int64(2)
		failAllForBad    = true
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			mu.Lock()
			tok := curToken
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{
						FencingToken: tok,
						HandoffJob: model.HandoffJob{
							ID:      "bad-json-flaky",
							Target:  "audit",
							Status:  "pending",
							Payload: json.RawMessage(`"not-a-json-object"`),
						},
					},
					{
						FencingToken: tok,
						HandoffJob: model.HandoffJob{
							ID:      "bad-json-persist",
							Target:  "audit",
							Status:  "pending",
							Payload: json.RawMessage(`"not-a-json-object"`),
						},
					},
					{
						FencingToken: tok,
						HandoffJob: model.HandoffJob{
							ID:      "bad-json-paused",
							Target:  "audit",
							Status:  "pending",
							Payload: json.RawMessage(`"not-a-json-object"`),
						},
					},
				},
			})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/bad-json-paused/claim"):
			http.Error(w, "autonomy paused", http.StatusLocked)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/claim"):
			mu.Lock()
			tok := curToken
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": tok})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/complete"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/mem-gw/handoffs/"), "/complete")
			mu.Lock()
			completeAttempts[id]++
			att := completeAttempts[id]
			failPersist := failAllForBad
			mu.Unlock()
			if id == "bad-json-flaky" && att < 3 {
				http.Error(w, "transient 502", http.StatusBadGateway)
				return
			}
			if id == "bad-json-persist" && failPersist {
				http.Error(w, "still down 503", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{MasterURL: srv.URL})
	n, err := br.PollOnce(context.Background())
	if n != 2 || err == nil {
		t.Fatalf("expected n=2 (flaky succeeded on 3rd try, persist failed 3x, paused skipped) and non-nil err, got n=%d err=%v", n, err)
	}

	// flaky succeeded on attempt 3 -> failed.
	if j, gerr := st.GetHandoffJob("bad-json-flaky"); gerr != nil || j.Status != "failed" {
		t.Fatalf("expected bad-json-flaky status=failed, got %+v err=%v", j, gerr)
	}
	// persist failed 3x -> report_failed.
	if j, gerr := st.GetHandoffJob("bad-json-persist"); gerr != nil || j.Status != "report_failed" {
		t.Fatalf("expected bad-json-persist status=report_failed, got %+v err=%v", j, gerr)
	}
	// paused skipped cleanly -> not persisted.
	if _, gerr := st.GetHandoffJob("bad-json-paused"); gerr == nil {
		t.Fatalf("expected bad-json-paused not persisted locally")
	}
	mu.Lock()
	if completeAttempts["bad-json-flaky"] != 3 || completeAttempts["bad-json-persist"] != 3 {
		t.Fatalf("expected 3 retry attempts each, got %v", completeAttempts)
	}
	// Now simulate Master requeuing bad-json-persist with bumped fencing token and network recovered.
	curToken = 3
	failAllForBad = false
	mu.Unlock()

	n2, err2 := br.PollOnce(context.Background())
	if err2 != nil || n2 != 1 {
		t.Fatalf("expected requeued report_failed job retried and resolved (n=1, err=nil), got n=%d err=%v", n2, err2)
	}
	if j, gerr := st.GetHandoffJob("bad-json-persist"); gerr != nil || j.Status != "failed" {
		t.Fatalf("expected bad-json-persist resolved to failed after requeue, got %+v err=%v", j, gerr)
	}
}

func TestBridgeProcessGroupKillReapsOrphanGrandchild(t *testing.T) {
	st := openBridgeTestStore(t)

	pidFile := filepath.Join(t.TempDir(), "grandchild.pid")
	scriptPath := filepath.Join(t.TempDir(), "forking-agy.sh")
	script := "#!/bin/sh\nif [ \"$1\" = \"server\" ]; then echo 'Status: running'; exit 0; fi\nsleep 30 &\nCHILD=$!\necho \"$CHILD\" > '" + pidFile + "'\nwait \"$CHILD\"\n"
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{HandoffJob: model.HandoffJob{ID: "pgid-1", Target: "audit", Status: "pending", Payload: json.RawMessage(`{"mode":"audit_only","prompt":"pgid test"}`)}},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 1})
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{MasterURL: srv.URL, AgyBin: scriptPath})
	if _, err := br.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}

	// Wait until grandchild PID file is written.
	var childPID int
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if raw, err := os.ReadFile(pidFile); err == nil {
			if pid, perr := strconv.Atoi(strings.TrimSpace(string(raw))); perr == nil && pid > 0 {
				childPID = pid
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if childPID == 0 {
		t.Fatal("timed out waiting for grandchild pid file")
	}

	// Cancel bridge cleanly and verify grandchild process group was killed.
	if !br.ShutdownAndWait(3 * time.Second) {
		t.Fatal("ShutdownAndWait timed out")
	}

	// Poll briefly for kernel to reap SIGKILLed grandchild.
	dead := false
	for i := 0; i < 30; i++ {
		if err := syscall.Kill(childPID, 0); err == syscall.ESRCH {
			dead = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !dead {
		_ = syscall.Kill(childPID, syscall.SIGKILL)
		t.Fatalf("grandchild PID %d survived process group SIGKILL", childPID)
	}
}

func TestBridgeLSWatcherStateMachineAndRehydration(t *testing.T) {
	t.Run("running_heartbeat_progress_note_and_max_ttl", func(t *testing.T) {
		st := openBridgeTestStore(t)
		var (
			clockMu sync.Mutex
			now     = time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
		)
		nowFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}

		lsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/product.v1.ConversationService/CreateConversation":
				_, _ = w.Write([]byte(`{"conversationId":"conv-run-1"}`))
			case "/product.v1.ConversationService/GetConversation":
				_, _ = w.Write([]byte(`{"id":"conv-run-1","state":{"runState":"RUN_STATE_RUNNING","updateTime":"2026-12-23T10:01:00Z"}}`))
			default:
				http.NotFound(w, r)
			}
		}))
		defer lsSrv.Close()

		var (
			mu          sync.Mutex
			lastHBNote  string
			hbCount     int
			completeReq completeHandoffRequest
			completedCh = make(chan struct{}, 1)
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"handoffs": []remoteHandoffJob{{
						TaintLevel: "trusted_master",
						HandoffJob: model.HandoffJob{
							ID:      "ls-ttl-1",
							Target:  "antigravity",
							Status:  "pending",
							Payload: json.RawMessage(`{"mode":"patch_and_mr","taint_level":"trusted_master","prompt":"long work"}`),
						},
					}},
				})
			case strings.HasSuffix(r.URL.Path, "/claim"):
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 11, "lease_ttl_sec": 600})
			case strings.HasSuffix(r.URL.Path, "/heartbeat"):
				var req heartbeatHandoffRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				mu.Lock()
				lastHBNote = req.ProgressNote
				hbCount++
				if hbCount == 1 {
					clockMu.Lock()
					now = now.Add(46 * time.Minute)
					clockMu.Unlock()
				}
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
			case strings.HasSuffix(r.URL.Path, "/complete"):
				var req completeHandoffRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				mu.Lock()
				completeReq = req
				mu.Unlock()
				select {
				case completedCh <- struct{}{}:
				default:
				}
				w.WriteHeader(http.StatusOK)
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		br := New(st, Config{
			MasterURL:         srv.URL,
			LSAddress:         strings.TrimPrefix(lsSrv.URL, "http://"),
			HeartbeatInterval: 15 * time.Millisecond,
			LSWatchMaxTTL:     45 * time.Minute,
			Now:               nowFn,
		})
		t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

		if _, err := br.PollOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := br.WaitExec(); err != nil {
			t.Fatal(err)
		}

		select {
		case <-completedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for LS max watch TTL failure callback")
		}
		br.WaitWatchers()

		mu.Lock()
		defer mu.Unlock()
		if lastHBNote != lsProgressNoteRunning {
			t.Fatalf("expected heartbeat progress_note %q, got %q", lsProgressNoteRunning, lastHBNote)
		}
		if completeReq.Status != "failed" || !strings.Contains(completeReq.Summary, "max watch TTL") || completeReq.FencingToken != 11 {
			t.Fatalf("unexpected max TTL complete payload: %+v", completeReq)
		}
	})

	t.Run("idle_startup_grace_and_idle_timeout", func(t *testing.T) {
		st := openBridgeTestStore(t)
		var (
			clockMu sync.Mutex
			now     = time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
		)
		nowFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}

		var getCalls atomic.Int32
		lsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/product.v1.ConversationService/CreateConversation":
				_, _ = w.Write([]byte(`{"conversationId":"conv-idle-1"}`))
			case "/product.v1.ConversationService/GetConversation":
				c := getCalls.Add(1)
				clockMu.Lock()
				switch c {
				case 1:
					// Still inside 60s startup grace -> must NOT start failing yet.
					now = now.Add(30 * time.Second)
				case 2:
					// Past 60s grace -> starts idle timer with updateTime T1.
					now = now.Add(40 * time.Second)
				case 3:
					// 3m+ with unchanged updateTime T1 -> triggers idle timeout!
					now = now.Add(3*time.Minute + 5*time.Second)
				}
				clockMu.Unlock()
				_, _ = w.Write([]byte(`{"id":"conv-idle-1","state":{"runState":"RUN_STATE_IDLE","updateTime":"2026-12-23T10:00:05Z"}}`))
			default:
				http.NotFound(w, r)
			}
		}))
		defer lsSrv.Close()

		completedCh := make(chan completeHandoffRequest, 1)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"handoffs": []remoteHandoffJob{{
						TaintLevel: "trusted_master",
						HandoffJob: model.HandoffJob{
							ID:      "ls-idle-1",
							Target:  "antigravity",
							Status:  "pending",
							Payload: json.RawMessage(`{"mode":"patch_and_mr","taint_level":"trusted_master","prompt":"might stall"}`),
						},
					}},
				})
			case strings.HasSuffix(r.URL.Path, "/claim"):
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 12})
			case strings.HasSuffix(r.URL.Path, "/heartbeat"):
				w.WriteHeader(http.StatusOK)
			case strings.HasSuffix(r.URL.Path, "/complete"):
				var req completeHandoffRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				completedCh <- req
				w.WriteHeader(http.StatusOK)
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		br := New(st, Config{
			MasterURL:         srv.URL,
			LSAddress:         strings.TrimPrefix(lsSrv.URL, "http://"),
			HeartbeatInterval: 15 * time.Millisecond,
			LSIdleTimeout:     3 * time.Minute,
			LSStartupGrace:    60 * time.Second,
			Now:               nowFn,
		})
		t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

		if _, err := br.PollOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := br.WaitExec(); err != nil {
			t.Fatal(err)
		}

		select {
		case req := <-completedCh:
			if req.Status != "failed" || !strings.Contains(req.Summary, "stayed idle") || req.FencingToken != 12 {
				t.Fatalf("unexpected idle timeout complete payload: %+v", req)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for LS idle timeout failure")
		}
		br.WaitWatchers()
		if getCalls.Load() < 3 {
			t.Fatalf("expected startup grace + idle checks (>=3 GetConversation calls), got %d", getCalls.Load())
		}
	})

	t.Run("not_found_404_fails_immediately_and_rehydrate_409_stops", func(t *testing.T) {
		st := openBridgeTestStore(t)

		// Pre-seed two dispatched rows for RehydrateDispatchedWatchers:
		// 1) h-rehyd-404 -> LS returns 404 -> completeHandoff("failed")
		// 2) h-rehyd-409 -> LS returns RUNNING, Master heartbeat returns 409 "already completed" -> local "completed" & stop!
		if err := st.UpsertHandoffJob(model.HandoffJob{
			ID:             "h-rehyd-404",
			Target:         "antigravity",
			Status:         "dispatched",
			LocalSessionID: "conv-missing",
			Payload:        json.RawMessage(`{"mode":"patch_and_mr","idempotency_key":"idem-r404","prompt":"x"}`),
			Result:         mustMarshalJSON(dispatchResultPayload{Mode: "patch_and_mr", LocalSessionID: "conv-missing", FencingToken: 21, IdempotencyKey: "idem-r404"}),
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.UpsertHandoffJob(model.HandoffJob{
			ID:             "h-rehyd-409",
			Target:         "antigravity",
			Status:         "dispatched",
			LocalSessionID: "conv-done",
			Payload:        json.RawMessage(`{"mode":"censor_review","idempotency_key":"idem-r409","prompt":"y"}`),
			Result:         mustMarshalJSON(dispatchResultPayload{Mode: "censor_review", LocalSessionID: "conv-done", FencingToken: 22, IdempotencyKey: "idem-r409"}),
		}); err != nil {
			t.Fatal(err)
		}

		lsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req lsGetConversationRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.ConversationID == "conv-missing" {
				http.Error(w, `{"code":"not_found"}`, http.StatusNotFound)
				return
			}
			_, _ = w.Write([]byte(`{"id":"conv-done","state":{"runState":"RUN_STATE_RUNNING","updateTime":"2026-12-23T10:02:00Z"}}`))
		}))
		defer lsSrv.Close()

		var (
			mu        sync.Mutex
			completed = map[string]completeHandoffRequest{}
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/v1/mem-gw/handoffs/h-rehyd-409/heartbeat":
				http.Error(w, "handoff already completed", http.StatusConflict)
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
			MasterURL:         srv.URL,
			LSAddress:         strings.TrimPrefix(lsSrv.URL, "http://"),
			HeartbeatInterval: 15 * time.Millisecond,
		})
		t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

		rehydrated := br.RehydrateDispatchedWatchers(context.Background())
		if rehydrated != 2 {
			t.Fatalf("expected 2 rehydrated watchers, got %d", rehydrated)
		}

		done := make(chan struct{})
		go func() {
			br.WaitWatchers()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for rehydrated watchers to finish")
		}

		j404, err := st.GetHandoffJob("h-rehyd-404")
		if err != nil || j404.Status != "failed" {
			t.Fatalf("expected h-rehyd-404 status=failed, got %+v err=%v", j404, err)
		}
		j409, err := st.GetHandoffJob("h-rehyd-409")
		if err != nil || j409.Status != "completed" {
			t.Fatalf("expected h-rehyd-409 status=completed on 409 already completed, got %+v err=%v", j409, err)
		}
		mu.Lock()
		if completed["h-rehyd-404"].Status != "failed" || completed["h-rehyd-404"].FencingToken != 21 {
			t.Fatalf("expected h-rehyd-404 remote failed callback, got %+v", completed["h-rehyd-404"])
		}
		if _, called := completed["h-rehyd-409"]; called {
			t.Fatalf("h-rehyd-409 must NOT call /complete after 409 heartbeat")
		}
		mu.Unlock()

		// Both activeLSDispatches and activeIdemKeys must be released.
		br.mu.Lock()
		activeLS := br.activeLSDispatches
		_, has404Idem := br.activeIdemKeys["idem-r404"]
		_, has409Idem := br.activeIdemKeys["idem-r409"]
		br.mu.Unlock()
		if activeLS != 0 || has404Idem || has409Idem {
			t.Fatalf("expected watcher cleanup: activeLS=%d has404=%v has409=%v", activeLS, has404Idem, has409Idem)
		}
	})
}

func TestBridgeLSSlotsDoNotStarveWorktrees(t *testing.T) {
	st := openBridgeTestStore(t)
	br := New(st, Config{
		MasterURL:       "http://127.0.0.1:1",
		MaxLegions:      2,
		MaxWorktrees:    2,
		MaxLSDispatches: 2,
	})

	// Saturate LS dispatch slots.
	if !br.tryReserveLSSlot() || !br.tryReserveLSSlot() || br.tryReserveLSSlot() {
		t.Fatal("expected MaxLSDispatches=2 enforced")
	}
	// Worktree and legion slots must remain completely available!
	if !br.tryReserveSlot(true) || !br.tryReserveSlot(true) {
		t.Fatal("LS dispatches starved worktree slots")
	}
	br.releaseSlot(true)
	br.releaseSlot(true)
	br.releaseLSSlot()
	br.releaseLSSlot()
}

func TestBridgeHeartbeatWallClock7mAbortAndDynamicLeaseTTL(t *testing.T) {
	st := openBridgeTestStore(t)

	// Verify 0.7 * leaseTTL calculation (10m -> 7m; 100s -> 70s).
	if got := leaseAbortCutoff(10 * time.Minute); got != 7*time.Minute {
		t.Fatalf("leaseAbortCutoff(10m) = %s, want 7m", got)
	}
	if got := leaseAbortCutoff(100 * time.Second); got != 70*time.Second {
		t.Fatalf("leaseAbortCutoff(100s) = %s, want 70s", got)
	}

	slowAgy := filepath.Join(t.TempDir(), "slow-agy.sh")
	if err := os.WriteFile(slowAgy, []byte("#!/bin/sh\nif [ \"$1\" = \"server\" ]; then echo 'Status: running'; exit 0; fi\nsleep 5\necho '{\"status\":\"SUCCESS\",\"response\":\"audit ok\"}'\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	var (
		clockMu        sync.Mutex
		now            = time.Date(2026, 12, 23, 11, 0, 0, 0, time.UTC)
		hbCalls        atomic.Int32
		completeCalled atomic.Bool
	)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{{
					HandoffJob: model.HandoffJob{
						ID:      "hb-abort-1",
						Target:  "audit",
						Status:  "pending",
						Payload: json.RawMessage(`{"mode":"audit_only","prompt":"slow audit"}`),
					},
				}},
			})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			// Dynamic lease_ttl_sec=600 -> 7m wall-clock abort cutoff.
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 99, "lease_ttl_sec": 600})
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			c := hbCalls.Add(1)
			if c >= 2 {
				// Advance wall-clock past 7m since lastHeartbeatOK.
				clockMu.Lock()
				now = now.Add(7*time.Minute + time.Second)
				clockMu.Unlock()
			}
			http.Error(w, "master unreachable", http.StatusBadGateway)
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
		HeartbeatInterval: 20 * time.Millisecond,
		Now:               nowFn,
	})
	t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

	start := time.Now()
	if _, err := br.PollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("expected clean wall-clock abort without async error, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("expected wall-clock heartbeat abort to kill subprocess quickly, took %s", elapsed)
	}
	if completeCalled.Load() {
		t.Fatal("heartbeat_lost abort MUST NOT call /complete")
	}
	job, err := st.GetHandoffJob("hb-abort-1")
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != "revoked" || !strings.Contains(string(job.Result), "heartbeat_lost") {
		t.Fatalf("expected local status=revoked with heartbeat_lost, got %+v result=%s", job, string(job.Result))
	}
}

func TestBuildCompletionSummaryUTF8Safe(t *testing.T) {
	// 4200 Korean runes (12,600 bytes) — previously sliced at byte 4000, splitting a 3-byte rune!
	korean := strings.Repeat("한글요약테스트", 600)
	raw := json.RawMessage(`{"summary":"` + korean + `"}`)
	got := buildCompletionSummary("audit_only", "", raw)
	if !utf8.ValidString(got) {
		t.Fatal("buildCompletionSummary produced invalid UTF-8")
	}
	if utf8.RuneCountInString(got) != maxSummaryRunes {
		t.Fatalf("expected %d runes, got %d", maxSummaryRunes, utf8.RuneCountInString(got))
	}
	if strings.ContainsRune(got, '\uFFFD') {
		t.Fatal("buildCompletionSummary produced U+FFFD replacement rune")
	}
}

func TestBridgeConfigEnvOverridesAndHardInvariants(t *testing.T) {
	t.Setenv("COORD_BRIDGE_MAX_LEGIONS", "7")
	t.Setenv("COORD_BRIDGE_MAX_WORKTREES", "5")
	t.Setenv("COORD_BRIDGE_MAX_LS_DISPATCHES", "6")
	t.Setenv("COORD_BRIDGE_MIN_DISPATCH_INTERVAL", "45s")
	t.Setenv("COORD_BRIDGE_PRINT_TIMEOUT", "12m")
	t.Setenv("COORD_BRIDGE_PATCH_TIMEOUT", "35m")
	t.Setenv("COORD_BRIDGE_HEARTBEAT_INTERVAL", "20s")
	t.Setenv("COORD_BRIDGE_HTTP_TIMEOUT", "40s")
	t.Setenv("COORD_BRIDGE_TARGETS", "custom-a, custom-b")
	t.Setenv("COORD_BRIDGE_CLAIMED_BY", "worker-edge-1")
	t.Setenv("COORD_BRIDGE_LS_MAX_WATCH_TTL", "50m")
	t.Setenv("COORD_BRIDGE_LS_IDLE_TIMEOUT", "4m")
	t.Setenv("COORD_BRIDGE_EXTRA_ENV_KEYS", "CUSTOM_SAFE_KEY, COORD_SWARM_BOT, COORD_ROLE")

	br := New(nil, Config{MasterURL: "http://127.0.0.1:1"})
	if br.maxLegions != 7 || br.maxWorktrees != 5 || br.maxLSDispatches != 6 {
		t.Fatalf("unexpected concurrency limits: legions=%d worktrees=%d ls=%d", br.maxLegions, br.maxWorktrees, br.maxLSDispatches)
	}
	if br.minDispatchInterval != 45*time.Second || br.printTimeout != 12*time.Minute || br.patchTimeout != 35*time.Minute {
		t.Fatalf("unexpected timeouts: minDispatch=%s print=%s patch=%s", br.minDispatchInterval, br.printTimeout, br.patchTimeout)
	}
	if br.heartbeatInterval != 20*time.Second || br.client.Timeout != 40*time.Second {
		t.Fatalf("unexpected hb/http timeouts: hb=%s http=%s", br.heartbeatInterval, br.client.Timeout)
	}
	if br.claimedBy != "worker-edge-1" || br.lsWatchMaxTTL != 50*time.Minute || br.lsIdleTimeout != 4*time.Minute {
		t.Fatalf("unexpected claimedBy/LS config: claimedBy=%q maxTTL=%s idle=%s", br.claimedBy, br.lsWatchMaxTTL, br.lsIdleTimeout)
	}
	if !br.matchesTarget("custom-a") || !br.matchesTarget("custom-b") || br.matchesTarget("antigravity") {
		t.Fatalf("unexpected targets override: %v", br.targets)
	}

	// Verify ExtraEnvKeys passes CUSTOM_SAFE_KEY while COORD_SWARM_BOT=1 and COORD_ROLE remain hard invariants.
	env := br.scrubbedEnvWithRole([]string{
		"PATH=/usr/bin",
		"CUSTOM_SAFE_KEY=hello",
		"SECRET_DROP=nope",
		"COORD_SWARM_BOT=0",
		"COORD_ROLE=super_admin",
	}, "breaker")
	envMap := map[string]string{}
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		envMap[k] = v
	}
	if envMap["CUSTOM_SAFE_KEY"] != "hello" {
		t.Fatalf("expected CUSTOM_SAFE_KEY allowed via EXTRA_ENV_KEYS, got %v", envMap)
	}
	if _, leaked := envMap["SECRET_DROP"]; leaked {
		t.Fatalf("unexpected secret leaked: %v", envMap)
	}
	if envMap["COORD_SWARM_BOT"] != "1" || envMap["COORD_ROLE"] != "breaker" {
		t.Fatalf("hard invariants violated: COORD_SWARM_BOT=%q COORD_ROLE=%q", envMap["COORD_SWARM_BOT"], envMap["COORD_ROLE"])
	}
	if maxSpawnDepth != 1 {
		t.Fatalf("maxSpawnDepth hard invariant must remain 1, got %d", maxSpawnDepth)
	}
}

func TestHeadlessSessionDoneCleanupOnExitAndFailure(t *testing.T) {
	st := openBridgeTestStore(t)

	// Seed two active implementing sessions with claimed paths.
	for _, sid := range []string{"conv-patch-fail", "conv-censor-ok"} {
		if _, err := st.UpsertSession(model.SessionRecord{
			SessionID:    sid,
			RepoRoot:     "/tmp/repo",
			Status:       model.StatusImplementing,
			ClaimedPaths: []string{"internal/bridge/handoff.go"},
		}); err != nil {
			t.Fatal(err)
		}
	}

	fakeAgy := filepath.Join(t.TempDir(), "fake-agy.sh")
	script := `#!/bin/sh
if [ "$1" = "server" ] && [ "$2" = "status" ]; then
  echo "status: running"
  exit 0
fi
case "$*" in
  *"--mode plan"*)
    echo '{"conversation_id":"conv-censor-ok","status":"SUCCESS","result":"PASS: looks good"}'
    exit 0
    ;;
  *)
    echo '{"conversation_id":"conv-patch-fail","status":"FAILED","result":"timed out"}'
    exit 1
    ;;
esac
`
	if err := os.WriteFile(fakeAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	br := New(st, Config{
		MasterURL:          "http://127.0.0.1:1",
		AgyBin:             fakeAgy,
		AllowHeadlessPatch: true,
	})
	t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

	// 1. Failed runHeadlessPatchAndMR MUST still mark conv-patch-fail done and release claims.
	_, _, _, _, err := br.runHeadlessPatchAndMR(context.Background(), model.HandoffJob{ID: "h-patch-fail"}, handoffPayload{
		Mode:   "patch_and_mr",
		Prompt: "fix bug",
	}, 1)
	if err == nil {
		t.Fatal("expected error from failing fake agy")
	}
	sessPatch, gerr := st.GetSession("conv-patch-fail")
	if gerr != nil {
		t.Fatalf("GetSession(conv-patch-fail): %v", gerr)
	}
	if sessPatch.Status != model.StatusDone || len(sessPatch.ClaimedPaths) != 0 {
		t.Fatalf("expected conv-patch-fail done with cleared claims, got status=%q claims=%v", sessPatch.Status, sessPatch.ClaimedPaths)
	}

	// 2. Completed runHeadlessCensorReview MUST mark conv-censor-ok done and release claims.
	_, _, cerr := br.runHeadlessCensorReview(context.Background(), model.HandoffJob{ID: "h-censor-ok"}, handoffPayload{
		Mode:   "censor_review",
		Prompt: "review diff",
	}, 1)
	if cerr != nil {
		t.Fatalf("runHeadlessCensorReview: %v", cerr)
	}
	sessCensor, gerr := st.GetSession("conv-censor-ok")
	if gerr != nil {
		t.Fatalf("GetSession(conv-censor-ok): %v", gerr)
	}
	if sessCensor.Status != model.StatusDone || len(sessCensor.ClaimedPaths) != 0 {
		t.Fatalf("expected conv-censor-ok done with cleared claims, got status=%q claims=%v", sessCensor.Status, sessCensor.ClaimedPaths)
	}
}

func TestHeadlessPatchIsolatedWorktreeCreationAndCleanup(t *testing.T) {
	st := openBridgeTestStore(t)

	// Initialize a real temporary git repo with one commit and a dirty uncommitted file in <main-wt>.
	repoDir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repoDir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v (%s)", args, err, string(out))
		}
	}
	runGit("init")
	runGit("config", "user.email", "test@example.com")
	runGit("config", "user.name", "Test User")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "init")
	// Simulate an interactive session with dirty uncommitted changes in <main-wt>.
	if err := os.WriteFile(filepath.Join(repoDir, "interactive.txt"), []byte("wip\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	pwdLog := filepath.Join(t.TempDir(), "pwd.txt")
	fakeAgy := filepath.Join(t.TempDir(), "fake-agy-wt.sh")
	script := `#!/bin/sh
if [ "$1" = "server" ] && [ "$2" = "status" ]; then
  echo "status: running"
  exit 0
fi
pwd > '` + pwdLog + `'
if [ -e .git ]; then
  git checkout -b coord-auto/wt-clean >/dev/null 2>&1
fi
echo '{"conversation_id":"conv-wt-1","status":"SUCCESS","summary":"ok","branch":"coord-auto/wt-clean","mr_url":"https://gitlab.example.com/group/repo/-/merge_requests/42","commit_sha":"abc1234"}'
`
	if err := os.WriteFile(fakeAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	br := New(st, Config{
		MasterURL:          "http://127.0.0.1:1",
		AgyBin:             fakeAgy,
		AllowHeadlessPatch: true,
	})
	t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

	// 1. Clean run inside real git repo: must execute in isolated worktree and remove it on exit.
	_, _, mrURL, _, err := br.runHeadlessPatchAndMR(context.Background(), model.HandoffJob{ID: "job-wt-clean"}, handoffPayload{
		Mode:     "patch_and_mr",
		RepoRoot: repoDir,
		Prompt:   "implement fix",
	}, 7)
	if err != nil {
		t.Fatalf("runHeadlessPatchAndMR: %v", err)
	}
	if mrURL != "https://gitlab.example.com/group/repo/-/merge_requests/42" {
		t.Fatalf("unexpected mrURL=%q", mrURL)
	}
	rawPwd, err := os.ReadFile(pwdLog)
	if err != nil {
		t.Fatalf("read pwdLog: %v", err)
	}
	usedWT := strings.TrimSpace(string(rawPwd))
	realRepo, _ := filepath.EvalSymlinks(repoDir)
	realUsedWT, _ := filepath.EvalSymlinks(usedWT)
	if usedWT == "" || usedWT == repoDir || (realRepo != "" && realUsedWT == realRepo) {
		t.Fatalf("expected isolated worktree distinct from repoDir=%q, got %q", repoDir, usedWT)
	}
	if !strings.Contains(usedWT, "coord-broker-handoffs") {
		t.Fatalf("expected isolated worktree under coord-broker-handoffs, got %q", usedWT)
	}
	if _, statErr := os.Stat(usedWT); !os.IsNotExist(statErr) {
		t.Fatalf("expected isolated worktree %q cleaned up after clean exit, statErr=%v", usedWT, statErr)
	}
	// Interactive session's dirty file in main repo must remain completely untouched.
	if _, statErr := os.Stat(filepath.Join(repoDir, "interactive.txt")); statErr != nil {
		t.Fatalf("main repo interactive.txt disturbed: %v", statErr)
	}

	// 2. Non-git temp dir: must fall back gracefully to payload.RepoRoot.
	nonGitDir := t.TempDir()
	if _, _, _, _, err := br.runHeadlessPatchAndMR(context.Background(), model.HandoffJob{ID: "job-nongit"}, handoffPayload{
		Mode:     "patch_and_mr",
		RepoRoot: nonGitDir,
		Prompt:   "non-git fallback",
	}, 8); err != nil {
		t.Fatalf("non-git fallback failed: %v", err)
	}
	rawNonGitPwd, err := os.ReadFile(pwdLog)
	if err != nil {
		t.Fatal(err)
	}
	gotNonGit, _ := filepath.EvalSymlinks(strings.TrimSpace(string(rawNonGitPwd)))
	wantNonGit, _ := filepath.EvalSymlinks(nonGitDir)
	if gotNonGit != wantNonGit {
		t.Fatalf("expected non-git fallback cmd.Dir=%q, got %q", wantNonGit, gotNonGit)
	}

	// 3. Staying on detached HEAD in an isolated worktree MUST fail closed.
	detachedAgy := filepath.Join(t.TempDir(), "fake-agy-detached.sh")
	detachedScript := `#!/bin/sh
if [ "$1" = "server" ] && [ "$2" = "status" ]; then
  echo "status: running"
  exit 0
fi
echo '{"conversation_id":"conv-wt-det","status":"SUCCESS","summary":"ok","mr_url":"https://gitlab.example.com/group/repo/-/merge_requests/43","commit_sha":"abc1235"}'
`
	if err := os.WriteFile(detachedAgy, []byte(detachedScript), 0o755); err != nil {
		t.Fatal(err)
	}
	brDet := New(st, Config{
		MasterURL:          "http://127.0.0.1:1",
		AgyBin:             detachedAgy,
		AllowHeadlessPatch: true,
	})
	t.Cleanup(func() { brDet.ShutdownAndWait(2 * time.Second) })
	if _, _, _, _, err := brDet.runHeadlessPatchAndMR(context.Background(), model.HandoffJob{ID: "job-wt-detached"}, handoffPayload{
		Mode:     "patch_and_mr",
		RepoRoot: repoDir,
		Prompt:   "stay detached",
	}, 9); err == nil || !strings.Contains(err.Error(), "detached") {
		t.Fatalf("expected detached HEAD worktree to fail closed, got err=%v", err)
	}
}
