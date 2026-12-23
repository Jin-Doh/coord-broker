package daemon

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

type testModule struct {
	name  string
	mu    *sync.Mutex
	order *[]string
}

func (m *testModule) Name() string { return m.name }
func (m *testModule) Start(_ context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	*m.order = append(*m.order, "start:"+m.name)
	return nil
}
func (m *testModule) Stop(_ context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	*m.order = append(*m.order, "stop:"+m.name)
	return nil
}

func openTestStore(t *testing.T) *store.Store {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "broker.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("open test store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// macOS unix socket paths must stay under 104 bytes; use a short temp dir.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "cb-*")
	if err != nil {
		t.Fatalf("mkdtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestFlockSingletonAndStaleSocketCleanup(t *testing.T) {
	dir := shortTempDir(t)
	lockPath := filepath.Join(dir, "brokerd.lock")

	l1, err := AcquireLock(lockPath)
	if err != nil {
		t.Fatalf("first AcquireLock failed: %v", err)
	}
	if _, err := AcquireLock(lockPath); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("expected ErrAlreadyRunning on second lock, got %v", err)
	}
	if err := l1.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	l2, err := AcquireLock(lockPath)
	if err != nil {
		t.Fatalf("re-acquire after release failed: %v", err)
	}
	_ = l2.Release()

	// Refuse to remove a non-socket file.
	regular := filepath.Join(dir, "regular.txt")
	if err := os.WriteFile(regular, []byte("keep"), 0o600); err != nil {
		t.Fatalf("write regular: %v", err)
	}
	if err := CleanupStaleSocket(regular); err == nil {
		t.Fatalf("expected error refusing to delete regular file")
	}
}

func TestDaemonLifecycleUDSRBACAndPeerCred(t *testing.T) {
	st := openTestStore(t)
	dir := shortTempDir(t)
	lockPath := filepath.Join(dir, "brokerd.lock")
	sockPath := filepath.Join(dir, "brokerd.sock")

	opKP, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatalf("generate operator keypair: %v", err)
	}
	wrongKP, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatalf("generate wrong keypair: %v", err)
	}

	var mu sync.Mutex
	var order []string

	d, err := New(Config{
		LockPath:    lockPath,
		SockPath:    sockPath,
		Store:       st,
		OperatorPub: opKP.Public,
		Version:     "test-1.0",
		Modules: []Module{
			&testModule{name: "alpha", mu: &mu, order: &order},
			&testModule{name: "beta", mu: &mu, order: &order},
		},
	})
	if err != nil {
		t.Fatalf("New daemon: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := d.Start(ctx); err != nil {
		t.Fatalf("Start daemon: %v", err)
	}

	// Socket must have 0660 permissions.
	fi, err := os.Stat(sockPath)
	if err != nil {
		t.Fatalf("stat sock: %v", err)
	}
	if perm := fi.Mode().Perm(); perm != 0o660 {
		t.Fatalf("expected socket perm 0660, got %04o", perm)
	}

	// Second daemon must fail singleton lock check.
	d2, err := New(Config{LockPath: lockPath, SockPath: sockPath, Store: st})
	if err != nil {
		t.Fatalf("New daemon2: %v", err)
	}
	if err := d2.Start(ctx); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("expected ErrAlreadyRunning for second daemon, got %v", err)
	}

	// Live socket cleanup must refuse with ErrAlreadyRunning.
	if err := CleanupStaleSocket(sockPath); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("expected ErrAlreadyRunning cleaning live socket, got %v", err)
	}

	// PING returns current OS UID/PID via LOCAL_PEERCRED/SO_PEERCRED.
	pingResp, err := CallUDS(ctx, sockPath, RPCRequest{ID: "1", Method: MethodPing, Role: RoleAgentHook})
	if err != nil || !pingResp.OK {
		t.Fatalf("PING failed: resp=%+v err=%v", pingResp, err)
	}
	var pingBody struct {
		Pong    bool   `json:"pong"`
		PeerUID uint32 `json:"peer_uid"`
		PeerPID int32  `json:"peer_pid"`
	}
	if err := json.Unmarshal(pingResp.Result, &pingBody); err != nil {
		t.Fatalf("decode ping: %v", err)
	}
	if !pingBody.Pong || pingBody.PeerUID != uint32(os.Getuid()) || pingBody.PeerPID != int32(os.Getpid()) {
		t.Fatalf("unexpected peer cred in ping: %+v (want uid=%d pid=%d)", pingBody, os.Getuid(), os.Getpid())
	}

	// /healthz handler returns 200 OK with started modules.
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	d.HealthzHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 /healthz, got %d: %s", rec.Code, rec.Body.String())
	}

	// RBAC: same-UID caller WITHOUT signature MUST fail CLEAR_KILL_SWITCH and RESET_BUDGET.
	for _, method := range []string{MethodClearKillSwitch, MethodResetBudget} {
		resp, err := CallUDS(ctx, sockPath, RPCRequest{ID: "u1", Method: method, Role: RoleAdminSigned})
		if err != nil {
			t.Fatalf("%s unsigned transport err: %v", method, err)
		}
		if resp.OK || resp.Code != "UNAUTHORIZED_ADMIN" {
			t.Fatalf("%s MUST reject unsigned same-UID caller, got %+v", method, resp)
		}
	}

	// Wrong Ed25519 key MUST fail.
	badParams := json.RawMessage(`{"reason":"spoof"}`)
	badAuth, err := SignAdminRequest(wrongKP.Private, MethodClearKillSwitch, badParams, "nonce-bad", time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("sign bad: %v", err)
	}
	badResp, err := CallUDS(ctx, sockPath, RPCRequest{ID: "w1", Method: MethodClearKillSwitch, Role: RoleAdminSigned, Params: badParams, AdminAuth: badAuth})
	if err != nil || badResp.OK {
		t.Fatalf("expected rejection for wrong key, got resp=%+v err=%v", badResp, err)
	}

	// Seed kill_switch and scheduler_budget rows so we verify real mutation.
	_, err = st.DB().Exec(`INSERT INTO scheduler_budget (scope, window_start, count_15m, count_24h, tokens_24h, updated_at) VALUES ('global', '2026-01-01T00:00:00Z', 3, 8, 999, '2026-01-01T00:00:00Z')`)
	if err != nil {
		t.Fatalf("seed scheduler_budget: %v", err)
	}

	// Valid operator_ed25519 signature + fresh nonce succeeds on CLEAR_KILL_SWITCH.
	hsCh, unsubHS := d.Bus().Subscribe(TopicHardStop)
	defer unsubHS()

	clearParams := json.RawMessage(`{"reason":"operator verified"}`)
	goodAuth, err := SignAdminRequest(opKP.Private, MethodClearKillSwitch, clearParams, "nonce-ok-1", time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("sign good: %v", err)
	}
	okResp, err := CallUDS(ctx, sockPath, RPCRequest{ID: "a1", Method: MethodClearKillSwitch, Role: RoleAdminSigned, Params: clearParams, AdminAuth: goodAuth})
	if err != nil || !okResp.OK {
		t.Fatalf("expected valid CLEAR_KILL_SWITCH success, got resp=%+v err=%v", okResp, err)
	}
	select {
	case ev := <-hsCh:
		hs, ok := ev.Payload.(HardStopEvent)
		if !ok || !hs.Cleared {
			t.Fatalf("expected HardStopEvent{Cleared:true}, got %#v", ev.Payload)
		}
	case <-time.After(time.Second):
		t.Fatalf("did not receive HardStopEvent")
	}

	// Replaying the exact same nonce MUST be rejected!
	replayResp, err := CallUDS(ctx, sockPath, RPCRequest{ID: "a2", Method: MethodClearKillSwitch, Role: RoleAdminSigned, Params: clearParams, AdminAuth: goodAuth})
	if err != nil || replayResp.OK || replayResp.Code != "NONCE_REPLAYED" {
		t.Fatalf("expected NONCE_REPLAYED, got resp=%+v err=%v", replayResp, err)
	}

	// Valid signature on RESET_BUDGET clears scheduler_budget.
	resetParams := json.RawMessage(`{"scope":"all"}`)
	resetAuth, err := SignAdminRequest(opKP.Private, MethodResetBudget, resetParams, "nonce-ok-2", time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("sign reset: %v", err)
	}
	resetResp, err := CallUDS(ctx, sockPath, RPCRequest{ID: "r1", Method: MethodResetBudget, Role: RoleAdminSigned, Params: resetParams, AdminAuth: resetAuth})
	if err != nil || !resetResp.OK {
		t.Fatalf("expected RESET_BUDGET ok, got resp=%+v err=%v", resetResp, err)
	}
	var cnt int
	if err := st.DB().QueryRow(`SELECT COUNT(1) FROM scheduler_budget`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("expected scheduler_budget cleared, count=%d err=%v", cnt, err)
	}

	// Stop daemon and verify reverse module shutdown order + /healthz 503.
	if err := d.Stop(context.Background()); err != nil {
		t.Fatalf("Stop daemon: %v", err)
	}
	wantOrder := []string{"start:alpha", "start:beta", "stop:beta", "stop:alpha"}
	if !reflect.DeepEqual(order, wantOrder) {
		t.Fatalf("unexpected module order: got %v want %v", order, wantOrder)
	}
	rec2 := httptest.NewRecorder()
	d.HealthzHandler().ServeHTTP(rec2, req)
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 after stop, got %d", rec2.Code)
	}
}

func TestExecTicketsAndSessionInjections(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC()

	tk, err := IssueExecTicket(ctx, st, "sess-1", "coord_claim_paths", "hash-abc", 5*time.Second, now)
	if err != nil {
		t.Fatalf("IssueExecTicket: %v", err)
	}

	// Mismatched session/tool/args rejected.
	if err := ConsumeExecTicket(ctx, st, tk.TicketID, "sess-2", "coord_claim_paths", "hash-abc", now.Add(time.Second)); !errors.Is(err, ErrTicketMismatch) {
		t.Fatalf("expected mismatch, got %v", err)
	}
	// Expired rejected.
	if err := ConsumeExecTicket(ctx, st, tk.TicketID, "sess-1", "coord_claim_paths", "hash-abc", now.Add(6*time.Second)); !errors.Is(err, ErrTicketExpired) {
		t.Fatalf("expected expired, got %v", err)
	}
	// Valid single consumption succeeds.
	if err := ConsumeExecTicket(ctx, st, tk.TicketID, "sess-1", "coord_claim_paths", "hash-abc", now.Add(2*time.Second)); err != nil {
		t.Fatalf("expected valid consume, got %v", err)
	}
	// Second consumption rejected.
	if err := ConsumeExecTicket(ctx, st, tk.TicketID, "sess-1", "coord_claim_paths", "hash-abc", now.Add(2*time.Second)); !errors.Is(err, ErrTicketConsumed) {
		t.Fatalf("expected already consumed, got %v", err)
	}

	// Injections ordering: urgent before normal.
	if _, err := EnqueueInjection(ctx, st, "sess-1", "overseer", "normal", "check tests"); err != nil {
		t.Fatalf("enqueue normal: %v", err)
	}
	hasUrgent, err := HasUrgentInjection(ctx, st, "sess-1")
	if err != nil || hasUrgent {
		t.Fatalf("expected no urgent yet, got %v err=%v", hasUrgent, err)
	}
	if _, err := EnqueueInjection(ctx, st, "sess-1", "post_mortem", "urgent", "rollback triggered"); err != nil {
		t.Fatalf("enqueue urgent: %v", err)
	}
	hasUrgent, err = HasUrgentInjection(ctx, st, "sess-1")
	if err != nil || !hasUrgent {
		t.Fatalf("expected urgent=true, got %v err=%v", hasUrgent, err)
	}
	got, err := PopPendingInjections(ctx, st, "sess-1", true)
	if err != nil || len(got) != 2 {
		t.Fatalf("pop injections failed: len=%d err=%v", len(got), err)
	}
	if got[0].Priority != "urgent" || got[1].Priority != "normal" {
		t.Fatalf("expected urgent first, got %+v", got)
	}
	hasUrgent, err = HasUrgentInjection(ctx, st, "sess-1")
	if err != nil || hasUrgent {
		t.Fatalf("expected urgent cleared after pop, got %v err=%v", hasUrgent, err)
	}
}

func TestEventBusNonBlockingFanout(t *testing.T) {
	bus := NewEventBus(2)
	slowCh, unsubSlow := bus.Subscribe(TopicToolEvent)
	defer unsubSlow()
	allCh, unsubAll := bus.Subscribe(TopicAll)
	defer unsubAll()

	for i := 0; i < 10; i++ {
		bus.PublishToolEvent(model.ToolEvent{SessionID: "s1", Seq: int64(i), ToolName: "run_command"})
	}
	if bus.DroppedCount() == 0 {
		t.Fatalf("expected dropped events on full subscriber buffers")
	}
	if len(slowCh) != 2 || len(allCh) != 2 {
		t.Fatalf("expected bounded buffer len 2, got slow=%d all=%d", len(slowCh), len(allCh))
	}
}

func TestManifestGenerators(t *testing.T) {
	cfg := ManifestConfig{
		BinaryPath: "/usr/local/bin/coord-broker",
		SockPath:   "/var/run/coord-broker/brokerd.sock",
		DBPath:     "/var/lib/coord-broker/broker.db",
		Env:        map[string]string{"COORD_ENV": "prod"},
	}

	ld, err := GenerateLaunchDaemonPlist(cfg)
	if err != nil {
		t.Fatalf("GenerateLaunchDaemonPlist: %v", err)
	}
	if !strings.Contains(ld, "<string>_coordbroker</string>") {
		t.Fatalf("LaunchDaemon must drop privileges to _coordbroker: %s", ld)
	}
	if err := xml.Unmarshal([]byte(ld), new(any)); err != nil {
		t.Fatalf("LaunchDaemon invalid XML: %v", err)
	}

	badCfg := cfg
	badCfg.UserName = "root"
	if _, err := GenerateLaunchDaemonPlist(badCfg); err == nil {
		t.Fatalf("LaunchDaemon must refuse root user")
	}

	la, err := GenerateLaunchAgentPlist(cfg)
	if err != nil {
		t.Fatalf("GenerateLaunchAgentPlist: %v", err)
	}
	if err := xml.Unmarshal([]byte(la), new(any)); err != nil {
		t.Fatalf("LaunchAgent invalid XML: %v", err)
	}

	su, err := GenerateSystemdUnit(cfg)
	if err != nil {
		t.Fatalf("GenerateSystemdUnit: %v", err)
	}
	if !strings.Contains(su, "User=coord-broker") || !strings.Contains(su, "NoNewPrivileges=true") {
		t.Fatalf("systemd unit missing hardening: %s", su)
	}
	if _, err := GenerateSystemdUnit(badCfg); err == nil {
		t.Fatalf("systemd unit must refuse root user")
	}
}
