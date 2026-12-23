package daemon

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

// RPC roles.
const (
	RoleAgentHook   = "agent_hook"
	RoleAdminSigned = "admin_signed"
)

// Built-in UDS RPC method names.
const (
	MethodPing               = "PING"
	MethodHealthz            = "HEALTHZ"
	MethodIssueExecTicket    = "ISSUE_EXEC_TICKET"
	MethodConsumeExecTicket  = "CONSUME_EXEC_TICKET"
	MethodPublishToolEvent   = "PUBLISH_TOOL_EVENT"
	MethodEnqueueInjection   = "ENQUEUE_INJECTION"
	MethodPopInjections      = "POP_INJECTIONS"
	MethodHasUrgentInjection = "HAS_URGENT_INJECTION"
	MethodClearKillSwitch    = "CLEAR_KILL_SWITCH"
	MethodResetBudget        = "RESET_BUDGET"
)

// AdminAuth errors.
var (
	ErrAdminKeyMissing = errors.New("daemon: operator_ed25519 public key not configured")
	ErrAdminSigMissing = errors.New("daemon: admin signature is required")
	ErrAdminSigInvalid = errors.New("daemon: invalid admin ed25519 signature")
	ErrAdminSigExpired = errors.New("daemon: admin signature expired or invalid timestamp")
	ErrNonceReplayed   = errors.New("daemon: admin nonce already consumed")
)

const (
	maxRPCLineBytes   = 1 << 20 // 1 MiB
	maxAdminSigWindow = 5 * time.Minute
	adminClockSkew    = 10 * time.Second
)

// AdminSignature authenticates privileged RPC calls using operator_ed25519 + a single-use nonce.
// Same-UID peer credentials are NEVER trusted on macOS for privileged actions.
type AdminSignature struct {
	Nonce     string    `json:"nonce"`
	IssuedAt  time.Time `json:"issued_at"`
	ExpiresAt time.Time `json:"expires_at"`
	SigB64    string    `json:"sig"`
}

// RPCRequest is a single JSON-line request sent over the Unix domain socket.
type RPCRequest struct {
	ID        string          `json:"id"`
	Method    string          `json:"method"`
	Role      string          `json:"role"`
	Params    json.RawMessage `json:"params,omitempty"`
	AdminAuth *AdminSignature `json:"admin_auth,omitempty"`
}

// RPCResponse is a single JSON-line response returned over the Unix domain socket.
type RPCResponse struct {
	ID     string          `json:"id"`
	OK     bool            `json:"ok"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
	Code   string          `json:"code,omitempty"`
}

type adminSignedPayload struct {
	Method       string `json:"method"`
	ParamsSHA256 string `json:"params_sha256"`
	Nonce        string `json:"nonce"`
	IssuedAt     string `json:"issued_at"`
	ExpiresAt    string `json:"expires_at"`
}

// SignAdminRequest signs a privileged RPC request with operator_ed25519 private key.
func SignAdminRequest(priv ed25519.PrivateKey, method string, params json.RawMessage, nonce string, issuedAt, expiresAt time.Time) (*AdminSignature, error) {
	if nonce == "" {
		var err error
		nonce, err = crypto.RandomHex(16)
		if err != nil {
			return nil, err
		}
	}
	if issuedAt.IsZero() {
		issuedAt = time.Now().UTC()
	} else {
		issuedAt = issuedAt.UTC()
	}
	if expiresAt.IsZero() {
		expiresAt = issuedAt.Add(60 * time.Second)
	} else {
		expiresAt = expiresAt.UTC()
	}
	payload := adminSignedPayload{
		Method:       strings.ToUpper(strings.TrimSpace(method)),
		ParamsSHA256: crypto.SHA256Hex(canonicalParamsBytes(params)),
		Nonce:        strings.TrimSpace(nonce),
		IssuedAt:     fmtDBTime(issuedAt),
		ExpiresAt:    fmtDBTime(expiresAt),
	}
	sig, err := crypto.SignCanonical(priv, payload)
	if err != nil {
		return nil, err
	}
	return &AdminSignature{
		Nonce:     payload.Nonce,
		IssuedAt:  issuedAt,
		ExpiresAt: expiresAt,
		SigB64:    sig,
	}, nil
}

func canonicalParamsBytes(params json.RawMessage) []byte {
	trimmed := strings.TrimSpace(string(params))
	if trimmed == "" || trimmed == "null" {
		return []byte("{}")
	}
	var generic any
	if err := json.Unmarshal([]byte(trimmed), &generic); err != nil {
		return []byte(trimmed)
	}
	b, err := crypto.CanonicalJSON(generic)
	if err != nil {
		return []byte(trimmed)
	}
	return b
}

// VerifyAdminSignature verifies an operator_ed25519 signature over (method, params, nonce, issued_at, expires_at)
// and atomically consumes the nonce in consumed_nonces so replays are rejected.
func VerifyAdminSignature(
	ctx context.Context,
	st *store.Store,
	operatorPub ed25519.PublicKey,
	method string,
	params json.RawMessage,
	auth *AdminSignature,
	now time.Time,
) error {
	if len(operatorPub) != ed25519.PublicKeySize {
		return ErrAdminKeyMissing
	}
	if auth == nil || strings.TrimSpace(auth.Nonce) == "" || strings.TrimSpace(auth.SigB64) == "" {
		return ErrAdminSigMissing
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	issued := auth.IssuedAt.UTC()
	expires := auth.ExpiresAt.UTC()
	if issued.IsZero() || expires.IsZero() || !expires.After(now) {
		return ErrAdminSigExpired
	}
	if issued.After(now.Add(adminClockSkew)) || expires.Sub(issued) > maxAdminSigWindow {
		return ErrAdminSigExpired
	}

	payload := adminSignedPayload{
		Method:       strings.ToUpper(strings.TrimSpace(method)),
		ParamsSHA256: crypto.SHA256Hex(canonicalParamsBytes(params)),
		Nonce:        strings.TrimSpace(auth.Nonce),
		IssuedAt:     fmtDBTime(issued),
		ExpiresAt:    fmtDBTime(expires),
	}
	if !crypto.VerifyCanonical(operatorPub, payload, auth.SigB64) {
		return ErrAdminSigInvalid
	}

	if st == nil || st.DB() == nil {
		return errors.New("daemon: store is required for nonce replay protection")
	}
	return consumeNonceAtomic(ctx, st.DB(), payload.Nonce, "admin_rpc:"+payload.Method, now, expires)
}

func consumeNonceAtomic(ctx context.Context, db *sql.DB, nonce, purpose string, now, expires time.Time) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire sqlite conn: %w", err)
	}
	defer func() { _ = conn.Close() }()

	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return fmt.Errorf("begin immediate: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(ctx, "ROLLBACK")
		}
	}()

	var existing string
	err = conn.QueryRowContext(ctx, `SELECT nonce FROM consumed_nonces WHERE nonce = ?`, nonce).Scan(&existing)
	if err == nil {
		return ErrNonceReplayed
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("check consumed nonce: %w", err)
	}

	if _, err := conn.ExecContext(
		ctx,
		`INSERT INTO consumed_nonces (nonce, purpose, consumed_at, expires_at) VALUES (?, ?, ?, ?)`,
		nonce, purpose, fmtDBTime(now), fmtDBTime(expires),
	); err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return ErrNonceReplayed
		}
		return fmt.Errorf("insert consumed nonce: %w", err)
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return fmt.Errorf("commit consumed nonce: %w", err)
	}
	committed = true
	return nil
}

// RPCHandler handles a single RPC method invocation.
type RPCHandler func(ctx context.Context, req RPCRequest, peer PeerCred) (any, error)

type handlerEntry struct {
	requireAdmin bool
	fn           RPCHandler
}

// RPCServer serves JSON-line RPC calls over a Unix domain socket with strict RBAC.
type RPCServer struct {
	mu          sync.RWMutex
	handlers    map[string]handlerEntry
	store       *store.Store
	bus         *EventBus
	operatorPub ed25519.PublicKey
	healthFn    func() HealthStatus
	nowFn       func() time.Time
}

// NewRPCServer creates a UDS RPCServer with all built-in handlers registered.
func NewRPCServer(st *store.Store, bus *EventBus, operatorPub ed25519.PublicKey, healthFn func() HealthStatus) *RPCServer {
	s := &RPCServer{
		handlers:    make(map[string]handlerEntry),
		store:       st,
		bus:         bus,
		operatorPub: append(ed25519.PublicKey(nil), operatorPub...),
		healthFn:    healthFn,
		nowFn:       func() time.Time { return time.Now().UTC() },
	}
	s.registerDefaults()
	return s
}

// RegisterHandler adds or overrides an RPC handler. When minRole is RoleAdminSigned,
// operator_ed25519 signature + single-use nonce verification is enforced unconditionally.
func (s *RPCServer) RegisterHandler(method, minRole string, fn RPCHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handlers[strings.ToUpper(strings.TrimSpace(method))] = handlerEntry{
		requireAdmin: minRole == RoleAdminSigned,
		fn:           fn,
	}
}

func (s *RPCServer) now() time.Time {
	if s.nowFn != nil {
		return s.nowFn()
	}
	return time.Now().UTC()
}

func (s *RPCServer) registerDefaults() {
	s.RegisterHandler(MethodPing, RoleAgentHook, func(_ context.Context, _ RPCRequest, peer PeerCred) (any, error) {
		return map[string]any{"pong": true, "peer_uid": peer.UID, "peer_pid": peer.PID}, nil
	})

	s.RegisterHandler(MethodHealthz, RoleAgentHook, func(_ context.Context, _ RPCRequest, _ PeerCred) (any, error) {
		if s.healthFn != nil {
			return s.healthFn(), nil
		}
		return HealthStatus{OK: true, Status: "ok"}, nil
	})

	s.RegisterHandler(MethodIssueExecTicket, RoleAgentHook, func(ctx context.Context, req RPCRequest, _ PeerCred) (any, error) {
		var p struct {
			SessionID string `json:"session_id"`
			ToolName  string `json:"tool_name"`
			ArgsHash  string `json:"args_hash"`
			TTLMS     int64  `json:"ttl_ms"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return nil, fmt.Errorf("decode params: %w", err)
		}
		var ttl time.Duration
		if p.TTLMS > 0 {
			ttl = time.Duration(p.TTLMS) * time.Millisecond
		}
		return IssueExecTicket(ctx, s.store, p.SessionID, p.ToolName, p.ArgsHash, ttl, s.now())
	})

	s.RegisterHandler(MethodConsumeExecTicket, RoleAgentHook, func(ctx context.Context, req RPCRequest, _ PeerCred) (any, error) {
		var p struct {
			TicketID  string `json:"ticket_id"`
			SessionID string `json:"session_id"`
			ToolName  string `json:"tool_name"`
			ArgsHash  string `json:"args_hash"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return nil, fmt.Errorf("decode params: %w", err)
		}
		if err := ConsumeExecTicket(ctx, s.store, p.TicketID, p.SessionID, p.ToolName, p.ArgsHash, s.now()); err != nil {
			return nil, err
		}
		return map[string]bool{"consumed": true}, nil
	})

	s.RegisterHandler(MethodPublishToolEvent, RoleAgentHook, func(_ context.Context, req RPCRequest, _ PeerCred) (any, error) {
		var ev model.ToolEvent
		if err := json.Unmarshal(req.Params, &ev); err != nil {
			return nil, fmt.Errorf("decode tool event: %w", err)
		}
		s.bus.PublishToolEvent(ev)
		return map[string]bool{"published": true}, nil
	})

	s.RegisterHandler(MethodEnqueueInjection, RoleAgentHook, func(ctx context.Context, req RPCRequest, _ PeerCred) (any, error) {
		var p struct {
			SessionID string `json:"session_id"`
			Source    string `json:"source"`
			Priority  string `json:"priority"`
			Body      string `json:"body"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return nil, fmt.Errorf("decode params: %w", err)
		}
		return EnqueueInjection(ctx, s.store, p.SessionID, p.Source, p.Priority, p.Body)
	})

	s.RegisterHandler(MethodPopInjections, RoleAgentHook, func(ctx context.Context, req RPCRequest, _ PeerCred) (any, error) {
		var p struct {
			SessionID     string `json:"session_id"`
			MarkDelivered bool   `json:"mark_delivered"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return nil, fmt.Errorf("decode params: %w", err)
		}
		return PopPendingInjections(ctx, s.store, p.SessionID, p.MarkDelivered)
	})

	s.RegisterHandler(MethodHasUrgentInjection, RoleAgentHook, func(ctx context.Context, req RPCRequest, _ PeerCred) (any, error) {
		var p struct {
			SessionID string `json:"session_id"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return nil, fmt.Errorf("decode params: %w", err)
		}
		urgent, err := HasUrgentInjection(ctx, s.store, p.SessionID)
		if err != nil {
			return nil, err
		}
		return map[string]bool{"urgent": urgent}, nil
	})

	// Privileged admin-only RPCs: MUST pass operator_ed25519 signature + single-use nonce.
	s.RegisterHandler(MethodClearKillSwitch, RoleAdminSigned, func(ctx context.Context, req RPCRequest, _ PeerCred) (any, error) {
		if s.store == nil || s.store.DB() == nil {
			return nil, errors.New("daemon: store is required")
		}
		var p struct {
			Reason string `json:"reason"`
		}
		if len(req.Params) > 0 {
			_ = json.Unmarshal(req.Params, &p)
		}
		now := s.now()
		state := model.KillSwitchState{
			Level:     model.KillLevelNone,
			SafeHalt:  false,
			Reason:    strings.TrimSpace(p.Reason),
			UpdatedBy: "operator_ed25519",
			UpdatedAt: now,
		}
		raw, _ := json.Marshal(state)
		if _, err := s.store.DB().ExecContext(
			ctx,
			`INSERT INTO daemon_flags (key, value, updated_at) VALUES ('kill_switch', ?, ?)
			 ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
			string(raw), fmtDBTime(now),
		); err != nil {
			return nil, fmt.Errorf("clear kill switch flag: %w", err)
		}
		if _, err := s.store.DB().ExecContext(
			ctx,
			`INSERT INTO daemon_flags (key, value, updated_at) VALUES ('safe_halt', 'false', ?)
			 ON CONFLICT(key) DO UPDATE SET value = 'false', updated_at = excluded.updated_at`,
			fmtDBTime(now),
		); err != nil {
			return nil, fmt.Errorf("clear safe_halt flag: %w", err)
		}
		s.bus.PublishHardStop(HardStopEvent{
			Level:       model.KillLevelNone,
			Reason:      state.Reason,
			TriggeredBy: "operator_ed25519",
			Cleared:     true,
		})
		return map[string]any{"cleared": true, "level": model.KillLevelNone}, nil
	})

	s.RegisterHandler(MethodResetBudget, RoleAdminSigned, func(ctx context.Context, req RPCRequest, _ PeerCred) (any, error) {
		if s.store == nil || s.store.DB() == nil {
			return nil, errors.New("daemon: store is required")
		}
		var p struct {
			Scope string `json:"scope"`
		}
		if len(req.Params) > 0 {
			_ = json.Unmarshal(req.Params, &p)
		}
		scope := strings.TrimSpace(p.Scope)
		var res sql.Result
		var err error
		if scope == "" || scope == "all" {
			res, err = s.store.DB().ExecContext(ctx, `DELETE FROM scheduler_budget`)
		} else {
			res, err = s.store.DB().ExecContext(ctx, `DELETE FROM scheduler_budget WHERE scope = ? OR scope LIKE ?`, scope, scope+":%")
		}
		if err != nil {
			return nil, fmt.Errorf("reset scheduler budget: %w", err)
		}
		affected, _ := res.RowsAffected()
		return map[string]any{"reset": true, "scope": scope, "rows_cleared": affected}, nil
	})
}

// Dispatch authorizes and executes a single RPCRequest.
func (s *RPCServer) Dispatch(ctx context.Context, req RPCRequest, peer PeerCred) RPCResponse {
	method := strings.ToUpper(strings.TrimSpace(req.Method))
	s.mu.RLock()
	entry, ok := s.handlers[method]
	s.mu.RUnlock()
	if !ok {
		return RPCResponse{
			ID:    req.ID,
			OK:    false,
			Code:  "METHOD_NOT_FOUND",
			Error: fmt.Sprintf("unknown rpc method %q", req.Method),
		}
	}

	if entry.requireAdmin {
		// Unconditionally verify operator_ed25519 signature + single-use nonce.
		// Never trust req.Role or same-UID peer credentials.
		if err := VerifyAdminSignature(ctx, s.store, s.operatorPub, method, req.Params, req.AdminAuth, s.now()); err != nil {
			code := "UNAUTHORIZED_ADMIN"
			if errors.Is(err, ErrNonceReplayed) {
				code = "NONCE_REPLAYED"
			} else if errors.Is(err, ErrAdminSigExpired) {
				code = "SIGNATURE_EXPIRED"
			}
			return RPCResponse{
				ID:    req.ID,
				OK:    false,
				Code:  code,
				Error: err.Error(),
			}
		}
	}

	result, err := entry.fn(ctx, req, peer)
	if err != nil {
		return RPCResponse{
			ID:    req.ID,
			OK:    false,
			Code:  "RPC_ERROR",
			Error: err.Error(),
		}
	}
	var raw json.RawMessage
	if result != nil {
		b, mErr := json.Marshal(result)
		if mErr != nil {
			return RPCResponse{
				ID:    req.ID,
				OK:    false,
				Code:  "ENCODE_ERROR",
				Error: mErr.Error(),
			}
		}
		raw = b
	}
	return RPCResponse{
		ID:     req.ID,
		OK:     true,
		Result: raw,
	}
}

// ServeConn processes newline-delimited JSON RPC frames on conn until EOF or ctx cancellation.
func (s *RPCServer) ServeConn(ctx context.Context, conn net.Conn) {
	defer func() { _ = conn.Close() }()

	peer, _ := GetPeerCred(conn) // Metadata only; never used for admin auth.
	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 4096), maxRPCLineBytes)
	enc := json.NewEncoder(conn)

	for scanner.Scan() {
		if ctx.Err() != nil {
			return
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var req RPCRequest
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			_ = enc.Encode(RPCResponse{OK: false, Code: "INVALID_JSON", Error: err.Error()})
			continue
		}
		reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		resp := s.Dispatch(reqCtx, req, peer)
		cancel()
		if err := enc.Encode(resp); err != nil {
			return
		}
	}
}

// CallUDS sends a single JSON-line RPCRequest to sockPath and decodes its RPCResponse.
func CallUDS(ctx context.Context, sockPath string, req RPCRequest) (RPCResponse, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", sockPath)
	if err != nil {
		return RPCResponse{}, fmt.Errorf("dial uds %q: %w", sockPath, err)
	}
	defer func() { _ = conn.Close() }()
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	if err := json.NewEncoder(conn).Encode(req); err != nil {
		return RPCResponse{}, fmt.Errorf("send rpc %s: %w", req.Method, err)
	}
	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 4096), maxRPCLineBytes)
	if !scanner.Scan() {
		if err := scanner.Err(); err != nil {
			return RPCResponse{}, fmt.Errorf("read rpc %s: %w", req.Method, err)
		}
		return RPCResponse{}, errors.New("daemon: empty rpc response")
	}
	var resp RPCResponse
	if err := json.Unmarshal(scanner.Bytes(), &resp); err != nil {
		return RPCResponse{}, fmt.Errorf("decode rpc %s: %w", req.Method, err)
	}
	return resp, nil
}
