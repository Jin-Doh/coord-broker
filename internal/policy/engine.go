package policy

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	flagKillSwitchState = "kill_switch_state"
	flagPolicyEpoch     = "policy_epoch"
	timeLayout          = "2006-01-02T15:04:05.000000000Z"
)

// Common policy errors.
var (
	ErrInvalidSignature = errors.New("invalid operator_ed25519 signature")
	ErrNonceReplayed    = errors.New("nonce already consumed")
	ErrExpired          = errors.New("signed request expired")
	ErrEpochMismatch    = errors.New("epoch mismatch")
	ErrSafeHaltActive   = errors.New("SAFE_HALT latch is active; ResetSafeHalt required")
	ErrSentinelActive   = errors.New("read-only kill sentinel file present")
	ErrInvalidLevel     = errors.New("invalid kill switch level")
)

// Config configures the policy Engine.
type Config struct {
	OperatorPub  ed25519.PublicKey
	SentinelPath string
	Now          func() time.Time
}

// Engine enforces immutable axioms, kill switch / SAFE_HALT latch, leases, tickets, budgets, and decisions.
type Engine struct {
	st           *store.Store
	operatorPub  ed25519.PublicKey
	sentinelPath string
	now          func() time.Time
}

// New creates a policy Engine backed by st.
func New(st *store.Store, cfg Config) (*Engine, error) {
	if st == nil || st.DB() == nil {
		return nil, errors.New("policy: store is required")
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &Engine{
		st:           st,
		operatorPub:  append(ed25519.PublicKey(nil), cfg.OperatorPub...),
		sentinelPath: strings.TrimSpace(cfg.SentinelPath),
		now:          nowFn,
	}, nil
}

// Now returns the engine clock in UTC.
func (e *Engine) Now() time.Time {
	return e.now().UTC()
}

// KillControlRequest is an operator_ed25519-signed request for Unkill or ResetSafeHalt.
type KillControlRequest struct {
	Action      string    `json:"action"` // unkill | reset_safe_halt
	Nonce       string    `json:"nonce"`
	TargetLevel int       `json:"target_level"`
	KillEpoch   int64     `json:"kill_epoch"`
	Reason      string    `json:"reason,omitempty"`
	IssuedAt    time.Time `json:"issued_at"`
	ExpiresAt   time.Time `json:"expires_at"`
	Ed25519Sig  string    `json:"ed25519_sig"`
}

// SignKillControlRequest signs req with priv (excluding Ed25519Sig).
func SignKillControlRequest(priv ed25519.PrivateKey, req KillControlRequest) (KillControlRequest, error) {
	req.Ed25519Sig = ""
	sig, err := crypto.SignCanonical(priv, req)
	if err != nil {
		return KillControlRequest{}, err
	}
	req.Ed25519Sig = sig
	return req, nil
}

func verifyKillControlSig(pub ed25519.PublicKey, req KillControlRequest) bool {
	sig := req.Ed25519Sig
	if sig == "" {
		return false
	}
	unsigned := req
	unsigned.Ed25519Sig = ""
	return crypto.VerifyCanonical(pub, unsigned, sig)
}

// FormatTimestamp formats t with the fixed 9-digit UTC timestamp layout used across SQLite tables
// so lexicographical comparisons in SQLite are always exact.
func FormatTimestamp(t time.Time) string {
	return t.UTC().Format(timeLayout)
}

func formatTime(t time.Time) string {
	return FormatTimestamp(t)
}

func parseTime(s string) (time.Time, error) {
	if strings.TrimSpace(s) == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, err
	}
	return t.UTC(), nil
}

func isBusyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "SQLITE_BUSY") ||
		strings.Contains(msg, "SQLITE_LOCKED") ||
		strings.Contains(msg, "database is locked")
}

func (e *Engine) withImmediateTx(ctx context.Context, fn func(conn *sql.Conn) error) error {
	conn, err := e.st.DB().Conn(ctx)
	if err != nil {
		return fmt.Errorf("policy acquire sqlite conn: %w", err)
	}
	defer func() { _ = conn.Close() }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err = conn.ExecContext(ctx, "BEGIN IMMEDIATE")
		if err == nil {
			break
		}
		if !isBusyErr(err) || time.Now().After(deadline) {
			return fmt.Errorf("policy begin immediate: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(10+rand.IntN(25)) * time.Millisecond):
		}
	}

	if err := fn(conn); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		return fmt.Errorf("policy commit immediate tx: %w", err)
	}
	return nil
}

func getFlagConn(ctx context.Context, conn *sql.Conn, key string) (string, bool, error) {
	var val string
	err := conn.QueryRowContext(ctx, `SELECT value FROM daemon_flags WHERE key = ?`, key).Scan(&val)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return val, true, nil
}

func setFlagConn(ctx context.Context, conn *sql.Conn, key, val string, now time.Time) error {
	_, err := conn.ExecContext(ctx, `
		INSERT INTO daemon_flags (key, value, updated_at)
		VALUES (?, ?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
		key, val, formatTime(now),
	)
	return err
}

func consumeNonceConn(ctx context.Context, conn *sql.Conn, nonce, purpose string, now, exp time.Time) error {
	nonce = strings.TrimSpace(nonce)
	if nonce == "" {
		return errors.New("nonce is required")
	}
	var existing string
	err := conn.QueryRowContext(ctx, `SELECT nonce FROM consumed_nonces WHERE nonce = ?`, nonce).Scan(&existing)
	if err == nil {
		return ErrNonceReplayed
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("check nonce: %w", err)
	}
	_, err = conn.ExecContext(ctx,
		`INSERT INTO consumed_nonces (nonce, purpose, consumed_at, expires_at) VALUES (?, ?, ?, ?)`,
		nonce, purpose, formatTime(now), formatTime(exp),
	)
	if err != nil {
		if strings.Contains(strings.ToUpper(err.Error()), "UNIQUE") || strings.Contains(strings.ToLower(err.Error()), "constraint") {
			return ErrNonceReplayed
		}
		return fmt.Errorf("insert nonce: %w", err)
	}
	return nil
}

func (e *Engine) sentinelTriggered() bool {
	if e.sentinelPath == "" {
		return false
	}
	_, err := os.Lstat(e.sentinelPath)
	return err == nil
}

func getKillStateConn(ctx context.Context, conn *sql.Conn) (model.KillSwitchState, error) {
	raw, ok, err := getFlagConn(ctx, conn, flagKillSwitchState)
	if err != nil {
		return model.KillSwitchState{}, err
	}
	if !ok || strings.TrimSpace(raw) == "" {
		return model.KillSwitchState{Level: model.KillLevelNone, KillEpoch: 0}, nil
	}
	var ks model.KillSwitchState
	if err := json.Unmarshal([]byte(raw), &ks); err != nil {
		// Fail closed on corrupt kill switch state!
		return model.KillSwitchState{Level: model.KillLevelHardStop, SafeHalt: true, Reason: "corrupt kill_switch_state"}, nil
	}
	return ks, nil
}

func getPolicyEpochConn(ctx context.Context, conn *sql.Conn) (int64, error) {
	raw, ok, err := getFlagConn(ctx, conn, flagPolicyEpoch)
	if err != nil {
		return 0, err
	}
	if !ok || strings.TrimSpace(raw) == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse policy_epoch: %w", err)
	}
	return n, nil
}

// GetKillState returns the effective KillSwitchState including the read-only sentinel override.
func (e *Engine) GetKillState(ctx context.Context) (model.KillSwitchState, error) {
	conn, err := e.st.DB().Conn(ctx)
	if err != nil {
		return model.KillSwitchState{Level: model.KillLevelHardStop, SafeHalt: true}, err
	}
	defer func() { _ = conn.Close() }()
	ks, err := getKillStateConn(ctx, conn)
	if err != nil {
		return model.KillSwitchState{Level: model.KillLevelHardStop, SafeHalt: true}, err
	}
	if e.sentinelTriggered() {
		ks.Level = model.KillLevelHardStop
		ks.Reason = strings.TrimSpace(ks.Reason + " [sentinel:" + e.sentinelPath + "]")
	}
	return ks, nil
}

// GetPolicyEpoch returns the current monotonic policy epoch.
func (e *Engine) GetPolicyEpoch(ctx context.Context) (int64, error) {
	conn, err := e.st.DB().Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close() }()
	return getPolicyEpochConn(ctx, conn)
}

// BumpPolicyEpoch increments and returns the monotonic policy epoch.
func (e *Engine) BumpPolicyEpoch(ctx context.Context) (int64, error) {
	var next int64
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		cur, err := getPolicyEpochConn(ctx, conn)
		if err != nil {
			return err
		}
		next = cur + 1
		return setFlagConn(ctx, conn, flagPolicyEpoch, strconv.FormatInt(next, 10), e.Now())
	})
	return next, err
}

// CheckAllowed enforces KILL_OVERRIDES_ALL for an operation requiring level < requiredMaxExclusive.
// For example, autonomy passes minBlockLevel=model.KillLevelFreezeAutonomy (1),
// mutations pass minBlockLevel=model.KillLevelFreezeMutations (2).
func (e *Engine) CheckAllowed(ctx context.Context, minBlockLevel int) error {
	if e.sentinelTriggered() {
		return fmt.Errorf("%w: %w", ErrKillSwitchOpen, ErrSentinelActive)
	}
	ks, err := e.GetKillState(ctx)
	if err != nil {
		return fmt.Errorf("%w: read state failed: %v", ErrKillSwitchOpen, err)
	}
	if ks.SafeHalt {
		return fmt.Errorf("%w: %w", ErrKillSwitchOpen, ErrSafeHaltActive)
	}
	if ks.Level >= minBlockLevel {
		return fmt.Errorf("%w: level=%d reason=%s", ErrKillSwitchOpen, ks.Level, ks.Reason)
	}
	return nil
}

// TriggerKill escalates the global kill switch (monotonic; cannot lower via TriggerKill).
func (e *Engine) TriggerKill(ctx context.Context, level int, reason, updatedBy string) (model.KillSwitchState, error) {
	if level < model.KillLevelFreezeAutonomy || level > model.KillLevelHardStop {
		return model.KillSwitchState{}, fmt.Errorf("%w: %d", ErrInvalidLevel, level)
	}
	now := e.Now()
	var out model.KillSwitchState
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		cur, err := getKillStateConn(ctx, conn)
		if err != nil {
			return err
		}
		nextLevel := cur.Level
		if level > nextLevel {
			nextLevel = level
		}
		out = model.KillSwitchState{
			Level:     nextLevel,
			KillEpoch: cur.KillEpoch + 1,
			SafeHalt:  cur.SafeHalt,
			Reason:    strings.TrimSpace(reason),
			UpdatedBy: strings.TrimSpace(updatedBy),
			UpdatedAt: now,
		}
		b, err := json.Marshal(out)
		if err != nil {
			return err
		}
		return setFlagConn(ctx, conn, flagKillSwitchState, string(b), now)
	})
	return out, err
}

// LatchSafeHalt permanently engages SAFE_HALT until ResetSafeHalt verifies operator_ed25519 + nonce.
func (e *Engine) LatchSafeHalt(ctx context.Context, reason, updatedBy string) (model.KillSwitchState, error) {
	now := e.Now()
	var out model.KillSwitchState
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		cur, err := getKillStateConn(ctx, conn)
		if err != nil {
			return err
		}
		nextLevel := cur.Level
		if nextLevel < model.KillLevelFreezeMutations {
			nextLevel = model.KillLevelFreezeMutations
		}
		out = model.KillSwitchState{
			Level:     nextLevel,
			KillEpoch: cur.KillEpoch + 1,
			SafeHalt:  true,
			Reason:    strings.TrimSpace(reason),
			UpdatedBy: strings.TrimSpace(updatedBy),
			UpdatedAt: now,
		}
		b, err := json.Marshal(out)
		if err != nil {
			return err
		}
		return setFlagConn(ctx, conn, flagKillSwitchState, string(b), now)
	})
	return out, err
}

// Unkill lowers the kill switch level after verifying operator_ed25519 signature and single-use nonce.
// It refuses to clear SAFE_HALT (use ResetSafeHalt for that).
func (e *Engine) Unkill(ctx context.Context, req KillControlRequest) (model.KillSwitchState, error) {
	if req.Action != "unkill" {
		return model.KillSwitchState{}, errors.New("action must be 'unkill'")
	}
	if req.TargetLevel < model.KillLevelNone || req.TargetLevel > model.KillLevelHardStop {
		return model.KillSwitchState{}, fmt.Errorf("%w: %d", ErrInvalidLevel, req.TargetLevel)
	}
	now := e.Now()
	if req.ExpiresAt.IsZero() || !now.Before(req.ExpiresAt) {
		return model.KillSwitchState{}, ErrExpired
	}
	if !verifyKillControlSig(e.operatorPub, req) {
		return model.KillSwitchState{}, ErrInvalidSignature
	}
	if e.sentinelTriggered() {
		return model.KillSwitchState{}, ErrSentinelActive
	}

	var out model.KillSwitchState
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		cur, err := getKillStateConn(ctx, conn)
		if err != nil {
			return err
		}
		if cur.SafeHalt {
			return ErrSafeHaltActive
		}
		if req.KillEpoch != cur.KillEpoch {
			return fmt.Errorf("%w: got %d want %d", ErrEpochMismatch, req.KillEpoch, cur.KillEpoch)
		}
		if err := consumeNonceConn(ctx, conn, req.Nonce, "unkill", now, req.ExpiresAt); err != nil {
			return err
		}
		out = model.KillSwitchState{
			Level:     req.TargetLevel,
			KillEpoch: cur.KillEpoch + 1,
			SafeHalt:  false,
			Reason:    strings.TrimSpace(req.Reason),
			UpdatedBy: "operator_ed25519",
			UpdatedAt: now,
		}
		b, err := json.Marshal(out)
		if err != nil {
			return err
		}
		return setFlagConn(ctx, conn, flagKillSwitchState, string(b), now)
	})
	return out, err
}

// ResetSafeHalt clears the permanent SAFE_HALT latch after verifying operator_ed25519 signature + single-use nonce.
func (e *Engine) ResetSafeHalt(ctx context.Context, req KillControlRequest) (model.KillSwitchState, error) {
	if req.Action != "reset_safe_halt" {
		return model.KillSwitchState{}, errors.New("action must be 'reset_safe_halt'")
	}
	if req.TargetLevel < model.KillLevelNone || req.TargetLevel > model.KillLevelHardStop {
		return model.KillSwitchState{}, fmt.Errorf("%w: %d", ErrInvalidLevel, req.TargetLevel)
	}
	now := e.Now()
	if req.ExpiresAt.IsZero() || !now.Before(req.ExpiresAt) {
		return model.KillSwitchState{}, ErrExpired
	}
	if !verifyKillControlSig(e.operatorPub, req) {
		return model.KillSwitchState{}, ErrInvalidSignature
	}
	if e.sentinelTriggered() {
		return model.KillSwitchState{}, ErrSentinelActive
	}

	var out model.KillSwitchState
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		cur, err := getKillStateConn(ctx, conn)
		if err != nil {
			return err
		}
		if req.KillEpoch != cur.KillEpoch {
			return fmt.Errorf("%w: got %d want %d", ErrEpochMismatch, req.KillEpoch, cur.KillEpoch)
		}
		if err := consumeNonceConn(ctx, conn, req.Nonce, "reset_safe_halt", now, req.ExpiresAt); err != nil {
			return err
		}
		out = model.KillSwitchState{
			Level:     req.TargetLevel,
			KillEpoch: cur.KillEpoch + 1,
			SafeHalt:  false,
			Reason:    strings.TrimSpace(req.Reason),
			UpdatedBy: "operator_ed25519",
			UpdatedAt: now,
		}
		b, err := json.Marshal(out)
		if err != nil {
			return err
		}
		return setFlagConn(ctx, conn, flagKillSwitchState, string(b), now)
	})
	return out, err
}
