package mvcc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	IntentAddNew     = "ADD_NEW"
	IntentModifyBody = "MODIFY_BODY"
	IntentModifySig  = "MODIFY_SIG"
	IntentDelete     = "DELETE"

	LeaseStateTentative = "tentative"
	LeaseStateCommitted = "committed"

	DefaultTentativeTTL = 30 * time.Second
	DefaultCommittedTTL = 10 * time.Minute

	timeLayout = "2006-01-02T15:04:05.000000000Z"
)

// ErrLeaseConflict is returned when a requested symbol lease conflicts with an active sibling lease.
var ErrLeaseConflict = errors.New("SYMBOL_LEASE_CONFLICT")

// LeaseConflictError describes a conflict between a requested lease and an existing lease.
type LeaseConflictError struct {
	Requested model.SymbolLease
	Existing  model.SymbolLease
	Reason    string
}

func (e *LeaseConflictError) Error() string {
	return fmt.Sprintf("%s: %s on %s (%s) conflicts with %s (%s, %s): %s",
		ErrLeaseConflict.Error(),
		e.Requested.Intent, e.Requested.SymbolID, e.Requested.SessionID,
		e.Existing.SessionID, e.Existing.Intent, e.Existing.SymbolID, e.Reason)
}

func (e *LeaseConflictError) Unwrap() error { return ErrLeaseConflict }

// LeaseStore manages AST symbol-level MVCC leases backed by SQLite symbol_leases.
type LeaseStore struct {
	db  *sql.DB
	Now func() time.Time
}

// NewLeaseStore constructs a LeaseStore using the store's underlying SQLite DB handle.
func NewLeaseStore(st *store.Store) *LeaseStore {
	return &LeaseStore{
		db:  st.DB(),
		Now: func() time.Time { return time.Now().UTC() },
	}
}

func (ls *LeaseStore) now() time.Time {
	if ls.Now != nil {
		return ls.Now().UTC()
	}
	return time.Now().UTC()
}

func formatTime(t time.Time) string {
	return t.UTC().Format(timeLayout)
}

func parseTime(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}
	}
	return t.UTC()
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

func withImmediateTx(ctx context.Context, db *sql.DB, fn func(conn *sql.Conn) error) error {
	if db == nil {
		return errors.New("sqlite db is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire sqlite conn: %w", err)
	}
	defer func() { _ = conn.Close() }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err = conn.ExecContext(ctx, "BEGIN IMMEDIATE")
		if err == nil {
			break
		}
		if !isBusyErr(err) || time.Now().After(deadline) {
			return fmt.Errorf("begin immediate: %w", err)
		}
		wait := time.Duration(10+rand.IntN(25)) * time.Millisecond
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}

	if err := fn(conn); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		return fmt.Errorf("commit immediate tx: %w", err)
	}
	return nil
}

func isFileFallbackID(symID string) bool {
	return strings.HasSuffix(symID, "::file")
}

func symbolParentPrefix(symID string) (string, bool) {
	if idx := strings.Index(symID, "@call:"); idx > 0 {
		return symID[:idx], true
	}
	if idx := strings.Index(symID, "#"); idx > 0 {
		return symID[:idx], true
	}
	return "", false
}

func isDestructiveIntent(intent string) bool {
	return intent == IntentModifySig || intent == IntentDelete
}

func leasesConflict(req, exist model.SymbolLease) (bool, string) {
	if req.SessionID == exist.SessionID {
		return false, ""
	}
	// File-level fallback lock conflicts with everything in the same file.
	if isFileFallbackID(req.SymbolID) || isFileFallbackID(exist.SymbolID) {
		return true, "file-level fallback lock held"
	}

	// Exact same symbol ID.
	if req.SymbolID == exist.SymbolID {
		if isDestructiveIntent(req.Intent) || isDestructiveIntent(exist.Intent) {
			return true, "signature modification or deletion on shared symbol"
		}
		if req.Intent == IntentModifyBody || exist.Intent == IntentModifyBody {
			return true, "concurrent MODIFY_BODY on same symbol"
		}
		// Exact same @call:METHOD:PATH added by two sessions is a duplicate route collision.
		if strings.Contains(req.SymbolID, "@call:") {
			return true, "duplicate call-site addition"
		}
		// Two disjoint hub ADD_NEW declarations with the same bare symbol? Only allow if it's a hub container (no @call: and both ADD_NEW).
		return false, ""
	}

	// Parent/child symbol relationship (e.g. func:Routes vs func:Routes@call:POST:/v1/foo, or type:Foo vs type:Foo#Bar).
	if parent, ok := symbolParentPrefix(req.SymbolID); ok && parent == exist.SymbolID {
		if isDestructiveIntent(exist.Intent) || exist.Intent == IntentModifyBody {
			return true, "parent symbol is being modified or deleted"
		}
		// Both ADD_NEW: disjoint call-site / field addition inside hub function or struct is ALLOWED!
		return false, ""
	}
	if parent, ok := symbolParentPrefix(exist.SymbolID); ok && parent == req.SymbolID {
		if isDestructiveIntent(req.Intent) || req.Intent == IntentModifyBody {
			return true, "child symbol lease exists under modified/deleted parent"
		}
		return false, ""
	}

	return false, ""
}

func validateLease(l model.SymbolLease) error {
	if strings.TrimSpace(l.RepoRoot) == "" ||
		strings.TrimSpace(l.RelPath) == "" ||
		strings.TrimSpace(l.SymbolID) == "" ||
		strings.TrimSpace(l.SessionID) == "" {
		return errors.New("repo_root, rel_path, symbol_id, and session_id are required")
	}
	switch l.Intent {
	case IntentAddNew, IntentModifyBody, IntentModifySig, IntentDelete:
	default:
		return fmt.Errorf("invalid lease intent %q", l.Intent)
	}
	return nil
}

func scanActiveLeases(ctx context.Context, conn *sql.Conn, repoRoot, relPath string, now time.Time) ([]model.SymbolLease, error) {
	rows, err := conn.QueryContext(ctx, `
		SELECT repo_root, rel_path, symbol_id, session_id, intent, sig_hash, state, expires_at
		FROM symbol_leases
		WHERE repo_root = ? AND rel_path = ? AND expires_at > ?
	`, repoRoot, NormalizeRelPath(relPath), formatTime(now))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []model.SymbolLease
	for rows.Next() {
		var l model.SymbolLease
		var exp string
		if err := rows.Scan(&l.RepoRoot, &l.RelPath, &l.SymbolID, &l.SessionID, &l.Intent, &l.SigHash, &l.State, &exp); err != nil {
			return nil, err
		}
		l.ExpiresAt = parseTime(exp)
		out = append(out, l)
	}
	return out, rows.Err()
}

// CheckConflict checks whether req conflicts with any active sibling lease in the same file.
func (ls *LeaseStore) CheckConflict(ctx context.Context, req model.SymbolLease) (*LeaseConflictError, error) {
	req.RelPath = NormalizeRelPath(req.RelPath)
	if err := validateLease(req); err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	conn, err := ls.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()

	active, err := scanActiveLeases(ctx, conn, req.RepoRoot, req.RelPath, ls.now())
	if err != nil {
		return nil, err
	}
	for _, exist := range active {
		if conflict, reason := leasesConflict(req, exist); conflict {
			return &LeaseConflictError{Requested: req, Existing: exist, Reason: reason}, nil
		}
	}
	return nil, nil
}

// AcquireTentative atomically reserves a tentative symbol lease (default 30s TTL) inside BEGIN IMMEDIATE.
func (ls *LeaseStore) AcquireTentative(ctx context.Context, lease model.SymbolLease) (model.SymbolLease, error) {
	lease.RelPath = NormalizeRelPath(lease.RelPath)
	if err := validateLease(lease); err != nil {
		return model.SymbolLease{}, err
	}
	now := ls.now()
	ttl := DefaultTentativeTTL
	if !lease.ExpiresAt.IsZero() && lease.ExpiresAt.After(now) {
		ttl = lease.ExpiresAt.Sub(now)
	}
	lease.State = LeaseStateTentative
	lease.ExpiresAt = now.Add(ttl)

	err := withImmediateTx(ctx, ls.db, func(conn *sql.Conn) error {
		if _, err := conn.ExecContext(ctx, `
			DELETE FROM symbol_leases WHERE repo_root = ? AND rel_path = ? AND expires_at <= ?
		`, lease.RepoRoot, lease.RelPath, formatTime(now)); err != nil {
			return err
		}

		active, err := scanActiveLeases(ctx, conn, lease.RepoRoot, lease.RelPath, now)
		if err != nil {
			return err
		}
		for _, exist := range active {
			if conflict, reason := leasesConflict(lease, exist); conflict {
				return &LeaseConflictError{Requested: lease, Existing: exist, Reason: reason}
			}
		}

		_, err = conn.ExecContext(ctx, `
			INSERT INTO symbol_leases (repo_root, rel_path, symbol_id, session_id, intent, sig_hash, state, expires_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(repo_root, rel_path, symbol_id, session_id) DO UPDATE SET
				intent = excluded.intent,
				sig_hash = excluded.sig_hash,
				state = excluded.state,
				expires_at = excluded.expires_at
		`, lease.RepoRoot, lease.RelPath, lease.SymbolID, lease.SessionID, lease.Intent, lease.SigHash, lease.State, formatTime(lease.ExpiresAt))
		return err
	})
	if err != nil {
		return model.SymbolLease{}, err
	}
	return lease, nil
}

// Commit upgrades an active tentative lease owned by sessionID to committed state.
func (ls *LeaseStore) Commit(ctx context.Context, repoRoot, relPath, symbolID, sessionID, sigHash string, ttl time.Duration) error {
	rel := NormalizeRelPath(relPath)
	if ttl <= 0 {
		ttl = DefaultCommittedTTL
	}
	now := ls.now()
	exp := now.Add(ttl)
	return withImmediateTx(ctx, ls.db, func(conn *sql.Conn) error {
		res, err := conn.ExecContext(ctx, `
			UPDATE symbol_leases
			SET state = ?, sig_hash = ?, expires_at = ?
			WHERE repo_root = ? AND rel_path = ? AND symbol_id = ? AND session_id = ? AND expires_at > ?
		`, LeaseStateCommitted, sigHash, formatTime(exp), repoRoot, rel, symbolID, sessionID, formatTime(now))
		if err != nil {
			return err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 0 {
			return fmt.Errorf("no active lease to commit for %s (%s)", symbolID, sessionID)
		}
		return nil
	})
}

// Release deletes a specific symbol lease held by sessionID.
func (ls *LeaseStore) Release(ctx context.Context, repoRoot, relPath, symbolID, sessionID string) error {
	rel := NormalizeRelPath(relPath)
	return withImmediateTx(ctx, ls.db, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
			DELETE FROM symbol_leases
			WHERE repo_root = ? AND rel_path = ? AND symbol_id = ? AND session_id = ?
		`, repoRoot, rel, symbolID, sessionID)
		return err
	})
}

// ReleaseSession deletes all symbol leases held by sessionID in repoRoot.
func (ls *LeaseStore) ReleaseSession(ctx context.Context, repoRoot, sessionID string) error {
	return withImmediateTx(ctx, ls.db, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
			DELETE FROM symbol_leases WHERE repo_root = ? AND session_id = ?
		`, repoRoot, sessionID)
		return err
	})
}

// ListActive returns all non-expired leases for repoRoot (optionally filtered by relPath).
func (ls *LeaseStore) ListActive(ctx context.Context, repoRoot, relPath string) ([]model.SymbolLease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	conn, err := ls.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()

	if strings.TrimSpace(relPath) != "" {
		return scanActiveLeases(ctx, conn, repoRoot, relPath, ls.now())
	}
	rows, err := conn.QueryContext(ctx, `
		SELECT repo_root, rel_path, symbol_id, session_id, intent, sig_hash, state, expires_at
		FROM symbol_leases
		WHERE repo_root = ? AND expires_at > ?
		ORDER BY rel_path, symbol_id, session_id
	`, repoRoot, formatTime(ls.now()))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []model.SymbolLease
	for rows.Next() {
		var l model.SymbolLease
		var exp string
		if err := rows.Scan(&l.RepoRoot, &l.RelPath, &l.SymbolID, &l.SessionID, &l.Intent, &l.SigHash, &l.State, &exp); err != nil {
			return nil, err
		}
		l.ExpiresAt = parseTime(exp)
		out = append(out, l)
	}
	return out, rows.Err()
}
