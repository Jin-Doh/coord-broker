package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

const timeLayout = "2006-01-02T15:04:05.000000000Z"

// Sentinel errors returned by Store operations.
var (
	ErrNotFound     = errors.New("not found")
	ErrSessionBusy  = errors.New("session is already coordinating")
	ErrInvalidRound = errors.New("invalid coordination round")
	ErrThreadClosed = errors.New("coordination thread is closed")
)

// LockConflictError reports that a shared resource lock is held by another session.
type LockConflictError struct {
	Resource     string
	RepoRoot     string
	OwnerSession string
	Reason       string
	ExpiresAt    time.Time
}

func (e *LockConflictError) Error() string {
	return fmt.Sprintf("resource lock conflict on %q (repo %q): held by %s until %s (reason: %s)",
		e.Resource, e.RepoRoot, e.OwnerSession, formatTime(e.ExpiresAt), e.Reason)
}

// Store persists coordination state in a local SQLite database.
type Store struct {
	db *sql.DB
}

// DefaultDBPath returns COORD_BROKER_DB if set, otherwise ~/.local/state/coord-broker/broker.db.
func DefaultDBPath() string {
	if env := strings.TrimSpace(os.Getenv("COORD_BROKER_DB")); env != "" {
		return env
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return filepath.Join(".local", "state", "coord-broker", "broker.db")
	}
	return filepath.Join(home, ".local", "state", "coord-broker", "broker.db")
}

// Open opens or creates the SQLite database at dbPath and ensures the schema exists.
func Open(dbPath string) (*Store, error) {
	if strings.TrimSpace(dbPath) == "" {
		dbPath = DefaultDBPath()
	}

	isMemory := dbPath == ":memory:" || strings.HasPrefix(dbPath, "file::memory:")
	if !isMemory {
		dir := filepath.Dir(dbPath)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("create store dir %q: %w", dir, err)
		}
	}

	dsn := buildDSN(dbPath, isMemory)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %q: %w", dbPath, err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if err := initSchema(db); err != nil {
		_ = db.Close()
		return nil, err
	}

	return &Store{db: db}, nil
}

// Close closes the underlying SQLite database handle.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func buildDSN(dbPath string, isMemory bool) string {
	if isMemory {
		return dbPath
	}
	q := url.Values{}
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "foreign_keys(ON)")
	if strings.Contains(dbPath, "?") {
		return dbPath + "&" + q.Encode()
	}
	return dbPath + "?" + q.Encode()
}

func execWithBusyRetry(db *sql.DB, query string, maxAttempts int) error {
	var err error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if _, err = db.Exec(query); err == nil {
			return nil
		}
		if !isBusyErr(err) {
			return err
		}
		time.Sleep(time.Duration(15+rand.IntN(46)) * time.Millisecond)
	}
	return err
}

func initSchema(db *sql.DB) error {
	if _, err := db.Exec("PRAGMA busy_timeout=5000;"); err != nil {
		return fmt.Errorf("exec %q: %w", "PRAGMA busy_timeout=5000;", err)
	}
	if err := execWithBusyRetry(db, "PRAGMA journal_mode=WAL;", 20); err != nil {
		return fmt.Errorf("exec %q: %w", "PRAGMA journal_mode=WAL;", err)
	}
	if _, err := db.Exec("PRAGMA foreign_keys=ON;"); err != nil {
		return fmt.Errorf("exec %q: %w", "PRAGMA foreign_keys=ON;", err)
	}

	stmts := []string{
		`CREATE TABLE IF NOT EXISTS sessions (
			session_id TEXT PRIMARY KEY,
			repo_root TEXT NOT NULL DEFAULT '',
			worktree_path TEXT NOT NULL DEFAULT '',
			branch TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL DEFAULT '',
			base_commit_sha TEXT NOT NULL DEFAULT '',
			behind_main INTEGER NOT NULL DEFAULT 0,
			status TEXT NOT NULL DEFAULT 'analyzing',
			summary TEXT NOT NULL DEFAULT '',
			claimed_paths_json TEXT NOT NULL DEFAULT '[]',
			claimed_resources_json TEXT NOT NULL DEFAULT '[]',
			delegated_issues_json TEXT NOT NULL DEFAULT '[]',
			pending_external_json TEXT NOT NULL DEFAULT '',
			updated_at TEXT NOT NULL,
			heartbeat_at TEXT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_sessions_repo_status ON sessions(repo_root, status);`,
		`CREATE TABLE IF NOT EXISTS resource_locks (
			repo_root TEXT NOT NULL,
			resource TEXT NOT NULL,
			owner_session TEXT NOT NULL,
			reason TEXT NOT NULL DEFAULT '',
			acquired_at TEXT NOT NULL,
			expires_at TEXT NOT NULL,
			PRIMARY KEY (repo_root, resource)
		);`,
		`CREATE TABLE IF NOT EXISTS coord_threads (
			thread_id TEXT PRIMARY KEY,
			repo_root TEXT NOT NULL DEFAULT '',
			initiator_session TEXT NOT NULL,
			target_session TEXT NOT NULL,
			initiator_prev_status TEXT NOT NULL DEFAULT 'analyzing',
			target_prev_status TEXT NOT NULL DEFAULT 'analyzing',
			status TEXT NOT NULL DEFAULT 'open',
			current_round INTEGER NOT NULL DEFAULT 0,
			lease_expires_at TEXT NOT NULL,
			escalation_summary TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_coord_threads_status_exp ON coord_threads(status, lease_expires_at);`,
		`CREATE TABLE IF NOT EXISTS coord_rounds (
			thread_id TEXT NOT NULL REFERENCES coord_threads(thread_id) ON DELETE CASCADE,
			round INTEGER NOT NULL,
			sender_session TEXT NOT NULL,
			intent TEXT NOT NULL,
			payload_json TEXT NOT NULL DEFAULT '{}',
			created_at TEXT NOT NULL,
			PRIMARY KEY (thread_id, round)
		);`,
		`CREATE TABLE IF NOT EXISTS handoff_jobs (
			id TEXT PRIMARY KEY,
			tenant_id TEXT NOT NULL,
			room_id TEXT NOT NULL DEFAULT '',
			thread_id TEXT NOT NULL DEFAULT '',
			target TEXT NOT NULL,
			payload_json TEXT NOT NULL DEFAULT '{}',
			status TEXT NOT NULL,
			result_json TEXT NOT NULL DEFAULT '',
			local_session_id TEXT NOT NULL DEFAULT '',
			updated_at TEXT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_handoff_jobs_updated ON handoff_jobs(updated_at DESC);`,
		`CREATE TABLE IF NOT EXISTS overseer_notes (
			id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL,
			note TEXT NOT NULL,
			created_at TEXT NOT NULL,
			delivered_at TEXT NOT NULL DEFAULT '',
			acked_at TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE INDEX IF NOT EXISTS idx_overseer_notes_session ON overseer_notes(session_id, acked_at);`,
	}

	for _, stmt := range stmts {
		if err := execWithBusyRetry(db, stmt, 20); err != nil {
			return fmt.Errorf("init schema: %w", err)
		}
	}
	if _, err := db.Exec(`ALTER TABLE sessions ADD COLUMN title TEXT NOT NULL DEFAULT ''`); err != nil {
		if !strings.Contains(strings.ToLower(err.Error()), "duplicate column name") {
			return fmt.Errorf("migrate sessions.title: %w", err)
		}
	}
	return nil
}

func formatTime(t time.Time) string {
	return t.UTC().Format(timeLayout)
}

func parseTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse timestamp %q: %w", s, err)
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

// withImmediateTx executes fn inside a BEGIN IMMEDIATE SQLite transaction with retry on busy.
func (s *Store) withImmediateTx(ctx context.Context, fn func(conn *sql.Conn) error) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire sqlite conn: %w", err)
	}
	defer func() {
		_ = conn.Close()
	}()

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

func normalizeStringSlice(in []string) []string {
	if in == nil {
		return []string{}
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

func normalizeIssuesSlice(in []model.DelegatedIssue) []model.DelegatedIssue {
	if in == nil {
		return []model.DelegatedIssue{}
	}
	out := make([]model.DelegatedIssue, len(in))
	copy(out, in)
	return out
}

func marshalJSONString(v any, fallback string) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	if len(b) == 0 || string(b) == "null" {
		return fallback, nil
	}
	return string(b), nil
}

func normalizeRawJSON(raw json.RawMessage, fallback string) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage(fallback)
	}
	return raw
}

func scanSession(row interface{ Scan(...any) error }) (model.SessionRecord, error) {
	var (
		rec             model.SessionRecord
		claimedPathsStr string
		claimedResStr   string
		issuesStr       string
		pendingStr      string
		updatedStr      string
		heartbeatStr    string
	)
	if err := row.Scan(
		&rec.SessionID,
		&rec.RepoRoot,
		&rec.WorktreePath,
		&rec.Branch,
		&rec.Title,
		&rec.BaseCommitSHA,
		&rec.BehindMain,
		&rec.Status,
		&rec.Summary,
		&claimedPathsStr,
		&claimedResStr,
		&issuesStr,
		&pendingStr,
		&updatedStr,
		&heartbeatStr,
	); err != nil {
		return model.SessionRecord{}, err
	}

	if err := json.Unmarshal([]byte(claimedPathsStr), &rec.ClaimedPaths); err != nil {
		return model.SessionRecord{}, fmt.Errorf("decode claimed_paths for %s: %w", rec.SessionID, err)
	}
	if rec.ClaimedPaths == nil {
		rec.ClaimedPaths = []string{}
	}

	if err := json.Unmarshal([]byte(claimedResStr), &rec.ClaimedResources); err != nil {
		return model.SessionRecord{}, fmt.Errorf("decode claimed_resources for %s: %w", rec.SessionID, err)
	}
	if rec.ClaimedResources == nil {
		rec.ClaimedResources = []string{}
	}

	if err := json.Unmarshal([]byte(issuesStr), &rec.DelegatedIssues); err != nil {
		return model.SessionRecord{}, fmt.Errorf("decode delegated_issues for %s: %w", rec.SessionID, err)
	}
	if rec.DelegatedIssues == nil {
		rec.DelegatedIssues = []model.DelegatedIssue{}
	}

	if strings.TrimSpace(pendingStr) != "" {
		var p model.PendingExternal
		if err := json.Unmarshal([]byte(pendingStr), &p); err != nil {
			return model.SessionRecord{}, fmt.Errorf("decode pending_external for %s: %w", rec.SessionID, err)
		}
		rec.PendingExternal = &p
	}

	var err error
	if rec.UpdatedAt, err = parseTime(updatedStr); err != nil {
		return model.SessionRecord{}, err
	}
	if rec.HeartbeatAt, err = parseTime(heartbeatStr); err != nil {
		return model.SessionRecord{}, err
	}
	return rec, nil
}

const sessionSelectCols = `session_id, repo_root, worktree_path, branch, title, base_commit_sha, behind_main, status, summary, claimed_paths_json, claimed_resources_json, delegated_issues_json, pending_external_json, updated_at, heartbeat_at`

func getSessionLocked(ctx context.Context, conn *sql.Conn, sessionID string) (model.SessionRecord, error) {
	row := conn.QueryRowContext(ctx, `SELECT `+sessionSelectCols+` FROM sessions WHERE session_id = ?`, sessionID)
	rec, err := scanSession(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.SessionRecord{}, ErrNotFound
	}
	return rec, err
}

// UpsertSession creates or replaces a session record, defaulting empty slices to [] and empty status to analyzing.
func (s *Store) UpsertSession(rec model.SessionRecord) (model.SessionRecord, error) {
	rec.SessionID = strings.TrimSpace(rec.SessionID)
	if rec.SessionID == "" {
		return model.SessionRecord{}, errors.New("session_id is required")
	}
	if strings.TrimSpace(rec.Status) == "" {
		rec.Status = model.StatusAnalyzing
	}
	rec.ClaimedPaths = normalizeStringSlice(rec.ClaimedPaths)
	rec.ClaimedResources = normalizeStringSlice(rec.ClaimedResources)
	rec.DelegatedIssues = normalizeIssuesSlice(rec.DelegatedIssues)

	now := time.Now().UTC()
	rec.UpdatedAt = now
	rec.HeartbeatAt = now

	pathsJSON, err := marshalJSONString(rec.ClaimedPaths, "[]")
	if err != nil {
		return model.SessionRecord{}, fmt.Errorf("marshal claimed_paths: %w", err)
	}
	resJSON, err := marshalJSONString(rec.ClaimedResources, "[]")
	if err != nil {
		return model.SessionRecord{}, fmt.Errorf("marshal claimed_resources: %w", err)
	}
	issuesJSON, err := marshalJSONString(rec.DelegatedIssues, "[]")
	if err != nil {
		return model.SessionRecord{}, fmt.Errorf("marshal delegated_issues: %w", err)
	}
	pendingJSON := ""
	if rec.PendingExternal != nil {
		pendingJSON, err = marshalJSONString(rec.PendingExternal, "")
		if err != nil {
			return model.SessionRecord{}, fmt.Errorf("marshal pending_external: %w", err)
		}
	}

	nowStr := formatTime(now)
	ctx := context.Background()
	var saved model.SessionRecord
	err = s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
			INSERT INTO sessions (
				session_id, repo_root, worktree_path, branch, title, base_commit_sha,
				behind_main, status, summary, claimed_paths_json, claimed_resources_json,
				delegated_issues_json, pending_external_json, updated_at, heartbeat_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(session_id) DO UPDATE SET
				repo_root = excluded.repo_root,
				worktree_path = excluded.worktree_path,
				branch = excluded.branch,
				title = CASE
					WHEN excluded.title != '' THEN excluded.title
					ELSE sessions.title
				END,
				base_commit_sha = excluded.base_commit_sha,
				behind_main = excluded.behind_main,
				status = excluded.status,
				summary = excluded.summary,
				claimed_paths_json = excluded.claimed_paths_json,
				claimed_resources_json = excluded.claimed_resources_json,
				delegated_issues_json = excluded.delegated_issues_json,
				pending_external_json = CASE
					WHEN excluded.pending_external_json != '' THEN excluded.pending_external_json
					ELSE sessions.pending_external_json
				END,
				updated_at = excluded.updated_at,
				heartbeat_at = excluded.heartbeat_at`,
			rec.SessionID,
			rec.RepoRoot,
			rec.WorktreePath,
			rec.Branch,
			rec.Title,
			rec.BaseCommitSHA,
			rec.BehindMain,
			rec.Status,
			rec.Summary,
			pathsJSON,
			resJSON,
			issuesJSON,
			pendingJSON,
			nowStr,
			nowStr,
		)
		if err != nil {
			return fmt.Errorf("upsert session %s: %w", rec.SessionID, err)
		}
		saved, err = getSessionLocked(ctx, conn, rec.SessionID)
		return err
	})
	if err != nil {
		return model.SessionRecord{}, err
	}
	return saved, nil
}

// GetSession retrieves a session record by ID.
func (s *Store) GetSession(sessionID string) (model.SessionRecord, error) {
	ctx := context.Background()
	row := s.db.QueryRowContext(ctx, `SELECT `+sessionSelectCols+` FROM sessions WHERE session_id = ?`, sessionID)
	rec, err := scanSession(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.SessionRecord{}, ErrNotFound
	}
	return rec, err
}

// ListActiveSessions auto-expires stale open coordination threads and returns matching sessions.
func (s *Store) ListActiveSessions(repoRoot string, includeDone bool) ([]model.SessionRecord, error) {
	ctx := context.Background()
	var out []model.SessionRecord
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := expireStaleThreadsLocked(ctx, conn, time.Now().UTC()); err != nil {
			return err
		}

		var (
			clauses []string
			args    []any
		)
		if repoRoot != "" {
			clauses = append(clauses, "repo_root = ?")
			args = append(args, repoRoot)
		}
		if !includeDone {
			clauses = append(clauses, "status != ?")
			args = append(args, model.StatusDone)
		}

		query := `SELECT ` + sessionSelectCols + ` FROM sessions`
		if len(clauses) > 0 {
			query += ` WHERE ` + strings.Join(clauses, " AND ")
		}
		query += ` ORDER BY heartbeat_at DESC, session_id ASC`

		rows, err := conn.QueryContext(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("list sessions: %w", err)
		}
		defer func() {
			_ = rows.Close()
		}()

		for rows.Next() {
			rec, err := scanSession(rows)
			if err != nil {
				return err
			}
			out = append(out, rec)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	if out == nil {
		out = []model.SessionRecord{}
	}
	return out, nil
}

// SetPendingExternal updates pending_external_json (nil clears it), creating a minimal session row if absent.
func (s *Store) SetPendingExternal(sessionID string, pending *model.PendingExternal) error {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return errors.New("session_id is required")
	}

	pendingJSON := ""
	if pending != nil {
		var err error
		pendingJSON, err = marshalJSONString(pending, "")
		if err != nil {
			return fmt.Errorf("marshal pending_external: %w", err)
		}
	}

	nowStr := formatTime(time.Now().UTC())
	ctx := context.Background()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
			INSERT INTO sessions (
				session_id, status, pending_external_json, updated_at, heartbeat_at
			) VALUES (?, ?, ?, ?, ?)
			ON CONFLICT(session_id) DO UPDATE SET
				pending_external_json = excluded.pending_external_json,
				updated_at = excluded.updated_at`,
			sessionID, model.StatusAnalyzing, pendingJSON, nowStr, nowStr,
		)
		if err != nil {
			return fmt.Errorf("set pending_external for %s: %w", sessionID, err)
		}
		return nil
	})
}

// TouchHeartbeat creates a minimal session if absent, or updates git metadata and heartbeat_at
// without wiping summary, claimed paths/resources, delegated issues, pending external, or status.
func (s *Store) TouchHeartbeat(sessionID, repoRoot, worktreePath, branch, headSHA string, behindMain int) (model.SessionRecord, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return model.SessionRecord{}, errors.New("session_id is required")
	}

	now := time.Now().UTC()
	nowStr := formatTime(now)
	ctx := context.Background()
	var rec model.SessionRecord

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		existing, err := getSessionLocked(ctx, conn, sessionID)
		if errors.Is(err, ErrNotFound) {
			_, err = conn.ExecContext(ctx, `
				INSERT INTO sessions (
					session_id, repo_root, worktree_path, branch, base_commit_sha,
					behind_main, status, summary, claimed_paths_json, claimed_resources_json,
					delegated_issues_json, pending_external_json, updated_at, heartbeat_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, '', '[]', '[]', '[]', '', ?, ?)`,
				sessionID, repoRoot, worktreePath, branch, headSHA,
				behindMain, model.StatusAnalyzing, nowStr, nowStr,
			)
			if err != nil {
				return fmt.Errorf("insert heartbeat session %s: %w", sessionID, err)
			}
			rec, err = getSessionLocked(ctx, conn, sessionID)
			return err
		}
		if err != nil {
			return err
		}

		newRepo := existing.RepoRoot
		if repoRoot != "" {
			newRepo = repoRoot
		}
		newWT := existing.WorktreePath
		if worktreePath != "" {
			newWT = worktreePath
		}
		newBranch := existing.Branch
		if branch != "" {
			newBranch = branch
		}
		newSHA := existing.BaseCommitSHA
		if headSHA != "" {
			newSHA = headSHA
		}
		newBehind := existing.BehindMain
		if repoRoot != "" || headSHA != "" {
			newBehind = behindMain
		}

		_, err = conn.ExecContext(ctx, `
			UPDATE sessions
			SET repo_root = ?, worktree_path = ?, branch = ?, base_commit_sha = ?, behind_main = ?, heartbeat_at = ?
			WHERE session_id = ?`,
			newRepo, newWT, newBranch, newSHA, newBehind, nowStr, sessionID,
		)
		if err != nil {
			return fmt.Errorf("touch heartbeat %s: %w", sessionID, err)
		}
		rec, err = getSessionLocked(ctx, conn, sessionID)
		return err
	})
	if err != nil {
		return model.SessionRecord{}, err
	}
	return rec, nil
}

// SetSessionTitle updates the human-readable conversation title for sessionID.
func (s *Store) SetSessionTitle(sessionID, title string) error {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return errors.New("session_id is required")
	}
	if _, err := s.db.Exec(
		`UPDATE sessions SET title = ? WHERE session_id = ?`,
		strings.TrimSpace(title), sid,
	); err != nil {
		return fmt.Errorf("set session title %s: %w", sid, err)
	}
	return nil
}

// PruneStaleSessions marks idle, unclaimed analyzing sessions older than staleAfter as done.
// Sessions holding active resource locks or participating in open coordination threads are skipped.
func (s *Store) PruneStaleSessions(staleAfter time.Duration) (int, error) {
	if staleAfter <= 0 {
		return 0, nil
	}
	now := time.Now().UTC()
	cutoffStr := formatTime(now.Add(-staleAfter))
	nowStr := formatTime(now)
	ctx := context.Background()
	var pruned int
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := expireStaleThreadsLocked(ctx, conn, now); err != nil {
			return err
		}
		if err := purgeExpiredLocksLocked(ctx, conn, now); err != nil {
			return err
		}
		res, err := conn.ExecContext(ctx, `
			UPDATE sessions
			SET status = ?, pending_external_json = '', updated_at = ?
			WHERE status = ?
			  AND claimed_paths_json = '[]'
			  AND claimed_resources_json = '[]'
			  AND pending_external_json = ''
			  AND heartbeat_at < ?
			  AND session_id NOT IN (SELECT owner_session FROM resource_locks)
			  AND session_id NOT IN (SELECT initiator_session FROM coord_threads WHERE status = ?)
			  AND session_id NOT IN (SELECT target_session FROM coord_threads WHERE status = ?)`,
			model.StatusDone, nowStr, model.StatusAnalyzing, cutoffStr, model.ThreadOpen, model.ThreadOpen,
		)
		if err != nil {
			return fmt.Errorf("prune stale sessions: %w", err)
		}
		n, _ := res.RowsAffected()
		pruned = int(n)
		return nil
	})
	return pruned, err
}

func purgeExpiredLocksLocked(ctx context.Context, conn *sql.Conn, now time.Time) error {
	if _, err := conn.ExecContext(ctx, `DELETE FROM resource_locks WHERE expires_at <= ?`, formatTime(now)); err != nil {
		return fmt.Errorf("purge expired locks: %w", err)
	}
	return nil
}

func scanResourceLock(row interface{ Scan(...any) error }) (model.ResourceLock, error) {
	var (
		lock       model.ResourceLock
		acqStr     string
		expiresStr string
	)
	if err := row.Scan(&lock.RepoRoot, &lock.Resource, &lock.OwnerSession, &lock.Reason, &acqStr, &expiresStr); err != nil {
		return model.ResourceLock{}, err
	}
	var err error
	if lock.AcquiredAt, err = parseTime(acqStr); err != nil {
		return model.ResourceLock{}, err
	}
	if lock.ExpiresAt, err = parseTime(expiresStr); err != nil {
		return model.ResourceLock{}, err
	}
	return lock, nil
}

// AcquireResourceLock acquires or renews an exclusive lease on (repoRoot, resource).
// Returns *LockConflictError if held by a different session.
func (s *Store) AcquireResourceLock(repoRoot, resource, ownerSession, reason string, ttl time.Duration) (model.ResourceLock, error) {
	resource = strings.TrimSpace(resource)
	ownerSession = strings.TrimSpace(ownerSession)
	if resource == "" {
		return model.ResourceLock{}, errors.New("resource is required")
	}
	if ownerSession == "" {
		return model.ResourceLock{}, errors.New("owner_session is required")
	}
	if ttl <= 0 {
		ttl = model.DefaultLeaseTTL
	}

	now := time.Now().UTC()
	exp := now.Add(ttl)
	ctx := context.Background()
	var out model.ResourceLock

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := purgeExpiredLocksLocked(ctx, conn, now); err != nil {
			return err
		}
		row := conn.QueryRowContext(ctx,
			`SELECT repo_root, resource, owner_session, reason, acquired_at, expires_at
			 FROM resource_locks WHERE repo_root = ? AND resource = ?`,
			repoRoot, resource,
		)
		existing, err := scanResourceLock(row)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("check lock %q: %w", resource, err)
		}
		if err == nil && existing.OwnerSession != ownerSession {
			return &LockConflictError{
				Resource:     existing.Resource,
				RepoRoot:     existing.RepoRoot,
				OwnerSession: existing.OwnerSession,
				Reason:       existing.Reason,
				ExpiresAt:    existing.ExpiresAt,
			}
		}

		_, err = conn.ExecContext(ctx, `
			INSERT INTO resource_locks (repo_root, resource, owner_session, reason, acquired_at, expires_at)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT(repo_root, resource) DO UPDATE SET
				owner_session = excluded.owner_session,
				reason = excluded.reason,
				acquired_at = excluded.acquired_at,
				expires_at = excluded.expires_at`,
			repoRoot, resource, ownerSession, reason, formatTime(now), formatTime(exp),
		)
		if err != nil {
			return fmt.Errorf("upsert lock %q: %w", resource, err)
		}
		out = model.ResourceLock{
			RepoRoot:     repoRoot,
			Resource:     resource,
			OwnerSession: ownerSession,
			Reason:       reason,
			AcquiredAt:   now,
			ExpiresAt:    exp,
		}
		return nil
	})
	if err != nil {
		return model.ResourceLock{}, err
	}
	return out, nil
}

// ReleaseResourceLock releases a lock if owned by ownerSession or already expired.
// Returns ErrNotFound if no matching lock exists.
func (s *Store) ReleaseResourceLock(repoRoot, resource, ownerSession string) error {
	resource = strings.TrimSpace(resource)
	ownerSession = strings.TrimSpace(ownerSession)
	now := time.Now().UTC()
	ctx := context.Background()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		row := conn.QueryRowContext(ctx,
			`SELECT repo_root, resource, owner_session, reason, acquired_at, expires_at
			 FROM resource_locks WHERE repo_root = ? AND resource = ?`,
			repoRoot, resource,
		)
		existing, err := scanResourceLock(row)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read lock %q: %w", resource, err)
		}
		if existing.ExpiresAt.After(now) && existing.OwnerSession != ownerSession {
			return &LockConflictError{
				Resource:     existing.Resource,
				RepoRoot:     existing.RepoRoot,
				OwnerSession: existing.OwnerSession,
				Reason:       existing.Reason,
				ExpiresAt:    existing.ExpiresAt,
			}
		}
		if _, err := conn.ExecContext(ctx, `DELETE FROM resource_locks WHERE repo_root = ? AND resource = ?`, repoRoot, resource); err != nil {
			return fmt.Errorf("delete lock %q: %w", resource, err)
		}
		return nil
	})
}

// MarkSessionDone transitions a session to status="done" and clears pending_external.
func (s *Store) MarkSessionDone(sessionID string) (model.SessionRecord, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return model.SessionRecord{}, errors.New("session_id is required")
	}
	now := time.Now().UTC()
	ctx := context.Background()
	var out model.SessionRecord
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		res, err := conn.ExecContext(ctx,
			`UPDATE sessions SET status = ?, pending_external_json = '', updated_at = ? WHERE session_id = ?`,
			model.StatusDone, formatTime(now), sessionID,
		)
		if err != nil {
			return fmt.Errorf("mark session done %q: %w", sessionID, err)
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			return ErrNotFound
		}
		out, err = getSessionLocked(ctx, conn, sessionID)
		return err
	})
	if err != nil {
		return model.SessionRecord{}, err
	}
	return out, nil
}

// ForceReleaseResourceLock removes a lock regardless of owner (used by explicit UI manual override).
func (s *Store) ForceReleaseResourceLock(repoRoot, resource string) error {
	repoRoot = strings.TrimSpace(repoRoot)
	resource = strings.TrimSpace(resource)
	if resource == "" {
		return errors.New("resource is required")
	}
	ctx := context.Background()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		res, err := conn.ExecContext(ctx,
			`DELETE FROM resource_locks WHERE repo_root = ? AND resource = ?`,
			repoRoot, resource,
		)
		if err != nil {
			return fmt.Errorf("force release lock %q: %w", resource, err)
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

// GetResourceLock purges expired locks and returns the lock for (repoRoot, resource), or (nil, nil) if free.
func (s *Store) GetResourceLock(repoRoot, resource string) (*model.ResourceLock, error) {
	ctx := context.Background()
	var out *model.ResourceLock
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := purgeExpiredLocksLocked(ctx, conn, time.Now().UTC()); err != nil {
			return err
		}
		row := conn.QueryRowContext(ctx,
			`SELECT repo_root, resource, owner_session, reason, acquired_at, expires_at
			 FROM resource_locks WHERE repo_root = ? AND resource = ?`,
			repoRoot, resource,
		)
		lock, err := scanResourceLock(row)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("get lock %q: %w", resource, err)
		}
		out = &lock
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ListResourceLocks purges expired locks and returns all active locks (filtered by repoRoot if non-empty).
func (s *Store) ListResourceLocks(repoRoot string) ([]model.ResourceLock, error) {
	ctx := context.Background()
	var out []model.ResourceLock
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := purgeExpiredLocksLocked(ctx, conn, time.Now().UTC()); err != nil {
			return err
		}
		query := `SELECT repo_root, resource, owner_session, reason, acquired_at, expires_at FROM resource_locks`
		var args []any
		if repoRoot != "" {
			query += ` WHERE repo_root = ?`
			args = append(args, repoRoot)
		}
		query += ` ORDER BY repo_root ASC, resource ASC`

		rows, err := conn.QueryContext(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("list locks: %w", err)
		}
		defer func() {
			_ = rows.Close()
		}()
		for rows.Next() {
			lock, err := scanResourceLock(rows)
			if err != nil {
				return err
			}
			out = append(out, lock)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	if out == nil {
		out = []model.ResourceLock{}
	}
	return out, nil
}

// UpsertHandoffJob inserts or updates a handoff job record.
func (s *Store) UpsertHandoffJob(job model.HandoffJob) error {
	job.ID = strings.TrimSpace(job.ID)
	if job.ID == "" {
		return errors.New("handoff job id is required")
	}
	if job.UpdatedAt.IsZero() {
		job.UpdatedAt = time.Now().UTC()
	}
	payload := string(normalizeRawJSON(job.Payload, "{}"))
	result := ""
	if len(job.Result) > 0 {
		result = string(job.Result)
	}

	ctx := context.Background()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
			INSERT INTO handoff_jobs (
				id, tenant_id, room_id, thread_id, target, payload_json, status, result_json, local_session_id, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				tenant_id = excluded.tenant_id,
				room_id = excluded.room_id,
				thread_id = excluded.thread_id,
				target = excluded.target,
				payload_json = excluded.payload_json,
				status = excluded.status,
				result_json = excluded.result_json,
				local_session_id = excluded.local_session_id,
				updated_at = excluded.updated_at`,
			job.ID, job.TenantID, job.RoomID, job.ThreadID, job.Target,
			payload, job.Status, result, job.LocalSessionID, formatTime(job.UpdatedAt),
		)
		if err != nil {
			return fmt.Errorf("upsert handoff job %s: %w", job.ID, err)
		}
		return nil
	})
}

func scanHandoffJob(row interface{ Scan(...any) error }) (model.HandoffJob, error) {
	var (
		job        model.HandoffJob
		payloadStr string
		resultStr  string
		updatedStr string
	)
	if err := row.Scan(
		&job.ID, &job.TenantID, &job.RoomID, &job.ThreadID, &job.Target,
		&payloadStr, &job.Status, &resultStr, &job.LocalSessionID, &updatedStr,
	); err != nil {
		return model.HandoffJob{}, err
	}
	job.Payload = json.RawMessage(payloadStr)
	if resultStr != "" {
		job.Result = json.RawMessage(resultStr)
	}
	var err error
	if job.UpdatedAt, err = parseTime(updatedStr); err != nil {
		return model.HandoffJob{}, err
	}
	return job, nil
}

// GetHandoffJob retrieves a handoff job by ID.
func (s *Store) GetHandoffJob(id string) (model.HandoffJob, error) {
	ctx := context.Background()
	row := s.db.QueryRowContext(ctx, `
		SELECT id, tenant_id, room_id, thread_id, target, payload_json, status, result_json, local_session_id, updated_at
		FROM handoff_jobs WHERE id = ?`, id)
	job, err := scanHandoffJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.HandoffJob{}, ErrNotFound
	}
	return job, err
}

// ListHandoffJobs returns the most recently updated handoff jobs.
func (s *Store) ListHandoffJobs(limit int) ([]model.HandoffJob, error) {
	if limit <= 0 {
		limit = 50
	}
	ctx := context.Background()
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, tenant_id, room_id, thread_id, target, payload_json, status, result_json, local_session_id, updated_at
		FROM handoff_jobs ORDER BY updated_at DESC, id ASC LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("list handoff jobs: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	var out []model.HandoffJob
	for rows.Next() {
		job, err := scanHandoffJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, job)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if out == nil {
		out = []model.HandoffJob{}
	}
	return out, nil
}
