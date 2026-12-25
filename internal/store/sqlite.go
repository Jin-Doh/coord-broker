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
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	_ "modernc.org/sqlite"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
)

const (
	timeLayout    = "2006-01-02T15:04:05.000000000Z"
	schemaVersion = 8
)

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

// OpenReadOnly opens an existing SQLite database in read-only mode (no DDL, no write lock).
func OpenReadOnly(dbPath string) (*Store, error) {
	if strings.TrimSpace(dbPath) == "" {
		dbPath = DefaultDBPath()
	}
	if _, err := os.Stat(dbPath); err != nil {
		return nil, fmt.Errorf("open readonly %q: %w", dbPath, err)
	}
	q := url.Values{}
	q.Add("mode", "ro")
	q.Add("_pragma", "query_only(ON)")
	q.Add("_pragma", "busy_timeout(200)")
	dsn := "file:" + dbPath + "?" + q.Encode()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite readonly %q: %w", dbPath, err)
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	return &Store{db: db}, nil
}

// DB exposes the underlying *sql.DB handle for specialized kernel packages within the same daemon.
func (s *Store) DB() *sql.DB {
	if s == nil {
		return nil
	}
	return s.db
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
	// Fast-path (V6 fix): skip DDL storm on every hook invocation once schemaVersion matches.
	var curVer int
	if err := db.QueryRow("PRAGMA user_version;").Scan(&curVer); err == nil && curVer >= schemaVersion {
		if _, err := db.Exec("PRAGMA foreign_keys=ON;"); err != nil {
			return fmt.Errorf("exec %q: %w", "PRAGMA foreign_keys=ON;", err)
		}
		return nil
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
			touched_paths_json TEXT NOT NULL DEFAULT '[]',
			claimed_resources_json TEXT NOT NULL DEFAULT '[]',
			delegated_issues_json TEXT NOT NULL DEFAULT '[]',
			pending_external_json TEXT NOT NULL DEFAULT '',
			run_state TEXT NOT NULL DEFAULT '',
			last_active_at TEXT NOT NULL DEFAULT '',
			parent_conversation_id TEXT NOT NULL DEFAULT '',
			not_found_strikes INTEGER NOT NULL DEFAULT 0,
			last_not_found_at TEXT NOT NULL DEFAULT '',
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
		`CREATE INDEX IF NOT EXISTS idx_handoff_jobs_status ON handoff_jobs(status, updated_at DESC);`,
		`CREATE TABLE IF NOT EXISTS overseer_notes (
			id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL,
			note TEXT NOT NULL,
			created_at TEXT NOT NULL,
			delivered_at TEXT NOT NULL DEFAULT '',
			acked_at TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE INDEX IF NOT EXISTS idx_overseer_notes_session ON overseer_notes(session_id, acked_at);`,
		// --- Phase 1-3 Unified Kernel Tables ---
		`CREATE TABLE IF NOT EXISTS exec_tickets (
			ticket_id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL,
			tool_name TEXT NOT NULL,
			args_hash TEXT NOT NULL,
			expires_at TEXT NOT NULL,
			consumed_at TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE TABLE IF NOT EXISTS invariants (
			id TEXT PRIMARY KEY,
			fingerprint TEXT NOT NULL,
			repo_root TEXT NOT NULL,
			owner_session TEXT NOT NULL,
			origin_node_id TEXT NOT NULL DEFAULT '',
			authority_class TEXT NOT NULL DEFAULT 'session_ephemeral',
			source TEXT NOT NULL DEFAULT 'session_declared',
			state TEXT NOT NULL DEFAULT 'shadow',
			tier TEXT NOT NULL DEFAULT 'T0',
			severity TEXT NOT NULL DEFAULT 'warn',
			kind TEXT NOT NULL,
			target_globs_json TEXT NOT NULL DEFAULT '["**"]',
			exclude_globs_json TEXT NOT NULL DEFAULT '["**/*_test.go"]',
			prefilter_tokens_json TEXT NOT NULL DEFAULT '[]',
			spec_json TEXT NOT NULL DEFAULT '{}',
			predicate_hash TEXT NOT NULL DEFAULT '',
			witness_json TEXT NOT NULL DEFAULT '{}',
			incident_ref TEXT NOT NULL DEFAULT '',
			graduated_ref TEXT NOT NULL DEFAULT '',
			true_hits INTEGER NOT NULL DEFAULT 0,
			override_hits INTEGER NOT NULL DEFAULT 0,
			expires_at TEXT NOT NULL,
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL,
			UNIQUE(repo_root, fingerprint)
		);`,
		`CREATE TABLE IF NOT EXISTS invariant_subjects (
			invariant_id TEXT NOT NULL REFERENCES invariants(id) ON DELETE CASCADE,
			repo_root TEXT NOT NULL,
			subject_key TEXT NOT NULL,
			polarity TEXT NOT NULL,
			value_key TEXT NOT NULL,
			PRIMARY KEY (invariant_id, subject_key, polarity, value_key)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_inv_subj_lookup ON invariant_subjects(repo_root, subject_key);`,
		`CREATE TABLE IF NOT EXISTS invariant_overrides (
			invariant_id TEXT NOT NULL,
			verified_session_id TEXT NOT NULL,
			file_path TEXT NOT NULL DEFAULT '',
			tree_oid TEXT NOT NULL DEFAULT '',
			reason TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS invariant_alerts (
			id TEXT PRIMARY KEY,
			repo_root TEXT NOT NULL,
			session_id TEXT NOT NULL,
			invariant_id TEXT NOT NULL,
			shadow_id TEXT NOT NULL DEFAULT '',
			severity TEXT NOT NULL,
			file_path TEXT NOT NULL DEFAULT '',
			detail_json TEXT NOT NULL DEFAULT '{}',
			delivered_at TEXT NOT NULL DEFAULT '',
			resolved_at TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_inv_alerts_unread ON invariant_alerts(session_id, resolved_at, delivered_at);`,
		`CREATE TABLE IF NOT EXISTS repo_immunity_meta (
			repo_root TEXT PRIMARY KEY,
			immunity_epoch INTEGER NOT NULL DEFAULT 0,
			updated_at TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS signed_proofs (
			proof_id TEXT PRIMARY KEY,
			repo_root TEXT NOT NULL,
			tree_oid TEXT NOT NULL,
			invariant_id TEXT NOT NULL,
			predicate_hash TEXT NOT NULL,
			exit_code INTEGER NOT NULL,
			payload_json TEXT NOT NULL,
			ed25519_sig TEXT NOT NULL,
			expires_at TEXT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_signed_proofs_lookup ON signed_proofs(repo_root, tree_oid, invariant_id);`,
		`CREATE TABLE IF NOT EXISTS sleep_tickets (
			ticket_id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL,
			repo_root TEXT NOT NULL DEFAULT '',
			state TEXT NOT NULL,
			predicate_mode TEXT NOT NULL DEFAULT 'ANY',
			predicate_json TEXT NOT NULL DEFAULT '{}',
			resume_prompt TEXT NOT NULL DEFAULT '',
			allow_baton_respawn INTEGER NOT NULL DEFAULT 1,
			idempotency_key TEXT NOT NULL UNIQUE,
			fence_epoch INTEGER NOT NULL DEFAULT 1,
			wait_attached INTEGER NOT NULL DEFAULT 0,
			wait_pid INTEGER NOT NULL DEFAULT 0,
			trigger_payload_json TEXT NOT NULL DEFAULT '',
			wake_mode TEXT NOT NULL DEFAULT '',
			successor_session_id TEXT NOT NULL DEFAULT '',
			attempt_count INTEGER NOT NULL DEFAULT 0,
			max_attempts INTEGER NOT NULL DEFAULT 3,
			expires_at TEXT NOT NULL,
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL,
			dispatched_at TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE TABLE IF NOT EXISTS session_telemetry (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			session_id TEXT NOT NULL,
			seq INTEGER NOT NULL,
			ts_ms INTEGER NOT NULL,
			tool_name TEXT NOT NULL,
			payload_json TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS scheduler_budget (
			scope TEXT PRIMARY KEY,
			window_start TEXT NOT NULL,
			count_15m INTEGER NOT NULL DEFAULT 0,
			count_24h INTEGER NOT NULL DEFAULT 0,
			tokens_24h INTEGER NOT NULL DEFAULT 0,
			updated_at TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS session_injections (
			id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL,
			source TEXT NOT NULL,
			priority TEXT NOT NULL DEFAULT 'normal',
			body TEXT NOT NULL,
			created_at TEXT NOT NULL,
			delivered_at TEXT NOT NULL DEFAULT '',
			acked_at TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE INDEX IF NOT EXISTS idx_session_injections_open ON session_injections(session_id, acked_at, priority);`,
		`CREATE TABLE IF NOT EXISTS checkpoints (
			ckpt_id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL,
			repo_root TEXT NOT NULL,
			worktree_path TEXT NOT NULL,
			parent_ckpt_id TEXT NOT NULL DEFAULT '',
			kind TEXT NOT NULL,
			trigger_tool TEXT NOT NULL DEFAULT '',
			trigger_cmd_hash TEXT NOT NULL DEFAULT '',
			git_head_sha TEXT NOT NULL DEFAULT '',
			git_branch TEXT NOT NULL DEFAULT '',
			shadow_tree_sha TEXT NOT NULL DEFAULT '',
			staged_tree_sha TEXT NOT NULL DEFAULT '',
			cow_dir TEXT NOT NULL DEFAULT '',
			db_backups_json TEXT NOT NULL DEFAULT '[]',
			health_state TEXT NOT NULL DEFAULT 'unknown',
			health_probe_cmd TEXT NOT NULL DEFAULT '',
			rollback_scope TEXT NOT NULL DEFAULT 'local_worktree_and_local_sqlite_only',
			pinned INTEGER NOT NULL DEFAULT 0,
			bytes_estimated INTEGER NOT NULL DEFAULT 0,
			created_at TEXT NOT NULL,
			expires_at TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS tool_executions (
			exec_id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL,
			ckpt_id TEXT NOT NULL DEFAULT '',
			tool_name TEXT NOT NULL,
			risk_tier INTEGER NOT NULL DEFAULT 0,
			cmd_hash TEXT NOT NULL DEFAULT '',
			cmd_summary TEXT NOT NULL DEFAULT '',
			exit_code INTEGER NOT NULL DEFAULT 0,
			error_sig TEXT NOT NULL DEFAULT '',
			regression_score REAL NOT NULL DEFAULT 0,
			created_at TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS action_approvals (
			approval_id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL,
			cmd_hash TEXT NOT NULL,
			cwd TEXT NOT NULL,
			ast_summary TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'pending',
			verdict_json TEXT NOT NULL DEFAULT '',
			granted_by TEXT NOT NULL DEFAULT '',
			expires_at TEXT NOT NULL,
			created_at TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS consumed_nonces (
			nonce TEXT PRIMARY KEY,
			purpose TEXT NOT NULL DEFAULT '',
			consumed_at TEXT NOT NULL,
			expires_at TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS symbol_leases (
			repo_root TEXT NOT NULL,
			rel_path TEXT NOT NULL,
			symbol_id TEXT NOT NULL,
			session_id TEXT NOT NULL,
			intent TEXT NOT NULL,
			sig_hash TEXT NOT NULL,
			state TEXT NOT NULL,
			expires_at TEXT NOT NULL,
			PRIMARY KEY (repo_root, rel_path, symbol_id, session_id)
		);`,
		`CREATE TABLE IF NOT EXISTS sequence_allocators (
			repo_root TEXT NOT NULL,
			namespace TEXT NOT NULL,
			high_water_mark INTEGER NOT NULL DEFAULT 0,
			updated_at TEXT NOT NULL,
			PRIMARY KEY (repo_root, namespace)
		);`,
		`CREATE TABLE IF NOT EXISTS sequence_leases (
			repo_root TEXT NOT NULL,
			namespace TEXT NOT NULL,
			seq_num INTEGER NOT NULL,
			session_id TEXT NOT NULL,
			slug TEXT NOT NULL,
			rel_path TEXT NOT NULL,
			state TEXT NOT NULL,
			expires_at TEXT NOT NULL,
			PRIMARY KEY (repo_root, namespace, seq_num)
		);`,
		`CREATE TABLE IF NOT EXISTS ship_items (
			item_id TEXT PRIMARY KEY,
			repo_root TEXT NOT NULL,
			session_id TEXT NOT NULL,
			branch TEXT NOT NULL,
			pinned_sha TEXT NOT NULL,
			base_sha TEXT NOT NULL DEFAULT '',
			mr_iid INTEGER NOT NULL DEFAULT 0,
			state TEXT NOT NULL,
			priority TEXT NOT NULL DEFAULT 'normal',
			migration_json TEXT NOT NULL DEFAULT '',
			regen_hooks_json TEXT NOT NULL DEFAULT '[]',
			deploy_targets_json TEXT NOT NULL DEFAULT '[]',
			live_proof_json TEXT NOT NULL DEFAULT '{}',
			touched_files_json TEXT NOT NULL DEFAULT '[]',
			train_id TEXT NOT NULL DEFAULT '',
			ejection_count INTEGER NOT NULL DEFAULT 0,
			fault_ticket_json TEXT NOT NULL DEFAULT '',
			enqueued_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS ship_deps (
			item_id TEXT NOT NULL,
			depends_on_item_id TEXT NOT NULL,
			dep_kind TEXT NOT NULL,
			PRIMARY KEY (item_id, depends_on_item_id)
		);`,
		`CREATE TABLE IF NOT EXISTS ship_trains (
			train_id TEXT PRIMARY KEY,
			repo_root TEXT NOT NULL,
			epoch INTEGER NOT NULL,
			base_main_sha TEXT NOT NULL,
			train_branch TEXT NOT NULL,
			train_head_sha TEXT NOT NULL DEFAULT '',
			final_tree_oid TEXT NOT NULL DEFAULT '',
			train_mr_iid INTEGER NOT NULL DEFAULT 0,
			pipeline_id INTEGER NOT NULL DEFAULT 0,
			image_digest TEXT NOT NULL DEFAULT '',
			state TEXT NOT NULL,
			member_order_json TEXT NOT NULL DEFAULT '[]',
			bisect_state_json TEXT NOT NULL DEFAULT '',
			lease_owner TEXT NOT NULL DEFAULT '',
			lease_expires_at TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS ship_events (
			seq INTEGER PRIMARY KEY AUTOINCREMENT,
			repo_root TEXT NOT NULL,
			train_id TEXT NOT NULL DEFAULT '',
			item_id TEXT NOT NULL DEFAULT '',
			session_id TEXT NOT NULL DEFAULT '',
			event_type TEXT NOT NULL,
			payload_json TEXT NOT NULL DEFAULT '{}',
			created_at TEXT NOT NULL,
			dispatched_at TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE TABLE IF NOT EXISTS flaky_signatures (
			repo_root TEXT NOT NULL,
			fail_sig TEXT NOT NULL,
			first_seen_at TEXT NOT NULL,
			expires_at TEXT NOT NULL,
			PRIMARY KEY (repo_root, fail_sig)
		);`,
		`CREATE TABLE IF NOT EXISTS mesh_leases (
			lease_key TEXT PRIMARY KEY,
			owner_node TEXT NOT NULL,
			owner_session TEXT NOT NULL,
			fence_token INTEGER NOT NULL,
			policy_epoch INTEGER NOT NULL DEFAULT 0,
			ttl_ms INTEGER NOT NULL,
			issued_at_utc TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS sync_events (
			seq INTEGER PRIMARY KEY AUTOINCREMENT,
			origin_node TEXT NOT NULL,
			entity TEXT NOT NULL,
			pk TEXT NOT NULL,
			hlc_ts INTEGER NOT NULL,
			op TEXT NOT NULL,
			payload_json TEXT NOT NULL DEFAULT '{}',
			sig TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE TABLE IF NOT EXISTS healing_jobs (
			job_id TEXT PRIMARY KEY,
			incident_id TEXT NOT NULL,
			fingerprint TEXT NOT NULL,
			repo_uid TEXT NOT NULL,
			service TEXT NOT NULL DEFAULT '',
			tier TEXT NOT NULL DEFAULT 'L0',
			state TEXT NOT NULL,
			owner_node TEXT NOT NULL DEFAULT '',
			fence_token INTEGER NOT NULL DEFAULT 0,
			worker_session_id TEXT NOT NULL DEFAULT '',
			qa_session_id TEXT NOT NULL DEFAULT '',
			head_sha TEXT NOT NULL DEFAULT '',
			diff_tree_hash TEXT NOT NULL DEFAULT '',
			qa_verdict_json TEXT NOT NULL DEFAULT '',
			retry_count INTEGER NOT NULL DEFAULT 0,
			spawn_depth INTEGER NOT NULL DEFAULT 0,
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS decision_queue (
			decision_id TEXT PRIMARY KEY,
			kind TEXT NOT NULL,
			tier TEXT NOT NULL,
			repo_uid TEXT NOT NULL DEFAULT '',
			session_id TEXT NOT NULL DEFAULT '',
			job_id TEXT NOT NULL DEFAULT '',
			head_sha TEXT NOT NULL DEFAULT '',
			diff_tree_hash TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL,
			evidence_json TEXT NOT NULL DEFAULT '{}',
			status TEXT NOT NULL DEFAULT 'pending',
			note TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL DEFAULT '',
			expires_at TEXT NOT NULL DEFAULT '',
			hit_count INTEGER NOT NULL DEFAULT 1,
			resolved_at TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE INDEX IF NOT EXISTS idx_decision_queue_status_repo_created ON decision_queue(status, repo_uid, created_at);`,
		`CREATE INDEX IF NOT EXISTS idx_decision_queue_l3_lookup ON decision_queue(kind, status, session_id, diff_tree_hash);`,
		`CREATE TABLE IF NOT EXISTS autonomy_budgets (
			scope TEXT PRIMARY KEY,
			auto_prs_hour INTEGER NOT NULL DEFAULT 0,
			max_auto_prs_hour INTEGER NOT NULL DEFAULT 3,
			auto_deploys_l1_day INTEGER NOT NULL DEFAULT 0,
			auto_deploys_l2_day INTEGER NOT NULL DEFAULT 0,
			tokens_used_day INTEGER NOT NULL DEFAULT 0,
			max_tokens_day INTEGER NOT NULL DEFAULT 1500000,
			active_healers INTEGER NOT NULL DEFAULT 0,
			max_active_healers INTEGER NOT NULL DEFAULT 2,
			window_reset_at TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS daemon_flags (
			key TEXT PRIMARY KEY,
			value TEXT NOT NULL,
			updated_at TEXT NOT NULL
		);`,
		// --- Native Traceknot Goal Contract & Proof-Carrying Verification Tables ---
		`CREATE TABLE IF NOT EXISTS session_goals (
			goal_id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL,
			repo_root TEXT NOT NULL DEFAULT '',
			worktree_path TEXT NOT NULL DEFAULT '',
			branch TEXT NOT NULL DEFAULT '',
			summary TEXT NOT NULL DEFAULT '',
			assurance TEXT NOT NULL DEFAULT 'local',
			state TEXT NOT NULL DEFAULT 'locked',
			contract_hash TEXT NOT NULL,
			basis_json TEXT NOT NULL DEFAULT '[]',
			obligations_json TEXT NOT NULL DEFAULT '[]',
			last_verdict TEXT NOT NULL DEFAULT 'INCOMPLETE',
			last_snapshot_id TEXT NOT NULL DEFAULT '',
			last_head_sha TEXT NOT NULL DEFAULT '',
			last_run_id TEXT NOT NULL DEFAULT '',
			last_verified_at TEXT NOT NULL DEFAULT '',
			unlocked_by TEXT NOT NULL DEFAULT '',
			unlock_reason TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_session_goals_session_state ON session_goals(session_id, state, updated_at DESC);`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_session_goals_one_locked ON session_goals(session_id) WHERE state = 'locked';`,
		`CREATE INDEX IF NOT EXISTS idx_session_goals_repo_state ON session_goals(repo_root, state, updated_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_session_goals_repo_branch_state ON session_goals(repo_root, branch, state);`,
		`CREATE TABLE IF NOT EXISTS goal_verifications (
			run_id TEXT PRIMARY KEY,
			goal_id TEXT NOT NULL REFERENCES session_goals(goal_id) ON DELETE CASCADE,
			session_id TEXT NOT NULL,
			contract_hash TEXT NOT NULL,
			snapshot_id TEXT NOT NULL,
			head_sha TEXT NOT NULL DEFAULT '',
			verified_worktree_path TEXT NOT NULL DEFAULT '',
			verified_branch TEXT NOT NULL DEFAULT '',
			worktree_clean INTEGER NOT NULL DEFAULT 0,
			assurance TEXT NOT NULL DEFAULT 'local',
			qa_verdict TEXT NOT NULL,
			release_ready INTEGER NOT NULL DEFAULT 0,
			observations_json TEXT NOT NULL DEFAULT '[]',
			evaluations_json TEXT NOT NULL DEFAULT '[]',
			outcomes_json TEXT NOT NULL DEFAULT '[]',
			open_defect_ids_json TEXT NOT NULL DEFAULT '[]',
			accepted_risk_ids_json TEXT NOT NULL DEFAULT '[]',
			rationale TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_goal_verifications_goal ON goal_verifications(goal_id, created_at DESC);`,
		`CREATE TABLE IF NOT EXISTS goal_defects (
			defect_id TEXT PRIMARY KEY,
			goal_id TEXT NOT NULL REFERENCES session_goals(goal_id) ON DELETE CASCADE,
			snapshot_id TEXT NOT NULL DEFAULT '',
			summary TEXT NOT NULL,
			basis_ids_json TEXT NOT NULL DEFAULT '[]',
			obligation_id TEXT NOT NULL DEFAULT '',
			evidence_id TEXT NOT NULL DEFAULT '',
			expected TEXT NOT NULL DEFAULT '',
			actual TEXT NOT NULL DEFAULT '',
			severity TEXT NOT NULL DEFAULT 'S2',
			priority TEXT NOT NULL DEFAULT 'P1',
			status TEXT NOT NULL DEFAULT 'NEW',
			owner TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_goal_defects_goal_status ON goal_defects(goal_id, status);`,
		`CREATE TABLE IF NOT EXISTS goal_risk_acceptances (
			acceptance_id TEXT PRIMARY KEY,
			goal_id TEXT NOT NULL REFERENCES session_goals(goal_id) ON DELETE CASCADE,
			target_id TEXT NOT NULL,
			approved_by TEXT NOT NULL,
			reason TEXT NOT NULL,
			mitigation TEXT NOT NULL,
			expires_at TEXT NOT NULL,
			created_at TEXT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_goal_risk_acc_goal ON goal_risk_acceptances(goal_id);`,
		`CREATE TABLE IF NOT EXISTS goal_external_evidence (
			evidence_id TEXT PRIMARY KEY,
			goal_id TEXT NOT NULL REFERENCES session_goals(goal_id) ON DELETE CASCADE,
			obligation_id TEXT NOT NULL,
			snapshot_id TEXT NOT NULL,
			producer_kind TEXT NOT NULL,
			producer_identity TEXT NOT NULL,
			independence TEXT NOT NULL,
			exec_kind TEXT NOT NULL,
			exec_identity TEXT NOT NULL,
			exit_status TEXT NOT NULL,
			verdict TEXT NOT NULL,
			summary TEXT NOT NULL,
			artifacts_json TEXT NOT NULL DEFAULT '[]',
			content_hash TEXT NOT NULL DEFAULT '',
			observed_at TEXT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_goal_ext_ev_goal ON goal_external_evidence(goal_id, obligation_id, observed_at DESC);`,
		// --- Official agentapi Auto-Wake Transactional Outbox & Opt-Out Preferences ---
		`CREATE TABLE IF NOT EXISTS wakeup_events (
			event_id TEXT PRIMARY KEY,
			thread_id TEXT NOT NULL,
			round INTEGER NOT NULL,
			repo_root TEXT NOT NULL DEFAULT '',
			sender_session TEXT NOT NULL,
			recipient_session TEXT NOT NULL,
			intent TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL DEFAULT '',
			message TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL,
			skip_reason TEXT NOT NULL DEFAULT '',
			error_text TEXT NOT NULL DEFAULT '',
			attempt_count INTEGER NOT NULL DEFAULT 0,
			created_at TEXT NOT NULL,
			dispatched_at TEXT NOT NULL DEFAULT '',
			updated_at TEXT NOT NULL,
			UNIQUE(thread_id, round, recipient_session)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_wakeup_events_status ON wakeup_events(status, created_at);`,
		`CREATE INDEX IF NOT EXISTS idx_wakeup_events_recipient ON wakeup_events(recipient_session, status, dispatched_at);`,
		`CREATE TABLE IF NOT EXISTS wakeup_prefs (
			session_id TEXT PRIMARY KEY,
			enabled INTEGER NOT NULL DEFAULT 1,
			reason TEXT NOT NULL DEFAULT '',
			updated_at TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS pair_path_waivers (
			waiver_id TEXT PRIMARY KEY,
			repo_root TEXT NOT NULL,
			session_a TEXT NOT NULL,
			session_b TEXT NOT NULL,
			path_prefix TEXT NOT NULL,
			reason TEXT NOT NULL DEFAULT '',
			granted_by TEXT NOT NULL DEFAULT 'control-room',
			expires_at TEXT NOT NULL,
			revoked_at TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_pair_path_waivers_lookup ON pair_path_waivers(repo_root, session_a, session_b, expires_at);`,
		// --- Schema v8: Bounded Hook Friction Telemetry ---
		`CREATE TABLE IF NOT EXISTS hook_denials (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			session_id TEXT NOT NULL DEFAULT '',
			repo_root TEXT NOT NULL DEFAULT '',
			hook_event TEXT NOT NULL DEFAULT '',
			rule TEXT NOT NULL DEFAULT '',
			target TEXT NOT NULL DEFAULT '',
			reason TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_hook_denials_created_rule ON hook_denials(created_at, rule);`,
		`CREATE INDEX IF NOT EXISTS idx_hook_denials_repo_created ON hook_denials(repo_root, created_at);`,
	}

	for _, stmt := range stmts {
		if err := execWithBusyRetry(db, stmt, 20); err != nil {
			return fmt.Errorf("init schema: %w", err)
		}
	}
	migrations := []struct {
		name string
		stmt string
	}{
		{"sessions.title", `ALTER TABLE sessions ADD COLUMN title TEXT NOT NULL DEFAULT ''`},
		{"sessions.touched_paths_json", `ALTER TABLE sessions ADD COLUMN touched_paths_json TEXT NOT NULL DEFAULT '[]'`},
		{"sessions.run_state", `ALTER TABLE sessions ADD COLUMN run_state TEXT NOT NULL DEFAULT ''`},
		{"sessions.last_active_at", `ALTER TABLE sessions ADD COLUMN last_active_at TEXT NOT NULL DEFAULT ''`},
		{"sessions.host_id", `ALTER TABLE sessions ADD COLUMN host_id TEXT NOT NULL DEFAULT ''`},
		{"sessions.project_id", `ALTER TABLE sessions ADD COLUMN project_id TEXT NOT NULL DEFAULT ''`},
		{"sessions.environment_id", `ALTER TABLE sessions ADD COLUMN environment_id TEXT NOT NULL DEFAULT ''`},
		{"sessions.lineage_id", `ALTER TABLE sessions ADD COLUMN lineage_id TEXT NOT NULL DEFAULT ''`},
		{"sessions.generation", `ALTER TABLE sessions ADD COLUMN generation INTEGER NOT NULL DEFAULT 0`},
		{"sessions.t0_dirty_unverified", `ALTER TABLE sessions ADD COLUMN t0_dirty_unverified INTEGER NOT NULL DEFAULT 0`},
		{"sessions.parent_conversation_id", `ALTER TABLE sessions ADD COLUMN parent_conversation_id TEXT NOT NULL DEFAULT ''`},
		{"sessions.not_found_strikes", `ALTER TABLE sessions ADD COLUMN not_found_strikes INTEGER NOT NULL DEFAULT 0`},
		{"sessions.last_not_found_at", `ALTER TABLE sessions ADD COLUMN last_not_found_at TEXT NOT NULL DEFAULT ''`},
		{"resource_locks.scope", `ALTER TABLE resource_locks ADD COLUMN scope TEXT NOT NULL DEFAULT 'local'`},
		{"resource_locks.fencing_epoch", `ALTER TABLE resource_locks ADD COLUMN fencing_epoch INTEGER NOT NULL DEFAULT 0`},
		{"session_goals.worktree_path", `ALTER TABLE session_goals ADD COLUMN worktree_path TEXT NOT NULL DEFAULT ''`},
		{"goal_verifications.verified_worktree_path", `ALTER TABLE goal_verifications ADD COLUMN verified_worktree_path TEXT NOT NULL DEFAULT ''`},
		{"goal_verifications.verified_branch", `ALTER TABLE goal_verifications ADD COLUMN verified_branch TEXT NOT NULL DEFAULT ''`},
		{"decision_queue.updated_at", `ALTER TABLE decision_queue ADD COLUMN updated_at TEXT NOT NULL DEFAULT ''`},
		{"decision_queue.expires_at", `ALTER TABLE decision_queue ADD COLUMN expires_at TEXT NOT NULL DEFAULT ''`},
		{"decision_queue.hit_count", `ALTER TABLE decision_queue ADD COLUMN hit_count INTEGER NOT NULL DEFAULT 1`},
	}
	for _, m := range migrations {
		if err := execWithBusyRetry(db, m.stmt, 20); err != nil {
			if !strings.Contains(strings.ToLower(err.Error()), "duplicate column name") {
				return fmt.Errorf("migrate %s: %w", m.name, err)
			}
		}
	}
	if err := execWithBusyRetry(db, fmt.Sprintf("PRAGMA user_version = %d;", schemaVersion), 20); err != nil {
		return fmt.Errorf("set schema user_version: %w", err)
	}
	return nil
}

func formatTime(t time.Time) string {
	return t.UTC().Format(timeLayout)
}

func canonicalPath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	abs, err := filepath.Abs(p)
	if err == nil {
		p = abs
	}
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		p = resolved
	}
	return filepath.Clean(p)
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

// WithImmediateTx executes fn inside a BEGIN IMMEDIATE SQLite transaction with retry on SQLITE_BUSY.
func (s *Store) WithImmediateTx(ctx context.Context, fn func(conn *sql.Conn) error) error {
	return s.withImmediateTx(ctx, fn)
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
		touchedPathsStr string
		claimedResStr   string
		issuesStr       string
		pendingStr      string
		runStateStr     string
		lastActiveStr   string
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
		&touchedPathsStr,
		&claimedResStr,
		&issuesStr,
		&pendingStr,
		&runStateStr,
		&lastActiveStr,
		&rec.ParentConversationID,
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

	if strings.TrimSpace(touchedPathsStr) != "" {
		if err := json.Unmarshal([]byte(touchedPathsStr), &rec.TouchedPaths); err != nil {
			return model.SessionRecord{}, fmt.Errorf("decode touched_paths for %s: %w", rec.SessionID, err)
		}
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

	rec.RunState = runStateStr
	if strings.TrimSpace(lastActiveStr) != "" {
		t, err := parseTime(lastActiveStr)
		if err != nil {
			return model.SessionRecord{}, err
		}
		rec.LastActiveAt = &t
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

const sessionSelectCols = `session_id, repo_root, worktree_path, branch, title, base_commit_sha, behind_main, status, summary, claimed_paths_json, touched_paths_json, claimed_resources_json, delegated_issues_json, pending_external_json, run_state, last_active_at, parent_conversation_id, updated_at, heartbeat_at`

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
				delegated_issues_json, pending_external_json, parent_conversation_id, updated_at, heartbeat_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(session_id) DO UPDATE SET
				repo_root = excluded.repo_root,
				worktree_path = excluded.worktree_path,
				branch = excluded.branch,
				title = CASE
					WHEN excluded.title != '' THEN excluded.title
					ELSE sessions.title
				END,
				base_commit_sha = CASE
					WHEN excluded.base_commit_sha != '' THEN excluded.base_commit_sha
					ELSE sessions.base_commit_sha
				END,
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
				parent_conversation_id = CASE
					WHEN excluded.parent_conversation_id != '' THEN excluded.parent_conversation_id
					ELSE sessions.parent_conversation_id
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
			strings.TrimSpace(rec.ParentConversationID),
			nowStr,
			nowStr,
		)
		if err != nil {
			return fmt.Errorf("upsert session %s: %w", rec.SessionID, err)
		}
		if rec.Status == model.StatusDone {
			if err := supersedePassedGoalsForSessionLocked(ctx, conn, rec.SessionID, nowStr); err != nil {
				return err
			}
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

// ListActiveSessions returns matching sessions using a pure read query (V6 fix: no write lock on reads).
func (s *Store) ListActiveSessions(repoRoot string, includeDone bool) ([]model.SessionRecord, error) {
	ctx := context.Background()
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

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list sessions: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	out := make([]model.SessionRecord, 0)
	for rows.Next() {
		rec, err := scanSession(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// SweepExpired cleans up expired coordination threads, resource locks, nonces, and exec tickets.
// Intended to be called by the daemon background loop or explicit write paths, never on hot reads.
func (s *Store) SweepExpired(now time.Time) error {
	ctx := context.Background()
	nowStr := formatTime(now)
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := expireStaleThreadsLocked(ctx, conn, now); err != nil {
			return err
		}
		if err := purgeExpiredLocksLocked(ctx, conn, now); err != nil {
			return err
		}
		_, _ = conn.ExecContext(ctx, `DELETE FROM exec_tickets WHERE expires_at <= ?`, nowStr)
		_, _ = conn.ExecContext(ctx, `DELETE FROM consumed_nonces WHERE expires_at <= ?`, nowStr)
		return nil
	})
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

		exRepo := canonicalPath(existing.RepoRoot)
		inRepo := canonicalPath(repoRoot)
		exWT := canonicalPath(existing.WorktreePath)
		inWT := canonicalPath(worktreePath)

		preserveLinkedWT := false
		if exWT != "" && exRepo != "" && exWT != exRepo {
			sameRepo := inRepo == "" || inRepo == exRepo
			incomingIsMain := inWT == "" || (inRepo != "" && inWT == inRepo) || inWT == exRepo
			if sameRepo && incomingIsMain && exWT != inWT {
				if _, statErr := os.Stat(existing.WorktreePath); statErr == nil {
					preserveLinkedWT = true
				}
			}
		}

		if preserveLinkedWT {
			_, err = conn.ExecContext(ctx,
				`UPDATE sessions SET heartbeat_at = ? WHERE session_id = ?`,
				nowStr, sessionID,
			)
			if err != nil {
				return fmt.Errorf("touch heartbeat %s: %w", sessionID, err)
			}
			rec, err = getSessionLocked(ctx, conn, sessionID)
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
		branchSwitched := false
		if branch != "" {
			if existing.Branch != "" && existing.Branch != branch {
				branchSwitched = true
			}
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

		if branchSwitched {
			// Reset historical touched_paths on branch switch so already-merged files do not
			// permanently block sibling sessions in Option A conflict checks.
			_, err = conn.ExecContext(ctx, `
				UPDATE sessions
				SET repo_root = ?, worktree_path = ?, branch = ?, base_commit_sha = ?, behind_main = ?,
				    touched_paths_json = '[]', heartbeat_at = ?
				WHERE session_id = ?`,
				newRepo, newWT, newBranch, newSHA, newBehind, nowStr, sessionID,
			)
		} else {
			_, err = conn.ExecContext(ctx, `
				UPDATE sessions
				SET repo_root = ?, worktree_path = ?, branch = ?, base_commit_sha = ?, behind_main = ?, heartbeat_at = ?
				WHERE session_id = ?`,
				newRepo, newWT, newBranch, newSHA, newBehind, nowStr, sessionID,
			)
		}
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

// SetSessionParent records the parent Antigravity conversation ID for sessionID.
func (s *Store) SetSessionParent(sessionID, parentID string) error {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return errors.New("session_id is required")
	}
	ctx := context.Background()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if _, err := conn.ExecContext(ctx,
			`UPDATE sessions SET parent_conversation_id = ? WHERE session_id = ?`,
			strings.TrimSpace(parentID), sid,
		); err != nil {
			return fmt.Errorf("set session parent %s: %w", sid, err)
		}
		return nil
	})
}

const maxTouchedPaths = 200

func normalizeTouchedPath(p string) string {
	p = strings.TrimSpace(strings.ReplaceAll(p, "\\", "/"))
	p = strings.TrimPrefix(p, "./")
	p = strings.Trim(p, "/")
	if p == "" {
		return ""
	}
	cleaned := path.Clean(p)
	if cleaned == "." || cleaned == "" || strings.HasPrefix(cleaned, "..") {
		return ""
	}
	return cleaned
}

// RecordTouchedPath records an auto-observed file edit path for sessionID,
// refreshes heartbeat_at and git metadata, and promotes analyzing sessions to implementing.
// Sessions already marked StatusDone are preserved as StatusDone with empty touched_paths
// so late PostToolUse events cannot resurrect completed sessions; callers must use
// ReopenSessionIfDone or UpsertSession explicitly to resume a done session.
func (s *Store) RecordTouchedPath(sessionID, repoRoot, worktreePath, branch, headSHA string, behindMain int, relPath string) error {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return errors.New("session_id is required")
	}
	normPath := normalizeTouchedPath(relPath)
	if normPath == "" {
		return nil
	}

	now := time.Now().UTC()
	nowStr := formatTime(now)
	ctx := context.Background()

	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		existing, err := getSessionLocked(ctx, conn, sessionID)
		if errors.Is(err, ErrNotFound) {
			touchedJSON, mErr := marshalJSONString([]string{normPath}, "[]")
			if mErr != nil {
				return fmt.Errorf("marshal touched_paths: %w", mErr)
			}
			_, err = conn.ExecContext(ctx, `
				INSERT INTO sessions (
					session_id, repo_root, worktree_path, branch, base_commit_sha,
					behind_main, status, summary, claimed_paths_json, touched_paths_json,
					claimed_resources_json, delegated_issues_json, pending_external_json,
					updated_at, heartbeat_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, '', '[]', ?, '[]', '[]', '', ?, ?)`,
				sessionID, repoRoot, worktreePath, branch, headSHA,
				behindMain, model.StatusImplementing, touchedJSON, nowStr, nowStr,
			)
			if err != nil {
				return fmt.Errorf("insert touched session %s: %w", sessionID, err)
			}
			return nil
		}
		if err != nil {
			return err
		}
		if existing.Status == model.StatusDone {
			return nil
		}

		branchSwitched := branch != "" && existing.Branch != "" && existing.Branch != branch
		set := make(map[string]struct{}, len(existing.TouchedPaths)+1)
		merged := make([]string, 0, len(existing.TouchedPaths)+1)
		if !branchSwitched {
			for _, p := range existing.TouchedPaths {
				np := normalizeTouchedPath(p)
				if np == "" {
					continue
				}
				if _, ok := set[np]; !ok {
					set[np] = struct{}{}
					merged = append(merged, np)
				}
			}
		}
		if _, ok := set[normPath]; !ok {
			if len(merged) >= maxTouchedPaths {
				merged = append(merged[len(merged)-maxTouchedPaths+1:], normPath)
			} else {
				merged = append(merged, normPath)
			}
		}
		sort.Strings(merged)
		touchedJSON, err := marshalJSONString(merged, "[]")
		if err != nil {
			return fmt.Errorf("marshal touched_paths for %s: %w", sessionID, err)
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
		newStatus := existing.Status
		if newStatus == "" || newStatus == model.StatusAnalyzing {
			newStatus = model.StatusImplementing
		}

		_, err = conn.ExecContext(ctx, `
			UPDATE sessions
			SET repo_root = ?, worktree_path = ?, branch = ?, base_commit_sha = ?, behind_main = ?,
			    status = ?, touched_paths_json = ?, updated_at = ?, heartbeat_at = ?
			WHERE session_id = ?`,
			newRepo, newWT, newBranch, newSHA, newBehind,
			newStatus, touchedJSON, nowStr, nowStr, sessionID,
		)
		if err != nil {
			return fmt.Errorf("record touched path %s: %w", sessionID, err)
		}
		return nil
	})
}

// UpdateSessionRuntimeState updates optional title, Antigravity run_state, and last_active_at
// without altering heartbeat_at or updated_at.
func (s *Store) UpdateSessionRuntimeState(sessionID, title, runState string, lastActiveAt time.Time) error {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return errors.New("session_id is required")
	}
	var (
		sets []string
		args []any
	)
	if t := strings.TrimSpace(title); t != "" {
		sets = append(sets, "title = ?")
		args = append(args, t)
	}
	if rs := strings.TrimSpace(runState); rs != "" {
		sets = append(sets, "run_state = ?")
		args = append(args, rs)
	}
	if !lastActiveAt.IsZero() {
		sets = append(sets, "last_active_at = ?")
		args = append(args, formatTime(lastActiveAt))
	}
	if len(sets) == 0 {
		return nil
	}
	args = append(args, sid)
	query := `UPDATE sessions SET ` + strings.Join(sets, ", ") + ` WHERE session_id = ?`
	if _, err := s.db.Exec(query, args...); err != nil {
		return fmt.Errorf("update runtime state %s: %w", sid, err)
	}
	return nil
}

// AncientPendingExternalTTL is the age threshold after which an idle session's
// pending_external marker is treated as stale/abandoned and cleared during pruning.
const AncientPendingExternalTTL = 12 * time.Hour

// RecordNotFoundStrike persists a 404 strike for sessionID in SQLite.
// Subsequent strikes are counted only once minSpacing has elapsed since last_not_found_at
// (when minSpacing > 0) so brief LS restart bursts do not cause premature pruning.
func (s *Store) RecordNotFoundStrike(sessionID string, now time.Time, strikeLimit int, minSpacing time.Duration) (shouldPrune bool, strikes int, err error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return false, 0, errors.New("session_id is required")
	}
	if strikeLimit <= 0 {
		strikeLimit = 3
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowStr := formatTime(now)
	ctx := context.Background()
	err = s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var (
			curStrikes int
			lastStr    string
		)
		rowErr := conn.QueryRowContext(ctx,
			`SELECT not_found_strikes, last_not_found_at FROM sessions WHERE session_id = ?`,
			sid,
		).Scan(&curStrikes, &lastStr)
		if errors.Is(rowErr, sql.ErrNoRows) {
			return ErrNotFound
		}
		if rowErr != nil {
			return fmt.Errorf("read not_found_strikes for %s: %w", sid, rowErr)
		}

		if curStrikes > 0 && minSpacing > 0 && strings.TrimSpace(lastStr) != "" {
			if lastAt, pErr := parseTime(lastStr); pErr == nil && now.Sub(lastAt) < minSpacing {
				strikes = curStrikes
				shouldPrune = curStrikes >= strikeLimit
				return nil
			}
		}

		curStrikes++
		if _, uErr := conn.ExecContext(ctx,
			`UPDATE sessions SET not_found_strikes = ?, last_not_found_at = ? WHERE session_id = ?`,
			curStrikes, nowStr, sid,
		); uErr != nil {
			return fmt.Errorf("update not_found_strikes for %s: %w", sid, uErr)
		}
		strikes = curStrikes
		shouldPrune = curStrikes >= strikeLimit
		return nil
	})
	return shouldPrune, strikes, err
}

// ClearNotFoundStrike resets persisted 404 strikes for sessionID.
func (s *Store) ClearNotFoundStrike(sessionID string) error {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil
	}
	var (
		curStrikes int
		lastStr    string
	)
	if err := s.db.QueryRow(
		`SELECT not_found_strikes, last_not_found_at FROM sessions WHERE session_id = ?`,
		sid,
	).Scan(&curStrikes, &lastStr); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return fmt.Errorf("check not_found_strikes for %s: %w", sid, err)
	}
	if curStrikes == 0 && lastStr == "" {
		return nil
	}
	ctx := context.Background()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if _, err := conn.ExecContext(ctx,
			`UPDATE sessions SET not_found_strikes = 0, last_not_found_at = '' WHERE session_id = ?`,
			sid,
		); err != nil {
			return fmt.Errorf("clear not_found_strikes for %s: %w", sid, err)
		}
		return nil
	})
}

// PruneStaleSessions marks idle, unclaimed analyzing sessions older than staleAfter
// and long-idle blocked sessions (>= 2*staleAfter) as done, clearing ancient pending_external (> 12h).
// Sessions holding active resource locks or participating in open coordination threads are skipped.
func (s *Store) PruneStaleSessions(staleAfter time.Duration) (int, error) {
	return s.PruneStaleSessionsWithOptions(staleAfter, false)
}

// PruneStaleSessionsWithOptions prunes stale analyzing sessions (>= staleAfter),
// stale blocked sessions (>= 2*staleAfter, or >= staleAfter when includeBlocked is true),
// and clears ancient pending_external markers (> 12h) on idle sessions.
func (s *Store) PruneStaleSessionsWithOptions(staleAfter time.Duration, includeBlocked bool) (int, error) {
	if staleAfter <= 0 {
		return 0, nil
	}
	now := time.Now().UTC()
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

		lockedOwners := make(map[string]struct{})
		lockRows, err := conn.QueryContext(ctx, `SELECT owner_session FROM resource_locks`)
		if err != nil {
			return fmt.Errorf("list lock owners for prune: %w", err)
		}
		for lockRows.Next() {
			var owner string
			if err := lockRows.Scan(&owner); err != nil {
				_ = lockRows.Close()
				return err
			}
			lockedOwners[owner] = struct{}{}
		}
		if err := lockRows.Close(); err != nil {
			return err
		}
		if err := lockRows.Err(); err != nil {
			return err
		}

		openParticipants := make(map[string]struct{})
		thrRows, err := conn.QueryContext(ctx,
			`SELECT initiator_session, target_session FROM coord_threads WHERE status = ?`,
			model.ThreadOpen,
		)
		if err != nil {
			return fmt.Errorf("list open thread participants for prune: %w", err)
		}
		for thrRows.Next() {
			var initS, targS string
			if err := thrRows.Scan(&initS, &targS); err != nil {
				_ = thrRows.Close()
				return err
			}
			openParticipants[initS] = struct{}{}
			openParticipants[targS] = struct{}{}
		}
		if err := thrRows.Close(); err != nil {
			return err
		}
		if err := thrRows.Err(); err != nil {
			return err
		}

		sessRows, err := conn.QueryContext(ctx,
			`SELECT `+sessionSelectCols+` FROM sessions WHERE status != ?`,
			model.StatusDone,
		)
		if err != nil {
			return fmt.Errorf("list active sessions for prune: %w", err)
		}
		var active []model.SessionRecord
		for sessRows.Next() {
			rec, scanErr := scanSession(sessRows)
			if scanErr != nil {
				_ = sessRows.Close()
				return scanErr
			}
			active = append(active, rec)
		}
		if err := sessRows.Close(); err != nil {
			return err
		}
		if err := sessRows.Err(); err != nil {
			return err
		}

		blockedThreshold := 2 * staleAfter
		if includeBlocked {
			blockedThreshold = staleAfter
		}

		for _, sess := range active {
			lastAct := sess.HeartbeatAt
			if sess.LastActiveAt != nil && sess.LastActiveAt.After(lastAct) {
				lastAct = *sess.LastActiveAt
			}
			if lastAct.IsZero() {
				lastAct = sess.UpdatedAt
			}
			idle := now.Sub(lastAct)

			hasPending := sess.PendingExternal != nil
			if hasPending {
				pStart := sess.PendingExternal.StartedAt
				if pStart.IsZero() {
					pStart = sess.HeartbeatAt
				}
				if now.Sub(pStart) >= AncientPendingExternalTTL && idle >= staleAfter {
					if _, uErr := conn.ExecContext(ctx,
						`UPDATE sessions SET pending_external_json = '', updated_at = ? WHERE session_id = ?`,
						nowStr, sess.SessionID,
					); uErr != nil {
						return fmt.Errorf("clear ancient pending_external %s: %w", sess.SessionID, uErr)
					}
					hasPending = false
				}
			}

			if hasPending {
				continue
			}
			if _, holdsLock := lockedOwners[sess.SessionID]; holdsLock {
				continue
			}
			if _, inOpenThread := openParticipants[sess.SessionID]; inOpenThread {
				continue
			}
			if sess.RunState == "RUN_STATE_RUNNING" && idle < 2*staleAfter {
				continue
			}

			shouldPrune := false
			switch sess.Status {
			case model.StatusAnalyzing:
				if len(sess.ClaimedPaths) == 0 && len(sess.ClaimedResources) == 0 && len(sess.TouchedPaths) == 0 && idle >= staleAfter {
					shouldPrune = true
				}
			case model.StatusBlocked:
				if idle >= blockedThreshold {
					shouldPrune = true
				}
			}

			if shouldPrune {
				if _, err := markSessionDoneLocked(ctx, conn, sess.SessionID, now); err != nil {
					return err
				}
				pruned++
			}
		}
		if err := supersedePassedGoalsForDoneSessionsLocked(ctx, conn, nowStr); err != nil {
			return err
		}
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

		var nextEpoch int64
		_ = conn.QueryRowContext(ctx, `SELECT COALESCE(MAX(fencing_epoch), 0) FROM resource_locks`).Scan(&nextEpoch)
		nextEpoch++

		_, err = conn.ExecContext(ctx, `
			INSERT INTO resource_locks (repo_root, resource, owner_session, reason, scope, fencing_epoch, acquired_at, expires_at)
			VALUES (?, ?, ?, ?, 'local', ?, ?, ?)
			ON CONFLICT(repo_root, resource) DO UPDATE SET
				owner_session = excluded.owner_session,
				reason = excluded.reason,
				fencing_epoch = excluded.fencing_epoch,
				acquired_at = excluded.acquired_at,
				expires_at = excluded.expires_at`,
			repoRoot, resource, ownerSession, reason, nextEpoch, formatTime(now), formatTime(exp),
		)
		if err != nil {
			return fmt.Errorf("upsert lock %q: %w", resource, err)
		}
		out = model.ResourceLock{
			RepoRoot:     repoRoot,
			Resource:     resource,
			OwnerSession: ownerSession,
			Reason:       reason,
			Scope:        "local",
			FencingEpoch: nextEpoch,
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

func markSessionDoneLocked(ctx context.Context, conn *sql.Conn, sessionID string, now time.Time) (model.SessionRecord, error) {
	nowStr := formatTime(now)
	res, err := conn.ExecContext(ctx, `
		UPDATE sessions
		SET status = ?,
		    pending_external_json = '',
		    claimed_paths_json = '[]',
		    touched_paths_json = '[]',
		    claimed_resources_json = '[]',
		    not_found_strikes = 0,
		    last_not_found_at = '',
		    updated_at = ?
		WHERE session_id = ?`,
		model.StatusDone, nowStr, sessionID,
	)
	if err != nil {
		return model.SessionRecord{}, fmt.Errorf("mark session done %q: %w", sessionID, err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return model.SessionRecord{}, ErrNotFound
	}

	if _, err := conn.ExecContext(ctx, `DELETE FROM resource_locks WHERE owner_session = ?`, sessionID); err != nil {
		return model.SessionRecord{}, fmt.Errorf("clear resource_locks for done session %q: %w", sessionID, err)
	}

	rows, err := conn.QueryContext(ctx,
		`SELECT `+threadSelectCols+` FROM coord_threads
		 WHERE status = ? AND (initiator_session = ? OR target_session = ?)`,
		model.ThreadOpen, sessionID, sessionID,
	)
	if err != nil {
		return model.SessionRecord{}, fmt.Errorf("list open threads for done session %q: %w", sessionID, err)
	}
	var openThreads []threadRow
	for rows.Next() {
		tr, scanErr := scanThreadRow(rows)
		if scanErr != nil {
			_ = rows.Close()
			return model.SessionRecord{}, scanErr
		}
		openThreads = append(openThreads, tr)
	}
	if err := rows.Close(); err != nil {
		return model.SessionRecord{}, err
	}
	if err := rows.Err(); err != nil {
		return model.SessionRecord{}, err
	}

	for _, tr := range openThreads {
		if _, err := conn.ExecContext(ctx,
			`UPDATE coord_threads SET status = ?, updated_at = ? WHERE thread_id = ?`,
			model.ThreadExpired, nowStr, tr.thread.ThreadID,
		); err != nil {
			return model.SessionRecord{}, fmt.Errorf("expire thread %s for done session %q: %w", tr.thread.ThreadID, sessionID, err)
		}
	}
	skipSelf := map[string]bool{sessionID: true}
	for _, tr := range openThreads {
		if err := restoreSessionsLocked(ctx, conn, tr, skipSelf, now); err != nil {
			return model.SessionRecord{}, err
		}
	}

	if _, err := conn.ExecContext(ctx, `
		UPDATE decision_queue
		SET status = 'expired', note = 'session done', updated_at = ?, resolved_at = ?
		WHERE kind IN ('L3_MUTATION_APPROVAL', 'L3_SECRET_HEURISTIC_APPROVAL')
		  AND session_id = ?
		  AND status IN ('pending', 'approved')`,
		nowStr, nowStr, sessionID,
	); err != nil {
		return model.SessionRecord{}, fmt.Errorf("expire L3 decisions for done session %q: %w", sessionID, err)
	}

	if err := supersedePassedGoalsForSessionLocked(ctx, conn, sessionID, nowStr); err != nil {
		return model.SessionRecord{}, err
	}

	return getSessionLocked(ctx, conn, sessionID)
}

// supersedePassedGoalsForSessionLocked archives verified-passed locked goals for a completed
// session as 'superseded' so shipped work cannot permanently block unrelated future sessions
// on the same branch. Unmet goals (INCOMPLETE/FAIL/BLOCKED) and stale PASS goals whose
// last_head_sha no longer matches the session's live base_commit_sha are never superseded here.
func supersedePassedGoalsForSessionLocked(ctx context.Context, conn *sql.Conn, sessionID, nowStr string) error {
	if _, err := conn.ExecContext(ctx, `
		UPDATE session_goals
		SET state = 'superseded', updated_at = ?
		WHERE session_id = ?
		  AND state = 'locked'
		  AND last_verdict IN ('PASS', 'PASS_WITH_ACCEPTED_RISK')
		  AND (
		      last_head_sha = ''
		      OR COALESCE((SELECT base_commit_sha FROM sessions WHERE session_id = session_goals.session_id), '') = ''
		      OR last_head_sha = (SELECT base_commit_sha FROM sessions WHERE session_id = session_goals.session_id)
		  )
		  AND (
		      last_run_id = ''
		      OR EXISTS (
		          SELECT 1 FROM goal_verifications v
		          WHERE v.run_id = session_goals.last_run_id
		            AND v.contract_hash = session_goals.contract_hash
		            AND v.qa_verdict IN ('PASS', 'PASS_WITH_ACCEPTED_RISK')
		            AND (v.snapshot_id = '' OR session_goals.last_snapshot_id = '' OR v.snapshot_id = session_goals.last_snapshot_id)
		            AND (v.head_sha = '' OR session_goals.last_head_sha = '' OR v.head_sha = session_goals.last_head_sha)
		      )
		  )`,
		nowStr, sessionID,
	); err != nil {
		return fmt.Errorf("supersede passed goals for done session %q: %w", sessionID, err)
	}
	return nil
}

func supersedePassedGoalsForDoneSessionsLocked(ctx context.Context, conn *sql.Conn, nowStr string) error {
	if _, err := conn.ExecContext(ctx, `
		UPDATE session_goals
		SET state = 'superseded', updated_at = ?
		WHERE state = 'locked'
		  AND last_verdict IN ('PASS', 'PASS_WITH_ACCEPTED_RISK')
		  AND EXISTS (
		      SELECT 1 FROM sessions s
		      WHERE s.session_id = session_goals.session_id
		        AND s.status = ?
		        AND session_goals.created_at <= s.updated_at
		        AND (session_goals.last_verified_at = '' OR session_goals.last_verified_at <= s.updated_at)
		        AND (session_goals.last_head_sha = '' OR s.base_commit_sha = '' OR session_goals.last_head_sha = s.base_commit_sha)
		  )
		  AND (
		      last_run_id = ''
		      OR EXISTS (
		          SELECT 1 FROM goal_verifications v
		          WHERE v.run_id = session_goals.last_run_id
		            AND v.contract_hash = session_goals.contract_hash
		            AND v.qa_verdict IN ('PASS', 'PASS_WITH_ACCEPTED_RISK')
		            AND (v.snapshot_id = '' OR session_goals.last_snapshot_id = '' OR v.snapshot_id = session_goals.last_snapshot_id)
		            AND (v.head_sha = '' OR session_goals.last_head_sha = '' OR v.head_sha = session_goals.last_head_sha)
		      )
		  )`,
		nowStr, model.StatusDone,
	); err != nil {
		return fmt.Errorf("supersede passed goals for done sessions: %w", err)
	}
	return nil
}

// ReopenSessionIfDone atomically transitions a done session back to implementing and refreshes
// updated_at/heartbeat_at. Returns (true, nil) if the session was reopened, or (false, nil) if
// it does not exist or is not currently done.
func (s *Store) ReopenSessionIfDone(sessionID string) (bool, error) {
	if s == nil || s.db == nil {
		return false, errors.New("store is nil")
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return false, errors.New("session_id is required")
	}
	nowStr := formatTime(time.Now().UTC())
	ctx := context.Background()
	var reopened bool
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		res, err := conn.ExecContext(ctx, `
			UPDATE sessions
			SET status = ?, updated_at = ?, heartbeat_at = ?
			WHERE session_id = ? AND status = ?`,
			model.StatusImplementing, nowStr, nowStr, sid, model.StatusDone,
		)
		if err != nil {
			return fmt.Errorf("reopen done session %q: %w", sid, err)
		}
		n, _ := res.RowsAffected()
		reopened = n > 0
		return nil
	})
	return reopened, err
}

// MarkSessionDone atomically transitions a session to status="done" and clears its claims,
// pending_external, resource locks, open coordination threads, and pending/approved L3 decisions.
func (s *Store) MarkSessionDone(sessionID string) (model.SessionRecord, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return model.SessionRecord{}, errors.New("session_id is required")
	}
	now := time.Now().UTC()
	ctx := context.Background()
	var out model.SessionRecord
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var err error
		out, err = markSessionDoneLocked(ctx, conn, sessionID, now)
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

// GetResourceLock returns an unexpired lock for (repoRoot, resource), or (nil, nil) if free (pure read).
func (s *Store) GetResourceLock(repoRoot, resource string) (*model.ResourceLock, error) {
	ctx := context.Background()
	nowStr := formatTime(time.Now().UTC())
	row := s.db.QueryRowContext(ctx,
		`SELECT repo_root, resource, owner_session, reason, acquired_at, expires_at
		 FROM resource_locks WHERE repo_root = ? AND resource = ? AND expires_at > ?`,
		repoRoot, resource, nowStr,
	)
	lock, err := scanResourceLock(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get lock %q: %w", resource, err)
	}
	return &lock, nil
}

// ListResourceLocks returns all unexpired locks (pure read; filtered by repoRoot if non-empty).
func (s *Store) ListResourceLocks(repoRoot string) ([]model.ResourceLock, error) {
	ctx := context.Background()
	nowStr := formatTime(time.Now().UTC())
	query := `SELECT repo_root, resource, owner_session, reason, acquired_at, expires_at FROM resource_locks WHERE expires_at > ?`
	args := []any{nowStr}
	if repoRoot != "" {
		query += ` AND repo_root = ?`
		args = append(args, repoRoot)
	}
	query += ` ORDER BY repo_root ASC, resource ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list locks: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()
	out := make([]model.ResourceLock, 0)
	for rows.Next() {
		lock, err := scanResourceLock(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, lock)
	}
	if err := rows.Err(); err != nil {
		return nil, err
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

// ListHandoffJobsByStatuses returns all handoff jobs whose status matches any entry in statuses.
func (s *Store) ListHandoffJobsByStatuses(statuses []string) ([]model.HandoffJob, error) {
	cleaned := make([]string, 0, len(statuses))
	for _, st := range statuses {
		if trimmed := strings.TrimSpace(st); trimmed != "" {
			cleaned = append(cleaned, trimmed)
		}
	}
	if len(cleaned) == 0 {
		return []model.HandoffJob{}, nil
	}
	placeholders := make([]string, len(cleaned))
	args := make([]any, len(cleaned))
	for i, st := range cleaned {
		placeholders[i] = "?"
		args[i] = st
	}
	ctx := context.Background()
	query := fmt.Sprintf(`
		SELECT id, tenant_id, room_id, thread_id, target, payload_json, status, result_json, local_session_id, updated_at
		FROM handoff_jobs
		WHERE status IN (%s)
		ORDER BY updated_at DESC, id ASC`, strings.Join(placeholders, ", "))
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list handoff jobs by status: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	out := make([]model.HandoffJob, 0)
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
	return out, nil
}

// FindActiveHandoffByIdempotencyKey looks up any running or dispatched handoff job
// with the given idempotency key directly in SQLite without row-limit truncation.
func (s *Store) FindActiveHandoffByIdempotencyKey(idemKey string) (string, bool, error) {
	k := strings.TrimSpace(idemKey)
	if k == "" {
		return "", false, nil
	}
	ctx := context.Background()
	var id string
	err := s.db.QueryRowContext(ctx, `
		SELECT id FROM handoff_jobs
		WHERE status IN ('running', 'dispatched')
		  AND (
			(json_valid(payload_json) AND TRIM(COALESCE(json_extract(payload_json, '$.idempotency_key'), '')) = ?)
			OR
			(result_json <> '' AND json_valid(result_json) AND TRIM(COALESCE(json_extract(result_json, '$.idempotency_key'), '')) = ?)
		  )
		LIMIT 1`, k, k).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("find active handoff by idempotency key: %w", err)
	}
	return id, true, nil
}

// CountPatchAndMRTicketSummons counts persisted patch_and_mr handoff jobs for ticketID
// excluding excludeJobID (so requeuing the same job ID does not self-block).
func (s *Store) CountPatchAndMRTicketSummons(ticketID, excludeJobID string) (int, error) {
	t := strings.TrimSpace(ticketID)
	if t == "" {
		return 0, nil
	}
	ctx := context.Background()
	var count int
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM handoff_jobs
		WHERE id <> ?
		  AND json_valid(payload_json)
		  AND LOWER(TRIM(COALESCE(json_extract(payload_json, '$.mode'), ''))) = 'patch_and_mr'
		  AND TRIM(COALESCE(json_extract(payload_json, '$.ticket_id'), '')) = ?`,
		strings.TrimSpace(excludeJobID), t).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count ticket summons for %s: %w", t, err)
	}
	return count, nil
}

const (
	maxHookDenialTargetRunes = 120
	maxHookDenialReasonRunes = 240
	hookDenialRetentionDays  = 14
	hookDenialMaxRows        = 5000
	hookDenialPruneMod       = 100
)

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	if maxRunes <= 3 {
		return string(runes[:maxRunes])
	}
	return string(runes[:maxRunes-3]) + "..."
}

// RecordHookDenial persists a redacted, bounded hook denial telemetry entry into hook_denials
// and opportunistically enforces age (14d) and row-count (5000) retention limits.
func (s *Store) RecordHookDenial(ctx context.Context, rec model.HookDenialRecord) error {
	if s == nil || s.db == nil {
		return errors.New("store is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	createdAt := rec.CreatedAt.UTC()
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}
	sessionID := strings.TrimSpace(rec.SessionID)
	repoRoot := canonicalPath(rec.RepoRoot)
	hookEvent := strings.TrimSpace(rec.HookEvent)
	rule := strings.TrimSpace(rec.Rule)
	// Redact secrets BEFORE truncating so a partial token prefix can never leak.
	target := truncateRunes(crypto.RedactString(strings.TrimSpace(rec.Target)), maxHookDenialTargetRunes)
	reason := truncateRunes(crypto.RedactString(strings.TrimSpace(rec.Reason)), maxHookDenialReasonRunes)
	createdStr := formatTime(createdAt)

	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		res, err := conn.ExecContext(ctx, `
			INSERT INTO hook_denials (session_id, repo_root, hook_event, rule, target, reason, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?)`,
			sessionID, repoRoot, hookEvent, rule, target, reason, createdStr,
		)
		if err != nil {
			return fmt.Errorf("insert hook_denial: %w", err)
		}
		lastID, _ := res.LastInsertId()
		if lastID > 0 && lastID%hookDenialPruneMod == 0 {
			cutoffStr := formatTime(time.Now().UTC().Add(-hookDenialRetentionDays * 24 * time.Hour))
			if _, pErr := conn.ExecContext(ctx, `DELETE FROM hook_denials WHERE created_at < ?`, cutoffStr); pErr != nil {
				return fmt.Errorf("prune expired hook_denials: %w", pErr)
			}
			if _, cErr := conn.ExecContext(ctx, `
				DELETE FROM hook_denials
				WHERE id <= (SELECT id FROM hook_denials ORDER BY id DESC LIMIT 1 OFFSET ?)`,
				hookDenialMaxRows,
			); cErr != nil {
				return fmt.Errorf("cap hook_denials rows: %w", cErr)
			}
		}
		return nil
	})
}

// SummarizeHookFriction returns aggregated hook denial counts by rule and the most recent
// denial entries. Uses pure read queries so it works safely on OpenReadOnly connections.
func (s *Store) SummarizeHookFriction(ctx context.Context, repoRoot string, since time.Time, recentLimit int) (model.FrictionSummary, error) {
	if s == nil || s.db == nil {
		return model.FrictionSummary{}, errors.New("store is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	canonRepo := canonicalPath(repoRoot)
	if recentLimit <= 0 {
		recentLimit = 20
	}
	if recentLimit > 500 {
		recentLimit = 500
	}

	out := model.FrictionSummary{
		RepoRoot: canonRepo,
		ByRule:   make([]model.FrictionRuleStat, 0),
		Recent:   make([]model.HookDenialRecord, 0),
	}
	var (
		clauses []string
		args    []any
	)
	if !since.IsZero() {
		sinceUTC := since.UTC()
		out.Since = sinceUTC
		clauses = append(clauses, "created_at >= ?")
		args = append(args, formatTime(sinceUTC))
	}
	if canonRepo != "" {
		clauses = append(clauses, "repo_root = ?")
		args = append(args, canonRepo)
	}
	whereSQL := ""
	if len(clauses) > 0 {
		whereSQL = " WHERE " + strings.Join(clauses, " AND ")
	}

	aggQuery := `SELECT hook_event, rule, COUNT(1) AS cnt FROM hook_denials` + whereSQL +
		` GROUP BY hook_event, rule ORDER BY cnt DESC, hook_event ASC, rule ASC`
	aggRows, err := s.db.QueryContext(ctx, aggQuery, args...)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "no such table") {
			return out, nil
		}
		return model.FrictionSummary{}, fmt.Errorf("summarize hook_denials by rule: %w", err)
	}
	defer func() { _ = aggRows.Close() }()
	for aggRows.Next() {
		var stat model.FrictionRuleStat
		if err := aggRows.Scan(&stat.HookEvent, &stat.Rule, &stat.Count); err != nil {
			return model.FrictionSummary{}, fmt.Errorf("scan hook_denial rule stat: %w", err)
		}
		out.Total += stat.Count
		out.ByRule = append(out.ByRule, stat)
	}
	if err := aggRows.Err(); err != nil {
		return model.FrictionSummary{}, fmt.Errorf("iterate hook_denial rule stats: %w", err)
	}

	recentArgs := append(append([]any(nil), args...), recentLimit)
	recentQuery := `SELECT id, session_id, repo_root, hook_event, rule, target, reason, created_at FROM hook_denials` +
		whereSQL + ` ORDER BY created_at DESC, id DESC LIMIT ?`
	recentRows, err := s.db.QueryContext(ctx, recentQuery, recentArgs...)
	if err != nil {
		return model.FrictionSummary{}, fmt.Errorf("query recent hook_denials: %w", err)
	}
	defer func() { _ = recentRows.Close() }()
	for recentRows.Next() {
		var (
			rec        model.HookDenialRecord
			createdStr string
		)
		if err := recentRows.Scan(&rec.ID, &rec.SessionID, &rec.RepoRoot, &rec.HookEvent, &rec.Rule, &rec.Target, &rec.Reason, &createdStr); err != nil {
			return model.FrictionSummary{}, fmt.Errorf("scan hook_denial record: %w", err)
		}
		if ts, tErr := parseTime(createdStr); tErr == nil {
			rec.CreatedAt = ts
		}
		out.Recent = append(out.Recent, rec)
	}
	if err := recentRows.Err(); err != nil {
		return model.FrictionSummary{}, fmt.Errorf("iterate recent hook_denials: %w", err)
	}
	return out, nil
}
