package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

// CoordRequest opens a new coordination thread or advances an existing open thread.
type CoordRequest struct {
	ThreadID         string
	RepoRoot         string
	InitiatorSession string
	TargetSession    string
	Intent           string
	Round            int
	Payload          json.RawMessage
	LeaseTTL         time.Duration
}

// CoordResult reports the updated thread plus any escalation or wakeup instruction.
type CoordResult struct {
	Thread            model.CoordThread `json:"thread"`
	Escalated         bool              `json:"escalated"`
	EscalationSummary string            `json:"escalation_summary,omitempty"`
	WakeupInstruction string            `json:"wakeup_instruction,omitempty"`
}

// CommitRequest finalizes an open coordination thread as agreed or escalated.
type CommitRequest struct {
	ThreadID          string
	ActorSession      string
	Agreed            bool
	OwnershipUpdates  []model.OwnershipUpdate
	EscalationSummary string
}

type threadRow struct {
	thread              model.CoordThread
	initiatorPrevStatus string
	targetPrevStatus    string
}

func sortPair(a, b string) (string, string) {
	if a <= b {
		return a, b
	}
	return b, a
}

func newThreadID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate thread id: %w", err)
	}
	return "thr-" + hex.EncodeToString(b[:]), nil
}

func safePrevStatus(prev string) string {
	prev = strings.TrimSpace(prev)
	if prev == "" || prev == model.StatusCoordinating {
		return model.StatusAnalyzing
	}
	return prev
}

func wakeupInstruction(threadID string, round int, sender, intent string) string {
	return fmt.Sprintf("[coord-broker] thread=%s round=%d from=%s intent=%s — call coord_get_thread",
		threadID, round, sender, intent)
}

func scanThreadRow(row interface{ Scan(...any) error }) (threadRow, error) {
	var (
		tr         threadRow
		leaseStr   string
		createdStr string
		updatedStr string
	)
	if err := row.Scan(
		&tr.thread.ThreadID,
		&tr.thread.RepoRoot,
		&tr.thread.InitiatorSession,
		&tr.thread.TargetSession,
		&tr.initiatorPrevStatus,
		&tr.targetPrevStatus,
		&tr.thread.Status,
		&tr.thread.CurrentRound,
		&leaseStr,
		&tr.thread.EscalationSummary,
		&createdStr,
		&updatedStr,
	); err != nil {
		return threadRow{}, err
	}
	var err error
	if tr.thread.LeaseExpiresAt, err = parseTime(leaseStr); err != nil {
		return threadRow{}, err
	}
	if tr.thread.CreatedAt, err = parseTime(createdStr); err != nil {
		return threadRow{}, err
	}
	if tr.thread.UpdatedAt, err = parseTime(updatedStr); err != nil {
		return threadRow{}, err
	}
	return tr, nil
}

const threadSelectCols = `thread_id, repo_root, initiator_session, target_session, initiator_prev_status, target_prev_status, status, current_round, lease_expires_at, escalation_summary, created_at, updated_at`

func getThreadRowLocked(ctx context.Context, conn *sql.Conn, threadID string) (threadRow, error) {
	row := conn.QueryRowContext(ctx, `SELECT `+threadSelectCols+` FROM coord_threads WHERE thread_id = ?`, threadID)
	tr, err := scanThreadRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return threadRow{}, ErrNotFound
	}
	return tr, err
}

func loadRoundsLocked(ctx context.Context, conn *sql.Conn, threadID string) ([]model.CoordRound, error) {
	rows, err := conn.QueryContext(ctx,
		`SELECT thread_id, round, sender_session, intent, payload_json, created_at
		 FROM coord_rounds WHERE thread_id = ? ORDER BY round ASC`,
		threadID,
	)
	if err != nil {
		return nil, fmt.Errorf("load rounds for %s: %w", threadID, err)
	}
	defer func() {
		_ = rows.Close()
	}()

	var out []model.CoordRound
	for rows.Next() {
		var (
			r          model.CoordRound
			payloadStr string
			createdStr string
		)
		if err := rows.Scan(&r.ThreadID, &r.Round, &r.SenderSession, &r.Intent, &payloadStr, &createdStr); err != nil {
			return nil, err
		}
		r.Payload = json.RawMessage(payloadStr)
		var parseErr error
		if r.CreatedAt, parseErr = parseTime(createdStr); parseErr != nil {
			return nil, parseErr
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if out == nil {
		out = []model.CoordRound{}
	}
	return out, nil
}

func ensureSessionRowLocked(ctx context.Context, conn *sql.Conn, sessionID, repoRoot string, now time.Time) (string, error) {
	rec, err := getSessionLocked(ctx, conn, sessionID)
	if err == nil {
		return rec.Status, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return "", err
	}
	nowStr := formatTime(now)
	if _, err := conn.ExecContext(ctx, `
		INSERT INTO sessions (
			session_id, repo_root, status, claimed_paths_json, claimed_resources_json,
			delegated_issues_json, pending_external_json, updated_at, heartbeat_at
		) VALUES (?, ?, ?, '[]', '[]', '[]', '', ?, ?)`,
		sessionID, repoRoot, model.StatusAnalyzing, nowStr, nowStr,
	); err != nil {
		return "", fmt.Errorf("ensure session %s: %w", sessionID, err)
	}
	return model.StatusAnalyzing, nil
}

func hasOtherOpenThreadLocked(ctx context.Context, conn *sql.Conn, sessionID, excludeThreadID string, now time.Time) (string, bool, error) {
	var tid string
	err := conn.QueryRowContext(ctx, `
		SELECT thread_id FROM coord_threads
		WHERE status = ? AND lease_expires_at > ? AND thread_id != ?
		  AND (initiator_session = ? OR target_session = ?)
		LIMIT 1`,
		model.ThreadOpen, formatTime(now), excludeThreadID, sessionID, sessionID,
	).Scan(&tid)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("check open thread for %s: %w", sessionID, err)
	}
	return tid, true, nil
}

func restoreSessionsLocked(ctx context.Context, conn *sql.Conn, tr threadRow, skip map[string]bool, now time.Time) error {
	type target struct {
		sessionID string
		prev      string
	}
	pair := []target{
		{sessionID: tr.thread.InitiatorSession, prev: safePrevStatus(tr.initiatorPrevStatus)},
		{sessionID: tr.thread.TargetSession, prev: safePrevStatus(tr.targetPrevStatus)},
	}
	if pair[0].sessionID > pair[1].sessionID {
		pair[0], pair[1] = pair[1], pair[0]
	}

	nowStr := formatTime(now)
	for _, p := range pair {
		if skip[p.sessionID] {
			continue
		}
		_, busy, err := hasOtherOpenThreadLocked(ctx, conn, p.sessionID, tr.thread.ThreadID, now)
		if err != nil {
			return err
		}
		if busy {
			continue
		}
		if _, err := conn.ExecContext(ctx, `
			UPDATE sessions SET status = ?, updated_at = ?
			WHERE session_id = ? AND status = ?`,
			p.prev, nowStr, p.sessionID, model.StatusCoordinating,
		); err != nil {
			return fmt.Errorf("restore session %s status: %w", p.sessionID, err)
		}
	}
	return nil
}

func expireStaleThreadsLocked(ctx context.Context, conn *sql.Conn, now time.Time) error {
	nowStr := formatTime(now)
	rows, err := conn.QueryContext(ctx,
		`SELECT `+threadSelectCols+` FROM coord_threads WHERE status = ? AND lease_expires_at <= ?`,
		model.ThreadOpen, nowStr,
	)
	if err != nil {
		return fmt.Errorf("query stale coord threads: %w", err)
	}
	var expired []threadRow
	for rows.Next() {
		tr, err := scanThreadRow(rows)
		if err != nil {
			_ = rows.Close()
			return err
		}
		expired = append(expired, tr)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if err := rows.Err(); err != nil {
		return err
	}

	for _, tr := range expired {
		if _, err := conn.ExecContext(ctx, `
			UPDATE coord_threads SET status = ?, updated_at = ? WHERE thread_id = ?`,
			model.ThreadExpired, nowStr, tr.thread.ThreadID,
		); err != nil {
			return fmt.Errorf("expire thread %s: %w", tr.thread.ThreadID, err)
		}
		if err := restoreSessionsLocked(ctx, conn, tr, nil, now); err != nil {
			return err
		}
	}
	return nil
}

func buildEscalationSummary(thread model.CoordThread, rounds []model.CoordRound, reason string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Coordination thread %s (%s <-> %s) escalated: %s.",
		thread.ThreadID, thread.InitiatorSession, thread.TargetSession, reason)
	if len(rounds) > 0 {
		b.WriteString(" Rounds:")
		for _, r := range rounds {
			payload := strings.TrimSpace(string(r.Payload))
			if len(payload) > 160 {
				payload = payload[:160] + "..."
			}
			fmt.Fprintf(&b, " [R%d %s intent=%s payload=%s]", r.Round, r.SenderSession, r.Intent, payload)
		}
	}
	return b.String()
}

func advanceOrEscalateLocked(
	ctx context.Context,
	conn *sql.Conn,
	tr threadRow,
	senderSession string,
	intent string,
	requestedRound int,
	payload json.RawMessage,
	leaseTTL time.Duration,
	now time.Time,
) (CoordResult, error) {
	if tr.thread.Status != model.ThreadOpen {
		return CoordResult{}, fmt.Errorf("%w: thread %s has status %s", ErrThreadClosed, tr.thread.ThreadID, tr.thread.Status)
	}
	if senderSession != tr.thread.InitiatorSession && senderSession != tr.thread.TargetSession {
		return CoordResult{}, fmt.Errorf("session %s is not a participant of thread %s", senderSession, tr.thread.ThreadID)
	}

	round := requestedRound
	if round == 0 {
		round = tr.thread.CurrentRound + 1
	}
	if round < 1 {
		return CoordResult{}, fmt.Errorf("%w: round must be >= 1, got %d", ErrInvalidRound, round)
	}

	nowStr := formatTime(now)
	if round > model.MaxCoordRounds {
		rounds, err := loadRoundsLocked(ctx, conn, tr.thread.ThreadID)
		if err != nil {
			return CoordResult{}, err
		}
		reason := fmt.Sprintf("exceeded max rounds (%d; attempted round %d by %s intent=%s)",
			model.MaxCoordRounds, round, senderSession, intent)
		summary := buildEscalationSummary(tr.thread, rounds, reason)
		if _, err := conn.ExecContext(ctx, `
			UPDATE coord_threads
			SET status = ?, escalation_summary = ?, updated_at = ?
			WHERE thread_id = ?`,
			model.ThreadEscalated, summary, nowStr, tr.thread.ThreadID,
		); err != nil {
			return CoordResult{}, fmt.Errorf("escalate thread %s: %w", tr.thread.ThreadID, err)
		}
		if err := restoreSessionsLocked(ctx, conn, tr, nil, now); err != nil {
			return CoordResult{}, err
		}
		updated, err := getThreadRowLocked(ctx, conn, tr.thread.ThreadID)
		if err != nil {
			return CoordResult{}, err
		}
		updated.thread.Rounds = rounds
		return CoordResult{
			Thread:            updated.thread,
			Escalated:         true,
			EscalationSummary: summary,
		}, nil
	}

	payloadStr := string(normalizeRawJSON(payload, "{}"))
	if _, err := conn.ExecContext(ctx, `
		INSERT INTO coord_rounds (thread_id, round, sender_session, intent, payload_json, created_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(thread_id, round) DO UPDATE SET
			sender_session = excluded.sender_session,
			intent = excluded.intent,
			payload_json = excluded.payload_json,
			created_at = excluded.created_at`,
		tr.thread.ThreadID, round, senderSession, intent, payloadStr, nowStr,
	); err != nil {
		return CoordResult{}, fmt.Errorf("upsert round %d for %s: %w", round, tr.thread.ThreadID, err)
	}

	newCurrent := tr.thread.CurrentRound
	if round > newCurrent {
		newCurrent = round
	}
	newLease := now.Add(leaseTTL)
	if _, err := conn.ExecContext(ctx, `
		UPDATE coord_threads
		SET current_round = ?, lease_expires_at = ?, updated_at = ?
		WHERE thread_id = ?`,
		newCurrent, formatTime(newLease), nowStr, tr.thread.ThreadID,
	); err != nil {
		return CoordResult{}, fmt.Errorf("update thread %s: %w", tr.thread.ThreadID, err)
	}

	updated, err := getThreadRowLocked(ctx, conn, tr.thread.ThreadID)
	if err != nil {
		return CoordResult{}, err
	}
	rounds, err := loadRoundsLocked(ctx, conn, tr.thread.ThreadID)
	if err != nil {
		return CoordResult{}, err
	}
	updated.thread.Rounds = rounds

	return CoordResult{
		Thread:            updated.thread,
		WakeupInstruction: wakeupInstruction(tr.thread.ThreadID, round, senderSession, intent),
	}, nil
}

// OpenOrAdvanceCoordination creates a new coordination thread or advances an existing open thread.
// Enforces lexicographic session locking order, mutual exclusion per session, lease TTL, and 3-round ceiling.
func (s *Store) OpenOrAdvanceCoordination(req CoordRequest) (CoordResult, error) {
	req.ThreadID = strings.TrimSpace(req.ThreadID)
	req.InitiatorSession = strings.TrimSpace(req.InitiatorSession)
	req.TargetSession = strings.TrimSpace(req.TargetSession)
	if req.LeaseTTL <= 0 {
		req.LeaseTTL = model.DefaultLeaseTTL
	}

	now := time.Now().UTC()
	ctx := context.Background()
	var res CoordResult

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := expireStaleThreadsLocked(ctx, conn, now); err != nil {
			return err
		}

		// Existing thread path: unknown non-empty thread_id returns ErrNotFound.
		if req.ThreadID != "" {
			tr, err := getThreadRowLocked(ctx, conn, req.ThreadID)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					return fmt.Errorf("%w: thread %s", ErrNotFound, req.ThreadID)
				}
				return err
			}
			if req.InitiatorSession == "" {
				return errors.New("initiator_session is required")
			}
			res, err = advanceOrEscalateLocked(ctx, conn, tr, req.InitiatorSession, req.Intent, req.Round, req.Payload, req.LeaseTTL, now)
			return err
		}

		// New thread path.
		if req.InitiatorSession == "" || req.TargetSession == "" {
			return errors.New("initiator_session and target_session are required")
		}
		if req.InitiatorSession == req.TargetSession {
			return errors.New("initiator_session and target_session must differ")
		}

		threadID := req.ThreadID
		if threadID == "" {
			var err error
			threadID, err = newThreadID()
			if err != nil {
				return err
			}
		}

		// Enforce deterministic lexicographic lock ordering: min(a,b) -> max(a,b).
		firstID, secondID := sortPair(req.InitiatorSession, req.TargetSession)
		statuses := make(map[string]string, 2)
		for _, sid := range []string{firstID, secondID} {
			st, err := ensureSessionRowLocked(ctx, conn, sid, req.RepoRoot, now)
			if err != nil {
				return err
			}
			statuses[sid] = st
		}

		for _, sid := range []string{firstID, secondID} {
			if tid, busy, err := hasOtherOpenThreadLocked(ctx, conn, sid, threadID, now); err != nil {
				return err
			} else if busy {
				return fmt.Errorf("%w: session %s is already in open thread %s", ErrSessionBusy, sid, tid)
			}
			if statuses[sid] == model.StatusCoordinating {
				return fmt.Errorf("%w: session %s has status coordinating", ErrSessionBusy, sid)
			}
		}

		round := req.Round
		if round == 0 {
			round = 1
		}
		if round < 1 {
			return fmt.Errorf("%w: round must be >= 1, got %d", ErrInvalidRound, round)
		}

		nowStr := formatTime(now)
		initPrev := safePrevStatus(statuses[req.InitiatorSession])
		targetPrev := safePrevStatus(statuses[req.TargetSession])

		if round > model.MaxCoordRounds {
			tr := threadRow{
				thread: model.CoordThread{
					ThreadID:         threadID,
					RepoRoot:         req.RepoRoot,
					InitiatorSession: req.InitiatorSession,
					TargetSession:    req.TargetSession,
				},
				initiatorPrevStatus: initPrev,
				targetPrevStatus:    targetPrev,
			}
			reason := fmt.Sprintf("exceeded max rounds (%d; attempted round %d by %s intent=%s)",
				model.MaxCoordRounds, round, req.InitiatorSession, req.Intent)
			summary := buildEscalationSummary(tr.thread, nil, reason)
			if _, err := conn.ExecContext(ctx, `
				INSERT INTO coord_threads (
					thread_id, repo_root, initiator_session, target_session,
					initiator_prev_status, target_prev_status, status, current_round,
					lease_expires_at, escalation_summary, created_at, updated_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?)`,
				threadID, req.RepoRoot, req.InitiatorSession, req.TargetSession,
				initPrev, targetPrev, model.ThreadEscalated,
				nowStr, summary, nowStr, nowStr,
			); err != nil {
				return fmt.Errorf("insert escalated thread %s: %w", threadID, err)
			}
			updated, err := getThreadRowLocked(ctx, conn, threadID)
			if err != nil {
				return err
			}
			updated.thread.Rounds = []model.CoordRound{}
			res = CoordResult{
				Thread:            updated.thread,
				Escalated:         true,
				EscalationSummary: summary,
			}
			return nil
		}

		leaseExp := formatTime(now.Add(req.LeaseTTL))
		if _, err := conn.ExecContext(ctx, `
			INSERT INTO coord_threads (
				thread_id, repo_root, initiator_session, target_session,
				initiator_prev_status, target_prev_status, status, current_round,
				lease_expires_at, escalation_summary, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?)`,
			threadID, req.RepoRoot, req.InitiatorSession, req.TargetSession,
			initPrev, targetPrev, model.ThreadOpen, round,
			leaseExp, nowStr, nowStr,
		); err != nil {
			return fmt.Errorf("insert thread %s: %w", threadID, err)
		}

		for _, sid := range []string{firstID, secondID} {
			if _, err := conn.ExecContext(ctx,
				`UPDATE sessions SET status = ?, updated_at = ? WHERE session_id = ?`,
				model.StatusCoordinating, nowStr, sid,
			); err != nil {
				return fmt.Errorf("mark session %s coordinating: %w", sid, err)
			}
		}

		payloadStr := string(normalizeRawJSON(req.Payload, "{}"))
		if _, err := conn.ExecContext(ctx, `
			INSERT INTO coord_rounds (thread_id, round, sender_session, intent, payload_json, created_at)
			VALUES (?, ?, ?, ?, ?, ?)`,
			threadID, round, req.InitiatorSession, req.Intent, payloadStr, nowStr,
		); err != nil {
			return fmt.Errorf("insert initial round for %s: %w", threadID, err)
		}

		updated, err := getThreadRowLocked(ctx, conn, threadID)
		if err != nil {
			return err
		}
		rounds, err := loadRoundsLocked(ctx, conn, threadID)
		if err != nil {
			return err
		}
		updated.thread.Rounds = rounds
		res = CoordResult{
			Thread:            updated.thread,
			WakeupInstruction: wakeupInstruction(threadID, round, req.InitiatorSession, req.Intent),
		}
		return nil
	})
	if err != nil {
		return CoordResult{}, err
	}
	return res, nil
}

// ReplyCoordination appends a round reply to an open coordination thread.
func (s *Store) ReplyCoordination(threadID, senderSession, intent string, round int, payload json.RawMessage, leaseTTL time.Duration) (CoordResult, error) {
	threadID = strings.TrimSpace(threadID)
	senderSession = strings.TrimSpace(senderSession)
	if threadID == "" {
		return CoordResult{}, errors.New("thread_id is required")
	}
	if senderSession == "" {
		return CoordResult{}, errors.New("sender_session is required")
	}
	if leaseTTL <= 0 {
		leaseTTL = model.DefaultLeaseTTL
	}

	now := time.Now().UTC()
	ctx := context.Background()
	var res CoordResult

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := expireStaleThreadsLocked(ctx, conn, now); err != nil {
			return err
		}
		tr, err := getThreadRowLocked(ctx, conn, threadID)
		if err != nil {
			return err
		}
		res, err = advanceOrEscalateLocked(ctx, conn, tr, senderSession, intent, round, payload, leaseTTL, now)
		return err
	})
	if err != nil {
		return CoordResult{}, err
	}
	return res, nil
}

func applyOwnershipUpdateLocked(ctx context.Context, conn *sql.Conn, upd model.OwnershipUpdate, repoRoot string, now time.Time) (bool, error) {
	sid := strings.TrimSpace(upd.SessionID)
	if sid == "" {
		return false, errors.New("ownership update session_id is required")
	}
	if _, err := ensureSessionRowLocked(ctx, conn, sid, repoRoot, now); err != nil {
		return false, err
	}

	var (
		sets []string
		args []any
	)
	if upd.ClaimedPaths != nil {
		j, err := marshalJSONString(normalizeStringSlice(upd.ClaimedPaths), "[]")
		if err != nil {
			return false, fmt.Errorf("marshal claimed_paths for %s: %w", sid, err)
		}
		sets = append(sets, "claimed_paths_json = ?")
		args = append(args, j)
	}
	if upd.ClaimedResources != nil {
		j, err := marshalJSONString(normalizeStringSlice(upd.ClaimedResources), "[]")
		if err != nil {
			return false, fmt.Errorf("marshal claimed_resources for %s: %w", sid, err)
		}
		sets = append(sets, "claimed_resources_json = ?")
		args = append(args, j)
	}
	if upd.DelegatedIssues != nil {
		j, err := marshalJSONString(normalizeIssuesSlice(upd.DelegatedIssues), "[]")
		if err != nil {
			return false, fmt.Errorf("marshal delegated_issues for %s: %w", sid, err)
		}
		sets = append(sets, "delegated_issues_json = ?")
		args = append(args, j)
	}
	statusUpdated := false
	if s := strings.TrimSpace(upd.Status); s != "" && s != model.StatusCoordinating {
		sets = append(sets, "status = ?")
		args = append(args, s)
		statusUpdated = true
	}
	if len(sets) == 0 {
		return false, nil
	}

	sets = append(sets, "updated_at = ?")
	args = append(args, formatTime(now))
	args = append(args, sid)

	query := `UPDATE sessions SET ` + strings.Join(sets, ", ") + ` WHERE session_id = ?`
	if _, err := conn.ExecContext(ctx, query, args...); err != nil {
		return false, fmt.Errorf("apply ownership update for %s: %w", sid, err)
	}
	return statusUpdated, nil
}

// CommitCoordination atomically finalizes an open thread as agreed or escalated.
func (s *Store) CommitCoordination(req CommitRequest) (model.CoordThread, error) {
	req.ThreadID = strings.TrimSpace(req.ThreadID)
	req.ActorSession = strings.TrimSpace(req.ActorSession)
	if req.ThreadID == "" {
		return model.CoordThread{}, errors.New("thread_id is required")
	}

	now := time.Now().UTC()
	nowStr := formatTime(now)
	ctx := context.Background()
	var out model.CoordThread

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := expireStaleThreadsLocked(ctx, conn, now); err != nil {
			return err
		}
		tr, err := getThreadRowLocked(ctx, conn, req.ThreadID)
		if err != nil {
			return err
		}
		if tr.thread.Status != model.ThreadOpen {
			return fmt.Errorf("%w: thread %s has status %s", ErrThreadClosed, req.ThreadID, tr.thread.Status)
		}
		if req.ActorSession != "" && req.ActorSession != tr.thread.InitiatorSession && req.ActorSession != tr.thread.TargetSession {
			return fmt.Errorf("session %s is not a participant of thread %s", req.ActorSession, req.ThreadID)
		}

		if req.Agreed {
			// V1 fix: require 2-party participation before committing agreement (no self-rubber-stamp).
			rounds, rErr := loadRoundsLocked(ctx, conn, req.ThreadID)
			if rErr != nil {
				return rErr
			}
			var sawInit, sawTarget bool
			for _, r := range rounds {
				if r.SenderSession == tr.thread.InitiatorSession {
					sawInit = true
				}
				if r.SenderSession == tr.thread.TargetSession {
					sawTarget = true
				}
			}
			if !sawInit || !sawTarget {
				return fmt.Errorf("cannot commit agreement on thread %s: both %s and %s must post a round first",
					req.ThreadID, tr.thread.InitiatorSession, tr.thread.TargetSession)
			}

			if _, err := conn.ExecContext(ctx, `
				UPDATE coord_threads SET status = ?, updated_at = ? WHERE thread_id = ?`,
				model.ThreadAgreed, nowStr, req.ThreadID,
			); err != nil {
				return fmt.Errorf("mark thread %s agreed: %w", req.ThreadID, err)
			}

			updates := make([]model.OwnershipUpdate, len(req.OwnershipUpdates))
			copy(updates, req.OwnershipUpdates)
			sort.Slice(updates, func(i, j int) bool {
				return updates[i].SessionID < updates[j].SessionID
			})

			statusUpdated := make(map[string]bool, len(updates))
			for _, upd := range updates {
				updatedStatus, err := applyOwnershipUpdateLocked(ctx, conn, upd, tr.thread.RepoRoot, now)
				if err != nil {
					return err
				}
				if updatedStatus {
					statusUpdated[strings.TrimSpace(upd.SessionID)] = true
				}
			}

			if err := restoreSessionsLocked(ctx, conn, tr, statusUpdated, now); err != nil {
				return err
			}
		} else {
			rounds, err := loadRoundsLocked(ctx, conn, req.ThreadID)
			if err != nil {
				return err
			}
			summary := strings.TrimSpace(req.EscalationSummary)
			if summary == "" {
				reason := "committed without agreement"
				if req.ActorSession != "" {
					reason = fmt.Sprintf("committed without agreement by %s", req.ActorSession)
				}
				summary = buildEscalationSummary(tr.thread, rounds, reason)
			}
			if _, err := conn.ExecContext(ctx, `
				UPDATE coord_threads SET status = ?, escalation_summary = ?, updated_at = ? WHERE thread_id = ?`,
				model.ThreadEscalated, summary, nowStr, req.ThreadID,
			); err != nil {
				return fmt.Errorf("mark thread %s escalated: %w", req.ThreadID, err)
			}
			if err := restoreSessionsLocked(ctx, conn, tr, nil, now); err != nil {
				return err
			}
		}

		updated, err := getThreadRowLocked(ctx, conn, req.ThreadID)
		if err != nil {
			return err
		}
		rounds, err := loadRoundsLocked(ctx, conn, req.ThreadID)
		if err != nil {
			return err
		}
		updated.thread.Rounds = rounds
		out = updated.thread
		return nil
	})
	if err != nil {
		return model.CoordThread{}, err
	}
	return out, nil
}

// GetThread auto-expires stale open threads and returns the thread with its rounds sorted by round.
func (s *Store) GetThread(threadID string) (model.CoordThread, error) {
	ctx := context.Background()
	var out model.CoordThread
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := expireStaleThreadsLocked(ctx, conn, time.Now().UTC()); err != nil {
			return err
		}
		tr, err := getThreadRowLocked(ctx, conn, threadID)
		if err != nil {
			return err
		}
		rounds, err := loadRoundsLocked(ctx, conn, threadID)
		if err != nil {
			return err
		}
		tr.thread.Rounds = rounds
		out = tr.thread
		return nil
	})
	if err != nil {
		return model.CoordThread{}, err
	}
	return out, nil
}

// ListPendingThreadsFor auto-expires stale open threads and returns open threads involving sessionID.
func (s *Store) ListPendingThreadsFor(sessionID string) ([]model.CoordThread, error) {
	ctx := context.Background()
	var out []model.CoordThread
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := expireStaleThreadsLocked(ctx, conn, time.Now().UTC()); err != nil {
			return err
		}
		rows, err := conn.QueryContext(ctx,
			`SELECT `+threadSelectCols+` FROM coord_threads
			 WHERE status = ? AND (initiator_session = ? OR target_session = ?)
			 ORDER BY updated_at DESC, thread_id ASC`,
			model.ThreadOpen, sessionID, sessionID,
		)
		if err != nil {
			return fmt.Errorf("list pending threads for %s: %w", sessionID, err)
		}
		var threads []model.CoordThread
		for rows.Next() {
			tr, err := scanThreadRow(rows)
			if err != nil {
				_ = rows.Close()
				return err
			}
			threads = append(threads, tr.thread)
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
		for i := range threads {
			rounds, err := loadRoundsLocked(ctx, conn, threads[i].ThreadID)
			if err != nil {
				return err
			}
			threads[i].Rounds = rounds
		}
		out = threads
		return nil
	})
	if err != nil {
		return nil, err
	}
	if out == nil {
		out = []model.CoordThread{}
	}
	return out, nil
}

// ListRecentThreads auto-expires stale open threads and returns recent threads ordered by updated_at DESC.
func (s *Store) ListRecentThreads(repoRoot string, limit int) ([]model.CoordThread, error) {
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	repoRoot = strings.TrimSpace(repoRoot)
	ctx := context.Background()
	var out []model.CoordThread
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := expireStaleThreadsLocked(ctx, conn, time.Now().UTC()); err != nil {
			return err
		}
		var (
			rows *sql.Rows
			err  error
		)
		if repoRoot != "" {
			rows, err = conn.QueryContext(ctx,
				`SELECT `+threadSelectCols+` FROM coord_threads
				 WHERE repo_root = ?
				 ORDER BY updated_at DESC, thread_id ASC
				 LIMIT ?`,
				repoRoot, limit,
			)
		} else {
			rows, err = conn.QueryContext(ctx,
				`SELECT `+threadSelectCols+` FROM coord_threads
				 ORDER BY updated_at DESC, thread_id ASC
				 LIMIT ?`,
				limit,
			)
		}
		if err != nil {
			return fmt.Errorf("list recent threads: %w", err)
		}
		var threads []model.CoordThread
		for rows.Next() {
			tr, scanErr := scanThreadRow(rows)
			if scanErr != nil {
				_ = rows.Close()
				return scanErr
			}
			threads = append(threads, tr.thread)
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
		for i := range threads {
			rounds, err := loadRoundsLocked(ctx, conn, threads[i].ThreadID)
			if err != nil {
				return err
			}
			threads[i].Rounds = rounds
		}
		out = threads
		return nil
	})
	if err != nil {
		return nil, err
	}
	if out == nil {
		out = []model.CoordThread{}
	}
	return out, nil
}

// AgreedCoordinationTTL bounds how long an agreed coordination thread grants edit overlap allowance (V1 fix).
const AgreedCoordinationTTL = 4 * time.Hour

// HasAgreedCoordination reports whether sessionA and sessionB have a recent (within TTL)
// 2-party agreed coordination thread in repoRoot (or with empty repo_root).
func (s *Store) HasAgreedCoordination(sessionA, sessionB, repoRoot string) (bool, error) {
	a := strings.TrimSpace(sessionA)
	b := strings.TrimSpace(sessionB)
	repo := strings.TrimSpace(repoRoot)
	if a == "" || b == "" {
		return false, nil
	}
	cutoff := formatTime(time.Now().UTC().Add(-AgreedCoordinationTTL))
	var count int
	err := s.db.QueryRow(`
		SELECT COUNT(1) FROM coord_threads
		WHERE status = ?
		  AND updated_at >= ?
		  AND ((initiator_session = ? AND target_session = ?) OR (initiator_session = ? AND target_session = ?))
		  AND (repo_root = ? OR repo_root = '' OR ? = '')`,
		model.ThreadAgreed, cutoff, a, b, b, a, repo, repo,
	).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("check agreed coordination %s/%s: %w", a, b, err)
	}
	return count > 0, nil
}
