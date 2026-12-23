package policy

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	defaultDecisionTTL = 45 * time.Minute
	decisionSelectCols = `decision_id, kind, tier, repo_uid, session_id, job_id,
		head_sha, diff_tree_hash, title, evidence_json, status, note, created_at, resolved_at,
		updated_at, expires_at, hit_count`
)

// Decision queue errors.
var (
	ErrDiffTreeMismatch = errors.New("decision expected_diff_tree_hash mismatch")
	ErrDecisionClosed   = errors.New("decision is no longer pending")
)

// ResolveDecisionRequest resolves a pending DecisionCard.
type ResolveDecisionRequest struct {
	DecisionID           string    `json:"decision_id"`
	Status               string    `json:"status"` // approved | rejected | downgraded
	ExpectedDiffTreeHash string    `json:"expected_diff_tree_hash"`
	Note                 string    `json:"note,omitempty"`
	Nonce                string    `json:"nonce,omitempty"`
	ExpiresAt            time.Time `json:"expires_at,omitempty"`
	Ed25519Sig           string    `json:"ed25519_sig,omitempty"`
	// LocalHumanUI is a Go-only, non-JSON field set exclusively by the local app-only Control Room MCP tool.
	LocalHumanUI bool `json:"-"`
}

// SignResolveDecisionRequest signs req with priv (excluding Ed25519Sig).
func SignResolveDecisionRequest(priv ed25519.PrivateKey, req ResolveDecisionRequest) (ResolveDecisionRequest, error) {
	req.Ed25519Sig = ""
	sig, err := crypto.SignCanonical(priv, req)
	if err != nil {
		return ResolveDecisionRequest{}, err
	}
	req.Ed25519Sig = sig
	return req, nil
}

func requiresOperatorSig(card model.DecisionCard, targetStatus string) bool {
	if targetStatus != "approved" {
		return false
	}
	return strings.EqualFold(card.Tier, "L3") ||
		card.Kind == "L3_MUTATION_APPROVAL" ||
		card.Kind == "CONSTITUTION_AMENDMENT"
}

// RequiresOperatorSignature reports whether approving card from the local Control Room UI
// requires an out-of-band operator Ed25519 signature (e.g. signed CLI command).
func RequiresOperatorSignature(card model.DecisionCard, hasOperatorPub bool) bool {
	if !requiresOperatorSig(card, "approved") {
		return false
	}
	if card.Kind == "CONSTITUTION_AMENDMENT" {
		return true
	}
	return hasOperatorPub
}

// CreateDecision inserts a new pending DecisionCard into decision_queue.
func (e *Engine) CreateDecision(ctx context.Context, card model.DecisionCard) (model.DecisionCard, error) {
	if strings.TrimSpace(card.Title) == "" || strings.TrimSpace(card.Kind) == "" {
		return model.DecisionCard{}, errors.New("decision kind and title are required")
	}
	if strings.TrimSpace(card.DecisionID) == "" {
		idHex, err := crypto.RandomHex(8)
		if err != nil {
			return model.DecisionCard{}, err
		}
		card.DecisionID = "dec-" + idHex
	}
	if card.Tier == "" {
		card.Tier = "L2"
	}
	now := e.Now()
	card.Status = "pending"
	card.CreatedAt = now
	if card.UpdatedAt == nil || card.UpdatedAt.IsZero() {
		u := now
		card.UpdatedAt = &u
	}
	if card.HitCount < 1 {
		card.HitCount = 1
	}
	if len(card.Evidence) == 0 {
		card.Evidence = json.RawMessage("{}")
	}
	expiresStr := ""
	if card.ExpiresAt != nil && !card.ExpiresAt.IsZero() {
		expiresStr = FormatTimestamp(*card.ExpiresAt)
	}
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
			INSERT INTO decision_queue (
				decision_id, kind, tier, repo_uid, session_id, job_id,
				head_sha, diff_tree_hash, title, evidence_json, status, note,
				created_at, resolved_at, updated_at, expires_at, hit_count
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?)`,
			card.DecisionID, card.Kind, card.Tier, card.RepoUID, card.SessionID, card.JobID,
			card.HeadSHA, card.DiffTreeHash, card.Title, string(card.Evidence), card.Status, card.Note,
			FormatTimestamp(card.CreatedAt), FormatTimestamp(*card.UpdatedAt), expiresStr, card.HitCount,
		)
		return err
	})
	if err != nil {
		return model.DecisionCard{}, fmt.Errorf("create decision %s: %w", card.DecisionID, err)
	}
	return card, nil
}

// UpsertOrRefreshDecision deduplicates pending or expired decisions matching (kind, session_id, diff_tree_hash)
// in place—refreshing updated_at/expires_at and incrementing hit_count—while preserving immutable audit rows
// in approved/consumed/rejected/downgraded states. Returns (card, refreshed, err).
func (e *Engine) UpsertOrRefreshDecision(ctx context.Context, card model.DecisionCard, ttl time.Duration) (model.DecisionCard, bool, error) {
	if strings.TrimSpace(card.Title) == "" || strings.TrimSpace(card.Kind) == "" {
		return model.DecisionCard{}, false, errors.New("decision kind and title are required")
	}
	if ttl <= 0 {
		ttl = defaultDecisionTTL
	}
	if card.Tier == "" {
		card.Tier = "L2"
	}
	if len(card.Evidence) == 0 {
		card.Evidence = json.RawMessage("{}")
	}

	now := e.Now()
	exp := now.Add(ttl)
	nowStr := FormatTimestamp(now)
	expStr := FormatTimestamp(exp)

	var (
		out       model.DecisionCard
		refreshed bool
	)
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if strings.TrimSpace(card.SessionID) != "" && strings.TrimSpace(card.DiffTreeHash) != "" {
			row := conn.QueryRowContext(ctx, `
				SELECT `+decisionSelectCols+`
				FROM decision_queue
				WHERE kind = ? AND session_id = ? AND diff_tree_hash = ? AND status IN ('pending', 'expired')
				ORDER BY created_at DESC LIMIT 1`,
				card.Kind, card.SessionID, card.DiffTreeHash,
			)
			existing, err := scanDecisionCard(row)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("lookup existing decision: %w", err)
			}
			if err == nil {
				if _, err := conn.ExecContext(ctx, `
					UPDATE decision_queue
					SET status = 'pending',
					    title = ?,
					    evidence_json = ?,
					    repo_uid = ?,
					    head_sha = ?,
					    updated_at = ?,
					    expires_at = ?,
					    resolved_at = '',
					    note = '',
					    hit_count = CASE WHEN hit_count < 1 THEN 2 ELSE hit_count + 1 END
					WHERE decision_id = ?`,
					card.Title, string(card.Evidence), card.RepoUID, card.HeadSHA,
					nowStr, expStr, existing.DecisionID,
				); err != nil {
					return fmt.Errorf("refresh decision %s: %w", existing.DecisionID, err)
				}
				existing.Status = "pending"
				existing.Title = card.Title
				existing.Evidence = card.Evidence
				existing.RepoUID = card.RepoUID
				existing.HeadSHA = card.HeadSHA
				u := now
				ex := exp
				existing.UpdatedAt = &u
				existing.ExpiresAt = &ex
				existing.ResolvedAt = nil
				existing.Note = ""
				if existing.HitCount < 1 {
					existing.HitCount = 2
				} else {
					existing.HitCount++
				}
				out = existing
				refreshed = true
				return nil
			}
		}

		if strings.TrimSpace(card.DecisionID) == "" {
			idHex, err := crypto.RandomHex(8)
			if err != nil {
				return err
			}
			card.DecisionID = "dec-" + idHex
		}
		card.Status = "pending"
		card.CreatedAt = now
		u := now
		ex := exp
		card.UpdatedAt = &u
		card.ExpiresAt = &ex
		card.ResolvedAt = nil
		card.HitCount = 1

		if _, err := conn.ExecContext(ctx, `
			INSERT INTO decision_queue (
				decision_id, kind, tier, repo_uid, session_id, job_id,
				head_sha, diff_tree_hash, title, evidence_json, status, note,
				created_at, resolved_at, updated_at, expires_at, hit_count
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?)`,
			card.DecisionID, card.Kind, card.Tier, card.RepoUID, card.SessionID, card.JobID,
			card.HeadSHA, card.DiffTreeHash, card.Title, string(card.Evidence), card.Status, card.Note,
			nowStr, nowStr, expStr, card.HitCount,
		); err != nil {
			return fmt.Errorf("insert decision %s: %w", card.DecisionID, err)
		}
		out = card
		refreshed = false
		return nil
	})
	if err != nil {
		return model.DecisionCard{}, false, err
	}
	return out, refreshed, nil
}

func scanDecisionCard(row interface{ Scan(...any) error }) (model.DecisionCard, error) {
	var (
		c           model.DecisionCard
		evStr       string
		createdStr  string
		resolvedStr string
		updatedStr  string
		expiresStr  string
	)
	if err := row.Scan(
		&c.DecisionID, &c.Kind, &c.Tier, &c.RepoUID, &c.SessionID, &c.JobID,
		&c.HeadSHA, &c.DiffTreeHash, &c.Title, &evStr, &c.Status, &c.Note,
		&createdStr, &resolvedStr, &updatedStr, &expiresStr, &c.HitCount,
	); err != nil {
		return model.DecisionCard{}, err
	}
	c.Evidence = json.RawMessage(evStr)
	var err error
	if c.CreatedAt, err = parseTime(createdStr); err != nil {
		return model.DecisionCard{}, err
	}
	if resolvedStr != "" {
		t, err := parseTime(resolvedStr)
		if err != nil {
			return model.DecisionCard{}, err
		}
		c.ResolvedAt = &t
	}
	if updatedStr != "" {
		t, err := parseTime(updatedStr)
		if err != nil {
			return model.DecisionCard{}, err
		}
		c.UpdatedAt = &t
	}
	if expiresStr != "" {
		t, err := parseTime(expiresStr)
		if err != nil {
			return model.DecisionCard{}, err
		}
		c.ExpiresAt = &t
	}
	return c, nil
}

// GetDecision fetches a single DecisionCard by ID.
func (e *Engine) GetDecision(ctx context.Context, decisionID string) (model.DecisionCard, error) {
	row := e.st.DB().QueryRowContext(ctx, `SELECT `+decisionSelectCols+` FROM decision_queue WHERE decision_id = ?`, decisionID)
	card, err := scanDecisionCard(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.DecisionCard{}, store.ErrNotFound
	}
	return card, err
}

// ListPending returns pending decisions ordered oldest-first (optionally filtered by repoUID).
func (e *Engine) ListPending(ctx context.Context, repoUID string) ([]model.DecisionCard, error) {
	query := `SELECT ` + decisionSelectCols + ` FROM decision_queue WHERE status = 'pending'`
	var args []any
	if strings.TrimSpace(repoUID) != "" {
		query += ` AND repo_uid = ?`
		args = append(args, repoUID)
	}
	query += ` ORDER BY created_at ASC, decision_id ASC`
	rows, err := e.st.DB().QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list pending decisions: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]model.DecisionCard, 0)
	for rows.Next() {
		c, err := scanDecisionCard(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// ListRecent returns all pending decisions (most recently updated/bumped first) followed by up to
// resolvedLimit most recent resolved decisions (approved|rejected|downgraded|consumed|expired),
// optionally filtered by repoUID.
func (e *Engine) ListRecent(ctx context.Context, repoUID string, resolvedLimit int) ([]model.DecisionCard, error) {
	pendingQuery := `SELECT ` + decisionSelectCols + ` FROM decision_queue WHERE status = 'pending'`
	var pendingArgs []any
	if strings.TrimSpace(repoUID) != "" {
		pendingQuery += ` AND repo_uid = ?`
		pendingArgs = append(pendingArgs, repoUID)
	}
	pendingQuery += ` ORDER BY COALESCE(NULLIF(updated_at, ''), created_at) DESC, decision_id ASC`

	pRows, err := e.st.DB().QueryContext(ctx, pendingQuery, pendingArgs...)
	if err != nil {
		return nil, fmt.Errorf("list recent pending decisions: %w", err)
	}
	defer func() { _ = pRows.Close() }()
	pending := make([]model.DecisionCard, 0)
	for pRows.Next() {
		c, err := scanDecisionCard(pRows)
		if err != nil {
			return nil, err
		}
		pending = append(pending, c)
	}
	if err := pRows.Err(); err != nil {
		return nil, err
	}

	if resolvedLimit <= 0 {
		return pending, nil
	}
	if resolvedLimit > 200 {
		resolvedLimit = 200
	}

	query := `SELECT ` + decisionSelectCols + `
		FROM decision_queue
		WHERE status IN ('approved', 'rejected', 'downgraded', 'consumed', 'expired')`
	var args []any
	if strings.TrimSpace(repoUID) != "" {
		query += ` AND repo_uid = ?`
		args = append(args, repoUID)
	}
	query += ` ORDER BY COALESCE(NULLIF(resolved_at, ''), created_at) DESC, decision_id DESC LIMIT ?`
	args = append(args, resolvedLimit)

	rows, err := e.st.DB().QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list recent resolved decisions: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]model.DecisionCard, 0, len(pending)+resolvedLimit)
	out = append(out, pending...)
	for rows.Next() {
		c, err := scanDecisionCard(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// ListDecisionRepos returns distinct non-empty repo_uid values present in decision_queue.
func (e *Engine) ListDecisionRepos(ctx context.Context) ([]string, error) {
	rows, err := e.st.DB().QueryContext(ctx, `
		SELECT DISTINCT repo_uid
		FROM decision_queue
		WHERE repo_uid != ''
		ORDER BY repo_uid ASC`)
	if err != nil {
		return nil, fmt.Errorf("list decision repos: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]string, 0)
	for rows.Next() {
		var r string
		if err := rows.Scan(&r); err != nil {
			return nil, err
		}
		if r = strings.TrimSpace(r); r != "" {
			out = append(out, r)
		}
	}
	return out, rows.Err()
}

// ExpireStaleL3Decisions expires pending L3_MUTATION_APPROVAL cards past expires_at (or older than
// pendingTTL when expires_at is empty) or referencing non-existent/done sessions, and approved
// L3_MUTATION_APPROVAL cards whose resolved_at is older than approvedTTL.
// CONSTITUTION_AMENDMENT and BUDGET_OR_LOOP_BREACH cards are exempt from short TTL expiry.
func (e *Engine) ExpireStaleL3Decisions(ctx context.Context, pendingTTL, approvedTTL time.Duration) (int64, error) {
	if pendingTTL <= 0 {
		pendingTTL = defaultDecisionTTL
	}
	if approvedTTL <= 0 {
		approvedTTL = 10 * time.Minute
	}
	now := e.Now()
	nowStr := FormatTimestamp(now)
	pendingCutoff := FormatTimestamp(now.Add(-pendingTTL))
	approvedCutoff := FormatTimestamp(now.Add(-approvedTTL))

	var expired int64
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		res1, err := conn.ExecContext(ctx, `
			UPDATE decision_queue
			SET status = 'expired',
			    resolved_at = ?,
			    updated_at = ?,
			    note = CASE
			        WHEN note = '' THEN 'expired: stale or session ended'
			        ELSE note || '; expired: stale or session ended'
			    END
			WHERE kind = 'L3_MUTATION_APPROVAL'
			  AND status = 'pending'
			  AND (
			      (expires_at != '' AND expires_at < ?)
			      OR (expires_at = '' AND created_at < ?)
			      OR (
			          session_id != ''
			          AND NOT EXISTS (
			              SELECT 1 FROM sessions s
			              WHERE s.session_id = decision_queue.session_id
			                AND s.status != 'done'
			          )
			      )
			  )`,
			nowStr, nowStr, nowStr, pendingCutoff,
		)
		if err != nil {
			return fmt.Errorf("expire stale pending L3 decisions: %w", err)
		}
		if n, _ := res1.RowsAffected(); n > 0 {
			expired += n
		}

		res2, err := conn.ExecContext(ctx, `
			UPDATE decision_queue
			SET status = 'expired',
			    resolved_at = ?,
			    updated_at = ?,
			    note = CASE
			        WHEN note = '' THEN 'expired: approval window elapsed'
			        ELSE note || '; expired: approval window elapsed'
			    END
			WHERE kind = 'L3_MUTATION_APPROVAL'
			  AND status = 'approved'
			  AND resolved_at != ''
			  AND resolved_at < ?`,
			nowStr, nowStr, approvedCutoff,
		)
		if err != nil {
			return fmt.Errorf("expire stale approved L3 decisions: %w", err)
		}
		if n, _ := res2.RowsAffected(); n > 0 {
			expired += n
		}
		return nil
	})
	return expired, err
}

// ResolveDecision transitions a pending decision atomically, checking expected_diff_tree_hash
// and requiring operator_ed25519 signature + single-use nonce for L3 / CONSTITUTION_AMENDMENT approvals.
func (e *Engine) ResolveDecision(ctx context.Context, req ResolveDecisionRequest) (model.DecisionCard, error) {
	switch req.Status {
	case "approved", "rejected", "downgraded":
	default:
		return model.DecisionCard{}, fmt.Errorf("invalid decision status %q", req.Status)
	}
	now := e.Now()
	nowStr := FormatTimestamp(now)
	var out model.DecisionCard
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		row := conn.QueryRowContext(ctx, `SELECT `+decisionSelectCols+` FROM decision_queue WHERE decision_id = ?`, req.DecisionID)
		card, err := scanDecisionCard(row)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return err
		}
		if card.Status != "pending" {
			return ErrDecisionClosed
		}
		if card.DiffTreeHash != "" && req.ExpectedDiffTreeHash != card.DiffTreeHash {
			return fmt.Errorf("%w: got %q want %q", ErrDiffTreeMismatch, req.ExpectedDiffTreeHash, card.DiffTreeHash)
		}
		if requiresOperatorSig(card, req.Status) {
			allowLocalNoKey := req.LocalHumanUI && len(e.operatorPub) == 0 && card.Kind != "CONSTITUTION_AMENDMENT"
			if !allowLocalNoKey {
				if req.Ed25519Sig == "" {
					return ErrInvalidSignature
				}
				if req.ExpiresAt.IsZero() || !now.Before(req.ExpiresAt) {
					return ErrExpired
				}
				unsigned := req
				unsigned.Ed25519Sig = ""
				if !crypto.VerifyCanonical(e.operatorPub, unsigned, req.Ed25519Sig) {
					return ErrInvalidSignature
				}
				if err := consumeNonceConn(ctx, conn, req.Nonce, "decision:"+card.DecisionID, now, req.ExpiresAt); err != nil {
					return err
				}
			}
		}

		if _, err := conn.ExecContext(ctx, `
			UPDATE decision_queue SET status = ?, note = ?, resolved_at = ?, updated_at = ? WHERE decision_id = ?`,
			req.Status, strings.TrimSpace(req.Note), nowStr, nowStr, card.DecisionID,
		); err != nil {
			return err
		}
		card.Status = req.Status
		card.Note = strings.TrimSpace(req.Note)
		r := now
		u := now
		card.ResolvedAt = &r
		card.UpdatedAt = &u
		out = card
		return nil
	})
	return out, err
}
