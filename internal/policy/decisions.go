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
	card.Status = "pending"
	card.CreatedAt = e.Now()
	if len(card.Evidence) == 0 {
		card.Evidence = json.RawMessage("{}")
	}
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
			INSERT INTO decision_queue (
				decision_id, kind, tier, repo_uid, session_id, job_id,
				head_sha, diff_tree_hash, title, evidence_json, status, note, created_at, resolved_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '')`,
			card.DecisionID, card.Kind, card.Tier, card.RepoUID, card.SessionID, card.JobID,
			card.HeadSHA, card.DiffTreeHash, card.Title, string(card.Evidence), card.Status, card.Note, formatTime(card.CreatedAt),
		)
		return err
	})
	if err != nil {
		return model.DecisionCard{}, fmt.Errorf("create decision %s: %w", card.DecisionID, err)
	}
	return card, nil
}

func scanDecisionCard(row interface{ Scan(...any) error }) (model.DecisionCard, error) {
	var (
		c           model.DecisionCard
		evStr       string
		createdStr  string
		resolvedStr string
	)
	if err := row.Scan(
		&c.DecisionID, &c.Kind, &c.Tier, &c.RepoUID, &c.SessionID, &c.JobID,
		&c.HeadSHA, &c.DiffTreeHash, &c.Title, &evStr, &c.Status, &c.Note, &createdStr, &resolvedStr,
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
	return c, nil
}

// GetDecision fetches a single DecisionCard by ID.
func (e *Engine) GetDecision(ctx context.Context, decisionID string) (model.DecisionCard, error) {
	row := e.st.DB().QueryRowContext(ctx, `
		SELECT decision_id, kind, tier, repo_uid, session_id, job_id,
		       head_sha, diff_tree_hash, title, evidence_json, status, note, created_at, resolved_at
		FROM decision_queue WHERE decision_id = ?`, decisionID)
	card, err := scanDecisionCard(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.DecisionCard{}, store.ErrNotFound
	}
	return card, err
}

// ListPending returns pending decisions ordered oldest-first (optionally filtered by repoUID).
func (e *Engine) ListPending(ctx context.Context, repoUID string) ([]model.DecisionCard, error) {
	query := `
		SELECT decision_id, kind, tier, repo_uid, session_id, job_id,
		       head_sha, diff_tree_hash, title, evidence_json, status, note, created_at, resolved_at
		FROM decision_queue WHERE status = 'pending'`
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

// ListRecent returns all pending decisions (oldest-first) followed by up to resolvedLimit most recent
// resolved decisions (approved|rejected|downgraded|consumed|expired), optionally filtered by repoUID.
func (e *Engine) ListRecent(ctx context.Context, repoUID string, resolvedLimit int) ([]model.DecisionCard, error) {
	pending, err := e.ListPending(ctx, repoUID)
	if err != nil {
		return nil, err
	}
	if resolvedLimit <= 0 {
		return pending, nil
	}
	if resolvedLimit > 200 {
		resolvedLimit = 200
	}

	query := `
		SELECT decision_id, kind, tier, repo_uid, session_id, job_id,
		       head_sha, diff_tree_hash, title, evidence_json, status, note, created_at, resolved_at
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

// ExpireStaleL3Decisions expires pending L3_MUTATION_APPROVAL cards older than pendingTTL or referencing
// non-existent/done sessions, and approved L3_MUTATION_APPROVAL cards whose resolved_at is older than
// approvedTTL. CONSTITUTION_AMENDMENT and BUDGET_OR_LOOP_BREACH cards are exempt from short TTL expiry.
func (e *Engine) ExpireStaleL3Decisions(ctx context.Context, pendingTTL, approvedTTL time.Duration) (int64, error) {
	if pendingTTL <= 0 {
		pendingTTL = 45 * time.Minute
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
			    note = CASE
			        WHEN note = '' THEN 'expired: stale or session ended'
			        ELSE note || '; expired: stale or session ended'
			    END
			WHERE kind = 'L3_MUTATION_APPROVAL'
			  AND status = 'pending'
			  AND (
			      created_at < ?
			      OR (
			          session_id != ''
			          AND NOT EXISTS (
			              SELECT 1 FROM sessions s
			              WHERE s.session_id = decision_queue.session_id
			                AND s.status != 'done'
			          )
			      )
			  )`,
			nowStr, pendingCutoff,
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
			    note = CASE
			        WHEN note = '' THEN 'expired: approval window elapsed'
			        ELSE note || '; expired: approval window elapsed'
			    END
			WHERE kind = 'L3_MUTATION_APPROVAL'
			  AND status = 'approved'
			  AND resolved_at != ''
			  AND resolved_at < ?`,
			nowStr, approvedCutoff,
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
	var out model.DecisionCard
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		row := conn.QueryRowContext(ctx, `
			SELECT decision_id, kind, tier, repo_uid, session_id, job_id,
			       head_sha, diff_tree_hash, title, evidence_json, status, note, created_at, resolved_at
			FROM decision_queue WHERE decision_id = ?`, req.DecisionID)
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
			UPDATE decision_queue SET status = ?, note = ?, resolved_at = ? WHERE decision_id = ?`,
			req.Status, strings.TrimSpace(req.Note), formatTime(now), card.DecisionID,
		); err != nil {
			return err
		}
		card.Status = req.Status
		card.Note = strings.TrimSpace(req.Note)
		card.ResolvedAt = &now
		out = card
		return nil
	})
	return out, err
}
