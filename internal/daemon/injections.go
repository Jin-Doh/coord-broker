package daemon

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

// EnqueueInjection persists a unified session injection (overseer note, doom-loop nudge,
// urgent rollback post-mortem, immunity alert, or kill-switch notice).
func EnqueueInjection(
	ctx context.Context,
	st *store.Store,
	sessionID, source, priority, body string,
) (model.SessionInjection, error) {
	if st == nil || st.DB() == nil {
		return model.SessionInjection{}, errors.New("daemon: store is required")
	}
	sessionID = strings.TrimSpace(sessionID)
	source = strings.TrimSpace(source)
	priority = strings.ToLower(strings.TrimSpace(priority))
	body = crypto.RedactString(strings.TrimSpace(body))

	if sessionID == "" {
		return model.SessionInjection{}, errors.New("daemon: session_id is required")
	}
	if body == "" {
		return model.SessionInjection{}, errors.New("daemon: injection body is required")
	}
	if source == "" {
		source = "overseer"
	}
	if priority == "" {
		priority = "normal"
	}
	if priority != "normal" && priority != "urgent" {
		return model.SessionInjection{}, fmt.Errorf("daemon: invalid injection priority %q", priority)
	}

	randHex, err := crypto.RandomHex(12)
	if err != nil {
		return model.SessionInjection{}, err
	}
	inj := model.SessionInjection{
		ID:        "inj_" + randHex,
		SessionID: sessionID,
		Source:    source,
		Priority:  priority,
		Body:      body,
		CreatedAt: time.Now().UTC(),
	}
	_, err = st.DB().ExecContext(
		ctx,
		`INSERT INTO session_injections (id, session_id, source, priority, body, created_at, delivered_at, acked_at)
		 VALUES (?, ?, ?, ?, ?, ?, '', '')`,
		inj.ID, inj.SessionID, inj.Source, inj.Priority, inj.Body, fmtDBTime(inj.CreatedAt),
	)
	if err != nil {
		return model.SessionInjection{}, fmt.Errorf("insert session injection: %w", err)
	}
	return inj, nil
}

// PopPendingInjections returns undelivered, unacked injections for sessionID ordered with
// urgent entries first, then oldest first. When markDelivered is true, delivered_at is stamped atomically.
func PopPendingInjections(
	ctx context.Context,
	st *store.Store,
	sessionID string,
	markDelivered bool,
) ([]model.SessionInjection, error) {
	if st == nil || st.DB() == nil {
		return nil, errors.New("daemon: store is required")
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, errors.New("daemon: session_id is required")
	}

	conn, err := st.DB().Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire sqlite conn: %w", err)
	}
	defer func() { _ = conn.Close() }()

	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return nil, fmt.Errorf("begin immediate: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(ctx, "ROLLBACK")
		}
	}()

	rows, err := conn.QueryContext(
		ctx,
		`SELECT id, session_id, source, priority, body, created_at, delivered_at, acked_at
		 FROM session_injections
		 WHERE session_id = ? AND acked_at = '' AND delivered_at = ''
		 ORDER BY CASE WHEN priority = 'urgent' THEN 0 ELSE 1 END ASC, created_at ASC`,
		sessionID,
	)
	if err != nil {
		return nil, fmt.Errorf("query pending injections: %w", err)
	}
	out := make([]model.SessionInjection, 0)
	var ids []string
	for rows.Next() {
		var (
			inj        model.SessionInjection
			createdStr string
			delivStr   string
			ackedStr   string
		)
		if err := rows.Scan(&inj.ID, &inj.SessionID, &inj.Source, &inj.Priority, &inj.Body, &createdStr, &delivStr, &ackedStr); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("scan pending injection: %w", err)
		}
		if t, err := parseDBTime(createdStr); err == nil {
			inj.CreatedAt = t
		}
		if delivStr != "" {
			if t, err := parseDBTime(delivStr); err == nil {
				inj.DeliveredAt = &t
			}
		}
		if ackedStr != "" {
			if t, err := parseDBTime(ackedStr); err == nil {
				inj.AckedAt = &t
			}
		}
		out = append(out, inj)
		ids = append(ids, inj.ID)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("iterate pending injections: %w", err)
	}
	_ = rows.Close()

	if markDelivered && len(ids) > 0 {
		now := time.Now().UTC()
		nowStr := fmtDBTime(now)
		for i, id := range ids {
			if _, err := conn.ExecContext(
				ctx,
				`UPDATE session_injections SET delivered_at = ? WHERE id = ? AND delivered_at = ''`,
				nowStr, id,
			); err != nil {
				return nil, fmt.Errorf("mark injection delivered %q: %w", id, err)
			}
			ts := now
			out[i].DeliveredAt = &ts
		}
	}

	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return nil, fmt.Errorf("commit pop injections: %w", err)
	}
	committed = true
	return out, nil
}

// HasUrgentInjection reports whether sessionID has any undelivered, unacked urgent injection.
func HasUrgentInjection(ctx context.Context, st *store.Store, sessionID string) (bool, error) {
	if st == nil || st.DB() == nil {
		return false, errors.New("daemon: store is required")
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return false, nil
	}
	var count int
	err := st.DB().QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM session_injections
		 WHERE session_id = ? AND priority = 'urgent' AND acked_at = '' AND delivered_at = ''`,
		sessionID,
	).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("check urgent injection: %w", err)
	}
	return count > 0, nil
}
