package daemon

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

// DefaultExecTicketTTL is the default single-use lifetime of an ExecTicket.
const DefaultExecTicketTTL = 5 * time.Second

// ExecTicket errors.
var (
	ErrTicketNotFound = errors.New("daemon: exec ticket not found")
	ErrTicketExpired  = errors.New("daemon: exec ticket expired")
	ErrTicketConsumed = errors.New("daemon: exec ticket already consumed")
	ErrTicketMismatch = errors.New("daemon: exec ticket binding mismatch")
)

const dbTimeLayout = "2006-01-02T15:04:05.000000000Z"

func fmtDBTime(t time.Time) string {
	return t.UTC().Format(dbTimeLayout)
}

func parseDBTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse time %q: %w", s, err)
	}
	return t.UTC(), nil
}

// IssueExecTicket persists a 5s TTL single-use ExecTicket bound to (session_id, tool_name, args_hash).
func IssueExecTicket(
	ctx context.Context,
	st *store.Store,
	sessionID, toolName, argsHash string,
	ttl time.Duration,
	now time.Time,
) (model.ExecTicket, error) {
	if st == nil || st.DB() == nil {
		return model.ExecTicket{}, errors.New("daemon: store is required")
	}
	sessionID = strings.TrimSpace(sessionID)
	toolName = strings.TrimSpace(toolName)
	argsHash = strings.TrimSpace(argsHash)
	if sessionID == "" || toolName == "" || argsHash == "" {
		return model.ExecTicket{}, errors.New("daemon: session_id, tool_name, and args_hash are required")
	}
	if ttl <= 0 {
		ttl = DefaultExecTicketTTL
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	randHex, err := crypto.RandomHex(16)
	if err != nil {
		return model.ExecTicket{}, err
	}
	ticket := model.ExecTicket{
		TicketID:  "xt_" + randHex,
		SessionID: sessionID,
		ToolName:  toolName,
		ArgsHash:  argsHash,
		ExpiresAt: now.Add(ttl),
	}
	_, err = st.DB().ExecContext(
		ctx,
		`INSERT INTO exec_tickets (ticket_id, session_id, tool_name, args_hash, expires_at, consumed_at)
		 VALUES (?, ?, ?, ?, ?, '')`,
		ticket.TicketID, ticket.SessionID, ticket.ToolName, ticket.ArgsHash, fmtDBTime(ticket.ExpiresAt),
	)
	if err != nil {
		return model.ExecTicket{}, fmt.Errorf("insert exec ticket: %w", err)
	}
	return ticket, nil
}

// ConsumeExecTicket atomically validates and consumes a single-use ExecTicket.
// Fails if missing, already consumed, expired, or bound to a different session/tool/args_hash.
func ConsumeExecTicket(
	ctx context.Context,
	st *store.Store,
	ticketID, sessionID, toolName, argsHash string,
	now time.Time,
) error {
	if st == nil || st.DB() == nil {
		return errors.New("daemon: store is required")
	}
	ticketID = strings.TrimSpace(ticketID)
	sessionID = strings.TrimSpace(sessionID)
	toolName = strings.TrimSpace(toolName)
	argsHash = strings.TrimSpace(argsHash)
	if ticketID == "" {
		return ErrTicketNotFound
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	conn, err := st.DB().Conn(ctx)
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

	var (
		dbSession  string
		dbTool     string
		dbArgsHash string
		expStr     string
		consStr    string
	)
	err = conn.QueryRowContext(
		ctx,
		`SELECT session_id, tool_name, args_hash, expires_at, consumed_at
		 FROM exec_tickets WHERE ticket_id = ?`,
		ticketID,
	).Scan(&dbSession, &dbTool, &dbArgsHash, &expStr, &consStr)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrTicketNotFound
	}
	if err != nil {
		return fmt.Errorf("read exec ticket %q: %w", ticketID, err)
	}
	if consStr != "" {
		return ErrTicketConsumed
	}
	exp, err := parseDBTime(expStr)
	if err != nil {
		return err
	}
	if now.After(exp) {
		return ErrTicketExpired
	}
	if dbSession != sessionID || dbTool != toolName || dbArgsHash != argsHash {
		return ErrTicketMismatch
	}

	res, err := conn.ExecContext(
		ctx,
		`UPDATE exec_tickets SET consumed_at = ? WHERE ticket_id = ? AND consumed_at = ''`,
		fmtDBTime(now), ticketID,
	)
	if err != nil {
		return fmt.Errorf("consume exec ticket %q: %w", ticketID, err)
	}
	n, _ := res.RowsAffected()
	if n != 1 {
		return ErrTicketConsumed
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return fmt.Errorf("commit exec ticket %q: %w", ticketID, err)
	}
	committed = true
	return nil
}
