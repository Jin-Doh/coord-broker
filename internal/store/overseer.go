package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

const maxOverseerNoteRunes = 300

func generateNoteID() string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("note-%d", time.Now().UnixNano())
	}
	return "note-" + hex.EncodeToString(b[:])
}

// AddOverseerNote persists a new one-line directive for sessionID.
func (s *Store) AddOverseerNote(sessionID, note string) (model.OverseerNote, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return model.OverseerNote{}, errors.New("session_id is required")
	}
	text := strings.TrimSpace(strings.ReplaceAll(note, "\n", " "))
	if text == "" {
		return model.OverseerNote{}, errors.New("note is required")
	}
	if utf8.RuneCountInString(text) > maxOverseerNoteRunes {
		return model.OverseerNote{}, fmt.Errorf("note exceeds %d characters", maxOverseerNoteRunes)
	}

	now := time.Now().UTC()
	rec := model.OverseerNote{
		ID:        generateNoteID(),
		SessionID: sid,
		Note:      text,
		CreatedAt: now,
	}

	_, err := s.db.Exec(
		`INSERT INTO overseer_notes (id, session_id, note, created_at, delivered_at, acked_at)
		 VALUES (?, ?, ?, ?, '', '')`,
		rec.ID, rec.SessionID, rec.Note, formatTime(rec.CreatedAt),
	)
	if err != nil {
		return model.OverseerNote{}, fmt.Errorf("insert overseer note: %w", err)
	}
	return rec, nil
}

// ListOverseerNotes returns overseer notes filtered by optional sessionID and acked status.
func (s *Store) ListOverseerNotes(sessionID string, includeAcked bool) ([]model.OverseerNote, error) {
	sid := strings.TrimSpace(sessionID)
	var (
		query string
		args  []any
	)
	switch {
	case sid != "" && !includeAcked:
		query = `SELECT id, session_id, note, created_at, delivered_at, acked_at
			FROM overseer_notes WHERE session_id = ? AND acked_at = ''
			ORDER BY created_at ASC LIMIT 100`
		args = []any{sid}
	case sid != "" && includeAcked:
		query = `SELECT id, session_id, note, created_at, delivered_at, acked_at
			FROM overseer_notes WHERE session_id = ?
			ORDER BY created_at DESC LIMIT 100`
		args = []any{sid}
	case sid == "" && !includeAcked:
		query = `SELECT id, session_id, note, created_at, delivered_at, acked_at
			FROM overseer_notes WHERE acked_at = ''
			ORDER BY created_at DESC LIMIT 100`
	default:
		query = `SELECT id, session_id, note, created_at, delivered_at, acked_at
			FROM overseer_notes ORDER BY created_at DESC LIMIT 100`
	}

	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, fmt.Errorf("list overseer notes: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]model.OverseerNote, 0)
	for rows.Next() {
		var (
			rec          model.OverseerNote
			createdStr   string
			deliveredStr string
			ackedStr     string
		)
		if err := rows.Scan(&rec.ID, &rec.SessionID, &rec.Note, &createdStr, &deliveredStr, &ackedStr); err != nil {
			return nil, fmt.Errorf("scan overseer note: %w", err)
		}
		if t, err := parseTime(createdStr); err == nil {
			rec.CreatedAt = t
		}
		if deliveredStr != "" {
			if t, err := parseTime(deliveredStr); err == nil {
				rec.DeliveredAt = &t
			}
		}
		if ackedStr != "" {
			if t, err := parseTime(ackedStr); err == nil {
				rec.AckedAt = &t
			}
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate overseer notes: %w", err)
	}
	return out, nil
}

// MarkOverseerNotesDelivered stamps delivered_at on notes not yet marked delivered.
func (s *Store) MarkOverseerNotesDelivered(ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	nowStr := formatTime(time.Now().UTC())
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, err := s.db.ExecContext(
			ctx,
			`UPDATE overseer_notes SET delivered_at = ? WHERE id = ? AND delivered_at = ''`,
			nowStr, id,
		); err != nil {
			return fmt.Errorf("mark overseer note delivered %q: %w", id, err)
		}
	}
	return nil
}

// AckOverseerNote marks a single overseer note as acknowledged/dismissed.
func (s *Store) AckOverseerNote(id string) error {
	nid := strings.TrimSpace(id)
	if nid == "" {
		return errors.New("note id is required")
	}
	res, err := s.db.Exec(
		`UPDATE overseer_notes SET acked_at = ? WHERE id = ?`,
		formatTime(time.Now().UTC()), nid,
	)
	if err != nil {
		return fmt.Errorf("ack overseer note %q: %w", nid, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("ack overseer note rows %q: %w", nid, err)
	}
	if affected == 0 {
		return ErrNotFound
	}
	return nil
}
