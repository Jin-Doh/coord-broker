package mvcc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	SeqStateReserved     = "reserved"
	SeqStateMaterialized = "materialized"
	SeqStateMerged       = "merged"

	DefaultSequenceTTL   = 15 * time.Minute
	DefaultSequenceWidth = 5
)

// SequenceAllocator atomically allocates monotonic migration sequence numbers
// backed by SQLite sequence_allocators and sequence_leases.
type SequenceAllocator struct {
	db  *sql.DB
	Now func() time.Time
}

// NewSequenceAllocator constructs a SequenceAllocator backed by st.DB().
func NewSequenceAllocator(st *store.Store) *SequenceAllocator {
	return &SequenceAllocator{
		db:  st.DB(),
		Now: func() time.Time { return time.Now().UTC() },
	}
}

func (sa *SequenceAllocator) now() time.Time {
	if sa.Now != nil {
		return sa.Now().UTC()
	}
	return time.Now().UTC()
}

// FormatSequence formats seqNum as a zero-padded decimal string (e.g. 15 -> "00015").
func FormatSequence(seqNum, width int) string {
	if width <= 0 {
		width = DefaultSequenceWidth
	}
	return fmt.Sprintf("%0*d", width, seqNum)
}

// SeedHighWaterMark monotonically raises the allocator high-water mark for (repoRoot, namespace).
// Useful when discovering existing migration files on disk (e.g. highest existing 00014 -> next is 00015).
func (sa *SequenceAllocator) SeedHighWaterMark(ctx context.Context, repoRoot, namespace string, hwm int) error {
	if strings.TrimSpace(repoRoot) == "" || strings.TrimSpace(namespace) == "" {
		return errors.New("repo_root and namespace are required")
	}
	if hwm < 0 {
		return fmt.Errorf("invalid high water mark %d", hwm)
	}
	now := sa.now()
	return withImmediateTx(ctx, sa.db, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
			INSERT INTO sequence_allocators (repo_root, namespace, high_water_mark, updated_at)
			VALUES (?, ?, ?, ?)
			ON CONFLICT(repo_root, namespace) DO UPDATE SET
				high_water_mark = CASE WHEN excluded.high_water_mark > sequence_allocators.high_water_mark
					THEN excluded.high_water_mark ELSE sequence_allocators.high_water_mark END,
				updated_at = excluded.updated_at
		`, repoRoot, namespace, hwm, formatTime(now))
		return err
	})
}

// ReserveNext atomically reserves the next monotonic sequence number for (repoRoot, namespace).
// If 00015 is already reserved/materialized/merged by a sibling session, the caller receives 00016.
// relPathTemplate may contain "%05d" / "%d" and "%s" placeholders (or be a directory/empty).
func (sa *SequenceAllocator) ReserveNext(ctx context.Context, repoRoot, namespace, sessionID, slug, relPathTemplate string, ttl time.Duration) (model.SequenceLease, error) {
	if strings.TrimSpace(repoRoot) == "" || strings.TrimSpace(namespace) == "" || strings.TrimSpace(sessionID) == "" {
		return model.SequenceLease{}, errors.New("repo_root, namespace, and session_id are required")
	}
	if ttl <= 0 {
		ttl = DefaultSequenceTTL
	}
	slug = strings.TrimSpace(slug)
	now := sa.now()
	exp := now.Add(ttl)

	var out model.SequenceLease
	err := withImmediateTx(ctx, sa.db, func(conn *sql.Conn) error {
		// Remove expired unmaterialized reservations.
		if _, err := conn.ExecContext(ctx, `
			DELETE FROM sequence_leases
			WHERE repo_root = ? AND namespace = ? AND state = ? AND expires_at <= ?
		`, repoRoot, namespace, SeqStateReserved, formatTime(now)); err != nil {
			return err
		}

		// Ensure allocator row exists.
		if _, err := conn.ExecContext(ctx, `
			INSERT INTO sequence_allocators (repo_root, namespace, high_water_mark, updated_at)
			VALUES (?, ?, 0, ?)
			ON CONFLICT(repo_root, namespace) DO NOTHING
		`, repoRoot, namespace, formatTime(now)); err != nil {
			return err
		}

		var hwm int
		if err := conn.QueryRowContext(ctx, `
			SELECT high_water_mark FROM sequence_allocators
			WHERE repo_root = ? AND namespace = ?
		`, repoRoot, namespace).Scan(&hwm); err != nil {
			return err
		}

		var maxExisting int
		if err := conn.QueryRowContext(ctx, `
			SELECT COALESCE(MAX(seq_num), 0) FROM sequence_leases
			WHERE repo_root = ? AND namespace = ?
		`, repoRoot, namespace).Scan(&maxExisting); err != nil {
			return err
		}

		next := hwm
		if maxExisting > next {
			next = maxExisting
		}
		next++

		// Double-check against any pre-existing row for next.
		for {
			var count int
			if err := conn.QueryRowContext(ctx, `
				SELECT COUNT(1) FROM sequence_leases
				WHERE repo_root = ? AND namespace = ? AND seq_num = ?
			`, repoRoot, namespace, next).Scan(&count); err != nil {
				return err
			}
			if count == 0 {
				break
			}
			next++
		}

		relPath := formatSequencePath(relPathTemplate, next, slug)
		if _, err := conn.ExecContext(ctx, `
			UPDATE sequence_allocators
			SET high_water_mark = ?, updated_at = ?
			WHERE repo_root = ? AND namespace = ?
		`, next, formatTime(now), repoRoot, namespace); err != nil {
			return err
		}

		if _, err := conn.ExecContext(ctx, `
			INSERT INTO sequence_leases (repo_root, namespace, seq_num, session_id, slug, rel_path, state, expires_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		`, repoRoot, namespace, next, sessionID, slug, relPath, SeqStateReserved, formatTime(exp)); err != nil {
			return err
		}

		out = model.SequenceLease{
			RepoRoot:  repoRoot,
			Namespace: namespace,
			SeqNum:    next,
			SessionID: sessionID,
			Slug:      slug,
			RelPath:   relPath,
			State:     SeqStateReserved,
			ExpiresAt: exp,
		}
		return nil
	})
	if err != nil {
		return model.SequenceLease{}, err
	}
	return out, nil
}

func formatSequencePath(tmpl string, seqNum int, slug string) string {
	tmpl = strings.TrimSpace(tmpl)
	seqStr := FormatSequence(seqNum, DefaultSequenceWidth)
	if tmpl == "" {
		if slug == "" {
			return seqStr
		}
		return fmt.Sprintf("%s_%s.sql", seqStr, slug)
	}
	out := tmpl
	if strings.Contains(out, "{seq}") {
		out = strings.ReplaceAll(out, "{seq}", seqStr)
		out = strings.ReplaceAll(out, "{slug}", slug)
		return NormalizeRelPath(out)
	}
	if strings.Contains(out, "%05d") || strings.Contains(out, "%d") {
		if strings.Contains(out, "%s") {
			return NormalizeRelPath(fmt.Sprintf(out, seqNum, slug))
		}
		return NormalizeRelPath(fmt.Sprintf(out, seqNum))
	}
	if slug == "" {
		return NormalizeRelPath(out + "/" + seqStr + ".sql")
	}
	return NormalizeRelPath(fmt.Sprintf("%s/%s_%s.sql", out, seqStr, slug))
}

// MarkState transitions a sequence lease owned by sessionID to materialized or merged.
func (sa *SequenceAllocator) MarkState(ctx context.Context, repoRoot, namespace string, seqNum int, sessionID, state string) error {
	switch state {
	case SeqStateMaterialized, SeqStateMerged:
	default:
		return fmt.Errorf("invalid sequence lease state %q", state)
	}
	return withImmediateTx(ctx, sa.db, func(conn *sql.Conn) error {
		res, err := conn.ExecContext(ctx, `
			UPDATE sequence_leases
			SET state = ?
			WHERE repo_root = ? AND namespace = ? AND seq_num = ? AND session_id = ?
		`, state, repoRoot, namespace, seqNum, sessionID)
		if err != nil {
			return err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 0 {
			return fmt.Errorf("sequence lease %s#%d not found for session %s", namespace, seqNum, sessionID)
		}
		return nil
	})
}

// Release releases a still-reserved sequence lease owned by sessionID.
func (sa *SequenceAllocator) Release(ctx context.Context, repoRoot, namespace string, seqNum int, sessionID string) error {
	return withImmediateTx(ctx, sa.db, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
			DELETE FROM sequence_leases
			WHERE repo_root = ? AND namespace = ? AND seq_num = ? AND session_id = ? AND state = ?
		`, repoRoot, namespace, seqNum, sessionID, SeqStateReserved)
		return err
	})
}

// ListLeases returns all sequence leases for (repoRoot, namespace) ordered by seq_num.
func (sa *SequenceAllocator) ListLeases(ctx context.Context, repoRoot, namespace string) ([]model.SequenceLease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rows, err := sa.db.QueryContext(ctx, `
		SELECT repo_root, namespace, seq_num, session_id, slug, rel_path, state, expires_at
		FROM sequence_leases
		WHERE repo_root = ? AND namespace = ?
		ORDER BY seq_num ASC
	`, repoRoot, namespace)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []model.SequenceLease
	for rows.Next() {
		var l model.SequenceLease
		var exp string
		if err := rows.Scan(&l.RepoRoot, &l.Namespace, &l.SeqNum, &l.SessionID, &l.Slug, &l.RelPath, &l.State, &exp); err != nil {
			return nil, err
		}
		l.ExpiresAt = parseTime(exp)
		out = append(out, l)
	}
	return out, rows.Err()
}
