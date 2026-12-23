package mesh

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

// ErrInvalidSyncSig is returned when a sync_events delta fails node_ed25519 verification.
var ErrInvalidSyncSig = errors.New("invalid node_ed25519 signature on sync_event")

// SyncLog manages the Class B append-only signed delta log in sync_events.
type SyncLog struct {
	st  *store.Store
	now func() time.Time
}

// NewSyncLog creates a SyncLog backed by st.
func NewSyncLog(st *store.Store, nowFn func() time.Time) *SyncLog {
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &SyncLog{st: st, now: nowFn}
}

func canonicalSyncEvent(ev model.SyncEvent) model.SyncEvent {
	// Seq is local autoincrement; exclude Seq and Sig from the cross-node signature.
	return model.SyncEvent{
		OriginNode: ev.OriginNode,
		Entity:     ev.Entity,
		PK:         ev.PK,
		HLCTS:      ev.HLCTS,
		Op:         ev.Op,
		Payload:    ev.Payload,
	}
}

// VerifyEvent verifies ev.Sig against pubKeys[ev.OriginNode].
func VerifyEvent(ev model.SyncEvent, pubKeys map[string]ed25519.PublicKey) bool {
	if ev.Sig == "" {
		return false
	}
	pub, ok := pubKeys[ev.OriginNode]
	if !ok {
		return false
	}
	return crypto.VerifyCanonical(pub, canonicalSyncEvent(ev), ev.Sig)
}

// AppendEvent signs a new Class B delta with node_ed25519 and appends it with monotonic HLC.
func (l *SyncLog) AppendEvent(ctx context.Context, originNode string, priv ed25519.PrivateKey, entity, pk, op string, payload json.RawMessage) (model.SyncEvent, error) {
	if strings.TrimSpace(originNode) == "" || strings.TrimSpace(entity) == "" || strings.TrimSpace(pk) == "" {
		return model.SyncEvent{}, errors.New("origin_node, entity, and pk are required")
	}
	if op != "upsert" && op != "delete" {
		return model.SyncEvent{}, fmt.Errorf("invalid sync op %q", op)
	}
	if len(payload) == 0 {
		payload = json.RawMessage("{}")
	}
	var out model.SyncEvent
	err := withImmediateTx(ctx, l.st, func(conn *sql.Conn) error {
		var lastHLC int64
		_ = conn.QueryRowContext(ctx, `SELECT COALESCE(MAX(hlc_ts), 0) FROM sync_events`).Scan(&lastHLC)
		hlc := l.now().UTC().UnixMilli()
		if hlc <= lastHLC {
			hlc = lastHLC + 1
		}
		ev := model.SyncEvent{
			OriginNode: originNode,
			Entity:     entity,
			PK:         pk,
			HLCTS:      hlc,
			Op:         op,
			Payload:    payload,
		}
		sig, err := crypto.SignCanonical(priv, canonicalSyncEvent(ev))
		if err != nil {
			return err
		}
		ev.Sig = sig
		res, err := conn.ExecContext(ctx, `
			INSERT INTO sync_events (origin_node, entity, pk, hlc_ts, op, payload_json, sig)
			VALUES (?, ?, ?, ?, ?, ?, ?)`,
			ev.OriginNode, ev.Entity, ev.PK, ev.HLCTS, ev.Op, string(ev.Payload), ev.Sig,
		)
		if err != nil {
			return err
		}
		ev.Seq, _ = res.LastInsertId()
		out = ev
		return nil
	})
	return out, err
}

// ApplyRemoteEvent verifies node_ed25519 signature and appends the remote delta idempotently.
func (l *SyncLog) ApplyRemoteEvent(ctx context.Context, ev model.SyncEvent, pubKeys map[string]ed25519.PublicKey) (bool, error) {
	if !VerifyEvent(ev, pubKeys) {
		return false, fmt.Errorf("%w: node=%s entity=%s pk=%s", ErrInvalidSyncSig, ev.OriginNode, ev.Entity, ev.PK)
	}
	if len(ev.Payload) == 0 {
		ev.Payload = json.RawMessage("{}")
	}
	inserted := false
	err := withImmediateTx(ctx, l.st, func(conn *sql.Conn) error {
		var exists int
		if err := conn.QueryRowContext(ctx, `
			SELECT COUNT(1) FROM sync_events
			WHERE origin_node = ? AND entity = ? AND pk = ? AND hlc_ts = ? AND op = ?`,
			ev.OriginNode, ev.Entity, ev.PK, ev.HLCTS, ev.Op,
		).Scan(&exists); err != nil {
			return err
		}
		if exists > 0 {
			return nil
		}
		if _, err := conn.ExecContext(ctx, `
			INSERT INTO sync_events (origin_node, entity, pk, hlc_ts, op, payload_json, sig)
			VALUES (?, ?, ?, ?, ?, ?, ?)`,
			ev.OriginNode, ev.Entity, ev.PK, ev.HLCTS, ev.Op, string(ev.Payload), ev.Sig,
		); err != nil {
			return err
		}
		inserted = true
		return nil
	})
	return inserted, err
}

// ListSince returns append-only events strictly after afterSeq ordered by seq ASC.
func (l *SyncLog) ListSince(ctx context.Context, afterSeq int64, limit int) ([]model.SyncEvent, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := l.st.DB().QueryContext(ctx, `
		SELECT seq, origin_node, entity, pk, hlc_ts, op, payload_json, sig
		FROM sync_events WHERE seq > ? ORDER BY seq ASC LIMIT ?`, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := make([]model.SyncEvent, 0)
	for rows.Next() {
		var (
			ev         model.SyncEvent
			payloadStr string
		)
		if err := rows.Scan(&ev.Seq, &ev.OriginNode, &ev.Entity, &ev.PK, &ev.HLCTS, &ev.Op, &payloadStr, &ev.Sig); err != nil {
			return nil, err
		}
		ev.Payload = json.RawMessage(payloadStr)
		out = append(out, ev)
	}
	return out, rows.Err()
}
