package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/agclient"
	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/daemon"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

// SleepTicket lifecycle states.
const (
	StateArmed       = "ARMED"
	StateTriggered   = "TRIGGERED"
	StateDispatching = "DISPATCHING"
	StateWoken       = "WOKEN"
	StateRespawned   = "RESPAWNED"
	StateCanceled    = "CANCELED"
	StateExpired     = "EXPIRED"
	StateDeadLetter  = "DEAD_LETTER"
)

// Wake modes.
const (
	WakeModeUDSTicket    = "uds_ticket"
	WakeModeBatonRespawn = "baton_respawn"
)

// Scheduler errors.
var (
	ErrTicketNotFound = errors.New("scheduler: sleep ticket not found")
	ErrFenceConflict  = errors.New("scheduler: sleep ticket fence_epoch conflict")
	ErrInvalidState   = errors.New("scheduler: invalid sleep ticket state transition")
)

const (
	dbTimeLayout       = "2006-01-02T15:04:05.000000000Z"
	defaultTicketTTL   = 60 * time.Minute
	defaultMaxAttempts = 3
)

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

// YieldRequest arms a zero-token sleep_ticket with CAS fence_epoch and idempotency_key.
type YieldRequest struct {
	SessionID          string
	RepoRoot           string
	Predicate          Predicate
	ResumePrompt       string
	IdempotencyKey     string
	AllowBatonRespawn  bool
	ExpectedFenceEpoch int64
	MaxAttempts        int
	TTL                time.Duration
}

// RehydrateReport summarizes state recovered across daemon restart.
type RehydrateReport struct {
	Rearmed   int
	Adopted   int
	Retried   int
	DeadLetter int
	Expired   int
}

// Scheduler coordinates zero-token sleep tickets, multiplexer subscriptions, and restart rehydration.
type Scheduler struct {
	store  *store.Store
	ag     *agclient.Client
	mux    *Multiplexer
	bus    *daemon.EventBus
	nowFn  func() time.Time
}

// New constructs a Scheduler backed by st.
func New(st *store.Store, ag *agclient.Client, mux *Multiplexer, bus *daemon.EventBus) *Scheduler {
	if mux == nil {
		mux = NewMultiplexer()
	}
	return &Scheduler{
		store: st,
		ag:    ag,
		mux:   mux,
		bus:   bus,
		nowFn: func() time.Time { return time.Now().UTC() },
	}
}

func (s *Scheduler) now() time.Time {
	if s.nowFn != nil {
		return s.nowFn().UTC()
	}
	return time.Now().UTC()
}

// Mux returns the Scheduler's event multiplexer.
func (s *Scheduler) Mux() *Multiplexer {
	return s.mux
}

func scanSleepTicket(row interface{ Scan(...any) error }) (model.SleepTicket, error) {
	var (
		tk           model.SleepTicket
		predStr      string
		allowRespawn int
		waitAttached int
		trigStr      string
		expStr       string
		createdStr   string
		updatedStr   string
		dispStr      string
	)
	if err := row.Scan(
		&tk.TicketID,
		&tk.SessionID,
		&tk.RepoRoot,
		&tk.State,
		&tk.PredicateMode,
		&predStr,
		&tk.ResumePrompt,
		&allowRespawn,
		&tk.IdempotencyKey,
		&tk.FenceEpoch,
		&waitAttached,
		&tk.WaitPID,
		&trigStr,
		&tk.WakeMode,
		&tk.SuccessorSessionID,
		&tk.AttemptCount,
		&tk.MaxAttempts,
		&expStr,
		&createdStr,
		&updatedStr,
		&dispStr,
	); err != nil {
		return model.SleepTicket{}, err
	}
	tk.Predicate = json.RawMessage(predStr)
	tk.AllowBatonRespawn = allowRespawn != 0
	tk.WaitAttached = waitAttached != 0
	if trigStr != "" {
		tk.TriggerPayload = json.RawMessage(trigStr)
	}
	if t, err := parseDBTime(expStr); err == nil {
		tk.ExpiresAt = t
	}
	if t, err := parseDBTime(createdStr); err == nil {
		tk.CreatedAt = t
	}
	if t, err := parseDBTime(updatedStr); err == nil {
		tk.UpdatedAt = t
	}
	if dispStr != "" {
		if t, err := parseDBTime(dispStr); err == nil {
			tk.DispatchedAt = &t
		}
	}
	return tk, nil
}

const selectTicketCols = `ticket_id, session_id, repo_root, state, predicate_mode, predicate_json, resume_prompt,
	allow_baton_respawn, idempotency_key, fence_epoch, wait_attached, wait_pid,
	trigger_payload_json, wake_mode, successor_session_id, attempt_count, max_attempts,
	expires_at, created_at, updated_at, dispatched_at`

// YieldUntil arms a sleep_ticket in SQLite with CAS fence_epoch and registers its watch predicate in Mux.
// Calling YieldUntil twice with the same IdempotencyKey returns the existing ticket idempotently.
func (s *Scheduler) YieldUntil(ctx context.Context, req YieldRequest) (model.SleepTicket, error) {
	if s == nil || s.store == nil || s.store.DB() == nil {
		return model.SleepTicket{}, errors.New("scheduler: store is required")
	}
	sessionID := strings.TrimSpace(req.SessionID)
	if sessionID == "" {
		return model.SleepTicket{}, errors.New("scheduler: session_id is required")
	}
	normPred, err := req.Predicate.Normalize()
	if err != nil {
		return model.SleepTicket{}, err
	}
	predBytes, err := json.Marshal(normPred)
	if err != nil {
		return model.SleepTicket{}, fmt.Errorf("marshal predicate: %w", err)
	}
	idemKey := strings.TrimSpace(req.IdempotencyKey)
	if idemKey == "" {
		randHex, rErr := crypto.RandomHex(8)
		if rErr != nil {
			return model.SleepTicket{}, rErr
		}
		idemKey = fmt.Sprintf("yield:%s:%s", sessionID, randHex)
	}
	ttl := req.TTL
	if ttl <= 0 {
		ttl = defaultTicketTTL
	}
	maxAttempts := req.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}

	now := s.now()
	var (
		out         model.SleepTicket
		canceledIDs []string
		dedupHit    bool
	)

	conn, err := s.store.DB().Conn(ctx)
	if err != nil {
		return model.SleepTicket{}, fmt.Errorf("acquire sqlite conn: %w", err)
	}
	defer func() { _ = conn.Close() }()

	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return model.SleepTicket{}, fmt.Errorf("begin immediate: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(ctx, "ROLLBACK")
		}
	}()

	// Idempotency check first.
	row := conn.QueryRowContext(ctx, `SELECT `+selectTicketCols+` FROM sleep_tickets WHERE idempotency_key = ?`, idemKey)
	existing, scanErr := scanSleepTicket(row)
	if scanErr == nil {
		if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
			return model.SleepTicket{}, err
		}
		committed = true
		out = existing
		dedupHit = true
	} else if !errors.Is(scanErr, sql.ErrNoRows) {
		return model.SleepTicket{}, fmt.Errorf("lookup idempotency_key: %w", scanErr)
	}

	if !dedupHit {
		// Read current max fence_epoch for this session for CAS fencing.
		var curEpoch int64
		if err := conn.QueryRowContext(
			ctx,
			`SELECT COALESCE(MAX(fence_epoch), 0) FROM sleep_tickets WHERE session_id = ?`,
			sessionID,
		).Scan(&curEpoch); err != nil {
			return model.SleepTicket{}, fmt.Errorf("read fence_epoch: %w", err)
		}
		if req.ExpectedFenceEpoch > 0 && curEpoch != req.ExpectedFenceEpoch {
			return model.SleepTicket{}, fmt.Errorf("%w: expected %d, actual %d", ErrFenceConflict, req.ExpectedFenceEpoch, curEpoch)
		}
		nextEpoch := curEpoch + 1

		// Supersede any previously ARMED ticket for this session.
		rows, err := conn.QueryContext(
			ctx,
			`SELECT ticket_id FROM sleep_tickets WHERE session_id = ? AND state = ?`,
			sessionID, StateArmed,
		)
		if err != nil {
			return model.SleepTicket{}, fmt.Errorf("query armed tickets: %w", err)
		}
		for rows.Next() {
			var tid string
			if err := rows.Scan(&tid); err == nil {
				canceledIDs = append(canceledIDs, tid)
			}
		}
		_ = rows.Close()
		if len(canceledIDs) > 0 {
			if _, err := conn.ExecContext(
				ctx,
				`UPDATE sleep_tickets SET state = ?, updated_at = ? WHERE session_id = ? AND state = ?`,
				StateCanceled, fmtDBTime(now), sessionID, StateArmed,
			); err != nil {
				return model.SleepTicket{}, fmt.Errorf("cancel superseded tickets: %w", err)
			}
		}

		randHex, rErr := crypto.RandomHex(10)
		if rErr != nil {
			return model.SleepTicket{}, rErr
		}
		allowInt := 0
		if req.AllowBatonRespawn {
			allowInt = 1
		}
		out = model.SleepTicket{
			TicketID:          "st_" + randHex,
			SessionID:         sessionID,
			RepoRoot:          strings.TrimSpace(req.RepoRoot),
			State:             StateArmed,
			PredicateMode:     normPred.Mode,
			Predicate:         predBytes,
			ResumePrompt:      req.ResumePrompt,
			AllowBatonRespawn: req.AllowBatonRespawn,
			IdempotencyKey:    idemKey,
			FenceEpoch:        nextEpoch,
			MaxAttempts:       maxAttempts,
			ExpiresAt:         now.Add(ttl),
			CreatedAt:         now,
			UpdatedAt:         now,
		}
		if _, err := conn.ExecContext(
			ctx,
			`INSERT INTO sleep_tickets (
				ticket_id, session_id, repo_root, state, predicate_mode, predicate_json, resume_prompt,
				allow_baton_respawn, idempotency_key, fence_epoch, wait_attached, wait_pid,
				trigger_payload_json, wake_mode, successor_session_id, attempt_count, max_attempts,
				expires_at, created_at, updated_at, dispatched_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, '', '', '', 0, ?, ?, ?, ?, '')`,
			out.TicketID, out.SessionID, out.RepoRoot, out.State, out.PredicateMode, string(out.Predicate),
			out.ResumePrompt, allowInt, out.IdempotencyKey, out.FenceEpoch, out.MaxAttempts,
			fmtDBTime(out.ExpiresAt), fmtDBTime(out.CreatedAt), fmtDBTime(out.UpdatedAt),
		); err != nil {
			return model.SleepTicket{}, fmt.Errorf("insert sleep ticket: %w", err)
		}
		if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
			return model.SleepTicket{}, fmt.Errorf("commit yield ticket: %w", err)
		}
		committed = true
	}

	for _, cid := range canceledIDs {
		s.mux.Unsubscribe(cid)
	}
	if out.State == StateArmed {
		if _, err := s.mux.Subscribe(out.TicketID, normPred); err != nil {
			return out, err
		}
	}
	return out, nil
}

// GetTicket fetches a sleep_ticket by ID.
func (s *Scheduler) GetTicket(ctx context.Context, ticketID string) (model.SleepTicket, error) {
	if s == nil || s.store == nil || s.store.DB() == nil {
		return model.SleepTicket{}, errors.New("scheduler: store is required")
	}
	row := s.store.DB().QueryRowContext(ctx, `SELECT `+selectTicketCols+` FROM sleep_tickets WHERE ticket_id = ?`, strings.TrimSpace(ticketID))
	tk, err := scanSleepTicket(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.SleepTicket{}, ErrTicketNotFound
	}
	return tk, err
}

// AttachWaiter records a Mode A zero-token reactive wait-ticket listener PID.
func (s *Scheduler) AttachWaiter(ctx context.Context, ticketID string, pid int) error {
	if s == nil || s.store == nil || s.store.DB() == nil {
		return errors.New("scheduler: store is required")
	}
	res, err := s.store.DB().ExecContext(
		ctx,
		`UPDATE sleep_tickets SET wait_attached = 1, wait_pid = ?, updated_at = ?
		 WHERE ticket_id = ? AND state IN (?, ?)`,
		pid, fmtDBTime(s.now()), strings.TrimSpace(ticketID), StateArmed, StateTriggered,
	)
	if err != nil {
		return fmt.Errorf("attach waiter: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrTicketNotFound
	}
	return nil
}

// TriggerTicket transitions an ARMED ticket to TRIGGERED and publishes TicketSatisfied on EventBus.
func (s *Scheduler) TriggerTicket(ctx context.Context, ticketID string, payload json.RawMessage) error {
	if s == nil || s.store == nil || s.store.DB() == nil {
		return errors.New("scheduler: store is required")
	}
	ticketID = strings.TrimSpace(ticketID)
	now := s.now()
	res, err := s.store.DB().ExecContext(
		ctx,
		`UPDATE sleep_tickets SET state = ?, trigger_payload_json = ?, updated_at = ?
		 WHERE ticket_id = ? AND state = ?`,
		StateTriggered, string(payload), fmtDBTime(now), ticketID, StateArmed,
	)
	if err != nil {
		return fmt.Errorf("trigger ticket: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrInvalidState
	}
	s.mux.Unsubscribe(ticketID)

	if s.bus != nil {
		tk, err := s.GetTicket(ctx, ticketID)
		if err == nil {
			s.bus.PublishTicketSatisfied(daemon.TicketSatisfiedEvent{
				TicketID:  tk.TicketID,
				SessionID: tk.SessionID,
				Payload:   payload,
			})
		}
	}
	return nil
}

// MarkDispatching transitions a TRIGGERED ticket to DISPATCHING before calling CreateConversation.
func (s *Scheduler) MarkDispatching(ctx context.Context, ticketID string) error {
	now := s.now()
	res, err := s.store.DB().ExecContext(
		ctx,
		`UPDATE sleep_tickets
		 SET state = ?, attempt_count = attempt_count + 1, dispatched_at = ?, updated_at = ?
		 WHERE ticket_id = ? AND state = ?`,
		StateDispatching, fmtDBTime(now), fmtDBTime(now), strings.TrimSpace(ticketID), StateTriggered,
	)
	if err != nil {
		return fmt.Errorf("mark dispatching: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrInvalidState
	}
	return nil
}

// AckDelivered acknowledges Mode A delivery of a TRIGGERED/DISPATCHING ticket, transitioning it to WOKEN.
func (s *Scheduler) AckDelivered(ctx context.Context, ticketID, wakeMode string) error {
	if s == nil || s.store == nil || s.store.DB() == nil {
		return errors.New("scheduler: store is required")
	}
	ticketID = strings.TrimSpace(ticketID)
	wakeMode = strings.TrimSpace(wakeMode)
	if wakeMode == "" {
		wakeMode = WakeModeUDSTicket
	}
	res, err := s.store.DB().ExecContext(
		ctx,
		`UPDATE sleep_tickets SET state = ?, wake_mode = ?, wait_attached = 0, updated_at = ?
		 WHERE ticket_id = ? AND state IN (?, ?)`,
		StateWoken, wakeMode, fmtDBTime(s.now()), ticketID, StateTriggered, StateDispatching,
	)
	if err != nil {
		return fmt.Errorf("ack delivered: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrInvalidState
	}
	s.mux.Unsubscribe(ticketID)
	return nil
}

// Rehydrate recovers active sleep_tickets across daemon restart:
//   - ARMED tickets past expiry -> EXPIRED; otherwise re-subscribed into Multiplexer.
//   - DISPATCHING tickets call agclient.IdempotencyLookup to adopt already-created successors
//     (preventing double-spawn); unmatched tickets revert to TRIGGERED or DEAD_LETTER if exhausted.
func (s *Scheduler) Rehydrate(ctx context.Context) (RehydrateReport, error) {
	if s == nil || s.store == nil || s.store.DB() == nil {
		return RehydrateReport{}, errors.New("scheduler: store is required")
	}
	rows, err := s.store.DB().QueryContext(
		ctx,
		`SELECT `+selectTicketCols+` FROM sleep_tickets WHERE state IN (?, ?, ?) ORDER BY created_at ASC`,
		StateArmed, StateTriggered, StateDispatching,
	)
	if err != nil {
		return RehydrateReport{}, fmt.Errorf("query rehydrate tickets: %w", err)
	}
	var tickets []model.SleepTicket
	for rows.Next() {
		tk, err := scanSleepTicket(rows)
		if err != nil {
			_ = rows.Close()
			return RehydrateReport{}, err
		}
		tickets = append(tickets, tk)
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return RehydrateReport{}, err
	}

	now := s.now()
	var rep RehydrateReport
	for _, tk := range tickets {
		if ctx.Err() != nil {
			return rep, ctx.Err()
		}
		if tk.State == StateArmed || tk.State == StateTriggered {
			if !tk.ExpiresAt.IsZero() && now.After(tk.ExpiresAt) {
				if _, err := s.store.DB().ExecContext(
					ctx,
					`UPDATE sleep_tickets SET state = ?, updated_at = ? WHERE ticket_id = ? AND state IN (?, ?)`,
					StateExpired, fmtDBTime(now), tk.TicketID, StateArmed, StateTriggered,
				); err != nil {
					return rep, fmt.Errorf("expire ticket %s: %w", tk.TicketID, err)
				}
				s.mux.Unsubscribe(tk.TicketID)
				rep.Expired++
				continue
			}
			if tk.State == StateArmed {
				var pred Predicate
				if err := json.Unmarshal(tk.Predicate, &pred); err != nil {
					continue
				}
				if _, err := s.mux.Subscribe(tk.TicketID, pred); err == nil {
					rep.Rearmed++
				}
			}
			continue
		}

		// DISPATCHING: adopt existing successor conversation via IdempotencyLookup to prevent double-spawn.
		if s.ag != nil {
			conv, found, lErr := s.ag.IdempotencyLookup(ctx, tk.IdempotencyKey)
			if lErr != nil {
				return rep, fmt.Errorf("idempotency lookup for %s: %w", tk.TicketID, lErr)
			}
			if found && conv != nil {
				if _, err := s.store.DB().ExecContext(
					ctx,
					`UPDATE sleep_tickets
					 SET state = ?, wake_mode = ?, successor_session_id = ?, wait_attached = 0, updated_at = ?
					 WHERE ticket_id = ? AND state = ?`,
					StateRespawned, WakeModeBatonRespawn, conv.ID, fmtDBTime(now), tk.TicketID, StateDispatching,
				); err != nil {
					return rep, fmt.Errorf("adopt respawned ticket %s: %w", tk.TicketID, err)
				}
				rep.Adopted++
				continue
			}
		}

		maxAtt := tk.MaxAttempts
		if maxAtt <= 0 {
			maxAtt = defaultMaxAttempts
		}
		if tk.AttemptCount < maxAtt {
			if _, err := s.store.DB().ExecContext(
				ctx,
				`UPDATE sleep_tickets SET state = ?, updated_at = ? WHERE ticket_id = ? AND state = ?`,
				StateTriggered, fmtDBTime(now), tk.TicketID, StateDispatching,
			); err != nil {
				return rep, fmt.Errorf("retry ticket %s: %w", tk.TicketID, err)
			}
			rep.Retried++
		} else {
			if _, err := s.store.DB().ExecContext(
				ctx,
				`UPDATE sleep_tickets SET state = ?, updated_at = ? WHERE ticket_id = ? AND state = ?`,
				StateDeadLetter, fmtDBTime(now), tk.TicketID, StateDispatching,
			); err != nil {
				return rep, fmt.Errorf("dead-letter ticket %s: %w", tk.TicketID, err)
			}
			rep.DeadLetter++
		}
	}
	return rep, nil
}
