package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/store"
)

// 5-layer persistent circuit breaker limits.
const (
	MaxLineageGenerations = 2
	MaxCreatePer15m       = 3
	MaxCreatePer24h       = 8
	MaxPingPongCycle      = 3
	MaxAutoWakeTokens24h  = int64(1_500_000)

	budgetScope15m    = "global:15m"
	budgetScope24h    = "global:24h"
	budgetScopeGlobal = "global"
	pingPongPrefix    = "pingpong:"
)

// Persistent circuit-breaker errors.
var (
	ErrMaxGenerationExceeded = errors.New("MAX_LINEAGE_GENERATIONS_EXCEEDED")
	ErrRateLimit15m          = errors.New("CREATE_CONVERSATION_RATE_LIMIT_15M")
	ErrRateLimit24h          = errors.New("CREATE_CONVERSATION_RATE_LIMIT_24H")
	ErrWakeStormTripped      = errors.New("WAKE_STORM_TRIPPED")
	ErrBudgetExhausted       = errors.New("BUDGET_EXHAUSTED")
)

// SpawnCheckRequest carries lineage and peer context for a proposed CreateConversation wake.
type SpawnCheckRequest struct {
	Generation      int
	FromSession     string
	ToSession       string
	EstimatedTokens int64
}

// BudgetSnapshot reports current persistent circuit-breaker counters.
type BudgetSnapshot struct {
	Count15m  int
	Count24h  int
	Tokens24h int64
}

// CircuitBreaker implements the 5-layer persistent auto-wake circuit breaker in scheduler_budget.
type CircuitBreaker struct {
	store *store.Store
}

// NewCircuitBreaker constructs a CircuitBreaker backed by st's scheduler_budget table.
func NewCircuitBreaker(st *store.Store) *CircuitBreaker {
	return &CircuitBreaker{store: st}
}

func pingPongScope(a, b string) string {
	a = strings.TrimSpace(a)
	b = strings.TrimSpace(b)
	if a == "" || b == "" {
		return ""
	}
	if a > b {
		a, b = b, a
	}
	return pingPongPrefix + a + "<->" + b
}

func loadWindowRow(ctx context.Context, conn *sql.Conn, scope string, now time.Time, windowDur time.Duration) (winStart time.Time, count15m, count24h int, tokens24h int64, err error) {
	var startStr string
	err = conn.QueryRowContext(
		ctx,
		`SELECT window_start, count_15m, count_24h, tokens_24h FROM scheduler_budget WHERE scope = ?`,
		scope,
	).Scan(&startStr, &count15m, &count24h, &tokens24h)
	if errors.Is(err, sql.ErrNoRows) {
		return now, 0, 0, 0, nil
	}
	if err != nil {
		return time.Time{}, 0, 0, 0, err
	}
	winStart, pErr := parseDBTime(startStr)
	if pErr != nil || winStart.IsZero() || now.Sub(winStart) >= windowDur {
		return now, 0, 0, 0, nil
	}
	return winStart, count15m, count24h, tokens24h, nil
}

func upsertBudgetRow(ctx context.Context, conn *sql.Conn, scope string, winStart time.Time, c15, c24 int, tok24 int64, now time.Time) error {
	_, err := conn.ExecContext(
		ctx,
		`INSERT INTO scheduler_budget (scope, window_start, count_15m, count_24h, tokens_24h, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?)
		 ON CONFLICT(scope) DO UPDATE SET
		   window_start = excluded.window_start,
		   count_15m = excluded.count_15m,
		   count_24h = excluded.count_24h,
		   tokens_24h = excluded.tokens_24h,
		   updated_at = excluded.updated_at`,
		scope, fmtDBTime(winStart), c15, c24, tok24, fmtDBTime(now),
	)
	return err
}

// CheckAndRecordSpawn atomically verifies all 5 circuit-breaker layers and records one spawn.
func (b *CircuitBreaker) CheckAndRecordSpawn(ctx context.Context, req SpawnCheckRequest, now time.Time) error {
	if b == nil || b.store == nil || b.store.DB() == nil {
		return errors.New("scheduler: store is required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	// Layer 1: Lineage generation cap.
	if req.Generation >= MaxLineageGenerations {
		return fmt.Errorf("%w: generation %d >= %d", ErrMaxGenerationExceeded, req.Generation, MaxLineageGenerations)
	}

	conn, err := b.store.DB().Conn(ctx)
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

	// Layer 2: 15-minute CreateConversation cap.
	w15Start, c15, _, _, err := loadWindowRow(ctx, conn, budgetScope15m, now, 15*time.Minute)
	if err != nil {
		return err
	}
	if c15 >= MaxCreatePer15m {
		return fmt.Errorf("%w: %d/%d in 15m", ErrRateLimit15m, c15, MaxCreatePer15m)
	}

	// Layer 3 & 5: 24-hour CreateConversation cap & 24-hour auto-wake token budget.
	w24Start, _, c24, tok24, err := loadWindowRow(ctx, conn, budgetScope24h, now, 24*time.Hour)
	if err != nil {
		return err
	}
	if c24 >= MaxCreatePer24h {
		return fmt.Errorf("%w: %d/%d in 24h", ErrRateLimit24h, c24, MaxCreatePer24h)
	}
	if tok24 >= MaxAutoWakeTokens24h || (req.EstimatedTokens > 0 && tok24+req.EstimatedTokens > MaxAutoWakeTokens24h) {
		return fmt.Errorf("%w: %d/%d tokens in 24h", ErrBudgetExhausted, tok24, MaxAutoWakeTokens24h)
	}

	// Layer 4: Ping-pong cycle cap.
	ppScope := pingPongScope(req.FromSession, req.ToSession)
	var ppStart time.Time
	var ppCount int
	if ppScope != "" {
		ppStart, _, ppCount, _, err = loadWindowRow(ctx, conn, ppScope, now, 24*time.Hour)
		if err != nil {
			return err
		}
		if ppCount >= MaxPingPongCycle {
			return fmt.Errorf("%w: %s count %d >= %d", ErrWakeStormTripped, ppScope, ppCount, MaxPingPongCycle)
		}
	}

	c15++
	c24++
	if req.EstimatedTokens > 0 {
		tok24 += req.EstimatedTokens
	}
	if err := upsertBudgetRow(ctx, conn, budgetScope15m, w15Start, c15, 0, 0, now); err != nil {
		return err
	}
	if err := upsertBudgetRow(ctx, conn, budgetScope24h, w24Start, 0, c24, tok24, now); err != nil {
		return err
	}
	if err := upsertBudgetRow(ctx, conn, budgetScopeGlobal, w24Start, c15, c24, tok24, now); err != nil {
		return err
	}
	if ppScope != "" {
		ppCount++
		if err := upsertBudgetRow(ctx, conn, ppScope, ppStart, 0, ppCount, 0, now); err != nil {
			return err
		}
	}

	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return fmt.Errorf("commit breaker budget: %w", err)
	}
	committed = true
	return nil
}

// RecordPingPong increments the unordered session-pair ping-pong counter and returns
// ErrWakeStormTripped once the cycle count reaches MaxPingPongCycle (3).
func (b *CircuitBreaker) RecordPingPong(ctx context.Context, sessionA, sessionB string, now time.Time) (int, error) {
	ppScope := pingPongScope(sessionA, sessionB)
	if ppScope == "" {
		return 0, errors.New("scheduler: both session IDs are required for ping-pong tracking")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	conn, err := b.store.DB().Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(ctx, "ROLLBACK")
		}
	}()

	ppStart, _, ppCount, _, err := loadWindowRow(ctx, conn, ppScope, now, 24*time.Hour)
	if err != nil {
		return 0, err
	}
	ppCount++
	if err := upsertBudgetRow(ctx, conn, ppScope, ppStart, 0, ppCount, 0, now); err != nil {
		return 0, err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return 0, err
	}
	committed = true
	if ppCount >= MaxPingPongCycle {
		return ppCount, fmt.Errorf("%w: %s count %d >= %d", ErrWakeStormTripped, ppScope, ppCount, MaxPingPongCycle)
	}
	return ppCount, nil
}

// RecordTokens adds tokens to the persistent 24h auto-wake token ledger and returns
// ErrBudgetExhausted if tokens_24h >= MaxAutoWakeTokens24h (1,500,000).
func (b *CircuitBreaker) RecordTokens(ctx context.Context, tokens int64, now time.Time) error {
	if tokens < 0 {
		return nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	conn, err := b.store.DB().Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(ctx, "ROLLBACK")
		}
	}()

	w24Start, _, c24, tok24, err := loadWindowRow(ctx, conn, budgetScope24h, now, 24*time.Hour)
	if err != nil {
		return err
	}
	_, c15, _, _, err := loadWindowRow(ctx, conn, budgetScope15m, now, 15*time.Minute)
	if err != nil {
		return err
	}
	tok24 += tokens
	if err := upsertBudgetRow(ctx, conn, budgetScope24h, w24Start, 0, c24, tok24, now); err != nil {
		return err
	}
	if err := upsertBudgetRow(ctx, conn, budgetScopeGlobal, w24Start, c15, c24, tok24, now); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return err
	}
	committed = true
	if tok24 >= MaxAutoWakeTokens24h {
		return fmt.Errorf("%w: %d/%d tokens in 24h", ErrBudgetExhausted, tok24, MaxAutoWakeTokens24h)
	}
	return nil
}

// Snapshot returns the current 15m/24h persistent breaker counters.
func (b *CircuitBreaker) Snapshot(ctx context.Context, now time.Time) (BudgetSnapshot, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	conn, err := b.store.DB().Conn(ctx)
	if err != nil {
		return BudgetSnapshot{}, err
	}
	defer func() { _ = conn.Close() }()
	_, c15, _, _, err := loadWindowRow(ctx, conn, budgetScope15m, now, 15*time.Minute)
	if err != nil {
		return BudgetSnapshot{}, err
	}
	_, _, c24, tok24, err := loadWindowRow(ctx, conn, budgetScope24h, now, 24*time.Hour)
	if err != nil {
		return BudgetSnapshot{}, err
	}
	return BudgetSnapshot{Count15m: c15, Count24h: c24, Tokens24h: tok24}, nil
}
