package policy

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

// Default autonomy budget limits.
const (
	DefaultMaxAutoPRsHour    = 3
	HardCapMaxAutoPRsHour    = 6
	DefaultMaxAutoDeploysL1  = 10
	DefaultMaxAutoDeploysL2  = 2
	DefaultMaxTokensDay      = int64(1_500_000)
	DefaultMaxActiveHealers  = 2
	flagBudgetHourResetPref  = "budget_hour_reset:"
)

// ErrBudgetExceeded is returned when an atomic autonomy budget reservation fails.
var ErrBudgetExceeded = errors.New("autonomy budget exceeded")

func loadOrInitBudgetConn(ctx context.Context, conn *sql.Conn, scope string, now time.Time) (model.AutonomyBudget, error) {
	scope = strings.TrimSpace(scope)
	if scope == "" {
		return model.AutonomyBudget{}, errors.New("budget scope is required")
	}
	var (
		b        model.AutonomyBudget
		resetStr string
	)
	err := conn.QueryRowContext(ctx, `
		SELECT scope, auto_prs_hour, max_auto_prs_hour, auto_deploys_l1_day, auto_deploys_l2_day,
		       tokens_used_day, max_tokens_day, active_healers, max_active_healers, window_reset_at
		FROM autonomy_budgets WHERE scope = ?`, scope,
	).Scan(
		&b.Scope, &b.AutoPRsHour, &b.MaxAutoPRsHour, &b.AutoDeploysL1Day, &b.AutoDeploysL2Day,
		&b.TokensUsedDay, &b.MaxTokensDay, &b.ActiveHealers, &b.MaxActiveHealers, &resetStr,
	)
	if errors.Is(err, sql.ErrNoRows) {
		b = model.AutonomyBudget{
			Scope:            scope,
			MaxAutoPRsHour:   DefaultMaxAutoPRsHour,
			MaxTokensDay:     DefaultMaxTokensDay,
			MaxActiveHealers: DefaultMaxActiveHealers,
			WindowResetAt:    now.Add(24 * time.Hour),
		}
		if err := saveBudgetConn(ctx, conn, b); err != nil {
			return model.AutonomyBudget{}, err
		}
		if err := setFlagConn(ctx, conn, flagBudgetHourResetPref+scope, formatTime(now.Add(time.Hour)), now); err != nil {
			return model.AutonomyBudget{}, err
		}
		return b, nil
	}
	if err != nil {
		return model.AutonomyBudget{}, fmt.Errorf("load budget %q: %w", scope, err)
	}
	b.WindowResetAt, err = parseTime(resetStr)
	if err != nil {
		return model.AutonomyBudget{}, err
	}

	dirty := false
	// Daily window reset.
	if !b.WindowResetAt.IsZero() && !now.Before(b.WindowResetAt) {
		b.AutoDeploysL1Day = 0
		b.AutoDeploysL2Day = 0
		b.TokensUsedDay = 0
		b.WindowResetAt = now.Add(24 * time.Hour)
		dirty = true
	}
	// Hourly window reset for auto_prs_hour.
	hourResetRaw, ok, err := getFlagConn(ctx, conn, flagBudgetHourResetPref+scope)
	if err != nil {
		return model.AutonomyBudget{}, err
	}
	var hourReset time.Time
	if ok {
		hourReset, _ = parseTime(hourResetRaw)
	}
	if hourReset.IsZero() || !now.Before(hourReset) {
		b.AutoPRsHour = 0
		dirty = true
		if err := setFlagConn(ctx, conn, flagBudgetHourResetPref+scope, formatTime(now.Add(time.Hour)), now); err != nil {
			return model.AutonomyBudget{}, err
		}
	}
	if dirty {
		if err := saveBudgetConn(ctx, conn, b); err != nil {
			return model.AutonomyBudget{}, err
		}
	}
	return b, nil
}

func saveBudgetConn(ctx context.Context, conn *sql.Conn, b model.AutonomyBudget) error {
	_, err := conn.ExecContext(ctx, `
		INSERT INTO autonomy_budgets (
			scope, auto_prs_hour, max_auto_prs_hour, auto_deploys_l1_day, auto_deploys_l2_day,
			tokens_used_day, max_tokens_day, active_healers, max_active_healers, window_reset_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(scope) DO UPDATE SET
			auto_prs_hour = excluded.auto_prs_hour,
			max_auto_prs_hour = excluded.max_auto_prs_hour,
			auto_deploys_l1_day = excluded.auto_deploys_l1_day,
			auto_deploys_l2_day = excluded.auto_deploys_l2_day,
			tokens_used_day = excluded.tokens_used_day,
			max_tokens_day = excluded.max_tokens_day,
			active_healers = excluded.active_healers,
			max_active_healers = excluded.max_active_healers,
			window_reset_at = excluded.window_reset_at`,
		b.Scope, b.AutoPRsHour, b.MaxAutoPRsHour, b.AutoDeploysL1Day, b.AutoDeploysL2Day,
		b.TokensUsedDay, b.MaxTokensDay, b.ActiveHealers, b.MaxActiveHealers, formatTime(b.WindowResetAt),
	)
	return err
}

func refundBudgetConn(ctx context.Context, conn *sql.Conn, scope, kind string, now time.Time) error {
	b, err := loadOrInitBudgetConn(ctx, conn, scope, now)
	if err != nil {
		return err
	}
	switch kind {
	case "auto_pr":
		if b.AutoPRsHour > 0 {
			b.AutoPRsHour--
		}
	case "deploy_l1":
		if b.AutoDeploysL1Day > 0 {
			b.AutoDeploysL1Day--
		}
	case "deploy_l2":
		if b.AutoDeploysL2Day > 0 {
			b.AutoDeploysL2Day--
		}
	default:
		return nil
	}
	return saveBudgetConn(ctx, conn, b)
}

// GetBudget returns the current autonomy budget for scope (initializing defaults if absent).
func (e *Engine) GetBudget(ctx context.Context, scope string) (model.AutonomyBudget, error) {
	var out model.AutonomyBudget
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var err error
		out, err = loadOrInitBudgetConn(ctx, conn, scope, e.Now())
		return err
	})
	return out, err
}

// ConfigureBudget updates caps for scope, enforcing hard safety ceilings.
func (e *Engine) ConfigureBudget(ctx context.Context, scope string, maxAutoPRsHour int, maxTokensDay int64, maxActiveHealers int) (model.AutonomyBudget, error) {
	if maxAutoPRsHour <= 0 {
		maxAutoPRsHour = DefaultMaxAutoPRsHour
	}
	if maxAutoPRsHour > HardCapMaxAutoPRsHour {
		return model.AutonomyBudget{}, fmt.Errorf("max_auto_prs_hour %d exceeds hard cap %d", maxAutoPRsHour, HardCapMaxAutoPRsHour)
	}
	if maxTokensDay <= 0 {
		maxTokensDay = DefaultMaxTokensDay
	}
	if maxActiveHealers <= 0 {
		maxActiveHealers = DefaultMaxActiveHealers
	}
	if maxActiveHealers > DefaultMaxActiveHealers {
		return model.AutonomyBudget{}, fmt.Errorf("max_active_healers %d exceeds hard cap %d", maxActiveHealers, DefaultMaxActiveHealers)
	}
	var out model.AutonomyBudget
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		b, err := loadOrInitBudgetConn(ctx, conn, scope, e.Now())
		if err != nil {
			return err
		}
		b.MaxAutoPRsHour = maxAutoPRsHour
		b.MaxTokensDay = maxTokensDay
		b.MaxActiveHealers = maxActiveHealers
		if err := saveBudgetConn(ctx, conn, b); err != nil {
			return err
		}
		out = b
		return nil
	})
	return out, err
}

// ReserveAutoPR atomically reserves one auto-PR slot within the hourly cap.
func (e *Engine) ReserveAutoPR(ctx context.Context, scope string) (model.AutonomyBudget, error) {
	var out model.AutonomyBudget
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		b, err := loadOrInitBudgetConn(ctx, conn, scope, e.Now())
		if err != nil {
			return err
		}
		if b.AutoPRsHour >= b.MaxAutoPRsHour {
			return fmt.Errorf("%w: auto_prs_hour %d/%d", ErrBudgetExceeded, b.AutoPRsHour, b.MaxAutoPRsHour)
		}
		b.AutoPRsHour++
		if err := saveBudgetConn(ctx, conn, b); err != nil {
			return err
		}
		out = b
		return nil
	})
	return out, err
}

// ReserveAutoDeploy atomically reserves one daily L1 or L2 deploy slot.
func (e *Engine) ReserveAutoDeploy(ctx context.Context, scope, tier string) (model.AutonomyBudget, error) {
	var out model.AutonomyBudget
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		b, err := loadOrInitBudgetConn(ctx, conn, scope, e.Now())
		if err != nil {
			return err
		}
		switch strings.ToUpper(strings.TrimSpace(tier)) {
		case "L1":
			if b.AutoDeploysL1Day >= DefaultMaxAutoDeploysL1 {
				return fmt.Errorf("%w: auto_deploys_l1_day %d/%d", ErrBudgetExceeded, b.AutoDeploysL1Day, DefaultMaxAutoDeploysL1)
			}
			b.AutoDeploysL1Day++
		case "L2":
			if b.AutoDeploysL2Day >= DefaultMaxAutoDeploysL2 {
				return fmt.Errorf("%w: auto_deploys_l2_day %d/%d", ErrBudgetExceeded, b.AutoDeploysL2Day, DefaultMaxAutoDeploysL2)
			}
			b.AutoDeploysL2Day++
		default:
			return fmt.Errorf("unsupported deploy tier %q for auto deploy budget", tier)
		}
		if err := saveBudgetConn(ctx, conn, b); err != nil {
			return err
		}
		out = b
		return nil
	})
	return out, err
}

// ConsumeTokens atomically adds tokens to tokens_used_day, rejecting if over max_tokens_day.
func (e *Engine) ConsumeTokens(ctx context.Context, scope string, tokens int64) (model.AutonomyBudget, error) {
	if tokens < 0 {
		return model.AutonomyBudget{}, errors.New("tokens must be non-negative")
	}
	var out model.AutonomyBudget
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		b, err := loadOrInitBudgetConn(ctx, conn, scope, e.Now())
		if err != nil {
			return err
		}
		if b.TokensUsedDay+tokens > b.MaxTokensDay {
			return fmt.Errorf("%w: tokens_used_day %d+%d > %d", ErrBudgetExceeded, b.TokensUsedDay, tokens, b.MaxTokensDay)
		}
		b.TokensUsedDay += tokens
		if err := saveBudgetConn(ctx, conn, b); err != nil {
			return err
		}
		out = b
		return nil
	})
	return out, err
}

// AcquireHealerSlot atomically reserves an active healer slot (global cap <= 2).
func (e *Engine) AcquireHealerSlot(ctx context.Context, scope string) (model.AutonomyBudget, error) {
	var out model.AutonomyBudget
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		b, err := loadOrInitBudgetConn(ctx, conn, scope, e.Now())
		if err != nil {
			return err
		}
		capHealers := b.MaxActiveHealers
		if capHealers <= 0 || capHealers > DefaultMaxActiveHealers {
			capHealers = DefaultMaxActiveHealers
		}
		if b.ActiveHealers >= capHealers {
			return fmt.Errorf("%w: active_healers %d/%d", ErrBudgetExceeded, b.ActiveHealers, capHealers)
		}
		b.ActiveHealers++
		if err := saveBudgetConn(ctx, conn, b); err != nil {
			return err
		}
		out = b
		return nil
	})
	return out, err
}

// ReleaseHealerSlot atomically releases an active healer slot.
func (e *Engine) ReleaseHealerSlot(ctx context.Context, scope string) (model.AutonomyBudget, error) {
	var out model.AutonomyBudget
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		b, err := loadOrInitBudgetConn(ctx, conn, scope, e.Now())
		if err != nil {
			return err
		}
		if b.ActiveHealers > 0 {
			b.ActiveHealers--
		}
		if err := saveBudgetConn(ctx, conn, b); err != nil {
			return err
		}
		out = b
		return nil
	})
	return out, err
}

// RefundBudget explicitly decrements auto_pr, deploy_l1, or deploy_l2 counter.
func (e *Engine) RefundBudget(ctx context.Context, scope, kind string) error {
	return e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		return refundBudgetConn(ctx, conn, scope, kind, e.Now())
	})
}
