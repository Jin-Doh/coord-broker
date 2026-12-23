package train

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
)

// Hard bisect safety budget (0 LLM tokens!).
const (
	MaxBisectPipelines = 4
	MaxBisectWallClock = 45 * time.Minute
	BisectLLMTokens    = 0
	FlakyTTL           = 24 * time.Hour
)

// ErrBisectBudgetExhausted is returned when bisect hits max_bisect_pipelines or max_bisect_wall_clock.
var ErrBisectBudgetExhausted = errors.New("bisect budget exhausted")

// ProbeOutcome is the result of running CI on a candidate prefix of the train.
type ProbeOutcome struct {
	ExitCode   int
	HTTPStatus int
	Stderr     string
	TraceTail  []string
}

// BisectRunner runs a deterministic CI probe and a single-job retry on an ordered prefix of items.
// It uses strictly 0 LLM tokens.
type BisectRunner interface {
	RunPrefix(ctx context.Context, prefix []model.ShipItem) (ProbeOutcome, error)
	RetrySingleJob(ctx context.Context, prefix []model.ShipItem, failSig string) (ProbeOutcome, error)
}

// BisectResult summarizes deterministic culprit isolation.
type BisectResult struct {
	Culprit          *model.ShipItem
	HealthyPrefix    []model.ShipItem
	FaultTicket      *model.FaultTicket
	FlakyRecorded    bool
	FailSignature    string
	PipelinesUsed    int
	LLMTokensUsed    int
	BudgetExhausted  bool
	InteractingItems []string
}

// BisectTrain performs DAG-aware prefix-preserving binary split bisect over orderedItems.
// Before ejecting the culprit item, it requires 2 consecutive identical fail_sig reproductions
// via RetrySingleJob; otherwise the signature is logged to flaky_signatures (blame-only!).
func (e *ShipEngine) BisectTrain(ctx context.Context, repoRoot, trainID, baseMainSHA string, orderedItems []model.ShipItem, initialFailSig string, runner BisectRunner) (BisectResult, error) {
	if len(orderedItems) == 0 {
		return BisectResult{LLMTokensUsed: BisectLLMTokens}, nil
	}
	start := e.now()
	res := BisectResult{LLMTokensUsed: BisectLLMTokens}

	// Prefix-preserving binary search: prefix [0..hi] fails, find smallest failing prefix index.
	lo, hi := 0, len(orderedItems)-1
	failSig := initialFailSig

	for lo < hi {
		if res.PipelinesUsed >= MaxBisectPipelines || e.now().Sub(start) > MaxBisectWallClock {
			res.BudgetExhausted = true
			return res, ErrBisectBudgetExhausted
		}
		mid := (lo + hi) / 2
		res.PipelinesUsed++
		out, err := runner.RunPrefix(ctx, orderedItems[:mid+1])
		if err != nil {
			return res, fmt.Errorf("bisect probe prefix len=%d: %w", mid+1, err)
		}
		if out.ExitCode == 0 {
			// Healthy prefix up to mid; culprit must be in [mid+1..hi].
			lo = mid + 1
			continue
		}
		if ClassifyFailure(out.ExitCode, out.HTTPStatus, out.Stderr) == model.FailureInfraTransient {
			res.BudgetExhausted = true
			return res, fmt.Errorf("bisect encountered %s at prefix %d", model.FailureInfraTransient, mid+1)
		}
		sig := ComputeFailSig(out.Stderr)
		if sig != "" {
			failSig = sig
		}
		hi = mid
	}

	culprit := orderedItems[lo]
	res.HealthyPrefix = append([]model.ShipItem(nil), orderedItems[:lo]...)
	res.FailSignature = failSig

	// Require 2 consecutive identical fail_sig reproductions via single-job retry before ejecting!
	repro1, err := runner.RetrySingleJob(ctx, orderedItems[:lo+1], failSig)
	if err != nil {
		return res, fmt.Errorf("bisect retry 1 for %s: %w", culprit.ItemID, err)
	}
	sig1 := ComputeFailSig(repro1.Stderr)

	repro2, err := runner.RetrySingleJob(ctx, orderedItems[:lo+1], failSig)
	if err != nil {
		return res, fmt.Errorf("bisect retry 2 for %s: %w", culprit.ItemID, err)
	}
	sig2 := ComputeFailSig(repro2.Stderr)

	reproduced := repro1.ExitCode != 0 && repro2.ExitCode != 0 &&
		failSig != "" && sig1 == failSig && sig2 == failSig

	if !reproduced {
		// Record as flaky_signatures strictly as blame-only telemetry (never exempts promotion!).
		if failSig != "" {
			if err := e.RecordFlakySignature(ctx, repoRoot, failSig); err != nil {
				return res, err
			}
			res.FlakyRecorded = true
		}
		return res, nil
	}

	interacting := make([]string, 0, lo)
	for _, it := range orderedItems[:lo] {
		interacting = append(interacting, it.ItemID)
	}
	tidHex, _ := crypto.RandomHex(6)
	ticket := &model.FaultTicket{
		TicketID:          "ft-" + tidHex,
		TrainID:           trainID,
		ItemID:            culprit.ItemID,
		SessionID:         culprit.SessionID,
		FaultClass:        string(model.FailureCodeRegression),
		BaseMainSHA:       baseMainSHA,
		CulpritSHA:        culprit.PinnedSHA,
		InteractingItems:  interacting,
		FailSignature:     failSig,
		TraceTail:         repro2.TraceTail,
		RecommendedAction: "fix_and_reenqueue",
	}
	if err := e.EjectItem(ctx, culprit.ItemID, *ticket); err != nil {
		return res, err
	}
	culpritCopy := culprit
	res.Culprit = &culpritCopy
	res.FaultTicket = ticket
	res.InteractingItems = interacting
	return res, nil
}

// RecordFlakySignature persists a flaky signature for blame-only diagnostics.
// NOTE: flaky_signatures is strictly blame-only and MUST NEVER exempt a non-GREEN run
// or bypass exit_code == 0 gating during promotion.
func (e *ShipEngine) RecordFlakySignature(ctx context.Context, repoRoot, failSig string) error {
	now := e.now()
	exp := now.Add(FlakyTTL)
	return e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
			INSERT INTO flaky_signatures (repo_root, fail_sig, first_seen_at, expires_at)
			VALUES (?, ?, ?, ?)
			ON CONFLICT(repo_root, fail_sig) DO UPDATE SET expires_at = excluded.expires_at`,
			repoRoot, failSig, formatTime(now), formatTime(exp),
		)
		return err
	})
}

// IsBlameOnlyFlaky checks whether failSig is currently recorded as blame-only flaky telemetry.
func (e *ShipEngine) IsBlameOnlyFlaky(ctx context.Context, repoRoot, failSig string) (bool, error) {
	var expStr string
	err := e.st.DB().QueryRowContext(ctx,
		`SELECT expires_at FROM flaky_signatures WHERE repo_root = ? AND fail_sig = ?`,
		repoRoot, failSig,
	).Scan(&expStr)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	exp, err := parseTime(expStr)
	if err != nil {
		return false, err
	}
	return e.now().Before(exp), nil
}

// EjectItem increments ejection_count and persists the FaultTicket.
// ejection_count >= 2 marks solo_only semantics; >= 3 transitions to BLOCKED_ESCALATED.
func (e *ShipEngine) EjectItem(ctx context.Context, itemID string, ticket model.FaultTicket) error {
	now := e.now()
	ticketBytes, err := json.Marshal(ticket)
	if err != nil {
		return err
	}
	return e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var (
			repoRoot, sessionID string
			ejections           int
		)
		if err := conn.QueryRowContext(ctx,
			`SELECT repo_root, session_id, ejection_count FROM ship_items WHERE item_id = ?`, itemID,
		).Scan(&repoRoot, &sessionID, &ejections); err != nil {
			return err
		}
		ejections++
		nextState := StateQueued
		if ejections >= BlockedEscalateEjection {
			nextState = StateBlockedEscalated
		}
		if _, err := conn.ExecContext(ctx, `
			UPDATE ship_items
			SET state = ?, train_id = '', ejection_count = ?, fault_ticket_json = ?, updated_at = ?
			WHERE item_id = ?`,
			nextState, ejections, string(ticketBytes), formatTime(now), itemID,
		); err != nil {
			return err
		}
		evType := "ITEM_EJECTED"
		if nextState == StateBlockedEscalated {
			evType = "ITEM_BLOCKED_ESCALATED"
		}
		return insertShipEventConn(ctx, conn, repoRoot, ticket.TrainID, itemID, sessionID, evType, ticketBytes, now)
	})
}
