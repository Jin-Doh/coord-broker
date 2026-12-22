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
)

const (
	// ScopedShipTicketTTL is the fixed short lifetime for single-use ship CAS tickets.
	ScopedShipTicketTTL = 300 * time.Second

	flagShipTicketPrefix     = "ship_ticket:"
	flagTicketRefundPrefix   = "ship_ticket_refunded:"
)

// ErrTicketCASMismatch indicates 409-class CAS binding drift on a ScopedShipTicket.
var ErrTicketCASMismatch = errors.New("409 CAS_MISMATCH: scoped ship ticket binding does not match")

// IssueTicketRequest specifies the exact CAS target bound into a ScopedShipTicket.
type IssueTicketRequest struct {
	TrainID             string
	RepoUID             string
	ExpectedBaseMainSHA string
	FinalTreeOID        string
	ImageDigest         string
	Epoch               int64
	RolloutSeq          int
	BudgetScope         string // optional: recorded for atomic refund on 409 drift
	BudgetKind          string // optional: "auto_pr" | "deploy_l1" | "deploy_l2"
}

type ticketMeta struct {
	TicketID    string    `json:"ticket_id"`
	Nonce       string    `json:"nonce"`
	BudgetScope string    `json:"budget_scope,omitempty"`
	BudgetKind  string    `json:"budget_kind,omitempty"`
	IssuedAt    time.Time `json:"issued_at"`
	ExpiresAt   time.Time `json:"expires_at"`
}

// IssueScopedShipTicket creates a signed 300s single-use CAS ticket bound to the exact merge/deploy state.
func (e *Engine) IssueScopedShipTicket(ctx context.Context, issuerPriv ed25519.PrivateKey, req IssueTicketRequest) (model.ScopedShipTicket, error) {
	if err := e.CheckAllowed(ctx, model.KillLevelFreezeMutations); err != nil {
		return model.ScopedShipTicket{}, err
	}
	if strings.TrimSpace(req.TrainID) == "" || strings.TrimSpace(req.RepoUID) == "" ||
		strings.TrimSpace(req.ExpectedBaseMainSHA) == "" || strings.TrimSpace(req.FinalTreeOID) == "" {
		return model.ScopedShipTicket{}, errors.New("train_id, repo_uid, expected_base_main_sha, and final_tree_oid are required")
	}
	tidHex, err := crypto.RandomHex(12)
	if err != nil {
		return model.ScopedShipTicket{}, err
	}
	nonce, err := crypto.RandomHex(16)
	if err != nil {
		return model.ScopedShipTicket{}, err
	}
	now := e.Now()
	exp := now.Add(ScopedShipTicketTTL)
	ticket := model.ScopedShipTicket{
		TicketID:            "stkt-" + tidHex,
		TrainID:             req.TrainID,
		RepoUID:             req.RepoUID,
		ExpectedBaseMainSHA: req.ExpectedBaseMainSHA,
		FinalTreeOID:        req.FinalTreeOID,
		ImageDigest:         req.ImageDigest,
		Epoch:               req.Epoch,
		RolloutSeq:          req.RolloutSeq,
		Nonce:               nonce,
		ExpiresAt:           exp,
	}
	sig, err := crypto.SignCanonical(issuerPriv, ticket)
	if err != nil {
		return model.ScopedShipTicket{}, err
	}
	ticket.Ed25519Sig = sig

	meta := ticketMeta{
		TicketID:    ticket.TicketID,
		Nonce:       ticket.Nonce,
		BudgetScope: req.BudgetScope,
		BudgetKind:  req.BudgetKind,
		IssuedAt:    now,
		ExpiresAt:   exp,
	}
	metaJSON, err := json.Marshal(meta)
	if err != nil {
		return model.ScopedShipTicket{}, err
	}
	if err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		return setFlagConn(ctx, conn, flagShipTicketPrefix+ticket.TicketID, string(metaJSON), now)
	}); err != nil {
		return model.ScopedShipTicket{}, err
	}
	return ticket, nil
}

// ConsumeTicketRequest supplies the live observed values that must match the signed ticket CAS tuple.
type ConsumeTicketRequest struct {
	TrainID             string
	RepoUID             string
	ExpectedBaseMainSHA string
	FinalTreeOID        string
	ImageDigest         string
	Epoch               int64
	RolloutSeq          int
}

// ConsumeScopedShipTicket verifies signature, TTL<=300s, kill switch, exact CAS tuple, and
// atomically consumes the single-use nonce in consumed_nonces.
// On 409 CAS mismatch, if the ticket was issued with a BudgetScope+BudgetKind, the budget is
// refunded atomically inside the same transaction.
func (e *Engine) ConsumeScopedShipTicket(ctx context.Context, issuerPub ed25519.PublicKey, ticket model.ScopedShipTicket, actual ConsumeTicketRequest) error {
	if err := e.CheckAllowed(ctx, model.KillLevelFreezeMutations); err != nil {
		return err
	}
	if strings.TrimSpace(ticket.Ed25519Sig) == "" {
		return ErrInvalidSignature
	}
	unsigned := ticket
	unsigned.Ed25519Sig = ""
	if !crypto.VerifyCanonical(issuerPub, unsigned, ticket.Ed25519Sig) {
		return ErrInvalidSignature
	}
	now := e.Now()
	if ticket.ExpiresAt.IsZero() || !now.Before(ticket.ExpiresAt) {
		return ErrExpired
	}
	if ticket.ExpiresAt.Sub(now) > ScopedShipTicketTTL+time.Second {
		return errors.New("scoped ship ticket TTL exceeds 300s")
	}

	casMismatch := ticket.TrainID != actual.TrainID ||
		ticket.RepoUID != actual.RepoUID ||
		ticket.ExpectedBaseMainSHA != actual.ExpectedBaseMainSHA ||
		ticket.FinalTreeOID != actual.FinalTreeOID ||
		ticket.ImageDigest != actual.ImageDigest ||
		ticket.Epoch != actual.Epoch ||
		ticket.RolloutSeq != actual.RolloutSeq

	if casMismatch {
		// Automatically refund any budget reserved for this ticket on 409 drift.
		_ = e.refundTicketBudget(ctx, ticket.TicketID, "", "", now)
		return fmt.Errorf("%w: ticket=%s", ErrTicketCASMismatch, ticket.TicketID)
	}

	return e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		return consumeNonceConn(ctx, conn, ticket.Nonce, "ship_ticket:"+ticket.TicketID, now, ticket.ExpiresAt)
	})
}

// RefundShipTicketOnDrift atomically and idempotently refunds the autonomy budget tied to ticketID
// when a remote PUT /merge or promote returns 409 drift.
func (e *Engine) RefundShipTicketOnDrift(ctx context.Context, ticketID, fallbackScope, fallbackKind string) error {
	return e.refundTicketBudget(ctx, ticketID, fallbackScope, fallbackKind, e.Now())
}

func (e *Engine) refundTicketBudget(ctx context.Context, ticketID, fallbackScope, fallbackKind string, now time.Time) error {
	ticketID = strings.TrimSpace(ticketID)
	if ticketID == "" {
		return nil
	}
	return e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if _, already, err := getFlagConn(ctx, conn, flagTicketRefundPrefix+ticketID); err != nil {
			return err
		} else if already {
			return nil
		}
		scope := strings.TrimSpace(fallbackScope)
		kind := strings.TrimSpace(fallbackKind)
		if raw, ok, err := getFlagConn(ctx, conn, flagShipTicketPrefix+ticketID); err == nil && ok {
			var meta ticketMeta
			if json.Unmarshal([]byte(raw), &meta) == nil {
				if meta.BudgetScope != "" {
					scope = meta.BudgetScope
				}
				if meta.BudgetKind != "" {
					kind = meta.BudgetKind
				}
			}
		}
		if scope != "" && kind != "" {
			if err := refundBudgetConn(ctx, conn, scope, kind, now); err != nil {
				return err
			}
		}
		return setFlagConn(ctx, conn, flagTicketRefundPrefix+ticketID, formatTime(now), now)
	})
}
