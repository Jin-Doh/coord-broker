package policy

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
)

const (
	MaxDelegationLeaseTTL      = 12 * time.Hour
	MaxDelegationLeaseRollouts = 2
	flagLeaseInvalidPrefix     = "lease_invalid:"
)

// Delegation lease errors.
var (
	ErrLeaseTTLTooLong     = errors.New("delegation lease TTL exceeds 12h")
	ErrLeaseRolloutLimit   = errors.New("delegation lease max_rollouts must be in [1, 2]")
	ErrLeaseInvalidated    = errors.New("delegation lease invalidated")
	ErrLeaseScopeViolation = errors.New("delegation lease scope violation")
	ErrDestructiveSQL      = errors.New("non-delegable destructive SQL blocked")
)

// LeaseAction describes one autonomous rollout action being authorized by a SignedDelegationLease.
type LeaseAction struct {
	RepoUID      string
	RepoRoot     string
	SessionID    string
	Services     []string
	TouchedPaths []string
	SQLDiff      string
	DiffLOC      int
	RolloutCount int // rollouts already executed under this lease
}

// SignDelegationLease signs lease using priv (clearing Ed25519Sig before canonical JSON signing).
func SignDelegationLease(priv ed25519.PrivateKey, lease model.SignedDelegationLease) (model.SignedDelegationLease, error) {
	lease.Ed25519Sig = ""
	sig, err := crypto.SignCanonical(priv, lease)
	if err != nil {
		return model.SignedDelegationLease{}, err
	}
	lease.Ed25519Sig = sig
	return lease, nil
}

func verifyLeaseSig(pub ed25519.PublicKey, lease model.SignedDelegationLease) bool {
	if lease.Ed25519Sig == "" {
		return false
	}
	unsigned := lease
	unsigned.Ed25519Sig = ""
	return crypto.VerifyCanonical(pub, unsigned, lease.Ed25519Sig)
}

// InvalidateLease marks leaseID permanently invalidated in daemon_flags.
func (e *Engine) InvalidateLease(ctx context.Context, leaseID, reason string) error {
	leaseID = strings.TrimSpace(leaseID)
	if leaseID == "" {
		return errors.New("lease_id is required")
	}
	now := e.Now()
	return e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		val := strings.TrimSpace(reason)
		if val == "" {
			val = "invalidated"
		}
		return setFlagConn(ctx, conn, flagLeaseInvalidPrefix+leaseID, val, now)
	})
}

// VerifyDelegationLease strictly validates signature, TTL<=12h, max_rollouts<=2, epochs,
// kill switch, non-delegable protected paths, destructive SQL, and block-invariant overrides.
func (e *Engine) VerifyDelegationLease(ctx context.Context, lease model.SignedDelegationLease, action LeaseAction) error {
	if err := e.CheckAllowed(ctx, model.KillLevelFreezeAutonomy); err != nil {
		return err
	}
	if strings.TrimSpace(lease.LeaseID) == "" {
		return errors.New("lease_id is required")
	}
	if !verifyLeaseSig(e.operatorPub, lease) {
		return ErrInvalidSignature
	}
	now := e.Now()
	if lease.IssuedAt.IsZero() || lease.ExpiresAt.IsZero() {
		return errors.New("lease issued_at and expires_at are required")
	}
	if lease.ExpiresAt.Sub(lease.IssuedAt) <= 0 || lease.ExpiresAt.Sub(lease.IssuedAt) > MaxDelegationLeaseTTL {
		return ErrLeaseTTLTooLong
	}
	if now.Before(lease.IssuedAt.Add(-60 * time.Second)) {
		return errors.New("delegation lease not yet valid")
	}
	if !now.Before(lease.ExpiresAt) {
		return ErrExpired
	}
	if lease.MaxRollouts <= 0 || lease.MaxRollouts > MaxDelegationLeaseRollouts {
		return ErrLeaseRolloutLimit
	}
	if action.RolloutCount >= lease.MaxRollouts {
		return fmt.Errorf("%w: rollout count %d >= max %d", ErrLeaseRolloutLimit, action.RolloutCount, lease.MaxRollouts)
	}
	if lease.RepoUID != "" && action.RepoUID != "" && lease.RepoUID != action.RepoUID {
		return fmt.Errorf("%w: repo_uid mismatch", ErrLeaseScopeViolation)
	}
	if lease.MaxDiffLOC > 0 && action.DiffLOC > lease.MaxDiffLOC {
		return fmt.Errorf("%w: diff_loc %d > max %d", ErrLeaseScopeViolation, action.DiffLOC, lease.MaxDiffLOC)
	}
	if len(lease.Services) > 0 {
		for _, svc := range action.Services {
			if !slices.Contains(lease.Services, svc) {
				return fmt.Errorf("%w: service %q not delegated", ErrLeaseScopeViolation, svc)
			}
		}
	}
	// Non-delegable protected paths.
	if err := CheckNoSelfAmendment(action.TouchedPaths); err != nil {
		return err
	}
	// Non-delegable destructive SQL.
	if bad, snippet := ContainsDestructiveSQL(action.SQLDiff); bad {
		return fmt.Errorf("%w: %s", ErrDestructiveSQL, snippet)
	}

	var invalidReason string
	err := e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		curPolicyEpoch, err := getPolicyEpochConn(ctx, conn)
		if err != nil {
			return err
		}
		if lease.PolicyEpoch != curPolicyEpoch {
			return fmt.Errorf("%w: policy_epoch got %d want %d", ErrEpochMismatch, lease.PolicyEpoch, curPolicyEpoch)
		}
		ks, err := getKillStateConn(ctx, conn)
		if err != nil {
			return err
		}
		if lease.KillEpoch != ks.KillEpoch {
			return fmt.Errorf("%w: kill_epoch got %d want %d", ErrEpochMismatch, lease.KillEpoch, ks.KillEpoch)
		}
		if reason, invalid, err := getFlagConn(ctx, conn, flagLeaseInvalidPrefix+lease.LeaseID); err != nil {
			return err
		} else if invalid {
			invalidReason = reason
			return ErrLeaseInvalidated
		}

		// Any block-severity invariant override recorded after lease issuance invalidates the lease.
		overrideHit, err := hasBlockOverrideSinceConn(ctx, conn, action.RepoRoot, action.SessionID, lease.IssuedAt)
		if err != nil {
			return err
		}
		if overrideHit {
			invalidReason = "block invariant override recorded"
			// Return nil so the invalidation flag is COMMITTED instead of rolled back.
			return setFlagConn(ctx, conn, flagLeaseInvalidPrefix+lease.LeaseID, invalidReason, now)
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrLeaseInvalidated) && invalidReason != "" {
			return fmt.Errorf("%w: %s", ErrLeaseInvalidated, invalidReason)
		}
		return err
	}
	if invalidReason != "" {
		return fmt.Errorf("%w: %s", ErrLeaseInvalidated, invalidReason)
	}
	return nil
}

func hasBlockOverrideSinceConn(ctx context.Context, conn *sql.Conn, repoRoot, sessionID string, since time.Time) (bool, error) {
	query := `
		SELECT COUNT(1)
		FROM invariant_overrides o
		JOIN invariants i ON i.id = o.invariant_id
		WHERE i.severity = 'block' AND o.created_at >= ?`
	args := []any{formatTime(since)}
	if strings.TrimSpace(repoRoot) != "" {
		query += ` AND i.repo_root = ?`
		args = append(args, repoRoot)
	}
	if strings.TrimSpace(sessionID) != "" {
		query += ` AND o.verified_session_id = ?`
		args = append(args, sessionID)
	}
	var count int
	if err := conn.QueryRowContext(ctx, query, args...).Scan(&count); err != nil {
		return false, fmt.Errorf("check block invariant overrides: %w", err)
	}
	return count > 0, nil
}
