package mesh

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	// LeaseSafetyMarginMS is subtracted from monotonic lease validity to absorb clock/GC jitter.
	LeaseSafetyMarginMS int64 = 2000
	// PartitionTimeout is the max silence before auto-fencing a lease holder.
	PartitionTimeout = 15 * time.Second
	// SleepWakeJumpThreshold detects host sleep/resume clock jumps.
	SleepWakeJumpThreshold = 5 * time.Second

	timeLayout = "2006-01-02T15:04:05.000000000Z"
)

// Lease and fencing errors.
var (
	ErrStaleFenceToken   = errors.New("409 STALE_FENCE_TOKEN: fence token rejected")
	ErrLeaseHeld         = errors.New("lease currently held by another owner")
	ErrLeaseUnusable     = errors.New("lease ttl insufficient after rtt and 2000ms safety margin")
	ErrPartitionFenced   = errors.New("auto-fenced: partition timeout exceeded (>15s)")
	ErrSleepWakeFenced   = errors.New("auto-fenced: sleep-wake clock jump detected")
	ErrPrimaryUnreachable = errors.New("fail-closed: primary unreachable")
)

func formatTime(t time.Time) string { return t.UTC().Format(timeLayout) }

func parseTime(s string) (time.Time, error) {
	if strings.TrimSpace(s) == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, err
	}
	return t.UTC(), nil
}

func isBusyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "SQLITE_BUSY") ||
		strings.Contains(msg, "SQLITE_LOCKED") ||
		strings.Contains(msg, "database is locked")
}

func withImmediateTx(ctx context.Context, st *store.Store, fn func(conn *sql.Conn) error) error {
	conn, err := st.DB().Conn(ctx)
	if err != nil {
		return fmt.Errorf("mesh acquire sqlite conn: %w", err)
	}
	defer func() { _ = conn.Close() }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err = conn.ExecContext(ctx, "BEGIN IMMEDIATE")
		if err == nil {
			break
		}
		if !isBusyErr(err) || time.Now().After(deadline) {
			return fmt.Errorf("mesh begin immediate: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(10+rand.IntN(25)) * time.Millisecond):
		}
	}
	if err := fn(conn); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		return fmt.Errorf("mesh commit immediate tx: %w", err)
	}
	return nil
}

// ComputeMonotonicDeadlineMS calculates mono_now + ttl_ms - rtt_ms - 2000ms.
// Returns ErrLeaseUnusable if the remaining usable window is <= 0.
func ComputeMonotonicDeadlineMS(monoNowMS, ttlMS, rttMS int64) (int64, error) {
	usable := ttlMS - rttMS - LeaseSafetyMarginMS
	if usable <= 0 {
		return 0, fmt.Errorf("%w: ttl=%dms rtt=%dms margin=%dms", ErrLeaseUnusable, ttlMS, rttMS, LeaseSafetyMarginMS)
	}
	return monoNowMS + usable, nil
}

// FenceGuard tracks monotonic lease validity, primary ack liveness (>15s partition),
// and wall-vs-monotonic clock drift (sleep-wake detection) to auto-fence the local holder.
type FenceGuard struct {
	Lease            model.MeshLease
	DeadlineMonoMS   int64
	LastAckMonoMS    int64
	LastWallTime     time.Time
	Fenced           bool
	FenceReason      string
}

// NewFenceGuard computes the monotonic deadline and initializes a FenceGuard.
func NewFenceGuard(lease model.MeshLease, monoNowMS, rttMS int64, wallNow time.Time) (*FenceGuard, error) {
	deadline, err := ComputeMonotonicDeadlineMS(monoNowMS, lease.TTLMS, rttMS)
	if err != nil {
		return nil, err
	}
	return &FenceGuard{
		Lease:          lease,
		DeadlineMonoMS: deadline,
		LastAckMonoMS:  monoNowMS,
		LastWallTime:   wallNow.UTC(),
	}, nil
}

// RecordPrimaryAck refreshes liveness after a verified primary response.
func (g *FenceGuard) RecordPrimaryAck(monoNowMS, rttMS int64, wallNow time.Time, ttlMS int64) error {
	if g.Fenced {
		return fmt.Errorf("%w: %s", ErrPartitionFenced, g.FenceReason)
	}
	deadline, err := ComputeMonotonicDeadlineMS(monoNowMS, ttlMS, rttMS)
	if err != nil {
		g.Fenced = true
		g.FenceReason = err.Error()
		return err
	}
	g.DeadlineMonoMS = deadline
	g.LastAckMonoMS = monoNowMS
	g.LastWallTime = wallNow.UTC()
	return nil
}

// CheckValid verifies monotonic deadline, partition silence (>15s), and sleep-wake jump.
func (g *FenceGuard) CheckValid(monoNowMS int64, wallNow time.Time) error {
	if g.Fenced {
		return fmt.Errorf("auto-fenced: %s", g.FenceReason)
	}
	monoDelta := time.Duration(monoNowMS-g.LastAckMonoMS) * time.Millisecond
	wallDelta := wallNow.UTC().Sub(g.LastWallTime)
	if monoDelta < 0 {
		g.Fenced = true
		g.FenceReason = "monotonic clock regression"
		return ErrSleepWakeFenced
	}
	// Detect sleep-wake jump where wall clock jumped far ahead of monotonic elapsed time.
	if wallDelta-monoDelta > SleepWakeJumpThreshold || monoDelta-wallDelta > SleepWakeJumpThreshold {
		g.Fenced = true
		g.FenceReason = fmt.Sprintf("wallDelta=%s monoDelta=%s", wallDelta, monoDelta)
		return fmt.Errorf("%w: %s", ErrSleepWakeFenced, g.FenceReason)
	}
	if monoDelta > PartitionTimeout {
		g.Fenced = true
		g.FenceReason = fmt.Sprintf("partition silence %s > %s", monoDelta, PartitionTimeout)
		return fmt.Errorf("%w: %s", ErrPartitionFenced, g.FenceReason)
	}
	if monoNowMS >= g.DeadlineMonoMS {
		g.Fenced = true
		g.FenceReason = "monotonic lease deadline expired"
		return ErrStaleFenceToken
	}
	return nil
}

// LeaseStore persists Class A linearizable leases with monotonic fence_token in mesh_leases.
type LeaseStore struct {
	st  *store.Store
	now func() time.Time
}

// NewLeaseStore creates a LeaseStore backed by st.
func NewLeaseStore(st *store.Store, nowFn func() time.Time) *LeaseStore {
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &LeaseStore{st: st, now: nowFn}
}

// Acquire atomically acquires or renews a lease, issuing a strictly increasing fence_token.
func (ls *LeaseStore) Acquire(ctx context.Context, leaseKey, ownerNode, ownerSession string, policyEpoch, ttlMS int64) (model.MeshLease, error) {
	if strings.TrimSpace(leaseKey) == "" || strings.TrimSpace(ownerNode) == "" {
		return model.MeshLease{}, errors.New("lease_key and owner_node are required")
	}
	if ttlMS <= LeaseSafetyMarginMS {
		return model.MeshLease{}, ErrLeaseUnusable
	}
	now := ls.now().UTC()
	var out model.MeshLease
	err := withImmediateTx(ctx, ls.st, func(conn *sql.Conn) error {
		var (
			curOwner, curSess, issuedStr string
			curFence, curTTL             int64
		)
		err := conn.QueryRowContext(ctx, `
			SELECT owner_node, owner_session, fence_token, ttl_ms, issued_at_utc
			FROM mesh_leases WHERE lease_key = ?`, leaseKey,
		).Scan(&curOwner, &curSess, &curFence, &curTTL, &issuedStr)
		nextFence := int64(1)
		if err == nil {
			issued, _ := parseTime(issuedStr)
			exp := issued.Add(time.Duration(curTTL) * time.Millisecond)
			if exp.After(now) && (curOwner != ownerNode || curSess != ownerSession) {
				return fmt.Errorf("%w: held by %s/%s until %s", ErrLeaseHeld, curOwner, curSess, formatTime(exp))
			}
			nextFence = curFence + 1
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		if _, err := conn.ExecContext(ctx, `
			INSERT INTO mesh_leases (lease_key, owner_node, owner_session, fence_token, policy_epoch, ttl_ms, issued_at_utc)
			VALUES (?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(lease_key) DO UPDATE SET
				owner_node = excluded.owner_node,
				owner_session = excluded.owner_session,
				fence_token = excluded.fence_token,
				policy_epoch = excluded.policy_epoch,
				ttl_ms = excluded.ttl_ms,
				issued_at_utc = excluded.issued_at_utc`,
			leaseKey, ownerNode, ownerSession, nextFence, policyEpoch, ttlMS, formatTime(now),
		); err != nil {
			return err
		}
		out = model.MeshLease{
			LeaseKey:     leaseKey,
			OwnerNode:    ownerNode,
			OwnerSession: ownerSession,
			FenceToken:   nextFence,
			PolicyEpoch:  policyEpoch,
			TTLMS:        ttlMS,
			IssuedAtUTC:  now,
		}
		return nil
	})
	return out, err
}

// ValidateFence verifies fenceToken matches the latest monotonic token and lease is unexpired.
// Rejects stale tokens with ErrStaleFenceToken (409 STALE_FENCE_TOKEN).
func (ls *LeaseStore) ValidateFence(ctx context.Context, leaseKey string, fenceToken int64) error {
	now := ls.now().UTC()
	var (
		curFence, curTTL int64
		issuedStr        string
	)
	err := ls.st.DB().QueryRowContext(ctx, `
		SELECT fence_token, ttl_ms, issued_at_utc FROM mesh_leases WHERE lease_key = ?`, leaseKey,
	).Scan(&curFence, &curTTL, &issuedStr)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: no lease for %s", ErrStaleFenceToken, leaseKey)
	}
	if err != nil {
		return err
	}
	issued, err := parseTime(issuedStr)
	if err != nil {
		return err
	}
	if fenceToken != curFence {
		return fmt.Errorf("%w: got %d want %d", ErrStaleFenceToken, fenceToken, curFence)
	}
	if !now.Before(issued.Add(time.Duration(curTTL) * time.Millisecond)) {
		return fmt.Errorf("%w: lease expired", ErrStaleFenceToken)
	}
	return nil
}

// HTTPFenceClient validates/acquires leases against a primary URL fail-closed.
type HTTPFenceClient struct {
	BaseURL string
	Client  *http.Client
}

// AcquireLease calls POST /v1/lease/acquire on the primary, measuring RTT and computing monotonic deadline.
func (c *HTTPFenceClient) AcquireLease(ctx context.Context, leaseKey, ownerNode, ownerSession string, ttlMS int64, monoNowMS int64) (*FenceGuard, error) {
	httpClient := c.Client
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 5 * time.Second}
	}
	body, _ := json.Marshal(map[string]any{
		"lease_key":     leaseKey,
		"owner_node":    ownerNode,
		"owner_session": ownerSession,
		"ttl_ms":        ttlMS,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.BaseURL, "/")+"/v1/lease/acquire", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	start := time.Now()
	resp, err := httpClient.Do(req)
	rttMS := time.Since(start).Milliseconds()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrPrimaryUnreachable, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusConflict {
		return nil, ErrStaleFenceToken
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("%w: status=%d", ErrPrimaryUnreachable, resp.StatusCode)
	}
	var lease model.MeshLease
	if err := json.NewDecoder(resp.Body).Decode(&lease); err != nil {
		return nil, fmt.Errorf("decode lease response: %w", err)
	}
	return NewFenceGuard(lease, monoNowMS+rttMS, rttMS, time.Now().UTC())
}

// ValidateWithFence calls POST /v1/lease/fence on the primary, failing closed on errors or 409.
func (c *HTTPFenceClient) ValidateWithFence(ctx context.Context, leaseKey string, fenceToken int64) error {
	httpClient := c.Client
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 5 * time.Second}
	}
	body, _ := json.Marshal(map[string]any{
		"lease_key":   leaseKey,
		"fence_token": fenceToken,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.BaseURL, "/")+"/v1/lease/fence", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrPrimaryUnreachable, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusConflict {
		return ErrStaleFenceToken
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("%w: status=%d", ErrPrimaryUnreachable, resp.StatusCode)
	}
	return nil
}
