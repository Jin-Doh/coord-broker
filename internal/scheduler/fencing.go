package scheduler

import (
	"context"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/store"
)

// Default non-overlapping self-fencing parameters (310s base non-overlap = leaseTTL + clockSkew).
const (
	DefaultLeaseTTL            = 300 * time.Second
	DefaultClockSkew           = 10 * time.Second
	DefaultSafetyMargin        = 30 * time.Second
	DefaultGracePeriod         = 300 * time.Second
	DefaultAllowRemoteFailover = false
	FlagAllowRemoteFailover    = "allow_remote_failover"
)

// SelfFenceDeadline returns the timestamp by which the current local lease holder MUST stop acting.
func SelfFenceDeadline(grantTime time.Time, leaseTTL, clockSkew, margin time.Duration) time.Time {
	return grantTime.Add(leaseTTL - clockSkew - margin)
}

// RemoteFailoverEligibleAt returns the earliest timestamp a remote node may assume ownership
// with zero overlap against the local lease holder.
func RemoteFailoverEligibleAt(grantTime time.Time, leaseTTL, clockSkew, margin, grace time.Duration) time.Time {
	return grantTime.Add(leaseTTL + clockSkew + margin + grace)
}

// CanRemoteFailover enforces the 310s non-overlapping self-fencing invariant and
// default allow_remote_failover=false policy.
func CanRemoteFailover(
	grantTime, now time.Time,
	leaseTTL, clockSkew, margin, grace time.Duration,
	allowRemoteFailover bool,
) (bool, string) {
	if !allowRemoteFailover {
		return false, "remote_failover_disabled"
	}
	if leaseTTL <= 0 {
		leaseTTL = DefaultLeaseTTL
	}
	if clockSkew < 0 {
		clockSkew = 0
	}
	if margin < 0 {
		margin = 0
	}
	if grace < 0 {
		grace = 0
	}
	if grantTime.IsZero() {
		return false, "missing_grant_time"
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	minNonOverlap := leaseTTL + clockSkew // 310s default
	if now.Sub(grantTime) < minNonOverlap {
		return false, "within_non_overlap_fencing_window"
	}
	eligible := RemoteFailoverEligibleAt(grantTime, leaseTTL, clockSkew, margin, grace)
	if now.Before(eligible) {
		return false, "within_grace_margin_window"
	}
	return true, "eligible"
}

// RemoteFailoverEnabled reads daemon_flags["allow_remote_failover"], defaulting strictly to false.
func RemoteFailoverEnabled(ctx context.Context, st *store.Store) bool {
	if st == nil || st.DB() == nil {
		return DefaultAllowRemoteFailover
	}
	var val string
	if err := st.DB().QueryRowContext(
		ctx,
		`SELECT value FROM daemon_flags WHERE key = ?`,
		FlagAllowRemoteFailover,
	).Scan(&val); err != nil {
		return DefaultAllowRemoteFailover
	}
	return strings.EqualFold(strings.TrimSpace(val), "true")
}
