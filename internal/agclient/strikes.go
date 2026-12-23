package agclient

import (
	"strings"
	"sync"
	"time"
)

const (
	// NotFoundStrikeLimit is the minimum consecutive 404 observations required before pruning.
	NotFoundStrikeLimit = 3
	// NotFoundMinWindow is the minimum elapsed span between first and latest 404 strike.
	NotFoundMinWindow = 90 * time.Second
	// NotFoundMinHeartbeatAge is the minimum heartbeat staleness required before pruning.
	NotFoundMinHeartbeatAge = 120 * time.Second
)

type notFoundStrike struct {
	count     int
	firstSeen time.Time
}

// NotFoundTracker enforces the V8 3-strike 404 pruning guard so a single 404
// (LS restart, remote-host session, or live waiter) never prunes an active session.
type NotFoundTracker struct {
	mu      sync.Mutex
	strikes map[string]notFoundStrike
}

// NewNotFoundTracker creates a new thread-safe 404 strike tracker.
func NewNotFoundTracker() *NotFoundTracker {
	return &NotFoundTracker{
		strikes: make(map[string]notFoundStrike),
	}
}

// ShouldPruneNotFound returns true only when ALL V8 safety conditions hold:
//   - matching host (hostID == localHostID)
//   - heartbeatAge > 120s
//   - activeTickets == 0
//   - !waitPIDAlive
//   - >= 3 strikes observed spanning >= 90s
func (t *NotFoundTracker) ShouldPruneNotFound(
	convID, hostID, localHostID string,
	heartbeatAge time.Duration,
	activeTickets int,
	waitPIDAlive bool,
	now time.Time,
) bool {
	convID = strings.TrimSpace(convID)
	if convID == "" {
		return false
	}
	hostID = strings.TrimSpace(hostID)
	localHostID = strings.TrimSpace(localHostID)

	// Host must match strictly (prevents pruning remote host sessions).
	if hostID != localHostID {
		return false
	}
	if heartbeatAge <= NotFoundMinHeartbeatAge {
		return false
	}
	if activeTickets > 0 || waitPIDAlive {
		return false
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	st, ok := t.strikes[convID]
	if !ok {
		t.strikes[convID] = notFoundStrike{count: 1, firstSeen: now}
		return false
	}
	st.count++
	t.strikes[convID] = st
	return st.count >= NotFoundStrikeLimit && now.Sub(st.firstSeen) >= NotFoundMinWindow
}

// Clear resets the strike counter for convID after a successful lookup.
func (t *NotFoundTracker) Clear(convID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.strikes, strings.TrimSpace(convID))
}

// StrikeCount returns the current recorded strike count for convID.
func (t *NotFoundTracker) StrikeCount(convID string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.strikes[strings.TrimSpace(convID)].count
}
