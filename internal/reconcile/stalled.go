package reconcile

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

// DefaultStalledAfter is the idle duration after which a RUN_STATE_IDLE non-analyzing session
// is flagged as stalled. Overrideable via COORD_STALLED_MINUTES.
const DefaultStalledAfter = 15 * time.Minute

// StalledThreshold returns COORD_STALLED_MINUTES (if set to a positive integer) or DefaultStalledAfter.
func StalledThreshold() time.Duration {
	if raw := strings.TrimSpace(os.Getenv("COORD_STALLED_MINUTES")); raw != "" {
		if mins, err := strconv.Atoi(raw); err == nil && mins > 0 {
			return time.Duration(mins) * time.Minute
		}
	}
	return DefaultStalledAfter
}

// EvaluateSessionStalled reports whether sess appears stalled, a short reason, and seconds since last activity.
func EvaluateSessionStalled(sess model.SessionRecord, now time.Time, threshold time.Duration) (stalled bool, reason string, idleSeconds int) {
	if sess.Status == model.StatusDone {
		return false, "", 0
	}
	if threshold <= 0 {
		threshold = DefaultStalledAfter
	}

	lastActive := sess.HeartbeatAt
	if sess.LastActiveAt != nil && sess.LastActiveAt.After(lastActive) {
		lastActive = *sess.LastActiveAt
	}
	if lastActive.IsZero() {
		lastActive = sess.UpdatedAt
	}

	var idle time.Duration
	if !lastActive.IsZero() && now.After(lastActive) {
		idle = now.Sub(lastActive)
	}
	idleSeconds = int(idle.Seconds())

	mins := int(idle.Minutes())
	if sess.RunState == "RUN_STATE_RUNNING" {
		if idle < 2*threshold {
			return false, "", idleSeconds
		}
		if sess.PendingExternal != nil {
			return true, fmt.Sprintf("stale RUN_STATE_RUNNING (no activity for %dm) with pending %s#%s", mins, sess.PendingExternal.Kind, sess.PendingExternal.Ref), idleSeconds
		}
		return true, fmt.Sprintf("stale RUN_STATE_RUNNING (no activity for %dm) while %s", mins, sess.Status), idleSeconds
	}
	if sess.RunState == "RUN_STATE_IDLE" && idle >= threshold {
		if sess.PendingExternal != nil {
			return true, fmt.Sprintf("RUN_STATE_IDLE for %dm with pending %s#%s", mins, sess.PendingExternal.Kind, sess.PendingExternal.Ref), idleSeconds
		}
		if sess.Status == model.StatusImplementing || sess.Status == model.StatusCoordinating || sess.Status == model.StatusBlocked {
			return true, fmt.Sprintf("RUN_STATE_IDLE for %dm while %s", mins, sess.Status), idleSeconds
		}
	}

	if sess.RunState == "" && idle >= 2*threshold {
		if sess.PendingExternal != nil {
			return true, fmt.Sprintf("no heartbeat for %dm with pending %s#%s", mins, sess.PendingExternal.Kind, sess.PendingExternal.Ref), idleSeconds
		}
		return true, fmt.Sprintf("no heartbeat for %dm while %s", mins, sess.Status), idleSeconds
	}

	return false, "", idleSeconds
}
