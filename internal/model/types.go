package model

import (
	"encoding/json"
	"time"
)

// Session status constants.
const (
	StatusAnalyzing    = "analyzing"
	StatusCoordinating = "coordinating"
	StatusImplementing = "implementing"
	StatusBlocked      = "blocked"
	StatusDone         = "done"
)

// Coordination thread status constants.
const (
	ThreadOpen      = "open"
	ThreadAgreed    = "agreed"
	ThreadEscalated = "escalated"
	ThreadExpired   = "expired"
)

// DefaultLeaseTTL is the default lease duration for coordination threads and locks.
const DefaultLeaseTTL = 120 * time.Second

// MaxCoordRounds is the hard ceiling for horizontal coordination rounds.
const MaxCoordRounds = 3

// DelegatedIssue records an issue assigned exclusively to one session.
type DelegatedIssue struct {
	Issue       string `json:"issue"`
	Owner       string `json:"owner"`
	FromSession string `json:"from_session,omitempty"`
}

// PendingExternal tracks an external async operation a session expects to resume from.
type PendingExternal struct {
	Kind      string    `json:"kind"` // gitlab-pipeline | gitlab-job | gitlab-mr | deploy | session | other
	Ref       string    `json:"ref"`
	Note      string    `json:"note,omitempty"`
	StartedAt time.Time `json:"started_at"`
}

// SessionRecord is the shared registry entry for an active Antigravity/CLI session.
type SessionRecord struct {
	SessionID        string           `json:"session_id"`
	RepoRoot         string           `json:"repo_root"`
	WorktreePath     string           `json:"worktree_path"`
	Branch           string           `json:"branch"`
	Title            string           `json:"title,omitempty"`
	BaseCommitSHA    string           `json:"base_commit_sha,omitempty"`
	BehindMain       int              `json:"behind_main"`
	Status           string           `json:"status"`
	Summary          string           `json:"summary"`
	ClaimedPaths     []string         `json:"claimed_paths"`
	ClaimedResources []string         `json:"claimed_resources"`
	DelegatedIssues  []DelegatedIssue `json:"delegated_issues"`
	PendingExternal  *PendingExternal `json:"pending_external,omitempty"`
	UpdatedAt        time.Time        `json:"updated_at"`
	HeartbeatAt      time.Time        `json:"heartbeat_at"`
}

// ResourceLock represents an exclusive non-file shared resource lease.
type ResourceLock struct {
	Resource     string    `json:"resource"`
	RepoRoot     string    `json:"repo_root"`
	OwnerSession string    `json:"owner_session"`
	Reason       string    `json:"reason,omitempty"`
	AcquiredAt   time.Time `json:"acquired_at"`
	ExpiresAt    time.Time `json:"expires_at"`
}

// CoordRound represents one structured message within a coordination thread.
type CoordRound struct {
	ThreadID      string          `json:"thread_id"`
	Round         int             `json:"round"`
	SenderSession string          `json:"sender_session"`
	Intent        string          `json:"intent"`
	Payload       json.RawMessage `json:"payload"`
	CreatedAt     time.Time       `json:"created_at"`
}

// CoordThread represents a bounded 3-round negotiation between two sessions.
type CoordThread struct {
	ThreadID          string       `json:"thread_id"`
	RepoRoot          string       `json:"repo_root"`
	InitiatorSession  string       `json:"initiator_session"`
	TargetSession     string       `json:"target_session"`
	Status            string       `json:"status"`
	CurrentRound      int          `json:"current_round"`
	LeaseExpiresAt    time.Time    `json:"lease_expires_at"`
	EscalationSummary string       `json:"escalation_summary,omitempty"`
	CreatedAt         time.Time    `json:"created_at"`
	UpdatedAt         time.Time    `json:"updated_at"`
	Rounds            []CoordRound `json:"rounds,omitempty"`
}

// OwnershipUpdate atomically applies agreed ownership changes during commit_coordination.
type OwnershipUpdate struct {
	SessionID        string           `json:"session_id"`
	ClaimedPaths     []string         `json:"claimed_paths,omitempty"`
	ClaimedResources []string         `json:"claimed_resources,omitempty"`
	DelegatedIssues  []DelegatedIssue `json:"delegated_issues,omitempty"`
	Status           string           `json:"status,omitempty"`
}

// WorktreeSnapshot captures ground-truth git state for one worktree.
type WorktreeSnapshot struct {
	RepoRoot        string   `json:"repo_root"`
	WorktreePath    string   `json:"worktree_path"`
	Branch          string   `json:"branch"`
	HeadSHA         string   `json:"head_sha"`
	BehindMain      int      `json:"behind_main"`
	DirtyFiles      []string `json:"dirty_files"`
	BranchDiffFiles []string `json:"branch_diff_files"`
}

// Conflict severity constants for pairwise overlap detection.
const (
	ConflictSeverityMerge   = "merge_conflict"
	ConflictSeverityClean   = "clean_merge"
	ConflictSeverityOverlap = "overlap_only"
)

// ConflictInfo captures overlap detected between two sessions.
type ConflictInfo struct {
	OtherSessionID     string   `json:"other_session_id"`
	OverlapPaths       []string `json:"overlap_paths,omitempty"`
	OverlapResources   []string `json:"overlap_resources,omitempty"`
	Severity           string   `json:"severity,omitempty"`
	MergeConflictFiles []string `json:"merge_conflict_files,omitempty"`
	MergeDetail        string   `json:"merge_detail,omitempty"`
}

// OverseerNote stores a one-line operator instruction injected on a session's next turn.
type OverseerNote struct {
	ID          string     `json:"id"`
	SessionID   string     `json:"session_id"`
	Note        string     `json:"note"`
	CreatedAt   time.Time  `json:"created_at"`
	DeliveredAt *time.Time `json:"delivered_at,omitempty"`
	AckedAt     *time.Time `json:"acked_at,omitempty"`
}

// ReconciledSession pairs a registry record with live git worktree ground truth.
type ReconciledSession struct {
	Session        SessionRecord     `json:"session"`
	Worktree       *WorktreeSnapshot `json:"worktree,omitempty"`
	UnclaimedFiles []string          `json:"unclaimed_files,omitempty"`
	Conflicts      []ConflictInfo    `json:"conflicts,omitempty"`
}

// HandoffJob stores remote pull-bridge handoff records for local deduplication.
type HandoffJob struct {
	ID             string          `json:"id"`
	TenantID       string          `json:"tenant_id"`
	RoomID         string          `json:"room_id,omitempty"`
	ThreadID       string          `json:"thread_id,omitempty"`
	Target         string          `json:"target"`
	Payload        json.RawMessage `json:"payload"`
	Status         string          `json:"status"`
	Result         json.RawMessage `json:"result,omitempty"`
	LocalSessionID string          `json:"local_session_id,omitempty"`
	UpdatedAt      time.Time       `json:"updated_at"`
}
