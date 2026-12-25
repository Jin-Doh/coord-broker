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
	SessionID            string           `json:"session_id"`
	RepoRoot             string           `json:"repo_root"`
	WorktreePath         string           `json:"worktree_path"`
	Branch               string           `json:"branch"`
	Title                string           `json:"title,omitempty"`
	BaseCommitSHA        string           `json:"base_commit_sha,omitempty"`
	BehindMain           int              `json:"behind_main"`
	Status               string           `json:"status"`
	Summary              string           `json:"summary"`
	ClaimedPaths         []string         `json:"claimed_paths"`
	TouchedPaths         []string         `json:"touched_paths,omitempty"`
	ClaimedResources     []string         `json:"claimed_resources"`
	DelegatedIssues      []DelegatedIssue `json:"delegated_issues"`
	PendingExternal      *PendingExternal `json:"pending_external,omitempty"`
	RunState             string           `json:"run_state,omitempty"`
	LastActiveAt         *time.Time       `json:"last_active_at,omitempty"`
	ParentConversationID string           `json:"parent_conversation_id,omitempty"`
	HostID               string           `json:"host_id,omitempty"`
	ProjectID            string           `json:"project_id,omitempty"`
	EnvironmentID        string           `json:"environment_id,omitempty"`
	LineageID            string           `json:"lineage_id,omitempty"`
	Generation           int              `json:"generation,omitempty"`
	T0DirtyUnverified    bool             `json:"t0_dirty_unverified,omitempty"`
	UpdatedAt            time.Time        `json:"updated_at"`
	HeartbeatAt          time.Time        `json:"heartbeat_at"`
}

// ResourceLock represents an exclusive non-file shared resource lease.
type ResourceLock struct {
	Resource     string    `json:"resource"`
	RepoRoot     string    `json:"repo_root"`
	OwnerSession string    `json:"owner_session"`
	Reason       string    `json:"reason,omitempty"`
	Scope        string    `json:"scope,omitempty"` // local | global
	FencingEpoch int64     `json:"fencing_epoch,omitempty"`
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
	Waived             bool     `json:"waived,omitempty"`
	WaiverIDs          []string `json:"waiver_ids,omitempty"`
}

// PairPathWaiver grants a time-bounded, path-scoped overlap waiver between two sessions.
type PairPathWaiver struct {
	WaiverID   string     `json:"waiver_id"`
	RepoRoot   string     `json:"repo_root"`
	SessionA   string     `json:"session_a"`
	SessionB   string     `json:"session_b"`
	PathPrefix string     `json:"path_prefix"`
	Reason     string     `json:"reason,omitempty"`
	GrantedBy  string     `json:"granted_by,omitempty"`
	ExpiresAt  time.Time  `json:"expires_at"`
	RevokedAt  *time.Time `json:"revoked_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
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
	Stalled        bool              `json:"stalled,omitempty"`
	StalledReason  string            `json:"stalled_reason,omitempty"`
	IdleSeconds    int               `json:"idle_seconds,omitempty"`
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

// --- Phase 1-3 Unified OS Kernel Contracts ---

// Additional session statuses used by kernel daemon & migration.
const (
	StatusMigrating  = "migrating"
	StatusSuperseded = "superseded"
)

// SignedProof is a node_ed25519-signed execution proof bound to an exact git tree OID.
type SignedProof struct {
	ProofID         string    `json:"proof_id"`
	NodeID          string    `json:"node_id"`
	RepoRoot        string    `json:"repo_root"`
	SessionID       string    `json:"session_id"`
	InvariantID     string    `json:"invariant_id"`
	PredicateHash   string    `json:"predicate_hash"`
	TreeOID         string    `json:"tree_oid"`
	ShadowID        string    `json:"shadow_id,omitempty"`
	RunnerKind      string    `json:"runner_kind"` // go_test | sql_rls_dryrun | http_contract | regen_cmd
	CmdHash         string    `json:"cmd_hash"`
	ExitCode        int       `json:"exit_code"`
	StdoutDigest    string    `json:"stdout_digest"`
	SandboxEnforced bool      `json:"sandbox_enforced"`
	IssuedAt        time.Time `json:"issued_at"`
	ExpiresAt       time.Time `json:"expires_at"`
	Ed25519Sig      string    `json:"ed25519_sig"`
}

// ExecTicket binds a PreToolUse[coord_.*] hook invocation to a single-use MCP tool call (5s TTL).
type ExecTicket struct {
	TicketID   string     `json:"ticket_id"`
	SessionID  string     `json:"session_id"`
	ToolName   string     `json:"tool_name"`
	ArgsHash   string     `json:"args_hash"`
	ExpiresAt  time.Time  `json:"expires_at"`
	ConsumedAt *time.Time `json:"consumed_at,omitempty"`
}

// OverrideRecord audits one justified bypass of a non-constitutional invariant.
type OverrideRecord struct {
	InvariantID       string    `json:"invariant_id"`
	VerifiedSessionID string    `json:"verified_session_id"`
	FilePath          string    `json:"file_path"`
	TreeOID           string    `json:"tree_oid"`
	Reason            string    `json:"reason"`
	CreatedAt         time.Time `json:"created_at"`
}

// Invariant authority classes.
const (
	AuthorityConstitutional   = "constitutional"
	AuthorityProdImmunity     = "prod_immunity"
	AuthoritySessionEphemeral = "session_ephemeral"
)

// InvariantRecord represents a machine-checkable invariant rule in the ledger.
type InvariantRecord struct {
	ID              string          `json:"id"`
	Fingerprint     string          `json:"fingerprint"`
	RepoRoot        string          `json:"repo_root"`
	OwnerSession    string          `json:"owner_session"`
	OriginNodeID    string          `json:"origin_node_id,omitempty"`
	AuthorityClass  string          `json:"authority_class"`
	Source          string          `json:"source"`   // session_declared | qa_failure | prod_incident | repo_contract
	State           string          `json:"state"`    // shadow | active | quarantined | graduated | expired
	Tier            string          `json:"tier"`     // T0 | T1 | T2
	Severity        string          `json:"severity"` // advisory | warn | block
	Kind            string          `json:"kind"`     // ast_call_contract | sql_rls_contract | route_acl_contract | pattern_guard | exec_probe
	TargetGlobs     []string        `json:"target_globs"`
	ExcludeGlobs    []string        `json:"exclude_globs"`
	PrefilterTokens []string        `json:"prefilter_tokens"`
	Spec            json.RawMessage `json:"spec"`
	PredicateHash   string          `json:"predicate_hash"`
	Witness         json.RawMessage `json:"witness"`
	IncidentRef     string          `json:"incident_ref,omitempty"`
	GraduatedRef    string          `json:"graduated_ref,omitempty"`
	TrueHits        int             `json:"true_hits"`
	OverrideHits    int             `json:"override_hits"`
	ExpiresAt       time.Time       `json:"expires_at"`
	CreatedAt       time.Time       `json:"created_at"`
	UpdatedAt       time.Time       `json:"updated_at"`
}

// InvariantSubject indexes semantic subjects for O(1) disjoint-file assumption clash checks.
type InvariantSubject struct {
	InvariantID string `json:"invariant_id"`
	RepoRoot    string `json:"repo_root"`
	SubjectKey  string `json:"subject_key"`
	Polarity    string `json:"polarity"` // require | forbid
	ValueKey    string `json:"value_key"`
}

// InvariantAlert represents an async T1/T2 violation queued for immediate PreInvocation delivery.
type InvariantAlert struct {
	ID          string          `json:"id"`
	RepoRoot    string          `json:"repo_root"`
	SessionID   string          `json:"session_id"`
	InvariantID string          `json:"invariant_id"`
	ShadowID    string          `json:"shadow_id,omitempty"`
	Severity    string          `json:"severity"`
	FilePath    string          `json:"file_path,omitempty"`
	Detail      json.RawMessage `json:"detail"`
	DeliveredAt *time.Time      `json:"delivered_at,omitempty"`
	ResolvedAt  *time.Time      `json:"resolved_at,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
}

// PolicyGateRequest carries a fully unwrapped Tier-3 action to the Constitutional Gate.
type PolicyGateRequest struct {
	RequestID          string   `json:"request_id"`
	SessionID          string   `json:"session_id"`
	Cwd                string   `json:"cwd"`
	CanonicalASTHash   string   `json:"canonical_ast_hash"`
	RawCommand         string   `json:"raw_command"`
	RiskTier           int      `json:"risk_tier"`
	Locality           string   `json:"locality"`
	IrreversibleOps    []string `json:"irreversible_ops"`
	SuggestedPreflight string   `json:"suggested_preflight,omitempty"`
}

// SignedPolicyVerdict is an operator_ed25519-signed single-use execution verdict.
type SignedPolicyVerdict struct {
	RequestID        string    `json:"request_id"`
	SessionID        string    `json:"session_id"`
	Cwd              string    `json:"cwd"`
	CanonicalASTHash string    `json:"canonical_ast_hash"`
	Nonce            string    `json:"nonce"`
	Decision         string    `json:"decision"` // allow_once | deny | require_human_approval
	ApprovedBy       string    `json:"approved_by"`
	Reason           string    `json:"reason,omitempty"`
	PolicyEpoch      int64     `json:"policy_epoch"`
	KillEpoch        int64     `json:"kill_epoch"`
	IssuedAt         time.Time `json:"issued_at"`
	ExpiresAt        time.Time `json:"expires_at"`
	Ed25519Sig       string    `json:"ed25519_sig"`
}

// SignedDelegationLease is a time-bounded operator mandate for overnight Ship Train L3 promotion.
type SignedDelegationLease struct {
	LeaseID     string    `json:"lease_id"`
	RepoUID     string    `json:"repo_uid"`
	Services    []string  `json:"services"`
	PolicyEpoch int64     `json:"policy_epoch"`
	KillEpoch   int64     `json:"kill_epoch"`
	MaxRollouts int       `json:"max_rollouts"`
	MaxDiffLOC  int       `json:"max_diff_loc"`
	IssuedAt    time.Time `json:"issued_at"`
	ExpiresAt   time.Time `json:"expires_at"`
	Ed25519Sig  string    `json:"ed25519_sig"`
}

// ScopedShipTicket is a single-use CAS ticket issued right before PUT /merge and PromoteProd.
type ScopedShipTicket struct {
	TicketID            string    `json:"ticket_id"`
	TrainID             string    `json:"train_id"`
	RepoUID             string    `json:"repo_uid"`
	ExpectedBaseMainSHA string    `json:"expected_base_main_sha"`
	FinalTreeOID        string    `json:"final_tree_oid"`
	ImageDigest         string    `json:"image_digest"`
	Epoch               int64     `json:"epoch"`
	RolloutSeq          int       `json:"rollout_seq"`
	Nonce               string    `json:"nonce"`
	ExpiresAt           time.Time `json:"expires_at"`
	Ed25519Sig          string    `json:"ed25519_sig"`
}

// KillSwitch levels.
const (
	KillLevelNone            = 0
	KillLevelFreezeAutonomy  = 1
	KillLevelFreezeMutations = 2
	KillLevelHardStop        = 3
)

// KillSwitchState represents the global kill switch and permanent SAFE_HALT latch.
type KillSwitchState struct {
	Level     int       `json:"level"`
	KillEpoch int64     `json:"kill_epoch"`
	SafeHalt  bool      `json:"safe_halt"`
	Reason    string    `json:"reason,omitempty"`
	UpdatedBy string    `json:"updated_by,omitempty"`
	UpdatedAt time.Time `json:"updated_at"`
}

// DecisionCard represents one human-on-the-loop item in the Control Room Decision Queue.
type DecisionCard struct {
	DecisionID   string          `json:"decision_id"`
	Kind         string          `json:"kind"` // L3_MUTATION_APPROVAL | CONSTITUTION_AMENDMENT | ESCALATED_CONFLICT_OR_BISECT | BUDGET_OR_LOOP_BREACH
	Tier         string          `json:"tier"` // L2 | L3
	RepoUID      string          `json:"repo_uid"`
	SessionID    string          `json:"session_id,omitempty"`
	JobID        string          `json:"job_id,omitempty"`
	HeadSHA      string          `json:"head_sha,omitempty"`
	DiffTreeHash string          `json:"diff_tree_hash,omitempty"`
	Title        string          `json:"title"`
	Evidence     json.RawMessage `json:"evidence"`
	Status       string          `json:"status"` // pending | approved | rejected | downgraded | expired
	Note         string          `json:"note,omitempty"`
	HitCount     int             `json:"hit_count,omitempty"`
	CreatedAt    time.Time       `json:"created_at"`
	UpdatedAt    *time.Time      `json:"updated_at,omitempty"`
	ExpiresAt    *time.Time      `json:"expires_at,omitempty"`
	ResolvedAt   *time.Time      `json:"resolved_at,omitempty"`
}

// AutonomyBudget tracks atomic per-repo/global autonomy consumption.
type AutonomyBudget struct {
	Scope            string    `json:"scope"`
	AutoPRsHour      int       `json:"auto_prs_hour"`
	MaxAutoPRsHour   int       `json:"max_auto_prs_hour"`
	AutoDeploysL1Day int       `json:"auto_deploys_l1_day"`
	AutoDeploysL2Day int       `json:"auto_deploys_l2_day"`
	TokensUsedDay    int64     `json:"tokens_used_day"`
	MaxTokensDay     int64     `json:"max_tokens_day"`
	ActiveHealers    int       `json:"active_healers"`
	MaxActiveHealers int       `json:"max_active_healers"`
	WindowResetAt    time.Time `json:"window_reset_at"`
}

// SleepTicket tracks a zero-token reactive wakeup or rescue respawn ticket (Axis 2).
type SleepTicket struct {
	TicketID           string          `json:"ticket_id"`
	SessionID          string          `json:"session_id"`
	RepoRoot           string          `json:"repo_root"`
	State              string          `json:"state"`          // ARMED | TRIGGERED | DISPATCHING | WOKEN | RESPAWNED | CANCELED | EXPIRED | DEAD_LETTER
	PredicateMode      string          `json:"predicate_mode"` // ANY | ALL
	Predicate          json.RawMessage `json:"predicate"`
	ResumePrompt       string          `json:"resume_prompt,omitempty"`
	AllowBatonRespawn  bool            `json:"allow_baton_respawn"`
	IdempotencyKey     string          `json:"idempotency_key"`
	FenceEpoch         int64           `json:"fence_epoch"`
	WaitAttached       bool            `json:"wait_attached"`
	WaitPID            int             `json:"wait_pid,omitempty"`
	TriggerPayload     json.RawMessage `json:"trigger_payload,omitempty"`
	WakeMode           string          `json:"wake_mode,omitempty"` // uds_ticket | baton_respawn
	SuccessorSessionID string          `json:"successor_session_id,omitempty"`
	AttemptCount       int             `json:"attempt_count"`
	MaxAttempts        int             `json:"max_attempts"`
	ExpiresAt          time.Time       `json:"expires_at"`
	CreatedAt          time.Time       `json:"created_at"`
	UpdatedAt          time.Time       `json:"updated_at"`
	DispatchedAt       *time.Time      `json:"dispatched_at,omitempty"`
}

// ToolEvent is emitted once by PostToolUse[.*] to coord-brokerd EventBus (Axis 2 + Axis 5).
type ToolEvent struct {
	SessionID        string   `json:"session_id"`
	Seq              int64    `json:"seq"`
	TimestampMS      int64    `json:"ts_ms"`
	ToolName         string   `json:"tool"`
	TargetHash       string   `json:"target_hash,omitempty"`
	ArgSigHash       string   `json:"arg_sig_hash,omitempty"`
	CmdCanonicalHash string   `json:"cmd_canonical_hash,omitempty"`
	ErrSigHash       string   `json:"err_sig_hash,omitempty"`
	IsError          bool     `json:"is_error"`
	ExitCode         int      `json:"exit_code,omitempty"`
	RiskTier         int      `json:"risk_tier"`
	PreCkptID        string   `json:"pre_ckpt_id,omitempty"`
	WorktreeStatHash string   `json:"worktree_stat_hash,omitempty"`
	StepCount        int      `json:"step_count,omitempty"`
	TouchedFiles     []string `json:"touched_files,omitempty"`
	ErrorSummary     string   `json:"error_summary,omitempty"`
}

// SessionInjection unifies overseer notes, loop nudges, and urgent rollback post-mortems.
type SessionInjection struct {
	ID          string     `json:"id"`
	SessionID   string     `json:"session_id"`
	Source      string     `json:"source"`   // overseer | doom_loop | post_mortem | immunity | kill_switch
	Priority    string     `json:"priority"` // normal | urgent
	Body        string     `json:"body"`
	CreatedAt   time.Time  `json:"created_at"`
	DeliveredAt *time.Time `json:"delivered_at,omitempty"`
	AckedAt     *time.Time `json:"acked_at,omitempty"`
}

// DoomLoopSignal notifies Axis 5 and Overseer when Axis 2 detects thrashing/context-rot.
type DoomLoopSignal struct {
	EventID         string `json:"event_id"`
	SessionID       string `json:"session_id"`
	Severity        string `json:"severity"`  // warn | hard_loop | migrate_required
	LoopKind        string `json:"loop_kind"` // error_repeat | edit_oscillation | entropy_thrash | context_rot
	SignatureHash   string `json:"signature_hash"`
	RecommendAction string `json:"recommend_action"` // nudge | deny_sig | rewind_last_green | checkpoint_and_migrate
}

// CheckpointRecord tracks a local CoW/shadow-tree snapshot (local_worktree_and_local_sqlite_only).
type CheckpointRecord struct {
	CkptID         string          `json:"ckpt_id"`
	SessionID      string          `json:"session_id"`
	RepoRoot       string          `json:"repo_root"`
	WorktreePath   string          `json:"worktree_path"`
	ParentCkptID   string          `json:"parent_ckpt_id,omitempty"`
	Kind           string          `json:"kind"` // delta | shadow_tree | pre_takeover | failed_quarantine
	TriggerTool    string          `json:"trigger_tool"`
	TriggerCmdHash string          `json:"trigger_cmd_hash,omitempty"`
	GitHeadSHA     string          `json:"git_head_sha,omitempty"`
	GitBranch      string          `json:"git_branch,omitempty"`
	ShadowTreeSHA  string          `json:"shadow_tree_sha,omitempty"`
	StagedTreeSHA  string          `json:"staged_tree_sha,omitempty"`
	CoWDir         string          `json:"cow_dir,omitempty"`
	DBBackups      json.RawMessage `json:"db_backups,omitempty"`
	HealthState    string          `json:"health_state"` // unknown | green | red | rolled_back
	HealthProbeCmd string          `json:"health_probe_cmd,omitempty"`
	RollbackScope  string          `json:"rollback_scope"` // local_worktree_and_local_sqlite_only
	Pinned         bool            `json:"pinned"`
	BytesEstimated int64           `json:"bytes_estimated"`
	CreatedAt      time.Time       `json:"created_at"`
	ExpiresAt      time.Time       `json:"expires_at"`
}

// MigrationStatePacket transfers verified state from a stuck/rotted session to a clean successor.
type MigrationStatePacket struct {
	SessionID          string   `json:"session_id"`
	LastGreenCkptID    string   `json:"last_green_ckpt_id,omitempty"`
	QuarantinedCkptID  string   `json:"quarantined_ckpt_id,omitempty"`
	ShadowTreeSHA      string   `json:"shadow_tree_sha,omitempty"`
	PreserveDiffPath   string   `json:"preserve_diff_path,omitempty"`
	BannedErrorSigs    []string `json:"banned_error_sigs,omitempty"`
	PostMortemMarkdown string   `json:"post_mortem_markdown"`
}

// ShipItem represents one branch/MR submitted to the Autonomous Ship Train (Axis 3).
type ShipItem struct {
	ItemID        string          `json:"item_id"`
	RepoRoot      string          `json:"repo_root"`
	SessionID     string          `json:"session_id"`
	Branch        string          `json:"branch"`
	PinnedSHA     string          `json:"pinned_sha"`
	BaseSHA       string          `json:"base_sha,omitempty"`
	MRIID         int64           `json:"mr_iid,omitempty"`
	State         string          `json:"state"`
	Priority      string          `json:"priority"` // normal | hotfix | migration_barrier | aged_high
	MigrationSpec json.RawMessage `json:"migration_spec,omitempty"`
	RegenHookIDs  []string        `json:"regen_hook_ids,omitempty"`
	DeployTargets []string        `json:"deploy_targets,omitempty"`
	LiveProofSpec json.RawMessage `json:"live_proof_spec,omitempty"`
	TouchedFiles  []string        `json:"touched_files,omitempty"`
	TrainID       string          `json:"train_id,omitempty"`
	EjectionCount int             `json:"ejection_count"`
	FaultTicket   json.RawMessage `json:"fault_ticket,omitempty"`
	EnqueuedAt    time.Time       `json:"enqueued_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
}

// ShipDep defines a DAG dependency edge between ship items.
type ShipDep struct {
	ItemID          string `json:"item_id"`
	DependsOnItemID string `json:"depends_on_item_id"`
	DepKind         string `json:"dep_kind"` // explicit | migration_seq | semantic_hotspot
}

// ShipTrain tracks one batched speculative integration/build/canary/promote train.
type ShipTrain struct {
	TrainID        string          `json:"train_id"`
	RepoRoot       string          `json:"repo_root"`
	Epoch          int64           `json:"epoch"`
	BaseMainSHA    string          `json:"base_main_sha"`
	TrainBranch    string          `json:"train_branch"`
	TrainHeadSHA   string          `json:"train_head_sha,omitempty"`
	FinalTreeOID   string          `json:"final_tree_oid,omitempty"`
	TrainMRIID     int64           `json:"train_mr_iid,omitempty"`
	PipelineID     int64           `json:"pipeline_id,omitempty"`
	ImageDigest    string          `json:"image_digest,omitempty"`
	State          string          `json:"state"`
	MemberOrder    json.RawMessage `json:"member_order"`
	BisectState    json.RawMessage `json:"bisect_state,omitempty"`
	LeaseOwner     string          `json:"lease_owner,omitempty"`
	LeaseExpiresAt *time.Time      `json:"lease_expires_at,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

// ShipEvent is an idempotent outbox event emitted by Axis 3 to Axis 2 / Control Room.
type ShipEvent struct {
	Seq          int64           `json:"seq"`
	RepoRoot     string          `json:"repo_root"`
	TrainID      string          `json:"train_id,omitempty"`
	ItemID       string          `json:"item_id,omitempty"`
	SessionID    string          `json:"session_id,omitempty"`
	EventType    string          `json:"event_type"`
	Payload      json.RawMessage `json:"payload"`
	CreatedAt    time.Time       `json:"created_at"`
	DispatchedAt *time.Time      `json:"dispatched_at,omitempty"`
}

// FailureClass separates infra transients from reproducible code regressions.
type FailureClass string

const (
	FailureInfraTransient FailureClass = "INFRA_TRANSIENT"
	FailureCodeRegression FailureClass = "CODE_REGRESSION"
	FailureFlaky          FailureClass = "FLAKY_NON_REPRO"
)

// FaultTicket reports an isolated culprit ejection from a Ship Train.
type FaultTicket struct {
	TicketID          string            `json:"ticket_id"`
	TrainID           string            `json:"train_id"`
	ItemID            string            `json:"item_id"`
	SessionID         string            `json:"session_id"`
	FaultClass        string            `json:"fault_class"`
	BaseMainSHA       string            `json:"base_main_sha"`
	CulpritSHA        string            `json:"culprit_sha,omitempty"`
	InteractingItems  []string          `json:"interacting_items,omitempty"`
	FailSignature     string            `json:"fail_signature,omitempty"`
	TraceTail         []string          `json:"trace_tail,omitempty"`
	MetricsDelta      map[string]string `json:"canary_metrics_delta,omitempty"`
	RecommendedAction string            `json:"recommended_action"`
}

// SymbolLease tracks an AST symbol-level MVCC reservation (Axis 1).
type SymbolLease struct {
	RepoRoot  string    `json:"repo_root"`
	RelPath   string    `json:"rel_path"`
	SymbolID  string    `json:"symbol_id"`
	SessionID string    `json:"session_id"`
	Intent    string    `json:"intent"` // ADD_NEW | MODIFY_BODY | MODIFY_SIG | DELETE
	SigHash   string    `json:"sig_hash"`
	State     string    `json:"state"` // tentative | committed
	ExpiresAt time.Time `json:"expires_at"`
}

// SequenceLease tracks an allocated SQL migration sequence number (Axis 1).
type SequenceLease struct {
	RepoRoot  string    `json:"repo_root"`
	Namespace string    `json:"namespace"`
	SeqNum    int       `json:"seq_num"`
	SessionID string    `json:"session_id"`
	Slug      string    `json:"slug"`
	RelPath   string    `json:"rel_path"`
	State     string    `json:"state"` // reserved | materialized | merged
	ExpiresAt time.Time `json:"expires_at"`
}

// ShadowTreeSnapshot describes one folded N-way speculative integration tree (Axis 1).
type ShadowTreeSnapshot struct {
	RepoRoot            string            `json:"repo_root"`
	ShadowID            string            `json:"shadow_id"`
	ShadowObjDir        string            `json:"shadow_obj_dir"`
	RealObjDir          string            `json:"real_obj_dir"`
	BaseOID             string            `json:"base_oid"`
	FoldedTreeOID       string            `json:"folded_tree_oid"`
	ParticipantTreeOIDs map[string]string `json:"participant_tree_oids"`
	Included            []string          `json:"included"`
	Quarantined         []string          `json:"quarantined,omitempty"`
	ChangedPaths        []string          `json:"changed_paths,omitempty"`
}

// ASTMergeInput carries 3-blob state into On-Demand ResolveASTMerge (Axis 1 <-> Axis 3).
type ASTMergeInput struct {
	RelPath       string   `json:"rel_path"`
	Language      string   `json:"language"` // go | ts
	BaseOID       string   `json:"base_oid"`
	OursOID       string   `json:"ours_oid"`
	TheirsOID     string   `json:"theirs_oid"`
	BaseContent   []byte   `json:"-"`
	OursContent   []byte   `json:"-"`
	TheirsContent []byte   `json:"-"`
	HubFuncs      []string `json:"hub_funcs,omitempty"`
}

// ASTMergeResult returns a verified deterministic AST merge or a semantic conflict error code.
type ASTMergeResult struct {
	MergedContent []byte `json:"-"`
	RecipeHash    string `json:"recipe_hash"`
	Merged        bool   `json:"merged"`
	ConflictCode  string `json:"conflict_code,omitempty"` // CONFLICT_SEMANTIC_ORDER | CONFLICT_NON_ADDITIVE
	Detail        string `json:"detail,omitempty"`
}

// HealingJob tracks a closed-loop autonomous self-healing lifecycle (Axis 6).
type HealingJob struct {
	JobID           string          `json:"job_id"`
	IncidentID      string          `json:"incident_id"`
	Fingerprint     string          `json:"fingerprint"`
	RepoUID         string          `json:"repo_uid"`
	Service         string          `json:"service"`
	Tier            string          `json:"tier"` // L0 | L1 | L2 | L3
	State           string          `json:"state"`
	OwnerNode       string          `json:"owner_node,omitempty"`
	FenceToken      int64           `json:"fence_token"`
	WorkerSessionID string          `json:"worker_session_id,omitempty"`
	QASessionID     string          `json:"qa_session_id,omitempty"`
	HeadSHA         string          `json:"head_sha,omitempty"`
	DiffTreeHash    string          `json:"diff_tree_hash,omitempty"`
	QAVerdict       json.RawMessage `json:"qa_verdict,omitempty"`
	RetryCount      int             `json:"retry_count"`
	SpawnDepth      int             `json:"spawn_depth"`
	CreatedAt       time.Time       `json:"created_at"`
	UpdatedAt       time.Time       `json:"updated_at"`
}

// RemoteIncidentSignal conveys a redacted production/staging failure to Axis 4 & Axis 6.
type RemoteIncidentSignal struct {
	IncidentID      string          `json:"incident_id"`
	RepoSlug        string          `json:"repo_slug"`
	RepoUID         string          `json:"repo_uid,omitempty"`
	Service         string          `json:"service,omitempty"`
	Environment     string          `json:"environment"` // prod | staging | qa
	ErrorClass      string          `json:"error_class"`
	FailingEndpoint string          `json:"failing_endpoint,omitempty"`
	FailingTable    string          `json:"failing_table,omitempty"`
	CandidateRule   json.RawMessage `json:"candidate_rule,omitempty"`
	EvidenceHash    string          `json:"evidence_hash"`
	OccurredAt      time.Time       `json:"occurred_at"`
}

// MeshLease represents a Class A linearizable lease with monotonic fence token (Axis 6).
type MeshLease struct {
	LeaseKey     string    `json:"lease_key"`
	OwnerNode    string    `json:"owner_node"`
	OwnerSession string    `json:"owner_session"`
	FenceToken   int64     `json:"fence_token"`
	PolicyEpoch  int64     `json:"policy_epoch"`
	TTLMS        int64     `json:"ttl_ms"`
	IssuedAtUTC  time.Time `json:"issued_at_utc"`
}

// SyncEvent represents an append-only Class B eventual sync delta across Tailnet nodes.
type SyncEvent struct {
	Seq        int64           `json:"seq"`
	OriginNode string          `json:"origin_node"`
	Entity     string          `json:"entity"`
	PK         string          `json:"pk"`
	HLCTS      int64           `json:"hlc_ts"`
	Op         string          `json:"op"` // upsert | delete
	Payload    json.RawMessage `json:"payload"`
	Sig        string          `json:"sig,omitempty"`
}

// HookDenialRecord records a single redacted hook denial event for friction telemetry.
type HookDenialRecord struct {
	ID        int64     `json:"id,omitempty"`
	SessionID string    `json:"session_id"`
	RepoRoot  string    `json:"repo_root,omitempty"`
	HookEvent string    `json:"hook_event"`
	Rule      string    `json:"rule"`
	Target    string    `json:"target,omitempty"`
	Reason    string    `json:"reason,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// FrictionRuleStat aggregates hook denial counts for a single (hook_event, rule) pair.
type FrictionRuleStat struct {
	HookEvent string `json:"hook_event"`
	Rule      string `json:"rule"`
	Count     int    `json:"count"`
}

// FrictionSummary aggregates hook denial telemetry over a lookback window.
type FrictionSummary struct {
	Since    time.Time          `json:"since"`
	RepoRoot string             `json:"repo_root,omitempty"`
	Total    int                `json:"total"`
	ByRule   []FrictionRuleStat `json:"by_rule"`
	Recent   []HookDenialRecord `json:"recent"`
}
