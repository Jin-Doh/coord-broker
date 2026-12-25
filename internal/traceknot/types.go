package traceknot

import "time"

// Assurance levels matching Traceknot verification-request/v1.
const (
	AssuranceLocal   = "local"
	AssuranceRelease = "release"
)

// Goal lifecycle states.
const (
	GoalStateLocked     = "locked"
	GoalStateUnlocked   = "unlocked"
	GoalStateSuperseded = "superseded"
)

// Product risk classifications.
const (
	RiskR0 = "R0"
	RiskR1 = "R1"
	RiskR2 = "R2"
	RiskR3 = "R3"
)

// Minimum independence levels in ascending order of trust.
const (
	IndSelfCheck          = "self-check"
	IndSeparateContext    = "separate-verification-context"
	IndIndependentProduce = "independent-producer"
	IndExternalApproval   = "external-approval"
)

// Producer kinds matching Traceknot verification-evidence/v1.
const (
	ProducerSelf          = "self"
	ProducerHarness       = "harness-managed"
	ProducerDeterministic = "deterministic-verifier"
	ProducerCI            = "ci"
	ProducerHuman         = "human"
	ProducerExternal      = "external-system"
)

// Execution kinds matching Traceknot verification-evidence/v1.
const (
	ExecKindCommand    = "command"
	ExecKindBrowser    = "browser"
	ExecKindReview     = "review"
	ExecKindExperiment = "experiment"
	ExecKindApproval   = "approval"
)

// Execution exit statuses matching Traceknot verification-evidence/v1.
const (
	ExitPassed    = "passed"
	ExitFailed    = "failed"
	ExitBlocked   = "blocked"
	ExitCancelled = "cancelled"
	ExitTimedOut  = "timed-out"
)

// Canonical Traceknot verdicts (precedence: FAIL -> BLOCKED -> INCOMPLETE -> PASS_WITH_ACCEPTED_RISK -> PASS).
const (
	VerdictPass                 = "PASS"
	VerdictPassWithAcceptedRisk = "PASS_WITH_ACCEPTED_RISK"
	VerdictFail                 = "FAIL"
	VerdictBlocked              = "BLOCKED"
	VerdictIncomplete           = "INCOMPLETE"
)

// Built-in automatic final audit basis and obligation identifiers.
const (
	BasisIDAutoFinalAudit    = "B-AUTO-FINAL-AUDIT"
	OblIDAutoHardcodingAudit = "OBL-AUTO-HARDCODING-AUDIT"
	OblIDAutoAdversarialZTQA = "OBL-AUTO-ADVERSARIAL-ZT-QA"
)

// Evaluation statuses matching evidence-evaluation/v1.
const (
	EvalAccepted = "ACCEPTED"
	EvalRejected = "REJECTED"
)

// Canonical rejection reasons matching evidence-evaluation/v1.
const (
	RejectSnapshotMismatch          = "SNAPSHOT_MISMATCH"
	RejectStaleEvidence             = "STALE_EVIDENCE"
	RejectMissingArtifact           = "MISSING_ARTIFACT"
	RejectInsufficientScope         = "INSUFFICIENT_SCOPE"
	RejectUntrustedProducer         = "UNTRUSTED_PRODUCER"
	RejectIndependenceNotMet        = "INDEPENDENCE_NOT_MET"
	RejectExpectedResultNotDemonstr = "EXPECTED_RESULT_NOT_DEMONSTRATED"
	RejectIntegrityFailure          = "INTEGRITY_FAILURE"
)

// Defect statuses matching defect/v1.
const (
	DefectNew          = "NEW"
	DefectTriaged      = "TRIAGED"
	DefectInProgress   = "IN_PROGRESS"
	DefectFixed        = "FIXED"
	DefectConfirmed    = "CONFIRMED"
	DefectClosed       = "CLOSED"
	DefectRejected     = "REJECTED"
	DefectDeferred     = "DEFERRED"
	DefectAcceptedRisk = "ACCEPTED_RISK"
	DefectReopened     = "REOPENED"
)

// BasisItem represents one stable requirement/acceptance criterion in the frozen test basis.
type BasisItem struct {
	ID     string `json:"id"`
	Kind   string `json:"kind"`   // request | requirement | acceptance-criterion | defect | contract | invariant | policy
	Origin string `json:"origin"` // explicit | derived
	Text   string `json:"text"`
	Source string `json:"source,omitempty"`
}

// Obligation declares one mandatory or optional verification requirement bound to the test basis.
type Obligation struct {
	ID                string   `json:"id"`
	BasisIDs          []string `json:"basis_ids"`
	Summary           string   `json:"summary"`
	ExpectedResult    string   `json:"expected_result"`
	RiskLevel         string   `json:"risk_level"`                   // R0 | R1 | R2 | R3
	Mandatory         bool     `json:"mandatory"`                    // default true when locked
	ExecKind          string   `json:"exec_kind"`                    // command | browser | review | experiment | approval
	MinIndependence   string   `json:"min_independence"`             // self-check | separate-verification-context | independent-producer | external-approval
	Executable        string   `json:"executable,omitempty"`         // required when exec_kind == command
	Argv              []string `json:"argv,omitempty"`               // arguments passed directly to executable
	Workdir           string   `json:"workdir,omitempty"`            // optional repo-relative working dir
	TimeoutSeconds    int      `json:"timeout_seconds,omitempty"`    // default 120s
	RequiredArtifacts []string `json:"required_artifacts,omitempty"` // optional repo/abs artifacts that must exist
	ScopePaths        []string `json:"scope_paths,omitempty"`        // optional repo-relative path prefixes for diff-aware carry-forward
	RequireCleanWT    bool     `json:"require_clean_wt,omitempty"`
}

// GoalContract is the immutable, monotonically ratcheted session goal persisted in SQLite.
type GoalContract struct {
	GoalID         string       `json:"goal_id"`
	SessionID      string       `json:"session_id"`
	RepoRoot       string       `json:"repo_root"`
	WorktreePath   string       `json:"worktree_path,omitempty"`
	Branch         string       `json:"branch"`
	Summary        string       `json:"summary"`
	Assurance      string       `json:"assurance"` // local | release
	AutoFinalAudit bool         `json:"auto_final_audit,omitempty"`
	State          string       `json:"state"` // locked | unlocked | superseded
	ContractHash   string       `json:"contract_hash"`
	Basis          []BasisItem  `json:"basis"`
	Obligations    []Obligation `json:"obligations"`
	LastVerdict    string       `json:"last_verdict"`
	LastSnapshotID string       `json:"last_snapshot_id,omitempty"`
	LastHeadSHA    string       `json:"last_head_sha,omitempty"`
	LastRunID      string       `json:"last_run_id,omitempty"`
	LastVerifiedAt *time.Time   `json:"last_verified_at,omitempty"`
	UnlockedBy     string       `json:"unlocked_by,omitempty"`
	UnlockReason   string       `json:"unlock_reason,omitempty"`
	CreatedAt      time.Time    `json:"created_at"`
	UpdatedAt      time.Time    `json:"updated_at"`
}

// SnapshotState captures the exact git snapshot identity used to bind verification evidence.
type SnapshotState struct {
	WorktreePath string   `json:"worktree_path"`
	RepoRoot     string   `json:"repo_root"`
	Branch       string   `json:"branch"`
	HeadSHA      string   `json:"head_sha"`
	Clean        bool     `json:"clean"`
	DirtyFiles   []string `json:"dirty_files,omitempty"`
	SnapshotID   string   `json:"snapshot_id"`
}

// Observation records directly inspectable execution facts (Layer 1).
type Observation struct {
	ObservationID    string    `json:"observation_id"`
	ObligationID     string    `json:"obligation_id"`
	SnapshotID       string    `json:"snapshot_id"`
	ProducerKind     string    `json:"producer_kind"`
	ProducerIdentity string    `json:"producer_identity"`
	Independence     string    `json:"independence"`
	ExecKind         string    `json:"exec_kind"`
	ExecIdentity     string    `json:"exec_identity"`
	ExitStatus       string    `json:"exit_status"`
	ExitCode         int       `json:"exit_code"`
	OutputExcerpt    string    `json:"output_excerpt,omitempty"`
	Artifacts        []string  `json:"artifacts,omitempty"`
	ContentHash      string    `json:"content_hash"`
	StartedAt        time.Time `json:"started_at"`
	FinishedAt       time.Time `json:"finished_at"`
}

// EvaluationChecks mirrors the 9 mandatory boolean checks from evidence-evaluation/v1.
type EvaluationChecks struct {
	SnapshotBound                 bool `json:"snapshot_bound"`
	Fresh                         bool `json:"fresh"`
	ScopeComplete                 bool `json:"scope_complete"`
	ProducerAllowed               bool `json:"producer_allowed"`
	IndependenceSatisfied         bool `json:"independence_satisfied"`
	ExpectedResultDemonstrated    bool `json:"expected_result_demonstrated"`
	ExpectedResultViolated        bool `json:"expected_result_violated"`
	IntegrityVerified             bool `json:"integrity_verified"`
	ArtifactRequirementsSatisfied bool `json:"artifact_requirements_satisfied"`
}

// EvidenceEvaluation records the rule-based decision for one claim/observation (Layer 3).
type EvidenceEvaluation struct {
	EvaluationID     string           `json:"evaluation_id"`
	ObligationID     string           `json:"obligation_id"`
	ObservationID    string           `json:"observation_id"`
	SnapshotID       string           `json:"snapshot_id"`
	Status           string           `json:"status"` // ACCEPTED | REJECTED
	Checks           EvaluationChecks `json:"checks"`
	RejectionReasons []string         `json:"rejection_reasons,omitempty"`
	EvaluatedAt      time.Time        `json:"evaluated_at"`
}

// ObligationOutcome records the terminal result for one obligation (Layer 4).
type ObligationOutcome struct {
	ObligationID string   `json:"obligation_id"`
	BasisIDs     []string `json:"basis_ids"`
	Mandatory    bool     `json:"mandatory"`
	Outcome      string   `json:"outcome"` // PASS | FAIL | BLOCKED | INCOMPLETE
	EvidenceID   string   `json:"evidence_id,omitempty"`
	Summary      string   `json:"summary"`
	Reasons      []string `json:"reasons,omitempty"`
}

// DefectRecord mirrors Traceknot defect/v1.
type DefectRecord struct {
	DefectID     string    `json:"defect_id"`
	GoalID       string    `json:"goal_id"`
	SnapshotID   string    `json:"snapshot_id"`
	Summary      string    `json:"summary"`
	BasisIDs     []string  `json:"basis_ids"`
	ObligationID string    `json:"obligation_id,omitempty"`
	EvidenceID   string    `json:"evidence_id,omitempty"`
	Expected     string    `json:"expected"`
	Actual       string    `json:"actual"`
	Severity     string    `json:"severity"` // S1..S4
	Priority     string    `json:"priority"` // P0..P3
	Status       string    `json:"status"`   // NEW | TRIAGED | IN_PROGRESS | FIXED | CONFIRMED | CLOSED | REJECTED | DEFERRED | ACCEPTED_RISK | REOPENED
	Owner        string    `json:"owner"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// RiskAcceptance records an explicit, unexpired operator risk acceptance.
type RiskAcceptance struct {
	AcceptanceID string    `json:"acceptance_id"`
	GoalID       string    `json:"goal_id"`
	TargetID     string    `json:"target_id"` // defect_id or residual risk key
	ApprovedBy   string    `json:"approved_by"`
	Reason       string    `json:"reason"`
	Mitigation   string    `json:"mitigation"`
	ExpiresAt    time.Time `json:"expires_at"`
	CreatedAt    time.Time `json:"created_at"`
}

// ExternalEvidence records externally produced verification evidence (CI, browser, independent reviewer, human approval).
type ExternalEvidence struct {
	EvidenceID       string    `json:"evidence_id"`
	GoalID           string    `json:"goal_id"`
	ObligationID     string    `json:"obligation_id"`
	SnapshotID       string    `json:"snapshot_id"`
	ProducerKind     string    `json:"producer_kind"`
	ProducerIdentity string    `json:"producer_identity"`
	Independence     string    `json:"independence"`
	ExecKind         string    `json:"exec_kind"`
	ExecIdentity     string    `json:"exec_identity"`
	ExitStatus       string    `json:"exit_status"`
	Verdict          string    `json:"verdict"` // PASS | FAIL | BLOCKED | INCOMPLETE
	Summary          string    `json:"summary"`
	Artifacts        []string  `json:"artifacts,omitempty"`
	ContentHash      string    `json:"content_hash"`
	ObservedAt       time.Time `json:"observed_at"`
}

// ObligationSummary aggregates mandatory obligation counts.
type ObligationSummary struct {
	Mandatory  int `json:"mandatory"`
	Passed     int `json:"passed"`
	Failed     int `json:"failed"`
	Blocked    int `json:"blocked"`
	Incomplete int `json:"incomplete"`
}

// VerificationRun is the persisted proof-carrying verification result bound to a GoalContract and SnapshotState.
type VerificationRun struct {
	RunID                string               `json:"run_id"`
	GoalID               string               `json:"goal_id"`
	SessionID            string               `json:"session_id"`
	ContractHash         string               `json:"contract_hash"`
	SnapshotID           string               `json:"snapshot_id"`
	HeadSHA              string               `json:"head_sha"`
	VerifiedWorktreePath string               `json:"verified_worktree_path,omitempty"`
	VerifiedBranch       string               `json:"verified_branch,omitempty"`
	WorktreeClean        bool                 `json:"worktree_clean"`
	Assurance            string               `json:"assurance"`
	QAVerdict            string               `json:"qa_verdict"`
	ReleaseReady         bool                 `json:"release_ready"`
	Summary              ObligationSummary    `json:"obligation_summary"`
	Observations         []Observation        `json:"observations"`
	Evaluations          []EvidenceEvaluation `json:"evaluations"`
	Outcomes             []ObligationOutcome  `json:"outcomes"`
	OpenDefectIDs        []string             `json:"open_defect_ids,omitempty"`
	AcceptedRiskIDs      []string             `json:"accepted_risk_ids,omitempty"`
	Rationale            string               `json:"rationale"`
	CreatedAt            time.Time            `json:"created_at"`
}

// DeliveryGateOptions configures delivery gate evaluation across PreToolUse, Stop, PreInvocation, and UI inspection.
type DeliveryGateOptions struct {
	SessionID         string
	WorktreePath      string
	SourceBranch      string
	ExpectedSHA       string
	AllowCrossSession bool
}

// ApproveObligationRequest captures a CAS-bound operator approval for one Traceknot obligation.
type ApproveObligationRequest struct {
	GoalID               string   `json:"goal_id"`
	ObligationID         string   `json:"obligation_id"`
	ExpectedSnapshotID   string   `json:"expected_snapshot_id"`
	ExpectedContractHash string   `json:"expected_contract_hash,omitempty"`
	WorktreePath         string   `json:"worktree_path,omitempty"`
	ApprovedBy           string   `json:"approved_by"`
	Summary              string   `json:"summary,omitempty"`
	Artifacts            []string `json:"artifacts,omitempty"`
}

// ApproveObligationResult returns both the persisted ExternalEvidence and the refreshed VerificationRun.
type ApproveObligationResult struct {
	Evidence ExternalEvidence `json:"evidence"`
	Run      VerificationRun  `json:"run"`
}

// GoalDetail is the full on-demand Traceknot view for the Control Room Session Detail Drawer.
type GoalDetail struct {
	Goal             GoalContract       `json:"goal"`
	LatestRun        *VerificationRun   `json:"latest_run,omitempty"`
	Defects          []DefectRecord     `json:"defects,omitempty"`
	ExternalEvidence []ExternalEvidence `json:"external_evidence,omitempty"`
	RiskAcceptances  []RiskAcceptance   `json:"risk_acceptances,omitempty"`
	DeliveryGate     DeliveryGateResult `json:"delivery_gate"`
}

// DeliveryGateResult is returned by EvaluateDeliveryGate for PreToolUse / Stop / Control Room enforcement.
type DeliveryGateResult struct {
	HasLockedGoal       bool                `json:"has_locked_goal"`
	Allowed             bool                `json:"allowed"`
	AlreadyVerified     bool                `json:"already_verified,omitempty"`
	VerifiedGoalID      string              `json:"verified_goal_id,omitempty"`
	GoalID              string              `json:"goal_id,omitempty"`
	Assurance           string              `json:"assurance,omitempty"`
	QAVerdict           string              `json:"qa_verdict,omitempty"`
	SnapshotMatched     bool                `json:"snapshot_matched"`
	ContractMatched     bool                `json:"contract_matched"`
	WorktreeClean       bool                `json:"worktree_clean"`
	CurrentHeadSHA      string              `json:"current_head_sha,omitempty"`
	VerifiedHeadSHA     string              `json:"verified_head_sha,omitempty"`
	UnmetIDs            []string            `json:"unmet_ids,omitempty"`
	OpenDefectIDs       []string            `json:"open_defect_ids,omitempty"`
	AwaitingApproval    bool                `json:"awaiting_approval,omitempty"`
	AwaitingApprovalIDs []string            `json:"awaiting_approval_ids,omitempty"`
	PassedCount         int                 `json:"passed_count,omitempty"`
	MandatoryCount      int                 `json:"mandatory_count,omitempty"`
	Reason              string              `json:"reason,omitempty"`
	Goal                *GoalContract       `json:"goal,omitempty"`
	LatestRun           *VerificationRun    `json:"latest_run,omitempty"`
	UnmetOutcomes       []ObligationOutcome `json:"unmet_outcomes,omitempty"`
}

// GoalBoardSummary is a compact view exposed to the Control Room UI snapshot.
type GoalBoardSummary struct {
	GoalID              string              `json:"goal_id"`
	SessionID           string              `json:"session_id"`
	RepoRoot            string              `json:"repo_root"`
	WorktreePath        string              `json:"worktree_path,omitempty"`
	Branch              string              `json:"branch"`
	Summary             string              `json:"summary"`
	Assurance           string              `json:"assurance"`
	State               string              `json:"state"`
	ContractHash        string              `json:"contract_hash"`
	LastVerdict         string              `json:"last_verdict"`
	LastSnapshotID      string              `json:"last_snapshot_id,omitempty"`
	LastHeadSHA         string              `json:"last_head_sha,omitempty"`
	LastVerifiedAt      *time.Time          `json:"last_verified_at,omitempty"`
	UnlockedBy          string              `json:"unlocked_by,omitempty"`
	UnlockReason        string              `json:"unlock_reason,omitempty"`
	MandatoryCount      int                 `json:"mandatory_count"`
	PassedCount         int                 `json:"passed_count"`
	UnmetIDs            []string            `json:"unmet_ids,omitempty"`
	OpenDefectCount     int                 `json:"open_defect_count"`
	AwaitingApproval    bool                `json:"awaiting_approval,omitempty"`
	AwaitingApprovalIDs []string            `json:"awaiting_approval_ids,omitempty"`
	Obligations         []ObligationOutcome `json:"obligations,omitempty"`
	UpdatedAt           time.Time           `json:"updated_at"`
}
