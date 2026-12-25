package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/daemon"
	"github.com/Jin-Doh/coord-broker/internal/invariant"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/store"
	"github.com/Jin-Doh/coord-broker/internal/traceknot"
	"github.com/Jin-Doh/coord-broker/internal/wakeup"
)

// MCP App protocol structs (SEP-1865 + Antigravity aux_pane/global extensions).

type resourcesCapability struct {
	Subscribe   bool `json:"subscribe,omitempty"`
	ListChanged bool `json:"listChanged,omitempty"`
}

type toolUIMeta struct {
	ResourceURI string   `json:"resourceUri,omitempty"`
	Visibility  []string `json:"visibility,omitempty"`
}

type agUIEntrypoint struct {
	Type                 string `json:"type"`
	Title                string `json:"title,omitempty"`
	HideFloatingComposer bool   `json:"hideFloatingComposer,omitempty"`
}

type agUIMeta struct {
	Entrypoints []agUIEntrypoint `json:"entrypoints,omitempty"`
}

type toolMeta struct {
	UI            *toolUIMeta `json:"ui,omitempty"`
	AntigravityUI *agUIMeta   `json:"com.google.antigravity/ui,omitempty"`
}

type resourceUIMeta struct {
	PrefersBorder *bool `json:"prefersBorder,omitempty"`
}

type resourceMeta struct {
	UI *resourceUIMeta `json:"ui,omitempty"`
}

type resourceDef struct {
	URI         string        `json:"uri"`
	Name        string        `json:"name"`
	Description string        `json:"description,omitempty"`
	MimeType    string        `json:"mimeType,omitempty"`
	Meta        *resourceMeta `json:"_meta,omitempty"`
}

type listResourcesResult struct {
	Resources []resourceDef `json:"resources"`
}

type readResourceParams struct {
	URI string `json:"uri"`
}

type resourceContent struct {
	URI      string        `json:"uri"`
	MimeType string        `json:"mimeType,omitempty"`
	Text     string        `json:"text"`
	Meta     *resourceMeta `json:"_meta,omitempty"`
}

type readResourceResult struct {
	Contents []resourceContent `json:"contents"`
}

// App tool args & snapshot payload.

type openBoardArgs struct {
	RepoRoot    string `json:"repo_root"`
	Cwd         string `json:"cwd"`
	IncludeDone bool   `json:"include_done"`
}

type appMarkDoneArgs struct {
	SessionID   string `json:"session_id"`
	RepoRoot    string `json:"repo_root"`
	IncludeDone bool   `json:"include_done"`
}

type appReleaseLockArgs struct {
	RepoRoot    string  `json:"repo_root"`
	Resource    string  `json:"resource"`
	IncludeDone bool    `json:"include_done"`
	FilterRepo  *string `json:"filter_repo,omitempty"`
}

type appAddNoteArgs struct {
	SessionID   string `json:"session_id"`
	Note        string `json:"note"`
	IncludeDone bool   `json:"include_done"`
	RepoRoot    string `json:"repo_root"`
}

type appDismissNoteArgs struct {
	ID          string `json:"id"`
	IncludeDone bool   `json:"include_done"`
	RepoRoot    string `json:"repo_root"`
}

type appOpenEditorArgs struct {
	RepoRoot     string `json:"repo_root"`
	WorktreePath string `json:"worktree_path"`
	RelPath      string `json:"rel_path"`
	Editor       string `json:"editor"`
}

type appOpenEditorOutput struct {
	Opened bool   `json:"opened"`
	Editor string `json:"editor"`
	Target string `json:"target"`
}

type appPruneStaleArgs struct {
	StaleMinutes   int    `json:"stale_minutes"`
	IncludeBlocked bool   `json:"include_blocked"`
	IncludeDone    bool   `json:"include_done"`
	RepoRoot       string `json:"repo_root"`
}

type appSessionDetailArgs struct {
	SessionID string `json:"session_id"`
	GoalID    string `json:"goal_id"`
}

type appSessionDetailOutput struct {
	Session       *model.ReconciledSession `json:"session"`
	Goals         []traceknot.GoalDetail   `json:"goals"`
	Decisions     []boardDecisionCard      `json:"decisions"`
	Threads       []model.CoordThread      `json:"threads"`
	Waivers       []model.PairPathWaiver   `json:"waivers"`
	VerifyRunning map[string]bool          `json:"verify_running"`
}

type appWaiveConflictArgs struct {
	RepoRoot    string  `json:"repo_root"`
	SessionA    string  `json:"session_a"`
	SessionB    string  `json:"session_b"`
	PathPrefix  string  `json:"path_prefix"`
	Reason      string  `json:"reason"`
	TTLMinutes  int     `json:"ttl_minutes"`
	IncludeDone bool    `json:"include_done"`
	FilterRepo  *string `json:"filter_repo,omitempty"`
}

type appRevokeWaiverArgs struct {
	WaiverID    string `json:"waiver_id"`
	IncludeDone bool   `json:"include_done"`
	RepoRoot    string `json:"repo_root"`
}

type appResolveThreadArgs struct {
	ThreadID         string                  `json:"thread_id"`
	Resolution       string                  `json:"resolution"`
	Note             string                  `json:"note"`
	OwnershipUpdates []model.OwnershipUpdate `json:"ownership_updates"`
	IncludeDone      bool                    `json:"include_done"`
	RepoRoot         string                  `json:"repo_root"`
}

type boardDecisionCard struct {
	model.DecisionCard
	Source              string `json:"source,omitempty"`
	OperatorSigRequired bool   `json:"operator_sig_required,omitempty"`
	SessionLabel        string `json:"session_label,omitempty"`
	RepoName            string `json:"repo_name,omitempty"`
	GoalID              string `json:"goal_id,omitempty"`
	ObligationID        string `json:"obligation_id,omitempty"`
	DefectID            string `json:"defect_id,omitempty"`
	ThreadID            string `json:"thread_id,omitempty"`
	SnapshotID          string `json:"snapshot_id,omitempty"`
	ContractHash        string `json:"contract_hash,omitempty"`
	WorktreePath        string `json:"worktree_path,omitempty"`
}

type traceknotObligationEvidence struct {
	ObligationSummary     string   `json:"obligation_summary"`
	ExpectedResult        string   `json:"expected_result"`
	Outcome               string   `json:"outcome"`
	Reasons               []string `json:"reasons,omitempty"`
	MinIndependence       string   `json:"min_independence"`
	ExecKind              string   `json:"exec_kind"`
	LatestEvidenceSummary string   `json:"latest_evidence_summary,omitempty"`
}

type traceknotDefectEvidence struct {
	Severity     string `json:"severity"`
	Priority     string `json:"priority"`
	Status       string `json:"status"`
	Expected     string `json:"expected,omitempty"`
	Actual       string `json:"actual,omitempty"`
	ObligationID string `json:"obligation_id,omitempty"`
}

type coordThreadEvidence struct {
	InitiatorSession  string `json:"initiator_session"`
	TargetSession     string `json:"target_session"`
	CurrentRound      int    `json:"current_round"`
	EscalationSummary string `json:"escalation_summary,omitempty"`
}

type appResolveDecisionArgs struct {
	DecisionID           string `json:"decision_id"`
	Verdict              string `json:"verdict"`
	ExpectedDiffTreeHash string `json:"expected_diff_tree_hash"`
	Note                 string `json:"note"`
	Scope                string `json:"scope"`
	Pattern              string `json:"pattern"`
	IncludeDone          bool   `json:"include_done"`
	RepoRoot             string `json:"repo_root"`
}

type appSetKillSwitchArgs struct {
	Level       int    `json:"level"`
	Reason      string `json:"reason"`
	IncludeDone bool   `json:"include_done"`
	RepoRoot    string `json:"repo_root"`
}

type appBudgetStatusArgs struct{}

type appBudgetStatusOutput struct {
	KillSwitch model.KillSwitchState  `json:"kill_switch"`
	Budgets    []model.AutonomyBudget `json:"budgets"`
}

type appDiffTimelineArgs struct {
	JobID string `json:"job_id"`
}

type diffTimelineEntry struct {
	Kind      string `json:"kind"`
	ID        string `json:"id"`
	Summary   string `json:"summary"`
	State     string `json:"state,omitempty"`
	Timestamp string `json:"timestamp"`
}

type appDiffTimelineOutput struct {
	JobID   string              `json:"job_id"`
	Entries []diffTimelineEntry `json:"entries"`
}

type boardSummary struct {
	ActiveSessions             int `json:"active_sessions"`
	TotalSessions              int `json:"total_sessions"`
	StalledSessions            int `json:"stalled_sessions"`
	ConflictPairs              int `json:"conflict_pairs"`
	MergeConflicts             int `json:"merge_conflicts"`
	OpenThreads                int `json:"open_threads"`
	AgreedThreads              int `json:"agreed_threads"`
	ActiveLocks                int `json:"active_locks"`
	BehindSessions             int `json:"behind_sessions"`
	PendingHandoff             int `json:"pending_handoffs"`
	PendingDecisions           int `json:"pending_decisions"`
	GlobalPendingDecisions     int `json:"global_pending_decisions"`
	OtherReposPendingDecisions int `json:"other_repos_pending_decisions"`
}

type boardSnapshot struct {
	GeneratedAt      string                       `json:"generated_at"`
	FilterRepo       string                       `json:"filter_repo,omitempty"`
	Repos            []string                     `json:"repos"`
	Sessions         []model.ReconciledSession    `json:"sessions"`
	Worktrees        []model.WorktreeSnapshot     `json:"worktrees"`
	Threads          []model.CoordThread          `json:"threads"`
	Locks            []model.ResourceLock         `json:"locks"`
	Handoffs         []model.HandoffJob           `json:"handoffs"`
	Notes            []model.OverseerNote         `json:"notes"`
	Decisions        []boardDecisionCard          `json:"decisions,omitempty"`
	Waivers          []model.PairPathWaiver       `json:"waivers,omitempty"`
	ActiveVerifies   []string                     `json:"active_verifies,omitempty"`
	Warnings         []string                     `json:"warnings,omitempty"`
	KillSwitch       *model.KillSwitchState       `json:"kill_switch,omitempty"`
	Budgets          []model.AutonomyBudget       `json:"budgets,omitempty"`
	TrainItems       []model.ShipItem             `json:"train_items,omitempty"`
	Invariants       []model.InvariantRecord      `json:"invariants,omitempty"`
	HealingJobs      []model.HealingJob           `json:"healing_jobs,omitempty"`
	Goals            []traceknot.GoalBoardSummary `json:"goals,omitempty"`
	Friction         *model.FrictionSummary       `json:"friction,omitempty"`
	LastActionWakeup *wakeup.Summary              `json:"last_action_wakeup,omitempty"`
	Summary          boardSummary                 `json:"summary"`
}

func boardResourceMeta() *resourceMeta {
	noBorder := false
	return &resourceMeta{
		UI: &resourceUIMeta{PrefersBorder: &noBorder},
	}
}

func resourceDefinitions() []resourceDef {
	return []resourceDef{
		{
			URI:         boardResourceURI,
			Name:        "Coord Broker Board",
			Description: "Interactive Coord-chan dashboard for active sessions, worktree conflicts, 3-round coordination threads, resource locks, and handoff jobs.",
			MimeType:    boardResourceMIME,
			Meta:        boardResourceMeta(),
		},
	}
}

func (s *server) handleResourcesRead(params json.RawMessage) (readResourceResult, *rpcError) {
	var p readResourceParams
	if err := json.Unmarshal(params, &p); err != nil {
		return readResourceResult{}, &rpcError{Code: rpcErrInvalidParams, Message: fmt.Sprintf("invalid resources/read params: %v", err)}
	}
	if p.URI != boardResourceURI {
		return readResourceResult{}, &rpcError{Code: rpcErrInvalidParams, Message: fmt.Sprintf("unknown resource uri: %s", p.URI)}
	}
	html, err := loadBoardHTML()
	if err != nil {
		return readResourceResult{}, &rpcError{Code: rpcErrInvalidParams, Message: fmt.Sprintf("load board resource failed: %v", err)}
	}
	return readResourceResult{
		Contents: []resourceContent{
			{
				URI:      boardResourceURI,
				MimeType: boardResourceMIME,
				Text:     html,
				Meta:     boardResourceMeta(),
			},
		},
	}, nil
}

func boardToolDefinitions() []toolDef {
	appOnlyMeta := &toolMeta{
		UI: &toolUIMeta{Visibility: []string{"app"}},
	}
	openBoardMeta := &toolMeta{
		UI: &toolUIMeta{ResourceURI: boardResourceURI},
		AntigravityUI: &agUIMeta{
			Entrypoints: []agUIEntrypoint{
				{Type: "aux_pane", Title: "Coord Broker", HideFloatingComposer: true},
				{Type: "global", Title: "Coord Broker"},
			},
		},
	}
	return []toolDef{
		{
			Name:        "coord_open_board",
			Title:       "Coord Broker",
			Description: "Open the interactive Coord-chan coordination board in the side pane or full page.",
			Meta:        openBoardMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"repo_root":    {Type: "string", Description: "Optional repository root filter."},
					"cwd":          {Type: "string", Description: "Optional working directory used to resolve repo_root."},
					"include_done": {Type: "boolean", Description: "Include sessions marked done."},
				},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_snapshot",
			Title:       "Coord App Snapshot",
			Description: "App-only live snapshot for the Coord Broker UI board.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"repo_root":    {Type: "string", Description: "Optional repository root filter."},
					"cwd":          {Type: "string", Description: "Optional working directory."},
					"include_done": {Type: "boolean", Description: "Include sessions marked done."},
				},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_mark_session_done",
			Title:       "Coord App Mark Session Done",
			Description: "App-only action to mark a session done and clear pending external state.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"session_id":   {Type: "string", Description: "Session ID to mark done."},
					"repo_root":    {Type: "string", Description: "Optional repository root filter."},
					"include_done": {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
				},
				Required:             []string{"session_id"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_release_lock",
			Title:       "Coord App Release Lock",
			Description: "App-only manual action to release a resource lock from the Coord Broker UI.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"repo_root":    {Type: "string", Description: "Repository root owning the lock."},
					"resource":     {Type: "string", Description: "Resource lock name."},
					"include_done": {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
					"filter_repo":  {Type: "string", Description: "Optional snapshot repository filter (empty string preserves All Repos view; defaults to repo_root if omitted)."},
				},
				Required:             []string{"repo_root", "resource"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_add_note",
			Title:       "Coord App Add Overseer Note",
			Description: "App-only action to queue a one-line Human Overseer note for injection on the session's next turn.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"session_id":   {Type: "string", Description: "Target session ID."},
					"note":         {Type: "string", Description: "One-line directive (max 300 characters)."},
					"include_done": {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
					"repo_root":    {Type: "string", Description: "Optional repository root filter for refreshed snapshot."},
				},
				Required:             []string{"session_id", "note"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_dismiss_note",
			Title:       "Coord App Dismiss Overseer Note",
			Description: "App-only action to acknowledge/dismiss an Overseer note.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"id":           {Type: "string", Description: "Overseer note ID."},
					"include_done": {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
					"repo_root":    {Type: "string", Description: "Optional repository root filter for refreshed snapshot."},
				},
				Required:             []string{"id"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_open_editor",
			Title:       "Coord App Open In Editor",
			Description: "App-only action to open a registered worktree directory or file in a local editor (RSCode, VS Code, Cursor, Windsurf, or Zed).",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"repo_root":     {Type: "string", Description: "Repository root."},
					"worktree_path": {Type: "string", Description: "Registered worktree path."},
					"rel_path":      {Type: "string", Description: "Optional relative file path within the workspace."},
					"editor":        {Type: "string", Description: "Optional preferred editor (rscode, vscode, cursor, windsurf, zed)."},
				},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_prune_stale",
			Title:       "Coord App Prune Stale Sessions",
			Description: "App-only action to prune finished subagents, archived conversations, and stale idle sessions.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"stale_minutes":   {Type: "integer", Description: "Idle threshold in minutes (default 20)."},
					"include_blocked": {Type: "boolean", Description: "Also prune stale blocked sessions at the stale_minutes threshold."},
					"include_done":    {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
					"repo_root":       {Type: "string", Description: "Optional repository root filter for refreshed snapshot."},
				},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_resolve_decision",
			Title:       "Coord App Resolve Decision",
			Description: "App-only action to resolve a pending Decision Queue card (approved, rejected, or downgraded).",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"decision_id":             {Type: "string", Description: "Decision card ID."},
					"verdict":                 {Type: "string", Description: "approved|rejected|downgraded"},
					"expected_diff_tree_hash": {Type: "string", Description: "Optional expected diff_tree_hash binding."},
					"note":                    {Type: "string", Description: "Optional operator note."},
					"scope":                   {Type: "string", Description: "Optional approval scope: one_shot|session_pattern (session_pattern is only permitted for L3_MUTATION_APPROVAL)."},
					"pattern":                 {Type: "string", Description: "Optional command pattern override when scope is session_pattern."},
					"include_done":            {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
					"repo_root":               {Type: "string", Description: "Optional repository root filter for refreshed snapshot."},
				},
				Required:             []string{"decision_id", "verdict"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_set_kill_switch",
			Title:       "Coord App Set Kill Switch",
			Description: "App-only action to escalate the Global 3-Level Kill Switch (level 1-3). Lowering to 0 requires operator Ed25519 signature via CLI `coord-broker unkill`.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"level":        {Type: "integer", Description: "Kill switch level: 0 (requires signed CLI unkill), 1, 2, or 3."},
					"reason":       {Type: "string", Description: "Reason for kill switch change."},
					"include_done": {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
					"repo_root":    {Type: "string", Description: "Optional repository root filter for refreshed snapshot."},
				},
				Required:             []string{"level", "reason"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_budget_status",
			Title:       "Coord App Budget Status",
			Description: "App-only query returning current global kill switch state and autonomy budgets.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type:                 "object",
				Properties:           map[string]schemaProperty{},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_diff_timeline",
			Title:       "Coord App Diff Timeline",
			Description: "App-only query returning checkpoints, healing state, and ship events for a given job_id.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"job_id": {Type: "string", Description: "Decision job ID, healing job ID, or session ID."},
				},
				Required:             []string{"job_id"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_unlock_goal",
			Title:       "Coord App Unlock Goal",
			Description: "App-only operator action to unlock a locked Traceknot Goal Contract with an audit reason.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"goal_id":      {Type: "string", Description: "Goal contract ID to unlock."},
					"reason":       {Type: "string", Description: "Operator reason for unlocking."},
					"include_done": {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
					"repo_root":    {Type: "string", Description: "Optional repository root filter for refreshed snapshot."},
				},
				Required:             []string{"goal_id"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_accept_risk",
			Title:       "Coord App Accept Risk",
			Description: "App-only operator action to record a time-bounded risk acceptance for a defect or residual risk on a Goal Contract.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"goal_id":      {Type: "string", Description: "Goal contract ID."},
					"target_id":    {Type: "string", Description: "Defect ID or residual risk identifier."},
					"reason":       {Type: "string", Description: "Risk acceptance justification."},
					"mitigation":   {Type: "string", Description: "Active mitigation."},
					"ttl_hours":    {Type: "integer", Description: "Expiry TTL in hours (default 24)."},
					"include_done": {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
					"repo_root":    {Type: "string", Description: "Optional repository root filter for refreshed snapshot."},
				},
				Required:             []string{"goal_id", "target_id", "reason", "mitigation"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_session_detail",
			Title:       "Coord App Session Detail",
			Description: "App-only on-demand query returning full session details, Traceknot goal details, linked decisions, threads, waivers, and active verification state.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"session_id": {Type: "string", Description: "Target session ID."},
					"goal_id":    {Type: "string", Description: "Optional specific goal ID to prioritize or inspect."},
				},
				Required:             []string{"session_id"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_approve_obligation",
			Title:       "Coord App Approve Obligation",
			Description: "App-only operator action to approve a Traceknot verification obligation bound strictly to expected_snapshot_id and re-evaluate the goal verdict.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"goal_id":                {Type: "string", Description: "Goal contract ID."},
					"obligation_id":          {Type: "string", Description: "Obligation ID to approve."},
					"expected_snapshot_id":   {Type: "string", Description: "CAS snapshot_id matching live worktree state."},
					"expected_contract_hash": {Type: "string", Description: "Optional CAS contract_hash."},
					"summary":                {Type: "string", Description: "Optional operator approval summary."},
					"artifacts":              {Type: "array", Description: "Optional observed artifact paths.", Items: &schemaProperty{Type: "string"}},
					"include_done":           {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
					"repo_root":              {Type: "string", Description: "Optional repository root filter for refreshed snapshot."},
				},
				Required:             []string{"goal_id", "obligation_id", "expected_snapshot_id"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_start_verify",
			Title:       "Coord App Start Async Verification",
			Description: "App-only operator action to launch deduplicated asynchronous Traceknot verification for a locked Goal Contract.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"goal_id":       {Type: "string", Description: "Goal contract ID to verify."},
					"worktree_path": {Type: "string", Description: "Optional explicit worktree path."},
					"include_done":  {Type: "boolean", Description: "Optional include_done flag."},
					"repo_root":     {Type: "string", Description: "Optional repository root."},
				},
				Required:             []string{"goal_id"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_waive_conflict",
			Title:       "Coord App Waive Path Conflict",
			Description: "App-only operator action to create a time-bounded, path-scoped overlap waiver between two sessions.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"repo_root":    {Type: "string", Description: "Repository root owning the conflict."},
					"session_a":    {Type: "string", Description: "First session ID."},
					"session_b":    {Type: "string", Description: "Second session ID."},
					"path_prefix":  {Type: "string", Description: "Repo-relative file or directory prefix to waive."},
					"reason":       {Type: "string", Description: "Operator reason for the waiver."},
					"ttl_minutes":  {Type: "integer", Description: "Optional waiver TTL in minutes."},
					"include_done": {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
					"filter_repo":  {Type: "string", Description: "Optional snapshot repository filter (empty string preserves All Repos view; defaults to repo_root if omitted)."},
				},
				Required:             []string{"repo_root", "session_a", "session_b", "path_prefix", "reason"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_revoke_waiver",
			Title:       "Coord App Revoke Path Waiver",
			Description: "App-only operator action to revoke an active pair path conflict waiver.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"waiver_id":    {Type: "string", Description: "Waiver ID to revoke."},
					"include_done": {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
					"repo_root":    {Type: "string", Description: "Optional repository root filter for refreshed snapshot."},
				},
				Required:             []string{"waiver_id"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_app_resolve_thread",
			Title:       "Coord App Resolve Coordination Thread",
			Description: "App-only operator action to force-resolve an open or escalated coordination thread as agreed or expired.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"thread_id":  {Type: "string", Description: "Coordination thread ID."},
					"resolution": {Type: "string", Description: "agreed|expired"},
					"note":       {Type: "string", Description: "Optional operator resolution note."},
					"ownership_updates": {
						Type:        "array",
						Description: "Optional ownership updates applied to thread participants.",
						Items:       &schemaProperty{Type: "object"},
					},
					"include_done": {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
					"repo_root":    {Type: "string", Description: "Optional repository root filter for refreshed snapshot."},
				},
				Required:             []string{"thread_id", "resolution"},
				AdditionalProperties: false,
			},
		},
	}
}

const (
	boardReconcileTTL = 30 * time.Second
	boardInspectTTL   = 8 * time.Second
)

func (s *server) invalidateInspectCache() {
	s.cacheMu.Lock()
	s.inspectCache = nil
	s.lastReconcileAt = time.Time{}
	s.cacheMu.Unlock()
}

func (s *server) tryStartVerify(goalID string) bool {
	s.verifyMu.Lock()
	defer s.verifyMu.Unlock()
	if s.activeVerifies == nil {
		s.activeVerifies = make(map[string]bool)
	}
	if s.activeVerifies[goalID] {
		return false
	}
	s.activeVerifies[goalID] = true
	return true
}

func (s *server) finishVerify(goalID string) {
	s.verifyMu.Lock()
	delete(s.activeVerifies, goalID)
	s.verifyMu.Unlock()
}

func (s *server) listActiveVerifies() []string {
	s.verifyMu.Lock()
	defer s.verifyMu.Unlock()
	if len(s.activeVerifies) == 0 {
		return nil
	}
	out := make([]string, 0, len(s.activeVerifies))
	for gid, running := range s.activeVerifies {
		if running {
			out = append(out, gid)
		}
	}
	sort.Strings(out)
	return out
}

func (s *server) activeVerifiesMap(goalIDs []string) map[string]bool {
	s.verifyMu.Lock()
	defer s.verifyMu.Unlock()
	out := make(map[string]bool, len(goalIDs))
	for _, gid := range goalIDs {
		if s.activeVerifies[gid] {
			out[gid] = true
		}
	}
	return out
}

func (s *server) enqueueControlRoomInjection(ctx context.Context, sessionID, body string) {
	sessionID = strings.TrimSpace(sessionID)
	body = strings.TrimSpace(body)
	if sessionID == "" || body == "" {
		return
	}
	if _, err := daemon.EnqueueInjection(ctx, s.store, sessionID, "control-room", "urgent", body); err != nil {
		s.logger.Printf("enqueue control-room injection for session %s failed: %v", sessionID, err)
	}
}

func (s *server) triggerControlRoomWakeup(ctx context.Context, req wakeup.ControlRoomRequest) *wakeup.Summary {
	if strings.TrimSpace(req.RecipientSession) == "" {
		return nil
	}
	cfg := wakeup.DefaultConfig()
	ev, err := wakeup.EnqueueForControlRoom(ctx, s.store, cfg, req)
	if err != nil {
		s.logger.Printf("control-room wakeup enqueue failed (action=%s recipient=%s): %v", req.Action, req.RecipientSession, err)
		return &wakeup.Summary{Status: wakeup.StatusFailed, Error: err.Error()}
	}
	if ev.Status == wakeup.StatusPending && wakeup.EnvReady() {
		go func(st *store.Store, c wakeup.Config) {
			drainCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, _ = wakeup.DrainPending(drainCtx, st, c, nil)
		}(s.store, cfg)
	}
	status := ev.Status
	if status == wakeup.StatusPending {
		status = "queued"
	}
	return &wakeup.Summary{
		EventID:    ev.EventID,
		Status:     status,
		SkipReason: ev.SkipReason,
		Error:      ev.ErrorText,
	}
}

func pickPreferredWakeupSummary(a, b *wakeup.Summary) *wakeup.Summary {
	rank := func(w *wakeup.Summary) int {
		if w == nil {
			return 0
		}
		switch w.Status {
		case wakeup.StatusSent:
			return 4
		case "queued", wakeup.StatusPending:
			return 3
		case wakeup.StatusSkipped:
			return 2
		default:
			return 1
		}
	}
	if rank(b) > rank(a) {
		return b
	}
	return a
}

func repoShortName(repoUID string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(repoUID), "/")
	if trimmed == "" {
		return ""
	}
	base := filepath.Base(trimmed)
	if base == "." || base == "/" {
		return trimmed
	}
	return base
}

func truncateLabel(s string, maxRunes int) string {
	s = strings.TrimSpace(s)
	if s == "" || maxRunes <= 0 {
		return s
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return strings.TrimSpace(string(runes[:maxRunes-1])) + "…"
}

func resolveSessionLabel(sessionID string, sessByID map[string]model.SessionRecord, goalSummaryBySess map[string]string) string {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return ""
	}
	if sess, ok := sessByID[sid]; ok {
		if t := strings.TrimSpace(sess.Title); t != "" {
			return truncateLabel(t, 64)
		}
	}
	if gs := strings.TrimSpace(goalSummaryBySess[sid]); gs != "" {
		return truncateLabel(gs, 64)
	}
	if sess, ok := sessByID[sid]; ok {
		if br := strings.TrimSpace(sess.Branch); br != "" {
			return truncateLabel(br, 64)
		}
	}
	if len(sid) > 8 {
		return sid[:8]
	}
	return sid
}

func enrichDecisionCards(cards []boardDecisionCard, sessByID map[string]model.SessionRecord, goalSummaryBySess map[string]string) {
	for i := range cards {
		if cards[i].RepoName == "" {
			cards[i].RepoName = repoShortName(cards[i].RepoUID)
		}
		if cards[i].SessionLabel == "" {
			cards[i].SessionLabel = resolveSessionLabel(cards[i].SessionID, sessByID, goalSummaryBySess)
		}
	}
}

func decisionActivityTime(c boardDecisionCard) time.Time {
	if c.UpdatedAt != nil && !c.UpdatedAt.IsZero() {
		return *c.UpdatedAt
	}
	return c.CreatedAt
}

func sortPendingDecisionsByRecency(cards []boardDecisionCard) {
	sort.SliceStable(cards, func(i, j int) bool {
		ti := decisionActivityTime(cards[i])
		tj := decisionActivityTime(cards[j])
		if !ti.Equal(tj) {
			return ti.After(tj)
		}
		return cards[i].DecisionID < cards[j].DecisionID
	})
}

func containsString(list []string, target string) bool {
	for _, item := range list {
		if item == target {
			return true
		}
	}
	return false
}

func marshalRawEvidence(v any) json.RawMessage {
	data, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage("{}")
	}
	return json.RawMessage(data)
}

func isOpenDefectForProjection(d traceknot.DefectRecord, validAcceptances map[string]bool) bool {
	switch strings.ToUpper(strings.TrimSpace(d.Status)) {
	case traceknot.DefectNew, traceknot.DefectTriaged, traceknot.DefectInProgress, traceknot.DefectFixed, traceknot.DefectReopened:
		return true
	case traceknot.DefectAcceptedRisk:
		return !validAcceptances[d.DefectID]
	default:
		return false
	}
}

func projectGoalDecisions(
	goal traceknot.GoalContract,
	outcomes []traceknot.ObligationOutcome,
	defects []traceknot.DefectRecord,
	acceptances []traceknot.RiskAcceptance,
) []boardDecisionCard {
	if goal.State != traceknot.GoalStateLocked {
		return nil
	}
	var out []boardDecisionCard

	outcomeByID := make(map[string]traceknot.ObligationOutcome, len(outcomes))
	for _, oc := range outcomes {
		outcomeByID[oc.ObligationID] = oc
	}
	createdAt := goal.UpdatedAt
	if goal.LastVerifiedAt != nil && !goal.LastVerifiedAt.IsZero() {
		createdAt = *goal.LastVerifiedAt
	}

	for _, ob := range goal.Obligations {
		if !ob.Mandatory {
			continue
		}
		var (
			outcome       string
			reasons       []string
			latestSummary string
		)
		if oc, ok := outcomeByID[ob.ID]; ok {
			outcome = oc.Outcome
			reasons = oc.Reasons
			latestSummary = oc.Summary
		} else {
			outcome = traceknot.VerdictIncomplete
			reasons = []string{traceknot.RejectExpectedResultNotDemonstr}
		}

		if outcome != traceknot.VerdictBlocked && outcome != traceknot.VerdictIncomplete {
			continue
		}
		if ob.ExecKind == traceknot.ExecKindCommand && !containsString(reasons, traceknot.RejectIndependenceNotMet) {
			continue
		}

		out = append(out, boardDecisionCard{
			DecisionCard: model.DecisionCard{
				DecisionID: "tk-obl:" + goal.GoalID + ":" + ob.ID,
				Kind:       "TRACEKNOT_OBLIGATION_APPROVAL",
				Tier:       "L2",
				RepoUID:    goal.RepoRoot,
				SessionID:  goal.SessionID,
				HeadSHA:    goal.LastHeadSHA,
				Title:      "Approve obligation " + ob.ID + ": " + ob.Summary,
				Evidence: marshalRawEvidence(traceknotObligationEvidence{
					ObligationSummary:     ob.Summary,
					ExpectedResult:        ob.ExpectedResult,
					Outcome:               outcome,
					Reasons:               reasons,
					MinIndependence:       ob.MinIndependence,
					ExecKind:              ob.ExecKind,
					LatestEvidenceSummary: latestSummary,
				}),
				Status:    "pending",
				CreatedAt: createdAt,
			},
			Source:       "traceknot_obligation",
			GoalID:       goal.GoalID,
			ObligationID: ob.ID,
			SnapshotID:   goal.LastSnapshotID,
			ContractHash: goal.ContractHash,
			WorktreePath: goal.WorktreePath,
		})
	}

	now := time.Now().UTC()
	validAcceptances := make(map[string]bool, len(acceptances))
	for _, acc := range acceptances {
		if strings.TrimSpace(acc.ApprovedBy) == "" || strings.TrimSpace(acc.Reason) == "" || strings.TrimSpace(acc.Mitigation) == "" {
			continue
		}
		if acc.ExpiresAt.After(now) {
			validAcceptances[acc.TargetID] = true
		}
	}

	for _, def := range defects {
		if !isOpenDefectForProjection(def, validAcceptances) {
			continue
		}
		snapID := def.SnapshotID
		if snapID == "" {
			snapID = goal.LastSnapshotID
		}
		defCreated := def.UpdatedAt
		if defCreated.IsZero() {
			defCreated = def.CreatedAt
		}
		out = append(out, boardDecisionCard{
			DecisionCard: model.DecisionCard{
				DecisionID: "tk-def:" + goal.GoalID + ":" + def.DefectID,
				Kind:       "TRACEKNOT_DEFECT_RISK",
				Tier:       "L2",
				RepoUID:    goal.RepoRoot,
				SessionID:  goal.SessionID,
				HeadSHA:    goal.LastHeadSHA,
				Title:      "Accept risk or resolve defect " + def.DefectID + ": " + def.Summary,
				Evidence: marshalRawEvidence(traceknotDefectEvidence{
					Severity:     def.Severity,
					Priority:     def.Priority,
					Status:       def.Status,
					Expected:     def.Expected,
					Actual:       def.Actual,
					ObligationID: def.ObligationID,
				}),
				Status:    "pending",
				CreatedAt: defCreated,
			},
			Source:       "traceknot_defect",
			GoalID:       goal.GoalID,
			DefectID:     def.DefectID,
			SnapshotID:   snapID,
			ContractHash: goal.ContractHash,
			WorktreePath: goal.WorktreePath,
		})
	}

	return out
}

func projectEscalatedThreadDecisions(threads []model.CoordThread) []boardDecisionCard {
	var out []boardDecisionCard
	for _, th := range threads {
		if th.Status != model.ThreadEscalated {
			continue
		}
		ts := th.UpdatedAt
		if ts.IsZero() {
			ts = th.CreatedAt
		}
		out = append(out, boardDecisionCard{
			DecisionCard: model.DecisionCard{
				DecisionID: "thread:" + th.ThreadID,
				Kind:       "ESCALATED_CONFLICT_OR_BISECT",
				Tier:       "L2",
				RepoUID:    th.RepoRoot,
				SessionID:  th.InitiatorSession,
				Title:      "Resolve escalated conflict thread " + th.ThreadID,
				Evidence: marshalRawEvidence(coordThreadEvidence{
					InitiatorSession:  th.InitiatorSession,
					TargetSession:     th.TargetSession,
					CurrentRound:      th.CurrentRound,
					EscalationSummary: th.EscalationSummary,
				}),
				Status:    "pending",
				CreatedAt: ts,
			},
			Source:   "coord_thread",
			ThreadID: th.ThreadID,
		})
	}
	return out
}

func (s *server) projectGoalsPendingDecisions(
	ctx context.Context,
	gs []traceknot.GoalBoardSummary,
	skipGoalIDs map[string]struct{},
	addWarning func(string),
) []boardDecisionCard {
	var out []boardDecisionCard
	for _, g := range gs {
		if skipGoalIDs != nil {
			if _, skip := skipGoalIDs[g.GoalID]; skip {
				continue
			}
		}
		if g.State != traceknot.GoalStateLocked {
			continue
		}
		needsOblCheck := len(g.UnmetIDs) > 0 || len(g.Obligations) == 0
		needsDefCheck := g.OpenDefectCount > 0
		if !needsOblCheck && !needsDefCheck {
			continue
		}
		fullGoal, fgErr := traceknot.GetGoalByID(ctx, s.store, g.GoalID)
		if fgErr != nil {
			addWarning(fmt.Sprintf("load goal %s for decision projection: %v", g.GoalID, fgErr))
			continue
		}
		var (
			defects     []traceknot.DefectRecord
			acceptances []traceknot.RiskAcceptance
		)
		if needsDefCheck {
			var dErr error
			if defects, dErr = traceknot.ListDefects(ctx, s.store, g.GoalID); dErr != nil {
				addWarning(fmt.Sprintf("list defects for goal %s: %v", g.GoalID, dErr))
			}
			var aErr error
			if acceptances, aErr = traceknot.ListRiskAcceptances(ctx, s.store, g.GoalID); aErr != nil {
				addWarning(fmt.Sprintf("list risk acceptances for goal %s: %v", g.GoalID, aErr))
			}
		}
		out = append(out, projectGoalDecisions(*fullGoal, g.Obligations, defects, acceptances)...)
	}
	return out
}

func (s *server) inspectRepoCached(ctx context.Context, repo string, includeDone bool) ([]model.ReconciledSession, []model.WorktreeSnapshot, error) {
	key := fmt.Sprintf("%s|%t", repo, includeDone)
	now := time.Now()
	s.cacheMu.Lock()
	if s.inspectCache != nil {
		if entry, ok := s.inspectCache[key]; ok && now.Sub(entry.at) < boardInspectTTL {
			s.cacheMu.Unlock()
			return entry.reconciled, entry.worktrees, nil
		}
	}
	s.cacheMu.Unlock()

	rs, wts, err := reconcile.InspectRepo(ctx, s.store, repo, includeDone)
	if err != nil {
		return nil, nil, err
	}
	s.cacheMu.Lock()
	if s.inspectCache == nil {
		s.inspectCache = make(map[string]cachedInspect)
	}
	s.inspectCache[key] = cachedInspect{at: time.Now(), reconciled: rs, worktrees: wts}
	s.cacheMu.Unlock()
	return rs, wts, nil
}

func (s *server) buildBoardSnapshot(ctx context.Context, filterRepo, cwd string, includeDone bool) (boardSnapshot, error) {
	// Throttle Antigravity LS reconciliation + SQLite prune writes so UI polling does not contend with hook writes.
	shouldReconcile := false
	s.cacheMu.Lock()
	if time.Since(s.lastReconcileAt) >= boardReconcileTTL {
		s.lastReconcileAt = time.Now()
		shouldReconcile = true
	}
	s.cacheMu.Unlock()
	if shouldReconcile {
		rctx, rcancel := context.WithTimeout(ctx, time.Second)
		reconcile.ReconcileAntigravitySessions(rctx, s.store, os.Getenv("ANTIGRAVITY_LS_ADDRESS"), os.Getenv("ANTIGRAVITY_CSRF_TOKEN"), 20*time.Minute)
		rcancel()
	}
	resolvedRepo := strings.TrimSpace(filterRepo)
	target := resolvedRepo
	if target == "" {
		target = strings.TrimSpace(cwd)
	}
	if target != "" {
		gitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		rr, _, _, _, _, ok := reconcile.ResolveGitInfo(gitCtx, target)
		cancel()
		if ok && rr != "" {
			resolvedRepo = rr
		}
	}

	rawSessions, err := s.store.ListActiveSessions("", includeDone)
	if err != nil {
		return boardSnapshot{}, err
	}

	var warnings []string
	addWarning := func(msg string) {
		if strings.TrimSpace(msg) != "" {
			warnings = append(warnings, msg)
		}
	}

	pol, polErr := policy.New(s.store, policy.Config{})
	if polErr != nil {
		addWarning(fmt.Sprintf("policy init: %v", polErr))
	}

	allGoals, allGoalsErr := traceknot.ListBoardGoals(ctx, s.store, "", 30)
	if allGoalsErr != nil {
		addWarning(fmt.Sprintf("list all board goals: %v", allGoalsErr))
	}

	repoSet := make(map[string]struct{})
	sessByID := make(map[string]model.SessionRecord, len(rawSessions))
	for _, sess := range rawSessions {
		sessByID[sess.SessionID] = sess
		if r := strings.TrimSpace(sess.RepoRoot); r != "" {
			repoSet[r] = struct{}{}
		}
	}
	goalSummaryBySess := make(map[string]string, len(allGoals))
	for _, g := range allGoals {
		if r := strings.TrimSpace(g.RepoRoot); r != "" {
			repoSet[r] = struct{}{}
		}
		if sid := strings.TrimSpace(g.SessionID); sid != "" && strings.TrimSpace(g.Summary) != "" {
			if _, exists := goalSummaryBySess[sid]; !exists {
				goalSummaryBySess[sid] = strings.TrimSpace(g.Summary)
			}
		}
	}
	if pol != nil {
		if decRepos, drErr := pol.ListDecisionRepos(ctx); drErr != nil {
			addWarning(fmt.Sprintf("list decision repos: %v", drErr))
		} else {
			for _, r := range decRepos {
				if trimmed := strings.TrimSpace(r); trimmed != "" {
					repoSet[trimmed] = struct{}{}
				}
			}
		}
	}
	if resolvedRepo != "" {
		repoSet[resolvedRepo] = struct{}{}
	}
	repos := make([]string, 0, len(repoSet))
	for r := range repoSet {
		repos = append(repos, r)
	}
	sort.Strings(repos)

	var (
		reconciled []model.ReconciledSession
		worktrees  []model.WorktreeSnapshot
		seenSess   = make(map[string]struct{})
		seenWT     = make(map[string]struct{})
	)

	targetRepos := repos
	if resolvedRepo != "" {
		targetRepos = []string{resolvedRepo}
	}
	for _, r := range targetRepos {
		if fi, statErr := os.Stat(r); statErr == nil && fi.IsDir() {
			rs, wts, inspErr := s.inspectRepoCached(ctx, r, includeDone)
			if inspErr == nil {
				for _, item := range rs {
					reconciled = append(reconciled, item)
					seenSess[item.Session.SessionID] = struct{}{}
				}
				for _, wt := range wts {
					if _, dup := seenWT[wt.WorktreePath]; !dup {
						seenWT[wt.WorktreePath] = struct{}{}
						worktrees = append(worktrees, wt)
					}
				}
				continue
			}
		}
		// Fallback for non-git or removed repo paths so sessions remain visible and cleanable.
		now := time.Now().UTC()
		stalledAfter := reconcile.StalledThreshold()
		for _, sess := range rawSessions {
			if strings.TrimSpace(sess.RepoRoot) == r {
				if _, dup := seenSess[sess.SessionID]; !dup {
					seenSess[sess.SessionID] = struct{}{}
					stalled, reason, idleSec := reconcile.EvaluateSessionStalled(sess, now, stalledAfter)
					reconciled = append(reconciled, model.ReconciledSession{
						Session:       sess,
						Stalled:       stalled,
						StalledReason: reason,
						IdleSeconds:   idleSec,
					})
				}
			}
		}
	}
	if resolvedRepo == "" {
		now := time.Now().UTC()
		stalledAfter := reconcile.StalledThreshold()
		for _, sess := range rawSessions {
			if _, dup := seenSess[sess.SessionID]; !dup {
				seenSess[sess.SessionID] = struct{}{}
				stalled, reason, idleSec := reconcile.EvaluateSessionStalled(sess, now, stalledAfter)
				reconciled = append(reconciled, model.ReconciledSession{
					Session:       sess,
					Stalled:       stalled,
					StalledReason: reason,
					IdleSeconds:   idleSec,
				})
			}
		}
	}

	sort.Slice(reconciled, func(i, j int) bool {
		ci := len(reconciled[i].Conflicts)
		cj := len(reconciled[j].Conflicts)
		if ci != cj {
			return ci > cj
		}
		return reconciled[i].Session.HeartbeatAt.After(reconciled[j].Session.HeartbeatAt)
	})

	threads, err := s.store.ListRecentThreadsReadOnly(resolvedRepo, 40)
	if err != nil {
		return boardSnapshot{}, err
	}
	locks, err := s.store.ListResourceLocks(resolvedRepo)
	if err != nil {
		return boardSnapshot{}, err
	}
	handoffs, err := s.store.ListHandoffJobs(25)
	if err != nil {
		return boardSnapshot{}, err
	}
	notes, err := s.store.ListOverseerNotes("", false)
	if err != nil {
		return boardSnapshot{}, err
	}

	if reconciled == nil {
		reconciled = []model.ReconciledSession{}
	}
	if worktrees == nil {
		worktrees = []model.WorktreeSnapshot{}
	}
	if threads == nil {
		threads = []model.CoordThread{}
	}
	if locks == nil {
		locks = []model.ResourceLock{}
	}
	if handoffs == nil {
		handoffs = []model.HandoffJob{}
	}
	if notes == nil {
		notes = []model.OverseerNote{}
	}

	pairSet := make(map[string]struct{})
	mergePairSet := make(map[string]struct{})
	var summary boardSummary
	summary.TotalSessions = len(reconciled)
	for _, rs := range reconciled {
		if rs.Session.Status != model.StatusDone {
			summary.ActiveSessions++
		}
		if rs.Stalled && rs.Session.Status != model.StatusDone {
			summary.StalledSessions++
		}
		behind := rs.Session.BehindMain
		if rs.Worktree != nil {
			behind = rs.Worktree.BehindMain
		}
		if behind > 0 && rs.Session.Status != model.StatusDone {
			summary.BehindSessions++
		}
		for _, c := range rs.Conflicts {
			a, b := rs.Session.SessionID, c.OtherSessionID
			if a > b {
				a, b = b, a
			}
			key := a + "|" + b
			pairSet[key] = struct{}{}
			if c.Severity == model.ConflictSeverityMerge {
				mergePairSet[key] = struct{}{}
			}
		}
	}
	summary.ConflictPairs = len(pairSet)
	summary.MergeConflicts = len(mergePairSet)
	for _, th := range threads {
		switch th.Status {
		case model.ThreadOpen:
			summary.OpenThreads++
		case model.ThreadAgreed:
			summary.AgreedThreads++
		}
	}
	summary.ActiveLocks = len(locks)
	for _, hj := range handoffs {
		if hj.Status == "pending" || hj.Status == "running" || hj.Status == "report_failed" {
			summary.PendingHandoff++
		}
	}

	var (
		policyPending  []boardDecisionCard
		policyResolved []boardDecisionCard
		dynamicPending []boardDecisionCard
		killState      *model.KillSwitchState
		budgets        []model.AutonomyBudget
		trainItems     []model.ShipItem
		invariants     []model.InvariantRecord
		healingJobs    []model.HealingJob
		goals          []traceknot.GoalBoardSummary
		waivers        []model.PairPathWaiver
	)

	hasOperatorPub := strings.TrimSpace(os.Getenv("COORD_OPERATOR_PUB")) != ""
	if pol != nil {
		if ks, kErr := pol.GetKillState(ctx); kErr != nil {
			addWarning(fmt.Sprintf("read kill switch: %v", kErr))
		} else {
			killState = &ks
		}
		if _, eErr := pol.ExpireStaleL3Decisions(ctx, 45*time.Minute, 10*time.Minute); eErr != nil {
			addWarning(fmt.Sprintf("expire stale L3 decisions: %v", eErr))
		}
		if ds, dErr := pol.ListRecent(ctx, resolvedRepo, 30); dErr != nil {
			addWarning(fmt.Sprintf("list decisions: %v", dErr))
		} else {
			for _, c := range ds {
				card := boardDecisionCard{
					DecisionCard:        c,
					Source:              "policy",
					OperatorSigRequired: policy.RequiresOperatorSignature(c, hasOperatorPub),
				}
				if c.Status == "pending" {
					policyPending = append(policyPending, card)
				} else {
					policyResolved = append(policyResolved, card)
				}
			}
		}
	}

	if b, bErr := s.listAutonomyBudgets(ctx); bErr != nil {
		addWarning(fmt.Sprintf("list autonomy budgets: %v", bErr))
	} else {
		budgets = b
	}
	if ti, tErr := s.listShipItems(ctx, resolvedRepo, 40); tErr != nil {
		addWarning(fmt.Sprintf("list ship items: %v", tErr))
	} else {
		trainItems = ti
	}
	if ledger, lErr := invariant.NewLedger(s.store); lErr != nil {
		addWarning(fmt.Sprintf("init invariant ledger: %v", lErr))
	} else if invs, iErr := ledger.List(ctx, resolvedRepo); iErr != nil {
		addWarning(fmt.Sprintf("list invariants: %v", iErr))
	} else if len(invs) > 0 {
		invariants = invs
	}
	if hj, hErr := s.listHealingJobs(ctx, 40); hErr != nil {
		addWarning(fmt.Sprintf("list healing jobs: %v", hErr))
	} else {
		healingJobs = hj
	}

	var (
		gs   []traceknot.GoalBoardSummary
		gErr error
	)
	if resolvedRepo == "" {
		gs, gErr = allGoals, allGoalsErr
	} else {
		gs, gErr = traceknot.ListBoardGoals(ctx, s.store, resolvedRepo, 30)
		if gErr != nil {
			addWarning(fmt.Sprintf("list board goals: %v", gErr))
		}
	}
	seenFilteredGoalIDs := make(map[string]struct{}, len(gs))
	if gErr == nil {
		goals = gs
		for _, g := range gs {
			seenFilteredGoalIDs[g.GoalID] = struct{}{}
		}
		dynamicPending = append(dynamicPending, s.projectGoalsPendingDecisions(ctx, gs, nil, addWarning)...)
	}

	dynamicPending = append(dynamicPending, projectEscalatedThreadDecisions(threads)...)

	pendingCombined := make([]boardDecisionCard, 0, len(policyPending)+len(dynamicPending))
	pendingCombined = append(pendingCombined, policyPending...)
	pendingCombined = append(pendingCombined, dynamicPending...)
	sortPendingDecisionsByRecency(pendingCombined)

	summary.PendingDecisions = len(pendingCombined)
	if resolvedRepo == "" {
		summary.GlobalPendingDecisions = summary.PendingDecisions
		summary.OtherReposPendingDecisions = 0
	} else {
		otherPending := 0

		// 1. Native pending policy decisions in other repos (deduped by DecisionID).
		if pol != nil {
			if allPolPending, apErr := pol.ListPending(ctx, ""); apErr != nil {
				addWarning(fmt.Sprintf("list global pending decisions: %v", apErr))
			} else {
				seenPolIDs := make(map[string]struct{}, len(policyPending))
				for _, c := range policyPending {
					seenPolIDs[c.DecisionID] = struct{}{}
				}
				for _, c := range allPolPending {
					if _, seen := seenPolIDs[c.DecisionID]; !seen {
						otherPending++
					}
				}
			}
		}

		// 2. Traceknot pending obligation approvals & open defect risks in other repos.
		if allGoalsErr == nil {
			otherGoalCards := s.projectGoalsPendingDecisions(ctx, allGoals, seenFilteredGoalIDs, addWarning)
			otherPending += len(otherGoalCards)
		}

		// 3. Escalated coordination threads in other repos (deduped by ThreadID).
		if allThreads, atErr := s.store.ListRecentThreadsReadOnly("", 40); atErr != nil {
			addWarning(fmt.Sprintf("list global threads: %v", atErr))
		} else {
			seenThreadIDs := make(map[string]struct{}, len(threads))
			for _, th := range threads {
				seenThreadIDs[th.ThreadID] = struct{}{}
			}
			var otherThreads []model.CoordThread
			for _, th := range allThreads {
				if _, seen := seenThreadIDs[th.ThreadID]; !seen {
					otherThreads = append(otherThreads, th)
				}
			}
			otherPending += len(projectEscalatedThreadDecisions(otherThreads))
		}

		summary.OtherReposPendingDecisions = otherPending
		summary.GlobalPendingDecisions = summary.PendingDecisions + otherPending
	}

	var decisions []boardDecisionCard
	if total := len(pendingCombined) + len(policyResolved); total > 0 {
		decisions = make([]boardDecisionCard, 0, total)
		decisions = append(decisions, pendingCombined...)
		decisions = append(decisions, policyResolved...)
		enrichDecisionCards(decisions, sessByID, goalSummaryBySess)
	}

	if ws, wErr := s.store.ListActivePairPathWaivers(resolvedRepo); wErr != nil {
		addWarning(fmt.Sprintf("list active waivers: %v", wErr))
	} else if len(ws) > 0 {
		waivers = ws
	}

	nowUTC := time.Now().UTC()
	var friction *model.FrictionSummary
	if fs, fErr := s.store.SummarizeHookFriction(ctx, resolvedRepo, nowUTC.Add(-24*time.Hour), 15); fErr != nil {
		addWarning(fmt.Sprintf("summarize hook friction: %v", fErr))
	} else {
		friction = &fs
	}

	return boardSnapshot{
		GeneratedAt:    nowUTC.Format(time.RFC3339),
		FilterRepo:     resolvedRepo,
		Repos:          repos,
		Sessions:       reconciled,
		Worktrees:      worktrees,
		Threads:        threads,
		Locks:          locks,
		Handoffs:       handoffs,
		Notes:          notes,
		Decisions:      decisions,
		Waivers:        waivers,
		ActiveVerifies: s.listActiveVerifies(),
		Warnings:       warnings,
		KillSwitch:     killState,
		Budgets:        budgets,
		TrainItems:     trainItems,
		Invariants:     invariants,
		HealingJobs:    healingJobs,
		Goals:          goals,
		Friction:       friction,
		Summary:        summary,
	}, nil
}

func boardResult(snap boardSnapshot) callToolResult {
	summaryLine := fmt.Sprintf(
		"Coord Broker snapshot: %d active session(s), %d conflict pair(s), %d open thread(s), %d active lock(s).",
		snap.Summary.ActiveSessions,
		snap.Summary.ConflictPairs,
		snap.Summary.OpenThreads,
		snap.Summary.ActiveLocks,
	)
	if snap.Summary.StalledSessions > 0 {
		summaryLine = fmt.Sprintf(
			"Coord Broker snapshot: %d active session(s) (%d stalled), %d conflict pair(s), %d open thread(s), %d active lock(s).",
			snap.Summary.ActiveSessions,
			snap.Summary.StalledSessions,
			snap.Summary.ConflictPairs,
			snap.Summary.OpenThreads,
			snap.Summary.ActiveLocks,
		)
	}
	return callToolResult{
		Content:           []contentBlock{{Type: "text", Text: summaryLine}},
		StructuredContent: snap,
	}
}

func (s *server) toolOpenBoard(ctx context.Context, args openBoardArgs) callToolResult {
	snap, err := s.buildBoardSnapshot(ctx, args.RepoRoot, args.Cwd, args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("open board failed: %w", err))
	}
	return boardResult(snap)
}

func (s *server) toolAppMarkSessionDone(ctx context.Context, args appMarkDoneArgs) callToolResult {
	sid := strings.TrimSpace(args.SessionID)
	if sid == "" {
		return errResult(errors.New("session_id is required"))
	}
	wasRunning := false
	if prev, pErr := s.store.GetSession(sid); pErr == nil && prev.RunState == "RUN_STATE_RUNNING" {
		wasRunning = true
	}
	if _, err := s.store.MarkSessionDone(sid); err != nil {
		return errResult(fmt.Errorf("mark session done failed: %w", err))
	}
	if wasRunning {
		s.enqueueControlRoomInjection(
			ctx,
			sid,
			"[CONTROL ROOM] Your session was marked done by the operator. Stop editing shared paths and coordinate or re-register before resuming work.",
		)
	}
	s.invalidateInspectCache()
	snap, err := s.buildBoardSnapshot(ctx, args.RepoRoot, "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	return boardResult(snap)
}

func (s *server) toolAppReleaseLock(ctx context.Context, args appReleaseLockArgs) callToolResult {
	if strings.TrimSpace(args.Resource) == "" {
		return errResult(errors.New("resource is required"))
	}
	if err := s.store.ForceReleaseResourceLock(args.RepoRoot, args.Resource); err != nil {
		return errResult(fmt.Errorf("release lock failed: %w", err))
	}
	s.invalidateInspectCache()
	snapshotRepo := args.RepoRoot
	if args.FilterRepo != nil {
		snapshotRepo = *args.FilterRepo
	}
	snap, err := s.buildBoardSnapshot(ctx, snapshotRepo, "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	return boardResult(snap)
}

func (s *server) toolAppAddNote(ctx context.Context, args appAddNoteArgs) callToolResult {
	if _, err := s.store.AddOverseerNote(args.SessionID, args.Note); err != nil {
		return errResult(fmt.Errorf("add note failed: %w", err))
	}
	s.invalidateInspectCache()
	snap, err := s.buildBoardSnapshot(ctx, args.RepoRoot, "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	return boardResult(snap)
}

func (s *server) toolAppDismissNote(ctx context.Context, args appDismissNoteArgs) callToolResult {
	if err := s.store.AckOverseerNote(args.ID); err != nil {
		return errResult(fmt.Errorf("dismiss note failed: %w", err))
	}
	s.invalidateInspectCache()
	snap, err := s.buildBoardSnapshot(ctx, args.RepoRoot, "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	return boardResult(snap)
}

func (s *server) toolAppOpenEditor(args appOpenEditorArgs) callToolResult {
	ws, target, err := resolveAllowedEditorPath(s.store, args.RepoRoot, args.WorktreePath, args.RelPath)
	if err != nil {
		return errResult(fmt.Errorf("open editor denied: %w", err))
	}
	editorName, err := launchEditor(args.Editor, ws, target)
	if err != nil {
		return errResult(err)
	}
	return appJSONResult(appOpenEditorOutput{
		Opened: true,
		Editor: editorName,
		Target: target,
	})
}

func (s *server) toolAppPruneStale(ctx context.Context, args appPruneStaleArgs) callToolResult {
	mins := args.StaleMinutes
	if mins <= 0 {
		mins = 20
	}
	staleAfter := time.Duration(mins) * time.Minute
	reconcile.ReconcileAntigravitySessions(
		ctx,
		s.store,
		os.Getenv("ANTIGRAVITY_LS_ADDRESS"),
		os.Getenv("ANTIGRAVITY_CSRF_TOKEN"),
		staleAfter,
	)
	if _, err := s.store.PruneStaleSessionsWithOptions(staleAfter, args.IncludeBlocked); err != nil {
		s.logger.Printf("prune stale sessions failed: %v", err)
	}
	s.invalidateInspectCache()
	snap, err := s.buildBoardSnapshot(ctx, args.RepoRoot, "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	return boardResult(snap)
}

func (s *server) toolAppResolveDecision(ctx context.Context, args appResolveDecisionArgs) callToolResult {
	if strings.TrimSpace(args.DecisionID) == "" || strings.TrimSpace(args.Verdict) == "" {
		return errResult(errors.New("decision_id and verdict are required"))
	}
	var polCfg policy.Config
	if pubB64 := strings.TrimSpace(os.Getenv("COORD_OPERATOR_PUB")); pubB64 != "" {
		pub, err := crypto.ParsePublicKeyBase64(pubB64)
		if err != nil {
			return errResult(fmt.Errorf("invalid COORD_OPERATOR_PUB: %w", err))
		}
		polCfg.OperatorPub = pub
	}
	pol, err := policy.New(s.store, polCfg)
	if err != nil {
		return errResult(fmt.Errorf("init policy engine: %w", err))
	}
	decisionID := strings.TrimSpace(args.DecisionID)
	scope := strings.TrimSpace(args.Scope)
	note := strings.TrimSpace(args.Note)
	lowerNote := strings.ToLower(note)
	wantsSessionPattern := strings.EqualFold(scope, policy.DecisionScopeSessionPattern) ||
		strings.Contains(lowerNote, "scope=session_pattern") ||
		strings.Contains(lowerNote, "scope:session_pattern")
	if wantsSessionPattern {
		if existing, getErr := pol.GetDecision(ctx, decisionID); getErr == nil && existing.Kind == policy.DecisionKindSecretHeuristic {
			return errResult(errors.New("resolve decision failed: session_pattern scope is not permitted for L3_SECRET_HEURISTIC_APPROVAL decisions (only one-shot approval is allowed)"))
		}
	}
	card, err := pol.ResolveDecision(ctx, policy.ResolveDecisionRequest{
		DecisionID:           decisionID,
		Status:               strings.TrimSpace(args.Verdict),
		ExpectedDiffTreeHash: strings.TrimSpace(args.ExpectedDiffTreeHash),
		Note:                 note,
		Scope:                scope,
		Pattern:              strings.TrimSpace(args.Pattern),
		LocalHumanUI:         true,
	})
	if err != nil {
		return errResult(fmt.Errorf("resolve decision failed: %w", err))
	}
	var wk *wakeup.Summary
	if strings.TrimSpace(card.SessionID) != "" {
		noteSuffix := ""
		if strings.TrimSpace(card.Note) != "" {
			noteSuffix = " Note: " + card.Note
		}
		body := fmt.Sprintf("[CONTROL ROOM] Decision %s (%s: %s) resolved as %s.%s", card.DecisionID, card.Kind, card.Title, card.Status, noteSuffix)
		if card.Kind == "L3_MUTATION_APPROVAL" && card.Status == "approved" {
			body += " You may retry the approved command within 10 minutes."
		} else if card.Kind == policy.DecisionKindSecretHeuristic && card.Status == "approved" {
			body += " You may retry the approved one-shot action within 10 minutes."
		}
		s.enqueueControlRoomInjection(ctx, card.SessionID, body)
		wk = s.triggerControlRoomWakeup(ctx, wakeup.ControlRoomRequest{
			EventKey:         fmt.Sprintf("dec:%s:%s", card.DecisionID, card.Status),
			RepoRoot:         card.RepoUID,
			RecipientSession: card.SessionID,
			Action:           "resolve_decision",
			Title:            "[Control Room] Decision " + card.Status,
			Message:          body,
		})
	}
	s.invalidateInspectCache()
	snap, err := s.buildBoardSnapshot(ctx, args.RepoRoot, "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	snap.LastActionWakeup = wk
	return boardResult(snap)
}

func (s *server) toolAppSessionDetail(ctx context.Context, args appSessionDetailArgs) callToolResult {
	sid := strings.TrimSpace(args.SessionID)
	reqGoalID := strings.TrimSpace(args.GoalID)
	if sid == "" && reqGoalID != "" {
		if g, err := traceknot.GetGoalByID(ctx, s.store, reqGoalID); err == nil && g != nil {
			sid = strings.TrimSpace(g.SessionID)
		}
	}
	if sid == "" {
		return errResult(errors.New("session_id is required"))
	}

	var reconciledSess *model.ReconciledSession
	sessWT := ""
	if sess, err := s.store.GetSession(sid); err == nil {
		sessWT = strings.TrimSpace(sess.WorktreePath)
		if sessWT == "" {
			sessWT = strings.TrimSpace(sess.RepoRoot)
		}
		if r := strings.TrimSpace(sess.RepoRoot); r != "" {
			if fi, statErr := os.Stat(r); statErr == nil && fi.IsDir() {
				if rs, _, inspErr := s.inspectRepoCached(ctx, r, true); inspErr == nil {
					for i := range rs {
						if rs[i].Session.SessionID == sid {
							copyItem := rs[i]
							reconciledSess = &copyItem
							break
						}
					}
				}
			}
		}
		if reconciledSess == nil {
			stalled, reason, idleSec := reconcile.EvaluateSessionStalled(sess, time.Now().UTC(), reconcile.StalledThreshold())
			reconciledSess = &model.ReconciledSession{
				Session:       sess,
				Stalled:       stalled,
				StalledReason: reason,
				IdleSeconds:   idleSec,
			}
		}
	} else if !errors.Is(err, store.ErrNotFound) {
		return errResult(fmt.Errorf("load session %s failed: %w", sid, err))
	}

	// Collect goal IDs for this session (plus optional explicit goal_id prioritized first).
	var goalIDs []string
	seenGoal := make(map[string]bool)
	if reqGoalID != "" {
		goalIDs = append(goalIDs, reqGoalID)
		seenGoal[reqGoalID] = true
	}
	if rows, err := s.store.DB().QueryContext(ctx,
		`SELECT goal_id FROM session_goals WHERE session_id = ? ORDER BY updated_at DESC LIMIT 10`, sid); err == nil {
		for rows.Next() {
			var gid string
			if rows.Scan(&gid) == nil && gid != "" && !seenGoal[gid] {
				seenGoal[gid] = true
				goalIDs = append(goalIDs, gid)
			}
		}
		_ = rows.Close()
	}

	goals := make([]traceknot.GoalDetail, 0, len(goalIDs))
	var dynamicDecisions []boardDecisionCard
	for _, gid := range goalIDs {
		detail, err := traceknot.GetGoalDetail(ctx, s.store, gid, sessWT)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				continue
			}
			return errResult(fmt.Errorf("load goal detail %s failed: %w", gid, err))
		}
		goals = append(goals, detail)
		var outcomes []traceknot.ObligationOutcome
		if detail.LatestRun != nil {
			outcomes = detail.LatestRun.Outcomes
		}
		dynamicDecisions = append(dynamicDecisions, projectGoalDecisions(detail.Goal, outcomes, detail.Defects, detail.RiskAcceptances)...)
	}

	allThreads, err := s.store.ListRecentThreadsReadOnly("", 60)
	if err != nil {
		return errResult(fmt.Errorf("list threads failed: %w", err))
	}
	threads := make([]model.CoordThread, 0)
	for _, th := range allThreads {
		if th.InitiatorSession == sid || th.TargetSession == sid {
			threads = append(threads, th)
		}
	}
	dynamicDecisions = append(dynamicDecisions, projectEscalatedThreadDecisions(threads)...)

	allWaivers, err := s.store.ListActivePairPathWaivers("")
	if err != nil {
		return errResult(fmt.Errorf("list waivers failed: %w", err))
	}
	waivers := make([]model.PairPathWaiver, 0)
	for _, w := range allWaivers {
		if w.SessionA == sid || w.SessionB == sid {
			waivers = append(waivers, w)
		}
	}

	hasOperatorPub := strings.TrimSpace(os.Getenv("COORD_OPERATOR_PUB")) != ""
	var (
		policyPending  []boardDecisionCard
		policyResolved []boardDecisionCard
	)
	if pol, pErr := policy.New(s.store, policy.Config{}); pErr == nil {
		_, _ = pol.ExpireStaleL3Decisions(ctx, 45*time.Minute, 10*time.Minute)
		if ds, dErr := pol.ListRecent(ctx, "", 50); dErr == nil {
			for _, c := range ds {
				if c.SessionID != sid {
					continue
				}
				card := boardDecisionCard{
					DecisionCard:        c,
					Source:              "policy",
					OperatorSigRequired: policy.RequiresOperatorSignature(c, hasOperatorPub),
				}
				if c.Status == "pending" {
					policyPending = append(policyPending, card)
				} else {
					policyResolved = append(policyResolved, card)
				}
			}
		}
	}

	pendingCombined := make([]boardDecisionCard, 0, len(policyPending)+len(dynamicDecisions))
	pendingCombined = append(pendingCombined, policyPending...)
	pendingCombined = append(pendingCombined, dynamicDecisions...)
	sortPendingDecisionsByRecency(pendingCombined)

	decisions := make([]boardDecisionCard, 0, len(pendingCombined)+len(policyResolved))
	decisions = append(decisions, pendingCombined...)
	decisions = append(decisions, policyResolved...)

	detailSessByID := make(map[string]model.SessionRecord, 1)
	if reconciledSess != nil {
		detailSessByID[reconciledSess.Session.SessionID] = reconciledSess.Session
	}
	detailGoalSummary := make(map[string]string, len(goals))
	for _, g := range goals {
		if gsid := strings.TrimSpace(g.Goal.SessionID); gsid != "" && strings.TrimSpace(g.Goal.Summary) != "" {
			if _, exists := detailGoalSummary[gsid]; !exists {
				detailGoalSummary[gsid] = strings.TrimSpace(g.Goal.Summary)
			}
		}
	}
	enrichDecisionCards(decisions, detailSessByID, detailGoalSummary)

	detailGoalIDs := make([]string, 0, len(goals))
	for _, g := range goals {
		detailGoalIDs = append(detailGoalIDs, g.Goal.GoalID)
	}

	return appJSONResult(appSessionDetailOutput{
		Session:       reconciledSess,
		Goals:         goals,
		Decisions:     decisions,
		Threads:       threads,
		Waivers:       waivers,
		VerifyRunning: s.activeVerifiesMap(detailGoalIDs),
	})
}

func (s *server) toolAppWaiveConflict(ctx context.Context, args appWaiveConflictArgs) callToolResult {
	if strings.TrimSpace(args.RepoRoot) == "" || strings.TrimSpace(args.SessionA) == "" || strings.TrimSpace(args.SessionB) == "" || strings.TrimSpace(args.PathPrefix) == "" || strings.TrimSpace(args.Reason) == "" {
		return errResult(errors.New("repo_root, session_a, session_b, path_prefix, and reason are required"))
	}
	ttl := time.Duration(args.TTLMinutes) * time.Minute
	w, err := s.store.CreatePairPathWaiver(args.RepoRoot, args.SessionA, args.SessionB, args.PathPrefix, args.Reason, "control-room", ttl)
	if err != nil {
		return errResult(fmt.Errorf("waive conflict failed: %w", err))
	}
	notice := fmt.Sprintf(
		"[CONTROL ROOM] Path conflict waived (waiver_id=%s) for prefix %q between sessions %s and %s until %s. Reason: %s",
		w.WaiverID, w.PathPrefix, w.SessionA, w.SessionB, w.ExpiresAt.Format(time.RFC3339), w.Reason,
	)
	s.enqueueControlRoomInjection(ctx, w.SessionA, notice)
	s.enqueueControlRoomInjection(ctx, w.SessionB, notice)
	s.invalidateInspectCache()
	snapshotRepo := args.RepoRoot
	if args.FilterRepo != nil {
		snapshotRepo = *args.FilterRepo
	}
	snap, err := s.buildBoardSnapshot(ctx, snapshotRepo, "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	return boardResult(snap)
}

func (s *server) toolAppRevokeWaiver(ctx context.Context, args appRevokeWaiverArgs) callToolResult {
	if strings.TrimSpace(args.WaiverID) == "" {
		return errResult(errors.New("waiver_id is required"))
	}
	if err := s.store.RevokePairPathWaiver(args.WaiverID); err != nil {
		return errResult(fmt.Errorf("revoke waiver failed: %w", err))
	}
	s.invalidateInspectCache()
	snap, err := s.buildBoardSnapshot(ctx, args.RepoRoot, "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	return boardResult(snap)
}

func (s *server) toolAppResolveThread(ctx context.Context, args appResolveThreadArgs) callToolResult {
	if strings.TrimSpace(args.ThreadID) == "" || strings.TrimSpace(args.Resolution) == "" {
		return errResult(errors.New("thread_id and resolution are required"))
	}
	th, err := s.store.OperatorResolveThread(args.ThreadID, args.Resolution, args.Note, args.OwnershipUpdates)
	if err != nil {
		return errResult(fmt.Errorf("resolve thread failed: %w", err))
	}
	noteSuffix := ""
	if n := strings.TrimSpace(args.Note); n != "" {
		noteSuffix = " Note: " + n
	}
	notice := fmt.Sprintf(
		"[CONTROL ROOM] Coordination thread %s between %s and %s was resolved by operator as %s.%s",
		th.ThreadID, th.InitiatorSession, th.TargetSession, th.Status, noteSuffix,
	)
	s.enqueueControlRoomInjection(ctx, th.InitiatorSession, notice)
	wk := s.triggerControlRoomWakeup(ctx, wakeup.ControlRoomRequest{
		EventKey:         fmt.Sprintf("thr:%s:%s", th.ThreadID, th.Status),
		RepoRoot:         th.RepoRoot,
		RecipientSession: th.InitiatorSession,
		Action:           "resolve_thread",
		Title:            "[Control Room] Thread resolved",
		Message:          notice,
	})
	if th.TargetSession != th.InitiatorSession {
		s.enqueueControlRoomInjection(ctx, th.TargetSession, notice)
		wk2 := s.triggerControlRoomWakeup(ctx, wakeup.ControlRoomRequest{
			EventKey:         fmt.Sprintf("thr:%s:%s", th.ThreadID, th.Status),
			RepoRoot:         th.RepoRoot,
			RecipientSession: th.TargetSession,
			Action:           "resolve_thread",
			Title:            "[Control Room] Thread resolved",
			Message:          notice,
		})
		wk = pickPreferredWakeupSummary(wk, wk2)
	}
	s.invalidateInspectCache()
	snap, err := s.buildBoardSnapshot(ctx, args.RepoRoot, "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	snap.LastActionWakeup = wk
	return boardResult(snap)
}

func (s *server) toolAppSetKillSwitch(ctx context.Context, args appSetKillSwitchArgs) callToolResult {
	if args.Level < 0 || args.Level > 3 {
		return errResult(errors.New("level must be 0, 1, 2, or 3"))
	}
	if args.Level == 0 {
		return errResult(errors.New("clearing kill switch to level 0 requires operator Ed25519 signature via `coord-broker unkill --operator-pub <B64> --sig <B64> --nonce <N> --epoch <E>`"))
	}
	pol, err := policy.New(s.store, policy.Config{})
	if err != nil {
		return errResult(fmt.Errorf("init policy engine: %w", err))
	}
	if _, err := pol.TriggerKill(ctx, args.Level, strings.TrimSpace(args.Reason), "control-room"); err != nil {
		return errResult(fmt.Errorf("trigger kill switch failed: %w", err))
	}
	s.invalidateInspectCache()
	snap, err := s.buildBoardSnapshot(ctx, args.RepoRoot, "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	return boardResult(snap)
}

func (s *server) toolAppBudgetStatus(ctx context.Context, _ appBudgetStatusArgs) callToolResult {
	pol, err := policy.New(s.store, policy.Config{})
	if err != nil {
		return errResult(fmt.Errorf("init policy engine: %w", err))
	}
	ks, err := pol.GetKillState(ctx)
	if err != nil {
		return errResult(fmt.Errorf("read kill switch: %w", err))
	}
	budgets, err := s.listAutonomyBudgets(ctx)
	if err != nil {
		return errResult(fmt.Errorf("read autonomy budgets: %w", err))
	}
	if budgets == nil {
		budgets = []model.AutonomyBudget{}
	}
	return appJSONResult(appBudgetStatusOutput{
		KillSwitch: ks,
		Budgets:    budgets,
	})
}

func (s *server) toolAppDiffTimeline(ctx context.Context, args appDiffTimelineArgs) callToolResult {
	jobID := strings.TrimSpace(args.JobID)
	if jobID == "" {
		return errResult(errors.New("job_id is required"))
	}
	entries := make([]diffTimelineEntry, 0)

	// Check healing_jobs matching job_id.
	if rows, err := s.store.DB().QueryContext(ctx,
		`SELECT job_id, state, service, tier, head_sha, updated_at FROM healing_jobs WHERE job_id = ?`, jobID); err == nil {
		for rows.Next() {
			var id, state, svc, tier, sha, ts string
			if rows.Scan(&id, &state, &svc, &tier, &sha, &ts) == nil {
				entries = append(entries, diffTimelineEntry{
					Kind:      "healing_job",
					ID:        id,
					Summary:   fmt.Sprintf("service=%s tier=%s head=%s", svc, tier, sha),
					State:     state,
					Timestamp: ts,
				})
			}
		}
		_ = rows.Close()
	}

	// Check ship_events matching item_id or train_id.
	if rows, err := s.store.DB().QueryContext(ctx,
		`SELECT seq, event_type, item_id, train_id, created_at FROM ship_events WHERE item_id = ? OR train_id = ? ORDER BY seq ASC LIMIT 50`, jobID, jobID); err == nil {
		for rows.Next() {
			var seq int64
			var evType, itemID, trainID, ts string
			if rows.Scan(&seq, &evType, &itemID, &trainID, &ts) == nil {
				entries = append(entries, diffTimelineEntry{
					Kind:      "ship_event",
					ID:        fmt.Sprintf("ev-%d", seq),
					Summary:   fmt.Sprintf("%s item=%s train=%s", evType, itemID, trainID),
					Timestamp: ts,
				})
			}
		}
		_ = rows.Close()
	}

	// Check checkpoints matching session_id or ckpt_id.
	if rows, err := s.store.DB().QueryContext(ctx,
		`SELECT ckpt_id, kind, trigger_tool, health_state, git_head_sha, created_at FROM checkpoints WHERE session_id = ? OR ckpt_id = ? ORDER BY created_at DESC LIMIT 30`, jobID, jobID); err == nil {
		for rows.Next() {
			var cid, kind, tool, health, sha, ts string
			if rows.Scan(&cid, &kind, &tool, &health, &sha, &ts) == nil {
				entries = append(entries, diffTimelineEntry{
					Kind:      "checkpoint",
					ID:        cid,
					Summary:   fmt.Sprintf("kind=%s tool=%s head=%s", kind, tool, sha),
					State:     health,
					Timestamp: ts,
				})
			}
		}
		_ = rows.Close()
	}

	return appJSONResult(appDiffTimelineOutput{
		JobID:   jobID,
		Entries: entries,
	})
}

func (s *server) listAutonomyBudgets(ctx context.Context) ([]model.AutonomyBudget, error) {
	rows, err := s.store.DB().QueryContext(ctx,
		`SELECT scope, auto_prs_hour, max_auto_prs_hour, auto_deploys_l1_day, auto_deploys_l2_day, tokens_used_day, max_tokens_day, active_healers, max_active_healers, window_reset_at
		 FROM autonomy_budgets ORDER BY scope ASC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []model.AutonomyBudget
	for rows.Next() {
		var b model.AutonomyBudget
		var resetRaw string
		if err := rows.Scan(&b.Scope, &b.AutoPRsHour, &b.MaxAutoPRsHour, &b.AutoDeploysL1Day, &b.AutoDeploysL2Day, &b.TokensUsedDay, &b.MaxTokensDay, &b.ActiveHealers, &b.MaxActiveHealers, &resetRaw); err != nil {
			continue
		}
		if t, tErr := time.Parse(time.RFC3339Nano, resetRaw); tErr == nil {
			b.WindowResetAt = t.UTC()
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *server) listShipItems(ctx context.Context, repoRoot string, limit int) ([]model.ShipItem, error) {
	if limit <= 0 {
		limit = 40
	}
	query := `SELECT item_id, repo_root, session_id, branch, pinned_sha, state, priority, train_id, ejection_count, enqueued_at, updated_at FROM ship_items`
	var args []any
	if strings.TrimSpace(repoRoot) != "" {
		query += ` WHERE repo_root = ?`
		args = append(args, strings.TrimSpace(repoRoot))
	}
	query += ` ORDER BY updated_at DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.store.DB().QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []model.ShipItem
	for rows.Next() {
		var it model.ShipItem
		var enqRaw, updRaw string
		if err := rows.Scan(&it.ItemID, &it.RepoRoot, &it.SessionID, &it.Branch, &it.PinnedSHA, &it.State, &it.Priority, &it.TrainID, &it.EjectionCount, &enqRaw, &updRaw); err != nil {
			continue
		}
		if t, tErr := time.Parse(time.RFC3339Nano, enqRaw); tErr == nil {
			it.EnqueuedAt = t.UTC()
		}
		if t, tErr := time.Parse(time.RFC3339Nano, updRaw); tErr == nil {
			it.UpdatedAt = t.UTC()
		}
		out = append(out, it)
	}
	return out, rows.Err()
}

func (s *server) listHealingJobs(ctx context.Context, limit int) ([]model.HealingJob, error) {
	if limit <= 0 {
		limit = 40
	}
	rows, err := s.store.DB().QueryContext(ctx,
		`SELECT job_id, incident_id, fingerprint, repo_uid, service, tier, state, retry_count, spawn_depth, created_at, updated_at
		 FROM healing_jobs ORDER BY updated_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []model.HealingJob
	for rows.Next() {
		var hj model.HealingJob
		var cRaw, uRaw string
		if err := rows.Scan(&hj.JobID, &hj.IncidentID, &hj.Fingerprint, &hj.RepoUID, &hj.Service, &hj.Tier, &hj.State, &hj.RetryCount, &hj.SpawnDepth, &cRaw, &uRaw); err != nil {
			continue
		}
		if t, tErr := time.Parse(time.RFC3339Nano, cRaw); tErr == nil {
			hj.CreatedAt = t.UTC()
		}
		if t, tErr := time.Parse(time.RFC3339Nano, uRaw); tErr == nil {
			hj.UpdatedAt = t.UTC()
		}
		out = append(out, hj)
	}
	return out, rows.Err()
}
