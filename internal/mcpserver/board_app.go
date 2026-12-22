package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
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
	RepoRoot    string `json:"repo_root"`
	Resource    string `json:"resource"`
	IncludeDone bool   `json:"include_done"`
}

type appAddNoteArgs struct {
	SessionID   string `json:"session_id"`
	Note        string `json:"note"`
	IncludeDone bool   `json:"include_done"`
}

type appDismissNoteArgs struct {
	ID          string `json:"id"`
	IncludeDone bool   `json:"include_done"`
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
	StaleMinutes int  `json:"stale_minutes"`
	IncludeDone  bool `json:"include_done"`
}

type appResolveDecisionArgs struct {
	DecisionID           string `json:"decision_id"`
	Verdict              string `json:"verdict"`
	ExpectedDiffTreeHash string `json:"expected_diff_tree_hash"`
	Note                 string `json:"note"`
	IncludeDone          bool   `json:"include_done"`
}

type appSetKillSwitchArgs struct {
	Level       int    `json:"level"`
	Reason      string `json:"reason"`
	IncludeDone bool   `json:"include_done"`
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
	ActiveSessions  int `json:"active_sessions"`
	TotalSessions   int `json:"total_sessions"`
	StalledSessions int `json:"stalled_sessions"`
	ConflictPairs   int `json:"conflict_pairs"`
	MergeConflicts  int `json:"merge_conflicts"`
	OpenThreads     int `json:"open_threads"`
	AgreedThreads   int `json:"agreed_threads"`
	ActiveLocks     int `json:"active_locks"`
	BehindSessions  int `json:"behind_sessions"`
	PendingHandoff  int `json:"pending_handoffs"`
}

type boardSnapshot struct {
	GeneratedAt string                    `json:"generated_at"`
	FilterRepo  string                    `json:"filter_repo,omitempty"`
	Repos       []string                  `json:"repos"`
	Sessions    []model.ReconciledSession `json:"sessions"`
	Worktrees   []model.WorktreeSnapshot  `json:"worktrees"`
	Threads     []model.CoordThread       `json:"threads"`
	Locks       []model.ResourceLock      `json:"locks"`
	Handoffs    []model.HandoffJob        `json:"handoffs"`
	Notes       []model.OverseerNote      `json:"notes"`
	Decisions   []model.DecisionCard      `json:"decisions,omitempty"`
	KillSwitch  *model.KillSwitchState    `json:"kill_switch,omitempty"`
	Budgets     []model.AutonomyBudget    `json:"budgets,omitempty"`
	TrainItems  []model.ShipItem          `json:"train_items,omitempty"`
	Invariants  []model.InvariantRecord   `json:"invariants,omitempty"`
	HealingJobs []model.HealingJob        `json:"healing_jobs,omitempty"`
	Summary     boardSummary              `json:"summary"`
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
					"stale_minutes": {Type: "integer", Description: "Idle threshold in minutes (default 20)."},
					"include_done":  {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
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
					"include_done":            {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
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
	}
}

func (s *server) buildBoardSnapshot(ctx context.Context, filterRepo, cwd string, includeDone bool) (boardSnapshot, error) {
	rctx, rcancel := context.WithTimeout(ctx, time.Second)
	reconcile.ReconcileAntigravitySessions(rctx, s.store, os.Getenv("ANTIGRAVITY_LS_ADDRESS"), os.Getenv("ANTIGRAVITY_CSRF_TOKEN"), 20*time.Minute)
	rcancel()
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

	repoSet := make(map[string]struct{})
	for _, sess := range rawSessions {
		if r := strings.TrimSpace(sess.RepoRoot); r != "" {
			repoSet[r] = struct{}{}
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
			rs, wts, inspErr := reconcile.InspectRepo(ctx, s.store, r, includeDone)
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

	threads, err := s.store.ListRecentThreads(resolvedRepo, 40)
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
		decisions []model.DecisionCard
		killState *model.KillSwitchState
		budgets   []model.AutonomyBudget
	)
	if pol, pErr := policy.New(s.store, policy.Config{}); pErr == nil {
		if ks, kErr := pol.GetKillState(ctx); kErr == nil {
			killState = &ks
		}
		if ds, dErr := pol.ListPending(ctx, ""); dErr == nil && len(ds) > 0 {
			decisions = ds
		}
	}
	budgets = s.listAutonomyBudgets(ctx)

	return boardSnapshot{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		FilterRepo:  resolvedRepo,
		Repos:       repos,
		Sessions:    reconciled,
		Worktrees:   worktrees,
		Threads:     threads,
		Locks:       locks,
		Handoffs:    handoffs,
		Notes:       notes,
		Decisions:   decisions,
		KillSwitch:  killState,
		Budgets:     budgets,
		Summary:     summary,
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
	if strings.TrimSpace(args.SessionID) == "" {
		return errResult(errors.New("session_id is required"))
	}
	if _, err := s.store.MarkSessionDone(args.SessionID); err != nil {
		return errResult(fmt.Errorf("mark session done failed: %w", err))
	}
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
	snap, err := s.buildBoardSnapshot(ctx, "", "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	return boardResult(snap)
}

func (s *server) toolAppAddNote(ctx context.Context, args appAddNoteArgs) callToolResult {
	if _, err := s.store.AddOverseerNote(args.SessionID, args.Note); err != nil {
		return errResult(fmt.Errorf("add note failed: %w", err))
	}
	snap, err := s.buildBoardSnapshot(ctx, "", "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	return boardResult(snap)
}

func (s *server) toolAppDismissNote(ctx context.Context, args appDismissNoteArgs) callToolResult {
	if err := s.store.AckOverseerNote(args.ID); err != nil {
		return errResult(fmt.Errorf("dismiss note failed: %w", err))
	}
	snap, err := s.buildBoardSnapshot(ctx, "", "", args.IncludeDone)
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
	return jsonResult(appOpenEditorOutput{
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
	reconcile.ReconcileAntigravitySessions(
		ctx,
		s.store,
		os.Getenv("ANTIGRAVITY_LS_ADDRESS"),
		os.Getenv("ANTIGRAVITY_CSRF_TOKEN"),
		time.Duration(mins)*time.Minute,
	)
	snap, err := s.buildBoardSnapshot(ctx, "", "", args.IncludeDone)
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
	if _, err := pol.ResolveDecision(ctx, policy.ResolveDecisionRequest{
		DecisionID:           strings.TrimSpace(args.DecisionID),
		Status:               strings.TrimSpace(args.Verdict),
		ExpectedDiffTreeHash: strings.TrimSpace(args.ExpectedDiffTreeHash),
		Note:                 strings.TrimSpace(args.Note),
		LocalHumanUI:         true,
	}); err != nil {
		return errResult(fmt.Errorf("resolve decision failed: %w", err))
	}
	snap, err := s.buildBoardSnapshot(ctx, "", "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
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
	snap, err := s.buildBoardSnapshot(ctx, "", "", args.IncludeDone)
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
	budgets := s.listAutonomyBudgets(ctx)
	if budgets == nil {
		budgets = []model.AutonomyBudget{}
	}
	return jsonResult(appBudgetStatusOutput{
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

	return jsonResult(appDiffTimelineOutput{
		JobID:   jobID,
		Entries: entries,
	})
}

func (s *server) listAutonomyBudgets(ctx context.Context) []model.AutonomyBudget {
	rows, err := s.store.DB().QueryContext(ctx,
		`SELECT scope, auto_prs_hour, max_auto_prs_hour, auto_deploys_l1_day, auto_deploys_l2_day, tokens_used_day, max_tokens_day, active_healers, max_active_healers, window_reset_at
		 FROM autonomy_budgets ORDER BY scope ASC`)
	if err != nil {
		return nil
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
	return out
}

func (s *server) listShipItems(ctx context.Context, repoRoot string, limit int) []model.ShipItem {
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
		return nil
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
	return out
}

func (s *server) listHealingJobs(ctx context.Context, limit int) []model.HealingJob {
	if limit <= 0 {
		limit = 40
	}
	rows, err := s.store.DB().QueryContext(ctx,
		`SELECT job_id, incident_id, fingerprint, repo_uid, service, tier, state, retry_count, spawn_depth, created_at, updated_at
		 FROM healing_jobs ORDER BY updated_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil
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
	return out
}
