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

	"github.com/Jin-Doh/coord-broker/internal/model"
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

type boardSummary struct {
	ActiveSessions int `json:"active_sessions"`
	TotalSessions  int `json:"total_sessions"`
	ConflictPairs  int `json:"conflict_pairs"`
	MergeConflicts int `json:"merge_conflicts"`
	OpenThreads    int `json:"open_threads"`
	AgreedThreads  int `json:"agreed_threads"`
	ActiveLocks    int `json:"active_locks"`
	BehindSessions int `json:"behind_sessions"`
	PendingHandoff int `json:"pending_handoffs"`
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
		for _, sess := range rawSessions {
			if strings.TrimSpace(sess.RepoRoot) == r {
				if _, dup := seenSess[sess.SessionID]; !dup {
					seenSess[sess.SessionID] = struct{}{}
					reconciled = append(reconciled, model.ReconciledSession{Session: sess})
				}
			}
		}
	}
	if resolvedRepo == "" {
		for _, sess := range rawSessions {
			if _, dup := seenSess[sess.SessionID]; !dup {
				seenSess[sess.SessionID] = struct{}{}
				reconciled = append(reconciled, model.ReconciledSession{Session: sess})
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
