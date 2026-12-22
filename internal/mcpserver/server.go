package mcpserver

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	// ProtocolVersion is the MCP protocol version negotiated by this server.
	ProtocolVersion = "2024-11-05"
	serverName      = "coord-broker"
	serverVersion   = "1.0.0"
)

const (
	rpcErrParseError     = -32700
	rpcErrInvalidRequest = -32600
	rpcErrMethodNotFound = -32601
	rpcErrInvalidParams  = -32602
)

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type initializeResult struct {
	ProtocolVersion string             `json:"protocolVersion"`
	Capabilities    serverCapabilities `json:"capabilities"`
	ServerInfo      serverInfo         `json:"serverInfo"`
}

type serverCapabilities struct {
	Tools     toolsCapability      `json:"tools"`
	Resources *resourcesCapability `json:"resources,omitempty"`
}

type toolsCapability struct{}

type serverInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type schemaProperty struct {
	Type        string          `json:"type,omitempty"`
	Description string          `json:"description,omitempty"`
	Items       *schemaProperty `json:"items,omitempty"`
}

type inputSchema struct {
	Type                 string                    `json:"type"`
	Properties           map[string]schemaProperty `json:"properties"`
	Required             []string                  `json:"required,omitempty"`
	AdditionalProperties bool                      `json:"additionalProperties"`
}

type toolDef struct {
	Name        string      `json:"name"`
	Title       string      `json:"title,omitempty"`
	Description string      `json:"description"`
	InputSchema inputSchema `json:"inputSchema"`
	Meta        *toolMeta   `json:"_meta,omitempty"`
}

type listToolsResult struct {
	Tools []toolDef `json:"tools"`
}

type callToolParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

type contentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type callToolResult struct {
	Content           []contentBlock `json:"content"`
	StructuredContent any            `json:"structuredContent,omitempty"`
	IsError           bool           `json:"isError,omitempty"`
}

// Tool argument structs.
type registerSessionArgs struct {
	SessionID        string                 `json:"session_id"`
	RepoRoot         string                 `json:"repo_root"`
	WorktreePath     string                 `json:"worktree_path"`
	Branch           string                 `json:"branch"`
	BaseCommitSHA    string                 `json:"base_commit_sha"`
	BehindMain       int                    `json:"behind_main"`
	Status           string                 `json:"status"`
	Summary          string                 `json:"summary"`
	ClaimedPaths     []string               `json:"claimed_paths"`
	ClaimedResources []string               `json:"claimed_resources"`
	DelegatedIssues  []model.DelegatedIssue `json:"delegated_issues"`
}

type listActiveSessionsArgs struct {
	RepoRoot    string `json:"repo_root"`
	Cwd         string `json:"cwd"`
	IncludeDone bool   `json:"include_done"`
}

type listActiveSessionsOutput struct {
	RepoRoot      string                    `json:"repo_root,omitempty"`
	Sessions      []model.ReconciledSession `json:"sessions"`
	Worktrees     []model.WorktreeSnapshot  `json:"worktrees,omitempty"`
	ResourceLocks []model.ResourceLock      `json:"resource_locks"`
}

type claimResourceArgs struct {
	RepoRoot     string `json:"repo_root"`
	Resource     string `json:"resource"`
	OwnerSession string `json:"owner_session"`
	Reason       string `json:"reason"`
	TTLSeconds   int    `json:"ttl_seconds"`
}

type releaseResourceArgs struct {
	RepoRoot     string `json:"repo_root"`
	Resource     string `json:"resource"`
	OwnerSession string `json:"owner_session"`
}

type releaseResourceOutput struct {
	Released bool   `json:"released"`
	RepoRoot string `json:"repo_root"`
	Resource string `json:"resource"`
}

type coordinateSessionArgs struct {
	ThreadID         string          `json:"thread_id"`
	RepoRoot         string          `json:"repo_root"`
	InitiatorSession string          `json:"initiator_session"`
	TargetSession    string          `json:"target_session"`
	Intent           string          `json:"intent"`
	Round            int             `json:"round"`
	Payload          json.RawMessage `json:"payload"`
	LeaseTTLSeconds  int             `json:"lease_ttl_seconds"`
}

type replyCoordinationArgs struct {
	ThreadID        string          `json:"thread_id"`
	SenderSession   string          `json:"sender_session"`
	Intent          string          `json:"intent"`
	Round           int             `json:"round"`
	Payload         json.RawMessage `json:"payload"`
	LeaseTTLSeconds int             `json:"lease_ttl_seconds"`
}

type commitCoordinationArgs struct {
	ThreadID          string                  `json:"thread_id"`
	ActorSession      string                  `json:"actor_session"`
	Agreed            bool                    `json:"agreed"`
	OwnershipUpdates  []model.OwnershipUpdate `json:"ownership_updates"`
	EscalationSummary string                  `json:"escalation_summary"`
}

type getThreadArgs struct {
	ThreadID string `json:"thread_id"`
}

type setPendingExternalArgs struct {
	SessionID string `json:"session_id"`
	Clear     bool   `json:"clear"`
	Kind      string `json:"kind"`
	Ref       string `json:"ref"`
	Note      string `json:"note"`
}

type setPendingExternalOutput struct {
	SessionID       string                 `json:"session_id"`
	Cleared         bool                   `json:"cleared"`
	PendingExternal *model.PendingExternal `json:"pending_external,omitempty"`
}

type yieldUntilArgs struct {
	SessionID          string          `json:"session_id"`
	RepoRoot           string          `json:"repo_root"`
	Mode               string          `json:"mode"`
	Predicate          json.RawMessage `json:"predicate"`
	ResumePrompt       string          `json:"resume_prompt"`
	IdempotencyKey     string          `json:"idempotency_key"`
	AllowBatonRespawn  *bool           `json:"allow_baton_respawn"`
	ExpectedFenceEpoch int64           `json:"expected_fence_epoch"`
	TTLSeconds         int             `json:"ttl_seconds"`
}

type enqueueShipArgs struct {
	ItemID        string   `json:"item_id"`
	RepoRoot      string   `json:"repo_root"`
	SessionID     string   `json:"session_id"`
	Branch        string   `json:"branch"`
	BaseSHA       string   `json:"base_sha"`
	MRIID         int64    `json:"mr_iid"`
	Priority      string   `json:"priority"`
	DependsOn     []string `json:"depends_on"`
	DeployTargets []string `json:"deploy_targets"`
	TouchedFiles  []string `json:"touched_files"`
}

type trainStatusArgs struct {
	RepoRoot string `json:"repo_root"`
	Limit    int    `json:"limit"`
}

type trainStatusOutput struct {
	RepoRoot string           `json:"repo_root,omitempty"`
	Items    []model.ShipItem `json:"items"`
}

type registerInvariantArgs struct {
	ID              string          `json:"id"`
	RepoRoot        string          `json:"repo_root"`
	OwnerSession    string          `json:"owner_session"`
	AuthorityClass  string          `json:"authority_class"`
	Source          string          `json:"source"`
	Tier            string          `json:"tier"`
	Severity        string          `json:"severity"`
	Kind            string          `json:"kind"`
	TargetGlobs     []string        `json:"target_globs"`
	ExcludeGlobs    []string        `json:"exclude_globs"`
	PrefilterTokens []string        `json:"prefilter_tokens"`
	Spec            json.RawMessage `json:"spec"`
	Witness         json.RawMessage `json:"witness"`
}

type promoteImmunityArgs struct {
	InvariantID string `json:"invariant_id"`
}

type overrideInvariantArgs struct {
	InvariantID       string `json:"invariant_id"`
	VerifiedSessionID string `json:"verified_session_id"`
	FilePath          string `json:"file_path"`
	TreeOID           string `json:"tree_oid"`
	Reason            string `json:"reason"`
}

type allocSequenceArgs struct {
	RepoRoot        string `json:"repo_root"`
	Namespace       string `json:"namespace"`
	SessionID       string `json:"session_id"`
	Slug            string `json:"slug"`
	RelPathTemplate string `json:"rel_path_template"`
	HighWaterMark   int    `json:"high_water_mark"`
	TTLSeconds      int    `json:"ttl_seconds"`
}

type server struct {
	store  *store.Store
	logger *log.Logger
	mu     sync.Mutex
	out    io.Writer
}

// Serve runs the stdio JSON-RPC 2.0 MCP server until EOF or ctx cancellation.
func Serve(ctx context.Context, st *store.Store, in io.Reader, out io.Writer) error {
	if st == nil {
		return errors.New("mcpserver: store is required")
	}
	s := &server{
		store:  st,
		logger: log.New(os.Stderr, "[coord-broker mcp] ", log.LstdFlags),
		out:    out,
	}

	reader := bufio.NewReaderSize(in, 64*1024)
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		line, err := reader.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			s.handleLine(ctx, bytes.TrimSpace(line))
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("read json-rpc input: %w", err)
		}
	}
}

func (s *server) writeResponse(resp rpcResponse) {
	if resp.JSONRPC == "" {
		resp.JSONRPC = "2.0"
	}
	if len(resp.ID) == 0 {
		resp.ID = json.RawMessage("null")
	}
	data, err := json.Marshal(resp)
	if err != nil {
		s.logger.Printf("marshal response failed: %v", err)
		return
	}
	data = append(data, '\n')
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.out.Write(data); err != nil {
		s.logger.Printf("write response failed: %v", err)
	}
}

func (s *server) handleLine(ctx context.Context, line []byte) {
	var req rpcRequest
	if err := json.Unmarshal(line, &req); err != nil {
		s.writeResponse(rpcResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error:   &rpcError{Code: rpcErrParseError, Message: fmt.Sprintf("parse error: %v", err)},
		})
		return
	}

	isNotification := len(bytes.TrimSpace(req.ID)) == 0
	if req.JSONRPC != "2.0" || strings.TrimSpace(req.Method) == "" {
		if !isNotification {
			s.writeResponse(rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: rpcErrInvalidRequest, Message: "invalid JSON-RPC 2.0 request"},
			})
		}
		return
	}

	if isNotification {
		return
	}

	switch req.Method {
	case "initialize":
		s.writeResponse(rpcResponse{
			ID: req.ID,
			Result: initializeResult{
				ProtocolVersion: ProtocolVersion,
				Capabilities: serverCapabilities{
					Tools:     toolsCapability{},
					Resources: &resourcesCapability{},
				},
				ServerInfo: serverInfo{Name: serverName, Version: serverVersion},
			},
		})
	case "ping":
		s.writeResponse(rpcResponse{
			ID:     req.ID,
			Result: struct{}{},
		})
	case "resources/list":
		s.writeResponse(rpcResponse{
			ID:     req.ID,
			Result: listResourcesResult{Resources: resourceDefinitions()},
		})
	case "resources/read":
		res, rpcErr := s.handleResourcesRead(req.Params)
		if rpcErr != nil {
			s.writeResponse(rpcResponse{ID: req.ID, Error: rpcErr})
			return
		}
		s.writeResponse(rpcResponse{ID: req.ID, Result: res})
	case "tools/list":
		s.writeResponse(rpcResponse{
			ID:     req.ID,
			Result: listToolsResult{Tools: toolDefinitions()},
		})
	case "tools/call":
		var params callToolParams
		if err := json.Unmarshal(req.Params, &params); err != nil {
			s.writeResponse(rpcResponse{
				ID:    req.ID,
				Error: &rpcError{Code: rpcErrInvalidParams, Message: fmt.Sprintf("invalid tools/call params: %v", err)},
			})
			return
		}
		res, rpcErr := s.callTool(ctx, params.Name, params.Arguments)
		if rpcErr != nil {
			s.writeResponse(rpcResponse{ID: req.ID, Error: rpcErr})
			return
		}
		s.writeResponse(rpcResponse{ID: req.ID, Result: res})
	default:
		s.writeResponse(rpcResponse{
			ID:    req.ID,
			Error: &rpcError{Code: rpcErrMethodNotFound, Message: fmt.Sprintf("method not found: %s", req.Method)},
		})
	}
}

func (s *server) callTool(ctx context.Context, name string, rawArgs json.RawMessage) (callToolResult, *rpcError) {
	switch name {
	case "coord_register_session":
		var args registerSessionArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolRegisterSession(ctx, args), nil

	case "coord_list_active_sessions":
		var args listActiveSessionsArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolListActiveSessions(ctx, args), nil

	case "coord_claim_resource":
		var args claimResourceArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolClaimResource(args), nil

	case "coord_release_resource":
		var args releaseResourceArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolReleaseResource(args), nil

	case "coord_coordinate_session":
		var args coordinateSessionArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolCoordinateSession(args), nil

	case "coord_reply_coordination":
		var args replyCoordinationArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolReplyCoordination(args), nil

	case "coord_commit_coordination":
		var args commitCoordinationArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolCommitCoordination(args), nil

	case "coord_get_thread":
		var args getThreadArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolGetThread(args), nil

	case "coord_set_pending_external":
		var args setPendingExternalArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolSetPendingExternal(args), nil

	case "coord_open_board", "coord_app_snapshot":
		var args openBoardArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolOpenBoard(ctx, args), nil

	case "coord_app_mark_session_done":
		var args appMarkDoneArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppMarkSessionDone(ctx, args), nil

	case "coord_app_release_lock":
		var args appReleaseLockArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppReleaseLock(ctx, args), nil

	case "coord_app_add_note":
		var args appAddNoteArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppAddNote(ctx, args), nil

	case "coord_app_dismiss_note":
		var args appDismissNoteArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppDismissNote(ctx, args), nil

	case "coord_app_open_editor":
		var args appOpenEditorArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppOpenEditor(args), nil

	case "coord_app_prune_stale":
		var args appPruneStaleArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppPruneStale(ctx, args), nil

	case "coord_app_resolve_decision":
		var args appResolveDecisionArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppResolveDecision(ctx, args), nil

	case "coord_app_set_kill_switch":
		var args appSetKillSwitchArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppSetKillSwitch(ctx, args), nil

	case "coord_app_budget_status":
		var args appBudgetStatusArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppBudgetStatus(ctx, args), nil

	case "coord_app_diff_timeline":
		var args appDiffTimelineArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppDiffTimeline(ctx, args), nil

	default:
		return callToolResult{}, &rpcError{
			Code:    rpcErrMethodNotFound,
			Message: fmt.Sprintf("unknown tool: %s", name),
		}
	}
}

func (s *server) toolRegisterSession(ctx context.Context, args registerSessionArgs) callToolResult {
	if strings.TrimSpace(args.SessionID) == "" {
		return errResult(errors.New("session_id is required"))
	}
	repoRoot := strings.TrimSpace(args.RepoRoot)
	wtPath := strings.TrimSpace(args.WorktreePath)
	branch := strings.TrimSpace(args.Branch)
	baseSHA := strings.TrimSpace(args.BaseCommitSHA)
	behindMain := args.BehindMain

	if wtPath != "" && (repoRoot == "" || branch == "" || baseSHA == "") {
		gitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		rr, wt, br, sha, behind, ok := reconcile.ResolveGitInfo(gitCtx, wtPath)
		cancel()
		if ok {
			if repoRoot == "" {
				repoRoot = rr
			}
			wtPath = wt
			if branch == "" {
				branch = br
			}
			if baseSHA == "" {
				baseSHA = sha
			}
			if behindMain == 0 {
				behindMain = behind
			}
		}
	}

	rec, err := s.store.UpsertSession(model.SessionRecord{
		SessionID:        args.SessionID,
		RepoRoot:         repoRoot,
		WorktreePath:     wtPath,
		Branch:           branch,
		BaseCommitSHA:    baseSHA,
		BehindMain:       behindMain,
		Status:           args.Status,
		Summary:          args.Summary,
		ClaimedPaths:     args.ClaimedPaths,
		ClaimedResources: args.ClaimedResources,
		DelegatedIssues:  args.DelegatedIssues,
	})
	if err != nil {
		return errResult(fmt.Errorf("register session failed: %w", err))
	}
	return jsonResult(rec)
}

func (s *server) toolListActiveSessions(ctx context.Context, args listActiveSessionsArgs) callToolResult {
	rctx, rcancel := context.WithTimeout(ctx, time.Second)
	reconcile.ReconcileAntigravitySessions(rctx, s.store, os.Getenv("ANTIGRAVITY_LS_ADDRESS"), os.Getenv("ANTIGRAVITY_CSRF_TOKEN"), 20*time.Minute)
	rcancel()

	repoRoot := strings.TrimSpace(args.RepoRoot)
	target := repoRoot
	if target == "" {
		target = strings.TrimSpace(args.Cwd)
	}
	if target != "" {
		gitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		rr, _, _, _, _, ok := reconcile.ResolveGitInfo(gitCtx, target)
		cancel()
		if ok && rr != "" {
			repoRoot = rr
		}
	}

	var out listActiveSessionsOutput
	out.RepoRoot = repoRoot

	if repoRoot != "" {
		reconciled, worktrees, err := reconcile.InspectRepo(ctx, s.store, repoRoot, args.IncludeDone)
		if err != nil {
			return errResult(fmt.Errorf("inspect repo %s failed: %w", repoRoot, err))
		}
		out.Sessions = reconciled
		out.Worktrees = worktrees
	} else {
		sessions, err := s.store.ListActiveSessions("", args.IncludeDone)
		if err != nil {
			return errResult(fmt.Errorf("list active sessions failed: %w", err))
		}
		now := time.Now().UTC()
		stalledAfter := reconcile.StalledThreshold()
		out.Sessions = make([]model.ReconciledSession, 0, len(sessions))
		for _, sess := range sessions {
			stalled, reason, idleSec := reconcile.EvaluateSessionStalled(sess, now, stalledAfter)
			out.Sessions = append(out.Sessions, model.ReconciledSession{
				Session:       sess,
				Stalled:       stalled,
				StalledReason: reason,
				IdleSeconds:   idleSec,
			})
		}
	}

	locks, err := s.store.ListResourceLocks(repoRoot)
	if err != nil {
		return errResult(fmt.Errorf("list resource locks failed: %w", err))
	}
	if locks == nil {
		locks = []model.ResourceLock{}
	}
	out.ResourceLocks = locks
	return jsonResult(out)
}

func (s *server) toolClaimResource(args claimResourceArgs) callToolResult {
	if strings.TrimSpace(args.RepoRoot) == "" || strings.TrimSpace(args.Resource) == "" || strings.TrimSpace(args.OwnerSession) == "" {
		return errResult(errors.New("repo_root, resource, and owner_session are required"))
	}
	ttl := time.Duration(args.TTLSeconds) * time.Second
	lock, err := s.store.AcquireResourceLock(args.RepoRoot, args.Resource, args.OwnerSession, args.Reason, ttl)
	if err != nil {
		var conflict *store.LockConflictError
		if errors.As(err, &conflict) {
			return errResult(fmt.Errorf("resource lock conflict: %s — wait with `coord-broker watch resource --repo %s --name %s` or coordinate with owner session %s", conflict.Error(), conflict.RepoRoot, conflict.Resource, conflict.OwnerSession))
		}
		return errResult(fmt.Errorf("claim resource failed: %w", err))
	}
	return jsonResult(lock)
}

func (s *server) toolReleaseResource(args releaseResourceArgs) callToolResult {
	if strings.TrimSpace(args.RepoRoot) == "" || strings.TrimSpace(args.Resource) == "" || strings.TrimSpace(args.OwnerSession) == "" {
		return errResult(errors.New("repo_root, resource, and owner_session are required"))
	}
	if err := s.store.ReleaseResourceLock(args.RepoRoot, args.Resource, args.OwnerSession); err != nil {
		return errResult(fmt.Errorf("release resource failed: %w", err))
	}
	return jsonResult(releaseResourceOutput{
		Released: true,
		RepoRoot: args.RepoRoot,
		Resource: args.Resource,
	})
}

func normalizeJSONPayload(raw json.RawMessage) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return raw
	}
	var encoded string
	if err := json.Unmarshal(trimmed, &encoded); err != nil {
		return raw
	}
	inner := bytes.TrimSpace([]byte(encoded))
	if len(inner) > 0 && (inner[0] == '{' || inner[0] == '[') && json.Valid(inner) {
		return json.RawMessage(inner)
	}
	return raw
}

func (s *server) toolCoordinateSession(args coordinateSessionArgs) callToolResult {
	if strings.TrimSpace(args.RepoRoot) == "" || strings.TrimSpace(args.InitiatorSession) == "" || strings.TrimSpace(args.TargetSession) == "" || strings.TrimSpace(args.Intent) == "" {
		return errResult(errors.New("repo_root, initiator_session, target_session, and intent are required"))
	}
	res, err := s.store.OpenOrAdvanceCoordination(store.CoordRequest{
		ThreadID:         args.ThreadID,
		RepoRoot:         args.RepoRoot,
		InitiatorSession: args.InitiatorSession,
		TargetSession:    args.TargetSession,
		Intent:           args.Intent,
		Round:            args.Round,
		Payload:          normalizeJSONPayload(args.Payload),
		LeaseTTL:         time.Duration(args.LeaseTTLSeconds) * time.Second,
	})
	if err != nil {
		if errors.Is(err, store.ErrSessionBusy) {
			return errResult(fmt.Errorf("cannot open coordination: %w — check active threads with coord_list_active_sessions or wait with `coord-broker watch session`", err))
		}
		return errResult(fmt.Errorf("coordinate session failed: %w", err))
	}
	return jsonResult(res)
}

func (s *server) toolReplyCoordination(args replyCoordinationArgs) callToolResult {
	if strings.TrimSpace(args.ThreadID) == "" || strings.TrimSpace(args.SenderSession) == "" || strings.TrimSpace(args.Intent) == "" {
		return errResult(errors.New("thread_id, sender_session, and intent are required"))
	}
	res, err := s.store.ReplyCoordination(
		args.ThreadID,
		args.SenderSession,
		args.Intent,
		args.Round,
		normalizeJSONPayload(args.Payload),
		time.Duration(args.LeaseTTLSeconds)*time.Second,
	)
	if err != nil {
		return errResult(fmt.Errorf("reply coordination failed: %w", err))
	}
	return jsonResult(res)
}

func (s *server) toolCommitCoordination(args commitCoordinationArgs) callToolResult {
	if strings.TrimSpace(args.ThreadID) == "" || strings.TrimSpace(args.ActorSession) == "" {
		return errResult(errors.New("thread_id and actor_session are required"))
	}
	th, err := s.store.CommitCoordination(store.CommitRequest{
		ThreadID:          args.ThreadID,
		ActorSession:      args.ActorSession,
		Agreed:            args.Agreed,
		OwnershipUpdates:  args.OwnershipUpdates,
		EscalationSummary: args.EscalationSummary,
	})
	if err != nil {
		return errResult(fmt.Errorf("commit coordination failed: %w", err))
	}
	return jsonResult(th)
}

func (s *server) toolGetThread(args getThreadArgs) callToolResult {
	if strings.TrimSpace(args.ThreadID) == "" {
		return errResult(errors.New("thread_id is required"))
	}
	th, err := s.store.GetThread(args.ThreadID)
	if err != nil {
		return errResult(fmt.Errorf("get thread failed: %w", err))
	}
	return jsonResult(th)
}

func (s *server) toolSetPendingExternal(args setPendingExternalArgs) callToolResult {
	if strings.TrimSpace(args.SessionID) == "" {
		return errResult(errors.New("session_id is required"))
	}
	var pending *model.PendingExternal
	if !args.Clear && (strings.TrimSpace(args.Kind) != "" || strings.TrimSpace(args.Ref) != "") {
		pending = &model.PendingExternal{
			Kind:      strings.TrimSpace(args.Kind),
			Ref:       strings.TrimSpace(args.Ref),
			Note:      strings.TrimSpace(args.Note),
			StartedAt: time.Now().UTC(),
		}
	}
	if err := s.store.SetPendingExternal(args.SessionID, pending); err != nil {
		return errResult(fmt.Errorf("set pending external failed: %w", err))
	}
	return jsonResult(setPendingExternalOutput{
		SessionID:       args.SessionID,
		Cleared:         pending == nil,
		PendingExternal: pending,
	})
}

func decodeStrictArgs(raw json.RawMessage, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		trimmed = []byte("{}")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("invalid arguments: %w", err)
	}
	return nil
}

func jsonResult(v any) callToolResult {
	data, err := json.Marshal(v)
	if err != nil {
		return errResult(fmt.Errorf("marshal result failed: %w", err))
	}
	return callToolResult{
		Content: []contentBlock{{Type: "text", Text: string(data)}},
	}
}

func errResult(err error) callToolResult {
	return callToolResult{
		Content: []contentBlock{{Type: "text", Text: err.Error()}},
		IsError: true,
	}
}

func toolDefinitions() []toolDef {
	defs := []toolDef{
		{
			Name:        "coord_register_session",
			Description: "Register or update this session's ownership claims, status, and git worktree metadata in coord-broker.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"session_id":        {Type: "string", Description: "Unique session/conversation ID."},
					"repo_root":         {Type: "string", Description: "Shared git repository root path."},
					"worktree_path":     {Type: "string", Description: "Session worktree path."},
					"branch":            {Type: "string", Description: "Active git branch."},
					"base_commit_sha":   {Type: "string", Description: "Current HEAD commit SHA."},
					"behind_main":       {Type: "integer", Description: "Commits behind origin/main."},
					"status":            {Type: "string", Description: "analyzing|coordinating|implementing|blocked|done"},
					"summary":           {Type: "string", Description: "Short summary of active scope."},
					"claimed_paths":     {Type: "array", Description: "Owned repo-relative paths or directory prefixes.", Items: &schemaProperty{Type: "string"}},
					"claimed_resources": {Type: "array", Description: "Non-file shared resources claimed.", Items: &schemaProperty{Type: "string"}},
					"delegated_issues": {
						Type:        "array",
						Description: "Issues exclusively delegated to this session. Each object: {issue (string), owner (string), from_session (optional string)}.",
						Items:       &schemaProperty{Type: "object"},
					},
				},
				Required:             []string{"session_id"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_list_active_sessions",
			Description: "List active sessions reconciled against git worktree ground truth, unclaimed dirty files, conflicts, and resource locks.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"repo_root":    {Type: "string", Description: "Optional shared git repository root path."},
					"cwd":          {Type: "string", Description: "Optional working directory used to resolve repo_root."},
					"include_done": {Type: "boolean", Description: "Include sessions marked done."},
				},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_claim_resource",
			Description: "Acquire an exclusive lease lock on a non-file shared resource (e.g., staging-deploy, pg-migration).",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"repo_root":     {Type: "string", Description: "Shared git repository root path."},
					"resource":      {Type: "string", Description: "Logical resource name."},
					"owner_session": {Type: "string", Description: "Session ID requesting the lock."},
					"reason":        {Type: "string", Description: "Why this resource is locked."},
					"ttl_seconds":   {Type: "integer", Description: "Optional lease TTL in seconds (default 120)."},
				},
				Required:             []string{"repo_root", "resource", "owner_session"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_release_resource",
			Description: "Release an exclusive shared resource lock held by owner_session.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"repo_root":     {Type: "string", Description: "Shared git repository root path."},
					"resource":      {Type: "string", Description: "Logical resource name."},
					"owner_session": {Type: "string", Description: "Session ID releasing the lock."},
				},
				Required:             []string{"repo_root", "resource", "owner_session"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_coordinate_session",
			Description: "Open or advance a bounded 3-round horizontal coordination thread with a sibling session.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"thread_id":         {Type: "string", Description: "Optional existing thread ID."},
					"repo_root":         {Type: "string", Description: "Shared git repository root path."},
					"initiator_session": {Type: "string", Description: "Initiating session ID."},
					"target_session":    {Type: "string", Description: "Target sibling session ID."},
					"intent":            {Type: "string", Description: "Coordination intent (e.g., claim_split, defer, handoff)."},
					"round":             {Type: "integer", Description: "Optional explicit round number (0 auto-advances)."},
					"payload":           {Type: "object", Description: "Structured JSON object for this round (not a JSON-encoded string)."},
					"lease_ttl_seconds": {Type: "integer", Description: "Optional lease TTL in seconds (default 120)."},
				},
				Required:             []string{"repo_root", "initiator_session", "target_session", "intent"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_reply_coordination",
			Description: "Append a reply round to an open coordination thread (escalates automatically past round 3).",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"thread_id":         {Type: "string", Description: "Coordination thread ID."},
					"sender_session":    {Type: "string", Description: "Replying session ID (initiator or target)."},
					"intent":            {Type: "string", Description: "Reply intent."},
					"round":             {Type: "integer", Description: "Optional explicit round number (0 auto-advances)."},
					"payload":           {Type: "object", Description: "Structured JSON object for this reply (not a JSON-encoded string)."},
					"lease_ttl_seconds": {Type: "integer", Description: "Optional lease TTL in seconds (default 120)."},
				},
				Required:             []string{"thread_id", "sender_session", "intent"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_commit_coordination",
			Description: "Atomically finalize a coordination thread as agreed (applying ownership updates) or escalated.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"thread_id":          {Type: "string", Description: "Coordination thread ID."},
					"actor_session":      {Type: "string", Description: "Session committing the resolution."},
					"agreed":             {Type: "boolean", Description: "True if agreement reached; false to escalate."},
					"ownership_updates":  {Type: "array", Description: "Ownership updates applied atomically on agreement. Each object: {session_id (required string), claimed_paths (optional string[]), claimed_resources (optional string[]), delegated_issues (optional {issue, owner, from_session}[]), status (optional string)}. Use session_id (NOT owner_session).", Items: &schemaProperty{Type: "object"}},
					"escalation_summary": {Type: "string", Description: "Summary when agreed is false."},
				},
				Required:             []string{"thread_id", "actor_session", "agreed"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_get_thread",
			Description: "Fetch a coordination thread and all ordered rounds by thread_id.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"thread_id": {Type: "string", Description: "Coordination thread ID."},
				},
				Required:             []string{"thread_id"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_set_pending_external",
			Description: "Register or clear an external async wait marker (pipeline, job, MR, deploy, session) on a session.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"session_id": {Type: "string", Description: "Session ID to update."},
					"clear":      {Type: "boolean", Description: "Set true to clear pending_external."},
					"kind":       {Type: "string", Description: "gitlab-pipeline|gitlab-job|gitlab-mr|deploy|session|other"},
					"ref":        {Type: "string", Description: "External reference (e.g., pipeline ID, MR IID, URL)."},
					"note":       {Type: "string", Description: "Optional human-readable note."},
				},
				Required:             []string{"session_id"},
				AdditionalProperties: false,
			},
		},
	}
	defs = append(defs, boardToolDefinitions()...)
	return defs
}
