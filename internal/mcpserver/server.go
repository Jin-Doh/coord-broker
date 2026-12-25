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

	"github.com/Jin-Doh/coord-broker/internal/invariant"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/mvcc"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/scheduler"
	"github.com/Jin-Doh/coord-broker/internal/store"
	"github.com/Jin-Doh/coord-broker/internal/train"
	"github.com/Jin-Doh/coord-broker/internal/wakeup"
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
	AutoWake         *bool           `json:"auto_wake,omitempty"`
}

type replyCoordinationArgs struct {
	ThreadID        string          `json:"thread_id"`
	SenderSession   string          `json:"sender_session"`
	Intent          string          `json:"intent"`
	Round           int             `json:"round"`
	Payload         json.RawMessage `json:"payload"`
	LeaseTTLSeconds int             `json:"lease_ttl_seconds"`
	AutoWake        *bool           `json:"auto_wake,omitempty"`
}

type coordToolOutput struct {
	store.CoordResult
	Wakeup               *wakeup.Summary `json:"wakeup,omitempty"`
	ReroutedFromSubagent string          `json:"rerouted_from_subagent,omitempty"`
}

type coordOwnSubagentOutput struct {
	Skipped              bool   `json:"skipped"`
	Reason               string `json:"reason"`
	TargetSession        string `json:"target_session"`
	RootSession          string `json:"root_session"`
	ReroutedFromSubagent string `json:"rerouted_from_subagent"`
	Message              string `json:"message"`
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

type cachedInspect struct {
	at         time.Time
	reconciled []model.ReconciledSession
	worktrees  []model.WorktreeSnapshot
}

const maxConcurrentRPC = 8

type server struct {
	store           *store.Store
	logger          *log.Logger
	mu              sync.Mutex
	out             io.Writer
	cacheMu         sync.Mutex
	lastReconcileAt time.Time
	inspectCache    map[string]cachedInspect
	verifyMu        sync.Mutex
	activeVerifies  map[string]bool
}

// Serve runs the stdio JSON-RPC 2.0 MCP server until EOF or ctx cancellation.
func Serve(ctx context.Context, st *store.Store, in io.Reader, out io.Writer) error {
	if st == nil {
		return errors.New("mcpserver: store is required")
	}
	s := &server{
		store:          st,
		logger:         log.New(os.Stderr, "[coord-broker mcp] ", log.LstdFlags),
		out:            out,
		activeVerifies: make(map[string]bool),
	}

	sem := make(chan struct{}, maxConcurrentRPC)
	var wg sync.WaitGroup
	defer wg.Wait()

	reader := bufio.NewReaderSize(in, 64*1024)
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		line, err := reader.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			lineCopy := append([]byte(nil), trimmed...)
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return nil
			}
			wg.Add(1)
			go func(raw []byte) {
				defer wg.Done()
				defer func() { <-sem }()
				s.handleLine(ctx, raw)
			}(lineCopy)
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
		return s.toolCoordinateSession(ctx, args), nil

	case "coord_reply_coordination":
		var args replyCoordinationArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolReplyCoordination(ctx, args), nil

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

	case "coord_yield_until":
		var args yieldUntilArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolYieldUntil(ctx, args), nil

	case "coord_enqueue_ship":
		var args enqueueShipArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolEnqueueShip(ctx, args), nil

	case "coord_train_status":
		var args trainStatusArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolTrainStatus(ctx, args), nil

	case "coord_register_invariant":
		var args registerInvariantArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolRegisterInvariant(ctx, args), nil

	case "coord_promote_immunity":
		var args promoteImmunityArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolPromoteImmunity(ctx, args), nil

	case "coord_override_invariant":
		var args overrideInvariantArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolOverrideInvariant(ctx, args), nil

	case "coord_alloc_sequence":
		var args allocSequenceArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAllocSequence(ctx, args), nil

	case "coord_goal_lock":
		var args goalLockArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolGoalLock(ctx, args), nil

	case "coord_goal_add_obligation":
		var args goalAddObligationArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolGoalAddObligation(ctx, args), nil

	case "coord_goal_verify":
		var args goalVerifyArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolGoalVerify(ctx, args), nil

	case "coord_goal_status":
		var args goalStatusArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolGoalStatus(ctx, args), nil

	case "coord_goal_record_evidence":
		var args goalRecordEvidenceArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolGoalRecordEvidence(ctx, args), nil

	case "coord_goal_record_defect":
		var args goalRecordDefectArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolGoalRecordDefect(ctx, args), nil

	case "coord_app_unlock_goal":
		var args appUnlockGoalArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppUnlockGoal(ctx, args), nil

	case "coord_app_accept_risk":
		var args appAcceptRiskArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppAcceptRisk(ctx, args), nil

	case "coord_app_session_detail":
		var args appSessionDetailArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppSessionDetail(ctx, args), nil

	case "coord_app_approve_obligation":
		var args appApproveObligationArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppApproveObligation(ctx, args), nil

	case "coord_app_approve_goal_batch":
		var args appApproveGoalBatchArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppApproveGoalBatch(ctx, args), nil

	case "coord_app_start_verify":
		var args appStartVerifyArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppStartVerify(ctx, args), nil

	case "coord_app_waive_conflict":
		var args appWaiveConflictArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppWaiveConflict(ctx, args), nil

	case "coord_app_revoke_waiver":
		var args appRevokeWaiverArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppRevokeWaiver(ctx, args), nil

	case "coord_app_resolve_thread":
		var args appResolveThreadArgs
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errResult(err), nil
		}
		return s.toolAppResolveThread(ctx, args), nil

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
	isDone := strings.TrimSpace(args.Status) == model.StatusDone

	if wtPath == "" || isDone {
		if existing, err := s.store.GetSession(args.SessionID); err == nil {
			if wtPath == "" {
				wtPath = strings.TrimSpace(existing.WorktreePath)
			}
			if repoRoot == "" {
				repoRoot = strings.TrimSpace(existing.RepoRoot)
			}
			if branch == "" {
				branch = strings.TrimSpace(existing.Branch)
			}
		}
	}

	resolveDir := wtPath
	if resolveDir == "" {
		resolveDir = repoRoot
	}
	if resolveDir != "" && (isDone || repoRoot == "" || branch == "" || baseSHA == "") {
		gitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		rr, wt, br, sha, behind, ok := reconcile.ResolveGitInfo(gitCtx, resolveDir)
		cancel()
		if ok {
			if repoRoot == "" {
				repoRoot = rr
			}
			wtPath = wt
			if branch == "" {
				branch = br
			}
			// Authoritatively refresh live HEAD when marking done (never trust caller/stale SHA).
			if isDone || baseSHA == "" {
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
	s.invalidateInspectCache()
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

func (s *server) enqueueAndMaybeDrainWakeup(ctx context.Context, req wakeup.EnqueueRequest) *wakeup.Summary {
	cfg := wakeup.DefaultConfig()
	ev, err := wakeup.EnqueueForCoordResult(ctx, s.store, cfg, req)
	if err != nil {
		return &wakeup.Summary{Status: wakeup.StatusFailed, Error: err.Error()}
	}
	if ev.Status == wakeup.StatusPending && wakeup.EnvReady() {
		drainCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
		_, _ = wakeup.DrainPending(drainCtx, s.store, cfg, nil)
		cancel()
		if updated, gErr := wakeup.GetEvent(ctx, s.store, ev.EventID); gErr == nil {
			ev = updated
		}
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

func resolveCoordRecipient(th model.CoordThread, sender string) string {
	sender = strings.TrimSpace(sender)
	if sender == strings.TrimSpace(th.InitiatorSession) {
		return strings.TrimSpace(th.TargetSession)
	}
	return strings.TrimSpace(th.InitiatorSession)
}

func (s *server) resolveRootSessionID(targetSession string) (string, bool) {
	orig := strings.TrimSpace(targetSession)
	if orig == "" {
		return "", false
	}
	cur := orig
	seen := map[string]struct{}{cur: {}}
	for hop := 0; hop < 4; hop++ {
		sess, err := s.store.GetSession(cur)
		if err != nil {
			break
		}
		parent := strings.TrimSpace(sess.ParentConversationID)
		if parent == "" {
			break
		}
		if _, cycle := seen[parent]; cycle {
			break
		}
		seen[parent] = struct{}{}
		cur = parent
	}
	return cur, cur != orig
}

func (s *server) toolCoordinateSession(ctx context.Context, args coordinateSessionArgs) callToolResult {
	if strings.TrimSpace(args.RepoRoot) == "" || strings.TrimSpace(args.InitiatorSession) == "" || strings.TrimSpace(args.TargetSession) == "" || strings.TrimSpace(args.Intent) == "" {
		return errResult(errors.New("repo_root, initiator_session, target_session, and intent are required"))
	}
	initiator := strings.TrimSpace(args.InitiatorSession)
	origTarget := strings.TrimSpace(args.TargetSession)
	effectiveTarget := origTarget
	reroutedFrom := ""

	initiatorRoot, initiatorRerouted := s.resolveRootSessionID(initiator)
	targetRoot, targetRerouted := s.resolveRootSessionID(origTarget)

	if (initiatorRerouted || targetRerouted) && (initiatorRoot == targetRoot || (targetRerouted && targetRoot == initiator)) {
		if targetRerouted && !initiatorRerouted {
			return jsonResult(coordOwnSubagentOutput{
				Skipped:              true,
				Reason:               "own_subagent",
				TargetSession:        origTarget,
				RootSession:          targetRoot,
				ReroutedFromSubagent: origTarget,
				Message:              fmt.Sprintf("target_session %s is your own subagent (root=%s); no coordination thread is needed — wait for or communicate with your subagent directly", origTarget, targetRoot),
			})
		}
		reroutedSub := ""
		if targetRerouted {
			reroutedSub = origTarget
		}
		return jsonResult(coordOwnSubagentOutput{
			Skipped:              true,
			Reason:               "same_session_tree",
			TargetSession:        origTarget,
			RootSession:          initiatorRoot,
			ReroutedFromSubagent: reroutedSub,
			Message:              fmt.Sprintf("initiator_session %s and target_session %s belong to the same session tree (root=%s); no coordination thread is needed — coordinate directly through your root session", initiator, origTarget, initiatorRoot),
		})
	}
	if targetRerouted {
		effectiveTarget = targetRoot
		reroutedFrom = origTarget
	}

	res, err := s.store.OpenOrAdvanceCoordination(store.CoordRequest{
		ThreadID:         args.ThreadID,
		RepoRoot:         args.RepoRoot,
		InitiatorSession: initiator,
		TargetSession:    effectiveTarget,
		Intent:           args.Intent,
		Round:            args.Round,
		Payload:          normalizeJSONPayload(args.Payload),
		LeaseTTL:         time.Duration(args.LeaseTTLSeconds) * time.Second,
	})
	if err != nil {
		if errors.Is(err, store.ErrSessionBusy) {
			return errResult(fmt.Errorf("cannot open coordination: %w — reuse that thread_id with coord_reply_coordination / coord_coordinate_session, or wait with `coord-broker watch session`", err))
		}
		return errResult(fmt.Errorf("coordinate session failed: %w", err))
	}
	s.invalidateInspectCache()
	if res.Escalated || res.Thread.Status != model.ThreadOpen {
		return jsonResult(coordToolOutput{
			CoordResult:          res,
			Wakeup:               &wakeup.Summary{Status: wakeup.StatusSkipped, SkipReason: "thread_not_open"},
			ReroutedFromSubagent: reroutedFrom,
		})
	}
	roundNum := res.PostedRound
	if roundNum < 1 {
		roundNum = res.Thread.CurrentRound
	}
	if roundNum < 1 {
		roundNum = 1
	}
	wk := s.enqueueAndMaybeDrainWakeup(ctx, wakeup.EnqueueRequest{
		ThreadID:         res.Thread.ThreadID,
		Round:            roundNum,
		RepoRoot:         res.Thread.RepoRoot,
		SenderSession:    initiator,
		RecipientSession: resolveCoordRecipient(res.Thread, initiator),
		Intent:           args.Intent,
		ThreadStatus:     res.Thread.Status,
		Escalated:        res.Escalated,
		AutoWake:         args.AutoWake,
	})
	return jsonResult(coordToolOutput{
		CoordResult:          res,
		Wakeup:               wk,
		ReroutedFromSubagent: reroutedFrom,
	})
}

func (s *server) toolReplyCoordination(ctx context.Context, args replyCoordinationArgs) callToolResult {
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
	s.invalidateInspectCache()
	if res.Escalated || res.Thread.Status != model.ThreadOpen {
		return jsonResult(coordToolOutput{
			CoordResult: res,
			Wakeup:      &wakeup.Summary{Status: wakeup.StatusSkipped, SkipReason: "thread_not_open"},
		})
	}
	roundNum := res.PostedRound
	if roundNum < 1 {
		roundNum = res.Thread.CurrentRound
	}
	if roundNum < 1 {
		roundNum = 1
	}
	wk := s.enqueueAndMaybeDrainWakeup(ctx, wakeup.EnqueueRequest{
		ThreadID:         res.Thread.ThreadID,
		Round:            roundNum,
		RepoRoot:         res.Thread.RepoRoot,
		SenderSession:    strings.TrimSpace(args.SenderSession),
		RecipientSession: resolveCoordRecipient(res.Thread, args.SenderSession),
		Intent:           args.Intent,
		ThreadStatus:     res.Thread.Status,
		Escalated:        res.Escalated,
		AutoWake:         args.AutoWake,
	})
	return jsonResult(coordToolOutput{CoordResult: res, Wakeup: wk})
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

func (s *server) toolYieldUntil(ctx context.Context, args yieldUntilArgs) callToolResult {
	if strings.TrimSpace(args.SessionID) == "" {
		return errResult(errors.New("session_id is required"))
	}
	var pred scheduler.Predicate
	if len(bytes.TrimSpace(args.Predicate)) > 0 {
		if err := json.Unmarshal(normalizeJSONPayload(args.Predicate), &pred); err != nil {
			return errResult(fmt.Errorf("invalid predicate: %w", err))
		}
	}
	if strings.TrimSpace(args.Mode) != "" {
		pred.Mode = strings.ToUpper(strings.TrimSpace(args.Mode))
	}
	allowRespawn := true
	if args.AllowBatonRespawn != nil {
		allowRespawn = *args.AllowBatonRespawn
	}
	sched := scheduler.New(s.store, nil, nil, nil)
	ticket, err := sched.YieldUntil(ctx, scheduler.YieldRequest{
		SessionID:          strings.TrimSpace(args.SessionID),
		RepoRoot:           strings.TrimSpace(args.RepoRoot),
		Predicate:          pred,
		ResumePrompt:       args.ResumePrompt,
		IdempotencyKey:     strings.TrimSpace(args.IdempotencyKey),
		AllowBatonRespawn:  allowRespawn,
		ExpectedFenceEpoch: args.ExpectedFenceEpoch,
		TTL:                time.Duration(args.TTLSeconds) * time.Second,
	})
	if err != nil {
		return errResult(fmt.Errorf("yield until failed: %w", err))
	}
	return jsonResult(ticket)
}

func (s *server) toolEnqueueShip(ctx context.Context, args enqueueShipArgs) callToolResult {
	if strings.TrimSpace(args.RepoRoot) == "" || strings.TrimSpace(args.SessionID) == "" || strings.TrimSpace(args.Branch) == "" {
		return errResult(errors.New("repo_root, session_id, and branch are required"))
	}
	eng, err := train.New(s.store, train.Config{})
	if err != nil {
		return errResult(fmt.Errorf("init ship train: %w", err))
	}
	item, err := eng.EnqueueShip(ctx, train.EnqueueRequest{
		ItemID:        strings.TrimSpace(args.ItemID),
		RepoRoot:      strings.TrimSpace(args.RepoRoot),
		SessionID:     strings.TrimSpace(args.SessionID),
		Branch:        strings.TrimSpace(args.Branch),
		BaseSHA:       strings.TrimSpace(args.BaseSHA),
		MRIID:         args.MRIID,
		Priority:      strings.TrimSpace(args.Priority),
		DependsOn:     args.DependsOn,
		DeployTargets: args.DeployTargets,
		TouchedFiles:  args.TouchedFiles,
	})
	if err != nil {
		return errResult(fmt.Errorf("enqueue ship failed: %w", err))
	}
	return jsonResult(item)
}

func (s *server) toolTrainStatus(ctx context.Context, args trainStatusArgs) callToolResult {
	items, err := s.listShipItems(ctx, strings.TrimSpace(args.RepoRoot), args.Limit)
	if err != nil {
		return errResult(fmt.Errorf("train status failed: %w", err))
	}
	if items == nil {
		items = []model.ShipItem{}
	}
	return jsonResult(trainStatusOutput{
		RepoRoot: strings.TrimSpace(args.RepoRoot),
		Items:    items,
	})
}

func (s *server) toolRegisterInvariant(ctx context.Context, args registerInvariantArgs) callToolResult {
	if strings.TrimSpace(args.RepoRoot) == "" || strings.TrimSpace(args.OwnerSession) == "" || strings.TrimSpace(args.Kind) == "" {
		return errResult(errors.New("repo_root, owner_session, and kind are required"))
	}
	ledger, err := invariant.NewLedger(s.store)
	if err != nil {
		return errResult(fmt.Errorf("init invariant ledger: %w", err))
	}
	rec, err := ledger.Register(ctx, model.InvariantRecord{
		ID:              strings.TrimSpace(args.ID),
		RepoRoot:        strings.TrimSpace(args.RepoRoot),
		OwnerSession:    strings.TrimSpace(args.OwnerSession),
		AuthorityClass:  strings.TrimSpace(args.AuthorityClass),
		Source:          strings.TrimSpace(args.Source),
		Tier:            strings.TrimSpace(args.Tier),
		Severity:        strings.TrimSpace(args.Severity),
		Kind:            strings.TrimSpace(args.Kind),
		TargetGlobs:     args.TargetGlobs,
		ExcludeGlobs:    args.ExcludeGlobs,
		PrefilterTokens: args.PrefilterTokens,
		Spec:            normalizeJSONPayload(args.Spec),
		Witness:         normalizeJSONPayload(args.Witness),
	})
	if err != nil {
		return errResult(fmt.Errorf("register invariant failed: %w", err))
	}
	return jsonResult(rec)
}

func (s *server) toolPromoteImmunity(ctx context.Context, args promoteImmunityArgs) callToolResult {
	if strings.TrimSpace(args.InvariantID) == "" {
		return errResult(errors.New("invariant_id is required"))
	}
	ledger, err := invariant.NewLedger(s.store)
	if err != nil {
		return errResult(fmt.Errorf("init invariant ledger: %w", err))
	}
	rec, err := ledger.Activate(ctx, strings.TrimSpace(args.InvariantID))
	if err != nil {
		return errResult(fmt.Errorf("promote immunity failed: %w", err))
	}
	return jsonResult(rec)
}

func (s *server) toolOverrideInvariant(ctx context.Context, args overrideInvariantArgs) callToolResult {
	if strings.TrimSpace(args.InvariantID) == "" || strings.TrimSpace(args.VerifiedSessionID) == "" {
		return errResult(errors.New("invariant_id and verified_session_id are required"))
	}
	ledger, err := invariant.NewLedger(s.store)
	if err != nil {
		return errResult(fmt.Errorf("init invariant ledger: %w", err))
	}
	res, err := ledger.OverrideInvariant(ctx, strings.TrimSpace(args.InvariantID), strings.TrimSpace(args.VerifiedSessionID), strings.TrimSpace(args.FilePath), strings.TrimSpace(args.TreeOID), strings.TrimSpace(args.Reason))
	if err != nil {
		return errResult(fmt.Errorf("override invariant failed: %w", err))
	}
	return jsonResult(res)
}

func (s *server) toolAllocSequence(ctx context.Context, args allocSequenceArgs) callToolResult {
	if strings.TrimSpace(args.RepoRoot) == "" || strings.TrimSpace(args.Namespace) == "" || strings.TrimSpace(args.SessionID) == "" {
		return errResult(errors.New("repo_root, namespace, and session_id are required"))
	}
	sa := mvcc.NewSequenceAllocator(s.store)
	if args.HighWaterMark > 0 {
		if err := sa.SeedHighWaterMark(ctx, strings.TrimSpace(args.RepoRoot), strings.TrimSpace(args.Namespace), args.HighWaterMark); err != nil {
			return errResult(fmt.Errorf("seed sequence high water mark: %w", err))
		}
	}
	lease, err := sa.ReserveNext(ctx, strings.TrimSpace(args.RepoRoot), strings.TrimSpace(args.Namespace), strings.TrimSpace(args.SessionID), strings.TrimSpace(args.Slug), strings.TrimSpace(args.RelPathTemplate), time.Duration(args.TTLSeconds)*time.Second)
	if err != nil {
		return errResult(fmt.Errorf("allocate sequence failed: %w", err))
	}
	return jsonResult(lease)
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

func appJSONResult(v any) callToolResult {
	data, err := json.Marshal(v)
	if err != nil {
		return errResult(fmt.Errorf("marshal result failed: %w", err))
	}
	return callToolResult{
		Content:           []contentBlock{{Type: "text", Text: string(data)}},
		StructuredContent: v,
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
					"auto_wake":         {Type: "boolean", Description: "Optional auto-wake target sibling via official agentapi send-message (default true; set false to opt out)."},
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
					"auto_wake":         {Type: "boolean", Description: "Optional auto-wake peer via official agentapi send-message (default true; set false to opt out)."},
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
		{
			Name:        "coord_yield_until",
			Description: "Arm a zero-token sleep_ticket with CAS fence_epoch and idempotency_key for reactive wakeup.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"session_id":           {Type: "string", Description: "Session ID yielding control."},
					"repo_root":            {Type: "string", Description: "Optional repository root."},
					"mode":                 {Type: "string", Description: "Predicate mode: ANY|ALL (default ANY)."},
					"predicate":            {Type: "object", Description: "Watch predicate JSON object: {mode: ANY|ALL, keys: [{kind, target, condition?}]}."},
					"resume_prompt":        {Type: "string", Description: "Prompt injected on wakeup."},
					"idempotency_key":      {Type: "string", Description: "Idempotency key preventing duplicate sleep tickets."},
					"allow_baton_respawn":  {Type: "boolean", Description: "Allow Mode B baton respawn if waiter detaches."},
					"expected_fence_epoch": {Type: "integer", Description: "Optional CAS fence epoch."},
					"ttl_seconds":          {Type: "integer", Description: "Ticket TTL in seconds."},
				},
				Required:             []string{"session_id"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_enqueue_ship",
			Description: "Enqueue a branch commit into the Autonomous Ship Train without mutating the user branch.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"item_id":        {Type: "string", Description: "Optional stable ship item ID."},
					"repo_root":      {Type: "string", Description: "Git repository root."},
					"session_id":     {Type: "string", Description: "Submitting session ID."},
					"branch":         {Type: "string", Description: "Branch name to pin."},
					"base_sha":       {Type: "string", Description: "Expected base SHA."},
					"mr_iid":         {Type: "integer", Description: "Optional GitLab MR IID."},
					"priority":       {Type: "string", Description: "normal|hotfix|migration_barrier|aged_high"},
					"depends_on":     {Type: "array", Description: "Dependency ship item IDs.", Items: &schemaProperty{Type: "string"}},
					"deploy_targets": {Type: "array", Description: "Optional deploy targets.", Items: &schemaProperty{Type: "string"}},
					"touched_files":  {Type: "array", Description: "Optional touched repo-relative files.", Items: &schemaProperty{Type: "string"}},
				},
				Required:             []string{"repo_root", "session_id", "branch"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_train_status",
			Description: "List Ship Train items and states for a repository.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"repo_root": {Type: "string", Description: "Optional repository root filter."},
					"limit":     {Type: "integer", Description: "Max items to return (default 40)."},
				},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_register_invariant",
			Description: "Register a machine-checkable invariant rule in the Invariant Firewall ledger.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"id":               {Type: "string", Description: "Optional invariant ID."},
					"repo_root":        {Type: "string", Description: "Repository root."},
					"owner_session":    {Type: "string", Description: "Owner session ID."},
					"authority_class":  {Type: "string", Description: "constitutional|prod_immunity|session_ephemeral"},
					"source":           {Type: "string", Description: "session_declared|qa_failure|prod_incident|repo_contract"},
					"tier":             {Type: "string", Description: "T0|T1|T2"},
					"severity":         {Type: "string", Description: "advisory|warn|block"},
					"kind":             {Type: "string", Description: "ast_call_contract|sql_rls_contract|route_acl_contract|pattern_guard|exec_probe"},
					"target_globs":     {Type: "array", Description: "Target file globs.", Items: &schemaProperty{Type: "string"}},
					"exclude_globs":    {Type: "array", Description: "Excluded file globs.", Items: &schemaProperty{Type: "string"}},
					"prefilter_tokens": {Type: "array", Description: "Fast byte prefilter tokens.", Items: &schemaProperty{Type: "string"}},
					"spec":             {Type: "object", Description: "Typed predicate spec JSON object."},
					"witness":          {Type: "object", Description: "Witness spec containing must_fail and must_pass cases."},
				},
				Required:             []string{"repo_root", "owner_session", "kind"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_promote_immunity",
			Description: "Activate a validated shadow invariant rule into active enforcement.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"invariant_id": {Type: "string", Description: "Invariant ID to activate."},
				},
				Required:             []string{"invariant_id"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_override_invariant",
			Description: "Record a single-session invariant override (constitutional rules are always immutable).",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"invariant_id":        {Type: "string", Description: "Invariant ID to override."},
					"verified_session_id": {Type: "string", Description: "Verified session ID performing the override."},
					"file_path":           {Type: "string", Description: "Affected file path."},
					"tree_oid":            {Type: "string", Description: "Affected tree OID."},
					"reason":              {Type: "string", Description: "Override justification."},
				},
				Required:             []string{"invariant_id", "verified_session_id"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_alloc_sequence",
			Description: "Atomically reserve the next monotonic sequence number (e.g. SQL migration sequence) for a repository namespace.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"repo_root":         {Type: "string", Description: "Repository root."},
					"namespace":         {Type: "string", Description: "Sequence namespace (e.g. sql_migrations)."},
					"session_id":        {Type: "string", Description: "Session ID reserving the sequence."},
					"slug":              {Type: "string", Description: "Short migration slug."},
					"rel_path_template": {Type: "string", Description: "Optional path template with %05d/%s placeholders."},
					"high_water_mark":   {Type: "integer", Description: "Optional seed high-water mark."},
					"ttl_seconds":       {Type: "integer", Description: "Optional lease TTL in seconds."},
				},
				Required:             []string{"repo_root", "namespace", "session_id"},
				AdditionalProperties: false,
			},
		},
	}
	defs = append(defs, goalToolDefinitions()...)
	defs = append(defs, goalAppToolDefinitions()...)
	defs = append(defs, boardToolDefinitions()...)
	return defs
}
