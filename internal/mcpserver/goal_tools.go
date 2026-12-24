package mcpserver

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/daemon"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/traceknot"
	"github.com/Jin-Doh/coord-broker/internal/wakeup"
)

type goalLockArgs struct {
	GoalID         string                 `json:"goal_id"`
	SessionID      string                 `json:"session_id"`
	RepoRoot       string                 `json:"repo_root"`
	Worktree       string                 `json:"worktree_path"`
	Branch         string                 `json:"branch"`
	Summary        string                 `json:"summary"`
	Assurance      string                 `json:"assurance"`
	AutoFinalAudit *bool                  `json:"auto_final_audit,omitempty"`
	Basis          []traceknot.BasisItem  `json:"basis"`
	Obligations    []traceknot.Obligation `json:"obligations"`
}

type goalAddObligationArgs struct {
	GoalID      string                 `json:"goal_id"`
	SessionID   string                 `json:"session_id"`
	Assurance   string                 `json:"assurance"`
	Basis       []traceknot.BasisItem  `json:"basis"`
	Obligations []traceknot.Obligation `json:"obligations"`
}

type goalVerifyArgs struct {
	GoalID        string `json:"goal_id"`
	SessionID     string `json:"session_id"`
	WorktreePath  string `json:"worktree_path"`
	SkipExecution bool   `json:"skip_execution"`
}

type goalStatusArgs struct {
	GoalID       string `json:"goal_id"`
	SessionID    string `json:"session_id"`
	WorktreePath string `json:"worktree_path"`
}

type goalRecordEvidenceArgs struct {
	GoalID           string   `json:"goal_id"`
	SessionID        string   `json:"session_id"`
	CallerSessionID  string   `json:"caller_session_id"`
	ObligationID     string   `json:"obligation_id"`
	SnapshotID       string   `json:"snapshot_id"`
	WorktreePath     string   `json:"worktree_path"`
	ProducerKind     string   `json:"producer_kind"`
	ProducerIdentity string   `json:"producer_identity"`
	Independence     string   `json:"independence"`
	ExecKind         string   `json:"exec_kind"`
	ExecIdentity     string   `json:"exec_identity"`
	ExitStatus       string   `json:"exit_status"`
	Verdict          string   `json:"verdict"`
	Summary          string   `json:"summary"`
	Artifacts        []string `json:"artifacts"`
	ContentHash      string   `json:"content_hash"`
}

type goalRecordDefectArgs struct {
	DefectID     string   `json:"defect_id"`
	GoalID       string   `json:"goal_id"`
	SessionID    string   `json:"session_id"`
	SnapshotID   string   `json:"snapshot_id"`
	WorktreePath string   `json:"worktree_path"`
	Summary      string   `json:"summary"`
	BasisIDs     []string `json:"basis_ids"`
	ObligationID string   `json:"obligation_id"`
	EvidenceID   string   `json:"evidence_id"`
	Expected     string   `json:"expected"`
	Actual       string   `json:"actual"`
	Severity     string   `json:"severity"`
	Priority     string   `json:"priority"`
	Status       string   `json:"status"`
	Owner        string   `json:"owner"`
}

type appUnlockGoalArgs struct {
	GoalID      string `json:"goal_id"`
	Reason      string `json:"reason"`
	IncludeDone bool   `json:"include_done"`
	RepoRoot    string `json:"repo_root"`
}

type appAcceptRiskArgs struct {
	GoalID      string `json:"goal_id"`
	TargetID    string `json:"target_id"`
	Reason      string `json:"reason"`
	Mitigation  string `json:"mitigation"`
	TTLHours    int    `json:"ttl_hours"`
	IncludeDone bool   `json:"include_done"`
	RepoRoot    string `json:"repo_root"`
}

type appApproveObligationArgs struct {
	GoalID               string   `json:"goal_id"`
	ObligationID         string   `json:"obligation_id"`
	ExpectedSnapshotID   string   `json:"expected_snapshot_id"`
	ExpectedContractHash string   `json:"expected_contract_hash"`
	Summary              string   `json:"summary"`
	Artifacts            []string `json:"artifacts"`
	IncludeDone          bool     `json:"include_done"`
	RepoRoot             string   `json:"repo_root"`
}

type appApproveGoalBatchArgs struct {
	GoalID               string `json:"goal_id"`
	ExpectedSnapshotID   string `json:"expected_snapshot_id"`
	ExpectedContractHash string `json:"expected_contract_hash"`
	Summary              string `json:"summary"`
	IncludeDone          bool   `json:"include_done"`
	RepoRoot             string `json:"repo_root"`
}

type appStartVerifyArgs struct {
	GoalID       string `json:"goal_id"`
	WorktreePath string `json:"worktree_path"`
	IncludeDone  bool   `json:"include_done"`
	RepoRoot     string `json:"repo_root"`
}

type appStartVerifyOutput struct {
	Started        bool   `json:"started"`
	AlreadyRunning bool   `json:"already_running"`
	GoalID         string `json:"goal_id"`
}

func (s *server) resolveGoalID(ctx context.Context, goalID, sessionID string) (string, error) {
	if id := strings.TrimSpace(goalID); id != "" {
		return id, nil
	}
	if sid := strings.TrimSpace(sessionID); sid != "" {
		g, err := traceknot.GetActiveGoalForSession(ctx, s.store, sid)
		if err != nil {
			return "", err
		}
		return g.GoalID, nil
	}
	return "", errors.New("goal_id or session_id is required")
}

func (s *server) toolGoalLock(ctx context.Context, args goalLockArgs) callToolResult {
	repoRoot := strings.TrimSpace(args.RepoRoot)
	branch := strings.TrimSpace(args.Branch)
	worktreePath := strings.TrimSpace(args.Worktree)
	probeDir := worktreePath
	if probeDir == "" {
		probeDir = repoRoot
	}
	if probeDir != "" && (repoRoot == "" || branch == "") {
		gitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		rr, wt, br, _, _, ok := reconcile.ResolveGitInfo(gitCtx, probeDir)
		cancel()
		if ok {
			if repoRoot == "" {
				repoRoot = rr
			}
			if worktreePath == "" && wt != "" {
				worktreePath = wt
			}
			if branch == "" {
				branch = br
			}
		}
	}
	assurance := strings.TrimSpace(args.Assurance)
	autoFinalAudit := true
	if args.AutoFinalAudit != nil {
		autoFinalAudit = *args.AutoFinalAudit
	}
	if strings.EqualFold(assurance, traceknot.AssuranceRelease) {
		autoFinalAudit = true
	}

	// Default obligations to mandatory=true unless explicitly set? Keep explicit struct bool,
	// or if caller omitted mandatory on all items, fail closed via NormalizeAndValidateGoal.
	g, err := traceknot.LockGoal(ctx, s.store, traceknot.GoalContract{
		GoalID:         strings.TrimSpace(args.GoalID),
		SessionID:      strings.TrimSpace(args.SessionID),
		RepoRoot:       repoRoot,
		WorktreePath:   worktreePath,
		Branch:         branch,
		Summary:        strings.TrimSpace(args.Summary),
		Assurance:      assurance,
		AutoFinalAudit: autoFinalAudit,
		Basis:          args.Basis,
		Obligations:    args.Obligations,
	})
	if err != nil {
		return errResult(fmt.Errorf("lock goal failed: %w", err))
	}
	return jsonResult(g)
}

func (s *server) toolGoalAddObligation(ctx context.Context, args goalAddObligationArgs) callToolResult {
	goalID, err := s.resolveGoalID(ctx, args.GoalID, args.SessionID)
	if err != nil {
		return errResult(err)
	}
	g, err := traceknot.AddObligations(ctx, s.store, goalID, args.Basis, args.Obligations, args.Assurance)
	if err != nil {
		return errResult(fmt.Errorf("add goal obligations failed: %w", err))
	}
	return jsonResult(g)
}

func (s *server) toolGoalVerify(ctx context.Context, args goalVerifyArgs) callToolResult {
	goalID, err := s.resolveGoalID(ctx, args.GoalID, args.SessionID)
	if err != nil {
		return errResult(err)
	}
	wt := strings.TrimSpace(args.WorktreePath)
	if wt == "" && strings.TrimSpace(args.SessionID) != "" {
		if sess, sErr := s.store.GetSession(strings.TrimSpace(args.SessionID)); sErr == nil {
			wt = sess.WorktreePath
			if wt == "" {
				wt = sess.RepoRoot
			}
		}
	}
	if wt == "" {
		if g, gErr := traceknot.GetGoalByID(ctx, s.store, goalID); gErr == nil {
			if strings.TrimSpace(g.WorktreePath) != "" {
				wt = g.WorktreePath
			} else {
				wt = g.RepoRoot
			}
		}
	}
	run, err := traceknot.RunVerification(ctx, s.store, goalID, wt, traceknot.EvaluateRunOptions{
		SkipExecution: args.SkipExecution,
	})
	if err != nil {
		return errResult(fmt.Errorf("verify goal failed: %w", err))
	}
	return jsonResult(run)
}

func (s *server) toolGoalStatus(ctx context.Context, args goalStatusArgs) callToolResult {
	wt := strings.TrimSpace(args.WorktreePath)
	sid := strings.TrimSpace(args.SessionID)
	if sid == "" && strings.TrimSpace(args.GoalID) != "" {
		if g, err := traceknot.GetGoalByID(ctx, s.store, args.GoalID); err == nil {
			sid = g.SessionID
			if wt == "" {
				wt = g.RepoRoot
			}
		}
	}
	if wt == "" && sid != "" {
		if sess, sErr := s.store.GetSession(sid); sErr == nil {
			wt = sess.WorktreePath
			if wt == "" {
				wt = sess.RepoRoot
			}
		}
	}
	gate, err := traceknot.EvaluateDeliveryGate(ctx, s.store, sid, wt)
	if err != nil {
		return errResult(fmt.Errorf("goal status failed: %w", err))
	}
	return jsonResult(gate)
}

func (s *server) resolveWorktreeForGoal(ctx context.Context, goalID, sessionID, explicitWT string) string {
	if wt := strings.TrimSpace(explicitWT); wt != "" {
		return wt
	}
	sid := strings.TrimSpace(sessionID)
	if sid != "" {
		if sess, sErr := s.store.GetSession(sid); sErr == nil {
			if wt := strings.TrimSpace(sess.WorktreePath); wt != "" {
				return wt
			}
			if wt := strings.TrimSpace(sess.RepoRoot); wt != "" {
				return wt
			}
		}
	}
	if strings.TrimSpace(goalID) != "" {
		if g, gErr := traceknot.GetGoalByID(ctx, s.store, goalID); gErr == nil && g != nil {
			if wt := strings.TrimSpace(g.WorktreePath); wt != "" {
				return wt
			}
			if gsid := strings.TrimSpace(g.SessionID); gsid != "" && gsid != sid {
				if sess, sErr := s.store.GetSession(gsid); sErr == nil {
					if wt := strings.TrimSpace(sess.WorktreePath); wt != "" {
						return wt
					}
					if wt := strings.TrimSpace(sess.RepoRoot); wt != "" {
						return wt
					}
				}
			}
			return strings.TrimSpace(g.RepoRoot)
		}
	}
	return ""
}

func (s *server) toolGoalRecordEvidence(ctx context.Context, args goalRecordEvidenceArgs) callToolResult {
	goalID, err := s.resolveGoalID(ctx, args.GoalID, args.SessionID)
	if err != nil {
		return errResult(err)
	}
	wt := s.resolveWorktreeForGoal(ctx, goalID, args.SessionID, args.WorktreePath)
	snapID := strings.TrimSpace(args.SnapshotID)
	var liveSnap *traceknot.SnapshotState
	if wt != "" {
		if snap, sErr := traceknot.ComputeSnapshot(ctx, wt); sErr == nil {
			liveSnap = &snap
			if snapID == "" {
				snapID = snap.SnapshotID
			}
		}
	}
	envCaller := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID"))
	callerSessionID := strings.TrimSpace(args.CallerSessionID)
	if callerSessionID == "" {
		callerSessionID = envCaller
	} else if envCaller != "" && envCaller != callerSessionID {
		// Prevent spoofing a different caller_session_id when the process env identifies this session.
		callerSessionID = envCaller
	}
	ev, err := traceknot.RecordExternalEvidenceWithCaller(ctx, s.store, traceknot.ExternalEvidence{
		GoalID:           goalID,
		ObligationID:     strings.TrimSpace(args.ObligationID),
		SnapshotID:       snapID,
		ProducerKind:     strings.TrimSpace(args.ProducerKind),
		ProducerIdentity: strings.TrimSpace(args.ProducerIdentity),
		Independence:     strings.TrimSpace(args.Independence),
		ExecKind:         strings.TrimSpace(args.ExecKind),
		ExecIdentity:     strings.TrimSpace(args.ExecIdentity),
		ExitStatus:       strings.TrimSpace(args.ExitStatus),
		Verdict:          strings.TrimSpace(args.Verdict),
		Summary:          strings.TrimSpace(args.Summary),
		Artifacts:        args.Artifacts,
		ContentHash:      strings.TrimSpace(args.ContentHash),
	}, callerSessionID, false)
	if err != nil {
		return errResult(fmt.Errorf("record evidence failed: %w", err))
	}
	// Best-effort instant re-evaluation when the goal is locked and the latest run still matches the live snapshot,
	// so session_goals.last_verdict and awaiting_approval refresh immediately without re-running slow commands.
	if liveSnap != nil {
		if goal, gErr := traceknot.GetGoalByID(ctx, s.store, goalID); gErr == nil && goal != nil && goal.State == traceknot.GoalStateLocked {
			if latest, lErr := traceknot.GetLatestVerification(ctx, s.store, goal.GoalID); lErr == nil && latest != nil &&
				latest.ContractHash == goal.ContractHash && latest.SnapshotID == liveSnap.SnapshotID {
				if _, rErr := traceknot.ReevaluateFromLatestRun(ctx, s.store, goal.GoalID, liveSnap.WorktreePath); rErr == nil {
					s.invalidateInspectCache()
				}
			}
		}
	}
	return jsonResult(ev)
}

func (s *server) toolGoalRecordDefect(ctx context.Context, args goalRecordDefectArgs) callToolResult {
	goalID, err := s.resolveGoalID(ctx, args.GoalID, args.SessionID)
	if err != nil {
		return errResult(err)
	}
	snapID := strings.TrimSpace(args.SnapshotID)
	if snapID == "" && strings.TrimSpace(args.WorktreePath) != "" {
		if snap, sErr := traceknot.ComputeSnapshot(ctx, args.WorktreePath); sErr == nil {
			snapID = snap.SnapshotID
		}
	}
	def, err := traceknot.RecordDefect(ctx, s.store, traceknot.DefectRecord{
		DefectID:     strings.TrimSpace(args.DefectID),
		GoalID:       goalID,
		SnapshotID:   snapID,
		Summary:      strings.TrimSpace(args.Summary),
		BasisIDs:     args.BasisIDs,
		ObligationID: strings.TrimSpace(args.ObligationID),
		EvidenceID:   strings.TrimSpace(args.EvidenceID),
		Expected:     strings.TrimSpace(args.Expected),
		Actual:       strings.TrimSpace(args.Actual),
		Severity:     strings.TrimSpace(args.Severity),
		Priority:     strings.TrimSpace(args.Priority),
		Status:       strings.TrimSpace(args.Status),
		Owner:        strings.TrimSpace(args.Owner),
	}, false)
	if err != nil {
		return errResult(fmt.Errorf("record defect failed: %w", err))
	}
	return jsonResult(def)
}

func (s *server) isGoalStillAwaitingApproval(ctx context.Context, goal *traceknot.GoalContract, run *traceknot.VerificationRun) bool {
	if run == nil {
		return false
	}
	if goal == nil {
		g, err := traceknot.GetGoalByID(ctx, s.store, run.GoalID)
		if err != nil || g == nil {
			return false
		}
		goal = g
	}
	awaiting, _ := traceknot.ComputeAwaitingApproval(*goal, run.Outcomes, len(run.OpenDefectIDs), run.WorktreeClean)
	return awaiting
}

func (s *server) toolAppUnlockGoal(ctx context.Context, args appUnlockGoalArgs) callToolResult {
	if strings.TrimSpace(args.GoalID) == "" {
		return errResult(errors.New("goal_id is required"))
	}
	reason := strings.TrimSpace(args.Reason)
	if reason == "" {
		reason = "unlocked by operator via Control Room"
	}
	g, err := traceknot.UnlockGoal(ctx, s.store, args.GoalID, "control-room", reason)
	if err != nil {
		return errResult(fmt.Errorf("unlock goal failed: %w", err))
	}
	body := fmt.Sprintf("[CONTROL ROOM] Goal %s was unlocked by operator: %s", g.GoalID, reason)
	s.enqueueControlRoomInjection(ctx, g.SessionID, body)
	wk := s.triggerControlRoomWakeup(ctx, wakeup.ControlRoomRequest{
		EventKey:         fmt.Sprintf("unlock:%s:%d", g.GoalID, time.Now().UTC().UnixNano()),
		RepoRoot:         g.RepoRoot,
		RecipientSession: g.SessionID,
		Action:           "unlock_goal",
		Title:            "[Control Room] Goal unlocked",
		Message:          body,
	})
	s.invalidateInspectCache()
	snap, err := s.buildBoardSnapshot(ctx, args.RepoRoot, "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	snap.LastActionWakeup = wk
	return boardResult(snap)
}

func (s *server) toolAppAcceptRisk(ctx context.Context, args appAcceptRiskArgs) callToolResult {
	goalID := strings.TrimSpace(args.GoalID)
	targetID := strings.TrimSpace(args.TargetID)
	if goalID == "" || targetID == "" {
		return errResult(errors.New("goal_id and target_id are required"))
	}
	ttl := time.Duration(args.TTLHours) * time.Hour
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	acc, run, err := traceknot.AcceptRiskAndReevaluate(ctx, s.store, traceknot.RiskAcceptance{
		GoalID:     goalID,
		TargetID:   targetID,
		ApprovedBy: "control-room",
		Reason:     strings.TrimSpace(args.Reason),
		Mitigation: strings.TrimSpace(args.Mitigation),
		ExpiresAt:  time.Now().UTC().Add(ttl),
	}, "")
	if err != nil {
		return errResult(fmt.Errorf("accept risk failed: %w", err))
	}
	goal, _ := traceknot.GetGoalByID(ctx, s.store, goalID)
	sessionID := ""
	repoRoot := strings.TrimSpace(args.RepoRoot)
	if run != nil {
		sessionID = strings.TrimSpace(run.SessionID)
	}
	if goal != nil {
		if sessionID == "" {
			sessionID = strings.TrimSpace(goal.SessionID)
		}
		if repoRoot == "" {
			repoRoot = strings.TrimSpace(goal.RepoRoot)
		}
	}
	msg := fmt.Sprintf(
		"[CONTROL ROOM] Operator accepted risk for %s on goal %s (expires %s, mitigation: %s).",
		acc.TargetID, acc.GoalID, acc.ExpiresAt.Format(time.RFC3339), acc.Mitigation,
	)
	if run != nil {
		msg = fmt.Sprintf(
			"[CONTROL ROOM] Operator accepted risk for %s on goal %s (expires %s). Updated QA verdict: %s (%d/%d mandatory passed, open_defects=%d).",
			acc.TargetID, acc.GoalID, acc.ExpiresAt.Format(time.RFC3339),
			run.QAVerdict, run.Summary.Passed, run.Summary.Mandatory, len(run.OpenDefectIDs),
		)
	}
	s.enqueueControlRoomInjection(ctx, sessionID, msg)
	var wk *wakeup.Summary
	if sessionID != "" {
		if run != nil && s.isGoalStillAwaitingApproval(ctx, goal, run) {
			wk = &wakeup.Summary{
				Status:     wakeup.StatusSkipped,
				SkipReason: "more_approvals_pending",
			}
		} else {
			wk = s.triggerControlRoomWakeup(ctx, wakeup.ControlRoomRequest{
				EventKey:         fmt.Sprintf("risk:%s:%s:%s", goalID, targetID, acc.AcceptanceID),
				RepoRoot:         repoRoot,
				RecipientSession: sessionID,
				Action:           "accept_risk",
				Title:            "[Control Room] Risk accepted",
				Message:          msg + " Please continue.",
			})
		}
	}
	s.invalidateInspectCache()
	snap, err := s.buildBoardSnapshot(ctx, args.RepoRoot, "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	snap.LastActionWakeup = wk
	return boardResult(snap)
}

func (s *server) toolAppApproveObligation(ctx context.Context, args appApproveObligationArgs) callToolResult {
	goalID := strings.TrimSpace(args.GoalID)
	obID := strings.TrimSpace(args.ObligationID)
	expectedSnap := strings.TrimSpace(args.ExpectedSnapshotID)
	if goalID == "" || obID == "" || expectedSnap == "" {
		return errResult(errors.New("goal_id, obligation_id, and expected_snapshot_id are required"))
	}
	res, err := traceknot.ApproveObligation(ctx, s.store, traceknot.ApproveObligationRequest{
		GoalID:               goalID,
		ObligationID:         obID,
		ExpectedSnapshotID:   expectedSnap,
		ExpectedContractHash: strings.TrimSpace(args.ExpectedContractHash),
		ApprovedBy:           "control-room",
		Summary:              strings.TrimSpace(args.Summary),
		Artifacts:            args.Artifacts,
	})
	if err != nil {
		return errResult(fmt.Errorf("approve obligation failed: %w", err))
	}
	goal, _ := traceknot.GetGoalByID(ctx, s.store, goalID)
	sessionID := strings.TrimSpace(res.Run.SessionID)
	repoRoot := strings.TrimSpace(args.RepoRoot)
	if goal != nil {
		if sessionID == "" {
			sessionID = strings.TrimSpace(goal.SessionID)
		}
		if repoRoot == "" {
			repoRoot = strings.TrimSpace(goal.RepoRoot)
		}
	}
	body := fmt.Sprintf(
		"[CONTROL ROOM] Operator approved obligation %s on goal %s (snapshot=%s). Updated QA verdict: %s (%d/%d mandatory passed, open_defects=%d).",
		obID, goalID, res.Evidence.SnapshotID,
		res.Run.QAVerdict, res.Run.Summary.Passed, res.Run.Summary.Mandatory, len(res.Run.OpenDefectIDs),
	)
	s.enqueueControlRoomInjection(ctx, sessionID, body)
	var wk *wakeup.Summary
	if sessionID != "" {
		if s.isGoalStillAwaitingApproval(ctx, goal, &res.Run) {
			wk = &wakeup.Summary{
				Status:     wakeup.StatusSkipped,
				SkipReason: "more_approvals_pending",
			}
		} else {
			shortSnap12 := res.Evidence.SnapshotID
			if len(shortSnap12) > 12 {
				shortSnap12 = shortSnap12[:12]
			}
			wk = s.triggerControlRoomWakeup(ctx, wakeup.ControlRoomRequest{
				EventKey:         fmt.Sprintf("obl:%s:%s:%s", goalID, obID, shortSnap12),
				RepoRoot:         repoRoot,
				RecipientSession: sessionID,
				Action:           "approve_obligation",
				Title:            "[Control Room] Approvals complete",
				Message:          body + " Please continue.",
			})
		}
	}
	s.invalidateInspectCache()
	snap, err := s.buildBoardSnapshot(ctx, args.RepoRoot, "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	snap.LastActionWakeup = wk
	return boardResult(snap)
}

func (s *server) toolAppApproveGoalBatch(ctx context.Context, args appApproveGoalBatchArgs) callToolResult {
	goalID := strings.TrimSpace(args.GoalID)
	expectedSnap := strings.TrimSpace(args.ExpectedSnapshotID)
	if goalID == "" || expectedSnap == "" {
		return errResult(errors.New("goal_id and expected_snapshot_id are required"))
	}
	res, approvedIDs, err := traceknot.ApproveAllAwaitingObligations(
		ctx,
		s.store,
		goalID,
		expectedSnap,
		strings.TrimSpace(args.ExpectedContractHash),
		"control-room",
		strings.TrimSpace(args.Summary),
	)
	if err != nil {
		return errResult(fmt.Errorf("batch approve goal failed: %w", err))
	}
	goal, _ := traceknot.GetGoalByID(ctx, s.store, goalID)
	sessionID := strings.TrimSpace(res.Run.SessionID)
	repoRoot := strings.TrimSpace(args.RepoRoot)
	if goal != nil {
		if sessionID == "" {
			sessionID = strings.TrimSpace(goal.SessionID)
		}
		if repoRoot == "" {
			repoRoot = strings.TrimSpace(goal.RepoRoot)
		}
	}
	body := fmt.Sprintf(
		"[CONTROL ROOM] Operator batch-approved %d obligation(s) (%s) on goal %s (snapshot=%s). Updated QA verdict: %s (%d/%d mandatory passed, open_defects=%d).",
		len(approvedIDs), strings.Join(approvedIDs, ", "), goalID, res.Evidence.SnapshotID,
		res.Run.QAVerdict, res.Run.Summary.Passed, res.Run.Summary.Mandatory, len(res.Run.OpenDefectIDs),
	)
	s.enqueueControlRoomInjection(ctx, sessionID, body)
	var wk *wakeup.Summary
	if sessionID != "" {
		if s.isGoalStillAwaitingApproval(ctx, goal, &res.Run) {
			wk = &wakeup.Summary{
				Status:     wakeup.StatusSkipped,
				SkipReason: "more_approvals_pending",
			}
		} else {
			shortSnap12 := res.Evidence.SnapshotID
			if len(shortSnap12) > 12 {
				shortSnap12 = shortSnap12[:12]
			}
			wk = s.triggerControlRoomWakeup(ctx, wakeup.ControlRoomRequest{
				EventKey:         fmt.Sprintf("obl-batch:%s:%s", goalID, shortSnap12),
				RepoRoot:         repoRoot,
				RecipientSession: sessionID,
				Action:           "approve_goal_batch",
				Title:            "[Control Room] Batch approvals complete",
				Message:          body + " Please continue.",
			})
		}
	}
	s.invalidateInspectCache()
	snap, err := s.buildBoardSnapshot(ctx, args.RepoRoot, "", args.IncludeDone)
	if err != nil {
		return errResult(fmt.Errorf("refresh board failed: %w", err))
	}
	snap.LastActionWakeup = wk
	return boardResult(snap)
}

func (s *server) toolAppStartVerify(ctx context.Context, args appStartVerifyArgs) callToolResult {
	goalID := strings.TrimSpace(args.GoalID)
	if goalID == "" {
		return errResult(errors.New("goal_id is required"))
	}
	goal, err := traceknot.GetGoalByID(ctx, s.store, goalID)
	if err != nil {
		return errResult(fmt.Errorf("start verify failed: %w", err))
	}
	wt := strings.TrimSpace(args.WorktreePath)
	if wt == "" {
		wt = strings.TrimSpace(goal.WorktreePath)
	}
	if wt == "" && strings.TrimSpace(goal.SessionID) != "" {
		if sess, sErr := s.store.GetSession(strings.TrimSpace(goal.SessionID)); sErr == nil {
			wt = strings.TrimSpace(sess.WorktreePath)
			if wt == "" {
				wt = strings.TrimSpace(sess.RepoRoot)
			}
		}
	}
	if wt == "" {
		wt = strings.TrimSpace(goal.RepoRoot)
	}

	if !s.tryStartVerify(goalID) {
		return appJSONResult(appStartVerifyOutput{
			Started:        false,
			AlreadyRunning: true,
			GoalID:         goalID,
		})
	}

	sessionID := strings.TrimSpace(goal.SessionID)
	goalRepoRoot := strings.TrimSpace(goal.RepoRoot)
	go func(gid, sid, repoRoot, worktree string) {
		defer s.finishVerify(gid)
		vctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		run, vErr := traceknot.RunVerification(vctx, s.store, gid, worktree, traceknot.EvaluateRunOptions{})
		s.invalidateInspectCache()
		if sid == "" {
			return
		}
		var body string
		if vErr != nil {
			body = fmt.Sprintf("[CONTROL ROOM] Async Traceknot verification for goal %s failed: %v", gid, vErr)
		} else {
			body = fmt.Sprintf(
				"[CONTROL ROOM] Async Traceknot verification finished for goal %s: verdict=%s (%d/%d mandatory passed, open_defects=%d).",
				gid, run.QAVerdict, run.Summary.Passed, run.Summary.Mandatory, len(run.OpenDefectIDs),
			)
		}
		if _, injErr := daemon.EnqueueInjection(vctx, s.store, sid, "control-room", "urgent", body); injErr != nil {
			s.logger.Printf("enqueue async verify injection for %s failed: %v", sid, injErr)
		}
		shouldWake := vErr != nil
		runID := "err"
		if vErr == nil {
			runID = run.RunID
			if runID == "" {
				runID = fmt.Sprintf("%d", time.Now().UTC().UnixNano())
			}
			if !s.isGoalStillAwaitingApproval(vctx, nil, &run) &&
				(run.QAVerdict == traceknot.VerdictPass ||
					run.QAVerdict == traceknot.VerdictPassWithAcceptedRisk ||
					run.QAVerdict == traceknot.VerdictFail) {
				shouldWake = true
			}
		}
		if shouldWake {
			_ = s.triggerControlRoomWakeup(vctx, wakeup.ControlRoomRequest{
				EventKey:         fmt.Sprintf("verify:%s:%s", gid, runID),
				RepoRoot:         repoRoot,
				RecipientSession: sid,
				Action:           "verify_finished",
				Title:            "[Control Room] Verification finished",
				Message:          body,
			})
		}
	}(goalID, sessionID, goalRepoRoot, wt)

	return appJSONResult(appStartVerifyOutput{
		Started:        true,
		AlreadyRunning: false,
		GoalID:         goalID,
	})
}

func goalToolDefinitions() []toolDef {
	return []toolDef{
		{
			Name:        "coord_goal_lock",
			Description: "Freeze and lock an immutable Traceknot Goal Contract (test basis + mandatory verification obligations) for a session with a monotonic SHA-256 ratchet.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"goal_id":       {Type: "string", Description: "Optional explicit goal ID."},
					"session_id":    {Type: "string", Description: "Root session/conversation ID."},
					"repo_root":     {Type: "string", Description: "Git repository root path."},
					"worktree_path": {Type: "string", Description: "Optional worktree path used to resolve repo/branch."},
					"branch":        {Type: "string", Description: "Optional git branch."},
					"summary":          {Type: "string", Description: "Concise statement of the session's immutable goal."},
					"assurance":        {Type: "string", Description: "Verification assurance level: local | release (default local)."},
					"auto_final_audit": {Type: "boolean", Description: "Automatically inject final hardcoding/hygiene audit obligation (default true; always enforced true under release assurance)."},
					"basis": {
						Type:        "array",
						Description: "Test basis items: [{id, kind, origin, text, source?}].",
						Items:       &schemaProperty{Type: "object"},
					},
					"obligations": {
						Type:        "array",
						Description: "Verification obligations: [{id, basis_ids, summary, expected_result, risk_level(R0..R3), mandatory(bool), exec_kind(command|browser|review|experiment|approval), min_independence, executable?, argv?, workdir?, timeout_seconds?, required_artifacts?, require_clean_wt?}]. Trivial no-op commands (echo/true) are rejected.",
						Items:       &schemaProperty{Type: "object"},
					},
				},
				Required:             []string{"session_id", "summary", "basis", "obligations"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_goal_add_obligation",
			Description: "Monotonically append new basis items, obligations, or stricter assurance (local->release) to a locked Goal Contract. Deleting or weakening locked obligations is rejected (ratchet).",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"goal_id":     {Type: "string", Description: "Target locked goal ID (optional if session_id provided)."},
					"session_id":  {Type: "string", Description: "Session ID (used to resolve active locked goal)."},
					"assurance":   {Type: "string", Description: "Optional upgraded assurance (only local->release permitted)."},
					"basis":       {Type: "array", Description: "Additional basis items to append.", Items: &schemaProperty{Type: "object"}},
					"obligations": {Type: "array", Description: "Additional obligations to append.", Items: &schemaProperty{Type: "object"}},
				},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_goal_verify",
			Description: "Execute native Go Traceknot verification for a session's locked Goal Contract bound to the live git snapshot and persist the proof-carrying QA verdict.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"goal_id":        {Type: "string", Description: "Target goal ID (optional if session_id provided)."},
					"session_id":     {Type: "string", Description: "Session ID."},
					"worktree_path":  {Type: "string", Description: "Worktree path to snapshot and verify."},
					"skip_execution": {Type: "boolean", Description: "If true, evaluate already-recorded external evidence without running commands."},
				},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_goal_status",
			Description: "Inspect the active locked Goal Contract, latest verification run, snapshot freshness, unmet obligations, and delivery gate status.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"goal_id":       {Type: "string", Description: "Optional goal ID."},
					"session_id":    {Type: "string", Description: "Session ID."},
					"worktree_path": {Type: "string", Description: "Optional worktree path for live snapshot freshness check."},
				},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_goal_record_evidence",
			Description: "Attach externally produced verification evidence (CI pipeline, browser E2E, independent reviewer, human approval) bound to a specific snapshot_id.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"goal_id":           {Type: "string", Description: "Goal ID (optional if session_id provided)."},
					"session_id":        {Type: "string", Description: "Session ID."},
					"caller_session_id": {Type: "string", Description: "Optional caller conversation ID (falls back to ANTIGRAVITY_CONVERSATION_ID). Distinct independent verifier sessions may attest harness-managed/external-system evidence up to independent-producer; implementing/anonymous callers remain restricted to self/self-check."},
					"obligation_id":     {Type: "string", Description: "Linked obligation ID."},
					"snapshot_id":       {Type: "string", Description: "Exact snapshot_id (computed from worktree_path if omitted)."},
					"worktree_path":     {Type: "string", Description: "Worktree path used to compute snapshot_id if omitted."},
					"producer_kind":     {Type: "string", Description: "self|harness-managed|deterministic-verifier|ci|human|external-system"},
					"producer_identity": {Type: "string", Description: "Producer identifier (e.g. gitlab-ci/pipeline#123, browser-e2e)."},
					"independence":      {Type: "string", Description: "self-check|separate-verification-context|independent-producer|external-approval"},
					"exec_kind":         {Type: "string", Description: "command|browser|review|experiment|approval"},
					"exec_identity":     {Type: "string", Description: "Scenario or job identifier."},
					"exit_status":       {Type: "string", Description: "passed|failed|blocked|cancelled|timed-out"},
					"verdict":           {Type: "string", Description: "PASS|FAIL|BLOCKED|INCOMPLETE"},
					"summary":           {Type: "string", Description: "Observed result summary."},
					"artifacts":         {Type: "array", Description: "Observed artifact paths.", Items: &schemaProperty{Type: "string"}},
					"content_hash":      {Type: "string", Description: "Optional 64-char SHA-256 hex digest of artifact/output."},
				},
				Required:             []string{"obligation_id", "producer_kind", "producer_identity", "independence", "exec_kind", "exec_identity", "exit_status", "verdict", "summary"},
				AdditionalProperties: false,
			},
		},
		{
			Name:        "coord_goal_record_defect",
			Description: "Record or update a material defect linked to a Goal Contract. Open material defects force aggregate QA verdict FAIL.",
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"defect_id":     {Type: "string", Description: "Optional defect ID (for updates)."},
					"goal_id":       {Type: "string", Description: "Goal ID (optional if session_id provided)."},
					"session_id":    {Type: "string", Description: "Session ID."},
					"snapshot_id":   {Type: "string", Description: "Optional snapshot ID."},
					"worktree_path": {Type: "string", Description: "Optional worktree path to compute snapshot_id."},
					"summary":       {Type: "string", Description: "Concise defect summary."},
					"basis_ids":     {Type: "array", Description: "Affected basis IDs.", Items: &schemaProperty{Type: "string"}},
					"obligation_id": {Type: "string", Description: "Affected obligation ID."},
					"evidence_id":   {Type: "string", Description: "Supporting observation/evidence ID."},
					"expected":      {Type: "string", Description: "Expected behavior."},
					"actual":        {Type: "string", Description: "Actual observed behavior."},
					"severity":      {Type: "string", Description: "S1|S2|S3|S4"},
					"priority":      {Type: "string", Description: "P0|P1|P2|P3"},
					"status":        {Type: "string", Description: "NEW|TRIAGED|IN_PROGRESS|FIXED|CONFIRMED|CLOSED|REJECTED|DEFERRED|ACCEPTED_RISK|REOPENED"},
					"owner":         {Type: "string", Description: "Defect owner."},
				},
				Required:             []string{"summary"},
				AdditionalProperties: false,
			},
		},
	}
}

func goalAppToolDefinitions() []toolDef {
	appOnlyMeta := &toolMeta{
		UI: &toolUIMeta{
			Visibility: []string{"app"},
		},
	}
	return []toolDef{
		{
			Name:        "coord_app_approve_goal_batch",
			Title:       "Coord App Approve Goal Batch",
			Description: "App-only operator action to atomically approve all obligations currently awaiting approval for a goal bound strictly to expected_snapshot_id and re-evaluate the goal verdict.",
			Meta:        appOnlyMeta,
			InputSchema: inputSchema{
				Type: "object",
				Properties: map[string]schemaProperty{
					"goal_id":                {Type: "string", Description: "Goal contract ID."},
					"expected_snapshot_id":   {Type: "string", Description: "CAS snapshot_id matching live worktree state."},
					"expected_contract_hash": {Type: "string", Description: "Optional CAS contract_hash."},
					"summary":                {Type: "string", Description: "Optional operator batch approval summary."},
					"include_done":           {Type: "boolean", Description: "Include sessions marked done in refreshed snapshot."},
					"repo_root":              {Type: "string", Description: "Optional repository root filter for refreshed snapshot."},
				},
				Required:             []string{"goal_id", "expected_snapshot_id"},
				AdditionalProperties: false,
			},
		},
	}
}
