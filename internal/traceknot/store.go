package traceknot

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	tsLayout       = "2006-01-02T15:04:05.000000000Z"
	goalSelectCols = `goal_id, session_id, repo_root, worktree_path, branch, summary, assurance, state, contract_hash,
		basis_json, obligations_json, last_verdict, last_snapshot_id, last_head_sha,
		last_run_id, last_verified_at, unlocked_by, unlock_reason, created_at, updated_at`
)

// ErrNoLockedGoal indicates the session has no active locked goal contract.
var ErrNoLockedGoal = errors.New("no locked goal contract for session")

func fmtTS(t time.Time) string {
	return t.UTC().Format(tsLayout)
}

func parseTS(s string) (time.Time, error) {
	if strings.TrimSpace(s) == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, err
	}
	return t.UTC(), nil
}

func canonicalRepoPath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if abs, err := filepath.Abs(p); err == nil {
		p = abs
	}
	if real, err := filepath.EvalSymlinks(p); err == nil {
		p = real
	}
	return filepath.Clean(p)
}

func isValidDefectStatus(s string) bool {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case DefectNew, DefectTriaged, DefectInProgress, DefectFixed, DefectConfirmed,
		DefectClosed, DefectRejected, DefectDeferred, DefectAcceptedRisk, DefectReopened:
		return true
	default:
		return false
	}
}

func isOperatorDefectClosure(status string) bool {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case DefectConfirmed, DefectClosed, DefectRejected, DefectDeferred, DefectAcceptedRisk:
		return true
	default:
		return false
	}
}

func isMaterialDefectSeverity(sev, prio string) bool {
	s := strings.ToUpper(strings.TrimSpace(sev))
	p := strings.ToUpper(strings.TrimSpace(prio))
	return s == "S1" || s == "S2" || p == "P0" || p == "P1"
}

// LockGoal atomically creates and locks a new GoalContract for sessionID.
// Uses BEGIN IMMEDIATE + partial UNIQUE index so concurrent LockGoal calls cannot create duplicate locked goals.
func LockGoal(ctx context.Context, st *store.Store, g GoalContract) (GoalContract, error) {
	if st == nil || st.DB() == nil {
		return GoalContract{}, errors.New("store is required")
	}
	if strings.TrimSpace(g.GoalID) == "" {
		g.GoalID = randomID("goal")
	}
	if g.RepoRoot != "" {
		g.RepoRoot = canonicalRepoPath(g.RepoRoot)
	}
	if g.WorktreePath != "" {
		g.WorktreePath = canonicalRepoPath(g.WorktreePath)
	}
	if g.AutoFinalAudit {
		ApplyAutoFinalAudit(&g)
	}
	if err := NormalizeAndValidateGoal(&g); err != nil {
		return GoalContract{}, err
	}

	now := time.Now().UTC()
	g.State = GoalStateLocked
	g.LastVerdict = VerdictIncomplete
	g.CreatedAt = now
	g.UpdatedAt = now

	basisJSON, _ := json.Marshal(g.Basis)
	obsJSON, _ := json.Marshal(g.Obligations)

	err := st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		var existingID string
		err := conn.QueryRowContext(ctx,
			`SELECT goal_id FROM session_goals WHERE session_id = ? AND state = ? LIMIT 1`,
			g.SessionID, GoalStateLocked,
		).Scan(&existingID)
		if err == nil && existingID != "" {
			return fmt.Errorf("%w: session %s already has locked goal %s; use add_obligation to append or operator unlock first",
				ErrRatchetViolation, g.SessionID, existingID)
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		_, err = conn.ExecContext(ctx, `
			INSERT INTO session_goals (
				goal_id, session_id, repo_root, worktree_path, branch, summary, assurance, state, contract_hash,
				basis_json, obligations_json, last_verdict, last_snapshot_id, last_head_sha,
				last_run_id, last_verified_at, unlocked_by, unlock_reason, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', '', '', '', '', '', ?, ?)`,
			g.GoalID, g.SessionID, g.RepoRoot, g.WorktreePath, g.Branch, g.Summary, g.Assurance, g.State, g.ContractHash,
			string(basisJSON), string(obsJSON), g.LastVerdict, fmtTS(now), fmtTS(now),
		)
		if err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "unique") {
				return fmt.Errorf("%w: session %s already has a locked goal", ErrRatchetViolation, g.SessionID)
			}
			return fmt.Errorf("insert session goal: %w", err)
		}
		return nil
	})
	if err != nil {
		return GoalContract{}, err
	}
	_, _ = st.ReopenSessionIfDone(g.SessionID)
	return g, nil
}

// AddObligations atomically applies monotonic ratchet-safe additions inside BEGIN IMMEDIATE with CAS on contract_hash.
func AddObligations(ctx context.Context, st *store.Store, goalID string, addedBasis []BasisItem, addedObligations []Obligation, assurance string) (GoalContract, error) {
	if st == nil || st.DB() == nil {
		return GoalContract{}, errors.New("store is required")
	}
	var updated GoalContract
	err := st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		row := conn.QueryRowContext(ctx, `SELECT `+goalSelectCols+` FROM session_goals WHERE goal_id = ?`, strings.TrimSpace(goalID))
		cur, err := scanGoal(row)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return err
		}

		effBasis := append([]BasisItem(nil), addedBasis...)
		effObs := append([]Obligation(nil), addedObligations...)
		targetAssurance := strings.ToLower(strings.TrimSpace(assurance))
		if targetAssurance == "" {
			targetAssurance = cur.Assurance
		}
		// Reject any tampered built-in auto-audit obligations supplied by caller.
		for _, ao := range effObs {
			if err := validateReservedAutoAuditObligation(ao, targetAssurance); err != nil {
				return err
			}
		}
		// Whenever upgrading to release assurance, ALWAYS enforce canonical built-in final audit gates
		// regardless of whether cur previously opted into auto_final_audit.
		if targetAssurance == AssuranceRelease {
			if !hasBasisID(cur.Basis, BasisIDAutoFinalAudit) {
				effBasis = upsertBasisByID(effBasis, autoFinalAuditBasis())
			}
			// Monotonically tighten RequireCleanWT on an existing OBL-AUTO-HARDCODING-AUDIT when upgrading local->release.
			if hasObligationID(cur.Obligations, OblIDAutoHardcodingAudit) {
				for i := range cur.Obligations {
					if strings.TrimSpace(cur.Obligations[i].ID) == OblIDAutoHardcodingAudit {
						cur.Obligations[i].RequireCleanWT = true
					}
				}
			} else {
				effObs = upsertObligationByID(effObs, autoHardcodingAuditObligation(AssuranceRelease))
			}
			if !hasObligationID(cur.Obligations, OblIDAutoAdversarialZTQA) {
				effObs = upsertObligationByID(effObs, autoAdversarialZTQAObligation())
			}
		}

		next, err := MergeRatchetAdditions(cur, effBasis, effObs, assurance)
		if err != nil {
			return err
		}

		now := time.Now().UTC()
		next.UpdatedAt = now
		if next.ContractHash != cur.ContractHash {
			next.LastVerdict = VerdictIncomplete
		}

		basisJSON, _ := json.Marshal(next.Basis)
		obsJSON, _ := json.Marshal(next.Obligations)

		res, err := conn.ExecContext(ctx, `
			UPDATE session_goals
			SET assurance = ?, contract_hash = ?, basis_json = ?, obligations_json = ?,
			    last_verdict = ?, updated_at = ?
			WHERE goal_id = ? AND state = ? AND contract_hash = ?`,
			next.Assurance, next.ContractHash, string(basisJSON), string(obsJSON),
			next.LastVerdict, fmtTS(now), next.GoalID, GoalStateLocked, cur.ContractHash,
		)
		if err != nil {
			return fmt.Errorf("update locked goal %s: %w", goalID, err)
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return fmt.Errorf("concurrent modification detected on goal %s", goalID)
		}
		updated = next
		return nil
	})
	if err != nil {
		return GoalContract{}, err
	}
	return updated, nil
}

// UnlockGoal is an operator-only action (CLI or Control Room UI) that unlocks a goal contract with audit metadata.
func UnlockGoal(ctx context.Context, st *store.Store, goalID, unlockedBy, reason string) (GoalContract, error) {
	if st == nil || st.DB() == nil {
		return GoalContract{}, errors.New("store is required")
	}
	unlockedBy = strings.TrimSpace(unlockedBy)
	reason = strings.TrimSpace(reason)
	if unlockedBy == "" || reason == "" {
		return GoalContract{}, errors.New("unlocked_by and reason are required for operator unlock")
	}
	now := time.Now().UTC()
	var out GoalContract
	err := st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		res, err := conn.ExecContext(ctx, `
			UPDATE session_goals
			SET state = ?, unlocked_by = ?, unlock_reason = ?, updated_at = ?
			WHERE goal_id = ?`,
			GoalStateUnlocked, unlockedBy, reason, fmtTS(now), strings.TrimSpace(goalID),
		)
		if err != nil {
			return fmt.Errorf("unlock goal %s: %w", goalID, err)
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return store.ErrNotFound
		}
		row := conn.QueryRowContext(ctx, `SELECT `+goalSelectCols+` FROM session_goals WHERE goal_id = ?`, strings.TrimSpace(goalID))
		g, err := scanGoal(row)
		if err != nil {
			return err
		}
		out = g
		return nil
	})
	if err != nil {
		return GoalContract{}, err
	}
	return out, nil
}

// RecordExternalEvidence persists externally produced verification evidence.
// Enforces Zero-Trust authority: when actorIsOperator is false (model-facing MCP), ONLY
// producer_kind="self" and independence="self-check" are permitted so an agent cannot forge
// CI/human/independent-producer/external-approval receipts.
func RecordExternalEvidence(ctx context.Context, st *store.Store, ev ExternalEvidence, actorIsOperator bool) (ExternalEvidence, error) {
	return RecordExternalEvidenceWithCaller(ctx, st, ev, "", actorIsOperator)
}

// RecordExternalEvidenceWithCaller persists verification evidence with caller-session awareness.
// Security boundary when actorIsOperator is false:
//   - Empty callerSessionID or callerSessionID == goal.SessionID (self-grading): STRICTLY only
//     producer_kind="self" with independence="self-check".
//   - Distinct callerSessionID != goal.SessionID (independent subagent/verifier conversation) with
//     non-empty snapshot_id and summary: permits producer_kind="harness-managed" or
//     "external-system" with independence="separate-verification-context" or
//     "independent-producer" (never "external-approval", which remains operator-only).
//     ProducerIdentity is required to record callerSessionID for auditability.
func RecordExternalEvidenceWithCaller(ctx context.Context, st *store.Store, ev ExternalEvidence, callerSessionID string, actorIsOperator bool) (ExternalEvidence, error) {
	if st == nil || st.DB() == nil {
		return ExternalEvidence{}, errors.New("store is required")
	}
	ev.GoalID = strings.TrimSpace(ev.GoalID)
	ev.ObligationID = strings.TrimSpace(ev.ObligationID)
	ev.SnapshotID = strings.TrimSpace(ev.SnapshotID)
	ev.ProducerKind = strings.TrimSpace(ev.ProducerKind)
	ev.ProducerIdentity = strings.TrimSpace(ev.ProducerIdentity)
	ev.Independence = strings.TrimSpace(ev.Independence)
	ev.Summary = strings.TrimSpace(ev.Summary)
	callerSessionID = strings.TrimSpace(callerSessionID)

	if ev.GoalID == "" || ev.ObligationID == "" || ev.SnapshotID == "" {
		return ExternalEvidence{}, errors.New("goal_id, obligation_id, and snapshot_id are required")
	}
	if !isAllowedProducer(ev.ProducerKind) {
		return ExternalEvidence{}, fmt.Errorf("invalid producer_kind %q", ev.ProducerKind)
	}
	if IndependenceRank(ev.Independence) == 0 {
		return ExternalEvidence{}, fmt.Errorf("invalid independence %q", ev.Independence)
	}
	if !actorIsOperator {
		goal, err := GetGoalByID(ctx, st, ev.GoalID)
		if err != nil {
			return ExternalEvidence{}, fmt.Errorf("load goal %s for evidence authority check: %w", ev.GoalID, err)
		}
		var targetOb *Obligation
		for i := range goal.Obligations {
			if goal.Obligations[i].ID == ev.ObligationID {
				targetOb = &goal.Obligations[i]
				break
			}
		}
		isDistinctCaller := callerSessionID != "" && callerSessionID != strings.TrimSpace(goal.SessionID)
		if !isDistinctCaller {
			if ev.ProducerKind != ProducerSelf || ev.Independence != IndSelfCheck {
				return ExternalEvidence{}, fmt.Errorf("%w: implementing/anonymous callers may only submit producer_kind=%q with independence=%q (got producer=%q independence=%q)",
					ErrUnauthorizedAuthority, ProducerSelf, IndSelfCheck, ev.ProducerKind, ev.Independence)
			}
			// Auto-promote verifiable non-command, non-approval evidence (e.g. parent coordinator
			// recording an independent subagent/swarm review or real on-disk E2E/audit artifacts)
			// so routine review/browser/experiment checks do not force manual Control Room clicks.
			if targetOb != nil &&
				targetOb.ExecKind != ExecKindCommand &&
				targetOb.ExecKind != ExecKindApproval &&
				targetOb.MinIndependence != IndExternalApproval &&
				hasVerifiableIndependentEvidence(ev, goal) {
				targetInd := targetOb.MinIndependence
				if IndependenceRank(targetInd) > IndependenceRank(IndIndependentProduce) {
					targetInd = IndIndependentProduce
				}
				if IndependenceRank(targetInd) > IndependenceRank(ev.Independence) {
					ev.ProducerKind = ProducerHarness
					ev.Independence = targetInd
				}
			}
		} else {
			isSelfCheck := ev.ProducerKind == ProducerSelf && ev.Independence == IndSelfCheck
			isAllowedSubagentProducer := ev.ProducerKind == ProducerHarness || ev.ProducerKind == ProducerExternal
			isAllowedSubagentInd := ev.Independence == IndSeparateContext || ev.Independence == IndIndependentProduce
			if !isSelfCheck {
				if ev.Summary == "" {
					return ExternalEvidence{}, errors.New("summary is required for independent subagent evidence")
				}
				if ev.Independence == IndExternalApproval || !isAllowedSubagentProducer || !isAllowedSubagentInd {
					return ExternalEvidence{}, fmt.Errorf("%w: independent subagent callers may only submit producer_kind in (%q,%q) with independence in (%q,%q) (got producer=%q independence=%q)",
						ErrUnauthorizedAuthority, ProducerHarness, ProducerExternal, IndSeparateContext, IndIndependentProduce, ev.ProducerKind, ev.Independence)
				}
				// Prevent non-operator subagents from bypassing real command execution (e.g. go test / coord-broker audit)
				// by submitting ProducerExternal + IndIndependentProduce against a command obligation.
				if targetOb != nil && targetOb.ExecKind == ExecKindCommand {
					return ExternalEvidence{}, fmt.Errorf("%w: independent subagent callers may not attest command obligation %q; run coord_goal_verify instead",
						ErrUnauthorizedAuthority, targetOb.ID)
				}
			}
			if ev.ProducerIdentity == "" {
				ev.ProducerIdentity = "subagent/" + callerSessionID
			} else if !strings.Contains(ev.ProducerIdentity, callerSessionID) {
				ev.ProducerIdentity = fmt.Sprintf("%s (caller=%s)", ev.ProducerIdentity, callerSessionID)
			}
		}
	}

	if strings.TrimSpace(ev.EvidenceID) == "" {
		ev.EvidenceID = randomID("ev")
	}
	if ev.ObservedAt.IsZero() {
		ev.ObservedAt = time.Now().UTC()
	}
	if strings.TrimSpace(ev.ContentHash) == "" {
		ev.ContentHash = sha256HexStr(ev.GoalID + "|" + ev.ObligationID + "|" + ev.SnapshotID + "|" + ev.Summary)
	}

	artsJSON, _ := json.Marshal(ev.Artifacts)
	err := st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
			INSERT INTO goal_external_evidence (
				evidence_id, goal_id, obligation_id, snapshot_id, producer_kind, producer_identity,
				independence, exec_kind, exec_identity, exit_status, verdict, summary, artifacts_json,
				content_hash, observed_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			ev.EvidenceID, ev.GoalID, ev.ObligationID, ev.SnapshotID, ev.ProducerKind, ev.ProducerIdentity,
			ev.Independence, ev.ExecKind, ev.ExecIdentity, ev.ExitStatus, ev.Verdict, ev.Summary,
			string(artsJSON), ev.ContentHash, fmtTS(ev.ObservedAt),
		)
		return err
	})
	if err != nil {
		return ExternalEvidence{}, fmt.Errorf("insert external evidence: %w", err)
	}
	return ev, nil
}

// hasVerifiableIndependentEvidence reports whether a PASS evidence submission for a non-command,
// non-approval obligation carries verifiable independent execution proof (either an explicit
// independent subagent/swarm/auditor producer identity distinct from the goal's implementing
// session, or at least one non-empty artifact file verified on disk) alongside a substantive summary.
func hasVerifiableIndependentEvidence(ev ExternalEvidence, goal *GoalContract) bool {
	if ev.Verdict != VerdictPass || len(strings.TrimSpace(ev.Summary)) < 20 {
		return false
	}
	ident := strings.TrimSpace(ev.ProducerIdentity)
	lowIdent := strings.ToLower(ident)
	goalSID := ""
	wtPath := ""
	if goal != nil {
		goalSID = strings.ToLower(strings.TrimSpace(goal.SessionID))
		wtPath = strings.TrimSpace(goal.WorktreePath)
		if wtPath == "" {
			wtPath = strings.TrimSpace(goal.RepoRoot)
		}
	}
	if ident != "" && (goalSID == "" || lowIdent != goalSID) {
		for _, prefix := range []string{
			"subagent/", "swarm/", "ux-independent-auditor/", "ux-zero-trust-redteam/",
			"ux-blind-explorer/", "verifier/", "auditor/", "redteam/", "independent/",
		} {
			if strings.HasPrefix(lowIdent, prefix) && len(lowIdent) > len(prefix) {
				return true
			}
		}
	}
	if len(ev.Artifacts) > 0 {
		for _, art := range ev.Artifacts {
			a := strings.TrimSpace(art)
			if a == "" {
				continue
			}
			p := a
			if !filepath.IsAbs(p) && wtPath != "" {
				p = filepath.Join(wtPath, a)
			}
			if fi, err := os.Stat(p); err == nil && !fi.IsDir() && fi.Size() > 0 {
				return true
			}
		}
	}
	return false
}

// RecordDefect records or updates a defect bound to goalID.
// Enforces canonical status validation, strict goal_id ownership (no cross-goal overwrite), and
// prevents non-operator callers from closing/dismissing material defects without operator authority.
func RecordDefect(ctx context.Context, st *store.Store, d DefectRecord, actorIsOperator bool) (DefectRecord, error) {
	if st == nil || st.DB() == nil {
		return DefectRecord{}, errors.New("store is required")
	}
	d.GoalID = strings.TrimSpace(d.GoalID)
	d.Summary = strings.TrimSpace(d.Summary)
	if d.GoalID == "" || d.Summary == "" {
		return DefectRecord{}, errors.New("goal_id and summary are required")
	}
	if strings.TrimSpace(d.DefectID) == "" {
		d.DefectID = randomID("def")
	}
	if d.Severity == "" {
		d.Severity = "S2"
	}
	d.Severity = strings.ToUpper(strings.TrimSpace(d.Severity))
	switch d.Severity {
	case "S1", "S2", "S3", "S4":
	default:
		return DefectRecord{}, fmt.Errorf("invalid severity %q (expected S1..S4)", d.Severity)
	}
	if d.Priority == "" {
		d.Priority = "P1"
	}
	d.Priority = strings.ToUpper(strings.TrimSpace(d.Priority))
	switch d.Priority {
	case "P0", "P1", "P2", "P3":
	default:
		return DefectRecord{}, fmt.Errorf("invalid priority %q (expected P0..P3)", d.Priority)
	}
	if d.Status == "" {
		d.Status = DefectNew
	}
	d.Status = strings.ToUpper(strings.TrimSpace(d.Status))
	if !isValidDefectStatus(d.Status) {
		return DefectRecord{}, fmt.Errorf("invalid defect status %q", d.Status)
	}

	now := time.Now().UTC()
	if d.CreatedAt.IsZero() {
		d.CreatedAt = now
	}
	d.UpdatedAt = now
	basisJSON, _ := json.Marshal(d.BasisIDs)

	err := st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		var existingGoalID, existingSev, existingPrio, existingStatus string
		err := conn.QueryRowContext(ctx,
			`SELECT goal_id, severity, priority, status FROM goal_defects WHERE defect_id = ?`,
			d.DefectID,
		).Scan(&existingGoalID, &existingSev, &existingPrio, &existingStatus)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err == nil {
			// Prevent cross-goal defect overwrite.
			if existingGoalID != d.GoalID {
				return fmt.Errorf("%w: defect %s belongs to goal %s, not %s",
					ErrUnauthorizedAuthority, d.DefectID, existingGoalID, d.GoalID)
			}
			// Prevent model callers from self-closing or dismissing material defects.
			if !actorIsOperator && isMaterialDefectSeverity(existingSev, existingPrio) && isOperatorDefectClosure(d.Status) {
				return fmt.Errorf("%w: material defect %s (%s/%s) cannot be transitioned to %s by model caller; operator resolution or accept-risk required",
					ErrUnauthorizedAuthority, d.DefectID, existingSev, existingPrio, d.Status)
			}
			_, err = conn.ExecContext(ctx, `
				UPDATE goal_defects
				SET summary = ?, status = ?, actual = ?, owner = ?, updated_at = ?
				WHERE defect_id = ? AND goal_id = ?`,
				d.Summary, d.Status, d.Actual, d.Owner, fmtTS(d.UpdatedAt), d.DefectID, d.GoalID,
			)
			return err
		}

		// New defect: model callers also cannot insert pre-closed ACCEPTED_RISK/CLOSED material defects.
		if !actorIsOperator && isMaterialDefectSeverity(d.Severity, d.Priority) && isOperatorDefectClosure(d.Status) {
			return fmt.Errorf("%w: cannot create material defect in terminal status %s without operator authority",
				ErrUnauthorizedAuthority, d.Status)
		}
		_, err = conn.ExecContext(ctx, `
			INSERT INTO goal_defects (
				defect_id, goal_id, snapshot_id, summary, basis_ids_json, obligation_id, evidence_id,
				expected, actual, severity, priority, status, owner, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			d.DefectID, d.GoalID, d.SnapshotID, d.Summary, string(basisJSON), d.ObligationID, d.EvidenceID,
			d.Expected, d.Actual, d.Severity, d.Priority, d.Status, d.Owner, fmtTS(d.CreatedAt), fmtTS(d.UpdatedAt),
		)
		return err
	})
	if err != nil {
		return DefectRecord{}, fmt.Errorf("record defect: %w", err)
	}
	return d, nil
}

// AcceptRisk atomically records an operator-approved, time-bounded risk acceptance for targetID
// and refreshes session_goals.last_verdict immediately when a latest verification matches the live snapshot.
func AcceptRisk(ctx context.Context, st *store.Store, acc RiskAcceptance) (RiskAcceptance, error) {
	saved, _, err := AcceptRiskAndReevaluate(ctx, st, acc, "")
	return saved, err
}

// AcceptRiskAndReevaluate records an operator risk acceptance and immediately re-evaluates the goal
// from its latest verification run (zero subprocesses) when the live snapshot still matches.
func AcceptRiskAndReevaluate(ctx context.Context, st *store.Store, acc RiskAcceptance, worktreePath string) (RiskAcceptance, *VerificationRun, error) {
	if st == nil || st.DB() == nil {
		return RiskAcceptance{}, nil, errors.New("store is required")
	}
	acc.GoalID = strings.TrimSpace(acc.GoalID)
	acc.TargetID = strings.TrimSpace(acc.TargetID)
	acc.ApprovedBy = strings.TrimSpace(acc.ApprovedBy)
	acc.Reason = strings.TrimSpace(acc.Reason)
	acc.Mitigation = strings.TrimSpace(acc.Mitigation)
	if acc.GoalID == "" || acc.TargetID == "" || acc.ApprovedBy == "" || acc.Reason == "" || acc.Mitigation == "" {
		return RiskAcceptance{}, nil, errors.New("goal_id, target_id, approved_by, reason, and mitigation are required")
	}
	now := time.Now().UTC()
	if acc.ExpiresAt.IsZero() {
		acc.ExpiresAt = now.Add(24 * time.Hour)
	}
	if !acc.ExpiresAt.After(now) {
		return RiskAcceptance{}, nil, errors.New("expires_at must be in the future")
	}
	if strings.TrimSpace(acc.AcceptanceID) == "" {
		acc.AcceptanceID = randomID("risk")
	}
	acc.CreatedAt = now

	err := st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		if _, err := conn.ExecContext(ctx, `
			INSERT INTO goal_risk_acceptances (
				acceptance_id, goal_id, target_id, approved_by, reason, mitigation, expires_at, created_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			acc.AcceptanceID, acc.GoalID, acc.TargetID, acc.ApprovedBy, acc.Reason, acc.Mitigation, fmtTS(acc.ExpiresAt), fmtTS(acc.CreatedAt),
		); err != nil {
			return fmt.Errorf("insert risk acceptance: %w", err)
		}
		if _, err := conn.ExecContext(ctx, `
			UPDATE goal_defects SET status = ?, updated_at = ? WHERE goal_id = ? AND defect_id = ?`,
			DefectAcceptedRisk, fmtTS(now), acc.GoalID, acc.TargetID,
		); err != nil {
			return fmt.Errorf("update defect status for risk acceptance: %w", err)
		}
		return nil
	})
	if err != nil {
		return RiskAcceptance{}, nil, err
	}

	// Best-effort instant re-evaluation when the goal is locked and its latest run matches the live snapshot.
	goal, gErr := GetGoalByID(ctx, st, acc.GoalID)
	if gErr == nil && goal != nil && goal.State == GoalStateLocked {
		latest, lErr := GetLatestVerification(ctx, st, goal.GoalID)
		if lErr == nil && latest != nil && latest.ContractHash == goal.ContractHash {
			wt := resolveGoalWorktree(st, goal, latest, worktreePath)
			if wt != "" {
				if snap, sErr := ComputeSnapshot(ctx, wt); sErr == nil && snap.SnapshotID == latest.SnapshotID {
					if run, rErr := ReevaluateFromLatestRun(ctx, st, goal.GoalID, snap.WorktreePath); rErr == nil {
						return acc, &run, nil
					}
				}
			}
		}
	}
	return acc, nil, nil
}

func resolveGoalWorktree(st *store.Store, goal *GoalContract, latest *VerificationRun, explicitWT string) string {
	candidates := make([]string, 0, 5)
	if wt := strings.TrimSpace(explicitWT); wt != "" {
		candidates = append(candidates, wt)
	}
	if latest != nil && strings.TrimSpace(latest.VerifiedWorktreePath) != "" {
		candidates = append(candidates, latest.VerifiedWorktreePath)
	}
	if goal != nil && strings.TrimSpace(goal.WorktreePath) != "" {
		candidates = append(candidates, goal.WorktreePath)
	}
	if st != nil && goal != nil && strings.TrimSpace(goal.SessionID) != "" {
		if sess, err := st.GetSession(goal.SessionID); err == nil && strings.TrimSpace(sess.WorktreePath) != "" {
			candidates = append(candidates, sess.WorktreePath)
		}
	}
	if goal != nil && strings.TrimSpace(goal.RepoRoot) != "" {
		candidates = append(candidates, goal.RepoRoot)
	}
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && info.IsDir() {
			return canonicalRepoPath(c)
		}
	}
	if len(candidates) > 0 {
		return candidates[0]
	}
	return ""
}

func persistVerificationRun(ctx context.Context, st *store.Store, run VerificationRun) error {
	obsJSON, _ := json.Marshal(run.Observations)
	evalJSON, _ := json.Marshal(run.Evaluations)
	outJSON, _ := json.Marshal(run.Outcomes)
	defJSON, _ := json.Marshal(run.OpenDefectIDs)
	accJSON, _ := json.Marshal(run.AcceptedRiskIDs)

	cleanInt := 0
	if run.WorktreeClean {
		cleanInt = 1
	}
	readyInt := 0
	if run.ReleaseReady {
		readyInt = 1
	}

	verifiedWT := canonicalRepoPath(run.VerifiedWorktreePath)

	// Reopen any done session BEFORE committing a PASS verdict so PruneStaleSessions
	// cannot race and prematurely supersede a freshly verified goal.
	if strings.TrimSpace(run.SessionID) != "" {
		_, _ = st.ReopenSessionIfDone(run.SessionID)
	}

	return st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		if _, err := conn.ExecContext(ctx, `
			INSERT INTO goal_verifications (
				run_id, goal_id, session_id, contract_hash, snapshot_id, head_sha,
				verified_worktree_path, verified_branch, worktree_clean,
				assurance, qa_verdict, release_ready, observations_json, evaluations_json, outcomes_json,
				open_defect_ids_json, accepted_risk_ids_json, rationale, created_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			run.RunID, run.GoalID, run.SessionID, run.ContractHash, run.SnapshotID, run.HeadSHA,
			verifiedWT, strings.TrimSpace(run.VerifiedBranch), cleanInt,
			run.Assurance, run.QAVerdict, readyInt, string(obsJSON), string(evalJSON), string(outJSON),
			string(defJSON), string(accJSON), run.Rationale, fmtTS(run.CreatedAt),
		); err != nil {
			return fmt.Errorf("persist verification run: %w", err)
		}

		// CAS on contract_hash so a slow verification never clobbers a concurrent ratchet addition.
		// Also backfill worktree_path when session_goals.worktree_path was initially empty.
		_, err := conn.ExecContext(ctx, `
			UPDATE session_goals
			SET last_verdict = ?, last_snapshot_id = ?, last_head_sha = ?, last_run_id = ?,
			    last_verified_at = ?,
			    worktree_path = CASE WHEN worktree_path = '' AND ? != '' THEN ? ELSE worktree_path END,
			    updated_at = ?
			WHERE goal_id = ? AND state = ? AND contract_hash = ?`,
			run.QAVerdict, run.SnapshotID, run.HeadSHA, run.RunID, fmtTS(run.CreatedAt),
			verifiedWT, verifiedWT, fmtTS(run.CreatedAt),
			run.GoalID, GoalStateLocked, run.ContractHash,
		)
		return err
	})
}

// RunVerification executes all obligations of goalID against worktreePath, checks repo & branch binding and
// post-execution snapshot immutability, and atomically persists the verification run with CAS on contract_hash.
func RunVerification(ctx context.Context, st *store.Store, goalID, worktreePath string, opts EvaluateRunOptions) (VerificationRun, error) {
	if st == nil || st.DB() == nil {
		return VerificationRun{}, errors.New("store is required")
	}
	goal, err := GetGoalByID(ctx, st, goalID)
	if err != nil {
		return VerificationRun{}, err
	}
	if goal.State != GoalStateLocked {
		return VerificationRun{}, fmt.Errorf("goal %s has state %q (expected locked)", goal.GoalID, goal.State)
	}
	if strings.TrimSpace(worktreePath) == "" && strings.TrimSpace(goal.WorktreePath) != "" {
		worktreePath = goal.WorktreePath
	}
	snap, err := ComputeSnapshot(ctx, worktreePath)
	if err != nil {
		return VerificationRun{}, err
	}
	// Fail closed against cross-repo verification bypass (verifying a clean dummy repo for a dirty locked repo).
	if goal.RepoRoot != "" && canonicalRepoPath(snap.RepoRoot) != canonicalRepoPath(goal.RepoRoot) {
		return VerificationRun{}, fmt.Errorf("worktree repo %q does not match goal repo %q", snap.RepoRoot, goal.RepoRoot)
	}
	// Fail closed against cross-branch verification bypass (verifying a clean branch for a different locked branch).
	if strings.TrimSpace(goal.Branch) != "" && strings.TrimSpace(snap.Branch) != strings.TrimSpace(goal.Branch) {
		return VerificationRun{}, fmt.Errorf("worktree branch %q does not match goal branch %q", snap.Branch, goal.Branch)
	}

	extEv, err := ListExternalEvidence(ctx, st, goal.GoalID)
	if err != nil {
		return VerificationRun{}, err
	}
	defects, err := ListDefects(ctx, st, goal.GoalID)
	if err != nil {
		return VerificationRun{}, err
	}
	acceptances, err := ListRiskAcceptances(ctx, st, goal.GoalID)
	if err != nil {
		return VerificationRun{}, err
	}

	// Populate diff-aware carry-forward context when a prior verification exists on the same
	// contract hash & branch and the live worktree is clean. Fail closed if git diff fails.
	if !opts.DiffKnown && opts.PrevRun == nil && snap.Clean && !opts.SkipExecution && !opts.ReuseCarriedCommandObservations {
		prevRun, pErr := GetLatestVerification(ctx, st, goal.GoalID)
		if pErr == nil && prevRun != nil &&
			prevRun.ContractHash == goal.ContractHash &&
			prevRun.HeadSHA != "" && prevRun.HeadSHA != snap.HeadSHA &&
			(prevRun.VerifiedBranch == "" || snap.Branch == "" || prevRun.VerifiedBranch == snap.Branch) {
			if changedFiles, dErr := gitDiffNameOnly(ctx, snap.WorktreePath, prevRun.HeadSHA, snap.HeadSHA); dErr == nil {
				opts.PrevRun = prevRun
				opts.DiffChangedFiles = changedFiles
				opts.DiffKnown = true
			}
		}
	}

	now := time.Now().UTC()
	run := ExecuteAndEvaluate(ctx, *goal, snap, extEv, defects, acceptances, opts, now)

	// Re-snapshot after execution: if any verifier command mutated the worktree, fail closed.
	if !opts.SkipExecution && !opts.ReuseCarriedCommandObservations {
		if snapAfter, aErr := ComputeSnapshot(ctx, worktreePath); aErr == nil && snapAfter.SnapshotID != snap.SnapshotID {
			run.QAVerdict = VerdictFail
			run.ReleaseReady = false
			run.WorktreeClean = snapAfter.Clean
			run.Rationale = fmt.Sprintf("worktree mutated during verification (before=%s, after=%s)", shortHash(snap.SnapshotID), shortHash(snapAfter.SnapshotID))
		}
	}

	if err := persistVerificationRun(ctx, st, run); err != nil {
		return VerificationRun{}, err
	}
	return run, nil
}

// ReevaluateFromLatestRun performs a fast (<10ms, zero-subprocess) re-evaluation of goalID against
// the live git snapshot, carrying forward command observations from the latest run when both
// SnapshotID and ContractHash match (still checking freshness TTL and required artifacts),
// re-evaluating all external evidence, defects, and risk acceptances, and persisting atomically.
func ReevaluateFromLatestRun(ctx context.Context, st *store.Store, goalID, worktreePath string) (VerificationRun, error) {
	if st == nil || st.DB() == nil {
		return VerificationRun{}, errors.New("store is required")
	}
	goal, err := GetGoalByID(ctx, st, goalID)
	if err != nil {
		return VerificationRun{}, err
	}
	if goal.State != GoalStateLocked {
		return VerificationRun{}, fmt.Errorf("goal %s has state %q (expected locked)", goal.GoalID, goal.State)
	}

	latest, lErr := GetLatestVerification(ctx, st, goal.GoalID)
	if lErr != nil && !errors.Is(lErr, store.ErrNotFound) {
		return VerificationRun{}, lErr
	}
	if errors.Is(lErr, store.ErrNotFound) {
		latest = nil
	}

	wt := resolveGoalWorktree(st, goal, latest, worktreePath)
	snap, err := ComputeSnapshot(ctx, wt)
	if err != nil {
		return VerificationRun{}, err
	}
	if goal.RepoRoot != "" && canonicalRepoPath(snap.RepoRoot) != canonicalRepoPath(goal.RepoRoot) {
		return VerificationRun{}, fmt.Errorf("worktree repo %q does not match goal repo %q", snap.RepoRoot, goal.RepoRoot)
	}
	if strings.TrimSpace(goal.Branch) != "" && strings.TrimSpace(snap.Branch) != strings.TrimSpace(goal.Branch) {
		return VerificationRun{}, fmt.Errorf("worktree branch %q does not match goal branch %q", snap.Branch, goal.Branch)
	}

	extEv, err := ListExternalEvidence(ctx, st, goal.GoalID)
	if err != nil {
		return VerificationRun{}, err
	}
	defects, err := ListDefects(ctx, st, goal.GoalID)
	if err != nil {
		return VerificationRun{}, err
	}
	acceptances, err := ListRiskAcceptances(ctx, st, goal.GoalID)
	if err != nil {
		return VerificationRun{}, err
	}

	var carried []Observation
	if latest != nil && latest.SnapshotID == snap.SnapshotID && latest.ContractHash == goal.ContractHash {
		carried = latest.Observations
	}

	now := time.Now().UTC()
	run := ExecuteAndEvaluate(ctx, *goal, snap, extEv, defects, acceptances, EvaluateRunOptions{
		ReuseCarriedCommandObservations: true,
		CarriedObservations:             carried,
	}, now)

	if err := persistVerificationRun(ctx, st, run); err != nil {
		return VerificationRun{}, err
	}
	return run, nil
}

// ApproveObligation records an operator-verified approval for a single Traceknot obligation bound
// strictly to ExpectedSnapshotID (and optional ExpectedContractHash), enforces release/clean-wt and
// artifact invariants, and immediately refreshes the goal's verdict via ReevaluateFromLatestRun.
func ApproveObligation(ctx context.Context, st *store.Store, req ApproveObligationRequest) (ApproveObligationResult, error) {
	if st == nil || st.DB() == nil {
		return ApproveObligationResult{}, errors.New("store is required")
	}
	req.GoalID = strings.TrimSpace(req.GoalID)
	req.ObligationID = strings.TrimSpace(req.ObligationID)
	req.ExpectedSnapshotID = strings.TrimSpace(req.ExpectedSnapshotID)
	req.ExpectedContractHash = strings.TrimSpace(req.ExpectedContractHash)
	req.WorktreePath = strings.TrimSpace(req.WorktreePath)
	req.ApprovedBy = strings.TrimSpace(req.ApprovedBy)
	req.Summary = strings.TrimSpace(req.Summary)

	if req.GoalID == "" || req.ObligationID == "" || req.ExpectedSnapshotID == "" || req.ApprovedBy == "" {
		return ApproveObligationResult{}, errors.New("goal_id, obligation_id, expected_snapshot_id, and approved_by are required")
	}

	goal, err := GetGoalByID(ctx, st, req.GoalID)
	if err != nil {
		return ApproveObligationResult{}, err
	}
	if goal.State != GoalStateLocked {
		return ApproveObligationResult{}, fmt.Errorf("goal %s has state %q (expected locked)", goal.GoalID, goal.State)
	}
	if req.ExpectedContractHash != "" && goal.ContractHash != req.ExpectedContractHash {
		return ApproveObligationResult{}, fmt.Errorf("contract_hash mismatch for goal %s (expected %s, current %s)",
			goal.GoalID, shortHash(req.ExpectedContractHash), shortHash(goal.ContractHash))
	}

	var targetOb *Obligation
	for i := range goal.Obligations {
		if goal.Obligations[i].ID == req.ObligationID {
			targetOb = &goal.Obligations[i]
			break
		}
	}
	if targetOb == nil {
		return ApproveObligationResult{}, fmt.Errorf("obligation %q not found in goal %s", req.ObligationID, goal.GoalID)
	}

	latest, lErr := GetLatestVerification(ctx, st, goal.GoalID)
	if lErr != nil && !errors.Is(lErr, store.ErrNotFound) {
		return ApproveObligationResult{}, lErr
	}
	if errors.Is(lErr, store.ErrNotFound) {
		latest = nil
	}

	wt := resolveGoalWorktree(st, goal, latest, req.WorktreePath)
	snap, err := ComputeSnapshot(ctx, wt)
	if err != nil {
		return ApproveObligationResult{}, err
	}
	if goal.RepoRoot != "" && canonicalRepoPath(snap.RepoRoot) != canonicalRepoPath(goal.RepoRoot) {
		return ApproveObligationResult{}, fmt.Errorf("worktree repo %q does not match goal repo %q", snap.RepoRoot, goal.RepoRoot)
	}
	if strings.TrimSpace(goal.Branch) != "" && strings.TrimSpace(snap.Branch) != strings.TrimSpace(goal.Branch) {
		return ApproveObligationResult{}, fmt.Errorf("worktree branch %q does not match goal branch %q", snap.Branch, goal.Branch)
	}
	if snap.SnapshotID != req.ExpectedSnapshotID {
		return ApproveObligationResult{}, fmt.Errorf("snapshot_id mismatch (expected %s, live %s); refresh and re-verify before approving",
			shortHash(req.ExpectedSnapshotID), shortHash(snap.SnapshotID))
	}
	if (goal.Assurance == AssuranceRelease || targetOb.RequireCleanWT) && !snap.Clean {
		return ApproveObligationResult{}, fmt.Errorf("clean committed worktree required for obligation %s (%d dirty file(s))",
			targetOb.ID, len(snap.DirtyFiles))
	}
	if len(targetOb.RequiredArtifacts) > 0 && !artifactsSatisfied(targetOb.RequiredArtifacts, req.Artifacts, snap.WorktreePath) {
		return ApproveObligationResult{}, fmt.Errorf("required artifacts for obligation %s are missing or empty", targetOb.ID)
	}

	ind := IndIndependentProduce
	if IndependenceRank(targetOb.MinIndependence) > IndependenceRank(ind) {
		ind = targetOb.MinIndependence
	}
	summary := req.Summary
	if summary == "" {
		summary = fmt.Sprintf("approved by %s", req.ApprovedBy)
	}

	ev, err := RecordExternalEvidence(ctx, st, ExternalEvidence{
		GoalID:           goal.GoalID,
		ObligationID:     targetOb.ID,
		SnapshotID:       snap.SnapshotID,
		ProducerKind:     ProducerHuman,
		ProducerIdentity: req.ApprovedBy,
		Independence:     ind,
		ExecKind:         targetOb.ExecKind,
		ExecIdentity:     "operator-approval/" + targetOb.ID,
		ExitStatus:       ExitPassed,
		Verdict:          VerdictPass,
		Summary:          summary,
		Artifacts:        req.Artifacts,
	}, true)
	if err != nil {
		return ApproveObligationResult{}, err
	}

	run, err := ReevaluateFromLatestRun(ctx, st, goal.GoalID, snap.WorktreePath)
	if err != nil {
		return ApproveObligationResult{}, err
	}
	return ApproveObligationResult{Evidence: ev, Run: run}, nil
}

// ApproveAllAwaitingObligations atomically records operator-verified approvals for all obligations
// currently in AwaitingApprovalIDs for goalID, bound strictly to expectedSnapshotID and optional
// expectedContractHash, then refreshes the goal's verdict via ReevaluateFromLatestRun.
func ApproveAllAwaitingObligations(
	ctx context.Context,
	st *store.Store,
	goalID, expectedSnapshotID, expectedContractHash, approvedBy, summary string,
) (ApproveObligationResult, []string, error) {
	if st == nil || st.DB() == nil {
		return ApproveObligationResult{}, nil, errors.New("store is required")
	}
	goalID = strings.TrimSpace(goalID)
	expectedSnapshotID = strings.TrimSpace(expectedSnapshotID)
	expectedContractHash = strings.TrimSpace(expectedContractHash)
	approvedBy = strings.TrimSpace(approvedBy)
	summary = strings.TrimSpace(summary)

	if goalID == "" || expectedSnapshotID == "" || approvedBy == "" {
		return ApproveObligationResult{}, nil, errors.New("goal_id, expected_snapshot_id, and approved_by are required")
	}

	goal, err := GetGoalByID(ctx, st, goalID)
	if err != nil {
		return ApproveObligationResult{}, nil, err
	}
	if goal.State != GoalStateLocked {
		return ApproveObligationResult{}, nil, fmt.Errorf("goal %s has state %q (expected locked)", goal.GoalID, goal.State)
	}
	if expectedContractHash != "" && goal.ContractHash != expectedContractHash {
		return ApproveObligationResult{}, nil, fmt.Errorf("contract_hash mismatch for goal %s (expected %s, current %s)",
			goal.GoalID, shortHash(expectedContractHash), shortHash(goal.ContractHash))
	}

	latest, lErr := GetLatestVerification(ctx, st, goal.GoalID)
	if lErr != nil {
		return ApproveObligationResult{}, nil, fmt.Errorf("load latest verification for goal %s: %w", goal.GoalID, lErr)
	}

	wt := resolveGoalWorktree(st, goal, latest, "")
	snap, err := ComputeSnapshot(ctx, wt)
	if err != nil {
		return ApproveObligationResult{}, nil, err
	}
	if goal.RepoRoot != "" && canonicalRepoPath(snap.RepoRoot) != canonicalRepoPath(goal.RepoRoot) {
		return ApproveObligationResult{}, nil, fmt.Errorf("worktree repo %q does not match goal repo %q", snap.RepoRoot, goal.RepoRoot)
	}
	if strings.TrimSpace(goal.Branch) != "" && strings.TrimSpace(snap.Branch) != strings.TrimSpace(goal.Branch) {
		return ApproveObligationResult{}, nil, fmt.Errorf("worktree branch %q does not match goal branch %q", snap.Branch, goal.Branch)
	}
	if snap.SnapshotID != expectedSnapshotID {
		return ApproveObligationResult{}, nil, fmt.Errorf("snapshot_id mismatch (expected %s, live %s); refresh and re-verify before approving",
			shortHash(expectedSnapshotID), shortHash(snap.SnapshotID))
	}
	if latest.ContractHash != goal.ContractHash || latest.SnapshotID != snap.SnapshotID {
		return ApproveObligationResult{}, nil, fmt.Errorf("latest verification run for goal %s does not match current contract/snapshot; re-run verification first", goal.GoalID)
	}

	now := time.Now().UTC()
	defects, err := ListDefects(ctx, st, goal.GoalID)
	if err != nil {
		return ApproveObligationResult{}, nil, fmt.Errorf("list defects for goal %s: %w", goal.GoalID, err)
	}
	acceptances, err := ListRiskAcceptances(ctx, st, goal.GoalID)
	if err != nil {
		return ApproveObligationResult{}, nil, fmt.Errorf("list risk acceptances for goal %s: %w", goal.GoalID, err)
	}
	validAcc := make(map[string]bool)
	for _, a := range acceptances {
		if a.ExpiresAt.After(now) {
			validAcc[a.TargetID] = true
		}
	}
	openDefectCount := 0
	for _, d := range defects {
		if d.Status == DefectAcceptedRisk {
			if !validAcc[d.DefectID] {
				openDefectCount++
			}
		} else if isOpenMaterialDefect(d) {
			openDefectCount++
		}
	}

	awaiting, awaitingIDs := ComputeAwaitingApproval(*goal, latest.Outcomes, openDefectCount, snap.Clean)
	if !awaiting || len(awaitingIDs) == 0 {
		return ApproveObligationResult{}, nil, fmt.Errorf("goal %s has no obligations awaiting approval (verdict=%s, open_defects=%d, clean=%t)",
			goal.GoalID, latest.QAVerdict, openDefectCount, snap.Clean)
	}

	obByID := make(map[string]Obligation, len(goal.Obligations))
	for _, ob := range goal.Obligations {
		obByID[ob.ID] = ob
	}

	// Preflight all obligations before writing any approval row.
	if summary == "" {
		summary = fmt.Sprintf("batch approved by %s", approvedBy)
	}
	evList := make([]ExternalEvidence, 0, len(awaitingIDs))
	for _, obID := range awaitingIDs {
		targetOb, ok := obByID[obID]
		if !ok {
			return ApproveObligationResult{}, nil, fmt.Errorf("obligation %q not found in goal %s", obID, goal.GoalID)
		}
		if (goal.Assurance == AssuranceRelease || targetOb.RequireCleanWT) && !snap.Clean {
			return ApproveObligationResult{}, nil, fmt.Errorf("clean committed worktree required for obligation %s (%d dirty file(s))",
				targetOb.ID, len(snap.DirtyFiles))
		}
		if len(targetOb.RequiredArtifacts) > 0 && !artifactsSatisfied(targetOb.RequiredArtifacts, nil, snap.WorktreePath) {
			return ApproveObligationResult{}, nil, fmt.Errorf("required artifacts for obligation %s are missing or empty", targetOb.ID)
		}
		ind := IndIndependentProduce
		if IndependenceRank(targetOb.MinIndependence) > IndependenceRank(ind) {
			ind = targetOb.MinIndependence
		}
		ev := ExternalEvidence{
			EvidenceID:       randomID("ev"),
			GoalID:           goal.GoalID,
			ObligationID:     targetOb.ID,
			SnapshotID:       snap.SnapshotID,
			ProducerKind:     ProducerHuman,
			ProducerIdentity: approvedBy,
			Independence:     ind,
			ExecKind:         targetOb.ExecKind,
			ExecIdentity:     "operator-approval/" + targetOb.ID,
			ExitStatus:       ExitPassed,
			Verdict:          VerdictPass,
			Summary:          summary,
			ObservedAt:       now,
		}
		ev.ContentHash = sha256HexStr(ev.GoalID + "|" + ev.ObligationID + "|" + ev.SnapshotID + "|" + ev.Summary)
		evList = append(evList, ev)
	}

	err = st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		var curState, curHash string
		if qErr := conn.QueryRowContext(ctx,
			`SELECT state, contract_hash FROM session_goals WHERE goal_id = ?`,
			goal.GoalID,
		).Scan(&curState, &curHash); qErr != nil {
			return qErr
		}
		if curState != GoalStateLocked || curHash != goal.ContractHash {
			return fmt.Errorf("goal %s changed concurrently (state=%s, contract_hash=%s)",
				goal.GoalID, curState, shortHash(curHash))
		}
		for _, ev := range evList {
			artsJSON, _ := json.Marshal(ev.Artifacts)
			if _, iErr := conn.ExecContext(ctx, `
				INSERT INTO goal_external_evidence (
					evidence_id, goal_id, obligation_id, snapshot_id, producer_kind, producer_identity,
					independence, exec_kind, exec_identity, exit_status, verdict, summary, artifacts_json,
					content_hash, observed_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				ev.EvidenceID, ev.GoalID, ev.ObligationID, ev.SnapshotID, ev.ProducerKind, ev.ProducerIdentity,
				ev.Independence, ev.ExecKind, ev.ExecIdentity, ev.ExitStatus, ev.Verdict, ev.Summary,
				string(artsJSON), ev.ContentHash, fmtTS(ev.ObservedAt),
			); iErr != nil {
				return fmt.Errorf("insert batch approval evidence for %s: %w", ev.ObligationID, iErr)
			}
		}
		return nil
	})
	if err != nil {
		return ApproveObligationResult{}, nil, err
	}

	run, err := ReevaluateFromLatestRun(ctx, st, goal.GoalID, snap.WorktreePath)
	if err != nil {
		return ApproveObligationResult{}, nil, err
	}
	return ApproveObligationResult{Evidence: evList[len(evList)-1], Run: run}, awaitingIDs, nil
}

// EvaluateDeliveryGate checks whether sessionID (or a locked goal on the same repo+branch) may deliver.
// Strictly fail-closed; delegates to EvaluateDeliveryGateWithOptions with AllowCrossSession=true.
func EvaluateDeliveryGate(ctx context.Context, st *store.Store, sessionID, worktreePath string) (DeliveryGateResult, error) {
	return EvaluateDeliveryGateWithOptions(ctx, st, DeliveryGateOptions{
		SessionID:         sessionID,
		WorktreePath:      worktreePath,
		AllowCrossSession: true,
	})
}

// EvaluateDeliveryGateWithOptions enforces Traceknot delivery invariants with explicit control over
// cross-session lookup, source branch binding, and expected commit SHA verification.
func EvaluateDeliveryGateWithOptions(ctx context.Context, st *store.Store, opts DeliveryGateOptions) (DeliveryGateResult, error) {
	if st == nil || st.DB() == nil {
		return DeliveryGateResult{Allowed: true}, nil
	}

	var candidates []*GoalContract
	seen := make(map[string]struct{})
	addCandidate := func(g *GoalContract) {
		if g == nil || g.State != GoalStateLocked {
			return
		}
		if _, dup := seen[g.GoalID]; dup {
			return
		}
		seen[g.GoalID] = struct{}{}
		candidates = append(candidates, g)
	}

	if strings.TrimSpace(opts.SessionID) != "" {
		g, err := GetActiveGoalForSession(ctx, st, opts.SessionID)
		if err != nil && !errors.Is(err, store.ErrNotFound) && !errors.Is(err, ErrNoLockedGoal) {
			return DeliveryGateResult{}, err
		}
		addCandidate(g)
	}

	// Compute live snapshot of opts.WorktreePath once if available.
	var liveSnap *SnapshotState
	if wt := strings.TrimSpace(opts.WorktreePath); wt != "" {
		if snap, sErr := ComputeSnapshot(ctx, wt); sErr == nil {
			liveSnap = &snap
		}
	}

	// Cross-session protection MUST ONLY run when opts.AllowCrossSession is true (delivery mutations in PreToolUse),
	// NEVER for HandleStop or HandlePreInvocation. Checks ALL locked goals on (repo_root, branch).
	if opts.AllowCrossSession {
		repoRoot := ""
		if liveSnap != nil && liveSnap.RepoRoot != "" {
			repoRoot = liveSnap.RepoRoot
		} else if len(candidates) > 0 && candidates[0].RepoRoot != "" {
			repoRoot = candidates[0].RepoRoot
		}
		targetBranch := strings.TrimPrefix(strings.TrimSpace(opts.SourceBranch), "refs/heads/")
		if targetBranch == "" && liveSnap != nil {
			targetBranch = liveSnap.Branch
		}
		if repoRoot != "" {
			repoGoals, err := listActiveGoalsForRepoBranch(ctx, st, repoRoot, targetBranch, opts.SessionID)
			if err != nil {
				return DeliveryGateResult{}, err
			}
			for i := range repoGoals {
				g := repoGoals[i]
				addCandidate(&g)
			}
		}
	}

	if len(candidates) == 0 {
		res := DeliveryGateResult{Allowed: true}
		sid := strings.TrimSpace(opts.SessionID)
		if sid != "" && !strings.Contains(opts.WorktreePath, "$") {
			snap := liveSnap
			srcBranch := strings.TrimPrefix(strings.TrimSpace(opts.SourceBranch), "refs/heads/")
			if srcBranch != "" {
				repoRoot := ""
				if snap != nil {
					repoRoot = snap.RepoRoot
				} else if sess, sErr := st.GetSession(sid); sErr == nil {
					repoRoot = sess.RepoRoot
				}
				if repoRoot != "" {
					if bwt, bErr := resolveWorktreeForBranch(ctx, repoRoot, srcBranch); bErr == nil && bwt != "" {
						if bSnap, sErr := ComputeSnapshot(ctx, bwt); sErr == nil {
							snap = &bSnap
						}
					}
				}
			} else if snap == nil && strings.TrimSpace(opts.WorktreePath) == "" {
				if sess, sErr := st.GetSession(sid); sErr == nil {
					wt := strings.TrimSpace(sess.WorktreePath)
					if wt == "" {
						wt = strings.TrimSpace(sess.RepoRoot)
					}
					if wt != "" {
						if sSnap, sErr := ComputeSnapshot(ctx, wt); sErr == nil {
							snap = &sSnap
						}
					}
				}
			}
			if snap != nil {
				expSHA := strings.TrimSpace(opts.ExpectedSHA)
				shaOK := expSHA == "" || expSHA == snap.HeadSHA
				branchOK := srcBranch == "" || srcBranch == snap.Branch
				if shaOK && branchOK {
					if verifiedGoalID, ok := HasVerifiedSupersededGoalForSnapshot(
						ctx, st, sid, snap.RepoRoot, snap.Branch, snap.HeadSHA, snap.SnapshotID,
					); ok {
						res.AlreadyVerified = true
						res.VerifiedGoalID = verifiedGoalID
						res.SnapshotMatched = true
						res.ContractMatched = true
						res.CurrentHeadSHA = snap.HeadSHA
						res.VerifiedHeadSHA = snap.HeadSHA
						res.WorktreeClean = snap.Clean
						res.Reason = fmt.Sprintf("snapshot %s already verified by superseded goal %s", shortHash(snap.SnapshotID), verifiedGoalID)
					}
				}
			}
		}
		return res, nil
	}

	var firstAllowed *DeliveryGateResult
	for _, goal := range candidates {
		res, err := evaluateSingleGoalDeliveryGate(ctx, st, goal, liveSnap, opts)
		if err != nil {
			return res, err
		}
		if !res.Allowed {
			return res, nil
		}
		if firstAllowed == nil {
			r := res
			firstAllowed = &r
		}
	}
	if firstAllowed != nil {
		return *firstAllowed, nil
	}
	return DeliveryGateResult{Allowed: true}, nil
}

func evaluateSingleGoalDeliveryGate(
	ctx context.Context,
	st *store.Store,
	goal *GoalContract,
	liveSnap *SnapshotState,
	opts DeliveryGateOptions,
) (DeliveryGateResult, error) {
	res := DeliveryGateResult{
		HasLockedGoal: true,
		Allowed:       false,
		GoalID:        goal.GoalID,
		Assurance:     goal.Assurance,
		QAVerdict:     goal.LastVerdict,
		Goal:          goal,
	}

	// Recompute canonical hash to detect any DB/contract tampering.
	recomputed := ComputeContractHash(goal.Assurance, goal.Basis, goal.Obligations)
	if recomputed != goal.ContractHash {
		res.Reason = fmt.Sprintf("goal %s contract hash mismatch (tampered)", goal.GoalID)
		return res, nil
	}

	// Check current open defects directly; fail closed on DB errors.
	now := time.Now().UTC()
	defects, dErr := ListDefects(ctx, st, goal.GoalID)
	if dErr != nil {
		res.Reason = fmt.Sprintf("cannot list defects for locked goal %s (fail-closed): %v", goal.GoalID, dErr)
		return res, fmt.Errorf("list defects for goal %s: %w", goal.GoalID, dErr)
	}
	acceptances, aErr := ListRiskAcceptances(ctx, st, goal.GoalID)
	if aErr != nil {
		res.Reason = fmt.Sprintf("cannot list risk acceptances for locked goal %s (fail-closed): %v", goal.GoalID, aErr)
		return res, fmt.Errorf("list risk acceptances for goal %s: %w", goal.GoalID, aErr)
	}
	validAcc := make(map[string]bool)
	for _, a := range acceptances {
		if a.ExpiresAt.After(now) {
			validAcc[a.TargetID] = true
		}
	}
	for _, d := range defects {
		if d.Status == DefectAcceptedRisk {
			if !validAcc[d.DefectID] {
				res.OpenDefectIDs = append(res.OpenDefectIDs, d.DefectID)
			}
		} else if isOpenMaterialDefect(d) {
			res.OpenDefectIDs = append(res.OpenDefectIDs, d.DefectID)
		}
	}

	latest, lErr := GetLatestVerification(ctx, st, goal.GoalID)
	if lErr != nil && !errors.Is(lErr, store.ErrNotFound) {
		res.Reason = fmt.Sprintf("cannot load latest verification for locked goal %s (fail-closed): %v", goal.GoalID, lErr)
		return res, fmt.Errorf("load latest verification for goal %s: %w", goal.GoalID, lErr)
	}
	if errors.Is(lErr, store.ErrNotFound) {
		latest = nil
	}

	expectedSHA := strings.TrimSpace(opts.ExpectedSHA)
	srcBranch := strings.TrimPrefix(strings.TrimSpace(opts.SourceBranch), "refs/heads/")

	// Case A: Explicit SourceBranch (e.g. gitlab_create_merge_request) -> bind strictly to the worktree or ref of srcBranch.
	if strings.TrimSpace(opts.SourceBranch) != "" {
		if srcBranch == "" || strings.HasPrefix(srcBranch, "-") {
			res.Reason = fmt.Sprintf("invalid source_branch %q for locked goal %s (fail-closed)", opts.SourceBranch, goal.GoalID)
			return res, nil
		}
		if strings.TrimSpace(goal.Branch) != "" && srcBranch != strings.TrimSpace(goal.Branch) {
			res.Reason = fmt.Sprintf("source_branch %q does not match locked goal %s branch %q", srcBranch, goal.GoalID, goal.Branch)
			return res, nil
		}
		repoRoot := strings.TrimSpace(goal.RepoRoot)
		if repoRoot == "" && liveSnap != nil {
			repoRoot = liveSnap.RepoRoot
		}
		if repoRoot == "" {
			res.Reason = fmt.Sprintf("cannot resolve repository for source_branch %q on locked goal %s (fail-closed)", srcBranch, goal.GoalID)
			return res, nil
		}
		branchWT, wtErr := resolveWorktreeForBranch(ctx, repoRoot, srcBranch)
		if wtErr != nil {
			res.Reason = fmt.Sprintf("cannot inspect worktrees for source_branch %q on locked goal %s (fail-closed): %v", srcBranch, goal.GoalID, wtErr)
			return res, nil
		}
		if branchWT != "" {
			snap, sErr := ComputeSnapshot(ctx, branchWT)
			if sErr != nil {
				res.Reason = fmt.Sprintf("cannot compute snapshot for source_branch %q worktree %q (fail-closed): %v", srcBranch, branchWT, sErr)
				return res, nil
			}
			if goal.RepoRoot != "" && canonicalRepoPath(snap.RepoRoot) != canonicalRepoPath(goal.RepoRoot) {
				res.Reason = fmt.Sprintf("source_branch %q worktree repo %q does not match goal repo %q", srcBranch, snap.RepoRoot, goal.RepoRoot)
				return res, nil
			}
			if snap.Branch != srcBranch {
				res.Reason = fmt.Sprintf("worktree %q branch %q does not match source_branch %q", branchWT, snap.Branch, srcBranch)
				return res, nil
			}
			return finalizeDeliveryGateChecks(goal, latest, &snap, "", expectedSHA, res), nil
		}

		// No worktree currently checked out on srcBranch: resolve refs/heads/<srcBranch> strictly.
		branchSHA, shaErr := resolveBranchHeadSHA(ctx, repoRoot, srcBranch)
		if shaErr != nil || branchSHA == "" {
			res.Reason = fmt.Sprintf("cannot resolve local branch refs/heads/%s for locked goal %s (fail-closed)", srcBranch, goal.GoalID)
			return res, nil
		}
		return finalizeDeliveryGateChecks(goal, latest, nil, branchSHA, expectedSHA, res), nil
	}

	// Case B: Resolve target snapshot without explicit SourceBranch.
	targetSnap := liveSnap
	explicitWT := strings.TrimSpace(opts.WorktreePath)

	// Fail closed immediately on unresolved shell variables (e.g. "$WT") or non-existent explicit worktree path.
	if explicitWT != "" {
		if strings.Contains(explicitWT, "$") {
			res.Reason = fmt.Sprintf("unresolved worktree path %q for locked goal %s (fail-closed)", explicitWT, goal.GoalID)
			return res, nil
		}
		if _, statErr := os.Stat(explicitWT); statErr != nil {
			res.Reason = fmt.Sprintf("worktree path %q is not accessible for locked goal %s (fail-closed)", explicitWT, goal.GoalID)
			return res, nil
		}
	}

	// Helper to find the bound worktree in goal.RepoRoot (optionally requiring a linked worktree != repo_root).
	findBoundWorktreeSnap := func(requireLinked bool) *SnapshotState {
		var dirs []string
		if latest != nil && strings.TrimSpace(latest.VerifiedWorktreePath) != "" {
			dirs = append(dirs, latest.VerifiedWorktreePath)
		}
		if strings.TrimSpace(goal.WorktreePath) != "" {
			dirs = append(dirs, goal.WorktreePath)
		}
		if sess, sErr := st.GetSession(goal.SessionID); sErr == nil && strings.TrimSpace(sess.WorktreePath) != "" {
			dirs = append(dirs, sess.WorktreePath)
		}
		if !requireLinked && strings.TrimSpace(goal.RepoRoot) != "" {
			dirs = append(dirs, goal.RepoRoot)
		}
		var firstInRepo *SnapshotState
		goalRepoCanon := canonicalRepoPath(goal.RepoRoot)
		for _, dir := range dirs {
			dirCanon := canonicalRepoPath(dir)
			if requireLinked && goalRepoCanon != "" && dirCanon == goalRepoCanon {
				continue
			}
			snap, sErr := ComputeSnapshot(ctx, dir)
			if sErr != nil {
				continue
			}
			if goalRepoCanon != "" && canonicalRepoPath(snap.RepoRoot) != goalRepoCanon {
				continue
			}
			if strings.TrimSpace(goal.Branch) == "" || snap.Branch == strings.TrimSpace(goal.Branch) {
				s := snap
				return &s
			}
			if firstInRepo == nil {
				s := snap
				firstInRepo = &s
			}
		}
		return firstInRepo
	}

	if explicitWT == "" {
		targetSnap = findBoundWorktreeSnap(false)
	} else if targetSnap == nil || (goal.RepoRoot != "" && canonicalRepoPath(targetSnap.RepoRoot) != canonicalRepoPath(goal.RepoRoot)) {
		// Directory exists (e.g. non-git cwd or another repo); resolve goal's bound worktree in goal.RepoRoot.
		targetSnap = findBoundWorktreeSnap(false)
	} else if goal.RepoRoot != "" && canonicalRepoPath(targetSnap.WorktreePath) == canonicalRepoPath(goal.RepoRoot) {
		// If the IDE passed the main repo root while the locked goal is bound to a linked worktree,
		// inspect that linked worktree for: non-delivery PreInvocation/Stop, ExpectedSHA-bound merges,
		// OR the same session delivering its own locked goal (preserving cross-session protection).
		sameSession := strings.TrimSpace(opts.SessionID) != "" && strings.TrimSpace(opts.SessionID) == strings.TrimSpace(goal.SessionID)
		if !opts.AllowCrossSession || expectedSHA != "" || sameSession {
			if bound := findBoundWorktreeSnap(true); bound != nil {
				targetSnap = bound
			}
		}
	}

	if targetSnap == nil {
		res.Reason = fmt.Sprintf("cannot compute live git snapshot for locked goal %s (fail-closed); run inside the goal repository worktree", goal.GoalID)
		return res, nil
	}

	return finalizeDeliveryGateChecks(goal, latest, targetSnap, "", expectedSHA, res), nil
}

func finalizeDeliveryGateChecks(
	goal *GoalContract,
	latest *VerificationRun,
	targetSnap *SnapshotState,
	branchOnlySHA string,
	expectedSHA string,
	res DeliveryGateResult,
) DeliveryGateResult {
	if targetSnap != nil {
		res.CurrentHeadSHA = targetSnap.HeadSHA
		res.WorktreeClean = targetSnap.Clean
	} else if branchOnlySHA != "" {
		res.CurrentHeadSHA = branchOnlySHA
	}

	for _, ob := range goal.Obligations {
		if ob.Mandatory {
			res.MandatoryCount++
		}
	}

	if latest == nil {
		for _, ob := range goal.Obligations {
			if ob.Mandatory {
				res.UnmetIDs = append(res.UnmetIDs, ob.ID)
			}
		}
		res.QAVerdict = VerdictIncomplete
		res.Reason = fmt.Sprintf("goal %s has not been verified yet (%d mandatory obligation(s) pending); run coord_goal_verify",
			goal.GoalID, len(res.UnmetIDs))
		return res
	}

	res.LatestRun = latest
	res.QAVerdict = latest.QAVerdict
	res.VerifiedHeadSHA = latest.HeadSHA
	res.ContractMatched = latest.ContractHash == goal.ContractHash

	for _, oc := range latest.Outcomes {
		if oc.Mandatory {
			if oc.Outcome == VerdictPass {
				res.PassedCount++
			} else {
				res.UnmetIDs = append(res.UnmetIDs, oc.ObligationID)
				res.UnmetOutcomes = append(res.UnmetOutcomes, oc)
			}
		}
	}

	if targetSnap != nil {
		res.SnapshotMatched = latest.SnapshotID == targetSnap.SnapshotID && latest.HeadSHA == targetSnap.HeadSHA
	} else if branchOnlySHA != "" {
		res.SnapshotMatched = branchOnlySHA == latest.HeadSHA && latest.WorktreeClean
		res.WorktreeClean = latest.WorktreeClean
	}

	if !res.ContractMatched {
		res.Reason = fmt.Sprintf("goal %s contract changed since last verification (%s); re-run coord_goal_verify", goal.GoalID, latest.RunID)
		return res
	}
	if len(res.OpenDefectIDs) > 0 {
		res.QAVerdict = VerdictFail
		res.Reason = fmt.Sprintf("goal %s has %d open material defect(s): %s", goal.GoalID, len(res.OpenDefectIDs), strings.Join(res.OpenDefectIDs, ", "))
		return res
	}
	if expectedSHA != "" && expectedSHA != strings.TrimSpace(latest.HeadSHA) {
		res.SnapshotMatched = false
		res.Reason = fmt.Sprintf("expected_sha %s does not match verified HEAD %s for goal %s",
			shortHash(expectedSHA), shortHash(latest.HeadSHA), goal.GoalID)
		return res
	}
	if targetSnap != nil && strings.TrimSpace(goal.Branch) != "" && targetSnap.Branch != "" && targetSnap.Branch != strings.TrimSpace(goal.Branch) {
		res.SnapshotMatched = false
		res.Reason = fmt.Sprintf("worktree branch %q does not match locked goal %s branch %q", targetSnap.Branch, goal.GoalID, goal.Branch)
		return res
	}
	if !res.SnapshotMatched {
		if branchOnlySHA != "" {
			if branchOnlySHA != latest.HeadSHA {
				res.Reason = fmt.Sprintf("branch HEAD %s does not match verified HEAD %s for goal %s; re-run coord_goal_verify",
					shortHash(branchOnlySHA), shortHash(latest.HeadSHA), goal.GoalID)
			} else {
				res.Reason = fmt.Sprintf("latest verification for goal %s was not on a clean committed worktree; re-run coord_goal_verify", goal.GoalID)
			}
			return res
		}
		res.Reason = fmt.Sprintf("worktree changed since last verification (verified=%s, current=%s); re-run coord_goal_verify",
			shortHash(latest.SnapshotID), shortHash(targetSnap.SnapshotID))
		return res
	}
	if goal.Assurance == AssuranceRelease && targetSnap != nil && !targetSnap.Clean {
		res.Reason = fmt.Sprintf("goal %s requires assurance=release with a clean committed worktree (%d dirty files)", goal.GoalID, len(targetSnap.DirtyFiles))
		return res
	}
	if latest.QAVerdict != VerdictPass && latest.QAVerdict != VerdictPassWithAcceptedRisk {
		if res.ContractMatched && res.SnapshotMatched {
			awaiting, awaitingIDs := ComputeAwaitingApproval(*goal, latest.Outcomes, len(res.OpenDefectIDs), res.WorktreeClean)
			res.AwaitingApproval = awaiting
			res.AwaitingApprovalIDs = awaitingIDs
		}
		if res.AwaitingApproval {
			res.Reason = fmt.Sprintf("goal %s automated checks passed (%d/%d); awaiting operator approval for: %s",
				goal.GoalID, res.PassedCount, res.MandatoryCount, strings.Join(res.AwaitingApprovalIDs, ", "))
			return res
		}
		res.Reason = fmt.Sprintf("goal %s latest verdict is %s (unmet: %s)", goal.GoalID, latest.QAVerdict, strings.Join(res.UnmetIDs, ", "))
		return res
	}

	res.Allowed = true
	res.Reason = fmt.Sprintf("goal %s verified %s on snapshot %s", goal.GoalID, latest.QAVerdict, shortHash(latest.SnapshotID))
	return res
}

const supersededAlreadyVerifiedTTL = 30 * time.Minute

// HasVerifiedSupersededGoalForSnapshot reports whether sessionID already has a recent (<=30m)
// PASS / PASS_WITH_ACCEPTED_RISK verification run on a superseded goal bound strictly to the
// exact (repoRoot, branch, headSHA, worktreeHash) with a valid, untampered contract_hash and
// zero open material defects. Fails closed on any empty input or 1-byte mismatch.
func HasVerifiedSupersededGoalForSnapshot(
	ctx context.Context,
	st *store.Store,
	sessionID, repoRoot, branch, headSHA, worktreeHash string,
) (string, bool) {
	if st == nil || st.DB() == nil {
		return "", false
	}
	sid := strings.TrimSpace(sessionID)
	canonRepo := canonicalRepoPath(repoRoot)
	br := strings.TrimPrefix(strings.TrimSpace(branch), "refs/heads/")
	sha := strings.TrimSpace(headSHA)
	snapID := strings.TrimSpace(worktreeHash)
	if sid == "" || canonRepo == "" || br == "" || sha == "" || snapID == "" {
		return "", false
	}

	now := time.Now().UTC()
	cutoff := fmtTS(now.Add(-supersededAlreadyVerifiedTTL))
	var (
		goalID       string
		assurance    string
		contractHash string
		basisJSON    string
		obsJSON      string
	)
	err := st.DB().QueryRowContext(ctx, `
		SELECT g.goal_id, g.assurance, g.contract_hash, g.basis_json, g.obligations_json
		FROM session_goals g
		INNER JOIN goal_verifications v ON v.run_id = g.last_run_id AND v.goal_id = g.goal_id
		WHERE g.session_id = ?
		  AND g.state = ?
		  AND g.repo_root = ?
		  AND g.branch = ?
		  AND g.last_verdict IN (?, ?)
		  AND v.session_id = ?
		  AND v.contract_hash = g.contract_hash
		  AND v.head_sha = ?
		  AND v.snapshot_id = ?
		  AND (v.verified_branch = '' OR v.verified_branch = ?)
		  AND v.qa_verdict IN (?, ?)
		  AND v.created_at >= ?
		ORDER BY v.created_at DESC
		LIMIT 1`,
		sid, GoalStateSuperseded, canonRepo, br,
		VerdictPass, VerdictPassWithAcceptedRisk,
		sid, sha, snapID, br,
		VerdictPass, VerdictPassWithAcceptedRisk,
		cutoff,
	).Scan(&goalID, &assurance, &contractHash, &basisJSON, &obsJSON)
	if err != nil || goalID == "" {
		return "", false
	}

	var basis []BasisItem
	var obs []Obligation
	if err := json.Unmarshal([]byte(basisJSON), &basis); err != nil {
		return "", false
	}
	if err := json.Unmarshal([]byte(obsJSON), &obs); err != nil {
		return "", false
	}
	if ComputeContractHash(assurance, basis, obs) != contractHash {
		return "", false
	}

	defects, dErr := ListDefects(ctx, st, goalID)
	if dErr != nil {
		return "", false
	}
	acceptances, aErr := ListRiskAcceptances(ctx, st, goalID)
	if aErr != nil {
		return "", false
	}
	validAcc := make(map[string]bool)
	for _, a := range acceptances {
		if a.ExpiresAt.After(now) {
			validAcc[a.TargetID] = true
		}
	}
	for _, d := range defects {
		if d.Status == DefectAcceptedRisk {
			if !validAcc[d.DefectID] {
				return "", false
			}
		} else if isOpenMaterialDefect(d) {
			return "", false
		}
	}
	return goalID, true
}

func listActiveGoalsForRepoBranch(ctx context.Context, st *store.Store, repoRoot, branch, callerSessionID string) ([]GoalContract, error) {
	canon := canonicalRepoPath(repoRoot)
	rows, err := st.DB().QueryContext(ctx, `
		SELECT g.goal_id, g.session_id, g.repo_root, g.worktree_path, g.branch, g.summary, g.assurance, g.state, g.contract_hash,
		       g.basis_json, g.obligations_json, g.last_verdict, g.last_snapshot_id, g.last_head_sha,
		       g.last_run_id, g.last_verified_at, g.unlocked_by, g.unlock_reason, g.created_at, g.updated_at
		FROM session_goals g
		LEFT JOIN sessions s ON s.session_id = g.session_id
		WHERE g.state = ? AND g.repo_root = ? AND (g.branch = ? OR g.branch = '')
		  AND (COALESCE(s.parent_conversation_id, '') = '' OR g.session_id = ?)
		  AND NOT (
		      COALESCE(s.status, '') = ?
		      AND g.created_at <= s.updated_at
		      AND (g.last_verified_at = '' OR g.last_verified_at <= s.updated_at)
		      AND g.last_verdict IN (?, ?)
		      AND (
		          g.last_run_id = ''
		          OR EXISTS (
		              SELECT 1 FROM goal_verifications v
		              WHERE v.run_id = g.last_run_id
		                AND v.contract_hash = g.contract_hash
		                AND v.qa_verdict IN (?, ?)
		          )
		      )
		  )
		ORDER BY g.updated_at DESC`,
		GoalStateLocked, canon, strings.TrimSpace(branch), strings.TrimSpace(callerSessionID),
		model.StatusDone, VerdictPass, VerdictPassWithAcceptedRisk,
		VerdictPass, VerdictPassWithAcceptedRisk,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []GoalContract
	for rows.Next() {
		g, sErr := scanGoal(rows)
		if sErr != nil {
			return nil, sErr
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// GetGoalByID retrieves a GoalContract by goalID.
func GetGoalByID(ctx context.Context, st *store.Store, goalID string) (*GoalContract, error) {
	row := st.DB().QueryRowContext(ctx, `SELECT `+goalSelectCols+` FROM session_goals WHERE goal_id = ?`, strings.TrimSpace(goalID))
	g, err := scanGoal(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, store.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &g, nil
}

// GetActiveGoalForSession returns the latest locked goal for sessionID, or ErrNoLockedGoal.
func GetActiveGoalForSession(ctx context.Context, st *store.Store, sessionID string) (*GoalContract, error) {
	row := st.DB().QueryRowContext(ctx, `
		SELECT `+goalSelectCols+`
		FROM session_goals
		WHERE session_id = ? AND state = ?
		ORDER BY updated_at DESC LIMIT 1`, strings.TrimSpace(sessionID), GoalStateLocked)
	g, err := scanGoal(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNoLockedGoal
	}
	if err != nil {
		return nil, err
	}
	return &g, nil
}

// GetGoalDetail returns the full on-demand Traceknot view (contract, latest run, defects,
// external evidence, risk acceptances, and live delivery gate) for the Session Detail Drawer.
func GetGoalDetail(ctx context.Context, st *store.Store, goalID, worktreePath string) (GoalDetail, error) {
	if st == nil || st.DB() == nil {
		return GoalDetail{}, errors.New("store is required")
	}
	goal, err := GetGoalByID(ctx, st, goalID)
	if err != nil {
		return GoalDetail{}, err
	}
	latest, lErr := GetLatestVerification(ctx, st, goal.GoalID)
	if lErr != nil && !errors.Is(lErr, store.ErrNotFound) {
		return GoalDetail{}, lErr
	}
	if errors.Is(lErr, store.ErrNotFound) {
		latest = nil
	}
	defects, err := ListDefects(ctx, st, goal.GoalID)
	if err != nil {
		return GoalDetail{}, err
	}
	extEv, err := ListExternalEvidence(ctx, st, goal.GoalID)
	if err != nil {
		return GoalDetail{}, err
	}
	acceptances, err := ListRiskAcceptances(ctx, st, goal.GoalID)
	if err != nil {
		return GoalDetail{}, err
	}

	var gate DeliveryGateResult
	if goal.State != GoalStateLocked {
		gate = DeliveryGateResult{
			HasLockedGoal: false,
			Allowed:       true,
			GoalID:        goal.GoalID,
			Assurance:     goal.Assurance,
			QAVerdict:     goal.LastVerdict,
			Goal:          goal,
			LatestRun:     latest,
			Reason:        fmt.Sprintf("goal %s is %s", goal.GoalID, goal.State),
		}
	} else {
		var liveSnap *SnapshotState
		if wt := strings.TrimSpace(worktreePath); wt != "" {
			if snap, sErr := ComputeSnapshot(ctx, wt); sErr == nil {
				liveSnap = &snap
			}
		}
		gate, err = evaluateSingleGoalDeliveryGate(ctx, st, goal, liveSnap, DeliveryGateOptions{
			SessionID:         goal.SessionID,
			WorktreePath:      worktreePath,
			AllowCrossSession: false,
		})
		if err != nil {
			return GoalDetail{}, err
		}
	}

	return GoalDetail{
		Goal:             *goal,
		LatestRun:        latest,
		Defects:          defects,
		ExternalEvidence: extEv,
		RiskAcceptances:  acceptances,
		DeliveryGate:     gate,
	}, nil
}

// ListBoardGoals returns compact GoalBoardSummary rows for the Control Room UI in a single SQL query,
// reading ONLY outcomes_json from the latest verification and COUNT(*) for open defects.
func ListBoardGoals(ctx context.Context, st *store.Store, repoRoot string, limit int) ([]GoalBoardSummary, error) {
	if st == nil || st.DB() == nil {
		return nil, nil
	}
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	nowStr := fmtTS(time.Now().UTC())
	query := `
		SELECT
			g.goal_id, g.session_id, g.repo_root, g.worktree_path, g.branch, g.summary, g.assurance,
			g.state, g.contract_hash, g.obligations_json, g.last_verdict, g.last_snapshot_id,
			g.last_head_sha, g.last_verified_at, g.unlocked_by, g.unlock_reason, g.updated_at,
			COALESCE((
				SELECT gv.outcomes_json
				FROM goal_verifications gv
				WHERE gv.goal_id = g.goal_id
				ORDER BY gv.created_at DESC
				LIMIT 1
			), '') AS latest_outcomes_json,
			COALESCE((
				SELECT gv.contract_hash
				FROM goal_verifications gv
				WHERE gv.goal_id = g.goal_id
				ORDER BY gv.created_at DESC
				LIMIT 1
			), '') AS latest_contract_hash,
			COALESCE((
				SELECT gv.worktree_clean
				FROM goal_verifications gv
				WHERE gv.goal_id = g.goal_id
				ORDER BY gv.created_at DESC
				LIMIT 1
			), 0) AS latest_worktree_clean,
			(
				SELECT COUNT(*)
				FROM goal_defects gd
				WHERE gd.goal_id = g.goal_id
				  AND (
					UPPER(TRIM(gd.status)) IN ('NEW', 'TRIAGED', 'IN_PROGRESS', 'FIXED', 'REOPENED')
					OR (
						UPPER(TRIM(gd.status)) = 'ACCEPTED_RISK'
						AND NOT EXISTS (
							SELECT 1 FROM goal_risk_acceptances gra
							WHERE gra.goal_id = gd.goal_id
							  AND gra.target_id = gd.defect_id
							  AND gra.expires_at > ?
						)
					)
				  )
			) AS open_defect_count
		FROM session_goals g`
	args := []any{nowStr}
	if strings.TrimSpace(repoRoot) != "" {
		query += ` WHERE g.repo_root = ?`
		args = append(args, canonicalRepoPath(repoRoot))
	}
	query += ` ORDER BY g.updated_at DESC LIMIT ?`
	args = append(args, limit)

	rows, err := st.DB().QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	out := make([]GoalBoardSummary, 0)
	for rows.Next() {
		var (
			bs                  GoalBoardSummary
			obsJSON             string
			verStr              string
			updatedStr          string
			outcomesJSON        string
			latestContractHash  string
			latestWorktreeClean int
		)
		if err := rows.Scan(
			&bs.GoalID, &bs.SessionID, &bs.RepoRoot, &bs.WorktreePath, &bs.Branch, &bs.Summary, &bs.Assurance,
			&bs.State, &bs.ContractHash, &obsJSON, &bs.LastVerdict, &bs.LastSnapshotID,
			&bs.LastHeadSHA, &verStr, &bs.UnlockedBy, &bs.UnlockReason, &updatedStr,
			&outcomesJSON, &latestContractHash, &latestWorktreeClean, &bs.OpenDefectCount,
		); err != nil {
			return nil, err
		}
		if strings.TrimSpace(verStr) != "" {
			if t, tErr := parseTS(verStr); tErr == nil {
				bs.LastVerifiedAt = &t
			}
		}
		bs.UpdatedAt, _ = parseTS(updatedStr)

		var obligations []Obligation
		_ = json.Unmarshal([]byte(obsJSON), &obligations)
		for _, ob := range obligations {
			if ob.Mandatory {
				bs.MandatoryCount++
			}
		}

		if strings.TrimSpace(outcomesJSON) != "" {
			var outcomes []ObligationOutcome
			if err := json.Unmarshal([]byte(outcomesJSON), &outcomes); err == nil {
				bs.Obligations = outcomes
				for _, oc := range outcomes {
					if oc.Mandatory {
						if oc.Outcome == VerdictPass {
							bs.PassedCount++
						} else {
							bs.UnmetIDs = append(bs.UnmetIDs, oc.ObligationID)
						}
					}
				}
				if latestContractHash == bs.ContractHash {
					bs.AwaitingApproval, bs.AwaitingApprovalIDs = ComputeAwaitingApproval(
						GoalContract{
							GoalID:       bs.GoalID,
							State:        bs.State,
							Assurance:    bs.Assurance,
							ContractHash: bs.ContractHash,
							Obligations:  obligations,
						},
						outcomes,
						bs.OpenDefectCount,
						latestWorktreeClean != 0,
					)
				}
			}
		} else {
			for _, ob := range obligations {
				if ob.Mandatory {
					bs.UnmetIDs = append(bs.UnmetIDs, ob.ID)
				}
			}
		}
		out = append(out, bs)
	}
	return out, rows.Err()
}

// GetLatestVerification returns the most recent VerificationRun for goalID.
func GetLatestVerification(ctx context.Context, st *store.Store, goalID string) (*VerificationRun, error) {
	row := st.DB().QueryRowContext(ctx, `
		SELECT run_id, goal_id, session_id, contract_hash, snapshot_id, head_sha,
		       verified_worktree_path, verified_branch, worktree_clean,
		       assurance, qa_verdict, release_ready, observations_json, evaluations_json, outcomes_json,
		       open_defect_ids_json, accepted_risk_ids_json, rationale, created_at
		FROM goal_verifications
		WHERE goal_id = ?
		ORDER BY created_at DESC LIMIT 1`, strings.TrimSpace(goalID))

	var (
		r          VerificationRun
		cleanInt   int
		readyInt   int
		obsJSON    string
		evalJSON   string
		outJSON    string
		defJSON    string
		accJSON    string
		createdStr string
	)
	if err := row.Scan(
		&r.RunID, &r.GoalID, &r.SessionID, &r.ContractHash, &r.SnapshotID, &r.HeadSHA,
		&r.VerifiedWorktreePath, &r.VerifiedBranch, &cleanInt,
		&r.Assurance, &r.QAVerdict, &readyInt, &obsJSON, &evalJSON, &outJSON,
		&defJSON, &accJSON, &r.Rationale, &createdStr,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, store.ErrNotFound
		}
		return nil, err
	}
	r.WorktreeClean = cleanInt != 0
	r.ReleaseReady = readyInt != 0
	_ = json.Unmarshal([]byte(obsJSON), &r.Observations)
	_ = json.Unmarshal([]byte(evalJSON), &r.Evaluations)
	_ = json.Unmarshal([]byte(outJSON), &r.Outcomes)
	_ = json.Unmarshal([]byte(defJSON), &r.OpenDefectIDs)
	_ = json.Unmarshal([]byte(accJSON), &r.AcceptedRiskIDs)
	r.CreatedAt, _ = parseTS(createdStr)
	for _, oc := range r.Outcomes {
		if oc.Mandatory {
			r.Summary.Mandatory++
			switch oc.Outcome {
			case VerdictPass:
				r.Summary.Passed++
			case VerdictFail:
				r.Summary.Failed++
			case VerdictBlocked:
				r.Summary.Blocked++
			default:
				r.Summary.Incomplete++
			}
		}
	}
	return &r, nil
}

// ListExternalEvidence lists externally recorded evidence for goalID.
func ListExternalEvidence(ctx context.Context, st *store.Store, goalID string) ([]ExternalEvidence, error) {
	rows, err := st.DB().QueryContext(ctx, `
		SELECT evidence_id, goal_id, obligation_id, snapshot_id, producer_kind, producer_identity,
		       independence, exec_kind, exec_identity, exit_status, verdict, summary, artifacts_json,
		       content_hash, observed_at
		FROM goal_external_evidence WHERE goal_id = ? ORDER BY observed_at ASC`, strings.TrimSpace(goalID))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []ExternalEvidence
	for rows.Next() {
		var (
			ev       ExternalEvidence
			artsJSON string
			obsStr   string
		)
		if err := rows.Scan(
			&ev.EvidenceID, &ev.GoalID, &ev.ObligationID, &ev.SnapshotID, &ev.ProducerKind, &ev.ProducerIdentity,
			&ev.Independence, &ev.ExecKind, &ev.ExecIdentity, &ev.ExitStatus, &ev.Verdict, &ev.Summary,
			&artsJSON, &ev.ContentHash, &obsStr,
		); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(artsJSON), &ev.Artifacts)
		ev.ObservedAt, _ = parseTS(obsStr)
		out = append(out, ev)
	}
	return out, rows.Err()
}

// ListDefects lists defects recorded against goalID.
func ListDefects(ctx context.Context, st *store.Store, goalID string) ([]DefectRecord, error) {
	rows, err := st.DB().QueryContext(ctx, `
		SELECT defect_id, goal_id, snapshot_id, summary, basis_ids_json, obligation_id, evidence_id,
		       expected, actual, severity, priority, status, owner, created_at, updated_at
		FROM goal_defects WHERE goal_id = ? ORDER BY updated_at DESC`, strings.TrimSpace(goalID))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []DefectRecord
	for rows.Next() {
		var (
			d          DefectRecord
			basisJSON  string
			createdStr string
			updatedStr string
		)
		if err := rows.Scan(
			&d.DefectID, &d.GoalID, &d.SnapshotID, &d.Summary, &basisJSON, &d.ObligationID, &d.EvidenceID,
			&d.Expected, &d.Actual, &d.Severity, &d.Priority, &d.Status, &d.Owner, &createdStr, &updatedStr,
		); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(basisJSON), &d.BasisIDs)
		d.CreatedAt, _ = parseTS(createdStr)
		d.UpdatedAt, _ = parseTS(updatedStr)
		out = append(out, d)
	}
	return out, rows.Err()
}

// ListRiskAcceptances lists operator risk acceptances for goalID.
func ListRiskAcceptances(ctx context.Context, st *store.Store, goalID string) ([]RiskAcceptance, error) {
	rows, err := st.DB().QueryContext(ctx, `
		SELECT acceptance_id, goal_id, target_id, approved_by, reason, mitigation, expires_at, created_at
		FROM goal_risk_acceptances WHERE goal_id = ? ORDER BY created_at DESC`, strings.TrimSpace(goalID))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []RiskAcceptance
	for rows.Next() {
		var (
			a          RiskAcceptance
			expStr     string
			createdStr string
		)
		if err := rows.Scan(&a.AcceptanceID, &a.GoalID, &a.TargetID, &a.ApprovedBy, &a.Reason, &a.Mitigation, &expStr, &createdStr); err != nil {
			return nil, err
		}
		a.ExpiresAt, _ = parseTS(expStr)
		a.CreatedAt, _ = parseTS(createdStr)
		out = append(out, a)
	}
	return out, rows.Err()
}

func scanGoal(row interface{ Scan(...any) error }) (GoalContract, error) {
	var (
		g          GoalContract
		basisJSON  string
		obsJSON    string
		verStr     string
		createdStr string
		updatedStr string
	)
	if err := row.Scan(
		&g.GoalID, &g.SessionID, &g.RepoRoot, &g.WorktreePath, &g.Branch, &g.Summary, &g.Assurance, &g.State, &g.ContractHash,
		&basisJSON, &obsJSON, &g.LastVerdict, &g.LastSnapshotID, &g.LastHeadSHA,
		&g.LastRunID, &verStr, &g.UnlockedBy, &g.UnlockReason, &createdStr, &updatedStr,
	); err != nil {
		return GoalContract{}, err
	}
	_ = json.Unmarshal([]byte(basisJSON), &g.Basis)
	_ = json.Unmarshal([]byte(obsJSON), &g.Obligations)
	if strings.TrimSpace(verStr) != "" {
		if t, err := parseTS(verStr); err == nil {
			g.LastVerifiedAt = &t
		}
	}
	g.CreatedAt, _ = parseTS(createdStr)
	g.UpdatedAt, _ = parseTS(updatedStr)
	return g, nil
}
