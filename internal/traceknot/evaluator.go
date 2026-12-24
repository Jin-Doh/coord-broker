package traceknot

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/audit"
)

const (
	maxOutputExcerptBytes = 4096
	defaultFreshnessTTL   = 6 * time.Hour
)

// EvaluateRunOptions configures execution and evaluation of a locked GoalContract.
type EvaluateRunOptions struct {
	RunID                           string
	ProducerKind                    string // default: deterministic-verifier
	ProducerID                      string // default: coord-broker/traceknot-go
	Independence                    string // default: separate-verification-context (command runner)
	FreshnessTTL                    time.Duration
	SkipExecution                   bool          // if true, only evaluate supplied external evidence without spawning commands
	ReuseCarriedCommandObservations bool             // if true, carry forward command observations bound to the exact same snapshot without spawning subprocesses
	CarriedObservations             []Observation    // prior observations eligible for carry-forward when ReuseCarriedCommandObservations is true
	PrevRun                         *VerificationRun // optional prior run on the same branch for diff-aware non-command carry-forward
	DiffChangedFiles                []string         // normalized changed file paths between PrevRun.HeadSHA and snap.HeadSHA
	DiffKnown                       bool             // true only when git diff succeeded (fail-closed otherwise)
}

func randomID(prefix string) string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%s-%d", prefix, time.Now().UTC().UnixNano())
	}
	return prefix + "-" + hex.EncodeToString(b[:])
}

// ExecuteAndEvaluate runs all command-backed obligations against worktreePath, evaluates all
// observations and external evidence through Traceknot's 4-layer proof-carrying pipeline,
// and computes the deterministic aggregate QA verdict.
func ExecuteAndEvaluate(
	ctx context.Context,
	goal GoalContract,
	snap SnapshotState,
	externalEvidence []ExternalEvidence,
	defects []DefectRecord,
	acceptances []RiskAcceptance,
	opts EvaluateRunOptions,
	now time.Time,
) VerificationRun {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	runID := strings.TrimSpace(opts.RunID)
	if runID == "" {
		runID = randomID("tkrun")
	}
	if opts.ProducerKind == "" {
		opts.ProducerKind = ProducerDeterministic
	}
	if opts.ProducerID == "" {
		opts.ProducerID = "coord-broker/traceknot-go"
	}
	if opts.Independence == "" {
		// Deterministic command verifier executed by coord-broker runs in a separate process context,
		// but does NOT self-claim independent-producer unless externally produced (matches Traceknot trust model).
		opts.Independence = IndSeparateContext
	}
	if opts.FreshnessTTL <= 0 {
		opts.FreshnessTTL = defaultFreshnessTTL
	}

	// Index latest external evidence per obligation for current snapshot (and fallback latest for diagnostics).
	extByOb := make(map[string]ExternalEvidence)
	for _, ev := range externalEvidence {
		prev, exists := extByOb[ev.ObligationID]
		// Prefer evidence matching the current snapshot; otherwise keep the newest observation.
		if !exists ||
			(ev.SnapshotID == snap.SnapshotID && prev.SnapshotID != snap.SnapshotID) ||
			(ev.SnapshotID == prev.SnapshotID && ev.ObservedAt.After(prev.ObservedAt)) {
			extByOb[ev.ObligationID] = ev
		}
	}

	// Index carried command observations bound to the exact same snapshot (used by ReevaluateFromLatestRun).
	carriedCmdByOb := make(map[string]Observation)
	if opts.ReuseCarriedCommandObservations {
		for _, co := range opts.CarriedObservations {
			if co.ExecKind == ExecKindCommand && co.SnapshotID != "" && co.SnapshotID == snap.SnapshotID {
				prev, exists := carriedCmdByOb[co.ObligationID]
				if !exists || co.FinishedAt.After(prev.FinishedAt) {
					carriedCmdByOb[co.ObligationID] = co
				}
			}
		}
	}

	var (
		observations []Observation
		evaluations  []EvidenceEvaluation
		outcomes     []ObligationOutcome
		summary      ObligationSummary
	)

	for _, ob := range goal.Obligations {
		if ob.Mandatory {
			summary.Mandatory++
		}

		// Determine observation source:
		// 1. If external evidence exists with higher/sufficient independence for this snapshot, evaluate it.
		// 2. If ReuseCarriedCommandObservations is set for a command obligation, carry forward the matching
		//    snapshot's command observation (still passing through evaluateObservation for freshness & artifacts).
		// 3. Otherwise, if ExecKind == command and not SkipExecution, execute the command directly.
		// 4. Otherwise, evaluate any external evidence (even if stale/missing -> REJECTED -> INCOMPLETE/BLOCKED).
		var (
			obs             *Observation
			claimedPass     bool
			claimedFail     bool
			claimedBlock    bool
			missingPrereq   bool
			carryFwdSuffix  string
		)

		ext, hasExt := extByOb[ob.ID]
		hasExtForCurSnap := hasExt && ext.SnapshotID == snap.SnapshotID
		// For command obligations, ONLY trusted external-authority producers (ci/human/external-system with
		// independent-producer or external-approval) may satisfy the obligation externally; self/harness
		// claims NEVER skip real command execution.
		extMayOverrideCmd := hasExt &&
			isTrustedExternalProducer(ext.ProducerKind) &&
			IndependenceRank(ext.Independence) >= IndependenceRank(IndIndependentProduce) &&
			IndependenceRank(ext.Independence) >= IndependenceRank(ob.MinIndependence)

		carried, hasCarried := carriedCmdByOb[ob.ID]
		useCarried := opts.ReuseCarriedCommandObservations &&
			ob.ExecKind == ExecKindCommand &&
			hasCarried &&
			!(extMayOverrideCmd && ext.SnapshotID == snap.SnapshotID)

		var scopeCarriedObs Observation
		var useScopeCarryFwd bool
		if !useCarried && !hasExtForCurSnap && ob.ExecKind != ExecKindCommand {
			scopeCarriedObs, carryFwdSuffix, useScopeCarryFwd = canCarryForwardNonCommand(ob, opts.PrevRun, snap, goal, opts.DiffChangedFiles, opts.DiffKnown)
		}

		useExt := !useCarried && !useScopeCarryFwd && hasExt && (ob.ExecKind != ExecKindCommand || opts.SkipExecution || extMayOverrideCmd)

		if useCarried {
			o := carried
			obs = &o
			claimedPass = o.ExitStatus == ExitPassed
			claimedFail = o.ExitStatus == ExitFailed
			claimedBlock = o.ExitStatus == ExitBlocked
		} else if useScopeCarryFwd {
			o := scopeCarriedObs
			obs = &o
			claimedPass = o.ExitStatus == ExitPassed
			claimedFail = o.ExitStatus == ExitFailed
			claimedBlock = o.ExitStatus == ExitBlocked
		} else if useExt {
			o := Observation{
				ObservationID:    ext.EvidenceID,
				ObligationID:     ob.ID,
				SnapshotID:       ext.SnapshotID,
				ProducerKind:     ext.ProducerKind,
				ProducerIdentity: ext.ProducerIdentity,
				Independence:     ext.Independence,
				ExecKind:         ext.ExecKind,
				ExecIdentity:     ext.ExecIdentity,
				ExitStatus:       ext.ExitStatus,
				OutputExcerpt:    truncateOutput(ext.Summary),
				Artifacts:        ext.Artifacts,
				ContentHash:      ext.ContentHash,
				StartedAt:        ext.ObservedAt,
				FinishedAt:       ext.ObservedAt,
			}
			obs = &o
			claimedPass = ext.Verdict == VerdictPass
			claimedFail = ext.Verdict == VerdictFail
			claimedBlock = ext.Verdict == VerdictBlocked
		} else if ob.ExecKind == ExecKindCommand && !opts.SkipExecution && !opts.ReuseCarriedCommandObservations {
			o := executeCommandObligation(ctx, ob, snap, opts)
			obs = &o
			claimedPass = o.ExitStatus == ExitPassed
			claimedFail = o.ExitStatus == ExitFailed
			claimedBlock = o.ExitStatus == ExitBlocked
		} else {
			missingPrereq = ob.ExecKind != ExecKindCommand && !hasExt
		}

		if obs == nil {
			outcome := VerdictIncomplete
			reason := "no observation or evidence recorded for obligation"
			if missingPrereq {
				outcome = VerdictIncomplete
				reason = fmt.Sprintf("awaiting %s evidence with minimum independence %q", ob.ExecKind, ob.MinIndependence)
			}
			outcomes = append(outcomes, ObligationOutcome{
				ObligationID: ob.ID,
				BasisIDs:     ob.BasisIDs,
				Mandatory:    ob.Mandatory,
				Outcome:      outcome,
				Summary:      reason,
				Reasons:      []string{RejectExpectedResultNotDemonstr},
			})
			if ob.Mandatory {
				summary.Incomplete++
			}
			continue
		}

		observations = append(observations, *obs)
		eval := evaluateObservation(ob, *obs, goal, snap, claimedPass, claimedFail, opts.FreshnessTTL, now)
		evaluations = append(evaluations, eval)

		obOutcome := resolveObligationOutcome(ob, *obs, eval, claimedFail, claimedBlock, goal.Assurance, snap.Clean)
		if carryFwdSuffix != "" && eval.Status == EvalAccepted && !strings.Contains(obOutcome.Summary, carryFwdSuffix) {
			obOutcome.Summary += carryFwdSuffix
		}
		outcomes = append(outcomes, obOutcome)

		if ob.Mandatory {
			switch obOutcome.Outcome {
			case VerdictPass:
				summary.Passed++
			case VerdictFail:
				summary.Failed++
			case VerdictBlocked:
				summary.Blocked++
			default:
				summary.Incomplete++
			}
		}
	}

	// Build valid unexpired risk acceptance set.
	validAcceptances := make(map[string]RiskAcceptance)
	for _, acc := range acceptances {
		if strings.TrimSpace(acc.ApprovedBy) == "" || strings.TrimSpace(acc.Reason) == "" || strings.TrimSpace(acc.Mitigation) == "" {
			continue
		}
		if acc.ExpiresAt.After(now) {
			validAcceptances[acc.TargetID] = acc
		}
	}

	var openDefectIDs []string
	var acceptedRiskIDs []string
	for _, d := range defects {
		if d.Status == DefectAcceptedRisk {
			if acc, ok := validAcceptances[d.DefectID]; ok {
				acceptedRiskIDs = append(acceptedRiskIDs, acc.AcceptanceID)
			} else {
				// Expired or missing acceptance fails closed back to open defect.
				openDefectIDs = append(openDefectIDs, d.DefectID)
			}
		} else if isOpenMaterialDefect(d) {
			openDefectIDs = append(openDefectIDs, d.DefectID)
		}
	}
	// Include non-defect risk acceptances that are still active.
	seenAcc := make(map[string]struct{}, len(acceptedRiskIDs))
	for _, id := range acceptedRiskIDs {
		seenAcc[id] = struct{}{}
	}
	for _, acc := range validAcceptances {
		if _, dup := seenAcc[acc.AcceptanceID]; !dup {
			seenAcc[acc.AcceptanceID] = struct{}{}
			acceptedRiskIDs = append(acceptedRiskIDs, acc.AcceptanceID)
		}
	}
	sort.Strings(openDefectIDs)
	sort.Strings(acceptedRiskIDs)

	// Deterministic Traceknot verdict precedence:
	// FAIL -> BLOCKED -> INCOMPLETE -> PASS_WITH_ACCEPTED_RISK -> PASS
	verdict, rationale := computeAggregateVerdict(goal, snap, summary, openDefectIDs, acceptedRiskIDs)
	releaseReady := (verdict == VerdictPass || verdict == VerdictPassWithAcceptedRisk) &&
		(goal.Assurance != AssuranceRelease || snap.Clean)

	return VerificationRun{
		RunID:                runID,
		GoalID:               goal.GoalID,
		SessionID:            goal.SessionID,
		ContractHash:         goal.ContractHash,
		SnapshotID:           snap.SnapshotID,
		HeadSHA:              snap.HeadSHA,
		VerifiedWorktreePath: canonicalRepoPath(snap.WorktreePath),
		VerifiedBranch:       snap.Branch,
		WorktreeClean:        snap.Clean,
		Assurance:            goal.Assurance,
		QAVerdict:            verdict,
		ReleaseReady:         releaseReady,
		Summary:              summary,
		Observations:         observations,
		Evaluations:          evaluations,
		Outcomes:             outcomes,
		OpenDefectIDs:        openDefectIDs,
		AcceptedRiskIDs:      acceptedRiskIDs,
		Rationale:            rationale,
		CreatedAt:            now,
	}
}

func executeCommandObligation(ctx context.Context, ob Obligation, snap SnapshotState, opts EvaluateRunOptions) Observation {
	started := time.Now().UTC()
	obsID := randomID("obs")
	execIdent := strings.TrimSpace(ob.Executable)
	if len(ob.Argv) > 0 {
		execIdent += " " + strings.Join(ob.Argv, " ")
	}

	// Re-check anti-theater invariant right before execution.
	if err := ValidateCommandNotTrivial(ob.Executable, ob.Argv); err != nil {
		finished := time.Now().UTC()
		return Observation{
			ObservationID:    obsID,
			ObligationID:     ob.ID,
			SnapshotID:       snap.SnapshotID,
			ProducerKind:     opts.ProducerKind,
			ProducerIdentity: opts.ProducerID,
			Independence:     opts.Independence,
			ExecKind:         ExecKindCommand,
			ExecIdentity:     execIdent,
			ExitStatus:       ExitBlocked,
			ExitCode:         -1,
			OutputExcerpt:    err.Error(),
			ContentHash:      sha256HexStr(err.Error()),
			StartedAt:        started,
			FinishedAt:       finished,
		}
	}

	workDir := snap.WorktreePath
	if sub := strings.TrimSpace(ob.Workdir); sub != "" {
		if filepath.IsAbs(sub) {
			workDir = sub
		} else {
			workDir = filepath.Join(snap.WorktreePath, sub)
		}
	}

	timeout := time.Duration(ob.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 120 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Execute `coord-broker audit ...` in-process for deterministic, zero-$PATH verification.
	if strings.ToLower(filepath.Base(strings.TrimSpace(ob.Executable))) == "coord-broker" &&
		len(ob.Argv) >= 1 && strings.TrimSpace(ob.Argv[0]) == "audit" {
		return executeInProcessAudit(cctx, obsID, execIdent, started, ob, workDir, snap, opts)
	}

	cmd := exec.CommandContext(cctx, ob.Executable, ob.Argv...)
	cmd.Dir = workDir
	var combined bytes.Buffer
	cmd.Stdout = &combined
	cmd.Stderr = &combined

	runErr := cmd.Run()
	finished := time.Now().UTC()
	rawOut := combined.Bytes()
	sum := sha256.Sum256(rawOut)

	exitStatus := ExitPassed
	exitCode := 0
	if runErr != nil {
		if errors.Is(cctx.Err(), context.DeadlineExceeded) {
			exitStatus = ExitTimedOut
			exitCode = 124
		} else if errors.Is(cctx.Err(), context.Canceled) {
			exitStatus = ExitCancelled
			exitCode = 130
		} else if errors.Is(runErr, exec.ErrNotFound) || os.IsNotExist(runErr) {
			exitStatus = ExitBlocked
			exitCode = 127
		} else {
			exitStatus = ExitFailed
			var ee *exec.ExitError
			if errors.As(runErr, &ee) {
				exitCode = ee.ExitCode()
			} else {
				exitCode = 1
			}
		}
	}

	var existingArtifacts []string
	for _, art := range ob.RequiredArtifacts {
		p := art
		if !filepath.IsAbs(p) {
			p = filepath.Join(snap.WorktreePath, art)
		}
		if _, statErr := os.Stat(p); statErr == nil {
			existingArtifacts = append(existingArtifacts, art)
		}
	}

	return Observation{
		ObservationID:    obsID,
		ObligationID:     ob.ID,
		SnapshotID:       snap.SnapshotID,
		ProducerKind:     opts.ProducerKind,
		ProducerIdentity: opts.ProducerID,
		Independence:     opts.Independence,
		ExecKind:         ExecKindCommand,
		ExecIdentity:     execIdent,
		ExitStatus:       exitStatus,
		ExitCode:         exitCode,
		OutputExcerpt:    truncateOutput(string(rawOut)),
		Artifacts:        existingArtifacts,
		ContentHash:      hex.EncodeToString(sum[:]),
		StartedAt:        started,
		FinishedAt:       finished,
	}
}

func blockedAuditObservation(
	obsID string,
	ob Obligation,
	snap SnapshotState,
	opts EvaluateRunOptions,
	execIdent string,
	started time.Time,
	exitCode int,
	msg string,
) Observation {
	return Observation{
		ObservationID:    obsID,
		ObligationID:     ob.ID,
		SnapshotID:       snap.SnapshotID,
		ProducerKind:     opts.ProducerKind,
		ProducerIdentity: opts.ProducerID,
		Independence:     opts.Independence,
		ExecKind:         ExecKindCommand,
		ExecIdentity:     execIdent,
		ExitStatus:       ExitBlocked,
		ExitCode:         exitCode,
		OutputExcerpt:    truncateOutput(msg),
		ContentHash:      sha256HexStr(msg),
		StartedAt:        started,
		FinishedAt:       time.Now().UTC(),
	}
}

// confinePathToWorktree resolves targetPath (resolving symlinks and relative segments) and
// verifies it stays strictly inside worktreeRoot, failing closed on any traversal or escape.
func confinePathToWorktree(worktreeRoot, targetPath string) (string, error) {
	wtRoot := canonicalRepoPath(worktreeRoot)
	if wtRoot == "" {
		return "", errors.New("worktree root is empty")
	}
	cand := strings.TrimSpace(targetPath)
	if cand == "" {
		return "", errors.New("target path is empty")
	}
	if !filepath.IsAbs(cand) {
		cand = filepath.Join(wtRoot, cand)
	}
	absCand, err := filepath.Abs(cand)
	if err != nil {
		return "", fmt.Errorf("resolve path %q: %w", targetPath, err)
	}
	realCand, err := filepath.EvalSymlinks(absCand)
	if err != nil {
		return "", fmt.Errorf("path %q is not accessible within worktree: %w", targetPath, err)
	}
	realCand = filepath.Clean(realCand)
	rel, err := filepath.Rel(wtRoot, realCand)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("path %q escapes worktree root %q", targetPath, wtRoot)
	}
	return realCand, nil
}

func executeInProcessAudit(
	ctx context.Context,
	obsID string,
	execIdent string,
	started time.Time,
	ob Obligation,
	workDir string,
	snap SnapshotState,
	opts EvaluateRunOptions,
) Observation {
	fs := flag.NewFlagSet("audit", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	cwdFlag := fs.String("cwd", "", "")
	baseFlag := fs.String("base", "", "")
	stagedFlag := fs.Bool("staged", false, "")
	allFlag := fs.Bool("all", false, "")
	includeGenFlag := fs.Bool("include-generated", false, "")
	configFlag := fs.String("config", "", "")
	_ = fs.Bool("json", false, "")

	if err := fs.Parse(ob.Argv[1:]); err != nil {
		return blockedAuditObservation(obsID, ob, snap, opts, execIdent, started, 2,
			fmt.Sprintf("parse coord-broker audit flags: %v", err))
	}
	if fs.NArg() > 0 {
		return blockedAuditObservation(obsID, ob, snap, opts, execIdent, started, 2,
			fmt.Sprintf("unexpected positional arguments in coord-broker audit: %v", fs.Args()))
	}

	baseRef := strings.TrimSpace(*baseFlag)
	if strings.HasPrefix(baseRef, "-") {
		return blockedAuditObservation(obsID, ob, snap, opts, execIdent, started, 2,
			fmt.Sprintf("invalid --base ref %q", baseRef))
	}

	// Confine obligation Workdir and --cwd strictly inside snap.WorktreePath.
	confinedWorkDir, err := confinePathToWorktree(snap.WorktreePath, workDir)
	if err != nil {
		return blockedAuditObservation(obsID, ob, snap, opts, execIdent, started, 2,
			fmt.Sprintf("audit workdir rejected: %v", err))
	}

	auditDir := confinedWorkDir
	if rawCwd := strings.TrimSpace(*cwdFlag); rawCwd != "" {
		cand := rawCwd
		if !filepath.IsAbs(cand) {
			cand = filepath.Join(confinedWorkDir, cand)
		}
		confinedCwd, cwdErr := confinePathToWorktree(snap.WorktreePath, cand)
		if cwdErr != nil {
			return blockedAuditObservation(obsID, ob, snap, opts, execIdent, started, 2,
				fmt.Sprintf("audit --cwd rejected: %v", cwdErr))
		}
		auditDir = confinedCwd
	}

	// Confine --config (when provided) strictly inside snap.WorktreePath.
	cfgPath := ""
	if rawCfg := strings.TrimSpace(*configFlag); rawCfg != "" {
		cand := rawCfg
		if !filepath.IsAbs(cand) {
			cand = filepath.Join(auditDir, cand)
		}
		confinedCfg, cfgErr := confinePathToWorktree(snap.WorktreePath, cand)
		if cfgErr != nil {
			return blockedAuditObservation(obsID, ob, snap, opts, execIdent, started, 2,
				fmt.Sprintf("audit --config rejected: %v", cfgErr))
		}
		cfgPath = confinedCfg
	}

	report, runErr := audit.Run(ctx, audit.Options{
		Workdir:          auditDir,
		BaseRef:          baseRef,
		ConfigPath:       cfgPath,
		Staged:           *stagedFlag,
		All:              *allFlag,
		IncludeGenerated: *includeGenFlag,
	})
	finished := time.Now().UTC()

	var (
		exitStatus string
		exitCode   int
		rawOut     []byte
	)
	if runErr != nil {
		rawOut = []byte(runErr.Error())
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			exitStatus = ExitTimedOut
			exitCode = 124
		} else if errors.Is(ctx.Err(), context.Canceled) {
			exitStatus = ExitCancelled
			exitCode = 130
		} else {
			exitStatus = ExitBlocked
			exitCode = 1
		}
	} else {
		b, mErr := json.Marshal(report)
		if mErr != nil {
			rawOut = []byte(fmt.Sprintf("audit passed=%t errors=%d warnings=%d", report.Passed, report.ErrorCount, report.WarningCount))
		} else {
			rawOut = b
		}
		if report.Passed {
			exitStatus = ExitPassed
			exitCode = 0
		} else {
			exitStatus = ExitFailed
			exitCode = 1
		}
	}

	var existingArtifacts []string
	for _, art := range ob.RequiredArtifacts {
		p := art
		if !filepath.IsAbs(p) {
			p = filepath.Join(snap.WorktreePath, art)
		}
		if _, statErr := os.Stat(p); statErr == nil {
			existingArtifacts = append(existingArtifacts, art)
		}
	}

	sum := sha256.Sum256(rawOut)
	return Observation{
		ObservationID:    obsID,
		ObligationID:     ob.ID,
		SnapshotID:       snap.SnapshotID,
		ProducerKind:     opts.ProducerKind,
		ProducerIdentity: opts.ProducerID,
		Independence:     opts.Independence,
		ExecKind:         ExecKindCommand,
		ExecIdentity:     execIdent,
		ExitStatus:       exitStatus,
		ExitCode:         exitCode,
		OutputExcerpt:    truncateOutput(string(rawOut)),
		Artifacts:        existingArtifacts,
		ContentHash:      hex.EncodeToString(sum[:]),
		StartedAt:        started,
		FinishedAt:       finished,
	}
}

func evaluateObservation(
	ob Obligation,
	obs Observation,
	goal GoalContract,
	snap SnapshotState,
	claimedPass bool,
	claimedFail bool,
	freshnessTTL time.Duration,
	now time.Time,
) EvidenceEvaluation {
	checks := EvaluationChecks{
		SnapshotBound:                 obs.SnapshotID != "" && obs.SnapshotID == snap.SnapshotID,
		Fresh:                         !obs.FinishedAt.IsZero() && now.Sub(obs.FinishedAt) <= freshnessTTL && !obs.FinishedAt.After(now.Add(2*time.Minute)),
		ScopeComplete:                 obs.ExecKind == ob.ExecKind || (ob.ExecKind == ExecKindExperiment && obs.ExecKind == ExecKindCommand),
		ProducerAllowed:               isAllowedProducer(obs.ProducerKind),
		IndependenceSatisfied:         IndependenceRank(obs.Independence) >= IndependenceRank(ob.MinIndependence),
		ExpectedResultDemonstrated:    claimedPass && obs.ExitStatus == ExitPassed,
		ExpectedResultViolated:        claimedFail || obs.ExitStatus == ExitFailed,
		IntegrityVerified:             len(obs.ContentHash) == 64,
		ArtifactRequirementsSatisfied: artifactsSatisfied(ob.RequiredArtifacts, obs.Artifacts, snap.WorktreePath),
	}

	// Enforce clean worktree when release assurance or obligation specifically requires it.
	if (goal.Assurance == AssuranceRelease || ob.RequireCleanWT) && !snap.Clean {
		checks.SnapshotBound = false
	}

	// Exact biconditional mapping from evidence-evaluation/v1 schema.
	var reasons []string
	if !checks.SnapshotBound {
		reasons = append(reasons, RejectSnapshotMismatch)
	}
	if !checks.Fresh {
		reasons = append(reasons, RejectStaleEvidence)
	}
	if !checks.ArtifactRequirementsSatisfied {
		reasons = append(reasons, RejectMissingArtifact)
	}
	if !checks.ScopeComplete {
		reasons = append(reasons, RejectInsufficientScope)
	}
	if !checks.ProducerAllowed {
		reasons = append(reasons, RejectUntrustedProducer)
	}
	if !checks.IndependenceSatisfied {
		reasons = append(reasons, RejectIndependenceNotMet)
	}
	if !checks.ExpectedResultDemonstrated || checks.ExpectedResultViolated {
		reasons = append(reasons, RejectExpectedResultNotDemonstr)
	}
	if !checks.IntegrityVerified {
		reasons = append(reasons, RejectIntegrityFailure)
	}

	status := EvalAccepted
	if len(reasons) > 0 {
		status = EvalRejected
	}

	return EvidenceEvaluation{
		EvaluationID:     randomID("eval"),
		ObligationID:     ob.ID,
		ObservationID:    obs.ObservationID,
		SnapshotID:       snap.SnapshotID,
		Status:           status,
		Checks:           checks,
		RejectionReasons: reasons,
		EvaluatedAt:      now,
	}
}

func resolveObligationOutcome(
	ob Obligation,
	obs Observation,
	eval EvidenceEvaluation,
	claimedFail bool,
	claimedBlock bool,
	assurance string,
	worktreeClean bool,
) ObligationOutcome {
	if eval.Status == EvalAccepted {
		return ObligationOutcome{
			ObligationID: ob.ID,
			BasisIDs:     ob.BasisIDs,
			Mandatory:    ob.Mandatory,
			Outcome:      VerdictPass,
			EvidenceID:   obs.ObservationID,
			Summary:      fmt.Sprintf("%s passed (producer=%s, independence=%s)", ob.ID, obs.ProducerKind, obs.Independence),
		}
	}

	// Precedence within one obligation: FAIL -> BLOCKED -> INCOMPLETE.
	if eval.Checks.ExpectedResultViolated || claimedFail || obs.ExitStatus == ExitFailed {
		return ObligationOutcome{
			ObligationID: ob.ID,
			BasisIDs:     ob.BasisIDs,
			Mandatory:    ob.Mandatory,
			Outcome:      VerdictFail,
			EvidenceID:   obs.ObservationID,
			Summary:      fmt.Sprintf("%s failed (exit=%d): %s", ob.ID, obs.ExitCode, firstLine(obs.OutputExcerpt)),
			Reasons:      eval.RejectionReasons,
		}
	}

	if claimedBlock || obs.ExitStatus == ExitBlocked ||
		!eval.Checks.IndependenceSatisfied ||
		!eval.Checks.ProducerAllowed ||
		((assurance == AssuranceRelease || ob.RequireCleanWT) && !worktreeClean) {
		detail := strings.Join(eval.RejectionReasons, ",")
		if (assurance == AssuranceRelease || ob.RequireCleanWT) && !worktreeClean {
			detail = "dirty worktree forbidden under release/clean-wt assurance (" + detail + ")"
		} else if !eval.Checks.IndependenceSatisfied {
			detail = fmt.Sprintf("requires independence=%s, got=%s", ob.MinIndependence, obs.Independence)
		}
		return ObligationOutcome{
			ObligationID: ob.ID,
			BasisIDs:     ob.BasisIDs,
			Mandatory:    ob.Mandatory,
			Outcome:      VerdictBlocked,
			EvidenceID:   obs.ObservationID,
			Summary:      fmt.Sprintf("%s blocked: %s", ob.ID, detail),
			Reasons:      eval.RejectionReasons,
		}
	}

	return ObligationOutcome{
		ObligationID: ob.ID,
		BasisIDs:     ob.BasisIDs,
		Mandatory:    ob.Mandatory,
		Outcome:      VerdictIncomplete,
		EvidenceID:   obs.ObservationID,
		Summary:      fmt.Sprintf("%s incomplete (%s): %s", ob.ID, obs.ExitStatus, strings.Join(eval.RejectionReasons, ",")),
		Reasons:      eval.RejectionReasons,
	}
}

func computeAggregateVerdict(
	goal GoalContract,
	snap SnapshotState,
	summary ObligationSummary,
	openDefectIDs []string,
	acceptedRiskIDs []string,
) (string, string) {
	if summary.Failed > 0 || len(openDefectIDs) > 0 {
		return VerdictFail, fmt.Sprintf("%d mandatory obligation(s) failed; %d open material defect(s)", summary.Failed, len(openDefectIDs))
	}
	if summary.Blocked > 0 {
		return VerdictBlocked, fmt.Sprintf("%d mandatory obligation(s) blocked by missing prerequisite/independence/clean-worktree", summary.Blocked)
	}
	if summary.Incomplete > 0 || summary.Mandatory == 0 || summary.Passed < summary.Mandatory {
		return VerdictIncomplete, fmt.Sprintf("%d/%d mandatory obligations passed (%d incomplete)", summary.Passed, summary.Mandatory, summary.Incomplete)
	}
	if goal.Assurance == AssuranceRelease && !snap.Clean {
		return VerdictBlocked, "release assurance requires a clean committed worktree"
	}
	if len(acceptedRiskIDs) > 0 {
		return VerdictPassWithAcceptedRisk, fmt.Sprintf("all %d mandatory obligations passed with %d accepted risk(s)", summary.Mandatory, len(acceptedRiskIDs))
	}
	return VerdictPass, fmt.Sprintf("all %d mandatory obligations passed on snapshot %s", summary.Mandatory, shortHash(snap.SnapshotID))
}

func isTrustedExternalProducer(kind string) bool {
	switch strings.TrimSpace(kind) {
	case ProducerCI, ProducerHuman, ProducerExternal:
		return true
	default:
		return false
	}
}

func isAllowedProducer(kind string) bool {
	switch strings.TrimSpace(kind) {
	case ProducerSelf, ProducerHarness, ProducerDeterministic, ProducerCI, ProducerHuman, ProducerExternal:
		return true
	default:
		return false
	}
}

// artifactsSatisfied ALWAYS verifies each required artifact actually exists on disk (never trusts
// unverified string claims in obs.Artifacts).
func artifactsSatisfied(required, _ []string, wtPath string) bool {
	if len(required) == 0 {
		return true
	}
	for _, req := range required {
		r := strings.TrimSpace(req)
		if r == "" {
			continue
		}
		p := r
		if !filepath.IsAbs(p) {
			if strings.TrimSpace(wtPath) == "" {
				return false
			}
			p = filepath.Join(wtPath, r)
		}
		fi, err := os.Stat(p)
		if err != nil {
			return false
		}
		if !fi.IsDir() && fi.Size() == 0 {
			return false
		}
	}
	return true
}

func isOpenMaterialDefect(d DefectRecord) bool {
	switch strings.ToUpper(strings.TrimSpace(d.Status)) {
	case DefectNew, DefectTriaged, DefectInProgress, DefectFixed, DefectReopened:
		return true
	default:
		return false
	}
}

func truncateOutput(s string) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxOutputExcerptBytes {
		return s
	}
	return s[len(s)-maxOutputExcerptBytes:]
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if idx := strings.IndexByte(s, '\n'); idx >= 0 {
		s = s[:idx]
	}
	if len(s) > 160 {
		return s[:160] + "..."
	}
	return s
}

func sha256HexStr(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func shortHash(h string) string {
	if len(h) > 12 {
		return h[:12]
	}
	return h
}

// ComputeAwaitingApproval reports whether a locked goal has passed all automated/non-approval
// mandatory obligations and is blocked solely on operator-approval-gated obligations.
// Strictly fail-closed: returns (false, nil) on any open defect, dirty release/clean-wt worktree,
// failed obligation, unmet command obligation, or unmet self-check/separate-verification-context
// non-approval obligation.
func ComputeAwaitingApproval(goal GoalContract, outcomes []ObligationOutcome, openDefectCount int, worktreeClean bool) (bool, []string) {
	if goal.State != GoalStateLocked || openDefectCount > 0 || len(outcomes) == 0 {
		return false, nil
	}
	if goal.Assurance == AssuranceRelease && !worktreeClean {
		return false, nil
	}

	outcomeByID := make(map[string]ObligationOutcome, len(outcomes))
	for _, oc := range outcomes {
		if oc.Mandatory && oc.Outcome == VerdictFail {
			return false, nil
		}
		outcomeByID[oc.ObligationID] = oc
	}

	var awaitingIDs []string
	for _, ob := range goal.Obligations {
		if !ob.Mandatory {
			continue
		}
		oc, hasOutcome := outcomeByID[ob.ID]
		if hasOutcome && oc.Outcome == VerdictPass {
			continue
		}
		if hasOutcome && oc.Outcome == VerdictFail {
			return false, nil
		}
		operatorGated := ob.ExecKind == ExecKindApproval ||
			(ob.ExecKind != ExecKindCommand && (ob.MinIndependence == IndIndependentProduce || ob.MinIndependence == IndExternalApproval))
		if !operatorGated || (ob.RequireCleanWT && !worktreeClean) {
			return false, nil
		}
		awaitingIDs = append(awaitingIDs, ob.ID)
	}

	if len(awaitingIDs) == 0 {
		return false, nil
	}
	return true, awaitingIDs
}

func canCarryForwardNonCommand(
	ob Obligation,
	prevRun *VerificationRun,
	snap SnapshotState,
	goal GoalContract,
	diffChangedFiles []string,
	diffKnown bool,
) (Observation, string, bool) {
	if ob.ExecKind == ExecKindCommand || !diffKnown || prevRun == nil {
		return Observation{}, "", false
	}
	if !snap.Clean || prevRun.ContractHash != goal.ContractHash {
		return Observation{}, "", false
	}
	if prevRun.HeadSHA == "" || prevRun.HeadSHA == snap.HeadSHA {
		return Observation{}, "", false
	}
	if prevRun.VerifiedBranch != "" && snap.Branch != "" && prevRun.VerifiedBranch != snap.Branch {
		return Observation{}, "", false
	}

	var prevOutcome *ObligationOutcome
	for i := range prevRun.Outcomes {
		if prevRun.Outcomes[i].ObligationID == ob.ID {
			prevOutcome = &prevRun.Outcomes[i]
			break
		}
	}
	if prevOutcome == nil || prevOutcome.Outcome != VerdictPass {
		return Observation{}, "", false
	}

	var matched *Observation
	for i := range prevRun.Observations {
		cand := &prevRun.Observations[i]
		if prevOutcome.EvidenceID != "" && cand.ObservationID == prevOutcome.EvidenceID {
			matched = cand
			break
		}
	}
	if matched == nil {
		for i := range prevRun.Observations {
			cand := &prevRun.Observations[i]
			if cand.ObligationID == ob.ID && cand.ExitStatus == ExitPassed {
				if matched == nil || cand.FinishedAt.After(matched.FinishedAt) {
					matched = cand
				}
			}
		}
	}
	if matched == nil {
		return Observation{}, "", false
	}

	carryReason := "unchanged scope"
	if len(ob.ScopePaths) > 0 {
		for _, cf := range diffChangedFiles {
			if pathOverlapsAnyScope(cf, ob.ScopePaths) {
				return Observation{}, "", false
			}
		}
	} else {
		allNonFunctional := true
		for _, cf := range diffChangedFiles {
			if !isNonFunctionalChangeFile(cf) {
				allNonFunctional = false
				break
			}
		}
		if !allNonFunctional {
			// If the human operator ALREADY explicitly approved this non-command obligation on the
			// same locked goal & branch (without ScopePaths), preserve that approval across
			// follow-up hotfix commits so operators are never forced to re-click the same 9 cards.
			// All ExecKindCommand obligations (tests/lint/audit) still re-run on every new commit.
			if matched.ProducerKind != ProducerHuman {
				return Observation{}, "", false
			}
			carryReason = "operator-approved"
		}
	}

	prevSHA8 := prevRun.HeadSHA
	if len(prevSHA8) > 8 {
		prevSHA8 = prevSHA8[:8]
	}
	suffix := fmt.Sprintf(" (carried forward: %s since %s)", carryReason, prevSHA8)

	carried := *matched
	carried.ObservationID = randomID("obs-cf")
	carried.SnapshotID = snap.SnapshotID
	carried.OutputExcerpt = appendAuditSuffix(carried.OutputExcerpt, suffix)
	if len(carried.ContentHash) != 64 {
		carried.ContentHash = sha256HexStr(carried.ObligationID + "|" + carried.SnapshotID + "|" + carried.OutputExcerpt)
	}
	return carried, suffix, true
}

func pathOverlapsAnyScope(changedFile string, scopePaths []string) bool {
	cf := normalizeScopePath(changedFile)
	for _, sp := range scopePaths {
		norm := normalizeScopePath(sp)
		if norm == "" || norm == "." {
			return true
		}
		if cf == norm || strings.HasPrefix(cf, norm+"/") {
			return true
		}
	}
	return false
}

func isNonFunctionalChangeFile(path string) bool {
	norm := strings.ToLower(normalizeScopePath(path))
	if norm == "" || norm == "." {
		return false
	}
	base := filepath.Base(norm)
	ext := filepath.Ext(norm)

	// Documentation files (text/media only — never exempt executable code placed under docs/).
	if strings.HasPrefix(base, "readme") || strings.HasPrefix(base, "changelog") || base == "license" {
		return true
	}
	switch ext {
	case ".md", ".mdx", ".txt", ".rst":
		return true
	case ".png", ".svg", ".jpg", ".jpeg", ".webp", ".gif", ".pdf":
		if strings.HasPrefix(norm, "docs/") {
			return true
		}
	}
	// Formatting / editor / git metadata config.
	switch base {
	case ".editorconfig", ".gitignore", ".gitattributes", ".prettierrc", ".prettierrc.json", ".prettierrc.yaml", ".prettierrc.yml", ".prettierignore":
		return true
	}
	// Test-only files.
	if strings.HasSuffix(base, "_test.go") ||
		strings.HasSuffix(base, ".test.ts") || strings.HasSuffix(base, ".test.tsx") ||
		strings.HasSuffix(base, ".spec.ts") || strings.HasSuffix(base, ".spec.tsx") ||
		strings.HasSuffix(base, ".test.js") || strings.HasSuffix(base, ".test.jsx") ||
		strings.HasSuffix(base, ".spec.js") || strings.HasSuffix(base, ".spec.jsx") ||
		strings.HasSuffix(base, "_test.py") || (strings.HasPrefix(base, "test_") && ext == ".py") {
		return true
	}
	return false
}

func appendAuditSuffix(excerpt, suffix string) string {
	excerpt = strings.TrimSpace(excerpt)
	if strings.Contains(excerpt, suffix) {
		return truncateOutput(excerpt)
	}
	if len(excerpt)+len(suffix) <= maxOutputExcerptBytes {
		return excerpt + suffix
	}
	keep := maxOutputExcerptBytes - len(suffix)
	if keep <= 0 {
		return suffix
	}
	return excerpt[:keep] + suffix
}
