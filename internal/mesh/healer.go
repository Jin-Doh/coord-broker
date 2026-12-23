package mesh

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

// Closed-loop Healer states.
const (
	HealDetected       = "DETECTED"
	HealTriaged        = "TRIAGED"
	HealClaimed        = "CLAIMED"
	HealReproducing    = "REPRODUCING"
	HealPatching       = "PATCHING"
	HealQAAuditing     = "QA_AUDITING"
	HealPolicyGate     = "POLICY_GATE"
	HealShipQueued     = "SHIP_QUEUED"
	HealCanarySoak     = "CANARY_SOAK"
	HealPromoted       = "PROMOTED"
	HealAutoRollback   = "AUTO_ROLLBACK"
	HealImmunityFeed   = "IMMUNITY_FEED"
	HealEscalatedHuman = "ESCALATED_HUMAN"

	FlapBreakerWindow   = 6 * time.Hour
	MaxDomainAttempts24 = 2
	MaxSpawnDepth       = 1
)

// Healer errors.
var (
	ErrInvalidTransition   = errors.New("invalid healing job state transition")
	ErrFlapBreakerOpen     = errors.New("6h fingerprint flap breaker open")
	ErrSpawnDepthExceeded  = errors.New("spawn_depth exceeds limit (<=1)")
	ErrDomainSafeHalt      = errors.New("domain attempts/24h exceeded or rollback occurred; SAFE_HALT latched")
)

var allowedHealTransitions = map[string]map[string]bool{
	HealDetected:       {HealTriaged: true, HealEscalatedHuman: true},
	HealTriaged:        {HealClaimed: true, HealEscalatedHuman: true},
	HealClaimed:        {HealReproducing: true, HealEscalatedHuman: true},
	HealReproducing:    {HealPatching: true, HealEscalatedHuman: true},
	HealPatching:       {HealQAAuditing: true, HealEscalatedHuman: true},
	HealQAAuditing:     {HealPolicyGate: true, HealPatching: true, HealEscalatedHuman: true},
	HealPolicyGate:     {HealShipQueued: true, HealEscalatedHuman: true},
	HealShipQueued:     {HealCanarySoak: true, HealEscalatedHuman: true},
	HealCanarySoak:     {HealPromoted: true, HealAutoRollback: true},
	HealAutoRollback:   {HealImmunityFeed: true, HealEscalatedHuman: true},
	HealImmunityFeed:   {HealEscalatedHuman: true},
	HealPromoted:       {},
	HealEscalatedHuman: {},
}

// BlindQAContext carries strictly isolated, secret-redacted evidence for independent QA auditing.
// Worker prompts, chain-of-thought, reasoning, and system instructions are NEVER included.
type BlindQAContext struct {
	JobID          string `json:"job_id"`
	IncidentID     string `json:"incident_id"`
	RepoUID        string `json:"repo_uid"`
	Service        string `json:"service"`
	HeadSHA        string `json:"head_sha"`
	DiffTreeHash   string `json:"diff_tree_hash"`
	RedactedDiff   string `json:"redacted_diff"`
	ReproducerCmd  string `json:"reproducer_cmd"`
	RedactedLogs   string `json:"redacted_logs"`
}

// BuildBlindQAContext strips any worker prompt/reasoning/metadata and redacts secrets.
func BuildBlindQAContext(job model.HealingJob, rawDiff, reproducerCmd, rawLogs string) BlindQAContext {
	return BlindQAContext{
		JobID:         job.JobID,
		IncidentID:    job.IncidentID,
		RepoUID:       job.RepoUID,
		Service:       job.Service,
		HeadSHA:       job.HeadSHA,
		DiffTreeHash:  job.DiffTreeHash,
		RedactedDiff:  string(policy.RedactForEgress([]byte(rawDiff))),
		ReproducerCmd: string(policy.RedactForEgress([]byte(reproducerCmd))),
		RedactedLogs:  string(policy.RedactForEgress([]byte(rawLogs))),
	}
}

// Healer orchestrates closed-loop healing jobs with safety breakers and policy integration.
type Healer struct {
	st          *store.Store
	pol         *policy.Engine
	budgetScope string
	now         func() time.Time
}

// NewHealer creates a Healer backed by st and pol.
func NewHealer(st *store.Store, pol *policy.Engine, budgetScope string, nowFn func() time.Time) (*Healer, error) {
	if st == nil || st.DB() == nil || pol == nil {
		return nil, errors.New("mesh healer: store and policy engine are required")
	}
	if strings.TrimSpace(budgetScope) == "" {
		budgetScope = "global"
	}
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &Healer{st: st, pol: pol, budgetScope: budgetScope, now: nowFn}, nil
}

// IntakeIncident validates kill switch, spawn_depth <= 1, 6h fingerprint flap breaker,
// domain 2 attempts/24h -> SAFE_HALT latch, and global active_healers <= 2 before creating a DETECTED job.
func (h *Healer) IntakeIncident(ctx context.Context, sig model.RemoteIncidentSignal, tier string, spawnDepth int) (model.HealingJob, error) {
	if err := h.pol.CheckAllowed(ctx, model.KillLevelFreezeAutonomy); err != nil {
		return model.HealingJob{}, err
	}
	if spawnDepth > MaxSpawnDepth {
		return model.HealingJob{}, fmt.Errorf("%w: got %d", ErrSpawnDepthExceeded, spawnDepth)
	}
	now := h.now().UTC()
	fingerprint := crypto.SHA256Hex([]byte(strings.Join([]string{
		sig.RepoUID, sig.Service, sig.ErrorClass, sig.FailingEndpoint, sig.FailingTable,
	}, "|")))

	// Pre-check 6h flap breaker and domain 24h attempt limit.
	var (
		flapCount   int
		domainCount int
	)
	flapSince := formatTime(now.Add(-FlapBreakerWindow))
	daySince := formatTime(now.Add(-24 * time.Hour))
	if err := h.st.DB().QueryRowContext(ctx,
		`SELECT COUNT(1) FROM healing_jobs WHERE fingerprint = ? AND created_at >= ?`,
		fingerprint, flapSince,
	).Scan(&flapCount); err != nil {
		return model.HealingJob{}, err
	}
	if flapCount > 0 {
		return model.HealingJob{}, fmt.Errorf("%w: fingerprint=%s", ErrFlapBreakerOpen, fingerprint[:12])
	}
	if err := h.st.DB().QueryRowContext(ctx,
		`SELECT COUNT(1) FROM healing_jobs WHERE repo_uid = ? AND service = ? AND created_at >= ?`,
		sig.RepoUID, sig.Service, daySince,
	).Scan(&domainCount); err != nil {
		return model.HealingJob{}, err
	}
	if domainCount >= MaxDomainAttempts24 {
		_, _ = h.pol.LatchSafeHalt(ctx, fmt.Sprintf("domain %s/%s exceeded %d healing attempts in 24h", sig.RepoUID, sig.Service, MaxDomainAttempts24), "healer")
		return model.HealingJob{}, fmt.Errorf("%w: repo_uid=%s service=%s attempts=%d", ErrDomainSafeHalt, sig.RepoUID, sig.Service, domainCount)
	}

	// Atomically acquire global active_healers slot (<= 2).
	if _, err := h.pol.AcquireHealerSlot(ctx, h.budgetScope); err != nil {
		return model.HealingJob{}, err
	}

	idHex, err := crypto.RandomHex(6)
	if err != nil {
		_, _ = h.pol.ReleaseHealerSlot(ctx, h.budgetScope)
		return model.HealingJob{}, err
	}
	if tier == "" {
		tier = "L1"
	}
	job := model.HealingJob{
		JobID:       "heal-" + idHex,
		IncidentID:  sig.IncidentID,
		Fingerprint: fingerprint,
		RepoUID:     sig.RepoUID,
		Service:     sig.Service,
		Tier:        tier,
		State:       HealDetected,
		SpawnDepth:  spawnDepth,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	err = withImmediateTx(ctx, h.st, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
			INSERT INTO healing_jobs (
				job_id, incident_id, fingerprint, repo_uid, service, tier, state,
				owner_node, fence_token, worker_session_id, qa_session_id,
				head_sha, diff_tree_hash, qa_verdict_json, retry_count, spawn_depth,
				created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, '', 0, '', '', '', '', '', 0, ?, ?, ?)`,
			job.JobID, job.IncidentID, job.Fingerprint, job.RepoUID, job.Service, job.Tier, job.State,
			job.SpawnDepth, formatTime(now), formatTime(now),
		)
		return err
	})
	if err != nil {
		_, _ = h.pol.ReleaseHealerSlot(ctx, h.budgetScope)
		return model.HealingJob{}, err
	}
	return job, nil
}

// Transition advances a HealingJob along the strict closed-loop state machine.
// Transitioning to AUTO_ROLLBACK immediately latches permanent SAFE_HALT in internal/policy.
// Transitioning to PROMOTED or ESCALATED_HUMAN releases the global active_healer slot.
func (h *Healer) Transition(ctx context.Context, jobID, targetState string, updateFn func(*model.HealingJob)) (model.HealingJob, error) {
	now := h.now().UTC()
	var (
		out         model.HealingJob
		releaseSlot bool
		latchHalt   bool
	)
	err := withImmediateTx(ctx, h.st, func(conn *sql.Conn) error {
		row := conn.QueryRowContext(ctx, `
			SELECT job_id, incident_id, fingerprint, repo_uid, service, tier, state,
			       owner_node, fence_token, worker_session_id, qa_session_id,
			       head_sha, diff_tree_hash, qa_verdict_json, retry_count, spawn_depth,
			       created_at, updated_at
			FROM healing_jobs WHERE job_id = ?`, jobID)
		job, err := scanHealingJob(row)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return err
		}
		nextMap := allowedHealTransitions[job.State]
		if !nextMap[targetState] {
			return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, job.State, targetState)
		}
		job.State = targetState
		job.UpdatedAt = now
		if updateFn != nil {
			updateFn(&job)
		}
		var qaStr string
		if len(job.QAVerdict) > 0 {
			qaStr = string(job.QAVerdict)
		}
		if _, err := conn.ExecContext(ctx, `
			UPDATE healing_jobs
			SET state = ?, owner_node = ?, fence_token = ?, worker_session_id = ?, qa_session_id = ?,
			    head_sha = ?, diff_tree_hash = ?, qa_verdict_json = ?, retry_count = ?, updated_at = ?
			WHERE job_id = ?`,
			job.State, job.OwnerNode, job.FenceToken, job.WorkerSessionID, job.QASessionID,
			job.HeadSHA, job.DiffTreeHash, qaStr, job.RetryCount, formatTime(now), job.JobID,
		); err != nil {
			return err
		}
		if targetState == HealAutoRollback {
			latchHalt = true
		}
		if targetState == HealPromoted || targetState == HealEscalatedHuman {
			releaseSlot = true
		}
		out = job
		return nil
	})
	if err != nil {
		return model.HealingJob{}, err
	}
	if latchHalt {
		_, _ = h.pol.LatchSafeHalt(ctx, fmt.Sprintf("healing job %s triggered AUTO_ROLLBACK on %s/%s", out.JobID, out.RepoUID, out.Service), "healer")
	}
	if releaseSlot {
		_, _ = h.pol.ReleaseHealerSlot(ctx, h.budgetScope)
	}
	return out, nil
}

// GetJob fetches a HealingJob by ID.
func (h *Healer) GetJob(ctx context.Context, jobID string) (model.HealingJob, error) {
	row := h.st.DB().QueryRowContext(ctx, `
		SELECT job_id, incident_id, fingerprint, repo_uid, service, tier, state,
		       owner_node, fence_token, worker_session_id, qa_session_id,
		       head_sha, diff_tree_hash, qa_verdict_json, retry_count, spawn_depth,
		       created_at, updated_at
		FROM healing_jobs WHERE job_id = ?`, jobID)
	job, err := scanHealingJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.HealingJob{}, store.ErrNotFound
	}
	return job, err
}

func scanHealingJob(row interface{ Scan(...any) error }) (model.HealingJob, error) {
	var (
		job                model.HealingJob
		qaStr, crStr, upStr string
	)
	if err := row.Scan(
		&job.JobID, &job.IncidentID, &job.Fingerprint, &job.RepoUID, &job.Service, &job.Tier, &job.State,
		&job.OwnerNode, &job.FenceToken, &job.WorkerSessionID, &job.QASessionID,
		&job.HeadSHA, &job.DiffTreeHash, &qaStr, &job.RetryCount, &job.SpawnDepth,
		&crStr, &upStr,
	); err != nil {
		return model.HealingJob{}, err
	}
	if qaStr != "" {
		job.QAVerdict = json.RawMessage(qaStr)
	}
	job.CreatedAt, _ = parseTime(crStr)
	job.UpdatedAt, _ = parseTime(upStr)
	return job, nil
}
