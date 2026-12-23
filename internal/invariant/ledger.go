package invariant

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	timeLayout = "2006-01-02T15:04:05.000000000Z"

	// MaxSessionEphemeralTTL caps lifetime for session_ephemeral invariants.
	MaxSessionEphemeralTTL = 4 * time.Hour
	// MaxSessionEphemeralPerHour rate-limits session_ephemeral registrations per session.
	MaxSessionEphemeralPerHour = 3
	// MaxEphemeralGlobRadiusRatio forces shadow mode when globs match >15% of repo files.
	MaxEphemeralGlobRadiusRatio = 0.15
	// MaxEphemeralBaselineHits forces shadow mode when HEAD baseline hits exceed 5.
	MaxEphemeralBaselineHits = 5
	// FPCircuitMinSessions is the minimum distinct sessions required to trip the FP breaker.
	FPCircuitMinSessions = 2
	// FPCircuitOverrideRate is the override rate threshold (>35%) to trip warn -> quarantined.
	FPCircuitOverrideRate = 0.35
)

var (
	// ErrConstitutionalImmutable is returned when an agent attempts to override or quarantine a constitutional invariant.
	ErrConstitutionalImmutable = errors.New("constitutional invariant is immutable to agent overrides")
	// ErrQuarantineForbidden is returned when an agent attempts to quarantine a prod_immunity invariant without an operator signature.
	ErrQuarantineForbidden = errors.New("agent quarantine forbidden for prod_immunity invariant")
	// ErrOperatorSigRequired is returned when an operator_ed25519 signature is missing or invalid.
	ErrOperatorSigRequired = errors.New("valid operator_ed25519 signature required")
	// ErrRateLimitExceeded is returned when a session exceeds the ephemeral invariant creation limit.
	ErrRateLimitExceeded = errors.New("session ephemeral invariant rate limit exceeded (max 3/hour)")
	// ErrInvalidAuthority is returned for unknown authority_class values.
	ErrInvalidAuthority = errors.New("invalid authority_class")
	// ErrNonceReplayed is returned if a signed operator nonce was already consumed.
	ErrNonceReplayed = errors.New("operator request nonce already consumed")
)

// ClashError reports an O(1) disjoint-file assumption clash between require and forbid on the same subject_key.
type ClashError struct {
	RepoRoot      string
	SubjectKey    string
	ExistingInvID string
	ExistingOwner string
	ExistingPol   string
	ExistingValue string
	CandidatePol  string
	CandidateVal  string
}

func (e *ClashError) Error() string {
	return fmt.Sprintf("invariant assumption clash on %q (repo %q): existing %s (owner=%s, %s=%q) conflicts with %s=%q",
		e.SubjectKey, e.RepoRoot, e.ExistingInvID, e.ExistingOwner, e.ExistingPol, e.ExistingValue, e.CandidatePol, e.CandidateVal)
}

// SignedQuarantineRequest authorizes quarantining a prod_immunity invariant with operator_ed25519.
type SignedQuarantineRequest struct {
	InvariantID string    `json:"invariant_id"`
	Reason      string    `json:"reason"`
	IssuedAt    time.Time `json:"issued_at"`
	ExpiresAt   time.Time `json:"expires_at"`
	Nonce       string    `json:"nonce"`
	Ed25519Sig  string    `json:"ed25519_sig"`
}

type unsignedQuarantinePayload struct {
	InvariantID string    `json:"invariant_id"`
	Reason      string    `json:"reason"`
	IssuedAt    time.Time `json:"issued_at"`
	ExpiresAt   time.Time `json:"expires_at"`
	Nonce       string    `json:"nonce"`
}

// OverrideResult describes the side effects of recording a justified invariant override.
type OverrideResult struct {
	Record                     model.OverrideRecord
	InvalidatesDelegationLease bool
	CircuitBreakerTripped      bool
	NewState                   string
	OverrideRate               float64
	DistinctSessions           int
}

// LedgerOption configures a Ledger instance.
type LedgerOption func(*Ledger)

// WithOperatorPubKey sets the trusted operator_ed25519 public key.
func WithOperatorPubKey(pub ed25519.PublicKey) LedgerOption {
	return func(l *Ledger) { l.operatorPub = pub }
}

// WithClock overrides the clock for deterministic tests.
func WithClock(fn func() time.Time) LedgerOption {
	return func(l *Ledger) {
		if fn != nil {
			l.nowFn = fn
		}
	}
}

// WithEpochDir sets the directory where atomic .epoch nudge files are written.
func WithEpochDir(dir string) LedgerOption {
	return func(l *Ledger) { l.epochDir = dir }
}

// WithFileCounter injects a repo file counter for glob blast-radius checks.
func WithFileCounter(fn func(repoRoot string, targetGlobs, excludeGlobs []string) (matched, total int, err error)) LedgerOption {
	return func(l *Ledger) { l.fileCounter = fn }
}

// WithBaselineHitCounter injects a HEAD baseline hit counter for ephemeral invariants.
func WithBaselineHitCounter(fn func(inv model.InvariantRecord) (int, error)) LedgerOption {
	return func(l *Ledger) { l.baselineCounter = fn }
}

// Ledger manages SQLite-backed invariants, authority rules, clash detection, and epoch nudges.
type Ledger struct {
	st              *store.Store
	db              *sql.DB
	operatorPub     ed25519.PublicKey
	nowFn           func() time.Time
	epochDir        string
	fileCounter     func(repoRoot string, targetGlobs, excludeGlobs []string) (matched, total int, err error)
	baselineCounter func(inv model.InvariantRecord) (int, error)
}

// NewLedger constructs an invariant Ledger backed by st.
func NewLedger(st *store.Store, opts ...LedgerOption) (*Ledger, error) {
	if st == nil || st.DB() == nil {
		return nil, errors.New("store is required")
	}
	l := &Ledger{
		st:    st,
		db:    st.DB(),
		nowFn: func() time.Time { return time.Now().UTC() },
	}
	for _, opt := range opts {
		if opt != nil {
			opt(l)
		}
	}
	if l.fileCounter == nil {
		l.fileCounter = defaultFileCounter
	}
	if l.baselineCounter == nil {
		l.baselineCounter = defaultBaselineHitCounter
	}
	return l, nil
}

// Register validates, enforces authority policies, detects O(1) subject clashes,
// persists inv + its semantic subjects, and bumps the repo immunity epoch.
func (l *Ledger) Register(ctx context.Context, inv model.InvariantRecord, extraSubjects ...model.InvariantSubject) (model.InvariantRecord, error) {
	now := l.nowFn().UTC()
	inv.RepoRoot = strings.TrimSpace(inv.RepoRoot)
	if inv.RepoRoot == "" {
		return model.InvariantRecord{}, errors.New("repo_root is required")
	}
	inv.OwnerSession = strings.TrimSpace(inv.OwnerSession)
	if inv.ID == "" {
		hexID, err := crypto.RandomHex(12)
		if err != nil {
			return model.InvariantRecord{}, err
		}
		inv.ID = "inv_" + hexID
	}
	if inv.AuthorityClass == "" {
		inv.AuthorityClass = model.AuthoritySessionEphemeral
	}
	if !isValidAuthority(inv.AuthorityClass) {
		return model.InvariantRecord{}, fmt.Errorf("%w: %q", ErrInvalidAuthority, inv.AuthorityClass)
	}
	if inv.Source == "" {
		inv.Source = SourceSessionDeclared
	}
	if inv.Tier == "" {
		inv.Tier = TierT0
	}
	if inv.Severity == "" {
		inv.Severity = SeverityWarn
	}
	if inv.State == "" {
		inv.State = StateActive
	}
	if len(inv.TargetGlobs) == 0 {
		inv.TargetGlobs = []string{"**"}
	}
	if inv.ExcludeGlobs == nil {
		inv.ExcludeGlobs = []string{"**/*_test.go"}
	}
	if inv.PrefilterTokens == nil {
		inv.PrefilterTokens = []string{}
	}

	predHash, err := ComputePredicateHash(inv.Spec)
	if err != nil {
		return model.InvariantRecord{}, err
	}
	inv.PredicateHash = predHash
	if inv.Fingerprint == "" {
		inv.Fingerprint = crypto.SHA256Hex([]byte(inv.Kind + ":" + inv.PredicateHash))
	}

	if err := ValidateWitness(inv, inv.Witness); err != nil {
		return model.InvariantRecord{}, fmt.Errorf("witness validation failed: %w", err)
	}

	// Authority-specific admission controls.
	switch inv.AuthorityClass {
	case model.AuthoritySessionEphemeral:
		// Single session cannot emit block directly.
		if inv.Severity == SeverityBlock {
			inv.Severity = SeverityWarn
		}
		maxExp := now.Add(MaxSessionEphemeralTTL)
		if inv.ExpiresAt.IsZero() || inv.ExpiresAt.After(maxExp) {
			inv.ExpiresAt = maxExp
		}
		// Blast-radius / HEAD baseline guard forces shadow mode.
		if inv.State == StateActive {
			if matched, total, err := l.fileCounter(inv.RepoRoot, inv.TargetGlobs, inv.ExcludeGlobs); err == nil && total > 0 {
				if float64(matched)/float64(total) > MaxEphemeralGlobRadiusRatio {
					inv.State = StateShadow
				}
			}
			if inv.State == StateActive && inv.Kind != KindExecProbe {
				if hits, err := l.baselineCounter(inv); err == nil && hits > MaxEphemeralBaselineHits {
					inv.State = StateShadow
				}
			}
		}
	case model.AuthorityProdImmunity:
		if inv.ExpiresAt.IsZero() {
			inv.ExpiresAt = now.Add(30 * 24 * time.Hour)
		}
	case model.AuthorityConstitutional:
		if inv.ExpiresAt.IsZero() {
			inv.ExpiresAt = now.Add(10 * 365 * 24 * time.Hour)
		}
	}

	inv.CreatedAt = now
	inv.UpdatedAt = now

	subjects, err := ExtractSubjects(inv)
	if err != nil {
		return model.InvariantRecord{}, err
	}
	for _, s := range extraSubjects {
		s.InvariantID = inv.ID
		s.RepoRoot = inv.RepoRoot
		subjects = append(subjects, s)
	}
	subjects = dedupSubjects(subjects)

	targetJSON, _ := json.Marshal(inv.TargetGlobs)
	excludeJSON, _ := json.Marshal(inv.ExcludeGlobs)
	prefilterJSON, _ := json.Marshal(inv.PrefilterTokens)
	specStr := string(inv.Spec)
	witnessStr := string(inv.Witness)
	if len(inv.Witness) == 0 {
		witnessStr = "{}"
	}

	var epoch int64
	err = l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		// Atomic per-session rate limit check for session_ephemeral.
		if inv.AuthorityClass == model.AuthoritySessionEphemeral && inv.OwnerSession != "" {
			windowStart := formatTime(now.Add(-time.Hour))
			var recent int
			if err := conn.QueryRowContext(ctx, `
				SELECT COUNT(*) FROM invariants
				WHERE repo_root = ? AND owner_session = ? AND authority_class = ? AND created_at >= ?`,
				inv.RepoRoot, inv.OwnerSession, model.AuthoritySessionEphemeral, windowStart,
			).Scan(&recent); err != nil {
				return fmt.Errorf("check session ephemeral rate limit: %w", err)
			}
			if recent >= MaxSessionEphemeralPerHour {
				return ErrRateLimitExceeded
			}
		}

		// O(1) index lookup for disjoint-file assumption clashes.
		if clash, err := checkClashesLocked(ctx, conn, inv.RepoRoot, subjects, inv.ID, now); err != nil {
			return err
		} else if clash != nil {
			return clash
		}

		_, err := conn.ExecContext(ctx, `
			INSERT INTO invariants (
				id, fingerprint, repo_root, owner_session, origin_node_id, authority_class,
				source, state, tier, severity, kind, target_globs_json, exclude_globs_json,
				prefilter_tokens_json, spec_json, predicate_hash, witness_json, incident_ref,
				graduated_ref, true_hits, override_hits, expires_at, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			inv.ID, inv.Fingerprint, inv.RepoRoot, inv.OwnerSession, inv.OriginNodeID, inv.AuthorityClass,
			inv.Source, inv.State, inv.Tier, inv.Severity, inv.Kind, string(targetJSON), string(excludeJSON),
			string(prefilterJSON), specStr, inv.PredicateHash, witnessStr, inv.IncidentRef,
			inv.GraduatedRef, inv.TrueHits, inv.OverrideHits, formatTime(inv.ExpiresAt), formatTime(inv.CreatedAt), formatTime(inv.UpdatedAt),
		)
		if err != nil {
			return fmt.Errorf("insert invariant %s: %w", inv.ID, err)
		}

		for _, s := range subjects {
			if _, err := conn.ExecContext(ctx, `
				INSERT INTO invariant_subjects (invariant_id, repo_root, subject_key, polarity, value_key)
				VALUES (?, ?, ?, ?, ?)`,
				inv.ID, inv.RepoRoot, s.SubjectKey, s.Polarity, s.ValueKey,
			); err != nil {
				return fmt.Errorf("insert invariant subject %s: %w", s.SubjectKey, err)
			}
		}

		epoch, err = bumpEpochLocked(ctx, conn, inv.RepoRoot, now)
		return err
	})
	if err != nil {
		return model.InvariantRecord{}, err
	}
	_ = l.writeEpochFile(inv.RepoRoot, epoch)
	return inv, nil
}

// Get retrieves an invariant by ID.
func (l *Ledger) Get(ctx context.Context, invID string) (model.InvariantRecord, error) {
	row := l.db.QueryRowContext(ctx, `SELECT `+invariantCols+` FROM invariants WHERE id = ?`, invID)
	inv, err := scanInvariant(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.InvariantRecord{}, store.ErrNotFound
	}
	return inv, err
}

// List returns invariants for repoRoot, optionally filtered by lifecycle states.
func (l *Ledger) List(ctx context.Context, repoRoot string, states ...string) ([]model.InvariantRecord, error) {
	query := `SELECT ` + invariantCols + ` FROM invariants WHERE repo_root = ?`
	args := []any{repoRoot}
	if len(states) > 0 {
		placeholders := make([]string, len(states))
		for i, st := range states {
			placeholders[i] = "?"
			args = append(args, st)
		}
		query += ` AND state IN (` + strings.Join(placeholders, ",") + `)`
	}
	query += ` ORDER BY created_at ASC, id ASC`

	rows, err := l.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list invariants: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]model.InvariantRecord, 0)
	for rows.Next() {
		inv, err := scanInvariant(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, inv)
	}
	return out, rows.Err()
}

// CheckClashes runs an O(1) indexed lookup on invariant_subjects for opposite-polarity assumptions.
func (l *Ledger) CheckClashes(ctx context.Context, repoRoot string, subjects []model.InvariantSubject, excludeInvID string) (*ClashError, error) {
	conn, err := l.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	return checkClashesLocked(ctx, conn, repoRoot, subjects, excludeInvID, l.nowFn().UTC())
}

func checkClashesLocked(ctx context.Context, conn *sql.Conn, repoRoot string, subjects []model.InvariantSubject, excludeInvID string, now time.Time) (*ClashError, error) {
	nowStr := formatTime(now)
	for _, cand := range subjects {
		rows, err := conn.QueryContext(ctx, `
			SELECT s.invariant_id, i.owner_session, s.polarity, s.value_key
			FROM invariant_subjects s
			JOIN invariants i ON i.id = s.invariant_id
			WHERE s.repo_root = ?
			  AND s.subject_key = ?
			  AND s.invariant_id != ?
			  AND i.state IN ('shadow', 'active')
			  AND i.expires_at > ?`,
			repoRoot, cand.SubjectKey, excludeInvID, nowStr,
		)
		if err != nil {
			return nil, fmt.Errorf("clash lookup %q: %w", cand.SubjectKey, err)
		}
		for rows.Next() {
			var existID, existOwner, existPol, existVal string
			if err := rows.Scan(&existID, &existOwner, &existPol, &existVal); err != nil {
				_ = rows.Close()
				return nil, err
			}
			if existPol != cand.Polarity && (existVal == cand.ValueKey || existVal == "*" || cand.ValueKey == "*") {
				_ = rows.Close()
				return &ClashError{
					RepoRoot:      repoRoot,
					SubjectKey:    cand.SubjectKey,
					ExistingInvID: existID,
					ExistingOwner: existOwner,
					ExistingPol:   existPol,
					ExistingValue: existVal,
					CandidatePol:  cand.Polarity,
					CandidateVal:  cand.ValueKey,
				}, nil
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return nil, nil
}

// Activate re-validates witness fixtures and promotes a shadow invariant to active.
func (l *Ledger) Activate(ctx context.Context, invID string) (model.InvariantRecord, error) {
	now := l.nowFn().UTC()
	var updated model.InvariantRecord
	var epoch int64
	err := l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		inv, err := getInvariantLocked(ctx, conn, invID)
		if err != nil {
			return err
		}
		if err := ValidateWitness(inv, inv.Witness); err != nil {
			return fmt.Errorf("cannot activate invariant %s: %w", invID, err)
		}
		if _, err := conn.ExecContext(ctx,
			`UPDATE invariants SET state = ?, updated_at = ? WHERE id = ?`,
			StateActive, formatTime(now), invID,
		); err != nil {
			return err
		}
		inv.State = StateActive
		inv.UpdatedAt = now
		updated = inv
		epoch, err = bumpEpochLocked(ctx, conn, inv.RepoRoot, now)
		return err
	})
	if err != nil {
		return model.InvariantRecord{}, err
	}
	_ = l.writeEpochFile(updated.RepoRoot, epoch)
	return updated, nil
}

// RecordTrueHit increments true_hits for an invariant (used by FP rate calculation).
func (l *Ledger) RecordTrueHit(ctx context.Context, invID string) error {
	now := l.nowFn().UTC()
	_, err := l.db.ExecContext(ctx,
		`UPDATE invariants SET true_hits = true_hits + 1, updated_at = ? WHERE id = ?`,
		formatTime(now), invID,
	)
	return err
}

// OverrideInvariant applies authority-class rules for a single-session override.
//   - constitutional: ALWAYS returns ErrConstitutionalImmutable.
//   - prod_immunity: records OverrideRecord and marks InvalidatesDelegationLease = true.
//   - session_ephemeral: records OverrideRecord and evaluates FP circuit breaker (distinct>=2 && rate>0.35).
func (l *Ledger) OverrideInvariant(ctx context.Context, invID, verifiedSessionID, filePath, treeOID, reason string) (OverrideResult, error) {
	verifiedSessionID = strings.TrimSpace(verifiedSessionID)
	if verifiedSessionID == "" {
		return OverrideResult{}, errors.New("verified_session_id is required")
	}
	now := l.nowFn().UTC()
	var (
		res       OverrideResult
		repoRoot  string
		newEpoch  int64
		needEpoch bool
	)

	err := l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		inv, err := getInvariantLocked(ctx, conn, invID)
		if err != nil {
			return err
		}
		repoRoot = inv.RepoRoot

		if inv.AuthorityClass == model.AuthorityConstitutional {
			return ErrConstitutionalImmutable
		}

		rec := model.OverrideRecord{
			InvariantID:       invID,
			VerifiedSessionID: verifiedSessionID,
			FilePath:          filePath,
			TreeOID:           treeOID,
			Reason:            reason,
			CreatedAt:         now,
		}
		if _, err := conn.ExecContext(ctx, `
			INSERT INTO invariant_overrides (invariant_id, verified_session_id, file_path, tree_oid, reason, created_at)
			VALUES (?, ?, ?, ?, ?, ?)`,
			rec.InvariantID, rec.VerifiedSessionID, rec.FilePath, rec.TreeOID, rec.Reason, formatTime(rec.CreatedAt),
		); err != nil {
			return fmt.Errorf("insert override record: %w", err)
		}
		if _, err := conn.ExecContext(ctx,
			`UPDATE invariants SET override_hits = override_hits + 1, updated_at = ? WHERE id = ?`,
			formatTime(now), invID,
		); err != nil {
			return fmt.Errorf("increment override_hits: %w", err)
		}

		inv.OverrideHits++
		res.Record = rec
		res.NewState = inv.State

		if inv.AuthorityClass == model.AuthorityProdImmunity {
			res.InvalidatesDelegationLease = true
			return nil
		}

		// session_ephemeral FP circuit breaker: trip warn -> quarantined ONLY when
		// COUNT(DISTINCT verified_session_id) >= 2 && override_rate > 0.35.
		var distinct int
		if err := conn.QueryRowContext(ctx,
			`SELECT COUNT(DISTINCT verified_session_id) FROM invariant_overrides WHERE invariant_id = ?`,
			invID,
		).Scan(&distinct); err != nil {
			return fmt.Errorf("count distinct override sessions: %w", err)
		}
		total := inv.TrueHits + inv.OverrideHits
		var rate float64
		if total > 0 {
			rate = float64(inv.OverrideHits) / float64(total)
		}
		res.DistinctSessions = distinct
		res.OverrideRate = rate

		if inv.State == StateActive && inv.Severity == SeverityWarn && distinct >= FPCircuitMinSessions && rate > FPCircuitOverrideRate {
			if _, err := conn.ExecContext(ctx,
				`UPDATE invariants SET state = ?, updated_at = ? WHERE id = ?`,
				StateQuarantined, formatTime(now), invID,
			); err != nil {
				return fmt.Errorf("quarantine invariant %s: %w", invID, err)
			}
			res.CircuitBreakerTripped = true
			res.NewState = StateQuarantined
			newEpoch, err = bumpEpochLocked(ctx, conn, inv.RepoRoot, now)
			needEpoch = true
			return err
		}
		return nil
	})
	if err != nil {
		return OverrideResult{}, err
	}
	if needEpoch {
		_ = l.writeEpochFile(repoRoot, newEpoch)
	}
	return res, nil
}

// QuarantineByAgent quarantines a session_ephemeral invariant.
// Forbidden for constitutional and prod_immunity (use QuarantineWithOperatorSig).
func (l *Ledger) QuarantineByAgent(ctx context.Context, invID, reason string) error {
	now := l.nowFn().UTC()
	var repoRoot string
	var epoch int64
	err := l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		inv, err := getInvariantLocked(ctx, conn, invID)
		if err != nil {
			return err
		}
		switch inv.AuthorityClass {
		case model.AuthorityConstitutional:
			return ErrConstitutionalImmutable
		case model.AuthorityProdImmunity:
			return ErrQuarantineForbidden
		}
		if _, err := conn.ExecContext(ctx,
			`UPDATE invariants SET state = ?, updated_at = ? WHERE id = ?`,
			StateQuarantined, formatTime(now), invID,
		); err != nil {
			return err
		}
		repoRoot = inv.RepoRoot
		epoch, err = bumpEpochLocked(ctx, conn, inv.RepoRoot, now)
		return err
	})
	if err != nil {
		return err
	}
	_ = l.writeEpochFile(repoRoot, epoch)
	return nil
}

// QuarantineWithOperatorSig quarantines a prod_immunity (or any) invariant after verifying
// a valid, unexpired, single-use operator_ed25519 signature.
func (l *Ledger) QuarantineWithOperatorSig(ctx context.Context, req SignedQuarantineRequest) error {
	if len(l.operatorPub) != ed25519.PublicKeySize {
		return ErrOperatorSigRequired
	}
	now := l.nowFn().UTC()
	if req.InvariantID == "" || req.Nonce == "" || req.Ed25519Sig == "" {
		return ErrOperatorSigRequired
	}
	if !req.ExpiresAt.After(now) {
		return fmt.Errorf("%w: request expired", ErrOperatorSigRequired)
	}
	payload := unsignedQuarantinePayload{
		InvariantID: req.InvariantID,
		Reason:      req.Reason,
		IssuedAt:    req.IssuedAt.UTC(),
		ExpiresAt:   req.ExpiresAt.UTC(),
		Nonce:       req.Nonce,
	}
	if !crypto.VerifyCanonical(l.operatorPub, payload, req.Ed25519Sig) {
		return ErrOperatorSigRequired
	}

	var repoRoot string
	var epoch int64
	err := l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		// Consume single-use nonce atomically.
		if _, err := conn.ExecContext(ctx,
			`INSERT INTO consumed_nonces (nonce, purpose, consumed_at, expires_at) VALUES (?, ?, ?, ?)`,
			req.Nonce, "invariant_quarantine", formatTime(now), formatTime(req.ExpiresAt),
		); err != nil {
			if strings.Contains(strings.ToUpper(err.Error()), "UNIQUE") || strings.Contains(strings.ToLower(err.Error()), "primary key") {
				return ErrNonceReplayed
			}
			return fmt.Errorf("consume nonce: %w", err)
		}
		inv, err := getInvariantLocked(ctx, conn, req.InvariantID)
		if err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx,
			`UPDATE invariants SET state = ?, updated_at = ? WHERE id = ?`,
			StateQuarantined, formatTime(now), req.InvariantID,
		); err != nil {
			return err
		}
		repoRoot = inv.RepoRoot
		epoch, err = bumpEpochLocked(ctx, conn, inv.RepoRoot, now)
		return err
	})
	if err != nil {
		return err
	}
	_ = l.writeEpochFile(repoRoot, epoch)
	return nil
}

// GraduateInvariant marks an invariant as graduated once origin/main contains the permanent test ref.
func (l *Ledger) GraduateInvariant(ctx context.Context, invID, ref string) (model.InvariantRecord, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return model.InvariantRecord{}, errors.New("graduated ref is required")
	}
	now := l.nowFn().UTC()
	var updated model.InvariantRecord
	var epoch int64
	err := l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		inv, err := getInvariantLocked(ctx, conn, invID)
		if err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx,
			`UPDATE invariants SET state = ?, graduated_ref = ?, updated_at = ? WHERE id = ?`,
			StateGraduated, ref, formatTime(now), invID,
		); err != nil {
			return err
		}
		inv.State = StateGraduated
		inv.GraduatedRef = ref
		inv.UpdatedAt = now
		updated = inv
		epoch, err = bumpEpochLocked(ctx, conn, inv.RepoRoot, now)
		return err
	})
	if err != nil {
		return model.InvariantRecord{}, err
	}
	_ = l.writeEpochFile(updated.RepoRoot, epoch)
	return updated, nil
}

// BumpImmunityEpoch atomically increments repo_immunity_meta.immunity_epoch and writes the .epoch nudge file.
func (l *Ledger) BumpImmunityEpoch(ctx context.Context, repoRoot string) (int64, error) {
	now := l.nowFn().UTC()
	var epoch int64
	err := l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var err error
		epoch, err = bumpEpochLocked(ctx, conn, repoRoot, now)
		return err
	})
	if err != nil {
		return 0, err
	}
	if err := l.writeEpochFile(repoRoot, epoch); err != nil {
		return epoch, err
	}
	return epoch, nil
}

// ImmunityEpoch returns the current DB epoch for repoRoot.
func (l *Ledger) ImmunityEpoch(ctx context.Context, repoRoot string) (int64, error) {
	var epoch int64
	err := l.db.QueryRowContext(ctx,
		`SELECT immunity_epoch FROM repo_immunity_meta WHERE repo_root = ?`, repoRoot,
	).Scan(&epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return epoch, err
}

// EpochFilePath returns the path to the atomic .epoch nudge file for repoRoot.
func (l *Ledger) EpochFilePath(repoRoot string) string {
	dir := l.epochDir
	if dir == "" {
		dir = filepath.Join(repoRoot, ".coord-broker")
	}
	return filepath.Join(dir, "immunity.epoch")
}

// ReadEpochFile reads the latest .epoch nudge value written for repoRoot.
func (l *Ledger) ReadEpochFile(repoRoot string) (int64, error) {
	b, err := os.ReadFile(l.EpochFilePath(repoRoot))
	if err != nil {
		return 0, err
	}
	v, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse epoch file: %w", err)
	}
	return v, nil
}

func (l *Ledger) writeEpochFile(repoRoot string, epoch int64) error {
	p := l.EpochFilePath(repoRoot)
	dir := filepath.Dir(p)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create epoch dir %q: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".immunity.epoch.*")
	if err != nil {
		return fmt.Errorf("create temp epoch file: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := fmt.Fprintf(tmp, "%d\n", epoch); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmpName, p); err != nil {
		return fmt.Errorf("atomic rename epoch file: %w", err)
	}
	cleanup = false
	return nil
}

func bumpEpochLocked(ctx context.Context, conn *sql.Conn, repoRoot string, now time.Time) (int64, error) {
	nowStr := formatTime(now)
	if _, err := conn.ExecContext(ctx, `
		INSERT INTO repo_immunity_meta (repo_root, immunity_epoch, updated_at)
		VALUES (?, 1, ?)
		ON CONFLICT(repo_root) DO UPDATE SET
			immunity_epoch = repo_immunity_meta.immunity_epoch + 1,
			updated_at = excluded.updated_at`,
		repoRoot, nowStr,
	); err != nil {
		return 0, fmt.Errorf("bump immunity epoch: %w", err)
	}
	var epoch int64
	if err := conn.QueryRowContext(ctx,
		`SELECT immunity_epoch FROM repo_immunity_meta WHERE repo_root = ?`, repoRoot,
	).Scan(&epoch); err != nil {
		return 0, fmt.Errorf("read immunity epoch: %w", err)
	}
	return epoch, nil
}

// IngestRemoteIncident synthesizes safe shadow/warn prod_immunity invariants from
// known incident templates (http_403_rbac, pg_rls_42501, proxy_cidr_block).
func (l *Ledger) IngestRemoteIncident(ctx context.Context, repoRoot string, sig model.RemoteIncidentSignal) (model.InvariantRecord, error) {
	inv, err := synthesizeIncidentInvariant(repoRoot, sig, l.nowFn().UTC())
	if err != nil {
		return model.InvariantRecord{}, err
	}
	// Idempotent on (repo_root, fingerprint).
	existing, err := l.getByFingerprint(ctx, repoRoot, inv.Fingerprint)
	if err == nil {
		return existing, nil
	}
	if !errors.Is(err, store.ErrNotFound) {
		return model.InvariantRecord{}, err
	}
	return l.Register(ctx, inv)
}

func synthesizeIncidentInvariant(repoRoot string, sig model.RemoteIncidentSignal, now time.Time) (model.InvariantRecord, error) {
	base := model.InvariantRecord{
		RepoRoot:       repoRoot,
		OwnerSession:   "immunity:" + sig.IncidentID,
		AuthorityClass: model.AuthorityProdImmunity,
		Source:         SourceProdIncident,
		State:          StateShadow,
		Tier:           TierT0,
		Severity:       SeverityWarn,
		IncidentRef:    sig.IncidentID,
		ExcludeGlobs:   []string{"**/*_test.go"},
		ExpiresAt:      now.Add(30 * 24 * time.Hour),
	}

	switch sig.ErrorClass {
	case "http_403_rbac":
		prefix := firstNonEmpty(sig.FailingEndpoint, "/api/")
		spec, _ := json.Marshal(RouteACLContractSpec{
			PathPrefix:            prefix,
			ForbidPublicAllow:     true,
			RequireAuthMiddleware: []string{"auth"},
			Message:               fmt.Sprintf("incident %s: route %s must enforce RBAC auth middleware and forbid public allow", sig.IncidentID, prefix),
		})
		wit, _ := json.Marshal(WitnessSpec{
			FilePath: "nginx.conf",
			MustFail: fmt.Sprintf("location %s {\n    allow all;\n}\n", prefix),
			MustPass: fmt.Sprintf("location %s {\n    auth_request /_auth;\n}\n", prefix),
		})
		base.Kind = KindRouteACLContract
		base.TargetGlobs = []string{"**/*.conf", "**/nginx/**", "**/proxy/**", "**/routes/**"}
		base.PrefilterTokens = []string{prefix}
		base.Spec = spec
		base.Witness = wit

	case "pg_rls_42501":
		tbl := firstNonEmpty(sig.FailingTable, "acp_handoffs")
		spec, _ := json.Marshal(SQLRLSContractSpec{
			Tables:              []string{tbl},
			Operations:          []string{"INSERT", "UPDATE"},
			RequiredColumns:     []string{"owner_user_id"},
			AllowEnclosingCalls: []string{"WithOwnerTx"},
			Message:             fmt.Sprintf("incident %s: writes to %s must include owner_user_id or run inside WithOwnerTx", sig.IncidentID, tbl),
		})
		wit, _ := json.Marshal(WitnessSpec{
			FilePath: "repo.sql",
			MustFail: fmt.Sprintf("INSERT INTO %s (payload) VALUES ('x');", tbl),
			MustPass: fmt.Sprintf("INSERT INTO %s (owner_user_id, payload) VALUES ($1, 'x');", tbl),
		})
		base.Kind = KindSQLRLSContract
		base.TargetGlobs = []string{"**/*.sql", "**/*.go"}
		base.PrefilterTokens = []string{tbl}
		base.Spec = spec
		base.Witness = wit

	case "proxy_cidr_block":
		prefix := firstNonEmpty(sig.FailingEndpoint, "/internal/")
		spec, _ := json.Marshal(RouteACLContractSpec{
			PathPrefix:            prefix,
			RequireCIDRExceptions: []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"},
			Message:               fmt.Sprintf("incident %s: private-IP blocking on %s must preserve RFC1918 CIDR exceptions", sig.IncidentID, prefix),
		})
		wit, _ := json.Marshal(WitnessSpec{
			FilePath: "nginx.conf",
			MustFail: fmt.Sprintf("location %s {\n    deny 10.0.0.0/8;\n}\n", prefix),
			MustPass: fmt.Sprintf("location %s {\n    deny private;\n    allow 10.0.0.0/8;\n    allow 172.16.0.0/12;\n    allow 192.168.0.0/16;\n}\n", prefix),
		})
		base.Kind = KindRouteACLContract
		base.TargetGlobs = []string{"**/*.conf", "**/nginx/**", "**/proxy/**", "**/caddy/**"}
		base.PrefilterTokens = []string{prefix}
		base.Spec = spec
		base.Witness = wit

	default:
		return model.InvariantRecord{}, fmt.Errorf("unsupported remote incident error_class %q", sig.ErrorClass)
	}

	predHash, err := ComputePredicateHash(base.Spec)
	if err != nil {
		return model.InvariantRecord{}, err
	}
	base.PredicateHash = predHash
	base.Fingerprint = crypto.SHA256Hex([]byte(sig.ErrorClass + ":" + base.PredicateHash))
	return base, nil
}

func (l *Ledger) getByFingerprint(ctx context.Context, repoRoot, fp string) (model.InvariantRecord, error) {
	row := l.db.QueryRowContext(ctx,
		`SELECT `+invariantCols+` FROM invariants WHERE repo_root = ? AND fingerprint = ?`,
		repoRoot, fp,
	)
	inv, err := scanInvariant(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.InvariantRecord{}, store.ErrNotFound
	}
	return inv, err
}

const invariantCols = `id, fingerprint, repo_root, owner_session, origin_node_id, authority_class,
	source, state, tier, severity, kind, target_globs_json, exclude_globs_json,
	prefilter_tokens_json, spec_json, predicate_hash, witness_json, incident_ref,
	graduated_ref, true_hits, override_hits, expires_at, created_at, updated_at`

func getInvariantLocked(ctx context.Context, conn *sql.Conn, invID string) (model.InvariantRecord, error) {
	row := conn.QueryRowContext(ctx, `SELECT `+invariantCols+` FROM invariants WHERE id = ?`, invID)
	inv, err := scanInvariant(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.InvariantRecord{}, store.ErrNotFound
	}
	return inv, err
}

func scanInvariant(row interface{ Scan(...any) error }) (model.InvariantRecord, error) {
	var (
		inv           model.InvariantRecord
		targetStr     string
		excludeStr    string
		prefilterStr  string
		specStr       string
		witnessStr    string
		expiresStr    string
		createdStr    string
		updatedStr    string
	)
	if err := row.Scan(
		&inv.ID, &inv.Fingerprint, &inv.RepoRoot, &inv.OwnerSession, &inv.OriginNodeID, &inv.AuthorityClass,
		&inv.Source, &inv.State, &inv.Tier, &inv.Severity, &inv.Kind, &targetStr, &excludeStr,
		&prefilterStr, &specStr, &inv.PredicateHash, &witnessStr, &inv.IncidentRef,
		&inv.GraduatedRef, &inv.TrueHits, &inv.OverrideHits, &expiresStr, &createdStr, &updatedStr,
	); err != nil {
		return model.InvariantRecord{}, err
	}
	_ = json.Unmarshal([]byte(targetStr), &inv.TargetGlobs)
	_ = json.Unmarshal([]byte(excludeStr), &inv.ExcludeGlobs)
	_ = json.Unmarshal([]byte(prefilterStr), &inv.PrefilterTokens)
	inv.Spec = json.RawMessage(specStr)
	inv.Witness = json.RawMessage(witnessStr)
	var err error
	if inv.ExpiresAt, err = parseTime(expiresStr); err != nil {
		return model.InvariantRecord{}, err
	}
	if inv.CreatedAt, err = parseTime(createdStr); err != nil {
		return model.InvariantRecord{}, err
	}
	if inv.UpdatedAt, err = parseTime(updatedStr); err != nil {
		return model.InvariantRecord{}, err
	}
	return inv, nil
}

func (l *Ledger) withImmediateTx(ctx context.Context, fn func(conn *sql.Conn) error) error {
	conn, err := l.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire sqlite conn: %w", err)
	}
	defer func() { _ = conn.Close() }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err = conn.ExecContext(ctx, "BEGIN IMMEDIATE")
		if err == nil {
			break
		}
		if !isBusyErr(err) || time.Now().After(deadline) {
			return fmt.Errorf("begin immediate: %w", err)
		}
		wait := time.Duration(10+rand.IntN(25)) * time.Millisecond
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
	if err := fn(conn); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		return fmt.Errorf("commit immediate tx: %w", err)
	}
	return nil
}

func defaultFileCounter(repoRoot string, targetGlobs, excludeGlobs []string) (matched, total int, err error) {
	info, err := os.Stat(repoRoot)
	if err != nil || !info.IsDir() {
		return 0, 0, err
	}
	probe := model.InvariantRecord{TargetGlobs: targetGlobs, ExcludeGlobs: excludeGlobs}
	err = filepath.WalkDir(repoRoot, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == ".coord-broker" || d.Name() == "node_modules" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, rErr := filepath.Rel(repoRoot, p)
		if rErr != nil {
			return nil
		}
		rel = filepath.ToSlash(rel)
		total++
		if MatchesTarget(probe, rel) {
			matched++
		}
		return nil
	})
	return matched, total, err
}

func defaultBaselineHitCounter(inv model.InvariantRecord) (int, error) {
	info, err := os.Stat(inv.RepoRoot)
	if err != nil || !info.IsDir() {
		return 0, err
	}
	hits := 0
	_ = filepath.WalkDir(inv.RepoRoot, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || hits > MaxEphemeralBaselineHits {
			return nil
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == ".coord-broker" || d.Name() == "node_modules" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, rErr := filepath.Rel(inv.RepoRoot, p)
		if rErr != nil {
			return nil
		}
		rel = filepath.ToSlash(rel)
		if !MatchesTarget(inv, rel) {
			return nil
		}
		data, rErr := os.ReadFile(p)
		if rErr != nil {
			return nil
		}
		res, eErr := EvalStatic(inv, rel, data)
		if eErr == nil && res.Violated {
			hits++
		}
		return nil
	})
	return hits, nil
}

func isValidAuthority(a string) bool {
	return a == model.AuthorityConstitutional ||
		a == model.AuthorityProdImmunity ||
		a == model.AuthoritySessionEphemeral
}

func formatTime(t time.Time) string {
	return t.UTC().Format(timeLayout)
}

func parseTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse timestamp %q: %w", s, err)
	}
	return t.UTC(), nil
}

func isBusyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "SQLITE_BUSY") ||
		strings.Contains(msg, "SQLITE_LOCKED") ||
		strings.Contains(msg, "database is locked")
}
