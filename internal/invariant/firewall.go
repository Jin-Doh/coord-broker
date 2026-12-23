package invariant

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
)

const (
	// DefaultPreToolLatencyCap is the Stage 1 PreToolUse latency cap (150ms).
	DefaultPreToolLatencyCap = 150 * time.Millisecond
	// DefaultProofTTL is the default validity window for newly signed proofs.
	DefaultProofTTL = time.Hour
)

// ErrSandboxNotEnforced is returned by SignProof when refusing to sign an unsandboxed execution proof.
var ErrSandboxNotEnforced = errors.New("refusing to sign proof: sandbox_enforced must be true")

// PreToolResult is the outcome of Stage 1 PreToolUse invariant evaluation.
type PreToolResult struct {
	Allowed    bool          `json:"allowed"`
	Blocked    bool          `json:"blocked"`
	Warned     bool          `json:"warned"`
	TimedOut   bool          `json:"timed_out"` // caller sets t0_dirty_unverified=1
	Violations []EvalResult  `json:"violations,omitempty"`
	Duration   time.Duration `json:"duration"`
}

// GateFailure explains why Stage 3 VerifyGateProofs rejected a tree.
type GateFailure struct {
	InvariantID string `json:"invariant_id"`
	Kind        string `json:"kind"`
	FilePath    string `json:"file_path,omitempty"`
	Reason      string `json:"reason"`
}

// GateResult is the fail-closed outcome of Stage 3 VerifyGateProofs.
type GateResult struct {
	Passed         bool          `json:"passed"`
	TreeOID        string        `json:"tree_oid"`
	CheckedRules   int           `json:"checked_rules"`
	VerifiedProofs int           `json:"verified_proofs"`
	Failures       []GateFailure `json:"failures,omitempty"`
	Warnings       []EvalResult  `json:"warnings,omitempty"`
}

// FileAtTreeFn reads exact file bytes at a given git tree OID.
type FileAtTreeFn func(ctx context.Context, repoRoot, treeOID, relPath string) ([]byte, error)

// FirewallOption configures a Firewall instance.
type FirewallOption func(*Firewall)

// WithFileAtTreeFn overrides how Stage 3 reads exact bytes at currentTreeOID.
func WithFileAtTreeFn(fn FileAtTreeFn) FirewallOption {
	return func(f *Firewall) {
		if fn != nil {
			f.fileAtTree = fn
		}
	}
}

// WithEvalHook is an optional hook called before each rule evaluation (useful for testing latency caps).
func WithEvalHook(fn func(ctx context.Context, inv model.InvariantRecord)) FirewallOption {
	return func(f *Firewall) { f.evalHook = fn }
}

// Firewall enforces Stage 1 PreToolUse fast checks, Stage 3 fail-closed proof verification, and alerts.
type Firewall struct {
	ledger     *Ledger
	fileAtTree FileAtTreeFn
	evalHook   func(ctx context.Context, inv model.InvariantRecord)
}

// NewFirewall constructs an invariant Firewall backed by ledger.
func NewFirewall(ledger *Ledger, opts ...FirewallOption) (*Firewall, error) {
	if ledger == nil {
		return nil, errors.New("ledger is required")
	}
	f := &Firewall{
		ledger:     ledger,
		fileAtTree: gitReadBlobAtTree,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(f)
		}
	}
	return f, nil
}

type unsignedProofPayload struct {
	ProofID         string    `json:"proof_id"`
	NodeID          string    `json:"node_id"`
	RepoRoot        string    `json:"repo_root"`
	SessionID       string    `json:"session_id"`
	InvariantID     string    `json:"invariant_id"`
	PredicateHash   string    `json:"predicate_hash"`
	TreeOID         string    `json:"tree_oid"`
	ShadowID        string    `json:"shadow_id,omitempty"`
	RunnerKind      string    `json:"runner_kind"`
	CmdHash         string    `json:"cmd_hash"`
	ExitCode        int       `json:"exit_code"`
	StdoutDigest    string    `json:"stdout_digest"`
	SandboxEnforced bool      `json:"sandbox_enforced"`
	IssuedAt        time.Time `json:"issued_at"`
	ExpiresAt       time.Time `json:"expires_at"`
}

func toUnsignedProof(p model.SignedProof) unsignedProofPayload {
	return unsignedProofPayload{
		ProofID:         p.ProofID,
		NodeID:          p.NodeID,
		RepoRoot:        p.RepoRoot,
		SessionID:       p.SessionID,
		InvariantID:     p.InvariantID,
		PredicateHash:   p.PredicateHash,
		TreeOID:         p.TreeOID,
		ShadowID:        p.ShadowID,
		RunnerKind:      p.RunnerKind,
		CmdHash:         p.CmdHash,
		ExitCode:        p.ExitCode,
		StdoutDigest:    p.StdoutDigest,
		SandboxEnforced: p.SandboxEnforced,
		IssuedAt:        p.IssuedAt.UTC(),
		ExpiresAt:       p.ExpiresAt.UTC(),
	}
}

// SignProof signs a node_ed25519 execution proof bound to an exact git tree OID.
// Refuses to sign if !p.SandboxEnforced.
func SignProof(nodeID string, priv ed25519.PrivateKey, p model.SignedProof) (model.SignedProof, error) {
	if !p.SandboxEnforced {
		return model.SignedProof{}, ErrSandboxNotEnforced
	}
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		return model.SignedProof{}, errors.New("node_id is required")
	}
	if len(priv) != ed25519.PrivateKeySize {
		return model.SignedProof{}, errors.New("invalid ed25519 private key")
	}
	if strings.TrimSpace(p.TreeOID) == "" {
		return model.SignedProof{}, errors.New("tree_oid is required")
	}
	if strings.TrimSpace(p.InvariantID) == "" {
		return model.SignedProof{}, errors.New("invariant_id is required")
	}
	if strings.TrimSpace(p.PredicateHash) == "" {
		return model.SignedProof{}, errors.New("predicate_hash is required")
	}
	p.NodeID = nodeID
	if p.ProofID == "" {
		id, err := crypto.RandomHex(12)
		if err != nil {
			return model.SignedProof{}, err
		}
		p.ProofID = "prf_" + id
	}
	if p.IssuedAt.IsZero() {
		p.IssuedAt = time.Now().UTC()
	} else {
		p.IssuedAt = p.IssuedAt.UTC()
	}
	if p.ExpiresAt.IsZero() {
		p.ExpiresAt = p.IssuedAt.Add(DefaultProofTTL)
	} else {
		p.ExpiresAt = p.ExpiresAt.UTC()
	}
	sig, err := crypto.SignCanonical(priv, toUnsignedProof(p))
	if err != nil {
		return model.SignedProof{}, fmt.Errorf("sign proof: %w", err)
	}
	p.Ed25519Sig = sig
	return p, nil
}

// VerifyProofSignature verifies the Ed25519 signature over a SignedProof's canonical fields.
func VerifyProofSignature(pub ed25519.PublicKey, p model.SignedProof) bool {
	if len(pub) != ed25519.PublicKeySize || strings.TrimSpace(p.Ed25519Sig) == "" {
		return false
	}
	return crypto.VerifyCanonical(pub, toUnsignedProof(p), p.Ed25519Sig)
}

// StoreProof persists a SignedProof in the signed_proofs table.
func (f *Firewall) StoreProof(ctx context.Context, p model.SignedProof) error {
	if strings.TrimSpace(p.ProofID) == "" {
		return errors.New("proof_id is required")
	}
	payload, err := json.Marshal(p)
	if err != nil {
		return fmt.Errorf("marshal signed proof: %w", err)
	}
	_, err = f.ledger.db.ExecContext(ctx, `
		INSERT INTO signed_proofs (
			proof_id, repo_root, tree_oid, invariant_id, predicate_hash,
			exit_code, payload_json, ed25519_sig, expires_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(proof_id) DO UPDATE SET
			repo_root = excluded.repo_root,
			tree_oid = excluded.tree_oid,
			invariant_id = excluded.invariant_id,
			predicate_hash = excluded.predicate_hash,
			exit_code = excluded.exit_code,
			payload_json = excluded.payload_json,
			ed25519_sig = excluded.ed25519_sig,
			expires_at = excluded.expires_at`,
		p.ProofID, p.RepoRoot, p.TreeOID, p.InvariantID, p.PredicateHash,
		p.ExitCode, string(payload), p.Ed25519Sig, formatTime(p.ExpiresAt),
	)
	return err
}

// EvalPreToolUse executes Stage 1 synchronous checks against candidateBytes with a strict latency cap.
// If evaluation exceeds maxLatency (default 150ms), TimedOut is true so the caller sets t0_dirty_unverified=1.
func (f *Firewall) EvalPreToolUse(ctx context.Context, repoRoot, relPath string, candidateBytes []byte, maxLatency time.Duration) (PreToolResult, error) {
	start := time.Now()
	if maxLatency <= 0 {
		maxLatency = DefaultPreToolLatencyCap
	}
	evalCtx, cancel := context.WithTimeout(ctx, maxLatency)
	defer cancel()

	// Snapshot immutable bytes and clock for safe concurrent evaluation if timeout triggers.
	buf := make([]byte, len(candidateBytes))
	copy(buf, candidateBytes)
	evalNow := f.ledger.nowFn().UTC()

	type outcome struct {
		res PreToolResult
		err error
	}
	ch := make(chan outcome, 1)

	go func() {
		invs, err := f.loadActiveInvariants(evalCtx, repoRoot, TierT0, evalNow)
		if err != nil {
			ch <- outcome{err: err}
			return
		}
		res := PreToolResult{Allowed: true}
		for _, inv := range invs {
			if evalCtx.Err() != nil {
				ch <- outcome{res: PreToolResult{TimedOut: true, Duration: time.Since(start)}}
				return
			}
			if inv.Kind == KindExecProbe {
				continue
			}
			if !MatchesTarget(inv, relPath) {
				continue
			}
			// Fast-path byte prefilter before invoking AST/SQL/config parser.
			if !PrefilterMatches(inv.PrefilterTokens, buf) {
				continue
			}
			if f.evalHook != nil {
				f.evalHook(evalCtx, inv)
				if evalCtx.Err() != nil {
					ch <- outcome{res: PreToolResult{TimedOut: true, Duration: time.Since(start)}}
					return
				}
			}
			ev, err := EvalStatic(inv, relPath, buf)
			if err != nil {
				// Parse errors on candidate bytes during Stage 1 are surfaced as advisory/non-fatal unless blocked by caller.
				continue
			}
			if ev.Violated {
				res.Violations = append(res.Violations, ev)
				if inv.Severity == SeverityBlock {
					res.Blocked = true
					res.Allowed = false
				} else {
					res.Warned = true
				}
			}
		}
		res.Duration = time.Since(start)
		ch <- outcome{res: res}
	}()

	select {
	case out := <-ch:
		return out.res, out.err
	case <-evalCtx.Done():
		return PreToolResult{
			Allowed:  false,
			TimedOut: true,
			Duration: time.Since(start),
		}, nil
	}
}

// VerifyGateProofs performs 100% fail-closed Stage 3 verification on currentTreeOID.
// It checks every required active T0 static rule synchronously on currentTreeOID bytes AND verifies
// valid node_ed25519 SignedProofs for every required exec_probe rule.
func (f *Firewall) VerifyGateProofs(ctx context.Context, repoRoot, currentTreeOID string, changedPaths []string, nodePubKeys map[string]ed25519.PublicKey, now time.Time) (GateResult, error) {
	if strings.TrimSpace(repoRoot) == "" {
		return GateResult{}, errors.New("repo_root is required")
	}
	if strings.TrimSpace(currentTreeOID) == "" {
		return GateResult{
			Passed: false,
			Failures: []GateFailure{{
				Reason: "missing current_tree_oid (fail-closed)",
			}},
		}, nil
	}
	if now.IsZero() {
		now = f.ledger.nowFn().UTC()
	} else {
		now = now.UTC()
	}

	invs, err := f.loadActiveInvariants(ctx, repoRoot, TierT0, now)
	if err != nil {
		return GateResult{}, err
	}

	res := GateResult{
		Passed:  true,
		TreeOID: currentTreeOID,
	}

	for _, inv := range invs {
		specHash, err := ComputePredicateHash(inv.Spec)
		if err != nil {
			res.Passed = false
			res.Failures = append(res.Failures, GateFailure{
				InvariantID: inv.ID,
				Kind:        inv.Kind,
				Reason:      fmt.Sprintf("invalid predicate spec (fail-closed): %v", err),
			})
			continue
		}

		// Determine which changed paths apply.
		var matchedPaths []string
		for _, p := range changedPaths {
			if MatchesTarget(inv, p) {
				matchedPaths = append(matchedPaths, p)
			}
		}
		if len(changedPaths) > 0 && len(matchedPaths) == 0 {
			continue
		}

		res.CheckedRules++

		if inv.Kind == KindExecProbe {
			proofs, err := f.loadProofs(ctx, repoRoot, currentTreeOID, inv.ID)
			if err != nil {
				res.Passed = false
				res.Failures = append(res.Failures, GateFailure{
					InvariantID: inv.ID,
					Kind:        inv.Kind,
					Reason:      fmt.Sprintf("failed reading signed proofs (fail-closed): %v", err),
				})
				continue
			}
			verified, reason := findValidProof(proofs, currentTreeOID, specHash, nodePubKeys, now)
			if !verified {
				res.Passed = false
				res.Failures = append(res.Failures, GateFailure{
					InvariantID: inv.ID,
					Kind:        inv.Kind,
					Reason:      reason,
				})
			} else {
				res.VerifiedProofs++
			}
			continue
		}

		// Synchronous T0 static check on exact bytes at currentTreeOID.
		for _, relPath := range matchedPaths {
			content, err := f.fileAtTree(ctx, repoRoot, currentTreeOID, relPath)
			if err != nil {
				res.Passed = false
				res.Failures = append(res.Failures, GateFailure{
					InvariantID: inv.ID,
					Kind:        inv.Kind,
					FilePath:    relPath,
					Reason:      fmt.Sprintf("failed reading %s at tree %s (fail-closed): %v", relPath, currentTreeOID, err),
				})
				continue
			}
			ev, err := EvalStatic(inv, relPath, content)
			if err != nil {
				res.Passed = false
				res.Failures = append(res.Failures, GateFailure{
					InvariantID: inv.ID,
					Kind:        inv.Kind,
					FilePath:    relPath,
					Reason:      fmt.Sprintf("static evaluation error (fail-closed): %v", err),
				})
				continue
			}
			if ev.Violated {
				if inv.Severity == SeverityBlock {
					res.Passed = false
					res.Failures = append(res.Failures, GateFailure{
						InvariantID: inv.ID,
						Kind:        inv.Kind,
						FilePath:    relPath,
						Reason:      ev.Reason,
					})
				} else {
					res.Warnings = append(res.Warnings, ev)
				}
			}
		}
	}

	return res, nil
}

func findValidProof(proofs []model.SignedProof, treeOID, predicateHash string, nodePubKeys map[string]ed25519.PublicKey, now time.Time) (bool, string) {
	if len(proofs) == 0 {
		return false, "missing signed proof for tree_oid " + treeOID
	}
	var lastReason string
	for _, p := range proofs {
		if p.TreeOID != treeOID {
			lastReason = fmt.Sprintf("proof %s tree_oid mismatch (%s != %s)", p.ProofID, p.TreeOID, treeOID)
			continue
		}
		if p.PredicateHash != predicateHash {
			lastReason = fmt.Sprintf("proof %s predicate_hash mismatch", p.ProofID)
			continue
		}
		if p.ExitCode != 0 {
			lastReason = fmt.Sprintf("proof %s non-zero exit_code %d", p.ProofID, p.ExitCode)
			continue
		}
		if !p.SandboxEnforced {
			lastReason = fmt.Sprintf("proof %s sandbox_enforced is false", p.ProofID)
			continue
		}
		if !p.ExpiresAt.After(now) {
			lastReason = fmt.Sprintf("proof %s expired at %s", p.ProofID, formatTime(p.ExpiresAt))
			continue
		}
		pub, ok := nodePubKeys[p.NodeID]
		if !ok || len(pub) != ed25519.PublicKeySize {
			lastReason = fmt.Sprintf("proof %s unknown node_id %q", p.ProofID, p.NodeID)
			continue
		}
		if !VerifyProofSignature(pub, p) {
			lastReason = fmt.Sprintf("proof %s invalid node_ed25519 signature", p.ProofID)
			continue
		}
		return true, ""
	}
	return false, lastReason
}

func (f *Firewall) loadActiveInvariants(ctx context.Context, repoRoot, tier string, now time.Time) ([]model.InvariantRecord, error) {
	query := `SELECT ` + invariantCols + ` FROM invariants
		WHERE repo_root = ? AND state = ? AND expires_at > ?`
	args := []any{repoRoot, StateActive, formatTime(now)}
	if tier != "" {
		query += ` AND tier = ?`
		args = append(args, tier)
	}
	query += ` ORDER BY created_at ASC, id ASC`

	rows, err := f.ledger.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("load active invariants: %w", err)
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

func (f *Firewall) loadProofs(ctx context.Context, repoRoot, treeOID, invID string) ([]model.SignedProof, error) {
	rows, err := f.ledger.db.QueryContext(ctx, `
		SELECT payload_json FROM signed_proofs
		WHERE repo_root = ? AND tree_oid = ? AND invariant_id = ?`,
		repoRoot, treeOID, invID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []model.SignedProof
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var p model.SignedProof
		if err := json.Unmarshal([]byte(raw), &p); err != nil {
			return nil, fmt.Errorf("decode signed proof: %w", err)
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// RecordAlert persists an async invariant alert for immediate PreInvocation delivery.
func (f *Firewall) RecordAlert(ctx context.Context, alert model.InvariantAlert) (model.InvariantAlert, error) {
	if strings.TrimSpace(alert.SessionID) == "" {
		return model.InvariantAlert{}, errors.New("session_id is required")
	}
	if strings.TrimSpace(alert.InvariantID) == "" {
		return model.InvariantAlert{}, errors.New("invariant_id is required")
	}
	if alert.ID == "" {
		id, err := crypto.RandomHex(12)
		if err != nil {
			return model.InvariantAlert{}, err
		}
		alert.ID = "alt_" + id
	}
	if alert.Severity == "" {
		alert.Severity = SeverityWarn
	}
	if len(alert.Detail) == 0 {
		alert.Detail = json.RawMessage("{}")
	}
	if alert.CreatedAt.IsZero() {
		alert.CreatedAt = f.ledger.nowFn().UTC()
	} else {
		alert.CreatedAt = alert.CreatedAt.UTC()
	}
	_, err := f.ledger.db.ExecContext(ctx, `
		INSERT INTO invariant_alerts (
			id, repo_root, session_id, invariant_id, shadow_id, severity,
			file_path, detail_json, delivered_at, resolved_at, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', '', ?)`,
		alert.ID, alert.RepoRoot, alert.SessionID, alert.InvariantID, alert.ShadowID,
		alert.Severity, alert.FilePath, string(alert.Detail), formatTime(alert.CreatedAt),
	)
	if err != nil {
		return model.InvariantAlert{}, fmt.Errorf("record alert: %w", err)
	}
	return alert, nil
}

// PopUnreadAlerts atomically returns all unread alerts for sessionID and marks them delivered.
func (f *Firewall) PopUnreadAlerts(ctx context.Context, sessionID string) ([]model.InvariantAlert, error) {
	now := f.ledger.nowFn().UTC()
	nowStr := formatTime(now)
	var out []model.InvariantAlert

	err := f.ledger.withImmediateTx(ctx, func(conn *sql.Conn) error {
		rows, err := conn.QueryContext(ctx, `
			SELECT id, repo_root, session_id, invariant_id, shadow_id, severity,
			       file_path, detail_json, created_at
			FROM invariant_alerts
			WHERE session_id = ? AND resolved_at = '' AND delivered_at = ''
			ORDER BY created_at ASC, id ASC`,
			sessionID,
		)
		if err != nil {
			return fmt.Errorf("query unread alerts: %w", err)
		}
		var ids []string
		for rows.Next() {
			var (
				a          model.InvariantAlert
				detailStr  string
				createdStr string
			)
			if err := rows.Scan(&a.ID, &a.RepoRoot, &a.SessionID, &a.InvariantID, &a.ShadowID, &a.Severity, &a.FilePath, &detailStr, &createdStr); err != nil {
				_ = rows.Close()
				return err
			}
			a.Detail = json.RawMessage(detailStr)
			a.CreatedAt, _ = parseTime(createdStr)
			delivered := now
			a.DeliveredAt = &delivered
			out = append(out, a)
			ids = append(ids, a.ID)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		_ = rows.Close()

		for _, id := range ids {
			if _, err := conn.ExecContext(ctx,
				`UPDATE invariant_alerts SET delivered_at = ? WHERE id = ?`,
				nowStr, id,
			); err != nil {
				return fmt.Errorf("mark alert %s delivered: %w", id, err)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func gitReadBlobAtTree(ctx context.Context, repoRoot, treeOID, relPath string) ([]byte, error) {
	if strings.ContainsAny(treeOID, "\x00 \t\r\n") || strings.HasPrefix(treeOID, "-") {
		return nil, fmt.Errorf("invalid tree_oid %q", treeOID)
	}
	if strings.HasPrefix(relPath, "/") || strings.Contains(relPath, "..") {
		return nil, fmt.Errorf("invalid relative path %q", relPath)
	}
	cmd := exec.CommandContext(ctx, "git", "-C", repoRoot, "show", treeOID+":"+relPath)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git show %s:%s: %w (%s)", treeOID, relPath, err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}
