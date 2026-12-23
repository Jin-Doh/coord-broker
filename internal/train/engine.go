package train

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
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

// Ship item & train states.
const (
	StateQueued           = "QUEUED"
	StateInTrain          = "IN_TRAIN"
	StateMerged           = "MERGED"
	StateBlockedEscalated = "BLOCKED_ESCALATED"

	TrainBuilding = "BUILDING"
	TrainReady    = "READY"
	TrainMerged   = "MERGED"
	TrainAborted  = "ABORTED"

	PriorityNormal           = "normal"
	PriorityHotfix           = "hotfix"
	PriorityMigrationBarrier = "migration_barrier"
	PriorityAgedHigh         = "aged_high"

	PinnedRefPrefix = "refs/coord-broker/pinned/"
	timeLayout      = "2006-01-02T15:04:05.000000000Z"
)

// Sentinel errors enforced by ShipEngine invariants.
var (
	ErrBaseMainDrift        = errors.New("409 INV-NO-UNVERIFIED-PROMOTE: origin/main moved; fast-rebase bypass forbidden")
	ErrUnverifiedPromote    = errors.New("INV-NO-UNVERIFIED-PROMOTE: promote requires exit_code==0 and matching final_tree_oid")
	ErrNonDeterministicRegen = errors.New("REGEN_NON_DETERMINISTIC: dual-run regen produced different tree OIDs")
	ErrIntegrationConflict  = errors.New("integration merge conflict")
)

// RegenFn executes a single hermetic regen hook inside wtPath with deterministic env vars.
type RegenFn func(ctx context.Context, wtPath string, env []string) error

// Config configures ShipEngine.
type Config struct {
	Remote string // defaults to "origin"
	Now    func() time.Time
}

// ShipEngine orchestrates queueing, adaptive coalescing, 2-layer detached integration,
// bisect, and CAS-gated promotion backed by SQLite.
type ShipEngine struct {
	st     *store.Store
	remote string
	now    func() time.Time
}

// New creates a ShipEngine backed by st.
func New(st *store.Store, cfg Config) (*ShipEngine, error) {
	if st == nil || st.DB() == nil {
		return nil, errors.New("train: store is required")
	}
	remote := strings.TrimSpace(cfg.Remote)
	if remote == "" {
		remote = "origin"
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &ShipEngine{st: st, remote: remote, now: nowFn}, nil
}

func formatTime(t time.Time) string { return t.UTC().Format(timeLayout) }

func parseTime(s string) (time.Time, error) {
	if strings.TrimSpace(s) == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, err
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

func (e *ShipEngine) withImmediateTx(ctx context.Context, fn func(conn *sql.Conn) error) error {
	conn, err := e.st.DB().Conn(ctx)
	if err != nil {
		return fmt.Errorf("train acquire sqlite conn: %w", err)
	}
	defer func() { _ = conn.Close() }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err = conn.ExecContext(ctx, "BEGIN IMMEDIATE")
		if err == nil {
			break
		}
		if !isBusyErr(err) || time.Now().After(deadline) {
			return fmt.Errorf("train begin immediate: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(10+rand.IntN(25)) * time.Millisecond):
		}
	}
	if err := fn(conn); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		return fmt.Errorf("train commit immediate tx: %w", err)
	}
	return nil
}

func insertShipEventConn(ctx context.Context, conn *sql.Conn, repoRoot, trainID, itemID, sessionID, evType string, payload []byte, now time.Time) error {
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	_, err := conn.ExecContext(ctx, `
		INSERT INTO ship_events (repo_root, train_id, item_id, session_id, event_type, payload_json, created_at, dispatched_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, '')`,
		repoRoot, trainID, itemID, sessionID, evType, string(payload), formatTime(now),
	)
	return err
}

// EnqueueRequest submits a branch/commit to the Ship Train without mutating the user branch.
type EnqueueRequest struct {
	ItemID        string
	RepoRoot      string
	SessionID     string
	Branch        string
	BaseSHA       string
	MRIID         int64
	Priority      string
	DependsOn     []string
	Migration     *MigrationSpec
	RegenHookIDs  []string
	DeployTargets []string
	TouchedFiles  []string
}

// EnqueueShip pins an immutable refs/coord-broker/pinned/<item_id> ref (INV-NEVER-MUTATE-USER-BRANCH),
// auto-inserts migration_seq edges, detects irreversible Solo Barrier migrations, and enforces Kahn DAG acyclicity.
func (e *ShipEngine) EnqueueShip(ctx context.Context, req EnqueueRequest) (model.ShipItem, error) {
	if strings.TrimSpace(req.RepoRoot) == "" || strings.TrimSpace(req.Branch) == "" {
		return model.ShipItem{}, errors.New("repo_root and branch are required")
	}
	if strings.TrimSpace(req.ItemID) == "" {
		idHex, err := crypto.RandomHex(6)
		if err != nil {
			return model.ShipItem{}, err
		}
		req.ItemID = "ship-" + idHex
	}
	pinnedSHA, err := resolveRefSHA(ctx, req.RepoRoot, req.Branch)
	if err != nil {
		return model.ShipItem{}, fmt.Errorf("resolve branch %q: %w", req.Branch, err)
	}
	// Pin immutable ref without touching the user branch or any worktree.
	pinRef := PinnedRefPrefix + req.ItemID
	if err := updateRef(ctx, req.RepoRoot, pinRef, pinnedSHA); err != nil {
		return model.ShipItem{}, fmt.Errorf("pin ref %s: %w", pinRef, err)
	}

	priority := strings.TrimSpace(req.Priority)
	if priority == "" {
		priority = PriorityNormal
	}
	var migJSON json.RawMessage
	if req.Migration != nil {
		b, err := json.Marshal(req.Migration)
		if err != nil {
			return model.ShipItem{}, err
		}
		migJSON = b
		if req.Migration.IsSoloBarrier() {
			priority = PriorityMigrationBarrier
		}
	}
	regenJSON, _ := json.Marshal(nonNilSlice(req.RegenHookIDs))
	targetsJSON, _ := json.Marshal(nonNilSlice(req.DeployTargets))
	touchedJSON, _ := json.Marshal(nonNilSlice(req.TouchedFiles))
	now := e.now()

	item := model.ShipItem{
		ItemID:        req.ItemID,
		RepoRoot:      req.RepoRoot,
		SessionID:     req.SessionID,
		Branch:        req.Branch,
		PinnedSHA:     pinnedSHA,
		BaseSHA:       req.BaseSHA,
		MRIID:         req.MRIID,
		State:         StateQueued,
		Priority:      priority,
		MigrationSpec: migJSON,
		RegenHookIDs:  nonNilSlice(req.RegenHookIDs),
		DeployTargets: nonNilSlice(req.DeployTargets),
		TouchedFiles:  nonNilSlice(req.TouchedFiles),
		EnqueuedAt:    now,
		UpdatedAt:     now,
	}

	err = e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		// Load existing items & deps for DAG cycle check and migration_seq auto-edges.
		rows, err := conn.QueryContext(ctx,
			`SELECT item_id, migration_json FROM ship_items WHERE repo_root = ? AND state != ?`,
			req.RepoRoot, StateMerged)
		if err != nil {
			return err
		}
		type existingMig struct {
			id  string
			seq int
		}
		var nodeIDs []string
		var existingMigs []existingMig
		for rows.Next() {
			var id, ms string
			if err := rows.Scan(&id, &ms); err != nil {
				_ = rows.Close()
				return err
			}
			nodeIDs = append(nodeIDs, id)
			if m := parseMigrationSpec(json.RawMessage(ms)); m.Seq > 0 {
				existingMigs = append(existingMigs, existingMig{id: id, seq: m.Seq})
			}
		}
		_ = rows.Close()
		nodeIDs = append(nodeIDs, item.ItemID)

		depRows, err := conn.QueryContext(ctx, `SELECT item_id, depends_on_item_id, dep_kind FROM ship_deps`)
		if err != nil {
			return err
		}
		var allDeps []model.ShipDep
		for depRows.Next() {
			var d model.ShipDep
			if err := depRows.Scan(&d.ItemID, &d.DependsOnItemID, &d.DepKind); err != nil {
				_ = depRows.Close()
				return err
			}
			allDeps = append(allDeps, d)
		}
		_ = depRows.Close()

		newDeps := make([]model.ShipDep, 0, len(req.DependsOn))
		for _, depID := range req.DependsOn {
			depID = strings.TrimSpace(depID)
			if depID == "" {
				continue
			}
			d := model.ShipDep{ItemID: item.ItemID, DependsOnItemID: depID, DepKind: "explicit"}
			newDeps = append(newDeps, d)
			allDeps = append(allDeps, d)
		}

		// Auto-insert migration_seq edges so higher seq strictly waits for lower seq.
		if req.Migration != nil && req.Migration.Seq > 0 {
			for _, em := range existingMigs {
				if em.seq < req.Migration.Seq {
					d := model.ShipDep{ItemID: item.ItemID, DependsOnItemID: em.id, DepKind: "migration_seq"}
					newDeps = append(newDeps, d)
					allDeps = append(allDeps, d)
				} else if em.seq > req.Migration.Seq {
					d := model.ShipDep{ItemID: em.id, DependsOnItemID: item.ItemID, DepKind: "migration_seq"}
					newDeps = append(newDeps, d)
					allDeps = append(allDeps, d)
				}
			}
		}

		if err := CheckNoCycle(nodeIDs, allDeps); err != nil {
			return err
		}

		if _, err := conn.ExecContext(ctx, `
			INSERT INTO ship_items (
				item_id, repo_root, session_id, branch, pinned_sha, base_sha, mr_iid,
				state, priority, migration_json, regen_hooks_json, deploy_targets_json,
				live_proof_json, touched_files_json, train_id, ejection_count, fault_ticket_json,
				enqueued_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '{}', ?, '', 0, '', ?, ?)`,
			item.ItemID, item.RepoRoot, item.SessionID, item.Branch, item.PinnedSHA, item.BaseSHA, item.MRIID,
			item.State, item.Priority, string(migJSON), string(regenJSON), string(targetsJSON),
			string(touchedJSON), formatTime(now), formatTime(now),
		); err != nil {
			return err
		}

		for _, d := range newDeps {
			if _, err := conn.ExecContext(ctx, `
				INSERT OR IGNORE INTO ship_deps (item_id, depends_on_item_id, dep_kind) VALUES (?, ?, ?)`,
				d.ItemID, d.DependsOnItemID, d.DepKind,
			); err != nil {
				return err
			}
		}
		evPayload, _ := json.Marshal(map[string]any{"pinned_ref": pinRef, "pinned_sha": pinnedSHA, "priority": priority})
		return insertShipEventConn(ctx, conn, item.RepoRoot, "", item.ItemID, item.SessionID, "ITEM_ENQUEUED", evPayload, now)
	})
	if err != nil {
		return model.ShipItem{}, err
	}
	return item, nil
}

// GetItem fetches a ShipItem by ID.
func (e *ShipEngine) GetItem(ctx context.Context, itemID string) (model.ShipItem, error) {
	row := e.st.DB().QueryRowContext(ctx, `
		SELECT item_id, repo_root, session_id, branch, pinned_sha, base_sha, mr_iid,
		       state, priority, migration_json, regen_hooks_json, deploy_targets_json,
		       touched_files_json, train_id, ejection_count, fault_ticket_json, enqueued_at, updated_at
		FROM ship_items WHERE item_id = ?`, itemID)
	it, err := scanShipItem(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.ShipItem{}, store.ErrNotFound
	}
	return it, err
}

func scanShipItem(row interface{ Scan(...any) error }) (model.ShipItem, error) {
	var (
		it                                                model.ShipItem
		migStr, regenStr, targetStr, touchedStr, faultStr string
		enqStr, updStr                                    string
	)
	if err := row.Scan(
		&it.ItemID, &it.RepoRoot, &it.SessionID, &it.Branch, &it.PinnedSHA, &it.BaseSHA, &it.MRIID,
		&it.State, &it.Priority, &migStr, &regenStr, &targetStr,
		&touchedStr, &it.TrainID, &it.EjectionCount, &faultStr, &enqStr, &updStr,
	); err != nil {
		return model.ShipItem{}, err
	}
	if migStr != "" {
		it.MigrationSpec = json.RawMessage(migStr)
	}
	if faultStr != "" {
		it.FaultTicket = json.RawMessage(faultStr)
	}
	_ = json.Unmarshal([]byte(regenStr), &it.RegenHookIDs)
	_ = json.Unmarshal([]byte(targetStr), &it.DeployTargets)
	_ = json.Unmarshal([]byte(touchedStr), &it.TouchedFiles)
	it.EnqueuedAt, _ = parseTime(enqStr)
	it.UpdatedAt, _ = parseTime(updStr)
	return it, nil
}

// RecordDelay records a scheduling delay event for anti-starvation aging (>=2 -> AGED_HIGH slot 0).
func (e *ShipEngine) RecordDelay(ctx context.Context, repoRoot, itemID, reason string) error {
	payload, _ := json.Marshal(map[string]string{"reason": reason})
	return e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		return insertShipEventConn(ctx, conn, repoRoot, "", itemID, "", "ITEM_DELAYED", payload, e.now())
	})
}

// RecordExternalDrift records an external origin/main drift event (>=3 -> Solo Express).
func (e *ShipEngine) RecordExternalDrift(ctx context.Context, repoRoot, itemID, observedMainSHA string) error {
	payload, _ := json.Marshal(map[string]string{"observed_main_sha": observedMainSHA})
	return e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		return insertShipEventConn(ctx, conn, repoRoot, "", itemID, "", "ITEM_EXTERNAL_DRIFT", payload, e.now())
	})
}

// PlanNextBatch loads queued items, deps, and aging/drift stats and returns the next BatchPlan.
func (e *ShipEngine) PlanNextBatch(ctx context.Context, repoRoot string, maxBatch int) (BatchPlan, error) {
	rows, err := e.st.DB().QueryContext(ctx, `
		SELECT item_id, repo_root, session_id, branch, pinned_sha, base_sha, mr_iid,
		       state, priority, migration_json, regen_hooks_json, deploy_targets_json,
		       touched_files_json, train_id, ejection_count, fault_ticket_json, enqueued_at, updated_at
		FROM ship_items WHERE repo_root = ?`, repoRoot)
	if err != nil {
		return BatchPlan{}, err
	}
	var queued []model.ShipItem
	merged := make(map[string]bool)
	for rows.Next() {
		it, err := scanShipItem(rows)
		if err != nil {
			_ = rows.Close()
			return BatchPlan{}, err
		}
		if it.State == StateMerged {
			merged[it.ItemID] = true
			continue
		}
		if it.State == StateQueued {
			queued = append(queued, it)
		}
	}
	_ = rows.Close()

	depRows, err := e.st.DB().QueryContext(ctx, `SELECT item_id, depends_on_item_id, dep_kind FROM ship_deps`)
	if err != nil {
		return BatchPlan{}, err
	}
	var deps []model.ShipDep
	for depRows.Next() {
		var d model.ShipDep
		if err := depRows.Scan(&d.ItemID, &d.DependsOnItemID, &d.DepKind); err != nil {
			_ = depRows.Close()
			return BatchPlan{}, err
		}
		deps = append(deps, d)
	}
	_ = depRows.Close()

	statRows, err := e.st.DB().QueryContext(ctx, `
		SELECT item_id, event_type, COUNT(1)
		FROM ship_events
		WHERE repo_root = ? AND event_type IN ('ITEM_DELAYED', 'ITEM_EXTERNAL_DRIFT')
		GROUP BY item_id, event_type`, repoRoot)
	if err != nil {
		return BatchPlan{}, err
	}
	stats := make(map[string]ItemStats)
	for statRows.Next() {
		var id, evType string
		var cnt int
		if err := statRows.Scan(&id, &evType, &cnt); err != nil {
			_ = statRows.Close()
			return BatchPlan{}, err
		}
		st := stats[id]
		if evType == "ITEM_DELAYED" {
			st.DelayCount = cnt
		} else if evType == "ITEM_EXTERNAL_DRIFT" {
			st.ExternalDriftCount = cnt
		}
		stats[id] = st
	}
	_ = statRows.Close()

	return CoalesceBatch(queued, deps, merged, stats, e.now(), maxBatch)
}

// IntegrationResult holds the SHAs and tree OID produced by 2-layer detached integration.
type IntegrationResult struct {
	TrainID      string
	TrainBranch  string
	Layer1SHA    string
	TrainHeadSHA string
	FinalTreeOID string
	BaseMainSHA  string
	Epoch        int64
}

// BuildIntegrationTrain executes 2-layer ephemeral detached integration inside a temporary worktree:
//   - Layer 1: merges S_1..S_M source-only commits with Git attribution trailers
//   - Layer 2: optional single hermetic R_tip regen with SOURCE_DATE_EPOCH, TZ=UTC, LC_ALL=C and dual-run determinism check
// User branches and worktrees are NEVER mutated (INV-NEVER-MUTATE-USER-BRANCH).
func (e *ShipEngine) BuildIntegrationTrain(ctx context.Context, repoRoot string, batch []model.ShipItem, baseMainSHA string, regen RegenFn) (IntegrationResult, error) {
	if len(batch) == 0 {
		return IntegrationResult{}, errors.New("empty batch")
	}
	if strings.TrimSpace(baseMainSHA) == "" {
		var err error
		baseMainSHA, err = lsRemoteMainSHA(ctx, repoRoot, e.remote)
		if err != nil {
			return IntegrationResult{}, fmt.Errorf("resolve remote main: %w", err)
		}
	}
	if _, err := fetchMainRef(ctx, repoRoot, e.remote); err != nil {
		return IntegrationResult{}, fmt.Errorf("fetch remote main: %w", err)
	}

	tidHex, err := crypto.RandomHex(6)
	if err != nil {
		return IntegrationResult{}, err
	}
	trainID := "trn-" + tidHex
	trainBranch := "refs/coord-broker/trains/" + trainID
	now := e.now()

	tmpRoot, err := os.MkdirTemp("", "coord-train-*")
	if err != nil {
		return IntegrationResult{}, err
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	wtPath := filepath.Join(tmpRoot, "wt")
	if _, _, err := runGit(ctx, repoRoot, nil, "worktree", "add", "--detach", wtPath, baseMainSHA); err != nil {
		return IntegrationResult{}, fmt.Errorf("create detached train worktree: %w", err)
	}
	defer func() {
		_, _, _ = runGit(context.Background(), repoRoot, nil, "worktree", "remove", "--force", wtPath)
	}()

	epoch := now.Unix()
	gitEnv := []string{
		"GIT_AUTHOR_NAME=coord-ship-train",
		"GIT_AUTHOR_EMAIL=ship-train@coord-broker.local",
		"GIT_COMMITTER_NAME=coord-ship-train",
		"GIT_COMMITTER_EMAIL=ship-train@coord-broker.local",
		"SOURCE_DATE_EPOCH=" + strconv.FormatInt(epoch, 10),
		"TZ=UTC",
		"LC_ALL=C",
	}

	// Layer 1: integrate S_1..S_M source-only commits with attribution trailers.
	for _, it := range batch {
		pinRef := PinnedRefPrefix + it.ItemID
		srcSHA, err := resolveRefSHA(ctx, repoRoot, pinRef)
		if err != nil {
			srcSHA = it.PinnedSHA
		}
		msg := fmt.Sprintf("train(%s): integrate %s\n\nCoord-Item-ID: %s\nCoord-Session-ID: %s\nCoord-Source-SHA: %s\nCoord-Train-ID: %s",
			trainID, it.ItemID, it.ItemID, it.SessionID, srcSHA, trainID)
		if _, _, err := runGit(ctx, wtPath, gitEnv, "merge", "--no-ff", "--no-commit", srcSHA); err != nil {
			_, _, _ = runGit(ctx, wtPath, gitEnv, "merge", "--abort")
			return IntegrationResult{}, fmt.Errorf("%w: item=%s sha=%s: %v", ErrIntegrationConflict, it.ItemID, srcSHA, err)
		}
		if _, _, err := runGit(ctx, wtPath, gitEnv, "commit", "--allow-empty", "-m", msg); err != nil {
			return IntegrationResult{}, fmt.Errorf("commit layer1 %s: %w", it.ItemID, err)
		}
	}

	layer1SHA, err := resolveRefSHA(ctx, wtPath, "HEAD")
	if err != nil {
		return IntegrationResult{}, err
	}
	trainHeadSHA := layer1SHA

	// Layer 2: single hermetic R_tip regen with dual-run determinism check.
	if regen != nil {
		hermeticEnv := []string{
			"SOURCE_DATE_EPOCH=" + strconv.FormatInt(epoch, 10),
			"TZ=UTC",
			"LC_ALL=C",
		}
		// Run 1
		if err := regen(ctx, wtPath, hermeticEnv); err != nil {
			return IntegrationResult{}, fmt.Errorf("regen run 1 failed: %w", err)
		}
		if _, _, err := runGit(ctx, wtPath, gitEnv, "add", "-A"); err != nil {
			return IntegrationResult{}, err
		}
		tree1Out, _, err := runGit(ctx, wtPath, gitEnv, "write-tree")
		if err != nil {
			return IntegrationResult{}, err
		}
		tree1 := strings.TrimSpace(tree1Out)

		// Reset cleanly to layer1SHA and run 2 to verify determinism.
		if _, _, err := runGit(ctx, wtPath, gitEnv, "reset", "--hard", layer1SHA); err != nil {
			return IntegrationResult{}, err
		}
		if _, _, err := runGit(ctx, wtPath, gitEnv, "clean", "-fd"); err != nil {
			return IntegrationResult{}, err
		}
		if err := regen(ctx, wtPath, hermeticEnv); err != nil {
			return IntegrationResult{}, fmt.Errorf("regen run 2 failed: %w", err)
		}
		if _, _, err := runGit(ctx, wtPath, gitEnv, "add", "-A"); err != nil {
			return IntegrationResult{}, err
		}
		tree2Out, _, err := runGit(ctx, wtPath, gitEnv, "write-tree")
		if err != nil {
			return IntegrationResult{}, err
		}
		tree2 := strings.TrimSpace(tree2Out)
		if tree1 != tree2 {
			return IntegrationResult{}, fmt.Errorf("%w: run1=%s run2=%s", ErrNonDeterministicRegen, tree1, tree2)
		}

		layer1Tree, err := gitTreeOID(ctx, wtPath, layer1SHA)
		if err != nil {
			return IntegrationResult{}, err
		}
		if tree2 != layer1Tree {
			msg := fmt.Sprintf("train(%s): R_tip hermetic regen\n\nCoord-Layer: R_tip\nCoord-Train-ID: %s\nCoord-Source-Tip: %s",
				trainID, trainID, layer1SHA)
			if _, _, err := runGit(ctx, wtPath, gitEnv, "commit", "-m", msg); err != nil {
				return IntegrationResult{}, err
			}
			trainHeadSHA, err = resolveRefSHA(ctx, wtPath, "HEAD")
			if err != nil {
				return IntegrationResult{}, err
			}
		}
	}

	finalTreeOID, err := gitTreeOID(ctx, wtPath, trainHeadSHA)
	if err != nil {
		return IntegrationResult{}, err
	}
	if err := updateRef(ctx, repoRoot, trainBranch, trainHeadSHA); err != nil {
		return IntegrationResult{}, err
	}

	orderIDs := make([]string, 0, len(batch))
	for _, it := range batch {
		orderIDs = append(orderIDs, it.ItemID)
	}
	orderJSON, _ := json.Marshal(orderIDs)

	var trainEpoch int64
	err = e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		_ = conn.QueryRowContext(ctx, `SELECT COALESCE(MAX(epoch), 0) FROM ship_trains WHERE repo_root = ?`, repoRoot).Scan(&trainEpoch)
		trainEpoch++
		if _, err := conn.ExecContext(ctx, `
			INSERT INTO ship_trains (
				train_id, repo_root, epoch, base_main_sha, train_branch, train_head_sha,
				final_tree_oid, train_mr_iid, pipeline_id, image_digest, state,
				member_order_json, bisect_state_json, lease_owner, lease_expires_at,
				created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0, '', ?, ?, '', '', '', ?, ?)`,
			trainID, repoRoot, trainEpoch, baseMainSHA, trainBranch, trainHeadSHA,
			finalTreeOID, TrainReady, string(orderJSON), formatTime(now), formatTime(now),
		); err != nil {
			return err
		}
		for _, it := range batch {
			if _, err := conn.ExecContext(ctx,
				`UPDATE ship_items SET state = ?, train_id = ?, updated_at = ? WHERE item_id = ?`,
				StateInTrain, trainID, formatTime(now), it.ItemID,
			); err != nil {
				return err
			}
		}
		evPayload, _ := json.Marshal(map[string]any{"train_head_sha": trainHeadSHA, "final_tree_oid": finalTreeOID, "layer1_sha": layer1SHA})
		return insertShipEventConn(ctx, conn, repoRoot, trainID, "", "", "TRAIN_BUILT", evPayload, now)
	})
	if err != nil {
		return IntegrationResult{}, err
	}
	return IntegrationResult{
		TrainID:      trainID,
		TrainBranch:  trainBranch,
		Layer1SHA:    layer1SHA,
		TrainHeadSHA: trainHeadSHA,
		FinalTreeOID: finalTreeOID,
		BaseMainSHA:  baseMainSHA,
		Epoch:        trainEpoch,
	}, nil
}

// PromoteRequest supplies verified CI evidence and CAS base SHA for promotion.
type PromoteRequest struct {
	TrainID             string
	ExpectedBaseMainSHA string
	VerifiedTreeOID     string
	VerifiedExitCode    int
}

// PromoteTrain enforces INV-NO-UNVERIFIED-PROMOTE:
//   - VerifiedExitCode MUST be 0 (flaky_signatures NEVER exempts failure!)
//   - VerifiedTreeOID MUST equal train.FinalTreeOID
//   - Remote origin/main MUST still equal ExpectedBaseMainSHA (NO fast-rebase bypass!)
//   - Pushes atomically with --force-with-lease=refs/heads/main:<ExpectedBaseMainSHA>
func (e *ShipEngine) PromoteTrain(ctx context.Context, req PromoteRequest) error {
	if req.VerifiedExitCode != 0 {
		return fmt.Errorf("%w: exit_code=%d", ErrUnverifiedPromote, req.VerifiedExitCode)
	}
	var (
		repoRoot, baseMainSHA, trainHeadSHA, finalTreeOID, orderJSON, state string
	)
	err := e.st.DB().QueryRowContext(ctx, `
		SELECT repo_root, base_main_sha, train_head_sha, final_tree_oid, member_order_json, state
		FROM ship_trains WHERE train_id = ?`, req.TrainID,
	).Scan(&repoRoot, &baseMainSHA, &trainHeadSHA, &finalTreeOID, &orderJSON, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return store.ErrNotFound
	}
	if err != nil {
		return err
	}
	if state != TrainReady {
		return fmt.Errorf("train %s is in state %s, expected %s", req.TrainID, state, TrainReady)
	}
	if req.VerifiedTreeOID != finalTreeOID {
		return fmt.Errorf("%w: verified tree %s != train final tree %s", ErrUnverifiedPromote, req.VerifiedTreeOID, finalTreeOID)
	}
	if req.ExpectedBaseMainSHA == "" || req.ExpectedBaseMainSHA != baseMainSHA {
		return fmt.Errorf("%w: expected %s != train base %s", ErrBaseMainDrift, req.ExpectedBaseMainSHA, baseMainSHA)
	}

	var memberIDs []string
	_ = json.Unmarshal([]byte(orderJSON), &memberIDs)

	remoteMainSHA, err := lsRemoteMainSHA(ctx, repoRoot, e.remote)
	if err != nil {
		return fmt.Errorf("check remote main before promote: %w", err)
	}
	if remoteMainSHA != req.ExpectedBaseMainSHA {
		for _, id := range memberIDs {
			_ = e.RecordExternalDrift(ctx, repoRoot, id, remoteMainSHA)
		}
		return fmt.Errorf("%w: expected %s remote main is %s", ErrBaseMainDrift, req.ExpectedBaseMainSHA, remoteMainSHA)
	}

	leaseArg := fmt.Sprintf("--force-with-lease=refs/heads/main:%s", req.ExpectedBaseMainSHA)
	refSpec := fmt.Sprintf("%s:refs/heads/main", trainHeadSHA)
	if _, _, err := runGit(ctx, repoRoot, nil, "push", leaseArg, e.remote, refSpec); err != nil {
		// Re-check remote main to classify drift vs push error.
		if postSHA, lerr := lsRemoteMainSHA(ctx, repoRoot, e.remote); lerr == nil && postSHA != req.ExpectedBaseMainSHA {
			for _, id := range memberIDs {
				_ = e.RecordExternalDrift(ctx, repoRoot, id, postSHA)
			}
			return fmt.Errorf("%w: push rejected after main moved to %s", ErrBaseMainDrift, postSHA)
		}
		return fmt.Errorf("atomic CAS push failed: %w", err)
	}

	now := e.now()
	return e.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if _, err := conn.ExecContext(ctx,
			`UPDATE ship_trains SET state = ?, updated_at = ? WHERE train_id = ?`,
			TrainMerged, formatTime(now), req.TrainID,
		); err != nil {
			return err
		}
		for _, id := range memberIDs {
			if _, err := conn.ExecContext(ctx,
				`UPDATE ship_items SET state = ?, updated_at = ? WHERE item_id = ?`,
				StateMerged, formatTime(now), id,
			); err != nil {
				return err
			}
		}
		evPayload, _ := json.Marshal(map[string]any{"main_sha": trainHeadSHA, "tree_oid": finalTreeOID, "members": memberIDs})
		return insertShipEventConn(ctx, conn, repoRoot, req.TrainID, "", "", "TRAIN_PROMOTED", evPayload, now)
	})
}

func nonNilSlice(in []string) []string {
	if in == nil {
		return []string{}
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}
