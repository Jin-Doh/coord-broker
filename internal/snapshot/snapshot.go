package snapshot

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/Jin-Doh/coord-broker/internal/cow"
	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	// RollbackScopeLocal documents the strict boundary of local checkpoint restoration.
	RollbackScopeLocal = "local_worktree_and_local_sqlite_only"

	KindDelta            = "delta"
	KindShadowTree       = "shadow_tree"
	KindPreTakeover      = "pre_takeover"
	KindFailedQuarantine = "failed_quarantine"

	HealthUnknown    = "unknown"
	HealthGreen      = "green"
	HealthRed        = "red"
	HealthRolledBack = "rolled_back"

	DefaultMaxAutoRollbacks  = 2
	DefaultQuiescenceTimeout = time.Second
	DefaultCheckpointTTL     = 24 * time.Hour

	timeLayout = "2006-01-02T15:04:05.000000000Z"
)

var (
	// ErrWorktreeBusy indicates an active SQLite writer prevented safe in-place restore.
	ErrWorktreeBusy = errors.New("WORKTREE_BUSY: active SQLite writer detected; fall back to ForkCoWWorktree")
	// ErrRollbackLimitExceeded indicates max auto-rollbacks per green checkpoint was reached.
	ErrRollbackLimitExceeded = errors.New("ROLLBACK_LIMIT_EXCEEDED: max auto-rollbacks reached for checkpoint")
	// ErrSharedWorktree indicates another active session shares the same worktree path.
	ErrSharedWorktree = errors.New("SHARED_WORKTREE: another active session shares this worktree")
	// ErrPushedHeadProtected prevents rewinding a HEAD commit already pushed to a remote branch.
	ErrPushedHeadProtected = errors.New("PUSHED_HEAD_PROTECTED: current HEAD is already pushed to remote")
	// ErrCheckpointNotFound indicates the requested checkpoint record does not exist.
	ErrCheckpointNotFound = errors.New("CHECKPOINT_NOT_FOUND")
	// ErrKillSwitchActive rejects execution verdicts while KILL_SWITCH or SAFE_HALT is active.
	ErrKillSwitchActive = errors.New("KILL_SWITCH_ACTIVE: verdict rejected while kill switch is engaged")
	// ErrInvalidVerdict indicates a policy verdict failed signature, expiry, decision, or binding checks.
	ErrInvalidVerdict = errors.New("INVALID_VERDICT")
	// ErrNonceReplayed indicates a verdict nonce was already consumed.
	ErrNonceReplayed = errors.New("NONCE_REPLAYED: verdict nonce already consumed")
)

// Config configures a snapshot Manager.
type Config struct {
	Store             *store.Store
	BaseDir           string
	MaxBytes          int64
	MinFreeBytes      uint64
	MaxAutoRollbacks  int
	QuiescenceTimeout time.Duration
	CheckpointTTL     time.Duration
	Now               func() time.Time
}

// DBBackupEntry records one WAL-safe VACUUM INTO SQLite backup inside a checkpoint.
type DBBackupEntry struct {
	RelPath    string `json:"rel_path"`
	BackupPath string `json:"backup_path"`
	SizeBytes  int64  `json:"size_bytes"`
}

type deltaManifest struct {
	Files  []string `json:"files"`
	Absent []string `json:"absent,omitempty"`
}

// CreateCheckpointOpts configures CreateCheckpoint.
type CreateCheckpointOpts struct {
	SessionID      string
	RepoRoot       string
	WorktreePath   string
	ParentCkptID   string
	Kind           string
	TriggerTool    string
	TriggerCmdHash string
	TouchedPaths   []string
	UseShadowTree  bool
	Pinned         bool
}

// RestoreOpts configures RestoreCheckpoint.
type RestoreOpts struct {
	AllowShared     bool
	AllowPushedHead bool
	Reason          string
}

// RestoreResult summarizes a completed in-place restore.
type RestoreResult struct {
	RestoredCkptID    string `json:"restored_ckpt_id"`
	QuarantinedCkptID string `json:"quarantined_ckpt_id"`
	RestoredFiles     int    `json:"restored_files"`
	RestoredDBs       int    `json:"restored_dbs"`
	RollbackScope     string `json:"rollback_scope"`
}

// ForkResult summarizes a CoW fork created without mutating the original worktree.
type ForkResult struct {
	ForkDir          string `json:"fork_dir"`
	Branch           string `json:"branch"`
	SourceCkptID     string `json:"source_ckpt_id"`
	PreserveDiffPath string `json:"preserve_diff_path,omitempty"`
}

// Manager coordinates local CoW/shadow-tree checkpoints, WAL-safe SQLite backups,
// guarded rollback, CoW forking, and migration state export.
type Manager struct {
	st                *store.Store
	baseDir           string
	maxBytes          int64
	minFreeBytes      uint64
	maxAutoRollbacks  int
	quiescenceTimeout time.Duration
	checkpointTTL     time.Duration
	now               func() time.Time
}

// NewManager creates a snapshot Manager and ensures BaseDir subdirectories exist.
func NewManager(cfg Config) (*Manager, error) {
	if cfg.Store == nil || cfg.Store.DB() == nil {
		return nil, errors.New("snapshot: Store is required")
	}
	baseDir := strings.TrimSpace(cfg.BaseDir)
	if baseDir == "" {
		return nil, errors.New("snapshot: BaseDir is required")
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = cow.DefaultRingQuotaBytes
	}
	if cfg.MinFreeBytes == 0 {
		cfg.MinFreeBytes = cow.DefaultMinFreeBytes
	}
	if cfg.MaxAutoRollbacks <= 0 {
		cfg.MaxAutoRollbacks = DefaultMaxAutoRollbacks
	}
	if cfg.QuiescenceTimeout <= 0 {
		cfg.QuiescenceTimeout = DefaultQuiescenceTimeout
	}
	if cfg.CheckpointTTL <= 0 {
		cfg.CheckpointTTL = DefaultCheckpointTTL
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now().UTC() }
	}
	for _, sub := range []string{"ckpts", "forks"} {
		if err := os.MkdirAll(filepath.Join(baseDir, sub), 0o700); err != nil {
			return nil, fmt.Errorf("snapshot: create %s dir: %w", sub, err)
		}
	}
	return &Manager{
		st:                cfg.Store,
		baseDir:           baseDir,
		maxBytes:          cfg.MaxBytes,
		minFreeBytes:      cfg.MinFreeBytes,
		maxAutoRollbacks:  cfg.MaxAutoRollbacks,
		quiescenceTimeout: cfg.QuiescenceTimeout,
		checkpointTTL:     cfg.CheckpointTTL,
		now:               cfg.Now,
	}, nil
}

func (m *Manager) ckptsDir() string { return filepath.Join(m.baseDir, "ckpts") }
func (m *Manager) forksDir() string { return filepath.Join(m.baseDir, "forks") }

// CreateCheckpoint captures a local CoW delta checkpoint (Fast Path A) and optionally
// a zero-pollution shadow git write-tree (Fast Path B), plus WAL-safe SQLite VACUUM INTO
// backups for all *.db files in WorktreePath.
func (m *Manager) CreateCheckpoint(ctx context.Context, opts CreateCheckpointOpts) (model.CheckpointRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(opts.SessionID) == "" || strings.TrimSpace(opts.WorktreePath) == "" {
		return model.CheckpointRecord{}, errors.New("snapshot: SessionID and WorktreePath are required")
	}
	if err := cow.CheckDiskQuota(m.baseDir, m.minFreeBytes); err != nil {
		return model.CheckpointRecord{}, err
	}

	wtAbs, err := filepath.Abs(opts.WorktreePath)
	if err != nil {
		return model.CheckpointRecord{}, fmt.Errorf("snapshot: abs WorktreePath: %w", err)
	}
	if opts.RepoRoot == "" {
		opts.RepoRoot = wtAbs
	}
	if opts.Kind == "" {
		if opts.UseShadowTree {
			opts.Kind = KindShadowTree
		} else {
			opts.Kind = KindDelta
		}
	}

	randID, err := crypto.RandomHex(6)
	if err != nil {
		return model.CheckpointRecord{}, err
	}
	now := m.now().UTC()
	ckptID := fmt.Sprintf("ckpt-%d-%s", now.UnixNano(), randID)
	ckptDir := filepath.Join(m.ckptsDir(), ckptID)
	cowDir := filepath.Join(ckptDir, "cow")
	dbDir := filepath.Join(ckptDir, "dbs")
	if err := os.MkdirAll(cowDir, 0o700); err != nil {
		return model.CheckpointRecord{}, fmt.Errorf("snapshot: mkdir cow dir: %w", err)
	}

	headSHA, branch := gitHeadAndBranch(ctx, wtAbs)

	// Fast Path A: selective CoW clonefile delta of touched/dirty files.
	targetPaths := normalizeRelList(opts.TouchedPaths)
	if len(targetPaths) == 0 {
		targetPaths = gitDirtyFiles(ctx, wtAbs)
	}
	var manifest deltaManifest
	var clonedBytes int64
	for _, rel := range targetPaths {
		src, sErr := cow.SafeExtractPath(wtAbs, rel)
		if sErr != nil {
			continue
		}
		fi, lErr := os.Lstat(src)
		if errors.Is(lErr, os.ErrNotExist) {
			manifest.Absent = append(manifest.Absent, rel)
			continue
		}
		if lErr != nil || !fi.Mode().IsRegular() {
			continue
		}
		if m.maxBytes > 0 && (fi.Size() > m.maxBytes || clonedBytes+fi.Size() > m.maxBytes) {
			_ = os.RemoveAll(ckptDir)
			return model.CheckpointRecord{}, fmt.Errorf("snapshot: budget exceeded before cloning %q (%d bytes, max %d)", rel, fi.Size(), m.maxBytes)
		}
		dst, dErr := cow.SafeExtractPath(cowDir, rel)
		if dErr != nil {
			continue
		}
		if err := cow.CloneFile(src, dst); err != nil {
			_ = os.RemoveAll(ckptDir)
			return model.CheckpointRecord{}, fmt.Errorf("snapshot: clone %q: %w", rel, err)
		}
		clonedBytes += fi.Size()
		manifest.Files = append(manifest.Files, rel)
	}
	manBytes, _ := json.Marshal(manifest)
	_ = os.WriteFile(filepath.Join(ckptDir, "manifest.json"), manBytes, 0o600)

	// Fast Path B: zero-pollution shadow git write-tree using CopyStableGitIndex.
	var shadowTreeSHA, stagedTreeSHA string
	if opts.UseShadowTree && isGitWorktree(ctx, wtAbs) {
		var shErr error
		stagedTreeSHA, shadowTreeSHA, shErr = createShadowTree(ctx, wtAbs, ckptDir, targetPaths)
		if shErr != nil {
			_ = os.RemoveAll(ckptDir)
			return model.CheckpointRecord{}, fmt.Errorf("snapshot: shadow tree: %w", shErr)
		}
	}

	// WAL-safe SQLite backups via VACUUM INTO for *.db files in worktree.
	dbBackups, err := backupSQLiteDBs(ctx, wtAbs, dbDir)
	if err != nil {
		_ = os.RemoveAll(ckptDir)
		return model.CheckpointRecord{}, err
	}
	dbBackupsJSON, _ := json.Marshal(dbBackups)
	if len(dbBackups) == 0 {
		dbBackupsJSON = json.RawMessage("[]")
	}

	estBytes, _ := cow.DirSizeBytes(ckptDir)

	rec := model.CheckpointRecord{
		CkptID:         ckptID,
		SessionID:      opts.SessionID,
		RepoRoot:       opts.RepoRoot,
		WorktreePath:   wtAbs,
		ParentCkptID:   opts.ParentCkptID,
		Kind:           opts.Kind,
		TriggerTool:    opts.TriggerTool,
		TriggerCmdHash: opts.TriggerCmdHash,
		GitHeadSHA:     headSHA,
		GitBranch:      branch,
		ShadowTreeSHA:  shadowTreeSHA,
		StagedTreeSHA:  stagedTreeSHA,
		CoWDir:         cowDir,
		DBBackups:      dbBackupsJSON,
		HealthState:    HealthUnknown,
		RollbackScope:  RollbackScopeLocal,
		Pinned:         opts.Pinned,
		BytesEstimated: estBytes,
		CreatedAt:      now,
		ExpiresAt:      now.Add(m.checkpointTTL),
	}

	if err := m.insertCheckpoint(ctx, rec); err != nil {
		_ = os.RemoveAll(ckptDir)
		return model.CheckpointRecord{}, err
	}

	m.runGC(ctx, ckptID)
	return rec, nil
}

// GetCheckpoint loads one checkpoint record by ID.
func (m *Manager) GetCheckpoint(ctx context.Context, ckptID string) (model.CheckpointRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	row := m.st.DB().QueryRowContext(ctx, `
		SELECT ckpt_id, session_id, repo_root, worktree_path, parent_ckpt_id, kind,
		       trigger_tool, trigger_cmd_hash, git_head_sha, git_branch, shadow_tree_sha,
		       staged_tree_sha, cow_dir, db_backups_json, health_state, health_probe_cmd,
		       rollback_scope, pinned, bytes_estimated, created_at, expires_at
		FROM checkpoints WHERE ckpt_id = ?`, ckptID)
	return scanCheckpoint(row)
}

// PromoteGreen marks ckptID as a pinned green recovery point.
func (m *Manager) PromoteGreen(ckptID, probeCmd string) error {
	ctx := context.Background()
	res, err := m.st.DB().ExecContext(ctx, `
		UPDATE checkpoints
		SET health_state = ?, health_probe_cmd = ?, pinned = 1
		WHERE ckpt_id = ?`,
		HealthGreen, probeCmd, ckptID)
	if err != nil {
		return fmt.Errorf("snapshot: promote green %s: %w", ckptID, err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrCheckpointNotFound
	}
	return nil
}

// LatestGreenCheckpoint returns the most recently created green checkpoint for sessionID.
func (m *Manager) LatestGreenCheckpoint(sessionID string) (model.CheckpointRecord, error) {
	ctx := context.Background()
	row := m.st.DB().QueryRowContext(ctx, `
		SELECT ckpt_id, session_id, repo_root, worktree_path, parent_ckpt_id, kind,
		       trigger_tool, trigger_cmd_hash, git_head_sha, git_branch, shadow_tree_sha,
		       staged_tree_sha, cow_dir, db_backups_json, health_state, health_probe_cmd,
		       rollback_scope, pinned, bytes_estimated, created_at, expires_at
		FROM checkpoints
		WHERE session_id = ? AND health_state = ?
		ORDER BY created_at DESC LIMIT 1`, sessionID, HealthGreen)
	return scanCheckpoint(row)
}

// RestoreCheckpoint safely restores a checkpoint in place without ever renaming the worktree root.
// It checks rollback limits, sibling worktree sharing, pushed HEAD protection, runs a SQLite
// BEGIN EXCLUSIVE quiescence probe (returning ErrWorktreeBusy on contention), quarantines the
// broken state as failed_quarantine, and then atomically replaces individual files.
func (m *Manager) RestoreCheckpoint(ctx context.Context, sessionID, ckptID string, opts RestoreOpts) (RestoreResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	target, err := m.GetCheckpoint(ctx, ckptID)
	if err != nil {
		return RestoreResult{}, err
	}

	// 1. Auto-rollback cap per green checkpoint.
	rbCount, err := m.rollbackCount(ctx, ckptID)
	if err != nil {
		return RestoreResult{}, err
	}
	if rbCount >= m.maxAutoRollbacks {
		return RestoreResult{}, fmt.Errorf("%w: %s already rolled back %d time(s) (max %d)",
			ErrRollbackLimitExceeded, ckptID, rbCount, m.maxAutoRollbacks)
	}

	// 2. Sibling worktree sharing guard.
	if !opts.AllowShared {
		sharedBy, err := m.findSharingSibling(ctx, sessionID, target.WorktreePath)
		if err != nil {
			return RestoreResult{}, err
		}
		if sharedBy != "" {
			return RestoreResult{}, fmt.Errorf("%w: session %s also uses %s", ErrSharedWorktree, sharedBy, target.WorktreePath)
		}
	}

	// 3. Pushed HEAD protection.
	if !opts.AllowPushedHead && target.GitHeadSHA != "" && isGitWorktree(ctx, target.WorktreePath) {
		curHead, _ := gitHeadAndBranch(ctx, target.WorktreePath)
		if curHead != "" && curHead != target.GitHeadSHA && isHeadPushed(ctx, target.WorktreePath) {
			return RestoreResult{}, fmt.Errorf("%w: head %s is pushed (target %s)", ErrPushedHeadProtected, curHead, target.GitHeadSHA)
		}
	}

	// 4. SQLite quiescence probe (BEGIN EXCLUSIVE with timeout).
	var dbBackups []DBBackupEntry
	if len(target.DBBackups) > 0 {
		_ = json.Unmarshal(target.DBBackups, &dbBackups)
	}
	if err := m.probeSQLiteQuiescence(ctx, target.WorktreePath, dbBackups); err != nil {
		return RestoreResult{}, err
	}

	// 5. Quarantine broken current state as failed_quarantine with redacted diff.
	qCkpt, err := m.CreateCheckpoint(ctx, CreateCheckpointOpts{
		SessionID:    sessionID,
		RepoRoot:     target.RepoRoot,
		WorktreePath: target.WorktreePath,
		ParentCkptID: target.CkptID,
		Kind:         KindFailedQuarantine,
		TriggerTool:  "restore_quarantine",
		Pinned:       true,
	})
	if err != nil {
		return RestoreResult{}, fmt.Errorf("snapshot: quarantine broken state: %w", err)
	}
	qDir := filepath.Dir(qCkpt.CoWDir)
	writeRedactedDiff(ctx, target.WorktreePath, target.GitHeadSHA, filepath.Join(qDir, "preserve.diff"))

	// 6. In-place individual file restoration (NEVER os.Rename the worktree root!).
	restoredFiles := 0
	var manifest deltaManifest
	manPath := filepath.Join(filepath.Dir(target.CoWDir), "manifest.json")
	if b, rErr := os.ReadFile(manPath); rErr == nil {
		_ = json.Unmarshal(b, &manifest)
	}
	for _, rel := range manifest.Files {
		src, sErr := cow.SafeExtractPath(target.CoWDir, rel)
		if sErr != nil {
			continue
		}
		dst, dErr := cow.SafeExtractPath(target.WorktreePath, rel)
		if dErr != nil {
			return RestoreResult{}, dErr
		}
		if err := atomicCloneReplace(src, dst); err != nil {
			return RestoreResult{}, fmt.Errorf("snapshot: restore file %q: %w", rel, err)
		}
		restoredFiles++
	}
	for _, rel := range manifest.Absent {
		dst, dErr := cow.SafeExtractPath(target.WorktreePath, rel)
		if dErr == nil {
			_ = os.Remove(dst)
		}
	}

	// 7. Restore SQLite backups and clear stale WAL/SHM sidecars.
	restoredDBs := 0
	for _, entry := range dbBackups {
		dst, dErr := cow.SafeExtractPath(target.WorktreePath, entry.RelPath)
		if dErr != nil {
			return RestoreResult{}, dErr
		}
		if err := atomicCloneReplace(entry.BackupPath, dst); err != nil {
			return RestoreResult{}, fmt.Errorf("snapshot: restore db %q: %w", entry.RelPath, err)
		}
		_ = os.Remove(dst + "-wal")
		_ = os.Remove(dst + "-shm")
		restoredDBs++
	}

	_ = m.recordRollback(ctx, target.CkptID)

	return RestoreResult{
		RestoredCkptID:    target.CkptID,
		QuarantinedCkptID: qCkpt.CkptID,
		RestoredFiles:     restoredFiles,
		RestoredDBs:       restoredDBs,
		RollbackScope:     RollbackScopeLocal,
	}, nil
}

// ForkCoWWorktree creates an isolated CoW worktree fork on newBranch and overlays the
// checkpoint state, writing a secret-redacted preserve.diff from wtPath.
func (m *Manager) ForkCoWWorktree(ctx context.Context, wtPath, ckptID, newBranch string) (ForkResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	target, err := m.GetCheckpoint(ctx, ckptID)
	if err != nil {
		return ForkResult{}, err
	}
	if strings.TrimSpace(newBranch) == "" {
		newBranch = "coord-fork-" + ckptID
	}
	randSuffix, err := crypto.RandomHex(4)
	if err != nil {
		return ForkResult{}, err
	}
	forkDir := filepath.Join(m.forksDir(), fmt.Sprintf("%s-%s", ckptID, randSuffix))
	diffPath := forkDir + ".diff"

	wtAbs, err := filepath.Abs(wtPath)
	if err != nil {
		return ForkResult{}, fmt.Errorf("snapshot: abs wtPath: %w", err)
	}
	writeRedactedDiff(ctx, wtAbs, target.GitHeadSHA, diffPath)

	if isGitWorktree(ctx, wtAbs) {
		baseRef := target.GitHeadSHA
		if baseRef == "" {
			baseRef = "HEAD"
		}
		if _, stderr, code, wtErr := runGit(ctx, wtAbs, "worktree", "add", "-b", newBranch, forkDir, baseRef); wtErr != nil && code != 0 {
			return ForkResult{}, fmt.Errorf("snapshot: git worktree add failed: %s", strings.TrimSpace(string(stderr)))
		}
	} else {
		if err := cow.CloneDir(ctx, wtAbs, forkDir, cow.CloneOpts{
			ExcludeNames: map[string]bool{".git": true},
			MinFreeBytes: m.minFreeBytes,
		}); err != nil {
			return ForkResult{}, fmt.Errorf("snapshot: cow clone fork: %w", err)
		}
	}

	// Overlay checkpoint delta files & DB backups into the isolated fork.
	var manifest deltaManifest
	manPath := filepath.Join(filepath.Dir(target.CoWDir), "manifest.json")
	if b, rErr := os.ReadFile(manPath); rErr == nil {
		_ = json.Unmarshal(b, &manifest)
		for _, rel := range manifest.Files {
			src, sErr := cow.SafeExtractPath(target.CoWDir, rel)
			if sErr != nil {
				continue
			}
			dst, dErr := cow.SafeExtractPath(forkDir, rel)
			if dErr != nil {
				continue
			}
			if err := atomicCloneReplace(src, dst); err != nil {
				return ForkResult{}, err
			}
		}
	}
	var dbBackups []DBBackupEntry
	if len(target.DBBackups) > 0 {
		_ = json.Unmarshal(target.DBBackups, &dbBackups)
		for _, entry := range dbBackups {
			dst, dErr := cow.SafeExtractPath(forkDir, entry.RelPath)
			if dErr != nil {
				continue
			}
			if err := atomicCloneReplace(entry.BackupPath, dst); err != nil {
				return ForkResult{}, err
			}
		}
	}

	return ForkResult{
		ForkDir:          forkDir,
		Branch:           newBranch,
		SourceCkptID:     target.CkptID,
		PreserveDiffPath: diffPath,
	}, nil
}

// ExportMigrationState builds a MigrationStatePacket for transferring verified state
// from a stuck or rotted session to a clean successor.
func (m *Manager) ExportMigrationState(ctx context.Context, sessionID string) (model.MigrationStatePacket, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	pkt := model.MigrationStatePacket{
		SessionID: sessionID,
	}

	if green, err := m.LatestGreenCheckpoint(sessionID); err == nil {
		pkt.LastGreenCkptID = green.CkptID
		pkt.ShadowTreeSHA = green.ShadowTreeSHA
	}

	row := m.st.DB().QueryRowContext(ctx, `
		SELECT ckpt_id, cow_dir, shadow_tree_sha
		FROM checkpoints
		WHERE session_id = ? AND kind = ?
		ORDER BY created_at DESC LIMIT 1`, sessionID, KindFailedQuarantine)
	var qID, qCowDir, qTree string
	if err := row.Scan(&qID, &qCowDir, &qTree); err == nil {
		pkt.QuarantinedCkptID = qID
		if pkt.ShadowTreeSHA == "" {
			pkt.ShadowTreeSHA = qTree
		}
		dp := filepath.Join(filepath.Dir(qCowDir), "preserve.diff")
		if _, sErr := os.Stat(dp); sErr == nil {
			pkt.PreserveDiffPath = dp
		}
	}

	rows, err := m.st.DB().QueryContext(ctx, `
		SELECT DISTINCT error_sig
		FROM tool_executions
		WHERE session_id = ? AND exit_code != 0 AND error_sig != ''
		ORDER BY error_sig ASC LIMIT 32`, sessionID)
	if err == nil {
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var sig string
			if sErr := rows.Scan(&sig); sErr == nil {
				pkt.BannedErrorSigs = append(pkt.BannedErrorSigs, sig)
			}
		}
	}

	var md strings.Builder
	fmt.Fprintf(&md, "## Migration Post-Mortem (%s)\n", sessionID)
	if pkt.LastGreenCkptID != "" {
		fmt.Fprintf(&md, "- Last green checkpoint: `%s`\n", pkt.LastGreenCkptID)
	}
	if pkt.QuarantinedCkptID != "" {
		fmt.Fprintf(&md, "- Quarantined checkpoint: `%s`\n", pkt.QuarantinedCkptID)
	}
	if pkt.PreserveDiffPath != "" {
		fmt.Fprintf(&md, "- Preserved diff (redacted): `%s`\n", pkt.PreserveDiffPath)
	}
	if len(pkt.BannedErrorSigs) > 0 {
		md.WriteString("- Banned error signatures:\n")
		for _, sig := range pkt.BannedErrorSigs {
			fmt.Fprintf(&md, "  - `%s`\n", sig)
		}
	}
	pkt.PostMortemMarkdown = crypto.RedactString(md.String())
	return pkt, nil
}

// VerifyExecVerdict verifies KILL_SWITCH status, Ed25519 signature, expiration, strict
// field binding (sessionID, cwd, astHash), and atomically consumes the single-use nonce
// in consumed_nonces.
func VerifyExecVerdict(st *store.Store, operatorPub ed25519.PublicKey, v model.SignedPolicyVerdict, sessionID, cwd, astHash string, now time.Time) error {
	if st == nil || st.DB() == nil {
		return errors.New("snapshot: store is required")
	}
	if len(operatorPub) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: invalid operator public key", ErrInvalidVerdict)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	ctx := context.Background()

	// 1. Check KILL_SWITCH / SAFE_HALT flags.
	if engaged, reason := isKillSwitchActive(ctx, st.DB()); engaged {
		return fmt.Errorf("%w: %s", ErrKillSwitchActive, reason)
	}

	// 2. Check decision, timestamps, and strict field binding.
	if v.Decision != "allow_once" {
		return fmt.Errorf("%w: decision %q does not authorize execution", ErrInvalidVerdict, v.Decision)
	}
	if v.Nonce == "" {
		return fmt.Errorf("%w: missing nonce", ErrInvalidVerdict)
	}
	if v.ExpiresAt.IsZero() || !now.Before(v.ExpiresAt) {
		return fmt.Errorf("%w: verdict expired at %s", ErrInvalidVerdict, v.ExpiresAt.Format(time.RFC3339))
	}
	if !v.IssuedAt.IsZero() && v.IssuedAt.After(now.Add(30*time.Second)) {
		return fmt.Errorf("%w: verdict issued in the future", ErrInvalidVerdict)
	}
	if v.SessionID != sessionID {
		return fmt.Errorf("%w: session mismatch (%q != %q)", ErrInvalidVerdict, v.SessionID, sessionID)
	}
	if filepath.Clean(v.Cwd) != filepath.Clean(cwd) {
		return fmt.Errorf("%w: cwd mismatch (%q != %q)", ErrInvalidVerdict, v.Cwd, cwd)
	}
	if v.CanonicalASTHash != astHash || astHash == "" {
		return fmt.Errorf("%w: ast hash mismatch", ErrInvalidVerdict)
	}

	// 3. Verify Ed25519 signature over canonical payload without Ed25519Sig.
	unsigned := v
	unsigned.Ed25519Sig = ""
	if !crypto.VerifyCanonical(operatorPub, unsigned, v.Ed25519Sig) {
		return fmt.Errorf("%w: ed25519 signature verification failed", ErrInvalidVerdict)
	}

	// 4. Atomic single-use nonce consumption in consumed_nonces.
	res, err := st.DB().ExecContext(ctx, `
		INSERT OR IGNORE INTO consumed_nonces (nonce, purpose, consumed_at, expires_at)
		VALUES (?, 'exec_verdict', ?, ?)`,
		v.Nonce, now.UTC().Format(timeLayout), v.ExpiresAt.UTC().Format(timeLayout),
	)
	if err != nil {
		return fmt.Errorf("snapshot: consume nonce: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNonceReplayed
	}
	return nil
}

func isKillSwitchActive(ctx context.Context, db *sql.DB) (bool, string) {
	rows, err := db.QueryContext(ctx, `
		SELECT key, value FROM daemon_flags
		WHERE key IN ('kill_switch_state', 'KILL_SWITCH', 'kill_switch', 'kill_switch_level', 'SAFE_HALT', 'safe_halt')`)
	if err != nil {
		return true, "daemon_flags unreadable: " + err.Error()
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			continue
		}
		tv := strings.TrimSpace(v)
		low := strings.ToLower(tv)
		if tv == "" || tv == "0" || low == "false" || low == "off" || low == "none" {
			continue
		}
		if strings.HasPrefix(tv, "{") {
			var ks model.KillSwitchState
			if json.Unmarshal([]byte(tv), &ks) == nil {
				if ks.Level > 0 || ks.SafeHalt {
					return true, fmt.Sprintf("%s(level=%d,safe_halt=%v)", k, ks.Level, ks.SafeHalt)
				}
				continue
			}
		}
		if n, err := strconv.Atoi(tv); err == nil {
			if n > 0 {
				return true, fmt.Sprintf("%s=%d", k, n)
			}
			continue
		}
		return true, fmt.Sprintf("%s=%s", k, tv)
	}
	return false, ""
}

func (m *Manager) insertCheckpoint(ctx context.Context, rec model.CheckpointRecord) error {
	pinned := 0
	if rec.Pinned {
		pinned = 1
	}
	dbJSON := string(rec.DBBackups)
	if dbJSON == "" {
		dbJSON = "[]"
	}
	_, err := m.st.DB().ExecContext(ctx, `
		INSERT INTO checkpoints (
			ckpt_id, session_id, repo_root, worktree_path, parent_ckpt_id, kind,
			trigger_tool, trigger_cmd_hash, git_head_sha, git_branch, shadow_tree_sha,
			staged_tree_sha, cow_dir, db_backups_json, health_state, health_probe_cmd,
			rollback_scope, pinned, bytes_estimated, created_at, expires_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.CkptID, rec.SessionID, rec.RepoRoot, rec.WorktreePath, rec.ParentCkptID, rec.Kind,
		rec.TriggerTool, rec.TriggerCmdHash, rec.GitHeadSHA, rec.GitBranch, rec.ShadowTreeSHA,
		rec.StagedTreeSHA, rec.CoWDir, dbJSON, rec.HealthState, rec.HealthProbeCmd,
		rec.RollbackScope, pinned, rec.BytesEstimated,
		rec.CreatedAt.UTC().Format(timeLayout), rec.ExpiresAt.UTC().Format(timeLayout),
	)
	if err != nil {
		return fmt.Errorf("snapshot: insert checkpoint %s: %w", rec.CkptID, err)
	}
	return nil
}

func scanCheckpoint(row interface{ Scan(...any) error }) (model.CheckpointRecord, error) {
	var (
		rec        model.CheckpointRecord
		dbJSON     string
		pinned     int
		createdStr string
		expiresStr string
	)
	if err := row.Scan(
		&rec.CkptID, &rec.SessionID, &rec.RepoRoot, &rec.WorktreePath, &rec.ParentCkptID, &rec.Kind,
		&rec.TriggerTool, &rec.TriggerCmdHash, &rec.GitHeadSHA, &rec.GitBranch, &rec.ShadowTreeSHA,
		&rec.StagedTreeSHA, &rec.CoWDir, &dbJSON, &rec.HealthState, &rec.HealthProbeCmd,
		&rec.RollbackScope, &pinned, &rec.BytesEstimated, &createdStr, &expiresStr,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.CheckpointRecord{}, ErrCheckpointNotFound
		}
		return model.CheckpointRecord{}, err
	}
	rec.Pinned = pinned != 0
	rec.DBBackups = json.RawMessage(dbJSON)
	rec.CreatedAt, _ = time.Parse(time.RFC3339Nano, createdStr)
	rec.ExpiresAt, _ = time.Parse(time.RFC3339Nano, expiresStr)
	return rec, nil
}

func (m *Manager) rollbackCount(ctx context.Context, ckptID string) (int, error) {
	var qCount int
	if err := m.st.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM checkpoints WHERE parent_ckpt_id = ? AND kind = ?`,
		ckptID, KindFailedQuarantine).Scan(&qCount); err != nil {
		return 0, fmt.Errorf("snapshot: count rollbacks for %s: %w", ckptID, err)
	}
	return qCount, nil
}

func (m *Manager) recordRollback(ctx context.Context, ckptID string) error {
	key := "rollback_count:" + ckptID
	var cur int
	var val string
	if err := m.st.DB().QueryRowContext(ctx, `SELECT value FROM daemon_flags WHERE key = ?`, key).Scan(&val); err == nil {
		cur, _ = strconv.Atoi(val)
	}
	_, err := m.st.DB().ExecContext(ctx, `
		INSERT INTO daemon_flags (key, value, updated_at) VALUES (?, ?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
		key, strconv.Itoa(cur+1), m.now().UTC().Format(timeLayout))
	return err
}

func (m *Manager) findSharingSibling(ctx context.Context, sessionID, wtPath string) (string, error) {
	cleanWT := filepath.Clean(wtPath)
	rows, err := m.st.DB().QueryContext(ctx,
		`SELECT session_id, worktree_path FROM sessions WHERE session_id != ? AND status != ?`,
		sessionID, model.StatusDone)
	if err != nil {
		return "", err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var sid, swt string
		if err := rows.Scan(&sid, &swt); err != nil {
			continue
		}
		if swt != "" && filepath.Clean(swt) == cleanWT {
			return sid, nil
		}
	}
	return "", nil
}

func (m *Manager) probeSQLiteQuiescence(ctx context.Context, wtPath string, dbBackups []DBBackupEntry) error {
	seen := make(map[string]struct{})
	var dbs []string
	add := func(p string) {
		p = filepath.Clean(p)
		if _, ok := seen[p]; !ok {
			if _, err := os.Stat(p); err == nil {
				seen[p] = struct{}{}
				dbs = append(dbs, p)
			}
		}
	}
	for _, entry := range dbBackups {
		if p, err := cow.SafeExtractPath(wtPath, entry.RelPath); err == nil {
			add(p)
		}
	}
	for _, rel := range findSQLiteDBs(wtPath) {
		if p, err := cow.SafeExtractPath(wtPath, rel); err == nil {
			add(p)
		}
	}

	timeoutMS := int(m.quiescenceTimeout / time.Millisecond)
	if timeoutMS <= 0 {
		timeoutMS = 100
	}
	for _, dbPath := range dbs {
		q := url.Values{}
		q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", timeoutMS))
		db, err := sql.Open("sqlite", "file:"+dbPath+"?"+q.Encode())
		if err != nil {
			return fmt.Errorf("%w: open %s: %v", ErrWorktreeBusy, dbPath, err)
		}
		conn, err := db.Conn(ctx)
		if err != nil {
			_ = db.Close()
			return fmt.Errorf("%w: conn %s: %v", ErrWorktreeBusy, dbPath, err)
		}
		_, execErr := conn.ExecContext(ctx, "BEGIN EXCLUSIVE")
		if execErr != nil {
			_ = conn.Close()
			_ = db.Close()
			return fmt.Errorf("%w: %s locked (%v)", ErrWorktreeBusy, filepath.Base(dbPath), execErr)
		}
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		_ = conn.Close()
		_ = db.Close()
	}
	return nil
}

func (m *Manager) runGC(ctx context.Context, newestCkptID string) {
	keep := map[string]bool{newestCkptID: true}
	rows, err := m.st.DB().QueryContext(ctx,
		`SELECT ckpt_id FROM checkpoints WHERE pinned = 1 OR health_state = ? OR kind = ?`,
		HealthGreen, KindFailedQuarantine)
	if err == nil {
		for rows.Next() {
			var id string
			if rows.Scan(&id) == nil {
				keep[id] = true
			}
		}
		_ = rows.Close()
	}
	_ = cow.RingGC(m.ckptsDir(), m.maxBytes, keep)
}

func atomicCloneReplace(src, dst string) error {
	parent := filepath.Dir(dst)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	rnd, err := crypto.RandomHex(6)
	if err != nil {
		return err
	}
	tmp := filepath.Join(parent, ".coord-restore-"+rnd)
	if err := cow.CloneFile(src, tmp); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func findSQLiteDBs(wtPath string) []string {
	var out []string
	_ = filepath.WalkDir(wtPath, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		name := d.Name()
		if d.IsDir() {
			if name == ".git" || name == "node_modules" {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		if strings.HasSuffix(name, ".db") {
			if rel, rErr := filepath.Rel(wtPath, p); rErr == nil {
				out = append(out, filepath.ToSlash(rel))
			}
		}
		return nil
	})
	return out
}

func backupSQLiteDBs(ctx context.Context, wtPath, dbDir string) ([]DBBackupEntry, error) {
	dbs := findSQLiteDBs(wtPath)
	if len(dbs) == 0 {
		return nil, nil
	}
	if err := os.MkdirAll(dbDir, 0o700); err != nil {
		return nil, fmt.Errorf("snapshot: mkdir db backup dir: %w", err)
	}
	entries := make([]DBBackupEntry, 0, len(dbs))
	for i, rel := range dbs {
		src := filepath.Join(wtPath, filepath.FromSlash(rel))
		backupPath := filepath.Join(dbDir, fmt.Sprintf("%02d-%s", i, filepath.Base(rel)))
		if err := vacuumInto(ctx, src, backupPath); err != nil {
			return nil, fmt.Errorf("snapshot: VACUUM INTO %q: %w", rel, err)
		}
		var sz int64
		if fi, sErr := os.Stat(backupPath); sErr == nil {
			sz = fi.Size()
		}
		entries = append(entries, DBBackupEntry{
			RelPath:    rel,
			BackupPath: backupPath,
			SizeBytes:  sz,
		})
	}
	return entries, nil
}

func vacuumInto(ctx context.Context, srcDB, dstDB string) error {
	_ = os.Remove(dstDB)
	q := url.Values{}
	q.Add("_pragma", "busy_timeout(2000)")
	db, err := sql.Open("sqlite", "file:"+srcDB+"?"+q.Encode())
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	escaped := strings.ReplaceAll(dstDB, "'", "''")
	if _, err := db.ExecContext(ctx, fmt.Sprintf("VACUUM INTO '%s'", escaped)); err != nil {
		return err
	}
	return nil
}

func createShadowTree(ctx context.Context, wtPath, ckptDir string, touched []string) (stagedTreeSHA, shadowTreeSHA string, err error) {
	commonOut, _, code, err := runGit(ctx, wtPath, "rev-parse", "--git-common-dir")
	if err != nil || code != 0 {
		return "", "", fmt.Errorf("resolve git common dir: %w", err)
	}
	commonDir := strings.TrimSpace(string(commonOut))
	if !filepath.IsAbs(commonDir) {
		commonDir = filepath.Join(wtPath, commonDir)
	}
	realObjDir := filepath.Join(commonDir, "objects")

	idxOut, _, code, err := runGit(ctx, wtPath, "rev-parse", "--git-path", "index")
	if err != nil || code != 0 {
		return "", "", fmt.Errorf("resolve git index: %w", err)
	}
	idxPath := strings.TrimSpace(string(idxOut))
	if !filepath.IsAbs(idxPath) {
		idxPath = filepath.Join(wtPath, idxPath)
	}

	shadowObjDir := filepath.Join(ckptDir, "shadow_objects")
	if err := os.MkdirAll(shadowObjDir, 0o700); err != nil {
		return "", "", err
	}
	tmpIdx := filepath.Join(ckptDir, "shadow_index")
	if _, sErr := os.Stat(idxPath); sErr == nil {
		if err := reconcile.CopyStableGitIndex(idxPath, tmpIdx); err != nil {
			return "", "", err
		}
	}

	env := []string{
		"GIT_OBJECT_DIRECTORY=" + shadowObjDir,
		"GIT_ALTERNATE_OBJECT_DIRECTORIES=" + realObjDir,
		"GIT_INDEX_FILE=" + tmpIdx,
		"GIT_AUTHOR_NAME=coord-snapshot",
		"GIT_AUTHOR_EMAIL=coord-snapshot@local",
		"GIT_COMMITTER_NAME=coord-snapshot",
		"GIT_COMMITTER_EMAIL=coord-snapshot@local",
	}

	// Capture staged tree before adding working tree deltas.
	if out, _, c, e := runGitEnv(ctx, wtPath, env, "write-tree"); e == nil && c == 0 {
		stagedTreeSHA = strings.TrimSpace(string(out))
	}

	// Stage touched/dirty paths with strict budget caps.
	var (
		addTargets []string
		totalBytes int64
		fileCount  int
	)
	for _, rel := range touched {
		abs, aErr := cow.SafeExtractPath(wtPath, rel)
		if aErr != nil {
			continue
		}
		fi, lErr := os.Lstat(abs)
		if lErr == nil && !fi.IsDir() {
			if fi.Size() > reconcile.MaxSingleFileBytes {
				return "", "", fmt.Errorf("%w: %s (%d bytes)", reconcile.ErrSnapshotBudgetExceeded, rel, fi.Size())
			}
			totalBytes += fi.Size()
			fileCount++
			if totalBytes > reconcile.MaxSnapshotDeltaBytes || fileCount > reconcile.MaxUntrackedFileCount {
				return "", "", reconcile.ErrSnapshotBudgetExceeded
			}
			addTargets = append(addTargets, rel)
		} else if errors.Is(lErr, os.ErrNotExist) {
			if _, _, c, _ := runGitEnv(ctx, wtPath, env, "ls-files", "--error-unmatch", "--", rel); c == 0 {
				addTargets = append(addTargets, rel)
			}
		}
	}
	if len(addTargets) > 0 {
		args := append([]string{"add", "-A", "--"}, addTargets...)
		if _, stderr, c, e := runGitEnv(ctx, wtPath, env, args...); e != nil && c != 0 {
			return "", "", fmt.Errorf("shadow add failed: %s", strings.TrimSpace(string(stderr)))
		}
	}

	treeOut, stderr, c, e := runGitEnv(ctx, wtPath, env, "write-tree")
	if e != nil || c != 0 {
		return "", "", fmt.Errorf("shadow write-tree failed: %s", strings.TrimSpace(string(stderr)))
	}
	shadowTreeSHA = strings.TrimSpace(string(treeOut))
	if stagedTreeSHA == "" {
		stagedTreeSHA = shadowTreeSHA
	}
	return stagedTreeSHA, shadowTreeSHA, nil
}

func runGit(ctx context.Context, dir string, args ...string) (stdout, stderr []byte, exitCode int, err error) {
	return runGitEnv(ctx, dir, nil, args...)
}

func runGitEnv(ctx context.Context, dir string, extraEnv []string, args ...string) (stdout, stderr []byte, exitCode int, err error) {
	cmdArgs := append([]string{"-C", dir}, args...)
	cmd := exec.CommandContext(ctx, "git", cmdArgs...)
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	runErr := cmd.Run()
	if runErr != nil {
		var exitErr *exec.ExitError
		if errors.As(runErr, &exitErr) {
			return outBuf.Bytes(), errBuf.Bytes(), exitErr.ExitCode(), runErr
		}
		return outBuf.Bytes(), errBuf.Bytes(), -1, runErr
	}
	return outBuf.Bytes(), errBuf.Bytes(), 0, nil
}

func isGitWorktree(ctx context.Context, dir string) bool {
	out, _, code, err := runGit(ctx, dir, "rev-parse", "--is-inside-work-tree")
	return err == nil && code == 0 && strings.TrimSpace(string(out)) == "true"
}

func gitHeadAndBranch(ctx context.Context, dir string) (headSHA, branch string) {
	if !isGitWorktree(ctx, dir) {
		return "", ""
	}
	if out, _, code, err := runGit(ctx, dir, "rev-parse", "HEAD"); err == nil && code == 0 {
		headSHA = strings.TrimSpace(string(out))
	}
	if out, _, code, err := runGit(ctx, dir, "rev-parse", "--abbrev-ref", "HEAD"); err == nil && code == 0 {
		branch = strings.TrimSpace(string(out))
	}
	return headSHA, branch
}

func gitDirtyFiles(ctx context.Context, dir string) []string {
	if !isGitWorktree(ctx, dir) {
		return nil
	}
	out, _, code, err := runGit(ctx, dir, "status", "--porcelain=v1", "-uall")
	if err != nil || code != 0 {
		return nil
	}
	lines := strings.Split(string(out), "\n")
	res := make([]string, 0, len(lines))
	for _, line := range lines {
		if len(line) < 4 {
			continue
		}
		p := strings.TrimSpace(line[3:])
		if idx := strings.Index(p, " -> "); idx >= 0 {
			p = strings.TrimSpace(p[idx+4:])
		}
		p = filepath.ToSlash(strings.Trim(p, `"`))
		if p != "" {
			res = append(res, p)
		}
	}
	return normalizeRelList(res)
}

func isHeadPushed(ctx context.Context, dir string) bool {
	// Check upstream tracking ref first.
	if _, _, code, err := runGit(ctx, dir, "merge-base", "--is-ancestor", "HEAD", "@{upstream}"); err == nil && code == 0 {
		return true
	}
	// Fallback: check origin/<branch> if it exists.
	_, branch := gitHeadAndBranch(ctx, dir)
	if branch != "" && branch != "HEAD" {
		if _, _, code, err := runGit(ctx, dir, "merge-base", "--is-ancestor", "HEAD", "origin/"+branch); err == nil && code == 0 {
			return true
		}
	}
	return false
}

func writeRedactedDiff(ctx context.Context, wtPath, baseSHA, dstPath string) {
	if !isGitWorktree(ctx, wtPath) {
		return
	}
	args := []string{"diff"}
	if baseSHA != "" {
		args = append(args, baseSHA)
	} else {
		args = append(args, "HEAD")
	}
	out, _, code, err := runGit(ctx, wtPath, args...)
	if err != nil && code != 0 {
		return
	}
	redacted := crypto.RedactSecrets(out)
	_ = os.WriteFile(dstPath, redacted, 0o600)
}

func normalizeRelList(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, raw := range in {
		p := filepath.ToSlash(strings.TrimSpace(raw))
		p = strings.TrimPrefix(p, "./")
		if p == "" || p == "." || strings.HasPrefix(p, "/") || strings.HasPrefix(p, "..") {
			continue
		}
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			out = append(out, p)
		}
	}
	return out
}
