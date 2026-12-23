package ssit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/mvcc"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
)

const (
	MaxSingleFileBytes    = reconcile.MaxSingleFileBytes    // 5 MiB
	MaxSnapshotDeltaBytes = reconcile.MaxSnapshotDeltaBytes // 32 MiB
	MaxUntrackedFileCount = reconcile.MaxUntrackedFileCount // 2000
	MaxShadowDirBytes     = int64(256 * 1024 * 1024)        // 256 MiB
	DefaultFoldTimeout    = 3 * time.Second
)

// WorktreeParticipant identifies one worktree to fold in TrainOrdering.
type WorktreeParticipant struct {
	ID           string
	WorktreePath string
	ExtraPaths   []string
}

// FoldOptions configures a zero-pollution N-way shadow tree fold.
type FoldOptions struct {
	RepoRoot       string
	BaseOID        string
	Participants   []WorktreeParticipant
	ShadowRootDir  string
	HubFuncs       []string
	ASTMerge       bool
	MaxShadowBytes int64
	Timeout        time.Duration
}

// FoldResult captures the outcome of an N-way shadow fold.
// Call Cleanup() when finished with ShadowObjDir (materialization / semantic checks).
type FoldResult struct {
	Snapshot          model.ShadowTreeSnapshot
	ASTMergedPaths    []string
	QuarantineReasons map[string]string
	ShadowDir         string
}

// Cleanup deletes the temporary isolated shadow object directory.
func (r *FoldResult) Cleanup() error {
	if r == nil || r.ShadowDir == "" {
		return nil
	}
	return os.RemoveAll(r.ShadowDir)
}

// Folder performs zero-pollution N-way shadow speculative integration tree folding.
type Folder struct{}

// NewFolder constructs a new Folder.
func NewFolder() *Folder { return &Folder{} }

func runGitEnv(ctx context.Context, dir string, extraEnv []string, stdin []byte, args ...string) (stdout, stderr []byte, exitCode int, err error) {
	cmdArgs := make([]string, 0, len(args)+2)
	cmdArgs = append(cmdArgs, "-C", dir)
	cmdArgs = append(cmdArgs, args...)
	cmd := exec.CommandContext(ctx, "git", cmdArgs...)
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	runErr := cmd.Run()
	if runErr != nil {
		if exitErr, ok := runErr.(*exec.ExitError); ok {
			return outBuf.Bytes(), errBuf.Bytes(), exitErr.ExitCode(), runErr
		}
		return outBuf.Bytes(), errBuf.Bytes(), -1, runErr
	}
	return outBuf.Bytes(), errBuf.Bytes(), 0, nil
}

func resolveRealObjectsDir(ctx context.Context, repoRoot string) (string, error) {
	out, stderr, _, err := runGitEnv(ctx, repoRoot, nil, nil, "rev-parse", "--git-common-dir")
	if err != nil {
		return "", fmt.Errorf("resolve git-common-dir: %w (%s)", err, strings.TrimSpace(string(stderr)))
	}
	commonDir := strings.TrimSpace(string(out))
	if !filepath.IsAbs(commonDir) {
		commonDir = filepath.Join(repoRoot, commonDir)
	}
	commonDir = canonicalPath(commonDir)
	objDir := filepath.Join(commonDir, "objects")
	fi, err := os.Stat(objDir)
	if err != nil || !fi.IsDir() {
		return "", fmt.Errorf("objects dir unavailable: %s", objDir)
	}
	return objDir, nil
}

func canonicalPath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if abs, err := filepath.Abs(p); err == nil {
		p = abs
	}
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		p = resolved
	}
	return filepath.Clean(p)
}

func normalizeRelPath(p string) string {
	p = strings.TrimSpace(strings.ReplaceAll(p, "\\", "/"))
	p = strings.TrimPrefix(p, "./")
	p = strings.TrimRight(p, "/")
	if p == "" {
		return ""
	}
	cleaned := path.Clean(p)
	if cleaned == "." || cleaned == "" {
		return ""
	}
	return cleaned
}

func dirSizeBytes(dir string) (int64, error) {
	var total int64
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil || d.IsDir() {
			return nil
		}
		info, err := os.Lstat(p)
		if err != nil {
			return nil
		}
		total += info.Size()
		return nil
	})
	return total, err
}

func checkPreStageBudget(wtPath string, rel string, isUntracked bool, totalBytes *int64, untrackedCount *int) error {
	abs := filepath.Join(wtPath, filepath.FromSlash(rel))
	fi, err := os.Lstat(abs)
	if err != nil {
		return nil
	}
	if !fi.IsDir() {
		if fi.Size() > MaxSingleFileBytes {
			return fmt.Errorf("%w: file %s (%d bytes > %d)", reconcile.ErrSnapshotBudgetExceeded, rel, fi.Size(), MaxSingleFileBytes)
		}
		*totalBytes += fi.Size()
		if isUntracked {
			*untrackedCount++
		}
		if *totalBytes > MaxSnapshotDeltaBytes {
			return fmt.Errorf("%w: total delta bytes %d > %d", reconcile.ErrSnapshotBudgetExceeded, *totalBytes, MaxSnapshotDeltaBytes)
		}
		if *untrackedCount > MaxUntrackedFileCount {
			return fmt.Errorf("%w: untracked file count %d > %d", reconcile.ErrSnapshotBudgetExceeded, *untrackedCount, MaxUntrackedFileCount)
		}
		return nil
	}

	return filepath.WalkDir(abs, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil || d.IsDir() {
			return nil
		}
		info, err := os.Lstat(p)
		if err != nil {
			return nil
		}
		if info.Size() > MaxSingleFileBytes {
			return fmt.Errorf("%w: file %s (%d bytes > %d)", reconcile.ErrSnapshotBudgetExceeded, p, info.Size(), MaxSingleFileBytes)
		}
		*totalBytes += info.Size()
		if isUntracked {
			*untrackedCount++
		}
		if *totalBytes > MaxSnapshotDeltaBytes {
			return fmt.Errorf("%w: total delta bytes %d > %d", reconcile.ErrSnapshotBudgetExceeded, *totalBytes, MaxSnapshotDeltaBytes)
		}
		if *untrackedCount > MaxUntrackedFileCount {
			return fmt.Errorf("%w: untracked file count %d > %d", reconcile.ErrSnapshotBudgetExceeded, *untrackedCount, MaxUntrackedFileCount)
		}
		return nil
	})
}

type dirtyEntry struct {
	rel         string
	isUntracked bool
}

func listDirtyEntries(ctx context.Context, wtPath string) ([]dirtyEntry, error) {
	out, stderr, _, err := runGitEnv(ctx, wtPath, nil, nil, "status", "--porcelain", "-uall", "-z")
	if err != nil {
		return nil, fmt.Errorf("git status in %s: %w (%s)", wtPath, err, strings.TrimSpace(string(stderr)))
	}
	tokens := bytes.Split(out, []byte{0})
	seen := make(map[string]struct{})
	var entries []dirtyEntry
	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		if len(tok) < 4 {
			continue
		}
		x, y := tok[0], tok[1]
		rel := normalizeRelPath(string(tok[3:]))
		untracked := x == '?' && y == '?'
		if rel != "" {
			if _, dup := seen[rel]; !dup {
				seen[rel] = struct{}{}
				entries = append(entries, dirtyEntry{rel: rel, isUntracked: untracked})
			}
		}
		if x == 'R' || x == 'C' || y == 'R' || y == 'C' {
			// In porcelain -z, rename/copy carries an extra source path token.
			if i+1 < len(tokens) {
				oldRel := normalizeRelPath(string(tokens[i+1]))
				if oldRel != "" {
					if _, dup := seen[oldRel]; !dup {
						seen[oldRel] = struct{}{}
						entries = append(entries, dirtyEntry{rel: oldRel, isUntracked: false})
					}
				}
				i++
			}
		}
	}
	return entries, nil
}

func snapshotParticipant(ctx context.Context, p WorktreeParticipant, shadowDir string, baseEnv []string) (commitOID, treeOID string, err error) {
	wtPath := canonicalPath(p.WorktreePath)
	headOut, stderr, _, err := runGitEnv(ctx, wtPath, nil, nil, "rev-parse", "HEAD")
	if err != nil {
		return "", "", fmt.Errorf("rev-parse HEAD in %s: %w (%s)", wtPath, err, strings.TrimSpace(string(stderr)))
	}
	headSHA := strings.TrimSpace(string(headOut))

	idxPathOut, stderr, _, err := runGitEnv(ctx, wtPath, nil, nil, "rev-parse", "--git-path", "index")
	if err != nil {
		return "", "", fmt.Errorf("resolve index path in %s: %w (%s)", wtPath, err, strings.TrimSpace(string(stderr)))
	}
	idxPath := strings.TrimSpace(string(idxPathOut))
	if !filepath.IsAbs(idxPath) {
		idxPath = filepath.Join(wtPath, idxPath)
	}

	tmpIdx := filepath.Join(shadowDir, "idx-"+sanitizeLabel(p.ID))
	if fi, statErr := os.Lstat(idxPath); statErr == nil && !fi.IsDir() {
		if err := reconcile.CopyStableGitIndex(idxPath, tmpIdx); err != nil {
			return "", "", fmt.Errorf("copy stable git index for %s: %w", p.ID, err)
		}
	}

	env := append(append([]string(nil), baseEnv...),
		"GIT_INDEX_FILE="+tmpIdx,
		"GIT_AUTHOR_NAME=coord-ssit",
		"GIT_AUTHOR_EMAIL=coord-ssit@local",
		"GIT_COMMITTER_NAME=coord-ssit",
		"GIT_COMMITTER_EMAIL=coord-ssit@local",
	)

	dirty, err := listDirtyEntries(ctx, wtPath)
	if err != nil {
		return "", "", err
	}
	seenTarget := make(map[string]struct{}, len(dirty)+len(p.ExtraPaths))
	var (
		addTargets     []string
		totalBytes     int64
		untrackedCount int
	)
	for _, de := range dirty {
		if _, dup := seenTarget[de.rel]; dup {
			continue
		}
		seenTarget[de.rel] = struct{}{}
		if err := checkPreStageBudget(wtPath, de.rel, de.isUntracked, &totalBytes, &untrackedCount); err != nil {
			return "", "", err
		}
		addTargets = append(addTargets, de.rel)
	}
	for _, ep := range p.ExtraPaths {
		rel := normalizeRelPath(ep)
		if rel == "" {
			continue
		}
		if _, dup := seenTarget[rel]; dup {
			continue
		}
		seenTarget[rel] = struct{}{}
		if err := checkPreStageBudget(wtPath, rel, false, &totalBytes, &untrackedCount); err != nil {
			return "", "", err
		}
		addTargets = append(addTargets, rel)
	}

	if len(addTargets) > 0 {
		// Chunk arguments to avoid ARG_MAX overflow when close to 2000 untracked files.
		const chunkSize = 200
		for i := 0; i < len(addTargets); i += chunkSize {
			end := i + chunkSize
			if end > len(addTargets) {
				end = len(addTargets)
			}
			args := append([]string{"add", "-A", "--"}, addTargets[i:end]...)
			if _, stderr, code, addErr := runGitEnv(ctx, wtPath, env, nil, args...); addErr != nil && code != 0 {
				return "", "", fmt.Errorf("temp stage failed for %s: %s", p.ID, strings.TrimSpace(string(stderr)))
			}
		}
	}

	treeOut, stderr, _, err := runGitEnv(ctx, wtPath, env, nil, "write-tree")
	if err != nil {
		return "", "", fmt.Errorf("write-tree failed for %s: %w (%s)", p.ID, err, strings.TrimSpace(string(stderr)))
	}
	treeOID = strings.TrimSpace(string(treeOut))

	commitOut, stderr, _, err := runGitEnv(ctx, wtPath, env, nil, "commit-tree", treeOID, "-p", headSHA, "-m", "ssit-snap:"+p.ID)
	if err != nil {
		return "", "", fmt.Errorf("commit-tree failed for %s: %w (%s)", p.ID, err, strings.TrimSpace(string(stderr)))
	}
	commitOID = strings.TrimSpace(string(commitOut))
	return commitOID, treeOID, nil
}

func sanitizeLabel(s string) string {
	return crypto.SHA256Hex([]byte(s))[:16]
}

func parseMergeTreeConflicts(stdout []byte) []string {
	lines := strings.Split(string(stdout), "\n")
	if len(lines) <= 1 {
		return nil
	}
	seen := make(map[string]struct{})
	var files []string
	for i := 1; i < len(lines); i++ {
		line := strings.TrimSpace(lines[i])
		if line == "" {
			break
		}
		p := normalizeRelPath(line)
		if p == "" {
			continue
		}
		if _, dup := seen[p]; !dup {
			seen[p] = struct{}{}
			files = append(files, p)
		}
	}
	sort.Strings(files)
	return files
}

func readTreeBlob(ctx context.Context, repoRoot string, env []string, commitOrTree, relPath string) ([]byte, error) {
	out, stderr, _, err := runGitEnv(ctx, repoRoot, env, nil, "show", commitOrTree+":"+relPath)
	if err != nil {
		return nil, fmt.Errorf("git show %s:%s: %w (%s)", commitOrTree, relPath, err, strings.TrimSpace(string(stderr)))
	}
	return out, nil
}

func tryASTMergeConflicts(ctx context.Context, repoRoot, shadowDir string, env []string, baseOID, oursCommit, theirsCommit, mergeTreeOID string, conflictFiles, hubFuncs []string) (mergedTreeOID string, ok bool, reason string) {
	if len(conflictFiles) == 0 {
		return "", false, "no conflict file list returned by merge-tree"
	}
	if strings.TrimSpace(mergeTreeOID) == "" {
		return "", false, "empty preliminary tree OID from merge-tree"
	}
	mergedBlobs := make(map[string]string, len(conflictFiles))
	for _, rel := range conflictFiles {
		ext := strings.ToLower(filepath.Ext(rel))
		if ext != ".go" {
			return "", false, fmt.Sprintf("non-whitelisted file %s for AST merge", rel)
		}
		baseBytes, err := readTreeBlob(ctx, repoRoot, env, baseOID, rel)
		if err != nil {
			return "", false, fmt.Sprintf("missing base blob for %s", rel)
		}
		oursBytes, err := readTreeBlob(ctx, repoRoot, env, oursCommit, rel)
		if err != nil {
			return "", false, fmt.Sprintf("missing ours blob for %s", rel)
		}
		theirsBytes, err := readTreeBlob(ctx, repoRoot, env, theirsCommit, rel)
		if err != nil {
			return "", false, fmt.Sprintf("missing theirs blob for %s", rel)
		}
		res, err := mvcc.ResolveASTMerge(model.ASTMergeInput{
			RelPath:       rel,
			Language:      "go",
			BaseContent:   baseBytes,
			OursContent:   oursBytes,
			TheirsContent: theirsBytes,
			HubFuncs:      hubFuncs,
		})
		if err != nil {
			return "", false, fmt.Sprintf("AST merge error on %s: %v", rel, err)
		}
		if !res.Merged {
			return "", false, fmt.Sprintf("%s on %s: %s", res.ConflictCode, rel, res.Detail)
		}

		blobOut, stderr, _, err := runGitEnv(ctx, repoRoot, env, res.MergedContent, "hash-object", "-w", "--stdin")
		if err != nil {
			return "", false, fmt.Sprintf("hash-object merged blob for %s: %s", rel, strings.TrimSpace(string(stderr)))
		}
		mergedBlobs[rel] = strings.TrimSpace(string(blobOut))
	}

	tmpIdx := filepath.Join(shadowDir, "idx-ast-"+sanitizeLabel(mergeTreeOID+theirsCommit))
	idxEnv := append(append([]string(nil), env...), "GIT_INDEX_FILE="+tmpIdx)

	// Load git merge-tree's preliminary tree so all clean 3-way merges in non-conflicting files are preserved.
	if _, stderr, _, err := runGitEnv(ctx, repoRoot, idxEnv, nil, "read-tree", mergeTreeOID); err != nil {
		return "", false, fmt.Sprintf("read-tree mergeTreeOID failed: %s", strings.TrimSpace(string(stderr)))
	}
	for _, rel := range conflictFiles {
		blobOID := mergedBlobs[rel]
		if _, stderr, _, err := runGitEnv(ctx, repoRoot, idxEnv, nil, "update-index", "--add", "--cacheinfo", fmt.Sprintf("100644,%s,%s", blobOID, rel)); err != nil {
			return "", false, fmt.Sprintf("update-index %s failed: %s", rel, strings.TrimSpace(string(stderr)))
		}
	}
	treeOut, stderr, _, err := runGitEnv(ctx, repoRoot, idxEnv, nil, "write-tree")
	if err != nil {
		return "", false, fmt.Sprintf("write-tree AST merge failed: %s", strings.TrimSpace(string(stderr)))
	}
	return strings.TrimSpace(string(treeOut)), true, ""
}

// Fold folds opts.Participants in order onto opts.BaseOID inside an isolated GIT_OBJECT_DIRECTORY
// without mutating the real repository's objects, refs, index, or any worktree.
func (f *Folder) Fold(ctx context.Context, opts FoldOptions) (*FoldResult, error) {
	if strings.TrimSpace(opts.RepoRoot) == "" {
		return nil, errors.New("RepoRoot is required")
	}
	repoRoot := canonicalPath(opts.RepoRoot)

	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultFoldTimeout
	}
	fctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	maxShadow := opts.MaxShadowBytes
	if maxShadow <= 0 {
		maxShadow = MaxShadowDirBytes
	}

	realObjDir, err := resolveRealObjectsDir(fctx, repoRoot)
	if err != nil {
		return nil, err
	}

	baseOID := strings.TrimSpace(opts.BaseOID)
	if baseOID == "" {
		out, stderr, _, err := runGitEnv(fctx, repoRoot, nil, nil, "rev-parse", "HEAD")
		if err != nil {
			return nil, fmt.Errorf("resolve base HEAD: %w (%s)", err, strings.TrimSpace(string(stderr)))
		}
		baseOID = strings.TrimSpace(string(out))
	} else {
		out, stderr, _, err := runGitEnv(fctx, repoRoot, nil, nil, "rev-parse", "--verify", baseOID+"^{commit}")
		if err != nil {
			return nil, fmt.Errorf("resolve base commit %q: %w (%s)", baseOID, err, strings.TrimSpace(string(stderr)))
		}
		baseOID = strings.TrimSpace(string(out))
	}

	baseTreeOut, stderr, _, err := runGitEnv(fctx, repoRoot, nil, nil, "rev-parse", baseOID+"^{tree}")
	if err != nil {
		return nil, fmt.Errorf("resolve base tree: %w (%s)", err, strings.TrimSpace(string(stderr)))
	}
	baseTreeOID := strings.TrimSpace(string(baseTreeOut))

	shadowDir, err := os.MkdirTemp(opts.ShadowRootDir, "coord-ssit-*")
	if err != nil {
		return nil, fmt.Errorf("create shadow dir: %w", err)
	}
	cleanupOnErr := true
	defer func() {
		if cleanupOnErr {
			_ = os.RemoveAll(shadowDir)
		}
	}()

	shadowObjDir := filepath.Join(shadowDir, "objects")
	if err := os.MkdirAll(shadowObjDir, 0o700); err != nil {
		return nil, fmt.Errorf("create shadow objects dir: %w", err)
	}

	baseEnv := []string{
		"GIT_OBJECT_DIRECTORY=" + shadowObjDir,
		"GIT_ALTERNATE_OBJECT_DIRECTORIES=" + realObjDir,
		"GIT_AUTHOR_NAME=coord-ssit",
		"GIT_AUTHOR_EMAIL=coord-ssit@local",
		"GIT_COMMITTER_NAME=coord-ssit",
		"GIT_COMMITTER_EMAIL=coord-ssit@local",
	}

	shadowID, err := crypto.RandomHex(8)
	if err != nil {
		return nil, err
	}

	participantCommits := make(map[string]string, len(opts.Participants))
	participantTrees := make(map[string]string, len(opts.Participants))

	for _, p := range opts.Participants {
		if fctx.Err() != nil {
			return nil, fmt.Errorf("%w: shadow fold timeout (%s)", reconcile.ErrSnapshotBudgetExceeded, timeout)
		}
		cOID, tOID, err := snapshotParticipant(fctx, p, shadowDir, baseEnv)
		if err != nil {
			if errors.Is(fctx.Err(), context.DeadlineExceeded) {
				return nil, fmt.Errorf("%w: shadow fold timeout (%s)", reconcile.ErrSnapshotBudgetExceeded, timeout)
			}
			return nil, err
		}
		participantCommits[p.ID] = cOID
		participantTrees[p.ID] = tOID

		sz, _ := dirSizeBytes(shadowObjDir)
		if sz > maxShadow {
			return nil, fmt.Errorf("%w: shadow object dir %d bytes > %d", reconcile.ErrSnapshotBudgetExceeded, sz, maxShadow)
		}
	}

	currentCommitOID := baseOID
	currentTreeOID := baseTreeOID
	var (
		included    []string
		quarantined []string
		astMerged   []string
		reasons     = make(map[string]string)
	)

	for _, p := range opts.Participants {
		if fctx.Err() != nil {
			return nil, fmt.Errorf("%w: shadow fold timeout (%s)", reconcile.ErrSnapshotBudgetExceeded, timeout)
		}
		pCommit := participantCommits[p.ID]
		stdout, stderr, exitCode, mergeErr := runGitEnv(fctx, repoRoot, baseEnv, nil, "merge-tree", "--write-tree", "--name-only", currentCommitOID, pCommit)
		if errors.Is(fctx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("%w: shadow fold timeout (%s)", reconcile.ErrSnapshotBudgetExceeded, timeout)
		}

		switch exitCode {
		case 0:
			lines := strings.Split(strings.TrimSpace(string(stdout)), "\n")
			nextTree := strings.TrimSpace(lines[0])
			if nextTree == "" {
				quarantined = append(quarantined, p.ID)
				reasons[p.ID] = "empty tree OID from merge-tree"
				continue
			}
			cOut, cErr, _, err := runGitEnv(fctx, repoRoot, baseEnv, nil, "commit-tree", nextTree, "-p", currentCommitOID, "-p", pCommit, "-m", "ssit-fold:"+p.ID)
			if err != nil {
				return nil, fmt.Errorf("commit-tree fold %s: %w (%s)", p.ID, err, strings.TrimSpace(string(cErr)))
			}
			currentTreeOID = nextTree
			currentCommitOID = strings.TrimSpace(string(cOut))
			included = append(included, p.ID)

		case 1:
			lines := strings.Split(strings.TrimSpace(string(stdout)), "\n")
			prelimTree := ""
			if len(lines) > 0 {
				prelimTree = strings.TrimSpace(lines[0])
			}
			conflictFiles := parseMergeTreeConflicts(stdout)
			if opts.ASTMerge && len(conflictFiles) > 0 {
				nextTree, merged, reason := tryASTMergeConflicts(fctx, repoRoot, shadowDir, baseEnv, baseOID, currentCommitOID, pCommit, prelimTree, conflictFiles, opts.HubFuncs)
				if merged {
					cOut, cErr, _, err := runGitEnv(fctx, repoRoot, baseEnv, nil, "commit-tree", nextTree, "-p", currentCommitOID, "-p", pCommit, "-m", "ssit-ast-fold:"+p.ID)
					if err != nil {
						return nil, fmt.Errorf("commit-tree ast-fold %s: %w (%s)", p.ID, err, strings.TrimSpace(string(cErr)))
					}
					currentTreeOID = nextTree
					currentCommitOID = strings.TrimSpace(string(cOut))
					included = append(included, p.ID)
					astMerged = append(astMerged, conflictFiles...)
					continue
				}
				quarantined = append(quarantined, p.ID)
				reasons[p.ID] = reason
				continue
			}
			quarantined = append(quarantined, p.ID)
			if len(conflictFiles) > 0 {
				reasons[p.ID] = fmt.Sprintf("merge conflict in %s", strings.Join(conflictFiles, ", "))
			} else {
				reasons[p.ID] = fmt.Sprintf("merge conflict: %s", strings.TrimSpace(string(stderr)))
			}

		default:
			quarantined = append(quarantined, p.ID)
			reasons[p.ID] = fmt.Sprintf("merge-tree failed (exit %d): %v %s", exitCode, mergeErr, strings.TrimSpace(string(stderr)))
		}
	}

	sz, _ := dirSizeBytes(shadowObjDir)
	if sz > maxShadow {
		return nil, fmt.Errorf("%w: shadow object dir %d bytes > %d", reconcile.ErrSnapshotBudgetExceeded, sz, maxShadow)
	}

	// Compute changed paths relative to baseTreeOID.
	var changedPaths []string
	if currentTreeOID != baseTreeOID {
		out, _, _, err := runGitEnv(fctx, repoRoot, baseEnv, nil, "diff-tree", "-r", "-z", "--name-only", baseTreeOID, currentTreeOID)
		if err == nil {
			for _, raw := range bytes.Split(out, []byte{0}) {
				if p := normalizeRelPath(string(raw)); p != "" {
					changedPaths = append(changedPaths, p)
				}
			}
			sort.Strings(changedPaths)
		}
	}

	sort.Strings(astMerged)
	cleanupOnErr = false
	return &FoldResult{
		Snapshot: model.ShadowTreeSnapshot{
			RepoRoot:            repoRoot,
			ShadowID:            shadowID,
			ShadowObjDir:        shadowObjDir,
			RealObjDir:          realObjDir,
			BaseOID:             baseOID,
			FoldedTreeOID:       currentTreeOID,
			ParticipantTreeOIDs: participantTrees,
			Included:            included,
			Quarantined:         quarantined,
			ChangedPaths:        changedPaths,
		},
		ASTMergedPaths:    astMerged,
		QuarantineReasons: reasons,
		ShadowDir:         shadowDir,
	}, nil
}
