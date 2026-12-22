package reconcile

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

const (
	mergeProbeTimeout     = 2 * time.Second
	MaxSingleFileBytes    = 5 * 1024 * 1024  // 5 MiB
	MaxSnapshotDeltaBytes = 32 * 1024 * 1024 // 32 MiB
	MaxUntrackedFileCount = 2000
)

// ErrSnapshotUnstable is returned when .git/index fails stability or DIRC checksum verification.
var ErrSnapshotUnstable = errors.New("SNAPSHOT_UNSTABLE: git index changed during copy or failed checksum")

// ErrSnapshotBudgetExceeded is returned when staged/untracked files exceed snapshot safety caps.
var ErrSnapshotBudgetExceeded = errors.New("SNAPSHOT_BUDGET_EXCEEDED")

func runGitEnv(ctx context.Context, dir string, extraEnv []string, args ...string) (stdout, stderr []byte, exitCode int, err error) {
	cmdArgs := make([]string, 0, len(args)+2)
	cmdArgs = append(cmdArgs, "-C", dir)
	cmdArgs = append(cmdArgs, args...)
	cmd := exec.CommandContext(ctx, "git", cmdArgs...)
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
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

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

func resolveObjectsDir(ctx context.Context, canonRoot string) (string, error) {
	out, err := runGit(ctx, canonRoot, "rev-parse", "--git-common-dir")
	if err != nil {
		return "", err
	}
	commonDir := strings.TrimSpace(string(out))
	if !filepath.IsAbs(commonDir) {
		commonDir = filepath.Join(canonRoot, commonDir)
	}
	objDir := filepath.Join(canonicalPath(commonDir), "objects")
	fi, err := os.Stat(objDir)
	if err != nil || !fi.IsDir() {
		return "", fmt.Errorf("objects dir unavailable: %s", objDir)
	}
	return objDir, nil
}

// VerifyGitIndexChecksum verifies the trailing SHA-1 (v2/v3) or SHA-256 (v4/sha256) checksum of a Git DIRC index file.
func VerifyGitIndexChecksum(data []byte) bool {
	if len(data) < 32 || string(data[:4]) != "DIRC" {
		return false
	}
	if len(data) >= 20+12 {
		body := data[:len(data)-20]
		want := data[len(data)-20:]
		sum := sha1.Sum(body)
		if bytes.Equal(sum[:], want) {
			return true
		}
	}
	if len(data) >= 32+12 {
		body := data[:len(data)-32]
		want := data[len(data)-32:]
		sum := sha256.Sum256(body)
		if bytes.Equal(sum[:], want) {
			return true
		}
	}
	return false
}

// CopyStableGitIndex copies src index to dst with inode/size/mtime stability check and DIRC checksum verification (V7 fix).
func CopyStableGitIndex(src, dst string) error {
	for attempt := 0; attempt < 3; attempt++ {
		if _, err := os.Stat(src + ".lock"); err == nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		pre, err := os.Lstat(src)
		if err != nil {
			return err
		}
		f, err := os.Open(src)
		if err != nil {
			return err
		}
		data, rErr := io.ReadAll(io.LimitReader(f, MaxSnapshotDeltaBytes+1))
		post, sErr := f.Stat()
		_ = f.Close()
		if rErr != nil || sErr != nil {
			return ErrSnapshotUnstable
		}
		if int64(len(data)) > MaxSnapshotDeltaBytes {
			return ErrSnapshotBudgetExceeded
		}
		preSt, ok1 := pre.Sys().(*syscall.Stat_t)
		postSt, ok2 := post.Sys().(*syscall.Stat_t)
		if ok1 && ok2 && (preSt.Ino != postSt.Ino || pre.Size() != post.Size() || !pre.ModTime().Equal(post.ModTime())) {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if !VerifyGitIndexChecksum(data) {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		return os.WriteFile(dst, data, 0o600)
	}
	return ErrSnapshotUnstable
}

func checkPathBudget(wtPath, rel string, totalBytes *int64, fileCount *int) error {
	abs := filepath.Join(wtPath, filepath.FromSlash(rel))
	fi, err := os.Lstat(abs)
	if err != nil {
		return nil
	}
	if !fi.IsDir() {
		if fi.Size() > MaxSingleFileBytes {
			return fmt.Errorf("%w: %s (%d bytes > %d)", ErrSnapshotBudgetExceeded, rel, fi.Size(), MaxSingleFileBytes)
		}
		*totalBytes += fi.Size()
		*fileCount++
		if *totalBytes > MaxSnapshotDeltaBytes || *fileCount > MaxUntrackedFileCount {
			return ErrSnapshotBudgetExceeded
		}
		return nil
	}
	return filepath.WalkDir(abs, func(p string, d os.DirEntry, werr error) error {
		if werr != nil || d.IsDir() {
			return nil
		}
		info, err := os.Lstat(p)
		if err != nil {
			return nil
		}
		if info.Size() > MaxSingleFileBytes {
			return fmt.Errorf("%w: %s (%d bytes)", ErrSnapshotBudgetExceeded, p, info.Size())
		}
		*totalBytes += info.Size()
		*fileCount++
		if *totalBytes > MaxSnapshotDeltaBytes || *fileCount > MaxUntrackedFileCount {
			return ErrSnapshotBudgetExceeded
		}
		return nil
	})
}

func snapshotWorktreeCommit(ctx context.Context, wtPath string, tmpDir string, label string, baseEnv []string, overlapPaths []string) (string, error) {
	headBytes, err := runGit(ctx, wtPath, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	headSHA := strings.TrimSpace(string(headBytes))

	idxPathBytes, err := runGit(ctx, wtPath, "rev-parse", "--git-path", "index")
	if err != nil {
		return "", err
	}
	idxPath := strings.TrimSpace(string(idxPathBytes))
	if !filepath.IsAbs(idxPath) {
		idxPath = filepath.Join(wtPath, idxPath)
	}

	tmpIdx := filepath.Join(tmpDir, "idx-"+label)
	if fi, statErr := os.Stat(idxPath); statErr == nil && !fi.IsDir() {
		if err := CopyStableGitIndex(idxPath, tmpIdx); err != nil {
			return "", err
		}
	}

	env := append(append([]string(nil), baseEnv...),
		"GIT_INDEX_FILE="+tmpIdx,
		"GIT_AUTHOR_NAME=coord-probe",
		"GIT_AUTHOR_EMAIL=coord-probe@local",
		"GIT_COMMITTER_NAME=coord-probe",
		"GIT_COMMITTER_EMAIL=coord-probe@local",
	)

	// Stage only existing/tracked overlapping paths into the temporary index, enforcing byte/file caps (V7 fix).
	var (
		addTargets []string
		totalBytes int64
		fileCount  int
	)
	for _, rel := range overlapPaths {
		rel = normalizeRelPath(rel)
		if rel == "" {
			continue
		}
		abs := filepath.Join(wtPath, filepath.FromSlash(rel))
		if _, statErr := os.Lstat(abs); statErr == nil {
			if bErr := checkPathBudget(wtPath, rel, &totalBytes, &fileCount); bErr != nil {
				return "", bErr
			}
			addTargets = append(addTargets, rel)
			continue
		}
		// Check if tracked so deletions inside a dirty worktree are also captured.
		if _, _, code, _ := runGitEnv(ctx, wtPath, env, "ls-files", "--error-unmatch", "--", rel); code == 0 {
			addTargets = append(addTargets, rel)
		}
	}
	if len(addTargets) > 0 {
		args := append([]string{"add", "-A", "--"}, addTargets...)
		_, stderr, code, addErr := runGitEnv(ctx, wtPath, env, args...)
		if addErr != nil && code != 0 {
			return "", fmt.Errorf("temp stage failed: %s", strings.TrimSpace(string(stderr)))
		}
	}

	treeOut, stderr, _, err := runGitEnv(ctx, wtPath, env, "write-tree")
	if err != nil {
		return "", fmt.Errorf("write-tree failed: %s", strings.TrimSpace(string(stderr)))
	}
	treeSHA := strings.TrimSpace(string(treeOut))

	commitOut, stderr, _, err := runGitEnv(ctx, wtPath, env, "commit-tree", treeSHA, "-p", headSHA, "-m", "coord-probe")
	if err != nil {
		return "", fmt.Errorf("commit-tree failed: %s", strings.TrimSpace(string(stderr)))
	}
	return strings.TrimSpace(string(commitOut)), nil
}

func parseMergeTreeConflicts(stdout []byte) []string {
	lines := strings.Split(string(stdout), "\n")
	if len(lines) <= 1 {
		return nil
	}
	seen := make(map[string]struct{})
	var files []string
	// git merge-tree --write-tree --name-only prints tree OID on line 0, conflicted filenames until first blank line.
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

// probeWorktreePairMerge performs a zero-pollution 3-way git merge-tree check using a temporary
// GIT_INDEX_FILE and GIT_OBJECT_DIRECTORY so neither worktrees nor .git/objects are ever mutated.
func probeWorktreePairMerge(ctx context.Context, canonRoot, wtA, wtB string, overlapPaths []string) (severity string, conflictFiles []string, detail string) {
	if len(overlapPaths) == 0 {
		return model.ConflictSeverityOverlap, nil, "Overlapping path/resource claim"
	}
	pctx, cancel := context.WithTimeout(ctx, mergeProbeTimeout)
	defer cancel()

	realObjDir, err := resolveObjectsDir(pctx, canonRoot)
	if err != nil {
		return model.ConflictSeverityOverlap, nil, "Overlapping path/resource claim"
	}

	tmpDir, err := os.MkdirTemp("", "coord-merge-probe-*")
	if err != nil {
		return model.ConflictSeverityOverlap, nil, "Overlapping path/resource claim"
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	tmpObjDir := filepath.Join(tmpDir, "objects")
	if err := os.MkdirAll(tmpObjDir, 0o700); err != nil {
		return model.ConflictSeverityOverlap, nil, "Overlapping path/resource claim"
	}

	baseEnv := []string{
		"GIT_OBJECT_DIRECTORY=" + tmpObjDir,
		"GIT_ALTERNATE_OBJECT_DIRECTORIES=" + realObjDir,
	}

	commitA, err := snapshotWorktreeCommit(pctx, wtA, tmpDir, "a", baseEnv, overlapPaths)
	if err != nil {
		return model.ConflictSeverityOverlap, nil, "Overlapping path/resource claim"
	}
	commitB, err := snapshotWorktreeCommit(pctx, wtB, tmpDir, "b", baseEnv, overlapPaths)
	if err != nil {
		return model.ConflictSeverityOverlap, nil, "Overlapping path/resource claim"
	}

	stdout, _, exitCode, _ := runGitEnv(pctx, canonRoot, baseEnv, "merge-tree", "--write-tree", "--name-only", commitA, commitB)
	switch exitCode {
	case 0:
		return model.ConflictSeverityClean, nil, "Same file, non-overlapping lines (auto-mergeable)"
	case 1:
		files := parseMergeTreeConflicts(stdout)
		if len(files) == 0 {
			return model.ConflictSeverityMerge, overlapPaths, fmt.Sprintf("%d path(s) with real merge conflict", len(overlapPaths))
		}
		return model.ConflictSeverityMerge, files, fmt.Sprintf("%d file(s) with real merge conflict", len(files))
	default:
		return model.ConflictSeverityOverlap, nil, "Overlapping path/resource claim"
	}
}
