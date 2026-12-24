package traceknot

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/reconcile"
)

const snapshotGitTimeout = 3 * time.Second

// ComputeSnapshot derives a deterministic, tamper-evident SnapshotState for worktreePath.
// Clean worktrees bind strictly to HEAD; dirty worktrees bind to HEAD + exact file hashes of
// all dirty/untracked files so any post-verification edit immediately changes SnapshotID.
func ComputeSnapshot(ctx context.Context, worktreePath string) (SnapshotState, error) {
	wt := strings.TrimSpace(worktreePath)
	if wt == "" {
		return SnapshotState{}, fmt.Errorf("worktree path is required")
	}
	gctx, cancel := context.WithTimeout(ctx, snapshotGitTimeout)
	defer cancel()

	repoRoot, resolvedWT, branch, headSHA, _, ok := reconcile.ResolveGitInfo(gctx, wt)
	if !ok || resolvedWT == "" {
		return SnapshotState{}, fmt.Errorf("failed to resolve git repository for %q", wt)
	}

	dirtyFiles, err := reconcile.ListWorktreeDirtyFiles(gctx, resolvedWT)
	if err != nil {
		return SnapshotState{}, fmt.Errorf("list worktree dirty files: %w", err)
	}
	sort.Strings(dirtyFiles)

	h := sha256.New()
	_, _ = fmt.Fprintf(h, "repo:%s\nhead:%s\nclean:%t\n", repoRoot, headSHA, len(dirtyFiles) == 0)

	if len(dirtyFiles) > 0 {
		// Include git staged + unstaged diff digest and content hash of each dirty/untracked file.
		if stagedOut, sErr := runGitBytes(gctx, resolvedWT, "diff", "--cached"); sErr == nil {
			sum := sha256.Sum256(stagedOut)
			_, _ = fmt.Fprintf(h, "staged:%s\n", hex.EncodeToString(sum[:]))
		}
		for _, rel := range dirtyFiles {
			full := filepath.Join(resolvedWT, filepath.FromSlash(rel))
			fhash := hashFileOrMissing(full)
			_, _ = fmt.Fprintf(h, "file:%s=%s\n", rel, fhash)
		}
	}

	return SnapshotState{
		WorktreePath: resolvedWT,
		RepoRoot:     repoRoot,
		Branch:       branch,
		HeadSHA:      headSHA,
		Clean:        len(dirtyFiles) == 0,
		DirtyFiles:   dirtyFiles,
		SnapshotID:   hex.EncodeToString(h.Sum(nil)),
	}, nil
}

func runGitBytes(ctx context.Context, dir string, args ...string) ([]byte, error) {
	cmdArgs := append([]string{"-C", dir}, args...)
	cmd := exec.CommandContext(ctx, "git", cmdArgs...)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	if err := cmd.Run(); err != nil {
		return nil, err
	}
	return stdout.Bytes(), nil
}

// resolveWorktreeForBranch inspects `git worktree list --porcelain` in repoRoot and returns the
// canonical path of the local worktree currently checked out on branch (or "" if none).
func resolveWorktreeForBranch(ctx context.Context, repoRoot, branch string) (string, error) {
	rr := strings.TrimSpace(repoRoot)
	br := strings.TrimPrefix(strings.TrimSpace(branch), "refs/heads/")
	if rr == "" || br == "" || strings.HasPrefix(br, "-") {
		return "", fmt.Errorf("invalid repo_root or branch")
	}
	gctx, cancel := context.WithTimeout(ctx, snapshotGitTimeout)
	defer cancel()

	out, err := runGitBytes(gctx, rr, "worktree", "list", "--porcelain")
	if err != nil {
		return "", fmt.Errorf("git worktree list: %w", err)
	}

	targetRef := "refs/heads/" + br
	var curWT, curBranch string
	flush := func() (string, bool) {
		if curWT != "" && curBranch == targetRef {
			if info, statErr := os.Stat(curWT); statErr == nil && info.IsDir() {
				return canonicalRepoPath(curWT), true
			}
		}
		curWT = ""
		curBranch = ""
		return "", false
	}
	for _, rawLine := range strings.Split(string(out), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			if match, ok := flush(); ok {
				return match, nil
			}
			continue
		}
		if strings.HasPrefix(line, "worktree ") {
			curWT = strings.TrimSpace(strings.TrimPrefix(line, "worktree "))
		} else if strings.HasPrefix(line, "branch ") {
			curBranch = strings.TrimSpace(strings.TrimPrefix(line, "branch "))
		}
	}
	if match, ok := flush(); ok {
		return match, nil
	}
	return "", nil
}

// resolveBranchHeadSHA resolves refs/heads/<branch> to its exact commit SHA in repoRoot.
func resolveBranchHeadSHA(ctx context.Context, repoRoot, branch string) (string, error) {
	rr := strings.TrimSpace(repoRoot)
	br := strings.TrimPrefix(strings.TrimSpace(branch), "refs/heads/")
	if rr == "" || br == "" || strings.HasPrefix(br, "-") {
		return "", fmt.Errorf("invalid repo_root or branch")
	}
	gctx, cancel := context.WithTimeout(ctx, snapshotGitTimeout)
	defer cancel()

	out, err := runGitBytes(gctx, rr, "rev-parse", "--verify", "--quiet", "refs/heads/"+br)
	if err != nil {
		return "", fmt.Errorf("git rev-parse refs/heads/%s: %w", br, err)
	}
	sha := strings.TrimSpace(string(out))
	if sha == "" {
		return "", fmt.Errorf("empty SHA for refs/heads/%s", br)
	}
	return sha, nil
}

// gitDiffNameOnly returns normalized repo-relative paths changed between fromSHA and toSHA.
// Fails closed if either ref is empty/flag-like or if git diff returns an error.
func gitDiffNameOnly(ctx context.Context, dir, fromSHA, toSHA string) ([]string, error) {
	from := strings.TrimSpace(fromSHA)
	to := strings.TrimSpace(toSHA)
	if from == "" || to == "" || strings.HasPrefix(from, "-") || strings.HasPrefix(to, "-") {
		return nil, fmt.Errorf("invalid diff commit refs %q..%q", from, to)
	}
	gctx, cancel := context.WithTimeout(ctx, snapshotGitTimeout)
	defer cancel()

	out, err := runGitBytes(gctx, dir, "diff", "--name-only", from+".."+to)
	if err != nil {
		return nil, fmt.Errorf("git diff --name-only %s..%s: %w", shortHash(from), shortHash(to), err)
	}
	raw := strings.TrimSpace(string(out))
	if raw == "" {
		return nil, nil
	}
	lines := strings.Split(raw, "\n")
	files := make([]string, 0, len(lines))
	for _, line := range lines {
		f := normalizeScopePath(line)
		if f != "" && f != "." {
			files = append(files, f)
		}
	}
	return files, nil
}

func hashFileOrMissing(path string) string {
	info, err := os.Lstat(path)
	if err != nil {
		return "MISSING"
	}
	if info.Mode()&os.ModeSymlink != 0 {
		target, _ := os.Readlink(path)
		sum := sha256.Sum256([]byte("symlink:" + target))
		return hex.EncodeToString(sum[:])
	}
	if info.IsDir() {
		return "DIR"
	}
	f, err := os.Open(path)
	if err != nil {
		return "UNREADABLE"
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	_, _ = io.Copy(h, io.LimitReader(f, 16*1024*1024))
	return hex.EncodeToString(h.Sum(nil))
}
