package reconcile

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

const mergeProbeTimeout = 2 * time.Second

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
		if err := copyFile(idxPath, tmpIdx); err != nil {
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

	// Stage only existing/tracked overlapping paths into the temporary index.
	var addTargets []string
	for _, rel := range overlapPaths {
		rel = normalizeRelPath(rel)
		if rel == "" {
			continue
		}
		abs := filepath.Join(wtPath, filepath.FromSlash(rel))
		if _, statErr := os.Stat(abs); statErr == nil {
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
