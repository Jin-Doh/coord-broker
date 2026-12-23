package reconcile

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const gitTimeout = 3 * time.Second

func withGitTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		return context.WithTimeout(context.Background(), gitTimeout)
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, gitTimeout)
}

func runGit(ctx context.Context, dir string, args ...string) ([]byte, error) {
	cmdArgs := make([]string, 0, len(args)+2)
	cmdArgs = append(cmdArgs, "-C", dir)
	cmdArgs = append(cmdArgs, args...)
	cmd := exec.CommandContext(ctx, "git", cmdArgs...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git %s in %s: %w (%s)", strings.Join(args, " "), dir, err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

func canonicalPath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	abs, err := filepath.Abs(p)
	if err == nil {
		p = abs
	}
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		p = resolved
	}
	return filepath.Clean(p)
}

// ResolveGitInfo resolves local git metadata for cwd without performing network I/O.
// repoRoot is normalized to the main repository root via --git-common-dir so sibling worktrees share the same key.
func ResolveGitInfo(ctx context.Context, cwd string) (repoRoot, worktreePath, branch, headSHA string, behindMain int, ok bool) {
	cwd = strings.TrimSpace(cwd)
	if cwd == "" {
		return "", "", "", "", 0, false
	}

	gctx, cancel := withGitTimeout(ctx)
	defer cancel()

	topBytes, err := runGit(gctx, cwd, "rev-parse", "--show-toplevel")
	if err != nil {
		return "", "", "", "", 0, false
	}
	worktreePath = canonicalPath(string(topBytes))

	commonBytes, err := runGit(gctx, cwd, "rev-parse", "--git-common-dir")
	if err != nil {
		return "", "", "", "", 0, false
	}
	commonDir := strings.TrimSpace(string(commonBytes))
	if !filepath.IsAbs(commonDir) {
		commonDir = filepath.Join(cwd, commonDir)
	}
	commonDir = canonicalPath(commonDir)
	if filepath.Base(commonDir) == ".git" {
		repoRoot = canonicalPath(filepath.Dir(commonDir))
	} else {
		repoRoot = commonDir
	}

	if branchBytes, err := runGit(gctx, worktreePath, "branch", "--show-current"); err == nil {
		branch = strings.TrimSpace(string(branchBytes))
	}

	if shaBytes, err := runGit(gctx, worktreePath, "rev-parse", "HEAD"); err == nil {
		headSHA = strings.TrimSpace(string(shaBytes))
	}

	behindMain = queryBehindMain(gctx, worktreePath)
	return repoRoot, worktreePath, branch, headSHA, behindMain, true
}

func queryBehindMain(ctx context.Context, wtPath string) int {
	out, err := runGit(ctx, wtPath, "rev-list", "--count", "HEAD..origin/main")
	if err != nil {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func queryDirtyFiles(ctx context.Context, wtPath string) ([]string, error) {
	out, err := runGit(ctx, wtPath, "status", "--porcelain", "-uall", "-z")
	if err != nil {
		return nil, err
	}
	tokens := bytes.Split(out, []byte{0})
	seen := make(map[string]struct{})
	files := make([]string, 0)

	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		if len(tok) < 4 {
			continue
		}
		x := tok[0]
		y := tok[1]
		p := normalizeRelPath(string(tok[3:]))
		if p != "" {
			if _, exists := seen[p]; !exists {
				seen[p] = struct{}{}
				files = append(files, p)
			}
		}
		// In porcelain -z mode, rename/copy entries emit an extra NUL-terminated source path.
		if x == 'R' || x == 'C' || y == 'R' || y == 'C' {
			i++
		}
	}
	sort.Strings(files)
	return files, nil
}

func queryBranchDiffFiles(ctx context.Context, wtPath string) []string {
	out, err := runGit(ctx, wtPath, "diff", "--name-only", "origin/main...HEAD")
	if err != nil {
		return []string{}
	}
	lines := strings.Split(string(out), "\n")
	seen := make(map[string]struct{}, len(lines))
	files := make([]string, 0, len(lines))
	for _, line := range lines {
		p := normalizeRelPath(line)
		if p == "" {
			continue
		}
		if _, exists := seen[p]; !exists {
			seen[p] = struct{}{}
			files = append(files, p)
		}
	}
	sort.Strings(files)
	return files
}

type parsedWorktree struct {
	path   string
	head   string
	branch string
	bare   bool
}

func parseWorktreeListPorcelain(raw []byte) []parsedWorktree {
	var (
		out     []parsedWorktree
		current parsedWorktree
		active  bool
	)
	flush := func() {
		if active && current.path != "" {
			out = append(out, current)
		}
		current = parsedWorktree{}
		active = false
	}

	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			flush()
			continue
		}
		switch {
		case strings.HasPrefix(line, "worktree "):
			active = true
			current.path = strings.TrimPrefix(line, "worktree ")
		case strings.HasPrefix(line, "HEAD "):
			current.head = strings.TrimPrefix(line, "HEAD ")
		case strings.HasPrefix(line, "branch "):
			ref := strings.TrimPrefix(line, "branch ")
			current.branch = strings.TrimPrefix(ref, "refs/heads/")
		case line == "bare":
			current.bare = true
		}
	}
	flush()
	return out
}

func normalizeRelPath(p string) string {
	p = strings.TrimSpace(strings.ReplaceAll(p, "\\", "/"))
	if p == "" {
		return ""
	}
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

func pathCovers(claim, target string) bool {
	c := normalizeRelPath(claim)
	t := normalizeRelPath(target)
	if c == "" || t == "" {
		return false
	}
	return t == c || strings.HasPrefix(t, c+"/")
}

func pathsOverlap(a, b string) (string, bool) {
	na := normalizeRelPath(a)
	nb := normalizeRelPath(b)
	if na == "" || nb == "" {
		return "", false
	}
	if na == nb {
		return na, true
	}
	if strings.HasPrefix(nb, na+"/") {
		return nb, true
	}
	if strings.HasPrefix(na, nb+"/") {
		return na, true
	}
	return "", false
}

func isClaimed(file string, claims []string) bool {
	for _, claim := range claims {
		if pathCovers(claim, file) {
			return true
		}
	}
	return false
}

func uniqueSorted(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s == "" {
			continue
		}
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	if len(out) == 0 {
		return nil
	}
	sort.Strings(out)
	return out
}

// InspectRepo inspects live git worktrees for repoRoot and reconciles them against registered sessions.
func InspectRepo(ctx context.Context, st *store.Store, repoRoot string, includeDone bool) ([]model.ReconciledSession, []model.WorktreeSnapshot, error) {
	canonRoot := canonicalPath(repoRoot)
	if canonRoot == "" {
		return nil, nil, fmt.Errorf("repoRoot is required")
	}
	if rr, _, _, _, _, ok := ResolveGitInfo(ctx, canonRoot); ok && rr != "" {
		canonRoot = canonicalPath(rr)
	}

	gctx, cancel := withGitTimeout(ctx)
	defer cancel()

	rawList, err := runGit(gctx, canonRoot, "worktree", "list", "--porcelain")
	if err != nil {
		return nil, nil, err
	}

	parsed := parseWorktreeListPorcelain(rawList)
	snapshots := make([]model.WorktreeSnapshot, 0, len(parsed))
	wtByPath := make(map[string]*model.WorktreeSnapshot, len(parsed))

	for _, wt := range parsed {
		if wt.bare {
			continue
		}
		wtPath := canonicalPath(wt.path)
		dirty, err := queryDirtyFiles(gctx, wtPath)
		if err != nil {
			return nil, nil, err
		}
		diffFiles := queryBranchDiffFiles(gctx, wtPath)
		behind := queryBehindMain(gctx, wtPath)

		snap := model.WorktreeSnapshot{
			RepoRoot:        canonRoot,
			WorktreePath:    wtPath,
			Branch:          wt.branch,
			HeadSHA:         wt.head,
			BehindMain:      behind,
			DirtyFiles:      dirty,
			BranchDiffFiles: diffFiles,
		}
		snapshots = append(snapshots, snap)
	}
	for i := range snapshots {
		wtByPath[snapshots[i].WorktreePath] = &snapshots[i]
	}

	allSessions, err := st.ListActiveSessions("", includeDone)
	if err != nil {
		return nil, nil, err
	}

	reconciled := make([]model.ReconciledSession, 0)
	now := time.Now().UTC()
	stalledAfter := StalledThreshold()
	for _, sess := range allSessions {
		if canonicalPath(sess.RepoRoot) != canonRoot {
			continue
		}
		stalled, stalledReason, idleSec := EvaluateSessionStalled(sess, now, stalledAfter)
		rs := model.ReconciledSession{
			Session:       sess,
			Stalled:       stalled,
			StalledReason: stalledReason,
			IdleSeconds:   idleSec,
		}
		if snap, ok := wtByPath[canonicalPath(sess.WorktreePath)]; ok {
			snapCopy := *snap
			rs.Worktree = &snapCopy

			var unclaimed []string
			for _, f := range snap.DirtyFiles {
				if !isClaimed(f, sess.ClaimedPaths) {
					unclaimed = append(unclaimed, f)
				}
			}
			for _, f := range snap.BranchDiffFiles {
				if !isClaimed(f, sess.ClaimedPaths) {
					unclaimed = append(unclaimed, f)
				}
			}
			rs.UnclaimedFiles = uniqueSorted(unclaimed)
		}
		reconciled = append(reconciled, rs)
	}

	// Detect pairwise conflicts across active (non-done, non-stalled) sessions.
	for i := 0; i < len(reconciled); i++ {
		if reconciled[i].Session.Status == model.StatusDone || reconciled[i].Stalled {
			continue
		}
		sidI := reconciled[i].Session.SessionID
		wtI := canonicalPath(reconciled[i].Session.WorktreePath)
		for j := i + 1; j < len(reconciled); j++ {
			if reconciled[j].Session.Status == model.StatusDone || reconciled[j].Stalled {
				continue
			}
			sidJ := reconciled[j].Session.SessionID
			if agreed, agreeErr := st.HasAgreedCoordination(sidI, sidJ, canonRoot); agreeErr == nil && agreed {
				continue
			}
			wtJ := canonicalPath(reconciled[j].Session.WorktreePath)
			diffWorktrees := wtI != "" && wtJ != "" && wtI != wtJ

			pathsI := append(append([]string(nil), reconciled[i].Session.ClaimedPaths...), reconciled[i].Session.TouchedPaths...)
			pathsJ := append(append([]string(nil), reconciled[j].Session.ClaimedPaths...), reconciled[j].Session.TouchedPaths...)
			if diffWorktrees {
				pathsI = append(pathsI, reconciled[i].UnclaimedFiles...)
				pathsJ = append(pathsJ, reconciled[j].UnclaimedFiles...)
			}

			var overlapPaths []string
			for _, pa := range pathsI {
				for _, pb := range pathsJ {
					if ov, ok := pathsOverlap(pa, pb); ok {
						overlapPaths = append(overlapPaths, ov)
					}
				}
			}
			overlapPaths = uniqueSorted(overlapPaths)

			var unwaivedPaths []string
			var matchedWaiverIDs []string
			for _, p := range overlapPaths {
				waivers, wErr := st.MatchingPairPathWaivers(canonRoot, sidI, sidJ, p)
				if wErr == nil && len(waivers) > 0 {
					for _, w := range waivers {
						matchedWaiverIDs = append(matchedWaiverIDs, w.WaiverID)
					}
					continue
				}
				unwaivedPaths = append(unwaivedPaths, p)
			}
			unwaivedPaths = uniqueSorted(unwaivedPaths)
			matchedWaiverIDs = uniqueSorted(matchedWaiverIDs)

			resSet := make(map[string]struct{}, len(reconciled[i].Session.ClaimedResources))
			for _, r := range reconciled[i].Session.ClaimedResources {
				if tr := strings.TrimSpace(r); tr != "" {
					resSet[tr] = struct{}{}
				}
			}
			var overlapResources []string
			for _, r := range reconciled[j].Session.ClaimedResources {
				tr := strings.TrimSpace(r)
				if _, ok := resSet[tr]; ok && tr != "" {
					overlapResources = append(overlapResources, tr)
				}
			}
			overlapResources = uniqueSorted(overlapResources)

			if len(unwaivedPaths) > 0 || len(overlapResources) > 0 {
				severity := model.ConflictSeverityOverlap
				detail := "Overlapping path/resource claim"
				var mergeFiles []string
				if diffWorktrees && len(unwaivedPaths) > 0 {
					severity, mergeFiles, detail = probeWorktreePairMerge(gctx, canonRoot, wtI, wtJ, unwaivedPaths)
				}
				reconciled[i].Conflicts = append(reconciled[i].Conflicts, model.ConflictInfo{
					OtherSessionID:     sidJ,
					OverlapPaths:       unwaivedPaths,
					OverlapResources:   overlapResources,
					Severity:           severity,
					MergeConflictFiles: mergeFiles,
					MergeDetail:        detail,
					WaiverIDs:          matchedWaiverIDs,
				})
				reconciled[j].Conflicts = append(reconciled[j].Conflicts, model.ConflictInfo{
					OtherSessionID:     sidI,
					OverlapPaths:       unwaivedPaths,
					OverlapResources:   overlapResources,
					Severity:           severity,
					MergeConflictFiles: mergeFiles,
					MergeDetail:        detail,
					WaiverIDs:          matchedWaiverIDs,
				})
			}
		}
	}

	return reconciled, snapshots, nil
}

// CheckWorktreePathModified reports whether relPath has uncommitted changes or commits ahead of origin/main
// in wtPath. Uses a short timeout (400ms) for fast PreToolUse hook execution.
func CheckWorktreePathModified(ctx context.Context, wtPath, relPath string) bool {
	wtPath = strings.TrimSpace(wtPath)
	rel := normalizeRelPath(relPath)
	if wtPath == "" || rel == "" {
		return false
	}
	gctx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
	defer cancel()
	if out, err := runGit(gctx, wtPath, "status", "--porcelain", "--", rel); err == nil && len(bytes.TrimSpace(out)) > 0 {
		return true
	}
	if out, err := runGit(gctx, wtPath, "diff", "--name-only", "origin/main...HEAD", "--", rel); err == nil && len(bytes.TrimSpace(out)) > 0 {
		return true
	}
	return false
}

// HasOriginMainRef reports whether origin/main exists in wtPath.
func HasOriginMainRef(ctx context.Context, wtPath string) bool {
	wtPath = strings.TrimSpace(wtPath)
	if wtPath == "" {
		return false
	}
	gctx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
	defer cancel()
	_, err := runGit(gctx, wtPath, "rev-parse", "--verify", "--quiet", "origin/main")
	return err == nil
}

// ListWorktreeBranchDiffFilesStrict returns files changed in origin/main...HEAD and propagates errors
// (failing closed when origin/main is absent or git fails).
func ListWorktreeBranchDiffFilesStrict(ctx context.Context, wtPath string) ([]string, error) {
	wtPath = strings.TrimSpace(wtPath)
	if wtPath == "" {
		return nil, fmt.Errorf("worktree path is required")
	}
	gctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if _, err := runGit(gctx, wtPath, "rev-parse", "--verify", "--quiet", "origin/main"); err != nil {
		return nil, fmt.Errorf("origin/main ref unavailable: %w", err)
	}
	out, err := runGit(gctx, wtPath, "diff", "--name-only", "origin/main...HEAD")
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(out), "\n")
	seen := make(map[string]struct{}, len(lines))
	files := make([]string, 0, len(lines))
	for _, line := range lines {
		p := normalizeRelPath(line)
		if p == "" {
			continue
		}
		if _, exists := seen[p]; !exists {
			seen[p] = struct{}{}
			files = append(files, p)
		}
	}
	sort.Strings(files)
	return files, nil
}

// ListWorktreeChangedFilesStrict returns dirty + branch-diff files and propagates git errors
// (so callers can fail safe instead of mistaking a git timeout/index.lock for a clean worktree).
func ListWorktreeChangedFilesStrict(ctx context.Context, wtPath string) ([]string, error) {
	wtPath = strings.TrimSpace(wtPath)
	if wtPath == "" {
		return nil, fmt.Errorf("worktree path is required")
	}
	gctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	dirty, err := queryDirtyFiles(gctx, wtPath)
	if err != nil {
		return nil, err
	}
	diff, err := ListWorktreeBranchDiffFilesStrict(gctx, wtPath)
	if err != nil {
		return nil, err
	}
	return uniqueSorted(append(dirty, diff...)), nil
}

// ListWorktreeChangedFiles returns unique sorted dirty and branch-diff files (relative to origin/main) in wtPath.
func ListWorktreeChangedFiles(ctx context.Context, wtPath string) []string {
	wtPath = strings.TrimSpace(wtPath)
	if wtPath == "" {
		return nil
	}
	gctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	var combined []string
	if dirty, err := queryDirtyFiles(gctx, wtPath); err == nil {
		combined = append(combined, dirty...)
	}
	combined = append(combined, queryBranchDiffFiles(gctx, wtPath)...)
	return uniqueSorted(combined)
}

// ListWorktreeDirtyFiles returns unique sorted uncommitted (staged, unstaged, untracked) files in wtPath.
func ListWorktreeDirtyFiles(ctx context.Context, wtPath string) ([]string, error) {
	wtPath = strings.TrimSpace(wtPath)
	if wtPath == "" {
		return nil, nil
	}
	gctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return queryDirtyFiles(gctx, wtPath)
}

// ListWorktreeBranchDiffFiles returns unique sorted files changed in origin/main...HEAD for wtPath.
func ListWorktreeBranchDiffFiles(ctx context.Context, wtPath string) []string {
	wtPath = strings.TrimSpace(wtPath)
	if wtPath == "" {
		return nil
	}
	gctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return queryBranchDiffFiles(gctx, wtPath)
}
