package hooks

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

// GuardConflict describes one sibling session claim or active edit blocking a path.
type GuardConflict struct {
	OtherSessionID string   `json:"other_session_id"`
	Branch         string   `json:"branch,omitempty"`
	OverlapPaths   []string `json:"overlap_paths"`
	Source         string   `json:"source,omitempty"` // claimed | touched | worktree
}

// GuardPreCommitResult is the structured result returned by CheckPreCommitGuard / CheckCommandGuard.
type GuardPreCommitResult struct {
	Allowed      bool            `json:"allowed"`
	Action       string          `json:"action,omitempty"` // commit | push
	SessionID    string          `json:"session_id,omitempty"`
	RepoRoot     string          `json:"repo_root,omitempty"`
	WorktreePath string          `json:"worktree_path,omitempty"`
	StagedFiles  []string        `json:"staged_files,omitempty"`
	Blocked      []GuardConflict `json:"blocked,omitempty"`
	Note         string          `json:"note,omitempty"`
}

// EditGuardResult is the structured result returned by CheckEditGuard.
type EditGuardResult struct {
	Allowed      bool            `json:"allowed"`
	SessionID    string          `json:"session_id,omitempty"`
	RepoRoot     string          `json:"repo_root,omitempty"`
	WorktreePath string          `json:"worktree_path,omitempty"`
	RelPath      string          `json:"rel_path,omitempty"`
	Blocked      []GuardConflict `json:"blocked,omitempty"`
	Note         string          `json:"note,omitempty"`
}

var (
	gitCmdSplitRe = regexp.MustCompile(`(?:&&|\|\||;|\||\n|\(|\))`)
	gitDashCRe    = regexp.MustCompile(`-C\s+(?:"([^"]+)"|'([^']+)'|(\S+))`)
	cdCmdRe       = regexp.MustCompile(`^cd\s+(?:"([^"]+)"|'([^']+)'|(\S+))$`)
	gitAddRe      = regexp.MustCompile(`\bgit\b((?:\s+-[cC]\s+(?:"[^"]+"|'[^']+'|\S+)|\s+-[^\s]+)*)\s+(?:add|stage)\b(.*)$`)
	gitCommitRe   = regexp.MustCompile(`\bgit\b((?:\s+-[cC]\s+(?:"[^"]+"|'[^']+'|\S+)|\s+-[^\s]+)*)\s+commit\b(.*)$`)
	gitPushRe     = regexp.MustCompile(`\bgit\b((?:\s+-[cC]\s+(?:"[^"]+"|'[^']+'|\S+)|\s+-[^\s]+)*)\s+push\b`)
	commitAllFlag = regexp.MustCompile(`(?:^|\s)(?:--all|-[a-zA-Z]*a[a-zA-Z]*)(?:\s|$)`)
)

func isPathOrUnder(normPath, prefix string) bool {
	return normPath == prefix || strings.HasPrefix(normPath, prefix+"/")
}

func configuredProtectedPaths() []string {
	raw := strings.TrimSpace(os.Getenv("COORD_PROTECTED_PATHS"))
	if raw == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if norm := normalizeClaimPath(part); norm != "" {
			out = append(out, norm)
		}
	}
	return out
}

func checkPolicyPaths(files []string) []GuardConflict {
	protected := configuredProtectedPaths()
	if len(protected) == 0 {
		return nil
	}
	var blocked []GuardConflict
	for _, f := range files {
		norm := normalizeClaimPath(f)
		if norm == "" {
			continue
		}
		for _, rule := range protected {
			if isPathOrUnder(norm, rule) {
				blocked = append(blocked, GuardConflict{
					OtherSessionID: "protected-paths",
					Branch:         "policy",
					OverlapPaths:   []string{norm},
					Source:         "protected_path",
				})
				break
			}
		}
	}
	return blocked
}

func canonicalWT(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if abs, err := filepath.Abs(p); err == nil {
		p = abs
	}
	if real, err := filepath.EvalSymlinks(p); err == nil {
		p = real
	}
	return filepath.Clean(p)
}

// canonicalTargetPath resolves symlinks even when the leaf file does not exist yet (e.g. write_file).
func canonicalTargetPath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if abs, err := filepath.Abs(p); err == nil {
		p = abs
	}
	if real, err := filepath.EvalSymlinks(p); err == nil {
		return filepath.Clean(real)
	}
	var tail []string
	cur := p
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		tail = append([]string{filepath.Base(cur)}, tail...)
		if real, err := filepath.EvalSymlinks(parent); err == nil {
			parts := append([]string{real}, tail...)
			return filepath.Clean(filepath.Join(parts...))
		}
		cur = parent
	}
	return filepath.Clean(p)
}

func resolveExistingDir(targetPath, cwd string) string {
	if tp := strings.TrimSpace(targetPath); tp != "" {
		dir := filepath.Dir(tp)
		for {
			if fi, err := os.Stat(dir); err == nil && fi.IsDir() {
				return dir
			}
			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			dir = parent
		}
	}
	if c := strings.TrimSpace(cwd); c != "" {
		return c
	}
	wd, _ := os.Getwd()
	return wd
}

func resolveTargetRepoRelPath(ctx context.Context, targetPath, cwd string) (repoRoot, wtPath, branch, headSHA string, behindMain int, relPath string, ok bool) {
	targetPath = strings.TrimSpace(targetPath)
	if targetPath == "" {
		return "", "", "", "", 0, "", false
	}
	if !filepath.IsAbs(targetPath) {
		base := strings.TrimSpace(cwd)
		if base == "" {
			base, _ = os.Getwd()
		}
		targetPath = filepath.Join(base, targetPath)
	}
	dir := resolveExistingDir(targetPath, cwd)
	if dir == "" {
		return "", "", "", "", 0, "", false
	}
	repoRoot, wtPath, branch, headSHA, behindMain, ok = reconcile.ResolveGitInfo(ctx, dir)
	if !ok || repoRoot == "" || wtPath == "" {
		return "", "", "", "", 0, "", false
	}
	canonTarget := canonicalTargetPath(targetPath)
	canonWT := canonicalWT(wtPath)
	rel, err := filepath.Rel(canonWT, canonTarget)
	if err != nil {
		return "", "", "", "", 0, "", false
	}
	rel = filepath.ToSlash(rel)
	if rel == "." || rel == "" || strings.HasPrefix(rel, "../") || rel == ".." {
		return "", "", "", "", 0, "", false
	}
	norm := normalizeClaimPath(rel)
	if norm == "" {
		return "", "", "", "", 0, "", false
	}
	return repoRoot, wtPath, branch, headSHA, behindMain, norm, true
}

func listStagedFiles(ctx context.Context, wtPath string) ([]string, error) {
	gctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(gctx, "git", "-C", wtPath, "diff", "--cached", "--name-only", "--diff-filter=ACMRD")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git diff --cached failed: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	seen := make(map[string]struct{})
	var files []string
	for _, line := range strings.Split(stdout.String(), "\n") {
		p := normalizeClaimPath(line)
		if p == "" {
			continue
		}
		if _, dup := seen[p]; !dup {
			seen[p] = struct{}{}
			files = append(files, p)
		}
	}
	sort.Strings(files)
	return files, nil
}

func resolveSelfSessionID(active []model.SessionRecord, explicitSessionID, canonRoot, canonWT string) string {
	if s := strings.TrimSpace(explicitSessionID); s != "" {
		return s
	}
	for _, s := range active {
		if canonicalWT(s.RepoRoot) == canonRoot && canonicalWT(s.WorktreePath) == canonWT {
			return s.SessionID
		}
	}
	return ""
}

func isSharedAntigravityWorktree(canonWT, sibWT string) bool {
	if canonWT == "" || strings.TrimSpace(sibWT) == "" {
		return false
	}
	return canonicalWT(sibWT) == canonWT && strings.Contains(filepath.ToSlash(canonWT), "/.gemini/antigravity/worktrees/")
}

func shouldSkipSibling(st *store.Store, sib model.SessionRecord, selfID, canonRoot string, now time.Time, stalledAfter time.Duration) bool {
	if sib.Status == model.StatusDone {
		return true
	}
	if canonicalWT(sib.RepoRoot) != canonRoot {
		return true
	}
	if selfID != "" && sib.SessionID == selfID {
		return true
	}
	if rootID := strings.TrimSpace(os.Getenv("ANTIGRAVITY_ROOT_CONVERSATION_ID")); rootID != "" && sib.SessionID == rootID {
		return true
	}
	if stalled, _, _ := reconcile.EvaluateSessionStalled(sib, now, stalledAfter); stalled {
		return true
	}
	if selfID != "" && st != nil {
		if agreed, err := st.HasAgreedCoordination(selfID, sib.SessionID, canonRoot); err == nil && agreed {
			return true
		}
	}
	return false
}

// CheckEditGuard checks whether editing/writing targetPath violates COORD_PROTECTED_PATHS or
// collides with any active, non-stalled sibling session's claimed paths, auto-touched paths,
// or live modified worktree files (Option A).
func CheckEditGuard(ctx context.Context, st *store.Store, targetPath, cwd, explicitSessionID string) (EditGuardResult, error) {
	if strings.TrimSpace(targetPath) == "" {
		return EditGuardResult{Allowed: true, Note: "edit guard skipped"}, nil
	}
	repoRoot, wtPath, _, _, _, relPath, ok := resolveTargetRepoRelPath(ctx, targetPath, cwd)
	if !ok {
		return EditGuardResult{Allowed: true, Note: "target outside git worktree"}, nil
	}

	if policyBlocked := checkPolicyPaths([]string{relPath}); len(policyBlocked) > 0 {
		return EditGuardResult{
			Allowed:      false,
			SessionID:    strings.TrimSpace(explicitSessionID),
			RepoRoot:     repoRoot,
			WorktreePath: wtPath,
			RelPath:      relPath,
			Blocked:      policyBlocked,
		}, nil
	}
	if st == nil {
		return EditGuardResult{Allowed: true, RepoRoot: repoRoot, WorktreePath: wtPath, RelPath: relPath, Note: "edit guard skipped"}, nil
	}

	active, err := st.ListActiveSessions("", false)
	if err != nil {
		return EditGuardResult{}, err
	}

	canonRoot := canonicalWT(repoRoot)
	canonWT := canonicalWT(wtPath)
	selfID := resolveSelfSessionID(active, explicitSessionID, canonRoot, canonWT)
	now := time.Now().UTC()
	stalledAfter := reconcile.StalledThreshold()

	var blocked []GuardConflict
	for _, sib := range active {
		if selfID == "" && canonicalWT(sib.WorktreePath) == canonWT {
			continue
		}
		if isSharedAntigravityWorktree(canonWT, sib.WorktreePath) {
			continue
		}
		if shouldSkipSibling(st, sib, selfID, canonRoot, now, stalledAfter) {
			continue
		}

		// Skip sibling rows registered against the same worktree only when selfID couldn't be identified.
		if ov := findPathOverlaps([]string{relPath}, sib.ClaimedPaths); len(ov) > 0 {
			blocked = append(blocked, GuardConflict{
				OtherSessionID: sib.SessionID,
				Branch:         sib.Branch,
				OverlapPaths:   ov,
				Source:         "claimed",
			})
			continue
		}
		if ov := findPathOverlaps([]string{relPath}, sib.TouchedPaths); len(ov) > 0 {
			blocked = append(blocked, GuardConflict{
				OtherSessionID: sib.SessionID,
				Branch:         sib.Branch,
				OverlapPaths:   ov,
				Source:         "touched",
			})
			continue
		}
		if sib.WorktreePath != "" && canonicalWT(sib.WorktreePath) != canonWT {
			if reconcile.CheckWorktreePathModified(ctx, sib.WorktreePath, relPath) {
				blocked = append(blocked, GuardConflict{
					OtherSessionID: sib.SessionID,
					Branch:         sib.Branch,
					OverlapPaths:   []string{relPath},
					Source:         "worktree",
				})
				continue
			}
		}
	}

	return EditGuardResult{
		Allowed:      len(blocked) == 0,
		SessionID:    selfID,
		RepoRoot:     repoRoot,
		WorktreePath: wtPath,
		RelPath:      relPath,
		Blocked:      blocked,
	}, nil
}

func checkFilesAgainstSiblings(ctx context.Context, st *store.Store, repoRoot, wtPath, explicitSessionID, action string, files []string) (GuardPreCommitResult, error) {
	if len(files) == 0 {
		return GuardPreCommitResult{
			Allowed:      true,
			Action:       action,
			RepoRoot:     repoRoot,
			WorktreePath: wtPath,
			Note:         "no files to check",
		}, nil
	}

	if policyBlocked := checkPolicyPaths(files); len(policyBlocked) > 0 {
		return GuardPreCommitResult{
			Allowed:      false,
			Action:       action,
			SessionID:    strings.TrimSpace(explicitSessionID),
			RepoRoot:     repoRoot,
			WorktreePath: wtPath,
			StagedFiles:  files,
			Blocked:      policyBlocked,
		}, nil
	}
	if st == nil {
		return GuardPreCommitResult{
			Allowed:      true,
			Action:       action,
			RepoRoot:     repoRoot,
			WorktreePath: wtPath,
			StagedFiles:  files,
		}, nil
	}

	active, err := st.ListActiveSessions("", false)
	if err != nil {
		return GuardPreCommitResult{}, err
	}

	canonRoot := canonicalWT(repoRoot)
	canonWT := canonicalWT(wtPath)
	selfID := resolveSelfSessionID(active, explicitSessionID, canonRoot, canonWT)
	now := time.Now().UTC()
	stalledAfter := reconcile.StalledThreshold()

	var blocked []GuardConflict
	for _, sib := range active {
		if selfID == "" && canonicalWT(sib.WorktreePath) == canonWT {
			continue
		}
		if isSharedAntigravityWorktree(canonWT, sib.WorktreePath) {
			continue
		}
		if shouldSkipSibling(st, sib, selfID, canonRoot, now, stalledAfter) {
			continue
		}

		// Check claimed, touched, and live sibling worktree changes.
		if ov := findPathOverlaps(files, sib.ClaimedPaths); len(ov) > 0 {
			blocked = append(blocked, GuardConflict{
				OtherSessionID: sib.SessionID,
				Branch:         sib.Branch,
				OverlapPaths:   ov,
				Source:         "claimed",
			})
			continue
		}
		if ov := findPathOverlaps(files, sib.TouchedPaths); len(ov) > 0 {
			blocked = append(blocked, GuardConflict{
				OtherSessionID: sib.SessionID,
				Branch:         sib.Branch,
				OverlapPaths:   ov,
				Source:         "touched",
			})
			continue
		}
		if sib.WorktreePath != "" && canonicalWT(sib.WorktreePath) != canonWT {
			sibChanged := reconcile.ListWorktreeChangedFiles(ctx, sib.WorktreePath)
			if ov := findPathOverlaps(files, sibChanged); len(ov) > 0 {
				blocked = append(blocked, GuardConflict{
					OtherSessionID: sib.SessionID,
					Branch:         sib.Branch,
					OverlapPaths:   ov,
					Source:         "worktree",
				})
				continue
			}
		}
	}

	return GuardPreCommitResult{
		Allowed:      len(blocked) == 0,
		Action:       action,
		SessionID:    selfID,
		RepoRoot:     repoRoot,
		WorktreePath: wtPath,
		StagedFiles:  files,
		Blocked:      blocked,
	}, nil
}

// CheckPreCommitGuard checks whether staged files in cwd overlap any active non-stalled sibling session's
// claimed paths, touched paths, or live worktree changes. It does not alter git core.hooksPath.
func CheckPreCommitGuard(ctx context.Context, st *store.Store, cwd, explicitSessionID string) (GuardPreCommitResult, error) {
	if strings.TrimSpace(cwd) == "" {
		cwd, _ = os.Getwd()
	}
	repoRoot, wtPath, _, _, _, ok := reconcile.ResolveGitInfo(ctx, cwd)
	if !ok || repoRoot == "" || wtPath == "" {
		return GuardPreCommitResult{Allowed: true, Note: "not inside a git repository"}, nil
	}
	staged, err := listStagedFiles(ctx, wtPath)
	if err != nil {
		return GuardPreCommitResult{}, err
	}
	if len(staged) == 0 {
		return GuardPreCommitResult{
			Allowed:      true,
			Action:       "commit",
			RepoRoot:     repoRoot,
			WorktreePath: wtPath,
			Note:         "no staged files",
		}, nil
	}
	return checkFilesAgainstSiblings(ctx, st, repoRoot, wtPath, explicitSessionID, "commit", staged)
}

func extractGitDirOverride(segment, fallback string) string {
	m := gitDashCRe.FindStringSubmatch(segment)
	if len(m) == 0 {
		return fallback
	}
	var dir string
	for _, g := range m[1:] {
		if g != "" {
			dir = g
			break
		}
	}
	if dir == "" {
		return fallback
	}
	if !filepath.IsAbs(dir) && fallback != "" {
		return filepath.Join(fallback, dir)
	}
	return dir
}

// CheckCommandGuard inspects a shell command line for `git add`/`git stage` (policy locks),
// shell write operations (when policy locks are active), `git commit`, or `git push`
// and validates affected files against Tier-0/Maker locks and active non-stalled sibling sessions.
// Returns checked=false for unrelated commands.
func CheckCommandGuard(ctx context.Context, st *store.Store, commandLine, cwd, explicitSessionID string) (GuardPreCommitResult, bool, error) {
	if strings.TrimSpace(commandLine) == "" {
		return GuardPreCommitResult{Allowed: true}, false, nil
	}
	policyActive := len(configuredProtectedPaths()) > 0
	if !policyActive && !strings.Contains(commandLine, "git") {
		return GuardPreCommitResult{Allowed: true}, false, nil
	}
	if st == nil && !policyActive {
		return GuardPreCommitResult{Allowed: true}, false, nil
	}
	if strings.TrimSpace(cwd) == "" {
		cwd, _ = os.Getwd()
	}

	hasGitAdd := gitAddRe.MatchString(commandLine)
	const noclobberPlaceholder = "__COORD_NOCLOBBER_REDIRECT__"
	segments := gitCmdSplitRe.Split(strings.ReplaceAll(commandLine, ">|", noclobberPlaceholder), -1)
	for i := range segments {
		segments[i] = strings.ReplaceAll(segments[i], noclobberPlaceholder, ">|")
	}
	curCwd := cwd

	var lastRes GuardPreCommitResult
	checkedAny := false

	for _, seg := range segments {
		seg = strings.TrimSpace(seg)
		if seg == "" {
			continue
		}
		// Track `cd <dir>` across chained and subshell segments.
		if cdm := cdCmdRe.FindStringSubmatch(seg); cdm != nil {
			for _, g := range cdm[1:] {
				if g != "" {
					if filepath.IsAbs(g) {
						curCwd = g
					} else {
						curCwd = filepath.Join(curCwd, g)
					}
					break
				}
			}
			continue
		}
		if policyActive {
			if am := gitAddRe.FindStringSubmatch(seg); am != nil {
				targetDir := extractGitDirOverride(am[1], curCwd)
				repoRoot, wtPath, _, _, _, ok := reconcile.ResolveGitInfo(ctx, targetDir)
				if ok && repoRoot != "" && wtPath != "" {
					addTargets := parseGitAddTargets(ctx, targetDir, wtPath, am[2])
					if policyBlocked := checkPolicyPaths(addTargets); len(policyBlocked) > 0 {
						return GuardPreCommitResult{
							Allowed:      false,
							Action:       "add",
							SessionID:    strings.TrimSpace(explicitSessionID),
							RepoRoot:     repoRoot,
							WorktreePath: wtPath,
							StagedFiles:  addTargets,
							Blocked:      policyBlocked,
						}, true, nil
					}
					lastRes = GuardPreCommitResult{
						Allowed:      true,
						Action:       "add",
						SessionID:    strings.TrimSpace(explicitSessionID),
						RepoRoot:     repoRoot,
						WorktreePath: wtPath,
						StagedFiles:  addTargets,
					}
					checkedAny = true
				}
				continue
			}
		}
		if cm := gitCommitRe.FindStringSubmatch(seg); cm != nil {
			targetDir := extractGitDirOverride(cm[1], curCwd)
			repoRoot, wtPath, _, _, _, ok := reconcile.ResolveGitInfo(ctx, targetDir)
			if !ok || repoRoot == "" || wtPath == "" {
				continue
			}
			staged, err := listStagedFiles(ctx, wtPath)
			if err != nil {
				return GuardPreCommitResult{}, true, err
			}
			// V3 fix: ALWAYS union dirty files when `git add`/`git stage` or `-a`/`-am` is present, even if len(staged) > 0.
			if hasGitAdd || commitAllFlag.MatchString(cm[2]) || len(staged) == 0 {
				if dirty, derr := reconcile.ListWorktreeDirtyFiles(ctx, wtPath); derr == nil {
					seen := make(map[string]struct{}, len(staged)+len(dirty))
					for _, f := range staged {
						seen[f] = struct{}{}
					}
					for _, f := range dirty {
						if _, ok := seen[f]; !ok {
							seen[f] = struct{}{}
							staged = append(staged, f)
						}
					}
					sort.Strings(staged)
				}
			}
			res, err := checkFilesAgainstSiblings(ctx, st, repoRoot, wtPath, explicitSessionID, "commit", staged)
			if err != nil || !res.Allowed {
				return res, true, err
			}
			lastRes = res
			checkedAny = true
			continue
		}
		if pm := gitPushRe.FindStringSubmatch(seg); pm != nil {
			targetDir := extractGitDirOverride(pm[1], curCwd)
			repoRoot, wtPath, _, _, _, ok := reconcile.ResolveGitInfo(ctx, targetDir)
			if !ok || repoRoot == "" || wtPath == "" {
				continue
			}
			diffFiles := reconcile.ListWorktreeBranchDiffFiles(ctx, wtPath)
			res, err := checkFilesAgainstSiblings(ctx, st, repoRoot, wtPath, explicitSessionID, "push", diffFiles)
			if err != nil || !res.Allowed {
				return res, true, err
			}
			lastRes = res
			checkedAny = true
			continue
		}
		if policyActive {
			if rawTargets := extractShellWriteTargets(seg); len(rawTargets) > 0 {
				repoRoot, wtPath, _, _, _, ok := reconcile.ResolveGitInfo(ctx, curCwd)
				var relTargets []string
				for _, rt := range rawTargets {
					if ok && wtPath != "" {
						abs := rt
						if !filepath.IsAbs(abs) {
							abs = filepath.Join(curCwd, abs)
						}
						if rel, err := filepath.Rel(canonicalWT(wtPath), canonicalTargetPath(abs)); err == nil {
							relSlash := filepath.ToSlash(rel)
							if relSlash != "." && relSlash != ".." && !strings.HasPrefix(relSlash, "../") {
								if norm := normalizeClaimPath(relSlash); norm != "" {
									relTargets = append(relTargets, norm)
									continue
								}
							}
						}
					}
					// Also resolve targets pointing directly into another repo/worktree (e.g. > /repo/AGENTS.md).
					if tRoot, tWT, _, _, _, tRel, tok := resolveTargetRepoRelPath(ctx, rt, curCwd); tok {
						if !ok {
							repoRoot, wtPath = tRoot, tWT
							ok = true
						}
						if blocked := checkPolicyPaths([]string{tRel}); len(blocked) > 0 {
							return GuardPreCommitResult{
								Allowed:      false,
								Action:       "shell_write",
								SessionID:    strings.TrimSpace(explicitSessionID),
								RepoRoot:     tRoot,
								WorktreePath: tWT,
								StagedFiles:  []string{tRel},
								Blocked:      blocked,
							}, true, nil
						}
					}
				}
				if len(relTargets) > 0 {
					sort.Strings(relTargets)
					if policyBlocked := checkPolicyPaths(relTargets); len(policyBlocked) > 0 {
						return GuardPreCommitResult{
							Allowed:      false,
							Action:       "shell_write",
							SessionID:    strings.TrimSpace(explicitSessionID),
							RepoRoot:     repoRoot,
							WorktreePath: wtPath,
							StagedFiles:  relTargets,
							Blocked:      policyBlocked,
						}, true, nil
					}
				}
			}
		}
	}

	if checkedAny {
		return lastRes, true, nil
	}
	return GuardPreCommitResult{Allowed: true}, false, nil
}

func splitShellTokens(seg string) []string {
	var tokens []string
	var cur strings.Builder
	inToken := false
	quote := byte(0)
	escaped := false

	for i := 0; i < len(seg); i++ {
		ch := seg[i]
		if escaped {
			cur.WriteByte(ch)
			inToken = true
			escaped = false
			continue
		}
		if quote == '\'' {
			if ch == '\'' {
				quote = 0
			} else {
				cur.WriteByte(ch)
			}
			inToken = true
			continue
		}
		if ch == '\\' {
			escaped = true
			inToken = true
			continue
		}
		if quote == '"' {
			if ch == '"' {
				quote = 0
			} else {
				cur.WriteByte(ch)
			}
			inToken = true
			continue
		}
		if ch == '\'' || ch == '"' {
			quote = ch
			inToken = true
			continue
		}
		if ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' {
			if inToken {
				tokens = append(tokens, cur.String())
				cur.Reset()
				inToken = false
			}
			continue
		}
		cur.WriteByte(ch)
		inToken = true
	}
	if inToken {
		tokens = append(tokens, cur.String())
	}
	return tokens
}

func extractShellRedirectTargets(seg string) []string {
	var targets []string
	quote := byte(0)
	escaped := false
	for i := 0; i < len(seg); i++ {
		ch := seg[i]
		if escaped {
			escaped = false
			continue
		}
		if quote == '\'' {
			if ch == '\'' {
				quote = 0
			}
			continue
		}
		if ch == '\\' {
			escaped = true
			continue
		}
		if quote == '"' {
			if ch == '"' {
				quote = 0
			}
			continue
		}
		if ch == '\'' || ch == '"' {
			quote = ch
			continue
		}
		if ch != '>' {
			continue
		}
		j := i + 1
		if j < len(seg) && (seg[j] == '>' || seg[j] == '|') {
			j++
		}
		for j < len(seg) && (seg[j] == ' ' || seg[j] == '\t') {
			j++
		}
		if j >= len(seg) {
			break
		}
		if seg[j] == '&' {
			i = j
			continue
		}
		var tok strings.Builder
		tQuote := byte(0)
		tEsc := false
		for j < len(seg) {
			c := seg[j]
			if tEsc {
				tok.WriteByte(c)
				tEsc = false
				j++
				continue
			}
			if tQuote == '\'' {
				if c == '\'' {
					tQuote = 0
				} else {
					tok.WriteByte(c)
				}
				j++
				continue
			}
			if c == '\\' {
				tEsc = true
				j++
				continue
			}
			if tQuote == '"' {
				if c == '"' {
					tQuote = 0
				} else {
					tok.WriteByte(c)
				}
				j++
				continue
			}
			if c == '\'' || c == '"' {
				tQuote = c
				j++
				continue
			}
			if c == ' ' || c == '\t' || c == '<' || c == '>' {
				break
			}
			tok.WriteByte(c)
			j++
		}
		target := strings.TrimSpace(tok.String())
		if target != "" && target != "/dev/null" {
			targets = append(targets, target)
		}
		i = j - 1
	}
	return targets
}

func extractShellWriteTargets(seg string) []string {
	var out []string
	out = append(out, extractShellRedirectTargets(seg)...)

	tokens := splitShellTokens(seg)
	if len(tokens) == 0 {
		return out
	}
	cmd := filepath.Base(tokens[0])
	args := tokens[1:]

	switch cmd {
	case "tee", "rm":
		afterDD := false
		for _, a := range args {
			if !afterDD && a == "--" {
				afterDD = true
				continue
			}
			if !afterDD && strings.HasPrefix(a, "-") {
				continue
			}
			if a != "" {
				out = append(out, a)
			}
		}
	case "mv":
		afterDD := false
		for _, a := range args {
			if !afterDD && a == "--" {
				afterDD = true
				continue
			}
			if !afterDD && strings.HasPrefix(a, "-t") && len(a) > 2 {
				out = append(out, a[2:])
				continue
			}
			if !afterDD && strings.HasPrefix(a, "--target-directory=") {
				out = append(out, strings.TrimPrefix(a, "--target-directory="))
				continue
			}
			if !afterDD && strings.HasPrefix(a, "-") {
				continue
			}
			if a != "" {
				out = append(out, a)
			}
		}
	case "cp":
		afterDD := false
		var pos []string
		for i := 0; i < len(args); i++ {
			a := args[i]
			if !afterDD && a == "--" {
				afterDD = true
				continue
			}
			if !afterDD && (a == "-t" || a == "--target-directory") && i+1 < len(args) {
				out = append(out, args[i+1])
				i++
				continue
			}
			if !afterDD && strings.HasPrefix(a, "-t") && len(a) > 2 {
				out = append(out, a[2:])
				continue
			}
			if !afterDD && strings.HasPrefix(a, "--target-directory=") {
				out = append(out, strings.TrimPrefix(a, "--target-directory="))
				continue
			}
			if !afterDD && strings.HasPrefix(a, "-") {
				continue
			}
			if a != "" {
				pos = append(pos, a)
			}
		}
		if len(pos) > 0 {
			out = append(out, pos[len(pos)-1])
		}
	case "sed":
		inPlace := false
		afterDD := false
		hasScriptFlag := false
		var pos []string
		for i := 0; i < len(args); i++ {
			a := args[i]
			if !afterDD && a == "--" {
				afterDD = true
				continue
			}
			if !afterDD && strings.HasPrefix(a, "-") && len(a) > 1 {
				if a == "-i" {
					inPlace = true
					// BSD sed uses a separate empty/suffix argument right after `-i`.
					if i+1 < len(args) && (args[i+1] == "" || strings.HasPrefix(args[i+1], ".")) {
						i++
					}
					continue
				}
				if strings.HasPrefix(a, "--in-place") {
					inPlace = true
					continue
				}
				if !strings.HasPrefix(a, "--") && strings.ContainsRune(a[1:], 'i') {
					inPlace = true
				}
				if a == "-e" || a == "-f" || a == "--expression" || a == "--file" {
					hasScriptFlag = true
					if i+1 < len(args) {
						i++
					}
				} else if strings.HasPrefix(a, "--expression=") || strings.HasPrefix(a, "--file=") {
					hasScriptFlag = true
				}
				continue
			}
			if a != "" {
				pos = append(pos, a)
			}
		}
		if inPlace {
			start := 0
			if !hasScriptFlag && len(pos) > 0 {
				start = 1
			}
			out = append(out, pos[start:]...)
		}
	}
	return out
}

func parseGitAddTargets(ctx context.Context, targetDir, wtPath, rawArgs string) []string {
	tokens := strings.Fields(rawArgs)
	afterDoubleDash := false
	includeAll := false
	var explicit []string
	for _, tok := range tokens {
		tok = strings.Trim(tok, `"'`)
		if tok == "" {
			continue
		}
		if !afterDoubleDash {
			if tok == "--" {
				afterDoubleDash = true
				continue
			}
			if tok == "--all" || tok == "--update" {
				includeAll = true
				continue
			}
			if strings.HasPrefix(tok, "-") && !strings.HasPrefix(tok, "--") && len(tok) > 1 {
				// Any short flag cluster containing A, u, or a (e.g. -Au, -fA, -uA, -A.)
				// triggers a full-repo dirty-file Tier-0 scan.
				if strings.ContainsAny(tok[1:], "Aua") {
					includeAll = true
				}
				continue
			}
			if strings.HasPrefix(tok, "--") {
				continue
			}
		}
		if tok == "." || tok == "./" {
			includeAll = true
			continue
		}
		abs := tok
		if !filepath.IsAbs(abs) {
			abs = filepath.Join(targetDir, abs)
		}
		rel, err := filepath.Rel(canonicalWT(wtPath), canonicalTargetPath(abs))
		if err == nil {
			relSlash := filepath.ToSlash(rel)
			if relSlash == "." {
				includeAll = true
				continue
			}
			if !strings.HasPrefix(relSlash, "../") && relSlash != ".." {
				if norm := normalizeClaimPath(relSlash); norm != "" {
					explicit = append(explicit, norm)
				}
			}
		}
	}

	seen := make(map[string]struct{}, len(explicit))
	var out []string
	addUnique := func(p string) {
		n := normalizeClaimPath(p)
		if n == "" {
			return
		}
		if _, dup := seen[n]; !dup {
			seen[n] = struct{}{}
			out = append(out, n)
		}
	}
	for _, p := range explicit {
		addUnique(p)
	}
	if dirty, err := reconcile.ListWorktreeDirtyFiles(ctx, wtPath); err == nil {
		for _, df := range dirty {
			nd := normalizeClaimPath(df)
			if includeAll {
				addUnique(nd)
				continue
			}
			for _, ep := range explicit {
				if isPathOrUnder(nd, ep) {
					addUnique(nd)
					break
				}
			}
		}
	}
	sort.Strings(out)
	return out
}
