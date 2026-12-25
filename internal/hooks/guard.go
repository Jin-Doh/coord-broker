package hooks

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/url"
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
	"mvdan.cc/sh/v3/syntax"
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
	Advisory     []GuardConflict `json:"advisory,omitempty"`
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
	Advisory     []GuardConflict `json:"advisory,omitempty"`
	Note         string          `json:"note,omitempty"`
}

var (
	gitCmdSplitRe = regexp.MustCompile(`(?:&&|\|\||;|\||\n|\(|\))`)
	gitDashCRe    = regexp.MustCompile(`-C\s+(?:"([^"]+)"|'([^']+)'|(\S+))`)
	cdCmdRe       = regexp.MustCompile(`^cd\s+(?:"([^"]+)"|'([^']+)'|(\S+))$`)
	gitAddRe      = regexp.MustCompile(`\bgit\b((?:\s+-[cC]\s+(?:"[^"]+"|'[^']+'|\S+)|\s+-[^\s]+)*)\s+(?:add|stage)\b(.*)$`)
	gitCommitRe   = regexp.MustCompile(`\bgit\b((?:\s+-[cC]\s+(?:"[^"]+"|'[^']+'|\S+)|\s+-[^\s]+)*)\s+commit\b(.*)$`)
	gitPushRe     = regexp.MustCompile(`\bgit\b((?:\s+-[cC]\s+(?:"[^"]+"|'[^']+'|\S+)|\s+-[^\s]+)*)\s+push\b`)
	mrCreateRe    = regexp.MustCompile(`\b(?:glab\s+mr\s+create|gh\s+pr\s+create)\b`)
	commitAllFlag = regexp.MustCompile(`(?:^|\s)(?:--all|-[a-zA-Z]*a[a-zA-Z]*)(?:\s|$)`)

	tier0ExactPaths = []string{
		"AGENTS.md",
		".gitlab-ci.yml",
		".coord-policy.json",
	}
	tier0DirPrefixes = []string{
		".github/workflows",
		"db/migrations",
		"migrations",
	}
	serialMergeTrainPrefixes = []string{
		"db/migrations",
		"migrations",
		"deploy",
	}
)

// RepoPolicyConfig defines optional per-repository policy overrides loaded from <repoRoot>/.coord-policy.json.
type RepoPolicyConfig struct {
	Tier0ExactPaths          []string `json:"tier0_exact_paths,omitempty"`
	Tier0DirPrefixes         []string `json:"tier0_dir_prefixes,omitempty"`
	SerialMergeTrainPrefixes []string `json:"serial_merge_train_prefixes,omitempty"`
	ProtectedPaths           []string `json:"protected_paths,omitempty"`
	AdvisoryOnlyPaths        []string `json:"advisory_only_paths,omitempty"`
	SecretGuardIgnorePaths   []string `json:"secret_guard_ignore_paths,omitempty"`
}

var (
	defaultAdvisoryExactBasenames = map[string]bool{
		"openapi.json": true,
		"swagger.json": true,
		"schema.d.ts":  true,
		"openapi.yaml": true,
		"openapi.yml":  true,
	}
	defaultAdvisorySuffixes = []string{
		".pb.go",
		".gen.go",
		".generated.ts",
		".generated.tsx",
	}
)

func normalizePolicyPattern(raw string) string {
	p := strings.TrimSpace(filepath.ToSlash(raw))
	p = strings.TrimPrefix(p, "./")
	p = strings.Trim(p, "/")
	return p
}

func mergeNormalizedPatterns(base []string, extra []string) []string {
	seen := make(map[string]struct{}, len(base)+len(extra))
	out := make([]string, 0, len(base)+len(extra))
	for _, list := range [][]string{base, extra} {
		for _, raw := range list {
			norm := normalizePolicyPattern(raw)
			if norm == "" {
				continue
			}
			if _, dup := seen[norm]; dup {
				continue
			}
			seen[norm] = struct{}{}
			out = append(out, norm)
		}
	}
	return out
}

func mergeNormalizedPaths(base []string, extra []string) []string {
	seen := make(map[string]struct{}, len(base)+len(extra))
	out := make([]string, 0, len(base)+len(extra))
	for _, list := range [][]string{base, extra} {
		for _, raw := range list {
			norm := normalizeClaimPath(raw)
			if norm == "" {
				continue
			}
			if _, dup := seen[norm]; dup {
				continue
			}
			seen[norm] = struct{}{}
			out = append(out, norm)
		}
	}
	return out
}

// LoadRepoPolicyConfig loads optional per-repository policy overrides from <repoRoot>/.coord-policy.json
// merged with OSS defaults.
func LoadRepoPolicyConfig(repoRoot string) RepoPolicyConfig {
	cfg := RepoPolicyConfig{
		Tier0ExactPaths:          append([]string(nil), tier0ExactPaths...),
		Tier0DirPrefixes:         append([]string(nil), tier0DirPrefixes...),
		SerialMergeTrainPrefixes: append([]string(nil), serialMergeTrainPrefixes...),
	}
	root := strings.TrimSpace(repoRoot)
	if root == "" {
		return cfg
	}
	data, err := os.ReadFile(filepath.Join(root, ".coord-policy.json"))
	if err != nil || len(bytes.TrimSpace(data)) == 0 {
		return cfg
	}
	var custom RepoPolicyConfig
	if err := json.Unmarshal(data, &custom); err != nil {
		return cfg
	}
	cfg.Tier0ExactPaths = mergeNormalizedPaths(cfg.Tier0ExactPaths, custom.Tier0ExactPaths)
	cfg.Tier0DirPrefixes = mergeNormalizedPaths(cfg.Tier0DirPrefixes, custom.Tier0DirPrefixes)
	cfg.SerialMergeTrainPrefixes = mergeNormalizedPaths(cfg.SerialMergeTrainPrefixes, custom.SerialMergeTrainPrefixes)
	cfg.ProtectedPaths = mergeNormalizedPaths(nil, custom.ProtectedPaths)
	cfg.AdvisoryOnlyPaths = mergeNormalizedPatterns(nil, custom.AdvisoryOnlyPaths)
	cfg.SecretGuardIgnorePaths = mergeNormalizedPatterns(nil, custom.SecretGuardIgnorePaths)
	return cfg
}

func loadRepoPolicyConfig(repoRoot string) RepoPolicyConfig {
	return LoadRepoPolicyConfig(repoRoot)
}

// RepoSecretGuardIgnorePaths returns any repo-configured secret_guard_ignore_paths from .coord-policy.json.
func RepoSecretGuardIgnorePaths(repoRoot string) []string {
	return LoadRepoPolicyConfig(repoRoot).SecretGuardIgnorePaths
}

func matchesAdvisoryOnlyPattern(normPath string, customPatterns []string) bool {
	if normPath == "" {
		return false
	}
	base := filepath.Base(normPath)
	lowerBase := strings.ToLower(base)
	if defaultAdvisoryExactBasenames[lowerBase] {
		return true
	}
	for _, suf := range defaultAdvisorySuffixes {
		if len(lowerBase) > len(suf) && strings.HasSuffix(lowerBase, suf) {
			return true
		}
	}
	for _, rawPat := range customPatterns {
		pat := normalizePolicyPattern(rawPat)
		if pat == "" {
			continue
		}
		if normPath == pat {
			return true
		}
		prefix := strings.TrimSuffix(strings.TrimSuffix(pat, "/**"), "/*")
		if prefix != "" && !strings.ContainsAny(prefix, "*?[") && isPathOrUnder(normPath, prefix) {
			return true
		}
		if matched, err := filepath.Match(pat, normPath); err == nil && matched {
			return true
		}
		if !strings.Contains(pat, "/") {
			if matched, err := filepath.Match(pat, base); err == nil && matched {
				return true
			}
		}
	}
	return false
}

func isPathAdvisoryEligible(relPath string, cfg RepoPolicyConfig) bool {
	norm := normalizeClaimPath(relPath)
	if norm == "" {
		return false
	}
	// Never downgrade Tier-0, protected, or serial merge train paths to advisory-only.
	if isTier0PathWithConfig(norm, cfg) {
		return false
	}
	for _, rule := range mergeNormalizedPaths(configuredProtectedPaths(), cfg.ProtectedPaths) {
		if isPathOrUnder(norm, rule) {
			return false
		}
	}
	for _, prefix := range cfg.SerialMergeTrainPrefixes {
		if isPathOrUnder(norm, prefix) {
			return false
		}
	}
	return matchesAdvisoryOnlyPattern(norm, cfg.AdvisoryOnlyPaths)
}

func partitionAdvisoryOverlaps(ov []string, cfg RepoPolicyConfig) (hard []string, advisory []string) {
	for _, p := range ov {
		if isPathAdvisoryEligible(p, cfg) {
			advisory = append(advisory, p)
		} else {
			hard = append(hard, p)
		}
	}
	return hard, advisory
}

func isSwarmBotEnv() bool {
	return os.Getenv("COORD_SWARM_BOT") == "1"
}

func isMakerRoleEnv() bool {
	return os.Getenv("COORD_ROLE") == "maker"
}

func isPathOrUnder(normPath, prefix string) bool {
	return normPath == prefix || strings.HasPrefix(normPath, prefix+"/")
}

func isTier0PathWithConfig(relPath string, cfg RepoPolicyConfig) bool {
	norm := normalizeClaimPath(relPath)
	if norm == "" {
		return false
	}
	for _, exact := range cfg.Tier0ExactPaths {
		if norm == exact {
			return true
		}
	}
	for _, prefix := range cfg.Tier0DirPrefixes {
		if isPathOrUnder(norm, prefix) {
			return true
		}
	}
	return false
}

func isTier0Path(relPath string) bool {
	return isTier0PathWithConfig(relPath, loadRepoPolicyConfig(""))
}

func isGoldenReplayPath(relPath string) bool {
	norm := normalizeClaimPath(relPath)
	return norm != "" && isPathOrUnder(norm, "evals/golden_replay")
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
	return checkPolicyPathsForRepo("", files)
}

func checkPolicyPathsForRepo(repoRoot string, files []string) []GuardConflict {
	swarmBot := isSwarmBotEnv()
	makerRole := isMakerRoleEnv()
	cfg := loadRepoPolicyConfig(repoRoot)
	protected := mergeNormalizedPaths(configuredProtectedPaths(), cfg.ProtectedPaths)
	if !swarmBot && !makerRole && len(protected) == 0 {
		return nil
	}
	var blocked []GuardConflict
	for _, f := range files {
		norm := normalizeClaimPath(f)
		if norm == "" {
			continue
		}
		if swarmBot && isTier0PathWithConfig(norm, cfg) {
			blocked = append(blocked, GuardConflict{
				OtherSessionID: "tier0-constitution",
				Branch:         "policy",
				OverlapPaths:   []string{norm},
				Source:         "tier0_constitution",
			})
			continue
		}
		matchedProtected := false
		for _, rule := range protected {
			if isPathOrUnder(norm, rule) {
				blocked = append(blocked, GuardConflict{
					OtherSessionID: "protected-paths",
					Branch:         "policy",
					OverlapPaths:   []string{norm},
					Source:         "protected_path",
				})
				matchedProtected = true
				break
			}
		}
		if matchedProtected {
			continue
		}
		if makerRole && isGoldenReplayPath(norm) {
			blocked = append(blocked, GuardConflict{
				OtherSessionID: "role-maker-guard",
				Branch:         "policy",
				OverlapPaths:   []string{norm},
				Source:         "golden_replay_maker",
			})
		}
	}
	return blocked
}

func matchingSerialTrainPrefixes(files []string) []string {
	return matchingSerialTrainPrefixesForRepo("", files)
}

func matchingSerialTrainPrefixesForRepo(repoRoot string, files []string) []string {
	cfg := loadRepoPolicyConfig(repoRoot)
	seen := make(map[string]struct{})
	var out []string
	for _, f := range files {
		norm := normalizeClaimPath(f)
		if norm == "" {
			continue
		}
		for _, prefix := range cfg.SerialMergeTrainPrefixes {
			if isPathOrUnder(norm, prefix) {
				if _, dup := seen[prefix]; !dup {
					seen[prefix] = struct{}{}
					out = append(out, prefix)
				}
			}
		}
	}
	sort.Strings(out)
	return out
}

func hasSerialTrainOverlap(myPrefixes []string, sibPaths []string) []string {
	return hasSerialTrainOverlapForRepo("", myPrefixes, sibPaths)
}

func hasSerialTrainOverlapForRepo(repoRoot string, myPrefixes []string, sibPaths []string) []string {
	if len(myPrefixes) == 0 || len(sibPaths) == 0 {
		return nil
	}
	sibPrefixes := matchingSerialTrainPrefixesForRepo(repoRoot, sibPaths)
	if len(sibPrefixes) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(sibPrefixes))
	for _, p := range sibPrefixes {
		set[p] = struct{}{}
	}
	var overlap []string
	for _, p := range myPrefixes {
		if _, ok := set[p]; ok {
			overlap = append(overlap, p)
		}
	}
	return overlap
}

// findNonBroadClaimOverlaps returns exact-file (or claim-under-target) overlaps between
// target files and a sibling's ClaimedPaths, intentionally skipping pure broad directory
// claims (where sibClaim is a strict ancestor prefix of file) so siblings claiming a broad
// directory like "web/src" do not hard-block unrelated files unless they actually touched
// or modified the specific file.
func findNonBroadClaimOverlaps(files []string, sibClaims []string) []string {
	if len(files) == 0 || len(sibClaims) == 0 {
		return nil
	}
	seen := make(map[string]struct{})
	var out []string
	for _, f := range files {
		nf := normalizeClaimPath(f)
		if nf == "" {
			continue
		}
		for _, c := range sibClaims {
			nc := normalizeClaimPath(c)
			if nc == "" {
				continue
			}
			if nf == nc || strings.HasPrefix(nc, nf+"/") {
				if _, dup := seen[nf]; !dup {
					seen[nf] = struct{}{}
					out = append(out, nf)
				}
			}
		}
	}
	sort.Strings(out)
	return out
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
	if parentID := strings.TrimSpace(sib.ParentConversationID); parentID != "" {
		// Confirmed subagent: its parent session owns the conflict boundary, and subagents
		// cannot be woken independently via coord_coordinate_session.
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

// liveTouchedPaths filters a sibling's historical touched_paths against its actual live worktree
// changes when the sibling worktree exists locally on disk and has an origin/main baseline.
// Fails SAFE to sib.TouchedPaths if git errors or times out.
func liveTouchedPaths(ctx context.Context, sib model.SessionRecord, canonWT string, cachedChanged map[string][]string) []string {
	if len(sib.TouchedPaths) == 0 {
		return nil
	}
	sibWT := strings.TrimSpace(sib.WorktreePath)
	if sibWT == "" || canonicalWT(sibWT) == canonWT {
		return sib.TouchedPaths
	}
	fi, err := os.Stat(sibWT)
	if err != nil || !fi.IsDir() {
		return sib.TouchedPaths
	}
	key := canonicalWT(sibWT)
	changed, ok := cachedChanged[key]
	if !ok {
		strictChanged, strictErr := reconcile.ListWorktreeChangedFilesStrict(ctx, sibWT)
		if strictErr != nil {
			// Fail safe: preserve stored touched_paths on missing origin/main, timeout, or index.lock.
			return sib.TouchedPaths
		}
		changed = strictChanged
		cachedChanged[key] = changed
	}
	if len(changed) == 0 {
		return nil
	}
	changedSet := make(map[string]struct{}, len(changed))
	for _, p := range changed {
		changedSet[normalizeClaimPath(p)] = struct{}{}
	}
	var filtered []string
	for _, tp := range sib.TouchedPaths {
		if _, active := changedSet[normalizeClaimPath(tp)]; active {
			filtered = append(filtered, tp)
		}
	}
	return filtered
}

// DeliveryTarget describes a single remote delivery invocation detected in a shell AST.
type DeliveryTarget struct {
	TargetDir     string
	Action        string
	Refspec       string
	UnresolvedVar bool
}

// CommandGateMatch describes an AST-detected delivery or operator-only CLI command.
type CommandGateMatch struct {
	IsOperatorOnlyCLI bool
	IsDelivery        bool
	Action            string
	TargetDir         string
	DeliveryTargets   []DeliveryTarget
}

func (m *CommandGateMatch) addDelivery(dt DeliveryTarget) {
	m.DeliveryTargets = append(m.DeliveryTargets, dt)
	if !m.IsDelivery {
		m.IsDelivery = true
		m.Action = dt.Action
		m.TargetDir = dt.TargetDir
	}
}

func (m *CommandGateMatch) merge(nested CommandGateMatch) {
	if nested.IsOperatorOnlyCLI {
		m.IsOperatorOnlyCLI = true
		m.Action = nested.Action
		m.TargetDir = nested.TargetDir
		return
	}
	for _, dt := range nested.DeliveryTargets {
		m.addDelivery(dt)
	}
	if len(nested.DeliveryTargets) == 0 && nested.IsDelivery {
		m.addDelivery(DeliveryTarget{
			TargetDir: nested.TargetDir,
			Action:    nested.Action,
		})
	}
}

type shellVarVal struct {
	val        string
	unresolved bool
}

type shellDirEntry struct {
	dir        string
	unresolved bool
}

type shellEvalState struct {
	cwd      string
	cwdUnres bool
	oldPwd   string
	oldUnres bool
	dirStack []shellDirEntry
	vars     map[string]shellVarVal
	exported map[string]bool
}

func newShellEvalState(cwd string) *shellEvalState {
	return &shellEvalState{
		cwd:      cwd,
		vars:     make(map[string]shellVarVal),
		exported: make(map[string]bool),
	}
}

func (s *shellEvalState) clone() *shellEvalState {
	cp := &shellEvalState{
		cwd:      s.cwd,
		cwdUnres: s.cwdUnres,
		oldPwd:   s.oldPwd,
		oldUnres: s.oldUnres,
		dirStack: append([]shellDirEntry(nil), s.dirStack...),
		vars:     make(map[string]shellVarVal, len(s.vars)),
		exported: make(map[string]bool, len(s.exported)),
	}
	for k, v := range s.vars {
		cp.vars[k] = v
	}
	for k, v := range s.exported {
		cp.exported[k] = v
	}
	return cp
}

func (s *shellEvalState) childEnvState(cwd string, cwdUnres bool, extraEnv map[string]shellVarVal) *shellEvalState {
	cp := &shellEvalState{
		cwd:      cwd,
		cwdUnres: cwdUnres,
		oldPwd:   s.oldPwd,
		oldUnres: s.oldUnres,
		vars:     make(map[string]shellVarVal),
		exported: make(map[string]bool),
	}
	for k, isExp := range s.exported {
		if !isExp {
			continue
		}
		if v, ok := s.vars[k]; ok {
			cp.vars[k] = v
			cp.exported[k] = true
		}
	}
	for k, v := range extraEnv {
		cp.vars[k] = v
		cp.exported[k] = true
	}
	return cp
}

func (s *shellEvalState) exportedEnvMap(prefixAssigns map[string]shellVarVal, envOverrides map[string]shellVarVal) map[string]shellVarVal {
	out := make(map[string]shellVarVal)
	for k, isExp := range s.exported {
		if !isExp {
			continue
		}
		if v, ok := s.vars[k]; ok {
			out[k] = v
		}
	}
	for k, v := range prefixAssigns {
		out[k] = v
	}
	for k, v := range envOverrides {
		out[k] = v
	}
	return out
}

func (s *shellEvalState) resolveDir(target string, targetUnres bool) (string, bool) {
	if targetUnres {
		if !strings.Contains(target, "$") {
			target = "$UNRESOLVED_VAR"
		}
		if !filepath.IsAbs(target) && s.cwd != "" {
			return filepath.Join(s.cwd, target), true
		}
		return target, true
	}
	if target == "" {
		return s.cwd, s.cwdUnres
	}
	if filepath.IsAbs(target) {
		return filepath.Clean(target), false
	}
	if s.cwdUnres {
		if s.cwd != "" {
			return filepath.Join(s.cwd, target), true
		}
		return "$UNRESOLVED_VAR/" + target, true
	}
	if s.cwd != "" {
		return filepath.Clean(filepath.Join(s.cwd, target)), false
	}
	return target, false
}

func (s *shellEvalState) homeDir() (string, bool) {
	if v, ok := s.vars["HOME"]; ok {
		return v.val, v.unresolved
	}
	if h := strings.TrimSpace(os.Getenv("HOME")); h != "" {
		return h, false
	}
	if h, err := os.UserHomeDir(); err == nil && strings.TrimSpace(h) != "" {
		return h, false
	}
	return "$HOME", true
}

func (s *shellEvalState) applyCD(args []string, argUnres []bool) {
	idx := 0
	for idx < len(args) {
		a := args[idx]
		if a == "--" {
			idx++
			break
		}
		if a == "-L" || a == "-P" || a == "-e" || a == "-@" {
			idx++
			continue
		}
		break
	}
	prevCwd, prevUnres := s.cwd, s.cwdUnres
	if idx >= len(args) {
		home, homeUnres := s.homeDir()
		s.oldPwd, s.oldUnres = prevCwd, prevUnres
		s.cwd, s.cwdUnres = home, homeUnres
		return
	}
	target := args[idx]
	unres := idx < len(argUnres) && argUnres[idx]
	if !unres && target == "-" {
		if s.oldPwd != "" || s.oldUnres {
			nextCwd, nextUnres := s.oldPwd, s.oldUnres
			s.oldPwd, s.oldUnres = prevCwd, prevUnres
			s.cwd, s.cwdUnres = nextCwd, nextUnres
			return
		}
		if ov, ok := s.vars["OLDPWD"]; ok && (ov.val != "" || ov.unresolved) {
			s.oldPwd, s.oldUnres = prevCwd, prevUnres
			s.cwd, s.cwdUnres = ov.val, ov.unresolved
			return
		}
		s.oldPwd, s.oldUnres = prevCwd, prevUnres
		s.cwd, s.cwdUnres = "$OLDPWD", true
		return
	}
	nextCwd, nextUnres := s.resolveDir(target, unres)
	s.oldPwd, s.oldUnres = prevCwd, prevUnres
	s.cwd, s.cwdUnres = nextCwd, nextUnres
}

func (s *shellEvalState) applyPushd(args []string, argUnres []bool) {
	idx := 0
	for idx < len(args) {
		a := args[idx]
		if a == "--" {
			idx++
			break
		}
		if a == "-n" {
			idx++
			continue
		}
		break
	}
	if idx >= len(args) {
		// Bare pushd swaps top two directories on stack.
		if len(s.dirStack) > 0 {
			top := s.dirStack[len(s.dirStack)-1]
			s.dirStack[len(s.dirStack)-1] = shellDirEntry{dir: s.cwd, unresolved: s.cwdUnres}
			s.oldPwd, s.oldUnres = s.cwd, s.cwdUnres
			s.cwd, s.cwdUnres = top.dir, top.unresolved
		}
		return
	}
	s.dirStack = append(s.dirStack, shellDirEntry{dir: s.cwd, unresolved: s.cwdUnres})
	s.applyCD(args[idx:], argUnres[idx:])
}

func (s *shellEvalState) applyPopd() {
	if len(s.dirStack) == 0 {
		return
	}
	top := s.dirStack[len(s.dirStack)-1]
	s.dirStack = s.dirStack[:len(s.dirStack)-1]
	s.oldPwd, s.oldUnres = s.cwd, s.cwdUnres
	s.cwd, s.cwdUnres = top.dir, top.unresolved
}

func (s *shellEvalState) applyAssign(as *syntax.Assign, markExport bool) {
	if as == nil || as.Name == nil {
		return
	}
	name := as.Name.Value
	if !as.Naked {
		val := ""
		unres := false
		if as.Value != nil {
			val, unres = evalWordWithVars(as.Value, s)
		} else if as.Array != nil {
			val = "$" + name
			unres = true
		}
		if as.Append {
			prev := s.vars[name]
			val = prev.val + val
			unres = prev.unresolved || unres
		}
		s.vars[name] = shellVarVal{val: val, unresolved: unres}
	}
	if markExport {
		s.exported[name] = true
	}
}

func (s *shellEvalState) applyUnset(args []string) {
	afterDD := false
	for _, a := range args {
		if !afterDD && a == "--" {
			afterDD = true
			continue
		}
		if !afterDD && strings.HasPrefix(a, "-") {
			continue
		}
		delete(s.vars, a)
		delete(s.exported, a)
	}
}

// InspectCommandGate parses commandLine with mvdan.cc/sh/v3/syntax (heredoc- and quote-aware)
// to detect (a) operator-only coord-broker CLI/DB mutations and (b) remote delivery commands
// (`git push`, `glab mr create/merge`, `gh pr create/merge`, git alias/dynamic push indirection).
func InspectCommandGate(commandLine, cwd string) CommandGateMatch {
	return InspectCommandGateForSession(commandLine, cwd, "", "")
}

// InspectCommandGateForSession inspects shell AST for delivery commands, operator-only goal/wakeup/serve-mcp/DB mutations,
// cross-session wakeup tampering, and attempts to strip ANTIGRAVITY_* identity env vars.
func InspectCommandGateForSession(commandLine, cwd, callerSessionID, rootSessionID string) CommandGateMatch {
	if strings.TrimSpace(commandLine) == "" {
		return CommandGateMatch{}
	}
	if strings.TrimSpace(cwd) == "" {
		cwd, _ = os.Getwd()
	}
	return inspectShellASTForGateWithState(commandLine, newShellEvalState(cwd), strings.TrimSpace(callerSessionID), strings.TrimSpace(rootSessionID), 0)
}

// IsDeliveryCommand reports whether commandLine performs a remote delivery action.
func IsDeliveryCommand(commandLine, cwd string) (action string, targetDir string, ok bool) {
	m := InspectCommandGate(commandLine, cwd)
	if m.IsDelivery {
		return m.Action, m.TargetDir, true
	}
	return "", "", false
}

func inspectShellASTForGateWithState(src string, st *shellEvalState, callerSessionID, rootSessionID string, depth int) CommandGateMatch {
	if depth > 4 || strings.TrimSpace(src) == "" {
		return CommandGateMatch{}
	}
	parser := syntax.NewParser(syntax.Variant(syntax.LangBash))
	file, err := parser.Parse(strings.NewReader(src), "cmd")
	if err != nil {
		return CommandGateMatch{}
	}
	var found CommandGateMatch
	walkStmtsForGate(file.Stmts, st, callerSessionID, rootSessionID, depth, &found)
	return found
}

func walkStmtsForGate(stmts []*syntax.Stmt, st *shellEvalState, callerSessionID, rootSessionID string, depth int, found *CommandGateMatch) {
	for _, stmt := range stmts {
		if found.IsOperatorOnlyCLI {
			return
		}
		walkStmtForGate(stmt, st, callerSessionID, rootSessionID, depth, found)
	}
}

func walkStmtForGate(stmt *syntax.Stmt, st *shellEvalState, callerSessionID, rootSessionID string, depth int, found *CommandGateMatch) {
	if stmt == nil || found.IsOperatorOnlyCLI {
		return
	}

	// Check output redirects targeting broker.db or COORD_BROKER_DB (even on bare redirects like `> broker.db`).
	for _, redir := range stmt.Redirs {
		if redir == nil {
			continue
		}
		if redir.Word != nil {
			inspectWordSubstsForGate(redir.Word, st, callerSessionID, rootSessionID, depth, found)
			if found.IsOperatorOnlyCLI {
				return
			}
		}
		if isOutputRedirOp(redir.Op) && redir.Word != nil {
			rawWord := evalShellWordLiteral(redir.Word)
			expWord, _ := evalWordWithVars(redir.Word, st)
			if isBrokerDBTarget(rawWord, expWord, st) {
				found.IsOperatorOnlyCLI = true
				found.Action = "write coord-broker database"
				found.TargetDir = st.cwd
				return
			}
		}
	}

	// Inspect shell/interpreter heredocs (`bash <<'EOF' ... EOF`, `python3 - <<'EOF' ... EOF`) and herestrings.
	if call, ok := stmt.Cmd.(*syntax.CallExpr); ok && len(call.Args) > 0 && len(stmt.Redirs) > 0 {
		words := make([]string, 0, len(call.Args))
		wordUnres := make([]bool, 0, len(call.Args))
		for _, w := range call.Args {
			v, u := evalWordWithVars(w, st)
			words = append(words, v)
			wordUnres = append(wordUnres, u)
		}
		prefixEnv := evalPrefixAssigns(call.Assigns, st)
		wrap := unwrapGateWrappersChecked(words, wordUnres, st)
		base := strings.ToLower(filepath.Base(wrap.exe))
		cmdEnv := st.exportedEnvMap(prefixEnv, wrap.envOverrides)
		if isGateShell(base) {
			for _, redir := range stmt.Redirs {
				var body string
				switch redir.Op {
				case syntax.Hdoc, syntax.DashHdoc:
					if redir.Hdoc != nil {
						body = evalShellWordLiteral(redir.Hdoc)
					}
				case syntax.WordHdoc:
					if redir.Word != nil {
						body, _ = evalWordWithVars(redir.Word, st)
					}
				}
				if body != "" {
					childState := st.childEnvState(wrap.cwd, wrap.cwdUnres, cmdEnv)
					found.merge(inspectShellASTForGateWithState(body, childState, callerSessionID, rootSessionID, depth+1))
					if found.IsOperatorOnlyCLI {
						return
					}
				}
			}
		} else if isInlineInterpreter(base) {
			for _, redir := range stmt.Redirs {
				var body string
				switch redir.Op {
				case syntax.Hdoc, syntax.DashHdoc:
					if redir.Hdoc != nil {
						body = evalShellWordLiteral(redir.Hdoc)
					}
				case syntax.WordHdoc:
					if redir.Word != nil {
						body, _ = evalWordWithVars(redir.Word, st)
					}
				}
				if body != "" && inlineScriptAttemptsOperatorBypass([]string{body}) {
					found.IsOperatorOnlyCLI = true
					found.Action = base + " inline ANTIGRAVITY_* / operator-CLI / broker.db bypass"
					found.TargetDir = wrap.cwd
					return
				}
			}
		} else if isSQLiteCLI(base) {
			envDB := resolveBrokerDBEnv(st)
			rawAll := make([]string, 0, len(call.Args))
			for _, w := range call.Args {
				rawAll = append(rawAll, evalShellWordLiteral(w))
			}
			rawArgs := rawAll[len(rawAll)-len(wrap.args):]
			argsTargetingDB := sqliteArgsTargetBrokerDB(wrap.args, rawArgs, st, envDB)
			for _, redir := range stmt.Redirs {
				if redir == nil {
					continue
				}
				if redir.Op == syntax.RdrIn || redir.Op == syntax.RdrInOut {
					if argsTargetingDB {
						inTarget := ""
						inUnres := true
						if redir.Word != nil {
							inTarget, inUnres = evalWordWithVars(redir.Word, st)
						}
						if inUnres || strings.TrimSpace(inTarget) != "/dev/null" {
							found.IsOperatorOnlyCLI = true
							found.Action = base + " stdin redirect write coord-broker database"
							found.TargetDir = wrap.cwd
							return
						}
					}
					continue
				}
				var body string
				switch redir.Op {
				case syntax.Hdoc, syntax.DashHdoc:
					if redir.Hdoc != nil {
						body = evalShellWordLiteral(redir.Hdoc)
					}
				case syntax.WordHdoc:
					if redir.Word != nil {
						body, _ = evalWordWithVars(redir.Word, st)
					}
				}
				if body != "" && (textReferencesBrokerDB(body, envDB) || (argsTargetingDB && sqliteHasDangerousSQLOrDotCmd(body))) {
					found.IsOperatorOnlyCLI = true
					found.Action = base + " heredoc write coord-broker database"
					found.TargetDir = wrap.cwd
					return
				}
			}
		}
	}

	walkCmdForGate(stmt.Cmd, st, callerSessionID, rootSessionID, depth, found)
}

func walkCmdForGate(cmd syntax.Command, st *shellEvalState, callerSessionID, rootSessionID string, depth int, found *CommandGateMatch) {
	if cmd == nil || found.IsOperatorOnlyCLI {
		return
	}
	switch node := cmd.(type) {
	case *syntax.BinaryCmd:
		if node.Op == syntax.Pipe || node.Op == syntax.PipeAll {
			// Inspect pipelines feeding into a shell or inline interpreter (`echo "git push ..." | sh`).
			if node.Y != nil {
				if rhsCall, ok := node.Y.Cmd.(*syntax.CallExpr); ok && len(rhsCall.Args) > 0 {
					rhsWords := make([]string, 0, len(rhsCall.Args))
					rhsUnres := make([]bool, 0, len(rhsCall.Args))
					for _, w := range rhsCall.Args {
						v, u := evalWordWithVars(w, st)
						rhsWords = append(rhsWords, v)
						rhsUnres = append(rhsUnres, u)
					}
					prefixEnv := evalPrefixAssigns(rhsCall.Assigns, st)
					wrap := unwrapGateWrappersChecked(rhsWords, rhsUnres, st)
					rhsBase := strings.ToLower(filepath.Base(wrap.exe))
					if isGateShell(rhsBase) {
						if pipedSrc := extractPipedScriptLiteralsWithState(node.X, st); pipedSrc != "" {
							childState := st.childEnvState(wrap.cwd, wrap.cwdUnres, st.exportedEnvMap(prefixEnv, wrap.envOverrides))
							found.merge(inspectShellASTForGateWithState(pipedSrc, childState, callerSessionID, rootSessionID, depth+1))
							if found.IsOperatorOnlyCLI {
								return
							}
						}
					} else if isInlineInterpreter(rhsBase) {
						if pipedSrc := extractPipedScriptLiteralsWithState(node.X, st); pipedSrc != "" && inlineScriptAttemptsOperatorBypass([]string{pipedSrc}) {
							found.IsOperatorOnlyCLI = true
							found.Action = rhsBase + " piped operator-CLI / broker.db bypass"
							found.TargetDir = wrap.cwd
							return
						}
					} else if isSQLiteCLI(rhsBase) {
						if pipedSrc := extractPipedScriptLiteralsWithState(node.X, st); pipedSrc != "" {
							envDB := resolveBrokerDBEnv(st)
							rhsRaw := make([]string, 0, len(rhsCall.Args))
							for _, w := range rhsCall.Args {
								rhsRaw = append(rhsRaw, evalShellWordLiteral(w))
							}
							if textReferencesBrokerDB(pipedSrc, envDB) || (sqliteArgsTargetBrokerDB(wrap.args, rhsRaw, st, envDB) && sqliteHasDangerousSQLOrDotCmd(pipedSrc)) {
								found.IsOperatorOnlyCLI = true
								found.Action = rhsBase + " piped write coord-broker database"
								found.TargetDir = wrap.cwd
								return
							}
						}
					}
				}
			}
			// Pipeline stages execute in subshells: isolate cwd/var mutations from parent shell.
			walkStmtForGate(node.X, st.clone(), callerSessionID, rootSessionID, depth, found)
			if found.IsOperatorOnlyCLI {
				return
			}
			walkStmtForGate(node.Y, st.clone(), callerSessionID, rootSessionID, depth, found)
			return
		}
		walkStmtForGate(node.X, st, callerSessionID, rootSessionID, depth, found)
		if found.IsOperatorOnlyCLI {
			return
		}
		walkStmtForGate(node.Y, st, callerSessionID, rootSessionID, depth, found)

	case *syntax.Subshell:
		sub := st.clone()
		walkStmtsForGate(node.Stmts, sub, callerSessionID, rootSessionID, depth, found)

	case *syntax.Block:
		walkStmtsForGate(node.Stmts, st, callerSessionID, rootSessionID, depth, found)

	case *syntax.IfClause:
		walkStmtsForGate(node.Cond, st, callerSessionID, rootSessionID, depth, found)
		if found.IsOperatorOnlyCLI {
			return
		}
		walkStmtsForGate(node.Then, st.clone(), callerSessionID, rootSessionID, depth, found)
		if found.IsOperatorOnlyCLI {
			return
		}
		if node.Else != nil {
			walkCmdForGate(node.Else, st.clone(), callerSessionID, rootSessionID, depth, found)
		}

	case *syntax.WhileClause:
		walkStmtsForGate(node.Cond, st, callerSessionID, rootSessionID, depth, found)
		if found.IsOperatorOnlyCLI {
			return
		}
		walkStmtsForGate(node.Do, st.clone(), callerSessionID, rootSessionID, depth, found)

	case *syntax.ForClause:
		walkStmtsForGate(node.Do, st.clone(), callerSessionID, rootSessionID, depth, found)

	case *syntax.CaseClause:
		if node.Word != nil {
			inspectWordSubstsForGate(node.Word, st, callerSessionID, rootSessionID, depth, found)
		}
		for _, item := range node.Items {
			if found.IsOperatorOnlyCLI {
				return
			}
			walkStmtsForGate(item.Stmts, st.clone(), callerSessionID, rootSessionID, depth, found)
		}

	case *syntax.FuncDecl:
		if node.Body != nil {
			walkStmtForGate(node.Body, st.clone(), callerSessionID, rootSessionID, depth, found)
		}

	case *syntax.TimeClause:
		walkStmtForGate(node.Stmt, st, callerSessionID, rootSessionID, depth, found)

	case *syntax.CoprocClause:
		walkStmtForGate(node.Stmt, st.clone(), callerSessionID, rootSessionID, depth, found)

	case *syntax.DeclClause:
		isExport := node.Variant != nil && node.Variant.Value == "export"
		for _, as := range node.Args {
			if as == nil {
				continue
			}
			if as.Value != nil {
				inspectWordSubstsForGate(as.Value, st, callerSessionID, rootSessionID, depth, found)
				if found.IsOperatorOnlyCLI {
					return
				}
			}
			if as.Name == nil && as.Value != nil {
				flagStr, _ := evalWordWithVars(as.Value, st)
				if strings.HasPrefix(flagStr, "-") && strings.ContainsRune(flagStr[1:], 'x') {
					isExport = true
				}
				continue
			}
			if as.Name != nil {
				if isProtectedAgentIdentityVar(as.Name.Value) {
					found.IsOperatorOnlyCLI = true
					found.Action = "modify ANTIGRAVITY_* identity env var"
					found.TargetDir = st.cwd
					return
				}
				st.applyAssign(as, isExport)
			}
		}

	case *syntax.CallExpr:
		walkCallForGate(node, st, callerSessionID, rootSessionID, depth, found)
	}
}

func inspectWordSubstsForGate(w *syntax.Word, st *shellEvalState, callerSessionID, rootSessionID string, depth int, found *CommandGateMatch) {
	if w == nil || found.IsOperatorOnlyCLI {
		return
	}
	for _, part := range w.Parts {
		if found.IsOperatorOnlyCLI {
			return
		}
		switch p := part.(type) {
		case *syntax.CmdSubst:
			walkStmtsForGate(p.Stmts, st.clone(), callerSessionID, rootSessionID, depth, found)
		case *syntax.ProcSubst:
			walkStmtsForGate(p.Stmts, st.clone(), callerSessionID, rootSessionID, depth, found)
		case *syntax.DblQuoted:
			for _, dp := range p.Parts {
				if cs, ok := dp.(*syntax.CmdSubst); ok {
					walkStmtsForGate(cs.Stmts, st.clone(), callerSessionID, rootSessionID, depth, found)
					if found.IsOperatorOnlyCLI {
						return
					}
				}
			}
		case *syntax.ParamExp:
			if p.Exp != nil && p.Exp.Word != nil {
				inspectWordSubstsForGate(p.Exp.Word, st, callerSessionID, rootSessionID, depth, found)
			}
		}
	}
}

func evalPrefixAssigns(assigns []*syntax.Assign, st *shellEvalState) map[string]shellVarVal {
	if len(assigns) == 0 {
		return nil
	}
	out := make(map[string]shellVarVal, len(assigns))
	for _, as := range assigns {
		if as == nil || as.Name == nil {
			continue
		}
		val := ""
		unres := false
		if as.Value != nil {
			val, unres = evalWordWithVars(as.Value, st)
		}
		out[as.Name.Value] = shellVarVal{val: val, unresolved: unres}
	}
	return out
}

func walkCallForGate(node *syntax.CallExpr, st *shellEvalState, callerSessionID, rootSessionID string, depth int, found *CommandGateMatch) {
	// Inspect command substitutions in assignments and args.
	for _, as := range node.Assigns {
		if as != nil && as.Value != nil {
			inspectWordSubstsForGate(as.Value, st, callerSessionID, rootSessionID, depth, found)
			if found.IsOperatorOnlyCLI {
				return
			}
		}
		if as != nil && as.Name != nil && isProtectedAgentIdentityVar(as.Name.Value) {
			found.IsOperatorOnlyCLI = true
			found.Action = "modify ANTIGRAVITY_* identity env var"
			found.TargetDir = st.cwd
			return
		}
	}
	if len(node.Args) == 0 {
		// Standalone assignments (`WT=/path/to/wt`) update shell vars left-to-right ONLY when len(Args)==0.
		for _, as := range node.Assigns {
			st.applyAssign(as, false)
		}
		return
	}

	for _, w := range node.Args {
		inspectWordSubstsForGate(w, st, callerSessionID, rootSessionID, depth, found)
		if found.IsOperatorOnlyCLI {
			return
		}
	}

	// Prefix assignments (len(Args) > 0) apply to child command env, NOT to arg expansion of this CallExpr.
	prefixEnv := evalPrefixAssigns(node.Assigns, st)

	words := make([]string, 0, len(node.Args))
	rawWords := make([]string, 0, len(node.Args))
	wordUnres := make([]bool, 0, len(node.Args))
	hasDynamicCmd := wordHasExpansion(node.Args[0])
	for _, w := range node.Args {
		rawWords = append(rawWords, evalShellWordLiteral(w))
		v, u := evalWordWithVars(w, st)
		words = append(words, v)
		wordUnres = append(wordUnres, u)
	}

	// Shell directory & variable builtins.
	if !wordUnres[0] {
		switch words[0] {
		case "cd":
			st.applyCD(words[1:], wordUnres[1:])
			return
		case "pushd":
			st.applyPushd(words[1:], wordUnres[1:])
			return
		case "popd":
			st.applyPopd()
			return
		case "unset":
			if isAgentEnvStripCall(words, node.Assigns) {
				found.IsOperatorOnlyCLI = true
				found.Action = "strip ANTIGRAVITY_* identity env vars"
				found.TargetDir = st.cwd
				return
			}
			st.applyUnset(words[1:])
			return
		}
	}

	// Unwrap wrappers (env, exec, command, builtin, nohup, nice, time) while checking env-stripping,
	// tracking `env -C/--chdir`, collecting `env KEY=VAL`, and `env -S` split-string payloads.
	wrap := unwrapGateWrappersChecked(words, wordUnres, st)
	if wrap.strippedEnv || isAgentEnvStripCall(words, node.Assigns) || (wrap.exe != "" && isAgentEnvStripCall(append([]string{wrap.exe}, wrap.args...), nil)) {
		found.IsOperatorOnlyCLI = true
		found.Action = "strip ANTIGRAVITY_* identity env vars"
		found.TargetDir = wrap.cwd
		return
	}
	cmdEnv := st.exportedEnvMap(prefixEnv, wrap.envOverrides)
	for _, splitSrc := range wrap.splitScripts {
		childState := st.childEnvState(wrap.cwd, wrap.cwdUnres, cmdEnv)
		found.merge(inspectShellASTForGateWithState("env "+splitSrc, childState, callerSessionID, rootSessionID, depth+1))
		if found.IsOperatorOnlyCLI {
			return
		}
		found.merge(inspectShellASTForGateWithState(splitSrc, childState.clone(), callerSessionID, rootSessionID, depth+1))
		if found.IsOperatorOnlyCLI {
			return
		}
	}
	if wrap.exe == "" {
		return
	}
	base := strings.ToLower(filepath.Base(wrap.exe))
	exeArgs := wrap.args
	exeArgsUnres := wrap.argsUnres
	// Raw args slice aligned with unwrapped exeArgs (best effort).
	rawArgs := rawWords[len(rawWords)-len(exeArgs):]

	// Block inline scripting interpreters (`python3 -c`, `node -e`, `bun -e`, `ruby -e`, `perl -e`)
	// attempting to mutate ANTIGRAVITY_* identity env vars, invoke operator-only CLI, or touch broker.db.
	if isInlineInterpreter(base) && (inlineScriptAttemptsOperatorBypass(exeArgs) || inlineScriptAttemptsOperatorBypass(rawArgs)) {
		found.IsOperatorOnlyCLI = true
		found.Action = base + " inline ANTIGRAVITY_* / operator-CLI / broker.db bypass"
		found.TargetDir = wrap.cwd
		return
	}

	// Unwrap `eval "..."` in current shell state (shares unexported vars).
	if base == "eval" && len(exeArgs) > 0 {
		evalState := st.clone()
		evalState.cwd, evalState.cwdUnres = wrap.cwd, wrap.cwdUnres
		for k, v := range prefixEnv {
			evalState.vars[k] = v
		}
		found.merge(inspectShellASTForGateWithState(strings.Join(exeArgs, " "), evalState, callerSessionID, rootSessionID, depth+1))
		return
	}

	// Unwrap nested `sh -c / -ec / bash -lc "..."`.
	if isGateShell(base) {
		if inline, ok := extractGateShellScript(exeArgs); ok {
			childState := st.childEnvState(wrap.cwd, wrap.cwdUnres, cmdEnv)
			found.merge(inspectShellASTForGateWithState(inline, childState, callerSessionID, rootSessionID, depth+1))
		}
		return
	}

	// Block direct writes/mutations to broker.db or COORD_BROKER_DB via sqlite3 or file tools.
	if dbAction, blocked := checkBrokerDBWriteCommand(base, exeArgs, rawArgs, exeArgsUnres, st); blocked {
		found.IsOperatorOnlyCLI = true
		found.Action = dbAction
		found.TargetDir = wrap.cwd
		return
	}

	// 1. Operator-only coord-broker CLI subcommands MUST be blocked regardless of binary basename
	// (blocks copied binaries like /tmp/cb as well).
	if len(exeArgs) >= 1 && strings.ToLower(strings.TrimSpace(exeArgs[0])) == "serve-mcp" {
		found.IsOperatorOnlyCLI = true
		found.Action = "coord-broker serve-mcp"
		found.TargetDir = wrap.cwd
		return
	}
	if len(exeArgs) >= 2 && strings.ToLower(exeArgs[0]) == "goal" {
		switch strings.ToLower(exeArgs[1]) {
		case "unlock", "accept-risk", "record-evidence", "resolve-defect":
			found.IsOperatorOnlyCLI = true
			found.Action = "coord-broker goal " + strings.ToLower(exeArgs[1])
			found.TargetDir = wrap.cwd
			return
		}
	}
	if len(exeArgs) >= 2 && strings.ToLower(exeArgs[0]) == "wakeup" {
		sub := strings.ToLower(exeArgs[1])
		if sub == "opt-in" || sub == "opt-out" {
			if blockedAction, blocked := checkWakeupCLIAccess(sub, exeArgs[2:], callerSessionID, rootSessionID); blocked {
				found.IsOperatorOnlyCLI = true
				found.Action = blockedAction
				found.TargetDir = wrap.cwd
				return
			}
		}
	}

	// 2. Dynamic command indirection when command name itself is unresolved (e.g. `$g push origin main`).
	if hasDynamicCmd && wordUnres[0] {
		for _, a := range words[1:] {
			if strings.EqualFold(strings.TrimSpace(a), "push") {
				found.addDelivery(DeliveryTarget{
					TargetDir:     wrap.cwd,
					Action:        "git push (dynamic)",
					UnresolvedVar: true,
				})
				return
			}
		}
	}

	// 3. Git delivery detection (handles -C, -C<dir>, --work-tree, --git-dir, GIT_DIR/GIT_WORK_TREE,
	//    --namespace, -c/-c<kv> alias.*=push, and explicit push refspecs).
	if base == "git" {
		for _, dt := range parseGitDeliveryTargets(exeArgs, exeArgsUnres, wrap.cwd, wrap.cwdUnres, cmdEnv) {
			found.addDelivery(dt)
		}
		return
	}

	// 4. glab mr create/new/merge & gh pr create/merge (handles arbitrary global flags like -R org/repo).
	if base == "glab" && hasSubcommandPair(exeArgs, "mr", "create", "new", "merge") {
		found.addDelivery(DeliveryTarget{
			TargetDir:     wrap.cwd,
			Action:        "glab mr",
			UnresolvedVar: wrap.cwdUnres,
		})
		return
	}
	if base == "gh" && hasSubcommandPair(exeArgs, "pr", "create", "merge") {
		found.addDelivery(DeliveryTarget{
			TargetDir:     wrap.cwd,
			Action:        "gh pr",
			UnresolvedVar: wrap.cwdUnres,
		})
		return
	}
}

func isOutputRedirOp(op syntax.RedirOperator) bool {
	switch op {
	case syntax.RdrOut, syntax.AppOut, syntax.RdrClob, syntax.RdrInOut,
		syntax.RdrAll, syntax.RdrAllClob, syntax.AppAll, syntax.AppAllClob:
		return true
	default:
		return false
	}
}

func resolveBrokerDBEnv(st *shellEvalState) string {
	if st != nil {
		if v, ok := st.vars["COORD_BROKER_DB"]; ok && !v.unresolved && strings.TrimSpace(v.val) != "" {
			return strings.TrimSpace(v.val)
		}
	}
	return strings.TrimSpace(os.Getenv("COORD_BROKER_DB"))
}

func isBrokerDBPathString(s, envDB string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return false
	}
	// Strip SQLite URI prefix, query string, and fragment if present.
	cleaned := trimmed
	if strings.HasPrefix(strings.ToLower(cleaned), "file:") {
		cleaned = cleaned[5:]
		if q := strings.IndexByte(cleaned, '?'); q >= 0 {
			cleaned = cleaned[:q]
		}
		if f := strings.IndexByte(cleaned, '#'); f >= 0 {
			cleaned = cleaned[:f]
		}
	}
	lower := strings.ToLower(filepath.ToSlash(cleaned))
	base := filepath.Base(lower)
	switch base {
	case "broker.db", "broker.db-wal", "broker.db-shm", "broker.db-journal":
		return true
	}
	defaultDB := strings.ToLower(filepath.ToSlash(store.DefaultDBPath()))
	if defaultDB != "" && (lower == defaultDB ||
		lower == defaultDB+"-wal" ||
		lower == defaultDB+"-shm" ||
		lower == defaultDB+"-journal") {
		return true
	}
	if envDB != "" {
		envLower := strings.ToLower(filepath.ToSlash(envDB))
		if lower == envLower ||
			lower == envLower+"-wal" ||
			lower == envLower+"-shm" ||
			lower == envLower+"-journal" {
			return true
		}
	}
	return false
}

func isBrokerDBTarget(rawWord, expandedWord string, st *shellEvalState) bool {
	upperRaw := strings.ToUpper(rawWord)
	if strings.Contains(upperRaw, "COORD_BROKER_DB") {
		return true
	}
	envDB := resolveBrokerDBEnv(st)
	if isBrokerDBPathString(expandedWord, envDB) || isBrokerDBPathString(rawWord, envDB) {
		return true
	}
	return false
}

func isSQLiteCLI(base string) bool {
	switch strings.ToLower(strings.TrimSpace(base)) {
	case "sqlite3", "sqlite", "sqlcipher":
		return true
	default:
		return false
	}
}

func textReferencesBrokerDB(s, envDB string) bool {
	if strings.TrimSpace(s) == "" {
		return false
	}
	if strings.Contains(strings.ToUpper(s), "COORD_BROKER_DB") {
		return true
	}
	lower := strings.ToLower(filepath.ToSlash(s))
	if strings.Contains(lower, "broker.db") {
		return true
	}
	if defaultDB := strings.ToLower(filepath.ToSlash(store.DefaultDBPath())); defaultDB != "" && strings.Contains(lower, defaultDB) {
		return true
	}
	if envDB != "" && strings.Contains(lower, strings.ToLower(filepath.ToSlash(envDB))) {
		return true
	}
	return false
}

var (
	sqliteDangerousSQLRe          = regexp.MustCompile(`(?i)\b(attach|detach|analyze|insert|update|delete|drop|alter|replace|create|vacuum|reindex|pragma|load_extension)\b`)
	sqliteDangerousSQLNonPragmaRe = regexp.MustCompile(`(?i)\b(attach|detach|analyze|insert|update|delete|drop|alter|replace|create|vacuum|reindex|load_extension)\b`)
	sqliteDangerousFuncRe         = regexp.MustCompile(`(?is)(?:["` + "`" + `\[]|\b)(?:writefile|edit)(?:["` + "`" + `\]]|\b)(?:\s|/\*.*?\*/|--[^\n]*(?:\n|$))*\(`)
	sqliteSafeReadOnlyPragmaRe    = regexp.MustCompile(
		`(?is)^(?:\s*(?:--[^\n]*\n|/\*.*?\*/))*\s*pragma\s+(?:main\s*\.\s*)?` +
			`(?:(?:table_info|table_xinfo|index_list|index_info|foreign_key_list)\s*\(\s*(?:'[a-zA-Z_][a-zA-Z0-9_]*'|"[a-zA-Z_][a-zA-Z0-9_]*"|` + "`" + `[a-zA-Z_][a-zA-Z0-9_]*` + "`" + `|\[[a-zA-Z_][a-zA-Z0-9_]*\]|[a-zA-Z_][a-zA-Z0-9_]*)\s*\)|database_list(?:\s*\(\s*\))?|user_version)\s*;?\s*$`,
	)
	sqliteDotCmdRe           = regexp.MustCompile(`(?im)(?:^|[;\n\r])\s*(\.[a-z]+)`)
	sqliteReadOnlySQLStartRe = regexp.MustCompile(`(?is)^(?:\s*(?:--[^\n]*\n|/\*.*?\*/))*\s*(?:select|explain|with|values)\b`)

	safeSQLiteReadOnlyDotCmds = map[string]bool{
		".tables":     true,
		".schema":     true,
		".indexes":    true,
		".databases":  true,
		".dbinfo":     true,
		".fullschema": true,
		".dump":       true,
		".mode":       true,
		".headers":    true,
		".header":     true,
		".width":      true,
		".separator":  true,
		".nullvalue":  true,
		".show":       true,
		".version":    true,
		".stats":      true,
		".timer":      true,
		".eqp":        true,
		".explain":    true,
	}

	// Single-value sqlite3 CLI flags (normalized to single leading '-').
	sqliteFlagsWithValue = map[string]bool{
		"-separator":   true,
		"-newline":     true,
		"-nullvalue":   true,
		"-vfs":         true,
		"-nonce":       true,
		"-escape":      true,
		"-screenwidth": true,
		"-alg":         true,
		"-key":         true,
		"-hexkey":      true,
		"-textkey":     true,
		"-maxdepth":    true,
		"-maxrows":     true,
		"-maxsize":     true,
	}

	// Two-value sqlite3 CLI flags (e.g., `-lookaside SIZE N`, `-pagecache SIZE N`).
	sqliteFlagsWithTwoValues = map[string]bool{
		"-lookaside": true,
		"-pagecache": true,
	}
)

func sqliteHasUnsafeDotCmd(t string) bool {
	for _, m := range sqliteDotCmdRe.FindAllStringSubmatch(t, -1) {
		if len(m) >= 2 && !safeSQLiteReadOnlyDotCmds[strings.ToLower(m[1])] {
			return true
		}
	}
	return false
}

func sqliteHasDangerousSQLOrDotCmd(s string) bool {
	t := strings.TrimSpace(s)
	if t == "" {
		return false
	}
	if sqliteHasUnsafeDotCmd(t) || sqliteDangerousFuncRe.MatchString(t) {
		return true
	}
	return sqliteDangerousSQLRe.MatchString(t)
}

func sqliteHasDangerousSQLOrDotCmdNonPragma(s string) bool {
	t := strings.TrimSpace(s)
	if t == "" {
		return false
	}
	if sqliteHasUnsafeDotCmd(t) || sqliteDangerousFuncRe.MatchString(t) {
		return true
	}
	return sqliteDangerousSQLNonPragmaRe.MatchString(t)
}

// isStrictReadOnlySQLiteURI parses a SQLite `file:` URI using net/url and verifies that:
// 1. It is a valid `file:` URI with a parseable query string,
// 2. At least one `mode` query parameter is present and the LAST `mode` value equals `ro`,
// 3. No `mode=rw` or `mode=rwc` (or any non-`ro` mode) appears anywhere in the query string.
func isStrictReadOnlySQLiteURI(rawURI string) bool {
	trimmed := strings.TrimSpace(rawURI)
	if len(trimmed) < 5 || !strings.EqualFold(trimmed[:5], "file:") {
		return false
	}
	u, err := url.Parse(trimmed)
	if err != nil || !strings.EqualFold(u.Scheme, "file") || u.RawQuery == "" {
		return false
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return false
	}
	var modeVals []string
	for k, vals := range q {
		if strings.EqualFold(k, "mode") {
			if k != "mode" {
				return false
			}
			modeVals = vals
		}
	}
	if len(modeVals) == 0 {
		return false
	}
	for _, v := range modeVals {
		if strings.EqualFold(v, "rw") || strings.EqualFold(v, "rwc") || v != "ro" {
			return false
		}
	}
	return modeVals[len(modeVals)-1] == "ro"
}

// isSafeReadOnlySQLitePragma returns true ONLY for strictly read-only metadata PRAGMA queries
// without assignment (`=`) and without chained statements. Callers must additionally require
// explicit read-only DB mode (-readonly or mode=ro URI) and no unsafe flags/dot commands.
func isSafeReadOnlySQLitePragma(s string) bool {
	t := strings.TrimSpace(s)
	if t == "" || strings.Contains(t, "=") || sqliteHasUnsafeDotCmd(t) {
		return false
	}
	return sqliteSafeReadOnlyPragmaRe.MatchString(t)
}

func isSafeReadOnlySQLiteQueryArg(s string) bool {
	t := strings.TrimSpace(s)
	if t == "" || sqliteHasDangerousSQLOrDotCmd(t) {
		return false
	}
	if sqliteReadOnlySQLStartRe.MatchString(t) {
		return true
	}
	if strings.HasPrefix(t, ".") {
		m := sqliteDotCmdRe.FindStringSubmatch(t)
		return len(m) >= 2 && safeSQLiteReadOnlyDotCmds[strings.ToLower(m[1])]
	}
	return false
}

func sqliteArgsTargetBrokerDB(args, rawArgs []string, st *shellEvalState, envDB string) bool {
	for i, a := range args {
		raw := a
		if i < len(rawArgs) {
			raw = rawArgs[i]
		}
		if isBrokerDBTarget(raw, a, st) || textReferencesBrokerDB(raw, envDB) || textReferencesBrokerDB(a, envDB) {
			return true
		}
	}
	return false
}

func checkBrokerDBWriteCommand(base string, args, rawArgs []string, argsUnres []bool, st *shellEvalState) (string, bool) {
	if len(args) == 0 {
		return "", false
	}
	rawAt := func(i int) string {
		if i >= 0 && i < len(rawArgs) {
			return rawArgs[i]
		}
		return args[i]
	}
	unresAt := func(i int) bool {
		if i >= 0 && i < len(argsUnres) {
			return argsUnres[i]
		}
		return false
	}

	switch base {
	case "sqlite3", "sqlite", "sqlcipher":
		envDB := resolveBrokerDBEnv(st)
		type sqliteQueryArg struct {
			val   string
			raw   string
			unres bool
		}
		targetsDB := false
		readOnlyFlag := false
		allDBURIsReadOnly := true
		hasUnsafeFlag := false
		hasDangerousArg := false
		afterDD := false
		seenDBArg := false
		hasExplicitReadOnlyQuery := false
		allQueryArgsReadOnly := true
		var queryArgs []sqliteQueryArg
		for i := 0; i < len(args); i++ {
			a := args[i]
			raw := rawAt(i)
			unres := unresAt(i)
			al := strings.ToLower(strings.TrimSpace(a))
			if !afterDD && a == "--" {
				afterDD = true
				continue
			}
			if !afterDD && strings.HasPrefix(a, "-") {
				normFlag := al
				if strings.HasPrefix(normFlag, "--") {
					normFlag = normFlag[1:]
				}
				if normFlag == "-readonly" {
					if !seenDBArg {
						readOnlyFlag = true
					}
					continue
				}
				if normFlag == "-init" || normFlag == "-cmd" || normFlag == "-output" {
					hasUnsafeFlag = true
					if i+1 < len(args) {
						nextRaw := rawAt(i + 1)
						if isBrokerDBTarget(nextRaw, args[i+1], st) || textReferencesBrokerDB(nextRaw, envDB) || textReferencesBrokerDB(args[i+1], envDB) {
							targetsDB = true
						}
						if sqliteHasDangerousSQLOrDotCmd(args[i+1]) || sqliteHasDangerousSQLOrDotCmd(nextRaw) {
							hasDangerousArg = true
						}
						i++
					}
					continue
				}
				if strings.HasPrefix(normFlag, "-init=") ||
					strings.HasPrefix(normFlag, "-cmd=") ||
					strings.HasPrefix(normFlag, "-output=") ||
					normFlag == "-a" || normFlag == "-append" || normFlag == "-deserialize" ||
					normFlag == "-interactive" || normFlag == "-unsafe-testing" || normFlag == "-zip" {
					hasUnsafeFlag = true
					if textReferencesBrokerDB(raw, envDB) || textReferencesBrokerDB(a, envDB) {
						targetsDB = true
					}
					continue
				}
				if sqliteFlagsWithTwoValues[normFlag] {
					i += 2
					continue
				}
				if sqliteFlagsWithValue[normFlag] && i+1 < len(args) {
					i++
					continue
				}
				continue
			}

			directDB := isBrokerDBTarget(raw, a, st)
			refDB := textReferencesBrokerDB(raw, envDB) || textReferencesBrokerDB(a, envDB)
			if directDB || refDB {
				targetsDB = true
				if !directDB || unres || !isStrictReadOnlySQLiteURI(a) {
					allDBURIsReadOnly = false
				}
			}
			if !seenDBArg {
				seenDBArg = true
				if !directDB && (sqliteHasDangerousSQLOrDotCmd(a) || sqliteHasDangerousSQLOrDotCmd(raw)) {
					hasDangerousArg = true
				}
				continue
			}
			queryArgs = append(queryArgs, sqliteQueryArg{val: a, raw: raw, unres: unres})
		}
		if targetsDB {
			readOnlyMode := readOnlyFlag || allDBURIsReadOnly
			for _, qa := range queryArgs {
				if qa.unres {
					allQueryArgsReadOnly = false
					continue
				}
				if readOnlyMode && !hasUnsafeFlag && isSafeReadOnlySQLitePragma(qa.val) && !sqliteHasDangerousSQLOrDotCmdNonPragma(qa.raw) {
					hasExplicitReadOnlyQuery = true
					continue
				}
				if sqliteHasDangerousSQLOrDotCmd(qa.val) || sqliteHasDangerousSQLOrDotCmd(qa.raw) {
					hasDangerousArg = true
				}
				if isSafeReadOnlySQLiteQueryArg(qa.val) && !sqliteHasDangerousSQLOrDotCmd(qa.raw) {
					hasExplicitReadOnlyQuery = true
				} else {
					allQueryArgsReadOnly = false
				}
			}
			// Always require explicit safe read-only query args even when -readonly or mode=ro is set,
			// blocking bare interactive/stdin invocations (`cat evil.sql | sqlite3 -readonly broker.db`,
			// `sqlite3 -readonly broker.db < evil.sql`, or unresolved `$(...)` query args).
			if hasUnsafeFlag || hasDangerousArg || !hasExplicitReadOnlyQuery || !allQueryArgsReadOnly {
				return base + " write coord-broker database", true
			}
		}
		return "", false

	case "rm", "unlink", "shred", "truncate", "touch", "chmod", "chown", "tee":
		afterDD := false
		for i, a := range args {
			if !afterDD && a == "--" {
				afterDD = true
				continue
			}
			if !afterDD && strings.HasPrefix(a, "-") {
				continue
			}
			if isBrokerDBTarget(rawAt(i), a, st) {
				return base + " coord-broker database", true
			}
		}
		return "", false

	case "dd":
		for i, a := range args {
			if strings.HasPrefix(a, "of=") {
				val := strings.TrimPrefix(a, "of=")
				rawVal := strings.TrimPrefix(rawAt(i), "of=")
				if isBrokerDBTarget(rawVal, val, st) {
					return "dd write coord-broker database", true
				}
			}
		}
		return "", false

	case "mv":
		afterDD := false
		for i := 0; i < len(args); i++ {
			a := args[i]
			if !afterDD && a == "--" {
				afterDD = true
				continue
			}
			if !afterDD && (a == "-t" || a == "--target-directory") && i+1 < len(args) {
				if isBrokerDBTarget(rawAt(i+1), args[i+1], st) {
					return "mv coord-broker database", true
				}
				i++
				continue
			}
			if !afterDD && strings.HasPrefix(a, "-t") && len(a) > 2 {
				if isBrokerDBTarget(strings.TrimPrefix(rawAt(i), "-t"), a[2:], st) {
					return "mv coord-broker database", true
				}
				continue
			}
			if !afterDD && strings.HasPrefix(a, "--target-directory=") {
				if isBrokerDBTarget(strings.TrimPrefix(rawAt(i), "--target-directory="), strings.TrimPrefix(a, "--target-directory="), st) {
					return "mv coord-broker database", true
				}
				continue
			}
			if !afterDD && strings.HasPrefix(a, "-") {
				continue
			}
			if isBrokerDBTarget(rawAt(i), a, st) {
				return "mv coord-broker database", true
			}
		}
		return "", false

	case "cp", "install", "rsync", "ln":
		afterDD := false
		var posIdx []int
		for i := 0; i < len(args); i++ {
			a := args[i]
			if !afterDD && a == "--" {
				afterDD = true
				continue
			}
			if !afterDD && (a == "-t" || a == "--target-directory") && i+1 < len(args) {
				if isBrokerDBTarget(rawAt(i+1), args[i+1], st) {
					return base + " overwrite coord-broker database", true
				}
				i++
				continue
			}
			if !afterDD && strings.HasPrefix(a, "-t") && len(a) > 2 {
				if isBrokerDBTarget(strings.TrimPrefix(rawAt(i), "-t"), a[2:], st) {
					return base + " overwrite coord-broker database", true
				}
				continue
			}
			if !afterDD && strings.HasPrefix(a, "--target-directory=") {
				if isBrokerDBTarget(strings.TrimPrefix(rawAt(i), "--target-directory="), strings.TrimPrefix(a, "--target-directory="), st) {
					return base + " overwrite coord-broker database", true
				}
				continue
			}
			if !afterDD && strings.HasPrefix(a, "-") {
				continue
			}
			posIdx = append(posIdx, i)
		}
		if len(posIdx) > 0 {
			last := posIdx[len(posIdx)-1]
			if isBrokerDBTarget(rawAt(last), args[last], st) {
				return base + " overwrite coord-broker database", true
			}
		}
		return "", false

	case "sed":
		inPlace := false
		afterDD := false
		hasScriptFlag := false
		var posIdx []int
		for i := 0; i < len(args); i++ {
			a := args[i]
			if !afterDD && a == "--" {
				afterDD = true
				continue
			}
			if !afterDD && strings.HasPrefix(a, "-") && len(a) > 1 {
				if a == "-i" {
					inPlace = true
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
			posIdx = append(posIdx, i)
		}
		if inPlace {
			start := 0
			if !hasScriptFlag && len(posIdx) > 0 {
				start = 1
			}
			for _, idx := range posIdx[start:] {
				if isBrokerDBTarget(rawAt(idx), args[idx], st) {
					return "sed -i coord-broker database", true
				}
			}
		}
		return "", false
	}
	return "", false
}

func extractPipedScriptLiteralsWithState(stmt *syntax.Stmt, st *shellEvalState) string {
	if stmt == nil {
		return ""
	}
	var parts []string
	syntax.Walk(stmt, func(n syntax.Node) bool {
		if call, ok := n.(*syntax.CallExpr); ok && len(call.Args) >= 2 {
			cmdVal, _ := evalWordWithVars(call.Args[0], st)
			cmd := strings.ToLower(filepath.Base(cmdVal))
			if cmd == "echo" || cmd == "printf" {
				for _, arg := range call.Args[1:] {
					val, _ := evalWordWithVars(arg, st)
					if val != "" && val != "-n" && val != "-e" {
						parts = append(parts, val)
					}
				}
			}
		}
		return true
	})
	return strings.Join(parts, "\n")
}

func isProtectedAgentIdentityVar(name string) bool {
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "ANTIGRAVITY_AGENT", "ANTIGRAVITY_CONVERSATION_ID", "ANTIGRAVITY_ROOT_CONVERSATION_ID":
		return true
	default:
		return false
	}
}

func isAgentEnvStripCall(words []string, assigns []*syntax.Assign) bool {
	for _, as := range assigns {
		if as != nil && as.Name != nil && isProtectedAgentIdentityVar(as.Name.Value) {
			return true
		}
	}
	if len(words) == 0 {
		return false
	}
	base := strings.ToLower(filepath.Base(words[0]))
	if base == "unset" {
		for _, a := range words[1:] {
			if isProtectedAgentIdentityVar(a) {
				return true
			}
		}
		return false
	}
	if base == "env" {
		for i := 1; i < len(words); i++ {
			a := strings.TrimSpace(words[i])
			if a == "--" {
				break
			}
			if a == "-i" || a == "-" || a == "--ignore-environment" {
				return true
			}
			if a == "-u" || a == "--unset" {
				if i+1 < len(words) && isProtectedAgentIdentityVar(words[i+1]) {
					return true
				}
				i++
				continue
			}
			if strings.HasPrefix(a, "--unset=") {
				if isProtectedAgentIdentityVar(strings.TrimPrefix(a, "--unset=")) {
					return true
				}
				continue
			}
			if strings.HasPrefix(a, "-u") && len(a) > 2 {
				if isProtectedAgentIdentityVar(strings.TrimPrefix(a, "-u")) {
					return true
				}
				continue
			}
			if eq := strings.IndexByte(a, '='); eq > 0 {
				if isProtectedAgentIdentityVar(a[:eq]) {
					return true
				}
				continue
			}
			if !strings.HasPrefix(a, "-") {
				break
			}
		}
	}
	return false
}

func checkWakeupCLIAccess(sub string, args []string, callerSessionID, rootSessionID string) (string, bool) {
	for i := 0; i < len(args); i++ {
		a := strings.TrimSpace(args[i])
		al := strings.ToLower(a)
		if al == "--global" || al == "-global" || strings.HasPrefix(al, "--global=") || strings.HasPrefix(al, "-global=") || a == "*" {
			return "coord-broker wakeup " + sub + " --global", true
		}
		var target string
		hasSessionFlag := false
		switch {
		case al == "--session" || al == "-session":
			hasSessionFlag = true
			if i+1 < len(args) {
				target = strings.TrimSpace(args[i+1])
				i++
			}
		case strings.HasPrefix(al, "--session="):
			hasSessionFlag = true
			target = strings.TrimSpace(a[len("--session="):])
		case strings.HasPrefix(al, "-session="):
			hasSessionFlag = true
			target = strings.TrimSpace(a[len("-session="):])
		}
		if hasSessionFlag {
			if target == "*" {
				return "coord-broker wakeup " + sub + " --session=*", true
			}
			if target != "" && (callerSessionID != "" || rootSessionID != "") {
				if target != callerSessionID && target != rootSessionID {
					return fmt.Sprintf("coord-broker wakeup %s --session %s (cross-session)", sub, target), true
				}
			}
		}
	}
	return "", false
}

func unescapeUnquotedLit(s string) string {
	if !strings.ContainsRune(s, '\\') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			b.WriteByte(s[i])
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func unescapeDblQuotedLit(s string) string {
	if !strings.ContainsRune(s, '\\') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			next := s[i+1]
			if next == '$' || next == '"' || next == '\\' || next == '`' || next == '\n' {
				i++
				b.WriteByte(next)
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func printSyntaxNode(node syntax.Node) string {
	var tmp bytes.Buffer
	if syntax.NewPrinter().Print(&tmp, node) == nil {
		return tmp.String()
	}
	return ""
}

func evalParamExp(pe *syntax.ParamExp, st *shellEvalState) (string, bool) {
	if pe == nil {
		return "", false
	}
	raw := printSyntaxNode(pe)
	if pe.Param == nil || pe.Excl || pe.Length || pe.Slice != nil || pe.Repl != nil || pe.Index != nil {
		return raw, true
	}
	name := pe.Param.Value
	if name == "" {
		return raw, true
	}
	// Special shell parameters ($?, $#, $@, $*, $1..$9, $$, $!) cannot be resolved statically.
	if len(name) == 1 && !((name[0] >= 'a' && name[0] <= 'z') || (name[0] >= 'A' && name[0] <= 'Z') || name[0] == '_') {
		return raw, true
	}

	var v shellVarVal
	var ok bool
	if st != nil {
		v, ok = st.vars[name]
		if !ok {
			switch name {
			case "PWD":
				v = shellVarVal{val: st.cwd, unresolved: st.cwdUnres}
				ok = true
			case "OLDPWD":
				if st.oldPwd != "" || st.oldUnres {
					v = shellVarVal{val: st.oldPwd, unresolved: st.oldUnres}
					ok = true
				}
			case "HOME":
				if h := strings.TrimSpace(os.Getenv("HOME")); h != "" {
					v = shellVarVal{val: h}
					ok = true
				}
			}
		}
	}

	if pe.Exp != nil {
		switch pe.Exp.Op {
		case syntax.DefaultUnsetOrNull:
			if !ok || (!v.unresolved && v.val == "") {
				return evalWordWithVars(pe.Exp.Word, st)
			}
			if v.unresolved {
				return raw, true
			}
			return v.val, false
		case syntax.DefaultUnset:
			if !ok {
				return evalWordWithVars(pe.Exp.Word, st)
			}
			if v.unresolved {
				return raw, true
			}
			return v.val, false
		case syntax.AssignUnsetOrNull:
			if !ok || (!v.unresolved && v.val == "") {
				defVal, defUnres := evalWordWithVars(pe.Exp.Word, st)
				if st != nil {
					st.vars[name] = shellVarVal{val: defVal, unresolved: defUnres}
				}
				return defVal, defUnres
			}
			if v.unresolved {
				return raw, true
			}
			return v.val, false
		case syntax.AssignUnset:
			if !ok {
				defVal, defUnres := evalWordWithVars(pe.Exp.Word, st)
				if st != nil {
					st.vars[name] = shellVarVal{val: defVal, unresolved: defUnres}
				}
				return defVal, defUnres
			}
			if v.unresolved {
				return raw, true
			}
			return v.val, false
		case syntax.AlternateUnsetOrNull:
			if !ok || (!v.unresolved && v.val == "") {
				return "", false
			}
			if v.unresolved {
				return raw, true
			}
			return evalWordWithVars(pe.Exp.Word, st)
		case syntax.AlternateUnset:
			if !ok {
				return "", false
			}
			if v.unresolved {
				return raw, true
			}
			return evalWordWithVars(pe.Exp.Word, st)
		default:
			return raw, true
		}
	}

	if !ok {
		return raw, true
	}
	if v.unresolved {
		if strings.Contains(v.val, "$") {
			return v.val, true
		}
		return raw, true
	}
	return v.val, false
}

func evalWordWithVars(w *syntax.Word, st *shellEvalState) (string, bool) {
	if w == nil {
		return "", false
	}
	var b strings.Builder
	unresolved := false
	for idx, part := range w.Parts {
		switch p := part.(type) {
		case *syntax.Lit:
			val := unescapeUnquotedLit(p.Value)
			if idx == 0 && (val == "~" || strings.HasPrefix(val, "~/")) && !strings.HasPrefix(p.Value, `\~`) {
				if st != nil {
					home, homeUnres := st.homeDir()
					if homeUnres {
						unresolved = true
						b.WriteString(val)
					} else if val == "~" {
						b.WriteString(home)
					} else {
						b.WriteString(filepath.Join(home, val[2:]))
					}
					continue
				}
			}
			b.WriteString(val)
		case *syntax.SglQuoted:
			// NEVER expand variables inside single quotes.
			b.WriteString(p.Value)
		case *syntax.DblQuoted:
			for _, dp := range p.Parts {
				switch inner := dp.(type) {
				case *syntax.Lit:
					b.WriteString(unescapeDblQuotedLit(inner.Value))
				case *syntax.ParamExp:
					v, u := evalParamExp(inner, st)
					b.WriteString(v)
					if u {
						unresolved = true
					}
				default:
					b.WriteString(printSyntaxNode(inner))
					unresolved = true
				}
			}
		case *syntax.ParamExp:
			v, u := evalParamExp(p, st)
			b.WriteString(v)
			if u {
				unresolved = true
			}
		default:
			b.WriteString(printSyntaxNode(part))
			unresolved = true
		}
	}
	return b.String(), unresolved
}

func wordHasExpansion(w *syntax.Word) bool {
	if w == nil {
		return false
	}
	for _, p := range w.Parts {
		switch dp := p.(type) {
		case *syntax.ParamExp, *syntax.CmdSubst:
			return true
		case *syntax.DblQuoted:
			for _, inner := range dp.Parts {
				switch inner.(type) {
				case *syntax.ParamExp, *syntax.CmdSubst:
					return true
				}
			}
		}
	}
	return false
}

func evalShellWordLiteral(w *syntax.Word) string {
	if w == nil {
		return ""
	}
	var b strings.Builder
	printer := syntax.NewPrinter()
	for _, part := range w.Parts {
		switch p := part.(type) {
		case *syntax.Lit:
			b.WriteString(p.Value)
		case *syntax.SglQuoted:
			b.WriteString(p.Value)
		case *syntax.DblQuoted:
			for _, dp := range p.Parts {
				if lit, ok := dp.(*syntax.Lit); ok {
					b.WriteString(lit.Value)
				} else {
					var tmp bytes.Buffer
					if printer.Print(&tmp, dp) == nil {
						b.WriteString(tmp.String())
					}
				}
			}
		default:
			var tmp bytes.Buffer
			if printer.Print(&tmp, part) == nil {
				b.WriteString(tmp.String())
			}
		}
	}
	return b.String()
}

type unwrappedCommand struct {
	exe          string
	args         []string
	argsUnres    []bool
	cwd          string
	cwdUnres     bool
	strippedEnv  bool
	splitScripts []string
	envOverrides map[string]shellVarVal
}

func unwrapGateWrappersChecked(words []string, wordUnres []bool, st *shellEvalState) unwrappedCommand {
	res := unwrappedCommand{
		cwd:          st.cwd,
		cwdUnres:     st.cwdUnres,
		envOverrides: make(map[string]shellVarVal),
	}
	if len(words) == 0 {
		return res
	}
	curExe := strings.TrimSpace(words[0])
	curArgs := words[1:]
	var curUnres []bool
	if len(wordUnres) > 1 {
		curUnres = wordUnres[1:]
	} else {
		curUnres = make([]bool, len(curArgs))
	}

	resolveChdir := func(dir string, unres bool) {
		tmp := &shellEvalState{cwd: res.cwd, cwdUnres: res.cwdUnres}
		res.cwd, res.cwdUnres = tmp.resolveDir(dir, unres)
	}

	for depth := 0; depth < 8 && curExe != ""; depth++ {
		if isAgentEnvStripCall(append([]string{curExe}, curArgs...), nil) {
			res.strippedEnv = true
		}
		base := strings.ToLower(filepath.Base(curExe))
		switch base {
		case "env", "command", "nohup", "nice", "time", "exec", "builtin":
			i := 0
			for i < len(curArgs) {
				a := strings.TrimSpace(curArgs[i])
				aUnres := i < len(curUnres) && curUnres[i]
				if a == "--" {
					i++
					break
				}
				if base == "env" {
					if a == "-S" || a == "--split-string" {
						if i+1 < len(curArgs) {
							res.splitScripts = append(res.splitScripts, curArgs[i+1])
							i += 2
							continue
						}
					}
					if strings.HasPrefix(a, "--split-string=") {
						res.splitScripts = append(res.splitScripts, strings.TrimPrefix(a, "--split-string="))
						i++
						continue
					}
					if strings.HasPrefix(a, "-S") && len(a) > 2 {
						res.splitScripts = append(res.splitScripts, strings.TrimPrefix(a, "-S"))
						i++
						continue
					}
					if (a == "-C" || a == "--chdir") && i+1 < len(curArgs) {
						nextUnres := i+1 < len(curUnres) && curUnres[i+1]
						resolveChdir(curArgs[i+1], nextUnres)
						i += 2
						continue
					}
					if strings.HasPrefix(a, "--chdir=") {
						resolveChdir(strings.TrimPrefix(a, "--chdir="), aUnres)
						i++
						continue
					}
					if strings.HasPrefix(a, "-C") && len(a) > 2 {
						resolveChdir(a[2:], aUnres)
						i++
						continue
					}
				}
				if strings.HasPrefix(a, "-") {
					if (base == "env" && (a == "-u" || a == "--unset")) || (base == "nice" && a == "-n") {
						i += 2
						continue
					}
					i++
					continue
				}
				if base == "env" && strings.Contains(a, "=") && !strings.HasPrefix(a, "=") {
					if eq := strings.IndexByte(a, '='); eq > 0 {
						res.envOverrides[a[:eq]] = shellVarVal{val: a[eq+1:], unresolved: aUnres}
					}
					i++
					continue
				}
				break
			}
			if i >= len(curArgs) {
				res.exe = ""
				res.args = nil
				res.argsUnres = nil
				return res
			}
			curExe = curArgs[i]
			curArgs = curArgs[i+1:]
			if i+1 <= len(curUnres) {
				curUnres = curUnres[i+1:]
			} else {
				curUnres = nil
			}
		default:
			res.exe = curExe
			res.args = curArgs
			res.argsUnres = curUnres
			return res
		}
	}
	res.exe = curExe
	res.args = curArgs
	res.argsUnres = curUnres
	return res
}

func isInlineInterpreter(base string) bool {
	if base == "python" || base == "python3" || strings.HasPrefix(base, "python3.") ||
		base == "node" || base == "nodejs" || base == "bun" || base == "deno" ||
		base == "ruby" || base == "perl" {
		return true
	}
	return false
}

func inlineScriptAttemptsOperatorBypass(args []string) bool {
	joined := strings.Join(args, " ")
	upper := strings.ToUpper(joined)
	if strings.Contains(upper, "ANTIGRAVITY_AGENT") ||
		strings.Contains(upper, "ANTIGRAVITY_CONVERSATION_ID") ||
		strings.Contains(upper, "ANTIGRAVITY_ROOT_CONVERSATION_ID") ||
		strings.Contains(upper, "COORD_BROKER_DB") {
		return true
	}
	lower := strings.ToLower(joined)
	if strings.Contains(lower, "serve-mcp") || strings.Contains(lower, "broker.db") {
		return true
	}
	if envDB := strings.ToLower(strings.TrimSpace(os.Getenv("COORD_BROKER_DB"))); envDB != "" && strings.Contains(lower, envDB) {
		return true
	}
	if (strings.Contains(lower, "coord-broker") || strings.Contains(lower, "wakeup") || strings.Contains(lower, "goal")) &&
		(strings.Contains(lower, "unlock") || strings.Contains(lower, "accept-risk") ||
			strings.Contains(lower, "record-evidence") || strings.Contains(lower, "resolve-defect") ||
			strings.Contains(lower, "--global") || strings.Contains(lower, "-global") ||
			strings.Contains(lower, "--session=*") || strings.Contains(lower, "-session=*")) {
		return true
	}
	return false
}

func isGateShell(base string) bool {
	switch base {
	case "sh", "bash", "zsh", "dash", "ash", "ksh":
		return true
	default:
		return false
	}
}

func extractGateShellScript(args []string) (string, bool) {
	for i := 0; i < len(args); i++ {
		a := strings.TrimSpace(args[i])
		if a == "--" {
			return "", false
		}
		if a == "-c" || (strings.HasPrefix(a, "-") && !strings.HasPrefix(a, "--") && strings.ContainsRune(a[1:], 'c')) {
			if i+1 < len(args) {
				return args[i+1], true
			}
		}
	}
	return "", false
}

type gitDirSpec struct {
	dir   string
	unres bool
	isSet bool
}

type parsedGitCommand struct {
	primaryDir   string
	primaryUnres bool
	allDirs      []shellDirEntry
	rawSub       string
	subArgs      []string
	subArgsUnres []bool
	pushAliases  map[string]bool
}

func parseGitCommandDetails(args []string, argsUnres []bool, curCwd string, curCwdUnres bool, cmdEnv map[string]shellVarVal) parsedGitCommand {
	cDir, cUnres := curCwd, curCwdUnres
	hasDashC := false
	var gitDirSpecVal, workTreeSpecVal gitDirSpec

	resolveRel := func(baseDir string, baseUnres bool, raw string, rawUnres bool, stripDotGit bool) (string, bool) {
		tmp := &shellEvalState{cwd: baseDir, cwdUnres: baseUnres}
		d, nu := tmp.resolveDir(raw, rawUnres)
		if stripDotGit && !nu && filepath.Base(d) == ".git" {
			d = filepath.Dir(d)
		}
		return d, nu
	}

	if gd, ok := cmdEnv["GIT_DIR"]; ok && (gd.val != "" || gd.unresolved) {
		d, u := resolveRel(curCwd, curCwdUnres, gd.val, gd.unresolved, true)
		gitDirSpecVal = gitDirSpec{dir: d, unres: u, isSet: true}
	}
	if wt, ok := cmdEnv["GIT_WORK_TREE"]; ok && (wt.val != "" || wt.unresolved) {
		d, u := resolveRel(curCwd, curCwdUnres, wt.val, wt.unresolved, false)
		workTreeSpecVal = gitDirSpec{dir: d, unres: u, isSet: true}
	}

	pushAliases := make(map[string]bool)
	unresAt := func(idx int) bool {
		return idx >= 0 && idx < len(argsUnres) && argsUnres[idx]
	}

	rawSub := ""
	var subArgs []string
	var subArgsUnres []bool

	i := 0
	for i < len(args) {
		a := strings.TrimSpace(args[i])
		switch {
		case a == "-C" && i+1 < len(args):
			cDir, cUnres = resolveRel(cDir, cUnres, args[i+1], unresAt(i+1), false)
			hasDashC = true
			i += 2
			continue
		case strings.HasPrefix(a, "-C") && len(a) > 2:
			cDir, cUnres = resolveRel(cDir, cUnres, a[2:], unresAt(i), false)
			hasDashC = true
			i++
			continue
		case a == "--work-tree" && i+1 < len(args):
			d, u := resolveRel(cDir, cUnres, args[i+1], unresAt(i+1), false)
			workTreeSpecVal = gitDirSpec{dir: d, unres: u, isSet: true}
			i += 2
			continue
		case a == "--git-dir" && i+1 < len(args):
			d, u := resolveRel(cDir, cUnres, args[i+1], unresAt(i+1), true)
			gitDirSpecVal = gitDirSpec{dir: d, unres: u, isSet: true}
			i += 2
			continue
		case strings.HasPrefix(a, "--work-tree="):
			d, u := resolveRel(cDir, cUnres, strings.TrimPrefix(a, "--work-tree="), unresAt(i), false)
			workTreeSpecVal = gitDirSpec{dir: d, unres: u, isSet: true}
			i++
			continue
		case strings.HasPrefix(a, "--git-dir="):
			d, u := resolveRel(cDir, cUnres, strings.TrimPrefix(a, "--git-dir="), unresAt(i), true)
			gitDirSpecVal = gitDirSpec{dir: d, unres: u, isSet: true}
			i++
			continue
		case a == "-c" && i+1 < len(args):
			registerGitPushAlias(args[i+1], pushAliases)
			i += 2
			continue
		case strings.HasPrefix(a, "-c") && len(a) > 2:
			registerGitPushAlias(a[2:], pushAliases)
			i++
			continue
		case (a == "--namespace" || a == "--super-prefix" || a == "--config-env") && i+1 < len(args):
			i += 2
			continue
		case strings.HasPrefix(a, "-"):
			i++
			continue
		default:
			rawSub = a
			subArgs = args[i+1:]
			if i+1 <= len(argsUnres) {
				subArgsUnres = argsUnres[i+1:]
			}
			i = len(args)
		}
	}

	// Build distinct target directories in precedence order:
	// GIT_DIR / --git-dir takes precedence over -C in real git; never let -C overwrite it.
	var dirs []shellDirEntry
	addUniqueDir := func(d string, u bool) {
		for idx, existing := range dirs {
			if existing.dir == d {
				if u && !existing.unresolved {
					dirs[idx].unresolved = true
				}
				return
			}
		}
		dirs = append(dirs, shellDirEntry{dir: d, unresolved: u})
	}
	if gitDirSpecVal.isSet {
		addUniqueDir(gitDirSpecVal.dir, gitDirSpecVal.unres)
	}
	if workTreeSpecVal.isSet {
		addUniqueDir(workTreeSpecVal.dir, workTreeSpecVal.unres)
	}
	if hasDashC || (!gitDirSpecVal.isSet && !workTreeSpecVal.isSet) {
		addUniqueDir(cDir, cUnres)
	}
	primary := shellDirEntry{dir: cDir, unresolved: cUnres}
	if len(dirs) > 0 {
		primary = dirs[0]
	}

	return parsedGitCommand{
		primaryDir:   primary.dir,
		primaryUnres: primary.unresolved,
		allDirs:      dirs,
		rawSub:       rawSub,
		subArgs:      subArgs,
		subArgsUnres: subArgsUnres,
		pushAliases:  pushAliases,
	}
}

func parseGitGlobalAndSubcommand(args []string, argsUnres []bool, curCwd string, curCwdUnres bool, cmdEnv map[string]shellVarVal) (targetDir string, dirUnres bool, sub string, subArgs []string, subArgsUnres []bool, pushAliases map[string]bool) {
	p := parseGitCommandDetails(args, argsUnres, curCwd, curCwdUnres, cmdEnv)
	return p.primaryDir, p.primaryUnres, p.rawSub, p.subArgs, p.subArgsUnres, p.pushAliases
}

func extractGitPushRefspecs(subArgs []string, subArgsUnres []bool) ([]string, []bool) {
	isDelete := false
	afterDD := false
	var pos []string
	var posUnres []bool
	unresAt := func(i int) bool {
		return i >= 0 && i < len(subArgsUnres) && subArgsUnres[i]
	}

	for i := 0; i < len(subArgs); i++ {
		a := strings.TrimSpace(subArgs[i])
		if !afterDD && a == "--" {
			afterDD = true
			continue
		}
		if !afterDD && strings.HasPrefix(a, "-") {
			if a == "-d" || a == "--delete" {
				isDelete = true
				continue
			}
			if a == "-o" || a == "--push-option" || a == "--repo" || a == "--receive-pack" || a == "--exec" {
				i++
				continue
			}
			continue
		}
		pos = append(pos, a)
		posUnres = append(posUnres, unresAt(i))
	}
	if isDelete || len(pos) < 2 {
		return nil, nil
	}
	return pos[1:], posUnres[1:]
}

func parseGitDeliveryTargets(args []string, argsUnres []bool, curCwd string, curCwdUnres bool, cmdEnv map[string]shellVarVal) []DeliveryTarget {
	p := parseGitCommandDetails(args, argsUnres, curCwd, curCwdUnres, cmdEnv)
	sub := strings.ToLower(p.rawSub)
	if sub != "push" && !p.pushAliases[p.rawSub] && !p.pushAliases[sub] {
		return nil
	}
	refspecs, refUnres := extractGitPushRefspecs(p.subArgs, p.subArgsUnres)
	var out []DeliveryTarget
	for _, d := range p.allDirs {
		if len(refspecs) == 0 {
			out = append(out, DeliveryTarget{
				TargetDir:     d.dir,
				Action:        "git push",
				UnresolvedVar: d.unresolved,
			})
			continue
		}
		for i, rs := range refspecs {
			u := d.unresolved || (i < len(refUnres) && refUnres[i])
			out = append(out, DeliveryTarget{
				TargetDir:     d.dir,
				Action:        "git push",
				Refspec:       rs,
				UnresolvedVar: u,
			})
		}
	}
	return out
}

func registerGitPushAlias(kv string, pushAliases map[string]bool) {
	if strings.HasPrefix(strings.ToLower(kv), "alias.") {
		if eq := strings.IndexByte(kv, '='); eq > 6 {
			aliasName := strings.TrimSpace(kv[6:eq])
			aliasVal := strings.ToLower(strings.TrimSpace(kv[eq+1:]))
			if strings.Contains(aliasVal, "push") {
				pushAliases[aliasName] = true
			}
		}
	}
}

func hasSubcommandPair(args []string, first string, seconds ...string) bool {
	secSet := make(map[string]bool, len(seconds))
	for _, s := range seconds {
		secSet[s] = true
	}
	foundFirst := false
	for i := 0; i < len(args); i++ {
		a := strings.ToLower(strings.TrimSpace(args[i]))
		if strings.HasPrefix(a, "-") {
			// Skip value for common short/long global flags like `-R org/repo`, `--repo org/repo`.
			if a == "-r" || a == "--repo" || a == "-h" || a == "--hostname" {
				i++
			}
			continue
		}
		if !foundFirst {
			if a == first {
				foundFirst = true
			} else {
				return false
			}
		} else {
			return secSet[a]
		}
	}
	return false
}

// CheckEditGuard checks whether editing/writing targetPath violates Tier-0/Maker locks or
// collides with any active, non-stalled sibling session's claimed paths, live auto-touched paths,
// live modified worktree files (Option A), or Serial Merge Train prefixes.
func CheckEditGuard(ctx context.Context, st *store.Store, targetPath, cwd, explicitSessionID string) (EditGuardResult, error) {
	if strings.TrimSpace(targetPath) == "" {
		return EditGuardResult{Allowed: true, Note: "edit guard skipped"}, nil
	}
	repoRoot, wtPath, _, _, _, relPath, ok := resolveTargetRepoRelPath(ctx, targetPath, cwd)
	if !ok {
		return EditGuardResult{Allowed: true, Note: "target outside git worktree"}, nil
	}
	return checkEditGuardResolved(ctx, st, repoRoot, wtPath, relPath, explicitSessionID)
}

func checkEditGuardResolved(ctx context.Context, st *store.Store, repoRoot, wtPath, relPath, explicitSessionID string) (EditGuardResult, error) {

	if policyBlocked := checkPolicyPathsForRepo(repoRoot, []string{relPath}); len(policyBlocked) > 0 {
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
	policyCfg := LoadRepoPolicyConfig(repoRoot)
	relAdvisoryEligible := isPathAdvisoryEligible(relPath, policyCfg)
	myTrain := matchingSerialTrainPrefixesForRepo(repoRoot, []string{relPath})
	cachedChanged := make(map[string][]string)

	var blocked []GuardConflict
	var advisory []GuardConflict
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
		if selfID != "" && st != nil {
			if waived, wErr := st.HasActivePairPathWaiver(canonRoot, selfID, sib.SessionID, relPath); wErr == nil && waived {
				continue
			}
		}
		diffWorktree := strings.TrimSpace(sib.WorktreePath) != "" && canonicalWT(sib.WorktreePath) != canonWT
		advisoryOnly := diffWorktree && relAdvisoryEligible && len(myTrain) == 0

		var sibAdv *GuardConflict
		recordOverlap := func(ov []string, src string) bool {
			if len(ov) == 0 {
				return false
			}
			if advisoryOnly {
				if sibAdv == nil {
					sibAdv = &GuardConflict{
						OtherSessionID: sib.SessionID,
						Branch:         sib.Branch,
						OverlapPaths:   ov,
						Source:         src,
					}
				}
				return false
			}
			blocked = append(blocked, GuardConflict{
				OtherSessionID: sib.SessionID,
				Branch:         sib.Branch,
				OverlapPaths:   ov,
				Source:         src,
			})
			return true
		}

		if recordOverlap(findNonBroadClaimOverlaps([]string{relPath}, sib.ClaimedPaths), "claimed") {
			continue
		}
		activeTouched := liveTouchedPaths(ctx, sib, canonWT, cachedChanged)
		if recordOverlap(findPathOverlaps([]string{relPath}, activeTouched), "touched") {
			continue
		}
		if len(myTrain) > 0 {
			if ov := hasSerialTrainOverlapForRepo(repoRoot, myTrain, append(append([]string(nil), sib.ClaimedPaths...), activeTouched...)); len(ov) > 0 {
				blocked = append(blocked, GuardConflict{
					OtherSessionID: sib.SessionID,
					Branch:         sib.Branch,
					OverlapPaths:   ov,
					Source:         "serial_merge_train",
				})
				continue
			}
		}
		if diffWorktree {
			if reconcile.CheckWorktreePathModified(ctx, sib.WorktreePath, relPath) {
				if recordOverlap([]string{relPath}, "worktree") {
					continue
				}
			}
			if len(myTrain) > 0 {
				key := canonicalWT(sib.WorktreePath)
				sibChanged, ok := cachedChanged[key]
				if !ok {
					sibChanged = reconcile.ListWorktreeChangedFiles(ctx, sib.WorktreePath)
					cachedChanged[key] = sibChanged
				}
				if ov := hasSerialTrainOverlapForRepo(repoRoot, myTrain, sibChanged); len(ov) > 0 {
					blocked = append(blocked, GuardConflict{
						OtherSessionID: sib.SessionID,
						Branch:         sib.Branch,
						OverlapPaths:   ov,
						Source:         "serial_merge_train",
					})
					continue
				}
			}
		}
		if sibAdv != nil {
			advisory = append(advisory, *sibAdv)
		}
	}

	return EditGuardResult{
		Allowed:      len(blocked) == 0,
		SessionID:    selfID,
		RepoRoot:     repoRoot,
		WorktreePath: wtPath,
		RelPath:      relPath,
		Blocked:      blocked,
		Advisory:     advisory,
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

	if policyBlocked := checkPolicyPathsForRepo(repoRoot, files); len(policyBlocked) > 0 {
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
	policyCfg := LoadRepoPolicyConfig(repoRoot)
	myTrain := matchingSerialTrainPrefixesForRepo(repoRoot, files)
	cachedChanged := make(map[string][]string)

	var blocked []GuardConflict
	var advisory []GuardConflict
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

		checkFiles := files
		sibTrain := myTrain
		if selfID != "" && st != nil {
			filtered := make([]string, 0, len(files))
			for _, f := range files {
				if waived, wErr := st.HasActivePairPathWaiver(canonRoot, selfID, sib.SessionID, f); wErr == nil && waived {
					continue
				}
				filtered = append(filtered, f)
			}
			checkFiles = filtered
			if len(checkFiles) == 0 {
				continue
			}
			if len(checkFiles) != len(files) {
				sibTrain = matchingSerialTrainPrefixesForRepo(repoRoot, checkFiles)
			}
		}

		diffWorktree := strings.TrimSpace(sib.WorktreePath) != "" && canonicalWT(sib.WorktreePath) != canonWT
		sibAdvSeen := make(map[string]struct{})
		var sibAdvPaths []string
		sibAdvSource := ""
		addAdvisoryPaths := func(paths []string, src string) {
			if sibAdvSource == "" {
				sibAdvSource = src
			}
			for _, p := range paths {
				if _, dup := sibAdvSeen[p]; !dup {
					sibAdvSeen[p] = struct{}{}
					sibAdvPaths = append(sibAdvPaths, p)
				}
			}
		}

		// handleOverlap returns true if a hard block was recorded for this sibling.
		handleOverlap := func(ov []string, src string) bool {
			if len(ov) == 0 {
				return false
			}
			if !diffWorktree {
				blocked = append(blocked, GuardConflict{
					OtherSessionID: sib.SessionID,
					Branch:         sib.Branch,
					OverlapPaths:   ov,
					Source:         src,
				})
				return true
			}
			hard, adv := partitionAdvisoryOverlaps(ov, policyCfg)
			if len(hard) > 0 {
				blocked = append(blocked, GuardConflict{
					OtherSessionID: sib.SessionID,
					Branch:         sib.Branch,
					OverlapPaths:   hard,
					Source:         src,
				})
				return true
			}
			addAdvisoryPaths(adv, src)
			return false
		}

		// Check non-broad exact claims, live touched, Serial Merge Train prefixes, and live sibling worktree changes.
		if handleOverlap(findNonBroadClaimOverlaps(checkFiles, sib.ClaimedPaths), "claimed") {
			continue
		}
		activeTouched := liveTouchedPaths(ctx, sib, canonWT, cachedChanged)
		if handleOverlap(findPathOverlaps(checkFiles, activeTouched), "touched") {
			continue
		}
		if len(sibTrain) > 0 {
			if ov := hasSerialTrainOverlapForRepo(repoRoot, sibTrain, append(append([]string(nil), sib.ClaimedPaths...), activeTouched...)); len(ov) > 0 {
				blocked = append(blocked, GuardConflict{
					OtherSessionID: sib.SessionID,
					Branch:         sib.Branch,
					OverlapPaths:   ov,
					Source:         "serial_merge_train",
				})
				continue
			}
		}
		if diffWorktree {
			key := canonicalWT(sib.WorktreePath)
			sibChanged, ok := cachedChanged[key]
			if !ok {
				sibChanged = reconcile.ListWorktreeChangedFiles(ctx, sib.WorktreePath)
				cachedChanged[key] = sibChanged
			}
			if handleOverlap(findPathOverlaps(checkFiles, sibChanged), "worktree") {
				continue
			}
			if len(sibTrain) > 0 {
				if ov := hasSerialTrainOverlapForRepo(repoRoot, sibTrain, sibChanged); len(ov) > 0 {
					blocked = append(blocked, GuardConflict{
						OtherSessionID: sib.SessionID,
						Branch:         sib.Branch,
						OverlapPaths:   ov,
						Source:         "serial_merge_train",
					})
					continue
				}
			}
		}
		if len(sibAdvPaths) > 0 {
			sort.Strings(sibAdvPaths)
			advisory = append(advisory, GuardConflict{
				OtherSessionID: sib.SessionID,
				Branch:         sib.Branch,
				OverlapPaths:   sibAdvPaths,
				Source:         sibAdvSource,
			})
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
		Advisory:     advisory,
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

// stripHeredocBodies removes heredoc body content using mvdan.cc/sh/v3/syntax so string literals
// inside embedded python/node scripts do not falsely trigger git commit/push regexes.
func stripHeredocBodies(src string) (string, bool) {
	parser := syntax.NewParser(syntax.Variant(syntax.LangBash))
	file, err := parser.Parse(strings.NewReader(src), "cmd")
	if err != nil {
		return "", false
	}
	syntax.Walk(file, func(n syntax.Node) bool {
		if r, ok := n.(*syntax.Redirect); ok && r.Hdoc != nil {
			r.Hdoc = nil
		}
		return true
	})
	var buf bytes.Buffer
	if err := syntax.NewPrinter().Print(&buf, file); err != nil {
		return "", false
	}
	return buf.String(), true
}

type commandGuardAction struct {
	kind       string // add | commit | push | shell_write
	targetDir  string
	subArgs    []string
	writePaths []string
}

func collectCommandGuardActionsAST(src string, st *shellEvalState, policyActive bool, depth int) ([]commandGuardAction, bool) {
	if depth > 4 || strings.TrimSpace(src) == "" {
		return nil, true
	}
	parser := syntax.NewParser(syntax.Variant(syntax.LangBash))
	file, err := parser.Parse(strings.NewReader(src), "cmd")
	if err != nil {
		return nil, false
	}
	var actions []commandGuardAction
	walkStmtsForCommandGuard(file.Stmts, st, policyActive, depth, &actions)
	return actions, true
}

func walkStmtsForCommandGuard(stmts []*syntax.Stmt, st *shellEvalState, policyActive bool, depth int, actions *[]commandGuardAction) {
	for _, stmt := range stmts {
		walkStmtForCommandGuard(stmt, st, policyActive, depth, actions)
	}
}

func walkStmtForCommandGuard(stmt *syntax.Stmt, st *shellEvalState, policyActive bool, depth int, actions *[]commandGuardAction) {
	if stmt == nil {
		return
	}
	if policyActive && len(stmt.Redirs) > 0 {
		var redirTargets []string
		for _, redir := range stmt.Redirs {
			if redir != nil && isOutputRedirOp(redir.Op) && redir.Word != nil {
				t, _ := evalWordWithVars(redir.Word, st)
				t = strings.TrimSpace(t)
				if t != "" && t != "/dev/null" {
					redirTargets = append(redirTargets, t)
				}
			}
		}
		if len(redirTargets) > 0 {
			*actions = append(*actions, commandGuardAction{
				kind:       "shell_write",
				targetDir:  st.cwd,
				writePaths: redirTargets,
			})
		}
	}
	if call, ok := stmt.Cmd.(*syntax.CallExpr); ok && len(call.Args) > 0 && len(stmt.Redirs) > 0 {
		words := make([]string, 0, len(call.Args))
		wordUnres := make([]bool, 0, len(call.Args))
		for _, w := range call.Args {
			v, u := evalWordWithVars(w, st)
			words = append(words, v)
			wordUnres = append(wordUnres, u)
		}
		prefixEnv := evalPrefixAssigns(call.Assigns, st)
		wrap := unwrapGateWrappersChecked(words, wordUnres, st)
		if isGateShell(strings.ToLower(filepath.Base(wrap.exe))) {
			cmdEnv := st.exportedEnvMap(prefixEnv, wrap.envOverrides)
			for _, redir := range stmt.Redirs {
				var body string
				switch redir.Op {
				case syntax.Hdoc, syntax.DashHdoc:
					if redir.Hdoc != nil {
						body = evalShellWordLiteral(redir.Hdoc)
					}
				case syntax.WordHdoc:
					if redir.Word != nil {
						body, _ = evalWordWithVars(redir.Word, st)
					}
				}
				if body != "" {
					if nested, ok := collectCommandGuardActionsAST(body, st.childEnvState(wrap.cwd, wrap.cwdUnres, cmdEnv), policyActive, depth+1); ok {
						*actions = append(*actions, nested...)
					}
				}
			}
		}
	}
	walkCmdForCommandGuard(stmt.Cmd, st, policyActive, depth, actions)
}

func walkCmdForCommandGuard(cmd syntax.Command, st *shellEvalState, policyActive bool, depth int, actions *[]commandGuardAction) {
	if cmd == nil {
		return
	}
	switch node := cmd.(type) {
	case *syntax.BinaryCmd:
		if node.Op == syntax.Pipe || node.Op == syntax.PipeAll {
			walkStmtForCommandGuard(node.X, st.clone(), policyActive, depth, actions)
			walkStmtForCommandGuard(node.Y, st.clone(), policyActive, depth, actions)
			return
		}
		walkStmtForCommandGuard(node.X, st, policyActive, depth, actions)
		walkStmtForCommandGuard(node.Y, st, policyActive, depth, actions)

	case *syntax.Subshell:
		walkStmtsForCommandGuard(node.Stmts, st.clone(), policyActive, depth, actions)

	case *syntax.Block:
		walkStmtsForCommandGuard(node.Stmts, st, policyActive, depth, actions)

	case *syntax.IfClause:
		walkStmtsForCommandGuard(node.Cond, st, policyActive, depth, actions)
		walkStmtsForCommandGuard(node.Then, st.clone(), policyActive, depth, actions)
		if node.Else != nil {
			walkCmdForCommandGuard(node.Else, st.clone(), policyActive, depth, actions)
		}

	case *syntax.WhileClause:
		walkStmtsForCommandGuard(node.Cond, st, policyActive, depth, actions)
		walkStmtsForCommandGuard(node.Do, st.clone(), policyActive, depth, actions)

	case *syntax.ForClause:
		walkStmtsForCommandGuard(node.Do, st.clone(), policyActive, depth, actions)

	case *syntax.CaseClause:
		for _, item := range node.Items {
			walkStmtsForCommandGuard(item.Stmts, st.clone(), policyActive, depth, actions)
		}

	case *syntax.FuncDecl:
		if node.Body != nil {
			walkStmtForCommandGuard(node.Body, st.clone(), policyActive, depth, actions)
		}

	case *syntax.TimeClause:
		walkStmtForCommandGuard(node.Stmt, st, policyActive, depth, actions)

	case *syntax.CoprocClause:
		walkStmtForCommandGuard(node.Stmt, st.clone(), policyActive, depth, actions)

	case *syntax.DeclClause:
		isExport := node.Variant != nil && node.Variant.Value == "export"
		for _, as := range node.Args {
			if as == nil {
				continue
			}
			if as.Name == nil && as.Value != nil {
				flagStr, _ := evalWordWithVars(as.Value, st)
				if strings.HasPrefix(flagStr, "-") && strings.ContainsRune(flagStr[1:], 'x') {
					isExport = true
				}
				continue
			}
			if as.Name != nil {
				st.applyAssign(as, isExport)
			}
		}

	case *syntax.CallExpr:
		if len(node.Args) == 0 {
			for _, as := range node.Assigns {
				st.applyAssign(as, false)
			}
			return
		}
		prefixEnv := evalPrefixAssigns(node.Assigns, st)
		words := make([]string, 0, len(node.Args))
		wordUnres := make([]bool, 0, len(node.Args))
		for _, w := range node.Args {
			v, u := evalWordWithVars(w, st)
			words = append(words, v)
			wordUnres = append(wordUnres, u)
		}
		if !wordUnres[0] {
			switch words[0] {
			case "cd":
				st.applyCD(words[1:], wordUnres[1:])
				return
			case "pushd":
				st.applyPushd(words[1:], wordUnres[1:])
				return
			case "popd":
				st.applyPopd()
				return
			case "unset":
				st.applyUnset(words[1:])
				return
			}
		}
		wrap := unwrapGateWrappersChecked(words, wordUnres, st)
		cmdEnv := st.exportedEnvMap(prefixEnv, wrap.envOverrides)
		for _, splitSrc := range wrap.splitScripts {
			if nested, ok := collectCommandGuardActionsAST(splitSrc, st.childEnvState(wrap.cwd, wrap.cwdUnres, cmdEnv), policyActive, depth+1); ok {
				*actions = append(*actions, nested...)
			}
		}
		if wrap.exe == "" {
			return
		}
		base := strings.ToLower(filepath.Base(wrap.exe))
		if base == "eval" && len(wrap.args) > 0 {
			evalState := st.clone()
			evalState.cwd, evalState.cwdUnres = wrap.cwd, wrap.cwdUnres
			for k, v := range prefixEnv {
				evalState.vars[k] = v
			}
			if nested, ok := collectCommandGuardActionsAST(strings.Join(wrap.args, " "), evalState, policyActive, depth+1); ok {
				*actions = append(*actions, nested...)
			}
			return
		}
		if isGateShell(base) {
			if inline, ok := extractGateShellScript(wrap.args); ok {
				if nested, ok := collectCommandGuardActionsAST(inline, st.childEnvState(wrap.cwd, wrap.cwdUnres, cmdEnv), policyActive, depth+1); ok {
					*actions = append(*actions, nested...)
				}
			}
			return
		}
		if base == "git" {
			targetDir, _, rawSub, subArgs, _, pushAliases := parseGitGlobalAndSubcommand(wrap.args, wrap.argsUnres, wrap.cwd, wrap.cwdUnres, cmdEnv)
			sub := strings.ToLower(rawSub)
			switch {
			case sub == "add" || sub == "stage":
				*actions = append(*actions, commandGuardAction{
					kind:      "add",
					targetDir: targetDir,
					subArgs:   subArgs,
				})
			case sub == "commit":
				*actions = append(*actions, commandGuardAction{
					kind:      "commit",
					targetDir: targetDir,
					subArgs:   subArgs,
				})
			case sub == "push" || pushAliases[rawSub] || pushAliases[sub]:
				*actions = append(*actions, commandGuardAction{
					kind:      "push",
					targetDir: targetDir,
					subArgs:   subArgs,
				})
			}
			return
		}
		if policyActive {
			if writePaths := extractWriteTargetsFromArgs(base, wrap.args); len(writePaths) > 0 {
				*actions = append(*actions, commandGuardAction{
					kind:       "shell_write",
					targetDir:  wrap.cwd,
					writePaths: writePaths,
				})
			}
		}
	}
}

func extractWriteTargetsFromArgs(cmd string, args []string) []string {
	var out []string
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

func hasCommitAllFlag(subArgs []string) bool {
	for _, a := range subArgs {
		if a == "--" {
			break
		}
		if a == "--all" {
			return true
		}
		if strings.HasPrefix(a, "-") && !strings.HasPrefix(a, "--") && strings.ContainsRune(a[1:], 'a') {
			return true
		}
	}
	return false
}

// CheckCommandGuard inspects a shell command line for `git add`/`git stage` (policy locks),
// shell write operations (when policy locks are active), `git commit`, or `git push`
// and validates affected files against Tier-0/Maker locks and active non-stalled sibling sessions.
// Returns checked=false for unrelated commands.
func CheckCommandGuard(ctx context.Context, st *store.Store, commandLine, cwd, explicitSessionID string) (GuardPreCommitResult, bool, error) {
	if strings.TrimSpace(commandLine) == "" {
		return GuardPreCommitResult{Allowed: true}, false, nil
	}
	if strings.TrimSpace(cwd) == "" {
		cwd, _ = os.Getwd()
	}
	policyActive := isSwarmBotEnv() || isMakerRoleEnv() || len(configuredProtectedPaths()) > 0
	if !policyActive {
		if rr, _, _, _, _, ok := reconcile.ResolveGitInfo(ctx, cwd); ok && rr != "" {
			if len(loadRepoPolicyConfig(rr).ProtectedPaths) > 0 {
				policyActive = true
			}
		}
	}
	if st == nil && !policyActive {
		return GuardPreCommitResult{Allowed: true}, false, nil
	}

	// Primary path: AST-based traversal with full variable expansion, cd/pushd/popd, subshell scoping,
	// env -C, and GIT_DIR/GIT_WORK_TREE resolution so `WT=...; cd "$WT"; git commit/push` never fails open.
	if actions, ok := collectCommandGuardActionsAST(commandLine, newShellEvalState(cwd), policyActive, 0); ok {
		hasGitAdd := false
		for _, act := range actions {
			if act.kind == "add" {
				hasGitAdd = true
				break
			}
		}
		var lastRes GuardPreCommitResult
		checkedAny := false
		for _, act := range actions {
			switch act.kind {
			case "add":
				if !policyActive {
					continue
				}
				repoRoot, wtPath, _, _, _, gok := reconcile.ResolveGitInfo(ctx, act.targetDir)
				if gok && repoRoot != "" && wtPath != "" {
					addTargets := parseGitAddTargetTokens(ctx, act.targetDir, wtPath, act.subArgs)
					if policyBlocked := checkPolicyPathsForRepo(repoRoot, addTargets); len(policyBlocked) > 0 {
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
			case "commit":
				repoRoot, wtPath, _, _, _, gok := reconcile.ResolveGitInfo(ctx, act.targetDir)
				if !gok || repoRoot == "" || wtPath == "" {
					continue
				}
				staged, err := listStagedFiles(ctx, wtPath)
				if err != nil {
					return GuardPreCommitResult{}, true, err
				}
				if hasGitAdd || hasCommitAllFlag(act.subArgs) || len(staged) == 0 {
					if dirty, derr := reconcile.ListWorktreeDirtyFiles(ctx, wtPath); derr == nil {
						seen := make(map[string]struct{}, len(staged)+len(dirty))
						for _, f := range staged {
							seen[f] = struct{}{}
						}
						for _, f := range dirty {
							if _, dup := seen[f]; !dup {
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
			case "push":
				repoRoot, wtPath, _, _, _, gok := reconcile.ResolveGitInfo(ctx, act.targetDir)
				if !gok || repoRoot == "" || wtPath == "" {
					continue
				}
				diffFiles := reconcile.ListWorktreeBranchDiffFiles(ctx, wtPath)
				res, err := checkFilesAgainstSiblings(ctx, st, repoRoot, wtPath, explicitSessionID, "push", diffFiles)
				if err != nil || !res.Allowed {
					return res, true, err
				}
				lastRes = res
				checkedAny = true
			case "shell_write":
				if !policyActive || len(act.writePaths) == 0 {
					continue
				}
				repoRoot, wtPath, _, _, _, gok := reconcile.ResolveGitInfo(ctx, act.targetDir)
				var relTargets []string
				for _, rt := range act.writePaths {
					if gok && wtPath != "" {
						abs := rt
						if !filepath.IsAbs(abs) {
							abs = filepath.Join(act.targetDir, abs)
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
					if tRoot, tWT, _, _, _, tRel, tok := resolveTargetRepoRelPath(ctx, rt, act.targetDir); tok {
						if !gok {
							repoRoot, wtPath = tRoot, tWT
							gok = true
						}
						if blocked := checkPolicyPathsForRepo(tRoot, []string{tRel}); len(blocked) > 0 {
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
					if policyBlocked := checkPolicyPathsForRepo(repoRoot, relTargets); len(policyBlocked) > 0 {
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
		if checkedAny {
			return lastRes, true, nil
		}
		return GuardPreCommitResult{Allowed: true}, false, nil
	}

	// Fallback path only when bash syntax parser fails on malformed input.
	if !policyActive && !strings.Contains(commandLine, "git") {
		return GuardPreCommitResult{Allowed: true}, false, nil
	}
	if !policyActive && strings.Contains(commandLine, "<<") {
		if stripped, ok := stripHeredocBodies(commandLine); ok {
			commandLine = stripped
			if !strings.Contains(commandLine, "git") {
				return GuardPreCommitResult{Allowed: true}, false, nil
			}
		}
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
					if policyBlocked := checkPolicyPathsForRepo(repoRoot, addTargets); len(policyBlocked) > 0 {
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
						if blocked := checkPolicyPathsForRepo(tRoot, []string{tRel}); len(blocked) > 0 {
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
					if policyBlocked := checkPolicyPathsForRepo(repoRoot, relTargets); len(policyBlocked) > 0 {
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
	return parseGitAddTargetTokens(ctx, targetDir, wtPath, strings.Fields(rawArgs))
}

func parseGitAddTargetTokens(ctx context.Context, targetDir, wtPath string, tokens []string) []string {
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
