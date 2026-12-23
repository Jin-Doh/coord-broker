package audit

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// Rule identifiers emitted in Finding.Rule.
const (
	RuleHardcodedPersonalPath = "HARDCODED_PERSONAL_PATH"
	RuleHardcodedSecret       = "HARDCODED_SECRET"
	RuleHardcodedPrivateIP    = "HARDCODED_PRIVATE_IP"
	RuleLintSuppressionBypass = "LINT_SUPPRESSION_BYPASS"
	RuleTSTypeBypass          = "TS_TYPE_BYPASS"
	RuleTestBypass            = "TEST_BYPASS"
	RuleXSSSink               = "XSS_SINK"
)

// Severity levels emitted in Finding.Severity.
const (
	SeverityError   = "error"
	SeverityWarning = "warning"
)

// Options configures a diff-scoped or full-tree audit run.
type Options struct {
	Workdir          string `json:"workdir,omitempty"`
	BaseRef          string `json:"base_ref,omitempty"`
	ConfigPath       string `json:"config_path,omitempty"`
	Staged           bool   `json:"staged,omitempty"`
	All              bool   `json:"all,omitempty"`
	IncludeGenerated bool   `json:"include_generated,omitempty"`
}

// Finding represents one hardcoding or hygiene violation detected by the auditor.
type Finding struct {
	File     string `json:"file"`
	Line     int    `json:"line"`
	Rule     string `json:"rule"`
	Severity string `json:"severity"`
	Message  string `json:"message"`
	Snippet  string `json:"snippet"`
}

// Report summarizes the outcome of an audit run.
type Report struct {
	Passed       bool      `json:"passed"`
	Mode         string    `json:"mode"`
	BaseRef      string    `json:"base_ref,omitempty"`
	ScannedFiles int       `json:"scanned_files"`
	ScannedLines int       `json:"scanned_lines"`
	ErrorCount   int       `json:"error_count"`
	WarningCount int       `json:"warning_count"`
	Findings     []Finding `json:"findings"`
}

// Config customizes rules and ignored paths via .coord-audit.json or --config.
type Config struct {
	DisabledRules []string `json:"disabled_rules,omitempty"`
	IgnorePaths   []string `json:"ignore_paths,omitempty"`
	BaseRef       string   `json:"base_ref,omitempty"`
}

type addedLine struct {
	lineNum int
	text    string
}

var (
	reHunkHeader = regexp.MustCompile(`^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@`)

	reUnixHomePath = regexp.MustCompile(`(?:^|[^A-Za-z0-9_])/(?:Users|home)/([A-Za-z0-9._-]+)/`)
	reWinHomePath  = regexp.MustCompile(`(?i)(?:^|[^A-Za-z0-9_])C:\\{1,2}Users\\{1,2}([A-Za-z0-9._-]+)\\{1,2}`)

	reSecretPatterns = []*regexp.Regexp{
		regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`),
		regexp.MustCompile(`\bghp_[A-Za-z0-9]{36}\b`),
		regexp.MustCompile(`\bglpat-[A-Za-z0-9_-]{20,}\b`),
		regexp.MustCompile(`\bsk-[A-Za-z0-9]{20,}\b`),
		regexp.MustCompile(`\bxox[baprs]-[A-Za-z0-9-]{10,}\b`),
		regexp.MustCompile(`-----BEGIN (?:RSA |EC |OPENSSH |ED25519 )?PRIVATE KEY-----`),
	}

	reIPv4Literal = regexp.MustCompile(`(?:^|[^0-9.vV])(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})(?:[^0-9.]|$)`)

	reLintErrcheck = regexp.MustCompile(`//\s*nolint:[A-Za-z0-9_,]*errcheck\b`)
	reLintBare     = regexp.MustCompile(`//\s*nolint\s*(?:$|//)`)

	reTSTypeBypass = regexp.MustCompile(`\bas\s+any\b|\bas\s+never\b|\bas\s+unknown\s+as\b`)

	reCIAllowFailure = regexp.MustCompile(`\ballow_failure\s*:\s*true\b`)
	reGoTestSkip     = regexp.MustCompile(`\bt\.Skip(?:f|Now)?\s*\(`)

	reXSSSink = regexp.MustCompile(`\.innerHTML\s*=|\.outerHTML\s*=|\.insertAdjacentHTML\s*\(|\bdocument\.write\s*\(|\beval\s*\(|\bnew\s+Function\s*\(`)
)

var allowedPlaceholderUsers = map[string]struct{}{
	"user":        {},
	"users":       {},
	"alice":       {},
	"bob":         {},
	"dev":         {},
	"developer":   {},
	"example":     {},
	"runner":      {},
	"ubuntu":      {},
	"ci":          {},
	"app":         {},
	"node":        {},
	"nonroot":     {},
	"test":        {},
	"tester":      {},
	"demo":        {},
	"worker":      {},
	"yourname":    {},
	"youruser":    {},
	"username":    {},
	"placeholder": {},
	"me":          {},
	"you":         {},
}

var skipGuardTokens = []string{
	"runtime.GOOS",
	"GOOS",
	"os.Getenv",
	"testing.Short",
	"bwrap",
	"LookPath",
}

// Run executes the hardcoding and hygiene auditor according to opts.
func Run(ctx context.Context, opts Options) (Report, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	workdir := strings.TrimSpace(opts.Workdir)
	if workdir == "" {
		wd, err := os.Getwd()
		if err != nil {
			return Report{}, fmt.Errorf("resolve working directory: %w", err)
		}
		workdir = wd
	}
	fi, err := os.Stat(workdir)
	if err != nil {
		return Report{}, fmt.Errorf("stat workdir %q: %w", workdir, err)
	}
	if !fi.IsDir() {
		return Report{}, fmt.Errorf("workdir %q is not a directory", workdir)
	}

	repoRoot, isGit := resolveGitTopLevel(ctx, workdir)
	configRoot := workdir
	if isGit {
		configRoot = repoRoot
	}
	cfg, err := loadConfig(configRoot, opts.ConfigPath)
	if err != nil {
		return Report{}, err
	}

	disabled := make(map[string]struct{}, len(cfg.DisabledRules))
	for _, r := range cfg.DisabledRules {
		if key := strings.ToUpper(strings.TrimSpace(r)); key != "" {
			disabled[key] = struct{}{}
		}
	}

	report := Report{
		Findings: make([]Finding, 0),
	}

	if !isGit {
		if opts.Staged || strings.TrimSpace(opts.BaseRef) != "" {
			return Report{}, fmt.Errorf("workdir %q is not a git repository", workdir)
		}
		report.Mode = "walk"
		files, walkErr := collectWalkFiles(workdir)
		if walkErr != nil {
			return Report{}, walkErr
		}
		scanWholeFiles(workdir, files, opts.IncludeGenerated, cfg.IgnorePaths, disabled, &report)
		finalizeReport(&report)
		return report, nil
	}

	if opts.All {
		report.Mode = "all"
		files, lsErr := gitLsFiles(ctx, repoRoot, false)
		if lsErr != nil {
			return Report{}, lsErr
		}
		scanWholeFiles(repoRoot, files, opts.IncludeGenerated, cfg.IgnorePaths, disabled, &report)
		finalizeReport(&report)
		return report, nil
	}

	if opts.Staged {
		report.Mode = "staged"
		rawDiff, diffErr := runGit(ctx, repoRoot, "diff", "--cached", "--unified=0", "--no-color", "--no-ext-diff")
		if diffErr != nil {
			return Report{}, fmt.Errorf("git diff --cached: %w", diffErr)
		}
		byFile := parseUnifiedDiff(rawDiff)
		scanDiffLines(ctx, repoRoot, byFile, true, opts.IncludeGenerated, cfg.IgnorePaths, disabled, &report)
		finalizeReport(&report)
		return report, nil
	}

	dirtyStatus, statusErr := runGit(ctx, repoRoot, "status", "--porcelain", "-uall", "-z")
	if statusErr != nil {
		return Report{}, fmt.Errorf("git status: %w", statusErr)
	}
	isDirty := len(bytes.TrimSpace(dirtyStatus)) > 0
	explicitBase := strings.TrimSpace(opts.BaseRef)

	if isDirty && explicitBase == "" {
		report.Mode = "dirty"
		byFile := make(map[string][]addedLine)
		if gitRefExists(ctx, repoRoot, "HEAD") {
			rawDiff, diffErr := runGit(ctx, repoRoot, "diff", "--unified=0", "--no-color", "--no-ext-diff", "HEAD")
			if diffErr != nil {
				return Report{}, fmt.Errorf("git diff HEAD: %w", diffErr)
			}
			mergeDiffMaps(byFile, parseUnifiedDiff(rawDiff))
		} else {
			rawStaged, stagedErr := runGit(ctx, repoRoot, "diff", "--cached", "--unified=0", "--no-color", "--no-ext-diff")
			if stagedErr == nil {
				mergeDiffMaps(byFile, parseUnifiedDiff(rawStaged))
			}
			rawUnstaged, unstagedErr := runGit(ctx, repoRoot, "diff", "--unified=0", "--no-color", "--no-ext-diff")
			if unstagedErr == nil {
				mergeDiffMaps(byFile, parseUnifiedDiff(rawUnstaged))
			}
		}
		untracked, uErr := gitLsFiles(ctx, repoRoot, true)
		if uErr != nil {
			return Report{}, uErr
		}
		scanDiffAndUntracked(ctx, repoRoot, byFile, untracked, opts.IncludeGenerated, cfg.IgnorePaths, disabled, &report)
		finalizeReport(&report)
		return report, nil
	}

	// Clean worktree OR explicit --base provided.
	report.Mode = "diff"
	baseRef := explicitBase
	if baseRef == "" {
		baseRef = strings.TrimSpace(cfg.BaseRef)
	}
	if baseRef == "" {
		baseRef = resolveDefaultBaseRef(ctx, repoRoot)
	}
	report.BaseRef = baseRef

	byFile := make(map[string][]addedLine)
	if baseRef != "" {
		var rawDiff []byte
		var diffErr error
		if isDirty {
			rawDiff, diffErr = runGit(ctx, repoRoot, "diff", "--unified=0", "--no-color", "--no-ext-diff", baseRef)
		} else {
			rawDiff, diffErr = runGit(ctx, repoRoot, "diff", "--unified=0", "--no-color", "--no-ext-diff", baseRef+"..HEAD")
		}
		if diffErr != nil {
			return Report{}, fmt.Errorf("git diff against %q: %w", baseRef, diffErr)
		}
		mergeDiffMaps(byFile, parseUnifiedDiff(rawDiff))
	} else if gitRefExists(ctx, repoRoot, "HEAD") {
		rawShow, showErr := runGit(ctx, repoRoot, "show", "--format=", "--unified=0", "--no-color", "--no-ext-diff", "HEAD")
		if showErr != nil {
			return Report{}, fmt.Errorf("git show HEAD: %w", showErr)
		}
		mergeDiffMaps(byFile, parseUnifiedDiff(rawShow))
	}

	var untracked []string
	if isDirty {
		var uErr error
		untracked, uErr = gitLsFiles(ctx, repoRoot, true)
		if uErr != nil {
			return Report{}, uErr
		}
	}
	scanDiffAndUntracked(ctx, repoRoot, byFile, untracked, opts.IncludeGenerated, cfg.IgnorePaths, disabled, &report)
	finalizeReport(&report)
	return report, nil
}

func finalizeReport(r *Report) {
	sort.Slice(r.Findings, func(i, j int) bool {
		if r.Findings[i].File != r.Findings[j].File {
			return r.Findings[i].File < r.Findings[j].File
		}
		if r.Findings[i].Line != r.Findings[j].Line {
			return r.Findings[i].Line < r.Findings[j].Line
		}
		return r.Findings[i].Rule < r.Findings[j].Rule
	})
	errs, warns := 0, 0
	for _, f := range r.Findings {
		if f.Severity == SeverityWarning {
			warns++
		} else {
			errs++
		}
	}
	r.ErrorCount = errs
	r.WarningCount = warns
	r.Passed = errs == 0
}

func loadConfig(root, configPath string) (Config, error) {
	p := strings.TrimSpace(configPath)
	explicit := p != ""
	if !explicit {
		p = filepath.Join(root, ".coord-audit.json")
	}
	data, err := os.ReadFile(p)
	if err != nil {
		if !explicit && errors.Is(err, os.ErrNotExist) {
			return Config{}, nil
		}
		return Config{}, fmt.Errorf("read audit config %q: %w", p, err)
	}
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse audit config %q: %w", p, err)
	}
	return cfg, nil
}

func runGit(ctx context.Context, dir string, args ...string) ([]byte, error) {
	cmdArgs := make([]string, 0, len(args)+4)
	cmdArgs = append(cmdArgs, "-c", "core.quotepath=false", "-C", dir)
	cmdArgs = append(cmdArgs, args...)
	cmd := exec.CommandContext(ctx, "git", cmdArgs...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

func resolveGitTopLevel(ctx context.Context, dir string) (string, bool) {
	out, err := runGit(ctx, dir, "rev-parse", "--show-toplevel")
	if err != nil {
		return "", false
	}
	top := strings.TrimSpace(string(out))
	if top == "" {
		return "", false
	}
	return top, true
}

func gitRefExists(ctx context.Context, repoRoot, ref string) bool {
	_, err := runGit(ctx, repoRoot, "rev-parse", "--verify", "--quiet", ref)
	return err == nil
}

func resolveDefaultBaseRef(ctx context.Context, repoRoot string) string {
	headOut, err := runGit(ctx, repoRoot, "rev-parse", "--verify", "--quiet", "HEAD")
	if err != nil {
		return ""
	}
	headSHA := strings.TrimSpace(string(headOut))

	for _, cand := range []string{"origin/HEAD", "origin/main", "origin/master"} {
		if !gitRefExists(ctx, repoRoot, cand) {
			continue
		}
		mbOut, mbErr := runGit(ctx, repoRoot, "merge-base", "HEAD", cand)
		if mbErr != nil {
			continue
		}
		mb := strings.TrimSpace(string(mbOut))
		if mb != "" && mb != headSHA {
			return mb
		}
	}
	if gitRefExists(ctx, repoRoot, "HEAD~1") {
		return "HEAD~1"
	}
	return ""
}

func gitLsFiles(ctx context.Context, repoRoot string, untrackedOnly bool) ([]string, error) {
	args := []string{"ls-files", "-z"}
	if untrackedOnly {
		args = []string{"ls-files", "--others", "--exclude-standard", "-z"}
	}
	out, err := runGit(ctx, repoRoot, args...)
	if err != nil {
		return nil, fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
	}
	parts := bytes.Split(out, []byte{0})
	files := make([]string, 0, len(parts))
	for _, p := range parts {
		rel := normalizeRelPath(string(p))
		if rel != "" {
			files = append(files, rel)
		}
	}
	sort.Strings(files)
	return files, nil
}

func collectWalkFiles(root string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p == root {
			return nil
		}
		name := d.Name()
		if d.IsDir() {
			if strings.HasPrefix(name, ".") || name == "node_modules" || name == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(name, ".") {
			return nil
		}
		rel, rErr := filepath.Rel(root, p)
		if rErr != nil {
			return rErr
		}
		if nr := normalizeRelPath(rel); nr != "" {
			files = append(files, nr)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk %q: %w", root, err)
	}
	sort.Strings(files)
	return files, nil
}

func parseUnifiedDiff(raw []byte) map[string][]addedLine {
	res := make(map[string][]addedLine)
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	// Allow long single lines (e.g., minified/bundled lines before filtering).
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)

	var (
		curFile string
		curLine int
		inHunk  bool
	)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "diff --git ") {
			curFile = ""
			inHunk = false
			continue
		}
		if strings.HasPrefix(line, "+++ ") {
			inHunk = false
			target := strings.TrimSpace(strings.TrimPrefix(line, "+++ "))
			if target == "/dev/null" {
				curFile = ""
				continue
			}
			target = strings.TrimPrefix(target, "b/")
			curFile = normalizeRelPath(target)
			continue
		}
		if strings.HasPrefix(line, "--- ") {
			continue
		}
		if strings.HasPrefix(line, "@@ ") {
			m := reHunkHeader.FindStringSubmatch(line)
			if len(m) >= 2 && curFile != "" {
				start, err := strconv.Atoi(m[1])
				if err != nil {
					inHunk = false
					continue
				}
				count := 1
				if len(m) >= 3 && m[2] != "" {
					if c, cErr := strconv.Atoi(m[2]); cErr == nil {
						count = c
					}
				}
				if count == 0 {
					inHunk = false
					continue
				}
				curLine = start
				inHunk = true
			} else {
				inHunk = false
			}
			continue
		}
		if !inHunk || curFile == "" {
			continue
		}
		if strings.HasPrefix(line, "+") {
			res[curFile] = append(res[curFile], addedLine{
				lineNum: curLine,
				text:    strings.TrimRight(line[1:], "\r"),
			})
			curLine++
		} else if strings.HasPrefix(line, " ") {
			curLine++
		}
	}
	return res
}

func mergeDiffMaps(dst, src map[string][]addedLine) {
	for file, lines := range src {
		seen := make(map[int]struct{}, len(dst[file]))
		for _, existing := range dst[file] {
			seen[existing.lineNum] = struct{}{}
		}
		for _, al := range lines {
			if _, ok := seen[al.lineNum]; !ok {
				seen[al.lineNum] = struct{}{}
				dst[file] = append(dst[file], al)
			}
		}
	}
}

func scanWholeFiles(root string, files []string, includeGenerated bool, ignorePaths []string, disabled map[string]struct{}, report *Report) {
	for _, rel := range files {
		if shouldSkipFile(rel, includeGenerated, ignorePaths) {
			continue
		}
		fullPath := filepath.Join(root, filepath.FromSlash(rel))
		data, err := os.ReadFile(fullPath)
		if err != nil {
			continue
		}
		if isBinaryContent(data) {
			continue
		}
		allLines := splitLines(data)
		report.ScannedFiles++
		report.ScannedLines += len(allLines)
		for i, line := range allLines {
			scanLine(rel, i+1, line, allLines, disabled, report)
		}
	}
}

func scanDiffLines(ctx context.Context, repoRoot string, byFile map[string][]addedLine, fromIndex bool, includeGenerated bool, ignorePaths []string, disabled map[string]struct{}, report *Report) {
	files := make([]string, 0, len(byFile))
	for f := range byFile {
		files = append(files, f)
	}
	sort.Strings(files)

	for _, rel := range files {
		if shouldSkipFile(rel, includeGenerated, ignorePaths) {
			continue
		}
		added := byFile[rel]
		if len(added) == 0 {
			continue
		}
		sort.Slice(added, func(i, j int) bool {
			return added[i].lineNum < added[j].lineNum
		})

		var contextLines []string
		if strings.HasSuffix(rel, "_test.go") {
			contextLines = loadContextLines(ctx, repoRoot, rel, fromIndex)
		}

		report.ScannedFiles++
		for _, al := range added {
			if strings.IndexByte(al.text, 0) >= 0 {
				continue
			}
			report.ScannedLines++
			scanLine(rel, al.lineNum, al.text, contextLines, disabled, report)
		}
	}
}

func scanDiffAndUntracked(ctx context.Context, repoRoot string, byFile map[string][]addedLine, untracked []string, includeGenerated bool, ignorePaths []string, disabled map[string]struct{}, report *Report) {
	untrackedSet := make(map[string]struct{}, len(untracked))
	for _, u := range untracked {
		untrackedSet[u] = struct{}{}
		delete(byFile, u)
	}
	scanDiffLines(ctx, repoRoot, byFile, false, includeGenerated, ignorePaths, disabled, report)
	scanWholeFiles(repoRoot, untracked, includeGenerated, ignorePaths, disabled, report)
}

func loadContextLines(ctx context.Context, repoRoot, rel string, fromIndex bool) []string {
	if fromIndex {
		if out, err := runGit(ctx, repoRoot, "show", ":"+rel); err == nil && !isBinaryContent(out) {
			return splitLines(out)
		}
	}
	fullPath := filepath.Join(repoRoot, filepath.FromSlash(rel))
	if data, err := os.ReadFile(fullPath); err == nil && !isBinaryContent(data) {
		return splitLines(data)
	}
	if out, err := runGit(ctx, repoRoot, "show", "HEAD:"+rel); err == nil && !isBinaryContent(out) {
		return splitLines(out)
	}
	return nil
}

func splitLines(data []byte) []string {
	if len(data) == 0 {
		return nil
	}
	raw := strings.Split(string(data), "\n")
	if len(raw) > 0 && raw[len(raw)-1] == "" {
		raw = raw[:len(raw)-1]
	}
	for i := range raw {
		raw[i] = strings.TrimRight(raw[i], "\r")
	}
	return raw
}

func isBinaryContent(data []byte) bool {
	sample := data
	if len(sample) > 8192 {
		sample = sample[:8192]
	}
	return bytes.IndexByte(sample, 0) >= 0
}

func normalizeRelPath(p string) string {
	p = strings.TrimSpace(strings.ReplaceAll(p, "\\", "/"))
	p = strings.TrimPrefix(p, "./")
	p = strings.Trim(p, "/")
	if p == "" {
		return ""
	}
	cleaned := path.Clean(p)
	if cleaned == "." || cleaned == "" {
		return ""
	}
	return cleaned
}

func shouldSkipFile(rel string, includeGenerated bool, ignorePaths []string) bool {
	if !includeGenerated && isAutoIgnoredFile(rel) {
		return true
	}
	for _, pat := range ignorePaths {
		if matchIgnorePattern(pat, rel) {
			return true
		}
	}
	return false
}

func isAutoIgnoredFile(rel string) bool {
	base := path.Base(rel)
	switch base {
	case "package-lock.json", "bun.lock", "go.sum":
		return true
	}
	if strings.HasSuffix(base, ".min.js") || strings.HasSuffix(base, ".min.css") || strings.HasSuffix(base, ".pb.go") {
		return true
	}
	if strings.HasSuffix(rel, ".html") && (strings.Contains(rel, "/ui_dist/") || strings.HasPrefix(rel, "ui_dist/")) {
		return true
	}
	return false
}

func matchIgnorePattern(pattern, rel string) bool {
	pat := normalizeRelPath(pattern)
	if pat == "" {
		return false
	}
	if rel == pat {
		return true
	}
	if strings.HasPrefix(rel, pat+"/") {
		return true
	}
	if strings.HasPrefix(pat, "**/") {
		sub := strings.TrimPrefix(pat, "**/")
		if ok, _ := path.Match(sub, rel); ok {
			return true
		}
		if ok, _ := path.Match(sub, path.Base(rel)); ok {
			return true
		}
		if strings.HasSuffix(rel, "/"+sub) || strings.Contains(rel, "/"+sub+"/") {
			return true
		}
	}
	if ok, _ := path.Match(pat, rel); ok {
		return true
	}
	if !strings.Contains(pat, "/") {
		if ok, _ := path.Match(pat, path.Base(rel)); ok {
			return true
		}
	}
	return false
}

func isTestFile(rel string) bool {
	lower := strings.ToLower(rel)
	base := path.Base(lower)
	return strings.HasSuffix(base, "_test.go") ||
		strings.HasSuffix(base, ".test.ts") ||
		strings.HasSuffix(base, ".test.tsx") ||
		strings.HasSuffix(base, ".spec.ts") ||
		strings.HasSuffix(base, ".spec.tsx") ||
		strings.HasSuffix(base, ".test.js") ||
		strings.HasSuffix(base, ".test.jsx") ||
		strings.HasSuffix(base, ".spec.js") ||
		strings.HasSuffix(base, ".spec.jsx") ||
		strings.HasSuffix(base, ".test.mjs") ||
		strings.HasSuffix(base, ".pw.mjs")
}

func isDocFile(rel string) bool {
	lower := strings.ToLower(rel)
	return strings.HasPrefix(lower, "docs/") ||
		strings.Contains(lower, "/docs/") ||
		strings.HasSuffix(lower, ".md") ||
		strings.HasSuffix(lower, ".mdx") ||
		strings.HasSuffix(lower, ".txt")
}

func isCIYAMLFile(rel string) bool {
	lower := strings.ToLower(rel)
	base := path.Base(lower)
	if base == ".gitlab-ci.yml" || base == ".gitlab-ci.yaml" {
		return true
	}
	if strings.HasPrefix(base, ".gitlab-ci") && (strings.HasSuffix(base, ".yml") || strings.HasSuffix(base, ".yaml")) {
		return true
	}
	if (strings.HasPrefix(lower, ".github/workflows/") || strings.Contains(lower, "/.github/workflows/")) &&
		(strings.HasSuffix(lower, ".yml") || strings.HasSuffix(lower, ".yaml")) {
		return true
	}
	return false
}

func isCommentOnlyLine(trimmed string) bool {
	return strings.HasPrefix(trimmed, "//") ||
		strings.HasPrefix(trimmed, "/*") ||
		strings.HasPrefix(trimmed, "*") ||
		strings.HasPrefix(trimmed, "#")
}

func trimSnippet(line string) string {
	s := strings.TrimSpace(line)
	if len(s) > 160 {
		s = s[:160] + "..."
	}
	return s
}

func redactSecrets(line string) string {
	out := line
	for _, re := range reSecretPatterns {
		out = re.ReplaceAllString(out, "[REDACTED]")
	}
	return out
}

func ruleDisabled(disabled map[string]struct{}, rule string) bool {
	_, ok := disabled[rule]
	return ok
}

func scanLine(rel string, lineNum int, line string, contextLines []string, disabled map[string]struct{}, report *Report) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return
	}

	// Rule 1: HARDCODED_PERSONAL_PATH (all files; allow generic placeholder usernames).
	if !ruleDisabled(disabled, RuleHardcodedPersonalPath) {
		if user, found := findPersonalHomePath(line); found {
			report.Findings = append(report.Findings, Finding{
				File:     rel,
				Line:     lineNum,
				Rule:     RuleHardcodedPersonalPath,
				Severity: SeverityError,
				Message:  fmt.Sprintf("hardcoded personal home path for user %q; use relative path, os.UserHomeDir(), or config/env", user),
				Snippet:  trimSnippet(redactSecrets(line)),
			})
		}
	}

	// Rule 2: HARDCODED_SECRET (all files including tests & docs; always redacted in snippet).
	if !ruleDisabled(disabled, RuleHardcodedSecret) {
		if hasHardcodedSecret(line) {
			report.Findings = append(report.Findings, Finding{
				File:     rel,
				Line:     lineNum,
				Rule:     RuleHardcodedSecret,
				Severity: SeverityError,
				Message:  "possible hardcoded secret or private key material detected",
				Snippet:  trimSnippet(redactSecrets(line)),
			})
		}
	}

	// Rule 3: HARDCODED_PRIVATE_IP (non-test, non-doc production code only).
	if !ruleDisabled(disabled, RuleHardcodedPrivateIP) && !isTestFile(rel) && !isDocFile(rel) {
		if ip, found := findHardcodedPrivateIP(line); found {
			report.Findings = append(report.Findings, Finding{
				File:     rel,
				Line:     lineNum,
				Rule:     RuleHardcodedPrivateIP,
				Severity: SeverityError,
				Message:  fmt.Sprintf("hardcoded private/CGNAT IP literal %q in production code", ip),
				Snippet:  trimSnippet(redactSecrets(line)),
			})
		}
	}

	// Rule 4: LINT_SUPPRESSION_BYPASS (non-test .go files).
	if !ruleDisabled(disabled, RuleLintSuppressionBypass) && strings.HasSuffix(rel, ".go") && !strings.HasSuffix(rel, "_test.go") {
		if reLintErrcheck.MatchString(line) || reLintBare.MatchString(line) {
			report.Findings = append(report.Findings, Finding{
				File:     rel,
				Line:     lineNum,
				Rule:     RuleLintSuppressionBypass,
				Severity: SeverityError,
				Message:  "disallowed Go lint suppression (nolint:errcheck or bare nolint)",
				Snippet:  trimSnippet(redactSecrets(line)),
			})
		}
	}

	// Rule 5: TS_TYPE_BYPASS (non-test .ts/.tsx files).
	lowerRel := strings.ToLower(rel)
	if !ruleDisabled(disabled, RuleTSTypeBypass) && !isTestFile(rel) &&
		(strings.HasSuffix(lowerRel, ".ts") || strings.HasSuffix(lowerRel, ".tsx")) &&
		!isCommentOnlyLine(trimmed) {
		if reTSTypeBypass.MatchString(line) {
			report.Findings = append(report.Findings, Finding{
				File:     rel,
				Line:     lineNum,
				Rule:     RuleTSTypeBypass,
				Severity: SeverityError,
				Message:  "TypeScript type-system bypass (as any / as never / as unknown as)",
				Snippet:  trimSnippet(redactSecrets(line)),
			})
		}
	}

	// Rule 6: TEST_BYPASS (CI YAML allow_failure: true and unguarded t.Skip in *_test.go).
	if !ruleDisabled(disabled, RuleTestBypass) {
		if isCIYAMLFile(rel) && !strings.HasPrefix(trimmed, "#") && reCIAllowFailure.MatchString(line) {
			report.Findings = append(report.Findings, Finding{
				File:     rel,
				Line:     lineNum,
				Rule:     RuleTestBypass,
				Severity: SeverityError,
				Message:  "CI gate bypass: allow_failure: true is disallowed",
				Snippet:  trimSnippet(redactSecrets(line)),
			})
		}
		if strings.HasSuffix(rel, "_test.go") && !isCommentOnlyLine(trimmed) && reGoTestSkip.MatchString(line) {
			if !hasSkipGuardContext(line, lineNum, contextLines) {
				report.Findings = append(report.Findings, Finding{
					File:     rel,
					Line:     lineNum,
					Rule:     RuleTestBypass,
					Severity: SeverityError,
					Message:  "unguarded t.Skip in Go test (only OS/env/tooling-guarded skips are allowed)",
					Snippet:  trimSnippet(redactSecrets(line)),
				})
			}
		}
	}

	// Rule 7: XSS_SINK (non-test .ts/.tsx/.js/.jsx files).
	if !ruleDisabled(disabled, RuleXSSSink) && !isTestFile(rel) &&
		(strings.HasSuffix(lowerRel, ".ts") || strings.HasSuffix(lowerRel, ".tsx") ||
			strings.HasSuffix(lowerRel, ".js") || strings.HasSuffix(lowerRel, ".jsx")) &&
		!isCommentOnlyLine(trimmed) {
		if reXSSSink.MatchString(line) {
			report.Findings = append(report.Findings, Finding{
				File:     rel,
				Line:     lineNum,
				Rule:     RuleXSSSink,
				Severity: SeverityError,
				Message:  "unsafe DOM/JS XSS sink detected (innerHTML/outerHTML/insertAdjacentHTML/document.write/eval/Function)",
				Snippet:  trimSnippet(redactSecrets(line)),
			})
		}
	}
}

func findPersonalHomePath(line string) (string, bool) {
	for _, re := range []*regexp.Regexp{reUnixHomePath, reWinHomePath} {
		matches := re.FindAllStringSubmatch(line, -1)
		for _, m := range matches {
			if len(m) < 2 {
				continue
			}
			user := strings.TrimSpace(m[1])
			if user == "" {
				continue
			}
			if _, ok := allowedPlaceholderUsers[strings.ToLower(user)]; ok {
				continue
			}
			return user, true
		}
	}
	return "", false
}

func hasHardcodedSecret(line string) bool {
	for _, re := range reSecretPatterns {
		if re.MatchString(line) {
			return true
		}
	}
	return false
}

func findHardcodedPrivateIP(line string) (string, bool) {
	matches := reIPv4Literal.FindAllStringSubmatchIndex(line, -1)
	for _, idx := range matches {
		if len(idx) < 4 {
			continue
		}
		ip := line[idx[2]:idx[3]]
		after := line[idx[3]:]
		parts := strings.Split(ip, ".")
		if len(parts) != 4 {
			continue
		}
		var oct [4]int
		valid := true
		for i, p := range parts {
			v, err := strconv.Atoi(p)
			if err != nil || v < 0 || v > 255 {
				valid = false
				break
			}
			oct[i] = v
		}
		if !valid {
			continue
		}
		a, b, c, d := oct[0], oct[1], oct[2], oct[3]
		// Skip loopback and RFC-5737 documentation ranges.
		if a == 127 || (a == 0 && b == 0 && c == 0 && d == 0) {
			continue
		}
		if (a == 192 && b == 0 && c == 2) ||
			(a == 198 && b == 51 && c == 100) ||
			(a == 203 && b == 0 && c == 113) {
			continue
		}
		// Skip canonical RFC-1918 / RFC-6598 CIDR network block definitions (e.g., SSRF policy rules).
		if (a == 10 && b == 0 && c == 0 && d == 0 && strings.HasPrefix(after, "/8")) ||
			(a == 172 && b == 16 && c == 0 && d == 0 && strings.HasPrefix(after, "/12")) ||
			(a == 192 && b == 168 && c == 0 && d == 0 && strings.HasPrefix(after, "/16")) ||
			(a == 100 && b == 64 && c == 0 && d == 0 && strings.HasPrefix(after, "/10")) {
			continue
		}
		// Flag RFC-1918 private ranges and RFC-6598 CGNAT range.
		if a == 10 ||
			(a == 192 && b == 168) ||
			(a == 172 && b >= 16 && b <= 31) ||
			(a == 100 && b >= 64 && b <= 127) {
			return ip, true
		}
	}
	return "", false
}

func hasSkipGuardContext(line string, lineNum int, contextLines []string) bool {
	if containsSkipGuardToken(line) {
		return true
	}
	if len(contextLines) == 0 || lineNum <= 1 {
		return false
	}
	start := lineNum - 4
	if start < 0 {
		start = 0
	}
	end := lineNum - 1
	if end > len(contextLines) {
		end = len(contextLines)
	}
	for i := start; i < end; i++ {
		if containsSkipGuardToken(contextLines[i]) {
			return true
		}
	}
	return false
}

func containsSkipGuardToken(s string) bool {
	for _, tok := range skipGuardTokens {
		if strings.Contains(s, tok) {
			return true
		}
	}
	return false
}
