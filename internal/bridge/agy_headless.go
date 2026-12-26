package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

const (
	agyServerProbeTimeout = 5 * time.Second
	agyServerStartTimeout = 15 * time.Second
)

// configureProcessGroup isolates child commands into their own process group so
// cancelling ctx kills the entire process tree (-pid) and leaves no orphans.
func configureProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil || cmd.Process.Pid <= 0 {
			return nil
		}
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	if cmd.WaitDelay == 0 {
		cmd.WaitDelay = 2 * time.Second
	}
}

func formatDurationCompact(d time.Duration) string {
	if d <= 0 {
		return "0s"
	}
	if d >= time.Minute && d%time.Minute == 0 {
		return fmt.Sprintf("%dm", int64(d/time.Minute))
	}
	if d >= time.Second && d%time.Second == 0 {
		return fmt.Sprintf("%ds", int64(d/time.Second))
	}
	return d.String()
}

type headlessPatchOutput struct {
	Summary         string          `json:"summary,omitempty"`
	Result          string          `json:"result,omitempty"`
	Response        string          `json:"response,omitempty"`
	Text            string          `json:"text,omitempty"`
	MRURL           string          `json:"mr_url,omitempty"`
	CommitSHA       string          `json:"commit_sha,omitempty"`
	Branch          string          `json:"branch,omitempty"`
	EvidenceKind    string          `json:"evidence_kind,omitempty"`
	EvidenceURLs    []string        `json:"evidence_urls,omitempty"`
	EvidenceSummary string          `json:"evidence_summary,omitempty"`
	ChangedFiles    []string        `json:"changed_files,omitempty"`
	BeforeText      string          `json:"before_text,omitempty"`
	AfterText       string          `json:"after_text,omitempty"`
	PlaybookRule    string          `json:"playbook_rule,omitempty"`
	HTMLPreview     string          `json:"html_preview,omitempty"`
	FileIDs         []string        `json:"file_ids,omitempty"`
	Metrics         json.RawMessage `json:"metrics,omitempty"`
}

func isAgyServerActive(ctx context.Context, agyPath string) bool {
	pctx, cancel := context.WithTimeout(ctx, agyServerProbeTimeout)
	defer cancel()
	cmd := exec.CommandContext(pctx, agyPath, "server", "status")
	configureProcessGroup(cmd)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return false
	}
	lower := strings.ToLower(string(out))
	if strings.Contains(lower, "inactive") || strings.Contains(lower, "stopped") {
		return false
	}
	return strings.Contains(lower, "status: running") || strings.Contains(lower, "status: active")
}

// ensureWarmAgyServer verifies whether the shared local agy server is running,
// starting it once if inactive. Returns false gracefully when unavailable so
// headless calls still work without --server (and fake-binary tests keep passing).
func ensureWarmAgyServer(ctx context.Context, agyPath string) bool {
	if isAgyServerActive(ctx, agyPath) {
		return true
	}
	sctx, cancel := context.WithTimeout(ctx, agyServerStartTimeout)
	defer cancel()
	startCmd := exec.CommandContext(sctx, agyPath, "server", "start")
	configureProcessGroup(startCmd)
	if err := startCmd.Run(); err != nil {
		return false
	}
	return isAgyServerActive(ctx, agyPath)
}

type agyCLIDeniedAction struct {
	Action      string `json:"action"`
	DisplayName string `json:"display_name"`
}

type agyCLIWrapperCheck struct {
	ConversationID string               `json:"conversation_id,omitempty"`
	Status         string               `json:"status,omitempty"`
	Model          string               `json:"model,omitempty"`
	Provider       string               `json:"provider,omitempty"`
	Summary        string               `json:"summary,omitempty"`
	Result         string               `json:"result,omitempty"`
	Response       string               `json:"response,omitempty"`
	Text           string               `json:"text,omitempty"`
	Output         string               `json:"output,omitempty"`
	Verdict        string               `json:"verdict,omitempty"`
	Findings       json.RawMessage      `json:"findings,omitempty"`
	DeniedActions  []agyCLIDeniedAction `json:"denied_actions,omitempty"`
}

const defaultPatchBranchPrefix = "coord-auto/"

var (
	validMRPathRe            = regexp.MustCompile(`/(?:(?:-/)?merge_requests|pull|mr)/[1-9][0-9]*(?:/.*)?$`)
	validBranchPrefixRe      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/-]*/$`)
	validBranchSuffixRe      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/-]*$`)
	hallucinatedToolCallRe   = regexp.MustCompile(`(?i)(?:\{\s*"(?:name|tool)"\s*:\s*"(?:bash|shell|exec|sh|terminal|run_command|read_file|view_file|grep_search|find_by_name|list_dir|edit_file|write_file)"\s*,\s*"(?:arguments|args|parameters|input)"\s*:|\{\s*"function"\s*:\s*\{\s*"name"\s*:\s*"(?:bash|shell|exec|sh|terminal|run_command|read_file|view_file)"|<\s*/?\s*tool_call\s*>)`)
	blockedVerdictAnchorRe   = regexp.MustCompile(`(?im)^\s*(?:\[?BLOCKED\]?(?:\s*[:\-]|$)|(?:status|verdict)\s*[:=]\s*blocked\b)`)
	unavailableRepoOrToolsRe = regexp.MustCompile(`(?i)(?:no\s+(?:codebase|repository|repo|workspace)\s+(?:is\s+)?mounted|(?:codebase|repository|repo|workspace)\s+(?:is\s+)?(?:not|un)mounted|(?:cannot|can't|unable\s+to)\s+access\s+(?:the\s+)?(?:codebase|repository|repo|workspace|files?)|no\s+tools?\s+(?:are\s+)?available|tools?\s+(?:are\s+)?(?:unavailable|not\s+available)|(?:do\s+not|don't)\s+have\s+access\s+to\s+(?:any\s+)?(?:tools?|files?|the\s+repository|the\s+codebase)|without\s+(?:file\s*system|filesystem|repo|repository|tool)\s+access|워크스페이스에\s*(?:첨부\s*)?(?:코드베이스|저장소|리포지토리)가?\s*마운트되어\s*있지|(?:코드베이스|저장소|리포지토리)(?:가|이)?\s*마운트(?:되어\s*있지|되지| 안\s*됨|안됨)|(?:리포지토리|코드베이스|저장소|파일\s*시스템)(?:에|의)?\s*접근(?:할\s*수\s*없|이?\s*불가|권한이\s*없)|(?:사용\s*가능한\s*)?도구(?:가\s*없|를\s*사용할\s*수\s*없))`)
)

func sanitizePatchBranchPrefix(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("branch_prefix is empty")
	}
	if !strings.HasSuffix(trimmed, "/") {
		trimmed += "/"
	}
	if !validBranchPrefixRe.MatchString(trimmed) {
		return "", fmt.Errorf("invalid branch_prefix %q: must start with alphanumeric and contain only [A-Za-z0-9._/-]", raw)
	}
	if strings.Contains(trimmed, "..") || strings.Contains(trimmed, "//") || strings.Contains(trimmed, "/.") || strings.Contains(trimmed, "./") || strings.Contains(trimmed, ".lock/") {
		return "", fmt.Errorf("invalid branch_prefix %q: contains forbidden git ref sequence", raw)
	}
	lower := strings.ToLower(trimmed)
	if lower == "main/" || lower == "master/" {
		return "", fmt.Errorf("invalid branch_prefix %q: cannot use protected branch name as prefix", raw)
	}
	return trimmed, nil
}

func resolveDefaultPatchBranchPrefix() string {
	if envPrefix := strings.TrimSpace(os.Getenv("COORD_BRIDGE_BRANCH_PREFIX")); envPrefix != "" {
		if sanitized, err := sanitizePatchBranchPrefix(envPrefix); err == nil {
			return sanitized
		}
	}
	return defaultPatchBranchPrefix
}

func resolvePatchBranchPrefix(payloadPrefix, configuredPrefix string) (string, error) {
	if strings.TrimSpace(payloadPrefix) != "" {
		return sanitizePatchBranchPrefix(payloadPrefix)
	}
	if strings.TrimSpace(configuredPrefix) != "" {
		return sanitizePatchBranchPrefix(configuredPrefix)
	}
	return resolveDefaultPatchBranchPrefix(), nil
}

func validateMRURL(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsAny(trimmed, " \t\r\n") {
		return errors.New("mr_url is empty or contains whitespace")
	}
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil {
		return fmt.Errorf("invalid mr_url %q: requires http/https URL with host and no userinfo", truncateSummary(trimmed))
	}
	if !validMRPathRe.MatchString(u.Path) {
		return fmt.Errorf("invalid mr_url %q: missing merge_requests/pull/mr numeric path", truncateSummary(trimmed))
	}
	return nil
}

func validatePatchBranch(raw string) error {
	return validatePatchBranchWithPrefix(raw, resolveDefaultPatchBranchPrefix())
}

func validatePatchBranchWithPrefix(raw, prefix string) error {
	cleanPrefix, err := sanitizePatchBranchPrefix(prefix)
	if err != nil {
		return fmt.Errorf("patch_and_mr invalid branch prefix: %w", err)
	}
	branch := strings.TrimSpace(raw)
	if branch == "" {
		return fmt.Errorf("patch_and_mr branch is empty; expected %s* feature branch", cleanPrefix)
	}
	lower := strings.ToLower(branch)
	if lower == "main" || lower == "master" || branch == "HEAD" {
		return fmt.Errorf("patch_and_mr refused protected/detached branch %q; must use %s* feature branch", branch, cleanPrefix)
	}
	if !strings.HasPrefix(branch, cleanPrefix) {
		return fmt.Errorf("patch_and_mr invalid branch %q; must match %s* non-main feature branch", branch, cleanPrefix)
	}
	suffix := strings.TrimPrefix(branch, cleanPrefix)
	if suffix == "" || strings.Contains(branch, "..") || strings.Contains(branch, "//") || strings.Contains(branch, "/.") || strings.Contains(branch, "./") || strings.HasSuffix(branch, "/") || strings.HasSuffix(branch, ".") || strings.HasSuffix(branch, ".lock") || !validBranchSuffixRe.MatchString(suffix) {
		return fmt.Errorf("patch_and_mr invalid branch %q; must match %s* non-main feature branch", branch, cleanPrefix)
	}
	return nil
}

func verifyWorktreePatchBranch(ctx context.Context, wtDir string) error {
	return verifyWorktreePatchBranchWithPrefix(ctx, wtDir, resolveDefaultPatchBranchPrefix())
}

func verifyWorktreePatchBranchWithPrefix(ctx context.Context, wtDir, prefix string) error {
	wt := strings.TrimSpace(wtDir)
	if wt == "" {
		return nil
	}
	cleanPrefix, err := sanitizePatchBranchPrefix(prefix)
	if err != nil {
		return fmt.Errorf("patch_and_mr worktree branch prefix invalid: %w", err)
	}
	pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(pctx, "git", "-C", wt, "rev-parse", "--abbrev-ref", "HEAD")
	configureProcessGroup(cmd)
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("patch_and_mr worktree branch verification failed for %q: %w", wt, err)
	}
	branch := strings.TrimSpace(string(out))
	if branch == "" || branch == "HEAD" {
		return fmt.Errorf("patch_and_mr refused detached/empty HEAD in worktree %q; must checkout %s* feature branch", wt, cleanPrefix)
	}
	return validatePatchBranchWithPrefix(branch, cleanPrefix)
}

func validateAuditRepoRoot(ctx context.Context, raw string) (string, error) {
	dir := strings.TrimSpace(raw)
	if dir == "" {
		return "", nil
	}
	if strings.ContainsRune(dir, '\x00') {
		return "", fmt.Errorf("audit_only repo_root %q contains null byte", dir)
	}
	if !filepath.IsAbs(dir) {
		return "", fmt.Errorf("audit_only repo_root %q must be an absolute path", dir)
	}
	cleaned := filepath.Clean(dir)
	info, err := os.Stat(cleaned)
	if err != nil {
		return "", fmt.Errorf("audit_only repo_root %q is not accessible: %w", cleaned, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("audit_only repo_root %q is not a directory", cleaned)
	}
	pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(pctx, "git", "-C", cleaned, "rev-parse", "--show-toplevel")
	cmd.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_TERMINAL_PROMPT=0")
	configureProcessGroup(cmd)
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("audit_only repo_root %q is not a valid git repository: %w", cleaned, err)
	}
	if strings.TrimSpace(string(out)) == "" {
		return "", fmt.Errorf("audit_only repo_root %q resolved empty git toplevel", cleaned)
	}
	return cleaned, nil
}

func hasSubstantiveJSONFindings(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("[]")) || bytes.Equal(trimmed, []byte("{}")) || bytes.Equal(trimmed, []byte(`""`)) {
		return false
	}
	return true
}

func unwrapCompletionText(raw string) (text string, isEmptyWrapper bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", true
	}
	candidate := extractJSONObject(trimmed)
	if candidate == "" || !json.Valid([]byte(candidate)) {
		return trimmed, false
	}
	var chk agyCLIWrapperCheck
	if err := json.Unmarshal([]byte(candidate), &chk); err != nil {
		return trimmed, false
	}
	content := strings.TrimSpace(firstNonEmpty(chk.Summary, chk.Result, chk.Response, chk.Text, chk.Output, chk.Verdict))
	if content != "" {
		// Unwrap nested JSON string payloads (e.g. agy wrapper around inner JSON).
		if nested := extractJSONObject(content); nested != "" && nested != candidate && json.Valid([]byte(nested)) {
			var inner agyCLIWrapperCheck
			if err := json.Unmarshal([]byte(nested), &inner); err == nil {
				if innerText := strings.TrimSpace(firstNonEmpty(inner.Summary, inner.Result, inner.Response, inner.Text, inner.Output, inner.Verdict)); innerText != "" {
					return innerText, false
				}
				if hasSubstantiveJSONFindings(inner.Findings) {
					return string(inner.Findings), false
				}
			}
		}
		return content, false
	}
	if hasSubstantiveJSONFindings(chk.Findings) {
		return string(chk.Findings), false
	}
	// JSON object had no substantive content fields — treat as empty raw wrapper
	// (e.g. {"status":"ok"}, {"model":"amazon/ergo-1.0-ultrafast","response":""}, {"conversation_id":"...","status":"SUCCESS"}).
	return "", true
}

// validateCompletionOutput is the fail-closed completion gate for audit_only,
// censor_review, and patch_and_mr outputs. It rejects empty output, raw wrappers
// with no findings, explicit repo/tool-unmounted or BLOCKED refusals, and
// hallucinated unexecuted JSON tool-call text.
func validateCompletionOutput(mode, redactedOut, summary string) error {
	rawTrimmed := strings.TrimSpace(redactedOut)
	sumTrimmed := strings.TrimSpace(summary)
	if rawTrimmed == "" && sumTrimmed == "" {
		return fmt.Errorf("%s completion rejected (fail-closed): empty output", mode)
	}

	unwrapped, isEmptyWrapper := unwrapCompletionText(rawTrimmed)
	if isEmptyWrapper && sumTrimmed == "" {
		return fmt.Errorf("%s completion rejected (fail-closed): raw wrapper contained no substantive findings", mode)
	}
	if isEmptyWrapper {
		// If summary itself is just the same empty JSON wrapper, reject.
		if sumUnwrapped, sumEmpty := unwrapCompletionText(sumTrimmed); sumEmpty || strings.TrimSpace(sumUnwrapped) == "" {
			return fmt.Errorf("%s completion rejected (fail-closed): raw wrapper contained no substantive findings", mode)
		}
	}

	// Inspect both unwrapped content and summary (and raw output) for failure signatures.
	candidates := []string{unwrapped, sumTrimmed}
	if unwrapped == "" {
		candidates = append(candidates, rawTrimmed)
	}
	for _, text := range candidates {
		t := strings.TrimSpace(text)
		if t == "" {
			continue
		}
		if hallucinatedToolCallRe.MatchString(t) {
			return fmt.Errorf("%s completion rejected (fail-closed): output contains hallucinated unexecuted JSON tool-call text", mode)
		}
		if blockedVerdictAnchorRe.MatchString(t) {
			return fmt.Errorf("%s completion rejected (fail-closed): agent reported BLOCKED status", mode)
		}
		if unavailableRepoOrToolsRe.MatchString(t) {
			return fmt.Errorf("%s completion rejected (fail-closed): agent reported repository or tools unavailable/unmounted", mode)
		}
	}
	return nil
}

func validateAgyCLIOutput(mode, redactedOut string) error {
	trimmed := strings.TrimSpace(redactedOut)
	if trimmed == "" {
		return fmt.Errorf("agy %s returned empty output", mode)
	}
	candidate := extractJSONObject(trimmed)
	if candidate != "" && json.Valid([]byte(candidate)) {
		var chk agyCLIWrapperCheck
		if err := json.Unmarshal([]byte(candidate), &chk); err == nil {
			if st := strings.ToUpper(strings.TrimSpace(chk.Status)); st != "" && st != "SUCCESS" && st != "OK" && st != "COMPLETED" {
				return fmt.Errorf("agy %s reported non-success status=%q", mode, chk.Status)
			}
			if len(chk.DeniedActions) > 0 {
				names := make([]string, 0, len(chk.DeniedActions))
				for _, d := range chk.DeniedActions {
					names = append(names, firstNonEmpty(d.DisplayName, d.Action, "unknown"))
				}
				return fmt.Errorf("agy %s blocked by denied_actions (%s)", mode, strings.Join(names, ","))
			}
			hasContent := strings.TrimSpace(firstNonEmpty(chk.Summary, chk.Result, chk.Response, chk.Text, chk.Output, chk.Verdict)) != "" || hasSubstantiveJSONFindings(chk.Findings)
			if !hasContent {
				return fmt.Errorf("agy %s returned empty response (status=%s conversation_id=%s)", mode, chk.Status, chk.ConversationID)
			}
		}
	}
	return validateCompletionOutput(mode, trimmed, "")
}

const headlessCensorToolPolicyMarker = "[HEADLESS CENSOR TOOL POLICY]"

const headlessCensorToolPolicy = "\n\n" + headlessCensorToolPolicyMarker + "\n" +
	"- Run strictly READ-ONLY in headless --mode plan: inspect the mounted repository using ONLY built-in read-only local file/search tools (read_file/view_file/grep_search/find_by_name/list_dir) alongside any inline evidence in this prompt.\n" +
	"- Do NOT invoke Bash/terminal/shell commands or mutating MCP tools (no McpTool/codegraph_*/gitlab_*/coord_* mutations). Every unapproved tool call populates denied_actions and aborts the review.\n" +
	"- Do NOT edit, create, delete, commit, push, merge, or deploy any files.\n" +
	"- Cite exact file:line evidence from the repository or prompt and return your concise verdict (PASS or FAIL + numbered severity findings)."

func wrapHeadlessCensorPrompt(prompt string) string {
	if strings.Contains(prompt, headlessCensorToolPolicyMarker) {
		return prompt
	}
	return prompt + headlessCensorToolPolicy
}

func buildHeadlessCensorArgs(prompt string, useServer bool) []string {
	return buildHeadlessCensorArgsWithTimeout(prompt, useServer, defaultPrintTimeout)
}

// buildHeadlessCensorArgsWithTimeout builds repo-bound READ-ONLY agy args for
// censor_review handoffs. Like audit_only, it uses --mode plan without --sandbox
// so built-in read-only file/search tools can inspect the repository directly
// while --mode plan prevents file modifications (never --dangerously-skip-permissions).
func buildHeadlessCensorArgsWithTimeout(prompt string, useServer bool, timeout time.Duration) []string {
	if timeout <= 0 {
		timeout = defaultPrintTimeout
	}
	args := []string{
		"-p", wrapHeadlessCensorPrompt(prompt),
		"--output-format", "json",
		"--mode", "plan",
		"--print-timeout", formatDurationCompact(timeout),
	}
	// agy 1.6.1 rejects --server with -p and warns --mode has no effect with --disable-slash-commands.
	// Only add --effort medium when a warm shared daemon is active.
	if useServer {
		args = append(args, "--effort", "medium")
	}
	return args
}

func buildHeadlessAuditArgs(prompt string, useServer bool) []string {
	return buildHeadlessAuditArgsWithTimeout(prompt, useServer, defaultPrintTimeout)
}

// buildHeadlessAuditArgsWithTimeout builds repo-bound READ-ONLY agy args for
// audit_only handoffs. Unlike censor_review (--mode plan --sandbox), audit_only
// omits --sandbox so the agent can inspect the mounted repository using built-in
// read-only file/search tools while --mode plan prevents file modifications.
func buildHeadlessAuditArgsWithTimeout(prompt string, useServer bool, timeout time.Duration) []string {
	if timeout <= 0 {
		timeout = defaultPrintTimeout
	}
	args := []string{
		"-p", prompt,
		"--output-format", "json",
		"--mode", "plan",
		"--print-timeout", formatDurationCompact(timeout),
	}
	if useServer {
		args = append(args, "--effort", "medium")
	}
	return args
}

func buildHeadlessAuditPrompt(job model.HandoffJob, payload handoffPayload, fencingToken int64, taintBadge string) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "[coord-broker handoff id=%s target=%s mode=audit_only fencing_token=%d]\n", job.ID, job.Target, fencingToken)
	if badge := strings.TrimSpace(taintBadge); badge != "" {
		fmt.Fprintf(&sb, "%s\n", badge)
	}
	if strings.TrimSpace(payload.RepoRoot) != "" {
		fmt.Fprintf(&sb, "Repository: %s\n", payload.RepoRoot)
	}
	if len(payload.Files) > 0 {
		fmt.Fprintf(&sb, "Relevant files: %s\n", strings.Join(payload.Files, ", "))
	}
	sb.WriteString("\nMandatory Repo-Bound READ-ONLY Audit policy:\n")
	sb.WriteString("1. This audit session runs with COORD_SWARM_BOT=1 and COORD_ROLE=breaker bound to the repository working directory.\n")
	sb.WriteString("2. STRICT READ-ONLY: ZERO file edits, ZERO git commits, ZERO pushes, ZERO merges, and ZERO deploys.\n")
	sb.WriteString("3. Inspect the actual repository files directly using built-in read-only file/search tools and cite exact file:line evidence. Never emit raw unexecuted JSON tool-call text.\n")
	sb.WriteString("4. If the repository or required files cannot be accessed, start your response with `BLOCKED:` and state the reason.\n")
	fmt.Fprintf(&sb, "5. Return concise, evidence-backed findings to stdout; coord-broker will report them for handoff_id=%q with fencing_token=%d.\n", job.ID, fencingToken)
	sb.WriteString("\nAudit Scope:\n")
	sb.WriteString(strings.TrimSpace(payload.Prompt))
	return sb.String()
}

func buildHeadlessPatchArgs(prompt string, useServer bool) []string {
	return buildHeadlessPatchArgsWithTimeout(prompt, useServer, defaultPatchTimeout)
}

func buildHeadlessPatchArgsWithTimeout(prompt string, _ bool, timeout time.Duration) []string {
	if timeout <= 0 {
		timeout = defaultPatchTimeout
	}
	return []string{
		"-p", prompt,
		"--output-format", "json",
		"--mode", "auto",
		"--dangerously-skip-permissions",
		"--print-timeout", formatDurationCompact(timeout),
	}
}

func buildHeadlessPatchPrompt(job model.HandoffJob, payload handoffPayload, fencingToken int64) string {
	return buildHeadlessPatchPromptWithWorktree(job, payload, fencingToken, "")
}

func buildHeadlessPatchPromptWithWorktree(job model.HandoffJob, payload handoffPayload, fencingToken int64, worktreePath string) string {
	return buildHeadlessPatchPromptWithPolicy(job, payload, fencingToken, worktreePath, defaultCompleteTool, tier0ProtectedPaths)
}

func buildHeadlessPatchPromptWithPolicy(job model.HandoffJob, payload handoffPayload, fencingToken int64, worktreePath, completeTool string, protectedPaths []string) string {
	return buildHeadlessPatchPromptWithPolicyAndBadge(job, payload, fencingToken, worktreePath, completeTool, protectedPaths, externalTaintBadge(payload.TaintLevel, payload))
}

func buildHeadlessPatchPromptWithPolicyAndBadge(job model.HandoffJob, payload handoffPayload, fencingToken int64, worktreePath, completeTool string, protectedPaths []string, taintBadge string) string {
	return buildHeadlessPatchPromptWithOptions(job, payload, fencingToken, worktreePath, completeTool, protectedPaths, taintBadge, "")
}

func buildHeadlessPatchPromptWithOptions(job model.HandoffJob, payload handoffPayload, fencingToken int64, worktreePath, completeTool string, protectedPaths []string, taintBadge, configuredBranchPrefix string) string {
	branchPrefix, err := resolvePatchBranchPrefix(payload.BranchPrefix, configuredBranchPrefix)
	if err != nil {
		branchPrefix = resolveDefaultPatchBranchPrefix()
	}
	var sb strings.Builder
	sb.WriteString(buildPatchAndMRPromptWithOptions(job, payload, fencingToken, completeTool, protectedPaths, taintBadge, branchPrefix))
	if wt := strings.TrimSpace(worktreePath); wt != "" {
		fmt.Fprintf(&sb, "\n\nIsolated worktree: %s\n", wt)
		sb.WriteString("You are running inside an isolated detached git worktree so your edits do NOT collide with interactive sessions in the main workspace. Pass this exact path as `worktree_path` to `coord_register_session` and create/checkout a new feature branch here before committing.\n")
	}
	fmt.Fprintf(&sb, "\n\nFencing token: %d\n", fencingToken)
	suggestedBranch := branchPrefix + sanitizeWorktreeSlug(job.ID)
	fmt.Fprintf(&sb, "Create and checkout a non-main feature branch under `%s*` (e.g. `git checkout -b %s`), push with non-force push ONLY (`git push -u origin %s`; NEVER push directly to `main`/`master` and NEVER use `--force`/`-f`/`--force-with-lease`), open a GitLab Merge Request via `gitlab_create_merge_request` (never merge), and mark your coord-broker session `status=\"done\"` via `coord_register_session` before returning.\n", branchPrefix, suggestedBranch, suggestedBranch)
	sb.WriteString("Return ONLY a valid JSON object containing: summary, branch, mr_url, commit_sha, evidence_kind, evidence_urls, evidence_summary, changed_files, before_text, after_text, playbook_rule, html_preview, file_ids, metrics.\n")
	sb.WriteString("Never auto-merge or auto-deploy.")
	return sb.String()
}

func extractAgyConversationID(outputs ...string) string {
	for _, out := range outputs {
		candidate := extractJSONObject(strings.TrimSpace(out))
		if candidate == "" || !json.Valid([]byte(candidate)) {
			continue
		}
		var parsed struct {
			ConversationID      string `json:"conversation_id"`
			ConversationIDCamel string `json:"conversationId"`
		}
		if err := json.Unmarshal([]byte(candidate), &parsed); err != nil {
			continue
		}
		if id := firstNonEmpty(parsed.ConversationID, parsed.ConversationIDCamel); id != "" {
			return id
		}
	}
	return ""
}

func (b *Bridge) markHeadlessSessionDone(worktreePath string, sessionIDs ...string) {
	if b == nil || b.store == nil {
		return
	}
	seen := make(map[string]struct{}, len(sessionIDs))
	for _, raw := range sessionIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		_, _ = b.store.MarkSessionDone(id)
	}
	if wt := strings.TrimSpace(worktreePath); wt != "" {
		cleanWT := filepath.Clean(wt)
		if active, err := b.store.ListActiveSessions("", false); err == nil {
			for _, sess := range active {
				if sess.WorktreePath == "" {
					continue
				}
				if filepath.Clean(sess.WorktreePath) == cleanWT {
					if _, dup := seen[sess.SessionID]; !dup {
						seen[sess.SessionID] = struct{}{}
						_, _ = b.store.MarkSessionDone(sess.SessionID)
					}
				}
			}
		}
	}
}

func sanitizeWorktreeSlug(jobID string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(jobID) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
			if b.Len() >= 12 {
				break
			}
		}
	}
	if b.Len() == 0 {
		return "job"
	}
	return b.String()
}

func prepareIsolatedHandoffWorktree(ctx context.Context, repoRoot, jobID string, runSucceeded *bool) (string, func(), bool) {
	repo := strings.TrimSpace(repoRoot)
	if repo == "" {
		return "", nil, false
	}
	info, err := os.Stat(repo)
	if err != nil || !info.IsDir() {
		return "", nil, false
	}

	probeCtx, probeCancel := context.WithTimeout(ctx, 10*time.Second)
	defer probeCancel()
	revCmd := exec.CommandContext(probeCtx, "git", "-C", repo, "rev-parse", "--verify", "HEAD")
	configureProcessGroup(revCmd)
	headBytes, err := revCmd.Output()
	if err != nil {
		return "", nil, false
	}
	baseHEAD := strings.TrimSpace(string(headBytes))

	baseDir := filepath.Join(os.TempDir(), "coord-broker-handoffs")
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return "", nil, false
	}
	wtDir := filepath.Join(baseDir, fmt.Sprintf("handoff-%s-%d", sanitizeWorktreeSlug(jobID), time.Now().UTC().UnixNano()))

	addCtx, addCancel := context.WithTimeout(ctx, 30*time.Second)
	defer addCancel()
	addCmd := exec.CommandContext(addCtx, "git", "-C", repo, "worktree", "add", "--detach", wtDir, "HEAD")
	configureProcessGroup(addCmd)
	if out, err := addCmd.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "coord-broker bridge: isolated worktree add failed for job=%s repo=%s: %v (%s)\n", jobID, repo, err, strings.TrimSpace(string(out)))
		return "", nil, false
	}

	cleanup := func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanCancel()

		succeeded := runSucceeded != nil && *runSucceeded
		if !succeeded && hasDirtyOrUnpushedWorktree(cleanCtx, wtDir, baseHEAD) {
			fmt.Fprintf(os.Stderr, "coord-broker bridge: preserving dirty/unpushed handoff worktree %s (job=%s)\n", wtDir, jobID)
			return
		}

		rmCmd := exec.CommandContext(cleanCtx, "git", "-C", repo, "worktree", "remove", "--force", wtDir)
		configureProcessGroup(rmCmd)
		if err := rmCmd.Run(); err != nil {
			_ = os.RemoveAll(wtDir)
			pruneCmd := exec.CommandContext(cleanCtx, "git", "-C", repo, "worktree", "prune")
			configureProcessGroup(pruneCmd)
			_ = pruneCmd.Run()
		}
	}
	return wtDir, cleanup, true
}

func prepareIsolatedBranchWorktree(ctx context.Context, repoRoot, jobID, branchPrefix string) (string, string, func(), bool) {
	repo := strings.TrimSpace(repoRoot)
	if repo == "" {
		return "", "", nil, false
	}
	cleanPrefix, err := sanitizePatchBranchPrefix(branchPrefix)
	if err != nil {
		return "", "", nil, false
	}
	info, err := os.Stat(repo)
	if err != nil || !info.IsDir() {
		return "", "", nil, false
	}

	probeCtx, probeCancel := context.WithTimeout(ctx, 10*time.Second)
	defer probeCancel()
	revCmd := exec.CommandContext(probeCtx, "git", "-C", repo, "rev-parse", "--verify", "HEAD")
	configureProcessGroup(revCmd)
	if _, err := revCmd.Output(); err != nil {
		return "", "", nil, false
	}

	baseDir := filepath.Join(os.TempDir(), "coord-broker-handoffs")
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return "", "", nil, false
	}
	ts := time.Now().UTC().UnixNano()
	slug := sanitizeWorktreeSlug(jobID)
	wtDir := filepath.Join(baseDir, fmt.Sprintf("handoff-ls-%s-%d", slug, ts))
	branch := fmt.Sprintf("%s%s-%d", cleanPrefix, slug, ts)

	addCtx, addCancel := context.WithTimeout(ctx, 30*time.Second)
	defer addCancel()
	addCmd := exec.CommandContext(addCtx, "git", "-C", repo, "worktree", "add", "-b", branch, wtDir, "HEAD")
	configureProcessGroup(addCmd)
	if out, err := addCmd.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "coord-broker bridge: isolated branch worktree add failed for job=%s repo=%s: %v (%s)\n", jobID, repo, err, strings.TrimSpace(string(out)))
		return "", "", nil, false
	}

	cleanup := func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanCancel()
		rmCmd := exec.CommandContext(cleanCtx, "git", "-C", repo, "worktree", "remove", "--force", wtDir)
		configureProcessGroup(rmCmd)
		if err := rmCmd.Run(); err != nil {
			_ = os.RemoveAll(wtDir)
			pruneCmd := exec.CommandContext(cleanCtx, "git", "-C", repo, "worktree", "prune")
			configureProcessGroup(pruneCmd)
			_ = pruneCmd.Run()
		}
		delCmd := exec.CommandContext(cleanCtx, "git", "-C", repo, "branch", "-D", branch)
		configureProcessGroup(delCmd)
		_ = delCmd.Run()
	}
	return wtDir, branch, cleanup, true
}

func hasDirtyOrUnpushedWorktree(ctx context.Context, wtDir, baseHEAD string) bool {
	statusCmd := exec.CommandContext(ctx, "git", "-C", wtDir, "status", "--porcelain")
	configureProcessGroup(statusCmd)
	if out, err := statusCmd.Output(); err == nil && len(strings.TrimSpace(string(out))) > 0 {
		return true
	}
	headCmd := exec.CommandContext(ctx, "git", "-C", wtDir, "rev-parse", "--verify", "HEAD")
	configureProcessGroup(headCmd)
	curBytes, err := headCmd.Output()
	if err != nil {
		return false
	}
	curHEAD := strings.TrimSpace(string(curBytes))
	if curHEAD == "" || curHEAD == baseHEAD {
		return false
	}
	// If HEAD moved away from baseHEAD, check whether any remote tracking branch contains curHEAD.
	remCmd := exec.CommandContext(ctx, "git", "-C", wtDir, "branch", "-r", "--contains", curHEAD)
	configureProcessGroup(remCmd)
	remOut, err := remCmd.Output()
	if err != nil {
		return true
	}
	return len(strings.TrimSpace(string(remOut))) == 0
}

func parseHeadlessPatchEnvelope(redactedOut string) (raw json.RawMessage, summary, mrURL, commitSHA, branch string) {
	trimmed := strings.TrimSpace(redactedOut)
	if trimmed == "" {
		return json.RawMessage(`{"output":""}`), "", "", "", ""
	}
	candidate := extractJSONObject(trimmed)
	if candidate != "" && json.Valid([]byte(candidate)) {
		var env headlessPatchOutput
		if err := json.Unmarshal([]byte(candidate), &env); err == nil {
			// Handle agy wrapper envelopes where the JSON payload sits inside result/response/text.
			if env.MRURL == "" && env.CommitSHA == "" && env.Summary == "" {
				inner := extractJSONObject(firstNonEmpty(env.Result, env.Response, env.Text))
				if inner != "" && json.Valid([]byte(inner)) {
					var nested headlessPatchOutput
					if nerr := json.Unmarshal([]byte(inner), &nested); nerr == nil {
						env = nested
						candidate = inner
					}
				}
			}
			summary = truncateSummary(firstNonEmpty(env.Summary, env.Result, env.Response, env.Text))
			return json.RawMessage(candidate), summary, strings.TrimSpace(env.MRURL), strings.TrimSpace(env.CommitSHA), strings.TrimSpace(env.Branch)
		}
	}
	wrapped, err := json.Marshal(struct {
		Output string `json:"output"`
	}{Output: trimmed})
	if err != nil {
		return json.RawMessage(`{}`), truncateSummary(trimmed), "", "", ""
	}
	return json.RawMessage(wrapped), truncateSummary(trimmed), "", "", ""
}

func extractJSONObject(s string) string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, "{") && json.Valid([]byte(trimmed)) {
		return trimmed
	}
	// Scan from the last '}' backwards so log prefixes containing '{...}' never shadow the final JSON payload.
	end := strings.LastIndexByte(trimmed, '}')
	if end < 0 {
		return ""
	}
	for i := end; i >= 0; i-- {
		if trimmed[i] != '{' {
			continue
		}
		cand := trimmed[i : end+1]
		if json.Valid([]byte(cand)) {
			return cand
		}
	}
	return ""
}

func (b *Bridge) runHeadlessPatchAndMR(ctx context.Context, job model.HandoffJob, payload handoffPayload, fencingToken int64) (json.RawMessage, string, string, string, error) {
	return b.runHeadlessPatchAndMRWithBadge(ctx, job, payload, fencingToken, externalTaintBadge(payload.TaintLevel, payload))
}

func (b *Bridge) runHeadlessPatchAndMRWithBadge(ctx context.Context, job model.HandoffJob, payload handoffPayload, fencingToken int64, taintBadge string) (json.RawMessage, string, string, string, error) {
	if !b.cfg.AllowHeadlessPatch {
		return nil, "", "", "", fmt.Errorf("bridge: headless patch_and_mr is disabled (AllowHeadlessPatch=false) for handoff %s", job.ID)
	}
	branchPrefix, err := resolvePatchBranchPrefix(payload.BranchPrefix, b.branchPrefix)
	if err != nil {
		return nil, "", "", "", fmt.Errorf("agy patch_and_mr rejected (%w)", err)
	}
	agyPath, ok := resolveExecutableAgyBin(b.cfg.AgyBin)
	if !ok {
		return nil, "", "", "", fmt.Errorf("bridge: no executable AgyBin configured for patch_and_mr handoff %s", job.ID)
	}
	if !ensureWarmAgyServer(ctx, agyPath) {
		return nil, "", "", "", fmt.Errorf("bridge: warm agy server unavailable for patch_and_mr handoff %s; refusing cold headless patch", job.ID)
	}
	var (
		workDir      string
		isolatedWT   string
		runSucceeded bool
	)
	if wtDir, cleanupWT, ok := prepareIsolatedHandoffWorktree(ctx, payload.RepoRoot, job.ID, &runSucceeded); ok {
		isolatedWT = wtDir
		workDir = wtDir
		defer cleanupWT()
	} else if dir := strings.TrimSpace(payload.RepoRoot); dir != "" {
		if info, err := os.Stat(dir); err == nil && info.IsDir() {
			workDir = dir
		}
	}

	isExternalTaint := strings.TrimSpace(taintBadge) != "" || isExternalTaintLevel(payload.TaintLevel)
	prompt := buildHeadlessPatchPromptWithOptions(job, payload, fencingToken, isolatedWT, b.completeTool, b.protectedPaths, taintBadge, branchPrefix)
	cmd := exec.CommandContext(ctx, agyPath, buildHeadlessPatchArgsWithTimeout(prompt, true, b.patchTimeout)...)
	cmd.Env = b.scrubbedEnvForPatch(os.Environ(), "maker", isExternalTaint)
	configureProcessGroup(cmd)
	if workDir != "" {
		cmd.Dir = workDir
	}

	stdout := &limitedBuffer{max: maxAgyOutputBytes}
	stderr := &limitedBuffer{max: maxAgyOutputBytes}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	defer func() {
		b.markHeadlessSessionDone(isolatedWT, extractAgyConversationID(stdout.String(), stderr.String()), job.LocalSessionID)
	}()

	if err := cmd.Run(); err != nil {
		detail := strings.TrimSpace(firstNonEmpty(stderr.String(), stdout.String(), err.Error()))
		prefix := fmt.Sprintf("agy patch_and_mr failed (%v): ", err)
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			prefix = "agy patch_and_mr timed out: "
		}
		return nil, "", "", "", fmt.Errorf("%s", truncateSummary(b.redact(prefix+detail)))
	}

	redactedOut := strings.TrimSpace(b.redact(stdout.String()))
	redactedErr := strings.TrimSpace(b.redact(stderr.String()))
	if redactedOut == "" {
		redactedOut = redactedErr
	}
	if verr := validateAgyCLIOutput("patch_and_mr", redactedOut); verr != nil {
		return nil, "", "", "", verr
	}
	raw, summary, mrURL, commitSHA, branch := parseHeadlessPatchEnvelope(redactedOut)
	if cerr := validateCompletionOutput("patch_and_mr", redactedOut, summary); cerr != nil {
		return nil, "", "", "", cerr
	}
	if branch != "" {
		if berr := validatePatchBranchWithPrefix(branch, branchPrefix); berr != nil {
			return nil, "", "", "", fmt.Errorf("agy patch_and_mr rejected (%w)", berr)
		}
	}
	if berr := verifyWorktreePatchBranchWithPrefix(ctx, isolatedWT, branchPrefix); berr != nil {
		return nil, "", "", "", fmt.Errorf("agy patch_and_mr rejected (%w)", berr)
	}
	if merr := validateMRURL(mrURL); merr != nil {
		return nil, "", "", "", fmt.Errorf("agy patch_and_mr rejected (%w): %s", merr, truncateSummary(summary))
	}
	runSucceeded = true
	return raw, summary, mrURL, commitSHA, nil
}

func (b *Bridge) runHeadlessAuditOnly(ctx context.Context, job model.HandoffJob, payload handoffPayload, fencingToken int64, taintBadge string) (json.RawMessage, string, error) {
	if strings.TrimSpace(payload.Prompt) == "" {
		return nil, "", errors.New("audit_only handoff requires non-empty prompt")
	}
	repoDir, err := validateAuditRepoRoot(ctx, payload.RepoRoot)
	if err != nil {
		return nil, "", fmt.Errorf("bridge: %w", err)
	}
	agyPath, ok := resolveExecutableAgyBin(b.cfg.AgyBin)
	if !ok {
		return nil, "", fmt.Errorf("bridge: no executable AgyBin configured for audit_only handoff %s", job.ID)
	}

	useServer := ensureWarmAgyServer(ctx, agyPath)
	prompt := buildHeadlessAuditPrompt(job, payload, fencingToken, taintBadge)
	cmd := exec.CommandContext(ctx, agyPath, buildHeadlessAuditArgsWithTimeout(prompt, useServer, b.printTimeout)...)
	cmd.Env = b.scrubbedEnvWithRole(os.Environ(), "breaker")
	configureProcessGroup(cmd)
	if repoDir != "" {
		cmd.Dir = repoDir
	}

	stdout := &limitedBuffer{max: maxAgyOutputBytes}
	stderr := &limitedBuffer{max: maxAgyOutputBytes}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	defer func() {
		b.markHeadlessSessionDone("", extractAgyConversationID(stdout.String(), stderr.String()), job.LocalSessionID)
	}()

	if err := cmd.Run(); err != nil {
		detail := strings.TrimSpace(firstNonEmpty(stderr.String(), stdout.String(), err.Error()))
		prefix := fmt.Sprintf("agy audit_only failed (%v): ", err)
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			prefix = "agy audit_only timed out: "
		}
		return nil, "", fmt.Errorf("%s", truncateSummary(b.redact(prefix+detail)))
	}

	redactedOut := strings.TrimSpace(b.redact(stdout.String()))
	if verr := validateAgyCLIOutput("audit_only", redactedOut); verr != nil {
		return nil, "", verr
	}
	summary := extractAgySummary(redactedOut)
	if cerr := validateCompletionOutput("audit_only", redactedOut, summary); cerr != nil {
		return nil, "", cerr
	}
	if json.Valid([]byte(redactedOut)) {
		return json.RawMessage(redactedOut), summary, nil
	}
	wrapped, err := json.Marshal(struct {
		Output string `json:"output"`
	}{Output: redactedOut})
	if err != nil {
		return nil, "", err
	}
	return json.RawMessage(wrapped), summary, nil
}
