package bridge

import (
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
	Summary        string               `json:"summary,omitempty"`
	Result         string               `json:"result,omitempty"`
	Response       string               `json:"response,omitempty"`
	Text           string               `json:"text,omitempty"`
	DeniedActions  []agyCLIDeniedAction `json:"denied_actions,omitempty"`
}

var validMRPathRe = regexp.MustCompile(`/(?:(?:-/)?merge_requests|pull|mr)/[1-9][0-9]*(?:/.*)?$`)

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

func validateAgyCLIOutput(mode, redactedOut string) error {
	trimmed := strings.TrimSpace(redactedOut)
	if trimmed == "" {
		return fmt.Errorf("agy %s returned empty output", mode)
	}
	candidate := extractJSONObject(trimmed)
	if candidate == "" || !json.Valid([]byte(candidate)) {
		return nil
	}
	var chk agyCLIWrapperCheck
	if err := json.Unmarshal([]byte(candidate), &chk); err != nil {
		return nil
	}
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
	hasContent := strings.TrimSpace(firstNonEmpty(chk.Summary, chk.Result, chk.Response, chk.Text)) != ""
	if chk.ConversationID != "" && !hasContent {
		return fmt.Errorf("agy %s returned empty response (status=%s conversation_id=%s)", mode, chk.Status, chk.ConversationID)
	}
	return nil
}

const headlessCensorToolPolicyMarker = "[HEADLESS CENSOR TOOL POLICY]"

const headlessCensorToolPolicy = "\n\n" + headlessCensorToolPolicyMarker + "\n" +
	"- Do NOT invoke ANY tool calls in headless --mode plan --sandbox (no McpTool/codegraph_*/gitlab_*/coord_* or any MCP tool, no Bash/terminal/shell, and no ReadFile/file-read/file-search tools such as read_file/view_file/grep_search/find_by_name/list_dir). Every unapproved tool call populates denied_actions and aborts the review.\n" +
	"- Do NOT edit, create, delete, or commit any files.\n" +
	"- Audit using ONLY the evidence already provided in this prompt and return your concise verdict (PASS or FAIL + numbered severity findings)."

func wrapHeadlessCensorPrompt(prompt string) string {
	if strings.Contains(prompt, headlessCensorToolPolicyMarker) {
		return prompt
	}
	return prompt + headlessCensorToolPolicy
}

func buildHeadlessCensorArgs(prompt string, useServer bool) []string {
	return buildHeadlessCensorArgsWithTimeout(prompt, useServer, defaultPrintTimeout)
}

func buildHeadlessCensorArgsWithTimeout(prompt string, useServer bool, timeout time.Duration) []string {
	if timeout <= 0 {
		timeout = defaultPrintTimeout
	}
	args := []string{
		"-p", wrapHeadlessCensorPrompt(prompt),
		"--output-format", "json",
		"--mode", "plan",
		"--sandbox",
		"--print-timeout", formatDurationCompact(timeout),
	}
	// agy 1.6.1 rejects --server with -p and warns --mode has no effect with --disable-slash-commands.
	// Only add --effort medium when a warm shared daemon is active.
	if useServer {
		args = append(args, "--effort", "medium")
	}
	return args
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
	var sb strings.Builder
	sb.WriteString(buildPatchAndMRPromptWithPolicy(job, payload, fencingToken, completeTool, protectedPaths))
	if wt := strings.TrimSpace(worktreePath); wt != "" {
		fmt.Fprintf(&sb, "\n\nIsolated worktree: %s\n", wt)
		sb.WriteString("You are running inside an isolated detached git worktree so your edits do NOT collide with interactive sessions in the main workspace. Pass this exact path as `worktree_path` to `coord_register_session` and create/checkout a new feature branch here before committing.\n")
	}
	fmt.Fprintf(&sb, "\n\nFencing token: %d\n", fencingToken)
	sb.WriteString("Push an explicit non-main feature branch to origin (e.g. `git push -u origin <branch>`), open a GitLab Merge Request via `gitlab_create_merge_request` (never merge), and mark your coord-broker session `status=\"done\"` via `coord_register_session` before returning.\n")
	sb.WriteString("Return ONLY a valid JSON object containing: summary, mr_url, commit_sha, evidence_kind, evidence_urls, evidence_summary, changed_files, before_text, after_text, playbook_rule, html_preview, file_ids, metrics.\n")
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

func parseHeadlessPatchEnvelope(redactedOut string) (raw json.RawMessage, summary, mrURL, commitSHA string) {
	trimmed := strings.TrimSpace(redactedOut)
	if trimmed == "" {
		return json.RawMessage(`{"output":""}`), "patch_and_mr completed", "", ""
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
			summary = truncateSummary(firstNonEmpty(env.Summary, env.Result, env.Response, env.Text, "patch_and_mr completed"))
			return json.RawMessage(candidate), summary, strings.TrimSpace(env.MRURL), strings.TrimSpace(env.CommitSHA)
		}
	}
	wrapped, err := json.Marshal(struct {
		Output string `json:"output"`
	}{Output: trimmed})
	if err != nil {
		return json.RawMessage(`{}`), truncateSummary(trimmed), "", ""
	}
	return json.RawMessage(wrapped), truncateSummary(trimmed), "", ""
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
	if !b.cfg.AllowHeadlessPatch {
		return nil, "", "", "", fmt.Errorf("bridge: headless patch_and_mr is disabled (AllowHeadlessPatch=false) for handoff %s", job.ID)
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

	prompt := buildHeadlessPatchPromptWithPolicy(job, payload, fencingToken, isolatedWT, b.completeTool, b.protectedPaths)
	cmd := exec.CommandContext(ctx, agyPath, buildHeadlessPatchArgsWithTimeout(prompt, true, b.patchTimeout)...)
	cmd.Env = b.scrubbedEnvWithRole(os.Environ(), "maker")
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
	raw, summary, mrURL, commitSHA := parseHeadlessPatchEnvelope(redactedOut)
	if merr := validateMRURL(mrURL); merr != nil {
		return nil, "", "", "", fmt.Errorf("agy patch_and_mr rejected (%w): %s", merr, truncateSummary(summary))
	}
	runSucceeded = true
	return raw, summary, mrURL, commitSHA, nil
}
