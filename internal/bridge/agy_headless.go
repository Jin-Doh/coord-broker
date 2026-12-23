package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

const (
	agyServerProbeTimeout = 5 * time.Second
	agyServerStartTimeout = 15 * time.Second
)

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
	args := []string{
		"-p", wrapHeadlessCensorPrompt(prompt),
		"--output-format", "json",
		"--mode", "plan",
		"--sandbox",
		"--print-timeout", agyPrintTimeout,
	}
	// agy 1.6.1 rejects --server with -p and warns --mode has no effect with --disable-slash-commands.
	// Only add --effort medium when a warm shared daemon is active.
	if useServer {
		args = append(args, "--effort", "medium")
	}
	return args
}

func buildHeadlessPatchArgs(prompt string, _ bool) []string {
	return []string{
		"-p", prompt,
		"--output-format", "json",
		"--mode", "auto",
		"--dangerously-skip-permissions",
		"--print-timeout", agyPatchPrintTimeout,
	}
}

func buildHeadlessPatchPrompt(job model.HandoffJob, payload handoffPayload, fencingToken int64) string {
	var sb strings.Builder
	sb.WriteString(buildPatchAndMRPrompt(job, payload))
	fmt.Fprintf(&sb, "\n\nFencing token: %d\n", fencingToken)
	sb.WriteString("Push an explicit non-main feature branch to origin (e.g. `git push -u origin <branch>`), open a GitLab Merge Request via `gitlab_create_merge_request` (never merge), and mark your coord-broker session `status=\"done\"` via `coord_register_session` before returning.\n")
	sb.WriteString("Return ONLY a valid JSON object containing: summary, mr_url, commit_sha, evidence_kind, evidence_urls, evidence_summary, changed_files, before_text, after_text, playbook_rule, html_preview, file_ids, metrics.\n")
	sb.WriteString("Never auto-merge or auto-deploy.")
	return sb.String()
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
	prompt := buildHeadlessPatchPrompt(job, payload, fencingToken)
	cmd := exec.CommandContext(ctx, agyPath, buildHeadlessPatchArgs(prompt, true)...)
	cmd.Env = scrubbedEnvWithRole(os.Environ(), "maker")
	cmd.WaitDelay = 2 * time.Second
	if dir := strings.TrimSpace(payload.RepoRoot); dir != "" {
		if info, err := os.Stat(dir); err == nil && info.IsDir() {
			cmd.Dir = dir
		}
	}

	stdout := &limitedBuffer{max: maxAgyOutputBytes}
	stderr := &limitedBuffer{max: maxAgyOutputBytes}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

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
	return raw, summary, mrURL, commitSHA, nil
}
