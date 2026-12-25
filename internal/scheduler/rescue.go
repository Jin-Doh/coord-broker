package scheduler

import (
	"regexp"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

// RescueInput carries all observations required for Mode B silent-stop (2a24205a) rescue evaluation.
type RescueInput struct {
	PrevRunState          string
	CurrRunState          string
	PrevUpdateTime        string
	CurrUpdateTime        string
	IsHumanWait           bool
	HasUnfinishedEvidence bool
	PendingExternal       *model.PendingExternal
	HasArmedTicket        bool
	HasIncompleteTasks    bool
	HostID                string
	LocalHostID           string
	HostActive            bool
	OutOfHookFence        bool
}

// RescueDecision reports whether all 5 AND gates passed for Mode B rescue.
type RescueDecision struct {
	ShouldRescue bool     `json:"should_rescue"`
	FailedGates  []string `json:"failed_gates,omitempty"`
	Reason       string   `json:"reason"`
}

// EvaluateRescue enforces ALL 5 AND gates required to rescue a silently stopped session (2a24205a):
//  1. Two consecutive RUN_STATE_IDLE observations with identical updateTime
//  2. !isHumanWait
//  3. Positive unfinished evidence (pending external, armed ticket, incomplete tasks, or explicit flag)
//  4. Active local host status (host matches local host and host is active)
//  5. Out-of-hook fence flag is set
func EvaluateRescue(in RescueInput) RescueDecision {
	var failed []string

	// Gate 1: 2 consecutive RUN_STATE_IDLE with identical non-empty updateTime.
	if in.PrevRunState != "RUN_STATE_IDLE" ||
		in.CurrRunState != "RUN_STATE_IDLE" ||
		strings.TrimSpace(in.PrevUpdateTime) == "" ||
		in.PrevUpdateTime != in.CurrUpdateTime {
		failed = append(failed, "two_consecutive_idle_same_update_time")
	}

	// Gate 2: Must not be waiting on human input/approval.
	if in.IsHumanWait {
		failed = append(failed, "not_human_wait")
	}

	// Gate 3: Positive unfinished evidence.
	hasEvidence := in.HasUnfinishedEvidence || in.PendingExternal != nil || in.HasArmedTicket || in.HasIncompleteTasks
	if !hasEvidence {
		failed = append(failed, "positive_unfinished_evidence")
	}

	// Gate 4: Active local host status.
	localHost := strings.TrimSpace(in.LocalHostID)
	hostID := strings.TrimSpace(in.HostID)
	if !in.HostActive || localHost == "" || hostID != localHost {
		failed = append(failed, "active_local_host")
	}

	// Gate 5: Out-of-hook fence flag.
	if !in.OutOfHookFence {
		failed = append(failed, "out_of_hook_fence")
	}

	if len(failed) > 0 {
		return RescueDecision{
			ShouldRescue: false,
			FailedGates:  failed,
			Reason:       "rescue blocked by gates: " + strings.Join(failed, ", "),
		}
	}
	return RescueDecision{
		ShouldRescue: true,
		Reason:       "all 5 silent-stop rescue gates satisfied",
	}
}

var (
	rePipelineURL     = regexp.MustCompile(`/pipelines/(\d{3,})`)
	rePipelineCreated = regexp.MustCompile(`(?i)\b(?:created|triggered|started|running|queued)\s+pipeline[\s#:=]+(\d{3,})\b`)
	rePipelineTxt     = regexp.MustCompile(`(?i)\bpipeline[\s#:=]+(\d{3,})\b`)
	reJobURL          = regexp.MustCompile(`/jobs/(\d{3,})`)
	reJobCreated      = regexp.MustCompile(`(?i)\b(?:created|triggered|started|running|queued)\s+job[\s#:=]+(\d{3,})\b`)
	reJobTxt          = regexp.MustCompile(`(?i)\bjob[\s#:=]+(\d{3,})\b`)
	reMRURL           = regexp.MustCompile(`/merge_requests/(\d+)`)
	reMRCreated       = regexp.MustCompile(`(?i)\b(?:created|opened|updated)\s+(?:mr|merge[ _]request)[\s!#:=]+(\d+)\b`)
	reMRTxt           = regexp.MustCompile(`(?i)\b(?:mr|merge[ _]request)[\s!#:=]+(\d+)\b`)
	reMRBang          = regexp.MustCompile(`(?:^|\s)!(\d+)\b`)
	reGitLabMutateCmd = regexp.MustCompile(`(?i)(?:^|[;&|]\s*)(?:glab\s+(?:mr\s+(?:create|merge|approve|reopen|update)|ci\s+(?:run|retry|trigger)|pipeline\s+(?:run|retry|trigger)))\b`)
	reDeployCmd             = regexp.MustCompile(`(?i)\b(kubectl\s+rollout|helm\s+upgrade|terraform\s+apply|podman\s+(?:pull|auto-update)|systemctl\s+(?:--user\s+)?restart)\b|(?:^|[;&|]\s*)(?:nohup\s+)?(?:\./(?:scripts/)?|scripts/|deploy/)deploy[-_a-z0-9./]*\b`)
	reKubectlRolloutStatus  = regexp.MustCompile(`(?i)\bkubectl\s+rollout\s+status\b`)
	reKubectlRolloutTrigger = regexp.MustCompile(`(?i)\bkubectl\s+rollout\s+(?:restart|undo)\b`)
	reDeployCompletedOutput = regexp.MustCompile(`(?i)(?:\bsuccessfully\s+rolled\s+out\b|\bapply\s+complete\b|\bhas\s+been\s+upgraded\b|\bstatus:\s*(?:deployed|succeeded|completed|active)\b|\bactive\s*\(running\))`)
	reDeployLastLineDone    = regexp.MustCompile(`(?i)^\s*(?:active|completed|done|finished|succeeded|restarted)\b[.\s!]*$`)
	reDeployAsyncOutput     = regexp.MustCompile(`(?i)(?:\bwaiting(?:\s+for|\.{2,})|\brollout\b[^\n]*\bwaiting\b|\bin\s+progress\b|\bqueued\b|\bpending\b|\bbackground(?:ed)?\b|\bjob\s+started\b|\bdeployment\b[^\n]*\bcreated\b|\bstatus:\s*running\b|\bupdated\s+replicas\s+are\s+available\b|\b(?:deployment|statefulset|daemonset)(?:\.[a-z0-9.-]+)?/\S+\s+(?:restarted|rolled\s+back)\b)`)
	reDeployNohupCmd        = regexp.MustCompile(`(?i)(?:^|[;&|\n]\s*)nohup\b`)
	reDeployDisownCmd       = regexp.MustCompile(`(?i)(?:^|[;&|\n]\s*)disown\b`)
	reReadOnlyCmd     = regexp.MustCompile(`(?i)^\s*(?:git\s+(?:-C\s+\S+\s+)?(?:status|grep|log|diff|show|branch|rev-parse|fetch|ls-files)|ls|ll|cat|head|tail|wc|grep|egrep|fgrep|rg|fd|jq|awk|sed|sort|uniq|cut|tr|diff|find|echo|printf|pwd|stat|file|which)\b`)
	reCoordReadOnly   = regexp.MustCompile(`(?i)^\s*(?:\S*/)?coord-broker\s+(?:status|goal\s+status|train\s+status|invariant\s+list|snapshot\s+list|mesh\s+status)\b`)
	rePythonFilterCmd = regexp.MustCompile(`(?i)^\s*(?:\S*/)?python3?(?:\.\d+)?\s+(?:-c\b|-m\s+json\.tool\b)`)
	rePythonUnsafe    = regexp.MustCompile(`(?i)\b(?:subprocess|os\.system|os\.popen|os\.exec|urllib|requests\.|http\.client|socket\.|shutil\.|glab|curl|kubectl|helm|terraform)\b`)
	reAwkUnsafe       = regexp.MustCompile(`(?i)\bsystem\s*\(`)
	reSedInPlaceFlag  = regexp.MustCompile(`(?i)(?:^|\s)(?:--in-place(?:=[^\s]*)?|-[a-z]*i[^\s]*)`)
	reMutatingCLIWord = regexp.MustCompile(`(?i)\b(?:glab|curl|wget|kubectl|helm|terraform|deploy)\b`)
)

// splitShellSegmentsQuoteAware splits cmdLine on shell control operators (&&, ||, ;, |, &, \n)
// outside of single/double quotes and reports whether unquoted command substitution, process
// substitution, backticks, or non-benign output redirections are present.
func splitShellSegmentsQuoteAware(cmdLine string) (segments []string, hasUnsafeShellOp bool) {
	// Strip benign `2>/dev/null` and `2>&1` redirections before scanning.
	cleaned := regexp.MustCompile(`\b2>\s*(?:/dev/null|&1)\b`).ReplaceAllString(cmdLine, "")
	var cur strings.Builder
	inSingle := false
	inDouble := false
	escaped := false

	flush := func() {
		if t := strings.TrimSpace(cur.String()); t != "" {
			segments = append(segments, t)
		}
		cur.Reset()
	}

	for i := 0; i < len(cleaned); i++ {
		c := cleaned[i]
		if escaped {
			cur.WriteByte(c)
			escaped = false
			continue
		}
		if inSingle {
			if c == '\'' {
				inSingle = false
			}
			cur.WriteByte(c)
			continue
		}
		if c == '\\' {
			escaped = true
			cur.WriteByte(c)
			continue
		}
		if inDouble {
			if c == '"' {
				inDouble = false
			} else if c == '`' || (c == '$' && i+1 < len(cleaned) && cleaned[i+1] == '(') {
				hasUnsafeShellOp = true
			}
			cur.WriteByte(c)
			continue
		}
		// Unquoted context.
		switch c {
		case '\'':
			inSingle = true
			cur.WriteByte(c)
		case '"':
			inDouble = true
			cur.WriteByte(c)
		case '`', '>':
			hasUnsafeShellOp = true
			cur.WriteByte(c)
		case '$', '<':
			if i+1 < len(cleaned) && cleaned[i+1] == '(' {
				hasUnsafeShellOp = true
			}
			cur.WriteByte(c)
		case '\n', ';':
			flush()
		case '|', '&':
			flush()
			if i+1 < len(cleaned) && cleaned[i+1] == c {
				i++
			}
		default:
			cur.WriteByte(c)
		}
	}
	flush()
	return segments, hasUnsafeShellOp
}

func isReadOnlySegment(seg string) bool {
	if reCoordReadOnly.MatchString(seg) {
		return true
	}
	if rePythonFilterCmd.MatchString(seg) {
		// Allow python3/python inline read-only pipe filters when no mutating/external call is present.
		return !rePythonUnsafe.MatchString(seg)
	}
	if !reReadOnlyCmd.MatchString(seg) {
		return false
	}
	lower := strings.ToLower(strings.TrimSpace(seg))
	if strings.HasPrefix(lower, "find") && strings.Contains(lower, "-exec") {
		return false
	}
	if strings.HasPrefix(lower, "awk") && reAwkUnsafe.MatchString(seg) {
		return false
	}
	if strings.HasPrefix(lower, "sed") {
		// Strip quoted script bodies before checking for -i / --in-place flags.
		unquoted := stripQuotedBodies(seg)
		if reSedInPlaceFlag.MatchString(unquoted) {
			return false
		}
	}
	return true
}

func stripQuotedBodies(s string) string {
	var b strings.Builder
	inSingle := false
	inDouble := false
	escaped := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if escaped {
			escaped = false
			continue
		}
		if inSingle {
			if c == '\'' {
				inSingle = false
			}
			continue
		}
		if c == '\\' {
			escaped = true
			continue
		}
		if inDouble {
			if c == '"' {
				inDouble = false
			}
			continue
		}
		if c == '\'' {
			inSingle = true
			continue
		}
		if c == '"' {
			inDouble = true
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

func isReadOnlyShellCommand(cmdLine string) bool {
	segments, hasUnsafeShellOp := splitShellSegmentsQuoteAware(cmdLine)
	if hasUnsafeShellOp || len(segments) == 0 {
		return false
	}
	hasPython := false
	checked := 0
	for _, seg := range segments {
		if seg == "" || seg == "true" || strings.HasPrefix(seg, "#") {
			continue
		}
		checked++
		if rePythonFilterCmd.MatchString(seg) {
			hasPython = true
		}
		if !isReadOnlySegment(seg) {
			return false
		}
	}
	if checked == 0 {
		return false
	}
	// Extra safety: if a python filter is present, verify no non-python segment mentions deploy/glab/curl commands.
	if hasPython {
		for _, seg := range segments {
			if rePythonFilterCmd.MatchString(seg) {
				continue
			}
			if reMutatingCLIWord.MatchString(stripQuotedBodies(seg)) {
				return false
			}
		}
	}
	return true
}

// ExtractInferredPendingExternal passively extracts async external references from a tool command
// and its output (zero LLM tokens). Returns nil when no external operation is detected.
func ExtractInferredPendingExternal(cmdLine string, exitCode int, output string, now time.Time) *model.PendingExternal {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if isReadOnlyShellCommand(cmdLine) {
		return nil
	}
	// Only infer on successful command or explicit non-fatal launch/status check.
	if exitCode != 0 && !strings.Contains(strings.ToLower(output), "pipeline") && !strings.Contains(strings.ToLower(output), "job") {
		return nil
	}

	// (a) Infer from explicit full URLs or explicit creation output in command output ONLY
	// (never match arbitrary inline code/filter text in cmdLine).
	if m := rePipelineURL.FindStringSubmatch(output); len(m) == 2 {
		return &model.PendingExternal{Kind: "gitlab-pipeline", Ref: m[1], Note: "inferred from tool output", StartedAt: now}
	}
	if m := rePipelineCreated.FindStringSubmatch(output); len(m) == 2 {
		return &model.PendingExternal{Kind: "gitlab-pipeline", Ref: m[1], Note: "inferred from tool output", StartedAt: now}
	}
	if m := reJobURL.FindStringSubmatch(output); len(m) == 2 {
		return &model.PendingExternal{Kind: "gitlab-job", Ref: m[1], Note: "inferred from tool output", StartedAt: now}
	}
	if m := reJobCreated.FindStringSubmatch(output); len(m) == 2 {
		return &model.PendingExternal{Kind: "gitlab-job", Ref: m[1], Note: "inferred from tool output", StartedAt: now}
	}
	if m := reMRURL.FindStringSubmatch(output); len(m) == 2 {
		return &model.PendingExternal{Kind: "gitlab-mr", Ref: m[1], Note: "inferred from tool output", StartedAt: now}
	}
	if m := reMRCreated.FindStringSubmatch(output); len(m) == 2 {
		return &model.PendingExternal{Kind: "gitlab-mr", Ref: m[1], Note: "inferred from tool output", StartedAt: now}
	}

	// (b) Explicit mutating GitLab CLI commands (glab mr create/merge, glab ci run, etc.):
	// match structured text/!N references from their output (or explicit glab mr arg).
	if reGitLabMutateCmd.MatchString(cmdLine) {
		if m := rePipelineTxt.FindStringSubmatch(output); len(m) == 2 {
			return &model.PendingExternal{Kind: "gitlab-pipeline", Ref: m[1], Note: "inferred from glab output", StartedAt: now}
		}
		if m := reJobTxt.FindStringSubmatch(output); len(m) == 2 {
			return &model.PendingExternal{Kind: "gitlab-job", Ref: m[1], Note: "inferred from glab output", StartedAt: now}
		}
		if m := reMRTxt.FindStringSubmatch(output); len(m) == 2 {
			return &model.PendingExternal{Kind: "gitlab-mr", Ref: m[1], Note: "inferred from glab output", StartedAt: now}
		}
		if m := reMRBang.FindStringSubmatch(output); len(m) == 2 {
			return &model.PendingExternal{Kind: "gitlab-mr", Ref: m[1], Note: "inferred from glab mr output", StartedAt: now}
		}
		if m := reMRBang.FindStringSubmatch(stripQuotedBodies(cmdLine)); len(m) == 2 {
			return &model.PendingExternal{Kind: "gitlab-mr", Ref: m[1], Note: "inferred from glab mr command", StartedAt: now}
		}
	}

	if shouldInferPendingDeploy(cmdLine, output) {
		return &model.PendingExternal{Kind: "deploy", Ref: sanitizePendingRef(cmdLine), Note: "inferred deploy operation", StartedAt: now}
	}
	return nil
}

const maxPendingRefRunes = 80

// sanitizePendingRef collapses whitespace/newlines to single spaces and caps the result at 80 runes
// so multiline shell scripts never pollute pending_external.ref or Stop Guard banners.
func sanitizePendingRef(raw string) string {
	collapsed := strings.Join(strings.Fields(raw), " ")
	runes := []rune(collapsed)
	if len(runes) > maxPendingRefRunes {
		return string(runes[:maxPendingRefRunes])
	}
	return collapsed
}

type deployOutputState int

const (
	deployOutputNeutral deployOutputState = iota
	deployOutputCompleted
	deployOutputAsync
)

// classifyDeployOutput scans non-empty lines from the end backwards so trailing waiting/async
// lines in chained commands override earlier completion lines (and vice versa).
func classifyDeployOutput(output string) deployOutputState {
	trimmed := strings.TrimSpace(output)
	if trimmed == "" {
		return deployOutputNeutral
	}
	lines := strings.Split(trimmed, "\n")
	isLastNonEmpty := true
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" {
			continue
		}
		if reDeployAsyncOutput.MatchString(line) {
			return deployOutputAsync
		}
		if reDeployCompletedOutput.MatchString(line) {
			return deployOutputCompleted
		}
		if isLastNonEmpty && reDeployLastLineDone.MatchString(line) {
			return deployOutputCompleted
		}
		isLastNonEmpty = false
	}
	return deployOutputNeutral
}

func hasUnquotedBackgroundOp(unquoted string) bool {
	for i := 0; i < len(unquoted); i++ {
		if unquoted[i] != '&' {
			continue
		}
		if i > 0 {
			prev := unquoted[i-1]
			if prev == '&' || prev == '>' || prev == '<' {
				continue
			}
		}
		if i+1 < len(unquoted) {
			next := unquoted[i+1]
			if next == '&' || next == '>' {
				continue
			}
		}
		return true
	}
	return false
}

func isBackgroundedDeployCmd(cmdLine string) bool {
	unquoted := stripQuotedBodies(cmdLine)
	if reDeployNohupCmd.MatchString(unquoted) || reDeployDisownCmd.MatchString(unquoted) {
		return true
	}
	return hasUnquotedBackgroundOp(unquoted)
}

func shouldInferPendingDeploy(cmdLine, output string) bool {
	if !reDeployCmd.MatchString(cmdLine) {
		return false
	}
	state := classifyDeployOutput(output)
	if state == deployOutputAsync {
		return true
	}
	if isBackgroundedDeployCmd(cmdLine) {
		return true
	}
	if state == deployOutputCompleted {
		return false
	}
	if reKubectlRolloutTrigger.MatchString(cmdLine) {
		return true
	}
	if reKubectlRolloutStatus.MatchString(cmdLine) && strings.TrimSpace(output) != "" {
		return true
	}
	return false
}
