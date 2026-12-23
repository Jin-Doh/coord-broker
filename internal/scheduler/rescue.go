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
	rePipelineURL = regexp.MustCompile(`/pipelines/(\d{3,})`)
	rePipelineTxt = regexp.MustCompile(`(?i)\bpipeline[\s#:=]+(\d{3,})\b`)
	reJobURL      = regexp.MustCompile(`/jobs/(\d{3,})`)
	reJobTxt      = regexp.MustCompile(`(?i)\bjob[\s#:=]+(\d{3,})\b`)
	reMRURL       = regexp.MustCompile(`/merge_requests/(\d+)`)
	reMRTxt       = regexp.MustCompile(`(?i)\b(?:mr|merge[ _]request)[\s!#:=]+(\d+)\b`)
	reMRBang      = regexp.MustCompile(`(?:^|\s)!(\d+)\b`)
	reDeployCmd   = regexp.MustCompile(`(?i)\b(kubectl\s+rollout|helm\s+upgrade|terraform\s+apply|podman\s+(?:pull|auto-update)|systemctl\s+(?:--user\s+)?restart)\b|(?:^|[;&|]\s*)(?:\./|scripts/|deploy/)deploy[-_a-z0-9./]*\b`)
	reReadOnlyCmd = regexp.MustCompile(`(?i)^\s*(?:git\s+(?:-C\s+\S+\s+)?(?:status|grep|log|diff|show|branch|rev-parse|fetch|ls-files)|ls|ll|cat|head|tail|wc|grep|egrep|fgrep|rg|find|echo|printf|pwd|stat|file|which)\b`)
)

func isReadOnlyShellCommand(cmdLine string) bool {
	// Any command substitution, process substitution, backtick, redirection, or find -exec cannot be treated as pure read-only.
	if strings.Contains(cmdLine, "$(") || strings.Contains(cmdLine, "<(") || strings.Contains(cmdLine, "`") ||
		strings.Contains(cmdLine, ">") || strings.Contains(cmdLine, "-exec") {
		// Allow benign stderr-only redirection `2>/dev/null` by stripping it before checking `>`.
		cleaned := regexp.MustCompile(`\b2>\s*/dev/null\b`).ReplaceAllString(cmdLine, "")
		if strings.Contains(cleaned, "$(") || strings.Contains(cleaned, "<(") || strings.Contains(cleaned, "`") ||
			strings.Contains(cleaned, ">") || strings.Contains(cleaned, "-exec") {
			return false
		}
	}
	// Split on &&, ||, ;, |, &, and \n so piped/backgrounded commands are never misclassified as read-only.
	parts := regexp.MustCompile(`(?:&&|\|\||;|\||&|\n)`).Split(cmdLine, -1)
	checked := 0
	for _, p := range parts {
		t := strings.TrimSpace(p)
		if t == "" || t == "true" || strings.HasPrefix(t, "#") {
			continue
		}
		checked++
		if !reReadOnlyCmd.MatchString(t) {
			return false
		}
	}
	return checked > 0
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
	combined := cmdLine + "\n" + output
	// Only infer on successful command or explicit non-fatal launch/status check.
	if exitCode != 0 && !strings.Contains(strings.ToLower(output), "pipeline") && !strings.Contains(strings.ToLower(output), "job") {
		return nil
	}

	if m := rePipelineURL.FindStringSubmatch(combined); len(m) == 2 {
		return &model.PendingExternal{Kind: "gitlab-pipeline", Ref: m[1], Note: "inferred from tool output", StartedAt: now}
	}
	if m := rePipelineTxt.FindStringSubmatch(combined); len(m) == 2 {
		return &model.PendingExternal{Kind: "gitlab-pipeline", Ref: m[1], Note: "inferred from tool output", StartedAt: now}
	}
	if m := reJobURL.FindStringSubmatch(combined); len(m) == 2 {
		return &model.PendingExternal{Kind: "gitlab-job", Ref: m[1], Note: "inferred from tool output", StartedAt: now}
	}
	if m := reJobTxt.FindStringSubmatch(combined); len(m) == 2 {
		return &model.PendingExternal{Kind: "gitlab-job", Ref: m[1], Note: "inferred from tool output", StartedAt: now}
	}
	if m := reMRURL.FindStringSubmatch(combined); len(m) == 2 {
		return &model.PendingExternal{Kind: "gitlab-mr", Ref: m[1], Note: "inferred from tool output", StartedAt: now}
	}
	if m := reMRTxt.FindStringSubmatch(combined); len(m) == 2 {
		return &model.PendingExternal{Kind: "gitlab-mr", Ref: m[1], Note: "inferred from tool output", StartedAt: now}
	}
	if strings.Contains(strings.ToLower(cmdLine), "glab mr") || strings.Contains(strings.ToLower(cmdLine), "mr ") {
		if m := reMRBang.FindStringSubmatch(combined); len(m) == 2 {
			return &model.PendingExternal{Kind: "gitlab-mr", Ref: m[1], Note: "inferred from mr command", StartedAt: now}
		}
	}
	if reDeployCmd.MatchString(cmdLine) {
		return &model.PendingExternal{Kind: "deploy", Ref: strings.TrimSpace(cmdLine), Note: "inferred deploy operation", StartedAt: now}
	}
	return nil
}
