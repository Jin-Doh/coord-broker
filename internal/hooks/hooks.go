package hooks

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/hypervisor"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	emptyResponseJSON      = "{}"
	debounceFileName       = ".coord_hook_state.json"
	maxHookInputBytes      = 4 * 1024 * 1024
	maxTranscriptTailBytes = 64 * 1024
	gitResolveTimeout      = time.Second
)

// ToolCallInput represents the tool invocation metadata passed to PreToolUse hooks.
type ToolCallInput struct {
	ID   string          `json:"id"`
	Name string          `json:"name"`
	Args json.RawMessage `json:"args"`
}

// HookInput mirrors the camelCase protojson input emitted by Antigravity hooks.
type HookInput struct {
	ConversationID        string        `json:"conversationId"`
	WorkspacePaths        []string      `json:"workspacePaths"`
	TranscriptPath        string        `json:"transcriptPath"`
	ArtifactDirectoryPath string        `json:"artifactDirectoryPath"`
	ModelName             string        `json:"modelName"`
	LastUserInput         string        `json:"lastUserInput"`
	HookEventName         string        `json:"hookEventName"`
	Cwd                   string        `json:"cwd"`
	InvocationNum         int           `json:"invocationNum"`
	InitialNumSteps       int           `json:"initialNumSteps"`
	ExecutionNum          int           `json:"executionNum"`
	TerminationReason     string        `json:"terminationReason"`
	Error                 string        `json:"error"`
	FullyIdle             bool          `json:"fullyIdle"`
	ContinuationActive    bool          `json:"continuationActive"`
	ToolCall              ToolCallInput `json:"toolCall"`
}

type systemMessageInner struct {
	SystemMessage string `json:"systemMessage"`
}

type injectStep struct {
	SystemMessage systemMessageInner `json:"systemMessage"`
}

type preInvocationOutput struct {
	InjectSteps         []injectStep `json:"injectSteps"`
	TerminationBehavior string       `json:"terminationBehavior"`
}

type decisionOutput struct {
	Decision string `json:"decision"`
	Reason   string `json:"reason,omitempty"`
}

type hookDebounceState struct {
	Hashes map[string]string `json:"hashes"`
}

type scheduleArgs struct {
	DurationSeconds float64 `json:"DurationSeconds"`
	CronExpression  string  `json:"CronExpression"`
	Prompt          string  `json:"Prompt"`
	TimerCondition  string  `json:"TimerCondition"`
}

type transcriptEntry struct {
	Type    string          `json:"type"`
	Content json.RawMessage `json:"content"`
	Text    string          `json:"text"`
}

type transcriptBlock struct {
	Text string `json:"text"`
}

var (
	userTimerRe = regexp.MustCompile(`(?i)(분\s*뒤|초\s*뒤|시간\s*뒤|알려줘|리마인드|remind\s+me|timer\s+for)`)

	// Require explicit CI/deploy/MR/job/session/resource-lock keywords; avoid matching bare numbers or generic words ("verify", "lock").
	systemWaitPromptRe = regexp.MustCompile(`(?i)(\b(pipeline|gitlab|build-and-sign|promote-stable|deploy|rollout|healthz|session|ci|merge)\b|verify[- ](stage|job)|verify\s+(ci|mr|deploy|pipeline|build)|(resource|deploy|merge|migration)\s+lock|lock\s+release|mr\s*!?\d+|job\s+\d+|형제|세션|배포|파이프라인|빌드)`)

	falseWaitSubjectRe = regexp.MustCompile(`(?i)(파이프라인|\bci\b|배포|빌드|테스트|알림|타이머|형제\s*세션|워커|task-|롤아웃|검증|완료|잡|\bmr\b|이미지|승격|promote|파이프|워크플로|pipeline|deploy|build|job|流水线|部署|构建|测试|パイプライン|デプロイ|ビルド|テスト)`)
	falseWaitVerbRe    = regexp.MustCompile(`(?i)(기다리겠|대기하겠|기다립니다|대기합니다|대기\s*중|기다리는\s*중|후\s*확인하겠|알림을\s*기다|재개하겠|후\s*(?:[가-힣a-zA-Z0-9_\s]{0,20})?(?:확인(?:해|하고|하겠|합니다|할\s*예정)|재개|진행|머지|배포|이어갑니다|이어가겠)|(?:통과|완료|성공)\s*(?:즉시|시|되면|후)\s*(?:[가-힣a-zA-Z0-9_\s]{0,20})?(?:머지|배포|진행|이어|재개|확인)(?:합니다|하겠|할\s*예정)|(?:실행|진행|빌드|배포)\s*중(?:입니다|이며).*(?:확인|머지|배포|이어|재개)|(?:check|verify|resume|proceed|merge|deploy)\s+(?:again\s+)?(?:in|after)\s+\d+\s*(?:s|sec|seconds?|m|min|minutes?)|will\s+(?:check|verify|resume|merge|deploy)\s+(?:once|when|after)|will\s+wait|waiting\s+for|等待|稍等|完成后|待ちます|待機|待って)`)

	humanWaitRe = regexp.MustCompile(`(?i)(승인(?:을|이|\s)*(?:기다|부탁|필요|후\s*진행)|답변(?:을|이|\s)*(?:기다|부탁)|알려주|결정해|선택해|확인\s*부탁|할까요\?|어떨까요\?|please\s+confirm|let\s+me\s+know|请确认|请问|ご確認ください|よろしいですか)`)

	fencedCodeRe  = regexp.MustCompile("(?s)```.*?```")
	inlineCodeRe  = regexp.MustCompile("`[^`\\n]+`")
	quotedSpanRe  = regexp.MustCompile(`"[^"\n]+"|'[^'\n]+'|“[^”\n]+”`)
)

// DecodeHookInput decodes a camelCase protojson hook payload from r.
func DecodeHookInput(r io.Reader) (HookInput, error) {
	if r == nil {
		return HookInput{}, nil
	}
	data, err := io.ReadAll(io.LimitReader(r, maxHookInputBytes+1))
	if err != nil {
		return HookInput{}, fmt.Errorf("read hook input: %w", err)
	}
	if len(data) > maxHookInputBytes {
		return HookInput{}, fmt.Errorf("hook input exceeds %d bytes", maxHookInputBytes)
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return HookInput{}, nil
	}
	var in HookInput
	if err := json.Unmarshal(trimmed, &in); err != nil {
		return HookInput{}, fmt.Errorf("decode hook input: %w", err)
	}
	return in, nil
}

func isChildSubagentEnv(conversationID string) bool {
	rootID := strings.TrimSpace(os.Getenv("ANTIGRAVITY_ROOT_CONVERSATION_ID"))
	cid := strings.TrimSpace(conversationID)
	return rootID != "" && cid != "" && rootID != cid
}

// HandleSessionStart registers/updates the session heartbeat on session start.
func HandleSessionStart(ctx context.Context, st *store.Store, in HookInput) ([]byte, error) {
	if isChildSubagentEnv(in.ConversationID) {
		return []byte(emptyResponseJSON), nil
	}
	if st != nil && strings.TrimSpace(in.ConversationID) != "" {
		cwd := pickCwd(in)
		var repoRoot, wtPath, branch, headSHA string
		var behindMain int
		if cwd != "" {
			gitCtx, cancel := context.WithTimeout(ctx, gitResolveTimeout)
			repoRoot, wtPath, branch, headSHA, behindMain, _ = reconcile.ResolveGitInfo(gitCtx, cwd)
			cancel()
		}
		_, _ = st.TouchHeartbeat(in.ConversationID, repoRoot, wtPath, branch, headSHA, behindMain)
	}
	return []byte(emptyResponseJSON), nil
}

// HandlePreInvocation injects a debounced coordination notice on invocation 0 (and periodic mid-turn checks)
// while refreshing session heartbeat and surfacing stalled sibling sessions.
func HandlePreInvocation(ctx context.Context, st *store.Store, in HookInput) ([]byte, error) {
	if isChildSubagentEnv(in.ConversationID) {
		return []byte(emptyResponseJSON), nil
	}
	if st == nil || strings.TrimSpace(in.ConversationID) == "" {
		return []byte(emptyResponseJSON), nil
	}
	isMidTurn := in.InvocationNum > 0
	hasUrgent := false
	if isMidTurn && in.InvocationNum%5 != 0 {
		return []byte(emptyResponseJSON), nil
	}

	if !isMidTurn {
		rctx, rcancel := context.WithTimeout(ctx, time.Second)
		reconcile.ReconcileAntigravitySessions(rctx, st, os.Getenv("ANTIGRAVITY_LS_ADDRESS"), os.Getenv("ANTIGRAVITY_CSRF_TOKEN"), 20*time.Minute)
		rcancel()
	}

	cwd := pickCwd(in)
	var repoRoot, wtPath, branch, headSHA string
	var behindMain int
	if cwd != "" {
		gitCtx, cancel := context.WithTimeout(ctx, gitResolveTimeout)
		repoRoot, wtPath, branch, headSHA, behindMain, _ = reconcile.ResolveGitInfo(gitCtx, cwd)
		cancel()
	}

	self, err := st.TouchHeartbeat(in.ConversationID, repoRoot, wtPath, branch, headSHA, behindMain)
	if err != nil {
		return []byte(emptyResponseJSON), nil
	}
	if repoRoot == "" {
		repoRoot = self.RepoRoot
	}

	var signals []string

	// (0) Un-acked Human Overseer one-line notes for this session.
	if notes, err := st.ListOverseerNotes(in.ConversationID, false); err == nil && len(notes) > 0 {
		ids := make([]string, 0, len(notes))
		for _, n := range notes {
			ids = append(ids, n.ID)
			signals = append(signals, fmt.Sprintf("[Overseer 지시] %s", n.Note))
		}
		_ = st.MarkOverseerNotesDelivered(ids)
	}

	// (a) Pending coordination threads involving this session.
	if threads, err := st.ListPendingThreadsFor(in.ConversationID); err == nil && len(threads) > 0 {
		parts := make([]string, 0, len(threads))
		for _, th := range threads {
			other := th.TargetSession
			if th.TargetSession == in.ConversationID {
				other = th.InitiatorSession
			}
			parts = append(parts, fmt.Sprintf("%s(round=%d,peer=%s)", th.ThreadID, th.CurrentRound, shortID(other)))
		}
		signals = append(signals, fmt.Sprintf("미처리 조율 스레드 %d건: %s (coord_get_thread로 확인)", len(threads), strings.Join(parts, ", ")))
	}

	// (b) Active sibling sessions and path/resource conflicts in same repoRoot (claimed + touched).
	if repoRoot != "" {
		if active, err := st.ListActiveSessions(repoRoot, false); err == nil {
			var siblings []model.SessionRecord
			for _, s := range active {
				if s.SessionID == in.ConversationID {
					continue
				}
				siblings = append(siblings, s)
			}
			if len(siblings) > 0 {
				now := time.Now().UTC()
				stalledAfter := reconcile.StalledThreshold()
				selfPaths := combinePaths(self.ClaimedPaths, self.TouchedPaths)
				var conflicts []string
				var stalledParts []string
				for _, sib := range siblings {
					if stalled, reason, _ := reconcile.EvaluateSessionStalled(sib, now, stalledAfter); stalled {
						stalledParts = append(stalledParts, fmt.Sprintf("%s(%s)", shortID(sib.SessionID), reason))
					}
					sibPaths := combinePaths(sib.ClaimedPaths, sib.TouchedPaths)
					pOverlap := findPathOverlaps(selfPaths, sibPaths)
					rOverlap := findExactOverlaps(self.ClaimedResources, sib.ClaimedResources)
					if len(pOverlap) > 0 || len(rOverlap) > 0 {
						detail := []string{}
						if len(pOverlap) > 0 {
							detail = append(detail, "paths="+strings.Join(pOverlap, ","))
						}
						if len(rOverlap) > 0 {
							detail = append(detail, "resources="+strings.Join(rOverlap, ","))
						}
						conflicts = append(conflicts, fmt.Sprintf("%s(%s)", shortID(sib.SessionID), strings.Join(detail, ";")))
					}
				}
				if len(conflicts) > 0 {
					signals = append(signals, fmt.Sprintf("형제 세션 %d개 활성 · 충돌 감지: %s (coord_coordinate_session으로 조율)", len(siblings), strings.Join(conflicts, ", ")))
				} else if !isMidTurn {
					signals = append(signals, fmt.Sprintf("동일 저장소 활성 형제 세션 %d개 (coord_list_active_sessions로 소유 범위 확인)", len(siblings)))
				}
				if !isMidTurn && len(stalledParts) > 0 {
					signals = append(signals, fmt.Sprintf("정지(stalled) 의심 형제 세션 %d개: %s", len(stalledParts), strings.Join(stalledParts, ", ")))
				}
			}
		}
	}

	// (c) Branch behind origin/main (turn-start only).
	if !isMidTurn && behindMain > 0 {
		signals = append(signals, fmt.Sprintf("현재 워크트리가 origin/main 대비 %d커밋 뒤처져 있습니다", behindMain))
	}

	if len(signals) == 0 {
		return []byte(emptyResponseJSON), nil
	}

	notice := "[coord-broker] " + strings.Join(signals, " | ")

	if !hasUrgent && strings.TrimSpace(in.ArtifactDirectoryPath) != "" {
		sum := sha256.Sum256([]byte(notice))
		hash := hex.EncodeToString(sum[:])
		if shouldSkipDebounce(in.ArtifactDirectoryPath, in.ConversationID, hash) {
			return []byte(emptyResponseJSON), nil
		}
		saveDebounceHash(in.ArtifactDirectoryPath, in.ConversationID, hash)
	}

	out := preInvocationOutput{
		InjectSteps: []injectStep{
			{
				SystemMessage: systemMessageInner{
					SystemMessage: notice,
				},
			},
		},
		TerminationBehavior: "",
	}
	return json.Marshal(out)
}

// HandlePreToolUse guards schedule tool calls against blind >60s polling timers for system waits.
func HandlePreToolUse(in HookInput) ([]byte, error) {
	return HandlePreToolUseWithStore(context.Background(), nil, in)
}

// HandlePreToolUseWithStore guards schedule (blind >60s timers), coord_* (kill switch),
// edit_file/write_file (kill switch + Option A sibling conflict block),
// and run_command (kill switch, opt-in AST hypervisor Tier 3 gate with Control Room DecisionCard loop, git commit/push conflict block).
func HandlePreToolUseWithStore(ctx context.Context, st *store.Store, in HookInput) ([]byte, error) {
	toolName := in.ToolCall.Name
	switch {
	case toolName == "" || toolName == "schedule":
		return handleSchedulePreToolUse(in)

	case strings.HasPrefix(toolName, "coord_"):
		if isReadOnlyCoordTool(toolName) {
			return marshalDecision("allow", "")
		}
		if st != nil {
			if blocked, reason := checkKillSwitchDenied(ctx, st, 2); blocked {
				return marshalDecision("deny", reason)
			}
		}
		return marshalDecision("allow", "")

	case toolName == "edit_file" || toolName == "write_file":
		if st == nil {
			return marshalDecision("allow", "")
		}
		if blocked, reason := checkKillSwitchDenied(ctx, st, 2); blocked {
			return marshalDecision("deny", reason)
		}
		targetPath := extractTargetPathArg(in.ToolCall.Args)
		if targetPath == "" {
			return marshalDecision("allow", "")
		}
		cwd := pickCwd(in)

		res, err := CheckEditGuard(ctx, st, targetPath, cwd, in.ConversationID)
		if err == nil && !res.Allowed {
			var parts []string
			for _, bc := range res.Blocked {
				branch := bc.Branch
				if branch == "" {
					branch = "?"
				}
				parts = append(parts, fmt.Sprintf("%s(branch=%s, source=%s, files=%s)", shortID(bc.OtherSessionID), branch, bc.Source, strings.Join(bc.OverlapPaths, ",")))
			}
			reason := fmt.Sprintf("[coord-broker] Editing %q blocked (Option A conflict guard): overlaps active sibling session %s. "+
				"Coordinate first with `coord_coordinate_session` and commit agreement via `coord_commit_coordination(agreed=true)`, "+
				"or wait until the sibling session finishes/releases this path.",
				res.RelPath, strings.Join(parts, "; "))
			return marshalDecision("deny", reason)
		}
		return marshalDecision("allow", "")

	case toolName == "run_command":
		if st == nil {
			return marshalDecision("allow", "")
		}
		if blocked, reason := checkKillSwitchDenied(ctx, st, 2); blocked {
			return marshalDecision("deny", reason)
		}
		cmdLine := extractCommandLineArg(in.ToolCall.Args)
		if cmdLine == "" {
			return marshalDecision("allow", "")
		}
		cwd := pickCwd(in)
		if isHypervisorEnforced(ctx, st) {
			var touched []string
			if sid := strings.TrimSpace(in.ConversationID); sid != "" {
				if sess, sErr := st.GetSession(sid); sErr == nil {
					touched = sess.TouchedPaths
				}
			}
			cls := hypervisor.ClassifyCommand(cmdLine, cwd, touched)
			if cls.RiskTier >= hypervisor.TierIrreversibleRemote {
				if consumeApprovedExecDecision(ctx, st, in.ConversationID, cls.CanonicalASTHash) {
					// Single-use L3 approval consumed from Control Room Decision Queue; proceed to sibling git guard.
				} else {
					decID := enqueueExecApprovalDecision(ctx, st, in.ConversationID, cwd, cmdLine, cls)
					decHint := ""
					if decID != "" {
						decHint = fmt.Sprintf(" Decision card queued in Control Room: %s.", decID)
					}
					reason := fmt.Sprintf("[coord-broker] Command blocked by AST Hypervisor (Tier %d, flags=%s, ast_hash=%s).%s "+
						"Approve in the Coord Broker Control Room (Decision Queue) or execute via `coord-broker exec --verdict-file <PATH> -- <argv...>`.",
						cls.RiskTier, strings.Join(cls.Flags, ","), shortID(cls.CanonicalASTHash), decHint)
					return marshalDecision("deny", reason)
				}
			}
		}

		res, checked, err := CheckCommandGuard(ctx, st, cmdLine, cwd, in.ConversationID)
		if err != nil || !checked || res.Allowed {
			return marshalDecision("allow", "")
		}
		var parts []string
		for _, bc := range res.Blocked {
			branch := bc.Branch
			if branch == "" {
				branch = "?"
			}
			parts = append(parts, fmt.Sprintf("%s(branch=%s, source=%s, files=%s)", shortID(bc.OtherSessionID), branch, bc.Source, strings.Join(bc.OverlapPaths, ",")))
		}
		reason := fmt.Sprintf("[coord-broker] `git %s` blocked: modified files overlap active sibling session %s. "+
			"Coordinate via `coord_coordinate_session` + `coord_commit_coordination(agreed=true)` or wait for the sibling session to finish.",
			res.Action, strings.Join(parts, "; "))
		return marshalDecision("deny", reason)

	default:
		return marshalDecision("allow", "")
	}
}

// HandlePostToolUse auto-records edited file paths into touched_paths.
func HandlePostToolUse(ctx context.Context, st *store.Store, in HookInput) ([]byte, error) {
	if st == nil {
		return []byte(emptyResponseJSON), nil
	}
	sessionID := strings.TrimSpace(in.ConversationID)
	if isChildSubagentEnv(sessionID) {
		sessionID = strings.TrimSpace(os.Getenv("ANTIGRAVITY_ROOT_CONVERSATION_ID"))
	}

	isErr := strings.TrimSpace(in.Error) != ""
	if !isErr && (in.ToolCall.Name == "edit_file" || in.ToolCall.Name == "write_file") && sessionID != "" {
		if targetPath := extractTargetPathArg(in.ToolCall.Args); targetPath != "" {
			gitCtx, cancel := context.WithTimeout(ctx, gitResolveTimeout)
			repoRoot, wtPath, branch, headSHA, behindMain, rp, ok := resolveTargetRepoRelPath(gitCtx, targetPath, pickCwd(in))
			cancel()
			if ok && rp != "" {
				_ = st.RecordTouchedPath(sessionID, repoRoot, wtPath, branch, headSHA, behindMain, rp)
			}
		}
	}

	return []byte(emptyResponseJSON), nil
}

func isReadOnlyCoordTool(name string) bool {
	switch name {
	case "coord_list_active_sessions", "coord_get_thread", "coord_open_board", "coord_app_snapshot":
		return true
	default:
		return false
	}
}

func isHypervisorEnforced(ctx context.Context, st *store.Store) bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv("COORD_HYPERVISOR_ENFORCE")))
	if v == "1" || v == "true" || v == "strict" {
		return true
	}
	if strings.TrimSpace(os.Getenv("COORD_SWARM_BOT")) == "1" {
		return true
	}
	if st != nil && st.DB() != nil {
		var flagVal string
		if err := st.DB().QueryRowContext(ctx, `SELECT value FROM daemon_flags WHERE key = 'hypervisor_enforce'`).Scan(&flagVal); err == nil {
			fv := strings.ToLower(strings.TrimSpace(flagVal))
			if fv == "1" || fv == "true" || fv == "strict" {
				return true
			}
		}
	}
	return false
}

func consumeApprovedExecDecision(ctx context.Context, st *store.Store, sessionID, astHash string) bool {
	if st == nil || st.DB() == nil || strings.TrimSpace(astHash) == "" {
		return false
	}
	sid := strings.TrimSpace(sessionID)
	cutoff := time.Now().UTC().Add(-10 * time.Minute).Format(time.RFC3339Nano)
	var decID string
	err := st.DB().QueryRowContext(ctx, `
		SELECT decision_id FROM decision_queue
		WHERE kind = 'L3_MUTATION_APPROVAL'
		  AND status = 'approved'
		  AND session_id = ?
		  AND diff_tree_hash = ?
		  AND resolved_at != ''
		  AND resolved_at >= ?
		ORDER BY resolved_at DESC
		LIMIT 1`, sid, astHash, cutoff).Scan(&decID)
	if err != nil || decID == "" {
		return false
	}
	res, err := st.DB().ExecContext(ctx, `
		UPDATE decision_queue SET status = 'consumed'
		WHERE decision_id = ? AND status = 'approved'`, decID)
	if err != nil {
		return false
	}
	n, err := res.RowsAffected()
	return err == nil && n == 1
}

func enqueueExecApprovalDecision(ctx context.Context, st *store.Store, sessionID, cwd, cmdLine string, cls hypervisor.Classification) string {
	if st == nil {
		return ""
	}
	sid := strings.TrimSpace(sessionID)
	if st.DB() != nil && cls.CanonicalASTHash != "" {
		var existingID string
		if err := st.DB().QueryRowContext(ctx, `
			SELECT decision_id FROM decision_queue
			WHERE kind = 'L3_MUTATION_APPROVAL'
			  AND status = 'pending'
			  AND session_id = ?
			  AND diff_tree_hash = ?
			ORDER BY created_at DESC
			LIMIT 1`, sid, cls.CanonicalASTHash).Scan(&existingID); err == nil && existingID != "" {
			return existingID
		}
	}
	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		return ""
	}
	repoUID := cwd
	if cwd != "" {
		gitCtx, cancel := context.WithTimeout(ctx, gitResolveTimeout)
		if rr, _, _, _, _, ok := reconcile.ResolveGitInfo(gitCtx, cwd); ok && rr != "" {
			repoUID = rr
		}
		cancel()
	}
	title := truncateStr(strings.TrimSpace(cmdLine), 96)
	if title == "" {
		title = "Tier 3 command approval"
	}
	ev, _ := json.Marshal(map[string]any{
		"command":   truncateStr(cmdLine, 1024),
		"cwd":       cwd,
		"flags":     cls.Flags,
		"ast_hash":  cls.CanonicalASTHash,
		"risk_tier": cls.RiskTier,
	})
	card, err := pol.CreateDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      repoUID,
		SessionID:    sid,
		DiffTreeHash: cls.CanonicalASTHash,
		Title:        "Approve Tier 3 command: " + title,
		Evidence:     ev,
	})
	if err != nil {
		return ""
	}
	return card.DecisionID
}

func checkKillSwitchDenied(ctx context.Context, st *store.Store, minBlockLevel int) (bool, string) {
	eng, err := policy.New(st, policy.Config{})
	if err != nil {
		return true, fmt.Sprintf("[coord-broker] Kill switch check failed (fail-closed): %v", err)
	}
	if err := eng.CheckAllowed(ctx, minBlockLevel); err != nil {
		return true, fmt.Sprintf("[coord-broker] Blocked by global kill switch: %v", err)
	}
	return false, ""
}

func truncateStr(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}

func extractTargetPathArg(raw json.RawMessage) string {
	if len(bytes.TrimSpace(raw)) == 0 {
		return ""
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return ""
	}
	for _, key := range []string{"Path", "path", "file_path", "TargetFile"} {
		if v, ok := m[key].(string); ok {
			if t := strings.TrimSpace(v); t != "" {
				return t
			}
		}
	}
	return ""
}

func extractCommandLineArg(raw json.RawMessage) string {
	if len(bytes.TrimSpace(raw)) == 0 {
		return ""
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return ""
	}
	for _, key := range []string{"CommandLine", "command"} {
		if v, ok := m[key].(string); ok {
			if t := strings.TrimSpace(v); t != "" {
				return t
			}
		}
	}
	return ""
}

func combinePaths(a, b []string) []string {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	out := make([]string, 0, len(a)+len(b))
	out = append(out, a...)
	out = append(out, b...)
	return out
}

func handleSchedulePreToolUse(in HookInput) ([]byte, error) {
	if len(bytes.TrimSpace(in.ToolCall.Args)) == 0 {
		return marshalDecision("allow", "")
	}

	var args scheduleArgs
	if err := json.Unmarshal(in.ToolCall.Args, &args); err != nil {
		return marshalDecision("allow", "")
	}

	cronWaitRe := strings.TrimSpace(args.CronExpression)
	if cronWaitRe != "" {
		// V8 fix: still allow standard crons, but deny short-interval polling crons for CI/deploy/lock waits.
		isShortCron := strings.HasPrefix(cronWaitRe, "* ") ||
			strings.HasPrefix(cronWaitRe, "*/1 ") ||
			strings.HasPrefix(cronWaitRe, "*/2 ") ||
			strings.HasPrefix(cronWaitRe, "*/3 ")
		if isShortCron && !userTimerRe.MatchString(in.LastUserInput) && systemWaitPromptRe.MatchString(args.Prompt) {
			return marshalDecision("deny", "[coord-broker] Avoid short-interval polling cron jobs for CI/deploy/session/lock waits. Use `coord-broker watch` or `coord_yield_until` instead.")
		}
		return marshalDecision("allow", "")
	}
	if args.DurationSeconds <= 60 {
		return marshalDecision("allow", "")
	}
	if userTimerRe.MatchString(in.LastUserInput) {
		return marshalDecision("allow", "")
	}

	cond := strings.TrimSpace(args.TimerCondition)
	if (cond == "" || strings.EqualFold(cond, "never")) && systemWaitPromptRe.MatchString(args.Prompt) {
		reason := "[coord-broker] Avoid unconditional >60s schedule timers (TimerCondition=never) for CI/deploy/session/lock waits. Run a blocking watcher instead: " +
			"`coord-broker watch gitlab-pipeline --project <ORG/REPO> --pipeline <PIPELINE_ID>`, " +
			"`coord-broker watch gitlab-job --project <ORG/REPO> --job <JOB_ID>`, " +
			"`coord-broker watch gitlab-mr --project <ORG/REPO> --iid <MR_IID> --until merged|pipeline-done`, " +
			"`coord-broker watch http --url <HEALTHZ_URL> --expect 200`, " +
			"`coord-broker watch session --id <SESSION_ID> --until done,blocked`, " +
			"`coord-broker watch resource --repo <REPO_ROOT> --name <RESOURCE>`. " +
			"If a short re-check is truly needed, use <=60s or set a valid TimerCondition (e.g. sender ID)."
		return marshalDecision("deny", reason)
	}

	return marshalDecision("allow", "")
}

// HandleStop prevents idle stops when pending external waits, active coord threads, or false-wait replies exist.
func HandleStop(st *store.Store, in HookInput) ([]byte, error) {
	if in.TerminationReason != "NO_TOOL_CALL" || in.ContinuationActive || !in.FullyIdle {
		return []byte(emptyResponseJSON), nil
	}

	var triggers []string

	// (a) Registered PendingExternal in DB.
	if st != nil && strings.TrimSpace(in.ConversationID) != "" {
		if sess, err := st.GetSession(in.ConversationID); err == nil && sess.PendingExternal != nil {
			triggers = append(triggers, fmt.Sprintf("미완료 외부 대기 등록됨(kind=%s, ref=%s)", sess.PendingExternal.Kind, sess.PendingExternal.Ref))
		}
		// (b) Active open coordination threads within lease.
		if threads, err := st.ListPendingThreadsFor(in.ConversationID); err == nil && len(threads) > 0 {
			now := time.Now().UTC()
			var activeIDs []string
			for _, th := range threads {
				if th.Status == model.ThreadOpen && (th.LeaseExpiresAt.IsZero() || th.LeaseExpiresAt.After(now)) {
					activeIDs = append(activeIDs, th.ThreadID)
				}
			}
			if len(activeIDs) > 0 {
				triggers = append(triggers, fmt.Sprintf("진행 중 조율 스레드 존재(%s)", strings.Join(activeIDs, ",")))
			}
		}
	}

	// (c) Latest planner/model response text in transcript tail (64KB).
	if strings.TrimSpace(in.TranscriptPath) != "" {
		if lastText := readLatestAssistantText(in.TranscriptPath); lastText != "" {
			if !isHumanWait(lastText) && isFalseWait(lastText) {
				triggers = append(triggers, "응답에 시스템 대기/재개 예고 문구가 감지되었습니다")
			}
		}
	}

	if len(triggers) == 0 {
		return []byte(emptyResponseJSON), nil
	}

	reason := fmt.Sprintf("[coord-broker Stop Guard] 턴을 종료하기 전에 대기 상태를 해소하세요 (%s). "+
		"외부 파이프라인/배포/세션/락은 `coord-broker watch`로 끝까지 기다리거나, "+
		"유효한 `TimerCondition`/60초 이하 `schedule`로 복귀 경로를 확보한 뒤, "+
		"완료되면 `coord_set_pending_external`로 대기 상태를 해제하세요.", strings.Join(triggers, "; "))
	return marshalDecision("continue", reason)
}

func marshalDecision(decision, reason string) ([]byte, error) {
	return json.Marshal(decisionOutput{
		Decision: decision,
		Reason:   reason,
	})
}

func pickCwd(in HookInput) string {
	if s := strings.TrimSpace(in.Cwd); s != "" {
		return s
	}
	for _, wp := range in.WorkspacePaths {
		if s := strings.TrimSpace(wp); s != "" {
			return s
		}
	}
	return ""
}

func shortID(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

func findExactOverlaps(a, b []string) []string {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(b))
	for _, item := range b {
		k := strings.TrimSpace(item)
		if k != "" {
			set[k] = struct{}{}
		}
	}
	seen := make(map[string]struct{})
	var out []string
	for _, item := range a {
		k := strings.TrimSpace(item)
		if k == "" {
			continue
		}
		if _, ok := set[k]; ok {
			if _, dup := seen[k]; !dup {
				seen[k] = struct{}{}
				out = append(out, k)
			}
		}
	}
	sort.Strings(out)
	return out
}

func findPathOverlaps(a, b []string) []string {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	seen := make(map[string]struct{})
	var out []string
	for _, pa := range a {
		na := normalizeClaimPath(pa)
		if na == "" {
			continue
		}
		for _, pb := range b {
			nb := normalizeClaimPath(pb)
			if nb == "" {
				continue
			}
			if pathsOverlap(na, nb) {
				key := na
				if len(nb) < len(na) {
					key = nb
				}
				if _, dup := seen[key]; !dup {
					seen[key] = struct{}{}
					out = append(out, key)
				}
			}
		}
	}
	sort.Strings(out)
	return out
}

func normalizeClaimPath(p string) string {
	p = strings.TrimSpace(filepath.ToSlash(p))
	p = strings.TrimPrefix(p, "./")
	p = strings.TrimSuffix(p, "/**")
	p = strings.TrimSuffix(p, "/*")
	p = strings.Trim(p, "/")
	return p
}

func pathsOverlap(a, b string) bool {
	if a == b {
		return true
	}
	return strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func shouldSkipDebounce(artifactDir, conversationID, hash string) bool {
	state, err := loadDebounceState(artifactDir)
	if err != nil {
		return false
	}
	return state.Hashes[conversationID] == hash
}

func loadDebounceState(artifactDir string) (hookDebounceState, error) {
	path := filepath.Join(artifactDir, "scratch", debounceFileName)
	data, err := os.ReadFile(path)
	if err != nil {
		return hookDebounceState{Hashes: map[string]string{}}, err
	}
	var st hookDebounceState
	if err := json.Unmarshal(data, &st); err != nil {
		return hookDebounceState{Hashes: map[string]string{}}, err
	}
	if st.Hashes == nil {
		st.Hashes = map[string]string{}
	}
	return st, nil
}

func saveDebounceHash(artifactDir, conversationID, hash string) {
	dir := filepath.Join(artifactDir, "scratch")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return
	}
	st, _ := loadDebounceState(artifactDir)
	if st.Hashes == nil {
		st.Hashes = map[string]string{}
	}
	st.Hashes[conversationID] = hash
	data, err := json.Marshal(st)
	if err != nil {
		return
	}
	tmp, err := os.CreateTemp(dir, ".coord_hook_state.*.tmp")
	if err != nil {
		return
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return
	}
	if err := os.Rename(tmpName, filepath.Join(dir, debounceFileName)); err != nil {
		_ = os.Remove(tmpName)
	}
}

func readLatestAssistantText(transcriptPath string) string {
	f, err := os.Open(transcriptPath)
	if err != nil {
		return ""
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil || info.Size() == 0 {
		return ""
	}
	offset := int64(0)
	if info.Size() > maxTranscriptTailBytes {
		offset = info.Size() - maxTranscriptTailBytes
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return ""
	}
	data, err := io.ReadAll(io.LimitReader(f, maxTranscriptTailBytes))
	if err != nil {
		return ""
	}
	lines := bytes.Split(data, []byte("\n"))
	startIdx := 0
	if offset > 0 && len(lines) > 1 {
		// First line may be truncated mid-JSON because we sought into the file.
		startIdx = 1
	}

	for i := len(lines) - 1; i >= startIdx; i-- {
		line := bytes.TrimSpace(lines[i])
		if len(line) == 0 {
			continue
		}
		var entry transcriptEntry
		if err := json.Unmarshal(line, &entry); err != nil {
			continue
		}
		if !isAssistantResponseType(entry.Type) {
			continue
		}
		text := extractEntryText(entry)
		if text == "" {
			// Ignore tool-call-only assistant entries with empty content.
			continue
		}
		return text
	}
	return ""
}

func isAssistantResponseType(t string) bool {
	u := strings.ToUpper(strings.TrimSpace(t))
	return u == "PLANNER_RESPONSE" ||
		u == "MODEL_RESPONSE" ||
		strings.HasSuffix(u, "_PLANNER_RESPONSE") ||
		strings.HasSuffix(u, "_MODEL_RESPONSE")
}

func extractEntryText(entry transcriptEntry) string {
	raw := bytes.TrimSpace(entry.Content)
	if len(raw) > 0 && !bytes.Equal(raw, []byte("null")) {
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				return trimmed
			}
		} else {
			var blocks []transcriptBlock
			if err := json.Unmarshal(raw, &blocks); err == nil {
				var parts []string
				for _, blk := range blocks {
					if t := strings.TrimSpace(blk.Text); t != "" {
						parts = append(parts, t)
					}
				}
				if len(parts) > 0 {
					return strings.Join(parts, "\n")
				}
			}
		}
	}
	return strings.TrimSpace(entry.Text)
}

func stripCodeSpans(s string) string {
	noFenced := fencedCodeRe.ReplaceAllString(s, " ")
	return inlineCodeRe.ReplaceAllString(noFenced, " ")
}

func isHumanWait(text string) bool {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return false
	}
	cleaned := stripCodeSpans(trimmed)
	if humanWaitRe.MatchString(cleaned) {
		return true
	}
	// V8 fix: a trailing '?' alone must not bypass Stop Guard if the message declares an active system wait.
	if (strings.HasSuffix(trimmed, "?") || strings.HasSuffix(trimmed, "？")) && !isFalseWait(trimmed) {
		return true
	}
	return false
}

func stripQuotedAndCode(s string) string {
	noCode := stripCodeSpans(s)
	return quotedSpanRe.ReplaceAllString(noCode, " ")
}

func isFalseWait(text string) bool {
	cleaned := stripQuotedAndCode(text)
	rawLines := strings.Split(cleaned, "\n")
	var nonEmpty []string
	for _, line := range rawLines {
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			nonEmpty = append(nonEmpty, trimmed)
		}
	}
	if len(nonEmpty) == 0 {
		return false
	}
	// Check only the last 4 non-empty lines so analytical summaries earlier in a report don't falsely trigger.
	start := 0
	if len(nonEmpty) > 4 {
		start = len(nonEmpty) - 4
	}
	for _, line := range nonEmpty[start:] {
		if falseWaitSubjectRe.MatchString(line) && falseWaitVerbRe.MatchString(line) {
			return true
		}
	}
	if len(nonEmpty) >= 2 {
		tail := nonEmpty[len(nonEmpty)-2] + " " + nonEmpty[len(nonEmpty)-1]
		if falseWaitSubjectRe.MatchString(tail) && falseWaitVerbRe.MatchString(tail) {
			return true
		}
	}
	return false
}
