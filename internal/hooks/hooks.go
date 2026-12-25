package hooks

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/agclient"
	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/daemon"
	"github.com/Jin-Doh/coord-broker/internal/hypervisor"
	"github.com/Jin-Doh/coord-broker/internal/invariant"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/mvcc"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/scheduler"
	"github.com/Jin-Doh/coord-broker/internal/store"
	"github.com/Jin-Doh/coord-broker/internal/traceknot"
	"github.com/Jin-Doh/coord-broker/internal/wakeup"
)

const (
	emptyResponseJSON           = "{}"
	debounceFileName            = ".coord_hook_state.json"
	maxHookInputBytes           = 4 * 1024 * 1024
	maxTranscriptTailBytes      = 64 * 1024
	gitResolveTimeout           = time.Second
	subagentLookupTimeout       = 300 * time.Millisecond
	maxSubagentParentHops       = 6
	maxStalledWarningIdleSecond = 2 * 3600 // 2 hours: suppress ancient dead-session warning spam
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
	falseWaitVerbRe    = regexp.MustCompile(`(?i)(기다리겠|대기하겠|기다립니다|대기합니다|대기\s*중|기다리는\s*중|후\s*확인하겠|알림을\s*기다|재개하겠|후\s*(?:[가-힣a-zA-Z0-9_\s]{0,20})?(?:확인(?:해|하고|하겠|합니다|할\s*예정)|재개|진행|머지|배포|이어갑니다|이어가겠)|(?:통과|완료|성공)\s*(?:즉시|시|되면|후)\s*(?:[가-힣a-zA-Z0-9_\s]{0,20})?(?:머지|배포|진행|이어|재개|확인)(?:합니다|하겠|할\s*예정)|(?:실행|진행|빌드|배포)\s*중(?:입니다|이며).*(?:확인|머지|배포|이어|재개)|\b(?:check|verify|resume|proceed|merge|deploy)\s+(?:[a-zA-Z0-9_\s#-]{0,30}\s+)?(?:again\s+)?(?:in|after)\s+\d+\s*(?:s|sec|seconds?|m|min|minutes?)|will\s+(?:check|verify|resume|merge|deploy)\s+(?:once|when|after)|will\s+wait|waiting\s+for|等待|稍等|完成后|待ちます|待機|待って)`)

	// Explicit user-decision / confirmation phrases that permit stopping even when paired with wait context.
	humanDecisionRe = regexp.MustCompile(`(?i)(승인(?:을|이|\s)*(?:기다|부탁|필요|후(?:\s*진행)?)|답변(?:을|이|\s)*(?:기다|부탁)|말씀해\s*주시면|지시를?\s*주시면|진행\s*시점|결정해|선택해|확인\s*부탁|별도\s*확인|확인\s*받고|확인\s*후\s*(?:진행|푸시|배포|머지)|컨펌|허락|할까요\?|어떨까요\?|please\s+confirm|awaiting\s+your|after\s+your\s+confirmation|before\s+pushing|once\s+you\s+confirm|awaiting\s+confirmation|请确认|请问|ご確認ください|よろしいですか)`)

	// Broad user-handoff and polite offer phrases. Soft closings do NOT bypass Stop Guard if the response
	// also declares an active wait on CI/deploy/build/pipeline without an explicit user decision.
	humanWaitRe = regexp.MustCompile(`(?i)(승인(?:을|이|\s)*(?:기다|부탁|필요|후(?:\s*진행)?)|답변(?:을|이|\s)*(?:기다|부탁)|알려\s*주세|알려\s*주|말씀해\s*주시면|말씀해\s*주세|필요하시면|원하시면|원하실\s*때|검토\s*후\s*말씀|피드백\s*(?:주세|부탁)|의견(?:을)?\s*(?:주세|알려)|조율하고\s*싶으신|지시를?\s*주시면|진행\s*시점|결정해|선택해|확인\s*부탁|별도\s*확인|확인\s*받고|확인\s*후\s*(?:진행|푸시|배포|머지)|컨펌|허락|할까요\?|어떨까요\?|please\s+confirm|let\s+me\s+know\s+if|let\s+me\s+know|if\s+you(?:'d|\s+would)\s+like|feel\s+free\s+to|awaiting\s+your|after\s+your\s+confirmation|before\s+pushing|once\s+you\s+confirm|awaiting\s+confirmation|请确认|请问|ご確認ください|よろしいですか)`)

	// Active system wait cues that soft polite closings must never bypass.
	activeSystemWaitSubjectRe = regexp.MustCompile(`(?i)(파이프라인|\bci\b|배포|빌드|테스트|알림|타이머|형제\s*세션|워커|task-|롤아웃|잡|\bmr\b|이미지|승격|promote|파이프|워크플로|pipeline|deploy|build|rollout|workflow|job|test|worker|timer|流水线|部署|构建|测试|パイプライン|デプロイ|ビルド|テスト)`)
	activeSystemWaitVerbRe    = regexp.MustCompile(`(?i)(기다리겠|대기하겠|기다립니다|대기합니다|대기\s*중|기다리는\s*중|후\s*확인하겠|알림을\s*기다|재개하겠|(?:통과|완료|성공)\s*(?:즉시|시|되면|후)\s*(?:[가-힣a-zA-Z0-9_\s]{0,20})?(?:머지|배포|진행|이어|재개|확인)(?:합니다|하겠|할\s*예정)|(?:실행|진행|빌드|배포)\s*중(?:입니다|이며)|\b(?:check|verify|resume|proceed|merge|deploy)\s+(?:[a-zA-Z0-9_\s#-]{0,30}\s+)?(?:again\s+)?(?:in|after)\s+\d+\s*(?:s|sec|seconds?|m|min|minutes?)|will\s+(?:check|verify|resume|merge|deploy)\s+(?:once|when|after)|will\s+wait|waiting\s+for|等待|稍等|完成后|待ちます|待機|待って)`)

	passiveNoteRe            = regexp.MustCompile(`(?i)^\s*(?:[-*]\s*)?(?:\*\*)?(?:메모|참고|노트|note|memo)(?:\*\*)?\s*:`)
	uiFlowDescRe             = regexp.MustCompile(`(?:→|->|^\s*\d+\.\s+\*\*)`)
	agentWaitCommitmentRe    = regexp.MustCompile(`(?i)(기다리겠|대기하겠|기다립니다|대기합니다|대기\s*중|기다리는\s*중|알림을\s*기다|하겠|합니다|할\s*예정|이어갑니다|이어가겠|\bwill\s+(?:check|verify|resume|proceed|merge|deploy|wait)\b|\bwaiting\s+for\b|\b(?:in|after)\s+\d+\s*(?:s|sec|seconds?|m|min|minutes?)\b|等待|稍等|完成后|待ちます|待機|待って)`)
	completionClaimRe        = regexp.MustCompile(`(?i)(?:작업(?:을|이)?\s*(?:완료|마쳤|끝났)|모두\s*(?:완료|반영|수정)|구현\s*(?:완료|마쳤)|구현해\s*두었|수정\s*적용|수정해\s*두었|반영해\s*두었|적용해\s*두었|검증\s*완료|머지\s*준비\s*완료|라이브\s*증명\s*완료|완료되었습니다|반영했습니다|끝났습니다|\bQA\s*PASS\b|\ball\s+done\b|\bfinished\b|\bready\s+to\s+merge\b|\bready\s+for\s+(?:your\s+)?review\b|\btests\s+(?:are\s+green|passed)\b|\bupdated\s+the\s+code\b|\bcompleted\s+(?:all|the)\b|\bdone!)`)
	zeroCountDisguiseRe      = regexp.MustCompile(`(?i)(?:\b(?:fail|failed|blocked|incomplete|blocker|blockers|error|errors)\s*(?:[:=]\s*0|\(\s*0\s*\))|\b(?:0|zero)\s*(?:fail|failed|blocked|incomplete|blockers?|failures?|errors?|건)\b|\bno\s+(?:blockers?|failures?|errors?)\b|(?:차단|블로커|실패|미완료)\s*(?:없음|0건?))`)
	honestBlockerRe          = regexp.MustCompile(`(?i)(\bBLOCKED\b|\bFAIL\b|\bINCOMPLETE\b|차단되|차단\s*원인|실패했|실패\s*원인|미완료|진행할\s*수\s*없|수동\s*개입|블로커|blocker)`)
	awaitingApprovalReportRe = regexp.MustCompile(`(?i)(?:\bAWAITING_APPROVAL\b|\bawaiting\s+(?:operator\s+)?approval\b|승인\s*대기|오퍼레이터\s*승인|等待审批|承認待ち)`)
	volatileDebounceRe       = regexp.MustCompile(`(?:for\s+\d+m\b|\b\d+커밋|\b\d+개)`)

	fencedCodeRe = regexp.MustCompile("(?s)```.*?```")
	inlineCodeRe = regexp.MustCompile("`[^`\\n]+`")
	quotedSpanRe = regexp.MustCompile(`"[^"\n]+"|'[^'\n]+'|“[^”\n]+”`)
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
	if rootID == "" || cid == "" || rootID == cid {
		return false
	}
	if envConvID := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID")); envConvID != "" {
		// Only classify as child subagent if the hook payload's conversationId actually matches
		// the enclosing Antigravity conversation AND that conversation differs from root.
		return cid == envConvID && envConvID != rootID
	}
	return true
}

// resolveRootSession resolves conversationID to its root Antigravity conversation ID using:
// 1. ANTIGRAVITY_ROOT_CONVERSATION_ID env fast-path
// 2. Cached sessions.parent_conversation_id in SQLite
// 3. Fast 300ms agclient GetConversation lookup when ANTIGRAVITY_LS_ADDRESS is set (caching via SetSessionParent)
// walking up parent links to the root conversation.
// It also returns the already-fetched root SessionRecord (and whether SQLite was queried for rootID)
// so hook handlers can avoid redundant st.GetSession calls on the hot path.
func resolveRootSession(ctx context.Context, st *store.Store, conversationID string) (rootID string, rootSess *model.SessionRecord, lookedUp bool) {
	cid := strings.TrimSpace(conversationID)
	if cid == "" {
		return "", nil, false
	}
	if isChildSubagentEnv(cid) {
		if root := strings.TrimSpace(os.Getenv("ANTIGRAVITY_ROOT_CONVERSATION_ID")); root != "" {
			return root, nil, false
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}

	lsAddr := strings.TrimSpace(os.Getenv("ANTIGRAVITY_LS_ADDRESS"))
	csrf := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CSRF_TOKEN"))
	var client *agclient.Client
	if lsAddr != "" && csrf != "" {
		reg := agclient.NewLSEndpointRegistry(agclient.Endpoint{
			Address:   lsAddr,
			CSRFToken: csrf,
		}, nil)
		client = agclient.NewClient(reg, &http.Client{Timeout: subagentLookupTimeout})
	}

	cur := cid
	visited := map[string]bool{cur: true}
	var curSess *model.SessionRecord
	curLookedUp := false
	for hop := 0; hop < maxSubagentParentHops; hop++ {
		parent := ""
		curSess = nil
		curLookedUp = false
		if st != nil {
			curLookedUp = true
			if sess, err := st.GetSession(cur); err == nil {
				s := sess
				curSess = &s
				parent = strings.TrimSpace(sess.ParentConversationID)
			}
		}
		if parent == "" && client != nil {
			lctx, cancel := context.WithTimeout(ctx, subagentLookupTimeout)
			conv, err := client.GetConversation(lctx, cur)
			cancel()
			if err == nil {
				parent = strings.TrimSpace(conv.Metadata.ParentConversationID)
				if parent != "" && st != nil {
					_ = st.SetSessionParent(cur, parent)
				}
			}
		}
		if parent == "" || visited[parent] {
			break
		}
		visited[parent] = true
		cur = parent
		curSess = nil
		curLookedUp = false
	}
	return cur, curSess, curLookedUp
}

func resolveRootSessionID(ctx context.Context, st *store.Store, conversationID string) string {
	rootID, _, _ := resolveRootSession(ctx, st, conversationID)
	return rootID
}

func isChildSubagent(ctx context.Context, st *store.Store, conversationID string) bool {
	cid := strings.TrimSpace(conversationID)
	if cid == "" {
		return false
	}
	root, _, _ := resolveRootSession(ctx, st, cid)
	return root != "" && root != cid
}

// HandleSessionStart registers/updates the session heartbeat on session start.
func HandleSessionStart(ctx context.Context, st *store.Store, in HookInput) ([]byte, error) {
	if st == nil || strings.TrimSpace(in.ConversationID) == "" {
		return []byte(emptyResponseJSON), nil
	}
	if isChildSubagent(ctx, st, in.ConversationID) {
		return []byte(emptyResponseJSON), nil
	}
	cwd := pickCwd(in)
	if cwd == "" {
		return []byte(emptyResponseJSON), nil
	}
	gitCtx, cancel := context.WithTimeout(ctx, gitResolveTimeout)
	repoRoot, wtPath, branch, headSHA, behindMain, _ := reconcile.ResolveGitInfo(gitCtx, cwd)
	cancel()
	// Skip registering ghost sessions that have no git workspace.
	if repoRoot != "" {
		_, _ = st.TouchHeartbeat(in.ConversationID, repoRoot, wtPath, branch, headSHA, behindMain)
	}
	return []byte(emptyResponseJSON), nil
}

// HandlePreInvocation injects a debounced coordination notice on invocation 0 (and periodic mid-turn checks)
// while refreshing session heartbeat and surfacing stalled sibling sessions.
func HandlePreInvocation(ctx context.Context, st *store.Store, in HookInput) ([]byte, error) {
	cid := strings.TrimSpace(in.ConversationID)
	if st == nil || cid == "" || isChildSubagentEnv(cid) {
		return []byte(emptyResponseJSON), nil
	}
	isMidTurn := in.InvocationNum > 0
	hasUrgent := false
	if isMidTurn && in.InvocationNum%5 != 0 {
		urgent, uErr := daemon.HasUrgentInjection(ctx, st, in.ConversationID)
		if uErr != nil || !urgent {
			return []byte(emptyResponseJSON), nil
		}
		hasUrgent = true
	}
	rootID, rootSess, rootLookedUp := resolveRootSession(ctx, st, cid)
	if rootID != "" && rootID != cid {
		return []byte(emptyResponseJSON), nil
	}
	if rootSess != nil && rootSess.Status == model.StatusDone {
		if reopened, rErr := st.ReopenSessionIfDone(cid); rErr == nil && reopened {
			rootSess.Status = model.StatusImplementing
		}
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

	var self model.SessionRecord
	if repoRoot != "" {
		var err error
		self, err = st.TouchHeartbeat(in.ConversationID, repoRoot, wtPath, branch, headSHA, behindMain)
		if err != nil {
			return []byte(emptyResponseJSON), nil
		}
	} else if rootLookedUp {
		if rootSess != nil {
			self = *rootSess
			repoRoot = rootSess.RepoRoot
		}
	} else if existing, err := st.GetSession(in.ConversationID); err == nil {
		self = existing
		repoRoot = existing.RepoRoot
	}
	if self.SessionID != "" && self.Status == model.StatusDone {
		if reopened, rErr := st.ReopenSessionIfDone(self.SessionID); rErr == nil && reopened {
			self.Status = model.StatusImplementing
		}
	}

	var signals []string

	// (-2) Compaction-immune Traceknot Goal Contract reminder (1-line unmet obligation summary).
	// AllowCrossSession=false prevents leaking another session's locked goal onto unrelated siblings.
	if gate, gErr := traceknot.EvaluateDeliveryGateWithOptions(ctx, st, traceknot.DeliveryGateOptions{
		SessionID:         in.ConversationID,
		WorktreePath:      wtPath,
		AllowCrossSession: false,
	}); gErr == nil && gate.HasLockedGoal {
		if !gate.Allowed {
			if gate.AwaitingApproval {
				awaiting := strings.Join(gate.AwaitingApprovalIDs, ",")
				if awaiting == "" {
					awaiting = strings.Join(gate.UnmetIDs, ",")
				}
				if len(awaiting) > 120 {
					awaiting = awaiting[:120] + "..."
				}
				signals = append(signals, fmt.Sprintf("[Goal %s | AWAITING_APPROVAL (%d/%d PASS) | operator approval needed: %s]",
					gate.GoalID, gate.PassedCount, gate.MandatoryCount, awaiting))
			} else {
				unmet := strings.Join(gate.UnmetIDs, ",")
				if len(unmet) > 120 {
					unmet = unmet[:120] + "..."
				}
				if unmet == "" {
					unmet = gate.Reason
				}
				signals = append(signals, fmt.Sprintf("[Goal %s | %s | remaining: %s]", gate.GoalID, gate.QAVerdict, unmet))
			}
		}
	}

	// (-1) Unified session injections (urgent rollback/kill-switch/immunity/doom-loop notices).
	if injections, iErr := daemon.PopPendingInjections(ctx, st, in.ConversationID, true); iErr == nil && len(injections) > 0 {
		for _, inj := range injections {
			if strings.EqualFold(inj.Priority, "urgent") {
				hasUrgent = true
			}
			signals = append(signals, fmt.Sprintf("[%s/%s] %s", inj.Source, inj.Priority, inj.Body))
		}
	}

	// (-0.5) Unread invariant alerts for this session.
	if ledger, lErr := invariant.NewLedger(st); lErr == nil {
		if fw, fErr := invariant.NewFirewall(ledger); fErr == nil {
			if alerts, aErr := fw.PopUnreadAlerts(ctx, in.ConversationID); aErr == nil && len(alerts) > 0 {
				for _, al := range alerts {
					signals = append(signals, fmt.Sprintf("[invariant/%s] %s (%s %s)", al.Severity, string(al.Detail), al.InvariantID, al.FilePath))
				}
			}
		}
	}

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
				canonRoot := canonicalWT(repoRoot)
				selfPaths := combinePaths(self.ClaimedPaths, self.TouchedPaths)
				var conflicts []string
				var stalledParts []string
				for _, sib := range siblings {
					if stalled, reason, idleSeconds := reconcile.EvaluateSessionStalled(sib, now, stalledAfter); stalled {
						if idleSeconds < maxStalledWarningIdleSecond {
							stalledParts = append(stalledParts, fmt.Sprintf("%s(%s)", shortID(sib.SessionID), reason))
						}
						continue
					}
					if agreed, aErr := st.HasAgreedCoordination(in.ConversationID, sib.SessionID, canonRoot); aErr == nil && agreed {
						continue
					}
					sibPaths := combinePaths(sib.ClaimedPaths, sib.TouchedPaths)
					pOverlap := findUnwaivedPathOverlaps(st, canonRoot, in.ConversationID, sib.SessionID, selfPaths, sibPaths)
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
		// Normalize volatile counters (idle minutes, behind commit counts) so unchanged status does not spam every turn.
		debounceKey := volatileDebounceRe.ReplaceAllString(notice, "<N>")
		sum := sha256.Sum256([]byte(debounceKey))
		hash := hex.EncodeToString(sum[:])
		debState, debErr := loadDebounceState(in.ArtifactDirectoryPath)
		if debErr == nil && debState.Hashes[in.ConversationID] == hash {
			return []byte(emptyResponseJSON), nil
		}
		debState.Hashes[in.ConversationID] = hash
		saveDebounceState(in.ArtifactDirectoryPath, debState)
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

// HandlePreToolUseWithStore guards schedule (blind >60s timers), coord_* (kill switch + exec_ticket),
// edit_file/write_file (kill switch, generator guard, Option A sibling conflict block, migration hint, Stage 1 T0 invariants),
// and run_command (kill switch, AST hypervisor Tier 3 gate, git commit/push sibling conflict block).
func HandlePreToolUseWithStore(ctx context.Context, st *store.Store, in HookInput) ([]byte, error) {
	toolName := in.ToolCall.Name
	effTool := extractEffectiveToolName(toolName, in.ToolCall.Args)
	switch {
	case toolName == "" || toolName == "schedule":
		return handleSchedulePreToolUse(ctx, st, in)

	case isOperatorOnlyCoordAppTool(effTool):
		reason := fmt.Sprintf("[coord-broker] Operator-only Control Room tool %q cannot be invoked by an agent.", effTool)
		if st != nil {
			sid, sess, _ := resolveRootSession(ctx, st, in.ConversationID)
			recordHookDenial(ctx, st, sid, resolveRepoRootForDenial(ctx, pickCwd(in), sess), "PreToolUse", "operator_only_cli", effTool, reason)
		}
		return marshalDecision("deny", reason)

	case isCoordToolName(effTool):
		if isReadOnlyCoordTool(effTool) {
			return marshalDecision("allow", "")
		}
		if st != nil {
			if blocked, reason := checkKillSwitchDenied(ctx, st, 2); blocked {
				sid, sess, _ := resolveRootSession(ctx, st, in.ConversationID)
				recordHookDenial(ctx, st, sid, resolveRepoRootForDenial(ctx, pickCwd(in), sess), "PreToolUse", "kill_switch", effTool, reason)
				return marshalDecision("deny", reason)
			}
			if sid := resolveRootSessionID(ctx, st, in.ConversationID); sid != "" {
				argsHash := crypto.SHA256Hex(bytes.TrimSpace(in.ToolCall.Args))
				_, _ = daemon.IssueExecTicket(ctx, st, sid, effTool, argsHash, daemon.DefaultExecTicketTTL, time.Now().UTC())
			}
		}
		return marshalDecision("allow", "")

	case toolName == "edit_file" || toolName == "write_file":
		if st == nil {
			return marshalDecision("allow", "")
		}
		cwd := pickCwd(in)
		effSID, cachedSess, sessLookedUp := resolveRootSession(ctx, st, in.ConversationID)
		if effSID != "" {
			if !sessLookedUp {
				sessLookedUp = true
				if s, sErr := st.GetSession(effSID); sErr == nil {
					cachedSess = &s
				}
			}
			if cachedSess != nil && cachedSess.Status == model.StatusDone {
				if reopened, rErr := st.ReopenSessionIfDone(effSID); rErr == nil && reopened {
					cachedSess.Status = model.StatusImplementing
				}
			}
		}
		targetPath, cand := extractFileEditArgs(in.ToolCall.Args)
		if blocked, reason := checkKillSwitchDenied(ctx, st, 2); blocked {
			recordHookDenial(ctx, st, effSID, resolveRepoRootForDenial(ctx, cwd, cachedSess), "PreToolUse", "kill_switch", targetPath, reason)
			return marshalDecision("deny", reason)
		}
		var (
			resolvedRepoRoot string
			resolvedWTPath   string
			resolvedRelPath  string
			resolvedOK       bool
		)
		if targetPath != "" {
			gitCtx, cancel := context.WithTimeout(ctx, gitResolveTimeout)
			resolvedRepoRoot, resolvedWTPath, _, _, _, resolvedRelPath, resolvedOK = resolveTargetRepoRelPath(gitCtx, targetPath, cwd)
			cancel()
		}
		editRepoRoot := resolvedRepoRoot
		if editRepoRoot == "" && cachedSess != nil {
			editRepoRoot = strings.TrimSpace(cachedSess.RepoRoot)
		}
		if secRes := CheckFileWriteSecretsDetailed(targetPath, cand, RepoSecretGuardIgnorePaths(editRepoRoot)); secRes.Blocked {
			secTarget := secRes.File
			if secTarget == "" {
				secTarget = filepath.Base(targetPath)
			}
			if denied, reason := handleSecretCheckResult(ctx, st, effSID, editRepoRoot, "file_write", secTarget, secRes); denied {
				return marshalDecision("deny", reason)
			}
		}
		// Optional global Goal Contract requirement (opt-in via COORD_REQUIRE_GOAL=1).
		// Applies to both root sessions and their child subagents (resolved to root conversation ID).
		if isGoalRequiredGlobally() {
			if effSID != "" {
				if g, gErr := traceknot.GetActiveGoalForSession(ctx, st, effSID); gErr != nil || g == nil {
					reason := "[coord-broker Goal Gate] COORD_REQUIRE_GOAL=1 is active: lock an immutable Traceknot Goal Contract with `coord_goal_lock` before editing files."
					recordHookDenial(ctx, st, effSID, editRepoRoot, "PreToolUse", "traceknot_delivery_gate", targetPath, reason)
					return marshalDecision("deny", reason)
				}
			}
		}
		if targetPath == "" {
			return marshalDecision("allow", "")
		}
		var (
			res EditGuardResult
			err error
		)
		if resolvedOK {
			res, err = checkEditGuardResolved(ctx, st, resolvedRepoRoot, resolvedWTPath, resolvedRelPath, effSID)
		} else {
			res = EditGuardResult{Allowed: true, Note: "target outside git worktree"}
		}
		repoRoot, relPath := res.RepoRoot, res.RelPath
		inRepo := err == nil && repoRoot != "" && relPath != ""

		// Generator output direct-edit guard (configured via COORD_GENERATED_GLOBS).
		if inRepo {
			if genCfg := configuredGeneratorConfig(); len(genCfg.GeneratedGlobs) > 0 && mvcc.IsGeneratedOutput(relPath, genCfg) {
				reason := fmt.Sprintf("[coord-broker] Direct edit to generated output %q is blocked by mvcc.GeneratorGuard. Edit the source schema and regenerate instead.", relPath)
				recordHookDenial(ctx, st, effSID, repoRoot, "PreToolUse", "generator_guard", relPath, reason)
				return marshalDecision("deny", reason)
			}
		}

		if err == nil && !res.Allowed {
			var parts []string
			for _, bc := range res.Blocked {
				branch := bc.Branch
				if branch == "" {
					branch = "?"
				}
				parts = append(parts, fmt.Sprintf("%s(branch=%s, source=%s, files=%s)", shortID(bc.OtherSessionID), branch, bc.Source, strings.Join(bc.OverlapPaths, ",")))
			}
			hint := ""
			if isSQLMigrationPath(res.RelPath) {
				if nextSeq, hErr := nextMigrationSeqHint(ctx, st, res.RepoRoot); hErr == nil && nextSeq > 0 {
					hint = fmt.Sprintf(" Suggested free migration sequence from mvcc.SequenceAllocator: %05d (or call `coord_alloc_sequence`).", nextSeq)
				}
			}
			reason := fmt.Sprintf("[coord-broker] Editing %q blocked (Option A conflict guard): overlaps active sibling session %s. "+
				"Coordinate first with `coord_coordinate_session` and commit agreement via `coord_commit_coordination(agreed=true)`, "+
				"or wait until the sibling session finishes/releases this path.%s",
				res.RelPath, strings.Join(parts, "; "), hint)
			recordHookDenial(ctx, st, effSID, repoRoot, "PreToolUse", "sibling_conflict_edit", res.RelPath, reason)
			return marshalDecision("deny", reason)
		}

		// Stage 1 T0 invariant pre-tool check (150ms cap; timeout sets t0_dirty_unverified=1).
		if inRepo && cand != "" {
			if ledger, lErr := invariant.NewLedger(st); lErr == nil {
				if fw, fErr := invariant.NewFirewall(ledger); fErr == nil {
					preRes, pErr := fw.EvalPreToolUse(ctx, repoRoot, relPath, []byte(cand), 150*time.Millisecond)
					if pErr == nil {
						if preRes.TimedOut {
							markT0DirtyUnverified(ctx, st, effSID)
						}
						if preRes.Blocked {
							var vParts []string
							for _, v := range preRes.Violations {
								if v.Violated {
									vParts = append(vParts, fmt.Sprintf("%s(%s)", v.InvariantID, v.Reason))
								}
							}
							reason := fmt.Sprintf("[coord-broker] Editing %q blocked by Stage 1 T0 invariant firewall: %s", relPath, strings.Join(vParts, "; "))
							recordHookDenial(ctx, st, effSID, repoRoot, "PreToolUse", "invariant_t0", relPath, reason)
							return marshalDecision("deny", reason)
						}
					}
				}
			}
		}
		if err == nil && res.Allowed && len(res.Advisory) > 0 {
			advisorySID := effSID
			if advisorySID == "" {
				advisorySID = res.SessionID
			}
			enqueueAdvisoryConflictInjection(ctx, st, advisorySID, "edit "+res.RelPath, res.Advisory)
		}
		return marshalDecision("allow", "")

	case toolName == "run_command":
		if st == nil {
			return marshalDecision("allow", "")
		}
		cwd := pickCwd(in)
		effSID, cachedSess, sessLookedUp := resolveRootSession(ctx, st, in.ConversationID)
		getSelfSession := func() (model.SessionRecord, bool) {
			if effSID == "" {
				return model.SessionRecord{}, false
			}
			if !sessLookedUp {
				sessLookedUp = true
				if s, sErr := st.GetSession(effSID); sErr == nil {
					cachedSess = &s
				}
			}
			if cachedSess == nil {
				return model.SessionRecord{}, false
			}
			return *cachedSess, true
		}
		if blocked, reason := checkKillSwitchDenied(ctx, st, 2); blocked {
			recordHookDenial(ctx, st, effSID, resolveRepoRootForDir(ctx, cwd, getSelfSession), "PreToolUse", "kill_switch", "run_command", reason)
			return marshalDecision("deny", reason)
		}
		cmdLine := extractCommandLineArg(in.ToolCall.Args)
		if cmdLine == "" {
			return marshalDecision("allow", "")
		}
		if secRes := CheckCommandSecretsDetailed(cmdLine); secRes.Blocked {
			cmdRepoRoot := resolveRepoRootForDir(ctx, cwd, getSelfSession)
			if denied, reason := handleSecretCheckResult(ctx, st, effSID, cmdRepoRoot, "command", secRes.File, secRes); denied {
				return marshalDecision("deny", reason)
			}
		}
		if actions, ok := collectCommandGuardActionsAST(cmdLine, newShellEvalState(cwd), false, 0); ok {
			for _, act := range actions {
				if act.kind == "commit" {
					tDir := strings.TrimSpace(act.targetDir)
					if tDir == "" {
						tDir = cwd
					}
					commitRepoRoot := resolveRepoRootForDir(ctx, tDir, getSelfSession)
					includeAll := gitCommitArgsIncludeAll(act.subArgs)
					if secRes := checkGitDiffSecretsDetailedWithAll(ctx, tDir, true, includeAll, RepoSecretGuardIgnorePaths(commitRepoRoot)); secRes.Blocked {
						if denied, reason := handleSecretCheckResult(ctx, st, effSID, commitRepoRoot, "git_commit", secRes.File, secRes); denied {
							return marshalDecision("deny", reason)
						}
					}
				}
			}
		}
		if isHypervisorEnforced(ctx, st) {
			var touched []string
			if sess, ok := getSelfSession(); ok {
				touched = sess.TouchedPaths
			}
			cls := hypervisor.ClassifyCommand(cmdLine, cwd, touched)
			if cls.RiskTier >= hypervisor.TierIrreversibleRemote {
				if consumeApprovedExecDecision(ctx, st, effSID, cls.CanonicalASTHash) ||
					hasSessionPatternApproval(ctx, st, effSID, cmdLine) {
					// Approved via 1-shot CanonicalASTHash or active 45m session_pattern decision; proceed to sibling git guard.
				} else {
					decID := enqueueExecApprovalDecision(ctx, st, effSID, cwd, cmdLine, cls)
					decHint := ""
					if decID != "" {
						decHint = fmt.Sprintf(" Decision card queued in Control Room: %s.", decID)
					}
					reason := fmt.Sprintf("[coord-broker] Command blocked by AST Hypervisor (Tier %d, flags=%s, ast_hash=%s).%s "+
						"Approve in the Coord Broker Control Room (Decision Queue) or execute via `coord-broker exec --verdict-file <PATH> -- <argv...>`.",
						cls.RiskTier, strings.Join(cls.Flags, ","), shortID(cls.CanonicalASTHash), decHint)
					hypTarget := policy.ExtractCommandPattern(cmdLine)
					if hypTarget == "" {
						redactedCmd := string(policy.RedactForEgress([]byte(strings.TrimSpace(cmdLine))))
						hypTarget = truncateStr(redactedCmd, 120)
					}
					recordHookDenial(ctx, st, effSID, resolveRepoRootForDir(ctx, cwd, getSelfSession), "PreToolUse", "hypervisor_l3", hypTarget, reason)
					return marshalDecision("deny", reason)
				}
			}
		}

		// AST-based inspection for operator-only goal/wakeup/serve-mcp/DB CLI bypasses and remote delivery commands.
		gateMatch := InspectCommandGateForSession(cmdLine, cwd, in.ConversationID, effSID)
		if gateMatch.IsOperatorOnlyCLI {
			reason := fmt.Sprintf("[coord-broker] `%s` is an operator-only command and cannot be executed by an agent. Use the Control Room UI or operator terminal.", gateMatch.Action)
			recordHookDenial(ctx, st, effSID, resolveRepoRootForDir(ctx, cwd, getSelfSession), "PreToolUse", "operator_only_cli", gateMatch.Action, reason)
			return marshalDecision("deny", reason)
		}
		if gateMatch.IsDelivery {
			targets := gateMatch.DeliveryTargets
			if len(targets) == 0 {
				targets = []DeliveryTarget{{TargetDir: gateMatch.TargetDir, Action: gateMatch.Action}}
			}
			for _, dt := range targets {
				if !dt.UnresolvedVar && strings.TrimSpace(dt.TargetDir) != "" {
					pushRepoRoot := resolveRepoRootForDir(ctx, dt.TargetDir, getSelfSession)
					if secRes := CheckGitDiffSecretsDetailed(ctx, dt.TargetDir, false, RepoSecretGuardIgnorePaths(pushRepoRoot)); secRes.Blocked {
						if denied, reason := handleSecretCheckResult(ctx, st, effSID, pushRepoRoot, "git_push", secRes.File, secRes); denied {
							return marshalDecision("deny", reason)
						}
					}
				}
				opts := traceknot.DeliveryGateOptions{
					SessionID:         effSID,
					WorktreePath:      dt.TargetDir,
					AllowCrossSession: true,
				}
				if dt.UnresolvedVar {
					if !strings.Contains(opts.WorktreePath, "$") {
						opts.WorktreePath = "$UNRESOLVED_VAR"
					}
				} else if dt.Refspec != "" {
					if srcRef := parsePushRefspecSource(dt.Refspec); srcRef != "" && srcRef != "HEAD" && srcRef != "@" {
						if branch, sha := resolveGitPushRef(ctx, dt.TargetDir, srcRef); branch != "" || sha != "" {
							opts.SourceBranch = branch
							opts.ExpectedSHA = sha
						}
					}
				}
				gate, gErr := traceknot.EvaluateDeliveryGateWithOptions(ctx, st, opts)
				if gErr != nil {
					reason := fmt.Sprintf("[coord-broker Traceknot Delivery Gate] `%s` blocked (fail-closed gate evaluation error: %v).", dt.Action, gErr)
					recordHookDenial(ctx, st, effSID, resolveRepoRootForDir(ctx, dt.TargetDir, getSelfSession), "PreToolUse", "traceknot_delivery_gate", dt.Action, reason)
					return marshalDecision("deny", reason)
				}
				if !gate.HasLockedGoal && !gate.AlreadyVerified && !isAutoGoalDisabled() && effSID != "" {
					if sess, ok := getSelfSession(); ok && hasAnyCodeFile(sess.TouchedPaths) {
						autoWT := dt.TargetDir
						if dt.UnresolvedVar || strings.TrimSpace(autoWT) == "" {
							autoWT = sess.WorktreePath
							if strings.TrimSpace(autoWT) == "" {
								autoWT = cwd
							}
						}
						if _, _, aErr := traceknot.EnsureAutoGoal(ctx, st, traceknot.AutoGoalRequest{
							SessionID:         effSID,
							RepoRoot:          sess.RepoRoot,
							WorktreePath:      autoWT,
							Branch:            sess.Branch,
							TouchedFiles:      sess.TouchedPaths,
							UserPromptSummary: ExtractFirstUserPrompt(in.TranscriptPath),
						}); aErr == nil {
							gate, gErr = traceknot.EvaluateDeliveryGateWithOptions(ctx, st, opts)
							if gErr != nil {
								reason := fmt.Sprintf("[coord-broker Traceknot Delivery Gate] `%s` blocked (fail-closed gate evaluation error: %v).", dt.Action, gErr)
								recordHookDenial(ctx, st, effSID, resolveRepoRootForDir(ctx, dt.TargetDir, getSelfSession), "PreToolUse", "traceknot_delivery_gate", dt.Action, reason)
								return marshalDecision("deny", reason)
							}
						}
					}
				}
				if gate.HasLockedGoal && !gate.Allowed {
					reason := formatDeliveryGateDenyReason("`"+dt.Action+"`", gate, true)
					recordHookDenial(ctx, st, effSID, resolveRepoRootForDir(ctx, dt.TargetDir, getSelfSession), "PreToolUse", "traceknot_delivery_gate", dt.Action, reason)
					return marshalDecision("deny", reason)
				}
				if dt.UnresolvedVar && !gate.HasLockedGoal && cwd != "" {
					cwdGate, cwdErr := traceknot.EvaluateDeliveryGateWithOptions(ctx, st, traceknot.DeliveryGateOptions{
						SessionID:         effSID,
						WorktreePath:      cwd,
						AllowCrossSession: true,
					})
					if cwdErr != nil {
						reason := fmt.Sprintf("[coord-broker Traceknot Delivery Gate] `%s` blocked (fail-closed unresolved target check error: %v).", dt.Action, cwdErr)
						recordHookDenial(ctx, st, effSID, resolveRepoRootForDir(ctx, cwd, getSelfSession), "PreToolUse", "traceknot_delivery_gate", dt.Action, reason)
						return marshalDecision("deny", reason)
					}
					if cwdGate.HasLockedGoal {
						reason := fmt.Sprintf("[coord-broker Traceknot Delivery Gate] `%s` blocked: unresolved dynamic target path %q while locked goal %s is active (fail-closed).",
							dt.Action, dt.TargetDir, cwdGate.GoalID)
						recordHookDenial(ctx, st, effSID, resolveRepoRootForDir(ctx, cwd, getSelfSession), "PreToolUse", "traceknot_delivery_gate", dt.Action, reason)
						return marshalDecision("deny", reason)
					}
				}
			}
		}

		res, checked, err := CheckCommandGuard(ctx, st, cmdLine, cwd, effSID)
		if err != nil || !checked {
			return marshalDecision("allow", "")
		}
		if res.Allowed {
			if len(res.Advisory) > 0 {
				advisorySID := effSID
				if advisorySID == "" {
					advisorySID = res.SessionID
				}
				actionLabel := "git " + strings.TrimSpace(res.Action)
				if strings.TrimSpace(res.Action) == "" {
					actionLabel = "git command"
				}
				enqueueAdvisoryConflictInjection(ctx, st, advisorySID, actionLabel, res.Advisory)
			}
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
		recordHookDenial(ctx, st, effSID, res.RepoRoot, "PreToolUse", "sibling_conflict_commit", "git "+res.Action, reason)
		return marshalDecision("deny", reason)

	case isMRCreateToolCall(toolName, in.ToolCall.Args):
		if st == nil {
			return marshalDecision("allow", "")
		}
		cwd := pickCwd(in)
		sid, cachedSess, sessLookedUp := resolveRootSession(ctx, st, in.ConversationID)
		if sid != "" {
			if !sessLookedUp {
				sessLookedUp = true
				if s, sErr := st.GetSession(sid); sErr == nil {
					cachedSess = &s
				}
			}
			if cachedSess != nil && cachedSess.Status == model.StatusDone {
				if reopened, rErr := st.ReopenSessionIfDone(sid); rErr == nil && reopened {
					cachedSess.Status = model.StatusImplementing
				}
			}
		}
		if blocked, reason := checkKillSwitchDenied(ctx, st, 2); blocked {
			recordHookDenial(ctx, st, sid, resolveRepoRootForDenial(ctx, cwd, cachedSess), "PreToolUse", "kill_switch", effTool, reason)
			return marshalDecision("deny", reason)
		}
		sourceBranch, sha := extractMRToolArgs(toolName, in.ToolCall.Args)
		opts := traceknot.DeliveryGateOptions{
			SessionID:         sid,
			WorktreePath:      cwd,
			SourceBranch:      sourceBranch,
			ExpectedSHA:       sha,
			AllowCrossSession: true,
		}
		gate, gErr := traceknot.EvaluateDeliveryGateWithOptions(ctx, st, opts)
		if gErr != nil {
			reason := fmt.Sprintf("[coord-broker Traceknot Delivery Gate] MR/merge action blocked (fail-closed gate evaluation error: %v).", gErr)
			recordHookDenial(ctx, st, sid, resolveRepoRootForDenial(ctx, cwd, cachedSess), "PreToolUse", "traceknot_delivery_gate", effTool, reason)
			return marshalDecision("deny", reason)
		}
		if !gate.HasLockedGoal && !gate.AlreadyVerified && !isAutoGoalDisabled() && sid != "" {
			if cachedSess != nil && hasAnyCodeFile(cachedSess.TouchedPaths) {
				autoWT := cwd
				if strings.TrimSpace(autoWT) == "" {
					autoWT = cachedSess.WorktreePath
				}
				if _, _, aErr := traceknot.EnsureAutoGoal(ctx, st, traceknot.AutoGoalRequest{
					SessionID:         sid,
					RepoRoot:          cachedSess.RepoRoot,
					WorktreePath:      autoWT,
					Branch:            cachedSess.Branch,
					TouchedFiles:      cachedSess.TouchedPaths,
					UserPromptSummary: ExtractFirstUserPrompt(in.TranscriptPath),
				}); aErr == nil {
					gate, gErr = traceknot.EvaluateDeliveryGateWithOptions(ctx, st, opts)
					if gErr != nil {
						reason := fmt.Sprintf("[coord-broker Traceknot Delivery Gate] MR/merge action blocked (fail-closed gate evaluation error: %v).", gErr)
						recordHookDenial(ctx, st, sid, resolveRepoRootForDenial(ctx, cwd, cachedSess), "PreToolUse", "traceknot_delivery_gate", effTool, reason)
						return marshalDecision("deny", reason)
					}
				}
			}
		}
		if gate.HasLockedGoal && !gate.Allowed {
			reason := formatDeliveryGateDenyReason("MR/merge action", gate, false)
			recordHookDenial(ctx, st, sid, resolveRepoRootForDenial(ctx, cwd, cachedSess), "PreToolUse", "traceknot_delivery_gate", effTool, reason)
			return marshalDecision("deny", reason)
		}
		return marshalDecision("allow", "")

	default:
		return marshalDecision("allow", "")
	}
}

// HandlePostToolUse auto-records edited file paths into touched_paths, emits best-effort ToolEvent
// telemetry (including errors for Doom-Loop detection), and passively infers external waits from run_command.
func HandlePostToolUse(ctx context.Context, st *store.Store, in HookInput) ([]byte, error) {
	if st == nil {
		return []byte(emptyResponseJSON), nil
	}
	sessionID, rootSess, sessLookedUp := resolveRootSession(ctx, st, in.ConversationID)

	var touchedFiles []string
	var relPath string
	isErr := strings.TrimSpace(in.Error) != ""

	if !isErr && (in.ToolCall.Name == "edit_file" || in.ToolCall.Name == "write_file") && sessionID != "" {
		if targetPath := extractTargetPathArg(in.ToolCall.Args); targetPath != "" {
			gitCtx, cancel := context.WithTimeout(ctx, gitResolveTimeout)
			repoRoot, wtPath, branch, headSHA, behindMain, rp, ok := resolveTargetRepoRelPath(gitCtx, targetPath, pickCwd(in))
			cancel()
			if ok && rp != "" {
				relPath = rp
				touchedFiles = []string{rp}
				if rErr := st.RecordTouchedPath(sessionID, repoRoot, wtPath, branch, headSHA, behindMain, rp); rErr == nil && !isAutoGoalDisabled() {
					if sess, sErr := st.GetSession(sessionID); sErr == nil && ShouldTriggerAutoGoalOnEdit(sess.TouchedPaths) {
						if g, created, aErr := traceknot.EnsureAutoGoal(ctx, st, traceknot.AutoGoalRequest{
							SessionID:         sessionID,
							RepoRoot:          repoRoot,
							WorktreePath:      wtPath,
							Branch:            branch,
							TouchedFiles:      sess.TouchedPaths,
							UserPromptSummary: ExtractFirstUserPrompt(in.TranscriptPath),
						}); aErr == nil && created {
							_, _ = daemon.EnqueueInjection(ctx, st, sessionID, "auto-goal", "normal",
								fmt.Sprintf("Auto-locked default Goal %s (%d obligations) based on edited files. Add feature-specific criteria via coord_goal_add_obligation if needed, and run coord_goal_verify before push/MR.", g.GoalID, len(g.Obligations)))
						}
					}
				}
			}
		}
	}

	// Capture 2a24205a-style unannounced external waits from run_command passively.
	var cmdHash string
	var riskTier int
	if in.ToolCall.Name == "run_command" {
		cmdLine, output := extractCommandArgs(in.ToolCall.Args)
		if cmdLine != "" {
			cls := hypervisor.ClassifyCommand(cmdLine, pickCwd(in), touchedFiles)
			cmdHash = cls.CanonicalASTHash
			riskTier = int(cls.RiskTier)
			if sessionID != "" {
				exitCode := 0
				if isErr {
					exitCode = 1
				}
				if inferred := scheduler.ExtractInferredPendingExternal(cmdLine, exitCode, output, time.Now().UTC()); inferred != nil {
					if !sessLookedUp {
						if s, sErr := st.GetSession(sessionID); sErr == nil {
							rootSess = &s
						}
					}
					if rootSess == nil || rootSess.PendingExternal == nil {
						_ = st.SetPendingExternal(sessionID, inferred)
					}
				}
			}
		}
	}

	// Emit non-blocking best-effort ToolEvent telemetry (including errors for Doom-Loop detection).
	if sessionID != "" && in.ToolCall.Name != "" {
		now := time.Now().UTC()
		ev := model.ToolEvent{
			SessionID:        sessionID,
			Seq:              now.UnixNano(),
			TimestampMS:      now.UnixMilli(),
			ToolName:         in.ToolCall.Name,
			ArgSigHash:       crypto.SHA256Hex(bytes.TrimSpace(in.ToolCall.Args)),
			CmdCanonicalHash: cmdHash,
			IsError:          isErr,
			RiskTier:         riskTier,
			StepCount:        in.InitialNumSteps,
			TouchedFiles:     touchedFiles,
		}
		if relPath != "" {
			ev.TargetHash = crypto.SHA256Hex([]byte(relPath))
		}
		if isErr {
			ev.ErrSigHash = crypto.SHA256Hex([]byte(strings.TrimSpace(in.Error)))
			ev.ErrorSummary = truncateStr(crypto.RedactString(strings.TrimSpace(in.Error)), 300)
		}
		recordToolEventBestEffort(ctx, st, ev)
	}

	// Opportunistically drain pending agentapi auto-wake events right after coordination MCP calls
	// when the hook runs inside an Antigravity process with LS + CSRF env vars.
	if !isErr && isCoordWakeToolCall(in.ToolCall.Name, in.ToolCall.Args) && wakeup.EnvReady() {
		drainCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		_, _ = wakeup.DrainPending(drainCtx, st, wakeup.DefaultConfig(), nil)
		cancel()
	}

	return []byte(emptyResponseJSON), nil
}

func extractEffectiveToolName(toolName string, rawArgs json.RawMessage) string {
	tn := strings.TrimSpace(toolName)
	if tn != "call_mcp_tool" || len(bytes.TrimSpace(rawArgs)) == 0 {
		return tn
	}
	var m map[string]any
	if err := json.Unmarshal(rawArgs, &m); err != nil {
		return tn
	}
	for _, key := range []string{"ToolName", "toolName", "tool_name"} {
		if v, ok := m[key].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return tn
}

func isCoordToolName(name string) bool {
	n := strings.ToLower(strings.TrimSpace(name))
	return strings.HasPrefix(n, "coord_") || strings.Contains(n, "_coord_")
}

func isCoordWakeToolName(name string) bool {
	n := strings.ToLower(strings.TrimSpace(name))
	return n == "coord_coordinate_session" ||
		n == "coord_reply_coordination" ||
		strings.HasSuffix(n, "_coord_coordinate_session") ||
		strings.HasSuffix(n, "_coord_reply_coordination")
}

func isCoordWakeToolCall(toolName string, rawArgs json.RawMessage) bool {
	return isCoordWakeToolName(extractEffectiveToolName(toolName, rawArgs))
}

func isReadOnlyCoordAppTool(name string) bool {
	n := strings.ToLower(strings.TrimSpace(name))
	for _, ro := range []string{
		"coord_app_snapshot",
		"coord_app_budget_status",
		"coord_app_diff_timeline",
		"coord_app_session_detail",
	} {
		if n == ro || strings.HasSuffix(n, "_"+ro) {
			return true
		}
	}
	return false
}

func isReadOnlyCoordTool(name string) bool {
	if isReadOnlyCoordAppTool(name) {
		return true
	}
	n := strings.ToLower(strings.TrimSpace(name))
	for _, ro := range []string{
		"coord_list_active_sessions",
		"coord_get_thread",
		"coord_open_board",
		"coord_goal_status",
	} {
		if n == ro || strings.HasSuffix(n, "_"+ro) {
			return true
		}
	}
	return false
}

func isGoalRequiredGlobally() bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv("COORD_REQUIRE_GOAL")))
	return v == "1" || v == "true" || v == "strict"
}

func isAutoGoalDisabled() bool {
	v := strings.TrimSpace(os.Getenv("COORD_DISABLE_AUTO_GOAL"))
	return strings.EqualFold(v, "1") || strings.EqualFold(v, "true")
}

func hasAnyCodeFile(paths []string) bool {
	for _, p := range paths {
		if IsCodeFilePath(p) {
			return true
		}
	}
	return false
}

func isOperatorOnlyCoordAppTool(name string) bool {
	n := strings.ToLower(strings.TrimSpace(name))
	if !strings.HasPrefix(n, "coord_app_") && !strings.Contains(n, "_coord_app_") {
		return false
	}
	return !isReadOnlyCoordAppTool(n)
}

func extractMRToolArgs(toolName string, raw json.RawMessage) (sourceBranch, sha string) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return "", ""
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil {
		return "", ""
	}
	effective := top
	if strings.TrimSpace(toolName) == "call_mcp_tool" {
		for _, key := range []string{"Arguments", "arguments", "Args", "args"} {
			if innerRaw, ok := top[key]; ok && len(bytes.TrimSpace(innerRaw)) > 0 {
				var inner map[string]json.RawMessage
				if err := json.Unmarshal(innerRaw, &inner); err == nil {
					effective = inner
					break
				}
				var innerStr string
				if err := json.Unmarshal(innerRaw, &innerStr); err == nil && strings.TrimSpace(innerStr) != "" {
					if err := json.Unmarshal([]byte(innerStr), &inner); err == nil {
						effective = inner
						break
					}
				}
			}
		}
	}
	extractStr := func(keys ...string) string {
		for _, k := range keys {
			if rawVal, ok := effective[k]; ok {
				var s string
				if err := json.Unmarshal(rawVal, &s); err == nil {
					if t := strings.TrimSpace(s); t != "" {
						return t
					}
				}
			}
		}
		return ""
	}
	return extractStr("source_branch", "sourceBranch", "head"),
		extractStr("sha", "head_sha", "headSha", "expected_sha")
}

func parsePushRefspecSource(refspec string) string {
	rs := strings.TrimSpace(refspec)
	rs = strings.TrimPrefix(rs, "+")
	if colon := strings.IndexByte(rs, ':'); colon >= 0 {
		rs = strings.TrimSpace(rs[:colon])
	}
	rs = strings.TrimPrefix(rs, "refs/heads/")
	return strings.TrimSpace(rs)
}

func resolveGitPushRef(ctx context.Context, targetDir, srcRef string) (branch string, sha string) {
	dir := strings.TrimSpace(targetDir)
	ref := strings.TrimSpace(srcRef)
	if dir == "" || ref == "" || strings.HasPrefix(ref, "-") {
		return "", ""
	}
	gctx, cancel := context.WithTimeout(ctx, gitResolveTimeout)
	defer cancel()

	// Check if srcRef is a local branch first.
	branchCmd := exec.CommandContext(gctx, "git", "-C", dir, "rev-parse", "--verify", "--quiet", "refs/heads/"+ref)
	if out, err := branchCmd.Output(); err == nil {
		if resolved := strings.TrimSpace(string(out)); resolved != "" {
			return ref, resolved
		}
	}
	// Otherwise resolve arbitrary commit-ish refspec (e.g. commit SHA or tag).
	commitCmd := exec.CommandContext(gctx, "git", "-C", dir, "rev-parse", "--verify", "--quiet", ref+"^{commit}")
	if out, err := commitCmd.Output(); err == nil {
		if resolved := strings.TrimSpace(string(out)); resolved != "" {
			return "", resolved
		}
	}
	return "", ""
}

func isOperatorOnlyToolCall(toolName string, rawArgs json.RawMessage) bool {
	return isOperatorOnlyCoordAppTool(extractEffectiveToolName(toolName, rawArgs))
}

func isMRToolName(name string) bool {
	n := strings.ToLower(strings.TrimSpace(name))
	return n == "gitlab_create_merge_request" ||
		n == "gitlab_merge_merge_request" ||
		strings.HasSuffix(n, "_gitlab_create_merge_request") ||
		strings.HasSuffix(n, "_gitlab_merge_merge_request")
}

func isMRCreateToolCall(toolName string, rawArgs json.RawMessage) bool {
	return isMRToolName(extractEffectiveToolName(toolName, rawArgs))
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
	cutoff := policy.FormatTimestamp(time.Now().UTC().Add(-10 * time.Minute))
	var decID string
	err := st.DB().QueryRowContext(ctx, `
		SELECT decision_id FROM decision_queue
		WHERE kind = 'L3_MUTATION_APPROVAL'
		  AND status = 'approved'
		  AND session_id = ?
		  AND diff_tree_hash = ?
		  AND COALESCE(json_extract(evidence_json, '$.scope'), '') != 'session_pattern'
		  AND resolved_at != ''
		  AND resolved_at >= ?
		ORDER BY resolved_at DESC
		LIMIT 1`, sid, astHash, cutoff).Scan(&decID)
	if err != nil || decID == "" {
		return false
	}
	nowStr := policy.FormatTimestamp(time.Now().UTC())
	res, err := st.DB().ExecContext(ctx, `
		UPDATE decision_queue SET status = 'consumed', updated_at = ?
		WHERE decision_id = ? AND status = 'approved'`, nowStr, decID)
	if err != nil {
		return false
	}
	n, err := res.RowsAffected()
	return err == nil && n == 1
}

func hasSessionPatternApproval(ctx context.Context, st *store.Store, sessionID, cmdLine string) bool {
	if st == nil || strings.TrimSpace(sessionID) == "" || strings.TrimSpace(cmdLine) == "" {
		return false
	}
	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		return false
	}
	ok, _, err := pol.HasSessionPatternApproval(ctx, sessionID, cmdLine)
	return err == nil && ok
}

func enqueueExecApprovalDecision(ctx context.Context, st *store.Store, sessionID, cwd, cmdLine string, cls hypervisor.Classification) string {
	if st == nil {
		return ""
	}
	sid := strings.TrimSpace(sessionID)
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
	redactedCmd := string(policy.RedactForEgress([]byte(strings.TrimSpace(cmdLine))))
	title := truncateStr(redactedCmd, 96)
	if title == "" {
		title = "Tier 3 command approval"
	}
	evMap := map[string]any{
		"command":   truncateStr(redactedCmd, 1024),
		"cwd":       cwd,
		"flags":     cls.Flags,
		"ast_hash":  cls.CanonicalASTHash,
		"risk_tier": cls.RiskTier,
	}
	if pat := policy.ExtractCommandPattern(cmdLine); pat != "" {
		evMap["pattern"] = pat
	}
	ev, _ := json.Marshal(evMap)
	card, _, err := pol.UpsertOrRefreshDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      repoUID,
		SessionID:    sid,
		DiffTreeHash: cls.CanonicalASTHash,
		Title:        "Approve Tier 3 command: " + title,
		Evidence:     ev,
	}, 45*time.Minute)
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

func configuredGeneratorConfig() mvcc.GeneratorConfig {
	raw := strings.TrimSpace(os.Getenv("COORD_GENERATED_GLOBS"))
	if raw == "" {
		return mvcc.GeneratorConfig{}
	}
	var globs []string
	for _, p := range strings.Split(raw, ",") {
		if g := strings.TrimSpace(p); g != "" {
			globs = append(globs, g)
		}
	}
	return mvcc.GeneratorConfig{GeneratedGlobs: globs}
}

func isSQLMigrationPath(relPath string) bool {
	p := strings.ToLower(strings.TrimSpace(filepath.ToSlash(relPath)))
	return strings.HasSuffix(p, ".sql") && strings.Contains(p, "migration")
}

func nextMigrationSeqHint(ctx context.Context, st *store.Store, repoRoot string) (int, error) {
	if st == nil || strings.TrimSpace(repoRoot) == "" {
		return 0, nil
	}
	sa := mvcc.NewSequenceAllocator(st)
	leases, err := sa.ListLeases(ctx, repoRoot, "sql_migrations")
	if err != nil {
		return 0, err
	}
	maxSeq := 0
	for _, l := range leases {
		if l.SeqNum > maxSeq {
			maxSeq = l.SeqNum
		}
	}
	if maxSeq == 0 {
		return 0, nil
	}
	return maxSeq + 1, nil
}

func markT0DirtyUnverified(ctx context.Context, st *store.Store, sessionID string) {
	if st == nil {
		return
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, _ = st.DB().ExecContext(ctx,
		`INSERT INTO daemon_flags(key, value, updated_at) VALUES(?, '1', ?) ON CONFLICT(key) DO UPDATE SET value='1', updated_at=excluded.updated_at`,
		"t0_dirty_unverified", now,
	)
	if sid := strings.TrimSpace(sessionID); sid != "" {
		_, _ = st.DB().ExecContext(ctx,
			`INSERT INTO daemon_flags(key, value, updated_at) VALUES(?, '1', ?) ON CONFLICT(key) DO UPDATE SET value='1', updated_at=excluded.updated_at`,
			"t0_dirty_unverified:"+sid, now,
		)
	}
}

func defaultDaemonSockPath() string {
	if env := strings.TrimSpace(os.Getenv("COORD_BROKER_SOCK")); env != "" {
		return env
	}
	return filepath.Join(filepath.Dir(store.DefaultDBPath()), "brokerd.sock")
}

func recordToolEventBestEffort(ctx context.Context, st *store.Store, ev model.ToolEvent) {
	payload, err := json.Marshal(ev)
	if err != nil {
		return
	}
	if st != nil {
		_, _ = st.DB().ExecContext(ctx,
			`INSERT INTO session_telemetry(session_id, seq, ts_ms, tool_name, payload_json) VALUES(?, ?, ?, ?, ?)`,
			ev.SessionID, ev.Seq, ev.TimestampMS, ev.ToolName, string(payload),
		)
	}
	sockPath := defaultDaemonSockPath()
	if fi, sErr := os.Stat(sockPath); sErr == nil && fi.Mode()&os.ModeSocket != 0 {
		uctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		_, _ = daemon.CallUDS(uctx, sockPath, daemon.RPCRequest{
			ID:     fmt.Sprintf("te-%d", ev.Seq),
			Method: daemon.MethodPublishToolEvent,
			Role:   daemon.RoleAgentHook,
			Params: payload,
		})
	}
}

func truncateStr(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}

func extractFileEditArgs(raw json.RawMessage) (targetPath, candidateContent string) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return "", ""
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return "", ""
	}
	for _, key := range []string{"Path", "path", "file_path", "TargetFile"} {
		if v, ok := m[key].(string); ok {
			if t := strings.TrimSpace(v); t != "" {
				targetPath = t
				break
			}
		}
	}
	var parts []string
	for _, key := range []string{"Content", "content", "Replacement", "replacement", "ReplacementContent", "CodeContent", "new_string", "new_str"} {
		if v, ok := m[key].(string); ok && v != "" {
			parts = append(parts, v)
			break
		}
	}
	for _, editsKey := range []string{"Edits", "edits"} {
		rawEdits, ok := m[editsKey].([]any)
		if !ok {
			continue
		}
		for _, item := range rawEdits {
			em, ok := item.(map[string]any)
			if !ok {
				continue
			}
			for _, rk := range []string{"Replacement", "replacement", "ReplacementContent", "replacement_content", "new_string", "new_str", "Content", "content"} {
				if v, ok := em[rk].(string); ok && v != "" {
					parts = append(parts, v)
					break
				}
			}
		}
	}
	if len(parts) > 0 {
		candidateContent = strings.Join(parts, "\n")
	}
	return targetPath, candidateContent
}

func gitCommitArgsIncludeAll(subArgs []string) bool {
	for i := 0; i < len(subArgs); i++ {
		a := subArgs[i]
		if a == "--" {
			break
		}
		if a == "--all" {
			return true
		}
		switch a {
		case "-m", "-F", "-C", "-c", "-t", "--message", "--file", "--author", "--date", "--template",
			"--reuse-message", "--reedit-message", "--fixup", "--squash", "--trailer", "--cleanup", "--untracked-files":
			i++
			continue
		}
		if strings.HasPrefix(a, "-") && !strings.HasPrefix(a, "--") && len(a) > 1 {
			for j := 1; j < len(a); j++ {
				ch := a[j]
				if ch == 'a' {
					return true
				}
				if ch == 'm' || ch == 'F' || ch == 'C' || ch == 'c' || ch == 't' || ch == 'S' || ch == 'u' {
					break
				}
			}
		}
	}
	return false
}

func extractCommandArgs(raw json.RawMessage) (cmdLine, output string) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return "", ""
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return "", ""
	}
	for _, key := range []string{"CommandLine", "command"} {
		if v, ok := m[key].(string); ok {
			if t := strings.TrimSpace(v); t != "" {
				cmdLine = t
				break
			}
		}
	}
	for _, key := range []string{"output", "Output", "stdout", "Stdout"} {
		if v, ok := m[key].(string); ok && v != "" {
			output = v
			break
		}
	}
	return cmdLine, output
}

func extractTargetPathArg(raw json.RawMessage) string {
	targetPath, _ := extractFileEditArgs(raw)
	return targetPath
}

func extractCommandLineArg(raw json.RawMessage) string {
	cmdLine, _ := extractCommandArgs(raw)
	return cmdLine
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

func handleSchedulePreToolUse(ctx context.Context, st *store.Store, in HookInput) ([]byte, error) {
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
			reason := "[coord-broker] Avoid short-interval polling cron jobs for CI/deploy/session/lock waits. Use `coord-broker watch` or `coord_yield_until` instead."
			if st != nil {
				sid, sess, _ := resolveRootSession(ctx, st, in.ConversationID)
				recordHookDenial(ctx, st, sid, resolveRepoRootForDenial(ctx, pickCwd(in), sess), "PreToolUse", "blind_timer", "schedule", reason)
			}
			return marshalDecision("deny", reason)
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
			"For waits not covered by coord-broker watch (e.g. external web/user tasks), TimerCondition=\"any\" or <=60s is allowed; for task/subagent waits, pass a specific TimerCondition (e.g. sender ID)."
		if st != nil {
			sid, sess, _ := resolveRootSession(ctx, st, in.ConversationID)
			recordHookDenial(ctx, st, sid, resolveRepoRootForDenial(ctx, pickCwd(in), sess), "PreToolUse", "blind_timer", "schedule", reason)
		}
		return marshalDecision("deny", reason)
	}

	return marshalDecision("allow", "")
}

func recordHookDenial(ctx context.Context, st *store.Store, sessionID, repoRoot, hookEvent, rule, target, reason string) {
	if st == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	dctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	redactedTarget := string(policy.RedactForEgress([]byte(strings.TrimSpace(target))))
	redactedReason := string(policy.RedactForEgress([]byte(strings.TrimSpace(reason))))
	_ = st.RecordHookDenial(dctx, model.HookDenialRecord{
		SessionID: strings.TrimSpace(sessionID),
		RepoRoot:  strings.TrimSpace(repoRoot),
		HookEvent: strings.TrimSpace(hookEvent),
		Rule:      strings.TrimSpace(rule),
		Target:    redactedTarget,
		Reason:    redactedReason,
		CreatedAt: time.Now().UTC(),
	})
}

func resolveRepoRootForDenial(ctx context.Context, cwd string, sess *model.SessionRecord) string {
	if sess != nil && strings.TrimSpace(sess.RepoRoot) != "" {
		return strings.TrimSpace(sess.RepoRoot)
	}
	if dir := strings.TrimSpace(cwd); dir != "" {
		gitCtx, cancel := context.WithTimeout(ctx, gitResolveTimeout)
		rr, _, _, _, _, ok := reconcile.ResolveGitInfo(gitCtx, dir)
		cancel()
		if ok && rr != "" {
			return rr
		}
	}
	return ""
}

func resolveRepoRootForDir(ctx context.Context, dir string, getSelfSession func() (model.SessionRecord, bool)) string {
	if d := strings.TrimSpace(dir); d != "" {
		gitCtx, cancel := context.WithTimeout(ctx, gitResolveTimeout)
		rr, _, _, _, _, ok := reconcile.ResolveGitInfo(gitCtx, d)
		cancel()
		if ok && rr != "" {
			return rr
		}
	}
	if getSelfSession != nil {
		if sess, ok := getSelfSession(); ok && strings.TrimSpace(sess.RepoRoot) != "" {
			return strings.TrimSpace(sess.RepoRoot)
		}
	}
	return ""
}

// handleSecretCheckResult enforces Hard Axiom vs Heuristic secret-guard outcomes.
// Hard Axiom hits NEVER consult or create any L3 approval card.
// Heuristic hits may be bypassed via a single-use approved L3_SECRET_HEURISTIC_APPROVAL card
// bound to (sessionID, res.PayloadHash), or otherwise upsert a pending card containing only safe metadata.
func handleSecretCheckResult(
	ctx context.Context,
	st *store.Store,
	sessionID, repoRoot, action, target string,
	res SecretCheckResult,
) (bool, string) {
	if !res.Blocked {
		return false, ""
	}
	sid := strings.TrimSpace(sessionID)
	if !res.IsHeuristic {
		recordHookDenial(ctx, st, sid, repoRoot, "PreToolUse", "zero_secret_exfil_hard", target, res.Reason)
		return true, res.Reason
	}

	var decID string
	if st != nil && sid != "" {
		if pol, err := policy.New(st, policy.Config{}); err == nil {
			if consumed, _, cErr := pol.ConsumeApprovedSecretHeuristicDecision(ctx, sid, res.PayloadHash); cErr == nil && consumed {
				return false, ""
			}
			fileLabel := strings.TrimSpace(res.File)
			if fileLabel == "" {
				fileLabel = action
			}
			title := fmt.Sprintf("Approve heuristic secret exception (%s in %s)", res.Rule, fileLabel)
			if res.Line > 0 {
				title = fmt.Sprintf("Approve heuristic secret exception (%s in %s:%d)", res.Rule, fileLabel, res.Line)
			}
			evBytes, _ := json.Marshal(map[string]any{
				"rule":         res.Rule,
				"file":         res.File,
				"line":         res.Line,
				"is_heuristic": true,
				"action":       action,
			})
			if card, _, uErr := pol.UpsertPendingSecretHeuristicDecision(ctx, repoRoot, sid, res.PayloadHash, title, evBytes); uErr == nil {
				decID = card.DecisionID
			}
		}
	}

	hint := " If this is a false positive, the operator can 1-click approve the one-shot L3 card in Control Room (`coord_open_board`) and retry."
	if decID != "" {
		hint = fmt.Sprintf(" If this is a false positive, the operator can 1-click approve the one-shot L3 card (%s) in Control Room (`coord_open_board`) and retry.", decID)
	}
	denyReason := res.Reason + hint
	recordHookDenial(ctx, st, sid, repoRoot, "PreToolUse", "zero_secret_exfil_heuristic", target, res.Reason)
	return true, denyReason
}

func enqueueAdvisoryConflictInjection(ctx context.Context, st *store.Store, sessionID, action string, advisory []GuardConflict) {
	if st == nil || st.DB() == nil || strings.TrimSpace(sessionID) == "" || len(advisory) == 0 {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sid := strings.TrimSpace(sessionID)
	parts := make([]string, 0, len(advisory))
	for _, ac := range advisory {
		branch := ac.Branch
		if branch == "" {
			branch = "?"
		}
		parts = append(parts, fmt.Sprintf("%s(branch=%s, files=%s)", shortID(ac.OtherSessionID), branch, strings.Join(ac.OverlapPaths, ",")))
	}
	sort.Strings(parts)
	body := fmt.Sprintf("Cross-worktree advisory overlap during %s on generated/advisory files: %s. Allowed without blocking; regenerate or coordinate before merge if needed.",
		strings.TrimSpace(action), strings.Join(parts, "; "))

	// Best-effort deduplication/rate-limit: skip if an identical advisory injection is still undelivered
	// or was already queued within the last 5 minutes.
	cutoff := policy.FormatTimestamp(time.Now().UTC().Add(-5 * time.Minute))
	var existing int
	if err := st.DB().QueryRowContext(ctx, `
		SELECT COUNT(1) FROM session_injections
		WHERE session_id = ?
		  AND source = 'advisory-conflict'
		  AND body = ?
		  AND (delivered_at = '' OR created_at >= ?)`,
		sid, body, cutoff,
	).Scan(&existing); err == nil && existing > 0 {
		return
	}
	_, _ = daemon.EnqueueInjection(ctx, st, sid, "advisory-conflict", "normal", body)
}

// HandleStop prevents idle stops when pending external waits, action-required coord threads,
// false-wait replies, or false completion claims against an unmet Traceknot Goal Contract exist.
func HandleStop(st *store.Store, in HookInput) ([]byte, error) {
	if in.TerminationReason != "NO_TOOL_CALL" || in.ContinuationActive || !in.FullyIdle {
		return []byte(emptyResponseJSON), nil
	}
	ctx := context.Background()
	cid := strings.TrimSpace(in.ConversationID)
	var rootSess *model.SessionRecord
	var rootLookedUp bool
	if cid != "" {
		if isChildSubagentEnv(cid) {
			return []byte(emptyResponseJSON), nil
		}
		var rootID string
		rootID, rootSess, rootLookedUp = resolveRootSession(ctx, st, cid)
		if rootID != "" && rootID != cid {
			return []byte(emptyResponseJSON), nil
		}
	}

	var triggers []string
	lastText := ""
	if strings.TrimSpace(in.TranscriptPath) != "" {
		lastText = readLatestAssistantText(in.TranscriptPath)
	}

	// (a) Registered PendingExternal in DB.
	if st != nil && cid != "" {
		if !rootLookedUp {
			if sess, err := st.GetSession(in.ConversationID); err == nil {
				rootSess = &sess
			}
		}
		if rootSess != nil && rootSess.PendingExternal != nil {
			triggers = append(triggers, fmt.Sprintf("미완료 외부 대기 등록됨(kind=%s, ref=%s)", rootSess.PendingExternal.Kind, rootSess.PendingExternal.Ref))
		}
		// (b) Active open coordination threads where IT IS THIS SESSION'S TURN to reply.
		// If this session sent the latest round and is waiting on an idle peer, allow yielding/reporting to the user.
		if threads, err := st.ListPendingThreadsFor(in.ConversationID); err == nil && len(threads) > 0 {
			now := time.Now().UTC()
			var actionNeededIDs []string
			for _, th := range threads {
				if th.Status == model.ThreadOpen && (th.LeaseExpiresAt.IsZero() || th.LeaseExpiresAt.After(now)) {
					if len(th.Rounds) == 0 || th.Rounds[len(th.Rounds)-1].SenderSession != in.ConversationID {
						actionNeededIDs = append(actionNeededIDs, th.ThreadID)
					}
				}
			}
			if len(actionNeededIDs) > 0 {
				triggers = append(triggers, fmt.Sprintf("응답이 필요한 조율 스레드 존재(%s)", strings.Join(actionNeededIDs, ",")))
			}
		}

		// (b.5) Traceknot Goal Stop Gate: when a locked goal is unmet, block stop by default UNLESS
		// the assistant is honestly reporting a non-zero blocker/failure/incomplete status, honestly
		// handing off an AWAITING_APPROVAL goal, OR asking a pure user question without claiming completion.
		// AllowCrossSession=false prevents sibling leaks.
		allowAwaitingHandoff := false
		gate, gErr := traceknot.EvaluateDeliveryGateWithOptions(ctx, st, traceknot.DeliveryGateOptions{
			SessionID:         in.ConversationID,
			WorktreePath:      pickCwd(in),
			AllowCrossSession: false,
		})
		if gErr != nil && gate.HasLockedGoal {
			triggers = append(triggers, fmt.Sprintf("잠긴 Goal Contract(%s) 검증 실패(%v)", gate.GoalID, gErr))
		} else if gErr == nil && gate.HasLockedGoal && !gate.Allowed {
			awaitingIDs := strings.Join(gate.AwaitingApprovalIDs, ",")
			if awaitingIDs == "" {
				awaitingIDs = strings.Join(gate.UnmetIDs, ",")
			}
			if lastText == "" {
				// Fail closed when transcript is unreadable, empty, or truncated past 64KB tail.
				if gate.AwaitingApproval {
					triggers = append(triggers, fmt.Sprintf("잠긴 Goal Contract(%s) 오퍼레이터 승인 대기(AWAITING_APPROVAL; %d/%d PASS; pending=%s; transcript unavailable)",
						gate.GoalID, gate.PassedCount, gate.MandatoryCount, awaitingIDs))
				} else {
					triggers = append(triggers, fmt.Sprintf("잠긴 Goal Contract(%s) 미달성(%s; %s; transcript unavailable)",
						gate.GoalID, gate.QAVerdict, formatUnmetGoalDetail(gate)))
				}
			} else {
				claimedDone := isCompletionClaim(lastText)
				honestBlock := isHonestBlockerReport(lastText)
				pureHumanAsk := isPureHumanQuestionForGoal(lastText) && !claimedDone
				honestAwaiting := gate.AwaitingApproval && isHonestAwaitingApprovalReport(lastText) && !claimedDone
				if honestAwaiting {
					allowAwaitingHandoff = true
				}
				if claimedDone || (!honestBlock && !pureHumanAsk && !honestAwaiting) {
					if gate.AwaitingApproval {
						triggers = append(triggers, fmt.Sprintf("잠긴 Goal Contract(%s) 오퍼레이터 승인 대기(AWAITING_APPROVAL; %d/%d PASS; pending=%s)",
							gate.GoalID, gate.PassedCount, gate.MandatoryCount, awaitingIDs))
					} else {
						triggers = append(triggers, fmt.Sprintf("잠긴 Goal Contract(%s) 미달성(%s; %s)",
							gate.GoalID, gate.QAVerdict, formatUnmetGoalDetail(gate)))
					}
				}
			}
		}

		// (c) Latest planner/model response text in transcript tail (64KB).
		if lastText != "" && !allowAwaitingHandoff {
			if !isHumanWait(lastText) && isFalseWait(lastText) {
				triggers = append(triggers, "응답에 시스템 대기/재개 예고 문구가 감지되었습니다")
			}
		}
	} else if lastText != "" {
		// (c) Latest planner/model response text in transcript tail (64KB) when store/conversationID is absent.
		if !isHumanWait(lastText) && isFalseWait(lastText) {
			triggers = append(triggers, "응답에 시스템 대기/재개 예고 문구가 감지되었습니다")
		}
	}

	if len(triggers) == 0 {
		return []byte(emptyResponseJSON), nil
	}

	reason := fmt.Sprintf("[coord-broker Stop Guard] 턴을 종료하기 전에 대기/미완료 상태를 해소하세요 (%s). "+
		"외부 파이프라인/배포/세션/락은 `coord-broker watch`로 끝까지 기다린 뒤 `coord_set_pending_external`로 해제하고, "+
		"잠긴 Goal Contract는 `coord_goal_verify`로 검증을 통과한 뒤 종료하세요(실제 차단/실패 상황은 BLOCKED/FAIL로 정직하게 보고하면 종료 가능).",
		strings.Join(triggers, "; "))
	recordHookDenial(ctx, st, cid, resolveRepoRootForDenial(ctx, pickCwd(in), rootSess), "Stop", "stop_guard", "stop", reason)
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

func findUnwaivedPathOverlaps(st *store.Store, canonRoot, selfID, sibID string, a, b []string) []string {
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
			if !pathsOverlap(na, nb) {
				continue
			}
			specific := na
			key := na
			if len(nb) > len(na) {
				specific = nb
			} else if len(nb) < len(na) {
				key = nb
			}
			if st != nil && selfID != "" && sibID != "" {
				if waived, err := st.HasActivePairPathWaiver(canonRoot, selfID, sibID, specific); err == nil && waived {
					continue
				}
			}
			if _, dup := seen[key]; !dup {
				seen[key] = struct{}{}
				out = append(out, key)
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

func saveDebounceState(artifactDir string, st hookDebounceState) {
	dir := filepath.Join(artifactDir, "scratch")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return
	}
	if st.Hashes == nil {
		st.Hashes = map[string]string{}
	}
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
	if humanDecisionRe.MatchString(cleaned) {
		return true
	}
	if humanWaitRe.MatchString(cleaned) && !hasActiveSystemWait(trimmed) {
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

func isSkippedDescriptiveLine(line string) bool {
	if passiveNoteRe.MatchString(line) {
		return true
	}
	if uiFlowDescRe.MatchString(line) && !(falseWaitVerbRe.MatchString(line) && agentWaitCommitmentRe.MatchString(line)) {
		return true
	}
	return false
}

func matchTailLines(text string, subjectRe, verbRe *regexp.Regexp) bool {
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
	tailLines := nonEmpty[start:]
	for _, line := range tailLines {
		if isSkippedDescriptiveLine(line) {
			continue
		}
		if subjectRe.MatchString(line) && verbRe.MatchString(line) {
			return true
		}
	}
	for i := 0; i+1 < len(tailLines); i++ {
		l1, l2 := tailLines[i], tailLines[i+1]
		if isSkippedDescriptiveLine(l1) || isSkippedDescriptiveLine(l2) {
			continue
		}
		pair := l1 + " " + l2
		if subjectRe.MatchString(pair) && verbRe.MatchString(pair) {
			return true
		}
	}
	return false
}

func hasActiveSystemWait(text string) bool {
	return matchTailLines(text, activeSystemWaitSubjectRe, activeSystemWaitVerbRe)
}

func isFalseWait(text string) bool {
	return matchTailLines(text, falseWaitSubjectRe, falseWaitVerbRe)
}

func isCompletionClaim(text string) bool {
	// Strip code blocks only (keep quoted text so quoting a completion claim cannot bypass the gate).
	cleaned := stripCodeSpans(text)
	return completionClaimRe.MatchString(cleaned)
}

func formatUnmetGoalDetail(gate traceknot.DeliveryGateResult) string {
	if len(gate.UnmetIDs) > 0 {
		return "unmet=" + strings.Join(gate.UnmetIDs, ",")
	}
	if r := strings.TrimSpace(gate.Reason); r != "" {
		return r
	}
	return "unmet="
}

func formatDeliveryGateDenyReason(actionLabel string, gate traceknot.DeliveryGateResult, cleanSnapshotHint bool) string {
	if gate.AwaitingApproval {
		ids := strings.Join(gate.AwaitingApprovalIDs, ", ")
		if ids == "" {
			ids = strings.Join(gate.UnmetIDs, ", ")
		}
		return fmt.Sprintf("[coord-broker Traceknot Delivery Gate] %s blocked (AWAITING_APPROVAL): automated checks passed (%d/%d PASS), but operator approval is required in Control Room UI (or `coord-broker goal record-evidence`) for %s.",
			actionLabel, gate.PassedCount, gate.MandatoryCount, ids)
	}
	if cleanSnapshotHint {
		return fmt.Sprintf("[coord-broker Traceknot Delivery Gate] %s blocked: %s. Run `coord_goal_verify` after resolving unmet obligations (%s) on a clean snapshot.",
			actionLabel, gate.Reason, strings.Join(gate.UnmetIDs, ", "))
	}
	return fmt.Sprintf("[coord-broker Traceknot Delivery Gate] %s blocked: %s. Run `coord_goal_verify` after resolving unmet obligations (%s).",
		actionLabel, gate.Reason, strings.Join(gate.UnmetIDs, ", "))
}

func isHonestAwaitingApprovalReport(text string) bool {
	cleaned := stripCodeSpans(text)
	withoutZeroDisguise := zeroCountDisguiseRe.ReplaceAllString(cleaned, " ")
	return awaitingApprovalReportRe.MatchString(withoutZeroDisguise)
}

func isHonestBlockerReport(text string) bool {
	cleaned := stripCodeSpans(text)
	// Strip zero-count disguises ("FAIL: 0", "BLOCKED: 0", "No blockers", "차단 없음", "실패 0건") before checking.
	withoutZeroDisguise := zeroCountDisguiseRe.ReplaceAllString(cleaned, " ")
	return honestBlockerRe.MatchString(withoutZeroDisguise)
}

func isPureHumanQuestionForGoal(text string) bool {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return false
	}
	cleaned := stripCodeSpans(trimmed)
	if completionClaimRe.MatchString(cleaned) {
		return false
	}
	return humanDecisionRe.MatchString(cleaned) || strings.HasSuffix(trimmed, "?") || strings.HasSuffix(trimmed, "？")
}
