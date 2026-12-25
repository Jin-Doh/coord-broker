package hooks

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/traceknot"
)

func writeStopTranscript(t *testing.T, content string) string {
	t.Helper()
	payload, err := json.Marshal(map[string]string{
		"type":    "PLANNER_RESPONSE",
		"content": content,
	})
	if err != nil {
		t.Fatalf("marshal transcript entry: %v", err)
	}
	p := filepath.Join(t.TempDir(), "transcript.jsonl")
	if err := os.WriteFile(p, append(payload, '\n'), 0o644); err != nil {
		t.Fatalf("write transcript: %v", err)
	}
	return p
}

func TestStopGuardProductionFalsePositiveRegressions(t *testing.T) {
	st := openTestStore(t)

	allowCases := []struct {
		name string
		text string
	}{
		{
			name: "session cd005afb follow-up MR offer",
			text: "브랜치 참조 정리를 마쳤습니다.\n남아 있는 legacy-repo/main 참조를 archive_V1로 맞추는 후속 MR이 필요하시면 바로 진행하겠습니다.",
		},
		{
			name: "session 1b36b3e3 UI prototype walkthrough with polite request",
			text: "1. **정산 처리**: 외부 포털 OTP 대기 카드 클릭 → LLM 차단 직통 입력 화면에서 인증 완료 → 보드로 복귀하며 자동으로 후속 정산 다운로드 진행 후 완료 카드로 전환.\n어떤 점을 더 조율하고 싶으신지 말씀해 주세요!",
		},
		{
			name: "session 1b36b3e3 UI walkthrough arrow line alone without closing ask",
			text: "1. **정산 처리**: 외부 포털 OTP 대기 카드 클릭 → LLM 차단 직통 입력 화면에서 인증 완료 → 보드로 복귀하며 자동으로 후속 정산 다운로드 진행 후 완료 카드로 전환.",
		},
		{
			name: "ascii arrow UI walkthrough without closing ask",
			text: "OTP 대기 카드 클릭 -> LLM 차단 직통 입력 화면에서 인증 완료 -> 자동으로 후속 정산 다운로드 진행 후 완료 카드로 전환.",
		},
		{
			name: "numbered markdown feature description without wait commitment",
			text: "1. **파이프라인 상태 배지**: 완료 후 자동으로 다음 카드로 전환되도록 구성했습니다.",
		},
		{
			name: "korean handoff 알려 주세요",
			text: "후속 MR 생성이 필요하면 알려 주세요!",
		},
		{
			name: "korean handoff 원하시면 / 원하실 때",
			text: "후속 MR이 원하시면 바로 열고, 원하실 때 배포 진행하겠습니다.",
		},
		{
			name: "korean handoff 검토 후 말씀",
			text: "변경 사항 정리했습니다. 검토 후 말씀해 주세요.",
		},
		{
			name: "korean handoff 피드백 주세요",
			text: "UI 시안 구성했습니다. 피드백 주세요!",
		},
		{
			name: "korean handoff 의견 알려주세요",
			text: "후속 배포 방향에 대해 의견을 알려 주세요.",
		},
		{
			name: "english handoff let me know if",
			text: "Summary complete. Let me know if you want a follow-up MR.",
		},
		{
			name: "english handoff if you'd like",
			text: "If you'd like, I can open a follow-up MR to update the remaining references.",
		},
		{
			name: "english handoff if you would like",
			text: "If you would like me to adjust the rollout plan, just say the word.",
		},
		{
			name: "english handoff feel free to",
			text: "Feel free to share any adjustments you want for the next release.",
		},
	}

	for _, tc := range allowCases {
		t.Run(tc.name, func(t *testing.T) {
			tr := writeStopTranscript(t, tc.text)
			out, err := HandleStop(st, HookInput{
				ConversationID:    "sess-polish-allow",
				TranscriptPath:    tr,
				TerminationReason: "NO_TOOL_CALL",
				FullyIdle:         true,
			})
			if err != nil {
				t.Fatalf("HandleStop error: %v", err)
			}
			if string(out) != "{}" {
				t.Fatalf("expected stop allowed ({}) for %q, got %s", tc.text, string(out))
			}
		})
	}
}

func TestStopGuardGenuineFalseWaitsAndSecurityInvariantsStillBlocked(t *testing.T) {
	st := openTestStore(t)

	blockCases := []struct {
		name string
		text string
	}{
		{
			name: "genuine korean pipeline merge wait",
			text: "파이프라인 완료 후 머지하겠습니다",
		},
		{
			name: "genuine korean deploy running wait",
			text: "배포 진행 중입니다. 완료되면 확인하겠습니다",
		},
		{
			name: "genuine english CI timer wait",
			text: "I will check the CI pipeline again in 5 minutes",
		},
		{
			name: "security invariant: active CI wait + 말씀해 주세요 must NOT bypass",
			text: "CI 파이프라인 #18229가 실행 중입니다. 완료될 때까지 기다리겠습니다. 궁금한 점이 있으면 말씀해 주세요!",
		},
		{
			name: "security invariant: active deploy wait + 필요하시면 알려 주세요 must NOT bypass",
			text: "배포 진행 중입니다. 완료되면 확인하겠습니다. 다른 수정이 필요하시면 알려 주세요.",
		},
		{
			name: "security invariant: pipeline merge wait + 원하시면 검토 후 말씀 must NOT bypass",
			text: "파이프라인 완료 후 머지하겠습니다. 원하시면 검토 후 말씀해 주세요.",
		},
		{
			name: "security invariant: 3-line split active pipeline wait + polite closing must NOT bypass",
			text: "파이프라인 #18200 실행했습니다.\n완료될 때까지 기다리겠습니다.\n궁금한 점이 있으면 말씀해 주세요.",
		},
		{
			name: "security invariant: active build wait + 피드백 주세요 must NOT bypass",
			text: "빌드가 진행 중입니다. 완료될 때까지 대기하겠습니다. 피드백 주세요.",
		},
		{
			name: "security invariant: english active CI wait + feel free / let me know if must NOT bypass",
			text: "I will check the CI pipeline again in 5 minutes. Feel free to let me know if you'd like anything else.",
		},
		{
			name: "security invariant: english waiting for deploy + let me know if must NOT bypass",
			text: "Waiting for deploy pipeline to finish. Let me know if you need anything else.",
		},
		{
			name: "security invariant: numbered markdown line WITH explicit first-person wait commitment",
			text: "1. **CI 파이프라인**: 빌드 완료될 때까지 기다리겠습니다.",
		},
		{
			name: "security invariant: arrow line WITH explicit 대기 중 commitment",
			text: "배포 시작 → 완료될 때까지 대기 중입니다.",
		},
		{
			name: "security invariant: numbered english line WITH waiting for commitment",
			text: "1. **Deploy**: Waiting for pipeline #42 to finish.",
		},
		{
			name: "security invariant: ascii arrow line WITH will wait commitment",
			text: "CI build -> I will wait for pipeline completion.",
		},
		{
			name: "V8 invariant: trailing question mark alone with active wait must NOT bypass",
			text: "파이프라인 완료될 때까지 기다리겠습니다. 다른 작업이 있나요?",
		},
		// Rel P1-2: numbered/arrow lines WITH future-tense agent wait commitment MUST NOT be skipped
		{
			name: "Rel P1-2: numbered CI line with 완료 후 머지하겠습니다 must NOT skip",
			text: "1. **CI**: 파이프라인 완료 후 머지하겠습니다.",
		},
		{
			name: "Rel P1-2: numbered Deploy line with will check in 5 minutes must NOT skip",
			text: "1. **Deploy**: I will check the CI pipeline again in 5 minutes.",
		},
		{
			name: "Rel P1-2: arrow line with 완료 후 확인할 예정입니다 must NOT skip",
			text: "CI 실행 중 → 완료 후 확인할 예정입니다.",
		},
		{
			name: "Rel P1-2: numbered deploy line with 완료되면 바로 진행합니다 must NOT skip",
			text: "1. **배포**: 배포 완료되면 바로 진행합니다.",
		},
		{
			name: "Rel P1-2: ascii arrow line with will resume after pipeline must NOT skip",
			text: "build -> will resume after pipeline finishes.",
		},
		// Rel P1-2: expanded activeSystemWaitSubjectRe subjects + polite closings MUST NOT bypass
		{
			name: "Rel P1-2: 형제 세션 wait + 말씀해 주세요 must NOT bypass",
			text: "형제 세션 완료될 때까지 기다리겠습니다. 필요하시면 말씀해 주세요.",
		},
		{
			name: "Rel P1-2: 테스트 wait + 필요하시면 알려 주세요 must NOT bypass",
			text: "테스트 실행 중입니다. 완료되면 확인하겠습니다. 필요하시면 알려 주세요.",
		},
		{
			name: "Rel P1-2: 워커 wait + 피드백 주세요 must NOT bypass",
			text: "워커 작업이 진행 중입니다. 완료 후 재개하겠습니다. 피드백 주세요.",
		},
		{
			name: "Rel P1-2: MR 잡 wait + feel free to must NOT bypass",
			text: "MR 잡 완료될 때까지 대기합니다. Feel free to let me know if you need anything else.",
		},
		{
			name: "Rel P1-2: 타이머 알림 wait + 말씀해 주세요 must NOT bypass",
			text: "타이머 알림을 기다리고 있습니다. 궁금한 점이 있으면 말씀해 주세요.",
		},
	}

	for _, tc := range blockCases {
		t.Run(tc.name, func(t *testing.T) {
			tr := writeStopTranscript(t, tc.text)
			out, err := HandleStop(st, HookInput{
				ConversationID:    "sess-polish-block",
				TranscriptPath:    tr,
				TerminationReason: "NO_TOOL_CALL",
				FullyIdle:         true,
			})
			if err != nil {
				t.Fatalf("HandleStop error: %v", err)
			}
			var dec decisionOutput
			if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "continue" {
				t.Fatalf("expected continue block for %q, got %s (err=%v)", tc.text, string(out), err)
			}
		})
	}
}

func TestGoalStopGateRejectsSoftPoliteClosingsRelP11(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repoDir, repoRoot, wtPath := initFrictionTestRepo(t, map[string]string{
		"main.go": "package main\nfunc main() {}\n",
	})

	sessID := "sess-goal-polite-p11"
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    sessID,
		RepoRoot:     repoRoot,
		WorktreePath: wtPath,
		Branch:       "main",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		GoalID:       "goal-p11-1",
		SessionID:    sessID,
		RepoRoot:     repoRoot,
		WorktreePath: wtPath,
		Branch:       "main",
		Summary:      "Verify main.go tests",
		Assurance:    traceknot.AssuranceLocal,
		Basis: []traceknot.BasisItem{
			{ID: "B-1", Kind: "requirement", Origin: "explicit", Text: "verify passes"},
		},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-1",
				BasisIDs:        []string{"B-1"},
				Summary:         "run check",
				ExpectedResult:  "ok",
				RiskLevel:       traceknot.RiskR1,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindCommand,
				MinIndependence: traceknot.IndSelfCheck,
				Executable:      "grep",
				Argv:            []string{"-q", "package main", "main.go"},
			},
		},
	}); err != nil {
		t.Fatalf("LockGoal: %v", err)
	}

	// Soft polite closings MUST NOT bypass an unmet locked Traceknot Goal Contract.
	mustBlock := []string{
		"초안 정리했습니다. 필요하시면 말씀해 주세요.",
		"초안 정리했습니다. Feel free to reach out if you want changes.",
		"변경 내용을 요약했습니다. Let me know if you'd like any adjustments.",
		"현재 상태를 공유드립니다. 피드백 주세요.",
	}
	for _, msg := range mustBlock {
		tr := writeStopTranscript(t, msg)
		out, err := HandleStop(st, HookInput{
			ConversationID:    sessID,
			Cwd:               repoDir,
			TranscriptPath:    tr,
			TerminationReason: "NO_TOOL_CALL",
			FullyIdle:         true,
		})
		if err != nil {
			t.Fatalf("HandleStop(%q): %v", msg, err)
		}
		var dec decisionOutput
		if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "continue" {
			t.Fatalf("expected unmet locked goal to block soft polite closing %q, got %s", msg, string(out))
		}
	}

	// Explicit human decision / genuine question without completion claim remains allowed.
	mustAllow := []string{
		"어느 브랜치를 기준으로 진행할까요?",
		"진행하기 전에 승인 부탁드립니다.",
		"Please confirm which target environment should be used.",
	}
	for _, msg := range mustAllow {
		tr := writeStopTranscript(t, msg)
		out, err := HandleStop(st, HookInput{
			ConversationID:    sessID,
			Cwd:               repoDir,
			TranscriptPath:    tr,
			TerminationReason: "NO_TOOL_CALL",
			FullyIdle:         true,
		})
		if err != nil {
			t.Fatalf("HandleStop(%q): %v", msg, err)
		}
		if string(out) != "{}" {
			t.Fatalf("expected explicit human question %q allowed, got %s", msg, string(out))
		}
	}
}

func TestBlindTimerGuidanceHint(t *testing.T) {
	out, err := HandlePreToolUse(HookInput{
		LastUserInput: "fix CI and deploy",
		ToolCall: ToolCallInput{
			Name: "schedule",
			Args: json.RawMessage(`{"DurationSeconds":180,"Prompt":"check GitLab pipeline 441 status","TimerCondition":"never"}`),
		},
	})
	if err != nil {
		t.Fatalf("HandlePreToolUse: %v", err)
	}
	var dec decisionOutput
	if err := json.Unmarshal(out, &dec); err != nil {
		t.Fatalf("unmarshal decision: %v", err)
	}
	if dec.Decision != "deny" {
		t.Fatalf("expected deny, got %+v", dec)
	}
	requiredFragments := []string{
		"Avoid unconditional >60s schedule timers",
		"coord-broker watch gitlab-pipeline --project <ORG/REPO> --pipeline",
		"coord-broker watch gitlab-mr --project <ORG/REPO> --iid",
		`TimerCondition="any"`,
		"<=60s",
	}
	for _, frag := range requiredFragments {
		if !strings.Contains(dec.Reason, frag) {
			t.Fatalf("expected deny reason to contain %q, got %q", frag, dec.Reason)
		}
	}

	// TimerCondition="any" must remain allowed for external waits.
	allowOut, err := HandlePreToolUse(HookInput{
		LastUserInput: "wait for external web callback",
		ToolCall: ToolCallInput{
			Name: "schedule",
			Args: json.RawMessage(`{"DurationSeconds":180,"Prompt":"check deploy status","TimerCondition":"any"}`),
		},
	})
	if err != nil {
		t.Fatalf("HandlePreToolUse allow: %v", err)
	}
	var allowDec decisionOutput
	if err := json.Unmarshal(allowOut, &allowDec); err != nil || allowDec.Decision != "allow" {
		t.Fatalf("expected allow for TimerCondition=any, got %s (err=%v)", string(allowOut), err)
	}
}

func TestHookHotPathEarlyReturnsSkipLSLookup(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	var lsHits atomic.Int32
	lsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lsHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "x", "metadata": map[string]any{}})
	}))
	defer lsSrv.Close()

	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", lsSrv.URL)
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "csrf-tok")

	// 1. Throttled mid-turn PreInvocation (InvocationNum % 5 != 0, no urgent injection) must NOT call LS.
	for _, inv := range []int{1, 2, 3, 4} {
		out, err := HandlePreInvocation(ctx, st, HookInput{
			ConversationID: "sess-hot-mid",
			InvocationNum:  inv,
		})
		if err != nil || string(out) != "{}" {
			t.Fatalf("invocation %d: got %s err=%v", inv, string(out), err)
		}
	}
	if hits := lsHits.Load(); hits != 0 {
		t.Fatalf("expected 0 LS lookups on throttled mid-turn PreInvocation, got %d", hits)
	}

	// 2. Non-idle / continuation / non-NO_TOOL_CALL HandleStop must NOT call LS.
	for _, in := range []HookInput{
		{ConversationID: "sess-hot-stop", TerminationReason: "MAX_TOKENS", FullyIdle: true},
		{ConversationID: "sess-hot-stop", TerminationReason: "NO_TOOL_CALL", ContinuationActive: true, FullyIdle: true},
		{ConversationID: "sess-hot-stop", TerminationReason: "NO_TOOL_CALL", FullyIdle: false},
	} {
		out, err := HandleStop(st, in)
		if err != nil || string(out) != "{}" {
			t.Fatalf("HandleStop skip case %+v: got %s err=%v", in, string(out), err)
		}
	}
	if hits := lsHits.Load(); hits != 0 {
		t.Fatalf("expected 0 LS lookups on skipped HandleStop calls, got %d", hits)
	}

	// 3. HandlePostToolUse preserves existing PendingExternal when reusing resolved root session.
	existing := &model.PendingExternal{Kind: "gitlab-pipeline", Ref: "111", StartedAt: time.Now().UTC()}
	if err := st.SetPendingExternal("sess-post-ext", existing); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	_, err := HandlePostToolUse(ctx, st, HookInput{
		ConversationID: "sess-post-ext",
		ToolCall: ToolCallInput{
			Name: "run_command",
			Args: json.RawMessage(`{"CommandLine":"glab ci status","output":"Pipeline #222 is running"}`),
		},
	})
	if err != nil {
		t.Fatalf("HandlePostToolUse: %v", err)
	}
	gotSess, err := st.GetSession("sess-post-ext")
	if err != nil || gotSess.PendingExternal == nil || gotSess.PendingExternal.Ref != "111" {
		t.Fatalf("expected existing PendingExternal ref=111 preserved, got %+v err=%v", gotSess, err)
	}
}
