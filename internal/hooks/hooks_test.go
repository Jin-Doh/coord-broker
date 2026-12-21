package hooks

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

func openTestStore(t *testing.T) *store.Store {
	t.Helper()
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	st, err := store.Open(filepath.Join(t.TempDir(), "broker.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func initTempRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	cmds := [][]string{
		{"git", "init", "-b", "main"},
		{"git", "config", "user.email", "test@example.com"},
		{"git", "config", "user.name", "Test"},
	}
	for _, args := range cmds {
		c := exec.Command(args[0], args[1:]...)
		c.Dir = dir
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("cmd %v failed: %v\n%s", args, err, out)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"git", "add", "README.md"},
		{"git", "commit", "-m", "init"},
	} {
		c := exec.Command(args[0], args[1:]...)
		c.Dir = dir
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("cmd %v failed: %v\n%s", args, err, out)
		}
	}
	realDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return dir
	}
	return realDir
}

func assertExactKeys(t *testing.T, data []byte, allowed ...string) {
	t.Helper()
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("invalid json %q: %v", string(data), err)
	}
	allowSet := make(map[string]struct{}, len(allowed))
	for _, k := range allowed {
		allowSet[k] = struct{}{}
	}
	for k := range raw {
		if _, ok := allowSet[k]; !ok {
			t.Fatalf("unexpected key %q in protojson output %s", k, string(data))
		}
	}
}

func TestDecodeHookInput(t *testing.T) {
	raw := `{"conversationId":"conv-1","workspacePaths":["/tmp/a"],"invocationNum":0,"fullyIdle":true,"toolCall":{"id":"t1","name":"schedule","args":{"DurationSeconds":120}}}`
	in, err := DecodeHookInput(strings.NewReader(raw))
	if err != nil {
		t.Fatalf("DecodeHookInput: %v", err)
	}
	if in.ConversationID != "conv-1" || !in.FullyIdle || in.ToolCall.Name != "schedule" {
		t.Fatalf("unexpected decoded input: %+v", in)
	}
	empty, err := DecodeHookInput(strings.NewReader("   "))
	if err != nil || empty.ConversationID != "" {
		t.Fatalf("empty decode unexpected: %+v, err=%v", empty, err)
	}
}

func TestHandleSessionStart(t *testing.T) {
	st := openTestStore(t)
	repo := initTempRepo(t)
	out, err := HandleSessionStart(context.Background(), st, HookInput{
		ConversationID: "sess-start-1",
		Cwd:            repo,
	})
	if err != nil {
		t.Fatalf("HandleSessionStart: %v", err)
	}
	if string(out) != "{}" {
		t.Fatalf("expected {}, got %s", string(out))
	}
	rec, err := st.GetSession("sess-start-1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if rec.RepoRoot != repo || rec.Branch != "main" {
		t.Fatalf("unexpected session metadata: %+v", rec)
	}
}

func TestHandlePreInvocationSignalsAndDebounce(t *testing.T) {
	st := openTestStore(t)
	repo := initTempRepo(t)
	artifactDir := t.TempDir()

	// No signals -> {}.
	out, err := HandlePreInvocation(context.Background(), st, HookInput{
		ConversationID:        "sess-a",
		Cwd:                   repo,
		ArtifactDirectoryPath: artifactDir,
		InvocationNum:         0,
	})
	if err != nil {
		t.Fatalf("HandlePreInvocation clean: %v", err)
	}
	if string(out) != "{}" {
		t.Fatalf("expected {}, got %s", string(out))
	}

	// Register self and conflicting sibling session + pending thread.
	_, err = st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-a",
		RepoRoot:     repo,
		WorktreePath: repo,
		Branch:       "main",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"core/internal/auth/"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-b",
		RepoRoot:     repo,
		WorktreePath: repo,
		Branch:       "feat-b",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"core/internal/auth/login.go"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.OpenOrAdvanceCoordination(store.CoordRequest{
		RepoRoot:         repo,
		InitiatorSession: "sess-b",
		TargetSession:    "sess-a",
		Intent:           "claim_split",
		Payload:          json.RawMessage(`{"note":"split auth"}`),
	}); err != nil {
		t.Fatal(err)
	}

	// InvocationNum > 0 must immediately return {}.
	out, err = HandlePreInvocation(context.Background(), st, HookInput{
		ConversationID:        "sess-a",
		Cwd:                   repo,
		ArtifactDirectoryPath: artifactDir,
		InvocationNum:         1,
	})
	if err != nil || string(out) != "{}" {
		t.Fatalf("expected {} for invocationNum=1, got %s (err=%v)", string(out), err)
	}

	// InvocationNum == 0 emits strict protojson notice.
	out, err = HandlePreInvocation(context.Background(), st, HookInput{
		ConversationID:        "sess-a",
		Cwd:                   repo,
		ArtifactDirectoryPath: artifactDir,
		InvocationNum:         0,
	})
	if err != nil {
		t.Fatalf("HandlePreInvocation signal: %v", err)
	}
	assertExactKeys(t, out, "injectSteps", "terminationBehavior")
	var parsed preInvocationOutput
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("unmarshal preInvocationOutput: %v", err)
	}
	if parsed.TerminationBehavior != "" || len(parsed.InjectSteps) != 1 {
		t.Fatalf("unexpected protojson payload: %s", string(out))
	}
	msg := parsed.InjectSteps[0].SystemMessage.SystemMessage
	if !strings.HasPrefix(msg, "[coord-broker] ") || !strings.Contains(msg, "미처리 조율 스레드") || !strings.Contains(msg, "충돌 감지") {
		t.Fatalf("unexpected notice message: %q", msg)
	}
	// Exact presence of terminationBehavior:"" in JSON.
	if !bytes.Contains(out, []byte(`"terminationBehavior":""`)) {
		t.Fatalf("missing explicit empty terminationBehavior key: %s", string(out))
	}

	// Identical state is debounced -> {}.
	out2, err := HandlePreInvocation(context.Background(), st, HookInput{
		ConversationID:        "sess-a",
		Cwd:                   repo,
		ArtifactDirectoryPath: artifactDir,
		InvocationNum:         0,
	})
	if err != nil || string(out2) != "{}" {
		t.Fatalf("expected debounced {}, got %s (err=%v)", string(out2), err)
	}
}

func TestHandlePreToolUse(t *testing.T) {
	cases := []struct {
		name     string
		in       HookInput
		wantDec  string
		wantText string
	}{
		{
			name: "allow short timer",
			in: HookInput{
				ToolCall: ToolCallInput{
					Name: "schedule",
					Args: json.RawMessage(`{"DurationSeconds":60,"Prompt":"check pipeline 123","TimerCondition":"never"}`),
				},
			},
			wantDec: "allow",
		},
		{
			name: "allow cron",
			in: HookInput{
				ToolCall: ToolCallInput{
					Name: "schedule",
					Args: json.RawMessage(`{"DurationSeconds":300,"CronExpression":"*/5 * * * *","Prompt":"check pipeline"}`),
				},
			},
			wantDec: "allow",
		},
		{
			name: "allow user requested timer",
			in: HookInput{
				LastUserInput: "5분 뒤에 배포 결과 알려줘",
				ToolCall: ToolCallInput{
					Name: "schedule",
					Args: json.RawMessage(`{"DurationSeconds":300,"Prompt":"배포 확인","TimerCondition":"never"}`),
				},
			},
			wantDec: "allow",
		},
		{
			name: "allow timer with condition",
			in: HookInput{
				ToolCall: ToolCallInput{
					Name: "schedule",
					Args: json.RawMessage(`{"DurationSeconds":300,"Prompt":"wait pipeline 42","TimerCondition":"any"}`),
				},
			},
			wantDec: "allow",
		},
		{
			name: "allow unrelated numeric prompt",
			in: HookInput{
				LastUserInput: "check recipe",
				ToolCall: ToolCallInput{
					Name: "schedule",
					Args: json.RawMessage(`{"DurationSeconds":300,"Prompt":"turn off oven at 180 degrees step 2"}`),
				},
			},
			wantDec: "allow",
		},
		{
			name: "allow bare verify reminder",
			in: HookInput{
				LastUserInput: "remind me later",
				ToolCall: ToolCallInput{
					Name: "schedule",
					Args: json.RawMessage(`{"DurationSeconds":180,"Prompt":"Verify reminder to buy milk","TimerCondition":"never"}`),
				},
			},
			wantDec: "allow",
		},
		{
			name: "allow bare lock reminder",
			in: HookInput{
				LastUserInput: "remind me later",
				ToolCall: ToolCallInput{
					Name: "schedule",
					Args: json.RawMessage(`{"DurationSeconds":180,"Prompt":"Lock the office door reminder","TimerCondition":"never"}`),
				},
			},
			wantDec: "allow",
		},
		{
			name: "deny blind pipeline poll",
			in: HookInput{
				LastUserInput: "fix CI and deploy",
				ToolCall: ToolCallInput{
					Name: "schedule",
					Args: json.RawMessage(`{"DurationSeconds":180,"Prompt":"check GitLab pipeline 441 status","TimerCondition":"never"}`),
				},
			},
			wantDec:  "deny",
			wantText: "coord-broker watch gitlab-pipeline --project <ORG/REPO> --pipeline",
		},
		{
			name: "deny blind MR wait",
			in: HookInput{
				LastUserInput: "open MR and ship",
				ToolCall: ToolCallInput{
					Name: "schedule",
					Args: json.RawMessage(`{"DurationSeconds":120,"Prompt":"MR !88 merged 확인"}`),
				},
			},
			wantDec:  "deny",
			wantText: "coord-broker watch gitlab-mr --project <ORG/REPO> --iid",
		},
		{
			name: "deny blind resource lock wait",
			in: HookInput{
				LastUserInput: "deploy staging",
				ToolCall: ToolCallInput{
					Name: "schedule",
					Args: json.RawMessage(`{"DurationSeconds":120,"Prompt":"wait for resource lock release","TimerCondition":"never"}`),
				},
			},
			wantDec:  "deny",
			wantText: "coord-broker watch resource --repo <REPO_ROOT> --name",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, err := HandlePreToolUse(tc.in)
			if err != nil {
				t.Fatalf("HandlePreToolUse: %v", err)
			}
			assertExactKeys(t, out, "decision", "reason")
			var dec decisionOutput
			if err := json.Unmarshal(out, &dec); err != nil {
				t.Fatal(err)
			}
			if dec.Decision != tc.wantDec {
				t.Fatalf("decision=%q, want %q (raw=%s)", dec.Decision, tc.wantDec, string(out))
			}
			if tc.wantText != "" && !strings.Contains(dec.Reason, tc.wantText) {
				t.Fatalf("reason %q missing %q", dec.Reason, tc.wantText)
			}
		})
	}
}

func TestHandleStop(t *testing.T) {
	st := openTestStore(t)

	// Guard skips when not NO_TOOL_CALL / continuationActive / !fullyIdle.
	for _, in := range []HookInput{
		{TerminationReason: "MAX_TOKENS", FullyIdle: true},
		{TerminationReason: "NO_TOOL_CALL", ContinuationActive: true, FullyIdle: true},
		{TerminationReason: "NO_TOOL_CALL", FullyIdle: false},
	} {
		out, err := HandleStop(st, in)
		if err != nil || string(out) != "{}" {
			t.Fatalf("expected {} for skip case %+v, got %s err=%v", in, string(out), err)
		}
	}

	// (a) PendingExternal triggers continue.
	if err := st.SetPendingExternal("s-ext", &model.PendingExternal{
		Kind:      "gitlab-pipeline",
		Ref:       "999",
		StartedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	out, err := HandleStop(st, HookInput{
		ConversationID:    "s-ext",
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil {
		t.Fatal(err)
	}
	assertExactKeys(t, out, "decision", "reason")
	var dec decisionOutput
	if err := json.Unmarshal(out, &dec); err != nil {
		t.Fatal(err)
	}
	if dec.Decision != "continue" || !strings.Contains(dec.Reason, "coord-broker Stop Guard") || !strings.Contains(dec.Reason, "coord_set_pending_external") {
		t.Fatalf("unexpected stop output: %s", string(out))
	}

	// (c) Transcript false-wait detection, skipping malformed lines and tool-call-only lines.
	trPath := filepath.Join(t.TempDir(), "transcript.jsonl")
	lines := []string{
		`not-json-at-all`,
		`{"type":"PLANNER_RESPONSE","content":"파이프라인 완료 알림을 기다리겠습니다."}`,
		`{"type":"PLANNER_RESPONSE","content":"   "}`,
		`{"type":"TOOL_CALL","content":"ignored"}`,
	}
	if err := os.WriteFile(trPath, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err = HandleStop(st, HookInput{
		ConversationID:    "s-clean",
		TranscriptPath:    trPath,
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "continue" {
		t.Fatalf("expected continue on false wait, got %s (err=%v)", string(out), err)
	}

	// (c) Korean declarative wait & past-tense 승인 must still trigger continue.
	for _, msg := range []string{
		`배포가 끝날 때까지 기다립니다.`,
		`빌드 테스트 승인 후 배포 결과를 기다리겠습니다.`,
	} {
		p := filepath.Join(t.TempDir(), "fw.jsonl")
		if err := os.WriteFile(p, []byte(`{"type":"PLANNER_RESPONSE","content":"`+msg+`"}`+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		out, err = HandleStop(st, HookInput{
			ConversationID:    "s-clean",
			TranscriptPath:    p,
			TerminationReason: "NO_TOOL_CALL",
			FullyIdle:         true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "continue" {
			t.Fatalf("expected continue for %q, got %s (err=%v)", msg, string(out), err)
		}
	}

	// Human-wait whitelist allows stop cleanly.
	humanPath := filepath.Join(t.TempDir(), "human.jsonl")
	humanLines := []string{
		`{"type":"MODEL_RESPONSE","content":"배포를 기다리겠습니다. 이대로 진행할까요?"}`,
	}
	if err := os.WriteFile(humanPath, []byte(strings.Join(humanLines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err = HandleStop(st, HookInput{
		ConversationID:    "s-clean",
		TranscriptPath:    humanPath,
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil || string(out) != "{}" {
		t.Fatalf("expected {} on human-wait question, got %s (err=%v)", string(out), err)
	}

	// (b) Active open coordination thread triggers continue.
	if _, err := st.OpenOrAdvanceCoordination(store.CoordRequest{
		RepoRoot:         "/repo/x",
		InitiatorSession: "s-t1",
		TargetSession:    "s-t2",
		Intent:           "sync",
		LeaseTTL:         60 * time.Second,
	}); err != nil {
		t.Fatal(err)
	}
	out, err = HandleStop(st, HookInput{
		ConversationID:    "s-t1",
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "continue" {
		t.Fatalf("expected continue on active thread, got %s (err=%v)", string(out), err)
	}

	// Quoted backtick span in a completion summary must NOT falsely trigger Stop Guard.
	quotePayload, _ := json.Marshal(map[string]string{
		"type":    "PLANNER_RESPONSE",
		"content": "QA 수정 완료했습니다.\n- Stop 가드 `기다립니다`/과거형 `승인` 과매칭 수정 (배포 검증 완료)\n- 임시 파일 전수 삭제.",
	})
	quotePath := filepath.Join(t.TempDir(), "quote.jsonl")
	if err := os.WriteFile(quotePath, append(quotePayload, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err = HandleStop(st, HookInput{
		ConversationID:    "s-clean",
		TranscriptPath:    quotePath,
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil || string(out) != "{}" {
		t.Fatalf("expected {} on quoted backtick summary, got %s (err=%v)", string(out), err)
	}

	// 2-line real wait closing MUST still trigger continue.
	twoLinePayload, _ := json.Marshal(map[string]string{
		"type":    "PLANNER_RESPONSE",
		"content": "파이프라인 #18200 실행했습니다.\n완료될 때까지 기다리겠습니다.",
	})
	twoLinePath := filepath.Join(t.TempDir(), "twoline.jsonl")
	if err := os.WriteFile(twoLinePath, append(twoLinePayload, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err = HandleStop(st, HookInput{
		ConversationID:    "s-clean",
		TranscriptPath:    twoLinePath,
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "continue" {
		t.Fatalf("expected continue on 2-line wait closing, got %s (err=%v)", string(out), err)
	}

	// Quoted wait phrase inside an earlier analytical bullet must NOT falsely block stop.
	analytical := strings.Join([]string{
		"원인 분석 결과입니다.",
		"- 이전 응답에서 \"기다리겠다\"와 타이머 설명 문구가 포함되면서 오탐이 발생했습니다.",
		"- line 3 context",
		"- line 4 context",
		"- line 5 context",
		"- line 6 context",
		"모든 작업과 검증을 마쳤습니다.",
	}, "\n")
	analPayload, _ := json.Marshal(map[string]string{
		"type":    "PLANNER_RESPONSE",
		"content": analytical,
	})
	analPath := filepath.Join(t.TempDir(), "analytical.jsonl")
	if err := os.WriteFile(analPath, append(analPayload, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err = HandleStop(st, HookInput{
		ConversationID:    "s-clean",
		TranscriptPath:    analPath,
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil || string(out) != "{}" {
		t.Fatalf("expected {} on quoted analytical summary, got %s (err=%v)", string(out), err)
	}
}

func TestOverseerNoteInjectionInPreInvocation(t *testing.T) {
	st := openTestStore(t)
	note, err := st.AddOverseerNote("sess-ov", "배포 전 반드시 main 리베이스 확인")
	if err != nil {
		t.Fatal(err)
	}
	out, err := HandlePreInvocation(context.Background(), st, HookInput{
		ConversationID:        "sess-ov",
		ArtifactDirectoryPath: t.TempDir(),
		InvocationNum:         0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "[Overseer 지시] 배포 전 반드시 main 리베이스 확인") {
		t.Fatalf("expected overseer note injected, got %s", string(out))
	}
	notes, err := st.ListOverseerNotes("sess-ov", false)
	if err != nil || len(notes) != 1 || notes[0].ID != note.ID || notes[0].DeliveredAt == nil {
		t.Fatalf("expected note marked delivered, got %+v err=%v", notes, err)
	}
}

func TestCheckPreCommitGuard(t *testing.T) {
	st := openTestStore(t)
	repo := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repo}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@local",
			"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@local",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v (%s)", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repo, "a.go"), []byte("package a\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "b.go"), []byte("package b\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".")
	runGit("commit", "-m", "init")

	repoRoot, wtPath, _, _, _, ok := reconcile.ResolveGitInfo(context.Background(), repo)
	if !ok {
		t.Fatal("ResolveGitInfo failed")
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sib-owner",
		RepoRoot:     repoRoot,
		WorktreePath: "/other/wt",
		Branch:       "feat/other",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"a.go"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "self-sess",
		RepoRoot:     repoRoot,
		WorktreePath: wtPath,
		Branch:       "main",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"b.go"},
	}); err != nil {
		t.Fatal(err)
	}

	// Stage b.go (owned by self) -> allowed.
	if err := os.WriteFile(filepath.Join(repo, "b.go"), []byte("package b // changed\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "b.go")
	res, err := CheckPreCommitGuard(context.Background(), st, repo, "self-sess")
	if err != nil || !res.Allowed {
		t.Fatalf("expected self-owned b.go allowed, got %+v err=%v", res, err)
	}

	// Stage a.go (claimed by sibling) -> blocked.
	if err := os.WriteFile(filepath.Join(repo, "a.go"), []byte("package a // conflict\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "a.go")
	res, err = CheckPreCommitGuard(context.Background(), st, repo, "self-sess")
	if err != nil {
		t.Fatal(err)
	}
	if res.Allowed || len(res.Blocked) != 1 || res.Blocked[0].OtherSessionID != "sib-owner" {
		t.Fatalf("expected sibling-owned a.go blocked, got %+v", res)
	}
}

func TestChildSubagentSkippedByHooks(t *testing.T) {
	st := openTestStore(t)
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "root-conv-1")

	out1, err := HandleSessionStart(context.Background(), st, HookInput{ConversationID: "child-sub-1"})
	if err != nil || string(out1) != "{}" {
		t.Fatalf("expected {} from child SessionStart, got %s err=%v", string(out1), err)
	}
	out2, err := HandlePreInvocation(context.Background(), st, HookInput{ConversationID: "child-sub-1", InvocationNum: 0})
	if err != nil || string(out2) != "{}" {
		t.Fatalf("expected {} from child PreInvocation, got %s err=%v", string(out2), err)
	}
	active, err := st.ListActiveSessions("", true)
	if err != nil || len(active) != 0 {
		t.Fatalf("expected child subagent not persisted, got %+v err=%v", active, err)
	}
}
