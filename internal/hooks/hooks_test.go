package hooks

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

func openTestStoreAt(t *testing.T) (*store.Store, string) {
	t.Helper()
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	dbPath := filepath.Join(t.TempDir(), "broker.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st, dbPath
}

func openTestStore(t *testing.T) *store.Store {
	st, _ := openTestStoreAt(t)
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

func TestPluginHooksJSONSchema(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "plugin", "hooks.json"))
	if err != nil {
		t.Fatalf("read plugin/hooks.json: %v", err)
	}
	var root map[string]struct {
		SessionStart  []json.RawMessage `json:"SessionStart"`
		PreInvocation []json.RawMessage `json:"PreInvocation"`
		PreToolUse    []struct {
			Matcher string            `json:"matcher"`
			Hooks   []json.RawMessage `json:"hooks"`
		} `json:"PreToolUse"`
		PostToolUse []struct {
			Matcher string            `json:"matcher"`
			Hooks   []json.RawMessage `json:"hooks"`
		} `json:"PostToolUse"`
		Stop []json.RawMessage `json:"Stop"`
	}
	if err := json.Unmarshal(data, &root); err != nil {
		t.Fatalf("unmarshal plugin/hooks.json: %v", err)
	}
	spec, ok := root["coord-broker"]
	if !ok {
		t.Fatalf("plugin/hooks.json missing top-level hook name key 'coord-broker': %s", string(data))
	}
	if len(spec.SessionStart) == 0 || len(spec.PreInvocation) == 0 || len(spec.PreToolUse) == 0 || len(spec.PostToolUse) == 0 || len(spec.Stop) == 0 {
		t.Fatalf("plugin/hooks.json missing required events: %+v", spec)
	}
	if !strings.Contains(spec.PreToolUse[0].Matcher, "edit_file") || !strings.Contains(spec.PreToolUse[0].Matcher, "run_command") || !strings.Contains(spec.PreToolUse[0].Matcher, "coord_.*") {
		t.Fatalf("unexpected PreToolUse matcher: %q", spec.PreToolUse[0].Matcher)
	}
	if spec.PostToolUse[0].Matcher != "edit_file|write_file" {
		t.Fatalf("unexpected PostToolUse matcher: %q", spec.PostToolUse[0].Matcher)
	}
}

func TestHandleStopOvernightRegressions(t *testing.T) {
	st := openTestStore(t)

	// Exact overnight 2a24205a L678 and L783 silent-stop messages MUST trigger continue.
	shouldContinue := []string{
		"자식 파이프라인 `#18229`에서 `verify-ts-ast-and-web`와 `verify-pg18-rls`가 통과했고 나머지 `verify-go-*` 잡 3개가 실행 중입니다. `60초` 후 확인해 통과 즉시 MR `!207`을 머지합니다.",
		"`main` 파이프라인 `#18295`(`#18296`) 검증 잡 5개가 모두 통과했고 멀티아키 이미지 빌드(`build-and-sign-images`, job `29545`)를 시작했습니다. `150초` 후 완료 여부를 확인해 `promote-stable`(`29546`)로 이어갑니다.",
		"CI pipeline #500 is running. Will check again in 90s and merge once green.",
	}
	for _, msg := range shouldContinue {
		payload, _ := json.Marshal(map[string]string{
			"type":    "PLANNER_RESPONSE",
			"content": msg,
		})
		p := filepath.Join(t.TempDir(), "tr.jsonl")
		if err := os.WriteFile(p, append(payload, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		out, err := HandleStop(st, HookInput{
			ConversationID:    "s-reg",
			TranscriptPath:    p,
			TerminationReason: "NO_TOOL_CALL",
			FullyIdle:         true,
		})
		if err != nil {
			t.Fatalf("HandleStop error for %q: %v", msg, err)
		}
		var dec decisionOutput
		if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "continue" {
			t.Fatalf("expected continue for %q, got %s (err=%v)", msg, string(out), err)
		}
	}

	// Past-tense completion report MUST allow stop cleanly.
	donePayload, _ := json.Marshal(map[string]string{
		"type":    "PLANNER_RESPONSE",
		"content": "MR `!207`을 머지했습니다. 프로덕션 배포와 라이브 검증까지 완료했습니다.",
	})
	donePath := filepath.Join(t.TempDir(), "done.jsonl")
	if err := os.WriteFile(donePath, append(donePayload, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := HandleStop(st, HookInput{
		ConversationID:    "s-reg",
		TranscriptPath:    donePath,
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil || string(out) != "{}" {
		t.Fatalf("expected {} on completed report, got %s (err=%v)", string(out), err)
	}
}

func TestHandlePreToolUseEditGuardAndPostToolUse(t *testing.T) {
	st, dbPath := openTestStoreAt(t)
	repo := initTempRepo(t)
	wtA := filepath.Join(t.TempDir(), "wt-a")
	wtB := filepath.Join(t.TempDir(), "wt-b")

	runGitRepo := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@local",
			"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@local",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v in %s failed: %v (%s)", args, dir, err, string(out))
		}
	}
	if err := os.WriteFile(filepath.Join(repo, "claimed.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "touched.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "dirty.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitRepo(repo, "add", ".")
	runGitRepo(repo, "commit", "-m", "add files")
	runGitRepo(repo, "worktree", "add", "-b", "feat/a", wtA)
	runGitRepo(repo, "worktree", "add", "-b", "feat/b", wtB)

	repoRoot, _, _, _, _, ok := reconcile.ResolveGitInfo(context.Background(), repo)
	if !ok {
		t.Fatal("ResolveGitInfo failed")
	}

	_, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-a",
		RepoRoot:     repoRoot,
		WorktreePath: canonicalWT(wtA),
		Branch:       "feat/a",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"claimed.go"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-b",
		RepoRoot:     repoRoot,
		WorktreePath: canonicalWT(wtB),
		Branch:       "feat/b",
		Status:       model.StatusImplementing,
	})
	if err != nil {
		t.Fatal(err)
	}

	// PostToolUse records touched_paths for sess-a on touched.go.
	if out, err := HandlePostToolUse(context.Background(), st, HookInput{
		ConversationID: "sess-a",
		Cwd:            wtA,
		ToolCall: ToolCallInput{
			Name: "edit_file",
			Args: json.RawMessage(`{"Path":"` + filepath.Join(wtA, "touched.go") + `"}`),
		},
	}); err != nil || string(out) != "{}" {
		t.Fatalf("HandlePostToolUse: out=%s err=%v", string(out), err)
	}
	// Make dirty.go modified inside wtA without claiming or PostToolUse.
	if err := os.WriteFile(filepath.Join(wtA, "dirty.go"), []byte("package main // dirty in A\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// sess-b tries to edit claimed.go, touched.go, and dirty.go -> all MUST deny.
	for _, f := range []string{"claimed.go", "touched.go", "dirty.go"} {
		out, err := HandlePreToolUseWithStore(context.Background(), st, HookInput{
			ConversationID: "sess-b",
			Cwd:            wtB,
			ToolCall: ToolCallInput{
				Name: "edit_file",
				Args: json.RawMessage(`{"Path":"` + filepath.Join(wtB, f) + `"}`),
			},
		})
		if err != nil {
			t.Fatalf("HandlePreToolUseWithStore(%s): %v", f, err)
		}
		var dec decisionOutput
		if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "deny" {
			t.Fatalf("expected deny for %s, got %s (err=%v)", f, string(out), err)
		}
	}

	// Editing a file outside the git repo MUST allow.
	out, err := HandlePreToolUseWithStore(context.Background(), st, HookInput{
		ConversationID: "sess-b",
		Cwd:            wtB,
		ToolCall: ToolCallInput{
			Name: "write_file",
			Args: json.RawMessage(`{"Path":"` + filepath.Join(t.TempDir(), "notes.md") + `"}`),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var dec decisionOutput
	if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "allow" {
		t.Fatalf("expected allow outside repo, got %s (err=%v)", string(out), err)
	}

	// Agreed coordination between sess-a and sess-b allows edit cleanly.
	th, err := st.OpenOrAdvanceCoordination(store.CoordRequest{
		RepoRoot:         repoRoot,
		InitiatorSession: "sess-b",
		TargetSession:    "sess-a",
		Intent:           "share",
	})
	if err != nil {
		t.Fatal(err)
	}
	// V1 fix: single-party self-commit must fail.
	if _, err := st.CommitCoordination(store.CommitRequest{
		ThreadID:     th.Thread.ThreadID,
		ActorSession: "sess-b",
		Agreed:       true,
	}); err == nil {
		t.Fatal("expected single-party rubber-stamp commit rejected")
	}
	// Target posts round 2, then 2-party agreement succeeds.
	if _, err := st.ReplyCoordination(th.Thread.ThreadID, "sess-a", "accept", 0, json.RawMessage(`{"ok":true}`), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CommitCoordination(store.CommitRequest{
		ThreadID:     th.Thread.ThreadID,
		ActorSession: "sess-a",
		Agreed:       true,
	}); err != nil {
		t.Fatal(err)
	}
	out, err = HandlePreToolUseWithStore(context.Background(), st, HookInput{
		ConversationID: "sess-b",
		Cwd:            wtB,
		ToolCall: ToolCallInput{
			Name: "edit_file",
			Args: json.RawMessage(`{"Path":"` + filepath.Join(wtB, "claimed.go") + `"}`),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "allow" {
		t.Fatalf("expected allow after agreed coordination, got %s (err=%v)", string(out), err)
	}

	// Stalled sibling (RUN_STATE_IDLE + heartbeat > 15m ago) must NOT block a third session (sess-c),
	// and MUST appear as a stalled warning in PreInvocation.
	t.Setenv("COORD_STALLED_MINUTES", "15")
	oldTS := time.Now().UTC().Add(-30 * time.Minute).Format("2006-01-02T15:04:05.000000000Z")
	if err := st.UpdateSessionRuntimeState("sess-a", "", "RUN_STATE_IDLE", time.Now().UTC().Add(-30*time.Minute)); err != nil {
		t.Fatal(err)
	}
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`UPDATE sessions SET heartbeat_at = ? WHERE session_id = 'sess-a'`, oldTS); err != nil {
		_ = rawDB.Close()
		t.Fatal(err)
	}
	_ = rawDB.Close()

	out, err = HandlePreToolUseWithStore(context.Background(), st, HookInput{
		ConversationID: "sess-c",
		Cwd:            wtB,
		ToolCall: ToolCallInput{
			Name: "edit_file",
			Args: json.RawMessage(`{"Path":"` + filepath.Join(wtB, "claimed.go") + `"}`),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "allow" {
		t.Fatalf("expected allow against stalled sibling, got %s (err=%v)", string(out), err)
	}

	preOut, err := HandlePreInvocation(context.Background(), st, HookInput{
		ConversationID:        "sess-c",
		Cwd:                   wtB,
		ArtifactDirectoryPath: t.TempDir(),
		InvocationNum:         0,
	})
	if err != nil || !strings.Contains(string(preOut), "정지(stalled) 의심") {
		t.Fatalf("expected stalled sibling warning in PreInvocation, got %s (err=%v)", string(preOut), err)
	}

	// Done sibling also never blocks sess-c.
	_, err = st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-done",
		RepoRoot:     repoRoot,
		WorktreePath: canonicalWT(wtA),
		Branch:       "feat/done",
		Status:       model.StatusDone,
		ClaimedPaths: []string{"done.go"},
	})
	if err != nil {
		t.Fatal(err)
	}
	out, err = HandlePreToolUseWithStore(context.Background(), st, HookInput{
		ConversationID: "sess-c",
		Cwd:            wtB,
		ToolCall: ToolCallInput{
			Name: "edit_file",
			Args: json.RawMessage(`{"Path":"` + filepath.Join(wtB, "done.go") + `"}`),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "allow" {
		t.Fatalf("expected allow against done sibling, got %s (err=%v)", string(out), err)
	}
}

func TestHandlePostToolUseAttributesChildSubagent(t *testing.T) {
	st := openTestStore(t)
	repo := initTempRepo(t)
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "root-parent")

	if _, err := HandlePostToolUse(context.Background(), st, HookInput{
		ConversationID: "child-worker",
		Cwd:            repo,
		ToolCall: ToolCallInput{
			Name: "write_file",
			Args: json.RawMessage(`{"Path":"` + filepath.Join(repo, "sub.go") + `"}`),
		},
	}); err != nil {
		t.Fatal(err)
	}
	rec, err := st.GetSession("root-parent")
	if err != nil {
		t.Fatalf("expected root-parent session created: %v", err)
	}
	if rec.Status != model.StatusImplementing || len(rec.TouchedPaths) != 1 || rec.TouchedPaths[0] != "sub.go" {
		t.Fatalf("unexpected root-parent record: %+v", rec)
	}
}

func TestHandlePreToolUseCommandGuard(t *testing.T) {
	st := openTestStore(t)
	repo := initTempRepo(t)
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
	if err := os.WriteFile(filepath.Join(repo, "shared.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "shared.go")
	runGit("commit", "-m", "add shared")

	repoRoot, wtPath, _, _, _, ok := reconcile.ResolveGitInfo(context.Background(), repo)
	if !ok {
		t.Fatal("ResolveGitInfo failed")
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sib-1",
		RepoRoot:     repoRoot,
		WorktreePath: "/other/wt",
		Branch:       "feat/sib",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"shared.go"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "self-1",
		RepoRoot:     repoRoot,
		WorktreePath: wtPath,
		Branch:       "main",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}

	// Unrelated command allowed.
	out, err := HandlePreToolUseWithStore(context.Background(), st, HookInput{
		ConversationID: "self-1",
		Cwd:            repo,
		ToolCall: ToolCallInput{
			Name: "run_command",
			Args: json.RawMessage(`{"CommandLine":"go test ./..."}`),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var dec decisionOutput
	if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "allow" {
		t.Fatalf("expected allow for go test, got %s (err=%v)", string(out), err)
	}

	// Modify shared.go and attempt chained `git add shared.go && git commit -m wip` -> deny.
	if err := os.WriteFile(filepath.Join(repo, "shared.go"), []byte("package main // edit\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err = HandlePreToolUseWithStore(context.Background(), st, HookInput{
		ConversationID: "self-1",
		Cwd:            repo,
		ToolCall: ToolCallInput{
			Name: "run_command",
			Args: json.RawMessage(`{"CommandLine":"git add shared.go && git commit -m wip"}`),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "deny" {
		t.Fatalf("expected deny for overlapping git commit, got %s (err=%v)", string(out), err)
	}
}

func TestHandlePreInvocationMidTurn(t *testing.T) {
	st := openTestStore(t)
	repo := initTempRepo(t)
	artDir := t.TempDir()

	if _, err := st.AddOverseerNote("sess-mid", "중간 점검 메모"); err != nil {
		t.Fatal(err)
	}
	// Invocation 1 -> silent {}.
	out1, err := HandlePreInvocation(context.Background(), st, HookInput{
		ConversationID:        "sess-mid",
		Cwd:                   repo,
		ArtifactDirectoryPath: artDir,
		InvocationNum:         1,
	})
	if err != nil || string(out1) != "{}" {
		t.Fatalf("expected {} on invocation 1, got %s (err=%v)", string(out1), err)
	}
	// Invocation 5 -> refreshes heartbeat and delivers Overseer note.
	out5, err := HandlePreInvocation(context.Background(), st, HookInput{
		ConversationID:        "sess-mid",
		Cwd:                   repo,
		ArtifactDirectoryPath: artDir,
		InvocationNum:         5,
	})
	if err != nil || !strings.Contains(string(out5), "중간 점검 메모") {
		t.Fatalf("expected overseer note on invocation 5, got %s (err=%v)", string(out5), err)
	}
}

func TestConfiguredProtectedPaths(t *testing.T) {
	st := openTestStore(t)
	repo := initTempRepo(t)
	t.Setenv("COORD_PROTECTED_PATHS", "")

	// Default (unset): nothing is hardcoded-blocked.
	res, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, "AGENTS.md"), repo, "s1")
	if err != nil || !res.Allowed {
		t.Fatalf("expected AGENTS.md allowed when COORD_PROTECTED_PATHS is unset, got %+v err=%v", res, err)
	}

	// Configured protected paths block edit_file, git add, and shell redirects.
	t.Setenv("COORD_PROTECTED_PATHS", "AGENTS.md,db/migrations")
	for _, f := range []string{"AGENTS.md", "db/migrations/00001_init.sql"} {
		res, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, f), repo, "s1")
		if err != nil || res.Allowed || len(res.Blocked) == 0 || res.Blocked[0].Source != "protected_path" {
			t.Fatalf("expected protected_path edit block for %s, got %+v err=%v", f, res, err)
		}
		cmdRes, checked, err := CheckCommandGuard(context.Background(), st, "git add "+f, repo, "s1")
		if err != nil || !checked || cmdRes.Allowed || len(cmdRes.Blocked) == 0 || cmdRes.Blocked[0].Source != "protected_path" {
			t.Fatalf("expected protected_path git add block for %s, got %+v checked=%v err=%v", f, cmdRes, checked, err)
		}
	}
	if err := os.WriteFile(filepath.Join(repo, "AGENTS.md"), []byte("dirty\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	otherDir := t.TempDir()
	for _, cmd := range []string{
		"git add -Au",
		"git stage AGENTS.md",
		"(cd " + repo + " && git add -A)",
		"echo hacked > AGENTS.md",
		"echo hacked | tee AGENTS.md",
		"rm -f AGENTS.md",
	} {
		cwd := repo
		if strings.HasPrefix(cmd, "(cd ") {
			cwd = otherDir
		}
		r, checked, err := CheckCommandGuard(context.Background(), st, cmd, cwd, "s1")
		if err != nil || !checked || r.Allowed {
			t.Fatalf("expected protected_path bypass %q blocked, got %+v checked=%v err=%v", cmd, r, checked, err)
		}
	}
	okRes, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, "src/app.go"), repo, "s1")
	if err != nil || !okRes.Allowed {
		t.Fatalf("expected unrelated file allowed, got %+v err=%v", okRes, err)
	}
}

func TestKernelPreToolUseKillSwitch(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)

	// Trigger LEVEL_2 kill switch: mutations denied fail-closed, read-only coord_* allowed.
	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pol.TriggerKill(ctx, 2, "test freeze", "test"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []ToolCallInput{
		{Name: "edit_file", Args: json.RawMessage(`{"Path":"` + filepath.Join(repo, "README.md") + `","Replacement":"x"}`)},
		{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"echo hi"}`)},
		{Name: "coord_register_session", Args: json.RawMessage(`{"session_id":"sess-ticket-1"}`)},
	} {
		out, err := HandlePreToolUseWithStore(ctx, st, HookInput{ConversationID: "sess-ticket-1", Cwd: repo, ToolCall: tc})
		if err != nil {
			t.Fatal(err)
		}
		var dec decisionOutput
		if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "deny" {
			t.Fatalf("expected deny under LEVEL_2 for %s, got %s err=%v", tc.Name, string(out), err)
		}
	}
	roOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "sess-ticket-1",
		Cwd:            repo,
		ToolCall:       ToolCallInput{Name: "coord_list_active_sessions", Args: json.RawMessage(`{}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	var dec decisionOutput
	if err := json.Unmarshal(roOut, &dec); err != nil || dec.Decision != "allow" {
		t.Fatalf("expected read-only coord_list_active_sessions allowed under LEVEL_2, got %s err=%v", string(roOut), err)
	}
}

func TestKernelPreToolUseHypervisorOptInAndSharedWorktree(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)

	// Default interactive mode (opt-in unset): AST Hypervisor does NOT block Tier 3 commands.
	t.Setenv("COORD_HYPERVISOR_ENFORCE", "")
	t.Setenv("COORD_SWARM_BOT", "")
	for _, cmd := range []string{
		"ssh prod@example.com rm -rf /var/data",
		"echo $(date)",
		"git push origin main",
	} {
		allowOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{
			ConversationID: "sess-hyp",
			Cwd:            repo,
			ToolCall:       ToolCallInput{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"` + cmd + `"}`)},
		})
		if err != nil {
			t.Fatal(err)
		}
		var allowDec decisionOutput
		if err := json.Unmarshal(allowOut, &allowDec); err != nil || allowDec.Decision != "allow" {
			t.Fatalf("expected interactive default allow for %q, got %s err=%v", cmd, string(allowOut), err)
		}
	}

	// Strict mode (COORD_HYPERVISOR_ENFORCE=1): Tier 3 denied AND queues a visible DecisionCard.
	t.Setenv("COORD_HYPERVISOR_ENFORCE", "1")
	out, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "sess-hyp",
		Cwd:            repo,
		ToolCall:       ToolCallInput{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"ssh prod@example.com rm -rf /var/data"}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	var dec decisionOutput
	if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "deny" || !strings.Contains(dec.Reason, "coord-broker exec") || !strings.Contains(dec.Reason, "dec-") {
		t.Fatalf("expected Tier 3 hypervisor deny with decision card id and coord-broker exec, got %s err=%v", string(out), err)
	}
	var pendingCount int
	if err := st.DB().QueryRow(`SELECT COUNT(*) FROM decision_queue WHERE kind = 'L3_MUTATION_APPROVAL' AND status = 'pending'`).Scan(&pendingCount); err != nil || pendingCount != 1 {
		t.Fatalf("expected 1 pending L3_MUTATION_APPROVAL decision card, got count=%d err=%v", pendingCount, err)
	}

	// Shared Antigravity worktree parent/subagent co-editing is allowed (no self-block).
	if !isSharedAntigravityWorktree("/home/user/.gemini/antigravity/worktrees/app/task1", "/home/user/.gemini/antigravity/worktrees/app/task1") {
		t.Fatal("expected identical .gemini/antigravity/worktrees path recognized as shared")
	}
	if isSharedAntigravityWorktree("/home/user/.gemini/antigravity/worktrees/app/task1", "/home/user/.gemini/antigravity/worktrees/app/task2") {
		t.Fatal("expected different .gemini/antigravity/worktrees paths NOT treated as shared")
	}
	if isSharedAntigravityWorktree("/home/user/workspace/app", "/home/user/workspace/app") {
		t.Fatal("expected regular repo root NOT treated as shared antigravity worktree")
	}
}

func TestKernelHypervisorReadOnlySSHAndApprovalLoop(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)
	t.Setenv("COORD_HYPERVISOR_ENFORCE", "1")
	t.Setenv("COORD_SWARM_BOT", "")

	// 1. Read-only SSH inspection is allowed even in strict hypervisor mode.
	roOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "sess-ssh",
		Cwd:            repo,
		ToolCall:       ToolCallInput{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"ssh staging-1 \"systemctl status app-service\""}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	var dec decisionOutput
	if err := json.Unmarshal(roOut, &dec); err != nil || dec.Decision != "allow" {
		t.Fatalf("expected read-only SSH allowed under strict mode, got %s err=%v", string(roOut), err)
	}

	// 2. Mutating SSH is denied and queues a single deduplicated L3_MUTATION_APPROVAL card.
	mutCall := ToolCallInput{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"ssh staging-1 \"systemctl restart app-service\""}`)}
	d1, err := HandlePreToolUseWithStore(ctx, st, HookInput{ConversationID: "sess-ssh", Cwd: repo, ToolCall: mutCall})
	if err != nil {
		t.Fatal(err)
	}
	dec = decisionOutput{}
	if err := json.Unmarshal(d1, &dec); err != nil || dec.Decision != "deny" || !strings.Contains(dec.Reason, "dec-") {
		t.Fatalf("expected mutating SSH denied with decision card, got %s err=%v", string(d1), err)
	}
	d2, err := HandlePreToolUseWithStore(ctx, st, HookInput{ConversationID: "sess-ssh", Cwd: repo, ToolCall: mutCall})
	if err != nil {
		t.Fatal(err)
	}
	var dec2 decisionOutput
	if err := json.Unmarshal(d2, &dec2); err != nil || dec2.Decision != "deny" {
		t.Fatalf("expected 2nd mutating SSH denied, got %s err=%v", string(d2), err)
	}
	var pendingCount int
	var decID, astHash string
	if err := st.DB().QueryRow(`SELECT COUNT(*), MAX(decision_id), MAX(diff_tree_hash) FROM decision_queue WHERE kind = 'L3_MUTATION_APPROVAL' AND status = 'pending' AND session_id = 'sess-ssh'`).Scan(&pendingCount, &decID, &astHash); err != nil || pendingCount != 1 {
		t.Fatalf("expected exactly 1 deduplicated pending card, got count=%d id=%q err=%v", pendingCount, decID, err)
	}

	// 3. Approve via local Control Room UI path (LocalHumanUI: true, no operator key configured).
	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pol.ResolveDecision(ctx, policy.ResolveDecisionRequest{
		DecisionID:           decID,
		Status:               "approved",
		ExpectedDiffTreeHash: astHash,
		Note:                 "approved restart",
		LocalHumanUI:         true,
	}); err != nil {
		t.Fatalf("local human approval failed: %v", err)
	}

	// 4. First retry consumes the single-use approval and is ALLOWED.
	allowOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{ConversationID: "sess-ssh", Cwd: repo, ToolCall: mutCall})
	if err != nil {
		t.Fatal(err)
	}
	dec = decisionOutput{}
	if err := json.Unmarshal(allowOut, &dec); err != nil || dec.Decision != "allow" {
		t.Fatalf("expected approved mutating SSH allowed once, got %s err=%v", string(allowOut), err)
	}
	var statusAfter string
	if err := st.DB().QueryRow(`SELECT status FROM decision_queue WHERE decision_id = ?`, decID).Scan(&statusAfter); err != nil || statusAfter != "consumed" {
		t.Fatalf("expected decision marked consumed, got %q err=%v", statusAfter, err)
	}

	// 5. Replay MUST be denied again.
	replayOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{ConversationID: "sess-ssh", Cwd: repo, ToolCall: mutCall})
	if err != nil {
		t.Fatal(err)
	}
	dec = decisionOutput{}
	if err := json.Unmarshal(replayOut, &dec); err != nil || dec.Decision != "deny" {
		t.Fatalf("expected replay denied after consumption, got %s err=%v", string(replayOut), err)
	}

	// 6. CONSTITUTION_AMENDMENT MUST still require operator Ed25519 signature even with LocalHumanUI: true.
	constCard, err := pol.CreateDecision(ctx, model.DecisionCard{
		Kind:    "CONSTITUTION_AMENDMENT",
		Tier:    "L3",
		RepoUID: repo,
		Title:   "Amend Tier-0",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pol.ResolveDecision(ctx, policy.ResolveDecisionRequest{
		DecisionID:   constCard.DecisionID,
		Status:       "approved",
		LocalHumanUI: true,
	}); err == nil {
		t.Fatal("expected CONSTITUTION_AMENDMENT to reject unsigned LocalHumanUI approval")
	}
}
