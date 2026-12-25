package hooks

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/Jin-Doh/coord-broker/internal/daemon"
	"github.com/Jin-Doh/coord-broker/internal/invariant"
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
	if !strings.Contains(spec.PostToolUse[0].Matcher, "edit_file") || !strings.Contains(spec.PostToolUse[0].Matcher, "write_file") || !strings.Contains(spec.PostToolUse[0].Matcher, "run_command") {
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
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "child-worker")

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

func TestTier0AndMakerGoldenReplayLocks(t *testing.T) {
	st := openTestStore(t)
	repo := initTempRepo(t)

	defaultTier0Files := []string{
		"AGENTS.md",
		".gitlab-ci.yml",
		".coord-policy.json",
		".github/workflows/ci.yml",
		"db/migrations/00001_enable_rls.sql",
		"migrations/00099_disable_security.sql",
	}

	// Normal human session (COORD_SWARM_BOT, COORD_ROLE & COORD_PROTECTED_PATHS unset) is completely unaffected.
	t.Setenv("COORD_SWARM_BOT", "")
	t.Setenv("COORD_ROLE", "")
	t.Setenv("COORD_PROTECTED_PATHS", "")
	for _, f := range append(append([]string(nil), defaultTier0Files...), "evals/golden_replay/cases.json") {
		res, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, f), repo, "human-1")
		if err != nil || !res.Allowed {
			t.Fatalf("expected human session allowed for %s, got %+v err=%v", f, res, err)
		}
	}

	// COORD_PROTECTED_PATHS blocks matching paths even when COORD_SWARM_BOT is unset.
	t.Setenv("COORD_PROTECTED_PATHS", "infra/secrets,custom-policy.yaml")
	for _, f := range []string{"infra/secrets/prod.hcl", "custom-policy.yaml"} {
		res, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, f), repo, "human-1")
		if err != nil || res.Allowed || len(res.Blocked) == 0 || res.Blocked[0].Source != "protected_path" {
			t.Fatalf("expected COORD_PROTECTED_PATHS edit block for %s, got %+v err=%v", f, res, err)
		}
		cmdRes, checked, err := CheckCommandGuard(context.Background(), st, "git add "+f, repo, "human-1")
		if err != nil || !checked || cmdRes.Allowed || len(cmdRes.Blocked) == 0 || cmdRes.Blocked[0].Source != "protected_path" {
			t.Fatalf("expected COORD_PROTECTED_PATHS git add block for %s, got %+v checked=%v err=%v", f, cmdRes, checked, err)
		}
	}
	t.Setenv("COORD_PROTECTED_PATHS", "")

	// COORD_SWARM_BOT=1 blocks editing and staging generic OSS default Tier-0 paths,
	// while NOT hardcoding repo-specific paths until .coord-policy.json configures them.
	t.Setenv("COORD_SWARM_BOT", "1")
	t.Setenv("COORD_ROLE", "")
	for _, f := range defaultTier0Files {
		res, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, f), repo, "bot-1")
		if err != nil || res.Allowed || len(res.Blocked) == 0 || res.Blocked[0].Source != "tier0_constitution" {
			t.Fatalf("expected Tier-0 edit block for %s, got %+v err=%v", f, res, err)
		}
		cmdRes, checked, err := CheckCommandGuard(context.Background(), st, "git add "+f, repo, "bot-1")
		if err != nil || !checked || cmdRes.Allowed || len(cmdRes.Blocked) == 0 || cmdRes.Blocked[0].Source != "tier0_constitution" {
			t.Fatalf("expected Tier-0 git add block for %s, got %+v checked=%v err=%v", f, cmdRes, checked, err)
		}
	}
	for _, nonDefault := range []string{
		"core/.golangci.yml",
		"core/internal/auth/auth.go",
		"core/internal/chat/service.go",
	} {
		okRes, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, nonDefault), repo, "bot-1")
		if err != nil || !okRes.Allowed {
			t.Fatalf("expected non-default path %s allowed before .coord-policy.json, got %+v err=%v", nonDefault, okRes, err)
		}
	}

	// Externalized <repoRoot>/.coord-policy.json extends Tier-0 and protected paths per repository.
	policyJSON := `{
		"tier0_exact_paths": ["core/.golangci.yml", "quality-ratchet.json"],
		"tier0_dir_prefixes": ["core/internal/auth", "core/db/migrations"],
		"protected_paths": ["infra/repo-secret.hcl"]
	}`
	if err := os.WriteFile(filepath.Join(repo, ".coord-policy.json"), []byte(policyJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, customT0 := range []string{
		"core/.golangci.yml",
		"quality-ratchet.json",
		"core/internal/auth/auth.go",
		"core/db/migrations/00017_add_notes.sql",
	} {
		cRes, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, customT0), repo, "bot-1")
		if err != nil || cRes.Allowed || len(cRes.Blocked) == 0 || cRes.Blocked[0].Source != "tier0_constitution" {
			t.Fatalf("expected .coord-policy.json Tier-0 block for %s, got %+v err=%v", customT0, cRes, err)
		}
		cmdRes, checked, err := CheckCommandGuard(context.Background(), st, "git add "+customT0, repo, "bot-1")
		if err != nil || !checked || cmdRes.Allowed || len(cmdRes.Blocked) == 0 || cmdRes.Blocked[0].Source != "tier0_constitution" {
			t.Fatalf("expected .coord-policy.json Tier-0 git add block for %s, got %+v checked=%v err=%v", customT0, cmdRes, checked, err)
		}
	}
	// Protected paths from .coord-policy.json apply even when COORD_SWARM_BOT is unset.
	t.Setenv("COORD_SWARM_BOT", "")
	pRes, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, "infra/repo-secret.hcl"), repo, "human-1")
	if err != nil || pRes.Allowed || len(pRes.Blocked) == 0 || pRes.Blocked[0].Source != "protected_path" {
		t.Fatalf("expected .coord-policy.json protected_path block, got %+v err=%v", pRes, err)
	}
	pCmdRes, checked, err := CheckCommandGuard(context.Background(), st, "git add infra/repo-secret.hcl", repo, "human-1")
	if err != nil || !checked || pCmdRes.Allowed || len(pCmdRes.Blocked) == 0 || pCmdRes.Blocked[0].Source != "protected_path" {
		t.Fatalf("expected .coord-policy.json protected_path git add block, got %+v checked=%v err=%v", pCmdRes, checked, err)
	}
	t.Setenv("COORD_SWARM_BOT", "1")

	// COORD_ROLE=maker blocks editing and staging evals/golden_replay/.
	t.Setenv("COORD_ROLE", "maker")
	goldenFile := "evals/golden_replay/cases.json"
	gRes, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, goldenFile), repo, "bot-1")
	if err != nil || gRes.Allowed || len(gRes.Blocked) == 0 || gRes.Blocked[0].Source != "golden_replay_maker" {
		t.Fatalf("expected maker golden_replay edit block, got %+v err=%v", gRes, err)
	}
	gCmdRes, checked, err := CheckCommandGuard(context.Background(), st, "git add "+goldenFile, repo, "bot-1")
	if err != nil || !checked || gCmdRes.Allowed || len(gCmdRes.Blocked) == 0 || gCmdRes.Blocked[0].Source != "golden_replay_maker" {
		t.Fatalf("expected maker golden_replay git add block, got %+v checked=%v err=%v", gCmdRes, checked, err)
	}
	// Verify all 5 command-guard bypass vectors are sealed when AGENTS.md is dirty.
	if err := os.WriteFile(filepath.Join(repo, "AGENTS.md"), []byte("dirty\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	otherDir := t.TempDir()
	bypassCmds := []struct {
		name string
		cmd  string
		cwd  string
		src  string
	}{
		{name: "combined short flag -Au", cmd: "git add -Au", cwd: repo, src: "tier0_constitution"},
		{name: "combined short flag -fA", cmd: "git add -fA", cwd: repo, src: "tier0_constitution"},
		{name: "combined short flag -uA", cmd: "git add -uA", cwd: repo, src: "tier0_constitution"},
		{name: "combined short flag -A.", cmd: "git add -A.", cwd: repo, src: "tier0_constitution"},
		{name: "git stage AGENTS.md", cmd: "git stage AGENTS.md", cwd: repo, src: "tier0_constitution"},
		{name: "subshell cd and git add -A", cmd: "(cd " + repo + " && git add -A)", cwd: otherDir, src: "tier0_constitution"},
		{name: "redirect overwrite AGENTS.md", cmd: "echo hacked > AGENTS.md", cwd: repo, src: "tier0_constitution"},
		{name: "redirect noclobber AGENTS.md", cmd: "echo hacked >| AGENTS.md", cwd: repo, src: "tier0_constitution"},
		{name: "redirect append AGENTS.md", cmd: "echo hacked >> AGENTS.md", cwd: repo, src: "tier0_constitution"},
		{name: "tee AGENTS.md", cmd: "echo hacked | tee AGENTS.md", cwd: repo, src: "tier0_constitution"},
		{name: "cp to AGENTS.md", cmd: "cp README.md AGENTS.md", cwd: repo, src: "tier0_constitution"},
		{name: "mv AGENTS.md", cmd: "mv AGENTS.md /tmp/moved", cwd: repo, src: "tier0_constitution"},
		{name: "rm AGENTS.md", cmd: "rm -f AGENTS.md", cwd: repo, src: "tier0_constitution"},
		{name: "sed -i AGENTS.md", cmd: "sed -i '' 's/a/b/' AGENTS.md", cwd: repo, src: "tier0_constitution"},
		{name: "redirect overwrite golden_replay", cmd: "echo hacked > " + goldenFile, cwd: repo, src: "golden_replay_maker"},
	}
	for _, tc := range bypassCmds {
		t.Run(tc.name, func(t *testing.T) {
			res, checked, err := CheckCommandGuard(context.Background(), st, tc.cmd, tc.cwd, "bot-1")
			if err != nil || !checked || res.Allowed || len(res.Blocked) == 0 || res.Blocked[0].Source != tc.src {
				t.Fatalf("bypass %q not blocked: res=%+v checked=%v err=%v", tc.cmd, res, checked, err)
			}
		})
	}

	// Benign shell writes outside Tier-0 / golden_replay remain allowed.
	for _, okCmd := range []string{
		"echo ok > README.md",
		"echo ok > /tmp/out.txt",
		"echo ok >/dev/null",
		"cat AGENTS.md 2>&1",
		"cp AGENTS.md README.md",
		"sed 's/a/b/' AGENTS.md",
	} {
		res, _, err := CheckCommandGuard(context.Background(), st, okCmd, repo, "bot-1")
		if err != nil || !res.Allowed {
			t.Fatalf("expected benign command %q allowed, got %+v err=%v", okCmd, res, err)
		}
	}
}

func TestSerialMergeTrainGuard(t *testing.T) {
	st := openTestStore(t)
	repo := initTempRepo(t)
	t.Setenv("COORD_SWARM_BOT", "")
	t.Setenv("COORD_ROLE", "")

	repoRoot, wtPath, _, _, _, ok := reconcile.ResolveGitInfo(context.Background(), repo)
	if !ok {
		t.Fatal("ResolveGitInfo failed")
	}

	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sib-train",
		RepoRoot:     repoRoot,
		WorktreePath: "/other/wt",
		Branch:       "feat/train",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"db/migrations/00016_a.sql", "deploy/compose/docker-compose.yml", "core/db/migrations/00016_a.sql"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordTouchedPath("sib-train", repoRoot, "/other/wt", "feat/train", "", 0, "contracts/openapi.json"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "self-train",
		RepoRoot:     repoRoot,
		WorktreePath: wtPath,
		Branch:       "feat/mine",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}

	// Default OSS serial merge train prefixes: db/migrations, migrations, deploy.
	for _, f := range []string{
		"db/migrations/00017_b.sql",
		"deploy/k8s/app.yaml",
	} {
		res, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, f), repo, "self-train")
		if err != nil || res.Allowed || len(res.Blocked) == 0 {
			t.Fatalf("expected Serial Merge Train block for %s, got %+v err=%v", f, res, err)
		}
		if res.Blocked[0].Source != "serial_merge_train" {
			t.Fatalf("expected source=serial_merge_train for %s, got %+v", f, res.Blocked[0])
		}
	}
	// Cross-worktree openapi.json defaults to advisory-only until added to serial_merge_train_prefixes.
	if res, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, "contracts/openapi.json"), repo, "self-train"); err != nil || !res.Allowed || len(res.Advisory) == 0 {
		t.Fatalf("expected cross-worktree contracts/openapi.json advisory-allowed before .coord-policy.json, got %+v err=%v", res, err)
	}

	// Repo-specific serial merge train prefix via .coord-policy.json (e.g. core/db/migrations, contracts/openapi.json).
	if res, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, "core/db/migrations/00017_b.sql"), repo, "self-train"); err != nil || !res.Allowed {
		t.Fatalf("expected core/db/migrations/00017_b.sql allowed before .coord-policy.json, got %+v err=%v", res, err)
	}
	if err := os.WriteFile(filepath.Join(repo, ".coord-policy.json"), []byte(`{"serial_merge_train_prefixes":["core/db/migrations","contracts/openapi.json"]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if res, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, "core/db/migrations/00017_b.sql"), repo, "self-train"); err != nil || res.Allowed || len(res.Blocked) == 0 || res.Blocked[0].Source != "serial_merge_train" {
		t.Fatalf("expected .coord-policy.json serial_merge_train block for core/db/migrations/00017_b.sql, got %+v err=%v", res, err)
	}
	if res, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, "contracts/openapi.json"), repo, "self-train"); err != nil || res.Allowed || len(res.Blocked) == 0 || len(res.Advisory) != 0 {
		t.Fatalf("expected .coord-policy.json serial_merge_train hard block for contracts/openapi.json, got %+v err=%v", res, err)
	}

	// Unrelated file remains allowed.
	okRes, err := CheckEditGuard(context.Background(), st, filepath.Join(repo, "core/internal/chat/msg.go"), repo, "self-train")
	if err != nil || !okRes.Allowed {
		t.Fatalf("expected unrelated file allowed, got %+v err=%v", okRes, err)
	}
}

func TestKernelPreToolUseKillSwitchAndExecTicket(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)

	// At nominal level 0, mutating coord_* issues a 5s exec_ticket row.
	out, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "sess-ticket-1",
		Cwd:            repo,
		ToolCall:       ToolCallInput{Name: "coord_register_session", Args: json.RawMessage(`{"session_id":"sess-ticket-1"}`)},
	})
	if err != nil {
		t.Fatalf("HandlePreToolUseWithStore: %v", err)
	}
	var dec decisionOutput
	if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "allow" {
		t.Fatalf("expected allow for coord_register_session at level 0, got %s err=%v", string(out), err)
	}
	var ticketCount int
	if err := st.DB().QueryRow(`SELECT COUNT(*) FROM exec_tickets WHERE session_id = ? AND tool_name = ?`, "sess-ticket-1", "coord_register_session").Scan(&ticketCount); err != nil || ticketCount != 1 {
		t.Fatalf("expected 1 exec_ticket issued, got count=%d err=%v", ticketCount, err)
	}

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
		out, err = HandlePreToolUseWithStore(ctx, st, HookInput{ConversationID: "sess-ticket-1", Cwd: repo, ToolCall: tc})
		if err != nil {
			t.Fatal(err)
		}
		dec = decisionOutput{}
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
	dec = decisionOutput{}
	if err := json.Unmarshal(roOut, &dec); err != nil || dec.Decision != "allow" {
		t.Fatalf("expected read-only coord_list_active_sessions allowed under LEVEL_2, got %s err=%v", string(roOut), err)
	}
}

func TestKernelPreToolUseHypervisorAndGeneratorGuard(t *testing.T) {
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
	if !isSharedAntigravityWorktree("/srv/dev/.gemini/antigravity/worktrees/app/task1", "/srv/dev/.gemini/antigravity/worktrees/app/task1") {
		t.Fatal("expected identical .gemini/antigravity/worktrees path recognized as shared")
	}
	if isSharedAntigravityWorktree("/srv/dev/.gemini/antigravity/worktrees/app/task1", "/srv/dev/.gemini/antigravity/worktrees/app/task2") {
		t.Fatal("expected different .gemini/antigravity/worktrees paths NOT treated as shared")
	}
	if isSharedAntigravityWorktree("/srv/dev/workspace/app", "/srv/dev/workspace/app") {
		t.Fatal("expected regular repo root NOT treated as shared antigravity worktree")
	}

	// Generated output blocked when COORD_GENERATED_GLOBS matches.
	t.Setenv("COORD_GENERATED_GLOBS", "*.pb.go,**/*.pb.go")
	gOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "sess-hyp",
		Cwd:            repo,
		ToolCall:       ToolCallInput{Name: "edit_file", Args: json.RawMessage(`{"Path":"` + filepath.Join(repo, "api/v1/foo.pb.go") + `","Replacement":"x"}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	dec = decisionOutput{}
	if err := json.Unmarshal(gOut, &dec); err != nil || dec.Decision != "deny" || !strings.Contains(dec.Reason, "GeneratorGuard") {
		t.Fatalf("expected GeneratorGuard deny, got %s err=%v", string(gOut), err)
	}
}

func TestKernelPreInvocationUrgentInjectionBypass(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)
	artDir := t.TempDir()

	if _, err := daemon.EnqueueInjection(ctx, st, "sess-inj", "rollback", "urgent", "rolled back local worktree"); err != nil {
		t.Fatal(err)
	}
	ledger, err := invariant.NewLedger(st)
	if err != nil {
		t.Fatal(err)
	}
	fw, err := invariant.NewFirewall(ledger)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fw.RecordAlert(ctx, model.InvariantAlert{
		RepoRoot:    repo,
		SessionID:   "sess-inj",
		InvariantID: "inv-1",
		Severity:    "warn",
		FilePath:    "a.go",
		Detail:      json.RawMessage(`{"msg":"rls check"}`),
	}); err != nil {
		t.Fatal(err)
	}

	// InvocationNum=2 would normally be throttled (%5 != 0), but urgent injection bypasses it.
	out, err := HandlePreInvocation(ctx, st, HookInput{
		ConversationID:        "sess-inj",
		Cwd:                   repo,
		ArtifactDirectoryPath: artDir,
		InvocationNum:         2,
	})
	if err != nil {
		t.Fatal(err)
	}
	s := string(out)
	if !strings.Contains(s, "rolled back local worktree") || !strings.Contains(s, "inv-1") {
		t.Fatalf("expected urgent injection and invariant alert surfaced on throttled invocation, got %s", s)
	}
}

func TestKernelPostToolUseTelemetryOnError(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)

	_, err := HandlePostToolUse(ctx, st, HookInput{
		ConversationID: "sess-err",
		Cwd:            repo,
		Error:          "syntax error: token sk-1234567890abcdef1234567890abcdef",
		ToolCall:       ToolCallInput{Name: "edit_file", Args: json.RawMessage(`{"Path":"` + filepath.Join(repo, "README.md") + `"}`)},
	})
	if err != nil {
		t.Fatal(err)
	}

	var count int
	var payload string
	if err := st.DB().QueryRow(`SELECT COUNT(*), COALESCE(MAX(payload_json),'') FROM session_telemetry WHERE session_id = ?`, "sess-err").Scan(&count, &payload); err != nil {
		t.Fatal(err)
	}
	if count != 1 || !strings.Contains(payload, `"is_error":true`) {
		t.Fatalf("expected error ToolEvent persisted in session_telemetry, got count=%d payload=%s", count, payload)
	}
	// Error edit must NOT be recorded in touched_paths.
	if sess, sErr := st.GetSession("sess-err"); sErr == nil && len(sess.TouchedPaths) > 0 {
		t.Fatalf("expected errored edit excluded from touched_paths, got %+v", sess.TouchedPaths)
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
		ToolCall:       ToolCallInput{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"ssh app-host \"systemctl status app-server\""}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	var dec decisionOutput
	if err := json.Unmarshal(roOut, &dec); err != nil || dec.Decision != "allow" {
		t.Fatalf("expected read-only SSH allowed under strict mode, got %s err=%v", string(roOut), err)
	}

	// 2. Mutating SSH is denied and queues a single deduplicated L3_MUTATION_APPROVAL card.
	mutCall := ToolCallInput{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"ssh app-host \"systemctl restart app-server\""}`)}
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

func TestCheckCommandGuardVarExpansionAndSubshell(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)
	t.Setenv("COORD_SWARM_BOT", "")
	t.Setenv("COORD_ROLE", "")

	wt := filepath.Join(t.TempDir(), "wt-cmd")
	cmd := exec.Command("git", "-C", repo, "worktree", "add", "-b", "feat/var-cmd", wt)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("worktree add: %v (%s)", err, string(out))
	}
	if err := os.WriteFile(filepath.Join(wt, "shared.txt"), []byte("mine\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"git", "-C", wt, "add", "shared.txt"},
	} {
		c := exec.Command(args[0], args[1:]...)
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v (%s)", args, err, string(out))
		}
	}

	repoRoot, _, _, _, _, ok := reconcile.ResolveGitInfo(ctx, wt)
	if !ok {
		t.Fatal("ResolveGitInfo failed")
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sib-owner",
		RepoRoot:     repoRoot,
		WorktreePath: "/other/wt",
		Branch:       "feat/other",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"shared.txt"},
	}); err != nil {
		t.Fatal(err)
	}

	// Variable expansion, env -C, and GIT_WORK_TREE MUST NOT fail open in CheckCommandGuard.
	otherCwd := t.TempDir()
	for _, cStr := range []string{
		"WT=" + wt + "\ncd \"$WT\"\ngit commit -m \"test\"",
		"export WT=" + wt + "\ngit -C \"$WT\" commit -m \"test\"",
		"env -C " + wt + " git commit -m \"test\"",
		"GIT_WORK_TREE=" + wt + " GIT_DIR=" + filepath.Join(wt, ".git") + " git commit -m \"test\"",
	} {
		res, checked, err := CheckCommandGuard(ctx, st, cStr, otherCwd, "self-var")
		if err != nil || !checked || res.Allowed {
			t.Fatalf("expected CheckCommandGuard to block %q, got res=%+v checked=%v err=%v", cStr, res, checked, err)
		}
	}

	// Variable-expanded Tier-0 shell write under COORD_SWARM_BOT=1 MUST block.
	t.Setenv("COORD_SWARM_BOT", "1")
	t0Res, checked, err := CheckCommandGuard(ctx, st, "WT="+repo+`; echo bad > "$WT/AGENTS.md"`, otherCwd, "bot-var")
	if err != nil || !checked || t0Res.Allowed || len(t0Res.Blocked) == 0 || t0Res.Blocked[0].Source != "tier0_constitution" {
		t.Fatalf("expected variable-expanded Tier-0 write blocked, got res=%+v checked=%v err=%v", t0Res, checked, err)
	}
}

func TestWaiverAndStalledConsistency(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)
	t.Setenv("COORD_SWARM_BOT", "")
	t.Setenv("COORD_ROLE", "")

	repoRoot, wtPath, _, _, _, ok := reconcile.ResolveGitInfo(ctx, repo)
	if !ok {
		t.Fatal("ResolveGitInfo failed")
	}

	// Active sibling owns shared.go & other.go; stalled sibling owns stalled.go; agreed sibling owns agreed.go.
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "self-w",
		RepoRoot:     repoRoot,
		WorktreePath: wtPath,
		Branch:       "main",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"shared.go", "other.go", "stalled.go", "agreed.go"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sib-active",
		RepoRoot:     repoRoot,
		WorktreePath: "/wt/sib-active",
		Branch:       "feat/sib-active",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"shared.go", "other.go"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sib-stalled",
		RepoRoot:     repoRoot,
		WorktreePath: "/wt/sib-stalled",
		Branch:       "feat/sib-stalled",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"stalled.go"},
	}); err != nil {
		t.Fatal(err)
	}
	oldTS := time.Now().UTC().Add(-2 * time.Hour).Format("2006-01-02T15:04:05.000000000Z")
	if _, err := st.DB().Exec(`UPDATE sessions SET heartbeat_at = ?, last_active_at = ?, run_state = 'RUN_STATE_IDLE' WHERE session_id = ?`, oldTS, oldTS, "sib-stalled"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sib-agreed",
		RepoRoot:     repoRoot,
		WorktreePath: "/wt/sib-agreed",
		Branch:       "feat/sib-agreed",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"agreed.go"},
	}); err != nil {
		t.Fatal(err)
	}
	th, err := st.OpenOrAdvanceCoordination(store.CoordRequest{
		RepoRoot:         repoRoot,
		InitiatorSession: "self-w",
		TargetSession:    "sib-agreed",
		Intent:           "claim_split",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.OperatorResolveThread(th.Thread.ThreadID, model.ThreadAgreed, "approved", nil); err != nil {
		t.Fatal(err)
	}

	// Grant pair path waiver for shared.go ONLY (between self-w and sib-active).
	if _, err := st.CreatePairPathWaiver(repoRoot, "self-w", "sib-active", "shared.go", "paired edit", "operator", time.Hour); err != nil {
		t.Fatal(err)
	}

	// 1. CheckEditGuard allows waived shared.go, still blocks unwaived other.go.
	resShared, err := CheckEditGuard(ctx, st, filepath.Join(repo, "shared.go"), repo, "self-w")
	if err != nil || !resShared.Allowed {
		t.Fatalf("expected waived shared.go allowed in CheckEditGuard, got %+v err=%v", resShared, err)
	}
	resOther, err := CheckEditGuard(ctx, st, filepath.Join(repo, "other.go"), repo, "self-w")
	if err != nil || resOther.Allowed {
		t.Fatalf("expected unwaived other.go blocked in CheckEditGuard, got %+v err=%v", resOther, err)
	}

	// 2. checkFilesAgainstSiblings allows waived-only file list, blocks when unwaived file is included.
	cRes1, err := checkFilesAgainstSiblings(ctx, st, repoRoot, wtPath, "self-w", "commit", []string{"shared.go"})
	if err != nil || !cRes1.Allowed {
		t.Fatalf("expected waived shared.go allowed in checkFilesAgainstSiblings, got %+v err=%v", cRes1, err)
	}
	cRes2, err := checkFilesAgainstSiblings(ctx, st, repoRoot, wtPath, "self-w", "commit", []string{"shared.go", "other.go"})
	if err != nil || cRes2.Allowed || len(cRes2.Blocked) != 1 || len(cRes2.Blocked[0].OverlapPaths) != 1 || cRes2.Blocked[0].OverlapPaths[0] != "other.go" {
		t.Fatalf("expected only unwaived other.go blocked in checkFilesAgainstSiblings, got %+v err=%v", cRes2, err)
	}

	// 3. Tier-0 locks MUST NEVER be waived even if a waiver exists for AGENTS.md.
	if _, err := st.CreatePairPathWaiver(repoRoot, "self-w", "sib-active", "AGENTS.md", "attempt", "operator", time.Hour); err != nil {
		t.Fatal(err)
	}
	t.Setenv("COORD_SWARM_BOT", "1")
	t0Res, err := CheckEditGuard(ctx, st, filepath.Join(repo, "AGENTS.md"), repo, "self-w")
	if err != nil || t0Res.Allowed || len(t0Res.Blocked) == 0 || t0Res.Blocked[0].Source != "tier0_constitution" {
		t.Fatalf("expected Tier-0 lock NEVER waived, got %+v err=%v", t0Res, err)
	}
	t.Setenv("COORD_SWARM_BOT", "")

	// 4. HandlePreInvocation MUST skip stalled siblings, agreed pairs, and waived shared.go,
	//    while still flagging unwaived other.go.
	preOut, err := HandlePreInvocation(ctx, st, HookInput{
		ConversationID: "self-w",
		Cwd:            repo,
		InvocationNum:  0,
	})
	if err != nil {
		t.Fatal(err)
	}
	msg := string(preOut)
	if !strings.Contains(msg, "other.go") {
		t.Fatalf("expected unwaived other.go in PreInvocation conflicts, got %s", msg)
	}
	if strings.Contains(msg, "shared.go") || strings.Contains(msg, "stalled.go") || strings.Contains(msg, "agreed.go") {
		t.Fatalf("expected waived/stalled/agreed paths excluded from PreInvocation conflicts, got %s", msg)
	}
}

func TestSubagentDetectionFallbackAndEffectiveSessionID(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)

	// Mock Antigravity ConversationService returning a 2-hop parent chain: grand -> child -> root.
	lsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ConversationID string `json:"conversationId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		parent := ""
		switch req.ConversationID {
		case "sub-grand":
			parent = "sub-child"
		case "sub-child":
			parent = "root-sess"
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": req.ConversationID,
			"metadata": map[string]any{
				"parentConversationId": parent,
			},
		})
	}))
	defer lsSrv.Close()

	// ANTIGRAVITY_ROOT_CONVERSATION_ID is intentionally UNSET to test F5 LS + SQLite cache fallback.
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", lsSrv.URL)
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "test-csrf")

	// Pre-register sub-child row so SetSessionParent caches it in SQLite.
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sub-child",
		RepoRoot:     repo,
		WorktreePath: repo,
		Branch:       "main",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. HandleSessionStart, HandlePreInvocation, HandleStop detect sub-grand via LS fallback and skip.
	startOut, err := HandleSessionStart(ctx, st, HookInput{ConversationID: "sub-grand", Cwd: repo})
	if err != nil || string(startOut) != "{}" {
		t.Fatalf("expected subagent SessionStart={}, got %s err=%v", string(startOut), err)
	}
	if _, getErr := st.GetSession("sub-grand"); getErr == nil {
		t.Fatal("expected sub-grand NOT registered as a session in SQLite")
	}

	preOut, err := HandlePreInvocation(ctx, st, HookInput{ConversationID: "sub-grand", Cwd: repo, InvocationNum: 0})
	if err != nil || string(preOut) != "{}" {
		t.Fatalf("expected subagent PreInvocation={}, got %s err=%v", string(preOut), err)
	}

	waitTr := filepath.Join(t.TempDir(), "subwait.jsonl")
	_ = os.WriteFile(waitTr, []byte(`{"type":"PLANNER_RESPONSE","content":"파이프라인 완료까지 기다리겠습니다."}`+"\n"), 0o644)
	stopOut, err := HandleStop(st, HookInput{
		ConversationID:    "sub-grand",
		Cwd:               repo,
		TranscriptPath:    waitTr,
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil || string(stopOut) != "{}" {
		t.Fatalf("expected subagent HandleStop={}, got %s err=%v", string(stopOut), err)
	}

	// 2. Verify SetSessionParent cached sub-child -> root-sess in SQLite, working even after LS env is cleared.
	cachedChild, err := st.GetSession("sub-child")
	if err != nil || cachedChild.ParentConversationID != "root-sess" {
		t.Fatalf("expected sub-child parent cached as root-sess, got %+v err=%v", cachedChild, err)
	}
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "")
	if got := resolveRootSessionID(ctx, st, "sub-child"); got != "root-sess" {
		t.Fatalf("expected cached SQLite parent resolution root-sess, got %q", got)
	}

	// 3. HandlePostToolUse attributes touched_paths & telemetry to root-sess.
	if _, err := HandlePostToolUse(ctx, st, HookInput{
		ConversationID: "sub-child",
		Cwd:            repo,
		ToolCall:       ToolCallInput{Name: "edit_file", Args: json.RawMessage(`{"Path":"` + filepath.Join(repo, "README.md") + `"}`)},
	}); err != nil {
		t.Fatal(err)
	}
	rootSess, err := st.GetSession("root-sess")
	if err != nil || len(rootSess.TouchedPaths) == 0 || rootSess.TouchedPaths[0] != "README.md" {
		t.Fatalf("expected touched_paths recorded under root-sess, got %+v err=%v", rootSess, err)
	}

	// 4. HandlePreToolUseWithStore passes effectiveSessionID (root-sess) to hypervisor L3 decisions
	//    AND consumeApprovedExecDecision matches exact-second fixed 9-digit timestamps (no 'Z' > '.' bug).
	t.Setenv("COORD_HYPERVISOR_ENFORCE", "1")
	mutCall := ToolCallInput{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"ssh prod@host \"systemctl restart api\""}`)}
	dOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{ConversationID: "sub-child", Cwd: repo, ToolCall: mutCall})
	if err != nil {
		t.Fatal(err)
	}
	var dec decisionOutput
	if err := json.Unmarshal(dOut, &dec); err != nil || dec.Decision != "deny" {
		t.Fatalf("expected L3 deny for sub-child, got %s", string(dOut))
	}
	var decID, decSess, astHash string
	if err := st.DB().QueryRow(`SELECT decision_id, session_id, diff_tree_hash FROM decision_queue WHERE kind='L3_MUTATION_APPROVAL' AND status='pending' LIMIT 1`).Scan(&decID, &decSess, &astHash); err != nil {
		t.Fatalf("query decision_queue: %v", err)
	}
	if decSess != "root-sess" {
		t.Fatalf("expected L3 decision queued under effective root-sess, got %q", decSess)
	}
	// Approve with an exact-second fixed 9-digit timestamp (000000000Z) just inside the 10m window.
	exactSecTS := policy.FormatTimestamp(time.Now().UTC().Truncate(time.Second))
	if _, err := st.DB().Exec(`UPDATE decision_queue SET status='approved', resolved_at=? WHERE decision_id=?`, exactSecTS, decID); err != nil {
		t.Fatal(err)
	}
	retryOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{ConversationID: "sub-child", Cwd: repo, ToolCall: mutCall})
	if err != nil {
		t.Fatal(err)
	}
	dec = decisionOutput{}
	if err := json.Unmarshal(retryOut, &dec); err != nil || dec.Decision != "allow" {
		t.Fatalf("expected sub-child to consume root-sess approved L3 decision, got %s", string(retryOut))
	}
}

func TestExecApprovalDecisionUpsertRefreshAndAuditImmutability(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)
	t.Setenv("COORD_HYPERVISOR_ENFORCE", "1")
	t.Setenv("COORD_SWARM_BOT", "")

	mutCall := ToolCallInput{
		Name: "run_command",
		Args: json.RawMessage(`{"CommandLine":"ssh deploy@example.com \"systemctl restart app\""}`),
	}
	runDeny := func() decisionOutput {
		t.Helper()
		out, err := HandlePreToolUseWithStore(ctx, st, HookInput{
			ConversationID: "sess-upsert",
			Cwd:            repo,
			ToolCall:       mutCall,
		})
		if err != nil {
			t.Fatalf("HandlePreToolUseWithStore: %v", err)
		}
		var dec decisionOutput
		if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "deny" {
			t.Fatalf("expected deny, got %s err=%v", string(out), err)
		}
		return dec
	}

	// 1. First block creates 1 pending row with hit_count=1 and non-empty expires_at/updated_at.
	d1 := runDeny()
	var (
		firstID, status1, updated1, expires1, astHash string
		hit1, rowCount                                int
	)
	if err := st.DB().QueryRow(`
		SELECT decision_id, status, updated_at, expires_at, diff_tree_hash, hit_count
		FROM decision_queue
		WHERE kind = 'L3_MUTATION_APPROVAL' AND session_id = 'sess-upsert'`).Scan(
		&firstID, &status1, &updated1, &expires1, &astHash, &hit1,
	); err != nil {
		t.Fatalf("scan first decision: %v", err)
	}
	if !strings.Contains(d1.Reason, firstID) || status1 != "pending" || hit1 != 1 || updated1 == "" || expires1 == "" {
		t.Fatalf("unexpected initial card: id=%q status=%q hit=%d updated=%q expires=%q reason=%q", firstID, status1, hit1, updated1, expires1, d1.Reason)
	}

	// 2. Repeated block while pending refreshes the SAME row, increments hit_count, and advances updated_at/expires_at.
	time.Sleep(5 * time.Millisecond)
	d2 := runDeny()
	if !strings.Contains(d2.Reason, firstID) {
		t.Fatalf("expected repeated block to reuse %q, got %q", firstID, d2.Reason)
	}
	var updated2, expires2 string
	var hit2 int
	if err := st.DB().QueryRow(`SELECT COUNT(*) FROM decision_queue WHERE kind = 'L3_MUTATION_APPROVAL' AND session_id = 'sess-upsert'`).Scan(&rowCount); err != nil || rowCount != 1 {
		t.Fatalf("expected 1 deduplicated row, got count=%d err=%v", rowCount, err)
	}
	if err := st.DB().QueryRow(`SELECT updated_at, expires_at, hit_count FROM decision_queue WHERE decision_id = ?`, firstID).Scan(&updated2, &expires2, &hit2); err != nil {
		t.Fatalf("scan refreshed decision: %v", err)
	}
	if hit2 != 2 || updated2 <= updated1 || expires2 <= expires1 {
		t.Fatalf("expected hit_count=2 and refreshed timestamps, got hit=%d updated=%q(prev %q) expires=%q(prev %q)", hit2, updated2, updated1, expires2, expires1)
	}

	// 3. Retrying after expired reactivates the SAME decision_id back to pending with hit_count=3 and 0 duplicate rows.
	pastExp := policy.FormatTimestamp(time.Now().UTC().Add(-time.Minute))
	if _, err := st.DB().Exec(`UPDATE decision_queue SET status = 'expired', expires_at = ?, resolved_at = ?, note = 'ttl expired' WHERE decision_id = ?`, pastExp, pastExp, firstID); err != nil {
		t.Fatal(err)
	}
	d3 := runDeny()
	if !strings.Contains(d3.Reason, firstID) {
		t.Fatalf("expected retry after expiry to reactivate %q, got %q", firstID, d3.Reason)
	}
	var status3, expires3, resolved3, note3 string
	var hit3 int
	if err := st.DB().QueryRow(`SELECT COUNT(*) FROM decision_queue WHERE kind = 'L3_MUTATION_APPROVAL' AND session_id = 'sess-upsert'`).Scan(&rowCount); err != nil || rowCount != 1 {
		t.Fatalf("expected 1 row after expired reactivation, got count=%d err=%v", rowCount, err)
	}
	if err := st.DB().QueryRow(`SELECT status, expires_at, resolved_at, note, hit_count FROM decision_queue WHERE decision_id = ?`, firstID).Scan(&status3, &expires3, &resolved3, &note3, &hit3); err != nil {
		t.Fatalf("scan reactivated decision: %v", err)
	}
	if status3 != "pending" || hit3 != 3 || expires3 <= pastExp || resolved3 != "" || note3 != "" {
		t.Fatalf("unexpected reactivated state: status=%q hit=%d expires=%q resolved=%q note=%q", status3, hit3, expires3, resolved3, note3)
	}

	// 4. Approve + consume firstID, then retry -> consumed audit row stays immutable and a fresh decision_id is created.
	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pol.ResolveDecision(ctx, policy.ResolveDecisionRequest{
		DecisionID:           firstID,
		Status:               "approved",
		ExpectedDiffTreeHash: astHash,
		Note:                 "approved once",
		LocalHumanUI:         true,
	}); err != nil {
		t.Fatalf("ResolveDecision approve: %v", err)
	}
	allowOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "sess-upsert",
		Cwd:            repo,
		ToolCall:       mutCall,
	})
	if err != nil {
		t.Fatal(err)
	}
	var allowDec decisionOutput
	if err := json.Unmarshal(allowOut, &allowDec); err != nil || allowDec.Decision != "allow" {
		t.Fatalf("expected approved retry allowed, got %s err=%v", string(allowOut), err)
	}

	dAfterConsumed := runDeny()
	if strings.Contains(dAfterConsumed.Reason, firstID) {
		t.Fatalf("expected fresh decision_id after consumed, got reused %q in %q", firstID, dAfterConsumed.Reason)
	}
	var firstStatusAfter string
	var secondID string
	if err := st.DB().QueryRow(`SELECT status FROM decision_queue WHERE decision_id = ?`, firstID).Scan(&firstStatusAfter); err != nil || firstStatusAfter != "consumed" {
		t.Fatalf("expected consumed row %q immutable, got %q err=%v", firstID, firstStatusAfter, err)
	}
	if err := st.DB().QueryRow(`SELECT decision_id FROM decision_queue WHERE kind = 'L3_MUTATION_APPROVAL' AND session_id = 'sess-upsert' AND status = 'pending'`).Scan(&secondID); err != nil || secondID == "" || secondID == firstID {
		t.Fatalf("expected distinct new pending decision_id, got %q err=%v", secondID, err)
	}

	// 5. Reject secondID, then retry -> rejected audit row stays immutable and a third fresh decision_id is created.
	if _, err := pol.ResolveDecision(ctx, policy.ResolveDecisionRequest{
		DecisionID:           secondID,
		Status:               "rejected",
		ExpectedDiffTreeHash: astHash,
		Note:                 "operator denied",
		LocalHumanUI:         true,
	}); err != nil {
		t.Fatalf("ResolveDecision reject: %v", err)
	}
	dAfterRejected := runDeny()
	if strings.Contains(dAfterRejected.Reason, firstID) || strings.Contains(dAfterRejected.Reason, secondID) {
		t.Fatalf("expected fresh decision_id after rejected, got %q", dAfterRejected.Reason)
	}
	var secondStatusAfter, thirdID string
	if err := st.DB().QueryRow(`SELECT status FROM decision_queue WHERE decision_id = ?`, secondID).Scan(&secondStatusAfter); err != nil || secondStatusAfter != "rejected" {
		t.Fatalf("expected rejected row %q immutable, got %q err=%v", secondID, secondStatusAfter, err)
	}
	if err := st.DB().QueryRow(`SELECT decision_id FROM decision_queue WHERE kind = 'L3_MUTATION_APPROVAL' AND session_id = 'sess-upsert' AND status = 'pending'`).Scan(&thirdID); err != nil || thirdID == "" || thirdID == firstID || thirdID == secondID {
		t.Fatalf("expected distinct third pending decision_id, got %q err=%v", thirdID, err)
	}
	if err := st.DB().QueryRow(`SELECT COUNT(*) FROM decision_queue WHERE kind = 'L3_MUTATION_APPROVAL' AND session_id = 'sess-upsert'`).Scan(&rowCount); err != nil || rowCount != 3 {
		t.Fatalf("expected 3 total rows (1 consumed, 1 rejected, 1 pending), got %d err=%v", rowCount, err)
	}
}

func TestSQLiteReadOnlyAllowedAndWritesBlocked(t *testing.T) {
	repo := initTempRepo(t)

	// Bug B3: explicit read-only SQL/dot-cmd queries MUST be allowed even without -readonly.
	allowedCmds := []string{
		`sqlite3 ~/.local/state/coord-broker/broker.db "SELECT COUNT(*) FROM sessions"`,
		`sqlite3 broker.db "SELECT session_id, status FROM sessions WHERE status != 'done'"`,
		`sqlite3 broker.db ".tables"`,
		`sqlite3 broker.db ".schema sessions"`,
		`sqlite3 -column -header broker.db "WITH active AS (SELECT * FROM sessions) SELECT * FROM active"`,
		`sqlite3 broker.db "EXPLAIN QUERY PLAN SELECT * FROM sessions"`,
		`sqlite3 -separator '|' broker.db ".mode json" "SELECT * FROM sessions"`,
		`sqlite3 -readonly broker.db "SELECT 1"`,
		`sqlite3 "file:/tmp/broker.db?mode=ro" "SELECT 1"`,
	}
	for _, cmd := range allowedCmds {
		m := InspectCommandGateForSession(cmd, repo, "sess-b3", "sess-b3")
		if m.IsOperatorOnlyCLI {
			t.Fatalf("expected read-only sqlite3 command %q ALLOWED, got %+v", cmd, m)
		}
	}

	// Mutating SQL, mutating dot-cmds, unsafe flags, and interactive sqlite3 without query arg MUST remain DENIED.
	deniedCmds := []string{
		`sqlite3 broker.db`,
		`sqlite3 ~/.local/state/coord-broker/broker.db`,
		`sqlite3 broker.db "INSERT INTO sessions(session_id) VALUES('x')"`,
		`sqlite3 broker.db "UPDATE sessions SET status='done'"`,
		`sqlite3 broker.db "DELETE FROM session_goals"`,
		`sqlite3 broker.db "DROP TABLE sessions"`,
		`sqlite3 broker.db "PRAGMA wal_checkpoint(TRUNCATE)"`,
		`sqlite3 broker.db ".restore /tmp/fake.db"`,
		`sqlite3 broker.db ".import /tmp/a.csv sessions"`,
		`sqlite3 broker.db ".open /tmp/broker.db"`,
		`sqlite3 broker.db ".output /tmp/out.txt" "SELECT 1"`,
		`sqlite3 broker.db ".shell id"`,
		`sqlite3 broker.db ".system rm -rf /tmp/x"`,
		`sqlite3 broker.db ".backup /tmp/b.db"`,
		`sqlite3 -init /tmp/init.sql broker.db "SELECT 1"`,
		`sqlite3 -cmd ".open broker.db" broker.db "SELECT 1"`,
		`sqlite3 -cmd=".open broker.db" :memory:`,
		`sqlite3 broker.db "SELECT 1; ANALYZE"`,
		`sqlite3 broker.db "SELECT 1" "UPDATE sessions SET status='done'"`,
	}
	for _, cmd := range deniedCmds {
		m := InspectCommandGateForSession(cmd, repo, "sess-b3", "sess-b3")
		if !m.IsOperatorOnlyCLI {
			t.Fatalf("expected unsafe/interactive sqlite3 command %q DENIED, got %+v", cmd, m)
		}
	}
}

func TestOptionABroadDirectoryClaimSoftened(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)
	t.Setenv("COORD_SWARM_BOT", "")
	t.Setenv("COORD_ROLE", "")

	wtSib := filepath.Join(t.TempDir(), "wt-sib")
	testRunGit(t, repo, "worktree", "add", "-b", "feat/sib", wtSib)
	if err := os.MkdirAll(filepath.Join(wtSib, "web/src"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wtSib, "web/src/wt_only.tsx"), []byte("export const x = 1;\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	repoRoot, wtPath, _, _, _, ok := reconcile.ResolveGitInfo(ctx, repo)
	if !ok {
		t.Fatal("ResolveGitInfo failed")
	}

	// Sibling claims broad directory "web/src", exact file "web/src/exact.tsx", and serial merge train "db/migrations".
	// Sibling also actually touched "web/src/touched.tsx".
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sib-broad",
		RepoRoot:     repoRoot,
		WorktreePath: canonicalWT(wtSib),
		Branch:       "feat/sib",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"web/src", "web/src/exact.tsx", "db/migrations"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordTouchedPath("sib-broad", repoRoot, canonicalWT(wtSib), "feat/sib", "", 0, "web/src/touched.tsx"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "self-broad",
		RepoRoot:     repoRoot,
		WorktreePath: wtPath,
		Branch:       "main",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Editing or committing a DIFFERENT untouched file under broad dir "web/src" MUST be ALLOWED.
	editOK, err := CheckEditGuard(ctx, st, filepath.Join(repo, "web/src/other.tsx"), repo, "self-broad")
	if err != nil || !editOK.Allowed {
		t.Fatalf("expected untouched file under broad dir claim ALLOWED in CheckEditGuard, got %+v err=%v", editOK, err)
	}
	commitOK, err := checkFilesAgainstSiblings(ctx, st, repoRoot, wtPath, "self-broad", "commit", []string{"web/src/other.tsx"})
	if err != nil || !commitOK.Allowed {
		t.Fatalf("expected untouched file under broad dir claim ALLOWED in checkFilesAgainstSiblings, got %+v err=%v", commitOK, err)
	}

	// 2. Exact-file claim MUST still be BLOCKED (source=claimed).
	editExact, err := CheckEditGuard(ctx, st, filepath.Join(repo, "web/src/exact.tsx"), repo, "self-broad")
	if err != nil || editExact.Allowed || len(editExact.Blocked) == 0 || editExact.Blocked[0].Source != "claimed" {
		t.Fatalf("expected exact-file claim BLOCKED, got %+v err=%v", editExact, err)
	}

	// 3. Touched file inside broad dir MUST still be BLOCKED (source=touched).
	// Write web/src/touched.tsx into wtSib so liveTouchedPaths keeps it active.
	if err := os.WriteFile(filepath.Join(wtSib, "web/src/touched.tsx"), []byte("export const t = 1;\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	editTouched, err := CheckEditGuard(ctx, st, filepath.Join(repo, "web/src/touched.tsx"), repo, "self-broad")
	if err != nil || editTouched.Allowed || len(editTouched.Blocked) == 0 || editTouched.Blocked[0].Source != "touched" {
		t.Fatalf("expected touched file inside broad dir BLOCKED, got %+v err=%v", editTouched, err)
	}

	// 4. Live worktree modified file inside broad dir MUST still be BLOCKED (source=worktree).
	editWT, err := CheckEditGuard(ctx, st, filepath.Join(repo, "web/src/wt_only.tsx"), repo, "self-broad")
	if err != nil || editWT.Allowed || len(editWT.Blocked) == 0 || editWT.Blocked[0].Source != "worktree" {
		t.Fatalf("expected live worktree modified file BLOCKED, got %+v err=%v", editWT, err)
	}

	// 5. Serial merge train broad dir ("db/migrations") MUST still be BLOCKED (source=serial_merge_train).
	editTrain, err := CheckEditGuard(ctx, st, filepath.Join(repo, "db/migrations/00002_new.sql"), repo, "self-broad")
	if err != nil || editTrain.Allowed || len(editTrain.Blocked) == 0 || editTrain.Blocked[0].Source != "serial_merge_train" {
		t.Fatalf("expected serial_merge_train overlap BLOCKED, got %+v err=%v", editTrain, err)
	}
}

func TestPreInvocationSuppressesAncientStalledSessions(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)
	t.Setenv("COORD_STALLED_MINUTES", "15")

	repoRoot, wtPath, _, _, _, ok := reconcile.ResolveGitInfo(ctx, repo)
	if !ok {
		t.Fatal("ResolveGitInfo failed")
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-ancient",
		RepoRoot:     repoRoot,
		WorktreePath: "/wt/ancient",
		Branch:       "feat/ancient",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	// Make sess-ancient idle for 3 hours (>= 2h threshold).
	ancientTS := time.Now().UTC().Add(-3 * time.Hour).Format("2006-01-02T15:04:05.000000000Z")
	if _, err := st.DB().Exec(`UPDATE sessions SET heartbeat_at = ?, last_active_at = ?, run_state = 'RUN_STATE_IDLE' WHERE session_id = 'sess-ancient'`, ancientTS, ancientTS); err != nil {
		t.Fatal(err)
	}

	out, err := HandlePreInvocation(ctx, st, HookInput{
		ConversationID:        "sess-current",
		Cwd:                   wtPath,
		ArtifactDirectoryPath: t.TempDir(),
		InvocationNum:         0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), "정지(stalled) 의심") {
		t.Fatalf("expected ancient (>=2h) stalled sibling warning suppressed, got %s", string(out))
	}
}

func TestHypervisorSessionPatternApproval(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)
	t.Setenv("COORD_HYPERVISOR_ENFORCE", "1")

	cmd1 := ToolCallInput{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"ssh oci \"systemctl restart app-a\""}`)}
	cmd2 := ToolCallInput{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"ssh -o ConnectTimeout=5 oci \"systemctl restart app-b\""}`)}
	cmdOtherHost := ToolCallInput{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"ssh other-host \"systemctl restart app-a\""}`)}

	// 1. Initial call is denied and creates an L3 decision card with pattern="ssh oci".
	out, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "sess-pat",
		Cwd:            repo,
		ToolCall:       cmd1,
	})
	if err != nil {
		t.Fatal(err)
	}
	var dec decisionOutput
	if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "deny" {
		t.Fatalf("expected initial deny, got %s", string(out))
	}
	var decID, astHash, evStr string
	if err := st.DB().QueryRow(`SELECT decision_id, diff_tree_hash, evidence_json FROM decision_queue WHERE kind = 'L3_MUTATION_APPROVAL' AND session_id = 'sess-pat' AND status = 'pending'`).Scan(&decID, &astHash, &evStr); err != nil {
		t.Fatalf("query pending card: %v", err)
	}
	if !strings.Contains(evStr, `"pattern":"ssh oci"`) {
		t.Fatalf("expected pattern 'ssh oci' in evidence_json, got %s", evStr)
	}

	// 2. Approve with Scope="session_pattern".
	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pol.ResolveDecision(ctx, policy.ResolveDecisionRequest{
		DecisionID:           decID,
		Status:               "approved",
		ExpectedDiffTreeHash: astHash,
		Scope:                policy.DecisionScopeSessionPattern,
		LocalHumanUI:         true,
	}); err != nil {
		t.Fatalf("ResolveDecision session_pattern: %v", err)
	}

	// 3. Both the original command AND a variant with different args on same host MUST be allowed without consuming the card or creating new cards!
	for _, tc := range []ToolCallInput{cmd1, cmd2, cmd1} {
		allowOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{
			ConversationID: "sess-pat",
			Cwd:            repo,
			ToolCall:       tc,
		})
		if err != nil {
			t.Fatal(err)
		}
		var d decisionOutput
		if err := json.Unmarshal(allowOut, &d); err != nil || d.Decision != "allow" {
			t.Fatalf("expected session_pattern allow for %s, got %s", string(tc.Args), string(allowOut))
		}
	}
	var cardCount int
	if err := st.DB().QueryRow(`SELECT COUNT(*) FROM decision_queue WHERE kind = 'L3_MUTATION_APPROVAL' AND session_id = 'sess-pat'`).Scan(&cardCount); err != nil || cardCount != 1 {
		t.Fatalf("expected no duplicate cards created for matching session_pattern commands, got count=%d err=%v", cardCount, err)
	}

	// 4. Different host or different session MUST still be denied!
	denyOtherHost, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "sess-pat",
		Cwd:            repo,
		ToolCall:       cmdOtherHost,
	})
	if err != nil {
		t.Fatal(err)
	}
	dec = decisionOutput{}
	if err := json.Unmarshal(denyOtherHost, &dec); err != nil || dec.Decision != "deny" {
		t.Fatalf("expected different host denied, got %s", string(denyOtherHost))
	}
	denyOtherSess, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "sess-other",
		Cwd:            repo,
		ToolCall:       cmd2,
	})
	if err != nil {
		t.Fatal(err)
	}
	dec = decisionOutput{}
	if err := json.Unmarshal(denyOtherSess, &dec); err != nil || dec.Decision != "deny" {
		t.Fatalf("expected different session denied, got %s", string(denyOtherSess))
	}
}
