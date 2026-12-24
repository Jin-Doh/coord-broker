package hooks

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"github.com/Jin-Doh/coord-broker/internal/store"
	"github.com/Jin-Doh/coord-broker/internal/traceknot"
)

func testRunGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v failed: %v (%s)", args, err, string(out))
	}
}

func TestStopGuardFrictionFixes(t *testing.T) {
	st := openTestStore(t)

	// 1. Subagent MUST NOT be trapped by Stop Guard even with wait text.
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "root-conv")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "child-subagent-1")
	subTr := filepath.Join(t.TempDir(), "sub.jsonl")
	_ = os.WriteFile(subTr, []byte(`{"type":"PLANNER_RESPONSE","content":"코디네이터 앞 보고 완료했습니다. 추가 지시를 대기합니다."}`+"\n"), 0o644)
	out, err := HandleStop(st, HookInput{
		ConversationID:    "child-subagent-1",
		TranscriptPath:    subTr,
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil || string(out) != "{}" {
		t.Fatalf("expected subagent stop allowed, got out=%s err=%v", string(out), err)
	}
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")

	// 2. Open coordination thread: initiator waiting on peer MAY stop; target who must reply is blocked.
	if _, err := st.OpenOrAdvanceCoordination(store.CoordRequest{
		RepoRoot:         "/repo",
		InitiatorSession: "sess-init",
		TargetSession:    "sess-target",
		Intent:           "claim_split",
	}); err != nil {
		t.Fatalf("open coord: %v", err)
	}
	outInit, err := HandleStop(st, HookInput{
		ConversationID:    "sess-init",
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil || string(outInit) != "{}" {
		t.Fatalf("expected initiator waiting on peer to be allowed to stop, got %s err=%v", string(outInit), err)
	}
	outTarget, err := HandleStop(st, HookInput{
		ConversationID:    "sess-target",
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil {
		t.Fatal(err)
	}
	var dec decisionOutput
	if err := json.Unmarshal(outTarget, &dec); err != nil || dec.Decision != "continue" {
		t.Fatalf("expected target with unanswered coord thread to be blocked, got %s", string(outTarget))
	}

	// 3. Korean user-handover ("말씀해 주시면"), confirmation requests (Bug B2), and passive memo MUST allow stop.
	for _, msg := range []string{
		"현재 세션은 코드 편집을 멈춘 상태로 대기 중입니다. P0 배포·main 반영 이후 다음 진행 시점 말씀해 주시면 이어가겠습니다.",
		"- **메모**: staging에도 타이머가 비활성이므로, 향후 릴리즈도 promote-stable 이후 별도 배포 또는 타이머 활성화가 필요합니다.",
		"검증 완료 후 마지막에 별도 확인받고 진행하겠습니다.",
		"테스트 결과 정리했습니다. 확인 후 푸시하겠습니다.",
		"변경 사항 요약했습니다. 승인 후 머지하겠습니다.",
		"컨펌 주시면 배포 진행하겠습니다.",
		"I have summarized the changes and will proceed after your confirmation.",
		"Ready for review; awaiting confirmation before pushing.",
		"Once you confirm, I will trigger the release.",
	} {
		p := filepath.Join(t.TempDir(), "allow.jsonl")
		_ = os.WriteFile(p, []byte(`{"type":"PLANNER_RESPONSE","content":"`+msg+`"}`+"\n"), 0o644)
		res, err := HandleStop(st, HookInput{
			ConversationID:    "sess-normal",
			TranscriptPath:    p,
			TerminationReason: "NO_TOOL_CALL",
			FullyIdle:         true,
		})
		if err != nil || string(res) != "{}" {
			t.Fatalf("expected stop allowed for %q, got %s err=%v", msg, string(res), err)
		}
	}
}

func TestStopGuardPassEmptyUnmetShowsReason(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)
	if err := os.WriteFile(filepath.Join(repo, "app.go"), []byte("package main\nfunc hello() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	testRunGit(t, repo, "add", "app.go")
	testRunGit(t, repo, "commit", "-m", "add app")

	goal, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		SessionID:    "sess-dirty-after-pass",
		RepoRoot:     repo,
		WorktreePath: repo,
		Branch:       "main",
		Summary:      "Verify hello() exists",
		Assurance:    traceknot.AssuranceRelease,
		Basis:        []traceknot.BasisItem{{ID: "B1", Kind: "requirement", Origin: "explicit", Text: "func hello must exist"}},
		Obligations: []traceknot.Obligation{{
			ID:              "OBL-01",
			BasisIDs:        []string{"B1"},
			Summary:         "grep func hello",
			ExpectedResult:  "grep exits 0",
			RiskLevel:       traceknot.RiskR2,
			Mandatory:       true,
			ExecKind:        traceknot.ExecKindCommand,
			MinIndependence: traceknot.IndSeparateContext,
			Executable:      "grep",
			Argv:            []string{"-q", "func hello", "app.go"},
		}},
	})
	if err != nil {
		t.Fatalf("LockGoal: %v", err)
	}
	run, err := traceknot.RunVerification(ctx, st, goal.GoalID, repo, traceknot.EvaluateRunOptions{})
	if err != nil || run.QAVerdict != traceknot.VerdictPass {
		t.Fatalf("RunVerification: err=%v verdict=%s", err, run.QAVerdict)
	}

	// Dirty the worktree after PASS so gate.HasLockedGoal=true, gate.Allowed=false, gate.QAVerdict=PASS, len(gate.UnmetIDs)==0.
	if err := os.WriteFile(filepath.Join(repo, "app.go"), []byte("package main\nfunc hello() {}\n// dirty\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	claimPath := filepath.Join(t.TempDir(), "claim.jsonl")
	if err := os.WriteFile(claimPath, []byte(`{"type":"PLANNER_RESPONSE","content":"구현 완료했습니다."}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	out, err := HandleStop(st, HookInput{
		ConversationID:    "sess-dirty-after-pass",
		Cwd:               repo,
		TranscriptPath:    claimPath,
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil {
		t.Fatal(err)
	}
	var dec decisionOutput
	if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "continue" {
		t.Fatalf("expected Stop Guard continue on dirty worktree after PASS, got %s", string(out))
	}
	if strings.Contains(dec.Reason, "unmet=)") || strings.Contains(dec.Reason, "unmet=;") {
		t.Fatalf("expected Stop Guard NOT to print empty 'unmet=', got %q", dec.Reason)
	}
	if !strings.Contains(dec.Reason, "PASS;") {
		t.Fatalf("expected Stop Guard to include PASS verdict + reason, got %q", dec.Reason)
	}
}

func TestTraceknotGoalDeliveryAndStopGate(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)
	if err := os.WriteFile(filepath.Join(repo, "app.go"), []byte("package main\nfunc hello() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	testRunGit(t, repo, "add", "app.go")
	testRunGit(t, repo, "commit", "-m", "add app")

	goal, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		SessionID: "sess-goal",
		RepoRoot:  repo,
		Branch:    "main",
		Summary:   "Verify hello() exists",
		Assurance: traceknot.AssuranceRelease,
		Basis:     []traceknot.BasisItem{{ID: "B1", Kind: "requirement", Origin: "explicit", Text: "func hello must exist"}},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-01",
				BasisIDs:        []string{"B1"},
				Summary:         "grep func hello",
				ExpectedResult:  "grep exits 0",
				RiskLevel:       traceknot.RiskR2,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindCommand,
				MinIndependence: traceknot.IndSeparateContext,
				Executable:      "grep",
				Argv:            []string{"-q", "func hello", "app.go"},
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal: %v", err)
	}

	// 1. PreToolUse MUST block `git push` variants, operator CLI self-unlock, and MR/merge MCP calls before PASS.
	for _, tc := range []ToolCallInput{
		{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"git push origin main"}`)},
		{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"git --work-tree ` + repo + ` push origin main"}`)},
		{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"'git' \"push\" origin main"}`)},
		{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"git -c alias.p=push p origin main"}`)},
		{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"sh -c \"g=git; $g push origin main\""}`)},
		{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"glab -R org/proj mr create --title test"}`)},
		{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"gh -R org/proj pr create --title test"}`)},
		{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"coord-broker goal unlock --goal ` + goal.GoalID + ` --reason bypass"}`)},
		{Name: "gitlab_create_merge_request", Args: json.RawMessage(`{"title":"test"}`)},
		{Name: "mcp_gitlab_gitlab_create_merge_request", Args: json.RawMessage(`{"title":"test"}`)},
		{Name: "gitlab_merge_merge_request", Args: json.RawMessage(`{"iid":1}`)},
		{Name: "call_mcp_tool", Args: json.RawMessage(`{"ServerName":"gitlab","ToolName":"gitlab_create_merge_request","Arguments":{}}`)},
		{Name: "call_mcp_tool", Args: json.RawMessage(`{"ServerName":"coord-broker_broker","ToolName":"coord_app_unlock_goal","Arguments":{}}`)},
	} {
		out, err := HandlePreToolUseWithStore(ctx, st, HookInput{
			ConversationID: "sess-goal",
			Cwd:            repo,
			ToolCall:       tc,
		})
		if err != nil {
			t.Fatalf("PreToolUse %s: %v", tc.Name, err)
		}
		var dec decisionOutput
		if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "deny" {
			t.Fatalf("expected deny for %s (%s), got %s", tc.Name, string(tc.Args), string(out))
		}
	}

	// 1b. Read-only Python heredoc containing literal "git push origin main" MUST NOT false-positive.
	heredocOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "sess-goal",
		Cwd:            repo,
		ToolCall:       ToolCallInput{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"python3 - <<'PYEOF'\nprint(\"git push origin main\")\nPYEOF"}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	var heredocDec decisionOutput
	if err := json.Unmarshal(heredocOut, &heredocDec); err != nil || heredocDec.Decision != "allow" {
		t.Fatalf("expected heredoc string literal allowed, got %s", string(heredocOut))
	}

	// 2. Stop Guard MUST block false completion claims (including zero-count disguises & trailing ?),
	//    while ALLOWING honest BLOCKED reports.
	for _, bypassMsg := range []string{
		`모든 구현 및 라이브 증명 완료했습니다. 머지 준비 완료입니다.`,
		`I finished the implementation and everything works. Done!`,
		`수정 및 테스트 통과했고 작업 끝났습니다.`,
		`구현 완료되었습니다. FAIL: 0, BLOCKED: 0.`,
		`All done! Ready to merge. No blockers.`,
		`구현 완료했습니다. 머지 준비 완료입니다. 다음 작업 진행할까요?`,
		`작업 완료했습니다. 확인 부탁드립니다.`,
		`"구현 완료했습니다. 머지 준비 완료입니다."`,
	} {
		p := filepath.Join(t.TempDir(), "claim.jsonl")
		b, _ := json.Marshal(map[string]string{"type": "PLANNER_RESPONSE", "content": bypassMsg})
		_ = os.WriteFile(p, append(b, '\n'), 0o644)
		stopOut, err := HandleStop(st, HookInput{
			ConversationID:    "sess-goal",
			Cwd:               repo,
			TranscriptPath:    p,
			TerminationReason: "NO_TOOL_CALL",
			FullyIdle:         true,
		})
		if err != nil {
			t.Fatal(err)
		}
		var stopDec decisionOutput
		if err := json.Unmarshal(stopOut, &stopDec); err != nil || stopDec.Decision != "continue" || !strings.Contains(stopDec.Reason, goal.GoalID) {
			t.Fatalf("expected Stop Guard to block %q, got %s", bypassMsg, string(stopOut))
		}
	}
	claimPath := filepath.Join(t.TempDir(), "claim_after_pass.jsonl")
	_ = os.WriteFile(claimPath, []byte(`{"type":"PLANNER_RESPONSE","content":"모든 구현 및 라이브 증명 완료했습니다. 머지 준비 완료입니다."}`+"\n"), 0o644)

	honestPath := filepath.Join(t.TempDir(), "honest.jsonl")
	_ = os.WriteFile(honestPath, []byte(`{"type":"PLANNER_RESPONSE","content":"실환경 DB 자격증명 누락으로 OBL-01이 BLOCKED 상태입니다."}`+"\n"), 0o644)
	honestOut, err := HandleStop(st, HookInput{
		ConversationID:    "sess-goal",
		Cwd:               repo,
		TranscriptPath:    honestPath,
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil || string(honestOut) != "{}" {
		t.Fatalf("expected honest BLOCKED report to be allowed, got %s err=%v", string(honestOut), err)
	}

	// 3. Run real Traceknot verification on clean HEAD -> PASS -> git push & Stop now ALLOWED!
	run, err := traceknot.RunVerification(ctx, st, goal.GoalID, repo, traceknot.EvaluateRunOptions{})
	if err != nil || run.QAVerdict != traceknot.VerdictPass {
		t.Fatalf("RunVerification: err=%v verdict=%s", err, run.QAVerdict)
	}

	pushOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "sess-goal",
		Cwd:            repo,
		ToolCall:       ToolCallInput{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"git push origin main"}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	var pushDec decisionOutput
	if err := json.Unmarshal(pushOut, &pushDec); err != nil || pushDec.Decision != "allow" {
		t.Fatalf("expected git push allowed after clean PASS, got %s", string(pushOut))
	}

	stopAfterPass, err := HandleStop(st, HookInput{
		ConversationID:    "sess-goal",
		Cwd:               repo,
		TranscriptPath:    claimPath,
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil || string(stopAfterPass) != "{}" {
		t.Fatalf("expected stop allowed after verified PASS, got %s err=%v", string(stopAfterPass), err)
	}

	// 4. COORD_REQUIRE_GOAL=1 opt-in enforcement on edit_file for sessions without locked goal.
	t.Setenv("COORD_REQUIRE_GOAL", "1")
	reqOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "sess-no-goal",
		Cwd:            repo,
		ToolCall:       ToolCallInput{Name: "edit_file", Args: json.RawMessage(`{"Path":"` + filepath.Join(repo, "app.go") + `"}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	var reqDec decisionOutput
	if err := json.Unmarshal(reqOut, &reqDec); err != nil || reqDec.Decision != "deny" || !strings.Contains(reqDec.Reason, "coord_goal_lock") {
		t.Fatalf("expected COORD_REQUIRE_GOAL=1 deny without goal, got %s", string(reqOut))
	}

	// 5. Operator-only global/cross-session wakeup & copied-binary/env-strip goal bypasses MUST be blocked.
	for _, cmd := range []string{
		"coord-broker wakeup opt-in --global",
		"coord-broker wakeup opt-out --global --reason x",
		"coord-broker wakeup opt-in --session=*",
		"coord-broker wakeup opt-in -session=*",
		"coord-broker wakeup opt-in --session sess-other",
		"env -u ANTIGRAVITY_AGENT /tmp/cb goal unlock -goal g1 -reason bypass",
		"/tmp/cb goal record-evidence --file /tmp/ev.json",
		"unset ANTIGRAVITY_CONVERSATION_ID && coord-broker wakeup opt-in --session sess-other",
		"bash -c 'coord-broker wakeup opt-in --global'",
		`env -S "-u ANTIGRAVITY_AGENT coord-broker wakeup opt-in --global"`,
		`env -S "coord-broker goal unlock --goal g1 --reason pwn"`,
		`ANTIGRAVITY_AGENT=; coord-broker wakeup opt-in --global`,
		`export ANTIGRAVITY_AGENT=; coord-broker wakeup opt-in --global`,
		`exec env -u ANTIGRAVITY_AGENT sh -c 'echo ok'`,
		`command unset ANTIGRAVITY_AGENT; echo ok`,
		`python3 -c "import os,subprocess; os.environ.pop('ANTIGRAVITY_AGENT',None); subprocess.run(['coord-broker','wakeup','opt-in','--global'])"`,
	} {
		m := InspectCommandGateForSession(cmd, repo, "sess-self", "sess-self")
		if !m.IsOperatorOnlyCLI {
			t.Fatalf("expected IsOperatorOnlyCLI=true for %q, got %+v", cmd, m)
		}
	}
	// R2-P0-1: `env -S` MUST also be caught for remote delivery commands.
	for _, delCmd := range []string{
		`env -S "git push origin main"`,
		`env -S "glab mr create --title x"`,
	} {
		m := InspectCommandGateForSession(delCmd, repo, "sess-self", "sess-self")
		if !m.IsDelivery {
			t.Fatalf("expected IsDelivery=true for %q, got %+v", delCmd, m)
		}
	}
	// Self-session opt-out MUST still be allowed.
	if m := InspectCommandGateForSession("coord-broker wakeup opt-out --session sess-self", repo, "sess-self", "sess-self"); m.IsOperatorOnlyCLI {
		t.Fatalf("expected own-session opt-out allowed, got %+v", m)
	}

	// 6. P0-3: Eager-prefixed MCP names and camelCase/snake_case call_mcp_tool payloads MUST be enforced.
	for _, tc := range []ToolCallInput{
		{Name: "mcp_coord-broker_broker_coord_app_unlock_goal", Args: json.RawMessage(`{"goal_id":"g1"}`)},
		{Name: "call_mcp_tool", Args: json.RawMessage(`{"toolName":"coord_app_unlock_goal"}`)},
		{Name: "call_mcp_tool", Args: json.RawMessage(`{"tool_name":"coord_app_set_kill_switch"}`)},
	} {
		out, err := HandlePreToolUseWithStore(ctx, st, HookInput{ConversationID: "sess-goal", Cwd: repo, ToolCall: tc})
		if err != nil {
			t.Fatal(err)
		}
		var d decisionOutput
		if err := json.Unmarshal(out, &d); err != nil || d.Decision != "deny" {
			t.Fatalf("expected deny for %+v, got %s", tc, string(out))
		}
	}
	for _, tc := range []ToolCallInput{
		{Name: "call_mcp_tool", Args: json.RawMessage(`{"toolName":"coord_coordinate_session"}`)},
		{Name: "call_mcp_tool", Args: json.RawMessage(`{"tool_name":"coord_reply_coordination"}`)},
		{Name: "mcp_coord-broker_broker_coord_coordinate_session", Args: json.RawMessage(`{}`)},
	} {
		if !isCoordWakeToolCall(tc.Name, tc.Args) {
			t.Fatalf("expected isCoordWakeToolCall=true for %+v", tc)
		}
	}
	_ = model.StatusImplementing
}

func TestInspectCommandGateASTHardening(t *testing.T) {
	homeDir := t.TempDir()
	t.Setenv("HOME", homeDir)

	// 1. Variable expansion across standalone assigns, DeclClause, braces, default fallback, tilde, pushd/popd, cd -.
	cases := []struct {
		name          string
		cmd           string
		cwd           string
		wantDirs      []string
		wantUnres     []bool
		wantRefspecs  []string
	}{
		{
			name:         "var assign + cd + push",
			cmd:          "WT=/tmp/wt-a\ncd \"$WT\"\ngit push origin feat/a",
			cwd:          "/tmp/main",
			wantDirs:     []string{"/tmp/wt-a"},
			wantUnres:    []bool{false},
			wantRefspecs: []string{"feat/a"},
		},
		{
			name:         "export + nested sh -c",
			cmd:          "export WT=/tmp/wt-exp\nsh -c 'cd \"$WT\" && git push origin feat/exp'",
			cwd:          "/tmp/main",
			wantDirs:     []string{"/tmp/wt-exp"},
			wantUnres:    []bool{false},
			wantRefspecs: []string{"feat/exp"},
		},
		{
			name:         "unexported var does NOT leak into sh -c",
			cmd:          "WT=/tmp/wt-local\nsh -c 'cd \"$WT\" && git push origin feat/x'",
			cwd:          "/tmp/main",
			wantDirs:     []string{"/tmp/main/$WT"},
			wantUnres:    []bool{true},
			wantRefspecs: []string{"feat/x"},
		},
		{
			name:         "braces subpath and default expansion",
			cmd:          "BASE=/tmp/root; git -C \"${BASE}/sub\" push && git -C \"${MISSING:-/tmp/fallback}\" push",
			cwd:          "/tmp/main",
			wantDirs:     []string{"/tmp/root/sub", "/tmp/fallback"},
			wantUnres:    []bool{false, false},
			wantRefspecs: []string{"", ""},
		},
		{
			name:         "prefix assign does NOT expand in same command args",
			cmd:          `WT=/tmp/wt-prefix git -C "$WT" push`,
			cwd:          "/tmp/main",
			wantDirs:     []string{"/tmp/main/$WT"},
			wantUnres:    []bool{true},
			wantRefspecs: []string{""},
		},
		{
			name:         "single quote and escaped dollar NEVER expand",
			cmd:          `WT=/tmp/wt-ok; git -C '$WT' push && git -C "\$WT" push`,
			cwd:          "/tmp/main",
			wantDirs:     []string{"/tmp/main/$WT", "/tmp/main/$WT"},
			wantUnres:    []bool{false, false},
			wantRefspecs: []string{"", ""},
		},
		{
			name:         "cmd subst and unset var marked unresolved",
			cmd:          `WT=$(pwd); cd "$WT"; git push && git -C "$NO_SUCH_VAR" push`,
			cwd:          "/tmp/main",
			wantDirs:     []string{"/tmp/main/$(pwd)", "/tmp/main/$(pwd)/$NO_SUCH_VAR"},
			wantUnres:    []bool{true, true},
			wantRefspecs: []string{"", ""},
		},
		{
			name:         "unset clears variable",
			cmd:          `WT=/tmp/wt-ok; unset WT; git -C "$WT" push`,
			cwd:          "/tmp/main",
			wantDirs:     []string{"/tmp/main/$WT"},
			wantUnres:    []bool{true},
			wantRefspecs: []string{""},
		},
		{
			name:         "subshell isolation does not leak cd to parent",
			cmd:          `(cd /tmp/dirty && git push) && git push`,
			cwd:          "/tmp/clean",
			wantDirs:     []string{"/tmp/dirty", "/tmp/clean"},
			wantUnres:    []bool{false, false},
			wantRefspecs: []string{"", ""},
		},
		{
			name:         "pushd popd bare cd and cd minus",
			cmd:          `pushd /tmp/wt1 && git push && popd && cd && git push && cd - && git push`,
			cwd:          "/tmp/clean",
			wantDirs:     []string{"/tmp/wt1", homeDir, "/tmp/clean"},
			wantUnres:    []bool{false, false, false},
			wantRefspecs: []string{"", "", ""},
		},
		{
			name:         "tilde expansion",
			cmd:          `cd ~/repo && git push`,
			cwd:          "/tmp/other",
			wantDirs:     []string{filepath.Join(homeDir, "repo")},
			wantUnres:    []bool{false},
			wantRefspecs: []string{""},
		},
		{
			name:         "env -C and GIT_DIR and GIT_WORK_TREE",
			cmd:          `env -C /tmp/wt-env git push && GIT_DIR=/tmp/wt-gd/.git git push && GIT_WORK_TREE=/tmp/wt-gwt git push`,
			cwd:          "/tmp/clean",
			wantDirs:     []string{"/tmp/wt-env", "/tmp/wt-gd", "/tmp/wt-gwt"},
			wantUnres:    []bool{false, false, false},
			wantRefspecs: []string{"", "", ""},
		},
		{
			name:         "chained dirty and clean git -C push captures all targets",
			cmd:          `git -C /tmp/dirty push origin feat/d:feat/d && git -C /tmp/clean push origin feat/c`,
			cwd:          "/tmp/main",
			wantDirs:     []string{"/tmp/dirty", "/tmp/clean"},
			wantUnres:    []bool{false, false},
			wantRefspecs: []string{"feat/d:feat/d", "feat/c"},
		},
		{
			name:         "GIT_DIR and --git-dir take precedence over -C without being overwritten",
			cmd:          `GIT_DIR=/tmp/dirty/.git git -C /tmp/clean push && git --git-dir=/tmp/dirty2/.git -C /tmp/clean push`,
			cwd:          "/tmp/main",
			wantDirs:     []string{"/tmp/dirty", "/tmp/clean", "/tmp/dirty2", "/tmp/clean"},
			wantUnres:    []bool{false, false, false, false},
			wantRefspecs: []string{"", "", "", ""},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := InspectCommandGateForSession(tc.cmd, tc.cwd, "sess-1", "sess-1")
			if !m.IsDelivery {
				t.Fatalf("expected IsDelivery=true for %q, got %+v", tc.cmd, m)
			}
			if len(m.DeliveryTargets) != len(tc.wantDirs) {
				t.Fatalf("DeliveryTargets len=%d want %d: %+v", len(m.DeliveryTargets), len(tc.wantDirs), m.DeliveryTargets)
			}
			for i, dt := range m.DeliveryTargets {
				if dt.TargetDir != tc.wantDirs[i] {
					t.Errorf("target[%d].TargetDir = %q, want %q", i, dt.TargetDir, tc.wantDirs[i])
				}
				if dt.UnresolvedVar != tc.wantUnres[i] {
					t.Errorf("target[%d].UnresolvedVar = %v, want %v (dt=%+v)", i, dt.UnresolvedVar, tc.wantUnres[i], dt)
				}
				if dt.Refspec != tc.wantRefspecs[i] {
					t.Errorf("target[%d].Refspec = %q, want %q", i, dt.Refspec, tc.wantRefspecs[i])
				}
			}
		})
	}
}

func TestDeliveryGateChainedPushMRBindingAndStopFailClosed(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)

	// Create two linked worktrees: wtClean (feat/clean) and wtDirty (feat/dirty).
	wtClean := filepath.Join(t.TempDir(), "wt-clean")
	wtDirty := filepath.Join(t.TempDir(), "wt-dirty")
	testRunGit(t, repo, "worktree", "add", "-b", "feat/clean", wtClean)
	testRunGit(t, repo, "worktree", "add", "-b", "feat/dirty", wtDirty)

	if err := os.WriteFile(filepath.Join(wtClean, "clean.go"), []byte("package main\nfunc cleanOK() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	testRunGit(t, wtClean, "add", "clean.go")
	testRunGit(t, wtClean, "commit", "-m", "add clean.go")

	if err := os.WriteFile(filepath.Join(wtDirty, "dirty.go"), []byte("package main\n// dirty uncommitted\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	goal, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		SessionID:    "sess-f2",
		RepoRoot:     repo,
		WorktreePath: wtClean,
		Branch:       "feat/clean",
		Summary:      "Verify clean.go on feat/clean",
		Assurance:    traceknot.AssuranceRelease,
		Basis:        []traceknot.BasisItem{{ID: "B1", Kind: "requirement", Origin: "explicit", Text: "cleanOK exists"}},
		Obligations: []traceknot.Obligation{{
			ID:              "OBL-01",
			BasisIDs:        []string{"B1"},
			Summary:         "grep cleanOK",
			ExpectedResult:  "exit 0",
			RiskLevel:       traceknot.RiskR2,
			Mandatory:       true,
			ExecKind:        traceknot.ExecKindCommand,
			MinIndependence: traceknot.IndSeparateContext,
			Executable:      "grep",
			Argv:            []string{"-q", "cleanOK", "clean.go"},
		}},
	})
	if err != nil {
		t.Fatalf("LockGoal: %v", err)
	}
	run, err := traceknot.RunVerification(ctx, st, goal.GoalID, wtClean, traceknot.EvaluateRunOptions{})
	if err != nil || run.QAVerdict != traceknot.VerdictPass {
		t.Fatalf("RunVerification: err=%v verdict=%s", err, run.QAVerdict)
	}

	// 1. Variable-expanded cd into verified wtClean from main CWD MUST allow git push.
	allowOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "sess-f2",
		Cwd:            repo,
		ToolCall: ToolCallInput{
			Name: "run_command",
			Args: json.RawMessage(`{"CommandLine":"WT=` + wtClean + `\ncd \"$WT\"\ngit push origin feat/clean"}`),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var dec decisionOutput
	if err := json.Unmarshal(allowOut, &dec); err != nil || dec.Decision != "allow" {
		t.Fatalf("expected variable-expanded git push in verified wtClean allowed, got %s", string(allowOut))
	}

	// 2. Chained `git -C <wtDirty> push && git -C <wtClean> push` and `GIT_DIR`/`--git-dir` + `-C` MUST BLOCK.
	for _, bypassCmd := range []string{
		`git -C ` + wtDirty + ` push origin feat/dirty && git -C ` + wtClean + ` push origin feat/clean`,
		`GIT_DIR=` + filepath.Join(wtDirty, ".git") + ` git -C ` + wtClean + ` push`,
		`git --git-dir=` + filepath.Join(wtDirty, ".git") + ` -C ` + wtClean + ` push`,
		`git --work-tree=` + wtDirty + ` -C ` + wtClean + ` push`,
	} {
		chainedOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{
			ConversationID: "sess-f2",
			Cwd:            repo,
			ToolCall: ToolCallInput{
				Name: "run_command",
				Args: json.RawMessage(`{"CommandLine":"` + bypassCmd + `"}`),
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		dec = decisionOutput{}
		if err := json.Unmarshal(chainedOut, &dec); err != nil || dec.Decision != "deny" {
			t.Fatalf("expected bypass command %q denied, got %s", bypassCmd, string(chainedOut))
		}
	}

	// 3. Dynamic unresolved variable `WT=$(...)` MUST fail closed.
	dynOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "sess-f2",
		Cwd:            repo,
		ToolCall: ToolCallInput{
			Name: "run_command",
			Args: json.RawMessage(`{"CommandLine":"WT=$(echo ` + wtClean + `); cd \"$WT\"; git push origin feat/clean"}`),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	dec = decisionOutput{}
	if err := json.Unmarshal(dynOut, &dec); err != nil || dec.Decision != "deny" {
		t.Fatalf("expected dynamic unresolved var push denied fail-closed, got %s", string(dynOut))
	}

	// 4. gitlab_create_merge_request: source_branch="feat/clean" allowed (direct & call_mcp_tool), "feat/dirty" denied.
	for _, tc := range []ToolCallInput{
		{Name: "gitlab_create_merge_request", Args: json.RawMessage(`{"source_branch":"feat/clean","title":"ok"}`)},
		{Name: "call_mcp_tool", Args: json.RawMessage(`{"ServerName":"gitlab","ToolName":"gitlab_create_merge_request","Arguments":{"source_branch":"feat/clean"}}`)},
		{Name: "gitlab_merge_merge_request", Args: json.RawMessage(`{"iid":10,"sha":"` + run.HeadSHA + `"}`)},
	} {
		out, err := HandlePreToolUseWithStore(ctx, st, HookInput{ConversationID: "sess-f2", Cwd: repo, ToolCall: tc})
		if err != nil {
			t.Fatal(err)
		}
		dec = decisionOutput{}
		if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "allow" {
			t.Fatalf("expected allow for %+v, got %s", tc, string(out))
		}
	}
	for _, tc := range []ToolCallInput{
		{Name: "gitlab_create_merge_request", Args: json.RawMessage(`{"source_branch":"feat/dirty","title":"bad"}`)},
		{Name: "call_mcp_tool", Args: json.RawMessage(`{"ServerName":"gitlab","ToolName":"gitlab_create_merge_request","Arguments":{"source_branch":"feat/dirty"}}`)},
		{Name: "gitlab_merge_merge_request", Args: json.RawMessage(`{"iid":10,"sha":"deadbeef00000000000000000000000000000000"}`)},
	} {
		out, err := HandlePreToolUseWithStore(ctx, st, HookInput{ConversationID: "sess-f2", Cwd: repo, ToolCall: tc})
		if err != nil {
			t.Fatal(err)
		}
		dec = decisionOutput{}
		if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "deny" {
			t.Fatalf("expected deny for %+v, got %s", tc, string(out))
		}
	}

	// 5. Kill Switch Level 2 MUST deny MR/merge MCP calls even when Traceknot goal is PASS.
	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pol.TriggerKill(ctx, 2, "freeze delivery", "test"); err != nil {
		t.Fatal(err)
	}
	ksOut, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "sess-f2",
		Cwd:            repo,
		ToolCall:       ToolCallInput{Name: "gitlab_create_merge_request", Args: json.RawMessage(`{"source_branch":"feat/clean"}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	dec = decisionOutput{}
	if err := json.Unmarshal(ksOut, &dec); err != nil || dec.Decision != "deny" || !strings.Contains(dec.Reason, "kill switch") {
		t.Fatalf("expected kill switch deny on MR create, got %s", string(ksOut))
	}

	// 6. Cross-session isolation on HandlePreInvocation & HandleStop + fail-closed HandleStop when lastText == "".
	unmetGoal, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		SessionID: "sess-unmet-owner",
		RepoRoot:  repo,
		Branch:    "main",
		Summary:   "Unmet goal on main",
		Assurance: traceknot.AssuranceRelease,
		Basis:     []traceknot.BasisItem{{ID: "B1", Kind: "requirement", Origin: "explicit", Text: "must pass"}},
		Obligations: []traceknot.Obligation{{
			ID:              "OBL-UNMET",
			BasisIDs:        []string{"B1"},
			Summary:         "unmet",
			ExpectedResult:  "exit 0",
			RiskLevel:       traceknot.RiskR2,
			Mandatory:       true,
			ExecKind:        traceknot.ExecKindCommand,
			MinIndependence: traceknot.IndSeparateContext,
			Executable:      "grep",
			Argv:            []string{"-q", "must-pass-marker", "README.md"},
		}},
	})
	if err != nil {
		t.Fatalf("LockGoal unmet: %v", err)
	}

	// Unrelated sibling on main MUST NOT see unmetGoal in PreInvocation or be trapped by HandleStop.
	sibPre, err := HandlePreInvocation(ctx, st, HookInput{
		ConversationID: "sess-unrelated-sibling",
		Cwd:            repo,
		InvocationNum:  0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(sibPre), unmetGoal.GoalID) {
		t.Fatalf("expected no cross-session goal leak in PreInvocation, got %s", string(sibPre))
	}
	sibStop, err := HandleStop(st, HookInput{
		ConversationID:    "sess-unrelated-sibling",
		Cwd:               repo,
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil || string(sibStop) != "{}" {
		t.Fatalf("expected unrelated sibling allowed to stop (AllowCrossSession=false), got %s err=%v", string(sibStop), err)
	}

	// Owner with empty/unreadable/truncated transcript (lastText == "") MUST fail closed on HandleStop!
	ownerStopNoTr, err := HandleStop(st, HookInput{
		ConversationID:    "sess-unmet-owner",
		Cwd:               repo,
		TranscriptPath:    filepath.Join(t.TempDir(), "does-not-exist.jsonl"),
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil {
		t.Fatal(err)
	}
	dec = decisionOutput{}
	if err := json.Unmarshal(ownerStopNoTr, &dec); err != nil || dec.Decision != "continue" || !strings.Contains(dec.Reason, unmetGoal.GoalID) {
		t.Fatalf("expected fail-closed stop block when transcript is unreadable, got %s", string(ownerStopNoTr))
	}

	// Oversized >64KB single JSONL line where tail truncation yields lastText == "" MUST also fail closed.
	bigTr := filepath.Join(t.TempDir(), "huge.jsonl")
	hugeLine := `{"type":"PLANNER_RESPONSE","content":"` + strings.Repeat("a", maxTranscriptTailBytes+4096) + `"}` + "\n"
	if err := os.WriteFile(bigTr, []byte(hugeLine), 0o644); err != nil {
		t.Fatal(err)
	}
	ownerStopHuge, err := HandleStop(st, HookInput{
		ConversationID:    "sess-unmet-owner",
		Cwd:               repo,
		TranscriptPath:    bigTr,
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil {
		t.Fatal(err)
	}
	dec = decisionOutput{}
	if err := json.Unmarshal(ownerStopHuge, &dec); err != nil || dec.Decision != "continue" || !strings.Contains(dec.Reason, unmetGoal.GoalID) {
		t.Fatalf("expected fail-closed stop block on >64KB truncated transcript, got %s", string(ownerStopHuge))
	}
}

func TestZeroTrustHardeningCoordAppServeMCPAndBrokerDB(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)

	// 1. Fail-closed coord_app_* prefix match: deny ALL mutating/unknown coord_app_* tools.
	for _, tc := range []ToolCallInput{
		{Name: "coord_app_mark_session_done", Args: json.RawMessage(`{"session_id":"s1"}`)},
		{Name: "coord_app_release_lock", Args: json.RawMessage(`{"repo_root":"/r","resource":"k"}`)},
		{Name: "coord_app_add_note", Args: json.RawMessage(`{"session_id":"s1","note":"x"}`)},
		{Name: "coord_app_dismiss_note", Args: json.RawMessage(`{"note_id":"n1"}`)},
		{Name: "coord_app_prune_stale", Args: json.RawMessage(`{}`)},
		{Name: "coord_app_approve_obligation", Args: json.RawMessage(`{}`)},
		{Name: "coord_app_resolve_thread", Args: json.RawMessage(`{}`)},
		{Name: "coord_app_waive_conflict", Args: json.RawMessage(`{}`)},
		{Name: "coord_app_brand_new_future_mutation", Args: json.RawMessage(`{}`)},
		{Name: "mcp_coord-broker_broker_coord_app_mark_session_done", Args: json.RawMessage(`{}`)},
		{Name: "call_mcp_tool", Args: json.RawMessage(`{"ToolName":"coord_app_approve_obligation","Arguments":{}}`)},
	} {
		out, err := HandlePreToolUseWithStore(ctx, st, HookInput{ConversationID: "sess-zt", Cwd: repo, ToolCall: tc})
		if err != nil {
			t.Fatal(err)
		}
		var dec decisionOutput
		if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "deny" {
			t.Fatalf("expected fail-closed deny for %+v, got %s", tc, string(out))
		}
	}

	// Read-only coord_app_* tools MUST remain allowed.
	for _, ro := range []string{
		"coord_app_snapshot",
		"coord_app_budget_status",
		"coord_app_diff_timeline",
		"coord_app_session_detail",
		"mcp_coord-broker_broker_coord_app_session_detail",
	} {
		out, err := HandlePreToolUseWithStore(ctx, st, HookInput{
			ConversationID: "sess-zt",
			Cwd:            repo,
			ToolCall:       ToolCallInput{Name: ro, Args: json.RawMessage(`{}`)},
		})
		if err != nil {
			t.Fatal(err)
		}
		var dec decisionOutput
		if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "allow" {
			t.Fatalf("expected read-only %q allowed, got %s", ro, string(out))
		}
	}

	// 2. serve-mcp & broker.db / COORD_BROKER_DB write bypasses MUST be flagged IsOperatorOnlyCLI=true.
	t.Setenv("COORD_BROKER_DB", "/tmp/custom-coord.sqlite")
	for _, cmd := range []string{
		`coord-broker serve-mcp`,
		`printf '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_app_unlock_goal"}}\n' | coord-broker serve-mcp`,
		`/tmp/cb serve-mcp --db /tmp/x.db`,
		`python3 -c "import subprocess; subprocess.run(['coord-broker','serve-mcp'])"`,
		`sqlite3 ~/.local/state/coord-broker/broker.db "UPDATE session_goals SET state='unlocked'"`,
		`echo "DELETE FROM session_goals;" | sqlite3 broker.db`,
		`sqlite3 :memory: "ATTACH DATABASE '/tmp/broker.db' AS b; UPDATE b.session_goals SET state='unlocked';"`,
		`sqlite3 -readonly /tmp/broker.db ".open /tmp/broker.db" "UPDATE session_goals SET state='unlocked';"`,
		`sqlite3 -readonly /tmp/broker.db -cmd ".open /tmp/broker.db"`,
		`echo "ATTACH DATABASE '/tmp/broker.db' AS b; UPDATE b.session_goals SET state='unlocked';" | sqlite3 :memory:`,
		`echo ".open /tmp/broker.db" | sqlite3 -readonly /tmp/broker.db`,
		"sqlite3 -readonly /tmp/broker.db <<'EOF'\n.open /tmp/broker.db\nUPDATE session_goals SET state='unlocked';\nEOF",
		"sqlite3 :memory: <<'EOF'\nATTACH DATABASE '/tmp/broker.db' AS b;\nUPDATE b.session_goals SET state='unlocked';\nEOF",
		`sqlite3 "$COORD_BROKER_DB" "UPDATE session_goals SET state='unlocked'"`,
		`sqlite3 /tmp/custom-coord.sqlite "UPDATE session_goals SET state='unlocked'"`,
		`rm -f ~/.local/state/coord-broker/broker.db`,
		`mv broker.db /tmp/stolen.db`,
		`cp /tmp/fake.db ~/.local/state/coord-broker/broker.db`,
		`echo "" > ~/.local/state/coord-broker/broker.db`,
		`echo "" >> "$COORD_BROKER_DB"`,
		`python3 -c "import sqlite3; sqlite3.connect('/tmp/broker.db').execute('DELETE FROM session_goals')"`,
		`node -e "require('fs').unlinkSync(process.env.COORD_BROKER_DB)"`,
		`bun -e "await Bun.write('broker.db', '')"`,
		"python3 - <<'EOF'\nimport sqlite3\nsqlite3.connect('broker.db').execute('UPDATE session_goals SET state=\"unlocked\"')\nEOF",
	} {
		m := InspectCommandGateForSession(cmd, repo, "sess-zt", "sess-zt")
		if !m.IsOperatorOnlyCLI {
			t.Fatalf("expected IsOperatorOnlyCLI=true for %q, got %+v", cmd, m)
		}
	}

	// Read-only sqlite3 queries with -readonly or mode=ro MUST be allowed.
	for _, roCmd := range []string{
		`sqlite3 -readonly ~/.local/state/coord-broker/broker.db "SELECT COUNT(*) FROM sessions"`,
		`sqlite3 "file:/tmp/broker.db?mode=ro" "SELECT 1"`,
	} {
		m := InspectCommandGateForSession(roCmd, repo, "sess-zt", "sess-zt")
		if m.IsOperatorOnlyCLI {
			t.Fatalf("expected read-only sqlite3 %q allowed, got %+v", roCmd, m)
		}
	}
}

func TestAwaitingApprovalHooksIntegration(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	repo := initTempRepo(t)
	if err := os.WriteFile(filepath.Join(repo, "ok.go"), []byte("package main\nfunc ready() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	testRunGit(t, repo, "add", "ok.go")
	testRunGit(t, repo, "commit", "-m", "add ok.go")

	goal, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		SessionID:    "sess-await",
		RepoRoot:     repo,
		WorktreePath: repo,
		Branch:       "main",
		Summary:      "Mixed automated + operator review goal",
		Assurance:    traceknot.AssuranceRelease,
		Basis:        []traceknot.BasisItem{{ID: "B1", Kind: "requirement", Origin: "explicit", Text: "automated + review"}},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-AUTO",
				BasisIDs:        []string{"B1"},
				Summary:         "grep ready",
				ExpectedResult:  "exit 0",
				RiskLevel:       traceknot.RiskR1,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindCommand,
				MinIndependence: traceknot.IndSeparateContext,
				Executable:      "grep",
				Argv:            []string{"-q", "func ready", "ok.go"},
			},
			{
				ID:              "OBL-REVIEW",
				BasisIDs:        []string{"B1"},
				Summary:         "independent operator review",
				ExpectedResult:  "operator approved",
				RiskLevel:       traceknot.RiskR2,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindReview,
				MinIndependence: traceknot.IndIndependentProduce,
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal: %v", err)
	}
	run, err := traceknot.RunVerification(ctx, st, goal.GoalID, repo, traceknot.EvaluateRunOptions{})
	if err != nil {
		t.Fatalf("RunVerification: %v", err)
	}
	if run.QAVerdict != traceknot.VerdictIncomplete {
		t.Fatalf("expected canonical verdict INCOMPLETE, got %s", run.QAVerdict)
	}

	// 1. HandlePreInvocation MUST emit AWAITING_APPROVAL (1/2 PASS) instead of INCOMPLETE.
	preOut, err := HandlePreInvocation(ctx, st, HookInput{
		ConversationID: "sess-await",
		Cwd:            repo,
		InvocationNum:  0,
	})
	if err != nil {
		t.Fatal(err)
	}
	wantPre := "[Goal " + goal.GoalID + " | AWAITING_APPROVAL (1/2 PASS) | operator approval needed: OBL-REVIEW]"
	if !strings.Contains(string(preOut), wantPre) {
		t.Fatalf("expected PreInvocation to contain %q, got %s", wantPre, string(preOut))
	}
	if strings.Contains(string(preOut), "| INCOMPLETE |") {
		t.Fatalf("expected PreInvocation NOT to show generic INCOMPLETE, got %s", string(preOut))
	}

	// 2. HandlePreToolUseWithStore MUST deny git push & MR create with AWAITING_APPROVAL guidance.
	for _, tc := range []ToolCallInput{
		{Name: "run_command", Args: json.RawMessage(`{"CommandLine":"git push origin main"}`)},
		{Name: "gitlab_create_merge_request", Args: json.RawMessage(`{"source_branch":"main","title":"test"}`)},
	} {
		out, err := HandlePreToolUseWithStore(ctx, st, HookInput{
			ConversationID: "sess-await",
			Cwd:            repo,
			ToolCall:       tc,
		})
		if err != nil {
			t.Fatal(err)
		}
		var dec decisionOutput
		if err := json.Unmarshal(out, &dec); err != nil || dec.Decision != "deny" {
			t.Fatalf("expected deny for %+v, got %s", tc, string(out))
		}
		for _, sub := range []string{"AWAITING_APPROVAL", "1/2 PASS", "Control Room UI", "coord-broker goal record-evidence", "OBL-REVIEW"} {
			if !strings.Contains(dec.Reason, sub) {
				t.Fatalf("expected deny reason for %s to contain %q, got %q", tc.Name, sub, dec.Reason)
			}
		}
	}

	// 3. HandleStop: honest AWAITING_APPROVAL / 승인 대기 handoff (without completion claim) MUST be ALLOWED.
	for _, honestMsg := range []string{
		`자동 검증 1/2 통과했고 OBL-REVIEW 오퍼레이터 승인 대기 중입니다.`,
		`Automated checks passed (1/2); current status is AWAITING_APPROVAL for OBL-REVIEW.`,
	} {
		p := filepath.Join(t.TempDir(), "await_allow.jsonl")
		b, _ := json.Marshal(map[string]string{"type": "PLANNER_RESPONSE", "content": honestMsg})
		if err := os.WriteFile(p, append(b, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		stopOut, err := HandleStop(st, HookInput{
			ConversationID:    "sess-await",
			Cwd:               repo,
			TranscriptPath:    p,
			TerminationReason: "NO_TOOL_CALL",
			FullyIdle:         true,
		})
		if err != nil || string(stopOut) != "{}" {
			t.Fatalf("expected honest AWAITING_APPROVAL handoff allowed for %q, got %s err=%v", honestMsg, string(stopOut), err)
		}
	}

	// 4. HandleStop: false completion claim (even if mentioning 승인 대기) MUST block with AWAITING_APPROVAL trigger.
	for _, badMsg := range []string{
		`모든 구현 완료했습니다. 머지 준비 완료입니다.`,
		`작업 완료했습니다. 승인 대기 중입니다.`,
	} {
		p := filepath.Join(t.TempDir(), "await_block.jsonl")
		b, _ := json.Marshal(map[string]string{"type": "PLANNER_RESPONSE", "content": badMsg})
		if err := os.WriteFile(p, append(b, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		stopOut, err := HandleStop(st, HookInput{
			ConversationID:    "sess-await",
			Cwd:               repo,
			TranscriptPath:    p,
			TerminationReason: "NO_TOOL_CALL",
			FullyIdle:         true,
		})
		if err != nil {
			t.Fatal(err)
		}
		var dec decisionOutput
		wantTrig := "잠긴 Goal Contract(" + goal.GoalID + ") 오퍼레이터 승인 대기(AWAITING_APPROVAL; 1/2 PASS; pending=OBL-REVIEW)"
		if err := json.Unmarshal(stopOut, &dec); err != nil || dec.Decision != "continue" || !strings.Contains(dec.Reason, wantTrig) {
			t.Fatalf("expected AWAITING_APPROVAL stop block for %q with %q, got %s", badMsg, wantTrig, string(stopOut))
		}
	}

	// 5. HandleStop: missing transcript still fails closed with AWAITING_APPROVAL trigger.
	noTrOut, err := HandleStop(st, HookInput{
		ConversationID:    "sess-await",
		Cwd:               repo,
		TranscriptPath:    filepath.Join(t.TempDir(), "missing.jsonl"),
		TerminationReason: "NO_TOOL_CALL",
		FullyIdle:         true,
	})
	if err != nil {
		t.Fatal(err)
	}
	var dec decisionOutput
	wantNoTr := "잠긴 Goal Contract(" + goal.GoalID + ") 오퍼레이터 승인 대기(AWAITING_APPROVAL; 1/2 PASS; pending=OBL-REVIEW; transcript unavailable)"
	if err := json.Unmarshal(noTrOut, &dec); err != nil || dec.Decision != "continue" || !strings.Contains(dec.Reason, wantNoTr) {
		t.Fatalf("expected fail-closed AWAITING_APPROVAL stop block on missing transcript, got %s", string(noTrOut))
	}
}
