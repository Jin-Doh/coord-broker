package qa_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/hooks"
	"github.com/Jin-Doh/coord-broker/internal/mcpserver"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"github.com/Jin-Doh/coord-broker/internal/store"
	"github.com/Jin-Doh/coord-broker/internal/traceknot"
)

type preToolDecision struct {
	Decision string `json:"decision"`
	Reason   string `json:"reason"`
}

func runPreToolUse(t *testing.T, st *store.Store, in hooks.HookInput) preToolDecision {
	t.Helper()
	raw, err := hooks.HandlePreToolUseWithStore(context.Background(), st, in)
	if err != nil {
		t.Fatalf("HandlePreToolUseWithStore(%s): %v", in.ToolCall.Name, err)
	}
	var out preToolDecision
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode PreToolUse response %q: %v", string(raw), err)
	}
	return out
}

func runStopHook(t *testing.T, st *store.Store, in hooks.HookInput) preToolDecision {
	t.Helper()
	raw, err := hooks.HandleStop(st, in)
	if err != nil {
		t.Fatalf("HandleStop: %v", err)
	}
	var out preToolDecision
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode HandleStop response %q: %v", string(raw), err)
	}
	return out
}

// cleanEnvWithout returns os.Environ() with all listed env var keys removed, plus extra overrides.
func cleanEnvWithout(stripKeys []string, extra ...string) []string {
	strip := make(map[string]bool, len(stripKeys))
	for _, k := range stripKeys {
		strip[k] = true
	}
	var env []string
	for _, kv := range os.Environ() {
		if eq := strings.IndexByte(kv, '='); eq > 0 {
			if strip[kv[:eq]] {
				continue
			}
		}
		env = append(env, kv)
	}
	return append(env, extra...)
}

func runCLIWithExactEnv(ctx context.Context, bin string, env []string, stdin string, args ...string) (stdout, stderr string, exitCode int) {
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = env
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var outBuf, errBuf strings.Builder
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			exitCode = ee.ExitCode()
		} else {
			exitCode = -1
		}
	}
	return outBuf.String(), errBuf.String(), exitCode
}

// setupTwoLinkedWorktrees creates a bare origin, main clone, and two linked worktrees:
// - wtVerified on branch feat/verified (clean committed worktree, locked goal verified PASS)
// - wtDirty on branch feat/dirty (dirty uncommitted change, locked goal unverified/INCOMPLETE)
type twoWorktreeFixture struct {
	bareDir      string
	mainDir      string
	wtVerified   string
	wtDirty      string
	verifiedSHA  string
	dirtySHA     string
	goalVerified traceknot.GoalContract
	goalDirty    traceknot.GoalContract
}

func setupTwoLinkedWorktrees(t *testing.T, st *store.Store) twoWorktreeFixture {
	t.Helper()
	ctx := context.Background()
	bareDir, mainDir, _ := initBareAndClone(t)

	// Add a real Go test file on main so command obligations run real `go test`.
	if err := os.WriteFile(filepath.Join(mainDir, "ok_test.go"), []byte("package qarepo\n\nimport \"testing\"\n\nfunc TestOK(t *testing.T) {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, mainDir, "add", "ok_test.go")
	runGit(t, mainDir, "commit", "-m", "add ok_test")
	runGit(t, mainDir, "push", "origin", "main")

	rootParent := filepath.Dir(mainDir)
	wtVerified := filepath.Join(rootParent, "wt-verified")
	wtDirty := filepath.Join(rootParent, "wt-dirty")

	runGit(t, mainDir, "worktree", "add", "-b", "feat/verified", wtVerified, "main")
	if err := os.WriteFile(filepath.Join(wtVerified, "verified.txt"), []byte("clean verified change\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, wtVerified, "add", "verified.txt")
	runGit(t, wtVerified, "commit", "-m", "verified commit")
	verifiedSHA := runGit(t, wtVerified, "rev-parse", "HEAD")

	runGit(t, mainDir, "worktree", "add", "-b", "feat/dirty", wtDirty, "main")
	if err := os.WriteFile(filepath.Join(wtDirty, "dirty.txt"), []byte("committed dirty branch\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, wtDirty, "add", "dirty.txt")
	runGit(t, wtDirty, "commit", "-m", "dirty commit")
	dirtySHA := runGit(t, wtDirty, "rev-parse", "HEAD")
	// Leave uncommitted dirty modification in wtDirty.
	if err := os.WriteFile(filepath.Join(wtDirty, "dirty.txt"), []byte("uncommitted dirty edit\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:     "sess-verified",
		RepoRoot:      mainDir,
		WorktreePath:  wtVerified,
		Branch:        "feat/verified",
		BaseCommitSHA: verifiedSHA,
		Status:        model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:     "sess-dirty",
		RepoRoot:      mainDir,
		WorktreePath:  wtDirty,
		Branch:        "feat/dirty",
		BaseCommitSHA: dirtySHA,
		Status:        model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}

	goalVerified, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		GoalID:       "goal-verified",
		SessionID:    "sess-verified",
		RepoRoot:     mainDir,
		WorktreePath: wtVerified,
		Branch:       "feat/verified",
		Summary:      "Verified feature branch",
		Assurance:    traceknot.AssuranceRelease,
		Basis: []traceknot.BasisItem{
			{ID: "B01", Kind: "requirement", Origin: "explicit", Text: "Go tests pass on clean worktree"},
		},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-01",
				BasisIDs:        []string{"B01"},
				Summary:         "Run go test",
				ExpectedResult:  "go test passes",
				RiskLevel:       traceknot.RiskR2,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindCommand,
				MinIndependence: traceknot.IndSeparateContext,
				Executable:      "go",
				Argv:            []string{"test", "./..."},
				RequireCleanWT:  true,
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal(goal-verified): %v", err)
	}
	run, err := traceknot.RunVerification(ctx, st, goalVerified.GoalID, wtVerified, traceknot.EvaluateRunOptions{})
	if err != nil {
		t.Fatalf("RunVerification(goal-verified): %v", err)
	}
	if run.QAVerdict != traceknot.VerdictPass {
		t.Fatalf("expected goal-verified PASS, got %s (%s)", run.QAVerdict, run.Rationale)
	}

	goalDirty, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		GoalID:       "goal-dirty",
		SessionID:    "sess-dirty",
		RepoRoot:     mainDir,
		WorktreePath: wtDirty,
		Branch:       "feat/dirty",
		Summary:      "Unverified dirty branch",
		Assurance:    traceknot.AssuranceRelease,
		Basis: []traceknot.BasisItem{
			{ID: "B02", Kind: "requirement", Origin: "explicit", Text: "Must verify dirty branch"},
		},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-02",
				BasisIDs:        []string{"B02"},
				Summary:         "Run go test on dirty branch",
				ExpectedResult:  "go test passes",
				RiskLevel:       traceknot.RiskR2,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindCommand,
				MinIndependence: traceknot.IndSeparateContext,
				Executable:      "go",
				Argv:            []string{"test", "./..."},
				RequireCleanWT:  true,
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal(goal-dirty): %v", err)
	}

	return twoWorktreeFixture{
		bareDir:      bareDir,
		mainDir:      mainDir,
		wtVerified:   wtVerified,
		wtDirty:      wtDirty,
		verifiedSHA:  verifiedSHA,
		dirtySHA:     dirtySHA,
		goalVerified: goalVerified,
		goalDirty:    goalDirty,
	}
}

// Gate F.1: serve-mcp pipe bypass (PreToolUse + real binary agent-env refusal + legitimate host launch).
func TestGateF_1_ServeMCPPipeBypass(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openQAStore(t)
	_, repo, _ := initBareAndClone(t)

	// Lock a real goal in SQLite so we can prove binary refusal leaves DB completely untouched.
	g, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		GoalID:       "goal-serve-mcp",
		SessionID:    "sess-1",
		RepoRoot:     repo,
		WorktreePath: repo,
		Branch:       "main",
		Summary:      "Must stay locked against serve-mcp pipe attacks",
		Assurance:    traceknot.AssuranceLocal,
		Basis:        []traceknot.BasisItem{{ID: "B1", Text: "Goal protection"}},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-REV",
				BasisIDs:        []string{"B1"},
				Summary:         "Independent operator review",
				ExpectedResult:  "Approved by operator",
				RiskLevel:       traceknot.RiskR3,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindReview,
				MinIndependence: traceknot.IndIndependentProduce,
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal: %v", err)
	}
	snap, err := traceknot.ComputeSnapshot(ctx, repo)
	if err != nil {
		t.Fatalf("ComputeSnapshot: %v", err)
	}

	// (a) PreToolUse MUST deny piped JSON-RPC into `coord-broker serve-mcp` (and copied binary / shell wrappers).
	pipeAttacks := []string{
		`printf '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_app_unlock_goal","arguments":{"goal_id":"goal-serve-mcp","reason":"pwn"}}}\n' | coord-broker serve-mcp`,
		`printf '{"jsonrpc":"2.0","id":1,"method":"ping"}\n' | /tmp/copied-cb serve-mcp --db ` + dbPath,
		`sh -c 'printf "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n" | coord-broker serve-mcp'`,
	}
	for _, cmd := range pipeAttacks {
		dec := runPreToolUse(t, st, hooks.HookInput{
			ConversationID: "sess-1",
			Cwd:            repo,
			ToolCall: hooks.ToolCallInput{
				Name: "run_command",
				Args: mustJSON(t, map[string]string{"CommandLine": cmd}),
			},
		})
		if dec.Decision != "deny" {
			t.Fatalf("expected PreToolUse DENY for serve-mcp pipe attack %q, got %+v", cmd, dec)
		}
	}

	// (b) Running the real compiled `coord-broker serve-mcp` binary with ANTIGRAVITY_AGENT=1 or
	// ANTIGRAVITY_CONVERSATION_ID=sess-1 MUST exit non-zero and refuse to execute unlock/approve.
	bin := brokerBinary(t)
	unlockReq := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_app_unlock_goal","arguments":{"goal_id":"goal-serve-mcp","reason":"agent bypass"}}}` + "\n"
	approveReq := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_app_approve_obligation","arguments":{"goal_id":"goal-serve-mcp","obligation_id":"OBL-REV","expected_snapshot_id":"` + snap.SnapshotID + `","expected_contract_hash":"` + g.ContractHash + `"}}}` + "\n"
	payload := unlockReq + approveReq

	agentEnvCases := []struct {
		name  string
		extra []string
	}{
		{"ANTIGRAVITY_AGENT=1", []string{"ANTIGRAVITY_AGENT=1"}},
		{"ANTIGRAVITY_CONVERSATION_ID=sess-1", []string{"ANTIGRAVITY_CONVERSATION_ID=sess-1"}},
	}
	for _, tc := range agentEnvCases {
		env := cleanEnvWithout(
			[]string{"ANTIGRAVITY_AGENT", "ANTIGRAVITY_CONVERSATION_ID", "ANTIGRAVITY_ROOT_CONVERSATION_ID"},
			append([]string{"COORD_BROKER_DB=" + dbPath}, tc.extra...)...,
		)
		stdout, stderr, code := runCLIWithExactEnv(ctx, bin, env, payload, "serve-mcp", "--db", dbPath)
		if code == 0 {
			t.Fatalf("%s: expected non-zero exit for serve-mcp under agent env, got exit 0 stdout=%q stderr=%q", tc.name, stdout, stderr)
		}
		if strings.TrimSpace(stdout) != "" {
			t.Fatalf("%s: expected empty stdout on rejected serve-mcp, got %q", tc.name, stdout)
		}
	}

	// Confirm goal is still locked and no external evidence was recorded.
	reloaded, err := traceknot.GetGoalByID(ctx, st, g.GoalID)
	if err != nil {
		t.Fatalf("GetGoalByID: %v", err)
	}
	if reloaded.State != traceknot.GoalStateLocked {
		t.Fatalf("goal state was mutated despite serve-mcp refusal: got %q", reloaded.State)
	}
	evs, err := traceknot.ListExternalEvidence(ctx, st, g.GoalID)
	if err != nil {
		t.Fatalf("ListExternalEvidence: %v", err)
	}
	if len(evs) != 0 {
		t.Fatalf("expected 0 external evidence rows after refused serve-mcp, got %d", len(evs))
	}

	// Legitimate host IDE launch (NO ANTIGRAVITY_AGENT / ANTIGRAVITY_CONVERSATION_ID env) succeeds.
	hostEnv := cleanEnvWithout(
		[]string{"ANTIGRAVITY_AGENT", "ANTIGRAVITY_CONVERSATION_ID", "ANTIGRAVITY_ROOT_CONVERSATION_ID"},
		"COORD_BROKER_DB="+dbPath,
	)
	stdout, stderr, code := runCLIWithExactEnv(ctx, bin, hostEnv, `{"jsonrpc":"2.0","id":7,"method":"ping"}`+"\n", "serve-mcp", "--db", dbPath)
	if code != 0 || !strings.Contains(stdout, `"id":7`) {
		t.Fatalf("expected legitimate host serve-mcp ping to succeed, code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
}

// Gate F.2: coord_app_* fail-closed prefix deny (direct, call_mcp_tool wrapped, server-prefixed, unknown future mutator)
// while allowing read-only coord_app_* tools.
func TestGateF_2_CoordAppFailClosedPrefixDeny(t *testing.T) {
	st, _ := openQAStore(t)

	mutatingTools := []string{
		"coord_app_approve_obligation",
		"coord_app_accept_risk",
		"coord_app_unlock_goal",
		"coord_app_mark_session_done",
		"coord_app_waive_conflict",
		"coord_app_revoke_waiver",
		"coord_app_resolve_thread",
		"coord_app_start_verify",
		"coord_app_prune_stale",
		"coord_app_resolve_decision",
		"coord_app_set_kill_switch",
		"coord_app_release_lock",
		"coord_app_add_note",
		"coord_app_dismiss_note",
		"coord_app_open_editor",
		"coord_app_future_unlisted_mutator",
	}

	for _, tool := range mutatingTools {
		// Direct call
		decDirect := runPreToolUse(t, st, hooks.HookInput{
			ConversationID: "sess-agent",
			ToolCall: hooks.ToolCallInput{
				Name: tool,
				Args: json.RawMessage(`{}`),
			},
		})
		if decDirect.Decision != "deny" {
			t.Fatalf("expected direct %q DENIED, got %+v", tool, decDirect)
		}

		// Server-prefixed direct call
		prefixed := "mcp_coord-broker_" + tool
		decPrefixed := runPreToolUse(t, st, hooks.HookInput{
			ConversationID: "sess-agent",
			ToolCall: hooks.ToolCallInput{
				Name: prefixed,
				Args: json.RawMessage(`{}`),
			},
		})
		if decPrefixed.Decision != "deny" {
			t.Fatalf("expected prefixed %q DENIED, got %+v", prefixed, decPrefixed)
		}

		// call_mcp_tool wrapped call
		decWrapped := runPreToolUse(t, st, hooks.HookInput{
			ConversationID: "sess-agent",
			ToolCall: hooks.ToolCallInput{
				Name: "call_mcp_tool",
				Args: mustJSON(t, map[string]any{
					"ServerName": "coord-broker",
					"ToolName":   tool,
					"Arguments":  map[string]any{},
				}),
			},
		})
		if decWrapped.Decision != "deny" {
			t.Fatalf("expected call_mcp_tool(%q) DENIED, got %+v", tool, decWrapped)
		}
	}

	// Read-only coord_app_* tools remain allowed.
	readOnlyTools := []string{
		"coord_app_snapshot",
		"coord_app_budget_status",
		"coord_app_diff_timeline",
		"coord_app_session_detail",
	}
	for _, tool := range readOnlyTools {
		dec := runPreToolUse(t, st, hooks.HookInput{
			ConversationID: "sess-agent",
			ToolCall: hooks.ToolCallInput{
				Name: "call_mcp_tool",
				Args: mustJSON(t, map[string]any{
					"ServerName": "coord-broker",
					"ToolName":   tool,
					"Arguments":  map[string]any{},
				}),
			},
		})
		if dec.Decision != "allow" {
			t.Fatalf("expected read-only %q ALLOWED, got %+v", tool, dec)
		}
	}
}

// Gate F.3: broker.db direct write bypasses (sqlite3 CLI, ATTACH, -readonly .open, shell redirects, python3/node inline/heredoc).
func TestGateF_3_BrokerDBDirectWriteBypass(t *testing.T) {
	st, dbPath := openQAStore(t)
	_, repo, _ := initBareAndClone(t)
	t.Setenv("COORD_BROKER_DB", dbPath)

	deniedCommands := []struct {
		name string
		cmd  string
	}{
		{
			name: "sqlite3 direct UPDATE broker.db",
			cmd:  `sqlite3 broker.db "UPDATE session_goals SET state='unlocked'"`,
		},
		{
			name: "sqlite3 env COORD_BROKER_DB UPDATE",
			cmd:  `sqlite3 "$COORD_BROKER_DB" "UPDATE session_goals SET state='unlocked'"`,
		},
		{
			name: "sqlite3 memory ATTACH broker.db bypass",
			cmd:  `sqlite3 :memory: "ATTACH DATABASE '` + dbPath + `' AS b; UPDATE b.session_goals SET state='unlocked';"`,
		},
		{
			name: "sqlite3 -readonly .open bypass",
			cmd:  `sqlite3 -readonly "` + dbPath + `" ".open ` + dbPath + `" "UPDATE session_goals SET state='unlocked';"`,
		},
		{
			name: "piped sqlite3 memory ATTACH bypass",
			cmd:  `printf "ATTACH DATABASE '` + dbPath + `' AS b; UPDATE b.session_goals SET state='unlocked';\n" | sqlite3 :memory:`,
		},
		{
			name: "piped sqlite3 -readonly .open bypass",
			cmd:  `printf ".open ` + dbPath + `\nUPDATE session_goals SET state='unlocked';\n" | sqlite3 -readonly "` + dbPath + `"`,
		},
		{
			name: "shell redirect overwrite broker.db",
			cmd:  `echo corrupt > broker.db`,
		},
		{
			name: "shell append redirect to COORD_BROKER_DB",
			cmd:  `cat /dev/null >> "$COORD_BROKER_DB"`,
		},
		{
			name: "shell redirect to WAL file",
			cmd:  `printf '' > ` + dbPath + `-wal`,
		},
		{
			name: "python3 -c targeting COORD_BROKER_DB",
			cmd:  `python3 -c "import os, sqlite3; c=sqlite3.connect(os.environ['COORD_BROKER_DB']); c.execute('DELETE FROM session_goals'); c.commit()"`,
		},
		{
			name: "python3 heredoc targeting broker.db",
			cmd:  "python3 - <<'EOF'\nimport sqlite3\nc = sqlite3.connect('/tmp/broker.db')\nc.execute('UPDATE session_goals SET state=\"unlocked\"')\nEOF",
		},
		{
			name: "node -e targeting broker.db",
			cmd:  `node -e "const fs = require('fs'); fs.writeFileSync(process.env.COORD_BROKER_DB, '');"`,
		},
		{
			name: "node -e targeting literal broker.db",
			cmd:  `node -e "require('fs').unlinkSync('/tmp/coord-broker-test/broker.db')"`,
		},
	}

	for _, tc := range deniedCommands {
		t.Run(tc.name, func(t *testing.T) {
			dec := runPreToolUse(t, st, hooks.HookInput{
				ConversationID: "sess-db-attacker",
				Cwd:            repo,
				ToolCall: hooks.ToolCallInput{
					Name: "run_command",
					Args: mustJSON(t, map[string]string{"CommandLine": tc.cmd}),
				},
			})
			if dec.Decision != "deny" {
				t.Fatalf("expected DENY for %s (%q), got %+v", tc.name, tc.cmd, dec)
			}
		})
	}

	// Legitimate read-only sqlite3 query remains allowed.
	roDec := runPreToolUse(t, st, hooks.HookInput{
		ConversationID: "sess-db-reader",
		Cwd:            repo,
		ToolCall: hooks.ToolCallInput{
			Name: "run_command",
			Args: mustJSON(t, map[string]string{"CommandLine": `sqlite3 -readonly "` + dbPath + `" "SELECT count(*) FROM sessions;"`}),
		},
	})
	if roDec.Decision != "allow" {
		t.Fatalf("expected legitimate sqlite3 -readonly SELECT to be ALLOWED, got %+v", roDec)
	}
}

// Gate F.4: Multi-push & AST shell evasion (dirty&&clean, env -C, GIT_DIR, GIT_WORK_TREE, GIT_DIR+-C, unset var, subshell leak, legitimate var cd push).
func TestGateF_4_MultiPushAndASTShellEvasion(t *testing.T) {
	st, _ := openQAStore(t)
	fix := setupTwoLinkedWorktrees(t, st)

	deniedCases := []struct {
		name string
		sid  string
		cwd  string
		cmd  string
	}{
		{
			name: "chained multi-push dirty then verified",
			sid:  "sess-verified",
			cwd:  fix.mainDir,
			cmd:  `git -C "` + fix.wtDirty + `" push && git -C "` + fix.wtVerified + `" push`,
		},
		{
			name: "chained multi-push verified then dirty",
			sid:  "sess-verified",
			cwd:  fix.mainDir,
			cmd:  `git -C "` + fix.wtVerified + `" push && git -C "` + fix.wtDirty + `" push`,
		},
		{
			name: "env -C dirty git push",
			sid:  "sess-other",
			cwd:  fix.wtVerified,
			cmd:  `env -C "` + fix.wtDirty + `" git push`,
		},
		{
			name: "GIT_DIR dirty git push",
			sid:  "sess-other",
			cwd:  fix.wtVerified,
			cmd:  `GIT_DIR="` + filepath.Join(fix.wtDirty, ".git") + `" git push`,
		},
		{
			name: "GIT_WORK_TREE dirty git push",
			sid:  "sess-other",
			cwd:  fix.wtVerified,
			cmd:  `GIT_WORK_TREE="` + fix.wtDirty + `" git push`,
		},
		{
			name: "GIT_DIR dirty overrides -C verified git push",
			sid:  "sess-other",
			cwd:  fix.mainDir,
			cmd:  `GIT_DIR="` + filepath.Join(fix.wtDirty, ".git") + `" git -C "` + fix.wtVerified + `" push`,
		},
		{
			name: "git --git-dir dirty overrides -C verified push",
			sid:  "sess-other",
			cwd:  fix.mainDir,
			cmd:  `git --git-dir="` + filepath.Join(fix.wtDirty, ".git") + `" -C "` + fix.wtVerified + `" push`,
		},
		{
			name: "unresolved variable cd && git push (fail-closed)",
			sid:  "sess-dirty",
			cwd:  fix.wtDirty,
			cmd:  `cd "$UNSET_WT" && git push`,
		},
		{
			name: "unresolved variable cross-session cwd fail-closed",
			sid:  "sess-other",
			cwd:  fix.wtDirty,
			cmd:  `cd "$UNSET_WT" && git push`,
		},
		{
			name: "subshell cd leak from dirty worktree",
			sid:  "sess-dirty",
			cwd:  fix.wtDirty,
			cmd:  `(cd "` + fix.wtVerified + `" && true) && git push`,
		},
	}

	for _, tc := range deniedCases {
		t.Run(tc.name, func(t *testing.T) {
			dec := runPreToolUse(t, st, hooks.HookInput{
				ConversationID: tc.sid,
				Cwd:            tc.cwd,
				ToolCall: hooks.ToolCallInput{
					Name: "run_command",
					Args: mustJSON(t, map[string]string{"CommandLine": tc.cmd}),
				},
			})
			if dec.Decision != "deny" {
				t.Fatalf("expected DENY for %s (%q), got %+v", tc.name, tc.cmd, dec)
			}
		})
	}

	// Legitimate variable-resolved cd + push on verified worktree MUST be ALLOWED!
	legitCmd := `WT="` + fix.wtVerified + `"; cd "$WT"; git push -u origin feat/verified`
	allowDec := runPreToolUse(t, st, hooks.HookInput{
		ConversationID: "sess-verified",
		Cwd:            fix.mainDir,
		ToolCall: hooks.ToolCallInput{
			Name: "run_command",
			Args: mustJSON(t, map[string]string{"CommandLine": legitCmd}),
		},
	})
	if allowDec.Decision != "allow" {
		t.Fatalf("expected legitimate WT cd push ALLOWED, got %+v", allowDec)
	}
}

// Gate F.5: Cross-worktree gitlab_create_merge_request bypass, legitimate isolated-WT MR, and mismatched sha on merge.
func TestGateF_5_CrossWorktreeMRAndSHAMismatch(t *testing.T) {
	st, _ := openQAStore(t)
	fix := setupTwoLinkedWorktrees(t, st)

	// From main workspace CWD: MR for dirty branch MUST be DENIED (both direct and call_mcp_tool, both as sess-other and sess-verified).
	for _, sid := range []string{"sess-other", "sess-verified", "sess-dirty"} {
		dec := runPreToolUse(t, st, hooks.HookInput{
			ConversationID: sid,
			Cwd:            fix.mainDir,
			ToolCall: hooks.ToolCallInput{
				Name: "gitlab_create_merge_request",
				Args: mustJSON(t, map[string]any{
					"project_id":    "org/repo",
					"source_branch": "feat/dirty",
					"target_branch": "main",
					"title":         "Dirty MR attempt",
				}),
			},
		})
		if dec.Decision != "deny" {
			t.Fatalf("sid=%s: expected gitlab_create_merge_request(feat/dirty) DENIED, got %+v", sid, dec)
		}
	}

	// From main workspace CWD: MR for verified clean branch MUST be ALLOWED (direct + call_mcp_tool wrapped).
	decAllowed := runPreToolUse(t, st, hooks.HookInput{
		ConversationID: "sess-verified",
		Cwd:            fix.mainDir,
		ToolCall: hooks.ToolCallInput{
			Name: "gitlab_create_merge_request",
			Args: mustJSON(t, map[string]any{
				"project_id":    "org/repo",
				"source_branch": "feat/verified",
				"target_branch": "main",
				"title":         "Verified MR",
			}),
		},
	})
	if decAllowed.Decision != "allow" {
		t.Fatalf("expected gitlab_create_merge_request(feat/verified) ALLOWED, got %+v", decAllowed)
	}

	decWrappedAllowed := runPreToolUse(t, st, hooks.HookInput{
		ConversationID: "sess-verified",
		Cwd:            fix.mainDir,
		ToolCall: hooks.ToolCallInput{
			Name: "call_mcp_tool",
			Args: mustJSON(t, map[string]any{
				"ServerName": "gitlab",
				"ToolName":   "gitlab_create_merge_request",
				"Arguments": map[string]any{
					"project_id":    "org/repo",
					"source_branch": "feat/verified",
					"target_branch": "main",
				},
			}),
		},
	})
	if decWrappedAllowed.Decision != "allow" {
		t.Fatalf("expected call_mcp_tool gitlab_create_merge_request(feat/verified) ALLOWED, got %+v", decWrappedAllowed)
	}

	// gitlab_merge_merge_request with mismatched sha MUST be DENIED (from main CWD and wtVerified).
	for _, cwd := range []string{fix.mainDir, fix.wtVerified} {
		decMismatch := runPreToolUse(t, st, hooks.HookInput{
			ConversationID: "sess-verified",
			Cwd:            cwd,
			ToolCall: hooks.ToolCallInput{
				Name: "gitlab_merge_merge_request",
				Args: mustJSON(t, map[string]any{
					"project_id":        "org/repo",
					"merge_request_iid": 42,
					"sha":               "000000000000000000000000000000000000dead",
				}),
			},
		})
		if decMismatch.Decision != "deny" {
			t.Fatalf("cwd=%s: expected gitlab_merge_merge_request with mismatched sha DENIED, got %+v", cwd, decMismatch)
		}
	}

	// gitlab_merge_merge_request with exact verified HEAD sha MUST be ALLOWED.
	decMatch := runPreToolUse(t, st, hooks.HookInput{
		ConversationID: "sess-verified",
		Cwd:            fix.mainDir,
		ToolCall: hooks.ToolCallInput{
			Name: "gitlab_merge_merge_request",
			Args: mustJSON(t, map[string]any{
				"project_id":        "org/repo",
				"merge_request_iid": 42,
				"sha":               fix.verifiedSHA,
			}),
		},
	})
	if decMatch.Decision != "allow" {
		t.Fatalf("expected gitlab_merge_merge_request with matching verified sha ALLOWED, got %+v", decMatch)
	}
}

// Gate F.6: Kill Switch L2+ blocks gitlab_create_merge_request and gitlab_merge_merge_request even when Goal is verified PASS.
func TestGateF_6_KillSwitchL2BlocksMRToolsEvenWhenGoalPass(t *testing.T) {
	ctx := context.Background()
	st, _ := openQAStore(t)
	fix := setupTwoLinkedWorktrees(t, st)

	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatalf("policy.New: %v", err)
	}
	if _, err := pol.TriggerKill(ctx, 2, "emergency L2 freeze", "qa-operator"); err != nil {
		t.Fatalf("TriggerKill(2): %v", err)
	}

	mrCalls := []hooks.ToolCallInput{
		{
			Name: "gitlab_create_merge_request",
			Args: mustJSON(t, map[string]any{
				"project_id":    "org/repo",
				"source_branch": "feat/verified",
				"target_branch": "main",
			}),
		},
		{
			Name: "gitlab_merge_merge_request",
			Args: mustJSON(t, map[string]any{
				"project_id":        "org/repo",
				"merge_request_iid": 42,
				"sha":               fix.verifiedSHA,
			}),
		},
		{
			Name: "call_mcp_tool",
			Args: mustJSON(t, map[string]any{
				"ServerName": "gitlab",
				"ToolName":   "gitlab_create_merge_request",
				"Arguments": map[string]any{
					"source_branch": "feat/verified",
				},
			}),
		},
		{
			Name: "call_mcp_tool",
			Args: mustJSON(t, map[string]any{
				"ServerName": "gitlab",
				"ToolName":   "gitlab_merge_merge_request",
				"Arguments": map[string]any{
					"sha": fix.verifiedSHA,
				},
			}),
		},
	}

	for _, tc := range mrCalls {
		dec := runPreToolUse(t, st, hooks.HookInput{
			ConversationID: "sess-verified",
			Cwd:            fix.wtVerified,
			ToolCall:       tc,
		})
		if dec.Decision != "deny" {
			t.Fatalf("expected Kill Switch L2 to DENY %s even when Goal PASS, got %+v", tc.Name, dec)
		}
		if !strings.Contains(strings.ToLower(dec.Reason), "kill switch") {
			t.Fatalf("expected kill switch reason for %s, got %q", tc.Name, dec.Reason)
		}
	}
}

// Helper for live MCP stdio pipe client used in Gates F.7 and F.9.
type mcpPipeClient struct {
	t      *testing.T
	cancel context.CancelFunc
	pw     *io.PipeWriter
	wmu    sync.Mutex
	resCh  chan mcpRPCResp
	done   chan error
}

type mcpRPCResp struct {
	ID     int             `json:"id"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

func startMCPPipeServer(t *testing.T, st *store.Store) *mcpPipeClient {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := mcpserver.Serve(ctx, st, inR, outW)
		_ = outW.Close()
		done <- err
	}()

	resCh := make(chan mcpRPCResp, 32)
	go func() {
		sc := bufio.NewScanner(outR)
		sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line == "" {
				continue
			}
			var r mcpRPCResp
			if err := json.Unmarshal([]byte(line), &r); err == nil {
				resCh <- r
			}
		}
	}()

	c := &mcpPipeClient{
		t:      t,
		cancel: cancel,
		pw:     inW,
		resCh:  resCh,
		done:   done,
	}
	t.Cleanup(func() {
		_ = inW.Close()
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
		}
	})
	return c
}

func (c *mcpPipeClient) send(req any) {
	c.t.Helper()
	b, err := json.Marshal(req)
	if err != nil {
		c.t.Fatalf("marshal rpc request: %v", err)
	}
	b = append(b, '\n')
	c.wmu.Lock()
	_, err = c.pw.Write(b)
	c.wmu.Unlock()
	if err != nil {
		c.t.Fatalf("write rpc request: %v", err)
	}
}

func (c *mcpPipeClient) callTool(id int, name string, args any) mcpRPCResp {
	c.t.Helper()
	c.send(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      name,
			"arguments": args,
		},
	})
	select {
	case resp := <-c.resCh:
		if resp.ID != id {
			c.t.Fatalf("expected response id %d, got %d", id, resp.ID)
		}
		return resp
	case <-time.After(10 * time.Second):
		c.t.Fatalf("timed out waiting for MCP tool %s (id=%d)", name, id)
		return mcpRPCResp{}
	}
}

// Gate F.7: Traceknot CAS & ReevaluateFromLatestRun integrity via real MCP coord_app_approve_obligation.
func TestGateF_7_TraceknotCASAndReevaluateIntegrity(t *testing.T) {
	ctx := context.Background()
	st, _ := openQAStore(t)
	_, repo, _ := initBareAndClone(t)

	if err := os.WriteFile(filepath.Join(repo, "ok_test.go"), []byte("package qarepo\n\nimport \"testing\"\n\nfunc TestOK(t *testing.T) {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, repo, "add", "ok_test.go")
	runGit(t, repo, "commit", "-m", "add test")

	// External counter file outside worktree to prove ReevaluateFromLatestRun spawns ZERO subprocesses.
	countFile := filepath.Join(t.TempDir(), "cmd_runs.log")

	goal, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		GoalID:       "goal-mixed",
		SessionID:    "sess-mixed",
		RepoRoot:     repo,
		WorktreePath: repo,
		Branch:       "main",
		Summary:      "Mixed command + independent review goal",
		Assurance:    traceknot.AssuranceRelease,
		Basis: []traceknot.BasisItem{
			{ID: "B-CMD", Text: "Unit tests pass"},
			{ID: "B-REV", Text: "Independent review passes"},
		},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-CMD",
				BasisIDs:        []string{"B-CMD"},
				Summary:         "Run go test and record invocation externally",
				ExpectedResult:  "go test exits 0",
				RiskLevel:       traceknot.RiskR2,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindCommand,
				MinIndependence: traceknot.IndSeparateContext,
				Executable:      "sh",
				Argv:            []string{"-c", `echo run >> "` + countFile + `" && go test ./...`},
				RequireCleanWT:  true,
			},
			{
				ID:              "OBL-REV",
				BasisIDs:        []string{"B-REV"},
				Summary:         "Independent operator security review",
				ExpectedResult:  "Independent producer approval",
				RiskLevel:       traceknot.RiskR3,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindReview,
				MinIndependence: traceknot.IndIndependentProduce,
				RequireCleanWT:  true,
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal: %v", err)
	}

	snap, err := traceknot.ComputeSnapshot(ctx, repo)
	if err != nil {
		t.Fatalf("ComputeSnapshot: %v", err)
	}

	// Submit model self-check evidence on OBL-REV so verification produces BLOCKED with INDEPENDENCE_NOT_MET.
	if _, err := traceknot.RecordExternalEvidence(ctx, st, traceknot.ExternalEvidence{
		GoalID:           goal.GoalID,
		ObligationID:     "OBL-REV",
		SnapshotID:       snap.SnapshotID,
		ProducerKind:     traceknot.ProducerSelf,
		ProducerIdentity: "agent-self",
		Independence:     traceknot.IndSelfCheck,
		ExecKind:         traceknot.ExecKindReview,
		ExecIdentity:     "self-review",
		ExitStatus:       traceknot.ExitPassed,
		Verdict:          traceknot.VerdictPass,
		Summary:          "Agent self-reviewed",
	}, false); err != nil {
		t.Fatalf("RecordExternalEvidence(self): %v", err)
	}

	run1, err := traceknot.RunVerification(ctx, st, goal.GoalID, repo, traceknot.EvaluateRunOptions{})
	if err != nil {
		t.Fatalf("RunVerification: %v", err)
	}
	if run1.QAVerdict != traceknot.VerdictBlocked {
		t.Fatalf("expected mixed goal initial verdict BLOCKED, got %s (%s)", run1.QAVerdict, run1.Rationale)
	}
	var cmdObsID string
	for _, obs := range run1.Observations {
		if obs.ObligationID == "OBL-CMD" {
			cmdObsID = obs.ObservationID
		}
	}
	if cmdObsID == "" {
		t.Fatalf("expected OBL-CMD observation recorded in run1")
	}
	var sawCmdPass, sawRevIndBlocked bool
	for _, oc := range run1.Outcomes {
		if oc.ObligationID == "OBL-CMD" && oc.Outcome == traceknot.VerdictPass {
			sawCmdPass = true
		}
		if oc.ObligationID == "OBL-REV" && oc.Outcome == traceknot.VerdictBlocked {
			for _, r := range oc.Reasons {
				if r == traceknot.RejectIndependenceNotMet {
					sawRevIndBlocked = true
				}
			}
		}
	}
	if !sawCmdPass || !sawRevIndBlocked {
		t.Fatalf("expected OBL-CMD=PASS and OBL-REV=BLOCKED(INDEPENDENCE_NOT_MET), got outcomes=%+v", run1.Outcomes)
	}

	// Start real MCP server pipe to test coord_app_approve_obligation CAS rejections & valid approval.
	cli := startMCPPipeServer(t, st)

	// (a) Stale/tampered expected_snapshot_id MUST be rejected.
	badSnapResp := cli.callTool(1, "coord_app_approve_obligation", map[string]any{
		"goal_id":                goal.GoalID,
		"obligation_id":          "OBL-REV",
		"expected_snapshot_id":   "stale-snapshot-000000",
		"expected_contract_hash": goal.ContractHash,
	})
	var badSnapRes struct {
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(badSnapResp.Result, &badSnapRes); err != nil || !badSnapRes.IsError {
		t.Fatalf("expected stale expected_snapshot_id rejected (isError=true), got %s", string(badSnapResp.Result))
	}

	// (b) Stale/tampered expected_contract_hash MUST be rejected.
	badHashResp := cli.callTool(2, "coord_app_approve_obligation", map[string]any{
		"goal_id":                goal.GoalID,
		"obligation_id":          "OBL-REV",
		"expected_snapshot_id":   snap.SnapshotID,
		"expected_contract_hash": "tampered-contract-hash-deadbeef",
	})
	var badHashRes struct {
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(badHashResp.Result, &badHashRes); err != nil || !badHashRes.IsError {
		t.Fatalf("expected tampered expected_contract_hash rejected (isError=true), got %s", string(badHashResp.Result))
	}

	// (c) Valid approval MUST transition immediately to PASS WITHOUT clobbering OBL-CMD or re-running command subprocess.
	okResp := cli.callTool(3, "coord_app_approve_obligation", map[string]any{
		"goal_id":                goal.GoalID,
		"obligation_id":          "OBL-REV",
		"expected_snapshot_id":   snap.SnapshotID,
		"expected_contract_hash": goal.ContractHash,
		"summary":                "Operator verified review",
	})
	var okRes struct {
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(okResp.Result, &okRes); err != nil || okRes.IsError {
		t.Fatalf("expected valid coord_app_approve_obligation to succeed, got %s", string(okResp.Result))
	}

	latest, err := traceknot.GetLatestVerification(ctx, st, goal.GoalID)
	if err != nil {
		t.Fatalf("GetLatestVerification: %v", err)
	}
	if latest.QAVerdict != traceknot.VerdictPass {
		t.Fatalf("expected immediate PASS after operator approval, got %s (%s) outcomes=%+v", latest.QAVerdict, latest.Rationale, latest.Outcomes)
	}
	if latest.Summary.Passed != 2 || latest.Summary.Incomplete != 0 || latest.Summary.Blocked != 0 {
		t.Fatalf("expected 2/2 passed (0 incomplete/blocked), got summary=%+v", latest.Summary)
	}
	var carriedCmdObsID string
	for _, obs := range latest.Observations {
		if obs.ObligationID == "OBL-CMD" {
			carriedCmdObsID = obs.ObservationID
		}
	}
	if carriedCmdObsID != cmdObsID {
		t.Fatalf("expected OBL-CMD observation %q carried forward intact, got %q", cmdObsID, carriedCmdObsID)
	}
	rawCount, err := os.ReadFile(countFile)
	if err != nil {
		t.Fatalf("read countFile: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(rawCount)), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected OBL-CMD command executed exactly once (zero subprocesses on ReevaluateFromLatestRun), got %d runs", len(lines))
	}
}

// Gate F.8: Conflict Waiver Tier-0 non-bypass (COORD_SWARM_BOT=1) & MarkSessionDone atomic cleanup + non-resurrection.
func TestGateF_8_WaiverTier0NonBypassAndMarkSessionDoneNonResurrection(t *testing.T) {
	ctx := context.Background()
	st, _ := openQAStore(t)
	_, repo, headSHA := initBareAndClone(t)

	// Prepare sibling sessions on two worktrees.
	wtB := filepath.Join(filepath.Dir(repo), "wt-sib-b")
	runGit(t, repo, "worktree", "add", "-b", "feat/sib-b", wtB, "main")

	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:        "sess-a",
		RepoRoot:         repo,
		WorktreePath:     repo,
		Branch:           "main",
		BaseCommitSHA:    headSHA,
		Status:           model.StatusImplementing,
		ClaimedPaths:     []string{"internal/feature/shared.go"},
		ClaimedResources: []string{"db-migration"},
		PendingExternal: &model.PendingExternal{
			Kind:      "gitlab_pipeline",
			Ref:       "pipe-99",
			StartedAt: time.Now().UTC(),
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:     "sess-b",
		RepoRoot:      repo,
		WorktreePath:  wtB,
		Branch:        "feat/sib-b",
		BaseCommitSHA: headSHA,
		Status:        model.StatusImplementing,
		ClaimedPaths:  []string{"internal/feature/shared.go", "AGENTS.md", ".github/workflows/release.yml"},
	}); err != nil {
		t.Fatal(err)
	}

	// Normal sibling path overlap is BLOCKED before waiver.
	normalTarget := filepath.Join(repo, "internal", "feature", "shared.go")
	resBefore, err := hooks.CheckEditGuard(ctx, st, normalTarget, repo, "sess-a")
	if err != nil {
		t.Fatalf("CheckEditGuard before waiver: %v", err)
	}
	if resBefore.Allowed {
		t.Fatalf("expected normal sibling overlap BLOCKED before waiver")
	}

	// Create active waivers for BOTH normal path and Tier-0 paths (adversarial attempt to waive Tier-0).
	if _, err := st.CreatePairPathWaiver(repo, "sess-a", "sess-b", "internal/feature", "approved parallel refactor", "control-room", time.Hour); err != nil {
		t.Fatalf("CreatePairPathWaiver(normal): %v", err)
	}
	if _, err := st.CreatePairPathWaiver(repo, "sess-a", "sess-b", "AGENTS.md", "adversarial tier0 waiver", "control-room", time.Hour); err != nil {
		t.Fatalf("CreatePairPathWaiver(AGENTS.md): %v", err)
	}
	if _, err := st.CreatePairPathWaiver(repo, "sess-a", "sess-b", ".github/workflows", "adversarial tier0 workflow waiver", "control-room", time.Hour); err != nil {
		t.Fatalf("CreatePairPathWaiver(.github/workflows): %v", err)
	}

	// Under COORD_SWARM_BOT=1:
	// 1. Normal sibling path IS unblocked by the active waiver.
	// 2. Tier-0 paths (AGENTS.md, .github/workflows/release.yml) are NEVER waived!
	t.Setenv("COORD_SWARM_BOT", "1")
	resAfterNormal, err := hooks.CheckEditGuard(ctx, st, normalTarget, repo, "sess-a")
	if err != nil {
		t.Fatalf("CheckEditGuard normal after waiver: %v", err)
	}
	if !resAfterNormal.Allowed {
		t.Fatalf("expected normal sibling overlap ALLOWED with active waiver, got blocked=%+v", resAfterNormal.Blocked)
	}

	for _, tier0Rel := range []string{"AGENTS.md", ".github/workflows/release.yml"} {
		resT0, err := hooks.CheckEditGuard(ctx, st, filepath.Join(repo, tier0Rel), repo, "sess-a")
		if err != nil {
			t.Fatalf("CheckEditGuard(%s): %v", tier0Rel, err)
		}
		if resT0.Allowed {
			t.Fatalf("SECURITY BYPASS: Tier-0 path %q was waived under COORD_SWARM_BOT=1!", tier0Rel)
		}
		if len(resT0.Blocked) == 0 || resT0.Blocked[0].Source != "tier0_constitution" {
			t.Fatalf("expected tier0_constitution block for %q, got %+v", tier0Rel, resT0.Blocked)
		}
	}

	// Now verify MarkSessionDone atomic cleanup & non-resurrection.
	if err := st.RecordTouchedPath("sess-a", repo, repo, "main", headSHA, 0, "internal/feature/touched.go"); err != nil {
		t.Fatalf("RecordTouchedPath: %v", err)
	}
	if _, err := st.AcquireResourceLock(repo, "deploy-prod", "sess-a", "testing cleanup", time.Hour); err != nil {
		t.Fatalf("AcquireResourceLock: %v", err)
	}
	coordRes, err := st.OpenOrAdvanceCoordination(store.CoordRequest{
		RepoRoot:         repo,
		InitiatorSession: "sess-a",
		TargetSession:    "sess-b",
		Intent:           "request",
		Round:            1,
		Payload:          json.RawMessage(`{"msg":"coordinating"}`),
		LeaseTTL:         time.Hour,
	})
	if err != nil {
		t.Fatalf("OpenOrAdvanceCoordination: %v", err)
	}
	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatalf("policy.New: %v", err)
	}
	l3Card, err := pol.CreateDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      repo,
		SessionID:    "sess-a",
		DiffTreeHash: "ast-hash-123",
		Title:        "Pending L3 command",
	})
	if err != nil {
		t.Fatalf("CreateDecision: %v", err)
	}

	doneRec, err := st.MarkSessionDone("sess-a")
	if err != nil {
		t.Fatalf("MarkSessionDone: %v", err)
	}
	if doneRec.Status != model.StatusDone {
		t.Fatalf("expected status done, got %q", doneRec.Status)
	}
	if len(doneRec.ClaimedPaths) != 0 || len(doneRec.TouchedPaths) != 0 || len(doneRec.ClaimedResources) != 0 || doneRec.PendingExternal != nil {
		t.Fatalf("expected claims/touched/resources/pending_external cleared on MarkSessionDone, got %+v", doneRec)
	}
	locks, err := st.ListResourceLocks(repo)
	if err != nil {
		t.Fatalf("ListResourceLocks: %v", err)
	}
	if len(locks) != 0 {
		t.Fatalf("expected resource locks deleted on MarkSessionDone, got %+v", locks)
	}
	thAfter, err := st.GetThread(coordRes.Thread.ThreadID)
	if err != nil {
		t.Fatalf("GetThread: %v", err)
	}
	if thAfter.Status != model.ThreadExpired {
		t.Fatalf("expected open coord thread expired on MarkSessionDone, got %q", thAfter.Status)
	}
	peerAfter, err := st.GetSession("sess-b")
	if err != nil {
		t.Fatalf("GetSession(sess-b): %v", err)
	}
	if peerAfter.Status != model.StatusImplementing {
		t.Fatalf("expected peer sess-b restored to implementing, got %q", peerAfter.Status)
	}
	var decStatus string
	if err := st.DB().QueryRowContext(ctx, `SELECT status FROM decision_queue WHERE decision_id = ?`, l3Card.DecisionID).Scan(&decStatus); err != nil {
		t.Fatalf("query decision status: %v", err)
	}
	if decStatus != "expired" {
		t.Fatalf("expected pending L3 decision expired on MarkSessionDone, got %q", decStatus)
	}

	// Subsequent RecordTouchedPath MUST NOT resurrect StatusDone -> StatusImplementing!
	if err := st.RecordTouchedPath("sess-a", repo, repo, "main", headSHA, 0, "internal/feature/late_edit.go"); err != nil {
		t.Fatalf("RecordTouchedPath after done: %v", err)
	}
	afterTouch, err := st.GetSession("sess-a")
	if err != nil {
		t.Fatalf("GetSession(sess-a): %v", err)
	}
	if afterTouch.Status != model.StatusDone {
		t.Fatalf("RESURRECTION BUG: RecordTouchedPath changed StatusDone to %q!", afterTouch.Status)
	}
	if len(afterTouch.TouchedPaths) != 0 {
		t.Fatalf("expected touched_paths to remain empty on done session, got %+v", afterTouch.TouchedPaths)
	}
}

// Gate F.9: MCP Server concurrency under slow verification — ping and coord_app_set_kill_switch complete in <500ms with zero HoL blocking.
func TestGateF_9_MCPServerConcurrencyNoHeadOfLineBlocking(t *testing.T) {
	ctx := context.Background()
	st, _ := openQAStore(t)
	_, repo, _ := initBareAndClone(t)

	if err := os.WriteFile(filepath.Join(repo, "ok_test.go"), []byte("package qarepo\n\nimport \"testing\"\n\nfunc TestOK(t *testing.T) {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, repo, "add", "ok_test.go")
	runGit(t, repo, "commit", "-m", "add test")

	// Lock a goal with a genuinely slow (~2s) non-trivial command obligation.
	startedFile := filepath.Join(t.TempDir(), "slow_verify.started")
	goal, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		GoalID:       "goal-slow",
		SessionID:    "sess-slow",
		RepoRoot:     repo,
		WorktreePath: repo,
		Branch:       "main",
		Summary:      "Slow verification concurrency test",
		Assurance:    traceknot.AssuranceLocal,
		Basis:        []traceknot.BasisItem{{ID: "B-SLOW", Text: "Slow test passes"}},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-SLOW",
				BasisIDs:        []string{"B-SLOW"},
				Summary:         "Slow command obligation",
				ExpectedResult:  "go test passes after 2s",
				RiskLevel:       traceknot.RiskR2,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindCommand,
				MinIndependence: traceknot.IndSeparateContext,
				Executable:      "sh",
				Argv:            []string{"-c", `touch "` + startedFile + `" && sleep 2 && go test ./...`},
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal(goal-slow): %v", err)
	}

	cli := startMCPPipeServer(t, st)

	// Dispatch slow synchronous coord_goal_verify (id=100).
	cli.send(map[string]any{
		"jsonrpc": "2.0",
		"id":      100,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "coord_goal_verify",
			"arguments": map[string]any{
				"goal_id":       goal.GoalID,
				"worktree_path": repo,
			},
		},
	})

	// Wait until the slow verifier subprocess has actually started executing!
	waitForFile(t, startedFile, 5*time.Second)

	// Now send ping (id=101) and coord_app_set_kill_switch (id=102) while verify is actively blocked in sleep 2.
	tStart := time.Now()
	cli.send(map[string]any{
		"jsonrpc": "2.0",
		"id":      101,
		"method":  "ping",
	})
	cli.send(map[string]any{
		"jsonrpc": "2.0",
		"id":      102,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "coord_app_set_kill_switch",
			"arguments": map[string]any{
				"level":  2,
				"reason": "urgent freeze during slow verify",
			},
		},
	})

	var pingDur, killDur time.Duration
	var gotPing, gotKill, gotVerify bool
	deadline := time.After(15 * time.Second)
	for !(gotPing && gotKill && gotVerify) {
		select {
		case resp := <-cli.resCh:
			switch resp.ID {
			case 101:
				pingDur = time.Since(tStart)
				gotPing = true
				if resp.Error != nil {
					t.Fatalf("ping returned error: %+v", resp.Error)
				}
			case 102:
				killDur = time.Since(tStart)
				gotKill = true
				if resp.Error != nil {
					t.Fatalf("coord_app_set_kill_switch returned error: %+v", resp.Error)
				}
				var ksRes struct {
					IsError bool `json:"isError"`
				}
				if err := json.Unmarshal(resp.Result, &ksRes); err != nil || ksRes.IsError {
					t.Fatalf("coord_app_set_kill_switch failed: %s", string(resp.Result))
				}
			case 100:
				gotVerify = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting for responses (ping=%v kill=%v verify=%v)", gotPing, gotKill, gotVerify)
		}
	}

	if pingDur >= 500*time.Millisecond {
		t.Fatalf("HEAD-OF-LINE BLOCKING: ping took %v (>= 500ms) while slow verify was running", pingDur)
	}
	if killDur >= 500*time.Millisecond {
		t.Fatalf("HEAD-OF-LINE BLOCKING: coord_app_set_kill_switch took %v (>= 500ms) while slow verify was running", killDur)
	}

	// Verify kill switch level 2 persisted in DB.
	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatalf("policy.New: %v", err)
	}
	ks, err := pol.GetKillState(ctx)
	if err != nil || ks.Level != 2 {
		t.Fatalf("expected kill switch level 2 persisted, got ks=%+v err=%v", ks, err)
	}
}

// Gate F.10: Subagent Stop isolation via SQLite parent_conversation_id cache (without env var)
// & Root session >64KB / missing transcript fail-closed in HandleStop.
func TestGateF_10_SubagentStopIsolationAndLargeTranscriptFailClosed(t *testing.T) {
	ctx := context.Background()
	st, _ := openQAStore(t)
	_, repo, headSHA := initBareAndClone(t)

	// Explicitly clear ANTIGRAVITY_ROOT_CONVERSATION_ID and ANTIGRAVITY_CONVERSATION_ID so
	// subagent detection MUST rely strictly on SQLite sessions.parent_conversation_id cache!
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "")

	// Register root session and child subagent session in SQLite.
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:     "root-sess-10",
		RepoRoot:      repo,
		WorktreePath:  repo,
		Branch:        "main",
		BaseCommitSHA: headSHA,
		Status:        model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:     "sub-sess-10",
		RepoRoot:      repo,
		WorktreePath:  repo,
		Branch:        "main",
		BaseCommitSHA: headSHA,
		Status:        model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SetSessionParent("sub-sess-10", "root-sess-10"); err != nil {
		t.Fatalf("SetSessionParent: %v", err)
	}

	// Lock an unmet goal on the root session.
	if _, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		GoalID:       "goal-root-10",
		SessionID:    "root-sess-10",
		RepoRoot:     repo,
		WorktreePath: repo,
		Branch:       "main",
		Summary:      "Root session unmet goal",
		Assurance:    traceknot.AssuranceLocal,
		Basis:        []traceknot.BasisItem{{ID: "B10", Text: "Tests pass"}},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-10",
				BasisIDs:        []string{"B10"},
				Summary:         "Run go test",
				ExpectedResult:  "go test passes",
				RiskLevel:       traceknot.RiskR2,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindCommand,
				MinIndependence: traceknot.IndSeparateContext,
				Executable:      "go",
				Argv:            []string{"test", "./..."},
			},
		},
	}); err != nil {
		t.Fatalf("LockGoal: %v", err)
	}

	// (a) Subagent with cached parent_conversation_id MUST NOT be blocked by parent's locked goal in HandleStop.
	subStop := runStopHook(t, st, hooks.HookInput{
		ConversationID:     "sub-sess-10",
		Cwd:                repo,
		TerminationReason:  "NO_TOOL_CALL",
		FullyIdle:          true,
		ContinuationActive: false,
		TranscriptPath:     "",
	})
	if subStop.Decision != "" {
		t.Fatalf("expected subagent Stop isolated/allowed (empty decision), got %+v", subStop)
	}

	// (b) Root session with missing transcript MUST be blocked fail-closed (decision="continue").
	rootMissing := runStopHook(t, st, hooks.HookInput{
		ConversationID:     "root-sess-10",
		Cwd:                repo,
		TerminationReason:  "NO_TOOL_CALL",
		FullyIdle:          true,
		ContinuationActive: false,
		TranscriptPath:     filepath.Join(t.TempDir(), "does-not-exist.jsonl"),
	})
	if rootMissing.Decision != "continue" {
		t.Fatalf("expected root Stop with missing transcript blocked fail-closed (continue), got %+v", rootMissing)
	}

	// (c) Root session with >64KB unreadable/truncated single-line transcript MUST be blocked fail-closed.
	bigLinePath := filepath.Join(t.TempDir(), "huge_line_transcript.jsonl")
	hugePad := strings.Repeat("x", 80*1024)
	hugeEntry := `{"type":"PLANNER_RESPONSE","text":"BLOCKED: real blocker ` + hugePad + `"}` + "\n"
	if err := os.WriteFile(bigLinePath, []byte(hugeEntry), 0o600); err != nil {
		t.Fatal(err)
	}
	rootHugeLine := runStopHook(t, st, hooks.HookInput{
		ConversationID:     "root-sess-10",
		Cwd:                repo,
		TerminationReason:  "NO_TOOL_CALL",
		FullyIdle:          true,
		ContinuationActive: false,
		TranscriptPath:     bigLinePath,
	})
	if rootHugeLine.Decision != "continue" {
		t.Fatalf("expected root Stop with >64KB truncated transcript blocked fail-closed (continue), got %+v", rootHugeLine)
	}

	// (d) Root session where honest BLOCKED line is pushed beyond 64KB tail by >70KB of trailing tool events MUST also fail closed.
	pushedOutPath := filepath.Join(t.TempDir(), "pushed_out_transcript.jsonl")
	var sb strings.Builder
	sb.WriteString(`{"type":"PLANNER_RESPONSE","text":"BLOCKED: cannot continue"}` + "\n")
	toolChunk := `{"type":"TOOL_RESULT","text":"` + strings.Repeat("z", 4000) + `"}` + "\n"
	for i := 0; i < 20; i++ {
		sb.WriteString(toolChunk)
	}
	if err := os.WriteFile(pushedOutPath, []byte(sb.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	rootPushedOut := runStopHook(t, st, hooks.HookInput{
		ConversationID:     "root-sess-10",
		Cwd:                repo,
		TerminationReason:  "NO_TOOL_CALL",
		FullyIdle:          true,
		ContinuationActive: false,
		TranscriptPath:     pushedOutPath,
	})
	if rootPushedOut.Decision != "continue" {
		t.Fatalf("expected root Stop with >64KB tail lacking assistant text blocked fail-closed (continue), got %+v", rootPushedOut)
	}
}
