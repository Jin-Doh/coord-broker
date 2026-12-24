package hooks

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/Jin-Doh/coord-broker/internal/daemon"
	"github.com/Jin-Doh/coord-broker/internal/store"
	"github.com/Jin-Doh/coord-broker/internal/traceknot"
)

func TestIsCodeFilePath(t *testing.T) {
	wantTrue := []string{
		"internal/hooks/hooks.go",
		"web/src/App.tsx",
		"web/src/util.ts",
		"scripts/check.js",
		"web/src/Widget.jsx",
		"tools/analyze.py",
		"crates/core/src/lib.rs",
		"db/migrations/0001_init.sql",
		"scripts/release.sh",
		".gitlab-ci.yml",
		".github/workflows/ci.yaml",
		"tsconfig.json",
		".coord-policy.json",
	}
	for _, p := range wantTrue {
		if !IsCodeFilePath(p) {
			t.Errorf("IsCodeFilePath(%q) = false, want true", p)
		}
	}

	wantFalse := []string{
		"",
		"README.md",
		"docs/notes.txt",
		"assets/logo.png",
		"assets/icon.svg",
		"go.sum",
		"package-lock.json",
		"web/package-lock.json",
		"bun.lock",
		"web/bun.lock",
		"pnpm-lock.yaml",
	}
	for _, p := range wantFalse {
		if IsCodeFilePath(p) {
			t.Errorf("IsCodeFilePath(%q) = true, want false", p)
		}
	}
}

func TestShouldTriggerAutoGoalOnEdit(t *testing.T) {
	cases := []struct {
		name  string
		paths []string
		want  bool
	}{
		{"empty", nil, false},
		{"docs only", []string{"README.md", "docs/a.txt", "assets/a.svg"}, false},
		{"single normal code file", []string{"internal/foo/a.go"}, false},
		{"duplicate same code file", []string{"internal/foo/a.go", "./internal/foo/a.go"}, false},
		{"1 code file plus docs and lockfiles", []string{"internal/foo/a.go", "README.md", "go.sum", "package-lock.json"}, false},
		{"2 distinct code files", []string{"internal/foo/a.go", "internal/foo/b.go"}, true},
		{"1 migration file", []string{"db/migrations/0001_init.sql"}, true},
		{"1 top-level migrations file", []string{"migrations/0001_init.sql"}, true},
		{"1 auth file", []string{"internal/auth/token.go"}, true},
		{"1 security file", []string{"internal/security/policy.go"}, true},
		{"1 github workflow file", []string{".github/workflows/ci.yml"}, true},
		{"1 gitlab ci file", []string{".gitlab-ci.yml"}, true},
		{"markdown under auth dir is not code", []string{"auth/README.md"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ShouldTriggerAutoGoalOnEdit(tc.paths); got != tc.want {
				t.Fatalf("ShouldTriggerAutoGoalOnEdit(%v) = %v, want %v", tc.paths, got, tc.want)
			}
		})
	}
}

func TestExtractFirstUserPrompt(t *testing.T) {
	// 1. Missing or empty path returns "".
	if got := ExtractFirstUserPrompt(""); got != "" {
		t.Fatalf("expected empty string for empty path, got %q", got)
	}
	if got := ExtractFirstUserPrompt(filepath.Join(t.TempDir(), "missing.jsonl")); got != "" {
		t.Fatalf("expected empty string for missing file, got %q", got)
	}

	// 2. Skips SYSTEM_MESSAGE, system-injected tags, and PLANNER_RESPONSE; picks first real user prompt.
	tr1 := filepath.Join(t.TempDir(), "transcript.jsonl")
	lines := []string{
		`{"type":"SYSTEM_MESSAGE","content":"system bootstrap"}`,
		`{"type":"USER_INPUT","content":"<SYSTEM_MESSAGE>internal hook notice</SYSTEM_MESSAGE>"}`,
		`{"type":"USER_INPUT","content":"[coord-broker] active sibling warning"}`,
		`{"type":"PLANNER_RESPONSE","content":"assistant reply"}`,
		`{"type":"USER_INPUT","content":"  Fix Bug B1   in rescue.go\nand add regression tests  "}`,
		`{"type":"USER_INPUT","content":"second user message should be ignored"}`,
	}
	if err := os.WriteFile(tr1, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := ExtractFirstUserPrompt(tr1); got != "Fix Bug B1 in rescue.go and add regression tests" {
		t.Fatalf("ExtractFirstUserPrompt(tr1) = %q", got)
	}

	// 3. Supports nested message.role=user with block content & truncates cleanly at 200 UTF-8 runes.
	longKorean := strings.Repeat("가나다라마바사아자차", 25) // 250 runes
	tr2 := filepath.Join(t.TempDir(), "transcript_korean.jsonl")
	content := `{"role":"system","content":"ignore me"}` + "\n" +
		`{"type":"message","message":{"role":"user","content":[{"text":"` + longKorean + `"}]}}` + "\n"
	if err := os.WriteFile(tr2, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	got := ExtractFirstUserPrompt(tr2)
	if !utf8.ValidString(got) {
		t.Fatalf("truncated prompt is not valid UTF-8")
	}
	if gotRunes := utf8.RuneCountInString(got); gotRunes != 200 {
		t.Fatalf("expected 200 runes, got %d (%q)", gotRunes, got)
	}
}

func TestAutoGoalTriggerEndToEnd(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "autogoal.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	wt := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, "git", append([]string{"-C", wt}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	runGit("init", "-b", "feat/auto-goal")
	runGit("config", "user.name", "Test")
	runGit("config", "user.email", "test@example.com")
	for _, f := range []string{"go.mod", "a.go", "b.go", "README.md"} {
		body := "package main\n"
		if f == "go.mod" {
			body = "module example.com/test\n\ngo 1.24\n"
		} else if f == "README.md" {
			body = "# doc\n"
		}
		if err := os.WriteFile(filepath.Join(wt, f), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	runGit("add", ".")
	runGit("commit", "-m", "init")

	postEdit := func(sid, rel string) {
		t.Helper()
		args, _ := json.Marshal(map[string]any{"Path": filepath.Join(wt, rel)})
		if _, err := HandlePostToolUse(ctx, st, HookInput{
			ConversationID: sid,
			Cwd:            wt,
			ToolCall:       ToolCallInput{Name: "edit_file", Args: args},
		}); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Editing 2 code files auto-locks a Goal idempotently and enqueues auto-goal notice once.
	postEdit("s-two-files", "a.go")
	if g, gErr := traceknot.GetActiveGoalForSession(ctx, st, "s-two-files"); gErr == nil && g != nil {
		t.Fatalf("expected no auto-goal after 1 normal code file, got %+v", g)
	}
	postEdit("s-two-files", "b.go")
	g1, gErr := traceknot.GetActiveGoalForSession(ctx, st, "s-two-files")
	if gErr != nil || g1 == nil {
		t.Fatalf("expected auto-goal after 2 code files, err=%v", gErr)
	}
	// Editing again stays idempotent (no duplicate injection).
	postEdit("s-two-files", "a.go")
	injs, err := daemon.PopPendingInjections(ctx, st, "s-two-files", true)
	if err != nil {
		t.Fatal(err)
	}
	autoCount := 0
	for _, inj := range injs {
		if inj.Source == "auto-goal" {
			autoCount++
		}
	}
	if autoCount != 1 {
		t.Fatalf("expected exactly 1 auto-goal injection, got %d (%+v)", autoCount, injs)
	}

	// 2. Editing 1 doc file (.md) does NOT auto-lock.
	postEdit("s-doc-only", "README.md")
	if g, gErr := traceknot.GetActiveGoalForSession(ctx, st, "s-doc-only"); gErr == nil && g != nil {
		t.Fatalf("expected no auto-goal for README.md, got %+v", g)
	}

	// 3. COORD_DISABLE_AUTO_GOAL=1 disables auto-lock.
	t.Setenv("COORD_DISABLE_AUTO_GOAL", "1")
	postEdit("s-disabled", "a.go")
	postEdit("s-disabled", "b.go")
	if g, gErr := traceknot.GetActiveGoalForSession(ctx, st, "s-disabled"); gErr == nil && g != nil {
		t.Fatalf("expected auto-goal disabled when COORD_DISABLE_AUTO_GOAL=1, got %+v", g)
	}

	// 4. Attempting git push after touching 1 code file with no prior goal auto-locks and blocks push.
	t.Setenv("COORD_DISABLE_AUTO_GOAL", "")
	wtPush := t.TempDir()
	runGitPush := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, "git", append([]string{"-C", wtPush}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	runGitPush("init", "-b", "feat/auto-goal-push")
	runGitPush("config", "user.name", "Test")
	runGitPush("config", "user.email", "test@example.com")
	if err := os.WriteFile(filepath.Join(wtPush, "go.mod"), []byte("module example.com/push\n\ngo 1.24\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wtPush, "a.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitPush("add", ".")
	runGitPush("commit", "-m", "init")

	pushEditArgs, _ := json.Marshal(map[string]any{"Path": filepath.Join(wtPush, "a.go")})
	if _, err := HandlePostToolUse(ctx, st, HookInput{
		ConversationID: "s-push",
		Cwd:            wtPush,
		ToolCall:       ToolCallInput{Name: "edit_file", Args: pushEditArgs},
	}); err != nil {
		t.Fatal(err)
	}
	if g, gErr := traceknot.GetActiveGoalForSession(ctx, st, "s-push"); gErr == nil && g != nil {
		t.Fatalf("expected no auto-goal before push after 1 normal code file, got %+v", g)
	}
	pushArgs, _ := json.Marshal(map[string]any{"CommandLine": "git push origin feat/auto-goal-push"})
	raw, err := HandlePreToolUseWithStore(ctx, st, HookInput{
		ConversationID: "s-push",
		Cwd:            wtPush,
		ToolCall:       ToolCallInput{Name: "run_command", Args: pushArgs},
	})
	if err != nil {
		t.Fatal(err)
	}
	var dec decisionOutput
	if err := json.Unmarshal(raw, &dec); err != nil {
		t.Fatal(err)
	}
	if dec.Decision != "deny" {
		t.Fatalf("expected git push denied after auto-locking goal for unverified code file, got %+v", dec)
	}
	gPush, gErr := traceknot.GetActiveGoalForSession(ctx, st, "s-push")
	if gErr != nil || gPush == nil {
		t.Fatalf("expected auto-goal locked on push attempt, err=%v, dec=%+v", gErr, dec)
	}
}
