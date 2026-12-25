package bridge

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

func TestBuildHeadlessArgsWarmAndCold(t *testing.T) {
	warmCensor := buildHeadlessCensorArgs("audit", true)
	for _, flag := range []string{"--effort", "medium", "--mode", "plan", "--sandbox"} {
		if !slices.Contains(warmCensor, flag) {
			t.Fatalf("warm censor args missing %q: %v", flag, warmCensor)
		}
	}
	if slices.Contains(warmCensor, "--server") || slices.Contains(warmCensor, "--disable-slash-commands") || slices.Contains(warmCensor, "--dangerously-skip-permissions") {
		t.Fatalf("censor print mode must stay strictly sandboxed without --dangerously-skip-permissions: %v", warmCensor)
	}
	coldCensor := buildHeadlessCensorArgs("audit", false)
	if len(coldCensor) != 9 || slices.Contains(coldCensor, "--effort") {
		t.Fatalf("cold censor args must preserve exact 9-entry contract: %v", coldCensor)
	}
	warmPatch := buildHeadlessPatchArgs("fix bug", true)
	for _, flag := range []string{"--mode", "auto", "--dangerously-skip-permissions", "--print-timeout", agyPatchPrintTimeout} {
		if !slices.Contains(warmPatch, flag) {
			t.Fatalf("warm patch args missing %q: %v", flag, warmPatch)
		}
	}
	if slices.Contains(warmPatch, "--server") || slices.Contains(warmPatch, "--disable-slash-commands") || slices.Contains(warmPatch, "--sandbox") {
		t.Fatalf("patch print mode must omit --server/--disable-slash-commands/--sandbox: %v", warmPatch)
	}
}

func TestParseHeadlessPatchEnvelopeDirectAndNested(t *testing.T) {
	direct := `{"summary":"fixed bug","branch":"pinch-auto/fix-99","mr_url":"https://gitlab.example/mr/99","commit_sha":"abc123","changed_files":["core/a.go"]}`
	raw, summary, mrURL, sha, branch := parseHeadlessPatchEnvelope(direct)
	if summary != "fixed bug" || branch != "pinch-auto/fix-99" || mrURL != "https://gitlab.example/mr/99" || sha != "abc123" || !json.Valid(raw) {
		t.Fatalf("direct parse mismatch: summary=%q branch=%q mr=%q sha=%q raw=%s", summary, branch, mrURL, sha, string(raw))
	}

	nested := `{"result":"{\"summary\":\"nested ok\",\"branch\":\"pinch-auto/fix-100\",\"mr_url\":\"https://gitlab.example/mr/100\",\"commit_sha\":\"def456\"}"}`
	nraw, nsum, nmr, nsha, nbranch := parseHeadlessPatchEnvelope(nested)
	if nsum != "nested ok" || nbranch != "pinch-auto/fix-100" || nmr != "https://gitlab.example/mr/100" || nsha != "def456" || !json.Valid(nraw) {
		t.Fatalf("nested parse mismatch: summary=%q branch=%q mr=%q sha=%q raw=%s", nsum, nbranch, nmr, nsha, string(nraw))
	}
}

func TestRunHeadlessPatchAndMRWithWarmFakeAgy(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "fake-agy")
	script := `#!/bin/sh
if [ "$1" = "server" ] && [ "$2" = "status" ]; then
  echo "Status: running"
  exit 0
fi
has_effort=0
for arg in "$@"; do
  if [ "$arg" = "--server" ] || [ "$arg" = "--disable-slash-commands" ]; then
    echo "forbidden flag $arg in -p mode" >&2
    exit 2
  fi
  if [ "$arg" = "auto" ]; then has_effort=1; fi
done
if [ "$has_effort" -ne 1 ]; then
  echo "missing --mode auto" >&2
  exit 2
fi
echo '{"summary":"warm patch done","mr_url":"https://gitlab.example/mr/225","commit_sha":"deadbeef","evidence_kind":"ci_pipeline"}'
`
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake agy: %v", err)
	}
	b := New(nil, Config{AgyBin: bin, AllowHeadlessPatch: true})
	raw, summary, mrURL, sha, err := b.runHeadlessPatchAndMR(context.Background(), model.HandoffJob{ID: "h-1", Target: "antigravity"}, handoffPayload{
		Mode:     "patch_and_mr",
		Prompt:   "fix issue",
		RepoRoot: dir,
	}, 7)
	if err != nil {
		t.Fatalf("runHeadlessPatchAndMR failed: %v", err)
	}
	if summary != "warm patch done" || mrURL != "https://gitlab.example/mr/225" || sha != "deadbeef" || !json.Valid(raw) {
		t.Fatalf("unexpected result: summary=%q mr=%q sha=%q raw=%s", summary, mrURL, sha, string(raw))
	}
}

func TestEnsureWarmAgyServerFallbackWhenInactive(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "fake-agy-inactive")
	script := `#!/bin/sh
echo "Status: inactive"
exit 1
`
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake inactive agy: %v", err)
	}
	if ensureWarmAgyServer(context.Background(), bin) {
		t.Fatal("expected false when agy server cannot start")
	}
}

func TestHeadlessRejectsDeniedActionsAndEmptyMR(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "fake-agy-denied")
	script := `#!/bin/sh
if [ "$1" = "server" ] && [ "$2" = "status" ]; then
  echo "Status: running"
  exit 0
fi
echo '{"conversation_id":"conv-1","status":"SUCCESS","response":"","denied_actions":[{"action":"command","display_name":"Bash"}]}'
`
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake denied agy: %v", err)
	}
	b := New(nil, Config{AgyBin: bin, AllowHeadlessPatch: true})
	if _, _, _, _, err := b.runHeadlessPatchAndMR(context.Background(), model.HandoffJob{ID: "h-deny", Target: "antigravity"}, handoffPayload{Mode: "patch_and_mr", Prompt: "fix"}, 1); err == nil {
		t.Fatal("expected runHeadlessPatchAndMR to fail closed on denied_actions + empty response")
	}
	if _, _, err := b.runHeadlessCensorReview(context.Background(), model.HandoffJob{ID: "h-deny-c", Target: "antigravity"}, handoffPayload{Mode: "censor_review", Prompt: "audit"}, 1); err == nil {
		t.Fatal("expected runHeadlessCensorReview to fail closed on denied_actions + empty response")
	}

	binNoMR := filepath.Join(dir, "fake-agy-nomr")
	scriptNoMR := `#!/bin/sh
if [ "$1" = "server" ] && [ "$2" = "status" ]; then
  echo "Status: running"
  exit 0
fi
echo '{"conversation_id":"conv-2","status":"SUCCESS","response":"I analyzed the issue but opened no MR."}'
`
	if err := os.WriteFile(binNoMR, []byte(scriptNoMR), 0o755); err != nil {
		t.Fatalf("write fake nomr agy: %v", err)
	}
	b2 := New(nil, Config{AgyBin: binNoMR, AllowHeadlessPatch: true})
	if _, _, _, _, err := b2.runHeadlessPatchAndMR(context.Background(), model.HandoffJob{ID: "h-nomr", Target: "antigravity"}, handoffPayload{Mode: "patch_and_mr", Prompt: "fix"}, 2); err == nil {
		t.Fatal("expected runHeadlessPatchAndMR to fail closed when mr_url is missing")
	}

	// QA #1: bogus non-URL / non-MR mr_url values must fail closed.
	for _, bogus := range []string{"none", "N/A", "javascript:alert(1)", "file:///etc/passwd", "https://gitlab.example/org/app"} {
		if err := validateMRURL(bogus); err == nil {
			t.Fatalf("expected validateMRURL(%q) to fail", bogus)
		}
	}
	if err := validateMRURL("https://gitlab.example.com/org/app/-/merge_requests/231"); err != nil {
		t.Fatalf("expected valid GitLab MR URL to pass, got %v", err)
	}

	// QA #2: log prefix with '{...}', non-SUCCESS status, and denied_actions with apology text must fail closed.
	if err := validateAgyCLIOutput("censor_review", `[warn] {flag} ignored`+"\n"+`{"conversation_id":"c1","status":"SUCCESS","response":"Sorry Bash was denied","denied_actions":[{"action":"command","display_name":"Bash"}]}`); err == nil {
		t.Fatal("expected denied_actions with apology text and log prefix to fail closed")
	}
	if err := validateAgyCLIOutput("censor_review", `{"conversation_id":"c2","status":"FAILED","response":"error occurred"}`); err == nil {
		t.Fatal("expected non-SUCCESS status to fail closed")
	}

	// QA #3: AllowHeadlessPatch=false must be enforced inside runHeadlessPatchAndMR.
	bDisabled := New(nil, Config{AgyBin: binNoMR, AllowHeadlessPatch: false})
	if _, _, _, _, err := bDisabled.runHeadlessPatchAndMR(context.Background(), model.HandoffJob{ID: "h-dis", Target: "antigravity"}, handoffPayload{Mode: "patch_and_mr", Prompt: "fix"}, 3); err == nil {
		t.Fatal("expected runHeadlessPatchAndMR to fail when AllowHeadlessPatch is false")
	}
}

func TestHeadlessCensorToolPolicyAndMcpToolFailClosed(t *testing.T) {
	warmArgs := buildHeadlessCensorArgs("audit scope", true)
	if len(warmArgs) < 2 || warmArgs[0] != "-p" {
		t.Fatalf("unexpected censor args layout: %v", warmArgs)
	}
	prompt := warmArgs[1]
	for _, want := range []string{headlessCensorToolPolicyMarker, "McpTool", "codegraph_*", "Bash", "ReadFile", "Do NOT invoke ANY tool calls"} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("censor prompt missing %q: %s", want, prompt)
		}
	}
	if strings.Contains(prompt, "Audit using ONLY built-in read-only local file/search tools") {
		t.Fatalf("censor prompt must not instruct agy to invoke ReadFile/file-search tools in --mode plan --sandbox: %s", prompt)
	}
	// Idempotency: wrapping twice must not duplicate the marker.
	wrappedOnce := wrapHeadlessCensorPrompt("audit scope")
	wrappedTwice := wrapHeadlessCensorPrompt(wrappedOnce)
	if wrappedOnce != wrappedTwice {
		t.Fatalf("wrapHeadlessCensorPrompt is not idempotent:\nonce=%q\ntwice=%q", wrappedOnce, wrappedTwice)
	}

	// Security boundary: denied_actions containing McpTool or ReadFile MUST still fail closed.
	for _, denied := range []string{"McpTool", "ReadFile"} {
		err := validateAgyCLIOutput("censor_review", `{"conversation_id":"c-deny","status":"SUCCESS","response":"partial review","denied_actions":[{"action":"tool","display_name":"`+denied+`"}]}`)
		if err == nil || !strings.Contains(err.Error(), denied) {
			t.Fatalf("expected %s denial to fail closed, got err=%v", denied, err)
		}
	}
}
