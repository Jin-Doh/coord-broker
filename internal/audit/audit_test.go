package audit_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Jin-Doh/coord-broker/internal/audit"
)

func initTempGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	runGitTest(t, dir, "init", "-b", "main")
	runGitTest(t, dir, "config", "user.email", "test@example.com")
	runGitTest(t, dir, "config", "user.name", "Test User")
	writeTestFile(t, dir, "README.md", "# test repo\n")
	runGitTest(t, dir, "add", "README.md")
	runGitTest(t, dir, "commit", "-m", "init")
	return dir
}

func runGitTest(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func writeTestFile(t *testing.T, root, rel, content string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", full, err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", full, err)
	}
}

func hasRule(report audit.Report, rule string) bool {
	for _, f := range report.Findings {
		if f.Rule == rule {
			return true
		}
	}
	return false
}

func TestAllSevenRulesPositiveAndNegative(t *testing.T) {
	ctx := context.Background()

	// Construct test trigger tokens via concatenation so this test file stays 100% clean under --all.
	personalUnix := "/" + "Users" + "/" + "jsmith" + "/projects/app"
	personalWin := "C:" + "\\" + "Users" + "\\" + "jsmith" + "\\" + "work"
	fakeAWS := "AKIA" + "IOSFODNN7EXAMPLE"
	fakeGitHub := "ghp_" + strings.Repeat("a", 36)
	fakePEM := "-----BEGIN " + "OPENSSH PRIVATE KEY-----"
	privateIP := "10." + "24.8.15"
	cgnatIP := "100." + "101.20.30"
	nolintErr := "//" + "nolint:errcheck"
	nolintBare := "//" + "nolint"
	tsBypass := "const x = foo " + "as " + "any;"
	tsUnknown := "const y = bar " + "as " + "unknown " + "as string;"
	ciBypass := "  allow_" + "failure: true"
	goSkip := "\tt." + "Skip(\"skipping without guard\")"
	xssAssign := "el." + "inner" + "HTML = userInput;"
	xssEval := "ev" + "al(payload);"

	t.Run("positive_detections_and_secret_redaction", func(t *testing.T) {
		dir := initTempGitRepo(t)
		writeTestFile(t, dir, "pkg/paths.go", "package pkg\nconst p1 = \""+personalUnix+"\"\nconst p2 = `"+personalWin+"`\n")
		writeTestFile(t, dir, "pkg/secrets.go", "package pkg\nconst k1 = \""+fakeAWS+"\"\nconst k2 = \""+fakeGitHub+"\"\nconst k3 = \""+fakePEM+"\"\n")
		writeTestFile(t, dir, "pkg/net.go", "package pkg\nconst ip1 = \""+privateIP+"\"\nconst ip2 = \""+cgnatIP+"\"\n")
		writeTestFile(t, dir, "pkg/lint.go", "package pkg\nfunc f() {\n\t_ = 1 "+nolintErr+"\n\t_ = 2 "+nolintBare+"\n}\n")
		writeTestFile(t, dir, "web/app.ts", tsBypass+"\n"+tsUnknown+"\n"+xssAssign+"\n"+xssEval+"\n")
		writeTestFile(t, dir, ".gitlab-ci.yml", "test:\n"+ciBypass+"\n")
		writeTestFile(t, dir, "pkg/sample_test.go", "package pkg\nimport \"testing\"\nfunc TestX(t *testing.T) {\n"+goSkip+"\n}\n")

		rep, err := audit.Run(ctx, audit.Options{Workdir: dir})
		if err != nil {
			t.Fatalf("audit.Run: %v", err)
		}
		if rep.Passed {
			t.Fatalf("expected audit FAIL, got PASS: %+v", rep)
		}
		wantRules := []string{
			audit.RuleHardcodedPersonalPath,
			audit.RuleHardcodedSecret,
			audit.RuleHardcodedPrivateIP,
			audit.RuleLintSuppressionBypass,
			audit.RuleTSTypeBypass,
			audit.RuleTestBypass,
			audit.RuleXSSSink,
		}
		for _, r := range wantRules {
			if !hasRule(rep, r) {
				t.Errorf("missing expected rule %s in findings: %+v", r, rep.Findings)
			}
		}

		// Verify discovered secrets are redacted in Finding.Snippet.
		for _, f := range rep.Findings {
			if strings.Contains(f.Snippet, fakeAWS) || strings.Contains(f.Snippet, fakeGitHub) || strings.Contains(f.Snippet, fakePEM) {
				t.Fatalf("secret leaked verbatim in Finding.Snippet: %+v", f)
			}
			if f.Rule == audit.RuleHardcodedSecret && !strings.Contains(f.Snippet, "[REDACTED]") {
				t.Fatalf("expected [REDACTED] in secret finding snippet: %+v", f)
			}
		}
	})

	t.Run("negative_safe_cases", func(t *testing.T) {
		dir := initTempGitRepo(t)
		writeTestFile(t, dir, "docs/guide.md", strings.Join([]string{
			"# Guide",
			"Example paths: /home/user/repo, /Users/alice/app, /home/dev/project, C:\\Users\\example\\work",
			"Doc IP in markdown: 192.168.1.10",
		}, "\n")+"\n")
		writeTestFile(t, dir, "pkg/safe_net.go", strings.Join([]string{
			"package pkg",
			`const loopback = "127.0.0.1"`,
			`const doc1 = "192.0.2.10"`,
			`const doc2 = "198.51.100.20"`,
			`const doc3 = "203.0.113.30"`,
			`const ver = "v10.1.2.3"`,
			`var cidrs = []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10"}`,
		}, "\n")+"\n")
		writeTestFile(t, dir, "pkg/safe_test.go", strings.Join([]string{
			"package pkg",
			`import ("runtime"; "testing")`,
			`const testIP = "192.168.10.20"`,
			`func TestLinuxOnly(t *testing.T) {`,
			`	if runtime.GOOS != "linux" {`,
			"		t." + "Skip(\"linux only\")",
			`	}`,
			`}`,
		}, "\n")+"\n")
		writeTestFile(t, dir, "web/safe.ts", strings.Join([]string{
			"// comment mentioning as any and innerHTML = bad",
			"export const el = document.createElement('div');",
			"el.textContent = 'safe';",
		}, "\n")+"\n")

		rep, err := audit.Run(ctx, audit.Options{Workdir: dir})
		if err != nil {
			t.Fatalf("audit.Run(safe): %v", err)
		}
		if !rep.Passed || rep.ErrorCount != 0 {
			t.Fatalf("expected safe files to PASS, got findings: %+v", rep.Findings)
		}
	})
}

func TestDiffScopingIgnoresPreExistingViolationsAndCatchesNewOnes(t *testing.T) {
	ctx := context.Background()
	dir := initTempGitRepo(t)

	// Base commit has a legacy violation.
	legacyLine := "const legacy = \"/" + "Users" + "/" + "olddev" + "/repo\"\n"
	writeTestFile(t, dir, "pkg/legacy.go", "package pkg\n"+legacyLine)
	runGitTest(t, dir, "add", "pkg/legacy.go")
	runGitTest(t, dir, "commit", "-m", "base with legacy")
	baseSHA := runGitTest(t, dir, "rev-parse", "HEAD")

	// Clean commit adding a safe file -> diff against baseSHA MUST PASS.
	writeTestFile(t, dir, "pkg/clean.go", "package pkg\nconst ok = true\n")
	runGitTest(t, dir, "add", "pkg/clean.go")
	runGitTest(t, dir, "commit", "-m", "clean change")

	repClean, err := audit.Run(ctx, audit.Options{Workdir: dir, BaseRef: baseSHA})
	if err != nil {
		t.Fatalf("audit.Run(clean diff): %v", err)
	}
	if !repClean.Passed || repClean.ErrorCount != 0 {
		t.Fatalf("expected pre-existing violation ignored in diff mode, got: %+v", repClean.Findings)
	}

	// Now stage a newly added violation -> --staged MUST FAIL and report exact line.
	newBad := "const added = \"192." + "168.42.9\"\n"
	writeTestFile(t, dir, "pkg/clean.go", "package pkg\nconst ok = true\n"+newBad)
	runGitTest(t, dir, "add", "pkg/clean.go")

	repStaged, err := audit.Run(ctx, audit.Options{Workdir: dir, Staged: true})
	if err != nil {
		t.Fatalf("audit.Run(staged): %v", err)
	}
	if repStaged.Passed || !hasRule(repStaged, audit.RuleHardcodedPrivateIP) {
		t.Fatalf("expected staged violation detected, got: %+v", repStaged)
	}
	if repStaged.Findings[0].Line != 3 {
		t.Fatalf("expected finding on line 3, got line %d (%+v)", repStaged.Findings[0].Line, repStaged.Findings[0])
	}

	// Commit it and verify diff against baseSHA detects ONLY the new violation, not legacy.go.
	runGitTest(t, dir, "commit", "-m", "add private ip")
	repDiff, err := audit.Run(ctx, audit.Options{Workdir: dir, BaseRef: baseSHA})
	if err != nil {
		t.Fatalf("audit.Run(diff): %v", err)
	}
	if repDiff.Passed || len(repDiff.Findings) != 1 || repDiff.Findings[0].File != "pkg/clean.go" {
		t.Fatalf("expected only pkg/clean.go finding in diff mode, got: %+v", repDiff.Findings)
	}

	// --all scans both legacy.go and clean.go.
	repAll, err := audit.Run(ctx, audit.Options{Workdir: dir, All: true})
	if err != nil {
		t.Fatalf("audit.Run(all): %v", err)
	}
	if repAll.Passed || !hasRule(repAll, audit.RuleHardcodedPersonalPath) || !hasRule(repAll, audit.RuleHardcodedPrivateIP) {
		t.Fatalf("expected --all to catch both legacy and new violations, got: %+v", repAll.Findings)
	}
}

func TestConfigIgnorePathsDisabledRulesAndAutoIgnoredGenerated(t *testing.T) {
	ctx := context.Background()
	dir := initTempGitRepo(t)

	badIP := "const ip = \"10." + "55.1.2\"\n"
	badXSS := "el." + "inner" + "HTML = x;\n"
	writeTestFile(t, dir, "vendor_custom/a.go", "package v\n"+badIP)
	writeTestFile(t, dir, "internal/mcpserver/ui_dist/board.html", "<script>"+badXSS+"</script>\n")
	writeTestFile(t, dir, "web/bundle.min.js", badXSS)
	writeTestFile(t, dir, "pkg/main.go", "package pkg\n"+badIP)
	writeTestFile(t, dir, ".coord-audit.json", `{
  "disabled_rules": ["HARDCODED_PRIVATE_IP"],
  "ignore_paths": ["vendor_custom/"]
}`)

	rep, err := audit.Run(ctx, audit.Options{Workdir: dir})
	if err != nil {
		t.Fatalf("audit.Run(config): %v", err)
	}
	if !rep.Passed || rep.ErrorCount != 0 {
		t.Fatalf("expected config + auto-ignored generated files to PASS, got: %+v", rep.Findings)
	}

	// With IncludeGenerated=true, web/bundle.min.js should be scanned and flagged.
	repGen, err := audit.Run(ctx, audit.Options{Workdir: dir, IncludeGenerated: true})
	if err != nil {
		t.Fatalf("audit.Run(include_generated): %v", err)
	}
	if repGen.Passed || !hasRule(repGen, audit.RuleXSSSink) {
		t.Fatalf("expected IncludeGenerated=true to catch XSS sink in bundle.min.js, got: %+v", repGen.Findings)
	}
}

func TestSelfDogfoodCoordBrokerSinceV030(t *testing.T) {
	ctx := context.Background()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoRoot := filepath.Clean(filepath.Join(wd, "..", ".."))
	rep, err := audit.Run(ctx, audit.Options{
		Workdir: repoRoot,
		BaseRef: "1c25632",
	})
	if err != nil {
		t.Fatalf("self-dogfood audit.Run: %v", err)
	}
	if !rep.Passed || rep.ErrorCount != 0 {
		t.Fatalf("self-dogfood audit failed with %d errors: %+v", rep.ErrorCount, rep.Findings)
	}
	if rep.ScannedFiles == 0 || rep.ScannedLines == 0 {
		t.Fatalf("expected self-dogfood to scan >0 files/lines, got %+v", rep)
	}
}
