package hooks

import (
	"context"
	"fmt"
	"net/url"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/Jin-Doh/coord-broker/internal/policy"
	"mvdan.cc/sh/v3/syntax"
)

type secretRule struct {
	name string
	re   *regexp.Regexp
}

var highConfidenceSecretRules = []secretRule{
	{name: "aws_access_key", re: regexp.MustCompile(`AKIA[0-9A-Z]{16}`)},
	{name: "vault_token", re: regexp.MustCompile(`hvs\.[A-Za-z0-9_-]{20,}`)},
	{name: "github_classic_token", re: regexp.MustCompile(`ghp_[A-Za-z0-9]{30,}`)},
	{name: "github_fine_grained_token", re: regexp.MustCompile(`github_pat_[A-Za-z0-9_]{30,}`)},
	{name: "gitlab_pat", re: regexp.MustCompile(`glpat-[A-Za-z0-9_-]{20,}`)},
	{name: "slack_token", re: regexp.MustCompile(`xox[baprs]-[A-Za-z0-9-]{16,}`)},
	{name: "api_key_sk", re: regexp.MustCompile(`sk-[A-Za-z0-9_-]{24,}`)},
	{name: "private_key_pem", re: regexp.MustCompile(`-----BEGIN (?:RSA |EC |OPENSSH |DSA |ENCRYPTED )?PRIVATE KEY-----`)},
	{name: "bearer_token", re: regexp.MustCompile(`(?i)Authorization:\s*Bearer\s+([A-Za-z0-9._-]{24,})`)},
}

var (
	safeEnvTemplateNames = map[string]bool{
		".env.example":  true,
		".env.sample":   true,
		".env.template": true,
		".env.schema":   true,
	}
	blockedSecretFileNames = map[string]bool{
		".env":             true,
		".env.local":       true,
		".env.production":  true,
		".env.development": true,
		".env.staging":     true,
		".zshenv":          true,
		"id_rsa":           true,
		"id_ed25519":       true,
	}
	blockedSecretExts = map[string]bool{
		".pem": true,
		".key": true,
	}
	cmdNetworkBinRe = regexp.MustCompile(`(?i)(?:^|[\s;|&])(curl|wget|http|httpie|ssh|scp|rsync|nc|ncat)\b`)
	assignmentValRe = regexp.MustCompile(`(?i)(?:password|secret|api_?key|csrf_?token|access_?token|private_?key|bao_token|authorization\s*:\s*bearer|x-antigravity-csrf-token|\bkey|\btoken)["']?\s*[:=\s]\s*["']?([^\s"',;#]+)`)
)

// CheckFileWriteSecrets blocks writes to plaintext secret files (except safe templates)
// and scans non-test/non-fixture file content for high-confidence secret material.
// Returned reasons never echo the raw secret value.
func CheckFileWriteSecrets(targetPath, content string) (blocked bool, reason string) {
	cleanPath := strings.TrimSpace(targetPath)
	base := strings.ToLower(filepath.Base(cleanPath))

	if cleanPath != "" && !safeEnvTemplateNames[base] {
		if blockedSecretFileNames[base] || blockedSecretExts[strings.ToLower(filepath.Ext(base))] {
			return true, fmt.Sprintf("ZERO_SECRET_EXFIL: writing plaintext secret file %q is forbidden", filepath.Base(cleanPath))
		}
	}

	if content == "" || isTestOrFixturePath(cleanPath) {
		return false, ""
	}

	if rule := detectSecretInText(content); rule != "" {
		label := filepath.Base(cleanPath)
		if label == "" || label == "." {
			label = "payload"
		}
		return true, fmt.Sprintf("ZERO_SECRET_EXFIL: detected %s in %s", rule, label)
	}
	return false, ""
}

// CheckGitDiffSecrets scans added lines in git diff for high-confidence secret material.
// When stagedOnly is true it inspects `git diff --cached`; otherwise it inspects
// `@{u}..HEAD` (falling back to `origin/main..HEAD` when no upstream is configured).
// Returned reasons never echo the raw secret value.
func CheckGitDiffSecrets(ctx context.Context, wtPath string, stagedOnly bool) (blocked bool, reason string) {
	wt := strings.TrimSpace(wtPath)
	if wt == "" {
		return false, ""
	}

	var out []byte
	var err error
	if stagedOnly {
		out, err = exec.CommandContext(ctx, "git", "-C", wt, "diff", "--cached", "-U0", "--no-color").Output()
		if err != nil {
			return false, ""
		}
	} else {
		out, err = exec.CommandContext(ctx, "git", "-C", wt, "diff", "-U0", "--no-color", "@{u}..HEAD").Output()
		if err != nil {
			out, err = exec.CommandContext(ctx, "git", "-C", wt, "diff", "-U0", "--no-color", "origin/main..HEAD").Output()
			if err != nil {
				return false, ""
			}
		}
	}

	currentFile := ""
	skipFile := false
	for _, line := range strings.Split(string(out), "\n") {
		if strings.HasPrefix(line, "+++ b/") {
			currentFile = strings.TrimPrefix(line, "+++ b/")
			skipFile = isTestOrFixturePath(currentFile)
			continue
		}
		if strings.HasPrefix(line, "+++ ") {
			currentFile = ""
			skipFile = true
			continue
		}
		if skipFile || !strings.HasPrefix(line, "+") || strings.HasPrefix(line, "+++") {
			continue
		}
		added := strings.TrimPrefix(line, "+")
		if rule := detectSecretInLine(added); rule != "" {
			if currentFile == "" {
				currentFile = "diff"
			}
			return true, fmt.Sprintf("ZERO_SECRET_EXFIL: detected %s in %s", rule, currentFile)
		}
	}
	return false, ""
}

// CheckCommandSecrets inspects non-loopback HTTP/remote commands for literal secret tokens
// in arguments, headers, or payloads. Environment variable references ($VAR / ${VAR}),
// placeholders, and strictly loopback HTTP target URLs are allowed.
// Non-HTTP remote tools (ssh/scp/rsync/nc/ncat) are never exempted by loopback URLs.
// Returned reasons never echo the secret.
func CheckCommandSecrets(cmdLine string) (blocked bool, reason string) {
	trimmed := strings.TrimSpace(cmdLine)
	if trimmed == "" || !cmdNetworkBinRe.MatchString(trimmed) {
		return false, ""
	}

	parser := syntax.NewParser(syntax.Variant(syntax.LangBash))
	file, err := parser.Parse(strings.NewReader(trimmed), "cmd")
	if err != nil {
		// Fail closed on unparseable shell syntax: scan raw command line without loopback exemption.
		if rule := detectSecretInLine(trimmed); rule != "" {
			return true, fmt.Sprintf("ZERO_SECRET_EXFIL: detected %s in command arguments", rule)
		}
		return false, ""
	}

	var hitRule string
	syntax.Walk(file, func(n syntax.Node) bool {
		if hitRule != "" || n == nil {
			return false
		}
		call, ok := n.(*syntax.CallExpr)
		if !ok || len(call.Args) == 0 {
			return true
		}
		args := make([]string, len(call.Args))
		for i, w := range call.Args {
			args[i] = cmdWordText(w)
		}
		base := strings.ToLower(filepath.Base(args[0]))
		switch base {
		case "curl", "wget", "http", "httpie":
			if allHTTPTargetsLoopbackArgs(base, args[1:]) {
				return true
			}
		case "ssh", "scp", "rsync", "nc", "ncat":
			// Never exempt non-HTTP remote commands based on embedded loopback URLs.
		default:
			return true
		}
		joined := strings.Join(args, " ")
		if rule := detectSecretInLine(joined); rule != "" {
			hitRule = rule
			return false
		}
		return true
	})

	if hitRule != "" {
		return true, fmt.Sprintf("ZERO_SECRET_EXFIL: detected %s in command arguments", hitRule)
	}
	return false, ""
}

func isTestOrFixturePath(p string) bool {
	if p == "" {
		return false
	}
	norm := strings.ToLower(strings.ReplaceAll(p, "\\", "/"))
	base := filepath.Base(norm)
	for _, suffix := range []string{
		"_test.go",
		".test.ts", ".test.tsx", ".test.js", ".test.jsx",
		".spec.ts", ".spec.tsx", ".spec.js", ".spec.jsx",
	} {
		if strings.HasSuffix(base, suffix) {
			return true
		}
	}
	for _, dir := range []string{
		"/testdata/", "testdata/",
		"/__fixtures__/", "__fixtures__/",
		"/__mocks__/", "__mocks__/",
	} {
		if strings.Contains(norm, dir) {
			return true
		}
	}
	return false
}

func detectSecretInText(text string) string {
	for _, line := range strings.Split(text, "\n") {
		if rule := detectSecretInLine(line); rule != "" {
			return rule
		}
	}
	return ""
}

func detectSecretInLine(line string) string {
	if strings.TrimSpace(line) == "" {
		return ""
	}
	for _, r := range highConfidenceSecretRules {
		matches := r.re.FindAllStringSubmatch(line, -1)
		for _, m := range matches {
			candidate := m[0]
			if len(m) > 1 && m[1] != "" {
				candidate = m[1]
			}
			if !isPlaceholderSecret(candidate) {
				return r.name
			}
		}
	}
	if err := policy.CheckZeroSecretExfil([]byte(line)); err != nil {
		if allAssignmentValuesPlaceholder(line) {
			return ""
		}
		return "secret_pattern"
	}
	return ""
}

func allAssignmentValuesPlaceholder(line string) bool {
	matches := assignmentValRe.FindAllStringSubmatch(line, -1)
	if len(matches) == 0 {
		return false
	}
	for _, m := range matches {
		if len(m) < 2 || !isPlaceholderSecret(m[1]) {
			return false
		}
	}
	return true
}

func cmdWordText(w *syntax.Word) string {
	if w == nil {
		return ""
	}
	var b strings.Builder
	for _, part := range w.Parts {
		switch p := part.(type) {
		case *syntax.Lit:
			b.WriteString(p.Value)
		case *syntax.SglQuoted:
			b.WriteString(p.Value)
		case *syntax.DblQuoted:
			for _, inner := range p.Parts {
				if lit, ok := inner.(*syntax.Lit); ok {
					b.WriteString(lit.Value)
				} else {
					var buf strings.Builder
					_ = syntax.NewPrinter(syntax.Minify(true)).Print(&buf, inner)
					b.WriteString(buf.String())
				}
			}
		default:
			var buf strings.Builder
			_ = syntax.NewPrinter(syntax.Minify(true)).Print(&buf, part)
			b.WriteString(buf.String())
		}
	}
	return b.String()
}

func allHTTPTargetsLoopbackArgs(base string, rest []string) bool {
	var targets []string
	valueFlags := map[string]bool{
		"-X": true, "--request": true,
		"-H": true, "--header": true,
		"-d": true, "--data": true, "--data-raw": true, "--data-binary": true,
		"--data-urlencode": true, "--data-ascii": true, "--json": true,
		"-F": true, "--form": true, "--form-string": true,
		"-o": true, "--output": true, "-P": true, "--directory-prefix": true,
		"-u": true, "--user": true,
		"-A": true, "--user-agent": true,
		"-e": true, "--referer": true,
		"-b": true, "--cookie": true, "-c": true, "--cookie-jar": true,
		"-T": true, "--upload-file": true,
		"-m": true, "--max-time": true, "--connect-timeout": true,
		"-w": true, "--write-out": true,
		"--resolve": true, "--connect-to": true,
	}
	if base == "wget" {
		valueFlags["-O"] = true
		valueFlags["--output-document"] = true
		valueFlags["--post-data"] = true
		valueFlags["--post-file"] = true
		valueFlags["--body-data"] = true
		valueFlags["--body-file"] = true
		valueFlags["--method"] = true
	}
	for i := 0; i < len(rest); i++ {
		tok := rest[i]
		if tok == "--" {
			targets = append(targets, rest[i+1:]...)
			break
		}
		if tok == "--url" && i+1 < len(rest) {
			targets = append(targets, rest[i+1])
			i++
			continue
		}
		if strings.HasPrefix(tok, "--url=") {
			targets = append(targets, strings.TrimPrefix(tok, "--url="))
			continue
		}
		if strings.HasPrefix(tok, "-") {
			if valueFlags[tok] {
				i++
			}
			continue
		}
		targets = append(targets, tok)
	}
	if len(targets) == 0 {
		return false
	}
	for _, raw := range targets {
		u, err := url.Parse(strings.TrimSpace(raw))
		if err != nil {
			return false
		}
		scheme := strings.ToLower(u.Scheme)
		if scheme != "http" && scheme != "https" {
			return false
		}
		host := strings.ToLower(u.Hostname())
		if host == "" {
			return false
		}
		if host != "localhost" && !strings.HasSuffix(host, ".localhost") && host != "127.0.0.1" && host != "::1" {
			return false
		}
	}
	return true
}

func isPlaceholderSecret(val string) bool {
	if val == "" {
		return true
	}
	if strings.Contains(val, "$") || strings.Contains(val, "<") || strings.Contains(val, ">") || strings.Contains(val, "...") {
		return true
	}
	low := strings.ToLower(val)
	for _, marker := range []string{
		"redacted", "example", "dummy", "fake", "test_token", "changeme", "your_token", "placeholder", "xxx",
	} {
		if strings.Contains(low, marker) {
			return true
		}
	}
	return false
}
