package hooks

import (
	"context"
	"fmt"
	"net/url"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"mvdan.cc/sh/v3/syntax"
)

// SecretCheckResult captures structured, zero-secret-echo details of a secret-guard scan.
type SecretCheckResult struct {
	Blocked     bool
	Rule        string
	File        string
	Line        int
	IsHeuristic bool
	PayloadHash string
	Reason      string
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
	diffHunkStartRe = regexp.MustCompile(`^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@`)
)

func isPlaintextSecretFile(targetPath string) bool {
	cleanPath := strings.TrimSpace(targetPath)
	if cleanPath == "" {
		return false
	}
	base := strings.ToLower(filepath.Base(cleanPath))
	if safeEnvTemplateNames[base] {
		return false
	}
	return blockedSecretFileNames[base] || blockedSecretExts[strings.ToLower(filepath.Ext(base))]
}

func formatSecretReason(isHeuristic bool, rule, file string, line int) string {
	kind := "hard"
	if isHeuristic {
		kind = "heuristic"
	}
	if file == "" || file == "." {
		file = "payload"
	}
	if line > 0 {
		return fmt.Sprintf("ZERO_SECRET_EXFIL [%s]: detected %s in %s:%d", kind, rule, file, line)
	}
	return fmt.Sprintf("ZERO_SECRET_EXFIL [%s]: detected %s in %s", kind, rule, file)
}

func formatCommandSecretReason(isHeuristic bool, rule string, line int) string {
	kind := "hard"
	if isHeuristic {
		kind = "heuristic"
	}
	if line <= 0 {
		line = 1
	}
	return fmt.Sprintf("ZERO_SECRET_EXFIL [%s]: detected %s in command arguments (command:%d)", kind, rule, line)
}

// CheckFileWriteSecrets blocks writes to plaintext secret files (except safe templates)
// and scans non-test/non-fixture file content for Hard Axiom and code-aware Heuristic secrets.
// Returned reasons never echo the raw secret value.
func CheckFileWriteSecrets(targetPath, content string) (blocked bool, reason string) {
	res := CheckFileWriteSecretsDetailed(targetPath, content, nil)
	return res.Blocked, res.Reason
}

func fileWritePayloadHash(cleanPath, content string) string {
	return crypto.SHA256Hex([]byte("file_write\x00" + filepath.Clean(cleanPath) + "\x00" + content))
}

// CheckFileWriteSecretsDetailed performs a structured secret-guard scan on a file write payload.
// ignoreHeuristicPaths ONLY exempts heuristic secret_pattern hits; Hard Axiom secret formats
// and plaintext secret filenames are NEVER bypassed.
func CheckFileWriteSecretsDetailed(targetPath, content string, ignoreHeuristicPaths []string) SecretCheckResult {
	cleanPath := strings.TrimSpace(targetPath)

	if isPlaintextSecretFile(cleanPath) {
		base := filepath.Base(cleanPath)
		return SecretCheckResult{
			Blocked:     true,
			Rule:        "plaintext_secret_file",
			File:        base,
			Line:        0,
			IsHeuristic: false,
			PayloadHash: fileWritePayloadHash(cleanPath, content),
			Reason:      fmt.Sprintf("ZERO_SECRET_EXFIL [hard]: writing plaintext secret file %q is forbidden", base),
		}
	}

	if content == "" || isTestOrFixturePath(cleanPath) {
		return SecretCheckResult{}
	}

	skipHeuristic := matchesIgnoreHeuristicPath(cleanPath, ignoreHeuristicPaths)
	match, lineNum, ok := detectSecretInTextDetailed(content, false, skipHeuristic)
	if !ok {
		return SecretCheckResult{}
	}

	label := filepath.Base(cleanPath)
	if label == "" || label == "." {
		label = "payload"
	}
	return SecretCheckResult{
		Blocked:     true,
		Rule:        match.Rule,
		File:        label,
		Line:        lineNum,
		IsHeuristic: match.IsHeuristic,
		PayloadHash: fileWritePayloadHash(cleanPath, content),
		Reason:      formatSecretReason(match.IsHeuristic, match.Rule, label, lineNum),
	}
}

// CheckGitDiffSecrets scans added lines in git diff for Hard Axiom and code-aware Heuristic secrets.
// When stagedOnly is true it inspects `git diff --cached`; otherwise it inspects
// `@{u}..HEAD` (falling back to `origin/main..HEAD` when no upstream is configured).
// Returned reasons never echo the raw secret value.
func CheckGitDiffSecrets(ctx context.Context, wtPath string, stagedOnly bool) (blocked bool, reason string) {
	res := CheckGitDiffSecretsDetailed(ctx, wtPath, stagedOnly, nil)
	return res.Blocked, res.Reason
}

// CheckGitDiffSecretsDetailed performs a structured secret-guard scan on git diff added lines.
// Hard Axiom hits always take priority over heuristic hits across the entire diff, and
// ignoreHeuristicPaths ONLY exempts heuristic secret_pattern hits.
func CheckGitDiffSecretsDetailed(ctx context.Context, wtPath string, stagedOnly bool, ignoreHeuristicPaths []string) SecretCheckResult {
	wt := strings.TrimSpace(wtPath)
	if wt == "" {
		return SecretCheckResult{}
	}

	var out []byte
	var err error
	mode := "push"
	if stagedOnly {
		mode = "staged"
		out, err = exec.CommandContext(ctx, "git", "-C", wt, "diff", "--cached", "-U0", "--no-color").Output()
		if err != nil {
			return SecretCheckResult{}
		}
	} else {
		out, err = exec.CommandContext(ctx, "git", "-C", wt, "diff", "-U0", "--no-color", "@{u}..HEAD").Output()
		if err != nil {
			out, err = exec.CommandContext(ctx, "git", "-C", wt, "diff", "-U0", "--no-color", "origin/main..HEAD").Output()
			if err != nil {
				return SecretCheckResult{}
			}
		}
	}
	if len(out) == 0 {
		return SecretCheckResult{}
	}

	computeDiffHash := func() string {
		return crypto.SHA256Hex([]byte("git_diff\x00" + mode + "\x00" + string(out)))
	}

	currentFile := ""
	skipFile := false
	skipHeuristic := false
	newLine := 0
	var firstHeuristic SecretCheckResult

	for _, line := range strings.Split(string(out), "\n") {
		if strings.HasPrefix(line, "+++ b/") {
			currentFile = strings.TrimPrefix(line, "+++ b/")
			skipFile = isTestOrFixturePath(currentFile)
			skipHeuristic = matchesIgnoreHeuristicPath(currentFile, ignoreHeuristicPaths)
			newLine = 0
			if !skipFile && isPlaintextSecretFile(currentFile) {
				return SecretCheckResult{
					Blocked:     true,
					Rule:        "plaintext_secret_file",
					File:        currentFile,
					Line:        0,
					IsHeuristic: false,
					PayloadHash: computeDiffHash(),
					Reason:      fmt.Sprintf("ZERO_SECRET_EXFIL [hard]: writing plaintext secret file %q is forbidden", filepath.Base(currentFile)),
				}
			}
			continue
		}
		if strings.HasPrefix(line, "+++ ") {
			currentFile = ""
			skipFile = true
			skipHeuristic = false
			newLine = 0
			continue
		}
		if strings.HasPrefix(line, "@@ ") {
			if m := diffHunkStartRe.FindStringSubmatch(line); len(m) == 2 {
				if n, parseErr := strconv.Atoi(m[1]); parseErr == nil {
					newLine = n
				}
			}
			continue
		}
		if skipFile {
			continue
		}
		if strings.HasPrefix(line, " ") {
			if newLine > 0 {
				newLine++
			}
			continue
		}
		if !strings.HasPrefix(line, "+") || strings.HasPrefix(line, "+++") {
			continue
		}

		added := strings.TrimPrefix(line, "+")
		lineNum := newLine
		if lineNum <= 0 {
			lineNum = 1
		}
		if newLine > 0 {
			newLine++
		}

		// Always check Hard Axiom first (never bypassable).
		if rule, ok := policy.DetectHardSecretInLine(added); ok {
			fileLabel := currentFile
			if fileLabel == "" {
				fileLabel = "diff"
			}
			return SecretCheckResult{
				Blocked:     true,
				Rule:        rule,
				File:        fileLabel,
				Line:        lineNum,
				IsHeuristic: false,
				PayloadHash: computeDiffHash(),
				Reason:      formatSecretReason(false, rule, fileLabel, lineNum),
			}
		}

		if !skipHeuristic && !firstHeuristic.Blocked {
			if rule, ok := policy.DetectHeuristicSecretInLine(added, false); ok {
				fileLabel := currentFile
				if fileLabel == "" {
					fileLabel = "diff"
				}
				firstHeuristic = SecretCheckResult{
					Blocked:     true,
					Rule:        rule,
					File:        fileLabel,
					Line:        lineNum,
					IsHeuristic: true,
					Reason:      formatSecretReason(true, rule, fileLabel, lineNum),
				}
			}
		}
	}

	if firstHeuristic.Blocked {
		firstHeuristic.PayloadHash = computeDiffHash()
	}
	return firstHeuristic
}

// CheckCommandSecrets inspects non-loopback HTTP/remote commands for literal secret tokens
// in arguments, headers, or payloads. Environment variable references ($VAR / ${VAR}),
// placeholders, and strictly loopback HTTP target URLs are allowed.
// Non-HTTP remote tools (ssh/scp/rsync/nc/ncat) are never exempted by loopback URLs.
// Returned reasons never echo the secret.
func CheckCommandSecrets(cmdLine string) (blocked bool, reason string) {
	res := CheckCommandSecretsDetailed(cmdLine)
	return res.Blocked, res.Reason
}

// CheckCommandSecretsDetailed performs a structured secret-guard scan on a shell command line.
// Hard Axiom hits always take priority over heuristic hits across parsed command calls.
func CheckCommandSecretsDetailed(cmdLine string) SecretCheckResult {
	trimmed := strings.TrimSpace(cmdLine)
	if trimmed == "" || !cmdNetworkBinRe.MatchString(trimmed) {
		return SecretCheckResult{}
	}

	computeCmdHash := func() string {
		return crypto.SHA256Hex([]byte("command\x00" + trimmed))
	}

	parser := syntax.NewParser(syntax.Variant(syntax.LangBash))
	file, err := parser.Parse(strings.NewReader(trimmed), "cmd")
	if err != nil {
		// Fail closed on unparseable shell syntax: scan raw command line without loopback exemption.
		if match, lineNum, ok := detectSecretInTextDetailed(trimmed, true, false); ok {
			return SecretCheckResult{
				Blocked:     true,
				Rule:        match.Rule,
				File:        "command",
				Line:        lineNum,
				IsHeuristic: match.IsHeuristic,
				PayloadHash: computeCmdHash(),
				Reason:      formatCommandSecretReason(match.IsHeuristic, match.Rule, lineNum),
			}
		}
		return SecretCheckResult{}
	}

	var (
		hardHit      SecretCheckResult
		heuristicHit SecretCheckResult
	)
	syntax.Walk(file, func(n syntax.Node) bool {
		if hardHit.Blocked || n == nil {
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

		callLine := int(call.Pos().Line())
		if callLine <= 0 {
			callLine = 1
		}
		joined := strings.Join(args, " ")
		if match, relLine, found := detectSecretInTextDetailed(joined, true, heuristicHit.Blocked); found {
			lineNum := callLine + relLine - 1
			if !match.IsHeuristic {
				hardHit = SecretCheckResult{
					Blocked:     true,
					Rule:        match.Rule,
					File:        "command",
					Line:        lineNum,
					IsHeuristic: false,
					PayloadHash: computeCmdHash(),
					Reason:      formatCommandSecretReason(false, match.Rule, lineNum),
				}
				return false
			}
			if !heuristicHit.Blocked {
				heuristicHit = SecretCheckResult{
					Blocked:     true,
					Rule:        match.Rule,
					File:        "command",
					Line:        lineNum,
					IsHeuristic: true,
					Reason:      formatCommandSecretReason(true, match.Rule, lineNum),
				}
			}
		}
		return true
	})

	if hardHit.Blocked {
		return hardHit
	}
	if heuristicHit.Blocked {
		heuristicHit.PayloadHash = computeCmdHash()
	}
	return heuristicHit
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

func matchesIgnoreHeuristicPath(targetPath string, ignorePatterns []string) bool {
	if len(ignorePatterns) == 0 || strings.TrimSpace(targetPath) == "" {
		return false
	}
	normPath := normalizeGuardPath(targetPath)
	base := path.Base(normPath)
	for _, rawPat := range ignorePatterns {
		pat := normalizeGuardPath(rawPat)
		if pat == "" {
			continue
		}
		if strings.HasPrefix(pat, "**/") {
			if matchesIgnoreHeuristicPath(normPath, []string{strings.TrimPrefix(pat, "**/")}) {
				return true
			}
			continue
		}
		if strings.HasSuffix(pat, "/**") {
			prefix := strings.TrimSuffix(pat, "**")
			if strings.HasPrefix(normPath, prefix) || strings.Contains(normPath, "/"+prefix) {
				return true
			}
			continue
		}
		if strings.HasSuffix(pat, "/") {
			if strings.HasPrefix(normPath, pat) || strings.Contains(normPath, "/"+pat) {
				return true
			}
			continue
		}
		if normPath == pat || strings.HasSuffix(normPath, "/"+pat) {
			return true
		}
		if ok, _ := path.Match(pat, normPath); ok {
			return true
		}
		if !strings.Contains(pat, "/") {
			if ok, _ := path.Match(pat, base); ok {
				return true
			}
			continue
		}
		// Support relative glob pattern against an absolute targetPath by matching trailing segments.
		patSegs := strings.Count(pat, "/") + 1
		pathParts := strings.Split(normPath, "/")
		if len(pathParts) >= patSegs {
			suffix := strings.Join(pathParts[len(pathParts)-patSegs:], "/")
			if ok, _ := path.Match(pat, suffix); ok {
				return true
			}
		}
	}
	return false
}

func normalizeGuardPath(p string) string {
	s := strings.TrimSpace(p)
	if s == "" {
		return ""
	}
	trailingSlash := strings.HasSuffix(s, "/") || strings.HasSuffix(s, "\\")
	s = strings.ReplaceAll(s, "\\", "/")
	s = path.Clean(s)
	s = strings.TrimPrefix(s, "./")
	if s == "." {
		return ""
	}
	if trailingSlash && !strings.HasSuffix(s, "/") {
		s += "/"
	}
	return s
}

func detectSecretInTextDetailed(text string, allowUnquoted bool, skipHeuristic bool) (policy.SecretMatch, int, bool) {
	var (
		firstHeuristic     policy.SecretMatch
		firstHeuristicLine int
		hasHeuristic       bool
	)
	lineNum := 0
	s := text
	for len(s) > 0 {
		lineNum++
		var line string
		if idx := strings.IndexByte(s, '\n'); idx >= 0 {
			line = s[:idx]
			s = s[idx+1:]
		} else {
			line = s
			s = ""
		}
		// Hard Axiom always takes priority over heuristic hits.
		if rule, ok := policy.DetectHardSecretInLine(line); ok {
			return policy.SecretMatch{Rule: rule, IsHeuristic: false}, lineNum, true
		}
		if !skipHeuristic && !hasHeuristic {
			if rule, ok := policy.DetectHeuristicSecretInLine(line, allowUnquoted); ok {
				firstHeuristic = policy.SecretMatch{Rule: rule, IsHeuristic: true}
				firstHeuristicLine = lineNum
				hasHeuristic = true
			}
		}
	}
	if hasHeuristic {
		return firstHeuristic, firstHeuristicLine, true
	}
	return policy.SecretMatch{}, 0, false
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
