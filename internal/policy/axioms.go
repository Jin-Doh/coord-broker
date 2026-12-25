package policy

import (
	"errors"
	"math"
	"path"
	"regexp"
	"strings"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
)

// Compile-time immutable axiom identifiers.
const (
	AxiomNoSelfAmendment  = "NO_SELF_AMENDMENT"
	AxiomZeroSecretExfil  = "ZERO_SECRET_EXFIL"
	AxiomKillOverridesAll = "KILL_OVERRIDES_ALL"
)

// Axiom violation errors.
var (
	ErrSelfAmendment  = errors.New("NO_SELF_AMENDMENT: modification of protected path is forbidden")
	ErrSecretExfil    = errors.New("ZERO_SECRET_EXFIL: secret material detected in payload or diff")
	ErrKillSwitchOpen = errors.New("KILL_OVERRIDES_ALL: operation blocked by kill switch or SAFE_HALT")
	ErrInvalidPath    = errors.New("invalid path: path traversal is forbidden")
)

// protectedExactPaths cannot be amended autonomously or via delegation lease.
var protectedExactPaths = map[string]bool{
	"constitution.yaml": true,
	".coord-train.toml": true,
	".gitlab-ci.yml":    true,
}

// protectedPrefixes cannot be amended autonomously or via delegation lease.
var protectedPrefixes = []string{
	"internal/policy/",
	"internal/hooks/",
	".github/workflows/",
	"infra/secrets/",
	"k8s/prod/rbac/",
}

// ProtectedPaths returns a copy of the compile-time immutable protected path specs.
func ProtectedPaths() []string {
	return []string{
		"constitution.yaml",
		"internal/policy/*",
		"internal/hooks/*",
		".coord-train.toml",
		".gitlab-ci.yml",
		".github/workflows/**",
		"infra/secrets/**",
		"k8s/prod/rbac/**",
	}
}

// NormalizeRelPath cleans a repo-relative path and rejects traversal escapes.
func NormalizeRelPath(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", nil
	}
	s = strings.ReplaceAll(s, "\\", "/")
	if strings.HasPrefix(s, "/") {
		return "", ErrInvalidPath
	}
	// Reject raw traversal segments before cleaning.
	for _, seg := range strings.Split(s, "/") {
		if seg == ".." {
			return "", ErrInvalidPath
		}
	}
	cleaned := path.Clean(s)
	cleaned = strings.TrimPrefix(cleaned, "./")
	if cleaned == "." {
		return "", nil
	}
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", ErrInvalidPath
	}
	return cleaned, nil
}

// IsProtectedPath reports whether relPath falls under NO_SELF_AMENDMENT protection.
func IsProtectedPath(relPath string) (bool, error) {
	norm, err := NormalizeRelPath(relPath)
	if err != nil {
		// Fail closed on traversal attempts.
		return true, err
	}
	if norm == "" {
		return false, nil
	}
	lower := strings.ToLower(norm)
	if protectedExactPaths[lower] {
		return true, nil
	}
	if path.Base(lower) == "constitution.yaml" {
		return true, nil
	}
	for _, prefix := range protectedPrefixes {
		if strings.HasPrefix(lower, prefix) {
			return true, nil
		}
	}
	return false, nil
}

// CheckNoSelfAmendment enforces NO_SELF_AMENDMENT across all touched paths.
func CheckNoSelfAmendment(touchedPaths []string) error {
	for _, p := range touchedPaths {
		protected, err := IsProtectedPath(p)
		if err != nil {
			return err
		}
		if protected {
			return errors.Join(ErrSelfAmendment, errors.New("path="+p))
		}
	}
	return nil
}

// SecretMatch describes a detected secret hit without ever exposing the matched secret value.
type SecretMatch struct {
	Rule        string
	IsHeuristic bool
}

type hardSecretRule struct {
	name            string
	hint            string
	caseInsensitive bool
	re              *regexp.Regexp
	validate        func(match []string) bool
}

var (
	hardSecretRules = []hardSecretRule{
		{
			name: "aws_access_key",
			hint: "AKIA",
			re:   regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`),
		},
		{
			name: "vault_token",
			hint: "hvs.",
			re:   regexp.MustCompile(`\bhvs\.[A-Za-z0-9_-]{20,}`),
		},
		{
			name: "github_classic_token",
			hint: "ghp_",
			re:   regexp.MustCompile(`\bghp_[A-Za-z0-9]{30,}`),
		},
		{
			name: "github_fine_grained_token",
			hint: "github_pat_",
			re:   regexp.MustCompile(`\bgithub_pat_[A-Za-z0-9_]{30,}`),
		},
		{
			name: "gitlab_pat",
			hint: "glpat-",
			re:   regexp.MustCompile(`\bglpat-[A-Za-z0-9_-]{20,}`),
		},
		{
			name:            "slack_token",
			hint:            "xox",
			caseInsensitive: true,
			re:              regexp.MustCompile(`(?i)\bxox[baprs]-[A-Za-z0-9-]{16,}`),
		},
		{
			name: "api_key_sk",
			hint: "sk-",
			re:   regexp.MustCompile(`\bsk-[A-Za-z0-9_-]{24,}`),
		},
		{
			name: "google_api_key",
			hint: "AIza",
			re:   regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{20,}`),
		},
		{
			name: "private_key_pem",
			hint: "PRIVATE KEY-----",
			re:   regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----`),
		},
		{
			name:            "bearer_token",
			hint:            "bearer",
			caseInsensitive: true,
			re:              regexp.MustCompile(`(?i)Authorization["']?\s*[:=]\s*["']?Bearer\s+([A-Za-z0-9._\-+/=]{24,})`),
			validate: func(m []string) bool {
				if len(m) < 2 {
					return false
				}
				val := m[1]
				return !isHardPlaceholderSecret(val) && !isNonSecretIdentifier(val) && meetsSecretStrength(val, 24)
			},
		},
		{
			name:            "antigravity_csrf_token",
			hint:            "x-antigravity-csrf-token",
			caseInsensitive: true,
			re:              regexp.MustCompile(`(?i)x-antigravity-csrf-token["']?\s*[:=]\s*(?:"([^"\r\n]{8,})"|'([^'\r\n]{8,})'|([A-Za-z0-9._\-+/=]{8,}))`),
			validate:        validateHardNamedToken,
		},
		{
			name:            "bao_token",
			hint:            "bao_token",
			caseInsensitive: true,
			re:              regexp.MustCompile(`(?i)\bbao_token["']?\s*[:=]\s*(?:"([^"\r\n]{12,})"|'([^'\r\n]{12,})'|([A-Za-z0-9._\-+/=]{12,}))`),
			validate:        validateHardNamedToken,
		},
	}

	// extraSecretPatterns are kept for aggressive egress redaction in RedactForEgress.
	extraSecretPatterns = []*regexp.Regexp{
		regexp.MustCompile(`(?i)xox[baprs]-[A-Za-z0-9\-]{16,}`),
		regexp.MustCompile(`AKIA[0-9A-Z]{16}`),
		regexp.MustCompile(`hvs\.[A-Za-z0-9_\-]{20,}`),
		regexp.MustCompile(`ghp_[A-Za-z0-9]{30,}`),
		regexp.MustCompile(`github_pat_[A-Za-z0-9_]{30,}`),
		regexp.MustCompile(`glpat-[A-Za-z0-9_\-]{20,}`),
		regexp.MustCompile(`sk-[A-Za-z0-9_\-]{24,}`),
		regexp.MustCompile(`AIza[0-9A-Za-z_\-]{20,}`),
		regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----`),
		regexp.MustCompile(`(?i)bao_token["']?\s*[:=]\s*["']?[A-Za-z0-9._\-]{12,}`),
	}

	// heuristicQuotedAssignRe matches generic secret assignments with quoted string literal values.
	heuristicQuotedAssignRe = regexp.MustCompile(
		`(?i)(?:password|secret|api[_-]?key|csrf[_-]?token|access[_-]?token|private[_-]?key)["']?\s*(?::=|:|=)\s*(?:"([^\s"]{12,})"|'([^\s']{12,})'|` + "`" + `([^\s` + "`" + `]{12,})` + "`" + `)`,
	)

	// heuristicCLIValRe additionally matches unquoted CLI/header/form secret assignments
	// (used strictly for shell command scanning, never for source code files).
	heuristicCLIValRe = regexp.MustCompile(
		`(?i)(?:password|secret|api[_-]?key|csrf[_-]?token|access[_-]?token|private[_-]?key)["']?\s*(?::=|:|=)\s*(?:"([^\s"]{12,})"|'([^\s']{12,})'|` + "`" + `([^\s` + "`" + `]{12,})` + "`" + `|([^\s"',;#]{12,}))`,
	)

	// heuristicShortBearerRe catches 16..23 char high-entropy Authorization: Bearer values as heuristic.
	heuristicShortBearerRe = regexp.MustCompile(`(?i)Authorization["']?\s*[:=]\s*["']?Bearer\s+([A-Za-z0-9._\-+/=]{16,23})(?:$|[\s"',;])`)

	heuristicKeywordHints = []string{
		"password",
		"secret",
		"api_key",
		"apikey",
		"api-key",
		"csrf_token",
		"csrftoken",
		"csrf-token",
		"access_token",
		"accesstoken",
		"access-token",
		"private_key",
		"privatekey",
		"private-key",
	}

	dottedIdentRe      = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_-]*)+$`)
	snakeOrKebabWordRe = regexp.MustCompile(`^[a-z]+([_-][a-z]+)+$`)
	screamingConstRe   = regexp.MustCompile(`^[A-Z]+(_[A-Z0-9]+)+$`)
	plainCodeIdentRe   = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

	nonSecretLiterals = map[string]bool{
		"string": true, "boolean": true, "number": true, "integer": true,
		"object": true, "array": true, "null": true, "undefined": true,
		"unknown": true, "never": true, "void": true, "any": true,
		"true": true, "false": true, "[]byte": true, "interface{}": true,
	}
)

func validateHardNamedToken(m []string) bool {
	if len(m) < 4 {
		return false
	}
	quoted := m[1] != "" || m[2] != ""
	val := m[1]
	if val == "" {
		val = m[2]
	}
	if val == "" {
		val = m[3]
	}
	if val == "" || isHardPlaceholderSecret(val) {
		return false
	}
	if nonSecretLiterals[strings.ToLower(val)] {
		return false
	}
	if !quoted {
		// Reject unquoted code field chains (req.CSRFToken, cfg.BaoToken) and pure-letter identifiers (csrfToken).
		if !strings.HasPrefix(val, "eyJ") && dottedIdentRe.MatchString(val) && !containsDigit(val) {
			return false
		}
		if plainCodeIdentRe.MatchString(val) && !containsDigit(val) && len(val) < 20 {
			return false
		}
	}
	return true
}

// DetectHardSecretInLine scans a single line for non-bypassable Hard Axiom secret formats.
// Lines lacking all known token prefixes/markers skip regex evaluation via fast-path pre-filtering.
func DetectHardSecretInLine(line string) (string, bool) {
	if len(line) < 20 {
		return "", false
	}
	for _, r := range hardSecretRules {
		if r.caseInsensitive {
			if !containsASCIIFold(line, r.hint) {
				continue
			}
		} else if !strings.Contains(line, r.hint) {
			continue
		}
		matches := r.re.FindAllStringSubmatch(line, -1)
		for _, m := range matches {
			if r.validate != nil {
				if r.validate(m) {
					return r.name, true
				}
				continue
			}
			candidate := m[0]
			if len(m) > 1 && m[1] != "" {
				candidate = m[1]
			}
			if !isHardPlaceholderSecret(candidate) {
				return r.name, true
			}
		}
	}
	return "", false
}

// DetectHeuristicSecretInLine scans a single line for generic secret assignments using
// code-aware filtering (quoted literals only unless allowUnquoted is true, non-secret rejection,
// and entropy/character-class thresholds).
func DetectHeuristicSecretInLine(line string, allowUnquoted bool) (string, bool) {
	if len(line) < 19 {
		return "", false
	}

	// Fast-path: check short Authorization: Bearer (16..23 chars) when "bearer" is present.
	if containsASCIIFold(line, "bearer") {
		for _, m := range heuristicShortBearerRe.FindAllStringSubmatch(line, -1) {
			if len(m) >= 2 && isHeuristicSecretCandidate(m[1], true) {
				return "secret_pattern", true
			}
		}
	}

	// Fast-path: generic assignments require ':' or '=' and (in code/file mode) a quote delimiter.
	if !strings.ContainsAny(line, ":=") {
		return "", false
	}
	if !allowUnquoted && !strings.ContainsAny(line, "\"'`") {
		return "", false
	}

	hasKeyword := false
	for _, kw := range heuristicKeywordHints {
		if containsASCIIFold(line, kw) {
			hasKeyword = true
			break
		}
	}
	if !hasKeyword {
		return "", false
	}

	re := heuristicQuotedAssignRe
	if allowUnquoted {
		re = heuristicCLIValRe
	}
	matches := re.FindAllStringSubmatch(line, -1)
	for _, m := range matches {
		val := ""
		quoted := false
		if len(m) > 1 && m[1] != "" {
			val, quoted = m[1], true
		} else if len(m) > 2 && m[2] != "" {
			val, quoted = m[2], true
		} else if len(m) > 3 && m[3] != "" {
			val, quoted = m[3], true
		} else if len(m) > 4 && m[4] != "" {
			val, quoted = m[4], false
		}
		if val == "" {
			continue
		}
		if isHeuristicSecretCandidate(val, quoted) {
			return "secret_pattern", true
		}
	}
	return "", false
}

// DetectSecretInLine evaluates Hard Axiom rules first, then code-aware Heuristic rules.
func DetectSecretInLine(line string, allowUnquoted bool) (SecretMatch, bool) {
	if rule, ok := DetectHardSecretInLine(line); ok {
		return SecretMatch{Rule: rule, IsHeuristic: false}, true
	}
	if rule, ok := DetectHeuristicSecretInLine(line, allowUnquoted); ok {
		return SecretMatch{Rule: rule, IsHeuristic: true}, true
	}
	return SecretMatch{}, false
}

// CheckZeroSecretExfil fails closed if payload contains Hard Axiom or code-aware Heuristic secret material.
func CheckZeroSecretExfil(payload []byte) error {
	if len(payload) == 0 {
		return nil
	}
	s := string(payload)
	for len(s) > 0 {
		var line string
		if idx := strings.IndexByte(s, '\n'); idx >= 0 {
			line = s[:idx]
			s = s[idx+1:]
		} else {
			line = s
			s = ""
		}
		if _, ok := DetectSecretInLine(line, false); ok {
			return ErrSecretExfil
		}
	}
	return nil
}

// ShannonEntropy computes the Shannon entropy of s in bits per byte/character.
func ShannonEntropy(s string) float64 {
	if len(s) == 0 {
		return 0
	}
	var counts [256]int
	for i := 0; i < len(s); i++ {
		counts[s[i]]++
	}
	total := float64(len(s))
	var entropy float64
	for _, c := range counts {
		if c == 0 {
			continue
		}
		p := float64(c) / total
		entropy -= p * math.Log2(p)
	}
	return entropy
}

func countCharClasses(s string) int {
	var hasLower, hasUpper, hasDigit, hasSymbol bool
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z':
			hasLower = true
		case c >= 'A' && c <= 'Z':
			hasUpper = true
		case c >= '0' && c <= '9':
			hasDigit = true
		default:
			hasSymbol = true
		}
	}
	n := 0
	if hasLower {
		n++
	}
	if hasUpper {
		n++
	}
	if hasDigit {
		n++
	}
	if hasSymbol {
		n++
	}
	return n
}

func containsDigit(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= '0' && s[i] <= '9' {
			return true
		}
	}
	return false
}

func meetsSecretStrength(val string, minLen int) bool {
	if len(val) < minLen {
		return false
	}
	if len(val) >= 16 && ShannonEntropy(val) >= 3.3 {
		return true
	}
	if len(val) >= 12 && countCharClasses(val) >= 3 {
		return true
	}
	return false
}

func isHeuristicSecretCandidate(val string, quoted bool) bool {
	if len(val) < 12 {
		return false
	}
	if isHeuristicPlaceholderSecret(val) || isNonSecretIdentifier(val) {
		return false
	}
	if !quoted {
		// Reject unquoted function calls or array/type expressions (e.g. os.Getenv("X"), []byte(x)).
		if strings.ContainsAny(val, "()[]{}") {
			return false
		}
	}
	return meetsSecretStrength(val, 12)
}

func isNonSecretIdentifier(val string) bool {
	low := strings.ToLower(val)
	if nonSecretLiterals[low] {
		return true
	}
	// URL routes and URLs.
	if strings.HasPrefix(val, "/") ||
		strings.HasPrefix(low, "http://") ||
		strings.HasPrefix(low, "https://") ||
		strings.HasPrefix(low, "ws://") ||
		strings.HasPrefix(low, "wss://") {
		return true
	}
	// Code field chains / i18n keys (e.g. req.ClientSecret, auth.password_required),
	// preserving JWTs which begin with "eyJ".
	if !strings.HasPrefix(val, "eyJ") && dottedIdentRe.MatchString(val) {
		return true
	}
	// Pure lowercase snake_case or kebab-case identifiers/enum values (e.g. client_secret_basic).
	if snakeOrKebabWordRe.MatchString(val) {
		return true
	}
	// SCREAMING_SNAKE_CASE constant/env names (e.g. OAUTH_CLIENT_SECRET_KEY).
	if screamingConstRe.MatchString(val) {
		return true
	}
	return false
}

func isHardPlaceholderSecret(val string) bool {
	if val == "" {
		return true
	}
	if strings.Contains(val, "$") || strings.Contains(val, "<") || strings.Contains(val, ">") ||
		strings.Contains(val, "...") || strings.Contains(val, "{{") || strings.Contains(val, "}}") {
		return true
	}
	low := strings.ToLower(val)
	for _, marker := range []string{
		"redacted", "example", "dummy", "fake", "test_token", "changeme", "your_token", "your_", "placeholder", "xxx",
	} {
		if strings.Contains(low, marker) {
			return true
		}
	}
	return false
}

func isHeuristicPlaceholderSecret(val string) bool {
	if isHardPlaceholderSecret(val) {
		return true
	}
	low := strings.ToLower(val)
	for _, marker := range []string{
		"test", "mock", "sample", "not_set", "unset", "replace_me", "replace-me",
	} {
		if strings.Contains(low, marker) {
			return true
		}
	}
	return false
}

// containsASCIIFold reports whether s contains lowerNeedle using ASCII case-insensitive matching
// without allocating a lowercased copy of s. lowerNeedle must already be ASCII lowercase.
func containsASCIIFold(s, lowerNeedle string) bool {
	n := len(lowerNeedle)
	if n == 0 {
		return true
	}
	if len(s) < n {
		return false
	}
	first := lowerNeedle[0]
	firstUpper := first
	if first >= 'a' && first <= 'z' {
		firstUpper = first - ('a' - 'A')
	}
	limit := len(s) - n
	for i := 0; i <= limit; i++ {
		c := s[i]
		if c != first && c != firstUpper {
			continue
		}
		match := true
		for j := 1; j < n; j++ {
			sc := s[i+j]
			if sc >= 'A' && sc <= 'Z' {
				sc += 'a' - 'A'
			}
			if sc != lowerNeedle[j] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

// RedactForEgress scrubs secrets before emitting data to external or QA contexts.
func RedactForEgress(payload []byte) []byte {
	out := crypto.RedactSecrets(payload)
	s := string(out)
	for _, re := range extraSecretPatterns {
		s = re.ReplaceAllString(s, "[REDACTED:TOKEN]")
	}
	return []byte(s)
}

var destructiveSQLPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?is)\bDROP\s+TABLE\b`),
	regexp.MustCompile(`(?is)\bDROP\s+COLUMN\b`),
	regexp.MustCompile(`(?is)\bDROP\s+DATABASE\b`),
	regexp.MustCompile(`(?is)\bDROP\s+SCHEMA\b`),
	regexp.MustCompile(`(?is)\bTRUNCATE\s+(?:TABLE\s+)?[A-Za-z0-9_."]+`),
	regexp.MustCompile(`(?is)\bALTER\s+TABLE\b[\s\S]*?\bDROP\b`),
}

var deleteStmtPattern = regexp.MustCompile(`(?is)\bDELETE\s+FROM\s+[A-Za-z0-9_."]+(?:\s+[^;]*)?`)

// ContainsDestructiveSQL detects non-delegable destructive SQL statements.
func ContainsDestructiveSQL(sqlText string) (bool, string) {
	if strings.TrimSpace(sqlText) == "" {
		return false, ""
	}
	for _, re := range destructiveSQLPatterns {
		if m := re.FindString(sqlText); m != "" {
			return true, strings.TrimSpace(m)
		}
	}
	for _, stmt := range deleteStmtPattern.FindAllString(sqlText, -1) {
		if !strings.Contains(strings.ToUpper(stmt), " WHERE ") {
			return true, strings.TrimSpace(stmt)
		}
	}
	return false, ""
}
