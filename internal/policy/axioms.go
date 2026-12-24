package policy

import (
	"errors"
	"path"
	"regexp"
	"strings"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
)

// Compile-time immutable axiom identifiers.
const (
	AxiomNoSelfAmendment = "NO_SELF_AMENDMENT"
	AxiomZeroSecretExfil = "ZERO_SECRET_EXFIL"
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

var extraSecretPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)xox[baprs]-[A-Za-z0-9\-]{16,}`),
	regexp.MustCompile(`AKIA[0-9A-Z]{16}`),
	regexp.MustCompile(`hvs\.[A-Za-z0-9_\-]{20,}`),
	regexp.MustCompile(`ghp_[A-Za-z0-9]{30,}`),
	regexp.MustCompile(`github_pat_[A-Za-z0-9_]{30,}`),
	regexp.MustCompile(`glpat-[A-Za-z0-9_\-]{20,}`),
	regexp.MustCompile(`sk-[A-Za-z0-9_\-]{24,}`),
	regexp.MustCompile(`-----BEGIN (?:RSA |EC |OPENSSH |DSA |ENCRYPTED )?PRIVATE KEY-----`),
	regexp.MustCompile(`(?i)bao_token["']?\s*[:=]\s*["']?[A-Za-z0-9._\-]{12,}`),
}

// CheckZeroSecretExfil fails closed if payload contains secret-like material.
func CheckZeroSecretExfil(payload []byte) error {
	if len(payload) == 0 {
		return nil
	}
	redacted := crypto.RedactSecrets(payload)
	if string(redacted) != string(payload) {
		return ErrSecretExfil
	}
	for _, re := range extraSecretPatterns {
		if re.Match(payload) {
			return ErrSecretExfil
		}
	}
	return nil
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
