package mesh

import (
	"net/url"
	"strings"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
)

// NormalizeOriginURL canonicalizes SSH, SCP-style, and HTTP(S) git remote URLs
// into "host/path" form (lowercase, no credentials, no default port, no trailing .git).
func NormalizeOriginURL(originURL string) string {
	raw := strings.TrimSpace(originURL)
	if raw == "" {
		return ""
	}
	// Handle SCP-style syntax like git@github.com:org/repo.git
	if !strings.Contains(raw, "://") {
		if at := strings.Index(raw, "@"); at >= 0 {
			raw = raw[at+1:]
		}
		if colon := strings.Index(raw, ":"); colon >= 0 {
			host := strings.ToLower(strings.TrimSpace(raw[:colon]))
			p := strings.TrimPrefix(strings.TrimSpace(raw[colon+1:]), "/")
			return normalizeHostPath(host, "", p)
		}
		return normalizeHostPath("", "", raw)
	}

	u, err := url.Parse(raw)
	if err != nil {
		return strings.ToLower(strings.TrimSuffix(strings.TrimSpace(raw), ".git"))
	}
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	scheme := strings.ToLower(u.Scheme)
	if (scheme == "https" && port == "443") ||
		(scheme == "http" && port == "80") ||
		(scheme == "ssh" && port == "22") ||
		(scheme == "git" && port == "9418") {
		port = ""
	}
	return normalizeHostPath(host, port, u.Path)
}

func normalizeHostPath(host, port, p string) string {
	p = strings.ReplaceAll(p, "\\", "/")
	p = strings.Trim(p, "/")
	p = strings.ToLower(p)
	p = strings.TrimSuffix(p, ".git")
	p = strings.Trim(p, "/")
	if host == "" {
		return p
	}
	hp := host
	if port != "" {
		hp = host + ":" + port
	}
	if p == "" {
		return hp
	}
	return hp + "/" + p
}

// RepoUID returns the canonical lowercase SHA-256 hex digest of the normalized origin URL.
func RepoUID(originURL string) string {
	norm := NormalizeOriginURL(originURL)
	if norm == "" {
		return ""
	}
	return crypto.SHA256Hex([]byte(norm))
}
