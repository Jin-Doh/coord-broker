package watch

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultGitLabAPIURL is the default GitLab REST API v4 endpoint (override via GITLAB_API_URL).
	DefaultGitLabAPIURL = "https://gitlab.com/api/v4"
	// DefaultGitLabProject is empty by default; pass --project or set GITLAB_PROJECT.
	DefaultGitLabProject = ""

	defaultKVScope            = "shared/infra"
	defaultKVKey              = "GITLAB_TOKEN"
	kvLookupTimeout           = 10 * time.Second
	gitlabRedactedPlaceholder = "[REDACTED:GITLAB_TOKEN]"
)

// TokenLoader loads and caches the GitLab token in memory only and redacts known secrets.
type TokenLoader struct {
	mu          sync.Mutex
	gitlabToken string
	extras      []string
}

// NewTokenLoader constructs an empty in-memory TokenLoader.
func NewTokenLoader() *TokenLoader {
	return &TokenLoader{}
}

// RegisterSecret registers an additional secret string to be masked by Redact.
func (t *TokenLoader) RegisterSecret(secret string) {
	if t == nil {
		return
	}
	trimmed := strings.TrimSpace(secret)
	if trimmed == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, existing := range t.extras {
		if existing == trimmed {
			return
		}
	}
	t.extras = append(t.extras, trimmed)
}

// GetGitLabToken returns the GitLab API token from memory, GITLAB_TOKEN env, or the kv CLI.
// The token is kept strictly in memory and never logged or written to disk.
func (t *TokenLoader) GetGitLabToken(ctx context.Context) (string, error) {
	if t == nil {
		return "", errors.New("token loader is nil")
	}
	t.mu.Lock()
	if t.gitlabToken != "" {
		tok := t.gitlabToken
		t.mu.Unlock()
		return tok, nil
	}
	t.mu.Unlock()

	if envTok := strings.TrimSpace(os.Getenv("GITLAB_TOKEN")); envTok != "" {
		t.mu.Lock()
		t.gitlabToken = envTok
		t.mu.Unlock()
		return envTok, nil
	}

	kvBin := strings.TrimSpace(os.Getenv("KV_BIN"))
	if kvBin == "" {
		return "", errors.New("GITLAB_TOKEN environment variable is required (or set KV_BIN to use an external secret helper)")
	}
	scope := strings.TrimSpace(os.Getenv("GITLAB_KV_SCOPE"))
	if scope == "" {
		scope = defaultKVScope
	}
	key := strings.TrimSpace(os.Getenv("GITLAB_KV_KEY"))
	if key == "" {
		key = defaultKVKey
	}

	kvCtx, cancel := context.WithTimeout(ctx, kvLookupTimeout)
	defer cancel()

	cmd := exec.CommandContext(kvCtx, kvBin, "get", scope, key, "--reveal")
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		errMsg := strings.TrimSpace(stderr.String())
		if errMsg != "" {
			// Guard against any accidental echo of the stdout token inside stderr.
			if rawTok := strings.TrimSpace(stdout.String()); rawTok != "" {
				errMsg = strings.ReplaceAll(errMsg, rawTok, gitlabRedactedPlaceholder)
			}
			return "", fmt.Errorf("kv get %s %s failed: %w: %s", scope, key, err, errMsg)
		}
		return "", fmt.Errorf("kv get %s %s failed: %w", scope, key, err)
	}

	tok := strings.TrimSpace(stdout.String())
	if tok == "" {
		return "", fmt.Errorf("kv get %s %s returned an empty token", scope, key)
	}

	t.mu.Lock()
	t.gitlabToken = tok
	t.mu.Unlock()
	return tok, nil
}

// Redact replaces the cached GitLab token (and any registered extra secrets) with
// [REDACTED:ANTIGRAVITY_GITLAB_TOKEN].
func (t *TokenLoader) Redact(s string) string {
	if s == "" {
		return s
	}
	var secrets []string
	if t != nil {
		t.mu.Lock()
		if t.gitlabToken != "" {
			secrets = append(secrets, t.gitlabToken)
		}
		secrets = append(secrets, t.extras...)
		t.mu.Unlock()
	}
	if envTok := strings.TrimSpace(os.Getenv("GITLAB_TOKEN")); envTok != "" {
		secrets = append(secrets, envTok)
	}
	if len(secrets) == 0 {
		return s
	}

	// Replace longer secrets first so shorter substrings do not leave partial fragments.
	sort.Slice(secrets, func(i, j int) bool {
		return len(secrets[i]) > len(secrets[j])
	})

	out := s
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		out = strings.ReplaceAll(out, secret, gitlabRedactedPlaceholder)
	}
	return out
}
