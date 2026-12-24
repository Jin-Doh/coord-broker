package hooks

import (
	"bufio"
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
)

const (
	maxFirstUserPromptRunes = 200
	maxAutoGoalScanLines    = 200
)

var (
	codeFileExts = map[string]bool{
		".go":   true,
		".ts":   true,
		".tsx":  true,
		".js":   true,
		".jsx":  true,
		".py":   true,
		".rs":   true,
		".sql":  true,
		".sh":   true,
		".yaml": true,
		".yml":  true,
		".json": true,
	}

	nonCodeLockBasenames = map[string]bool{
		"go.sum":            true,
		"package-lock.json": true,
		"bun.lock":          true,
		"bun.lockb":         true,
		"yarn.lock":         true,
		"pnpm-lock.yaml":    true,
		"cargo.lock":        true,
		"poetry.lock":       true,
		"uv.lock":           true,
		"composer.lock":     true,
		"gemfile.lock":      true,
	}
)

// IsCodeFilePath reports whether relPath is a code, schema, or config file
// eligible to count toward Auto-Goal creation.
func IsCodeFilePath(relPath string) bool {
	norm := normalizeClaimPath(relPath)
	if norm == "" {
		return false
	}
	base := strings.ToLower(filepath.Base(norm))
	if nonCodeLockBasenames[base] {
		return false
	}
	ext := strings.ToLower(filepath.Ext(base))
	return codeFileExts[ext]
}

func isHighRiskAutoGoalPath(normPath string) bool {
	p := strings.ToLower(normPath)
	if p == ".gitlab-ci.yml" || strings.HasSuffix(p, "/.gitlab-ci.yml") {
		return true
	}
	if strings.HasPrefix(p, ".github/workflows/") || strings.Contains(p, "/.github/workflows/") {
		return true
	}
	for _, seg := range []string{"migrations/", "auth/", "security/"} {
		if strings.HasPrefix(p, seg) || strings.Contains(p, "/"+seg) {
			return true
		}
	}
	return false
}

// ShouldTriggerAutoGoalOnEdit reports whether the session's touchedPaths warrant
// auto-creating a Traceknot Goal Contract: true when at least 2 distinct code files
// have been touched, or at least 1 high-risk path (migrations/, auth/, security/,
// .github/workflows/, .gitlab-ci.yml).
func ShouldTriggerAutoGoalOnEdit(touchedPaths []string) bool {
	seenCode := make(map[string]struct{}, len(touchedPaths))
	for _, raw := range touchedPaths {
		norm := normalizeClaimPath(raw)
		if norm == "" || !IsCodeFilePath(norm) {
			continue
		}
		if isHighRiskAutoGoalPath(norm) {
			return true
		}
		seenCode[norm] = struct{}{}
		if len(seenCode) >= 2 {
			return true
		}
	}
	return false
}

type autoGoalTranscriptEntry struct {
	Type    string          `json:"type"`
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
	Text    string          `json:"text"`
	Message *struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
		Text    string          `json:"text"`
	} `json:"message"`
	UserInput string `json:"userInput"`
	Prompt    string `json:"prompt"`
}

func isUserPromptEntry(e autoGoalTranscriptEntry) bool {
	t := strings.ToUpper(strings.TrimSpace(e.Type))
	r := strings.ToLower(strings.TrimSpace(e.Role))
	if e.Message != nil && r == "" {
		r = strings.ToLower(strings.TrimSpace(e.Message.Role))
	}
	if strings.Contains(t, "SYSTEM") || r == "system" {
		return false
	}
	if t == "USER_INPUT" || t == "USER_MESSAGE" || t == "USER" ||
		strings.HasSuffix(t, "_USER_INPUT") || strings.HasSuffix(t, "_USER_MESSAGE") {
		return true
	}
	if r == "user" && (t == "" || t == "MESSAGE" || t == "USER") {
		return true
	}
	return false
}

func isSystemInjectedText(text string) bool {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return true
	}
	lower := strings.ToLower(trimmed)
	for _, prefix := range []string{
		"<system_message>",
		"[system_message]",
		"<system-reminder>",
		"[coord-broker]",
		"[quota]",
	} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

func extractUserPromptText(e autoGoalTranscriptEntry) string {
	if s := extractEntryText(transcriptEntry{Content: e.Content, Text: e.Text}); s != "" {
		return s
	}
	if e.Message != nil {
		if s := extractEntryText(transcriptEntry{Content: e.Message.Content, Text: e.Message.Text}); s != "" {
			return s
		}
	}
	if s := strings.TrimSpace(e.UserInput); s != "" {
		return s
	}
	return strings.TrimSpace(e.Prompt)
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes])
}

// ExtractFirstUserPrompt reads the first non-system user message from transcriptPath
// (transcript.jsonl), collapsing whitespace and truncating to at most 200 runes.
func ExtractFirstUserPrompt(transcriptPath string) string {
	path := strings.TrimSpace(transcriptPath)
	if path == "" {
		return ""
	}
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer func() { _ = f.Close() }()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 512*1024)

	linesRead := 0
	for scanner.Scan() && linesRead < maxAutoGoalScanLines {
		linesRead++
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var entry autoGoalTranscriptEntry
		if err := json.Unmarshal(line, &entry); err != nil {
			continue
		}
		if !isUserPromptEntry(entry) {
			continue
		}
		text := extractUserPromptText(entry)
		if isSystemInjectedText(text) {
			continue
		}
		normalized := strings.Join(strings.Fields(text), " ")
		if normalized == "" {
			continue
		}
		return truncateRunes(normalized, maxFirstUserPromptRunes)
	}
	return ""
}
