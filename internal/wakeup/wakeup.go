package wakeup

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/daemon"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	timeLayout = "2006-01-02T15:04:05.000000000Z"

	// GlobalOptOutKey is the sentinel session_id in wakeup_prefs that mutes auto-wake globally.
	GlobalOptOutKey = "*"

	// ControlRoomSender identifies operator-initiated wakeup events triggered from the Control Room.
	ControlRoomSender = "control-room"
	// ControlRoomThreadPrefix namespaces Control Room event keys in wakeup_events.thread_id.
	ControlRoomThreadPrefix = "control-room:"

	StatusPending = "pending"
	StatusSending = "sending"
	StatusSent    = "sent"
	StatusSkipped = "skipped"
	StatusFailed  = "failed"

	DefaultRecipientCooldown      = 60 * time.Second
	DefaultPairCooldown           = 45 * time.Second
	DefaultMaxPerThread           = 3
	DefaultMaxPerHour             = 12
	DefaultGlobalCap15m           = 20
	DefaultSendTimeout            = 8 * time.Second
	DefaultStaleSendingAge        = 30 * time.Second
	DefaultMaxAttempts            = 3
	DefaultParentSyncInterval     = 5 * time.Second
	DefaultParentNegativeCacheTTL = 60 * time.Second
	DefaultParentSyncMaxSessions  = 16
	maxRerouteHops                = 4
)

var (
	validSessionIDRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	ansiEscapeRe     = regexp.MustCompile(`\x1b\[[0-9;]*[A-Za-z]`)
)

// Config controls cooldowns, loop-prevention caps, and agentapi execution.
type Config struct {
	AgentAPIBin            string
	RecipientCooldown      time.Duration
	PairCooldown           time.Duration
	MaxPerThread           int
	MaxPerHour             int
	GlobalCap15m           int
	SendTimeout            time.Duration
	StaleSendingAge        time.Duration
	MaxAttempts            int
	ParentSyncInterval     time.Duration
	ParentNegativeCacheTTL time.Duration
	ParentSyncMaxSessions  int
	Now                    func() time.Time
}

// DefaultConfig returns production defaults with optional env var overrides.
func DefaultConfig() Config {
	cfg := Config{
		AgentAPIBin:            resolveAgentAPIBin(),
		RecipientCooldown:      envDurationSec("COORD_WAKE_COOLDOWN_SECONDS", DefaultRecipientCooldown, 5*time.Second),
		PairCooldown:           envDurationSec("COORD_WAKE_PAIR_COOLDOWN_SECONDS", DefaultPairCooldown, 5*time.Second),
		MaxPerThread:           envInt("COORD_WAKE_MAX_PER_THREAD", DefaultMaxPerThread, 1, 20),
		MaxPerHour:             envInt("COORD_WAKE_MAX_PER_HOUR", DefaultMaxPerHour, 1, 120),
		GlobalCap15m:           envInt("COORD_WAKE_GLOBAL_CAP_15M", DefaultGlobalCap15m, 1, 200),
		SendTimeout:            DefaultSendTimeout,
		StaleSendingAge:        DefaultStaleSendingAge,
		MaxAttempts:            envInt("COORD_WAKE_MAX_ATTEMPTS", DefaultMaxAttempts, 1, 10),
		ParentSyncInterval:     DefaultParentSyncInterval,
		ParentNegativeCacheTTL: DefaultParentNegativeCacheTTL,
		ParentSyncMaxSessions:  DefaultParentSyncMaxSessions,
		Now:                    func() time.Time { return time.Now().UTC() },
	}
	return cfg
}

func (c Config) normalized() Config {
	if strings.TrimSpace(c.AgentAPIBin) == "" {
		c.AgentAPIBin = resolveAgentAPIBin()
	}
	if c.RecipientCooldown <= 0 {
		c.RecipientCooldown = DefaultRecipientCooldown
	}
	if c.PairCooldown <= 0 {
		c.PairCooldown = DefaultPairCooldown
	}
	if c.MaxPerThread <= 0 {
		c.MaxPerThread = DefaultMaxPerThread
	}
	if c.MaxPerHour <= 0 {
		c.MaxPerHour = DefaultMaxPerHour
	}
	if c.GlobalCap15m <= 0 {
		c.GlobalCap15m = DefaultGlobalCap15m
	}
	if c.SendTimeout <= 0 {
		c.SendTimeout = DefaultSendTimeout
	}
	if c.StaleSendingAge <= 0 {
		c.StaleSendingAge = DefaultStaleSendingAge
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = DefaultMaxAttempts
	}
	if c.ParentSyncInterval <= 0 {
		c.ParentSyncInterval = DefaultParentSyncInterval
	}
	if c.ParentNegativeCacheTTL <= 0 {
		c.ParentNegativeCacheTTL = DefaultParentNegativeCacheTTL
	}
	if c.ParentSyncMaxSessions <= 0 {
		c.ParentSyncMaxSessions = DefaultParentSyncMaxSessions
	}
	if c.Now == nil {
		c.Now = func() time.Time { return time.Now().UTC() }
	}
	return c
}

func resolveAgentAPIBin() string {
	if env := strings.TrimSpace(os.Getenv("COORD_AGENTAPI_BIN")); env != "" {
		return env
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		candidate := filepath.Join(home, ".gemini", "antigravity", "bin", "agentapi")
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate
		}
	}
	if p, err := exec.LookPath("agentapi"); err == nil {
		return p
	}
	return "agentapi"
}

func envDurationSec(key string, fallback, minVal time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	sec, err := strconv.Atoi(raw)
	if err != nil || sec <= 0 {
		return fallback
	}
	d := time.Duration(sec) * time.Second
	if d < minVal {
		return minVal
	}
	return d
}

func envInt(key string, fallback, minVal, maxVal int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	if v < minVal {
		return minVal
	}
	if v > maxVal {
		return maxVal
	}
	return v
}

// EnvDisabled reports whether COORD_AUTO_WAKE explicitly disables auto-wake.
func EnvDisabled() bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv("COORD_AUTO_WAKE")))
	return v == "0" || v == "false" || v == "off" || v == "no"
}

// EnvReady reports whether Antigravity's official agentapi environment is present in this process.
func EnvReady() bool {
	return strings.TrimSpace(os.Getenv("ANTIGRAVITY_LS_ADDRESS")) != "" &&
		strings.TrimSpace(os.Getenv("ANTIGRAVITY_CSRF_TOKEN")) != ""
}

// ValidateSessionID strictly enforces safe non-flag, non-traversal session identifiers.
func ValidateSessionID(id string) bool {
	return validSessionIDRe.MatchString(strings.TrimSpace(id))
}

// Event represents a persisted row in wakeup_events.
type Event struct {
	EventID          string `json:"event_id"`
	ThreadID         string `json:"thread_id"`
	Round            int    `json:"round"`
	RepoRoot         string `json:"repo_root,omitempty"`
	SenderSession    string `json:"sender_session"`
	RecipientSession string `json:"recipient_session"`
	Intent           string `json:"intent,omitempty"`
	Title            string `json:"title,omitempty"`
	Message          string `json:"message,omitempty"`
	Status           string `json:"status"`
	SkipReason       string `json:"skip_reason,omitempty"`
	ErrorText        string `json:"error_text,omitempty"`
	AttemptCount     int    `json:"attempt_count"`
	CreatedAt        string `json:"created_at"`
	DispatchedAt     string `json:"dispatched_at,omitempty"`
	UpdatedAt        string `json:"updated_at"`
}

// Summary is a compact wakeup status attached to MCP coordination responses.
type Summary struct {
	EventID    string `json:"event_id,omitempty"`
	Status     string `json:"status"`
	SkipReason string `json:"skip_reason,omitempty"`
	Error      string `json:"error,omitempty"`
}

// Pref represents an opt-out/opt-in entry in wakeup_prefs.
type Pref struct {
	SessionID string `json:"session_id"`
	Enabled   bool   `json:"enabled"`
	Reason    string `json:"reason,omitempty"`
	UpdatedAt string `json:"updated_at"`
}

// EnqueueRequest captures a coordination round eligible for auto-wake.
type EnqueueRequest struct {
	ThreadID         string
	Round            int
	RepoRoot         string
	SenderSession    string
	RecipientSession string
	Intent           string
	ThreadStatus     string
	Escalated        bool
	AutoWake         *bool // nil defaults to true; explicit false opts out this call
}

// ControlRoomRequest captures an operator-initiated Control Room action eligible for automatic session wakeup.
type ControlRoomRequest struct {
	EventKey         string
	RepoRoot         string
	RecipientSession string
	Action           string
	Title            string
	Message          string
}

func isControlRoomEvent(threadID, sender string) bool {
	return strings.HasPrefix(strings.TrimSpace(threadID), ControlRoomThreadPrefix) &&
		strings.TrimSpace(sender) == ControlRoomSender
}

// RecipientState describes optional pre-send inspection of the target conversation.
type RecipientState struct {
	Known                bool
	NotFound             bool
	RunState             string // RUN_STATE_IDLE | RUN_STATE_RUNNING | RUN_STATE_CANCELLING
	IsSubagent           bool
	ParentConversationID string
	RootConversationID   string
}

// Runner abstracts agentapi delivery and optional conversation state checks for testing.
type Runner interface {
	InspectRecipient(ctx context.Context, recipientID string) RecipientState
	SendMessage(ctx context.Context, title, recipientID, message string) error
}

// AgentAPIRunner invokes the official Antigravity agentapi CLI and documented ConversationService.
type AgentAPIRunner struct {
	Bin        string
	HTTPClient *http.Client
}

// NewAgentAPIRunner creates a production Runner backed by the official agentapi CLI.
func NewAgentAPIRunner(bin string) *AgentAPIRunner {
	if strings.TrimSpace(bin) == "" {
		bin = resolveAgentAPIBin()
	}
	return &AgentAPIRunner{
		Bin:        bin,
		HTTPClient: &http.Client{Timeout: 2 * time.Second},
	}
}

// InspectRecipient queries the documented ConversationService/GetConversation RPC when LS env is set.
func (r *AgentAPIRunner) InspectRecipient(ctx context.Context, recipientID string) RecipientState {
	lsAddr := strings.TrimSpace(os.Getenv("ANTIGRAVITY_LS_ADDRESS"))
	csrf := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CSRF_TOKEN"))
	if lsAddr == "" || csrf == "" || !ValidateSessionID(recipientID) {
		return RecipientState{}
	}
	if !strings.HasPrefix(lsAddr, "http://") && !strings.HasPrefix(lsAddr, "https://") {
		lsAddr = "http://" + lsAddr
	}
	url := strings.TrimRight(lsAddr, "/") + "/product.v1.ConversationService/GetConversation"
	body, err := json.Marshal(map[string]string{"conversationId": recipientID})
	if err != nil {
		return RecipientState{}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return RecipientState{}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connect-Protocol-Version", "1")
	req.Header.Set("x-antigravity-csrf-token", csrf)

	hc := r.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 2 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return RecipientState{}
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return RecipientState{NotFound: true}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errBody struct {
			Code string `json:"code"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&errBody)
		if strings.EqualFold(strings.TrimSpace(errBody.Code), "not_found") {
			return RecipientState{NotFound: true}
		}
		// Transient 5xx/auth/etc.: do not treat as permanently missing in LS.
		return RecipientState{}
	}
	var parsed struct {
		Metadata struct {
			ParentConversationID string `json:"parentConversationId"`
			RootConversationID   string `json:"rootConversationId"`
		} `json:"metadata"`
		State struct {
			RunState string `json:"runState"`
		} `json:"state"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return RecipientState{}
	}
	recID := strings.TrimSpace(recipientID)
	parentID := strings.TrimSpace(parsed.Metadata.ParentConversationID)
	rootID := strings.TrimSpace(parsed.Metadata.RootConversationID)
	if parentID == recID {
		parentID = ""
	}
	if rootID == recID {
		rootID = ""
	}
	return RecipientState{
		Known:                true,
		RunState:             strings.TrimSpace(parsed.State.RunState),
		IsSubagent:           parentID != "" || rootID != "",
		ParentConversationID: parentID,
		RootConversationID:   rootID,
	}
}

// Ready reports whether the official Antigravity LS + CSRF environment is available for delivery.
func (r *AgentAPIRunner) Ready() bool {
	return EnvReady()
}

// SendMessage executes `agentapi send-message --title=<title> -- <recipientID> <message>` (never --as-user).
func (r *AgentAPIRunner) SendMessage(ctx context.Context, title, recipientID, message string) error {
	if !ValidateSessionID(recipientID) {
		return fmt.Errorf("invalid recipient_session %q", recipientID)
	}
	if !EnvReady() {
		return errors.New("ANTIGRAVITY_LS_ADDRESS / ANTIGRAVITY_CSRF_TOKEN not set")
	}
	bin := strings.TrimSpace(r.Bin)
	if bin == "" {
		bin = resolveAgentAPIBin()
	}
	cleanTitle := sanitizeSingleLine(title, 80)
	if cleanTitle == "" {
		cleanTitle = "coord-broker coordination"
	}
	cleanMsg := sanitizeMessage(message, 600)
	if cleanMsg == "" {
		return errors.New("empty wakeup message")
	}
	cmd := exec.CommandContext(ctx, bin, "send-message", "--title="+cleanTitle, "--", recipientID, cleanMsg)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		detail := sanitizeSingleLine(redactSecrets(out.String()), 200)
		if detail != "" {
			return fmt.Errorf("agentapi send-message failed: %v (%s)", err, detail)
		}
		return fmt.Errorf("agentapi send-message failed: %w", err)
	}
	// agentapi may exit 0 with an {"error":"..."} JSON body in some failure modes; check explicitly.
	var errProbe struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(out.Bytes(), &errProbe) == nil && strings.TrimSpace(errProbe.Error) != "" {
		return fmt.Errorf("agentapi error: %s", sanitizeSingleLine(redactSecrets(errProbe.Error), 200))
	}
	return nil
}

func redactSecrets(s string) string {
	out := crypto.RedactString(s)
	if tok := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CSRF_TOKEN")); tok != "" {
		out = strings.ReplaceAll(out, tok, "[REDACTED]")
	}
	return out
}

func newEventID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "wk-" + hex.EncodeToString(b[:])
}

func sanitizeSingleLine(s string, maxRunes int) string {
	s = ansiEscapeRe.ReplaceAllString(s, "")
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := false
	for _, r := range s {
		if r == '\r' || r == '\n' || r == '\t' {
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		if unicode.IsControl(r) {
			continue
		}
		b.WriteRune(r)
		lastSpace = (r == ' ')
	}
	out := strings.TrimSpace(b.String())
	runes := []rune(out)
	if maxRunes > 0 && len(runes) > maxRunes {
		return string(runes[:maxRunes])
	}
	return out
}

func sanitizeMessage(s string, maxRunes int) string {
	s = ansiEscapeRe.ReplaceAllString(s, "")
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r == '\r' {
			continue
		}
		if r != '\n' && r != '\t' && unicode.IsControl(r) {
			continue
		}
		b.WriteRune(r)
	}
	out := strings.TrimSpace(b.String())
	runes := []rune(out)
	if maxRunes > 0 && len(runes) > maxRunes {
		return string(runes[:maxRunes])
	}
	return out
}

func resolveSubagentRootID(recipientID string, rstate RecipientState) string {
	rec := strings.TrimSpace(recipientID)
	if root := strings.TrimSpace(rstate.RootConversationID); root != "" && root != rec {
		return root
	}
	if parent := strings.TrimSpace(rstate.ParentConversationID); parent != "" && parent != rec {
		return parent
	}
	return ""
}

func formatReroutedMessage(origRecipient, origMessage string) string {
	prefix := fmt.Sprintf("[rerouted from subagent %s]\n", shortID(origRecipient))
	return sanitizeMessage(prefix+origMessage, 600)
}

func shortID(id string) string {
	id = strings.TrimSpace(id)
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

func formatWakeTitle(threadID string, round int) string {
	return sanitizeSingleLine(fmt.Sprintf("coord-broker %s R%d", threadID, round), 80)
}

func formatWakeMessage(req EnqueueRequest) string {
	repoBase := filepath.Base(strings.TrimSpace(req.RepoRoot))
	if repoBase == "" || repoBase == "." || repoBase == "/" {
		repoBase = "workspace"
	}
	intent := sanitizeSingleLine(req.Intent, 80)
	if intent == "" {
		intent = "coordinate"
	}
	msg := fmt.Sprintf(
		"[coord-broker auto-wake] thread=%s round=%d from=%s repo=%s intent=%s\n"+
			"Action: call coord_get_thread(thread_id=%q), reply with coord_reply_coordination, and finalize with coord_commit_coordination.\n"+
			"(Opt out for this session: `coord-broker wakeup opt-out --session %s`)",
		sanitizeSingleLine(req.ThreadID, 48),
		req.Round,
		shortID(req.SenderSession),
		sanitizeSingleLine(repoBase, 48),
		intent,
		sanitizeSingleLine(req.ThreadID, 48),
		sanitizeSingleLine(req.RecipientSession, 64),
	)
	return sanitizeMessage(msg, 600)
}

func checkKillSwitchLocked(ctx context.Context, conn *sql.Conn) bool {
	var raw string
	err := conn.QueryRowContext(ctx, `SELECT value FROM daemon_flags WHERE key = 'KILL_SWITCH'`).Scan(&raw)
	if err != nil {
		return false
	}
	v := strings.TrimSpace(raw)
	if v == "" || v == "0" || strings.EqualFold(v, "false") || strings.EqualFold(v, "off") {
		return false
	}
	if n, err := strconv.Atoi(v); err == nil {
		return n > 0
	}
	var obj struct {
		Level int `json:"level"`
	}
	if json.Unmarshal([]byte(v), &obj) == nil {
		return obj.Level > 0
	}
	return true
}

func checkOptOutLocked(ctx context.Context, conn *sql.Conn, recipient string) (string, bool) {
	if EnvDisabled() {
		return "env_opt_out", true
	}
	if checkKillSwitchLocked(ctx, conn) {
		return "kill_switch_active", true
	}
	var enabled int
	if err := conn.QueryRowContext(ctx, `SELECT enabled FROM wakeup_prefs WHERE session_id = ?`, GlobalOptOutKey).Scan(&enabled); err == nil && enabled == 0 {
		return "global_opted_out", true
	}
	if err := conn.QueryRowContext(ctx, `SELECT enabled FROM wakeup_prefs WHERE session_id = ?`, recipient).Scan(&enabled); err == nil && enabled == 0 {
		return "recipient_opted_out", true
	}
	return "", false
}

func checkRateLimitsLocked(ctx context.Context, conn *sql.Conn, cfg Config, threadID, sender, recipient string, now time.Time) (string, bool, error) {
	// 1. Max wakes per coordination thread (matches bounded negotiation ceiling).
	var threadCount int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events WHERE thread_id = ? AND status IN (?, ?)`,
		threadID, StatusPending, StatusSending,
	).Scan(&threadCount); err != nil {
		return "", false, err
	}
	var threadSent int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events WHERE thread_id = ? AND status = ?`,
		threadID, StatusSent,
	).Scan(&threadSent); err != nil {
		return "", false, err
	}
	if threadCount+threadSent >= cfg.MaxPerThread {
		return "thread_wake_cap", true, nil
	}

	// 2. Per-recipient cooldown (prevents rapid re-waking the same session, including wakes rerouted from its subagents).
	recipCutoff := now.Add(-cfg.RecipientCooldown).UTC().Format(timeLayout)
	var recentRecip int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events
		 WHERE (recipient_session = ? OR recipient_session IN (SELECT session_id FROM sessions WHERE parent_conversation_id = ?))
		   AND status = ? AND dispatched_at > ?`,
		recipient, recipient, StatusSent, recipCutoff,
	).Scan(&recentRecip); err != nil {
		return "", false, err
	}
	if recentRecip > 0 {
		return "recipient_cooldown", true, nil
	}

	// 3. Per-pair ping-pong cooldown:
	// Allow an immediate R1 (A->B) -> R2 (B->A) reply on the same open thread, while rate-limiting
	// repeated wakes (>=2) in the same direction, >=2 prior wakes on the same thread within cooldown,
	// or cross-thread wakes between the same pair within cooldown.
	pairCutoff := now.Add(-cfg.PairCooldown).UTC().Format(timeLayout)
	var otherThreadPair int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events
		 WHERE status = ? AND dispatched_at > ? AND thread_id != ?
		   AND ((sender_session = ? AND recipient_session = ?) OR (sender_session = ? AND recipient_session = ?))`,
		StatusSent, pairCutoff, threadID, sender, recipient, recipient, sender,
	).Scan(&otherThreadPair); err != nil {
		return "", false, err
	}
	if otherThreadPair > 0 {
		return "pair_pingpong_cooldown", true, nil
	}
	var sameDirThread int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events
		 WHERE status = ? AND dispatched_at > ? AND thread_id = ?
		   AND sender_session = ? AND recipient_session = ?`,
		StatusSent, pairCutoff, threadID, sender, recipient,
	).Scan(&sameDirThread); err != nil {
		return "", false, err
	}
	if sameDirThread > 0 {
		return "pair_pingpong_cooldown", true, nil
	}
	var totalSameThread int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events
		 WHERE status = ? AND dispatched_at > ? AND thread_id = ?
		   AND ((sender_session = ? AND recipient_session = ?) OR (sender_session = ? AND recipient_session = ?))`,
		StatusSent, pairCutoff, threadID, sender, recipient, recipient, sender,
	).Scan(&totalSameThread); err != nil {
		return "", false, err
	}
	if totalSameThread >= 2 {
		return "pair_pingpong_cooldown", true, nil
	}

	// 4. Per-recipient rolling hourly budget (including wakes rerouted from its subagents).
	hourCutoff := now.Add(-time.Hour).UTC().Format(timeLayout)
	var recipHour int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events
		 WHERE (recipient_session = ? OR recipient_session IN (SELECT session_id FROM sessions WHERE parent_conversation_id = ?))
		   AND status = ? AND dispatched_at > ?`,
		recipient, recipient, StatusSent, hourCutoff,
	).Scan(&recipHour); err != nil {
		return "", false, err
	}
	if recipHour >= cfg.MaxPerHour {
		return "recipient_hourly_cap", true, nil
	}

	// 5. Global 15-minute circuit breaker.
	globalCutoff := now.Add(-15 * time.Minute).UTC().Format(timeLayout)
	var globalCount int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events
		 WHERE status = ? AND dispatched_at > ?`,
		StatusSent, globalCutoff,
	).Scan(&globalCount); err != nil {
		return "", false, err
	}
	if globalCount >= cfg.GlobalCap15m {
		return "global_rate_cap", true, nil
	}

	return "", false, nil
}

func checkGlobalRateCapLocked(ctx context.Context, conn *sql.Conn, cfg Config, excludeEventID string, now time.Time) (string, bool, error) {
	globalCutoff := now.Add(-15 * time.Minute).UTC().Format(timeLayout)
	var (
		globalCount int
		err         error
	)
	if excludeEventID != "" {
		err = conn.QueryRowContext(ctx,
			`SELECT COUNT(1) FROM wakeup_events
			 WHERE event_id != ?
			   AND ((status = ? AND dispatched_at > ?) OR status = ?)`,
			excludeEventID, StatusSent, globalCutoff, StatusSending,
		).Scan(&globalCount)
	} else {
		err = conn.QueryRowContext(ctx,
			`SELECT COUNT(1) FROM wakeup_events
			 WHERE (status = ? AND dispatched_at > ?) OR status = ?`,
			StatusSent, globalCutoff, StatusSending,
		).Scan(&globalCount)
	}
	if err != nil {
		return "", false, err
	}
	if globalCount >= cfg.GlobalCap15m {
		return "global_rate_cap", true, nil
	}
	return "", false, nil
}

// EnqueueForControlRoom records an operator-initiated Control Room wakeup event in wakeup_events.
// It enforces recipient ID validation, explicit opt-out/kill-switch guards, done-session exclusion,
// and the global 15m circuit breaker, while intentionally bypassing agent-to-agent cooldown caps
// so back-to-back operator approvals/resolutions are never dropped.
func EnqueueForControlRoom(ctx context.Context, st *store.Store, cfg Config, req ControlRoomRequest) (Event, error) {
	if st == nil {
		return Event{}, errors.New("wakeup: store is required")
	}
	cfg = cfg.normalized()
	eventKey := sanitizeSingleLine(req.EventKey, 128)
	if eventKey == "" {
		return Event{}, errors.New("wakeup: event_key is required")
	}
	msg := sanitizeMessage(req.Message, 600)
	if msg == "" {
		return Event{}, errors.New("wakeup: message is required")
	}
	action := sanitizeSingleLine(req.Action, 80)
	if action == "" {
		action = "control_room_update"
	}
	title := sanitizeSingleLine(req.Title, 80)
	if title == "" {
		title = sanitizeSingleLine("[Control Room] "+action, 80)
	}
	recipient := strings.TrimSpace(req.RecipientSession)
	repoRoot := strings.TrimSpace(req.RepoRoot)
	threadID := ControlRoomThreadPrefix + eventKey
	const round = 1

	now := cfg.Now().UTC()
	nowStr := now.Format(timeLayout)
	var out Event

	err := st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		existing, found, err := loadEventByKeyLocked(ctx, conn, threadID, round, recipient)
		if err != nil {
			return err
		}
		if found {
			out = existing
			return nil
		}

		status := StatusPending
		skipReason := ""

		if !ValidateSessionID(recipient) {
			status, skipReason = StatusSkipped, "invalid_recipient_id"
		}
		if status == StatusPending {
			if reason, optedOut := checkOptOutLocked(ctx, conn, recipient); optedOut {
				status, skipReason = StatusSkipped, reason
			}
		}
		if status == StatusPending {
			var sessStatus string
			if err := conn.QueryRowContext(ctx, `SELECT status FROM sessions WHERE session_id = ?`, recipient).Scan(&sessStatus); err == nil {
				if strings.TrimSpace(sessStatus) == model.StatusDone {
					status, skipReason = StatusSkipped, "recipient_done"
				}
			}
		}
		if status == StatusPending {
			reason, capped, err := checkGlobalRateCapLocked(ctx, conn, cfg, "", now)
			if err != nil {
				return err
			}
			if capped {
				status, skipReason = StatusSkipped, reason
			}
		}

		ev := Event{
			EventID:          newEventID(),
			ThreadID:         threadID,
			Round:            round,
			RepoRoot:         repoRoot,
			SenderSession:    ControlRoomSender,
			RecipientSession: recipient,
			Intent:           action,
			Title:            title,
			Message:          msg,
			Status:           status,
			SkipReason:       skipReason,
			CreatedAt:        nowStr,
			UpdatedAt:        nowStr,
		}
		if _, err := conn.ExecContext(ctx, `
			INSERT INTO wakeup_events (
				event_id, thread_id, round, repo_root, sender_session, recipient_session,
				intent, title, message, status, skip_reason, error_text, attempt_count,
				created_at, dispatched_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', 0, ?, '', ?)`,
			ev.EventID, ev.ThreadID, ev.Round, ev.RepoRoot, ev.SenderSession, ev.RecipientSession,
			ev.Intent, ev.Title, ev.Message, ev.Status, ev.SkipReason, ev.CreatedAt, ev.UpdatedAt,
		); err != nil {
			return fmt.Errorf("insert control-room wakeup event: %w", err)
		}
		out = ev
		return nil
	})
	return out, err
}

// EnqueueForCoordResult evaluates opt-out, loop, and cooldown guards atomically and records a wakeup_events row.
func EnqueueForCoordResult(ctx context.Context, st *store.Store, cfg Config, req EnqueueRequest) (Event, error) {
	if st == nil {
		return Event{}, errors.New("wakeup: store is required")
	}
	cfg = cfg.normalized()
	req.ThreadID = strings.TrimSpace(req.ThreadID)
	req.SenderSession = strings.TrimSpace(req.SenderSession)
	req.RecipientSession = strings.TrimSpace(req.RecipientSession)
	req.RepoRoot = strings.TrimSpace(req.RepoRoot)
	req.Intent = sanitizeSingleLine(req.Intent, 80)

	if req.ThreadID == "" || req.Round < 1 {
		return Event{}, errors.New("wakeup: thread_id and round >= 1 are required")
	}

	now := cfg.Now().UTC()
	nowStr := now.Format(timeLayout)
	var out Event

	err := st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		// Escalated or closed threads MUST NOT return a stale prior round's "sent" event.
		if req.Escalated || (req.ThreadStatus != "" && req.ThreadStatus != model.ThreadOpen) {
			out = Event{
				ThreadID:         req.ThreadID,
				Round:            req.Round,
				RepoRoot:         req.RepoRoot,
				SenderSession:    req.SenderSession,
				RecipientSession: req.RecipientSession,
				Intent:           req.Intent,
				Status:           StatusSkipped,
				SkipReason:       "thread_not_open",
				CreatedAt:        nowStr,
				UpdatedAt:        nowStr,
			}
			return nil
		}

		// Idempotency: if an event already exists for (thread_id, round, recipient_session), return it as-is.
		existing, found, err := loadEventByKeyLocked(ctx, conn, req.ThreadID, req.Round, req.RecipientSession)
		if err != nil {
			return err
		}
		if found {
			out = existing
			return nil
		}

		status := StatusPending
		skipReason := ""

		switch {
		case req.AutoWake != nil && !*req.AutoWake:
			status, skipReason = StatusSkipped, "caller_opt_out"
		case strings.EqualFold(req.SenderSession, ControlRoomSender) ||
			strings.EqualFold(req.RecipientSession, ControlRoomSender) ||
			strings.HasPrefix(strings.ToLower(req.ThreadID), ControlRoomThreadPrefix):
			status, skipReason = StatusSkipped, "reserved_control_room_identity"
		case !ValidateSessionID(req.RecipientSession):
			status, skipReason = StatusSkipped, "invalid_recipient_id"
		case req.SenderSession == req.RecipientSession:
			status, skipReason = StatusSkipped, "self_wake_blocked"
		}

		if status == StatusPending {
			if reason, optedOut := checkOptOutLocked(ctx, conn, req.RecipientSession); optedOut {
				status, skipReason = StatusSkipped, reason
			}
		}

		// Do not wake a session that already marked itself done.
		if status == StatusPending {
			var sessStatus string
			if err := conn.QueryRowContext(ctx, `SELECT status FROM sessions WHERE session_id = ?`, req.RecipientSession).Scan(&sessStatus); err == nil {
				if strings.TrimSpace(sessStatus) == model.StatusDone {
					status, skipReason = StatusSkipped, "recipient_done"
				}
			}
		}

		if status == StatusPending {
			reason, capped, err := checkRateLimitsLocked(ctx, conn, cfg, req.ThreadID, req.SenderSession, req.RecipientSession, now)
			if err != nil {
				return err
			}
			if capped {
				status, skipReason = StatusSkipped, reason
			}
		}

		ev := Event{
			EventID:          newEventID(),
			ThreadID:         req.ThreadID,
			Round:            req.Round,
			RepoRoot:         req.RepoRoot,
			SenderSession:    req.SenderSession,
			RecipientSession: req.RecipientSession,
			Intent:           req.Intent,
			Title:            formatWakeTitle(req.ThreadID, req.Round),
			Message:          formatWakeMessage(req),
			Status:           status,
			SkipReason:       skipReason,
			CreatedAt:        nowStr,
			UpdatedAt:        nowStr,
		}
		if _, err := conn.ExecContext(ctx, `
			INSERT INTO wakeup_events (
				event_id, thread_id, round, repo_root, sender_session, recipient_session,
				intent, title, message, status, skip_reason, error_text, attempt_count,
				created_at, dispatched_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', 0, ?, '', ?)`,
			ev.EventID, ev.ThreadID, ev.Round, ev.RepoRoot, ev.SenderSession, ev.RecipientSession,
			ev.Intent, ev.Title, ev.Message, ev.Status, ev.SkipReason, ev.CreatedAt, ev.UpdatedAt,
		); err != nil {
			return fmt.Errorf("insert wakeup event: %w", err)
		}
		out = ev
		return nil
	})
	return out, err
}

// DrainResult summarizes a single DrainPending pass.
type DrainResult struct {
	Processed int     `json:"processed"`
	Sent      int     `json:"sent"`
	Skipped   int     `json:"skipped"`
	Failed    int     `json:"failed"`
	Events    []Event `json:"events,omitempty"`
}

// DrainPending claims and dispatches pending wakeup events with full TOCTOU re-validation.
func DrainPending(ctx context.Context, st *store.Store, cfg Config, runner Runner) (DrainResult, error) {
	if st == nil {
		return DrainResult{}, errors.New("wakeup: store is required")
	}
	cfg = cfg.normalized()
	if runner == nil {
		runner = NewAgentAPIRunner(cfg.AgentAPIBin)
	}
	// Do not claim/burn pending events if the runner is not environment-ready (e.g. missing LS/CSRF env).
	if rc, ok := runner.(interface{ Ready() bool }); ok && !rc.Ready() {
		return DrainResult{}, nil
	}

	// Fast pure-read check: zero SQLite write locks when queue is idle.
	var pendingOrSending int
	if err := st.DB().QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events WHERE status IN (?, ?)`,
		StatusPending, StatusSending,
	).Scan(&pendingOrSending); err != nil {
		return DrainResult{}, fmt.Errorf("count pending wakeups: %w", err)
	}
	if pendingOrSending == 0 {
		return DrainResult{}, nil
	}

	// Recover stale 'sending' events (mark failed rather than infinite retry loop).
	staleCutoff := cfg.Now().Add(-cfg.StaleSendingAge).UTC().Format(timeLayout)
	_ = st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
			UPDATE wakeup_events
			SET status = ?, error_text = 'stale_sending_timeout', updated_at = ?
			WHERE status = ? AND updated_at <= ?`,
			StatusFailed, cfg.Now().UTC().Format(timeLayout), StatusSending, staleCutoff,
		)
		return err
	})

	var result DrainResult
	var retriedIDs []string
	for i := 0; i < 32; i++ {
		if ctx.Err() != nil {
			break
		}
		claimed, ok, err := claimNextPending(ctx, st, cfg, retriedIDs)
		if err != nil {
			return result, err
		}
		if !ok {
			break
		}
		result.Processed++
		if claimed.Status == StatusSkipped {
			result.Skipped++
			result.Events = append(result.Events, claimed)
			continue
		}

		// Re-check recipient session status right before inspection/dispatch to prevent ghost wakes to done sessions.
		if sess, sErr := st.GetSession(claimed.RecipientSession); sErr == nil && strings.TrimSpace(sess.Status) == model.StatusDone {
			ev, _ := finalizeEvent(ctx, st, cfg, claimed.EventID, StatusSkipped, "recipient_done", "")
			result.Skipped++
			result.Events = append(result.Events, ev)
			continue
		}

		// Optional pre-send inspection of target conversation:
		// - If subagent: immediately cache parent/root lineage in broker.db, skip if own subagent,
		//   otherwise reroute to root parent (respecting opt-out, done status, and cooldowns).
		// - If target is RUNNING: enqueue urgent session_injection instead of SendMessage.
		// - If LS explicitly reports not_found (e.g. finished headless agy -p session): skip cleanly,
		//   while allowing retries on transient LS 5xx/timeout blips where NotFound is false.
		inspectCtx, inspectCancel := context.WithTimeout(ctx, 2*time.Second)
		rstate := runner.InspectRecipient(inspectCtx, claimed.RecipientSession)
		inspectCancel()
		if rstate.NotFound && EnvReady() {
			ev, _ := finalizeEvent(ctx, st, cfg, claimed.EventID, StatusSkipped, "recipient_not_in_ls", "")
			result.Skipped++
			result.Events = append(result.Events, ev)
			continue
		}

		targetRecipient := claimed.RecipientSession
		targetMessage := claimed.Message
		targetState := rstate

		if targetState.Known && (targetState.IsSubagent || resolveSubagentRootID(targetRecipient, targetState) != "") {
			reroutedRecipient, reroutedMessage, reroutedState, skipReason, err := resolveAndValidateSubagentReroute(ctx, st, cfg, runner, claimed, targetState)
			if err != nil {
				errText := sanitizeSingleLine(redactSecrets(err.Error()), 240)
				rollbackCtx := ctx
				var rollbackCancel context.CancelFunc
				if rollbackCtx.Err() != nil {
					rollbackCtx, rollbackCancel = context.WithTimeout(context.Background(), 2*time.Second)
				}
				targetStatus := StatusPending
				if claimed.AttemptCount >= cfg.MaxAttempts {
					targetStatus = StatusFailed
				}
				ev, rolledBack, _ := rollbackSendingEvent(rollbackCtx, st, cfg, claimed.EventID, targetStatus, errText)
				if rollbackCancel != nil {
					rollbackCancel()
				}
				if rolledBack {
					if targetStatus == StatusPending {
						retriedIDs = append(retriedIDs, claimed.EventID)
					} else {
						result.Failed++
					}
					result.Events = append(result.Events, ev)
				}
				return result, err
			}
			if skipReason != "" {
				ev, _ := finalizeEvent(ctx, st, cfg, claimed.EventID, StatusSkipped, skipReason, "")
				result.Skipped++
				result.Events = append(result.Events, ev)
				continue
			}
			targetRecipient = reroutedRecipient
			targetMessage = reroutedMessage
			targetState = reroutedState
		}

		if targetState.Known && targetState.RunState == "RUN_STATE_RUNNING" {
			injErrText := ""
			if _, injErr := daemon.EnqueueInjection(ctx, st, targetRecipient, "wakeup", "urgent", targetMessage); injErr != nil {
				injErrText = sanitizeSingleLine(redactSecrets(injErr.Error()), 200)
			}
			ev, _ := finalizeEvent(ctx, st, cfg, claimed.EventID, StatusSkipped, "recipient_already_running", injErrText)
			result.Skipped++
			result.Events = append(result.Events, ev)
			continue
		}

		sendCtx, sendCancel := context.WithTimeout(ctx, cfg.SendTimeout)
		sendErr := runner.SendMessage(sendCtx, claimed.Title, targetRecipient, targetMessage)
		sendCancel()

		if sendErr != nil {
			errText := sanitizeSingleLine(redactSecrets(sendErr.Error()), 240)
			if claimed.AttemptCount < cfg.MaxAttempts {
				ev, _ := finalizeEvent(ctx, st, cfg, claimed.EventID, StatusPending, "", errText)
				retriedIDs = append(retriedIDs, claimed.EventID)
				result.Events = append(result.Events, ev)
				continue
			}
			ev, _ := finalizeEvent(ctx, st, cfg, claimed.EventID, StatusFailed, "", errText)
			result.Failed++
			result.Events = append(result.Events, ev)
			continue
		}
		ev, _ := finalizeEvent(ctx, st, cfg, claimed.EventID, StatusSent, "", "")
		result.Sent++
		result.Events = append(result.Events, ev)
	}
	return result, nil
}

func claimNextPending(ctx context.Context, st *store.Store, cfg Config, excludeIDs []string) (Event, bool, error) {
	now := cfg.Now().UTC()
	nowStr := now.Format(timeLayout)
	var (
		claimed Event
		found   bool
	)
	err := st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		query := `
			SELECT event_id, thread_id, round, repo_root, sender_session, recipient_session,
			       intent, title, message, status, skip_reason, error_text, attempt_count,
			       created_at, dispatched_at, updated_at
			FROM wakeup_events
			WHERE status = ?`
		args := []any{StatusPending}
		if len(excludeIDs) > 0 {
			placeholders := strings.TrimRight(strings.Repeat("?,", len(excludeIDs)), ",")
			query += ` AND event_id NOT IN (` + placeholders + `)`
			for _, id := range excludeIDs {
				args = append(args, id)
			}
		}
		query += ` ORDER BY created_at ASC, event_id ASC LIMIT 1`
		row := conn.QueryRowContext(ctx, query, args...)
		ev, err := scanEvent(row)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true

		// TOCTOU re-validation at dispatch time: thread still open (for coordination threads), opt-out, recipient status, cooldowns/caps.
		skipReason := ""
		if !isControlRoomEvent(ev.ThreadID, ev.SenderSession) {
			var thStatus, thExp string
			if err := conn.QueryRowContext(ctx, `SELECT status, lease_expires_at FROM coord_threads WHERE thread_id = ?`, ev.ThreadID).Scan(&thStatus, &thExp); err == nil {
				if thStatus != model.ThreadOpen || (thExp != "" && thExp <= nowStr) {
					skipReason = "thread_not_open"
				}
			}
		}
		if skipReason == "" {
			if reason, optedOut := checkOptOutLocked(ctx, conn, ev.RecipientSession); optedOut {
				skipReason = reason
			}
		}
		if skipReason == "" {
			var sessStatus string
			if err := conn.QueryRowContext(ctx, `SELECT status FROM sessions WHERE session_id = ?`, ev.RecipientSession).Scan(&sessStatus); err == nil && strings.TrimSpace(sessStatus) == model.StatusDone {
				skipReason = "recipient_done"
			}
		}
		if skipReason == "" {
			// Check cooldowns & caps excluding this event's own pending row.
			if reason, capped, err := checkRateLimitsAtDispatchLocked(ctx, conn, cfg, ev.EventID, ev.ThreadID, ev.SenderSession, ev.RecipientSession, now); err != nil {
				return err
			} else if capped {
				skipReason = reason
			}
		}

		if skipReason != "" {
			if _, err := conn.ExecContext(ctx, `
				UPDATE wakeup_events
				SET status = ?, skip_reason = ?, updated_at = ?
				WHERE event_id = ? AND status = ?`,
				StatusSkipped, skipReason, nowStr, ev.EventID, StatusPending,
			); err != nil {
				return err
			}
			ev.Status = StatusSkipped
			ev.SkipReason = skipReason
			ev.UpdatedAt = nowStr
			claimed = ev
			return nil
		}

		res, err := conn.ExecContext(ctx, `
			UPDATE wakeup_events
			SET status = ?, attempt_count = attempt_count + 1, updated_at = ?
			WHERE event_id = ? AND status = ?`,
			StatusSending, nowStr, ev.EventID, StatusPending,
		)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			found = false
			return nil
		}
		ev.Status = StatusSending
		ev.AttemptCount++
		ev.UpdatedAt = nowStr
		claimed = ev
		return nil
	})
	return claimed, found, err
}

func checkRateLimitsAtDispatchLocked(ctx context.Context, conn *sql.Conn, cfg Config, selfEventID, threadID, sender, recipient string, now time.Time) (string, bool, error) {
	if isControlRoomEvent(threadID, sender) {
		return checkGlobalRateCapLocked(ctx, conn, cfg, selfEventID, now)
	}

	var threadActive int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events WHERE thread_id = ? AND event_id != ? AND status IN (?, ?)`,
		threadID, selfEventID, StatusSending, StatusSent,
	).Scan(&threadActive); err != nil {
		return "", false, err
	}
	if threadActive >= cfg.MaxPerThread {
		return "thread_wake_cap", true, nil
	}

	recipCutoff := now.Add(-cfg.RecipientCooldown).UTC().Format(timeLayout)
	var recentRecip int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events
		 WHERE event_id != ?
		   AND (
		     recipient_session = ?
		     OR recipient_session IN (SELECT session_id FROM sessions WHERE parent_conversation_id = ?)
		   )
		   AND ((status = ? AND dispatched_at > ?) OR status = ?)`,
		selfEventID, recipient, recipient, StatusSent, recipCutoff, StatusSending,
	).Scan(&recentRecip); err != nil {
		return "", false, err
	}
	if recentRecip > 0 {
		return "recipient_cooldown", true, nil
	}

	pairCutoff := now.Add(-cfg.PairCooldown).UTC().Format(timeLayout)
	var otherThreadPair int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events
		 WHERE event_id != ? AND thread_id != ?
		   AND ((status = ? AND dispatched_at > ?) OR status = ?)
		   AND ((sender_session = ? AND recipient_session = ?) OR (sender_session = ? AND recipient_session = ?))`,
		selfEventID, threadID, StatusSent, pairCutoff, StatusSending, sender, recipient, recipient, sender,
	).Scan(&otherThreadPair); err != nil {
		return "", false, err
	}
	if otherThreadPair > 0 {
		return "pair_pingpong_cooldown", true, nil
	}
	var sameDirThread int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events
		 WHERE event_id != ? AND thread_id = ?
		   AND ((status = ? AND dispatched_at > ?) OR status = ?)
		   AND sender_session = ? AND recipient_session = ?`,
		selfEventID, threadID, StatusSent, pairCutoff, StatusSending, sender, recipient,
	).Scan(&sameDirThread); err != nil {
		return "", false, err
	}
	if sameDirThread > 0 {
		return "pair_pingpong_cooldown", true, nil
	}
	var totalSameThread int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events
		 WHERE event_id != ? AND thread_id = ?
		   AND ((status = ? AND dispatched_at > ?) OR status = ?)
		   AND ((sender_session = ? AND recipient_session = ?) OR (sender_session = ? AND recipient_session = ?))`,
		selfEventID, threadID, StatusSent, pairCutoff, StatusSending, sender, recipient, recipient, sender,
	).Scan(&totalSameThread); err != nil {
		return "", false, err
	}
	if totalSameThread >= 2 {
		return "pair_pingpong_cooldown", true, nil
	}

	hourCutoff := now.Add(-time.Hour).UTC().Format(timeLayout)
	var recipHour int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events
		 WHERE event_id != ?
		   AND (
		     recipient_session = ?
		     OR recipient_session IN (SELECT session_id FROM sessions WHERE parent_conversation_id = ?)
		   )
		   AND ((status = ? AND dispatched_at > ?) OR status = ?)`,
		selfEventID, recipient, recipient, StatusSent, hourCutoff, StatusSending,
	).Scan(&recipHour); err != nil {
		return "", false, err
	}
	if recipHour >= cfg.MaxPerHour {
		return "recipient_hourly_cap", true, nil
	}

	globalCutoff := now.Add(-15 * time.Minute).UTC().Format(timeLayout)
	var globalCount int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM wakeup_events
		 WHERE event_id != ?
		   AND ((status = ? AND dispatched_at > ?) OR status = ?)`,
		selfEventID, StatusSent, globalCutoff, StatusSending,
	).Scan(&globalCount); err != nil {
		return "", false, err
	}
	if globalCount >= cfg.GlobalCap15m {
		return "global_rate_cap", true, nil
	}
	return "", false, nil
}

func rollbackSendingEvent(ctx context.Context, st *store.Store, cfg Config, eventID, status, errText string) (Event, bool, error) {
	nowStr := cfg.Now().UTC().Format(timeLayout)
	var (
		out        Event
		rolledBack bool
	)
	err := st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		res, err := conn.ExecContext(ctx, `
			UPDATE wakeup_events
			SET status = ?, skip_reason = '', error_text = ?, updated_at = ?
			WHERE event_id = ? AND status = ?`,
			status, errText, nowStr, eventID, StatusSending,
		)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return nil
		}
		rolledBack = true
		row := conn.QueryRowContext(ctx, `
			SELECT event_id, thread_id, round, repo_root, sender_session, recipient_session,
			       intent, title, message, status, skip_reason, error_text, attempt_count,
			       created_at, dispatched_at, updated_at
			FROM wakeup_events WHERE event_id = ?`, eventID)
		var scanErr error
		out, scanErr = scanEvent(row)
		return scanErr
	})
	return out, rolledBack, err
}

func finalizeEvent(ctx context.Context, st *store.Store, cfg Config, eventID, status, skipReason, errText string) (Event, error) {
	nowStr := cfg.Now().UTC().Format(timeLayout)
	dispatchedAt := ""
	if status == StatusSent {
		dispatchedAt = nowStr
	}
	var out Event
	err := st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		if _, err := conn.ExecContext(ctx, `
			UPDATE wakeup_events
			SET status = ?, skip_reason = ?, error_text = ?, dispatched_at = CASE WHEN ? != '' THEN ? ELSE dispatched_at END, updated_at = ?
			WHERE event_id = ?`,
			status, skipReason, errText, dispatchedAt, dispatchedAt, nowStr, eventID,
		); err != nil {
			return err
		}
		row := conn.QueryRowContext(ctx, `
			SELECT event_id, thread_id, round, repo_root, sender_session, recipient_session,
			       intent, title, message, status, skip_reason, error_text, attempt_count,
			       created_at, dispatched_at, updated_at
			FROM wakeup_events WHERE event_id = ?`, eventID)
		var scanErr error
		out, scanErr = scanEvent(row)
		return scanErr
	})
	return out, err
}

// SetOptOut persists a global ("*") or per-session auto-wake preference.
func SetOptOut(ctx context.Context, st *store.Store, sessionID string, enabled bool, reason string) (Pref, error) {
	if st == nil {
		return Pref{}, errors.New("wakeup: store is required")
	}
	sid := strings.TrimSpace(sessionID)
	if sid != GlobalOptOutKey && !ValidateSessionID(sid) {
		return Pref{}, fmt.Errorf("wakeup: invalid session_id %q", sessionID)
	}
	enInt := 0
	if enabled {
		enInt = 1
	}
	nowStr := time.Now().UTC().Format(timeLayout)
	cleanReason := sanitizeSingleLine(reason, 200)
	err := st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
			INSERT INTO wakeup_prefs (session_id, enabled, reason, updated_at)
			VALUES (?, ?, ?, ?)
			ON CONFLICT(session_id) DO UPDATE SET
				enabled = excluded.enabled,
				reason = excluded.reason,
				updated_at = excluded.updated_at`,
			sid, enInt, cleanReason, nowStr,
		)
		return err
	})
	if err != nil {
		return Pref{}, err
	}
	return Pref{SessionID: sid, Enabled: enabled, Reason: cleanReason, UpdatedAt: nowStr}, nil
}

// ListPrefs returns all configured wakeup opt-out/opt-in preferences.
func ListPrefs(ctx context.Context, st *store.Store) ([]Pref, error) {
	if st == nil {
		return nil, errors.New("wakeup: store is required")
	}
	rows, err := st.DB().QueryContext(ctx, `SELECT session_id, enabled, reason, updated_at FROM wakeup_prefs ORDER BY session_id ASC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Pref
	for rows.Next() {
		var (
			p  Pref
			en int
		)
		if err := rows.Scan(&p.SessionID, &en, &p.Reason, &p.UpdatedAt); err != nil {
			return nil, err
		}
		p.Enabled = en != 0
		out = append(out, p)
	}
	if out == nil {
		out = []Pref{}
	}
	return out, rows.Err()
}

// ListRecentEvents returns recent wakeup_events ordered newest first (pure read).
func ListRecentEvents(ctx context.Context, st *store.Store, limit int) ([]Event, error) {
	if st == nil {
		return nil, errors.New("wakeup: store is required")
	}
	if limit <= 0 || limit > 200 {
		limit = 30
	}
	rows, err := st.DB().QueryContext(ctx, `
		SELECT event_id, thread_id, round, repo_root, sender_session, recipient_session,
		       intent, title, message, status, skip_reason, error_text, attempt_count,
		       created_at, dispatched_at, updated_at
		FROM wakeup_events
		ORDER BY created_at DESC, event_id DESC
		LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Event
	for rows.Next() {
		ev, err := scanEvent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	if out == nil {
		out = []Event{}
	}
	return out, rows.Err()
}

// GetEvent returns a single wakeup event by ID.
func GetEvent(ctx context.Context, st *store.Store, eventID string) (Event, error) {
	if st == nil {
		return Event{}, errors.New("wakeup: store is required")
	}
	row := st.DB().QueryRowContext(ctx, `
		SELECT event_id, thread_id, round, repo_root, sender_session, recipient_session,
		       intent, title, message, status, skip_reason, error_text, attempt_count,
		       created_at, dispatched_at, updated_at
		FROM wakeup_events WHERE event_id = ?`, strings.TrimSpace(eventID))
	return scanEvent(row)
}

func loadEventByKeyLocked(ctx context.Context, conn *sql.Conn, threadID string, round int, recipient string) (Event, bool, error) {
	row := conn.QueryRowContext(ctx, `
		SELECT event_id, thread_id, round, repo_root, sender_session, recipient_session,
		       intent, title, message, status, skip_reason, error_text, attempt_count,
		       created_at, dispatched_at, updated_at
		FROM wakeup_events
		WHERE thread_id = ? AND round = ? AND recipient_session = ?`,
		threadID, round, recipient,
	)
	ev, err := scanEvent(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Event{}, false, nil
	}
	if err != nil {
		return Event{}, false, err
	}
	return ev, true, nil
}

func scanEvent(row interface{ Scan(...any) error }) (Event, error) {
	var ev Event
	err := row.Scan(
		&ev.EventID,
		&ev.ThreadID,
		&ev.Round,
		&ev.RepoRoot,
		&ev.SenderSession,
		&ev.RecipientSession,
		&ev.Intent,
		&ev.Title,
		&ev.Message,
		&ev.Status,
		&ev.SkipReason,
		&ev.ErrorText,
		&ev.AttemptCount,
		&ev.CreatedAt,
		&ev.DispatchedAt,
		&ev.UpdatedAt,
	)
	return ev, err
}

func resolveAndValidateSubagentReroute(
	ctx context.Context,
	st *store.Store,
	cfg Config,
	runner Runner,
	claimed Event,
	initialState RecipientState,
) (targetID string, targetMessage string, targetState RecipientState, skipReason string, err error) {
	curID := claimed.RecipientSession
	curState := initialState
	visited := map[string]bool{curID: true}

	for hop := 0; hop < maxRerouteHops; hop++ {
		nextRoot := resolveSubagentRootID(curID, curState)
		if nextRoot == "" || visited[nextRoot] || !ValidateSessionID(nextRoot) {
			return "", "", RecipientState{}, "recipient_is_subagent", nil
		}
		// Immediately cache lineage for both current hop and original subagent so hooks recognize it right away.
		_ = st.SetSessionParent(curID, nextRoot)
		if curID != claimed.RecipientSession {
			_ = st.SetSessionParent(claimed.RecipientSession, nextRoot)
		}
		if nextRoot == claimed.SenderSession {
			return "", "", RecipientState{}, "recipient_is_own_subagent", nil
		}
		visited[nextRoot] = true

		inspectCtx, inspectCancel := context.WithTimeout(ctx, 2*time.Second)
		nextState := runner.InspectRecipient(inspectCtx, nextRoot)
		inspectCancel()

		if nextState.NotFound && EnvReady() {
			return "", "", RecipientState{}, "recipient_not_in_ls", nil
		}
		if nextState.Known && (nextState.IsSubagent || resolveSubagentRootID(nextRoot, nextState) != "") {
			curID = nextRoot
			curState = nextState
			continue
		}

		// Final root target resolved: enforce opt-out, done-status, duplicate, and cooldown/budget guards on root,
		// and atomically persist recipient_session = nextRoot before send so all concurrent and subsequent
		// cooldown/hourly-cap/pingpong/already-notified checks match nextRoot even without a sessions row.
		reroutedMsg := formatReroutedMessage(claimed.RecipientSession, claimed.Message)
		reason, checkErr := checkAndPersistRerouteTarget(ctx, st, cfg, claimed, nextRoot, reroutedMsg)
		if checkErr != nil {
			return "", "", RecipientState{}, "", checkErr
		}
		if reason != "" {
			return "", "", RecipientState{}, reason, nil
		}
		return nextRoot, reroutedMsg, nextState, "", nil
	}

	return "", "", RecipientState{}, "recipient_is_subagent", nil
}

func checkAndPersistRerouteTarget(ctx context.Context, st *store.Store, cfg Config, claimed Event, rootID, reroutedMsg string) (string, error) {
	now := cfg.Now().UTC()
	nowStr := now.Format(timeLayout)
	var skipReason string
	err := st.WithImmediateTx(ctx, func(conn *sql.Conn) error {
		if reason, optedOut := checkOptOutLocked(ctx, conn, rootID); optedOut {
			skipReason = reason
			return nil
		}
		var sessStatus string
		if err := conn.QueryRowContext(ctx, `SELECT status FROM sessions WHERE session_id = ?`, rootID).Scan(&sessStatus); err == nil && strings.TrimSpace(sessStatus) == model.StatusDone {
			skipReason = "recipient_done"
			return nil
		}
		var alreadyNotified int
		if err := conn.QueryRowContext(ctx,
			`SELECT COUNT(1) FROM wakeup_events
			 WHERE thread_id = ? AND round = ? AND recipient_session = ? AND event_id != ?`,
			claimed.ThreadID, claimed.Round, rootID, claimed.EventID,
		).Scan(&alreadyNotified); err != nil {
			return err
		}
		if alreadyNotified > 0 {
			skipReason = "root_already_notified"
			return nil
		}
		if reason, capped, err := checkRateLimitsAtDispatchLocked(ctx, conn, cfg, claimed.EventID, claimed.ThreadID, claimed.SenderSession, rootID, now); err != nil {
			return err
		} else if capped {
			skipReason = reason
			return nil
		}
		res, err := conn.ExecContext(ctx, `
			UPDATE wakeup_events
			SET recipient_session = ?, message = ?, updated_at = ?
			WHERE event_id = ? AND status = ?`,
			rootID, reroutedMsg, nowStr, claimed.EventID, StatusSending,
		)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return fmt.Errorf("wakeup: event %s no longer in sending state during reroute", claimed.EventID)
		}
		return nil
	})
	return skipReason, err
}

// RunWorker polls wakeup_events cleanly at interval until ctx is cancelled (intended for Antigravity Sidecar).
// It also runs a throttled periodic SyncSubagentParents sweep (using in-memory LS env credentials and a
// negative cache for confirmed top-level sessions) so newly spawned subagents have parent_conversation_id
// cached in broker.db within seconds.
func RunWorker(ctx context.Context, st *store.Store, cfg Config, runner Runner, interval time.Duration) error {
	cfg = cfg.normalized()
	if interval <= 0 {
		interval = time.Second
	}
	if runner == nil {
		runner = NewAgentAPIRunner(cfg.AgentAPIBin)
	}
	parentSyncer := reconcile.NewSubagentParentSyncer(cfg.ParentNegativeCacheTTL, cfg.Now)
	runParentSync := func() {
		if st == nil || ctx.Err() != nil {
			return
		}
		lsAddr := strings.TrimSpace(os.Getenv("ANTIGRAVITY_LS_ADDRESS"))
		csrf := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CSRF_TOKEN"))
		if lsAddr == "" || csrf == "" {
			return
		}
		parentSyncer.Sync(ctx, st, lsAddr, csrf, cfg.ParentSyncMaxSessions)
	}

	// Initial parent sync & drain on startup.
	runParentSync()
	_, _ = DrainPending(ctx, st, cfg, runner)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	syncTicker := time.NewTicker(cfg.ParentSyncInterval)
	defer syncTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-syncTicker.C:
			runParentSync()
		case <-ticker.C:
			_, _ = DrainPending(ctx, st, cfg, runner)
		}
	}
}
