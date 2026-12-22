package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	defaultLimit = 20
	maxBodyBytes = 2 * 1024 * 1024
)

// DefaultWorkerBin resolves the optional local ACP worker binary from PATH or ~/.local/bin.
func DefaultWorkerBin() string {
	if p, err := exec.LookPath("opencode-acp-mcp"); err == nil && p != "" {
		return p
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return filepath.Join(home, ".local", "bin", "opencode-acp-mcp")
	}
	return "opencode-acp-mcp"
}

var defaultTargets = []string{"local-agy", "coord-broker", "audit", "code"}

// Config configures the Master Pull handoff bridge.
type Config struct {
	MasterURL  string
	AuthToken  string
	LSAddress  string
	CSRFToken  string
	ErgoBin    string
	Targets    []string
	HTTPClient *http.Client
	// ClaimFn is an optional local atomic claim hook invoked before executing a job.
	// Returning (false, nil) skips the job cleanly without error.
	ClaimFn func(ctx context.Context, jobID string) (bool, error)
}

// Bridge pulls pending ACP handoffs from Master and dispatches them locally.
type Bridge struct {
	store   *store.Store
	cfg     Config
	targets map[string]struct{}
	client  *http.Client
}

type handoffEnvelope struct {
	Handoffs []model.HandoffJob `json:"handoffs"`
	Items    []model.HandoffJob `json:"items"`
}

type handoffPayload struct {
	Mode     string   `json:"mode"`
	Prompt   string   `json:"prompt"`
	RepoRoot string   `json:"repo_root,omitempty"`
	Files    []string `json:"files,omitempty"`
	Title    string   `json:"title,omitempty"`
}

type agPromptBlock struct {
	Text string `json:"text"`
}

type createConversationRequest struct {
	Prompt []agPromptBlock `json:"prompt"`
	Title  string          `json:"title,omitempty"`
}

type createConversationResponse struct {
	ConversationID string `json:"conversationId"`
	ID             string `json:"id"`
	Conversation   struct {
		ID string `json:"id"`
	} `json:"conversation"`
}

type patchHandoffRequest struct {
	Status         string          `json:"status"`
	Result         json.RawMessage `json:"result,omitempty"`
	LocalSessionID string          `json:"local_session_id,omitempty"`
}

type errorResultPayload struct {
	Error string `json:"error"`
}

type dispatchResultPayload struct {
	Mode           string `json:"mode"`
	LocalSessionID string `json:"local_session_id,omitempty"`
	LSStatus       int    `json:"ls_status,omitempty"`
}

// New creates a Bridge bound to st and cfg.
func New(st *store.Store, cfg Config) *Bridge {
	if strings.TrimSpace(cfg.ErgoBin) == "" {
		cfg.ErgoBin = DefaultWorkerBin()
	}
	targets := cfg.Targets
	if len(targets) == 0 {
		targets = defaultTargets
	}
	targetSet := make(map[string]struct{}, len(targets))
	for _, t := range targets {
		k := strings.ToLower(strings.TrimSpace(t))
		if k != "" {
			targetSet[k] = struct{}{}
		}
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	return &Bridge{
		store:   st,
		cfg:     cfg,
		targets: targetSet,
		client:  client,
	}
}

// PollOnce pulls up to 20 handoffs from Master, executes unseen matching pending jobs,
// persists results in the local store, and reports status back via PATCH.
func (b *Bridge) PollOnce(ctx context.Context) (int, error) {
	masterURL := strings.TrimRight(strings.TrimSpace(b.cfg.MasterURL), "/")
	if masterURL == "" {
		return 0, errors.New("bridge: MasterURL is required")
	}

	jobs, err := b.fetchHandoffs(ctx, masterURL)
	if err != nil {
		return 0, err
	}

	processed := 0
	var reportErrs []error
	for _, job := range jobs {
		if ctx.Err() != nil {
			return processed, ctx.Err()
		}
		if strings.ToLower(strings.TrimSpace(job.Status)) != "pending" {
			continue
		}
		if !b.matchesTarget(job.Target) {
			continue
		}
		if b.store != nil {
			if _, err := b.store.GetHandoffJob(job.ID); err == nil {
				continue
			}
		}

		reportFailed, err := b.processJob(ctx, masterURL, job)
		if err != nil {
			if reportFailed {
				reportErrs = append(reportErrs, fmt.Errorf("handoff %s: %s", job.ID, b.redact(err.Error())))
			} else {
				// Record redacted failure locally and try next job cleanly.
				failRes, _ := json.Marshal(errorResultPayload{Error: b.redact(err.Error())})
				job.Status = "failed"
				job.Result = failRes
				job.UpdatedAt = time.Now().UTC()
				if b.store != nil {
					_ = b.store.UpsertHandoffJob(job)
				}
				_ = b.patchHandoff(ctx, masterURL, job.ID, patchHandoffRequest{
					Status: "failed",
					Result: failRes,
				})
			}
		}
		processed++
	}
	return processed, errors.Join(reportErrs...)
}

func (b *Bridge) fetchHandoffs(ctx context.Context, masterURL string) ([]model.HandoffJob, error) {
	endpoint := fmt.Sprintf("%s/v1/acp/handoffs?limit=%d", masterURL, defaultLimit)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build handoff fetch request: %s", b.redact(err.Error()))
	}
	if tok := strings.TrimSpace(b.cfg.AuthToken); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := b.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch handoffs failed: %s", b.redact(err.Error()))
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return nil, fmt.Errorf("read handoffs response: %s", b.redact(err.Error()))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("fetch handoffs HTTP %d: %s", resp.StatusCode, b.redact(strings.TrimSpace(string(body))))
	}

	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil, nil
	}
	if trimmed[0] == '[' {
		var list []model.HandoffJob
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return nil, fmt.Errorf("decode handoff array: %w", err)
		}
		return list, nil
	}

	var env handoffEnvelope
	if err := json.Unmarshal(trimmed, &env); err != nil {
		return nil, fmt.Errorf("decode handoff envelope: %w", err)
	}
	if len(env.Handoffs) > 0 {
		return env.Handoffs, nil
	}
	return env.Items, nil
}

func (b *Bridge) processJob(ctx context.Context, masterURL string, job model.HandoffJob) (bool, error) {
	var payload handoffPayload
	if err := json.Unmarshal(job.Payload, &payload); err != nil {
		return false, fmt.Errorf("decode handoff payload %s: %w", job.ID, err)
	}

	if err := validatePayloadPaths(payload); err != nil {
		return false, fmt.Errorf("handoff %s rejected: %w", job.ID, err)
	}
	if b.cfg.ClaimFn != nil {
		ok, claimErr := b.cfg.ClaimFn(ctx, job.ID)
		if claimErr != nil {
			return true, fmt.Errorf("handoff %s local claim: %s", job.ID, b.redact(claimErr.Error()))
		}
		if !ok {
			return false, nil
		}
	}

	job.Status = "running"
	job.UpdatedAt = time.Now().UTC()
	if b.store != nil {
		if err := b.store.UpsertHandoffJob(job); err != nil {
			return false, fmt.Errorf("record running handoff %s: %w", job.ID, err)
		}
	}

	var (
		resJSON        json.RawMessage
		localSessionID string
		err            error
	)

	switch strings.ToLower(strings.TrimSpace(payload.Mode)) {
	case "audit_only":
		resJSON, err = b.runAuditOnly(ctx, payload)
	case "patch_and_mr":
		localSessionID, resJSON, err = b.runPatchAndMR(ctx, job, payload)
	default:
		err = fmt.Errorf("unsupported handoff mode %q", payload.Mode)
	}
	if err != nil {
		return false, err
	}

	redactedRes := json.RawMessage(b.redact(string(resJSON)))
	patchErr := b.patchHandoff(ctx, masterURL, job.ID, patchHandoffRequest{
		Status:         "completed",
		Result:         redactedRes,
		LocalSessionID: localSessionID,
	})
	job.Result = redactedRes
	job.LocalSessionID = localSessionID
	job.UpdatedAt = time.Now().UTC()
	if patchErr != nil {
		job.Status = "report_failed"
		if b.store != nil {
			_ = b.store.UpsertHandoffJob(job)
		}
		return true, patchErr
	}

	job.Status = "completed"
	if b.store != nil {
		if err := b.store.UpsertHandoffJob(job); err != nil {
			return false, fmt.Errorf("persist completed handoff %s: %w", job.ID, err)
		}
	}
	return false, nil
}

func (b *Bridge) runAuditOnly(ctx context.Context, payload handoffPayload) (json.RawMessage, error) {
	if strings.TrimSpace(payload.Prompt) == "" {
		return nil, errors.New("audit_only handoff requires non-empty prompt")
	}
	args := []string{"--fast", "--json", "--prompt", payload.Prompt}
	if strings.TrimSpace(payload.RepoRoot) != "" {
		args = append(args, "--cwd", payload.RepoRoot)
	}
	for _, f := range payload.Files {
		if sf := strings.TrimSpace(f); sf != "" {
			args = append(args, "--file", sf)
		}
	}

	cmd := exec.CommandContext(ctx, b.cfg.ErgoBin, args...)
	cmd.Env = scrubbedEnv(os.Environ())
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		errText := strings.TrimSpace(stderr.String())
		if errText == "" {
			errText = err.Error()
		}
		return nil, fmt.Errorf("ergo audit failed: %s", b.redact(errText))
	}

	out := bytes.TrimSpace(stdout.Bytes())
	if len(out) == 0 {
		return json.RawMessage(`{"status":"ok"}`), nil
	}
	if json.Valid(out) {
		return json.RawMessage(b.redact(string(out))), nil
	}
	wrapped, err := json.Marshal(struct {
		Output string `json:"output"`
	}{Output: b.redact(string(out))})
	if err != nil {
		return nil, err
	}
	return json.RawMessage(wrapped), nil
}

func (b *Bridge) runPatchAndMR(ctx context.Context, job model.HandoffJob, payload handoffPayload) (string, json.RawMessage, error) {
	lsAddr := strings.TrimRight(strings.TrimSpace(b.cfg.LSAddress), "/")
	if lsAddr == "" {
		return "", nil, errors.New("bridge: LSAddress is required for patch_and_mr handoffs")
	}
	if !strings.HasPrefix(lsAddr, "http://") && !strings.HasPrefix(lsAddr, "https://") {
		lsAddr = "http://" + lsAddr
	}
	endpoint := lsAddr + "/product.v1.ConversationService/CreateConversation"

	structuredPrompt := buildPatchAndMRPrompt(job, payload)
	title := strings.TrimSpace(payload.Title)
	if title == "" {
		title = fmt.Sprintf("Handoff %s", job.ID)
	}
	reqBytes, err := json.Marshal(createConversationRequest{
		Prompt: []agPromptBlock{{Text: structuredPrompt}},
		Title:  title,
	})
	if err != nil {
		return "", nil, fmt.Errorf("marshal create conversation request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(reqBytes))
	if err != nil {
		return "", nil, fmt.Errorf("build create conversation request: %s", b.redact(err.Error()))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connect-Protocol-Version", "1")
	if csrf := strings.TrimSpace(b.cfg.CSRFToken); csrf != "" {
		req.Header.Set("x-antigravity-csrf-token", csrf)
	}

	resp, err := b.client.Do(req)
	if err != nil {
		return "", nil, fmt.Errorf("create conversation failed: %s", b.redact(err.Error()))
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return "", nil, fmt.Errorf("read create conversation response: %s", b.redact(err.Error()))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", nil, fmt.Errorf("create conversation HTTP %d: %s", resp.StatusCode, b.redact(strings.TrimSpace(string(body))))
	}

	var parsed createConversationResponse
	_ = json.Unmarshal(body, &parsed)
	localID := strings.TrimSpace(parsed.ConversationID)
	if localID == "" {
		localID = strings.TrimSpace(parsed.Conversation.ID)
	}
	if localID == "" {
		localID = strings.TrimSpace(parsed.ID)
	}

	resJSON, err := json.Marshal(dispatchResultPayload{
		Mode:           "patch_and_mr",
		LocalSessionID: localID,
		LSStatus:       resp.StatusCode,
	})
	if err != nil {
		return localID, nil, err
	}
	return localID, json.RawMessage(resJSON), nil
}

func (b *Bridge) patchHandoff(ctx context.Context, masterURL, id string, body patchHandoffRequest) error {
	endpoint := fmt.Sprintf("%s/v1/acp/handoffs/%s", masterURL, url.PathEscape(id))
	data, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal patch handoff: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, endpoint, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("build patch handoff request: %s", b.redact(err.Error()))
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := strings.TrimSpace(b.cfg.AuthToken); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := b.client.Do(req)
	if err != nil {
		return fmt.Errorf("patch handoff failed: %s", b.redact(err.Error()))
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("patch handoff HTTP %d", resp.StatusCode)
	}
	return nil
}

func (b *Bridge) matchesTarget(target string) bool {
	t := strings.ToLower(strings.TrimSpace(target))
	if t == "" {
		return false
	}
	_, ok := b.targets[t]
	return ok
}

func (b *Bridge) redact(s string) string {
	out := s
	if tok := strings.TrimSpace(b.cfg.AuthToken); tok != "" {
		out = strings.ReplaceAll(out, tok, "[REDACTED:AUTH_TOKEN]")
	}
	if csrf := strings.TrimSpace(b.cfg.CSRFToken); csrf != "" {
		out = strings.ReplaceAll(out, csrf, "[REDACTED:CSRF_TOKEN]")
	}
	return string(crypto.RedactSecrets([]byte(out)))
}

var allowedEnvKeys = map[string]struct{}{
	"PATH":            {},
	"HOME":            {},
	"USER":            {},
	"LOGNAME":         {},
	"SHELL":           {},
	"TERM":            {},
	"LANG":            {},
	"LC_ALL":          {},
	"LC_CTYPE":        {},
	"TZ":              {},
	"TMPDIR":          {},
	"XDG_CONFIG_HOME": {},
	"XDG_CACHE_HOME":  {},
	"XDG_DATA_HOME":   {},
	"GOPATH":          {},
	"GOMODCACHE":      {},
	"GOCACHE":         {},
}

func scrubbedEnv(base []string) []string {
	out := make([]string, 0, len(allowedEnvKeys))
	for _, entry := range base {
		k, _, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if _, allow := allowedEnvKeys[k]; allow {
			out = append(out, entry)
		}
	}
	return out
}

func validatePayloadPaths(payload handoffPayload) error {
	if root := strings.TrimSpace(payload.RepoRoot); root != "" {
		if !filepath.IsAbs(root) {
			return fmt.Errorf("repo_root must be absolute: %q", root)
		}
		if fi, err := os.Stat(root); err != nil || !fi.IsDir() {
			return fmt.Errorf("repo_root does not exist or is not a directory: %q", root)
		}
	}
	for _, f := range payload.Files {
		cleaned := filepath.ToSlash(filepath.Clean(strings.TrimSpace(f)))
		if cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../") {
			return fmt.Errorf("path traversal rejected in files: %q", f)
		}
	}
	return nil
}

func buildPatchAndMRPrompt(job model.HandoffJob, payload handoffPayload) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "[coord-broker handoff id=%s target=%s mode=patch_and_mr]\n", job.ID, job.Target)
	if strings.TrimSpace(payload.RepoRoot) != "" {
		fmt.Fprintf(&sb, "Repository: %s\n", payload.RepoRoot)
	}
	if len(payload.Files) > 0 {
		fmt.Fprintf(&sb, "Relevant files: %s\n", strings.Join(payload.Files, ", "))
	}
	sb.WriteString("\nMandatory coordination & safety policy:\n")
	sb.WriteString("1. First call `coord_register_session` with your session_id, worktree_path, and claimed_paths before editing any file.\n")
	sb.WriteString("2. Coordinate via `coord_coordinate_session` if sibling sessions touch overlapping paths or resources.\n")
	sb.WriteString("3. Do NOT auto-merge any MR and do NOT auto-deploy to staging or production without explicit human approval.\n")
	sb.WriteString("\nTask:\n")
	sb.WriteString(strings.TrimSpace(payload.Prompt))
	return sb.String()
}
