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
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	defaultLimit             = 20
	maxBodyBytes             = 2 * 1024 * 1024
	defaultHeartbeatInterval = 30 * time.Second
	agyPrintTimeout          = "10m"
	agyPatchPrintTimeout     = "25m"
	maxAgyOutputBytes        = 256 * 1024
	maxSummaryRunes          = 4000

	// Fork-Bomb Hard Caps.
	maxConcurrentLegions    = 3
	maxWorktrees            = 2
	minDispatchInterval     = 30 * time.Second
	maxSpawnDepth           = 1
	maxAutoSummonsPerTicket = 1

	taintTrustedMaster     = "trusted_master"
	taintCustomerUser      = "customer_user"
	taintUntrustedExternal = "untrusted_external"
)

var errHandoffRevoked = errors.New("handoff lease revoked (HTTP 409)")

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
	"BUN_INSTALL":     {},
	"NODE_PATH":       {},
}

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

// DefaultAgyBin resolves the optional headless agy CLI binary from COORD_AGY_BIN
// or ~/.local/bin/agy if it exists and is executable.
func DefaultAgyBin() string {
	if env := strings.TrimSpace(os.Getenv("COORD_AGY_BIN")); env != "" {
		return env
	}
	if p := defaultAgyBinPath(); p != "" {
		if _, ok := resolveExecutableAgyBin(p); ok {
			return p
		}
	}
	return ""
}

func defaultAgyBinPath() string {
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return ""
	}
	return filepath.Join(home, ".local", "bin", "agy")
}

func resolveExecutableAgyBin(raw string) (string, bool) {
	p := strings.TrimSpace(raw)
	if p == "" {
		return "", false
	}
	if strings.ContainsRune(p, os.PathSeparator) {
		info, err := os.Stat(p)
		if err != nil || info.IsDir() || info.Mode()&0o111 == 0 {
			return "", false
		}
		return p, true
	}
	found, err := exec.LookPath(p)
	if err != nil || strings.TrimSpace(found) == "" {
		return "", false
	}
	return found, true
}


var defaultTargets = []string{"local-agy", "coord-broker", "audit", "code", "antigravity"}

// Config configures the Master Pull handoff bridge.
type Config struct {
	MasterURL         string
	AuthToken         string
	LSAddress         string
	CSRFToken         string
	ErgoBin           string
	AgyBin             string
	AllowHeadlessPatch bool
	Targets            []string
	HTTPClient        *http.Client
	HeartbeatInterval time.Duration
	Now               func() time.Time
	// ClaimFn is an optional local atomic claim hook invoked before executing a job.
	// Returning (false, nil) skips the job cleanly without error.
	ClaimFn func(ctx context.Context, jobID string) (bool, error)
}

// Bridge pulls pending ACP handoffs from Master and dispatches them locally.
type Bridge struct {
	store             *store.Store
	cfg               Config
	targets           map[string]struct{}
	client            *http.Client
	heartbeatInterval time.Duration
	nowFn             func() time.Time

	mu              sync.Mutex
	activeLegions   int
	activeWorktrees int
	lastDispatch    time.Time
	seenIdemKeys    map[string]struct{}
	idemLoaded      bool
	ticketSummons   map[string]int
}

type remoteHandoffJob struct {
	model.HandoffJob
	FencingToken   int64  `json:"fencing_token,omitempty"`
	TaintLevel     string `json:"taint_level,omitempty"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	TicketID       string `json:"ticket_id,omitempty"`
}

type handoffEnvelope struct {
	Handoffs []remoteHandoffJob `json:"handoffs"`
	Items    []remoteHandoffJob `json:"items"`
}

type handoffPayload struct {
	Mode              string          `json:"mode"`
	Prompt            string          `json:"prompt"`
	RepoRoot          string          `json:"repo_root,omitempty"`
	Files             []string        `json:"files,omitempty"`
	Title             string          `json:"title,omitempty"`
	TaintLevel        string          `json:"taint_level,omitempty"`
	IdempotencyKey    string          `json:"idempotency_key,omitempty"`
	SpawnDepth        int             `json:"spawn_depth,omitempty"`
	TicketID          string          `json:"ticket_id,omitempty"`
	RoleTier          string          `json:"role_tier,omitempty"`
	Spec              string          `json:"spec,omitempty"`
	Trigger           string          `json:"trigger,omitempty"`
	TriedFailed       string          `json:"tried_failed,omitempty"`
	RawEvidence       json.RawMessage `json:"raw_evidence,omitempty"`
	FeedbackID        string          `json:"feedback_id,omitempty"`
	RequestedByUserID string          `json:"requested_by_user_id,omitempty"`
}

type agPromptBlock struct {
	Text string `json:"text"`
}

type createConversationRequest struct {
	Prompt []agPromptBlock `json:"prompt"`
	Title  string          `json:"title,omitempty"`
	Tags   []string        `json:"tags,omitempty"`
}

type createConversationResponse struct {
	ConversationID string `json:"conversationId"`
	ID             string `json:"id"`
	Conversation   struct {
		ID string `json:"id"`
	} `json:"conversation"`
}

type claimHandoffRequest struct {
	ClaimedBy string `json:"claimed_by,omitempty"`
	Note      string `json:"note,omitempty"`
}

type claimHandoffResponse struct {
	OK           bool  `json:"ok"`
	FencingToken int64 `json:"fencing_token,omitempty"`
	Handoff      struct {
		FencingToken int64 `json:"fencing_token,omitempty"`
	} `json:"handoff"`
}

type heartbeatHandoffRequest struct {
	FencingToken int64 `json:"fencing_token"`
}

type completeHandoffRequest struct {
	Summary        string `json:"summary"`
	MRURL          string `json:"mr_url,omitempty"`
	CommitSHA      string `json:"commit_sha,omitempty"`
	Status         string `json:"status,omitempty"`
	FencingToken   int64  `json:"fencing_token,omitempty"`
	LocalSessionID string `json:"local_session_id,omitempty"`
}

type errorResultPayload struct {
	Error string `json:"error"`
}

type dispatchResultPayload struct {
	Mode           string `json:"mode"`
	LocalSessionID string `json:"local_session_id,omitempty"`
	LSStatus       int    `json:"ls_status,omitempty"`
	FencingToken   int64  `json:"fencing_token,omitempty"`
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
	hbInterval := cfg.HeartbeatInterval
	if hbInterval <= 0 {
		hbInterval = defaultHeartbeatInterval
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &Bridge{
		store:             st,
		cfg:               cfg,
		targets:           targetSet,
		client:            client,
		heartbeatInterval: hbInterval,
		nowFn:             nowFn,
		seenIdemKeys:      make(map[string]struct{}),
		ticketSummons:     make(map[string]int),
	}
}

// PollOnce pulls up to 20 pending handoffs from Master mem-gw, claims each via CAS,
// executes unseen matching jobs with heartbeats and safety caps, persists results in
// the local store, and reports status back via fenced complete.
func (b *Bridge) PollOnce(ctx context.Context) (int, error) {
	masterURL := strings.TrimRight(strings.TrimSpace(b.cfg.MasterURL), "/")
	if masterURL == "" {
		return 0, errors.New("bridge: MasterURL is required")
	}

	b.loadPersistedIdemKeys()

	jobs, err := b.fetchHandoffs(ctx, masterURL)
	if err != nil {
		return 0, err
	}

	processed := 0
	var reportErrs []error
	for _, rjob := range jobs {
		if ctx.Err() != nil {
			return processed, ctx.Err()
		}
		job := rjob.HandoffJob
		if strings.ToLower(strings.TrimSpace(job.Status)) != "pending" {
			continue
		}
		if !b.matchesTarget(job.Target) {
			continue
		}
		isRequeuedDispatched := false
		if b.store != nil {
			if existing, err := b.store.GetHandoffJob(job.ID); err == nil {
				var prev struct {
					FencingToken int64 `json:"fencing_token"`
				}
				_ = json.Unmarshal(existing.Result, &prev)
				if existing.Status != "dispatched" || rjob.FencingToken <= 0 || rjob.FencingToken <= prev.FencingToken {
					continue
				}
				isRequeuedDispatched = true
			}
		}

		var payload handoffPayload
		if err := json.Unmarshal(job.Payload, &payload); err != nil {
			b.recordLocalFailure(job, fmt.Errorf("decode handoff payload %s: %w", job.ID, err))
			processed++
			continue
		}
		normalizeHandoffPayload(&payload)

		idemKey := firstNonEmpty(rjob.IdempotencyKey, payload.IdempotencyKey)
		if !isRequeuedDispatched && idemKey != "" && b.isIdemKeySeen(idemKey) {
			continue
		}

		mode := strings.ToLower(strings.TrimSpace(payload.Mode))
		taint := effectiveTaint(rjob.TaintLevel, payload.TaintLevel)
		if (mode == "patch_and_mr" || mode == "censor_review") && taint != taintTrustedMaster && strings.TrimSpace(b.cfg.LSAddress) == "" {
			b.recordLocalFailure(job, fmt.Errorf("handoff %s rejected: %s requires taint_level=%q (got %q)", job.ID, mode, taintTrustedMaster, taint))
			processed++
			continue
		}
		if (mode == "censor_review" || (mode == "patch_and_mr" && b.cfg.AllowHeadlessPatch)) && taint == taintTrustedMaster && strings.TrimSpace(b.cfg.LSAddress) == "" {
			if _, ok := resolveExecutableAgyBin(b.cfg.AgyBin); !ok {
				retryErr := fmt.Errorf("bridge: LSAddress is empty and no executable AgyBin configured for %s handoff %s; will retry when Antigravity LS or agy CLI is available", mode, job.ID)
				fmt.Fprintf(os.Stderr, "%v\n", retryErr)
				reportErrs = append(reportErrs, retryErr)
				continue
			}
		}
		if mode == "patch_and_mr" {
			if !b.canDispatchSpawnNow() {
				continue
			}
		} else if !b.canAcquireLegionSlot(false) {
			continue
		}

		if b.cfg.ClaimFn != nil {
			ok, claimErr := b.cfg.ClaimFn(ctx, job.ID)
			if claimErr != nil {
				reportErrs = append(reportErrs, fmt.Errorf("handoff %s local claim: %s", job.ID, b.redact(claimErr.Error())))
				continue
			}
			if !ok {
				continue
			}
		}


		fencingToken, claimed, err := b.claimHandoff(ctx, masterURL, job.ID)
		if err != nil {
			reportErrs = append(reportErrs, fmt.Errorf("handoff %s claim: %s", job.ID, b.redact(err.Error())))
			continue
		}
		if !claimed {
			// HTTP 409 CAS conflict: another worker claimed it; skip cleanly.
			continue
		}
		if fencingToken <= 0 {
			fencingToken = rjob.FencingToken
		}

		if idemKey != "" {
			b.markIdemKeySeen(idemKey)
		}

		// Acquire slot after successful CAS claim.
		if !b.tryReserveSlot(mode == "patch_and_mr") {
			// Slot saturated concurrently; report failure cleanly so lease isn't orphaned.
			failRes, _ := json.Marshal(errorResultPayload{Error: "fork-bomb cap: concurrent legion limit reached"})
			b.recordAndCompleteFailure(ctx, masterURL, job, fencingToken, failRes, "fork-bomb cap: concurrent legion limit reached")
			processed++
			continue
		}

		reportFailed, revoked, err := b.processJob(ctx, masterURL, rjob, payload, fencingToken)
		b.releaseSlot(mode == "patch_and_mr")
		if revoked {
			processed++
			continue
		}
		if err != nil {
			if reportFailed {
				reportErrs = append(reportErrs, fmt.Errorf("handoff %s: %s", job.ID, b.redact(err.Error())))
			} else {
				redactedErr := b.redact(err.Error())
				failRes, _ := json.Marshal(errorResultPayload{Error: redactedErr})
				b.recordAndCompleteFailure(ctx, masterURL, job, fencingToken, failRes, redactedErr)
			}
		}
		processed++
	}
	return processed, errors.Join(reportErrs...)
}

func (b *Bridge) recordLocalFailure(job model.HandoffJob, err error) {
	failRes, _ := json.Marshal(errorResultPayload{Error: b.redact(err.Error())})
	job.Status = "failed"
	job.Result = failRes
	job.UpdatedAt = b.nowFn()
	if b.store != nil {
		_ = b.store.UpsertHandoffJob(job)
	}
}

func (b *Bridge) recordAndCompleteFailure(ctx context.Context, masterURL string, job model.HandoffJob, fencingToken int64, failRes json.RawMessage, summary string) {
	err := b.completeHandoff(ctx, masterURL, job.ID, completeHandoffRequest{
		Summary:      summary,
		Status:       "failed",
		FencingToken: fencingToken,
	})
	if errors.Is(err, errHandoffRevoked) {
		job.Status = "revoked"
	} else {
		job.Status = "failed"
	}
	job.Result = failRes
	job.UpdatedAt = b.nowFn()
	if b.store != nil {
		_ = b.store.UpsertHandoffJob(job)
	}
}

func (b *Bridge) fetchHandoffs(ctx context.Context, masterURL string) ([]remoteHandoffJob, error) {
	endpoint := fmt.Sprintf("%s/v1/mem-gw/handoffs?status=pending&limit=%d", masterURL, defaultLimit)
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
		var list []remoteHandoffJob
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

func (b *Bridge) claimHandoff(ctx context.Context, masterURL, id string) (int64, bool, error) {
	endpoint := fmt.Sprintf("%s/v1/mem-gw/handoffs/%s/claim", masterURL, url.PathEscape(id))
	data, err := json.Marshal(claimHandoffRequest{ClaimedBy: "antigravity"})
	if err != nil {
		return 0, false, fmt.Errorf("marshal claim handoff: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return 0, false, fmt.Errorf("build claim handoff request: %s", b.redact(err.Error()))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if tok := strings.TrimSpace(b.cfg.AuthToken); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := b.client.Do(req)
	if err != nil {
		return 0, false, fmt.Errorf("claim handoff failed: %s", b.redact(err.Error()))
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return 0, false, fmt.Errorf("read claim handoff response: %s", b.redact(err.Error()))
	}
	if resp.StatusCode == http.StatusConflict {
		return 0, false, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, false, fmt.Errorf("claim handoff HTTP %d: %s", resp.StatusCode, b.redact(strings.TrimSpace(string(body))))
	}
	var parsed claimHandoffResponse
	if len(bytes.TrimSpace(body)) > 0 {
		_ = json.Unmarshal(body, &parsed)
	}
	token := parsed.Handoff.FencingToken
	if token <= 0 {
		token = parsed.FencingToken
	}
	return token, true, nil
}

func (b *Bridge) sendHeartbeat(ctx context.Context, masterURL, id string, fencingToken int64) error {
	endpoint := fmt.Sprintf("%s/v1/mem-gw/handoffs/%s/heartbeat", masterURL, url.PathEscape(id))
	data, err := json.Marshal(heartbeatHandoffRequest{FencingToken: fencingToken})
	if err != nil {
		return fmt.Errorf("marshal heartbeat: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("build heartbeat request: %s", b.redact(err.Error()))
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := strings.TrimSpace(b.cfg.AuthToken); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := b.client.Do(req)
	if err != nil {
		return fmt.Errorf("heartbeat failed: %s", b.redact(err.Error()))
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode == http.StatusConflict {
		return errHandoffRevoked
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("heartbeat HTTP %d", resp.StatusCode)
	}
	return nil
}

func (b *Bridge) startHeartbeatLoop(parentCtx context.Context, masterURL, id string, fencingToken int64) (context.Context, *atomic.Bool, func()) {
	execCtx, cancelExec := context.WithCancel(parentCtx)
	var revoked atomic.Bool
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(b.heartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-execCtx.Done():
				return
			case <-ticker.C:
				if err := b.sendHeartbeat(execCtx, masterURL, id, fencingToken); errors.Is(err, errHandoffRevoked) {
					revoked.Store(true)
					cancelExec()
					return
				}
			}
		}
	}()
	stop := func() {
		close(done)
		cancelExec()
		wg.Wait()
	}
	return execCtx, &revoked, stop
}

func (b *Bridge) processJob(ctx context.Context, masterURL string, rjob remoteHandoffJob, payload handoffPayload, fencingToken int64) (reportFailed bool, revoked bool, err error) {
	job := rjob.HandoffJob

	if payload.SpawnDepth > maxSpawnDepth {
		return false, false, fmt.Errorf("handoff %s rejected: spawn_depth %d exceeds maxSpawnDepth %d", job.ID, payload.SpawnDepth, maxSpawnDepth)
	}

	mode := strings.ToLower(strings.TrimSpace(payload.Mode))
	taint := effectiveTaint(rjob.TaintLevel, payload.TaintLevel)
	if (mode == "patch_and_mr" || mode == "censor_review") && taint != taintTrustedMaster {
		return false, false, fmt.Errorf("handoff %s rejected: %s requires taint_level=%q (got %q)", job.ID, mode, taintTrustedMaster, taint)
	}
	useHeadlessAgy := false
	if strings.TrimSpace(b.cfg.LSAddress) == "" && (mode == "censor_review" || (mode == "patch_and_mr" && b.cfg.AllowHeadlessPatch)) {
		if _, ok := resolveExecutableAgyBin(b.cfg.AgyBin); !ok {
			retryErr := fmt.Errorf("bridge: LSAddress is empty and no executable AgyBin configured for %s handoff %s; will retry when Antigravity LS or agy CLI is available", mode, job.ID)
			fmt.Fprintf(os.Stderr, "%v\n", retryErr)
			return true, false, retryErr
		}
		useHeadlessAgy = true
	}

	ticketID := firstNonEmpty(rjob.TicketID, payload.TicketID)
	if mode == "patch_and_mr" && ticketID != "" && !b.consumeTicketSummon(ticketID) {
		return false, false, fmt.Errorf("handoff %s rejected: ticket %q exceeds maxAutoSummonsPerTicket %d", job.ID, ticketID, maxAutoSummonsPerTicket)
	}

	if err := validatePayloadPaths(payload); err != nil {
		return false, false, fmt.Errorf("handoff %s rejected: %w", job.ID, err)
	}

	job.Status = "running"
	job.UpdatedAt = b.nowFn()
	if b.store != nil {
		if err := b.store.UpsertHandoffJob(job); err != nil {
			return false, false, fmt.Errorf("record running handoff %s: %w", job.ID, err)
		}
	}

	execCtx, revokedFlag, stopHB := b.startHeartbeatLoop(ctx, masterURL, job.ID, fencingToken)
	var (
		resJSON         json.RawMessage
		localSessionID  string
		headlessSummary string
		headlessMRURL   string
		headlessSHA     string
	)
	switch mode {
	case "audit_only":
		resJSON, err = b.runAuditOnly(execCtx, payload)
	case "patch_and_mr":
		b.markDispatched()
		if useHeadlessAgy {
			resJSON, headlessSummary, headlessMRURL, headlessSHA, err = b.runHeadlessPatchAndMR(execCtx, job, payload, fencingToken)
		} else {
			localSessionID, resJSON, err = b.runPatchAndMR(execCtx, job, payload)
		}
	case "censor_review":
		if useHeadlessAgy {
			resJSON, headlessSummary, err = b.runHeadlessCensorReview(execCtx, job, payload, fencingToken)
		} else {
			localSessionID, resJSON, err = b.runCensorReview(execCtx, job, payload, fencingToken)
		}
	default:
		err = fmt.Errorf("unsupported handoff mode %q", payload.Mode)
	}
	stopHB()

	if revokedFlag.Load() {
		job.Status = "revoked"
		job.LocalSessionID = localSessionID
		job.UpdatedAt = b.nowFn()
		if b.store != nil {
			_ = b.store.UpsertHandoffJob(job)
		}
		return false, true, nil
	}
	if err != nil {
		return false, false, err
	}

	redactedRes := json.RawMessage(b.redact(string(resJSON)))
	if mode == "censor_review" && !useHeadlessAgy {
		// Leave Master handoff in 'sent' status with its active fencing_token
		// so the Breaker/Censor conversation reports PASS/FAIL directly via
		// the remote handoff completion tool.
		var disp dispatchResultPayload
		_ = json.Unmarshal(redactedRes, &disp)
		disp.FencingToken = fencingToken
		if updated, merr := json.Marshal(disp); merr == nil {
			redactedRes = updated
		}
		job.Status = "dispatched"
		job.Result = redactedRes
		job.LocalSessionID = localSessionID
		job.UpdatedAt = b.nowFn()
		if b.store != nil {
			if err := b.store.UpsertHandoffJob(job); err != nil {
				return false, false, fmt.Errorf("persist dispatched handoff %s: %w", job.ID, err)
			}
		}
		return false, false, nil
	}
	summary := buildCompletionSummary(mode, localSessionID, redactedRes)
	if useHeadlessAgy && strings.TrimSpace(headlessSummary) != "" {
		summary = b.redact(headlessSummary)
	}
	completeErr := b.completeHandoff(ctx, masterURL, job.ID, completeHandoffRequest{
		Summary:        summary,
		MRURL:          headlessMRURL,
		CommitSHA:      headlessSHA,
		Status:         "completed",
		FencingToken:   fencingToken,
		LocalSessionID: localSessionID,
	})
	job.Result = redactedRes
	job.LocalSessionID = localSessionID
	job.UpdatedAt = b.nowFn()
	if errors.Is(completeErr, errHandoffRevoked) {
		job.Status = "revoked"
		if b.store != nil {
			_ = b.store.UpsertHandoffJob(job)
		}
		return false, true, nil
	}
	if completeErr != nil {
		job.Status = "report_failed"
		if b.store != nil {
			_ = b.store.UpsertHandoffJob(job)
		}
		return true, false, completeErr
	}

	job.Status = "completed"
	if b.store != nil {
		if err := b.store.UpsertHandoffJob(job); err != nil {
			return false, false, fmt.Errorf("persist completed handoff %s: %w", job.ID, err)
		}
	}
	return false, false, nil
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
	title := strings.TrimSpace(payload.Title)
	if title == "" {
		title = fmt.Sprintf("Handoff %s", job.ID)
	}
	return b.dispatchLSConversation(
		ctx,
		"patch_and_mr",
		title,
		[]string{"coord:handoff", "coord:idem:" + job.ID},
		buildPatchAndMRPrompt(job, payload),
	)
}

func (b *Bridge) runCensorReview(ctx context.Context, job model.HandoffJob, payload handoffPayload, fencingToken int64) (string, json.RawMessage, error) {
	if strings.TrimSpace(b.cfg.LSAddress) == "" {
		return "", nil, fmt.Errorf("bridge: LSAddress is empty for censor_review handoff %s; will retry when Antigravity LS is available", job.ID)
	}
	title := strings.TrimSpace(payload.Title)
	if title == "" {
		title = fmt.Sprintf("Censor Review %s", job.ID)
	}
	return b.dispatchLSConversation(
		ctx,
		"censor_review",
		title,
		[]string{"coord:handoff", "coord:censor", "coord:role:breaker", "coord:idem:" + job.ID},
		buildCensorReviewPrompt(job, payload, fencingToken),
	)
}

type limitedBuffer struct {
	buf       bytes.Buffer
	max       int
	truncated bool
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	rem := l.max - l.buf.Len()
	if rem > 0 {
		if len(p) > rem {
			l.buf.Write(p[:rem])
			l.truncated = true
		} else {
			l.buf.Write(p)
		}
	} else if len(p) > 0 {
		l.truncated = true
	}
	return len(p), nil
}

func (l *limitedBuffer) String() string { return l.buf.String() }

type agyOutputEnvelope struct {
	Result   string `json:"result"`
	Response string `json:"response"`
	Text     string `json:"text"`
}

func (b *Bridge) runHeadlessCensorReview(ctx context.Context, job model.HandoffJob, payload handoffPayload, fencingToken int64) (json.RawMessage, string, error) {
	agyPath, ok := resolveExecutableAgyBin(b.cfg.AgyBin)
	if !ok {
		return nil, "", fmt.Errorf("bridge: no executable AgyBin configured for censor_review handoff %s", job.ID)
	}

	useServer := ensureWarmAgyServer(ctx, agyPath)
	prompt := buildHeadlessCensorReviewPrompt(job, payload, fencingToken)
	cmd := exec.CommandContext(ctx, agyPath, buildHeadlessCensorArgs(prompt, useServer)...)
	cmd.Env = scrubbedEnvWithRole(os.Environ(), "breaker")
	cmd.WaitDelay = 2 * time.Second
	if dir := strings.TrimSpace(payload.RepoRoot); dir != "" {
		if info, err := os.Stat(dir); err == nil && info.IsDir() {
			cmd.Dir = dir
		}
	}

	stdout := &limitedBuffer{max: maxAgyOutputBytes}
	stderr := &limitedBuffer{max: maxAgyOutputBytes}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	if err := cmd.Run(); err != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail == "" {
			detail = strings.TrimSpace(stdout.String())
		}
		if detail == "" {
			detail = err.Error()
		}
		prefix := fmt.Sprintf("agy censor_review failed (%v): ", err)
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			prefix = "agy censor_review timed out: "
		}
		msg := truncateSummary(b.redact(prefix + detail))
		return nil, "", fmt.Errorf("%s", msg)
	}

	redactedOut := strings.TrimSpace(b.redact(stdout.String()))
	redactedErr := strings.TrimSpace(b.redact(stderr.String()))
	if verr := validateAgyCLIOutput("censor_review", redactedOut); verr != nil {
		return nil, "", verr
	}
	summary := extractAgySummary(redactedOut)
	if summary == "" {
		if redactedErr != "" {
			summary = truncateSummary(redactedErr)
		} else {
			summary = "censor_review completed"
		}
	}

	if redactedOut != "" && json.Valid([]byte(redactedOut)) {
		return json.RawMessage(redactedOut), summary, nil
	}
	fallbackOut := redactedOut
	if fallbackOut == "" {
		fallbackOut = redactedErr
	}
	wrapped, err := json.Marshal(struct {
		Output string `json:"output"`
	}{Output: fallbackOut})
	if err != nil {
		return nil, "", err
	}
	return json.RawMessage(wrapped), summary, nil
}

func extractAgySummary(redactedStdout string) string {
	trimmed := strings.TrimSpace(redactedStdout)
	if trimmed == "" {
		return ""
	}
	if json.Valid([]byte(trimmed)) {
		var parsed agyOutputEnvelope
		if err := json.Unmarshal([]byte(trimmed), &parsed); err == nil {
			if s := firstNonEmpty(parsed.Result, parsed.Response, parsed.Text); s != "" {
				return truncateSummary(s)
			}
		}
	}
	return truncateSummary(trimmed)
}

func truncateSummary(s string) string {
	trimmed := strings.TrimSpace(s)
	if utf8.RuneCountInString(trimmed) > maxSummaryRunes {
		return string([]rune(trimmed)[:maxSummaryRunes])
	}
	return trimmed
}

func (b *Bridge) dispatchLSConversation(ctx context.Context, mode, title string, tags []string, structuredPrompt string) (string, json.RawMessage, error) {
	lsAddr := strings.TrimRight(strings.TrimSpace(b.cfg.LSAddress), "/")
	if lsAddr == "" {
		return "", nil, fmt.Errorf("bridge: LSAddress is required for %s handoffs", mode)
	}
	if !strings.HasPrefix(lsAddr, "http://") && !strings.HasPrefix(lsAddr, "https://") {
		lsAddr = "http://" + lsAddr
	}
	endpoint := lsAddr + "/product.v1.ConversationService/CreateConversation"

	reqBytes, err := json.Marshal(createConversationRequest{
		Prompt: []agPromptBlock{{Text: structuredPrompt}},
		Title:  title,
		Tags:   tags,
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
		Mode:           mode,
		LocalSessionID: localID,
		LSStatus:       resp.StatusCode,
	})
	if err != nil {
		return localID, nil, err
	}
	return localID, json.RawMessage(resJSON), nil
}

func (b *Bridge) completeHandoff(ctx context.Context, masterURL, id string, body completeHandoffRequest) error {
	if strings.TrimSpace(body.Summary) == "" {
		body.Summary = "handoff finished"
	}
	endpoint := fmt.Sprintf("%s/v1/mem-gw/handoffs/%s/complete", masterURL, url.PathEscape(id))
	data, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal complete handoff: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("build complete handoff request: %s", b.redact(err.Error()))
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := strings.TrimSpace(b.cfg.AuthToken); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := b.client.Do(req)
	if err != nil {
		return fmt.Errorf("complete handoff failed: %s", b.redact(err.Error()))
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode == http.StatusConflict {
		return errHandoffRevoked
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("complete handoff HTTP %d", resp.StatusCode)
	}
	return nil
}

func (b *Bridge) loadPersistedIdemKeys() {
	b.mu.Lock()
	if b.idemLoaded || b.store == nil {
		b.idemLoaded = true
		b.mu.Unlock()
		return
	}
	b.idemLoaded = true
	b.mu.Unlock()

	jobs, err := b.store.ListHandoffJobs(500)
	if err != nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, j := range jobs {
		var p handoffPayload
		if err := json.Unmarshal(j.Payload, &p); err == nil {
			if k := strings.TrimSpace(p.IdempotencyKey); k != "" {
				b.seenIdemKeys[k] = struct{}{}
			}
			if strings.ToLower(strings.TrimSpace(p.Mode)) == "patch_and_mr" {
				if t := strings.TrimSpace(p.TicketID); t != "" {
					b.ticketSummons[t]++
				}
			}
		}
	}
}

func (b *Bridge) isIdemKeySeen(key string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.seenIdemKeys[strings.TrimSpace(key)]
	return ok
}

func (b *Bridge) markIdemKeySeen(key string) {
	k := strings.TrimSpace(key)
	if k == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seenIdemKeys[k] = struct{}{}
}

func (b *Bridge) consumeTicketSummon(ticketID string) bool {
	t := strings.TrimSpace(ticketID)
	if t == "" {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ticketSummons[t] >= maxAutoSummonsPerTicket {
		return false
	}
	b.ticketSummons[t]++
	return true
}

func (b *Bridge) canAcquireLegionSlot(isWorktree bool) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.activeLegions >= maxConcurrentLegions {
		return false
	}
	if isWorktree && b.activeWorktrees >= maxWorktrees {
		return false
	}
	return true
}

func (b *Bridge) canDispatchSpawnNow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.activeLegions >= maxConcurrentLegions || b.activeWorktrees >= maxWorktrees {
		return false
	}
	if !b.lastDispatch.IsZero() && b.nowFn().Sub(b.lastDispatch) < minDispatchInterval {
		return false
	}
	return true
}

func (b *Bridge) tryReserveSlot(isWorktree bool) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.activeLegions >= maxConcurrentLegions {
		return false
	}
	if isWorktree && b.activeWorktrees >= maxWorktrees {
		return false
	}
	b.activeLegions++
	if isWorktree {
		b.activeWorktrees++
	}
	return true
}

func (b *Bridge) markDispatched() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.lastDispatch = b.nowFn()
}

func (b *Bridge) releaseSlot(isWorktree bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.activeLegions > 0 {
		b.activeLegions--
	}
	if isWorktree && b.activeWorktrees > 0 {
		b.activeWorktrees--
	}
}

func (b *Bridge) matchesTarget(target string) bool {
	t := strings.ToLower(strings.TrimSpace(target))
	if t == "" {
		return false
	}
	_, ok := b.targets[t]
	return ok
}

func validatePayloadPaths(payload handoffPayload) error {
	repoRoot := strings.TrimSpace(payload.RepoRoot)
	if repoRoot != "" {
		if !filepath.IsAbs(repoRoot) {
			return fmt.Errorf("repo_root %q must be an absolute path", repoRoot)
		}
		fi, err := os.Stat(repoRoot)
		if err != nil {
			return fmt.Errorf("repo_root %q is not accessible: %w", repoRoot, err)
		}
		if !fi.IsDir() {
			return fmt.Errorf("repo_root %q is not a directory", repoRoot)
		}
		repoRoot = filepath.Clean(repoRoot)
	}
	for _, rawFile := range payload.Files {
		f := strings.TrimSpace(rawFile)
		if f == "" {
			continue
		}
		if strings.ContainsRune(f, '\x00') {
			return fmt.Errorf("file path %q contains null byte", f)
		}
		cleaned := filepath.Clean(f)
		if filepath.IsAbs(cleaned) || cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
			return fmt.Errorf("file path %q escapes repository root", rawFile)
		}
		if repoRoot != "" {
			joined := filepath.Join(repoRoot, cleaned)
			rel, err := filepath.Rel(repoRoot, joined)
			if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				return fmt.Errorf("file path %q escapes repo_root", rawFile)
			}
		}
	}
	return nil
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

func normalizeHandoffPayload(payload *handoffPayload) {
	if payload == nil {
		return
	}
	spec := strings.TrimSpace(payload.Spec)
	if spec == "" {
		return
	}
	if strings.TrimSpace(payload.Mode) == "" {
		// Default remote handoff payloads ({role_tier, spec, trigger, ...})
		// to audit_only. Never auto-promote to patch_and_mr or overwrite
		// explicit modes such as censor_review.
		payload.Mode = "audit_only"
	}
	if strings.TrimSpace(payload.Prompt) == "" {
		payload.Prompt = buildPromptFromCoreSpec(*payload)
	}
}

func buildPromptFromCoreSpec(payload handoffPayload) string {
	var sb strings.Builder
	sb.WriteString(strings.TrimSpace(payload.Spec))
	if tier := strings.TrimSpace(payload.RoleTier); tier != "" {
		fmt.Fprintf(&sb, "\n\nRole tier: %s", tier)
	}
	if fbID := strings.TrimSpace(payload.FeedbackID); fbID != "" {
		fmt.Fprintf(&sb, "\nFeedback ID: %s", fbID)
	}
	if trig := strings.TrimSpace(payload.Trigger); trig != "" {
		fmt.Fprintf(&sb, "\nTrigger: %s", trig)
	}
	if tf := strings.TrimSpace(payload.TriedFailed); tf != "" {
		fmt.Fprintf(&sb, "\nTried/Failed: %s", tf)
	}
	if ev := formatRawEvidence(payload.RawEvidence); ev != "" {
		fmt.Fprintf(&sb, "\nRaw Evidence:\n%s", ev)
	}
	return sb.String()
}

func formatRawEvidence(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		return strings.TrimSpace(s)
	}
	return string(trimmed)
}

func scrubbedEnv(base []string) []string {
	return scrubbedEnvWithRole(base, "maker")
}

func scrubbedEnvWithRole(base []string, role string) []string {
	out := make([]string, 0, len(allowedEnvKeys)+2)
	for _, entry := range base {
		k, _, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if _, allow := allowedEnvKeys[k]; !allow {
			continue
		}
		out = append(out, entry)
	}
	out = append(out, "COORD_SWARM_BOT=1", "COORD_ROLE="+role)
	return out
}


func taintRank(t string) int {
	switch strings.ToLower(strings.TrimSpace(t)) {
	case "":
		return -1
	case taintTrustedMaster:
		return 1
	case taintCustomerUser:
		return 2
	case taintUntrustedExternal:
		return 3
	default:
		// Fail closed on unknown taint labels.
		return 4
	}
}

func effectiveTaint(jobTaint, payloadTaint string) string {
	jr := taintRank(jobTaint)
	pr := taintRank(payloadTaint)
	if jr < 0 && pr < 0 {
		return ""
	}
	if pr >= jr {
		return strings.ToLower(strings.TrimSpace(payloadTaint))
	}
	return strings.ToLower(strings.TrimSpace(jobTaint))
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

func buildCompletionSummary(mode, localSessionID string, redactedRes json.RawMessage) string {
	if mode == "patch_and_mr" && localSessionID != "" {
		return "dispatched Antigravity session " + localSessionID
	}
	s := strings.TrimSpace(string(redactedRes))
	if s == "" {
		return "handoff completed"
	}
	if len(s) > 4000 {
		s = s[:4000]
	}
	return s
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
	sb.WriteString("1. This spawned session runs with COORD_SWARM_BOT=1 and COORD_ROLE=maker.\n")
	sb.WriteString("2. First call `coord_register_session` with your session_id, worktree_path, and claimed_paths before editing any file.\n")
	sb.WriteString("3. Coordinate via `coord_coordinate_session` if sibling sessions touch overlapping paths or resources.\n")
	sb.WriteString("4. Do NOT edit, write, or stage Tier-0 Constitution paths (`AGENTS.md`, `core/.golangci.yml`, `core/internal/auth/`, `.gitlab-ci.yml`, `.github/workflows/`, `quality-ratchet.json`, `core/db/migrations/`), any `COORD_PROTECTED_PATHS`, or `evals/golden_replay/**`.\n")
	sb.WriteString("5. Do NOT auto-merge any MR and do NOT auto-deploy to staging or production without explicit human approval.\n")
	sb.WriteString("\nTask:\n")
	sb.WriteString(strings.TrimSpace(payload.Prompt))
	return sb.String()
}

func buildCensorReviewPrompt(job model.HandoffJob, payload handoffPayload, fencingToken int64) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "[coord-broker handoff id=%s target=%s mode=censor_review fencing_token=%d]\n", job.ID, job.Target, fencingToken)
	if strings.TrimSpace(payload.RepoRoot) != "" {
		fmt.Fprintf(&sb, "Repository: %s\n", payload.RepoRoot)
	}
	if len(payload.Files) > 0 {
		fmt.Fprintf(&sb, "Relevant files: %s\n", strings.Join(payload.Files, ", "))
	}
	sb.WriteString("\nMandatory Breaker/Censor READ-ONLY Zero-CoT review policy:\n")
	sb.WriteString("1. This independent Breaker/Censor session runs with COORD_SWARM_BOT=1 and COORD_ROLE=breaker.\n")
	sb.WriteString("2. STRICT READ-ONLY: ZERO file edits, ZERO git commits, ZERO pushes, ZERO merge, and ZERO deploy. NEVER invoke Bash or shell commands (use only built-in read-only file/search tools).\n")
	sb.WriteString("3. Zero-CoT review: output concise, evidence-backed findings only with exact file:line citations (no speculation).\n")
	sb.WriteString("4. Audit strictly against: AGENTS.md, Zero-Debt (no //nolint, no as any, no map[string]any, no skipped tests), FORCE RLS / tenant isolation, SSRF guards, Taint fail-closed boundaries, and dir-file-cap=25.\n")
	fmt.Fprintf(&sb, "5. Report verdict (PASS or FAIL + numbered severity findings) back via the remote handoff completion API/tool passing handoff_id=%q and fencing_token=%d.\n", job.ID, fencingToken)
	sb.WriteString("\nReview Scope:\n")
	sb.WriteString(strings.TrimSpace(payload.Prompt))
	return sb.String()
}

func buildHeadlessCensorReviewPrompt(job model.HandoffJob, payload handoffPayload, fencingToken int64) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "[coord-broker handoff id=%s target=%s mode=censor_review fencing_token=%d]\n", job.ID, job.Target, fencingToken)
	if strings.TrimSpace(payload.RepoRoot) != "" {
		fmt.Fprintf(&sb, "Repository: %s\n", payload.RepoRoot)
	}
	if len(payload.Files) > 0 {
		fmt.Fprintf(&sb, "Relevant files: %s\n", strings.Join(payload.Files, ", "))
	}
	sb.WriteString("\nMandatory Breaker/Censor READ-ONLY Zero-CoT review policy:\n")
	sb.WriteString("1. This independent headless Breaker/Censor review runs with COORD_SWARM_BOT=1 and COORD_ROLE=breaker.\n")
	sb.WriteString("2. STRICT READ-ONLY: ZERO file edits, ZERO git commits, ZERO pushes, ZERO merge, and ZERO deploy. NEVER invoke Bash or shell commands (use only built-in read-only file/search tools).\n")
	sb.WriteString("3. Zero-CoT review: output concise, evidence-backed findings only with exact file:line citations (no speculation).\n")
	sb.WriteString("4. Audit strictly against: AGENTS.md, Zero-Debt (no //nolint, no as any, no map[string]any, no skipped tests), FORCE RLS / tenant isolation, SSRF guards, Taint fail-closed boundaries, and dir-file-cap=25.\n")
	fmt.Fprintf(&sb, "5. Output verdict (PASS or FAIL + numbered severity findings) to stdout; coord-broker will report it for handoff_id=%q with fencing_token=%d.\n", job.ID, fencingToken)
	sb.WriteString("\nReview Scope:\n")
	sb.WriteString(strings.TrimSpace(payload.Prompt))
	return sb.String()
}
