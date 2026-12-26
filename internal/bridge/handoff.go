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
	"strconv"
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
	defaultLimit               = 20
	maxBodyBytes               = 2 * 1024 * 1024
	defaultHeartbeatInterval   = 30 * time.Second
	heartbeatRequestTimeout    = 10 * time.Second
	defaultLeaseTTL            = 10 * time.Minute
	leaseAbortFraction         = 0.7
	defaultHTTPTimeout         = 30 * time.Second
	defaultPrintTimeout        = 10 * time.Minute
	defaultPatchTimeout        = 25 * time.Minute
	defaultLSWatchMaxTTL       = 45 * time.Minute
	defaultLSIdleTimeout       = 3 * time.Minute
	defaultLSStartupGrace      = 60 * time.Second
	defaultClaimedBy           = "antigravity"
	defaultCompleteTool        = "complete_handoff"
	agyPrintTimeout            = "10m"
	agyPatchPrintTimeout       = "25m"
	maxAgyOutputBytes          = 256 * 1024
	maxSummaryRunes            = 4000
	permanentFailRetryAttempts = 3
	maxStoredAsyncErrors       = 64

	// Fork-Bomb Hard Caps & Defaults.
	defaultMaxConcurrentLegions = 3
	defaultMaxWorktrees         = 2
	defaultMaxLSDispatches      = 4
	defaultMinDispatchInterval  = 30 * time.Second
	maxSpawnDepth               = 1 // Hard invariant — never externalized.
	maxAutoSummonsPerTicket     = 1

	taintTrustedMaster     = "trusted_master"
	taintTrustedOperator   = "trusted_operator"
	taintTrustedInternal   = "trusted_internal"
	taintCustomerUser      = "customer_user"
	taintUntrustedExternal = "untrusted_external"
)

var (
	errHandoffRevoked         = errors.New("handoff lease revoked (HTTP 409)")
	errHandoffCompletedRemote = fmt.Errorf("%w: already completed", errHandoffRevoked)
)

// tier0ProtectedPaths lists default high-risk paths protected during autonomous headless patches.
// Repo-specific paths can be overridden via COORD_BRIDGE_PROTECTED_PATHS or --protected-paths.
var tier0ProtectedPaths = []string{
	"AGENTS.md",
	".gitlab-ci.yml",
	".github/workflows/",
	"db/migrations/",
	"migrations/",
	"quality-ratchet.json",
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
	MasterURL           string
	AuthToken           string
	LSAddress           string
	CSRFToken           string
	ErgoBin             string
	AgyBin              string
	AllowHeadlessPatch  bool
	Targets             []string
	HTTPClient          *http.Client
	HTTPTimeout         time.Duration
	HeartbeatInterval   time.Duration
	MaxLegions          int
	MaxWorktrees        int
	MaxLSDispatches     int
	MinDispatchInterval time.Duration
	PrintTimeout        time.Duration
	PatchTimeout        time.Duration
	ClaimedBy           string
	CompleteTool        string
	BranchPrefix        string
	ProtectedPaths      []string
	LSWatchMaxTTL       time.Duration
	LSIdleTimeout       time.Duration
	LSStartupGrace      time.Duration
	ExtraEnvKeys        []string
	Now                 func() time.Time
	// ClaimFn is an optional local atomic claim hook invoked before executing a job.
	// Returning (false, nil) skips the job cleanly without error.
	ClaimFn func(ctx context.Context, jobID string) (bool, error)
}

// ConfigFromEnv populates a Config from COORD_BRIDGE_* environment variables
// with built-in safe defaults.
func ConfigFromEnv() Config {
	targets := envCSV("COORD_BRIDGE_TARGETS")
	if len(targets) == 0 {
		targets = append([]string(nil), defaultTargets...)
	}
	protectedPaths := envCSV("COORD_BRIDGE_PROTECTED_PATHS")
	if len(protectedPaths) == 0 {
		protectedPaths = append([]string(nil), tier0ProtectedPaths...)
	}
	return Config{
		MasterURL:           strings.TrimSpace(os.Getenv("COORD_BRIDGE_URL")),
		AuthToken:           strings.TrimSpace(os.Getenv("COORD_BRIDGE_TOKEN")),
		LSAddress:           strings.TrimSpace(os.Getenv("ANTIGRAVITY_LS_ADDRESS")),
		CSRFToken:           strings.TrimSpace(os.Getenv("ANTIGRAVITY_CSRF_TOKEN")),
		ErgoBin:             DefaultWorkerBin(),
		AgyBin:              DefaultAgyBin(),
		AllowHeadlessPatch:  os.Getenv("COORD_ALLOW_HEADLESS_PATCH") == "1",
		Targets:             targets,
		HTTPTimeout:         envDuration("COORD_BRIDGE_HTTP_TIMEOUT", defaultHTTPTimeout),
		HeartbeatInterval:   envDuration("COORD_BRIDGE_HEARTBEAT_INTERVAL", defaultHeartbeatInterval),
		MaxLegions:          envInt("COORD_BRIDGE_MAX_LEGIONS", defaultMaxConcurrentLegions),
		MaxWorktrees:        envInt("COORD_BRIDGE_MAX_WORKTREES", defaultMaxWorktrees),
		MaxLSDispatches:     envInt("COORD_BRIDGE_MAX_LS_DISPATCHES", defaultMaxLSDispatches),
		MinDispatchInterval: envDuration("COORD_BRIDGE_MIN_DISPATCH_INTERVAL", defaultMinDispatchInterval),
		PrintTimeout:        envDuration("COORD_BRIDGE_PRINT_TIMEOUT", defaultPrintTimeout),
		PatchTimeout:        envDuration("COORD_BRIDGE_PATCH_TIMEOUT", defaultPatchTimeout),
		ClaimedBy:           envString("COORD_BRIDGE_CLAIMED_BY", defaultClaimedBy),
		CompleteTool:        envString("COORD_BRIDGE_COMPLETE_TOOL", defaultCompleteTool),
		BranchPrefix:        resolveDefaultPatchBranchPrefix(),
		ProtectedPaths:      protectedPaths,
		LSWatchMaxTTL:       envDuration("COORD_BRIDGE_LS_MAX_WATCH_TTL", defaultLSWatchMaxTTL),
		LSIdleTimeout:       envDuration("COORD_BRIDGE_LS_IDLE_TIMEOUT", defaultLSIdleTimeout),
		LSStartupGrace:      defaultLSStartupGrace,
		ExtraEnvKeys:        envCSV("COORD_BRIDGE_EXTRA_ENV_KEYS"),
	}
}

func envInt(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

func envDuration(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return fallback
	}
	return d
}

func envString(key, fallback string) string {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		return raw
	}
	return fallback
}

func envCSV(key string) []string {
	return ParseCSV(os.Getenv(key))
}

// ParseCSV splits a comma-separated string into trimmed non-empty tokens.
func ParseCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

// Bridge pulls pending ACP handoffs from Master and dispatches them locally.
type Bridge struct {
	store               *store.Store
	cfg                 Config
	targets             map[string]struct{}
	allowedEnv          map[string]struct{}
	client              *http.Client
	heartbeatInterval   time.Duration
	maxLegions          int
	maxWorktrees        int
	maxLSDispatches     int
	minDispatchInterval time.Duration
	printTimeout        time.Duration
	patchTimeout        time.Duration
	claimedBy           string
	completeTool        string
	branchPrefix        string
	protectedPaths      []string
	lsWatchMaxTTL       time.Duration
	lsIdleTimeout       time.Duration
	lsStartupGrace      time.Duration
	nowFn               func() time.Time

	execBaseCtx  context.Context
	execCancel   context.CancelFunc
	watchBaseCtx context.Context
	watchCancel  context.CancelFunc
	execWG       sync.WaitGroup
	watchWG      sync.WaitGroup

	mu                 sync.Mutex
	activeLegions      int
	activeWorktrees    int
	activeLSDispatches int
	lastDispatch       time.Time
	inflight           map[string]bool
	activeIdemKeys     map[string]string
	idemLoaded         bool
	ticketSummons      map[string]map[string]struct{}
	watchers           map[string]context.CancelFunc
	watcherIDs         map[string]uint64
	watcherSeq         uint64

	errMu     sync.Mutex
	asyncErrs []error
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
	Origin            string          `json:"origin,omitempty"`
	BranchPrefix      string          `json:"branch_prefix,omitempty"`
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
	LeaseTTLSec  int   `json:"lease_ttl_sec,omitempty"`
	Handoff      struct {
		FencingToken int64 `json:"fencing_token,omitempty"`
		LeaseTTLSec  int   `json:"lease_ttl_sec,omitempty"`
	} `json:"handoff"`
}

type claimResult struct {
	FencingToken int64
	LeaseTTL     time.Duration
}

type heartbeatHandoffRequest struct {
	FencingToken int64  `json:"fencing_token"`
	ProgressNote string `json:"progress_note,omitempty"`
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
	Error        string `json:"error"`
	FencingToken int64  `json:"fencing_token,omitempty"`
}

type runningResultPayload struct {
	Mode           string `json:"mode,omitempty"`
	FencingToken   int64  `json:"fencing_token,omitempty"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

type dispatchResultPayload struct {
	Mode           string `json:"mode"`
	LocalSessionID string `json:"local_session_id,omitempty"`
	WorktreePath   string `json:"worktree_path,omitempty"`
	LSStatus       int    `json:"ls_status,omitempty"`
	FencingToken   int64  `json:"fencing_token,omitempty"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	LeaseTTLSec    int    `json:"lease_ttl_sec,omitempty"`
	DispatchedAt   string `json:"dispatched_at,omitempty"`
}

type jobReservation struct {
	jobID            string
	isLS             bool
	isWorktree       bool
	reservedDispatch bool
	prevLastDispatch time.Time
	newLastDispatch  time.Time
	idemKey          string
	reservedIdem     bool
}

// New creates a Bridge bound to st and cfg. Zero-valued fields fall back to
// COORD_BRIDGE_* environment variables and then built-in defaults.
func New(st *store.Store, cfg Config) *Bridge {
	envDefaults := ConfigFromEnv()

	if strings.TrimSpace(cfg.ErgoBin) == "" {
		cfg.ErgoBin = DefaultWorkerBin()
	}
	targets := cfg.Targets
	if len(targets) == 0 {
		targets = envDefaults.Targets
	}
	targetSet := make(map[string]struct{}, len(targets))
	for _, t := range targets {
		k := strings.ToLower(strings.TrimSpace(t))
		if k != "" {
			targetSet[k] = struct{}{}
		}
	}

	httpTimeout := cfg.HTTPTimeout
	if httpTimeout <= 0 {
		httpTimeout = envDefaults.HTTPTimeout
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: httpTimeout}
	}

	hbInterval := cfg.HeartbeatInterval
	if hbInterval <= 0 {
		hbInterval = envDefaults.HeartbeatInterval
	}
	maxLegions := cfg.MaxLegions
	if maxLegions <= 0 {
		maxLegions = envDefaults.MaxLegions
	}
	maxWorktrees := cfg.MaxWorktrees
	if maxWorktrees <= 0 {
		maxWorktrees = envDefaults.MaxWorktrees
	}
	maxLSDispatches := cfg.MaxLSDispatches
	if maxLSDispatches <= 0 {
		maxLSDispatches = envDefaults.MaxLSDispatches
	}
	minDispatch := cfg.MinDispatchInterval
	if minDispatch <= 0 {
		minDispatch = envDefaults.MinDispatchInterval
	}
	printTimeout := cfg.PrintTimeout
	if printTimeout <= 0 {
		printTimeout = envDefaults.PrintTimeout
	}
	patchTimeout := cfg.PatchTimeout
	if patchTimeout <= 0 {
		patchTimeout = envDefaults.PatchTimeout
	}
	claimedBy := strings.TrimSpace(cfg.ClaimedBy)
	if claimedBy == "" {
		claimedBy = envDefaults.ClaimedBy
	}
	completeTool := strings.TrimSpace(cfg.CompleteTool)
	if completeTool == "" {
		completeTool = envDefaults.CompleteTool
	}
	if completeTool == "" {
		completeTool = defaultCompleteTool
	}
	branchPrefix := ""
	if strings.TrimSpace(cfg.BranchPrefix) != "" {
		if sanitized, err := sanitizePatchBranchPrefix(cfg.BranchPrefix); err == nil {
			branchPrefix = sanitized
		}
	} else if strings.TrimSpace(os.Getenv("COORD_BRIDGE_BRANCH_PREFIX")) != "" {
		branchPrefix = envDefaults.BranchPrefix
	}
	protectedPaths := cfg.ProtectedPaths
	if len(protectedPaths) == 0 {
		protectedPaths = envDefaults.ProtectedPaths
	}
	if len(protectedPaths) == 0 {
		protectedPaths = append([]string(nil), tier0ProtectedPaths...)
	}
	lsWatchMaxTTL := cfg.LSWatchMaxTTL
	if lsWatchMaxTTL <= 0 {
		lsWatchMaxTTL = envDefaults.LSWatchMaxTTL
	}
	lsIdleTimeout := cfg.LSIdleTimeout
	if lsIdleTimeout <= 0 {
		lsIdleTimeout = envDefaults.LSIdleTimeout
	}
	lsStartupGrace := cfg.LSStartupGrace
	if lsStartupGrace <= 0 {
		lsStartupGrace = defaultLSStartupGrace
	}

	extraKeys := cfg.ExtraEnvKeys
	if len(extraKeys) == 0 {
		extraKeys = envDefaults.ExtraEnvKeys
	}
	envAllow := make(map[string]struct{}, len(allowedEnvKeys)+len(extraKeys))
	for k := range allowedEnvKeys {
		envAllow[k] = struct{}{}
	}
	for _, rawKey := range extraKeys {
		k := strings.TrimSpace(rawKey)
		// COORD_SWARM_BOT, COORD_ROLE, and host SSH/git-ssh vars are hard invariants and cannot be passed through.
		if k == "" || k == "COORD_SWARM_BOT" || k == "COORD_ROLE" || k == "SSH_AUTH_SOCK" || k == "SSH_AGENT_PID" || k == "GIT_SSH_COMMAND" {
			continue
		}
		envAllow[k] = struct{}{}
	}

	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}

	execBaseCtx, execCancel := context.WithCancel(context.Background())
	watchBaseCtx, watchCancel := context.WithCancel(context.Background())

	return &Bridge{
		store:               st,
		cfg:                 cfg,
		targets:             targetSet,
		allowedEnv:          envAllow,
		client:              client,
		heartbeatInterval:   hbInterval,
		maxLegions:          maxLegions,
		maxWorktrees:        maxWorktrees,
		maxLSDispatches:     maxLSDispatches,
		minDispatchInterval: minDispatch,
		printTimeout:        printTimeout,
		patchTimeout:        patchTimeout,
		claimedBy:           claimedBy,
		completeTool:        completeTool,
		branchPrefix:        branchPrefix,
		protectedPaths:      protectedPaths,
		lsWatchMaxTTL:       lsWatchMaxTTL,
		lsIdleTimeout:       lsIdleTimeout,
		lsStartupGrace:      lsStartupGrace,
		nowFn:               nowFn,
		execBaseCtx:         execBaseCtx,
		execCancel:          execCancel,
		watchBaseCtx:        watchBaseCtx,
		watchCancel:         watchCancel,
		inflight:            make(map[string]bool),
		activeIdemKeys:      make(map[string]string),
		ticketSummons:       make(map[string]map[string]struct{}),
		watchers:            make(map[string]context.CancelFunc),
		watcherIDs:          make(map[string]uint64),
	}
}

// WaitExec waits for all active worker goroutines spawned by PollOnce to finish
// and returns any asynchronous execution/reporting errors recorded since the previous call.
func (b *Bridge) WaitExec() error {
	b.execWG.Wait()
	b.errMu.Lock()
	errs := b.asyncErrs
	b.asyncErrs = nil
	b.errMu.Unlock()
	return errors.Join(errs...)
}

// CancelWatchers cancels all detached LS conversation watchers without cancelling execution workers.
func (b *Bridge) CancelWatchers() {
	b.watchCancel()
}

// WaitWatchers blocks until all detached LS conversation watchers exit.
func (b *Bridge) WaitWatchers() {
	b.watchWG.Wait()
}

// ShutdownAndWait cancels both execution workers and LS watchers, waiting up to
// timeout for all goroutines to drain cleanly before store closure.
func (b *Bridge) ShutdownAndWait(timeout time.Duration) bool {
	b.execCancel()
	b.watchCancel()
	done := make(chan struct{})
	go func() {
		b.execWG.Wait()
		b.watchWG.Wait()
		close(done)
	}()
	if timeout <= 0 {
		<-done
		return true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

func (b *Bridge) recordAsyncErr(err error) {
	if err == nil {
		return
	}
	fmt.Fprintf(os.Stderr, "coord-broker bridge async error: %v\n", err)
	b.errMu.Lock()
	if len(b.asyncErrs) >= maxStoredAsyncErrors {
		copy(b.asyncErrs, b.asyncErrs[1:])
		b.asyncErrs[len(b.asyncErrs)-1] = err
	} else {
		b.asyncErrs = append(b.asyncErrs, err)
	}
	b.errMu.Unlock()
}

// PollOnce pulls up to 20 pending handoffs from Master mem-gw, atomically reserves
// local capacity before CAS claim, and dispatches accepted jobs into the async worker pool.
func (b *Bridge) PollOnce(ctx context.Context) (int, error) {
	masterURL := strings.TrimRight(strings.TrimSpace(b.cfg.MasterURL), "/")
	if masterURL == "" {
		return 0, errors.New("bridge: MasterURL is required")
	}

	b.loadActiveIdemKeys()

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
		if b.isInflight(job.ID) {
			continue
		}

		isRequeued := false
		if b.store != nil {
			if existing, getErr := b.store.GetHandoffJob(job.ID); getErr == nil {
				if !isRequeueAcceptable(existing, rjob.FencingToken) {
					continue
				}
				isRequeued = true
			}
		}

		var payload handoffPayload
		if err := json.Unmarshal(job.Payload, &payload); err != nil {
			n, rejErr := b.rejectPermanentValidationFailure(ctx, masterURL, rjob, fmt.Errorf("decode handoff payload %s: %w", job.ID, err))
			processed += n
			if rejErr != nil {
				reportErrs = append(reportErrs, rejErr)
			}
			continue
		}
		normalizeHandoffPayload(&payload)

		idemKey := firstNonEmpty(rjob.IdempotencyKey, payload.IdempotencyKey)
		if !isRequeued && idemKey != "" && b.isIdemKeyActive(idemKey, job.ID) {
			continue
		}

		mode := strings.ToLower(strings.TrimSpace(payload.Mode))
		taint := effectiveTaint(rjob.TaintLevel, payload.TaintLevel)
		if err := validateModeTaint(job.ID, mode, taint); err != nil {
			n, rejErr := b.rejectPermanentValidationFailure(ctx, masterURL, rjob, err)
			processed += n
			if rejErr != nil {
				reportErrs = append(reportErrs, rejErr)
			}
			continue
		}

		useHeadlessAgy := false
		if mode == "audit_only" {
			if _, ok := resolveExecutableAgyBin(b.cfg.AgyBin); !ok {
				retryErr := fmt.Errorf("bridge: no executable AgyBin configured for audit_only handoff %s; will retry when agy CLI is available", job.ID)
				fmt.Fprintf(os.Stderr, "%v\n", retryErr)
				reportErrs = append(reportErrs, retryErr)
				continue
			}
			useHeadlessAgy = true
		} else if strings.TrimSpace(b.cfg.LSAddress) == "" && (mode == "censor_review" || (mode == "patch_and_mr" && b.cfg.AllowHeadlessPatch)) {
			if _, ok := resolveExecutableAgyBin(b.cfg.AgyBin); !ok {
				retryErr := fmt.Errorf("bridge: LSAddress is empty and no executable AgyBin configured for %s handoff %s; will retry when Antigravity LS or agy CLI is available", mode, job.ID)
				fmt.Fprintf(os.Stderr, "%v\n", retryErr)
				reportErrs = append(reportErrs, retryErr)
				continue
			}
			useHeadlessAgy = true
		}

		isLS := (mode == "patch_and_mr" || mode == "censor_review") && !useHeadlessAgy && strings.TrimSpace(b.cfg.LSAddress) != ""
		isWorktree := mode == "patch_and_mr" && !isLS
		rateLimited := mode == "patch_and_mr"

		// Pre-claim atomic reservation of inflight, capacity slot, lastDispatch, and activeIdemKey.
		res, reserved := b.tryReserveForClaim(job.ID, idemKey, isRequeued, isLS, isWorktree, rateLimited)
		if !reserved {
			continue
		}

		if b.cfg.ClaimFn != nil {
			ok, claimErr := b.cfg.ClaimFn(ctx, job.ID)
			if claimErr != nil {
				b.rollbackReservation(res)
				reportErrs = append(reportErrs, fmt.Errorf("handoff %s local claim: %s", job.ID, b.redact(claimErr.Error())))
				continue
			}
			if !ok {
				b.rollbackReservation(res)
				continue
			}
		}

		claimRes, claimed, err := b.claimHandoff(ctx, masterURL, job.ID)
		if err != nil {
			b.rollbackReservation(res)
			reportErrs = append(reportErrs, fmt.Errorf("handoff %s claim: %s", job.ID, b.redact(err.Error())))
			continue
		}
		if !claimed {
			// HTTP 409 CAS conflict or paused: roll back reservations and skip cleanly.
			b.rollbackReservation(res)
			continue
		}
		fencingToken := claimRes.FencingToken
		if fencingToken <= 0 {
			fencingToken = rjob.FencingToken
		}
		leaseTTL := claimRes.LeaseTTL
		if leaseTTL <= 0 {
			leaseTTL = defaultLeaseTTL
		}

		if isRequeued {
			// Stop any stale LS watcher still tracking an older fencing token for this job.
			b.cancelLSWatcher(job.ID)
		}

		processed++
		b.execWG.Add(1)
		go func(rjob remoteHandoffJob, payload handoffPayload, res *jobReservation, fencingToken int64, leaseTTL time.Duration) {
			defer b.execWG.Done()

			jobCtx, cancelJob := context.WithCancel(ctx)
			stopAfter := context.AfterFunc(b.execBaseCtx, cancelJob)
			defer func() {
				stopAfter()
				cancelJob()
			}()

			handedOffToWatcher := false
			defer func() {
				b.mu.Lock()
				delete(b.inflight, res.jobID)
				b.mu.Unlock()
				if !handedOffToWatcher {
					if res.isLS {
						b.releaseLSSlot()
					} else {
						b.releaseSlot(res.isWorktree)
					}
					b.clearActiveIdemKey(res.idemKey, res.jobID)
				}
			}()

			reportFailed, revoked, watched, execErr := b.processJobWithLease(jobCtx, masterURL, rjob, payload, fencingToken, leaseTTL, res.isLS)
			handedOffToWatcher = watched
			if revoked {
				return
			}
			if execErr != nil {
				if reportFailed {
					b.recordAsyncErr(fmt.Errorf("handoff %s: %s", rjob.ID, b.redact(execErr.Error())))
				} else {
					redactedErr := b.redact(execErr.Error())
					failRes := mustMarshalJSON(errorResultPayload{Error: redactedErr, FencingToken: fencingToken})
					b.recordAndCompleteFailure(jobCtx, masterURL, rjob.HandoffJob, fencingToken, failRes, redactedErr)
				}
			}
		}(rjob, payload, res, fencingToken, leaseTTL)
	}
	return processed, errors.Join(reportErrs...)
}

func isRequeueAcceptable(existing model.HandoffJob, remoteToken int64) bool {
	switch existing.Status {
	case "running", "revoked", "heartbeat_lost", "report_failed", "dispatched":
	default:
		return false
	}
	if remoteToken <= 0 {
		return false
	}
	var prev struct {
		FencingToken int64 `json:"fencing_token"`
	}
	_ = json.Unmarshal(existing.Result, &prev)
	return remoteToken > prev.FencingToken
}

func (b *Bridge) rejectPermanentValidationFailure(ctx context.Context, masterURL string, rjob remoteHandoffJob, reasonErr error) (int, error) {
	job := rjob.HandoffJob

	b.mu.Lock()
	if b.inflight[job.ID] {
		b.mu.Unlock()
		return 0, nil
	}
	b.inflight[job.ID] = true
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		delete(b.inflight, job.ID)
		b.mu.Unlock()
	}()

	claimRes, claimed, claimErr := b.claimHandoff(ctx, masterURL, job.ID)
	if claimErr != nil {
		return 0, fmt.Errorf("handoff %s claim: %s", job.ID, b.redact(claimErr.Error()))
	}
	if !claimed {
		// HTTP 409 or paused: skip cleanly so Master/other worker retains ownership.
		return 0, nil
	}

	fencingToken := claimRes.FencingToken
	if fencingToken <= 0 {
		fencingToken = rjob.FencingToken
	}

	redactedErr := b.redact(reasonErr.Error())
	failRes := mustMarshalJSON(errorResultPayload{
		Error:        redactedErr,
		FencingToken: fencingToken,
	})

	var lastErr error
	for attempt := 0; attempt < permanentFailRetryAttempts; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(attempt) * 50 * time.Millisecond
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				lastErr = ctx.Err()
				attempt = permanentFailRetryAttempts
				continue
			case <-timer.C:
			}
		}
		err := b.completeHandoff(ctx, masterURL, job.ID, completeHandoffRequest{
			Summary:      redactedErr,
			Status:       "failed",
			FencingToken: fencingToken,
		})
		if err == nil {
			job.Status = "failed"
			job.Result = failRes
			job.UpdatedAt = b.nowFn()
			if b.store != nil {
				_ = b.store.UpsertHandoffJob(job)
			}
			return 1, nil
		}
		if errors.Is(err, errHandoffRevoked) {
			job.Status = revokedLocalStatus(err)
			job.Result = failRes
			job.UpdatedAt = b.nowFn()
			if b.store != nil {
				_ = b.store.UpsertHandoffJob(job)
			}
			return 1, nil
		}
		lastErr = err
	}

	// Still failing after retries: persist report_failed so requeue with bumped fencing_token retries it.
	job.Status = "report_failed"
	job.Result = failRes
	job.UpdatedAt = b.nowFn()
	if b.store != nil {
		_ = b.store.UpsertHandoffJob(job)
	}
	return 1, fmt.Errorf("handoff %s permanent validation report failed: %s", job.ID, b.redact(lastErr.Error()))
}

func (b *Bridge) recordAndCompleteFailure(ctx context.Context, masterURL string, job model.HandoffJob, fencingToken int64, failRes json.RawMessage, summary string) {
	err := b.completeHandoff(ctx, masterURL, job.ID, completeHandoffRequest{
		Summary:      summary,
		Status:       "failed",
		FencingToken: fencingToken,
	})
	if errors.Is(err, errHandoffRevoked) {
		job.Status = revokedLocalStatus(err)
	} else if err != nil {
		job.Status = "report_failed"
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

func (b *Bridge) claimHandoff(ctx context.Context, masterURL, id string) (claimResult, bool, error) {
	endpoint := fmt.Sprintf("%s/v1/mem-gw/handoffs/%s/claim", masterURL, url.PathEscape(id))
	data, err := json.Marshal(claimHandoffRequest{ClaimedBy: b.claimedBy})
	if err != nil {
		return claimResult{}, false, fmt.Errorf("marshal claim handoff: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return claimResult{}, false, fmt.Errorf("build claim handoff request: %s", b.redact(err.Error()))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if tok := strings.TrimSpace(b.cfg.AuthToken); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := b.client.Do(req)
	if err != nil {
		return claimResult{}, false, fmt.Errorf("claim handoff failed: %s", b.redact(err.Error()))
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return claimResult{}, false, fmt.Errorf("read claim handoff response: %s", b.redact(err.Error()))
	}
	if resp.StatusCode == http.StatusConflict || resp.StatusCode == http.StatusLocked {
		return claimResult{}, false, nil
	}
	if (resp.StatusCode == http.StatusPreconditionFailed || resp.StatusCode == http.StatusServiceUnavailable) &&
		strings.Contains(strings.ToLower(string(body)), "paused") {
		return claimResult{}, false, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return claimResult{}, false, fmt.Errorf("claim handoff HTTP %d: %s", resp.StatusCode, b.redact(strings.TrimSpace(string(body))))
	}
	var parsed claimHandoffResponse
	if len(bytes.TrimSpace(body)) > 0 {
		_ = json.Unmarshal(body, &parsed)
	}
	token := parsed.Handoff.FencingToken
	if token <= 0 {
		token = parsed.FencingToken
	}
	leaseTTL := defaultLeaseTTL
	if parsed.LeaseTTLSec > 0 {
		leaseTTL = time.Duration(parsed.LeaseTTLSec) * time.Second
	} else if parsed.Handoff.LeaseTTLSec > 0 {
		leaseTTL = time.Duration(parsed.Handoff.LeaseTTLSec) * time.Second
	}
	return claimResult{FencingToken: token, LeaseTTL: leaseTTL}, true, nil
}

func (b *Bridge) sendHeartbeat(ctx context.Context, masterURL, id string, fencingToken int64) error {
	return b.sendHeartbeatWithNote(ctx, masterURL, id, fencingToken, "")
}

func (b *Bridge) sendHeartbeatWithNote(ctx context.Context, masterURL, id string, fencingToken int64, progressNote string) error {
	hbCtx, cancel := context.WithTimeout(ctx, heartbeatRequestTimeout)
	defer cancel()

	endpoint := fmt.Sprintf("%s/v1/mem-gw/handoffs/%s/heartbeat", masterURL, url.PathEscape(id))
	data, err := json.Marshal(heartbeatHandoffRequest{
		FencingToken: fencingToken,
		ProgressNote: strings.TrimSpace(progressNote),
	})
	if err != nil {
		return fmt.Errorf("marshal heartbeat: %w", err)
	}
	req, err := http.NewRequestWithContext(hbCtx, http.MethodPost, endpoint, bytes.NewReader(data))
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
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))

	if resp.StatusCode == http.StatusConflict {
		if strings.Contains(strings.ToLower(string(body)), "completed") {
			return errHandoffCompletedRemote
		}
		return errHandoffRevoked
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("heartbeat HTTP %d", resp.StatusCode)
	}
	return nil
}

func leaseAbortCutoff(leaseTTL time.Duration) time.Duration {
	if leaseTTL <= 0 {
		leaseTTL = defaultLeaseTTL
	}
	cutoff := time.Duration(float64(leaseTTL) * leaseAbortFraction)
	if cutoff <= 0 {
		cutoff = time.Second
	}
	return cutoff
}

func revokedLocalStatus(err error) string {
	if errors.Is(err, errHandoffCompletedRemote) {
		return "completed"
	}
	return "revoked"
}

func (b *Bridge) startHeartbeatLoop(parentCtx context.Context, masterURL, id string, fencingToken int64, leaseTTL time.Duration) (context.Context, *atomic.Bool, *atomic.Bool, func()) {
	execCtx, cancelExec := context.WithCancel(parentCtx)
	var (
		revoked       atomic.Bool
		heartbeatLost atomic.Bool
	)
	abortCutoff := leaseAbortCutoff(leaseTTL)
	lastHeartbeatOK := b.nowFn()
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
				err := b.sendHeartbeat(execCtx, masterURL, id, fencingToken)
				if err == nil {
					lastHeartbeatOK = b.nowFn()
					continue
				}
				if errors.Is(err, errHandoffRevoked) {
					revoked.Store(true)
					cancelExec()
					return
				}
				sinceOK := b.nowFn().Sub(lastHeartbeatOK)
				fmt.Fprintf(os.Stderr, "coord-broker bridge heartbeat_error handoff_id=%s fencing_token=%d elapsed_since_ok=%s cutoff=%s err=%s\n",
					id, fencingToken, sinceOK.Round(time.Second), abortCutoff, b.redact(err.Error()))
				if sinceOK >= abortCutoff {
					heartbeatLost.Store(true)
					fmt.Fprintf(os.Stderr, "coord-broker bridge heartbeat_abort handoff_id=%s fencing_token=%d elapsed_since_ok=%s cutoff=%s\n",
						id, fencingToken, sinceOK.Round(time.Second), abortCutoff)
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
	return execCtx, &revoked, &heartbeatLost, stop
}

func (b *Bridge) processJob(ctx context.Context, masterURL string, rjob remoteHandoffJob, payload handoffPayload, fencingToken int64) (reportFailed bool, revoked bool, err error) {
	reportFailed, revoked, _, err = b.processJobWithLease(ctx, masterURL, rjob, payload, fencingToken, defaultLeaseTTL, false)
	return reportFailed, revoked, err
}

func (b *Bridge) processJobWithLease(ctx context.Context, masterURL string, rjob remoteHandoffJob, payload handoffPayload, fencingToken int64, leaseTTL time.Duration, lsSlotReserved bool) (reportFailed bool, revoked bool, handedOffToWatcher bool, err error) {
	job := rjob.HandoffJob

	if payload.SpawnDepth > maxSpawnDepth {
		return false, false, false, fmt.Errorf("handoff %s rejected: spawn_depth %d exceeds maxSpawnDepth %d", job.ID, payload.SpawnDepth, maxSpawnDepth)
	}

	mode := strings.ToLower(strings.TrimSpace(payload.Mode))
	taint := effectiveTaint(rjob.TaintLevel, payload.TaintLevel)
	taintBadge := externalTaintBadge(taint, payload)
	if err := validateModeTaint(job.ID, mode, taint); err != nil {
		return false, false, false, err
	}
	useHeadlessAgy := false
	if mode == "audit_only" {
		if _, ok := resolveExecutableAgyBin(b.cfg.AgyBin); !ok {
			retryErr := fmt.Errorf("bridge: no executable AgyBin configured for audit_only handoff %s; will retry when agy CLI is available", job.ID)
			fmt.Fprintf(os.Stderr, "%v\n", retryErr)
			return true, false, false, retryErr
		}
		useHeadlessAgy = true
	} else if strings.TrimSpace(b.cfg.LSAddress) == "" && (mode == "censor_review" || (mode == "patch_and_mr" && b.cfg.AllowHeadlessPatch)) {
		if _, ok := resolveExecutableAgyBin(b.cfg.AgyBin); !ok {
			retryErr := fmt.Errorf("bridge: LSAddress is empty and no executable AgyBin configured for %s handoff %s; will retry when Antigravity LS or agy CLI is available", mode, job.ID)
			fmt.Fprintf(os.Stderr, "%v\n", retryErr)
			return true, false, false, retryErr
		}
		useHeadlessAgy = true
	}

	ticketID := firstNonEmpty(rjob.TicketID, payload.TicketID)
	if mode == "patch_and_mr" && ticketID != "" && !b.consumeTicketSummon(ticketID, job.ID) {
		return false, false, false, fmt.Errorf("handoff %s rejected: ticket %q exceeds maxAutoSummonsPerTicket %d", job.ID, ticketID, maxAutoSummonsPerTicket)
	}

	if err := validatePayloadPaths(payload); err != nil {
		return false, false, false, fmt.Errorf("handoff %s rejected: %w", job.ID, err)
	}

	idemKey := firstNonEmpty(rjob.IdempotencyKey, payload.IdempotencyKey)
	job.Status = "running"
	job.Result = mustMarshalJSON(runningResultPayload{
		Mode:           mode,
		FencingToken:   fencingToken,
		IdempotencyKey: idemKey,
	})
	job.UpdatedAt = b.nowFn()
	if b.store != nil {
		if err := b.store.UpsertHandoffJob(job); err != nil {
			return false, false, false, fmt.Errorf("record running handoff %s: %w", job.ID, err)
		}
	}

	execCtx, revokedFlag, heartbeatLostFlag, stopHB := b.startHeartbeatLoop(ctx, masterURL, job.ID, fencingToken, leaseTTL)
	var (
		resJSON         json.RawMessage
		localSessionID  string
		headlessSummary string
		headlessMRURL   string
		headlessSHA     string
	)
	switch mode {
	case "audit_only":
		resJSON, headlessSummary, err = b.runHeadlessAuditOnly(execCtx, job, payload, fencingToken, taintBadge)
	case "patch_and_mr":
		if useHeadlessAgy {
			resJSON, headlessSummary, headlessMRURL, headlessSHA, err = b.runHeadlessPatchAndMRWithBadge(execCtx, job, payload, fencingToken, taintBadge)
		} else {
			localSessionID, resJSON, err = b.runPatchAndMRWithBadge(execCtx, job, payload, fencingToken, taintBadge)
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

	if heartbeatLostFlag.Load() {
		job.Status = "revoked"
		job.Result = mustMarshalJSON(errorResultPayload{
			Error:        "heartbeat_lost",
			FencingToken: fencingToken,
		})
		job.LocalSessionID = localSessionID
		job.UpdatedAt = b.nowFn()
		if b.store != nil {
			_ = b.store.UpsertHandoffJob(job)
		}
		return false, true, false, nil
	}
	if revokedFlag.Load() {
		job.Status = "revoked"
		job.Result = attachResultMeta(job.Result, fencingToken, "")
		job.LocalSessionID = localSessionID
		job.UpdatedAt = b.nowFn()
		if b.store != nil {
			_ = b.store.UpsertHandoffJob(job)
		}
		return false, true, false, nil
	}
	if err != nil {
		return false, false, false, err
	}

	redactedRes := json.RawMessage(b.redact(string(resJSON)))
	// Non-headless LS dispatches (both patch_and_mr and censor_review) remain 'sent' on Master
	// and 'dispatched' locally while the Antigravity session completes via the configured complete tool.
	if (mode == "censor_review" || mode == "patch_and_mr") && !useHeadlessAgy {
		var disp dispatchResultPayload
		_ = json.Unmarshal(redactedRes, &disp)
		disp.Mode = mode
		disp.LocalSessionID = localSessionID
		disp.FencingToken = fencingToken
		disp.IdempotencyKey = idemKey
		disp.LeaseTTLSec = int(leaseTTL / time.Second)
		dispatchedAt := b.nowFn()
		disp.DispatchedAt = dispatchedAt.Format(time.RFC3339)
		if updated, merr := json.Marshal(disp); merr == nil {
			redactedRes = updated
		}
		if taintBadge != "" {
			redactedRes = attachResultMetaWithBadge(redactedRes, fencingToken, idemKey, taintBadge)
		}
		job.Status = "dispatched"
		job.Result = redactedRes
		job.LocalSessionID = localSessionID
		job.UpdatedAt = dispatchedAt
		if b.store != nil {
			if err := b.store.UpsertHandoffJob(job); err != nil {
				return false, false, false, fmt.Errorf("persist dispatched handoff %s: %w", job.ID, err)
			}
		}
		if strings.TrimSpace(localSessionID) != "" {
			if !lsSlotReserved {
				// Direct processJob invocation (outside PollOnce): account for watcher slot before starting.
				b.mu.Lock()
				b.activeLSDispatches++
				b.mu.Unlock()
			}
			b.startLSWatcher(lsWatcherParams{
				masterURL:      masterURL,
				job:            job,
				localSessionID: localSessionID,
				fencingToken:   fencingToken,
				idemKey:        idemKey,
				leaseTTL:       leaseTTL,
				startedAt:      dispatchedAt,
			})
			return false, false, true, nil
		}
		return false, false, false, nil
	}

	summary := buildCompletionSummary(mode, localSessionID, redactedRes)
	if useHeadlessAgy && strings.TrimSpace(headlessSummary) != "" {
		summary = b.redact(headlessSummary)
	}
	if gateErr := validateCompletionOutput(mode, string(redactedRes), summary); gateErr != nil {
		return false, false, false, gateErr
	}
	if taintBadge != "" && !strings.Contains(summary, taintBadge) {
		summary = truncateSummary(taintBadge + " " + summary)
	}
	completeErr := b.completeHandoff(ctx, masterURL, job.ID, completeHandoffRequest{
		Summary:        summary,
		MRURL:          headlessMRURL,
		CommitSHA:      headlessSHA,
		Status:         "completed",
		FencingToken:   fencingToken,
		LocalSessionID: localSessionID,
	})
	job.Result = attachResultMetaWithBadge(redactedRes, fencingToken, "", taintBadge)
	job.LocalSessionID = localSessionID
	job.UpdatedAt = b.nowFn()
	if errors.Is(completeErr, errHandoffRevoked) {
		job.Status = revokedLocalStatus(completeErr)
		if b.store != nil {
			_ = b.store.UpsertHandoffJob(job)
		}
		return false, true, false, nil
	}
	if completeErr != nil {
		job.Status = "report_failed"
		if b.store != nil {
			_ = b.store.UpsertHandoffJob(job)
		}
		return true, false, false, completeErr
	}

	job.Status = "completed"
	if b.store != nil {
		if err := b.store.UpsertHandoffJob(job); err != nil {
			return false, false, false, fmt.Errorf("persist completed handoff %s: %w", job.ID, err)
		}
	}
	return false, false, false, nil
}

func (b *Bridge) runPatchAndMR(ctx context.Context, job model.HandoffJob, payload handoffPayload, fencingToken int64) (string, json.RawMessage, error) {
	return b.runPatchAndMRWithBadge(ctx, job, payload, fencingToken, externalTaintBadge(payload.TaintLevel, payload))
}

func (b *Bridge) runPatchAndMRWithBadge(ctx context.Context, job model.HandoffJob, payload handoffPayload, fencingToken int64, taintBadge string) (string, json.RawMessage, error) {
	branchPrefix, err := resolvePatchBranchPrefix(payload.BranchPrefix, b.branchPrefix)
	if err != nil {
		return "", nil, fmt.Errorf("patch_and_mr rejected (%w)", err)
	}
	title := strings.TrimSpace(payload.Title)
	if title == "" {
		title = fmt.Sprintf("Handoff %s", job.ID)
	}
	prompt := buildPatchAndMRPromptWithOptions(job, payload, fencingToken, b.completeTool, b.protectedPaths, taintBadge, branchPrefix)

	var (
		isolatedWT string
		wtBranch   string
		cleanupWT  func()
	)
	if wtDir, branch, cleanup, ok := prepareIsolatedBranchWorktree(ctx, payload.RepoRoot, job.ID, branchPrefix); ok {
		isolatedWT = wtDir
		wtBranch = branch
		cleanupWT = cleanup
		if berr := verifyWorktreePatchBranchWithPrefix(ctx, isolatedWT, branchPrefix); berr != nil {
			cleanupWT()
			return "", nil, fmt.Errorf("patch_and_mr rejected (%w)", berr)
		}
		prompt += fmt.Sprintf("\n\nIsolated worktree: %s (checked out on branch `%s`)\nPass this exact path as `worktree_path` to `coord_register_session` and commit/push on `%s`.\n", isolatedWT, wtBranch, wtBranch)
	}

	localID, resJSON, err := b.dispatchLSConversation(
		ctx,
		"patch_and_mr",
		title,
		[]string{"coord:handoff", "coord:idem:" + job.ID},
		prompt,
	)
	if err != nil {
		if cleanupWT != nil {
			cleanupWT()
		}
		return localID, resJSON, err
	}
	if isolatedWT != "" {
		var disp dispatchResultPayload
		if uerr := json.Unmarshal(resJSON, &disp); uerr == nil {
			disp.WorktreePath = isolatedWT
			if updated, merr := json.Marshal(disp); merr == nil {
				resJSON = updated
			}
		}
	}
	return localID, resJSON, nil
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
	repoDir, err := validateAuditRepoRoot(ctx, payload.RepoRoot)
	if err != nil {
		return nil, "", fmt.Errorf("bridge: censor_review %w", err)
	}
	agyPath, ok := resolveExecutableAgyBin(b.cfg.AgyBin)
	if !ok {
		return nil, "", fmt.Errorf("bridge: no executable AgyBin configured for censor_review handoff %s", job.ID)
	}

	useServer := ensureWarmAgyServer(ctx, agyPath)
	prompt := buildHeadlessCensorReviewPrompt(job, payload, fencingToken)
	cmd := exec.CommandContext(ctx, agyPath, buildHeadlessCensorArgsWithTimeout(prompt, useServer, b.printTimeout)...)
	cmd.Env = b.scrubbedEnvWithRole(os.Environ(), "breaker")
	configureProcessGroup(cmd)
	if repoDir != "" {
		cmd.Dir = repoDir
	}

	stdout := &limitedBuffer{max: maxAgyOutputBytes}
	stderr := &limitedBuffer{max: maxAgyOutputBytes}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	defer func() {
		b.markHeadlessSessionDone("", extractAgyConversationID(stdout.String(), stderr.String()), job.LocalSessionID)
	}()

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
	if cerr := validateCompletionOutput("censor_review", redactedOut, summary); cerr != nil {
		return nil, "", cerr
	}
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
	lsAddr := normalizeLSAddress(b.cfg.LSAddress)
	if lsAddr == "" {
		return "", nil, fmt.Errorf("bridge: LSAddress is required for %s handoffs", mode)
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
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))

	if resp.StatusCode == http.StatusConflict {
		if strings.Contains(strings.ToLower(string(respBody)), "completed") {
			return errHandoffCompletedRemote
		}
		return errHandoffRevoked
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("complete handoff HTTP %d", resp.StatusCode)
	}
	return nil
}

func (b *Bridge) loadActiveIdemKeys() {
	b.mu.Lock()
	if b.idemLoaded || b.store == nil {
		b.idemLoaded = true
		b.mu.Unlock()
		return
	}
	b.idemLoaded = true
	b.mu.Unlock()

	jobs, err := b.store.ListHandoffJobsByStatuses([]string{"running", "dispatched"})
	if err != nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, j := range jobs {
		var p handoffPayload
		_ = json.Unmarshal(j.Payload, &p)
		var r struct {
			IdempotencyKey string `json:"idempotency_key"`
		}
		_ = json.Unmarshal(j.Result, &r)
		if k := firstNonEmpty(r.IdempotencyKey, p.IdempotencyKey); k != "" {
			if _, exists := b.activeIdemKeys[k]; !exists {
				b.activeIdemKeys[k] = j.ID
			}
		}
	}
}

func (b *Bridge) isInflight(jobID string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.inflight[jobID]
}

func (b *Bridge) isIdemKeyActive(key, selfJobID string) bool {
	k := strings.TrimSpace(key)
	if k == "" {
		return false
	}
	b.mu.Lock()
	owner, ok := b.activeIdemKeys[k]
	b.mu.Unlock()
	if ok && owner != selfJobID {
		return true
	}
	if b.store != nil {
		dbOwner, found, err := b.store.FindActiveHandoffByIdempotencyKey(k)
		if err == nil && found && dbOwner != selfJobID {
			return true
		}
	}
	return false
}

func (b *Bridge) clearActiveIdemKey(key, jobID string) {
	k := strings.TrimSpace(key)
	if k == "" {
		return
	}
	b.mu.Lock()
	if b.activeIdemKeys[k] == jobID {
		delete(b.activeIdemKeys, k)
	}
	b.mu.Unlock()
}

func (b *Bridge) tryReserveForClaim(jobID, idemKey string, isRequeued, isLS, isWorktree, rateLimited bool) (*jobReservation, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.inflight[jobID] {
		return nil, false
	}
	k := strings.TrimSpace(idemKey)
	if !isRequeued && k != "" {
		if owner, ok := b.activeIdemKeys[k]; ok && owner != jobID {
			return nil, false
		}
	}
	now := b.nowFn()
	if rateLimited && !b.lastDispatch.IsZero() && now.Sub(b.lastDispatch) < b.minDispatchInterval {
		return nil, false
	}
	if isLS {
		if b.activeLSDispatches >= b.maxLSDispatches {
			return nil, false
		}
	} else {
		if b.activeLegions >= b.maxLegions {
			return nil, false
		}
		if isWorktree && b.activeWorktrees >= b.maxWorktrees {
			return nil, false
		}
	}

	res := &jobReservation{
		jobID:      jobID,
		isLS:       isLS,
		isWorktree: isWorktree,
		idemKey:    k,
	}
	b.inflight[jobID] = true
	if isLS {
		b.activeLSDispatches++
	} else {
		b.activeLegions++
		if isWorktree {
			b.activeWorktrees++
		}
	}
	if rateLimited {
		res.reservedDispatch = true
		res.prevLastDispatch = b.lastDispatch
		res.newLastDispatch = now
		b.lastDispatch = now
	}
	if k != "" {
		b.activeIdemKeys[k] = jobID
		res.reservedIdem = true
	}
	return res, true
}

func (b *Bridge) rollbackReservation(res *jobReservation) {
	if res == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.inflight, res.jobID)
	if res.isLS {
		if b.activeLSDispatches > 0 {
			b.activeLSDispatches--
		}
	} else {
		if b.activeLegions > 0 {
			b.activeLegions--
		}
		if res.isWorktree && b.activeWorktrees > 0 {
			b.activeWorktrees--
		}
	}
	if res.reservedDispatch && b.lastDispatch.Equal(res.newLastDispatch) {
		b.lastDispatch = res.prevLastDispatch
	}
	if res.reservedIdem && b.activeIdemKeys[res.idemKey] == res.jobID {
		delete(b.activeIdemKeys, res.idemKey)
	}
}

func (b *Bridge) consumeTicketSummon(ticketID, jobID string) bool {
	t := strings.TrimSpace(ticketID)
	if t == "" {
		return true
	}
	if b.store != nil {
		dbCount, err := b.store.CountPatchAndMRTicketSummons(t, jobID)
		if err == nil && dbCount >= maxAutoSummonsPerTicket {
			return false
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	set := b.ticketSummons[t]
	otherCount := 0
	for existingID := range set {
		if existingID != jobID {
			otherCount++
		}
	}
	if otherCount >= maxAutoSummonsPerTicket {
		return false
	}
	if set == nil {
		set = make(map[string]struct{})
		b.ticketSummons[t] = set
	}
	set[jobID] = struct{}{}
	return true
}

func (b *Bridge) tryReserveSlot(isWorktree bool) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.activeLegions >= b.maxLegions {
		return false
	}
	if isWorktree && b.activeWorktrees >= b.maxWorktrees {
		return false
	}
	b.activeLegions++
	if isWorktree {
		b.activeWorktrees++
	}
	return true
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

func (b *Bridge) tryReserveLSSlot() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.activeLSDispatches >= b.maxLSDispatches {
		return false
	}
	b.activeLSDispatches++
	return true
}

func (b *Bridge) releaseLSSlot() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.activeLSDispatches > 0 {
		b.activeLSDispatches--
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
	if strings.TrimSpace(payload.BranchPrefix) != "" {
		if _, err := sanitizePatchBranchPrefix(payload.BranchPrefix); err != nil {
			return err
		}
	}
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
	return scrubbedEnvWithAllowlist(base, allowedEnvKeys, "maker")
}

func scrubbedEnvWithRole(base []string, role string) []string {
	return scrubbedEnvWithAllowlist(base, allowedEnvKeys, role)
}

func (b *Bridge) scrubbedEnvWithRole(base []string, role string) []string {
	allow := b.allowedEnv
	if len(allow) == 0 {
		allow = allowedEnvKeys
	}
	return scrubbedEnvWithAllowlist(base, allow, role)
}

var externalTaintForbiddenEnvKeys = map[string]struct{}{
	"GLAB_TOKEN":              {},
	"GH_TOKEN":                {},
	"GITLAB_TOKEN":            {},
	"GITHUB_TOKEN":            {},
	"GITLAB_PRIVATE_TOKEN":    {},
	"ANTIGRAVITY_GITLAB_TOKEN": {},
	"SSH_AUTH_SOCK":           {},
	"SSH_AGENT_PID":           {},
	"GIT_SSH_COMMAND":         {},
	"GIT_CONFIG_NOSYSTEM":     {},
	"GIT_TERMINAL_PROMPT":     {},
}

func (b *Bridge) scrubbedEnvForPatch(base []string, role string, externalTaint bool) []string {
	allow := b.allowedEnv
	if len(allow) == 0 {
		allow = allowedEnvKeys
	}
	if !externalTaint {
		return scrubbedEnvWithAllowlist(base, allow, role)
	}
	filteredAllow := make(map[string]struct{}, len(allow))
	for k := range allow {
		if _, blocked := externalTaintForbiddenEnvKeys[k]; blocked {
			continue
		}
		filteredAllow[k] = struct{}{}
	}
	out := scrubbedEnvWithAllowlist(base, filteredAllow, role)
	hasGitConfigGlobal := false
	for _, entry := range out {
		k, v, ok := strings.Cut(entry, "=")
		if ok && k == "GIT_CONFIG_GLOBAL" && strings.TrimSpace(v) != "" {
			hasGitConfigGlobal = true
			break
		}
	}
	out = append(out, "GIT_CONFIG_NOSYSTEM=1", "GIT_TERMINAL_PROMPT=0")
	if !hasGitConfigGlobal {
		out = append(out, "GIT_CONFIG_GLOBAL=/dev/null")
	}
	return out
}

func isExternalTaintLevel(taint string) bool {
	switch strings.ToLower(strings.TrimSpace(taint)) {
	case taintCustomerUser, taintUntrustedExternal:
		return true
	default:
		return false
	}
}

func scrubbedEnvWithAllowlist(base []string, allow map[string]struct{}, role string) []string {
	out := make([]string, 0, len(allow)+2)
	for _, entry := range base {
		k, _, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if k == "COORD_SWARM_BOT" || k == "COORD_ROLE" || k == "SSH_AUTH_SOCK" || k == "SSH_AGENT_PID" || k == "GIT_SSH_COMMAND" {
			continue
		}
		if _, ok := allow[k]; !ok {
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
	case taintTrustedMaster, taintTrustedOperator, taintTrustedInternal:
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

func validateModeTaint(jobID, mode, taint string) error {
	m := strings.ToLower(strings.TrimSpace(mode))
	t := strings.ToLower(strings.TrimSpace(taint))
	switch m {
	case "audit_only":
		switch t {
		case "", taintTrustedMaster, taintTrustedOperator, taintTrustedInternal, taintCustomerUser, taintUntrustedExternal:
			return nil
		default:
			return fmt.Errorf("handoff %s rejected: %s requires known taint_level (got %q)", jobID, m, taint)
		}
	case "censor_review":
		if t != taintTrustedMaster {
			return fmt.Errorf("handoff %s rejected: %s requires taint_level=%q (got %q)", jobID, m, taintTrustedMaster, taint)
		}
		return nil
	case "patch_and_mr":
		// Single-Last-Line security model: allow known external taint levels
		// (customer_user, untrusted_external) alongside trusted_master while
		// preserving transparent [external-taint: ...] provenance and enforcing
		// physical boundaries (coord-auto/* or configured non-main branch, scrubbedEnv, human MR gate).
		// Fail closed on missing or unknown taint labels.
		switch t {
		case taintTrustedMaster, taintCustomerUser, taintUntrustedExternal:
			return nil
		default:
			return fmt.Errorf("handoff %s rejected: %s requires known taint_level (got %q)", jobID, m, taint)
		}
	default:
		return fmt.Errorf("handoff %s rejected: unsupported handoff mode %q", jobID, mode)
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

func mustMarshalJSON(v any) json.RawMessage {
	data, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return json.RawMessage(data)
}

func attachResultMeta(raw json.RawMessage, fencingToken int64, idemKey string) json.RawMessage {
	return attachResultMetaWithBadge(raw, fencingToken, idemKey, "")
}

func attachResultMetaWithBadge(raw json.RawMessage, fencingToken int64, idemKey, taintBadge string) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &obj); err == nil && obj != nil {
			if fencingToken > 0 {
				obj["fencing_token"] = json.RawMessage(strconv.FormatInt(fencingToken, 10))
			}
			if k := strings.TrimSpace(idemKey); k != "" {
				if _, exists := obj["idempotency_key"]; !exists {
					if enc, merr := json.Marshal(k); merr == nil {
						obj["idempotency_key"] = enc
					}
				}
			}
			if badge := strings.TrimSpace(taintBadge); badge != "" {
				if enc, merr := json.Marshal(badge); merr == nil {
					obj["taint_badge"] = enc
				}
			}
			if updated, merr := json.Marshal(obj); merr == nil {
				return updated
			}
		}
	}
	return mustMarshalJSON(runningResultPayload{
		FencingToken:   fencingToken,
		IdempotencyKey: strings.TrimSpace(idemKey),
	})
}

func externalTaintBadge(taint string, payload handoffPayload) string {
	t := strings.ToLower(strings.TrimSpace(taint))
	trig := strings.TrimSpace(payload.Trigger)
	fbID := strings.TrimSpace(payload.FeedbackID)
	origin := strings.TrimSpace(payload.Origin)
	trigLower := strings.ToLower(trig)
	originLower := strings.ToLower(origin)
	isExternalTaint := t != "" && t != taintTrustedMaster && t != taintTrustedOperator && t != taintTrustedInternal
	isExternalTrigger := strings.Contains(trigLower, "customer") ||
		strings.Contains(trigLower, "external") ||
		strings.Contains(originLower, "customer") ||
		strings.Contains(originLower, "external") ||
		fbID != ""
	if !isExternalTaint && !isExternalTrigger {
		return ""
	}
	parts := make([]string, 0, 4)
	if t != "" {
		parts = append(parts, "taint="+t)
	} else {
		parts = append(parts, "taint=external")
	}
	if origin != "" {
		parts = append(parts, "origin="+origin)
	}
	if trig != "" {
		parts = append(parts, "trigger="+trig)
	}
	if fbID != "" {
		parts = append(parts, "feedback_id="+fbID)
	}
	return "[external-taint: " + strings.Join(parts, " ") + "]"
}

func buildCompletionSummary(mode, localSessionID string, redactedRes json.RawMessage) string {
	if mode == "patch_and_mr" && localSessionID != "" {
		return "dispatched Antigravity session " + localSessionID
	}
	s := strings.TrimSpace(string(redactedRes))
	if s == "" {
		return "handoff completed"
	}
	return truncateSummary(s)
}

func buildPatchAndMRPrompt(job model.HandoffJob, payload handoffPayload, fencingToken int64) string {
	return buildPatchAndMRPromptWithPolicy(job, payload, fencingToken, defaultCompleteTool, tier0ProtectedPaths)
}

func buildPatchAndMRPromptWithPolicy(job model.HandoffJob, payload handoffPayload, fencingToken int64, completeTool string, protectedPaths []string) string {
	return buildPatchAndMRPromptWithPolicyAndBadge(job, payload, fencingToken, completeTool, protectedPaths, externalTaintBadge(payload.TaintLevel, payload))
}

func buildPatchAndMRPromptWithPolicyAndBadge(job model.HandoffJob, payload handoffPayload, fencingToken int64, completeTool string, protectedPaths []string, taintBadge string) string {
	return buildPatchAndMRPromptWithOptions(job, payload, fencingToken, completeTool, protectedPaths, taintBadge, "")
}

func buildPatchAndMRPromptWithOptions(job model.HandoffJob, payload handoffPayload, fencingToken int64, completeTool string, protectedPaths []string, taintBadge, configuredBranchPrefix string) string {
	toolName := strings.TrimSpace(completeTool)
	if toolName == "" {
		toolName = defaultCompleteTool
	}
	if len(protectedPaths) == 0 {
		protectedPaths = tier0ProtectedPaths
	}
	branchPrefix, err := resolvePatchBranchPrefix(payload.BranchPrefix, configuredBranchPrefix)
	if err != nil {
		branchPrefix = resolveDefaultPatchBranchPrefix()
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "[coord-broker handoff id=%s target=%s mode=patch_and_mr fencing_token=%d]\n", job.ID, job.Target, fencingToken)
	if badge := strings.TrimSpace(taintBadge); badge != "" {
		fmt.Fprintf(&sb, "%s\n", badge)
	}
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
	sb.WriteString("4. Do NOT edit, write, or stage Tier-0 Constitution paths (`" + strings.Join(protectedPaths, "`, `") + "`), any `COORD_PROTECTED_PATHS`, or `evals/golden_replay/**`.\n")
	fmt.Fprintf(&sb, "5. Commit and push ONLY to a `%s*` feature branch with non-force push (`git push -u origin %s<slug>`). NEVER push directly to `main`/`master` and NEVER force-push. Do NOT auto-merge any MR and do NOT auto-deploy to staging or production without explicit human approval.\n", branchPrefix, branchPrefix)
	fmt.Fprintf(&sb, "6. When finished, report completion (summary, mr_url, commit_sha) via `%s` passing handoff_id=%q and fencing_token=%d.\n", toolName, job.ID, fencingToken)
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
