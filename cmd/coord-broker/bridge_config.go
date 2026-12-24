package main

import (
	"flag"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/bridge"
)

type bridgeCLIOpts struct {
	envCfg              bridge.Config
	dbPath              *string
	masterURL           *string
	authToken           *string
	once                *bool
	interval            *time.Duration
	ergoBin             *string
	agyBin              *string
	maxLegions          *int
	maxWorktrees        *int
	maxLSDispatches     *int
	minDispatchInterval *time.Duration
	printTimeout        *time.Duration
	patchTimeout        *time.Duration
	heartbeatInterval   *time.Duration
	httpTimeout         *time.Duration
	targetsCSV          *string
	claimedBy           *string
	completeTool        *string
	protectedPathsCSV   *string
	lsMaxWatchTTL       *time.Duration
	lsIdleTimeout       *time.Duration
	extraEnvKeysCSV     *string
}

func registerBridgeFlags(fs *flag.FlagSet) *bridgeCLIOpts {
	envCfg := bridge.ConfigFromEnv()
	return &bridgeCLIOpts{
		envCfg:              envCfg,
		dbPath:              fs.String("db", "", "SQLite DB path"),
		masterURL:           fs.String("master-url", envCfg.MasterURL, "Remote handoff bridge base URL"),
		authToken:           fs.String("token", envCfg.AuthToken, "Bearer token for remote handoff bridge API (defaults to COORD_BRIDGE_TOKEN)"),
		once:                fs.Bool("once", false, "Run one poll iteration and exit"),
		interval:            fs.Duration("interval", 15*time.Second, "Poll interval"),
		ergoBin:             fs.String("ergo-bin", envCfg.ErgoBin, "Path to optional opencode-acp-mcp worker binary"),
		agyBin:              fs.String("agy-bin", envCfg.AgyBin, "Path to optional agy CLI binary for headless READ-ONLY censor_review (defaults to COORD_AGY_BIN or ~/.local/bin/agy)"),
		maxLegions:          fs.Int("max-legions", envCfg.MaxLegions, "Max concurrent non-LS execution workers (COORD_BRIDGE_MAX_LEGIONS)"),
		maxWorktrees:        fs.Int("max-worktrees", envCfg.MaxWorktrees, "Max concurrent headless worktree patch workers (COORD_BRIDGE_MAX_WORKTREES)"),
		maxLSDispatches:     fs.Int("max-ls-dispatches", envCfg.MaxLSDispatches, "Max concurrent Antigravity LS dispatched sessions (COORD_BRIDGE_MAX_LS_DISPATCHES)"),
		minDispatchInterval: fs.Duration("min-dispatch-interval", envCfg.MinDispatchInterval, "Minimum interval between patch_and_mr dispatches (COORD_BRIDGE_MIN_DISPATCH_INTERVAL)"),
		printTimeout:        fs.Duration("print-timeout", envCfg.PrintTimeout, "Headless censor_review print timeout (COORD_BRIDGE_PRINT_TIMEOUT)"),
		patchTimeout:        fs.Duration("patch-timeout", envCfg.PatchTimeout, "Headless patch_and_mr print timeout (COORD_BRIDGE_PATCH_TIMEOUT)"),
		heartbeatInterval:   fs.Duration("heartbeat-interval", envCfg.HeartbeatInterval, "Handoff lease heartbeat interval (COORD_BRIDGE_HEARTBEAT_INTERVAL)"),
		httpTimeout:         fs.Duration("http-timeout", envCfg.HTTPTimeout, "Bridge HTTP client timeout (COORD_BRIDGE_HTTP_TIMEOUT)"),
		targetsCSV:          fs.String("targets", strings.Join(envCfg.Targets, ","), "Comma-separated handoff targets to accept (COORD_BRIDGE_TARGETS)"),
		claimedBy:           fs.String("claimed-by", envCfg.ClaimedBy, "Claimant identifier reported to Master (COORD_BRIDGE_CLAIMED_BY)"),
		completeTool:        fs.String("complete-tool", envCfg.CompleteTool, "MCP tool name instructed to spawned sessions for handoff completion (COORD_BRIDGE_COMPLETE_TOOL)"),
		protectedPathsCSV:   fs.String("protected-paths", strings.Join(envCfg.ProtectedPaths, ","), "Comma-separated Tier-0 protected paths embedded in patch prompts (COORD_BRIDGE_PROTECTED_PATHS)"),
		lsMaxWatchTTL:       fs.Duration("ls-max-watch-ttl", envCfg.LSWatchMaxTTL, "Max watch TTL for Antigravity LS sessions (COORD_BRIDGE_LS_MAX_WATCH_TTL)"),
		lsIdleTimeout:       fs.Duration("ls-idle-timeout", envCfg.LSIdleTimeout, "Idle timeout before failing stalled LS sessions (COORD_BRIDGE_LS_IDLE_TIMEOUT)"),
		extraEnvKeysCSV:     fs.String("extra-env-keys", strings.Join(envCfg.ExtraEnvKeys, ","), "Additional comma-separated env var names allowed into subprocesses (COORD_BRIDGE_EXTRA_ENV_KEYS)"),
	}
}

func (o *bridgeCLIOpts) buildConfig() bridge.Config {
	return bridge.Config{
		MasterURL:           *o.masterURL,
		AuthToken:           *o.authToken,
		LSAddress:           o.envCfg.LSAddress,
		CSRFToken:           o.envCfg.CSRFToken,
		ErgoBin:             *o.ergoBin,
		AgyBin:              *o.agyBin,
		AllowHeadlessPatch:  o.envCfg.AllowHeadlessPatch,
		Targets:             bridge.ParseCSV(*o.targetsCSV),
		HTTPTimeout:         *o.httpTimeout,
		HeartbeatInterval:   *o.heartbeatInterval,
		MaxLegions:          *o.maxLegions,
		MaxWorktrees:        *o.maxWorktrees,
		MaxLSDispatches:     *o.maxLSDispatches,
		MinDispatchInterval: *o.minDispatchInterval,
		PrintTimeout:        *o.printTimeout,
		PatchTimeout:        *o.patchTimeout,
		ClaimedBy:           *o.claimedBy,
		CompleteTool:        *o.completeTool,
		ProtectedPaths:      bridge.ParseCSV(*o.protectedPathsCSV),
		LSWatchMaxTTL:       *o.lsMaxWatchTTL,
		LSIdleTimeout:       *o.lsIdleTimeout,
		ExtraEnvKeys:        bridge.ParseCSV(*o.extraEnvKeysCSV),
	}
}
