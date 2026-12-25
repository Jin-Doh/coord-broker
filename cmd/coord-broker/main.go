package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/audit"
	"github.com/Jin-Doh/coord-broker/internal/bridge"
	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/daemon"
	"github.com/Jin-Doh/coord-broker/internal/hooks"
	"github.com/Jin-Doh/coord-broker/internal/hypervisor"
	"github.com/Jin-Doh/coord-broker/internal/invariant"
	"github.com/Jin-Doh/coord-broker/internal/mcpserver"
	"github.com/Jin-Doh/coord-broker/internal/mesh"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/snapshot"
	"github.com/Jin-Doh/coord-broker/internal/store"
	"github.com/Jin-Doh/coord-broker/internal/traceknot"
	"github.com/Jin-Doh/coord-broker/internal/train"
	"github.com/Jin-Doh/coord-broker/internal/wakeup"
	"github.com/Jin-Doh/coord-broker/internal/watch"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch os.Args[1] {
	case "serve-mcp":
		err = runServeMCP(ctx, os.Args[2:])
	case "watch":
		err = runWatch(ctx, os.Args[2:])
	case "hook":
		err = runHook(ctx, os.Args[2:])
	case "bridge":
		err = runBridge(ctx, os.Args[2:])
	case "lock":
		err = runLock(ctx, os.Args[2:])
	case "guard":
		err = runGuard(ctx, os.Args[2:])
	case "prune":
		err = runPrune(ctx, os.Args[2:])
	case "status":
		err = runStatus(ctx, os.Args[2:])
	case "daemon":
		err = runDaemon(ctx, os.Args[2:])
	case "wait-ticket":
		err = runWaitTicket(ctx, os.Args[2:])
	case "exec":
		err = runExec(ctx, os.Args[2:])
	case "kill":
		err = runKill(ctx, os.Args[2:])
	case "unkill":
		err = runUnkill(ctx, os.Args[2:])
	case "delegate":
		err = runDelegate(ctx, os.Args[2:])
	case "train":
		err = runTrain(ctx, os.Args[2:])
	case "invariant":
		err = runInvariant(ctx, os.Args[2:])
	case "snapshot":
		err = runSnapshot(ctx, os.Args[2:])
	case "mesh":
		err = runMesh(ctx, os.Args[2:])
	case "goal":
		err = runGoal(ctx, os.Args[2:])
	case "wakeup":
		err = runWakeup(ctx, os.Args[2:])
	case "audit":
		err = runAudit(ctx, os.Args[2:])
	case "-h", "--help", "help":
		usage()
		return
	default:
		err = fmt.Errorf("unknown subcommand %q", os.Args[1])
		usage()
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "coord-broker: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `coord-broker — local session coordination, event watcher, lifecycle hooks, and handoff bridge

Usage:
  coord-broker serve-mcp
  coord-broker watch gitlab-pipeline --project P --pipeline ID [--no-children] [--interval 8s] [--timeout 15m]
  coord-broker watch gitlab-job --project P --job ID [--interval 8s] [--timeout 15m]
  coord-broker watch gitlab-mr --project P --iid IID [--until merged|pipeline-done] [--interval 8s] [--timeout 15m]
  coord-broker watch http --url URL [--expect 200] [--interval 5s] [--timeout 5m]
  coord-broker watch session --id SID [--until done,blocked] [--interval 1s] [--timeout 15m]
  coord-broker watch resource --repo REPO --name NAME [--interval 1s] [--timeout 15m]
  coord-broker hook session-start|pre-invocation|pre-tool-use|post-tool-use|stop
  coord-broker guard pre-commit [--cwd PATH] [--session ID] [--db PATH] [--json]
  coord-broker prune [--db PATH] [--stale-minutes 20]
  coord-broker bridge --master-url URL [--once] [--interval 15s] [--agy-bin PATH]
  coord-broker lock <acquire|renew|release> --key KEY --owner OWNER [--ttl 5m] [--fencing-token N] [--metadata JSON] [--master-url URL] [--token TOKEN]
  coord-broker status [--repo PATH] [--include-done] [--friction] [--since 24h]
  coord-broker daemon run|install-unit|pause|resume|healthz [--db PATH] [--sock PATH] [--lock PATH]
  coord-broker wait-ticket --ticket ID [--sock PATH] [--db PATH] [--timeout 30m]
  coord-broker exec --verdict-file PATH [--db PATH] [--operator-pub B64] -- <argv...>
  coord-broker kill --level 1|2|3 --reason TEXT [--db PATH]
  coord-broker unkill --operator-pub B64 --sig B64 --nonce N --epoch E [--db PATH]
  coord-broker delegate verify --file PATH --operator-pub B64 [--db PATH]
  coord-broker train status|enqueue [--db PATH] [--repo PATH] ...
  coord-broker invariant list|alerts [--db PATH] [--repo PATH] [--session ID]
  coord-broker snapshot list|create|restore [--db PATH] [--session ID] ...
  coord-broker mesh status|repouid [--db PATH] [--origin URL]
  coord-broker goal lock|add|verify|status|unlock|accept-risk [--db PATH] ...
  coord-broker wakeup worker|drain|status|opt-out|opt-in [--db PATH] ...
  coord-broker audit [--cwd PATH] [--base REF] [--staged] [--all] [--config PATH] [--json]`)
}

func runServeMCP(ctx context.Context, args []string) error {
	if strings.TrimSpace(os.Getenv("ANTIGRAVITY_AGENT")) != "" ||
		strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID")) != "" {
		return errors.New("coord-broker serve-mcp is an operator/host MCP server and cannot be invoked inside an Antigravity agent session")
	}
	fs := flag.NewFlagSet("serve-mcp", flag.ContinueOnError)
	dbPath := fs.String("db", "", "SQLite DB path (defaults to COORD_BROKER_DB or ~/.local/state/coord-broker/broker.db)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	st, err := store.Open(*dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	return mcpserver.Serve(ctx, st, os.Stdin, os.Stdout)
}

func runWatch(ctx context.Context, args []string) error {
	if len(args) < 1 {
		return errors.New("watch target required: gitlab-pipeline|gitlab-job|gitlab-mr|http|session|resource")
	}
	target := args[0]
	rest := args[1:]

	var (
		res watch.WatchResult
		err error
	)

	switch target {
	case "gitlab-pipeline":
		fs := flag.NewFlagSet("watch gitlab-pipeline", flag.ContinueOnError)
		project := fs.String("project", watch.DefaultGitLabProject, "GitLab project path or ID")
		pipelineID := fs.Int64("pipeline", 0, "Pipeline ID")
		noChildren := fs.Bool("no-children", false, "Do not follow downstream bridge pipelines")
		interval := fs.Duration("interval", 8*time.Second, "Poll interval")
		timeout := fs.Duration("timeout", 15*time.Minute, "Max wait timeout")
		if err = fs.Parse(rest); err != nil {
			return err
		}
		if *pipelineID <= 0 {
			return errors.New("--pipeline must be > 0")
		}
		client := watch.NewGitLabClient("", watch.NewTokenLoader())
		res, err = client.WatchPipeline(ctx, *project, *pipelineID, !*noChildren, *interval, *timeout)

	case "gitlab-job":
		fs := flag.NewFlagSet("watch gitlab-job", flag.ContinueOnError)
		project := fs.String("project", watch.DefaultGitLabProject, "GitLab project path or ID")
		jobID := fs.Int64("job", 0, "Job ID")
		interval := fs.Duration("interval", 8*time.Second, "Poll interval")
		timeout := fs.Duration("timeout", 15*time.Minute, "Max wait timeout")
		if err = fs.Parse(rest); err != nil {
			return err
		}
		if *jobID <= 0 {
			return errors.New("--job must be > 0")
		}
		client := watch.NewGitLabClient("", watch.NewTokenLoader())
		res, err = client.WatchJob(ctx, *project, *jobID, *interval, *timeout)

	case "gitlab-mr":
		fs := flag.NewFlagSet("watch gitlab-mr", flag.ContinueOnError)
		project := fs.String("project", watch.DefaultGitLabProject, "GitLab project path or ID")
		mrIID := fs.Int64("iid", 0, "Merge request IID")
		until := fs.String("until", "merged", "Wait condition: merged|pipeline-done")
		interval := fs.Duration("interval", 8*time.Second, "Poll interval")
		timeout := fs.Duration("timeout", 15*time.Minute, "Max wait timeout")
		if err = fs.Parse(rest); err != nil {
			return err
		}
		if *mrIID <= 0 {
			return errors.New("--iid must be > 0")
		}
		client := watch.NewGitLabClient("", watch.NewTokenLoader())
		res, err = client.WatchMR(ctx, *project, *mrIID, *until, *interval, *timeout)

	case "http":
		fs := flag.NewFlagSet("watch http", flag.ContinueOnError)
		url := fs.String("url", "", "HTTP URL to poll")
		expect := fs.Int("expect", 200, "Expected HTTP status code")
		interval := fs.Duration("interval", 5*time.Second, "Poll interval")
		timeout := fs.Duration("timeout", 5*time.Minute, "Max wait timeout")
		if err = fs.Parse(rest); err != nil {
			return err
		}
		if strings.TrimSpace(*url) == "" {
			return errors.New("--url is required")
		}
		res, err = watch.WatchHTTP(ctx, *url, *expect, *interval, *timeout)

	case "session":
		fs := flag.NewFlagSet("watch session", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		sessionID := fs.String("id", "", "Session ID to watch")
		untilRaw := fs.String("until", "done,blocked", "Comma-separated target statuses")
		interval := fs.Duration("interval", time.Second, "Poll interval")
		timeout := fs.Duration("timeout", 15*time.Minute, "Max wait timeout")
		if err = fs.Parse(rest); err != nil {
			return err
		}
		if strings.TrimSpace(*sessionID) == "" {
			return errors.New("--id is required")
		}
		var until []string
		for _, part := range strings.Split(*untilRaw, ",") {
			if p := strings.TrimSpace(part); p != "" {
				until = append(until, p)
			}
		}
		st, openErr := store.Open(*dbPath)
		if openErr != nil {
			return openErr
		}
		defer func() { _ = st.Close() }()
		res, err = watch.WatchSession(ctx, st, *sessionID, until, *interval, *timeout)

	case "resource":
		fs := flag.NewFlagSet("watch resource", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		repo := fs.String("repo", "", "Repo root")
		name := fs.String("name", "", "Resource lock name")
		interval := fs.Duration("interval", time.Second, "Poll interval")
		timeout := fs.Duration("timeout", 15*time.Minute, "Max wait timeout")
		if err = fs.Parse(rest); err != nil {
			return err
		}
		if strings.TrimSpace(*name) == "" {
			return errors.New("--name is required")
		}
		st, openErr := store.Open(*dbPath)
		if openErr != nil {
			return openErr
		}
		defer func() { _ = st.Close() }()
		res, err = watch.WatchResource(ctx, st, *repo, *name, *interval, *timeout)

	default:
		return fmt.Errorf("unknown watch target %q", target)
	}

	if err != nil {
		return err
	}
	b, marshalErr := json.MarshalIndent(res, "", "  ")
	if marshalErr != nil {
		return marshalErr
	}
	fmt.Println(string(b))
	return nil
}

func runHook(ctx context.Context, args []string) error {
	if len(args) < 1 {
		fmt.Println("{}")
		return nil
	}
	event := args[0]
	in, err := hooks.DecodeHookInput(os.Stdin)
	if err != nil {
		// Fail-open per Antigravity hook policy so a malformed payload never bricks tool calls.
		fmt.Fprintf(os.Stderr, "coord-broker hook decode error: %v\n", err)
		fmt.Println("{}")
		return nil
	}

	var out []byte
	switch event {
	case "pre-tool-use":
		if in.ToolCall.Name == "" || in.ToolCall.Name == "schedule" {
			out, err = hooks.HandlePreToolUse(in)
			if err == nil && bytes.Contains(out, []byte(`"deny"`)) {
				if st, openErr := store.Open(""); openErr == nil {
					_, _ = hooks.HandlePreToolUseWithStore(ctx, st, in)
					_ = st.Close()
				}
			}
		} else {
			st, openErr := store.Open("")
			if openErr != nil {
				fmt.Fprintf(os.Stderr, "coord-broker hook open db error: %v\n", openErr)
				fmt.Println("{}")
				return nil
			}
			defer func() { _ = st.Close() }()
			out, err = hooks.HandlePreToolUseWithStore(ctx, st, in)
		}
	case "session-start", "pre-invocation", "post-tool-use", "stop":
		st, openErr := store.Open("")
		if openErr != nil {
			fmt.Fprintf(os.Stderr, "coord-broker hook open db error: %v\n", openErr)
			fmt.Println("{}")
			return nil
		}
		defer func() { _ = st.Close() }()
		switch event {
		case "session-start":
			out, err = hooks.HandleSessionStart(ctx, st, in)
		case "pre-invocation":
			out, err = hooks.HandlePreInvocation(ctx, st, in)
		case "post-tool-use":
			out, err = hooks.HandlePostToolUse(ctx, st, in)
		case "stop":
			out, err = hooks.HandleStop(st, in)
		}
	default:
		out = []byte("{}")
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "coord-broker hook %s error: %v\n", event, err)
		fmt.Println("{}")
		return nil
	}
	if len(out) == 0 {
		out = []byte("{}")
	}
	fmt.Println(string(out))
	return nil
}

func runBridge(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("bridge", flag.ContinueOnError)
	opts := registerBridgeFlags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*opts.masterURL) == "" {
		return errors.New("--master-url (or COORD_BRIDGE_URL) is required")
	}

	st, err := store.Open(*opts.dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	br := bridge.New(st, opts.buildConfig())

	if *opts.once {
		n, pollErr := br.PollOnce(ctx)
		execErr := br.WaitExec()
		br.CancelWatchers()
		br.WaitWatchers()
		if err := errors.Join(pollErr, execErr); err != nil {
			return err
		}
		fmt.Printf("{\"processed\":%d}\n", n)
		return nil
	}

	if rehydrated := br.RehydrateDispatchedWatchers(ctx); rehydrated > 0 {
		fmt.Fprintf(os.Stderr, "coord-broker bridge rehydrated %d dispatched LS watcher(s)\n", rehydrated)
	}

	ticker := time.NewTicker(*opts.interval)
	defer ticker.Stop()
	for {
		n, pollErr := br.PollOnce(ctx)
		if pollErr != nil {
			fmt.Fprintf(os.Stderr, "coord-broker bridge poll error: %v\n", pollErr)
		} else if n > 0 {
			fmt.Fprintf(os.Stderr, "coord-broker bridge processed %d handoff(s)\n", n)
		}
		select {
		case <-ctx.Done():
			if !br.ShutdownAndWait(15 * time.Second) {
				fmt.Fprintf(os.Stderr, "coord-broker bridge shutdown timed out after 15s\n")
			}
			return nil
		case <-ticker.C:
		}
	}
}

func runLock(ctx context.Context, args []string) error {
	if len(args) < 1 {
		return errors.New("lock action required: acquire|renew|release")
	}
	action := strings.ToLower(strings.TrimSpace(args[0]))
	if action == "-h" || action == "--help" || action == "help" {
		fmt.Fprintln(os.Stderr, `Usage:
  coord-broker lock acquire --key KEY --owner OWNER [--ttl 5m] [--metadata JSON] [--master-url URL] [--token TOKEN]
  coord-broker lock renew   --key KEY --owner OWNER --fencing-token N [--ttl 5m] [--master-url URL] [--token TOKEN]
  coord-broker lock release --key KEY --owner OWNER --fencing-token N [--master-url URL] [--token TOKEN]`)
		return nil
	}
	switch action {
	case "acquire", "renew", "release":
	default:
		return fmt.Errorf("unknown lock action %q (expected acquire|renew|release)", action)
	}

	fs := flag.NewFlagSet("lock "+action, flag.ContinueOnError)
	masterURL := fs.String("master-url", os.Getenv("COORD_BRIDGE_URL"), "Remote lock API base URL (defaults to COORD_BRIDGE_URL)")
	authToken := fs.String("token", os.Getenv("COORD_BRIDGE_TOKEN"), "Bearer token for remote lock API (defaults to COORD_BRIDGE_TOKEN)")
	key := fs.String("key", "", "Lock resource key (required)")
	owner := fs.String("owner", "", "Lock owner identifier (required)")
	ttl := fs.Duration("ttl", 5*time.Minute, "Lease TTL duration (1s..1h)")
	fencingToken := fs.Int64("fencing-token", 0, "Fencing token (required for renew and release)")
	metadata := fs.String("metadata", "", "Optional JSON metadata string (acquire only)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	raw, err := bridge.RunLockAction(ctx, bridge.LockRequest{
		MasterURL:    *masterURL,
		AuthToken:    *authToken,
		Action:       action,
		Key:          *key,
		Owner:        *owner,
		TTL:          *ttl,
		FencingToken: *fencingToken,
		Metadata:     *metadata,
	})
	if err != nil {
		return err
	}
	fmt.Println(string(raw))
	return nil
}

func runGuard(ctx context.Context, args []string) error {
	if len(args) < 1 || args[0] != "pre-commit" {
		return errors.New("guard subcommand required: pre-commit")
	}
	fs := flag.NewFlagSet("guard pre-commit", flag.ContinueOnError)
	dbPath := fs.String("db", "", "SQLite DB path")
	cwd := fs.String("cwd", "", "Working tree directory (defaults to current directory)")
	sessionID := fs.String("session", "", "Explicit current session ID (defaults to COORD_SESSION_ID or worktree match)")
	asJSON := fs.Bool("json", false, "Emit JSON result")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	st, err := store.Open(*dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	res, err := hooks.CheckPreCommitGuard(ctx, st, *cwd, *sessionID)
	if err != nil {
		return err
	}
	if *asJSON {
		b, marshalErr := json.MarshalIndent(res, "", "  ")
		if marshalErr != nil {
			return marshalErr
		}
		fmt.Println(string(b))
	}
	if !res.Allowed {
		var parts []string
		for _, bc := range res.Blocked {
			sid := bc.OtherSessionID
			if len(sid) > 8 {
				sid = sid[:8]
			}
			parts = append(parts, fmt.Sprintf("%s(%s)", sid, strings.Join(bc.OverlapPaths, ", ")))
		}
		return fmt.Errorf("pre-commit blocked: staged files overlap claimed paths of %s", strings.Join(parts, "; "))
	}
	return nil
}

type pruneOutput struct {
	Pruned   int `json:"pruned"`
	Enriched int `json:"enriched"`
}

func runPrune(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("prune", flag.ContinueOnError)
	dbPath := fs.String("db", "", "SQLite DB path")
	staleMinutes := fs.Int("stale-minutes", 20, "Mark idle unclaimed analyzing sessions older than N minutes as done")
	if err := fs.Parse(args); err != nil {
		return err
	}
	st, err := store.Open(*dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	pruned, enriched := reconcile.ReconcileAntigravitySessions(
		ctx,
		st,
		os.Getenv("ANTIGRAVITY_LS_ADDRESS"),
		os.Getenv("ANTIGRAVITY_CSRF_TOKEN"),
		time.Duration(*staleMinutes)*time.Minute,
	)
	b, err := json.Marshal(pruneOutput{Pruned: pruned, Enriched: enriched})
	if err != nil {
		return err
	}
	fmt.Println(string(b))
	return nil
}

type statusOutput struct {
	DBPath    string                    `json:"db_path"`
	Sessions  []model.ReconciledSession `json:"sessions"`
	RawSess   []model.SessionRecord     `json:"raw_sessions,omitempty"`
	Worktrees []model.WorktreeSnapshot  `json:"worktrees,omitempty"`
	Locks     []model.ResourceLock      `json:"locks"`
	Friction  *model.FrictionSummary    `json:"friction,omitempty"`
}

func parseSinceDuration(raw string) (time.Duration, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("--since duration must not be empty")
	}
	if idx := strings.IndexAny(s, "dD"); idx > 0 {
		dayPart := s[:idx]
		rest := s[idx+1:]
		days, err := strconv.ParseInt(dayPart, 10, 64)
		if err != nil || days <= 0 {
			return 0, fmt.Errorf("invalid --since duration %q", raw)
		}
		if days > 36500 {
			return 0, fmt.Errorf("--since duration %q exceeds maximum", raw)
		}
		dur := time.Duration(days) * 24 * time.Hour
		if rest != "" {
			rem, rErr := time.ParseDuration(rest)
			if rErr != nil || rem < 0 {
				return 0, fmt.Errorf("invalid --since duration %q: %w", raw, rErr)
			}
			dur += rem
		}
		return dur, nil
	}
	dur, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("invalid --since duration %q: %w", raw, err)
	}
	if dur <= 0 {
		return 0, fmt.Errorf("--since duration %q must be positive", raw)
	}
	return dur, nil
}

func runStatus(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	dbPath := fs.String("db", "", "SQLite DB path")
	repo := fs.String("repo", "", "Optional git repo root for worktree reconciliation")
	includeDone := fs.Bool("include-done", false, "Include done sessions")
	friction := fs.Bool("friction", false, "Include hook denial friction summary")
	since := fs.String("since", "24h", "Friction lookback window (e.g. 24h, 7d)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	var sinceDur time.Duration
	if *friction {
		var parseErr error
		sinceDur, parseErr = parseSinceDuration(*since)
		if parseErr != nil {
			return parseErr
		}
	}

	resolvedDB := *dbPath
	if resolvedDB == "" {
		resolvedDB = store.DefaultDBPath()
	}
	var st *store.Store
	var err error
	if fi, statErr := os.Stat(resolvedDB); statErr == nil && !fi.IsDir() {
		st, err = store.OpenReadOnly(resolvedDB)
	} else {
		st, err = store.Open(resolvedDB)
	}
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	out := statusOutput{DBPath: resolvedDB}
	locks, err := st.ListResourceLocks(*repo)
	if err != nil {
		return err
	}
	if locks == nil {
		locks = []model.ResourceLock{}
	}
	out.Locks = locks

	if strings.TrimSpace(*repo) != "" {
		reconciled, wts, rerr := reconcile.InspectRepo(ctx, st, *repo, *includeDone)
		if rerr != nil {
			return rerr
		}
		if reconciled == nil {
			reconciled = []model.ReconciledSession{}
		}
		out.Sessions = reconciled
		out.Worktrees = wts
	} else {
		raw, lerr := st.ListActiveSessions("", *includeDone)
		if lerr != nil {
			return lerr
		}
		if raw == nil {
			raw = []model.SessionRecord{}
		}
		out.RawSess = raw
		out.Sessions = []model.ReconciledSession{}
	}

	if *friction {
		summary, ferr := st.SummarizeHookFriction(ctx, *repo, time.Now().UTC().Add(-sinceDur), 20)
		if ferr != nil {
			return ferr
		}
		out.Friction = &summary
	}

	b, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(b))
	return nil
}

func defaultSockPath(dbPath string) string {
	if env := strings.TrimSpace(os.Getenv("COORD_BROKER_SOCK")); env != "" {
		return env
	}
	if strings.TrimSpace(dbPath) == "" {
		dbPath = store.DefaultDBPath()
	}
	return filepath.Join(filepath.Dir(dbPath), "brokerd.sock")
}

func defaultLockPath(dbPath string) string {
	if strings.TrimSpace(dbPath) == "" {
		dbPath = store.DefaultDBPath()
	}
	return filepath.Join(filepath.Dir(dbPath), "brokerd.lock")
}

func printJSON(v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(b))
	return nil
}

func runDaemon(ctx context.Context, args []string) error {
	if len(args) < 1 {
		return errors.New("daemon subcommand required: run|install-unit|pause|resume|healthz")
	}
	sub := args[0]
	rest := args[1:]

	switch sub {
	case "run":
		fs := flag.NewFlagSet("daemon run", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		sockPath := fs.String("sock", "", "Unix domain socket path")
		lockPath := fs.String("lock", "", "flock singleton lock file path")
		opPubB64 := fs.String("operator-pub", os.Getenv("COORD_OPERATOR_PUB"), "Base64 operator_ed25519 public key")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		resolvedDB := *dbPath
		if resolvedDB == "" {
			resolvedDB = store.DefaultDBPath()
		}
		resolvedSock := *sockPath
		if resolvedSock == "" {
			resolvedSock = defaultSockPath(resolvedDB)
		}
		resolvedLock := *lockPath
		if resolvedLock == "" {
			resolvedLock = defaultLockPath(resolvedDB)
		}
		var opPub []byte
		if strings.TrimSpace(*opPubB64) != "" {
			var err error
			opPub, err = crypto.ParsePublicKeyBase64(*opPubB64)
			if err != nil {
				return fmt.Errorf("invalid --operator-pub: %w", err)
			}
		}
		st, err := store.Open(resolvedDB)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		d, err := daemon.New(daemon.Config{
			LockPath:    resolvedLock,
			SockPath:    resolvedSock,
			Store:       st,
			OperatorPub: opPub,
			Version:     "1.0.0",
		})
		if err != nil {
			return err
		}
		return d.Run(ctx)

	case "install-unit":
		fs := flag.NewFlagSet("daemon install-unit", flag.ContinueOnError)
		kind := fs.String("kind", "launch-agent", "Manifest kind: launch-agent|launch-daemon|systemd")
		binPath := fs.String("binary", "", "Path to coord-broker binary")
		dbPath := fs.String("db", "", "SQLite DB path")
		sockPath := fs.String("sock", "", "UDS socket path")
		userName := fs.String("user", daemon.DefaultLaunchDaemonUser, "Service user (required non-root for launch-daemon)")
		outPath := fs.String("out", "", "Optional output path (defaults to stdout)")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		resolvedBin := strings.TrimSpace(*binPath)
		if resolvedBin == "" {
			resolvedBin, _ = os.Executable()
		}
		resolvedDB := *dbPath
		if resolvedDB == "" {
			resolvedDB = store.DefaultDBPath()
		}
		resolvedSock := *sockPath
		if resolvedSock == "" {
			resolvedSock = defaultSockPath(resolvedDB)
		}
		cfg := daemon.ManifestConfig{
			BinaryPath: resolvedBin,
			DBPath:     resolvedDB,
			SockPath:   resolvedSock,
			LogDir:     filepath.Join(filepath.Dir(resolvedDB), "logs"),
			UserName:   *userName,
		}
		var content string
		var err error
		switch strings.ToLower(strings.TrimSpace(*kind)) {
		case "launch-agent":
			content, err = daemon.GenerateLaunchAgentPlist(cfg)
		case "launch-daemon":
			content, err = daemon.GenerateLaunchDaemonPlist(cfg)
		case "systemd":
			content, err = daemon.GenerateSystemdUnit(cfg)
		default:
			return fmt.Errorf("unknown manifest kind %q (expected launch-agent|launch-daemon|systemd)", *kind)
		}
		if err != nil {
			return err
		}
		if strings.TrimSpace(*outPath) != "" {
			if err := os.MkdirAll(filepath.Dir(*outPath), 0o755); err != nil {
				return err
			}
			return os.WriteFile(*outPath, []byte(content), 0o644)
		}
		fmt.Print(content)
		return nil

	case "pause":
		fs := flag.NewFlagSet("daemon pause", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		reason := fs.String("reason", "paused via CLI", "Pause reason")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		pol, err := policy.New(st, policy.Config{})
		if err != nil {
			return err
		}
		ks, err := pol.TriggerKill(ctx, 1, *reason, "cli")
		if err != nil {
			return err
		}
		return printJSON(ks)

	case "resume":
		return runUnkill(ctx, rest)

	case "healthz":
		fs := flag.NewFlagSet("daemon healthz", flag.ContinueOnError)
		sockPath := fs.String("sock", "", "UDS socket path")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		resolvedSock := *sockPath
		if resolvedSock == "" {
			resolvedSock = defaultSockPath("")
		}
		hctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		resp, err := daemon.CallUDS(hctx, resolvedSock, daemon.RPCRequest{
			ID:     "healthz-cli",
			Method: daemon.MethodHealthz,
			Role:   daemon.RoleAgentHook,
		})
		if err != nil {
			return err
		}
		if !resp.OK {
			return fmt.Errorf("daemon healthz failed: %s (%s)", resp.Error, resp.Code)
		}
		fmt.Println(string(resp.Result))
		return nil

	default:
		return fmt.Errorf("unknown daemon subcommand %q", sub)
	}
}

func runWaitTicket(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("wait-ticket", flag.ContinueOnError)
	ticketID := fs.String("ticket", "", "Sleep ticket ID")
	sockPath := fs.String("sock", "", "UDS socket path")
	dbPath := fs.String("db", "", "SQLite DB path")
	timeout := fs.Duration("timeout", 30*time.Minute, "Maximum wait timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	id := strings.TrimSpace(*ticketID)
	if id == "" {
		return errors.New("--ticket is required")
	}
	resolvedDB := *dbPath
	if resolvedDB == "" {
		resolvedDB = store.DefaultDBPath()
	}
	resolvedSock := *sockPath
	if resolvedSock == "" {
		resolvedSock = defaultSockPath(resolvedDB)
	}
	st, err := store.Open(resolvedDB)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	_, _ = st.DB().ExecContext(ctx,
		`UPDATE sleep_tickets SET wait_attached = 1, wait_pid = ?, updated_at = ? WHERE ticket_id = ?`,
		os.Getpid(), time.Now().UTC().Format(time.RFC3339Nano), id,
	)

	// Best-effort liveness ping to daemon UDS socket if available.
	if fi, sErr := os.Stat(resolvedSock); sErr == nil && fi.Mode()&os.ModeSocket != 0 {
		pctx, pcancel := context.WithTimeout(ctx, 250*time.Millisecond)
		_, _ = daemon.CallUDS(pctx, resolvedSock, daemon.RPCRequest{ID: "wt-ping", Method: daemon.MethodPing, Role: daemon.RoleAgentHook})
		pcancel()
	}

	deadline := time.Now().Add(*timeout)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		var state, wakeMode, payload string
		err := st.DB().QueryRowContext(ctx,
			`SELECT state, wake_mode, trigger_payload_json FROM sleep_tickets WHERE ticket_id = ?`, id,
		).Scan(&state, &wakeMode, &payload)
		if err != nil {
			return fmt.Errorf("read sleep_ticket %s: %w", id, err)
		}
		switch state {
		case "TRIGGERED", "WOKEN", "RESPAWNED", "CANCELED", "EXPIRED", "DEAD_LETTER":
			return printJSON(map[string]any{
				"ticket_id": id,
				"state":     state,
				"wake_mode": wakeMode,
				"payload":   payload,
			})
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("wait-ticket %s timed out after %s (last state=%s)", id, timeout.String(), state)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func runExec(ctx context.Context, args []string) error {
	var flagArgs, argv []string
	sepIdx := -1
	for i, a := range args {
		if a == "--" {
			sepIdx = i
			break
		}
	}
	if sepIdx >= 0 {
		flagArgs = args[:sepIdx]
		argv = args[sepIdx+1:]
	} else {
		flagArgs = args
	}

	fs := flag.NewFlagSet("exec", flag.ContinueOnError)
	verdictFile := fs.String("verdict-file", "", "Path to signed SignedPolicyVerdict JSON")
	dbPath := fs.String("db", "", "SQLite DB path")
	opPubB64 := fs.String("operator-pub", os.Getenv("COORD_OPERATOR_PUB"), "Base64 operator_ed25519 public key")
	if err := fs.Parse(flagArgs); err != nil {
		return err
	}
	if strings.TrimSpace(*verdictFile) == "" {
		return errors.New("--verdict-file is required")
	}
	if len(argv) == 0 {
		return errors.New("command argv after `--` is required")
	}
	pub, err := crypto.ParsePublicKeyBase64(*opPubB64)
	if err != nil {
		return fmt.Errorf("invalid --operator-pub: %w", err)
	}
	raw, err := os.ReadFile(*verdictFile)
	if err != nil {
		return fmt.Errorf("read verdict file: %w", err)
	}
	var verdict model.SignedPolicyVerdict
	if err := json.Unmarshal(raw, &verdict); err != nil {
		return fmt.Errorf("decode verdict json: %w", err)
	}
	if verdict.Decision != "allow_once" {
		return fmt.Errorf("exec denied: verdict decision is %q (expected allow_once)", verdict.Decision)
	}

	cwd, _ := os.Getwd()
	if strings.TrimSpace(verdict.Cwd) != "" {
		cwd = verdict.Cwd
	}
	cls := hypervisor.ClassifyCommand(strings.Join(argv, " "), cwd, nil)

	st, err := store.Open(*dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	if err := snapshot.VerifyExecVerdict(st, pub, verdict, verdict.SessionID, cwd, cls.CanonicalASTHash, time.Now().UTC()); err != nil {
		return fmt.Errorf("exec verdict rejected: %w", err)
	}
	_ = st.Close()

	binPath, err := exec.LookPath(argv[0])
	if err != nil {
		return fmt.Errorf("resolve executable %q: %w", argv[0], err)
	}
	if strings.TrimSpace(verdict.Cwd) != "" {
		if err := os.Chdir(verdict.Cwd); err != nil {
			return fmt.Errorf("chdir %q: %w", verdict.Cwd, err)
		}
	}
	return syscall.Exec(binPath, argv, os.Environ())
}

func runKill(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("kill", flag.ContinueOnError)
	dbPath := fs.String("db", "", "SQLite DB path")
	level := fs.Int("level", 2, "Kill switch level (1|2|3)")
	reason := fs.String("reason", "", "Reason for triggering kill switch")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *level < 1 || *level > 3 {
		return errors.New("--level must be 1, 2, or 3")
	}
	st, err := store.Open(*dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		return err
	}
	ks, err := pol.TriggerKill(ctx, *level, *reason, "cli")
	if err != nil {
		return err
	}
	return printJSON(ks)
}

func runUnkill(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("unkill", flag.ContinueOnError)
	dbPath := fs.String("db", "", "SQLite DB path")
	opPubB64 := fs.String("operator-pub", os.Getenv("COORD_OPERATOR_PUB"), "Base64 operator_ed25519 public key")
	sigB64 := fs.String("sig", "", "Base64 operator_ed25519 signature")
	nonce := fs.String("nonce", "", "Single-use nonce")
	epoch := fs.Int64("epoch", 0, "Expected kill_epoch")
	targetLevel := fs.Int("level", 0, "Target kill switch level (default 0)")
	reason := fs.String("reason", "", "Optional reason")
	issuedAtStr := fs.String("issued-at", "", "RFC3339 issued_at (required to match signature)")
	expiresAtStr := fs.String("expires-at", "", "RFC3339 expires_at (required to match signature)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	pub, err := crypto.ParsePublicKeyBase64(*opPubB64)
	if err != nil {
		return fmt.Errorf("invalid --operator-pub: %w", err)
	}
	var issuedAt, expiresAt time.Time
	if strings.TrimSpace(*issuedAtStr) != "" {
		issuedAt, err = time.Parse(time.RFC3339Nano, *issuedAtStr)
		if err != nil {
			return fmt.Errorf("invalid --issued-at: %w", err)
		}
	}
	if strings.TrimSpace(*expiresAtStr) != "" {
		expiresAt, err = time.Parse(time.RFC3339Nano, *expiresAtStr)
		if err != nil {
			return fmt.Errorf("invalid --expires-at: %w", err)
		}
	}
	st, err := store.Open(*dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	pol, err := policy.New(st, policy.Config{OperatorPub: pub})
	if err != nil {
		return err
	}
	ks, err := pol.Unkill(ctx, policy.KillControlRequest{
		Action:      "unkill",
		Nonce:       strings.TrimSpace(*nonce),
		TargetLevel: *targetLevel,
		KillEpoch:   *epoch,
		Reason:      strings.TrimSpace(*reason),
		IssuedAt:    issuedAt,
		ExpiresAt:   expiresAt,
		Ed25519Sig:  strings.TrimSpace(*sigB64),
	})
	if err != nil {
		return err
	}
	return printJSON(ks)
}

func runDelegate(ctx context.Context, args []string) error {
	if len(args) < 1 || args[0] != "verify" {
		return errors.New("delegate subcommand required: verify")
	}
	fs := flag.NewFlagSet("delegate verify", flag.ContinueOnError)
	filePath := fs.String("file", "", "Path to SignedDelegationLease JSON")
	opPubB64 := fs.String("operator-pub", os.Getenv("COORD_OPERATOR_PUB"), "Base64 operator_ed25519 public key")
	dbPath := fs.String("db", "", "SQLite DB path")
	repoUID := fs.String("repo-uid", "", "Expected repo_uid")
	service := fs.String("service", "", "Optional target service")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if strings.TrimSpace(*filePath) == "" {
		return errors.New("--file is required")
	}
	pub, err := crypto.ParsePublicKeyBase64(*opPubB64)
	if err != nil {
		return fmt.Errorf("invalid --operator-pub: %w", err)
	}
	raw, err := os.ReadFile(*filePath)
	if err != nil {
		return err
	}
	var lease model.SignedDelegationLease
	if err := json.Unmarshal(raw, &lease); err != nil {
		return fmt.Errorf("decode delegation lease: %w", err)
	}
	st, err := store.Open(*dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	pol, err := policy.New(st, policy.Config{OperatorPub: pub})
	if err != nil {
		return err
	}
	uid := strings.TrimSpace(*repoUID)
	if uid == "" {
		uid = lease.RepoUID
	}
	var svcs []string
	if s := strings.TrimSpace(*service); s != "" {
		svcs = []string{s}
	}
	if err := pol.VerifyDelegationLease(ctx, lease, policy.LeaseAction{
		RepoUID:  uid,
		Services: svcs,
	}); err != nil {
		return err
	}
	return printJSON(map[string]any{"valid": true, "lease_id": lease.LeaseID, "repo_uid": lease.RepoUID, "expires_at": lease.ExpiresAt})
}

func runTrain(ctx context.Context, args []string) error {
	if len(args) < 1 {
		return errors.New("train subcommand required: status|enqueue")
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "status":
		fs := flag.NewFlagSet("train status", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		repo := fs.String("repo", "", "Optional repo root filter")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		query := `SELECT item_id, repo_root, session_id, branch, pinned_sha, state, priority, train_id, ejection_count FROM ship_items`
		var qArgs []any
		if strings.TrimSpace(*repo) != "" {
			query += ` WHERE repo_root = ?`
			qArgs = append(qArgs, strings.TrimSpace(*repo))
		}
		query += ` ORDER BY updated_at DESC LIMIT 50`
		rows, err := st.DB().QueryContext(ctx, query, qArgs...)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		items := make([]model.ShipItem, 0)
		for rows.Next() {
			var it model.ShipItem
			if err := rows.Scan(&it.ItemID, &it.RepoRoot, &it.SessionID, &it.Branch, &it.PinnedSHA, &it.State, &it.Priority, &it.TrainID, &it.EjectionCount); err != nil {
				continue
			}
			items = append(items, it)
		}
		return printJSON(items)

	case "enqueue":
		fs := flag.NewFlagSet("train enqueue", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		repo := fs.String("repo", "", "Git repository root")
		sessionID := fs.String("session", "", "Session ID")
		branch := fs.String("branch", "", "Branch name")
		itemID := fs.String("item", "", "Optional item ID")
		priority := fs.String("priority", "normal", "Priority: normal|hotfix|migration_barrier")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		eng, err := train.New(st, train.Config{})
		if err != nil {
			return err
		}
		item, err := eng.EnqueueShip(ctx, train.EnqueueRequest{
			ItemID:    strings.TrimSpace(*itemID),
			RepoRoot:  strings.TrimSpace(*repo),
			SessionID: strings.TrimSpace(*sessionID),
			Branch:    strings.TrimSpace(*branch),
			Priority:  strings.TrimSpace(*priority),
		})
		if err != nil {
			return err
		}
		return printJSON(item)

	default:
		return fmt.Errorf("unknown train subcommand %q", sub)
	}
}

func runInvariant(ctx context.Context, args []string) error {
	if len(args) < 1 {
		return errors.New("invariant subcommand required: list|alerts")
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "list":
		fs := flag.NewFlagSet("invariant list", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		repo := fs.String("repo", "", "Optional repo root filter")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		resolvedDB := *dbPath
		if resolvedDB == "" {
			resolvedDB = store.DefaultDBPath()
		}
		var st *store.Store
		var err error
		if fi, statErr := os.Stat(resolvedDB); statErr == nil && !fi.IsDir() {
			st, err = store.OpenReadOnly(resolvedDB)
		} else {
			st, err = store.Open(resolvedDB)
		}
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		ledger, err := invariant.NewLedger(st)
		if err != nil {
			return err
		}
		items, err := ledger.List(ctx, strings.TrimSpace(*repo))
		if err != nil {
			return err
		}
		if items == nil {
			items = []model.InvariantRecord{}
		}
		return printJSON(items)

	case "alerts":
		fs := flag.NewFlagSet("invariant alerts", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		sessionID := fs.String("session", "", "Session ID")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if strings.TrimSpace(*sessionID) == "" {
			return errors.New("--session is required")
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		ledger, err := invariant.NewLedger(st)
		if err != nil {
			return err
		}
		fw, err := invariant.NewFirewall(ledger)
		if err != nil {
			return err
		}
		alerts, err := fw.PopUnreadAlerts(ctx, strings.TrimSpace(*sessionID))
		if err != nil {
			return err
		}
		if alerts == nil {
			alerts = []model.InvariantAlert{}
		}
		return printJSON(alerts)

	default:
		return fmt.Errorf("unknown invariant subcommand %q", sub)
	}
}

func runSnapshot(ctx context.Context, args []string) error {
	if len(args) < 1 {
		return errors.New("snapshot subcommand required: list|create|restore")
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "list":
		fs := flag.NewFlagSet("snapshot list", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		sessionID := fs.String("session", "", "Optional session ID filter")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		query := `SELECT ckpt_id, session_id, repo_root, worktree_path, kind, trigger_tool, git_head_sha, health_state, rollback_scope, created_at FROM checkpoints`
		var qArgs []any
		if strings.TrimSpace(*sessionID) != "" {
			query += ` WHERE session_id = ?`
			qArgs = append(qArgs, strings.TrimSpace(*sessionID))
		}
		query += ` ORDER BY created_at DESC LIMIT 50`
		rows, err := st.DB().QueryContext(ctx, query, qArgs...)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		out := make([]model.CheckpointRecord, 0)
		for rows.Next() {
			var c model.CheckpointRecord
			var ts string
			if err := rows.Scan(&c.CkptID, &c.SessionID, &c.RepoRoot, &c.WorktreePath, &c.Kind, &c.TriggerTool, &c.GitHeadSHA, &c.HealthState, &c.RollbackScope, &ts); err != nil {
				continue
			}
			if t, tErr := time.Parse(time.RFC3339Nano, ts); tErr == nil {
				c.CreatedAt = t.UTC()
			}
			out = append(out, c)
		}
		return printJSON(out)

	case "create":
		fs := flag.NewFlagSet("snapshot create", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		baseDir := fs.String("base-dir", "", "Snapshot base directory")
		sessionID := fs.String("session", "", "Session ID")
		repo := fs.String("repo", "", "Repo root")
		wt := fs.String("wt", "", "Worktree path")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		resolvedDB := *dbPath
		if resolvedDB == "" {
			resolvedDB = store.DefaultDBPath()
		}
		resolvedBase := *baseDir
		if resolvedBase == "" {
			resolvedBase = filepath.Join(filepath.Dir(resolvedDB), "snapshots")
		}
		st, err := store.Open(resolvedDB)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		mgr, err := snapshot.NewManager(snapshot.Config{Store: st, BaseDir: resolvedBase})
		if err != nil {
			return err
		}
		ckpt, err := mgr.CreateCheckpoint(ctx, snapshot.CreateCheckpointOpts{
			SessionID:    strings.TrimSpace(*sessionID),
			RepoRoot:     strings.TrimSpace(*repo),
			WorktreePath: strings.TrimSpace(*wt),
			TriggerTool:  "cli",
		})
		if err != nil {
			return err
		}
		return printJSON(ckpt)

	case "restore":
		fs := flag.NewFlagSet("snapshot restore", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		baseDir := fs.String("base-dir", "", "Snapshot base directory")
		sessionID := fs.String("session", "", "Session ID")
		ckptID := fs.String("ckpt", "", "Checkpoint ID")
		reason := fs.String("reason", "cli restore", "Restore reason")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		resolvedDB := *dbPath
		if resolvedDB == "" {
			resolvedDB = store.DefaultDBPath()
		}
		resolvedBase := *baseDir
		if resolvedBase == "" {
			resolvedBase = filepath.Join(filepath.Dir(resolvedDB), "snapshots")
		}
		st, err := store.Open(resolvedDB)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		mgr, err := snapshot.NewManager(snapshot.Config{Store: st, BaseDir: resolvedBase})
		if err != nil {
			return err
		}
		res, err := mgr.RestoreCheckpoint(ctx, strings.TrimSpace(*sessionID), strings.TrimSpace(*ckptID), snapshot.RestoreOpts{Reason: *reason})
		if err != nil {
			return err
		}
		return printJSON(res)

	default:
		return fmt.Errorf("unknown snapshot subcommand %q", sub)
	}
}

func runMesh(ctx context.Context, args []string) error {
	if len(args) < 1 {
		return errors.New("mesh subcommand required: status|repouid")
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "repouid":
		fs := flag.NewFlagSet("mesh repouid", flag.ContinueOnError)
		origin := fs.String("origin", "", "Git origin URL")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if strings.TrimSpace(*origin) == "" {
			return errors.New("--origin is required")
		}
		return printJSON(map[string]string{
			"origin":   mesh.NormalizeOriginURL(*origin),
			"repo_uid": mesh.RepoUID(*origin),
		})

	case "status":
		fs := flag.NewFlagSet("mesh status", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		var leaseCount, eventCount, healingCount int
		_ = st.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM mesh_leases`).Scan(&leaseCount)
		_ = st.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM sync_events`).Scan(&eventCount)
		_ = st.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM healing_jobs`).Scan(&healingCount)
		return printJSON(map[string]any{
			"mesh_leases":  leaseCount,
			"sync_events":  eventCount,
			"healing_jobs": healingCount,
		})

	default:
		return fmt.Errorf("unknown mesh subcommand %q", sub)
	}
}

func requireOperatorCLIContext(cmdLabel string) error {
	if isAgentEnvActive() {
		return fmt.Errorf("coord-broker %s is an operator-only command and cannot be invoked inside an Antigravity agent session; use the Control Room UI or an external operator terminal", cmdLabel)
	}
	return nil
}

func runGoal(ctx context.Context, args []string) error {
	if len(args) < 1 {
		return errors.New("goal subcommand required: lock|add|verify|status|unlock|accept-risk")
	}
	sub := args[0]
	rest := args[1:]

	switch sub {
	case "lock":
		fs := flag.NewFlagSet("goal lock", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		specPath := fs.String("file", "", "Path to JSON GoalContract file")
		autoFinalAuditFlag := fs.Bool("auto-final-audit", true, "Automatically inject final hardcoding/hygiene audit obligation (always forced true under release assurance)")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if strings.TrimSpace(*specPath) == "" {
			return errors.New("--file is required")
		}
		raw, err := os.ReadFile(*specPath)
		if err != nil {
			return fmt.Errorf("read goal spec: %w", err)
		}
		var g traceknot.GoalContract
		if err := json.Unmarshal(raw, &g); err != nil {
			return fmt.Errorf("decode goal spec: %w", err)
		}
		var rawAuto struct {
			AutoFinalAudit *bool `json:"auto_final_audit"`
		}
		_ = json.Unmarshal(raw, &rawAuto)
		autoFinalAudit := true
		if rawAuto.AutoFinalAudit != nil {
			autoFinalAudit = *rawAuto.AutoFinalAudit
		}
		fs.Visit(func(f *flag.Flag) {
			if f.Name == "auto-final-audit" {
				autoFinalAudit = *autoFinalAuditFlag
			}
		})
		if strings.EqualFold(strings.TrimSpace(g.Assurance), traceknot.AssuranceRelease) {
			autoFinalAudit = true
		}
		g.AutoFinalAudit = autoFinalAudit
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		saved, err := traceknot.LockGoal(ctx, st, g)
		if err != nil {
			return err
		}
		return printJSON(saved)

	case "add":
		fs := flag.NewFlagSet("goal add", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		goalID := fs.String("goal", "", "Target locked goal ID")
		specPath := fs.String("file", "", "Path to JSON additions file ({basis?, obligations?, assurance?})")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if strings.TrimSpace(*goalID) == "" || strings.TrimSpace(*specPath) == "" {
			return errors.New("--goal and --file are required")
		}
		raw, err := os.ReadFile(*specPath)
		if err != nil {
			return fmt.Errorf("read additions spec: %w", err)
		}
		var payload struct {
			Assurance   string                 `json:"assurance"`
			Basis       []traceknot.BasisItem  `json:"basis"`
			Obligations []traceknot.Obligation `json:"obligations"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil {
			return fmt.Errorf("decode additions spec: %w", err)
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		updated, err := traceknot.AddObligations(ctx, st, *goalID, payload.Basis, payload.Obligations, payload.Assurance)
		if err != nil {
			return err
		}
		return printJSON(updated)

	case "verify":
		fs := flag.NewFlagSet("goal verify", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		goalID := fs.String("goal", "", "Goal ID (optional if --session provided)")
		sessionID := fs.String("session", "", "Session ID")
		wt := fs.String("wt", "", "Worktree path (default: cwd)")
		skipExec := fs.Bool("skip-exec", false, "Evaluate recorded external evidence without running commands")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		gid := strings.TrimSpace(*goalID)
		if gid == "" && strings.TrimSpace(*sessionID) != "" {
			g, gErr := traceknot.GetActiveGoalForSession(ctx, st, *sessionID)
			if gErr != nil {
				return gErr
			}
			gid = g.GoalID
		}
		if gid == "" {
			return errors.New("--goal or --session is required")
		}
		worktree := strings.TrimSpace(*wt)
		if worktree == "" {
			worktree, _ = os.Getwd()
		}
		run, err := traceknot.RunVerification(ctx, st, gid, worktree, traceknot.EvaluateRunOptions{SkipExecution: *skipExec})
		if err != nil {
			return err
		}
		if err := printJSON(run); err != nil {
			return err
		}
		if run.QAVerdict != traceknot.VerdictPass && run.QAVerdict != traceknot.VerdictPassWithAcceptedRisk {
			return fmt.Errorf("verification verdict is %s (%s)", run.QAVerdict, run.Rationale)
		}
		return nil

	case "status":
		fs := flag.NewFlagSet("goal status", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		sessionID := fs.String("session", "", "Session ID")
		wt := fs.String("wt", "", "Optional worktree path")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		if strings.TrimSpace(*sessionID) == "" {
			goals, err := traceknot.ListBoardGoals(ctx, st, "", 50)
			if err != nil {
				return err
			}
			return printJSON(goals)
		}
		gate, err := traceknot.EvaluateDeliveryGate(ctx, st, *sessionID, *wt)
		if err != nil {
			return err
		}
		return printJSON(gate)

	case "unlock":
		if err := requireOperatorCLIContext("goal unlock"); err != nil {
			return err
		}
		fs := flag.NewFlagSet("goal unlock", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		goalID := fs.String("goal", "", "Goal ID to unlock")
		by := fs.String("by", "operator:cli", "Operator identifier")
		reason := fs.String("reason", "", "Reason for unlocking")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if strings.TrimSpace(*goalID) == "" || strings.TrimSpace(*reason) == "" {
			return errors.New("--goal and --reason are required")
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		unlocked, err := traceknot.UnlockGoal(ctx, st, *goalID, *by, *reason)
		if err != nil {
			return err
		}
		return printJSON(unlocked)

	case "accept-risk":
		if err := requireOperatorCLIContext("goal accept-risk"); err != nil {
			return err
		}
		fs := flag.NewFlagSet("goal accept-risk", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		goalID := fs.String("goal", "", "Goal ID")
		targetID := fs.String("target", "", "Defect ID or residual risk key")
		by := fs.String("by", "operator:cli", "Approver identity")
		reason := fs.String("reason", "", "Risk acceptance justification")
		mitigation := fs.String("mitigation", "", "Active mitigation")
		ttl := fs.Duration("ttl", 24*time.Hour, "Validity duration")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		acc, err := traceknot.AcceptRisk(ctx, st, traceknot.RiskAcceptance{
			GoalID:     strings.TrimSpace(*goalID),
			TargetID:   strings.TrimSpace(*targetID),
			ApprovedBy: strings.TrimSpace(*by),
			Reason:     strings.TrimSpace(*reason),
			Mitigation: strings.TrimSpace(*mitigation),
			ExpiresAt:  time.Now().UTC().Add(*ttl),
		})
		if err != nil {
			return err
		}
		return printJSON(acc)

	case "record-evidence":
		if err := requireOperatorCLIContext("goal record-evidence"); err != nil {
			return err
		}
		fs := flag.NewFlagSet("goal record-evidence", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		filePath := fs.String("file", "", "Path to JSON ExternalEvidence file")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if strings.TrimSpace(*filePath) == "" {
			return errors.New("--file is required")
		}
		raw, err := os.ReadFile(*filePath)
		if err != nil {
			return fmt.Errorf("read evidence file: %w", err)
		}
		var ev traceknot.ExternalEvidence
		if err := json.Unmarshal(raw, &ev); err != nil {
			return fmt.Errorf("decode evidence: %w", err)
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		saved, err := traceknot.RecordExternalEvidence(ctx, st, ev, true)
		if err != nil {
			return err
		}
		return printJSON(saved)

	case "resolve-defect":
		if err := requireOperatorCLIContext("goal resolve-defect"); err != nil {
			return err
		}
		fs := flag.NewFlagSet("goal resolve-defect", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		goalID := fs.String("goal", "", "Goal ID")
		defectID := fs.String("defect", "", "Defect ID")
		status := fs.String("status", traceknot.DefectClosed, "Terminal defect status (CLOSED|CONFIRMED|REJECTED|DEFERRED)")
		summary := fs.String("summary", "resolved by operator", "Resolution summary")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if strings.TrimSpace(*goalID) == "" || strings.TrimSpace(*defectID) == "" {
			return errors.New("--goal and --defect are required")
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		saved, err := traceknot.RecordDefect(ctx, st, traceknot.DefectRecord{
			DefectID: strings.TrimSpace(*defectID),
			GoalID:   strings.TrimSpace(*goalID),
			Summary:  strings.TrimSpace(*summary),
			Status:   strings.TrimSpace(*status),
		}, true)
		if err != nil {
			return err
		}
		return printJSON(saved)

	default:
		return fmt.Errorf("unknown goal subcommand %q", sub)
	}
}

func runWakeup(ctx context.Context, args []string) error {
	if len(args) < 1 {
		return errors.New("wakeup subcommand required: worker|drain|status|opt-out|opt-in")
	}
	sub := args[0]
	rest := args[1:]

	switch sub {
	case "worker":
		fs := flag.NewFlagSet("wakeup worker", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		interval := fs.Duration("interval", time.Second, "Polling interval for pending wakeup events")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		return wakeup.RunWorker(ctx, st, wakeup.DefaultConfig(), nil, *interval)

	case "drain":
		fs := flag.NewFlagSet("wakeup drain", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		res, err := wakeup.DrainPending(ctx, st, wakeup.DefaultConfig(), nil)
		if err != nil {
			return err
		}
		return printJSON(res)

	case "status":
		fs := flag.NewFlagSet("wakeup status", flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		limit := fs.Int("limit", 20, "Maximum recent wakeup events to list")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		prefs, err := wakeup.ListPrefs(ctx, st)
		if err != nil {
			return err
		}
		events, err := wakeup.ListRecentEvents(ctx, st, *limit)
		if err != nil {
			return err
		}
		return printJSON(map[string]any{
			"env_disabled": wakeup.EnvDisabled(),
			"env_ready":    wakeup.EnvReady(),
			"prefs":        prefs,
			"events":       events,
		})

	case "opt-out", "opt-in":
		fs := flag.NewFlagSet("wakeup "+sub, flag.ContinueOnError)
		dbPath := fs.String("db", "", "SQLite DB path")
		sessionID := fs.String("session", "", "Target session ID (defaults to ANTIGRAVITY_CONVERSATION_ID)")
		global := fs.Bool("global", false, "Apply globally across all sessions (operator CLI only)")
		reason := fs.String("reason", "", "Optional reason")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		target := strings.TrimSpace(*sessionID)
		if *global || target == wakeup.GlobalOptOutKey {
			if err := requireOperatorCLIContext("wakeup " + sub + " --global"); err != nil {
				return err
			}
			target = wakeup.GlobalOptOutKey
		} else {
			if target == "" {
				target = strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID"))
			}
			if target == "" {
				return errors.New("--session or --global is required")
			}
			// Inside an agent shell, an agent may only toggle opt-out/opt-in for its own session
			// so a peer cannot force-unmute a sibling that opted out.
			if isAgentEnvActive() {
				envCID := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID"))
				envRoot := strings.TrimSpace(os.Getenv("ANTIGRAVITY_ROOT_CONVERSATION_ID"))
				if target != envCID && target != envRoot {
					return fmt.Errorf("agent shell cannot modify wakeup preference for another session %q (allowed: own session or operator CLI)", target)
				}
			}
		}
		st, err := store.Open(*dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		pref, err := wakeup.SetOptOut(ctx, st, target, sub == "opt-in", *reason)
		if err != nil {
			return err
		}
		return printJSON(pref)

	default:
		return fmt.Errorf("unknown wakeup subcommand %q", sub)
	}
}

func runAudit(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("audit", flag.ContinueOnError)
	cwd := fs.String("cwd", "", "Working tree directory (defaults to current directory)")
	baseRef := fs.String("base", "", "Base git ref to diff against (defaults to merge-base or dirty diff)")
	staged := fs.Bool("staged", false, "Scan staged index changes only")
	all := fs.Bool("all", false, "Scan all git-tracked files")
	includeGen := fs.Bool("include-generated", false, "Include generated/lock files normally skipped")
	configPath := fs.String("config", "", "Path to .coord-audit.json config file")
	asJSON := fs.Bool("json", false, "Emit JSON report")
	if err := fs.Parse(args); err != nil {
		return err
	}

	report, err := audit.Run(ctx, audit.Options{
		Workdir:          *cwd,
		BaseRef:          *baseRef,
		ConfigPath:       *configPath,
		Staged:           *staged,
		All:              *all,
		IncludeGenerated: *includeGen,
	})
	if err != nil {
		return err
	}

	if *asJSON {
		if err := printJSON(report); err != nil {
			return err
		}
	} else {
		for _, f := range report.Findings {
			fmt.Printf("%s:%d [%s] %s\n", f.File, f.Line, f.Rule, f.Message)
			if f.Snippet != "" {
				fmt.Printf("  %s\n", f.Snippet)
			}
		}
		status := "PASS"
		if !report.Passed {
			status = "FAIL"
		}
		fmt.Printf("audit %s (mode=%s scanned=%d files / %d lines, %d errors, %d warnings)\n",
			status, report.Mode, report.ScannedFiles, report.ScannedLines, report.ErrorCount, report.WarningCount)
	}
	if !report.Passed {
		return fmt.Errorf("audit failed: %d error(s) found", report.ErrorCount)
	}
	return nil
}

func isAgentEnvActive() bool {
	if strings.TrimSpace(os.Getenv("ANTIGRAVITY_AGENT")) != "" ||
		strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID")) != "" ||
		strings.TrimSpace(os.Getenv("ANTIGRAVITY_ROOT_CONVERSATION_ID")) != "" {
		return true
	}
	return hasAntigravityLanguageServerAncestor()
}

// hasAntigravityLanguageServerAncestor provides defense-in-depth against agent shells stripping
// ANTIGRAVITY_* env vars (via env -i, unset, python3 os.environ.clear(), etc.) by inspecting
// the OS process parent chain for Antigravity's language_server process.
func hasAntigravityLanguageServerAncestor() bool {
	pid := os.Getppid()
	for hop := 0; hop < 12 && pid > 1; hop++ {
		out, err := exec.Command("ps", "-o", "ppid=,command=", "-p", strconv.Itoa(pid)).Output()
		if err != nil {
			return false
		}
		line := strings.TrimSpace(string(out))
		if line == "" {
			return false
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return false
		}
		cmdStr := strings.ToLower(strings.Join(fields[1:], " "))
		if strings.Contains(cmdStr, "/antigravity.app/") && strings.Contains(cmdStr, "language_server") {
			return true
		}
		if strings.Contains(cmdStr, "language_server") && strings.Contains(cmdStr, "antigravity") {
			return true
		}
		nextPPID, err := strconv.Atoi(fields[0])
		if err != nil || nextPPID <= 1 || nextPPID == pid {
			return false
		}
		pid = nextPPID
	}
	return false
}
