package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/bridge"
	"github.com/Jin-Doh/coord-broker/internal/hooks"
	"github.com/Jin-Doh/coord-broker/internal/mcpserver"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/store"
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
	case "guard":
		err = runGuard(ctx, os.Args[2:])
	case "prune":
		err = runPrune(ctx, os.Args[2:])
	case "status":
		err = runStatus(ctx, os.Args[2:])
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
  coord-broker hook session-start|pre-invocation|pre-tool-use|stop
  coord-broker guard pre-commit [--cwd PATH] [--session ID] [--db PATH] [--json]
  coord-broker prune [--db PATH] [--stale-minutes 20]
  coord-broker bridge --master-url URL [--once] [--interval 15s]
  coord-broker status [--repo PATH] [--include-done]`)
}

func runServeMCP(ctx context.Context, args []string) error {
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
		out, err = hooks.HandlePreToolUse(in)
	case "session-start", "pre-invocation", "stop":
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
	dbPath := fs.String("db", "", "SQLite DB path")
	masterURL := fs.String("master-url", os.Getenv("COORD_BRIDGE_URL"), "Remote handoff bridge base URL")
	authToken := fs.String("token", os.Getenv("COORD_BRIDGE_TOKEN"), "Bearer token for remote handoff bridge API")
	once := fs.Bool("once", false, "Run one poll iteration and exit")
	interval := fs.Duration("interval", 15*time.Second, "Poll interval")
	ergoBin := fs.String("ergo-bin", bridge.DefaultWorkerBin(), "Path to optional opencode-acp-mcp worker binary")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*masterURL) == "" {
		return errors.New("--master-url (or COORD_BRIDGE_URL) is required")
	}

	st, err := store.Open(*dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	br := bridge.New(st, bridge.Config{
		MasterURL: *masterURL,
		AuthToken: *authToken,
		LSAddress: os.Getenv("ANTIGRAVITY_LS_ADDRESS"),
		CSRFToken: os.Getenv("ANTIGRAVITY_CSRF_TOKEN"),
		ErgoBin:   *ergoBin,
	})

	if *once {
		n, pollErr := br.PollOnce(ctx)
		if pollErr != nil {
			return pollErr
		}
		fmt.Printf("{\"processed\":%d}\n", n)
		return nil
	}

	ticker := time.NewTicker(*interval)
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
			return nil
		case <-ticker.C:
		}
	}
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
}

func runStatus(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	dbPath := fs.String("db", "", "SQLite DB path")
	repo := fs.String("repo", "", "Optional git repo root for worktree reconciliation")
	includeDone := fs.Bool("include-done", false, "Include done sessions")
	if err := fs.Parse(args); err != nil {
		return err
	}

	resolvedDB := *dbPath
	if resolvedDB == "" {
		resolvedDB = store.DefaultDBPath()
	}
	st, err := store.Open(resolvedDB)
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

	b, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(b))
	return nil
}
