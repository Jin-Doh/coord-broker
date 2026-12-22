<div align="center">
  <img src="plugin/assets/logo.png" width="112" height="112" alt="Coord Broker Logo" />
  <h1>Coord Broker</h1>
  <p><strong>Multi-session coordination broker, zero-pollution 3-way worktree conflict detector, zero-token CI/event watchers, and interactive MCP App control room for AI coding agents.</strong></p>
  <p>
    <a href="README.md">English</a> ·
    <a href="README.ko.md">한국어</a> ·
    <a href="README.zh-CN.md">简体中文</a> ·
    <a href="README.ja.md">日本語</a>
  </p>
  <p>
    <a href="https://github.com/Jin-Doh/coord-broker/actions/workflows/ci.yml"><img src="https://github.com/Jin-Doh/coord-broker/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
    <a href="https://github.com/Jin-Doh/coord-broker/releases"><img src="https://img.shields.io/github/v/release/Jin-Doh/coord-broker" alt="Release" /></a>
    <a href="LICENSE"><img src="https://img.shields.io/github/license/Jin-Doh/coord-broker" alt="MIT License" /></a>
  </p>
</div>

---

## Why Coord Broker?

When you run multiple AI coding agent sessions (such as Antigravity) against the same repository across Git worktrees, three problems happen repeatedly:

1. **Duplicate analysis & conflicting edits** — two sessions touch the same module or file without seeing each other's scope.
2. **Implementation order inversion** — a later session starts editing before an earlier design session finishes.
3. **Blind polling timers & lost waits** — agents promise to wait for CI/deploy jobs and either exit silently or burn tokens on blind timers.

**Coord Broker** fixes all three with a single local Go binary (`SQLite WAL`, zero external daemons) packaged as an **Antigravity plugin**.

## Key Features

- **Shared SQLite WAL Session Registry** — tracks active sessions, branches, worktrees, claimed paths, exclusive resource locks, and delegated issues.
- **Zero-Pollution 3-Way Worktree Conflict Detection** — runs `git merge-tree --write-tree` using a temporary `GIT_INDEX_FILE` + `GIT_OBJECT_DIRECTORY` + `GIT_ALTERNATE_OBJECT_DIRECTORIES`. Detects uncommitted dirty same-line conflicts (`merge_conflict`) vs. auto-mergeable edits (`clean_merge`) with **zero objects written** to your real `.git/objects`.
- **Bounded 3-Round Horizontal Coordination** — lexicographical deadlock prevention, automatic round-4 escalation, and atomic ownership commits.
- **Zero-Token Blocking Event Watchers** — `coord-broker watch` monitors GitLab pipelines/jobs/MRs, HTTP health endpoints, sibling sessions, and resource lock releases without wasting LLM turns.
- **Antigravity Lifecycle Hooks** — `SessionStart`, `PreInvocation` (sibling conflict notice, stalled session alerts, Overseer directive injection), `PreToolUse` (Option A edit/commit/push conflict guard, optional `COORD_PROTECTED_PATHS`, blind `>60s` timer guard, Kill Switch, opt-in AST Hypervisor), `PostToolUse` (auto-tracks `touched_paths`), and multilingual `Stop` guard. Automatically skips child subagents inside shared `.gemini/antigravity/worktrees/` worktrees.
- **Opt-In AST Hypervisor & OS Sandbox (`v0.2.0`)** — `mvdan.cc/sh/v3` shell AST analyzer (`COORD_HYPERVISOR_ENFORCE=1`): allows read-only SSH inspection (`systemctl status`, `journalctl`, `docker ps/logs`, `git -C ... status`) while gating mutating/opaque Tier 3 commands behind single-use Control Room approvals or Ed25519-signed `coord-broker exec` verdicts. Fail-closed macOS Seatbelt allowlist & Linux `bubblewrap` sandbox.
- **CoW Snapshots & Worktree Forking (`v0.2.0`)** — APFS/reflink `clonefile` checkpoints with WAL-safe SQLite `VACUUM INTO` backups, sparse-bomb protection, rollback, and isolated CoW forks (`coord-broker snapshot`).
- **Interactive Multilingual MCP App Control Room** — opens in the Antigravity right side pane (`aux_pane`) or left sidebar (`global`) with **Global Kill Switch bar**, **Primary Decision Queue** (1-click Approve/Downgrade/Reject for `L3_MUTATION_APPROVAL`), stalled badges, **English, Korean, Simplified Chinese, and Japanese** UI, Overseer 1-line notes, and direct local editor launch (**RSCode / VS Code / Cursor / Windsurf / Zed**).

---

## Quick Install (Antigravity Plugin)

### One-command install (recommended)

```bash
curl -fsSL https://raw.githubusercontent.com/Jin-Doh/coord-broker/main/scripts/install.sh | bash
```

This downloads the prebuilt release archive matching your OS/architecture (`darwin`/`linux`, `arm64`/`amd64`), verifies its SHA-256 checksum, installs the plugin bundle (including `assets/logo.png`, `mcp_config.json`, `hooks.json`, and `skills/coord-broker/SKILL.md`) into `~/.gemini/config/plugins/coord-broker/`, and symlinks `~/.local/bin/coord-broker`.

### Install from a specific release or local source

```bash
# Build from local clone
git clone https://github.com/Jin-Doh/coord-broker.git
cd coord-broker
./scripts/install.sh --from-local .

# Uninstall (add --purge-data to remove SQLite state as well)
./scripts/uninstall.sh
```

After installation, open **Antigravity → Plugins** to verify **Coord Broker** appears with its icon, then launch the board from the side pane **+** menu or left sidebar.

---

## MCP Tools

| Tool | Purpose |
| --- | --- |
| `coord_register_session` | Register or update session metadata, status, `claimed_paths`, and `claimed_resources` |
| `coord_list_active_sessions` | Reconcile active sessions against live git worktrees and 3-way conflict severity |
| `coord_claim_resource` / `coord_release_resource` | Acquire or release exclusive non-file leases (`deploy:*`, `merge:*`, `migration:*`) |
| `coord_coordinate_session` | Open or advance a bounded 3-round coordination thread |
| `coord_reply_coordination` | Reply to an active coordination thread (auto-escalates after round 3) |
| `coord_get_thread` | Read full thread history and round payloads |
| `coord_commit_coordination` | Finalize agreed ownership updates atomically or escalate |
| `coord_set_pending_external` | Declare or clear an active external wait |
| `coord_open_board` | Open the interactive **Coord-chan Control Room** MCP App dashboard |

*(Additional app-only tools power live refresh, pruning, lock release, Overseer notes, and editor launch inside the board iframe.)*

## CLI Reference

```bash
# Zero-token blocking watchers
coord-broker watch gitlab-pipeline --project <ORG/REPO> --pipeline <ID>
coord-broker watch gitlab-job --project <ORG/REPO> --job <ID>
coord-broker watch gitlab-mr --project <ORG/REPO> --iid <IID> --until merged|pipeline-done
coord-broker watch http --url https://example.com/healthz --expect 200
coord-broker watch session --id <SESSION_ID> --until done,blocked
coord-broker watch resource --repo <REPO_ROOT> --name deploy:staging

# Opt-in pre-commit guard (safe with custom core.hooksPath)
coord-broker guard pre-commit [--cwd PATH] [--session ID] [--json]

# Prune finished subagents, archived chats, and idle sessions
coord-broker prune [--stale-minutes 20]

# Inspect registry JSON
coord-broker status [--repo PATH] [--include-done]
```

## Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `COORD_BROKER_DB` | `~/.local/state/coord-broker/broker.db` | Custom SQLite database path |
| `COORD_EDITOR` | Auto-detect (`rscode`, `vscode`, `cursor`, `windsurf`, `zed`) | Preferred editor launched from board UI |
| `GITLAB_TOKEN` | — | Token used by `watch gitlab-*` (kept in memory only) |
| `GITLAB_API_URL` | `https://gitlab.com/api/v4` | Custom GitLab REST API v4 endpoint |
| `GITLAB_PROJECT` | — | Default GitLab project path when `--project` is omitted |

## Development

```bash
cd ui && npm ci && npm run build
cd .. && go vet ./... && go test -race -count=1 ./...
```

## License

MIT License — see [LICENSE](LICENSE).
