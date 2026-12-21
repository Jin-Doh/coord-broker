---
name: coord-broker
description: >-
  Coordinate parallel Antigravity/CLI sessions via a local SQLite WAL registry,
  zero-pollution 3-way git merge-tree conflict detection, bounded 3-round
  negotiation, exclusive resource locks, zero-token event watchers, opt-in
  pre-commit guard, and the interactive multilingual Coord Broker MCP App board.
---

# Coord Broker

Use `coord-broker` whenever multiple agent sessions work on the same repository, when claiming deploy/merge/migration locks, when waiting on external CI/MR/HTTP/session events, or when inspecting active worktrees visually.

## MCP Tools (on-demand coordination)

- `coord_register_session` — register `session_id`, `repo_root`, `worktree_path`, `branch`, `status`, `summary`, `claimed_paths`, `claimed_resources`.
- `coord_list_active_sessions` — reconcile registered sessions with live git worktrees and surface `merge_conflict` / `clean_merge` / `overlap_only` collisions.
- `coord_claim_resource` / `coord_release_resource` — acquire/release exclusive non-file leases (e.g. `deploy:staging`, `merge:main`, `migration:0014`).
- `coord_coordinate_session` / `coord_reply_coordination` / `coord_get_thread` / `coord_commit_coordination` — run bounded 3-round horizontal negotiations with lexicographical deadlock prevention and atomic ownership updates (auto-escalates on round 4).
- `coord_set_pending_external` — declare/clear an external wait so the `Stop` guard keeps the session honest.
- `coord_open_board` — open the interactive multilingual **Coord-chan Control Room** MCP App (`en` / `ko` / `zh` / `ja`) in the side pane (`aux_pane`) or full page (`global`).

## CLI Utilities

```bash
# Zero-token blocking watchers (prefer over blind >60s schedule timers)
coord-broker watch gitlab-pipeline --project <ORG/REPO> --pipeline <ID>
coord-broker watch gitlab-job --project <ORG/REPO> --job <ID>
coord-broker watch gitlab-mr --project <ORG/REPO> --iid <IID> --until merged|pipeline-done
coord-broker watch http --url <URL> --expect 200
coord-broker watch session --id <SESSION_ID> --until done,blocked
coord-broker watch resource --repo <REPO_ROOT> --name <RESOURCE>

# Opt-in pre-commit guard (checks staged files against sibling claimed_paths; never alters core.hooksPath)
coord-broker guard pre-commit [--cwd PATH] [--session ID] [--json]

# Prune finished child subagents, archived conversations, and stale idle sessions
coord-broker prune [--stale-minutes 20]

# Inspect registry JSON
coord-broker status [--repo PATH] [--include-done]
```

## Notes

- Set `GITLAB_TOKEN` (and optional `GITLAB_API_URL`, `GITLAB_PROJECT`) in your environment when watching GitLab CI resources.
- Set `COORD_EDITOR` (`rscode`, `vscode`, `cursor`, `windsurf`, `zed`) to choose which local editor opens worktrees and files from the board UI.
- Set `COORD_BROKER_DB` to override the default SQLite path (`~/.local/state/coord-broker/broker.db`).
