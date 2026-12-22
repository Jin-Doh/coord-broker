---
name: coord-broker
description: Coordinate parallel Antigravity/CLI sessions via a local SQLite WAL registry, zero-pollution 3-way git merge-tree conflict detection, Option A edit/commit/push guards, opt-in AST hypervisor & OS sandbox, CoW checkpoints, and the multilingual Coord Broker Control Room MCP App.
---

# Coord Broker (`v0.2.0`)

Use Coord Broker whenever multiple agent sessions work in parallel against the same Git repository.

## Core MCP Tools
- `coord_register_session` — register branch, worktree, status, `claimed_paths`, `claimed_resources`.
- `coord_list_active_sessions` — reconcile active/stalled sessions and 3-way worktree conflicts.
- `coord_claim_resource` / `coord_release_resource` — acquire/release exclusive leases (`deploy:*`, `merge:*`, `migration:*`).
- `coord_coordinate_session` / `coord_reply_coordination` / `coord_get_thread` / `coord_commit_coordination` — bounded 3-round negotiation (2-party participation required for `agreed=true`).
- `coord_set_pending_external` — declare or clear external waits.
- `coord_open_board` — open the multilingual Control Room dashboard (Kill Switch bar, Decision Queue, sessions, conflicts, threads, locks).

## Lifecycle Hooks & Safety Controls
- `PreToolUse` (`schedule|edit_file|write_file|run_command|coord_.*`):
  - Blocks blind `>60s` polling timers for CI/deploy waits.
  - Enforces Option A conflict guard on `edit_file`/`write_file` and `git commit`/`git push` (respecting `COORD_PROTECTED_PATHS` when configured; skipping parent/subagent co-edits inside the same `.gemini/antigravity/worktrees/` worktree).
  - Enforces Global Kill Switch (`LEVEL_2`/`LEVEL_3` blocks mutations fail-closed).
  - Opt-in AST Hypervisor (`COORD_HYPERVISOR_ENFORCE=1` or `daemon_flags['hypervisor_enforce']=1`): allows read-only SSH inspection (`systemctl status`, `journalctl`, `docker ps/logs`, `git -C ... status`, etc.), blocks mutating/opaque Tier 3 commands, and queues deduplicated single-use `L3_MUTATION_APPROVAL` cards in the Control Room Decision Queue.
- `PostToolUse` (`edit_file|write_file`): automatically tracks `touched_paths`.
- `Stop`: blocks idle exits with pending external waits, open coordination threads, or multilingual false-wait replies.

## CLI Reference
```bash
coord-broker serve-mcp [--db PATH]
coord-broker watch gitlab-pipeline|gitlab-job|gitlab-mr|http|session|resource ...
coord-broker hook session-start|pre-invocation|pre-tool-use|post-tool-use|stop
coord-broker guard pre-commit [--cwd PATH] [--session ID] [--db PATH] [--json]
coord-broker prune [--db PATH] [--stale-minutes 20]
coord-broker bridge --master-url URL [--once] [--interval 15s]
coord-broker status [--repo PATH] [--include-done]
coord-broker exec --verdict-file PATH [--db PATH] [--operator-pub B64] -- <argv...>
coord-broker kill --level 1|2|3 --reason TEXT [--db PATH]
coord-broker unkill --operator-pub B64 --sig B64 --nonce N --epoch E [--db PATH]
coord-broker delegate verify --file PATH --operator-pub B64 [--db PATH]
coord-broker snapshot list|create|restore [--db PATH] [--session ID] ...
```
