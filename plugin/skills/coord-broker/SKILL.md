---
name: coord-broker
description: >-
  Coordinate parallel Antigravity/CLI sessions via a local SQLite WAL registry,
  zero-pollution 3-way git merge-tree conflict detection, bounded 3-round
  negotiation, exclusive resource locks, zero-token event watchers, OS kernel
  safety controls (kill switch, AST hypervisor, invariants, snapshots, ship
  train, mesh), opt-in pre-commit guard, and the multilingual Coord Broker
  Decision Queue Control Room MCP App.
---

# Coord Broker

Use `coord-broker` whenever multiple agent sessions work on the same repository, when claiming deploy/merge/migration locks, when waiting on external CI/MR/HTTP/session events, or when managing autonomous promotion and safety controls through the Control Room.

## MCP Tools (on-demand coordination & kernel controls)

- `coord_register_session` — register `session_id`, `repo_root`, `worktree_path`, `branch`, `status`, `summary`, `claimed_paths`, `claimed_resources`.
- `coord_list_active_sessions` — reconcile registered sessions with live git worktrees and surface `merge_conflict` / `clean_merge` / `overlap_only` collisions.
- `coord_claim_resource` / `coord_release_resource` — acquire/release exclusive non-file leases (e.g. `deploy:staging`, `merge:main`, `migration:0014`).
- `coord_coordinate_session` / `coord_reply_coordination` / `coord_get_thread` / `coord_commit_coordination` — run bounded 3-round horizontal negotiations with per-pair deadlock prevention (allowing concurrent threads across distinct peers) and atomic ownership updates (auto-escalates on round 4). Automatically enqueues a cooldown- and loop-guarded official `agentapi send-message` wake for idle peers unless `auto_wake: false` or opted out.
- `coord_set_pending_external` — declare/clear an external wait so the `Stop` guard keeps the session honest.
- `coord_yield_until` — arm a zero-token `sleep_ticket` with CAS `fence_epoch` and `idempotency_key` for reactive wakeup.
- `coord_enqueue_ship` / `coord_train_status` — enqueue a branch into the Autonomous Ship Train (immutable pin, never mutates user branch) and inspect train/queue state.
- `coord_register_invariant` / `coord_promote_immunity` / `coord_override_invariant` — manage machine-checkable invariant firewall rules and single-session overrides.
- `coord_alloc_sequence` — atomically reserve the next monotonic migration sequence number (`00016` after `00015`).
- `coord_goal_lock` / `coord_goal_add_obligation` / `coord_goal_verify` / `coord_goal_status` / `coord_goal_record_evidence` / `coord_goal_record_defect` — native Go Traceknot Proof-Carrying Goal Contract engine: freeze immutable `Test Basis` + `Mandatory Obligations` (monotonic SHA-256 ratchet; anti-theater rejects trivial no-op verifiers), automatically attach `OBL-AUTO-HARDCODING-AUDIT` (`coord-broker audit`) on all goals plus `OBL-AUTO-ADVERSARIAL-ZT-QA` on `release` goals and `local -> release` upgrades, execute `HEAD`+worktree snapshot-bound verification, and enforce delivery (`git push` / MR create) and false-completion Stop gates regardless of Orchestrator or Swarm mode. Only operator CLI (`coord-broker goal unlock|accept-risk`) or Control Room UI can unlock or accept risk.
- `coord_open_board` — open the interactive multilingual **Coord-chan Decision Queue Control Room** MCP App (`en` / `ko` / `zh` / `ja`) in the side pane (`aux_pane`) or full page (`global`), featuring the Global 3-Level Kill Switch bar, Repo Filter + Cross-Repo Pending indicator, Unified Decision Queue (`[Approve]`/`[Reject]`/`[Downgrade]`, Traceknot obligations/defects, escalated threads), Session Detail Drawer, and collapsible Mesh Telemetry drawer. Operator actions (`approve_obligation`, `accept_risk`, `resolve_decision`, `unlock_goal`, `resolve_thread`) automatically enqueue `wakeup_events` so the bundled `wakeup worker` sidecar wakes idle Antigravity sessions immediately (batching multi-obligation approvals until actionable, or injecting an urgent notice when already running).

## CLI Utilities

```bash
# Zero-token blocking watchers (prefer over blind >60s schedule timers)
coord-broker watch gitlab-pipeline --project <ORG/REPO> --pipeline <ID>
coord-broker watch gitlab-job --project <ORG/REPO> --job <ID>
coord-broker watch gitlab-mr --project <ORG/REPO> --iid <IID> --until merged|pipeline-done
coord-broker watch http --url <URL> --expect 200
coord-broker watch session --id <SESSION_ID> --until done,blocked
coord-broker watch resource --repo <REPO_ROOT> --name <RESOURCE>

# Unified daemon supervisor, reactive waiter, and signed exec gate
coord-broker daemon run|install-unit|pause|resume|healthz [--db PATH] [--sock PATH] [--lock PATH]
coord-broker wait-ticket --ticket <ID> [--sock PATH] [--timeout 30m]
coord-broker exec --verdict-file <PATH> [--db PATH] [--operator-pub <B64>] -- <argv...>

# Global 3-level kill switch & delegation lease verification
coord-broker kill --level 1|2|3 --reason <TEXT> [--db PATH]
coord-broker unkill --operator-pub <B64> --sig <B64> --nonce <N> --epoch <E> [--db PATH]
coord-broker delegate verify --file <PATH> --operator-pub <B64> [--db PATH]

# Autonomous Ship Train, Invariant Firewall, CoW Snapshots, and Tailnet Mesh
coord-broker train status|enqueue [--db PATH] [--repo PATH] ...
coord-broker invariant list|alerts [--db PATH] [--repo PATH] [--session ID]
coord-broker snapshot list|create|restore [--db PATH] [--session ID] ...
coord-broker mesh status|repouid [--db PATH] [--origin URL]

# Native Traceknot Goal Contracts (Proof-Carrying Inner Loop)
coord-broker goal lock --file GOAL.json [--db PATH]
coord-broker goal add --goal <GOAL_ID> --file ADDITIONS.json [--db PATH]
coord-broker goal verify --goal <GOAL_ID>|--session <SID> [--wt PATH] [--db PATH]
coord-broker goal status [--session <SID>] [--wt PATH] [--db PATH]
coord-broker goal unlock --goal <GOAL_ID> --reason <TEXT> [--by operator:cli] [--db PATH]
coord-broker goal accept-risk --goal <GOAL_ID> --target <DEFECT_ID> --reason <TEXT> --mitigation <TEXT> [--ttl 24h] [--db PATH]

# Official agentapi auto-wake worker (bundled as Antigravity Plugin Sidecar) & opt-out controls
coord-broker wakeup worker [--interval 1s] [--db PATH]
coord-broker wakeup drain [--db PATH]
coord-broker wakeup status [--limit 20] [--db PATH]
coord-broker wakeup opt-out [--session <SID> | --global] [--reason <TEXT>] [--db PATH]
coord-broker wakeup opt-in [--session <SID> | --global] [--db PATH]

# Pure-Go diff-scoped hardcoding & hygiene auditor (optional .coord-audit.json)
coord-broker audit [--cwd PATH] [--base REF] [--staged] [--all] [--config PATH] [--json]

# Opt-in pre-commit guard, pruning, and status
coord-broker guard pre-commit [--cwd PATH] [--session ID] [--json]
coord-broker prune [--stale-minutes 20]
coord-broker status [--repo PATH] [--include-done] [--friction] [--since 24h]
```

## Automatic Lifecycle Hooks

- `SessionStart` / `PreInvocation` — registers heartbeats, reopens resumed `done` sessions, checks urgent `session_injections` (bypassing the `%5` mid-turn throttle and debounce), surfaces Overseer notes, unread `invariant_alerts`, conflicts, and stalled siblings.
- `PreToolUse` (`schedule|edit_file|write_file|run_command|coord_.*|gitlab_create_merge_request|call_mcp_tool`) — enforces Global Kill Switch, Zero-Secret-Exfiltration guard (Hard Axiom plaintext secret files & high-confidence tokens always blocked; code-aware heuristic `secret_pattern` with 1-shot Control Room `L3_SECRET_HEURISTIC_APPROVAL` safety valve & `.coord-policy.json` `secret_guard_ignore_paths`), Traceknot Delivery Gate on `git push` / MR creation (skipping duplicate Auto-Goal when snapshot is `AlreadyVerified`), 5s `exec_ticket`, optional AST Hypervisor (`COORD_HYPERVISOR_ENFORCE=1`), `mvcc.GeneratorGuard`, live-filtered Option A sibling conflict guard (with cross-worktree advisory downgrade for generated files & `.coord-policy.json` `advisory_only_paths`), `>60s` blind timer guard, and `hook_denials` friction telemetry.
- `PostToolUse` (`edit_file|write_file|run_command|call_mcp_tool|.*coord_(coordinate_session|reply_coordination)`) — records edited paths into `touched_paths` (auto-reset on branch switch), heuristically auto-locks a default Traceknot Goal Contract once 2+ code files (or 1 high-risk path) are edited (unless `COORD_DISABLE_AUTO_GOAL=1` or subagent), emits `ToolEvent` telemetry, passively extracts async `pending_external` waits (ignoring synchronously completed deploy commands), and opportunistically drains pending `agentapi` auto-wake events (auto-rerouting subagent wakes to their root session).
- `Stop` — skips child subagents; prevents false completion claims against unmet locked Traceknot Goal Contracts (while allowing honest `BLOCKED`/`FAIL`/user-wait reports), un-replied coordination threads, and false-wait replies.

## Notes

- Configure optional per-repo `.coord-policy.json` with `tier0_exact_paths`, `tier0_dir_prefixes`, `serial_merge_train_prefixes`, `protected_paths`, `advisory_only_paths`, and `secret_guard_ignore_paths` (heuristic-only; never bypasses Hard Axiom tokens).

- Set `COORD_STALLED_MINUTES` (default `15`) to tune stalled-session detection threshold (`RUN_STATE_IDLE` while `implementing`/`coordinating`/`blocked` or waiting on `pending_external`).
- Set `COORD_BROKER_SOCK` to override the default Unix domain socket path (`~/.local/state/coord-broker/brokerd.sock`).
- Set `COORD_GENERATED_GLOBS` (comma-separated globs) to enable direct-edit blocking on generated output paths in `PreToolUse`.
- Set `GITLAB_TOKEN` (and optional `GITLAB_API_URL`, `GITLAB_PROJECT`) in your environment when watching GitLab CI resources.
- Set `COORD_EDITOR` (`rscode`, `vscode`, `cursor`, `windsurf`, `zed`) to choose which local editor opens worktrees and files from the board UI.
- Set `COORD_DISABLE_AUTO_GOAL=1` to opt out of heuristic Auto-Goal locking on edits and delivery gates.
- Set `COORD_BROKER_DB` to override the default SQLite path (`~/.local/state/coord-broker/broker.db`).
