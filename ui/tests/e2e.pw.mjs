import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright-core";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const boardHtmlPath = path.resolve(__dirname, "../../internal/mcpserver/ui_dist/board.html");
const defaultScreenshotDir =
  process.env.E2E_SCREENSHOT_DIR ||
  path.join(os.tmpdir(), "coord-broker-ui-e2e");

function findChromiumExecutable() {
  if (process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH) {
    return process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH;
  }
  const cacheDirs = [
    path.join(os.homedir(), "Library/Caches/ms-playwright"),
    path.join(os.homedir(), ".cache/ms-playwright"),
  ];
  for (const dir of cacheDirs) {
    if (!fs.existsSync(dir)) continue;
    const entries = fs.readdirSync(dir).sort().reverse();
    for (const entry of entries) {
      if (entry.startsWith("chromium_headless_shell-")) {
        const candidates = [
          path.join(dir, entry, "chrome-headless-shell-mac-arm64/chrome-headless-shell"),
          path.join(dir, entry, "chrome-headless-shell-mac-x64/chrome-headless-shell"),
          path.join(dir, entry, "chrome-linux/headless_shell"),
        ];
        for (const c of candidates) {
          if (fs.existsSync(c)) return c;
        }
      }
      if (entry.startsWith("chromium-")) {
        const candidates = [
          path.join(dir, entry, "chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing"),
          path.join(dir, entry, "chrome-mac-x64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing"),
          path.join(dir, entry, "chrome-linux/chrome"),
        ];
        for (const c of candidates) {
          if (fs.existsSync(c)) return c;
        }
      }
    }
  }
  return undefined;
}

function buildHostHarnessHtml() {
  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Coord Broker MCP App E2E Host</title>
  <style>
    html, body { margin: 0; padding: 0; width: 100%; height: 100%; overflow: hidden; background: #0b0f16; }
    iframe { border: 0; width: 100%; height: 100%; display: block; }
  </style>
</head>
<body>
  <iframe id="board-frame" src="/board.html" title="Coord Broker Board"></iframe>
  <script>
    const now = new Date().toISOString();
    const future = new Date(Date.now() + 3600 * 1000).toISOString();

    const state = {
      calls: [],
      filterRepo: "",
      oblApproved: false,
      riskAccepted: false,
      waivers: [
        {
          waiver_id: "waiv-init-1",
          repo_root: "/repo/coord-broker",
          session_a: "sess-alpha-1111",
          session_b: "sess-beta-2222",
          path_prefix: "docs/",
          reason: "Docs parallel editing allowed",
          granted_by: "operator",
          expires_at: future,
          created_at: now,
        },
      ],
    };
    window.__E2E_STATE__ = state;

    function buildSnapshot(repoFilter = state.filterRepo) {
      const allDecisions = [
        {
          decision_id: "dec-l3-open",
          source: "policy",
          kind: "L3_MUTATION_APPROVAL",
          tier: "L3",
          repo_uid: "/repo/coord-broker",
          repo_name: "coord-broker",
          session_id: "sess-alpha-1111",
          session_label: "Control Room Unified Queue & Drawer",
          diff_tree_hash: "ast9876543210",
          title: "Approve production migration",
          evidence: { command: "coord-broker migrate --apply" },
          status: "pending",
          hit_count: 3,
          expires_at: future,
          created_at: now,
          updated_at: now,
        },
        {
          decision_id: "dec-l3-sig",
          source: "policy",
          kind: "L3_MUTATION_APPROVAL",
          tier: "L3",
          repo_uid: "/repo/service-api",
          repo_name: "service-api",
          session_id: "sess-alpha-1111",
          session_label: "Control Room Unified Queue & Drawer",
          operator_sig_required: true,
          diff_tree_hash: "ast5555666677",
          title: "Signed L3 prod release",
          status: "pending",
          expires_at: future,
          created_at: now,
          updated_at: now,
        },
        {
          decision_id: "tk-obl:goal-alpha-01:OBL-02",
          source: "traceknot_obligation",
          kind: "TRACEKNOT_OBLIGATION_APPROVAL",
          tier: "L2",
          repo_uid: "/repo/coord-broker",
          repo_name: "coord-broker",
          session_id: "sess-alpha-1111",
          session_label: "Control Room Unified Queue & Drawer",
          goal_id: "goal-alpha-01",
          obligation_id: "OBL-02",
          snapshot_id: "snap-9999",
          contract_hash: "chash-1234567890",
          title: "Approve obligation OBL-02",
          evidence: { obligation_summary: "Independent operator review" },
          status: state.oblApproved ? "approved" : "pending",
          created_at: now,
          resolved_at: state.oblApproved ? now : undefined,
        },
        {
          decision_id: "tk-def:goal-alpha-01:DEF-01",
          source: "traceknot_defect",
          kind: "TRACEKNOT_DEFECT_RISK",
          tier: "L2",
          repo_uid: "/repo/coord-broker",
          repo_name: "coord-broker",
          session_id: "sess-alpha-1111",
          session_label: "Control Room Unified Queue & Drawer",
          goal_id: "goal-alpha-01",
          defect_id: "DEF-01",
          title: "Accept minor flicker defect risk",
          status: state.riskAccepted ? "approved" : "pending",
          created_at: now,
          resolved_at: state.riskAccepted ? now : undefined,
        },
        {
          decision_id: "thr-dec:thr-esc-001",
          source: "coord_thread",
          kind: "ESCALATED_CONFLICT_OR_BISECT",
          tier: "L2",
          repo_uid: "/repo/coord-broker",
          repo_name: "coord-broker",
          session_id: "sess-alpha-1111",
          session_label: "Control Room Unified Queue & Drawer",
          thread_id: "thr-esc-001",
          title: "Resolve escalated conflict thread",
          status: "pending",
          created_at: now,
        },
        {
          decision_id: "dec-hist-consumed",
          source: "policy",
          kind: "L3_MUTATION_APPROVAL",
          tier: "L3",
          repo_uid: "/repo/coord-broker",
          repo_name: "coord-broker",
          diff_tree_hash: "ast-consumed-1",
          title: "Earlier consumed approval",
          status: "consumed",
          created_at: now,
          resolved_at: now,
        },
        {
          decision_id: "dec-hist-expired-old",
          source: "policy",
          kind: "L3_MUTATION_APPROVAL",
          tier: "L3",
          repo_uid: "/repo/coord-broker",
          repo_name: "coord-broker",
          session_id: "sess-alpha-1111",
          diff_tree_hash: "ast-expired-dup",
          title: "Older stale expired approval",
          status: "expired",
          created_at: new Date(Date.now() - 3600 * 1000).toISOString(),
          resolved_at: new Date(Date.now() - 3600 * 1000).toISOString(),
        },
        {
          decision_id: "dec-hist-expired",
          source: "policy",
          kind: "L3_MUTATION_APPROVAL",
          tier: "L3",
          repo_uid: "/repo/coord-broker",
          repo_name: "coord-broker",
          session_id: "sess-alpha-1111",
          diff_tree_hash: "ast-expired-dup",
          title: "Stale expired approval",
          status: "expired",
          created_at: now,
          resolved_at: now,
        },
      ];
      const decisions = repoFilter
        ? allDecisions.filter((d) => d.repo_uid === repoFilter)
        : allDecisions;

      const passedCount = state.oblApproved ? 9 : 8;
      const openDefects = state.riskAccepted ? 0 : 1;
      const awaitingApproval = !state.oblApproved && state.riskAccepted;
      const verdict = state.oblApproved
        ? state.riskAccepted
          ? "PASS_WITH_ACCEPTED_RISK"
          : "PASS"
        : awaitingApproval
          ? "INCOMPLETE"
          : "BLOCKED";

      const pendingAll = allDecisions.filter((d) => d.status === "pending").length;
      const pendingFiltered = decisions.filter((d) => d.status === "pending").length;
      const otherReposPending = repoFilter ? Math.max(0, pendingAll - pendingFiltered) : 0;

      return {
        generated_at: new Date().toISOString(),
        filter_repo: repoFilter,
        repos: ["/repo/coord-broker", "/repo/service-api"],
        warnings: ["Snapshot telemetry: 1 stale blocked worktree detected"],
        kill_switch: {
          level: 0,
          kill_epoch: 1,
          safe_halt: false,
          updated_at: now,
        },
        budgets: [
          {
            scope: "global",
            auto_prs_hour: 1,
            max_auto_prs_hour: 5,
            auto_deploys_l1_day: 0,
            auto_deploys_l2_day: 0,
            tokens_used_day: 14500,
            max_tokens_day: 100000,
            active_healers: 0,
            max_active_healers: 2,
          },
        ],
        sessions: [
          {
            session: {
              session_id: "sess-alpha-1111",
              repo_root: "/repo/coord-broker",
              worktree_path: "/repo/wt-alpha",
              branch: "feat/control-room-v2",
              title: "Control Room Unified Queue & Drawer",
              behind_main: 1,
              status: "implementing",
              summary: "Shipping isolated drawer and unified decision queue",
              claimed_paths: ["ui/src/main.ts", "ui/src/styles.css"],
              claimed_resources: [],
              delegated_issues: [],
              updated_at: now,
              heartbeat_at: now,
            },
            conflicts: [
              {
                other_session_id: "sess-beta-2222",
                overlap_paths: ["ui/src/main.ts"],
                severity: "merge_conflict",
                merge_conflict_files: ["ui/src/main.ts"],
                waived: state.waivers.some((w) => w.path_prefix === "ui/src/main.ts"),
                waiver_ids: state.waivers.filter((w) => w.path_prefix === "ui/src/main.ts").map((w) => w.waiver_id),
              },
            ],
          },
          {
            session: {
              session_id: "sess-beta-2222",
              repo_root: "/repo/coord-broker",
              worktree_path: "/repo/wt-beta",
              branch: "fix/styles-cleanup",
              title: "Styles Cleanup Peer",
              behind_main: 0,
              status: "blocked",
              summary: "Blocked waiting for merge coordination",
              claimed_paths: ["ui/src/main.ts"],
              claimed_resources: [],
              delegated_issues: [],
              updated_at: now,
              heartbeat_at: now,
            },
            stalled: true,
            stalled_reason: "idle 35m",
          },
        ],
        worktrees: [],
        threads: [
          {
            thread_id: "thr-esc-001",
            repo_root: "/repo/coord-broker",
            initiator_session: "sess-alpha-1111",
            target_session: "sess-beta-2222",
            status: "escalated",
            current_round: 3,
            lease_expires_at: future,
            escalation_summary: "Ownership deadlock on ui/src/main.ts",
            created_at: now,
            updated_at: now,
          },
        ],
        locks: [],
        handoffs: [],
        notes: [],
        waivers: state.waivers,
        active_verifies: [],
        decisions,
        goals: [
          {
            goal_id: "goal-alpha-01",
            session_id: "sess-alpha-1111",
            repo_root: "/repo/coord-broker",
            worktree_path: "/repo/wt-alpha",
            branch: "feat/control-room-v2",
            summary: "Ship Control Room V2",
            assurance: "release",
            state: "locked",
            contract_hash: "chash-1234567890",
            last_verdict: verdict,
            last_snapshot_id: "snap-9999",
            last_head_sha: "abcdef1234567890",
            mandatory_count: 9,
            passed_count: passedCount,
            unmet_ids: state.oblApproved ? [] : ["OBL-02"],
            open_defect_count: openDefects,
            awaiting_approval: awaitingApproval,
            awaiting_approval_ids: awaitingApproval ? ["OBL-02"] : [],
            updated_at: now,
          },
        ],
        summary: {
          active_sessions: 2,
          total_sessions: 2,
          stalled_sessions: 1,
          conflict_pairs: 1,
          merge_conflicts: 1,
          open_threads: 0,
          agreed_threads: 0,
          active_locks: 0,
          behind_sessions: 1,
          pending_handoffs: 0,
          global_pending_decisions: pendingAll,
          other_repos_pending_decisions: otherReposPending,
        },
      };
    }

    function buildSessionDetail(sessionId) {
      const snap = buildSnapshot();
      const rs = snap.sessions.find((s) => s.session.session_id === sessionId) || snap.sessions[0];
      return {
        session: rs,
        goals: [
          {
            goal: {
              goal_id: "goal-alpha-01",
              session_id: "sess-alpha-1111",
              repo_root: "/repo/coord-broker",
              worktree_path: "/repo/wt-alpha",
              branch: "feat/control-room-v2",
              summary: "Ship Control Room V2",
              assurance: "release",
              state: "locked",
              contract_hash: "chash-1234567890",
              last_verdict: state.oblApproved ? "PASS_WITH_ACCEPTED_RISK" : "BLOCKED",
              last_snapshot_id: "snap-9999",
              basis: [
                { id: "B01", kind: "requirement", origin: "explicit", text: "Isolated drawer survives 12s polls" },
              ],
              obligations: [
                {
                  id: "OBL-01",
                  basis_ids: ["B01"],
                  summary: "DOM Testing Library suite passes",
                  expected_result: "All unit tests pass",
                  risk_level: "R1",
                  mandatory: true,
                  exec_kind: "command",
                  min_independence: "self-check",
                },
                {
                  id: "OBL-02",
                  basis_ids: ["B01"],
                  summary: "Independent operator review",
                  expected_result: "Operator approves Control Room UI",
                  risk_level: "R2",
                  mandatory: true,
                  exec_kind: "review",
                  min_independence: "external-approval",
                },
              ],
              created_at: now,
              updated_at: now,
            },
            latest_run: {
              run_id: "run-001",
              goal_id: "goal-alpha-01",
              session_id: "sess-alpha-1111",
              contract_hash: "chash-1234567890",
              snapshot_id: "snap-9999",
              head_sha: "abcdef1234567890",
              worktree_clean: true,
              assurance: "release",
              qa_verdict: state.oblApproved ? "PASS_WITH_ACCEPTED_RISK" : "BLOCKED",
              release_ready: state.oblApproved && state.riskAccepted,
              obligation_summary: {
                mandatory: 9,
                passed: state.oblApproved ? 9 : 8,
                failed: 0,
                blocked: state.oblApproved ? 0 : 1,
                incomplete: 0,
              },
              observations: [
                {
                  observation_id: "obs-1",
                  obligation_id: "OBL-01",
                  snapshot_id: "snap-9999",
                  producer_kind: "deterministic-verifier",
                  producer_identity: "bun-test",
                  independence: "independent-producer",
                  exec_kind: "command",
                  exec_identity: "bun test",
                  exit_status: "passed",
                  exit_code: 0,
                  output_excerpt: "8 pass, 0 fail",
                  content_hash: "h1",
                  started_at: now,
                  finished_at: now,
                },
              ],
              evaluations: state.oblApproved
                ? []
                : [
                    {
                      evaluation_id: "ev-2",
                      obligation_id: "OBL-02",
                      observation_id: "obs-2",
                      snapshot_id: "snap-9999",
                      status: "REJECTED",
                      rejection_reasons: ["INDEPENDENCE_NOT_MET"],
                      evaluated_at: now,
                    },
                  ],
              outcomes: [
                { obligation_id: "OBL-01", mandatory: true, outcome: "PASS", summary: "ok" },
                {
                  obligation_id: "OBL-02",
                  mandatory: true,
                  outcome: state.oblApproved ? "PASS" : "BLOCKED",
                  summary: state.oblApproved ? "Operator approved" : "Needs external approval",
                  reasons: state.oblApproved ? [] : ["INDEPENDENCE_NOT_MET"],
                },
              ],
              created_at: now,
            },
            external_evidence: state.oblApproved
              ? [
                  {
                    evidence_id: "ext-op-1",
                    goal_id: "goal-alpha-01",
                    obligation_id: "OBL-02",
                    snapshot_id: "snap-9999",
                    producer_kind: "human",
                    producer_identity: "operator",
                    independence: "external-approval",
                    exec_kind: "approval",
                    exec_identity: "control-room",
                    exit_status: "passed",
                    verdict: "PASS",
                    summary: "Verified via Playwright E2E",
                    content_hash: "op1",
                    observed_at: now,
                  },
                ]
              : [],
            defects: [
              {
                defect_id: "DEF-01",
                goal_id: "goal-alpha-01",
                snapshot_id: "snap-9999",
                summary: "Minor resize flicker",
                expected: "Smooth transition",
                actual: "1-frame flicker",
                severity: "S3",
                priority: "P2",
                status: state.riskAccepted ? "ACCEPTED_RISK" : "NEW",
                owner: "ui-author",
                created_at: now,
                updated_at: now,
              },
            ],
            risk_acceptances: state.riskAccepted
              ? [
                  {
                    acceptance_id: "ra-e2e-1",
                    goal_id: "goal-alpha-01",
                    target_id: "DEF-01",
                    approved_by: "operator",
                    reason: "Minor visual only",
                    mitigation: "Fix in follow-up",
                    expires_at: future,
                    created_at: now,
                  },
                ]
              : [],
            delivery_gate: {
              has_locked_goal: true,
              allowed: state.oblApproved && state.riskAccepted,
              goal_id: "goal-alpha-01",
              qa_verdict: state.oblApproved ? "PASS_WITH_ACCEPTED_RISK" : !state.oblApproved && state.riskAccepted ? "INCOMPLETE" : "BLOCKED",
              snapshot_matched: true,
              contract_matched: true,
              worktree_clean: true,
              awaiting_approval: !state.oblApproved && state.riskAccepted,
              awaiting_approval_ids: !state.oblApproved && state.riskAccepted ? ["OBL-02"] : [],
              passed_count: state.oblApproved ? 9 : 8,
              mandatory_count: 9,
              unmet_ids: state.oblApproved ? [] : ["OBL-02"],
              reason: state.oblApproved && state.riskAccepted ? "" : "Pending operator obligation / risk decision",
            },
          },
        ],
        decisions: snap.decisions.filter((d) => d.session_id === sessionId && d.status === "pending"),
        threads: snap.threads,
        waivers: state.waivers,
        verify_running: {},
      };
    }

    function handleToolCall(name, args) {
      state.calls.push({ name, args });
      if (typeof args?.repo_root === "string" && name === "coord_app_snapshot") {
        state.filterRepo = args.repo_root;
      }
      if (name === "coord_app_session_detail") {
        return { content: [{ type: "text", text: "ok" }], structuredContent: buildSessionDetail(args?.session_id) };
      }
      if (name === "coord_app_approve_obligation") {
        state.oblApproved = true;
        return {
          content: [{ type: "text", text: "ok" }],
          structuredContent: {
            ...buildSnapshot(),
            last_action_wakeup: { event_id: "wk-e2e-1", status: "queued" },
          },
        };
      }
      if (name === "coord_app_accept_risk") {
        state.riskAccepted = true;
        return {
          content: [{ type: "text", text: "ok" }],
          structuredContent: {
            ...buildSnapshot(),
            last_action_wakeup: { status: "skipped", skip_reason: "more_approvals_pending" },
          },
        };
      }
      if (name === "coord_app_waive_conflict") {
        state.waivers = [
          ...state.waivers,
          {
            waiver_id: "waiv-e2e-" + state.waivers.length,
            repo_root: args?.repo_root || "/repo/coord-broker",
            session_a: args?.session_a || "sess-alpha-1111",
            session_b: args?.session_b || "sess-beta-2222",
            path_prefix: args?.path_prefix || "ui/src/main.ts",
            reason: args?.reason || "E2E waiver",
            granted_by: "operator",
            expires_at: future,
            created_at: now,
          },
        ];
        return { content: [{ type: "text", text: "ok" }], structuredContent: buildSnapshot() };
      }
      if (name === "coord_app_start_verify") {
        return {
          content: [{ type: "text", text: "ok" }],
          structuredContent: { started: true, already_running: false, goal_id: args?.goal_id || "goal-alpha-01" },
        };
      }
      return { content: [{ type: "text", text: "ok" }], structuredContent: buildSnapshot() };
    }

    window.addEventListener("message", (ev) => {
      const msg = ev.data;
      if (!msg || msg.jsonrpc !== "2.0" || !msg.method) return;
      const frame = document.getElementById("board-frame");
      if (!frame || !frame.contentWindow) return;

      if (msg.method === "ui/initialize") {
        frame.contentWindow.postMessage(
          {
            jsonrpc: "2.0",
            id: msg.id,
            result: {
              protocolVersion: "2026-01-26",
              hostInfo: { name: "E2EMockHost", version: "1.0.0" },
              hostCapabilities: { serverTools: {}, message: {} },
              hostContext: { theme: "dark", locale: "en" },
            },
          },
          "*",
        );
        return;
      }

      if (msg.method === "tools/call") {
        const result = handleToolCall(msg.params?.name, msg.params?.arguments);
        frame.contentWindow.postMessage(
          {
            jsonrpc: "2.0",
            id: msg.id,
            result,
          },
          "*",
        );
      }
    });
  </script>
</body>
</html>`;
}

async function startServer() {
  const boardHtml = fs.readFileSync(boardHtmlPath, "utf8");
  const hostHtml = buildHostHarnessHtml();
  const server = http.createServer((req, res) => {
    if (req.url === "/board.html") {
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
      res.end(boardHtml);
      return;
    }
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
    res.end(hostHtml);
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address();
  assert(addr && typeof addr === "object");
  return { server, url: `http://127.0.0.1:${addr.port}/` };
}

async function runWideSuite(browser, baseUrl, screenshotDir) {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  const page = await context.newPage();
  const errors = [];
  page.on("pageerror", (err) => errors.push(`pageerror: ${err.message}`));
  page.on("console", (msg) => {
    if (msg.type() === "error") errors.push(`console.error: ${msg.text()}`);
  });

  await page.goto(baseUrl, { waitUntil: "domcontentloaded" });
  const frame = page.frameLocator("#board-frame");

  // Wait for initial board snapshot to render
  await frame.getByRole("heading", { name: "Decision Queue" }).waitFor({ timeout: 10_000 });
  await frame.getByText("ast:ast9876543").waitFor({ timeout: 5000 });
  await frame.getByText("×3", { exact: true }).waitFor({ timeout: 5000 });
  await frame.getByText("OBL-02 · Independent operator review").waitFor({ timeout: 5000 });

  // Verify operator_sig_required card disables Approve and shows multi-repo badge
  const sigCard = frame.locator("#decision-card-dec-l3-sig");
  assert.equal(await sigCard.getByRole("button", { name: "Approve" }).isDisabled(), true);
  await sigCard.getByText("service-api", { exact: true }).first().waitFor({ timeout: 5000 });

  // Exercise Topbar Repo Filter dropdown: filter to coord-broker -> P2-1 other-repos-pending pill appears -> click switches back to All Repos
  const repoSelect = frame.locator("#repo-select");
  await repoSelect.selectOption("/repo/coord-broker");
  await sigCard.waitFor({ state: "hidden", timeout: 5000 });
  const otherReposBtn = frame.locator("#other-repos-pending-btn");
  await otherReposBtn.waitFor({ state: "visible", timeout: 5000 });
  assert.match((await otherReposBtn.textContent()) ?? "", /Other repos \+1/);
  await otherReposBtn.click();
  await sigCard.waitFor({ state: "visible", timeout: 5000 });

  // P2-3: Decision Queue filter chips (>=4 pending)
  const filterBar = frame.locator(".decision-filter-bar");
  await filterBar.waitFor({ state: "visible", timeout: 5000 });
  await filterBar.locator('[data-filter-chip="traceknot"]').click();
  assert.equal(await frame.locator("#section-decisions .decision-card").count(), 2);
  await filterBar.locator('[data-filter-chip="all"]').click();
  assert.equal(await frame.locator("#section-decisions .decision-card").count(), 5);

  // P2-2: Destructive 2-step arming on L3 Hard Stop (1st click arms, Escape disarms with 0 kill-switch calls)
  await frame.getByRole("button", { name: "L3 Hard Stop" }).click();
  await frame.getByRole("button", { name: "Confirm?" }).waitFor({ state: "visible", timeout: 5000 });
  await page.keyboard.press("Escape");
  await frame.getByRole("button", { name: "L3 Hard Stop" }).waitFor({ state: "visible", timeout: 5000 });

  const wideBoardShot = path.join(screenshotDir, "board-wide-1440x900.png");
  await page.screenshot({ path: wideBoardShot, fullPage: true });

  // Open Session Detail Drawer via Inspect button
  const alphaCard = frame.locator('[data-session-id="sess-alpha-1111"]');
  await alphaCard.getByRole("button", { name: "Inspect" }).click();

  const dialog = frame.getByRole("dialog");
  await dialog.waitFor({ timeout: 5000 });
  await dialog.getByText("B01").waitFor({ timeout: 5000 });
  await dialog.getByText(/INDEPENDENCE_NOT_MET/).waitFor({ timeout: 5000 });

  // Assert wide drawer hides ← Back button cleanly (P2-7)
  assert.equal(await dialog.locator(".drawer-back-btn").isVisible(), false);
  const wideDrawerShot = path.join(screenshotDir, "board-wide-drawer-1440x900.png");
  await page.screenshot({ path: wideDrawerShot, fullPage: true });

  // Accept Risk first -> now only operator obligation OBL-02 remains, triggering AWAITING_APPROVAL!
  const defRow = dialog.locator('[data-defect-id="DEF-01"]');
  await defRow.getByRole("button", { name: "Accept Risk" }).click();
  await defRow.getByLabel("Risk acceptance reason…").fill("Minor visual only");
  await defRow.getByLabel("Mitigation plan…").fill("Fix in follow-up");
  await defRow.getByRole("button", { name: "Confirm Risk Acceptance" }).click();
  await dialog.getByText("ACCEPTED_RISK").waitFor({ timeout: 5000 });

  // Verify Awaiting Approval badge & Delivery Gate automated-checks-passed banner in EN
  await dialog.getByText("Awaiting Approval", { exact: true }).waitFor({ timeout: 5000 });
  await dialog.getByText(/All automated checks passed — awaiting 1 operator approval\(s\) \(OBL-02\)/).waitFor({ timeout: 5000 });
  await alphaCard.getByText("Awaiting Approval 8/9").waitFor({ timeout: 5000 });

  // Switch to Korean while in Awaiting Approval state to verify "승인 대기" in both card & drawer
  await frame.locator("select.lang-select").selectOption("ko");
  await alphaCard.getByText("승인 대기 8/9").waitFor({ timeout: 5000 });
  await dialog.getByText(/자동 검증 모두 통과 — 오퍼레이터 승인 1건 대기 중 \(OBL-02\)/).waitFor({ timeout: 5000 });
  await dialog.locator(".drawer-body").evaluate((el) => {
    el.scrollTop = 0;
  });

  const wideAwaitingKoShot = path.join(screenshotDir, "board-wide-awaiting-ko-1440x900.png");
  await page.screenshot({ path: wideAwaitingKoShot, fullPage: true });

  // Switch back to EN and Approve Obligation inside Drawer -> transitions to PASS_WITH_ACCEPTED_RISK
  await frame.locator("select.lang-select").selectOption("en");
  const oblRow = dialog.locator('[data-obligation-id="OBL-02"]');
  await oblRow.getByRole("button", { name: "Approve Obligation" }).click();
  await oblRow.getByLabel("Operator verification summary…").fill("Verified via Playwright E2E");
  await oblRow.getByRole("button", { name: "Confirm Approval" }).click();
  await dialog.getByText("Verified via Playwright E2E").waitFor({ timeout: 5000 });

  // Close drawer with Escape
  await page.keyboard.press("Escape");
  await dialog.waitFor({ state: "hidden", timeout: 5000 });

  // Waive Conflict
  const conflictSec = frame.locator("#section-conflicts");
  await conflictSec.getByText(/Real git merge conflict detected/).waitFor({ timeout: 5000 });
  await conflictSec.getByRole("button", { name: "Waive Path" }).click();
  await conflictSec.getByLabel("Waiver reason…").fill("E2E coordinated waiver");
  await conflictSec.getByRole("button", { name: "Confirm Waiver" }).click();
  await conflictSec.getByText(/E2E coordinated waiver/).waitFor({ timeout: 5000 });

  // Toggle Show All on Decision Queue (verifies resolved dedup "+1 prior")
  const decSec = frame.locator("#section-decisions");
  await decSec.getByRole("button", { name: /All \(/ }).click();
  await decSec.getByText("Consumed", { exact: true }).waitFor({ timeout: 5000 });
  await decSec.getByText("Expired", { exact: true }).waitFor({ timeout: 5000 });
  await decSec.getByText("+1 prior", { exact: true }).waitFor({ timeout: 5000 });

  // Switch locale to Korean ("ko")
  await frame.locator("select.lang-select").selectOption("ko");
  await frame.getByRole("heading", { name: "결정 큐 (Decision Queue)" }).waitFor({ timeout: 5000 });
  await decSec.getByText("소비됨", { exact: true }).waitFor({ timeout: 5000 });
  await decSec.getByText("재요청 3회", { exact: true }).waitFor({ timeout: 5000 });
  await decSec.getByText("+1건 이전 이력", { exact: true }).waitFor({ timeout: 5000 });

  const wideKoShot = path.join(screenshotDir, "board-wide-ko-1440x900.png");
  await page.screenshot({ path: wideKoShot, fullPage: true });

  const calls = await page.evaluate(() => window.__E2E_STATE__.calls.map((c) => c.name));
  assert(calls.includes("coord_app_session_detail"), "expected coord_app_session_detail call");
  assert(calls.includes("coord_app_approve_obligation"), "expected coord_app_approve_obligation call");
  assert(calls.includes("coord_app_accept_risk"), "expected coord_app_accept_risk call");
  assert(calls.includes("coord_app_waive_conflict"), "expected coord_app_waive_conflict call");
  assert.deepEqual(errors, [], `Wide viewport errors: ${errors.join("; ")}`);

  await context.close();
  return [wideBoardShot, wideDrawerShot, wideAwaitingKoShot, wideKoShot];
}

async function runNarrowSuite(browser, baseUrl, screenshotDir) {
  const context = await browser.newContext({ viewport: { width: 390, height: 844 } });
  const page = await context.newPage();
  const errors = [];
  page.on("pageerror", (err) => errors.push(`pageerror: ${err.message}`));
  page.on("console", (msg) => {
    if (msg.type() === "error") errors.push(`console.error: ${msg.text()}`);
  });

  await page.goto(baseUrl, { waitUntil: "domcontentloaded" });
  const frame = page.frameLocator("#board-frame");
  await frame.getByRole("heading", { name: "Decision Queue" }).waitFor({ timeout: 10_000 });

  // P2-5: Narrow 390x844 defaults hero to compact, zero horizontal overflow, first decision card actions above the fold
  assert.equal(await frame.locator(".hero-card.is-compact").isVisible(), true);
  const hasOverflow = await frame.locator("body").evaluate((b) => b.scrollWidth > window.innerWidth + 1);
  assert.equal(hasOverflow, false, "Expected 0 horizontal overflow at 390px");
  const firstDecActions = frame.locator("#section-decisions .decision-card").first().locator(".decision-footer");
  const firstDecBox = await firstDecActions.boundingBox();
  assert(
    firstDecBox && firstDecBox.y + firstDecBox.height <= 844,
    `Expected first decision card actions above the fold (<=844px), got bottom=${firstDecBox ? firstDecBox.y + firstDecBox.height : "null"}`,
  );

  const narrowBoardShot = path.join(screenshotDir, "board-narrow-390x844.png");
  await page.screenshot({ path: narrowBoardShot, fullPage: true });

  // Open Session Detail Drawer in narrow aux_pane mode -> full-bleed sheet with sticky Back header
  const alphaCard = frame.locator('[data-session-id="sess-alpha-1111"]');
  await alphaCard.getByRole("button", { name: "Inspect" }).click();

  const dialog = frame.getByRole("dialog");
  await dialog.waitFor({ timeout: 5000 });
  await dialog.getByText("B01").waitFor({ timeout: 5000 });

  // Assert full-bleed width (~390px) and visible Back button
  const box = await dialog.boundingBox();
  assert(box && box.width >= 380, `Expected full-bleed narrow sheet (>=380px), got ${box?.width}`);

  const narrowDrawerShot = path.join(screenshotDir, "board-narrow-drawer-390x844.png");
  await page.screenshot({ path: narrowDrawerShot, fullPage: true });

  await dialog.getByRole("button", { name: "← Back" }).click();
  await dialog.waitFor({ state: "hidden", timeout: 5000 });

  assert.deepEqual(errors, [], `Narrow viewport errors: ${errors.join("; ")}`);
  await context.close();
  return [narrowBoardShot, narrowDrawerShot];
}

async function main() {
  assert(fs.existsSync(boardHtmlPath), `Missing built bundle: ${boardHtmlPath}`);
  fs.mkdirSync(defaultScreenshotDir, { recursive: true });

  const executablePath = findChromiumExecutable();
  const { server, url } = await startServer();
  const browser = await chromium.launch({
    headless: true,
    ...(executablePath ? { executablePath } : {}),
  });

  try {
    const wideShots = await runWideSuite(browser, url, defaultScreenshotDir);
    const narrowShots = await runNarrowSuite(browser, url, defaultScreenshotDir);
    console.log("Playwright E2E PASS (wide 1440x900 + narrow 390x844, 0 console/page errors)");
    for (const s of [...wideShots, ...narrowShots]) {
      console.log(`  screenshot: ${s}`);
    }
  } finally {
    await browser.close();
    server.close();
  }
}

await main();
