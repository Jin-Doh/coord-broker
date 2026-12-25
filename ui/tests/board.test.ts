import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { Window } from "happy-dom";
import { within, waitFor } from "@testing-library/dom";
import userEvent from "@testing-library/user-event";
import type {
  BoardController,
  BoardSnapshot,
  CoordClient,
  SessionDetailPayload,
  ToolCallResult,
} from "../src/main";
import { getMessages, type Locale } from "../src/i18n";

Reflect.set(globalThis, "__COORD_DISABLE_AUTO_BOOT__", true);

const mainMod = await import("../src/main");
const { createBoardController } = mainMod;

let domWindow: Window;

function installDom(): void {
  domWindow = new Window({ url: "http://localhost/" });
  Reflect.set(globalThis, "window", domWindow);
  Reflect.set(globalThis, "document", domWindow.document);
  Reflect.set(globalThis, "navigator", domWindow.navigator);
  Reflect.set(globalThis, "HTMLElement", domWindow.HTMLElement);
  Reflect.set(globalThis, "HTMLInputElement", domWindow.HTMLInputElement);
  Reflect.set(globalThis, "HTMLButtonElement", domWindow.HTMLButtonElement);
  Reflect.set(globalThis, "HTMLSelectElement", domWindow.HTMLSelectElement);
  Reflect.set(globalThis, "Element", domWindow.Element);
  Reflect.set(globalThis, "Node", domWindow.Node);
  Reflect.set(globalThis, "Event", domWindow.Event);
  Reflect.set(globalThis, "KeyboardEvent", domWindow.KeyboardEvent);
  Reflect.set(globalThis, "MouseEvent", domWindow.MouseEvent);
  Reflect.set(globalThis, "CustomEvent", domWindow.CustomEvent);
  Reflect.set(globalThis, "getComputedStyle", domWindow.getComputedStyle.bind(domWindow));

  domWindow.document.body.innerHTML = `
    <div id="app" class="board-shell" data-mood="idle" data-motion="running"></div>
    <div id="session-drawer" class="drawer-root" hidden></div>
  `;
}

function makeBaseSnapshot(overrides?: Partial<BoardSnapshot>): BoardSnapshot {
  const now = new Date().toISOString();
  const future = new Date(Date.now() + 3600_000).toISOString();
  return {
    generated_at: now,
    repos: ["/repo/coord-broker"],
    warnings: ["Slow git status detected on worktree alpha"],
    kill_switch: {
      level: 1,
      kill_epoch: 4,
      safe_halt: false,
      reason: "Operator freeze",
      updated_at: now,
    },
    budgets: [
      {
        scope: "global",
        auto_prs_hour: 1,
        max_auto_prs_hour: 5,
        auto_deploys_l1_day: 0,
        auto_deploys_l2_day: 0,
        tokens_used_day: 12000,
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
          branch: "feat/alpha",
          title: "Alpha Feature Implementation",
          behind_main: 2,
          status: "implementing",
          summary: "Building unified control room",
          claimed_paths: ["ui/src/main.ts"],
          claimed_resources: [],
          delegated_issues: [],
          updated_at: now,
          heartbeat_at: now,
        },
        conflicts: [
          {
            other_session_id: "sess-beta-2222",
            overlap_paths: ["ui/src/main.ts", "ui/src/styles.css"],
            severity: "merge_conflict",
            merge_conflict_files: ["ui/src/main.ts"],
          },
        ],
      },
      {
        session: {
          session_id: "sess-beta-2222",
          repo_root: "/repo/coord-broker",
          worktree_path: "/repo/wt-beta",
          branch: "feat/beta",
          title: "Beta Cleanup Task",
          behind_main: 0,
          status: "blocked",
          summary: "Waiting on conflict resolution",
          claimed_paths: ["ui/src/main.ts"],
          claimed_resources: [],
          delegated_issues: [],
          updated_at: now,
          heartbeat_at: now,
        },
        stalled: true,
        stalled_reason: "idle 45m",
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
        escalation_summary: "Could not agree on ui/src/main.ts ownership",
        created_at: now,
        updated_at: now,
      },
    ],
    locks: [],
    handoffs: [],
    notes: [],
    waivers: [
      {
        waiver_id: "waiv-existing-1",
        repo_root: "/repo/coord-broker",
        session_a: "sess-alpha-1111",
        session_b: "sess-beta-2222",
        path_prefix: "docs/",
        reason: "Parallel doc edits allowed",
        granted_by: "operator",
        expires_at: future,
        created_at: now,
      },
    ],
    active_verifies: [],
    goals: [
      {
        goal_id: "goal-alpha-01",
        session_id: "sess-alpha-1111",
        repo_root: "/repo/coord-broker",
        worktree_path: "/repo/wt-alpha",
        branch: "feat/alpha",
        summary: "Ship Control Room V2",
        assurance: "release",
        state: "locked",
        contract_hash: "chash-1234567890",
        last_verdict: "BLOCKED",
        last_snapshot_id: "snap-9999",
        last_head_sha: "abcdef1234567890",
        mandatory_count: 13,
        passed_count: 9,
        unmet_ids: ["OBL-02"],
        open_defect_count: 1,
        updated_at: now,
      },
    ],
    decisions: [
      {
        decision_id: "dec-l3-open",
        source: "policy",
        kind: "L3_MUTATION_APPROVAL",
        tier: "L3",
        repo_uid: "coord-broker",
        session_id: "sess-alpha-1111",
        diff_tree_hash: "ast9876543210",
        title: "Run production migration script",
        evidence: { cmd: "migrate up" },
        status: "pending",
        created_at: now,
      },
      {
        decision_id: "dec-l3-sig",
        source: "policy",
        kind: "L3_MUTATION_APPROVAL",
        tier: "L3",
        repo_uid: "coord-broker",
        session_id: "sess-alpha-1111",
        operator_sig_required: true,
        diff_tree_hash: "ast1111222233",
        title: "Signed L3 deployment command",
        status: "pending",
        created_at: now,
      },
      {
        decision_id: "dec-const-1",
        source: "policy",
        kind: "CONSTITUTION_AMENDMENT",
        tier: "L3",
        repo_uid: "coord-broker",
        title: "Amend invariant policy",
        status: "pending",
        created_at: now,
      },
      {
        decision_id: "tk-obl:goal-alpha-01:OBL-02",
        source: "traceknot_obligation",
        kind: "TRACEKNOT_OBLIGATION_APPROVAL",
        tier: "L2",
        repo_uid: "coord-broker",
        session_id: "sess-alpha-1111",
        goal_id: "goal-alpha-01",
        obligation_id: "OBL-02",
        snapshot_id: "snap-9999",
        contract_hash: "chash-1234567890",
        title: "Approve independent UI review obligation",
        status: "pending",
        created_at: now,
      },
      {
        decision_id: "tk-def:goal-alpha-01:DEF-01",
        source: "traceknot_defect",
        kind: "TRACEKNOT_DEFECT_RISK",
        tier: "L2",
        repo_uid: "coord-broker",
        session_id: "sess-alpha-1111",
        goal_id: "goal-alpha-01",
        defect_id: "DEF-01",
        title: "Accept residual risk on minor layout flicker",
        status: "pending",
        created_at: now,
      },
      {
        decision_id: "thr-dec:thr-esc-001",
        source: "coord_thread",
        kind: "ESCALATED_CONFLICT_OR_BISECT",
        tier: "L2",
        repo_uid: "coord-broker",
        session_id: "sess-alpha-1111",
        thread_id: "thr-esc-001",
        title: "Resolve escalated conflict thread",
        status: "pending",
        created_at: now,
      },
      {
        decision_id: "dec-hist-approved",
        source: "policy",
        kind: "L3_MUTATION_APPROVAL",
        tier: "L3",
        repo_uid: "coord-broker",
        title: "Historical approved action",
        status: "approved",
        created_at: now,
        resolved_at: now,
      },
      {
        decision_id: "dec-hist-rejected",
        source: "policy",
        kind: "L3_MUTATION_APPROVAL",
        tier: "L3",
        repo_uid: "coord-broker",
        title: "Historical rejected action",
        status: "rejected",
        created_at: now,
        resolved_at: now,
      },
      {
        decision_id: "dec-hist-downgraded",
        source: "policy",
        kind: "L3_MUTATION_APPROVAL",
        tier: "L3",
        repo_uid: "coord-broker",
        title: "Historical downgraded action",
        status: "downgraded",
        created_at: now,
        resolved_at: now,
      },
      {
        decision_id: "dec-hist-consumed",
        source: "policy",
        kind: "L3_MUTATION_APPROVAL",
        tier: "L3",
        repo_uid: "coord-broker",
        title: "Historical consumed action",
        status: "consumed",
        created_at: now,
        resolved_at: now,
      },
      {
        decision_id: "dec-hist-expired",
        source: "policy",
        kind: "L3_MUTATION_APPROVAL",
        tier: "L3",
        repo_uid: "coord-broker",
        title: "Historical expired action",
        status: "expired",
        created_at: now,
        resolved_at: now,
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
    },
    ...overrides,
  };
}

function makeSessionDetail(snap: BoardSnapshot): SessionDetailPayload {
  const now = new Date().toISOString();
  const future = new Date(Date.now() + 86400_000).toISOString();
  return {
    session: snap.sessions[0],
    goals: [
      {
        goal: {
          goal_id: "goal-alpha-01",
          session_id: "sess-alpha-1111",
          repo_root: "/repo/coord-broker",
          worktree_path: "/repo/wt-alpha",
          branch: "feat/alpha",
          summary: "Ship Control Room V2",
          assurance: "release",
          state: "locked",
          contract_hash: "chash-1234567890",
          last_verdict: "BLOCKED",
          last_snapshot_id: "snap-9999",
          basis: [
            { id: "B01", kind: "requirement", origin: "explicit", text: "Unified decision queue supports all 4 sources" },
          ],
          obligations: [
            {
              id: "OBL-01",
              basis_ids: ["B01"],
              summary: "Unit tests pass",
              expected_result: "All tests green",
              risk_level: "R1",
              mandatory: true,
              exec_kind: "command",
              min_independence: "self-check",
            },
            {
              id: "OBL-02",
              basis_ids: ["B01"],
              summary: "Independent operator review",
              expected_result: "Operator signs off UI behavior",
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
          qa_verdict: "BLOCKED",
          release_ready: false,
          obligation_summary: { mandatory: 13, passed: 9, failed: 0, blocked: 4, incomplete: 0 },
          observations: [
            {
              observation_id: "obs-1",
              obligation_id: "OBL-01",
              snapshot_id: "snap-9999",
              producer_kind: "deterministic-verifier",
              producer_identity: "go-test",
              independence: "independent-producer",
              exec_kind: "command",
              exec_identity: "go test ./...",
              exit_status: "passed",
              exit_code: 0,
              output_excerpt: "PASS ok internal/mcpserver 0.42s",
              content_hash: "h1",
              started_at: now,
              finished_at: now,
            },
            {
              observation_id: "obs-2",
              obligation_id: "OBL-02",
              snapshot_id: "snap-9999",
              producer_kind: "self",
              producer_identity: "agent",
              independence: "self-check",
              exec_kind: "review",
              exec_identity: "self-review",
              exit_status: "passed",
              exit_code: 0,
              output_excerpt: "Self-review output excerpt text",
              content_hash: "h2",
              started_at: now,
              finished_at: now,
            },
          ],
          evaluations: [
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
              outcome: "BLOCKED",
              summary: "Needs operator",
              reasons: ["INDEPENDENCE_NOT_MET"],
            },
          ],
          created_at: now,
        },
        external_evidence: [
          {
            evidence_id: "ext-1",
            goal_id: "goal-alpha-01",
            obligation_id: "OBL-01",
            snapshot_id: "snap-9999",
            producer_kind: "ci",
            producer_identity: "gitlab-ci",
            independence: "independent-producer",
            exec_kind: "command",
            exec_identity: "ci-job",
            exit_status: "passed",
            verdict: "PASS",
            summary: "CI pipeline green",
            content_hash: "eh1",
            observed_at: now,
          },
        ],
        defects: [
          {
            defect_id: "DEF-01",
            goal_id: "goal-alpha-01",
            snapshot_id: "snap-9999",
            summary: "Minor layout flicker on rapid resize",
            expected: "No flicker",
            actual: "1-frame flicker",
            severity: "S3",
            priority: "P2",
            status: "NEW",
            owner: "ui-author",
            created_at: now,
            updated_at: now,
          },
          {
            defect_id: "DEF-CONFIRMED",
            goal_id: "goal-alpha-01",
            snapshot_id: "snap-9999",
            summary: "Already confirmed fixed defect",
            expected: "Fixed",
            actual: "Fixed",
            severity: "S3",
            priority: "P2",
            status: "CONFIRMED",
            owner: "ui-author",
            created_at: now,
            updated_at: now,
          },
          {
            defect_id: "DEF-EXPIRED-RISK",
            goal_id: "goal-alpha-01",
            snapshot_id: "snap-9999",
            summary: "Expired accepted risk defect",
            expected: "Zero warnings",
            actual: "Warning logged",
            severity: "S2",
            priority: "P1",
            status: "ACCEPTED_RISK",
            owner: "ui-author",
            created_at: now,
            updated_at: now,
          },
          {
            defect_id: "DEF-00",
            goal_id: "goal-alpha-01",
            snapshot_id: "snap-9999",
            summary: "Valid unexpired accepted risk defect",
            expected: "Clean",
            actual: "Minor",
            severity: "S4",
            priority: "P3",
            status: "ACCEPTED_RISK",
            owner: "ui-author",
            created_at: now,
            updated_at: now,
          },
        ],
        risk_acceptances: [
          {
            acceptance_id: "ra-001",
            goal_id: "goal-alpha-01",
            target_id: "DEF-00",
            approved_by: "operator",
            reason: "Low severity",
            mitigation: "Follow-up ticket",
            expires_at: future,
            created_at: now,
          },
          {
            acceptance_id: "ra-expired",
            goal_id: "goal-alpha-01",
            target_id: "DEF-EXPIRED-RISK",
            approved_by: "operator",
            reason: "Old acceptance",
            mitigation: "Expired",
            expires_at: new Date(Date.now() - 3600_000).toISOString(),
            created_at: now,
          },
        ],
        delivery_gate: {
          has_locked_goal: true,
          allowed: false,
          goal_id: "goal-alpha-01",
          qa_verdict: "BLOCKED",
          snapshot_matched: true,
          contract_matched: true,
          worktree_clean: true,
          reason: "OBL-02 requires external approval",
        },
      },
    ],
    decisions: (snap.decisions ?? []).filter((d) => d.session_id === "sess-alpha-1111" && d.status === "pending"),
    threads: snap.threads,
    waivers: snap.waivers,
    verify_running: {},
  };
}

interface RecordedCall {
  name: string;
  arguments?: Record<string, unknown>;
}

function createMockClient(
  handler: (name: string, args?: Record<string, unknown>) => Promise<ToolCallResult> | ToolCallResult,
): { client: CoordClient; calls: RecordedCall[] } {
  const calls: RecordedCall[] = [];
  const client: CoordClient = {
    connect: async () => {},
    getHostContext: () => ({ theme: "dark", locale: "en" }),
    getHostCapabilities: () => ({ message: {} }),
    callServerTool: async ({ name, arguments: args }) => {
      calls.push({ name, arguments: args });
      return await handler(name, args);
    },
    sendMessage: async () => ({}),
  };
  return { client, calls };
}

let activeController: BoardController | null = null;

beforeEach(() => {
  installDom();
  activeController = null;
});

afterEach(() => {
  activeController?.destroy();
  activeController = null;
});

describe("Coord Broker Control Room UI", () => {
  test("Unified Decision Queue renders all 4 sources, ast: label, Ed25519 sig lock, and Show All statuses", async () => {
    const snap = makeBaseSnapshot();
    const { client } = createMockClient((name) => {
      if (name === "coord_app_snapshot") return { structuredContent: snap };
      return { structuredContent: snap };
    });

    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();

    const appEl = document.getElementById("app")!;
    const queue = within(document.getElementById("section-decisions")!);

    // All 4 decision sources rendered with localized Kind labels (no raw Go enum leak)
    expect(queue.getByText("Run production migration script")).toBeTruthy();
    expect(queue.getByText("Approve independent UI review obligation")).toBeTruthy();
    expect(queue.getByText("Accept residual risk on minor layout flicker")).toBeTruthy();
    expect(queue.getByText("Resolve escalated conflict thread")).toBeTruthy();
    expect(queue.getByText("Obligation Approval")).toBeTruthy();
    expect(queue.getByText("Defect Risk")).toBeTruthy();
    expect(queue.getByText("Escalated Conflict")).toBeTruthy();
    expect(queue.queryByText("TRACEKNOT_OBLIGATION_APPROVAL")).toBeNull();
    expect(queue.queryByText("TRACEKNOT_DEFECT_RISK")).toBeNull();

    // L3_MUTATION_APPROVAL uses ast: label, NOT tree:
    expect(queue.getByText("ast:ast9876543")).toBeTruthy();
    expect(queue.queryByText(/^tree:ast9876543/)).toBeNull();

    // operator_sig_required and CONSTITUTION_AMENDMENT disable Approve + show accurate Ed25519 guidance (no bogus decision approve CLI)
    const sigCard = document.getElementById("decision-card-dec-l3-sig")!;
    const sigApproveBtn = within(sigCard).getByRole("button", { name: "Approve" });
    expect(sigApproveBtn.hasAttribute("disabled")).toBe(true);
    expect(within(sigCard).getByText(/Ed25519 operator signature required/)).toBeTruthy();
    expect(within(sigCard).getByText(/coord-broker exec --verdict-file/)).toBeTruthy();
    expect(within(sigCard).queryByText(/coord-broker decision approve/)).toBeNull();

    const constCard = document.getElementById("decision-card-dec-const-1")!;
    const constApproveBtn = within(constCard).getByRole("button", { name: "Approve" });
    expect(constApproveBtn.hasAttribute("disabled")).toBe(true);
    expect(within(constCard).getByText(/Ed25519 operator signature required/)).toBeTruthy();

    // Warnings surfaced
    expect(within(appEl).getByText("Slow git status detected on worktree alpha")).toBeTruthy();

    // Show All toggle displays approved, rejected, downgraded, consumed, expired
    const user = userEvent.setup({ document: domWindow.document });
    await user.click(queue.getByRole("button", { name: /All \(11\)/ }));

    const queueAfterAll = within(document.getElementById("section-decisions")!);
    expect(queueAfterAll.getByText("Approved")).toBeTruthy();
    expect(queueAfterAll.getByText("Rejected")).toBeTruthy();
    expect(queueAfterAll.getByText("Downgraded")).toBeTruthy();
    expect(queueAfterAll.getByText("Consumed")).toBeTruthy();
    expect(queueAfterAll.getByText("Expired")).toBeTruthy();

    // Toggle back to Pending Only
    await user.click(queueAfterAll.getByRole("button", { name: /Pending \(6\)/ }));
    expect(within(document.getElementById("section-decisions")!).queryByText("Historical consumed action")).toBeNull();
  });

  test("Session card badges, Session Detail Drawer open/render, and Escape focus restore after poll", async () => {
    const snap = makeBaseSnapshot();
    const detail = makeSessionDetail(snap);
    const { client, calls } = createMockClient((name) => {
      if (name === "coord_app_session_detail") return { structuredContent: detail };
      return { structuredContent: snap };
    });

    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();

    const sessSec = within(document.getElementById("section-sessions")!);
    const alphaCard = document.querySelector<HTMLElement>('[data-session-id="sess-alpha-1111"]')!;
    const alpha = within(alphaCard);

    // Goal verdict pill, open defect badge, pending decision count badge, distinct Copy Link
    expect(alpha.getByText("BLOCKED 9/13")).toBeTruthy();
    expect(alpha.getByText("1 DEF")).toBeTruthy();
    expect(alpha.getByText("5 Pending")).toBeTruthy();
    expect(alpha.getByRole("button", { name: "Copy Link" })).toBeTruthy();

    const user = userEvent.setup({ document: domWindow.document });
    const inspectBtn = alpha.getByRole("button", { name: "Inspect" });
    await user.click(inspectBtn);

    const dialog = await within(document.body).findByRole("dialog");
    expect(dialog.getAttribute("aria-modal")).toBe("true");
    expect(calls.some((c) => c.name === "coord_app_session_detail" && c.arguments?.session_id === "sess-alpha-1111")).toBe(true);

    // Verify Traceknot Goal Achievement contents inside drawer
    const drawer = within(dialog);
    expect(await drawer.findByText("B01")).toBeTruthy();
    expect(drawer.getByText("Unified decision queue supports all 4 sources")).toBeTruthy();
    expect(drawer.getAllByText("OBL-01").length).toBeGreaterThan(0);
    expect(drawer.getAllByText("OBL-02").length).toBeGreaterThan(0);
    expect(drawer.getByText(/INDEPENDENCE_NOT_MET/)).toBeTruthy();
    expect(drawer.getByText("PASS ok internal/mcpserver 0.42s")).toBeTruthy();
    expect(drawer.getByText("CI pipeline green")).toBeTruthy();
    expect(drawer.getAllByText("DEF-01").length).toBeGreaterThan(0);
    expect(drawer.getAllByText("DEF-00").length).toBeGreaterThan(0);

    // Parity with Go isOpenDefectForProjection:
    // CONFIRMED -> closed (no Accept Risk), ACCEPTED_RISK unexpired (DEF-00) -> closed (no Accept Risk),
    // ACCEPTED_RISK expired (DEF-EXPIRED-RISK) -> open (Accept Risk shown)
    expect(
      within(dialog.querySelector<HTMLElement>('[data-defect-id="DEF-CONFIRMED"]')!).queryByRole("button", {
        name: "Accept Risk",
      }),
    ).toBeNull();
    expect(
      within(dialog.querySelector<HTMLElement>('[data-defect-id="DEF-00"]')!).queryByRole("button", {
        name: "Accept Risk",
      }),
    ).toBeNull();
    expect(
      within(dialog.querySelector<HTMLElement>('[data-defect-id="DEF-EXPIRED-RISK"]')!).getByRole("button", {
        name: "Accept Risk",
      }),
    ).toBeTruthy();

    // Verify 12s poll does NOT touch #session-drawer DOM, scrollTop, or open drafts!
    await user.click(within(dialog.querySelector<HTMLElement>('[data-obligation-id="OBL-02"]')!).getByRole("button", { name: "Approve Obligation" }));
    const liveDialog = within(document.body).getByRole("dialog");
    const liveOblRow = liveDialog.querySelector<HTMLElement>('[data-obligation-id="OBL-02"]')!;
    const drawerBody = liveDialog.querySelector<HTMLElement>(".drawer-body")!;
    drawerBody.scrollTop = 180;
    const summaryInput = within(liveOblRow).getByLabelText("Operator verification summary…");
    await user.type(summaryInput, "Draft review note");

    const panelRefBefore = liveDialog;
    await activeController.pollOnce();
    const panelRefAfter = document.querySelector("#session-drawer .drawer-panel");
    expect(panelRefAfter).toBe(panelRefBefore);
    expect(drawerBody.scrollTop).toBe(180);
    expect((summaryInput as HTMLInputElement).value).toBe("Draft review note");

    // Escape closes drawer and restores focus to the re-rendered trigger button in #app
    await user.keyboard("{Escape}");
    expect(document.getElementById("session-drawer")!.hidden).toBe(true);
    const restoredTrigger = within(document.getElementById("section-sessions")!).getAllByRole("button", { name: "Inspect" })[0];
    expect(document.activeElement).toBe(restoredTrigger);
  });

  test("Bulletproof polling: zero dropped clicks during in-flight poll and stale poll ignored via pollSeq", async () => {
    const snapV1 = makeBaseSnapshot();
    const snapV2 = makeBaseSnapshot({
      sessions: snapV1.sessions.map((rs) =>
        rs.session.session_id === "sess-beta-2222"
          ? { ...rs, session: { ...rs.session, status: "done" } }
          : rs,
      ),
    });

    let resolveSlowPoll: ((res: ToolCallResult) => void) | null = null;
    let snapshotCalls = 0;

    const { client, calls } = createMockClient((name) => {
      if (name === "coord_app_snapshot") {
        snapshotCalls += 1;
        if (snapshotCalls === 1) return { structuredContent: snapV1 };
        return new Promise<ToolCallResult>((resolve) => {
          resolveSlowPoll = resolve;
        });
      }
      if (name === "coord_app_mark_session_done") {
        return { structuredContent: snapV2 };
      }
      return { structuredContent: snapV1 };
    });

    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();

    // Start slow background poll (leaves isPolling = true)
    const slowPollPromise = activeController.pollOnce();
    expect(activeController.getState().isPolling).toBe(true);

    // While poll is in-flight, user clicks Done (2-step arm -> confirm) on Beta session — MUST NOT be dropped!
    const betaCard = document.querySelector<HTMLElement>('[data-session-id="sess-beta-2222"]')!;
    const user = userEvent.setup({ document: domWindow.document });
    await user.click(within(betaCard).getByRole("button", { name: "Done" }));
    expect(calls.some((c) => c.name === "coord_app_mark_session_done")).toBe(false);
    const betaCardArmed = document.querySelector<HTMLElement>('[data-session-id="sess-beta-2222"]')!;
    await user.click(within(betaCardArmed).getByRole("button", { name: "Confirm?" }));

    expect(calls.some((c) => c.name === "coord_app_mark_session_done" && c.arguments?.session_id === "sess-beta-2222")).toBe(true);
    expect(activeController.getState().snapshot?.sessions[1].session.status).toBe("done");

    // Now the earlier slow poll resolves with stale snapV1 (where beta was still "blocked")
    resolveSlowPoll!({ structuredContent: snapV1 });
    await slowPollPromise;

    // Stale poll result MUST be ignored so beta remains "done"
    expect(activeController.getState().snapshot?.sessions[1].session.status).toBe("done");
  });

  test("Drawer inline Obligation Approval, Accept Risk, Unlock Goal, Async Re-verify, and shared double-submit guard", async () => {
    const snap = makeBaseSnapshot();
    const detail = makeSessionDetail(snap);
    let resolveInFlightPolicy: ((res: ToolCallResult) => void) | null = null;

    const { client, calls } = createMockClient((name) => {
      if (name === "coord_app_session_detail") return { structuredContent: detail };
      if (name === "coord_app_start_verify") {
        return { structuredContent: { started: true, already_running: false, goal_id: "goal-alpha-01" } };
      }
      if (name === "coord_app_resolve_decision") {
        return new Promise<ToolCallResult>((resolve) => {
          resolveInFlightPolicy = resolve;
        });
      }
      return { structuredContent: snap };
    });

    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();

    const user = userEvent.setup({ document: domWindow.document });
    const alphaCard = document.querySelector<HTMLElement>('[data-session-id="sess-alpha-1111"]')!;
    await user.click(within(alphaCard).getByRole("button", { name: "Inspect" }));
    await within(document.body).findByRole("dialog");

    const getDialog = () => within(document.body).getByRole("dialog");

    // 1. Approve Obligation inside drawer
    await user.click(
      within(getDialog().querySelector<HTMLElement>('[data-obligation-id="OBL-02"]')!).getByRole("button", {
        name: "Approve Obligation",
      }),
    );
    const oblRowOpen = getDialog().querySelector<HTMLElement>('[data-obligation-id="OBL-02"]')!;
    await user.type(within(oblRowOpen).getByLabelText("Operator verification summary…"), "Verified live in browser");
    await user.click(within(oblRowOpen).getByRole("button", { name: "Confirm Approval" }));

    const approveCall = calls.find((c) => c.name === "coord_app_approve_obligation");
    expect(approveCall?.arguments).toMatchObject({
      goal_id: "goal-alpha-01",
      obligation_id: "OBL-02",
      expected_snapshot_id: "snap-9999",
      expected_contract_hash: "chash-1234567890",
      summary: "Verified live in browser",
    });

    // 2. Accept Risk inside drawer
    await user.click(
      within(getDialog().querySelector<HTMLElement>('[data-defect-id="DEF-01"]')!).getByRole("button", {
        name: "Accept Risk",
      }),
    );
    const defRowOpen = getDialog().querySelector<HTMLElement>('[data-defect-id="DEF-01"]')!;
    await user.type(within(defRowOpen).getByLabelText("Risk acceptance reason…"), "Cosmetic only");
    await user.type(within(defRowOpen).getByLabelText("Mitigation plan…"), "Track in v2.1");
    await user.click(within(defRowOpen).getByRole("button", { name: "Confirm Risk Acceptance" }));

    const riskCall = calls.find((c) => c.name === "coord_app_accept_risk");
    expect(riskCall?.arguments).toMatchObject({
      goal_id: "goal-alpha-01",
      target_id: "DEF-01",
      reason: "Cosmetic only",
      mitigation: "Track in v2.1",
      ttl_hours: 24,
    });

    // 3. Async Re-verify inside drawer
    await user.click(within(getDialog()).getByRole("button", { name: "Re-verify" }));
    expect(calls.some((c) => c.name === "coord_app_start_verify" && c.arguments?.goal_id === "goal-alpha-01")).toBe(true);
    expect(within(getDialog()).getAllByText("Verifying…").length).toBeGreaterThan(0);

    // 4. Unlock Goal inside drawer (.note-form)
    await user.click(within(getDialog()).getByRole("button", { name: "Unlock Goal" }));
    const unlockForm = getDialog().querySelector("form.note-form")!;
    expect(unlockForm).toBeTruthy();
    await user.type(within(unlockForm as HTMLElement).getByLabelText("Required operator unlock reason…"), "Hotfix override");
    await user.click(within(unlockForm as HTMLElement).getByRole("button", { name: "Confirm Unlock" }));

    expect(
      calls.some(
        (c) =>
          c.name === "coord_app_unlock_goal" &&
          c.arguments?.goal_id === "goal-alpha-01" &&
          c.arguments?.reason === "Hotfix override",
      ),
    ).toBe(true);

    // 5. Shared double-submit guard between Drawer and main Decision Queue
    const drawerDecCard = getDialog().querySelector<HTMLElement>('[data-decision-id="dec-l3-open"]')!;
    await user.click(within(drawerDecCard).getByRole("button", { name: "Approve" }));

    // Both drawer button AND main queue button must be synchronously disabled while in-flight
    expect(
      within(getDialog().querySelector<HTMLElement>('[data-decision-id="dec-l3-open"]')!)
        .getByRole("button", { name: "Approve" })
        .hasAttribute("disabled"),
    ).toBe(true);
    expect(
      within(document.getElementById("decision-card-dec-l3-open")!)
        .getByRole("button", { name: "Approve" })
        .hasAttribute("disabled"),
    ).toBe(true);

    resolveInFlightPolicy!({ structuredContent: snap });
    await waitFor(() => {
      expect(
        within(document.getElementById("decision-card-dec-l3-open")!)
          .getByRole("button", { name: "Approve" })
          .hasAttribute("disabled"),
      ).toBe(false);
    });
  });

  test("Conflict Waive Path, merge_conflict warning, Revoke Waiver, Mark Peer Done, Thread Force Agree/Expire, Kill Switch CLI hint & Prune Blocked", async () => {
    const snap = makeBaseSnapshot();
    const { client, calls } = createMockClient(() => ({ structuredContent: snap }));

    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();

    const user = userEvent.setup({ document: domWindow.document });
    const conflictSec = within(document.getElementById("section-conflicts")!);

    // Explicit merge_conflict warning banner
    expect(conflictSec.getByText(/Real git merge conflict detected/)).toBeTruthy();

    // Waive Path inline form
    await user.click(conflictSec.getByRole("button", { name: "Waive Path" }));
    const conflictSecOpen = within(document.getElementById("section-conflicts")!);
    await user.type(conflictSecOpen.getByLabelText("Waiver reason…"), "Coordinated pair refactor");
    await user.click(conflictSecOpen.getByRole("button", { name: "Confirm Waiver" }));

    const waiveCall = calls.find((c) => c.name === "coord_app_waive_conflict");
    expect(waiveCall?.arguments).toMatchObject({
      repo_root: "/repo/coord-broker",
      filter_repo: "",
      session_a: "sess-alpha-1111",
      session_b: "sess-beta-2222",
      path_prefix: "ui/src/main.ts",
      reason: "Coordinated pair refactor",
      ttl_minutes: 60,
    });

    // Revoke existing waiver
    await user.click(within(document.getElementById("section-conflicts")!).getByRole("button", { name: "Revoke" }));
    expect(calls.some((c) => c.name === "coord_app_revoke_waiver" && c.arguments?.waiver_id === "waiv-existing-1")).toBe(true);

    // Mark Peer Done (2-step arm -> confirm; 0 RPC on 1st click, RPC + toast on 2nd click)
    await user.click(within(document.getElementById("section-conflicts")!).getByRole("button", { name: "Mark sess-bet Done" }));
    expect(calls.some((c) => c.name === "coord_app_mark_session_done")).toBe(false);
    await user.click(within(document.getElementById("section-conflicts")!).getByRole("button", { name: "Confirm?" }));
    expect(calls.some((c) => c.name === "coord_app_mark_session_done" && c.arguments?.session_id === "sess-beta-2222")).toBe(true);
    expect(document.getElementById("coord-toast")?.textContent).toContain("Marked sess-bet done");

    // Thread Force Agree and Expire
    await user.type(within(document.getElementById("section-threads")!).getByLabelText("Optional operator resolution note…"), "Alpha owns main.ts");
    await user.click(within(document.getElementById("section-threads")!).getByRole("button", { name: "Force Agree" }));
    expect(
      calls.some(
        (c) =>
          c.name === "coord_app_resolve_thread" &&
          c.arguments?.thread_id === "thr-esc-001" &&
          c.arguments?.resolution === "agreed" &&
          c.arguments?.note === "Alpha owns main.ts",
      ),
    ).toBe(true);

    await user.click(within(document.getElementById("section-threads")!).getByRole("button", { name: "Expire" }));
    expect(
      calls.some(
        (c) =>
          c.name === "coord_app_resolve_thread" &&
          c.arguments?.thread_id === "thr-esc-001" &&
          c.arguments?.resolution === "expired",
      ),
    ).toBe(true);

    // Kill Switch Resume MUST NOT call coord_app_set_kill_switch(level: 0); shows CLI toast
    await user.click(within(document.getElementById("app")!).getByRole("button", { name: "Resume" }));
    expect(calls.some((c) => c.name === "coord_app_set_kill_switch")).toBe(false);
    expect(document.getElementById("coord-toast")?.textContent).toContain("coord-broker unkill");

    // Prune Stale with +Blocked checkbox checked
    const blockedChk = within(document.getElementById("app")!).getByLabelText("+Blocked");
    await user.click(blockedChk);
    await user.click(within(document.getElementById("app")!).getByRole("button", { name: "Prune" }));
    expect(
      calls.some((c) => c.name === "coord_app_prune_stale" && c.arguments?.include_blocked === true),
    ).toBe(true);
  });

  test("Full 4-locale parity (en, ko, zh, ja) across Queue, Drawer, Conflicts, and Statuses", async () => {
    const snap = makeBaseSnapshot();
    const { client } = createMockClient(() => ({ structuredContent: snap }));

    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();

    const user = userEvent.setup({ document: domWindow.document });
    const locales: Locale[] = ["en", "ko", "zh", "ja"];

    for (const loc of locales) {
      const m = getMessages(loc);
      const langSelect = document.querySelector<HTMLSelectElement>("select.lang-select")!;
      await user.selectOptions(langSelect, loc);
      expect(document.documentElement.lang).toBe(m.htmlLang);
      expect(within(document.getElementById("app")!).getByText(m.secDecisions)).toBeTruthy();
      expect(within(document.getElementById("app")!).getByText(m.secGoals)).toBeTruthy();
      expect(within(document.getElementById("app")!).getByText(m.conflictMergeWarning)).toBeTruthy();
      expect(within(document.getElementById("section-decisions")!).getAllByText(m.decKindLabels.TRACEKNOT_OBLIGATION_APPROVAL).length).toBeGreaterThan(0);
      expect(within(document.getElementById("section-decisions")!).getAllByText(m.decKindLabels.TRACEKNOT_DEFECT_RISK).length).toBeGreaterThan(0);
      expect(m.decStatusLabels.consumed.length).toBeGreaterThan(0);
      expect(m.decStatusLabels.expired.length).toBeGreaterThan(0);
    }
  });

  test("Unified Decision Queue inline actions for traceknot_obligation, traceknot_defect, coord_thread, Inspect Session & Jump to Decision Queue", async () => {
    const snap = makeBaseSnapshot();
    const detail = makeSessionDetail(snap);
    const { client, calls } = createMockClient((name) => {
      if (name === "coord_app_session_detail") return { structuredContent: detail };
      return { structuredContent: snap };
    });

    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();
    const user = userEvent.setup({ document: domWindow.document });

    // 1. traceknot_obligation card in Decision Queue
    const oblCard = document.getElementById("decision-card-tk-obl:goal-alpha-01:OBL-02")!;
    await user.click(within(oblCard).getByRole("button", { name: "Approve Obligation" }));
    const oblCardOpen = document.getElementById("decision-card-tk-obl:goal-alpha-01:OBL-02")!;
    await user.type(within(oblCardOpen).getByLabelText("Operator verification summary…"), "Queue approval");
    await user.click(within(oblCardOpen).getByRole("button", { name: "Confirm Approval" }));
    expect(
      calls.some(
        (c) =>
          c.name === "coord_app_approve_obligation" &&
          c.arguments?.obligation_id === "OBL-02" &&
          c.arguments?.summary === "Queue approval",
      ),
    ).toBe(true);

    // 2. traceknot_defect card in Decision Queue
    const defCard = document.getElementById("decision-card-tk-def:goal-alpha-01:DEF-01")!;
    await user.click(within(defCard).getByRole("button", { name: "Accept Risk" }));
    const defCardOpen = document.getElementById("decision-card-tk-def:goal-alpha-01:DEF-01")!;
    await user.type(within(defCardOpen).getByLabelText("Risk acceptance reason…"), "Accepted in queue");
    await user.type(within(defCardOpen).getByLabelText("Mitigation plan…"), "Scheduled fix");
    await user.click(within(defCardOpen).getByRole("button", { name: "Confirm Risk Acceptance" }));
    expect(
      calls.some(
        (c) =>
          c.name === "coord_app_accept_risk" &&
          c.arguments?.target_id === "DEF-01" &&
          c.arguments?.reason === "Accepted in queue",
      ),
    ).toBe(true);

    // 3. coord_thread card in Decision Queue
    const thrCard = document.getElementById("decision-card-thr-dec:thr-esc-001")!;
    await user.click(within(thrCard).getByRole("button", { name: "Force Agree" }));
    expect(
      calls.some(
        (c) =>
          c.name === "coord_app_resolve_thread" &&
          c.arguments?.thread_id === "thr-esc-001" &&
          c.arguments?.resolution === "agreed",
      ),
    ).toBe(true);

    // 4. Inspect Session -> Jump to Decision Queue closes drawer and highlights card
    const policyCard = document.getElementById("decision-card-dec-l3-open")!;
    await user.click(within(policyCard).getByRole("button", { name: "Inspect Session" }));
    const dialog = await within(document.body).findByRole("dialog");
    const drawerPolicyCard = dialog.querySelector<HTMLElement>('[data-decision-id="dec-l3-open"]')!;
    await user.click(within(drawerPolicyCard).getByRole("button", { name: "Jump to Decision Queue" }));
    expect(document.getElementById("session-drawer")!.hidden).toBe(true);
    expect(document.getElementById("decision-card-dec-l3-open")!.classList.contains("is-highlighted")).toBe(true);
  });

  test("Conflict Inspect A / Inspect B open respective sessions and drafts survive #app re-render", async () => {
    const snap = makeBaseSnapshot();
    const { client, calls } = createMockClient((name, args) => {
      if (name === "coord_app_session_detail") {
        const sid = String(args?.session_id ?? "");
        const sess = snap.sessions.find((rs) => rs.session.session_id === sid) ?? snap.sessions[0];
        return { structuredContent: { session: sess, goals: [], decisions: [], threads: [], waivers: [], verify_running: {} } };
      }
      return { structuredContent: snap };
    });

    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();
    const user = userEvent.setup({ document: domWindow.document });

    // Open session note composer and type draft -> pollOnce -> draft survives!
    const alphaCard = document.querySelector<HTMLElement>('[data-session-id="sess-alpha-1111"]')!;
    await user.click(within(alphaCard).getByRole("button", { name: "Note" }));
    const noteInput = within(document.querySelector<HTMLElement>('[data-session-id="sess-alpha-1111"]')!).getByLabelText(
      "1-line directive injected on next PreInvocation…",
    );
    await user.type(noteInput, "Keep styles clean");
    await activeController.pollOnce();
    const noteInputAfter = within(document.querySelector<HTMLElement>('[data-session-id="sess-alpha-1111"]')!).getByLabelText(
      "1-line directive injected on next PreInvocation…",
    );
    expect((noteInputAfter as HTMLInputElement).value).toBe("Keep styles clean");

    // Inspect A and Inspect B from conflict card
    await user.click(within(document.getElementById("section-conflicts")!).getByRole("button", { name: "Inspect A" }));
    expect(calls.some((c) => c.name === "coord_app_session_detail" && c.arguments?.session_id === "sess-alpha-1111")).toBe(true);
    await user.keyboard("{Escape}");

    await user.click(within(document.getElementById("section-conflicts")!).getByRole("button", { name: "Inspect B" }));
    expect(calls.some((c) => c.name === "coord_app_session_detail" && c.arguments?.session_id === "sess-beta-2222")).toBe(true);
  });

  test("AWAITING_APPROVAL renders distinct lav badge and automated-checks-passed banner across EN/KO/ZH/JA", async () => {
    const now = new Date().toISOString();
    const snap = makeBaseSnapshot({
      goals: [
        {
          goal_id: "goal-await-01",
          session_id: "sess-alpha-1111",
          repo_root: "/repo/coord-broker",
          worktree_path: "/repo/wt-alpha",
          branch: "feat/alpha",
          summary: "All automated obligations passed",
          assurance: "release",
          state: "locked",
          contract_hash: "chash-await",
          last_verdict: "INCOMPLETE",
          last_snapshot_id: "snap-await",
          mandatory_count: 9,
          passed_count: 8,
          unmet_ids: ["OBL-09-UX"],
          open_defect_count: 0,
          awaiting_approval: true,
          awaiting_approval_ids: ["OBL-09-UX"],
          updated_at: now,
        },
      ],
    });
    const detail: SessionDetailPayload = {
      session: snap.sessions[0],
      goals: [
        {
          goal: {
            goal_id: "goal-await-01",
            session_id: "sess-alpha-1111",
            repo_root: "/repo/coord-broker",
            worktree_path: "/repo/wt-alpha",
            branch: "feat/alpha",
            summary: "All automated obligations passed",
            assurance: "release",
            state: "locked",
            contract_hash: "chash-await",
            last_verdict: "INCOMPLETE",
            last_snapshot_id: "snap-await",
            basis: [{ id: "B01", kind: "requirement", origin: "explicit", text: "UX audit sign-off" }],
            obligations: [
              {
                id: "OBL-09-UX",
                basis_ids: ["B01"],
                summary: "Operator UX audit sign-off",
                expected_result: "Approved by operator",
                risk_level: "R2",
                mandatory: true,
                exec_kind: "approval",
                min_independence: "external-approval",
              },
            ],
            created_at: now,
            updated_at: now,
          },
          latest_run: {
            run_id: "run-await",
            goal_id: "goal-await-01",
            session_id: "sess-alpha-1111",
            contract_hash: "chash-await",
            snapshot_id: "snap-await",
            head_sha: "abc1234",
            worktree_clean: true,
            assurance: "release",
            qa_verdict: "INCOMPLETE",
            release_ready: false,
            obligation_summary: { mandatory: 9, passed: 8, failed: 0, blocked: 0, incomplete: 1 },
            outcomes: [
              {
                obligation_id: "OBL-09-UX",
                mandatory: true,
                outcome: "INCOMPLETE",
                summary: "Awaiting operator",
                reasons: ["INDEPENDENCE_NOT_MET"],
              },
            ],
            created_at: now,
          },
          delivery_gate: {
            has_locked_goal: true,
            allowed: false,
            goal_id: "goal-await-01",
            qa_verdict: "INCOMPLETE",
            snapshot_matched: true,
            contract_matched: true,
            worktree_clean: true,
            awaiting_approval: true,
            awaiting_approval_ids: ["OBL-09-UX"],
            passed_count: 8,
            mandatory_count: 9,
            unmet_ids: ["OBL-09-UX"],
          },
        },
      ],
      decisions: [],
      threads: [],
      waivers: [],
      verify_running: {},
    };

    const { client } = createMockClient((name) => {
      if (name === "coord_app_session_detail") return { structuredContent: detail };
      return { structuredContent: snap };
    });

    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();
    const user = userEvent.setup({ document: domWindow.document });

    // Session card displays distinct lavender "Awaiting Approval 8/9" pill (not INCOMPLETE)
    const alphaCard = document.querySelector<HTMLElement>('[data-session-id="sess-alpha-1111"]')!;
    const sessPill = within(alphaCard).getByText("Awaiting Approval 8/9");
    expect(sessPill.className).toContain("lav");
    expect(within(alphaCard).queryByText(/INCOMPLETE/)).toBeNull();

    // Open Drawer and verify lavender header pill + Delivery Gate automated-checks-passed banner
    await user.click(within(alphaCard).getByRole("button", { name: "Inspect" }));
    const dialog = await within(document.body).findByRole("dialog");
    expect(within(dialog).getByText("All automated checks passed — awaiting 1 operator approval(s) (OBL-09-UX)")).toBeTruthy();
    const gateBanner = dialog.querySelector<HTMLElement>(".delivery-gate-banner")!;
    expect(gateBanner.className).toContain("is-awaiting");

    // Verify all 4 locales (en, ko, zh, ja) render localized Awaiting Approval labels cleanly
    const locales: Locale[] = ["ko", "zh", "ja", "en"];
    for (const loc of locales) {
      const m = getMessages(loc);
      const langSelect = document.querySelector<HTMLSelectElement>("select.lang-select")!;
      await user.selectOptions(langSelect, loc);
      const updatedAlpha = document.querySelector<HTMLElement>('[data-session-id="sess-alpha-1111"]')!;
      expect(within(updatedAlpha).getByText(`${m.goalAwaitingApproval} 8/9`)).toBeTruthy();
      const liveDialog = within(document.body).getByRole("dialog");
      expect(within(liveDialog).getByText(m.drawerGateAwaitingApproval(1, "OBL-09-UX"))).toBeTruthy();
    }
  });

  test("Repo Filter dropdown switches repos and preserves repo_root across polls and mutations", async () => {
    const snapAll = makeBaseSnapshot({
      filter_repo: "",
      repos: ["/repo/coord-broker", "/repo/other-service"],
    });
    const snapFiltered = makeBaseSnapshot({
      filter_repo: "/repo/coord-broker",
      repos: ["/repo/coord-broker", "/repo/other-service"],
    });

    const { client, calls } = createMockClient((name, args) => {
      if (args?.repo_root === "/repo/coord-broker") {
        return { structuredContent: snapFiltered };
      }
      return { structuredContent: snapAll };
    });

    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();

    const repoSel = within(document.getElementById("app")!).getByLabelText("Repository filter") as HTMLSelectElement;
    expect(repoSel.value).toBe("");
    const optionTexts = Array.from(repoSel.options).map((o) => o.textContent);
    expect(optionTexts).toEqual(["All Repos", "coord-broker", "other-service"]);

    const user = userEvent.setup({ document: domWindow.document });
    await user.selectOptions(repoSel, "/repo/coord-broker");

    expect(activeController.getState().selectedRepo).toBe("/repo/coord-broker");
    expect(
      calls.some((c) => c.name === "coord_app_snapshot" && c.arguments?.repo_root === "/repo/coord-broker"),
    ).toBe(true);

    // 12s poll MUST preserve selected repo_root
    calls.length = 0;
    await activeController.pollOnce();
    expect(
      calls.some((c) => c.name === "coord_app_snapshot" && c.arguments?.repo_root === "/repo/coord-broker"),
    ).toBe(true);

    // Mutation (Resolve decision, Mark Done, Prune) MUST preserve selected repo_root
    calls.length = 0;
    const decCard = document.getElementById("decision-card-dec-l3-open")!;
    await user.click(within(decCard).getByRole("button", { name: "Approve" }));
    expect(
      calls.some((c) => c.name === "coord_app_resolve_decision" && c.arguments?.repo_root === "/repo/coord-broker"),
    ).toBe(true);

    calls.length = 0;
    await user.click(within(document.getElementById("app")!).getByRole("button", { name: "Prune" }));
    expect(
      calls.some((c) => c.name === "coord_app_prune_stale" && c.arguments?.repo_root === "/repo/coord-broker"),
    ).toBe(true);

    // Switch back to All Repos ("") and verify waive_conflict & release_lock keep entity repo_root while passing filter_repo: ""
    const snapWithLock = makeBaseSnapshot({
      filter_repo: "",
      repos: ["/repo/coord-broker", "/repo/other-service"],
      locks: [
        {
          resource: "deploy:prod",
          repo_root: "/repo/other-service",
          owner_session: "sess-alpha-1111",
          reason: "Release window",
          acquired_at: new Date().toISOString(),
          expires_at: new Date(Date.now() + 600_000).toISOString(),
        },
      ],
    });
    const repoSelAfter = within(document.getElementById("app")!).getByLabelText("Repository filter") as HTMLSelectElement;
    await user.selectOptions(repoSelAfter, "");
    expect(activeController.getState().selectedRepo).toBe("");
    expect(calls.some((c) => c.name === "coord_app_snapshot" && c.arguments?.repo_root === "")).toBe(true);

    // Mount a second controller with a lock while in All Repos mode and verify release_lock sends filter_repo: ""
    activeController.destroy();
    const { client: lockClient, calls: lockCalls } = createMockClient(() => ({ structuredContent: snapWithLock }));
    activeController = createBoardController({ client: lockClient, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();
    await user.click(within(document.getElementById("app")!).getByRole("button", { name: "Release" }));
    expect(lockCalls.find((c) => c.name === "coord_app_release_lock")?.arguments).toMatchObject({
      repo_root: "/repo/other-service",
      filter_repo: "",
      resource: "deploy:prod",
    });
  });

  test("Decision card renders repo_name, session_label, hit_count, expires_at countdown, localized obligation title & Show All resolved dedup", async () => {
    const now = new Date().toISOString();
    const tOld = new Date(Date.now() - 3600_000).toISOString();
    const tMid = new Date(Date.now() - 1800_000).toISOString();
    const tNew = new Date(Date.now() - 60_000).toISOString();
    const future = new Date(Date.now() + 25 * 60_000).toISOString();

    const snap = makeBaseSnapshot({
      repos: ["/repo/coord-broker", "/repo/other-service"],
      decisions: [
        {
          decision_id: "dec-bumped",
          source: "policy",
          kind: "L3_MUTATION_APPROVAL",
          tier: "L3",
          repo_uid: "/repo/other-service",
          repo_name: "other-service",
          session_id: "sess-alpha-1111",
          session_label: "Alpha Feature Implementation",
          diff_tree_hash: "ast-dup-111",
          title: "Run production db migration",
          status: "pending",
          hit_count: 3,
          expires_at: future,
          created_at: tOld,
          updated_at: tNew,
        },
        {
          decision_id: "tk-obl:goal-alpha-01:OBL-09",
          source: "traceknot_obligation",
          kind: "TRACEKNOT_OBLIGATION_APPROVAL",
          tier: "L2",
          repo_uid: "/repo/coord-broker",
          repo_name: "coord-broker",
          session_id: "sess-alpha-1111",
          session_label: "Alpha Feature Implementation",
          goal_id: "goal-alpha-01",
          obligation_id: "OBL-09",
          snapshot_id: "snap-9999",
          title: "Approve obligation OBL-09 (raw english prefix)",
          evidence: { obligation_summary: "UX usability sign-off" },
          status: "pending",
          created_at: now,
        },
        // 3 duplicate expired rows for same (kind, session_id, diff_tree_hash) -> should collapse to 1 with "+2 prior"
        {
          decision_id: "dec-exp-1",
          source: "policy",
          kind: "L3_MUTATION_APPROVAL",
          tier: "L3",
          repo_uid: "/repo/coord-broker",
          repo_name: "coord-broker",
          session_id: "sess-alpha-1111",
          diff_tree_hash: "ast-expired-same",
          title: "Older expired attempt 1",
          status: "expired",
          created_at: tOld,
          resolved_at: tOld,
        },
        {
          decision_id: "dec-exp-2",
          source: "policy",
          kind: "L3_MUTATION_APPROVAL",
          tier: "L3",
          repo_uid: "/repo/coord-broker",
          repo_name: "coord-broker",
          session_id: "sess-alpha-1111",
          diff_tree_hash: "ast-expired-same",
          title: "Older expired attempt 2",
          status: "expired",
          created_at: tMid,
          resolved_at: tMid,
        },
        {
          decision_id: "dec-exp-3",
          source: "policy",
          kind: "L3_MUTATION_APPROVAL",
          tier: "L3",
          repo_uid: "/repo/coord-broker",
          repo_name: "coord-broker",
          session_id: "sess-alpha-1111",
          diff_tree_hash: "ast-expired-same",
          title: "Latest expired attempt 3",
          status: "expired",
          created_at: tNew,
          resolved_at: tNew,
        },
      ],
    });

    const { client } = createMockClient(() => ({ structuredContent: snap }));
    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();

    const bumpedCard = document.getElementById("decision-card-dec-bumped")!;
    expect(within(bumpedCard).getByText("other-service")).toBeTruthy();
    expect(within(bumpedCard).getByText("Alpha Feature Implementation")).toBeTruthy();
    expect(within(bumpedCard).getByText("×3")).toBeTruthy();
    const cd = bumpedCard.querySelector<HTMLElement>(".countdown[data-expires-at]");
    expect(cd).toBeTruthy();
    expect(cd?.getAttribute("data-expires-at")).toBe(future);

    // Localized Traceknot obligation title uses obligation_id + obligation_summary (no raw "Approve obligation" prefix)
    const oblCard = document.getElementById("decision-card-tk-obl:goal-alpha-01:OBL-09")!;
    expect(within(oblCard).getByText("OBL-09 · UX usability sign-off")).toBeTruthy();
    expect(within(oblCard).queryByText(/Approve obligation OBL-09/)).toBeNull();

    // Show All collapses the 3 duplicate expired rows into 1 (the latest) with "+2 prior"
    const user = userEvent.setup({ document: domWindow.document });
    await user.click(within(document.getElementById("section-decisions")!).getByRole("button", { name: /All \(3\)/ }));

    const queueAll = within(document.getElementById("section-decisions")!);
    expect(queueAll.getByText("Latest expired attempt 3")).toBeTruthy();
    expect(queueAll.queryByText("Older expired attempt 1")).toBeNull();
    expect(queueAll.queryByText("Older expired attempt 2")).toBeNull();
    expect(queueAll.getByText("+2 prior")).toBeTruthy();

    // Verify Korean localization for hit_count and prior count
    const langSelect = document.querySelector<HTMLSelectElement>("select.lang-select")!;
    await user.selectOptions(langSelect, "ko");
    const queueKo = within(document.getElementById("section-decisions")!);
    expect(queueKo.getByText("재요청 3회")).toBeTruthy();
    expect(queueKo.getByText("+2건 이전 이력")).toBeTruthy();
  });

  test("P2-1 Cross-Repo Blind-Spot Indicator switches to All Repos on click", async () => {
    const snapFiltered = makeBaseSnapshot({
      filter_repo: "/repo/coord-broker",
      repos: ["/repo/coord-broker", "/repo/other-service"],
      summary: {
        active_sessions: 1,
        total_sessions: 1,
        conflict_pairs: 0,
        merge_conflicts: 0,
        open_threads: 0,
        agreed_threads: 0,
        active_locks: 0,
        behind_sessions: 0,
        pending_handoffs: 0,
        global_pending_decisions: 4,
        other_repos_pending_decisions: 3,
      },
    });
    const snapAll = makeBaseSnapshot({
      filter_repo: "",
      repos: ["/repo/coord-broker", "/repo/other-service"],
      summary: {
        active_sessions: 2,
        total_sessions: 2,
        conflict_pairs: 0,
        merge_conflicts: 0,
        open_threads: 0,
        agreed_threads: 0,
        active_locks: 0,
        behind_sessions: 0,
        pending_handoffs: 0,
        global_pending_decisions: 4,
        other_repos_pending_decisions: 0,
      },
    });

    let snapCallCount = 0;
    const { client, calls } = createMockClient((_name, args) => {
      snapCallCount += 1;
      if (snapCallCount === 1 || args?.repo_root === "/repo/coord-broker") {
        return { structuredContent: snapFiltered };
      }
      return { structuredContent: snapAll };
    });

    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();

    const pill = document.getElementById("other-repos-pending-btn")!;
    expect(pill).toBeTruthy();
    expect(pill.textContent).toBe("Other repos +3");

    const user = userEvent.setup({ document: domWindow.document });
    await user.click(pill);
    expect(activeController.getState().selectedRepo).toBe("");
    expect(calls.some((c) => c.name === "coord_app_snapshot" && c.arguments?.repo_root === "")).toBe(true);
    expect(document.getElementById("other-repos-pending-btn")).toBeNull();
  });

  test("P2-2 Destructive 2-step arming for L1 Freeze & L3 Hard Stop + Escape & outside-click disarm", async () => {
    const snap = makeBaseSnapshot({
      kill_switch: {
        level: 0,
        kill_epoch: 1,
        safe_halt: false,
        updated_at: new Date().toISOString(),
      },
    });
    const { client, calls } = createMockClient(() => ({ structuredContent: snap }));
    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();

    const user = userEvent.setup({ document: domWindow.document });
    const appEl = document.getElementById("app")!;

    // 1st click on L1 Freeze arms without calling RPC
    await user.click(within(appEl).getByRole("button", { name: "L1 Freeze" }));
    expect(calls.some((c) => c.name === "coord_app_set_kill_switch")).toBe(false);
    const armedFreeze = within(appEl).getByRole("button", { name: "Confirm?" });
    expect(armedFreeze.getAttribute("data-armed")).toBe("true");
    expect(armedFreeze.getAttribute("aria-pressed")).toBe("true");

    // Escape disarms cleanly
    await user.keyboard("{Escape}");
    expect(within(appEl).queryByRole("button", { name: "Confirm?" })).toBeNull();
    expect(within(appEl).getByRole("button", { name: "L1 Freeze" })).toBeTruthy();

    // 1st click on L3 Hard Stop arms; clicking outside disarms
    await user.click(within(appEl).getByRole("button", { name: "L3 Hard Stop" }));
    expect(within(appEl).getByRole("button", { name: "Confirm?" })).toBeTruthy();
    await user.click(document.querySelector(".brand h1")!);
    expect(within(appEl).queryByRole("button", { name: "Confirm?" })).toBeNull();

    // 1st click -> 2nd click executes L3 Hard Stop RPC
    await user.click(within(appEl).getByRole("button", { name: "L3 Hard Stop" }));
    expect(calls.some((c) => c.name === "coord_app_set_kill_switch")).toBe(false);
    await user.click(within(appEl).getByRole("button", { name: "Confirm?" }));
    expect(
      calls.some((c) => c.name === "coord_app_set_kill_switch" && c.arguments?.level === 3),
    ).toBe(true);
  });

  test("P2-3 Decision Queue source filter chips (>=4 pending), persistence across poll, and empty reset", async () => {
    const snap = makeBaseSnapshot(); // has 6 pending decisions across policy, traceknot, thread
    const { client } = createMockClient(() => ({ structuredContent: snap }));
    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();

    const user = userEvent.setup({ document: domWindow.document });
    const getFilterBar = () => document.querySelector<HTMLElement>(".decision-filter-bar")!;
    expect(getFilterBar()).toBeTruthy();
    expect(within(getFilterBar()).getByRole("button", { name: "All (6)" })).toBeTruthy();
    expect(within(getFilterBar()).getByRole("button", { name: "L3 Policy (3)" })).toBeTruthy();
    expect(within(getFilterBar()).getByRole("button", { name: "Traceknot (2)" })).toBeTruthy();
    expect(within(getFilterBar()).getByRole("button", { name: "Threads (1)" })).toBeTruthy();

    // Click Traceknot filter chip -> only 2 Traceknot cards shown
    await user.click(within(getFilterBar()).getByRole("button", { name: "Traceknot (2)" }));
    expect(document.querySelectorAll("#section-decisions .decision-card").length).toBe(2);

    // 12s poll preserves active Traceknot filter chip!
    await activeController.pollOnce();
    expect(document.querySelectorAll("#section-decisions .decision-card").length).toBe(2);
    expect(
      within(getFilterBar()).getByRole("button", { name: "Traceknot (2)" }).getAttribute("aria-pressed"),
    ).toBe("true");

    // Reset back to All
    await user.click(within(getFilterBar()).getByRole("button", { name: "All (6)" }));
    expect(document.querySelectorAll("#section-decisions .decision-card").length).toBe(6);
  });

  test("P2-4/P2-6/P2-7 Blank title fallback, duplicate repo basename disambiguation, Prune toast + locale clear, and keyboard r/j/k/Esc", async () => {
    const now = new Date().toISOString();
    const snap = makeBaseSnapshot({
      repos: ["/org-a/api", "/org-b/api"],
      sessions: [
        {
          session: {
            session_id: "sess-notitle-01",
            repo_root: "/org-a/api",
            worktree_path: "/org-a/wt-1",
            branch: "feat/fallback-branch",
            title: "",
            behind_main: 0,
            status: "implementing",
            summary: "Working without explicit title",
            claimed_paths: [],
            claimed_resources: [],
            delegated_issues: [],
            updated_at: now,
            heartbeat_at: now,
          },
        },
      ],
      goals: [],
      decisions: [
        {
          decision_id: "dec-dup-repo-a",
          source: "policy",
          kind: "L3_MUTATION_APPROVAL",
          tier: "L3",
          repo_uid: "/org-a/api",
          repo_name: "api",
          session_id: "sess-notitle-01",
          title: "Org A deploy",
          status: "pending",
          created_at: now,
        },
        {
          decision_id: "dec-dup-repo-b",
          source: "policy",
          kind: "L3_MUTATION_APPROVAL",
          tier: "L3",
          repo_uid: "/org-b/api",
          repo_name: "api",
          session_id: "sess-notitle-01",
          title: "Org B deploy",
          status: "pending",
          created_at: now,
        },
      ],
    });

    const { client, calls } = createMockClient(() => ({ structuredContent: snap }));
    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();

    const user = userEvent.setup({ document: domWindow.document });

    // P2-4: Blank session title falls back to branch and is clickable
    const sessCard = document.querySelector<HTMLElement>('[data-session-id="sess-notitle-01"]')!;
    const titleBtn = sessCard.querySelector<HTMLButtonElement>(".session-title-btn")!;
    expect(titleBtn).toBeTruthy();
    expect(titleBtn.textContent).toBe("feat/fallback-branch");

    // P2-6: Duplicate repo basenames disambiguated as parent/base in #repo-select and .repo-badge
    const repoSel = document.getElementById("repo-select") as HTMLSelectElement;
    expect(Array.from(repoSel.options).map((o) => o.textContent)).toEqual(["All Repos", "org-a/api", "org-b/api"]);
    expect(within(document.getElementById("decision-card-dec-dup-repo-a")!).getByText("org-a/api")).toBeTruthy();
    expect(within(document.getElementById("decision-card-dec-dup-repo-b")!).getByText("org-b/api")).toBeTruthy();

    // P2-6: Prune shows completion toast, and switching locale via #lang-select clears active toast immediately
    await user.click(within(document.getElementById("app")!).getByRole("button", { name: "Prune" }));
    const toast = document.getElementById("coord-toast")!;
    expect(toast.textContent).toBe("Stale sessions pruned");
    expect(toast.classList.contains("show")).toBe(true);

    const langSel = document.getElementById("lang-select") as HTMLSelectElement;
    await user.selectOptions(langSel, "ko");
    expect(toast.classList.contains("show")).toBe(false);
    expect(toast.textContent).toBe("");

    // P2-7: Keyboard shortcuts r (refresh), j/k (card navigation), Esc (clear focus)
    calls.length = 0;
    await user.keyboard("r");
    expect(calls.some((c) => c.name === "coord_app_snapshot")).toBe(true);

    await user.keyboard("j");
    expect(document.getElementById("decision-card-dec-dup-repo-a")!.classList.contains("kb-focused")).toBe(true);
    await user.keyboard("j");
    expect(document.getElementById("decision-card-dec-dup-repo-b")!.classList.contains("kb-focused")).toBe(true);
    await user.keyboard("k");
    expect(document.getElementById("decision-card-dec-dup-repo-a")!.classList.contains("kb-focused")).toBe(true);
    await user.keyboard("{Escape}");
    expect(document.getElementById("decision-card-dec-dup-repo-a")!.classList.contains("kb-focused")).toBe(false);

    // Footer shortcut hint present
    expect(document.querySelector(".board-footer")?.textContent).toContain("r ");
  });

  test("v0.3.2 last_action_wakeup toast feedback for queued/sent, more_approvals_pending, and recipient_already_running", async () => {
    const snap = makeBaseSnapshot();
    const detail = makeSessionDetail(snap);
    let nextWakeup: { status: string; skip_reason?: string } | undefined;

    const { client } = createMockClient((name) => {
      if (name === "coord_app_session_detail") return { structuredContent: detail };
      if (
        name === "coord_app_resolve_decision" ||
        name === "coord_app_approve_obligation" ||
        name === "coord_app_accept_risk" ||
        name === "coord_app_unlock_goal" ||
        name === "coord_app_resolve_thread"
      ) {
        return {
          structuredContent: {
            ...snap,
            last_action_wakeup: nextWakeup,
          },
        };
      }
      return { structuredContent: snap };
    });

    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();
    const user = userEvent.setup({ document: domWindow.document });

    // 1. status: "queued" -> appends "Session wakeup triggered"
    nextWakeup = { status: "queued" };
    await user.click(within(document.getElementById("decision-card-dec-l3-open")!).getByRole("button", { name: "Approve" }));
    expect(document.getElementById("coord-toast")?.textContent).toContain("Session wakeup triggered");

    // 2. status: "skipped", skip_reason: "more_approvals_pending"
    nextWakeup = { status: "skipped", skip_reason: "more_approvals_pending" };
    const oblCard = document.getElementById("decision-card-tk-obl:goal-alpha-01:OBL-02")!;
    await user.click(within(oblCard).getByRole("button", { name: "Approve Obligation" }));
    const oblCardOpen = document.getElementById("decision-card-tk-obl:goal-alpha-01:OBL-02")!;
    await user.click(within(oblCardOpen).getByRole("button", { name: "Confirm Approval" }));
    expect(document.getElementById("coord-toast")?.textContent).toBe(
      "Approved — waiting for remaining approvals before waking session",
    );

    // 3. status: "skipped", skip_reason: "recipient_already_running"
    nextWakeup = { status: "skipped", skip_reason: "recipient_already_running" };
    const thrCard = document.getElementById("decision-card-thr-dec:thr-esc-001")!;
    await user.click(within(thrCard).getByRole("button", { name: "Force Agree" }));
    expect(document.getElementById("coord-toast")?.textContent).toContain(
      "Session is already running (urgent notice injected)",
    );

    // 4. Korean localization for "sent" wakeup on unlock_goal
    const langSel = document.getElementById("lang-select") as HTMLSelectElement;
    await user.selectOptions(langSel, "ko");
    nextWakeup = { status: "sent" };
    const alphaCard = document.querySelector<HTMLElement>('[data-session-id="sess-alpha-1111"]')!;
    await user.click(within(alphaCard).getByRole("button", { name: "상세" }));
    const dialog = await within(document.body).findByRole("dialog");
    await user.click(within(dialog).getByRole("button", { name: "목표 잠금 해제" }));
    const liveDialog = within(document.body).getByRole("dialog");
    await user.type(within(liveDialog).getByLabelText("운영자 잠금 해제 사유 필수 입력…"), "긴급 해제");
    await user.click(within(liveDialog).getByRole("button", { name: "잠금 해제 확인" }));
    expect(document.getElementById("coord-toast")?.textContent).toContain("세션 자동 깨움 요청됨");
  });

  test("L3_SECRET_HEURISTIC_APPROVAL renders localized badge across 4 locales, safe file:line + rule metadata, and ONLY Approve/Reject (no Approve Similar / Downgrade)", async () => {
    const now = new Date().toISOString();
    const snap = makeBaseSnapshot({
      decisions: [
        {
          decision_id: "dec-sec-heur-1",
          source: "policy",
          kind: "L3_SECRET_HEURISTIC_APPROVAL",
          tier: "L3",
          repo_uid: "/repo/coord-broker",
          session_id: "sess-alpha-1111",
          diff_tree_hash: "sha256payload999",
          title: "Approve heuristic secret in src/auth/token.ts:42",
          evidence: {
            file: "src/auth/token.ts",
            line: 42,
            rule: "high_entropy_assignment",
            is_heuristic: true,
            action: "write_file",
          },
          status: "pending",
          created_at: now,
        },
      ],
    });

    const { client, calls } = createMockClient(() => ({ structuredContent: snap }));
    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();
    const user = userEvent.setup({ document: domWindow.document });

    const expectedBadges: Array<{ loc: Locale; badge: string; approve: string; reject: string }> = [
      { loc: "en", badge: "Heuristic Secret", approve: "Approve", reject: "Reject" },
      { loc: "ko", badge: "시크릿 휴리스틱", approve: "승인", reject: "반려" },
      { loc: "zh", badge: "启发式密钥", approve: "批准", reject: "拒绝" },
      { loc: "ja", badge: "ヒューリスティック機密", approve: "承認", reject: "却下" },
    ];

    const langSel = () => document.getElementById("lang-select") as HTMLSelectElement;
    for (const row of expectedBadges) {
      await user.selectOptions(langSel(), row.loc);
      const card = document.getElementById("decision-card-dec-sec-heur-1")!;
      expect(card).toBeTruthy();
      expect(card.classList.contains("is-secret-heuristic")).toBe(true);
      expect(within(card).getByText(row.badge)).toBeTruthy();
      expect(within(card).getByText("src/auth/token.ts:42")).toBeTruthy();
      expect(within(card).getByText("high_entropy_assignment")).toBeTruthy();

      const footerActions = card.querySelectorAll(".decision-footer .decision-actions")[1] as HTMLElement;
      const actionLabels = Array.from(footerActions.querySelectorAll("button")).map((b) => b.textContent);
      expect(actionLabels).toEqual([row.approve, row.reject]);
      expect(card.textContent).not.toContain("Approve Similar");
      expect(card.textContent).not.toContain("session_pattern");
      expect(card.textContent).not.toContain("Downgrade");
    }

    await user.selectOptions(langSel(), "en");
    calls.length = 0;
    const cardEn = document.getElementById("decision-card-dec-sec-heur-1")!;
    await user.click(within(cardEn).getByRole("button", { name: "Approve" }));
    const resolveCall = calls.find((c) => c.name === "coord_app_resolve_decision");
    expect(resolveCall).toBeTruthy();
    expect(resolveCall?.arguments?.decision_id).toBe("dec-sec-heur-1");
    expect(resolveCall?.arguments?.verdict).toBe("approved");
    expect(resolveCall?.arguments?.expected_diff_tree_hash).toBe("sha256payload999");
    expect(resolveCall?.arguments?.scope).toBeUndefined();
  });

  test("Hook Friction (24h) renders count badge on telemetry toggle, top rules + recent denials across 4 locales, and prevents XSS injection", async () => {
    const now = new Date().toISOString();
    const xssPayload = `<img src=x onerror="window.__xss=1"><script>window.__xss=2</script>`;
    const snap = makeBaseSnapshot({
      sessions: [],
      goals: [],
      decisions: [],
      threads: [],
      waivers: [],
      friction: {
        since: now,
        repo_root: "/repo/coord-broker",
        total: 4,
        by_rule: [
          { hook_event: "PreToolUse", rule: "zero_secret_exfil_heuristic", count: 3 },
          { hook_event: "PreToolUse", rule: xssPayload, count: 1 },
        ],
        recent: [
          {
            id: 11,
            session_id: "sess-alpha-1111",
            hook_event: "PreToolUse",
            rule: "zero_secret_exfil_heuristic",
            target: "src/config.ts",
            reason: "heuristic secret pattern matched",
            created_at: now,
          },
          {
            id: 10,
            session_id: "sess-beta-2222",
            hook_event: "PreToolUse",
            rule: xssPayload,
            target: `bad/${xssPayload}`,
            reason: `blocked: ${xssPayload}`,
            created_at: now,
          },
        ],
      },
    });

    const { client } = createMockClient(() => ({ structuredContent: snap }));
    activeController = createBoardController({ client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();
    const user = userEvent.setup({ document: domWindow.document });

    // Compact count badge shown on collapsed telemetry drawer toggle when total > 0.
    const fChip = document.querySelector<HTMLElement>('[data-telemetry-chip="friction"]')!;
    expect(fChip).toBeTruthy();
    expect(fChip.textContent).toBe("Friction 4");

    // Expand telemetry drawer to inspect Hook Friction (24h) section.
    const toggle = document.querySelector<HTMLButtonElement>(".telemetry-toggle")!;
    await user.click(toggle);

    const frictionSec = document.getElementById("section-friction")!;
    expect(frictionSec).toBeTruthy();
    expect(within(frictionSec).getByText("Hook Friction (24h)")).toBeTruthy();
    expect(within(frictionSec).getByText("×3")).toBeTruthy();
    expect(within(frictionSec).getAllByText("zero_secret_exfil_heuristic").length).toBeGreaterThanOrEqual(1);
    expect(within(frictionSec).getAllByText("src/config.ts").length).toBeGreaterThanOrEqual(1);

    // XSS check: raw HTML payloads must NEVER materialize as <img> or <script> elements.
    expect(frictionSec.querySelectorAll("img").length).toBe(0);
    expect(frictionSec.querySelectorAll("script").length).toBe(0);
    expect(frictionSec.textContent).toContain(xssPayload);

    // Verify localized friction headings & toggle chip across all 4 locales.
    const localeChecks: Array<{ loc: Locale; heading: string; chipPrefix: string }> = [
      { loc: "ko", heading: "훅 마찰 (24시간)", chipPrefix: "차단 4" },
      { loc: "zh", heading: "Hook 拦截 (24h)", chipPrefix: "拦截 4" },
      { loc: "ja", heading: "フック摩擦 (24時間)", chipPrefix: "ブロック 4" },
    ];
    for (const check of localeChecks) {
      await user.selectOptions(document.getElementById("lang-select") as HTMLSelectElement, check.loc);
      expect(document.querySelector('[data-telemetry-chip="friction"]')?.textContent).toBe(check.chipPrefix);
      expect(within(document.getElementById("section-friction")!).getByText(check.heading)).toBeTruthy();
    }

    // When friction total is 0, compact count badge is omitted and empty state is rendered.
    activeController.destroy();
    const zeroSnap = makeBaseSnapshot({
      sessions: [],
      goals: [],
      decisions: [],
      threads: [],
      waivers: [],
      friction: { total: 0, by_rule: [], recent: [] },
    });
    const zeroMock = createMockClient(() => ({ structuredContent: zeroSnap }));
    activeController = createBoardController({ client: zeroMock.client, initialLocale: "en", pollIntervalMs: 60_000 });
    await activeController.boot();
    expect(document.querySelector('[data-telemetry-chip="friction"]')).toBeNull();
    await user.click(document.querySelector<HTMLButtonElement>(".telemetry-toggle")!);
    expect(within(document.getElementById("section-friction")!).getByText("No hook denials in the last 24h.")).toBeTruthy();
  });
});
