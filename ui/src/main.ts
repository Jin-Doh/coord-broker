import {
  App,
  applyDocumentTheme,
  applyHostStyleVariables,
} from "@modelcontextprotocol/ext-apps";
import { MASCOTS, type MascotMood } from "./mascots";
import {
  LOCALE_OPTIONS,
  detectLocale,
  getMessages,
  hasSavedLocale,
  normalizeLocale,
  saveLocale,
  type Locale,
  type Messages,
} from "./i18n";

interface DelegatedIssue {
  issue: string;
  owner: string;
  from_session?: string;
}
interface PendingExternal {
  kind: string;
  ref: string;
  note?: string;
  started_at: string;
}
interface SessionRecord {
  session_id: string;
  repo_root: string;
  worktree_path: string;
  branch: string;
  title?: string;
  base_commit_sha?: string;
  behind_main: number;
  status: string;
  summary: string;
  claimed_paths: string[];
  touched_paths?: string[];
  claimed_resources: string[];
  delegated_issues: DelegatedIssue[];
  pending_external?: PendingExternal;
  run_state?: string;
  last_active_at?: string;
  updated_at: string;
  heartbeat_at: string;
}
interface WorktreeSnapshot {
  repo_root: string;
  worktree_path: string;
  branch: string;
  head_sha: string;
  behind_main: number;
  dirty_files: string[];
  branch_diff_files: string[];
}
interface ConflictInfo {
  other_session_id: string;
  overlap_paths?: string[];
  overlap_resources?: string[];
  severity?: "merge_conflict" | "clean_merge" | "overlap_only";
  merge_conflict_files?: string[];
  merge_detail?: string;
}
interface ReconciledSession {
  session: SessionRecord;
  worktree?: WorktreeSnapshot;
  unclaimed_files?: string[];
  conflicts?: ConflictInfo[];
  stalled?: boolean;
  stalled_reason?: string;
  idle_seconds?: number;
}
interface CoordRound {
  thread_id: string;
  round: number;
  sender_session: string;
  intent: string;
  payload: unknown;
  created_at: string;
}
interface CoordThread {
  thread_id: string;
  repo_root: string;
  initiator_session: string;
  target_session: string;
  status: string;
  current_round: number;
  lease_expires_at: string;
  escalation_summary?: string;
  created_at: string;
  updated_at: string;
  rounds?: CoordRound[];
}
interface ResourceLock {
  resource: string;
  repo_root: string;
  owner_session: string;
  reason?: string;
  acquired_at: string;
  expires_at: string;
}
interface HandoffJob {
  id: string;
  tenant_id: string;
  target: string;
  status: string;
  local_session_id?: string;
  updated_at: string;
}
interface OverseerNote {
  id: string;
  session_id: string;
  note: string;
  created_at: string;
  delivered_at?: string;
  acked_at?: string;
}
interface BoardSummary {
  active_sessions: number;
  total_sessions: number;
  stalled_sessions?: number;
  conflict_pairs: number;
  merge_conflicts: number;
  open_threads: number;
  agreed_threads: number;
  active_locks: number;
  behind_sessions: number;
  pending_handoffs: number;
}
interface DecisionCard {
  decision_id: string;
  kind: string;
  tier: string;
  repo_uid: string;
  session_id?: string;
  job_id?: string;
  head_sha?: string;
  diff_tree_hash?: string;
  title: string;
  evidence?: unknown;
  status: string;
  note?: string;
  created_at: string;
  resolved_at?: string;
}
interface KillSwitchState {
  level: number;
  kill_epoch: number;
  safe_halt: boolean;
  reason?: string;
  updated_by?: string;
  updated_at: string;
}
interface AutonomyBudget {
  scope: string;
  auto_prs_hour: number;
  max_auto_prs_hour: number;
  auto_deploys_l1_day: number;
  auto_deploys_l2_day: number;
  tokens_used_day: number;
  max_tokens_day: number;
  active_healers: number;
  max_active_healers: number;
}
interface ShipItem {
  item_id: string;
  session_id: string;
  branch: string;
  pinned_sha: string;
  state: string;
  priority: string;
  ejection_count: number;
  train_id?: string;
}
interface InvariantRecord {
  id: string;
  authority_class: string;
  state: string;
  tier: string;
  severity: string;
  kind: string;
  true_hits: number;
  override_hits: number;
}
interface HealingJob {
  job_id: string;
  incident_id: string;
  service: string;
  tier: string;
  state: string;
  retry_count: number;
  spawn_depth: number;
}
interface TimelineState {
  loading: boolean;
  error: string;
  frames: unknown[];
  raw: unknown;
  index: number;
}
interface BoardSnapshot {
  generated_at: string;
  filter_repo?: string;
  repos: string[];
  sessions: ReconciledSession[];
  worktrees: WorktreeSnapshot[];
  threads: CoordThread[];
  locks: ResourceLock[];
  handoffs: HandoffJob[];
  notes: OverseerNote[];
  summary: BoardSummary;
  decisions?: DecisionCard[];
  kill_switch?: KillSwitchState;
  budgets?: AutonomyBudget[];
  train_items?: ShipItem[];
  invariants?: InvariantRecord[];
  healing_jobs?: HealingJob[];
}

type NarrowTab = "sessions" | "conflicts" | "threads" | "locks" | "kernel";

const STATUS_TONE: Record<string, string> = {
  analyzing: "sky",
  coordinating: "lav",
  implementing: "mint",
  blocked: "amber",
  done: "neutral",
};
const THREAD_TONE: Record<string, string> = {
  open: "lav",
  agreed: "mint",
  escalated: "coral",
  expired: "neutral",
};

const SESSION_DISPLAY_CAP = 6;
const HERO_COMPACT_KEY = "coord_hero_compact";
const STATUS_PRIORITY: Record<string, number> = {
  coordinating: 0,
  implementing: 1,
  blocked: 2,
  analyzing: 3,
  done: 4,
};

function readCompactPref(): boolean {
  try {
    return window.localStorage.getItem(HERO_COMPACT_KEY) === "1";
  } catch {
    return false;
  }
}
function saveCompactPref(v: boolean): void {
  try {
    window.localStorage.setItem(HERO_COMPACT_KEY, v ? "1" : "0");
  } catch {
    // Ignore storage denial inside sandboxed iframes.
  }
}

const app = new App({ name: "Coord Broker", version: "0.1.0" }, {});

let currentLocale: Locale = detectLocale();
let snapshot: BoardSnapshot | null = null;
let lastError = "";
let includeDone = false;
let autoRefresh = true;
let motionPaused = false;
let heroCompact = readCompactPref();
let showAllSessions = false;
let showResolvedDecisions = false;
let noteComposerSession = "";
let decisionNoteOpen = "";
let telemetryUserToggled: boolean | null = null;
let activeTab: NarrowTab = "sessions";
let quipOverride = "";
let quipTimer: number | undefined;
let refreshTimer: number | undefined;
let tickTimer: number | undefined;
let isBusy = false;
let canMessage = false;
let toastTimer: number | undefined;

const expandedDetails = new Set<string>();
const collapsedByUser = new Set<string>();
const decisionNotes = new Map<string, string>();
const resolvingDecisions = new Set<string>();
const openTimelines = new Set<string>();
const diffTimelines = new Map<string, TimelineState>();

function t(): Messages {
  return getMessages(currentLocale);
}

function el<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  className?: string,
  text?: string,
): HTMLElementTagNameMap[K] {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

function svgEl(tag: string, attrs: Record<string, string>, parent?: Element): SVGElement {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [k, v] of Object.entries(attrs)) {
    node.setAttribute(k, v);
  }
  if (parent) parent.appendChild(node);
  return node;
}

function makeSparkle(): SVGElement {
  const svg = svgEl("svg", { viewBox: "0 0 24 24", fill: "none", "aria-hidden": "true" });
  svgEl("path", { d: "M12 2l2.3 6.7L21 11l-6.7 2.3L12 20l-2.3-6.7L3 11l6.7-2.3L12 2Z", fill: "currentColor" }, svg);
  return svg;
}

function pad2(n: number): string {
  return String(n).padStart(2, "0");
}
function shortID(id: string): string {
  return id.length > 8 ? id.slice(0, 8) : id;
}

function formatClock(iso?: string): string {
  if (!iso) return "-";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleTimeString(t().htmlLang, { hour12: false, hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function formatCountdown(iso?: string): string {
  if (!iso) return "";
  const ms = new Date(iso).getTime() - Date.now();
  if (Number.isNaN(ms)) return "";
  if (ms <= 0) return t().expired;
  const sec = Math.ceil(ms / 1000);
  if (sec < 60) return t().secLeft(sec);
  return t().minSecLeft(Math.floor(sec / 60), pad2(sec % 60));
}

function formatRelative(iso?: string): string {
  if (!iso) return "-";
  const sec = Math.max(0, Math.floor((Date.now() - new Date(iso).getTime()) / 1000));
  if (sec < 5) return t().justNow;
  if (sec < 60) return t().secAgo(sec);
  if (sec < 3600) return t().minAgo(Math.floor(sec / 60));
  return t().hrAgo(Math.floor(sec / 3600));
}

function makeSectionHead(kicker: string, title: string, count: number): HTMLElement {
  const head = el("div", "section-head");
  const tg = el("div", "section-title-group");
  tg.appendChild(el("span", "section-kicker", kicker));
  tg.appendChild(el("span", "section-sep", "/"));
  tg.appendChild(el("h2", undefined, title));
  head.appendChild(tg);
  head.appendChild(el("span", "section-count", `(${pad2(count)})`));
  return head;
}

function sortSessionsForDisplay(sessions: ReconciledSession[]): ReconciledSession[] {
  return [...sessions].sort((a, b) => {
    const mA = (a.conflicts ?? []).some((c) => c.severity === "merge_conflict") ? 1 : 0;
    const mB = (b.conflicts ?? []).some((c) => c.severity === "merge_conflict") ? 1 : 0;
    if (mA !== mB) return mB - mA;
    const confDiff = (b.conflicts?.length ?? 0) - (a.conflicts?.length ?? 0);
    if (confDiff !== 0) return confDiff;
    const stA = a.stalled ? 1 : 0;
    const stB = b.stalled ? 1 : 0;
    if (stA !== stB) return stB - stA;
    const priA = STATUS_PRIORITY[a.session.status] ?? 9;
    const priB = STATUS_PRIORITY[b.session.status] ?? 9;
    if (priA !== priB) return priA - priB;
    const tA = new Date(a.session.heartbeat_at).getTime() || 0;
    const tB = new Date(b.session.heartbeat_at).getTime() || 0;
    return tB - tA;
  });
}

function computeMood(snap: BoardSnapshot): { mood: MascotMood; line: string } {
  const msg = t();
  const ks = snap.kill_switch;
  const pendingCount = (snap.decisions ?? []).filter((d) => d.status === "pending").length;
  const mergeCnt = snap.summary.merge_conflicts ?? 0;
  if (quipOverride) {
    const baseMood: MascotMood =
      ks?.safe_halt || (ks?.level ?? 0) >= 3 || snap.summary.conflict_pairs > 0 ? "alert" :
      pendingCount > 0 || (ks?.level ?? 0) >= 1 || snap.summary.open_threads > 0 ? "sync" :
      snap.summary.active_sessions > 0 ? "celebrate" : "idle";
    return { mood: baseMood, line: quipOverride };
  }
  if (ks?.safe_halt) return { mood: "alert", line: msg.briefSafeHalt };
  if ((ks?.level ?? 0) >= 1) return { mood: (ks?.level ?? 0) >= 3 ? "alert" : "sync", line: msg.briefKillSwitch(killSwitchLabel(ks?.level ?? 0, false, msg)) };
  if (pendingCount > 0) {
    const hasL3 = (snap.decisions ?? []).some((d) => d.status === "pending" && d.tier === "L3");
    return { mood: hasL3 ? "alert" : "sync", line: msg.briefDecisions(pendingCount) };
  }
  if (mergeCnt > 0) return { mood: "alert", line: msg.briefAlertMerge(mergeCnt) };
  if (snap.summary.conflict_pairs > 0) return { mood: "alert", line: msg.briefAlertOverlap(snap.summary.conflict_pairs) };
  if (snap.summary.open_threads > 0) return { mood: "sync", line: msg.briefSync(snap.summary.open_threads) };
  if (snap.summary.active_sessions === 0) return { mood: "idle", line: msg.briefEmpty };
  if ((snap.summary.stalled_sessions ?? 0) > 0) return { mood: "idle", line: msg.briefStalled(snap.summary.stalled_sessions ?? 0) };
  if (snap.summary.behind_sessions > 0) return { mood: "idle", line: msg.briefBehind(snap.summary.behind_sessions) };
  return { mood: "celebrate", line: msg.briefClean(snap.summary.active_sessions) };
}

function killSwitchLabel(level: number, safeHalt: boolean, msg: Messages): string {
  if (safeHalt) return msg.ksSafeHalt;
  if (level >= 3) return msg.ksL3;
  if (level === 2) return msg.ksL2;
  if (level === 1) return msg.ksL1;
  return msg.ksNominal;
}

function killSwitchClass(level: number, safeHalt: boolean): string {
  if (safeHalt) return "safe-halt";
  if (level >= 3) return "l3";
  if (level === 2) return "l2";
  if (level === 1) return "l1";
  return "nominal";
}

function fmtCompact(n: number): string {
  if (!Number.isFinite(n)) return "0";
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1).replace(/\.0$/, "")}M`;
  if (n >= 1_000) return `${(n / 1_000).toFixed(1).replace(/\.0$/, "")}k`;
  return String(Math.round(n));
}

function shortHash(h?: string): string {
  if (!h) return "";
  return h.length > 10 ? h.slice(0, 10) : h;
}

function isTrainAttention(it: ShipItem): boolean {
  if (it.ejection_count > 0) return true;
  const s = (it.state || "").toLowerCase();
  return /fail|eject|conflict|bisect|error|quarantin|abort|block/.test(s);
}

function isHealingAttention(hj: HealingJob): boolean {
  const s = (hj.state || "").toLowerCase();
  return /fail|error|escalat|abort|block|quarantin|dead_letter|timeout/.test(s);
}

function budgetTone(used: number, max: number): string {
  if (max <= 0) return "";
  const ratio = used / max;
  if (ratio >= 1) return "is-alert";
  if (ratio >= 0.8) return "is-warn";
  return "";
}

function selectPrimaryBudget(budgets?: AutonomyBudget[]): AutonomyBudget | null {
  if (!budgets || budgets.length === 0) return null;
  const globalB = budgets.find((b) => b.scope.toLowerCase() === "global");
  return globalB ?? budgets[0];
}

function formatBudgetTooltip(budgets: AutonomyBudget[]): string {
  return budgets
    .map((b) => `${b.scope}: PR ${b.auto_prs_hour}/${b.max_auto_prs_hour}, Tokens ${fmtCompact(b.tokens_used_day)}/${fmtCompact(b.max_tokens_day)}, Healers ${b.active_healers}/${b.max_active_healers}`)
    .join("\n");
}

function extractToolError(res: { content?: Array<{ type: string; text?: string }> }): string {
  const txt = res.content?.find((c) => c.type === "text");
  return txt && "text" in txt && txt.text ? txt.text : t().genericError;
}

async function copyHash(hash: string): Promise<void> {
  try {
    await navigator.clipboard.writeText(hash);
    showToast(t().copiedHashToast(shortHash(hash)));
  } catch {
    showToast(hash);
  }
}

async function setKillSwitch(level: 0 | 1 | 2 | 3, reason: string): Promise<void> {
  if (isBusy) return;
  isBusy = true;
  renderStatusOnly();
  try {
    const res = await app.callServerTool({
      name: "coord_app_set_kill_switch",
      arguments: { level, reason, include_done: includeDone },
    });
    if (res.isError) {
      lastError = extractToolError(res);
      showToast(lastError);
    } else {
      const next = extractSnapshot(res);
      if (next && Array.isArray(next.sessions)) {
        snapshot = next;
      } else if (snapshot && res.structuredContent && typeof res.structuredContent === "object") {
        const sc = res.structuredContent as Partial<KillSwitchState> & { kill_switch?: KillSwitchState };
        if (sc.kill_switch) snapshot.kill_switch = sc.kill_switch;
        else if (typeof sc.level === "number") snapshot.kill_switch = sc as KillSwitchState;
      }
      lastError = "";
      showToast(t().ksUpdatedToast(killSwitchLabel(level, false, t())));
    }
  } catch (err) {
    lastError = err instanceof Error ? err.message : String(err);
    showToast(lastError);
  } finally {
    isBusy = false;
    render();
  }
}

async function refreshBudgets(): Promise<void> {
  try {
    const res = await app.callServerTool({
      name: "coord_app_budget_status",
      arguments: {},
    });
    if (res.isError) {
      lastError = extractToolError(res);
      showToast(lastError);
      render();
      return;
    }
    const sc = res.structuredContent;
    if (snapshot && sc) {
      if (Array.isArray(sc)) {
        snapshot.budgets = sc as AutonomyBudget[];
      } else if (typeof sc === "object") {
        const obj = sc as { budgets?: AutonomyBudget[]; sessions?: unknown[] };
        if (Array.isArray(obj.sessions)) {
          snapshot = sc as BoardSnapshot;
        } else if (Array.isArray(obj.budgets)) {
          snapshot.budgets = obj.budgets;
        }
      }
    }
    lastError = "";
    showToast(t().budgetUpdatedToast);
    render();
  } catch (err) {
    lastError = err instanceof Error ? err.message : String(err);
    showToast(lastError);
    render();
  }
}

async function resolveDecision(d: DecisionCard, verdict: "approved" | "rejected" | "downgraded"): Promise<void> {
  if (resolvingDecisions.has(d.decision_id)) return;
  resolvingDecisions.add(d.decision_id);
  render();
  const note = (decisionNotes.get(d.decision_id) ?? "").trim();
  const args: Record<string, unknown> = {
    decision_id: d.decision_id,
    verdict,
    include_done: includeDone,
  };
  if (d.diff_tree_hash) args.expected_diff_tree_hash = d.diff_tree_hash;
  if (note) args.note = note;
  try {
    const res = await app.callServerTool({
      name: "coord_app_resolve_decision",
      arguments: args,
    });
    if (res.isError) {
      lastError = extractToolError(res);
      showToast(lastError);
    } else {
      const next = extractSnapshot(res);
      if (next && Array.isArray(next.sessions)) {
        snapshot = next;
      } else if (snapshot?.decisions) {
        d.status = verdict;
        if (note) d.note = note;
      }
      decisionNotes.delete(d.decision_id);
      if (decisionNoteOpen === d.decision_id) decisionNoteOpen = "";
      lastError = "";
      showToast(t().decResolvedToast(t().decStatusLabels[verdict] ?? verdict));
    }
  } catch (err) {
    lastError = err instanceof Error ? err.message : String(err);
    showToast(lastError);
  } finally {
    resolvingDecisions.delete(d.decision_id);
    render();
  }
}

function extractTimelineFrames(payload: unknown): unknown[] {
  if (Array.isArray(payload)) return payload;
  if (payload && typeof payload === "object") {
    const obj = payload as Record<string, unknown>;
    for (const key of ["frames", "timeline", "checkpoints", "events", "entries", "steps"]) {
      if (Array.isArray(obj[key])) return obj[key] as unknown[];
    }
  }
  return [];
}

async function toggleDiffTimeline(jobId: string): Promise<void> {
  if (openTimelines.has(jobId)) {
    openTimelines.delete(jobId);
    render();
    return;
  }
  openTimelines.add(jobId);
  diffTimelines.set(jobId, { loading: true, error: "", frames: [], raw: null, index: 0 });
  render();
  try {
    const res = await app.callServerTool({
      name: "coord_app_diff_timeline",
      arguments: { job_id: jobId },
    });
    if (res.isError) {
      diffTimelines.set(jobId, { loading: false, error: extractToolError(res), frames: [], raw: null, index: 0 });
    } else {
      let payload: unknown = res.structuredContent;
      if (payload === undefined) {
        const txt = res.content?.find((c) => c.type === "text");
        if (txt && "text" in txt && txt.text) {
          try {
            payload = JSON.parse(txt.text);
          } catch {
            payload = txt.text;
          }
        }
      }
      const frames = extractTimelineFrames(payload);
      diffTimelines.set(jobId, {
        loading: false,
        error: "",
        frames,
        raw: payload,
        index: frames.length > 0 ? frames.length - 1 : 0,
      });
    }
  } catch (err) {
    diffTimelines.set(jobId, {
      loading: false,
      error: err instanceof Error ? err.message : String(err),
      frames: [],
      raw: null,
      index: 0,
    });
  }
  render();
}

function renderEvidence(evidence: unknown, msg: Messages): HTMLElement {
  const wrap = el("div", "decision-evidence");
  if (evidence === null || evidence === undefined || evidence === "") {
    wrap.appendChild(el("span", "summary-note", msg.decNoEvidence));
    return wrap;
  }
  if (typeof evidence === "string") {
    wrap.appendChild(el("p", "summary-note", evidence));
    return wrap;
  }
  if (typeof evidence === "object" && !Array.isArray(evidence)) {
    const entries = Object.entries(evidence as Record<string, unknown>);
    if (entries.length === 0) {
      wrap.appendChild(el("span", "summary-note", msg.decNoEvidence));
      return wrap;
    }
    const list = el("div", "evidence-kv-list");
    for (const [k, v] of entries.slice(0, 6)) {
      const row = el("div", "evidence-kv");
      row.appendChild(el("span", "evidence-key", k));
      let valStr = "";
      if (typeof v === "string") valStr = v;
      else if (typeof v === "number" || typeof v === "boolean") valStr = String(v);
      else {
        try {
          valStr = JSON.stringify(v);
        } catch {
          valStr = String(v);
        }
      }
      row.appendChild(el("span", "evidence-val", valStr.length > 180 ? `${valStr.slice(0, 180)}…` : valStr));
      list.appendChild(row);
    }
    wrap.appendChild(list);
    if (entries.length > 6 || JSON.stringify(evidence).length > 260) {
      const det = el("details", "disclosure");
      det.appendChild(el("summary", undefined, msg.decEvidenceRaw));
      const pre = el("pre", "round-payload");
      try {
        pre.textContent = JSON.stringify(evidence, null, 2);
      } catch {
        pre.textContent = String(evidence);
      }
      det.appendChild(pre);
      wrap.appendChild(det);
    }
    return wrap;
  }
  const pre = el("pre", "round-payload");
  try {
    pre.textContent = JSON.stringify(evidence, null, 2);
  } catch {
    pre.textContent = String(evidence);
  }
  wrap.appendChild(pre);
  return wrap;
}

function renderTimelinePanel(jobId: string, msg: Messages): HTMLElement {
  const state = diffTimelines.get(jobId);
  const panel = el("div", "timeline-panel");
  if (!state || state.loading) {
    panel.appendChild(el("span", "summary-note", msg.decTimelineLoading));
    return panel;
  }
  if (state.error) {
    panel.appendChild(el("span", "error-banner", msg.decTimelineError(state.error)));
    return panel;
  }
  if (state.frames.length === 0) {
    if (state.raw !== null && state.raw !== undefined) {
      const pre = el("pre", "round-payload");
      try {
        pre.textContent = typeof state.raw === "string" ? state.raw : JSON.stringify(state.raw, null, 2);
      } catch {
        pre.textContent = String(state.raw);
      }
      panel.appendChild(pre);
    } else {
      panel.appendChild(el("span", "summary-note", msg.decTimelineEmpty));
    }
    return panel;
  }

  const total = state.frames.length;
  const clampedIdx = Math.max(0, Math.min(state.index, total - 1));
  state.index = clampedIdx;

  const controls = el("div", "timeline-controls");
  const prevBtn = el("button", "btn-link", msg.decTimelinePrev);
  prevBtn.type = "button";
  prevBtn.disabled = clampedIdx <= 0;
  prevBtn.addEventListener("click", () => {
    state.index = Math.max(0, state.index - 1);
    render();
  });
  controls.appendChild(prevBtn);

  const range = document.createElement("input");
  range.type = "range";
  range.className = "timeline-range";
  range.min = "0";
  range.max = String(total - 1);
  range.value = String(clampedIdx);
  range.setAttribute("aria-label", msg.decTimelineBtn);
  range.addEventListener("input", () => {
    state.index = Number(range.value) || 0;
    const counter = panel.querySelector(".timeline-counter");
    if (counter) counter.textContent = msg.decTimelineFrame(state.index + 1, total);
    const frameSlot = panel.querySelector(".timeline-frame-slot");
    if (frameSlot) frameSlot.replaceChildren(buildTimelineFrameCard(state.frames[state.index]));
    prevBtn.disabled = state.index <= 0;
    nextBtn.disabled = state.index >= total - 1;
  });
  controls.appendChild(range);

  const nextBtn = el("button", "btn-link", msg.decTimelineNext);
  nextBtn.type = "button";
  nextBtn.disabled = clampedIdx >= total - 1;
  nextBtn.addEventListener("click", () => {
    state.index = Math.min(total - 1, state.index + 1);
    render();
  });
  controls.appendChild(nextBtn);

  controls.appendChild(el("span", "timeline-counter", msg.decTimelineFrame(clampedIdx + 1, total)));
  panel.appendChild(controls);

  const frameSlot = el("div", "timeline-frame-slot");
  frameSlot.appendChild(buildTimelineFrameCard(state.frames[clampedIdx]));
  panel.appendChild(frameSlot);
  return panel;
}

function buildTimelineFrameCard(frame: unknown): HTMLElement {
  const card = el("div", "timeline-frame-card");
  if (!frame || typeof frame !== "object") {
    card.appendChild(el("pre", "round-payload", String(frame ?? "")));
    return card;
  }
  const f = frame as Record<string, unknown>;
  const head = el("div", "card-row");
  const tg = el("div", "card-title-group");
  const label = String(f.kind ?? f.state ?? f.health_state ?? f.event ?? f.label ?? f.step ?? "frame");
  tg.appendChild(el("span", "badge sky", label));
  const sha = typeof f.git_head_sha === "string" ? f.git_head_sha
    : typeof f.shadow_tree_sha === "string" ? f.shadow_tree_sha
    : typeof f.head_sha === "string" ? f.head_sha
    : typeof f.tree_oid === "string" ? f.tree_oid
    : "";
  if (sha) tg.appendChild(el("span", "sid-badge", shortHash(sha)));
  head.appendChild(tg);
  const ts = typeof f.created_at === "string" ? f.created_at : typeof f.timestamp === "string" ? f.timestamp : "";
  if (ts) head.appendChild(el("span", "brand-sub", formatClock(ts)));
  card.appendChild(head);

  const summary = typeof f.summary === "string" ? f.summary
    : typeof f.detail === "string" ? f.detail
    : typeof f.trigger_tool === "string" ? f.trigger_tool
    : "";
  if (summary) card.appendChild(el("p", "summary-note", summary));

  const body = typeof f.diff === "string" ? f.diff : typeof f.patch === "string" ? f.patch : "";
  const pre = el("pre", "round-payload");
  if (body) {
    pre.textContent = body;
  } else {
    try {
      pre.textContent = JSON.stringify(f, null, 2);
    } catch {
      pre.textContent = String(f);
    }
  }
  card.appendChild(pre);
  return card;
}

function showToast(msg: string): void {
  let node = document.getElementById("coord-toast");
  if (!node) {
    node = el("div", "toast");
    node.id = "coord-toast";
    node.setAttribute("role", "status");
    node.setAttribute("aria-live", "polite");
    document.body.appendChild(node);
  }
  node.textContent = msg;
  node.classList.add("show");
  if (toastTimer) window.clearTimeout(toastTimer);
  toastTimer = window.setTimeout(() => node?.classList.remove("show"), 2200);
}

function spawnSparkles(container: HTMLElement): void {
  if (motionPaused) return;
  const colors = ["#38bdf8", "#14b8a6", "#fb7185", "#a78bfa", "#fbbf24"];
  for (let i = 0; i < 6; i++) {
    const angle = (Math.PI * 2 * i) / 6 + (Math.random() - 0.5) * 0.35;
    const dist = 34 + Math.random() * 22;
    const dx = `${Math.round(Math.cos(angle) * dist)}px`;
    const dy = `${Math.round(Math.sin(angle) * dist - 10)}px`;
    const rot = `${Math.round((Math.random() - 0.5) * 120)}deg`;
    const icon = makeSparkle();
    icon.classList.add("burst-particle");
    icon.setAttribute("style", `color:${colors[i % colors.length]};--dx:${dx};--dy:${dy};--rot:${rot};`);
    container.appendChild(icon);
    window.setTimeout(() => icon.remove(), 760);
  }
}

interface DedupedConflict {
  a: ReconciledSession;
  bId: string;
  bBranch: string;
  paths: string[];
  resources: string[];
  severity: "merge_conflict" | "clean_merge" | "overlap_only";
  mergeFiles: string[];
}

function dedupeConflicts(sessions: ReconciledSession[]): DedupedConflict[] {
  const byId = new Map<string, ReconciledSession>();
  for (const rs of sessions) byId.set(rs.session.session_id, rs);
  const seen = new Set<string>();
  const out: DedupedConflict[] = [];
  for (const rs of sessions) {
    for (const c of rs.conflicts ?? []) {
      const aId = rs.session.session_id;
      const bId = c.other_session_id;
      const key = aId < bId ? `${aId}|${bId}` : `${bId}|${aId}`;
      if (seen.has(key)) continue;
      seen.add(key);
      out.push({
        a: rs,
        bId,
        bBranch: byId.get(bId)?.session.branch || "",
        paths: c.overlap_paths ?? [],
        resources: c.overlap_resources ?? [],
        severity: c.severity ?? "overlap_only",
        mergeFiles: c.merge_conflict_files ?? [],
      });
    }
  }
  const rank: Record<string, number> = { merge_conflict: 0, clean_merge: 1, overlap_only: 2 };
  out.sort((x, y) => (rank[x.severity] ?? 9) - (rank[y.severity] ?? 9));
  return out;
}

async function copyConversationLink(sessionId: string): Promise<void> {
  const link = `conversation://${sessionId}`;
  try {
    await navigator.clipboard.writeText(link);
    showToast(t().copiedLinkToast);
  } catch {
    showToast(link);
  }
}

async function openWorktreeInEditor(repoRoot: string, wtPath: string): Promise<void> {
  try {
    const res = await app.callServerTool({
      name: "coord_app_open_editor",
      arguments: { repo_root: repoRoot, worktree_path: wtPath, rel_path: "" },
    });
    if (!res.isError && res.structuredContent && typeof res.structuredContent === "object") {
      const payload = res.structuredContent as { editor?: string; target?: string };
      showToast(t().openEditorOk(payload.editor ?? "editor", payload.target ?? wtPath));
      return;
    }
    const txt = res.content?.find((c) => c.type === "text");
    showToast(txt && "text" in txt ? txt.text : t().openEditorFail);
  } catch (err) {
    showToast(err instanceof Error ? err.message : t().openEditorFail);
  }
}

async function openFileOrCopy(repoRoot: string, wtPath: string, relPath: string): Promise<void> {
  try {
    const res = await app.callServerTool({
      name: "coord_app_open_editor",
      arguments: { repo_root: repoRoot, worktree_path: wtPath, rel_path: relPath },
    });
    if (!res.isError && res.structuredContent && typeof res.structuredContent === "object") {
      const payload = res.structuredContent as { editor?: string };
      showToast(t().openEditorOk(payload.editor ?? "editor", relPath));
      return;
    }
  } catch {
    // Fall through to Antigravity aux-pane fileView or clipboard copy.
  }

  const base = (wtPath || repoRoot).replace(/\/+$/, "");
  const full = base ? `${base}/${relPath}` : relPath;
  if (full.startsWith("/")) {
    try {
      const res = await app.request(
        {
          method: "com.google.antigravity/toggle-aux-pane",
          params: { tabType: "fileView", uri: `file://${encodeURI(full)}` },
        },
        { parse: (v: unknown) => v as { isError?: boolean } },
      );
      if (!res?.isError) {
        showToast(t().openedFileToast(relPath));
        return;
      }
    } catch {
      // Fall through to copy.
    }
  }
  try {
    await navigator.clipboard.writeText(relPath);
    showToast(t().copiedPathToast(relPath));
  } catch {
    showToast(relPath);
  }
}

async function askCoordMessage(text: string): Promise<void> {
  if (!canMessage) {
    showToast(t().cannotMsgToast);
    return;
  }
  try {
    await app.sendMessage({ role: "user", content: [{ type: "text", text }] });
    showToast(t().sentMsgToast);
  } catch (err) {
    lastError = err instanceof Error ? err.message : String(err);
    render();
  }
}

function extractSnapshot(result: { structuredContent?: unknown } | undefined): BoardSnapshot | null {
  if (!result || !result.structuredContent || typeof result.structuredContent !== "object") {
    return null;
  }
  return result.structuredContent as BoardSnapshot;
}

async function callSnapshotTool(toolName: string, args: Record<string, unknown>): Promise<void> {
  if (isBusy) return;
  isBusy = true;
  renderStatusOnly();
  try {
    const res = await app.callServerTool({ name: toolName, arguments: args });
    if (res.isError) {
      const txt = res.content?.find((c) => c.type === "text");
      lastError = txt && "text" in txt ? txt.text : t().genericError;
    } else {
      const next = extractSnapshot(res);
      if (next) {
        snapshot = next;
        lastError = "";
      }
    }
  } catch (err) {
    lastError = err instanceof Error ? err.message : String(err);
  } finally {
    isBusy = false;
    render();
  }
}

function renderStatusOnly(): void {
  const btn = document.getElementById("refresh-btn") as HTMLButtonElement | null;
  if (btn) btn.disabled = isBusy;
}

function makeDisclosure(key: string, summaryText: string, defaultOpen = false): HTMLDetailsElement {
  const det = el("details", "disclosure");
  if (expandedDetails.has(key) || (defaultOpen && !collapsedByUser.has(key))) det.open = true;
  det.addEventListener("toggle", () => {
    if (det.open) {
      expandedDetails.add(key);
      collapsedByUser.delete(key);
    } else {
      expandedDetails.delete(key);
      if (defaultOpen) collapsedByUser.add(key);
    }
  });
  det.appendChild(el("summary", undefined, summaryText));
  return det;
}

function render(): void {
  const msg = t();
  document.documentElement.lang = msg.htmlLang;
  document.title = msg.pageTitle;

  const root = document.getElementById("app");
  if (!root) return;
  root.setAttribute("data-motion", motionPaused ? "paused" : "running");
  root.setAttribute("data-polling", autoRefresh ? "on" : "off");

  if (!snapshot) {
    root.setAttribute("data-mood", "idle");
    root.replaceChildren();
    const box = el("div", "loading-stage");
    box.appendChild(el("div", "loading-dot"));
    box.appendChild(el("p", undefined, lastError || msg.loading));
    if (lastError) {
      const retry = el("button", "btn-primary", msg.retry);
      retry.type = "button";
      retry.addEventListener("click", () => void callSnapshotTool("coord_app_snapshot", { include_done: includeDone }));
      box.appendChild(retry);
    }
    root.appendChild(box);
    return;
  }

  const snap = snapshot;
  const { mood, line } = computeMood(snap);
  root.setAttribute("data-mood", mood);

  const conflicts = dedupeConflicts(snap.sessions);
  const mergeConflicts = conflicts.filter((c) => c.severity === "merge_conflict");
  const allDecisions = snap.decisions ?? [];
  const pendingDecisions = allDecisions.filter((d) => d.status === "pending");
  const resolvedDecisions = allDecisions.filter((d) => d.status !== "pending");
  const trainItems = snap.train_items ?? [];
  const invariants = snap.invariants ?? [];
  const healingJobs = snap.healing_jobs ?? [];
  const failedTrainCount = trainItems.filter(isTrainAttention).length;
  const failedHealingCount = healingJobs.filter(isHealingAttention).length;
  const stalledCount = snap.summary.stalled_sessions ?? snap.sessions.filter((rs) => rs.stalled && rs.session.status !== "done").length;
  const autoExpandTelemetry = conflicts.length > 0 || stalledCount > 0 || failedTrainCount > 0 || failedHealingCount > 0;
  const telemetryOpen = telemetryUserToggled !== null ? telemetryUserToggled : autoExpandTelemetry;

  const notesBySession = new Map<string, OverseerNote[]>();
  for (const n of snap.notes ?? []) {
    const arr = notesBySession.get(n.session_id) ?? [];
    arr.push(n);
    notesBySession.set(n.session_id, arr);
  }

  const inner = el("div", "board-inner");

  if (conflicts.length > 0) {
    const first = conflicts[0];
    const hasMerge = mergeConflicts.length > 0;
    const ribbon = el("div", hasMerge ? "alert-ribbon is-merge-conflict" : "alert-ribbon");
    ribbon.setAttribute("role", "alert");
    const rText = el("span", "alert-ribbon-text");
    rText.appendChild(el("span", "alert-ribbon-dot"));
    const label = hasMerge
      ? msg.ribbonMerge(mergeConflicts.length, shortID(first.a.session.session_id), shortID(first.bId))
      : msg.ribbonOverlap(conflicts.length, shortID(first.a.session.session_id), shortID(first.bId));
    rText.appendChild(document.createTextNode(label));
    ribbon.appendChild(rText);
    const jumpBtn = el("button", "alert-ribbon-btn", msg.jumpToConflicts);
    jumpBtn.type = "button";
    jumpBtn.addEventListener("click", () => {
      telemetryUserToggled = true;
      activeTab = "conflicts";
      render();
      document.getElementById("section-conflicts")?.scrollIntoView({ behavior: motionPaused ? "auto" : "smooth", block: "start" });
    });
    ribbon.appendChild(jumpBtn);
    inner.appendChild(ribbon);
  }

  const topbar = el("header", "topbar");
  const brand = el("div", "brand");
  const beaconCls = conflicts.length > 0 ? "is-conflict" : autoRefresh ? "is-live" : "is-off";
  brand.appendChild(el("span", `live-beacon ${beaconCls}`));
  brand.appendChild(el("h1", undefined, msg.brandTitle));
  brand.appendChild(el("span", "brand-sub", `${autoRefresh ? msg.live : msg.paused} · ${formatClock(snap.generated_at)}`));
  topbar.appendChild(brand);

  const controls = el("div", "controls");

  const langSel = document.createElement("select");
  langSel.className = "lang-select";
  langSel.setAttribute("aria-label", "Language");
  for (const opt of LOCALE_OPTIONS) {
    const o = document.createElement("option");
    o.value = opt.code;
    o.textContent = opt.label;
    o.selected = opt.code === currentLocale;
    langSel.appendChild(o);
  }
  langSel.addEventListener("change", () => {
    const next = normalizeLocale(langSel.value);
    if (!next) return;
    currentLocale = next;
    quipOverride = "";
    saveLocale(next);
    render();
  });
  controls.appendChild(langSel);

  const doneLabel = el("label", "toggle-ghost");
  const doneChk = document.createElement("input");
  doneChk.type = "checkbox";
  doneChk.checked = includeDone;
  doneChk.addEventListener("change", () => {
    includeDone = doneChk.checked;
    void callSnapshotTool("coord_app_snapshot", { include_done: includeDone });
  });
  doneLabel.appendChild(doneChk);
  doneLabel.appendChild(document.createTextNode(msg.includeDone));
  controls.appendChild(doneLabel);

  const autoBtn = el("button", `btn-ghost${autoRefresh ? " is-active" : ""}`, autoRefresh ? msg.autoOn : msg.autoOff);
  autoBtn.type = "button";
  autoBtn.addEventListener("click", () => {
    autoRefresh = !autoRefresh;
    schedulePolling();
    render();
  });
  controls.appendChild(autoBtn);

  const motionBtn = el("button", "btn-ghost", motionPaused ? msg.motionPlay : msg.motionPause);
  motionBtn.type = "button";
  motionBtn.addEventListener("click", () => {
    motionPaused = !motionPaused;
    render();
  });
  controls.appendChild(motionBtn);

  const pruneBtn = el("button", "btn-ghost", msg.prune);
  pruneBtn.type = "button";
  pruneBtn.title = msg.pruneTitle;
  pruneBtn.addEventListener("click", () => {
    void callSnapshotTool("coord_app_prune_stale", { stale_minutes: 20, include_done: includeDone });
  });
  controls.appendChild(pruneBtn);

  const refreshBtn = el("button", "btn-primary", msg.refresh);
  refreshBtn.id = "refresh-btn";
  refreshBtn.type = "button";
  refreshBtn.disabled = isBusy;
  refreshBtn.addEventListener("click", () => void callSnapshotTool("coord_app_snapshot", { include_done: includeDone }));
  controls.appendChild(refreshBtn);

  topbar.appendChild(controls);
  const pollBar = el("span", "poll-progress");
  pollBar.setAttribute("aria-hidden", "true");
  topbar.appendChild(pollBar);
  inner.appendChild(topbar);

  if (lastError) inner.appendChild(el("div", "error-banner", lastError));

  // Top Global Kill Switch Bar
  const ks = snap.kill_switch;
  const ksLevel = ks?.level ?? 0;
  const ksSafeHalt = Boolean(ks?.safe_halt);
  const ksCls = killSwitchClass(ksLevel, ksSafeHalt);
  const ksBar = el("section", `ks-bar is-${ksCls}`);
  ksBar.setAttribute("aria-label", msg.ksAria);

  const ksLeft = el("div", "ks-left");
  const ksBadge = el("span", `ks-state-badge ${ksCls}`);
  ksBadge.appendChild(el("span", "ks-dot"));
  ksBadge.appendChild(document.createTextNode(killSwitchLabel(ksLevel, ksSafeHalt, msg)));
  ksLeft.appendChild(ksBadge);
  ksLeft.appendChild(el("span", "ks-epoch", msg.ksEpoch(ks?.kill_epoch ?? 0)));
  if ((ksLevel > 0 || ksSafeHalt) && ks?.reason) {
    const r = el("span", "ks-reason", ks.reason);
    r.title = ks.reason;
    ksLeft.appendChild(r);
  }
  ksBar.appendChild(ksLeft);

  const budgetsWrap = el("div", "ks-budgets");
  const budgets = snap.budgets ?? [];
  const primaryBudget = selectPrimaryBudget(budgets);
  if (primaryBudget) {
    const tip = `${formatBudgetTooltip(budgets)}\n${msg.budgetRefresh}`;
    const mkPill = (text: string, tone: string) => {
      const p = el("button", tone ? `ks-pill ${tone}` : "ks-pill", text);
      p.type = "button";
      p.title = tip;
      p.addEventListener("click", () => void refreshBudgets());
      return p;
    };
    budgetsWrap.appendChild(mkPill(`${msg.budgetPr} ${primaryBudget.auto_prs_hour}/${primaryBudget.max_auto_prs_hour}`, budgetTone(primaryBudget.auto_prs_hour, primaryBudget.max_auto_prs_hour)));
    budgetsWrap.appendChild(mkPill(`${msg.budgetTokens} ${fmtCompact(primaryBudget.tokens_used_day)}/${fmtCompact(primaryBudget.max_tokens_day)}`, budgetTone(primaryBudget.tokens_used_day, primaryBudget.max_tokens_day)));
    budgetsWrap.appendChild(mkPill(`${msg.budgetHealers} ${primaryBudget.active_healers}/${primaryBudget.max_active_healers}`, budgetTone(primaryBudget.active_healers, primaryBudget.max_active_healers)));
  } else {
    const emptyB = el("button", "ks-pill", msg.budgetEmpty);
    emptyB.type = "button";
    emptyB.title = msg.budgetRefresh;
    emptyB.addEventListener("click", () => void refreshBudgets());
    budgetsWrap.appendChild(emptyB);
  }
  ksBar.appendChild(budgetsWrap);

  const ksActs = el("div", "ks-actions");
  if (ksLevel > 0 && ksLevel < 3 && !ksSafeHalt) {
    const resumeBtn = el("button", "btn-mint", msg.ksBtnResume);
    resumeBtn.type = "button";
    resumeBtn.disabled = isBusy;
    resumeBtn.addEventListener("click", () => void setKillSwitch(0, msg.ksReasonResume));
    ksActs.appendChild(resumeBtn);
  }
  const freezeBtn = el("button", "btn-amber", msg.ksBtnFreeze);
  freezeBtn.type = "button";
  freezeBtn.disabled = isBusy || ksSafeHalt || ksLevel === 1;
  if (ksSafeHalt) freezeBtn.title = msg.ksSafeHaltHint;
  freezeBtn.addEventListener("click", () => void setKillSwitch(1, msg.ksReasonFreeze));
  ksActs.appendChild(freezeBtn);

  const stopBtn = el("button", "btn-danger", msg.ksBtnHardStop);
  stopBtn.type = "button";
  stopBtn.disabled = isBusy || ksLevel >= 3;
  if (ksSafeHalt) stopBtn.title = msg.ksSafeHaltHint;
  stopBtn.addEventListener("click", () => void setKillSwitch(3, msg.ksReasonHardStop));
  ksActs.appendChild(stopBtn);

  ksBar.appendChild(ksActs);
  inner.appendChild(ksBar);

  // Hero Coord-chan Stage
  const hero = el("section", heroCompact ? "hero-card hud-ticks is-compact" : "hero-card hud-ticks");
  hero.setAttribute("aria-label", msg.heroAria);

  const mascotWrap = el("div", "mascot-float");
  const mascotBtn = el("button", "mascot-btn");
  mascotBtn.type = "button";
  mascotBtn.title = msg.mascotTitle;
  mascotBtn.setAttribute("aria-label", msg.mascotAria(msg.moodLabels[mood]));
  const img = document.createElement("img");
  img.src = MASCOTS[mood];
  img.alt = msg.mascotAria(msg.moodLabels[mood]);
  mascotBtn.appendChild(img);
  mascotBtn.appendChild(el("span", "mood-badge", msg.moodLabels[mood]));
  const sparkleLayer = el("span", "sparkle-layer");
  mascotBtn.appendChild(sparkleLayer);
  mascotBtn.addEventListener("click", () => {
    const quips = t().quips;
    quipOverride = quips[Math.floor(Math.random() * quips.length)];
    mascotBtn.classList.remove("is-boing");
    void mascotBtn.offsetWidth;
    mascotBtn.classList.add("is-boing");
    spawnSparkles(sparkleLayer);
    const bubbleText = hero.querySelector(".speech-text");
    if (bubbleText) bubbleText.textContent = quipOverride;
    if (quipTimer) window.clearTimeout(quipTimer);
    quipTimer = window.setTimeout(() => {
      quipOverride = "";
      render();
    }, 5000);
  });
  mascotWrap.appendChild(mascotBtn);
  hero.appendChild(mascotWrap);

  const heroBody = el("div", "hero-body");
  const bubble = el("div", "speech-bubble");
  bubble.appendChild(el("span", "speech-name", "COORD"));
  bubble.appendChild(el("span", "speech-text", line));
  heroBody.appendChild(bubble);

  if (heroCompact) {
    const cm = el("div", "compact-metrics");
    const addMini = (label: string, val: number, cls: string) => cm.appendChild(el("span", cls || undefined, `${label} ${val}`));
    addMini("D", pendingDecisions.length, pendingDecisions.length > 0 ? "is-alert" : "");
    addMini("S", snap.summary.active_sessions, "");
    addMini("C", snap.summary.conflict_pairs, snap.summary.conflict_pairs > 0 ? "is-alert" : "");
    addMini("T", snap.summary.open_threads, snap.summary.open_threads > 0 ? "is-sync" : "");
    addMini("L", snap.summary.active_locks, snap.summary.active_locks > 0 ? "is-warn" : "");
    heroBody.appendChild(cm);
  } else {
    const metrics = el("div", "metric-frame");
    const addMetric = (num: number, lbl: string, cls: string) => {
      const cell = el("div", cls ? `metric-cell ${cls}` : "metric-cell");
      cell.appendChild(el("span", "metric-num", String(num)));
      cell.appendChild(el("span", "metric-lbl", lbl));
      metrics.appendChild(cell);
    };
    addMetric(pendingDecisions.length, msg.statDecisions, pendingDecisions.length > 0 ? "is-alert" : "");
    addMetric(snap.summary.active_sessions, msg.statSessions, "");
    addMetric(snap.summary.conflict_pairs, msg.statConflicts, snap.summary.conflict_pairs > 0 ? "is-alert" : "");
    addMetric(snap.summary.open_threads, msg.statThreads, snap.summary.open_threads > 0 ? "is-sync" : "");
    addMetric(snap.summary.active_locks, msg.statLocks, snap.summary.active_locks > 0 ? "is-warn" : "");
    heroBody.appendChild(metrics);
  }
  hero.appendChild(heroBody);

  const toggleBtn = el("button", "btn-link hero-toggle", heroCompact ? msg.expand : msg.compact);
  toggleBtn.type = "button";
  toggleBtn.addEventListener("click", () => {
    heroCompact = !heroCompact;
    saveCompactPref(heroCompact);
    render();
  });
  hero.appendChild(toggleBtn);
  inner.appendChild(hero);

  // Primary Decision Queue (above telemetry)
  const decSec = el("section", "decision-section");
  decSec.id = "section-decisions";
  const decHead = el("div", "section-head");
  const decTitleGrp = el("div", "section-title-group");
  decTitleGrp.appendChild(el("span", "section-kicker", "DECISIONS"));
  decTitleGrp.appendChild(el("span", "section-sep", "/"));
  decTitleGrp.appendChild(el("h2", undefined, msg.secDecisions));
  decHead.appendChild(decTitleGrp);
  const decHeadRight = el("div", "decision-head-right");
  if (resolvedDecisions.length > 0) {
    const filterBtn = el("button", "btn-link", showResolvedDecisions ? `${msg.decPendingOnly} (${pendingDecisions.length})` : `${msg.decShowAll} (${allDecisions.length})`);
    filterBtn.type = "button";
    filterBtn.addEventListener("click", () => {
      showResolvedDecisions = !showResolvedDecisions;
      render();
    });
    decHeadRight.appendChild(filterBtn);
  }
  decHeadRight.appendChild(el("span", "section-count", `(${pad2(pendingDecisions.length)})`));
  decHead.appendChild(decHeadRight);
  decSec.appendChild(decHead);

  const visibleDecisions = showResolvedDecisions ? allDecisions : pendingDecisions;
  if (visibleDecisions.length === 0) {
    const calm = el("div", "empty-state is-calm");
    calm.appendChild(el("span", "calm-dot"));
    calm.appendChild(document.createTextNode(msg.emptyDecisions));
    decSec.appendChild(calm);
  } else {
    const dList = el("div", "decision-list");
    for (const d of visibleDecisions) {
      const isPending = d.status === "pending";
      const isL3 = (d.tier || "").toUpperCase() === "L3";
      const cardCls = !isPending ? "card decision-card is-resolved" : isL3 ? "card decision-card is-l3" : "card decision-card";
      const card = el("article", cardCls);

      const top = el("div", "card-row");
      const tg = el("div", "card-title-group");
      const tierTone = isL3 ? "coral" : "amber";
      tg.appendChild(el("span", `badge ${tierTone}`, d.tier || "L2"));
      const kindLabel = msg.decKindLabels[d.kind] ?? d.kind;
      const kindTone = d.kind === "CONSTITUTION_AMENDMENT" || d.kind === "BUDGET_OR_LOOP_BREACH" ? "lav" : isL3 ? "coral" : "sky";
      tg.appendChild(el("span", `badge ${kindTone}`, kindLabel));
      if (!isPending) {
        const sTone = d.status === "approved" ? "mint" : d.status === "rejected" ? "coral" : "amber";
        tg.appendChild(el("span", `badge ${sTone}`, msg.decStatusLabels[d.status] ?? d.status));
      }
      top.appendChild(tg);
      top.appendChild(el("span", "brand-sub", formatRelative(d.created_at)));
      card.appendChild(top);

      card.appendChild(el("h3", "decision-title", d.title || d.decision_id));

      const meta = el("div", "meta-row");
      if (d.repo_uid) meta.appendChild(el("span", "meta-tag", d.repo_uid));
      if (d.session_id) {
        const sBtn = el("button", "hash-chip", `sess:${shortID(d.session_id)}`);
        sBtn.type = "button";
        sBtn.title = msg.copyLinkTitle(d.session_id);
        sBtn.addEventListener("click", () => void copyConversationLink(d.session_id!));
        meta.appendChild(sBtn);
      }
      if (d.job_id) meta.appendChild(el("span", "meta-tag", `job:${shortID(d.job_id)}`));
      if (d.head_sha) {
        const hBtn = el("button", "hash-chip", `head:${shortHash(d.head_sha)}`);
        hBtn.type = "button";
        hBtn.title = d.head_sha;
        hBtn.addEventListener("click", () => void copyHash(d.head_sha!));
        meta.appendChild(hBtn);
      }
      if (d.diff_tree_hash) {
        const tBtn = el("button", "hash-chip", `tree:${shortHash(d.diff_tree_hash)}`);
        tBtn.type = "button";
        tBtn.title = d.diff_tree_hash;
        tBtn.addEventListener("click", () => void copyHash(d.diff_tree_hash!));
        meta.appendChild(tBtn);
      }
      card.appendChild(meta);

      card.appendChild(renderEvidence(d.evidence, msg));

      if (d.job_id && openTimelines.has(d.job_id)) {
        card.appendChild(renderTimelinePanel(d.job_id, msg));
      }

      if (isPending && decisionNoteOpen === d.decision_id) {
        const noteRow = el("div", "decision-note-row");
        const inp = document.createElement("input");
        inp.type = "text";
        inp.id = `decision-note-${d.decision_id}`;
        inp.className = "note-input";
        inp.maxLength = 300;
        inp.placeholder = msg.decNotePlaceholder;
        inp.value = decisionNotes.get(d.decision_id) ?? "";
        inp.addEventListener("input", () => decisionNotes.set(d.decision_id, inp.value));
        noteRow.appendChild(inp);
        card.appendChild(noteRow);
      }

      const footer = el("div", "decision-footer");
      const leftTools = el("div", "decision-actions");
      if (d.job_id) {
        const tlBtn = el("button", "btn-ghost", openTimelines.has(d.job_id) ? msg.decTimelineHide : msg.decTimelineBtn);
        tlBtn.type = "button";
        tlBtn.addEventListener("click", () => void toggleDiffTimeline(d.job_id!));
        leftTools.appendChild(tlBtn);
      }
      if (isPending) {
        const noteBtn = el("button", "btn-link", decisionNoteOpen === d.decision_id ? msg.closeBtn : msg.decNoteToggle);
        noteBtn.type = "button";
        noteBtn.addEventListener("click", () => {
          decisionNoteOpen = decisionNoteOpen === d.decision_id ? "" : d.decision_id;
          render();
          if (decisionNoteOpen === d.decision_id) {
            const inp = document.getElementById(`decision-note-${d.decision_id}`) as HTMLInputElement | null;
            inp?.focus();
          }
        });
        leftTools.appendChild(noteBtn);
      } else if (d.note) {
        leftTools.appendChild(el("span", "summary-note", d.note));
      }
      footer.appendChild(leftTools);

      if (isPending) {
        const busy = resolvingDecisions.has(d.decision_id);
        const acts = el("div", "decision-actions");
        const approveBtn = el("button", "btn-mint", msg.decApprove);
        approveBtn.type = "button";
        approveBtn.disabled = busy;
        approveBtn.addEventListener("click", () => void resolveDecision(d, "approved"));
        acts.appendChild(approveBtn);

        const downBtn = el("button", "btn-amber", msg.decDowngrade);
        downBtn.type = "button";
        downBtn.disabled = busy;
        downBtn.addEventListener("click", () => void resolveDecision(d, "downgraded"));
        acts.appendChild(downBtn);

        const rejectBtn = el("button", "btn-danger", msg.decReject);
        rejectBtn.type = "button";
        rejectBtn.disabled = busy;
        rejectBtn.addEventListener("click", () => void resolveDecision(d, "rejected"));
        acts.appendChild(rejectBtn);

        footer.appendChild(acts);
      } else if (d.resolved_at) {
        footer.appendChild(el("span", "brand-sub", formatRelative(d.resolved_at)));
      }
      card.appendChild(footer);
      dList.appendChild(card);
    }
    decSec.appendChild(dList);
  }
  inner.appendChild(decSec);

  // Collapsible Mesh Telemetry Drawer
  const hasTelemetryAttention = autoExpandTelemetry;
  const drawer = el("section", `telemetry-drawer${telemetryOpen ? " is-open" : ""}${hasTelemetryAttention ? " has-attention" : ""}`);
  drawer.id = "mesh-telemetry-drawer";

  const drawerToggle = el("button", "telemetry-toggle");
  drawerToggle.type = "button";
  drawerToggle.setAttribute("aria-expanded", String(telemetryOpen));
  drawerToggle.addEventListener("click", () => {
    telemetryUserToggled = !telemetryOpen;
    render();
  });

  const tLeft = el("div", "telemetry-title-left");
  tLeft.appendChild(el("span", "telemetry-chev", "▸"));
  tLeft.appendChild(el("span", "section-kicker", "TELEMETRY"));
  tLeft.appendChild(el("h2", undefined, msg.telemetryTitle));
  if (autoExpandTelemetry && telemetryUserToggled === null) {
    tLeft.appendChild(el("span", "meta-tag is-behind", msg.telemetryAutoTag));
  }
  drawerToggle.appendChild(tLeft);

  const tChips = el("div", "telemetry-chips");
  const addChip = (text: string, cls = "") => tChips.appendChild(el("span", cls ? `telemetry-chip ${cls}` : "telemetry-chip", text));
  addChip(`${msg.tabConflicts} ${conflicts.length}`, conflicts.length > 0 ? "is-alert" : "");
  addChip(`${msg.tabSessions} ${snap.sessions.length}${stalledCount > 0 ? ` · ${msg.stalledBadge} ${stalledCount}` : ""}`, stalledCount > 0 ? "is-warn" : "");
  addChip(`${msg.tabThreads} ${snap.threads.length}`);
  addChip(`${msg.tabLocks} ${snap.locks.length + snap.handoffs.length}`);
  addChip(`Train ${trainItems.length}`, failedTrainCount > 0 ? "is-alert" : "");
  addChip(`Inv ${invariants.length}`);
  addChip(`Heal ${healingJobs.length}`, failedHealingCount > 0 ? "is-alert" : "");
  tChips.appendChild(el("span", "btn-link", telemetryOpen ? msg.telemetryCollapse : msg.telemetryExpand));
  drawerToggle.appendChild(tChips);
  drawer.appendChild(drawerToggle);

  const drawerBody = el("div", "telemetry-body");
  if (!telemetryOpen) drawerBody.hidden = true;

  // Narrow-mode Tabs
  const tabs = el("nav", "tab-bar");
  tabs.setAttribute("aria-label", msg.tabsAria);
  const tabDefs: Array<{ id: NarrowTab; label: string; count: number }> = [
    { id: "sessions", label: msg.tabSessions, count: snap.sessions.length },
    { id: "conflicts", label: msg.tabConflicts, count: conflicts.length },
    { id: "threads", label: msg.tabThreads, count: snap.threads.length },
    { id: "locks", label: msg.tabLocks, count: snap.locks.length + snap.handoffs.length },
    { id: "kernel", label: msg.tabKernel, count: trainItems.length + invariants.length + healingJobs.length },
  ];
  for (const td of tabDefs) {
    const b = el("button", `tab-btn${activeTab === td.id ? " is-active" : ""}`);
    b.type = "button";
    b.appendChild(document.createTextNode(td.label));
    b.appendChild(el("span", "tab-count", pad2(td.count)));
    b.addEventListener("click", () => {
      activeTab = td.id;
      render();
    });
    tabs.appendChild(b);
  }
  drawerBody.appendChild(tabs);

  const grid = el("main", "board-grid");
  const leftCol = el("div", "col-stack");
  const rightCol = el("div", "col-stack");

  // Conflicts Section
  const conflictSec = el("section", "section-block");
  conflictSec.id = "section-conflicts";
  if (activeTab !== "conflicts") conflictSec.setAttribute("data-hidden-narrow", "true");
  conflictSec.appendChild(makeSectionHead("CONFLICTS", msg.secConflicts, conflicts.length));

  if (conflicts.length === 0) {
    conflictSec.appendChild(el("div", "empty-state", msg.emptyConflicts));
  } else {
    for (const c of conflicts) {
      const sevClass =
        c.severity === "merge_conflict" ? "is-merge-conflict" :
        c.severity === "clean_merge" ? "is-clean-merge" : "is-overlap-only";
      const sevLabel =
        c.severity === "merge_conflict" ? msg.sevMerge :
        c.severity === "clean_merge" ? msg.sevClean : msg.sevOverlap;
      const sevDetail =
        c.severity === "merge_conflict" ? msg.sevDetailMerge(c.mergeFiles.length || c.paths.length) :
        c.severity === "clean_merge" ? msg.sevDetailClean : msg.sevDetailOverlap;
      const sevTone =
        c.severity === "merge_conflict" ? "coral" :
        c.severity === "clean_merge" ? "amber" : "neutral";

      const card = el("article", `card conflict-card ${sevClass}`);
      const row = el("div", "card-row");
      const tg = el("div", "card-title-group");
      tg.appendChild(el("span", `badge ${sevTone}`, sevLabel));
      tg.appendChild(el("span", "sid-badge", `${shortID(c.a.session.session_id)} ↔ ${shortID(c.bId)}`));
      row.appendChild(tg);
      if (canMessage) {
        const askBtn = el("button", "btn-primary", msg.requestSync);
        askBtn.type = "button";
        askBtn.addEventListener("click", () => {
          const pathTxt = (c.mergeFiles.length > 0 ? c.mergeFiles : c.paths).slice(0, 5).join(", ") || msg.sharedResource;
          void askCoordMessage(msg.syncPrompt(shortID(c.a.session.session_id), shortID(c.bId), sevLabel, pathTxt));
        });
        row.appendChild(askBtn);
      }
      card.appendChild(row);

      const detailParts = [
        c.a.session.branch || c.bBranch ? `${c.a.session.branch || "?"} ↔ ${c.bBranch || "?"}` : "",
        sevDetail,
      ].filter(Boolean);
      card.appendChild(el("p", "summary-note", detailParts.join(" · ")));

      const plist = el("div", "path-list");
      const mergeSet = new Set(c.mergeFiles);
      const sortedPaths = [...c.paths].sort((x, y) => Number(mergeSet.has(y)) - Number(mergeSet.has(x)));
      for (const p of sortedPaths) {
        const isMergeFile = mergeSet.has(p);
        const cls = isMergeFile ? "path-chip conflict" : c.severity === "clean_merge" ? "path-chip clean-overlap" : "path-chip";
        const chip = el("button", cls, p);
        chip.type = "button";
        chip.title = isMergeFile ? msg.chipMergeTitle : msg.chipTitle;
        chip.addEventListener("click", () => void openFileOrCopy(c.a.session.repo_root, c.a.session.worktree_path, p));
        plist.appendChild(chip);
      }
      for (const r of c.resources) plist.appendChild(el("span", "meta-tag is-behind", `lock:${r}`));
      card.appendChild(plist);
      conflictSec.appendChild(card);
    }
  }
  leftCol.appendChild(conflictSec);

  // Sessions Section
  const sessSec = el("section", "section-block");
  if (activeTab !== "sessions") sessSec.setAttribute("data-hidden-narrow", "true");
  sessSec.appendChild(makeSectionHead("SESSIONS", msg.secSessions, snap.sessions.length));

  if (snap.sessions.length === 0) {
    sessSec.appendChild(el("div", "empty-state", msg.emptySessions));
  } else {
    const sortedSessions = sortSessionsForDisplay(snap.sessions);
    const visibleSessions = showAllSessions ? sortedSessions : sortedSessions.slice(0, SESSION_DISPLAY_CAP);
    for (const rs of visibleSessions) {
      const s = rs.session;
      const behind = rs.worktree ? rs.worktree.behind_main : s.behind_main;
      const stLabel = msg.statusLabels[s.status] ?? s.status;
      const stTone = STATUS_TONE[s.status] ?? "neutral";
      const card = el("article", "card");
      const row = el("div", "card-row");
      const tg = el("div", "card-title-group");
      tg.appendChild(el("span", "sid-badge", shortID(s.session_id)));
      tg.appendChild(el("span", `badge ${stTone}`, stLabel));
      if (rs.stalled && s.status !== "done") {
        const stalledBadge = el("span", "badge amber", msg.stalledBadge);
        if (rs.stalled_reason) stalledBadge.title = rs.stalled_reason;
        tg.appendChild(stalledBadge);
      }
      row.appendChild(tg);

      const rightActs = el("div", "controls");
      rightActs.appendChild(el("span", "brand-sub", formatRelative(s.heartbeat_at)));
      if (s.worktree_path || s.repo_root) {
        const edBtn = el("button", "btn-link", msg.openEditor);
        edBtn.type = "button";
        edBtn.title = msg.openEditorTitle;
        edBtn.addEventListener("click", () => void openWorktreeInEditor(s.repo_root, s.worktree_path));
        rightActs.appendChild(edBtn);
      }
      if (s.status !== "done") {
        const memoBtn = el("button", "btn-link", noteComposerSession === s.session_id ? msg.closeBtn : msg.noteBtn);
        memoBtn.type = "button";
        memoBtn.addEventListener("click", () => {
          noteComposerSession = noteComposerSession === s.session_id ? "" : s.session_id;
          render();
          if (noteComposerSession === s.session_id) {
            const inp = document.getElementById(`note-input-${s.session_id}`) as HTMLInputElement | null;
            inp?.focus();
          }
        });
        rightActs.appendChild(memoBtn);

        const doneBtn = el("button", "btn-link", msg.doneBtn);
        doneBtn.type = "button";
        doneBtn.addEventListener("click", () => {
          void callSnapshotTool("coord_app_mark_session_done", {
            session_id: s.session_id,
            include_done: includeDone,
          });
        });
        rightActs.appendChild(doneBtn);
      }
      row.appendChild(rightActs);
      card.appendChild(row);

      if (s.title) {
        const titleBtn = el("button", "session-title-btn", s.title);
        titleBtn.type = "button";
        titleBtn.title = msg.copyLinkTitle(s.session_id);
        titleBtn.addEventListener("click", () => void copyConversationLink(s.session_id));
        card.appendChild(titleBtn);
      }

      const metaRow = el("div", "meta-row");
      metaRow.appendChild(el("span", "branch-text", s.branch || s.worktree_path || s.repo_root || msg.noPath));
      if (behind > 0 && s.status !== "done") metaRow.appendChild(el("span", "meta-tag is-behind", `main -${behind}`));
      if (s.pending_external) metaRow.appendChild(el("span", "meta-tag is-wait", `${s.pending_external.kind}#${s.pending_external.ref}`));
      card.appendChild(metaRow);

      if (s.summary) card.appendChild(el("p", "summary-note", s.summary));

      if (s.claimed_paths.length > 0 || s.claimed_resources.length > 0) {
        const plist = el("div", "path-list");
        for (const p of s.claimed_paths) {
          const chip = el("button", "path-chip", p);
          chip.type = "button";
          chip.title = msg.chipTitle;
          chip.addEventListener("click", () => void openFileOrCopy(s.repo_root, s.worktree_path, p));
          plist.appendChild(chip);
        }
        for (const r of s.claimed_resources) plist.appendChild(el("span", "meta-tag", `lock:${r}`));
        card.appendChild(plist);
      }

      const sNotes = notesBySession.get(s.session_id) ?? [];
      if (sNotes.length > 0) {
        const nList = el("div", "overseer-list");
        for (const n of sNotes) {
          const nRow = el("div", "overseer-item");
          nRow.appendChild(el("span", "overseer-text", n.note));
          nRow.appendChild(el("span", "overseer-state", n.delivered_at ? msg.noteDelivered : msg.noteQueued));
          const dis = el("button", "btn-link", msg.dismissBtn);
          dis.type = "button";
          dis.addEventListener("click", () => void callSnapshotTool("coord_app_dismiss_note", { id: n.id, include_done: includeDone }));
          nRow.appendChild(dis);
          nList.appendChild(nRow);
        }
        card.appendChild(nList);
      }

      if (noteComposerSession === s.session_id) {
        const form = el("form", "note-form");
        const inp = document.createElement("input");
        inp.type = "text";
        inp.id = `note-input-${s.session_id}`;
        inp.className = "note-input";
        inp.maxLength = 300;
        inp.placeholder = msg.notePlaceholder;
        form.appendChild(inp);
        const submit = el("button", "btn-primary", msg.sendBtn);
        submit.type = "submit";
        form.appendChild(submit);
        form.addEventListener("submit", (ev) => {
          ev.preventDefault();
          const val = inp.value.trim();
          if (!val) return;
          noteComposerSession = "";
          void callSnapshotTool("coord_app_add_note", { session_id: s.session_id, note: val, include_done: includeDone });
        });
        card.appendChild(form);
      }

      const unclaimed = rs.unclaimed_files ?? [];
      if (unclaimed.length > 0) {
        const det = makeDisclosure(`unclaimed:${s.session_id}`, msg.unclaimedFiles(unclaimed.length));
        const ulist = el("div", "path-list");
        ulist.style.marginTop = "6px";
        for (const f of unclaimed.slice(0, 24)) {
          const chip = el("button", "path-chip", f);
          chip.type = "button";
          chip.addEventListener("click", () => void openFileOrCopy(s.repo_root, s.worktree_path, f));
          ulist.appendChild(chip);
        }
        if (unclaimed.length > 24) ulist.appendChild(el("span", "meta-tag", `+${unclaimed.length - 24}`));
        det.appendChild(ulist);
        card.appendChild(det);
      }

      sessSec.appendChild(card);
    }

    if (sortedSessions.length > SESSION_DISPLAY_CAP) {
      const hiddenCount = sortedSessions.length - SESSION_DISPLAY_CAP;
      const moreBtn = el("button", "btn-more", showAllSessions ? msg.collapseTop(SESSION_DISPLAY_CAP) : msg.showMore(hiddenCount));
      moreBtn.type = "button";
      moreBtn.addEventListener("click", () => {
        showAllSessions = !showAllSessions;
        render();
      });
      sessSec.appendChild(moreBtn);
    }
  }
  leftCol.appendChild(sessSec);

  // Threads Section
  const threadSec = el("section", "section-block");
  if (activeTab !== "threads") threadSec.setAttribute("data-hidden-narrow", "true");
  threadSec.appendChild(makeSectionHead("THREADS", msg.secThreads, snap.threads.length));

  if (snap.threads.length === 0) {
    threadSec.appendChild(el("div", "empty-state", msg.emptyThreads));
  } else {
    let openedDefault = false;
    snap.threads.forEach((th, idx) => {
      const tLabel = msg.threadLabels[th.status] ?? th.status;
      const tTone = THREAD_TONE[th.status] ?? "neutral";
      const card = el("article", `card thread-${th.status}`);
      const row = el("div", "card-row");
      const tg = el("div", "card-title-group");
      tg.appendChild(el("span", "idx-num", pad2(idx + 1)));
      tg.appendChild(el("span", `badge ${tTone}`, tLabel));
      tg.appendChild(el("span", "sid-badge", `${shortID(th.initiator_session)} ↔ ${shortID(th.target_session)}`));
      row.appendChild(tg);

      const steps = el("span", "round-steps");
      steps.title = `Round ${th.current_round}/3`;
      for (let r = 1; r <= 3; r++) {
        const cls = r <= th.current_round
          ? th.status === "agreed" ? "agreed" : th.status === "escalated" ? "escalated" : "filled"
          : "";
        if (r > 1) steps.appendChild(el("span", cls ? `step-line ${cls}` : "step-line"));
        steps.appendChild(el("span", cls ? `step-node ${cls}` : "step-node", `R${r}`));
      }
      row.appendChild(steps);
      card.appendChild(row);

      const meta = el("div", "card-row");
      meta.appendChild(el("span", "branch-text", th.thread_id));
      if (th.status === "open") {
        const cd = el("span", "meta-tag is-wait countdown", formatCountdown(th.lease_expires_at));
        cd.setAttribute("data-expires-at", th.lease_expires_at);
        meta.appendChild(cd);
      } else {
        meta.appendChild(el("span", "brand-sub", formatRelative(th.updated_at)));
      }
      card.appendChild(meta);

      if (th.escalation_summary) card.appendChild(el("p", "summary-note", th.escalation_summary));

      const rounds = th.rounds ?? [];
      if (rounds.length > 0) {
        const shouldDefaultOpen = th.status === "open" && !openedDefault;
        if (shouldDefaultOpen) openedDefault = true;
        const det = makeDisclosure(`thread:${th.thread_id}`, msg.roundLogs(rounds.length), shouldDefaultOpen);
        for (const r of rounds) {
          const rbox = el("div", "round-item");
          const rhead = el("div", "card-row");
          rhead.appendChild(el("span", "meta-tag", `R${r.round} · ${r.intent}`));
          rhead.appendChild(el("span", "brand-sub", shortID(r.sender_session)));
          rbox.appendChild(rhead);
          const pre = el("pre", "round-payload");
          try {
            pre.textContent = typeof r.payload === "string" ? r.payload : JSON.stringify(r.payload, null, 2);
          } catch {
            pre.textContent = String(r.payload ?? "");
          }
          rbox.appendChild(pre);
          det.appendChild(rbox);
        }
        card.appendChild(det);
      }
      threadSec.appendChild(card);
    });
  }
  rightCol.appendChild(threadSec);

  // Resource Locks + Handoffs Section
  const lockSec = el("section", "section-block");
  if (activeTab !== "locks") lockSec.setAttribute("data-hidden-narrow", "true");
  lockSec.appendChild(makeSectionHead("LOCKS", msg.secLocks, snap.locks.length));

  if (snap.locks.length === 0) {
    lockSec.appendChild(el("div", "empty-state", msg.emptyLocks));
  } else {
    for (const lk of snap.locks) {
      const card = el("article", "card");
      const row = el("div", "card-row");
      const tg = el("div", "card-title-group");
      tg.appendChild(el("span", "badge amber", lk.resource));
      tg.appendChild(el("span", "sid-badge", shortID(lk.owner_session)));
      row.appendChild(tg);
      const relBtn = el("button", "btn-danger", msg.releaseBtn);
      relBtn.type = "button";
      relBtn.addEventListener("click", () => {
        void callSnapshotTool("coord_app_release_lock", { repo_root: lk.repo_root, resource: lk.resource, include_done: includeDone });
      });
      row.appendChild(relBtn);
      card.appendChild(row);
      const meta = el("div", "card-row");
      meta.appendChild(el("span", "summary-note", lk.reason || msg.noReason));
      const cd = el("span", "meta-tag countdown", formatCountdown(lk.expires_at));
      cd.setAttribute("data-expires-at", lk.expires_at);
      meta.appendChild(cd);
      card.appendChild(meta);
      lockSec.appendChild(card);
    }
  }

  const handoffHead = makeSectionHead("HANDOFFS", msg.secHandoffs, snap.handoffs.length);
  handoffHead.style.marginTop = "8px";
  lockSec.appendChild(handoffHead);

  if (snap.handoffs.length === 0) {
    lockSec.appendChild(el("div", "empty-state", msg.emptyHandoffs));
  } else {
    for (const hj of snap.handoffs) {
      const card = el("article", "card");
      const row = el("div", "card-row");
      const tg = el("div", "card-title-group");
      tg.appendChild(el("span", "sid-badge", shortID(hj.id)));
      const tone = hj.status === "completed" ? "mint" : hj.status === "report_failed" ? "coral" : "lav";
      tg.appendChild(el("span", `badge ${tone}`, hj.status));
      row.appendChild(tg);
      row.appendChild(el("span", "brand-sub", hj.target));
      card.appendChild(row);
      lockSec.appendChild(card);
    }
  }
  rightCol.appendChild(lockSec);

  // Ship Train Queue (leftCol)
  const trainSec = el("section", "section-block");
  if (activeTab !== "kernel") trainSec.setAttribute("data-hidden-narrow", "true");
  trainSec.appendChild(makeSectionHead("SHIP TRAIN", msg.secTrain, trainItems.length));
  if (trainItems.length === 0) {
    trainSec.appendChild(el("div", "empty-state", msg.emptyTrain));
  } else {
    const list = el("div", "kernel-card-list");
    for (const it of trainItems) {
      const card = el("article", "card kernel-row-card");
      const row = el("div", "card-row");
      const tg = el("div", "card-title-group");
      tg.appendChild(el("span", "sid-badge", shortID(it.item_id)));
      const stTone = isTrainAttention(it) ? "coral" : /merged|promoted|green|done|shipped/i.test(it.state) ? "mint" : "sky";
      tg.appendChild(el("span", `badge ${stTone}`, it.state));
      if (it.priority && it.priority !== "normal") {
        const pTone = it.priority === "hotfix" ? "coral" : "amber";
        tg.appendChild(el("span", `badge ${pTone}`, it.priority));
      }
      row.appendChild(tg);
      if (it.ejection_count > 0) {
        row.appendChild(el("span", "meta-tag is-behind", msg.trainEjections(it.ejection_count)));
      }
      card.appendChild(row);
      const meta = el("div", "meta-row");
      meta.appendChild(el("span", "branch-text", it.branch || "-"));
      if (it.pinned_sha) meta.appendChild(el("span", "meta-tag", shortHash(it.pinned_sha)));
      if (it.session_id) meta.appendChild(el("span", "meta-tag", `sess:${shortID(it.session_id)}`));
      if (it.train_id) meta.appendChild(el("span", "meta-tag", `train:${shortID(it.train_id)}`));
      card.appendChild(meta);
      list.appendChild(card);
    }
    trainSec.appendChild(list);
  }
  leftCol.appendChild(trainSec);

  // Invariant Firewall + Self-Healing Jobs (rightCol)
  const kernelRight = el("div", "kernel-stack");
  if (activeTab !== "kernel") kernelRight.setAttribute("data-hidden-narrow", "true");

  const invSec = el("section", "section-block");
  invSec.appendChild(makeSectionHead("INVARIANTS", msg.secInvariants, invariants.length));
  if (invariants.length === 0) {
    invSec.appendChild(el("div", "empty-state", msg.emptyInvariants));
  } else {
    const list = el("div", "kernel-card-list");
    for (const inv of invariants) {
      const card = el("article", "card kernel-row-card");
      const row = el("div", "card-row");
      const tg = el("div", "card-title-group");
      tg.appendChild(el("span", "sid-badge", shortID(inv.id)));
      const authTone = inv.authority_class === "constitutional" ? "coral" : inv.authority_class === "prod_immunity" ? "sky" : "neutral";
      tg.appendChild(el("span", `badge ${authTone}`, inv.authority_class));
      const stTone = inv.state === "active" ? "mint" : inv.state === "quarantined" ? "coral" : "neutral";
      tg.appendChild(el("span", `badge ${stTone}`, inv.state));
      row.appendChild(tg);
      row.appendChild(el("span", "meta-tag", `${inv.tier} · ${inv.severity}`));
      card.appendChild(row);
      const meta = el("div", "card-row");
      meta.appendChild(el("span", "branch-text", inv.kind));
      meta.appendChild(el("span", "kernel-metrics", msg.invHits(inv.true_hits, inv.override_hits)));
      card.appendChild(meta);
      list.appendChild(card);
    }
    invSec.appendChild(list);
  }
  kernelRight.appendChild(invSec);

  const healSec = el("section", "section-block");
  healSec.appendChild(makeSectionHead("HEALING", msg.secHealing, healingJobs.length));
  if (healingJobs.length === 0) {
    healSec.appendChild(el("div", "empty-state", msg.emptyHealing));
  } else {
    const list = el("div", "kernel-card-list");
    for (const hj of healingJobs) {
      const card = el("article", "card kernel-row-card");
      const row = el("div", "card-row");
      const tg = el("div", "card-title-group");
      tg.appendChild(el("span", "sid-badge", shortID(hj.job_id)));
      const hTone = isHealingAttention(hj) ? "coral" : /done|verified|promoted|resolved|closed/i.test(hj.state) ? "mint" : "lav";
      tg.appendChild(el("span", `badge ${hTone}`, hj.state));
      tg.appendChild(el("span", "meta-tag", hj.tier));
      row.appendChild(tg);
      row.appendChild(el("span", "brand-sub", hj.service || "-"));
      card.appendChild(row);
      const meta = el("div", "meta-row");
      if (hj.incident_id) meta.appendChild(el("span", "meta-tag", `inc:${shortID(hj.incident_id)}`));
      meta.appendChild(el("span", "meta-tag", msg.healRetries(hj.retry_count)));
      meta.appendChild(el("span", "meta-tag", msg.healDepth(hj.spawn_depth)));
      card.appendChild(meta);
      list.appendChild(card);
    }
    healSec.appendChild(list);
  }
  kernelRight.appendChild(healSec);
  rightCol.appendChild(kernelRight);

  grid.appendChild(leftCol);
  grid.appendChild(rightCol);
  drawerBody.appendChild(grid);
  drawer.appendChild(drawerBody);
  inner.appendChild(drawer);

  root.replaceChildren(inner);
}

function schedulePolling(): void {
  if (refreshTimer) {
    window.clearInterval(refreshTimer);
    refreshTimer = undefined;
  }
  if (!autoRefresh) return;
  refreshTimer = window.setInterval(() => {
    if (document.hidden || isBusy || noteComposerSession !== "" || decisionNoteOpen !== "") return;
    void callSnapshotTool("coord_app_snapshot", { include_done: includeDone });
  }, 3000);
}

function startCountdownTick(): void {
  if (tickTimer) window.clearInterval(tickTimer);
  tickTimer = window.setInterval(() => {
    document.querySelectorAll<HTMLElement>(".countdown[data-expires-at]").forEach((node) => {
      node.textContent = formatCountdown(node.getAttribute("data-expires-at") ?? "");
    });
  }, 1000);
}

function applyHostContext(ctx: ReturnType<App["getHostContext"]>): void {
  if (!ctx) return;
  if (ctx.theme) applyDocumentTheme(ctx.theme);
  if (ctx.styles?.variables) applyHostStyleVariables(ctx.styles.variables);
  if (!hasSavedLocale() && ctx.locale) {
    const loc = normalizeLocale(ctx.locale);
    if (loc && loc !== currentLocale) {
      currentLocale = loc;
      if (snapshot) render();
    }
  }
}

app.ontoolinput = () => {
  if (!snapshot) render();
};
app.ontoolresult = (result) => {
  const next = extractSnapshot(result);
  if (next) {
    snapshot = next;
    lastError = "";
    render();
  }
};
app.onhostcontextchanged = (ctx) => {
  applyHostContext(ctx);
};

async function boot(): Promise<void> {
  try {
    await app.connect();
    applyHostContext(app.getHostContext());
    canMessage = Boolean(app.getHostCapabilities()?.message);
    if (!snapshot) {
      await callSnapshotTool("coord_app_snapshot", { include_done: includeDone });
    } else {
      render();
    }
  } catch (err) {
    lastError = err instanceof Error ? err.message : String(err);
    render();
  }
  schedulePolling();
  startCountdownTick();
}

void boot();
