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
  claimed_resources: string[];
  delegated_issues: DelegatedIssue[];
  pending_external?: PendingExternal;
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
  conflict_pairs: number;
  merge_conflicts: number;
  open_threads: number;
  agreed_threads: number;
  active_locks: number;
  behind_sessions: number;
  pending_handoffs: number;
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
}

type NarrowTab = "sessions" | "conflicts" | "threads" | "locks";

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
let noteComposerSession = "";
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
  const mergeCnt = snap.summary.merge_conflicts ?? 0;
  if (quipOverride) {
    const baseMood: MascotMood =
      snap.summary.conflict_pairs > 0 ? "alert" :
      snap.summary.open_threads > 0 ? "sync" :
      snap.summary.active_sessions > 0 ? "celebrate" : "idle";
    return { mood: baseMood, line: quipOverride };
  }
  if (mergeCnt > 0) return { mood: "alert", line: msg.briefAlertMerge(mergeCnt) };
  if (snap.summary.conflict_pairs > 0) return { mood: "alert", line: msg.briefAlertOverlap(snap.summary.conflict_pairs) };
  if (snap.summary.open_threads > 0) return { mood: "sync", line: msg.briefSync(snap.summary.open_threads) };
  if (snap.summary.active_sessions === 0) return { mood: "idle", line: msg.briefEmpty };
  if (snap.summary.behind_sessions > 0) return { mood: "idle", line: msg.briefBehind(snap.summary.behind_sessions) };
  return { mood: "celebrate", line: msg.briefClean(snap.summary.active_sessions) };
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
      if (activeTab !== "conflicts") {
        activeTab = "conflicts";
        render();
      }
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

  // Narrow-mode Tabs
  const tabs = el("nav", "tab-bar");
  tabs.setAttribute("aria-label", msg.tabsAria);
  const tabDefs: Array<{ id: NarrowTab; label: string; count: number }> = [
    { id: "sessions", label: msg.tabSessions, count: snap.sessions.length },
    { id: "conflicts", label: msg.tabConflicts, count: conflicts.length },
    { id: "threads", label: msg.tabThreads, count: snap.threads.length },
    { id: "locks", label: msg.tabLocks, count: snap.locks.length + snap.handoffs.length },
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
  inner.appendChild(tabs);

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

  grid.appendChild(leftCol);
  grid.appendChild(rightCol);
  inner.appendChild(grid);

  root.replaceChildren(inner);
}

function schedulePolling(): void {
  if (refreshTimer) {
    window.clearInterval(refreshTimer);
    refreshTimer = undefined;
  }
  if (!autoRefresh) return;
  refreshTimer = window.setInterval(() => {
    if (document.hidden || isBusy || noteComposerSession !== "") return;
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
