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

export interface DelegatedIssue {
  issue: string;
  owner: string;
  from_session?: string;
}
export interface PendingExternal {
  kind: string;
  ref: string;
  note?: string;
  started_at: string;
}
export interface SessionRecord {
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
export interface WorktreeSnapshot {
  repo_root: string;
  worktree_path: string;
  branch: string;
  head_sha: string;
  behind_main: number;
  dirty_files: string[];
  branch_diff_files: string[];
}
export interface ConflictInfo {
  other_session_id: string;
  overlap_paths?: string[];
  overlap_resources?: string[];
  severity?: "merge_conflict" | "clean_merge" | "overlap_only";
  merge_conflict_files?: string[];
  merge_detail?: string;
  waived?: boolean;
  waiver_ids?: string[];
}
export interface ReconciledSession {
  session: SessionRecord;
  worktree?: WorktreeSnapshot;
  unclaimed_files?: string[];
  conflicts?: ConflictInfo[];
  stalled?: boolean;
  stalled_reason?: string;
  idle_seconds?: number;
}
export interface CoordRound {
  thread_id: string;
  round: number;
  sender_session: string;
  intent: string;
  payload: unknown;
  created_at: string;
}
export interface CoordThread {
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
export interface ResourceLock {
  resource: string;
  repo_root: string;
  owner_session: string;
  reason?: string;
  acquired_at: string;
  expires_at: string;
}
export interface HandoffJob {
  id: string;
  tenant_id: string;
  target: string;
  status: string;
  local_session_id?: string;
  updated_at: string;
}
export interface OverseerNote {
  id: string;
  session_id: string;
  note: string;
  created_at: string;
  delivered_at?: string;
  acked_at?: string;
}
export interface BoardSummary {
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
  global_pending_decisions?: number;
  other_repos_pending_decisions?: number;
}
export type DecisionSource = "policy" | "traceknot_obligation" | "traceknot_defect" | "coord_thread";
export interface DecisionCard {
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
export interface BoardDecisionCard extends DecisionCard {
  source?: DecisionSource;
  operator_sig_required?: boolean;
  goal_id?: string;
  obligation_id?: string;
  defect_id?: string;
  thread_id?: string;
  snapshot_id?: string;
  contract_hash?: string;
  worktree_path?: string;
  hit_count?: number;
  updated_at?: string;
  expires_at?: string;
  session_label?: string;
  repo_name?: string;
}
export interface PairPathWaiver {
  waiver_id: string;
  repo_root: string;
  session_a: string;
  session_b: string;
  path_prefix: string;
  reason: string;
  granted_by: string;
  expires_at: string;
  created_at: string;
}
export interface KillSwitchState {
  level: number;
  kill_epoch: number;
  safe_halt: boolean;
  reason?: string;
  updated_by?: string;
  updated_at: string;
}
export interface AutonomyBudget {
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
export interface ShipItem {
  item_id: string;
  session_id: string;
  branch: string;
  pinned_sha: string;
  state: string;
  priority: string;
  ejection_count: number;
  train_id?: string;
}
export interface InvariantRecord {
  id: string;
  authority_class: string;
  state: string;
  tier: string;
  severity: string;
  kind: string;
  true_hits: number;
  override_hits: number;
}
export interface HealingJob {
  job_id: string;
  incident_id: string;
  service: string;
  tier: string;
  state: string;
  retry_count: number;
  spawn_depth: number;
}
export interface ObligationOutcome {
  obligation_id: string;
  basis_ids?: string[];
  mandatory: boolean;
  outcome: string;
  evidence_id?: string;
  summary: string;
  reasons?: string[];
}
export interface BasisItem {
  id: string;
  kind: string;
  origin: string;
  text: string;
  source?: string;
}
export interface Obligation {
  id: string;
  basis_ids?: string[];
  summary: string;
  expected_result: string;
  risk_level: string;
  mandatory: boolean;
  exec_kind: string;
  min_independence: string;
  executable?: string;
  argv?: string[];
  workdir?: string;
  timeout_seconds?: number;
  required_artifacts?: string[];
  require_clean_wt?: boolean;
}
export interface GoalContract {
  goal_id: string;
  session_id: string;
  repo_root: string;
  worktree_path?: string;
  branch: string;
  summary: string;
  assurance: string;
  state: string;
  contract_hash: string;
  basis?: BasisItem[];
  obligations?: Obligation[];
  last_verdict: string;
  last_snapshot_id?: string;
  last_head_sha?: string;
  last_run_id?: string;
  last_verified_at?: string;
  unlocked_by?: string;
  unlock_reason?: string;
  created_at: string;
  updated_at: string;
}
export interface Observation {
  observation_id: string;
  obligation_id: string;
  snapshot_id: string;
  producer_kind: string;
  producer_identity: string;
  independence: string;
  exec_kind: string;
  exec_identity: string;
  exit_status: string;
  exit_code: number;
  output_excerpt?: string;
  artifacts?: string[];
  content_hash: string;
  started_at: string;
  finished_at: string;
}
export interface EvidenceEvaluation {
  evaluation_id: string;
  obligation_id: string;
  observation_id: string;
  snapshot_id: string;
  status: string;
  rejection_reasons?: string[];
  evaluated_at: string;
}
export interface DefectRecord {
  defect_id: string;
  goal_id: string;
  snapshot_id: string;
  summary: string;
  basis_ids?: string[];
  obligation_id?: string;
  evidence_id?: string;
  expected: string;
  actual: string;
  severity: string;
  priority: string;
  status: string;
  owner: string;
  created_at: string;
  updated_at: string;
}
export interface ExternalEvidence {
  evidence_id: string;
  goal_id: string;
  obligation_id: string;
  snapshot_id: string;
  producer_kind: string;
  producer_identity: string;
  independence: string;
  exec_kind: string;
  exec_identity: string;
  exit_status: string;
  verdict: string;
  summary: string;
  artifacts?: string[];
  content_hash: string;
  observed_at: string;
}
export interface RiskAcceptance {
  acceptance_id: string;
  goal_id: string;
  target_id: string;
  approved_by: string;
  reason: string;
  mitigation: string;
  expires_at: string;
  created_at: string;
}
export interface VerificationRun {
  run_id: string;
  goal_id: string;
  session_id: string;
  contract_hash: string;
  snapshot_id: string;
  head_sha: string;
  verified_worktree_path?: string;
  verified_branch?: string;
  worktree_clean: boolean;
  assurance: string;
  qa_verdict: string;
  release_ready: boolean;
  obligation_summary?: {
    mandatory: number;
    passed: number;
    failed: number;
    blocked: number;
    incomplete: number;
  };
  observations?: Observation[];
  evaluations?: EvidenceEvaluation[];
  outcomes?: ObligationOutcome[];
  open_defect_ids?: string[];
  accepted_risk_ids?: string[];
  rationale?: string;
  created_at: string;
}
export interface DeliveryGateResult {
  has_locked_goal: boolean;
  allowed: boolean;
  goal_id?: string;
  assurance?: string;
  qa_verdict?: string;
  snapshot_matched: boolean;
  contract_matched: boolean;
  worktree_clean: boolean;
  current_head_sha?: string;
  verified_head_sha?: string;
  unmet_ids?: string[];
  open_defect_ids?: string[];
  awaiting_approval?: boolean;
  awaiting_approval_ids?: string[];
  passed_count?: number;
  mandatory_count?: number;
  reason?: string;
}
export interface GoalDetail {
  goal: GoalContract;
  latest_run?: VerificationRun;
  defects?: DefectRecord[];
  external_evidence?: ExternalEvidence[];
  risk_acceptances?: RiskAcceptance[];
  delivery_gate?: DeliveryGateResult;
}
export interface GoalBoardSummary {
  goal_id: string;
  session_id: string;
  repo_root: string;
  worktree_path?: string;
  branch: string;
  summary: string;
  assurance: string;
  state: string;
  contract_hash: string;
  last_verdict: string;
  last_snapshot_id?: string;
  last_head_sha?: string;
  last_verified_at?: string;
  unlocked_by?: string;
  unlock_reason?: string;
  mandatory_count: number;
  passed_count: number;
  unmet_ids?: string[];
  open_defect_count: number;
  awaiting_approval?: boolean;
  awaiting_approval_ids?: string[];
  obligations?: ObligationOutcome[];
  updated_at: string;
}
export interface SessionDetailPayload {
  session?: ReconciledSession | SessionRecord;
  goals?: GoalDetail[];
  decisions?: BoardDecisionCard[];
  threads?: CoordThread[];
  waivers?: PairPathWaiver[];
  verify_running?: Record<string, boolean>;
}
export interface StartVerifyResult {
  started: boolean;
  already_running: boolean;
  goal_id: string;
}
interface TimelineState {
  loading: boolean;
  error: string;
  frames: unknown[];
  raw: unknown;
  index: number;
}
export interface WakeupSummary {
  event_id?: string;
  status: string;
  skip_reason?: string;
  error?: string;
}
export interface HookDenialRecord {
  id?: number;
  session_id: string;
  repo_root?: string;
  hook_event: string;
  rule: string;
  target?: string;
  reason?: string;
  created_at: string;
}
export interface FrictionRuleStat {
  hook_event: string;
  rule: string;
  count: number;
  sample_target?: string;
}
export interface FrictionSummary {
  since?: string;
  repo_root?: string;
  total: number;
  total_denials?: number;
  by_rule: FrictionRuleStat[];
  recent: HookDenialRecord[];
}
export interface BoardSnapshot {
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
  decisions?: BoardDecisionCard[];
  waivers?: PairPathWaiver[];
  active_verifies?: string[];
  warnings?: string[];
  kill_switch?: KillSwitchState;
  budgets?: AutonomyBudget[];
  train_items?: ShipItem[];
  invariants?: InvariantRecord[];
  healing_jobs?: HealingJob[];
  goals?: GoalBoardSummary[];
  friction?: FrictionSummary;
  last_action_wakeup?: WakeupSummary;
}

export interface ToolCallResult {
  isError?: boolean;
  content?: Array<{ type: string; text?: string }>;
  structuredContent?: unknown;
}

export interface CoordClient {
  connect(): Promise<void>;
  getHostContext(): ReturnType<App["getHostContext"]>;
  getHostCapabilities(): ReturnType<App["getHostCapabilities"]>;
  callServerTool(params: { name: string; arguments?: Record<string, unknown> }): Promise<ToolCallResult>;
  sendMessage(params: { role: "user"; content: Array<{ type: "text"; text: string }> }): Promise<unknown>;
  openAuxFile?(uri: string): Promise<boolean>;
  setToolInputHandler?(fn: () => void): void;
  setToolResultHandler?(fn: (result: { structuredContent?: unknown }) => void): void;
  setHostContextChangedHandler?(fn: (ctx: ReturnType<App["getHostContext"]>) => void): void;
}

function createDefaultClient(): CoordClient {
  const realApp = new App({ name: "Coord Broker", version: "0.3.2" }, {});
  return {
    connect: () => realApp.connect(),
    getHostContext: () => realApp.getHostContext(),
    getHostCapabilities: () => realApp.getHostCapabilities(),
    callServerTool: (params) => realApp.callServerTool(params),
    sendMessage: (params) => realApp.sendMessage(params),
    openAuxFile: async (uri: string) => {
      const res = await realApp.openLink({ url: uri });
      return !res?.isError;
    },
    setToolInputHandler: (fn) => {
      realApp.ontoolinput = () => fn();
    },
    setToolResultHandler: (fn) => {
      realApp.ontoolresult = (result) => fn(result);
    },
    setHostContextChangedHandler: (fn) => {
      realApp.onhostcontextchanged = (ctx) => fn(ctx);
    },
  };
}

export interface BoardControllerOptions {
  client?: CoordClient;
  pollIntervalMs?: number;
  initialLocale?: Locale;
}

export interface BoardController {
  boot(): Promise<void>;
  destroy(): void;
  pollOnce(): Promise<void>;
  render(): void;
  renderDrawer(): void;
  openDrawer(sessionId: string, goalId?: string, triggerEl?: HTMLElement | null): Promise<void>;
  closeDrawer(restoreFocus?: boolean): void;
  getState(): {
    snapshot: BoardSnapshot | null;
    isPolling: boolean;
    isMutating: boolean;
    pollSeq: number;
    mutationSeq: number;
    drawerSessionId: string;
    selectedRepo: string;
    locale: Locale;
    drafts: Map<string, string>;
  };
}

type NarrowTab = "sessions" | "conflicts" | "threads" | "locks" | "kernel";
type DecisionFilter = "all" | "policy" | "traceknot" | "thread";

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

function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function readCompactPref(): boolean {
  try {
    const stored = window.localStorage.getItem(HERO_COMPACT_KEY);
    if (stored === "1") return true;
    if (stored === "0") return false;
  } catch {
    // Ignore storage denial inside sandboxed iframes.
  }
  return typeof window !== "undefined" && window.innerWidth > 0 && window.innerWidth <= 480;
}
function saveCompactPref(v: boolean): void {
  try {
    window.localStorage.setItem(HERO_COMPACT_KEY, v ? "1" : "0");
  } catch {
    // Ignore storage denial inside sandboxed iframes.
  }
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
function repoBaseName(repoPath?: string): string {
  if (!repoPath) return "";
  const trimmed = repoPath.replace(/\/+$/, "");
  const idx = trimmed.lastIndexOf("/");
  return idx >= 0 ? trimmed.slice(idx + 1) : trimmed;
}
function formatRepoDisplayName(repoPath: string, allRepos: string[]): string {
  if (!repoPath) return "";
  const trimmed = repoPath.replace(/\/+$/, "");
  const base = repoBaseName(trimmed);
  if (!base) return trimmed;
  const uniquePaths = Array.from(new Set(allRepos.map((r) => r.replace(/\/+$/, "")).filter(Boolean)));
  const colliding = uniquePaths.some((p) => p !== trimmed && repoBaseName(p) === base);
  if (!colliding) return base;
  const parts = trimmed.split("/").filter(Boolean);
  if (parts.length >= 2) {
    return `${parts[parts.length - 2]}/${parts[parts.length - 1]}`;
  }
  return trimmed;
}
function classifyDecisionFilter(d: BoardDecisionCard): Exclude<DecisionFilter, "all"> {
  const src = String(d.source ?? "");
  const kind = String(d.kind ?? "");
  if (
    src === "traceknot_obligation" ||
    src === "traceknot_defect" ||
    src === "traceknot" ||
    kind === "TRACEKNOT_OBLIGATION_APPROVAL" ||
    kind === "TRACEKNOT_DEFECT_RISK" ||
    kind === "TRACEKNOT_OBLIGATION" ||
    kind === "TRACEKNOT_DEFECT"
  ) {
    return "traceknot";
  }
  if (
    src === "coord_thread" ||
    src === "thread" ||
    kind === "ESCALATED_CONFLICT_OR_BISECT" ||
    kind === "COORD_THREAD_ESCALATED" ||
    kind === "CONFLICT_THREAD_ESCALATION"
  ) {
    return "thread";
  }
  return "policy";
}
function formatActionToastWithWakeup(
  baseToast: string,
  wakeup: WakeupSummary | undefined,
  msg: Messages,
): string {
  if (!wakeup) return baseToast;
  if (wakeup.status === "sent" || wakeup.status === "queued" || wakeup.status === "pending") {
    return baseToast ? `${baseToast} · ${msg.wakeupTriggered}` : msg.wakeupTriggered;
  }
  if (wakeup.status === "skipped" && wakeup.skip_reason === "more_approvals_pending") {
    return msg.wakeupMoreApprovalsPending;
  }
  if (wakeup.status === "skipped" && wakeup.skip_reason === "recipient_already_running") {
    return baseToast ? `${baseToast} · ${msg.wakeupAlreadyRunning}` : msg.wakeupAlreadyRunning;
  }
  return baseToast;
}

function isEditableTarget(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false;
  const tag = target.tagName;
  if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") return true;
  if (target.isContentEditable) return true;
  return false;
}
function decisionActivityMs(d: BoardDecisionCard): number {
  const raw = d.updated_at || d.resolved_at || d.created_at;
  const ms = new Date(raw).getTime();
  return Number.isFinite(ms) ? ms : 0;
}
function decisionDisplayTitle(d: BoardDecisionCard, msg: Messages): string {
  if (
    (d.source === "traceknot_obligation" || d.kind === "TRACEKNOT_OBLIGATION_APPROVAL") &&
    d.obligation_id
  ) {
    const oblSummary =
      isRecord(d.evidence) && typeof d.evidence.obligation_summary === "string" && d.evidence.obligation_summary.trim()
        ? d.evidence.obligation_summary.trim()
        : "";
    if (oblSummary) {
      return `${d.obligation_id} · ${oblSummary}`;
    }
    if (d.title && !/^approve obligation\b/i.test(d.title.trim())) {
      return d.title;
    }
    return `${d.obligation_id} · ${msg.decKindLabels.TRACEKNOT_OBLIGATION_APPROVAL}`;
  }
  return d.title || d.decision_id;
}
function dedupeResolvedDecisions(
  resolved: BoardDecisionCard[],
): Array<{ card: BoardDecisionCard; priorCount: number }> {
  const groups = new Map<string, BoardDecisionCard[]>();
  for (const d of resolved) {
    const target = d.diff_tree_hash || d.obligation_id || d.defect_id || d.thread_id || d.decision_id;
    const key = `${d.kind}|${d.session_id ?? ""}|${target}`;
    const arr = groups.get(key) ?? [];
    arr.push(d);
    groups.set(key, arr);
  }
  const out: Array<{ card: BoardDecisionCard; priorCount: number }> = [];
  for (const arr of groups.values()) {
    arr.sort((a, b) => decisionActivityMs(b) - decisionActivityMs(a));
    out.push({ card: arr[0], priorCount: arr.length - 1 });
  }
  out.sort((a, b) => decisionActivityMs(b.card) - decisionActivityMs(a.card));
  return out;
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
function verdictTone(verdict: string): string {
  if (verdict === "PASS" || verdict === "PASS_WITH_ACCEPTED_RISK") return "mint";
  if (verdict === "FAIL") return "coral";
  if (verdict === "BLOCKED") return "amber";
  return "lav";
}
function goalBadgeDisplay(
  verdict: string,
  state: string,
  awaitingApproval: boolean | undefined,
  msg: Messages,
): { label: string; tone: string } {
  if (state === "locked" && awaitingApproval) {
    return { label: msg.goalAwaitingApproval, tone: "lav" };
  }
  return { label: verdict, tone: verdictTone(verdict) };
}
function isDefectOpen(defect: DefectRecord, acceptances?: RiskAcceptance[]): boolean {
  const status = defect.status.trim().toUpperCase();
  if (
    status === "NEW" ||
    status === "TRIAGED" ||
    status === "IN_PROGRESS" ||
    status === "FIXED" ||
    status === "REOPENED"
  ) {
    return true;
  }
  if (status === "ACCEPTED_RISK") {
    const now = Date.now();
    const hasUnexpired = (acceptances ?? []).some((ra) => {
      if (ra.target_id !== defect.defect_id) return false;
      const exp = new Date(ra.expires_at).getTime();
      return Number.isFinite(exp) && exp > now;
    });
    return !hasUnexpired;
  }
  return false;
}
function isBoardSnapshot(v: unknown): v is BoardSnapshot {
  return isRecord(v) && Array.isArray(v.sessions) && isRecord(v.summary);
}
function extractSnapshot(result: { structuredContent?: unknown } | undefined): BoardSnapshot | null {
  if (!result || !isBoardSnapshot(result.structuredContent)) return null;
  return result.structuredContent;
}
function extractSessionDetail(result: ToolCallResult): SessionDetailPayload | null {
  if (isRecord(result.structuredContent)) {
    return result.structuredContent;
  }
  const txt = result.content?.find((c) => c.type === "text");
  if (txt && typeof txt.text === "string") {
    try {
      const parsed: unknown = JSON.parse(txt.text);
      if (isRecord(parsed)) return parsed;
    } catch {
      return null;
    }
  }
  return null;
}
function extractStartVerify(result: ToolCallResult): StartVerifyResult | null {
  const sc = result.structuredContent;
  if (isRecord(sc) && typeof sc.goal_id === "string") {
    return {
      started: Boolean(sc.started),
      already_running: Boolean(sc.already_running),
      goal_id: sc.goal_id,
    };
  }
  return null;
}
function unwrapDetailSession(
  raw: ReconciledSession | SessionRecord | undefined,
): { session: SessionRecord; reconciled?: ReconciledSession } | null {
  if (!raw) return null;
  if ("session" in raw && raw.session) {
    return { session: raw.session, reconciled: raw };
  }
  if ("session_id" in raw) {
    return { session: raw };
  }
  return null;
}

interface DedupedConflict {
  key: string;
  a: ReconciledSession;
  bId: string;
  bBranch: string;
  paths: string[];
  resources: string[];
  severity: "merge_conflict" | "clean_merge" | "overlap_only";
  mergeFiles: string[];
  waived: boolean;
  waiverIds: string[];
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
        key,
        a: rs,
        bId,
        bBranch: byId.get(bId)?.session.branch || "",
        paths: c.overlap_paths ?? [],
        resources: c.overlap_resources ?? [],
        severity: c.severity ?? "overlap_only",
        mergeFiles: c.merge_conflict_files ?? [],
        waived: Boolean(c.waived),
        waiverIds: c.waiver_ids ?? [],
      });
    }
  }
  const rank: Record<string, number> = { merge_conflict: 0, clean_merge: 1, overlap_only: 2 };
  out.sort((x, y) => (rank[x.severity] ?? 9) - (rank[y.severity] ?? 9));
  return out;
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

function getFocusableElements(container: HTMLElement): HTMLElement[] {
  const selector = [
    "button:not([disabled])",
    "a[href]",
    "input:not([disabled]):not([type='hidden'])",
    "select:not([disabled])",
    "textarea:not([disabled])",
    "summary",
    "[tabindex]:not([tabindex='-1'])",
  ].join(",");
  return Array.from(container.querySelectorAll<HTMLElement>(selector)).filter(
    (node) => !node.hasAttribute("hidden") && node.getAttribute("aria-hidden") !== "true",
  );
}

export function createBoardController(options: BoardControllerOptions = {}): BoardController {
  const client: CoordClient = options.client ?? createDefaultClient();
  const pollIntervalMs = options.pollIntervalMs ?? 12000;

  let currentLocale: Locale = options.initialLocale ?? detectLocale();
  let snapshot: BoardSnapshot | null = null;
  let lastError = "";
  let selectedRepo = "";
  let repoFilterInitialized = false;
  let includeDone = false;
  let includeBlocked = false;
  let autoRefresh = true;
  let motionPaused = false;
  let heroCompact = readCompactPref();
  let showAllSessions = false;
  let showResolvedDecisions = false;
  let decisionFilter: DecisionFilter = "all";
  let focusedDecisionIndex = -1;
  let armedActionKey = "";
  let armedActionTimer: number | undefined;
  let noteComposerSession = "";
  let openInlineFormKey = "";
  let telemetryUserToggled: boolean | null = null;
  let activeTab: NarrowTab = "sessions";
  let quipOverride = "";
  let quipTimer: number | undefined;
  let refreshTimer: number | undefined;
  let tickTimer: number | undefined;
  let toastTimer: number | undefined;
  let highlightTimer: number | undefined;

  let isPolling = false;
  let isMutating = false;
  let pollSeq = 0;
  let mutationSeq = 0;
  let canMessage = false;
  let highlightedDecisionId = "";

  // Isolated Session Detail Drawer state
  let drawerSessionId = "";
  let drawerGoalId = "";
  let drawerLoading = false;
  let drawerError = "";
  let drawerDetail: SessionDetailPayload | null = null;
  let drawerFetchSeq = 0;
  let drawerTriggerEl: HTMLElement | null = null;
  let drawerTriggerKey = "";
  let drawerInlineFormKey = "";

  const expandedDetails = new Set<string>();
  const collapsedByUser = new Set<string>();
  const drafts = new Map<string, string>();
  const resolvingDecisions = new Set<string>();
  const localActiveVerifies = new Set<string>();
  const openTimelines = new Set<string>();
  const diffTimelines = new Map<string, TimelineState>();

  function t(): Messages {
    return getMessages(currentLocale);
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

  function bindDraftInput(input: HTMLInputElement, controlId: string, fallback = ""): void {
    input.id = controlId;
    input.value = drafts.get(controlId) ?? fallback;
    input.addEventListener("input", () => {
      drafts.set(controlId, input.value);
    });
  }

  function extractToolError(res: ToolCallResult): string {
    const txt = res.content?.find((c) => c.type === "text");
    return txt && typeof txt.text === "string" && txt.text ? txt.text : t().genericError;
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
    toastTimer = window.setTimeout(() => node?.classList.remove("show"), 2600);
  }

  function clearToast(): void {
    if (toastTimer) {
      window.clearTimeout(toastTimer);
      toastTimer = undefined;
    }
    const node = document.getElementById("coord-toast");
    if (node) {
      node.classList.remove("show");
      node.textContent = "";
    }
  }

  function disarmAction(shouldRender = true): void {
    if (armedActionTimer) {
      window.clearTimeout(armedActionTimer);
      armedActionTimer = undefined;
    }
    if (!armedActionKey) return;
    armedActionKey = "";
    if (shouldRender) {
      render();
      if (drawerSessionId) renderDrawer();
    }
  }

  function applyArmedButton(
    btn: HTMLButtonElement,
    actionKey: string,
    normalLabel: string,
    onExecute: () => void,
    extraTitle?: string,
  ): void {
    const isArmed = armedActionKey === actionKey;
    if (isArmed) {
      btn.textContent = t().confirmArmed;
      btn.classList.add("is-armed");
      btn.setAttribute("data-armed", "true");
      btn.setAttribute("aria-pressed", "true");
      btn.title = `${normalLabel} — ${t().confirmArmed}`;
    } else {
      btn.textContent = normalLabel;
      btn.setAttribute("aria-pressed", "false");
      if (extraTitle) btn.title = extraTitle;
    }
    btn.addEventListener("click", (ev) => {
      ev.stopPropagation();
      if (armedActionKey === actionKey) {
        disarmAction(false);
        onExecute();
        return;
      }
      if (armedActionTimer) window.clearTimeout(armedActionTimer);
      armedActionKey = actionKey;
      armedActionTimer = window.setTimeout(() => disarmAction(true), 4000);
      render();
      if (drawerSessionId) renderDrawer();
    });
  }

  function handleDocumentClick(ev: MouseEvent): void {
    if (!armedActionKey) return;
    const target = ev.target;
    if (target instanceof Element && target.closest('[data-armed="true"]')) {
      return;
    }
    disarmAction(true);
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

  function renderStatusOnly(): void {
    const btn = document.getElementById("refresh-btn");
    if (btn instanceof HTMLButtonElement) {
      btn.disabled = isMutating;
    }
  }

  function syncActiveVerifiesFromSnapshot(snap: BoardSnapshot): void {
    if (Array.isArray(snap.active_verifies)) {
      localActiveVerifies.clear();
      for (const gid of snap.active_verifies) localActiveVerifies.add(gid);
    }
  }

  function applySnapshot(next: BoardSnapshot): void {
    snapshot = next;
    if (!repoFilterInitialized) {
      selectedRepo = next.filter_repo ?? "";
      repoFilterInitialized = true;
    }
    syncActiveVerifiesFromSnapshot(next);
  }

  async function pollOnce(): Promise<void> {
    if (isPolling) return;
    isPolling = true;
    const seq = ++pollSeq;
    const mutAtStart = mutationSeq;
    try {
      const res = await client.callServerTool({
        name: "coord_app_snapshot",
        arguments: { repo_root: selectedRepo, include_done: includeDone },
      });
      if (seq !== pollSeq || mutationSeq !== mutAtStart) {
        return;
      }
      if (res.isError) {
        lastError = extractToolError(res);
      } else {
        const next = extractSnapshot(res);
        if (next) {
          applySnapshot(next);
          lastError = "";
        }
      }
    } catch (err) {
      if (seq === pollSeq && mutationSeq === mutAtStart) {
        lastError = err instanceof Error ? err.message : String(err);
      }
    } finally {
      isPolling = false;
      if (seq === pollSeq && mutationSeq === mutAtStart) {
        render();
      }
    }
  }

  async function callMutationTool(
    toolName: string,
    args: Record<string, unknown>,
    opts?: { toast?: string; refreshDrawer?: boolean; wakeupToast?: boolean },
  ): Promise<boolean> {
    mutationSeq += 1;
    pollSeq += 1;
    isMutating = true;
    renderStatusOnly();
    let ok = false;
    try {
      const res = await client.callServerTool({ name: toolName, arguments: args });
      mutationSeq += 1;
      pollSeq += 1;
      if (res.isError) {
        lastError = extractToolError(res);
        showToast(lastError);
      } else {
        const next = extractSnapshot(res);
        if (next) {
          applySnapshot(next);
        }
        lastError = "";
        ok = true;
        const msgText = opts?.wakeupToast
          ? formatActionToastWithWakeup(opts.toast ?? "", next?.last_action_wakeup, t())
          : opts?.toast ?? "";
        if (msgText) showToast(msgText);
      }
    } catch (err) {
      lastError = err instanceof Error ? err.message : String(err);
      showToast(lastError);
    } finally {
      isMutating = false;
      render();
      if (ok && drawerSessionId && opts?.refreshDrawer !== false) {
        void fetchSessionDetail(drawerSessionId, drawerGoalId, { silent: true });
      }
    }
    return ok;
  }

  async function fetchSessionDetail(
    sessionId: string,
    goalId = "",
    opts?: { silent?: boolean },
  ): Promise<void> {
    const seq = ++drawerFetchSeq;
    if (!opts?.silent) {
      drawerLoading = true;
      drawerError = "";
      renderDrawer();
    }
    try {
      const args: Record<string, unknown> = { session_id: sessionId };
      if (goalId) args.goal_id = goalId;
      const res = await client.callServerTool({
        name: "coord_app_session_detail",
        arguments: args,
      });
      if (seq !== drawerFetchSeq || drawerSessionId !== sessionId) return;
      if (res.isError) {
        drawerError = extractToolError(res);
      } else {
        const detail = extractSessionDetail(res);
        if (detail) {
          drawerDetail = detail;
          if (detail.verify_running) {
            for (const [gid, running] of Object.entries(detail.verify_running)) {
              if (running) localActiveVerifies.add(gid);
              else localActiveVerifies.delete(gid);
            }
          }
          drawerError = "";
        } else {
          drawerError = t().genericError;
        }
      }
    } catch (err) {
      if (seq !== drawerFetchSeq || drawerSessionId !== sessionId) return;
      drawerError = err instanceof Error ? err.message : String(err);
    } finally {
      if (seq === drawerFetchSeq && drawerSessionId === sessionId) {
        drawerLoading = false;
        renderDrawer();
      }
    }
  }

  async function openDrawer(
    sessionId: string,
    goalId = "",
    triggerEl?: HTMLElement | null,
  ): Promise<void> {
    if (!sessionId) return;
    const active = triggerEl ?? (document.activeElement instanceof HTMLElement ? document.activeElement : null);
    if (!drawerSessionId) {
      drawerTriggerEl = active;
      drawerTriggerKey = active?.getAttribute("data-trigger-key") ?? "";
    }
    drawerSessionId = sessionId;
    drawerGoalId = goalId;
    drawerDetail = null;
    drawerError = "";
    drawerInlineFormKey = "";
    drawerLoading = true;
    renderDrawer(true);
    await fetchSessionDetail(sessionId, goalId);
  }

  function closeDrawer(restoreFocus = true): void {
    const prevTrigger = drawerTriggerEl;
    const prevKey = drawerTriggerKey;
    drawerSessionId = "";
    drawerGoalId = "";
    drawerDetail = null;
    drawerError = "";
    drawerLoading = false;
    drawerInlineFormKey = "";
    drawerTriggerEl = null;
    drawerTriggerKey = "";
    const host = document.getElementById("session-drawer");
    if (host) {
      host.hidden = true;
      host.replaceChildren();
    }
    if (restoreFocus) {
      if (prevTrigger && prevTrigger.isConnected) {
        prevTrigger.focus();
      } else if (prevKey) {
        const escaped = typeof CSS !== "undefined" && typeof CSS.escape === "function"
          ? CSS.escape(prevKey)
          : prevKey.replace(/"/g, '\\"');
        const fallback = document.querySelector<HTMLElement>(`[data-trigger-key="${escaped}"]`);
        fallback?.focus();
      }
    }
  }

  function focusDecisionCardByIndex(nextIdx: number): void {
    const cards = Array.from(document.querySelectorAll<HTMLElement>("#section-decisions .decision-card"));
    if (cards.length === 0) {
      focusedDecisionIndex = -1;
      return;
    }
    const clamped = Math.max(0, Math.min(nextIdx, cards.length - 1));
    focusedDecisionIndex = clamped;
    cards.forEach((c, idx) => {
      if (idx === clamped) {
        c.classList.add("kb-focused");
        c.tabIndex = -1;
        c.focus();
        c.scrollIntoView({ block: "nearest", behavior: motionPaused ? "auto" : "smooth" });
      } else {
        c.classList.remove("kb-focused");
      }
    });
  }

  function handleDocumentKeydown(ev: KeyboardEvent): void {
    if (drawerSessionId) {
      const host = document.getElementById("session-drawer");
      if (!host || host.hidden) return;
      if (ev.key === "Escape") {
        ev.preventDefault();
        if (armedActionKey) disarmAction(false);
        closeDrawer(true);
        return;
      }
      if (ev.key === "Tab") {
        const panel = host.querySelector<HTMLElement>(".drawer-panel");
        if (!panel) return;
        const focusables = getFocusableElements(panel);
        if (focusables.length === 0) return;
        const first = focusables[0];
        const last = focusables[focusables.length - 1];
        const active = document.activeElement;
        if (ev.shiftKey) {
          if (active === first || !panel.contains(active)) {
            ev.preventDefault();
            last.focus();
          }
        } else if (active === last || !panel.contains(active)) {
          ev.preventDefault();
          first.focus();
        }
      }
      return;
    }

    if (ev.key === "Escape") {
      if (armedActionKey) {
        ev.preventDefault();
        disarmAction(true);
        return;
      }
      if (focusedDecisionIndex >= 0) {
        focusedDecisionIndex = -1;
        document.querySelectorAll("#section-decisions .decision-card.kb-focused").forEach((c) => {
          c.classList.remove("kb-focused");
        });
      }
      return;
    }

    if (ev.ctrlKey || ev.metaKey || ev.altKey || isEditableTarget(ev.target)) {
      return;
    }

    const key = ev.key.toLowerCase();
    if (key === "r") {
      ev.preventDefault();
      void callMutationTool(
        "coord_app_snapshot",
        { repo_root: selectedRepo, include_done: includeDone },
        { refreshDrawer: false },
      );
      return;
    }
    if (key === "g") {
      ev.preventDefault();
      document.getElementById("section-decisions")?.scrollIntoView({
        block: "start",
        behavior: motionPaused ? "auto" : "smooth",
      });
      focusDecisionCardByIndex(0);
      return;
    }
    if (key === "j") {
      ev.preventDefault();
      focusDecisionCardByIndex(focusedDecisionIndex < 0 ? 0 : focusedDecisionIndex + 1);
      return;
    }
    if (key === "k") {
      ev.preventDefault();
      focusDecisionCardByIndex(focusedDecisionIndex <= 0 ? 0 : focusedDecisionIndex - 1);
    }
  }

  function decisionBusyKeys(d: BoardDecisionCard): string[] {
    const keys = [d.decision_id];
    if (d.goal_id && d.obligation_id) keys.push(`tk-obl:${d.goal_id}:${d.obligation_id}`);
    if (d.goal_id && d.defect_id) keys.push(`tk-def:${d.goal_id}:${d.defect_id}`);
    if (d.thread_id) keys.push(`thread:${d.thread_id}`);
    return keys;
  }

  function isDecisionBusy(keys: string[]): boolean {
    return keys.some((k) => resolvingDecisions.has(k));
  }

  function markBusy(keys: string[], busy: boolean): void {
    for (const k of keys) {
      if (busy) resolvingDecisions.add(k);
      else resolvingDecisions.delete(k);
    }
    render();
    if (drawerSessionId) renderDrawer();
  }

  async function setKillSwitch(level: 1 | 2 | 3, reason: string): Promise<void> {
    mutationSeq += 1;
    pollSeq += 1;
    isMutating = true;
    renderStatusOnly();
    try {
      const res = await client.callServerTool({
        name: "coord_app_set_kill_switch",
        arguments: { level, reason, repo_root: selectedRepo, include_done: includeDone },
      });
      mutationSeq += 1;
      pollSeq += 1;
      if (res.isError) {
        lastError = extractToolError(res);
        showToast(lastError);
      } else {
        const next = extractSnapshot(res);
        if (next) {
          applySnapshot(next);
        } else if (snapshot && isRecord(res.structuredContent)) {
          const sc = res.structuredContent;
          if (isRecord(sc.kill_switch) && typeof sc.kill_switch.level === "number") {
            snapshot.kill_switch = {
              level: sc.kill_switch.level,
              kill_epoch: typeof sc.kill_switch.kill_epoch === "number" ? sc.kill_switch.kill_epoch : 0,
              safe_halt: Boolean(sc.kill_switch.safe_halt),
              reason: typeof sc.kill_switch.reason === "string" ? sc.kill_switch.reason : undefined,
              updated_by: typeof sc.kill_switch.updated_by === "string" ? sc.kill_switch.updated_by : undefined,
              updated_at: typeof sc.kill_switch.updated_at === "string" ? sc.kill_switch.updated_at : new Date().toISOString(),
            };
          } else if (typeof sc.level === "number") {
            snapshot.kill_switch = {
              level: sc.level,
              kill_epoch: typeof sc.kill_epoch === "number" ? sc.kill_epoch : 0,
              safe_halt: Boolean(sc.safe_halt),
              reason: typeof sc.reason === "string" ? sc.reason : undefined,
              updated_by: typeof sc.updated_by === "string" ? sc.updated_by : undefined,
              updated_at: typeof sc.updated_at === "string" ? sc.updated_at : new Date().toISOString(),
            };
          }
        }
        lastError = "";
        showToast(t().ksUpdatedToast(killSwitchLabel(level, false, t())));
      }
    } catch (err) {
      lastError = err instanceof Error ? err.message : String(err);
      showToast(lastError);
    } finally {
      isMutating = false;
      render();
    }
  }

  async function refreshBudgets(): Promise<void> {
    mutationSeq += 1;
    pollSeq += 1;
    try {
      const res = await client.callServerTool({
        name: "coord_app_budget_status",
        arguments: {},
      });
      if (res.isError) {
        lastError = extractToolError(res);
        showToast(lastError);
        render();
        return;
      }
      const next = extractSnapshot(res);
      if (next) {
        snapshot = next;
      } else if (snapshot && isRecord(res.structuredContent) && Array.isArray(res.structuredContent.budgets)) {
        snapshot.budgets = res.structuredContent.budgets;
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

  async function resolvePolicyDecision(
    d: BoardDecisionCard,
    verdict: "approved" | "rejected" | "downgraded",
  ): Promise<void> {
    const keys = decisionBusyKeys(d);
    if (isDecisionBusy(keys)) return;
    markBusy(keys, true);
    mutationSeq += 1;
    pollSeq += 1;
    const noteKey = `decision-note-${d.decision_id}`;
    const note = (drafts.get(noteKey) ?? "").trim();
    const args: Record<string, unknown> = {
      decision_id: d.decision_id,
      verdict,
      repo_root: selectedRepo,
      include_done: includeDone,
    };
    if (d.diff_tree_hash) args.expected_diff_tree_hash = d.diff_tree_hash;
    if (note) args.note = note;
    try {
      const res = await client.callServerTool({
        name: "coord_app_resolve_decision",
        arguments: args,
      });
      mutationSeq += 1;
      pollSeq += 1;
      if (res.isError) {
        lastError = extractToolError(res);
        showToast(lastError);
      } else {
        const next = extractSnapshot(res);
        if (next) {
          applySnapshot(next);
        } else {
          d.status = verdict;
          if (note) d.note = note;
        }
        drafts.delete(noteKey);
        if (openInlineFormKey === noteKey) openInlineFormKey = "";
        if (drawerInlineFormKey === noteKey) drawerInlineFormKey = "";
        lastError = "";
        const baseMsg = t().decResolvedToast(t().decStatusLabels[verdict] ?? verdict);
        showToast(formatActionToastWithWakeup(baseMsg, next?.last_action_wakeup, t()));
        if (drawerSessionId) void fetchSessionDetail(drawerSessionId, drawerGoalId, { silent: true });
      }
    } catch (err) {
      lastError = err instanceof Error ? err.message : String(err);
      showToast(lastError);
    } finally {
      markBusy(keys, false);
    }
  }

  async function approveObligationAction(params: {
    goalId: string;
    obligationId: string;
    expectedSnapshotId: string;
    expectedContractHash?: string;
    summary: string;
    decisionId?: string;
    draftKey?: string;
  }): Promise<boolean> {
    const keys = [`tk-obl:${params.goalId}:${params.obligationId}`];
    if (params.decisionId) keys.push(params.decisionId);
    for (const dec of snapshot?.decisions ?? []) {
      if (dec.goal_id === params.goalId && dec.obligation_id === params.obligationId) {
        keys.push(dec.decision_id);
      }
    }
    if (isDecisionBusy(keys)) return false;
    markBusy(keys, true);
    mutationSeq += 1;
    pollSeq += 1;
    let ok = false;
    try {
      const args: Record<string, unknown> = {
        goal_id: params.goalId,
        obligation_id: params.obligationId,
        expected_snapshot_id: params.expectedSnapshotId,
        repo_root: selectedRepo,
        include_done: includeDone,
      };
      if (params.expectedContractHash) args.expected_contract_hash = params.expectedContractHash;
      if (params.summary.trim()) args.summary = params.summary.trim();
      const res = await client.callServerTool({
        name: "coord_app_approve_obligation",
        arguments: args,
      });
      mutationSeq += 1;
      pollSeq += 1;
      if (res.isError) {
        lastError = extractToolError(res);
        showToast(lastError);
      } else {
        const next = extractSnapshot(res);
        if (next) {
          applySnapshot(next);
        }
        if (params.draftKey) drafts.delete(params.draftKey);
        openInlineFormKey = "";
        drawerInlineFormKey = "";
        lastError = "";
        ok = true;
        const baseMsg = t().drawerOblApprovedToast(params.obligationId);
        showToast(formatActionToastWithWakeup(baseMsg, next?.last_action_wakeup, t()));
        if (drawerSessionId) void fetchSessionDetail(drawerSessionId, drawerGoalId, { silent: true });
      }
    } catch (err) {
      lastError = err instanceof Error ? err.message : String(err);
      showToast(lastError);
    } finally {
      markBusy(keys, false);
    }
    return ok;
  }

  async function approveGoalBatchAction(params: {
    goalId: string;
    expectedSnapshotId: string;
    expectedContractHash?: string;
    count: number;
  }): Promise<boolean> {
    const keys = [`tk-batch:${params.goalId}`];
    for (const dec of snapshot?.decisions ?? []) {
      if (dec.goal_id === params.goalId && dec.source === "traceknot_obligation") {
        keys.push(dec.decision_id);
        if (dec.obligation_id) keys.push(`tk-obl:${params.goalId}:${dec.obligation_id}`);
      }
    }
    if (isDecisionBusy(keys)) return false;
    markBusy(keys, true);
    mutationSeq += 1;
    pollSeq += 1;
    let ok = false;
    try {
      const args: Record<string, unknown> = {
        goal_id: params.goalId,
        expected_snapshot_id: params.expectedSnapshotId,
        repo_root: selectedRepo,
        include_done: includeDone,
      };
      if (params.expectedContractHash) args.expected_contract_hash = params.expectedContractHash;
      const res = await client.callServerTool({
        name: "coord_app_approve_goal_batch",
        arguments: args,
      });
      mutationSeq += 1;
      pollSeq += 1;
      if (res.isError) {
        lastError = extractToolError(res);
        showToast(lastError);
      } else {
        const next = extractSnapshot(res);
        if (next) {
          applySnapshot(next);
        }
        openInlineFormKey = "";
        drawerInlineFormKey = "";
        lastError = "";
        ok = true;
        const baseMsg = t().drawerGoalBatchApprovedToast(params.count, shortID(params.goalId));
        showToast(formatActionToastWithWakeup(baseMsg, next?.last_action_wakeup, t()));
        if (drawerSessionId) void fetchSessionDetail(drawerSessionId, drawerGoalId, { silent: true });
      }
    } catch (err) {
      lastError = err instanceof Error ? err.message : String(err);
      showToast(lastError);
    } finally {
      markBusy(keys, false);
    }
    return ok;
  }

  async function acceptRiskAction(params: {
    goalId: string;
    targetId: string;
    reason: string;
    mitigation: string;
    ttlHours?: number;
    decisionId?: string;
    draftKeys?: string[];
  }): Promise<boolean> {
    const keys = [`tk-def:${params.goalId}:${params.targetId}`];
    if (params.decisionId) keys.push(params.decisionId);
    for (const dec of snapshot?.decisions ?? []) {
      if (dec.goal_id === params.goalId && dec.defect_id === params.targetId) {
        keys.push(dec.decision_id);
      }
    }
    if (isDecisionBusy(keys)) return false;
    markBusy(keys, true);
    mutationSeq += 1;
    pollSeq += 1;
    let ok = false;
    try {
      const args: Record<string, unknown> = {
        goal_id: params.goalId,
        target_id: params.targetId,
        reason: params.reason.trim(),
        mitigation: params.mitigation.trim(),
        repo_root: selectedRepo,
        include_done: includeDone,
      };
      if (params.ttlHours && Number.isFinite(params.ttlHours) && params.ttlHours > 0) {
        args.ttl_hours = params.ttlHours;
      }
      const res = await client.callServerTool({
        name: "coord_app_accept_risk",
        arguments: args,
      });
      mutationSeq += 1;
      pollSeq += 1;
      if (res.isError) {
        lastError = extractToolError(res);
        showToast(lastError);
      } else {
        const next = extractSnapshot(res);
        if (next) {
          applySnapshot(next);
        }
        for (const k of params.draftKeys ?? []) drafts.delete(k);
        openInlineFormKey = "";
        drawerInlineFormKey = "";
        lastError = "";
        ok = true;
        const baseMsg = t().drawerRiskAcceptedToast(params.targetId);
        showToast(formatActionToastWithWakeup(baseMsg, next?.last_action_wakeup, t()));
        if (drawerSessionId) void fetchSessionDetail(drawerSessionId, drawerGoalId, { silent: true });
      }
    } catch (err) {
      lastError = err instanceof Error ? err.message : String(err);
      showToast(lastError);
    } finally {
      markBusy(keys, false);
    }
    return ok;
  }

  async function startVerifyAction(goalId: string, worktreePath?: string): Promise<void> {
    if (localActiveVerifies.has(goalId)) {
      showToast(t().drawerVerifyAlreadyRunningToast(shortID(goalId)));
      return;
    }
    localActiveVerifies.add(goalId);
    render();
    if (drawerSessionId) renderDrawer();
    mutationSeq += 1;
    pollSeq += 1;
    try {
      const args: Record<string, unknown> = {
        goal_id: goalId,
        repo_root: selectedRepo,
        include_done: includeDone,
      };
      if (worktreePath) args.worktree_path = worktreePath;
      const res = await client.callServerTool({
        name: "coord_app_start_verify",
        arguments: args,
      });
      if (res.isError) {
        localActiveVerifies.delete(goalId);
        lastError = extractToolError(res);
        showToast(lastError);
      } else {
        const out = extractStartVerify(res);
        if (out?.already_running) {
          showToast(t().drawerVerifyAlreadyRunningToast(shortID(goalId)));
        } else {
          showToast(t().drawerVerifyStartedToast(shortID(goalId)));
        }
        lastError = "";
      }
    } catch (err) {
      localActiveVerifies.delete(goalId);
      lastError = err instanceof Error ? err.message : String(err);
      showToast(lastError);
    } finally {
      render();
      if (drawerSessionId) renderDrawer();
    }
  }

  async function resolveThreadAction(
    threadId: string,
    resolution: "agreed" | "expired",
    note: string,
    decisionId?: string,
    draftKey?: string,
  ): Promise<void> {
    const keys = [`thread:${threadId}`];
    if (decisionId) keys.push(decisionId);
    for (const dec of snapshot?.decisions ?? []) {
      if (dec.thread_id === threadId) keys.push(dec.decision_id);
    }
    if (isDecisionBusy(keys)) return;
    markBusy(keys, true);
    mutationSeq += 1;
    pollSeq += 1;
    try {
      const args: Record<string, unknown> = {
        thread_id: threadId,
        resolution,
        repo_root: selectedRepo,
        include_done: includeDone,
      };
      if (note.trim()) args.note = note.trim();
      const res = await client.callServerTool({
        name: "coord_app_resolve_thread",
        arguments: args,
      });
      mutationSeq += 1;
      pollSeq += 1;
      if (res.isError) {
        lastError = extractToolError(res);
        showToast(lastError);
      } else {
        const next = extractSnapshot(res);
        if (next) {
          applySnapshot(next);
        }
        if (draftKey) drafts.delete(draftKey);
        lastError = "";
        const baseMsg = t().threadResolvedToast(t().threadLabels[resolution] ?? resolution);
        showToast(formatActionToastWithWakeup(baseMsg, next?.last_action_wakeup, t()));
        if (drawerSessionId) void fetchSessionDetail(drawerSessionId, drawerGoalId, { silent: true });
      }
    } catch (err) {
      lastError = err instanceof Error ? err.message : String(err);
      showToast(lastError);
    } finally {
      markBusy(keys, false);
    }
  }

  function extractTimelineFrames(payload: unknown): unknown[] {
    if (Array.isArray(payload)) return payload;
    if (isRecord(payload)) {
      for (const key of ["frames", "timeline", "checkpoints", "events", "entries", "steps"]) {
        const val = payload[key];
        if (Array.isArray(val)) return val;
      }
    }
    return [];
  }

  async function toggleDiffTimeline(jobId: string): Promise<void> {
    if (openTimelines.has(jobId)) {
      openTimelines.delete(jobId);
      render();
      if (drawerSessionId) renderDrawer();
      return;
    }
    openTimelines.add(jobId);
    diffTimelines.set(jobId, { loading: true, error: "", frames: [], raw: null, index: 0 });
    render();
    if (drawerSessionId) renderDrawer();
    try {
      const res = await client.callServerTool({
        name: "coord_app_diff_timeline",
        arguments: { job_id: jobId },
      });
      if (res.isError) {
        diffTimelines.set(jobId, { loading: false, error: extractToolError(res), frames: [], raw: null, index: 0 });
      } else {
        let payload: unknown = res.structuredContent;
        if (payload === undefined) {
          const txt = res.content?.find((c) => c.type === "text");
          if (txt && typeof txt.text === "string") {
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
    if (drawerSessionId) renderDrawer();
  }

  async function copyHash(hash: string): Promise<void> {
    try {
      await navigator.clipboard.writeText(hash);
      showToast(t().copiedHashToast(shortHash(hash)));
    } catch {
      showToast(hash);
    }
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
      const res = await client.callServerTool({
        name: "coord_app_open_editor",
        arguments: { repo_root: repoRoot, worktree_path: wtPath, rel_path: "" },
      });
      if (!res.isError && isRecord(res.structuredContent)) {
        const editor = typeof res.structuredContent.editor === "string" ? res.structuredContent.editor : "editor";
        const target = typeof res.structuredContent.target === "string" ? res.structuredContent.target : wtPath;
        showToast(t().openEditorOk(editor, target));
        return;
      }
      showToast(extractToolError(res) || t().openEditorFail);
    } catch (err) {
      showToast(err instanceof Error ? err.message : t().openEditorFail);
    }
  }

  async function openFileOrCopy(repoRoot: string, wtPath: string, relPath: string): Promise<void> {
    try {
      const res = await client.callServerTool({
        name: "coord_app_open_editor",
        arguments: { repo_root: repoRoot, worktree_path: wtPath, rel_path: relPath },
      });
      if (!res.isError && isRecord(res.structuredContent)) {
        const editor = typeof res.structuredContent.editor === "string" ? res.structuredContent.editor : "editor";
        showToast(t().openEditorOk(editor, relPath));
        return;
      }
    } catch {
      // Fall through.
    }

    const base = (wtPath || repoRoot).replace(/\/+$/, "");
    const full = base ? `${base}/${relPath}` : relPath;
    if (full.startsWith("/") && client.openAuxFile) {
      try {
        const opened = await client.openAuxFile(`file://${encodeURI(full)}`);
        if (opened) {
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
      await client.sendMessage({ role: "user", content: [{ type: "text", text }] });
      showToast(t().sentMsgToast);
    } catch (err) {
      lastError = err instanceof Error ? err.message : String(err);
      render();
    }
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

  function renderSecretHeuristicEvidence(evidence: unknown, msg: Messages): HTMLElement {
    const wrap = el("div", "decision-evidence secret-heuristic-meta");
    if (!isRecord(evidence)) {
      wrap.appendChild(el("span", "summary-note", msg.decNoEvidence));
      return wrap;
    }
    const file = typeof evidence.file === "string" ? evidence.file.trim() : "";
    const lineRaw = evidence.line;
    const lineNum = typeof lineRaw === "number" && Number.isFinite(lineRaw) && lineRaw > 0
      ? String(Math.trunc(lineRaw))
      : typeof lineRaw === "string" && lineRaw.trim() !== "" && lineRaw.trim() !== "0"
        ? lineRaw.trim()
        : "";
    const location = file ? (lineNum ? `${file}:${lineNum}` : file) : "";
    const rule = typeof evidence.rule === "string" ? evidence.rule.trim() : "";
    const action = typeof evidence.action === "string" ? evidence.action.trim() : "";

    const list = el("div", "evidence-kv-list");
    if (location) {
      const row = el("div", "evidence-kv");
      row.appendChild(el("span", "evidence-key", msg.decSecretLocation));
      row.appendChild(el("span", "evidence-val secret-meta-location", location));
      list.appendChild(row);
    }
    if (rule) {
      const row = el("div", "evidence-kv");
      row.appendChild(el("span", "evidence-key", msg.decSecretRule));
      row.appendChild(el("span", "evidence-val secret-meta-rule", rule));
      list.appendChild(row);
    }
    if (action) {
      const row = el("div", "evidence-kv");
      row.appendChild(el("span", "evidence-key", "action"));
      row.appendChild(el("span", "evidence-val", action));
      list.appendChild(row);
    }
    if (list.childElementCount === 0) {
      wrap.appendChild(el("span", "summary-note", msg.decNoEvidence));
      return wrap;
    }
    wrap.appendChild(list);
    return wrap;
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
    if (isRecord(evidence)) {
      const entries = Object.entries(evidence);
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

  function buildTimelineFrameCard(frame: unknown): HTMLElement {
    const card = el("div", "timeline-frame-card");
    if (!isRecord(frame)) {
      card.appendChild(el("pre", "round-payload", String(frame ?? "")));
      return card;
    }
    const head = el("div", "card-row");
    const tg = el("div", "card-title-group");
    const label = String(frame.kind ?? frame.state ?? frame.health_state ?? frame.event ?? frame.label ?? frame.step ?? "frame");
    tg.appendChild(el("span", "badge sky", label));
    const sha = typeof frame.git_head_sha === "string" ? frame.git_head_sha
      : typeof frame.shadow_tree_sha === "string" ? frame.shadow_tree_sha
      : typeof frame.head_sha === "string" ? frame.head_sha
      : typeof frame.tree_oid === "string" ? frame.tree_oid
      : "";
    if (sha) tg.appendChild(el("span", "sid-badge", shortHash(sha)));
    head.appendChild(tg);
    const ts = typeof frame.created_at === "string" ? frame.created_at : typeof frame.timestamp === "string" ? frame.timestamp : "";
    if (ts) head.appendChild(el("span", "brand-sub", formatClock(ts)));
    card.appendChild(head);

    const summary = typeof frame.summary === "string" ? frame.summary
      : typeof frame.detail === "string" ? frame.detail
      : typeof frame.trigger_tool === "string" ? frame.trigger_tool
      : "";
    if (summary) card.appendChild(el("p", "summary-note", summary));

    const body = typeof frame.diff === "string" ? frame.diff : typeof frame.patch === "string" ? frame.patch : "";
    const pre = el("pre", "round-payload");
    if (body) {
      pre.textContent = body;
    } else {
      try {
        pre.textContent = JSON.stringify(frame, null, 2);
      } catch {
        pre.textContent = String(frame);
      }
    }
    card.appendChild(pre);
    return card;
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
      if (drawerSessionId) renderDrawer();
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
      if (drawerSessionId) renderDrawer();
    });
    controls.appendChild(nextBtn);

    controls.appendChild(el("span", "timeline-counter", msg.decTimelineFrame(clampedIdx + 1, total)));
    panel.appendChild(controls);

    const frameSlot = el("div", "timeline-frame-slot");
    frameSlot.appendChild(buildTimelineFrameCard(state.frames[clampedIdx]));
    panel.appendChild(frameSlot);
    return panel;
  }

  function buildAcceptRiskForm(opts: {
    goalId: string;
    targetId: string;
    decisionId?: string;
    onCancel: () => void;
    msg: Messages;
    busy: boolean;
  }): HTMLElement {
    const { goalId, targetId, decisionId, onCancel, msg, busy } = opts;
    const keyBase = `${goalId}:${targetId}`;
    const reasonKey = `risk-reason-${keyBase}`;
    const mitigationKey = `risk-mitigation-${keyBase}`;
    const ttlKey = `risk-ttl-${keyBase}`;

    const form = el("form", "inline-form");
    const reasonInput = el("input", "note-input");
    reasonInput.type = "text";
    reasonInput.required = true;
    reasonInput.placeholder = msg.drawerRiskReasonPlaceholder;
    reasonInput.setAttribute("aria-label", msg.drawerRiskReasonPlaceholder);
    bindDraftInput(reasonInput, reasonKey);

    const mitigationInput = el("input", "note-input");
    mitigationInput.type = "text";
    mitigationInput.required = true;
    mitigationInput.placeholder = msg.drawerRiskMitigationPlaceholder;
    mitigationInput.setAttribute("aria-label", msg.drawerRiskMitigationPlaceholder);
    bindDraftInput(mitigationInput, mitigationKey);

    const row = el("div", "inline-form-row");
    const ttlLbl = el("label", "field-label");
    ttlLbl.appendChild(document.createTextNode(msg.drawerRiskTtlLabel));
    const ttlInput = el("input", "ttl-input");
    ttlInput.type = "number";
    ttlInput.min = "1";
    ttlInput.max = "720";
    ttlInput.setAttribute("aria-label", msg.drawerRiskTtlLabel);
    bindDraftInput(ttlInput, ttlKey, "24");
    ttlLbl.appendChild(ttlInput);
    row.appendChild(ttlLbl);

    const acts = el("div", "inline-form-actions");
    const submitBtn = el("button", "btn-amber", msg.drawerConfirmAcceptRisk);
    submitBtn.type = "submit";
    submitBtn.disabled = busy;
    const cancelBtn = el("button", "btn-ghost", msg.cancelBtn);
    cancelBtn.type = "button";
    cancelBtn.addEventListener("click", onCancel);
    acts.appendChild(submitBtn);
    acts.appendChild(cancelBtn);
    row.appendChild(acts);

    form.appendChild(reasonInput);
    form.appendChild(mitigationInput);
    form.appendChild(row);

    form.addEventListener("submit", (ev) => {
      ev.preventDefault();
      const reason = reasonInput.value.trim();
      const mitigation = mitigationInput.value.trim();
      if (!reason || !mitigation) return;
      const ttlHours = Number(ttlInput.value) || 24;
      void acceptRiskAction({
        goalId,
        targetId,
        reason,
        mitigation,
        ttlHours,
        decisionId,
        draftKeys: [reasonKey, mitigationKey, ttlKey],
      });
    });

    return form;
  }

  function renderDecisionCard(
    d: BoardDecisionCard,
    msg: Messages,
    inDrawer: boolean,
    priorCount = 0,
  ): HTMLElement {
    const source: DecisionSource = d.source ?? "policy";
    const isPending = d.status === "pending";
    const isL3 = (d.tier || "").toUpperCase() === "L3";
    const isSecretHeuristic = d.kind === "L3_SECRET_HEURISTIC_APPROVAL";
    const isHighlighted = !inDrawer && highlightedDecisionId === d.decision_id;
    const baseCardCls = !isPending
      ? "card decision-card is-resolved"
      : isL3
        ? "card decision-card is-l3"
        : "card decision-card";
    const cardCls = isSecretHeuristic ? `${baseCardCls} is-secret-heuristic` : baseCardCls;
    const card = el("article", isHighlighted ? `${cardCls} is-highlighted` : cardCls);
    if (!inDrawer) card.id = `decision-card-${d.decision_id}`;
    card.setAttribute("data-decision-id", d.decision_id);
    card.setAttribute("data-decision-source", source);
    card.setAttribute("data-decision-kind", d.kind);

    const keys = decisionBusyKeys(d);
    const busy = isDecisionBusy(keys);
    const activeFormKey = inDrawer ? drawerInlineFormKey : openInlineFormKey;
    const setActiveFormKey = (nextKey: string) => {
      if (inDrawer) {
        drawerInlineFormKey = nextKey;
        renderDrawer();
      } else {
        openInlineFormKey = nextKey;
        render();
      }
    };

    const top = el("div", "card-row");
    const tg = el("div", "card-title-group");
    if (inDrawer) {
      tg.appendChild(el("span", "meta-tag", msg.decLinkedBadge(shortID(d.decision_id))));
    }
    const tierTone = isL3 ? "coral" : "amber";
    tg.appendChild(el("span", `badge ${tierTone}`, d.tier || "L2"));
    const sourceLabel = msg.decSourceLabels[source] ?? source;
    const sourceTone =
      source === "traceknot_obligation" ? "mint" :
      source === "traceknot_defect" ? "coral" :
      source === "coord_thread" ? "lav" : "neutral";
    tg.appendChild(el("span", `badge ${sourceTone}`, sourceLabel));

    const kindLabel = msg.decKindLabels[d.kind] ?? d.kind;
    const kindTone =
      isSecretHeuristic ? "amber" :
      d.kind === "CONSTITUTION_AMENDMENT" || d.kind === "BUDGET_OR_LOOP_BREACH" ? "lav" :
      isL3 ? "coral" : "sky";
    const kindBadge = el("span", `badge ${kindTone}${isSecretHeuristic ? " secret-heuristic-badge" : ""}`, kindLabel);
    tg.appendChild(kindBadge);
    if (isSecretHeuristic) {
      tg.appendChild(el("span", "meta-tag", msg.decSecretOneShot));
    }

    const allKnownRepos = snapshot?.repos ?? [];
    const repoShort = d.repo_uid
      ? formatRepoDisplayName(d.repo_uid, allKnownRepos)
      : d.repo_name || "";
    if (repoShort) {
      const rBadge = el("span", "badge neutral repo-badge", repoShort);
      if (d.repo_uid) rBadge.title = d.repo_uid;
      tg.appendChild(rBadge);
    }

    if (d.hit_count && d.hit_count > 1) {
      tg.appendChild(el("span", "badge amber hit-count-badge", msg.decHitCount(d.hit_count)));
    }

    if (!isPending) {
      const sTone =
        d.status === "approved" || d.status === "consumed" ? "mint" :
        d.status === "rejected" ? "coral" : "amber";
      tg.appendChild(el("span", `badge ${sTone}`, msg.decStatusLabels[d.status] ?? d.status));
      if (priorCount > 0) {
        tg.appendChild(el("span", "meta-tag prior-count-badge", msg.decPriorCount(priorCount)));
      }
    }
    top.appendChild(tg);

    const topRight = el("div", "controls");
    if (isPending && d.expires_at) {
      const cd = el("span", "meta-tag is-wait countdown", formatCountdown(d.expires_at));
      cd.setAttribute("data-expires-at", d.expires_at);
      topRight.appendChild(cd);
    }
    topRight.appendChild(el("span", "brand-sub", formatRelative(d.updated_at || d.created_at)));
    top.appendChild(topRight);
    card.appendChild(top);

    card.appendChild(el("h3", "decision-title", decisionDisplayTitle(d, msg)));

    const meta = el("div", "meta-row");
    if (d.session_id) {
      const sBtn = el("button", "hash-chip", `sess:${shortID(d.session_id)}`);
      sBtn.type = "button";
      sBtn.title = msg.copyLinkTitle(d.session_id);
      sBtn.addEventListener("click", () => void copyConversationLink(d.session_id!));
      meta.appendChild(sBtn);
    }
    if (d.session_label) {
      const sl = el("span", "meta-tag session-label-tag", d.session_label);
      sl.title = d.session_label;
      meta.appendChild(sl);
    }
    if (d.goal_id) meta.appendChild(el("span", "meta-tag", `goal:${shortID(d.goal_id)}`));
    if (d.obligation_id) meta.appendChild(el("span", "meta-tag", d.obligation_id));
    if (d.defect_id) meta.appendChild(el("span", "meta-tag", d.defect_id));
    if (d.thread_id) meta.appendChild(el("span", "meta-tag", `thr:${shortID(d.thread_id)}`));
    if (d.snapshot_id) meta.appendChild(el("span", "meta-tag", `snap:${shortHash(d.snapshot_id)}`));
    if (d.job_id) meta.appendChild(el("span", "meta-tag", `job:${shortID(d.job_id)}`));
    if (d.head_sha) {
      const hBtn = el("button", "hash-chip", `head:${shortHash(d.head_sha)}`);
      hBtn.type = "button";
      hBtn.title = d.head_sha;
      hBtn.addEventListener("click", () => void copyHash(d.head_sha!));
      meta.appendChild(hBtn);
    }
    if (d.diff_tree_hash) {
      const hashPrefix =
        d.kind === "L3_MUTATION_APPROVAL" ? msg.decAstLabel :
        isSecretHeuristic ? msg.decPayloadLabel :
        msg.decTreeLabel;
      const tBtn = el("button", "hash-chip", `${hashPrefix}:${shortHash(d.diff_tree_hash)}`);
      tBtn.type = "button";
      tBtn.title = d.diff_tree_hash;
      tBtn.addEventListener("click", () => void copyHash(d.diff_tree_hash!));
      meta.appendChild(tBtn);
    }
    card.appendChild(meta);

    card.appendChild(isSecretHeuristic ? renderSecretHeuristicEvidence(d.evidence, msg) : renderEvidence(d.evidence, msg));

    const sigRequired = Boolean(d.operator_sig_required) || d.kind === "CONSTITUTION_AMENDMENT";
    if (isPending && source === "policy" && sigRequired) {
      card.appendChild(el("div", "sig-hint-banner", msg.decOperatorSigHint(d.decision_id)));
    }

    if (d.job_id && openTimelines.has(d.job_id)) {
      card.appendChild(renderTimelinePanel(d.job_id, msg));
    }

    const noteKey = `decision-note-${d.decision_id}`;
    if (isPending && activeFormKey === noteKey) {
      const noteRow = el("div", "decision-note-row");
      const inp = document.createElement("input");
      inp.type = "text";
      inp.className = "note-input";
      inp.maxLength = 300;
      inp.placeholder = msg.decNotePlaceholder;
      inp.setAttribute("aria-label", msg.decNotePlaceholder);
      bindDraftInput(inp, noteKey);
      noteRow.appendChild(inp);
      card.appendChild(noteRow);
    }

    const oblFormKey = `dec-obl-${d.decision_id}`;
    if (isPending && source === "traceknot_obligation" && activeFormKey === oblFormKey && d.goal_id && d.obligation_id) {
      const summaryDraftKey = `obl-summary-${d.goal_id}:${d.obligation_id}`;
      const form = el("form", "note-form");
      const inp = el("input", "note-input");
      inp.type = "text";
      inp.placeholder = msg.drawerOblSummaryPlaceholder;
      inp.setAttribute("aria-label", msg.drawerOblSummaryPlaceholder);
      bindDraftInput(inp, summaryDraftKey);
      const confirmBtn = el("button", "btn-mint", msg.drawerConfirmApprove);
      confirmBtn.type = "submit";
      confirmBtn.disabled = busy;
      const cancelBtn = el("button", "btn-ghost", msg.cancelBtn);
      cancelBtn.type = "button";
      cancelBtn.addEventListener("click", () => setActiveFormKey(""));
      form.appendChild(inp);
      form.appendChild(confirmBtn);
      form.appendChild(cancelBtn);
      form.addEventListener("submit", (ev) => {
        ev.preventDefault();
        void approveObligationAction({
          goalId: d.goal_id!,
          obligationId: d.obligation_id!,
          expectedSnapshotId: d.snapshot_id ?? "",
          expectedContractHash: d.contract_hash,
          summary: inp.value,
          decisionId: d.decision_id,
          draftKey: summaryDraftKey,
        });
      });
      card.appendChild(form);
    }

    const riskFormKey = `dec-risk-${d.decision_id}`;
    if (isPending && source === "traceknot_defect" && activeFormKey === riskFormKey && d.goal_id && d.defect_id) {
      card.appendChild(
        buildAcceptRiskForm({
          goalId: d.goal_id,
          targetId: d.defect_id,
          decisionId: d.decision_id,
          onCancel: () => setActiveFormKey(""),
          msg,
          busy,
        }),
      );
    }

    const footer = el("div", "decision-footer");
    const leftTools = el("div", "decision-actions");
    if (inDrawer) {
      const jumpBtn = el("button", "btn-link", msg.decJumpToQueue);
      jumpBtn.type = "button";
      jumpBtn.addEventListener("click", () => {
        closeDrawer(false);
        highlightedDecisionId = d.decision_id;
        render();
        const target = document.getElementById(`decision-card-${d.decision_id}`);
        target?.scrollIntoView({ behavior: motionPaused ? "auto" : "smooth", block: "center" });
        if (highlightTimer) window.clearTimeout(highlightTimer);
        highlightTimer = window.setTimeout(() => {
          highlightedDecisionId = "";
          render();
        }, 2500);
      });
      leftTools.appendChild(jumpBtn);
    } else if (d.session_id) {
      const inspectBtn = el("button", "btn-ghost", msg.decInspectSession);
      inspectBtn.type = "button";
      inspectBtn.setAttribute("data-trigger-key", `dec-inspect-${d.decision_id}`);
      inspectBtn.addEventListener("click", () => {
        void openDrawer(d.session_id!, d.goal_id ?? "", inspectBtn);
      });
      leftTools.appendChild(inspectBtn);
    }

    if (d.job_id) {
      const tlBtn = el("button", "btn-ghost", openTimelines.has(d.job_id) ? msg.decTimelineHide : msg.decTimelineBtn);
      tlBtn.type = "button";
      tlBtn.addEventListener("click", () => void toggleDiffTimeline(d.job_id!));
      leftTools.appendChild(tlBtn);
    }
    if (isPending && (source === "policy" || source === "coord_thread")) {
      const noteBtn = el("button", "btn-link", activeFormKey === noteKey ? msg.closeBtn : msg.decNoteToggle);
      noteBtn.type = "button";
      noteBtn.addEventListener("click", () => {
        const next = activeFormKey === noteKey ? "" : noteKey;
        setActiveFormKey(next);
        if (next === noteKey) {
          const inp = document.getElementById(noteKey);
          if (inp instanceof HTMLInputElement) inp.focus();
        }
      });
      leftTools.appendChild(noteBtn);
    } else if (!isPending && d.note) {
      leftTools.appendChild(el("span", "summary-note", d.note));
    }
    footer.appendChild(leftTools);

    if (isPending) {
      const acts = el("div", "decision-actions");
      if (source === "policy") {
        const approveBtn = el("button", "btn-mint", msg.decApprove);
        approveBtn.type = "button";
        approveBtn.disabled = busy || sigRequired;
        if (sigRequired) approveBtn.title = msg.decOperatorSigHint(d.decision_id);
        approveBtn.addEventListener("click", () => void resolvePolicyDecision(d, "approved"));
        acts.appendChild(approveBtn);

        if (!isSecretHeuristic) {
          const downBtn = el("button", "btn-amber", msg.decDowngrade);
          downBtn.type = "button";
          downBtn.disabled = busy;
          downBtn.addEventListener("click", () => void resolvePolicyDecision(d, "downgraded"));
          acts.appendChild(downBtn);
        }

        const rejectBtn = el("button", "btn-danger", msg.decReject);
        rejectBtn.type = "button";
        rejectBtn.disabled = busy;
        rejectBtn.addEventListener("click", () => void resolvePolicyDecision(d, "rejected"));
        acts.appendChild(rejectBtn);
      } else if (source === "traceknot_obligation") {
        const approveOblBtn = el("button", "btn-mint", msg.decApproveObligation);
        approveOblBtn.type = "button";
        approveOblBtn.disabled = busy || !d.goal_id || !d.obligation_id;
        approveOblBtn.addEventListener("click", () => {
          setActiveFormKey(activeFormKey === oblFormKey ? "" : oblFormKey);
        });
        acts.appendChild(approveOblBtn);
      } else if (source === "traceknot_defect") {
        const acceptRiskBtn = el("button", "btn-amber", msg.decAcceptRisk);
        acceptRiskBtn.type = "button";
        acceptRiskBtn.disabled = busy || !d.goal_id || !d.defect_id;
        acceptRiskBtn.addEventListener("click", () => {
          setActiveFormKey(activeFormKey === riskFormKey ? "" : riskFormKey);
        });
        acts.appendChild(acceptRiskBtn);
      } else if (source === "coord_thread") {
        const agreeBtn = el("button", "btn-mint", msg.decForceAgree);
        agreeBtn.type = "button";
        agreeBtn.disabled = busy || !d.thread_id;
        agreeBtn.addEventListener("click", () => {
          if (!d.thread_id) return;
          void resolveThreadAction(d.thread_id, "agreed", drafts.get(noteKey) ?? "", d.decision_id, noteKey);
        });
        acts.appendChild(agreeBtn);

        const expireBtn = el("button", "btn-danger", msg.decExpireThread);
        expireBtn.type = "button";
        expireBtn.disabled = busy || !d.thread_id;
        expireBtn.addEventListener("click", () => {
          if (!d.thread_id) return;
          void resolveThreadAction(d.thread_id, "expired", drafts.get(noteKey) ?? "", d.decision_id, noteKey);
        });
        acts.appendChild(expireBtn);
      }
      footer.appendChild(acts);
    } else if (d.resolved_at) {
      footer.appendChild(el("span", "brand-sub", formatRelative(d.resolved_at)));
    }
    card.appendChild(footer);
    return card;
  }

  function renderDrawer(focusInitial = false): void {
    const host = document.getElementById("session-drawer");
    if (!host) return;
    if (!drawerSessionId) {
      host.hidden = true;
      host.replaceChildren();
      return;
    }

    const prevBody = host.querySelector<HTMLElement>(".drawer-body");
    const prevScrollTop = prevBody ? prevBody.scrollTop : 0;

    const msg = t();
    host.hidden = false;

    const backdrop = el("div", "drawer-backdrop");
    backdrop.addEventListener("click", () => closeDrawer(true));

    const panel = el("div", "drawer-panel");
    panel.setAttribute("role", "dialog");
    panel.setAttribute("aria-modal", "true");
    panel.setAttribute("aria-labelledby", "drawer-title");

    const detailSess = unwrapDetailSession(drawerDetail?.session);
    const snapSess = snapshot?.sessions.find((rs) => rs.session.session_id === drawerSessionId);
    const sessionRec = detailSess?.session ?? snapSess?.session;
    const reconciled = detailSess?.reconciled ?? snapSess;

    // Sticky Header
    const header = el("header", "drawer-header");
    const hLeft = el("div", "drawer-header-left");
    const backBtn = el("button", "drawer-back-btn", msg.drawerBack);
    backBtn.type = "button";
    backBtn.addEventListener("click", () => closeDrawer(true));
    hLeft.appendChild(backBtn);

    const titleEl = el(
      "h2",
      "drawer-title",
      sessionRec?.title || msg.drawerTitle(shortID(drawerSessionId)),
    );
    titleEl.id = "drawer-title";
    hLeft.appendChild(titleEl);
    if (sessionRec) {
      hLeft.appendChild(
        el(
          "span",
          `badge ${STATUS_TONE[sessionRec.status] ?? "neutral"}`,
          msg.statusLabels[sessionRec.status] ?? sessionRec.status,
        ),
      );
    }
    header.appendChild(hLeft);

    const hRight = el("div", "controls");
    const refreshDetBtn = el("button", "btn-ghost", msg.drawerRefresh);
    refreshDetBtn.type = "button";
    refreshDetBtn.disabled = drawerLoading;
    refreshDetBtn.addEventListener("click", () => void fetchSessionDetail(drawerSessionId, drawerGoalId));
    hRight.appendChild(refreshDetBtn);

    if (sessionRec && (sessionRec.worktree_path || sessionRec.repo_root)) {
      const edBtn = el("button", "btn-link", msg.openEditor);
      edBtn.type = "button";
      edBtn.title = msg.openEditorTitle;
      edBtn.addEventListener("click", () => void openWorktreeInEditor(sessionRec.repo_root, sessionRec.worktree_path));
      hRight.appendChild(edBtn);
    }
    if (sessionRec && sessionRec.status !== "done") {
      const doneBtn = el("button", "btn-link");
      doneBtn.type = "button";
      applyArmedButton(doneBtn, `drawer-done:${sessionRec.session_id}`, msg.doneBtn, () => {
        void callMutationTool(
          "coord_app_mark_session_done",
          {
            session_id: sessionRec.session_id,
            repo_root: selectedRepo,
            include_done: includeDone,
          },
          { toast: msg.markDoneToast(shortID(sessionRec.session_id)) },
        );
      });
      hRight.appendChild(doneBtn);
    }
    const closeBtn = el("button", "drawer-close-btn", msg.drawerClose);
    closeBtn.type = "button";
    closeBtn.addEventListener("click", () => closeDrawer(true));
    hRight.appendChild(closeBtn);

    header.appendChild(hRight);
    panel.appendChild(header);

    const body = el("div", "drawer-body");

    if (drawerError) {
      body.appendChild(el("div", "error-banner", drawerError));
    }

    // Session Metadata
    if (sessionRec) {
      const metaSec = el("section", "drawer-section");
      const mh = el("div", "drawer-section-head");
      mh.appendChild(el("h3", undefined, msg.drawerMeta));
      const copyBtn = el("button", "btn-link", msg.copyLinkBtn);
      copyBtn.type = "button";
      copyBtn.title = msg.copyLinkTitle(sessionRec.session_id);
      copyBtn.addEventListener("click", () => void copyConversationLink(sessionRec.session_id));
      mh.appendChild(copyBtn);
      metaSec.appendChild(mh);

      const metaCard = el("div", "drawer-item-row");
      const metaTags = el("div", "meta-row");
      metaTags.appendChild(el("span", "sid-badge", sessionRec.session_id));
      if (sessionRec.branch) metaTags.appendChild(el("span", "branch-text", sessionRec.branch));
      const behind = reconciled?.worktree ? reconciled.worktree.behind_main : sessionRec.behind_main;
      if (behind > 0 && sessionRec.status !== "done") {
        metaTags.appendChild(el("span", "meta-tag is-behind", `main -${behind}`));
      }
      if (reconciled?.stalled && sessionRec.status !== "done") {
        const sb = el("span", "badge amber", msg.stalledBadge);
        if (reconciled.stalled_reason) sb.title = reconciled.stalled_reason;
        metaTags.appendChild(sb);
      }
      metaTags.appendChild(el("span", "brand-sub", formatRelative(sessionRec.heartbeat_at)));
      metaCard.appendChild(metaTags);
      if (sessionRec.worktree_path || sessionRec.repo_root) {
        metaCard.appendChild(el("span", "summary-note", sessionRec.worktree_path || sessionRec.repo_root));
      }
      if (sessionRec.summary) {
        metaCard.appendChild(el("p", "summary-note", sessionRec.summary));
      }
      if (sessionRec.claimed_paths.length > 0) {
        const plist = el("div", "path-list");
        for (const p of sessionRec.claimed_paths) {
          const chip = el("button", "path-chip", p);
          chip.type = "button";
          chip.title = msg.chipTitle;
          chip.addEventListener("click", () => void openFileOrCopy(sessionRec.repo_root, sessionRec.worktree_path, p));
          plist.appendChild(chip);
        }
        metaCard.appendChild(plist);
      }
      metaSec.appendChild(metaCard);
      body.appendChild(metaSec);
    }

    if (drawerLoading && !drawerDetail) {
      body.appendChild(el("div", "empty-state", msg.drawerLoading));
    }

    // Traceknot Goal Achievement
    const goalsSec = el("section", "drawer-section");
    const gh = el("div", "drawer-section-head");
    const goalDetails = drawerDetail?.goals ?? [];
    gh.appendChild(el("h3", undefined, msg.drawerGoals));
    gh.appendChild(el("span", "section-count", `(${pad2(goalDetails.length)})`));
    goalsSec.appendChild(gh);

    if (goalDetails.length === 0 && !drawerLoading) {
      goalsSec.appendChild(el("div", "empty-state", msg.drawerEmptyGoals));
    } else {
      for (const gd of goalDetails) {
        const g = gd.goal;
        const run = gd.latest_run;
        const gCard = el("article", "drawer-goal-card");
        gCard.setAttribute("data-goal-id", g.goal_id);

        const gTop = el("div", "card-row");
        const gLeft = el("div", "card-title-group");
        gLeft.appendChild(el("span", "sid-badge", shortID(g.goal_id)));
        const verdict = run?.qa_verdict || g.last_verdict || "INCOMPLETE";
        const snapGoal = snapshot?.goals?.find((sg) => sg.goal_id === g.goal_id);
        const isAwaitingApproval =
          g.state === "locked" &&
          Boolean(gd.delivery_gate?.awaiting_approval ?? snapGoal?.awaiting_approval);
        const gDisp = goalBadgeDisplay(verdict, g.state, isAwaitingApproval, msg);
        gLeft.appendChild(el("span", `badge ${gDisp.tone}`, gDisp.label));
        gLeft.appendChild(el("span", "meta-tag", `${g.assurance} · ${g.state}`));
        const passedCnt = run?.obligation_summary?.passed ?? gd.delivery_gate?.passed_count ?? snapGoal?.passed_count;
        const mandatoryCnt = run?.obligation_summary?.mandatory ?? gd.delivery_gate?.mandatory_count ?? snapGoal?.mandatory_count;
        if (typeof passedCnt === "number" && typeof mandatoryCnt === "number") {
          gLeft.appendChild(el("span", "meta-tag", `${passedCnt}/${mandatoryCnt} ${msg.goalObl}`));
        }
        const isVerifyRunning = Boolean(drawerDetail?.verify_running?.[g.goal_id]) || localActiveVerifies.has(g.goal_id);
        if (isVerifyRunning) {
          gLeft.appendChild(el("span", "badge lav", msg.drawerVerifyRunning));
        }
        gTop.appendChild(gLeft);

        if (g.state === "locked") {
          const gActs = el("div", "controls");
          const reverifyBtn = el("button", "btn-ghost", isVerifyRunning ? msg.drawerVerifyRunning : msg.drawerReverify);
          reverifyBtn.type = "button";
          reverifyBtn.disabled = isVerifyRunning;
          reverifyBtn.addEventListener("click", () => void startVerifyAction(g.goal_id, g.worktree_path));
          gActs.appendChild(reverifyBtn);

          const unlockFormKey = `drawer-unlock:${g.goal_id}`;
          const unlockBtn = el("button", "btn-danger", msg.drawerUnlockGoal);
          unlockBtn.type = "button";
          unlockBtn.addEventListener("click", () => {
            drawerInlineFormKey = drawerInlineFormKey === unlockFormKey ? "" : unlockFormKey;
            renderDrawer();
          });
          gActs.appendChild(unlockBtn);
          gTop.appendChild(gActs);
        }
        gCard.appendChild(gTop);

        gCard.appendChild(el("p", "summary-note", g.summary));

        if (g.unlocked_by && g.unlock_reason) {
          gCard.appendChild(el("div", "meta-tag", msg.drawerUnlockedBy(g.unlocked_by, g.unlock_reason)));
        }

        if (gd.delivery_gate) {
          const dg = gd.delivery_gate;
          const gateAwaiting = !dg.allowed && g.state === "locked" && Boolean(dg.awaiting_approval);
          const gateCls = dg.allowed ? "is-allowed" : gateAwaiting ? "is-awaiting" : "is-blocked";
          const gateStatusText = dg.allowed
            ? msg.drawerGateAllowed
            : gateAwaiting
              ? msg.goalAwaitingApproval
              : msg.drawerGateBlocked;
          const banner = el("div", `delivery-gate-banner ${gateCls}`);
          banner.appendChild(el("strong", undefined, `${msg.drawerDeliveryGate}: ${gateStatusText}`));
          banner.appendChild(el("span", "meta-tag", dg.snapshot_matched ? msg.drawerSnapshotMatched : msg.drawerSnapshotStale));
          if (dg.contract_matched) banner.appendChild(el("span", "meta-tag", msg.drawerContractMatched));
          banner.appendChild(el("span", "meta-tag", dg.worktree_clean ? msg.drawerWorktreeClean : msg.drawerWorktreeDirty));
          if (gateAwaiting) {
            const awaitingIds = dg.awaiting_approval_ids && dg.awaiting_approval_ids.length > 0
              ? dg.awaiting_approval_ids
              : dg.unmet_ids ?? [];
            banner.appendChild(
              el("span", undefined, msg.drawerGateAwaitingApproval(Math.max(1, awaitingIds.length), awaitingIds.join(", "))),
            );
            const snapForBatch = gd.latest_run?.snapshot_id || g.last_snapshot_id || "";
            if (awaitingIds.length >= 2 && snapForBatch) {
              const batchBusy = isDecisionBusy([`tk-batch:${g.goal_id}`]);
              const batchBtn = el("button", "btn-mint", msg.decApproveAllGoal(awaitingIds.length));
              batchBtn.type = "button";
              batchBtn.disabled = batchBusy;
              batchBtn.addEventListener("click", () => {
                void approveGoalBatchAction({
                  goalId: g.goal_id,
                  expectedSnapshotId: snapForBatch,
                  expectedContractHash: g.contract_hash,
                  count: awaitingIds.length,
                });
              });
              banner.appendChild(batchBtn);
            }
          } else if (dg.reason) {
            banner.appendChild(el("span", undefined, dg.reason));
          }
          gCard.appendChild(banner);
        }

        const unlockFormKey = `drawer-unlock:${g.goal_id}`;
        if (g.state === "locked" && drawerInlineFormKey === unlockFormKey) {
          const reasonKey = `unlock-reason-${g.goal_id}`;
          const form = el("form", "note-form");
          const inp = el("input", "note-input");
          inp.type = "text";
          inp.required = true;
          inp.placeholder = msg.goalUnlockPlaceholder;
          inp.setAttribute("aria-label", msg.goalUnlockPlaceholder);
          bindDraftInput(inp, reasonKey);
          const confirmBtn = el("button", "btn-danger", msg.goalConfirmUnlock);
          confirmBtn.type = "submit";
          const cancelBtn = el("button", "btn-ghost", msg.cancelBtn);
          cancelBtn.type = "button";
          cancelBtn.addEventListener("click", () => {
            drawerInlineFormKey = "";
            renderDrawer();
          });
          form.appendChild(inp);
          form.appendChild(confirmBtn);
          form.appendChild(cancelBtn);
          form.addEventListener("submit", (ev) => {
            ev.preventDefault();
            const reason = inp.value.trim();
            if (!reason) return;
            drawerInlineFormKey = "";
            drafts.delete(reasonKey);
            void callMutationTool(
              "coord_app_unlock_goal",
              {
                goal_id: g.goal_id,
                reason,
                repo_root: selectedRepo,
                include_done: includeDone,
              },
              { toast: msg.goalUnlockedToast(shortID(g.goal_id)), wakeupToast: true },
            );
          });
          gCard.appendChild(form);
        }

        // Basis Items
        const basisItems = g.basis ?? [];
        if (basisItems.length > 0) {
          gCard.appendChild(el("h4", "drawer-subheading", msg.drawerBasis));
          const bList = el("div", "drawer-sublist");
          for (const b of basisItems) {
            const bRow = el("div", "drawer-item-row");
            const bHead = el("div", "card-row");
            const bLeft = el("div", "card-title-group");
            bLeft.appendChild(el("span", "sid-badge", b.id));
            bLeft.appendChild(el("span", "meta-tag", `${b.kind} · ${b.origin}`));
            bHead.appendChild(bLeft);
            if (b.source) bHead.appendChild(el("span", "brand-sub", b.source));
            bRow.appendChild(bHead);
            bRow.appendChild(el("p", "summary-note", b.text));
            bList.appendChild(bRow);
          }
          gCard.appendChild(bList);
        }

        // Obligation Checklist
        const obligations = g.obligations ?? [];
        if (obligations.length > 0) {
          const outcomeById = new Map<string, ObligationOutcome>();
          for (const oc of run?.outcomes ?? []) outcomeById.set(oc.obligation_id, oc);
          const evalById = new Map<string, EvidenceEvaluation>();
          for (const evRec of run?.evaluations ?? []) evalById.set(evRec.obligation_id, evRec);
          const obsById = new Map<string, Observation>();
          for (const obs of run?.observations ?? []) obsById.set(obs.obligation_id, obs);

          gCard.appendChild(el("h4", "drawer-subheading", msg.drawerObligations));
          const oList = el("div", "drawer-sublist");
          for (const ob of obligations) {
            const oc = outcomeById.get(ob.id);
            const evRec = evalById.get(ob.id);
            const obs = obsById.get(ob.id);
            const outcomeVal = oc?.outcome || "INCOMPLETE";
            const reasons = Array.from(new Set([...(oc?.reasons ?? []), ...(evRec?.rejection_reasons ?? [])]));

            const oRow = el("div", "drawer-item-row");
            oRow.setAttribute("data-obligation-id", ob.id);

            const oHead = el("div", "card-row");
            const oLeft = el("div", "card-title-group");
            oLeft.appendChild(el("span", "sid-badge", ob.id));
            oLeft.appendChild(el("span", `badge ${verdictTone(outcomeVal)}`, outcomeVal));
            oLeft.appendChild(el("span", "meta-tag", `${ob.risk_level} · ${ob.exec_kind}`));
            oLeft.appendChild(el("span", "meta-tag", `${msg.drawerMinIndependence}: ${ob.min_independence}`));
            oHead.appendChild(oLeft);

            const canApproveObl =
              outcomeVal !== "PASS" &&
              (ob.exec_kind !== "command" ||
                reasons.includes("INDEPENDENCE_NOT_MET") ||
                ob.min_independence === "external-approval" ||
                ob.min_independence === "independent-producer");
            const oblBusyKey = `tk-obl:${g.goal_id}:${ob.id}`;
            const oblBusy = isDecisionBusy([oblBusyKey]);
            const oblFormKey = `drawer-obl:${g.goal_id}:${ob.id}`;

            if (canApproveObl) {
              const appBtn = el("button", "btn-mint", msg.drawerApproveObligation);
              appBtn.type = "button";
              appBtn.disabled = oblBusy;
              appBtn.addEventListener("click", () => {
                drawerInlineFormKey = drawerInlineFormKey === oblFormKey ? "" : oblFormKey;
                renderDrawer();
              });
              oHead.appendChild(appBtn);
            }
            oRow.appendChild(oHead);

            oRow.appendChild(el("p", "summary-note", ob.summary));
            if (ob.expected_result) {
              oRow.appendChild(el("span", "meta-tag", `${msg.drawerExpectedResult}: ${ob.expected_result}`));
            }
            if (reasons.length > 0) {
              oRow.appendChild(el("span", "meta-tag is-behind", `${msg.drawerRejectionReasons}: ${reasons.join(", ")}`));
            }
            if (obs?.output_excerpt || (obs?.artifacts && obs.artifacts.length > 0)) {
              const det = makeDisclosure(`drawer-obs:${g.goal_id}:${ob.id}`, msg.drawerOutputExcerpt);
              if (obs.output_excerpt) {
                det.appendChild(el("pre", "round-payload", obs.output_excerpt));
              }
              if (obs.artifacts && obs.artifacts.length > 0) {
                const alist = el("div", "path-list");
                for (const a of obs.artifacts) alist.appendChild(el("span", "meta-tag", a));
                det.appendChild(alist);
              }
              oRow.appendChild(det);
            }

            if (canApproveObl && drawerInlineFormKey === oblFormKey) {
              const summaryKey = `obl-summary-${g.goal_id}:${ob.id}`;
              const form = el("form", "note-form");
              const inp = el("input", "note-input");
              inp.type = "text";
              inp.placeholder = msg.drawerOblSummaryPlaceholder;
              inp.setAttribute("aria-label", msg.drawerOblSummaryPlaceholder);
              bindDraftInput(inp, summaryKey);
              const confirmBtn = el("button", "btn-mint", msg.drawerConfirmApprove);
              confirmBtn.type = "submit";
              confirmBtn.disabled = oblBusy;
              const cancelBtn = el("button", "btn-ghost", msg.cancelBtn);
              cancelBtn.type = "button";
              cancelBtn.addEventListener("click", () => {
                drawerInlineFormKey = "";
                renderDrawer();
              });
              form.appendChild(inp);
              form.appendChild(confirmBtn);
              form.appendChild(cancelBtn);
              form.addEventListener("submit", (ev) => {
                ev.preventDefault();
                void approveObligationAction({
                  goalId: g.goal_id,
                  obligationId: ob.id,
                  expectedSnapshotId: run?.snapshot_id || g.last_snapshot_id || "",
                  expectedContractHash: g.contract_hash,
                  summary: inp.value,
                  draftKey: summaryKey,
                });
              });
              oRow.appendChild(form);
            }

            oList.appendChild(oRow);
          }
          gCard.appendChild(oList);
        }

        // External Evidence
        const extEv = gd.external_evidence ?? [];
        if (extEv.length > 0) {
          gCard.appendChild(el("h4", "drawer-subheading", msg.drawerEvidence));
          const eList = el("div", "drawer-sublist");
          for (const evItem of extEv) {
            const eRow = el("div", "drawer-item-row");
            const eHead = el("div", "card-row");
            const eLeft = el("div", "card-title-group");
            eLeft.appendChild(el("span", "sid-badge", evItem.obligation_id));
            eLeft.appendChild(el("span", `badge ${verdictTone(evItem.verdict)}`, evItem.verdict));
            eLeft.appendChild(el("span", "meta-tag", `${evItem.producer_kind}:${evItem.producer_identity}`));
            eHead.appendChild(eLeft);
            eHead.appendChild(el("span", "meta-tag", evItem.independence));
            eRow.appendChild(eHead);
            if (evItem.summary) eRow.appendChild(el("p", "summary-note", evItem.summary));
            eList.appendChild(eRow);
          }
          gCard.appendChild(eList);
        }

        // Defects
        const defects = gd.defects ?? [];
        if (defects.length > 0) {
          gCard.appendChild(el("h4", "drawer-subheading", msg.drawerDefects));
          const dList = el("div", "drawer-sublist");
          for (const def of defects) {
            const open = isDefectOpen(def, gd.risk_acceptances);
            const dRow = el("div", "drawer-item-row");
            dRow.setAttribute("data-defect-id", def.defect_id);
            const dHead = el("div", "card-row");
            const dLeft = el("div", "card-title-group");
            dLeft.appendChild(el("span", "sid-badge", def.defect_id));
            dLeft.appendChild(el("span", `badge ${open ? "coral" : "mint"}`, def.status));
            dLeft.appendChild(el("span", "meta-tag", `${def.severity} · ${def.priority}`));
            dHead.appendChild(dLeft);

            const riskFormKey = `drawer-risk:${g.goal_id}:${def.defect_id}`;
            const defBusy = isDecisionBusy([`tk-def:${g.goal_id}:${def.defect_id}`]);
            if (open) {
              const riskBtn = el("button", "btn-amber", msg.drawerAcceptRisk);
              riskBtn.type = "button";
              riskBtn.disabled = defBusy;
              riskBtn.addEventListener("click", () => {
                drawerInlineFormKey = drawerInlineFormKey === riskFormKey ? "" : riskFormKey;
                renderDrawer();
              });
              dHead.appendChild(riskBtn);
            }
            dRow.appendChild(dHead);
            dRow.appendChild(el("p", "summary-note", def.summary));
            if (def.expected || def.actual) {
              dRow.appendChild(el("span", "meta-tag", `${def.expected} → ${def.actual}`));
            }
            if (open && drawerInlineFormKey === riskFormKey) {
              dRow.appendChild(
                buildAcceptRiskForm({
                  goalId: g.goal_id,
                  targetId: def.defect_id,
                  onCancel: () => {
                    drawerInlineFormKey = "";
                    renderDrawer();
                  },
                  msg,
                  busy: defBusy,
                }),
              );
            }
            dList.appendChild(dRow);
          }
          gCard.appendChild(dList);
        }

        // Active Risk Acceptances
        const acceptances = gd.risk_acceptances ?? [];
        if (acceptances.length > 0) {
          gCard.appendChild(el("h4", "drawer-subheading", msg.drawerRiskAcceptances));
          const rList = el("div", "drawer-sublist");
          for (const ra of acceptances) {
            const rRow = el("div", "drawer-item-row");
            const rHead = el("div", "card-row");
            const rLeft = el("div", "card-title-group");
            rLeft.appendChild(el("span", "sid-badge", ra.target_id));
            rLeft.appendChild(el("span", "meta-tag", ra.approved_by));
            rHead.appendChild(rLeft);
            const cd = el("span", "meta-tag countdown", formatCountdown(ra.expires_at));
            cd.setAttribute("data-expires-at", ra.expires_at);
            rHead.appendChild(cd);
            rRow.appendChild(rHead);
            rRow.appendChild(el("p", "summary-note", `${ra.reason} · ${ra.mitigation}`));
            rList.appendChild(rRow);
          }
          gCard.appendChild(rList);
        }

        goalsSec.appendChild(gCard);
      }
    }
    body.appendChild(goalsSec);

    // Linked Session Approvals / Decisions
    const decSec = el("section", "drawer-section");
    const dh = el("div", "drawer-section-head");
    const linkedDecisions = drawerDetail?.decisions ??
      (snapshot?.decisions ?? []).filter((d) => d.session_id === drawerSessionId);
    dh.appendChild(el("h3", undefined, msg.drawerDecisions));
    dh.appendChild(el("span", "section-count", `(${pad2(linkedDecisions.length)})`));
    decSec.appendChild(dh);
    if (linkedDecisions.length === 0) {
      decSec.appendChild(el("div", "empty-state", msg.drawerEmptyDecisions));
    } else {
      const dList = el("div", "decision-list");
      for (const d of linkedDecisions) {
        dList.appendChild(renderDecisionCard(d, msg, true));
      }
      decSec.appendChild(dList);
    }
    body.appendChild(decSec);

    // Linked Threads (if any)
    const linkedThreads = drawerDetail?.threads ?? [];
    if (linkedThreads.length > 0) {
      const thSec = el("section", "drawer-section");
      const thHead = el("div", "drawer-section-head");
      thHead.appendChild(el("h3", undefined, msg.drawerThreads));
      thHead.appendChild(el("span", "section-count", `(${pad2(linkedThreads.length)})`));
      thSec.appendChild(thHead);
      for (const th of linkedThreads) {
        const row = el("div", "drawer-item-row");
        const top = el("div", "card-row");
        const left = el("div", "card-title-group");
        left.appendChild(el("span", `badge ${THREAD_TONE[th.status] ?? "neutral"}`, msg.threadLabels[th.status] ?? th.status));
        left.appendChild(el("span", "sid-badge", `${shortID(th.initiator_session)} ↔ ${shortID(th.target_session)}`));
        top.appendChild(left);
        if (th.status === "open" || th.status === "escalated") {
          const acts = el("div", "controls");
          const busy = isDecisionBusy([`thread:${th.thread_id}`]);
          const agreeBtn = el("button", "btn-mint", msg.threadForceAgree);
          agreeBtn.type = "button";
          agreeBtn.disabled = busy;
          agreeBtn.addEventListener("click", () => void resolveThreadAction(th.thread_id, "agreed", ""));
          const expBtn = el("button", "btn-danger", msg.threadExpire);
          expBtn.type = "button";
          expBtn.disabled = busy;
          expBtn.addEventListener("click", () => void resolveThreadAction(th.thread_id, "expired", ""));
          acts.appendChild(agreeBtn);
          acts.appendChild(expBtn);
          top.appendChild(acts);
        }
        row.appendChild(top);
        if (th.escalation_summary) row.appendChild(el("p", "summary-note", th.escalation_summary));
        thSec.appendChild(row);
      }
      body.appendChild(thSec);
    }

    // Linked Waivers (if any)
    const linkedWaivers = drawerDetail?.waivers ?? [];
    if (linkedWaivers.length > 0) {
      const wSec = el("section", "drawer-section");
      const wHead = el("div", "drawer-section-head");
      wHead.appendChild(el("h3", undefined, msg.drawerWaivers));
      wHead.appendChild(el("span", "section-count", `(${pad2(linkedWaivers.length)})`));
      wSec.appendChild(wHead);
      for (const w of linkedWaivers) {
        const wCard = el("div", "waiver-card");
        const wTop = el("div", "card-row");
        const wLeft = el("div", "card-title-group");
        wLeft.appendChild(el("span", "sid-badge", `${shortID(w.session_a)} ↔ ${shortID(w.session_b)}`));
        wLeft.appendChild(el("span", "meta-tag", w.path_prefix));
        wTop.appendChild(wLeft);
        const revBtn = el("button", "btn-danger", msg.waiverRevokeBtn);
        revBtn.type = "button";
        revBtn.addEventListener("click", () => {
          void callMutationTool(
            "coord_app_revoke_waiver",
            { waiver_id: w.waiver_id, repo_root: selectedRepo, include_done: includeDone },
            { toast: msg.waiverRevokedToast },
          );
        });
        wTop.appendChild(revBtn);
        wCard.appendChild(wTop);
        wCard.appendChild(el("p", "summary-note", `${w.reason} (${msg.waiverGrantedBy(w.granted_by)})`));
        wSec.appendChild(wCard);
      }
      body.appendChild(wSec);
    }

    panel.appendChild(body);
    host.replaceChildren(backdrop, panel);
    body.scrollTop = prevScrollTop;

    if (focusInitial) {
      if (typeof window !== "undefined" && window.innerWidth >= 720) {
        closeBtn.focus();
      } else {
        backBtn.focus();
      }
    }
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
        retry.addEventListener("click", () =>
          void callMutationTool("coord_app_snapshot", { repo_root: selectedRepo, include_done: includeDone }),
        );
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
    const waivers = snap.waivers ?? [];
    const allDecisions = snap.decisions ?? [];
    const pendingDecisions = allDecisions.filter((d) => d.status === "pending");
    const resolvedDecisions = allDecisions.filter((d) => d.status !== "pending");
    const trainItems = snap.train_items ?? [];
    const invariants = snap.invariants ?? [];
    const healingJobs = snap.healing_jobs ?? [];
    const goals = snap.goals ?? [];
    const friction = snap.friction;
    const frictionRules = friction?.by_rule ?? [];
    const frictionRecent = friction?.recent ?? [];
    const frictionTotal = friction
      ? (typeof friction.total === "number"
        ? friction.total
        : (typeof friction.total_denials === "number"
          ? friction.total_denials
          : frictionRules.reduce((acc, r) => acc + (r.count || 0), 0)))
      : 0;
    const failedTrainCount = trainItems.filter(isTrainAttention).length;
    const failedHealingCount = healingJobs.filter(isHealingAttention).length;
    const failedGoalCount = goals.filter(
      (g) =>
        g.state === "locked" &&
        (Boolean(g.awaiting_approval) ||
          g.last_verdict === "FAIL" ||
          g.last_verdict === "BLOCKED" ||
          g.open_defect_count > 0),
    ).length;
    const stalledCount = snap.summary.stalled_sessions ?? snap.sessions.filter((rs) => rs.stalled && rs.session.status !== "done").length;
    const autoExpandTelemetry =
      conflicts.length > 0 || stalledCount > 0 || failedTrainCount > 0 || failedHealingCount > 0 || failedGoalCount > 0;
    const telemetryOpen = telemetryUserToggled !== null ? telemetryUserToggled : autoExpandTelemetry;

    const notesBySession = new Map<string, OverseerNote[]>();
    for (const n of snap.notes ?? []) {
      const arr = notesBySession.get(n.session_id) ?? [];
      arr.push(n);
      notesBySession.set(n.session_id, arr);
    }

    const goalsBySession = new Map<string, GoalBoardSummary[]>();
    for (const g of goals) {
      const arr = goalsBySession.get(g.session_id) ?? [];
      arr.push(g);
      goalsBySession.set(g.session_id, arr);
    }

    const pendingDecisionsBySession = new Map<string, number>();
    for (const d of pendingDecisions) {
      if (d.session_id) {
        pendingDecisionsBySession.set(d.session_id, (pendingDecisionsBySession.get(d.session_id) ?? 0) + 1);
      }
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

    const repoList = Array.from(
      new Set([
        ...(snap.repos ?? []).filter(Boolean),
        ...(selectedRepo ? [selectedRepo] : []),
      ]),
    );
    if (repoList.length > 0) {
      const repoSel = document.createElement("select");
      repoSel.id = "repo-select";
      repoSel.className = "repo-select";
      repoSel.setAttribute("aria-label", msg.repoFilterAria);
      repoSel.title = selectedRepo || msg.repoAll;

      const allOpt = document.createElement("option");
      allOpt.value = "";
      allOpt.textContent = msg.repoAll;
      allOpt.selected = selectedRepo === "";
      repoSel.appendChild(allOpt);

      for (const r of repoList) {
        const o = document.createElement("option");
        o.value = r;
        o.textContent = formatRepoDisplayName(r, repoList);
        o.title = r;
        o.selected = r === selectedRepo;
        repoSel.appendChild(o);
      }
      repoSel.addEventListener("change", () => {
        selectedRepo = repoSel.value;
        void callMutationTool(
          "coord_app_snapshot",
          { repo_root: selectedRepo, include_done: includeDone },
          { refreshDrawer: false },
        );
      });
      controls.appendChild(repoSel);

      const otherPending = snap.summary.other_repos_pending_decisions ?? 0;
      if (selectedRepo !== "" && otherPending > 0) {
        const otherBtn = el("button", "other-repos-pill", msg.otherReposPending(otherPending));
        otherBtn.id = "other-repos-pending-btn";
        otherBtn.type = "button";
        otherBtn.title = msg.otherReposPendingTitle(otherPending);
        otherBtn.addEventListener("click", () => {
          selectedRepo = "";
          void callMutationTool(
            "coord_app_snapshot",
            { repo_root: "", include_done: includeDone },
            { refreshDrawer: false },
          );
        });
        controls.appendChild(otherBtn);
      }
    }

    const langSel = document.createElement("select");
    langSel.id = "lang-select";
    langSel.className = "lang-select";
    langSel.setAttribute("aria-label", msg.langAria);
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
      clearToast();
      saveLocale(next);
      render();
      if (drawerSessionId) renderDrawer();
    });
    controls.appendChild(langSel);

    const doneLabel = el("label", "toggle-ghost");
    const doneChk = document.createElement("input");
    doneChk.type = "checkbox";
    doneChk.checked = includeDone;
    doneChk.addEventListener("change", () => {
      includeDone = doneChk.checked;
      void callMutationTool(
        "coord_app_snapshot",
        { repo_root: selectedRepo, include_done: includeDone },
        { refreshDrawer: false },
      );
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

    const blockedLabel = el("label", "toggle-ghost");
    blockedLabel.title = msg.includeBlockedTitle;
    const blockedChk = document.createElement("input");
    blockedChk.type = "checkbox";
    blockedChk.checked = includeBlocked;
    blockedChk.addEventListener("change", () => {
      includeBlocked = blockedChk.checked;
    });
    blockedLabel.appendChild(blockedChk);
    blockedLabel.appendChild(document.createTextNode(msg.includeBlocked));
    controls.appendChild(blockedLabel);

    const pruneBtn = el("button", "btn-ghost", msg.prune);
    pruneBtn.type = "button";
    pruneBtn.title = msg.pruneTitle;
    pruneBtn.addEventListener("click", () => {
      void callMutationTool(
        "coord_app_prune_stale",
        {
          stale_minutes: 20,
          include_blocked: includeBlocked,
          repo_root: selectedRepo,
          include_done: includeDone,
        },
        { toast: msg.pruneDoneToast },
      );
    });
    controls.appendChild(pruneBtn);

    const refreshBtn = el("button", "btn-primary", msg.refresh);
    refreshBtn.id = "refresh-btn";
    refreshBtn.type = "button";
    refreshBtn.disabled = isMutating;
    refreshBtn.addEventListener("click", () => {
      void callMutationTool(
        "coord_app_snapshot",
        { repo_root: selectedRepo, include_done: includeDone },
        { refreshDrawer: false },
      );
    });
    controls.appendChild(refreshBtn);

    topbar.appendChild(controls);
    const pollBar = el("span", "poll-progress");
    pollBar.setAttribute("aria-hidden", "true");
    topbar.appendChild(pollBar);
    inner.appendChild(topbar);

    if (lastError) inner.appendChild(el("div", "error-banner", lastError));

    if (snap.warnings && snap.warnings.length > 0) {
      const warnBox = el("div", "warning-banner");
      warnBox.setAttribute("role", "status");
      warnBox.appendChild(el("span", "warning-banner-title", msg.warningsTitle));
      const ul = el("ul", "warning-banner-list");
      for (const w of snap.warnings) {
        ul.appendChild(el("li", undefined, w));
      }
      warnBox.appendChild(ul);
      inner.appendChild(warnBox);
    }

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
    if (ksLevel > 0 || ksSafeHalt) {
      const resumeBtn = el("button", "btn-ghost", msg.ksBtnResume);
      resumeBtn.type = "button";
      resumeBtn.title = msg.ksResumeCliHint;
      resumeBtn.addEventListener("click", () => {
        showToast(msg.ksResumeCliHint);
      });
      ksActs.appendChild(resumeBtn);
    }
    const freezeBtn = el("button", "btn-amber");
    freezeBtn.type = "button";
    freezeBtn.disabled = isMutating || ksSafeHalt || ksLevel === 1;
    applyArmedButton(
      freezeBtn,
      "ks:l1",
      msg.ksBtnFreeze,
      () => void setKillSwitch(1, msg.ksReasonFreeze),
      ksSafeHalt ? msg.ksSafeHaltHint : undefined,
    );
    ksActs.appendChild(freezeBtn);

    const stopBtn = el("button", "btn-danger");
    stopBtn.type = "button";
    stopBtn.disabled = isMutating || ksLevel >= 3;
    applyArmedButton(
      stopBtn,
      "ks:l3",
      msg.ksBtnHardStop,
      () => void setKillSwitch(3, msg.ksReasonHardStop),
      ksSafeHalt ? msg.ksSafeHaltHint : undefined,
    );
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
        const liveBubble = document.querySelector("#app .speech-text");
        if (liveBubble && snapshot) {
          liveBubble.textContent = computeMood(snapshot).line;
        }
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

    // Primary Unified Decision Queue
    const decSec = el("section", "decision-section");
    decSec.id = "section-decisions";
    const decHead = el("div", "section-head");
    const decTitleGrp = el("div", "section-title-group");
    decTitleGrp.appendChild(el("span", "section-kicker", "DECISIONS"));
    decTitleGrp.appendChild(el("span", "section-sep", "/"));
    decTitleGrp.appendChild(el("h2", undefined, msg.secDecisions));
    decHead.appendChild(decTitleGrp);
    const decHeadRight = el("div", "decision-head-right");
    const dedupedResolved = dedupeResolvedDecisions(resolvedDecisions);
    const totalDedupedCount = pendingDecisions.length + dedupedResolved.length;
    if (resolvedDecisions.length > 0 || showResolvedDecisions) {
      const filterBtn = el(
        "button",
        "btn-link",
        showResolvedDecisions
          ? `${msg.decPendingOnly} (${pendingDecisions.length})`
          : `${msg.decShowAll} (${totalDedupedCount})`,
      );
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

    const baseEntries: Array<{ card: BoardDecisionCard; priorCount: number }> = showResolvedDecisions
      ? [...pendingDecisions.map((card) => ({ card, priorCount: 0 })), ...dedupedResolved]
      : pendingDecisions.map((card) => ({ card, priorCount: 0 }));

    if (pendingDecisions.length >= 4 || decisionFilter !== "all") {
      const fBar = el("div", "decision-filter-bar");
      fBar.setAttribute("role", "group");
      fBar.setAttribute("aria-label", msg.decFilterAria);
      const countByCat = { policy: 0, traceknot: 0, thread: 0 };
      for (const e of baseEntries) {
        countByCat[classifyDecisionFilter(e.card)] += 1;
      }
      const chips: Array<{ id: DecisionFilter; label: string; count: number }> = [
        { id: "all", label: msg.decFilterAll, count: baseEntries.length },
        { id: "policy", label: msg.decFilterPolicy, count: countByCat.policy },
        { id: "traceknot", label: msg.decFilterTraceknot, count: countByCat.traceknot },
        { id: "thread", label: msg.decFilterThreads, count: countByCat.thread },
      ];
      for (const ch of chips) {
        const active = decisionFilter === ch.id;
        const btn = el("button", `filter-chip${active ? " is-active" : ""}`, `${ch.label} (${ch.count})`);
        btn.type = "button";
        btn.setAttribute("aria-pressed", String(active));
        btn.setAttribute("data-filter-chip", ch.id);
        btn.addEventListener("click", () => {
          decisionFilter = ch.id;
          focusedDecisionIndex = -1;
          render();
        });
        fBar.appendChild(btn);
      }
      decSec.appendChild(fBar);
    }

    const visibleEntries =
      decisionFilter === "all"
        ? baseEntries
        : baseEntries.filter((e) => classifyDecisionFilter(e.card) === decisionFilter);

    if (baseEntries.length === 0) {
      const calm = el("div", "empty-state is-calm");
      calm.appendChild(el("span", "calm-dot"));
      calm.appendChild(document.createTextNode(msg.emptyDecisions));
      decSec.appendChild(calm);
    } else if (visibleEntries.length === 0) {
      const emptyBox = el("div", "empty-state filter-empty-box");
      emptyBox.appendChild(el("span", undefined, msg.decFilterEmpty));
      const resetBtn = el("button", "btn-link", msg.decFilterReset);
      resetBtn.type = "button";
      resetBtn.addEventListener("click", () => {
        decisionFilter = "all";
        render();
      });
      emptyBox.appendChild(resetBtn);
      decSec.appendChild(emptyBox);
    } else {
      // One-click batch approve bar for any goal with >= 2 pending Traceknot obligation cards
      const oblGroups = new Map<string, { count: number; snapshotId: string; contractHash: string; label: string }>();
      for (const entry of visibleEntries) {
        const c = entry.card;
        if (c.status === "pending" && c.source === "traceknot_obligation" && c.goal_id && c.snapshot_id) {
          const prev = oblGroups.get(c.goal_id);
          if (prev) {
            prev.count += 1;
          } else {
            oblGroups.set(c.goal_id, {
              count: 1,
              snapshotId: c.snapshot_id,
              contractHash: c.contract_hash ?? "",
              label: c.session_label || shortID(c.goal_id),
            });
          }
        }
      }
      for (const [gid, grp] of oblGroups.entries()) {
        if (grp.count < 2) continue;
        const bar = el("div", "delivery-gate-banner is-awaiting");
        bar.setAttribute("data-goal-batch-bar", gid);
        bar.appendChild(el("strong", undefined, `${grp.label} (${shortID(gid)})`));
        const batchBtn = el("button", "btn-mint", msg.decApproveAllGoal(grp.count));
        batchBtn.type = "button";
        batchBtn.disabled = isDecisionBusy([`tk-batch:${gid}`]);
        batchBtn.addEventListener("click", () => {
          void approveGoalBatchAction({
            goalId: gid,
            expectedSnapshotId: grp.snapshotId,
            expectedContractHash: grp.contractHash,
            count: grp.count,
          });
        });
        bar.appendChild(batchBtn);
        decSec.appendChild(bar);
      }
      const dList = el("div", "decision-list");
      visibleEntries.forEach((entry, idx) => {
        const cardEl = renderDecisionCard(entry.card, msg, false, entry.priorCount);
        if (idx === focusedDecisionIndex) {
          cardEl.classList.add("kb-focused");
        }
        dList.appendChild(cardEl);
      });
      decSec.appendChild(dList);
    }
    inner.appendChild(decSec);

    // Collapsible Mesh Telemetry Drawer
    const hasTelemetryAttention = autoExpandTelemetry;
    const telemetryDrawer = el(
      "section",
      `telemetry-drawer${telemetryOpen ? " is-open" : ""}${hasTelemetryAttention ? " has-attention" : ""}`,
    );
    telemetryDrawer.id = "mesh-telemetry-drawer";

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
    const addChip = (text: string, cls = "") =>
      tChips.appendChild(el("span", cls ? `telemetry-chip ${cls}` : "telemetry-chip", text));
    addChip(`${msg.tabConflicts} ${conflicts.length}`, conflicts.length > 0 ? "is-alert" : "");
    addChip(
      `${msg.tabSessions} ${snap.sessions.length}${stalledCount > 0 ? ` · ${msg.stalledBadge} ${stalledCount}` : ""}`,
      stalledCount > 0 ? "is-warn" : "",
    );
    addChip(`${msg.tabThreads} ${snap.threads.length}`);
    addChip(`${msg.tabLocks} ${snap.locks.length + snap.handoffs.length}`);
    addChip(`${msg.chipTrain} ${trainItems.length}`, failedTrainCount > 0 ? "is-alert" : "");
    addChip(`${msg.chipGoals} ${goals.length}`, failedGoalCount > 0 ? "is-alert" : "");
    addChip(`${msg.chipInv} ${invariants.length}`);
    addChip(`${msg.chipHeal} ${healingJobs.length}`, failedHealingCount > 0 ? "is-alert" : "");
    if (frictionTotal > 0) {
      const fChip = el("span", "telemetry-chip is-warn", `${msg.chipFriction} ${frictionTotal}`);
      fChip.setAttribute("data-telemetry-chip", "friction");
      tChips.appendChild(fChip);
    }
    tChips.appendChild(el("span", "btn-link", telemetryOpen ? msg.telemetryCollapse : msg.telemetryExpand));
    drawerToggle.appendChild(tChips);
    telemetryDrawer.appendChild(drawerToggle);

    const telemetryBody = el("div", "telemetry-body");
    if (!telemetryOpen) telemetryBody.hidden = true;

    // Narrow-mode Tabs
    const tabs = el("nav", "tab-bar");
    tabs.setAttribute("aria-label", msg.tabsAria);
    const tabDefs: Array<{ id: NarrowTab; label: string; count: number }> = [
      { id: "sessions", label: msg.tabSessions, count: snap.sessions.length },
      { id: "conflicts", label: msg.tabConflicts, count: conflicts.length },
      { id: "threads", label: msg.tabThreads, count: snap.threads.length },
      { id: "locks", label: msg.tabLocks, count: snap.locks.length + snap.handoffs.length },
      { id: "kernel", label: msg.tabKernel, count: goals.length + trainItems.length + invariants.length + healingJobs.length },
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
    telemetryBody.appendChild(tabs);

    const grid = el("main", "board-grid");
    const leftCol = el("div", "col-stack");
    const rightCol = el("div", "col-stack");

    // Conflicts & Active Waivers Section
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
        if (c.waived) {
          tg.appendChild(el("span", "badge mint", msg.conflictWaivedBadge));
        }
        row.appendChild(tg);

        const acts = el("div", "controls");
        const inspABtn = el("button", "btn-link", msg.conflictInspectA);
        inspABtn.type = "button";
        inspABtn.setAttribute("data-trigger-key", `conflict-a-${c.key}`);
        inspABtn.addEventListener("click", () => void openDrawer(c.a.session.session_id, "", inspABtn));
        acts.appendChild(inspABtn);

        const inspBBtn = el("button", "btn-link", msg.conflictInspectB);
        inspBBtn.type = "button";
        inspBBtn.setAttribute("data-trigger-key", `conflict-b-${c.key}`);
        inspBBtn.addEventListener("click", () => void openDrawer(c.bId, "", inspBBtn));
        acts.appendChild(inspBBtn);

        const waiveFormKey = `waive:${c.key}`;
        const waiveBtn = el("button", "btn-amber", msg.conflictWaiveBtn);
        waiveBtn.type = "button";
        waiveBtn.addEventListener("click", () => {
          openInlineFormKey = openInlineFormKey === waiveFormKey ? "" : waiveFormKey;
          render();
        });
        acts.appendChild(waiveBtn);

        const markPeerBtn = el("button", "btn-danger");
        markPeerBtn.type = "button";
        applyArmedButton(
          markPeerBtn,
          `peer-done:${c.key}`,
          msg.conflictMarkPeerDone(shortID(c.bId)),
          () => {
            void callMutationTool(
              "coord_app_mark_session_done",
              {
                session_id: c.bId,
                repo_root: selectedRepo,
                include_done: includeDone,
              },
              { toast: msg.markDoneToast(shortID(c.bId)) },
            );
          },
          c.bId,
        );
        acts.appendChild(markPeerBtn);

        if (canMessage) {
          const askBtn = el("button", "btn-primary", msg.requestSync);
          askBtn.type = "button";
          askBtn.addEventListener("click", () => {
            const pathTxt = (c.mergeFiles.length > 0 ? c.mergeFiles : c.paths).slice(0, 5).join(", ") || msg.sharedResource;
            void askCoordMessage(msg.syncPrompt(shortID(c.a.session.session_id), shortID(c.bId), sevLabel, pathTxt));
          });
          acts.appendChild(askBtn);
        }
        row.appendChild(acts);
        card.appendChild(row);

        if (c.severity === "merge_conflict") {
          const warn = el("div", "conflict-warning-banner", msg.conflictMergeWarning);
          warn.setAttribute("role", "alert");
          card.appendChild(warn);
        }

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
        for (const wid of c.waiverIds) plist.appendChild(el("span", "meta-tag", `waiver:${shortID(wid)}`));
        card.appendChild(plist);

        if (openInlineFormKey === waiveFormKey) {
          const prefixKey = `waive-prefix-${c.key}`;
          const reasonKey = `waive-reason-${c.key}`;
          const ttlKey = `waive-ttl-${c.key}`;
          const form = el("form", "inline-form");

          const prefixInp = el("input", "note-input");
          prefixInp.type = "text";
          prefixInp.required = true;
          prefixInp.placeholder = msg.conflictWaivePrefixPlaceholder;
          prefixInp.setAttribute("aria-label", msg.conflictWaivePrefixPlaceholder);
          bindDraftInput(prefixInp, prefixKey, c.paths[0] ?? "");

          const reasonInp = el("input", "note-input");
          reasonInp.type = "text";
          reasonInp.required = true;
          reasonInp.placeholder = msg.conflictWaiveReasonPlaceholder;
          reasonInp.setAttribute("aria-label", msg.conflictWaiveReasonPlaceholder);
          bindDraftInput(reasonInp, reasonKey);

          const fRow = el("div", "inline-form-row");
          const ttlLbl = el("label", "field-label");
          ttlLbl.appendChild(document.createTextNode(msg.conflictWaiveTtlLabel));
          const ttlInp = el("input", "ttl-input");
          ttlInp.type = "number";
          ttlInp.min = "1";
          ttlInp.max = "1440";
          ttlInp.setAttribute("aria-label", msg.conflictWaiveTtlLabel);
          bindDraftInput(ttlInp, ttlKey, "60");
          ttlLbl.appendChild(ttlInp);
          fRow.appendChild(ttlLbl);

          const fActs = el("div", "inline-form-actions");
          const subBtn = el("button", "btn-amber", msg.conflictConfirmWaive);
          subBtn.type = "submit";
          const canBtn = el("button", "btn-ghost", msg.cancelBtn);
          canBtn.type = "button";
          canBtn.addEventListener("click", () => {
            openInlineFormKey = "";
            render();
          });
          fActs.appendChild(subBtn);
          fActs.appendChild(canBtn);
          fRow.appendChild(fActs);

          form.appendChild(prefixInp);
          form.appendChild(reasonInp);
          form.appendChild(fRow);
          form.addEventListener("submit", (ev) => {
            ev.preventDefault();
            const prefix = prefixInp.value.trim();
            const reason = reasonInp.value.trim();
            if (!prefix || !reason) return;
            const ttlMinutes = Number(ttlInp.value) || 60;
            openInlineFormKey = "";
            drafts.delete(prefixKey);
            drafts.delete(reasonKey);
            drafts.delete(ttlKey);
            void callMutationTool(
              "coord_app_waive_conflict",
              {
                repo_root: c.a.session.repo_root,
                filter_repo: selectedRepo,
                session_a: c.a.session.session_id,
                session_b: c.bId,
                path_prefix: prefix,
                reason,
                ttl_minutes: ttlMinutes,
                include_done: includeDone,
              },
              { toast: msg.conflictWaivedToast(prefix) },
            );
          });
          card.appendChild(form);
        }

        conflictSec.appendChild(card);
      }
    }

    if (waivers.length > 0) {
      const wHead = makeSectionHead("WAIVERS", msg.secWaivers, waivers.length);
      wHead.style.marginTop = "6px";
      conflictSec.appendChild(wHead);
      const wList = el("div", "waiver-list");
      for (const w of waivers) {
        const wCard = el("article", "waiver-card");
        const wTop = el("div", "card-row");
        const wLeft = el("div", "card-title-group");
        wLeft.appendChild(el("span", "badge mint", msg.conflictWaivedBadge));
        wLeft.appendChild(el("span", "sid-badge", `${shortID(w.session_a)} ↔ ${shortID(w.session_b)}`));
        wLeft.appendChild(el("span", "meta-tag", w.path_prefix));
        wTop.appendChild(wLeft);
        const revBtn = el("button", "btn-danger", msg.waiverRevokeBtn);
        revBtn.type = "button";
        revBtn.addEventListener("click", () => {
          void callMutationTool(
            "coord_app_revoke_waiver",
            { waiver_id: w.waiver_id, repo_root: selectedRepo, include_done: includeDone },
            { toast: msg.waiverRevokedToast },
          );
        });
        wTop.appendChild(revBtn);
        wCard.appendChild(wTop);
        const wMeta = el("div", "card-row");
        wMeta.appendChild(el("span", "summary-note", `${w.reason} (${msg.waiverGrantedBy(w.granted_by)})`));
        const cd = el("span", "meta-tag countdown", formatCountdown(w.expires_at));
        cd.setAttribute("data-expires-at", w.expires_at);
        wMeta.appendChild(cd);
        wCard.appendChild(wMeta);
        wList.appendChild(wCard);
      }
      conflictSec.appendChild(wList);
    }
    leftCol.appendChild(conflictSec);

    // Sessions Section
    const sessSec = el("section", "section-block");
    sessSec.id = "section-sessions";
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
        const sGoals = goalsBySession.get(s.session_id) ?? [];
        const primaryGoal = sGoals.find((g) => g.state === "locked") ?? sGoals[0];
        const totalDefects = sGoals.reduce((acc, g) => acc + (g.open_defect_count || 0), 0);
        const pendingDecCount = pendingDecisionsBySession.get(s.session_id) ?? 0;

        const card = el("article", "card");
        card.setAttribute("data-session-id", s.session_id);
        const row = el("div", "card-row");
        const tg = el("div", "card-title-group");

        const sidBtn = el("button", "session-id-btn", shortID(s.session_id));
        sidBtn.type = "button";
        sidBtn.setAttribute("data-trigger-key", `sess-id-${s.session_id}`);
        sidBtn.addEventListener("click", () => void openDrawer(s.session_id, primaryGoal?.goal_id ?? "", sidBtn));
        tg.appendChild(sidBtn);

        tg.appendChild(el("span", `badge ${stTone}`, stLabel));
        if (rs.stalled && s.status !== "done") {
          const stalledBadge = el("span", "badge amber", msg.stalledBadge);
          if (rs.stalled_reason) stalledBadge.title = rs.stalled_reason;
          tg.appendChild(stalledBadge);
        }
        if (primaryGoal) {
          const gDisp = goalBadgeDisplay(primaryGoal.last_verdict, primaryGoal.state, primaryGoal.awaiting_approval, msg);
          tg.appendChild(
            el(
              "span",
              `badge ${gDisp.tone}`,
              `${gDisp.label} ${primaryGoal.passed_count}/${primaryGoal.mandatory_count}`,
            ),
          );
        }
        if (totalDefects > 0) {
          tg.appendChild(el("span", "badge coral", `${totalDefects} ${msg.goalDef}`));
        }
        if (pendingDecCount > 0) {
          tg.appendChild(el("span", "badge amber", msg.pendingDecBadge(pendingDecCount)));
        }
        row.appendChild(tg);

        const rightActs = el("div", "controls");
        rightActs.appendChild(el("span", "brand-sub", formatRelative(s.heartbeat_at)));

        const inspectBtn = el("button", "btn-ghost", msg.inspectBtn);
        inspectBtn.type = "button";
        inspectBtn.setAttribute("data-trigger-key", `sess-inspect-${s.session_id}`);
        inspectBtn.addEventListener("click", () => void openDrawer(s.session_id, primaryGoal?.goal_id ?? "", inspectBtn));
        rightActs.appendChild(inspectBtn);

        const copyBtn = el("button", "btn-link", msg.copyLinkBtn);
        copyBtn.type = "button";
        copyBtn.title = msg.copyLinkTitle(s.session_id);
        copyBtn.addEventListener("click", () => void copyConversationLink(s.session_id));
        rightActs.appendChild(copyBtn);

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
              const inp = document.getElementById(`note-input-${s.session_id}`);
              if (inp instanceof HTMLInputElement) inp.focus();
            }
          });
          rightActs.appendChild(memoBtn);

          const doneBtn = el("button", "btn-link");
          doneBtn.type = "button";
          applyArmedButton(doneBtn, `done:${s.session_id}`, msg.doneBtn, () => {
            void callMutationTool(
              "coord_app_mark_session_done",
              {
                session_id: s.session_id,
                repo_root: selectedRepo,
                include_done: includeDone,
              },
              { toast: msg.markDoneToast(shortID(s.session_id)) },
            );
          });
          rightActs.appendChild(doneBtn);
        }
        row.appendChild(rightActs);
        card.appendChild(row);

        const displayTitle =
          s.title?.trim() || primaryGoal?.summary?.trim() || s.branch?.trim() || shortID(s.session_id);
        const titleBtn = el("button", "session-title-btn", displayTitle);
        titleBtn.type = "button";
        titleBtn.title = displayTitle;
        titleBtn.setAttribute("data-trigger-key", `sess-title-${s.session_id}`);
        titleBtn.addEventListener("click", () => void openDrawer(s.session_id, primaryGoal?.goal_id ?? "", titleBtn));
        card.appendChild(titleBtn);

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
            dis.addEventListener("click", () =>
              void callMutationTool("coord_app_dismiss_note", {
                id: n.id,
                repo_root: selectedRepo,
                include_done: includeDone,
              }),
            );
            nRow.appendChild(dis);
            nList.appendChild(nRow);
          }
          card.appendChild(nList);
        }

        if (noteComposerSession === s.session_id) {
          const noteId = `note-input-${s.session_id}`;
          const form = el("form", "note-form");
          const inp = document.createElement("input");
          inp.type = "text";
          inp.className = "note-input";
          inp.maxLength = 300;
          inp.placeholder = msg.notePlaceholder;
          inp.setAttribute("aria-label", msg.notePlaceholder);
          bindDraftInput(inp, noteId);
          form.appendChild(inp);
          const submit = el("button", "btn-primary", msg.sendBtn);
          submit.type = "submit";
          form.appendChild(submit);
          form.addEventListener("submit", (ev) => {
            ev.preventDefault();
            const val = inp.value.trim();
            if (!val) return;
            noteComposerSession = "";
            drafts.delete(noteId);
            void callMutationTool("coord_app_add_note", {
              session_id: s.session_id,
              note: val,
              repo_root: selectedRepo,
              include_done: includeDone,
            });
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
    threadSec.id = "section-threads";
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
        card.setAttribute("data-thread-id", th.thread_id);
        const row = el("div", "card-row");
        const tg = el("div", "card-title-group");
        tg.appendChild(el("span", "idx-num", pad2(idx + 1)));
        tg.appendChild(el("span", `badge ${tTone}`, tLabel));
        tg.appendChild(el("span", "sid-badge", `${shortID(th.initiator_session)} ↔ ${shortID(th.target_session)}`));
        row.appendChild(tg);

        const steps = el("span", "round-steps");
        steps.title = msg.roundTitle(th.current_round, 3);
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

        if (th.status === "open" || th.status === "escalated") {
          const thBusy = isDecisionBusy([`thread:${th.thread_id}`]);
          const noteId = `thread-note-${th.thread_id}`;
          const thActions = el("div", "decision-footer");
          const inp = el("input", "note-input");
          inp.type = "text";
          inp.placeholder = msg.threadNotePlaceholder;
          inp.setAttribute("aria-label", msg.threadNotePlaceholder);
          bindDraftInput(inp, noteId);
          thActions.appendChild(inp);

          const btns = el("div", "decision-actions");
          const agreeBtn = el("button", "btn-mint", msg.threadForceAgree);
          agreeBtn.type = "button";
          agreeBtn.disabled = thBusy;
          agreeBtn.addEventListener("click", () => {
            void resolveThreadAction(th.thread_id, "agreed", drafts.get(noteId) ?? "", undefined, noteId);
          });
          btns.appendChild(agreeBtn);

          const expireBtn = el("button", "btn-danger", msg.threadExpire);
          expireBtn.type = "button";
          expireBtn.disabled = thBusy;
          expireBtn.addEventListener("click", () => {
            void resolveThreadAction(th.thread_id, "expired", drafts.get(noteId) ?? "", undefined, noteId);
          });
          btns.appendChild(expireBtn);
          thActions.appendChild(btns);
          card.appendChild(thActions);
        }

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
          void callMutationTool("coord_app_release_lock", {
            repo_root: lk.repo_root,
            filter_repo: selectedRepo,
            resource: lk.resource,
            include_done: includeDone,
          });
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

    // Traceknot Goal Contracts (leftCol, visible on sessions & kernel tabs)
    if (goals.length > 0) {
      const goalSec = el("section", "section-block");
      if (activeTab !== "kernel" && activeTab !== "sessions") goalSec.setAttribute("data-hidden-narrow", "true");
      goalSec.appendChild(makeSectionHead("TRACEKNOT GOALS", msg.secGoals, goals.length));
      const list = el("div", "kernel-card-list");
      for (const g of goals) {
        const card = el("article", "card kernel-row-card");
        const row = el("div", "card-row");
        const tg = el("div", "card-title-group");
        tg.appendChild(el("span", "sid-badge", shortID(g.goal_id)));
        const gDisp = goalBadgeDisplay(g.last_verdict, g.state, g.awaiting_approval, msg);
        tg.appendChild(el("span", `badge ${gDisp.tone}`, gDisp.label));
        tg.appendChild(el("span", "meta-tag", `${g.assurance} · ${g.state}`));
        tg.appendChild(el("span", "meta-tag", `${g.passed_count}/${g.mandatory_count} ${msg.goalObl}`));
        if (g.open_defect_count > 0) {
          tg.appendChild(el("span", "badge coral", `${g.open_defect_count} ${msg.goalDef}`));
        }
        if (localActiveVerifies.has(g.goal_id)) {
          tg.appendChild(el("span", "badge lav", msg.drawerVerifyRunning));
        }
        row.appendChild(tg);

        const gActs = el("div", "controls");
        const inspBtn = el("button", "btn-ghost", msg.inspectBtn);
        inspBtn.type = "button";
        inspBtn.setAttribute("data-trigger-key", `goal-inspect-${g.goal_id}`);
        inspBtn.addEventListener("click", () => void openDrawer(g.session_id, g.goal_id, inspBtn));
        gActs.appendChild(inspBtn);

        const unlockKey = `unlock:${g.goal_id}`;
        if (g.state === "locked") {
          const unlockBtn = el("button", "btn-danger", msg.goalUnlock);
          unlockBtn.type = "button";
          unlockBtn.addEventListener("click", () => {
            openInlineFormKey = openInlineFormKey === unlockKey ? "" : unlockKey;
            render();
          });
          gActs.appendChild(unlockBtn);
        }
        row.appendChild(gActs);
        card.appendChild(row);
        card.appendChild(el("div", "summary-note", g.summary));
        const meta = el("div", "meta-row");
        meta.appendChild(el("span", "meta-tag", `sess:${shortID(g.session_id)}`));
        if (g.branch) meta.appendChild(el("span", "branch-text", g.branch));
        if (g.last_head_sha) meta.appendChild(el("span", "meta-tag", `head:${shortHash(g.last_head_sha)}`));
        if (g.state === "locked" && g.awaiting_approval && g.awaiting_approval_ids && g.awaiting_approval_ids.length > 0) {
          meta.appendChild(
            el("span", "meta-tag is-wait", `${msg.goalAwaitingApproval}: ${g.awaiting_approval_ids.join(", ")}`),
          );
        } else if (g.unmet_ids && g.unmet_ids.length > 0) {
          meta.appendChild(el("span", "meta-tag is-behind", `${msg.goalUnmet}: ${g.unmet_ids.join(", ")}`));
        }
        card.appendChild(meta);

        if (g.state === "locked" && openInlineFormKey === unlockKey) {
          const reasonKey = `unlock-reason-${g.goal_id}`;
          const form = el("form", "note-form");
          const input = el("input", "note-input");
          input.type = "text";
          input.placeholder = msg.goalUnlockPlaceholder;
          input.setAttribute("aria-label", msg.goalUnlockPlaceholder);
          input.required = true;
          bindDraftInput(input, reasonKey);
          const confirmBtn = el("button", "btn-danger", msg.goalConfirmUnlock);
          confirmBtn.type = "submit";
          const cancelBtn = el("button", "btn-ghost", msg.cancelBtn);
          cancelBtn.type = "button";
          cancelBtn.addEventListener("click", () => {
            openInlineFormKey = "";
            render();
          });
          form.addEventListener("submit", (ev) => {
            ev.preventDefault();
            const reason = input.value.trim();
            if (!reason) return;
            openInlineFormKey = "";
            drafts.delete(reasonKey);
            void callMutationTool(
              "coord_app_unlock_goal",
              {
                goal_id: g.goal_id,
                reason,
                repo_root: selectedRepo,
                include_done: includeDone,
              },
              { toast: msg.goalUnlockedToast(shortID(g.goal_id)), wakeupToast: true },
            );
          });
          form.appendChild(input);
          form.appendChild(confirmBtn);
          form.appendChild(cancelBtn);
          card.appendChild(form);
        }
        list.appendChild(card);
      }
      goalSec.appendChild(list);
      leftCol.appendChild(goalSec);
    }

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

    const frictionSec = el("section", "section-block");
    frictionSec.id = "section-friction";
    frictionSec.setAttribute("data-section", "friction");
    frictionSec.appendChild(makeSectionHead("FRICTION", msg.secFriction, frictionTotal));
    if (frictionTotal === 0 && frictionRules.length === 0 && frictionRecent.length === 0) {
      frictionSec.appendChild(el("div", "empty-state", msg.emptyFriction));
    } else {
      if (frictionRules.length > 0) {
        frictionSec.appendChild(el("h3", "friction-subheading", msg.frictionTopRules));
        const rList = el("div", "friction-rule-list");
        for (const stat of frictionRules.slice(0, 10)) {
          const sampleTarget =
            (stat.sample_target && stat.sample_target.trim()) ||
            frictionRecent.find((r) => r.rule === stat.rule && r.hook_event === stat.hook_event && r.target)?.target ||
            frictionRecent.find((r) => r.rule === stat.rule && r.target)?.target ||
            "";
          const row = el("div", "card kernel-row-card friction-rule-row");
          const top = el("div", "card-row");
          const tg = el("div", "card-title-group");
          tg.appendChild(el("span", `badge ${stat.count >= 5 ? "coral" : "amber"}`, `×${stat.count}`));
          tg.appendChild(el("span", "friction-rule-name", stat.rule));
          if (stat.hook_event) {
            tg.appendChild(el("span", "meta-tag", stat.hook_event));
          }
          top.appendChild(tg);
          row.appendChild(top);
          if (sampleTarget) {
            const tgt = el("span", "friction-target", sampleTarget);
            tgt.title = sampleTarget;
            row.appendChild(tgt);
          }
          rList.appendChild(row);
        }
        frictionSec.appendChild(rList);
      }
      if (frictionRecent.length > 0) {
        frictionSec.appendChild(el("h3", "friction-subheading", msg.frictionRecent));
        const recList = el("div", "friction-recent-list");
        for (const rec of frictionRecent.slice(0, 15)) {
          const item = el("div", "card kernel-row-card friction-recent-item");
          const top = el("div", "card-row");
          const tg = el("div", "card-title-group");
          if (rec.hook_event) tg.appendChild(el("span", "badge neutral", rec.hook_event));
          tg.appendChild(el("span", "friction-rule-name", rec.rule));
          if (rec.session_id) tg.appendChild(el("span", "sid-badge", shortID(rec.session_id)));
          top.appendChild(tg);
          top.appendChild(el("span", "brand-sub", formatRelative(rec.created_at)));
          item.appendChild(top);
          if (rec.target) {
            const tgt = el("span", "friction-target", rec.target);
            tgt.title = rec.target;
            item.appendChild(tgt);
          }
          if (rec.reason) {
            item.appendChild(el("p", "summary-note friction-reason", rec.reason));
          }
          recList.appendChild(item);
        }
        frictionSec.appendChild(recList);
      }
    }
    kernelRight.appendChild(frictionSec);
    rightCol.appendChild(kernelRight);

    grid.appendChild(leftCol);
    grid.appendChild(rightCol);
    telemetryBody.appendChild(grid);
    telemetryDrawer.appendChild(telemetryBody);
    inner.appendChild(telemetryDrawer);

    const footerHint = el("footer", "board-footer", msg.shortcutHint);
    inner.appendChild(footerHint);

    const activeEl = document.activeElement;
    const activeInApp =
      activeEl instanceof HTMLInputElement && root.contains(activeEl) && activeEl.id
        ? { id: activeEl.id, start: activeEl.selectionStart, end: activeEl.selectionEnd }
        : null;

    root.replaceChildren(inner);

    if (activeInApp) {
      const restored = document.getElementById(activeInApp.id);
      if (restored instanceof HTMLInputElement) {
        restored.focus();
        if (activeInApp.start !== null && activeInApp.end !== null) {
          try {
            restored.setSelectionRange(activeInApp.start, activeInApp.end);
          } catch {
            // Ignore inputs like type="number" that do not support selectionRange.
          }
        }
      }
    }
  }

  function schedulePolling(): void {
    if (refreshTimer) {
      window.clearInterval(refreshTimer);
      refreshTimer = undefined;
    }
    if (!autoRefresh) return;
    refreshTimer = window.setInterval(() => {
      if (document.hidden || isPolling) return;
      void pollOnce();
    }, pollIntervalMs);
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
        if (snapshot) {
          render();
          if (drawerSessionId) renderDrawer();
        }
      }
    }
  }

  client.setToolInputHandler?.(() => {
    if (!snapshot) render();
  });
  client.setToolResultHandler?.((result) => {
    const next = extractSnapshot(result);
    if (next) {
      applySnapshot(next);
      lastError = "";
      render();
    }
  });
  client.setHostContextChangedHandler?.((ctx) => {
    applyHostContext(ctx);
  });

  async function boot(): Promise<void> {
    document.addEventListener("keydown", handleDocumentKeydown);
    document.addEventListener("click", handleDocumentClick);
    try {
      await client.connect();
      applyHostContext(client.getHostContext());
      canMessage = Boolean(client.getHostCapabilities()?.message);
      if (!snapshot) {
        await pollOnce();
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

  function destroy(): void {
    document.removeEventListener("keydown", handleDocumentKeydown);
    document.removeEventListener("click", handleDocumentClick);
    if (armedActionTimer) window.clearTimeout(armedActionTimer);
    if (refreshTimer) window.clearInterval(refreshTimer);
    if (tickTimer) window.clearInterval(tickTimer);
    if (quipTimer) window.clearTimeout(quipTimer);
    if (toastTimer) window.clearTimeout(toastTimer);
    if (highlightTimer) window.clearTimeout(highlightTimer);
    armedActionTimer = undefined;
    armedActionKey = "";
    refreshTimer = undefined;
    tickTimer = undefined;
    quipTimer = undefined;
    toastTimer = undefined;
    highlightTimer = undefined;
    closeDrawer(false);
  }

  return {
    boot,
    destroy,
    pollOnce,
    render,
    renderDrawer,
    openDrawer,
    closeDrawer,
    getState: () => ({
      snapshot,
      isPolling,
      isMutating,
      pollSeq,
      mutationSeq,
      drawerSessionId,
      selectedRepo,
      locale: currentLocale,
      drafts,
    }),
  };
}

if (
  typeof document !== "undefined" &&
  document.getElementById("app") &&
  Reflect.get(globalThis, "__COORD_DISABLE_AUTO_BOOT__") !== true
) {
  const controller = createBoardController();
  void controller.boot();
}
