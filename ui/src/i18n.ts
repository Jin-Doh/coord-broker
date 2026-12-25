export type Locale = "en" | "ko" | "zh" | "ja";

export const LOCALE_OPTIONS: Array<{ code: Locale; label: string }> = [
  { code: "en", label: "EN" },
  { code: "ko", label: "한국어" },
  { code: "zh", label: "中文" },
  { code: "ja", label: "日本語" },
];

export const LOCALE_STORAGE_KEY = "coord_locale";

export interface Messages {
  htmlLang: string;
  pageTitle: string;
  brandTitle: string;
  live: string;
  paused: string;
  langAria: string;
  repoFilterAria: string;
  repoAll: string;
  otherReposPending: (count: number) => string;
  otherReposPendingTitle: (count: number) => string;
  confirmArmed: string;
  pruneDoneToast: string;
  markDoneToast: (id: string) => string;
  goalUnlockedToast: (id: string) => string;
  wakeupTriggered: string;
  wakeupMoreApprovalsPending: string;
  wakeupAlreadyRunning: string;
  decFilterAria: string;
  decFilterAll: string;
  decFilterPolicy: string;
  decFilterTraceknot: string;
  decFilterThreads: string;
  decFilterEmpty: string;
  decFilterReset: string;
  shortcutHint: string;
  includeDone: string;
  includeBlocked: string;
  includeBlockedTitle: string;
  autoOn: string;
  autoOff: string;
  motionPause: string;
  motionPlay: string;
  prune: string;
  pruneTitle: string;
  refresh: string;
  retry: string;
  loading: string;
  genericError: string;
  compact: string;
  expand: string;
  mascotTitle: string;
  mascotAria: (mood: string) => string;
  heroAria: string;
  jumpToConflicts: string;
  ribbonMerge: (count: number, a: string, b: string) => string;
  ribbonOverlap: (count: number, a: string, b: string) => string;
  moodLabels: { idle: string; alert: string; sync: string; celebrate: string };
  briefAlertMerge: (count: number) => string;
  briefAlertOverlap: (count: number) => string;
  briefSync: (count: number) => string;
  briefEmpty: string;
  briefStalled: (count: number) => string;
  briefBehind: (count: number) => string;
  briefClean: (count: number) => string;
  stalledBadge: string;
  quips: string[];
  statSessions: string;
  statConflicts: string;
  statThreads: string;
  statLocks: string;
  tabsAria: string;
  tabSessions: string;
  tabConflicts: string;
  tabThreads: string;
  tabLocks: string;
  tabKernel: string;
  // Kill switch & budgets
  ksAria: string;
  ksNominal: string;
  ksL1: string;
  ksL2: string;
  ksL3: string;
  ksSafeHalt: string;
  ksEpoch: (epoch: number) => string;
  ksBtnFreeze: string;
  ksBtnHardStop: string;
  ksBtnResume: string;
  ksReasonFreeze: string;
  ksReasonHardStop: string;
  ksReasonResume: string;
  ksSafeHaltHint: string;
  ksResumeCliHint: string;
  ksUpdatedToast: (levelLabel: string) => string;
  budgetPr: string;
  budgetTokens: string;
  budgetHealers: string;
  budgetRefresh: string;
  budgetEmpty: string;
  budgetUpdatedToast: string;
  // Briefings for kernel state
  briefSafeHalt: string;
  briefKillSwitch: (levelLabel: string) => string;
  briefDecisions: (count: number) => string;
  statDecisions: string;
  // Decision Queue
  secDecisions: string;
  emptyDecisions: string;
  decShowAll: string;
  decPendingOnly: string;
  decApprove: string;
  decReject: string;
  decDowngrade: string;
  decNoteToggle: string;
  decNotePlaceholder: string;
  decTimelineBtn: string;
  decTimelineHide: string;
  decTimelineLoading: string;
  decTimelineEmpty: string;
  decTimelineError: (msg: string) => string;
  decTimelineFrame: (idx: number, total: number) => string;
  decTimelinePrev: string;
  decTimelineNext: string;
  decEvidenceRaw: string;
  decNoEvidence: string;
  decResolvedToast: (verdict: string) => string;
  decOperatorSigHint: (decisionId: string) => string;
  decAstLabel: string;
  decTreeLabel: string;
  decPayloadLabel: string;
  decSecretRule: string;
  decSecretLocation: string;
  decSecretOneShot: string;
  decApproveObligation: string;
  decApproveAllGoal: (count: number) => string;
  decAcceptRisk: string;
  decInspectSession: string;
  decForceAgree: string;
  decExpireThread: string;
  decJumpToQueue: string;
  decLinkedBadge: (decisionId: string) => string;
  decHitCount: (count: number) => string;
  decPriorCount: (count: number) => string;
  decSourceLabels: Record<string, string>;
  decKindLabels: Record<string, string>;
  decStatusLabels: Record<string, string>;
  // Warnings & Telemetry chips
  warningsTitle: string;
  chipTrain: string;
  chipGoals: string;
  chipInv: string;
  chipHeal: string;
  chipFriction: string;
  // Traceknot Goals & Session Detail Drawer
  secGoals: string;
  goalObl: string;
  goalDef: string;
  goalUnlock: string;
  goalUnmet: string;
  goalAwaitingApproval: string;
  drawerGateAwaitingApproval: (count: number, ids: string) => string;
  goalUnlockPlaceholder: string;
  goalConfirmUnlock: string;
  cancelBtn: string;
  inspectBtn: string;
  copyLinkBtn: string;
  pendingDecBadge: (n: number) => string;
  drawerBack: string;
  drawerClose: string;
  drawerTitle: (id: string) => string;
  drawerLoading: string;
  drawerRefresh: string;
  drawerMeta: string;
  drawerGoals: string;
  drawerDecisions: string;
  drawerThreads: string;
  drawerWaivers: string;
  drawerEmptyGoals: string;
  drawerEmptyDecisions: string;
  drawerBasis: string;
  drawerObligations: string;
  drawerEvidence: string;
  drawerDefects: string;
  drawerRiskAcceptances: string;
  drawerDeliveryGate: string;
  drawerGateAllowed: string;
  drawerGateBlocked: string;
  drawerSnapshotMatched: string;
  drawerSnapshotStale: string;
  drawerContractMatched: string;
  drawerWorktreeClean: string;
  drawerWorktreeDirty: string;
  drawerReverify: string;
  drawerVerifyRunning: string;
  drawerVerifyStartedToast: (goalId: string) => string;
  drawerVerifyAlreadyRunningToast: (goalId: string) => string;
  drawerUnlockGoal: string;
  drawerUnlockedBy: (by: string, reason: string) => string;
  drawerApproveObligation: string;
  drawerOblSummaryPlaceholder: string;
  drawerConfirmApprove: string;
  drawerOblApprovedToast: (oblId: string) => string;
  drawerGoalBatchApprovedToast: (count: number, goalId: string) => string;
  drawerOutputExcerpt: string;
  drawerExpectedResult: string;
  drawerMinIndependence: string;
  drawerRejectionReasons: string;
  drawerAcceptRisk: string;
  drawerRiskReasonPlaceholder: string;
  drawerRiskMitigationPlaceholder: string;
  drawerRiskTtlLabel: string;
  drawerConfirmAcceptRisk: string;
  drawerRiskAcceptedToast: (targetId: string) => string;
  // Conflict Waivers & Thread Intervention
  conflictMergeWarning: string;
  conflictWaivedBadge: string;
  conflictWaiveBtn: string;
  conflictWaivePrefixPlaceholder: string;
  conflictWaiveReasonPlaceholder: string;
  conflictWaiveTtlLabel: string;
  conflictConfirmWaive: string;
  conflictWaivedToast: (prefix: string) => string;
  conflictMarkPeerDone: (peerId: string) => string;
  conflictInspectA: string;
  conflictInspectB: string;
  secWaivers: string;
  waiverRevokeBtn: string;
  waiverRevokedToast: string;
  waiverGrantedBy: (by: string) => string;
  threadForceAgree: string;
  threadExpire: string;
  threadNotePlaceholder: string;
  threadResolvedToast: (resolution: string) => string;
  roundTitle: (cur: number, max: number) => string;
  // Collapsible Telemetry Drawer
  telemetryTitle: string;
  telemetryExpand: string;
  telemetryCollapse: string;
  telemetryAutoTag: string;
  // Kernel telemetry sections
  secTrain: string;
  emptyTrain: string;
  secInvariants: string;
  emptyInvariants: string;
  secHealing: string;
  emptyHealing: string;
  secFriction: string;
  emptyFriction: string;
  frictionTopRules: string;
  frictionRecent: string;
  trainEjections: (n: number) => string;
  invHits: (trueHits: number, overrideHits: number) => string;
  healRetries: (n: number) => string;
  healDepth: (n: number) => string;
  copiedHashToast: (h: string) => string;
  secConflicts: string;
  secSessions: string;
  secThreads: string;
  secLocks: string;
  secHandoffs: string;
  emptyConflicts: string;
  emptySessions: string;
  emptyThreads: string;
  emptyLocks: string;
  emptyHandoffs: string;
  sevMerge: string;
  sevClean: string;
  sevOverlap: string;
  sevDetailMerge: (n: number) => string;
  sevDetailClean: string;
  sevDetailOverlap: string;
  requestSync: string;
  syncPrompt: (a: string, b: string, sev: string, paths: string) => string;
  sharedResource: string;
  chipMergeTitle: string;
  chipTitle: string;
  openEditor: string;
  openEditorTitle: string;
  openEditorOk: (editor: string, target: string) => string;
  openEditorFail: string;
  copyLinkTitle: (id: string) => string;
  copiedLinkToast: string;
  copiedPathToast: (p: string) => string;
  openedFileToast: (p: string) => string;
  sentMsgToast: string;
  cannotMsgToast: string;
  noteBtn: string;
  closeBtn: string;
  doneBtn: string;
  releaseBtn: string;
  dismissBtn: string;
  sendBtn: string;
  notePlaceholder: string;
  noteDelivered: string;
  noteQueued: string;
  noPath: string;
  noReason: string;
  unclaimedFiles: (n: number) => string;
  roundLogs: (n: number) => string;
  showMore: (n: number) => string;
  collapseTop: (n: number) => string;
  statusLabels: Record<string, string>;
  threadLabels: Record<string, string>;
  justNow: string;
  secAgo: (n: number) => string;
  minAgo: (n: number) => string;
  hrAgo: (n: number) => string;
  expired: string;
  secLeft: (n: number) => string;
  minSecLeft: (m: number, s: string) => string;
}

const EN: Messages = {
  htmlLang: "en",
  pageTitle: "Coord-chan Control Room · Coord Broker",
  brandTitle: "Coord Broker",
  live: "LIVE",
  paused: "PAUSED",
  langAria: "Language",
  repoFilterAria: "Repository filter",
  repoAll: "All Repos",
  otherReposPending: (n) => `Other repos +${n}`,
  otherReposPendingTitle: (n) => `${n} pending decision(s) in other repositories — click to view All Repos`,
  confirmArmed: "Confirm?",
  pruneDoneToast: "Stale sessions pruned",
  markDoneToast: (id) => `Marked ${id} done`,
  goalUnlockedToast: (id) => `Goal ${id} unlocked`,
  wakeupTriggered: "Session wakeup triggered",
  wakeupMoreApprovalsPending: "Approved — waiting for remaining approvals before waking session",
  wakeupAlreadyRunning: "Session is already running (urgent notice injected)",
  decFilterAria: "Filter decisions by category",
  decFilterAll: "All",
  decFilterPolicy: "L3 Policy",
  decFilterTraceknot: "Traceknot",
  decFilterThreads: "Threads",
  decFilterEmpty: "No decisions match this filter.",
  decFilterReset: "Show All",
  shortcutHint: "r refresh · g queue · j/k nav · Esc close",
  includeDone: "Done",
  includeBlocked: "+Blocked",
  includeBlockedTitle: "Include stalled blocked sessions when pruning",
  autoOn: "Auto 12s",
  autoOff: "Auto OFF",
  motionPause: "FX",
  motionPlay: "FX Off",
  prune: "Prune",
  pruneTitle: "Prune finished subagents and idle sessions",
  refresh: "Refresh",
  retry: "Reconnect",
  loading: "Connecting to worktree registry…",
  genericError: "Request failed",
  compact: "Compact",
  expand: "Expand",
  mascotTitle: "Click Coord-chan for a status tip",
  mascotAria: (mood) => `Coord-chan (${mood})`,
  heroAria: "Coord-chan status briefing",
  jumpToConflicts: "View →",
  ribbonMerge: (n, a, b) => `${n} merge conflict · ${a} ↔ ${b}`,
  ribbonOverlap: (n, a, b) => `${n} path overlap · ${a} ↔ ${b}`,
  moodLabels: { idle: "STANDBY", alert: "CONFLICT", sync: "SYNCING", celebrate: "NOMINAL" },
  briefAlertMerge: (n) => `${n} real merge conflict pair(s) detected. Inspect colliding files below.`,
  briefAlertOverlap: (n) => `${n} overlapping path pair(s) found. Review 3-way check results and claims.`,
  briefSync: (n) => `${n} three-round coordination thread(s) currently active.`,
  briefEmpty: "No active sessions yet. New turns register automatically.",
  briefStalled: (n) => `Zero conflicts. ${n} session(s) look stalled (idle without completion).`,
  briefBehind: (n) => `Zero conflicts. ${n} session(s) are behind origin/main.`,
  briefClean: (n) => `All ${n} active session(s) are conflict-free.`,
  stalledBadge: "Stalled",
  quips: [
    "All clear for conflict-free merges. Checking worktrees.",
    "Overlapping files get a zero-pollution 3-way merge check.",
    "Settle ownership in 3 rounds, then execute cleanly.",
    "Locks and sibling sessions are monitored in real time.",
    "Remember to rebase when a worktree falls behind origin/main.",
  ],
  statSessions: "Active",
  statConflicts: "Conflicts",
  statThreads: "Threads",
  statLocks: "Locks",
  tabsAria: "Control sections",
  tabSessions: "Sessions",
  tabConflicts: "Conflicts",
  tabThreads: "Threads",
  tabLocks: "Locks",
  tabKernel: "Kernel",
  ksAria: "Global kill switch and autonomy budgets",
  ksNominal: "NOMINAL",
  ksL1: "L1 FREEZE",
  ksL2: "L2 NO-MUTATE",
  ksL3: "L3 HARD STOP",
  ksSafeHalt: "SAFE_HALT",
  ksEpoch: (epoch) => `E${epoch}`,
  ksBtnFreeze: "L1 Freeze",
  ksBtnHardStop: "L3 Hard Stop",
  ksBtnResume: "Resume",
  ksReasonFreeze: "Manual L1 freeze from Control Room",
  ksReasonHardStop: "Manual L3 hard stop from Control Room",
  ksReasonResume: "Manual resume from Control Room",
  ksSafeHaltHint: "SAFE_HALT latched — requires signed CLI unkill",
  ksResumeCliHint: "Resume requires signed CLI: coord-broker unkill",
  ksUpdatedToast: (lvl) => `Kill switch set to ${lvl}`,
  budgetPr: "PR/h",
  budgetTokens: "Tokens",
  budgetHealers: "Healers",
  budgetRefresh: "Click to refresh autonomy budgets",
  budgetEmpty: "Budgets —",
  budgetUpdatedToast: "Autonomy budgets refreshed",
  briefSafeHalt: "SAFE_HALT is latched. All autonomous actions are stopped until signed CLI recovery.",
  briefKillSwitch: (lvl) => `Global kill switch is active: ${lvl}.`,
  briefDecisions: (n) => `${n} decision card(s) awaiting operator approval.`,
  statDecisions: "Decisions",
  secDecisions: "Decision Queue",
  emptyDecisions: "All clear — no pending decisions awaiting review.",
  decShowAll: "All",
  decPendingOnly: "Pending",
  decApprove: "Approve",
  decReject: "Reject",
  decDowngrade: "Downgrade",
  decNoteToggle: "Note",
  decNotePlaceholder: "Optional operator note for verdict audit…",
  decTimelineBtn: "Timeline",
  decTimelineHide: "Hide Timeline",
  decTimelineLoading: "Loading diff timeline…",
  decTimelineEmpty: "No timeline frames recorded for this job yet.",
  decTimelineError: (m) => `Timeline error: ${m}`,
  decTimelineFrame: (i, n) => `${i} / ${n}`,
  decTimelinePrev: "Prev",
  decTimelineNext: "Next",
  decEvidenceRaw: "Raw evidence JSON",
  decNoEvidence: "No evidence attached.",
  decResolvedToast: (v) => `Decision marked ${v}`,
  decOperatorSigHint: (id) =>
    `Ed25519 operator signature required — unsigned UI approval blocked for ${id} (use signed coord-broker exec --verdict-file <path> / ResolveDecision API)`,
  decAstLabel: "ast",
  decTreeLabel: "tree",
  decPayloadLabel: "hash",
  decSecretRule: "rule",
  decSecretLocation: "location",
  decSecretOneShot: "1-shot",
  decApproveObligation: "Approve Obligation",
  decApproveAllGoal: (n) => `Approve All (${n})`,
  decAcceptRisk: "Accept Risk",
  decInspectSession: "Inspect Session",
  decForceAgree: "Force Agree",
  decExpireThread: "Expire",
  decJumpToQueue: "Jump to Decision Queue",
  decLinkedBadge: (id) => `Decision ${id}`,
  decHitCount: (n) => `×${n}`,
  decPriorCount: (n) => `+${n} prior`,
  decSourceLabels: {
    policy: "Policy",
    traceknot_obligation: "Traceknot Obligation",
    traceknot_defect: "Traceknot Defect",
    coord_thread: "Coord Thread",
  },
  decKindLabels: {
    L3_MUTATION_APPROVAL: "L3 Mutation",
    L3_SECRET_HEURISTIC_APPROVAL: "Heuristic Secret",
    CONSTITUTION_AMENDMENT: "Constitution",
    ESCALATED_CONFLICT_OR_BISECT: "Escalated Conflict",
    BUDGET_OR_LOOP_BREACH: "Budget / Loop Breach",
    TRACEKNOT_OBLIGATION_APPROVAL: "Obligation Approval",
    TRACEKNOT_OBLIGATION: "Obligation Approval",
    TRACEKNOT_DEFECT_RISK: "Defect Risk",
    TRACEKNOT_DEFECT: "Defect Risk",
    COORD_THREAD_ESCALATED: "Escalated Thread",
  },
  decStatusLabels: {
    pending: "Pending",
    approved: "Approved",
    rejected: "Rejected",
    downgraded: "Downgraded",
    consumed: "Consumed",
    expired: "Expired",
  },
  warningsTitle: "Snapshot Warnings",
  chipTrain: "Train",
  chipGoals: "Goals",
  chipInv: "Inv",
  chipHeal: "Heal",
  chipFriction: "Friction",
  secGoals: "Goal Contracts",
  goalObl: "OBL",
  goalDef: "DEF",
  goalUnlock: "Unlock",
  goalUnmet: "unmet",
  goalAwaitingApproval: "Awaiting Approval",
  drawerGateAwaitingApproval: (count, ids) =>
    `All automated checks passed — awaiting ${count} operator approval(s) (${ids})`,
  goalUnlockPlaceholder: "Required operator unlock reason…",
  goalConfirmUnlock: "Confirm Unlock",
  cancelBtn: "Cancel",
  inspectBtn: "Inspect",
  copyLinkBtn: "Copy Link",
  pendingDecBadge: (n) => `${n} Pending`,
  drawerBack: "← Back",
  drawerClose: "Close",
  drawerTitle: (id) => `Session ${id}`,
  drawerLoading: "Loading session detail…",
  drawerRefresh: "Refresh Detail",
  drawerMeta: "Session Metadata",
  drawerGoals: "Traceknot Goal Achievement",
  drawerDecisions: "Session Approvals & Decisions",
  drawerThreads: "Coordination Threads",
  drawerWaivers: "Active Waivers",
  drawerEmptyGoals: "No Traceknot goals attached to this session.",
  drawerEmptyDecisions: "No pending or recent decisions for this session.",
  drawerBasis: "Test Basis",
  drawerObligations: "Obligation Checklist",
  drawerEvidence: "External Evidence",
  drawerDefects: "Defects",
  drawerRiskAcceptances: "Active Risk Acceptances",
  drawerDeliveryGate: "Delivery Gate",
  drawerGateAllowed: "ALLOWED",
  drawerGateBlocked: "BLOCKED",
  drawerSnapshotMatched: "snapshot matched",
  drawerSnapshotStale: "snapshot stale",
  drawerContractMatched: "contract matched",
  drawerWorktreeClean: "clean worktree",
  drawerWorktreeDirty: "dirty worktree",
  drawerReverify: "Re-verify",
  drawerVerifyRunning: "Verifying…",
  drawerVerifyStartedToast: (id) => `Async verification started for ${id}`,
  drawerVerifyAlreadyRunningToast: (id) => `Verification already running for ${id}`,
  drawerUnlockGoal: "Unlock Goal",
  drawerUnlockedBy: (by, reason) => `Unlocked by ${by}: ${reason}`,
  drawerApproveObligation: "Approve Obligation",
  drawerOblSummaryPlaceholder: "Operator verification summary…",
  drawerConfirmApprove: "Confirm Approval",
  drawerOblApprovedToast: (id) => `Obligation ${id} approved`,
  drawerGoalBatchApprovedToast: (n, id) => `Approved all ${n} obligations on ${id}`,
  drawerOutputExcerpt: "Output excerpt",
  drawerExpectedResult: "Expected",
  drawerMinIndependence: "Independence",
  drawerRejectionReasons: "Rejected",
  drawerAcceptRisk: "Accept Risk",
  drawerRiskReasonPlaceholder: "Risk acceptance reason…",
  drawerRiskMitigationPlaceholder: "Mitigation plan…",
  drawerRiskTtlLabel: "TTL (h)",
  drawerConfirmAcceptRisk: "Confirm Risk Acceptance",
  drawerRiskAcceptedToast: (id) => `Risk accepted for ${id}`,
  conflictMergeWarning: "Real git merge conflict detected — waiving paths does NOT resolve conflicting lines.",
  conflictWaivedBadge: "Waived",
  conflictWaiveBtn: "Waive Path",
  conflictWaivePrefixPlaceholder: "Path prefix (e.g. src/app.ts)…",
  conflictWaiveReasonPlaceholder: "Waiver reason…",
  conflictWaiveTtlLabel: "TTL (m)",
  conflictConfirmWaive: "Confirm Waiver",
  conflictWaivedToast: (p) => `Path waived: ${p}`,
  conflictMarkPeerDone: (peerId) => `Mark ${peerId} Done`,
  conflictInspectA: "Inspect A",
  conflictInspectB: "Inspect B",
  secWaivers: "Active Conflict Waivers",
  waiverRevokeBtn: "Revoke",
  waiverRevokedToast: "Waiver revoked",
  waiverGrantedBy: (by) => `by ${by}`,
  threadForceAgree: "Force Agree",
  threadExpire: "Expire",
  threadNotePlaceholder: "Optional operator resolution note…",
  threadResolvedToast: (r) => `Thread resolved: ${r}`,
  roundTitle: (cur, max) => `Round ${cur}/${max}`,
  telemetryTitle: "Mesh Telemetry",
  telemetryExpand: "Expand",
  telemetryCollapse: "Collapse",
  telemetryAutoTag: "Auto",
  secTrain: "Ship Train Queue",
  emptyTrain: "No items in the Ship Train queue.",
  secInvariants: "Invariant Firewall",
  emptyInvariants: "No invariants registered.",
  secHealing: "Self-Healing Jobs",
  emptyHealing: "No active self-healing jobs.",
  secFriction: "Hook Friction (24h)",
  emptyFriction: "No hook denials in the last 24h.",
  frictionTopRules: "Top Rules",
  frictionRecent: "Recent Denials",
  trainEjections: (n) => `eject ×${n}`,
  invHits: (tr, ov) => `hit ${tr} · ovr ${ov}`,
  healRetries: (n) => `retry ${n}`,
  healDepth: (n) => `depth ${n}`,
  copiedHashToast: (h) => `Copied hash: ${h}`,
  secConflicts: "Worktree Conflicts",
  secSessions: "Active Sessions & Worktrees",
  secThreads: "3-Round Coordination",
  secLocks: "Resource Locks",
  secHandoffs: "Handoff Queue",
  emptyConflicts: "No overlapping files or resources.",
  emptySessions: "No active sessions registered.",
  emptyThreads: "No coordination threads yet.",
  emptyLocks: "No active deploy/merge/migration locks.",
  emptyHandoffs: "No pending handoff jobs.",
  sevMerge: "Merge Conflict",
  sevClean: "Auto-Mergeable",
  sevOverlap: "Path Overlap",
  sevDetailMerge: (n) => `${n} file(s) with real merge conflict`,
  sevDetailClean: "Same file, non-overlapping lines (auto-mergeable)",
  sevDetailOverlap: "Overlapping path/resource claim",
  requestSync: "Request Sync",
  syncPrompt: (a, b, sev, paths) => `Start a 3-round coord-broker negotiation for ${a} ↔ ${b} (${sev}: ${paths}).`,
  sharedResource: "shared resource",
  chipMergeTitle: "Real merge conflict file (click to open)",
  chipTitle: "Click to open in editor or copy path",
  openEditor: "Open",
  openEditorTitle: "Open worktree in local editor (RSCode / VS Code / Cursor / Zed)",
  openEditorOk: (editor, target) => `Opened in ${editor}: ${target}`,
  openEditorFail: "Failed to launch editor",
  copyLinkTitle: (id) => `Click to copy conversation://${id} (iframe cannot switch chats directly)`,
  copiedLinkToast: "Copied session link · paste in sidebar search or chat",
  copiedPathToast: (p) => `Copied path: ${p}`,
  openedFileToast: (p) => `Opened: ${p}`,
  sentMsgToast: "Coordination request sent to chat",
  cannotMsgToast: "Open inside a conversation side pane to send requests",
  noteBtn: "Note",
  closeBtn: "Close",
  doneBtn: "Done",
  releaseBtn: "Release",
  dismissBtn: "Dismiss",
  sendBtn: "Send",
  notePlaceholder: "1-line directive injected on next PreInvocation…",
  noteDelivered: "Sent",
  noteQueued: "Queued",
  noPath: "(no path)",
  noReason: "No reason",
  unclaimedFiles: (n) => `${n} unclaimed changed file(s)`,
  roundLogs: (n) => `Round log (${n})`,
  showMore: (n) => `Show ${n} more session(s)`,
  collapseTop: (n) => `Show top ${n} only`,
  statusLabels: {
    analyzing: "Analyzing",
    coordinating: "Coordinating",
    implementing: "Implementing",
    blocked: "Blocked",
    done: "Done",
  },
  threadLabels: {
    open: "Open",
    agreed: "Agreed",
    escalated: "Escalated",
    expired: "Expired",
  },
  justNow: "just now",
  secAgo: (n) => `${n}s ago`,
  minAgo: (n) => `${n}m ago`,
  hrAgo: (n) => `${n}h ago`,
  expired: "expired",
  secLeft: (n) => `${n}s left`,
  minSecLeft: (m, s) => `${m}m ${s}s`,
};

const KO: Messages = {
  htmlLang: "ko",
  pageTitle: "코디쨩 관제실 · Coord Broker",
  brandTitle: "코디쨩 관제실",
  live: "LIVE",
  paused: "PAUSED",
  langAria: "언어",
  repoFilterAria: "저장소 필터",
  repoAll: "전체 저장소",
  otherReposPending: (n) => `타 저장소 +${n}`,
  otherReposPendingTitle: (n) => `다른 저장소에 대기 중인 결정 ${n}건 — 클릭하여 전체 저장소 보기`,
  confirmArmed: "다시 클릭 확인",
  pruneDoneToast: "비활성 세션을 정리했습니다",
  markDoneToast: (id) => `${id} 완료 처리됨`,
  goalUnlockedToast: (id) => `목표 ${id} 잠금 해제됨`,
  wakeupTriggered: "세션 자동 깨움 요청됨",
  wakeupMoreApprovalsPending: "승인 반영됨 — 남은 승인 완료 후 세션을 깨웁니다",
  wakeupAlreadyRunning: "세션이 이미 실행 중입니다 (긴급 알림 주입됨)",
  decFilterAria: "결정 카테고리 필터",
  decFilterAll: "전체",
  decFilterPolicy: "L3 정책",
  decFilterTraceknot: "Traceknot",
  decFilterThreads: "조율 스레드",
  decFilterEmpty: "선택한 필터에 해당하는 결정이 없습니다.",
  decFilterReset: "전체 보기",
  shortcutHint: "r 새로고침 · g 결정 큐 · j/k 이동 · Esc 닫기",
  includeDone: "완료 포함",
  includeBlocked: "+차단 포함",
  includeBlockedTitle: "정리 시 비활성 blocked 세션도 포함",
  autoOn: "자동 12s",
  autoOff: "자동 OFF",
  motionPause: "모션 정지",
  motionPlay: "모션 재생",
  prune: "정리",
  pruneTitle: "종료된 서브에이전트 및 비활성 세션 정리",
  refresh: "새로고침",
  retry: "다시 연결",
  loading: "워크트리 상태를 연결하고 있습니다…",
  genericError: "요청 처리 중 오류가 발생했습니다",
  compact: "간략히",
  expand: "펼치기",
  mascotTitle: "코디쨩 상태 메시지 보기",
  mascotAria: (mood) => `코디쨩 (${mood})`,
  heroAria: "코디쨩 상태 브리핑",
  jumpToConflicts: "충돌 보기 →",
  ribbonMerge: (n, a, b) => `실제 머지 충돌 ${n}쌍 · ${a} ↔ ${b}`,
  ribbonOverlap: (n, a, b) => `경로 중복 ${n}쌍 · ${a} ↔ ${b}`,
  moodLabels: { idle: "STANDBY", alert: "CONFLICT", sync: "SYNCING", celebrate: "NOMINAL" },
  briefAlertMerge: (n) => `실제 머지 충돌 ${n}쌍이 감지됐어요. 충돌 카드에서 라인 겹침 파일을 확인하세요.`,
  briefAlertOverlap: (n) => `경로 중복 ${n}쌍이 있어요. 3-way 검사 결과와 점유 범위를 확인해 주세요.`,
  briefSync: (n) => `3라운드 조율 스레드 ${n}건이 진행 중이에요.`,
  briefEmpty: "활성 세션이 없어요. 새 턴이 시작되면 자동 등록됩니다.",
  briefStalled: (n) => `충돌 0건. 다만 정지 의심(stalled) 세션이 ${n}개 있어요.`,
  briefBehind: (n) => `충돌 0건. 다만 origin/main보다 뒤처진 세션이 ${n}개 있어요.`,
  briefClean: (n) => `활성 세션 ${n}개 전부 충돌 0건. 정상 상태예요.`,
  stalledBadge: "정지 의심",
  quips: [
    "무충돌 머지 준비 완료. 워크트리 상태 확인 중.",
    "겹치는 파일은 3-way로 라인 단위까지 검증하고 있어요.",
    "3라운드 안에 소유권 합의만 끝나면 바로 구현 진행.",
    "락과 세션 상태는 코디쨩이 실시간으로 감시 중이에요.",
    "origin/main 뒤처짐 여부를 수시로 체크하고 있어요.",
  ],
  statSessions: "활성 세션",
  statConflicts: "충돌 쌍",
  statThreads: "조율 스레드",
  statLocks: "자원 락",
  tabsAria: "관제 섹션",
  tabSessions: "세션",
  tabConflicts: "충돌",
  tabThreads: "조율",
  tabLocks: "락·인계",
  tabKernel: "커널",
  ksAria: "전역 킬 스위치 및 자율성 예산",
  ksNominal: "NOMINAL",
  ksL1: "L1 동결",
  ksL2: "L2 변경 차단",
  ksL3: "L3 강제 정지",
  ksSafeHalt: "SAFE_HALT",
  ksEpoch: (epoch) => `E${epoch}`,
  ksBtnFreeze: "L1 동결",
  ksBtnHardStop: "L3 정지",
  ksBtnResume: "재개",
  ksReasonFreeze: "관제실 수동 L1 동결",
  ksReasonHardStop: "관제실 수동 L3 강제 정지",
  ksReasonResume: "관제실 수동 정상 재개",
  ksSafeHaltHint: "SAFE_HALT 래치됨 — 서명된 CLI unkill 필요",
  ksResumeCliHint: "재개하려면 서명된 CLI 실행 필요: coord-broker unkill",
  ksUpdatedToast: (lvl) => `킬 스위치 상태 변경: ${lvl}`,
  budgetPr: "PR/h",
  budgetTokens: "토큰",
  budgetHealers: "힐러",
  budgetRefresh: "클릭하여 자율성 예산 새로고침",
  budgetEmpty: "예산 —",
  budgetUpdatedToast: "자율성 예산을 새로고침했습니다",
  briefSafeHalt: "SAFE_HALT가 잠겨 있습니다. 서명된 CLI 복구 전까지 모든 자율 실행이 중단됩니다.",
  briefKillSwitch: (lvl) => `전역 킬 스위치가 활성화되어 있습니다: ${lvl}.`,
  briefDecisions: (n) => `운영자 승인이 필요한 결정 카드 ${n}건이 대기 중이에요.`,
  statDecisions: "대기 결정",
  secDecisions: "결정 큐 (Decision Queue)",
  emptyDecisions: "정상 상태 — 승인 대기 중인 결정이 없습니다.",
  decShowAll: "전체",
  decPendingOnly: "대기만",
  decApprove: "승인",
  decReject: "반려",
  decDowngrade: "강등",
  decNoteToggle: "메모",
  decNotePlaceholder: "판결 감사 로그용 선택 메모…",
  decTimelineBtn: "타임라인",
  decTimelineHide: "타임라인 닫기",
  decTimelineLoading: "Diff 타임라인 불러오는 중…",
  decTimelineEmpty: "이 작업에 기록된 타임라인 프레임이 없습니다.",
  decTimelineError: (m) => `타임라인 오류: ${m}`,
  decTimelineFrame: (i, n) => `${i} / ${n}`,
  decTimelinePrev: "이전",
  decTimelineNext: "다음",
  decEvidenceRaw: "증거 원본 JSON",
  decNoEvidence: "첨부된 증거가 없습니다.",
  decResolvedToast: (v) => `결정 처리됨: ${v}`,
  decOperatorSigHint: (id) =>
    `Ed25519 운영자 서명 필요 — ${id} 미서명 UI 승인 차단됨 (서명된 coord-broker exec --verdict-file <path> / ResolveDecision API 사용)`,
  decAstLabel: "ast",
  decTreeLabel: "tree",
  decPayloadLabel: "hash",
  decSecretRule: "규칙",
  decSecretLocation: "위치",
  decSecretOneShot: "1회 승인",
  decApproveObligation: "의무 승인",
  decApproveAllGoal: (n) => `전체 일괄 승인 (${n})`,
  decAcceptRisk: "위험 수용",
  decInspectSession: "세션 상세",
  decForceAgree: "강제 합의",
  decExpireThread: "만료 처리",
  decJumpToQueue: "결정 큐로 이동",
  decLinkedBadge: (id) => `결정 ${id}`,
  decHitCount: (n) => `재요청 ${n}회`,
  decPriorCount: (n) => `+${n}건 이전 이력`,
  decSourceLabels: {
    policy: "정책",
    traceknot_obligation: "Traceknot 의무",
    traceknot_defect: "Traceknot 결함",
    coord_thread: "조율 스레드",
  },
  decKindLabels: {
    L3_MUTATION_APPROVAL: "L3 변경 승인",
    L3_SECRET_HEURISTIC_APPROVAL: "시크릿 휴리스틱",
    CONSTITUTION_AMENDMENT: "헌법 개정",
    ESCALATED_CONFLICT_OR_BISECT: "에스컬레이션 충돌",
    BUDGET_OR_LOOP_BREACH: "예산/루프 위반",
    TRACEKNOT_OBLIGATION_APPROVAL: "의무 승인",
    TRACEKNOT_OBLIGATION: "의무 승인",
    TRACEKNOT_DEFECT_RISK: "결함 위험 수용",
    TRACEKNOT_DEFECT: "결함 위험 수용",
    COORD_THREAD_ESCALATED: "에스컬레이션 스레드",
  },
  decStatusLabels: {
    pending: "대기",
    approved: "승인됨",
    rejected: "반려됨",
    downgraded: "강등됨",
    consumed: "소비됨",
    expired: "만료됨",
  },
  warningsTitle: "스냅샷 경고",
  chipTrain: "트레인",
  chipGoals: "목표",
  chipInv: "불변",
  chipHeal: "치유",
  chipFriction: "차단",
  secGoals: "목표 계약 (Goal Contracts)",
  goalObl: "의무",
  goalDef: "결함",
  goalUnlock: "잠금 해제",
  goalUnmet: "미충족",
  goalAwaitingApproval: "승인 대기",
  drawerGateAwaitingApproval: (count, ids) =>
    `자동 검증 모두 통과 — 오퍼레이터 승인 ${count}건 대기 중 (${ids})`,
  goalUnlockPlaceholder: "운영자 잠금 해제 사유 필수 입력…",
  goalConfirmUnlock: "잠금 해제 확인",
  cancelBtn: "취소",
  inspectBtn: "상세",
  copyLinkBtn: "링크 복사",
  pendingDecBadge: (n) => `대기 ${n}`,
  drawerBack: "← 뒤로",
  drawerClose: "닫기",
  drawerTitle: (id) => `세션 ${id}`,
  drawerLoading: "세션 상세 정보를 불러오는 중…",
  drawerRefresh: "상세 새로고침",
  drawerMeta: "세션 메타데이터",
  drawerGoals: "Traceknot 목표 달성 현황",
  drawerDecisions: "세션 승인 · 결정 항목",
  drawerThreads: "조율 스레드",
  drawerWaivers: "활성 경로 예외",
  drawerEmptyGoals: "이 세션에 연결된 Traceknot 목표가 없습니다.",
  drawerEmptyDecisions: "이 세션에 연결된 결정 항목이 없습니다.",
  drawerBasis: "테스트 기준 (Basis)",
  drawerObligations: "의무 체크리스트",
  drawerEvidence: "외부 검증 증거",
  drawerDefects: "결함 목록",
  drawerRiskAcceptances: "활성 위험 수용",
  drawerDeliveryGate: "전달 게이트",
  drawerGateAllowed: "허용",
  drawerGateBlocked: "차단됨",
  drawerSnapshotMatched: "스냅샷 일치",
  drawerSnapshotStale: "스냅샷 오래됨",
  drawerContractMatched: "계약 일치",
  drawerWorktreeClean: "클린 워크트리",
  drawerWorktreeDirty: "변경 파일 있음",
  drawerReverify: "재검증",
  drawerVerifyRunning: "검증 중…",
  drawerVerifyStartedToast: (id) => `비동기 검증 시작됨: ${id}`,
  drawerVerifyAlreadyRunningToast: (id) => `이미 검증 실행 중: ${id}`,
  drawerUnlockGoal: "목표 잠금 해제",
  drawerUnlockedBy: (by, reason) => `${by} 잠금 해제: ${reason}`,
  drawerApproveObligation: "의무 승인",
  drawerOblSummaryPlaceholder: "운영자 확인 요약…",
  drawerConfirmApprove: "승인 확인",
  drawerOblApprovedToast: (id) => `의무 승인 완료: ${id}`,
  drawerGoalBatchApprovedToast: (n, id) => `의무 ${n}건 일괄 승인 완료: ${id}`,
  drawerOutputExcerpt: "출력 발췌",
  drawerExpectedResult: "기대 결과",
  drawerMinIndependence: "독립성",
  drawerRejectionReasons: "거절 사유",
  drawerAcceptRisk: "위험 수용",
  drawerRiskReasonPlaceholder: "위험 수용 사유…",
  drawerRiskMitigationPlaceholder: "완화 방안…",
  drawerRiskTtlLabel: "TTL(시간)",
  drawerConfirmAcceptRisk: "위험 수용 확인",
  drawerRiskAcceptedToast: (id) => `위험 수용 완료: ${id}`,
  conflictMergeWarning: "실제 git 머지 충돌이 감지되었습니다 — 경로 예외(Waive)로 충돌 라인이 해결되지 않습니다.",
  conflictWaivedBadge: "예외 허용됨",
  conflictWaiveBtn: "경로 예외",
  conflictWaivePrefixPlaceholder: "경로 접두사 (예: src/app.ts)…",
  conflictWaiveReasonPlaceholder: "예외 허용 사유…",
  conflictWaiveTtlLabel: "TTL(분)",
  conflictConfirmWaive: "예외 확정",
  conflictWaivedToast: (p) => `경로 예외 등록됨: ${p}`,
  conflictMarkPeerDone: (peerId) => `${peerId} 완료 처리`,
  conflictInspectA: "A 상세",
  conflictInspectB: "B 상세",
  secWaivers: "활성 충돌 예외 (Waivers)",
  waiverRevokeBtn: "철회",
  waiverRevokedToast: "경로 예외가 철회되었습니다",
  waiverGrantedBy: (by) => `승인: ${by}`,
  threadForceAgree: "강제 합의",
  threadExpire: "만료 처리",
  threadNotePlaceholder: "선택 운영자 처리 메모…",
  threadResolvedToast: (r) => `스레드 처리 완료: ${r}`,
  roundTitle: (cur, max) => `라운드 ${cur}/${max}`,
  telemetryTitle: "메쉬 텔레메트리",
  telemetryExpand: "펼치기",
  telemetryCollapse: "접기",
  telemetryAutoTag: "자동",
  secTrain: "Ship Train 큐",
  emptyTrain: "Ship Train 큐에 대기 항목이 없습니다.",
  secInvariants: "불변성 방화벽",
  emptyInvariants: "등록된 불변성 규칙이 없습니다.",
  secHealing: "자가 치유 작업",
  emptyHealing: "실행 중인 자가 치유 작업이 없습니다.",
  secFriction: "훅 마찰 (24시간)",
  emptyFriction: "최근 24시간 내 훅 차단 이력이 없습니다.",
  frictionTopRules: "상위 규칙",
  frictionRecent: "최근 차단",
  trainEjections: (n) => `퇴출 ×${n}`,
  invHits: (tr, ov) => `적중 ${tr} · 우회 ${ov}`,
  healRetries: (n) => `재시도 ${n}`,
  healDepth: (n) => `깊이 ${n}`,
  copiedHashToast: (h) => `해시 복사됨: ${h}`,
  secConflicts: "교차 워크트리 충돌",
  secSessions: "활성 세션 & 워크트리",
  secThreads: "3라운드 조율 타임라인",
  secLocks: "배타 자원 락",
  secHandoffs: "핸드오프 큐",
  emptyConflicts: "겹치는 파일 또는 자원이 없습니다.",
  emptySessions: "등록된 세션이 없습니다.",
  emptyThreads: "진행된 조율 스레드가 없습니다.",
  emptyLocks: "점유 중인 deploy/merge/migration 락이 없습니다.",
  emptyHandoffs: "대기 중인 핸드오프가 없습니다.",
  sevMerge: "실제 머지 충돌",
  sevClean: "자동 병합 가능",
  sevOverlap: "경로 점유 중복",
  sevDetailMerge: (n) => `${n}개 파일 실제 머지 충돌`,
  sevDetailClean: "동일 파일이나 라인 미충돌 (자동 병합 가능)",
  sevDetailOverlap: "경로/자원 점유 중복",
  requestSync: "조율 요청",
  syncPrompt: (a, b, sev, paths) => `coord-broker에서 감지된 ${a} ↔ ${b} ${sev}(${paths})에 대해 3라운드 조율을 시작해줘.`,
  sharedResource: "공유 자원",
  chipMergeTitle: "실제 머지 충돌 파일 (클릭 시 열기)",
  chipTitle: "클릭 시 에디터에서 열기/경로 복사",
  openEditor: "열기",
  openEditorTitle: "에디터에서 워크트리 열기 (RSCode / VS Code / Cursor / Zed)",
  openEditorOk: (editor, target) => `${editor} 열기: ${target}`,
  openEditorFail: "에디터 실행 실패",
  copyLinkTitle: (id) => `클릭 시 conversation://${id} 복사 (iframe 직접 전환 미지원)`,
  copiedLinkToast: "세션 링크 복사됨 · 사이드바 검색 또는 채팅에 붙여넣기",
  copiedPathToast: (p) => `경로 복사됨: ${p}`,
  openedFileToast: (p) => `열기: ${p}`,
  sentMsgToast: "대화창으로 조율 요청을 전달했습니다",
  cannotMsgToast: "대화창 내 사이드 패인에서 요청할 수 있어요",
  noteBtn: "메모",
  closeBtn: "닫기",
  doneBtn: "완료",
  releaseBtn: "락 해제",
  dismissBtn: "해제",
  sendBtn: "전송",
  notePlaceholder: "다음 턴 PreInvocation에 주입할 1줄 지시…",
  noteDelivered: "전달됨",
  noteQueued: "대기",
  noPath: "(경로 미지정)",
  noReason: "사유 없음",
  unclaimedFiles: (n) => `미등록 변경 파일 ${n}개`,
  roundLogs: (n) => `라운드 로그 (${n})`,
  showMore: (n) => `나머지 ${n}개 세션 더보기`,
  collapseTop: (n) => `상위 ${n}개만 접기`,
  statusLabels: {
    analyzing: "분석 중",
    coordinating: "조율 중",
    implementing: "구현 중",
    blocked: "대기/차단",
    done: "완료",
  },
  threadLabels: {
    open: "진행 중",
    agreed: "합의 완료",
    escalated: "에스컬레이션",
    expired: "만료",
  },
  justNow: "방금",
  secAgo: (n) => `${n}초 전`,
  minAgo: (n) => `${n}분 전`,
  hrAgo: (n) => `${n}시간 전`,
  expired: "만료됨",
  secLeft: (n) => `${n}초 남음`,
  minSecLeft: (m, s) => `${m}분 ${s}초`,
};

const ZH: Messages = {
  htmlLang: "zh-CN",
  pageTitle: "小协调控制室 · Coord Broker",
  brandTitle: "小协调控制室",
  live: "LIVE",
  paused: "PAUSED",
  langAria: "语言",
  repoFilterAria: "仓库筛选",
  repoAll: "全部仓库",
  otherReposPending: (n) => `其他仓库 +${n}`,
  otherReposPendingTitle: (n) => `其他仓库有 ${n} 项待处理决策 — 点击查看全部仓库`,
  confirmArmed: "再次点击确认",
  pruneDoneToast: "已清理闲置会话",
  markDoneToast: (id) => `已标记 ${id} 完成`,
  goalUnlockedToast: (id) => `已解锁目标 ${id}`,
  wakeupTriggered: "已触发会话自动唤醒",
  wakeupMoreApprovalsPending: "已批准 — 待其余审批完成后自动唤醒会话",
  wakeupAlreadyRunning: "会话已在运行中（已注入紧急通知）",
  decFilterAria: "按类别筛选决策",
  decFilterAll: "全部",
  decFilterPolicy: "L3 策略",
  decFilterTraceknot: "Traceknot",
  decFilterThreads: "协调线程",
  decFilterEmpty: "当前筛选条件下没有决策项。",
  decFilterReset: "显示全部",
  shortcutHint: "r 刷新 · g 决策队列 · j/k 导航 · Esc 关闭",
  includeDone: "含已完成",
  includeBlocked: "+含阻塞",
  includeBlockedTitle: "清理时包含闲置的 blocked 会话",
  autoOn: "自动 12s",
  autoOff: "自动关",
  motionPause: "暂停动效",
  motionPlay: "播放动效",
  prune: "清理",
  pruneTitle: "清理已结束的子代理与闲置会话",
  refresh: "刷新",
  retry: "重新连接",
  loading: "正在连接工作树注册表…",
  genericError: "请求处理失败",
  compact: "收起",
  expand: "展开",
  mascotTitle: "点击小协调查看状态提示",
  mascotAria: (mood) => `小协调 (${mood})`,
  heroAria: "小协调状态简报",
  jumpToConflicts: "查看冲突 →",
  ribbonMerge: (n, a, b) => `${n} 组真实合并冲突 · ${a} ↔ ${b}`,
  ribbonOverlap: (n, a, b) => `${n} 组路径重叠 · ${a} ↔ ${b}`,
  moodLabels: { idle: "待命", alert: "冲突", sync: "协调中", celebrate: "正常" },
  briefAlertMerge: (n) => `检测到 ${n} 组真实合并冲突，请在冲突卡片中查看重叠文件。`,
  briefAlertOverlap: (n) => `发现 ${n} 组路径重叠，请查看 3-way 检测结果与声明范围。`,
  briefSync: (n) => `当前有 ${n} 个 3 轮协调线程正在进行。`,
  briefEmpty: "暂无活跃会话，新回合开始时会自动注册。",
  briefStalled: (n) => `0 冲突。但有 ${n} 个会话疑似卡住（闲置未完成）。`,
  briefBehind: (n) => `0 冲突。但有 ${n} 个会话落后于 origin/main。`,
  briefClean: (n) => `全部 ${n} 个活跃会话均无冲突，状态良好。`,
  stalledBadge: "疑似卡住",
  quips: [
    "无冲突合并就绪，正在检查工作树状态。",
    "重叠文件会执行零污染 3-way 合并预检。",
    "3 轮内确认文件归属，随后安心并行实现。",
    "实时监控资源锁与兄弟会话状态。",
    "如果分支落后于 origin/main，记得及时 rebase。",
  ],
  statSessions: "活跃会话",
  statConflicts: "冲突对",
  statThreads: "协调线程",
  statLocks: "资源锁",
  tabsAria: "控制分区",
  tabSessions: "会话",
  tabConflicts: "冲突",
  tabThreads: "协调",
  tabLocks: "锁·交接",
  tabKernel: "内核",
  ksAria: "全局熔断开关与自治预算",
  ksNominal: "NOMINAL",
  ksL1: "L1 冻结",
  ksL2: "L2 禁改",
  ksL3: "L3 急停",
  ksSafeHalt: "SAFE_HALT",
  ksEpoch: (epoch) => `E${epoch}`,
  ksBtnFreeze: "L1 冻结",
  ksBtnHardStop: "L3 急停",
  ksBtnResume: "恢复",
  ksReasonFreeze: "控制室手动 L1 冻结",
  ksReasonHardStop: "控制室手动 L3 急停",
  ksReasonResume: "控制室手动恢复运行",
  ksSafeHaltHint: "SAFE_HALT 已锁定 — 需通过签名 CLI unkill 解除",
  ksResumeCliHint: "恢复需运行签名 CLI: coord-broker unkill",
  ksUpdatedToast: (lvl) => `熔断开关已设为 ${lvl}`,
  budgetPr: "PR/h",
  budgetTokens: "Tokens",
  budgetHealers: "自愈器",
  budgetRefresh: "点击刷新自治预算",
  budgetEmpty: "预算 —",
  budgetUpdatedToast: "自治预算已刷新",
  briefSafeHalt: "SAFE_HALT 已锁定。在签名 CLI 恢复前所有自治操作已停止。",
  briefKillSwitch: (lvl) => `全局熔断开关已激活: ${lvl}。`,
  briefDecisions: (n) => `有 ${n} 张决策卡等待操作员审批。`,
  statDecisions: "待决策",
  secDecisions: "决策队列 (Decision Queue)",
  emptyDecisions: "一切正常 — 暂无待审批决策。",
  decShowAll: "全部",
  decPendingOnly: "仅待处理",
  decApprove: "批准",
  decReject: "拒绝",
  decDowngrade: "降级",
  decNoteToggle: "备注",
  decNotePlaceholder: "可选的审批审计备注…",
  decTimelineBtn: "时间线",
  decTimelineHide: "收起时间线",
  decTimelineLoading: "正在加载 Diff 时间线…",
  decTimelineEmpty: "该任务暂无时间线帧记录。",
  decTimelineError: (m) => `时间线错误: ${m}`,
  decTimelineFrame: (i, n) => `${i} / ${n}`,
  decTimelinePrev: "上一帧",
  decTimelineNext: "下一帧",
  decEvidenceRaw: "原始证据 JSON",
  decNoEvidence: "暂无附加证据。",
  decResolvedToast: (v) => `决策已标记为 ${v}`,
  decOperatorSigHint: (id) =>
    `需要 Ed25519 操作员签名 — 已阻止 ${id} 的未签名 UI 批准（请使用已签名的 coord-broker exec --verdict-file <path> / ResolveDecision API）`,
  decAstLabel: "ast",
  decTreeLabel: "tree",
  decPayloadLabel: "hash",
  decSecretRule: "规则",
  decSecretLocation: "位置",
  decSecretOneShot: "单次审批",
  decApproveObligation: "批准义务",
  decApproveAllGoal: (n) => `一键全部批准 (${n})`,
  decAcceptRisk: "接受风险",
  decInspectSession: "查看会话",
  decForceAgree: "强制达成",
  decExpireThread: "设为过期",
  decJumpToQueue: "跳转到决策队列",
  decLinkedBadge: (id) => `决策 ${id}`,
  decHitCount: (n) => `重试 ${n}次`,
  decPriorCount: (n) => `+${n} 条历史`,
  decSourceLabels: {
    policy: "策略",
    traceknot_obligation: "Traceknot 义务",
    traceknot_defect: "Traceknot 缺陷",
    coord_thread: "协调线程",
  },
  decKindLabels: {
    L3_MUTATION_APPROVAL: "L3 变更审批",
    L3_SECRET_HEURISTIC_APPROVAL: "启发式密钥",
    CONSTITUTION_AMENDMENT: "宪章修订",
    ESCALATED_CONFLICT_OR_BISECT: "升级冲突/二分",
    BUDGET_OR_LOOP_BREACH: "预算/循环越界",
    TRACEKNOT_OBLIGATION_APPROVAL: "义务审批",
    TRACEKNOT_OBLIGATION: "义务审批",
    TRACEKNOT_DEFECT_RISK: "缺陷风险",
    TRACEKNOT_DEFECT: "缺陷风险",
    COORD_THREAD_ESCALATED: "升级线程",
  },
  decStatusLabels: {
    pending: "待处理",
    approved: "已批准",
    rejected: "已拒绝",
    downgraded: "已降级",
    consumed: "已消费",
    expired: "已过期",
  },
  warningsTitle: "快照警告",
  chipTrain: "列车",
  chipGoals: "目标",
  chipInv: "不变量",
  chipHeal: "自愈",
  chipFriction: "拦截",
  secGoals: "目标契约 (Goal Contracts)",
  goalObl: "义务",
  goalDef: "缺陷",
  goalUnlock: "解锁",
  goalUnmet: "未满足",
  goalAwaitingApproval: "等待审批",
  drawerGateAwaitingApproval: (count, ids) =>
    `所有自动验证已通过 — 等待 ${count} 项操作员审批 (${ids})`,
  goalUnlockPlaceholder: "请输入必填的操作员解锁原因…",
  goalConfirmUnlock: "确认解锁",
  cancelBtn: "取消",
  inspectBtn: "详情",
  copyLinkBtn: "复制链接",
  pendingDecBadge: (n) => `${n} 待批`,
  drawerBack: "← 返回",
  drawerClose: "关闭",
  drawerTitle: (id) => `会话 ${id}`,
  drawerLoading: "正在加载会话详情…",
  drawerRefresh: "刷新详情",
  drawerMeta: "会话元数据",
  drawerGoals: "Traceknot 目标达成",
  drawerDecisions: "会话审批与决策",
  drawerThreads: "协调线程",
  drawerWaivers: "生效豁免",
  drawerEmptyGoals: "该会话未关联 Traceknot 目标。",
  drawerEmptyDecisions: "该会话暂无相关决策项。",
  drawerBasis: "测试依据 (Basis)",
  drawerObligations: "义务清单",
  drawerEvidence: "外部证据",
  drawerDefects: "缺陷列表",
  drawerRiskAcceptances: "生效风险接受",
  drawerDeliveryGate: "交付门禁",
  drawerGateAllowed: "允许",
  drawerGateBlocked: "阻塞",
  drawerSnapshotMatched: "快照匹配",
  drawerSnapshotStale: "快照过期",
  drawerContractMatched: "契约匹配",
  drawerWorktreeClean: "工作树干净",
  drawerWorktreeDirty: "存在未提交修改",
  drawerReverify: "重新验证",
  drawerVerifyRunning: "验证中…",
  drawerVerifyStartedToast: (id) => `已启动异步验证: ${id}`,
  drawerVerifyAlreadyRunningToast: (id) => `验证已在运行: ${id}`,
  drawerUnlockGoal: "解锁目标",
  drawerUnlockedBy: (by, reason) => `由 ${by} 解锁: ${reason}`,
  drawerApproveObligation: "批准义务",
  drawerOblSummaryPlaceholder: "操作员核验摘要…",
  drawerConfirmApprove: "确认批准",
  drawerOblApprovedToast: (id) => `义务已批准: ${id}`,
  drawerGoalBatchApprovedToast: (n, id) => `已一键批准 ${n} 项义务: ${id}`,
  drawerOutputExcerpt: "输出摘录",
  drawerExpectedResult: "预期结果",
  drawerMinIndependence: "独立性",
  drawerRejectionReasons: "拒绝原因",
  drawerAcceptRisk: "接受风险",
  drawerRiskReasonPlaceholder: "风险接受原因…",
  drawerRiskMitigationPlaceholder: "缓解措施…",
  drawerRiskTtlLabel: "TTL(小时)",
  drawerConfirmAcceptRisk: "确认接受风险",
  drawerRiskAcceptedToast: (id) => `已接受风险: ${id}`,
  conflictMergeWarning: "检测到真实 Git 合并冲突 — 路径豁免不会解决冲突代码行。",
  conflictWaivedBadge: "已豁免",
  conflictWaiveBtn: "豁免路径",
  conflictWaivePrefixPlaceholder: "路径前缀 (如 src/app.ts)…",
  conflictWaiveReasonPlaceholder: "豁免原因…",
  conflictWaiveTtlLabel: "TTL(分钟)",
  conflictConfirmWaive: "确认豁免",
  conflictWaivedToast: (p) => `已豁免路径: ${p}`,
  conflictMarkPeerDone: (peerId) => `标记 ${peerId} 完成`,
  conflictInspectA: "查看 A",
  conflictInspectB: "查看 B",
  secWaivers: "生效冲突豁免",
  waiverRevokeBtn: "撤销",
  waiverRevokedToast: "已撤销路径豁免",
  waiverGrantedBy: (by) => `授予: ${by}`,
  threadForceAgree: "强制达成",
  threadExpire: "设为过期",
  threadNotePlaceholder: "可选操作员处理备注…",
  threadResolvedToast: (r) => `线程已处理: ${r}`,
  roundTitle: (cur, max) => `第 ${cur}/${max} 轮`,
  telemetryTitle: "网格遥测",
  telemetryExpand: "展开",
  telemetryCollapse: "收起",
  telemetryAutoTag: "自动",
  secTrain: "Ship Train 队列",
  emptyTrain: "Ship Train 队列为空。",
  secInvariants: "不变量防火墙",
  emptyInvariants: "暂无已注册的不变量规则。",
  secHealing: "自愈任务",
  emptyHealing: "暂无活跃的自愈任务。",
  secFriction: "Hook 拦截 (24h)",
  emptyFriction: "过去 24 小时内无 Hook 拦截记录。",
  frictionTopRules: "高频规则",
  frictionRecent: "最近拦截",
  trainEjections: (n) => `剔除 ×${n}`,
  invHits: (tr, ov) => `命中 ${tr} · 豁免 ${ov}`,
  healRetries: (n) => `重试 ${n}`,
  healDepth: (n) => `深度 ${n}`,
  copiedHashToast: (h) => `已复制哈希: ${h}`,
  secConflicts: "跨工作树冲突",
  secSessions: "活跃会话与工作树",
  secThreads: "3 轮协调时间线",
  secLocks: "互斥资源锁",
  secHandoffs: "交接队列",
  emptyConflicts: "当前没有重叠的文件或资源。",
  emptySessions: "暂无已注册的会话。",
  emptyThreads: "暂无协调线程。",
  emptyLocks: "当前没有占用的 deploy/merge/migration 锁。",
  emptyHandoffs: "暂无待处理的交接任务。",
  sevMerge: "真实合并冲突",
  sevClean: "可自动合并",
  sevOverlap: "路径占用重叠",
  sevDetailMerge: (n) => `${n} 个文件存在真实合并冲突`,
  sevDetailClean: "同一文件但行不重叠（可自动合并）",
  sevDetailOverlap: "路径或资源占用重叠",
  requestSync: "发起协调",
  syncPrompt: (a, b, sev, paths) => `请针对 coord-broker 检测到的 ${a} ↔ ${b} ${sev}(${paths}) 发起 3 轮协调。`,
  sharedResource: "共享资源",
  chipMergeTitle: "真实合并冲突文件（点击打开）",
  chipTitle: "点击在编辑器打开或复制路径",
  openEditor: "打开",
  openEditorTitle: "在本地编辑器打开工作树（RSCode / VS Code / Cursor / Zed）",
  openEditorOk: (editor, target) => `已在 ${editor} 打开: ${target}`,
  openEditorFail: "启动编辑器失败",
  copyLinkTitle: (id) => `点击复制 conversation://${id}（iframe 不支持直接切换会话）`,
  copiedLinkToast: "已复制会话链接 · 可粘贴到侧边栏搜索或对话中",
  copiedPathToast: (p) => `已复制路径: ${p}`,
  openedFileToast: (p) => `已打开: ${p}`,
  sentMsgToast: "已向对话发送协调请求",
  cannotMsgToast: "请在对话侧边栏中打开以发送请求",
  noteBtn: "指令",
  closeBtn: "关闭",
  doneBtn: "完成",
  releaseBtn: "释放锁",
  dismissBtn: "清除",
  sendBtn: "发送",
  notePlaceholder: "下次 PreInvocation 自动注入的一行指令…",
  noteDelivered: "已送达",
  noteQueued: "待送达",
  noPath: "(未指定路径)",
  noReason: "无原因",
  unclaimedFiles: (n) => `${n} 个未声明变更文件`,
  roundLogs: (n) => `轮次日志 (${n})`,
  showMore: (n) => `展开其余 ${n} 个会话`,
  collapseTop: (n) => `仅显示前 ${n} 个`,
  statusLabels: {
    analyzing: "分析中",
    coordinating: "协调中",
    implementing: "实现中",
    blocked: "阻塞/等待",
    done: "已完成",
  },
  threadLabels: {
    open: "进行中",
    agreed: "已达成",
    escalated: "已升级",
    expired: "已过期",
  },
  justNow: "刚刚",
  secAgo: (n) => `${n}秒前`,
  minAgo: (n) => `${n}分钟前`,
  hrAgo: (n) => `${n}小时前`,
  expired: "已过期",
  secLeft: (n) => `剩余 ${n} 秒`,
  minSecLeft: (m, s) => `${m}分 ${s}秒`,
};

const JA: Messages = {
  htmlLang: "ja",
  pageTitle: "コーディちゃん管制室 · Coord Broker",
  brandTitle: "コーディちゃん管制室",
  live: "LIVE",
  paused: "PAUSED",
  langAria: "言語",
  repoFilterAria: "リポジトリ絞り込み",
  repoAll: "すべてのリポジトリ",
  otherReposPending: (n) => `他リポ +${n}`,
  otherReposPendingTitle: (n) => `他のリポジトリに承認待ちの決定が ${n}件 あります — クリックしてすべて表示`,
  confirmArmed: "再クリックで確定",
  pruneDoneToast: "待機セッションを整理しました",
  markDoneToast: (id) => `${id} を完了にしました`,
  goalUnlockedToast: (id) => `目標 ${id} のロックを解除しました`,
  wakeupTriggered: "セッション自動起動を送信しました",
  wakeupMoreApprovalsPending: "承認済み — 残りの承認完了後にセッションを起動します",
  wakeupAlreadyRunning: "セッションは実行中です（緊急通知を注入しました）",
  decFilterAria: "決定カテゴリで絞り込み",
  decFilterAll: "すべて",
  decFilterPolicy: "L3 ポリシー",
  decFilterTraceknot: "Traceknot",
  decFilterThreads: "スレッド",
  decFilterEmpty: "このフィルタに一致する決定はありません。",
  decFilterReset: "すべて表示",
  shortcutHint: "r 更新 · g 決定キュー · j/k 移動 · Esc 閉じる",
  includeDone: "完了含む",
  includeBlocked: "+停止含む",
  includeBlockedTitle: "整理時に停止中の blocked セッションも含める",
  autoOn: "自動 12s",
  autoOff: "自動 OFF",
  motionPause: "演出停止",
  motionPlay: "演出再生",
  prune: "整理",
  pruneTitle: "終了したサブエージェントと待機セッションを整理",
  refresh: "更新",
  retry: "再接続",
  loading: "ワークツリー台帳に接続中…",
  genericError: "リクエスト処理中にエラーが発生しました",
  compact: "最小化",
  expand: "展開",
  mascotTitle: "クリックでステータスメッセージを表示",
  mascotAria: (mood) => `コーディちゃん (${mood})`,
  heroAria: "コーディちゃん状況ブリーフィング",
  jumpToConflicts: "競合を見る →",
  ribbonMerge: (n, a, b) => `実マージ競合 ${n}組 · ${a} ↔ ${b}`,
  ribbonOverlap: (n, a, b) => `パス重複 ${n}組 · ${a} ↔ ${b}`,
  moodLabels: { idle: "待機中", alert: "競合警告", sync: "調整中", celebrate: "正常" },
  briefAlertMerge: (n) => `実マージ競合が ${n}組 検出されました。下のカードで該当ファイルを確認してください。`,
  briefAlertOverlap: (n) => `パス重複が ${n}組 あります。3-way 検査結果と担当範囲を確認してください。`,
  briefSync: (n) => `3ラウンド調整スレッドが ${n}件 進行中です。`,
  briefEmpty: "アクティブなセッションはありません。新規ターン開始時に自動登録されます。",
  briefStalled: (n) => `競合 0件。ただし停止疑いのセッションが ${n}件 あります。`,
  briefBehind: (n) => `競合 0件。ただし origin/main より遅れているセッションが ${n}件 あります。`,
  briefClean: (n) => `全 ${n} セッション競合 0件。正常稼働中です。`,
  stalledBadge: "停止疑い",
  quips: [
    "無衝突マージ準備完了。ワークツリーを確認中。",
    "重複ファイルはゼロ汚染 3-way チェックで行単位まで検証します。",
    "3ラウンド以内に所有権を合意してスムーズに実装へ。",
    "ロックと兄弟セッションの状態をリアルタイム監視中。",
    "origin/main から遅れたら早めの rebase がおすすめです。",
  ],
  statSessions: "稼働中",
  statConflicts: "競合組",
  statThreads: "調整中",
  statLocks: "ロック",
  tabsAria: "管制セクション",
  tabSessions: "セッション",
  tabConflicts: "競合",
  tabThreads: "調整",
  tabLocks: "ロック",
  tabKernel: "カーネル",
  ksAria: "グローバルキルスイッチと自律予算",
  ksNominal: "NOMINAL",
  ksL1: "L1 凍結",
  ksL2: "L2 変更禁止",
  ksL3: "L3 強制停止",
  ksSafeHalt: "SAFE_HALT",
  ksEpoch: (epoch) => `E${epoch}`,
  ksBtnFreeze: "L1 凍結",
  ksBtnHardStop: "L3 停止",
  ksBtnResume: "再開",
  ksReasonFreeze: "管制室から手動 L1 凍結",
  ksReasonHardStop: "管制室から手動 L3 強制停止",
  ksReasonResume: "管制室から手動再開",
  ksSafeHaltHint: "SAFE_HALT ラッチ中 — 署名付き CLI unkill が必要",
  ksResumeCliHint: "再開するには署名付き CLI を実行: coord-broker unkill",
  ksUpdatedToast: (lvl) => `キルスイッチを ${lvl} に設定しました`,
  budgetPr: "PR/h",
  budgetTokens: "Tokens",
  budgetHealers: "ヒーラー",
  budgetRefresh: "クリックで自律予算を更新",
  budgetEmpty: "予算 —",
  budgetUpdatedToast: "自律予算を更新しました",
  briefSafeHalt: "SAFE_HALT がラッチされています。署名付き CLI で復旧するまで自律処理は停止中です。",
  briefKillSwitch: (lvl) => `グローバルキルスイッチが有効です: ${lvl}。`,
  briefDecisions: (n) => `オペレーター承認待ちの決定カードが ${n}件 あります。`,
  statDecisions: "承認待ち",
  secDecisions: "決定キュー (Decision Queue)",
  emptyDecisions: "異常なし — 承認待ちの決定はありません。",
  decShowAll: "すべて",
  decPendingOnly: "待機中のみ",
  decApprove: "承認",
  decReject: "却下",
  decDowngrade: "降格",
  decNoteToggle: "メモ",
  decNotePlaceholder: "監査用の任意メモ…",
  decTimelineBtn: "タイムライン",
  decTimelineHide: "タイムラインを閉じる",
  decTimelineLoading: "Diff タイムラインを読込中…",
  decTimelineEmpty: "このジョブのタイムラインフレームはありません。",
  decTimelineError: (m) => `タイムラインエラー: ${m}`,
  decTimelineFrame: (i, n) => `${i} / ${n}`,
  decTimelinePrev: "前へ",
  decTimelineNext: "次へ",
  decEvidenceRaw: "証拠 JSON 原文",
  decNoEvidence: "証拠データはありません。",
  decResolvedToast: (v) => `決定を ${v} に更新しました`,
  decOperatorSigHint: (id) =>
    `Ed25519 オペレーター署名が必要 — ${id} の未署名 UI 承認はブロックされています（署名付き coord-broker exec --verdict-file <path> / ResolveDecision API を使用）`,
  decAstLabel: "ast",
  decTreeLabel: "tree",
  decPayloadLabel: "hash",
  decSecretRule: "ルール",
  decSecretLocation: "場所",
  decSecretOneShot: "1回承認",
  decApproveObligation: "義務を承認",
  decApproveAllGoal: (n) => `一括承認 (${n})`,
  decAcceptRisk: "リスク受容",
  decInspectSession: "セッション詳細",
  decForceAgree: "強制合意",
  decExpireThread: "期限切れにする",
  decJumpToQueue: "決定キューへ移動",
  decLinkedBadge: (id) => `決定 ${id}`,
  decHitCount: (n) => `再要求 ${n}回`,
  decPriorCount: (n) => `+${n}件 過去履歴`,
  decSourceLabels: {
    policy: "ポリシー",
    traceknot_obligation: "Traceknot 義務",
    traceknot_defect: "Traceknot 欠陥",
    coord_thread: "調整スレッド",
  },
  decKindLabels: {
    L3_MUTATION_APPROVAL: "L3 変更承認",
    L3_SECRET_HEURISTIC_APPROVAL: "ヒューリスティック機密",
    CONSTITUTION_AMENDMENT: "憲法改正",
    ESCALATED_CONFLICT_OR_BISECT: "競合エスカレーション",
    BUDGET_OR_LOOP_BREACH: "予算/ループ違反",
    TRACEKNOT_OBLIGATION_APPROVAL: "義務承認",
    TRACEKNOT_OBLIGATION: "義務承認",
    TRACEKNOT_DEFECT_RISK: "欠陥リスク受容",
    TRACEKNOT_DEFECT: "欠陥リスク受容",
    COORD_THREAD_ESCALATED: "エスカレーション済スレッド",
  },
  decStatusLabels: {
    pending: "待機中",
    approved: "承認済",
    rejected: "却下",
    downgraded: "降格",
    consumed: "消費済",
    expired: "期限切れ",
  },
  warningsTitle: "スナップショット警告",
  chipTrain: "トレイン",
  chipGoals: "目標",
  chipInv: "不変",
  chipHeal: "修復",
  chipFriction: "ブロック",
  secGoals: "目標契約 (Goal Contracts)",
  goalObl: "義務",
  goalDef: "欠陥",
  goalUnlock: "ロック解除",
  goalUnmet: "未達",
  goalAwaitingApproval: "承認待ち",
  drawerGateAwaitingApproval: (count, ids) =>
    `自動検証はすべて通過 — オペレーター承認 ${count}件 待機中 (${ids})`,
  goalUnlockPlaceholder: "オペレーターによるロック解除理由を入力…",
  goalConfirmUnlock: "解除を確定",
  cancelBtn: "キャンセル",
  inspectBtn: "詳細",
  copyLinkBtn: "リンクコピー",
  pendingDecBadge: (n) => `待機 ${n}`,
  drawerBack: "← 戻る",
  drawerClose: "閉じる",
  drawerTitle: (id) => `セッション ${id}`,
  drawerLoading: "セッション詳細を読み込み中…",
  drawerRefresh: "詳細を更新",
  drawerMeta: "セッション情報",
  drawerGoals: "Traceknot 目標達成状況",
  drawerDecisions: "セッション承認・決定項目",
  drawerThreads: "調整スレッド",
  drawerWaivers: "有効な例外 (Waivers)",
  drawerEmptyGoals: "このセッションに紐づく Traceknot 目標はありません。",
  drawerEmptyDecisions: "このセッションに紐づく決定項目はありません。",
  drawerBasis: "テスト基準 (Basis)",
  drawerObligations: "義務チェックリスト",
  drawerEvidence: "外部検証証拠",
  drawerDefects: "欠陥一覧",
  drawerRiskAcceptances: "有効なリスク受容",
  drawerDeliveryGate: "デリバリーゲート",
  drawerGateAllowed: "許可",
  drawerGateBlocked: "ブロック中",
  drawerSnapshotMatched: "スナップショット一致",
  drawerSnapshotStale: "スナップショット古い",
  drawerContractMatched: "契約一致",
  drawerWorktreeClean: "クリーン作業ツリー",
  drawerWorktreeDirty: "未コミット変更あり",
  drawerReverify: "再検証",
  drawerVerifyRunning: "検証中…",
  drawerVerifyStartedToast: (id) => `非同期検証を開始しました: ${id}`,
  drawerVerifyAlreadyRunningToast: (id) => `すでに検証実行中です: ${id}`,
  drawerUnlockGoal: "目標をロック解除",
  drawerUnlockedBy: (by, reason) => `${by} が解除: ${reason}`,
  drawerApproveObligation: "義務を承認",
  drawerOblSummaryPlaceholder: "オペレーター確認サマリー…",
  drawerConfirmApprove: "承認を確定",
  drawerOblApprovedToast: (id) => `義務を承認しました: ${id}`,
  drawerGoalBatchApprovedToast: (n, id) => `${n}件の義務を一括承認しました: ${id}`,
  drawerOutputExcerpt: "出力抜粋",
  drawerExpectedResult: "期待結果",
  drawerMinIndependence: "独立性",
  drawerRejectionReasons: "却下理由",
  drawerAcceptRisk: "リスク受容",
  drawerRiskReasonPlaceholder: "リスク受容理由…",
  drawerRiskMitigationPlaceholder: "緩和策…",
  drawerRiskTtlLabel: "TTL(時間)",
  drawerConfirmAcceptRisk: "リスク受容を確定",
  drawerRiskAcceptedToast: (id) => `リスク受容を登録しました: ${id}`,
  conflictMergeWarning: "実マージ競合が検出されました — パス例外では競合行は解消されません。",
  conflictWaivedBadge: "例外許可済",
  conflictWaiveBtn: "パス例外",
  conflictWaivePrefixPlaceholder: "パス接頭辞 (例: src/app.ts)…",
  conflictWaiveReasonPlaceholder: "例外理由…",
  conflictWaiveTtlLabel: "TTL(分)",
  conflictConfirmWaive: "例外を確定",
  conflictWaivedToast: (p) => `パス例外を登録しました: ${p}`,
  conflictMarkPeerDone: (peerId) => `${peerId} を完了`,
  conflictInspectA: "A 詳細",
  conflictInspectB: "B 詳細",
  secWaivers: "有効な競合例外 (Waivers)",
  waiverRevokeBtn: "取り消し",
  waiverRevokedToast: "パス例外を取り消しました",
  waiverGrantedBy: (by) => `許可: ${by}`,
  threadForceAgree: "強制合意",
  threadExpire: "期限切れにする",
  threadNotePlaceholder: "任意のオペレーター処理メモ…",
  threadResolvedToast: (r) => `スレッドを処理しました: ${r}`,
  roundTitle: (cur, max) => `ラウンド ${cur}/${max}`,
  telemetryTitle: "メッシュテレメトリ",
  telemetryExpand: "展開",
  telemetryCollapse: "折りたたむ",
  telemetryAutoTag: "自動",
  secTrain: "Ship Train キュー",
  emptyTrain: "Ship Train キューに項目はありません。",
  secInvariants: "不変条件ファイアウォール",
  emptyInvariants: "登録された不変条件はありません。",
  secHealing: "自己修復ジョブ",
  emptyHealing: "稼働中の自己修復ジョブはありません。",
  secFriction: "フック摩擦 (24時間)",
  emptyFriction: "過去24時間のフックブロックはありません。",
  frictionTopRules: "上位ルール",
  frictionRecent: "最近のブロック",
  trainEjections: (n) => `除外 ×${n}`,
  invHits: (tr, ov) => `検出 ${tr} · 上書き ${ov}`,
  healRetries: (n) => `再試行 ${n}`,
  healDepth: (n) => `深さ ${n}`,
  copiedHashToast: (h) => `ハッシュをコピーしました: ${h}`,
  secConflicts: "ワークツリー競合",
  secSessions: "稼働セッション & ワークツリー",
  secThreads: "3ラウンド調整タイムライン",
  secLocks: "排他リソースロック",
  secHandoffs: "ハンドオフキュー",
  emptyConflicts: "重複しているファイルやリソースはありません。",
  emptySessions: "登録済みのセッションはありません。",
  emptyThreads: "調整スレッドはまだありません。",
  emptyLocks: "占有中の deploy/merge/migration ロックはありません。",
  emptyHandoffs: "待機中のハンドオフはありません。",
  sevMerge: "実マージ競合",
  sevClean: "自動マージ可",
  sevOverlap: "パス占有重複",
  sevDetailMerge: (n) => `${n} ファイルで実マージ競合`,
  sevDetailClean: "同一ファイルだが行は非重複（自動マージ可）",
  sevDetailOverlap: "パス・リソース占有の重複",
  requestSync: "調整依頼",
  syncPrompt: (a, b, sev, paths) => `coord-broker で検出された ${a} ↔ ${b} ${sev}(${paths}) について 3ラウンド調整を開始してください。`,
  sharedResource: "共有リソース",
  chipMergeTitle: "実マージ競合ファイル（クリックで開く）",
  chipTitle: "クリックでエディタ起動・パスコピー",
  openEditor: "開く",
  openEditorTitle: "ローカルエディタでワークツリーを開く (RSCode / VS Code / Cursor / Zed)",
  openEditorOk: (editor, target) => `${editor} で開きました: ${target}`,
  openEditorFail: "エディタ起動に失敗しました",
  copyLinkTitle: (id) => `クリックで conversation://${id} をコピー（iframe 直接遷移は未対応）`,
  copiedLinkToast: "セッションリンクをコピーしました · 検索またはチャットへ貼付",
  copiedPathToast: (p) => `パスをコピーしました: ${p}`,
  openedFileToast: (p) => `開きました: ${p}`,
  sentMsgToast: "チャットに調整依頼を送信しました",
  cannotMsgToast: "会話内のサイドペインから依頼できます",
  noteBtn: "メモ",
  closeBtn: "閉じる",
  doneBtn: "完了",
  releaseBtn: "解除",
  dismissBtn: "削除",
  sendBtn: "送信",
  notePlaceholder: "次回 PreInvocation に注入する1行指示…",
  noteDelivered: "配信済",
  noteQueued: "待機中",
  noPath: "(パス未指定)",
  noReason: "理由なし",
  unclaimedFiles: (n) => `未登録の変更ファイル ${n}件`,
  roundLogs: (n) => `ラウンドログ (${n})`,
  showMore: (n) => `残り ${n} 件を表示`,
  collapseTop: (n) => `上位 ${n} 件のみ表示`,
  statusLabels: {
    analyzing: "分析中",
    coordinating: "調整中",
    implementing: "実装中",
    blocked: "待機/ブロック",
    done: "完了",
  },
  threadLabels: {
    open: "進行中",
    agreed: "合意済",
    escalated: "エスカレーション",
    expired: "期限切れ",
  },
  justNow: "たった今",
  secAgo: (n) => `${n}秒前`,
  minAgo: (n) => `${n}分前`,
  hrAgo: (n) => `${n}時間前`,
  expired: "期限切れ",
  secLeft: (n) => `残り ${n}秒`,
  minSecLeft: (m, s) => `${m}分 ${s}秒`,
};

const DICT: Record<Locale, Messages> = { en: EN, ko: KO, zh: ZH, ja: JA };

export function normalizeLocale(raw?: string): Locale | null {
  if (!raw) return null;
  const s = raw.toLowerCase();
  if (s.startsWith("ko")) return "ko";
  if (s.startsWith("zh")) return "zh";
  if (s.startsWith("ja")) return "ja";
  if (s.startsWith("en")) return "en";
  return null;
}

export function detectLocale(hostLocale?: string): Locale {
  try {
    const saved = normalizeLocale(window.localStorage.getItem(LOCALE_STORAGE_KEY) ?? undefined);
    if (saved) return saved;
  } catch {
    // Ignore storage denial inside sandboxed iframes.
  }
  const host = normalizeLocale(hostLocale);
  if (host) return host;
  const nav = normalizeLocale(typeof navigator !== "undefined" ? navigator.language : undefined);
  return nav ?? "en";
}

export function hasSavedLocale(): boolean {
  try {
    return normalizeLocale(window.localStorage.getItem(LOCALE_STORAGE_KEY) ?? undefined) !== null;
  } catch {
    return false;
  }
}

export function saveLocale(loc: Locale): void {
  try {
    window.localStorage.setItem(LOCALE_STORAGE_KEY, loc);
  } catch {
    // Ignore storage denial inside sandboxed iframes.
  }
}

export function getMessages(loc: Locale): Messages {
  return DICT[loc] ?? EN;
}
