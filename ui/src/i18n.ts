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
  includeDone: string;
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
  briefBehind: (count: number) => string;
  briefClean: (count: number) => string;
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
  includeDone: "Done",
  autoOn: "Auto 3s",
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
  briefBehind: (n) => `Zero conflicts. ${n} session(s) are behind origin/main.`,
  briefClean: (n) => `All ${n} active session(s) are conflict-free.`,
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
  includeDone: "완료 포함",
  autoOn: "자동 3s",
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
  briefBehind: (n) => `충돌 0건. 다만 origin/main보다 뒤처진 세션이 ${n}개 있어요.`,
  briefClean: (n) => `활성 세션 ${n}개 전부 충돌 0건. 정상 상태예요.`,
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
  includeDone: "含已完成",
  autoOn: "自动 3s",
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
  briefBehind: (n) => `0 冲突。但有 ${n} 个会话落后于 origin/main。`,
  briefClean: (n) => `全部 ${n} 个活跃会话均无冲突，状态良好。`,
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
  includeDone: "完了含む",
  autoOn: "自動 3s",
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
  briefBehind: (n) => `競合 0件。ただし origin/main より遅れているセッションが ${n}件 あります。`,
  briefClean: (n) => `全 ${n} セッション競合 0件。正常稼働中です。`,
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
