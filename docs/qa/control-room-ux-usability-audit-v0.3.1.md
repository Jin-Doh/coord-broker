# Coord Broker Control Room v0.3.1 (+ P2-1..P2-7) — UX 사용성 · 계약 정합성 최종 감사 보고서

- **감사 대상**: Coord Broker v0.3.1 + P2-1..P2-7 Control Room 인체공학 개선 (`B11`, `B12`, `B13`, `B14`, `OBL-10`, `OBL-11`, `OBL-12-UX-USABILITY-FOLLOWUP`, `OBL-13-P2-ERGONOMICS`)
- **감사 주체**: 독립 UX/QA 감사자 (`ux-qa-auditor`)
- **버전 일치 확인**: `plugin/plugin.json` (`"0.3.1"`), `ui/src/main.ts` (`"0.3.1"`)
- **최종 판정**: **PASS** (`Open P0 = 0`, `Open P1 = 0` — v0.3.1 감사 중 적발한 **P1 1건** 수정 및 재검증 완료, 후속 제안 **P2-1..P2-7 7건 전량 구현 및 독립 검증 완료**)

---

## 1. 독립 검증 매트릭스 (Verification Matrix)

### 1.1 빌드 · 정적 분석 · 단위 · E2E · Go 백엔드 최종 실측 결과

| 검증 항목 | 실행 명령 / 대상 | 독립 실측 결과 | 판정 |
|---|---|---|---|
| **TypeScript Strict Typecheck** | `cd ui && npm run typecheck` (`tsc --noEmit --strict`) | 오류 **0건**, `as any`/`as never`/`as unknown as` **0건** | **PASS** |
| **단일 HTML 번들 & CSP (OBL-06)** | `cd ui && npm run build && wc -c ../internal/mcpserver/ui_dist/board.html` + 외부 태그 URL 검사 | **915,126 bytes (893.7 KB <= 1 MiB)**, 외부 `<script>/<link>/<img>/<iframe>` URL **0건** (`ZERO_EXTERNAL_TAG_URLS`) | **PASS** |
| **DOM Testing Library 스위트 (OBL-07)** | `cd ui && bun test` (`ui/tests/board.test.ts`) | **15 pass, 0 fail (186 `expect()` assertions)**, `847ms` | **PASS** |
| **Playwright 실 브라우저 E2E (OBL-08)** | `cd ui && bun run test:e2e` (`ui/tests/e2e.pw.mjs`, 실 MCP App `postMessage` 브리지) | Wide `1440x900` (EN / KO / Drawer / `AWAITING_APPROVAL` / Repo Filter / Resolved Dedup / P2-1..P2-7) + Narrow `390x844` (Compact Hero / Filter Chips / Above-the-Fold 1st Card / Full-bleed Sheet) 전 시나리오 통과, **0 `console.error` / 0 `pageerror`**, 스크린샷 6매 고해상도 육안 검증 완료 | **PASS** |
| **Go MCP Server 동시성/계약 테스트 (OBL-10, OBL-13)** | `go test -count=1 -race ./internal/mcpserver/...` | **13/13 PASS (`-race`, `-count=1`, `10.937s`)** — `TestV031CrossRepoPendingDecisionCounts` 포함, `t.Skip` 0건 | **PASS** |
| **CSS 중복 셀렉터 회귀 점검** | `ui/src/styles.css` 컨텍스트 인식(`@media`/`@container`/`@supports`) AST/블록 검사 | P2-1..P2-7 신규 추가 규칙 중 컨텍스트 내 중복 셀렉터 **0건** *(기존 `@container board (max-width: 520px)` 내 `.metric-num` 1건은 이전 Phase 레거시)* | **PASS** |

---

### 1.2 Go ↔ TypeScript v0.3.1 + P2 유선 계약(Wire Contract) 1:1 정합성 검증

#### (A) 스냅샷 요약 · 결정 카드 신규 필드 정합성

| Go 필드 (`internal/model/types.go`, `internal/mcpserver/board_app.go`) | JSON 키 | TS 타입 (`ui/src/main.ts`) | 동작 및 정합성 검증 | 일치 여부 |
|---|---|---|---|---|
| `boardSummary.PendingDecisions` | `pending_decisions` | 파생(`pendingDecisions.length`) | 필터 적용 기준 3대 소스(정책 + Traceknot 의무/결함 + 에스컬레이션 스레드) 대기 건수 일치 | **MATCH** |
| `boardSummary.GlobalPendingDecisions` | `global_pending_decisions` | `BoardSummary.global_pending_decisions?: number` | 전체 저장소 기준 중복 제거(`DecisionID` / `GoalID` / `ThreadID`) 합계; `All Repos` 시 `pending_decisions`와 동일 | **MATCH** |
| `boardSummary.OtherReposPendingDecisions` | `other_repos_pending_decisions` | `BoardSummary.other_repos_pending_decisions?: number` | 단일 저장소 필터 시 타 저장소 대기 건수 정확 산출 (`Global - Filtered`), `#other-repos-pending-btn` 표시 트리거 | **MATCH** |
| `model.DecisionCard.HitCount` | `hit_count` | `BoardDecisionCard.hit_count?: number` | `> 1`일 때 4개 언어 배지(`×N` / `재요청 N회` / `重试 N次` / `再要求 N回`) 표시 | **MATCH** |
| `model.DecisionCard.UpdatedAt` | `updated_at` | `BoardDecisionCard.updated_at?: string` | 대기 카드 최신 활동순 정렬 및 `updated_at \|\| created_at` 상대 시각 표기 | **MATCH** |
| `model.DecisionCard.ExpiresAt` | `expires_at` | `BoardDecisionCard.expires_at?: string` | 대기 카드 우측 실시간 `.countdown` (`data-expires-at`, 1초 틱) 표기 | **MATCH** |
| `boardDecisionCard.SessionLabel` | `session_label` | `BoardDecisionCard.session_label?: string` | `session.Title → goal.Summary(64 runes) → branch → shortID` 우선순위 해석, `sess:<id>` 옆 말줄임 배지 표시 | **MATCH** |
| `boardDecisionCard.RepoName` | `repo_name` | `BoardDecisionCard.repo_name?: string` | 짧은 저장소 배지(`.repo-badge`, 동명 충돌 시 `parent/base`, `title`에 전체 경로) 표시 | **MATCH** |
| `boardSnapshot.Repos` / `FilterRepo` | `repos`, `filter_repo` | `BoardSnapshot.repos`, `filter_repo?` | 세션 + Traceknot 목표 + `decision_queue` 합집합 구성, 최초 스냅샷 `selectedRepo` 초기화 및 폴링·변경 호출 전반 유지 | **MATCH** |

#### (B) 14종 변경(Mutating) `coord_app_*` 도구 필터 보존 전수 검증

| 도구명 | Go 필터 파라미터 (`board_app.go` / `goal_tools.go`) | UI 전달 인자 (`ui/src/main.ts`) | 필터 보존 검증 |
|---|---|---|---|
| `coord_app_mark_session_done` | `repo_root` (`appMarkDoneArgs`) | `repo_root: selectedRepo` | **MATCH** |
| `coord_app_add_note` | `repo_root` (`appAddNoteArgs`) | `repo_root: selectedRepo` | **MATCH** |
| `coord_app_dismiss_note` | `repo_root` (`appDismissNoteArgs`) | `repo_root: selectedRepo` | **MATCH** |
| `coord_app_prune_stale` | `repo_root` (`appPruneStaleArgs`) | `repo_root: selectedRepo` | **MATCH** |
| `coord_app_resolve_decision` | `repo_root` (`appResolveDecisionArgs`) | `repo_root: selectedRepo` | **MATCH** |
| `coord_app_set_kill_switch` | `repo_root` (`appSetKillSwitchArgs`) | `repo_root: selectedRepo` | **MATCH** |
| `coord_app_unlock_goal` | `repo_root` (`appUnlockGoalArgs`) | `repo_root: selectedRepo` | **MATCH** |
| `coord_app_accept_risk` | `repo_root` (`appAcceptRiskArgs`) | `repo_root: selectedRepo` | **MATCH** |
| `coord_app_approve_obligation` | `repo_root` (`appApproveObligationArgs`) | `repo_root: selectedRepo` | **MATCH** |
| `coord_app_start_verify` | `repo_root` (`appStartVerifyArgs`, 비동기 응답) | `repo_root: selectedRepo` | **MATCH** |
| `coord_app_revoke_waiver` | `repo_root` (`appRevokeWaiverArgs`) | `repo_root: selectedRepo` | **MATCH** |
| `coord_app_resolve_thread` | `repo_root` (`appResolveThreadArgs`) | `repo_root: selectedRepo` | **MATCH** |
| `coord_app_release_lock` | `repo_root`(대상 락) + `filter_repo` (`*string`, 스냅샷 필터) *(V031-D01 수정)* | `repo_root: lk.repo_root, filter_repo: selectedRepo` | **MATCH** |
| `coord_app_waive_conflict` | `repo_root`(대상 예외) + `filter_repo` (`*string`, 스냅샷 필터) *(V031-D01 수정)* | `repo_root: c.a.session.repo_root, filter_repo: selectedRepo` | **MATCH** |

---

## 2. v0.3.1 적발 및 조치 완료 결함 (P0/P1)

| ID | 심각도 | 결함 내용 및 근본 원인 | 조치 내역 | 재검증 상태 |
|---|---|---|---|---|
| **V031-D01** | **P1** | **`All Repos` 모드에서 `coord_app_release_lock` / `coord_app_waive_conflict` 실행 시 타 저장소 데이터 일시 소실**: 두 도구는 대상 엔티티 식별을 위해 필수 `repo_root`에 특정 저장소 경로를 전달해야 하는데, Go 핸들러가 동일한 `args.RepoRoot`를 `buildBoardSnapshot` 필터로 그대로 사용하여 `All Repos`(`selectedRepo === ""`) 화면에서 타 저장소 데이터가 최대 12초간 사라지는 불일치 발생. | Go (`internal/mcpserver/board_app.go`, `server_test.go`): `FilterRepo *string` (`json:"filter_repo,omitempty"`) 추가 및 `buildBoardSnapshot` 우선 적용 + 회귀 테스트.<br>UI (`ui/src/main.ts`, `ui/tests/board.test.ts`): 두 호출에 `filter_repo: selectedRepo` 전달 + 단위 테스트 및 재빌드. | **CLOSED (VERIFIED)** (`go test -race` 13/13 PASS, `bun test` 15/15 PASS, `test:e2e` PASS) |

---

## 3. P2-1..P2-7 사용성 개선 항목 구현 및 독립 검증 완료 (IMPLEMENTED & VERIFIED)

1차 v0.3.1 감사에서 도출한 7건의 사용성 개선 후보(`P2-1`..`P2-7`)가 모두 구현되어 독립 코드 대조 · 테스트 · 고해상도 스크린샷 검증을 통과하였다.

| 항목 ID | 개선 항목 | 구현 근거 (`internal/` · `ui/`) | 독립 검증 결과 | 상태 |
|---|---|---|---|---|
| **P2-1** | **교차 저장소 대기 결정 알림 (Cross-Repo Blind-Spot Indicator)** | Go `boardSummary`에 `pending_decisions` · `global_pending_decisions` · `other_repos_pending_decisions` 추가 및 3대 소스(정책/Traceknot/스레드) 중복 없는 전역 집계(`internal/mcpserver/board_app.go`). UI `#other-repos-pending-btn` (`.other-repos-pill`)이 단일 저장소 필터 상태에서 타 저장소 대기 건수를 4개 언어(`Other repos +N` / `타 저장소 +N` / `其他仓库 +N` / `他リポ +N`)로 표시하고 1클릭으로 `All Repos` 전환. | `TestV031CrossRepoPendingDecisionCounts` (Repo A/B/빈 Repo C/All Repos) PASS + `bun test` P2-1 테스트 PASS + E2E 통과 | **IMPLEMENTED & VERIFIED** |
| **P2-2** | **파괴적 액션 2단계 확인 안전장치 (Destructive 2-Step Arming)** | `applyArmedButton` (`ui/src/main.ts`)으로 `L3 Hard Stop`, `L1 Freeze`, 세션/Drawer `Done`, 충돌 `Mark <peer> Done`에 4초 인라인 재클릭 확인(`data-armed="true"`, `aria-pressed="true"`, `.is-armed` 코럴 펄스, 4개 언어 `Confirm?` / `다시 클릭 확인` 등) 적용. `Escape` · 외부 클릭(`handleDocumentClick`) · 4초 타이머 · `destroy()` 시 안전 해제. | `bun test`에서 1차 클릭 RPC 0건, 2차 클릭 실행, `Escape`/외부 클릭 해제 모두 PASS | **IMPLEMENTED & VERIFIED** |
| **P2-3** | **Decision Queue 소스/티어 빠른 필터 칩** | 대기 카드 `>= 4`건(또는 비-`all` 활성) 시 `.decision-filter-bar`에 `All` / `L3 Policy` / `Traceknot` / `Threads` 칩 + 실시간 건수 표시(`classifyDecisionFilter`가 Go 실제 `source`/`kind` 전체 매핑). 12초 폴링 후 활성 칩 유지, 빈 결과 시 1클릭 `Show All` 초기화 제공. | `board-wide-1440x900.png` 및 `board-narrow-390x844.png` 육안 확인(390px에서도 1행 깔끔 수납) + `bun test` P2-3 PASS | **IMPLEMENTED & VERIFIED** |
| **P2-4** | **제목(`title`) 미지정 세션 카드 클릭 헤더 폴백** | 세션 카드가 항상 `.session-title-btn`을 `s.title \|\| primaryGoal?.summary \|\| s.branch \|\| shortID(s.session_id)` 폴백 체인으로 렌더링(`title` 툴팁 포함). | `ui/src/main.ts` 코드 확인 + `bun test` P2-4 단언 PASS | **IMPLEMENTED & VERIFIED** |
| **P2-5** | **좁은 `aux_pane` (`<=480px`) 첫 화면 밀도 최적화** | `readCompactPref()`가 `localStorage` 미설정 시 `window.innerWidth <= 480`에서 `heroCompact = true` 기본값 적용. `@media (max-width: 480px)` 패딩/간격 최적화 + `min-height: 28px` 탭 타겟 유지. | `board-narrow-390x844.png` 고해상도 육안 확인: 1줄 컴팩트 히어로 + 필터 칩 + 첫 결정 카드 전체(`Approve`/`Downgrade`/`Reject` 포함)가 첫 화면 안에 0 가로 오버플로로 수납됨 | **IMPLEMENTED & VERIFIED** |
| **P2-6** | **동명 저장소 Basename 구분 + 완료 토스트 + 로케일 전환 토스트 정리** | `formatRepoDisplayName()`이 중복 basename 충돌 시 `parent/base` 자동 표기(`#repo-select`, `.repo-badge`). `Prune` · `Mark Done` 성공 토스트 추가. `#lang-select` 변경 시 `clearToast()`로 이전 언어 토스트 즉시 해제. | `bun test` P2-6 PASS + `board-wide-ko-1440x900.png`에서 영문 토스트 잔존 텍스트 0건 확인 | **IMPLEMENTED & VERIFIED** |
| **P2-7** | **운영자 키보드 단축키 + Wide Drawer 헤더 정리** | 전역 `r`(새로고침) · `g`(결정 큐 이동) · `j`/`k`(결정 카드 `.kb-focused` 탐색) · `Esc`(Drawer 닫기/무장 해제/포커스 해제) 단축키(`INPUT`/`TEXTAREA`/`SELECT`/`contentEditable` 및 수정키 제외) + 하단 `.board-footer` 4개 언어 힌트. `@media (min-width: 720px)`에서 `.drawer-back-btn` 숨김 + Wide Drawer 초기 포커스 `closeBtn`으로 분기. | `board-wide-drawer-1440x900.png`(`← Back` 숨김, `Close`만 표시) 및 `board-narrow-drawer-390x844.png`(`← Back` 유지) 육안 확인 + `bun test` P2-7 PASS | **IMPLEMENTED & VERIFIED** |

---

## 4. 비차단 잔여 관찰 메모 (Non-blocking Residual Notes)

1. **Wide Drawer (`>=720px`) `Tab` 포커스 트랩 순환 경계**: 초기 포커스는 `closeBtn`으로 정상 이동하나, `getFocusableElements()`가 `display: none` 상태인 `.drawer-back-btn`을 후보 목록에서 제외하지 않아 `Shift+Tab`으로 첫 가시 버튼(`Refresh Detail`) 이전으로 이동할 때 경계 순환이 완벽히 감싸지지 않을 수 있음(경미한 A11y 개선 여지, 차기 패치에서 `getComputedStyle(node).display !== "none"` 필터 추가 권장).
2. **토스트 로케일 전환 페이드 잔상**: `clearToast()`가 `.show` 제거와 동시에 `textContent = ""`를 수행해 180ms opacity 전환 중 순간적으로 빈 칩이 페이드아웃될 수 있음(시각적 결함 아님, 영문 텍스트 누출 0건).

---

## 5. 최종 판정

> **PASS (`Open P0 = 0`, `Open P1 = 0`)** — Coord Broker Control Room v0.3.1 및 P2-1..P2-7 전 항목은 Go ↔ TS 유선 계약 정합성, 단일 HTML 번들(`893.7 KB <= 1 MiB`) / CSP(외부 태그 URL 0건), Testing Library(`15/15`, `186 assertions`), Playwright 실 브라우저 Wide/Narrow E2E(`0` 오류), Go `-race` 테스트(`13/13`), 4개 언어 i18n 및 고해상도 시각 검사를 모두 통과하였다.
