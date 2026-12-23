# Coord Broker Control Room V2 — UX 사용성 · 멘탈 모델 · Go↔TS 계약 감사 보고서

- **감사 대상**: `coord-broker` (Wave 2 산출물 — MCP Server App Tools + Control Room UI)
- **감사 주체**: Wave 3 Verifier B (`ux-qa-auditor`, 독립 검증자)
- **근거 범위**: `B07`, `B09`, `B10`, `OBL-06`, `OBL-07`, `OBL-08`, `OBL-09`
- **최종 판정**: **PASS** (`Open P0 = 0`, `Open P1 = 0`, 발견된 `P1` 4건 + `P2` 2건 전원 수정 및 독립 재검증 완료)

---

## 1. 감사 범위 및 독립 검증 매트릭스 (Scope & Verification Matrix)

### 1.1 의무(Obligation)별 독립 실행 검증 결과

| 의무 ID | 검증 항목 | 독립 실행 명령 / 근거 | 실측 결과 | 판정 |
|---|---|---|---|---|
| **OBL-06** | 단일 HTML 번들 크기(`<= 1 MiB`) & CSP(외부 URL 0건) | `npm run typecheck && npm run build && wc -c ../internal/mcpserver/ui_dist/board.html` + `rg -n '<(script\|link\|img\|iframe)[^>]+https?://' board.html` | `tsc --noEmit --strict` 오류 0건, 번들 크기 **898,685 bytes (877.6 KB <= 1,048,576 bytes)**, 외부 태그 URL **0건** (`ZERO_EXTERNAL_TAG_URLS`; 내장 URL 문자열은 SVG xmlns 및 `@modelcontextprotocol/ext-apps` 스키마 리터럴만 존재) | **PASS** |
| **OBL-07** | Testing Library DOM 단위/상호작용 스위트 | `bun test` (`ui/tests/board.test.ts`, `happy-dom` + `@testing-library/dom` + `@testing-library/user-event`) | **8 pass, 0 fail** (**110 `expect()` assertions**), `575ms–610ms` 소요 | **PASS** |
| **OBL-08** | 실 헤드리스 Chromium Playwright E2E (Wide + Narrow) | `bun run test:e2e` (`ui/tests/e2e.pw.mjs`, 실제 MCP App `postMessage` JSON-RPC 브리지) | `1440x900` (EN/KO/Drawer) + `390x844` (Narrow `aux_pane`/Full-bleed Sheet) 전 시나리오 통과, **0 `console.error` / 0 `pageerror`**, 스크린샷 5매 고해상도 육안 검증 완료 | **PASS** |
| **OBL-09** | Go ↔ TypeScript 유선 계약(Wire Contract) 및 UX 멘탈 모델 감사 | `internal/mcpserver/{board_app,goal_tools,server}.go` + `internal/traceknot/types.go` + `internal/model/types.go` ↔ `ui/src/{main,i18n,styles,template}.*` 1:1 대조 + `go test -count=1 -race ./internal/mcpserver/...` | Go `mcpserver` 테스트 **10/10 PASS (`-race`, `-count=1`)**, 1차 감사에서 적발한 **P1 계약/UX 결함 4건 + P2 2건** 수정 후 재검증 **100% 일치** | **PASS** |

---

### 1.2 Go ↔ TypeScript 유선 계약(Wire Contract) 1:1 대조 매트릭스

`internal/mcpserver/server.go`의 모든 `coord_app_*` 핸들러는 `decodeStrictArgs` (`DisallowUnknownFields`)를 강제하므로, UI가 전송하는 인자 키 1개라도 불일치하면 런타임 오류가 발생한다. 전수 대조 결과:

#### (A) App-Only MCP 도구 19종 인자 및 응답 계약

| 도구명 (`Visibility: ["app"]`) | Go 인자 구조체 (`board_app.go` / `goal_tools.go`) | UI 호출 인자 (`ui/src/main.ts`) | Go 반환 형식 (`StructuredContent`) | 일치 여부 |
|---|---|---|---|---|
| `coord_app_snapshot` | `openBoardArgs` (`repo_root`, `cwd`, `include_done`) | `{ include_done }` | `boardResult(boardSnapshot)` | **MATCH** |
| `coord_app_session_detail` | `appSessionDetailArgs` (`session_id`, `goal_id`) | `{ session_id, goal_id? }` | `appJSONResult(appSessionDetailOutput)` | **MATCH** |
| `coord_app_approve_obligation` | `appApproveObligationArgs` (`goal_id`, `obligation_id`, `expected_snapshot_id`, `expected_contract_hash`, `summary`, `artifacts`, `include_done`, `repo_root`) | `{ goal_id, obligation_id, expected_snapshot_id, expected_contract_hash?, summary?, include_done }` | `boardResult(boardSnapshot)` | **MATCH** |
| `coord_app_accept_risk` | `appAcceptRiskArgs` (`goal_id`, `target_id`, `reason`, `mitigation`, `ttl_hours`, `include_done`, `repo_root`) | `{ goal_id, target_id, reason, mitigation, ttl_hours?, include_done }` | `boardResult(boardSnapshot)` | **MATCH** |
| `coord_app_unlock_goal` | `appUnlockGoalArgs` (`goal_id`, `reason`, `include_done`, `repo_root`) | `{ goal_id, reason, include_done }` | `boardResult(boardSnapshot)` | **MATCH** |
| `coord_app_start_verify` | `appStartVerifyArgs` (`goal_id`, `worktree_path`, `include_done`, `repo_root`) | `{ goal_id, worktree_path?, include_done }` | `appJSONResult(appStartVerifyOutput)` (`started`, `already_running`, `goal_id`) | **MATCH** |
| `coord_app_waive_conflict` | `appWaiveConflictArgs` (`repo_root`, `session_a`, `session_b`, `path_prefix`, `reason`, `ttl_minutes`, `include_done`) | `{ repo_root, session_a, session_b, path_prefix, reason, ttl_minutes, include_done }` | `boardResult(boardSnapshot)` | **MATCH** |
| `coord_app_revoke_waiver` | `appRevokeWaiverArgs` (`waiver_id`, `include_done`, `repo_root`) | `{ waiver_id, include_done }` | `boardResult(boardSnapshot)` | **MATCH** |
| `coord_app_resolve_thread` | `appResolveThreadArgs` (`thread_id`, `resolution`, `note`, `ownership_updates`, `include_done`, `repo_root`) | `{ thread_id, resolution, note?, include_done }` | `boardResult(boardSnapshot)` | **MATCH** |
| `coord_app_prune_stale` | `appPruneStaleArgs` (`stale_minutes`, `include_blocked`, `include_done`) | `{ stale_minutes: 20, include_blocked, include_done }` | `boardResult(boardSnapshot)` | **MATCH** |
| `coord_app_resolve_decision` | `appResolveDecisionArgs` (`decision_id`, `verdict`, `expected_diff_tree_hash`, `note`, `include_done`) | `{ decision_id, verdict, expected_diff_tree_hash?, note?, include_done }` | `boardResult(boardSnapshot)` | **MATCH** |
| `coord_app_set_kill_switch` | `appSetKillSwitchArgs` (`level`, `reason`, `include_done`) | `{ level: 1\|2\|3, reason, include_done }` | `boardResult(boardSnapshot)` | **MATCH** |
| `coord_app_budget_status` | `appBudgetStatusArgs` (`{}`) | `{}` | `appJSONResult(appBudgetStatusOutput)` (`kill_switch`, `budgets`) | **MATCH** |
| `coord_app_diff_timeline` | `appDiffTimelineArgs` (`job_id`) | `{ job_id }` | `appJSONResult(appDiffTimelineOutput)` (`job_id`, `entries`) *(D-01 수정 완료)* | **MATCH** |
| `coord_app_open_editor` | `appOpenEditorArgs` (`repo_root`, `worktree_path`, `rel_path`, `editor`) | `{ repo_root, worktree_path, rel_path }` | `appJSONResult(appOpenEditorOutput)` (`opened`, `editor`, `target`) *(D-01 수정 완료)* | **MATCH** |
| `coord_app_mark_session_done` | `appMarkDoneArgs` (`session_id`, `repo_root`, `include_done`) | `{ session_id, repo_root, include_done }` | `boardResult(boardSnapshot)` | **MATCH** |
| `coord_app_release_lock` | `appReleaseLockArgs` (`repo_root`, `resource`, `include_done`) | `{ repo_root, resource, include_done }` | `boardResult(boardSnapshot)` | **MATCH** |
| `coord_app_add_note` | `appAddNoteArgs` (`session_id`, `note`, `include_done`) | `{ session_id, note, include_done }` | `boardResult(boardSnapshot)` | **MATCH** |
| `coord_app_dismiss_note` | `appDismissNoteArgs` (`id`, `include_done`) | `{ id, include_done }` | `boardResult(boardSnapshot)` | **MATCH** |

#### (B) 핵심 응답 페이로드 구조체 대조

- **`boardSnapshot` ↔ `BoardSnapshot`**: `generated_at`, `filter_repo`, `repos`, `sessions`, `worktrees`, `threads`, `locks`, `handoffs`, `notes`, `decisions`, `waivers`, `active_verifies`, `warnings`, `kill_switch`, `budgets`, `train_items`, `invariants`, `healing_jobs`, `goals`, `summary` — 전 필드명 및 중첩 타입 일치.
- **`boardDecisionCard` ↔ `BoardDecisionCard`**: `model.DecisionCard` 14필드 + 확장 9필드(`source`, `operator_sig_required`, `goal_id`, `obligation_id`, `defect_id`, `thread_id`, `snapshot_id`, `contract_hash`, `worktree_path`) — 100% 일치.
  - 투영 `Kind` 문자열(`TRACEKNOT_OBLIGATION_APPROVAL`, `TRACEKNOT_DEFECT_RISK`, `ESCALATED_CONFLICT_OR_BISECT`) — 1차 감사 결함 `D-02` 수정 후 4개 언어 `decKindLabels` 및 테스트/E2E 픽스처까지 완전 정합.
- **`appSessionDetailOutput` ↔ `SessionDetailPayload`**: `session`, `goals`, `decisions`, `threads`, `waivers`, `verify_running` — 100% 일치.
- **`traceknot.GoalDetail` ↔ `GoalDetail`**: `goal`, `latest_run` (`obligation_summary`, `observations`, `evaluations`, `outcomes`, `open_defect_ids`, `accepted_risk_ids`, `rationale`), `defects`, `external_evidence`, `risk_acceptances`, `delivery_gate` — 100% 일치.

---

## 2. 4대 멘탈 모델 UX 감사 (4 Mental Model Lenses)

### Lens 1: Unified Decision Queue & L3 / Traceknot / Thread 시각적 변별력

- **스캔 가능성(Scannability)**:
  - 모든 결정 카드 상단에 **`Tier` 배지 (`L3` coral vs `L2` amber) + `Source` 배지 (`Policy` neutral / `Traceknot Obligation` mint / `Traceknot Defect` coral / `Coord Thread` lav) + `Kind` 배지**가 일관된 순서로 배치되어, 운영자가 1초 내에 정책 게이트(L3 변경)와 Traceknot 품질 의무/결함 및 에스컬레이션 스레드를 구분할 수 있다.
  - `L3` 카드는 코럴 테두리 + 전술 HUD 코너 틱(`.decision-card.is-l3`)으로 시각적 위계가 즉시 부각된다.
- **L3 해시 라벨 및 서명 잠금 명확성**:
  - `L3_MUTATION_APPROVAL`의 `diff_tree_hash`가 `tree:` 대신 **`ast:`** 접두사(`ast:ast9876543`)로 렌더링되어 명령어 AST 바인딩임을 명확히 전달한다.
  - `operator_sig_required: true` 또는 `CONSTITUTION_AMENDMENT` 카드에서는 `[Approve]` 버튼이 비활성화(`disabled`)되고, 라벤더 힌트 배너(`.sig-hint-banner`)가 미서명 UI 승인 차단 사유와 실제 존재하는 서명 경로(`coord-broker exec --verdict-file <path>` / `ResolveDecision` API)를 안내한다 (`D-03` 수정 검증 완료).
- **이력 필터링 (`Show All / Pending Only`)**:
  - `approved`, `rejected`, `downgraded`, `consumed`, `expired` 5종 종결 상태가 모두 4개 언어로 번역되며, 해결된 카드는 `.is-resolved` (`opacity: 0.78`)로 대기 카드와 명확히 분리된다.

### Lens 2: Session-Click Traceknot Achievement & Approval Drawer

- **진입점 및 DOM 격리 안정성**:
  - 세션 카드의 `shortID` 버튼, 세션 제목 버튼, `[Inspect]` 버튼, 그리고 결정 큐 카드의 `[Inspect Session]` 및 충돌 카드의 `[Inspect A]`/`[Inspect B]`에서 모두 동일한 Drawer가 열린다. 세션 링크 복사는 별도 `[Copy Link]` 버튼으로 분리되어 클릭 의도 충돌이 없다.
  - `<div id="session-drawer" class="drawer-root">`가 `#app`의 형제 DOM으로 격리되어 12초 주기 폴링(`pollOnce`)이 `#app`을 재렌더링하더라도 열려 있는 Drawer의 DOM 참조, `scrollTop`, 작성 중이던 인라인 폼 초안(`drafts` Map)이 손실되지 않는다 (`board.test.ts` 및 `e2e.pw.mjs` 검증 통과).
- **인지 부하(Cognitive Load) 및 행동 명확성**:
  - Drawer 본문은 **Session Metadata → Traceknot Goal Achievement (Delivery Gate 배너 → Test Basis → Obligation Checklist → External Evidence → Defects → Active Risk Acceptances) → Session Approvals & Decisions → Linked Threads → Linked Waivers** 순으로 위계화되어 있다.
  - `Delivery Gate` 배너가 `ALLOWED`/`BLOCKED`, `snapshot matched`/`stale`, `contract matched`, `clean`/`dirty worktree`를 한 줄 요약으로 제공해 "왜 전달이 막혀 있는지"를 즉시 이해할 수 있다.
  - 각 의무 행의 `[Approve Obligation]`, 결함 행의 `[Accept Risk]`, 목표 헤더의 `[Re-verify]`(비동기 실행 중 `Verifying…` 상태 잠금), `[Unlock Goal]`(필수 사유 입력 인라인 폼) 버튼은 모두 명시적 확인 단계와 대상 식별자를 포함해 오조작 위험이 낮다.
  - Drawer 내 연결 결정 카드와 메인 결정 큐는 `resolvingDecisions` 키(`tk-obl:...`, `tk-def:...`, `thread:...`, `decision_id`) 및 `drafts`를 공유해 중복 제출(double-submit)이 동기적으로 차단되며, `[Jump to Decision Queue]` 클릭 시 Drawer를 닫고 해당 카드로 스크롤+하이라이트 이동한다.
  - `isDefectOpen`이 `CONFIRMED`를 닫힘으로, 만료된 `ACCEPTED_RISK`를 열림으로 판정하도록 수정(`D-04`)되어 Drawer와 결정 큐 간 결함 상태 일관성이 확보되었다.

### Lens 3: Conflict Pair & Escalated Thread 직접 개입 모델

- **실제 머지 충돌(`merge_conflict`) 경고 명확성**:
  - `severity === "merge_conflict"` 충돌 카드는 사선 해저드 스트라이프 + 코럴 테두리 + `role="alert"` 경고 배너(`Real git merge conflict detected — waiving paths does NOT resolve conflicting lines.` / `실제 git 머지 충돌이 감지되었습니다 — 경로 예외(Waive)로 충돌 라인이 해결되지 않습니다.`)를 표시해, 경로 예외(Waiver)를 실제 머지 해결로 오해하는 위험을 원천 차단한다.
- **개입 버튼 안전성 및 명확성**:
  - `[Waive Path]`는 인라인 폼으로 `path_prefix`(기본 첫 충돌 경로 프리필), `reason`(필수), `TTL(m)`(기본 60분)을 요구하며, 등록된 예외는 하단 `Active Conflict Waivers` 섹션에 카운트다운과 함께 표시되어 즉시 `[Revoke]` 가능하다.
  - `[Mark <peerId> Done]` (`D-06` 폴리시 반영)은 `A ↔ B` 쌍에서 정확히 어떤 세션(`sess-bet`)이 완료 처리되는지 버튼 라벨과 `title`에 명시하여 잘못된 세션을 종료할 위험을 해소했다.
  - 스레드 카드 및 결정 큐의 `[Force Agree]` / `[Expire]` 버튼은 선택적 감사 메모 입력과 함께 `coord_app_resolve_thread`를 호출하며, 백엔드가 양 당사자 세션에 긴급 인젝션을 발행한다.
  - 상단 Kill Switch 바의 `Resume` 버튼은 실패하는 `level: 0` 호출 대신 `coord-broker unkill` 서명 CLI 안내 토스트를 표시해 오해를 방지한다.

### Lens 4: Narrow `aux_pane` (390px) vs Wide Desktop (1440px) & 4개 언어 i18n / A11y

- **반응형 레이아웃 및 시각적 무결성 (5매 고해상도 스크린샷 검증)**:
  - **Wide Desktop (`1440x900`, EN & KO)**: 2컬럼 그리드 + 우측 슬라이드오버 Drawer (`min(560px, 54vw)` + 반투명 블러 백드롭). 가로 스크롤/클리핑 0건, 다크 모드 대비(Contrast) 우수.
  - **Narrow `aux_pane` (`390x844`)**: 상단 바 2줄 래핑, Kill Switch 바 3단 적층, 5칸 메트릭 프레임(`Decisions / Active / Conflicts / Threads / Locks`) 깨짐 없이 수납, Drawer는 풀블리드 시트(`width: 100%`, `>= 380px` 단언 통과) + 상단 고정 `← Back` 헤더로 전환. 1차 감사에서 발견한 `Compact` 버튼의 `.speech-bubble` 상단 테두리 겹침(`D-05`)도 수정되어 깔끔하게 내부 정렬됨.
- **4개 언어 (`en` / `ko` / `zh` / `ja`) 패리티**:
  - `ui/src/i18n.ts`에서 `Messages` 인터페이스를 통해 컴파일 타임(`tsc --strict`) 키 누락을 차단하며, `board-wide-ko-1440x900.png` 육안 검사에서 누출된 영문 키, 깨진 띄어쓰기, 어색한 번역 없음 확인.
- **접근성(A11y) 및 키보드 내비게이션**:
  - Drawer에 `role="dialog"`, `aria-modal="true"`, `aria-labelledby="drawer-title"` 부여, `Tab`/`Shift+Tab` 포커스 트랩, `Escape` 닫기 및 `#app` 폴링 재렌더링 이후에도 `data-trigger-key`를 통한 트리거 버튼 포커스 복원(`board.test.ts` 검증 완료).

---

## 3. 발견 및 조치 완료 결함 내역 (Defects Found & Remediated)

| ID | 심각도 | 영역 | 결함 내용 및 근본 원인 | 담당 및 조치 결과 | 재검증 상태 |
|---|---|---|---|---|---|
| **D-01** | **P1** | Go↔TS Wire Contract | `toolAppOpenEditor` (`internal/mcpserver/board_app.go:1424`) 및 `toolAppDiffTimeline` (`:1822`)이 `StructuredContent`가 비어 있는 `jsonResult(...)`를 반환함. 반면 `ui/src/main.ts:1636,1654`는 `res.structuredContent.editor`/`target`을 검사하여, 실제 Go 서버 연동 시 에디터 실행 성공 후에도 원시 JSON 토스트 표시 및 클립보드 폴백 오동작 발생. | `@mcp-server-author` (#25): 두 핸들러를 `appJSONResult(...)`로 교체 + `server_test.go` 단언 추가. | **CLOSED (VERIFIED)** (`board_app.go:1424,1822` 확인 + `go test -race` PASS) |
| **D-02** | **P1** | Wire Contract & i18n | Go `board_app.go:825,878,920`는 `Kind`로 `TRACEKNOT_OBLIGATION_APPROVAL`, `TRACEKNOT_DEFECT_RISK`, `ESCALATED_CONFLICT_OR_BISECT`를 송신하나, `ui/src/i18n.ts` 4개 언어 `decKindLabels`에는 `TRACEKNOT_OBLIGATION`, `TRACEKNOT_DEFECT`만 존재해 실제 서버 연동 시 모든 로케일에서 원시 대문자 상수가 그대로 노출됨. Mock 픽스처도 상이한 키를 사용해 결함을 가림. | `@ui-author` (#26): 4개 언어 `decKindLabels`에 Go 정확한 `Kind` 키 추가 및 `board.test.ts` / `e2e.pw.mjs` 픽스처 정합화. | **CLOSED (VERIFIED)** (`i18n.ts` 4로케일 + `board-wide-1440x900.png` / `board-wide-ko-1440x900.png` 육안 확인) |
| **D-03** | **P1** | Operator UX / CLI 정확성 | `decOperatorSigHint` (`ui/src/i18n.ts`)가 실제 `cmd/coord-broker/main.go`에 존재하지 않는 서브커맨드 `coord-broker decision approve <id> --sig` 실행을 안내함 (`unknown subcommand "decision"` 오류 유발). | `@ui-author` (#26): 4개 언어 모두 미서명 UI 승인 차단 안내 + 실제 존재하는 `coord-broker exec --verdict-file <path>` / `ResolveDecision` API 경로로 수정. | **CLOSED (VERIFIED)** (`i18n.ts` + EN/KO 스크린샷 배너 육안 확인) |
| **D-04** | **P1** | Drawer/Queue 상태 정합성 | `ui/src/main.ts:649`의 `isDefectOpen`이 Go `isOpenDefectForProjection` (`board_app.go:766`)과 불일치: `CONFIRMED`를 열림으로 오판정하고, 만료된 `ACCEPTED_RISK`를 항상 닫힘으로 처리해 결정 큐와 Drawer 간 `[Accept Risk]` 노출 상태가 어긋남. | `@ui-author` (#26): `isDefectOpen(defect, acceptances)`가 `CONFIRMED`를 닫힘 처리하고 `ACCEPTED_RISK`의 `expires_at` 만료 여부를 검증하도록 수정 + 단위 테스트 추가. | **CLOSED (VERIFIED)** (`main.ts:649-670,2681` + `bun test` 110 assertions PASS) |
| **D-05** | **P2** | Narrow 390px 레이아웃 | `390x844` 좁은 뷰포트에서 `.hero-card:not(.is-compact) .hero-toggle` (`Compact` 버튼)이 `.speech-bubble` 상단 테두리선에 걸쳐 시각적으로 어긋남. | `@ui-author` (#26): `.hero-card` 좁은 컨테이너 정렬을 `align-items: start`, `top: 15px; right: 14px`로 조정. | **CLOSED (VERIFIED)** (`board-narrow-390x844.png` 육안 확인) |
| **D-06** | **P2** | Conflict UX 명확성 | 충돌 카드의 `Mark Peer Done` 버튼이 `A ↔ B` 중 어느 세션 ID를 완료 처리하는지 라벨에 명시하지 않아 운영자 혼동 가능성 존재. | `@ui-author` (#26): 4개 언어 모두 대상 피어 `shortID` 포함(`Mark sess-bet Done` / `sess-bet 완료 처리` 등). | **CLOSED (VERIFIED)** (`board-wide-drawer-1440x900.png` 배경 충돌 카드 육안 확인 + `bun test` PASS) |

---

## 4. 잔여 리스크 및 최종 판정 (Residual Risk & Final Verdict)

### 미해결 결함 집계
- **P0 (치명적 결함)**: **0건**
- **P1 (중대 결함)**: **0건**
- **P2 (경미한 결함)**: **0건**

### 비차단 관찰 메모 (Non-blocking Residual Notes)
1. **최초 미검증 목표의 `Approve Obligation` 시나리오**: 잠긴 직후 아직 `last_snapshot_id`가 생성되지 않은 목표는 결정 큐 카드에 `snapshot_id`가 비어 있을 수 있으며, 이 상태에서 승인을 시도하면 Go 서버가 CAS 정책에 따라 `expected_snapshot_id is required` 오류를 반환하고 UI 토스트에 표출한다(fail-closed 정상 동작; 운영자는 Drawer에서 `[Re-verify]` 실행 후 승인 가능).
2. **Wide Drawer 상단 버튼 중복**: 데스크톱 폭(`>=720px`) Drawer 헤더에 `← Back`과 `Close`가 함께 표시된다. 기능·접근성 문제는 없으나 추후 와이드 모드에서 `← Back` 숨김을 고려할 수 있다.
3. **E2E 테스트 실행 환경**: `ui/tests/e2e.pw.mjs`는 실제 빌드된 `board.html`을 실제 Chromium iframe과 MCP App JSON-RPC `postMessage` 브리지로 검증하며, 백엔드 Go 핸들러 계약은 `internal/mcpserver/server_test.go` (`-race`) 및 본 감사의 1:1 계약 대조로 교차 검증되었다.

### 최종 판정
> **PASS (`P0=0, P1=0`)** — Coord Broker Control Room V2 UI 및 MCP Server App 계약은 `OBL-06`, `OBL-07`, `OBL-08`, `OBL-09` 모든 기준을 충족하며 릴리즈 승인 가능하다.
