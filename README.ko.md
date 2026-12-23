<div align="center">
  <img src="plugin/assets/logo.png" width="112" height="112" alt="Coord Broker Logo" />
  <h1>Coord Broker</h1>
  <p><strong>AI 코딩 에이전트를 위한 병렬 세션 조율 브로커, 무오염 3-way 워크트리 충돌 감지기, 네이티브 Traceknot QA 목표 계약, 제로 토큰 이벤트 워처, 그리고 인터랙티브 MCP App 관제실.</strong></p>
  <p>
    <a href="README.md">English</a> ·
    <a href="README.ko.md">한국어</a> ·
    <a href="README.zh-CN.md">简体中文</a> ·
    <a href="README.ja.md">日本語</a>
  </p>
  <p>
    <a href="https://github.com/Jin-Doh/coord-broker/actions/workflows/ci.yml"><img src="https://github.com/Jin-Doh/coord-broker/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
    <a href="https://github.com/Jin-Doh/coord-broker/releases"><img src="https://img.shields.io/github/v/release/Jin-Doh/coord-broker" alt="Release" /></a>
    <a href="LICENSE"><img src="https://img.shields.io/github/license/Jin-Doh/coord-broker" alt="MIT License" /></a>
  </p>
</div>

---

## 왜 Coord Broker인가요?

동일 저장소에서 여러 Antigravity/CLI 코딩 세션을 Git 워크트리로 병렬 운영할 때 흔히 다음 3가지 문제가 반복됩니다.

1. **중복 분석 및 충돌 수정** — 서로 어떤 파일/모듈을 건드리는지 몰라 충돌이 뒤늦게 터집니다.
2. **구현 순서 역전** — 선행 설계 세션보다 후행 세션이 먼저 코드를 수정해 버립니다.
3. **무의미한 타이머 폴링 & 대기 유실** — CI/배포 대기를 예고하고 세션이 그대로 멈추거나, 긴 타이머로 토큰을 낭비합니다.

**Coord Broker**는 외부 데몬 없이 단일 Go 바이너리(`SQLite WAL`)와 **Antigravity 플러그인**으로 이 문제를 한 번에 해결합니다.

## 핵심 기능

- **공유 SQLite WAL 세션 레지스트리** — 활성 세션, 브랜치, 워크트리, 점유 경로(`claimed_paths`), 배타 자원 락, 위임 이슈를 단일 원장으로 추적합니다.
- **무오염 3-way 워크트리 충돌 감지** — 임시 `GIT_INDEX_FILE` + `GIT_OBJECT_DIRECTORY` + `GIT_ALTERNATE_OBJECT_DIRECTORIES`로 `git merge-tree --write-tree`를 실행해 실제 `.git/objects` 오염 **0건**으로 `merge_conflict`(실제 충돌)와 `clean_merge`(자동 병합 가능)를 정밀 구분합니다.
- **최대 3라운드 수평 조율 프로토콜** — 사전순 데드락 방지 락, 4라운드 자동 에스컬레이션, 합의 시 소유권 원자적 갱신.
- **제로 토큰 블로킹 워처** — GitLab 파이프라인/잡/MR, HTTP 헬스체크, 형제 세션, 자원 락 해제를 LLM 턴 낭비 없이 대기합니다.
- **Antigravity 라이프사이클 훅** — `SessionStart`, `PreInvocation`(충돌·멈춘 세션(`stalled`)·Overseer 메모 주입), `PreToolUse`(Option A 파일 편집/`git commit`/`git push` 충돌 가드, 선택형 `COORD_PROTECTED_PATHS`, Traceknot 전달 게이트, 60초 초과 무조건 타이머 차단, 전역 Kill Switch, opt-in AST Hypervisor), `PostToolUse`(`touched_paths` 자동 추적), 다국어 `Stop` 가드. 같은 `.gemini/antigravity/worktrees/` 워크트리의 부모·서브에이전트 상호 차단은 자동 제외합니다.
- **네이티브 Go Traceknot 목표 계약 (`v0.3.0`)** — 세션별 테스트 근거(Test Basis)와 검증 의무(Obligation)를 잠그고(`coord_goal_lock`), 독립 명령/승인 검증(`coord_goal_verify`), 워크트리 스냅샷·계약 해시 바인딩, 결함 및 기한부 리스크 수용, `git push`/PR·MR 생성 시 fail-closed 전달 게이트를 강제합니다.
- **통합 Decision Queue, 세션 상세 드로어 & 충돌 직접 개입 (`v0.3.0`)** — `L3_MUTATION_APPROVAL`, Traceknot 의무 승인·결함 리스크 수용, 에스컬레이션 스레드(`AWAITING_APPROVAL`)를 단일 큐에서 처리하고, 세션 클릭 시 열리는 상세 드로어에서 목표 달성 현황·재검증·잠금 해제를 관리합니다. TTL 기반 충돌 쌍 경로 예외(Waiver, 실제 `merge_conflict` 경고 포함)와 스레드 Force Agree/Expire도 지원합니다.
- **가드 기반 `agentapi` 자동 깨우기 & Full-Kernel OS 패키지 (`v0.3.0`)** — 무한 루프 방지 가드가 포함된 opt-in `agentapi` 자동 웨이크업 사이드카(`plugin/sidecars/wakeup`)와 데몬 IPC/이벤트 버스/티켓, 불변식 방화벽, MVCC AST 병합·생성기 가드, 스케줄러 서킷브레이커/둠루프 감지기, 직렬 머지 트레인/코얼레서, 메시 힐러, SSIT CAS 패키지를 제공합니다.
- **opt-in AST Hypervisor & OS 샌드박스 (`v0.2.0`)** — `mvdan.cc/sh/v3` 셸 AST 분석(`COORD_HYPERVISOR_ENFORCE=1`): 읽기 전용 SSH 점검(`systemctl status`, `journalctl`, `docker ps/logs`, `git -C ... status`)은 허용하고 변경/불투명 Tier 3 명령은 Control Room 단일 사용 승인 카드 또는 Ed25519 서명 `coord-broker exec`로 게이팅합니다. macOS Seatbelt fail-closed 포트 allowlist 및 Linux `bubblewrap` 격리 지원.
- **CoW 스냅샷 & 워크트리 포크 (`v0.2.0`)** — APFS/reflink `clonefile` 체크포인트, WAL-safe SQLite `VACUUM INTO` 백업, 스파스 파일 폭탄 방어, 롤백 및 격리 포크(`coord-broker snapshot`).
- **다국어 인터랙티브 MCP App 관제실** — **전역 Kill Switch 바**, **통합 Decision Queue**, **세션 상세 드로어**, `stalled`/`AWAITING_APPROVAL` 배지, **한국어 · English · 简体中文 · 日本語** 실시간 전환, Overseer 1줄 지시 메모, 로컬 에디터(**RSCode / VS Code / Cursor / Windsurf / Zed**) 직접 열기 지원.

## Antigravity 간편 설치

```bash
curl -fsSL https://raw.githubusercontent.com/Jin-Doh/coord-broker/main/scripts/install.sh | bash
```

OS/아키텍처(`darwin`/`linux`, `arm64`/`amd64`)에 맞는 릴리즈 아카이브를 다운로드해 SHA-256을 검증한 뒤 `~/.gemini/config/plugins/coord-broker/`에 플러그인(아이콘·MCP·훅·스킬 포함)을 설치하고 `~/.local/bin/coord-broker` 심볼릭 링크를 생성합니다.

### 로컬 소스에서 설치 / 제거

```bash
git clone https://github.com/Jin-Doh/coord-broker.git
cd coord-broker
./scripts/install.sh --from-local .

# 제거 (--purge-data 추가 시 SQLite 상태 DB까지 삭제)
./scripts/uninstall.sh
```

설치 후 **Antigravity → Plugins**에서 **Coord Broker**와 아이콘을 확인하고, 우측 사이드 패인 **`+`** 메뉴 또는 좌측 사이드바에서 관제실을 바로 열 수 있습니다.

## 주요 CLI & 환경 변수

```bash
coord-broker watch gitlab-pipeline --project <ORG/REPO> --pipeline <ID>
coord-broker watch gitlab-job --project <ORG/REPO> --job <ID>
coord-broker watch gitlab-mr --project <ORG/REPO> --iid <IID> --until merged|pipeline-done
coord-broker watch http --url https://example.com/healthz --expect 200
coord-broker guard pre-commit [--cwd PATH] [--session ID] [--json]
coord-broker prune [--stale-minutes 20]
coord-broker status [--repo PATH] [--include-done]
```

- `COORD_BROKER_DB`: SQLite DB 경로 재정의 (기본: `~/.local/state/coord-broker/broker.db`)
- `COORD_EDITOR`: 관제실에서 열 에디터 지정 (`rscode`, `vscode`, `cursor`, `windsurf`, `zed`)
- `COORD_PROTECTED_PATHS`: 훅에서 보호할 저장소 상대 경로 접두사 목록 (쉼표 구분, 선택 사항)
- `GITLAB_TOKEN` / `GITLAB_API_URL` / `GITLAB_PROJECT`: GitLab CI 워처용 설정 (메모리에만 유지)

## 라이선스

[MIT License](LICENSE)
