<div align="center">
  <img src="plugin/assets/logo.png" width="112" height="112" alt="Coord Broker Logo" />
  <h1>Coord Broker</h1>
  <p><strong>面向 AI 编程代理的多会话协调代理、零污染 3-way 工作树冲突检测器、原生 Traceknot QA 目标契约、零 Token 事件监听器，以及交互式多语言 MCP App 控制室。</strong></p>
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

## 为什么选择 Coord Broker？

当多个 Antigravity/CLI 编程会话通过 Git worktree 并行操作同一仓库时，通常会遇到三大痛点：

1. **重复分析与文件冲突** — 会话彼此看不到声明范围，冲突直到合并才暴露。
2. **实现顺序反转** — 后续会话在先行设计会话完成前就开始改动代码。
3. **盲目轮询与等待丢失** — 承诺等待 CI/部署却提前结束回合，或使用长定时器浪费 Token。

**Coord Broker** 使用单个本地 Go 二进制（`SQLite WAL`，无需外部守护进程）并以 **Antigravity 插件**形式打包，一站式解决上述问题。

## 核心特性

- **共享 SQLite WAL 会话注册表** — 统一追踪活跃会话、分支、工作树、声明路径、互斥资源锁与委派任务。
- **零污染 3-way 工作树冲突检测** — 使用临时 `GIT_INDEX_FILE` + `GIT_OBJECT_DIRECTORY` + `GIT_ALTERNATE_OBJECT_DIRECTORIES` 运行 `git merge-tree --write-tree`，在不向真实 `.git/objects` 写入任何对象的前提下精确区分 `merge_conflict`（真实冲突）与 `clean_merge`（可自动合并）。
- **最多 3 轮水平协调协议** — 字典序防死锁、第 4 轮自动升级人工决策、共识原子提交。
- **零 Token 阻塞式监听器** — 监听 GitLab 流水线/任务/MR、HTTP 健康检查、兄弟会话与资源锁释放。
- **Antigravity 生命周期钩子** — `SessionStart`、`PreInvocation`（冲突・卡住会话提醒 + Overseer 指令注入）、`PreToolUse`（Option A 编辑/`git commit`/`push` 冲突守卫、可选 `COORD_PROTECTED_PATHS`、Traceknot 交付闸门、拦截 >60s 盲目轮询、Kill Switch、可选 AST Hypervisor）、`PostToolUse`（自动记录 `touched_paths`）与多语言 `Stop` 守卫。
- **原生 Go Traceknot 目标契约（`v0.3.0`）** — 锁定会话级测试依据与验证义务（`coord_goal_lock`），执行独立命令/人工审批验证（`coord_goal_verify`），绑定工作树快照与契约哈希，管理缺陷与限时风险接受，并在 `git push` 及 PR/MR 创建时强制 fail-closed 交付闸门。
- **统一 Decision Queue、会话详情抽屉与冲突直接干预（`v0.3.0`）** — 在同一队列中审批 `L3_MUTATION_APPROVAL`、Traceknot 义务/缺陷风险卡片及升级协调线程（`AWAITING_APPROVAL` 状态）；点击会话打开详情抽屉查看目标达成度、重新验证或解锁目标；支持带 TTL 的冲突对路径豁免（含真实 `merge_conflict` 警告）与线程 Force Agree / Expire。
- **受控 `agentapi` 自动唤醒与 Full-Kernel OS 组件（`v0.3.0`）** — 提供防循环守卫的可选 `agentapi` 自动唤醒边车（`plugin/sidecars/wakeup`），以及守护进程 IPC/事件总线/票据、不变量防火墙、MVCC AST 合并与生成物守卫、调度器熔断/死循环检测、串行合并列车/合并器、Mesh 自愈与 SSIT CAS 包。
- **可选 AST Hypervisor 与 OS 沙箱（`v0.2.0`）** — 启用 `COORD_HYPERVISOR_ENFORCE=1` 后，只读 SSH 巡检正常放行，高危/不透明 Tier 3 命令需经控制室一次性审批卡或 Ed25519 签名 `coord-broker exec` 执行；支持 macOS Seatbelt fail-closed 端口白名单与 Linux `bubblewrap`。
- **CoW 快照与工作树分叉（`v0.2.0`）** — APFS/reflink 检查点、WAL-safe SQLite 备份、稀疏文件炸弹防护、回滚与隔离分叉（`coord-broker snapshot`）。
- **多语言交互式 MCP App 控制室** — 集成**全局 Kill Switch 栏**、**统一 Decision Queue**、**会话详情抽屉**、`stalled`/`AWAITING_APPROVAL` 徽章，内置 **English / 한국어 / 简体中文 / 日本語** 实时切换、Overseer 一行指令，并支持直接用本地编辑器打开（**RSCode / VS Code / Cursor / Windsurf / Zed**）。

## 一键安装（Antigravity 插件）

```bash
curl -fsSL https://raw.githubusercontent.com/Jin-Doh/coord-broker/main/scripts/install.sh | bash
```

脚本会自动匹配 OS/架构（`darwin`/`linux`, `arm64`/`amd64`），校验 SHA-256 后将插件（含 `assets/logo.png`、MCP 配置、钩子与技能）安装至 `~/.gemini/config/plugins/coord-broker/`，并创建 `~/.local/bin/coord-broker` 软链接。

### 本地源码安装 / 卸载

```bash
git clone https://github.com/Jin-Doh/coord-broker.git
cd coord-broker
./scripts/install.sh --from-local .

# 卸载（添加 --purge-data 可同时清理 SQLite 状态库）
./scripts/uninstall.sh
```

## 常用 CLI 与环境变量

```bash
coord-broker watch gitlab-pipeline --project <ORG/REPO> --pipeline <ID>
coord-broker watch gitlab-job --project <ORG/REPO> --job <ID>
coord-broker watch gitlab-mr --project <ORG/REPO> --iid <IID> --until merged|pipeline-done
coord-broker watch http --url https://example.com/healthz --expect 200
coord-broker guard pre-commit [--cwd PATH] [--session ID] [--json]
coord-broker prune [--stale-minutes 20]
coord-broker status [--repo PATH] [--include-done]
```

- `COORD_BROKER_DB`：自定义 SQLite 数据库路径（默认 `~/.local/state/coord-broker/broker.db`）
- `COORD_EDITOR`：指定本地编辑器（`rscode` / `vscode` / `cursor` / `windsurf` / `zed`）
- `COORD_PROTECTED_PATHS`：可选的逗号分隔受保护仓库相对路径前缀列表
- `GITLAB_TOKEN` / `GITLAB_API_URL` / `GITLAB_PROJECT`：GitLab CI 监听器配置（仅驻留内存）

## 许可证

[MIT License](LICENSE)
