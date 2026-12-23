<div align="center">
  <img src="plugin/assets/logo.png" width="112" height="112" alt="Coord Broker Logo" />
  <h1>Coord Broker</h1>
  <p><strong>AI コーディングエージェント向けの並列セッション調整ブローカー、ゼロ汚染 3-way ワークツリー競合検出、ネイティブ Traceknot QA ゴール契約、ゼロトークン・イベントウォッチャー、多言語対応 MCP App 管制室。</strong></p>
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

## Coord Broker の特徴

同一リポジトリで複数の Antigravity/CLI エージェントを Git ワークツリーで並列稼働させる際によく起こる課題（**重複分析・ファイル競合 / 実装順序の逆転 / 盲目的なタイマー待機**）を、外部デーモン不要の単一 Go バイナリ（`SQLite WAL`）と **Antigravity プラグイン** で解決します。

- **共有 SQLite WAL セッション台帳** — 稼働セッション・ブランチ・ワークツリー・担当パス・排他ロック・委譲イシューを一元管理。
- **ゼロ汚染 3-way ワークツリー競合検出** — 一時 `GIT_INDEX_FILE` + `GIT_OBJECT_DIRECTORY` + `GIT_ALTERNATE_OBJECT_DIRECTORIES` で `git merge-tree --write-tree` を実行。`.git/objects` を一切汚さずに `merge_conflict`（実マージ競合）と `clean_merge`（自動マージ可）を高精度に分類。
- **最大 3 ラウンドの水平調整プロトコル** — 辞書順デッドロック防止、4 ラウンド目の自動エスカレーション、合意時の所有権アトミック更新。
- **ゼロトークン待機ウォッチャー** — GitLab パイプライン / ジョブ / MR、HTTP ヘルスチェック、兄弟セッション、ロック解放をトークン消費なしで待機。
- **Antigravity ライフサイクルフック** — `SessionStart` / `PreInvocation`（競合・停止セッション通知・Overseer 1行指示注入）/ `PreToolUse`（Option A 編集・`git commit`/`push` 競合ガード、任意 `COORD_PROTECTED_PATHS`、Traceknot 配信ゲート、60秒超の盲目タイマー拒否、Kill Switch、オプトイン AST Hypervisor）/ `PostToolUse`（`touched_paths` 自動追跡）/ 多言語 `Stop` ガード。
- **ネイティブ Go Traceknot ゴール契約（`v0.3.0`）** — セッション単位のテスト根拠と検証義務を固定し（`coord_goal_lock`）、独立検証（`coord_goal_verify`）、スナップショット・契約ハッシュ紐付け、欠陥・期限付きリスク受容、`git push`・PR/MR 作成時の fail-closed 配信ゲートを強制。
- **統合 Decision Queue・セッション詳細ドロワー・競合介入（`v0.3.0`）** — `L3_MUTATION_APPROVAL`・Traceknot 義務承認/欠陥リスク受容・エスカレーション済みスレッド（`AWAITING_APPROVAL`）を単一キューで処理。セッション詳細ドロワーで達成状況・再検証・ロック解除を操作でき、TTL 付き競合ペアパス例外（`merge_conflict` 警告付き）やスレッドの Force Agree / Expire にも対応。
- **ガード付き `agentapi` 自動ウェイク & Full-Kernel OS パッケージ（`v0.3.0`）** — ループ防止ガードを備えたオプトイン `agentapi` 自動ウェイクサイドカー（`plugin/sidecars/wakeup`）と、デーモン IPC/イベントバス/チケット、不変条件ファイアウォール、MVCC AST マージ・生成物ガード、スケジューラ回路遮断・ドゥームループ検知、直列マージトレイン/コアレッサ、メッシュヒーラー、SSIT CAS パッケージを収録。
- **オプトイン AST Hypervisor・OS サンドボックス（`v0.2.0`）** — `COORD_HYPERVISOR_ENFORCE=1` 時、読み取り専用 SSH 点検は許可しつつ変更・不透明 Tier 3 コマンドを Control Room の単発承認カードまたは Ed25519 署名 `coord-broker exec` で制御。macOS Seatbelt fail-closed 許可リスト・Linux `bubblewrap` 隔離対応。
- **CoW スナップショット・フォーク（`v0.2.0`）** — APFS/reflink チェックポイント、WAL-safe SQLite バックアップ、スパース爆弾防御、ロールバック、隔離フォーク（`coord-broker snapshot`）。
- **多言語 MCP App 管制室** — **グローバル Kill Switch バー**、**統合 Decision Queue**、**セッション詳細ドロワー**、`stalled`/`AWAITING_APPROVAL` バッジ、**English / 한국어 / 简体中文 / 日本語** の即時切替、Overseer 1行メモ、ローカルエディタ（**RSCode / VS Code / Cursor / Windsurf / Zed**）直接起動。

## ワンコマンド導入（Antigravity プラグイン）

```bash
curl -fsSL https://raw.githubusercontent.com/Jin-Doh/coord-broker/main/scripts/install.sh | bash
```

OS / アーキテクチャ（`darwin`/`linux`, `arm64`/`amd64`）に対応するリリースアーカイブを取得して SHA-256 検証後、`~/.gemini/config/plugins/coord-broker/` にプラグイン（アイコン・MCP・フック・スキル含む）をインストールし、`~/.local/bin/coord-broker` のシンボリックリンクを作成します。

### ソースからの導入 / アンインストール

```bash
git clone https://github.com/Jin-Doh/coord-broker.git
cd coord-broker
./scripts/install.sh --from-local .

# アンインストール（--purge-data で SQLite データも削除）
./scripts/uninstall.sh
```

## 主な CLI・環境変数

```bash
coord-broker watch gitlab-pipeline --project <ORG/REPO> --pipeline <ID>
coord-broker watch gitlab-job --project <ORG/REPO> --job <ID>
coord-broker watch gitlab-mr --project <ORG/REPO> --iid <IID> --until merged|pipeline-done
coord-broker watch http --url https://example.com/healthz --expect 200
coord-broker guard pre-commit [--cwd PATH] [--session ID] [--json]
coord-broker prune [--stale-minutes 20]
coord-broker status [--repo PATH] [--include-done]
```

- `COORD_BROKER_DB`: SQLite DB パス（既定: `~/.local/state/coord-broker/broker.db`）
- `COORD_EDITOR`: 起動するローカルエディタ（`rscode` / `vscode` / `cursor` / `windsurf` / `zed`）
- `COORD_PROTECTED_PATHS`: フックで保護するリポジトリ相対パス接頭辞（カンマ区切り・任意）
- `GITLAB_TOKEN` / `GITLAB_API_URL` / `GITLAB_PROJECT`: GitLab CI ウォッチャー設定（メモリ内のみ保持）

## ライセンス

[MIT License](LICENSE)
