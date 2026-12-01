# Proposal: harden-local-gates — CI 停摆期的本地门等价性

> 状态：**已接受**（用户指示「按前面的建议继续完善」，2026-11-30）
> 分支：`chore/harden-local-gates`（worktree `/private/tmp/swanflow-fix-avl`）
> 背景：CI 因账号付费问题停摆，直推 main 成为常态；而本仓库的全部纪律
> （clippy/fmt/no-unwrap/layering/test）执行点只有 GitHub Actions。
> 点评结论：「纪律依赖 CI × CI 不可用 × 直推常态化」是当前最高风险组合。

## Why

本地跑门时实测到两处「本地 ≠ CI」的裂缝，都有证据：

| # | 裂缝 | 证据 |
|---|------|------|
| G1 | clippy 门判定**平台相关**：`cargo clippy --lib -- -D warnings` 在 macOS 上恒红（`daemon.rs:48,61` 两个 linux-only 帮助函数成死代码），Linux CI 恒绿——同一棵树两个门 | 2026-11-30 双树实测：pristine main 与 fix 分支在 macOS 上同样 2 错；函数仅被 `#[cfg(target_os = "linux")]` 分支引用（`daemon.rs:84-96`） |
| G2 | no-unwrap 门在 macOS **不可运行**：脚本用 `declare -A`（需 bash 4+），macOS 自带 bash 3.2 直接报错退出；且 `set -e` 下的失败一旦套进管道（`\| tail`）退出码被吞 | 2026-11-30 实测 `bash scripts/ci/check-no-unwrap.sh` → `declare: -A: invalid option` |

次要裂缝（同批处理，一行级）：

- G3 两个**网络依赖测试**（jsonplaceholder 拉取 / duckdb `icu` 扩展下载）在
  离线环境必红，把整个 test job 标红——训练大家无视 CI（`core/datasource/mod.rs:2218,2378`）。
- G4 `.gitignore:24` 有 `openspec/` 但 357 个 openspec 文件被跟踪——新变更
  文档必须 `git add -f`（B 变更实施时被坑一次）。
- G5 AGENTS.md Git Discipline「Never commit directly to main」与现实（CI 停、
  直推已发生）冲突，无例外条款。

## What

1. **G1** `daemon.rs`：`parse_cmdline`/`cmdline_is_daemon` 加
   `#[cfg(target_os = "linux")]`——两平台同判定，macOS clippy 门转绿。
2. **G2** `check-no-unwrap.sh`：关联数组 → 临时文件成员表（bash 3.2 可跑）；
   计数与命中行与 bash 5 逐行一致（124 == 基线）后才算通过。
3. **G3** 两个网络测试 `#[ignore = "requires network ..."]`；CI 新增独立
   `network-tests` job（只跑这两个，按模块+`--ignored` 精确过滤——不能用
   裸 `--ignored`，knime 有 3 个 fixture 依赖的 ignored 测试、swanflow 有 1 个
   当前 FAILED 的 ignored 测试，裸跑会红）。网络抖动不再污染主 test 状态。
4. **G4** 删 `.gitignore` 的 `openspec/` 行。
5. **G5** Makefile 新增 `gate-local`：逐条镜像 CI 两条 job 的命令与
   `RUSTFLAGS=-D warnings`、`--test-threads=1`（含 doc 测试）；
   AGENTS.md Commands 加 `make gate-local`，Git Discipline 加 CI-down
   例外条款（直推须本地 gate-local 全绿 + commit message 注明 `CI-down`）。
6. findings-log FL-13（G1）/ FL-14（G2）；CHANGELOG [Unreleased] Changed。

## Non-goals

- 不删根 `src/` 副本（另案 `remove-legacy-root-src`，待接受）。
- 不引入 nextest/测试分片/sccache（构建成本是更大工程，CI 恢复后再评估）。
- 不动 B6–B12（agent/MCP 契约测试欠账，另案）。
- 不改 CI 的 RUST_VERSION pin、cache 前缀等既有约定。

## Acceptance

- `make gate-local` 在本机（macOS, bash 3.2）端到端跑通且全绿
  （2026-11-30 实测 GATE_EXIT=0：workspace lib 695 passed / 0 failed /
  6 ignored —— swanflow 541/0/3（含 2 个新 ignore 的网络测试 + 1 个既有
  registry marker ignore）、knime 9/0/3（既有 shaper fixture ignore）；
  doc 测试 ok）。
- `cargo clippy --lib -- -D warnings` 在 macOS 上零错误。
- no-unwrap 脚本在 bash 3.2 与 bash 5 下计数一致（124）且命中行逐行相同。
- `git status` 干净；显式 add；commit 注明 CI-down。
