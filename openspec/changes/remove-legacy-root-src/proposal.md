# Proposal: remove-legacy-root-src — 删除根 `src/` 遗留副本（fossil）

> 状态：**待接受**（仅侦查 + 提案，本提案不实施；接受后另起分支实施）
> 分支：待创建（建议 `chore/remove-legacy-root-src`）

## Why

根 `src/` 是历史遗留的二进制源码副本，与真实构建目标
`crates/swanflow/src/` 是**同一逻辑代码的两份拷贝**，且已陈旧漂移：

| 事实 | 证据 |
|------|------|
| 66 个 git 跟踪文件 | `git ls-files src/ \| wc -l` → 66 |
| 最后改动停在 `7470b1c`（KNIME 集成测试提交），此后 crates 侧持续演进 | `git log --oneline -1 -- src/` |
| 与 `crates/swanflow/src/` 逐文件 diff 出 98 处差异（陈旧快照，非等价副本） | 双树逐文件 `diff -rq`（2026-11-30 侦查） |
| Makefile / scripts/ / .github/workflows/ / 根与所有 crate 的 Cargo.toml **零引用** | `grep -rn` 全量检索无命中（Cargo 构建只认 `crates/swanflow` 的 `src`） |
| layering 门只检查 `crates/swanflow/src` + `crates/swanflow-core/src` 两树 | `scripts/ci/check-layering.sh`（其头部注释 :20 已称根 `src/` 为 "fossil"） |
| AGENTS.md 规则 4 明确冻结它："Never edit root `src/` or add to it" | `AGENTS.md` Non-Negotiable Architecture Rules #4 |

风险面：
1. **误导**——新 agent/人可能编辑 fossil 以为改了二进制（规则 4 靠纪律
   兜底，没有机制兜底）；
2. **审计盲区**——两处拷贝漂移 98 处，任何"根 src 与 crate 一致"的
   直觉都是错的；
3. **维护成本**——fmt/clippy/doc 之外的任何全树扫描（包括本次评审的
   no-unwrap 之外的卫生检查）都要多扫 66 个不构建成任何东西的文件。

## What

1. `git rm -r src/`（66 个文件，全部为 fossil 副本）。
2. AGENTS.md 规则 4 改写为"二进制唯一位于 `crates/swanflow/`"（删除
   "historical root src/ is a legacy copy" 半句与 "Never edit" 禁令，
   因为对象不复存在）。
3. CHANGELOG `[Unreleased]` 加 `### Removed` 条目。
4. 若 `openspec/changes/archive/` 中有依赖该路径的描述，不动（历史
   记录允许引用已删除路径）。

## Non-goals

- 不改任何 `crates/` 下代码；不动根 `main.rs` 之外的任何构建输入
  （没有构建输入引用根 `src/`）。
- 不做历史压缩 / git filter-repo——fossil 留在历史里可追溯，删除只
  针对 HEAD。
- 不合并两份拷贝——crate 侧是唯一事实源，fossil 内容整体作废
  （98 处差异全部以 crates 侧为准）。

## 验收

- `git ls-files src/` → 0；`cargo check` / `make gate-local` 全绿
  （证明零构建依赖）；全树 grep 无对根 `src/` 的悬空引用
  （文档性引用除外）。
