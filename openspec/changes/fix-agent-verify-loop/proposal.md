# Proposal: fix-agent-verify-loop — Agent 验证闭环的五处正确性修复

> 状态：**实施中**（用户已授权按建议顺序直接推进，2026-11-30）
> 分支：`fix/agent-verify-loop`（worktree `/private/tmp/swanflow-fix-avl`）

## Why

真实模型（qwen3.8-27b @ `http://10.10.10.115:8019/v1`）跑 3 个代表性任务，
**真实成功 1/3、假成功 1/3、诚实失败 1/3**。五处缺陷全部有复现证据：

| # | 缺陷 | 证据（file:line，行为） |
|---|------|------------------------|
| B1 | `core.transform.aggregate` 只读 `aggs`（原始 SQL 字符串数组），LLM 自然产出的结构化 `aggregations:[{column,function,alias}]` 被**静默丢弃**，聚合列消失但 exit 0 | `crates/swanflow/src/nodes/transform.rs:173-209`（`propose_plan` 只取 `group_by`+`aggs`）；`validate()` 同文件 :156-165 不拒绝未知键。复现：结构化 config 的输出 CSV 只剩分组列，无报错 |
| B2 | 结构错误（悬空边、YAML/JSON 解析失败）从 `apply_tool_calls` 直接 `?` 冒泡，**绕过重试循环**，0 次重试后硬崩 | `crates/swanflow/src/agent/mod.rs:142`。复现：mock LLM 返回悬空边 → 2 次 LLM 调用后 `Error: edge target '…' not found`，EXIT=1，无重试 |
| B3 | 重试耗尽仍返回 `Ok(workflow)`，CLI 照常 "Saved to …" + "Next: approve"，**exit 0 假成功** | `crates/swanflow/src/agent/mod.rs:190-201`（Err 分支 `break` → `Ok(workflow)`）；"Max retries" 提示 :184 只在 Ok(diagnostics) 分支打印 |
| B4 | `probe_local_llm_endpoint` 对**带 path 的 URL** 提取端口失败（`rsplit_once(':')` 得到 `"15999/v1"`），请求的本地端口永不进候选，静默改道漂移端口 | `crates/swanflow/src/main.rs:2722-2726`。复现：`--endpoint http://127.0.0.1:15999/v1`（端口存活）→ 日志 "…down; using live local proxy …15721" → 503 |
| B5 | MCP `execute_sql` 只返回行数，**丢弃全部行数据**，模型无法据此推进任务 | `crates/swanflow/src/mcp/server.rs:748-751`（`batches` 收集后未使用） |

B1/B3 属于"静默失败 = 最贵的一类 bug"（status.md §3.3 已否决无条件容错，
FL-3/FL-6 同一病灶），必须修；B2 让自修复循环在最需要它的场景（模型产出
结构性坏图）整体失效；B4 让"零配置可用"的核心卖点在带 `/v1` path 的
endpoint（用户明确提供的形式）下失效；B5 让 MCP 的 SQL 工具对模型
等于只读计数器。

## What

1. **B1** `transform.rs` `AggregateNode`：`validate()` 增加结构化 `aggregations`
   （`[{column, function, alias?}]`）支持与未知顶层键拒绝（allow-list：
   `group_by`/`aggs`/`aggregations`/`impl_version`/`config_version`）；
   `propose_plan()` 把两种形态统一翻译成 SQL（列名走 `quote_ident`，
   函数名白名单，alias 标识符校验）；`config_schema` 补 `aggregations`。
2. **B2** `agent/mod.rs` `run_analysis`：`apply_tool_calls` 与 `parse_response`
   的错误捕获进 `last_errors` 并继续循环（受 `max_attempts` 约束），不再冒泡。
3. **B3** `agent/mod.rs`：新增 `AnalysisOutcome { workflow, verified, attempts_used, last_errors }`
   与 `run_analysis_with_status()`；`run_analysis()` 保留为兼容包装。
   `Workflow` 增加 `agent_verified: Option<bool>`（serde default+skip，旧文件不受影响）。
   CLI `analyze`：未验证 → 醒目 ⚠️ + 打印剩余错误 + `agent_verified:false` 落盘 + **exit 2**。
   CLI `approve`：对 `agent_verified==Some(false)` 的文件打印警告。
4. **B4** `main.rs` `probe_local_llm_endpoint`：先剥掉 URL path 再提取端口；
   请求端口存活时直接使用（原有行为，补上带 path 的情况）。
5. **B5** `mcp/server.rs` `execute_sql`：返回 JSON 行（列名→值），
   按 `engine.max_rows_per_node` 截断并带 `truncated` 标记（与
   `read_node_outputs` 的 `rows`/`truncated` 形态一致）。

## Out of Scope（本次不做）

- ⛔ 不在 `run_preflight`（`core/compiler.rs:374`）做全局未知键拒绝：
  81 个节点的 `config_schema` 不是权威 allow-list，且 `impl_version`/
  `config_version` 在 validate 前就被注入（compiler.rs:449-451），
  全局收紧会误伤其他节点。未知键拒绝放在 AggregateNode 本地，
  待更多节点需要时再提炼通用机制。
- ⛔ B6–B12（诊断丢节点 id、repair prompt 缺当前工作流、LLM client 无
  timeout/重试、ModelRouter 零引用、`guard_sql` 黑名单、`create_lua_lib`
  死代码、杂项）——评审已记录，另开 change。
- ⛔ 不动 HOTL 门、Err 路径 "Valid fields are …" 错误格式、
  确定性 prompt 前缀（评审确认保留的设计）。
- ⛔ 不升级 DataFusion/依赖，不改节点注册表。

## 验收标准

| # | 标准 | 验证方式 |
|---|------|---------|
| A1 | 旧代码上每个新测试至少一个失败（TDD 证据） | 先跑红再跑绿 |
| A2 | 结构化 `aggregations` config 输出 schema 含聚合列 | `transform.rs` 单测（collect_plan 后断言列） |
| A3 | 未知顶层键（如 `where`）被 `validate` 拒绝且报错列出合法键 | 单测断言 Err |
| A4 | `aggs` SQL 字符串形态行为不变（回归） | 既有/新增单测 |
| A5 | `apply_tool_calls` 结构错误触发重试而非冒泡；重试耗尽不再假成功 | `agent/mod.rs` 单测（fake LlmProvider） |
| A6 | 重试耗尽 → `run_analysis_with_status().verified==false` 且 `last_errors` 非空 | 单测 |
| A7 | 带 path 的本地 URL 请求端口存活时原样返回 | `main.rs` 单测（临时 listener） |
| A8 | `execute_sql` 返回包含行数据的 JSON | `mcp/server.rs` 单测 |
| A9 | CLI analyze 未验证路径 exit 2（代码路径审查；端到端需真实 LLM，标注为待验证假设） | 代码走查 + 单测覆盖状态传递 |
| A10 | `cargo fmt --check` / `clippy -D warnings` / layering / no-unwrap 全绿；`cargo test -p swanflow --lib` 全绿 | CI 门命令 |
