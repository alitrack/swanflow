# Proposal: mcp-approval-gate — 把 MCP 执行面收进人类审批门

> 状态：**已实施**（分支 `feat/duckpad-transplant-20261201`，2026-12-01）
> 来源：Duckpad（hugues31/duckpad，MIT）的审批三件套语义移植
> 关联：`sql-template-nodes`（同批移植）、`witness-lineage`（同批设计稿）

## Why

移植前 `swanflow mcp serve` 的执行面对任何 MCP 客户端全开：

| # | 缺口 | 证据 |
|---|------|------|
| A1 | `run_workflow` 直接执行调用方送来的 yaml，无人类确认 | `mcp/server.rs` `call_tool("run_workflow")` 原为直执行 |
| A2 | `register_workflow` 允许把任意 yaml 注册成常驻 MCP 工具，注册即具备执行能力 | 同文件；注册表持久化在 `~/.swanflow/registered_workflows.json` |
| A3 | `execute_sql` 的"只读守卫"是 9 个关键词的空白边界匹配 | `COPY (...) TO '<file>'`、`/*c*/CREATE ...` 均可穿过（实测落盘成功） |

A1/A2 的后果：客户端（可能是被提示注入的 agent）可以自行执行任意数据管道。
A3 的后果：即便审批门挡住 workflow，写文件/建表仍有旁路。

## What

1. **审批三件套**：`request_run`（钉住 yaml + params，返回 request_id）/ `read_approval` /
   `launch_approved_run`。`ApprovalStore` 文件后端 + `swanflow mcp approve <id> [--deny]` CLI。
2. **门默认关闭直执行**：`ApprovalMode::Required` 为默认；`SWANFLOW_MCP_APPROVAL=off`
   是脚本化直跑的显式逃生门。`run_workflow` 与 `launch_approved_run` 在错误模式互相拒绝。
3. **钉住语义**：pin 的是**模板展开后的规范文本**（解析 → `expand_templates` → 稳定 JSON），
   不是原始字节。因此 (a) 模板 `.sql` 在批准与执行之间被改不会改变执行内容；(b) 同语义
   不同空白不会误判为 drift。
4. **一次执行 / 幂等回放**：`Approved → Executing → Completed{run_result}`；重复 launch 返回
   同一条 `run_result`（`replayed: true`）。崩溃遗留 `Executing` 仅在**记录的 PID 已死**时折回
   `Approved`——活着的 owner 保持 `Executing`，避免第二个进程双执行。
5. **注册工具同门**：Required 模式下 `call_tool` 对非保留工具名（存量注册的热加载 workflow）
   直接拒绝并指路 `request_run`。注册表是普通 JSON 文件，不能当成可信执行入口。
6. **受理可见**：`swanflow mcp approve <id>` 在决策前打印 sha256、params、outputs 与**完整
   钉住 yaml**；`--list` 列出待决项。盲批不再可能。
7. **execute_sql 改结构性白名单**：`sqlparser` 解析后只放行单条 `Statement::Query`；
   `COPY`/`ATTACH`/`INSTALL`/`LOAD`/`PRAGMA`/DDL 一律拒绝，错误信息带语句类型。
8. **持久化原子性**：store 写入改 `write tmp + rename`，撕裂写不再把全部待决审批送进
   corrupt-aside 路径。

## 威胁模型（明确写下，避免过度宣称）

- 门保护的是**协议远端**：通过 MCP 连接的客户端不能自行执行。它不、也不能阻止**本机
  actor**——能跑 shell 的人在主机上本来就能 `swanflow run`、能改 store 文件、也能执行
  `swanflow mcp approve`。文件审批的固有边界。
- "恰好一次"的准确说法：**进程内一次、跨崩溃至少一次**。执行成功与 `finish_launch`
  落盘之间崩溃会留下可重跑的 `Approved`（对带副作用的管道是 at-least-once）。
- `Approved` 状态没有 TTL：批准后长期 armed。这是刻意取舍（人已决策），记录在案。

## 非目标

- 不做多用户鉴权/签名审批链（文件后端的边界）。
- 不改 `daemon` 的 Submit/Trigger 本地操作员通道——不在 MCP 门的作用域内。
- 不做审批 web UI（CLI + MCP 载荷足够）。

## 验收

- `cargo test -p swanflow --lib -- --test-threads=1`：approval 9 单测（含幂等/过期/漂移/
  崩溃恢复/活 PID 保持 Executing）+ server trio 生命周期（可执行 workflow 的 happy path）。
- `tests/sql_template_guard_e2e.rs`：守卫在真实引擎链路上干净透传、脏数据阻断。
- 黑盒：`SWANFLOW_MCP_APPROVAL=required` 下 `run_workflow` 与存量注册工具均被拒；
  `request_run → swanflow mcp approve → launch → replay` 全闭环。
