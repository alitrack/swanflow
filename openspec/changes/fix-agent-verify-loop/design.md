# Design: fix-agent-verify-loop

## B1 — AggregateNode 双形态聚合 + 未知键拒绝

- **结构化形态**：`aggregations: [{column, function, alias?}]`。
  - `column`：经 `quote_ident`（`core/engine/duckdb_backend.rs:131`）引用，与
    P2-1a 同口径，杜绝列名注入。
  - `function`：白名单 `count|sum|avg|min|max|median|stddev|first|last|arg_min|arg_max`
    （小写匹配，拒绝其它——函数名是 LLM 可控输入，白名单是唯一可靠防线）。
  - `alias`：可选；缺省 `function(column)`。提供时必须匹配
    `^[A-Za-z_][A-Za-z0-9_]*$` 再 `quote_ident`。
  - `count` 特殊处理：`alias` 缺省为 `column_count`（避免 `count(salary)` 这种
    非标识符列名），`column` 为 `*` 时生成 `count(*)`。
- **SQL 字符串形态 `aggs`**：保留原行为（用户手写 SQL，信任边界相同——
  该字段本来就是任意 SQL 片段，节点能力是 ReadOnly，注入面与今天一致）。
  两种形态**同时出现** → validate 报错（二选一，避免语义歧义）。
- **未知键拒绝**：`validate()` 顶部对顶层键做 allow-list 检查
  （`group_by|aggs|aggregations|impl_version|config_version`），报错列出合法键。
  放在节点本地而非 `run_preflight` 的理由见 proposal Out of Scope。
- **config_schema**：补 `aggregations`（array of object: column/function/alias），
  让 `--explain`、registry 列表、prompt 里的 `config_schema` 展示正确形态——
  模型选错形态的根因是 schema 只宣传了 `aggs`。
- 全局聚合（无 `group_by`，仅聚合列）继续支持：现有代码允许
  `group_by` 空 + `aggs` 非空；结构化形态同等支持。

## B2 — 结构错误进重试循环

- `run_analysis` 循环内，把两处 `?` 改为捕获：
  ```rust
  match self.parse_response(&completion) {
      Ok(response) => response,
      Err(e) => { last_errors.push(format!("LLM response parse error: {e:#}")); 
                  if max_attempts == 0 { /* 见 B3 */ } 
                  continue; }
  }
  ```
  注意 `continue` 前必须 `max_attempts -= 1`（当前减在 apply 之后），
  否则解析失败不消耗预算、可无限循环。把 `max_attempts -= 1` 提到
  `provider.complete` 成功之后、任何 continue/break 之前。
- `apply_tool_calls` 同样捕获 `Err(e)` 进 `last_errors` 继续循环。
  部分应用的状态（前 N-1 个 tool call 已生效）不需要回滚：
  重试时 LLM 拿到错误上下文，典型恢复路径是重新 `generate_workflow_yaml`
  （整体替换 graph，`agent/mod.rs:676-679`），或 `patch/connect` 修复。
- 错误信息保留原文（含 `edge target '…' not found` 这类可直接行动的文本），
  前缀 `[tool:generate_workflow_yaml]` 让模型知道哪个工具失败。

## B3 — 验证状态外显

- `pub struct AnalysisOutcome { pub workflow: Workflow, pub verified: bool,
  pub attempts_used: u32, pub last_errors: Vec<String> }`。
- 循环内 `verified` 只在 "infer Ok 且 diagnostics 为空" 的 break 置 true。
  Err 分支与 Ok(有 diagnostics) 分支的 `max_attempts==0` break 都保持 false，
  且 Err 分支补上目前缺失的 eprintln。
- `run_analysis()` 保留签名（返回 `Result<Workflow>`），内部委托
  `run_analysis_with_status` 后取 `.workflow`——库 API 向后兼容，
  其它调用方行为不变（当前仅 main.rs 一处调用）。
- **持久化**：`Workflow`（`crates/swanflow/src/core/graph.rs:92`）加
  `#[serde(default, skip_serializing_if = "Option::is_none")] pub agent_verified: Option<bool>`。
  旧 YAML 无该字段 → 反序列化 `None`（serde default），新 YAML 仅 analyze 写入
  `Some(..)`，其它路径不写 → 序列化输出与今天逐字节一致（skip）。
- **CLI analyze**（main.rs:867 起）：`run_analysis_with_status`；
  `!verified` 时打印 `⚠️  UNVERIFIED` + last_errors，落盘 `agent_verified:false`，
  保存后 `std::process::exit(2)`（退出码 2 = "生成了但未验证"，区别于 1 = 崩溃）。
  `verified` 时写 `Some(true)`，exit 0 不变。
- **CLI approve**（main.rs:711 起）：load 后 `if workflow.agent_verified == Some(false)`
  → `⚠️  This workflow was saved by the agent in an UNVERIFIED state…`（stdout，
  在 dry_run 之前）。`None`（人工 YAML）不提示。

## B4 — endpoint 端口提取

- 现有 host 解析已正确处理 path（`split('/').next()`）；只修端口：
  ```rust
  let authority = default.strip_prefix("http://").or_else(...).unwrap_or(default);
  let hostport = authority.split('/').next().unwrap_or_default();
  let port_str = hostport.rsplit_once(':').map(|(_, p)| p);
  ```
  带 path → `"127.0.0.1:15999"` → `"15999"` ✅；IPv6 字面量不在本地探测
  支持范围（host 匹配表本就不含 IPv6 字面量），不扩大范围。
- 请求端口存活 → 原样返回（候选第一位，行为不变，只是现在真的进得了候选）。

## B5 — execute_sql 返回行

- `df.collect()` 得到 datafusion arrow batches。逐 cell 转 JSON 用本地
  `fn arrow_cell_to_json(col: &ArrayRef, row: usize) -> JsonValue`：
  match `data_type()` 覆盖 Utf8/Int8-64/UInt8-64/Float32/Float64/Boolean/
  Timestamp/Date32/Decimal128/Null，未覆盖类型返回 debug 字符串兜底。
  （与 `arrow_value_to_json` 同思路，server.rs:190 起；那边是 duckdb-arrow
  实例，不能直接复用函数。）
- 截断：`let limit = if self.engine.max_rows_per_node == 0 { 10_000 } else { self.engine.max_rows_per_node }`
  （与 `read_node_outputs` 的 0→10000 约定一致，server.rs:119）。
- 响应 JSON：`{"rows": [{col: val}], "row_count": 实际返回行数,
  "truncated": true?, "total_row_count": N?}`。text 用 `serde_json::to_string`。
- 行数语义变化：旧文本 "N rows returned across M batches" 的信息全部保留
  （row_count/total_row_count），并严格增加行数据本身。

## 兼容性

- 库 API：`run_analysis` 签名不变；`Workflow` 加可缺省字段（serde 双向兼容）。
- CLI：成功路径 exit 0 与输出不变；新增 exit 2 路径（此前该场景是 exit 0
  假成功，没有依赖它的调用方）。
- YAML 文件格式：analyze 产物多一个 `agent_verified` 键（新行为的一部分）。
- MCP：`execute_sql` 响应从纯文本变 JSON 文本——消费者是模型，
  信息严格增加，无向后兼容负担（spec `mcp-result-standardization` 本就要求
  结果可机读）。
