# spec: agent verify loop 正确性（delta）

## aggregate 节点 config（B1）

| 字段 | 类型 | 语义 |
|------|------|------|
| `group_by` | string[] | 分组列（可空 = 全局聚合） |
| `aggs` | string[] | 聚合 SQL 片段（信任形态，行为不变） |
| `aggregations` | object[] | 结构化形态：`{column, function, alias?}`；`function` ∈ 白名单（count/sum/avg/min/max/median/stddev/first/last/arg_min/arg_max）；`alias` 缺省 `function(column)`（count 缺省 `column_count`，`column:"*"` → `count(*)`） |

- `aggs` 与 `aggregations` 同时出现 → validate Err。
- 未知顶层键（allow-list：group_by/aggs/aggregations/impl_version/config_version 之外）→ validate Err，错误信息列出合法键。

## run_analysis 错误语义（B2/B3）

- `parse_response` / `apply_tool_calls` 失败 = **可重试错误**：进 `last_errors`
  （带工具名前缀），消耗一次 `max_attempts`，继续循环。不再向调用方冒泡。
- `provider.complete` 失败（网络/5xx）仍是硬错误（冒泡）——重试/退避属
  provider 层职责（另案）。
- `run_analysis_with_status(prompt) -> AnalysisOutcome { workflow, verified,
  attempts_used, last_errors }`。`verified==true` 当且仅当最后一次
  `infer_metadata` Ok 且 diagnostics 为空。
- `run_analysis` 保留原签名（取 `.workflow`），库调用方行为不变。
- CLI `analyze`：未验证 → stdout `⚠️ UNVERIFIED` + 剩余错误，YAML 落盘
  `agent_verified: false`，**exit 2**。验证通过 → `agent_verified: true`，exit 0。
- CLI `approve`：文件 `agent_verified: false` → 执行前打印警告（不拦截，
  HOTL 门语义不变：人批准即放行）。

## probe_local_llm_endpoint（B4）

- 端口提取先剥 scheme+path（authority 的 host:port 段），带 `/v1` path 的
  本地 URL 与不带 path 的行为一致：请求端口存活 → 原样返回。

## execute_sql（B5）

- 响应 JSON：`{rows:[{col:val}], row_count, truncated?, total_row_count?}`；
  `row_count` = 实际返回行数；截断阈值 = `engine.max_rows_per_node`
  （0 → 10000，与 read_node_outputs 一致）。SELECT-only 守卫不变。
