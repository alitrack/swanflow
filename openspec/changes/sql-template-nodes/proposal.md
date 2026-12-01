# Proposal: sql-template-nodes — 用 SQL 指令头声明输入/参数/数据测试

> 状态：**已实施**（分支 `feat/duckpad-transplant-20261201`，2026-12-01）
> 来源：Duckpad 的 `.sql` 指令头 + 数据测试语义移植
> 关联：`mcp-approval-gate`（同批移植）、`witness-lineage`（同批设计稿）

## Why

swanflow 的 SQL 节点只有裸 `query` 字符串：输入名、参数、产出约定、数据质量断言
全部散落在 yaml 节点配置里，无法随 SQL 文件走。典型后果：

- 同一条 SQL 被多个节点复用时，参数只能各写一份；
- "这批数据合不合格"没有任何机制表达，脏数据静默流出到 parquet；
- 复用要靠人复制 SQL，而不是引用一个带契约的文件。

## What

`core.template.sql` 节点 + `.sql` 指令头（编译期展开为普通节点，不改 registry）：

```sql
-- @label Region revenue
-- @input orders
-- @param dimension: column(orders)
-- @param minimum: number = 0
-- @test revenue_is_positive: SELECT * FROM {{ result }} WHERE revenue <= 0
SELECT {{ dimension }}, SUM(amount) AS revenue FROM {{ orders }} WHERE amount >= {{ minimum }} GROUP BY ALL
```

1. **展开**：`expand_templates` 在三个入口（`load_workflow_file` / CLI `load_workflow` /
   MCP `parse_workflow`）把模板节点换成 `core.sql.duckdb` 节点图。
   - 主节点 id = `uuid5(NS, "<template-node-id>#main")`，守卫 id = `...#test:<name>`。
   - **id 由引用节点决定，不由模板文件决定**：同一 `.sql` 被两个节点引用时互不碰撞。
2. **参数内联**：`{{param}}` 在展开期就替换为带类型渲染的 SQL 字面量——
   `column` 校验标识符、`string` 自动加引号并转义、`number` 原样、`expression` 显式直通。
   不写 `workflow.context`：两个节点各持自己的值，调用方也无法通过 params 改写已批准查询。
3. **守卫是穿透门**：每个 `@test` 生成一个"非空即报错"的节点插在主节点与全部下游之间：
   `SELECT __src.* FROM "input_0" __src WHERE (SELECT CASE WHEN COUNT(*)=0 THEN 1
   ELSE error('<label>: data test <name> failed: ' || COUNT(*) || ' bad row(s)') END
   FROM (<test_sql>) __test_rows) = 1`。干净数据原样透传，脏数据让整条下游链失败。
   该形态经过实测校准：逗号 join 版本的 `error()` 会被优化器跳过（静默放行），
   WHERE 标量子查询版本才真正求值。
4. **未知指令上报**：解析时进入 `skipped` 并在展开时 `eprintln!` 警告——不静默丢弃。

## 非目标

- 不做模板参数化 DDL/多语句；不做跨文件模板继承。
- 不让 `.sql` 直接 `swanflow run`（模板必须嵌在 workflow 里，设计如此）。
- 不做运行时二次渲染：展开即固化，改参数要重新展开（这是可审批性的前提）。

## 验收

- `cargo test -p swanflow --lib sql_template`：解析/展开/参数渲染/tight 形式/同模板双节点。
- `cargo test -p swanflow --test sql_template_guard_e2e`：真实引擎链路上
  干净数据产出 parquet、脏数据阻断且不留输出文件。
- CLI E2E：`swanflow run wf.yaml` 在干净/脏两套数据上的行为差异。
