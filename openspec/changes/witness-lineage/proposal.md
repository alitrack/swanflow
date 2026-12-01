# Proposal: witness-lineage — 行级 witness lineage（回答「这个值为什么是这个值」）

> 状态：**待接受**（本提案只出设计 + 可行性 PoC，零生产代码；接受后再立项实施）
> 蓝本：Duckpad `docs/LINEAGE.md`（执行时捕获、解释时重算、永不重读外部源；`complete:false` 是代码路径不是文案）
> PoC：`~/research/duckpad-transplant-swanflow-20261201/poc/witness_poc.py`（duckdb 实测全绿）

## Why

swanflow 目前有两种"可追溯"，都不是这个问题的答案：

| 现有能力 | 回答的问题 | 边界 |
|---|---|---|
| provenance 指纹（M1.d–M1.g，`row_multiset_framed`） | **变没变**（同一输入重跑是否逐位一致） | 只给"变了"，不给"为什么"；刻意不含行身份 |
| `sql_lineage::extract_lineage`（表级） | 这列从哪张表的哪列来 | 表/列粒度，不到行；join/聚合后无操作数 |

缺的是第三种：**给定任一个物化输出的值，能说出是哪些输入行、经哪一步操作算出来的**。这是数据交付里被问得最多的一句话（"这个 152.3 万是怎么来的"），也是 Duckpad 的差异化主张。

两者的分界必须写死（W4 纪律第 1 条）：**指纹答"变了没"，lineage 答"为什么"——指纹语义不可被 lineage 改动**（M1.f/M1.g 的迁移纪律原样适用）。

## What

1. **witness 捕获**（执行期）：每个节点物化时，为每个输出行/组记录 `(output_row_id, source_row_ids, op)`。witness 表是引擎私有视图层，不进用户产物、不进指纹口径。
2. **按算子分类的透传规则**（sqlparser 0.59 AST，已在树）：投影/过滤/join/聚合/窗口/set ops——每类一条规则（filter 恒等、聚合=贡献行集、join=两侧行对、窗口=分区行集……）。
3. **解释接口** `explain_value(node, row, column)`：用该节点物化 parquet + 捕获的 witness **重算**，跨节点递归；**永不重读外部源**。
4. **诚实契约**：解释不了（无 witness / 不支持的算子 / witness 过期）→ `complete: false` + 原因。CLI 与文档同步这个契约，不糊过去。

## Evidence（PoC 实测，非设计推演）

3 节点链 base → filter → group by（SUM），复刻 Northstar 型用例 + M1.g 碰撞用例（NULL 组键 / 多字节 / 含逗号值 / NULL 载荷）：

```
region=   'North' materialized=0.00   recomputed=0.00   witnesses=[5]
region=     '华,东' materialized=3.25   recomputed=3.25   witnesses=[4]
region=      '华东' materialized=150.00 recomputed=150.00 witnesses=[0, 1]
region=      None  materialized=7.50   recomputed=7.50   witnesses=[3]
RESULT: PASS
```

PoC 直接抓到一个真实缺陷：**等值 JOIN 捕获 witness 会静默丢掉 NULL 组**（NULL ≠ NULL，`materialized=7.50 / recomputed=0`）。规则改为 `IS NOT DISTINCT FROM` 后全绿。这条必须进设计，不得留给实现者踩。

## 不做什么

- 不动指纹口径（M1.g 的 `row_multiset_framed` 逐字节不变）；
- 不做跨库/外部源的 witness（只覆盖本引擎物化的产物）；
- 不在本轮写生产代码（PLAN.md 已拍板：W3 只设计+PoC）。

## 风险与待决（进评审）

1. DataFusion 计划改写复杂度：witness 捕获挂在物化层还是计划层？前者侵入小、覆盖不到 pushdown 后的隐式行；
2. `row_id` 对 Arrow RecordBatch 的侵入面（内存视图层能否完全隔离）；
3. 与 `verified_swap`/deploy 白名单的交互：`cover-all-or-fail` 要不要把 lineage 覆盖率视为白名单成员；
4. 覆盖率口径必须带分母（学 Duckpad "14/14 是引导式表单，自由 SQL 另列"）。
