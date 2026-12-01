# Design: witness-lineage — 捕获规则、重算契约与落地切片

> 前置：`proposal.md`（Why/What/Evidence/风险）。本文件只定机制形状与验收门，不含实施顺序表以外的排期。

## 1. 数据模型

```
witness（引擎私有，不进用户产物、不进指纹口径）
  run_id      UUID
  node_id     UUID            -- 产出该值的节点
  output_key  TEXT            -- 行：row_id；组：group key 的规范化编码
  source_node UUID
  source_rows TEXT[]          -- 贡献行 id（聚合=全部贡献行；filter=单行）
  op          ENUM(project, filter, join, aggregate, window, setop)
  schema_hash TEXT            -- 捕获时上游 schema 指纹，用于过期判定
```

三条硬约束：

1. **不进指纹**：witness 表不参与 `row_multiset_framed` 的任何字节；指纹代码路径对 witness 零感知（M1.f/M1.g 迁移纪律原样适用）。
2. **不进产物**：用户 COPY/parquet 输出与 witness 表物理分离；`row_id` 只在引擎视图层存在。
3. **NULL 安全**：witness 内所有键比较用 `IS NOT DISTINCT FROM` 或代理键编码——**PoC 实测**：等值 JOIN 会把 NULL 组整组丢掉（`materialized=7.50 / recomputed=0`），这是静默错答，不是降级。

## 2. 按算子的透传规则（sqlparser 0.59 AST 分类）

| 算子 | witness 语义 | 复杂度 |
|---|---|---|
| project（投影） | 恒等：输出行 = 上游同 row_id | 低 |
| filter | 恒等（保留行的 row_id 不变；被过滤行不进 witness） | 低 |
| aggregate | 每个输出组 = 贡献行集合（+ 聚合种类） | 中 |
| join | 输出行 = 两侧 row_id 对；`op` 记 join 类型（inner/left/...） | 中 |
| window | 输出行 = row_id + 分区行集 | 中高（需捕获 frame） |
| setop (UNION/EXCEPT/INTERSECT) | 输出行 = 各分支来源 row_id（UNION ALL 多源） | 中 |

未识别的算子树 → **捕获期直接落 `complete:false` 标记**（不猜），解释期沿链最短失败点报因。学 Duckpad：诚实路径是代码，不是文案。

## 3. 解释契约

```
explain_value(node_id, output_key, column) -> {
  complete: bool,
  value,                  -- 物化值（读 parquet）
  recomputed,             -- 用 witness + 上游物化重算的值
  witness: [...],         -- 逐跳 (node, rows, op)
  reason: Option<String>  -- complete=false 时必填
}
```

- 重算只允许读**本 run 的物化产物 + witness**；禁止读外部源（可在测试里用"删掉源文件后解释仍成立"证明）。
- 跨节点递归到 base 终止；任一跳 `complete:false` → 整体 `complete:false` 并携带该跳原因。
- 数值比较用十进制精确比较（PoC 里 SUM 走 Decimal，`0.00` 与 `0` 不能混）。

## 4. 验收门（实施时按此验收，本轮不写码）

1. **逐跳对账**：3 节点链（base → filter → group by）上，每个物化聚合值 `recomputed == materialized`（PoC 已实测 PASS）。
2. **碰撞用例必须全过**：NULL 组键、多字节、含分隔符值、NULL 载荷、重复组键（M1.g 铁律）。
3. **不重读源**：解释前删除源表，解释仍成立（证明 witness 自足）。
4. **诚实路径**：无 witness / 未支持算子 → `complete:false` + 原因，CLI 退出码可判。
5. **指纹不变**：lineage 开启前后，同一输入的 provenance 指纹逐字节一致（防回归）。
6. **覆盖率带分母**：报告格式 `k/N 算子类型已覆盖`，自由 SQL 另列（不混算）。

## 5. 报告诚实口径（W4 文档纪律）

1. **两分法**：「变了没」（provenance 指纹）与「为什么」（lineage）是两个产品主张，所有文档不得混用词——指纹章节不承诺解释，lineage 章节不承诺防漂移。
2. **覆盖矩阵必须带分母**：报告 `k/N`，自由 SQL 另列（学 Duckpad："14/14 覆盖"实际是引导式表单的自由 SQL 另算——分母不说谎，覆盖率才有意义）。
3. **环境快照非现状**：VALIDATION 类报告记录的是**当时环境下的具体结果**，不是 CI 现状（学 Duckpad 原句 "Reports record specific environments; they are not the current CI status"）。报告头部带 run_id + 时间戳 + 指纹，读者可自行复核。

## 6. 与既有系统的交互

- `verified_swap` / deploy 白名单：lineage 覆盖率**不进** swap 判定（避免把"可解释"变成"可发布"的隐性门槛），但白名单输出报告要列覆盖率；
- MCP 面：`explain_value` 可作为只读工具暴露（与 `execute_sql` 的只读守卫同级），不进审批门（零副作用）；
- 缓存/checkpoint：witness 随 run 命名空间存储，checkpoint 恢复时要么整段复用、要么整段失效——不做部分重放（避免"半截 witness"错答）。
