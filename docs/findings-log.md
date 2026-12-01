# Findings Log — 缺陷逃逸分层台账

> 每个逃逸到 E2E/CI/线上的缺陷，按「哪层抓到 / 本该哪层抓到」记账。
> 层从便宜到贵：`unit · offline · live/e2e · gate(CI) · field`。
> 规则：引擎 bug 修复的 commit 必须同步在本文件加一条；每 10 条对
> "should have been" 做 tally，最高的层 = 下一个要加固的测试层。
>
> 格式与方法来源：skill `evidence-matrix-engineering`（移植自 rivet-lab/rivet
> 的 `docs/findings-log.md`，见 claw wiki `raw/articles/research/rivet-lab-rivet-db-to-parquet-cdc-20261123.md`）。

---

### FL-1: 对字符串列发 AVG 导致规划失败
- wf157 / profiler 节点 E2E（战役 Bug #13）
- caught by: live/e2e —— wf157 首跑 RUN_EXIT=1，DataFusion 无 Utf8→Float64 隐式强转
- should have been: unit —— 节点 `validate()`/`propose_plan()` 契约测试本该按列类型提前拒绝
- guard now: 数值聚合节点按列类型过滤 + 回归单测（290 基线内）

### FL-2: 新逻辑节点注册后 extension planner 无 downcast 分支
- wf163 / `core.ai.mcp_tool`（McpToolLogical）
- caught by: live/e2e —— 运行时 `No physical plan found for user defined logical node`
- should have been: gate —— 「注册节点 × planner lowering」应是派生矩阵：注册了
  Extension logical 而 `core/engine/planner.rs` 无对应分支，CI 就该红，而不是等 E2E
- guard now: 修法 = 镜仿相邻分支一行 lowering；矩阵规则待挂 CI（见 skill
  `evidence-matrix-engineering` 规则 1）

### FL-3: 0 行批次静默不物化
- wf161（设计稿预判错）/ wf168（空流首跑踩坑）
- caught by: live/e2e —— RUN_EXIT=0 但零产物 parquet，`MaterializingStream` 的
  `batches.is_empty()` guard 直接跳过写文件
- should have been: unit —— 物化语义（0 行写不写文件）应有契约测试钉死，而不是
  靠设计稿猜
- guard now: 断言走下游 `COUNT(*)` 间接验证；设计稿以第一次真跑校准

### FL-4: retry 四处分叉，YAML 路径零延迟紧循环
- retry 统一重构战役
- caught by: offline（代码审计）—— 四个分叉实现行为不一致
- should have been: unit —— 各路径的退避时序本该有单测锁定差异；layering 门
  本该拦住重复实现
- guard now: 单一真相源 `crates/swanflow/src/core/retry.rs`（base 100ms，
  2^min(n,4) 封顶），基线 290；新增手写退避循环 = 违规

### FL-5: excel_report 图表 range 裸写导致 insert_chart 静默吞错
- wf169
- caught by: live/e2e —— 裸 `B2:B4` 让 rust_xlsxwriter 构系列失败，
  `insert_chart(...).ok()` 把错误吞掉，产物无图表但 exit 0
- should have been: unit —— 图表生成错误不允许 `.ok()` 吞掉；range 合法性
  （须 `Sheet!$A$1:$A$4` 全格式）可在节点内静态校验
- guard now: 全格式 range + openpyxl 读不回图表的已知限制改用 zipfile 查
  `xl/charts/chart1.xml`

### FL-6: luajit 扩展 install 失败返回 ok=false 不抛错，输出全 NULL 看似透传
- wf79（离线缓存 sha256 不一致：本地构建 vs registry v0.32.3）
- caught by: live/e2e —— `luajit_s('base64',…)` 返回 NULL 而非报错
- should have been: unit —— install 失败必须是硬错误（fail-loud），静默降级到
  NULL 输出是最危险的一类失败
- guard now: `luajit_module(mode:='upgrade', sql_name:=…)` 重取缓存即愈；
  探针法 = registry-loaded ext vs `allow_unsigned_extensions` 本地 LOAD 双路对比
- 备注 `env:` 缓存哈希不一致属环境级，但「失败不抛错」是产品缺陷，两条分开记

### FL-7: 行指纹用 `concat_ws('|', …)` 拼列，跨列边界的 `|` 让两份不同数据撞成同一个 artifact_id
- 症状：把输入表换成分隔符位置不同、内容等价的另一份数据（`('a|b','c')` ↔ `('a','b|c')`），
  `content_sha256` 与 `artifact_id` 完全相同，`--check` 判 "match"、`--rerun` 给出不同数字
  却宣称是同一个 artifact
- caught by: 对抗复核（pi 块 A），随后本地复现确认 —— 真实 duckdb 2.0.1 上
  `sum(hash(concat_ws('|', …)))` 两边均为 `17800819962751210911`，而两表内容不同；
  按 `compute_artifact_id` 的 feed 列表推出 id 也相同（`sha256:b3aa3d8daa680ba9…`）
- should have been: unit —— 「不同数据必须不同指纹」是行指纹的定义，本该有一条属性测试
  钉住，而不是只测「改一个值指纹会变」（那个测试抓不到跨列搬移）
- 同源次生问题：`COALESCE(CAST(col AS VARCHAR), '')` 让 NULL 与空串撞同一指纹
  （注释已承认，但没有任何测试钉住它，因此修复时一并解决）
- guard now: 新增 kind `row_multiset_framed`（新默认）——每列渲染成
  `V<strlen>:<value>`（strlen 数**字节**：`strlen('中') = 3`）、NULL 渲染成 `N`，列间
  **不加任何分隔符**，拼接因此是单射；
  域分隔前缀换成 `swanbench-fingerprint-rowm-v2`。两个旧 kind 保持可读（老 header 照旧
  能验证，沿用 `aggregate → row_multiset` 的迁移模式）。测试
  `a_column_boundary_cannot_be_smuggled_into_a_value` 与
  `a_null_is_not_the_empty_string_in_the_framed_kind` 同时断言「旧 kind 确实撞」
  和「新 kind 必须不撞」——把已知弱点写进测试，而不是留在注释里
- 修复本身的第一版就带着第二个 bug（本节订正记录）：帧长度写成
  `octet_length(CAST(col AS BLOB))`，而 DuckDB 2.0.1 的 STRING→BLOB 强转对任何
  非 ASCII 值直接抛 `Conversion Error: Invalid byte encountered in STRING -> BLOB
  conversion`——新默认 kind 在含中文/emoji 的表上整条指纹路径硬错。上面两个 guard
  测试全是 ASCII 夹具，照样全绿：**ASCII 夹具对「字节长度」类实现是盲的**。
  改用 `strlen()`（同样数字节，且对任意字符串有定义），并补属性测试
  `a_non_ascii_value_can_be_fingerprinted`：非 ASCII 值必须可指纹化、互不撞、
  framing 在跨列的多字节文本上仍成立。
- 备注：指纹算法迁移会让同一份数据在迁移后得到不同 id。这是有意的（id 由指纹派生），
  代价是迁移前的 artifact 与新 artifact 无法互相比对；`fingerprint_kind` 字段正是为此存在


### FL-8: aggregate 结构化 `aggregations` 配置被静默丢弃，缺聚合列且 exit 0
- agent generate（按部门平均工资场景）输出 `{group_by, aggregations}` 结构化配置；
  `validate()` 白名单不含 `aggregations`/`impl_version`/`config_version`，`propose_plan`
  只认 `aggs` SQL 片段形态
- caught by: live/e2e —— 真实模型（qwen3.8-27b @10.10.10.115:8019）产出结构化配置，
  产物缺聚合列、无任何报错（12057/4548 tok，2m27s，结果错误）
- should have been: unit —— 「未知 key 必须报错」「结构化形态必须能落 SQL」都是节点
  `validate()`/`propose_plan()` 契约面，本该有契约测试钉住
- guard now: `validate()` 白名单（group_by/aggs/aggregations/impl_version/config_version）
  + 两形态互斥 + `AGG_FUNCTION_WHITELIST` + `parse_structured_aggregations`，
  `propose_plan` 用 `quote_ident` 生成 SQL；`nodes::transform::aggregate_tests` 6 条契约测试
  （结构化产聚合列、count(*) 全局聚合、拒未知 key、拒两形态并存、拒白名单外函数、
  `aggs` 片段形态回归）

### FL-9: 结构性错误（悬空边/YAML 解析失败）绕过自修复循环直接中止
- `run_analysis` 只把执行期错误喂回模型重试；`parse_response`/`apply_tool_calls`
  的 Err（悬空边、畸形 YAML）直接上抛，agent 在第 2 次 LLM 调用后中止、0 次重试
- caught by: 评审代码路径 + 红测复现（`b2_structural_error_is_retried_not_propagated`：
  旧代码 2 calls / 0 retries / 中止）
- should have been: unit —— 「模型可自纠的错误必须走重试循环」是 self-healing loop 的
  定义，单测契约本该钉住「结构性错误 N 次 → 重试 N 次」
- 同源次生发现（同一次红运行证明）：YAML 大括号劫持 —— `extract_json_from_response`
  把完整 YAML 里的 `config: {}` 当成「JSON 对象」抽出，agent 返回 Ok 但产出静默空工作流
- guard now: `run_analysis` 捕获 parse/apply 错误进 `last_errors` 参与重试
  （`max_attempts -= 1` 移至 `provider.complete` 之后）；新增 `strip_markdown_fence`；
  `generate_workflow_yaml` 按文档决定形态（完整 YAML 优先，brace 抽取仅最后兜底）；
  测试 `b2_structural_error_is_retried_not_propagated` / `b2_yaml_config_braces_do_not_steal_document`

### FL-10: 重试耗尽后仍以 exit 0 + 「Saved to…」报告假成功
- 3× 校验失败 → `run_analysis` 仍返回 `Ok(workflow)`，main 打印 Saved to… 且 exit 0，
  与真实成功无法区分
- caught by: 评审代码路径 + 红测复现（3×fail mock：旧代码返回 Ok，EXIT=0）
- should have been: unit —— 「重试耗尽 ≠ 成功」是 agent 的结束条件契约，
  一条 `b3_retry_exhaustion_reports_unverified` 就该钉住
- guard now: `AnalysisOutcome { workflow, verified, attempts_used, last_errors }` +
  `run_analysis_with_status()`（`run_analysis` 库 API 签名不变）；
  `Workflow.agent_verified: Option<bool>`（`skip_serializing_if`，非 agent 路径字节不变）；
  main 对 unverified 打印 `⚠️ UNVERIFIED` + `last_errors`、存 `agent_verified: false`、
  `exit(2)`；`agent approve` 对 `Some(false)` 告警（HOTL 语义不变：只警示不阻塞）；
  测试 `b3_retry_exhaustion_reports_unverified` / `b3_clean_run_reports_verified`

### FL-11: 本地 endpoint 带 path 时探测丢端口、重建 URL 丢 path
- `--endpoint http://127.0.0.1:15999/v1` → 探测从整段 URL 提端口匹配不上 15999 →
  回退扫端口列表「using live local proxy …15721」→ 503
- caught by: 评审代码路径 + 红测复现（127.0.0.1:15721 漂移代理模拟；绿运行中又抓到
  重建 URL 丢 `/v1` path——只修端口不够）
- should have been: unit —— 「带 path 的 URL 与不带 path 一致处理」是 endpoint 解析的
  输入契约，带 path 的 fixture 测试本该钉住
- guard now: 端口从 authority（scheme 剥除后）`rsplit_once(':')` 提取 + 重建 URL 保留
  原始 path；`probe_keeps_a_live_requested_local_port_with_path`
  （无 path 回归 `probe_keeps_a_live_requested_local_port` 保留）

### FL-12: MCP `execute_sql` 收集了行数据却丢弃，模型只拿到行数
- server.rs 旧 748-751：RecordBatch 全量收集后仅返回「N rows」，模型看不到任何数据，
  只能盲猜或重复调用
- caught by: 评审代码路径 + 红测复现（2 条新测试在旧实现上均为红：结果不可解析为 JSON /
  无 rows）
- should have been: unit —— 「工具输出必须含模型下一步所需数据」是 MCP 工具契约，
  首版就该用 tool-result 形状测试钉住
- guard now: 返回 `{"rows":[{col:val}], "row_count", "truncated"?,"total_row_count"?}`；
  limit = `engine.max_rows_per_node`（0→10000，与 `read_node_outputs` 一致）；
  非 JSON 原生类型按列一次性 `arrow::compute::cast` 到 Utf8；
  测试 `execute_sql_returns_row_data` / `execute_sql_handles_nulls_and_empty`

---
### FL-13: clippy 门判定平台相关 —— macOS 恒红、Linux CI 恒绿
- `daemon.rs` 的 `parse_cmdline`/`cmdline_is_daemon` 只被
  `#[cfg(target_os = "linux")]` 分支引用；macOS 上两函数成死代码，
  `cargo clippy --lib -- -D warnings` 报 2 个 dead-code 错（48/61 行），
  Linux CI 恒绿 —— 同一棵树、同一命令、两个门
- caught by: 本地跑 gate 时实测（2026-11-30，pristine main 与 fix 分支
  双树均在 macOS 上 2 错）
- should have been: gate —— 「lint 门的判定必须与目标平台无关」是门本身的
  契约；门在主要开发平台恒红，等价于门不存在（开发者会绕开或忽略它）
- guard now: 两函数加 `#[cfg(target_os = "linux")]`（与引用点同平台条件），
  macOS/Linux 同判定；`make gate-local` 把 clippy 纳入本地门

### FL-14: no-unwrap 门在 macOS 自带 bash 3.2 下不可运行
- `check-no-unwrap.sh` 用 `declare -A`（bash 4+ 关联数组）；macOS 自带
  `/bin/bash` 是 3.2，脚本在发现循环即被 `set -e` 杀掉。当时观察到
  「EXIT=0」是 `| tail` 管道吞掉退出码的测量假象——门静默未执行
- caught by: 本地移植时发现（bash 3.2 下 set -e 报错退出；管道掩盖了它）
- should have been: gate —— 门必须在其运行的所有开发机上可运行；
  「本地跑过」的证据必须来自门自己的退出码，不能来自管道尾部的输出
- guard now: 关联数组 → `mktemp` 成员文件 + `grep -qxF`（语义不变，
  基线 124 不变）；bash 3.2 与 bash 5 下计数一致、命中行逐行一致
  （仅行号随 B5 提交偏移）；`make gate-local` 纳入本地门

---
### FL-15: 集成测试的 python 硬依赖（openpyxl）零文档，失败消息吞掉根因
- `tests/excel_node_regression.rs` 用 `python3 -c "import openpyxl …"`
  生成 xlsx fixture；`make test`（AGENTS.md 指定的提交前工作流）在没装
  openpyxl 的机器上必挂，但 README/CONTRIBUTING 零提及该依赖；
  fixture 助手只取 `.status()` 丢弃 python stderr，失败消息只有
  「fixture creation failed」——用户看不到原因，也不知道下一步
- caught by: 实施 `make test` 串行化时实测（2026-11-30，本机
  ModuleNotFoundError: No module named 'openpyxl'）
- should have been: docs —— 环境前提在测试引入时就该随测试一起写进
  文档（同仓库文化：缺依赖要「响亮失败 + 给出修复命令」，如 plugin
  build 输出缺失的处理）
- guard now: 助手改 `.output()` 并把 stderr 与修复命令（`python3 -m pip
  install openpyxl`）写进断言消息；CONTRIBUTING.md Testing 节补环境
  前提与当前实测基线（顺带清掉硬编码的他人机器 `LD_LIBRARY_PATH` 与
  过时的 84/129 基线）

---
## Tally（每 10 条更新）

| should have been | 条数 |
|---|---|
| unit（节点契约/错误处理/agent 结束条件/工具输出契约） | 9（FL-1/3/5/6/8/9/10/11/12） |
| gate（派生矩阵/门自身平台可运行性） | 3（FL-2/13/14） |
| unit + layering 门 | 1（FL-4） |
| unit（行指纹的属性测试） | 1（FL-7） |
| docs（环境前提随测试入库） | 1（FL-15） |

**结论（15 条样本）**：系统性失守层仍是 **unit 的契约面**。第二批 5 条
（FL-8..12）里 5 条全部是「错误/成功/输入契约」类单测缺失：配置契约
（FL-8）、重试契约（FL-9）、结束条件契约（FL-10）、输入解析契约（FL-11）、
工具输出契约（FL-12）。其中 4 条由评审代码路径发现、红测复现后才转绿——
说明契约测试缺口的覆盖面比第一批更大：不仅注册节点，agent 循环与 MCP
工具同样需要契约测试矩阵。FL-2 的 guard（注册节点 × planner lowering 挂 CI）
仍待落地。
