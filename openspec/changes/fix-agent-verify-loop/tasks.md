# Tasks: fix-agent-verify-loop

顺序即实施顺序。每个 B 项：先写失败测试（红）→ 修（绿）→ 跑 `cargo test -p swanflow --lib <scope>`。

- [x] T1  环境：worktree + 共享 CARGO_TARGET_DIR 验证可编译（`cargo check -p swanflow --offline`）
- [x] T2  B1 红：`transform.rs` 单测 —— 结构化 `aggregations` 输出含聚合列；未知键被拒；`aggs`+`aggregations` 同时出现被拒
- [x] T3  B1 绿：`validate()` allow-list + 双形态；`propose_plan()` 翻译；`config_schema` 补 `aggregations`
- [x] T4  B2 红：`agent/mod.rs` 单测 —— fake LlmProvider 先返回坏结构（悬空边）后返回好结构 → 循环应重试并在第 2 次成功（旧代码冒泡 Err）
- [x] T5  B2 绿：`run_analysis` 捕获 parse/apply 错误进 `last_errors`；`max_attempts -= 1` 提前
- [x] T6  B3 红：单测 —— 永远返回坏结构 → `run_analysis_with_status().verified==false`、`last_errors` 非空、`attempts_used==3`；`run_analysis` 兼容包装仍返回 workflow
- [x] T7  B3 绿：`AnalysisOutcome` + `run_analysis_with_status`；`Workflow.agent_verified`；CLI analyze exit 2 + 落盘 false；CLI approve 警告
- [x] T8  B4 红：`main.rs` 单测 —— 带 path 的本地 URL（`:PORT/v1`）+ 存活 listener → 原样返回
- [x] T9  B4 绿：剥 path 后提取端口
- [x] T10 B5 红：`mcp/server.rs` 单测 —— `execute_sql` `SELECT 1 AS x, 'hi' AS y` → 文本含行 JSON
- [x] T11 B5 绿：`execute_sql` 返回 rows + 截断
- [x] T12 `docs/findings-log.md` FL-8..FL-12（B1..B5 各一条，含复现与修复 commit）
- [x] T13 `CHANGELOG.md` [Unreleased] Fixed：B1..B5 用户可见条目
- [x] T14 门：`cargo fmt` / `cargo clippy -p swanflow --all-targets -- -D warnings` / `scripts/ci/check-layering.sh` / `scripts/ci/check-no-unwrap.sh` / `cargo test -p swanflow --lib`
- [ ] T15 显式 `git add`（禁 -A）+ commit 到 `fix/agent-verify-loop`
- [x] T16 可选（需真实 LLM，标注待验证）：用 B1 场景（avg salary by dept）跑一次 `agent analyze`，确认结构化形态不再丢列（已验证：qwen3.8-27b @10.10.10.115:8019，1m33s，2 次 LLM 调用即 verify OK；模型产出结构化 `aggregations` 形态，`agent_verified: true` 落盘，exit 0；approve 执行结果与独立真值完全一致：Finance 9772.39 / HR 8585.24 / IT 9595.50 / Sales 10154.90）
