# spec: CI/本地门等价性（delta）

## gate-local（新增 Makefile target）

逐条镜像 CI 两条 job（`.github/workflows/ci.yml`），同一棵树本地与 CI
必须给出同一判定：

| 步骤 | 命令（含 CI 的 env 语义） |
|------|---------------------------|
| fmt | `cargo fmt --all -- --check` |
| check (lib) | `DUCKDB_DOWNLOAD_LIB=1 RUSTFLAGS=-D warnings cargo check --lib` |
| check (full) | 同上 `cargo check` |
| no-unwrap | `bash scripts/ci/check-no-unwrap.sh`（须在 bash 3.2 可运行） |
| clippy | `... cargo clippy --lib -- -D warnings`（两平台零错误） |
| doc | `... cargo doc --lib --no-deps` |
| test (lib) | `... cargo test --lib -- --test-threads=1`（串行：并行有可复现假失败，见 ci.yml 注释） |
| test (doc) | `... cargo test --doc` |

## 平台无关性（G1）

- `cargo clippy --lib -- -D warnings` 的判定不得依赖构建平台：
  linux-only 帮助函数必须 `#[cfg(target_os = "linux")]`，
  否则非 Linux 上成死代码恒红。

## no-unwrap 门可移植性（G2）

- 脚本不得使用 bash 4+ 特性（`declare -A` 等）；macOS 自带 bash 3.2
  必须能完整运行。成员判定用临时文件 + `grep -qxF`。
- 判定语义（基线 124、棘轮只降不升、Rust 感知豁免 #1–#4）不变。

## 网络依赖测试（G3）

- 需要外网的测试一律 `#[ignore = "requires network ..."]`：
  `httpfs_static_fetch_jsonplaceholder`、
  `write_batches_scd2_closed_version_carries_a_real_timestamp`。
- 主 test job 不得被网络测试污染；CI 独立 `network-tests` job 精确运行
  这两个（`--ignored` + 模块路径过滤，禁止裸 `--ignored`：
  knime 3 个 fixture 依赖 ignore + swanflow 1 个当前 FAILED 的 ignore
  会连带红）。

## CI-down 直推例外（G5）

- 仅当 CI 不可用（如账号付费停摆）：直推 main 允许，条件是
  推送前本地 `make gate-local` 全绿，且该批首个 commit 的 message
  注明 `CI-down: <原因> <日期>`。CI 恢复的同一 commit 移除本例外。
