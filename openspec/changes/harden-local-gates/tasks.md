# Tasks: harden-local-gates

- [x] T1 G1 `daemon.rs` 两函数 `#[cfg(target_os = "linux")]` → macOS `cargo clippy --lib -- -D warnings` 零错误
- [x] T2 G2 `check-no-unwrap.sh` bash 3.2 移植（temp-file 成员表）→ bash 3.2 可跑，计数 124 且命中行与 bash 5 逐行一致
- [x] T3 G3 两网络测试 `#[ignore]` + CI `network-tests` job（模块级精确过滤）
- [x] T4 G4 删 `.gitignore` `openspec/` 行
- [x] T5 G5 Makefile `gate-local` + AGENTS.md（Commands 行 + Git Discipline 例外条款）
- [x] T6 findings-log FL-13/FL-14 + CHANGELOG [Unreleased] Changed
- [x] T7 门：`make gate-local` 端到端全绿（workspace 级，串行）
- [x] T8 显式 `git add` + commit（注明 CI-down）+ 直推 main
