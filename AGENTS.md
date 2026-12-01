# AGENTS.md — SwanFlow Engineering Constitution

This file is the single source of truth for AI coding agents (and humans)
working in this repository. Keep it in sync with reality: if code changes
invalidate a rule here, update this file in the same change.

## What SwanFlow Is

A Rust-native data science DAG engine: Apache DataFusion 52 + Arrow 57 core,
declarative YAML workflows, zero-copy Python bridge (PyO3 + pyo3-arrow),
WASM UDF sandbox, KNIME (.knwf) import/execution, DBX-compatible connections,
and an AI analyst agent. Five crates: `swanflow-core`, `swanflow`,
`swanflow-ai`, `swanflow-knime`, `swanflow-plugin-sdk`.

## Non-Negotiable Architecture Rules

1. **Layer enforcement is CI-gated, downward-only** (ADR-008,
   `.github/workflows/layering.yml`). Never add an upward import. If a layer
   needs something from above, the design is wrong — propose an ADR instead.
2. **DuckDB is a mandatory dependency** (ADR-004). Do not make it optional,
   do not introduce a second embedded SQL engine.
3. **Nodes are read-XOR-write** (ADR-001). A node either consumes or produces
   a DataFrame-like artifact, never both.
4. **The binary lives in `crates/swanflow/`** — the historical root `src/`
   is a legacy copy. Never edit root `src/` or add to it; audits and changes
   go to `crates/swanflow/src/`.
5. **Module-split discipline** (ADR-005/006): split before files exceed
   reviewable size; one responsibility per module; no cross-module reach-ins.
6. **Adding a middleware = exactly three entries** in
   `crates/swanflow/src/nodes/middleware.rs` (builder + registry + doc row).
   See CONTRIBUTING.md for the walkthrough.

## Commands

```bash
make check    # cargo check --workspace (fast; needs DUCKDB_DOWNLOAD_LIB=1)
make test     # cargo test --workspace
make gate-local  # local mirror of the CI gate (fmt/check/no-unwrap/clippy/doc/test serial); must be green before any direct push to main while CI is down
make release  # optimized single binary -> target/release/swanflow
```

CI runs `cargo fmt --check` + `clippy -D warnings` + the layering gate.
Fix warnings at the source; never `allow()` your way past the gate.

## Read this before you change that

One row per area. Read the file before editing, not after the gate goes red.

| Changing | Read first |
|---|---|
| Anything | `.agents/status.md` — current state, `UNMEASURED` markers, open problems, **rejected designs (do not re-propose 3.1)** |
| Node types / registry / planner | `docs/adr/ADR-001`, `ADR-009`, `crates/swanflow/src/nodes/registry.rs`; check the 81 registered names before adding an 82nd |
| Module boundaries / new imports | `docs/adr/ADR-005`, `ADR-006`, `ADR-008`; run `scripts/ci/check-layering.sh` |
| Middleware stack | `docs/adr/ADR-012` — exactly three entries in `nodes/middleware.rs` |
| Error / retry / fan-out policy | `docs/adr/ADR-013` — two inline retry loops are intentional (see rejected 3.1) |
| DuckDB coupling | `docs/adr/ADR-004` — mandatory, never optional |
| Schema-driven config | `docs/adr/ADR-011` |
| A bug that got past a test | `docs/findings-log.md` — add an `FL-N` entry in the same commit, it is mandatory |
| Anything non-trivial | `openspec/changes/<name>/` — proposal with Non-goals first |

`.agents/status.md` is the state file, `docs/findings-log.md` is the escape ledger,
`docs/adr/` is the decision record. Keep all three current in the same commit that
invalidates them; do not let them drift into history books.


## Change Workflow (OpenSpec)

All non-trivial changes go through OpenSpec
(`openspec/changes/<name>/` with proposal.md / design.md / tasks.md /
spec deltas), reviewed, then archived into `openspec/specs/`. Proposals
must state Non-goals; "Why" claims need file:line evidence. Architecture
decisions get an ADR in `docs/adr/` first. Do not start implementation
before the proposal is accepted.

## Dependency Policy

Workspace-managed versions in root `Cargo.toml`; crates reference with
`workspace = true`. Before hand-writing any algorithm, check crates.io for
a mature crate first (hand-rolled code is the fallback, not the default).
Pure-Rust preferred; no new Python/system-tool runtime dependencies in the
engine path.

## Testing Discipline

- Regression tests before cleanup edits when behavior is unprotected.
- Bug fixes require a test that fails on the old code.
- Performance claims require release-mode timing A/B — never trust
  debug-mode numbers. If measurement rejects the optimization, record the
  rejection (negative results are results).
- Run `make test` before every commit.

## Git Discipline

Feature branches (`feat/<change-name>`, `fix/<...>`) → PR to `main`. Never
commit directly to `main`. Never `git add -A` — add files explicitly; other
agents/sessions may have uncommitted work in the same tree. If the working
tree is dirty with changes that are not yours, do not touch or report them;
use `git worktree` for isolated work.

**CI-down exception (2026-11-30):** while the CI account is suspended for
payment, a direct push to `main` is permitted ONLY when
`make gate-local` is fully green in the same tree AND the commit message
records `CI-down: <reason> <date>`. This exception is time-boxed: when CI is
restored, normal PR review applies again and the exception lapses.

## Documentation

- Before open-sourcing, README should follow the house convention:
  English-default `README.md` + `README_cn.md` (current README is
  Chinese-dominant; convert when the repo goes public).
- Architecture diagrams: Mermaid.
- User-visible changes need a CHANGELOG.md entry in the same PR.
- Generated docs (node registry inventory, examples) must be regenerated in
  the same change that alters their source of truth.
