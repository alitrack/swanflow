# Changelog

All notable changes to SwanFlow are documented in this file.

Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) /
SemVer. One entry per change, committed in the same PR as the change.

## [Unreleased]

### Added
- `core.template.sql` — SQL files declare their own contract via a directive
  header (`@label` / `@input` / `@param` / `@output` / `@test`) and expand at
  load time into `core.sql.duckdb` nodes. Parameters are inlined with typed
  rendering (identifiers validated, strings quoted/escaped) and never written
  to the workflow-wide context, so two nodes may share one template with
  different values. Each `@test` becomes a pass-through guard node: clean rows
  flow through untouched, failing rows raise `error()` and abort the run.
- MCP approval gate (`request_run` → `swanflow mcp approve <id>` →
  `launch_approved_run`). The default mode refuses direct `run_workflow`
  execution and refuses previously registered workflow tools; pinning covers
  the template-expanded canonical text so a `.sql` edit between approval and
  launch cannot change what executes. `SWANFLOW_MCP_APPROVAL=off` restores the
  old scripted behaviour. Approvals are single-execution with idempotent
  replay; `Executing` is only folded back when its recorded PID is dead.
- `execute_sql` now gates on parsed statement type (single `Query` only)
  instead of a keyword denylist — `COPY ... TO '<file>'` and comment-prefixed
  DDL no longer pass.
- `AGENTS.md` — engineering constitution for AI agents and human
  contributors (architecture rules distilled from ADR-001/002/004/005/006/008,
  commands, OpenSpec workflow, testing and git discipline).
- `SECURITY.md` — private vulnerability reporting channel and support
  policy.
- This changelog. History below is backfilled from git history; entries
  before 2026-10 were reconstructed and carry no PR numbers where the
  change predates the PR workflow.
- `core.io.duckdb_write` gains two Starlake-style write strategies
  (#2026111603 spike), both single-transaction and idempotent by
  construction:
  - `mode: merge` (+ `primary_keys`) — upsert by key: matching target rows
    are replaced, other staging rows inserted.
  - `mode: scd2` (+ `primary_keys`, optional `tracked_columns`,
    `scd2_columns = valid_from,valid_to,is_current`) — type-2 slowly
    changing dimension: a tracked attribute change closes the current row
    (`valid_to` = run timestamp, `is_current = false`) and inserts the new
    version; unchanged rows are left untouched. `tracked_columns` defaults
    to **every non-key column**.
  - Both modes map staging columns **by name** (`INSERT ... BY NAME`, same
    as `append`), so an upstream column reorder no longer writes values
    into the wrong columns.
  - Both modes **reject a batch that carries two rows for the same key**
    with an explicit error: the merge result would otherwise depend on
    batch layout (silent last-wins / duplicated rows).
  - `scd2` fails with a diagnostic (not a raw binder error) when the
    target table exists but lacks the control columns.

### Fixed
- `cargo check` under `RUSTFLAGS=-D warnings` (the CI gate) failed on seven
  unused imports in `swanflow-core` since 2026-10-14, turning every `main`
  push red: `kernel/ai.rs`, `kernel/core.rs`, `nodes.rs`, `registry.rs`.
- Removed the dangling `zeroclaw` gitlink (mode 160000 with no
  `.gitmodules` entry) that made every checkout print
  `fatal: No url found for submodule path 'zeroclaw'`.
- `DuckDBWriteSinkExec` now coalesces multi-partition inputs before
  writing (Bug-7 family) (#2).
- `aggregate` node: the structured `aggregations` config
  (`{group_by, aggregations}`) is now accepted and lowered to SQL.
  Previously it was silently ignored — the workflow ran to exit 0 with a
  missing aggregation column. Unknown config keys, and mixing `aggs` with
  `aggregations`, are now rejected with a valid-fields message. The
  SQL-fragment `aggs` form is unchanged.
- Agent self-healing loop: structural errors (dangling edges, malformed
  workflow YAML) are now fed back to the model and retried instead of
  aborting after the first failed attempt. Workflow text is parsed as a
  YAML document first, so a `config: {}` value inside a full workflow no
  longer hijacks the brace-extraction path and silently produces an empty
  workflow.
- Agent runs that exhaust their verification retries no longer report a
  false success: `swanflow agent analyze` now prints the collected errors,
  saves the workflow with `agent_verified: false`, and exits with code 2
  (verified runs are unchanged, still exit 0). `agent approve` warns when
  approving an unverified run (advisory only, never blocks).
- Local LLM endpoint URLs with a path (e.g. `--endpoint
  http://127.0.0.1:15999/v1`) are now probed and rebuilt correctly: the
  requested port is no longer dropped and the path is preserved.
- MCP `execute_sql` now returns the actual row data (`rows`, `row_count`,
  `truncated`) instead of only a row count, so model tool results contain
  data to work with. Row output is capped at `max_rows_per_node`
  (default 10,000), consistent with `read_node_outputs`.

### Changed
- ADR-014 Stage 4: webhook push triggers for CDC pipelines (#1).
- Dev tooling — local gate hardening (CI-down window):
  - `make gate-local`: local mirror of the CI gate (fmt / check / no-unwrap /
    clippy / doc / serial lib tests / doc tests, `RUSTFLAGS=-D warnings`).
    Per AGENTS.md it is the precondition for a direct push to `main` while
    CI is suspended, with `CI-down: <reason> <date>` in the commit message.
  - The clippy gate is platform-neutral: two `daemon.rs` cmdline helpers are
    now `#[cfg(target_os = "linux")]` (matching their only call sites),
    removing the macOS-only dead-code false positive (FL-13).
  - `scripts/ci/check-no-unwrap.sh` runs on macOS stock bash 3.2 (no
    associative arrays; same semantics, same 124 baseline, line-for-line
    identical hits under bash 5) (FL-14).
  - The two network-dependent datasource tests are `#[ignore]`d from the
    default offline suite; CI gains an independent `network-tests` job that
    runs exactly that module's ignored tests.
  - `.gitignore` no longer lists `openspec/` (361 openspec files are tracked;
    the entry forced `git add -f` and hid new openspec files from status).
  - `make test` runs the workspace suite serially
    (`-- --test-threads=1`), matching the CI constraint; the documented
    pre-commit workflow no longer risks the reproducible parallel-run
    spurious failure.
  - The excel integration tests' fixture helper now reports the python
    stderr and the fix (`python3 -m pip install openpyxl`) instead of the
    unactionable "fixture creation failed" (FL-15); CONTRIBUTING.md's
    Testing section documents the openpyxl prerequisite and replaces the
    stale hardcoded `LD_LIBRARY_PATH` and outdated baseline numbers.

## [0.1.0] — unreleased baseline

Initial workspace layout: `swanflow-core` (engine), `swanflow` (binary),
`swanflow-ai` (AnalystAgent + IntelligenceHook), `swanflow-knime`
(.knwf parser/mapper/executor), `swanflow-plugin-sdk`.

Core capabilities as of the baseline:
- Declarative YAML DAG workflows; late-binding SQL recompiler
  (parse deferred to physical-plan time; `SELECT * FROM node_uuid`
  node references without explicit edges).
- Apache DataFusion 52 + Arrow 57 execution; DuckDB 1.4 scanners;
  SQLx connectors (Postgres/MySQL/MSSQL); rust_xlsxwriter reporting.
- Zero-copy Python bridge via Arrow C Data Interface (PyO3).
- WASM UDF sandbox; MCP server + client dual channel.
- KNIME workflow import (.knwf/.knar) and execution.
- DBX (Beekeeper Studio) compatible connection profiles.
- Layer-enforcement CI gate (ADR-008); OpenSpec change governance
  (44 capability specs); 14 accepted ADRs.
