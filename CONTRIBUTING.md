# Contributing to SwanFlow

## Workflow

- All changes go through OpenSpec: create `openspec/changes/<change-name>/`
  (proposal.md / design.md / specs/<capability>/spec.md / tasks.md), get
  approval, then implement.
- Work on a feature branch (`feat/<change-name>`); merge to `main` only
  after tests pass and the change is reviewed.
- Do not touch uncommitted work belonging to others (check `git status`
  first).

## Adding a middleware (three-point registration)

Middleware is SwanFlow's declarative plan-transformation mechanism (see
`docs/adr/ADR-012-declarative-middleware-stack.md` and
`crates/swanflow/src/nodes/middleware.rs`). To add middleware `X`, make
exactly three entries, all in `crates/swanflow/src/nodes/middleware.rs`:

1. **Builder + registry entry**: implement `XBuilder` (a
   `fn(&JsonValue) -> Result<Box<dyn PlanMiddleware>>`) in the `builtins`
   submodule, then add it to `mw_builders()`:

   ```rust
   m.insert("X", builtins::x_builder);
   ```

2. **Config JSON Schema**: add `x_schema()` and register it in
   `mw_schemas()` — this schema drives validation (via P0's
   `SchemaValidator`) and any future external consumer:

   ```rust
   m.insert("X", builtins::x_schema());
   ```

3. **Category**: add a category string in `mw_categories()` (used for
   documentation / grouping):

   ```rust
   m.insert("X", "shape"); // or "quality", "io", ...
   ```

That's it — no other files change. Then add unit tests for the builder
(valid config, missing config) and for `apply()` behavior.

### Middleware contract

- `PlanMiddleware::apply(&self, plan: &LogicalPlan) -> Result<LogicalPlan>`
  must be a pure plan rewrite (no I/O, no external engine, no Python).
- The stack is applied to each input plan of a node **before** the node's
  own `propose_plan` logic.
- Errors must be descriptive (name the middleware and the failing config
  value); unknown middleware types fail loudly at compile time.

## Testing

- `cargo check --workspace` must be zero-error.
- `make test` runs the full workspace suite serially.
  `--test-threads=1` is required, not a preference: the suite opens real
  DuckDB files and shares env vars, and parallel execution produces a
  reproducible spurious failure (same constraint as CI).
- Environment prerequisite: the excel integration tests
  (`crates/swanflow/tests/excel_node_regression.rs`) generate xlsx
  fixtures with `python3`, so `python3 -m pip install openpyxl` must have
  been done. The test fails loudly with the missing-module traceback if
  not.
- Baseline (measured 2026-11-30, macOS, `make test` serial):
  `swanflow` 541 passed + 3 ignored (2 network, 1 registry marker);
  `swanflow-core` 91; `swanflow-ai` 42; `swanflow-knime` 9 + 3 ignored
  (shaper fixtures); `swanflow-plugin-quality` 12; 0 failed.
