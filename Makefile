# SwanFlow build targets
# Usage:
#   make release          — optimized single binary
#   make release-fast     — fast build for CI
#   make check            — cargo check
#   make test             — run tests

.PHONY: release release-fast check test gate-local clean

DUCKDB_ENV = DUCKDB_DOWNLOAD_LIB=1

release:
	$(DUCKDB_ENV) cargo build --release -p swanflow
	@echo "Binary: target/release/swanflow"
	@ls -lh target/release/swanflow

release-fast:
	$(DUCKDB_ENV) cargo build --profile release-fast -p swanflow
	@echo "Binary: target/release-fast/swanflow"

check:
	$(DUCKDB_ENV) cargo check --workspace

# Local mirror of the CI gate (check + test jobs), for the CI-down window:
# `make gate-local` green is the precondition for a direct push to main
# (see AGENTS.md, Git Discipline). Same env semantics as CI:
# RUSTFLAGS=-D warnings plus DUCKDB_DOWNLOAD_LIB=1.
# `--test-threads=1` is required, not a preference (see ci.yml).
GATE_ENV = $(DUCKDB_ENV) RUSTFLAGS='-D warnings'

gate-local:
	cargo fmt --all -- --check
	$(GATE_ENV) cargo check --lib
	$(GATE_ENV) cargo check
	bash scripts/ci/check-no-unwrap.sh
	$(GATE_ENV) cargo clippy --lib -- -D warnings
	$(GATE_ENV) cargo doc --lib --no-deps
	$(GATE_ENV) cargo test --lib -- --test-threads=1
	$(GATE_ENV) cargo test --doc

# `-- --test-threads=1` is required, not a preference: the suite opens real
# DuckDB files and shares env vars, and parallel execution produces a
# reproducible spurious failure (same constraint as ci.yml).
test:
	$(DUCKDB_ENV) cargo test --workspace -- --test-threads=1

clean:
	cargo clean
