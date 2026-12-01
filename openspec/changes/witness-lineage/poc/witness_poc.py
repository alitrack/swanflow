#!/usr/bin/env python3
"""W3 feasibility PoC: row-level witness lineage (Duckpad-style).

Chain: base(orders) -> A(filter) -> B(group by region, SUM(amount))

Contract under test (mirrors duckpad docs/LINEAGE.md):
  1. execution captures, per node and per output row/group, the WITNESS =
     the set of upstream row_ids that produced it (and for aggregates, the
     kind of operation);
  2. explain_value(node, row_names, column) recomputes the value from the
     node's MATERIALIZED output + captured witnesses ONLY — it must never
     re-read the source table;
  3. when a value cannot be explained from witnesses, the answer is
     complete=False with a reason (contract, not an error).

Collision cases included: NULL, multibyte text, value containing a comma,
duplicate aggregation keys.
"""
import duckdb

con = duckdb.connect()

# ---------------------------------------------------------------- base node
con.execute("""
CREATE TABLE base AS
SELECT * FROM (VALUES
    (0, '华东',   100.0, 'a'),
    (1, '华东',    50.0, 'b'),
    (2, 'North',  -10.0, 'c'),   -- filtered out by node A
    (3, NULL,      7.5,  'd'),   -- NULL group key
    (4, '华,东',   3.25, NULL),  -- comma in the key, NULL payload
    (5, 'North',   0.0,  'e')
) AS t(row_id, region, amount, note)
""")

# ------------------------------------------------------------------ node A
# filter: keep amount >= 0. Witness: output row = same row_id.
con.execute("""
CREATE TABLE node_a AS
SELECT row_id, region, amount, note
FROM base WHERE amount >= 0
""")
con.execute("""
CREATE TABLE witness_a AS
SELECT row_id AS output_row_id, row_id AS source_row_id, 'filter' AS op
FROM node_a
""")

# ------------------------------------------------------------------ node B
# group by region, SUM(amount). Witness: per output group, contributing row_ids.
con.execute("""
CREATE TABLE node_b AS
SELECT region, SUM(amount) AS revenue, COUNT(*) AS n
FROM node_a GROUP BY region
""")
# NOTE (PoC finding): a plain `... USING (region)` join silently drops the
# NULL group — NULL never equals NULL. Witness capture must be NULL-safe
# (IS NOT DISTINCT FROM) or keyed by a surrogate group id.
con.execute("""
CREATE TABLE witness_b AS
SELECT g.region AS output_key, a.row_id AS source_row_id, 'aggregate_sum' AS op
FROM node_a a
JOIN (SELECT DISTINCT region FROM node_a) g
  ON a.region IS NOT DISTINCT FROM g.region
""")

# ------------------------------------------------------ explain_value impl
def explain_value(region, column="revenue"):
    """Recompute node_b.<column> for one group using ONLY node_b's materialized
    row + witness_b witnesses + their node_a materialized rows. Never reads
    `base`."""
    materialized = con.execute(
        "SELECT revenue FROM node_b WHERE region IS NOT DISTINCT FROM ?", [region]
    ).fetchall()
    if not materialized:
        return {"complete": False, "reason": f"no materialized row for region={region!r}"}

    rows = con.execute(
        """SELECT a.amount FROM node_a a
           JOIN witness_b w ON w.source_row_id = a.row_id
           WHERE w.output_key IS NOT DISTINCT FROM ?""",
        [region],
    ).fetchall()
    recomputed = sum(r[0] for r in rows)
    return {
        "complete": True,
        "node": "B",
        "group": region,
        "column": column,
        "materialized": materialized[0][0],
        "recomputed": recomputed,
        "witness_row_ids": [r[0] for r in con.execute(
            "SELECT source_row_id FROM witness_b WHERE output_key IS NOT DISTINCT FROM ? ORDER BY 1",
            [region]).fetchall()],
        "operands": [r[0] for r in rows],
        "match": abs(materialized[0][0] - recomputed) < 1e-9,
    }

print("=== materialized node B ===")
for row in con.execute("SELECT region, revenue, n FROM node_b ORDER BY region NULLS LAST").fetchall():
    print("  ", row)

print("\n=== explain_value per group (recompute from witnesses, no source read) ===")
ok = True
for (region,) in con.execute("SELECT region FROM node_b ORDER BY region NULLS LAST").fetchall():
    r = explain_value(region)
    ok &= r["match"]
    print(f"   region={region!r:>10} materialized={r['materialized']!r:>8} "
          f"recomputed={r['recomputed']!r:>8} witnesses={r['witness_row_ids']} "
          f"operands={r['operands']} match={r['match']}")

print("\n=== honesty path: value with no captured witness -> complete=False ===")
print("  ", explain_value("Antarctica"))

print("\n=== filter-node explanation (row-level, same contract) ===")
print("   node A row_id=4 kept:", con.execute(
    "SELECT * FROM witness_a WHERE source_row_id = 4").fetchall())
print("   node A dropped row 2 (amount<0):", con.execute(
    "SELECT COUNT(*) FROM witness_a WHERE source_row_id = 2").fetchone()[0] == 0)

print("\nRESULT:", "PASS — every materialized aggregate recomputes exactly from captured witnesses" if ok else "FAIL")
raise SystemExit(0 if ok else 1)
