# ADR-0009 — Gold Parquet tables and DuckDB marts

- **Status:** accepted (2026-11-25)
- **Phase:** 3

## Context

Silver is normalized but long: one row per series observation. Analysis and the
future app need wide monthly macro panels, a compact weekly Focus curve, and
SQL models that can be queried without Spark. Passing Silver directly to DuckDB
would duplicate join/pivot logic in every notebook.

## Decision

- Gold is the **analysis layer**, written as Parquet (cheap scans, no Delta
  transaction overhead) and rebuilt in full from Silver.
- Tables:
  - `macro_monthly`: one row per month with IPCA (SGS 433), IBC-Br, Selic,
    monthly-average USD/BRL, PIM and PMC; `available_at` is the latest component
    date so a row is only usable when all its values are knowable.
  - `macro_quarterly`: GDP YoY by quarter with `available_at`.
  - `focus_weekly`: latest survey per calendar week and expectation key, long
    format, partitioned by `endpoint`.
  - `comex_snapshot`: current Comex status (flow data remains Phase 5).
- DuckDB models live in `sql/marts/` and build into one local database
  (`data/gold/macro_lab.duckdb`). SQL files are numbered and executed in order;
  source views are defined once, marts are tables.
- Reconciliation runs after the SQL build and fails on duplicate month keys,
  duplicate Focus keys, or empty marts.
- Gold may include derived columns (e.g. `week_start`), but not model-specific
  features; those belong in Phase 4.

## Consequences

- Analysts can use either Parquet (Spark/pandas) or DuckDB SQL; both read the
  same Gold files.
- Rebuilding Gold is cheap enough to do after every Silver rebuild.
- `available_at` on the wide monthly panel is conservative (max of components);
  feature code must not use a row before that date.

## Alternatives considered

- **Query Silver directly in DuckDB:** possible, but long-to-wide pivots and
  availability joins would be repeated everywhere; rejected.
- **Keep Gold in Delta:** unnecessary transaction overhead for read-only marts;
  rejected.
- **Persist only DuckDB tables:** loses portable Parquet for Spark/ML; rejected.
