# ADR-0001 — Lean, local-first stack

- **Status:** accepted (2026-11-23)
- **Phase:** 1

## Context

This is a learning-first, portfolio-oriented project on a workstation with 7 GB
RAM, no cloud budget, and a one-week MVP target. The owner is comfortable with
Python and Spark concepts but has not used MinIO, dbt-spark, or Dagster.

## Decision

Use a lean local stack:

- local filesystem as the lakehouse (no MinIO in this iteration);
- Spark 4 + Delta for Bronze/Silver, Parquet for Gold;
- DuckDB SQL models in `sql/marts/` instead of dbt (keeps dbt's layered modeling
  discipline without the Spark Thrift Server requirement of dbt-spark);
- Airflow orchestration (see ADR-0003);
- pytest, Makefile, GitHub Actions.

## Consequences

- Fewer moving parts, lower memory pressure, faster feedback loop.
- No object-storage or dbt-specific portfolio artifacts; the README must state
  the trade-off explicitly and note that Delta/S3-style paths make a later
  Databricks/MinIO migration cheap.
- SQL marts need a small dependency-ordering runner; this is intentional
  learning, not accidental framework building.

## Alternatives considered

- **MinIO + dbt-spark + Dagster:** strongest "modern stack" story, but ~1.5 days
  of tooling friction inside a one-week build.
- **dbt-duckdb:** viable later; skipped to keep the dependency surface minimal.
- **Cloud free tiers:** rejected for data-volume limits and egress uncertainty.
