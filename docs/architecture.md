# Architecture — Brazil Macro & Trade Nowcasting Lab

> Local-first, free-tier, learning-first. Status reflects Phase 3.

## Data flow

```
 BCB SGS ─┐
 BCB Focus ─┼─> ingest/ ─> Bronze (Delta, raw + payload) ─> Silver (Delta, typed,
 IBGE SIDRA ─┤                                             keyed, available_at)
 Comex API ─┘                                                   │
                                                                v
                                              Gold (Parquet, wide + curve)
                                                                │
                              sql/marts/*.sql (DuckDB) <────────┘
                                        │
                ┌───────────────────────┼────────────────────────┐
                v                       v                        v
        features + nowcast      scenario engine          FastAPI + Streamlit
        (MLflow tracking)       (elasticities)           (5 dashboard tabs)
```

Airflow wraps each stage; every task calls the project CLI in `.venv`.
`macro_lab_weekly` runs verify → SGS → Focus → Silver(sgs, focus) →
Gold(focus_weekly). `macro_lab_monthly` runs SIDRA → Comex → Silver(sidra,
comex) → Gold(all) → DuckDB marts. Weekly does not rebuild the monthly panel;
monthly assumes the weekly Focus pipeline has run at least once.

## Components

| Layer | Choice | Why |
|---|---|---|
| Storage | local filesystem | no cloud budget, portable paths |
| Bronze/Silver | Delta Lake | safe reruns, time travel |
| Gold | Parquet | cheap scans for DuckDB/dashboard |
| Compute | Spark 4 local | realistic large-data path, cert alignment |
| Marts | DuckDB + SQL files | dbt discipline without dbt-spark friction |
| Orchestration | Airflow 2.10.5, LocalExecutor | common in Brazilian job market |
| Tracking | MLflow (Phase 4) | experiments + backtest comparisons |
| Serving | FastAPI + Streamlit | API contract + demo UI |
| Tests | pytest markers | fast offline loop, optional Spark suite |

## Memory budget (7 GB host)

| Process | Budget |
|---|---|
| Spark driver | ≤ 2 GB (`spark.driver.memory`) |
| Airflow scheduler + webserver | ~1 GB |
| DuckDB / Streamlit / FastAPI | ~1 GB combined |
| OS + editor | rest |

Heavy Spark stages run sequentially in the DAG; parallel tasks are limited to
light ingestion calls.

## Lakehouse layout (Phase 3)

```
data/bronze/
  _raw/<source>/<ingest_date>/<source>__<sha256>.json   # immutable evidence
  sgs_observations/ingest_date=YYYY-MM-DD/              # Delta
  focus_expectations/ingest_date=YYYY-MM-DD/
  sidra_observations/ingest_date=YYYY-MM-DD/
  comex_status/ingest_date=YYYY-MM-DD/
data/silver/                                            # Delta, overwritten
data/gold/                                              # Parquet + DuckDB db
  macro_monthly/, macro_quarterly/, focus_weekly/endpoint=*/,
  comex_snapshot/, macro_lab.duckdb
```

Rerun rule: Bronze archives by content hash and skips existing payloads.
Silver/Gold are rebuilt with overwrite; Bronze remains the audit trail.
Publication timing follows ADR-0006; Silver contract ADR-0008; Gold/marts
ADR-0009.

## Local directories

- `data/bronze/`, `data/silver/`, `data/gold/` — gitignored, rebuildable.
- `.venv/` — project runtime; `.venv-airflow/` — Airflow runtime.
- `.airflow/` — Airflow home (SQLite metadata, logs), gitignored.

## Known constraints

- Comex bulk-CSV host has an expired TLS certificate (ADR-0005); API is primary.
- SGS daily series require explicit windows ≤ 10 years.
- No MinIO/dbt/Dagster/streaming in this iteration (ADR-0001).
- Focus OData caps at 100k rows/request; ingestion pages at 50k (ADR-0007).
- SIDRA quarterly periods use `YYYYQQ` (`202504` = Q4), monthly use `YYYYMM`;
  Silver dispatches on catalogue frequency, not string length.
