# Glossary

Terms as used **in this project**, with where they show up.

| Term | Meaning | Where |
|---|---|---|
| **SGS** | BCB's time-series system; one numeric `code` per series, explicit date windows required for daily data. | `sources.py`, Phase 2 ingester |
| **Focus (Olinda)** | BCB survey of market expectations, published weekly; OData API. | `sources.py`, Phase 4 marts |
| **SIDRA** | IBGE's tabular API; aggregates + variables + localities. Brackets must be URL-encoded. | `sources.py`, Phase 2 |
| **Comex Stat** | Brazil's official foreign-trade statistics. MDIC API today; bulk CSVs are the historical alternative. | `sources.py`, Phase 2/5 |
| **release_date** | When a value became publicly known, as opposed to the period it describes. Needed to avoid look-ahead. | Phase 2 Silver |
| **point-in-time / as-of join** | Joining data using only what was known at a given publication date. | Phase 3–4 |
| **vintage** | A version of a dataset as it existed at a publication date. | Phase 4 backtest |
| **Bronze** | Raw, immutable, append-only landing data plus the original payload. | Phase 2 |
| **Silver** | Typed, deduplicated, keyed, conformed data. | Phase 3 |
| **Gold** | Analysis-ready aggregates/marts. | Phase 3 |
| **Delta Lake** | Table format adding transactions/time travel over Parquet; used for Bronze/Silver. | Phase 2 |
| **Parquet** | Columnar file format; used for Gold outputs. | Phase 3 |
| **DuckDB** | Embedded analytical SQL engine; runs mart SQL over Parquet. | Phase 3 |
| **mart** | A query-ready table for one analytical purpose (e.g., `macro_monthly`). | `sql/marts/` |
| **idempotency** | Rerunning a step produces the same result, not duplicates. | Phase 2 |
| **schema drift** | Upstream changes names/types/fields; detected by contract tests. | `verify.py` |
| **nowcast** | Estimate of a current/recent period before official data exists. | Phase 4 |
| **elasticity** | Sensitivity of one variable to another (used in shock scenarios). | Phase 5 |
| **DAG** | Directed acyclic graph of tasks; Airflow's unit of orchestration. | `dags/` |
| **LocalExecutor** | Airflow executor running tasks as local processes; no Celery/Redis. | ADR-0003 |
