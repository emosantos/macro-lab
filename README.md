# Macro Lab — Brazil Macro & Trade Nowcasting

A local-first data platform and nowcasting lab for the Brazilian economy. It
ingests public macro and expectations data, builds a Spark/Delta lakehouse, and
exposes analysis-ready DuckDB marts — all runnable on a laptop without cloud
services.

**Status:** Phases 1–3 complete. Ingestion, Bronze/Silver/Gold, DuckDB marts,
Airflow orchestration, tests and ADRs are in place. Features, nowcasting,
MLflow, scenarios and serving are next.

## What it does

- Ingests **BCB SGS**, **BCB Focus (Olinda)**, **IBGE SIDRA** and **MDIC Comex**
  with explicit schemas, retries, and publication-aware timing.
- Keeps an immutable raw-payload archive and append-only **Delta Bronze** tables;
  reruns are idempotent via payload hashes.
- Rebuilds **Silver** as a typed, deduplicated current view with `available_at`
  dates, so backtests do not silently use future information.
- Publishes **Gold Parquet** tables: a monthly macro panel, quarterly GDP, and a
  compact weekly Focus curve.
- Builds **DuckDB marts** from numbered SQL models with reconciliation checks.
- Orchestrates the pipeline with **Airflow** DAGs that call the project CLI.

## Architecture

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
                                        v
                              mart_macro_monthly
                              mart_macro_quarterly
                              mart_focus_latest
```

## Stack

| Layer | Choice |
|---|---|
| Compute | Spark 4 + Delta Lake |
| Silver | Delta Lake |
| Gold | Parquet |
| SQL marts | DuckDB, dbt-style numbered models |
| Orchestration | Airflow 2.10 (LocalExecutor, SQLite) |
| Tests | pytest (`not spark` and `spark` markers) |
| Packaging | `pyproject.toml`, editable install, Makefile |

Python 3.12 is required. The Spark tests need a compatible JDK.

## Quickstart

```bash
make setup          # create .venv and install the package
make verify         # hit live sources and validate schemas
make ingest         # Bronze since 2003 (or pass SINCE=YYYY-MM-DD)
make silver         # build typed, deduplicated Silver tables
make gold           # build Gold Parquet tables
make marts          # build DuckDB marts and run reconciliation
```

Inspect results:

```bash
.venv/bin/python -c "import duckdb; print(duckdb.connect('data/gold/macro_lab.duckdb').sql('select * from mart_data_quality').df())"
```

### Airflow

```bash
make airflow-setup
make airflow        # webserver + scheduler on http://localhost:8080
```

Credentials for the standalone webserver are in
`.airflow/standalone_admin_password.txt`. The DAGs are paused by default.

- `macro_lab_weekly`: verify → SGS → Focus → Silver → Gold (`focus_weekly`)
- `macro_lab_monthly`: SIDRA → Comex → Silver → Gold (all) → DuckDB marts

## Data sources

| Source | Series / endpoint | Frequency |
|---|---|---|
| BCB SGS | IBC-Br (24364), IPCA (433), Selic (4189), USD/BRL (1) | monthly / daily |
| BCB Focus | annual, quarterly, monthly, 12-month and Selic expectations | weekly |
| IBGE SIDRA | IPCA, PIM-PF, PMC, quarterly GDP | monthly / quarterly |
| MDIC Comex | update status in Phase 3; flow data planned | monthly |

Publication timing is documented in
[ADR-0006](docs/decisions/ADR-0006-publication-lags.md): only Focus exposes a
true survey/publication timestamp. For SGS and SIDRA, `available_at` uses
explicit assumed lags, so historical results are honest about their assumptions.

## Results (Phase 3)

| Table | Rows |
|---|---:|
| Silver `sgs_observations` | 6,859 |
| Silver `focus_expectations` | 2,811,983 |
| Silver `sidra_observations` | 950 |
| Gold `macro_monthly` | 287 |
| Gold `macro_quarterly` | 94 |
| Gold `focus_weekly` | 590,399 |
| DuckDB `mart_focus_latest` | 6,260 |

A bug caught by data inspection is documented in the ADRs: SIDRA quarterly
periods are `YYYYQQ` (`202504` = Q4), not `YYYYMM`.

## Repository layout

```
src/macro_lab/       ingest adapters, Bronze/Silver/Gold, marts, CLI
dags/                Airflow DAGs
sql/marts/           DuckDB SQL models (numbered)
tests/unit/          fast, network-free tests
tests/spark/         local Spark/Delta integration tests
docs/decisions/      ADRs (stack, timing, contracts)
docs/learning/       curriculum and glossary
data/                local lakehouse (gitignored)
```

## Design decisions

- [ADR-0001](docs/decisions/ADR-0001-lean-local-stack.md) — lean local stack
- [ADR-0005](docs/decisions/ADR-0005-comex-source.md) — Comex source trade-offs
- [ADR-0006](docs/decisions/ADR-0006-publication-lags.md) — publication lags
- [ADR-0007](docs/decisions/ADR-0007-bronze-contract.md) — Bronze contract
- [ADR-0008](docs/decisions/ADR-0008-silver-contract.md) — Silver dedupe/timing
- [ADR-0009](docs/decisions/ADR-0009-gold-and-marts.md) — Gold and DuckDB marts

## Tests

```bash
make test        # 55 unit tests, no network, no Spark
make test-spark  # 10 Spark/Delta integration tests
```

JUnit XML and logs are written to `reports/` (gitignored).

## Roadmap

- **Phase 4:** feature engineering, nowcast baseline, leakage-safe backtests,
  MLflow tracking, Focus expectation surprises.
- **Phase 5:** trade-shock scenario engine with elasticity assumptions.
- **Phase 6:** FastAPI + Streamlit serving layer.
- **Phase 7:** CI, documentation polish, public results.

## Data policy

No raw data, credentials, local Airflow state, or personal notes are committed.
`data/` is reproducible from public APIs with `make ingest`. See `.gitignore`.
