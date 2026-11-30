# Curriculum — Brazil Macro & Trade Nowcasting Lab

A learning-first roadmap. Each phase lists the concepts you should be able to
explain, the deliverable, and a checkpoint. "You are here" is kept current.

## Status

| Phase | Focus | Status |
|---|---|---|
| 1 | Scaffold, source verification, Airflow skeleton | **done** |
| 2 | Ingestion + Bronze (raw, immutable) | **done** |
| 3 | Silver + Gold + DuckDB marts | **done** |
| 4 | Features, nowcast, backtest, Focus layer | not started |
| 5 | Trade shock scenario engine | not started |
| 6 | Serving (FastAPI + Streamlit) | not started |
| 7 | CI, docs, polish | not started |

---

## Phase 1 — Scaffold & source verification (done)

**Concepts**
- Why a source catalogue beats scattered URLs: one identifier, one place.
- API etiquette: explicit date windows, retries with backoff, user agent.
- Schema contracts: verify payload *shape* before building on it.
- TLS reality: certificates expire upstream; detect and report, never silently disable checks.
- Airflow basics: DAG, operator, task, `standalone`, `LocalExecutor`.

**You should be able to explain**
- Why SGS daily series reject windows wider than 10 years.
- Difference between a hard failure and a warning in `verify-sources`.
- Why the bulk-CSV host is probed but the MDIC API is authoritative today.
- What `make airflow-dagcheck` proves (and what it does not).

**Deliverable**
- `src/macro_lab/{config,sources,verify,cli}.py`, `scripts/verify_sources.py`.
- `dags/macro_lab_dag.py` (verification task only).
- Unit tests with no network access.

**Checkpoint**
1. Which sources fail closed vs. warn?
2. What would break first if BCB renamed a field?
3. Why keep `release_date` in mind already in Phase 1?

---

## Phase 2 — Ingestion & Bronze (done)

**Concepts**: idempotency, raw-payload archiving, Delta write modes, partitioning, schema evolution, mocked HTTP tests.

**You should be able to explain**: why Bronze never applies business logic; what makes a rerun safe; `event_date` vs `release_date`.

**Deliverable**: four ingesters writing partitioned Delta Bronze tables + payload archive.

**Checkpoint**: rerun the same day twice — row counts must not double.

---

## Phase 2 results

- 3.09M Bronze rows ingested (Focus dominates); 653 MB raw + Delta.
- Idempotent reruns proven by payload hash (16/16 skipped on a repeat window).
- Verifier now rejects unpublished placeholders and validates SIDRA categories.

## Phase 3 — Silver, Gold & DuckDB marts  ← you are here (done)

**Concepts**: typing/casting, deduplication keys, as-of joins, reconciliation,
star-ish marts, SQL model dependency order.

**Deliverable**: Silver Delta tables, Gold Parquet, DuckDB marts with
reconciliation tests.

### Phase 3 results

- Silver: SGS 6,859 rows, Focus 2,811,983, SIDRA 950, Comex 1. Dedupe keys and
  `available_at` documented in ADR-0008.
- Gold: `macro_monthly` 287 months, `macro_quarterly` 94 quarters,
  `focus_weekly` 590,399 rows, `comex_snapshot` 1.
- DuckDB: `mart_macro_monthly`, `mart_macro_quarterly`, `mart_focus_latest`
  (6,260 latest Focus keys) plus `mart_data_quality`; reconciliation enforces
  unique months/keys and non-null availability.
- Bug caught by inspection: SIDRA quarterly periods are `YYYYQQ` (202504 = Q4),
  not `YYYYMM`; the parser now decides by catalogue frequency, with a regression
  test.
- Tests: 55 unit, 10 Spark.

### Checkpoint

1. Why does Silver overwrite instead of append?
2. Why is `available_at` not equal to `ingested_at` for SGS/SIDRA?
3. Why does Gold use a conservative max-availability on the monthly panel?

---

## Phase 4 — Features, nowcast & Focus layer  ← next

**Concepts**: publication lags, expanding-window backtests, baselines, leakage tests, MLflow runs, expectation surprises.

**Deliverable**: feature table, nowcast model + backtest report, Focus marts.

---

## Phase 5 — Scenario engine

**Concepts**: elasticity assumptions, scenario grids, monotonicity tests, sensitivity analysis.

**Deliverable**: documented shock engine + tests.

---

## Phase 6 — Serving

**Concepts**: API contracts, smoke tests, dashboard IA (Nowcast/Backtest/Focus/Scenario/Health).

**Deliverable**: FastAPI endpoints + Streamlit app.

---

## Phase 7 — CI & polish

**Concepts**: CI caching, matrix vs. single job, reproducible local runs.

**Deliverable**: Actions workflow, architecture diagram, data dictionary, README with results.
