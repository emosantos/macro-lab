# ADR-0003 — Airflow 2.10.5 in a dedicated venv, LocalExecutor

- **Status:** accepted (2026-11-23)
- **Phase:** 1

## Context

The project needs an orchestrator from Phase 1. The workstation has 7 GB RAM,
Docker 29 with only legacy `docker-compose` 1.29, and no prior Airflow setup.
Running Spark, Postgres, an Airflow webserver, and a scheduler simultaneously is
memory-tight. The host Python is 3.12.

## Decision

- Install **Airflow 2.10.5** in `.venv-airflow`, separate from `.venv`, using the
  official 2.10.5 / Python 3.12 constraints file.
- Use `airflow standalone` with the default SQLite metadata database and
  `LocalExecutor`.
- DAG tasks are thin shell wrappers calling `.venv/bin/python -m macro_lab.cli ...`
  so business logic stays testable outside Airflow.
- Set `AIRFLOW_HOME=.airflow` and `dags_folder=dags` via the Makefile.

## Consequences

- No Postgres/Redis containers; startup is one command and memory stays low.
- SQLite + LocalExecutor is for local development only, not production.
- Two virtualenvs must be kept in sync conceptually: the DAG runs the project
  code from `.venv`, not from `.venv-airflow`.
- Airflow 2.10.5 is older than Airflow 3; DAG code here is intentionally simple
  and portable.
- `airflow standalone` spawns components via the `airflow` executable on `PATH`;
  the Makefile prepends `.venv-airflow/bin` (a bare absolute-path call fails).
- The API enables basic auth in addition to session auth so the VSCode
  extension and `curl` can query `http://localhost:8080/api/v1` as `admin`.

## Alternatives considered

- **Docker Compose Airflow:** closer to production, but heavier and blocked by
  the legacy compose plugin.
- **Airflow 3.x:** current, but the local standalone workflow changed; deferred
  until the pipeline is stable.
- **Dagster/Prefect:** Dagster rejected for learning cost (ADR-0001); Prefect
  not chosen because Airflow is more common in Brazilian job postings.
