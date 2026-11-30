"""Phase 2 DAGs: weekly macro expectations and monthly structural releases.

Each task shells out to the project CLI in `.venv`; Airflow only schedules and
retries. Overlap windows are deliberate: reruns are idempotent via payload
hashes, and a small lookback absorbs late publications.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_ROOT = Path(__file__).resolve().parents[1]
PROJECT_PYTHON = PROJECT_ROOT / ".venv" / "bin" / "python"
INGEST = f"{PROJECT_PYTHON} -m macro_lab.cli ingest"
SILVER = f"{PROJECT_PYTHON} -m macro_lab.cli silver"
GOLD = f"{PROJECT_PYTHON} -m macro_lab.cli gold"
MARTS = f"{PROJECT_PYTHON} -m macro_lab.cli marts"
VERIFY = f"{PROJECT_PYTHON} -m macro_lab.cli verify-sources"

DEFAULT_ARGS = {
    "owner": "macro-lab",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="macro_lab_weekly",
    description="Weekly BCB SGS and Focus ingestion",
    start_date=datetime(2026, 11, 1),
    schedule="@weekly",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args=DEFAULT_ARGS,
    tags=["macro-lab", "phase3", "weekly"],
) as weekly:
    verify_sources = BashOperator(task_id="verify_sources", bash_command=VERIFY)
    ingest_sgs = BashOperator(
        task_id="ingest_sgs",
        bash_command=f"{INGEST} sgs --since {{{{ macros.ds_add(ds, -45) }}}}",
    )
    ingest_focus = BashOperator(
        task_id="ingest_focus",
        bash_command=f"{INGEST} focus --since {{{{ macros.ds_add(ds, -45) }}}}",
    )
    build_silver = BashOperator(
        task_id="build_silver",
        bash_command=f"{SILVER} sgs focus",
    )
    build_gold = BashOperator(
        task_id="build_gold",
        bash_command=f"{GOLD} focus_weekly",
    )
    verify_sources >> ingest_sgs >> ingest_focus >> build_silver >> build_gold

with DAG(
    dag_id="macro_lab_monthly",
    description="Monthly IBGE SIDRA and Comex Stat ingestion",
    start_date=datetime(2026, 11, 1),
    schedule="0 6 1 * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args=DEFAULT_ARGS,
    tags=["macro-lab", "phase3", "monthly"],
) as monthly:
    ingest_sidra = BashOperator(
        task_id="ingest_sidra",
        bash_command=f"{INGEST} sidra --since {{{{ macros.ds_add(ds, -120) }}}}",
    )
    ingest_comex = BashOperator(
        task_id="ingest_comex",
        bash_command=f"{INGEST} comex --since {{{{ macros.ds_add(ds, -120) }}}}",
    )
    build_silver = BashOperator(
        task_id="build_silver",
        bash_command=f"{SILVER} sidra comex",
    )
    build_gold = BashOperator(
        task_id="build_gold",
        bash_command=f"{GOLD} all",
    )
    build_marts = BashOperator(task_id="build_marts", bash_command=MARTS)
    ingest_sidra >> ingest_comex >> build_silver >> build_gold >> build_marts
