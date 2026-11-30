SHELL := /bin/bash
PY := .venv/bin/python
PIP := .venv/bin/pip
AIRFLOW_HOME := $(CURDIR)/.airflow
AIRFLOW := .venv-airflow/bin/airflow
SINCE ?= 2003-01-01
TABLES ?= all
GOLD_TABLES ?= all
export AIRFLOW_HOME
export AIRFLOW__CORE__DAGS_FOLDER := $(CURDIR)/dags
export AIRFLOW__CORE__LOAD_EXAMPLES := False
export AIRFLOW__API__AUTH_BACKENDS := airflow.api.auth.backend.basic_auth,airflow.api.auth.backend.session

.PHONY: help setup install verify test test-spark test-report \
        ingest ingest-sgs ingest-focus ingest-sidra ingest-comex silver gold marts \
        airflow-setup airflow-dagcheck airflow

help:
	@echo "setup            create main venv and install package (editable + dev)"
	@echo "verify           hit live sources and validate schemas"
	@echo "test             unit tests (no network, no spark) + reports/junit.xml"
	@echo "test-spark       local spark/delta integration tests"
	@echo "ingest           ingest all sources since \$$SINCE (default 2003-01-01)"
	@echo "silver           rebuild Silver from Bronze (TABLES=all|sgs|focus|sidra|comex)"
	@echo "gold             rebuild Gold Parquet (GOLD_TABLES=all|macro_monthly|...)"
	@echo "marts            build DuckDB marts from Gold"
	@echo "airflow-setup    create airflow venv and initialise local metadata db"
	@echo "airflow-dagcheck import-check the DAGs without running them"
	@echo "airflow          run Airflow standalone (webserver + scheduler)"

.venv/bin/python:
	python3 -m venv .venv
	$(PIP) install --upgrade pip
	$(PIP) install -e ".[dev]"

setup: .venv/bin/python

install: setup
	$(PIP) install -e ".[dev]"

reports:
	mkdir -p reports

verify: setup
	$(PY) -m macro_lab.cli verify-sources

test: setup reports
	set -o pipefail; $(PY) -m pytest -m "not spark" -q --junitxml=reports/junit.xml \
		2>&1 | tee reports/test.log

test-spark: setup reports
	set -o pipefail; $(PY) -m pytest -m spark -q --junitxml=reports/junit-spark.xml \
		2>&1 | tee reports/test-spark.log

ingest: setup
	$(PY) -m macro_lab.cli ingest all --since $(SINCE)

ingest-sgs: setup
	$(PY) -m macro_lab.cli ingest sgs --since $(SINCE)

ingest-focus: setup
	$(PY) -m macro_lab.cli ingest focus --since $(SINCE)

ingest-sidra: setup
	$(PY) -m macro_lab.cli ingest sidra --since $(SINCE)

ingest-comex: setup
	$(PY) -m macro_lab.cli ingest comex --since $(SINCE)

silver: setup
	$(PY) -m macro_lab.cli silver $(TABLES)

gold: setup
	$(PY) -m macro_lab.cli gold $(GOLD_TABLES)

marts: setup
	$(PY) -m macro_lab.cli marts

.venv-airflow/bin/airflow:
	python3 -m venv .venv-airflow
	.venv-airflow/bin/pip install --upgrade pip
	.venv-airflow/bin/pip install "apache-airflow==2.10.5" \
		--constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt"

airflow-setup: .venv-airflow/bin/airflow
	$(AIRFLOW) db migrate

airflow-dagcheck: .venv-airflow/bin/airflow
	$(AIRFLOW) dags list-import-errors

airflow: airflow-setup
	PATH="$(CURDIR)/.venv-airflow/bin:$$PATH" $(AIRFLOW) standalone
