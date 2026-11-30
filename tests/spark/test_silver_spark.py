from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from macro_lab.ingest.schemas import COMEX_SCHEMA, FOCUS_SCHEMA, SGS_SCHEMA, SIDRA_SCHEMA
from macro_lab.silver import build_comex, build_focus, build_sgs, build_sidra
from macro_lab.spark import get_spark

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark():
    session = get_spark("test-silver", master="local[1]")
    yield session
    session.stop()


def _write(spark: SparkSession, path: Path, schema, rows: list[dict]) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    spark.createDataFrame(rows, schema=schema).write.format("delta").save(str(path))
    return path


def _sgs_row(code: int, ref: date, value: float, ingested: datetime, digest: str) -> dict:
    return {
        "series_code": code,
        "series_name": f"series-{code}",
        "frequency": "daily" if code == 1 else "monthly",
        "ref_date": ref,
        "value": value,
        "source": "bcb_sgs",
        "payload_hash": digest,
        "ingested_at": ingested,
        "ingest_date": ingested.date(),
    }


def test_sgs_keeps_latest_and_sets_reference_and_availability(spark, tmp_path):
    bronze = tmp_path / "bronze"
    silver = tmp_path / "silver"
    early = datetime(2026, 11, 20, 12, tzinfo=timezone.utc)
    late = datetime(2026, 11, 21, 12, tzinfo=timezone.utc)
    _write(
        spark,
        bronze / "sgs_observations",
        SGS_SCHEMA,
        [
            _sgs_row(433, date(2024, 1, 1), 0.42, early, "a"),
            _sgs_row(433, date(2024, 1, 1), 0.50, late, "b"),
            _sgs_row(1, date(2026, 11, 20), 5.20, early, "c"),
        ],
    )

    before, after = build_sgs(spark, bronze, silver)

    assert (before, after) == (3, 2)
    rows = {
        row.series_code: row
        for row in spark.read.format("delta").load(str(silver / "sgs_observations")).collect()
    }
    ipca = rows[433]
    assert ipca.value == 0.50
    assert ipca.reference_period_end == date(2024, 1, 31)
    assert ipca.publication_lag_days == 30
    assert ipca.available_at == date(2024, 1, 31) + timedelta(days=30)
    usd = rows[1]
    assert usd.reference_period_end == date(2026, 11, 20)
    assert usd.available_at == date(2026, 11, 21)


def test_sidra_parses_monthly_and_quarterly_periods(spark, tmp_path):
    bronze = tmp_path / "bronze"
    silver = tmp_path / "silver"
    early = datetime(2026, 11, 20, 12, tzinfo=timezone.utc)
    late = datetime(2026, 11, 21, 12, tzinfo=timezone.utc)

    def row(agregado: int, period: str, value: float, ingested: datetime, digest: str) -> dict:
        return {
            "agregado": agregado,
            "variavel": 63,
            "series_name": "test",
            "unit": "%",
            "classificacao_id": None,
            "categoria_id": None,
            "categoria_nome": None,
            "localidade_id": "1",
            "localidade_nome": "Brasil",
            "period": period,
            "value": value,
            "source": "ibge_sidra",
            "payload_hash": digest,
            "ingested_at": ingested,
            "ingest_date": ingested.date(),
        }

    _write(
        spark,
        bronze / "sidra_observations",
        SIDRA_SCHEMA,
        [
            row(1737, "202401", 0.42, early, "a"),
            row(1737, "202401", 0.50, late, "b"),
            row(5932, "202402", 1.10, early, "c"),
        ],
    )

    before, after = build_sidra(spark, bronze, silver)

    assert (before, after) == (3, 2)
    rows = {
        row.agregado: row
        for row in spark.read.format("delta").load(str(silver / "sidra_observations")).collect()
    }
    ipca = rows[1737]
    assert ipca.value == 0.50
    assert ipca.ref_date == date(2024, 1, 1)
    assert ipca.reference_period_end == date(2024, 1, 31)
    assert ipca.available_at == date(2024, 3, 1)
    gdp = rows[5932]
    assert gdp.ref_date == date(2024, 4, 1)
    assert gdp.reference_period_end == date(2024, 6, 30)
    assert gdp.available_at == date(2024, 8, 29)


def test_focus_dedupes_nullable_keys_and_derives_reference_year(spark, tmp_path):
    bronze = tmp_path / "bronze"
    silver = tmp_path / "silver"
    early = datetime(2026, 11, 20, 12, tzinfo=timezone.utc)
    late = datetime(2026, 11, 21, 12, tzinfo=timezone.utc)

    def row(endpoint: str, reference, meeting, base: int, median: float, ingested, digest):
        return {
            "endpoint": endpoint,
            "indicator": "IPCA" if endpoint != "ExpectativasMercadoSelic" else "Selic",
            "detail": None,
            "reference": reference,
            "survey_date": date(2026, 11, 20),
            "median": median,
            "mean": None,
            "std_dev": None,
            "min_value": None,
            "max_value": None,
            "respondents": 40,
            "base_calculation": base,
            "meeting": meeting,
            "smoothed": None,
            "source": "bcb_focus",
            "payload_hash": digest,
            "ingested_at": ingested,
            "ingest_date": ingested.date(),
        }

    annual = "ExpectativasMercadoAnuais"
    selic = "ExpectativasMercadoSelic"
    _write(
        spark,
        bronze / "focus_expectations",
        FOCUS_SCHEMA,
        [
            row(annual, "2027", None, 0, 4.5, early, "a"),
            row(annual, "2027", None, 0, 4.6, late, "b"),
            row(annual, "2027", None, 1, 4.7, late, "b"),
            row(selic, None, "R2/2025", 0, 10.5, early, "c"),
        ],
    )

    before, after = build_focus(spark, bronze, silver)

    assert (before, after) == (4, 3)
    rows = spark.read.format("delta").load(str(silver / "focus_expectations")).collect()
    annual_rows = [r for r in rows if r.endpoint == annual]
    assert len(annual_rows) == 2
    base_zero = [r for r in annual_rows if r.base_calculation == 0][0]
    assert base_zero.median == 4.6
    assert base_zero.reference_year == 2027
    assert base_zero.available_at == date(2026, 11, 20)
    assert base_zero.source_published_at == date(2026, 11, 20)
    selic_row = [r for r in rows if r.endpoint == selic][0]
    assert selic_row.reference_year == 2025


def test_comex_uses_ingestion_date_as_availability(spark, tmp_path):
    bronze = tmp_path / "bronze"
    silver = tmp_path / "silver"
    early = datetime(2026, 11, 20, 12, tzinfo=timezone.utc)
    late = datetime(2026, 11, 21, 12, tzinfo=timezone.utc)

    def row(year: int, month: int, ingested: datetime, digest: str) -> dict:
        return {
            "updated_date": date(2026, 11, 6),
            "year": year,
            "month": month,
            "source": "mdic_comex",
            "payload_hash": digest,
            "ingested_at": ingested,
            "ingest_date": ingested.date(),
        }

    _write(
        spark,
        bronze / "comex_status",
        COMEX_SCHEMA,
        [row(2026, 9, early, "a"), row(2026, 10, late, "b")],
    )

    before, after = build_comex(spark, bronze, silver)

    assert (before, after) == (2, 1)
    result = spark.read.format("delta").load(str(silver / "comex_status")).collect()[0]
    assert result.month == 10
    assert result.available_at == date(2026, 11, 21)
