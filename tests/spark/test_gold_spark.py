from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from macro_lab.gold import build_focus_weekly, build_macro_monthly
from macro_lab.spark import get_spark

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark():
    session = get_spark("test-gold", master="local[1]")
    yield session
    session.stop()


def _write(spark: SparkSession, path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    spark.createDataFrame(rows).write.format("delta").save(str(path))


def test_macro_monthly_joins_sources_and_uses_latest_availability(spark, tmp_path):
    silver = tmp_path / "silver"
    gold = tmp_path / "gold"
    sgs = [
        {
            "series_code": 433,
            "frequency": "monthly",
            "value": 0.5,
            "ref_date": date(2024, 1, 1),
            "available_at": date(2024, 2, 1),
        },
        {
            "series_code": 24364,
            "frequency": "monthly",
            "value": 1.2,
            "ref_date": date(2024, 1, 1),
            "available_at": date(2024, 3, 1),
        },
        {
            "series_code": 4189,
            "frequency": "monthly",
            "value": 11.75,
            "ref_date": date(2024, 1, 1),
            "available_at": date(2024, 2, 1),
        },
        {
            "series_code": 1,
            "frequency": "daily",
            "value": 5.0,
            "ref_date": date(2024, 1, 10),
            "available_at": date(2024, 1, 11),
        },
        {
            "series_code": 1,
            "frequency": "daily",
            "value": 5.2,
            "ref_date": date(2024, 1, 11),
            "available_at": date(2024, 1, 12),
        },
    ]
    sidra = [
        {
            "agregado": 8888,
            "period": "202401",
            "value": 95.0,
            "ref_date": date(2024, 1, 1),
            "available_at": date(2024, 2, 15),
        },
        {
            "agregado": 8880,
            "period": "202401",
            "value": 102.0,
            "ref_date": date(2024, 1, 1),
            "available_at": date(2024, 2, 10),
        },
    ]
    _write(spark, silver / "sgs_observations", sgs)
    _write(spark, silver / "sidra_observations", sidra)

    rows = build_macro_monthly(spark, silver, gold)

    assert rows == 1
    row = spark.read.parquet(str(gold / "macro_monthly")).collect()[0]
    assert row.month == date(2024, 1, 1)
    assert row.ipca == 0.5
    assert row.ibc_br == 1.2
    assert row.selic == 11.75
    assert round(row.usd_brl_avg, 2) == 5.1
    assert row.pim == 95.0
    assert row.pmc == 102.0
    assert row.available_at == date(2024, 3, 1)


def test_focus_weekly_keeps_latest_survey_per_week_and_key(spark, tmp_path):
    silver = tmp_path / "silver"
    gold = tmp_path / "gold"
    focus = [
        {
            "endpoint": "ExpectativasMercadoAnuais",
            "indicator": "IPCA",
            "detail": "all",
            "reference": "2027",
            "reference_year": 2027,
            "survey_date": date(2026, 11, 19),
            "meeting": "R1/2027",
            "base_calculation": 0,
            "median": 4.5,
            "mean": 4.5,
            "std_dev": 0.1,
            "min_value": 3.0,
            "max_value": 6.0,
            "respondents": 40,
            "smoothed": 4.5,
            "available_at": date(2026, 11, 19),
            "source": "bcb_focus",
        },
        {
            "endpoint": "ExpectativasMercadoAnuais",
            "indicator": "IPCA",
            "detail": "all",
            "reference": "2027",
            "reference_year": 2027,
            "survey_date": date(2026, 11, 20),
            "meeting": "R1/2027",
            "base_calculation": 0,
            "median": 4.6,
            "mean": 4.5,
            "std_dev": 0.1,
            "min_value": 3.0,
            "max_value": 6.0,
            "respondents": 41,
            "smoothed": 4.5,
            "available_at": date(2026, 11, 20),
            "source": "bcb_focus",
        },
        {
            "endpoint": "ExpectativasMercadoAnuais",
            "indicator": "IPCA",
            "detail": "all",
            "reference": "2027",
            "reference_year": 2027,
            "survey_date": date(2026, 11, 20),
            "meeting": "R1/2027",
            "base_calculation": 1,
            "median": 4.7,
            "mean": 4.5,
            "std_dev": 0.1,
            "min_value": 3.0,
            "max_value": 6.0,
            "respondents": 30,
            "smoothed": 4.5,
            "available_at": date(2026, 11, 20),
            "source": "bcb_focus",
        },
    ]
    _write(spark, silver / "focus_expectations", focus)

    rows = build_focus_weekly(spark, silver, gold)

    assert rows == 2
    result = spark.read.parquet(str(gold / "focus_weekly")).collect()
    base_zero = [r for r in result if r.base_calculation == 0][0]
    assert base_zero.survey_date == date(2026, 11, 20)
    assert base_zero.median == 4.6
    assert base_zero.week_start == date(2026, 11, 16)
