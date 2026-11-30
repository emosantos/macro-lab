from __future__ import annotations

from datetime import date

import duckdb
import pandas as pd
import pytest

from macro_lab.config import SQL_MARTS_DIR
from macro_lab.marts import build_marts, reconcile


def _write_gold(tmp_path):
    gold = tmp_path / "gold"
    (gold / "macro_monthly").mkdir(parents=True)
    (gold / "macro_quarterly").mkdir(parents=True)
    (gold / "comex_snapshot").mkdir(parents=True)
    (gold / "focus_weekly" / "endpoint=ExpectativasMercadoAnuais").mkdir(parents=True)

    pd.DataFrame(
        [
            {
                "month": date(2024, 1, 1),
                "ipca": 0.42,
                "ibc_br": 1.1,
                "selic": 11.75,
                "usd_brl_avg": 5.1,
                "pim": 95.0,
                "pmc": 102.0,
                "available_at": date(2024, 3, 1),
            }
        ]
    ).to_parquet(gold / "macro_monthly" / "part.parquet")
    pd.DataFrame(
        [
            {
                "quarter": date(2024, 1, 1),
                "gdp_yoy": 2.5,
                "available_at": date(2024, 6, 1),
            }
        ]
    ).to_parquet(gold / "macro_quarterly" / "part.parquet")
    pd.DataFrame([{"updated_date": date(2026, 11, 6), "year": 2026, "month": 10}]).to_parquet(
        gold / "comex_snapshot" / "part.parquet"
    )

    base = {
        "endpoint": "ExpectativasMercadoAnuais",
        "indicator": "IPCA",
        "detail": None,
        "reference": "2027",
        "reference_year": 2027,
        "meeting": None,
        "base_calculation": 0,
        "mean": None,
        "std_dev": None,
        "min_value": None,
        "max_value": None,
        "respondents": 40,
        "smoothed": None,
        "source": "bcb_focus",
    }
    pd.DataFrame(
        [
            {
                **base,
                "week_start": date(2026, 11, 16),
                "survey_date": date(2026, 11, 19),
                "median": 4.5,
                "available_at": date(2026, 11, 19),
            },
            {
                **base,
                "week_start": date(2026, 11, 23),
                "survey_date": date(2026, 11, 26),
                "median": 4.6,
                "available_at": date(2026, 11, 26),
            },
        ]
    ).to_parquet(
        gold / "focus_weekly" / "endpoint=ExpectativasMercadoAnuais" / "part.parquet"
    )
    return gold


def test_marts_build_and_reconcile(tmp_path):
    gold = _write_gold(tmp_path)
    db = tmp_path / "marts.duckdb"

    counts = build_marts(gold_dir=gold, db_path=db, sql_dir=SQL_MARTS_DIR)

    assert counts["mart_macro_monthly"] == 1
    assert counts["mart_macro_quarterly"] == 1
    assert counts["mart_focus_latest"] == 1

    connection = duckdb.connect(str(db), read_only=True)
    try:
        month_end = connection.execute(
            "SELECT month_end FROM mart_macro_monthly"
        ).fetchone()[0]
        assert month_end == date(2024, 1, 31)
        median = connection.execute(
            "SELECT median FROM mart_focus_latest"
        ).fetchone()[0]
        assert median == 4.6
        quality_rows = connection.execute(
            "SELECT count(*) FROM mart_data_quality"
        ).fetchone()[0]
        assert quality_rows == 3
    finally:
        connection.close()


def test_reconcile_rejects_duplicate_month(tmp_path):
    gold = _write_gold(tmp_path)
    db = tmp_path / "marts.duckdb"
    build_marts(gold_dir=gold, db_path=db, sql_dir=SQL_MARTS_DIR)

    connection = duckdb.connect(str(db))
    try:
        connection.execute(
            "INSERT INTO mart_macro_monthly SELECT * FROM mart_macro_monthly LIMIT 1"
        )
        with pytest.raises(ValueError, match="duplicated months"):
            reconcile(connection)
    finally:
        connection.close()
