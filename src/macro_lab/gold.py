"""Gold tables: wide monthly macro panel and compact Focus weekly curve.

Gold is rebuilt from Silver on every run. Parquet is enough here because these
tables are read-only inputs for DuckDB and notebooks, and it keeps scans cheap.
"""

from __future__ import annotations

from pathlib import Path
from typing import Iterable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from macro_lab.config import GOLD_DIR, SILVER_DIR

GOLD_TABLES = ("macro_monthly", "macro_quarterly", "focus_weekly", "comex_snapshot")


def _read_silver(spark: SparkSession, table: str, silver_dir: Path) -> DataFrame:
    path = silver_dir / table
    try:
        return spark.read.format("delta").load(str(path))
    except Exception as exc:  # Spark's AnalysisException type varies by version
        raise FileNotFoundError(
            f"Silver table {table!r} not found at {path}; run `make silver` first"
        ) from exc


def _write_parquet(
    df: DataFrame, name: str, gold_dir: Path, partition_by: str | None = None
) -> None:
    writer = df.write.mode("overwrite")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.parquet(str(gold_dir / name))


def _max_non_null(columns: Iterable[str]) -> F.Column:
    """Latest availability among components; null only if all are null."""
    return F.array_max(F.array(*[F.col(column) for column in columns]))


def build_macro_monthly(
    spark: SparkSession,
    silver_dir: Path = SILVER_DIR,
    gold_dir: Path = GOLD_DIR,
) -> int:
    sgs = _read_silver(spark, "sgs_observations", silver_dir)
    sidra = _read_silver(spark, "sidra_observations", silver_dir)

    monthly = (
        sgs.where(F.lower(F.col("frequency")) == "monthly")
        .withColumn("month", F.date_trunc("month", F.col("ref_date")).cast("date"))
        .groupBy("month")
        .agg(
            F.max(F.when(F.col("series_code") == 433, F.col("value"))).alias("ipca"),
            F.max(F.when(F.col("series_code") == 433, F.col("available_at"))).alias(
                "ipca_available_at"
            ),
            F.max(F.when(F.col("series_code") == 24364, F.col("value"))).alias("ibc_br"),
            F.max(F.when(F.col("series_code") == 24364, F.col("available_at"))).alias(
                "ibc_br_available_at"
            ),
            F.max(F.when(F.col("series_code") == 4189, F.col("value"))).alias("selic"),
            F.max(F.when(F.col("series_code") == 4189, F.col("available_at"))).alias(
                "selic_available_at"
            ),
        )
    )

    usd = (
        sgs.where(F.col("series_code") == 1)
        .withColumn("month", F.date_trunc("month", F.col("ref_date")).cast("date"))
        .groupBy("month")
        .agg(
            F.avg("value").alias("usd_brl_avg"),
            F.max("available_at").alias("usd_available_at"),
        )
    )

    activity = (
        sidra.where(F.length(F.col("period")) == 6)
        .withColumn("month", F.col("ref_date"))
        .groupBy("month")
        .agg(
            F.max(F.when(F.col("agregado") == 8888, F.col("value"))).alias("pim"),
            F.max(F.when(F.col("agregado") == 8888, F.col("available_at"))).alias(
                "pim_available_at"
            ),
            F.max(F.when(F.col("agregado") == 8880, F.col("value"))).alias("pmc"),
            F.max(F.when(F.col("agregado") == 8880, F.col("available_at"))).alias(
                "pmc_available_at"
            ),
        )
    )

    result = (
        monthly.join(usd, "month", "full_outer")
        .join(activity, "month", "full_outer")
        .withColumn(
            "available_at",
            _max_non_null(
                [
                    "ipca_available_at",
                    "ibc_br_available_at",
                    "selic_available_at",
                    "usd_available_at",
                    "pim_available_at",
                    "pmc_available_at",
                ]
            ),
        )
        .select(
            "month",
            "ipca",
            "ibc_br",
            "selic",
            "usd_brl_avg",
            "pim",
            "pmc",
            "available_at",
        )
        .orderBy("month")
    )
    rows = result.count()
    _write_parquet(result, "macro_monthly", gold_dir)
    return rows


def build_macro_quarterly(
    spark: SparkSession,
    silver_dir: Path = SILVER_DIR,
    gold_dir: Path = GOLD_DIR,
) -> int:
    sidra = _read_silver(spark, "sidra_observations", silver_dir)
    result = (
        sidra.where(F.col("agregado") == 5932)
        .select(
            F.col("ref_date").alias("quarter"),
            F.col("value").alias("gdp_yoy"),
            "available_at",
        )
        .orderBy("quarter")
    )
    rows = result.count()
    _write_parquet(result, "macro_quarterly", gold_dir)
    return rows


def build_focus_weekly(
    spark: SparkSession,
    silver_dir: Path = SILVER_DIR,
    gold_dir: Path = GOLD_DIR,
) -> int:
    focus = _read_silver(spark, "focus_expectations", silver_dir)
    keys = [
        "endpoint",
        "indicator",
        "detail",
        "reference",
        "meeting",
        "base_calculation",
    ]
    window = Window.partitionBy(*keys, "week_start").orderBy(
        F.col("survey_date").desc()
    )
    result = (
        focus.withColumn(
            "week_start", F.date_trunc("week", F.col("survey_date")).cast("date")
        )
        .withColumn("_row_number", F.row_number().over(window))
        .where(F.col("_row_number") == 1)
        .drop("_row_number")
        .select(
            "week_start",
            "survey_date",
            "endpoint",
            "indicator",
            "detail",
            "reference",
            "reference_year",
            "meeting",
            "base_calculation",
            "median",
            "mean",
            "std_dev",
            "min_value",
            "max_value",
            "respondents",
            "smoothed",
            "available_at",
            "source",
        )
        .orderBy("week_start", "endpoint", "indicator")
    )
    rows = result.count()
    _write_parquet(result, "focus_weekly", gold_dir, partition_by="endpoint")
    return rows


def build_comex_snapshot(
    spark: SparkSession,
    silver_dir: Path = SILVER_DIR,
    gold_dir: Path = GOLD_DIR,
) -> int:
    comex = _read_silver(spark, "comex_status", silver_dir)
    rows = comex.count()
    _write_parquet(comex, "comex_snapshot", gold_dir)
    return rows


BUILDERS = {
    "macro_monthly": build_macro_monthly,
    "macro_quarterly": build_macro_quarterly,
    "focus_weekly": build_focus_weekly,
    "comex_snapshot": build_comex_snapshot,
}


def build_gold(
    spark: SparkSession,
    tables: Iterable[str] = GOLD_TABLES,
    silver_dir: Path = SILVER_DIR,
    gold_dir: Path = GOLD_DIR,
) -> dict[str, int]:
    """Rebuild Gold tables and return ``{name: rows}``."""
    selected = list(tables)
    if "all" in selected:
        selected = list(BUILDERS)
    stats: dict[str, int] = {}
    for name in selected:
        if name not in BUILDERS:
            raise ValueError(f"unknown Gold table {name!r}; choose from {sorted(BUILDERS)}")
        stats[name] = BUILDERS[name](spark, silver_dir, gold_dir)
    return stats
