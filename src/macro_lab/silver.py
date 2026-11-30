"""Silver transforms: dedupe Bronze to one typed row per observation.

Bronze is append-only evidence; Silver is a rebuilding-friendly current view.
The two rules that matter here are (1) a deterministic dedupe window and
(2) an explicit ``available_at`` date, because reference periods and publication
dates are not the same thing (ADR-0006, ADR-0008).
"""

from __future__ import annotations

from pathlib import Path
from typing import Iterable, Mapping, Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from macro_lab.config import (
    BRONZE_DIR,
    SGS_PUBLICATION_LAGS,
    SIDRA_PUBLICATION_LAGS,
    SILVER_DIR,
)
from macro_lab.sources import SIDRA_SERIES

SGS_KEYS = ["series_code", "ref_date"]
FOCUS_KEYS = [
    "endpoint",
    "indicator",
    "detail",
    "reference",
    "survey_date",
    "meeting",
    "base_calculation",
]
SIDRA_KEYS = [
    "agregado",
    "variavel",
    "classificacao_id",
    "categoria_id",
    "localidade_id",
    "period",
]
COMEX_KEYS = ["updated_date"]


def latest_by_key(df: DataFrame, keys: Sequence[str]) -> DataFrame:
    """Keep the newest ingestion for each natural key.

    ``payload_hash`` is the tie-breaker so reruns of the same data are stable
    even when timestamps collide.
    """
    window = Window.partitionBy(*keys).orderBy(
        F.col("ingested_at").desc_nulls_last(),
        F.col("payload_hash").desc_nulls_last(),
    )
    return (
        df.withColumn("_row_number", F.row_number().over(window))
        .where(F.col("_row_number") == 1)
        .drop("_row_number")
    )


def _lag_expression(column: str, mapping: Mapping[int, int]) -> F.Column:
    expression = None
    for key, lag in mapping.items():
        condition = F.col(column) == key
        expression = F.when(condition, lag) if expression is None else expression.when(
            condition, lag
        )
    return expression.otherwise(F.lit(None).cast("int"))


def _require_complete(df: DataFrame, columns: Sequence[str], table: str) -> None:
    condition = None
    for column in columns:
        nulls = F.col(column).isNull()
        condition = nulls if condition is None else condition | nulls
    sample = df.where(condition).limit(5).collect()
    if sample:
        raise ValueError(
            f"{table}: nulls in required Silver columns {list(columns)}; "
            f"first bad rows: {[row.asDict() for row in sample]}"
        )


def _read_bronze(spark: SparkSession, table: str, bronze_dir: Path) -> DataFrame:
    path = bronze_dir / table
    try:
        return spark.read.format("delta").load(str(path))
    except Exception as exc:  # Spark's AnalysisException type varies by version
        raise FileNotFoundError(
            f"Bronze table {table!r} not found at {path}; run `make ingest` first"
        ) from exc


def _write_silver(df: DataFrame, table: str, silver_dir: Path) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(silver_dir / table))
    )


def build_sgs(
    spark: SparkSession,
    bronze_dir: Path = BRONZE_DIR,
    silver_dir: Path = SILVER_DIR,
) -> tuple[int, int]:
    source = _read_bronze(spark, "sgs_observations", bronze_dir)
    before = source.count()
    lag = _lag_expression("series_code", SGS_PUBLICATION_LAGS)
    reference_end = F.when(
        F.lower(F.col("frequency")) == "daily", F.col("ref_date")
    ).otherwise(F.last_day(F.col("ref_date")))
    result = (
        source.transform(latest_by_key, SGS_KEYS)
        .withColumn("reference_period_end", reference_end)
        .withColumn("publication_lag_days", lag)
        .withColumn("available_at", F.date_add("reference_period_end", "publication_lag_days"))
        .withColumn("source_published_at", F.lit(None).cast("date"))
        .select(
            "series_code",
            "series_name",
            "frequency",
            "ref_date",
            "reference_period_end",
            "value",
            "available_at",
            "publication_lag_days",
            "source_published_at",
            "source",
            "payload_hash",
            "ingested_at",
            "ingest_date",
        )
    )
    _require_complete(result, ["available_at"], "sgs_observations")
    after = result.count()
    _write_silver(result, "sgs_observations", silver_dir)
    return before, after


def build_focus(
    spark: SparkSession,
    bronze_dir: Path = BRONZE_DIR,
    silver_dir: Path = SILVER_DIR,
) -> tuple[int, int]:
    source = _read_bronze(spark, "focus_expectations", bronze_dir)
    before = source.count()
    reference_year = F.coalesce(
        F.regexp_extract("reference", r"(\d{4})", 1).cast("int"),
        F.regexp_extract("meeting", r"(\d{4})", 1).cast("int"),
    )
    result = (
        source.transform(latest_by_key, FOCUS_KEYS)
        .withColumn("reference_year", reference_year)
        .withColumn("source_published_at", F.col("survey_date"))
        .withColumn("available_at", F.col("survey_date"))
        .select(
            "endpoint",
            "indicator",
            "detail",
            "reference",
            "reference_year",
            "survey_date",
            "median",
            "mean",
            "std_dev",
            "min_value",
            "max_value",
            "respondents",
            "base_calculation",
            "meeting",
            "smoothed",
            "source_published_at",
            "available_at",
            "source",
            "payload_hash",
            "ingested_at",
            "ingest_date",
        )
    )
    _require_complete(result, ["available_at"], "focus_expectations")
    after = result.count()
    _write_silver(result, "focus_expectations", silver_dir)
    return before, after


def build_sidra(
    spark: SparkSession,
    bronze_dir: Path = BRONZE_DIR,
    silver_dir: Path = SILVER_DIR,
) -> tuple[int, int]:
    source = _read_bronze(spark, "sidra_observations", bronze_dir)
    before = source.count()
    quarterly_agregados = sorted(
        series.agregado for series in SIDRA_SERIES if series.frequency == "quarterly"
    )
    is_quarterly = F.col("agregado").isin(quarterly_agregados)
    month_start = F.to_date(F.concat(F.col("period"), F.lit("01")), "yyyyMMdd")
    # SIDRA quarterly periods are YYYYQQ (202501..202504 = Q1..Q4), not YYYYMM.
    quarter_number = F.substring(F.col("period"), 5, 2).cast("int")
    quarter_start = F.make_date(
        F.substring(F.col("period"), 1, 4).cast("int"),
        (quarter_number - 1) * 3 + 1,
        F.lit(1),
    )
    period_start = (
        F.when(is_quarterly, quarter_start)
        .when(~is_quarterly, month_start)
        .otherwise(F.lit(None).cast("date"))
    )
    period_end = (
        F.when(is_quarterly, F.last_day(F.add_months(period_start, 2)))
        .when(~is_quarterly, F.last_day(period_start))
        .otherwise(F.lit(None).cast("date"))
    )
    lag = _lag_expression("agregado", SIDRA_PUBLICATION_LAGS)
    result = (
        source.transform(latest_by_key, SIDRA_KEYS)
        .withColumn("ref_date", period_start)
        .withColumn("reference_period_end", period_end)
        .withColumn("publication_lag_days", lag)
        .withColumn("available_at", F.date_add("reference_period_end", "publication_lag_days"))
        .withColumn("source_published_at", F.lit(None).cast("date"))
        .select(
            "agregado",
            "variavel",
            "series_name",
            "unit",
            "classificacao_id",
            "categoria_id",
            "categoria_nome",
            "localidade_id",
            "localidade_nome",
            "period",
            "ref_date",
            "reference_period_end",
            "value",
            "available_at",
            "publication_lag_days",
            "source_published_at",
            "source",
            "payload_hash",
            "ingested_at",
            "ingest_date",
        )
    )
    _require_complete(
        result, ["ref_date", "reference_period_end", "available_at"], "sidra_observations"
    )
    after = result.count()
    _write_silver(result, "sidra_observations", silver_dir)
    return before, after


def build_comex(
    spark: SparkSession,
    bronze_dir: Path = BRONZE_DIR,
    silver_dir: Path = SILVER_DIR,
) -> tuple[int, int]:
    source = _read_bronze(spark, "comex_status", bronze_dir)
    before = source.count()
    result = (
        source.transform(latest_by_key, COMEX_KEYS)
        .withColumn("source_published_at", F.lit(None).cast("date"))
        .withColumn("available_at", F.to_date(F.col("ingested_at")))
        .select(
            "updated_date",
            "year",
            "month",
            "source_published_at",
            "available_at",
            "source",
            "payload_hash",
            "ingested_at",
            "ingest_date",
        )
    )
    after = result.count()
    _write_silver(result, "comex_status", silver_dir)
    return before, after


BUILDERS = {
    "sgs": build_sgs,
    "focus": build_focus,
    "sidra": build_sidra,
    "comex": build_comex,
}


def build_silver(
    spark: SparkSession,
    tables: Iterable[str] = ("sgs", "focus", "sidra", "comex"),
    bronze_dir: Path = BRONZE_DIR,
    silver_dir: Path = SILVER_DIR,
) -> dict[str, tuple[int, int]]:
    """Rebuild Silver tables and return ``{name: (bronze_rows, silver_rows)}``."""
    selected = list(tables)
    if "all" in selected:
        selected = list(BUILDERS)
    stats: dict[str, tuple[int, int]] = {}
    for name in selected:
        if name not in BUILDERS:
            raise ValueError(f"unknown Silver table {name!r}; choose from {sorted(BUILDERS)}")
        stats[name] = BUILDERS[name](spark, bronze_dir, silver_dir)
    return stats
