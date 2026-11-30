"""Explicit Bronze schemas.

Schema inference is convenient until one column is null for a whole payload;
then Spark writes an unusable ``void`` type and the next append breaks. These
schemas make the contract explicit and keep Delta appends stable.
"""

from __future__ import annotations

from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

SGS_SCHEMA = StructType(
    [
        StructField("series_code", IntegerType(), False),
        StructField("series_name", StringType(), False),
        StructField("frequency", StringType(), False),
        StructField("ref_date", DateType(), False),
        StructField("value", DoubleType(), True),
        StructField("source", StringType(), False),
        StructField("payload_hash", StringType(), False),
        StructField("ingested_at", TimestampType(), False),
        StructField("ingest_date", DateType(), False),
    ]
)

FOCUS_SCHEMA = StructType(
    [
        StructField("endpoint", StringType(), False),
        StructField("indicator", StringType(), True),
        StructField("detail", StringType(), True),
        StructField("reference", StringType(), True),
        StructField("survey_date", DateType(), True),
        StructField("median", DoubleType(), True),
        StructField("mean", DoubleType(), True),
        StructField("std_dev", DoubleType(), True),
        StructField("min_value", DoubleType(), True),
        StructField("max_value", DoubleType(), True),
        StructField("respondents", IntegerType(), True),
        StructField("base_calculation", IntegerType(), True),
        StructField("meeting", StringType(), True),
        StructField("smoothed", DoubleType(), True),
        StructField("source", StringType(), False),
        StructField("payload_hash", StringType(), False),
        StructField("ingested_at", TimestampType(), False),
        StructField("ingest_date", DateType(), False),
    ]
)

SIDRA_SCHEMA = StructType(
    [
        StructField("agregado", IntegerType(), False),
        StructField("variavel", IntegerType(), False),
        StructField("series_name", StringType(), False),
        StructField("unit", StringType(), False),
        StructField("classificacao_id", StringType(), True),
        StructField("categoria_id", StringType(), True),
        StructField("categoria_nome", StringType(), True),
        StructField("localidade_id", StringType(), True),
        StructField("localidade_nome", StringType(), True),
        StructField("period", StringType(), False),
        StructField("value", DoubleType(), True),
        StructField("source", StringType(), False),
        StructField("payload_hash", StringType(), False),
        StructField("ingested_at", TimestampType(), False),
        StructField("ingest_date", DateType(), False),
    ]
)

COMEX_SCHEMA = StructType(
    [
        StructField("updated_date", DateType(), True),
        StructField("year", IntegerType(), True),
        StructField("month", IntegerType(), True),
        StructField("source", StringType(), False),
        StructField("payload_hash", StringType(), False),
        StructField("ingested_at", TimestampType(), False),
        StructField("ingest_date", DateType(), False),
    ]
)

BRONZE_SCHEMAS: dict[str, StructType] = {
    "sgs_observations": SGS_SCHEMA,
    "focus_expectations": FOCUS_SCHEMA,
    "sidra_observations": SIDRA_SCHEMA,
    "comex_status": COMEX_SCHEMA,
}
