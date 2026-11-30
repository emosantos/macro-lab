"""Bronze writing: immutable raw payloads plus append-only Delta tables.

Two rules keep reruns safe:
1. the raw response is archived with a content hash in its filename;
2. a parsed batch is appended only if its hash is not already in the table.

Business logic (typing refinements, deduplication, as-of joins) belongs in
Silver, not here.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Sequence

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from macro_lab.config import BRONZE_DIR
from macro_lab.ingest.schemas import BRONZE_SCHEMAS


@dataclass(frozen=True)
class IngestBatch:
    source: str
    table: str
    payload: bytes
    records: Sequence[dict[str, Any]]
    ingest_date: date
    extension: str = "json"


@dataclass
class IngestStats:
    batches: int = 0
    written_rows: int = 0
    skipped_batches: int = 0
    raw_files: list[Path] = field(default_factory=list)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def payload_hash(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def table_path(table: str) -> Path:
    return BRONZE_DIR / table


def archive_raw(source: str, payload: bytes, ingest_date: date, extension: str = "json") -> Path:
    directory = BRONZE_DIR / "_raw" / source / ingest_date.isoformat()
    directory.mkdir(parents=True, exist_ok=True)
    digest = payload_hash(payload)
    path = directory / f"{source}__{digest[:12]}.{extension}"
    if not path.exists():
        path.write_bytes(payload)
    return path


def has_payload(spark: SparkSession, table: str, digest: str) -> bool:
    path = table_path(table)
    if not DeltaTable.isDeltaTable(spark, str(path)):
        return False
    return (
        spark.read.format("delta")
        .load(str(path))
        .where(F.col("payload_hash") == digest)
        .limit(1)
        .count()
        > 0
    )


def write_bronze(spark: SparkSession, table: str, records: Sequence[dict[str, Any]]) -> int:
    if not records:
        return 0
    schema = BRONZE_SCHEMAS[table]
    df = spark.createDataFrame(list(records), schema=schema)
    (
        df.write.format("delta")
        .mode("append")
        .partitionBy("ingest_date")
        .save(str(table_path(table)))
    )
    return len(records)


def write_batches(spark: SparkSession, batches: Sequence[IngestBatch]) -> IngestStats:
    stats = IngestStats()
    for batch in batches:
        digest = payload_hash(batch.payload)
        stats.batches += 1
        raw = archive_raw(batch.source, batch.payload, batch.ingest_date, batch.extension)
        stats.raw_files.append(raw)
        if has_payload(spark, batch.table, digest):
            stats.skipped_batches += 1
            continue
        stats.written_rows += write_bronze(spark, batch.table, batch.records)
    return stats
