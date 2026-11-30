from __future__ import annotations

from datetime import date, datetime, timezone

import pytest
from pyspark.sql import SparkSession

from macro_lab import bronze
from macro_lab.bronze import IngestBatch, write_batches
from macro_lab.spark import get_spark

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark():
    session = get_spark("test-bronze", master="local[1]")
    yield session
    session.stop()


def _comex_batch(digest_payload: bytes) -> IngestBatch:
    now = datetime(2026, 11, 23, 12, 0, tzinfo=timezone.utc)
    record = {
        "updated_date": date(2026, 11, 6),
        "year": 2026,
        "month": 10,
        "source": "mdic_comex",
        "payload_hash": bronze.payload_hash(digest_payload),
        "ingested_at": now,
        "ingest_date": now.date(),
    }
    return IngestBatch(
        source="mdic_comex",
        table="comex_status",
        payload=digest_payload,
        records=[record],
        ingest_date=now.date(),
    )


def test_write_batches_appends_once_per_payload(spark: SparkSession, tmp_path, monkeypatch):
    monkeypatch.setattr(bronze, "BRONZE_DIR", tmp_path)
    batch = _comex_batch(b'{"updated": "2026-11-06"}')

    first = write_batches(spark, [batch])
    second = write_batches(spark, [batch])

    assert first.written_rows == 1
    assert second.written_rows == 0
    assert second.skipped_batches == 1

    table = spark.read.format("delta").load(str(tmp_path / "comex_status"))
    assert table.count() == 1
    assert table.select("source").distinct().count() == 1


def test_different_payloads_append(spark: SparkSession, tmp_path, monkeypatch):
    monkeypatch.setattr(bronze, "BRONZE_DIR", tmp_path)

    write_batches(spark, [_comex_batch(b"payload-one")])
    write_batches(spark, [_comex_batch(b"payload-two")])

    assert spark.read.format("delta").load(str(tmp_path / "comex_status")).count() == 2
