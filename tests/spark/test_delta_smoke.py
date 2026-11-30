from __future__ import annotations

import pytest
from pyspark.sql import SparkSession

from macro_lab.spark import get_spark

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark():
    session = get_spark("test-delta-smoke", master="local[1]")
    yield session
    session.stop()


def test_delta_roundtrip(spark: SparkSession, tmp_path):
    path = str(tmp_path / "delta_table")
    spark.createDataFrame([(1, "a"), (2, "b")], "id int, label string").write.format(
        "delta"
    ).mode("overwrite").save(path)

    out = spark.read.format("delta").load(path)
    assert out.count() == 2
    assert {row.label for row in out.collect()} == {"a", "b"}


def test_delta_append_is_idempotent_with_merge(spark: SparkSession, tmp_path):
    path = str(tmp_path / "delta_merge")
    path = path.replace("\\", "/")
    spark.createDataFrame([(1, "a")], "id int, label string").write.format(
        "delta"
    ).mode("overwrite").save(path)

    from delta.tables import DeltaTable

    target = DeltaTable.forPath(spark, path)
    updates = spark.createDataFrame([(1, "a"), (2, "b")], "id int, label string")
    (
        target.alias("t")
        .merge(updates.alias("s"), "t.id = s.id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    assert spark.read.format("delta").load(path).count() == 2
