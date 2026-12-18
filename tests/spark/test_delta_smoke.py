"""Prueba mínima de que Spark + Delta funcionan en el contenedor, sin red."""
from importlib.metadata import version

import pytest

pytestmark = pytest.mark.spark

SCHEMA = "short_name string, capacity int"


def test_runtime_versions_match_pins(spark):
    assert spark.version == version("pyspark") == "4.1.1"
    assert version("delta-spark") == "4.3.1"
    java = spark.sparkContext._jvm.java.lang.System.getProperty("java.version")
    assert java.startswith("21.")


def test_delta_write_merge_history_and_time_travel(spark, tmp_path):
    from delta.tables import DeltaTable

    path = str(tmp_path / "dim_station")
    initial = [("001", 10), ("271-272", 74)]
    spark.createDataFrame(initial, SCHEMA).write.format("delta").save(path)

    updates = spark.createDataFrame([("001", 12), ("710", 39)], SCHEMA)
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(updates.alias("u"), "t.short_name = u.short_name")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    current = spark.read.format("delta").load(path).collect()
    assert {r.short_name: r.capacity for r in current} == {"001": 12, "271-272": 74, "710": 39}

    # DESCRIBE HISTORY es SQL de Delta: confirma que la extensión de la sesión está activa.
    history = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").orderBy("version").collect()
    assert [(h.version, h.operation) for h in history] == [(0, "WRITE"), (1, "MERGE")]

    v0 = spark.read.format("delta").option("versionAsOf", 0).load(path).collect()
    assert {r.short_name: r.capacity for r in v0} == dict(initial)
