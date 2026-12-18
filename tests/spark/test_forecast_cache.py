"""Regresiones de la reutilización del pronóstico, con Delta local y sin red."""
import json

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from pyspark.sql import functions as F  # noqa: E402

from spark_jobs import forecast_cache as cache  # noqa: E402
from spark_jobs.gold import gold_path  # noqa: E402

pytestmark = pytest.mark.spark
TABLES = ("forecast_next", "forecast_metrics")
SUMMARY = {"run_at": "2026-11-12T00:00:00+00:00", "next": ["2026-11-01", "2026-12-12"],
           "model_seconds": {"day/arima": 10.0}, "failed_forecasts": {}}


def test_signature_handles_rewrites_corrections_and_parameters(spark, monkeypatch):
    data = spark.createDataFrame([("A", 1.0, True), ("B", 2.0, False)],
                                 "station string, value double, complete boolean")
    signature = cache.input_signature(data, {"train_days": 182})
    assert cache.input_signature(data.orderBy(F.desc("station")).repartition(3),
                                 {"train_days": 182}) == signature
    # Una corrección conserva fechas y cantidad de filas, pero invalida el entrenamiento.
    assert cache.input_signature(data.withColumn("value", F.col("value") + 1),
                                 {"train_days": 182}) != signature
    assert cache.input_signature(data.withColumn("complete", F.lit(True)),
                                 {"train_days": 182}) != signature
    assert cache.input_signature(data, {"train_days": 56}) != signature
    monkeypatch.setattr(cache, "forecast_code", lambda: "different-code")
    assert cache.input_signature(data, {"train_days": 182}) != signature


def test_cached_result_requires_unchanged_complete_outputs(spark, tmp_path, monkeypatch):
    lake = tmp_path.as_posix()
    assert cache.cached_summary(spark, lake, "signature", TABLES) is None
    for name in TABLES:
        spark.range(2).write.format("delta").save(gold_path(lake, name))
    cache.save_summary(spark, lake, "signature", SUMMARY, TABLES)
    assert cache.cached_summary(spark, lake, "signature", TABLES) == SUMMARY
    assert cache.cached_summary(spark, lake, "changed-input", TABLES) is None

    # Simula una ejecución interrumpida después de reemplazar solo la primera salida.
    spark.range(3).write.format("delta").mode("overwrite").save(gold_path(lake, TABLES[0]))
    assert cache.cached_summary(spark, lake, "signature", TABLES) is None
    cache.save_summary(spark, lake, "signature", SUMMARY, TABLES)
    original = cache.table_identity

    def recreated_table(session, path):
        identity = original(session, path)
        if path.endswith(TABLES[0]):
            identity["id"] = "different-table-same-version"
        return identity

    monkeypatch.setattr(cache, "table_identity", recreated_table)
    assert cache.cached_summary(spark, lake, "signature", TABLES) is None


@pytest.mark.parametrize("payload", ["invalid-json", json.dumps([]),
                                    json.dumps({"failed_forecasts": {"day/arima": 2}})])
def test_invalid_state_is_recomputed(spark, tmp_path, payload):
    lake = tmp_path.as_posix()
    spark.createDataFrame([("signature", payload, "{}")],
                          "signature string, summary_json string, outputs_json string") \
        .write.format("delta").save(gold_path(lake, cache.STATE_TABLE))
    assert cache.cached_summary(spark, lake, "signature", TABLES) is None


def test_failed_forecast_is_not_published_as_reusable(spark, tmp_path):
    lake = tmp_path.as_posix()
    cache.save_summary(spark, lake, "signature",
                       {**SUMMARY, "failed_forecasts": {"day/arima": 2}}, TABLES)
    assert cache.cached_summary(spark, lake, "signature", TABLES) is None


def test_state_from_0_1_4_is_accepted_once_by_its_old_signature(spark, tmp_path):
    lake = tmp_path.as_posix()
    data = spark.createDataFrame([("A", 1.0)], "station string, value double")
    current, legacy = cache.input_signatures(data, {"train_days": 182})
    assert len(legacy) == 1 and current not in legacy
    for name in TABLES:
        spark.range(2).write.format("delta").save(gold_path(lake, name))
    cache.save_summary(spark, lake, legacy[0], SUMMARY, TABLES)       # como lo dejó 0.1.4
    assert cache.cached_summary(spark, lake, current, TABLES) is None
    assert cache.cached_summary(spark, lake, current, TABLES, legacy) == SUMMARY
    # Un estado con `code` ya es del formato nuevo: la firma vieja no lo valida.
    cache.save_summary(spark, lake, legacy[0], {**SUMMARY, "code": "x"}, TABLES)
    assert cache.cached_summary(spark, lake, current, TABLES, legacy) is None
