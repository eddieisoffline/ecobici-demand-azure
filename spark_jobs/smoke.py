"""Prueba de humo: ¿el código de los jobs corre en este Spark? (docs/despliegue.md).

Ejercita las mismas llamadas que silver, gold, contratos, forecast y risk sobre tablas de
prueba en {lake}/_smoke/<marca>/, sin tocar bronze, silver ni gold. Con --bronze también lee
bronze con las funciones de silver. Sirve sobre todo para serverless (Spark Connect, sin
delta-spark), antes del primer job:

    docker compose run --rm spark python -m spark_jobs.smoke --lake data/lake --bronze

En Databricks corre como `python_wheel_task` con la entrada `ecobici-smoke`.
"""
from __future__ import annotations

import argparse
import json
import os
import time
from collections.abc import Callable
from datetime import UTC, datetime

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ecobici.trips_ingest import version_dir
from spark_jobs import silver
from spark_jobs.session import fail_on_error, on_databricks

OK, FAILED, SKIPPED = "ok", "failed", "skipped"


class Smoke:
    """Los chequeos comparten la sesión y una carpeta propia dentro del lake."""

    def __init__(self, spark: SparkSession, lake: str, mark: str):
        self.spark = spark
        self.lake = lake
        self.base = f"{lake}/_smoke/{mark}"

    def runtime(self) -> dict:
        return {"spark": self.spark.version, "on_databricks": on_databricks(),
                "databricks_runtime": os.getenv("DATABRICKS_RUNTIME_VERSION")}

    def metastore(self) -> dict | None:
        if not on_databricks():
            return None  # current_metastore() solo existe en Databricks
        return {"metastore": self.spark.sql("SELECT current_metastore()").first()[0]}

    def delta_write(self) -> dict:
        """partitionBy y replaceWhere, como silver.trips."""
        path = f"{self.base}/partitioned"
        rows = [("2026-08", i) for i in range(3)] + [("2026-09", i) for i in range(4)]
        df = self.spark.createDataFrame(rows, "file_month string, n int")
        df.write.format("delta").partitionBy("file_month").save(path)
        df.where("file_month = '2026-09'").limit(2).write.format("delta").mode("overwrite") \
            .option("replaceWhere", "file_month = '2026-09'").save(path)
        counts = {r.file_month: r["count"] for r in self.spark.read.format("delta").load(path)
                  .groupBy("file_month").count().collect()}
        _expect(counts == {"2026-08": 3, "2026-09": 2}, f"conteos por mes: {counts}")
        return {"rows_by_month": counts}

    def delta_merge(self) -> dict:
        """isDeltaTable, forPath, MERGE con borrado por fuente e historial (contratos, gold)."""
        path = f"{self.base}/merge"
        _expect(not DeltaTable.isDeltaTable(self.spark, path), "la tabla ya existía")
        schema = "k int, v string"
        self.spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], schema) \
            .write.format("delta").save(path)
        _expect(DeltaTable.isDeltaTable(self.spark, path), "isDeltaTable no ve la tabla")
        table = DeltaTable.forPath(self.spark, path)
        updates = self.spark.createDataFrame([(2, "B"), (4, "d")], schema)
        table.alias("t").merge(updates.alias("u"), "t.k = u.k") \
            .whenMatchedUpdateAll().whenNotMatchedInsertAll() \
            .whenNotMatchedBySourceDelete(condition="t.k = 1").execute()
        last = table.history(1).first()
        metrics = last.operationMetrics
        got = sorted((r.k, r.v) for r in self.spark.read.format("delta").load(path).collect())
        _expect(got == [(2, "B"), (3, "c"), (4, "d")], f"filas después del MERGE: {got}")
        return {"version": last.version,
                "inserted": int(metrics.get("numTargetRowsInserted", 0)),
                "updated": int(metrics.get("numTargetRowsUpdated", 0)),
                "deleted": int(metrics.get("numTargetRowsDeleted", 0))}

    def restore_and_vacuum(self) -> dict:
        """RESTORE como gold y VACUUM como silver.vacuum_tables, sobre la tabla del MERGE."""
        path = f"{self.base}/merge"
        self.spark.sql(f"RESTORE TABLE delta.`{path}` TO VERSION AS OF 0")
        keys = sorted(r.k for r in self.spark.read.format("delta").load(path).collect())
        _expect(keys == [1, 2, 3], f"llaves después de RESTORE: {keys}")
        return {"vacuumed": silver.vacuum_tables(self.spark, [path])}

    def persist(self) -> dict:
        """persist(DISK_ONLY) como silver, forecast y risk; cache como gold.

        En Spark Connect (serverless), persist() devuelve el mismo DataFrame y, después de
        unpersist(), ni él ni lo que se derive de él se pueden usar
        (CACHE_DATAFRAME_ACCESS_AFTER_UNCACHE). Los jobs no lo hacen: cada caché sale de su
        propia expresión, y después de unpersist vuelven a leer de Delta (revisado el 2026-11-03).
        """
        def numbers():
            return self.spark.range(1000).withColumn("g", F.col("id") % 7)

        disk = numbers().persist(StorageLevel.DISK_ONLY)
        try:
            n_disk = disk.count()
        finally:
            disk.unpersist()
        memory = numbers().groupBy("g").count().cache()
        try:
            n_groups = memory.count()
        finally:
            memory.unpersist()
        _expect((n_disk, n_groups) == (1000, 7), f"conteos: {n_disk}, {n_groups}")
        return {"rows": n_disk, "groups": n_groups}

    def apply_in_pandas(self) -> dict:
        """applyInPandas con statsmodels, como forecast y risk."""
        def fit(pdf):
            import pandas as pd
            import statsmodels
            from statsmodels.tsa.holtwinters import ExponentialSmoothing

            level = ExponentialSmoothing(pdf["y"].astype(float).to_numpy()).fit().fittedvalues[-1]
            return pd.DataFrame({"g": [int(pdf["g"].iloc[0])], "level": [float(level)],
                                 "statsmodels": [statsmodels.__version__]})

        df = self.spark.range(60).select((F.col("id") % 2).alias("g"),
                                         (F.col("id") % 5).cast("double").alias("y"))
        out = df.groupBy("g").applyInPandas(fit, "g long, level double, statsmodels string") \
            .collect()
        _expect(len(out) == 2, f"grupos: {len(out)}")
        return {"groups": len(out), "statsmodels": out[0].statsmodels}

    def bronze(self) -> dict:
        """Un mes de viajes y las fotos del feed, leídos con las funciones de silver."""
        manifests = silver.latest_manifests(self.spark, self.lake)
        _expect(bool(manifests), "bronze no tiene manifiestos de viajes")
        month = max(manifests)
        m = manifests[month]
        csv_path = f"{self.lake}/{version_dir(month, m['sha256'])}/{m['file_name']}"
        rows = silver.read_trips_csv(self.spark, csv_path, m["columns"]).count()
        _expect(rows == m["rows"], f"{month}: {rows} filas leídas, {m['rows']} en el manifiesto")
        status = silver._read_feed(self.spark, self.lake, silver.STATUS_GLOB, silver.STATUS_SCHEMA)
        _expect(status is not None, "bronze no tiene fotos de station_status")
        feed = status.agg(F.count(F.lit(1)).alias("rows"),
                          F.countDistinct("last_updated").alias("snapshots")).first()
        return {"months": len(manifests), "month": month, "trip_rows": rows,
                "status_rows": feed.rows, "snapshots": feed.snapshots}


class CheckFailed(Exception):
    pass


def _expect(condition: bool, message: str) -> None:
    if not condition:
        raise CheckFailed(message)


def _timed(name: str, check: Callable[[], dict | None]) -> dict:
    start = time.monotonic()
    try:
        detail = check()
    except Exception as exc:  # noqa: BLE001 — se reporta cualquier falla del chequeo
        return {"check": name, "status": FAILED, "seconds": round(time.monotonic() - start, 1),
                "error": f"{type(exc).__name__}: {exc}"[:2000]}
    status = SKIPPED if detail is None else OK
    return {"check": name, "status": status, "seconds": round(time.monotonic() - start, 1),
            "detail": detail}


def run(spark: SparkSession, lake: str, bronze: bool = False, now: datetime | None = None
        ) -> list[dict]:
    smoke = Smoke(spark, lake, (now or datetime.now(UTC)).strftime("%Y%m%dT%H%M%SZ"))
    checks = [("runtime", smoke.runtime), ("metastore", smoke.metastore),
              ("delta_write", smoke.delta_write), ("delta_merge", smoke.delta_merge),
              ("restore_and_vacuum", smoke.restore_and_vacuum), ("persist", smoke.persist),
              ("apply_in_pandas", smoke.apply_in_pandas)]
    if bronze:
        checks.append(("bronze", smoke.bronze))
    return [_timed(name, check) for name, check in checks]


def exit_code(results: list[dict]) -> int:
    return int(any(r["status"] == FAILED for r in results))


def main(argv: list[str] | None = None) -> int:
    from spark_jobs.session import get_spark, stop_spark

    parser = argparse.ArgumentParser(prog="python -m spark_jobs.smoke",
                                     description="Prueba de humo del código de los jobs.")
    parser.add_argument("--lake", default="data/lake", help="raíz del lake (ruta o abfss://)")
    parser.add_argument("--bronze", action="store_true",
                        help="también lee un mes de viajes y las fotos de bronze")
    args = parser.parse_args(argv)
    spark = get_spark("ecobici-smoke")
    try:
        results = run(spark, silver.lake_uri(args.lake), bronze=args.bronze)
    finally:
        stop_spark(spark)
    print(json.dumps(results, indent=2, ensure_ascii=False, default=str))
    return fail_on_error(exit_code(results))


if __name__ == "__main__":
    raise SystemExit(main())
