"""Métricas de los contratos en Spark, registro de incidencias y auditoría de silver.

Las reglas están en ecobici.contracts; aquí solo se cuentan cosas (docs/contratos.md).
Auditoría de solo lectura sobre lo que ya está en silver:

    docker compose run --rm spark python -m spark_jobs.contracts
"""
from __future__ import annotations

import argparse
import json
import logging
from collections import Counter
from collections.abc import Iterable
from dataclasses import asdict
from datetime import date, datetime
from functools import reduce
from operator import and_

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ecobici.contracts import (
    DEFAULT,
    ERROR,
    GBFS_INTERVAL_S,
    Incident,
    SnapshotMetrics,
    Thresholds,
    TripsMonthMetrics,
    apply_known_issues,
    check_gbfs,
    check_month_series,
    check_trips_columns,
    check_trips_month,
)
from ecobici.gbfs import COUNT_FIELDS, PLACEHOLDER_BEFORE

log = logging.getLogger(__name__)


def _count(condition) -> F.Column:
    return F.sum(F.coalesce(condition, F.lit(False)).cast("long"))


def trips_metrics(df: DataFrame, short_names: Iterable[str], rows_read: dict[str, int],
                  manifest_rows: dict[str, int]) -> list[TripsMonthMetrics]:
    """Métricas por `file_month` de un DataFrame con el esquema de silver.trips.

    Sirve para el mes recién normalizado (antes de escribirlo) y para la tabla completa.
    Sin `short_names` (no hay dim_station) no se cuentan estaciones desconocidas.
    """
    names = sorted(set(short_names))
    in_month = F.date_format("dropoff_date", "yyyy-MM") == F.col("file_month")
    if names:
        def outside(column: str) -> F.Column:
            return _count(F.col(column).isNotNull() & ~F.col(column).isin(names))
        unknown = outside("pickup_station") + outside("dropoff_station")
    else:
        unknown = F.lit(None).cast("long")
    rows = df.groupBy("file_month").agg(
        F.count("*").alias("rows"),
        _count(F.col("pickup_date").isNull() | F.col("dropoff_date").isNull()).alias("dates"),
        _count(~F.col("has_time")).alias("no_time"),
        _count(in_month).alias("arrivals"),
        F.countDistinct(F.when(in_month, F.col("dropoff_date"))).alias("days"),
        (_count(F.col("pickup_station").isNotNull())
         + _count(F.col("dropoff_station").isNotNull())).alias("endpoints"),
        unknown.alias("unknown"),
        _count(F.col("is_over_24h")).alias("over_24h"),
        _count(F.col("is_under_1min")).alias("under_1min"),
    ).collect()
    return [TripsMonthMetrics(
        month=r.file_month, rows=r.rows, rows_read=rows_read.get(r.file_month, r.rows),
        manifest_rows=manifest_rows.get(r.file_month, r.rows), missing_dates=r.dates or 0,
        missing_time=r.no_time or 0, arrivals_in_month=r.arrivals or 0,
        days_with_arrivals=r.days or 0, endpoints=r.endpoints or 0,
        unknown_endpoints=(r.unknown or 0) if names else None,
        over_24h=r.over_24h or 0, under_1min=r.under_1min or 0,
    ) for r in sorted(rows, key=lambda r: r.file_month)]


def empty_month(month: str, rows_read: int, manifest_rows: int) -> TripsMonthMetrics:
    return TripsMonthMetrics(month, 0, rows_read, manifest_rows, 0, 0, 0, 0, 0, None, 0, 0)


def is_placeholder() -> F.Column:
    """El registro vacío del feed (ecobici.gbfs.is_placeholder) en una tabla con el esquema
    de silver.station_status: los cuatro conteos en 0 y `last_reported` anterior al arranque
    del sistema (EC-15). Nunca nulo."""
    zeros = reduce(and_, [F.col(c) == 0 for c in COUNT_FIELDS])
    before = F.col("last_reported") < F.timestamp_seconds(F.lit(PLACEHOLDER_BEFORE))
    return F.coalesce(zeros & before, F.lit(False))


def snapshot_metrics(status: DataFrame) -> list[SnapshotMetrics]:
    """Métricas por foto de un DataFrame con el esquema de silver.station_status.

    Las estaciones con el registro vacío solo cuentan en `stations` y `placeholders`.
    """
    total = sum((F.col(c) for c in COUNT_FIELDS[1:]), F.col(COUNT_FIELDS[0]))
    placeholder = is_placeholder()
    installed = F.coalesce(F.col("is_installed"), F.lit(False)) & ~placeholder
    identity = F.col("capacity").isNotNull() & ~placeholder & (total != F.col("capacity"))
    rows = status.groupBy(F.unix_timestamp("snapshot_ts").alias("epoch"), "snapshot_local").agg(
        F.count("*").alias("stations"),
        _count(installed).alias("installed"),
        _count(identity).alias("identity"),
        _count(F.col("short_name").isNull()).alias("unknown"),
        _count(installed & F.col("is_stale")).alias("stale"),
        _count(installed & ~F.col("is_renting")).alias("not_renting"),
        _count(placeholder).alias("placeholders"),
    ).collect()
    return [SnapshotMetrics(
        epoch=r.epoch, local=r.snapshot_local, stations=r.stations, installed=r.installed or 0,
        identity_violations=r.identity or 0, unknown_stations=r.unknown or 0,
        stale=r.stale or 0, not_renting=r.not_renting or 0, placeholders=r.placeholders or 0,
    ) for r in rows]


INCIDENT_SCHEMA = T.StructType([
    T.StructField("contract", T.StringType()),
    T.StructField("scope", T.StringType()),
    T.StructField("level", T.StringType()),
    T.StructField("original_level", T.StringType()),
    T.StructField("known_issue", T.StringType()),
    T.StructField("value", T.DoubleType()),
    T.StructField("threshold", T.DoubleType()),
    T.StructField("message", T.StringType()),
    T.StructField("run_at", T.TimestampType()),
])


def write_incidents(spark: SparkSession, path: str, incidents: Iterable[Incident],
                    run_at: datetime, reevaluated: str | None = None) -> int:
    """MERGE por (contract, scope): volver a correr actualiza, no duplica.

    `reevaluated` es una condición SQL sobre la tabla (alias `t`) que dice qué se volvió a
    evaluar en esta corrida. Lo que la cumple y ya no salió se borra: si un umbral cambia,
    las incidencias que dejaron de aplicar no se quedan.
    """
    latest = {(i.contract, i.scope): i for i in incidents}
    df = spark.createDataFrame([
        (i.contract, i.scope, i.level, i.original_level, i.known_issue, float(i.value),
         None if i.threshold is None else float(i.threshold), i.message, run_at)
        for i in latest.values()], INCIDENT_SCHEMA)
    if not DeltaTable.isDeltaTable(spark, path):
        if latest:
            df.write.format("delta").save(path)
        return len(latest)
    merge = DeltaTable.forPath(spark, path).alias("t").merge(
        df.alias("u"), "t.contract = u.contract AND t.scope = u.scope") \
        .whenMatchedUpdateAll().whenNotMatchedInsertAll()
    if reevaluated:
        merge = merge.whenNotMatchedBySourceDelete(condition=reevaluated)
    merge.execute()
    return len(latest)


def reevaluated_condition(gbfs: bool, months: Iterable[str],
                          gbfs_from: date | None = None) -> str:
    """Qué incidencias se volvieron a evaluar en una corrida de silver.

    La serie de meses siempre; GBFS si se leyeron fotos, desde `gbfs_from` si solo se leyó
    una ventana; de los viajes, solo los meses que se procesaron (los que se saltaron no se
    tocan). El alcance de GBFS es un día o una hora ISO: se comparan como texto.
    """
    parts = ["t.contract = 'trips.missing_months'"]
    if gbfs:
        window = "" if gbfs_from is None else f" AND t.scope >= '{gbfs_from.isoformat()}'"
        parts.append(f"t.contract LIKE 'gbfs.%'{window}")
    months = sorted(set(months))
    if months:
        listed = ", ".join(f"'{m}'" for m in months)
        parts.append(f"(t.contract LIKE 'trips.%' AND t.scope IN ({listed}))")
    return " OR ".join(f"({p})" for p in parts)


def summarize(incidents: Iterable[Incident]) -> dict:
    incidents = list(incidents)
    levels = Counter(i.level for i in incidents)
    return {
        "errors": levels[ERROR],
        "warnings": levels["warning"],
        "by_contract": dict(sorted(Counter(f"{i.contract} [{i.level}]"
                                           for i in incidents).items())),
        "known_issues": dict(sorted(Counter(i.known_issue for i in incidents
                                            if i.known_issue).items())),
        "errors_detail": [asdict(i) for i in incidents if i.level == ERROR],
    }


def add_contract_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--unknown-stations-error", type=float,
                        default=DEFAULT.unknown_stations_error,
                        help="error si más de esta fracción de estaciones no está en "
                             f"dim_station (por defecto {DEFAULT.unknown_stations_error})")
    parser.add_argument("--gbfs-interval-min", type=int, default=GBFS_INTERVAL_S // 60,
                        help="cadencia esperada de las fotos GBFS en minutos (por defecto 15)")


def contract_settings(args: argparse.Namespace) -> tuple[Thresholds, int]:
    thresholds = Thresholds(unknown_stations_error=args.unknown_stations_error)
    return thresholds, args.gbfs_interval_min * 60


def audit(spark: SparkSession, lake: str, thresholds: Thresholds = DEFAULT,
          interval_s: int = GBFS_INTERVAL_S) -> tuple[dict, list[Incident]]:
    """Todos los contratos sobre lo que ya está en silver. No escribe nada."""
    from spark_jobs import silver

    def table(name: str) -> DataFrame | None:
        path = silver.table_path(lake, name)
        return spark.read.format("delta").load(path) if DeltaTable.isDeltaTable(spark, path) \
            else None

    incidents: list[Incident] = []
    manifests = silver.latest_manifests(spark, lake)
    for manifest in manifests.values():
        incidents += check_trips_columns(manifest["month"], manifest["columns"])
    incidents += check_month_series(manifests)
    dim, trips, loads, status = (table(n) for n in (
        "dim_station", "trips", "trips_loads", "station_status"))
    short_names = ({r.short_name for r in dim.select("short_name").distinct().collect()}
                   if dim is not None else set())
    report: dict = {"rejected_months": []}
    if loads is not None:
        records = {r.file_month: r for r in loads.collect()}
        report["rejected_months"] = sorted(m for m, r in records.items()
                                           if r.status == "rejected")
        if trips is not None:
            months = trips_metrics(
                trips, short_names, {m: r.rows_read for m, r in records.items()},
                {m: manifests[m]["rows"] for m in records if m in manifests})
            for metrics in months:
                incidents += check_trips_month(metrics, thresholds)
            report["trips_months"] = len(months)
    if status is not None:
        snapshots = snapshot_metrics(status)
        incidents += check_gbfs(snapshots, interval_s, thresholds)
        report["snapshots"] = len(snapshots)
    incidents = apply_known_issues(incidents)
    return report | summarize(incidents), incidents


def main(argv: list[str] | None = None) -> int:
    from spark_jobs.session import fail_on_error, get_spark, stop_spark
    from spark_jobs.silver import lake_uri

    parser = argparse.ArgumentParser(prog="python -m spark_jobs.contracts",
                                     description="Auditoría de silver con los contratos de datos.")
    parser.add_argument("--lake", default="data/lake", help="raíz del lake (ruta o abfss://)")
    parser.add_argument("--driver-memory", default="2g")
    add_contract_args(parser)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    thresholds, interval_s = contract_settings(args)
    spark = get_spark("ecobici-contracts", {"spark.driver.memory": args.driver_memory})
    try:
        report, _ = audit(spark, lake_uri(args.lake), thresholds, interval_s)
    finally:
        stop_spark(spark)
    print(json.dumps(report, indent=2, ensure_ascii=False, default=str))
    return fail_on_error(1 if report["errors"] else 0)


if __name__ == "__main__":
    raise SystemExit(main())
