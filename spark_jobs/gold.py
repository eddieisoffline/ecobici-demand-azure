"""Capa gold en Delta desde silver: demanda y disponibilidad por estación y hora.

    docker compose run --rm spark python -m spark_jobs.gold

Tablas, cobertura de días y conciliación: docs/gold.md. Si no cambiaron los viajes cargados,
las estaciones ni el código de gold, la corrida se salta (gold/gold_run_state).
"""
from __future__ import annotations

import argparse
import calendar
import hashlib
import json
import logging
import time
from collections import Counter
from datetime import UTC, date, datetime

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ecobici.contracts import (
    GBFS_INTERVAL_S,
    Reconciliation,
    check_join_key,
    check_reconciliation,
    month_range,
    station_key_matches,
)
from ecobici.coverage import day_coverage
from spark_jobs.contracts import summarize, write_incidents
from spark_jobs.run_state import code_fingerprint, read_state, table_identity, write_state
from spark_jobs.silver import lake_uri, table_path, vacuum_tables

log = logging.getLogger(__name__)

CLOSED_HOURS = (1, 2, 3, 4)  # el servicio cierra de 00:30 a 05:00 (docs/reglas_viajes.md)
GOLD_TABLES = ("demand_station_hour", "demand_station_day", "availability_station_hour",
               "system_hour", "reconciliation")
GOLD_STATE = "gold_run_state"
# El código que decide gold: si no cambia, una wheel nueva no obliga a recalcularlo.
GOLD_CODE = ("spark_jobs.gold", "ecobici.coverage")


def gold_path(lake: str, name: str) -> str:
    return f"{lake}/gold/{name}"


def gold_range(loads: DataFrame) -> tuple[date, date] | None:
    """Del primer día del primer mes cargado en silver al último día del último."""
    months = sorted(r.file_month for r in loads.where("status = 'loaded'")
                    .select("file_month").collect())
    if not months:
        return None
    y0, m0 = map(int, months[0].split("-"))
    y1, m1 = map(int, months[-1].split("-"))
    return date(y0, m0, 1), date(y1, m1, calendar.monthrange(y1, m1)[1])


def _in_range(column: str, first: date, last: date) -> F.Column:
    return F.col(column).between(F.lit(first), F.lit(last))


def _hour_start(day: str, hour: str) -> F.Column:
    return F.make_timestamp_ntz(F.year(day), F.month(day), F.dayofmonth(day), F.col(hour),
                                F.lit(0), F.lit(0))


# --- cobertura y estaciones --------------------------------------------------------------

COVERAGE_SCHEMA = T.StructType([
    T.StructField("date_local", T.DateType()),
    T.StructField("pickups_day", T.StringType()),
    T.StructField("pickups_hour", T.StringType()),
    T.StructField("arrivals_day", T.StringType()),
    T.StructField("arrivals_hour", T.StringType()),
])


def coverage_table(spark: SparkSession, trips: DataFrame, first: date, last: date) -> DataFrame:
    """Estado de cada día (ecobici.coverage) como tabla chica para unir."""
    def days(df: DataFrame, column: str) -> list[date]:
        return [r.d for r in df.select(F.col(column).alias("d")).distinct().collect()]

    own_month = F.date_format("dropoff_date", "yyyy-MM") == F.col("file_month")
    rows = day_coverage(
        days(trips.where(own_month), "dropoff_date"),
        days(trips.where("pickup_local IS NULL AND pickup_date IS NOT NULL"), "pickup_date"),
        days(trips.where("dropoff_local IS NULL AND dropoff_date IS NOT NULL"), "dropoff_date"),
        first, last)
    return spark.createDataFrame(
        [(c.day, c.pickups_day, c.pickups_hour, c.arrivals_day, c.arrivals_hour) for c in rows],
        COVERAGE_SCHEMA)


def station_lifetimes(trips: DataFrame, dim: DataFrame | None, first: date,
                      last: date) -> DataFrame:
    """Primer y último día con actividad de cada estación dentro del rango, y sus banderas.

    El relleno de ceros va solo entre esos días: antes de existir, una estación no tiene
    demanda cero, no tiene dato.
    """
    ends = trips.select(F.col("pickup_station").alias("station"),
                        F.col("pickup_date").alias("day")).unionByName(
        trips.select(F.col("dropoff_station").alias("station"),
                     F.col("dropoff_date").alias("day")))
    life = ends.where(F.col("station").isNotNull() & _in_range("day", first, last)) \
        .groupBy("station").agg(F.min("day").alias("first_day"), F.max("day").alias("last_day"))
    if dim is None:
        return life.withColumn("in_dim_station", F.lit(False)).withColumn(
            "is_current", F.lit(False))
    known = dim.select(F.col("short_name").alias("station")).distinct() \
        .withColumn("in_dim_station", F.lit(True))
    current = dim.where("is_current").select(F.col("short_name").alias("station")).distinct() \
        .withColumn("is_current", F.lit(True))
    return (life.join(F.broadcast(known), "station", "left")
            .join(F.broadcast(current), "station", "left")
            .fillna(False, ["in_dim_station", "is_current"]))


# --- demanda ------------------------------------------------------------------------------

def _counts(trips: DataFrame, side: str, first: date, last: date, hourly: bool) -> DataFrame:
    """Retiros (`pickup`) o llegadas (`dropoff`) por estación y día (y hora)."""
    station, day, local = f"{side}_station", f"{side}_date", f"{side}_local"
    name = "pickups" if side == "pickup" else "arrivals"
    keep = F.col(station).isNotNull() & _in_range(day, first, last)
    keys = [F.col(station).alias("station"), F.col(day).alias("date_local")]
    if hourly:
        keep = keep & F.col(local).isNotNull()
        keys.append(F.hour(local).alias("hour_local"))
    return trips.where(keep).groupBy(*keys).agg(F.count("*").cast("int").alias(name))


def demand_station_hour(trips: DataFrame, life: DataFrame, coverage: DataFrame, first: date,
                        last: date) -> DataFrame:
    """Retiros, llegadas y flujo neto por estación y hora local, con relleno de ceros."""
    grid = life.select("station", "in_dim_station", "is_current",
                       F.explode(F.sequence("first_day", "last_day")).alias("date_local")) \
        .withColumn("hour_local", F.explode(F.sequence(F.lit(0), F.lit(23))))
    keys = ["station", "date_local", "hour_local"]
    df = (grid.join(_counts(trips, "pickup", first, last, True), keys, "left")
          .join(_counts(trips, "dropoff", first, last, True), keys, "left")
          .join(F.broadcast(coverage.select("date_local", "pickups_hour", "arrivals_hour")),
                "date_local", "left")
          .fillna(0, ["pickups", "arrivals"]))
    return df.select(
        "station", "date_local", "hour_local", _hour_start("date_local", "hour_local")
        .alias("hour_start"), "pickups", "arrivals",
        (F.col("arrivals") - F.col("pickups")).alias("net_flow"),
        (~F.col("hour_local").isin(*CLOSED_HOURS)).alias("is_service_hour"),
        F.col("pickups_hour").alias("pickups_coverage"),
        F.col("arrivals_hour").alias("arrivals_coverage"),
        "in_dim_station", "is_current",
        F.date_format("date_local", "yyyy-MM").alias("month"),
    )


def demand_station_day(trips: DataFrame, life: DataFrame, coverage: DataFrame, first: date,
                       last: date) -> DataFrame:
    """Lo mismo por día. Aquí sí cuentan los viajes sin hora (2022-09, EC-02)."""
    grid = life.select("station", "in_dim_station", "is_current",
                       F.explode(F.sequence("first_day", "last_day")).alias("date_local"))
    keys = ["station", "date_local"]
    df = (grid.join(_counts(trips, "pickup", first, last, False), keys, "left")
          .join(_counts(trips, "dropoff", first, last, False), keys, "left")
          .join(F.broadcast(coverage.select("date_local", "pickups_day", "arrivals_day")),
                "date_local", "left")
          .fillna(0, ["pickups", "arrivals"]))
    return df.select(
        "station", "date_local", "pickups", "arrivals",
        (F.col("arrivals") - F.col("pickups")).alias("net_flow"),
        F.col("pickups_day").alias("pickups_coverage"),
        F.col("arrivals_day").alias("arrivals_coverage"),
        "in_dim_station", "is_current",
        F.date_format("date_local", "yyyy-MM").alias("month"),
    )


# --- disponibilidad -----------------------------------------------------------------------

def availability_station_hour(status: DataFrame, interval_s: int = GBFS_INTERVAL_S) -> DataFrame:
    """Disponibilidad por estación y hora local desde las fotos del feed.

    Cada foto vale hasta la siguiente de la misma estación, con un tope de `interval_s`: más
    allá es hueco, no observación. El tramo se parte en el borde de la hora local, así que
    `interval_s` no puede pasar de 1 h. Vacía y llena solo cuentan en horario de servicio y
    con la estación en operación.
    """
    if not 0 < interval_s <= 3600:
        raise ValueError(f"interval_s debe estar entre 1 y 3600 s: {interval_s}")
    w = Window.partitionBy("station_id").orderBy("snapshot_ts")
    gap = F.unix_timestamp(F.lead("snapshot_ts").over(w)) - F.unix_timestamp("snapshot_ts")
    s = (status.where("short_name IS NOT NULL")
         .withColumn("span_s", F.least(F.coalesce(gap, F.lit(interval_s)), F.lit(interval_s)))
         .withColumn("span_end", F.expr("timestampadd(SECOND, span_s, snapshot_local)"))
         .withColumn("h0", F.make_timestamp_ntz(
             F.year("snapshot_local"), F.month("snapshot_local"), F.dayofmonth("snapshot_local"),
             F.hour("snapshot_local"), F.lit(0), F.lit(0)))
         .withColumn("h1", F.expr("timestampadd(HOUR, 1, h0)")))
    pieces = s.withColumn("piece", F.explode(F.array(
        F.struct(F.col("h0").alias("hour_start"), F.col("snapshot_local").alias("start"),
                 F.expr("timestampdiff(SECOND, snapshot_local, least(span_end, h1))")
                 .alias("secs"), F.lit(True).alias("taken")),
        F.struct(F.col("h1").alias("hour_start"), F.col("h1").alias("start"),
                 F.expr("timestampdiff(SECOND, h1, span_end)").alias("secs"),
                 F.lit(False).alias("taken")),
    ))).where("piece.secs > 0")
    minutes = F.col("piece.secs") / 60

    def flag(name: str) -> F.Column:
        return F.coalesce(F.col(name), F.lit(False))

    operating = flag("in_service_hours") & flag("is_installed")
    empty = operating & flag("is_renting") & (F.col("num_bikes_available") == 0)
    full = operating & flag("is_returning") & (F.col("num_docks_available") == 0)
    out_of_service = ~flag("is_installed") | ~flag("is_renting")
    agg = pieces.groupBy(F.col("short_name").alias("station"),
                         F.col("piece.hour_start").alias("hour_start")).agg(
        F.sum(minutes).alias("minutes_observed"),
        F.sum(F.when(empty, minutes).otherwise(0)).alias("minutes_empty"),
        F.sum(F.when(full, minutes).otherwise(0)).alias("minutes_full"),
        F.sum(F.when(out_of_service, minutes).otherwise(0)).alias("minutes_out_of_service"),
        F.sum(F.when(flag("is_stale"), minutes).otherwise(0)).alias("minutes_stale"),
        F.min("num_bikes_available").alias("bikes_min"),
        (F.sum(F.col("num_bikes_available") * F.col("piece.secs"))
         / F.sum("piece.secs")).alias("bikes_mean"),
        F.max_by("num_bikes_available", "piece.start").alias("bikes_last"),
        F.max_by("capacity", "piece.start").alias("capacity"),
        F.sum(F.col("piece.taken").cast("int")).alias("snapshots"),
    )
    return agg.select(
        "station", F.to_date("hour_start").alias("date_local"),
        F.hour("hour_start").alias("hour_local"), "hour_start",
        "minutes_observed", "minutes_empty", "minutes_full", "minutes_out_of_service",
        "minutes_stale", "bikes_min", "bikes_mean", "bikes_last", "capacity", "snapshots",
        F.date_format("hour_start", "yyyy-MM").alias("month"),
    )


def system_hour(hourly: DataFrame, availability: DataFrame | None,
                coverage: DataFrame) -> DataFrame:
    """Totales del sistema por hora local: demanda de los viajes y disponibilidad del feed."""
    df = hourly.groupBy("hour_start").agg(
        F.sum("pickups").alias("pickups"), F.sum("arrivals").alias("arrivals"),
        F.sum((F.col("pickups") > 0).cast("int")).alias("stations_with_pickups"))
    if availability is not None:
        df = df.join(availability.groupBy("hour_start").agg(
            F.countDistinct("station").alias("stations_observed"),
            F.sum("bikes_mean").alias("bikes_available"),
            F.sum("minutes_empty").alias("station_minutes_empty"),
            F.sum("minutes_full").alias("station_minutes_full")), "hour_start", "full_outer")
    else:
        for name, kind in (("stations_observed", "long"), ("bikes_available", "double"),
                           ("station_minutes_empty", "double"),
                           ("station_minutes_full", "double")):
            df = df.withColumn(name, F.lit(None).cast(kind))
    df = df.withColumn("date_local", F.to_date("hour_start")).join(
        F.broadcast(coverage.select("date_local",
                                    F.col("pickups_hour").alias("pickups_coverage"),
                                    F.col("arrivals_hour").alias("arrivals_coverage"))),
        "date_local", "left")
    return df.select(
        "date_local", F.hour("hour_start").alias("hour_local"), "hour_start", "pickups",
        "arrivals", "stations_with_pickups", "pickups_coverage", "arrivals_coverage",
        "stations_observed", "bikes_available", "station_minutes_empty",
        "station_minutes_full", F.date_format("hour_start", "yyyy-MM").alias("month"))


# --- conciliación -------------------------------------------------------------------------

def reconcile(spark: SparkSession, lake: str, trips: DataFrame, first: date,
              last: date) -> list[Reconciliation]:
    """Gold contra silver, mes por mes: por hora, por día y el resumen del sistema."""
    def gold(name: str) -> DataFrame:
        return spark.read.format("delta").load(gold_path(lake, name))

    def by_month(df: DataFrame, month: F.Column, value: str | None = None) -> dict[str, int]:
        total = F.sum(value) if value else F.count("*")
        return {r.m: int(r.n or 0) for r in df.groupBy(month.alias("m"))
                .agg(total.alias("n")).collect()}

    def silver(side: str, hourly: bool) -> dict[str, int]:
        keep = F.col(f"{side}_station").isNotNull() & _in_range(f"{side}_date", first, last)
        if hourly:
            keep = keep & F.col(f"{side}_local").isNotNull()
        return by_month(trips.where(keep), F.date_format(f"{side}_date", "yyyy-MM"))

    hour, day = gold("demand_station_hour"), gold("demand_station_day")
    hour_pickups = by_month(hour, F.col("month"), "pickups")
    checks = [
        ("hour_pickups", hour_pickups, silver("pickup", True)),
        ("hour_arrivals", by_month(hour, F.col("month"), "arrivals"), silver("dropoff", True)),
        ("day_pickups", by_month(day, F.col("month"), "pickups"), silver("pickup", False)),
        ("day_arrivals", by_month(day, F.col("month"), "arrivals"), silver("dropoff", False)),
        ("system_pickups", by_month(gold("system_hour"), F.col("month"), "pickups"),
         hour_pickups),
    ]
    months = month_range(f"{first:%Y-%m}", f"{last:%Y-%m}")
    return [Reconciliation(check, m, g.get(m, 0), s.get(m, 0))
            for check, g, s in checks for m in months]


RECONCILIATION_SCHEMA = T.StructType([
    T.StructField("month", T.StringType()),
    T.StructField("check", T.StringType()),
    T.StructField("gold", T.LongType()),
    T.StructField("silver", T.LongType()),
    T.StructField("diff", T.LongType()),
    T.StructField("run_at", T.TimestampType()),
])


def _version(spark: SparkSession, path: str) -> int | None:
    if not DeltaTable.isDeltaTable(spark, path):
        return None
    return DeltaTable.forPath(spark, path).history(1).first().version


def _write(df: DataFrame, path: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True) \
        .partitionBy("month").save(path)


# --- todo junto ---------------------------------------------------------------------------

def gold_signature(loads: DataFrame, dim: DataFrame | None, interval_s: int) -> str:
    """Firma barata de lo que decide gold, sin leer los viajes.

    - Cada mes de `trips_loads` con su sha256, estado, filas y `processed_at`: silver solo
      reprocesa un mes si cambió en bronze o con `--full`, y entonces gold se reconstruye. Los
      meses `rejected` se revisan en cada corrida y no entran a gold: van sin `processed_at`.
    - De dim_station, los short_name conocidos y vigentes (station_lifetimes) y las parejas
      station_id–short_name (el contrato de la llave de unión).
    - La cadencia de las fotos y el código de gold.

    No usa versiones de silver: VACUUM y el MERGE de cada corrida las cambian aunque los datos
    no cambien. Las fotos nuevas tampoco cuentan (decisión del autor, 2026-11-19).
    """
    loaded = sorted(
        (r.file_month, r.source_sha256, r.status, r.rows_written,
         None if r.status == "rejected" else r.processed_at)
        for r in loads.select("file_month", "source_sha256", "status", "rows_written",
                              "processed_at").collect())
    known, current, pairs = [], [], []
    if dim is not None:
        rows = dim.select("station_id", "short_name", "is_current").distinct().collect()
        known = sorted({r.short_name for r in rows if r.short_name})
        current = sorted({r.short_name for r in rows if r.short_name and r.is_current})
        pairs = sorted({(r.station_id, r.short_name) for r in rows if r.short_name})
    payload = {"format": 1, "code": code_fingerprint(GOLD_CODE), "interval_s": interval_s,
               "loads": loaded, "known": known, "current": current, "pairs": pairs}
    return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()


def cached_run(spark: SparkSession, lake: str, signature: str) -> dict | None:
    """El resumen de la última corrida si su firma coincide y las tablas no cambiaron."""
    state = read_state(spark, gold_path(lake, GOLD_STATE))
    if state is None or state.signature != signature:
        return None
    current = {n: table_identity(spark, gold_path(lake, n)) for n in GOLD_TABLES}
    if any(v is None for v in current.values()) or current != state.outputs:
        return None
    return dict(state.summary)


def run(spark: SparkSession, lake: str, interval_s: int = GBFS_INTERVAL_S, vacuum: bool = True,
        now: datetime | None = None, force: bool = False) -> dict:
    """Reconstruye gold completo desde silver y lo concilia; si no cuadra, lo restaura.

    Sin cambios en la firma (gold_signature) devuelve el resumen anterior con
    `status = "skipped"`, sin escribir. availability_station_hour y system_hour solo se
    actualizan cuando gold corre (decisión del autor, 2026-11-19).
    """
    now = now or datetime.now(UTC)
    started = time.monotonic()

    def silver(name: str) -> DataFrame | None:
        path = table_path(lake, name)
        return spark.read.format("delta").load(path) if DeltaTable.isDeltaTable(spark, path) \
            else None

    trips, loads, dim, status = (silver(n) for n in (
        "trips", "trips_loads", "dim_station", "station_status"))
    found = gold_range(loads) if loads is not None and trips is not None else None
    if found is None:
        raise RuntimeError("silver no tiene meses de viajes cargados")
    first, last = found
    signature = gold_signature(loads, dim, interval_s)
    if not force:
        previous_run = cached_run(spark, lake, signature)
        if previous_run is not None:
            previous_run.update(status="skipped", built_at=previous_run.get("run_at"),
                                run_at=now.isoformat(),
                                seconds=round(time.monotonic() - started))
            previous_run.pop("vacuumed", None)
            return previous_run

    # Los viajes se unen con el GBFS por short_name, nunca por station_id (iteración 4).
    trip_ids = {r.s for r in trips.select(F.col("pickup_station").alias("s"))
                .union(trips.select("dropoff_station")).distinct().collect() if r.s}
    pairs = ([(r.station_id, r.short_name) for r in
              dim.select("station_id", "short_name").distinct().collect()]
             if dim is not None else [])
    incidents = check_join_key("short_name", trip_ids, pairs)

    coverage = coverage_table(spark, trips, first, last).cache()
    life = station_lifetimes(trips, dim, first, last).cache()
    previous = {n: _version(spark, gold_path(lake, n)) for n in GOLD_TABLES}

    _write(demand_station_hour(trips, life, coverage, first, last),
           gold_path(lake, "demand_station_hour"))
    _write(demand_station_day(trips, life, coverage, first, last),
           gold_path(lake, "demand_station_day"))
    availability = None
    if status is not None:
        _write(availability_station_hour(status, interval_s),
               gold_path(lake, "availability_station_hour"))
        availability = spark.read.format("delta").load(
            gold_path(lake, "availability_station_hour"))
    hourly = spark.read.format("delta").load(gold_path(lake, "demand_station_hour"))
    _write(system_hour(hourly, availability, coverage), gold_path(lake, "system_hour"))

    rows = reconcile(spark, lake, trips, first, last)
    spark.createDataFrame([(r.month, r.check, r.gold, r.silver, r.gold - r.silver, now)
                           for r in rows], RECONCILIATION_SCHEMA) \
        .write.format("delta").mode("overwrite").option("overwriteSchema", True) \
        .save(gold_path(lake, "reconciliation"))
    mismatches = check_reconciliation(rows)
    incidents += mismatches
    restored = []
    if mismatches:
        for name, version in previous.items():
            if version is not None and name != "reconciliation":
                spark.sql(f"RESTORE TABLE delta.`{gold_path(lake, name)}` "
                          f"TO VERSION AS OF {version}")
                restored.append(name)
        log.error("gold no cuadra con silver en %s chequeos; se restauraron %s",
                  len(mismatches), restored or "ninguna tabla (no había versión anterior)")
    write_incidents(spark, table_path(lake, "contract_incidents"), incidents, now,
                    "t.contract = 'gold.reconciliation'")

    outside = trips.where(F.col("pickup_station").isNotNull() & F.col("pickup_date").isNotNull()
                          & ~_in_range("pickup_date", first, last)).count()
    status_counts = Counter(r.pickups_day for r in coverage.select("pickups_day").collect())
    summary = {
        "range": [first.isoformat(), last.isoformat()],
        "rows": {n: spark.read.format("delta").load(gold_path(lake, n)).count()
                 for n in GOLD_TABLES if DeltaTable.isDeltaTable(spark, gold_path(lake, n))},
        "stations": life.count(),
        "stations_in_dim": life.where("in_dim_station").count(),
        "station_key_matches": station_key_matches(trip_ids, pairs),
        "pickup_days_by_coverage": dict(sorted(status_counts.items())),
        "pickups_outside_range": outside,
        "reconciliation": {"checks": len(rows), "mismatches": len(mismatches)},
        "restored": restored,
        "incidents": summarize(incidents),
    }
    if vacuum:
        summary["vacuumed"] = vacuum_tables(spark, [gold_path(lake, n) for n in GOLD_TABLES])
    coverage.unpersist()
    life.unpersist()
    summary.update(status="built", run_at=now.isoformat())
    if not mismatches:
        # Después de VACUUM, que también cambia la versión de las tablas.
        write_state(spark, gold_path(lake, GOLD_STATE), signature, summary,
                    {n: table_identity(spark, gold_path(lake, n)) for n in GOLD_TABLES})
    summary["seconds"] = round(time.monotonic() - started)
    return summary


def main(argv: list[str] | None = None) -> int:
    from spark_jobs.session import fail_on_error, get_spark, stop_spark

    parser = argparse.ArgumentParser(prog="python -m spark_jobs.gold",
                                     description="Capa gold en Delta desde silver.")
    parser.add_argument("--lake", default="data/lake", help="raíz del lake (ruta o abfss://)")
    parser.add_argument("--gbfs-interval-min", type=int, default=GBFS_INTERVAL_S // 60,
                        help="cadencia de las fotos GBFS en minutos (por defecto 15, máximo 60)")
    parser.add_argument("--shuffle-partitions", type=int, default=8,
                        help="particiones de shuffle en modo local (por defecto 8)")
    parser.add_argument("--driver-memory", default="2g")
    parser.add_argument("--no-vacuum", action="store_true",
                        help="no corre VACUUM al final (por defecto sí, con 7 días de retención)")
    parser.add_argument("--force", action="store_true",
                        help="reconstruye aunque los viajes y las estaciones no hayan cambiado")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = get_spark("ecobici-gold", {"spark.driver.memory": args.driver_memory,
                                       "spark.sql.shuffle.partitions":
                                           str(args.shuffle_partitions)})
    try:
        summary = run(spark, lake_uri(args.lake), args.gbfs_interval_min * 60,
                      vacuum=not args.no_vacuum, force=args.force)
    finally:
        stop_spark(spark)
    print(json.dumps(summary, indent=2, ensure_ascii=False, default=str))
    return fail_on_error(1 if summary["incidents"]["errors"] else 0)


if __name__ == "__main__":
    raise SystemExit(main())
