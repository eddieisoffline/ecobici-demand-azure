"""Exportación para Power BI: tablas chicas en Parquet, una carpeta por tabla (docs/powerbi.md).

    docker compose run --rm spark python -m spark_jobs.export --lake data/lake --export data/export

En Azure es la última tarea del job y escribe en el contenedor `powerbi`, separado del lake:
el conector de ADLS Gen2 de Power BI Desktop solo acepta la ruta de un contenedor y listaría
todo bronze. Cada tabla se reescribe en un solo archivo Parquet. Las horas locales van como
fecha, hora (entero) y texto `AAAA-MM-DD HH:MM`, nunca como timestamp_ntz.
"""
from __future__ import annotations

import argparse
import json
import logging
import time
from datetime import UTC, date, datetime, timedelta

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ecobici import __version__
from spark_jobs.gold import gold_path
from spark_jobs.silver import lake_uri, table_path

log = logging.getLogger(__name__)

PROFILE_WEEKS = 8      # demand_profile y los hallazgos usan las últimas 8 semanas completas
TOP_STATIONS = 5


def _local_text(column: str) -> F.Column:
    return F.date_format(F.col(column), "yyyy-MM-dd HH:mm")


def iso_weekday(date_col: F.Column) -> F.Column:
    """1 = lunes … 7 = domingo (Spark: dayofweek 1 = domingo)."""
    return ((F.dayofweek(date_col) + 5) % 7 + 1).cast("int")


# --- una función por tabla -----------------------------------------------------------------

def stations(dim: DataFrame) -> DataFrame:
    """La versión vigente de cada estación; `station` es el short_name (la llave de los viajes)."""
    return (dim.where("is_current AND short_name IS NOT NULL")
            .select(F.col("short_name").alias("station"), "station_id", "name", "lat", "lon",
                    "capacity"))


def demand_day(day: DataFrame) -> DataFrame:
    return day.select("station", "date_local", "pickups", "arrivals", "net_flow",
                      "pickups_coverage", "arrivals_coverage", "in_dim_station")


def last_complete_day(day: DataFrame) -> date | None:
    return (day.where("in_dim_station AND pickups_coverage = 'complete'")
            .agg(F.max("date_local")).first()[0])


def profile_window(last: date, weeks: int = PROFILE_WEEKS) -> tuple[date, date]:
    return last - timedelta(days=7 * weeks - 1), last


def profile_hours(hourly: DataFrame, first: date, last: date) -> DataFrame:
    """Estación-horas de servicio con cobertura completa en la ventana, de estaciones del feed."""
    return hourly.where(
        F.col("date_local").between(F.lit(first), F.lit(last)) & F.col("is_service_hour")
        & F.col("in_dim_station") & (F.col("pickups_coverage") == "complete"))


def demand_profile(hours: DataFrame) -> DataFrame:
    """Promedio por estación, día de la semana y hora local en la ventana."""
    return (hours.groupBy("station", iso_weekday(F.col("date_local")).alias("weekday"),
                          "hour_local")
            .agg(F.avg("pickups").alias("pickups_mean"), F.avg("arrivals").alias("arrivals_mean"),
                 F.count("*").alias("days")))


def system_hour(sh: DataFrame) -> DataFrame:
    return sh.select("date_local", F.col("hour_local").cast("int").alias("hour_local"),
                     _local_text("hour_start").alias("hour_label"), "pickups", "arrivals",
                     "stations_with_pickups", "pickups_coverage", "arrivals_coverage",
                     "stations_observed", "bikes_available", "station_minutes_empty",
                     "station_minutes_full")


def forecast_daily(backtest: DataFrame, nxt: DataFrame) -> DataFrame:
    """Grano día: lo real contra el modelo elegido y el ingenuo, en el backtesting y hacia
    adelante. El modelo elegido de cada estación y objetivo es el `selected` de forecast_next."""
    day_next = nxt.where("grain = 'day'")
    chosen = (day_next.where("selected").select("station", "target",
                                                F.col("model").alias("selected_model"))
              .distinct())
    keys = ["station", "target", "date_local"]

    def wide(df: DataFrame, extra: list[str]) -> DataFrame:
        picked = (df.join(chosen, ["station", "target"])
                  .where(F.col("model") == F.col("selected_model"))
                  .select(*keys, *extra, "selected_model", F.col("forecast").alias("forecast")))
        naive = (df.where("model = 'seasonal_naive'")
                 .select(*keys, *extra, F.col("forecast").alias("forecast_naive")))
        return picked.join(naive, keys + extra, "left")

    back = backtest.where("grain = 'day'")
    actual = back.select(*keys, "origin", "actual", "complete").distinct()
    past = wide(back, ["origin"]).join(actual, keys + ["origin"], "left") \
        .withColumn("kind", F.lit("backtest"))
    future = (wide(day_next, []).withColumn("origin", F.lit(None).cast("date"))
              .withColumn("actual", F.lit(None).cast("double"))
              .withColumn("complete", F.lit(None).cast("boolean"))
              .withColumn("kind", F.lit("next")))
    cols = ["kind", "station", "target", "date_local", "origin", "selected_model", "actual",
            "forecast", "forecast_naive", "complete"]
    return past.select(*cols).unionByName(future.select(*cols))


def risk_latest(stockout: DataFrame, names: DataFrame) -> DataFrame:
    latest = stockout.where(F.col("is_latest") & (F.col("method") == "forecast"))
    return (latest.join(names.select("station", "name", "lat", "lon"), "station", "left")
            .select("station", "station_id", "name", "lat", "lon", "date_local",
                    F.hour("mark_local").cast("int").alias("hour_local"),
                    _local_text("mark_local").alias("as_of"), "bikes", "docks", "capacity",
                    "min_bikes_3h", "min_docks_3h", "risk_empty_3h", "risk_full_3h",
                    "minutes_to_empty", "minutes_to_full", "class_empty", "class_full"))


def rebalance_plan(plan: DataFrame) -> DataFrame:
    return plan.select(_local_text("as_of").alias("as_of"), "rank", "from_station", "from_name",
                       "to_station", "to_name", "bikes", "km", "to_minutes_to_empty", "reason",
                       "status")


def feed_quality_day(status: DataFrame) -> DataFrame:
    """Por día local: fotos, estaciones y, en horario de servicio, proporción de filas sin
    reportar, fuera de servicio y vacías (instalada, rentando y con 0 bicis)."""
    service = F.col("in_service_hours")
    working = F.col("is_installed") & F.col("is_renting")

    def share(cond: F.Column) -> F.Column:
        # try_divide: un día sin horas de servicio da nulo y no un error (ANSI en Spark 4).
        return F.try_divide(F.sum(F.when(service & cond, 1).otherwise(0)),
                            F.sum(F.when(service, 1).otherwise(0)))

    return (status.withColumn("date_local", F.to_date("snapshot_local"))
            .groupBy("date_local")
            .agg(F.countDistinct("snapshot_ts").alias("snapshots"),
                 F.countDistinct("station_id").alias("stations"),
                 share(F.col("is_stale")).alias("stale_share"),
                 share(~working).alias("out_of_service_share"),
                 share(working & (F.col("num_bikes_available") == 0)).alias("empty_share")))


# --- hallazgos para el README ----------------------------------------------------------------

def findings(day: DataFrame, hours: DataFrame, names: DataFrame, status: DataFrame,
             window: tuple[date, date]) -> dict:
    """Las cifras que cita el README, de las mismas tablas que se exportan."""
    first, last = window
    by_year = {str(r.y): int(r.n) for r in day.groupBy(F.year("date_local").alias("y"))
               .agg(F.sum("pickups").alias("n")).orderBy("y").collect()}
    system = (hours.groupBy(iso_weekday(F.col("date_local")).alias("weekday"), "hour_local",
                            "date_local")
              .agg(F.sum("pickups").alias("pickups"))
              .groupBy("weekday", "hour_local").agg(F.avg("pickups").alias("mean")))
    peak = system.orderBy(F.desc("mean"), "weekday", "hour_local").first()
    daily = (day.where(F.col("date_local").between(F.lit(first), F.lit(last))
                       & F.col("in_dim_station") & (F.col("pickups_coverage") == "complete"))
             .groupBy("date_local").agg(F.sum("pickups").alias("pickups"))
             .withColumn("weekend", iso_weekday(F.col("date_local")) >= 6)
             .groupBy("weekend").agg(F.avg("pickups").alias("mean")).collect())
    means = {("weekend" if r.weekend else "weekday"): round(r.mean, 1) for r in daily}
    zero = hours.agg(F.avg((F.col("pickups") == 0).cast("double")).alias("z")).first().z
    top = (hours.groupBy("station").agg(F.sum("pickups").alias("pickups"))
           .join(names.select("station", "name"), "station", "left")
           .orderBy(F.desc("pickups"), "station").limit(TOP_STATIONS).collect())
    working = F.col("in_service_hours") & F.col("is_installed") & F.col("is_renting")
    empty_by_hour = {
        r.h: round(r.s, 3) for r in status.where(working)
        .groupBy(F.hour("snapshot_local").alias("h"))
        .agg(F.avg((F.col("num_bikes_available") == 0).cast("double")).alias("s"))
        .orderBy("h").collect()}
    return {
        "window": [first.isoformat(), last.isoformat()],
        "pickups_by_year": by_year,
        "peak_hour_of_week": None if peak is None else {
            "weekday": peak.weekday, "hour_local": peak.hour_local,
            "pickups_mean": round(peak.mean, 1)},
        "daily_pickups_mean": means,
        "zero_pickup_station_hours_share": None if zero is None else round(zero, 3),
        "top_stations": [[r.station, r.name, int(r.pickups)] for r in top],
        "empty_share_by_hour": empty_by_hour,
    }


# --- todo junto --------------------------------------------------------------------------------

def write_parquet(spark: SparkSession, df: DataFrame, path: str) -> int:
    """Un solo archivo Parquet por tabla, reescrito; devuelve sus filas."""
    df.coalesce(1).write.mode("overwrite").parquet(path)
    return spark.read.parquet(path).count()


def run(spark: SparkSession, lake: str, export: str, now: datetime | None = None) -> dict:
    now = now or datetime.now(UTC)
    started = time.monotonic()

    def delta(path: str) -> DataFrame:
        if not DeltaTable.isDeltaTable(spark, path):
            raise RuntimeError(f"no existe la tabla Delta {path}")
        return spark.read.format("delta").load(path)

    dim, status, incidents = (delta(table_path(lake, n)) for n in
                              ("dim_station", "station_status", "contract_incidents"))
    day, hourly, sh = (delta(gold_path(lake, n)) for n in
                       ("demand_station_day", "demand_station_hour", "system_hour"))
    names = stations(dim)
    last = last_complete_day(day)
    if last is None:
        raise RuntimeError("gold no tiene días completos")
    window = profile_window(last)
    hours = profile_hours(hourly, *window)

    tables = {
        "stations": names,
        "demand_day": demand_day(day),
        "demand_profile": demand_profile(hours),
        "system_hour": system_hour(sh),
        "forecast_metrics": delta(gold_path(lake, "forecast_metrics")),
        "demand_class": delta(gold_path(lake, "demand_class")),
        "forecast_daily": forecast_daily(delta(gold_path(lake, "forecast_backtest")),
                                         delta(gold_path(lake, "forecast_next"))),
        "risk_latest": risk_latest(delta(gold_path(lake, "stockout_risk")), names),
        "rebalance_plan": rebalance_plan(delta(gold_path(lake, "rebalance_plan"))),
        "risk_evaluation": delta(gold_path(lake, "risk_evaluation")),
        "risk_evaluation_hour": delta(gold_path(lake, "risk_evaluation_hour")),
        "feed_quality_day": feed_quality_day(status),
        "contract_incidents": incidents,
    }
    rows = {name: write_parquet(spark, df, f"{export}/{name}") for name, df in tables.items()}
    as_of = spark.read.parquet(f"{export}/risk_latest").agg(F.max("as_of")).first()[0]
    manifest = spark.createDataFrame(
        [(name, n, now.isoformat(), __version__, as_of, last) for name, n in rows.items()],
        "table_name string, rows long, generated_at string, package string, "
        "risk_as_of string, last_complete_day date")
    rows["export_manifest"] = write_parquet(spark, manifest, f"{export}/export_manifest")
    return {
        "export": export,
        "rows": rows,
        "risk_as_of": as_of,
        "last_complete_day": last.isoformat(),
        "findings": findings(day, hours, names, status, window),
        "seconds": round(time.monotonic() - started),
        "run_at": now.isoformat(),
    }


def main(argv: list[str] | None = None) -> int:
    from spark_jobs.session import get_spark, stop_spark

    parser = argparse.ArgumentParser(prog="python -m spark_jobs.export",
                                     description="Tablas en Parquet para Power BI.")
    parser.add_argument("--lake", default="data/lake", help="raíz del lake (ruta o abfss://)")
    parser.add_argument("--export", default="data/export",
                        help="destino (ruta o abfss://powerbi@<cuenta>.dfs.core.windows.net)")
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    parser.add_argument("--driver-memory", default="2g")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = get_spark("ecobici-export", {"spark.driver.memory": args.driver_memory,
                                         "spark.sql.shuffle.partitions":
                                             str(args.shuffle_partitions)})
    try:
        summary = run(spark, lake_uri(args.lake), lake_uri(args.export))
    finally:
        stop_spark(spark)
    print(json.dumps(summary, indent=2, ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
