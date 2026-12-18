"""Pronóstico por estación con backtesting de origen móvil, desde gold (docs/pronostico.md).

    docker compose run --rm spark python -m spark_jobs.forecast              # las 677 estaciones
    docker compose run --rm spark python -m spark_jobs.forecast --sample 30  # prototipo

Cada grupo (estación, objetivo) corre en applyInPandas todos los modelos de
ecobici.forecasting, en cada ventana de prueba y en la de `forecast_next`. Las métricas
y la elección del modelo por clase se calculan después, en Spark.
Una demanda idéntica con la misma configuración reutiliza las salidas verificadas.
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import time
from datetime import UTC, date, datetime, timedelta
from functools import reduce

import numpy as np
import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ecobici.forecasting import (
    ADI_CUTOFF,
    BASELINE,
    CV2_CUTOFF,
    DAILY_MODELS,
    HOURLY_MODELS,
    SEED,
    Window,
    backtest_windows,
    mase_scale,
    sample_stations,
)
from spark_jobs.forecast_cache import (
    cached_by_sources,
    cached_summary,
    forecast_code,
    input_signatures,
    save_summary,
    table_identity,
)
from spark_jobs.gold import gold_path
from spark_jobs.silver import lake_uri, vacuum_tables

log = logging.getLogger(__name__)

TARGETS = ("pickups", "arrivals")
FORECAST_TABLES = ("demand_class", "forecast_backtest", "forecast_metrics", "forecast_next")
DAILY = -1  # hour_local de las series por día dentro de applyInPandas

OUTPUT = T.StructType([
    T.StructField("kind", T.StringType()),         # backtest, next, timing o skip
    T.StructField("station", T.StringType()),
    T.StructField("target", T.StringType()),
    T.StructField("grain", T.StringType()),        # day u hour
    T.StructField("model", T.StringType()),
    T.StructField("origin", T.DateType()),
    T.StructField("date_local", T.DateType()),
    T.StructField("hour_local", T.IntegerType()),
    T.StructField("actual", T.DoubleType()),
    T.StructField("forecast", T.DoubleType()),
    T.StructField("complete", T.BooleanType()),
    T.StructField("scale", T.DoubleType()),
    T.StructField("seconds", T.DoubleType()),
])
COLUMNS = [f.name for f in OUTPUT.fields]


# --- series y clases ----------------------------------------------------------------------

def series(spark: SparkSession, lake: str, first: date, last: date,
           versions: dict[str, int] | None = None) -> DataFrame:
    """Formato largo: (station, target, date_local, hour_local, value, complete).

    Por día, `hour_local` es DAILY. Por hora, solo las horas de servicio. Solo estaciones
    de dim_station (gold `in_dim_station`); la cobertura sale del día de gold.
    """
    def read(name: str) -> DataFrame:
        reader = spark.read.format("delta")
        if versions is not None:
            reader = reader.option("versionAsOf", versions[name])
        return (reader.load(gold_path(lake, name))
                .where(F.col("in_dim_station") & F.col("date_local").between(first, last)))

    day, hour = read("demand_station_day"), read("demand_station_hour").where("is_service_hour")
    parts = []
    for target in TARGETS:
        for df, hour_col in ((day, F.lit(DAILY)), (hour, F.col("hour_local"))):
            parts.append(df.select(
                "station", F.lit(target).alias("target"), "date_local",
                hour_col.cast("int").alias("hour_local"),
                F.col(target).cast("double").alias("value"),
                (F.col(f"{target}_coverage") == "complete").alias("complete")))
    return reduce(DataFrame.unionByName, parts)


def demand_classes(data: DataFrame, last: date, train_days: int) -> DataFrame:
    """ADI/CV² por estación y objetivo con las horas de servicio de los últimos `train_days`.

    Mismas reglas que ecobici.forecasting.classify_demand (desviación poblacional).
    """
    first = last - timedelta(days=train_days - 1)
    hourly = data.where((F.col("hour_local") != DAILY) & F.col("complete")
                        & F.col("date_local").between(first, last))
    size = F.when(F.col("value") > 0, F.col("value"))
    agg = hourly.groupBy("station", "target").agg(
        F.count("*").alias("periods"), F.count(size).alias("nonzero"),
        F.avg(size).alias("mean_size"), F.var_pop(size).alias("var_size"))
    adi = F.col("periods") / F.col("nonzero")
    cv2 = F.col("var_size") / (F.col("mean_size") ** 2)
    label = (F.when(F.col("nonzero") == 0, "no_demand")
             .when(adi < ADI_CUTOFF, F.when(cv2 < CV2_CUTOFF, "smooth").otherwise("erratic"))
             .when(cv2 < CV2_CUTOFF, "intermittent").otherwise("lumpy"))
    return agg.select("station", "target", F.when(F.col("nonzero") > 0, adi).alias("adi"),
                      F.when(F.col("nonzero") > 0, cv2).alias("cv2"), "nonzero", "periods",
                      label.alias("demand_class"),
                      F.lit(first).alias("window_start"), F.lit(last).alias("window_end"))


# --- modelos por grupo --------------------------------------------------------------------

def make_forecaster(windows: list[Window], next_window: Window, horizon: int, next_days: int,
                    train_days: int):
    """La función de applyInPandas: todos los modelos de una estación y un objetivo."""
    plan = [("backtest", w, horizon) for w in windows] + [("next", next_window, next_days)]

    def run(pdf: pd.DataFrame) -> pd.DataFrame:
        np.random.seed(SEED)
        station, target = pdf["station"].iat[0], pdf["target"].iat[0]
        pdf = pdf.assign(date_local=pd.to_datetime(pdf["date_local"]))
        frames = {h: g.set_index("date_local").sort_index()
                  for h, g in pdf.groupby("hour_local")}
        rows: list[tuple] = []

        # hour_local siempre es entero (DAILY en las series por día y en timing/skip): una
        # columna entera con vacíos se volvería float en pandas y Arrow la rechazaría.
        def row(kind, grain, model, origin, day=None, hour=DAILY, actual=None, forecast=None,
                complete=None, scale=None, seconds=None):
            rows.append((kind, station, target, grain, model, origin, day, hour, actual,
                         forecast, complete, scale, seconds))

        for kind, w, steps in plan:
            origin = pd.Timestamp(w.origin)
            days = pd.date_range(origin, periods=steps, freq="D")
            for grain, models in (("day", DAILY_MODELS), ("hour", HOURLY_MODELS)):
                keys = [DAILY] if grain == "day" else sorted(k for k in frames if k != DAILY)
                trains = {}
                for key in keys:
                    frame = frames.get(key)
                    train = None if frame is None else frame.loc[
                        pd.Timestamp(w.train_start):origin - pd.Timedelta(days=1)]
                    if train is None or len(train) < train_days or not train["complete"].all():
                        trains = {}
                        break
                    trains[key] = train["value"].to_numpy()
                if not trains:
                    row("skip", grain, None, w.origin)
                    continue
                scale = mase_scale(trains.values())
                for model, fit in models.items():
                    started = time.perf_counter()
                    for key, y in trains.items():
                        try:
                            predicted = np.asarray(fit(y, steps), dtype=float)
                        except Exception:  # noqa: BLE001 — un ajuste que falla se cuenta
                            predicted = np.full(steps, np.nan)
                        future = frames[key].reindex(days)
                        for i, day in enumerate(days):
                            value = predicted[i]
                            forecast = None if math.isnan(value) else float(value)
                            hour = int(key)
                            if kind == "backtest":
                                actual = future["value"].iat[i]
                                done = future["complete"].iat[i]
                                row(kind, grain, model, w.origin, day.date(), hour,
                                    None if pd.isna(actual) else float(actual), forecast,
                                    None if pd.isna(done) else bool(done), scale)
                            else:
                                row(kind, grain, model, w.origin, day.date(), hour,
                                    forecast=forecast, scale=scale)
                    row("timing", grain, model, w.origin,
                        seconds=time.perf_counter() - started)
        return pd.DataFrame(rows, columns=COLUMNS)

    return run


# --- métricas -----------------------------------------------------------------------------

def metrics(backtest: DataFrame, classes: DataFrame) -> DataFrame:
    """MAE, RMSE y MASE por grano, objetivo, modelo y clase (y la clase `all`)."""
    rows = backtest.where(F.col("complete") & F.col("forecast").isNotNull()
                          & F.col("actual").isNotNull())
    err = F.col("actual") - F.col("forecast")
    per_origin = rows.groupBy("grain", "target", "station", "model", "origin").agg(
        F.avg(F.abs(err)).alias("mae"), F.sqrt(F.avg(err * err)).alias("rmse"),
        F.first("scale").alias("scale"))
    per_origin = per_origin.withColumn(
        "mase", F.when(F.col("scale") > 0, F.col("mae") / F.col("scale")))
    per_station = per_origin.groupBy("grain", "target", "station", "model").agg(
        F.avg("mae").alias("mae"), F.avg("rmse").alias("rmse"), F.avg("mase").alias("mase"))
    base = per_station.where(F.col("model") == BASELINE).select(
        "grain", "target", "station", F.col("mase").alias("base_mase"))
    joined = (per_station.join(base, ["grain", "target", "station"], "left")
              .join(classes.select("station", "target", "demand_class"),
                    ["station", "target"], "left"))
    joined = joined.unionByName(joined.withColumn("demand_class", F.lit("all")))
    beats = F.when((F.col("model") != BASELINE) & F.col("mase").isNotNull()
                   & F.col("base_mase").isNotNull(),
                   (F.col("mase") < F.col("base_mase")).cast("double"))
    return joined.groupBy("grain", "target", "model", "demand_class").agg(
        F.countDistinct("station").alias("stations"),
        F.avg("mae").alias("mae"), F.avg("rmse").alias("rmse"),
        F.avg("mase").alias("mase_mean"),
        F.percentile_approx("mase", 0.5).alias("mase_median"),
        F.avg(beats).alias("beats_baseline_share"))


def selected_models(metrics_rows: list) -> dict[tuple[str, str, str], str]:
    """Por grano, objetivo y clase, el modelo de menor MASE mediana (el ingenuo si empata)."""
    best: dict[tuple[str, str, str], tuple[float, int, str]] = {}
    for r in metrics_rows:
        if r.mase_median is None:
            continue
        key = (r.grain, r.target, r.demand_class)
        rank = (r.mase_median, 0 if r.model == BASELINE else 1, r.model)
        if key not in best or rank < best[key]:
            best[key] = rank
    return {k: v[2] for k, v in best.items()}


# --- todo junto ---------------------------------------------------------------------------

def write_table(df: DataFrame, path: str, partition: str | None = None) -> None:
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", True)
    (writer.partitionBy(partition) if partition else writer).save(path)


def run(spark: SparkSession, lake: str, sample: int | None = None, train_days: int = 182,
        origins: int = 8, horizon: int = 7, next_days: int = 42, vacuum: bool = True,
        now: datetime | None = None, force_retrain: bool = False) -> dict:
    now = now or datetime.now(UTC)
    started = time.monotonic()
    sources = {n: table_identity(spark, gold_path(lake, n))
               for n in ("demand_station_day", "demand_station_hour")}
    if any(v is None for v in sources.values()):
        raise RuntimeError("gold no tiene las dos tablas de demanda")
    settings = {"sample": sample, "train_days": train_days, "origins": origins,
                "horizon": horizon, "next_days": next_days}
    if not force_retrain:
        quick = cached_by_sources(spark, lake, sources, settings, FORECAST_TABLES)
        if quick is not None:
            return _reused(quick[1], sources, "source_versions", started, now)
    versions = {n: v["version"] for n, v in sources.items()}
    day = spark.read.format("delta").option("versionAsOf", versions["demand_station_day"]) \
        .load(gold_path(lake, "demand_station_day"))
    last = day.where("in_dim_station AND pickups_coverage = 'complete'") \
        .agg(F.max("date_local")).first()[0]
    if last is None:
        raise RuntimeError("gold no tiene días completos")
    windows = backtest_windows(last, origins, horizon, train_days)
    next_origin = last + timedelta(days=1)
    next_window = Window(next_origin, next_origin + timedelta(days=next_days - 1),
                         next_origin - timedelta(days=train_days))

    data = series(spark, lake, windows[0].train_start, last, versions)
    signature, legacy = input_signatures(data, {**settings, "last": last.isoformat()})
    previous = None if force_retrain else cached_summary(spark, lake, signature,
                                                         FORECAST_TABLES, legacy)
    if previous is not None:
        # Gold reescribió la demanda con el mismo contenido (o el estado es de 0.1.4): se
        # publica con la firma actual y las versiones nuevas, para que la próxima corrida
        # reutilice sin leer las series.
        check = "content_signature" if "code" in previous else "legacy_signature"
        save_summary(spark, lake, signature,
                     {**previous, "input_signature": signature, "source_versions": sources,
                      "settings": settings, "code": forecast_code()}, FORECAST_TABLES)
        return _reused(previous, sources, check, started, now)
    classes = demand_classes(data, last, train_days)
    write_table(classes, gold_path(lake, "demand_class"))
    classes = spark.read.format("delta").load(gold_path(lake, "demand_class"))
    labels = [(r.station, r.demand_class) for r in classes.where("target = 'pickups'").collect()]
    stations = sample_stations(labels, sample) if sample else sorted(s for s, _ in labels)
    if sample:
        data = data.where(F.col("station").isin(stations))

    out = (data.groupBy("station", "target")
           .applyInPandas(make_forecaster(windows, next_window, horizon, next_days, train_days),
                          OUTPUT)
           .persist(StorageLevel.DISK_ONLY))
    backtest = out.where("kind = 'backtest'").drop("kind", "seconds")
    write_table(backtest.withColumn("hour_local", F.when(F.col("hour_local") >= 0,
                                                    F.col("hour_local"))),
           gold_path(lake, "forecast_backtest"), "grain")
    timing = {f"{r.grain}/{r.model}": round(r.s, 1) for r in out.where("kind = 'timing'")
              .groupBy("grain", "model").agg(F.sum("seconds").alias("s")).collect()}
    skips = {f"{r.grain}": r["count"] for r in out.where("kind = 'skip'")
             .groupBy("grain").count().collect()}
    failures = {f"{r.grain}/{r.model}": r["count"] for r in out.where(
        "kind IN ('backtest', 'next') AND forecast IS NULL")
        .groupBy("grain", "model").count().collect()}

    backtest = spark.read.format("delta").load(gold_path(lake, "forecast_backtest"))
    table = metrics(backtest, classes)
    rows = table.collect()
    chosen = selected_models(rows)
    pick = F.create_map(*[F.lit(x) for k, v in sorted(chosen.items())
                          for x in ("|".join(k), v)]) if chosen else None

    def selected(class_col: str) -> F.Column:
        """El modelo elegido para la clase; si la clase no tiene (p. ej. no_demand), el de all."""
        if pick is None:
            return F.lit(False)
        model = F.coalesce(
            F.try_element_at(pick, F.concat_ws("|", "grain", "target", class_col)),
            F.try_element_at(pick, F.concat_ws("|", "grain", "target", F.lit("all"))))
        return F.coalesce(model == F.col("model"), F.lit(False))

    write_table(table.withColumn("is_baseline", F.col("model") == BASELINE)
           .withColumn("selected", selected("demand_class")),
           gold_path(lake, "forecast_metrics"))
    nxt = (out.where("kind = 'next'")
           .select("grain", "target", "station", "model", "date_local",
                   F.when(F.col("hour_local") >= 0, F.col("hour_local")).alias("hour_local"),
                   "forecast")
           .join(classes.select("station", "target", "demand_class"), ["station", "target"],
                 "left"))
    write_table(nxt.withColumn("selected", selected("demand_class")),
           gold_path(lake, "forecast_next"), "grain")
    out.unpersist()

    summary = {
        "last_complete_day": last.isoformat(),
        "windows": [[w.origin.isoformat(), w.end.isoformat()] for w in windows],
        "next": [next_window.origin.isoformat(), next_window.end.isoformat()],
        "stations": len(stations),
        "sample": sample,
        "classes": {t: dict(sorted((r.demand_class, r["count"]) for r in classes
                                   .where(F.col("target") == t).groupBy("demand_class")
                                   .count().collect())) for t in TARGETS},
        "model_seconds": dict(sorted(timing.items())),
        "skipped_windows": skips,
        "failed_forecasts": failures,
        "selected": {"|".join(k): v for k, v in sorted(chosen.items())},
        "metrics_all": sorted(
            [(r.grain, r.target, r.model, round(r.mase_median or float("nan"), 3),
              round(r.beats_baseline_share or 0, 3)) for r in rows if r.demand_class == "all"]),
    }
    if vacuum:
        summary["vacuumed"] = vacuum_tables(spark, [gold_path(lake, n) for n in FORECAST_TABLES])
    summary["seconds"] = round(time.monotonic() - started)
    summary["run_at"] = now.isoformat()
    summary.update(status="trained", trained_at=now.isoformat(),
                   input_signature=signature, source_versions=sources, settings=settings,
                   code=forecast_code())
    save_summary(spark, lake, signature, summary, FORECAST_TABLES)
    summary["seconds"] = round(time.monotonic() - started)
    return summary


def _reused(stored: dict, sources: dict, check: str, started: float, now: datetime) -> dict:
    """Lo que devuelve una corrida que reutiliza: el entrenamiento guardado, sin ajustes nuevos.

    `check` dice cómo se comprobó: `source_versions` (sin leer series), `content_signature` o
    `legacy_signature` (el estado de 0.1.4, una sola vez).
    """
    summary = dict(stored)
    summary.pop("vacuumed", None)
    summary.update(status="reused", reuse_check=check,
                   training_model_seconds=stored["model_seconds"], model_seconds={},
                   source_versions=sources, seconds=round(time.monotonic() - started),
                   run_at=now.isoformat())
    return summary


def main(argv: list[str] | None = None) -> int:
    from spark_jobs.session import get_spark, stop_spark

    parser = argparse.ArgumentParser(prog="python -m spark_jobs.forecast",
                                     description="Pronóstico con backtesting desde gold.")
    parser.add_argument("--lake", default="data/lake", help="raíz del lake (ruta o abfss://)")
    parser.add_argument("--sample", type=int, help="solo N estaciones repartidas por clase")
    parser.add_argument("--train-days", type=int, default=182)
    parser.add_argument("--origins", type=int, default=8)
    parser.add_argument("--horizon", type=int, default=7)
    parser.add_argument("--next-days", type=int, default=42)
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    parser.add_argument("--driver-memory", default="2g")
    parser.add_argument("--no-vacuum", action="store_true")
    parser.add_argument("--force-retrain", action="store_true",
                        help="recalcula aun cuando la demanda y los parámetros coincidan")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = get_spark("ecobici-forecast", {"spark.driver.memory": args.driver_memory,
                                           "spark.sql.shuffle.partitions":
                                               str(args.shuffle_partitions)})
    try:
        summary = run(spark, lake_uri(args.lake), args.sample, args.train_days, args.origins,
                      args.horizon, args.next_days, vacuum=not args.no_vacuum,
                      force_retrain=args.force_retrain)
    finally:
        stop_spark(spark)
    print(json.dumps(summary, indent=2, ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
