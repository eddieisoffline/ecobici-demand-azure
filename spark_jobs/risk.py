"""Riesgo de desabasto por estación y lista de rebalanceo, desde silver y gold (docs/riesgo.md).

    docker compose run --rm spark python -m spark_jobs.risk

Por estación (cogroup + applyInPandas) llegan sus fotos de silver de los últimos `eval_days`
días y las tasas de los pronósticos guardados en gold/forecast_issues. Cada origen usa el
pronóstico vigente ese día: el último que publicó Forecast hasta entonces, no el más reciente
(0.1.9). Para cada foto de 05:15 a 21:15 se proyectan bicis y anclajes 3 h con cada método y
se miran las fotos siguientes del feed. Los umbrales se eligen con histogramas de la partición
de calibración y se miden en la de prueba; la lista de rebalanceo es de una foto.
Al final deja en gold/live_inputs/ lo que la Function necesita para la lista en vivo.
"""
from __future__ import annotations

import argparse
import json
import logging
import time
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta

import numpy as np
import pandas as pd
from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ecobici import __version__
from ecobici.live_risk import SCHEMA as LIVE_SCHEMA
from ecobici.risk import (
    BUCKET,
    HORIZONS,
    MAX_KM,
    MIN_PRECISION,
    SCORE_CLIP,
    STEP_MIN,
    STEPS,
    StationRisk,
    average_precision,
    choose_threshold,
    horizon_minimums,
    is_origin_time,
    issue_in_force,
    longest_zero_run,
    metrics_at,
    observed_labels,
    plan_rebalancing,
    project_path,
    slot_rates,
)
from spark_jobs.forecast import write_table
from spark_jobs.gold import gold_path
from spark_jobs.silver import TZ, lake_uri, table_path, vacuum_tables

log = logging.getLogger(__name__)

METHODS = ("forecast", "seasonal_naive", "stock")
EVENTS = {  # evento -> (puntaje, etiqueta, stock que debe ser > 0 en el origen, clase)
    "empty": ("min_bikes", "observed_empty", "bikes", "class_empty"),
    "full": ("min_docks", "observed_full", "docks", "class_full"),
}
RISK_TABLES = ("stockout_risk", "risk_evaluation", "risk_evaluation_hour", "rebalance_plan")
LIVE_INPUTS = "live_inputs"
LIVE_DAYS = 8  # el job es semanal: un día de margen antes de que la lista en vivo caduque
PRECISION_TARGETS = (("empty", 3),)  # (evento, horizonte) con precisión mínima: la alarma
ISSUES = "forecast_issues"  # cada forecast_next publicado, con su hora (decisión 2026-12-07)
EVAL_DAYS = 28  # ventana de evaluación: 4 semanas, con entre semana y fin de semana en cada mitad
# Operaciones que reescriben forecast_next en el historial Delta (docs.databricks.com,
# "Work with table history": las que reportan numOutputRows).
WRITE_OPERATIONS = ("WRITE", "CREATE TABLE AS SELECT", "REPLACE TABLE AS SELECT")

GROUP_OUT = T.StructType([
    T.StructField("station", T.StringType()),
    T.StructField("station_id", T.StringType()),
    T.StructField("local_s", T.LongType()),          # hora local de la marca, en segundos
    T.StructField("method", T.StringType()),
    T.StructField("bikes", T.IntegerType()),
    T.StructField("docks", T.IntegerType()),
    T.StructField("capacity", T.IntegerType()),
    T.StructField("bikes_path", T.ArrayType(T.DoubleType())),
    T.StructField("docks_path", T.ArrayType(T.DoubleType())),
    *[T.StructField(f"min_{kind}_{h}h", T.DoubleType())
      for kind in ("bikes", "docks") for h in HORIZONS],
    *[T.StructField(f"observed_{event}_{h}h", T.BooleanType())
      for event in EVENTS for h in HORIZONS],
    T.StructField("empty_longest_run", T.IntegerType()),
    T.StructField("issue_us", T.LongType()),          # pronóstico usado; nulo en `stock`
    T.StructField("issue_fallback", T.BooleanType()),  # origen anterior al primero guardado
])
COLUMNS = [f.name for f in GROUP_OUT.fields]


def _local(seconds: int) -> datetime:
    """Segundos de la hora local (sin zona) a datetime ingenuo."""
    return datetime.fromtimestamp(int(seconds), UTC).replace(tzinfo=None)


def _local_seconds(column: F.Column) -> F.Column:
    """TIMESTAMP_NTZ local a segundos; la sesión corre en UTC (spark_jobs/session.py)."""
    return F.unix_timestamp(column.cast("timestamp"))


def _seconds_of(local: datetime) -> int:
    """Hora local ingenua a segundos, igual que `_local_seconds`."""
    return int(local.replace(tzinfo=UTC).timestamp())


def _iso_utc(micros: int) -> str:
    return datetime.fromtimestamp(micros / 1e6, UTC).isoformat(timespec="seconds")


# --- entradas -----------------------------------------------------------------------------

def latest_local_s(spark: SparkSession, lake: str) -> int | None:
    """La hora local de la última foto de silver, en segundos."""
    status = spark.read.format("delta").load(table_path(lake, "station_status"))
    latest = F.from_utc_timestamp(F.max("snapshot_ts"), TZ).cast("timestamp_ntz")
    return status.agg(_local_seconds(latest).alias("s")).first()[0]


def read_status(spark: SparkSession, lake: str, since_s: int | None = None) -> DataFrame:
    """Una foto por estación y marca de 15 min en hora local: la más cercana a la marca.

    Con el recolector cada 5 min caen 3 fotos en cada marca (desde el 2026-11-04). Se elige
    la de menor distancia a la marca y, a igual distancia, la más temprana: así la etiqueta
    "se vació" significa lo mismo con fotos cada 5 o cada 15 min, y no depende del orden de
    las filas (decisión del 2026-11-19).

    Con `since_s`, solo las marcas desde esa hora local (la ventana de evaluación).
    """
    status = spark.read.format("delta").load(table_path(lake, "station_status"))
    if since_s is not None and "snapshot_date" in status.columns:
        # snapshot_date es el día UTC: un día de margen contra la hora local.
        status = status.where(
            F.col("snapshot_date") >= F.lit(_local(since_s).date() - timedelta(days=1)))
    step = STEP_MIN * 60
    snap_s = F.unix_timestamp("snapshot_ts")
    mark_s = F.round(snap_s / step).cast("long") * step
    mark_local = F.from_utc_timestamp(F.timestamp_seconds(mark_s), TZ).cast("timestamp_ntz")
    nearest = Window.partitionBy("station", "local_s").orderBy(
        F.abs(F.col("_snap_s") - F.col("_mark_s")), F.col("snapshot_ts"))
    return (status.where(F.col("short_name").isNotNull())
            .select(F.col("short_name").alias("station"), "station_id",
                    _local_seconds(mark_local).alias("local_s"), "snapshot_ts", "capacity",
                    "num_bikes_available", "num_docks_available", "is_renting",
                    "is_installed", "is_stale", snap_s.alias("_snap_s"), mark_s.alias("_mark_s"))
            .where(F.lit(True) if since_s is None else F.col("local_s") >= since_s)
            .withColumn("_pick", F.row_number().over(nearest))
            .where(F.col("_pick") == 1)
            .drop("_pick", "_snap_s", "_mark_s"))


def sync_forecast_issues(spark: SparkSession, lake: str) -> str | None:
    """Guarda forecast_next en gold/forecast_issues si se reescribió desde el último guardado.

    Cada escritura de forecast_next (un entrenamiento de Forecast) es una publicación: su hora
    es la del commit en el historial Delta, y su día local es desde cuándo estuvo en uso. Se
    copia la tabla actual y no versiones viejas, porque en DBR 18 el time travel más allá de
    la retención de archivos (7 días) está bloqueado. Si Forecast entrena dos veces sin que
    Risk corra en medio, la primera no se guarda. Devuelve la hora (UTC) agregada, o None.
    """
    source, target = gold_path(lake, "forecast_next"), gold_path(lake, ISSUES)
    if not DeltaTable.isDeltaTable(spark, source):
        return None
    history = DeltaTable.forPath(spark, source).history()
    issued_us = (history.where(F.col("operation").isin(*WRITE_OPERATIONS))
                 .agg(F.max(F.unix_micros("timestamp"))).first()[0])
    if issued_us is None:
        # El registro (30 días) ya no trae la escritura: el commit más viejo que queda.
        issued_us = history.agg(F.min(F.unix_micros("timestamp"))).first()[0]
    if DeltaTable.isDeltaTable(spark, target):
        stored = spark.read.format("delta").load(target).agg(F.max("issue_us")).first()[0]
        if stored is not None and issued_us <= stored:
            return None
    nxt = spark.read.format("delta").load(source).where(
        "grain = 'hour' AND forecast IS NOT NULL")
    cols = ["station", "target", "date_local", "hour_local", "forecast"]
    issued = F.timestamp_micros(F.lit(issued_us))
    (nxt.where("selected").select(F.lit("forecast").alias("method"), *cols)
     .unionByName(nxt.where("model = 'seasonal_naive'").select(
         F.lit("seasonal_naive").alias("method"), *cols))
     .select(F.lit(issued_us).cast("long").alias("issue_us"), issued.alias("issued_at"),
             F.to_date(F.from_utc_timestamp(issued, TZ)).alias("valid_from"), "method", *cols)
     .write.format("delta").mode("append").partitionBy("valid_from").save(target))
    return _iso_utc(issued_us)


def read_issues(spark: SparkSession, lake: str) -> list[tuple[date, int]]:
    """Los pronósticos guardados, como (día local desde el que valen, id), en orden."""
    path = gold_path(lake, ISSUES)
    if not DeltaTable.isDeltaTable(spark, path):
        return []
    rows = spark.read.format("delta").load(path).select("valid_from", "issue_us").distinct()
    return sorted((r.valid_from, int(r.issue_us)) for r in rows.collect())


def read_rates(spark: SparkSession, lake: str, issues: set[int], first: date,
               last: date) -> DataFrame:
    """Tasas por hora de los pronósticos usados: el modelo elegido (`forecast`) y el ingenuo."""
    slot = _local_seconds(F.col("date_local").cast("timestamp_ntz")) + F.col("hour_local") * 3600
    return (spark.read.format("delta").load(gold_path(lake, ISSUES))
            .where(F.col("issue_us").isin(*sorted(issues)))
            .where(F.col("date_local").between(F.lit(first), F.lit(last)))
            .select("station", "target", "method", "issue_us", slot.alias("slot_s"),
                    "forecast"))


# --- por estación -------------------------------------------------------------------------

def make_projector(marks: set[int], issues: list[tuple[date, int]] | tuple = ()):
    """La función del cogroup: proyecciones y etiquetas de una estación.

    `issues` es la lista de read_issues, la misma para todas las estaciones: el pronóstico
    vigente se decide por día y no por lo que tenga cada estación. Si la estación no está en
    el vigente, solo queda `stock`, como pasaba en producción.
    """
    step_s = STEP_MIN * 60

    def run(status: pd.DataFrame, rates: pd.DataFrame) -> pd.DataFrame:
        if status.empty:
            return pd.DataFrame([], columns=COLUMNS)
        station = status["station"].iat[0]
        by_mark = {int(r.local_s): r for r in status.itertuples(index=False)}
        if len(by_mark) != len(status):
            # read_status deja una foto por marca: si llegan dos, la elección sería al azar.
            raise ValueError(f"{station}: más de una foto en la misma marca de 15 min")
        hourly: dict[tuple[str, str, int], dict] = {}
        for (method, target, issue), g in rates.groupby(["method", "target", "issue_us"]):
            hourly[(method, target, int(issue))] = {
                (_local(s).date(), _local(s).hour): float(v)
                for s, v in zip(g["slot_s"], g["forecast"], strict=True)}
        in_force: dict[date, tuple[int, bool] | None] = {}
        rows = []
        for t_s, r in sorted(by_mark.items()):
            origin = _local(t_s)
            if not (is_origin_time(origin) and r.is_renting and r.is_installed) or r.is_stale:
                continue
            future = []
            for k in range(1, STEPS + 1):
                f = by_mark.get(t_s + k * step_s)
                ok = t_s + k * step_s in marks and f is not None and f.is_renting \
                    and f.is_installed
                future.append(f if ok else None)
            bikes_seen = [None if f is None else f.num_bikes_available for f in future]
            docks_seen = [None if f is None else f.num_docks_available for f in future]
            empty_labels = observed_labels(bikes_seen)
            labels = empty_labels + observed_labels(docks_seen)
            run_len = None if empty_labels[-1] is None else longest_zero_run(bikes_seen)
            bikes, docks = int(r.num_bikes_available), int(r.num_docks_available)
            if origin.date() not in in_force:
                in_force[origin.date()] = issue_in_force(origin.date(), issues)
            chosen = in_force[origin.date()]
            for method in METHODS:
                issue = fallback = None
                if method == "stock":
                    bp, dp = np.full(STEPS, float(bikes)), np.full(STEPS, float(docks))
                else:
                    if chosen is None:
                        continue  # no hay pronósticos guardados: solo `stock`
                    issue, fallback = chosen
                    pick = hourly.get((method, "pickups", issue))
                    arrive = hourly.get((method, "arrivals", issue))
                    if pick is None or arrive is None:
                        continue  # sin pronóstico (p. ej. la estación 699): solo `stock`
                    p, a = slot_rates(pick, origin), slot_rates(arrive, origin)
                    if np.isnan(p).any() or np.isnan(a).any():
                        continue
                    bp, dp = project_path(bikes, p, a), project_path(docks, a, p)
                rows.append((station, r.station_id, t_s, method, bikes, docks, int(r.capacity),
                             bp.tolist(), dp.tolist(), *horizon_minimums(bp),
                             *horizon_minimums(dp), *labels, run_len, issue, fallback))
        return pd.DataFrame(rows, columns=COLUMNS)

    return run


# --- partición, histogramas y umbrales ----------------------------------------------------

def common_origins(projections: DataFrame) -> DataFrame:
    """Mismas estaciones y fotos para evaluar los tres métodos."""
    keys = (projections.where(F.col("method").isin(*METHODS))
            .groupBy("station", "local_s")
            .agg(F.countDistinct("method").alias("methods"))
            .where(F.col("methods") == len(METHODS)).select("station", "local_s"))
    return projections.join(keys, ["station", "local_s"], "left_semi")


def calibration_end(projections: DataFrame) -> date:
    """Mitad de los orígenes comunes evaluables, reservando un día para prueba."""
    per_day = (projections.where("method = 'stock' AND observed_empty_3h IS NOT NULL")
               .groupBy("date_local").count().orderBy("date_local").collect())
    if len(per_day) < 2:
        raise ValueError("Risk requiere al menos dos días de orígenes comunes evaluables")
    total = sum(r["count"] for r in per_day)
    acc = 0
    for r in per_day:
        acc += r["count"]
        if acc * 2 >= total:
            return min(r.date_local, per_day[-2].date_local)
    raise ValueError("Risk no tiene orígenes comunes evaluables")


def evaluation_origins(projections: DataFrame, cal_end: date) -> DataFrame:
    """Comparación común, sin etiquetas de calibración que alcancen días de prueba."""
    return common_origins(projections).where(
        (F.col("split") == "test") |
        (F.to_date(F.col("mark_local") + F.expr("INTERVAL 3 HOURS")) <= F.lit(cal_end)))


def _bucket(column: str) -> F.Column:
    clipped = F.greatest(F.least(F.col(column), F.lit(SCORE_CLIP[1])), F.lit(SCORE_CLIP[0]))
    return F.floor(clipped / BUCKET) * BUCKET


def histograms(df: DataFrame) -> list:
    """Positivos y negativos por método, evento, horizonte, partición, clase y cubeta."""
    parts = []
    for event, (score, label, stock, cls) in EVENTS.items():
        for h in HORIZONS:
            lab = F.col(f"{label}_{h}h")
            brief = (lab & (F.col("empty_longest_run") == 1)) if event == "empty" and h == 3 \
                else F.lit(False)
            parts.append(df.where(lab.isNotNull() & (F.col(stock) > 0)).select(
                "method", F.lit(event).alias("event"), F.lit(h).alias("horizon"), "split",
                F.coalesce(F.col(cls), F.lit("none")).alias("demand_class"),
                _bucket(f"{score}_{h}h").alias("bucket"),
                lab.cast("int").alias("pos"), brief.cast("int").alias("brief")))
    long = parts[0]
    for p in parts[1:]:
        long = long.unionByName(p)
    return (long.groupBy("method", "event", "horizon", "split", "demand_class", "bucket")
            .agg(F.sum("pos").alias("pos"), F.sum(1 - F.col("pos")).alias("neg"),
                 F.sum("brief").alias("brief"))
            .collect())


def evaluate(hist_rows: list, min_precision: float | None = MIN_PRECISION
             ) -> tuple[dict, dict, list[dict]]:
    """Umbrales (calibración, clase all), la regla con que salió cada uno y las métricas de
    cada partición y clase.

    La precisión mínima solo se pide a la alarma que se usa, vaciado a 3 h
    (PRECISION_TARGETS). Donde los métodos casi no llegan a esa precisión, la meta da
    umbrales absurdos: medido el 2026-11-02, el ingenuo la alcanzaba en llenado a 3 h con
    θ = −16.5 y 5.8 % de exhaustividad, y en vaciado a 1 h con θ = −4.5 y 3.6 %. Ahí se usa
    el máximo F1, que deja a los tres métodos comparables.
    """
    hists: dict[tuple, dict[float, list[int]]] = defaultdict(dict)
    brief: dict[tuple, int] = defaultdict(int)
    for r in hist_rows:
        for cls in (r.demand_class, "all"):
            key = (r.method, r.event, r.horizon, r.split, cls)
            cell = hists[key].setdefault(float(r.bucket), [0, 0])
            cell[0] += r.pos
            cell[1] += r.neg
            brief[key] += r.brief
    for m in METHODS:
        for e in EVENTS:
            for h in HORIZONS:
                for split in ("calibration", "test"):
                    cells = hists.get((m, e, h, split, "all"), {})
                    if not sum(pos + neg for pos, neg in cells.values()):
                        raise ValueError(f"Risk sin datos de {split}: {m}/{e}/{h}h")
    chosen = {(m, e, h): choose_threshold({b: tuple(v) for b, v in hists.get(
        (m, e, h, "calibration", "all"), {}).items()},
        min_precision if (e, h) in PRECISION_TARGETS else None)
        for m in METHODS for e in EVENTS for h in HORIZONS}
    thresholds = {k: theta for k, (theta, _) in chosen.items()}
    missing = [f"{m}/{e}/{h}h" for (m, e, h), theta in thresholds.items() if theta is None]
    if missing:
        raise ValueError("Risk sin umbral calibrable: " + ", ".join(missing))
    rules = {k: rule for k, (_, rule) in chosen.items()}
    rows = []
    for key, cells in sorted(hists.items()):
        method, event, h, split, cls = key
        hist = {b: tuple(v) for b, v in cells.items()}
        theta = thresholds[(method, event, h)]
        m = metrics_at(hist, theta)
        pos = m.tp + m.fn
        origins = pos + m.fp + m.tn
        rows.append({
            "event": event, "horizon": h, "method": method, "split": split,
            "demand_class": cls, "threshold": theta,
            "threshold_rule": rules[(method, event, h)], "origins": origins, "positives": pos,
            "base_rate": pos / origins if origins else None, "tp": m.tp, "fp": m.fp,
            "fn": m.fn, "tn": m.tn, "precision": m.precision, "recall": m.recall, "f1": m.f1,
            "average_precision": average_precision(hist),
            "brief_share": brief[key] / pos if event == "empty" and h == 3 and pos else None,
        })
    return thresholds, rules, rows


EVAL_SCHEMA = T.StructType([
    T.StructField("event", T.StringType()), T.StructField("horizon", T.IntegerType()),
    T.StructField("method", T.StringType()), T.StructField("split", T.StringType()),
    T.StructField("demand_class", T.StringType()), T.StructField("threshold", T.DoubleType()),
    T.StructField("threshold_rule", T.StringType()),
    T.StructField("origins", T.LongType()), T.StructField("positives", T.LongType()),
    T.StructField("base_rate", T.DoubleType()),
    *[T.StructField(c, T.LongType()) for c in ("tp", "fp", "fn", "tn")],
    *[T.StructField(c, T.DoubleType())
      for c in ("precision", "recall", "f1", "average_precision", "brief_share")],
])

HOUR_SCHEMA = T.StructType([
    T.StructField("event", T.StringType()), T.StructField("horizon", T.IntegerType()),
    T.StructField("method", T.StringType()), T.StructField("split", T.StringType()),
    T.StructField("hour_local", T.IntegerType()), T.StructField("threshold", T.DoubleType()),
    T.StructField("origins", T.LongType()), T.StructField("positives", T.LongType()),
    T.StructField("base_rate", T.DoubleType()), T.StructField("alarms", T.LongType()),
    T.StructField("alarm_share", T.DoubleType()),
    *[T.StructField(c, T.LongType()) for c in ("tp", "fp", "fn", "tn")],
    T.StructField("precision", T.DoubleType()), T.StructField("recall", T.DoubleType()),
])


def evaluation_by_hour(df: DataFrame, thresholds: dict, event: str = "empty",
                       horizon: int = 3) -> list[dict]:
    """La alarma por hora local del origen, con la población, las cubetas y la θ de
    `evaluate`: la suma de las horas da exactamente las cifras de `risk_evaluation`.

    Para ver si las horas con más estaciones en alarma son las que más se vacían
    (decisión del 2026-11-24, por la lista de las 15:00 del 19 con 54 % en alarma).
    """
    score, label, stock, _ = EVENTS[event]
    lab = F.col(f"{label}_{horizon}h")
    cells = (df.where(lab.isNotNull() & (F.col(stock) > 0))
             .groupBy("method", "split", F.hour("mark_local").alias("hour"),
                      _bucket(f"{score}_{horizon}h").alias("bucket"))
             .agg(F.sum(lab.cast("int")).alias("pos"),
                  F.sum(1 - lab.cast("int")).alias("neg"))
             .collect())
    hists: dict[tuple, dict[float, tuple[int, int]]] = defaultdict(dict)
    for r in cells:
        hists[(r.method, r.split, r.hour)][float(r.bucket)] = (r.pos, r.neg)
    rows = []
    for (method, split, hour), hist in sorted(hists.items()):
        theta = thresholds[(method, event, horizon)]
        m = metrics_at(hist, theta)
        origins, positives, alarms = m.tp + m.fp + m.fn + m.tn, m.tp + m.fn, m.tp + m.fp
        rows.append({
            "event": event, "horizon": horizon, "method": method, "split": split,
            "hour_local": int(hour), "threshold": theta, "origins": origins,
            "positives": positives, "base_rate": positives / origins if origins else None,
            "alarms": alarms, "alarm_share": alarms / origins if origins else None,
            "tp": m.tp, "fp": m.fp, "fn": m.fn, "tn": m.tn,
            "precision": m.precision, "recall": m.recall,
        })
    return rows


def _r3(value: float | None) -> float | None:
    return None if value is None else round(value, 3)


PLAN_SCHEMA = T.StructType([
    T.StructField("as_of", T.TimestampNTZType()), T.StructField("rank", T.IntegerType()),
    T.StructField("from_station", T.StringType()), T.StructField("from_name", T.StringType()),
    T.StructField("to_station", T.StringType()), T.StructField("to_name", T.StringType()),
    T.StructField("bikes", T.IntegerType()), T.StructField("km", T.DoubleType()),
    T.StructField("to_minutes_to_empty", T.IntegerType()),
    T.StructField("reason", T.StringType()), T.StructField("status", T.StringType()),
])


def _first_below(path: str, thresholds: dict[str, float | None]) -> F.Column:
    """Minutos hasta el primer paso bajo la θ del método de cada fila; nulo si no llega."""
    out = F.lit(None).cast("int")
    for method, theta in thresholds.items():
        if theta is None:
            continue
        idx = F.expr(f"array_position(transform({path}, x -> x < {theta}), true)")
        out = F.when((F.col("method") == method) & (idx > 0), (idx * STEP_MIN).cast("int")) \
            .otherwise(out)
    return out


def _ntz(value: datetime | None) -> F.Column:
    """Literal TIMESTAMP_NTZ desde texto: no depende de la zona del proceso ni de la sesión."""
    return F.lit(None if value is None else value.isoformat(sep=" ")).cast("timestamp_ntz")


def _below(column: str, thresholds: dict[str, float | None]) -> F.Column:
    out = F.lit(False)
    for method, theta in thresholds.items():
        if theta is not None:
            out = F.when(F.col("method") == method, F.col(column) < theta).otherwise(out)
    return out


# --- todo junto ---------------------------------------------------------------------------

def run(spark: SparkSession, lake: str, as_of: datetime | None = None,
        cal_end: date | None = None, max_km: float = MAX_KM,
        min_precision: float | None = MIN_PRECISION, vacuum: bool = True,
        now: datetime | None = None, eval_days: int = EVAL_DAYS) -> dict:
    now = now or datetime.now(UTC)
    started = time.monotonic()
    added = sync_forecast_issues(spark, lake)
    end_s = _seconds_of(as_of) if as_of is not None else latest_local_s(spark, lake)
    if end_s is None:
        raise RuntimeError("silver/station_status no tiene fotos")
    since_s = end_s - eval_days * 86400
    status = read_status(spark, lake, since_s)
    marks = {r.local_s for r in status.select("local_s").distinct().collect()}
    issues = read_issues(spark, lake)
    first, last = _local(since_s).date(), _local(end_s).date() + timedelta(days=1)
    used = {c[0] for d in range((last - first).days + 1)
            if (c := issue_in_force(first + timedelta(days=d), issues)) is not None}
    rates = read_rates(spark, lake, used, first, last)
    out = (status.groupBy("station").cogroup(rates.groupBy("station"))
           .applyInPandas(make_projector(marks, issues), GROUP_OUT)
           .withColumn("mark_local", F.timestamp_seconds("local_s").cast("timestamp_ntz"))
           .withColumn("date_local", F.to_date("mark_local"))
           .persist(StorageLevel.DISK_ONLY))
    if out.isEmpty():
        raise RuntimeError("no hay orígenes: ¿silver/station_status y gold/forecast_next?")

    common = common_origins(out)
    cal_end = cal_end or calibration_end(common)
    classes = (spark.read.format("delta").load(gold_path(lake, "demand_class"))
               .groupBy("station").pivot("target", ["pickups", "arrivals"])
               .agg(F.first("demand_class"))
               .select("station", F.col("pickups").alias("class_empty"),
                       F.col("arrivals").alias("class_full")))
    df = out.join(classes, "station", "left").withColumn(
        "split", F.when(F.col("date_local") <= F.lit(cal_end), "calibration").otherwise("test"))

    # Las etiquetas miran hasta 3 h hacia delante: purgar las que cruzan a prueba.
    evaluation = evaluation_origins(df, cal_end)
    thresholds, rules, eval_rows = evaluate(histograms(evaluation), min_precision)
    write_table(spark.createDataFrame(eval_rows, EVAL_SCHEMA), gold_path(lake, "risk_evaluation"))
    hour_rows = evaluation_by_hour(evaluation, thresholds)
    write_table(spark.createDataFrame(hour_rows, HOUR_SCHEMA),
                gold_path(lake, "risk_evaluation_hour"))

    t_empty = {m: thresholds[(m, "empty", 3)] for m in METHODS}
    t_full = {m: thresholds[(m, "full", 3)] for m in METHODS}
    last = df.where("method = 'forecast'")
    if as_of is not None:
        last = last.where(F.col("mark_local") <= _ntz(as_of))
    as_of_mark = last.agg(F.max("mark_local")).first()[0]
    risk = (df.withColumn("risk_empty_3h", _below("min_bikes_3h", t_empty))
            .withColumn("risk_full_3h", _below("min_docks_3h", t_full))
            .withColumn("minutes_to_empty", _first_below("bikes_path", t_empty))
            .withColumn("minutes_to_full", _first_below("docks_path", t_full))
            .withColumn("is_latest", F.coalesce(F.col("mark_local") == _ntz(as_of_mark),
                                                F.lit(False)))
            .withColumn("forecast_issued_at", F.timestamp_micros("issue_us"))
            .drop("local_s", "bikes_path", "docks_path", "issue_us"))
    write_table(risk, gold_path(lake, "stockout_risk"), "date_local")

    plan_rows, plan_summary = [], {}
    if as_of_mark is not None:
        dim = (spark.read.format("delta").load(table_path(lake, "dim_station"))
               .where("is_current").select("station_id", "name", "lat", "lon"))
        latest = (spark.read.format("delta").load(gold_path(lake, "stockout_risk"))
                  .where(F.col("is_latest") & (F.col("method") == "forecast"))
                  .join(dim, "station_id").collect())
        names = {r.station: r.name for r in latest}
        moves = plan_rebalancing(
            [StationRisk(r.station, r.name, r.lat, r.lon, r.bikes, r.docks, r.min_bikes_3h,
                         r.min_docks_3h, r.minutes_to_empty, r.risk_empty_3h, r.risk_full_3h)
             for r in latest],
            t_empty["forecast"], t_full["forecast"], max_km)
        plan_rows = [(as_of_mark, m.rank, m.from_station, names.get(m.from_station),
                      m.to_station, names.get(m.to_station), m.bikes, m.km,
                      m.to_minutes_to_empty, m.reason, m.status) for m in moves]
        by_status = defaultdict(lambda: [0, 0])
        for m in moves:
            by_status[m.status][0] += 1
            by_status[m.status][1] += m.bikes
        plan_summary = {
            "stations": len(latest),
            "risk_empty": sum(r.risk_empty_3h for r in latest),
            "risk_full": sum(r.risk_full_3h for r in latest),
            "moves_and_bikes": {k: v for k, v in sorted(by_status.items())},
        }
    write_table(spark.createDataFrame(plan_rows, PLAN_SCHEMA), gold_path(lake, "rebalance_plan"))
    live = None
    if as_of_mark is not None:
        live = export_live_inputs(spark, lake, status, as_of_mark, t_empty["forecast"],
                                  t_full["forecast"], max_km, now)

    counts = {f"{r.method}": r["count"] for r in out.groupBy("method").count().collect()}
    valid_from = {issue: day for day, issue in issues}
    issue_use = [[_iso_utc(r.issue_us), valid_from[r.issue_us].isoformat(), r.issue_fallback,
                  r["count"]]
                 for r in out.where("method = 'forecast'").groupBy("issue_us", "issue_fallback")
                 .count().orderBy("issue_us", "issue_fallback").collect()]
    out.unpersist()
    test_all = sorted(
        (r["event"], r["horizon"], r["method"], r["origins"], r["positives"],
         *[None if r[k] is None else round(r[k], 3)
           for k in ("precision", "recall", "f1", "average_precision")])
        for r in eval_rows if r["split"] == "test" and r["demand_class"] == "all")
    brief = {f"{r['method']}/{r['split']}": round(r["brief_share"], 3) for r in eval_rows
             if r["brief_share"] is not None and r["demand_class"] == "all"}
    summary = {
        "calibration_end": None if cal_end is None else cal_end.isoformat(),
        "as_of": None if as_of_mark is None else as_of_mark.isoformat(),
        "window": [_local(since_s).isoformat(), _local(end_s).isoformat()],
        # Pronósticos guardados: el agregado en esta corrida y, por cada uno que se usó,
        # [publicado (UTC), vigente desde, respaldo, orígenes del modelo elegido].
        "forecast_issues": {"added": added, "stored": len(issues), "used": issue_use},
        "origins_by_method": counts,
        "evaluation_population": "common_station_origin",
        "min_precision": min_precision,
        "thresholds": {f"{m}/{e}/{h}h": t for (m, e, h), t in sorted(thresholds.items())},
        "threshold_rules": {f"{m}/{e}/{h}h": r for (m, e, h), r in sorted(rules.items())},
        "test_all": test_all,
        "brief_share_empty_3h": brief,
        # La alarma que se usa (vaciado a 3 h): precisión y exhaustividad en calibración y prueba.
        "alarm_empty_3h": {f"{r['method']}/{r['split']}": [_r3(r["precision"]), _r3(r["recall"])]
                           for r in eval_rows if r["event"] == "empty"
                           and r["horizon"] == 3 and r["demand_class"] == "all"},
        # Por hora local, en prueba y con el modelo elegido: [hora, orígenes, tasa de vaciado,
        # proporción en alarma, precisión, exhaustividad].
        "empty_3h_by_hour": [
            [r["hour_local"], r["origins"], _r3(r["base_rate"]), _r3(r["alarm_share"]),
             _r3(r["precision"]), _r3(r["recall"])]
            for r in hour_rows if r["method"] == "forecast" and r["split"] == "test"],
        "plan": plan_summary,
        "live_inputs": live,
    }
    if vacuum:
        summary["vacuumed"] = vacuum_tables(spark, [gold_path(lake, n) for n in RISK_TABLES])
    summary["seconds"] = round(time.monotonic() - started)
    summary["run_at"] = now.isoformat()
    return summary


def export_live_inputs(spark: SparkSession, lake: str, status: DataFrame, as_of_mark: datetime,
                       theta_empty: float | None, theta_full: float | None, max_km: float,
                       now: datetime) -> dict:
    """Las entradas de la lista en vivo (ecobici.live_risk): una fila JSON por estación.

    Tasas por hora del modelo elegido desde el día del corte hasta LIVE_DAYS después (o hasta
    donde llegue forecast_next), coordenadas de dim_station y los umbrales a 3 h del método
    `forecast`. Las mismas estaciones que la lista del job: las que tienen foto en el corte.
    """
    first = as_of_mark.date()
    rates = (spark.read.format("delta").load(gold_path(lake, "forecast_next"))
             .where("grain = 'hour' AND selected AND forecast IS NOT NULL")
             .where(F.col("date_local").between(F.lit(first),
                                                F.lit(first + timedelta(days=LIVE_DAYS))))
             .groupBy("station", "date_local", "hour_local")
             .pivot("target", ["pickups", "arrivals"]).agg(F.first("forecast")))
    horizon_end = rates.agg(F.max("date_local")).first()[0]
    if horizon_end is None:
        log.warning("forecast_next no tiene tasas desde %s: no hay lista en vivo", first)
        return {"stations": 0}
    per_station = rates.groupBy("station").agg(F.sort_array(F.collect_list(F.struct(
        F.col("date_local").cast("string").alias("date"),
        F.col("hour_local").cast("int").alias("hour"),
        "pickups", "arrivals"))).alias("rates"))
    mark_s = int(as_of_mark.replace(tzinfo=UTC).timestamp())
    ids = status.where(F.col("local_s") == mark_s).select("station", "station_id").distinct()
    dim = (spark.read.format("delta").load(table_path(lake, "dim_station"))
           .where("is_current").select("station_id", "name", "lat", "lon"))
    rows = (per_station.join(ids, "station").join(dim, "station_id").select(
        F.lit(LIVE_SCHEMA).alias("schema"), F.lit(now.isoformat()).alias("generated_at"),
        F.lit(as_of_mark.isoformat()).alias("as_of"),
        F.lit(horizon_end.isoformat()).alias("horizon_end"),
        F.lit(theta_empty).cast("double").alias("theta_empty"),
        F.lit(theta_full).cast("double").alias("theta_full"),
        F.lit(float(max_km)).alias("max_km"), F.lit(__version__).alias("package"),
        "station", "station_id", "name", "lat", "lon", "rates"))
    rows.coalesce(1).write.mode("overwrite").json(gold_path(lake, LIVE_INPUTS))
    stations = spark.read.json(gold_path(lake, LIVE_INPUTS)).count()
    return {"stations": stations, "horizon_end": horizon_end.isoformat()}


def main(argv: list[str] | None = None) -> int:
    from spark_jobs.session import get_spark, stop_spark

    parser = argparse.ArgumentParser(prog="python -m spark_jobs.risk",
                                     description="Riesgo de desabasto y lista de rebalanceo.")
    parser.add_argument("--lake", default="data/lake", help="raíz del lake (ruta o abfss://)")
    parser.add_argument("--as-of", type=datetime.fromisoformat,
                        help="hora local de la lista (AAAA-MM-DDTHH:MM); por defecto la última")
    parser.add_argument("--calibration-end", type=date.fromisoformat,
                        help="último día de calibración; por defecto, la mitad de los orígenes")
    parser.add_argument("--max-km", type=float, default=MAX_KM)
    parser.add_argument("--eval-days", type=int, default=EVAL_DAYS,
                        help="días de fotos que se evalúan, hasta --as-of o la última foto")
    parser.add_argument("--min-precision", type=float, default=MIN_PRECISION,
                        help="precisión mínima en calibración; 0 = máximo F1")
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    parser.add_argument("--driver-memory", default="2g")
    parser.add_argument("--no-vacuum", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = get_spark("ecobici-risk", {"spark.driver.memory": args.driver_memory,
                                       "spark.sql.shuffle.partitions":
                                           str(args.shuffle_partitions)})
    try:
        summary = run(spark, lake_uri(args.lake), args.as_of, args.calibration_end,
                      args.max_km, args.min_precision or None, vacuum=not args.no_vacuum,
                      eval_days=args.eval_days)
    finally:
        stop_spark(spark)
    print(json.dumps(summary, indent=2, ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
