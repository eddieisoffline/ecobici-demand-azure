"""Capa silver en Delta desde bronze: dim_station, station_status, trips y trips_loads.

Del feed GBFS solo se leen los días nuevos (silver/gbfs_state dice hasta dónde se cargó).

Corre en el contenedor de docker/spark (y en Databricks, en el job semanal):

    docker compose run --rm spark python -m spark_jobs.silver --lake data/lake

Columnas, reglas y decisiones: docs/silver.md.
"""
from __future__ import annotations

import argparse
import json
import logging
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.errors import AnalysisException
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ecobici.contracts import (
    DEFAULT,
    ERROR,
    GBFS_INTERVAL_S,
    SERVICE_CLOSES,
    SERVICE_OPENS,
    STALE_AFTER_S,
    Incident,
    Thresholds,
    apply_known_issues,
    check_gbfs,
    check_month_series,
    check_trips_columns,
    check_trips_month,
    has_errors,
    scope_epoch,
)
from ecobici.gbfs import COUNT_FIELDS, RECOVERIES
from ecobici.trips import (
    CANONICAL,
    DROPOFF_DATE,
    DROPOFF_STATION,
    DROPOFF_TIME,
    NEW_SYSTEM_FROM,
    NULL,
    PICKUP_DATE,
    PICKUP_STATION,
    PICKUP_TIME,
    canonical_header,
    double_station_halves,
)
from ecobici.trips_ingest import version_dir
from spark_jobs.contracts import (
    add_contract_args,
    contract_settings,
    empty_month,
    is_placeholder,
    reevaluated_condition,
    snapshot_metrics,
    summarize,
    trips_metrics,
    write_incidents,
)
from spark_jobs.run_state import read_state, table_identity, write_state

log = logging.getLogger(__name__)

TZ = "America/Mexico_City"
DATE_FORMAT = "d/M/yyyy"
TIMESTAMP_FORMAT = "d/M/yyyy H:m:s"

MANIFEST_GLOB = "bronze/trips/month=*/sha256=*/manifest.json"
STATUS_GLOB = "bronze/gbfs/station_status/date=*/hour=*/*.json.gz"
RECOVERIES_GLOB = f"{RECOVERIES}/*.json"

GBFS_STATE = "gbfs_state"
INFORMATION_TABLE = "station_information"
# La ventana empieza dos días UTC antes de lo último cargado. El último día local cargado
# quedó a medias y puede empezar el día UTC anterior; el otro día es su contexto: los
# contratos comparan contra el día anterior completo.
LOOKBACK = timedelta(days=2)
# Una recuperación que se cruzó con la corrida anterior se vuelve a leer.
RECOVERY_OVERLAP = timedelta(hours=1)

FLAG_FIELDS = ("is_installed", "is_renting", "is_returning")  # 0/1 en el feed


def _feed_schema(fields: list[T.StructField]) -> T.StructType:
    station = T.StructType(fields)
    data = T.StructType([T.StructField("stations", T.ArrayType(station))])
    return T.StructType([T.StructField("last_updated", T.LongType()),
                         T.StructField("data", data)])


INFORMATION_SCHEMA = _feed_schema([
    T.StructField("station_id", T.StringType()),
    T.StructField("short_name", T.StringType()),
    T.StructField("name", T.StringType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("capacity", T.IntegerType()),
])
STATUS_SCHEMA = _feed_schema(
    [T.StructField("station_id", T.StringType())]
    + [T.StructField(name, T.IntegerType()) for name in COUNT_FIELDS + FLAG_FIELDS]
    + [T.StructField("last_reported", T.LongType())]
)
VERSIONED = ("short_name", "name", "lat", "lon", "capacity")
REFRESH_S = 120  # el recolector vuelve a bajar station_information en la misma corrida


def table_path(lake: str, name: str) -> str:
    return f"{lake}/silver/{name}"


def _missing(exc: AnalysisException) -> bool:
    text = str(exc)
    return "PATH_NOT_FOUND" in text or "Path does not exist" in text


def _read_feed(spark: SparkSession, lake: str, pattern: str, schema: T.StructType
               ) -> DataFrame | None:
    """Una fila por estación y foto: `last_updated` más los campos de la estación."""
    try:
        docs = spark.read.schema(schema).option("multiLine", True).json(f"{lake}/{pattern}")
        _ = docs.schema  # en Spark Connect la ruta se revisa hasta aquí, no en json()
    except AnalysisException as exc:
        if _missing(exc):
            return None
        raise
    return docs.select("last_updated", F.explode("data.stations").alias("s")).select(
        "last_updated", "s.*")


# --- qué fotos leer ----------------------------------------------------------------------

def feed_glob(feed: str, start: date | None, now: datetime) -> str:
    """Las fotos de `feed` desde el día UTC `start` hasta mañana, o todas si es None."""
    days = "*"
    if start is not None:
        last = max(now.astimezone(UTC).date(), start) + timedelta(days=1)
        listed = (start + timedelta(days=n) for n in range((last - start).days + 1))
        days = "{" + ",".join(d.isoformat() for d in listed) + "}"
    return f"bronze/gbfs/{feed}/date={days}/hour=*/*.json.gz"


def _recovered_since(spark: SparkSession, lake: str, since: datetime) -> list[date]:
    """El día más viejo de cada `ecobici gbfs-recover` desde `since`."""
    try:
        rows = spark.read.schema("recovered_at string, oldest_day string") \
            .option("multiLine", True).json(f"{lake}/{RECOVERIES_GLOB}").collect()
    except AnalysisException as exc:
        if _missing(exc):
            return []
        raise
    return [date.fromisoformat(r.oldest_day) for r in rows
            if datetime.fromisoformat(r.recovered_at) >= since]


def _table_ids(spark: SparkSession, lake: str) -> dict:
    tables = {name: table_identity(spark, table_path(lake, name))
              for name in ("station_status", INFORMATION_TABLE)}
    return {name: identity and identity["id"] for name, identity in tables.items()}


def gbfs_start(spark: SparkSession, lake: str, since: date | None = None
               ) -> tuple[date | None, str]:
    """Primer día UTC que hay que leer del feed, o None para leer todo, y por qué.

    Es una sola ventana continua desde lo más viejo que falte: lo último cargado, las fotos
    recuperadas desde la corrida anterior o el día que se pida.
    """
    state = read_state(spark, table_path(lake, GBFS_STATE))
    if state is None:
        return None, "sin estado de una corrida anterior"
    if state.outputs != _table_ids(spark, lake):
        return None, "station_status o station_information se reemplazaron"
    days = {"lo último cargado": date.fromisoformat(state.summary["loaded_until"])}
    run_at = datetime.fromisoformat(state.summary["run_at"])
    if recovered := _recovered_since(spark, lake, run_at - RECOVERY_OVERLAP):
        days["fotos recuperadas"] = min(recovered)
    if since is not None:
        days["--gbfs-from"] = since
    reason = min(days, key=days.get)
    return days[reason] - LOOKBACK, f"desde {reason} ({days[reason]})"


def update_information(spark: SparkSession, lake: str, start: date | None, now: datetime
                       ) -> DataFrame | None:
    """silver/station_information: todas las fotos de station_information, en Delta.

    Reemplaza los días leídos por lo que hay en bronze. dim_station se sigue armando con
    todo el histórico, pero sin volver a abrir un JSON por foto.
    """
    docs = _read_feed(spark, lake, feed_glob(INFORMATION_TABLE, start, now), INFORMATION_SCHEMA)
    if docs is None:
        return None
    path = table_path(lake, INFORMATION_TABLE)
    writer = docs.withColumn("snapshot_date", F.to_date(F.timestamp_seconds("last_updated"))) \
        .write.format("delta").mode("overwrite")
    if start is None:
        writer.option("overwriteSchema", True).save(path)
    else:
        writer.option("replaceWhere", f"snapshot_date >= '{start}'").save(path)
    return spark.read.format("delta").load(path)


# --- dim_station -------------------------------------------------------------------------

def build_dim_station(information: DataFrame) -> DataFrame:
    """Versiones de cada estación (por `station_id`) desde todas las fotos de station_information.

    Una versión nueva empieza cuando cambia `short_name`, nombre, coordenadas o capacidad, o
    cuando la estación vuelve después de faltar en una foto. `valid_to` es la primera foto en
    que la versión ya no está; nulo si sigue vigente.
    """
    snapshots = information.select("last_updated").distinct().withColumn(
        "snap", F.row_number().over(Window.orderBy("last_updated")))
    rows = information.join(snapshots, "last_updated")
    w = Window.partitionBy("station_id").orderBy("snap")
    changed = F.lag("snap").over(w).isNull() | (F.lag("snap").over(w) != F.col("snap") - 1)
    for name in VERSIONED:
        changed = changed | ~F.col(name).eqNullSafe(F.lag(name).over(w))
    rows = rows.withColumn("new_version", changed.cast("int")).withColumn(
        "version", F.sum("new_version").over(w.rowsBetween(Window.unboundedPreceding, 0)))
    versions = rows.groupBy("station_id", "version", *VERSIONED).agg(
        F.min("last_updated").alias("from_ts"), F.max("snap").alias("last_snap"))
    closing = snapshots.select(F.col("snap").alias("close_snap"),
                               F.col("last_updated").alias("to_ts"))
    versions = versions.join(closing, F.col("last_snap") + 1 == F.col("close_snap"), "left")
    return versions.select(
        "station_id", "short_name", "name", "lat", "lon", "capacity",
        F.col("version").cast("int").alias("version"),
        F.timestamp_seconds("from_ts").alias("valid_from"),
        F.timestamp_seconds("to_ts").alias("valid_to"),
        F.col("to_ts").isNull().alias("is_current"),
    )


# --- station_status ----------------------------------------------------------------------

def build_station_status(status: DataFrame, dim: DataFrame) -> DataFrame:
    """Una fila por estación y foto, con el short_name y la capacidad vigentes a esa hora.

    Si la foto no cuadra con la versión vigente (bicis + anclajes != capacidad) y sí con la
    siguiente versión, cuando esta empieza a lo más REFRESH_S después, se usa la siguiente.
    Es el caso en que el recolector volvió a bajar station_information segundos después de la
    foto y la validó contra esa (docs/recolector_gbfs.md); ya pasó el 2026-10-19.
    """
    total = sum((F.col(f"s.{name}") for name in COUNT_FIELDS[1:]), F.col(f"s.{COUNT_FIELDS[0]}"))
    s = status.withColumn("snapshot_ts", F.timestamp_seconds("last_updated")).alias("s")
    versions = dim.select("station_id", "short_name", "capacity", "valid_from", "valid_to")
    c, n = versions.alias("c"), versions.alias("n")
    in_force = ((F.col("s.station_id") == F.col("c.station_id"))
                & (F.col("s.snapshot_ts") >= F.col("c.valid_from"))
                & (F.col("c.valid_to").isNull() | (F.col("s.snapshot_ts") < F.col("c.valid_to"))))
    refreshed = ((F.col("s.station_id") == F.col("n.station_id"))
                 & (F.col("n.valid_from") > F.col("s.snapshot_ts"))
                 & (F.col("n.valid_from")
                    <= F.col("s.snapshot_ts") + F.expr(f"INTERVAL {REFRESH_S} SECONDS")))
    use_next = F.coalesce(~total.eqNullSafe(F.col("c.capacity"))
                          & (total == F.col("n.capacity")), F.lit(False))
    first = Window.partitionBy("s.snapshot_ts", "s.station_id").orderBy(
        F.col("n.valid_from").asc_nulls_last())
    rows = s.join(c, in_force, "left").join(n, refreshed, "left").select(
        F.to_date("s.snapshot_ts").alias("snapshot_date"),
        "s.snapshot_ts", "s.station_id",
        F.when(use_next, F.col("n.short_name")).otherwise(F.col("c.short_name")).alias(
            "short_name"),
        F.when(use_next, F.col("n.capacity")).otherwise(F.col("c.capacity")).alias("capacity"),
        *[F.col(f"s.{name}") for name in COUNT_FIELDS],
        *[(F.col(f"s.{name}") == 1).alias(name) for name in FLAG_FIELDS],
        F.timestamp_seconds("s.last_reported").alias("last_reported"),
        F.row_number().over(first).alias("_rank"),
    )
    local = F.from_utc_timestamp("snapshot_ts", TZ).cast("timestamp_ntz")
    clock = F.date_format("snapshot_local", "HH:mm")
    closed = (clock >= f"{SERVICE_CLOSES:%H:%M}") & (clock < f"{SERVICE_OPENS:%H:%M}")
    age = F.unix_timestamp("snapshot_ts") - F.unix_timestamp("last_reported")
    # Se marcan, no se descartan: los contratos cuentan los avisos (docs/contratos.md).
    return (rows.where("_rank = 1").drop("_rank")
            .withColumn("snapshot_local", local)
            .withColumn("in_service_hours", ~closed)
            .withColumn("is_stale", F.coalesce(age > STALE_AFTER_S, F.lit(False))))


STATUS_KEYS = ("snapshot_date", "snapshot_ts", "station_id")


def _same_columns(spark: SparkSession, path: str, df: DataFrame) -> bool:
    return (DeltaTable.isDeltaTable(spark, path)
            and spark.read.format("delta").load(path).columns == df.columns)


def merge_station_status(spark: SparkSession, df: DataFrame, path: str,
                         start: date | None = None) -> dict:
    """Inserta fotos nuevas y corrige short_name o capacidad si dim_station cambió.

    Si la tabla tiene otras columnas (p. ej. de antes de los contratos), se reconstruye
    completa desde bronze: silver siempre se puede rehacer. Con `start`, `df` solo trae las
    fotos desde ese día: crear o reconstruir la tabla con eso perdería el histórico, y falla.
    """
    if start is not None and not _same_columns(spark, path, df):
        raise RuntimeError(f"{path} no existe o tiene otras columnas: hay que leer todas las "
                           f"fotos de bronze, no solo desde {start}")
    exists = DeltaTable.isDeltaTable(spark, path)
    if exists and spark.read.format("delta").load(path).columns != df.columns:
        # Una columna TIMESTAMP_NTZ nueva en una tabla que ya existe exige activar la
        # característica a mano; al crear una tabla se activa sola.
        spark.sql(f"ALTER TABLE delta.`{path}` "
                  "SET TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')")
        df.write.format("delta").mode("overwrite").option("overwriteSchema", True) \
            .partitionBy("snapshot_date").save(path)
        return {"inserted": spark.read.format("delta").load(path).count(), "updated": 0,
                "rebuilt": True}
    if not exists:
        df.write.format("delta").partitionBy("snapshot_date").save(path)
        return {"inserted": spark.read.format("delta").load(path).count(), "updated": 0}
    table = DeltaTable.forPath(spark, path)
    before = table.history(1).first().version
    on = " AND ".join(f"t.{k} = u.{k}" for k in STATUS_KEYS)
    if start is not None:  # sin abrir las particiones anteriores de la tabla
        on += f" AND t.snapshot_date >= '{start}'"
    differs = "NOT (t.short_name <=> u.short_name AND t.capacity <=> u.capacity)"
    table.alias("t").merge(df.alias("u"), on).whenMatchedUpdateAll(differs) \
        .whenNotMatchedInsertAll().execute()
    own = _own_commit(table, before, "MERGE")
    metrics = (own.operationMetrics or {}) if own else {}  # sin cambios puede no haber commit
    return {"inserted": int(metrics.get("numTargetRowsInserted", 0)),
            "updated": int(metrics.get("numTargetRowsUpdated", 0))}


def _own_commit(table: DeltaTable, after_version: int, operation: str):
    """El primer commit `operation` posterior a `after_version`, o None.

    No sirve leer el último commit: en Databricks la compactación automática (`OPTIMIZE` con
    `auto = true`, siempre activa para MERGE, UPDATE y DELETE) confirma sus lotes después de
    la escritura, y en la corrida del 2026-12-14 lo hizo mientras ya corría la siguiente
    operación. Como el job es el único que escribe en silver, no hay otro `operation`.
    """
    after = table.history().where((F.col("version") > after_version)
                                  & (F.col("operation") == operation))
    return after.orderBy("version").first()


def delete_placeholders(spark: SparkSession, path: str) -> int:
    """Borra de station_status las filas con el registro vacío del feed (EC-15).

    Las de bronze ya no entran; esto quita las que entraron antes, cuando la capacidad
    publicada a esa hora también era 0 y la foto cuadraba. Con `last_reported` en la
    condición, la omisión de archivos por estadísticas solo abre los que tienen uno de 1970.

    Cuenta antes de borrar, sin leer el historial. En la corrida del 2026-12-14 el DELETE sí
    registró `numDeletedRows` = 380, pero el último commit ya era un `OPTIMIZE` de la
    compactación automática que disparó el MERGE, y el contador anterior reportó 0. La
    cuenta es exacta porque el job es el único que escribe en silver.
    """
    if not DeltaTable.isDeltaTable(spark, path):
        return 0
    found = spark.read.format("delta").load(path).where(is_placeholder()).count()
    if found:
        DeltaTable.forPath(spark, path).delete(is_placeholder())
    return found


# --- trips -------------------------------------------------------------------------------

def station_id(column: str) -> Column:
    """Igual que ecobici.trips.normalize_station_id: 1 o 2 dígitos a 3; NULL y vacío, nulo."""
    v = F.trim(F.col(column))
    return (F.when(v.isNull() | (v == "") | (v == NULL), F.lit(None).cast("string"))
            .when(v.rlike("^[0-9]{1,2}$"), F.lpad(v, 3, "0"))
            .otherwise(v))


def _day(column: str) -> Column:
    # dd/mm/aa (2022-09) → dd/mm/20aa
    return F.regexp_replace(F.trim(F.col(column)), r"^(\d{1,2}/\d{1,2}/)(\d{2})$", "$120$2")


def local_timestamp(day: str, clock: str) -> Column:
    """Fecha y hora del CSV como hora local; nulo si no se puede leer (p. ej. `47:14.4`).

    try_to_timestamp y no to_timestamp: con ANSI (por defecto en Spark 4) el segundo falla.
    """
    time = F.regexp_replace(F.trim(F.col(clock)), r"\..*$", "")  # sin fracción de segundo
    return F.try_to_timestamp(F.concat_ws(" ", _day(day), time), F.lit(TIMESTAMP_FORMAT))


def local_date(day: str) -> Column:
    return F.to_date(F.try_to_timestamp(_day(day), F.lit(DATE_FORMAT)))


def read_trips_csv(spark: SparkSession, path: str, columns: list[str]) -> DataFrame:
    """El CSV con sus 9 columnas en texto y nombres canónicos, por posición.

    `columns` es el encabezado original (el del manifiesto, sin BOM). Con un esquema
    explícito, Spark salta la primera línea y asigna las columnas por posición; los alias
    se resuelven después con canonical_header.
    """
    schema = T.StructType([T.StructField(n, T.StringType()) for n in columns])
    raw = (spark.read.schema(schema).option("header", True).option("quote", '"')
           .option("escape", '"').option("mode", "PERMISSIVE").csv(path))
    return raw.select(*[F.col(f"`{n}`") for n in columns]).toDF(
        *canonical_header(columns)).select(*CANONICAL)


def normalize_trips(raw: DataFrame, file_month: str, sha256: str,
                    halves: dict[str, str]) -> DataFrame:
    """Las columnas de silver.trips. Se quedan fuera género, edad y bici."""
    pickup = local_timestamp(PICKUP_DATE, PICKUP_TIME)
    dropoff = local_timestamp(DROPOFF_DATE, DROPOFF_TIME)
    df = raw.select(
        station_id(PICKUP_STATION).alias("_pickup_station"),
        station_id(DROPOFF_STATION).alias("_dropoff_station"),
        local_date(PICKUP_DATE).alias("pickup_date"),
        pickup.cast("timestamp_ntz").alias("pickup_local"),
        F.to_utc_timestamp(pickup, TZ).alias("pickup_at"),
        local_date(DROPOFF_DATE).alias("dropoff_date"),
        dropoff.cast("timestamp_ntz").alias("dropoff_local"),
        F.to_utc_timestamp(dropoff, TZ).alias("dropoff_at"),
    )
    if halves:
        mapping = F.create_map(*[F.lit(x) for pair in sorted(halves.items()) for x in pair])

        def remap(c: str) -> Column:
            return F.coalesce(F.try_element_at(mapping, F.col(c)), F.col(c))
    else:
        def remap(c: str) -> Column:
            return F.col(c)
    pick, drop = remap("_pickup_station"), remap("_dropoff_station")
    duration = F.unix_timestamp("dropoff_at") - F.unix_timestamp("pickup_at")
    remapped = ~pick.eqNullSafe(F.col("_pickup_station")) | ~drop.eqNullSafe(
        F.col("_dropoff_station"))
    return df.select(
        F.lit(file_month).alias("file_month"),
        pick.alias("pickup_station"),
        drop.alias("dropoff_station"),
        "pickup_date", "pickup_local", "pickup_at",
        "dropoff_date", "dropoff_local", "dropoff_at",
        duration.alias("duration_s"),
        (F.col("pickup_at").isNotNull() & F.col("dropoff_at").isNotNull()).alias("has_time"),
        F.coalesce((duration >= 0) & (duration < 60), F.lit(False)).alias("is_under_1min"),
        F.coalesce(duration > 86_400, F.lit(False)).alias("is_over_24h"),
        F.coalesce(pick == drop, F.lit(False)).alias("same_station"),
        remapped.alias("station_remapped"),
        F.lit(sha256).alias("source_sha256"),
    )


def latest_manifests(spark: SparkSession, lake: str) -> dict[str, dict]:
    """El manifiesto más reciente de cada mes en bronze (por `ingested_at`)."""
    try:
        docs = spark.read.text(f"{lake}/{MANIFEST_GLOB}", wholetext=True).select("value")
    except AnalysisException as exc:
        if _missing(exc):
            return {}
        raise
    latest: dict[str, dict] = {}
    for row in docs.collect():
        m = json.loads(row.value)
        if m["month"] not in latest or m["ingested_at"] > latest[m["month"]]["ingested_at"]:
            latest[m["month"]] = m
    return latest


LOADS_SCHEMA = T.StructType([
    T.StructField("file_month", T.StringType()),
    T.StructField("source_sha256", T.StringType()),
    T.StructField("file_name", T.StringType()),
    T.StructField("status", T.StringType()),          # loaded o discarded_old_system
    T.StructField("manifest_rows", T.LongType()),
    T.StructField("rows_read", T.LongType()),
    T.StructField("duplicates_dropped", T.LongType()),
    T.StructField("rows_written", T.LongType()),
    T.StructField("remapped_trips", T.LongType()),
    T.StructField("processed_at", T.TimestampType()),
])


def _record_load(spark: SparkSession, lake: str, record: dict) -> None:
    path = table_path(lake, "trips_loads")
    df = spark.createDataFrame([record], LOADS_SCHEMA)
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").save(path)
        return
    DeltaTable.forPath(spark, path).alias("t").merge(df.alias("u"), "t.file_month = u.file_month") \
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()


def load_trips_month(spark: SparkSession, lake: str, manifest: dict, halves: dict[str, str],
                     short_names: set[str], now: datetime, thresholds: Thresholds = DEFAULT,
                     ) -> tuple[dict, list[Incident]]:
    """Reemplaza el mes en silver.trips con la versión de bronze, si pasa los contratos.

    Con un error (docs/contratos.md) el mes no se escribe y queda `rejected` en trips_loads.
    """
    month, sha256 = manifest["month"], manifest["sha256"]
    record = {"file_month": month, "source_sha256": sha256, "file_name": manifest["file_name"],
              "manifest_rows": manifest["rows"], "processed_at": now}
    nothing = {"rows_read": 0, "duplicates_dropped": 0, "rows_written": 0, "remapped_trips": 0}
    if month < NEW_SYSTEM_FROM:
        record |= {"status": "discarded_old_system"} | nothing
        log.info("%s: sistema anterior, se descartan %s viajes", month, f"{manifest['rows']:,}")
        _record_load(spark, lake, record)
        return record, []
    incidents = check_trips_columns(month, manifest["columns"])
    if has_errors(incidents):
        return _reject(spark, lake, record | nothing, incidents), incidents
    path = table_path(lake, "trips")
    csv_path = f"{lake}/{version_dir(month, sha256)}/{manifest['file_name']}"
    raw = read_trips_csv(spark, csv_path, manifest["columns"])
    rows_read = raw.count()
    silver = normalize_trips(raw.dropDuplicates(), month, sha256, halves) \
        .persist(StorageLevel.DISK_ONLY)  # se lee dos veces: métricas y escritura
    try:
        found = trips_metrics(silver, short_names, {month: rows_read}, {month: manifest["rows"]})
        metrics = found[0] if found else empty_month(month, rows_read, manifest["rows"])
        incidents = apply_known_issues(check_trips_month(metrics, thresholds))
        if has_errors(incidents):
            record |= nothing | {"rows_read": rows_read,
                                 "duplicates_dropped": rows_read - metrics.rows}
            return _reject(spark, lake, record, incidents), incidents
        if DeltaTable.isDeltaTable(spark, path):
            silver.write.format("delta").mode("overwrite") \
                .option("replaceWhere", f"file_month = '{month}'").save(path)
        else:
            silver.write.format("delta").partitionBy("file_month").save(path)
    finally:
        silver.unpersist()
    written = spark.read.format("delta").load(path).where(F.col("file_month") == month)
    counts = written.agg(F.count("*").alias("n"),
                         F.sum(F.col("station_remapped").cast("long")).alias("remapped")).first()
    record |= {"status": "loaded", "rows_read": rows_read,
               "duplicates_dropped": rows_read - counts.n, "rows_written": counts.n,
               "remapped_trips": counts.remapped or 0}
    _record_load(spark, lake, record)
    log.info("%s: %s viajes en silver (%s duplicados, %s con mitad convertida)", month,
             f"{counts.n:,}", record["duplicates_dropped"], record["remapped_trips"])
    return record, incidents


def _reject(spark: SparkSession, lake: str, record: dict, incidents: list[Incident]) -> dict:
    record = record | {"status": "rejected"}
    _record_load(spark, lake, record)
    log.error("%s rechazado por contratos: %s", record["file_month"],
              "; ".join(i.message for i in incidents if i.level == ERROR))
    return record


def loaded_months(spark: SparkSession, lake: str) -> dict[str, str]:
    """Meses ya resueltos y su sha256. Un mes rechazado se vuelve a revisar cada corrida."""
    path = table_path(lake, "trips_loads")
    if not DeltaTable.isDeltaTable(spark, path):
        return {}
    rows = spark.read.format("delta").load(path).where("status != 'rejected'") \
        .select("file_month", "source_sha256").collect()
    return {r.file_month: r.source_sha256 for r in rows}


# --- todo junto --------------------------------------------------------------------------

def run(spark: SparkSession, lake: str, full: bool = False, now: datetime | None = None,
        thresholds: Thresholds = DEFAULT, interval_s: int = GBFS_INTERVAL_S,
        vacuum: bool = True, gbfs_from: date | None = None) -> dict:
    """Reconstruye dim_station, agrega fotos nuevas a station_status y carga los meses nuevos.

    Del feed se leen solo los días que faltan (gbfs_start), o desde `gbfs_from` si es antes.
    Un mes de viajes se vuelve a cargar solo si su versión en bronze cambió. Con `full` se
    lee y se carga todo. Cada lote pasa por los contratos; las incidencias quedan en
    silver/contract_incidents.
    """
    now = now or datetime.now(UTC)
    summary: dict = {"dim_station": None, "gbfs_window": None, "station_status": None,
                     "trips": []}
    incidents: list[Incident] = []
    halves: dict[str, str] = {}
    short_names: set[str] = set()
    loaded_until: date | None = None
    checked_from: date | None = None  # desde qué día se reevalúan los contratos del feed
    start, reason = (None, "--full") if full else gbfs_start(spark, lake, gbfs_from)
    information = update_information(spark, lake, start, now)
    if information is None and start is not None:
        # La ventana incluye lo último cargado: sin fotos, algo anda mal con la lectura.
        log.warning("sin station_information desde %s: se leen todas las fotos", start)
        start, reason = None, f"ventana vacía desde {start}"
        information = update_information(spark, lake, start, now)
    if information is None:
        log.warning("sin station_information en bronze: no hay dim_station ni station_status, "
                    "los viajes no convierten mitades de estaciones dobles y no se revisan "
                    "estaciones desconocidas")
    else:
        dim_path = table_path(lake, "dim_station")
        build_dim_station(information).write.format("delta").mode("overwrite").save(dim_path)
        dim = spark.read.format("delta").load(dim_path)
        short_names = {r.short_name for r in dim.select("short_name").distinct().collect()}
        halves = double_station_halves(short_names)
        summary["dim_station"] = {
            "versions": dim.count(), "stations": dim.select("station_id").distinct().count(),
            "current": dim.where("is_current").count(), "double_station_halves": halves}
        status_path = table_path(lake, "station_status")
        status = _read_feed(spark, lake, feed_glob("station_status", start, now), STATUS_SCHEMA)
        status_rows = None if status is None else build_station_status(status, dim)
        if start is not None and (status_rows is None
                                  or not _same_columns(spark, status_path, status_rows)):
            reason = (f"ventana vacía desde {start}" if status_rows is None
                      else "station_status tiene otras columnas")
            log.warning("%s: se leen todas las fotos", reason)
            start = None
            status = _read_feed(spark, lake, STATUS_GLOB, STATUS_SCHEMA)
            status_rows = None if status is None else build_station_status(status, dim)
        if status_rows is not None:
            snapshots = snapshot_metrics(status_rows)
            loaded_until = datetime.fromtimestamp(max(m.epoch for m in snapshots), UTC).date()
            gbfs = apply_known_issues(check_gbfs(snapshots, interval_s, thresholds))
            bad = sorted(i.scope for i in gbfs
                         if i.level == ERROR and i.contract == "gbfs.capacity_identity")
            if start is not None:
                # El primer día de la ventana solo da contexto: sus incidencias no se tocan.
                checked_from = start + timedelta(days=1)
                gbfs = [i for i in gbfs if i.scope >= checked_from.isoformat()]
            incidents += gbfs
            summary["gbfs_window"] = {
                "from": start and start.isoformat(), "reason": reason,
                "snapshots": len(snapshots),
                "contracts_from": checked_from and checked_from.isoformat()}
            if bad:  # una foto que no cuadra no entra; las demás sí
                epochs = [scope_epoch(scope) for scope in bad]
                status_rows = status_rows.where(~F.unix_timestamp("snapshot_ts").isin(epochs))
                log.error("%s fotos no entran a station_status por contratos", len(bad))
            # El registro vacío no dice nada de la estación: queda sin observación en esa
            # foto, no como vacía (EC-15).
            status_rows = status_rows.where(~is_placeholder())
            changes = merge_station_status(spark, status_rows, status_path, start)
            deleted = delete_placeholders(spark, status_path)
            summary["station_status"] = {
                "rows": spark.read.format("delta").load(status_path).count(), **changes,
                "rejected_snapshots": bad,
                "placeholder_rows": sum(m.placeholders for m in snapshots),
                "placeholder_rows_deleted": deleted}
    manifests = latest_manifests(spark, lake)
    done = {} if full else loaded_months(spark, lake)
    for month, manifest in sorted(manifests.items()):
        if done.get(month) == manifest["sha256"]:
            summary["trips"].append({"file_month": month, "status": "skipped"})
            continue
        record, found = load_trips_month(spark, lake, manifest, halves, short_names, now,
                                         thresholds)
        summary["trips"].append(record)
        incidents += found
    incidents += apply_known_issues(check_month_series(manifests))
    processed = [t["file_month"] for t in summary["trips"] if t["status"] != "skipped"]
    write_incidents(spark, table_path(lake, "contract_incidents"), incidents, now,
                    reevaluated_condition(summary["station_status"] is not None, processed,
                                          checked_from))
    summary["incidents"] = summarize(incidents)
    if loaded_until is not None:
        # Al final: una corrida cortada no avanza el estado, y la siguiente repite su ventana.
        write_state(spark, table_path(lake, GBFS_STATE), "gbfs",
                    {"loaded_until": loaded_until.isoformat(), "run_at": now.isoformat()},
                    _table_ids(spark, lake))
    if vacuum:
        summary["vacuumed"] = vacuum_tables(spark, [table_path(lake, n) for n in SILVER_TABLES])
    return summary


SILVER_TABLES = ("dim_station", "station_status", "trips", "trips_loads", "contract_incidents",
                 INFORMATION_TABLE, GBFS_STATE)


def vacuum_tables(spark: SparkSession, paths: list[str]) -> list[str]:
    """VACUUM con la retención por defecto (7 días): borra archivos que ya ninguna versión
    reciente usa, como los que deja `replaceWhere` al reemplazar un mes."""
    done = []
    for path in paths:
        if DeltaTable.isDeltaTable(spark, path):
            spark.sql(f"VACUUM delta.`{path}`")
            done.append(path.rsplit("/", 1)[-1])
    return done


def lake_uri(lake: str) -> str:
    """Una ruta local se vuelve absoluta; abfss://... y demás URIs quedan igual."""
    return lake if "://" in lake else Path(lake).resolve().as_posix()


def main(argv: list[str] | None = None) -> int:
    from spark_jobs.session import fail_on_error, get_spark, stop_spark

    parser = argparse.ArgumentParser(prog="python -m spark_jobs.silver",
                                     description="Capa silver en Delta desde bronze.")
    parser.add_argument("--lake", default="data/lake", help="raíz del lake (ruta o abfss://)")
    parser.add_argument("--full", action="store_true",
                        help="vuelve a cargar todos los meses de viajes y todas las fotos del feed")
    parser.add_argument("--gbfs-from", type=date.fromisoformat, metavar="AAAA-MM-DD",
                        help="vuelve a leer las fotos del feed desde ese día (p. ej. si cambió "
                             "un umbral), sin volver a cargar los viajes")
    # 2g alcanzó para los 50 meses con la VM de WSL en 5 GB; con 3g el equipo se quedó
    # sin memoria (docs/silver.md).
    parser.add_argument("--driver-memory", default="2g",
                        help="memoria del driver en modo local (por defecto 2g)")
    add_contract_args(parser)
    parser.add_argument("--no-vacuum", action="store_true",
                        help="no corre VACUUM al final (por defecto sí, con 7 días de retención)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    thresholds, interval_s = contract_settings(args)
    spark = get_spark("ecobici-silver", {"spark.driver.memory": args.driver_memory})
    try:
        summary = run(spark, lake_uri(args.lake), full=args.full, thresholds=thresholds,
                      interval_s=interval_s, vacuum=not args.no_vacuum,
                      gbfs_from=args.gbfs_from)
    finally:
        stop_spark(spark)
    print(json.dumps(summary, indent=2, ensure_ascii=False, default=str))
    return fail_on_error(1 if summary["incidents"]["errors"] else 0)


if __name__ == "__main__":
    raise SystemExit(main())
