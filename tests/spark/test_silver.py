"""Silver en Delta (spark_jobs.silver) con los fixtures, dentro del contenedor."""
import gzip
import json
from datetime import UTC, datetime, timedelta

import pytest

pytest.importorskip("pyspark")  # fuera del contenedor no hay Spark: se salta todo el módulo

from ecobici.contracts import Thresholds  # noqa: E402
from ecobici.gbfs import bronze_path  # noqa: E402
from ecobici.storage import LocalStorage  # noqa: E402
from ecobici.trips import read_trips  # noqa: E402
from ecobici.trips_ingest import ingest  # noqa: E402
from spark_jobs import silver  # noqa: E402
from tests.fixture_files import FIXTURES, TRIP_FILES, trip_bytes, trip_rows  # noqa: E402

pytestmark = pytest.mark.spark

NOW = datetime(2026, 10, 19, 18, tzinfo=UTC)
# Los fixtures tienen pocas filas y casos raros a propósito (les faltan días, tienen IDs de
# texto, etc.): con los umbrales reales se rechazarían. Los contratos se prueban aparte.
LENIENT = Thresholds(
    dates_missing_error=1, missing_time_error=1, arrivals_in_month_min=0, missing_days_max=31,
    unknown_stations_warning=1, unknown_stations_error=1, over_24h_warning=1,
    under_1min_warning=1,
)


def run_silver(spark, lake, now=NOW, **kwargs):
    kwargs.setdefault("vacuum", False)  # VACUUM se prueba aparte; aquí solo haría más lento
    return silver.run(spark, lake, now=now, thresholds=LENIENT, **kwargs)
TRIP_MONTHS = {
    "2021-02.csv": "2021-02", "2022-09.csv": "2022-09", "2023-01.csv": "2023-01",
    "2024-08.csv": "2024-08", "public_data_web_2026-09.csv": "2026-09",
}
SILVER_TRIPS_COLUMNS = [
    "file_month", "pickup_station", "dropoff_station", "pickup_date", "pickup_local",
    "pickup_at", "dropoff_date", "dropoff_local", "dropoff_at", "duration_s", "has_time",
    "is_under_1min", "is_over_24h", "same_station", "station_remapped", "source_sha256",
]
# Un mes sintético: mitades de 107-108, una línea repetida y un viaje de más de 24 h.
AUGUST_2022 = (
    "Genero_Usuario,Edad_Usuario,Bici,Ciclo_Estacion_Retiro,Fecha_Retiro,Hora_Retiro,"
    "Ciclo_EstacionArribo,Fecha Arribo,Hora_Arribo\r\n"
    "M,30,1,107,01/08/2022,8:00:00,108,01/08/2022,8:10:00\r\n"
    "F,31,2,28,01/08/2022,9:00:00,483,01/08/2022,9:20:00\r\n"
    "F,31,2,28,01/08/2022,9:00:00,483,01/08/2022,9:20:00\r\n"
    "O,40,3,483,20/07/2022,10:00:00,483,02/08/2022,10:00:30\r\n"
).encode()


def store_gbfs(storage, feed, doc):
    storage.write_bytes(bronze_path(feed, doc["last_updated"]),
                        gzip.compress(json.dumps(doc).encode(), mtime=0))


def gbfs_doc(name):
    return json.loads((FIXTURES / "gbfs" / name).read_text(encoding="utf-8"))


def make_lake(tmp_path, trips=TRIP_MONTHS):
    lake = tmp_path / "lake"
    storage = LocalStorage(str(lake))
    for name, month in trips.items():
        result = ingest(storage, trip_bytes(name), name, month, f"file:{name}", NOW)
        assert result.outcome == "written", result
    store_gbfs(storage, "station_information", gbfs_doc("station_information.json"))
    for name in ("station_status_1.json", "station_status_2.json"):
        store_gbfs(storage, "station_status", gbfs_doc(name))
    return storage, lake.as_posix()


def delta(spark, lake, name):
    return spark.read.format("delta").load(silver.table_path(lake, name))


def loads(spark, lake):
    return {r.file_month: r.asDict() for r in delta(spark, lake, "trips_loads").collect()}


def none_if_na(value):
    import pandas as pd

    return None if pd.isna(value) else value


def sort_key(row):
    return tuple("" if v is None else str(v) for v in row)


@pytest.mark.parametrize("name", TRIP_FILES)
def test_normalization_matches_pandas_read_trips(spark, name):
    header, _ = trip_rows(name)
    raw = silver.read_trips_csv(spark, str(FIXTURES / "trips" / name), header)
    got = silver.normalize_trips(raw, "x", "sha", {}).select(
        "pickup_station", "dropoff_station", "pickup_local", "dropoff_local").collect()
    expected = read_trips(trip_bytes(name))
    want = [
        tuple(none_if_na(v) for v in row)
        for row in expected[["pickup_station", "dropoff_station", "pickup_at", "dropoff_at"]]
        .astype(object).itertuples(index=False)
    ]
    assert sorted(map(tuple, got), key=sort_key) == sorted(want, key=sort_key)


def test_pipeline_writes_silver_tables(spark, tmp_path):
    _, lake = make_lake(tmp_path)
    summary = run_silver(spark, lake)

    trips = delta(spark, lake, "trips")
    assert trips.columns == SILVER_TRIPS_COLUMNS  # sin género, edad ni bici
    by_month = {r.file_month: r["count"] for r in trips.groupBy("file_month").count().collect()}
    assert by_month == {"2022-09": 11, "2023-01": 19, "2024-08": 12, "2026-09": 20}

    recorded = loads(spark, lake)
    assert recorded["2021-02"]["status"] == "discarded_old_system"
    assert recorded["2021-02"]["manifest_rows"] == 14
    for month, n in by_month.items():
        r = recorded[month]
        assert (r["status"], r["rows_read"], r["rows_written"], r["duplicates_dropped"]) == (
            "loaded", n, n, 0)
    assert summary["dim_station"]["double_station_halves"] == {"107": "107-108", "108": "107-108"}


def test_local_time_and_utc_follow_mexico_city_rules(spark, tmp_path):
    _, lake = make_lake(tmp_path)
    run_silver(spark, lake)
    trips = delta(spark, lake, "trips").where("has_time").collect()
    offsets = {(r.file_month, r.pickup_at - r.pickup_local) for r in trips}
    # Horario de verano hasta el 2022-10-30 (UTC−5); después, UTC−6 todo el año.
    assert offsets == {("2022-09", timedelta(hours=5)), ("2023-01", timedelta(hours=6)),
                       ("2024-08", timedelta(hours=6)), ("2026-09", timedelta(hours=6))}
    # Primera fila de 2022-09.csv: 136,31/08/22,23:55:30 → 135,01/09/22,0:00:27
    (row,) = [r for r in trips if r.pickup_local == datetime(2022, 8, 31, 23, 55, 30)]
    assert (row.pickup_station, row.dropoff_station, str(row.pickup_date)) == (
        "136", "135", "2022-08-31")
    assert (row.pickup_at, row.dropoff_at, row.duration_s) == (
        datetime(2022, 9, 1, 4, 55, 30), datetime(2022, 9, 1, 5, 0, 27), 297)


def test_rows_without_time_keep_the_date(spark, tmp_path):
    _, lake = make_lake(tmp_path)
    run_silver(spark, lake)
    no_time = delta(spark, lake, "trips").where("file_month = '2022-09' AND NOT has_time")
    expected = read_trips(trip_bytes("2022-09.csv"))
    nat = int((expected.pickup_at.isna() | expected.dropoff_at.isna()).sum())
    assert no_time.count() == nat > 0
    assert no_time.where("pickup_date IS NULL AND pickup_station IS NOT NULL").count() == 0
    assert no_time.where("is_over_24h OR is_under_1min OR duration_s IS NOT NULL").count() == 0


def test_rerun_skips_unchanged_months_and_full_reloads_the_same(spark, tmp_path):
    _, lake = make_lake(tmp_path)
    run_silver(spark, lake)
    counts = (delta(spark, lake, "trips").count(), delta(spark, lake, "station_status").count())

    again = run_silver(spark, lake)
    assert {t["status"] for t in again["trips"]} == {"skipped"}
    assert again["station_status"] == {"rows": 28, "inserted": 0, "updated": 0,
                                       "rejected_snapshots": [], "placeholder_rows": 0,
                                       "placeholder_rows_deleted": 0}

    run_silver(spark, lake, full=True)
    assert (delta(spark, lake, "trips").count(),
            delta(spark, lake, "station_status").count()) == counts


def test_halves_duplicates_and_long_trips(spark, tmp_path):
    storage, lake = make_lake(tmp_path, {})
    result = ingest(storage, AUGUST_2022, "2022-08.csv", "2022-08", "file:x", NOW)
    assert result.outcome == "written"
    run_silver(spark, lake)

    rows = delta(spark, lake, "trips").orderBy("pickup_at").collect()
    assert len(rows) == 3  # la línea repetida se quita una vez
    july, halves, normal = rows
    assert (halves.pickup_station, halves.dropoff_station, halves.station_remapped) == (
        "107-108", "107-108", True)
    assert halves.same_station  # tras convertir, las dos mitades son la misma estación
    assert (normal.pickup_station, normal.station_remapped, normal.duration_s) == (
        "028", False, 1200)
    assert (july.is_over_24h, july.same_station, str(july.pickup_date)) == (
        True, True, "2022-07-20")
    r = loads(spark, lake)["2022-08"]
    assert (r["rows_read"], r["duplicates_dropped"], r["rows_written"], r["remapped_trips"]) == (
        4, 1, 3, 1)


def test_new_bronze_version_replaces_the_month(spark, tmp_path):
    storage, lake = make_lake(tmp_path, {"public_data_web_2026-09.csv": "2026-09"})
    run_silver(spark, lake)
    shorter = trip_bytes("public_data_web_2026-09.csv").rstrip(b"\r\n").rsplit(b"\r\n", 1)[0]
    later = NOW + timedelta(days=1)
    assert ingest(storage, shorter + b"\r\n", "public_data_web_2026-09_2.csv", "2026-09",
                  "file:y", later).outcome == "written"

    summary = run_silver(spark, lake, now=later)
    assert [t["status"] for t in summary["trips"]] == ["loaded"]
    assert delta(spark, lake, "trips").count() == 19
    assert loads(spark, lake)["2026-09"]["file_name"] == "public_data_web_2026-09_2.csv"


def test_dim_station_versions_and_status_uses_capacity_in_force(spark, tmp_path):
    storage, lake = make_lake(tmp_path, {})
    info = gbfs_doc("station_information.json")
    t0 = info["last_updated"]
    changed = json.loads(json.dumps(info))
    changed["last_updated"] = t0 + 200  # entre las dos fotos de estado (t0 y t0 + 322)
    stations = changed["data"]["stations"]
    changed["data"]["stations"] = [s for s in stations if s["short_name"] != "699"]
    for s in changed["data"]["stations"]:
        if s["short_name"] == "483":
            s["capacity"] += 1
    store_gbfs(storage, "station_information", changed)
    # La foto de t0 + 322 tiene que cuadrar con la capacidad nueva (24), o el contrato de
    # identidad la deja fuera: un anclaje más en la 483 (station_id 7).
    second_status = gbfs_doc("station_status_2.json")
    for s in second_status["data"]["stations"]:
        if s["station_id"] == "7":
            s["num_docks_available"] += 1
    store_gbfs(storage, "station_status", second_status)  # misma ruta: reemplaza la foto
    run_silver(spark, lake)

    dim = delta(spark, lake, "dim_station")
    current = dim.where("is_current")
    assert current.count() == current.select("short_name").distinct().count() == 13
    v483 = dim.where("short_name = '483'").orderBy("version").collect()
    assert [(v.capacity, v.is_current) for v in v483] == [(23, False), (24, True)]
    assert v483[0].valid_to == v483[1].valid_from
    gone = dim.where("short_name = '699'").collect()
    assert [(g.is_current, g.valid_to == v483[1].valid_from) for g in gone] == [(False, True)]

    status = delta(spark, lake, "station_status")
    assert status.count() == 28
    by_time = {(r.snapshot_ts, r.short_name): r.capacity
               for r in status.where("station_id IN ('7', '626')").collect()}
    first, second = sorted({ts for ts, _ in by_time})
    assert by_time[(first, "483")] == 23 and by_time[(second, "483")] == 24
    assert by_time[(first, "699")] == 19 and (second, None) in by_time  # ya no está en el feed


def test_status_uses_station_information_refreshed_right_after_the_snapshot(spark, tmp_path):
    storage, lake = make_lake(tmp_path, {})
    t0 = gbfs_doc("station_information.json")["last_updated"]
    late = gbfs_doc("station_status_1.json")
    late["last_updated"] = t0 + 400
    for s in late["data"]["stations"]:
        if s["station_id"] == "7":  # short_name 483, capacidad 23
            s["num_docks_available"] += 1  # ya no cuadra con 23; sí con 24
    store_gbfs(storage, "station_status", late)
    first = run_silver(spark, lake)
    # Sin el station_information nuevo, la foto de t0 + 400 no cuadra: el contrato la deja fuera.
    rejected = datetime.fromtimestamp(t0 + 400, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    assert first["station_status"]["rejected_snapshots"] == [rejected]
    assert (first["station_status"]["inserted"], first["incidents"]["errors"]) == (28, 1)

    # El recolector volvió a bajar station_information 11 s después de la foto de t0 + 400.
    info = gbfs_doc("station_information.json")
    info["last_updated"] = t0 + 411
    for s in info["data"]["stations"]:
        if s["short_name"] == "483":
            s["capacity"] = 24
    store_gbfs(storage, "station_information", info)
    second = run_silver(spark, lake)
    assert second["station_status"] == {"rows": 42, "inserted": 14, "updated": 0,
                                        "rejected_snapshots": [], "placeholder_rows": 0,
                                        "placeholder_rows_deleted": 0}
    assert second["incidents"]["errors"] == 0

    status = delta(spark, lake, "station_status").where("short_name = '483'")
    by_offset = {int(r.snapshot_ts.replace(tzinfo=UTC).timestamp()) - t0: r.capacity
                 for r in status.collect()}
    # t0 + 322 cuadra con 23 aunque la versión nueva empiece 89 s después: se queda con 23.
    assert by_offset == {0: 23, 322: 23, 400: 24}


def test_station_status_types_and_identity(spark, tmp_path):
    _, lake = make_lake(tmp_path, {})
    run_silver(spark, lake)
    status = delta(spark, lake, "station_status")
    types = dict(status.dtypes)
    assert (types["snapshot_ts"], types["last_reported"], types["is_renting"],
            types["snapshot_date"], types["capacity"]) == (
        "timestamp", "timestamp", "boolean", "date", "int")
    assert (types["snapshot_local"], types["in_service_hours"], types["is_stale"]) == (
        "timestamp_ntz", "boolean", "boolean")
    broken = status.where("num_bikes_available + num_bikes_disabled + num_docks_available"
                          " + num_docks_disabled != capacity")
    assert broken.count() == 0
    assert status.where("short_name IS NULL").count() == 0


def test_vacuum_runs_on_silver_tables(spark, tmp_path):
    _, lake = make_lake(tmp_path, {"public_data_web_2026-09.csv": "2026-09"})
    summary = run_silver(spark, lake, vacuum=True)
    assert set(summary["vacuumed"]) == {"dim_station", "station_status", "trips", "trips_loads",
                                        "contract_incidents", "station_information",
                                        "gbfs_state"}
    assert delta(spark, lake, "trips").count() == 20  # VACUUM no toca la versión vigente


def test_station_status_marks_stale_reports_and_service_hours(spark, tmp_path):
    _, lake = make_lake(tmp_path, {})
    run_silver(spark, lake)
    rows = delta(spark, lake, "station_status").collect()
    # Fotos del fixture: 18:12:40 y 18:18:02 hora de CDMX (UTC−6), en horario de servicio.
    assert {str(r.snapshot_local) for r in rows} == {"2026-10-15 18:12:40", "2026-10-15 18:18:02"}
    assert all(r.in_service_hours for r in rows)
    stale = {(r.snapshot_ts, r.short_name) for r in rows if r.is_stale}
    old = {(r.snapshot_ts, r.short_name) for r in rows
           if (r.snapshot_ts - r.last_reported).total_seconds() > 3600}
    assert stale == old
    # Los dos casos de last_reported viejo del fixture (tests/fixtures/README.md).
    assert {"094", "699"} <= {name for _, name in stale}


EMPTY_RECORD = {"num_bikes_available": 0, "num_bikes_disabled": 0, "num_docks_available": 0,
                "num_docks_disabled": 0, "last_reported": 86400}  # EC-15


def test_empty_record_does_not_enter_and_old_ones_are_deleted(spark, tmp_path):
    from pyspark.sql import functions as F

    storage, lake = make_lake(tmp_path, {})
    doc = gbfs_doc("station_status_1.json")
    doc["last_updated"] += 900
    for s in doc["data"]["stations"]:
        if s["station_id"] == "7":
            s.update(EMPTY_RECORD)
    store_gbfs(storage, "station_status", doc)

    first = run_silver(spark, lake)
    summary = first["station_status"]
    assert (summary["inserted"], summary["rejected_snapshots"], summary["placeholder_rows"],
            summary["placeholder_rows_deleted"]) == (41, [], 1, 0)
    assert first["incidents"]["errors"] == 0  # ya no rompe la identidad de la foto
    status = delta(spark, lake, "station_status")
    assert status.where("station_id = '7'").count() == 2  # sin observación en la tercera

    # Una fila que entró antes de la regla, cuando la capacidad publicada también era 0.
    old = status.where("station_id = '7'").limit(1).withColumns({
        "snapshot_ts": F.expr("snapshot_ts + INTERVAL 1 HOUR"),
        "capacity": F.lit(0),
        "last_reported": F.timestamp_seconds(F.lit(86400)),
        **{name: F.lit(0) for name in EMPTY_RECORD if name != "last_reported"},
    })
    old.write.format("delta").mode("append").save(silver.table_path(lake, "station_status"))
    assert delta(spark, lake, "station_status").where("station_id = '7'").count() == 3

    second = run_silver(spark, lake)
    assert second["station_status"]["placeholder_rows_deleted"] == 1
    assert delta(spark, lake, "station_status").where("station_id = '7'").count() == 2
    assert run_silver(spark, lake)["station_status"]["placeholder_rows_deleted"] == 0


def test_deleted_placeholders_do_not_read_table_history(spark, tmp_path, monkeypatch):
    # En Databricks el último commit después del DELETE no trajo `numDeletedRows`, y el
    # contador dio 0 con 380 filas borradas (corrida del 2026-12-14). Se cuenta antes de borrar.
    from pyspark.sql import types as T

    from ecobici.gbfs import COUNT_FIELDS

    schema = T.StructType([T.StructField("station_id", T.StringType()),
                           *[T.StructField(name, T.IntegerType()) for name in COUNT_FIELDS],
                           T.StructField("last_reported", T.TimestampType())])
    empty = datetime(1970, 1, 2, tzinfo=UTC)
    rows = [("7", 0, 0, 0, 0, empty), ("8", 0, 0, 0, 0, empty),
            ("9", 0, 1, 2, 0, datetime(2026, 10, 15, 18, tzinfo=UTC))]
    path = str(tmp_path / "station_status")
    spark.createDataFrame(rows, schema).write.format("delta").save(path)

    def no_history(*args, **kwargs):
        raise AssertionError("el contador no debe leer el historial de la tabla")

    monkeypatch.setattr(silver.DeltaTable, "history", no_history)
    assert silver.delete_placeholders(spark, path) == 2
    assert [r.station_id for r in spark.read.format("delta").load(path).collect()] == ["9"]
    assert silver.delete_placeholders(spark, path) == 0
    monkeypatch.undo()
    # Sin filas que borrar no llama a DELETE: la última versión sigue siendo la del borrado.
    assert silver.DeltaTable.forPath(spark, path).history(1).first().version == 1


def test_merge_metrics_come_from_its_own_commit(spark, tmp_path, monkeypatch):
    # En Databricks la compactación automática confirma commits OPTIMIZE después del MERGE
    # (corrida del 2026-12-14): el último commit del historial no siempre es el del MERGE.
    from delta.tables import DeltaMergeBuilder

    storage, lake = make_lake(tmp_path, {})
    run_silver(spark, lake)
    before = delta(spark, lake, "station_status").count()
    doc = gbfs_doc("station_status_1.json")
    doc["last_updated"] += 900
    store_gbfs(storage, "station_status", doc)

    path = silver.table_path(lake, "station_status")
    execute = DeltaMergeBuilder.execute

    def execute_then_commit(self):
        result = execute(self)
        spark.sql(f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES ('ecobici.test' = 'after_merge')")
        return result

    monkeypatch.setattr(DeltaMergeBuilder, "execute", execute_then_commit)
    summary = run_silver(spark, lake)["station_status"]
    assert summary["inserted"] == delta(spark, lake, "station_status").count() - before > 0
    assert summary["updated"] == 0
    monkeypatch.undo()
    # El commit que simula la compactación quedó después del MERGE.
    assert silver.DeltaTable.forPath(spark, path).history(1).first().operation != "MERGE"
