"""Silver lee solo las fotos nuevas de bronze (0.1.13): cargar por partes da lo mismo que todo."""
import json
from datetime import UTC, date, datetime, timedelta

import pytest

pytest.importorskip("pyspark")  # fuera del contenedor no hay Spark: se salta todo el módulo

from ecobici.contracts import Thresholds  # noqa: E402
from ecobici.gbfs import (  # noqa: E402
    BRONZE,
    FeedRejected,
    bronze_path,
    recover_rejected,
    reject,
)
from ecobici.storage import LocalStorage  # noqa: E402
from spark_jobs import silver  # noqa: E402
from tests.spark.test_silver import EMPTY_RECORD, delta, gbfs_doc, store_gbfs  # noqa: E402

pytestmark = pytest.mark.spark

DAY0 = datetime(2026, 11, 10, tzinfo=UTC)  # medianoche UTC: 18:00 en CDMX
THRESHOLDS = Thresholds(stale_share_warning=0.1, not_renting_share_warning=0.05)


def at(day, hour=0, minute=0, second=0):
    return DAY0 + timedelta(days=day, hours=hour, minutes=minute, seconds=second)


def information(when, extra_docks=0, without=()):
    """La 483 (station_id 7) con `extra_docks` anclajes más y sin las estaciones `without`."""
    doc = gbfs_doc("station_information.json")
    doc["last_updated"] = int(when.timestamp())
    doc["data"]["stations"] = [s for s in doc["data"]["stations"]
                               if s["short_name"] not in without]
    for s in doc["data"]["stations"]:
        if s["station_id"] == "7":
            s["capacity"] += extra_docks
    return doc


def status(when, extra_docks=0, empty=None):
    doc = gbfs_doc("station_status_1.json")
    moved = int(when.timestamp()) - doc["last_updated"]
    doc["last_updated"] += moved
    for s in doc["data"]["stations"]:
        s["last_reported"] += moved
        if s["station_id"] == "7":
            s["num_docks_available"] += extra_docks
        if s["station_id"] == empty:
            s.update(EMPTY_RECORD)
    return doc


def run(spark, lake, now, **kwargs):
    return silver.run(spark, lake, now=now, thresholds=THRESHOLDS, vacuum=False, **kwargs)


def rows(spark, lake, name, drop=()):
    table = delta(spark, lake, name).drop(*drop)
    return sorted((tuple(r) for r in table.collect()), key=str)


def same_tables(spark, a, b):
    assert rows(spark, a, "dim_station") == rows(spark, b, "dim_station")
    assert rows(spark, a, "station_status") == rows(spark, b, "station_status")
    assert rows(spark, a, "contract_incidents", ["run_at"]) == rows(
        spark, b, "contract_incidents", ["run_at"])


def week():
    """Ocho días con cambios de capacidad, una estación que se va y vuelve, un registro vacío,
    una foto que no cuadra, un hueco y la capacidad publicada justo después de medianoche."""
    docs = []
    for day in range(8):
        extra = 0 if day < 2 else 1 if day < 6 else 2
        gone = ("699",) if day in (3, 4) else ()
        docs.append((at(day, 0, 1), "station_information",
                     information(at(day, 0, 1), extra, gone)))
        for hour in (2, 13, 15, 20, 23):
            if (day, hour) in {(1, 15), (1, 20), (4, 13)}:  # huecos
                continue
            broken = 5 if (day, hour) == (2, 15) else 0
            docs.append((at(day, hour), "station_status",
                         status(at(day, hour), extra + broken,
                                "626" if (day, hour) == (5, 15) else None)))
    # 23:59:30 del día 5: cuadra con la capacidad que se publica a las 00:01 del día 6.
    docs.append((at(5, 23, 59, 30), "station_status", status(at(5, 23, 59, 30), 2)))
    return sorted(docs, key=lambda d: (d[0], d[1]))


def store_until(storage, docs, start, end):
    for when, feed, doc in docs:
        if start <= when < end:
            store_gbfs(storage, feed, doc)


def test_loading_by_windows_equals_loading_everything(spark, tmp_path):
    docs = week()
    parts = LocalStorage(str(tmp_path / "parts"))
    lake = (tmp_path / "parts").as_posix()
    # Los cortes caen a medio día local y 20 s después de la foto de las 23:59:30.
    cuts = [at(0), at(2, 14), at(5, 23, 59, 50), at(8)]
    summaries = []
    for start, end in zip(cuts, cuts[1:], strict=False):
        if end == cuts[-1]:
            # Lo que está antes de la ventana ya no se lee: se puede quitar de bronze.
            for path in parts.list(f"{BRONZE}/"):
                if path.split("date=")[1][:10] < (at(3)).date().isoformat():
                    (tmp_path / "parts" / path).unlink()
        store_until(parts, docs, start, end)
        summaries.append(run(spark, lake, now=end))

    whole = LocalStorage(str(tmp_path / "whole"))
    store_until(whole, docs, at(0), at(8))
    full = run(spark, (tmp_path / "whole").as_posix(), now=at(8))

    assert [s["gbfs_window"]["from"] for s in summaries] == [None, "2026-11-10", "2026-11-13"]
    assert summaries[-1]["gbfs_window"]["contracts_from"] == "2026-11-14"
    assert summaries[-1]["gbfs_window"]["snapshots"] < full["gbfs_window"]["snapshots"]
    same_tables(spark, lake, (tmp_path / "whole").as_posix())
    # La comparación no es vacía: hay varias versiones, incidencias viejas y un error guardado.
    assert delta(spark, lake, "dim_station").where("station_id = '7'").count() == 3
    stored = {(r.contract, r.scope[:10]) for r in
              delta(spark, lake, "contract_incidents").collect()}
    assert ("gbfs.capacity_identity", "2026-11-12") in stored
    assert any(c == "gbfs.missing_snapshots" for c, _ in stored)
    # La foto de las 23:59:30 no cuadraba en la segunda corrida y entró en la tercera.
    assert "2026-11-15T23:59:30Z" in summaries[1]["station_status"]["rejected_snapshots"]
    assert delta(spark, lake, "station_status").where(
        "snapshot_ts = timestamp_seconds(%d)" % at(5, 23, 59, 30).timestamp()).count() == 14


def loaded_lake(spark, tmp_path, name="lake", days=8):
    """Un lake con `days` días ya cargados en una corrida."""
    storage = LocalStorage(str(tmp_path / name))
    lake = (tmp_path / name).as_posix()
    for day in range(days):
        store_gbfs(storage, "station_information", information(at(day, 0, 1)))
        store_gbfs(storage, "station_status", status(at(day, 18)))
    run(spark, lake, now=at(days))
    return storage, lake


def test_recovered_snapshots_move_the_window_back(spark, tmp_path):
    storage, lake = loaded_lake(spark, tmp_path)
    old = status(at(1, 19))
    reject(storage, "station_status", json.dumps(old).encode(), "url", at(1, 19),
           FeedRejected("registro vacío"), old["last_updated"])
    assert [r.outcome for r in recover_rejected(storage, now=at(8, 1))] == ["written"]

    summary = run(spark, lake, now=at(8, 2))
    assert summary["gbfs_window"]["from"] == "2026-11-09"
    assert "fotos recuperadas" in summary["gbfs_window"]["reason"]
    assert summary["station_status"]["inserted"] == 14
    # Ya leída, la marca deja de mover la ventana.
    later = run(spark, lake, now=at(8, 5))
    later = run(spark, lake, now=at(8, 6))
    assert later["gbfs_window"]["from"] == "2026-11-15"
    assert later["station_status"]["inserted"] == 0


def test_gbfs_from_reads_again_without_reloading_trips(spark, tmp_path):
    storage, lake = loaded_lake(spark, tmp_path)
    store_gbfs(storage, "station_status", status(at(0, 19)))  # llegó tarde y sin marca
    assert run(spark, lake, now=at(8))["station_status"]["inserted"] == 0
    summary = run(spark, lake, now=at(8), gbfs_from=date(2026, 11, 10))
    assert summary["gbfs_window"]["from"] == "2026-11-08"
    assert summary["station_status"]["inserted"] == 14


def test_an_interrupted_run_repeats_its_window(spark, tmp_path, monkeypatch):
    storage, lake = loaded_lake(spark, tmp_path, days=4)
    for hour in (2, 18):
        store_gbfs(storage, "station_status", status(at(9, hour)))  # cinco días de hueco
    store_gbfs(storage, "station_information", information(at(9, 0, 1)))

    def fail(*args, **kwargs):
        raise RuntimeError("se cortó")

    monkeypatch.setattr(silver, "write_incidents", fail)
    with pytest.raises(RuntimeError, match="se cortó"):
        run(spark, lake, now=at(10))
    monkeypatch.undo()
    assert delta(spark, lake, "station_status").count() == 14 * 6  # las fotos ya entraron

    again = run(spark, lake, now=at(10))
    assert again["gbfs_window"]["from"] == "2026-11-11"  # desde el estado, no desde la tabla
    gaps = delta(spark, lake, "contract_incidents").where(
        "contract = 'gbfs.missing_snapshots' AND scope = '2026-11-13'")
    assert gaps.count() == 1


def test_other_columns_force_a_full_read(spark, tmp_path):
    _, lake = loaded_lake(spark, tmp_path)
    path = silver.table_path(lake, "station_status")
    # La misma tabla (mismo id) sin una columna, como si la versión nueva la agregara.
    spark.read.format("delta").load(path).drop("is_stale").write.format("delta") \
        .mode("overwrite").option("overwriteSchema", True).partitionBy("snapshot_date").save(path)
    summary = run(spark, lake, now=at(8))
    assert summary["gbfs_window"]["from"] is None
    assert "otras columnas" in summary["gbfs_window"]["reason"]
    assert summary["station_status"]["rebuilt"] is True
    assert summary["station_status"]["rows"] == 14 * 8  # el histórico sigue completo

    partial = delta(spark, lake, "station_status").drop("is_stale")
    with pytest.raises(RuntimeError, match="hay que leer todas"):
        silver.merge_station_status(spark, partial, path, start=date(2026, 11, 15))
    assert delta(spark, lake, "station_status").count() == 14 * 8


def test_an_empty_window_reads_everything(spark, tmp_path, monkeypatch):
    _, lake = loaded_lake(spark, tmp_path, days=3)
    # P. ej. si el patrón de días no sirviera en Databricks: no se queda sin fotos.
    real = silver.feed_glob
    monkeypatch.setattr(silver, "feed_glob", lambda feed, start, now: (
        real(feed, start, now) if start is None else f"bronze/gbfs/{feed}/date=none/*.json.gz"))
    summary = run(spark, lake, now=at(3))
    assert summary["gbfs_window"]["from"] is None
    assert summary["gbfs_window"]["reason"].startswith("ventana vacía")
    assert summary["station_status"]["rows"] == 14 * 3


def test_feed_glob_lists_the_days_until_tomorrow():
    now = datetime(2026, 12, 1, 13, tzinfo=UTC)
    assert silver.feed_glob("station_status", None, now) == silver.STATUS_GLOB
    assert silver.feed_glob("station_status", date(2026, 11, 30), now) == (
        "bronze/gbfs/station_status/date={2026-11-30,2026-12-01,2026-12-02}/hour=*/*.json.gz")
    path = bronze_path("station_status", int(now.timestamp()))
    assert "date=2026-12-01" in path
