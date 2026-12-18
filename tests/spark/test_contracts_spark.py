"""Contratos de datos dentro del flujo de silver, en el contenedor."""
import json
import shutil

import pytest

pytest.importorskip("pyspark")  # fuera del contenedor no hay Spark: se salta todo el módulo

from ecobici.contracts import Thresholds  # noqa: E402
from ecobici.trips import read_trips  # noqa: E402
from ecobici.trips_ingest import ingest  # noqa: E402
from spark_jobs import contracts, silver  # noqa: E402
from tests.fixture_files import FIXTURES, trip_bytes, trip_rows  # noqa: E402
from tests.spark.test_silver import (  # noqa: E402
    NOW,
    delta,
    gbfs_doc,
    loads,
    make_lake,
    run_silver,
    store_gbfs,
)

pytestmark = pytest.mark.spark

HEADER = ("Genero_Usuario,Edad_Usuario,Bici,Ciclo_Estacion_Retiro,Fecha_Retiro,Hora_Retiro,"
          "Ciclo_EstacionArribo,Fecha_Arribo,Hora_Arribo\r\n")


def month_csv(month, days):
    """Un viaje por día de `days` (028 → 483, 20 min), con estaciones del fixture de GBFS."""
    year, mon = month.split("-")
    rows = [f"M,30,{i},028,{d:02d}/{mon}/{year},8:00:00,483,{d:02d}/{mon}/{year},8:20:00\r\n"
            for i, d in enumerate(days, start=1)]
    return (HEADER + "".join(rows)).encode()


def lake_with_month(tmp_path, month, days):
    storage, lake = make_lake(tmp_path, {})
    name = f"{month}.csv"
    assert ingest(storage, month_csv(month, days), name, month, f"file:{name}",
                  NOW).outcome == "written"
    return lake


def incidents(spark, lake):
    return {(r.contract, r.scope): r for r in delta(spark, lake, "contract_incidents").collect()}


def test_trips_metrics_match_pandas(spark):
    header, _ = trip_rows("2022-09.csv")
    raw = silver.read_trips_csv(spark, str(FIXTURES / "trips" / "2022-09.csv"), header)
    df = silver.normalize_trips(raw, "2022-09", "sha", {})
    known = {"136", "135"}
    (m,) = contracts.trips_metrics(df, known, {}, {})
    expected = read_trips(trip_bytes("2022-09.csv"))
    no_time = expected.pickup_at.isna() | expected.dropoff_at.isna()
    assert (m.month, m.rows, m.missing_time) == ("2022-09", len(expected), int(no_time.sum()))
    assert m.arrivals_in_month == len(expected)  # todas llegan en septiembre, aun sin hora
    days = {r.dropoff_date for r in df.select("dropoff_date").distinct().collect()}
    assert m.days_with_arrivals == len(days)
    stations = expected[["pickup_station", "dropoff_station"]].stack()  # sin nulos
    assert m.endpoints == len(stations)
    assert m.unknown_endpoints == int((~stations.isin(known)).sum())


def test_month_with_missing_days_is_rejected_and_rechecked(spark, tmp_path):
    lake = lake_with_month(tmp_path, "2023-03", [1, 2])
    summary = silver.run(spark, lake, now=NOW, vacuum=False)  # umbrales reales
    assert summary["incidents"]["errors"] == 1
    assert [t["status"] for t in summary["trips"]] == ["rejected"]
    assert loads(spark, lake)["2023-03"]["status"] == "rejected"
    assert delta(spark, lake, "trips_loads").count() == 1
    assert not silver.DeltaTable.isDeltaTable(spark, silver.table_path(lake, "trips"))
    found = incidents(spark, lake)[("trips.missing_days", "2023-03")]
    assert (found.level, found.value, found.known_issue) == ("error", 29, None)

    again = silver.run(spark, lake, now=NOW, vacuum=False)  # un mes rechazado no se salta
    assert [t["status"] for t in again["trips"]] == ["rejected"]


def test_known_issue_lets_2024_05_load_with_a_warning(spark, tmp_path):
    lake = lake_with_month(tmp_path, "2024-05", list(range(1, 16)))
    summary = silver.run(spark, lake, now=NOW, vacuum=False)
    assert summary["incidents"]["errors"] == 0
    assert [t["status"] for t in summary["trips"]] == ["loaded"]
    assert delta(spark, lake, "trips").count() == 15
    found = incidents(spark, lake)[("trips.missing_days", "2024-05")]
    assert (found.level, found.original_level, found.known_issue, found.value) == (
        "warning", "error", "EC-01", 16)


def test_incidents_are_upserted_not_duplicated(spark, tmp_path):
    lake = lake_with_month(tmp_path, "2023-03", [1, 2])
    silver.run(spark, lake, now=NOW, vacuum=False)
    first = delta(spark, lake, "contract_incidents").count()
    silver.run(spark, lake, now=NOW, vacuum=False)
    assert delta(spark, lake, "contract_incidents").count() == first


def test_incidents_that_no_longer_apply_are_removed(spark, tmp_path):
    lake = lake_with_month(tmp_path, "2023-03", [1, 2])
    silver.run(spark, lake, now=NOW, vacuum=False)
    before = set(incidents(spark, lake))
    # Las fotos del fixture (18:12 y 18:18) tienen 3 de 14 estaciones sin reportar: aviso.
    assert ("gbfs.stale_reports", "2026-10-15") in before
    assert ("trips.missing_days", "2023-03") in before

    # Con un umbral que ya no se rompe, el aviso de GBFS se borra; el mes sigue rechazado.
    silver.run(spark, lake, now=NOW, vacuum=False,
               thresholds=Thresholds(stale_share_warning=1))
    after = set(incidents(spark, lake))
    assert ("gbfs.stale_reports", "2026-10-15") not in after
    assert ("trips.missing_days", "2023-03") in after


def test_skipped_months_keep_their_incidents(spark, tmp_path):
    lake = lake_with_month(tmp_path, "2024-05", list(range(1, 16)))
    silver.run(spark, lake, now=NOW, vacuum=False)  # se carga con el aviso de EC-01
    silver.run(spark, lake, now=NOW, vacuum=False)  # se salta: su aviso no se borra
    assert ("trips.missing_days", "2024-05") in incidents(spark, lake)


def test_late_station_information_corrects_saved_snapshots(spark, tmp_path):
    storage, lake = make_lake(tmp_path, {})
    run_silver(spark, lake)
    # Llega tarde (p. ej. en un backfill) un station_information entre las dos fotos que
    # cambia el short_name de la estación 7: la foto de después se corrige, la de antes no.
    info = gbfs_doc("station_information.json")
    t0 = info["last_updated"]
    renamed = json.loads(json.dumps(info))
    renamed["last_updated"] = t0 + 100
    for s in renamed["data"]["stations"]:
        if s["station_id"] == "7":
            s["short_name"] = "999"
    store_gbfs(storage, "station_information", renamed)
    second = run_silver(spark, lake)
    assert (second["station_status"]["inserted"], second["station_status"]["updated"]) == (0, 1)
    names = {r.snapshot_ts: r.short_name for r in
             delta(spark, lake, "station_status").where("station_id = '7'").collect()}
    assert sorted(names.values()) == ["483", "999"]


def test_old_station_status_schema_is_rebuilt(spark, tmp_path):
    _, lake = make_lake(tmp_path, {})
    run_silver(spark, lake)
    path = silver.table_path(lake, "station_status")
    # La primera versión de la tabla se creó sin columnas TIMESTAMP_NTZ, así que no tiene la
    # característica timestampNtz: se arma igual, desde cero, en otra ruta y se pone en su lugar.
    old = spark.read.format("delta").load(path).drop("snapshot_local", "in_service_hours",
                                                     "is_stale")
    staged = (tmp_path / "old_status").as_posix()
    old.write.format("delta").partitionBy("snapshot_date").save(staged)
    shutil.rmtree(path)
    shutil.move(staged, path)
    features = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first().tableFeatures
    assert "timestampNtz" not in features

    summary = run_silver(spark, lake)
    assert summary["station_status"]["rebuilt"] is True
    rebuilt = spark.read.format("delta").load(path)
    assert "is_stale" in rebuilt.columns and rebuilt.count() == 28


def test_audit_reads_silver_without_writing(spark, tmp_path):
    _, lake = make_lake(tmp_path)
    run_silver(spark, lake)  # carga los fixtures con umbrales relajados
    versions = {n: len(silver.DeltaTable.forPath(spark, silver.table_path(lake, n))
                       .history().collect())
                for n in ("trips", "trips_loads", "station_status", "contract_incidents")}
    report, found = contracts.audit(spark, lake)  # con los umbrales reales
    assert report["errors"] > 0  # a los fixtures les faltan días
    assert ("trips.missing_days", "2026-09") in {(i.contract, i.scope) for i in found}
    missing_time = [i for i in found if i.contract == "trips.missing_time"]
    assert [(i.scope, i.level, i.known_issue) for i in missing_time] == [
        ("2022-09", "warning", "EC-02")]
    assert report["trips_months"] == 4 and report["snapshots"] == 2
    assert versions == {n: len(silver.DeltaTable.forPath(spark, silver.table_path(lake, n))
                               .history().collect()) for n in versions}
