"""Gold en Delta (spark_jobs.gold) con meses sintéticos, dentro del contenedor."""
import json
from datetime import UTC, date, datetime, timedelta

import pytest

pytest.importorskip("pyspark")  # fuera del contenedor no hay Spark: se salta todo el módulo

from pyspark.sql import functions as F  # noqa: E402

from ecobici.trips_ingest import ingest  # noqa: E402
from spark_jobs import gold  # noqa: E402
from tests.spark.test_silver import (  # noqa: E402
    NOW,
    delta,
    gbfs_doc,
    make_lake,
    run_silver,
    store_gbfs,
)

pytestmark = pytest.mark.spark

HEADER = ("Genero_Usuario,Edad_Usuario,Bici,Ciclo_Estacion_Retiro,Fecha_Retiro,Hora_Retiro,"
          "Ciclo_EstacionArribo,Fecha_Arribo,Hora_Arribo\r\n")
# (retiro, fecha, hora, llegada, fecha, hora). 028 y 483 están en el GBFS del fixture; 9999 no.
MARCH = [
    ("028", "01/03/2023", "8:10:00", "483", "01/03/2023", "8:30:00"),
    ("483", "15/03/2023", "23:50:00", "028", "16/03/2023", "0:05:00"),
    ("9999", "10/03/2023", "12:00:00", "028", "10/03/2023", "12:20:00"),
]
APRIL = [
    ("028", "31/03/2023", "23:50:00", "483", "01/04/2023", "0:10:00"),  # retiro del 31, llega el 1
    ("483", "30/04/2023", "12:00:00", "483", "30/04/2023", "12:15:00"),
]


def month_csv(rows):
    lines = [f"M,30,{i},{ps},{pd},{pt},{ds},{dd},{dt}\r\n"
             for i, (ps, pd, pt, ds, dd, dt) in enumerate(rows, start=1)]
    return (HEADER + "".join(lines)).encode()


def gold_lake(spark, tmp_path):
    storage, lake = make_lake(tmp_path, {})
    for month, rows in (("2023-03", MARCH), ("2023-04", APRIL)):
        result = ingest(storage, month_csv(rows), f"{month}.csv", month, "file:x", NOW)
        assert result.outcome == "written"
    run_silver(spark, lake)
    return storage, lake


def run_gold(spark, lake, **kwargs):
    kwargs.setdefault("vacuum", False)
    return gold.run(spark, lake, now=NOW, **kwargs)


@pytest.fixture(scope="module")
def built(spark, tmp_path_factory):
    """Un lake con marzo y abril de 2023 y gold ya corrido; para las pruebas que solo leen."""
    _, lake = gold_lake(spark, tmp_path_factory.mktemp("gold"))
    return lake, run_gold(spark, lake)


def gold_table(spark, lake, name):
    return spark.read.format("delta").load(gold.gold_path(lake, name))


def cells(spark, lake, name="demand_station_hour"):
    return {(r.station, str(r.date_local), r.hour_local): r
            for r in gold_table(spark, lake, name).collect()}


def test_hourly_grid_fills_zeros_only_within_each_station_life(spark, built):
    lake, summary = built
    assert summary["range"] == ["2023-03-01", "2023-04-30"]
    hour = gold_table(spark, lake, "demand_station_hour")
    per_station = {r.station: (r.n, str(r.first), str(r.last)) for r in hour.groupBy("station")
                   .agg(F.count("*").alias("n"), F.min("date_local").alias("first"),
                        F.max("date_local").alias("last")).collect()}
    assert per_station == {
        "028": (31 * 24, "2023-03-01", "2023-03-31"),   # del 1 al 31 de marzo
        "483": (61 * 24, "2023-03-01", "2023-04-30"),
        "9999": (24, "2023-03-10", "2023-03-10"),
    }
    assert hour.agg({"pickups": "sum"}).first()[0] == 5
    assert hour.where("pickups < 0 OR arrivals < 0").count() == 0


def test_pickup_on_the_last_day_counts_on_that_day(spark, built):
    lake, _ = built
    c = cells(spark, lake)
    assert c[("028", "2023-03-31", 23)].pickups == 1       # viene en el archivo de abril
    assert c[("483", "2023-04-01", 0)].arrivals == 1
    assert c[("483", "2023-03-15", 23)].net_flow == -1
    assert c[("028", "2023-03-16", 0)].net_flow == 1
    assert str(c[("028", "2023-03-31", 23)].hour_start) == "2023-03-31 23:00:00"


def test_flags_and_coverage(spark, built):
    lake, summary = built
    c = cells(spark, lake)
    assert (c[("028", "2023-03-01", 8)].in_dim_station, c[("028", "2023-03-01", 8)].is_current) \
        == (True, True)
    assert c[("9999", "2023-03-10", 12)].in_dim_station is False
    assert {h for (_, _, h), r in c.items() if not r.is_service_hour} == {1, 2, 3, 4}
    day = {(r.station, str(r.date_local)): r
           for r in gold_table(spark, lake, "demand_station_day").collect()}
    # Hay llegadas el 1, 10 y 16 de marzo y el 1 y 30 de abril.
    assert day[("028", "2023-03-01")].arrivals_coverage == "complete"
    assert day[("028", "2023-03-01")].pickups_coverage == "partial"   # no hay llegadas el 2
    assert day[("028", "2023-03-02")].pickups_coverage == "missing"
    assert day[("028", "2023-03-31")].pickups_coverage == "partial"   # llegan el 1 de abril
    assert day[("483", "2023-03-15")].pickups_coverage == "partial"   # llegan el 16
    assert summary["pickup_days_by_coverage"]["missing"] > 0


def test_daily_matches_hourly_and_reconciliation_is_exact(spark, built):
    lake, summary = built
    assert summary["reconciliation"] == {"checks": 10, "mismatches": 0}
    assert summary["incidents"]["errors"] == 0
    rec = gold_table(spark, lake, "reconciliation").collect()
    assert {r.diff for r in rec} == {0}
    hourly = {(r.station, str(r.date_local)): r.p for r in gold_table(
        spark, lake, "demand_station_hour").groupBy("station", "date_local")
        .agg({"pickups": "sum"}).withColumnRenamed("sum(pickups)", "p").collect()}
    daily = {(r.station, str(r.date_local)): r.pickups
             for r in gold_table(spark, lake, "demand_station_day").collect()}
    assert hourly == daily


def test_mismatch_restores_gold_and_records_the_error(spark, tmp_path, monkeypatch):
    _, lake = gold_lake(spark, tmp_path)
    run_gold(spark, lake)
    good = gold_table(spark, lake, "demand_station_hour").count()

    original = gold.demand_station_hour
    monkeypatch.setattr(gold, "demand_station_hour", lambda *a: original(*a).where(
        "NOT (station = '028' AND date_local = '2023-03-01' AND hour_local = 8)"))
    broken = run_gold(spark, lake, force=True)   # el código no cambió: sin force, se saltaría
    assert broken["incidents"]["errors"] >= 1
    assert "demand_station_hour" in broken["restored"]
    assert gold_table(spark, lake, "demand_station_hour").count() == good
    found = {(r.contract, r.scope) for r in delta(spark, lake, "contract_incidents").collect()}
    assert ("gold.reconciliation", "2023-03/hour_pickups") in found

    monkeypatch.setattr(gold, "demand_station_hour", original)
    fixed = run_gold(spark, lake)   # RESTORE cambió las tablas: el estado anterior ya no vale
    assert fixed["status"] == "built"
    assert fixed["incidents"]["errors"] == 0
    found = {r.contract for r in delta(spark, lake, "contract_incidents").collect()}
    assert "gold.reconciliation" not in found  # la corrida buena limpia el incidente


def snapshot_at(local):
    """La foto 1 del fixture tomada a la hora local de CDMX dada (UTC−6 en 2026-10)."""
    doc = gbfs_doc("station_status_1.json")
    when = datetime.fromisoformat(local) + timedelta(hours=6)
    doc["last_updated"] = int(when.replace(tzinfo=UTC).timestamp())
    return doc


def test_availability_splits_snapshots_by_hour_and_caps_gaps(spark, tmp_path):
    storage, lake = gold_lake(spark, tmp_path)
    for local in ("2026-10-16T10:50", "2026-10-16T11:05", "2026-10-16T12:30",
                  "2026-10-17T01:00"):
        store_gbfs(storage, "station_status", snapshot_at(local))
    run_silver(spark, lake)
    run_gold(spark, lake)
    avail = {(str(r.date_local), r.hour_local): r for r in gold_table(
        spark, lake, "availability_station_hour").where("station = '438'").collect()}
    # 438 está vacía y rentando en el fixture. 10:50 vale hasta 11:05 (15 min, partidos en
    # 10 + 5); 11:05 y 12:30 valen el tope de 15 min; 01:00 es cierre nocturno.
    got = {k: (r.minutes_observed, r.minutes_empty, r.snapshots) for k, r in avail.items()
           if k[0] >= "2026-10-16"}
    assert got == {("2026-10-16", 10): (10, 10, 1), ("2026-10-16", 11): (20, 20, 1),
                   ("2026-10-16", 12): (15, 15, 1), ("2026-10-17", 1): (15, 0, 1)}
    assert avail[("2026-10-16", 11)].bikes_mean == 0 and avail[("2026-10-16", 11)].capacity == 23


def test_system_hour_adds_up_stations(spark, built):
    lake, _ = built
    system = gold_table(spark, lake, "system_hour")
    hour = gold_table(spark, lake, "demand_station_hour")
    assert system.agg({"pickups": "sum"}).first()[0] == hour.agg({"pickups": "sum"}).first()[0]
    # Las fotos del fixture son de octubre de 2026, fuera del rango de viajes: quedan solas.
    october = system.where("month = '2026-10'").collect()
    assert october and all(r.pickups is None and r.stations_observed == 14 for r in october)
    assert all(r.pickups_coverage is None for r in october)


def test_vacuum_runs_on_gold_tables(spark, tmp_path):
    _, lake = gold_lake(spark, tmp_path)
    summary = run_gold(spark, lake, vacuum=True)
    assert set(summary["vacuumed"]) == set(gold.GOLD_TABLES)
    assert json.dumps(summary, default=str)  # el resumen se puede imprimir
    assert summary["range"][0] == date(2023, 3, 1).isoformat()


def identities(spark, lake):
    return {n: gold.table_identity(spark, gold.gold_path(lake, n)) for n in gold.GOLD_TABLES}


def test_new_photos_alone_skip_gold_without_writing(spark, tmp_path):
    storage, lake = gold_lake(spark, tmp_path)
    first = run_gold(spark, lake)
    assert first["status"] == "built"
    before = identities(spark, lake)
    # Fotos nuevas en silver no cambian la demanda: gold se salta y no reescribe nada.
    store_gbfs(storage, "station_status", snapshot_at("2026-10-16T10:50"))
    run_silver(spark, lake)
    again = run_gold(spark, lake)
    assert again["status"] == "skipped"
    assert again["built_at"] == first["run_at"] and again["rows"] == first["rows"]
    assert identities(spark, lake) == before
    assert run_gold(spark, lake, force=True)["status"] == "built"


def test_new_trip_month_rebuilds_gold(spark, tmp_path):
    storage, lake = gold_lake(spark, tmp_path)
    run_gold(spark, lake)
    may = [("028", "02/05/2023", "9:00:00", "483", "02/05/2023", "9:20:00")]
    assert ingest(storage, month_csv(may), "2023-05.csv", "2023-05", "file:x",
                  NOW).outcome == "written"
    run_silver(spark, lake)
    rebuilt = run_gold(spark, lake)
    assert rebuilt["status"] == "built"
    assert rebuilt["range"] == ["2023-03-01", "2023-05-31"]
