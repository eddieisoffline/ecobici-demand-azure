"""Exportación para Power BI (spark_jobs.export) sobre un lake mínimo, dentro del contenedor."""
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

import pandas as pd  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from spark_jobs import export  # noqa: E402
from spark_jobs.gold import gold_path  # noqa: E402
from spark_jobs.silver import table_path  # noqa: E402

pytestmark = pytest.mark.spark

LAST = date(2026, 10, 30)                       # último día completo (viernes)
FIRST_DAY, END_DAY = date(2026, 8, 30), date(2026, 11, 1)
CLOSED = (1, 2, 3, 4)
NOW = datetime(2026, 11, 30, 13, 0)


def hourly_frame() -> pd.DataFrame:
    """A está en el feed; B no (in_dim_station falso). Dentro de la ventana de 8 semanas, A
    tiene 2 retiros por hora los lunes y 1 los demás días, 0 a las 23 h y 99 en el cierre;
    antes de la ventana 50, y los días 31 y 1 son parciales con 70."""
    window_start = LAST - timedelta(days=55)
    rows = []
    for d in pd.date_range(FIRST_DAY, END_DAY).date:
        partial = d > LAST
        for hour in range(24):
            closed = hour in CLOSED
            if closed:
                a = 99
            elif partial:
                a = 70
            elif d < window_start:
                a = 50
            elif hour == 23:
                a = 0
            else:
                a = 2 if d.weekday() == 0 else 1
            for station, in_dim, value in (("A", True, a), ("B", False, 5)):
                cov = "partial" if partial and station == "A" else "complete"
                rows.append({"station": station, "date_local": d, "hour_local": hour,
                             "hour_start": datetime.combine(d, datetime.min.time())
                             + timedelta(hours=hour),
                             "pickups": value, "arrivals": value, "net_flow": 0,
                             "is_service_hour": not closed, "pickups_coverage": cov,
                             "arrivals_coverage": cov, "in_dim_station": in_dim,
                             "is_current": in_dim, "month": f"{d:%Y-%m}"})
    return pd.DataFrame(rows)


def save(spark, pdf, path, ntz=()):
    df = spark.createDataFrame(pdf)
    for column in ntz:
        df = df.withColumn(column, F.col(column).cast("timestamp_ntz"))
    df.write.format("delta").mode("overwrite").save(path)


def build_lake(spark, lake):
    hourly = hourly_frame()
    save(spark, hourly, gold_path(lake, "demand_station_hour"), ["hour_start"])
    day = (hourly.groupby(["station", "date_local"], as_index=False)
           .agg(pickups=("pickups", "sum"), arrivals=("arrivals", "sum"),
                net_flow=("net_flow", "sum"), pickups_coverage=("pickups_coverage", "first"),
                arrivals_coverage=("arrivals_coverage", "first"),
                in_dim_station=("in_dim_station", "first"), is_current=("is_current", "first"),
                month=("month", "first")))
    save(spark, day, gold_path(lake, "demand_station_day"))
    save(spark, pd.DataFrame([{
        "date_local": LAST, "hour_local": 8, "hour_start": datetime(2026, 10, 30, 8),
        "pickups": 10, "arrivals": 9, "stations_with_pickups": 2, "pickups_coverage": "complete",
        "arrivals_coverage": "complete", "stations_observed": 2, "bikes_available": 30.0,
        "station_minutes_empty": 5.0, "station_minutes_full": 0.0, "month": "2026-10"}]),
        gold_path(lake, "system_hour"), ["hour_start"])
    save(spark, pd.DataFrame([
        {"station_id": "1", "short_name": "A", "name": "CE-A", "lat": 19.4, "lon": -99.1,
         "capacity": 20, "version": 2, "is_current": True},
        {"station_id": "1", "short_name": "A", "name": "viejo", "lat": 19.4, "lon": -99.1,
         "capacity": 15, "version": 1, "is_current": False},
        {"station_id": "2", "short_name": "C", "name": "CE-C", "lat": 19.5, "lon": -99.2,
         "capacity": 10, "version": 1, "is_current": True}]), table_path(lake, "dim_station"))
    status = []
    for ts, local, sid, bikes, renting, service in (
            ("2026-11-20 16:00", "2026-11-20 10:00", "1", 0, True, True),
            ("2026-11-20 16:00", "2026-11-20 10:00", "2", 3, True, True),
            ("2026-11-20 21:00", "2026-11-20 15:00", "1", 4, True, True),
            ("2026-11-20 21:00", "2026-11-20 15:00", "2", 0, False, True),   # fuera de servicio
            ("2026-11-21 09:00", "2026-11-21 03:00", "1", 0, True, False)):  # cierre nocturno
        status.append({"snapshot_ts": pd.Timestamp(ts), "snapshot_local": pd.Timestamp(local),
                       "station_id": sid, "num_bikes_available": bikes, "is_installed": True,
                       "is_renting": renting, "is_stale": sid == "2",
                       "in_service_hours": service})
    save(spark, pd.DataFrame(status), table_path(lake, "station_status"), ["snapshot_local"])
    save(spark, pd.DataFrame([{"contract": "gbfs.stale_reports", "scope": "2026-11-20",
                               "level": "warning", "value": 0.5}]),
         table_path(lake, "contract_incidents"))
    save(spark, pd.DataFrame([{"grain": "day", "target": "pickups", "model": "ets",
                               "demand_class": "all", "mase_median": 0.8, "selected": True}]),
         gold_path(lake, "forecast_metrics"))
    save(spark, pd.DataFrame([{"station": "A", "target": "pickups", "demand_class": "smooth"}]),
         gold_path(lake, "demand_class"))
    origin = date(2026, 10, 24)
    back = []
    for d in (origin, origin + timedelta(days=1)):
        for model, value in (("ets", 3.0), ("seasonal_naive", 4.0)):
            back.append({"station": "A", "target": "pickups", "grain": "day", "model": model,
                         "origin": origin, "date_local": d,
                         "actual": 5.0, "forecast": value, "complete": True, "scale": 1.0})
    back.append({**back[0], "grain": "hour", "forecast": 9.0})
    save(spark, pd.DataFrame(back), gold_path(lake, "forecast_backtest"))
    nxt = [{"grain": "day", "target": "pickups", "station": "A", "model": model,
            "date_local": date(2026, 10, 31), "forecast": value,
            "demand_class": "smooth", "selected": model == "ets"}
           for model, value in (("ets", 6.0), ("seasonal_naive", 7.0))]
    nxt.append({**nxt[0], "grain": "hour", "forecast": 9.0})
    save(spark, pd.DataFrame(nxt), gold_path(lake, "forecast_next"))
    risk = [{"station": "A", "station_id": "1", "method": method, "is_latest": latest,
             "mark_local": pd.Timestamp("2026-11-23 07:00"), "date_local": date(2026, 11, 23),
             "bikes": 2, "docks": 18, "capacity": 20, "min_bikes_3h": -1.0,
             "min_docks_3h": 17.0, "risk_empty_3h": True, "risk_full_3h": False,
             "minutes_to_empty": 45, "minutes_to_full": 120, "class_empty": "smooth",
             "class_full": "smooth"}
            for method, latest in (("forecast", True), ("stock", True), ("forecast", False))]
    save(spark, pd.DataFrame(risk), gold_path(lake, "stockout_risk"), ["mark_local"])
    save(spark, pd.DataFrame([{"as_of": pd.Timestamp("2026-11-23 07:00"), "rank": 1,
                               "from_station": "C", "from_name": "CE-C", "to_station": "A",
                               "to_name": "CE-A", "bikes": 3, "km": 0.4,
                               "to_minutes_to_empty": 45, "reason": "surplus",
                               "status": "paired"}]), gold_path(lake, "rebalance_plan"), ["as_of"])
    for name in ("risk_evaluation", "risk_evaluation_hour"):
        save(spark, pd.DataFrame([{"event": "empty", "horizon": 3, "method": "forecast",
                                   "split": "test", "precision": 0.7}]), gold_path(lake, name))
    return hourly, day


@pytest.fixture(scope="module")
def exported(spark, tmp_path_factory):
    base = tmp_path_factory.mktemp("export")
    lake, out = (base / "lake").as_posix(), (base / "powerbi").as_posix()
    hourly, day = build_lake(spark, lake)
    return out, hourly, day, export.run(spark, lake, out, now=NOW)


def read(spark, out, name):
    return spark.read.parquet(f"{out}/{name}")


def test_one_parquet_per_table_and_no_timestamp_ntz(spark, exported):
    out, _, _, summary = exported
    folders = {p.name for p in Path(out).iterdir() if p.is_dir()}
    assert folders == set(summary["rows"])
    for name in folders:
        assert len(list((Path(out) / name).glob("*.parquet"))) == 1, name
        schema = read(spark, out, name).schema
        assert not any(isinstance(f.dataType, T.TimestampNTZType) for f in schema), name
    assert summary["rows"]["export_manifest"] == len(folders) - 1
    manifest = read(spark, out, "export_manifest").collect()
    assert {r.table_name for r in manifest} == folders - {"export_manifest"}
    assert {(r.risk_as_of, str(r.last_complete_day)) for r in manifest} == {
        ("2026-11-23 07:00", "2026-10-30")}


def test_rewrite_keeps_a_single_file(spark, exported):
    out, _, _, _ = exported
    lake = str(Path(out).parent / "lake")
    export.run(spark, lake, out, now=NOW)
    for name in ("demand_day", "stations"):
        assert len(list((Path(out) / name).glob("*.parquet"))) == 1


def test_stations_and_risk_use_the_current_version(spark, exported):
    out, _, _, _ = exported
    assert {(r.station, r.name, r.capacity) for r in read(spark, out, "stations").collect()} == {
        ("A", "CE-A", 20), ("C", "CE-C", 10)}
    [risk] = read(spark, out, "risk_latest").collect()
    assert (risk.station, risk.name, risk.as_of, risk.hour_local) == (
        "A", "CE-A", "2026-11-23 07:00", 7)
    [plan] = read(spark, out, "rebalance_plan").collect()
    assert plan.as_of == "2026-11-23 07:00"


def test_profile_uses_complete_service_hours_of_the_last_eight_weeks(spark, exported):
    out, _, _, summary = exported
    profile = read(spark, out, "demand_profile")
    assert summary["last_complete_day"] == "2026-10-30"
    assert {r.station for r in profile.collect()} == {"A"}            # B no está en el feed
    assert not profile.where(F.col("hour_local").isin(*CLOSED)).count()
    got = {(r.weekday, r.hour_local): (r.pickups_mean, r.days) for r in profile.collect()}
    assert len(got) == 7 * 20
    assert got[(1, 8)] == (2.0, 8) and got[(5, 8)] == (1.0, 8) and got[(3, 23)] == (0.0, 8)


def test_forecast_daily_pairs_the_selected_model_with_the_naive(spark, exported):
    out, _, _, _ = exported
    rows = {(r.kind, str(r.date_local)): r for r in read(spark, out, "forecast_daily").collect()}
    assert set(rows) == {("backtest", "2026-10-24"), ("backtest", "2026-10-25"),
                         ("next", "2026-10-31")}
    back = rows[("backtest", "2026-10-24")]
    assert (back.selected_model, back.actual, back.forecast, back.forecast_naive) == (
        "ets", 5.0, 3.0, 4.0)
    ahead = rows[("next", "2026-10-31")]
    assert (ahead.forecast, ahead.forecast_naive, ahead.actual) == (6.0, 7.0, None)


def test_feed_quality_by_day(spark, exported):
    out, _, _, _ = exported
    q = {str(r.date_local): r for r in read(spark, out, "feed_quality_day").collect()}
    d = q["2026-11-20"]
    assert (d.snapshots, d.stations) == (2, 2)
    assert (d.stale_share, d.out_of_service_share, d.empty_share) == (0.5, 0.25, 0.25)


def test_findings_match_the_fixture(exported):
    _, hourly, day, summary = exported
    f = summary["findings"]
    window_start = LAST - timedelta(days=7 * export.PROFILE_WEEKS - 1)
    assert f["window"] == [window_start.isoformat(), LAST.isoformat()]
    expected_years = day.groupby(pd.to_datetime(day["date_local"]).dt.year)["pickups"].sum()
    assert f["pickups_by_year"] == {str(y): int(n) for y, n in expected_years.items()}
    assert f["peak_hour_of_week"] == {"weekday": 1, "hour_local": 0, "pickups_mean": 2.0}
    # Lunes: 19 h × 2 + 4 h × 99 = 434; los demás días, 19 + 396 = 415.
    assert f["daily_pickups_mean"] == {"weekday": 418.8, "weekend": 415.0}
    assert f["zero_pickup_station_hours_share"] == 0.05
    window = hourly[(hourly.station == "A") & hourly.is_service_hour
                    & (hourly.date_local >= window_start) & (hourly.date_local <= LAST)]
    assert f["top_stations"] == [["A", "CE-A", int(window.pickups.sum())]]
    assert f["empty_share_by_hour"] == {10: 0.5, 15: 0.0}
