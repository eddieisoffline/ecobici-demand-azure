"""Riesgo de desabasto y rebalanceo (spark_jobs.risk) sobre silver y gold sintéticos."""
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

pytest.importorskip("pyspark")  # fuera del contenedor no hay Spark: se salta todo el módulo
pytest.importorskip("pyarrow")

import pandas as pd  # noqa: E402

from spark_jobs import risk  # noqa: E402
from spark_jobs.gold import gold_path  # noqa: E402
from spark_jobs.silver import table_path  # noqa: E402

pytestmark = pytest.mark.spark

DAYS = [date(2026, 10, 20) + timedelta(days=i) for i in range(4)]
GAP = datetime(2026, 10, 21, 10, 0)          # marca que falta en todas las estaciones
CAL_END = date(2026, 10, 21)
OPEN = timedelta(hours=5, minutes=15)
# station_id, short_name, capacidad, latitud: A y C a 0.5 km; B a 10 km; D sin pronóstico.
STATIONS = {"A": ("1", 20, 19.400), "B": ("2", 20, 19.490), "C": ("3", 20, 19.4045),
            "D": ("4", 10, 19.401)}


def service_minutes(mark: datetime) -> int | None:
    """Minutos desde las 05:15 del día de servicio; None en el cierre (00:30 a 05:00)."""
    day_start = datetime.combine(mark.date(), datetime.min.time()) + OPEN
    if mark < day_start:
        day_start -= timedelta(days=1)
    minutes = int((mark - day_start).total_seconds() // 60)
    return minutes if minutes <= 19 * 60 else None   # hasta las 00:15


def bikes_at(station: str, minutes: int, empty_c: bool) -> int:
    """A baja 1 bici cada 30 min (8 a 0, en ciclo); B se llena igual; C y D, estables."""
    saw = 8 - (minutes // 30) % 9
    return {"A": saw, "B": 20 - saw, "C": 0 if empty_c else 10, "D": 5}[station]


def status_frame(empty_c_after: date | None = None) -> pd.DataFrame:
    rows = []
    for day in DAYS:
        for k in range(96):
            mark = datetime.combine(day, datetime.min.time()) + timedelta(minutes=15 * k)
            if mark == GAP:
                continue
            minutes = service_minutes(mark)
            for name, (sid, cap, _) in STATIONS.items():
                empty_c = name == "C" and empty_c_after is not None and day > empty_c_after \
                    and minutes is not None and minutes % 120 == 0
                bikes = 0 if minutes is None else bikes_at(name, minutes, empty_c)
                rows.append({
                    "snapshot_ts": mark + timedelta(hours=6) - timedelta(seconds=8),  # UTC
                    "station_id": sid, "short_name": name, "capacity": cap,
                    "num_bikes_available": bikes, "num_docks_available": cap - bikes,
                    "is_renting": minutes is not None, "is_installed": True,
                    "is_stale": False})
    return pd.DataFrame(rows)


def forecast_frame() -> pd.DataFrame:
    """Tasas por hora: el modelo elegido encaja con A y B; el ingenuo, a medias."""
    rates = {"A": (2.0, 0.0), "B": (0.0, 2.0), "C": (1.0, 1.0)}
    rows = []
    for day in [*DAYS, DAYS[-1] + timedelta(days=1)]:   # la ventana de las 21:15 llega a las 00:15
        for hour in (0, *range(5, 24)):
            for name, (pick, arrive) in rates.items():
                for target, value in (("pickups", pick), ("arrivals", arrive)):
                    for model, selected, factor in (("sba", True, 1.0),
                                                    ("seasonal_naive", False, 0.5)):
                        rows.append({"grain": "hour", "station": name, "target": target,
                                     "model": model, "date_local": day, "hour_local": hour,
                                     "forecast": value * factor, "selected": selected})
    return pd.DataFrame(rows)


def five_minute_frame(seed: int, **kwargs) -> pd.DataFrame:
    """Las fotos de status_frame más dos vecinas a ±5 min con bicis señuelo, en orden revuelto.

    Así llegan desde el 2026-11-04 (recolector cada 5 min): 3 fotos por marca de 15 min. La
    foto buena está a 8 s de la marca; las señuelo, a 292 y 308 s, con las bicis invertidas.
    """
    base = status_frame(**kwargs)
    decoys = []
    for minutes in (-5, 5):
        d = base.copy()
        d["snapshot_ts"] = d["snapshot_ts"] + timedelta(minutes=minutes)
        d["num_bikes_available"] = d["capacity"] - d["num_bikes_available"]
        d["num_docks_available"] = d["capacity"] - d["num_bikes_available"]
        decoys.append(d)
    return pd.concat([base, *decoys]).sample(frac=1, random_state=seed).reset_index(drop=True)


def write_inputs(spark, lake, status: pd.DataFrame | None = None, **kwargs):
    def save(pdf, path, partitions=1):
        spark.createDataFrame(pdf).repartition(partitions).write.format("delta") \
            .mode("overwrite").option("overwriteSchema", True).save(path)

    save(status_frame(**kwargs) if status is None else status,
         table_path(lake, "station_status"), partitions=1 if status is None else 7)
    save(pd.DataFrame([{"station_id": sid, "name": f"CE-{n}", "lat": lat, "lon": -99.17,
                        "is_current": True} for n, (sid, _, lat) in STATIONS.items()]),
         table_path(lake, "dim_station"))
    save(forecast_frame(), gold_path(lake, "forecast_next"))
    save(pd.DataFrame([{"station": n, "target": t, "demand_class": "smooth"}
                       for n in "ABC" for t in ("pickups", "arrivals")]),
         gold_path(lake, "demand_class"))


def table(spark, lake, name):
    return spark.read.format("delta").load(gold_path(lake, name))


def run(spark, lake):
    return risk.run(spark, lake, cal_end=CAL_END, vacuum=False)


@pytest.fixture(scope="module")
def built(spark, tmp_path_factory):
    lake = tmp_path_factory.mktemp("risk").as_posix()
    write_inputs(spark, lake)
    return lake, run(spark, lake)


def test_rows_methods_and_projection(spark, built):
    lake, summary = built
    df = table(spark, lake, "stockout_risk")
    origins = 4 * 65 - 1                       # 05:15 a 21:15, menos la marca que falta
    assert summary["origins_by_method"] == {"forecast": 3 * origins,
                                            "seasonal_naive": 3 * origins, "stock": 4 * origins}
    a = df.where("station = 'A' AND method = 'forecast' AND "
                 "mark_local = timestamp_ntz'2026-10-20 05:15:00'").first()
    assert (a.bikes, a.min_bikes_1h, a.min_bikes_3h) == (8, 6.0, 2.0)   # 2 retiros por hora
    naive = df.where("station = 'A' AND method = 'seasonal_naive' AND "
                     "mark_local = timestamp_ntz'2026-10-20 05:15:00'").first()
    assert naive.min_bikes_3h == 5.0
    assert df.where("station = 'D' AND method != 'stock'").count() == 0
    # Un solo pronóstico guardado, publicado al escribir el fixture (después de octubre): los
    # orígenes de octubre lo usan como respaldo.
    issues = summary["forecast_issues"]
    assert issues["stored"] == 1 and issues["added"] is not None
    assert [(fallback, n) for _, _, fallback, n in issues["used"]] == [(True, 3 * origins)]
    assert df.where("method = 'stock' AND forecast_issued_at IS NOT NULL").count() == 0
    assert df.where("method != 'stock' AND (forecast_issued_at IS NULL OR NOT issue_fallback)"
                    ).count() == 0


def test_gap_leaves_origins_without_label(spark, built):
    lake, _ = built
    df = table(spark, lake, "stockout_risk").where("station = 'A' AND method = 'stock'")

    def labels(clock):
        r = df.where(f"mark_local = timestamp_ntz'2026-10-21 {clock}:00'").first()
        return r.observed_empty_1h, r.observed_empty_2h, r.observed_empty_3h

    assert labels("09:00") == (None, None, None)       # la marca de las 10:00 cae en 1 h
    assert labels("07:00")[2] is None and labels("07:00")[0] is not None
    assert None not in labels("12:00")


def test_thresholds_and_metrics(spark, built):
    lake, summary = built
    # A se vacía en 3 h si tiene 6 bicis o menos: su mínimo proyectado es bicis − 6.
    assert summary["thresholds"]["forecast/empty/3h"] == 0.5
    assert summary["thresholds"]["forecast/full/3h"] == 0.5
    # Precisión 1 con θ 0.5: cumple la mínima (0.70) y es la que más avisa sin perder precisión.
    assert summary["threshold_rules"]["forecast/empty/3h"] == "min_precision"
    ev = table(spark, lake, "risk_evaluation")
    assert {r.threshold_rule for r in ev.select("threshold_rule").distinct().collect()} <= {
        "min_precision", "max_f1"}
    row = ev.where("event = 'empty' AND horizon = 3 AND method = 'forecast' AND "
                   "split = 'test' AND demand_class = 'all'").first()
    assert (row.precision, row.recall, row.fn) == (1.0, 1.0, 0)
    # Un vaciado que empieza en el último paso solo deja una foto en 0 dentro de la ventana.
    assert row.positives > 0 and 0 < row.brief_share < 0.5
    # D solo tiene stock: se conserva en proyecciones, fuera de la comparación común.
    assert {r.demand_class for r in ev.collect()} == {"all", "smooth"}
    rows = [r for r in ev.collect() if r.demand_class == "all"]
    for event in risk.EVENTS:
        for horizon in risk.HORIZONS:
            for split in ("calibration", "test"):
                group = [r for r in rows if (r.event, r.horizon, r.split)
                         == (event, horizon, split)]
                assert len({(r.origins, r.positives) for r in group}) == 1


def test_thresholds_use_only_calibration(spark, tmp_path):
    lake = tmp_path.as_posix()
    write_inputs(spark, lake, empty_c_after=CAL_END)   # C se vacía a ratos solo en prueba
    changed = run(spark, lake)
    write_inputs(spark, lake)
    base = run(spark, lake)
    assert changed["thresholds"] == base["thresholds"]
    assert changed["test_all"] != base["test_all"]


def test_rebalance_plan_pairs_nearby_donor(spark, built):
    lake, summary = built
    assert summary["as_of"] == "2026-10-23T21:15:00"
    plan = table(spark, lake, "rebalance_plan").orderBy("rank").collect()
    # A tiene 3 bicis (mínimo −3): pide ceil(0.5 + 3) = 4. C, a 0.5 km, da floor(10 − 0.5).
    assert [(r.from_station, r.to_station, r.bikes, r.status) for r in plan] == [
        ("C", "A", 4, "paired"), ("B", None, 4, "unplaced_surplus")]   # B se llena, a 10 km
    assert plan[0].to_name == "CE-A" and plan[0].km == pytest.approx(0.5, abs=0.01)
    latest = table(spark, lake, "stockout_risk").where("is_latest AND method = 'forecast'")
    assert latest.count() == 3


def test_hourly_evaluation_adds_up_to_the_overall_alarm(spark, built):
    """Por hora, con la misma población, cubetas y θ: la suma da la evaluación global."""
    lake, summary = built
    hours = table(spark, lake, "risk_evaluation_hour").collect()
    assert hours and {r.hour_local for r in hours} <= set(range(5, 22))
    overall = {(r.method, r.split): r for r in table(spark, lake, "risk_evaluation")
               .where("event = 'empty' AND horizon = 3 AND demand_class = 'all'").collect()}
    assert {(r.method, r.split) for r in hours} == set(overall)
    for (method, split), total in overall.items():
        rows = [r for r in hours if (r.method, r.split) == (method, split)]
        for col in ("origins", "positives", "tp", "fp", "fn", "tn"):
            assert sum(getattr(r, col) for r in rows) == getattr(total, col), (method, split, col)
        assert {r.threshold for r in rows} == {total.threshold}
        assert all(r.alarms == r.tp + r.fp for r in rows)
    by_hour = summary["empty_3h_by_hour"]
    test = sorted(r.hour_local for r in hours if (r.method, r.split) == ("forecast", "test"))
    assert [h[0] for h in by_hour] == test
    overall_test = next(t for t in summary["test_all"] if tuple(t[:3]) == ("empty", 3, "forecast"))
    assert summary["alarm_empty_3h"]["forecast/test"] == [overall_test[5], overall_test[6]]


def test_nearest_photo_wins_and_ties_go_to_the_earliest(spark, tmp_path):
    lake = tmp_path.as_posix()
    mark = datetime(2026, 11, 5, 16, 15)          # UTC; 10:15 en la CDMX
    rows = [(mark + timedelta(seconds=s), bikes) for s, bikes in
            ((60, 2), (-60, 1), (300, 9), (-299, 8))]  # dos a 60 s: gana la más temprana
    pdf = pd.DataFrame([{"snapshot_ts": ts, "station_id": "1", "short_name": "A",
                         "capacity": 20, "num_bikes_available": b, "num_docks_available": 20 - b,
                         "is_renting": True, "is_installed": True, "is_stale": False}
                        for ts, b in rows])
    spark.createDataFrame(pdf).repartition(4).write.format("delta").save(
        table_path(lake, "station_status"))
    got = risk.read_status(spark, lake).collect()
    assert [(r.station, r.num_bikes_available) for r in got] == [("A", 1)]
    assert got[0].snapshot_ts == mark - timedelta(seconds=60)


def test_five_minute_photos_give_the_same_result_as_fifteen(spark, built, tmp_path):
    """Regresión del muestreo: con 3 fotos por marca, Risk usaba una al azar."""
    lake15, base = built
    plan15 = [tuple(r) for r in table(spark, lake15, "rebalance_plan").orderBy("rank").collect()]
    for seed in (7, 11):                          # dos órdenes distintos: el mismo resultado
        lake = (tmp_path / f"seed{seed}").as_posix()
        write_inputs(spark, lake, status=five_minute_frame(seed))
        summary = run(spark, lake)
        for key in ("thresholds", "threshold_rules", "test_all", "as_of", "plan",
                    "origins_by_method", "calibration_end", "live_inputs",
                    "alarm_empty_3h", "empty_3h_by_hour"):
            assert summary[key] == base[key], key
        plan = [tuple(r) for r in table(spark, lake, "rebalance_plan").orderBy("rank").collect()]
        assert plan == plan15


def test_live_plan_matches_the_job_at_the_latest_mark(spark, built):
    """La Function, con la foto de la marca `is_latest`, arma la misma lista que el job."""
    from ecobici import live_risk

    lake, summary = built
    assert summary["live_inputs"] == {"stations": 3, "horizon_end": "2026-10-24"}  # D sin tasas
    parts = sorted(Path(gold_path(lake, risk.LIVE_INPUTS)).glob("part-*.json"))
    inputs = live_risk.parse_inputs(
        [line for p in parts for line in p.read_text(encoding="utf-8").splitlines()])
    mark = datetime.fromisoformat(summary["as_of"])
    snapshot = mark + timedelta(hours=6) - timedelta(seconds=8)        # UTC, como status_frame
    last_updated = int(snapshot.replace(tzinfo=UTC).timestamp())
    frame = status_frame()
    doc = {"last_updated": last_updated, "data": {"stations": [
        {"station_id": r.station_id, "num_bikes_available": int(r.num_bikes_available),
         "num_docks_available": int(r.num_docks_available), "is_installed": int(r.is_installed),
         "is_renting": int(r.is_renting), "last_reported": last_updated - 60}
        for r in frame[frame.snapshot_ts == snapshot].itertuples()]}}
    plan = live_risk.live_plan(doc, inputs)
    assert plan["status"] == "ok" and plan["as_of"] == summary["as_of"]
    assert plan["summary"] == summary["plan"]
    fields = ("rank", "from_station", "from_name", "to_station", "to_name", "bikes", "km",
              "to_minutes_to_empty", "reason", "status")
    job = [tuple(r[f] for f in fields)
           for r in table(spark, lake, "rebalance_plan").orderBy("rank").collect()]
    assert [tuple(m[f] for f in fields) for m in plan["moves"]] == job


def test_projector_rejects_two_photos_in_one_mark():
    status = pd.DataFrame([{"station": "A", "station_id": "1", "local_s": 0, "capacity": 20,
                            "num_bikes_available": b, "num_docks_available": 20 - b,
                            "is_renting": True, "is_installed": True, "is_stale": False}
                           for b in (1, 2)])
    with pytest.raises(ValueError, match="más de una foto"):
        risk.make_projector({0})(status, pd.DataFrame(
            columns=["station", "method", "target", "slot_s", "forecast"]))


def test_forecast_starts_after_old_stock_cutoff(spark, tmp_path, monkeypatch):
    """Regresión Azure: el histórico de stock empieza antes que forecast_next."""
    lake = tmp_path.as_posix()
    write_inputs(spark, lake)
    rates = forecast_frame()
    spark.createDataFrame(rates[rates.date_local >= DAYS[2]]).write.format("delta") \
        .mode("overwrite").save(gold_path(lake, "forecast_next"))
    summary = risk.run(spark, lake, vacuum=False)
    assert summary["calibration_end"] == DAYS[2].isoformat()
    assert summary["evaluation_population"] == "common_station_origin"
    assert all(t is not None for t in summary["thresholds"].values())
    assert summary["plan"]["risk_empty"] > 0
    assert summary["plan"]["moves_and_bikes"]

    # Un override fuera del solapamiento falla antes de reemplazar cualquier tabla.
    def unexpected_write(*args, **kwargs):
        pytest.fail("No escribir resultados con calibración inválida")
    monkeypatch.setattr(risk, "write_table", unexpected_write)
    with pytest.raises(ValueError, match="sin datos de calibration"):
        risk.run(spark, lake, cal_end=CAL_END, vacuum=False)


def test_projector_uses_the_forecast_in_force():
    """Cada origen usa el último pronóstico publicado hasta su día, aunque haya uno más nuevo."""
    oct19, oct20, oct21 = date(2026, 10, 19), date(2026, 10, 20), date(2026, 10, 21)
    issues = [(oct20, 1), (oct21, 2)]
    status = pd.DataFrame([{"station": "A", "station_id": "1",
                            "local_s": risk._seconds_of(datetime.combine(d, datetime.min.time())
                                                        + timedelta(hours=10)),
                            "capacity": 20, "num_bikes_available": 8, "num_docks_available": 12,
                            "is_renting": True, "is_installed": True, "is_stale": False}
                           for d in (oct19, oct20, oct21)])
    # El 1 retira 4 bicis por hora todos los días; el 2, ninguna.
    rates = pd.DataFrame([{"station": "A", "method": "forecast", "target": target,
                           "issue_us": issue,
                           "slot_s": risk._seconds_of(datetime.combine(d, datetime.min.time())
                                                      + timedelta(hours=h)),
                           "forecast": 4.0 if issue == 1 and target == "pickups" else 0.0}
                          for issue in (1, 2) for d in (oct19, oct20, oct21) for h in range(24)
                          for target in ("pickups", "arrivals")])
    out = risk.make_projector(set(status.local_s), issues)(status, rates)
    got = {(risk._local(r.local_s).date(), r.method): (r.issue_us, r.issue_fallback,
                                                       r.min_bikes_3h)
           for r in out.itertuples()}
    assert got[(oct19, "forecast")] == (1, True, -4.0)     # antes del primero: respaldo
    assert got[(oct20, "forecast")] == (1, False, -4.0)
    assert got[(oct21, "forecast")] == (2, False, 8.0)     # el 2 ya estaba vigente
    stock_issue, stock_fallback, _ = got[(oct21, "stock")]
    assert pd.isna(stock_issue) and stock_fallback is None   # `stock` no usa pronóstico
    assert (oct20, "seasonal_naive") not in got            # el ingenuo no tiene tasas aquí


def test_forecast_issues_are_saved_once_per_write(spark, tmp_path):
    from zoneinfo import ZoneInfo

    lake = tmp_path.as_posix()
    write_inputs(spark, lake)
    first = risk.sync_forecast_issues(spark, lake)
    assert first is not None
    assert risk.sync_forecast_issues(spark, lake) is None          # sin escritura nueva
    stored = table(spark, lake, risk.ISSUES)
    assert stored.count() == len(forecast_frame())                 # sba elegido + ingenuo
    assert {r.method for r in stored.select("method").distinct().collect()} == {
        "forecast", "seasonal_naive"}

    rates = forecast_frame().assign(forecast=lambda d: d.forecast * 2)
    spark.createDataFrame(rates).write.format("delta").mode("overwrite").save(
        gold_path(lake, "forecast_next"))
    second = risk.sync_forecast_issues(spark, lake)
    assert second is not None and second >= first
    issues = risk.read_issues(spark, lake)
    assert len(issues) == 2 and issues[0][1] < issues[1][1]
    local = datetime.fromisoformat(second).astimezone(ZoneInfo("America/Mexico_City")).date()
    assert issues[1][0] == local                                   # vale desde su día local


def test_evaluation_window_keeps_the_last_days(spark, tmp_path):
    lake = tmp_path.as_posix()
    write_inputs(spark, lake)
    summary = risk.run(spark, lake, vacuum=False, eval_days=2)
    # La última foto es del 23 a las 23:44:52 (8 s antes de la marca de las 23:45).
    assert summary["window"] == ["2026-10-21T23:44:52", "2026-10-23T23:44:52"]
    assert summary["calibration_end"] == DAYS[2].isoformat()
    days = table(spark, lake, "stockout_risk").agg({"date_local": "min"}).first()[0]
    assert days == DAYS[2]
    assert all(t is not None for t in summary["thresholds"].values())


@pytest.mark.parametrize("days", [[], [date(2026, 10, 31)]])
def test_calibration_needs_separate_days(spark, days):
    rows = [(d, "stock", False) for d in days]
    frame = spark.createDataFrame(
        rows, "date_local date, method string, observed_empty_3h boolean")
    with pytest.raises(ValueError, match="al menos dos días"):
        risk.calibration_end(frame)


def test_common_evaluation_purges_labels_crossing_split(spark):
    marks = [(datetime(2026, 10, 31, 20, 45), "calibration"),
             (datetime(2026, 10, 31, 21, 0), "calibration"),
             (datetime(2026, 11, 1, 5, 15), "test")]
    rows = [("A", i, method, mark, split) for i, (mark, split) in enumerate(marks)
            for method in risk.METHODS]
    # Historia de stock anterior y estación sin ingenuo: fuera de la comparación.
    rows += [("B", 3, "stock", datetime(2026, 10, 20, 10), "calibration")]
    rows += [("C", 4, method, marks[0][0], "calibration")
             for method in ("forecast", "stock")]
    df = spark.createDataFrame(rows, "station string, local_s long, method string, "
                                     "mark_local timestamp_ntz, split string")
    result = risk.evaluation_origins(df, date(2026, 10, 31)).collect()
    assert len(result) == 6
    assert {(r.station, r.local_s) for r in result} == {("A", 0), ("A", 2)}


@pytest.mark.parametrize("bad_split", ["calibration", "test", "no_positives"])
def test_evaluate_rejects_unusable_population(bad_split):
    from types import SimpleNamespace

    rows = [SimpleNamespace(method=m, event=e, horizon=h, split=s,
                            demand_class="smooth", bucket=0.0,
                            pos=0 if bad_split == "no_positives" else 1, neg=1, brief=0)
            for m in risk.METHODS for e in risk.EVENTS for h in risk.HORIZONS
            for s in ("calibration", "test") if s != bad_split]
    with pytest.raises(ValueError, match="Risk sin"):
        risk.evaluate(rows)
