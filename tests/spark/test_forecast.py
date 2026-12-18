"""Pronóstico con backtesting (spark_jobs.forecast) sobre un gold sintético, en el contenedor."""
from datetime import date, timedelta

import pytest

pytest.importorskip("pyspark")  # fuera del contenedor no hay Spark: se salta todo el módulo
pytest.importorskip("statsmodels")

import pandas as pd  # noqa: E402

from ecobici.forecasting import DAILY_MODELS, HOURLY_MODELS, classify_demand  # noqa: E402
from spark_jobs import forecast  # noqa: E402
from spark_jobs.gold import gold_path  # noqa: E402

pytestmark = pytest.mark.spark

FIRST, LAST = date(2026, 6, 1), date(2026, 9, 29)
SERVICE = [0, *range(5, 24)]
SMALL = {"train_days": 56, "origins": 2, "horizon": 7, "next_days": 14, "vacuum": False}
WEEK = [30, 32, 31, 33, 35, 20, 15]  # lunes a domingo


def hourly_value(station, day, hour):
    """A: perfil semanal con algo de variación; B: se repite exacto cada semana; C: escasa."""
    if hour not in SERVICE:
        return 0
    base = WEEK[day.weekday()] * (1 if 7 <= hour <= 20 else 0.3)
    if station == "A":
        return int(base / 4 + (day.toordinal() * 7 + hour) % 3)
    if station == "B":
        return int(base / 4)
    return 1 if (day.toordinal() + hour) % 9 == 0 else 0


def gold_frames(missing_day=None, bump_after=None):
    rows_h, rows_d = [], []
    day = FIRST
    while day <= LAST:
        cov = "missing" if day == missing_day else "complete"
        totals = {}
        for station in ("A", "B", "C"):
            p_sum = a_sum = 0
            for hour in range(24):
                p = hourly_value(station, day, hour)
                a = hourly_value(station, day, (hour + 1) % 24)
                if bump_after and day >= bump_after:
                    p, a = p * 10, a * 10
                p_sum, a_sum = p_sum + p, a_sum + a
                rows_h.append((station, day, hour, p, a, hour in SERVICE, cov, cov, True))
            totals[station] = (p_sum, a_sum)
            rows_d.append((station, day, p_sum, a_sum, cov, cov, True))
        day += timedelta(days=1)
    hour_cols = ["station", "date_local", "hour_local", "pickups", "arrivals",
                 "is_service_hour", "pickups_coverage", "arrivals_coverage", "in_dim_station"]
    day_cols = ["station", "date_local", "pickups", "arrivals", "pickups_coverage",
                "arrivals_coverage", "in_dim_station"]
    return pd.DataFrame(rows_h, columns=hour_cols), pd.DataFrame(rows_d, columns=day_cols)


def write_gold(spark, lake, **kwargs):
    hourly, daily = gold_frames(**kwargs)
    for name, pdf in (("demand_station_hour", hourly), ("demand_station_day", daily)):
        spark.createDataFrame(pdf).write.format("delta").mode("overwrite") \
            .option("overwriteSchema", True).save(gold_path(lake, name))
    return hourly


def table(spark, lake, name):
    return spark.read.format("delta").load(gold_path(lake, name))


@pytest.fixture(scope="module")
def built(spark, tmp_path_factory):
    lake = tmp_path_factory.mktemp("forecast").as_posix()
    hourly = write_gold(spark, lake)
    return lake, hourly, forecast.run(spark, lake, **SMALL)


def test_windows_tables_and_row_counts(spark, built):
    lake, _, summary = built
    assert summary["last_complete_day"] == "2026-09-29"
    assert summary["windows"] == [["2026-09-16", "2026-09-22"], ["2026-09-23", "2026-09-29"]]
    assert summary["next"] == ["2026-09-30", "2026-10-13"]
    day, hour = len(DAILY_MODELS), len(HOURLY_MODELS)   # desde 0.1.6, día: ingenuo y ETS
    per_group = day * 2 * 7 + hour * 2 * 7 * 20   # 2 ventanas de 7 días; hora: × 20 horas
    assert table(spark, lake, "forecast_backtest").count() == 3 * 2 * per_group
    nxt = table(spark, lake, "forecast_next")
    assert nxt.count() == 3 * 2 * (day * 14 + hour * 14 * 20)
    assert nxt.where("grain = 'day'").where("hour_local IS NOT NULL").count() == 0
    assert nxt.where("forecast < 0").count() == 0
    assert summary["failed_forecasts"] == {} and summary["skipped_windows"] == {}


def test_seasonal_naive_is_exact_on_a_repeating_week(spark, built):
    lake, _, _ = built
    b = table(spark, lake, "forecast_backtest").where(
        "station = 'B' AND model = 'seasonal_naive'")
    assert b.count() > 0
    assert b.where("abs(actual - forecast) > 1e-9").count() == 0


def test_classes_match_the_pure_function(spark, built):
    lake, hourly, _ = built
    window = hourly[hourly.is_service_hour
                    & (hourly.date_local >= LAST - timedelta(days=55))]
    got = {(r.station, r.target): (r.demand_class, r.adi, r.cv2)
           for r in table(spark, lake, "demand_class").collect()}
    for (station, target), (label, adi, cv2) in got.items():
        expected = classify_demand(window[window.station == station][target])
        assert label == expected.label
        assert adi == pytest.approx(expected.adi) and cv2 == pytest.approx(expected.cv2)


def test_metrics_and_one_selected_model_per_class(spark, built):
    lake, _, summary = built
    m = table(spark, lake, "forecast_metrics").collect()
    assert {r.demand_class for r in m} >= {"all"}
    for key in {(r.grain, r.target, r.demand_class) for r in m}:
        group = [r for r in m if (r.grain, r.target, r.demand_class) == key]
        assert sum(r.is_baseline for r in group) == 1
        # Sin MASE (p. ej. la estación B, que se repite exacta: escala 0) no hay a quién elegir.
        expected = 1 if any(r.mase_median is not None for r in group) else 0
        assert sum(r.selected for r in group) == expected, key
    nxt = table(spark, lake, "forecast_next")
    chosen = {tuple(k.split("|")): v for k, v in summary["selected"].items()}
    for r in nxt.where("selected").select("grain", "target", "demand_class", "model") \
            .distinct().collect():
        assert chosen[(r.grain, r.target, r.demand_class)] == r.model


def test_no_leakage_from_after_the_origin(spark, tmp_path):
    lake = tmp_path.as_posix()
    second_origin = date(2026, 9, 23)

    def forecasts():
        rows = table(spark, lake, "forecast_backtest").where(
            f"origin = '{second_origin}'").select("grain", "target", "station", "model",
                                                  "date_local", "hour_local", "forecast")
        return {tuple(r[:-1]): r.forecast for r in rows.collect()}

    write_gold(spark, lake)
    forecast.run(spark, lake, **SMALL)
    before = forecasts()
    write_gold(spark, lake, bump_after=second_origin)  # el futuro cambia por completo
    forecast.run(spark, lake, **SMALL)
    assert forecasts() == before


def test_window_with_an_incomplete_day_is_skipped(spark, tmp_path):
    lake = tmp_path.as_posix()
    write_gold(spark, lake, missing_day=date(2026, 7, 25))  # en el entrenamiento del 1.er origen
    summary = forecast.run(spark, lake, **SMALL)
    assert summary["skipped_windows"] == {"day": 6, "hour": 6}  # 3 estaciones × 2 objetivos
    origins = {r.origin for r in table(spark, lake, "forecast_backtest")
               .select("origin").distinct().collect()}
    assert origins == {date(2026, 9, 23)}


def test_identical_gold_is_reused_without_fitting_or_rewriting(spark, built, monkeypatch):
    from spark_jobs.forecast_cache import table_identity

    lake, _, trained = built
    before = {n: table_identity(spark, gold_path(lake, n)) for n in forecast.FORECAST_TABLES}
    # Gold reconstruye sus tablas en cada corrida, aunque los viajes sean idénticos.
    write_gold(spark, lake)

    def unexpected_training(*args, **kwargs):
        raise RuntimeError("training requested")

    monkeypatch.setattr(forecast, "make_forecaster", unexpected_training)
    reused = forecast.run(spark, lake, **SMALL)
    assert (reused["status"], reused["reuse_check"]) == ("reused", "content_signature")
    assert reused["trained_at"] == trained["trained_at"]
    assert reused["next"] == trained["next"]
    assert reused["metrics_all"] == trained["metrics_all"]
    assert reused["selected"] == trained["selected"]
    assert reused["model_seconds"] == {}
    assert reused["training_model_seconds"] == trained["model_seconds"]
    assert {n: table_identity(spark, gold_path(lake, n))
            for n in forecast.FORECAST_TABLES} == before
    with pytest.raises(RuntimeError, match="training requested"):
        forecast.run(spark, lake, **SMALL, force_retrain=True)


def test_unchanged_gold_is_reused_without_reading_series(spark, built, monkeypatch):
    lake, _, _ = built
    write_gold(spark, lake)   # demanda con el mismo contenido y versiones nuevas
    # Reutiliza por contenido o reentrena (una prueba anterior reescribe demand_class); las
    # dos publican el estado con las versiones nuevas de la demanda.
    first = forecast.run(spark, lake, **SMALL)

    # Gold no volvió a escribir: basta comparar versiones, sin leer las series.
    def unexpected_series(*args, **kwargs):
        raise RuntimeError("series read")

    monkeypatch.setattr(forecast, "series", unexpected_series)
    second = forecast.run(spark, lake, **SMALL)
    assert (second["status"], second["reuse_check"]) == ("reused", "source_versions")
    assert second["trained_at"] == first["trained_at"]
    assert second["metrics_all"] == first["metrics_all"]
    assert second["model_seconds"] == {}
    # Otros parámetros obligan a la firma de contenido.
    with pytest.raises(RuntimeError, match="series read"):
        forecast.run(spark, lake, **{**SMALL, "next_days": SMALL["next_days"] + 1})
