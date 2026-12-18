"""Proyección, etiquetas, umbrales y rebalanceo (ecobici.risk), sin Spark."""
import math
from datetime import date, datetime

import pytest

from ecobici.risk import (
    StationRisk,
    average_precision,
    best_threshold,
    bucket_of,
    choose_threshold,
    haversine_km,
    horizon_minimums,
    is_origin_time,
    issue_in_force,
    longest_zero_run,
    metrics_at,
    minutes_below,
    observed_labels,
    plan_rebalancing,
    project_path,
    slot_rates,
    threshold_curve,
)

DAY = date(2026, 10, 20)


def test_origin_window():
    assert is_origin_time(datetime(2026, 10, 20, 5, 15))
    assert is_origin_time(datetime(2026, 10, 20, 21, 15))
    assert not is_origin_time(datetime(2026, 10, 20, 5, 0))   # el feed sigue cerrado
    assert not is_origin_time(datetime(2026, 10, 20, 21, 30))  # la ventana cruzaría el cierre


def test_issue_in_force_is_the_last_published_up_to_the_day():
    nov23, dec07 = date(2026, 11, 23), date(2026, 12, 7)
    issues = [(nov23, 1), (dec07, 2), (dec07, 3)]   # dos publicados el 7: gana el último
    assert issue_in_force(date(2026, 11, 23), issues) == (1, False)
    assert issue_in_force(date(2026, 12, 6), issues) == (1, False)
    assert issue_in_force(date(2026, 12, 7), issues) == (3, False)
    assert issue_in_force(date(2027, 1, 3), issues) == (3, False)
    # Antes del primero guardado: ese primero, marcado como respaldo.
    assert issue_in_force(date(2026, 11, 16), issues) == (1, True)
    assert issue_in_force(DAY, []) is None


def test_slot_rates_split_hours_and_missing_forecast():
    hourly = {(DAY, 10): 4.0, (DAY, 11): 8.0}
    rates = slot_rates(hourly, datetime(2026, 10, 20, 10, 15), steps=8)
    # 10:15, 10:30 y 10:45 son de la hora 10; de 11:00 a 11:45, de la 11; a las 12:00 no hay.
    assert rates[:7].tolist() == [1, 1, 1, 2, 2, 2, 2]
    assert math.isnan(rates[7])


def test_slot_rates_closed_hours_are_zero():
    rates = slot_rates({(DAY, 0): 2.0}, datetime(2026, 10, 20, 0, 15), steps=5)
    assert rates.tolist() == [0.5, 0.5, 0.5, 0, 0]  # desde la 01:00, cerrado


def test_project_path_and_minimums():
    path = project_path(5, outflow=[1, 1, 1], inflow=[0, 0.5, 0])
    assert path.tolist() == [4, 3.5, 2.5]
    docks = project_path(2, outflow=[0, 0.5, 0], inflow=[1, 1, 1])  # anclajes: al revés
    assert docks.tolist() == [3, 3.5, 4.5]
    twelve = [5, 4, 3, 4, 2, 6, 6, 6, 1, 6, 6, 6]
    assert horizon_minimums(twelve) == [3, 2, 1]


def test_minutes_below():
    assert minutes_below([3, 2, 0.4, 1], 0.5) == 45
    assert minutes_below([3, 2], 0.5) is None
    assert minutes_below([3, 2], None) is None


def test_observed_labels_with_missing_marks():
    values = [2, 1, 1, 1, 1, 0, 1, 1, None, 1, 1, 1]
    assert observed_labels(values) == [False, True, None]
    assert observed_labels([1, None] + [1] * 10) == [None, None, None]
    assert observed_labels([0] + [1] * 11) == [True, True, True]


def test_longest_zero_run():
    assert longest_zero_run([1, 0, 0, 1, 0, None, 0]) == 2
    assert longest_zero_run([1, 2, 3]) == 0


def test_bucket_of():
    assert bucket_of(2) == 2.0
    assert bucket_of(2.3) == 2.0
    assert bucket_of(-0.2) == -0.5
    assert bucket_of(1000) == 100.0


# Cubeta -> (positivos, negativos). 5 positivos y 5 negativos.
HIST = {0.0: (3, 1), 0.5: (1, 1), 1.0: (1, 3)}


def test_threshold_curve_and_best_threshold():
    curve = threshold_curve(HIST)
    assert [m.threshold for m in curve] == [0.5, 1.0, 1.5]
    assert [(m.tp, m.fp, m.fn, m.tn) for m in curve] == [(3, 1, 2, 4), (4, 2, 1, 3), (5, 5, 0, 0)]
    assert [round(m.f1, 4) for m in curve] == [0.6667, 0.7273, 0.6667]
    assert best_threshold(HIST) == 1.0
    assert best_threshold({0.0: (0, 4)}) is None


def test_choose_threshold_with_minimum_precision():
    # θ 0.5: precisión 0.75; θ 1.0: 0.667; θ 1.5: 0.5.
    assert choose_threshold(HIST, 0.7) == (0.5, "min_precision")
    assert choose_threshold(HIST, 0.6) == (1.0, "min_precision")   # avisa más y sigue ≥ 0.6
    assert choose_threshold(HIST, 0.8) == (1.0, "max_f1")          # nadie llega: máximo F1
    assert choose_threshold(HIST, None) == (1.0, "max_f1")
    assert choose_threshold({0.0: (0, 4)}, 0.7) == (None, "max_f1")


def test_metrics_at():
    m = metrics_at(HIST, 1.0)
    assert (m.tp, m.fp, m.fn, m.tn) == (4, 2, 1, 3)
    assert m.precision == pytest.approx(4 / 6) and m.recall == pytest.approx(0.8)
    none = metrics_at(HIST, None)
    assert (none.tp, none.fp, none.fn, none.tn) == (0, 0, 5, 5)
    assert none.precision is None and none.f1 is None


def test_average_precision():
    # 0.6·0.75 + 0.2·(4/6) + 0.2·0.5
    assert average_precision(HIST) == pytest.approx(0.45 + 0.2 * 4 / 6 + 0.1)
    assert average_precision({0.0: (0, 3)}) is None


def test_haversine():
    # 0.01° de longitud a 19.43° de latitud: 1.1119 km · cos(19.43°)
    assert haversine_km(19.4326, -99.1332, 19.4326, -99.1232) == pytest.approx(1.0487, abs=1e-3)
    assert haversine_km(19.4, -99.17, 19.402, -99.17) == pytest.approx(0.2224, abs=1e-3)


def station(name, lat, *, bikes=5, docks=10, min_bikes=5.0, min_docks=5.0, minutes=None,
            empty=False, full=False):
    return StationRisk(name, name, lat, -99.17, bikes, docks, min_bikes, min_docks, minutes,
                       empty, full)


def test_plan_rebalancing_priorities_and_limits():
    stations = [
        station("R1", 19.400, docks=10, min_bikes=-1.2, minutes=30, empty=True),  # pide 4
        station("R2", 19.403, docks=1, min_bikes=1.0, minutes=90, empty=True),    # pide 1
        station("R3", 19.500, min_bikes=0.0, minutes=15, empty=True),             # 11 km: nadie
        station("DS", 19.402, bikes=8, min_bikes=6.8),                            # da 4
        station("DF", 19.404, bikes=20, min_docks=0.2, full=True),                # da 2
        station("F2", 19.300, bikes=9, min_docks=0.0, full=True),                 # da 2, lejos
    ]
    moves = plan_rebalancing(stations, theta_empty=2.5, theta_full=1.5)
    got = [(m.rank, m.from_station, m.to_station, m.bikes, m.reason, m.status) for m in moves]
    assert got == [
        (1, None, "R3", 3, None, "unmet_need"),           # la más urgente, sin donadoras cerca
        (2, "DS", "R1", 4, "surplus", "paired"),          # la más cercana (0.22 km) cubre todo
        (3, "DF", "R2", 1, "full_risk", "paired"),        # R2 pide 1: solo le cabe 1
        (4, "DF", None, 1, "full_risk", "unplaced_surplus"),
        (5, "F2", None, 2, "full_risk", "unplaced_surplus"),
    ]
    assert moves[1].km == pytest.approx(0.222, abs=1e-3)
    assert moves[1].to_minutes_to_empty == 30


def test_plan_rebalancing_prefers_full_station_at_equal_distance():
    stations = [
        station("R", 19.400, docks=10, min_bikes=0.0, minutes=15, empty=True),     # pide 3
        station("DS", 19.401, bikes=8, min_bikes=6.8),
        station("DF", 19.401, bikes=20, min_docks=0.0, full=True),               # misma distancia
    ]
    moves = plan_rebalancing(stations, theta_empty=2.5, theta_full=1.5)
    assert [(m.from_station, m.bikes) for m in moves if m.status == "paired"] == [
        ("DF", 2), ("DS", 1)]
    assert plan_rebalancing(stations, theta_empty=None, theta_full=1.5) == []
