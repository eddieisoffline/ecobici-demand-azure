"""Modelos de pronóstico, clases y métricas (ecobici.forecasting), sin Spark."""
from datetime import date

import numpy as np
import pytest

from ecobici.forecasting import (
    DAILY_MODELS,
    HOURLY_MODELS,
    Window,
    backtest_windows,
    classify_demand,
    croston,
    error_metrics,
    fit_arima,
    fit_ets,
    mase_scale,
    sample_stations,
    seasonal_naive,
    tsb,
)


@pytest.mark.parametrize(("values", "label"), [
    ([3, 4, 3, 4, 3, 4], "smooth"),             # ADI 1, CV² chico
    ([1, 9, 1, 9, 1, 9], "erratic"),            # ADI 1, CV² grande
    ([0, 0, 3, 0, 0, 3, 0, 0, 4], "intermittent"),
    ([0, 0, 1, 0, 0, 9, 0, 0, 1], "lumpy"),
    ([0, 0, 0], "no_demand"),
])
def test_classify_demand_quadrants(values, label):
    assert classify_demand(values).label == label


def test_classify_demand_values():
    c = classify_demand([0, 0, 3, 0, 0, 3, 0, 0, 4])
    assert (c.adi, c.nonzero, c.periods) == (3.0, 3, 9)
    sizes = np.array([3, 3, 4])
    assert c.cv2 == pytest.approx((sizes.std() / sizes.mean()) ** 2)


def test_seasonal_naive_repeats_the_last_week():
    week = [1, 2, 3, 4, 5, 6, 7]
    assert seasonal_naive([0] * 7 + week, 10).tolist() == week + [1, 2, 3]
    with pytest.raises(ValueError):
        seasonal_naive([1, 2], 3)


def test_croston_and_sba_by_hand():
    y = [0, 2, 0, 0, 4]
    # inicio: tamaño 2, intervalo 2. En t=4: tamaño 2 + 0.1·(4 − 2) = 2.2;
    # intervalo 2 + 0.1·(3 − 2) = 2.1.
    assert croston(y, 3).tolist() == pytest.approx([2.2 / 2.1] * 3)
    assert croston(y, 1, variant="sba")[0] == pytest.approx(2.2 / 2.1 * 0.95)
    assert croston([0, 0, 0], 2).tolist() == [0, 0]
    with pytest.raises(ValueError):
        croston(y, 1, variant="otro")


def test_tsb_by_hand():
    y = [0, 2, 0, 0, 4]
    # inicio: tamaño 2, probabilidad 1/2; dos ceros: 0.45, 0.405; demanda: 0.4645 y 2.2.
    assert tsb(y, 2).tolist() == pytest.approx([0.4645 * 2.2] * 2)
    assert tsb([0, 0], 1).tolist() == [0]


def test_mase_scale_pools_series_and_rejects_zero():
    a = [1, 1, 1, 1, 1, 1, 1, 3]   # una diferencia estacional: |3 − 1| = 2
    b = [0] * 8                    # otra: 0
    assert mase_scale([a]) == 2
    assert mase_scale([a, b]) == 1
    assert mase_scale([b]) is None
    assert mase_scale([[1, 2]]) is None


def test_error_metrics():
    e = error_metrics([1, 3], [2, 1], scale=2)
    assert (e.mae, e.rmse, e.mase) == (1.5, pytest.approx((5 / 2) ** 0.5), 0.75)
    assert error_metrics([1], [1], None).mase is None


def test_backtest_windows_end_on_the_last_complete_day():
    windows = backtest_windows(date(2026, 9, 29))
    assert len(windows) == 8
    assert windows[0] == Window(date(2026, 8, 5), date(2026, 8, 11), date(2026, 2, 4))
    assert windows[-1] == Window(date(2026, 9, 23), date(2026, 9, 29), date(2026, 3, 25))
    assert all((w.end - w.origin).days == 6 for w in windows)


def test_sample_stations_takes_turns_between_classes():
    classes = [("001", "lumpy"), ("002", "lumpy"), ("003", "lumpy"), ("004", "smooth"),
               ("005", "intermittent"), ("006", "intermittent")]
    # Por turnos entre intermittent, lumpy y smooth: 005, 001, 004; luego 006.
    assert sample_stations(classes, 4) == ["001", "004", "005", "006"]
    assert sample_stations(classes, 10) == sorted(s for s, _ in classes)
    assert sample_stations(classes, 0) == []


def weekly_series(weeks=20, seed=0):
    rng = np.random.default_rng(seed)
    profile = np.array([30, 32, 31, 33, 35, 20, 15], dtype=float)
    return np.tile(profile, weeks) + rng.normal(0, 1, 7 * weeks)


@pytest.mark.parametrize("fit", [fit_ets, fit_arima], ids=["ets", "arima"])
def test_statsmodels_models_are_deterministic_and_non_negative(fit):
    pytest.importorskip("statsmodels")
    y = weekly_series()
    first, second = fit(y, 14), fit(y, 14)
    assert len(first) == 14 and (first >= 0).all()
    assert first.tolist() == second.tolist()
    # Con un perfil semanal claro, el pronóstico sigue el perfil (sábado y domingo bajos).
    assert first[5] < first[0] and first[6] < first[0]
    assert fit(np.zeros(28), 7).tolist() == [0] * 7


def test_model_registries():
    # ARIMA salió del registro diario en 0.1.6; fit_arima queda para reproducir backtests.
    assert set(DAILY_MODELS) == {"seasonal_naive", "ets"}
    assert set(HOURLY_MODELS) == {"seasonal_naive", "croston", "sba", "tsb"}
    assert HOURLY_MODELS["sba"]([0, 2, 0, 0, 4], 1)[0] == pytest.approx(2.2 / 2.1 * 0.95)
