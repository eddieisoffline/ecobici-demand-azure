"""Modelos de pronóstico por estación, su clasificación y sus métricas (docs/pronostico.md).

Todo es numpy y se prueba sin Spark. ETS y ARIMA usan statsmodels (extra `forecast`), que
se importa dentro de la función. spark_jobs/forecast.py los corre por estación con
applyInPandas.

- Por día: ingenuo estacional (lag 7) y ETS. ARIMA salió del registro en 0.1.6 (decisión del
  autor, 2026-11-21): era casi el 80 % del tiempo de entrenamiento en Azure y ETS quedaba a
  0.003 de MASE mediana. `fit_arima` se conserva para reproducir los backtests anteriores.
- Por hora: una serie por estación y hora del día, con un valor por día. Sobre ella van el
  ingenuo estacional (misma hora de la semana anterior), Croston, SBA y TSB.
"""
from __future__ import annotations

import warnings
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, timedelta

import numpy as np

SEED = 20261021        # los modelos son deterministas; queda fija por si algo usa aleatoriedad
SEASON = 7             # días: la semana
ADI_CUTOFF = 1.32      # Syntetos-Boylan
CV2_CUTOFF = 0.49
ALPHA = 0.1            # suavizamiento de Croston, SBA y TSB (tamaño de la demanda)
BETA = 0.1             # TSB: suavizamiento de la probabilidad de demanda
ARIMA_ORDER = (1, 0, 1)
ARIMA_SEASONAL_ORDER = (0, 1, 1, SEASON)


# --- clases de demanda ---------------------------------------------------------------------

@dataclass(frozen=True)
class DemandClass:
    label: str            # smooth, erratic, intermittent, lumpy o no_demand
    adi: float | None     # periodos / periodos con demanda
    cv2: float | None     # (desviación / media)² de las demandas distintas de cero
    nonzero: int
    periods: int


def demand_label(adi: float, cv2: float) -> str:
    if adi < ADI_CUTOFF:
        return "smooth" if cv2 < CV2_CUTOFF else "erratic"
    return "intermittent" if cv2 < CV2_CUTOFF else "lumpy"


def classify_demand(values: Iterable[float]) -> DemandClass:
    """Clasificación de Syntetos-Boylan con ADI y CV² (desviación poblacional)."""
    y = np.asarray(list(values), dtype=float)
    sizes = y[y > 0]
    if len(sizes) == 0:
        return DemandClass("no_demand", None, None, 0, len(y))
    adi = len(y) / len(sizes)
    cv2 = float((sizes.std() / sizes.mean()) ** 2)
    return DemandClass(demand_label(adi, cv2), adi, cv2, len(sizes), len(y))


# --- modelos ------------------------------------------------------------------------------

def seasonal_naive(train: Sequence[float], horizon: int, season: int = SEASON) -> np.ndarray:
    """ŷ(t + h) = y(t + h − season): repite la última temporada."""
    y = np.asarray(train, dtype=float)
    if len(y) < season:
        raise ValueError(f"hacen falta {season} valores; hay {len(y)}")
    last = y[-season:]
    return np.array([last[h % season] for h in range(horizon)])


def croston(train: Sequence[float], horizon: int, alpha: float = ALPHA,
            variant: str = "classic") -> np.ndarray:
    """Croston (o SBA con `variant="sba"`): tamaño / intervalo, suavizados aparte.

    Empieza con la primera demanda y con el número de periodos hasta ella. El pronóstico es
    plano. SBA lo multiplica por (1 − α/2) para corregir el sesgo de Croston.
    """
    if variant not in ("classic", "sba"):
        raise ValueError(f"variante desconocida: {variant!r}")
    y = np.asarray(train, dtype=float)
    demand = np.flatnonzero(y > 0)
    if len(demand) == 0:
        return np.zeros(horizon)
    size, interval, since = y[demand[0]], float(demand[0] + 1), 1
    for value in y[demand[0] + 1:]:
        if value > 0:
            size += alpha * (value - size)
            interval += alpha * (since - interval)
            since = 1
        else:
            since += 1
    level = size / interval
    if variant == "sba":
        level *= 1 - alpha / 2
    return np.full(horizon, level)


def tsb(train: Sequence[float], horizon: int, alpha: float = ALPHA,
        beta: float = BETA) -> np.ndarray:
    """Teunter-Syntetos-Babai: probabilidad de demanda (cada periodo) × tamaño (al haberla)."""
    y = np.asarray(train, dtype=float)
    demand = np.flatnonzero(y > 0)
    if len(demand) == 0:
        return np.zeros(horizon)
    size, prob = y[demand[0]], 1 / (demand[0] + 1)
    for value in y[demand[0] + 1:]:
        if value > 0:
            prob += beta * (1 - prob)
            size += alpha * (value - size)
        else:
            prob += beta * (0 - prob)
    return np.full(horizon, prob * size)


def _quiet_fit(build):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # avisos de convergencia: el resultado se mide igual
        return build()


def fit_ets(train: Sequence[float], horizon: int) -> np.ndarray:
    """Holt-Winters aditivo, sin tendencia y con estacionalidad semanal."""
    from statsmodels.tsa.holtwinters import ExponentialSmoothing

    y = np.asarray(train, dtype=float)
    if not y.any():
        return np.zeros(horizon)
    model = _quiet_fit(lambda: ExponentialSmoothing(
        y, trend=None, seasonal="add", seasonal_periods=SEASON,
        initialization_method="estimated").fit())
    return np.clip(model.forecast(horizon), 0, None)


def fit_arima(train: Sequence[float], horizon: int) -> np.ndarray:
    """SARIMA con órdenes fijos (1,0,1)(0,1,1,7): sin búsqueda, para que el costo sea fijo."""
    from statsmodels.tsa.statespace.sarimax import SARIMAX

    y = np.asarray(train, dtype=float)
    if not y.any():
        return np.zeros(horizon)
    model = _quiet_fit(lambda: SARIMAX(
        y, order=ARIMA_ORDER, seasonal_order=ARIMA_SEASONAL_ORDER).fit(disp=False))
    return np.clip(model.forecast(horizon), 0, None)


DAILY_MODELS = {
    "seasonal_naive": seasonal_naive,
    "ets": fit_ets,
}
HOURLY_MODELS = {
    "seasonal_naive": seasonal_naive,
    "croston": croston,
    "sba": lambda y, h: croston(y, h, variant="sba"),
    "tsb": tsb,
}
BASELINE = "seasonal_naive"


# --- métricas y ventanas ------------------------------------------------------------------

def mase_scale(series: Iterable[Sequence[float]], season: int = SEASON) -> float | None:
    """MAE del ingenuo estacional dentro de la muestra, juntando todas las series dadas.

    None si no hay con qué medir o si todo es cero (la MASE no se define).
    """
    diffs = []
    for s in series:
        y = np.asarray(s, dtype=float)
        if len(y) > season:
            diffs.append(np.abs(y[season:] - y[:-season]))
    if not diffs:
        return None
    scale = float(np.concatenate(diffs).mean())
    return scale if scale > 0 else None


@dataclass(frozen=True)
class Errors:
    mae: float
    rmse: float
    mase: float | None


def error_metrics(actual: Sequence[float], forecast: Sequence[float],
                  scale: float | None) -> Errors:
    a, f = np.asarray(actual, dtype=float), np.asarray(forecast, dtype=float)
    mae = float(np.abs(a - f).mean())
    rmse = float(np.sqrt(((a - f) ** 2).mean()))
    return Errors(mae, rmse, mae / scale if scale else None)


@dataclass(frozen=True)
class Window:
    origin: date        # primer día pronosticado
    end: date           # último día pronosticado
    train_start: date   # primer día de entrenamiento; el último es origin − 1


def sample_stations(classes: Iterable[tuple[str, str]], n: int) -> list[str]:
    """`n` estaciones repartidas entre clases, tomando una de cada clase por turno.

    `classes` son parejas (estación, clase). Determinista: el prototipo de PLAN.md.
    """
    by_class: dict[str, list[str]] = {}
    for station, label in sorted(classes):
        by_class.setdefault(label, []).append(station)
    queues = [stations for _, stations in sorted(by_class.items())]
    picked: list[str] = []
    while len(picked) < n and any(queues):
        for queue in queues:
            if queue and len(picked) < n:
                picked.append(queue.pop(0))
    return sorted(picked)


def backtest_windows(last_day: date, n: int = 8, horizon: int = 7,
                     train_days: int = 182) -> list[Window]:
    """`n` semanas de prueba seguidas que terminan en `last_day`, de la más vieja a la nueva."""
    windows = []
    for k in range(n, 0, -1):
        end = last_day - timedelta(days=horizon * (k - 1))
        origin = end - timedelta(days=horizon - 1)
        windows.append(Window(origin, end, origin - timedelta(days=train_days)))
    return windows
