"""Riesgo de desabasto por estación: proyección, etiquetas observadas, umbrales y rebalanceo.

Todo es numpy y se prueba sin Spark (docs/riesgo.md). spark_jobs/risk.py lo corre por estación
con applyInPandas. Queda puro para que más adelante la Function pueda calcular la lista cada
15 min con la última foto.

- Proyección: bicis tras cada paso de 15 min = bicis de la foto − retiros + llegadas
  pronosticados; los anclajes, al revés.
- Etiqueta observada: alguna foto del feed en 0 bicis (o 0 anclajes) dentro del horizonte.
- Umbral: se predice el evento si el puntaje (el mínimo proyectado) es menor que θ; θ se
  elige con histogramas de una partición de calibración.
"""
from __future__ import annotations

import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta

import numpy as np

STEP_MIN = 15
STEPS = 12                  # 3 h de pasos de 15 min
HORIZONS = (1, 2, 3)        # horas
CLOSED_HOURS = (1, 2, 3, 4)  # sin servicio: el pronóstico no las trae y valen 0
ORIGIN_FIRST = time(5, 15)  # la foto de las 05:00 todavía está cerrada (medido 2026-11-02)
ORIGIN_LAST = time(21, 15)  # la ventana de 3 h termina antes del cierre de las 00:30
BUCKET = 0.5                # ancho de las cubetas del puntaje
MIN_PRECISION = 0.70        # el umbral pide esta precisión en calibración (decisión 2026-11-02)
SCORE_CLIP = (-50.0, 100.0)
MAX_KM = 3.0
EARTH_KM = 6371.0


def is_origin_time(t: datetime) -> bool:
    return ORIGIN_FIRST <= t.time() <= ORIGIN_LAST


# --- proyección ---------------------------------------------------------------------------

def slot_rates(hourly: Mapping[tuple[date, int], float], origin: datetime,
               steps: int = STEPS) -> np.ndarray:
    """Tasa de cada paso de 15 min después de `origin`: el pronóstico de la hora en que empieza
    el paso, entre 4. Las horas de cierre valen 0; una hora de servicio sin pronóstico, NaN."""
    out = np.empty(steps)
    for k in range(steps):
        start = origin + timedelta(minutes=STEP_MIN * k)
        if start.hour in CLOSED_HOURS:
            out[k] = 0.0
        else:
            out[k] = hourly.get((start.date(), start.hour), math.nan) / 4
    return out


def issue_in_force(day: date, issues: Sequence[tuple[date, int]]) -> tuple[int, bool] | None:
    """El pronóstico vigente el día de un origen: el último publicado hasta ese día.

    `issues` son (día local de publicación, id), ordenados. Un origen anterior al primer
    pronóstico guardado usa ese primero, con la marca de respaldo en True: no hay fuga, porque
    todo pronóstico empieza después de su último día de entrenamiento, pero no es el que estaba
    en uso. Sin pronósticos, None.
    """
    if not issues:
        return None
    in_force = [issue for valid_from, issue in issues if valid_from <= day]
    return (in_force[-1], False) if in_force else (issues[0][1], True)


def project_path(stock: float, outflow: Sequence[float], inflow: Sequence[float]) -> np.ndarray:
    """Nivel tras cada paso: stock − Σ salidas + Σ entradas.

    Para bicis, salidas = retiros y entradas = llegadas; para anclajes, al revés.
    """
    return stock + np.cumsum(np.asarray(inflow, dtype=float) - np.asarray(outflow, dtype=float))


def horizon_minimums(path: Sequence[float], horizons: Iterable[int] = HORIZONS) -> list[float]:
    """El mínimo de los primeros 4·h pasos para cada horizonte h (en horas)."""
    p = np.asarray(path, dtype=float)
    return [float(p[: 4 * h].min()) for h in horizons]


def minutes_below(path: Sequence[float], threshold: float | None) -> int | None:
    """Minutos hasta el primer paso con nivel menor que `threshold`; None si no llega."""
    if threshold is None:
        return None
    below = np.flatnonzero(np.asarray(path, dtype=float) < threshold)
    return int((below[0] + 1) * STEP_MIN) if len(below) else None


# --- etiquetas observadas -----------------------------------------------------------------

def observed_labels(values: Sequence[float | None],
                    horizons: Iterable[int] = HORIZONS) -> list[bool | None]:
    """¿Alguna foto vale 0 dentro de cada horizonte?

    `values` son las fotos de las marcas siguientes al origen, una por paso; None si falta la
    marca o la estación no rentaba. Con un None dentro del horizonte la etiqueta es None.
    """
    out = []
    for h in horizons:
        window = list(values[: 4 * h])
        if len(window) < 4 * h or any(v is None for v in window):
            out.append(None)
        else:
            out.append(any(v == 0 for v in window))
    return out


def longest_zero_run(values: Sequence[float | None]) -> int:
    """La racha más larga de fotos seguidas en 0 (un None la corta)."""
    best = run = 0
    for v in values:
        run = run + 1 if v == 0 else 0
        best = max(best, run)
    return best


# --- umbral y métricas desde histogramas ----------------------------------------------------

def bucket_of(score: float) -> float:
    """Borde inferior de la cubeta de BUCKET que contiene al puntaje (recortado)."""
    s = min(max(score, SCORE_CLIP[0]), SCORE_CLIP[1])
    return math.floor(s / BUCKET) * BUCKET


@dataclass(frozen=True)
class Metrics:
    threshold: float | None
    tp: int
    fp: int
    fn: int
    tn: int
    precision: float | None
    recall: float | None
    f1: float | None


def _metrics(threshold, tp, fp, fn, tn) -> Metrics:
    precision = tp / (tp + fp) if tp + fp else None
    recall = tp / (tp + fn) if tp + fn else None
    if precision is None or recall is None:
        f1 = None
    elif precision + recall == 0:
        f1 = 0.0
    else:
        f1 = 2 * precision * recall / (precision + recall)
    return Metrics(threshold, tp, fp, fn, tn, precision, recall, f1)


Histogram = Mapping[float, tuple[int, int]]  # cubeta -> (positivos, negativos)


def threshold_curve(hist: Histogram) -> list[Metrics]:
    """Métricas para cada θ en el borde superior de cada cubeta (se predice puntaje < θ)."""
    pos = sum(p for p, _ in hist.values())
    neg = sum(n for _, n in hist.values())
    tp = fp = 0
    out = []
    for lower in sorted(hist):
        p, n = hist[lower]
        tp, fp = tp + p, fp + n
        out.append(_metrics(lower + BUCKET, tp, fp, pos - tp, neg - fp))
    return out


def best_threshold(hist: Histogram) -> float | None:
    """La θ de mayor F1; si empatan, la menor (menos alarmas). None sin positivos."""
    curve = [m for m in threshold_curve(hist) if m.f1]
    if not curve:
        return None
    return max(curve, key=lambda m: (m.f1, -m.threshold)).threshold


def choose_threshold(hist: Histogram,
                     min_precision: float | None = MIN_PRECISION) -> tuple[float | None, str]:
    """La θ que avisa más (mayor exhaustividad) con precisión ≥ `min_precision`.

    Si ninguna la alcanza, o sin `min_precision`, la de mayor F1. Devuelve la regla usada:
    `min_precision` o `max_f1`.
    """
    if min_precision is not None:
        ok = [m for m in threshold_curve(hist)
              if m.precision is not None and m.precision >= min_precision and m.tp]
        if ok:
            return max(ok, key=lambda m: (m.recall, -m.threshold)).threshold, "min_precision"
    return best_threshold(hist), "max_f1"


def metrics_at(hist: Histogram, threshold: float | None) -> Metrics:
    """Conteos y métricas al predecir el evento cuando el puntaje es menor que `threshold`."""
    tp = fp = fn = tn = 0
    for lower, (p, n) in hist.items():
        alarm = threshold is not None and lower + BUCKET <= threshold + 1e-9
        if alarm:
            tp, fp = tp + p, fp + n
        else:
            fn, tn = fn + p, tn + n
    return _metrics(threshold, tp, fp, fn, tn)


def average_precision(hist: Histogram) -> float | None:
    """Precisión promedio sin umbral: de la cubeta más riesgosa a la menos. Los empates de una
    cubeta cuentan como un solo bloque."""
    pos = sum(p for p, _ in hist.values())
    if not pos:
        return None
    ap = recall_before = 0.0
    tp = fp = 0
    for lower in sorted(hist):
        p, n = hist[lower]
        tp, fp = tp + p, fp + n
        if p:
            recall = tp / pos
            ap += (recall - recall_before) * (tp / (tp + fp))
            recall_before = recall
    return ap


# --- rebalanceo -----------------------------------------------------------------------------

def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_KM * math.asin(math.sqrt(a))


@dataclass(frozen=True)
class StationRisk:
    station: str
    name: str
    lat: float
    lon: float
    bikes: int
    docks: int
    min_bikes: float          # a 3 h
    min_docks: float
    minutes_to_empty: int | None
    risk_empty: bool
    risk_full: bool


@dataclass(frozen=True)
class Move:
    rank: int
    from_station: str | None
    to_station: str | None
    bikes: int
    km: float | None
    to_minutes_to_empty: int | None
    reason: str | None        # full_risk o surplus (de la donadora)
    status: str               # paired, unmet_need o unplaced_surplus


def plan_rebalancing(stations: Iterable[StationRisk], theta_empty: float | None,
                     theta_full: float | None, max_km: float = MAX_KM) -> list[Move]:
    """Parejas voraces por cercanía (docs/riesgo.md, "Rebalanceo").

    - Receptoras: las que se vacían; piden lo justo para salir de la alarma, hasta sus
      anclajes libres. Van por urgencia (minutos al vaciado, luego lo que piden).
    - Donadoras: las que se llenan dan lo justo para salir de la alarma; las demás, lo que
      pueden dar sin caer en alarma de vaciado.
    - Cada receptora toma de donadoras a ≤ max_km, de la más cercana a la más lejana; a igual
      distancia, primero la que se llena (decisión 2026-11-02: antes iban primero las que se
      llenan, y la lista salía partida en movimientos chicos y más lejanos).
    """
    stations = list(stations)
    if theta_empty is None:
        return []
    receivers, donors = [], {}
    for s in stations:
        if s.risk_empty:
            need = min(s.docks, max(1, math.ceil(theta_empty - s.min_bikes)))
            if need > 0:
                receivers.append([s, need])
        elif s.risk_full and theta_full is not None:
            donors[s.station] = [s, min(s.bikes, max(1, math.ceil(theta_full - s.min_docks))),
                                 "full_risk"]
        else:
            give = min(s.bikes, math.floor(s.min_bikes - theta_empty))
            if give > 0:
                donors[s.station] = [s, give, "surplus"]
    receivers.sort(key=lambda r: (r[0].minutes_to_empty is None, r[0].minutes_to_empty or 0,
                                  -r[1], r[0].station))
    moves: list[Move] = []

    def add(**kw):
        moves.append(Move(rank=len(moves) + 1, **kw))

    for s, need in receivers:
        nearby = []
        for d, left, reason in donors.values():
            if left > 0:
                km = haversine_km(s.lat, s.lon, d.lat, d.lon)
                if km <= max_km:
                    nearby.append((km, reason != "full_risk", d.station))
        for km, _, station in sorted(nearby):
            if need == 0:
                break
            entry = donors[station]
            bikes = min(need, entry[1])
            entry[1] -= bikes
            need -= bikes
            add(from_station=station, to_station=s.station, bikes=bikes, km=round(km, 3),
                to_minutes_to_empty=s.minutes_to_empty, reason=entry[2], status="paired")
        if need:
            add(from_station=None, to_station=s.station, bikes=need, km=None,
                to_minutes_to_empty=s.minutes_to_empty, reason=None, status="unmet_need")
    for station, (_, left, reason) in sorted(donors.items()):
        if reason == "full_risk" and left > 0:
            add(from_station=station, to_station=None, bikes=left, km=None,
                to_minutes_to_empty=None, reason=reason, status="unplaced_surplus")
    return moves
