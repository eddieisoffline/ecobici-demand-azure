"""Lista de rebalanceo en vivo con la última foto del feed (docs/riesgo.md, "Lista en vivo").

El job de Risk deja en el lake las entradas (`gold/live_inputs/`, JSON Lines): por estación,
sus coordenadas y las tasas por hora del modelo elegido, más los umbrales de la alarma a 3 h.
La Function proyecta 3 h desde la foto más reciente con las mismas funciones que el job
(`ecobici.risk`) y arma la lista. Aquí no hay Spark ni red: se prueba con documentos armados.
"""
from __future__ import annotations

import gzip
import json
import logging
import math
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from .contracts import STALE_AFTER_S
from .gbfs import STATUS, day_prefix
from .risk import (
    STEP_MIN,
    StationRisk,
    horizon_minimums,
    is_origin_time,
    minutes_below,
    plan_rebalancing,
    project_path,
    slot_rates,
)
from .storage import Storage

log = logging.getLogger(__name__)

SCHEMA = 1
TZ = ZoneInfo("America/Mexico_City")
INPUTS_PREFIX = "gold/live_inputs/"
PLAN_LATEST = "gold/live/rebalance_plan_latest.json"
FRESH_SNAPSHOT_S = 600  # una foto de más de 10 min no se usa (el recolector va cada 5 o 15)


@dataclass(frozen=True)
class StationInputs:
    station: str
    station_id: str
    name: str
    lat: float
    lon: float
    pickups: dict[tuple[date, int], float]
    arrivals: dict[tuple[date, int], float]


@dataclass(frozen=True)
class Inputs:
    generated_at: str
    as_of: str
    horizon_end: date
    theta_empty: float
    theta_full: float | None
    max_km: float
    package: str
    stations: dict[str, StationInputs]   # por station_id, como llega en el feed


def parse_inputs(lines: Iterable[str]) -> Inputs:
    """Las filas de `gold/live_inputs/`. Todas deben venir de la misma corrida del job."""
    rows = [json.loads(line) for line in lines if line.strip()]
    if not rows:
        raise ValueError("live_inputs vacío")
    meta_keys = ("schema", "generated_at", "as_of", "horizon_end", "theta_empty", "theta_full",
                 "max_km", "package")
    meta = {k: rows[0].get(k) for k in meta_keys}
    if meta["schema"] != SCHEMA:
        raise ValueError(f"live_inputs con esquema {meta['schema']}, se esperaba {SCHEMA}")
    if any({k: r.get(k) for k in meta_keys} != meta for r in rows):
        raise ValueError("live_inputs mezcla filas de corridas distintas")
    if meta["theta_empty"] is None:
        raise ValueError("live_inputs sin umbral de vaciado")
    stations = {}
    for r in rows:
        pick, arrive = {}, {}
        for e in r["rates"]:
            key = (date.fromisoformat(e["date"]), int(e["hour"]))
            if e.get("pickups") is not None:
                pick[key] = float(e["pickups"])
            if e.get("arrivals") is not None:
                arrive[key] = float(e["arrivals"])
        stations[str(r["station_id"])] = StationInputs(
            r["station"], str(r["station_id"]), r.get("name") or r["station"], float(r["lat"]),
            float(r["lon"]), pick, arrive)
    return Inputs(meta["generated_at"], meta["as_of"], date.fromisoformat(meta["horizon_end"]),
                  float(meta["theta_empty"]),
                  None if meta["theta_full"] is None else float(meta["theta_full"]),
                  float(meta["max_km"]), meta["package"], stations)


def mark_of(last_updated: int) -> datetime:
    """La marca local de 15 min más cercana a la foto, sin zona (como `mark_local` del job).

    Medios hacia arriba, como `F.round` de Spark en `spark_jobs.risk.read_status`.
    """
    step = STEP_MIN * 60
    mark = math.floor(last_updated / step + 0.5) * step
    return datetime.fromtimestamp(mark, UTC).astimezone(TZ).replace(tzinfo=None)


def plan_path(mark: datetime) -> str:
    return f"gold/live/plans/date={mark:%Y-%m-%d}/{mark:%H%M}.json.gz"


def _flag(value) -> bool:
    """Como silver (`== 1`): el feed trae 0/1, y un nulo no cuenta como verdadero."""
    return value == 1


def station_risks(status: dict, inputs: Inputs, origin: datetime) -> list[StationRisk]:
    """La proyección de 3 h de cada estación con tasas, como el método `forecast` del job."""
    snapshot = int(status["last_updated"])
    out = []
    for s in status["data"]["stations"]:
        si = inputs.stations.get(str(s.get("station_id")))
        if si is None or not _flag(s.get("is_renting")) or not _flag(s.get("is_installed")):
            continue
        reported = s.get("last_reported")
        if reported is not None and snapshot - int(reported) > STALE_AFTER_S:
            continue
        p, a = slot_rates(si.pickups, origin), slot_rates(si.arrivals, origin)
        if any(math.isnan(x) for x in (*p, *a)):
            continue
        bikes, docks = int(s["num_bikes_available"]), int(s["num_docks_available"])
        bp, dp = project_path(bikes, p, a), project_path(docks, a, p)
        min_bikes, min_docks = horizon_minimums(bp)[-1], horizon_minimums(dp)[-1]
        risk_full = inputs.theta_full is not None and min_docks < inputs.theta_full
        out.append(StationRisk(si.station, si.name, si.lat, si.lon, bikes, docks, min_bikes,
                               min_docks, minutes_below(bp, inputs.theta_empty),
                               min_bikes < inputs.theta_empty, risk_full))
    return out


def live_plan(status: dict, inputs: Inputs) -> dict:
    """La lista para la marca de la foto: `ok`, `out_of_hours` o `expired`."""
    origin = mark_of(int(status["last_updated"]))
    base = {"as_of": origin.isoformat(), "inputs_generated_at": inputs.generated_at,
            "inputs_as_of": inputs.as_of, "package": inputs.package}
    if not is_origin_time(origin):
        return {**base, "status": "out_of_hours"}
    if (origin + timedelta(hours=3)).date() > inputs.horizon_end:
        return {**base, "status": "expired", "horizon_end": inputs.horizon_end.isoformat()}
    risks = station_risks(status, inputs, origin)
    moves = plan_rebalancing(risks, inputs.theta_empty, inputs.theta_full, inputs.max_km)
    names = {r.station: r.name for r in risks}
    by_status: dict[str, list[int]] = {}
    for m in moves:
        by_status.setdefault(m.status, [0, 0])
        by_status[m.status][0] += 1
        by_status[m.status][1] += m.bikes
    return {
        **base, "status": "ok",
        "summary": {"stations": len(risks),
                    "risk_empty": sum(r.risk_empty for r in risks),
                    "risk_full": sum(r.risk_full for r in risks),
                    "moves_and_bikes": dict(sorted(by_status.items()))},
        "moves": [{"rank": m.rank, "from_station": m.from_station,
                   "from_name": names.get(m.from_station), "to_station": m.to_station,
                   "to_name": names.get(m.to_station), "bikes": m.bikes, "km": m.km,
                   "to_minutes_to_empty": m.to_minutes_to_empty, "reason": m.reason,
                   "status": m.status} for m in moves],
    }


def read_inputs(storage: Storage) -> Inputs | None:
    """Las entradas que dejó el job (los `part-*.json` de Spark), o None si no hay."""
    parts = [p for p in storage.list(INPUTS_PREFIX)
             if p.rsplit("/", 1)[-1].startswith("part-") and p.endswith(".json")]
    if not parts:
        return None
    lines = []
    for path in parts:
        lines.extend(storage.read_bytes(path).decode("utf-8").splitlines())
    return parse_inputs(lines)


def latest_status(storage: Storage, now: datetime) -> dict | None:
    """La foto más reciente de station_status, buscando solo en el día UTC en curso y, si
    está vacío (recién pasada la medianoche), en el anterior.

    `gbfs.latest_doc` lista todo el histórico del feed; con fotos cada 5 o 15 min eso crece
    sin fin (el 2026-11-19 ya eran 3 de los 4.6 s de `risk_live`). Una foto de más de
    FRESH_SNAPSHOT_S no se usa de todos modos.
    """
    today = now.astimezone(UTC)
    for day in (today, today - timedelta(days=1)):
        paths = [p for p in storage.list(day_prefix(STATUS, day)) if p.endswith(".json.gz")]
        if paths:
            newest = max(paths, key=lambda p: int(p.rsplit("/", 1)[1].split(".")[0]))
            return json.loads(gzip.decompress(storage.read_bytes(newest)))
    return None


def run_live(storage: Storage, now: datetime) -> dict:
    """Una corrida de la lista en vivo: lee la última foto y las entradas y escribe la lista.

    Escribe `PLAN_LATEST` con `ok` o `expired` y el histórico solo con `ok`. Con la foto
    vieja, sin entradas o con entradas que no se leen (p. ej. el job las está reescribiendo),
    no escribe nada y la lista anterior se queda.
    """
    status = latest_status(storage, now)
    if status is None:
        return {"status": "no_snapshot"}
    age = int(now.timestamp()) - int(status["last_updated"])
    if age > FRESH_SNAPSHOT_S:
        return {"status": "stale_snapshot", "snapshot_age_s": age}
    try:
        inputs = read_inputs(storage)
    except (ValueError, KeyError, TypeError) as exc:
        log.warning("risk_live: no se pudieron leer las entradas (%s); queda la lista anterior",
                    exc)
        return {"status": "invalid_inputs", "detail": str(exc)}
    if inputs is None:
        return {"status": "no_inputs"}
    plan = live_plan(status, inputs)
    plan.update(snapshot_last_updated=int(status["last_updated"]),
                computed_at=now.isoformat(), schema=SCHEMA)
    if plan["status"] == "out_of_hours":
        return plan
    body = json.dumps(plan, ensure_ascii=False, indent=1).encode("utf-8")
    if plan["status"] == "ok":
        storage.write_bytes(plan_path(datetime.fromisoformat(plan["as_of"])),
                            gzip.compress(body, mtime=0))
    storage.write_bytes(PLAN_LATEST, body)
    return plan
