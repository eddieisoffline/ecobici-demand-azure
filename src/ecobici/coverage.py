"""Cobertura de cada día en gold: qué tan completos están sus retiros y sus llegadas.

silver.trips guarda cada viaje en el archivo del mes en que LLEGÓ. Por eso:
- las llegadas del día D están completas si el archivo de su mes trae llegadas ese día;
- los retiros del día D necesitan además las llegadas de D + 1, porque un viaje retirado
  en D puede llegar al día siguiente, en el archivo del mes siguiente.
Un día sin dato no es un día de demanda cero (docs/errores_conocidos.md, EC-01 y EC-03).
Detalle: docs/gold.md.
"""
from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, timedelta

COMPLETE = "complete"
PARTIAL = "partial"
MISSING = "missing"


@dataclass(frozen=True)
class DayCoverage:
    day: date
    pickups_day: str      # retiros por día (cuentan también los viajes sin hora)
    pickups_hour: str     # retiros por hora: parcial si ese día hay viajes sin hora
    arrivals_day: str
    arrivals_hour: str


def day_coverage(arrival_days: Iterable[date], untimed_pickup_days: Iterable[date],
                 untimed_arrival_days: Iterable[date], first: date, last: date,
                 ) -> list[DayCoverage]:
    """Estado de cada día de `first` a `last`, los dos incluidos.

    `arrival_days`: días con llegadas en el archivo de su propio mes.
    `untimed_*_days`: días con viajes que traen la fecha pero no la hora (2022-09, EC-02).
    """
    arrivals = set(arrival_days)
    untimed_pickups, untimed_arrivals = set(untimed_pickup_days), set(untimed_arrival_days)
    out = []
    day = first
    while day <= last:
        here, after = day in arrivals, day + timedelta(days=1) in arrivals
        pickups = COMPLETE if here and after else PARTIAL if here or after else MISSING
        arrived = COMPLETE if here else MISSING
        out.append(DayCoverage(
            day=day,
            pickups_day=pickups,
            pickups_hour=PARTIAL if pickups == COMPLETE and day in untimed_pickups else pickups,
            arrivals_day=arrived,
            arrivals_hour=PARTIAL if arrived == COMPLETE and day in untimed_arrivals
            else arrived,
        ))
        day += timedelta(days=1)
    return out
