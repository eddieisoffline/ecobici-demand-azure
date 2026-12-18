"""Contratos de datos: reglas puras que convierten métricas en incidencias.

Spark calcula las métricas (spark_jobs/contracts.py) y aquí solo se decide, así que todo
se prueba sin Spark. Un error detiene su lote: un mes de viajes no se carga a silver y
una foto de GBFS no entra a station_status. Un aviso no detiene nada. Los errores
conocidos de docs/errores_conocidos.md bajan a aviso solo en su alcance.
Reglas, umbrales y razones: docs/contratos.md.
"""
from __future__ import annotations

import calendar
import statistics
from collections import defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, time, timedelta

from ecobici.trips import NEW_SYSTEM_FROM, SchemaError, canonical_header
from ecobici.trips_ingest import MIN_MONTH_SHARE

ERROR = "error"
WARNING = "warning"
# El servicio cierra de 00:30 a 05:00: no hay retiros (docs/reglas_viajes.md).
SERVICE_CLOSES = time(0, 30)
SERVICE_OPENS = time(5, 0)
GBFS_INTERVAL_S = 15 * 60  # cadencia del recolector, en local y en la Function
STALE_AFTER_S = 3600       # last_reported más viejo que esto: la estación no está reportando
CONTRACT_IDS = (
    "trips.columns", "trips.rows_match_manifest", "trips.empty", "trips.dates_parse",
    "trips.missing_time", "trips.arrivals_in_month", "trips.missing_days",
    "trips.unknown_stations", "trips.over_24h", "trips.under_1min", "trips.missing_months",
    "gbfs.capacity_identity", "gbfs.unknown_station", "gbfs.station_count",
    "gbfs.stale_reports", "gbfs.not_renting", "gbfs.missing_snapshots",
    "join.station_key", "gold.reconciliation",
)


@dataclass(frozen=True)
class Incident:
    contract: str
    level: str                # error o warning
    scope: str                # mes AAAA-MM, día AAAA-MM-DD o foto AAAA-MM-DDTHH:MM:SSZ
    value: float
    threshold: float | None
    message: str
    known_issue: str | None = None
    original_level: str | None = None  # el nivel antes de aplicar un error conocido


@dataclass(frozen=True)
class Thresholds:
    """Umbrales medidos con los 50 meses de 2022-07 a 2026-09 (docs/contratos.md)."""

    dates_missing_error: float = 0.001      # sin fecha de retiro o de llegada
    missing_time_error: float = 0.01        # has_time = false
    arrivals_in_month_min: float = MIN_MONTH_SHARE
    missing_days_max: int = 0               # días del mes sin llegadas
    unknown_stations_warning: float = 0.001
    unknown_stations_error: float = 0.02
    over_24h_warning: float = 0.001
    under_1min_warning: float = 0.001
    station_count_tolerance: float = 0.02   # contra la mediana del día anterior
    stale_share_warning: float = 0.10       # solo dentro de stale_hours
    # Las estaciones reportan cuando hay actividad: al acercarse el cierre y al abrir pasan
    # más de 1 h sin reportar sin estar fallando (hasta 33 % a las 00 h y 41 % a las 05 h;
    # de 07 a 20 h, 4 a 8 %). Medido con las 161 fotos del 2026-10-15 al 2026-10-20.
    stale_hours: tuple[time, time] = (time(7, 0), time(21, 0))  # [desde, hasta)
    not_renting_share_warning: float = 0.10
    gap_intervals: int = 2                  # hueco = más de 2 intervalos sin foto


DEFAULT = Thresholds()


@dataclass(frozen=True)
class KnownIssue:
    """Una entrada de docs/errores_conocidos.md que toca contratos.

    `downgrade`: un error de esos contratos baja a aviso en el alcance.
    `expected`: solo etiqueta los avisos; un error sigue siendo error.
    `excluded`: la regla ya deja fuera ese alcance (aquí solo para trazabilidad).
    """

    id: str
    contracts: tuple[str, ...]
    action: str
    months: frozenset[str] = frozenset()
    dates: tuple[date, date] | None = None  # días locales, los dos incluidos

    def applies(self, incident: Incident) -> bool:
        if incident.contract not in self.contracts:
            return False
        if self.months:
            return incident.scope[:7] in self.months
        if self.dates:
            day = date.fromisoformat(incident.scope[:10])
            return self.dates[0] <= day <= self.dates[1]
        return False


KNOWN_ISSUES = (
    KnownIssue("EC-01", ("trips.missing_days",), "downgrade", months=frozenset({"2024-05"})),
    KnownIssue("EC-02", ("trips.missing_time",), "downgrade", months=frozenset({"2022-09"})),
    KnownIssue("EC-03", ("trips.missing_months",), "downgrade", months=frozenset({"2025-02"})),
    KnownIssue("EC-04", ("trips.unknown_stations",), "expected",
               months=frozenset({"2022-07", "2022-08", "2022-09"})),
    KnownIssue("EC-05", ("trips.over_24h",), "expected", months=frozenset({"2022-08"})),
    KnownIssue("EC-06", ("gbfs.missing_snapshots",), "expected",
               dates=(date(2026, 10, 15), date(2026, 11, 1))),
    KnownIssue("EC-07", ("gbfs.stale_reports", "gbfs.not_renting"), "excluded"),
)


def apply_known_issues(incidents: Iterable[Incident],
                       known: Iterable[KnownIssue] = KNOWN_ISSUES) -> list[Incident]:
    known = [k for k in known if k.action != "excluded"]
    out = []
    for incident in incidents:
        issue = next((k for k in known if k.applies(incident)), None)
        if issue is None:
            out.append(incident)
        elif incident.level == ERROR and issue.action == "downgrade":
            out.append(replace(incident, level=WARNING, original_level=ERROR,
                               known_issue=issue.id))
        elif incident.level == WARNING:
            out.append(replace(incident, known_issue=issue.id))
        else:
            out.append(incident)  # `expected` no baja errores
    return out


def has_errors(incidents: Iterable[Incident]) -> bool:
    return any(i.level == ERROR for i in incidents)


# --- viajes ------------------------------------------------------------------------------

@dataclass(frozen=True)
class TripsMonthMetrics:
    month: str
    rows: int                  # filas en silver (ya sin duplicados)
    rows_read: int             # filas del CSV
    manifest_rows: int         # filas según el manifiesto de bronze
    missing_dates: int         # sin fecha de retiro o de llegada
    missing_time: int          # has_time = false
    arrivals_in_month: int     # fecha de llegada dentro del mes del archivo
    days_with_arrivals: int    # días del mes con al menos una llegada
    endpoints: int             # estaciones de retiro y de llegada no nulas
    unknown_endpoints: int | None  # de esas, fuera de dim_station; None si no hay dim_station
    over_24h: int
    under_1min: int


def check_trips_columns(month: str, columns: list[str]) -> list[Incident]:
    try:
        canonical_header(columns)
    except SchemaError as exc:
        return [Incident("trips.columns", ERROR, month, 0, None, str(exc))]
    return []


def _pct(value: float) -> str:
    return f"{value:.2%}"


def check_trips_month(m: TripsMonthMetrics, t: Thresholds = DEFAULT) -> list[Incident]:
    out: list[Incident] = []

    def add(contract: str, level: str, value: float, threshold: float | None, msg: str) -> None:
        out.append(Incident(contract, level, m.month, value, threshold, msg))

    if m.rows_read != m.manifest_rows:
        add("trips.rows_match_manifest", ERROR, m.rows_read, m.manifest_rows,
            f"se leyeron {m.rows_read:,} filas y el manifiesto dice {m.manifest_rows:,}")
    if m.rows == 0:
        add("trips.empty", ERROR, 0, None, "el mes no tiene viajes")
        return out

    share = m.missing_dates / m.rows
    if share > t.dates_missing_error:
        add("trips.dates_parse", ERROR, share, t.dates_missing_error,
            f"{m.missing_dates:,} viajes ({_pct(share)}) sin fecha de retiro o de llegada")
    share = m.missing_time / m.rows
    if share > t.missing_time_error:
        add("trips.missing_time", ERROR, share, t.missing_time_error,
            f"{m.missing_time:,} viajes ({_pct(share)}) sin hora de retiro o de llegada")
    share = m.arrivals_in_month / m.rows
    if share < t.arrivals_in_month_min:
        add("trips.arrivals_in_month", ERROR, share, t.arrivals_in_month_min,
            f"solo {_pct(share)} de las llegadas son de {m.month}")
    year, month = map(int, m.month.split("-"))
    missing = calendar.monthrange(year, month)[1] - m.days_with_arrivals
    if missing > t.missing_days_max:
        add("trips.missing_days", ERROR, missing, t.missing_days_max,
            f"{missing} días de {m.month} sin llegadas")
    if m.unknown_endpoints is not None and m.endpoints:
        share = m.unknown_endpoints / m.endpoints
        msg = f"{m.unknown_endpoints:,} estaciones ({_pct(share)}) fuera de dim_station"
        if share > t.unknown_stations_error:
            add("trips.unknown_stations", ERROR, share, t.unknown_stations_error, msg)
        elif share > t.unknown_stations_warning:
            add("trips.unknown_stations", WARNING, share, t.unknown_stations_warning, msg)
    share = m.over_24h / m.rows
    if share > t.over_24h_warning:
        add("trips.over_24h", WARNING, share, t.over_24h_warning,
            f"{m.over_24h:,} viajes ({_pct(share)}) de más de 24 h")
    share = m.under_1min / m.rows
    if share > t.under_1min_warning:
        add("trips.under_1min", WARNING, share, t.under_1min_warning,
            f"{m.under_1min:,} viajes ({_pct(share)}) de menos de 1 min")
    return out


def month_range(first: str, last: str) -> list[str]:
    year, month = map(int, first.split("-"))
    out = []
    while f"{year:04d}-{month:02d}" <= last:
        out.append(f"{year:04d}-{month:02d}")
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return out


def check_month_series(months: Iterable[str], start: str = NEW_SYSTEM_FROM) -> list[Incident]:
    """Meses que faltan en bronze entre el primero (desde `start`) y el último."""
    present = sorted({m for m in months if m >= start})
    if not present:
        return []
    return [Incident("trips.missing_months", ERROR, m, 1, 0, f"no hay archivo de {m} en bronze")
            for m in month_range(present[0], present[-1]) if m not in present]


# --- GBFS --------------------------------------------------------------------------------

@dataclass(frozen=True)
class SnapshotMetrics:
    epoch: int                 # last_updated de la foto (UTC)
    local: datetime            # la misma hora en CDMX, sin zona
    stations: int
    installed: int
    identity_violations: int   # bicis + anclajes != capacidad, con capacidad conocida
    unknown_stations: int      # sin versión en dim_station
    stale: int                 # instaladas con last_reported de más de 1 h
    not_renting: int           # instaladas con is_renting = 0
    # Con el registro vacío del feed (EC-15): no cuentan en las demás métricas y silver no
    # las guarda.
    placeholders: int = 0


SNAPSHOT_SCOPE = "%Y-%m-%dT%H:%M:%SZ"


def snapshot_scope(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, UTC).strftime(SNAPSHOT_SCOPE)


def scope_epoch(scope: str) -> int:
    return int(datetime.strptime(scope, SNAPSHOT_SCOPE).replace(tzinfo=UTC).timestamp())


def in_service(local: datetime) -> bool:
    return not (SERVICE_CLOSES <= local.time() < SERVICE_OPENS)


def service_seconds(start: datetime, end: datetime) -> float:
    """Segundos de [start, end) en horario de servicio (horas locales de CDMX)."""
    total = (end - start).total_seconds()
    day = start.date() - timedelta(days=1)
    while day <= end.date():
        closed_from = datetime.combine(day, SERVICE_CLOSES)
        closed_to = datetime.combine(day, SERVICE_OPENS)
        overlap = (min(end, closed_to) - max(start, closed_from)).total_seconds()
        total -= max(overlap, 0)
        day += timedelta(days=1)
    return total


def _per_day(contract: str, threshold: float, hits: dict[date, list[tuple[float, str]]],
             describe: str, fmt: Callable[[float], str] = _pct) -> list[Incident]:
    """Un aviso por día local con el peor valor, para no tener uno por foto."""
    out = []
    for day, values in sorted(hits.items()):
        worst, scope = max(values)
        out.append(Incident(contract, WARNING, day.isoformat(), worst, threshold,
                            f"{len(values)} fotos con {describe}; la peor, {scope} con "
                            f"{fmt(worst)}"))
    return out


def check_gbfs(snapshots: Iterable[SnapshotMetrics], interval_s: int = GBFS_INTERVAL_S,
               t: Thresholds = DEFAULT) -> list[Incident]:
    snaps = sorted(snapshots, key=lambda s: s.epoch)
    out: list[Incident] = []
    for s in snaps:
        if s.identity_violations:
            out.append(Incident(
                "gbfs.capacity_identity", ERROR, snapshot_scope(s.epoch),
                s.identity_violations, 0,
                f"{s.identity_violations} estaciones con bicis + anclajes != capacidad"))

    by_day: dict[date, list[SnapshotMetrics]] = defaultdict(list)
    for s in snaps:
        by_day[s.local.date()].append(s)
    unknown, count, stale, not_renting = (defaultdict(list) for _ in range(4))
    for day, day_snaps in by_day.items():
        previous = by_day.get(day - timedelta(days=1))
        reference = statistics.median(p.stations for p in previous) if previous else None
        for s in day_snaps:
            scope = snapshot_scope(s.epoch)
            if s.unknown_stations:
                unknown[day].append((s.unknown_stations, scope))
            if reference and abs(s.stations - reference) / reference > t.station_count_tolerance:
                count[day].append((abs(s.stations - reference) / reference, scope))
            if in_service(s.local) and s.installed:  # el cierre nocturno no cuenta (EC-07)
                active = t.stale_hours[0] <= s.local.time() < t.stale_hours[1]
                if active and s.stale / s.installed > t.stale_share_warning:
                    stale[day].append((s.stale / s.installed, scope))
                if s.not_renting / s.installed > t.not_renting_share_warning:
                    not_renting[day].append((s.not_renting / s.installed, scope))
    out += _per_day("gbfs.unknown_station", 0, unknown, "estaciones sin versión en dim_station",
                    lambda v: f"{v:,.0f}")
    out += _per_day("gbfs.station_count", t.station_count_tolerance, count,
                    "un número de estaciones lejos de la mediana del día anterior")
    out += _per_day("gbfs.stale_reports", t.stale_share_warning, stale,
                    f"estaciones sin reportar en más de 1 h entre las "
                    f"{t.stale_hours[0]:%H:%M} y las {t.stale_hours[1]:%H:%M}")
    out += _per_day("gbfs.not_renting", t.not_renting_share_warning, not_renting,
                    "estaciones instaladas sin rentar")

    gaps: dict[date, list[tuple[float, str]]] = defaultdict(list)
    limit = t.gap_intervals * interval_s
    for a, b in zip(snaps, snaps[1:], strict=False):
        missing = service_seconds(a.local, b.local)
        if missing > limit:
            gaps[a.local.date()].append(
                (missing / 3600, f"{a.local:%H:%M} → {b.local:%Y-%m-%d %H:%M}"))
    for day, values in sorted(gaps.items()):
        worst, span = max(values)
        out.append(Incident(
            "gbfs.missing_snapshots", WARNING, day.isoformat(), worst, limit / 3600,
            f"{len(values)} huecos de más de {t.gap_intervals} intervalos en horario de "
            f"servicio; el mayor, {span} ({worst:.1f} h)"))
    return out


# --- unión entre fuentes -----------------------------------------------------------------

def station_key_matches(trip_ids: Iterable[str],
                        stations: Iterable[tuple[str, str]]) -> dict[str, int]:
    """Cuántos IDs de los viajes coinciden con cada llave del GBFS.

    `stations` son parejas (station_id, short_name). `station_id_wrong` cuenta los que
    coinciden con un station_id cuya estación tiene otro short_name: la unión falsa.
    """
    ids = {i for i in trip_ids if i}
    by_station_id = dict(stations)
    matched = ids & by_station_id.keys()
    return {
        "trip_ids": len(ids),
        "short_name": len(ids & set(by_station_id.values())),
        "station_id": len(matched),
        "station_id_wrong": sum(1 for i in matched if by_station_id[i] != i),
    }


def check_join_key(key: str, trip_ids: Iterable[str],
                   stations: Iterable[tuple[str, str]]) -> list[Incident]:
    """Los viajes se unen con el GBFS por short_name; por station_id es un error."""
    if key not in ("short_name", "station_id"):
        raise ValueError(f"llave desconocida: {key!r}")
    if key == "short_name":
        return []
    m = station_key_matches(trip_ids, stations)
    return [Incident(
        "join.station_key", ERROR, key, m["station_id_wrong"], 0,
        f"unir viajes por station_id: {m['station_id']} de {m['trip_ids']} IDs coinciden y "
        f"{m['station_id_wrong']} apuntan a otra estación; por short_name coinciden "
        f"{m['short_name']}. La llave correcta es short_name")]


# --- gold ----------------------------------------------------------------------------------

@dataclass(frozen=True)
class Reconciliation:
    check: str      # p. ej. hour_pickups: retiros por hora en gold contra viajes de silver
    month: str      # AAAA-MM del retiro o de la llegada
    gold: int
    silver: int


def check_reconciliation(rows: Iterable[Reconciliation]) -> list[Incident]:
    """Gold debe sumar exactamente lo mismo que silver, mes por mes (sin tolerancia)."""
    return [Incident(
        "gold.reconciliation", ERROR, f"{r.month}/{r.check}", r.gold - r.silver, 0,
        f"{r.check} de {r.month}: gold suma {r.gold:,} y silver {r.silver:,}")
        for r in rows if r.gold != r.silver]
