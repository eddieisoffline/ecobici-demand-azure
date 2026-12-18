"""Recolector del feed GBFS de ECOBICI a bronze.

Cada corrida:
1. Una vez por día UTC: el descubrimiento (`gbfs.json`), `system_information` y
   `station_information`.
2. Siempre: `station_status`, validado contra la capacidad del último
   `station_information` guardado. Una estación con el registro vacío del feed (los
   cuatro conteos en 0 y `last_reported` anterior al arranque del sistema) no se valida:
   no dice nada de la estación, y antes tiraba la foto completa (`EC-15`).

Cada respuesta válida se guarda tal cual, comprimida con gzip, en
`bronze/gbfs/<feed>/date=YYYY-MM-DD/hour=HH/<last_updated>.json.gz` (UTC). Si esa ruta
ya existe no se escribe: correr dos veces sobre la misma foto no duplica nada. Lo que no
pasa la validación va a `bronze/gbfs/_rechazados/` con un archivo de motivo, así el dato
no se pierde.
"""
from __future__ import annotations

import gzip
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import NamedTuple

from .http_client import DownloadError, HttpClient, default_sleep, download
from .storage import Storage

log = logging.getLogger(__name__)

BRONZE = "bronze/gbfs"
REJECTED = f"{BRONZE}/_rechazados"
RECOVERIES = f"{BRONZE}/recoveries"  # una marca por recuperación, para que silver la lea
DISCOVERY = "gbfs"
INFORMATION = "station_information"
STATUS = "station_status"
DAILY_FEEDS = ("system_information", INFORMATION)
COUNT_FIELDS = (
    "num_bikes_available", "num_bikes_disabled", "num_docks_available", "num_docks_disabled",
)
MAX_VIOLATIONS_REPORTED = 10
# Arranque del sistema actual (start_date de system_information). Un `last_reported` anterior
# no es un reporte: el feed publica 86400 (1970-01-02) cuando no tiene datos de la estación.
PLACEHOLDER_BEFORE = int(datetime(2022, 6, 19, tzinfo=UTC).timestamp())
# Silver usa la capacidad publicada hasta 120 s después de la foto si solo con esa cuadra
# (spark_jobs/silver.py); la recuperación de rechazados hace lo mismo.
REFRESH_S = 120


class FeedRejected(Exception):
    """La respuesta llegó pero no pasa la validación mínima."""

    def __init__(self, reason: str, violations: list[dict] | None = None):
        super().__init__(reason)
        self.reason = reason
        self.violations = violations or []


class CollectorError(Exception):
    """Algún feed no se pudo descargar en esta corrida."""


@dataclass(frozen=True)
class FeedResult:
    feed: str
    outcome: str  # written | duplicate | skipped | rejected | failed
    path: str = ""
    detail: str = ""


def parse_feed(raw: bytes) -> dict:
    """JSON con `last_updated` entero y `data` objeto, como todo feed GBFS."""
    try:
        doc = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FeedRejected(f"JSON inválido: {exc}") from None
    last_updated = doc.get("last_updated") if isinstance(doc, dict) else None
    if type(last_updated) is not int or not isinstance(doc.get("data"), dict):
        raise FeedRejected("falta last_updated (entero) o data (objeto)")
    return doc


def stations(doc: dict) -> list[dict]:
    found = doc["data"].get("stations")
    if not isinstance(found, list) or not found:
        raise FeedRejected("data.stations vacío o ausente")
    return found


def feed_urls(discovery: dict, language: str) -> dict[str, str]:
    section = discovery["data"].get(language)
    feeds = section.get("feeds") if isinstance(section, dict) else None
    if not isinstance(feeds, list) or not feeds:
        raise FeedRejected(f"el descubrimiento no trae feeds en el idioma {language!r}")
    try:
        return {f["name"]: f["url"] for f in feeds}
    except (KeyError, TypeError):
        raise FeedRejected("feed sin name o url en el descubrimiento") from None


def is_placeholder(station: dict) -> bool:
    """El registro vacío del feed: los cuatro conteos en 0 y `last_reported` anterior al
    arranque del sistema (86400 en lo medido). Lo publica para una estación sin
    comunicación, aunque la marque instalada y rentando (`EC-15`)."""
    reported = station.get("last_reported")
    return (all(station.get(name) == 0 and type(station.get(name)) is int
                for name in COUNT_FIELDS)
            and type(reported) is int and reported < PLACEHOLDER_BEFORE)


class CapacityCheck(NamedTuple):
    violations: list[dict]
    unknown: int        # sin capacidad conocida: no se validan
    placeholders: int   # con el registro vacío: no se validan


def check_capacity(status: dict, capacities: dict[str, int]) -> CapacityCheck:
    """Estaciones donde bicis + anclajes (disponibles y deshabilitados) != capacidad.

    No se validan las estaciones sin capacidad conocida ni las del registro vacío; se
    cuentan aparte.
    """
    violations, unknown, placeholders = [], 0, 0
    for station in stations(status):
        if is_placeholder(station):
            placeholders += 1
            continue
        capacity = capacities.get(station.get("station_id"))
        if capacity is None:
            unknown += 1
            continue
        counts = [station.get(name) for name in COUNT_FIELDS]
        total = sum(counts) if all(type(c) is int for c in counts) else None
        if total != capacity:
            violations.append(
                {"station_id": station.get("station_id"), "total": total, "capacity": capacity}
            )
    return CapacityCheck(violations, unknown, placeholders)


def unvalidated_note(check: CapacityCheck) -> str:
    notes = []
    if check.unknown:
        notes.append(f"{check.unknown} estaciones sin capacidad conocida (no validadas)")
    if check.placeholders:
        notes.append(f"{check.placeholders} estaciones con el registro vacío (no validadas)")
    return "; ".join(notes)


def bronze_path(feed: str, last_updated: int) -> str:
    t = datetime.fromtimestamp(last_updated, UTC)
    return f"{BRONZE}/{feed}/date={t:%Y-%m-%d}/hour={t:%H}/{last_updated}.json.gz"


def day_prefix(feed: str, now: datetime) -> str:
    return f"{BRONZE}/{feed}/date={now:%Y-%m-%d}/"


def latest_doc(storage: Storage, feed: str) -> dict | None:
    """El último documento guardado de un feed (mayor `last_updated`), o None."""
    paths = [p for p in storage.list(f"{BRONZE}/{feed}/") if p.endswith(".json.gz")]
    if not paths:
        return None
    newest = max(paths, key=lambda p: int(p.rsplit("/", 1)[1].split(".")[0]))
    return json.loads(gzip.decompress(storage.read_bytes(newest)))


def capacities(info: dict) -> dict[str, int]:
    return {s["station_id"]: s["capacity"] for s in info["data"].get("stations", [])
            if "station_id" in s and type(s.get("capacity")) is int}


def latest_capacities(storage: Storage) -> dict[str, int]:
    info = latest_doc(storage, INFORMATION)
    return {} if info is None else capacities(info)


def store(storage: Storage, feed: str, raw: bytes, doc: dict) -> FeedResult:
    path = bronze_path(feed, doc["last_updated"])
    if storage.exists(path):
        return FeedResult(feed, "duplicate", path)
    storage.write_bytes(path, gzip.compress(raw, mtime=0))
    return FeedResult(feed, "written", path)


def reject(
    storage: Storage,
    feed: str,
    raw: bytes,
    url: str,
    fetched_at: datetime,
    error: FeedRejected,
    last_updated: int | None = None,
) -> FeedResult:
    base = f"{REJECTED}/{feed}/date={fetched_at:%Y-%m-%d}/{fetched_at:%Y%m%dT%H%M%SZ}"
    storage.write_bytes(f"{base}.json.gz", gzip.compress(raw, mtime=0))
    reason = {
        "feed": feed,
        "url": url,
        "fetched_at": fetched_at.isoformat(),
        "last_updated": last_updated,
        "reason": error.reason,
        "violations_total": len(error.violations),
        "violations": error.violations[:MAX_VIOLATIONS_REPORTED],
    }
    body = json.dumps(reason, ensure_ascii=False, indent=2) + "\n"
    storage.write_bytes(f"{base}.motivo.json", body.encode("utf-8"))
    return FeedResult(feed, "rejected", f"{base}.json.gz", error.reason)


@dataclass
class Collector:
    storage: Storage
    http: HttpClient
    now: datetime
    discovery_url: str
    language: str
    sleep: Callable[[float], None] = default_sleep
    fetched: set[str] = field(default_factory=set)  # feeds descargados en esta corrida

    def run(self) -> list[FeedResult]:
        if self.now.tzinfo is None:
            raise ValueError("now debe traer zona horaria (UTC)")
        results = [self._daily(DISCOVERY, self.discovery_url)]
        try:
            urls = self._urls()
        except FeedRejected as exc:
            pending = (*DAILY_FEEDS, STATUS)
            return results + [FeedResult(f, "failed", detail=exc.reason) for f in pending]
        for feed in DAILY_FEEDS:
            results.append(self._daily(feed, urls.get(feed)))
        results += self._status(urls.get(STATUS), urls.get(INFORMATION))
        return results

    def _urls(self) -> dict[str, str]:
        """URL de los feeds según el último descubrimiento guardado (de hoy o anterior)."""
        discovery = latest_doc(self.storage, DISCOVERY)
        if discovery is None:
            raise FeedRejected("no hay descubrimiento guardado")
        return feed_urls(discovery, self.language)

    def _daily(self, feed: str, url: str | None) -> FeedResult:
        if self.storage.list(day_prefix(feed, self.now)):
            return FeedResult(feed, "skipped", detail="ya se bajó hoy")
        return self._ingest(feed, url)

    def _download(self, feed: str, url: str | None) -> bytes:
        if not url:
            raise DownloadError(f"{feed}: no aparece en el descubrimiento")
        raw = download(self.http, url, feed, self.sleep)
        self.fetched.add(feed)
        return raw

    def _ingest(self, feed: str, url: str | None) -> FeedResult:
        try:
            raw = self._download(feed, url)
        except DownloadError as exc:
            return FeedResult(feed, "failed", detail=str(exc))
        try:
            doc = parse_feed(raw)
            if feed == DISCOVERY:
                feed_urls(doc, self.language)
            elif feed == INFORMATION:
                stations(doc)
        except FeedRejected as exc:
            return reject(self.storage, feed, raw, url, self.now, exc)
        return store(self.storage, feed, raw, doc)

    def _status(self, url: str | None, info_url: str | None) -> list[FeedResult]:
        try:
            raw = self._download(STATUS, url)
        except DownloadError as exc:
            return [FeedResult(STATUS, "failed", detail=str(exc))]
        try:
            doc = parse_feed(raw)
            stations(doc)
        except FeedRejected as exc:
            return [reject(self.storage, STATUS, raw, url, self.now, exc)]
        results = []
        check = check_capacity(doc, latest_capacities(self.storage))
        if check.violations and INFORMATION not in self.fetched:
            # La capacidad guardada puede ser vieja: se refresca una vez y se revalida.
            results.append(self._ingest(INFORMATION, info_url))
            check = check_capacity(doc, latest_capacities(self.storage))
        if check.violations:
            error = FeedRejected(
                f"bicis + anclajes != capacidad en {len(check.violations)} estaciones",
                check.violations,
            )
            return results + [
                reject(self.storage, STATUS, raw, url, self.now, error, doc["last_updated"])
            ]
        result = store(self.storage, STATUS, raw, doc)
        if note := unvalidated_note(check):
            result = FeedResult(result.feed, result.outcome, result.path, note)
        return results + [result]


def collect(
    storage: Storage,
    http: HttpClient,
    now: datetime,
    discovery_url: str,
    language: str = "es",
    sleep: Callable[[float], None] = default_sleep,
) -> list[FeedResult]:
    results = Collector(storage, http, now, discovery_url, language, sleep).run()
    for r in results:
        level = {"failed": logging.ERROR, "rejected": logging.WARNING}.get(r.outcome, logging.INFO)
        log.log(level, "gbfs %s: %s %s %s", r.feed, r.outcome, r.path, r.detail)
    return results


def raise_on_failures(results: list[FeedResult]) -> None:
    failed = [r for r in results if r.outcome == "failed"]
    if failed:
        raise CollectorError("; ".join(f"{r.feed}: {r.detail}" for r in failed))


# --- recuperación de fotos rechazadas ----------------------------------------------------

@dataclass(frozen=True)
class Recovery:
    rejected: str        # la foto en _rechazados/, que se queda donde está
    outcome: str         # written | duplicate | would_write | still_rejected
    path: str = ""       # su ruta en bronze, si pasa
    detail: str = ""


def _epoch(path: str) -> int:
    return int(path.rsplit("/", 1)[1].split(".")[0])


def _rejected_day(path: str) -> date:
    return date.fromisoformat(path.split("date=", 1)[1][:10])


def _information_near(storage: Storage, day: date) -> list[tuple[int, str]]:
    """Los station_information guardados del día UTC anterior al siguiente, por last_updated."""
    found = []
    for d in (day - timedelta(days=1), day, day + timedelta(days=1)):
        prefix = f"{BRONZE}/{INFORMATION}/date={d:%Y-%m-%d}/"
        found += [(_epoch(p), p) for p in storage.list(prefix) if p.endswith(".json.gz")]
    return sorted(found)


def _mark_recovery(storage: Storage, now: datetime, oldest: date) -> None:
    """Dice a silver desde qué día UTC hay fotos recuperadas: solo lee los días nuevos."""
    body = json.dumps({"recovered_at": now.isoformat(), "oldest_day": oldest.isoformat()}) + "\n"
    storage.write_bytes(f"{RECOVERIES}/{now:%Y%m%dT%H%M%SZ}.json", body.encode())


def recover_rejected(storage: Storage, since: date | None = None, dry_run: bool = False,
                     now: datetime | None = None) -> list[Recovery]:
    """Revalida las fotos de station_status rechazadas con la regla de hoy.

    Cada foto se valida contra el station_information vigente a su hora (el último con
    `last_updated` menor o igual) y, si con ese no cuadra, contra el primero publicado hasta
    REFRESH_S después, como silver. Las que pasan se guardan en bronze igual que el
    recolector (misma ruta por `last_updated`, así que correrlo dos veces no duplica) y
    silver las inserta en su siguiente corrida, por la marca que queda en `recoveries/` con
    el día más viejo recuperado. `since` filtra por el día de descarga.
    """
    now = (now or datetime.now(UTC)).astimezone(UTC)
    oldest: date | None = None
    rejected = sorted(p for p in storage.list(f"{REJECTED}/{STATUS}/")
                      if p.endswith(".json.gz") and (since is None or _rejected_day(p) >= since))
    loaded: dict[str, dict[str, int]] = {}
    out = []
    for path in rejected:
        raw = gzip.decompress(storage.read_bytes(path))
        try:
            doc = parse_feed(raw)
            stations(doc)
        except FeedRejected as exc:
            out.append(Recovery(path, "still_rejected", detail=exc.reason))
            continue
        snapshot = doc["last_updated"]
        infos = _information_near(storage, datetime.fromtimestamp(snapshot, UTC).date())
        in_force = [p for t, p in infos if t <= snapshot][-1:]
        refreshed = [p for t, p in infos if snapshot < t <= snapshot + REFRESH_S][:1]
        check = None
        for info_path in in_force + refreshed:
            if info_path not in loaded:
                info = json.loads(gzip.decompress(storage.read_bytes(info_path)))
                loaded[info_path] = capacities(info)
            check = check_capacity(doc, loaded[info_path])
            if not check.violations:
                break
        if check is None:
            out.append(Recovery(path, "still_rejected", detail="sin station_information vigente"))
            continue
        if check.violations:
            out.append(Recovery(
                path, "still_rejected",
                detail=f"bicis + anclajes != capacidad en {len(check.violations)} estaciones"))
            continue
        target = bronze_path(STATUS, snapshot)
        if dry_run:
            outcome = "duplicate" if storage.exists(target) else "would_write"
            out.append(Recovery(path, outcome, target, unvalidated_note(check)))
            continue
        day = datetime.fromtimestamp(snapshot, UTC).date()
        if not storage.exists(target) and (oldest is None or day < oldest):
            oldest = day  # la marca va antes que la foto: si se corta, silver igual la lee
            _mark_recovery(storage, now, oldest)
        result = store(storage, STATUS, raw, doc)
        out.append(Recovery(path, result.outcome, result.path, unvalidated_note(check)))
    return out
