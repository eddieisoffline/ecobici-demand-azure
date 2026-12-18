"""Viajes a bronze: descarga desde el catálogo, validación por contenido y manifiesto.

    bronze/trips/month=AAAA-MM/sha256=<16 hex>/<nombre original>
    bronze/trips/month=AAAA-MM/sha256=<16 hex>/manifest.json
    bronze/trips/_rechazados/month=AAAA-MM/<AAAAMMDDTHHMMSSZ>.motivo.json
    bronze/trips/_catalogo/date=AAAA-MM-DD/source=<16 hex>/open-data.html.gz

Cada versión de un mes va en su carpeta (por sha256): un archivo reemplazado queda junto
al anterior y nada se sobrescribe. El manifiesto se escribe al final; si existe, la
versión está completa. Solo biblioteca estándar. Detalle: docs/ingesta_viajes.md.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import logging
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from . import __version__
from .catalog import CatalogLink, Inventory, build_inventory, is_month, parse_catalog
from .config import TRIPS_CATALOG_ALTERNATE_URL, TRIPS_CATALOG_URL
from .http_client import (
    DownloadError,
    HttpClient,
    default_sleep,
    download,
    fetch_response,
    with_retries,
)
from .storage import Storage
from .trips import CsvProfile, TripsFileError, profile_csv

log = logging.getLogger(__name__)

BRONZE = "bronze/trips"
REJECTED = f"{BRONZE}/_rechazados"
CATALOG = f"{BRONZE}/_catalogo"
MANIFEST = "manifest.json"
# En las muestras el 100 % de las llegadas son del mes del archivo; un enlace al archivo
# de otro mes (2025-02 → 2025-01.csv) da ~0 %. El 1 % deja pasar filas raras sueltas.
MIN_MONTH_SHARE = 0.99


@dataclass(frozen=True)
class TripsResult:
    month: str
    outcome: str  # written | duplicate | rejected | skipped | failed
    path: str = ""
    detail: str = ""


@dataclass(frozen=True)
class MonthState:
    month: str
    status: str  # nuevo | reemplazado | al_dia | rechazado_antes | marcado
    link: CatalogLink | None
    detail: str = ""


def version_dir(month: str, sha256: str) -> str:
    return f"{BRONZE}/month={month}/sha256={sha256[:16]}"


def _utc(now: datetime) -> str:
    if now.tzinfo is None:
        raise ValueError("now debe traer zona horaria (UTC)")
    return now.strftime("%Y-%m-%dT%H:%M:%SZ")


def _json(obj: dict) -> bytes:
    return json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8")


def _safe_name(file_name: str) -> str:
    if file_name in ("", ".", "..") or "/" in file_name or "\\" in file_name:
        raise ValueError(f"nombre de archivo no válido: {file_name!r}")
    return file_name


def check_month(profile: CsvProfile, month: str) -> None:
    """El mes de llegada predominante debe ser el declarado (≥ MIN_MONTH_SHARE)."""
    if profile.rows == 0:
        raise TripsFileError("sin filas de datos")
    top, n = Counter(profile.arrival_months).most_common(1)[0]
    share = n / profile.rows
    if top != month or share < MIN_MONTH_SHARE:
        raise TripsFileError(
            f"el mes de llegada predominante es {top} ({share:.1%} de las filas); "
            f"se esperaba {month}"
        )


def manifests(storage: Storage, month: str) -> list[dict]:
    """Los manifiestos de un mes, del más viejo al más nuevo."""
    paths = [p for p in storage.list(f"{BRONZE}/month={month}/") if p.endswith(f"/{MANIFEST}")]
    found = [json.loads(storage.read_bytes(p)) for p in paths]
    return sorted(found, key=lambda m: m["ingested_at"])


def latest_manifest(storage: Storage, month: str) -> dict | None:
    found = manifests(storage, month)
    return found[-1] if found else None


def rejected_sources(storage: Storage, month: str) -> set[str]:
    paths = [p for p in storage.list(f"{REJECTED}/month={month}/") if p.endswith(".motivo.json")]
    return {json.loads(storage.read_bytes(p)).get("source", "") for p in paths}


def reject(
    storage: Storage, month: str, file_name: str, source: str, now: datetime,
    sha256: str, size: int, reason: str, profile: CsvProfile | None,
) -> TripsResult:
    """Deja el motivo (sin copiar el CSV: sigue en la fuente) y devuelve `rejected`."""
    path = f"{REJECTED}/month={month}/{now:%Y%m%dT%H%M%SZ}.motivo.json"
    motive = {
        "month": month,
        "file_name": file_name,
        "source": source,
        "sha256": sha256,
        "size_bytes": size,
        "reason": reason,
        "rejected_at": _utc(now),
    }
    if profile is not None:
        motive |= {"columns": profile.columns, "rows": profile.rows,
                   "arrival_months": profile.arrival_months}
    storage.write_bytes(path, _json(motive))
    log.warning("%s rechazado (%s): %s", month, file_name, reason)
    return TripsResult(month, "rejected", path, reason)


def ingest(
    storage: Storage, data: bytes, file_name: str, month: str, source: str, now: datetime,
    http_meta: dict | None = None, uploaded: str | None = None,
) -> TripsResult:
    """Valida un CSV de viajes y lo guarda tal cual con su manifiesto. Idempotente por sha256."""
    if not is_month(month):
        raise ValueError(f"mes no válido: {month!r} (se espera AAAA-MM)")
    file_name = _safe_name(file_name)
    sha256 = hashlib.sha256(data).hexdigest()
    base = version_dir(month, sha256)
    manifest_path = f"{base}/{MANIFEST}"
    if storage.exists(manifest_path):
        _add_source(storage, manifest_path, source, http_meta)
        return TripsResult(month, "duplicate", base, "mismo sha256 ya en bronze")
    profile = None
    try:
        profile = profile_csv(data)
        check_month(profile, month)
    except TripsFileError as exc:
        return reject(storage, month, file_name, source, now, sha256, len(data), str(exc),
                      profile)
    storage.write_bytes(f"{base}/{file_name}", data)
    manifest = {
        "month": month,
        "file_name": file_name,
        "sources": [source],
        "uploaded": uploaded,
        "http": http_meta,
        "sha256": sha256,
        "size_bytes": len(data),
        "rows": profile.rows,
        "malformed_rows": profile.malformed_rows,
        "columns": profile.columns,
        "encoding": "utf-8",
        "bom": profile.bom,
        "line_ending": profile.line_ending,
        "arrival_months": profile.arrival_months,
        "pickup_months": profile.pickup_months,
        "ingested_at": _utc(now),
        "ecobici_version": __version__,
    }
    storage.write_bytes(manifest_path, _json(manifest))  # al final: marca la versión completa
    return TripsResult(month, "written", base, f"{profile.rows:,} filas")


def _add_source(storage: Storage, path: str, source: str, http_meta: dict | None) -> None:
    """Mismo archivo desde otro origen: se anota, para no volver a bajarlo cada día."""
    manifest = json.loads(storage.read_bytes(path))
    changed = False
    if source not in manifest["sources"]:
        manifest["sources"].append(source)
        changed = True
    if manifest.get("http") is None and http_meta is not None:
        manifest["http"] = http_meta
        changed = True
    if changed:
        storage.write_bytes(path, _json(manifest))


def month_states(storage: Storage, inventory: Inventory, start: str) -> list[MonthState]:
    """Estado de cada mes del catálogo desde `start` contra lo que ya hay en bronze."""
    if not is_month(start):
        raise ValueError(f"mes inicial no válido: {start!r} (ECOBICI_TRIPS_FROM, AAAA-MM)")
    states = []
    for month in sorted(set(inventory.months) | set(inventory.flagged)):
        if month < start:
            continue
        if month in inventory.flagged:
            states.append(MonthState(month, "marcado", None, inventory.flagged[month].reason))
            continue
        link = inventory.months[month]
        latest = latest_manifest(storage, month)
        if latest and link.url in latest["sources"]:
            states.append(MonthState(month, "al_dia", link, latest["file_name"]))
        elif link.url in rejected_sources(storage, month):
            states.append(MonthState(month, "rechazado_antes", link, link.file_name))
        elif latest:
            states.append(MonthState(month, "reemplazado", link,
                                     f"{latest['file_name']} → {link.file_name}"))
        else:
            states.append(MonthState(month, "nuevo", link, link.file_name))
    return states


def load_catalog(
    http: HttpClient, catalog_url: str, sleep: Callable[[float], None] = default_sleep
) -> tuple[dict[str, bytes], Inventory]:
    """Combina los catálogos oficiales; el principal gana entre enlaces válidos.

    Siempre consulta el alternativo: HTTP 200 no significa que un catálogo esté al día.
    Un URL personalizado se usa solo, sin añadir fuentes oficiales implícitamente.
    """
    official = (TRIPS_CATALOG_URL, TRIPS_CATALOG_ALTERNATE_URL)
    urls = [catalog_url]
    if catalog_url.rstrip("/") in {url.rstrip("/") for url in official}:
        urls.extend(url for url in official if url.rstrip("/") != catalog_url.rstrip("/"))
    snapshots: dict[str, bytes] = {}
    inventory = Inventory()
    failures = []
    for url in urls:
        try:
            raw = download(http, url, f"catálogo {url}", sleep)
            links = parse_catalog(raw.decode("utf-8", "replace"), url)
            if not links:
                raise DownloadError(f"catálogo {url}: sin enlaces .csv")
        except DownloadError as exc:
            failures.append(str(exc))
            log.warning("%s", exc)
            continue
        snapshots[url] = raw
        candidate = build_inventory(links)
        for month, link in candidate.months.items():
            chosen = inventory.months.get(month)
            if chosen is None:
                inventory.months[month] = link
                if url != catalog_url:
                    log.info("catálogo alternativo %s: mes %s, %s", url, month, link.url)
            elif chosen.url != link.url:
                log.warning("catálogos difieren para %s: se conserva %s; alternativo %s",
                            month, chosen.url, link.url)
        for month, issue in candidate.flagged.items():
            inventory.flagged.setdefault(month, issue)
        for issue in candidate.issues:
            if issue not in inventory.issues:
                inventory.issues.append(issue)
    if not snapshots:
        raise DownloadError("; ".join(failures))
    # Un enlace válido de cualquiera de las páginas resuelve el marcado de la otra.
    inventory.flagged = {m: issue for m, issue in inventory.flagged.items()
                         if m not in inventory.months}
    return snapshots, inventory


def save_catalog(storage: Storage, snapshots: dict[str, bytes], now: datetime) -> None:
    for url, raw in snapshots.items():
        source_id = hashlib.sha256(url.encode("utf-8")).hexdigest()[:16]
        base = f"{CATALOG}/date={now:%Y-%m-%d}/source={source_id}"
        path = f"{base}/open-data.html.gz"
        if not storage.exists(path):  # una copia por fuente y día; no pisa las anteriores
            storage.write_bytes(path, gzip.compress(raw, mtime=0))
        meta = f"{base}/source.json"
        if not storage.exists(meta):
            storage.write_bytes(meta, _json({"url": url}))


def http_meta(headers: dict[str, str]) -> dict:
    length = headers.get("content-length")
    return {
        "etag": headers.get("etag"),
        "last_modified": headers.get("last-modified"),
        "content_length": int(length) if length and length.isdigit() else None,
    }


def fetch_link(
    storage: Storage, http: HttpClient, link: CatalogLink, now: datetime,
    sleep: Callable[[float], None] = default_sleep, check_head: bool = True,
) -> TripsResult:
    """Baja el CSV de un enlace y lo ingiere.

    Con `check_head`, si bronze ya tiene ese URL, primero un HEAD: si ETag, Last-Modified
    y Content-Length no cambiaron, no se descarga.
    """
    month = link.month
    latest = latest_manifest(storage, month)
    if check_head and latest and link.url in latest["sources"] and latest.get("http"):
        try:
            head = with_retries(lambda: http.head(link.url, {}), f"{month} (HEAD)", sleep)
        except DownloadError as exc:
            return TripsResult(month, "failed", "", str(exc))
        if head.status == 200 and http_meta(head.headers) == latest["http"]:
            return TripsResult(month, "duplicate", version_dir(month, latest["sha256"]),
                               "sin cambios según HEAD")
    try:
        response = fetch_response(http, link.url, month, sleep)
    except DownloadError as exc:
        return TripsResult(month, "failed", "", str(exc))
    meta = http_meta(response.headers)
    if meta["content_length"] is not None and meta["content_length"] != len(response.body):
        return TripsResult(month, "failed", "", f"descarga incompleta: {len(response.body)} "
                           f"de {meta['content_length']} bytes")
    return ingest(storage, response.body, link.file_name, month, link.url, now, meta,
                  link.uploaded)


def fetch(
    storage: Storage, http: HttpClient, now: datetime, catalog_url: str, *,
    months: list[str] | None = None, start: str, sleep: Callable[[float], None] = default_sleep,
) -> list[TripsResult]:
    """Con `months`, esos meses (de cualquier fecha).

    Sin `months`, los meses nuevos o reemplazados desde `start`.
    """
    try:
        snapshots, inventory = load_catalog(http, catalog_url, sleep)
    except DownloadError as exc:
        return [TripsResult("catálogo", "failed", "", str(exc))]
    save_catalog(storage, snapshots, now)
    results = []
    if months is None:
        for state in month_states(storage, inventory, start):
            if state.status in ("nuevo", "reemplazado"):
                results.append(fetch_link(storage, http, state.link, now, sleep, False))
            elif state.status in ("rechazado_antes", "marcado"):
                results.append(TripsResult(state.month, "skipped", "",
                                           f"{state.status}: {state.detail}"))
        return results
    for month in months:
        if month in inventory.months:
            results.append(fetch_link(storage, http, inventory.months[month], now, sleep))
        elif month in inventory.flagged:
            results.append(TripsResult(month, "rejected", "", inventory.flagged[month].reason))
        else:
            results.append(TripsResult(month, "failed", "", "no está en el catálogo"))
    return results
