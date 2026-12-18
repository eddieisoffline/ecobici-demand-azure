"""Línea de comandos: ecobici <comando> ... (o python -m ecobici.cli)."""
from __future__ import annotations

import argparse
import logging
from collections import Counter
from datetime import UTC, date, datetime
from pathlib import Path

from . import __version__
from .catalog import is_month
from .config import Settings
from .gbfs import collect, recover_rejected
from .http_client import DownloadError, HttpClient, UrllibClient
from .storage import get_storage
from .trips_ingest import fetch, ingest, load_catalog, month_states


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ecobici",
        description="Demanda e inventario de bicicletas por estación en ECOBICI (CDMX).",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command", required=True, metavar="<comando>")
    sub.add_parser("config", help="muestra la configuración leída de ECOBICI_* (no hay secretos)")
    sub.add_parser(
        "gbfs",
        help="una corrida del recolector GBFS: guarda las fotos nuevas en bronze/gbfs/",
    )
    recover = sub.add_parser(
        "gbfs-recover",
        help="revalida las fotos de station_status rechazadas y guarda en bronze las que "
             "ahora pasan",
    )
    recover.add_argument("--since", type=date.fromisoformat, metavar="AAAA-MM-DD",
                         help="solo los rechazos descargados desde ese día UTC")
    recover.add_argument("--dry-run", action="store_true",
                         help="muestra qué se guardaría, sin escribir nada")
    sub.add_parser(
        "catalog",
        help="lee la página de datos abiertos y muestra el estado de cada mes contra bronze",
    )
    fetch_parser = sub.add_parser(
        "fetch-trips", help="baja CSV de viajes del catálogo y los ingiere en bronze/trips/"
    )
    which = fetch_parser.add_mutually_exclusive_group(required=True)
    which.add_argument("--month", action="append", type=month_arg, metavar="AAAA-MM",
                       help="un mes (se puede repetir); revisa con HEAD si ya está en bronze")
    which.add_argument("--new", action="store_true",
                       help="los meses nuevos o reemplazados desde ECOBICI_TRIPS_FROM")
    ingest_parser = sub.add_parser(
        "ingest-trips", help="ingiere un CSV local (carga manual, plan B)"
    )
    ingest_parser.add_argument("--file", required=True, type=Path, metavar="RUTA")
    ingest_parser.add_argument("--month", required=True, type=month_arg, metavar="AAAA-MM")
    return parser


def month_arg(value: str) -> str:
    if not is_month(value):
        raise argparse.ArgumentTypeError(f"mes no válido: {value!r} (se espera AAAA-MM)")
    return value


def describe(settings: Settings) -> str:
    if settings.backend == "adls":
        target = (
            f"https://{settings.adls_account or '<sin cuenta>'}.dfs.core.windows.net"
            f"/{settings.adls_filesystem}"
        )
    else:
        target = settings.data_dir
    return f"backend: {settings.backend}\nlake: {target}"


def main(argv: list[str] | None = None, http: HttpClient | None = None) -> None:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")
    settings = Settings.from_env()
    if args.command == "config":
        print(describe(settings))
        return

    if args.command == "gbfs":
        results = collect(
            get_storage(settings),
            http or UrllibClient(),
            datetime.now(UTC),
            settings.gbfs_discovery_url,
            settings.gbfs_language,
        )
        for r in results:
            print(" ".join(part for part in (f"{r.feed}:", r.outcome, r.path, r.detail) if part))
        if any(r.outcome == "failed" for r in results):
            raise SystemExit(1)
        return

    if args.command == "gbfs-recover":
        recovered = recover_rejected(get_storage(settings), args.since, args.dry_run)
        for r in recovered:
            print(" ".join(part for part in (f"{r.rejected}:", r.outcome, r.path, r.detail)
                           if part))
        counts = Counter(r.outcome for r in recovered)
        print(f"{len(recovered)} rechazadas: "
              + (", ".join(f"{n} {outcome}" for outcome, n in sorted(counts.items()))
                 or "ninguna"))
        return

    http = http or UrllibClient()
    storage = get_storage(settings)
    if args.command == "catalog":
        try:
            _, inventory = load_catalog(http, settings.trips_catalog_url)
        except DownloadError as exc:
            print(f"catálogo: failed {exc}")
            raise SystemExit(1) from None
        months = sorted(set(inventory.months) | set(inventory.flagged))
        print(f"catálogo: {len(months)} meses, de {months[0]} a {months[-1]}" if months
              else "catálogo: sin enlaces .csv")
        states = month_states(storage, inventory, settings.trips_from)
        for state in states:
            print(f"{state.month}: {state.status} {state.detail}")
        for issue in inventory.issues:
            print(f"problema: {issue.month or '?'}: {issue.reason}")
        counts = Counter(state.status for state in states)
        print(f"desde {settings.trips_from}: "
              + ", ".join(f"{n} {status}" for status, n in sorted(counts.items())))
        return

    now = datetime.now(UTC)
    if args.command == "fetch-trips":
        results = fetch(storage, http, now, settings.trips_catalog_url,
                        months=args.month, start=settings.trips_from)
        if not results:
            print(f"nada que bajar: los meses desde {settings.trips_from} están al día")
    else:  # ingest-trips
        source = f"file:{args.file.name}"
        results = [ingest(storage, args.file.read_bytes(), args.file.name, args.month,
                          source, now)]
    for r in results:
        print(" ".join(part for part in (f"{r.month}:", r.outcome, r.path, r.detail) if part))
    if any(r.outcome in ("failed", "rejected") for r in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
