"""Azure Function con tres temporizadores: el recolector GBFS, la descarga de viajes y la lista
de rebalanceo en vivo.

- `gbfs_collector`: una corrida del recolector GBFS (`ecobici.gbfs`). La frecuencia sale de la
  app setting ECOBICI_GBFS_SCHEDULE (NCRONTAB, en UTC): "0 */5 * * * *" durante el primer
  mes (arranque) y "0 */15 * * * *" después.
- `trips_fetcher`: baja los meses nuevos o reemplazados de la página de datos abiertos, como
  `ecobici fetch-trips --new` (`ecobici.trips_ingest.fetch`). Su horario es
  ECOBICI_TRIPS_SCHEDULE: una vez por semana, antes del job de Databricks (docs/infra.md).
- `risk_live`: la lista de rebalanceo con la última foto y las tasas que dejó el job de Risk
  (`ecobici.live_risk`, docs/riesgo.md). Horario ECOBICI_RISK_SCHEDULE: 45 s después de
  cada cuarto de hora, para que ya esté la foto de esa marca.

El almacenamiento y el feed se configuran con las demás variables ECOBICI_* (ver
ecobici.config). Toda la lógica vive en el paquete `ecobici`; aquí solo se arma y se llama,
así se prueba sin Azure (tests/test_function_app.py).
"""
from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import UTC, datetime

import azure.functions as func

from ecobici.config import Settings
from ecobici.gbfs import FeedResult, collect, raise_on_failures
from ecobici.http_client import HttpClient, UrllibClient
from ecobici.live_risk import run_live
from ecobici.storage import get_storage
from ecobici.trips_ingest import TripsResult, fetch

app = func.FunctionApp()

# Las bibliotecas azure-* registran cada petición HTTP (URL y encabezados) en INFO, y todo
# llega a Application Insights (tope de 0.1 GB al día). "Set the logging level for all
# azure-* libraries" con el logger `azure` (learn.microsoft.com, Azure SDK for Python
# logging). Los mensajes propios (`gbfs_collector`, `risk_live`, ...) no pasan por él.
logging.getLogger("azure").setLevel(logging.WARNING)


class TripsFetchError(RuntimeError):
    """Algún mes no se pudo bajar o no pasó la validación: la corrida queda fallida."""


def run_once(http: HttpClient | None = None, now: datetime | None = None) -> list[FeedResult]:
    """Una corrida. Lanza CollectorError si algún feed no se pudo descargar, para que la
    ejecución quede marcada como fallida (el temporizador no reintenta: espera la siguiente)."""
    settings = Settings.from_env()
    results = collect(
        get_storage(settings),
        http or UrllibClient(),
        now or datetime.now(UTC),
        settings.gbfs_discovery_url,
        settings.gbfs_language,
    )
    raise_on_failures(results)
    return results


def fetch_trips(http: HttpClient | None = None, now: datetime | None = None,
                sleep: Callable[[float], None] | None = None) -> list[TripsResult]:
    """Los meses nuevos o reemplazados desde ECOBICI_TRIPS_FROM, como `fetch-trips --new`.

    Lanza TripsFetchError si alguno quedó `failed` o `rejected`; lo demás ya quedó en bronze.
    """
    settings = Settings.from_env()
    extra = {"sleep": sleep} if sleep else {}
    results = fetch(get_storage(settings), http or UrllibClient(), now or datetime.now(UTC),
                    settings.trips_catalog_url, start=settings.trips_from, **extra)
    for r in results:
        logging.info("trips_fetcher: %s %s %s %s", r.month, r.outcome, r.path, r.detail)
    bad = [f"{r.month} ({r.outcome}: {r.detail})" for r in results
           if r.outcome in ("failed", "rejected")]
    if bad:
        raise TripsFetchError("; ".join(bad))
    return results


def live_plan(now: datetime | None = None) -> dict:
    """La lista en vivo con el lake configurado. No falla por falta de foto o de entradas:
    lo deja en el log, y la lista anterior se queda."""
    result = run_live(get_storage(Settings.from_env()), now or datetime.now(UTC))
    summary = result.get("summary", {})
    logging.info("risk_live: %s as_of=%s %s", result["status"], result.get("as_of"),
                 summary.get("moves_and_bikes", result.get("detail", "")))
    return result


@app.timer_trigger(schedule="%ECOBICI_GBFS_SCHEDULE%", arg_name="timer", run_on_startup=False)
def gbfs_collector(timer: func.TimerRequest) -> None:
    if timer.past_due:
        logging.warning("gbfs_collector: esta corrida llega tarde (past_due)")
    run_once()


@app.timer_trigger(schedule="%ECOBICI_TRIPS_SCHEDULE%", arg_name="timer", run_on_startup=False)
def trips_fetcher(timer: func.TimerRequest) -> None:
    if timer.past_due:
        logging.warning("trips_fetcher: esta corrida llega tarde (past_due)")
    fetch_trips()


@app.timer_trigger(schedule="%ECOBICI_RISK_SCHEDULE%", arg_name="timer", run_on_startup=False)
def risk_live(timer: func.TimerRequest) -> None:
    if timer.past_due:
        logging.warning("risk_live: esta corrida llega tarde (past_due)")
    live_plan()
