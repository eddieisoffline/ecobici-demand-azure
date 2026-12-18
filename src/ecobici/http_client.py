"""Cliente HTTP inyectable para las fuentes (feed GBFS y página de datos abiertos de viajes).

Las pruebas lo sustituyen por un doble y nunca usan la red. `with_retries` repite ante
fallas transitorias con espera creciente.
"""
from __future__ import annotations

import logging
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Protocol

from . import __version__

log = logging.getLogger(__name__)

USER_AGENT = (
    f"ecobici-demand-azure/{__version__} (+https://github.com/eddieisoffline/ecobici-demand-azure)"
)
TIMEOUT_SECONDS = 10.0
RETRIES = 3
BACKOFF_SECONDS = 2.0


@dataclass(frozen=True)
class HttpResponse:
    status: int
    body: bytes = b""
    headers: dict[str, str] = field(default_factory=dict)  # nombres en minúsculas


class HttpClient(Protocol):
    def get(self, url: str, headers: dict[str, str]) -> HttpResponse: ...
    def head(self, url: str, headers: dict[str, str]) -> HttpResponse: ...


def _lower(headers) -> dict[str, str]:
    return {k.lower(): v for k, v in (headers or {}).items()}


class UrllibClient:
    """Cliente real con la biblioteca estándar.

    Una respuesta 4xx o 5xx se devuelve como `HttpResponse`; los errores de red
    (DNS, conexión, timeout) se lanzan como `OSError`.
    """

    def __init__(self, user_agent: str = USER_AGENT, timeout: float = TIMEOUT_SECONDS):
        self.user_agent = user_agent
        self.timeout = timeout

    def get(self, url: str, headers: dict[str, str]) -> HttpResponse:
        return self._request("GET", url, headers)

    def head(self, url: str, headers: dict[str, str]) -> HttpResponse:
        return self._request("HEAD", url, headers)

    def _request(self, method: str, url: str, headers: dict[str, str]) -> HttpResponse:
        request = urllib.request.Request(
            url, method=method, headers={"User-Agent": self.user_agent, **headers}
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                return HttpResponse(response.status, response.read(), _lower(response.headers))
        except urllib.error.HTTPError as exc:
            exc.close()
            return HttpResponse(exc.code, b"", _lower(exc.headers))


class DownloadError(Exception):
    """No se pudo descargar tras los reintentos (o el servidor respondió 4xx)."""


def default_sleep(seconds: float) -> None:
    time.sleep(seconds)  # se resuelve al llamar, así las pruebas pueden sustituirlo


def with_retries(
    action: Callable[[], HttpResponse], what: str, sleep: Callable[[float], None]
) -> HttpResponse:
    """Repite ante error de red, HTTP 5xx o 429, con espera 2 s, 4 s, ...

    Un 4xx se devuelve sin reintentar: un 404 no se arregla insistiendo.
    """
    for attempt in range(1, RETRIES + 1):
        try:
            response = action()
        except OSError as exc:  # incluye TimeoutError y URLError
            problem = f"error de red ({exc})"
        else:
            if response.status < 500 and response.status != 429:
                return response
            problem = f"HTTP {response.status}"
        if attempt < RETRIES:
            wait = BACKOFF_SECONDS * 2 ** (attempt - 1)
            log.warning("%s: %s; reintento %d de %d en %.0f s", what, problem, attempt,
                        RETRIES - 1, wait)
            sleep(wait)
    raise DownloadError(f"{what}: {problem} tras {RETRIES} intentos")


def fetch_response(
    http: HttpClient, url: str, what: str, sleep: Callable[[float], None] = default_sleep
) -> HttpResponse:
    """Respuesta 200 completa (cuerpo y encabezados); otro estado final es `DownloadError`."""
    response = with_retries(lambda: http.get(url, {}), what, sleep)
    if response.status != 200:
        raise DownloadError(f"{what}: HTTP {response.status}")
    return response


def download(
    http: HttpClient, url: str, what: str, sleep: Callable[[float], None] = default_sleep
) -> bytes:
    """Cuerpo de una respuesta 200; cualquier otro estado final es `DownloadError`."""
    return fetch_response(http, url, what, sleep).body
