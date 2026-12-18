"""HTTP falso para el catálogo y los CSV de viajes, servido con tests/fixtures/."""
from fixture_files import catalog_html, trip_bytes

from ecobici.catalog import parse_catalog
from ecobici.config import TRIPS_CATALOG_URL
from ecobici.http_client import HttpResponse

LAST_MODIFIED = "Thu, 01 Oct 2026 22:46:21 GMT"


def link_url(month: str) -> str:
    """URL del enlace del catálogo de fixture cuyo texto es `month`."""
    links = parse_catalog(catalog_html(), TRIPS_CATALOG_URL)
    return next(link.url for link in links if link.label == month)


def csv_headers(body: bytes, etag: str = '"v1"') -> dict[str, str]:
    return {"etag": etag, "last-modified": LAST_MODIFIED, "content-length": str(len(body))}


def csv_response(name: str, etag: str = '"v1"') -> HttpResponse:
    body = trip_bytes(name)
    return HttpResponse(200, body, csv_headers(body, etag))


def head_response(name: str, etag: str = '"v1"') -> HttpResponse:
    return HttpResponse(200, b"", csv_headers(trip_bytes(name), etag))


class FakeWeb:
    """URL → lista de respuestas para GET y para HEAD (bytes = 200, HttpResponse o excepción).

    Cada llamada consume la primera; la última se repite. Una URL sin respuestas da 404.
    El catálogo de fixture ya está servido. Registra (método, URL).
    """

    def __init__(self, get: dict | None = None, head: dict | None = None):
        self.answers = {"GET": {TRIPS_CATALOG_URL: [catalog_html().encode("utf-8")]},
                        "HEAD": {}}
        for method, mapping in (("GET", get or {}), ("HEAD", head or {})):
            for url, answers in mapping.items():
                self.answers[method][url] = answers if isinstance(answers, list) else [answers]
        self.calls: list[tuple[str, str]] = []

    def get(self, url: str, headers: dict[str, str]) -> HttpResponse:
        return self._answer("GET", url)

    def head(self, url: str, headers: dict[str, str]) -> HttpResponse:
        return self._answer("HEAD", url)

    def _answer(self, method: str, url: str) -> HttpResponse:
        self.calls.append((method, url))
        queue = self.answers[method].get(url)
        if not queue:
            return HttpResponse(404)
        answer = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, HttpResponse):
            return answer
        return HttpResponse(200, answer)

    def count(self, method: str, url: str) -> int:
        return self.calls.count((method, url))
