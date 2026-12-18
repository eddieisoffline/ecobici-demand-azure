"""HTTP falso para el recolector GBFS, servido con los fixtures de tests/fixtures/gbfs/."""
import json
from datetime import UTC, datetime

from fixture_files import FIXTURES

from ecobici.config import GBFS_DISCOVERY_URL
from ecobici.http_client import HttpResponse

GBFS = FIXTURES / "gbfs"
FEED_FILES = {
    "system_information": "system_information.json",
    "station_information": "station_information.json",
    "station_status": "station_status_1.json",
}
# Un minuto después de la foto station_status_1 (last_updated 1792109560 = 00:12:40 UTC).
NOW = datetime(2026, 10, 16, 0, 13, 40, tzinfo=UTC)
LAST_UPDATED = 1792109560


def raw(name: str) -> bytes:
    return (GBFS / name).read_bytes()


def feed_url(feed: str, language: str = "es") -> str:
    discovery = json.loads(raw("gbfs.json"))
    return next(f["url"] for f in discovery["data"][language]["feeds"] if f["name"] == feed)


def edited(name: str, change) -> bytes:
    """El fixture con un cambio aplicado al documento ya parseado."""
    doc = json.loads(raw(name))
    change(doc)
    return json.dumps(doc).encode("utf-8")


class FakeHttp:
    """URL → lista de respuestas (bytes = 200, HttpResponse o excepción).

    Cada llamada consume la primera; la última se repite. Registra las URL pedidas.
    """

    def __init__(self, **feeds):
        self.responses = {GBFS_DISCOVERY_URL: [raw("gbfs.json")]}
        for feed, name in FEED_FILES.items():
            self.responses[feed_url(feed)] = [raw(name)]
        for feed, answers in feeds.items():
            url = GBFS_DISCOVERY_URL if feed == "gbfs" else feed_url(feed)
            self.responses[url] = answers if isinstance(answers, list) else [answers]
        self.calls: list[str] = []

    def get(self, url: str, headers: dict[str, str]) -> HttpResponse:
        self.calls.append(url)
        queue = self.responses[url]
        answer = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, HttpResponse):
            return answer
        return HttpResponse(200, answer)

    def count(self, feed: str) -> int:
        url = GBFS_DISCOVERY_URL if feed == "gbfs" else feed_url(feed)
        return self.calls.count(url)


class FakeSleep:
    def __init__(self):
        self.waits: list[float] = []

    def __call__(self, seconds: float) -> None:
        self.waits.append(seconds)
