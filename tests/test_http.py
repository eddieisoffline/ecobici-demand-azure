import io
import urllib.error
import urllib.request

import pytest
from gbfs_fakes import FakeSleep

from ecobici.http_client import (
    USER_AGENT,
    DownloadError,
    HttpResponse,
    UrllibClient,
    download,
    fetch_response,
    with_retries,
)


def sequence(*answers):
    """Acción que devuelve (o lanza) cada respuesta en orden."""
    queue = list(answers)

    def action():
        answer = queue.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    return action


def test_retries_network_errors_then_succeeds():
    sleep = FakeSleep()
    ok = HttpResponse(200, b"{}")
    action = sequence(TimeoutError("timed out"), urllib.error.URLError("dns"), ok)
    assert with_retries(action, "feed", sleep) is ok
    assert sleep.waits == [2.0, 4.0]


@pytest.mark.parametrize("status", [500, 503, 429])
def test_retries_5xx_and_429_then_gives_up(status):
    sleep = FakeSleep()
    action = sequence(*[HttpResponse(status)] * 3)
    with pytest.raises(DownloadError, match=f"feed: HTTP {status} tras 3 intentos"):
        with_retries(action, "feed", sleep)
    assert sleep.waits == [2.0, 4.0]


def test_4xx_is_not_retried_and_download_rejects_it():
    sleep = FakeSleep()

    class Client:
        calls = 0

        def get(self, url, headers):
            Client.calls += 1
            return HttpResponse(404)

    with pytest.raises(DownloadError, match="feed: HTTP 404"):
        download(Client(), "https://example.invalid/x.json", "feed", sleep)
    assert Client.calls == 1 and sleep.waits == []


class FakeResponse(io.BytesIO):
    status = 200
    headers = {"Content-Type": "application/json"}


def test_urllib_client_sends_user_agent_and_reads_body(monkeypatch):
    seen = {}

    def fake_urlopen(request, timeout):
        seen["ua"] = request.get_header("User-agent")
        seen["timeout"] = timeout
        return FakeResponse(b'{"ok": true}')

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    response = UrllibClient().get("https://example.invalid/gbfs.json", {})
    assert response == HttpResponse(200, b'{"ok": true}', {"content-type": "application/json"})
    assert seen == {"ua": USER_AGENT, "timeout": 10.0}
    assert USER_AGENT.startswith("ecobici-demand-azure/")


def test_urllib_client_returns_http_errors_as_responses(monkeypatch):
    def fake_urlopen(request, timeout):
        raise urllib.error.HTTPError(request.full_url, 503, "busy", {"Retry-After": "5"}, None)

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    response = UrllibClient().get("https://example.invalid/gbfs.json", {})
    assert response == HttpResponse(503, b"", {"retry-after": "5"})


def test_urllib_client_head_uses_the_head_method(monkeypatch):
    seen = {}

    def fake_urlopen(request, timeout):
        seen["method"] = request.get_method()
        response = FakeResponse(b"")
        response.headers = {"ETag": '"v1"', "Content-Length": "96389507"}
        return response

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    response = UrllibClient().head("https://example.invalid/2026-09.csv", {})
    assert seen["method"] == "HEAD"
    assert response.headers == {"etag": '"v1"', "content-length": "96389507"}


def test_fetch_response_keeps_headers_and_rejects_non_200():
    class Client:
        def __init__(self, response):
            self.response = response

        def get(self, url, headers):
            return self.response

    ok = HttpResponse(200, b"a,b\n", {"etag": '"v1"'})
    assert fetch_response(Client(ok), "https://example.invalid/x.csv", "x") is ok
    with pytest.raises(DownloadError, match="x: HTTP 410"):
        fetch_response(Client(HttpResponse(410)), "https://example.invalid/x.csv", "x")
