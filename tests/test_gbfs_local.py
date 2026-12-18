"""tools/gbfs_local.py: la corrida del Programador de tareas deja todo en el log del mes."""
import socket

from gbfs_fakes import FakeHttp

from ecobici.http_client import HttpResponse
from tools.gbfs_local import can_connect, run, wait_for_network


def local_lake(monkeypatch, tmp_path):
    monkeypatch.setenv("ECOBICI_BACKEND", "local")
    monkeypatch.setenv("ECOBICI_DATA_DIR", str(tmp_path / "lake"))
    monkeypatch.delenv("ECOBICI_GBFS_URL", raising=False)
    monkeypatch.delenv("ECOBICI_GBFS_LANG", raising=False)


def log_text(log_dir):
    (log,) = log_dir.glob("gbfs_local_*.log")
    return log.read_text(encoding="utf-8")


def test_writes_results_to_log_not_console(monkeypatch, tmp_path, capsys):
    local_lake(monkeypatch, tmp_path)
    assert run(tmp_path / "logs", http=FakeHttp()) == 0
    text = log_text(tmp_path / "logs")
    assert text.startswith("--- ")
    assert "station_status: written" in text
    assert (tmp_path / "lake" / "bronze" / "gbfs" / "station_status").is_dir()
    # pythonw no tiene consola: nada debe salir por stdout ni stderr.
    assert capsys.readouterr() == ("", "")


def test_appends_and_returns_1_when_a_feed_fails(monkeypatch, tmp_path):
    local_lake(monkeypatch, tmp_path)
    run(tmp_path / "logs", http=FakeHttp())
    assert run(tmp_path / "logs", http=FakeHttp(station_status=HttpResponse(404))) == 1
    text = log_text(tmp_path / "logs")
    assert text.count("--- ") == 2
    assert "station_status: failed" in text


def test_unexpected_error_goes_to_log(monkeypatch, tmp_path):
    local_lake(monkeypatch, tmp_path)
    assert run(tmp_path / "logs", http=FakeHttp(gbfs=RuntimeError("boom"))) == 1
    assert "RuntimeError: boom" in log_text(tmp_path / "logs")


class FakeClock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


def test_wait_for_network_returns_seconds_until_ready():
    clock = FakeClock()
    answers = iter([False, False, True])
    waited = wait_for_network(lambda: next(answers), step=2.0, sleep=clock.sleep, clock=clock)
    assert waited == 4.0


def test_wait_for_network_gives_up_after_timeout():
    clock = FakeClock()
    assert wait_for_network(lambda: False, timeout=10, step=2.0, sleep=clock.sleep,
                            clock=clock) is None
    assert clock.now == 110.0


def test_can_connect_uses_a_real_socket_on_loopback():
    with socket.create_server(("127.0.0.1", 0)) as server:
        port = server.getsockname()[1]
        assert can_connect("127.0.0.1", port, timeout=1)
    assert not can_connect("127.0.0.1", port, timeout=1)


def test_network_wait_is_logged_and_the_run_continues(monkeypatch, tmp_path):
    local_lake(monkeypatch, tmp_path)
    assert run(tmp_path / "logs", http=FakeHttp(), wait=lambda: 12.0) == 0
    assert run(tmp_path / "logs", http=FakeHttp(), wait=lambda: None) == 0
    assert run(tmp_path / "logs", http=FakeHttp(), wait=lambda: 0.0) == 0
    text = log_text(tmp_path / "logs")
    assert "red: lista tras 12 s" in text
    assert "red: sin conexión tras 60 s; se intenta de todos modos" in text
    assert text.count("red: ") == 2  # sin espera no se anota nada
    assert text.count("--- ") == 3
    assert "station_status: written" in text
