"""La Function se prueba sin Azure: se importa functions/function_app.py y se llama directo."""
import importlib.util
from pathlib import Path

import pytest

func = pytest.importorskip("azure.functions")

from gbfs_fakes import NOW, FakeHttp, FakeSleep  # noqa: E402
from test_catalog_fallback import EN, ES, OCTOBER, october_csv, page  # noqa: E402
from test_storage import FakeFileSystemClient  # noqa: E402
from trips_fakes import FakeWeb, csv_response, link_url  # noqa: E402

from ecobici.config import TRIPS_CATALOG_URL  # noqa: E402
from ecobici.gbfs import CollectorError  # noqa: E402
from ecobici.http_client import HttpResponse  # noqa: E402
from ecobici.storage import AdlsStorage  # noqa: E402

APP_PATH = Path(__file__).parents[1] / "functions" / "function_app.py"


@pytest.fixture(scope="module")
def function_app():
    spec = importlib.util.spec_from_file_location("function_app", APP_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def local_lake(monkeypatch, tmp_path):
    monkeypatch.setenv("ECOBICI_BACKEND", "local")
    monkeypatch.setenv("ECOBICI_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("ECOBICI_GBFS_URL", raising=False)
    monkeypatch.delenv("ECOBICI_GBFS_LANG", raising=False)
    monkeypatch.delenv("ECOBICI_TRIPS_CATALOG_URL", raising=False)
    monkeypatch.setenv("ECOBICI_TRIPS_FROM", "2026-09")
    return tmp_path


def test_registers_three_timers_with_schedules_from_app_settings(function_app):
    registered = [
        (f.get_function_name(), b.type, b.schedule, b.run_on_startup)
        for f in function_app.app.get_functions()
        for b in f.get_bindings()
    ]
    assert sorted(registered) == [
        ("gbfs_collector", "timerTrigger", "%ECOBICI_GBFS_SCHEDULE%", False),
        ("risk_live", "timerTrigger", "%ECOBICI_RISK_SCHEDULE%", False),
        ("trips_fetcher", "timerTrigger", "%ECOBICI_TRIPS_SCHEDULE%", False),
    ]


def test_run_once_collects_into_the_configured_lake(function_app, local_lake):
    results = function_app.run_once(http=FakeHttp(), now=NOW)
    assert [r.outcome for r in results] == ["written"] * 4
    assert (local_lake / "bronze" / "gbfs" / "station_status").is_dir()


def test_run_once_raises_when_a_feed_fails(function_app, local_lake):
    with pytest.raises(CollectorError, match="station_status"):
        function_app.run_once(http=FakeHttp(station_status=HttpResponse(404)), now=NOW)
    # lo que sí se bajó quedó guardado
    assert (local_lake / "bronze" / "gbfs" / "station_information").is_dir()


def test_timer_call_logs_past_due_and_runs_the_collector(function_app, monkeypatch, caplog):
    calls = []
    monkeypatch.setattr(function_app, "run_once", lambda: calls.append("run"))
    function_app.gbfs_collector(func.TimerRequest(past_due=True))
    assert calls == ["run"]
    assert "past_due" in caplog.text


M2026 = "public_data_web_2026-09.csv"


def test_fetch_trips_downloads_new_months_into_the_lake(function_app, local_lake):
    web = FakeWeb(get={link_url("2026-09"): csv_response(M2026)})
    results = function_app.fetch_trips(http=web, now=NOW, sleep=FakeSleep())
    assert [(r.month, r.outcome) for r in results] == [("2026-09", "written")]
    assert (local_lake / "bronze" / "trips" / "month=2026-09").is_dir()
    again = function_app.fetch_trips(http=web, now=NOW, sleep=FakeSleep())
    assert again == []  # al día: nada que bajar


def test_fetch_trips_raises_when_a_month_fails(function_app, local_lake):
    web = FakeWeb(get={TRIPS_CATALOG_URL: HttpResponse(503)})
    with pytest.raises(function_app.TripsFetchError, match="catálogo"):
        function_app.fetch_trips(http=web, now=NOW, sleep=FakeSleep())


def test_function_with_legacy_english_setting_ingests_alternate_into_adls(
    function_app, monkeypatch, local_lake,
):
    monkeypatch.setenv("ECOBICI_BACKEND", "adls")
    monkeypatch.setenv("ECOBICI_ADLS_ACCOUNT", "cuenta")
    monkeypatch.setenv("ECOBICI_ADLS_FILESYSTEM", "lake")
    monkeypatch.setenv("ECOBICI_TRIPS_CATALOG_URL", EN)
    monkeypatch.setenv("ECOBICI_TRIPS_FROM", "2026-10")
    fs = FakeFileSystemClient()

    def storage(settings):
        assert (settings.backend, settings.adls_account, settings.adls_filesystem) == (
            "adls", "cuenta", "lake")
        return AdlsStorage(settings.adls_account, settings.adls_filesystem,
                           file_system_client=fs)

    monkeypatch.setattr(function_app, "get_storage", storage)
    web = FakeWeb(get={EN: page("2026-09", link_url("2026-09")),
                       ES: page("2026-10", OCTOBER), OCTOBER: october_csv()})
    result, = function_app.fetch_trips(http=web, now=NOW, sleep=FakeSleep())
    assert result.outcome == "written"
    assert f"{result.path}/manifest.json" in fs.files
    assert fs.files[f"{result.path}/public_data_web_2026-10.csv"] == october_csv().body
    assert function_app.fetch_trips(http=web, now=NOW, sleep=FakeSleep()) == []


def test_trips_timer_logs_past_due_and_fetches(function_app, monkeypatch, caplog):
    calls = []
    monkeypatch.setattr(function_app, "fetch_trips", lambda: calls.append("fetch"))
    function_app.trips_fetcher(func.TimerRequest(past_due=True))
    assert calls == ["fetch"]
    assert "trips_fetcher" in caplog.text


def test_live_plan_uses_the_configured_lake(function_app, local_lake, caplog):
    from test_live_risk import MARK_UTC, input_lines, lake, stamp

    lake(local_lake, stamp(MARK_UTC) - 8, input_lines())
    with caplog.at_level("INFO"):
        result = function_app.live_plan(now=MARK_UTC)
    assert result["status"] == "ok"
    assert (local_lake / "gold" / "live" / "rebalance_plan_latest.json").is_file()
    assert "risk_live: ok as_of=2026-11-18T10:00:00" in caplog.text


def test_live_plan_without_snapshot_does_not_fail(function_app, local_lake):
    assert function_app.live_plan(now=NOW) == {"status": "no_snapshot"}


def test_risk_live_timer_runs_the_live_plan(function_app, monkeypatch, caplog):
    calls = []
    monkeypatch.setattr(function_app, "live_plan", lambda: calls.append("plan"))
    function_app.risk_live(func.TimerRequest(past_due=True))
    assert calls == ["plan"]
    assert "risk_live: esta corrida llega tarde" in caplog.text


def test_azure_sdk_logs_only_warnings(function_app):
    # Las peticiones HTTP del SDK (INFO) no llegan a Application Insights; las propias, sí.
    import logging

    assert logging.getLogger("azure").level == logging.WARNING
    assert not logging.getLogger("azure.core.pipeline.policies.http_logging_policy") \
        .isEnabledFor(logging.INFO)
