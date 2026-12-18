"""Regresión: el catálogo responde 200, pero otro idioma ya ofrece el mes nuevo."""
import gzip
import json
from datetime import UTC, datetime

import pytest
from fixture_files import trip_bytes
from gbfs_fakes import FakeSleep
from trips_fakes import FakeWeb, csv_headers, link_url

from ecobici.cli import main
from ecobici.config import TRIPS_CATALOG_ALTERNATE_URL as ES
from ecobici.config import TRIPS_CATALOG_URL as EN
from ecobici.http_client import DownloadError, HttpResponse
from ecobici.storage import LocalStorage
from ecobici.trips_ingest import fetch, latest_manifest, load_catalog

NOW = datetime(2026, 11, 10, 18, tzinfo=UTC)
OCTOBER = "https://ecobici.cdmx.gob.mx/wp-content/uploads/2026/10/public_data_web_2026-10.csv"


def page(month, url):
    return f'<a href="{url}">{month}</a>'.encode()


def october_csv():
    # Fixture pequeño sintético; nunca viajes reales.
    body = trip_bytes("public_data_web_2026-09.csv").replace(b"/09/2026", b"/10/2026")
    return HttpResponse(200, body, csv_headers(body))


@pytest.mark.parametrize("primary,alternate", [(EN, ES), (EN.rstrip("/"), ES), (ES, EN)])
@pytest.mark.parametrize("months", [None, ["2026-10"]])
def test_missing_month_is_ingested_from_other_page_and_not_duplicated(
    tmp_path, primary, alternate, months,
):
    lake = LocalStorage(str(tmp_path))
    web = FakeWeb(get={primary: page("2026-09", link_url("2026-09")),
                       alternate: page("2026-10", OCTOBER), OCTOBER: october_csv()})
    result, = fetch(lake, web, NOW, primary, months=months, start="2026-10")
    assert (result.month, result.outcome) == ("2026-10", "written")
    manifest = latest_manifest(lake, "2026-10")
    assert manifest["sources"] == [OCTOBER]
    assert manifest["arrival_months"] == {"2026-10": manifest["rows"]}
    before = lake.list("bronze/trips/month=2026-10/")
    # La corrida periódica siguiente no vuelve a bajar el CSV ya cargado.
    assert fetch(lake, web, NOW, primary, start="2026-10") == []
    assert lake.list("bronze/trips/month=2026-10/") == before
    assert web.count("GET", OCTOBER) == 1
    meta_paths = [p for p in lake.list("bronze/trips/_catalogo/") if p.endswith("source.json")]
    assert len(meta_paths) == 2
    snapshots = {}
    for path in meta_paths:
        url = json.loads(lake.read_bytes(path))["url"]
        snapshots[url] = gzip.decompress(lake.read_bytes(path.replace(
            "source.json", "open-data.html.gz")))
    assert snapshots == {primary: page("2026-09", link_url("2026-09")),
                         alternate: page("2026-10", OCTOBER)}


@pytest.mark.parametrize("unavailable", [HttpResponse(503), TimeoutError("sin respuesta"),
                                       b"<html>mantenimiento</html>"])
@pytest.mark.parametrize("failed_url,working_url", [(ES, EN), (EN, ES)])
def test_one_unavailable_page_uses_the_other_and_warns(unavailable, failed_url, working_url,
                                                     caplog):
    web = FakeWeb(get={failed_url: unavailable, working_url: page("2026-10", OCTOBER)})
    snapshots, inventory = load_catalog(web, ES, sleep=FakeSleep())
    assert inventory.months["2026-10"].url == OCTOBER
    assert set(snapshots) == {working_url}
    assert failed_url in caplog.text


def test_both_unavailable_fail_instead_of_reporting_up_to_date(tmp_path):
    web = FakeWeb(get={ES: b"<html></html>", EN: HttpResponse(503)})
    lake = LocalStorage(str(tmp_path))
    result, = fetch(lake, web, NOW, ES, start="2026-10", sleep=FakeSleep())
    assert (result.month, result.outcome) == ("catálogo", "failed")
    assert "sin enlaces .csv" in result.detail and "503" in result.detail
    assert lake.list("bronze/") == []


def test_valid_alternate_resolves_an_invalid_primary_link(tmp_path):
    web = FakeWeb(get={ES: page("2026-10", link_url("2026-09")),
                       EN: page("2026-10", OCTOBER), OCTOBER: october_csv()})
    _, inventory = load_catalog(web, ES)
    assert "2026-10" not in inventory.flagged
    result, = fetch(LocalStorage(str(tmp_path)), web, NOW, ES, start="2026-10")
    assert result.outcome == "written"


def test_conflicting_valid_links_keep_primary_and_report_conflict(tmp_path, caplog):
    other = OCTOBER.replace("2026-10.csv", "2026-10_2.csv")
    web = FakeWeb(get={ES: page("2026-10", OCTOBER), EN: page("2026-10", other),
                       OCTOBER: october_csv()})
    result, = fetch(LocalStorage(str(tmp_path)), web, NOW, ES, start="2026-10")
    assert result.outcome == "written"
    assert web.count("GET", other) == 0
    assert "catálogos difieren" in caplog.text and OCTOBER in caplog.text


def test_fallback_does_not_bypass_csv_month_validation(tmp_path):
    september = trip_bytes("public_data_web_2026-09.csv")
    web = FakeWeb(get={EN: page("2026-09", link_url("2026-09")),
                       ES: page("2026-10", OCTOBER), OCTOBER: september})
    lake = LocalStorage(str(tmp_path))
    result, = fetch(lake, web, NOW, EN, start="2026-10")
    assert result.outcome == "rejected"
    assert "se esperaba 2026-10" in result.detail
    assert latest_manifest(lake, "2026-10") is None


def test_custom_catalog_does_not_add_implicit_sources():
    url = "https://example.invalid/catalog/"
    web = FakeWeb(get={url: page("2026-10", OCTOBER)})
    _, inventory = load_catalog(web, url)
    assert inventory.months["2026-10"].url == OCTOBER
    assert web.calls == [("GET", url)]
    with pytest.raises(DownloadError):
        load_catalog(FakeWeb(get={url: HttpResponse(404)}), url)


def test_catalog_cli_shows_month_from_alternate_without_writing(monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("ECOBICI_BACKEND", "local")
    monkeypatch.setenv("ECOBICI_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("ECOBICI_TRIPS_CATALOG_URL", EN)
    monkeypatch.setenv("ECOBICI_TRIPS_FROM", "2026-10")
    main(["catalog"], http=FakeWeb(get={EN: page("2026-09", link_url("2026-09")),
                                      ES: page("2026-10", OCTOBER)}))
    assert "2026-10: nuevo public_data_web_2026-10.csv" in capsys.readouterr().out
    assert not (tmp_path / "bronze").exists()
