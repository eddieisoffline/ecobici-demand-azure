"""Viajes a bronze: validación por contenido, versiones, manifiesto, estado y descarga."""
import gzip
import hashlib
import json
from datetime import UTC, datetime, timedelta

import pytest
from fixture_files import catalog_html, trip_bytes
from gbfs_fakes import FakeSleep
from trips_fakes import FakeWeb, csv_response, head_response, link_url

from ecobici import __version__
from ecobici.catalog import build_inventory, parse_catalog
from ecobici.config import TRIPS_CATALOG_URL
from ecobici.http_client import HttpResponse
from ecobici.storage import LocalStorage
from ecobici.trips_ingest import (
    fetch,
    ingest,
    latest_manifest,
    manifests,
    month_states,
    version_dir,
)

NOW = datetime(2026, 10, 16, 20, 0, 0, tzinfo=UTC)
M2026 = "public_data_web_2026-09.csv"


@pytest.fixture
def lake(tmp_path):
    return LocalStorage(str(tmp_path))


def inventory():
    return build_inventory(parse_catalog(catalog_html(), TRIPS_CATALOG_URL))


def read_json(lake, path):
    return json.loads(lake.read_bytes(path))


def test_ingest_writes_the_original_bytes_and_a_manifest(lake):
    data = trip_bytes("2023-01.csv")
    result = ingest(lake, data, "2023-01.csv", "2023-01", "file:2023-01.csv", NOW)
    sha = hashlib.sha256(data).hexdigest()
    assert (result.outcome, result.path) == ("written", version_dir("2023-01", sha))
    assert result.path == f"bronze/trips/month=2023-01/sha256={sha[:16]}"
    assert lake.read_bytes(f"{result.path}/2023-01.csv") == data
    manifest = read_json(lake, f"{result.path}/manifest.json")
    assert manifest | {"columns": None, "pickup_months": None} == {
        "month": "2023-01",
        "file_name": "2023-01.csv",
        "sources": ["file:2023-01.csv"],
        "uploaded": None,
        "http": None,
        "sha256": sha,
        "size_bytes": len(data),
        "rows": 19,
        "malformed_rows": 0,
        "columns": None,
        "encoding": "utf-8",
        "bom": False,
        "line_ending": "LF",
        "arrival_months": {"2023-01": 19},
        "pickup_months": None,
        "ingested_at": "2026-10-16T20:00:00Z",
        "ecobici_version": __version__,
    }
    assert manifest["columns"][6:8] == ["Ciclo_EstacionArribo", "Fecha Arribo"]


def test_ingest_is_idempotent_by_content(lake):
    data = trip_bytes("2023-01.csv")
    ingest(lake, data, "2023-01.csv", "2023-01", "file:2023-01.csv", NOW)
    before = lake.list("bronze/")
    again = ingest(lake, data, "2023-01.csv", "2023-01", "file:2023-01.csv", NOW)
    assert again.outcome == "duplicate" and lake.list("bronze/") == before


def test_file_from_another_month_is_rejected_with_a_motive(lake):
    result = ingest(lake, trip_bytes("2023-01.csv"), "2023-01.csv", "2023-02",
                    "https://example.invalid/2023-02.csv", NOW)
    assert result.outcome == "rejected"
    assert result.detail == (
        "el mes de llegada predominante es 2023-01 (100.0% de las filas); se esperaba 2023-02")
    assert lake.list("bronze/trips/month=2023-02/") == []
    motive = read_json(lake, "bronze/trips/_rechazados/month=2023-02/20261016T200000Z.motivo.json")
    assert motive["source"] == "https://example.invalid/2023-02.csv"
    assert motive["arrival_months"] == {"2023-01": 19} and motive["rows"] == 19


def test_unknown_column_is_rejected(lake):
    data = trip_bytes("2023-01.csv").replace(b"Hora_Arribo", b"Hora_Llegada", 1)
    result = ingest(lake, data, "2023-01.csv", "2023-01", "file:x", NOW)
    assert result.outcome == "rejected"
    assert result.detail.startswith("columnas no reconocidas: 'Hora_Llegada'")


def test_a_different_file_for_the_same_month_is_a_new_version(lake):
    data = trip_bytes("2023-01.csv")
    shorter = data[: data.rstrip(b"\n").rfind(b"\n") + 1]  # sin la última fila
    first = ingest(lake, data, "2023-01.csv", "2023-01", "u1", NOW)
    second = ingest(lake, shorter, "2023-01_2.csv", "2023-01", "u2", NOW + timedelta(days=1))
    assert first.outcome == second.outcome == "written" and first.path != second.path
    assert [m["file_name"] for m in manifests(lake, "2023-01")] == ["2023-01.csv", "2023-01_2.csv"]
    assert latest_manifest(lake, "2023-01")["rows"] == 18
    assert lake.exists(f"{first.path}/2023-01.csv")  # la versión anterior se queda


def test_same_bytes_from_another_source_are_noted_not_stored_twice(lake):
    data = trip_bytes("2023-01.csv")
    ingest(lake, data, "2023-01.csv", "2023-01", "file:2023-01.csv", NOW)
    meta = {"etag": '"v1"', "last_modified": "x", "content_length": len(data)}
    result = ingest(lake, data, "2023-01.csv", "2023-01", link_url("2023-01"), NOW, meta)
    manifest = latest_manifest(lake, "2023-01")
    assert result.outcome == "duplicate"
    assert manifest["sources"] == ["file:2023-01.csv", link_url("2023-01")]
    assert manifest["http"] == meta


@pytest.mark.parametrize("bad", ["../2023-01.csv", "a/b.csv", "a\\b.csv", ""])
def test_unsafe_file_names_are_refused(lake, bad):
    with pytest.raises(ValueError, match="nombre de archivo no válido"):
        ingest(lake, trip_bytes("2023-01.csv"), bad, "2023-01", "x", NOW)


def test_month_must_be_aaaa_mm(lake):
    with pytest.raises(ValueError, match="mes no válido"):
        ingest(lake, trip_bytes("2023-01.csv"), "2023-01.csv", "2023-1", "x", NOW)


def test_month_states(lake):
    inv = inventory()
    states = {s.month: s.status for s in month_states(lake, inv, "2022-07")}
    assert states["2025-02"] == "marcado"
    assert "2022-06" not in states and "2021-02" not in states
    assert {m for m, s in states.items() if s == "nuevo"} == set(states) - {"2025-02"}

    ingest(lake, trip_bytes("2023-01.csv"), "2023-01.csv", "2023-01", link_url("2023-01"), NOW)
    ingest(lake, trip_bytes("2022-09.csv"), "2022-09.csv", "2022-09", "https://old/2022-09.csv",
           NOW)
    ingest(lake, trip_bytes("2023-01.csv"), "2023-01.csv", "2024-08", link_url("2024-08"), NOW)
    states = {s.month: s for s in month_states(lake, inv, "2022-07")}
    assert states["2023-01"].status == "al_dia"
    assert states["2022-09"].status == "reemplazado"
    assert states["2024-08"].status == "rechazado_antes"


def test_month_states_needs_a_valid_start(lake):
    with pytest.raises(ValueError, match="ECOBICI_TRIPS_FROM"):
        month_states(lake, inventory(), "2022-7")


def test_fetch_month_downloads_ingests_and_saves_the_catalog(lake):
    url = link_url("2026-09")
    web = FakeWeb(get={url: csv_response(M2026)})
    (result,) = fetch(lake, web, NOW, TRIPS_CATALOG_URL, months=["2026-09"], start="2022-07",
                      sleep=FakeSleep())
    assert result.outcome == "written"
    manifest = latest_manifest(lake, "2026-09")
    assert manifest["sources"] == [url] and manifest["uploaded"] == "2026-10"
    assert manifest["file_name"] == "public_data_web_2026-09.csv"
    assert manifest["http"] == {"etag": '"v1"', "last_modified": "Thu, 01 Oct 2026 22:46:21 GMT",
                                "content_length": len(trip_bytes(M2026))}
    source_id = hashlib.sha256(TRIPS_CATALOG_URL.encode("utf-8")).hexdigest()[:16]
    base = f"bronze/trips/_catalogo/date=2026-10-16/source={source_id}"
    saved = lake.read_bytes(f"{base}/open-data.html.gz")
    assert gzip.decompress(saved) == catalog_html().encode("utf-8")
    assert read_json(lake, f"{base}/source.json") == {"url": TRIPS_CATALOG_URL}


def test_fetch_month_again_uses_head_and_skips_the_download(lake):
    url = link_url("2026-09")
    fetch(lake, FakeWeb(get={url: csv_response(M2026)}), NOW, TRIPS_CATALOG_URL,
          months=["2026-09"], start="2022-07")
    web = FakeWeb(get={url: csv_response(M2026)}, head={url: head_response(M2026)})
    (result,) = fetch(lake, web, NOW, TRIPS_CATALOG_URL, months=["2026-09"], start="2022-07")
    assert (result.outcome, result.detail) == ("duplicate", "sin cambios según HEAD")
    assert web.count("HEAD", url) == 1 and web.count("GET", url) == 0


def test_fetch_month_downloads_again_when_head_changes(lake):
    url = link_url("2026-09")
    fetch(lake, FakeWeb(get={url: csv_response(M2026)}), NOW, TRIPS_CATALOG_URL,
          months=["2026-09"], start="2022-07")
    web = FakeWeb(get={url: csv_response(M2026, etag='"v2"')},
                  head={url: head_response(M2026, etag='"v2"')})
    (result,) = fetch(lake, web, NOW, TRIPS_CATALOG_URL, months=["2026-09"], start="2022-07")
    assert web.count("GET", url) == 1
    assert (result.outcome, result.detail) == ("duplicate", "mismo sha256 ya en bronze")


def test_fetch_flagged_or_unknown_month_does_not_download(lake):
    web = FakeWeb()
    flagged, unknown = fetch(lake, web, NOW, TRIPS_CATALOG_URL, months=["2025-02", "1999-01"],
                             start="2022-07")
    assert (flagged.outcome, unknown.outcome) == ("rejected", "failed")
    assert "apunta a 2025-01.csv" in flagged.detail
    assert unknown.detail == "no está en el catálogo"
    assert [method for method, _ in web.calls] == ["GET", "GET"]  # solo los catálogos


def test_fetch_new_downloads_new_months_from_start(lake):
    web = FakeWeb(get={link_url("2026-09"): csv_response(M2026)})  # 2026-08 da 404
    results = fetch(lake, web, NOW, TRIPS_CATALOG_URL, start="2026-08", sleep=FakeSleep())
    assert [(r.month, r.outcome) for r in results] == [("2026-08", "failed"),
                                                       ("2026-09", "written")]
    again = fetch(lake, web, NOW, TRIPS_CATALOG_URL, start="2026-08", sleep=FakeSleep())
    assert [(r.month, r.outcome) for r in again] == [("2026-08", "failed")]  # 2026-09 al día


def test_fetch_new_skips_flagged_and_rejected_months(lake):
    ingest(lake, trip_bytes("2023-01.csv"), "2024-01.csv", "2024-01", link_url("2024-01"), NOW)
    results = {r.month: r for r in fetch(lake, FakeWeb(), NOW, TRIPS_CATALOG_URL,
                                         start="2024-01", sleep=FakeSleep())}
    assert results["2024-01"].outcome == results["2025-02"].outcome == "skipped"
    assert results["2024-01"].detail.startswith("rechazado_antes")
    assert results["2025-02"].detail.startswith("marcado")


def test_incomplete_download_fails(lake):
    url = link_url("2026-09")
    body = trip_bytes(M2026)
    short = HttpResponse(200, body[:-10], {"content-length": str(len(body))})
    (result,) = fetch(lake, FakeWeb(get={url: short}), NOW, TRIPS_CATALOG_URL,
                      months=["2026-09"], start="2022-07")
    assert result.outcome == "failed" and result.detail.startswith("descarga incompleta")
    assert lake.list("bronze/trips/month=2026-09/") == []


def test_catalog_failure_is_reported(lake):
    web = FakeWeb(get={TRIPS_CATALOG_URL: HttpResponse(503)})
    (result,) = fetch(lake, web, NOW, TRIPS_CATALOG_URL, start="2022-07", sleep=FakeSleep())
    assert (result.month, result.outcome) == ("catálogo", "failed")
    assert lake.list("bronze/") == []
