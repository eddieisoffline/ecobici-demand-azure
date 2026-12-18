import gzip
import json
from datetime import UTC, datetime, timedelta

import pytest
from gbfs_fakes import LAST_UPDATED, NOW, FakeHttp, FakeSleep, edited, feed_url, raw

from ecobici.config import GBFS_DISCOVERY_URL
from ecobici.gbfs import (
    PLACEHOLDER_BEFORE,
    CollectorError,
    FeedRejected,
    bronze_path,
    check_capacity,
    collect,
    is_placeholder,
    raise_on_failures,
    recover_rejected,
    reject,
    store,
)
from ecobici.http_client import HttpResponse
from ecobici.storage import LocalStorage

STATUS_PATH = f"bronze/gbfs/station_status/date=2026-10-16/hour=00/{LAST_UPDATED}.json.gz"


def run(storage, http, now=NOW, sleep=None):
    results = collect(storage, http, now, GBFS_DISCOVERY_URL, "es", sleep or FakeSleep())
    return {r.feed: r for r in results}, results


def bronze_files(storage):
    return [p for p in storage.list("bronze/gbfs/") if "/_rechazados/" not in p]


def test_bronze_path_is_utc_from_last_updated():
    assert bronze_path("station_status", LAST_UPDATED) == STATUS_PATH


def test_first_run_writes_every_feed_as_original_bytes(tmp_path):
    storage = LocalStorage(str(tmp_path))
    by_feed, results = run(storage, FakeHttp())
    assert [r.feed for r in results] == [
        "gbfs", "system_information", "station_information", "station_status"
    ]
    assert {r.outcome for r in results} == {"written"}
    assert by_feed["station_status"].path == STATUS_PATH
    assert by_feed["station_status"].detail == ""  # las 14 estaciones tienen capacidad conocida
    assert gzip.decompress(storage.read_bytes(STATUS_PATH)) == raw("station_status_1.json")
    assert len(bronze_files(storage)) == 4


def test_second_run_on_same_snapshot_writes_nothing(tmp_path):
    storage = LocalStorage(str(tmp_path))
    run(storage, FakeHttp())
    http = FakeHttp()
    by_feed, _ = run(storage, http, NOW + timedelta(minutes=5))
    assert by_feed["gbfs"].outcome == "skipped"
    assert by_feed["system_information"].outcome == "skipped"
    assert by_feed["station_information"].outcome == "skipped"
    assert by_feed["station_status"].outcome == "duplicate"
    assert http.calls == [feed_url("station_status")]
    assert len(bronze_files(storage)) == 4


def shifted(seconds: int) -> FakeHttp:
    """Todos los feeds con `last_updated` desplazado (otra foto, otro día)."""

    def move(doc):
        doc["last_updated"] += seconds

    return FakeHttp(
        gbfs=edited("gbfs.json", move),
        system_information=edited("system_information.json", move),
        station_information=edited("station_information.json", move),
        station_status=edited("station_status_1.json", move),
    )


def test_next_day_downloads_daily_feeds_again(tmp_path):
    storage = LocalStorage(str(tmp_path))
    run(storage, FakeHttp())
    by_feed, results = run(storage, shifted(86_400), NOW + timedelta(days=1))
    assert {r.outcome for r in results} == {"written"}
    assert "date=2026-10-17" in by_feed["station_information"].path


def test_broken_json_goes_to_rejected_with_reason(tmp_path):
    storage = LocalStorage(str(tmp_path))
    by_feed, _ = run(storage, FakeHttp(station_status=b'{"last_updated": 17'))
    rejected = by_feed["station_status"]
    assert rejected.outcome == "rejected"
    assert rejected.path == (
        "bronze/gbfs/_rechazados/station_status/date=2026-10-16/20261016T001340Z.json.gz"
    )
    assert gzip.decompress(storage.read_bytes(rejected.path)) == b'{"last_updated": 17'
    reason = json.loads(storage.read_bytes(rejected.path.replace(".json.gz", ".motivo.json")))
    assert reason["reason"].startswith("JSON inválido") and reason["last_updated"] is None
    assert storage.list("bronze/gbfs/station_status/") == []


def test_empty_stations_are_rejected(tmp_path):
    storage = LocalStorage(str(tmp_path))
    empty = edited("station_status_1.json", lambda d: d["data"].update(stations=[]))
    by_feed, _ = run(storage, FakeHttp(station_status=empty))
    assert by_feed["station_status"].outcome == "rejected"
    assert by_feed["station_status"].detail == "data.stations vacío o ausente"


def test_timeout_fails_after_retries_but_keeps_the_rest(tmp_path):
    storage = LocalStorage(str(tmp_path))
    sleep = FakeSleep()
    http = FakeHttp(station_status=TimeoutError("timed out"))
    by_feed, results = run(storage, http, sleep=sleep)
    assert by_feed["station_status"].outcome == "failed"
    assert http.count("station_status") == 3 and sleep.waits == [2.0, 4.0]
    assert by_feed["station_information"].outcome == "written"
    with pytest.raises(CollectorError, match="station_status"):
        raise_on_failures(results)


def test_station_without_known_capacity_is_accepted_and_counted(tmp_path):
    storage = LocalStorage(str(tmp_path))

    def add_unknown(doc):
        extra = dict(doc["data"]["stations"][0], station_id="99999")
        doc["data"]["stations"].append(extra)

    by_feed, _ = run(storage, FakeHttp(station_status=edited("station_status_1.json", add_unknown)))
    assert by_feed["station_status"].outcome == "written"
    assert by_feed["station_status"].detail.startswith("1 estaciones sin capacidad conocida")


def stale_information(storage, change_capacity: bool):
    """Guarda hoy un station_information de 10 min antes, con o sin una capacidad vieja."""

    def older(doc):
        doc["last_updated"] -= 600
        if change_capacity:
            doc["data"]["stations"][0]["capacity"] += 5

    doc_raw = edited("station_information.json", older)
    store(storage, "station_information", doc_raw, json.loads(doc_raw))


def test_stale_capacity_refreshes_information_then_accepts(tmp_path):
    storage = LocalStorage(str(tmp_path))
    stale_information(storage, change_capacity=True)
    http = FakeHttp()
    by_feed, results = run(storage, http)
    info_results = [r for r in results if r.feed == "station_information"]
    assert [r.outcome for r in info_results] == ["skipped", "written"]  # diario y refresco
    assert http.count("station_information") == 1
    assert by_feed["station_status"].outcome == "written"


def test_real_identity_violation_refreshes_once_then_rejects(tmp_path):
    storage = LocalStorage(str(tmp_path))
    stale_information(storage, change_capacity=False)

    def one_more_bike(doc):
        doc["data"]["stations"][0]["num_bikes_available"] += 1

    http = FakeHttp(station_status=edited("station_status_1.json", one_more_bike))
    by_feed, results = run(storage, http)
    assert http.count("station_information") == 1
    rejected = by_feed["station_status"]
    assert rejected.outcome == "rejected"
    assert rejected.detail == "bicis + anclajes != capacidad en 1 estaciones"
    reason = json.loads(storage.read_bytes(rejected.path.replace(".json.gz", ".motivo.json")))
    assert reason["violations_total"] == 1 and reason["last_updated"] == LAST_UPDATED
    assert storage.list("bronze/gbfs/station_status/") == []


def test_no_second_refresh_when_information_was_downloaded_this_run(tmp_path):
    storage = LocalStorage(str(tmp_path))

    def one_more_bike(doc):
        doc["data"]["stations"][0]["num_bikes_available"] += 1

    http = FakeHttp(station_status=edited("station_status_1.json", one_more_bike))
    by_feed, _ = run(storage, http)
    assert http.count("station_information") == 1
    assert by_feed["station_status"].outcome == "rejected"


def test_discovery_failure_uses_previously_stored_discovery(tmp_path):
    storage = LocalStorage(str(tmp_path))
    run(storage, shifted(-86_400), NOW - timedelta(days=1))  # ayer quedó todo guardado
    http = FakeHttp(gbfs=HttpResponse(503))
    by_feed, results = run(storage, http)
    assert by_feed["gbfs"].outcome == "failed" and http.count("gbfs") == 3
    assert by_feed["station_status"].path == STATUS_PATH  # con las URL guardadas ayer
    with pytest.raises(CollectorError, match="gbfs"):
        raise_on_failures(results)


def test_without_any_discovery_every_feed_fails(tmp_path):
    storage = LocalStorage(str(tmp_path))
    http = FakeHttp(gbfs=HttpResponse(404))
    _, results = run(storage, http)
    assert [r.outcome for r in results] == ["failed"] * 4
    assert http.count("gbfs") == 1  # un 404 no se reintenta
    assert results[-1].detail == "no hay descubrimiento guardado"
    assert storage.list("") == []


def test_check_capacity_reports_violations_and_unknown():
    status = {"data": {"stations": [
        {"station_id": "1", "num_bikes_available": 3, "num_bikes_disabled": 0,
         "num_docks_available": 7, "num_docks_disabled": 0},
        {"station_id": "2", "num_bikes_available": 3, "num_bikes_disabled": 1,
         "num_docks_available": 7, "num_docks_disabled": 0},
        {"station_id": "3", "num_bikes_available": 3},
        {"station_id": "4", "num_bikes_available": 1, "num_bikes_disabled": 0,
         "num_docks_available": 1, "num_docks_disabled": 0},
        {"station_id": "5", **EMPTY_RECORD},
    ]}}
    violations, unknown, placeholders = check_capacity(
        status, {"1": 10, "2": 10, "3": 10, "5": 23})
    assert violations == [
        {"station_id": "2", "total": 11, "capacity": 10},
        {"station_id": "3", "total": None, "capacity": 10},
    ]
    assert (unknown, placeholders) == (1, 1)


# --- registro vacío (EC-15) ---------------------------------------------------------------

# Lo que publicó el feed para la estación 518 del 2026-12-07 23:15 al 2026-12-08 10:15 UTC.
EMPTY_RECORD = {"num_bikes_available": 0, "num_bikes_disabled": 0, "num_docks_available": 0,
                "num_docks_disabled": 0, "is_installed": 1, "is_renting": 1,
                "is_returning": 1, "last_reported": 86400}


@pytest.mark.parametrize(("change", "expected"), [
    ({}, True),
    ({"last_reported": PLACEHOLDER_BEFORE}, False),  # ya es un reporte del sistema actual
    ({"last_reported": None}, False),
    ({"num_bikes_disabled": 1}, False),
    ({"num_docks_available": "0"}, False),
])
def test_placeholder_needs_zero_counts_and_a_report_before_the_system(change, expected):
    assert is_placeholder(EMPTY_RECORD | change) is expected


def with_empty_record(doc):
    doc["data"]["stations"][0].update(EMPTY_RECORD)


def test_empty_record_does_not_reject_the_snapshot(tmp_path):
    storage = LocalStorage(str(tmp_path))
    http = FakeHttp(station_status=edited("station_status_1.json", with_empty_record))
    by_feed, _ = run(storage, http)
    assert by_feed["station_status"].outcome == "written"
    assert by_feed["station_status"].detail == "1 estaciones con el registro vacío (no validadas)"
    assert http.count("station_information") == 1  # solo la diaria: no hizo falta refrescar


def test_empty_record_next_to_a_real_violation_still_rejects(tmp_path):
    storage = LocalStorage(str(tmp_path))

    def also_one_more_bike(doc):
        with_empty_record(doc)
        doc["data"]["stations"][1]["num_bikes_available"] += 1

    by_feed, _ = run(storage, FakeHttp(station_status=edited("station_status_1.json",
                                                            also_one_more_bike)))
    assert by_feed["station_status"].outcome == "rejected"
    assert by_feed["station_status"].detail == "bicis + anclajes != capacidad en 1 estaciones"


# --- recuperación de rechazados -----------------------------------------------------------

def rejected_snapshot(storage, change, fetched_at=NOW):
    """Una foto rechazada como la habría dejado el recolector antes de la regla nueva."""
    raw_doc = edited("station_status_1.json", change)
    doc = json.loads(raw_doc)
    error = FeedRejected("bicis + anclajes != capacidad en 1 estaciones", [{}])
    return reject(storage, "station_status", raw_doc, "url", fetched_at, error,
                  doc["last_updated"]).path, raw_doc


def information_at(storage, last_updated, capacity_change=0):
    def at(doc):
        doc["last_updated"] = last_updated
        doc["data"]["stations"][0]["capacity"] += capacity_change

    doc_raw = edited("station_information.json", at)
    store(storage, "station_information", doc_raw, json.loads(doc_raw))


def test_recover_writes_the_snapshot_that_now_passes(tmp_path):
    storage = LocalStorage(str(tmp_path))
    information_at(storage, LAST_UPDATED - 600)
    rejected, raw_doc = rejected_snapshot(storage, with_empty_record)

    (preview,) = recover_rejected(storage, dry_run=True)
    assert (preview.outcome, preview.path) == ("would_write", STATUS_PATH)
    assert not storage.exists(STATUS_PATH)

    (result,) = recover_rejected(storage)
    assert (result.rejected, result.outcome, result.path) == (rejected, "written", STATUS_PATH)
    assert result.detail == "1 estaciones con el registro vacío (no validadas)"
    assert gzip.decompress(storage.read_bytes(STATUS_PATH)) == raw_doc  # bytes originales
    assert storage.exists(rejected)  # el rechazado se queda
    assert recover_rejected(storage)[0].outcome == "duplicate"


def test_recover_keeps_real_violations_rejected(tmp_path):
    storage = LocalStorage(str(tmp_path))
    information_at(storage, LAST_UPDATED - 600)

    def one_more_bike(doc):
        doc["data"]["stations"][0]["num_bikes_available"] += 1

    rejected_snapshot(storage, one_more_bike)
    (result,) = recover_rejected(storage)
    assert (result.outcome, result.path) == ("still_rejected", "")
    assert result.detail == "bicis + anclajes != capacidad en 1 estaciones"
    assert storage.list("bronze/gbfs/station_status/") == []


@pytest.mark.parametrize(("after_s", "outcome"), [(60, "written"), (121, "still_rejected")])
def test_recover_uses_information_published_up_to_120_s_later(tmp_path, after_s, outcome):
    storage = LocalStorage(str(tmp_path))
    information_at(storage, LAST_UPDATED - 600, capacity_change=+1)  # vigente, vieja
    information_at(storage, LAST_UPDATED + after_s)                  # la que sí cuadra
    rejected_snapshot(storage, lambda doc: None)
    assert recover_rejected(storage)[0].outcome == outcome


def test_recover_without_information_or_with_broken_json(tmp_path):
    storage = LocalStorage(str(tmp_path))
    rejected_snapshot(storage, with_empty_record)
    error = FeedRejected("JSON inválido: ...")
    reject(storage, "station_status", b'{"last_updated": 17', "url",
           NOW + timedelta(minutes=15), error)
    results = recover_rejected(storage)
    assert [r.outcome for r in results] == ["still_rejected"] * 2
    assert results[0].detail == "sin station_information vigente"
    assert results[1].detail.startswith("JSON inválido")


def test_recover_since_filters_by_download_day(tmp_path):
    storage = LocalStorage(str(tmp_path))
    information_at(storage, LAST_UPDATED - 600)
    rejected_snapshot(storage, with_empty_record)
    assert recover_rejected(storage, since=NOW.date() + timedelta(days=1)) == []
    assert len(recover_rejected(storage, since=NOW.date(), dry_run=True)) == 1


def recoveries(storage):
    return [json.loads(storage.read_bytes(p)) for p in storage.list("bronze/gbfs/recoveries/")]


def test_recover_marks_the_oldest_recovered_day_for_silver(tmp_path):
    # Silver solo lee los días nuevos: sin la marca, una foto vieja recuperada no entraría.
    storage = LocalStorage(str(tmp_path))
    for days in range(1, 5):
        information_at(storage, LAST_UPDATED - days * 86400)

    def days_before(days):
        def change(doc):
            with_empty_record(doc)
            doc["last_updated"] -= days * 86400
        return change

    for n, days in enumerate((1, 3, 2)):  # en otro orden que el de descarga
        rejected_snapshot(storage, days_before(days), NOW + timedelta(minutes=n))
    recover_rejected(storage, dry_run=True, now=NOW)
    assert recoveries(storage) == []
    assert [r.outcome for r in recover_rejected(storage, now=NOW)] == ["written"] * 3
    oldest = datetime.fromtimestamp(LAST_UPDATED - 3 * 86400, UTC).date().isoformat()
    marks = [{"recovered_at": NOW.isoformat(), "oldest_day": oldest}]
    assert recoveries(storage) == marks

    # Repetirla no guarda fotos, así que tampoco deja otra marca.
    later = recover_rejected(storage, now=NOW + timedelta(hours=1))
    assert {r.outcome for r in later} == {"duplicate"}
    assert recoveries(storage) == marks
