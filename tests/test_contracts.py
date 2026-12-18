"""Contratos de datos (ecobici.contracts): reglas puras, sin Spark."""
import re
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from fixture_files import station_keys, trip_rows

from ecobici.contracts import (
    CONTRACT_IDS,
    ERROR,
    KNOWN_ISSUES,
    WARNING,
    Reconciliation,
    SnapshotMetrics,
    Thresholds,
    TripsMonthMetrics,
    apply_known_issues,
    check_gbfs,
    check_join_key,
    check_month_series,
    check_reconciliation,
    check_trips_columns,
    check_trips_month,
    has_errors,
    month_range,
    service_seconds,
    snapshot_scope,
    station_key_matches,
)

DOCS = Path(__file__).parents[1] / "docs"
HEALTHY = TripsMonthMetrics(
    month="2026-09", rows=1_000_000, rows_read=1_000_000, manifest_rows=1_000_000,
    missing_dates=0, missing_time=0, arrivals_in_month=1_000_000, days_with_arrivals=30,
    endpoints=2_000_000, unknown_endpoints=0, over_24h=0, under_1min=0,
)


def found(incidents):
    return [(i.contract, i.level) for i in incidents]


def test_healthy_month_has_no_incidents():
    assert check_trips_month(HEALTHY) == []


@pytest.mark.parametrize(("changes", "expected"), [
    ({"missing_dates": 1_000}, []),  # 0.1 % exacto: no pasa el umbral
    ({"missing_dates": 1_001}, [("trips.dates_parse", ERROR)]),
    ({"missing_time": 10_000}, []),
    ({"missing_time": 10_001}, [("trips.missing_time", ERROR)]),
    ({"arrivals_in_month": 990_000}, []),
    ({"arrivals_in_month": 989_999}, [("trips.arrivals_in_month", ERROR)]),
    ({"days_with_arrivals": 29}, [("trips.missing_days", ERROR)]),
    ({"unknown_endpoints": 2_000}, []),
    ({"unknown_endpoints": 2_001}, [("trips.unknown_stations", WARNING)]),
    ({"unknown_endpoints": 40_001}, [("trips.unknown_stations", ERROR)]),
    ({"unknown_endpoints": None}, []),  # sin dim_station no se revisa
    ({"over_24h": 1_001}, [("trips.over_24h", WARNING)]),
    ({"under_1min": 1_001}, [("trips.under_1min", WARNING)]),
    ({"rows_read": 999_999}, [("trips.rows_match_manifest", ERROR)]),
])
def test_each_trips_contract_at_its_threshold(changes, expected):
    assert found(check_trips_month(replace(HEALTHY, **changes))) == expected


def test_empty_month_is_an_error():
    empty = replace(HEALTHY, rows=0, rows_read=0, manifest_rows=0)
    assert found(check_trips_month(empty)) == [("trips.empty", ERROR)]


def test_missing_days_counts_the_days_of_that_month():
    february = replace(HEALTHY, month="2024-02", days_with_arrivals=29)
    assert check_trips_month(february) == []
    (incident,) = check_trips_month(replace(HEALTHY, month="2024-05", days_with_arrivals=15))
    assert (incident.value, incident.message) == (16, "16 días de 2024-05 sin llegadas")


def test_thresholds_are_configurable():
    loose = Thresholds(unknown_stations_error=0.05)
    assert found(check_trips_month(replace(HEALTHY, unknown_endpoints=40_001), loose)) == [
        ("trips.unknown_stations", WARNING)]


def test_known_issue_downgrades_only_in_its_scope():
    may = apply_known_issues(check_trips_month(
        replace(HEALTHY, month="2024-05", days_with_arrivals=15)))
    june = apply_known_issues(check_trips_month(
        replace(HEALTHY, month="2024-06", days_with_arrivals=15)))
    assert [(i.level, i.original_level, i.known_issue) for i in may] == [
        (WARNING, ERROR, "EC-01")]
    assert [(i.level, i.known_issue) for i in june] == [(ERROR, None)]
    assert not has_errors(may) and has_errors(june)


def test_missing_time_in_2022_09_is_known():
    sept = replace(HEALTHY, month="2022-09", missing_time=389_500)
    (incident,) = apply_known_issues(check_trips_month(sept))
    assert (incident.contract, incident.level, incident.known_issue) == (
        "trips.missing_time", WARNING, "EC-02")


def test_expected_issue_tags_warnings_but_never_lowers_an_error():
    august = replace(HEALTHY, month="2022-08", days_with_arrivals=31)
    tagged = apply_known_issues(check_trips_month(replace(august, unknown_endpoints=19_000)))
    worse = apply_known_issues(check_trips_month(replace(august, unknown_endpoints=60_000)))
    assert [(i.level, i.known_issue) for i in tagged] == [(WARNING, "EC-04")]
    assert [(i.level, i.known_issue) for i in worse] == [(ERROR, None)]


def test_month_series_reports_missing_months():
    months = [m for m in month_range("2022-07", "2026-09") if m != "2025-02"] + ["2021-02"]
    (gap,) = apply_known_issues(check_month_series(months))
    assert (gap.contract, gap.scope, gap.level, gap.known_issue) == (
        "trips.missing_months", "2025-02", WARNING, "EC-03")
    other = apply_known_issues(check_month_series([m for m in months if m != "2024-07"]))
    assert [(i.scope, i.level) for i in other] == [("2024-07", ERROR), ("2025-02", WARNING)]
    assert check_month_series(["2021-02"]) == []  # antes del sistema nuevo no cuenta


def test_columns_contract_uses_the_alias_map():
    header, _ = trip_rows("2022-09.csv")
    assert check_trips_columns("2022-09", header) == []
    (incident,) = check_trips_columns("2022-09", [*header[:-1], "Hora_Llegada"])
    assert (incident.contract, incident.level) == ("trips.columns", ERROR)
    assert "Hora_Llegada" in incident.message


# --- GBFS --------------------------------------------------------------------------------

def snap(local, **counts):
    """Una foto a la hora local de CDMX dada (UTC−6) con 677 estaciones sanas."""
    when = datetime.fromisoformat(local)
    epoch = int((when + timedelta(hours=6)).replace(tzinfo=UTC).timestamp())
    base = {"stations": 677, "installed": 677, "identity_violations": 0,
            "unknown_stations": 0, "stale": 20, "not_renting": 10}
    return SnapshotMetrics(epoch=epoch, local=when, **(base | counts))


def every(start, end, minutes=15, **counts):
    t, out = datetime.fromisoformat(start), []
    while t <= datetime.fromisoformat(end):
        out.append(snap(t.isoformat(), **counts))
        t += timedelta(minutes=minutes)
    return out


def test_identity_violation_is_an_error_for_that_snapshot():
    bad = snap("2026-10-20T12:00", identity_violations=3)
    (incident,) = check_gbfs([snap("2026-10-20T11:45"), bad, snap("2026-10-20T12:15")])
    assert (incident.contract, incident.level, incident.scope) == (
        "gbfs.capacity_identity", ERROR, snapshot_scope(bad.epoch))
    assert incident.scope == "2026-10-20T18:00:00Z"


def test_stale_and_not_renting_count_only_in_service_hours():
    snaps = [snap("2026-10-20T12:00", stale=100, not_renting=80),  # 14.8 % y 11.8 %
             snap("2026-10-20T12:15", stale=60),
             snap("2026-10-21T01:00", stale=300, not_renting=600)]  # cierre nocturno: no cuenta
    incidents = check_gbfs(snaps, interval_s=24 * 3600)
    assert found(incidents) == [("gbfs.stale_reports", WARNING), ("gbfs.not_renting", WARNING)]
    assert {i.scope for i in incidents} == {"2026-10-20"}
    assert "1 fotos" in incidents[0].message


@pytest.mark.parametrize(("local", "warned"), [
    ("2026-10-20T06:59", False),  # recién abierto: muchas estaciones sin actividad todavía
    ("2026-10-20T07:00", True),
    ("2026-10-20T20:59", True),
    ("2026-10-20T21:00", False),  # cerca del cierre: igual
])
def test_stale_reports_only_count_between_7_and_21(local, warned):
    incidents = check_gbfs([snap(local, stale=200)], interval_s=24 * 3600)  # 29.5 %
    assert found(incidents) == ([("gbfs.stale_reports", WARNING)] if warned else [])


def test_not_renting_still_counts_late_in_service_hours():
    incidents = check_gbfs([snap("2026-10-20T22:30", stale=300, not_renting=100)],
                           interval_s=24 * 3600)
    assert found(incidents) == [("gbfs.not_renting", WARNING)]


def test_station_count_is_compared_with_the_previous_day():
    day1 = every("2026-12-01T10:00", "2026-12-01T10:30")
    ok = snap("2026-12-02T10:00", stations=670, installed=670)  # 1 %
    off = snap("2026-12-02T10:15", stations=600, installed=600)  # 11 %
    incidents = check_gbfs([*day1, ok, off], interval_s=24 * 3600)
    assert [(i.contract, i.scope) for i in incidents] == [("gbfs.station_count", "2026-12-02")]


def test_unknown_stations_are_a_daily_warning():
    incidents = check_gbfs([snap("2026-12-01T10:00", unknown_stations=2)])
    assert [(i.contract, i.value) for i in incidents] == [("gbfs.unknown_station", 2)]


def test_service_seconds_skip_the_night_closure():
    at = datetime.fromisoformat
    assert service_seconds(at("2026-10-20T10:00"), at("2026-10-20T11:00")) == 3600
    assert service_seconds(at("2026-10-21T00:30"), at("2026-10-21T04:45")) == 0
    assert service_seconds(at("2026-10-20T23:00"), at("2026-10-21T06:00")) == 2.5 * 3600


def test_gaps_longer_than_two_intervals_in_service_hours():
    snaps = [*every("2026-12-01T10:00", "2026-12-01T10:30"),
             snap("2026-12-01T11:15"),  # 45 min sin fotos: más de 2 intervalos
             snap("2026-12-01T11:45"),  # 30 min exactos: no
             snap("2026-12-02T00:30"), snap("2026-12-02T04:45")]  # el cierre no cuenta
    incidents = check_gbfs(snaps)
    gaps = [i for i in incidents if i.contract == "gbfs.missing_snapshots"]
    assert [(i.scope, i.level) for i in gaps] == [("2026-12-01", WARNING)]
    assert "el mayor, 11:45 → 2026-12-02 00:30 (12.8 h)" in gaps[0].message


def test_local_collection_gaps_are_known_only_in_their_dates():
    gap = [snap("2026-10-20T10:00"), snap("2026-10-20T14:00"),
           snap("2026-11-02T10:00"), snap("2026-11-02T14:00")]
    tagged = apply_known_issues(i for i in check_gbfs(gap)
                                if i.contract == "gbfs.missing_snapshots")
    assert [(i.scope, i.known_issue) for i in tagged] == [
        ("2026-10-20", "EC-06"), ("2026-11-02", None)]


# --- unión ---------------------------------------------------------------------------------

def test_joining_trips_by_station_id_matches_537_by_chance():
    pairs, trip_ids = station_keys()
    assert len(pairs) == 677 and len(trip_ids) == 676
    assert station_key_matches(trip_ids, pairs) == {
        "trip_ids": 676, "short_name": 676, "station_id": 537, "station_id_wrong": 535}
    assert check_join_key("short_name", trip_ids, pairs) == []
    (incident,) = check_join_key("station_id", trip_ids, pairs)
    assert (incident.contract, incident.level, incident.value) == (
        "join.station_key", ERROR, 535)
    with pytest.raises(ValueError):
        check_join_key("name", trip_ids, pairs)


# --- gold ----------------------------------------------------------------------------------

def test_reconciliation_has_no_tolerance():
    rows = [Reconciliation("hour_pickups", "2026-09", 1_498_000, 1_498_000),
            Reconciliation("day_pickups", "2026-09", 1_498_933, 1_498_934)]
    (incident,) = check_reconciliation(rows)
    assert (incident.contract, incident.level, incident.scope, incident.value) == (
        "gold.reconciliation", ERROR, "2026-09/day_pickups", -1)
    assert check_reconciliation(rows[:1]) == []


# --- coherencia con la documentación -------------------------------------------------------

def known_issue_rows():
    text = (DOCS / "errores_conocidos.md").read_text(encoding="utf-8")
    return {m.group(1): line for line in text.splitlines()
            if (m := re.match(r"^\| `(EC-\d\d)` \|", line))}


def test_known_issues_match_the_documentation():
    rows = known_issue_rows()
    assert set(rows) == {f"EC-{n:02d}" for n in range(1, 16)}
    in_code = {k.id: k for k in KNOWN_ISSUES}
    assert set(in_code) == {f"EC-{n:02d}" for n in range(1, 8)}  # EC-08 a EC-15: ya resueltos
    for issue_id, issue in in_code.items():
        row = rows[issue_id]
        for contract in issue.contracts:
            assert f"`{contract}`" in row, (issue_id, contract)
            assert contract in CONTRACT_IDS
        for month in issue.months:
            assert month in row, (issue_id, month)
        if issue.dates:
            assert all(d.isoformat() in row for d in issue.dates), issue_id


def test_every_contract_is_documented():
    text = (DOCS / "contratos.md").read_text(encoding="utf-8")
    missing = [c for c in CONTRACT_IDS if f"`{c}`" not in text]
    assert missing == []
