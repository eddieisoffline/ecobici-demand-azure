"""Lista de rebalanceo en vivo (ecobici.live_risk) con documentos armados, sin Spark ni red."""
import gzip
import json
from datetime import UTC, date, datetime, timedelta

import pytest

from ecobici import live_risk
from ecobici.gbfs import STATUS, bronze_path
from ecobici.storage import LocalStorage

# 10:00 en CDMX (UTC−6 en noviembre de 2026) es 16:00 UTC.
MARK_UTC = datetime(2026, 11, 18, 16, 0, tzinfo=UTC)
DAY = date(2026, 11, 18)
SERVICE = [h for h in range(24) if h not in (1, 2, 3, 4)]


def station_row(station, station_id, lat, lon, pickups, arrivals, **meta):
    rates = [{"date": DAY.isoformat(), "hour": h, "pickups": pickups, "arrivals": arrivals}
             for h in SERVICE]
    return {"schema": live_risk.SCHEMA, "generated_at": "2026-11-18T13:30:00+00:00",
            "as_of": "2026-11-18T07:15:00", "horizon_end": DAY.isoformat(),
            "theta_empty": 2.0, "theta_full": 3.0, "max_km": 3.0, "package": "0.1.5",
            "station": station, "station_id": station_id, "name": f"Estación {station}",
            "lat": lat, "lon": lon, "rates": rates, **meta}


def input_lines(**meta):
    rows = [
        station_row("001", "10", 19.430, -99.160, 8.0, 0.0, **meta),   # se vacía
        station_row("002", "20", 19.432, -99.160, 0.0, 0.0, **meta),   # sobran bicis
        station_row("003", "30", 19.431, -99.161, 1.0, 1.0, **meta),   # no renta
        station_row("004", "40", 19.431, -99.161, 1.0, 1.0, **meta),   # no reporta
    ]
    rows.append({**station_row("005", "50", 19.431, -99.161, 1.0, 1.0, **meta),
                 "rates": []})                                          # sin tasas
    return [json.dumps(r) for r in rows]


def status_doc(last_updated):
    def st(station_id, bikes, docks, renting=1, reported=None):
        return {"station_id": station_id, "num_bikes_available": bikes,
                "num_docks_available": docks, "is_installed": 1, "is_renting": renting,
                "last_reported": last_updated - 60 if reported is None else reported}
    return {"last_updated": last_updated, "ttl": 10, "data": {"stations": [
        st("10", 1, 14), st("20", 20, 10), st("30", 0, 15, renting=0),
        st("40", 0, 15, reported=last_updated - 4000), st("50", 0, 15),
        st("99", 0, 15)]}}   # 99 no está en las entradas


def stamp(dt):
    return int(dt.timestamp())


def test_mark_rounds_to_the_nearest_quarter_in_local_time():
    assert live_risk.mark_of(stamp(MARK_UTC) - 8) == datetime(2026, 11, 18, 10, 0)
    assert live_risk.mark_of(stamp(MARK_UTC) + 7 * 60 + 29) == datetime(2026, 11, 18, 10, 0)
    # Los medios van hacia arriba, como F.round de Spark.
    assert live_risk.mark_of(stamp(MARK_UTC) + 450) == datetime(2026, 11, 18, 10, 15)


def test_plan_pairs_the_nearby_surplus_with_the_station_that_empties():
    plan = live_risk.live_plan(status_doc(stamp(MARK_UTC) - 8),
                               live_risk.parse_inputs(input_lines()))
    assert plan["status"] == "ok" and plan["as_of"] == "2026-11-18T10:00:00"
    # Solo 001 y 002: 003 no renta, 004 no reporta hace más de 1 h, 005 no tiene tasas y 99
    # no está en las entradas.
    assert plan["summary"] == {"stations": 2, "risk_empty": 1, "risk_full": 0,
                               "moves_and_bikes": {"paired": [1, 14]}}
    [move] = plan["moves"]
    assert (move["from_station"], move["to_station"], move["bikes"]) == ("002", "001", 14)
    assert move["to_minutes_to_empty"] == 15 and move["reason"] == "surplus"
    assert move["to_name"] == "Estación 001" and move["km"] == pytest.approx(0.222, abs=1e-3)


def test_outside_origin_hours_and_past_the_horizon_there_is_no_plan():
    inputs = live_risk.parse_inputs(input_lines())
    late = stamp(MARK_UTC + timedelta(hours=12))          # 22:00 local
    assert live_risk.live_plan(status_doc(late), inputs)["status"] == "out_of_hours"
    evening = stamp(MARK_UTC + timedelta(hours=11))       # 21:00: la ventana cruza al día 19
    expired = live_risk.live_plan(status_doc(evening), inputs)
    assert expired["status"] == "expired" and expired["horizon_end"] == "2026-11-18"


@pytest.mark.parametrize("lines, message", [
    ([], "vacío"),
    ([json.dumps({**json.loads(line), "schema": 99}) for line in input_lines()], "esquema"),
    (input_lines()[:2] + input_lines(generated_at="otra")[2:], "corridas distintas"),
    (input_lines(theta_empty=None), "umbral de vaciado"),
])
def test_invalid_inputs_are_rejected(lines, message):
    with pytest.raises(ValueError, match=message):
        live_risk.parse_inputs(lines)


def test_missing_null_fields_are_read_as_absent():
    # Spark omite los campos nulos al escribir JSON (ignoreNullFields).
    row = json.loads(input_lines()[0])
    del row["theta_full"]
    row["rates"] = [{"date": DAY.isoformat(), "hour": 10, "pickups": 2.0}]
    inputs = live_risk.parse_inputs([json.dumps(row)])
    assert inputs.theta_full is None
    assert inputs.stations["10"].pickups == {(DAY, 10): 2.0}
    assert inputs.stations["10"].arrivals == {}


# --- con almacenamiento ---------------------------------------------------------------------

def lake(tmp_path, last_updated, lines=None):
    storage = LocalStorage(str(tmp_path))
    storage.write_bytes(bronze_path(STATUS, last_updated),
                        gzip.compress(json.dumps(status_doc(last_updated)).encode()))
    if lines is not None:
        storage.write_bytes(f"{live_risk.INPUTS_PREFIX}part-00000-abc-c000.json",
                            ("\n".join(lines) + "\n").encode())
        storage.write_bytes(f"{live_risk.INPUTS_PREFIX}_SUCCESS", b"")
    return storage


def test_run_writes_the_latest_plan_and_its_history(tmp_path):
    storage = lake(tmp_path, stamp(MARK_UTC) - 8, input_lines())
    result = live_risk.run_live(storage, MARK_UTC + timedelta(seconds=45))
    assert result["status"] == "ok" and result["snapshot_last_updated"] == stamp(MARK_UTC) - 8
    latest = json.loads(storage.read_bytes(live_risk.PLAN_LATEST))
    assert latest["moves"] == result["moves"]
    history = "gold/live/plans/date=2026-11-18/1000.json.gz"
    assert json.loads(gzip.decompress(storage.read_bytes(history))) == latest


def test_stale_snapshot_or_missing_inputs_write_nothing(tmp_path):
    storage = lake(tmp_path, stamp(MARK_UTC) - 8)
    assert live_risk.run_live(storage, MARK_UTC)["status"] == "no_inputs"
    storage = lake(tmp_path / "old", stamp(MARK_UTC) - 8, input_lines())
    stale = live_risk.run_live(storage, MARK_UTC + timedelta(minutes=11))
    assert stale == {"status": "stale_snapshot", "snapshot_age_s": 668}
    assert not storage.exists(live_risk.PLAN_LATEST)
    assert live_risk.run_live(LocalStorage(str(tmp_path / "empty")), MARK_UTC) == {
        "status": "no_snapshot"}


def test_unreadable_inputs_keep_the_previous_plan(tmp_path):
    storage = lake(tmp_path, stamp(MARK_UTC) - 8, input_lines())
    live_risk.run_live(storage, MARK_UTC)
    before = storage.read_bytes(live_risk.PLAN_LATEST)
    storage.write_bytes(f"{live_risk.INPUTS_PREFIX}part-00000-abc-c000.json", b'{"schema": 1')
    result = live_risk.run_live(storage, MARK_UTC)
    assert result["status"] == "invalid_inputs"
    assert storage.read_bytes(live_risk.PLAN_LATEST) == before


def test_expired_inputs_replace_the_latest_plan_without_history(tmp_path):
    evening = MARK_UTC + timedelta(hours=11)
    storage = lake(tmp_path, stamp(evening), input_lines())
    assert live_risk.run_live(storage, evening)["status"] == "expired"
    assert json.loads(storage.read_bytes(live_risk.PLAN_LATEST))["status"] == "expired"
    assert storage.list("gold/live/plans/") == []


class RecordingStorage(LocalStorage):
    """LocalStorage que anota los prefijos que se listan."""

    def __init__(self, root):
        super().__init__(root)
        self.listed = []

    def list(self, prefix):
        self.listed.append(prefix)
        return super().list(prefix)


def put_status(storage, last_updated):
    storage.write_bytes(bronze_path(STATUS, last_updated),
                        gzip.compress(json.dumps(status_doc(last_updated)).encode()))


def test_latest_status_lists_only_the_current_utc_day(tmp_path):
    storage = RecordingStorage(str(tmp_path))
    put_status(storage, stamp(MARK_UTC - timedelta(days=5)))   # histórico viejo
    put_status(storage, stamp(MARK_UTC) - 308)
    put_status(storage, stamp(MARK_UTC) - 8)
    doc = live_risk.latest_status(storage, MARK_UTC)
    assert doc["last_updated"] == stamp(MARK_UTC) - 8
    assert storage.listed == ["bronze/gbfs/station_status/date=2026-11-18/"]


def test_latest_status_falls_back_to_the_previous_day_after_midnight(tmp_path):
    storage = RecordingStorage(str(tmp_path))
    late = datetime(2026, 11, 18, 23, 58, tzinfo=UTC)
    put_status(storage, stamp(late))
    doc = live_risk.latest_status(storage, late + timedelta(minutes=3))
    assert doc["last_updated"] == stamp(late)
    assert storage.listed == ["bronze/gbfs/station_status/date=2026-11-19/",
                              "bronze/gbfs/station_status/date=2026-11-18/"]
    assert live_risk.latest_status(storage, late + timedelta(days=2)) is None
