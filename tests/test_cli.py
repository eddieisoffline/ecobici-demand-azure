import json
from datetime import timedelta

import pytest
from fixture_files import FIXTURES
from gbfs_fakes import NOW, FakeHttp, edited
from trips_fakes import FakeWeb, csv_response, link_url

from ecobici.cli import main
from ecobici.gbfs import FeedRejected, reject
from ecobici.http_client import HttpResponse
from ecobici.storage import LocalStorage

M2026 = "public_data_web_2026-09.csv"


def test_help_exits_cleanly(capsys):
    with pytest.raises(SystemExit) as exc:
        main(["--help"])
    assert exc.value.code == 0
    assert "ecobici" in capsys.readouterr().out


def test_missing_command_is_an_error():
    with pytest.raises(SystemExit) as exc:
        main([])
    assert exc.value.code != 0


def test_config_local(monkeypatch, capsys):
    monkeypatch.setenv("ECOBICI_BACKEND", "local")
    monkeypatch.setenv("ECOBICI_DATA_DIR", "data/lake")
    main(["config"])
    assert capsys.readouterr().out == "backend: local\nlake: data/lake\n"


def test_config_adls(monkeypatch, capsys):
    monkeypatch.setenv("ECOBICI_BACKEND", "adls")
    monkeypatch.setenv("ECOBICI_ADLS_ACCOUNT", "stecobici")
    monkeypatch.setenv("ECOBICI_ADLS_FILESYSTEM", "lake")
    main(["config"])
    out = capsys.readouterr().out
    assert out == "backend: adls\nlake: https://stecobici.dfs.core.windows.net/lake\n"


def local_lake(monkeypatch, tmp_path):
    monkeypatch.setenv("ECOBICI_BACKEND", "local")
    monkeypatch.setenv("ECOBICI_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("ECOBICI_GBFS_URL", raising=False)
    monkeypatch.delenv("ECOBICI_GBFS_LANG", raising=False)


def test_gbfs_prints_one_line_per_feed(monkeypatch, tmp_path, capsys):
    local_lake(monkeypatch, tmp_path)
    main(["gbfs"], http=FakeHttp())
    lines = capsys.readouterr().out.splitlines()
    assert [line.split()[:2] for line in lines] == [
        ["gbfs:", "written"],
        ["system_information:", "written"],
        ["station_information:", "written"],
        ["station_status:", "written"],
    ]
    assert (tmp_path / "bronze" / "gbfs" / "station_status").is_dir()


def test_gbfs_recover_previews_then_writes(monkeypatch, tmp_path, capsys):
    local_lake(monkeypatch, tmp_path)
    main(["gbfs-recover"])
    assert capsys.readouterr().out == "0 rechazadas: ninguna\n"

    main(["gbfs"], http=FakeHttp())  # deja station_information en bronze
    capsys.readouterr()
    storage = LocalStorage(str(tmp_path))

    def empty_record(doc):
        doc["data"]["stations"][0].update(num_bikes_available=0, num_bikes_disabled=0,
                                         num_docks_available=0, num_docks_disabled=0,
                                         last_reported=86400)
        doc["last_updated"] += 900

    raw_doc = edited("station_status_1.json", empty_record)
    reject(storage, "station_status", raw_doc, "url", NOW + timedelta(minutes=15),
           FeedRejected("bicis + anclajes != capacidad en 1 estaciones"),
           json.loads(raw_doc)["last_updated"])

    main(["gbfs-recover", "--since", "2026-10-16", "--dry-run"])
    lines = capsys.readouterr().out.splitlines()
    assert lines[0].split()[1] == "would_write" and lines[-1] == "1 rechazadas: 1 would_write"
    main(["gbfs-recover"])
    assert capsys.readouterr().out.splitlines()[-1] == "1 rechazadas: 1 written"


def test_gbfs_exits_with_1_when_a_feed_fails(monkeypatch, tmp_path, capsys):
    local_lake(monkeypatch, tmp_path)
    with pytest.raises(SystemExit) as exc:
        main(["gbfs"], http=FakeHttp(gbfs=HttpResponse(404)))
    assert exc.value.code == 1
    assert capsys.readouterr().out.splitlines()[0].startswith("gbfs: failed")


def trips_lake(monkeypatch, tmp_path, start="2026-08"):
    local_lake(monkeypatch, tmp_path)
    monkeypatch.delenv("ECOBICI_TRIPS_CATALOG_URL", raising=False)
    monkeypatch.setenv("ECOBICI_TRIPS_FROM", start)


def test_catalog_lists_months_from_start_and_problems(monkeypatch, tmp_path, capsys):
    trips_lake(monkeypatch, tmp_path)
    main(["catalog"], http=FakeWeb())
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "catálogo: 19 meses, de 2010-02 a 2026-09"
    assert lines[1:3] == ["2026-08: nuevo public_data_web_2026-08_2.csv",
                          "2026-09: nuevo public_data_web_2026-09.csv"]
    assert lines[3].startswith("problema: 2025-02: el enlace de 2025-02 apunta a 2025-01.csv")
    assert lines[4] == "desde 2026-08: 2 nuevo"
    assert not (tmp_path / "bronze").exists()  # catalog solo lee


def test_fetch_trips_month(monkeypatch, tmp_path, capsys):
    trips_lake(monkeypatch, tmp_path)
    url = link_url("2026-09")
    main(["fetch-trips", "--month", "2026-09"], http=FakeWeb(get={url: csv_response(M2026)}))
    out = capsys.readouterr().out
    assert out.startswith("2026-09: written bronze/trips/month=2026-09/sha256=")
    assert out.rstrip().endswith("20 filas")


def test_fetch_trips_exits_with_1_on_a_flagged_month(monkeypatch, tmp_path, capsys):
    trips_lake(monkeypatch, tmp_path)
    with pytest.raises(SystemExit) as exc:
        main(["fetch-trips", "--month", "2025-02"], http=FakeWeb())
    assert exc.value.code == 1
    assert capsys.readouterr().out.startswith("2025-02: rejected el enlace de 2025-02")


def test_fetch_trips_new_with_nothing_to_do(monkeypatch, tmp_path, capsys):
    trips_lake(monkeypatch, tmp_path, start="2026-10")
    main(["fetch-trips", "--new"], http=FakeWeb())
    assert capsys.readouterr().out == (
        "nada que bajar: los meses desde 2026-10 están al día\n")


@pytest.mark.parametrize("argv", [
    ["fetch-trips"],
    ["fetch-trips", "--new", "--month", "2026-09"],
    ["fetch-trips", "--month", "2026-9"],
    ["ingest-trips", "--file", "x.csv"],
])
def test_trips_commands_validate_arguments(argv):
    with pytest.raises(SystemExit) as exc:
        main(argv)
    assert exc.value.code == 2


def test_ingest_trips_local_file(monkeypatch, tmp_path, capsys):
    trips_lake(monkeypatch, tmp_path / "lake")
    csv_path = FIXTURES / "trips" / "2023-01.csv"
    main(["ingest-trips", "--file", str(csv_path), "--month", "2023-01"])
    assert capsys.readouterr().out.startswith("2023-01: written bronze/trips/month=2023-01/")
    with pytest.raises(SystemExit) as exc:
        main(["ingest-trips", "--file", str(csv_path), "--month", "2023-02"])
    assert exc.value.code == 1
    assert "se esperaba 2023-02" in capsys.readouterr().out
